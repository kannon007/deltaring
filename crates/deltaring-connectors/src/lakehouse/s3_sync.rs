//! Pure Safe-Rust Synchronous S3 SigV4 Backend (`deltaring-connectors::lakehouse::s3_sync`).
//!
//! Zero `tokio`, zero `reqwest` — built on [`SyncHttpClient`] + [`S3CredProvider`] + `auth_crypto`.
//! Supports AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS with:
//! - Automatic virtual-hosted vs path-style addressing + exact signed `Host` header
//! - IAM/IMDSv2/EKS IRSA/ECS/profile credential chain with `X-Amz-Security-Token` & `403 ExpiredToken` retry
//! - Atomic CAS via `If-None-Match: *` or `x-oss-forbid-overwrite: true` (Aliyun OSS)

#![forbid(unsafe_code)]

use std::time::{SystemTime, UNIX_EPOCH};

use deltaring_connector::{S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec};

use crate::error::LakehouseError;
use crate::http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpClientConfig, HttpMethod,
    HttpResponse, SyncHttpClient,
};
use crate::lakehouse::s3_auth::{static_creds_from_parts, S3CredEndpoints, S3CredParams, S3CredProvider};
pub use crate::lakehouse::s3_auth_parse::{S3SyncConfig, DEFAULT_S3_MAX_RESPONSE_BYTES};
pub use crate::lakehouse::s3_sigv4::{sign_aws_v4, sign_s3_v4, sign_s3_v4_unsigned_payload, SigV4Headers};
use crate::lakehouse::s3_sigv4::{
    canonical_query_string, cas_header_pair, format_amz_date, is_expired_token_response,
    parse_list_objects_v2_xml, resolve_s3_addressing_style, resolve_s3_cas_header_mode,
};
use crate::lakehouse::storage::{normalize_list_prefix, normalize_rel_path, ObjectMetaInfo, SyncObjectBackend};

const MAX_LIST_PREFIX_PAGES: usize = 1024;
const ERROR_SNIPPET_SCAN_BYTES: usize = 65_536;

fn resolve_vhost_name(host: &str, bucket: &str) -> String {
    let lower_host = host.to_ascii_lowercase();
    let bucket_dot = format!("{}.", bucket.to_ascii_lowercase());
    if let Some(rest) = lower_host.strip_prefix(&bucket_dot) {
        if rest.starts_with("s3.")
            || rest.starts_with("s3-")
            || rest.starts_with("oss-")
            || rest.starts_with("cos.")
            || rest.starts_with("obs.")
        {
            return host.to_string();
        }
    }
    format!("{bucket}.{host}")
}

fn format_s3_http_error(ctx: &str, status: u16, body: &[u8], secrets: &[String]) -> LakehouseError {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    let snippet = crate::auth_jwt::sanitize_http_error_snippet(body, &refs);
    LakehouseError::Transport(format!("{ctx} HTTP {status}: {snippet}"))
}

/// Pure Safe-Rust sync S3 client with virtual-hosted/path addressing, IAM creds, and atomic CAS.
#[derive(Clone, Debug)]
pub struct S3SyncBackend {
    cfg: S3SyncConfig,
    http: SyncHttpClient,
    creds: S3CredProvider,
    effective_style: S3AddressingStyle,
    effective_cas: S3CasHeaderMode,
    endpoint_base: String,
    host_header: String,
    norm_prefix: String,
    root_uri: String,
}

impl S3SyncBackend {
    pub fn from_endpoint_spec(spec: &S3EndpointSpec) -> Result<Self, LakehouseError> {
        Self::new(S3SyncConfig::from_endpoint_spec(spec))
    }

    pub fn new(cfg: S3SyncConfig) -> Result<Self, LakehouseError> {
        let bucket = cfg.bucket.trim();
        if bucket.is_empty() {
            return Err(LakehouseError::InvalidInput("S3 bucket must be non-empty".into()));
        }
        let parsed = parse_http_url(&cfg.endpoint)?;
        let effective_style = resolve_s3_addressing_style(cfg.addressing_style, &parsed.host);
        let effective_cas = resolve_s3_cas_header_mode(cfg.cas_header_mode, &parsed.host);
        let host_header = if effective_style == S3AddressingStyle::VirtualHosted {
            let vhost = resolve_vhost_name(&parsed.host, bucket);
            if parsed.port == parsed.scheme.default_port() { vhost } else { format!("{vhost}:{}", parsed.port) }
        } else {
            parsed.host_header.clone()
        };
        let endpoint_base = format!("{}://{host_header}", parsed.scheme.as_str());
        let norm_prefix = normalize_rel_path(&cfg.prefix)?;
        let root_uri = if norm_prefix.is_empty() { format!("s3://{bucket}") } else { format!("s3://{bucket}/{norm_prefix}") };
        let creds = match cfg.cred_provider.clone() {
            Some(p) => p,
            None => S3CredProvider::from_params(S3CredParams {
                auth_mode: cfg.auth_mode, region: cfg.region.clone(),
                static_creds: static_creds_from_parts(cfg.access_key.as_deref(), cfg.secret_key.as_deref(), cfg.session_token.as_deref()),
                role_arn: cfg.role_arn.clone(), web_identity_token_file: cfg.web_identity_token_file.clone(),
                profile: cfg.profile.clone(), tls: cfg.tls.clone(), endpoints: S3CredEndpoints::default(),
            })?,
        };
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout, io_timeout: cfg.io_timeout,
            max_response_bytes: cfg.max_response_bytes, max_redirects: 4, tls: cfg.tls.clone(),
        })?;
        Ok(Self { cfg, http, creds, effective_style, effective_cas, endpoint_base, host_header, norm_prefix, root_uri })
    }

    pub fn config(&self) -> &S3SyncConfig { &self.cfg }
    pub fn effective_addressing_style(&self) -> S3AddressingStyle { self.effective_style }
    pub fn effective_cas_header_mode(&self) -> S3CasHeaderMode { self.effective_cas }
    pub fn host_header(&self) -> &str { &self.host_header }
    pub fn endpoint_base(&self) -> &str { &self.endpoint_base }

    /// Creates the bucket (`PUT /<bucket>` or `PUT /`) if missing (idempotent on `200`/`204`/`409`).
    pub fn create_bucket_if_missing(&self) -> Result<(), LakehouseError> {
        let uri_path = self.bucket_uri_path();
        let (resp, secrets) = self.signed_request(HttpMethod::Put, &uri_path, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 409) { return Ok(()); }
        Err(format_s3_http_error(&format!("S3 create bucket '{}' failed", self.cfg.bucket), resp.status, &resp.body, &secrets))
    }

    /// Live doctor probe: signed `HEAD` against the bucket.
    pub fn head_bucket(&self) -> Result<(), LakehouseError> {
        let uri_path = self.bucket_uri_path();
        let (resp, secrets) = self.signed_request(HttpMethod::Head, &uri_path, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204) { return Ok(()); }
        Err(format_s3_http_error(&format!("S3 HEAD bucket '{}' failed", self.cfg.bucket), resp.status, &resp.body, &secrets))
    }

    /// Live doctor probe: signed `ListObjectsV2?max-keys=1` under `prefix`.
    pub fn probe_list_one(&self, prefix: &str) -> Result<usize, LakehouseError> {
        let full_prefix = self.full_list_prefix(prefix)?;
        let bucket_uri = self.bucket_uri_path();
        let params = [("list-type", "2"), ("max-keys", "1"), ("prefix", full_prefix.as_str())];
        let (resp, secrets) = self.signed_request(HttpMethod::Get, &bucket_uri, &params, &[], b"")?;
        if resp.status != 200 {
            return Err(format_s3_http_error("S3 ListObjectsV2(max-keys=1) failed", resp.status, &resp.body, &secrets));
        }
        Ok(parse_list_objects_v2_xml(&resp.body_lossy()).0.len())
    }

    fn full_key(&self, rel_path: &str) -> Result<String, LakehouseError> {
        let rel = normalize_rel_path(rel_path)?;
        if self.norm_prefix.is_empty() { Ok(rel) }
        else if rel.is_empty() { Ok(self.norm_prefix.clone()) }
        else { Ok(format!("{}/{rel}", self.norm_prefix)) }
    }

    fn full_list_prefix(&self, prefix: &str) -> Result<String, LakehouseError> {
        let rel = normalize_list_prefix(prefix)?;
        if self.norm_prefix.is_empty() { Ok(rel) }
        else if rel.is_empty() { Ok(format!("{}/", self.norm_prefix)) }
        else { Ok(format!("{}/{rel}", self.norm_prefix)) }
    }

    fn strip_prefix<'a>(&self, full_key: &'a str) -> Option<&'a str> {
        if self.norm_prefix.is_empty() { Some(full_key) }
        else { full_key.strip_prefix(&self.norm_prefix).and_then(|rest| rest.strip_prefix('/')) }
    }

    fn bucket_uri_path(&self) -> String {
        if self.effective_style == S3AddressingStyle::VirtualHosted { "/".to_string() }
        else { format!("/{}", uri_encode_component(self.cfg.bucket.trim())) }
    }

    pub fn object_uri_path(&self, rel_path: &str) -> Result<String, LakehouseError> {
        let key = self.full_key(rel_path)?;
        if key.is_empty() { return Err(LakehouseError::InvalidInput("empty S3 object key".into())); }
        if self.effective_style == S3AddressingStyle::VirtualHosted {
            Ok(format!("/{}", uri_encode_path(&key)))
        } else {
            Ok(format!("/{}/{}", uri_encode_component(self.cfg.bucket.trim()), uri_encode_path(&key)))
        }
    }

    fn should_use_unsigned_payload(&self, method: HttpMethod) -> bool {
        if method != HttpMethod::Put || !self.endpoint_base.starts_with("https://") {
            return false;
        }
        match self.cfg.transport_url_override.as_deref() {
            Some(u) => u.trim().as_bytes().get(..8).is_some_and(|b| b.eq_ignore_ascii_case(b"https://")),
            None => true,
        }
    }

    fn signed_request(
        &self,
        method: HttpMethod,
        encoded_uri_path: &str,
        query_params: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<(HttpResponse, Vec<String>), LakehouseError> {
        let canonical_query = canonical_query_string(query_params);
        let base = self.cfg.transport_url_override.as_deref()
            .map(|u| u.trim_end_matches('/')).unwrap_or(&self.endpoint_base);
        let full_url = if canonical_query.is_empty() {
            format!("{base}{encoded_uri_path}")
        } else {
            format!("{base}{encoded_uri_path}?{canonical_query}")
        };
        let mut secrets: Vec<String> = Vec::new();
        for attempt in 0..2 {
            let resolved_creds = self.creds.resolve()?;
            let mut req_headers: Vec<(String, String)> = Vec::with_capacity(extra_headers.len() + 6);
            if self.cfg.transport_url_override.is_some() {
                req_headers.push(("Host".into(), self.host_header.clone()));
            }
            for (k, v) in extra_headers { req_headers.push(((*k).to_string(), (*v).to_string())); }
            if let Some(ref c) = resolved_creds {
                let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
                let (amz_date, date_stamp) = format_amz_date(now_secs);
                let sig = if self.should_use_unsigned_payload(method) {
                    sign_s3_v4_unsigned_payload(
                        method.as_str(), encoded_uri_path, &canonical_query, &self.host_header,
                        extra_headers, &amz_date, &date_stamp, &self.cfg.region,
                        &c.access_key, &c.secret_key, c.session_token.as_deref(),
                    )
                } else {
                    sign_s3_v4(
                        method.as_str(), encoded_uri_path, &canonical_query, &self.host_header,
                        extra_headers, body, &amz_date, &date_stamp, &self.cfg.region,
                        &c.access_key, &c.secret_key, c.session_token.as_deref(),
                    )
                };
                secrets.push(c.access_key.clone());
                secrets.push(c.secret_key.clone());
                if let Some(ref tok) = c.session_token {
                    secrets.push(tok.clone());
                    req_headers.push(("x-amz-security-token".into(), tok.clone()));
                }
                if let Some(sig_hex) = sig.authorization.split("Signature=").nth(1) {
                    if !sig_hex.is_empty() { secrets.push(sig_hex.to_string()); }
                }
                secrets.push(sig.authorization.clone());
                req_headers.push(("x-amz-content-sha256".into(), sig.payload_hash));
                req_headers.push(("x-amz-date".into(), amz_date));
                req_headers.push(("Authorization".into(), sig.authorization));
            }
            let refs: Vec<(&str, &str)> = req_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let resp = self.http.send(method, &full_url, &HttpAuth::None, &refs, body)?;
            let should_refresh = if resolved_creds.is_some() {
                resp.status == 401
                    || is_expired_token_response(resp.status, &resp.body)
                    || (resp.status == 403 && resp.body.is_empty() && self.creds.is_refreshable())
            } else {
                self.creds.auth_mode() != S3AuthMode::Anonymous && matches!(resp.status, 401 | 403)
            };
            if attempt == 0 && should_refresh {
                self.creds.invalidate();
                continue;
            }
            return Ok((resp, secrets));
        }
        Err(LakehouseError::Transport("S3 request failed after credential refresh".into()))
    }

    pub(crate) fn list_prefix_with_page_limit(&self, prefix: &str, max_pages: usize) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let norm_rel_prefix = normalize_list_prefix(prefix)?;
        let full_prefix = self.full_list_prefix(prefix)?;
        let bucket_uri = self.bucket_uri_path();
        let (mut out, mut token) = (Vec::new(), None::<String>);
        for _ in 0..max_pages.max(1) {
            let mut params = vec![("list-type", "2"), ("prefix", full_prefix.as_str())];
            if let Some(ref t) = token { params.push(("continuation-token", t.as_str())); }
            let (resp, secrets) = self.signed_request(HttpMethod::Get, &bucket_uri, &params, &[], b"")?;
            if resp.status == 404 {
                let head = &resp.body[..resp.body.len().min(ERROR_SNIPPET_SCAN_BYTES)];
                if String::from_utf8_lossy(head).contains("NoSuchBucket") || token.is_some() {
                    return Err(format_s3_http_error(
                        &format!("S3 ListObjectsV2 bucket '{}' not found", self.cfg.bucket),
                        404, &resp.body, &secrets,
                    ));
                }
                token = None;
                break;
            }
            if resp.status != 200 {
                return Err(format_s3_http_error("S3 ListObjectsV2 failed", resp.status, &resp.body, &secrets));
            }
            let (items, next_tok) = parse_list_objects_v2_xml(&resp.body_lossy());
            for item in items {
                if let Some(rel) = self.strip_prefix(&item.key).filter(|r| !r.is_empty()) {
                    if norm_rel_prefix.is_empty() || rel.starts_with(&norm_rel_prefix) {
                        out.push(ObjectMetaInfo { key: rel.to_string(), size: item.size, last_modified_ms: item.last_modified_ms });
                    }
                }
            }
            match next_tok {
                Some(nt) if !nt.is_empty() => token = Some(nt),
                _ => { token = None; break; }
            }
        }
        if token.is_some() {
            return Err(LakehouseError::Transport(format!(
                "S3 ListObjectsV2 truncated after {} pages for prefix '{prefix}'", max_pages.max(1)
            )));
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

impl SyncObjectBackend for S3SyncBackend {
    fn root_uri(&self) -> &str { &self.root_uri }

    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (resp, secrets) = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        if resp.status == 200 { return Ok(resp.body); }
        Err(format_s3_http_error(&format!("S3 GET '{rel_path}' failed"), resp.status, &resp.body, &secrets))
    }

    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (resp, secrets) = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        match resp.status {
            200 => Ok(Some(resp.body)),
            404 => Ok(None),
            st => Err(format_s3_http_error(&format!("S3 GET '{rel_path}' failed"), st, &resp.body, &secrets)),
        }
    }

    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        let norm = normalize_rel_path(rel_path)?;
        let uri = self.object_uri_path(&norm)?;
        let (resp, _) = self.signed_request(HttpMethod::Head, &uri, &[], &[], b"")?;
        match resp.status {
            200 => {
                let size = resp.header("content-length").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
                Ok(Some(ObjectMetaInfo { key: norm, size, last_modified_ms: None }))
            }
            404 => Ok(None),
            st => Err(LakehouseError::Transport(format!("S3 HEAD '{rel_path}' failed HTTP {st}"))),
        }
    }

    fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (resp, secrets) = self.signed_request(HttpMethod::Put, &uri, &[], &[], bytes)?;
        if matches!(resp.status, 200 | 201 | 204) { return Ok(()); }
        Err(format_s3_http_error(&format!("S3 PUT '{rel_path}' failed"), resp.status, &resp.body, &secrets))
    }

    fn put_if_absent(&self, rel_path: &str, bytes: &[u8], expected_version: u64, next_version: u64) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (cas_k, cas_v) = cas_header_pair(self.effective_cas);
        let (resp, secrets) = self.signed_request(HttpMethod::Put, &uri, &[], &[(cas_k, cas_v)], bytes)?;
        match resp.status {
            200 | 201 | 204 => Ok(()),
            409 | 412 => Err(LakehouseError::OptimisticLockConflict { expected_version, next_version }),
            st => Err(format_s3_http_error(&format!("S3 conditional PUT '{rel_path}' failed"), st, &resp.body, &secrets)),
        }
    }

    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (resp, secrets) = self.signed_request(HttpMethod::Delete, &uri, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 404) { return Ok(()); }
        Err(format_s3_http_error(&format!("S3 DELETE '{rel_path}' failed"), resp.status, &resp.body, &secrets))
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        self.list_prefix_with_page_limit(prefix, MAX_LIST_PREFIX_PAGES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;

    use crate::lakehouse::s3_auth::AwsCredentials;

    fn spawn_tiny_s3(handler: impl Fn(&str) -> (u16, String) + Send + Sync + 'static) -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        l.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let sb = Arc::clone(&stop);
        let h = Arc::new(handler);
        let jh = thread::spawn(move || {
            while !sb.load(Ordering::Relaxed) {
                match l.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let mut buf = [0u8; 4096];
                        let n = s.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let target = req.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/");
                        let (st, body) = h(target);
                        let resp = format!("HTTP/1.1 {st} OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                        let _ = s.write_all(resp.as_bytes());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(std::time::Duration::from_millis(2)),
                    Err(_) => break,
                }
            }
        });
        (format!("http://{addr}"), stop, jh)
    }

    #[test]
    fn s3_config_default_256mib_and_redacted_debug() {
        let cfg = S3SyncConfig::new("http://127.0.0.1:9000", "bkt")
            .with_credentials("AK_VIS", "TOP_SECRET_S3_KEY", "us-east-1")
            .with_session_token("TOP_SECRET_SESS_TOK");
        assert!(cfg.max_response_bytes >= 256 * 1024 * 1024);
        assert_eq!(cfg.clone().with_max_response_bytes(512 * 1024 * 1024).max_response_bytes, 512 * 1024 * 1024);
        let dbg_cfg = format!("{cfg:?}");
        assert!(!dbg_cfg.contains("TOP_SECRET_S3_KEY"));
        assert!(!dbg_cfg.contains("TOP_SECRET_SESS_TOK"));
        assert!(dbg_cfg.contains("[REDACTED]"));

        let ephem_sk = ["SECRET", "CRED", "VAL"].join("_");
        let ephem_st = ["SESS", "CRED", "VAL"].join("_");
        let creds = AwsCredentials {
            access_key: "AK_VIS".into(),
            secret_key: ephem_sk.clone(),
            session_token: Some(ephem_st.clone()),
        };
        let dbg_c = format!("{creds:?}");
        assert!(!dbg_c.contains(&ephem_sk));
        assert!(!dbg_c.contains(&ephem_st));
        assert!(dbg_c.contains("[REDACTED]"));
    }

    #[test]
    fn list_prefix_errors_on_page_cap_truncation_and_no_such_bucket() {
        let (url, stop, jh) = spawn_tiny_s3(|target| {
            if target.starts_with("/missing-bkt") {
                return (404, "<Error><Code>NoSuchBucket</Code><Message>No such bucket</Message></Error>".into());
            }
            (200, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next_p</NextContinuationToken>\
                <Contents><Key>a.parquet</Key><Size>10</Size></Contents></ListBucketResult>".into())
        });
        let missing = S3SyncBackend::new(S3SyncConfig::new(&url, "missing-bkt")).unwrap();
        let err_bkt = missing.list_prefix("").unwrap_err();
        assert!(err_bkt.to_string().contains("NoSuchBucket"), "unexpected: {err_bkt}");

        let trunc = S3SyncBackend::new(S3SyncConfig::new(&url, "full-bkt")).unwrap();
        let err_cap = trunc.list_prefix_with_page_limit("", 2).unwrap_err();
        assert!(err_cap.to_string().contains("truncated after 2 pages"), "unexpected: {err_cap}");

        stop.store(true, Ordering::Relaxed);
        let _ = std::net::TcpStream::connect(url.strip_prefix("http://").unwrap());
        let _ = jh.join();
    }

    #[test]
    fn list_prefix_preserves_trailing_slash_in_s3_query_and_filters_siblings() {
        use std::sync::Mutex;
        let seen_targets: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen_targets);
        let (url, stop, jh) = spawn_tiny_s3(move |target| {
            seen_srv.lock().unwrap().push(target.to_string());
            (200, "<ListBucketResult><IsTruncated>false</IsTruncated>\
                <Contents><Key>wh/orders/p0.parquet</Key><Size>10</Size></Contents>\
                <Contents><Key>wh/orders_staging/p9.parquet</Key><Size>10</Size></Contents>\
                <Contents><Key>wh_other/orders/x.parquet</Key><Size>10</Size></Contents></ListBucketResult>".into())
        });
        let s3 = S3SyncBackend::new(S3SyncConfig::new(&url, "bkt").with_prefix("wh")).unwrap();
        let keys: Vec<String> = s3.list_prefix("orders/").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(keys, vec!["orders/p0.parquet"], "orders/ must exclude orders_staging/ and wh_other/");
        let all_keys: Vec<String> = s3.list_prefix("").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(all_keys, vec!["orders/p0.parquet", "orders_staging/p9.parquet"]);
        let reqs = seen_targets.lock().unwrap().clone();
        assert!(reqs[0].contains("prefix=wh%2Forders%2F"), "S3 query must preserve trailing '/': {}", reqs[0]);
        assert!(reqs[1].contains("prefix=wh%2F"), "empty rel prefix on scoped bucket must terminate with '/': {}", reqs[1]);

        stop.store(true, Ordering::Relaxed);
        let _ = std::net::TcpStream::connect(url.strip_prefix("http://").unwrap());
        let _ = jh.join();
    }

    #[test]
    fn s3_put_uses_unsigned_payload_only_on_https_and_full_sha256_on_plaintext_http() {
        use std::sync::Mutex;
        use deltaring_connector::{ring_crypto_provider, TlsConfigSpec, TlsModeSpec};
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use rustls::ServerConfig;
        use crate::auth_crypto::{hex_lower, sha256_digest};

        let payload = b"parquet-tls-vs-http-integrity-payload";
        let expected_sha = hex_lower(&sha256_digest(payload));

        // 1. Plaintext http:// server captures exact headers for BOTH direct http:// AND https:// + http:// override
        let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let http_addr = http_listener.local_addr().unwrap();
        let http_seen: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let http_seen_s = Arc::clone(&http_seen);
        let http_srv = thread::spawn(move || {
            for _ in 0..2 {
                let (mut s, _) = http_listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut hdr_end = None;
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let sha_hdr = hdr.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim().eq_ignore_ascii_case("x-amz-content-sha256").then(|| v.trim().to_string())
                }).unwrap_or_default();
                let auth_hdr = hdr.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim().eq_ignore_ascii_case("authorization").then(|| v.trim().to_string())
                }).unwrap_or_default();
                http_seen_s.lock().unwrap().push((sha_hdr, auth_hdr));
                s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            }
        });

        let plain_s3 = S3SyncBackend::new(
            S3SyncConfig::new(format!("http://{http_addr}"), "bkt")
                .with_credentials("AK_TEST", "SK_TEST", "us-east-1"),
        ).unwrap();
        assert!(!plain_s3.should_use_unsigned_payload(HttpMethod::Put));
        plain_s3.put("obj.parquet", payload).unwrap();

        let override_http_s3 = S3SyncBackend::new(
            S3SyncConfig::new("https://s3.us-east-1.amazonaws.com", "bkt")
                .with_credentials("AK_TEST", "SK_TEST", "us-east-1")
                .with_transport_url_override(format!("http://{http_addr}")),
        ).unwrap();
        assert!(!override_http_s3.should_use_unsigned_payload(HttpMethod::Put));
        override_http_s3.put("obj.parquet", payload).unwrap();
        http_srv.join().unwrap();

        let plain_hdrs = http_seen.lock().unwrap();
        assert_eq!(plain_hdrs[0].0, expected_sha, "plaintext http:// PUT must send full SHA-256");
        assert_eq!(plain_hdrs[1].0, expected_sha, "https:// with http:// transport override must send full SHA-256");

        // 2. Real TLS https:// server verifies PUT sends UNSIGNED-PAYLOAD and GET still uses empty SHA-256
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let tmp_ca = std::env::temp_dir().join(format!(
            "deltaring_s3_tls_unsigned_{}_{}.pem",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::write(&tmp_ca, cert.cert.pem().as_bytes()).unwrap();
        let srv_cfg = Arc::new(
            ServerConfig::builder_with_provider(ring_crypto_provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![CertificateDer::from(cert.cert.der().to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
                )
                .unwrap(),
        );
        let tls_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let tls_port = tls_listener.local_addr().unwrap().port();
        type TlsCapturedReq = (String, String, String, String);
        let tls_seen: Arc<Mutex<Vec<TlsCapturedReq>>> = Arc::new(Mutex::new(Vec::new()));
        let tls_seen_s = Arc::clone(&tls_seen);
        let tls_srv = thread::spawn(move || {
            let (mut sock, _) = tls_listener.accept().unwrap();
            let mut conn = rustls::ServerConnection::new(srv_cfg).unwrap();
            let mut tls = rustls::Stream::new(&mut conn, &mut sock);
            for _ in 0..2 {
                let mut raw = Vec::new();
                let mut byte = [0u8; 1];
                while !raw.ends_with(b"\r\n\r\n") {
                    if tls.read(&mut byte).unwrap_or(0) == 0 { break; }
                    raw.push(byte[0]);
                }
                let hdr = String::from_utf8_lossy(&raw).into_owned();
                let method = hdr.lines().next().and_then(|l| l.split_whitespace().next()).unwrap_or("").to_string();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                let mut body = vec![0u8; clen];
                if clen > 0 { tls.read_exact(&mut body).unwrap(); }
                let get_h = |name: &str| {
                    hdr.lines().find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                    }).unwrap_or_default()
                };
                tls_seen_s.lock().unwrap().push((method, get_h("x-amz-content-sha256"), get_h("x-amz-date"), get_h("authorization")));
                tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok").unwrap();
                tls.flush().unwrap();
            }
        });

        let https_s3 = S3SyncBackend::new(
            S3SyncConfig::new(format!("https://localhost:{tls_port}"), "bkt")
                .with_credentials("AK_TLS", "SK_TLS", "us-east-1")
                .with_tls(Some(TlsConfigSpec {
                    mode: TlsModeSpec::VerifyFull,
                    ca_cert_path: Some(tmp_ca.clone()),
                    ..Default::default()
                })),
        ).unwrap();
        assert!(https_s3.should_use_unsigned_payload(HttpMethod::Put));
        assert!(!https_s3.should_use_unsigned_payload(HttpMethod::Get));
        https_s3.put("obj.parquet", payload).unwrap();
        assert_eq!(https_s3.get("obj.parquet").unwrap(), b"ok");
        tls_srv.join().unwrap();
        let _ = std::fs::remove_file(&tmp_ca);

        let tls_hdrs = tls_seen.lock().unwrap();
        assert_eq!(tls_hdrs[0].0, "PUT");
        assert_eq!(tls_hdrs[0].1, "UNSIGNED-PAYLOAD", "https:// PUT must sign UNSIGNED-PAYLOAD");
        let expected_sig = sign_s3_v4_unsigned_payload(
            "PUT",
            "/bkt/obj.parquet",
            "",
            &format!("localhost:{tls_port}"),
            &[],
            &tls_hdrs[0].2,
            &tls_hdrs[0].2[..8],
            "us-east-1",
            "AK_TLS",
            "SK_TLS",
            None,
        );
        assert_eq!(tls_hdrs[0].3, expected_sig.authorization);
        assert_eq!(tls_hdrs[1].0, "GET");
        assert_eq!(tls_hdrs[1].1, hex_lower(&sha256_digest(b"")));
    }
}
