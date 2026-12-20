//! Pure Safe-Rust Synchronous S3 SigV4 Backend (`deltaring-connectors::lakehouse::s3_sync`).
//!
//! Zero `tokio`, zero `reqwest` — built on [`SyncHttpClient`] + [`S3CredProvider`] + `auth_crypto`.
//! Supports AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS with:
//! - Automatic virtual-hosted vs path-style addressing + exact signed `Host` header
//! - IAM/IMDSv2/EKS IRSA/ECS/profile credential chain with `X-Amz-Security-Token` & `403 ExpiredToken` retry
//! - Atomic CAS via `If-None-Match: *` or `x-oss-forbid-overwrite: true` (Aliyun OSS)

#![forbid(unsafe_code)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec, TlsConfigSpec};

use crate::error::LakehouseError;
use crate::http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpClientConfig, HttpMethod,
    HttpResponse, SyncHttpClient,
};
use crate::lakehouse::s3_auth::{static_creds_from_parts, S3CredEndpoints, S3CredParams, S3CredProvider};
pub use crate::lakehouse::s3_sigv4::{sign_aws_v4, sign_s3_v4, SigV4Headers};
use crate::lakehouse::s3_sigv4::{
    canonical_query_string, cas_header_pair, format_amz_date, is_expired_token_response,
    parse_list_objects_v2_xml, resolve_s3_addressing_style, resolve_s3_cas_header_mode,
};
use crate::lakehouse::storage::{normalize_rel_path, ObjectMetaInfo, SyncObjectBackend};

/// Configuration for [`S3SyncBackend`].
#[derive(Clone, Debug)]
pub struct S3SyncConfig {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub addressing_style: S3AddressingStyle,
    pub auth_mode: S3AuthMode,
    pub cas_header_mode: S3CasHeaderMode,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub session_token: Option<String>,
    pub role_arn: Option<String>,
    pub web_identity_token_file: Option<String>,
    pub profile: Option<String>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_response_bytes: usize,
    pub tls: Option<TlsConfigSpec>,
    pub cred_provider: Option<S3CredProvider>,
    pub transport_url_override: Option<String>,
}

impl S3SyncConfig {
    pub fn new(endpoint: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(), bucket: bucket.into(), prefix: String::new(),
            region: "us-east-1".into(), addressing_style: S3AddressingStyle::Auto,
            auth_mode: S3AuthMode::Anonymous, cas_header_mode: S3CasHeaderMode::Auto,
            access_key: None, secret_key: None, session_token: None,
            role_arn: None, web_identity_token_file: None, profile: None,
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(30),
            max_response_bytes: crate::http_sync::DEFAULT_HTTP_MAX_RESPONSE_BYTES,
            tls: None, cred_provider: None, transport_url_override: None,
        }
    }

    pub fn with_tls(mut self, tls: Option<TlsConfigSpec>) -> Self { self.tls = tls; self }
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self { self.prefix = prefix.into(); self }
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self { self.session_token = Some(token.into()); self }
    pub fn with_addressing_style(mut self, style: S3AddressingStyle) -> Self { self.addressing_style = style; self }
    pub fn with_auth_mode(mut self, mode: S3AuthMode) -> Self { self.auth_mode = mode; self }
    pub fn with_cas_header_mode(mut self, mode: S3CasHeaderMode) -> Self { self.cas_header_mode = mode; self }
    pub fn with_cred_provider(mut self, provider: S3CredProvider) -> Self { self.cred_provider = Some(provider); self }
    pub fn with_transport_url_override(mut self, url: impl Into<String>) -> Self { self.transport_url_override = Some(url.into()); self }

    pub fn with_credentials(
        mut self,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        self.access_key = Some(access_key.into());
        self.secret_key = Some(secret_key.into());
        self.region = region.into();
        self.auth_mode = S3AuthMode::Static;
        self
    }

    pub fn from_endpoint_spec(spec: &S3EndpointSpec) -> Self {
        let mut cfg = Self::new(&spec.endpoint, &spec.bucket).with_prefix(&spec.prefix);
        cfg.region = spec.region.clone();
        cfg.addressing_style = spec.addressing_style;
        cfg.auth_mode = spec.auth_mode;
        cfg.cas_header_mode = spec.cas_header_mode;
        cfg.access_key = spec.access_key.clone();
        cfg.secret_key = spec.secret_key.as_ref().map(|s| s.as_str().to_string());
        cfg.session_token = spec.session_token.as_ref().map(|s| s.as_str().to_string());
        cfg.role_arn = spec.role_arn.clone();
        cfg.web_identity_token_file = spec.web_identity_token_file.clone();
        cfg.profile = spec.profile.clone();
        cfg.connect_timeout = Duration::from_millis(spec.connect_timeout_ms.max(100));
        cfg.io_timeout = Duration::from_millis(spec.io_timeout_ms.max(100));
        cfg.tls = spec.tls.clone();
        cfg
    }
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
            let bucket_dot = format!("{}.", bucket.to_ascii_lowercase());
            let vhost = if parsed.host.to_ascii_lowercase().starts_with(&bucket_dot) {
                parsed.host.clone()
            } else {
                format!("{bucket}.{}", parsed.host)
            };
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
        let resp = self.signed_request(HttpMethod::Put, &uri_path, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 409) { return Ok(()); }
        Err(LakehouseError::Transport(format!("S3 create bucket '{}' failed HTTP {}: {}", self.cfg.bucket, resp.status, resp.body_lossy())))
    }

    /// Live doctor probe: signed `HEAD` against the bucket.
    pub fn head_bucket(&self) -> Result<(), LakehouseError> {
        let uri_path = self.bucket_uri_path();
        let resp = self.signed_request(HttpMethod::Head, &uri_path, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204) { return Ok(()); }
        Err(LakehouseError::Transport(format!("S3 HEAD bucket '{}' failed HTTP {}: {}", self.cfg.bucket, resp.status, resp.body_lossy())))
    }

    /// Live doctor probe: signed `ListObjectsV2?max-keys=1` under `prefix`.
    pub fn probe_list_one(&self, prefix: &str) -> Result<usize, LakehouseError> {
        let full_prefix = self.full_key(prefix)?;
        let bucket_uri = self.bucket_uri_path();
        let params = [("list-type", "2"), ("max-keys", "1"), ("prefix", full_prefix.as_str())];
        let resp = self.signed_request(HttpMethod::Get, &bucket_uri, &params, &[], b"")?;
        if resp.status != 200 {
            return Err(LakehouseError::Transport(format!("S3 ListObjectsV2(max-keys=1) failed HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        Ok(parse_list_objects_v2_xml(&resp.body_lossy()).0.len())
    }

    fn full_key(&self, rel_path: &str) -> Result<String, LakehouseError> {
        let rel = normalize_rel_path(rel_path)?;
        if self.norm_prefix.is_empty() { Ok(rel) }
        else if rel.is_empty() { Ok(self.norm_prefix.clone()) }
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

    fn signed_request(
        &self,
        method: HttpMethod,
        encoded_uri_path: &str,
        query_params: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        let canonical_query = canonical_query_string(query_params);
        let base = self.cfg.transport_url_override.as_deref()
            .map(|u| u.trim_end_matches('/')).unwrap_or(&self.endpoint_base);
        let full_url = if canonical_query.is_empty() {
            format!("{base}{encoded_uri_path}")
        } else {
            format!("{base}{encoded_uri_path}?{canonical_query}")
        };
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
                let sig = sign_s3_v4(
                    method.as_str(), encoded_uri_path, &canonical_query, &self.host_header,
                    extra_headers, body, &amz_date, &date_stamp, &self.cfg.region,
                    &c.access_key, &c.secret_key, c.session_token.as_deref(),
                );
                req_headers.push(("x-amz-content-sha256".into(), sig.payload_hash));
                req_headers.push(("x-amz-date".into(), amz_date));
                if let Some(ref tok) = c.session_token { req_headers.push(("x-amz-security-token".into(), tok.clone())); }
                req_headers.push(("Authorization".into(), sig.authorization));
            }
            let refs: Vec<(&str, &str)> = req_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            let resp = self.http.send(method, &full_url, &HttpAuth::None, &refs, body)?;
            if attempt == 0 && resolved_creds.is_some() && is_expired_token_response(resp.status, &resp.body) {
                self.creds.invalidate();
                continue;
            }
            return Ok(resp);
        }
        Err(LakehouseError::Transport("S3 request failed after ExpiredToken credential refresh".into()))
    }
}

impl SyncObjectBackend for S3SyncBackend {
    fn root_uri(&self) -> &str { &self.root_uri }

    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        if resp.status == 200 { return Ok(resp.body); }
        Err(LakehouseError::Transport(format!("S3 GET '{rel_path}' failed HTTP {}: {}", resp.status, resp.body_lossy())))
    }

    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        match resp.status {
            200 => Ok(Some(resp.body)),
            404 => Ok(None),
            st => Err(LakehouseError::Transport(format!("S3 GET '{rel_path}' failed HTTP {st}: {}", resp.body_lossy()))),
        }
    }

    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        let norm = normalize_rel_path(rel_path)?;
        let uri = self.object_uri_path(&norm)?;
        let resp = self.signed_request(HttpMethod::Head, &uri, &[], &[], b"")?;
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
        let resp = self.signed_request(HttpMethod::Put, &uri, &[], &[], bytes)?;
        if matches!(resp.status, 200 | 201 | 204) { return Ok(()); }
        Err(LakehouseError::Transport(format!("S3 PUT '{rel_path}' failed HTTP {}: {}", resp.status, resp.body_lossy())))
    }

    fn put_if_absent(&self, rel_path: &str, bytes: &[u8], expected_version: u64, next_version: u64) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let (cas_k, cas_v) = cas_header_pair(self.effective_cas);
        let resp = self.signed_request(HttpMethod::Put, &uri, &[], &[(cas_k, cas_v)], bytes)?;
        match resp.status {
            200 | 201 | 204 => Ok(()),
            409 | 412 => Err(LakehouseError::OptimisticLockConflict { expected_version, next_version }),
            st => Err(LakehouseError::Transport(format!("S3 conditional PUT '{rel_path}' failed HTTP {st}: {}", resp.body_lossy()))),
        }
    }

    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Delete, &uri, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 404) { return Ok(()); }
        Err(LakehouseError::Transport(format!("S3 DELETE '{rel_path}' failed HTTP {}: {}", resp.status, resp.body_lossy())))
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let full_prefix = self.full_key(prefix)?;
        let bucket_uri = self.bucket_uri_path();
        let (mut out, mut token) = (Vec::new(), None::<String>);
        for _ in 0..1024 {
            let mut params = vec![("list-type", "2"), ("prefix", full_prefix.as_str())];
            if let Some(ref t) = token { params.push(("continuation-token", t.as_str())); }
            let resp = self.signed_request(HttpMethod::Get, &bucket_uri, &params, &[], b"")?;
            if resp.status == 404 { break; }
            if resp.status != 200 {
                return Err(LakehouseError::Transport(format!("S3 ListObjectsV2 failed HTTP {}: {}", resp.status, resp.body_lossy())));
            }
            let (items, next_tok) = parse_list_objects_v2_xml(&resp.body_lossy());
            for item in items {
                if let Some(rel) = self.strip_prefix(&item.key).filter(|r| !r.is_empty()) {
                    out.push(ObjectMetaInfo { key: rel.to_string(), size: item.size, last_modified_ms: item.last_modified_ms });
                }
            }
            match next_tok {
                Some(nt) if !nt.is_empty() => token = Some(nt),
                _ => break,
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}
