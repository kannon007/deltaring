//! Pure Safe-Rust Synchronous S3 SigV4 Backend (`deltaring-connectors::lakehouse::s3_sync`).
//!
//! Zero `tokio`, zero `reqwest`, zero TLS crates — built on [`SyncHttpClient`] + `auth_crypto`.
//! Implements `GET`, `HEAD`, `PUT`, `DELETE`, paginated `ListObjectsV2`, and `If-None-Match: *`
//! atomic CAS with lowercase `if-none-match` strictly included in sorted `CanonicalHeaders` and
//! `SignedHeaders` per AWS Signature Version 4.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::TlsConfigSpec;

use crate::error::LakehouseError;
use crate::http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpClientConfig, HttpMethod,
    HttpResponse, SyncHttpClient,
};
pub use crate::lakehouse::s3_sigv4::{sign_s3_v4, SigV4Headers};
use crate::lakehouse::s3_sigv4::{format_amz_date, parse_list_objects_v2_xml};
use crate::lakehouse::storage::{normalize_rel_path, ObjectMetaInfo, SyncObjectBackend};

/// Configuration for [`S3SyncBackend`].
#[derive(Clone, Debug)]
pub struct S3SyncConfig {
    /// HTTP or HTTPS S3 endpoint (e.g. `http://127.0.0.1:8333` or `https://s3.amazonaws.com`).
    pub endpoint: String,
    pub bucket: String,
    /// Optional key prefix inside the bucket (e.g. `warehouse/orders`).
    pub prefix: String,
    pub region: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub session_token: Option<String>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_response_bytes: usize,
    pub tls: Option<TlsConfigSpec>,
}

impl S3SyncConfig {
    pub fn new(endpoint: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            bucket: bucket.into(),
            prefix: String::new(),
            region: "us-east-1".into(),
            access_key: None,
            secret_key: None,
            session_token: None,
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            max_response_bytes: crate::http_sync::DEFAULT_HTTP_MAX_RESPONSE_BYTES,
            tls: None,
        }
    }

    pub fn with_tls(mut self, tls: Option<TlsConfigSpec>) -> Self {
        self.tls = tls;
        self
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn with_credentials(
        mut self,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        self.access_key = Some(access_key.into());
        self.secret_key = Some(secret_key.into());
        self.region = region.into();
        self
    }
}

/// Pure Safe-Rust sync S3 client with full AWS SigV4 signing & `If-None-Match: *` CAS.
#[derive(Clone, Debug)]
pub struct S3SyncBackend {
    cfg: S3SyncConfig,
    http: SyncHttpClient,
    endpoint_base: String,
    host_header: String,
    norm_prefix: String,
    root_uri: String,
}

impl S3SyncBackend {
    pub fn new(cfg: S3SyncConfig) -> Result<Self, LakehouseError> {
        if cfg.bucket.trim().is_empty() {
            return Err(LakehouseError::InvalidInput("S3 bucket must be non-empty".into()));
        }
        let parsed = parse_http_url(&cfg.endpoint)?;
        // Omit default :80/:443 via host_header so ureq sends the exact Host signed by sign_s3_v4.
        let endpoint_base = format!("{}://{}", parsed.scheme.as_str(), parsed.host_header);
        let norm_prefix = normalize_rel_path(&cfg.prefix)?;
        let root_uri = if norm_prefix.is_empty() {
            format!("s3://{}", cfg.bucket.trim())
        } else {
            format!("s3://{}/{}", cfg.bucket.trim(), norm_prefix)
        };
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout,
            io_timeout: cfg.io_timeout,
            max_response_bytes: cfg.max_response_bytes,
            max_redirects: 4,
            tls: cfg.tls.clone(),
        })?;
        Ok(Self {
            cfg,
            http,
            endpoint_base,
            host_header: parsed.host_header,
            norm_prefix,
            root_uri,
        })
    }

    pub fn config(&self) -> &S3SyncConfig {
        &self.cfg
    }

    /// Creates the bucket (`PUT /<bucket>`) if not already present (idempotent on `200`/`409`).
    pub fn create_bucket_if_missing(&self) -> Result<(), LakehouseError> {
        let uri_path = format!("/{}", uri_encode_component(self.cfg.bucket.trim()));
        let resp = self.signed_request(HttpMethod::Put, &uri_path, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 409) {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!(
            "S3 create bucket '{}' failed HTTP {}: {}",
            self.cfg.bucket,
            resp.status,
            resp.body_lossy()
        )))
    }

    fn full_key(&self, rel_path: &str) -> Result<String, LakehouseError> {
        let rel = normalize_rel_path(rel_path)?;
        if self.norm_prefix.is_empty() {
            Ok(rel)
        } else if rel.is_empty() {
            Ok(self.norm_prefix.clone())
        } else {
            Ok(format!("{}/{rel}", self.norm_prefix))
        }
    }

    fn strip_prefix<'a>(&self, full_key: &'a str) -> Option<&'a str> {
        if self.norm_prefix.is_empty() {
            Some(full_key)
        } else {
            full_key
                .strip_prefix(&self.norm_prefix)
                .and_then(|rest| rest.strip_prefix('/'))
        }
    }

    fn object_uri_path(&self, rel_path: &str) -> Result<String, LakehouseError> {
        let key = self.full_key(rel_path)?;
        if key.is_empty() {
            return Err(LakehouseError::InvalidInput("empty S3 object key".into()));
        }
        Ok(format!(
            "/{}/{}",
            uri_encode_component(self.cfg.bucket.trim()),
            uri_encode_path(&key)
        ))
    }

    fn signed_request(
        &self,
        method: HttpMethod,
        encoded_uri_path: &str,
        query_params: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        let mut sorted_q: Vec<(String, String)> = query_params
            .iter()
            .map(|(k, v)| (uri_encode_component(k), uri_encode_component(v)))
            .collect();
        sorted_q.sort();
        let canonical_query = sorted_q
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        let full_url = if canonical_query.is_empty() {
            format!("{}{}", self.endpoint_base, encoded_uri_path)
        } else {
            format!("{}{}?{}", self.endpoint_base, encoded_uri_path, canonical_query)
        };

        let mut req_headers: Vec<(String, String)> = Vec::with_capacity(extra_headers.len() + 5);
        for (k, v) in extra_headers {
            req_headers.push(((*k).to_string(), (*v).to_string()));
        }

        if let (Some(ak), Some(sk)) = (
            self.cfg.access_key.as_deref().filter(|s| !s.is_empty()),
            self.cfg.secret_key.as_deref().filter(|s| !s.is_empty()),
        ) {
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            let (amz_date, date_stamp) = format_amz_date(now_secs);
            let sig = sign_s3_v4(
                method.as_str(),
                encoded_uri_path,
                &canonical_query,
                &self.host_header,
                extra_headers,
                body,
                &amz_date,
                &date_stamp,
                &self.cfg.region,
                ak,
                sk,
                self.cfg.session_token.as_deref(),
            );
            req_headers.push(("x-amz-content-sha256".into(), sig.payload_hash));
            req_headers.push(("x-amz-date".into(), amz_date));
            if let Some(ref tok) = self.cfg.session_token {
                req_headers.push(("x-amz-security-token".into(), tok.clone()));
            }
            req_headers.push(("Authorization".into(), sig.authorization));
        }

        let header_refs: Vec<(&str, &str)> =
            req_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.http.send(method, &full_url, &HttpAuth::None, &header_refs, body)
    }
}

impl SyncObjectBackend for S3SyncBackend {
    fn root_uri(&self) -> &str {
        &self.root_uri
    }

    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        if resp.status == 200 {
            return Ok(resp.body);
        }
        Err(LakehouseError::Transport(format!(
            "S3 GET '{rel_path}' failed HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )))
    }

    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Get, &uri, &[], &[], b"")?;
        match resp.status {
            200 => Ok(Some(resp.body)),
            404 => Ok(None),
            st => Err(LakehouseError::Transport(format!(
                "S3 GET '{rel_path}' failed HTTP {st}: {}",
                resp.body_lossy()
            ))),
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
        if matches!(resp.status, 200 | 201 | 204) {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!(
            "S3 PUT '{rel_path}' failed HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )))
    }

    fn put_if_absent(
        &self,
        rel_path: &str,
        bytes: &[u8],
        expected_version: u64,
        next_version: u64,
    ) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp =
            self.signed_request(HttpMethod::Put, &uri, &[], &[("If-None-Match", "*")], bytes)?;
        match resp.status {
            200 | 201 | 204 => Ok(()),
            409 | 412 => Err(LakehouseError::OptimisticLockConflict {
                expected_version,
                next_version,
            }),
            st => Err(LakehouseError::Transport(format!(
                "S3 conditional PUT '{rel_path}' failed HTTP {st}: {}",
                resp.body_lossy()
            ))),
        }
    }

    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError> {
        let uri = self.object_uri_path(rel_path)?;
        let resp = self.signed_request(HttpMethod::Delete, &uri, &[], &[], b"")?;
        if matches!(resp.status, 200 | 204 | 404) {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!(
            "S3 DELETE '{rel_path}' failed HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )))
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let full_prefix = self.full_key(prefix)?;
        let bucket_uri = format!("/{}", uri_encode_component(self.cfg.bucket.trim()));
        let mut out = Vec::new();
        let mut token: Option<String> = None;

        for _ in 0..1024 {
            let mut params = vec![("list-type", "2"), ("prefix", full_prefix.as_str())];
            if let Some(ref t) = token {
                params.push(("continuation-token", t.as_str()));
            }
            let resp = self.signed_request(HttpMethod::Get, &bucket_uri, &params, &[], b"")?;
            if resp.status == 404 {
                break;
            }
            if resp.status != 200 {
                return Err(LakehouseError::Transport(format!(
                    "S3 ListObjectsV2 failed HTTP {}: {}",
                    resp.status,
                    resp.body_lossy()
                )));
            }
            let xml = resp.body_lossy();
            let (items, next_tok) = parse_list_objects_v2_xml(&xml);
            for item in items {
                if let Some(rel) = self.strip_prefix(&item.key) {
                    if !rel.is_empty() {
                        out.push(ObjectMetaInfo {
                            key: rel.to_string(),
                            size: item.size,
                            last_modified_ms: item.last_modified_ms,
                        });
                    }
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
