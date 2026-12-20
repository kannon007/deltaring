//! Generic REST / Webhook Parallel Bulk HTTP Sink (`deltaring-connectors::http_sink`).
//!
//! Pure Safe-Rust (`#![forbid(unsafe_code)]`, zero `tokio`), zero-DOM streaming JSON/NDJSON/CDC
//! chunk encoding, optional HMAC-SHA256 payload signing, Keep-Alive `std::thread::scope` parallel
//! delivery with deterministic `Idempotency-Key`, bounded `Retry-After` backoff, and live Doctor.

#![forbid(unsafe_code)]

pub mod codec;
pub mod doctor;
pub mod sink;

use std::time::Duration;

use deltaring_connector::{
    redact_secrets, ConnectorError, HttpSinkAuthMode, HttpSinkConfig,
};

use crate::auth_crypto::base64_encode;
use crate::http_sync::{parse_http_url, HttpAuth, HttpClientConfig, SyncHttpClient};

pub use codec::{
    body_format_content_type, sign_hmac_sha256_header, EncodedHttpChunk, HttpChunkEncoder,
    StagedHttpOp,
};
pub use sink::{compute_retry_delay, parse_retry_after, HttpBulkSink};

pub(crate) const HTTP_SINK_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const ERROR_BODY_SNIPPET_BYTES: usize = 512;

/// Pre-validated auth, headers, and redaction table shared by [`HttpBulkSink`] and live doctor.
#[derive(Clone, Debug)]
pub(crate) struct ResolvedHttpMeta {
    pub(crate) auth: HttpAuth,
    pub(crate) base_headers: Vec<(String, String)>,
    pub(crate) has_custom_content_type: bool,
    pub(crate) hmac_header: Option<String>,
    pub(crate) hmac_secret: Option<Vec<u8>>,
    pub(crate) idempotency_header: Option<String>,
    pub(crate) secrets: Vec<String>,
}

impl ResolvedHttpMeta {
    pub(crate) fn from_config(cfg: &HttpSinkConfig) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let _ = parse_http_url(&cfg.url).map_err(|e| ConnectorError::InvalidInput(e.to_string()))?;
        if let Some(ref hu) = cfg.health_url {
            if !hu.trim().is_empty() {
                let _ = parse_http_url(hu)
                    .map_err(|e| ConnectorError::InvalidInput(e.to_string()))?;
            }
        }

        let mut raw_secrets: Vec<&str> = Vec::new();
        cfg.push_secrets(&mut raw_secrets);
        let mut secrets: Vec<String> = raw_secrets
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();

        let mut base_headers: Vec<(String, String)> = Vec::with_capacity(cfg.headers.len() + 2);
        let mut has_custom_content_type = false;

        let mut auth = HttpAuth::None;
        let mut hmac_header = None;
        let mut hmac_secret = None;

        match cfg.auth_mode {
            HttpSinkAuthMode::None => {}
            HttpSinkAuthMode::Basic => {
                let user = cfg.user.as_deref().unwrap_or("").to_string();
                let password = cfg
                    .password
                    .as_ref()
                    .map(|p| p.as_str().to_string())
                    .unwrap_or_default();
                validate_header_value("basic auth user", &user)?;
                validate_header_value("basic auth password", &password)?;
                if !password.is_empty() {
                    let b64 = base64_encode(format!("{user}:{password}").as_bytes());
                    secrets.push(b64);
                }
                auth = HttpAuth::Basic { user, password };
            }
            HttpSinkAuthMode::Bearer => {
                let tok = cfg
                    .token
                    .as_ref()
                    .map(|t| t.as_str().trim().to_string())
                    .unwrap_or_default();
                validate_header_value("bearer token", &tok)?;
                auth = HttpAuth::Bearer(tok);
            }
            HttpSinkAuthMode::ApiKey => {
                let hdr = cfg.api_key_header.trim().to_string();
                let key = cfg
                    .api_key
                    .as_ref()
                    .filter(|k| !k.as_str().trim().is_empty())
                    .or_else(|| cfg.token.as_ref().filter(|k| !k.as_str().trim().is_empty()))
                    .map(|k| k.as_str().trim().to_string())
                    .unwrap_or_default();
                validate_header_pair(&hdr, &key)?;
                base_headers.push((hdr, key));
            }
            HttpSinkAuthMode::HmacSha256 => {
                let hdr = cfg.hmac_header.trim().to_string();
                validate_header_name(&hdr)?;
                let sec = cfg
                    .hmac_secret
                    .as_ref()
                    .map(|s| s.as_str().as_bytes().to_vec())
                    .unwrap_or_default();
                hmac_header = Some(hdr);
                hmac_secret = Some(sec);
            }
        }

        for (k, v) in &cfg.headers {
            let name = k.trim();
            let val = v.as_str();
            validate_header_pair(name, val)?;
            if name.eq_ignore_ascii_case("content-type") {
                has_custom_content_type = true;
            }
            base_headers.push((name.to_string(), val.to_string()));
        }

        let idempotency_header = match cfg.idempotency_header.as_deref().map(str::trim) {
            Some(h) if !h.is_empty() => {
                validate_header_name(h)?;
                Some(h.to_string())
            }
            _ => None,
        };

        // Sort longest-first so compound secrets (e.g. Basic base64) redact before shorter substrings.
        secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        secrets.dedup();

        Ok(Self {
            auth,
            base_headers,
            has_custom_content_type,
            hmac_header,
            hmac_secret,
            idempotency_header,
            secrets,
        })
    }

    pub(crate) fn scrub(&self, msg: String) -> String {
        if self.secrets.is_empty() {
            return msg;
        }
        let refs: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
        redact_secrets(&msg, &refs)
    }
}

pub(crate) fn validate_header_name(name: &str) -> Result<(), ConnectorError> {
    if name.is_empty()
        || name
            .bytes()
            .any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b':' | b'\r' | b'\n'))
    {
        return Err(ConnectorError::InvalidInput(format!(
            "invalid HTTP header name '{name}'"
        )));
    }
    Ok(())
}

pub(crate) fn validate_header_value(ctx: &str, val: &str) -> Result<(), ConnectorError> {
    if val.contains('\r') || val.contains('\n') || val.contains('\0') {
        return Err(ConnectorError::InvalidInput(format!(
            "CR/LF/NUL forbidden in HTTP {ctx}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_header_pair(name: &str, val: &str) -> Result<(), ConnectorError> {
    validate_header_name(name)?;
    validate_header_value("header value", val)
}

pub(crate) fn build_sync_http_client(cfg: &HttpSinkConfig) -> Result<SyncHttpClient, ConnectorError> {
    let client_cfg = HttpClientConfig {
        connect_timeout: Duration::from_millis(cfg.connect_timeout_ms),
        io_timeout: Duration::from_millis(cfg.io_timeout_ms),
        max_response_bytes: HTTP_SINK_MAX_RESPONSE_BYTES,
        max_redirects: 4,
        tls: cfg.tls.clone(),
    };
    SyncHttpClient::new(client_cfg).map_err(|e| ConnectorError::InvalidInput(e.to_string()))
}

/// Formats a URL for diagnostics without leaking query-string tokens or userinfo credentials.
pub(crate) fn sanitize_url_for_log(raw: &str) -> String {
    match parse_http_url(raw) {
        Ok(p) => {
            let host_clean = p
                .host_header
                .rsplit_once('@')
                .map_or(p.host_header.as_str(), |(_, h)| h);
            let path_only = p
                .path_and_query
                .split_once('?')
                .map_or(p.path_and_query.as_str(), |(path, _)| path);
            format!("{}://{}{}", p.scheme.as_str(), host_clean, path_only)
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Extracts a bounded, single-line UTF-8 snippet from an HTTP error body.
pub(crate) fn body_snippet(body: &[u8]) -> String {
    if body.is_empty() {
        return "<empty>".to_string();
    }
    let slice = if body.len() > ERROR_BODY_SNIPPET_BYTES {
        &body[..ERROR_BODY_SNIPPET_BYTES]
    } else {
        body
    };
    let lossy = String::from_utf8_lossy(slice);
    let mut out = String::with_capacity(lossy.len().min(ERROR_BODY_SNIPPET_BYTES) + 3);
    for ch in lossy.chars() {
        if matches!(ch, '\r' | '\n' | '\t') {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    if body.len() > ERROR_BODY_SNIPPET_BYTES {
        out.push_str("...");
    }
    out.trim().to_string()
}
