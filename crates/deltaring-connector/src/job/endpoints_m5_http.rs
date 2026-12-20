//! Generic REST / Webhook Bulk HTTP Sink Config (`job::endpoints_m5_http`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_api_key_header() -> String { "X-API-Key".into() }
fn d_hmac_header() -> String { "X-DeltaRing-Signature".into() }
fn d_idemp_header() -> Option<String> { Some("Idempotency-Key".into()) }
fn d_max_batch_rows() -> usize { 1_000 }
fn d_max_batch_bytes() -> usize { 2 * 1024 * 1024 }
fn d_workers() -> usize { 4 }
fn d_retry_statuses() -> Vec<u16> { vec![429, 500, 502, 503, 504] }
fn d_max_retries() -> u32 { 5 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 30_000 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpSinkMethod {
    #[default]
    Post,
    Put,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpSinkBodyFormat {
    #[default]
    JsonArray,
    Ndjson,
    CdcJson,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpSinkAuthMode {
    #[default]
    None,
    Basic,
    Bearer,
    ApiKey,
    HmacSha256,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSinkConfig {
    pub url: String,
    #[serde(default)]
    pub health_url: Option<String>,
    #[serde(default)]
    pub method: HttpSinkMethod,
    #[serde(default)]
    pub body_format: HttpSinkBodyFormat,
    #[serde(default)]
    pub auth_mode: HttpSinkAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default)]
    pub api_key: Option<RedactedString>,
    #[serde(default = "d_api_key_header")]
    pub api_key_header: String,
    #[serde(default)]
    pub hmac_secret: Option<RedactedString>,
    #[serde(default = "d_hmac_header")]
    pub hmac_header: String,
    #[serde(default = "d_idemp_header")]
    pub idempotency_header: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, RedactedString>,
    #[serde(default = "d_max_batch_rows")]
    pub max_batch_rows: usize,
    #[serde(default = "d_max_batch_bytes")]
    pub max_batch_bytes: usize,
    #[serde(default = "d_workers")]
    pub parallel_workers: usize,
    #[serde(default = "d_retry_statuses")]
    pub retry_statuses: Vec<u16>,
    #[serde(default = "d_max_retries")]
    pub max_retries: u32,
    #[serde(default)]
    pub drop_column_policy: DropPolicySpec,
    #[serde(default)]
    pub require_exact_once: bool,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

fn push_opt<'a>(opt: &'a Option<RedactedString>, out: &mut Vec<&'a str>) {
    if let Some(ref s) = opt {
        if !s.as_str().is_empty() {
            out.push(s.as_str());
        }
    }
}

const MAX_HTTP_PARALLEL_WORKERS: usize = 64;
const MAX_HTTP_RETRIES: u32 = 64;

fn validate_http_url_syntax(ctx: &str, raw: &str) -> Result<(), ConnectorError> {
    let t = raw.trim();
    if t.is_empty() || t.contains('\r') || t.contains('\n') || t.contains('\0') {
        return Err(ConnectorError::InvalidInput(format!("{ctx} URL is empty or contains forbidden CR/LF/NUL")));
    }
    let lower = t.to_ascii_lowercase();
    let rest = if let Some(r) = lower.strip_prefix("https://") {
        r
    } else if let Some(r) = lower.strip_prefix("http://") {
        r
    } else if lower.contains("://") {
        return Err(ConnectorError::InvalidInput(format!("{ctx} URL must use http:// or https:// scheme")));
    } else {
        lower.as_str()
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    if host_port.is_empty() || host_port.chars().any(char::is_whitespace) {
        return Err(ConnectorError::InvalidInput(format!("{ctx} URL has missing or invalid host")));
    }
    Ok(())
}

fn validate_http_hdr_name(ctx: &str, name: &str) -> Result<(), ConnectorError> {
    let n = name.trim();
    if n.is_empty() || n.bytes().any(|b| b <= 0x20 || b >= 0x7f || matches!(b, b':' | b'\r' | b'\n')) {
        return Err(ConnectorError::InvalidInput(format!("{ctx}: invalid HTTP header name '{n}'")));
    }
    Ok(())
}

fn validate_http_hdr_val(ctx: &str, val: &str) -> Result<(), ConnectorError> {
    if val.contains('\r') || val.contains('\n') || val.contains('\0') {
        return Err(ConnectorError::InvalidInput(format!("{ctx}: CR/LF/NUL forbidden in HTTP header value")));
    }
    Ok(())
}

impl HttpSinkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        validate_http_url_syntax("sink.http", &self.url)?;
        if self.max_batch_rows == 0
            || self.max_batch_bytes < 256
            || self.parallel_workers == 0
            || self.parallel_workers > MAX_HTTP_PARALLEL_WORKERS
            || self.max_retries > MAX_HTTP_RETRIES
            || self.connect_timeout_ms == 0
            || self.io_timeout_ms == 0
        {
            return Err(ConnectorError::InvalidInput(
                "sink.http batch, worker (1..=64), retry (<=64), or timeout bounds invalid".into(),
            ));
        }
        match self.auth_mode {
            HttpSinkAuthMode::None => {}
            HttpSinkAuthMode::Basic => {
                let user = self.user.as_deref().unwrap_or("");
                if user.trim().is_empty() {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=basic requires non-empty user".into()));
                }
                validate_http_hdr_val("sink.http.user", user)?;
                if let Some(ref p) = self.password {
                    validate_http_hdr_val("sink.http.password", p.as_str())?;
                }
            }
            HttpSinkAuthMode::Bearer => {
                let Some(ref tok) = self.token else {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=bearer requires non-empty token".into()));
                };
                if tok.as_str().trim().is_empty() {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=bearer requires non-empty token".into()));
                }
                validate_http_hdr_val("sink.http.token", tok.as_str())?;
            }
            HttpSinkAuthMode::ApiKey => {
                let key = self.api_key.as_ref().filter(|k| !k.as_str().trim().is_empty())
                    .or_else(|| self.token.as_ref().filter(|k| !k.as_str().trim().is_empty()));
                let Some(k) = key else {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=api_key requires non-empty api_key/token and api_key_header".into()));
                };
                validate_http_hdr_name("sink.http.api_key_header", &self.api_key_header)?;
                validate_http_hdr_val("sink.http.api_key", k.as_str())?;
            }
            HttpSinkAuthMode::HmacSha256 => {
                if self.hmac_secret.as_ref().is_none_or(|s| s.as_str().is_empty()) {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=hmac_sha256 requires non-empty hmac_secret and hmac_header".into()));
                }
                validate_http_hdr_name("sink.http.hmac_header", &self.hmac_header)?;
            }
        }
        if let Some(ref ih) = self.idempotency_header {
            if !ih.trim().is_empty() {
                validate_http_hdr_name("sink.http.idempotency_header", ih)?;
            }
        }
        for (k, v) in &self.headers {
            validate_http_hdr_name("sink.http.headers", k)?;
            validate_http_hdr_val("sink.http.headers", v.as_str())?;
        }
        validate_opt_tls_http_url(self.tls.as_ref(), "sink.http", &self.url)?;
        if let Some(ref hu) = self.health_url {
            if !hu.trim().is_empty() {
                validate_http_url_syntax("sink.http.health_url", hu)?;
                validate_opt_tls_http_url(self.tls.as_ref(), "sink.http.health_url", hu)?;
            }
        }
        Ok(())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.password, out);
        push_opt(&self.token, out);
        push_opt(&self.api_key, out);
        push_opt(&self.hmac_secret, out);
        for v in self.headers.values() {
            if !v.as_str().is_empty() {
                out.push(v.as_str());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_cfg() -> HttpSinkConfig {
        serde_json::from_value(serde_json::json!({
            "url": "https://api.example.test/v1/ingest"
        }))
        .expect("default http sink cfg")
    }

    #[test]
    fn http_sink_validate_caps_workers_retries_and_rejects_crlf_headers_and_bad_urls() {
        let mut cfg = sample_cfg();
        assert!(cfg.validate().is_ok());

        cfg.parallel_workers = 65;
        assert!(cfg.validate().is_err());
        cfg.parallel_workers = 64;
        assert!(cfg.validate().is_ok());

        cfg.max_retries = 65;
        assert!(cfg.validate().is_err());
        cfg.max_retries = 64;
        assert!(cfg.validate().is_ok());

        cfg.headers.insert("X-Test".into(), RedactedString::new("ok\r\nInjected: 1"));
        assert!(cfg.validate().is_err());
        cfg.headers.clear();

        cfg.headers.insert("Bad Name".into(), RedactedString::new("v"));
        assert!(cfg.validate().is_err());
        cfg.headers.clear();

        cfg.url = "https://api.example.test/v1\r\nX: y".into();
        assert!(cfg.validate().is_err());
        cfg.url = "ftp://api.example.test/v1".into();
        assert!(cfg.validate().is_err());
    }
}
