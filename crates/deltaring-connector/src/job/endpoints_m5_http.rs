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

impl HttpSinkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.url.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("sink.http requires non-empty url".into()));
        }
        if self.max_batch_rows == 0
            || self.max_batch_bytes < 256
            || self.parallel_workers == 0
            || self.connect_timeout_ms == 0
            || self.io_timeout_ms == 0
        {
            return Err(ConnectorError::InvalidInput(
                "sink.http batch, worker, and timeout bounds invalid".into(),
            ));
        }
        match self.auth_mode {
            HttpSinkAuthMode::None => {}
            HttpSinkAuthMode::Basic => {
                if self.user.as_deref().unwrap_or("").trim().is_empty() {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=basic requires non-empty user".into()));
                }
            }
            HttpSinkAuthMode::Bearer => {
                if self.token.as_ref().is_none_or(|t| t.as_str().trim().is_empty()) {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=bearer requires non-empty token".into()));
                }
            }
            HttpSinkAuthMode::ApiKey => {
                let has_key = self.api_key.as_ref().or(self.token.as_ref()).is_some_and(|k| !k.as_str().trim().is_empty());
                if !has_key || self.api_key_header.trim().is_empty() {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=api_key requires non-empty api_key/token and api_key_header".into()));
                }
            }
            HttpSinkAuthMode::HmacSha256 => {
                if self.hmac_secret.as_ref().is_none_or(|s| s.as_str().is_empty()) || self.hmac_header.trim().is_empty() {
                    return Err(ConnectorError::InvalidInput("sink.http auth_mode=hmac_sha256 requires non-empty hmac_secret and hmac_header".into()));
                }
            }
        }
        validate_opt_tls_http_url(self.tls.as_ref(), "sink.http", &self.url)?;
        if let Some(ref hu) = self.health_url {
            if !hu.trim().is_empty() {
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
