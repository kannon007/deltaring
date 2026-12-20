//! Elasticsearch / OpenSearch Declarative Source & Sink Configs (`job::endpoints_m4_search`).

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::kafka_spec::{columns_to_arrow_schema, ColumnSpec};
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 30_000 }
fn d_sigv4_svc() -> String { "es".into() }
fn d_sigv4_region() -> String { "us-east-1".into() }
fn d_pit_keep() -> String { "5m".into() }
fn d_slices() -> usize { 4 }
fn d_page_size() -> usize { 4_096 }
fn d_pk_id() -> Vec<String> { vec!["_id".into()] }
fn d_id_delim() -> String { "_".into() }
fn d_refresh() -> String { "false".into() }
fn d_max_bulk_docs() -> usize { 5_000 }
fn d_max_bulk_bytes() -> usize { 5 * 1024 * 1024 }
fn d_workers() -> usize { 4 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchAuthMode {
    #[default]
    None,
    Basic,
    ApiKey,
    Bearer,
    Sigv4,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchSourceConfig {
    pub endpoints: Vec<String>,
    pub index: String,
    #[serde(default)]
    pub auth_mode: SearchAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub api_key: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default = "d_sigv4_svc")]
    pub sigv4_service: String,
    #[serde(default = "d_sigv4_region")]
    pub sigv4_region: String,
    #[serde(default)]
    pub aws_access_key_id: Option<String>,
    #[serde(default)]
    pub aws_secret_access_key: Option<RedactedString>,
    #[serde(default)]
    pub aws_session_token: Option<RedactedString>,
    #[serde(default)]
    pub watermark_field: Option<String>,
    #[serde(default = "d_pit_keep")]
    pub pit_keep_alive: String,
    #[serde(default = "d_slices")]
    pub slices: usize,
    #[serde(default = "d_page_size")]
    pub page_size: usize,
    #[serde(default)]
    pub schema: Vec<ColumnSpec>,
    #[serde(default = "d_pk_id")]
    pub pk_columns: Vec<String>,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchSinkConfig {
    pub endpoints: Vec<String>,
    #[serde(default)]
    pub index: Option<String>,
    #[serde(default)]
    pub auth_mode: SearchAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub api_key: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default = "d_sigv4_svc")]
    pub sigv4_service: String,
    #[serde(default = "d_sigv4_region")]
    pub sigv4_region: String,
    #[serde(default)]
    pub aws_access_key_id: Option<String>,
    #[serde(default)]
    pub aws_secret_access_key: Option<RedactedString>,
    #[serde(default)]
    pub aws_session_token: Option<RedactedString>,
    #[serde(default)]
    pub id_columns: Vec<String>,
    #[serde(default = "d_id_delim")]
    pub id_delimiter: String,
    #[serde(default)]
    pub partial_update: bool,
    #[serde(default = "d_refresh")]
    pub refresh: String,
    #[serde(default = "d_max_bulk_docs")]
    pub max_bulk_docs: usize,
    #[serde(default = "d_max_bulk_bytes")]
    pub max_bulk_bytes: usize,
    #[serde(default = "d_workers")]
    pub parallel_workers: usize,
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

impl SearchSourceConfig {
    pub fn validate(&self, is_streaming: bool) -> Result<(), ConnectorError> {
        if is_streaming {
            return Err(ConnectorError::PreflightRejected(
                "elasticsearch/opensearch source only supports full_snapshot and incremental_batch".into(),
            ));
        }
        if self.endpoints.is_empty() || self.endpoints.iter().any(|e| e.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput("source.elasticsearch requires non-empty endpoints".into()));
        }
        if self.index.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("source.elasticsearch requires non-empty index".into()));
        }
        if self.slices == 0 || self.page_size == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("source.elasticsearch slices, page_size, and timeouts must be > 0".into()));
        }
        if !self.schema.is_empty() {
            let _ = columns_to_arrow_schema(&self.schema)?;
        }
        for ep in &self.endpoints {
            validate_opt_tls_http_url(self.tls.as_ref(), "source.elasticsearch", ep)?;
        }
        Ok(())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.password, out);
        push_opt(&self.api_key, out);
        push_opt(&self.token, out);
        push_opt(&self.aws_secret_access_key, out);
        push_opt(&self.aws_session_token, out);
    }
}

impl SearchSinkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.endpoints.is_empty() || self.endpoints.iter().any(|e| e.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput("sink.elasticsearch requires non-empty endpoints".into()));
        }
        if self.max_bulk_docs == 0 || self.max_bulk_bytes < 1024 || self.parallel_workers == 0
            || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0
        {
            return Err(ConnectorError::InvalidInput("sink.elasticsearch bulk/worker/timeout bounds invalid".into()));
        }
        if !matches!(self.refresh.as_str(), "false" | "wait_for" | "true") {
            return Err(ConnectorError::InvalidInput(format!(
                "sink.elasticsearch invalid refresh '{}' (expected false|wait_for|true)", self.refresh
            )));
        }
        for ep in &self.endpoints {
            validate_opt_tls_http_url(self.tls.as_ref(), "sink.elasticsearch", ep)?;
        }
        Ok(())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.password, out);
        push_opt(&self.api_key, out);
        push_opt(&self.token, out);
        push_opt(&self.aws_secret_access_key, out);
        push_opt(&self.aws_session_token, out);
    }
}
