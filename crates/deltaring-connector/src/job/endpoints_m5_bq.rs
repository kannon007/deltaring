//! Google BigQuery Declarative Source & Sink Configs (`job::endpoints_m5_bq`).

#![forbid(unsafe_code)]

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_location() -> String { "US".into() }
fn d_page_rows() -> usize { 10_000 }
fn d_split_rows() -> usize { 100_000 }
fn d_staging_exp() -> u64 { 3_600 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 60_000 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BigQueryAuthMode {
    #[default]
    ServiceAccount,
    GceMetadata,
    BearerToken,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BigQueryLoadFormat {
    #[default]
    Parquet,
    Ndjson,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BigQueryWriteStrategy {
    #[default]
    LoadJob,
    StreamingInsert,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BigQuerySourceConfig {
    pub project_id: String,
    pub dataset: String,
    pub table: String,
    #[serde(default = "d_location")]
    pub location: String,
    #[serde(default)]
    pub auth_mode: BigQueryAuthMode,
    #[serde(default)]
    pub credentials_path: Option<PathBuf>,
    #[serde(default)]
    pub credentials_json: Option<RedactedString>,
    #[serde(default)]
    pub bearer_token: Option<RedactedString>,
    #[serde(default)]
    pub watermark_column: Option<String>,
    #[serde(default)]
    pub pk_columns: Vec<String>,
    #[serde(default = "d_page_rows")]
    pub page_rows: usize,
    #[serde(default = "d_split_rows")]
    pub split_rows: usize,
    #[serde(default)]
    pub endpoint_override: Option<String>,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BigQuerySinkConfig {
    pub project_id: String,
    pub dataset: String,
    #[serde(default)]
    pub table_name: Option<String>,
    #[serde(default = "d_location")]
    pub location: String,
    #[serde(default)]
    pub auth_mode: BigQueryAuthMode,
    #[serde(default)]
    pub credentials_path: Option<PathBuf>,
    #[serde(default)]
    pub credentials_json: Option<RedactedString>,
    #[serde(default)]
    pub bearer_token: Option<RedactedString>,
    #[serde(default)]
    pub load_format: BigQueryLoadFormat,
    #[serde(default)]
    pub write_strategy: BigQueryWriteStrategy,
    #[serde(default = "d_staging_exp")]
    pub staging_expiration_secs: u64,
    #[serde(default)]
    pub drop_column_policy: DropPolicySpec,
    #[serde(default)]
    pub require_exact_once: bool,
    #[serde(default)]
    pub endpoint_override: Option<String>,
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

fn validate_bq_auth(
    ctx: &str,
    mode: BigQueryAuthMode,
    cred_path: Option<&PathBuf>,
    cred_json: Option<&RedactedString>,
    bearer: Option<&RedactedString>,
) -> Result<(), ConnectorError> {
    match mode {
        BigQueryAuthMode::ServiceAccount => {
            let has_path = cred_path.is_some_and(|p| !p.as_os_str().is_empty());
            let has_json = cred_json.is_some_and(|s| !s.as_str().trim().is_empty());
            if !has_path && !has_json {
                return Err(ConnectorError::InvalidInput(format!(
                    "{ctx} with auth_mode=service_account requires credentials_path or credentials_json"
                )));
            }
        }
        BigQueryAuthMode::BearerToken => {
            if bearer.is_none_or(|b| b.as_str().trim().is_empty()) {
                return Err(ConnectorError::InvalidInput(format!(
                    "{ctx} with auth_mode=bearer_token requires non-empty bearer_token"
                )));
            }
        }
        BigQueryAuthMode::GceMetadata => {}
    }
    Ok(())
}

impl BigQuerySourceConfig {
    pub fn resolved_base_url(&self) -> &str {
        self.endpoint_override
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("https://bigquery.googleapis.com")
    }

    pub fn validate(&self, is_streaming: bool) -> Result<(), ConnectorError> {
        if is_streaming {
            return Err(ConnectorError::PreflightRejected(
                "bigquery source only supports full_snapshot and incremental_batch".into(),
            ));
        }
        if self.project_id.trim().is_empty() || self.dataset.trim().is_empty() || self.table.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "source.bigquery requires non-empty project_id, dataset, and table".into(),
            ));
        }
        if self.page_rows == 0 || self.split_rows == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "source.bigquery page_rows, split_rows, and timeouts must be > 0".into(),
            ));
        }
        validate_bq_auth(
            "source.bigquery",
            self.auth_mode,
            self.credentials_path.as_ref(),
            self.credentials_json.as_ref(),
            self.bearer_token.as_ref(),
        )?;
        validate_opt_tls_http_url(self.tls.as_ref(), "source.bigquery", self.resolved_base_url())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.credentials_json, out);
        push_opt(&self.bearer_token, out);
    }
}

impl BigQuerySinkConfig {
    pub fn resolved_base_url(&self) -> &str {
        self.endpoint_override
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("https://bigquery.googleapis.com")
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.project_id.trim().is_empty() || self.dataset.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "sink.bigquery requires non-empty project_id and dataset".into(),
            ));
        }
        if self.staging_expiration_secs == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "sink.bigquery staging_expiration_secs and timeouts must be > 0".into(),
            ));
        }
        validate_bq_auth(
            "sink.bigquery",
            self.auth_mode,
            self.credentials_path.as_ref(),
            self.credentials_json.as_ref(),
            self.bearer_token.as_ref(),
        )?;
        validate_opt_tls_http_url(self.tls.as_ref(), "sink.bigquery", self.resolved_base_url())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.credentials_json, out);
        push_opt(&self.bearer_token, out);
    }
}
