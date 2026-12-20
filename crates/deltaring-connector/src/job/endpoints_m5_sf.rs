//! Snowflake SQL REST API v2 Declarative Source & Sink Configs (`job::endpoints_m5_sf`).

#![forbid(unsafe_code)]

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::s3_spec::S3EndpointSpec;
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_public_schema() -> String { "PUBLIC".into() }
fn d_split_rows() -> usize { 100_000 }
fn d_max_sql_rows() -> usize { 4_096 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 60_000 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnowflakeLoadMode {
    #[default]
    DirectSql,
    ExternalS3Stage,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnowflakeSourceConfig {
    pub account: String,
    pub user: String,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    pub database: String,
    #[serde(default = "d_public_schema")]
    pub schema: String,
    #[serde(default)]
    pub table: Option<String>,
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    #[serde(default)]
    pub private_key_pem: Option<RedactedString>,
    #[serde(default)]
    pub watermark_column: Option<String>,
    #[serde(default)]
    pub pk_columns: Vec<String>,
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
pub struct SnowflakeSinkConfig {
    pub account: String,
    pub user: String,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    pub database: String,
    #[serde(default = "d_public_schema")]
    pub schema: String,
    #[serde(default)]
    pub table_name: Option<String>,
    #[serde(default)]
    pub private_key_path: Option<PathBuf>,
    #[serde(default)]
    pub private_key_pem: Option<RedactedString>,
    #[serde(default)]
    pub load_mode: SnowflakeLoadMode,
    #[serde(default)]
    pub external_stage: Option<String>,
    #[serde(default)]
    pub s3: Option<S3EndpointSpec>,
    #[serde(default = "d_max_sql_rows")]
    pub max_sql_rows_per_stmt: usize,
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

fn validate_sf_key(
    ctx: &str,
    path: Option<&PathBuf>,
    pem: Option<&RedactedString>,
) -> Result<(), ConnectorError> {
    let has_path = path.is_some_and(|p| !p.as_os_str().is_empty());
    let has_pem = pem.is_some_and(|p| !p.as_str().trim().is_empty());
    if !has_path && !has_pem {
        return Err(ConnectorError::InvalidInput(format!(
            "{ctx} requires private_key_path or private_key_pem for RS256 key-pair auth"
        )));
    }
    Ok(())
}

impl SnowflakeSourceConfig {
    pub fn resolved_base_url(&self) -> String {
        if let Some(ref ep) = self.endpoint_override {
            if !ep.trim().is_empty() {
                return ep.trim_end_matches('/').to_string();
            }
        }
        format!("https://{}.snowflakecomputing.com", self.account.trim())
    }

    pub fn validate(&self, is_streaming: bool) -> Result<(), ConnectorError> {
        if is_streaming {
            return Err(ConnectorError::PreflightRejected(
                "snowflake source only supports full_snapshot and incremental_batch".into(),
            ));
        }
        if self.account.trim().is_empty()
            || self.user.trim().is_empty()
            || self.database.trim().is_empty()
            || self.schema.trim().is_empty()
        {
            return Err(ConnectorError::InvalidInput(
                "source.snowflake requires non-empty account, user, database, and schema".into(),
            ));
        }
        if self.split_rows == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "source.snowflake split_rows and timeouts must be > 0".into(),
            ));
        }
        validate_sf_key("source.snowflake", self.private_key_path.as_ref(), self.private_key_pem.as_ref())?;
        validate_opt_tls_http_url(self.tls.as_ref(), "source.snowflake", &self.resolved_base_url())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.private_key_pem, out);
    }
}

impl SnowflakeSinkConfig {
    pub fn resolved_base_url(&self) -> String {
        if let Some(ref ep) = self.endpoint_override {
            if !ep.trim().is_empty() {
                return ep.trim_end_matches('/').to_string();
            }
        }
        format!("https://{}.snowflakecomputing.com", self.account.trim())
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.account.trim().is_empty()
            || self.user.trim().is_empty()
            || self.database.trim().is_empty()
            || self.schema.trim().is_empty()
        {
            return Err(ConnectorError::InvalidInput(
                "sink.snowflake requires non-empty account, user, database, and schema".into(),
            ));
        }
        if self.max_sql_rows_per_stmt == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "sink.snowflake max_sql_rows_per_stmt and timeouts must be > 0".into(),
            ));
        }
        validate_sf_key("sink.snowflake", self.private_key_path.as_ref(), self.private_key_pem.as_ref())?;
        if self.load_mode == SnowflakeLoadMode::ExternalS3Stage {
            if self.external_stage.as_deref().unwrap_or("").trim().is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "sink.snowflake load_mode=external_s3_stage requires non-empty external_stage".into(),
                ));
            }
            let Some(ref s3) = self.s3 else {
                return Err(ConnectorError::InvalidInput(
                    "sink.snowflake load_mode=external_s3_stage requires 's3' config".into(),
                ));
            };
            s3.validate("sink.snowflake.s3")?;
        } else if let Some(ref s3) = self.s3 {
            s3.validate("sink.snowflake.s3")?;
        }
        validate_opt_tls_http_url(self.tls.as_ref(), "sink.snowflake", &self.resolved_base_url())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.private_key_pem, out);
        if let Some(ref s3) = self.s3 {
            s3.push_secrets(out);
        }
    }
}
