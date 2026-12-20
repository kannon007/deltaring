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

fn is_snowflake_region_segment(seg: &str) -> bool {
    seg.contains('-')
        || matches!(
            seg.to_ascii_lowercase().as_str(),
            "global" | "privatelink" | "aws" | "gcp" | "azure" | "gov"
        )
}

/// Validates a Snowflake account identifier (`[A-Za-z0-9._-]+`, preventing URL/SSRF injection).
pub fn validate_snowflake_account(ctx: &str, account: &str) -> Result<(), ConnectorError> {
    let t = account.trim();
    if t.is_empty()
        || t.len() > 255
        || t.contains("..")
        || !t.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        || !t.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        || !t.as_bytes().last().is_some_and(u8::is_ascii_alphanumeric)
    {
        return Err(ConnectorError::InvalidInput(format!(
            "{ctx}.account must contain only [A-Za-z0-9._-] without leading/trailing punctuation"
        )));
    }
    Ok(())
}

/// Formats a Snowflake account identifier as its TLS-safe hostname prefix (`_` -> `-`,
/// and `orgname.account_name` -> `orgname-account-name` while keeping `locator.region.cloud` intact).
pub fn snowflake_account_hostname_prefix(account: &str) -> String {
    let t = account.trim();
    let parts: Vec<&str> = t.split('.').collect();
    if parts.len() == 2 && !is_snowflake_region_segment(parts[1]) {
        format!("{}-{}", parts[0].replace('_', "-"), parts[1].replace('_', "-"))
    } else {
        t.replace('_', "-")
    }
}

/// Validates a Snowflake `external_stage` identifier (optional `@`, `db.schema.stage`, optional `/prefix`).
pub fn validate_snowflake_external_stage(ctx: &str, raw: &str) -> Result<(), ConnectorError> {
    let t = raw.trim().trim_start_matches('@');
    if t.is_empty() || t.contains('\r') || t.contains('\n') || t.contains('\0') {
        return Err(ConnectorError::InvalidInput(format!("{ctx} must be a non-empty stage identifier")));
    }
    let (stage_part, prefix_part) = match t.split_once('/') {
        Some((s, p)) => (s, Some(p)),
        None => (t, None),
    };
    let segs: Vec<&str> = stage_part.split('.').collect();
    if segs.is_empty() || segs.len() > 3 {
        return Err(ConnectorError::InvalidInput(format!(
            "{ctx} must have 1 to 3 dot-separated Snowflake identifier segments"
        )));
    }
    for seg in segs {
        if seg.is_empty()
            || !seg.as_bytes()[0].is_ascii_alphabetic() && seg.as_bytes()[0] != b'_'
            || !seg.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
        {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx} contains invalid Snowflake stage identifier segment"
            )));
        }
    }
    if let Some(pfx) = prefix_part {
        let p = pfx.trim_matches('/');
        if !p.is_empty()
            && (p.split('/').any(|s| s.is_empty() || s == "." || s == "..")
                || !p.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/')))
        {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx} contains invalid stage prefix path"
            )));
        }
    }
    Ok(())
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
        format!("https://{}.snowflakecomputing.com", snowflake_account_hostname_prefix(&self.account))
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
        validate_snowflake_account("source.snowflake", &self.account)?;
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
        format!("https://{}.snowflakecomputing.com", snowflake_account_hostname_prefix(&self.account))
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
        validate_snowflake_account("sink.snowflake", &self.account)?;
        if self.max_sql_rows_per_stmt == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "sink.snowflake max_sql_rows_per_stmt and timeouts must be > 0".into(),
            ));
        }
        validate_sf_key("sink.snowflake", self.private_key_path.as_ref(), self.private_key_pem.as_ref())?;
        if self.load_mode == SnowflakeLoadMode::ExternalS3Stage {
            let stage = self.external_stage.as_deref().unwrap_or("");
            if stage.trim().is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "sink.snowflake load_mode=external_s3_stage requires non-empty external_stage".into(),
                ));
            }
            validate_snowflake_external_stage("sink.snowflake.external_stage", stage)?;
            let Some(ref s3) = self.s3 else {
                return Err(ConnectorError::InvalidInput(
                    "sink.snowflake load_mode=external_s3_stage requires 's3' config".into(),
                ));
            };
            s3.validate("sink.snowflake.s3")?;
        } else {
            if let Some(ref stage) = self.external_stage {
                if !stage.trim().is_empty() {
                    validate_snowflake_external_stage("sink.snowflake.external_stage", stage)?;
                }
            }
            if let Some(ref s3) = self.s3 {
                s3.validate("sink.snowflake.s3")?;
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snowflake_account_validation_tls_hostname_and_stage_validation() {
        assert!(validate_snowflake_account("sf", "xy12345.us-east-1.aws").is_ok());
        assert!(validate_snowflake_account("sf", "my_org.my_acct").is_ok());
        assert!(validate_snowflake_account("sf", "my_org-my_acct").is_ok());
        assert!(validate_snowflake_account("sf", "evil.com@attacker").is_err());
        assert!(validate_snowflake_account("sf", "acct/path").is_err());
        assert!(validate_snowflake_account("sf", "acct#frag").is_err());
        assert!(validate_snowflake_account("sf", "a..b").is_err());

        assert_eq!(snowflake_account_hostname_prefix("my_org-my_acct"), "my-org-my-acct");
        assert_eq!(snowflake_account_hostname_prefix("my_org.my_acct"), "my-org-my-acct");
        assert_eq!(snowflake_account_hostname_prefix("xy12345.us-east-1.aws"), "xy12345.us-east-1.aws");
        assert_eq!(snowflake_account_hostname_prefix("xy12345.us-east-1"), "xy12345.us-east-1");

        assert!(validate_snowflake_external_stage("st", "MY_S3_STAGE").is_ok());
        assert!(validate_snowflake_external_stage("st", "@DB.PUBLIC.MY_STAGE/sub/pfx").is_ok());
        assert!(validate_snowflake_external_stage("st", "MY_STAGE; DROP TABLE x").is_err());
        assert!(validate_snowflake_external_stage("st", "MY_STAGE/../escape").is_err());
        assert!(validate_snowflake_external_stage("st", "MY_STAGE' OR '1'='1").is_err());
    }
}
