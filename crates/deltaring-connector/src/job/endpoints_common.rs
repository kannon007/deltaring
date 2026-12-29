//! Shared endpoint scalar helpers, credential redaction, and commit-mode enums.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize};

use crate::model::ConnectorError;
use crate::schema_planner::DropColumnPolicy;

pub(crate) fn d_conn_ms() -> u64 { 5_000 }
pub(crate) fn d_io_ms_10s() -> u64 { 10_000 }
pub(crate) fn d_io_ms_30s() -> u64 { 30_000 }
pub(crate) fn d_io_ms_60s() -> u64 { 60_000 }

pub(crate) fn push_opt_secret<'a>(opt: &'a Option<RedactedString>, out: &mut Vec<&'a str>) {
    if let Some(ref s) = opt {
        if !s.as_str().is_empty() {
            out.push(s.as_str());
        }
    }
}

/// Validates that `raw` is a well-formed `http://` or `https://` URL with a non-empty host.
pub(crate) fn validate_http_url_with_scheme(raw: &str, ctx: &str) -> Result<url::Url, ConnectorError> {
    let trimmed = raw.trim();
    if trimmed.contains('\r') || trimmed.contains('\n') || trimmed.contains('\0') {
        return Err(ConnectorError::InvalidInput(format!("{ctx} URL contains forbidden CR/LF/NUL")));
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| {
        ConnectorError::InvalidInput(format!("{ctx} '{trimmed}' must be a valid 'http://' or 'https://' URL"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none_or(str::is_empty) {
        return Err(ConnectorError::InvalidInput(format!(
            "{ctx} '{trimmed}' must start with 'http://' or 'https://' and include a host"
        )));
    }
    Ok(parsed)
}

/// Credential wrapper that masks its inner secret in `Debug` and `Display`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RedactedString(String);

impl RedactedString {
    pub fn new(s: impl Into<String>) -> Self { Self(s.into()) }
    pub fn as_str(&self) -> &str { &self.0 }
}
impl fmt::Debug for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("\"***\"") }
}
impl fmt::Display for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("***") }
}

pub(crate) fn de_u16_or_str<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum U16OrStr { Num(u16), Str(String) }
    match U16OrStr::deserialize(d)? {
        U16OrStr::Num(v) => Ok(v),
        U16OrStr::Str(s) => s.trim().parse::<u16>().map_err(serde::de::Error::custom),
    }
}

pub(crate) fn de_opt_u16_or_str<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u16>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OptU16 { Null, Num(u16), Str(String) }
    match Option::<OptU16>::deserialize(d)? {
        None | Some(OptU16::Null) => Ok(None),
        Some(OptU16::Num(v)) => Ok(Some(v)),
        Some(OptU16::Str(s)) => s.trim().parse::<u16>().map(Some).map_err(serde::de::Error::custom),
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DropPolicySpec {
    #[default]
    KeepNullable,
    DropColumn,
    Fail,
}

impl DropPolicySpec {
    pub fn into_policy(self) -> DropColumnPolicy {
        match self {
            Self::KeepNullable => DropColumnPolicy::KeepNullable,
            Self::DropColumn => DropColumnPolicy::Apply,
            Self::Fail => DropColumnPolicy::Reject,
        }
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgSinkCommitMode {
    #[default]
    SingleTxnLedger,
    #[serde(rename = "prepared_2pc")]
    Prepared2Pc,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MysqlSinkCommitMode {
    #[default]
    SingleTxnLedger,
    #[serde(rename = "xa_2pc")]
    Xa2Pc,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgFlavorSpec {
    #[default]
    Auto,
    Postgres,
    Rds,
    Polardb,
    Supabase,
    Neon,
    Opengauss,
}
