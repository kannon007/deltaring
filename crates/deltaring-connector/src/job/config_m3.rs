//! M3 Slice 2 Declarative Job Configuration (`P4` Generic HTTP Micro-Batch Callout).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero concrete HTTP/gateway crate deps, full secret
//! redaction via [`RedactedString`], and `deny_unknown_fields`.

#![forbid(unsafe_code)]

use std::path::PathBuf;

use arrow_schema::DataType;
use serde::{Deserialize, Serialize};

use crate::job::endpoints::RedactedString;
use crate::job::spec::TransformSpec;
use crate::job::tls_config::{validate_opt_tls_http, validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_batch_size() -> usize { 64 }
fn d_max_in_flight() -> usize { 4 }
pub const MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES: usize = 64;
fn d_batch_timeout_ms() -> u64 { 5_000 }
fn d_max_calls() -> u64 { 1_000 }
fn d_max_items() -> u64 { 100_000 }
fn d_response_field() -> String { "values".into() }
fn d_cache_entries() -> usize { 65_536 }
fn d_cache_bytes() -> usize { 32 * 1024 * 1024 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CalloutOutputTypeSpec {
    #[default]
    Float64,
    Int64,
    Utf8View,
    BinaryView,
}

impl CalloutOutputTypeSpec {
    pub fn to_arrow_data_type(self) -> DataType {
        match self {
            Self::Float64 => DataType::Float64,
            Self::Int64 => DataType::Int64,
            Self::Utf8View => DataType::Utf8View,
            Self::BinaryView => DataType::BinaryView,
        }
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CalloutDegradePolicySpec {
    #[default]
    MarkDlq,
    NullFallback,
}

/// Declarative `transform.callout` configuration for `P4` Generic HTTP/JSON Micro-Batch Callout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalloutTransformConfig {
    pub url: String,
    pub input_columns: Vec<String>,
    pub output_column: String,
    #[serde(default)]
    pub output_type: CalloutOutputTypeSpec,
    #[serde(default = "d_batch_size")]
    pub batch_size: usize,
    #[serde(default = "d_max_in_flight")]
    pub max_in_flight_batches: usize,
    #[serde(default = "d_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
    #[serde(default = "d_max_calls")]
    pub max_session_calls: u64,
    #[serde(default = "d_max_items")]
    pub max_session_items: u64,
    #[serde(default)]
    pub degrade_policy: CalloutDegradePolicySpec,
    #[serde(default)]
    pub auth_header: Option<RedactedString>,
    #[serde(default = "d_response_field")]
    pub response_field: String,
    #[serde(default = "d_cache_entries")]
    pub cache_max_entries: usize,
    #[serde(default = "d_cache_bytes")]
    pub cache_max_bytes: usize,
    #[serde(default)]
    pub replay_cache_path: Option<PathBuf>,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

impl CalloutTransformConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        let trimmed_url = self.url.trim();
        if self.replay_cache_path.is_none() {
            if trimmed_url.is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "transform.callout.url must be non-empty".into(),
                ));
            }
            if trimmed_url.contains('\r') || trimmed_url.contains('\n') {
                return Err(ConnectorError::InvalidInput(
                    "transform.callout.url must not contain CR/LF".into(),
                ));
            }
            validate_opt_tls_http_url(self.tls.as_ref(), "transform.callout", trimmed_url)?;
        } else {
            validate_opt_tls_http(self.tls.as_ref(), "transform.callout")?;
        }
        if self.input_columns.is_empty() {
            return Err(ConnectorError::InvalidInput(
                "transform.callout.input_columns must be non-empty".into(),
            ));
        }
        if self.output_column.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "transform.callout.output_column must be non-empty".into(),
            ));
        }
        for col in &self.input_columns {
            if col.trim().is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "transform.callout.input_columns contains a blank column name".into(),
                ));
            }
            if col == &self.output_column {
                return Err(ConnectorError::InvalidInput(format!(
                    "transform.callout.output_column '{}' collides with input_columns",
                    self.output_column
                )));
            }
        }
        if !(1..=1024).contains(&self.batch_size) {
            return Err(ConnectorError::InvalidInput(
                "transform.callout.batch_size must be in 1..=1024".into(),
            ));
        }
        if self.max_in_flight_batches == 0
            || self.max_in_flight_batches > MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES
            || self.batch_timeout_ms == 0
        {
            return Err(ConnectorError::InvalidInput(format!(
                "transform.callout max_in_flight_batches must be in 1..={MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES} and batch_timeout_ms >= 1"
            )));
        }
        if self.response_field.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "transform.callout.response_field must be non-empty".into(),
            ));
        }
        if self.cache_max_entries == 0 || self.cache_max_bytes < 64 {
            return Err(ConnectorError::InvalidInput(
                "transform.callout cache bounds must be >= 1 entry and >= 64 bytes".into(),
            ));
        }
        if let Some(ref auth) = self.auth_header {
            if auth.as_str().contains('\r') || auth.as_str().contains('\n') {
                return Err(ConnectorError::InvalidInput(
                    "transform.callout.auth_header must not contain CR/LF".into(),
                ));
            }
        }
        Ok(())
    }
}

pub(crate) fn push_callout_secrets<'a>(tx: Option<&'a TransformSpec>, out: &mut Vec<&'a str>) {
    if let Some(h) = tx.and_then(|t| t.callout.as_ref()).and_then(|c| c.auth_header.as_ref()) {
        if !h.as_str().is_empty() {
            out.push(h.as_str());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_pe_8_callout_config_rejects_max_in_flight_batches_above_cap() {
        let mut cfg = CalloutTransformConfig {
            url: ["https://", "callout.example.invalid/score"].concat(),
            input_columns: vec!["sym".into()],
            output_column: "score".into(),
            output_type: CalloutOutputTypeSpec::Float64,
            batch_size: 16,
            max_in_flight_batches: MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES,
            batch_timeout_ms: 500,
            max_session_calls: 10,
            max_session_items: 100,
            degrade_policy: CalloutDegradePolicySpec::MarkDlq,
            auth_header: None,
            response_field: "values".into(),
            cache_max_entries: 64,
            cache_max_bytes: 1024,
            replay_cache_path: None,
            tls: None,
        };
        assert!(cfg.validate().is_ok());
        cfg.max_in_flight_batches = MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES + 1;
        assert!(cfg.validate().is_err());
    }
}
