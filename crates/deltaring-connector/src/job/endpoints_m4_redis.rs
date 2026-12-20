//! Redis / Valkey Declarative Source & Sink Configs (`job::endpoints_m4_redis`).

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{de_u16_or_str, DropPolicySpec, RedactedString};
use crate::job::kafka_spec::{columns_to_arrow_schema, ColumnSpec};
use crate::job::tls_config::{validate_opt_tls_tcp, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_redis_port() -> u16 { 6379 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }
fn d_key_pattern() -> String { "*".into() }
fn d_op_field() -> String { "_op".into() }
fn d_scan_count() -> usize { 1_000 }
fn d_pipe_batch() -> usize { 512 }
fn d_max_pipe_bytes() -> usize { 1_048_576 }
fn d_xread_block_ms() -> u64 { 250 }
fn d_ns() -> String { "redis".into() }
fn d_tbl() -> String { "keys".into() }
fn d_pk_key() -> Vec<String> { vec!["_key".into()] }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedisSourceMode {
    #[default]
    ScanHash,
    ScanJson,
    StreamCdc,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedisSinkDataType {
    #[default]
    Hash,
    JsonString,
    Stream,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedisSourceConfig {
    pub host: String,
    #[serde(default = "d_redis_port", deserialize_with = "de_u16_or_str")]
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub db: u8,
    #[serde(default)]
    pub cluster_mode: bool,
    #[serde(default)]
    pub mode: RedisSourceMode,
    #[serde(default = "d_key_pattern")]
    pub key_pattern: String,
    #[serde(default)]
    pub streams: Vec<String>,
    #[serde(default = "d_op_field")]
    pub op_field: String,
    #[serde(default = "d_scan_count")]
    pub scan_count: usize,
    #[serde(default = "d_pipe_batch")]
    pub pipeline_batch: usize,
    #[serde(default = "d_xread_block_ms")]
    pub xread_block_ms: u64,
    #[serde(default = "d_ns")]
    pub namespace: String,
    #[serde(default = "d_tbl")]
    pub table: String,
    #[serde(default)]
    pub schema: Vec<ColumnSpec>,
    #[serde(default = "d_pk_key")]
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
pub struct RedisSinkConfig {
    pub host: String,
    #[serde(default = "d_redis_port", deserialize_with = "de_u16_or_str")]
    pub port: u16,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub db: u8,
    #[serde(default)]
    pub cluster_mode: bool,
    #[serde(default)]
    pub data_type: RedisSinkDataType,
    #[serde(default)]
    pub key_template: String,
    #[serde(default)]
    pub stream_key: Option<String>,
    #[serde(default)]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub stream_maxlen: Option<usize>,
    #[serde(default = "d_pipe_batch")]
    pub pipeline_batch: usize,
    #[serde(default = "d_max_pipe_bytes")]
    pub max_pipeline_bytes: usize,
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

impl RedisSourceConfig {
    pub fn validate(&self, is_streaming: bool) -> Result<(), ConnectorError> {
        if self.host.trim().is_empty() || self.port == 0 {
            return Err(ConnectorError::InvalidInput("source.redis requires non-empty host and port > 0".into()));
        }
        if self.scan_count == 0 || self.pipeline_batch == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("source.redis scan_count, pipeline_batch, and timeouts must be > 0".into()));
        }
        if self.mode == RedisSourceMode::StreamCdc {
            if self.streams.is_empty() || self.streams.iter().any(|s| s.trim().is_empty()) {
                return Err(ConnectorError::InvalidInput("source.redis mode=stream_cdc requires non-empty streams".into()));
            }
        } else if is_streaming {
            return Err(ConnectorError::PreflightRejected(
                "source.redis streaming read_mode requires mode=stream_cdc".into(),
            ));
        }
        if !self.schema.is_empty() {
            let _ = columns_to_arrow_schema(&self.schema)?;
        }
        validate_opt_tls_tcp(self.tls.as_ref(), "source.redis", false)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        if let Some(ref p) = self.password {
            if !p.as_str().is_empty() { out.push(p.as_str()); }
        }
    }
}

impl RedisSinkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.host.trim().is_empty() || self.port == 0 {
            return Err(ConnectorError::InvalidInput("sink.redis requires non-empty host and port > 0".into()));
        }
        if self.pipeline_batch == 0 || self.max_pipeline_bytes < 1024
            || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0
        {
            return Err(ConnectorError::InvalidInput("sink.redis pipeline/timeout bounds invalid".into()));
        }
        if self.ttl_seconds == Some(0) {
            return Err(ConnectorError::InvalidInput("sink.redis ttl_seconds must be >= 1 when set".into()));
        }
        validate_opt_tls_tcp(self.tls.as_ref(), "sink.redis", false)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        if let Some(ref p) = self.password {
            if !p.as_str().is_empty() { out.push(p.as_str()); }
        }
    }
}
