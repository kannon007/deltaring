//! NATS JetStream Declarative Source & Sink Configs (`job::endpoints_m4_nats`).

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::kafka_spec::{validate_stream_format, StreamFormatConfig};
use crate::job::tls_config::{validate_opt_tls_tcp, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }
fn d_batch_size() -> usize { 1_024 }
fn d_ack_wait_ms() -> u64 { 30_000 }
fn d_ns() -> String { "nats".into() }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NatsAuthMode {
    #[default]
    None,
    UserPass,
    Token,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsSourceConfig {
    pub servers: Vec<String>,
    pub stream: String,
    pub subject: String,
    pub durable_consumer: String,
    #[serde(default)]
    pub auth_mode: NatsAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default)]
    pub format: StreamFormatConfig,
    #[serde(default = "d_ns")]
    pub namespace: String,
    #[serde(default)]
    pub table: Option<String>,
    #[serde(default)]
    pub pk_columns: Vec<String>,
    #[serde(default = "d_batch_size")]
    pub batch_size: usize,
    #[serde(default = "d_ack_wait_ms")]
    pub ack_wait_ms: u64,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsSinkConfig {
    pub servers: Vec<String>,
    #[serde(default)]
    pub stream: Option<String>,
    pub subject: String,
    #[serde(default)]
    pub auth_mode: NatsAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default)]
    pub format: StreamFormatConfig,
    #[serde(default)]
    pub key_columns: Vec<String>,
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
        if !s.as_str().is_empty() { out.push(s.as_str()); }
    }
}

impl NatsSourceConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.servers.is_empty() || self.servers.iter().any(|s| s.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput("source.nats requires non-empty servers".into()));
        }
        if self.stream.trim().is_empty() || self.subject.trim().is_empty() || self.durable_consumer.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("source.nats requires non-empty stream, subject, and durable_consumer".into()));
        }
        if self.batch_size == 0 || self.ack_wait_ms == 0 || self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("source.nats batch_size, ack_wait_ms, and timeouts must be > 0".into()));
        }
        if matches!(self.format, StreamFormatConfig::SchemaRegistry { .. }) {
            return Err(ConnectorError::InvalidInput("source.nats does not support format.type=schema_registry".into()));
        }
        validate_stream_format(&self.format)?;
        validate_opt_tls_tcp(self.tls.as_ref(), "source.nats", false)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.password, out);
        push_opt(&self.token, out);
    }
}

impl NatsSinkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.servers.is_empty() || self.servers.iter().any(|s| s.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput("sink.nats requires non-empty servers".into()));
        }
        if self.subject.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("sink.nats requires non-empty subject".into()));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("sink.nats timeouts must be > 0".into()));
        }
        if matches!(self.format, StreamFormatConfig::SchemaRegistry { .. }) {
            return Err(ConnectorError::InvalidInput("sink.nats does not support format.type=schema_registry".into()));
        }
        validate_stream_format(&self.format)?;
        validate_opt_tls_tcp(self.tls.as_ref(), "sink.nats", false)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        push_opt(&self.password, out);
        push_opt(&self.token, out);
    }
}
