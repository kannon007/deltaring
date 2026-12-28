//! Kafka Source/Sink & Stream Format Specification Types (`job::kafka_spec`).
//!
//! Kept separate from `endpoints.rs` and `spec.rs` to preserve the `<= 400`-line file budget.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Deserializer, Serialize};

use crate::job::endpoints_m4_sr::SchemaRegistryType;
use crate::model::ConnectorError;

pub(crate) fn d_true() -> bool { true }
pub(crate) fn d_pg_heartbeat_ms() -> u64 { 30_000 }
pub(crate) fn d_mysql_failover_attempts() -> u32 { 3 }
pub(crate) fn d_mysql_failover_backoff_ms() -> u64 { 500 }
pub(crate) fn d_kafka_client_id() -> String { "deltaring".into() }
pub(crate) fn d_kafka_fetch_max_bytes() -> u32 { 4 * 1024 * 1024 }
pub(crate) fn d_kafka_fetch_max_wait_ms() -> u32 { 250 }
pub(crate) fn d_kafka_metadata_refresh_ms() -> u64 { 30_000 }
pub(crate) fn d_kafka_txn_timeout_ms() -> u32 { 60_000 }
pub(crate) fn d_op_field() -> String { "op".into() }
pub(crate) fn d_before_field() -> String { "before".into() }
pub(crate) fn d_after_field() -> String { "after".into() }
pub(crate) fn d_ts_field() -> String { "ts_ms".into() }
pub(crate) fn d_csv_delim() -> u8 { b',' }
pub(crate) fn d_csv_quote() -> u8 { b'"' }

pub(crate) fn d_mysql_shadow_patterns() -> Vec<String> {
    vec![
        "_*_gho".into(),
        "_*_ghc".into(),
        "_*_del".into(),
        "_*_new".into(),
        "_*_old".into(),
    ]
}

fn de_ascii_byte<'de, D: Deserializer<'de>>(d: D) -> Result<u8, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum ByteOrStr { Num(u8), Str(String) }
    match ByteOrStr::deserialize(d)? {
        ByteOrStr::Num(b) => {
            if b.is_ascii() {
                Ok(b)
            } else {
                Err(serde::de::Error::custom(format!("expected single ASCII byte (0..=127), got {b}")))
            }
        }
        ByteOrStr::Str(s) => {
            let b = s.as_bytes();
            if b.len() == 1 && b[0].is_ascii() {
                Ok(b[0])
            } else {
                Err(serde::de::Error::custom(format!("expected single ASCII byte, got '{s}'")))
            }
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaSaslMechanism {
    #[serde(rename = "plain")]
    Plain,
    #[serde(rename = "scram_sha256")]
    ScramSha256,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaCompressionSpec {
    #[default]
    #[serde(rename = "none")]
    None,
    #[serde(rename = "snappy")]
    Snappy,
    #[serde(rename = "lz4")]
    Lz4,
    #[serde(rename = "zstd")]
    Zstd,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaStartOffset {
    #[default]
    #[serde(rename = "earliest")]
    Earliest,
    #[serde(rename = "latest")]
    Latest,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum KafkaSinkCommitMode {
    #[default]
    #[serde(rename = "idempotent")]
    Idempotent,
    #[serde(rename = "transactional")]
    Transactional,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnSpec {
    pub name: String,
    pub data_type: String,
    #[serde(default = "d_true")]
    pub nullable: bool,
}

impl ColumnSpec {
    pub fn new(name: impl Into<String>, data_type: impl Into<String>, nullable: bool) -> Self {
        Self { name: name.into(), data_type: data_type.into(), nullable }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum StreamFormatConfig {
    #[default]
    #[serde(rename = "raw")]
    Raw,
    #[serde(rename = "cdc_json")]
    CdcJson {
        #[serde(default = "d_op_field")]
        op_field: String,
        #[serde(default = "d_before_field")]
        before_field: String,
        #[serde(default = "d_after_field")]
        after_field: String,
        #[serde(default = "d_ts_field")]
        ts_field: String,
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
    #[serde(rename = "jsonl")]
    Jsonl {
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
    #[serde(rename = "csv")]
    Csv {
        #[serde(default = "d_csv_delim", deserialize_with = "de_ascii_byte")]
        delimiter: u8,
        #[serde(default)]
        has_header: bool,
        #[serde(default = "d_csv_quote", deserialize_with = "de_ascii_byte")]
        quote: u8,
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
    #[serde(rename = "arrow_ipc")]
    ArrowIpc {
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
    #[serde(rename = "protobuf")]
    Protobuf {
        #[serde(default)]
        descriptor_path: Option<PathBuf>,
        #[serde(default)]
        descriptor_b64: Option<String>,
        message_name: String,
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
    #[serde(rename = "schema_registry")]
    SchemaRegistry {
        #[serde(default)]
        schema_type: SchemaRegistryType,
        #[serde(default)]
        columns: Vec<ColumnSpec>,
    },
}

/// Alias kept for declarative format specs referencing stream format config.
pub type StreamFormatSpec = StreamFormatConfig;

/// Parses a declarative SQL/Arrow type string into an Apache Arrow [`DataType`].
pub fn parse_column_data_type(spec: &str) -> Result<DataType, ConnectorError> {
    let s = spec.trim().to_ascii_lowercase();
    if let Some(inner) = s.strip_prefix("decimal(").and_then(|v| v.strip_suffix(')')) {
        let mut parts = inner.split(',');
        let p = parts.next().and_then(|v| v.trim().parse::<u8>().ok())
            .ok_or_else(|| ConnectorError::InvalidInput(format!("invalid decimal precision in '{spec}'")))?;
        let sc = parts.next().and_then(|v| v.trim().parse::<i8>().ok())
            .ok_or_else(|| ConnectorError::InvalidInput(format!("invalid decimal scale in '{spec}'")))?;
        if parts.next().is_some() || p == 0 || p > 38 {
            return Err(ConnectorError::InvalidInput(format!("invalid decimal spec '{spec}'")));
        }
        return Ok(DataType::Decimal128(p, sc));
    }
    match s.as_str() {
        "bool" | "boolean" => Ok(DataType::Boolean),
        "i8" | "int8" | "tinyint" => Ok(DataType::Int8),
        "i16" | "int16" | "smallint" => Ok(DataType::Int16),
        "i32" | "int32" | "int" | "integer" => Ok(DataType::Int32),
        "i64" | "int64" | "bigint" => Ok(DataType::Int64),
        "u8" | "uint8" => Ok(DataType::UInt8),
        "u16" | "uint16" => Ok(DataType::UInt16),
        "u32" | "uint32" => Ok(DataType::UInt32),
        "u64" | "uint64" => Ok(DataType::UInt64),
        "f32" | "float32" | "float" => Ok(DataType::Float32),
        "f64" | "float64" | "double" => Ok(DataType::Float64),
        "date" | "date32" => Ok(DataType::Date32),
        "date64" => Ok(DataType::Date64),
        "time" | "time64" | "time64_us" => Ok(DataType::Time64(TimeUnit::Microsecond)),
        "timestamp_s" => Ok(DataType::Timestamp(TimeUnit::Second, None)),
        "timestamp_ms" => Ok(DataType::Timestamp(TimeUnit::Millisecond, None)),
        "timestamp" | "timestamp_us" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
        "timestamp_ns" => Ok(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        "timestamptz_ms" => Ok(DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC")))),
        "timestamptz" | "timestamptz_us" => Ok(DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))),
        "utf8" | "utf8_view" | "string" | "text" | "varchar" => Ok(DataType::Utf8View),
        "binary" | "binary_view" | "bytes" | "blob" => Ok(DataType::BinaryView),
        _ => Err(ConnectorError::InvalidInput(format!("unsupported column data_type '{spec}'"))),
    }
}

/// Converts a slice of [`ColumnSpec`] into a canonical Arrow [`SchemaRef`].
pub fn columns_to_arrow_schema(cols: &[ColumnSpec]) -> Result<SchemaRef, ConnectorError> {
    let mut fields = Vec::with_capacity(cols.len());
    for c in cols {
        if c.name.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("column name must be non-empty".into()));
        }
        fields.push(Field::new(c.name.clone(), parse_column_data_type(&c.data_type)?, c.nullable));
    }
    Ok(Arc::new(Schema::new(fields)))
}

pub fn validate_stream_format(fmt: &StreamFormatConfig) -> Result<(), ConnectorError> {
    match fmt {
        StreamFormatConfig::Raw => Ok(()),
        StreamFormatConfig::CdcJson { columns, .. }
        | StreamFormatConfig::Jsonl { columns } => {
            if columns.is_empty() {
                return Err(ConnectorError::InvalidInput("format requires non-empty 'columns' schema".into()));
            }
            let _ = columns_to_arrow_schema(columns)?;
            Ok(())
        }
        StreamFormatConfig::Csv { delimiter, quote, columns, .. } => {
            if !delimiter.is_ascii() || !quote.is_ascii() {
                return Err(ConnectorError::InvalidInput("csv delimiter and quote must be ASCII bytes (0..=127)".into()));
            }
            if columns.is_empty() {
                return Err(ConnectorError::InvalidInput("format requires non-empty 'columns' schema".into()));
            }
            let _ = columns_to_arrow_schema(columns)?;
            Ok(())
        }
        StreamFormatConfig::ArrowIpc { columns }
        | StreamFormatConfig::SchemaRegistry { columns, .. } => {
            if !columns.is_empty() {
                let _ = columns_to_arrow_schema(columns)?;
            }
            Ok(())
        }
        StreamFormatConfig::Protobuf { descriptor_path, descriptor_b64, message_name, columns } => {
            if descriptor_path.is_none() && descriptor_b64.is_none() {
                return Err(ConnectorError::InvalidInput(
                    "protobuf format requires either 'descriptor_path' or 'descriptor_b64'".into(),
                ));
            }
            if message_name.trim().is_empty() {
                return Err(ConnectorError::InvalidInput("protobuf format requires non-empty 'message_name'".into()));
            }
            if !columns.is_empty() {
                let _ = columns_to_arrow_schema(columns)?;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn validate_kafka_source(
    brokers: &[String],
    topics: &[String],
    sasl_mechanism: Option<KafkaSaslMechanism>,
    sasl_username: Option<&str>,
    format: &StreamFormatConfig,
    fetch_max_bytes: u32,
    fetch_max_wait_ms: u32,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
) -> Result<(), ConnectorError> {
    if brokers.is_empty() || brokers.iter().any(|b| b.trim().is_empty()) {
        return Err(ConnectorError::InvalidInput("kafka source requires non-empty 'brokers'".into()));
    }
    if topics.is_empty() || topics.iter().any(|t| t.trim().is_empty()) {
        return Err(ConnectorError::InvalidInput("kafka source requires non-empty 'topics'".into()));
    }
    if sasl_mechanism.is_some() && sasl_username.unwrap_or("").trim().is_empty() {
        return Err(ConnectorError::InvalidInput("kafka sasl_mechanism requires non-empty 'sasl_username'".into()));
    }
    if !(1024..=i32::MAX as u32).contains(&fetch_max_bytes) {
        return Err(ConnectorError::InvalidInput("kafka source fetch_max_bytes must be in 1024..=i32::MAX".into()));
    }
    if fetch_max_wait_ms > i32::MAX as u32 {
        return Err(ConnectorError::InvalidInput("kafka source fetch_max_wait_ms must be <= i32::MAX".into()));
    }
    if connect_timeout_ms == 0 || io_timeout_ms == 0 {
        return Err(ConnectorError::InvalidInput("kafka source timeouts must be > 0".into()));
    }
    validate_stream_format(format)
}

#[allow(clippy::too_many_arguments)]
pub fn validate_kafka_sink(
    brokers: &[String],
    topic: &str,
    commit_mode: KafkaSinkCommitMode,
    transactional_id: Option<&str>,
    transaction_timeout_ms: u32,
    sasl_mechanism: Option<KafkaSaslMechanism>,
    sasl_username: Option<&str>,
    format: &StreamFormatConfig,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
) -> Result<(), ConnectorError> {
    if brokers.is_empty() || brokers.iter().any(|b| b.trim().is_empty()) {
        return Err(ConnectorError::InvalidInput("kafka sink requires non-empty 'brokers'".into()));
    }
    if topic.trim().is_empty() {
        return Err(ConnectorError::InvalidInput("kafka sink requires non-empty 'topic'".into()));
    }
    if commit_mode == KafkaSinkCommitMode::Transactional && transactional_id.unwrap_or("").trim().is_empty() {
        return Err(ConnectorError::InvalidInput("kafka transactional sink requires non-empty 'transactional_id'".into()));
    }
    if transaction_timeout_ms > i32::MAX as u32 {
        return Err(ConnectorError::InvalidInput("kafka sink transaction_timeout_ms must be <= i32::MAX".into()));
    }
    if sasl_mechanism.is_some() && sasl_username.unwrap_or("").trim().is_empty() {
        return Err(ConnectorError::InvalidInput("kafka sink sasl_mechanism requires non-empty 'sasl_username'".into()));
    }
    if connect_timeout_ms == 0 || io_timeout_ms == 0 {
        return Err(ConnectorError::InvalidInput("kafka sink timeouts must be > 0".into()));
    }
    validate_stream_format(format)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_enums_serde_exact_snake_case() {
        assert_eq!(serde_json::to_string(&KafkaSaslMechanism::ScramSha256).unwrap(), "\"scram_sha256\"");
        assert_eq!(serde_json::from_str::<KafkaSaslMechanism>("\"scram_sha256\"").unwrap(), KafkaSaslMechanism::ScramSha256);
        assert_eq!(serde_json::to_string(&KafkaCompressionSpec::Lz4).unwrap(), "\"lz4\"");
        assert_eq!(serde_json::from_str::<KafkaCompressionSpec>("\"lz4\"").unwrap(), KafkaCompressionSpec::Lz4);
        let fmt: StreamFormatConfig = serde_json::from_str(
            r#"{"type":"csv","delimiter":"|","has_header":true,"columns":[{"name":"id","data_type":"i64"}]}"#,
        ).unwrap();
        assert!(matches!(fmt, StreamFormatConfig::Csv { delimiter: b'|', has_header: true, .. }));
    }

    #[test]
    fn r6_sn_6_kafka_spec_rejects_u32_above_i32_max() {
        let brokers = vec!["127.0.0.1:9092".to_string()];
        let topics = vec!["orders".to_string()];
        let fmt = StreamFormatConfig::Raw;
        let over = i32::MAX as u32 + 1;
        assert!(validate_kafka_source(&brokers, &topics, None, None, &fmt, i32::MAX as u32, i32::MAX as u32, 1000, 1000).is_ok());
        assert!(validate_kafka_source(&brokers, &topics, None, None, &fmt, over, 100, 1000, 1000).is_err());
        assert!(validate_kafka_source(&brokers, &topics, None, None, &fmt, 4096, over, 1000, 1000).is_err());
        assert!(validate_kafka_sink(&brokers, "orders", KafkaSinkCommitMode::Idempotent, None, i32::MAX as u32, None, None, &fmt, 1000, 1000).is_ok());
        assert!(validate_kafka_sink(&brokers, "orders", KafkaSinkCommitMode::Idempotent, None, over, None, None, &fmt, 1000, 1000).is_err());
    }
}
