//! Kafka Schema Registry Codec & Doctor Wiring (`kafka::sr_wiring`).
//!
//! Owned exclusively by the Wave B Kafka Schema Registry track so `kafka/factory_wiring.rs`
//! remains untouched during parallel Wave B implementation.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    columns_to_arrow_schema, ConnectorError, DoctorCheck, SchemaRegistryConfig, StreamFormatConfig,
};

use crate::formats::schema_registry::check_sr_doctor;
use crate::formats::{
    build_stream_codec, SchemaRegistryClient, SchemaRegistryCodec, StreamFormatCodec,
};

pub(crate) fn build_kafka_source_codec(
    format: &StreamFormatConfig,
    schema_registry: Option<&SchemaRegistryConfig>,
    topics: &[String],
) -> Result<(Arc<dyn StreamFormatCodec>, SchemaRef), ConnectorError> {
    match format {
        StreamFormatConfig::SchemaRegistry { schema_type, columns } => {
            let sr = schema_registry.ok_or_else(|| {
                ConnectorError::InvalidInput(
                    "source.kafka with format.type=schema_registry requires 'schema_registry'".into(),
                )
            })?;
            let topic = topics.first().map(String::as_str).unwrap_or("default");
            let subject = SchemaRegistryClient::subject_name(
                sr.subject_strategy,
                topic,
                sr.record_name.as_deref(),
            )?;
            let explicit = if columns.is_empty() {
                None
            } else {
                Some(columns_to_arrow_schema(columns)?)
            };
            let (codec, schema) =
                SchemaRegistryCodec::from_config(sr, *schema_type, &subject, explicit)?;
            Ok((Arc::new(codec), schema))
        }
        other => build_stream_codec(other),
    }
}

pub(crate) fn build_kafka_sink_codec(
    format: &StreamFormatConfig,
    schema_registry: Option<&SchemaRegistryConfig>,
    topic: &str,
) -> Result<Arc<dyn StreamFormatCodec>, ConnectorError> {
    match format {
        StreamFormatConfig::SchemaRegistry { schema_type, columns } => {
            let sr = schema_registry.ok_or_else(|| {
                ConnectorError::InvalidInput(
                    "sink.kafka with format.type=schema_registry requires 'schema_registry'".into(),
                )
            })?;
            let subject = SchemaRegistryClient::subject_name(
                sr.subject_strategy,
                topic,
                sr.record_name.as_deref(),
            )?;
            let explicit = if columns.is_empty() {
                None
            } else {
                Some(columns_to_arrow_schema(columns)?)
            };
            let (codec, _) =
                SchemaRegistryCodec::from_config(sr, *schema_type, &subject, explicit)?;
            Ok(Arc::new(codec))
        }
        other => build_stream_codec(other).map(|(codec, _)| codec),
    }
}

pub(crate) fn check_kafka_sr_doctor(
    label: &str,
    sr: Option<&SchemaRegistryConfig>,
    topics: &[String],
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Some(cfg) = sr {
        check_sr_doctor(label, cfg, topics, checks, scrub);
    }
}
