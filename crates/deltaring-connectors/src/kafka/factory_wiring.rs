//! Declarative Factory & Doctor Wiring Helpers for Kafka Source/Sink (`kafka::factory_wiring`).

use std::time::Duration;

use deltaring_connector::{
    ConnectorError, DoctorCheck, KafkaSaslMechanism, ManagedBatchSource, ManagedTableSink,
    MultiplexedCdcStream, OpaqueCursor, RedactedString, SinkConfig, SourceConfig, TableSpec,
    TlsConfigSpec,
};

use super::cluster::{KafkaClusterClient, KafkaClusterConfig};
use super::record_batch::KafkaCompression;
use super::sink::{KafkaSinkRuntimeConfig, KafkaTransactionalSink};
use super::source::{KafkaBatchSource, KafkaMultiplexedCdcStream, KafkaSourceRuntimeConfig};
use super::sr_wiring::{build_kafka_sink_codec, build_kafka_source_codec, check_kafka_sr_doctor};
use super::wire_proto::SaslAuthConfig;

fn build_sasl(
    mech: Option<KafkaSaslMechanism>,
    user: Option<&str>,
    pass: Option<&RedactedString>,
) -> Option<SaslAuthConfig> {
    mech.map(|mechanism| SaslAuthConfig {
        mechanism,
        username: user.unwrap_or("").to_string(),
        password: pass.map_or_else(String::new, |p| p.as_str().to_string()),
    })
}

fn source_runtime_cfg(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<(KafkaSourceRuntimeConfig, std::sync::Arc<dyn crate::formats::StreamFormatCodec>, arrow_schema::SchemaRef), ConnectorError> {
    let SourceConfig::Kafka {
        brokers, topics, client_id, start_offset, read_committed, sasl_mechanism, sasl_username,
        sasl_password, format, schema_registry, pk_columns, fetch_max_bytes, fetch_max_wait_ms,
        metadata_refresh_ms, connect_timeout_ms, io_timeout_ms, tls, ..
    } = cfg else {
        return Err(ConnectorError::InvalidInput("expected SourceConfig::Kafka".into()));
    };
    let (codec, schema) = build_kafka_source_codec(format, schema_registry.as_ref(), topics)?;
    let rcfg = KafkaSourceRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: brokers.clone(),
            client_id: client_id.clone(),
            sasl: build_sasl(*sasl_mechanism, sasl_username.as_deref(), sasl_password.as_ref()),
            connect_timeout: Duration::from_millis((*connect_timeout_ms).max(100)),
            io_timeout: Duration::from_millis((*io_timeout_ms).max(100)),
            tls: tls.clone(),
        },
        topics: topics.clone(),
        start_offset: *start_offset,
        read_committed: *read_committed,
        pk_columns: pk_columns.clone(),
        fetch_max_bytes: *fetch_max_bytes,
        fetch_max_wait_ms: *fetch_max_wait_ms,
        metadata_refresh_interval: Duration::from_millis((*metadata_refresh_ms).max(500)),
        pipeline_id,
    };
    Ok((rcfg, codec, schema))
}

pub(crate) fn open_kafka_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
    let (rcfg, codec, schema) = source_runtime_cfg(cfg, pipeline_id)?;
    Ok(Box::new(KafkaBatchSource::connect(rcfg, codec, schema)?))
}

pub(crate) fn open_kafka_cdc_stream(
    cfg: &SourceConfig,
    pipeline_id: u32,
    tables: &[TableSpec],
    resume_cursor: Option<&OpaqueCursor>,
) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
    let (rcfg, codec, schema) = source_runtime_cfg(cfg, pipeline_id)?;
    let mut stream = KafkaMultiplexedCdcStream::connect(rcfg, codec, schema, resume_cursor)?;
    for t in tables {
        stream.register_table_schema(t)?;
    }
    Ok(Box::new(stream))
}

pub(crate) fn open_kafka_table_sink(
    cfg: &SinkConfig,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
    let SinkConfig::Kafka {
        brokers, topic, client_id, compression, commit_mode, transactional_id,
        transaction_timeout_ms, sasl_mechanism, sasl_username, sasl_password, format,
        schema_registry, key_columns, connect_timeout_ms, io_timeout_ms, tls, ..
    } = cfg else {
        return Err(ConnectorError::InvalidInput("expected SinkConfig::Kafka".into()));
    };
    let codec = build_kafka_sink_codec(format, schema_registry.as_ref(), topic)?;
    let resolved_keys = if key_columns.is_empty() { pk_columns.to_vec() } else { key_columns.clone() };
    let rcfg = KafkaSinkRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: brokers.clone(),
            client_id: client_id.clone(),
            sasl: build_sasl(*sasl_mechanism, sasl_username.as_deref(), sasl_password.as_ref()),
            connect_timeout: Duration::from_millis((*connect_timeout_ms).max(100)),
            io_timeout: Duration::from_millis((*io_timeout_ms).max(100)),
            tls: tls.clone(),
        },
        topic: topic.clone(),
        compression: KafkaCompression::from(*compression),
        commit_mode: *commit_mode,
        transactional_id: transactional_id.clone(),
        transaction_timeout_ms: *transaction_timeout_ms,
        key_columns: resolved_keys,
        pipeline_id,
    };
    Ok(Box::new(KafkaTransactionalSink::connect(rcfg, codec)?))
}

pub(crate) fn check_kafka_source_doctor(
    cfg: &SourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let SourceConfig::Kafka {
        brokers, topics, client_id, sasl_mechanism, sasl_username, sasl_password,
        schema_registry, connect_timeout_ms, io_timeout_ms, tls, ..
    } = cfg else { return };
    check_kafka_cluster(
        "source", brokers, topics, client_id, *sasl_mechanism, sasl_username.as_deref(),
        sasl_password.as_ref(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref(), checks, scrub,
    );
    check_kafka_sr_doctor("source", schema_registry.as_ref(), topics, checks, scrub);
}

pub(crate) fn check_kafka_sink_doctor(
    cfg: &SinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let SinkConfig::Kafka {
        brokers, topic, client_id, sasl_mechanism, sasl_username, sasl_password,
        schema_registry, connect_timeout_ms, io_timeout_ms, tls, ..
    } = cfg else { return };
    check_kafka_cluster(
        "sink", brokers, std::slice::from_ref(topic), client_id, *sasl_mechanism,
        sasl_username.as_deref(), sasl_password.as_ref(), *connect_timeout_ms, *io_timeout_ms,
        tls.as_ref(), checks, scrub,
    );
    check_kafka_sr_doctor("sink", schema_registry.as_ref(), std::slice::from_ref(topic), checks, scrub);
}

#[allow(clippy::too_many_arguments)]
fn check_kafka_cluster(
    label: &str,
    brokers: &[String],
    topics: &[String],
    client_id: &str,
    sasl_mechanism: Option<KafkaSaslMechanism>,
    sasl_username: Option<&str>,
    sasl_password: Option<&RedactedString>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let cfg = KafkaClusterConfig {
        brokers: brokers.to_vec(),
        client_id: client_id.to_string(),
        sasl: build_sasl(sasl_mechanism, sasl_username, sasl_password),
        connect_timeout: Duration::from_millis(connect_timeout_ms.max(100)),
        io_timeout: Duration::from_millis(io_timeout_ms.max(100)),
        tls: tls.cloned(),
    };
    let mut client = KafkaClusterClient::new(cfg);
    match client.refresh_metadata(Some(topics)) {
        Ok(meta) => {
            checks.push(DoctorCheck::pass(
                format!("{label}.kafka.cluster"),
                format!("connected to {} broker(s), controller={}", meta.brokers.len(), meta.controller_id),
            ));
            for t in topics {
                let parts = client.topic_partitions(t);
                if parts.is_empty() {
                    checks.push(DoctorCheck::fail(
                        format!("{label}.kafka.topic.{t}"),
                        format!("Kafka topic '{t}' not found or has 0 online partitions"),
                        Some(format!("kafka-topics.sh --create --topic {t} --partitions 1 --replication-factor 1")),
                    ));
                } else {
                    checks.push(DoctorCheck::pass(
                        format!("{label}.kafka.topic.{t}"),
                        format!("topic '{t}' online with {} partition(s)", parts.len()),
                    ));
                }
            }
        }
        Err(e) => checks.push(DoctorCheck::fail(format!("{label}.kafka.cluster"), scrub(e.to_string()), None)),
    }
}
