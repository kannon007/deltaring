//! M4 Wave B Connector Factory Dispatch (`deltaring-connectors::factory_m4`).
//!
//! Dispatches `elasticsearch`/`opensearch`, `redis`/`valkey`, and `nats` JetStream sources,
//! CDC streams, sinks, and reconcile readbacks cleanly behind their Cargo feature flags.

use std::time::Duration;

use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, OpaqueCursor,
    RedisSinkDataType, SinkConfig, SourceConfig, TableId, TableSpec,
};

macro_rules! feat_dispatch {
    ($cfg:expr, [$( ($feat:literal, $pat:path, $c:ident => $expr:expr, $err:literal) ),* $(,)?]) => {
        match $cfg {
            $(
                #[cfg(feature = $feat)]
                $pat($c) => Ok(Some(Box::new($expr?))),
                #[cfg(not(feature = $feat))]
                $pat(_) => Err(ConnectorError::InvalidInput($err.into())),
            )*
            _ => Ok(None),
        }
    };
}

#[allow(unused_variables)]
pub(crate) fn open_m4_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    feat_dispatch!(cfg, [
        ("search", SourceConfig::Elasticsearch, c => crate::search::ElasticsearchSource::from_config(c, pipeline_id),
            "Elasticsearch/OpenSearch source requested but feature 'search' is disabled in this build"),
        ("redis", SourceConfig::Redis, c => crate::redis::RedisSource::from_config(c, pipeline_id),
            "Redis/Valkey source requested but feature 'redis' is disabled in this build"),
        ("nats", SourceConfig::Nats, c => crate::nats::NatsJetStreamSource::from_config(c, pipeline_id),
            "NATS JetStream source requested but feature 'nats' is disabled in this build"),
    ])
}

#[allow(unused_variables)]
pub(crate) fn open_m4_cdc_stream(
    cfg: &SourceConfig,
    pipeline_id: u32,
    tables: &[TableSpec],
    resume_cursor: Option<&OpaqueCursor>,
    poll_timeout: Duration,
) -> Result<Option<Box<dyn MultiplexedCdcStream>>, ConnectorError> {
    if matches!(cfg, SourceConfig::Elasticsearch(_)) {
        return Err(ConnectorError::InvalidInput(
            "elasticsearch/opensearch source does not support CDC streaming (use full_snapshot or incremental_batch)".into(),
        ));
    }
    feat_dispatch!(cfg, [
        ("redis", SourceConfig::Redis, c => crate::redis::RedisSource::open_cdc_stream(c, pipeline_id, tables, resume_cursor, poll_timeout),
            "Redis/Valkey CDC requested but feature 'redis' is disabled in this build"),
        ("nats", SourceConfig::Nats, c => crate::nats::NatsJetStreamSource::open_cdc_stream(c, pipeline_id, tables, resume_cursor, poll_timeout),
            "NATS JetStream CDC requested but feature 'nats' is disabled in this build"),
    ])
}

#[allow(unused_variables)]
pub(crate) fn open_m4_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedTableSink>>, ConnectorError> {
    feat_dispatch!(cfg, [
        ("search", SinkConfig::Elasticsearch, c => crate::search::ElasticsearchSink::from_config(c, target_table, pk_columns, pipeline_id),
            "Elasticsearch/OpenSearch sink requested but feature 'search' is disabled in this build"),
        ("redis", SinkConfig::Redis, c => crate::redis::RedisSink::from_config(c, target_table, pk_columns, pipeline_id),
            "Redis/Valkey sink requested but feature 'redis' is disabled in this build"),
        ("nats", SinkConfig::Nats, c => crate::nats::NatsJetStreamSink::from_config(c, target_table, pk_columns, pipeline_id),
            "NATS JetStream sink requested but feature 'nats' is disabled in this build"),
    ])
}

#[allow(unused_variables)]
pub(crate) fn open_m4_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        SinkConfig::Redis(c) if c.data_type == RedisSinkDataType::Stream => {
            return Err(ConnectorError::PreflightRejected(
                "Redis stream sink is append-only and does not support table reconcile readback".into(),
            ));
        }
        SinkConfig::Nats(_) => {
            return Err(ConnectorError::PreflightRejected(
                "NATS JetStream sink is an append-only stream and does not support table reconcile readback".into(),
            ));
        }
        _ => {}
    }
    feat_dispatch!(cfg, [
        ("search", SinkConfig::Elasticsearch, c => crate::search::ElasticsearchSource::from_sink_config(c, target_table, pk_columns, pipeline_id),
            "Elasticsearch/OpenSearch reconcile readback requires feature 'search'"),
        ("redis", SinkConfig::Redis, c => crate::redis::RedisSource::from_sink_config(c, target_table, pk_columns, pipeline_id),
            "Redis/Valkey reconcile readback requires feature 'redis'"),
    ])
}
