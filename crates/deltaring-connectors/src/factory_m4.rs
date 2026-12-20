//! M4 Wave B Connector Factory Dispatch (`deltaring-connectors::factory_m4`).
//!
//! Dispatches `elasticsearch`/`opensearch`, `redis`/`valkey`, and `nats` JetStream sources,
//! CDC streams, sinks, and reconcile readbacks cleanly behind their Cargo feature flags.

use std::time::Duration;

use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, OpaqueCursor,
    RedisSinkDataType, SinkConfig, SourceConfig, TableId, TableSpec,
};

#[allow(unused_variables)]
pub(crate) fn open_m4_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "search")]
        SourceConfig::Elasticsearch(c) => {
            Ok(Some(Box::new(crate::search::ElasticsearchSource::from_config(c, pipeline_id)?)))
        }
        #[cfg(not(feature = "search"))]
        SourceConfig::Elasticsearch(_) => Err(ConnectorError::InvalidInput(
            "Elasticsearch/OpenSearch source requested but feature 'search' is disabled in this build".into(),
        )),

        #[cfg(feature = "redis")]
        SourceConfig::Redis(c) => {
            Ok(Some(Box::new(crate::redis::RedisSource::from_config(c, pipeline_id)?)))
        }
        #[cfg(not(feature = "redis"))]
        SourceConfig::Redis(_) => Err(ConnectorError::InvalidInput(
            "Redis/Valkey source requested but feature 'redis' is disabled in this build".into(),
        )),

        #[cfg(feature = "nats")]
        SourceConfig::Nats(c) => {
            Ok(Some(Box::new(crate::nats::NatsJetStreamSource::from_config(c, pipeline_id)?)))
        }
        #[cfg(not(feature = "nats"))]
        SourceConfig::Nats(_) => Err(ConnectorError::InvalidInput(
            "NATS JetStream source requested but feature 'nats' is disabled in this build".into(),
        )),

        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m4_cdc_stream(
    cfg: &SourceConfig,
    pipeline_id: u32,
    tables: &[TableSpec],
    resume_cursor: Option<&OpaqueCursor>,
    poll_timeout: Duration,
) -> Result<Option<Box<dyn MultiplexedCdcStream>>, ConnectorError> {
    match cfg {
        SourceConfig::Elasticsearch(_) => Err(ConnectorError::InvalidInput(
            "elasticsearch/opensearch source does not support CDC streaming (use full_snapshot or incremental_batch)".into(),
        )),

        #[cfg(feature = "redis")]
        SourceConfig::Redis(c) => Ok(Some(Box::new(crate::redis::RedisSource::open_cdc_stream(
            c, pipeline_id, tables, resume_cursor, poll_timeout,
        )?))),
        #[cfg(not(feature = "redis"))]
        SourceConfig::Redis(_) => Err(ConnectorError::InvalidInput(
            "Redis/Valkey CDC requested but feature 'redis' is disabled in this build".into(),
        )),

        #[cfg(feature = "nats")]
        SourceConfig::Nats(c) => Ok(Some(Box::new(crate::nats::NatsJetStreamSource::open_cdc_stream(
            c, pipeline_id, tables, resume_cursor, poll_timeout,
        )?))),
        #[cfg(not(feature = "nats"))]
        SourceConfig::Nats(_) => Err(ConnectorError::InvalidInput(
            "NATS JetStream CDC requested but feature 'nats' is disabled in this build".into(),
        )),

        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m4_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedTableSink>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "search")]
        SinkConfig::Elasticsearch(c) => Ok(Some(Box::new(
            crate::search::ElasticsearchSink::from_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "search"))]
        SinkConfig::Elasticsearch(_) => Err(ConnectorError::InvalidInput(
            "Elasticsearch/OpenSearch sink requested but feature 'search' is disabled in this build".into(),
        )),

        #[cfg(feature = "redis")]
        SinkConfig::Redis(c) => Ok(Some(Box::new(crate::redis::RedisSink::from_config(
            c, target_table, pk_columns, pipeline_id,
        )?))),
        #[cfg(not(feature = "redis"))]
        SinkConfig::Redis(_) => Err(ConnectorError::InvalidInput(
            "Redis/Valkey sink requested but feature 'redis' is disabled in this build".into(),
        )),

        #[cfg(feature = "nats")]
        SinkConfig::Nats(c) => Ok(Some(Box::new(crate::nats::NatsJetStreamSink::from_config(
            c, target_table, pk_columns, pipeline_id,
        )?))),
        #[cfg(not(feature = "nats"))]
        SinkConfig::Nats(_) => Err(ConnectorError::InvalidInput(
            "NATS JetStream sink requested but feature 'nats' is disabled in this build".into(),
        )),

        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m4_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "search")]
        SinkConfig::Elasticsearch(c) => Ok(Some(Box::new(
            crate::search::ElasticsearchSource::from_sink_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "search"))]
        SinkConfig::Elasticsearch(_) => Err(ConnectorError::InvalidInput(
            "Elasticsearch/OpenSearch reconcile readback requires feature 'search'".into(),
        )),

        SinkConfig::Redis(c) if c.data_type == RedisSinkDataType::Stream => {
            Err(ConnectorError::PreflightRejected(
                "Redis stream sink is append-only and does not support table reconcile readback".into(),
            ))
        }
        #[cfg(feature = "redis")]
        SinkConfig::Redis(c) => Ok(Some(Box::new(
            crate::redis::RedisSource::from_sink_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "redis"))]
        SinkConfig::Redis(_) => Err(ConnectorError::InvalidInput(
            "Redis/Valkey reconcile readback requires feature 'redis'".into(),
        )),

        SinkConfig::Nats(_) => Err(ConnectorError::PreflightRejected(
            "NATS JetStream sink is an append-only stream and does not support table reconcile readback".into(),
        )),

        _ => Ok(None),
    }
}
