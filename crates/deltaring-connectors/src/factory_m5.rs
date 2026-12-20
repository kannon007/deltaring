//! M5 Wave C Connector Factory Dispatch (`deltaring-connectors::factory_m5`).
//!
//! Dispatches `bigquery`, `snowflake`, and generic `http` bulk sink plugins cleanly behind
//! `cloud_dw` and `http_sink` Cargo feature flags.

use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, SinkConfig,
    SourceConfig, TableId,
};

#[allow(unused_variables)]
pub(crate) fn open_m5_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "cloud_dw")]
        SourceConfig::BigQuery(c) => {
            Ok(Some(Box::new(crate::bigquery::BigQuerySource::from_config(c, pipeline_id)?)))
        }
        #[cfg(not(feature = "cloud_dw"))]
        SourceConfig::BigQuery(_) => Err(ConnectorError::InvalidInput(
            "BigQuery source requested but feature 'cloud_dw' is disabled in this build".into(),
        )),

        #[cfg(feature = "cloud_dw")]
        SourceConfig::Snowflake(c) => {
            Ok(Some(Box::new(crate::snowflake::SnowflakeSource::from_config(c, pipeline_id)?)))
        }
        #[cfg(not(feature = "cloud_dw"))]
        SourceConfig::Snowflake(_) => Err(ConnectorError::InvalidInput(
            "Snowflake source requested but feature 'cloud_dw' is disabled in this build".into(),
        )),

        _ => Ok(None),
    }
}

pub(crate) fn open_m5_cdc_stream(
    cfg: &SourceConfig,
) -> Result<Option<Box<dyn MultiplexedCdcStream>>, ConnectorError> {
    match cfg {
        SourceConfig::BigQuery(_) | SourceConfig::Snowflake(_) => Err(ConnectorError::InvalidInput(
            "BigQuery/Snowflake source does not support CDC streaming (use full_snapshot or incremental_batch)".into(),
        )),
        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m5_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedTableSink>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "cloud_dw")]
        SinkConfig::BigQuery(c) => Ok(Some(Box::new(
            crate::bigquery::BigQuerySink::from_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::BigQuery(_) => Err(ConnectorError::InvalidInput(
            "BigQuery sink requested but feature 'cloud_dw' is disabled in this build".into(),
        )),

        #[cfg(feature = "cloud_dw")]
        SinkConfig::Snowflake(c) => Ok(Some(Box::new(
            crate::snowflake::SnowflakeSink::from_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::Snowflake(_) => Err(ConnectorError::InvalidInput(
            "Snowflake sink requested but feature 'cloud_dw' is disabled in this build".into(),
        )),

        #[cfg(feature = "http_sink")]
        SinkConfig::Http(c) => Ok(Some(Box::new(
            crate::http_sink::HttpBulkSink::from_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "http_sink"))]
        SinkConfig::Http(_) => Err(ConnectorError::InvalidInput(
            "HTTP bulk sink requested but feature 'http_sink' is disabled in this build".into(),
        )),

        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m5_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "cloud_dw")]
        SinkConfig::BigQuery(c) => Ok(Some(Box::new(
            crate::bigquery::BigQuerySource::from_sink_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::BigQuery(_) => Err(ConnectorError::InvalidInput(
            "BigQuery reconcile readback requires feature 'cloud_dw'".into(),
        )),

        #[cfg(feature = "cloud_dw")]
        SinkConfig::Snowflake(c) => Ok(Some(Box::new(
            crate::snowflake::SnowflakeSource::from_sink_config(c, target_table, pk_columns, pipeline_id)?,
        ))),
        #[cfg(not(feature = "cloud_dw"))]
        SinkConfig::Snowflake(_) => Err(ConnectorError::InvalidInput(
            "Snowflake reconcile readback requires feature 'cloud_dw'".into(),
        )),

        SinkConfig::Http(_) => Err(ConnectorError::PreflightRejected(
            "HTTP bulk sink is a push-only webhook endpoint and does not support table reconcile readback".into(),
        )),

        _ => Ok(None),
    }
}
