//! M5 Wave C Connector Factory Dispatch (`deltaring-connectors::factory_m5`).
//!
//! Dispatches `bigquery`, `snowflake`, and generic `http` bulk sink plugins cleanly behind
//! `cloud_dw` and `http_sink` Cargo feature flags.

use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, SinkConfig,
    SourceConfig, TableId,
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
pub(crate) fn open_m5_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    feat_dispatch!(cfg, [
        ("cloud_dw", SourceConfig::BigQuery, c => crate::bigquery::BigQuerySource::from_config(c, pipeline_id),
            "BigQuery source requested but feature 'cloud_dw' is disabled in this build"),
        ("cloud_dw", SourceConfig::Snowflake, c => crate::snowflake::SnowflakeSource::from_config(c, pipeline_id),
            "Snowflake source requested but feature 'cloud_dw' is disabled in this build"),
    ])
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
    feat_dispatch!(cfg, [
        ("cloud_dw", SinkConfig::BigQuery, c => crate::bigquery::BigQuerySink::from_config(c, target_table, pk_columns, pipeline_id),
            "BigQuery sink requested but feature 'cloud_dw' is disabled in this build"),
        ("cloud_dw", SinkConfig::Snowflake, c => crate::snowflake::SnowflakeSink::from_config(c, target_table, pk_columns, pipeline_id),
            "Snowflake sink requested but feature 'cloud_dw' is disabled in this build"),
        ("http_sink", SinkConfig::Http, c => crate::http_sink::HttpBulkSink::from_config(c, target_table, pk_columns, pipeline_id),
            "HTTP bulk sink requested but feature 'http_sink' is disabled in this build"),
    ])
}

#[allow(unused_variables)]
pub(crate) fn open_m5_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    if matches!(cfg, SinkConfig::Http(_)) {
        return Err(ConnectorError::PreflightRejected(
            "HTTP bulk sink is a push-only webhook endpoint and does not support table reconcile readback".into(),
        ));
    }
    feat_dispatch!(cfg, [
        ("cloud_dw", SinkConfig::BigQuery, c => crate::bigquery::BigQuerySource::from_sink_config(c, target_table, pk_columns, pipeline_id),
            "BigQuery reconcile readback requires feature 'cloud_dw'"),
        ("cloud_dw", SinkConfig::Snowflake, c => crate::snowflake::SnowflakeSource::from_sink_config(c, target_table, pk_columns, pipeline_id),
            "Snowflake reconcile readback requires feature 'cloud_dw'"),
    ])
}
