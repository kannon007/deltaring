//! C1 Sink Readback Factory (`deltaring-connectors::factory_reconcile`).
//!
//! Reuses existing `PgCatalogSplitAdapter`, `MysqlCatalogSplitAdapter`, and `SyncIcebergV2Source`
//! so `deltaring reconcile` scans and hot-repairs target sinks with zero duplicate wire clients.

#[cfg(all(feature = "olap", feature = "mysql"))]
use std::time::Duration;

use deltaring_connector::{ConnectorError, ManagedBatchSource, SinkConfig, TableId};

/// Opens a configured sink endpoint as a read-only [`ManagedBatchSource`] bound to `target_table`.
#[allow(unused_variables)]
pub fn open_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
    if let Some(src) = crate::factory_m3::open_m3_sink_as_batch_source(cfg, target_table, pk_columns)? {
        return Ok(src);
    }
    if let Some(src) = crate::factory_m4::open_m4_sink_as_batch_source(cfg, target_table, pk_columns, pipeline_id)? {
        return Ok(src);
    }
    if let Some(src) = crate::factory_m5::open_m5_sink_as_batch_source(cfg, target_table, pk_columns, pipeline_id)? {
        return Ok(src);
    }
    match cfg {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms,
            startup_options, flavor, tls, ..
        } => {
            let pcfg = crate::factory::pg_client_cfg(
                host, *port, user, password.as_ref(), database,
                *connect_timeout_ms, *io_timeout_ms, startup_options.as_deref(), *flavor, tls.as_ref(),
            );
            let client = crate::postgres::PgQueryClient::connect(&pcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let adapter = crate::postgres::PgCatalogSplitAdapter::new(client, pipeline_id, false)
                .with_expected_catalog(database.clone());
            Ok(Box::new(adapter))
        }
        #[cfg(not(feature = "postgres"))]
        SinkConfig::Postgres { .. } => Err(ConnectorError::InvalidInput(
            "PostgreSQL sink readback requires feature 'postgres'".into(),
        )),

        #[cfg(feature = "mysql")]
        SinkConfig::Mysql {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        } => {
            let mcfg = crate::factory::mysql_client_cfg(
                host, *port, user, password.as_ref(), database.as_deref(),
                *connect_timeout_ms, *io_timeout_ms, tls.as_ref(),
            );
            let client = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let adapter = crate::mysql::MysqlCatalogSplitAdapter::new(client, pipeline_id, 1)
                .with_consistent_snapshot(false);
            Ok(Box::new(adapter))
        }
        #[cfg(not(feature = "mysql"))]
        SinkConfig::Mysql { .. } => Err(ConnectorError::InvalidInput(
            "MySQL sink readback requires feature 'mysql'".into(),
        )),

        #[cfg(feature = "lakehouse")]
        SinkConfig::Iceberg { path, s3, table_name, .. } => {
            if let Some(ref s) = s3 {
                let scoped = crate::factory_m2::scope_iceberg_s3_prefix(s, target_table, table_name.is_some());
                let backend = crate::factory_m2::build_s3_backend(&scoped)?;
                let src = crate::lakehouse::SyncIcebergV2Source::open(backend, target_table.clone())?
                    .with_pk_columns(pk_columns.to_vec());
                return Ok(Box::new(src));
            }
            let root = if table_name.is_some() {
                path.clone()
            } else {
                path.join(&target_table.namespace).join(&target_table.name)
            };
            let backend = std::sync::Arc::new(crate::lakehouse::LocalFsBackend::open_existing(&root)?);
            let src = crate::lakehouse::SyncIcebergV2Source::open(backend, target_table.clone())?
                .with_pk_columns(pk_columns.to_vec());
            Ok(Box::new(src))
        }
        #[cfg(feature = "lakehouse")]
        SinkConfig::IcebergRest(c) => {
            Ok(Box::new(crate::lakehouse::IcebergRestSource::open_from_sink_config(c, target_table, pk_columns)?))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::IcebergRest(_) => Err(ConnectorError::InvalidInput("IcebergRest readback requires 'lakehouse'".into())),
        #[cfg(feature = "lakehouse")]
        SinkConfig::Files(c) => {
            let backend: std::sync::Arc<dyn crate::lakehouse::SyncObjectBackend> = if let Some(ref s) = c.s3 {
                crate::factory_m2::build_s3_backend(s)?
            } else if let Some(ref p) = c.path {
                std::sync::Arc::new(crate::lakehouse::LocalFsBackend::open_or_create(p)?)
            } else {
                return Err(ConnectorError::InvalidInput("files readback requires path or s3".into()));
            };
            Ok(Box::new(crate::lakehouse::ObjectStoreFilesSource::from_sink_config(backend, c, target_table, pk_columns, pipeline_id)?))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Files(_) => Err(ConnectorError::InvalidInput("Files readback requires 'lakehouse'".into())),
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Iceberg { .. } => Err(ConnectorError::InvalidInput(
            "Iceberg sink readback requires feature 'lakehouse'".into(),
        )),

        #[cfg(all(feature = "olap", feature = "mysql"))]
        SinkConfig::Starrocks {
            fe_http_addr, failover_fe_http_addrs, fe_mysql_port, failover_fe_mysql_addrs,
            user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        }
        | SinkConfig::Doris {
            fe_http_addr, failover_fe_http_addrs, fe_mysql_port, failover_fe_mysql_addrs,
            user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        } => {
            let Some(port) = fe_mysql_port else {
                return Err(ConnectorError::PreflightRejected(
                    "StarRocks/Doris sink readback for reconcile requires sink.fe_mysql_port".into(),
                ));
            };
            let (primary_mysql, failover_mysql) = crate::factory_m2::derive_olap_failover_mysql(
                fe_http_addr, *port, failover_fe_http_addrs, failover_fe_mysql_addrs,
            )?;
            let client = crate::olap::connect_fe_mysql_with_failover_tls(
                &primary_mysql,
                &failover_mysql,
                user,
                password.as_ref().map(|p| p.as_str()),
                Some(database.as_str()),
                Duration::from_millis((*connect_timeout_ms).max(100)),
                Duration::from_millis((*io_timeout_ms).max(100)),
                tls.as_ref(),
            )?;
            Ok(Box::new(crate::mysql::MysqlCatalogSplitAdapter::new(client, pipeline_id, 1)))
        }
        #[cfg(not(all(feature = "olap", feature = "mysql")))]
        SinkConfig::Starrocks { .. } | SinkConfig::Doris { .. } => Err(ConnectorError::InvalidInput(
            "StarRocks/Doris sink requires features 'olap' and 'mysql'".into(),
        )),

        #[cfg(feature = "olap")]
        SinkConfig::Clickhouse(c) => {
            let client = crate::factory_m2::build_clickhouse_client(
                &c.endpoints, &c.database, &c.user, c.password.as_ref(),
                c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref(),
            )?;
            let engine = crate::factory_m2::build_clickhouse_engine(c);
            let hidden: Vec<String> = engine.internal_column_names().into_iter().map(str::to_string).collect();
            let del_col = match &engine {
                crate::clickhouse::ClickHouseEngine::ReplacingMergeTree { is_deleted_column, .. } => {
                    Some(is_deleted_column.clone())
                }
                _ => None,
            };
            let sign_col = match &engine {
                crate::clickhouse::ClickHouseEngine::CollapsingMergeTree { sign_column }
                | crate::clickhouse::ClickHouseEngine::VersionedCollapsingMergeTree { sign_column, .. } => {
                    Some(sign_column.clone())
                }
                _ => None,
            };
            let use_final = engine.is_ordered_changelog();
            let src = crate::clickhouse::ClickHouseSource::new(client, pipeline_id)
                .with_use_final(use_final)
                .with_hidden_internal_cols(hidden, del_col)
                .with_sign_positive_filter_col(sign_col);
            Ok(Box::new(src))
        }
        #[cfg(not(feature = "olap"))]
        SinkConfig::Clickhouse(_) => Err(ConnectorError::InvalidInput("ClickHouse readback requires 'olap'".into())),

        SinkConfig::Kafka { .. } => Err(ConnectorError::PreflightRejected(
            "Kafka sink is an append/changelog stream topic and does not support table reconcile readback".into(),
        )),
        _ => unreachable!("handled by factory_m3/factory_m4/factory_m5"),
    }
}
