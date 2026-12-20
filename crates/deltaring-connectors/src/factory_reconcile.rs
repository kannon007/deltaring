//! C1 Sink Readback Factory (`deltaring-connectors::factory_reconcile`).
//!
//! Reuses existing `PgCatalogSplitAdapter`, `MysqlCatalogSplitAdapter`, and `SyncIcebergV2Source`
//! so `deltaring reconcile` scans and hot-repairs target sinks with zero duplicate wire clients.

#[cfg(any(feature = "postgres", feature = "mysql", feature = "olap"))]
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
    match cfg {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        } => {
            let mut pcfg = crate::postgres::PgReplicationClientConfig::new(host, *port, user, database);
            pcfg.auth_credential = password.as_ref().map(|p| p.as_str().to_string());
            pcfg.connect_timeout = Duration::from_millis((*connect_timeout_ms).max(100));
            pcfg.io_timeout = Duration::from_millis((*io_timeout_ms).max(100));
            pcfg.tls = tls.clone();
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
            let mut mcfg = crate::mysql::MysqlClientConfig::new(host, *port, user, database.clone());
            mcfg.auth_credential = password.as_ref().map(|p| p.as_str().to_string());
            mcfg.connect_timeout = Duration::from_millis((*connect_timeout_ms).max(100));
            mcfg.io_timeout = Duration::from_millis((*io_timeout_ms).max(100));
            mcfg.tls = tls.clone();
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
                let mut scoped = s.clone();
                if table_name.is_none() {
                    scoped.prefix = if scoped.prefix.is_empty() {
                        format!("{}/{}", target_table.namespace, target_table.name)
                    } else {
                        format!("{}/{}/{}", scoped.prefix.trim_end_matches('/'), target_table.namespace, target_table.name)
                    };
                }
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
            let client = crate::factory_m2::build_rest_client(
                &c.uri, c.warehouse.as_deref(), c.prefix.as_deref(),
                c.token.as_ref(), c.user.as_deref(), c.password.as_ref(),
                c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref(),
            )?;
            let backend = crate::factory_m2::build_rest_storage_backend(
                c.s3.as_ref(), c.local_warehouse_dir.as_deref(), target_table,
            )?;
            let src = crate::lakehouse::IcebergRestSource::open(
                &client, backend, target_table.clone(), pk_columns.to_vec(), 4096, None,
            )?;
            Ok(Box::new(src))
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
            let delim = c.delimiter.as_deref().and_then(|s| s.as_bytes().first().copied()).unwrap_or(b',');
            let fcfg = crate::lakehouse::ObjectStoreFilesSourceConfig {
                table_id: target_table.clone(), prefix: c.prefix.clone(), glob: None,
                format: c.format, explicit_schema: None, pk_columns: pk_columns.to_vec(),
                delimiter: delim, has_header: c.write_header, null_literal: c.null_literal.clone(),
                batch_size: 4096, pipeline_id,
            };
            Ok(Box::new(crate::lakehouse::ObjectStoreFilesSource::new(backend, fcfg)))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Files(_) => Err(ConnectorError::InvalidInput("Files readback requires 'lakehouse'".into())),
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Iceberg { .. } => Err(ConnectorError::InvalidInput(
            "Iceberg sink readback requires feature 'lakehouse'".into(),
        )),

        #[cfg(all(feature = "olap", feature = "mysql"))]
        SinkConfig::Starrocks {
            fe_http_addr, fe_mysql_port, user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        }
        | SinkConfig::Doris {
            fe_http_addr, fe_mysql_port, user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        } => {
            let Some(port) = fe_mysql_port else {
                return Err(ConnectorError::PreflightRejected(
                    "StarRocks/Doris sink readback for reconcile requires sink.fe_mysql_port".into(),
                ));
            };
            let host = crate::http_sync::parse_http_url(fe_http_addr)
                .map(|u| u.host)
                .unwrap_or_else(|_| "127.0.0.1".to_string());
            let mut mcfg = crate::mysql::MysqlClientConfig::new(host, *port, user, Some(database.clone()));
            mcfg.auth_credential = password.as_ref().map(|p| p.as_str().to_string());
            mcfg.connect_timeout = Duration::from_millis((*connect_timeout_ms).max(100));
            mcfg.io_timeout = Duration::from_millis((*io_timeout_ms).max(100));
            mcfg.tls = tls.clone();
            let client = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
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
            let use_final = engine.is_ordered_changelog();
            let src = crate::clickhouse::ClickHouseSource::new(client, pipeline_id)
                .with_use_final(use_final)
                .with_hidden_internal_cols(hidden, del_col);
            Ok(Box::new(src))
        }
        #[cfg(not(feature = "olap"))]
        SinkConfig::Clickhouse(_) => Err(ConnectorError::InvalidInput("ClickHouse readback requires 'olap'".into())),

        SinkConfig::Kafka { .. } => Err(ConnectorError::PreflightRejected(
            "Kafka sink is an append/changelog stream topic and does not support table reconcile readback".into(),
        )),
        SinkConfig::Oracle(_) | SinkConfig::Mssql(_) | SinkConfig::Mongodb(_) | SinkConfig::Sidecar(_) => {
            unreachable!("handled by factory_m3")
        }
    }
}
