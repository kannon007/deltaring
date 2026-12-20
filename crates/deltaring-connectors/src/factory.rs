//! Plain Feature-Gated Connector Factory (`deltaring-connectors::factory`).
//!
//! Opens real database/lakehouse sources, multiplexed CDC streams, and transactional table sinks
//! from declarative [`SourceConfig`] / [`SinkConfig`] values without runtime registries or wrappers.

use std::time::Duration;

#[cfg(any(feature = "postgres", feature = "mysql"))]
use deltaring_connector::TlsConfigSpec;
use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, OpaqueCursor,
    SinkConfig, SourceConfig, TableId, TableSpec,
};

#[cfg(feature = "postgres")]
#[allow(clippy::too_many_arguments)]
fn pg_client_cfg(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&deltaring_connector::RedactedString>,
    database: &str,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    startup_options: Option<&str>,
    flavor: deltaring_connector::PgFlavorSpec,
    tls: Option<&TlsConfigSpec>,
) -> crate::postgres::PgReplicationClientConfig {
    let mut cfg = crate::postgres::PgReplicationClientConfig::new(host, port, user, database);
    cfg.auth_credential = password.map(|p| p.as_str().to_string());
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.startup_options = startup_options.map(str::to_string);
    cfg.flavor = flavor;
    cfg.tls = tls.cloned();
    cfg
}

#[cfg(feature = "mysql")]
#[allow(clippy::too_many_arguments)]
fn mysql_client_cfg(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&deltaring_connector::RedactedString>,
    database: Option<&str>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
) -> crate::mysql::MysqlClientConfig {
    let mut cfg = crate::mysql::MysqlClientConfig::new(host, port, user, database.map(str::to_string));
    cfg.auth_credential = password.map(|p| p.as_str().to_string());
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.tls = tls.cloned();
    cfg
}

/// Opens a batch / snapshot source plugin matching `cfg`.
#[allow(unused_variables)]
pub fn open_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
    if let Some(src) = crate::factory_m2::open_m2_batch_source(cfg, pipeline_id)? {
        return Ok(src);
    }
    if let Some(src) = crate::factory_m3::open_m3_batch_source(cfg)? {
        return Ok(src);
    }
    if let Some(src) = crate::factory_m4::open_m4_batch_source(cfg, pipeline_id)? {
        return Ok(src);
    }
    match cfg {
        #[cfg(feature = "postgres")]
        SourceConfig::Postgres {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms,
            fold_partitioned_tables, startup_options, flavor, tls, ..
        } => {
            let pcfg = pg_client_cfg(host, *port, user, password.as_ref(), database, *connect_timeout_ms, *io_timeout_ms, startup_options.as_deref(), *flavor, tls.as_ref());
            let client = crate::postgres::PgQueryClient::connect(&pcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let adapter = crate::postgres::PgCatalogSplitAdapter::new(client, pipeline_id, false)
                .with_expected_catalog(database.clone())
                .with_fold_partitioned_tables(*fold_partitioned_tables);
            Ok(Box::new(adapter))
        }
        #[cfg(not(feature = "postgres"))]
        SourceConfig::Postgres { .. } => Err(ConnectorError::InvalidInput(
            "PostgreSQL source requested but feature 'postgres' is disabled in this build".into(),
        )),

        #[cfg(feature = "mysql")]
        SourceConfig::Mysql {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms,
            shadow_table_patterns, tls, ..
        } => {
            let mcfg = mysql_client_cfg(host, *port, user, password.as_ref(), database.as_deref(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref());
            let client = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let adapter = crate::mysql::MysqlCatalogSplitAdapter::new(client, pipeline_id, 1)
                .with_consistent_snapshot(true)
                .with_shadow_patterns(shadow_table_patterns.clone());
            Ok(Box::new(adapter))
        }
        #[cfg(not(feature = "mysql"))]
        SourceConfig::Mysql { .. } => Err(ConnectorError::InvalidInput(
            "MySQL source requested but feature 'mysql' is disabled in this build".into(),
        )),

        #[cfg(feature = "lakehouse")]
        SourceConfig::Iceberg { path, namespace, table, pk_columns, from_snapshot_id, batch_size, .. } => {
            let backend = std::sync::Arc::new(crate::lakehouse::LocalFsBackend::open_existing(path)?);
            let src = crate::lakehouse::SyncIcebergV2Source::open(backend, TableId::new(namespace, table))?
                .with_pk_columns(pk_columns.clone())
                .with_batch_size(*batch_size)
                .with_initial_from_snapshot(*from_snapshot_id);
            Ok(Box::new(src))
        }
        #[cfg(not(feature = "lakehouse"))]
        SourceConfig::Iceberg { .. } => Err(ConnectorError::InvalidInput(
            "Iceberg source requested but feature 'lakehouse' is disabled in this build".into(),
        )),

        #[cfg(feature = "kafka")]
        SourceConfig::Kafka { .. } => crate::kafka::factory_wiring::open_kafka_batch_source(cfg, pipeline_id),
        #[cfg(not(feature = "kafka"))]
        SourceConfig::Kafka { .. } => Err(ConnectorError::InvalidInput(
            "Kafka source requested but feature 'kafka' is disabled in this build".into(),
        )),
        SourceConfig::IcebergRest(_)
        | SourceConfig::Files(_)
        | SourceConfig::Starrocks(_)
        | SourceConfig::Doris(_)
        | SourceConfig::Clickhouse(_)
        | SourceConfig::Oracle(_)
        | SourceConfig::Mssql(_)
        | SourceConfig::Mongodb(_)
        | SourceConfig::Sidecar(_)
        | SourceConfig::Elasticsearch(_)
        | SourceConfig::Redis(_)
        | SourceConfig::Nats(_) => unreachable!("handled by factory_m2/factory_m3/factory_m4"),
    }
}

/// Opens a multiplexed CDC stream matching `cfg` for `tables`, resuming from `resume_cursor`.
#[allow(unused_variables)]
pub fn open_cdc_stream(
    cfg: &SourceConfig,
    pipeline_id: u32,
    tables: &[TableSpec],
    resume_cursor: Option<&OpaqueCursor>,
    poll_timeout: Duration,
) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
    if let Some(cdc) = crate::factory_m3::open_m3_cdc_stream(cfg, resume_cursor)? {
        return Ok(cdc);
    }
    if let Some(cdc) = crate::factory_m4::open_m4_cdc_stream(cfg, pipeline_id, tables, resume_cursor, poll_timeout)? {
        return Ok(cdc);
    }
    match cfg {
        #[cfg(feature = "postgres")]
        SourceConfig::Postgres {
            host, port, user, password, database, slot_name, publication, create_slot,
            connect_timeout_ms, io_timeout_ms, fold_partitioned_tables, heartbeat_interval_ms,
            streaming_v2, startup_options, flavor, tls, ..
        } => {
            let slot = slot_name.as_deref().ok_or_else(|| {
                ConnectorError::InvalidInput("PostgreSQL CDC requires source.slot_name".into())
            })?;
            let pub_name = publication.as_deref().ok_or_else(|| {
                ConnectorError::InvalidInput("PostgreSQL CDC requires source.publication".into())
            })?;
            let pcfg = pg_client_cfg(host, *port, user, password.as_ref(), database, *connect_timeout_ms, *io_timeout_ms, startup_options.as_deref(), *flavor, tls.as_ref());
            let stream = crate::postgres::PgMultiplexedCdcStream::connect(
                &pcfg, slot, pub_name, *create_slot, pipeline_id, tables, resume_cursor, poll_timeout,
            )?
            .with_edge_options(
                *fold_partitioned_tables,
                Duration::from_millis(*heartbeat_interval_ms),
                *streaming_v2,
            );
            Ok(Box::new(crate::cdc_buffered::BufferedCdcStream::new(
                stream,
                crate::cdc_buffered::DEFAULT_CDC_BUFFER_CAPACITY,
                poll_timeout,
            )))
        }
        #[cfg(not(feature = "postgres"))]
        SourceConfig::Postgres { .. } => Err(ConnectorError::InvalidInput(
            "PostgreSQL CDC requested but feature 'postgres' is disabled in this build".into(),
        )),

        #[cfg(feature = "mysql")]
        SourceConfig::Mysql {
            host, port, user, password, database, server_id, connect_timeout_ms, io_timeout_ms,
            failover_endpoints, use_gtid, shadow_table_patterns, max_failover_attempts,
            failover_backoff_ms, tls, ..
        } => {
            let mcfg = mysql_client_cfg(host, *port, user, password.as_ref(), database.as_deref(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref());
            let client = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let meta = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let initial = match resume_cursor {
                Some(cur) => crate::mysql::MysqlBinlogCursor::from_opaque(cur)?,
                None => crate::mysql::MysqlBinlogCursor::default(),
            };
            let mut stream = crate::mysql::MysqlBinlogStream::new(client, *server_id, initial)
                .with_metadata_client(meta)
                .with_edge_options(
                    failover_endpoints.clone(),
                    *use_gtid,
                    shadow_table_patterns.clone(),
                    *max_failover_attempts,
                    Duration::from_millis(*failover_backoff_ms),
                );
            for spec in tables {
                MultiplexedCdcStream::register_table_schema(&mut stream, spec)?;
            }
            Ok(Box::new(crate::cdc_buffered::BufferedCdcStream::new(
                stream,
                crate::cdc_buffered::DEFAULT_CDC_BUFFER_CAPACITY,
                poll_timeout,
            )))
        }
        #[cfg(not(feature = "mysql"))]
        SourceConfig::Mysql { .. } => Err(ConnectorError::InvalidInput(
            "MySQL CDC requested but feature 'mysql' is disabled in this build".into(),
        )),

        SourceConfig::Iceberg { .. }
        | SourceConfig::IcebergRest(_)
        | SourceConfig::Files(_)
        | SourceConfig::Starrocks(_)
        | SourceConfig::Doris(_)
        | SourceConfig::Clickhouse(_) => Err(ConnectorError::InvalidInput(
            "this source does not support CDC streaming (use full_snapshot or incremental_batch)".into(),
        )),

        #[cfg(feature = "kafka")]
        SourceConfig::Kafka { .. } => crate::kafka::factory_wiring::open_kafka_cdc_stream(cfg, pipeline_id, tables, resume_cursor),
        #[cfg(not(feature = "kafka"))]
        SourceConfig::Kafka { .. } => Err(ConnectorError::InvalidInput(
            "Kafka CDC requested but feature 'kafka' is disabled in this build".into(),
        )),
        SourceConfig::Oracle(_)
        | SourceConfig::Mssql(_)
        | SourceConfig::Mongodb(_)
        | SourceConfig::Sidecar(_)
        | SourceConfig::Elasticsearch(_)
        | SourceConfig::Redis(_)
        | SourceConfig::Nats(_) => unreachable!("handled by factory_m3/factory_m4"),
    }
}

/// Opens a transactional table sink matching `cfg` bound to `target_table`.
#[allow(unused_variables)]
pub fn open_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
    if let Some(sink) = crate::factory_m2::open_m2_table_sink(cfg, target_table, pk_columns, pipeline_id)? {
        return Ok(sink);
    }
    if let Some(sink) = crate::factory_m3::open_m3_table_sink(cfg, target_table, pk_columns)? {
        return Ok(sink);
    }
    if let Some(sink) = crate::factory_m4::open_m4_table_sink(cfg, target_table, pk_columns, pipeline_id)? {
        return Ok(sink);
    }
    let drop_policy = cfg.drop_policy();
    match cfg {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres {
            host, port, user, password, database, commit_mode, connect_timeout_ms, io_timeout_ms,
            startup_options, flavor, tls, ..
        } => {
            let pcfg = pg_client_cfg(host, *port, user, password.as_ref(), database, *connect_timeout_ms, *io_timeout_ms, startup_options.as_deref(), *flavor, tls.as_ref());
            let client = crate::postgres::PgQueryClient::connect(&pcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let cm = match commit_mode {
                deltaring_connector::PgSinkCommitMode::SingleTxnLedger => crate::postgres::PgCommitMode::SingleTxnLedger,
                deltaring_connector::PgSinkCommitMode::Prepared2Pc => crate::postgres::PgCommitMode::Prepared2Pc,
            };
            let sink = crate::postgres::PgTransactionalSink::new(client, target_table.clone(), pk_columns.to_vec())
                .with_pipeline_id(pipeline_id)
                .with_commit_mode(cm)
                .with_drop_policy(drop_policy);
            Ok(Box::new(sink))
        }
        #[cfg(not(feature = "postgres"))]
        SinkConfig::Postgres { .. } => Err(ConnectorError::InvalidInput(
            "PostgreSQL sink requested but feature 'postgres' is disabled in this build".into(),
        )),

        #[cfg(feature = "mysql")]
        SinkConfig::Mysql {
            host, port, user, password, database, commit_mode, connect_timeout_ms, io_timeout_ms, tls, ..
        } => {
            let mcfg = mysql_client_cfg(host, *port, user, password.as_ref(), database.as_deref(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref());
            let client = crate::mysql::MysqlWireClient::connect(&mcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let cm = match commit_mode {
                deltaring_connector::MysqlSinkCommitMode::SingleTxnLedger => crate::mysql::MysqlCommitMode::SingleTxnLedger,
                deltaring_connector::MysqlSinkCommitMode::Xa2Pc => crate::mysql::MysqlCommitMode::Xa2Pc,
            };
            let sink = crate::mysql::MysqlTransactionalSink::new(client, target_table.clone(), pk_columns.to_vec())
                .with_pipeline_id(pipeline_id)
                .with_commit_mode(cm)
                .with_drop_policy(drop_policy);
            Ok(Box::new(sink))
        }
        #[cfg(not(feature = "mysql"))]
        SinkConfig::Mysql { .. } => Err(ConnectorError::InvalidInput(
            "MySQL sink requested but feature 'mysql' is disabled in this build".into(),
        )),

        #[cfg(feature = "olap")]
        SinkConfig::Starrocks { .. } | SinkConfig::Doris { .. } => {
            crate::factory_m2::open_olap_table_sink(cfg, target_table, pipeline_id, drop_policy)
        }
        #[cfg(not(feature = "olap"))]
        SinkConfig::Starrocks { .. } | SinkConfig::Doris { .. } => Err(ConnectorError::InvalidInput(
            "StarRocks/Doris sink requested but feature 'olap' is disabled in this build".into(),
        )),

        #[cfg(feature = "kafka")]
        SinkConfig::Kafka { .. } => crate::kafka::factory_wiring::open_kafka_table_sink(cfg, pk_columns, pipeline_id),
        #[cfg(not(feature = "kafka"))]
        SinkConfig::Kafka { .. } => Err(ConnectorError::InvalidInput(
            "Kafka sink requested but feature 'kafka' is disabled in this build".into(),
        )),
        SinkConfig::Iceberg { .. }
        | SinkConfig::IcebergRest(_)
        | SinkConfig::Files(_)
        | SinkConfig::Clickhouse(_)
        | SinkConfig::Oracle(_)
        | SinkConfig::Mssql(_)
        | SinkConfig::Mongodb(_)
        | SinkConfig::Sidecar(_)
        | SinkConfig::Elasticsearch(_)
        | SinkConfig::Redis(_)
        | SinkConfig::Nats(_) => {
            unreachable!("handled by factory_m2/factory_m3/factory_m4")
        }
    }
}

/// Validates whether `table` can safely be added to a live CDC stream on `SIGHUP` reload
/// (for PostgreSQL, verifies membership in `pg_publication_tables`).
#[allow(unused_variables)]
pub fn validate_cdc_table_add(cfg: &SourceConfig, table: &TableId) -> Result<(), ConnectorError> {
    match cfg {
        #[cfg(feature = "postgres")]
        SourceConfig::Postgres {
            host, port, user, password, database, publication, connect_timeout_ms, io_timeout_ms,
            startup_options, flavor, tls, ..
        } => {
            let Some(pub_name) = publication.as_deref() else { return Ok(()); };
            let pcfg = pg_client_cfg(host, *port, user, password.as_ref(), database, *connect_timeout_ms, *io_timeout_ms, startup_options.as_deref(), *flavor, tls.as_ref());
            let mut client = crate::postgres::PgQueryClient::connect(&pcfg)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            let esc = |s: &str| s.replace('\'', "''");
            let sql = format!(
                "SELECT 1 FROM pg_publication_tables \
                 WHERE pubname = '{}' AND schemaname = '{}' AND tablename = '{}' LIMIT 1",
                esc(pub_name), esc(&table.namespace), esc(&table.name)
            );
            let res = client.query_rows(&sql).map_err(|e| ConnectorError::Transport(e.to_string()))?;
            if res.rows.is_empty() {
                return Err(ConnectorError::PreflightRejected(format!(
                    "PostgreSQL table '{}' is not a member of publication '{pub_name}'",
                    table
                )));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
