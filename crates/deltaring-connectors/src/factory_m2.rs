//! M2 Slice 2 Connector Factory Wiring (`deltaring-connectors::factory_m2`).
//!
//! Opens Iceberg S3/Partitioned, Iceberg REST Catalog, Object-Store/Local-FS Parquet & CSV Files,
//! StarRocks/Doris Multi-FE HA + Source, and Native Pure Safe-Rust ClickHouse endpoints.

#[cfg(feature = "lakehouse")]
use std::sync::Arc;
#[cfg(any(feature = "lakehouse", feature = "olap"))]
use std::time::Duration;

#[cfg(feature = "olap")]
use deltaring_connector::{ClickHouseEngineSpec, ClickHouseSinkConfig};
#[cfg(feature = "lakehouse")]
use deltaring_connector::S3EndpointSpec;
#[cfg(any(feature = "lakehouse", feature = "olap"))]
use deltaring_connector::TlsConfigSpec;
use deltaring_connector::{
    ConnectorError, ManagedBatchSource, ManagedTableSink, SinkConfig, SourceConfig, TableId,
};

#[cfg(feature = "lakehouse")]
pub(crate) fn scope_iceberg_s3_prefix(s: &S3EndpointSpec, target: &TableId, has_table_name: bool) -> S3EndpointSpec {
    let mut scoped = s.clone();
    if !has_table_name {
        scoped.prefix = if scoped.prefix.is_empty() {
            format!("{}/{}", target.namespace, target.name)
        } else {
            format!("{}/{}/{}", scoped.prefix.trim_end_matches('/'), target.namespace, target.name)
        };
    }
    scoped
}

#[cfg(all(feature = "olap", feature = "mysql"))]
pub(crate) fn derive_olap_failover_mysql(
    fe_http: &str,
    fe_mysql_port: u16,
    fail_http: &[String],
    fail_mysql: &[String],
) -> Result<(String, Vec<String>), ConnectorError> {
    let host = crate::http_sync::parse_http_url(fe_http)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid OLAP fe_http_addr: {e}")))?
        .host;
    let primary_mysql = format!("{host}:{fe_mysql_port}");
    let mut failover_mysql = fail_mysql.to_vec();
    for extra_http in fail_http {
        let parsed_extra = crate::http_sync::parse_http_url(extra_http)
            .map_err(|e| ConnectorError::InvalidInput(format!("invalid OLAP failover_fe_http_addrs entry: {e}")))?;
        let derived = format!("{}:{fe_mysql_port}", parsed_extra.host);
        if derived != primary_mysql && !failover_mysql.contains(&derived) {
            failover_mysql.push(derived);
        }
    }
    Ok((primary_mysql, failover_mysql))
}

#[cfg(feature = "lakehouse")]
pub fn build_s3_backend(spec: &S3EndpointSpec) -> Result<Arc<dyn crate::lakehouse::SyncObjectBackend>, ConnectorError> {
    Ok(Arc::new(crate::lakehouse::S3SyncBackend::from_endpoint_spec(spec)?))
}

#[cfg(feature = "lakehouse")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_rest_client(
    uri: &str,
    warehouse: Option<&str>,
    prefix: Option<&str>,
    token: Option<&deltaring_connector::RedactedString>,
    user: Option<&str>,
    password: Option<&deltaring_connector::RedactedString>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
) -> Result<crate::lakehouse::IcebergRestClient, ConnectorError> {
    let auth = if let Some(tok) = token {
        crate::http_sync::HttpAuth::Bearer(tok.as_str().to_string())
    } else if let Some(u) = user {
        crate::http_sync::HttpAuth::Basic {
            user: u.to_string(),
            password: password.map_or_else(String::new, |p| p.as_str().to_string()),
        }
    } else {
        crate::http_sync::HttpAuth::None
    };
    let mut rcfg = crate::lakehouse::IcebergRestClientConfig::new(uri);
    rcfg.warehouse = warehouse.map(str::to_string);
    rcfg.prefix = prefix.map(str::to_string);
    rcfg.auth = auth;
    rcfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    rcfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    rcfg.tls = tls.cloned();
    Ok(crate::lakehouse::IcebergRestClient::connect(rcfg)?)
}

#[cfg(feature = "lakehouse")]
pub(crate) fn build_rest_storage_backend(
    s3: Option<&S3EndpointSpec>,
    local_dir: Option<&std::path::Path>,
    target: &TableId,
) -> Result<Arc<dyn crate::lakehouse::SyncObjectBackend>, ConnectorError> {
    if let Some(s) = s3 {
        let mut scoped = s.clone();
        if scoped.prefix.is_empty() {
            scoped.prefix = format!("{}/{}", target.namespace, target.name);
        }
        return build_s3_backend(&scoped);
    }
    if let Some(dir) = local_dir {
        let root = dir.join(&target.namespace).join(&target.name);
        return Ok(Arc::new(crate::lakehouse::LocalFsBackend::open_or_create(root)?));
    }
    Err(ConnectorError::InvalidInput(
        "iceberg_rest endpoint requires either 's3' or 'local_warehouse_dir' for data/manifest I/O".into(),
    ))
}

#[cfg(feature = "olap")]
pub fn build_clickhouse_engine(c: &ClickHouseSinkConfig) -> crate::clickhouse::ClickHouseEngine {
    match c.engine {
        ClickHouseEngineSpec::MergeTree => crate::clickhouse::ClickHouseEngine::MergeTree,
        ClickHouseEngineSpec::CollapsingMergeTree => {
            crate::clickhouse::ClickHouseEngine::CollapsingMergeTree { sign_column: c.sign_column.clone() }
        }
        ClickHouseEngineSpec::VersionedCollapsingMergeTree => {
            crate::clickhouse::ClickHouseEngine::VersionedCollapsingMergeTree {
                sign_column: c.sign_column.clone(),
                version_column: c.version_column.clone(),
            }
        }
        ClickHouseEngineSpec::ReplacingMergeTree => {
            crate::clickhouse::ClickHouseEngine::ReplacingMergeTree {
                version_column: c.version_column.clone(),
                is_deleted_column: c.is_deleted_column.clone(),
            }
        }
    }
}

#[cfg(feature = "olap")]
pub fn build_clickhouse_client(
    endpoints: &[String],
    database: &str,
    user: &str,
    password: Option<&deltaring_connector::RedactedString>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
) -> Result<crate::clickhouse::ClickHouseHttpClient, ConnectorError> {
    let mut cfg = crate::clickhouse::ClickHouseClientConfig::new(endpoints.to_vec(), database);
    cfg.user = user.to_string();
    cfg.password = password.map_or_else(String::new, |p| p.as_str().to_string());
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.tls = tls.cloned();
    Ok(crate::clickhouse::ClickHouseHttpClient::new(cfg)?)
}

#[allow(unused_variables)]
pub(crate) fn open_m2_batch_source(
    cfg: &SourceConfig,
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "lakehouse")]
        SourceConfig::Iceberg { s3: Some(s3), namespace, table, pk_columns, from_snapshot_id, batch_size, .. } => {
            let backend = build_s3_backend(s3)?;
            let src = crate::lakehouse::SyncIcebergV2Source::open(backend, TableId::new(namespace, table))?
                .with_pk_columns(pk_columns.clone())
                .with_batch_size(*batch_size)
                .with_initial_from_snapshot(*from_snapshot_id);
            Ok(Some(Box::new(src)))
        }
        #[cfg(feature = "lakehouse")]
        SourceConfig::IcebergRest(c) => {
            Ok(Some(Box::new(crate::lakehouse::IcebergRestSource::open_from_source_config(c)?)))
        }
        #[cfg(not(feature = "lakehouse"))]
        SourceConfig::IcebergRest(_) => Err(ConnectorError::InvalidInput("IcebergRest source requires feature 'lakehouse'".into())),
        #[cfg(feature = "lakehouse")]
        SourceConfig::Files(c) => {
            let backend: Arc<dyn crate::lakehouse::SyncObjectBackend> = if let Some(ref s3) = c.s3 {
                build_s3_backend(s3)?
            } else if let Some(ref p) = c.path {
                Arc::new(crate::lakehouse::LocalFsBackend::open_or_create(p)?)
            } else {
                return Err(ConnectorError::InvalidInput("files source requires path or s3".into()));
            };
            Ok(Some(Box::new(crate::lakehouse::ObjectStoreFilesSource::from_source_config(backend, c, pipeline_id)?)))
        }
        #[cfg(not(feature = "lakehouse"))]
        SourceConfig::Files(_) => Err(ConnectorError::InvalidInput("Files source requires feature 'lakehouse'".into())),
        #[cfg(all(feature = "olap", feature = "mysql"))]
        SourceConfig::Starrocks(c) | SourceConfig::Doris(c) => {
            let src = crate::olap::OlapParallelSource::connect_with_tls(
                &c.fe_mysql_addr, &c.failover_fe_mysql_addrs, &c.user,
                c.password.as_ref().map(|p| p.as_str()), &c.database, pipeline_id,
                Duration::from_millis(c.connect_timeout_ms.max(100)),
                Duration::from_millis(c.io_timeout_ms.max(100)),
                c.tls.as_ref(),
            )?;
            Ok(Some(Box::new(src)))
        }
        #[cfg(not(all(feature = "olap", feature = "mysql")))]
        SourceConfig::Starrocks(_) | SourceConfig::Doris(_) => Err(ConnectorError::InvalidInput("StarRocks/Doris source requires 'olap' and 'mysql'".into())),
        #[cfg(feature = "olap")]
        SourceConfig::Clickhouse(c) => {
            let client = build_clickhouse_client(
                &c.endpoints, &c.database, &c.user, c.password.as_ref(),
                c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref(),
            )?;
            Ok(Some(Box::new(
                crate::clickhouse::ClickHouseSource::new(client, pipeline_id)
                    .with_use_final(c.use_final)
                    .with_batch_size(c.batch_size),
            )))
        }
        #[cfg(not(feature = "olap"))]
        SourceConfig::Clickhouse(_) => Err(ConnectorError::InvalidInput("ClickHouse source requires feature 'olap'".into())),
        _ => Ok(None),
    }
}

#[allow(unused_variables)]
pub(crate) fn open_m2_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
    pipeline_id: u32,
) -> Result<Option<Box<dyn ManagedTableSink>>, ConnectorError> {
    match cfg {
        #[cfg(feature = "lakehouse")]
        SinkConfig::Iceberg { path, s3, partition_by, table_name, .. } => {
            let backend: Arc<dyn crate::lakehouse::SyncObjectBackend> = if let Some(ref s) = s3 {
                build_s3_backend(&scope_iceberg_s3_prefix(s, target_table, table_name.is_some()))?
            } else {
                let root = if table_name.is_some() { path.clone() } else { path.join(&target_table.namespace).join(&target_table.name) };
                Arc::new(crate::lakehouse::LocalFsBackend::open_or_create(root)?)
            };
            let committer = crate::lakehouse::SyncIcebergV2Committer::open_or_create(
                backend, target_table.qualified_name(), partition_by.clone(),
            )?;
            Ok(Some(Box::new(crate::lakehouse::SyncIcebergTransactionalSink::new(
                target_table.clone(), pk_columns.to_vec(), committer,
            ))))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Iceberg { .. } => Err(ConnectorError::InvalidInput(
            "Iceberg sink requested but feature 'lakehouse' is disabled in this build".into(),
        )),
        #[cfg(feature = "lakehouse")]
        SinkConfig::IcebergRest(c) => {
            Ok(Some(Box::new(crate::lakehouse::IcebergRestSink::from_sink_config(c, target_table, pk_columns)?)))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::IcebergRest(_) => Err(ConnectorError::InvalidInput("IcebergRest sink requires feature 'lakehouse'".into())),
        #[cfg(feature = "lakehouse")]
        SinkConfig::Files(c) => {
            let backend: Arc<dyn crate::lakehouse::SyncObjectBackend> = if let Some(ref s) = c.s3 {
                build_s3_backend(s)?
            } else if let Some(ref p) = c.path {
                Arc::new(crate::lakehouse::LocalFsBackend::open_or_create(p)?)
            } else {
                return Err(ConnectorError::InvalidInput("files sink requires path or s3".into()));
            };
            Ok(Some(Box::new(crate::lakehouse::ObjectStoreFilesSink::from_sink_config(backend, c, target_table, pipeline_id)?)))
        }
        #[cfg(not(feature = "lakehouse"))]
        SinkConfig::Files(_) => Err(ConnectorError::InvalidInput("Files sink requires feature 'lakehouse'".into())),
        #[cfg(feature = "olap")]
        SinkConfig::Clickhouse(c) => {
            let mut client = build_clickhouse_client(
                &c.endpoints, &c.database, &c.user, c.password.as_ref(),
                c.connect_timeout_ms, c.io_timeout_ms, c.tls.as_ref(),
            )?;
            if let Err(e) = client.server_capabilities() {
                if c.require_exact_once {
                    return Err(e.into());
                }
            }
            let engine = build_clickhouse_engine(c);
            let sink = crate::clickhouse::ClickHouseSink::new(client, target_table.clone(), pk_columns.to_vec(), engine)
                .with_order_by(c.order_by.clone())
                .with_non_replicated_dedup_window(c.non_replicated_deduplication_window)
                .with_drop_policy(c.drop_column_policy.into_policy());
            Ok(Some(Box::new(sink)))
        }
        #[cfg(not(feature = "olap"))]
        SinkConfig::Clickhouse(_) => Err(ConnectorError::InvalidInput("ClickHouse sink requires feature 'olap'".into())),
        _ => Ok(None),
    }
}

#[cfg(feature = "olap")]
pub(crate) fn open_olap_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pipeline_id: u32,
    drop_policy: deltaring_connector::DropColumnPolicy,
) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
    let (dialect, fe_http, fail_http, be_allow, fe_my_port, fail_my, user, pass, part, conn_ms, io_ms, tls) = match cfg {
        SinkConfig::Starrocks {
            fe_http_addr, failover_fe_http_addrs, be_host_allowlist, fe_mysql_port, failover_fe_mysql_addrs,
            user, password, partition_by_date, connect_timeout_ms, io_timeout_ms, tls, ..
        } => (
            crate::olap::OlapDialect::StarRocks, fe_http_addr, failover_fe_http_addrs, be_host_allowlist,
            *fe_mysql_port, failover_fe_mysql_addrs, user, password.as_ref(),
            partition_by_date.clone(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref(),
        ),
        SinkConfig::Doris {
            fe_http_addr, failover_fe_http_addrs, be_host_allowlist, fe_mysql_port, failover_fe_mysql_addrs,
            user, password, partition_by_date, connect_timeout_ms, io_timeout_ms, tls, ..
        } => (
            crate::olap::OlapDialect::Doris, fe_http_addr, failover_fe_http_addrs, be_host_allowlist,
            *fe_mysql_port, failover_fe_mysql_addrs, user, password.as_ref(),
            partition_by_date.clone(), *connect_timeout_ms, *io_timeout_ms, tls.as_ref(),
        ),
        _ => unreachable!(),
    };
    let mut hcfg = crate::olap::HttpStarRocksConfig::new(
        fe_http, &target_table.namespace, &target_table.name, user, pass.map_or("", |p| p.as_str()),
    )
    .with_failover_fe_addrs(fail_http.clone())
    .with_be_host_allowlist(be_allow.clone());
    hcfg.connect_timeout = Duration::from_millis(conn_ms.max(100));
    hcfg.io_timeout = Duration::from_millis(io_ms.max(100));
    hcfg.tls = tls.cloned();
    let transport = crate::olap::HttpStarRocksTransport::new(hcfg)?;
    let committer = crate::olap::StarRocks2PcCommitter::new(pipeline_id, transport);
    #[cfg(feature = "mysql")]
    if let Some(mysql_port) = fe_my_port {
        let (primary_mysql, failover_mysql) =
            derive_olap_failover_mysql(fe_http, mysql_port, fail_http, fail_my)?;
        let client = crate::olap::connect_fe_mysql_with_failover_tls(
            &primary_mysql, &failover_mysql, user, pass.map(|p| p.as_str()),
            Some(&target_table.namespace),
            Duration::from_millis(conn_ms.max(100)),
            Duration::from_millis(io_ms.max(100)),
            tls,
        )?;
        let ddl = crate::olap::MysqlOlapDdlExecutor::new(client);
        return Ok(Box::new(
            crate::olap::OlapTableSink::new(dialect, &target_table.namespace, &target_table.name, committer, ddl)
                .with_drop_policy(drop_policy)
                .with_date_partition(part),
        ));
    }
    #[cfg(not(feature = "mysql"))]
    let _ = (fe_my_port, fail_my);
    Ok(Box::new(
        crate::olap::OlapTableSink::new(
            dialect, &target_table.namespace, &target_table.name, committer, crate::olap::NoopOlapDdlExecutor,
        )
        .with_drop_policy(drop_policy)
        .with_date_partition(part),
    ))
}
