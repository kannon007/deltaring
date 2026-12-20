//! M3 Slice 1 Enterprise Connector Factory Wiring (`deltaring-connectors::factory_m3`).
//!
//! Wires `oracle`, `mssql`, `mongodb`, and generic `sidecar` sources & sinks onto bounded
//! out-of-process [`IpcSidecarBridge`] / [`MongoSidecarConnector`] transports (zero C FFI in
//! `deltaringd`, isolated `env_clear()`, and C1 reconcile readback).

#[cfg(feature = "mongodb")]
use std::path::Path;

#[cfg(feature = "mongodb")]
use deltaring_connector::{
    MongoSchemaModeSpec, MongoSinkConfig, MongoSourceConfig, TlsConfigSpec,
};
use deltaring_connector::{
    AdbcIsolationMode, AdbcSessionConfig, CommitGuarantee, ConnectorError, IpcSidecarBridge,
    ManagedBatchSource, ManagedTableSink, MssqlSinkConfig, MssqlSourceConfig, MultiplexedCdcStream,
    OpaqueCursor, OracleSinkConfig, OracleSourceConfig, SidecarLimitsConfig, SidecarSinkConfig,
    SidecarSourceConfig, SinkCapabilities, SinkConfig, SourceCapabilities, SourceConfig, TableId,
};

#[cfg(feature = "mongodb")]
pub fn resolve_mongo_sidecar_bin(explicit: Option<&str>) -> Result<String, ConnectorError> {
    if let Some(s) = explicit.filter(|p| !p.trim().is_empty()) {
        return Ok(s.to_string());
    }
    let bin_name = if cfg!(windows) { "deltaring-mongo-sidecar.exe" } else { "deltaring-mongo-sidecar" };
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join(bin_name);
            if sibling.is_file() {
                return Ok(sibling.to_string_lossy().into_owned());
            }
            if let Some(parent) = dir.parent() {
                let target_bin = parent.join(bin_name);
                if target_bin.is_file() {
                    return Ok(target_bin.to_string_lossy().into_owned());
                }
            }
        }
    }
    for env_key in ["DELTARING_MONGO_SIDECAR_BIN", "CARGO_BIN_EXE_deltaring-mongo-sidecar"] {
        if let Ok(v) = std::env::var(env_key) {
            if !v.trim().is_empty() && Path::new(&v).is_file() {
                return Ok(v);
            }
        }
    }
    Ok(bin_name.to_string())
}

#[cfg(feature = "mongodb")]
#[allow(clippy::too_many_arguments)]
pub fn build_mongo_sidecar_envs(
    host: &str,
    port: u16,
    user: Option<&str>,
    password: Option<&str>,
    auth_source: &str,
    database: &str,
    schema_mode: MongoSchemaModeSpec,
    max_expanded_columns: usize,
    update_lookup: bool,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    change_await_ms: u32,
) -> Vec<(String, String)> {
    let mut envs = vec![
        ("DELTARING_MONGO_HOST".into(), host.to_string()),
        ("DELTARING_MONGO_PORT".into(), port.to_string()),
        ("DELTARING_MONGO_AUTH_SOURCE".into(), auth_source.to_string()),
        ("DELTARING_MONGO_DB".into(), database.to_string()),
        (
            "DELTARING_MONGO_SCHEMA_MODE".into(),
            match schema_mode {
                MongoSchemaModeSpec::ControlledFlatten => "controlled_flatten".into(),
                MongoSchemaModeSpec::RawDocument => "raw_document".into(),
            },
        ),
        ("DELTARING_MONGO_MAX_COLS".into(), max_expanded_columns.to_string()),
        ("DELTARING_MONGO_UPDATE_LOOKUP".into(), if update_lookup { "true" } else { "false" }.into()),
        ("DELTARING_MONGO_CONNECT_TIMEOUT_MS".into(), connect_timeout_ms.to_string()),
        ("DELTARING_MONGO_IO_TIMEOUT_MS".into(), io_timeout_ms.to_string()),
        ("DELTARING_MONGO_CHANGE_AWAIT_MS".into(), change_await_ms.to_string()),
    ];
    if let Some(u) = user.filter(|s| !s.is_empty()) {
        envs.push(("DELTARING_MONGO_USER".into(), u.to_string()));
    }
    if let Some(p) = password.filter(|s| !s.is_empty()) {
        envs.push(("DELTARING_MONGO_PASSWORD".into(), p.to_string()));
    }
    envs
}

/// Appends unified `DELTARING_MONGO_TLS_*` environment variables for `deltaring-mongo-sidecar`.
#[cfg(feature = "mongodb")]
pub fn append_mongo_tls_envs(envs: &mut Vec<(String, String)>, tls: Option<&TlsConfigSpec>) {
    let Some(t) = tls else { return };
    envs.push(("DELTARING_MONGO_TLS_MODE".into(), t.mode.as_str().to_string()));
    if let Some(ref ca) = t.ca_cert_path {
        envs.push(("DELTARING_MONGO_TLS_CA_CERT_PATH".into(), ca.to_string_lossy().into_owned()));
    }
    if let Some(ref cc) = t.client_cert_path {
        envs.push(("DELTARING_MONGO_TLS_CLIENT_CERT_PATH".into(), cc.to_string_lossy().into_owned()));
    }
    if let Some(ref ck) = t.client_key_path {
        envs.push(("DELTARING_MONGO_TLS_CLIENT_KEY_PATH".into(), ck.to_string_lossy().into_owned()));
    }
    if let Some(ref sn) = t.server_name {
        envs.push(("DELTARING_MONGO_TLS_SERVER_NAME".into(), sn.clone()));
    }
}

#[allow(clippy::too_many_arguments)]
fn build_adbc_sidecar_bridge(
    dialect: &'static str,
    uri: &str,
    driver_path: Option<&str>,
    entrypoint: Option<&str>,
    session_timezone: &str,
    isolation_level: Option<&str>,
    stmt_cache_cap: usize,
    lob_chunk_bytes: usize,
    max_lob_bytes: usize,
    options: &std::collections::BTreeMap<String, String>,
    sidecar_bin: Option<&str>,
    sidecar_args: &[String],
    limits_cfg: &SidecarLimitsConfig,
    extra_envs: Vec<(String, String)>,
    sink_table: TableId,
    case_sensitive: bool,
    has_pk: bool,
) -> Result<IpcSidecarBridge, ConnectorError> {
    let prog = sidecar_bin
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "{dialect} endpoint requires 'sidecar_bin' to run C ADBC/CDC drivers out-of-process"
            ))
        })?;
    let mut cfg = AdbcSessionConfig {
        uri: uri.to_string(),
        driver_path: driver_path.map(str::to_string),
        entrypoint: entrypoint.map(str::to_string),
        options: options.clone(),
        session_timezone: session_timezone.to_string(),
        isolation_level: isolation_level.map(str::to_string),
        stmt_cache_cap,
        lob_chunk_bytes,
        max_lob_bytes,
        isolation: AdbcIsolationMode::subprocess(
            prog,
            sidecar_args.to_vec(),
            limits_cfg.into_sidecar_limits(Vec::new()),
        ),
    };
    cfg.options.entry("deltaring.dialect".into()).or_insert_with(|| dialect.into());
    let src_caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: false,
        emits_unchanged_large_cols: true,
    };
    let sink_caps = SinkCapabilities {
        commit_guarantee: if has_pk { CommitGuarantee::IdempotentReplay } else { CommitGuarantee::AtLeastOnce },
        accepts_ordered_op_stream: false,
        supports_upsert: has_pk,
        supports_delete_by_key: has_pk,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: has_pk,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: case_sensitive,
    };
    cfg.build_sidecar_bridge(dialect, sink_table, src_caps, sink_caps, extra_envs)
}

fn oracle_src_bridge(c: &OracleSourceConfig, sink_table: TableId) -> Result<IpcSidecarBridge, ConnectorError> {
    let mut envs = Vec::new();
    if let Some(ref u) = c.user { envs.push(("DELTARING_ADBC_USER".into(), u.clone())); }
    if let Some(ref p) = c.password { envs.push(("DELTARING_ADBC_PASSWORD".into(), p.as_str().into())); }
    if let Some(ref s) = c.service_name { envs.push(("DELTARING_ORACLE_SERVICE".into(), s.clone())); }
    if let Some(scn) = c.snapshot_scn { envs.push(("DELTARING_ORACLE_SNAPSHOT_SCN".into(), scn.to_string())); }
    build_adbc_sidecar_bridge(
        "oracle", &c.uri, c.driver_path.as_deref(), c.entrypoint.as_deref(), &c.session_timezone, None,
        c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.options,
        c.sidecar_bin.as_deref(), &c.sidecar_args, &c.sidecar_limits, envs, sink_table, true, true,
    )
}

fn mssql_src_bridge(c: &MssqlSourceConfig, sink_table: TableId) -> Result<IpcSidecarBridge, ConnectorError> {
    let mut envs = Vec::new();
    if let Some(ref u) = c.user { envs.push(("DELTARING_ADBC_USER".into(), u.clone())); }
    if let Some(ref p) = c.password { envs.push(("DELTARING_ADBC_PASSWORD".into(), p.as_str().into())); }
    if let Some(ref db) = c.database { envs.push(("DELTARING_MSSQL_DB".into(), db.clone())); }
    if let Some(ref rv) = c.rowversion_column { envs.push(("DELTARING_MSSQL_ROWVERSION_COL".into(), rv.clone())); }
    let iso = c.snapshot_isolation.then_some("SNAPSHOT");
    build_adbc_sidecar_bridge(
        "mssql", &c.uri, c.driver_path.as_deref(), c.entrypoint.as_deref(), &c.session_timezone, iso,
        c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.options,
        c.sidecar_bin.as_deref(), &c.sidecar_args, &c.sidecar_limits, envs, sink_table, false, true,
    )
}

fn sidecar_src_bridge(c: &SidecarSourceConfig, sink_table: TableId) -> IpcSidecarBridge {
    let envs: Vec<(String, String)> = c.env.iter().map(|(k, v)| (k.clone(), v.as_str().to_string())).collect();
    let limits = c.limits.into_sidecar_limits(envs);
    let src_caps = SourceCapabilities {
        supports_cdc: c.supports_cdc,
        supports_exported_snapshot: false,
        emits_full_before_image: c.emits_full_before_image,
        emits_unchanged_large_cols: true,
    };
    let sink_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtLeastOnce,
        accepts_ordered_op_stream: false,
        supports_upsert: false,
        supports_delete_by_key: false,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    IpcSidecarBridge::from_command_bounded(
        c.program.clone(), c.args.clone(), limits, "sidecar", sink_table, src_caps, sink_caps,
    )
}

#[cfg(feature = "mongodb")]
fn open_mongo_source_connector(c: &MongoSourceConfig, resume: Option<&OpaqueCursor>) -> Result<crate::mongodb::MongoSidecarConnector, ConnectorError> {
    let bin = resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref())?;
    let mut envs = build_mongo_sidecar_envs(
        &c.host, c.port, c.user.as_deref(), c.password.as_ref().map(|p| p.as_str()),
        &c.auth_source, &c.database, c.schema_mode, c.max_expanded_columns,
        c.full_document_update_lookup, c.connect_timeout_ms, c.io_timeout_ms,
        c.change_stream_max_await_ms,
    );
    append_mongo_tls_envs(&mut envs, c.tls.as_ref());
    let limits = c.sidecar_limits.into_sidecar_limits(envs);
    Ok(crate::mongodb::MongoSidecarConnector::from_command_bounded(
        bin, Vec::new(), limits, TableId::new(&c.database, "_source"), c.full_document_update_lookup,
    )
    .with_initial_cdc_cursor(resume.cloned()))
}

#[cfg(feature = "mongodb")]
fn open_mongo_sink_connector(c: &MongoSinkConfig, target_table: &TableId) -> Result<crate::mongodb::MongoSidecarConnector, ConnectorError> {
    let bin = resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref())?;
    let mut envs = build_mongo_sidecar_envs(
        &c.host, c.port, c.user.as_deref(), c.password.as_ref().map(|p| p.as_str()),
        &c.auth_source, &c.database, c.schema_mode, c.max_expanded_columns,
        true, c.connect_timeout_ms, c.io_timeout_ms, 500,
    );
    append_mongo_tls_envs(&mut envs, c.tls.as_ref());
    let limits = c.sidecar_limits.into_sidecar_limits(envs);
    Ok(crate::mongodb::MongoSidecarConnector::from_command_bounded(
        bin, Vec::new(), limits, target_table.clone(), true,
    ))
}

fn oracle_sink_bridge(c: &OracleSinkConfig, target_table: &TableId, has_pk: bool) -> Result<IpcSidecarBridge, ConnectorError> {
    let mut envs = Vec::new();
    if let Some(ref u) = c.user { envs.push(("DELTARING_ADBC_USER".into(), u.clone())); }
    if let Some(ref p) = c.password { envs.push(("DELTARING_ADBC_PASSWORD".into(), p.as_str().into())); }
    build_adbc_sidecar_bridge(
        "oracle", &c.uri, c.driver_path.as_deref(), c.entrypoint.as_deref(), &c.session_timezone, None,
        c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.options,
        c.sidecar_bin.as_deref(), &c.sidecar_args, &c.sidecar_limits, envs, target_table.clone(), true, has_pk,
    )
}

fn mssql_sink_bridge(c: &MssqlSinkConfig, target_table: &TableId, has_pk: bool) -> Result<IpcSidecarBridge, ConnectorError> {
    let mut envs = Vec::new();
    if let Some(ref u) = c.user { envs.push(("DELTARING_ADBC_USER".into(), u.clone())); }
    if let Some(ref p) = c.password { envs.push(("DELTARING_ADBC_PASSWORD".into(), p.as_str().into())); }
    if let Some(ref db) = c.database { envs.push(("DELTARING_MSSQL_DB".into(), db.clone())); }
    build_adbc_sidecar_bridge(
        "mssql", &c.uri, c.driver_path.as_deref(), c.entrypoint.as_deref(), &c.session_timezone, None,
        c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.options,
        c.sidecar_bin.as_deref(), &c.sidecar_args, &c.sidecar_limits, envs, target_table.clone(), false, has_pk,
    )
}

fn sidecar_sink_bridge(c: &SidecarSinkConfig, target_table: &TableId) -> IpcSidecarBridge {
    let envs: Vec<(String, String)> = c.env.iter().map(|(k, v)| (k.clone(), v.as_str().to_string())).collect();
    let limits = c.limits.into_sidecar_limits(envs);
    let sink_caps = SinkCapabilities {
        commit_guarantee: if c.supports_upsert { CommitGuarantee::IdempotentReplay } else { CommitGuarantee::AtLeastOnce },
        accepts_ordered_op_stream: false,
        supports_upsert: c.supports_upsert,
        supports_delete_by_key: c.supports_delete_by_key,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    IpcSidecarBridge::from_command_bounded(
        c.program.clone(), c.args.clone(), limits, "sidecar", target_table.clone(), SourceCapabilities::default(), sink_caps,
    )
}

pub(crate) fn open_m3_batch_source(cfg: &SourceConfig) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    match cfg {
        SourceConfig::Oracle(c) => Ok(Some(Box::new(oracle_src_bridge(c, TableId::new("oracle", "_source"))?))),
        SourceConfig::Mssql(c) => Ok(Some(Box::new(mssql_src_bridge(c, TableId::new("mssql", "_source"))?))),
        #[cfg(feature = "mongodb")]
        SourceConfig::Mongodb(c) => Ok(Some(Box::new(open_mongo_source_connector(c, None)?))),
        #[cfg(not(feature = "mongodb"))]
        SourceConfig::Mongodb(_) => Err(ConnectorError::InvalidInput("MongoDB source requires feature 'mongodb'".into())),
        SourceConfig::Sidecar(c) => Ok(Some(Box::new(sidecar_src_bridge(c, TableId::new("sidecar", "_source"))))),
        _ => Ok(None),
    }
}

pub(crate) fn open_m3_cdc_stream(
    cfg: &SourceConfig,
    resume_cursor: Option<&OpaqueCursor>,
) -> Result<Option<Box<dyn MultiplexedCdcStream>>, ConnectorError> {
    match cfg {
        SourceConfig::Oracle(c) => Ok(Some(Box::new(
            oracle_src_bridge(c, TableId::new("oracle", "_source"))?.with_initial_cdc_cursor(resume_cursor.cloned()),
        ))),
        SourceConfig::Mssql(c) => Ok(Some(Box::new(
            mssql_src_bridge(c, TableId::new("mssql", "_source"))?.with_initial_cdc_cursor(resume_cursor.cloned()),
        ))),
        #[cfg(feature = "mongodb")]
        SourceConfig::Mongodb(c) => Ok(Some(Box::new(open_mongo_source_connector(c, resume_cursor)?))),
        #[cfg(not(feature = "mongodb"))]
        SourceConfig::Mongodb(_) => Err(ConnectorError::InvalidInput("MongoDB CDC requires feature 'mongodb'".into())),
        SourceConfig::Sidecar(c) => Ok(Some(Box::new(
            sidecar_src_bridge(c, TableId::new("sidecar", "_source")).with_initial_cdc_cursor(resume_cursor.cloned()),
        ))),
        _ => Ok(None),
    }
}

pub(crate) fn open_m3_table_sink(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
) -> Result<Option<Box<dyn ManagedTableSink>>, ConnectorError> {
    let has_pk = !pk_columns.is_empty();
    match cfg {
        SinkConfig::Oracle(c) => Ok(Some(Box::new(oracle_sink_bridge(c, target_table, has_pk)?))),
        SinkConfig::Mssql(c) => Ok(Some(Box::new(mssql_sink_bridge(c, target_table, has_pk)?))),
        #[cfg(feature = "mongodb")]
        SinkConfig::Mongodb(c) => Ok(Some(Box::new(open_mongo_sink_connector(c, target_table)?))),
        #[cfg(not(feature = "mongodb"))]
        SinkConfig::Mongodb(_) => Err(ConnectorError::InvalidInput("MongoDB sink requires feature 'mongodb'".into())),
        SinkConfig::Sidecar(c) => Ok(Some(Box::new(sidecar_sink_bridge(c, target_table)))),
        _ => Ok(None),
    }
}

pub(crate) fn open_m3_sink_as_batch_source(
    cfg: &SinkConfig,
    target_table: &TableId,
    pk_columns: &[String],
) -> Result<Option<Box<dyn ManagedBatchSource>>, ConnectorError> {
    let has_pk = !pk_columns.is_empty();
    match cfg {
        SinkConfig::Oracle(c) => Ok(Some(Box::new(oracle_sink_bridge(c, target_table, has_pk)?))),
        SinkConfig::Mssql(c) => Ok(Some(Box::new(mssql_sink_bridge(c, target_table, has_pk)?))),
        #[cfg(feature = "mongodb")]
        SinkConfig::Mongodb(c) => Ok(Some(Box::new(open_mongo_sink_connector(c, target_table)?))),
        #[cfg(not(feature = "mongodb"))]
        SinkConfig::Mongodb(_) => Err(ConnectorError::InvalidInput("MongoDB reconcile readback requires feature 'mongodb'".into())),
        SinkConfig::Sidecar(c) => Ok(Some(Box::new(sidecar_sink_bridge(c, target_table)))),
        _ => Ok(None),
    }
}
