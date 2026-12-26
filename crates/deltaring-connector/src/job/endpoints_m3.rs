//! M3 Slice 1 Enterprise Endpoint Configs (`oracle`, `mssql`, `mongodb`, `sidecar` + `SidecarLimitsConfig`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero concrete DB/driver dependencies, full `${ENV:VAR}`
//! credential redaction via [`RedactedString`], and `deny_unknown_fields`.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::bridges::adbc_session::{
    validate_adbc_timezone, DEFAULT_ADBC_LOB_CHUNK_BYTES, DEFAULT_ADBC_MAX_LOB_BYTES,
    DEFAULT_ADBC_STMT_CACHE_CAP, DEFAULT_ADBC_TIMEZONE,
};
use crate::bridges::sidecar_transport::{
    default_sidecar_env_allowlist, SidecarLimits, DEFAULT_SIDECAR_MAX_RESPAWNS,
    DEFAULT_SIDECAR_MAX_STDERR_BYTES,
};
use crate::bridges::DEFAULT_MAX_SIDECAR_FRAME_BYTES;
use crate::job::endpoints::{de_u16_or_str, DropPolicySpec, RedactedString, SinkConfig, SourceConfig};
use crate::job::env_expand::extract_uri_password;
use crate::job::tls_config::{validate_opt_tls_tcp, TlsConfigSpec};
use crate::model::{CommitGuarantee, ConnectorError, SinkCapabilities, TableId, WriteMode};
use crate::schema_planner::DropColumnPolicy;

fn d_rpc_ms() -> u64 { 30_000 }
fn d_max_frame() -> usize { DEFAULT_MAX_SIDECAR_FRAME_BYTES }
fn d_max_mem_mb() -> Option<u64> { Some(512) }
fn d_max_respawns() -> u64 { DEFAULT_SIDECAR_MAX_RESPAWNS }
fn d_max_stderr() -> usize { DEFAULT_SIDECAR_MAX_STDERR_BYTES }
fn d_tz() -> String { DEFAULT_ADBC_TIMEZONE.into() }
fn d_stmt_cap() -> usize { DEFAULT_ADBC_STMT_CACHE_CAP }
fn d_lob_chunk() -> usize { DEFAULT_ADBC_LOB_CHUNK_BYTES }
fn d_max_lob() -> usize { DEFAULT_ADBC_MAX_LOB_BYTES }
fn d_true() -> bool { true }
fn d_mongo_port() -> u16 { 27017 }
fn d_mongo_auth_src() -> String { "admin".into() }
fn d_mongo_max_cols() -> usize { 128 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }
fn d_cs_await_ms() -> u32 { 500 }

/// Declarative OS-level isolation & resource bounds enforced on [`crate::IpcSidecarBridge`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SidecarLimitsConfig {
    #[serde(default = "d_rpc_ms")] pub rpc_timeout_ms: u64,
    #[serde(default = "d_max_frame")] pub max_frame_bytes: usize,
    #[serde(default = "d_max_mem_mb")] pub max_memory_mb: Option<u64>,
    #[serde(default = "d_max_respawns")] pub max_respawns: u64,
    #[serde(default = "d_max_stderr")] pub max_stderr_bytes: usize,
    #[serde(default)] pub env_allowlist: Option<Vec<String>>,
}

impl Default for SidecarLimitsConfig {
    fn default() -> Self {
        Self {
            rpc_timeout_ms: d_rpc_ms(), max_frame_bytes: d_max_frame(), max_memory_mb: d_max_mem_mb(),
            max_respawns: d_max_respawns(), max_stderr_bytes: d_max_stderr(), env_allowlist: None,
        }
    }
}

impl SidecarLimitsConfig {
    pub fn validate(&self, ctx: &str) -> Result<(), ConnectorError> {
        if self.rpc_timeout_ms == 0 || self.max_frame_bytes < 4096 || self.max_memory_mb == Some(0) {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.sidecar_limits has invalid timeout/frame/memory bounds")));
        }
        Ok(())
    }

    pub fn into_sidecar_limits(&self, extra_envs: Vec<(String, String)>) -> SidecarLimits {
        SidecarLimits {
            rpc_timeout: Duration::from_millis(self.rpc_timeout_ms.max(10)),
            max_frame_bytes: self.max_frame_bytes,
            max_memory_bytes: self.max_memory_mb.map(|mb| mb.saturating_mul(1024 * 1024)),
            max_respawns: self.max_respawns,
            max_stderr_bytes: self.max_stderr_bytes,
            env_allowlist: self.env_allowlist.clone().unwrap_or_else(default_sidecar_env_allowlist),
            extra_envs,
        }
    }
}

/// Oracle Database Source config (`kind: oracle`, isolated via ADBC/CDC sidecar).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OracleSourceConfig {
    pub uri: String,
    #[serde(default)] pub driver_path: Option<String>,
    #[serde(default)] pub entrypoint: Option<String>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub service_name: Option<String>,
    #[serde(default = "d_tz")] pub session_timezone: String,
    #[serde(default)] pub snapshot_scn: Option<u64>,
    #[serde(default = "d_stmt_cap")] pub stmt_cache_cap: usize,
    #[serde(default = "d_lob_chunk")] pub lob_chunk_bytes: usize,
    #[serde(default = "d_max_lob")] pub max_lob_bytes: usize,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default)] pub sidecar_args: Vec<String>,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub options: BTreeMap<String, String>,
}

/// Oracle Database Sink config (`kind: oracle`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OracleSinkConfig {
    pub uri: String,
    #[serde(default)] pub driver_path: Option<String>,
    #[serde(default)] pub entrypoint: Option<String>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default = "d_tz")] pub session_timezone: String,
    #[serde(default = "d_stmt_cap")] pub stmt_cache_cap: usize,
    #[serde(default = "d_lob_chunk")] pub lob_chunk_bytes: usize,
    #[serde(default = "d_max_lob")] pub max_lob_bytes: usize,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default)] pub sidecar_args: Vec<String>,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub options: BTreeMap<String, String>,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
}

/// SQL Server Source config (`kind: mssql`, isolated via ADBC/CDC sidecar).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MssqlSourceConfig {
    pub uri: String,
    #[serde(default)] pub driver_path: Option<String>,
    #[serde(default)] pub entrypoint: Option<String>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub database: Option<String>,
    #[serde(default = "d_tz")] pub session_timezone: String,
    #[serde(default = "d_true")] pub snapshot_isolation: bool,
    #[serde(default)] pub rowversion_column: Option<String>,
    #[serde(default = "d_stmt_cap")] pub stmt_cache_cap: usize,
    #[serde(default = "d_lob_chunk")] pub lob_chunk_bytes: usize,
    #[serde(default = "d_max_lob")] pub max_lob_bytes: usize,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default)] pub sidecar_args: Vec<String>,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub options: BTreeMap<String, String>,
}

/// SQL Server Sink config (`kind: mssql`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MssqlSinkConfig {
    pub uri: String,
    #[serde(default)] pub driver_path: Option<String>,
    #[serde(default)] pub entrypoint: Option<String>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub database: Option<String>,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default = "d_tz")] pub session_timezone: String,
    #[serde(default = "d_stmt_cap")] pub stmt_cache_cap: usize,
    #[serde(default = "d_lob_chunk")] pub lob_chunk_bytes: usize,
    #[serde(default = "d_max_lob")] pub max_lob_bytes: usize,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default)] pub sidecar_args: Vec<String>,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub options: BTreeMap<String, String>,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MongoSchemaModeSpec { #[default] ControlledFlatten, RawDocument }

/// MongoDB Source config (`kind: mongodb`, runs via standalone `deltaring-mongo-sidecar`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoSourceConfig {
    pub host: String,
    #[serde(default = "d_mongo_port", deserialize_with = "de_u16_or_str")] pub port: u16,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default = "d_mongo_auth_src")] pub auth_source: String,
    pub database: String,
    #[serde(default)] pub schema_mode: MongoSchemaModeSpec,
    #[serde(default = "d_mongo_max_cols")] pub max_expanded_columns: usize,
    #[serde(default = "d_true")] pub full_document_update_lookup: bool,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default = "d_cs_await_ms")] pub change_stream_max_await_ms: u32,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

/// MongoDB Sink config (`kind: mongodb`, runs via standalone `deltaring-mongo-sidecar`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongoSinkConfig {
    pub host: String,
    #[serde(default = "d_mongo_port", deserialize_with = "de_u16_or_str")] pub port: u16,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default = "d_mongo_auth_src")] pub auth_source: String,
    pub database: String,
    #[serde(default)] pub collection_name: Option<String>,
    #[serde(default)] pub schema_mode: MongoSchemaModeSpec,
    #[serde(default = "d_mongo_max_cols")] pub max_expanded_columns: usize,
    #[serde(default)] pub sidecar_bin: Option<String>,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
    #[serde(default)] pub sidecar_limits: SidecarLimitsConfig,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

/// Generic Out-of-Process Arrow IPC Sidecar Source config (`kind: sidecar`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SidecarSourceConfig {
    pub program: String,
    #[serde(default)] pub args: Vec<String>,
    #[serde(default)] pub env: BTreeMap<String, RedactedString>,
    #[serde(default = "d_true")] pub supports_cdc: bool,
    #[serde(default)] pub emits_full_before_image: bool,
    #[serde(default)] pub limits: SidecarLimitsConfig,
}

/// Generic Out-of-Process Arrow IPC Sidecar Sink config (`kind: sidecar`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SidecarSinkConfig {
    pub program: String,
    #[serde(default)] pub args: Vec<String>,
    #[serde(default)] pub env: BTreeMap<String, RedactedString>,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default = "d_true")] pub supports_upsert: bool,
    #[serde(default = "d_true")] pub supports_delete_by_key: bool,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
    #[serde(default)] pub limits: SidecarLimitsConfig,
}

fn validate_adbc(ctx: &str, uri: &str, tz: &str, cap: usize, chunk: usize, max_lob: usize, lim: &SidecarLimitsConfig) -> Result<(), ConnectorError> {
    if uri.trim().is_empty() { return Err(ConnectorError::InvalidInput(format!("{ctx} requires non-empty uri"))); }
    let _ = validate_adbc_timezone(tz)?;
    if cap == 0 || chunk < 1024 || max_lob < chunk {
        return Err(ConnectorError::InvalidInput(format!("{ctx} invalid stmt_cache_cap or LOB bounds")));
    }
    lim.validate(ctx)
}

pub(crate) fn validate_m3_source(src: &SourceConfig, sink: &SinkConfig, is_streaming: bool, write_mode: &WriteMode, has_transform: bool) -> Result<(), ConnectorError> {
    match src {
        SourceConfig::Oracle(c) => validate_adbc("source.oracle", &c.uri, &c.session_timezone, c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.sidecar_limits),
        SourceConfig::Mssql(c) => validate_adbc("source.mssql", &c.uri, &c.session_timezone, c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.sidecar_limits),
        SourceConfig::Mongodb(c) => {
            if c.host.trim().is_empty() || c.port == 0 || c.database.trim().is_empty() || c.max_expanded_columns == 0 || c.connect_timeout_ms == 0 || c.io_timeout_ms == 0 {
                return Err(ConnectorError::InvalidInput("source.mongodb requires host, port, database, max_expanded_columns > 0, and >0 timeouts".into()));
            }
            if is_streaming && !c.full_document_update_lookup && !(matches!(sink, SinkConfig::Mongodb(_)) && *write_mode == WriteMode::Upsert && !has_transform) {
                return Err(ConnectorError::PreflightRejected("source.mongodb CDC with full_document_update_lookup=false is only supported for direct MongoDB-to-MongoDB Upsert pipelines without transforms".into()));
            }
            validate_opt_tls_tcp(c.tls.as_ref(), "source.mongodb", false)?;
            c.sidecar_limits.validate("source.mongodb")
        }
        SourceConfig::Sidecar(c) => {
            if c.program.trim().is_empty() { return Err(ConnectorError::InvalidInput("source.sidecar requires non-empty program".into())); }
            if is_streaming && !c.supports_cdc { return Err(ConnectorError::PreflightRejected("source.sidecar has supports_cdc=false".into())); }
            c.limits.validate("source.sidecar")
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_m3_sink(sink: &SinkConfig) -> Result<(), ConnectorError> {
    match sink {
        SinkConfig::Oracle(c) => validate_adbc("sink.oracle", &c.uri, &c.session_timezone, c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.sidecar_limits),
        SinkConfig::Mssql(c) => validate_adbc("sink.mssql", &c.uri, &c.session_timezone, c.stmt_cache_cap, c.lob_chunk_bytes, c.max_lob_bytes, &c.sidecar_limits),
        SinkConfig::Mongodb(c) => {
            if c.host.trim().is_empty() || c.port == 0 || c.database.trim().is_empty() || c.max_expanded_columns == 0 || c.connect_timeout_ms == 0 || c.io_timeout_ms == 0 {
                return Err(ConnectorError::InvalidInput("sink.mongodb requires host, port, database, max_expanded_columns > 0, and >0 timeouts".into()));
            }
            validate_opt_tls_tcp(c.tls.as_ref(), "sink.mongodb", false)?;
            c.sidecar_limits.validate("sink.mongodb")
        }
        SinkConfig::Sidecar(c) => {
            if c.program.trim().is_empty() { return Err(ConnectorError::InvalidInput("sink.sidecar requires non-empty program".into())); }
            c.limits.validate("sink.sidecar")
        }
        _ => Ok(()),
    }
}

fn push_opt<'a>(opt: &'a Option<RedactedString>, out: &mut Vec<&'a str>) {
    if let Some(ref s) = opt { if !s.as_str().is_empty() { out.push(s.as_str()); } }
}

fn push_uri_pw<'a>(uri: &'a str, out: &mut Vec<&'a str>) {
    if let Some(pw) = extract_uri_password(uri) { out.push(pw); }
}

pub(crate) fn push_m3_secrets<'a>(src: &'a SourceConfig, sink: &'a SinkConfig, out: &mut Vec<&'a str>) {
    match src {
        SourceConfig::Oracle(c) => { push_opt(&c.password, out); push_uri_pw(&c.uri, out); }
        SourceConfig::Mssql(c) => { push_opt(&c.password, out); push_uri_pw(&c.uri, out); }
        SourceConfig::Mongodb(c) => { push_opt(&c.password, out); push_uri_pw(&c.host, out); }
        SourceConfig::Sidecar(c) => for v in c.env.values() { if !v.as_str().is_empty() { out.push(v.as_str()); } },
        _ => {}
    }
    match sink {
        SinkConfig::Oracle(c) => { push_opt(&c.password, out); push_uri_pw(&c.uri, out); }
        SinkConfig::Mssql(c) => { push_opt(&c.password, out); push_uri_pw(&c.uri, out); }
        SinkConfig::Mongodb(c) => { push_opt(&c.password, out); push_uri_pw(&c.host, out); }
        SinkConfig::Sidecar(c) => for v in c.env.values() { if !v.as_str().is_empty() { out.push(v.as_str()); } },
        _ => {}
    }
}

pub(crate) fn sink_capabilities_m3(cfg: &SinkConfig, has_pk: bool) -> Option<SinkCapabilities> {
    let mk = |keyed: bool, partial: bool, cs: bool| SinkCapabilities {
        commit_guarantee: if keyed { CommitGuarantee::IdempotentReplay } else { CommitGuarantee::AtLeastOnce },
        accepts_ordered_op_stream: false, supports_upsert: keyed, supports_delete_by_key: keyed,
        supports_exact_keyless_delete: false, supports_partial_column_update: partial,
        supports_partition_overwrite: false, supports_online_ddl: true, case_sensitive_identifiers: cs,
    };
    match cfg {
        SinkConfig::Oracle(_) => Some(mk(has_pk, has_pk, true)),
        SinkConfig::Mssql(_) => Some(mk(has_pk, has_pk, false)),
        SinkConfig::Mongodb(_) => Some(mk(true, true, true)),
        SinkConfig::Sidecar(c) => Some(SinkCapabilities {
            commit_guarantee: if c.supports_upsert { CommitGuarantee::IdempotentReplay } else { CommitGuarantee::AtLeastOnce },
            accepts_ordered_op_stream: false, supports_upsert: c.supports_upsert,
            supports_delete_by_key: c.supports_delete_by_key, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }),
        _ => None,
    }
}

pub(crate) fn target_table_m3(cfg: &SinkConfig, src: &TableId) -> Option<TableId> {
    match cfg {
        SinkConfig::Oracle(c) => Some(TableId::new(c.target_namespace.clone().unwrap_or_else(|| src.namespace.clone()), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        SinkConfig::Mssql(c) => Some(TableId::new(c.target_namespace.clone().unwrap_or_else(|| src.namespace.clone()), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        SinkConfig::Mongodb(c) => Some(TableId::new(c.database.clone(), c.collection_name.clone().unwrap_or_else(|| src.name.clone()))),
        SinkConfig::Sidecar(c) => Some(TableId::new(c.target_namespace.clone().unwrap_or_else(|| src.namespace.clone()), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        _ => None,
    }
}

pub(crate) fn drop_policy_m3(cfg: &SinkConfig) -> Option<DropColumnPolicy> {
    match cfg {
        SinkConfig::Oracle(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Mssql(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Mongodb(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Sidecar(c) => Some(c.drop_column_policy.into_policy()),
        _ => None,
    }
}

pub(crate) fn require_exact_once_m3(cfg: &SinkConfig) -> Option<bool> {
    match cfg {
        SinkConfig::Oracle(c) => Some(c.require_exact_once),
        SinkConfig::Mssql(c) => Some(c.require_exact_once),
        SinkConfig::Mongodb(c) => Some(c.require_exact_once),
        SinkConfig::Sidecar(c) => Some(c.require_exact_once),
        _ => None,
    }
}

pub(crate) fn table_name_override_m3(cfg: &SinkConfig) -> Option<Option<&str>> {
    match cfg {
        SinkConfig::Oracle(c) => Some(c.table_name.as_deref()),
        SinkConfig::Mssql(c) => Some(c.table_name.as_deref()),
        SinkConfig::Mongodb(c) => Some(c.collection_name.as_deref()),
        SinkConfig::Sidecar(c) => Some(c.table_name.as_deref()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::job::parse_job_yaml_expanded;
    use crate::model::ConnectorError;

    fn mongo_cdc_yaml(read_mode: &str, schema_mode: &str, update_lookup: bool, sink_yaml: &str) -> String {
        format!(
            "version: 1\n\
             name: mongo_r_p0_5_test\n\
             read_mode: {read_mode}\n\
             write_mode: upsert\n\
             source:\n  kind: mongodb\n  host: 127.0.0.1\n  port: 27017\n  database: app\n  schema_mode: {schema_mode}\n  full_document_update_lookup: {update_lookup}\n\
             sink:\n{sink_yaml}\n\
             state:\n  checkpoint_dir: /tmp/ckpt_mongo_r_p0_5\n"
        )
    }

    #[test]
    fn r_p0_5_job_spec_validate_allows_mongo_to_mongo_raw_without_lookup_and_blocks_non_mongo() {
        let mongo_sink = "  kind: mongodb\n  host: 127.0.0.1\n  port: 27017\n  database: app_dst";
        let pg_sink = "  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  user: u\n  database: db";

        for (read_mode, schema_mode) in [
            ("cdc_only", "raw_document"),
            ("snapshot_then_cdc", "raw_document"),
            ("cdc_only", "controlled_flatten"),
        ] {
            let yaml = mongo_cdc_yaml(read_mode, schema_mode, false, mongo_sink);
            parse_job_yaml_expanded(&yaml)
                .expect("Mongo->Mongo partial field-merge must pass JobSpec::validate()")
                .validate()
                .unwrap();
        }

        for schema_mode in ["raw_document", "controlled_flatten"] {
            let yaml = mongo_cdc_yaml("cdc_only", schema_mode, false, pg_sink);
            let err = parse_job_yaml_expanded(&yaml).unwrap_err();
            assert!(
                matches!(err, ConnectorError::PreflightRejected(ref m) if m.contains("full_document_update_lookup")),
                "Mongo->non-Mongo {schema_mode} without updateLookup must fail preflight, got {err:?}"
            );
        }

        let snap_yaml = mongo_cdc_yaml("full_snapshot", "raw_document", false, pg_sink);
        parse_job_yaml_expanded(&snap_yaml).unwrap().validate().unwrap();
    }
}
