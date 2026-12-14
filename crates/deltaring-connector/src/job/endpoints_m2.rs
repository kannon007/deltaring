//! M2 Slice 2 Declarative Source, Sink & Compaction Endpoint Configs (`P2.5-P2.6` + `C4`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero concrete DB/HTTP/lakehouse dependencies,
//! full `${ENV:VAR}` secret redaction via [`RedactedString`], and `deny_unknown_fields`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::endpoints::{DropPolicySpec, RedactedString, SinkConfig, SourceConfig};
use crate::job::kafka_spec::ColumnSpec;
use crate::job::tls_config::{validate_opt_tls_http_url, validate_opt_tls_tcp, TlsConfigSpec};
use crate::model::{CommitGuarantee, ConnectorError, SinkCapabilities, TableId};

fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 30_000 }
fn d_s3_region() -> String { "us-east-1".into() }
fn d_default_ns() -> String { "default".into() }
fn d_files_tbl() -> String { "files".into() }
fn d_batch_size() -> usize { 4_096 }
fn d_true() -> bool { true }
fn d_max_rows_file() -> usize { 65_536 }
fn d_max_bytes_file() -> usize { 64 * 1024 * 1024 }
fn d_precreate_units() -> u32 { 3 }
fn d_ch_user() -> String { "default".into() }
fn d_ch_sign() -> String { "sign".into() }
fn d_ch_version() -> String { "_version".into() }
fn d_ch_deleted() -> String { "_is_deleted".into() }
fn d_ch_dedup_window() -> u64 { 1_000 }
fn d_compact_target_mb() -> u64 { 128 }
fn d_compact_small_mb() -> u64 { 64 }
fn d_compact_min_files() -> usize { 4 }
fn d_compact_keep_snaps() -> usize { 5 }
fn d_orphan_min_age_ms() -> u64 { 86_400_000 }
fn d_identity() -> String { "identity".into() }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3EndpointSpec {
    pub endpoint: String,
    pub bucket: String,
    #[serde(default)] pub prefix: String,
    #[serde(default = "d_s3_region")] pub region: String,
    #[serde(default)] pub access_key: Option<String>,
    #[serde(default)] pub secret_key: Option<RedactedString>,
    #[serde(default)] pub session_token: Option<RedactedString>,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

impl S3EndpointSpec {
    pub fn validate(&self, ctx: &str) -> Result<(), ConnectorError> {
        if self.endpoint.trim().is_empty() || self.bucket.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.s3 requires non-empty endpoint and bucket")));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.s3 timeouts must be > 0")));
        }
        validate_opt_tls_http_url(self.tls.as_ref(), &format!("{ctx}.s3"), &self.endpoint)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        if let Some(ref s) = self.secret_key { if !s.as_str().is_empty() { out.push(s.as_str()); } }
        if let Some(ref t) = self.session_token { if !t.as_str().is_empty() { out.push(t.as_str()); } }
    }
}

/// Declarative Iceberg v2 hidden partition field (`identity`, `bucket[N]`, `truncate[W]`, `year`/`month`/`day`/`hour`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergPartitionFieldSpec {
    pub column: String,
    #[serde(default = "d_identity")] pub transform: String,
    #[serde(default)] pub name: Option<String>,
}

/// Iceberg REST Catalog Source config (`kind: iceberg_rest`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestSourceConfig {
    pub uri: String,
    #[serde(default)] pub warehouse: Option<String>,
    #[serde(default)] pub prefix: Option<String>,
    #[serde(default)] pub token: Option<RedactedString>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default = "d_default_ns")] pub namespace: String,
    pub table: String,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub local_warehouse_dir: Option<PathBuf>,
    #[serde(default)] pub pk_columns: Vec<String>,
    #[serde(default)] pub from_snapshot_id: Option<i64>,
    #[serde(default = "d_batch_size")] pub batch_size: usize,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

/// Iceberg REST Catalog Sink config (`kind: iceberg_rest`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestSinkConfig {
    pub uri: String,
    #[serde(default)] pub warehouse: Option<String>,
    #[serde(default)] pub prefix: Option<String>,
    #[serde(default)] pub token: Option<RedactedString>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub local_warehouse_dir: Option<PathBuf>,
    #[serde(default)] pub partition_by: Vec<IcebergPartitionFieldSpec>,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilesFormatSpec { #[default] Parquet, Csv }

/// Native Local FS / S3 Parquet & CSV Source (`kind: files`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilesSourceConfig {
    #[serde(default)] pub path: Option<PathBuf>,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub prefix: String,
    #[serde(default)] pub glob: Option<String>,
    #[serde(default)] pub format: FilesFormatSpec,
    #[serde(default = "d_default_ns")] pub namespace: String,
    #[serde(default = "d_files_tbl")] pub table: String,
    #[serde(default)] pub schema: Vec<ColumnSpec>,
    #[serde(default)] pub pk_columns: Vec<String>,
    #[serde(default)] pub delimiter: Option<String>,
    #[serde(default = "d_true")] pub has_header: bool,
    #[serde(default)] pub null_literal: Option<String>,
    #[serde(default = "d_batch_size")] pub batch_size: usize,
}

/// Native Local FS / S3 Parquet & CSV Sink (`kind: files`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilesSinkConfig {
    #[serde(default)] pub path: Option<PathBuf>,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub prefix: String,
    #[serde(default)] pub format: FilesFormatSpec,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default)] pub partition_by: Vec<String>,
    #[serde(default = "d_max_rows_file")] pub max_rows_per_file: usize,
    #[serde(default = "d_max_bytes_file")] pub max_bytes_per_file: usize,
    #[serde(default)] pub delimiter: Option<String>,
    #[serde(default = "d_true")] pub write_header: bool,
    #[serde(default)] pub null_literal: Option<String>,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OlapDateGranularitySpec { #[default] Day, Month }

/// Optional dynamic date partition auto-DDL spec for StarRocks / Doris sinks.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OlapDatePartitionSpec {
    pub column: String,
    #[serde(default)] pub granularity: OlapDateGranularitySpec,
    #[serde(default)] pub retention_units: Option<u32>,
    #[serde(default = "d_precreate_units")] pub precreate_units: u32,
}

/// StarRocks / Doris parallel split read Source (`kind: starrocks` | `kind: doris`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OlapSourceConfig {
    pub fe_mysql_addr: String,
    #[serde(default)] pub failover_fe_mysql_addrs: Vec<String>,
    pub user: String,
    #[serde(default)] pub password: Option<RedactedString>,
    pub database: String,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseEngineSpec {
    MergeTree, CollapsingMergeTree, VersionedCollapsingMergeTree, #[default] ReplacingMergeTree,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseSourceConfig {
    pub endpoints: Vec<String>,
    pub database: String,
    #[serde(default = "d_ch_user")] pub user: String,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub use_final: bool,
    #[serde(default = "d_batch_size")] pub batch_size: usize,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseSinkConfig {
    pub endpoints: Vec<String>,
    pub database: String,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default = "d_ch_user")] pub user: String,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub engine: ClickHouseEngineSpec,
    #[serde(default = "d_ch_sign")] pub sign_column: String,
    #[serde(default = "d_ch_version")] pub version_column: String,
    #[serde(default = "d_ch_deleted")] pub is_deleted_column: String,
    #[serde(default)] pub order_by: Vec<String>,
    #[serde(default = "d_ch_dedup_window")] pub non_replicated_deduplication_window: u64,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

/// Commercial C4 Iceberg Small-File Compaction & Optional Post-Commit Trigger config (`compact:`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactJobConfig {
    #[serde(default)] pub auto_trigger_small_files: Option<usize>,
    #[serde(default = "d_compact_target_mb")] pub target_file_mb: u64,
    #[serde(default = "d_compact_small_mb")] pub small_file_mb: u64,
    #[serde(default = "d_compact_min_files")] pub min_input_files: usize,
    #[serde(default)] pub sort_by: Vec<String>,
    #[serde(default = "d_compact_keep_snaps")] pub keep_snapshots: usize,
    #[serde(default)] pub gc_orphans: bool,
    #[serde(default = "d_orphan_min_age_ms")] pub orphan_min_age_ms: u64,
}

impl Default for CompactJobConfig {
    fn default() -> Self {
        Self {
            auto_trigger_small_files: None, target_file_mb: d_compact_target_mb(),
            small_file_mb: d_compact_small_mb(), min_input_files: d_compact_min_files(),
            sort_by: Vec::new(), keep_snapshots: d_compact_keep_snaps(),
            gc_orphans: false, orphan_min_age_ms: d_orphan_min_age_ms(),
        }
    }
}

impl CompactJobConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.target_file_mb == 0 || self.small_file_mb == 0 || self.min_input_files == 0 || self.keep_snapshots == 0 {
            return Err(ConnectorError::InvalidInput("compact target_file_mb, small_file_mb, min_input_files, and keep_snapshots must be >= 1".into()));
        }
        if self.auto_trigger_small_files == Some(0) {
            return Err(ConnectorError::InvalidInput("compact.auto_trigger_small_files must be >= 1".into()));
        }
        Ok(())
    }
}

pub(crate) fn validate_m2_source(src: &SourceConfig, is_streaming: bool) -> Result<(), ConnectorError> {
    let reject_stream = |kind: &str| {
        if is_streaming {
            Err(ConnectorError::PreflightRejected(format!("{kind} source only supports full_snapshot and incremental_batch")))
        } else { Ok(()) }
    };
    match src {
        SourceConfig::Iceberg { s3: Some(s), .. } => s.validate("source.iceberg"),
        SourceConfig::IcebergRest(c) => {
            if c.uri.trim().is_empty() || c.table.trim().is_empty() {
                return Err(ConnectorError::InvalidInput("iceberg_rest source requires non-empty uri and table".into()));
            }
            reject_stream("iceberg_rest")?;
            validate_opt_tls_http_url(c.tls.as_ref(), "source.iceberg_rest", &c.uri)?;
            if let Some(ref s) = c.s3 { s.validate("source.iceberg_rest")?; }
            Ok(())
        }
        SourceConfig::Files(c) => {
            if c.path.is_none() == c.s3.is_none() {
                return Err(ConnectorError::InvalidInput("files source requires exactly one of 'path' or 's3'".into()));
            }
            reject_stream("files")?;
            if let Some(ref s) = c.s3 { s.validate("source.files")?; }
            Ok(())
        }
        SourceConfig::Starrocks(c) | SourceConfig::Doris(c) => {
            if c.fe_mysql_addr.trim().is_empty() || c.database.trim().is_empty() {
                return Err(ConnectorError::InvalidInput("starrocks/doris source requires fe_mysql_addr and database".into()));
            }
            validate_opt_tls_tcp(c.tls.as_ref(), "source.olap", true)?;
            reject_stream("starrocks/doris")
        }
        SourceConfig::Clickhouse(c) => {
            if c.endpoints.is_empty() || c.database.trim().is_empty() {
                return Err(ConnectorError::InvalidInput("clickhouse source requires non-empty endpoints and database".into()));
            }
            for ep in &c.endpoints { validate_opt_tls_http_url(c.tls.as_ref(), "source.clickhouse", ep)?; }
            reject_stream("clickhouse")
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_m2_sink(sink: &SinkConfig) -> Result<(), ConnectorError> {
    match sink {
        SinkConfig::Iceberg { s3: Some(s), .. } => s.validate("sink.iceberg"),
        SinkConfig::IcebergRest(c) => {
            if c.uri.trim().is_empty() { return Err(ConnectorError::InvalidInput("iceberg_rest sink requires non-empty uri".into())); }
            validate_opt_tls_http_url(c.tls.as_ref(), "sink.iceberg_rest", &c.uri)?;
            if let Some(ref s) = c.s3 { s.validate("sink.iceberg_rest")?; }
            Ok(())
        }
        SinkConfig::Files(c) => {
            if c.path.is_none() == c.s3.is_none() {
                return Err(ConnectorError::InvalidInput("files sink requires exactly one of 'path' or 's3'".into()));
            }
            if c.max_rows_per_file == 0 || c.max_bytes_per_file == 0 {
                return Err(ConnectorError::InvalidInput("files sink rolling limits must be > 0".into()));
            }
            if let Some(ref s) = c.s3 { s.validate("sink.files")?; }
            Ok(())
        }
        SinkConfig::Clickhouse(c) => {
            if c.endpoints.is_empty() || c.database.trim().is_empty() || c.connect_timeout_ms == 0 || c.io_timeout_ms == 0 {
                return Err(ConnectorError::InvalidInput("clickhouse sink requires non-empty endpoints, database, and >0 timeouts".into()));
            }
            for ep in &c.endpoints { validate_opt_tls_http_url(c.tls.as_ref(), "sink.clickhouse", ep)?; }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn push_opt<'a>(opt: &'a Option<RedactedString>, out: &mut Vec<&'a str>) {
    if let Some(ref s) = opt { if !s.as_str().is_empty() { out.push(s.as_str()); } }
}

pub(crate) fn push_m2_secrets<'a>(src: &'a SourceConfig, sink: &'a SinkConfig, out: &mut Vec<&'a str>) {
    match src {
        SourceConfig::Iceberg { s3: Some(s), .. } => s.push_secrets(out),
        SourceConfig::IcebergRest(c) => { push_opt(&c.token, out); push_opt(&c.password, out); if let Some(ref s) = c.s3 { s.push_secrets(out); } }
        SourceConfig::Files(c) => { if let Some(ref s) = c.s3 { s.push_secrets(out); } }
        SourceConfig::Starrocks(c) | SourceConfig::Doris(c) => push_opt(&c.password, out),
        SourceConfig::Clickhouse(c) => push_opt(&c.password, out),
        _ => {}
    }
    match sink {
        SinkConfig::Iceberg { s3: Some(s), .. } => s.push_secrets(out),
        SinkConfig::IcebergRest(c) => { push_opt(&c.token, out); push_opt(&c.password, out); if let Some(ref s) = c.s3 { s.push_secrets(out); } }
        SinkConfig::Files(c) => { if let Some(ref s) = c.s3 { s.push_secrets(out); } }
        SinkConfig::Clickhouse(c) => push_opt(&c.password, out),
        _ => {}
    }
}

pub(crate) fn sink_capabilities_m2(cfg: &SinkConfig, _has_pk: bool) -> Option<SinkCapabilities> {
    let base = |commit_guarantee, ordered, keyed| SinkCapabilities {
        commit_guarantee, accepts_ordered_op_stream: ordered, supports_upsert: keyed,
        supports_delete_by_key: keyed, supports_exact_keyless_delete: false,
        supports_partial_column_update: false, supports_partition_overwrite: false,
        supports_online_ddl: true, case_sensitive_identifiers: true,
    };
    match cfg {
        SinkConfig::IcebergRest(_) => Some(base(CommitGuarantee::AtomicCas, false, false)),
        SinkConfig::Files(_) => Some(base(CommitGuarantee::AtomicCas, false, false)),
        SinkConfig::Clickhouse(c) => {
            let ord = !matches!(c.engine, ClickHouseEngineSpec::MergeTree);
            Some(base(CommitGuarantee::IdempotentReplay, ord, ord))
        }
        _ => None,
    }
}

pub(crate) fn target_table_m2(cfg: &SinkConfig, src: &TableId) -> Option<TableId> {
    match cfg {
        SinkConfig::IcebergRest(c) => Some(TableId::new(c.target_namespace.clone().unwrap_or_else(|| src.namespace.clone()), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        SinkConfig::Files(c) => Some(TableId::new(c.target_namespace.clone().unwrap_or_else(|| src.namespace.clone()), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        SinkConfig::Clickhouse(c) => Some(TableId::new(c.database.clone(), c.table_name.clone().unwrap_or_else(|| src.name.clone()))),
        _ => None,
    }
}
