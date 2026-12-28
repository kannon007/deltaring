//! Declarative Single-Job Specification (`JobSpec`), AST `${ENV:VAR}` Secret Expansion,
//! Wildcard Table Filtering, and Reload Compatibility Validation.

use std::path::PathBuf;

use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

pub use crate::job::config_ext::{ObservabilityConfig, ReconcileConfig};
pub use crate::job::config_m2::{
    CheckpointMirrorConfig, JoinRouteConfig, PrivacyJobConfig, ResourceGuardConfig,
    StateRetentionConfig, WasmV2ColumnConfig, WatermarkConfig,
};
use crate::job::config_m2::push_mirror_secrets;
pub use crate::job::config_m3::{CalloutDegradePolicySpec, CalloutOutputTypeSpec, CalloutTransformConfig};
use crate::job::config_m3::push_callout_secrets;
pub use crate::job::endpoints::{DropPolicySpec, MysqlSinkCommitMode, PgSinkCommitMode, RedactedString, SinkConfig, SourceConfig};
use crate::job::endpoints_m2::{push_m2_secrets, validate_m2_sink, validate_m2_source, CompactJobConfig};
use crate::job::endpoints_m3::{push_m3_secrets, validate_m3_sink, validate_m3_source};
use crate::job::endpoints_m4::{push_m4_secrets, validate_m4_sink, validate_m4_source};
use crate::job::endpoints_m5::{push_m5_secrets, validate_m5_sink, validate_m5_source};
use crate::job::kafka_spec::{validate_kafka_sink, validate_kafka_source};
pub use crate::job::tls_config::{TlsConfigSpec, TlsModeSpec};
use crate::job::tls_config::{validate_opt_tls_http_url, validate_opt_tls_tcp};
use crate::model::{ConnectorError, ReadMode, TableId, WriteMode};

const INTERNAL_LEDGER_TABLE: &str = "_deltaring_sink_commits";

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobReadMode {
    FullSnapshot,
    IncrementalBatch,
    SnapshotThenCdc,
    CdcOnly,
}

impl JobReadMode {
    pub fn into_read_mode(self) -> ReadMode {
        match self {
            Self::FullSnapshot => ReadMode::FullSnapshot,
            Self::IncrementalBatch => ReadMode::IncrementalBatch,
            Self::SnapshotThenCdc => ReadMode::SnapshotThenCdc,
            Self::CdcOnly => ReadMode::CdcOnly,
        }
    }
    pub fn is_streaming(self) -> bool { matches!(self, Self::SnapshotThenCdc | Self::CdcOnly) }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullSnapshot => "full_snapshot", Self::IncrementalBatch => "incremental_batch",
            Self::SnapshotThenCdc => "snapshot_then_cdc", Self::CdcOnly => "cdc_only",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobWriteMode(pub String);

impl JobWriteMode {
    pub fn parse_write_mode(&self) -> Result<WriteMode, ConnectorError> {
        let s = if self.0.is_empty() { "upsert" } else { self.0.as_str() };
        if let Some(part) = s.strip_prefix("overwrite_partition:") {
            if part.is_empty() {
                return Err(ConnectorError::InvalidInput("overwrite_partition requires partition value".into()));
            }
            return Ok(WriteMode::OverwritePartition(part.to_string()));
        }
        match s {
            "append" => Ok(WriteMode::Append),
            "upsert" => Ok(WriteMode::Upsert),
            "overwrite_table" => Ok(WriteMode::OverwriteTable),
            other => Err(ConnectorError::InvalidInput(format!(
                "invalid write_mode '{other}' (expected append|upsert|overwrite_table|overwrite_partition:<v>)"
            ))),
        }
    }
}

fn d_include_all() -> Vec<String> { vec!["*".into()] }
fn d_input_col() -> String { "price".into() }
fn d_output_col() -> String { "wasm_out".into() }
fn d_wasm_mem_mb() -> u32 { 64 }
fn d_ckpt_ms() -> u64 { 1_000 }
fn d_poll_ms() -> u64 { 50 }
fn d_split_rows() -> usize { 10_000 }
fn d_max_ev() -> usize { 256 }
fn d_max_txn() -> usize { 64 * 1024 * 1024 }
fn d_max_err() -> u32 { 3 }
fn d_fjall_cache() -> usize { 32 * 1024 * 1024 }
fn d_max_dlq_bytes() -> u64 { 256 * 1024 * 1024 }
fn d_snap_parallel() -> usize { 1 }
fn d_split_lat_ms() -> u64 { 2_000 }
fn d_min_split_rows() -> usize { 256 }
fn d_max_retries() -> u32 { 5 }
fn d_retry_init_ms() -> u64 { 500 }
fn d_retry_max_ms() -> u64 { 30_000 }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TablesFilter {
    #[serde(default)] pub namespaces: Option<Vec<String>>,
    #[serde(default = "d_include_all")] pub include: Vec<String>,
    #[serde(default)] pub exclude: Vec<String>,
}

impl Default for TablesFilter {
    fn default() -> Self { Self { namespaces: None, include: d_include_all(), exclude: Vec::new() } }
}

impl TablesFilter {
    pub fn matches(&self, table: &TableId) -> bool {
        if table.name.eq_ignore_ascii_case(INTERNAL_LEDGER_TABLE) { return false; }
        if let Some(ref ns_list) = self.namespaces {
            if !ns_list.iter().any(|ns| ns == &table.namespace) {
                return false;
            }
        }
        let qn = table.qualified_name();
        let ns_name = format!("{}.{}", table.namespace, table.name);
        let inc = self.include.is_empty()
            || self.include.iter().any(|p| {
                glob_match(p, &qn) || glob_match(p, &ns_name) || glob_match(p, &table.name)
            });
        if !inc { return false; }
        !self.exclude.iter().any(|p| {
            glob_match(p, &qn) || glob_match(p, &ns_name) || glob_match(p, &table.name)
        })
    }
}

fn glob_match(pat: &str, text: &str) -> bool {
    let (p, t) = (pat.as_bytes(), text.as_bytes());
    let (mut pi, mut ti, mut star, mut m) = (0usize, 0usize, None, 0usize);
    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] { pi += 1; ti += 1; }
        else if pi < p.len() && p[pi] == b'*' { star = Some(pi); pi += 1; m = ti; }
        else if let Some(sp) = star { pi = sp + 1; m += 1; ti = m; }
        else { return false; }
    }
    while pi < p.len() && p[pi] == b'*' { pi += 1; }
    pi == p.len()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WasmTransformConfig {
    pub path: PathBuf,
    #[serde(default = "d_input_col")] pub input_column: String,
    #[serde(default = "d_output_col")] pub output_column: String,
    #[serde(default)] pub input_columns: Vec<String>,
    #[serde(default)] pub output_columns: Vec<WasmV2ColumnConfig>,
    #[serde(default = "d_wasm_mem_mb")] pub max_memory_mb: u32,
    #[serde(default)] pub fuel_per_row: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformSpec {
    #[serde(default)] pub table: Option<String>,
    #[serde(default)] pub sql: Option<String>,
    #[serde(default)] pub wasm: Option<WasmTransformConfig>,
    #[serde(default)] pub topology_pb: Option<PathBuf>,
    #[serde(default)] pub watermark: Option<WatermarkConfig>,
    #[serde(default)] pub join_route: Option<JoinRouteConfig>,
    #[serde(default)] pub privacy: Option<PrivacyJobConfig>,
    #[serde(default)] pub callout: Option<CalloutTransformConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateConfig {
    pub checkpoint_dir: PathBuf,
    #[serde(default)] pub dlq_dir: Option<PathBuf>,
    #[serde(default = "d_max_dlq_bytes")] pub max_dlq_bytes: u64,
    #[serde(default = "d_ckpt_ms")] pub checkpoint_interval_ms: u64,
    #[serde(default = "d_poll_ms")] pub poll_interval_ms: u64,
    #[serde(default)] pub retention: StateRetentionConfig,
    #[serde(default)] pub checkpoint_mirror: Option<CheckpointMirrorConfig>,
}

impl StateConfig {
    pub fn resolved_dlq_dir(&self) -> PathBuf {
        self.dlq_dir.clone().unwrap_or_else(|| self.checkpoint_dir.join("dlq"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsConfig {
    #[serde(default = "d_split_rows")] pub split_target_rows: usize,
    #[serde(default = "d_min_split_rows")] pub min_split_target_rows: usize,
    #[serde(default = "d_split_lat_ms")] pub split_target_latency_ms: u64,
    #[serde(default = "d_snap_parallel")] pub snapshot_parallelism: usize,
    #[serde(default)] pub table_parallelism: usize,
    #[serde(default)] pub max_rows_per_sec: Option<u64>,
    #[serde(default)] pub max_bytes_per_sec: Option<u64>,
    #[serde(default = "d_max_ev")] pub max_events_per_round: usize,
    #[serde(default = "d_max_txn")] pub max_txn_mem_bytes: usize,
    #[serde(default)] pub max_backfill_spill_bytes: Option<usize>,
    #[serde(default = "d_max_err")] pub max_consecutive_table_errors: u32,
    #[serde(default = "d_max_retries")] pub max_retry_attempts: u32,
    #[serde(default = "d_retry_init_ms")] pub retry_initial_backoff_ms: u64,
    #[serde(default = "d_retry_max_ms")] pub retry_max_backoff_ms: u64,
    #[serde(default = "d_fjall_cache")] pub fjall_cache_bytes: usize,
    #[serde(default)] pub cpu_pin_core: Option<usize>,
    #[serde(default)] pub resource_guard: ResourceGuardConfig,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            split_target_rows: d_split_rows(), min_split_target_rows: d_min_split_rows(),
            split_target_latency_ms: d_split_lat_ms(), snapshot_parallelism: d_snap_parallel(),
            table_parallelism: 0,
            max_rows_per_sec: None, max_bytes_per_sec: None, max_events_per_round: d_max_ev(),
            max_txn_mem_bytes: d_max_txn(), max_backfill_spill_bytes: None,
            max_consecutive_table_errors: d_max_err(), max_retry_attempts: d_max_retries(),
            retry_initial_backoff_ms: d_retry_init_ms(), retry_max_backoff_ms: d_retry_max_ms(),
            fjall_cache_bytes: d_fjall_cache(), cpu_pin_core: None,
            resource_guard: ResourceGuardConfig::default(),
        }
    }
}

impl LimitsConfig {
    pub fn resolved_max_backfill_spill_bytes(&self) -> usize {
        self.max_backfill_spill_bytes
            .unwrap_or_else(|| self.max_txn_mem_bytes.saturating_mul(4))
    }

    pub fn resolved_table_parallelism(&self) -> usize {
        crate::runner::resolve_table_parallelism(self.table_parallelism)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    pub version: u32,
    pub name: String,
    #[serde(default)] pub pipeline_id: Option<u32>,
    pub read_mode: JobReadMode,
    #[serde(default)] pub write_mode: JobWriteMode,
    pub source: SourceConfig,
    #[serde(default)] pub tables: TablesFilter,
    #[serde(default)] pub transform: Option<TransformSpec>,
    pub sink: SinkConfig,
    pub state: StateConfig,
    #[serde(default)] pub limits: LimitsConfig,
    #[serde(default)] pub observability: ObservabilityConfig,
    #[serde(default)] pub reconcile: ReconcileConfig,
    #[serde(default)] pub compact: Option<CompactJobConfig>,
}

impl JobSpec {
    pub fn resolved_pipeline_id(&self) -> u32 {
        self.pipeline_id.filter(|&id| id > 0).unwrap_or_else(|| {
            ((deterministic_hash64(self.name.as_bytes()) as u32) & 0x7FFF_FFFF).max(1)
        })
    }

    pub fn secret_values(&self) -> Vec<&str> {
        let mut out = Vec::new();
        match &self.source {
            SourceConfig::Postgres { password: Some(p), .. }
            | SourceConfig::Mysql { password: Some(p), .. }
            | SourceConfig::Kafka { sasl_password: Some(p), .. } if !p.as_str().is_empty() => out.push(p.as_str()),
            _ => {}
        }
        match &self.sink {
            SinkConfig::Postgres { password: Some(p), .. }
            | SinkConfig::Mysql { password: Some(p), .. }
            | SinkConfig::Starrocks { password: Some(p), .. }
            | SinkConfig::Doris { password: Some(p), .. }
            | SinkConfig::Kafka { sasl_password: Some(p), .. } if !p.as_str().is_empty() => out.push(p.as_str()),
            _ => {}
        }
        if let Some(ref h) = self.observability.webhook_auth_header {
            if !h.as_str().is_empty() { out.push(h.as_str()); }
        }
        if let Some(k) = self.transform.as_ref().and_then(|t| t.privacy.as_ref()).and_then(|p| p.key.as_ref()) {
            if !k.as_str().is_empty() { out.push(k.as_str()); }
        }
        push_m2_secrets(&self.source, &self.sink, &mut out);
        push_m3_secrets(&self.source, &self.sink, &mut out);
        push_m4_secrets(&self.source, &self.sink, &mut out);
        push_m5_secrets(&self.source, &self.sink, &mut out);
        push_callout_secrets(self.transform.as_ref(), &mut out);
        push_mirror_secrets(self.state.checkpoint_mirror.as_ref(), &mut out);
        out
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.version != 1 { return Err(ConnectorError::InvalidInput(format!("unsupported job version {} (expected 1)", self.version))); }
        if self.name.trim().is_empty() { return Err(ConnectorError::InvalidInput("job 'name' must be non-empty".into())); }
        if let Some(0) = self.pipeline_id { return Err(ConnectorError::InvalidInput("job 'pipeline_id' must be >= 1".into())); }
        let parsed_wm = self.write_mode.parse_write_mode()?;
        if self.read_mode.is_streaming()
            && matches!(parsed_wm, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_))
        {
            return Err(ConnectorError::PreflightRejected(format!(
                "write_mode '{}' is not supported for streaming read_mode '{}'; use upsert or append",
                self.write_mode.0, self.read_mode.as_str()
            )));
        }
        if self.limits.split_target_rows == 0 || self.limits.max_events_per_round == 0 || self.limits.max_txn_mem_bytes == 0 || self.limits.max_backfill_spill_bytes == Some(0) { return Err(ConnectorError::InvalidInput("limits values must be > 0".into())); }
        if self.limits.snapshot_parallelism == 0 || self.limits.snapshot_parallelism > 64 || self.limits.table_parallelism > 64 { return Err(ConnectorError::InvalidInput("limits parallelism must be <= 64 (snapshot_parallelism >= 1)".into())); }
        if self.limits.min_split_target_rows == 0 || self.limits.split_target_latency_ms == 0 { return Err(ConnectorError::InvalidInput("limits split latency and min rows must be > 0".into())); }
        if self.limits.max_rows_per_sec == Some(0) || self.limits.max_bytes_per_sec == Some(0) {
            return Err(ConnectorError::InvalidInput("rate limits must be >= 1 when set".into()));
        }
        if self.limits.retry_initial_backoff_ms == 0 || self.limits.retry_max_backoff_ms < self.limits.retry_initial_backoff_ms {
            return Err(ConnectorError::InvalidInput("invalid retry backoff bounds".into()));
        }
        if self.state.poll_interval_ms == 0 || self.state.checkpoint_interval_ms == 0 || self.state.max_dlq_bytes < 4096 {
            return Err(ConnectorError::InvalidInput("state intervals must be > 0 and max_dlq_bytes >= 4096".into()));
        }
        self.observability.validate()?; self.reconcile.validate()?;
        self.state.retention.validate()?; self.limits.resource_guard.validate()?;
        if let Some(ref m) = self.state.checkpoint_mirror { m.validate()?; }
        if let Some(ref c) = self.compact { c.validate()?; }
        match &self.source {
            SourceConfig::Postgres { slot_name, publication, connect_timeout_ms, io_timeout_ms, tls, .. } => {
                if *connect_timeout_ms == 0 || *io_timeout_ms == 0 { return Err(ConnectorError::InvalidInput("postgres source timeouts must be > 0".into())); }
                if self.read_mode.is_streaming() && (slot_name.as_deref().unwrap_or("").is_empty() || publication.as_deref().unwrap_or("").is_empty()) {
                    return Err(ConnectorError::InvalidInput("postgres streaming requires non-empty slot_name and publication".into()));
                }
                validate_opt_tls_tcp(tls.as_ref(), "source.postgres", true)?;
            }
            SourceConfig::Mysql { connect_timeout_ms, io_timeout_ms, tls, .. } => {
                if *connect_timeout_ms == 0 || *io_timeout_ms == 0 { return Err(ConnectorError::InvalidInput("mysql source timeouts must be > 0".into())); }
                validate_opt_tls_tcp(tls.as_ref(), "source.mysql", true)?;
            }
            SourceConfig::Iceberg { table, .. } => {
                if table.trim().is_empty() { return Err(ConnectorError::InvalidInput("iceberg source 'table' must be non-empty".into())); }
                if self.read_mode.is_streaming() { return Err(ConnectorError::PreflightRejected("iceberg source only supports full_snapshot and incremental_batch".into())); }
            }
            SourceConfig::Kafka { brokers, topics, sasl_mechanism, sasl_username, format, fetch_max_bytes, fetch_max_wait_ms, connect_timeout_ms, io_timeout_ms, tls, .. } => {
                validate_kafka_source(brokers, topics, *sasl_mechanism, sasl_username.as_deref(), format, *fetch_max_bytes, *fetch_max_wait_ms, *connect_timeout_ms, *io_timeout_ms)?;
                validate_opt_tls_tcp(tls.as_ref(), "source.kafka", false)?;
            }
            _ => {}
        }
        validate_m2_source(&self.source, self.read_mode.is_streaming())?;
        validate_m3_source(&self.source, &self.sink, self.read_mode.is_streaming(), &parsed_wm, self.transform.is_some())?;
        validate_m4_source(&self.source, self.read_mode.is_streaming())?; validate_m5_source(&self.source, self.read_mode)?;
        match &self.sink {
            SinkConfig::Postgres { tls, .. } => validate_opt_tls_tcp(tls.as_ref(), "sink.postgres", true)?,
            SinkConfig::Mysql { tls, .. } => validate_opt_tls_tcp(tls.as_ref(), "sink.mysql", true)?,
            SinkConfig::Starrocks { fe_http_addr, failover_fe_http_addrs, tls, .. }
            | SinkConfig::Doris { fe_http_addr, failover_fe_http_addrs, tls, .. } => {
                validate_opt_tls_http_url(tls.as_ref(), "sink.olap", fe_http_addr)?;
                for addr in failover_fe_http_addrs.iter().filter(|a| !a.trim().is_empty()) {
                    validate_opt_tls_http_url(tls.as_ref(), "sink.olap.failover_fe_http_addrs", addr)?;
                }
            }
            SinkConfig::Kafka { brokers, topic, commit_mode, transactional_id, transaction_timeout_ms, sasl_mechanism, sasl_username, format, connect_timeout_ms, io_timeout_ms, tls, .. } => {
                validate_kafka_sink(brokers, topic, *commit_mode, transactional_id.as_deref(), *transaction_timeout_ms, *sasl_mechanism, sasl_username.as_deref(), format, *connect_timeout_ms, *io_timeout_ms)?;
                validate_opt_tls_tcp(tls.as_ref(), "sink.kafka", false)?;
            }
            _ => {}
        }
        validate_m2_sink(&self.sink)?; validate_m3_sink(&self.sink)?;
        validate_m4_sink(&self.sink)?; validate_m5_sink(&self.sink)?;
        if let Some(ref tr) = self.transform {
            crate::job::config_m2::validate_transform_m2(tr)?;
            if tr.join_route.is_some() && self.read_mode != JobReadMode::CdcOnly {
                return Err(ConnectorError::PreflightRejected(format!(
                    "transform.join_route is only supported with read_mode: cdc_only (got {})",
                    self.read_mode.as_str()
                )));
            }
        }
        Ok(())
    }

    pub fn validate_reload_compat(&self, updated: &Self) -> Result<(), ConnectorError> {
        let tr_ok = self.transform == updated.transform
            || matches!((&self.transform, &updated.transform), (Some(a), Some(b)) if crate::job::config_m2::transform_only_wasm_changed(a, b));
        let join_tables_changed = self.tables != updated.tables
            && (self.transform.as_ref().is_some_and(|t| t.join_route.is_some())
                || updated.transform.as_ref().is_some_and(|t| t.join_route.is_some()));
        if self.resolved_pipeline_id() != updated.resolved_pipeline_id()
            || self.read_mode != updated.read_mode || self.write_mode != updated.write_mode
            || self.source != updated.source || self.sink != updated.sink
            || self.state.checkpoint_dir != updated.state.checkpoint_dir || !tr_ok || join_tables_changed
        {
            return Err(ConnectorError::InvalidInput(
                "SIGHUP reload rejected: immutable fields (pipeline_id/read_mode/write_mode/source/sink/checkpoint_dir/non-wasm transform/join_route tables) cannot change live".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_filter_matches_catalog_qualified_and_schema_qualified() {
        let tid = TableId::with_catalog("postgres", "public", "orders");
        let f_schema = TablesFilter { namespaces: None, include: vec!["public.orders".into()], exclude: vec![] };
        assert!(f_schema.matches(&tid));
        let f_cat = TablesFilter { namespaces: None, include: vec!["postgres.public.*".into()], exclude: vec![] };
        assert!(f_cat.matches(&tid));
        let f_excl = TablesFilter { namespaces: None, include: vec!["public.*".into()], exclude: vec!["public.orders".into()] };
        assert!(!f_excl.matches(&tid));
        let f_ns_miss = TablesFilter { namespaces: Some(vec!["dst".into()]), include: vec!["*".into()], exclude: vec![] };
        assert!(!f_ns_miss.matches(&tid));
    }

    #[test]
    fn olap_failover_fe_http_addrs_enforces_tls_policy() {
        let y = concat!(
            "version: 1\nname: olap_failover_tls\nread_mode: full_snapshot\nwrite_mode: append\n",
            "source:\n  kind: bigquery\n  project_id: p\n  dataset: d\n  table: t\n  auth_mode: gce_metadata\n",
            "sink:\n  kind: starrocks\n  fe_http_addr: \"https://fe1.internal:8030\"\n",
            "  failover_fe_http_addrs: [\"http://fe2.internal:8030\"]\n",
            "  database: analytics\n  user: root\n  tls:\n    mode: verify_full\n",
            "state:\n  checkpoint_dir: /tmp/ckpt_olap_tls\n"
        );
        assert!(crate::job::parse_job_yaml_expanded(y).is_err(), "plaintext failover FE must fail under verify_full");
    }
}
