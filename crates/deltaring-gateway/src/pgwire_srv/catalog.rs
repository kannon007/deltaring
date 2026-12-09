//! Shared poison-safe `ControlPlaneCatalog` backing both PG Wire v3 and Arrow Flight SQL.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use arrow_array::{
    BooleanArray, Int32Array, Int64Array, RecordBatch, StringViewArray, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::SchemaRef;
use deltaring_core::{CoreError, EpochIronLedger};
use deltaring_ring::{BackpressureAction, BackpressureMetrics};
use serde::{Deserialize, Serialize};

use super::codec::PG_SERVER_VERSION;
use super::sql_ast::{
    current_schema_schema, parse_statement, select_one_schema, show_all_schema, show_param_schema,
    version_schema, ParsedStmt,
};

pub use super::sql_ast::{backpressure_schema, iron_ledgers_schema, pipelines_schema};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PipelineStatus { Running, Draining, Stopped, Tainted }

impl PipelineStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING", Self::Draining => "DRAINING",
            Self::Stopped => "STOPPED", Self::Tainted => "TAINTED",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineDescriptor {
    pub pipeline_id: u32, pub name: String, pub sql_or_spec: String, pub status: PipelineStatus,
    pub active_vnodes: u32, pub watermark_ts: i64, pub committed_epoch: u64, pub wasm_generation: u64, pub tainted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerCatalogRow { pub pipeline_id: u32, pub pipeline_name: String, pub ledger: EpochIronLedger }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackpressureCatalogRow { pub node_id: u16, pub pipeline_id: u32, pub metrics: BackpressureMetrics }

#[derive(Clone, Debug)]
pub struct CatalogQueryResult { pub command_tag: String, pub batch: Option<RecordBatch> }

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CatalogLimits { pub max_pipelines: usize, pub max_ledger_history: usize }

impl Default for CatalogLimits {
    fn default() -> Self { Self { max_pipelines: 1_024, max_ledger_history: 4_096 } }
}

#[derive(Debug)]
pub enum CatalogError {
    AlreadyExists(String), NotFound(String), InvalidStatement(String),
    UnsupportedQuery(String), LimitExceeded(String), Core(CoreError),
}

impl CatalogError {
    pub const fn sqlstate(&self) -> &'static str {
        match self {
            Self::AlreadyExists(_) => "42P07", Self::NotFound(_) => "42P01",
            Self::InvalidStatement(_) => "42601", Self::UnsupportedQuery(_) => "0A000",
            Self::LimitExceeded(_) => "54000", Self::Core(_) => "XX000",
        }
    }
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyExists(n) => write!(f, "pipeline already exists: {n}"),
            Self::NotFound(n) => write!(f, "pipeline not found: {n}"),
            Self::InvalidStatement(s) => write!(f, "invalid control statement: {s}"),
            Self::UnsupportedQuery(q) => write!(f, "unsupported control-plane query: {q}"),
            Self::LimitExceeded(m) => write!(f, "catalog limit exceeded: {m}"),
            Self::Core(e) => write!(f, "catalog core error: {e}"),
        }
    }
}

impl std::error::Error for CatalogError {}
impl From<CoreError> for CatalogError { fn from(e: CoreError) -> Self { Self::Core(e) } }
impl From<arrow_schema::ArrowError> for CatalogError { fn from(e: arrow_schema::ArrowError) -> Self { Self::Core(CoreError::from(e)) } }

#[derive(Debug)]
struct CatalogState {
    limits: CatalogLimits, next_pipeline_id: u32,
    pipelines: BTreeMap<String, PipelineDescriptor>,
    ledgers: VecDeque<LedgerCatalogRow>,
    backpressure: BTreeMap<(u16, u32), BackpressureCatalogRow>,
}

impl Default for CatalogState {
    fn default() -> Self {
        Self {
            limits: CatalogLimits::default(), next_pipeline_id: 1,
            pipelines: BTreeMap::new(), ledgers: VecDeque::new(), backpressure: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ControlPlaneCatalog { inner: Arc<RwLock<CatalogState>> }

impl ControlPlaneCatalog {
    pub fn new() -> Self { Self::default() }

    pub fn with_limits(limits: CatalogLimits) -> Self {
        Self { inner: Arc::new(RwLock::new(CatalogState { limits, ..CatalogState::default() })) }
    }

    fn read(&self) -> RwLockReadGuard<'_, CatalogState> { self.inner.read().unwrap_or_else(|e| e.into_inner()) }
    fn write(&self) -> RwLockWriteGuard<'_, CatalogState> { self.inner.write().unwrap_or_else(|e| e.into_inner()) }

    pub fn create_pipeline(&self, name: impl Into<String>, sql_or_spec: impl Into<String>) -> Result<PipelineDescriptor, CatalogError> {
        let (name, sql_or_spec) = (name.into().trim().to_owned(), sql_or_spec.into().trim().to_owned());
        if name.is_empty() || sql_or_spec.is_empty() {
            return Err(CatalogError::InvalidStatement("pipeline name and spec must be non-empty".into()));
        }
        let mut st = self.write();
        if st.pipelines.contains_key(&name) { return Err(CatalogError::AlreadyExists(name)); }
        if st.pipelines.len() >= st.limits.max_pipelines {
            return Err(CatalogError::LimitExceeded(format!("max_pipelines ({}) reached", st.limits.max_pipelines)));
        }
        let id = st.next_pipeline_id;
        st.next_pipeline_id = st.next_pipeline_id.saturating_add(1);
        let desc = PipelineDescriptor {
            pipeline_id: id, name: name.clone(), sql_or_spec, status: PipelineStatus::Running,
            active_vnodes: 0, watermark_ts: 0, committed_epoch: 0, wasm_generation: 1, tainted: false,
        };
        st.pipelines.insert(name, desc.clone());
        Ok(desc)
    }

    pub fn drop_pipeline(&self, name: &str, if_exists: bool) -> Result<Option<PipelineDescriptor>, CatalogError> {
        let key = name.trim();
        match self.write().pipelines.remove(key) {
            Some(desc) => Ok(Some(desc)),
            None if if_exists => Ok(None),
            None => Err(CatalogError::NotFound(key.to_owned())),
        }
    }

    pub fn hotswap_pipeline(&self, name: &str) -> Result<PipelineDescriptor, CatalogError> {
        let key = name.trim();
        let mut st = self.write();
        let desc = st.pipelines.get_mut(key).ok_or_else(|| CatalogError::NotFound(key.to_owned()))?;
        desc.wasm_generation = desc.wasm_generation.saturating_add(1);
        Ok(desc.clone())
    }

    pub fn update_pipeline_progress(
        &self, name: &str, active_vnodes: u32, watermark_ts: i64, committed_epoch: u64, tainted: bool,
    ) -> Result<PipelineDescriptor, CatalogError> {
        let mut st = self.write();
        let desc = st.pipelines.get_mut(name.trim()).ok_or_else(|| CatalogError::NotFound(name.to_owned()))?;
        desc.active_vnodes = active_vnodes;
        desc.watermark_ts = watermark_ts;
        desc.committed_epoch = committed_epoch;
        desc.tainted = tainted;
        if tainted { desc.status = PipelineStatus::Tainted; }
        Ok(desc.clone())
    }

    pub fn record_iron_ledger(&self, pipeline_id: u32, pipeline_name: impl Into<String>, ledger: EpochIronLedger) {
        let mut st = self.write();
        if st.limits.max_ledger_history == 0 { return; }
        while st.ledgers.len() >= st.limits.max_ledger_history { st.ledgers.pop_front(); }
        st.ledgers.push_back(LedgerCatalogRow { pipeline_id, pipeline_name: pipeline_name.into(), ledger });
    }

    pub fn record_backpressure(&self, node_id: u16, pipeline_id: u32, metrics: BackpressureMetrics) {
        self.write().backpressure.insert((node_id, pipeline_id), BackpressureCatalogRow { node_id, pipeline_id, metrics });
    }

    pub fn list_pipelines(&self) -> Vec<PipelineDescriptor> {
        let mut out: Vec<PipelineDescriptor> = self.read().pipelines.values().cloned().collect();
        out.sort_by_key(|p| p.pipeline_id);
        out
    }

    /// Strictly read-only schema probe for Extended Query `Describe` and Flight SQL `get_flight_info`.
    pub fn schema_for_query(&self, raw_sql: &str) -> Result<Option<SchemaRef>, CatalogError> {
        match parse_statement(raw_sql)? {
            ParsedStmt::Empty | ParsedStmt::NoOp(_) | ParsedStmt::CreatePipeline { .. }
            | ParsedStmt::DropPipeline { .. } | ParsedStmt::HotswapPipeline { .. } => Ok(None),
            ParsedStmt::QueryPipelines => Ok(Some(pipelines_schema())),
            ParsedStmt::QueryIronLedgers => Ok(Some(iron_ledgers_schema())),
            ParsedStmt::QueryBackpressure => Ok(Some(backpressure_schema())),
            ParsedStmt::SelectOne => Ok(Some(select_one_schema())),
            ParsedStmt::SelectVersion => Ok(Some(version_schema())),
            ParsedStmt::SelectCurrentSchema => Ok(Some(current_schema_schema())),
            ParsedStmt::ShowParam { col_name, .. } => Ok(Some(show_param_schema(col_name))),
            ParsedStmt::ShowAll => Ok(Some(show_all_schema())),
        }
    }

    pub fn execute_sql(&self, raw_sql: &str) -> Result<CatalogQueryResult, CatalogError> {
        match parse_statement(raw_sql)? {
            ParsedStmt::Empty => Ok(CatalogQueryResult { command_tag: String::new(), batch: None }),
            ParsedStmt::NoOp(tag) => Ok(CatalogQueryResult { command_tag: tag.into(), batch: None }),
            ParsedStmt::CreatePipeline { name, body } => { self.create_pipeline(name, body)?; Ok(CatalogQueryResult { command_tag: "CREATE PIPELINE".into(), batch: None }) }
            ParsedStmt::DropPipeline { name, if_exists } => { self.drop_pipeline(&name, if_exists)?; Ok(CatalogQueryResult { command_tag: "DROP PIPELINE".into(), batch: None }) }
            ParsedStmt::HotswapPipeline { name } => { self.hotswap_pipeline(&name)?; Ok(CatalogQueryResult { command_tag: "HOTSWAP PIPELINE".into(), batch: None }) }
            ParsedStmt::QueryPipelines => { let b = self.build_pipelines_batch()?; Ok(CatalogQueryResult { command_tag: format!("SELECT {}", b.num_rows()), batch: Some(b) }) }
            ParsedStmt::QueryIronLedgers => { let b = self.build_iron_ledgers_batch()?; Ok(CatalogQueryResult { command_tag: format!("SELECT {}", b.num_rows()), batch: Some(b) }) }
            ParsedStmt::QueryBackpressure => { let b = self.build_backpressure_batch()?; Ok(CatalogQueryResult { command_tag: format!("SELECT {}", b.num_rows()), batch: Some(b) }) }
            ParsedStmt::SelectOne => Ok(CatalogQueryResult { command_tag: "SELECT 1".into(), batch: Some(RecordBatch::try_new(select_one_schema(), vec![Arc::new(Int32Array::from(vec![1]))])?) }),
            ParsedStmt::SelectVersion => {
                let v = format!("PostgreSQL {PG_SERVER_VERSION} on DeltaRing");
                Ok(CatalogQueryResult { command_tag: "SELECT 1".into(), batch: Some(RecordBatch::try_new(version_schema(), vec![Arc::new(StringViewArray::from(vec![v.as_str()]))])?) })
            }
            ParsedStmt::SelectCurrentSchema => Ok(CatalogQueryResult { command_tag: "SELECT 1".into(), batch: Some(RecordBatch::try_new(current_schema_schema(), vec![Arc::new(StringViewArray::from(vec!["public"]))])?) }),
            ParsedStmt::ShowParam { col_name, value } => Ok(CatalogQueryResult { command_tag: "SHOW".into(), batch: Some(RecordBatch::try_new(show_param_schema(col_name), vec![Arc::new(StringViewArray::from(vec![value]))])?) }),
            ParsedStmt::ShowAll => Ok(CatalogQueryResult {
                command_tag: "SHOW".into(),
                batch: Some(RecordBatch::try_new(show_all_schema(), vec![
                    Arc::new(StringViewArray::from(vec!["server_version", "transaction_isolation", "client_encoding"])),
                    Arc::new(StringViewArray::from(vec![PG_SERVER_VERSION, "read committed", "UTF8"])),
                    Arc::new(StringViewArray::from(vec!["DeltaRing PG Wire version", "Default isolation level", "Client character set"])),
                ])?),
            }),
        }
    }

    fn build_pipelines_batch(&self) -> Result<RecordBatch, CatalogError> {
        let rows = self.list_pipelines();
        Ok(RecordBatch::try_new(pipelines_schema(), vec![
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.pipeline_id))),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.name.as_str()))),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.sql_or_spec.as_str()))),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.status.as_str()))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.active_vnodes))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.watermark_ts))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.committed_epoch))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.wasm_generation))),
            Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.tainted)))),
        ])?)
    }

    fn build_iron_ledgers_batch(&self) -> Result<RecordBatch, CatalogError> {
        let rows: Vec<LedgerCatalogRow> = self.read().ledgers.iter().cloned().collect();
        let csums: Vec<String> = rows.iter().map(|r| r.ledger.numeric_checksum.to_string()).collect();
        Ok(RecordBatch::try_new(iron_ledgers_schema(), vec![
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.pipeline_id))),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.pipeline_name.as_str()))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.epoch_id))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.source_rows))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.synthesized_rows))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.sink_committed_rows))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.filtered_rows))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.ledger.aux_dlq_rows))),
            Arc::new(StringViewArray::from_iter_values(csums.iter().map(String::as_str))),
            Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.ledger.is_balanced())))),
        ])?)
    }

    fn build_backpressure_batch(&self) -> Result<RecordBatch, CatalogError> {
        let rows: Vec<BackpressureCatalogRow> = self.read().backpressure.values().cloned().collect();
        let actions: Vec<&str> = rows.iter().map(|r| bp_action_str(r.metrics.last_action)).collect();
        Ok(RecordBatch::try_new(backpressure_schema(), vec![
            Arc::new(UInt16Array::from_iter_values(rows.iter().map(|r| r.node_id))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.pipeline_id))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.metrics.poll_count))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.metrics.eviction_calls))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.metrics.evicted_bytes))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.metrics.freeze_transitions))),
            Arc::new(StringViewArray::from_iter_values(actions)),
        ])?)
    }
}

fn bp_action_str(action: BackpressureAction) -> &'static str {
    match action {
        BackpressureAction::Normal => "NORMAL",
        BackpressureAction::EvictColdCache => "EVICT_COLD_CACHE",
        BackpressureAction::FreezeSourceCredits => "FREEZE_SOURCE_CREDITS",
    }
}
