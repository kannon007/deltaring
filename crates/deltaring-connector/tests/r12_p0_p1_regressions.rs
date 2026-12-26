//! Round 12 P0/P1 Regression Tests (`#414` P0-1..P0-3, P0-5..P0-6, P1-2..P1-4) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    run_table_snapshot_sync_with_options, SnapshotRunOptions, SyncRunnerConfig,
};
use deltaring_connector::{
    commit_changelog_epoch_with_hooks, fingerprint_file_path, parse_job_yaml_expanded,
    preflight_validate_pipeline, recover_quarantined_table, request_online_table_recovery,
    run_job_dry_run, run_job_reconcile, BatchTransformStage, CdcEvent, ChangelogBatch,
    CommitGuarantee, ConnectorError, CursorFence, DryRunOptions, FsSyncCheckpointStore,
    JobConnectorHost, JobControlSignals, JobRunner, JobSpec, ManagedBatchSource, ManagedTableSink,
    MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter,
    OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReadMode, ReconcileMode,
    ReconcileOptions, RingTransformStage, SinkCapabilities, SinkConfig, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger, SyncPhase,
    TableId, TableSchemaPlan, TableSpec, TableSyncProgress, TransactionalTableSink,
    TransformedEpoch, VoqConfig, WriteMode,
};
use deltaring_core::{frame_flags, DeltaBatch, DlqEntry, DlqErrorCode, FrameEnvelope};
use deltaring_ring::{DeterministicRingRuntime, StagedRingEpoch};
use deltaring_state::{MemStateStore, ScopedTempDir};

type RowCell = Option<String>;
type TableRowsMap = Arc<Mutex<BTreeMap<i64, Vec<RowCell>>>>;
type AppendedLog = Arc<Mutex<Vec<Vec<RowCell>>>>;
type WriteModeLog = Arc<Mutex<Vec<WriteMode>>>;
type SplitRows = Vec<(i64, RowCell)>;
type TableSplitsMap = BTreeMap<TableId, Vec<(String, SplitRows)>>;

fn schema_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]))
}

fn schema_id_amt() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Int64, false),
    ]))
}

fn mk_id_name_db(pid: u32, ep: u64, rows: &[(i64, Option<&str>)]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_name(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn mk_id_amt_db(pid: u32, ep: u64, rows: &[(i64, i64)]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_amt(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn make_job_spec_yaml(
    dir: &ScopedTempDir,
    name: &str,
    pid: u32,
    read_mode: &str,
    write_mode: &str,
    include_expr: &str,
    extra: &str,
) -> String {
    format!(
        "version: 1\nname: {name}\npipeline_id: {pid}\nread_mode: {read_mode}\nwrite_mode: {write_mode}\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [{include_expr}]\n\
         limits:\n  table_parallelism: 1\n  retry_initial_backoff_ms: 1\n  retry_max_backoff_ms: 5\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 2\n{extra}",
        dir.path().to_string_lossy().replace('\\', "/")
    )
}

fn exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

fn non_exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

enum StagedOp {
    Upsert { pk: i64, vals: Vec<RowCell> },
    Delete(i64),
    Append(Vec<RowCell>),
    Overwrite,
}

struct MockSink {
    tid: TableId,
    caps: SinkCapabilities,
    reject_overwrite: bool,
    spec: Arc<Mutex<Option<TableSpec>>>,
    rows: TableRowsMap,
    appended: AppendedLog,
    write_modes: Arc<Mutex<Vec<WriteMode>>>,
    staged: Vec<StagedOp>,
}

impl MockSink {
    fn new(
        tid: TableId,
        rows: TableRowsMap,
        appended: AppendedLog,
        write_modes: Arc<Mutex<Vec<WriteMode>>>,
    ) -> Self {
        Self {
            tid,
            caps: SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_partition_overwrite: true,
                supports_online_ddl: true,
                supports_partial_column_update: false,
                supports_exact_keyless_delete: false,
                accepts_ordered_op_stream: false,
                case_sensitive_identifiers: false,
            },
            reject_overwrite: false,
            spec: Arc::new(Mutex::new(None)),
            rows,
            appended,
            write_modes,
            staged: Vec::new(),
        }
    }

    fn decode_row(batch: &RecordBatch, r: usize) -> Vec<RowCell> {
        (0..batch.num_columns())
            .map(|c| {
                let col = batch.column(c);
                if col.is_null(r) {
                    None
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    Some(a.value(r).to_string())
                } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                    Some(a.value(r).to_string())
                } else {
                    Some("?".into())
                }
            })
            .collect()
    }
}

impl SinkSchemaAdmin for MockSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.spec.lock().unwrap().clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            *self.spec.lock().unwrap() =
                Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for MockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if self.reject_overwrite && matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected("append-only sink rejects Overwrite".into()));
        }
        self.write_modes.lock().unwrap().push(mode.clone());
        self.staged.clear();
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            self.staged.push(StagedOp::Overwrite);
        }
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged.push(StagedOp::Delete(ids.value(r)));
                }
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    let vals = Self::decode_row(batch, r);
                    self.staged.push(StagedOp::Upsert { pk: ids.value(r), vals: vals.clone() });
                    self.staged.push(StagedOp::Append(vals));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::Append(batch) | SinkWriteOp::OverwritePartition { batch, .. } => {
                for r in 0..batch.num_rows() {
                    let vals = Self::decode_row(batch, r);
                    if let Some(ids) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                        self.staged.push(StagedOp::Upsert { pk: ids.value(r), vals: vals.clone() });
                    }
                    self.staged.push(StagedOp::Append(vals));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::OrderedChangelog(cb) => Ok(cb.batch.num_rows() as u64),
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let mut app = self.appended.lock().unwrap();
        let mut n = 0u64;
        for op in self.staged.drain(..) {
            match op {
                StagedOp::Overwrite => {
                    g.clear();
                    app.clear();
                }
                StagedOp::Delete(pk) => {
                    g.remove(&pk);
                    n += 1;
                }
                StagedOp::Upsert { pk, vals } => {
                    g.insert(pk, vals);
                    n += 1;
                }
                StagedOp::Append(vals) => {
                    app.push(vals);
                    n += 1;
                }
            }
        }
        Ok(SinkReceipt {
            sink_kind: "r12_mock",
            epoch_or_version: 1,
            physical_rows_written: n,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

struct MockBatchSource {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    caps: SourceCapabilities,
    use_amt_schema: bool,
    dlq_first_row: bool,
}

impl SourceMetadata for MockBatchSource {
    fn capabilities(&self) -> SourceCapabilities { self.caps }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput(table.to_string()))
    }
}

impl SplitEnumerator for MockBatchSource {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let Some(list) = self.splits.get(&spec.id) else { return Ok(None); };
        let idx = match cursor {
            None => 0,
            Some(c) => std::str::from_utf8(&c.0).unwrap_or("0").parse::<usize>().unwrap_or(list.len()),
        };
        if idx >= list.len() { return Ok(None); }
        let split_name = list[idx].0.clone();
        Ok(Some((
            SplitDesc { split_id: (idx + 1) as u64, payload: split_name.into_bytes() },
            SplitCursor((idx + 1).to_string().into_bytes()),
        )))
    }
}

impl SplitReader for MockBatchSource {
    fn pin_exported_snapshot(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let split_name = String::from_utf8_lossy(&split.payload).into_owned();
        let rows = self
            .splits
            .get(&spec.id)
            .and_then(|v| v.iter().find(|(s, _)| s == &split_name))
            .map(|(_, r)| r.clone())
            .unwrap_or_default();
        if rows.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        let mut db = if self.use_amt_schema {
            let pairs: Vec<(i64, i64)> = rows
                .iter()
                .map(|(id, v)| (*id, v.as_deref().and_then(|s| s.parse::<i64>().ok()).unwrap_or(10)))
                .collect();
            mk_id_amt_db(1200, split.split_id, &pairs)
        } else {
            let pairs: Vec<(i64, Option<&str>)> = rows.iter().map(|(id, n)| (*id, n.as_deref())).collect();
            mk_id_name_db(1200, split.split_id, &pairs)
        };
        if self.dlq_first_row && db.num_rows() > 0 {
            let mut bits = vec![false; db.num_rows()];
            bits[0] = true;
            let mask = BooleanBuffer::from(bits);
            let mut env = db.envelope;
            env.flags |= frame_flags::HAS_DLQ_MASK;
            db = DeltaBatch::try_new(env, db.payload, Some(mask), None).unwrap();
            db.dlq_entries.push(DlqEntry { row_offset: 0, code: DlqErrorCode::MalformedPayload });
        }
        Ok(Box::new(std::iter::once(Ok(db))))
    }
}

struct ScriptedCdc {
    fences: VecDeque<CursorFence>,
    fence_calls: Arc<AtomicUsize>,
    events: VecDeque<CdcEvent>,
    signals: JobControlSignals,
    idle_polls: usize,
    stop_after_polls: usize,
    on_poll: Option<Box<dyn FnMut(usize) + Send>>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        self.fence_calls.fetch_add(1, Ordering::AcqRel);
        Ok(self
            .fences
            .pop_front()
            .unwrap_or(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(999) }))
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.events.pop_front() {
            return Ok(Some(ev));
        }
        self.idle_polls += 1;
        if let Some(ref mut hook) = self.on_poll {
            hook(self.idle_polls);
        }
        if self.idle_polls >= self.stop_after_polls {
            self.signals.request_shutdown();
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct MockTransform {
    stateful: bool,
    persistent_ckpt: bool,
}

impl BatchTransformStage for MockTransform {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        Ok(source_spec.clone())
    }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn transform_and_stage_epoch(
        &mut self,
        _: &TableId,
        _: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let rows: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
        Ok(TransformedEpoch {
            batches: batches.to_vec(),
            ring_ledger: SyncIronLedger {
                source_rows: rows,
                sink_committed_rows: rows,
                ..Default::default()
            },
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { self.stateful }
    fn has_persistent_checkpoint(&self) -> bool { self.persistent_ckpt }
}

struct R12Host {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    caps: SourceCapabilities,
    use_amt_schema: bool,
    reject_overwrite: bool,
    fences: VecDeque<CursorFence>,
    fence_calls: Arc<AtomicUsize>,
    cdc_events: VecDeque<CdcEvent>,
    seen_resume_cursors: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    sink_rows: Arc<Mutex<BTreeMap<TableId, TableRowsMap>>>,
    sink_appended: Arc<Mutex<BTreeMap<TableId, AppendedLog>>>,
    sink_modes: Arc<Mutex<BTreeMap<TableId, WriteModeLog>>>,
    signals: JobControlSignals,
    stop_after_polls: usize,
    on_poll: Option<Box<dyn FnMut(usize) + Send>>,
    stateless_tx: bool,
}

impl R12Host {
    fn new(
        specs: BTreeMap<TableId, TableSpec>,
        splits: TableSplitsMap,
        caps: SourceCapabilities,
        signals: JobControlSignals,
    ) -> Self {
        Self {
            specs,
            splits,
            caps,
            use_amt_schema: false,
            reject_overwrite: false,
            fences: VecDeque::new(),
            fence_calls: Arc::new(AtomicUsize::new(0)),
            cdc_events: VecDeque::new(),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            sink_modes: Arc::new(Mutex::new(BTreeMap::new())),
            signals,
            stop_after_polls: 3,
            on_poll: None,
            stateless_tx: false,
        }
    }

    fn rows_for(&self, tid: &TableId) -> TableRowsMap {
        self.sink_rows
            .lock()
            .unwrap()
            .entry(tid.clone())
            .or_insert_with(|| Arc::new(Mutex::new(BTreeMap::new())))
            .clone()
    }

    fn appended_for(&self, tid: &TableId) -> AppendedLog {
        self.sink_appended
            .lock()
            .unwrap()
            .entry(tid.clone())
            .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
            .clone()
    }

    fn modes_for(&self, tid: &TableId) -> WriteModeLog {
        self.sink_modes
            .lock()
            .unwrap()
            .entry(tid.clone())
            .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
            .clone()
    }
}

impl JobConnectorHost for R12Host {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MockBatchSource {
            specs: self.specs.clone(),
            splits: self.splits.clone(),
            caps: self.caps,
            use_amt_schema: self.use_amt_schema,
            dlq_first_row: false,
        }))
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        self.seen_resume_cursors.lock().unwrap().push(resume_cursor.cloned());
        Ok(Box::new(ScriptedCdc {
            fences: std::mem::take(&mut self.fences),
            fence_calls: Arc::clone(&self.fence_calls),
            events: std::mem::take(&mut self.cdc_events),
            signals: self.signals.clone(),
            idle_polls: 0,
            stop_after_polls: self.stop_after_polls,
            on_poll: self.on_poll.take(),
        }))
    }
    fn open_table_sink(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let mut s = MockSink::new(
            target.clone(),
            self.rows_for(target),
            self.appended_for(target),
            self.modes_for(target),
        );
        s.reject_overwrite = self.reject_overwrite;
        Ok(Box::new(s))
    }
    fn open_sink_as_batch_source(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let rows_map = self.rows_for(target);
        let rows: SplitRows = rows_map
            .lock()
            .unwrap()
            .iter()
            .map(|(&id, vals)| (id, vals.get(1).cloned().flatten()))
            .collect();
        let spec = self.specs.get(target).cloned().unwrap_or_else(|| {
            TableSpec::new(target.clone(), schema_id_name(), vec!["id".into()])
        });
        Ok(Box::new(MockBatchSource {
            specs: BTreeMap::from([(target.clone(), spec)]),
            splits: BTreeMap::from([(target.clone(), vec![("sink_s0".into(), rows)])]),
            caps: self.caps,
            use_amt_schema: self.use_amt_schema,
            dlq_first_row: false,
        }))
    }
    fn build_table_transform(
        &mut self,
        _: &JobSpec,
        _: &TableSpec,
        _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        if self.stateless_tx {
            Ok(Some(Box::new(MockTransform { stateful: false, persistent_ckpt: false })))
        } else {
            Ok(None)
        }
    }
}

// =========================================================================
// P0-1: compute_stream_resume_floor preserves healthy sibling floor when
// CdcOnly has a backfilling table with committed_cursor == None
// =========================================================================

#[test]
fn r12_p0_1_cdc_only_backfill_table_preserves_sibling_resume_floor() {
    let dir = ScopedTempDir::new("r12_p0_1_cdc_only_floor");
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");
    let specs = BTreeMap::from([
        (t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()])),
        (t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), vec!["id".into()])),
    ]);

    // Case (a): CdcOnly, global_min_cursor=None, t1=LiveStreaming(committed=100),
    // t2=EnumeratingSplits(committed=None, in backfill_tables) -> MUST resume at Some(100)
    // and persist global_min_cursor=Some(100) (NEVER leap to fence_cur=500!).
    let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1201, ..Default::default() };
    ckpt.state.global_min_cursor = None;
    ckpt.state.table_progress.insert(
        t1.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(100)),
        },
    );
    ckpt.state.table_progress.insert(
        t2.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    store.save(&ckpt).unwrap();

    let yaml = make_job_spec_yaml(&dir, "r12_p0_1a", 1201, "cdc_only", "upsert", "\"*\"", "");
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let sigs = JobControlSignals::new(None);
    let mut host = R12Host::new(
        specs.clone(),
        BTreeMap::from([(t2.clone(), vec![("s0".into(), vec![(1, Some("t2_v1".into()))])])]),
        exported_caps(),
        sigs.clone(),
    );
    host.fences.push_back(CursorFence::ExportedSnapshot {
        snapshot_id: "snap_500".into(),
        cursor: OpaqueCursor::from_u64(500),
    });
    host.cdc_events.push_back(CdcEvent::Data {
        xid: None,
        table: t1.clone(),
        cursor: OpaqueCursor::from_u64(250),
        batch: ChangelogBatch::from_deltaring(mk_id_name_db(1201, 1, &[(7, Some("t1_at_250"))])),
    });
    let seen_resumes = Arc::clone(&host.seen_resume_cursors);
    let t1_rows = host.rows_for(&t1);

    JobRunner::run(&spec, None, &mut host, &sigs).unwrap();

    assert_eq!(
        seen_resumes.lock().unwrap()[0],
        Some(OpaqueCursor::from_u64(100)),
        "open_cdc_stream MUST resume from healthy sibling floor 100 (NOT None!)"
    );
    let saved = store.load().unwrap().unwrap();
    assert_eq!(
        saved.state.global_min_cursor,
        Some(OpaqueCursor::from_u64(250)),
        "global_min_cursor MUST never leap to fence_cur=500 while t1 is at 100->250"
    );
    assert!(
        t1_rows.lock().unwrap().contains_key(&7),
        "t1 CDC event at cursor 250 in (100, 500] MUST be delivered"
    );

    // Case (b): CdcOnly, global_min_cursor=None, t1=LiveStreaming(committed=None, non-backfilling),
    // t2=EnumeratingSplits(committed=None, backfilling) -> MUST NOT persist fence_cur=500 over unseeded t1!
    let dir_b = ScopedTempDir::new("r12_p0_1_unseeded_non_bf");
    let mut store_b = FsSyncCheckpointStore::new(dir_b.path()).unwrap();
    let mut ckpt_b = PersistedSyncCheckpoint { pipeline_id: 1202, ..Default::default() };
    ckpt_b.state.table_progress.insert(
        t1.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    ckpt_b.state.table_progress.insert(
        t2.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    store_b.save(&ckpt_b).unwrap();

    let yaml_b = make_job_spec_yaml(&dir_b, "r12_p0_1b", 1202, "cdc_only", "upsert", "\"*\"", "");
    let spec_b = parse_job_yaml_expanded(&yaml_b).unwrap();
    let sigs_b = JobControlSignals::new(None);
    let mut host_b = R12Host::new(
        specs,
        BTreeMap::from([(t2.clone(), vec![("s0".into(), vec![(1, Some("t2_v1".into()))])])]),
        exported_caps(),
        sigs_b.clone(),
    );
    host_b.fences.push_back(CursorFence::ExportedSnapshot {
        snapshot_id: "snap_500".into(),
        cursor: OpaqueCursor::from_u64(500),
    });
    let seen_b = Arc::clone(&host_b.seen_resume_cursors);

    JobRunner::run(&spec_b, None, &mut host_b, &sigs_b).unwrap();

    assert_eq!(seen_b.lock().unwrap()[0], None);
    let saved_b = store_b.load().unwrap().unwrap();
    assert_eq!(
        saved_b.state.global_min_cursor, None,
        "MUST NOT persist fence_cur=500 when non-backfilling sibling t1 is unseeded"
    );
}

// =========================================================================
// P0-2: Live CDC TRUNCATE rejected on stateful/checkpointed transforms and
// 2-table join_route (quarantining all join legs without wiping sink)
// =========================================================================

#[test]
fn r12_p0_2_live_truncate_rejected_on_stateful_transform_and_routed_join() {
    for par in [1usize, 2usize] {
        // (a) Single-table stateful & checkpoint-backed transform MUST reject TRUNCATE without wiping sink
        for (stateful, ckpt_backed) in [(true, false), (false, true)] {
            let t1 = TableId::new("public", "stateful_tbl");
            let spec = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);
            let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
                1,
                vec![Some("1".into()), Some("survive".into())],
            )])));
            let modes = Arc::new(Mutex::new(Vec::new()));
            let sink = Box::new(MockSink::new(
                t1.clone(),
                Arc::clone(&rows),
                Arc::new(Mutex::new(Vec::new())),
                Arc::clone(&modes),
            ));
            let mut drv = MultiTableVoqDriver::new(
                1202,
                exported_caps(),
                VoqConfig::default(),
                Arc::new(MemStateStore::new()),
                MemorySyncCheckpointStore::default(),
            )
            .unwrap()
            .with_table_parallelism(par);
            drv.register_table_sink_with_transform(
                spec,
                sink,
                WriteMode::Upsert,
                Some(Box::new(MockTransform { stateful, persistent_ckpt: ckpt_backed })),
            )
            .unwrap();

            let mut cdc = ScriptedCdc {
                fences: VecDeque::new(),
                fence_calls: Arc::new(AtomicUsize::new(0)),
                events: VecDeque::from([CdcEvent::Truncate {
                    xid: None,
                    tables: vec![t1.clone()],
                    cursor: OpaqueCursor::from_u64(50),
                }]),
                signals: JobControlSignals::new(None),
                idle_polls: 0,
                stop_after_polls: 10,
                on_poll: None,
            };
            let rep = drv.step_cdc_round(&mut cdc, 8).unwrap();
            assert!(
                rep.newly_quarantined.contains(&t1),
                "par={par} stateful={stateful} ckpt={ckpt_backed}: TRUNCATE MUST quarantine"
            );
            assert!(modes.lock().unwrap().is_empty(), "sink MUST NEVER receive OverwriteTable");
            assert!(rows.lock().unwrap().contains_key(&1), "existing sink rows MUST survive");
        }

        // (b) Stateless single-table transform STILL allows TRUNCATE and wipes sink cleanly
        {
            let t1 = TableId::new("public", "stateless_tbl");
            let spec = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);
            let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
                1,
                vec![Some("1".into()), Some("wipe_me".into())],
            )])));
            let modes = Arc::new(Mutex::new(Vec::new()));
            let sink = Box::new(MockSink::new(
                t1.clone(),
                Arc::clone(&rows),
                Arc::new(Mutex::new(Vec::new())),
                Arc::clone(&modes),
            ));
            let mut drv = MultiTableVoqDriver::new(
                1203,
                exported_caps(),
                VoqConfig::default(),
                Arc::new(MemStateStore::new()),
                MemorySyncCheckpointStore::default(),
            )
            .unwrap()
            .with_table_parallelism(par);
            drv.register_table_sink_with_transform(
                spec,
                sink,
                WriteMode::Upsert,
                Some(Box::new(MockTransform { stateful: false, persistent_ckpt: false })),
            )
            .unwrap();
            let mut cdc = ScriptedCdc {
                fences: VecDeque::new(),
                fence_calls: Arc::new(AtomicUsize::new(0)),
                events: VecDeque::from([CdcEvent::Truncate {
                    xid: None,
                    tables: vec![t1.clone()],
                    cursor: OpaqueCursor::from_u64(50),
                }]),
                signals: JobControlSignals::new(None),
                idle_polls: 0,
                stop_after_polls: 10,
                on_poll: None,
            };
            let rep = drv.step_cdc_round(&mut cdc, 8).unwrap();
            assert!(rep.newly_quarantined.is_empty());
            assert_eq!(*modes.lock().unwrap(), vec![WriteMode::OverwriteTable]);
            assert!(rows.lock().unwrap().is_empty());
        }

        // (c) 2-table join_route: TRUNCATE on ONE leg rejects & quarantines BOTH legs without wiping sink!
        {
            let left = TableId::new("public", "a_orders");
            let right = TableId::new("public", "b_customers");
            let target = TableId::new("public", "joined_out");
            let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
                1,
                vec![Some("1".into()), Some("joined_row".into())],
            )])));
            let modes = Arc::new(Mutex::new(Vec::new()));
            let sink = Box::new(MockSink::new(
                target.clone(),
                Arc::clone(&rows),
                Arc::new(Mutex::new(Vec::new())),
                Arc::clone(&modes),
            ));
            let mut drv = MultiTableVoqDriver::new(
                1204,
                exported_caps(),
                VoqConfig::default(),
                Arc::new(MemStateStore::new()),
                MemorySyncCheckpointStore::default(),
            )
            .unwrap()
            .with_table_parallelism(par);
            drv.register_routed_join_tables(
                TableSpec::new(left.clone(), schema_id_name(), vec!["id".into()]),
                TableSpec::new(right.clone(), schema_id_name(), vec!["id".into()]),
                sink,
                WriteMode::Upsert,
                Box::new(MockTransform { stateful: true, persistent_ckpt: false }),
            )
            .unwrap();

            let mut cdc = ScriptedCdc {
                fences: VecDeque::new(),
                fence_calls: Arc::new(AtomicUsize::new(0)),
                events: VecDeque::from([
                    CdcEvent::Truncate {
                        xid: None,
                        tables: vec![left.clone()],
                        cursor: OpaqueCursor::from_u64(10),
                    },
                    CdcEvent::Data {
                        xid: None,
                        table: right.clone(),
                        cursor: OpaqueCursor::from_u64(11),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(1204, 1, &[(2, Some("phantom"))])),
                    },
                ]),
                signals: JobControlSignals::new(None),
                idle_polls: 0,
                stop_after_polls: 10,
                on_poll: None,
            };
            let rep1 = drv.step_cdc_round(&mut cdc, 8).unwrap();
            assert!(rep1.newly_quarantined.contains(&left), "par={par}: truncated leg MUST be quarantined");
            assert!(rep1.newly_quarantined.contains(&right), "par={par}: sibling join leg MUST be quarantined");
            assert!(modes.lock().unwrap().is_empty(), "join sink MUST NEVER be wiped on TRUNCATE");
            assert!(rows.lock().unwrap().contains_key(&1));

            // Follow-up round with sibling leg event MUST NOT flush phantom join rows!
            let rep2 = drv.step_cdc_round(&mut cdc, 8).unwrap();
            assert_eq!(rep2.table_epochs_committed, 0);
            assert!(modes.lock().unwrap().is_empty());
            assert!(matches!(
                drv.checkpoint().state.table_progress[&left.canonical_key()].phase,
                SyncPhase::Quarantined { .. }
            ));
            assert!(matches!(
                drv.checkpoint().state.table_progress[&right.canonical_key()].phase,
                SyncPhase::Quarantined { .. }
            ));
        }
    }
}

// =========================================================================
// P0-3: Offline (keyed & keyless) and online (--online ExportedSnapshot)
// recover-table upgrade Append -> OverwriteTable on split 0 & empty tables
// =========================================================================

#[test]
fn r12_p0_3_offline_and_online_recover_upgrade_append_to_overwrite_table() {
    // (a) Offline recover-table on KEYED Append table with 2 splits -> split 0 OverwriteTable, split 1 Upsert (NO 2x dup!)
    {
        let dir = ScopedTempDir::new("r12_p0_3_offline_keyed_append");
        let tid = TableId::new("public", "orders");
        let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1203, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(5));
        ckpt.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(5)),
            },
        );
        store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r12_p0_3a", 1203, "snapshot_then_cdc", "append", "\"public.orders\"", "");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut host = R12Host::new(
            BTreeMap::from([(tid.clone(), TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]))]),
            BTreeMap::from([(
                tid.clone(),
                vec![
                    ("s0".into(), vec![(1, Some("a".into()))]),
                    ("s1".into(), vec![(2, Some("b".into()))]),
                ],
            )]),
            exported_caps(),
            JobControlSignals::new(None),
        );
        host.fences.push_back(CursorFence::ExportedSnapshot {
            snapshot_id: "snap_10".into(),
            cursor: OpaqueCursor::from_u64(10),
        });
        // Pre-seed already-committed sink rows before recovery:
        let app_log = host.appended_for(&tid);
        app_log.lock().unwrap().push(vec![Some("1".into()), Some("old_a".into())]);
        app_log.lock().unwrap().push(vec![Some("2".into()), Some("old_b".into())]);
        let modes = host.modes_for(&tid);

        recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None)).unwrap();

        assert_eq!(
            *modes.lock().unwrap(),
            vec![WriteMode::OverwriteTable, WriteMode::Upsert],
            "keyed Append offline recovery MUST use OverwriteTable on split 0 and Upsert on split 1"
        );
        assert_eq!(
            *app_log.lock().unwrap(),
            vec![
                vec![Some("1".into()), Some("a".into())],
                vec![Some("2".into()), Some("b".into())],
            ],
            "pre-existing rows MUST be replaced, never duplicated 2x"
        );

        // Append-only sink that rejects OverwriteTable MUST fail closed with zero duplicates!
        let mut ck2 = store.load().unwrap().unwrap();
        ck2.state.table_progress.get_mut(&tid.canonical_key()).unwrap().phase =
            SyncPhase::Quarantined { reason: "again".into() };
        store.save(&ck2).unwrap();
        host.reject_overwrite = true;
        host.fences.push_back(CursorFence::ExportedSnapshot {
            snapshot_id: "snap_20".into(),
            cursor: OpaqueCursor::from_u64(20),
        });
        let err = recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None))
            .expect_err("append-only sink rejecting OverwriteTable MUST fail closed");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
        assert_eq!(app_log.lock().unwrap().len(), 2, "failed recovery MUST NOT duplicate rows");
    }

    // (b) Online `--online recover-table` with ExportedSnapshot on BOTH keyed & keyless Append (multi-split + 0-split empty!)
    for (label, pks, splits, expect_modes, expect_len) in [
        (
            "keyed_2split",
            vec!["id".to_string()],
            vec![
                ("s0".to_string(), vec![(1, Some("k1".into()))]),
                ("s1".to_string(), vec![(2, Some("k2".into()))]),
            ],
            vec![WriteMode::OverwriteTable, WriteMode::Upsert],
            2usize,
        ),
        (
            "keyless_2split",
            Vec::new(),
            vec![
                ("s0".to_string(), vec![(1, Some("u1".into()))]),
                ("s1".to_string(), vec![(2, Some("u2".into()))]),
            ],
            vec![WriteMode::OverwriteTable, WriteMode::Append],
            2usize,
        ),
        (
            "empty_0split",
            vec!["id".to_string()],
            Vec::new(),
            vec![WriteMode::OverwriteTable],
            0usize,
        ),
    ] {
        let dir = ScopedTempDir::new(&format!("r12_p0_3_online_{label}"));
        let tid = TableId::new("public", "items");
        let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1204, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "online_test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r12_p0_3b", 1204, "cdc_only", "append", "\"public.items\"", "");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let sigs = JobControlSignals::new(Some(dir.path().to_path_buf()));
        let mut host = R12Host::new(
            BTreeMap::from([(tid.clone(), TableSpec::new(tid.clone(), schema_id_name(), pks))]),
            BTreeMap::from([(tid.clone(), splits)]),
            exported_caps(),
            sigs.clone(),
        );
        host.stop_after_polls = 25;
        host.fences.push_back(CursorFence::ExportedSnapshot {
            snapshot_id: "snap_online".into(),
            cursor: OpaqueCursor::from_u64(20),
        });
        let app_log = host.appended_for(&tid);
        app_log.lock().unwrap().push(vec![Some("99".into()), Some("stale_before_rec".into())]);
        let modes = host.modes_for(&tid);
        let trig_dir = dir.path().to_path_buf();
        let trig_fired = Arc::new(AtomicBool::new(false));
        let tf_clone = Arc::clone(&trig_fired);
        host.on_poll = Some(Box::new(move |poll| {
            if poll == 1 && !tf_clone.swap(true, Ordering::AcqRel) {
                request_online_table_recovery(&trig_dir, "public.items").unwrap();
            }
        }));

        JobRunner::run(&spec, None, &mut host, &sigs).unwrap();

        assert_eq!(*modes.lock().unwrap(), expect_modes, "case {label}: unexpected write modes");
        assert_eq!(app_log.lock().unwrap().len(), expect_len, "case {label}: stale rows must be wiped without 2x dup");
    }
}

// =========================================================================
// P0-5: OverwritePartition preflight capability check, multi-split downgrade,
// empty 0-row overwrite, and Err(InvalidInput) on non-append lowered ops
// =========================================================================

#[test]
fn r12_p0_5_overwrite_partition_preflight_multisplit_empty_and_non_append_guard() {
    let tid = TableId::new("public", "part_tbl");
    let spec_keyed = TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]);
    let spec_keyless = TableSpec::new(tid.clone(), schema_id_name(), Vec::new());

    // (a) preflight_validate_pipeline MUST reject OverwritePartition when !supports_partition_overwrite
    let caps_no_part = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtomicCas,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        supports_partial_column_update: false,
        supports_exact_keyless_delete: false,
        accepts_ordered_op_stream: false,
        case_sensitive_identifiers: false,
    };
    let err_cap = preflight_validate_pipeline(
        exported_caps(),
        caps_no_part,
        &spec_keyed,
        &WriteMode::OverwritePartition("dt=2026-01-01".into()),
        false,
        false,
    )
    .expect_err("preflight_validate_pipeline MUST reject OverwritePartition without supports_partition_overwrite");
    assert!(matches!(err_cap, ConnectorError::PreflightRejected(_)), "got {err_cap}");

    let mut caps_part = caps_no_part;
    caps_part.supports_partition_overwrite = true;
    preflight_validate_pipeline(
        exported_caps(),
        caps_part,
        &spec_keyed,
        &WriteMode::OverwritePartition("dt=2026-01-01".into()),
        false,
        false,
    )
    .expect("supports_partition_overwrite=true MUST pass preflight");

    // (b) Multi-split FullSnapshot under OverwritePartition MUST wipe only on split 0 and downgrade split 1..N
    for (label, tspec, expected_s1_mode) in [
        ("keyed", spec_keyed.clone(), WriteMode::Upsert),
        ("keyless", spec_keyless.clone(), WriteMode::Append),
    ] {
        let mut src = MockBatchSource {
            specs: BTreeMap::from([(tid.clone(), tspec)]),
            splits: BTreeMap::from([(
                tid.clone(),
                vec![
                    ("s0".into(), vec![(1, Some("p0".into()))]),
                    ("s1".into(), vec![(2, Some("p1".into()))]),
                ],
            )]),
            caps: exported_caps(),
            use_amt_schema: false,
            dlq_first_row: false,
        };
        let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
            99,
            vec![Some("99".into()), Some("old".into())],
        )])));
        let app = Arc::new(Mutex::new(vec![vec![Some("99".into()), Some("old".into())]]));
        let modes = Arc::new(Mutex::new(Vec::new()));
        let mut sink = MockSink::new(tid.clone(), Arc::clone(&rows), Arc::clone(&app), Arc::clone(&modes));
        let mut ckpt_store = MemorySyncCheckpointStore::default();
        let cfg = SyncRunnerConfig {
            pipeline_id: 1205,
            table_ord: 1,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::OverwritePartition("p=2026".into()),
            ..Default::default()
        };
        let (rep, _) = run_table_snapshot_sync_with_options(
            &mut src,
            &tid,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions::default(),
        )
        .unwrap();
        assert_eq!(rep.splits_committed, 2);
        assert_eq!(
            *modes.lock().unwrap(),
            vec![WriteMode::OverwritePartition("p=2026".into()), expected_s1_mode],
            "{label}: split 1 MUST downgrade OverwritePartition instead of wiping split 0"
        );
        assert_eq!(app.lock().unwrap().len(), 2, "{label}: both split 0 and split 1 rows MUST survive");
    }

    // (c) 0-row (empty) snapshot under OverwritePartition MUST commit an empty OverwritePartition epoch
    {
        let mut src = MockBatchSource {
            specs: BTreeMap::from([(tid.clone(), spec_keyed.clone())]),
            splits: BTreeMap::from([(tid.clone(), Vec::new())]),
            caps: exported_caps(),
            use_amt_schema: false,
            dlq_first_row: false,
        };
        let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
            1,
            vec![Some("1".into()), Some("wipe_me".into())],
        )])));
        let modes = Arc::new(Mutex::new(Vec::new()));
        let mut sink = MockSink::new(
            tid.clone(),
            Arc::clone(&rows),
            Arc::new(Mutex::new(Vec::new())),
            Arc::clone(&modes),
        );
        let mut ckpt_store = MemorySyncCheckpointStore::default();
        let cfg = SyncRunnerConfig {
            pipeline_id: 1206,
            table_ord: 1,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::OverwritePartition("p=empty".into()),
            ..Default::default()
        };
        let (rep, _) = run_table_snapshot_sync_with_options(
            &mut src,
            &tid,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions::default(),
        )
        .unwrap();
        assert_eq!(rep.epochs_committed, 1);
        assert_eq!(*modes.lock().unwrap(), vec![WriteMode::OverwritePartition("p=empty".into())]);
        assert!(rows.lock().unwrap().is_empty(), "0-row OverwritePartition MUST clear existing partition rows");
    }

    // (d) Non-unit-positive z_weights under OverwritePartition MUST return Err(InvalidInput) instead of silent 0-row Ok!
    for ordered_sink in [false, true] {
        let mut sink = MockSink::new(
            tid.clone(),
            Arc::new(Mutex::new(BTreeMap::new())),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        );
        sink.caps.accepts_ordered_op_stream = ordered_sink;
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1207, ..Default::default() };
        let mut ckpt_store = MemorySyncCheckpointStore::default();
        let cfg = SyncRunnerConfig {
            pipeline_id: 1207,
            table_ord: 1,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::OverwritePartition("p=bad".into()),
            ..Default::default()
        };
        let base = mk_id_name_db(1207, 1, &[(1, Some("neg"))]);
        let mut env = base.envelope;
        env.flags |= frame_flags::HAS_Z_WEIGHTS;
        let neg_db = DeltaBatch::try_new(
            env,
            base.payload,
            None,
            Some(ScalarBuffer::from(vec![-1i32])),
        )
        .unwrap();
        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        };
        let err = commit_changelog_epoch_with_hooks(
            &[ChangelogBatch::from_deltaring(neg_db)],
            &spec_keyed,
            &mut sink,
            &mut ckpt,
            &mut ckpt_store,
            WriteMode::OverwritePartition("p=bad".into()),
            prog,
            &cfg,
            None,
            None,
        )
        .expect_err("non-unit-positive lowered ops under OverwritePartition MUST fail closed");
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_) | ConnectorError::InvalidInput(_)),
            "ordered_sink={ordered_sink}: expected PreflightRejected or InvalidInput, got {err:?}"
        );
    }
}

// =========================================================================
// P0-6 (connector layer): RingTransformStage::with_output_pk_override
// =========================================================================

#[test]
fn r12_p0_6_ring_stage_output_pk_override_controls_emitted_primary_key() {
    let tid = TableId::new("public", "joined");
    let src_spec = TableSpec::new(tid, schema_id_name(), vec!["id".into()]);
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));

    // 1) Empty override forces keyless even when source PK exists in out_schema (1-to-N LEFT JOIN / omitted window_start)
    let os1 = Arc::clone(&out_schema);
    let mut stage_empty = RingTransformStage::new(1206, 1, true, DeterministicRingRuntime::new(None, Vec::new(), None), None)
        .with_schema_probe(Box::new(move |_| Ok(Arc::clone(&os1))))
        .with_output_pk_override(Vec::new());
    assert!(stage_empty.output_table_spec(&src_spec).unwrap().pk_columns.is_empty());

    // 2) Composite override retained when all columns exist in out_schema
    let os2 = Arc::clone(&out_schema);
    let mut stage_comp = RingTransformStage::new(1206, 1, true, DeterministicRingRuntime::new(None, Vec::new(), None), None)
        .with_schema_probe(Box::new(move |_| Ok(Arc::clone(&os2))))
        .with_output_pk_override(vec!["id".into(), "order_id".into()]);
    assert_eq!(stage_comp.output_table_spec(&src_spec).unwrap().pk_columns, vec!["id", "order_id"]);

    // 3) Override drops to keyless if ANY override column is missing from out_schema
    let os3 = Arc::clone(&out_schema);
    let mut stage_missing = RingTransformStage::new(1206, 1, true, DeterministicRingRuntime::new(None, Vec::new(), None), None)
        .with_schema_probe(Box::new(move |_| Ok(Arc::clone(&os3))))
        .with_output_pk_override(vec!["id".into(), "missing_col".into()]);
    assert!(stage_missing.output_table_spec(&src_spec).unwrap().pk_columns.is_empty());
}

// =========================================================================
// P1-2: poll_background_backfill skips second cdc.fence_cursor() after
// ExportedSnapshot backfill, preserving LiveStreaming & C1 fingerprints
// =========================================================================

#[test]
fn r12_p1_2_online_exported_snapshot_backfill_skips_second_fence_and_keeps_fp() {
    let dir = ScopedTempDir::new("r12_p1_2_bg_exported_fence");
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");
    let specs = BTreeMap::from([
        (t1.clone(), TableSpec::new(t1.clone(), schema_id_amt(), vec!["id".into()])),
        (t2.clone(), TableSpec::new(t2.clone(), schema_id_amt(), vec!["id".into()])),
    ]);

    let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1212, ..Default::default() };
    let ord1 = ckpt.allocate_table_ordinal(&t1.canonical_key());
    assert_eq!(ord1, 1);
    ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
    ckpt.state.table_progress.insert(
        t1.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        },
    );
    store.save(&ckpt).unwrap();

    // Use SIGHUP table-filter add so fingerprint is attached to newly added t2 as well as verifying online recover!
    // Here test online recover directly with ExportedSnapshot: fence_cursor MUST be called ONCE,
    // high_fence == low_fence == 50, phase == LiveStreaming (NOT CatchingUpToFence!), and checksums survive!
    let extra = "reconcile:\n  track_fingerprints: true\n  checksum_columns: [\"amt\"]\n";
    let yaml_path = dir.path().join("job.yaml");
    let yaml_v1 = make_job_spec_yaml(&dir, "r12_p1_2", 1212, "snapshot_then_cdc", "upsert", "\"public.t1\"", extra);
    let yaml_v2 = make_job_spec_yaml(&dir, "r12_p1_2", 1212, "snapshot_then_cdc", "upsert", "\"public.t1\", \"public.t2\"", extra);
    std::fs::write(&yaml_path, &yaml_v1).unwrap();
    let spec = parse_job_yaml_expanded(&yaml_v1).unwrap();

    let sigs = JobControlSignals::new(Some(dir.path().to_path_buf()));
    let mut host = R12Host::new(
        specs,
        BTreeMap::from([
            (t1.clone(), vec![("s0".into(), vec![(1, Some("100".into()))])]),
            (t2.clone(), vec![("s0".into(), vec![(2, Some("250".into()))])]),
        ]),
        exported_caps(),
        sigs.clone(),
    );
    host.use_amt_schema = true;
    host.stop_after_polls = 25;
    // Only 1 fence for SIGHUP add of t2 (t1 is already LiveStreaming so initial backfill skips fence_cursor!).
    host.fences.push_back(CursorFence::ExportedSnapshot {
        snapshot_id: "snap_50".into(),
        cursor: OpaqueCursor::from_u64(50),
    });
    host.fences.push_back(CursorFence::ExportedSnapshot {
        snapshot_id: "snap_MUST_NOT_BE_CALLED".into(),
        cursor: OpaqueCursor::from_u64(999),
    });
    let fence_calls = Arc::clone(&host.fence_calls);
    let ypath = yaml_path.clone();
    let sigs_hook = sigs.clone();
    let fired = Arc::new(AtomicBool::new(false));
    host.on_poll = Some(Box::new(move |poll| {
        if poll == 1 && !fired.swap(true, Ordering::AcqRel) {
            std::fs::write(&ypath, &yaml_v2).unwrap();
            sigs_hook.request_reload();
        }
    }));

    JobRunner::run(&spec, Some(&yaml_path), &mut host, &sigs).unwrap();

    assert_eq!(
        fence_calls.load(Ordering::Acquire),
        1,
        "ExportedSnapshot background backfill MUST NOT invoke a second cdc.fence_cursor() on completion"
    );
    let after = store.load().unwrap().unwrap();
    let prog_t2 = &after.state.table_progress[&t2.canonical_key()];
    assert_eq!(prog_t2.phase, SyncPhase::LiveStreaming, "ExportedSnapshot backfill MUST enter LiveStreaming directly");
    assert_eq!(prog_t2.committed_cursor, Some(OpaqueCursor::from_u64(50)));
    assert_eq!(prog_t2.high_fence, Some(OpaqueCursor::from_u64(50)));
    let ord2 = after.state.table_ordinals[&t2.canonical_key()];
    assert!(
        fingerprint_file_path(dir.path(), ord2).exists(),
        "stateless C1 fingerprint MUST survive ExportedSnapshot background backfill"
    );
    assert_eq!(
        after.table_numeric_checksums.get(&t2.canonical_key()).and_then(|m| m.get("amt")).copied(),
        Some(250_000_000i128),
        "numeric checksums MUST survive ExportedSnapshot background backfill"
    );

    // Negative parity check: non-exported (DrainedWatermark) background backfill MUST still call
    // cdc.fence_cursor() twice and enter CatchingUpToFence when hf != lf!
    let dir_ne = ScopedTempDir::new("r12_p1_2_bg_non_exported_fence");
    let mut store_ne = FsSyncCheckpointStore::new(dir_ne.path()).unwrap();
    let mut ckpt_ne = PersistedSyncCheckpoint { pipeline_id: 1219, ..Default::default() };
    ckpt_ne.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
    ckpt_ne.state.table_progress.insert(
        t1.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        },
    );
    store_ne.save(&ckpt_ne).unwrap();
    let ypath_ne = dir_ne.path().join("job.yaml");
    let yv1_ne = make_job_spec_yaml(&dir_ne, "r12_p1_2_ne", 1219, "snapshot_then_cdc", "upsert", "\"public.t1\"", "");
    let yv2_ne = make_job_spec_yaml(&dir_ne, "r12_p1_2_ne", 1219, "snapshot_then_cdc", "upsert", "\"public.t1\", \"public.t2\"", "");
    std::fs::write(&ypath_ne, &yv1_ne).unwrap();
    let spec_ne = parse_job_yaml_expanded(&yv1_ne).unwrap();
    let sigs_ne = JobControlSignals::new(Some(dir_ne.path().to_path_buf()));
    let mut host_ne = R12Host::new(
        BTreeMap::from([
            (t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()])),
            (t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), vec!["id".into()])),
        ]),
        BTreeMap::from([
            (t1.clone(), vec![("s0".into(), vec![(1, Some("a".into()))])]),
            (t2.clone(), vec![("s0".into(), vec![(2, Some("b".into()))])]),
        ]),
        non_exported_caps(),
        sigs_ne.clone(),
    );
    host_ne.stop_after_polls = 25;
    host_ne.fences.push_back(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(50) });
    host_ne.fences.push_back(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(80) });
    let fc_ne = Arc::clone(&host_ne.fence_calls);
    let yne = ypath_ne.clone();
    let sne = sigs_ne.clone();
    let fired_ne = Arc::new(AtomicBool::new(false));
    host_ne.on_poll = Some(Box::new(move |poll| {
        if poll == 1 && !fired_ne.swap(true, Ordering::AcqRel) {
            std::fs::write(&yne, &yv2_ne).unwrap();
            sne.request_reload();
        }
    }));
    JobRunner::run(&spec_ne, Some(&ypath_ne), &mut host_ne, &sigs_ne).unwrap();
    assert_eq!(fc_ne.load(Ordering::Acquire), 2, "DrainedWatermark background backfill MUST call fence_cursor twice");
    let after_ne = store_ne.load().unwrap().unwrap();
    let prog_ne = &after_ne.state.table_progress[&t2.canonical_key()];
    assert_eq!(prog_ne.phase, SyncPhase::CatchingUpToFence);
    assert_eq!(prog_ne.high_fence, Some(OpaqueCursor::from_u64(80)));
}

// =========================================================================
// P1-3: run_job_reconcile & run_job_dry_run call validate_matched_tables
// BEFORE applying opts.table_filter
// =========================================================================

#[test]
fn r12_p1_3_reconcile_and_dry_run_validate_before_table_filter() {
    let dir = ScopedTempDir::new("r12_p1_3_filter_order");
    let orders = TableId::new("public", "orders");
    let users = TableId::new("public", "users");
    let specs = BTreeMap::from([
        (orders.clone(), TableSpec::new(orders.clone(), schema_id_name(), vec!["id".into()])),
        (users.clone(), TableSpec::new(users.clone(), schema_id_name(), vec!["id".into()])),
    ]);
    let splits = BTreeMap::from([
        (orders.clone(), vec![("s0".into(), vec![(1, Some("o1".into()))])]),
        (users.clone(), vec![("s0".into(), vec![(10, Some("u10".into()))])]),
    ]);

    // (a) Valid multi-table job with transform.table=public.orders + --table public.users MUST succeed!
    let extra = "transform:\n  table: public.orders\n  sql: \"SELECT id, name FROM orders\"\n";
    let yaml_ok = make_job_spec_yaml(&dir, "r12_p1_3_ok", 1213, "full_snapshot", "upsert", "\"*\"", extra);
    let spec_ok = parse_job_yaml_expanded(&yaml_ok).unwrap();
    let mut host = R12Host::new(specs.clone(), splits.clone(), exported_caps(), JobControlSignals::new(None));
    host.stateless_tx = true;
    host.rows_for(&users)
        .lock()
        .unwrap()
        .insert(10, vec![Some("10".into()), Some("u10".into())]);

    let dry = run_job_dry_run(
        &spec_ok,
        &mut host,
        &DryRunOptions { limit: 10, table_filter: Some("public.users".into()), inspect_sink: false },
    )
    .expect("dry-run --table public.users MUST succeed when transform.table targets sibling public.orders");
    assert_eq!(dry.tables.len(), 1);
    assert_eq!(dry.tables[0].source_table, "public.users");

    let rec = run_job_reconcile(
        &spec_ok,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            table_filter: Some("public.users".into()),
            ..Default::default()
        },
    )
    .expect("reconcile --table public.users MUST succeed when transform.table targets sibling public.orders");
    assert_eq!(rec.tables.len(), 1);
    assert_eq!(rec.tables[0].source_table, "public.users");
    assert!(rec.all_matched);

    // Non-matching --table filter MUST fail with InvalidInput
    let err_missing = run_job_dry_run(
        &spec_ok,
        &mut host,
        &DryRunOptions { limit: 10, table_filter: Some("public.ghost".into()), inspect_sink: false },
    )
    .unwrap_err();
    assert!(matches!(err_missing, ConnectorError::InvalidInput(_)), "got {err_missing}");

    // (b) Invalid multi-table job (transform.sql WITHOUT transform.table) MUST fail validation EVEN with --table!
    let extra_bad = "transform:\n  sql: \"SELECT id, name FROM orders\"\n";
    let yaml_bad = make_job_spec_yaml(&dir, "r12_p1_3_bad", 1214, "full_snapshot", "upsert", "\"*\"", extra_bad);
    let spec_bad = parse_job_yaml_expanded(&yaml_bad).unwrap();
    let err_dry_bad = run_job_dry_run(
        &spec_bad,
        &mut host,
        &DryRunOptions { limit: 10, table_filter: Some("public.orders".into()), inspect_sink: false },
    )
    .expect_err("dry-run --table MUST NOT bypass multi-table transform.table validation");
    assert!(matches!(err_dry_bad, ConnectorError::InvalidInput(_)), "got {err_dry_bad}");

    let err_rec_bad = run_job_reconcile(
        &spec_bad,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            table_filter: Some("public.orders".into()),
            ..Default::default()
        },
    )
    .expect_err("reconcile --table MUST NOT bypass multi-table transform.table validation");
    assert!(matches!(err_rec_bad, ConnectorError::InvalidInput(_)), "got {err_rec_bad}");
}

// =========================================================================
// P1-4: flush_parallel_batch caps report.dlq_batches at MAX_REPORT_DLQ_BATCHES (16)
// =========================================================================

#[test]
fn r12_p1_4_parallel_snapshot_caps_report_dlq_batches() {
    let tid = TableId::new("public", "dirty_par");
    let tspec = TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]);
    let splits: Vec<(String, SplitRows)> = (1..=24i64)
        .map(|i| (format!("s{i}"), vec![(i * 10, Some("bad".into())), (i * 10 + 1, Some("ok".into()))]))
        .collect();
    let mk_src = || MockBatchSource {
        specs: BTreeMap::from([(tid.clone(), tspec.clone())]),
        splits: BTreeMap::from([(tid.clone(), splits.clone())]),
        caps: exported_caps(),
        use_amt_schema: false,
        dlq_first_row: true,
    };
    let mut main_src = mk_src();
    let workers: Vec<Box<dyn ManagedBatchSource>> = vec![Box::new(mk_src()), Box::new(mk_src())];
    let mut sink = MockSink::new(
        tid.clone(),
        Arc::new(Mutex::new(BTreeMap::new())),
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Mutex::new(Vec::new())),
    );
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 1214,
        table_ord: 1,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };
    let (rep, interrupted) = run_table_snapshot_sync_with_options(
        &mut main_src,
        &tid,
        &mut sink,
        &mut ckpt_store,
        None,
        &cfg,
        SnapshotRunOptions { parallel_workers: workers, ..Default::default() },
    )
    .unwrap();
    assert!(!interrupted);
    assert_eq!(rep.splits_committed, 24);
    assert_eq!(rep.iron_ledger.aux_dlq_rows, 24, "all 24 dirty rows MUST be accounted in Iron Ledger");
    assert_eq!(rep.iron_ledger.sink_committed_rows, 24, "all 24 clean rows MUST be committed");
    rep.iron_ledger.verify_conservation().unwrap();
    assert_eq!(
        rep.dlq_batches.len(),
        16,
        "parallel snapshot report.dlq_batches MUST be capped at MAX_REPORT_DLQ_BATCHES=16"
    );
}
