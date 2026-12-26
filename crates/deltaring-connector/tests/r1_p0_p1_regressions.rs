//! Round 1 P0 & P1 Regression Tests (`#185` #1, #3, #4a/c, #5, #6, #7, #8, #9) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    fingerprint_file_path, table_needs_transform,
};
use deltaring_connector::{
    apply_evolutions_to_schema, diff_job_specs, parse_job_yaml_expanded, recover_quarantined_table,
    request_online_table_recovery, run_job_dry_run, run_job_reconcile, run_parallel_split_pool,
    scan_table_vnode_fingerprints, AdaptiveChunkController, BatchTransformStage, CdcEvent,
    ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, DiffImpact, DryRunOptions,
    FsSyncCheckpointStore, IpcSidecarBridge, JobConnectorHost, JobControlSignals, JobRunner,
    ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint, PreparedToken,
    ReconcileMode, ReconcileOptions, RingTransformStage, SidecarCdcWire, SidecarControlReq,
    SidecarControlResp, SidecarError, SidecarFrame, SidecarTransport, SinkCapabilities, SinkConfig,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncPhase, TableId,
    TableSchemaPlan, TableSpec, TableSyncProgress, TableVoqState, TokenBucketLimiter,
    TransactionalTableSink, TransformedEpoch, VoqConfig, VoqCoordinator, WriteMode,
    TableFingerprintSession,
};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope};
use deltaring_ring::{DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore, VNodeState};

fn ephem_key(tag: &str) -> String {
    ["ephem", "r1", tag, "0123456789abcdef"].join("_")
}

fn schema_id_email() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
    ]))
}

fn schema_id_email_ssn() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
    ]))
}

fn make_batch_2(ids: &[i64], emails: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_email(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(emails.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32), rb, None, None).unwrap()
}

fn make_batch_3(ids: &[i64], emails: &[&str], ssns: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_email_ssn(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(emails.to_vec())),
            Arc::new(StringViewArray::from(ssns.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32), rb, None, None).unwrap()
}

// =========================================================================
// P0 #1: split_pool.rs Disconnected + Worker Panic Drop Guard
// =========================================================================

struct ScriptedSplitSource {
    total_splits: usize,
    stop_to_trigger: Option<(usize, Arc<AtomicBool>)>,
    panic_on_split: Option<u64>,
    sleep_ms: u64,
}

impl SourceMetadata for ScriptedSplitSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![]) }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), schema_id_email(), vec!["id".into()]))
    }
}

impl SplitEnumerator for ScriptedSplitSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let next = cursor.map_or(0usize, |c| usize::from(c.0[0]));
        if let Some((at, ref flag)) = self.stop_to_trigger {
            if next == at {
                flag.store(true, Ordering::Release);
                thread::sleep(Duration::from_millis(25));
            }
        }
        if next >= self.total_splits { return Ok(None); }
        Ok(Some((SplitDesc { split_id: next as u64, payload: vec![] }, SplitCursor(vec![(next + 1) as u8]))))
    }
}

impl SplitReader for ScriptedSplitSource {
    fn read_split(&mut self, _: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        if self.sleep_ms > 0 { thread::sleep(Duration::from_millis(self.sleep_ms)); }
        if self.panic_on_split == Some(split.split_id) {
            panic!("injected split worker panic");
        }
        Ok(Box::new(std::iter::once(Ok(make_batch_2(&[split.split_id as i64], &["a@b.test"])))))
    }
}

#[test]
fn r1_p0_1a_split_pool_stop_flag_disconnect_sets_interrupted_true() {
    let tid = TableId::new("public", "items");
    let spec = TableSpec::new(tid, schema_id_email(), vec!["id".into()]);
    let stop = Arc::new(AtomicBool::new(false));
    let mut enumerator = ScriptedSplitSource {
        total_splits: 8,
        stop_to_trigger: Some((2, Arc::clone(&stop))),
        panic_on_split: None,
        sleep_ms: 0,
    };
    let workers: Vec<Box<dyn ManagedBatchSource>> = (0..2)
        .map(|_| Box::new(ScriptedSplitSource { total_splits: 8, stop_to_trigger: None, panic_on_split: None, sleep_ms: 5 }) as Box<dyn ManagedBatchSource>)
        .collect();
    let mut adaptive = AdaptiveChunkController::new(1, 100, 1000);
    let limiter = Arc::new(TokenBucketLimiter::new(None, None));
    let (_cur, interrupted) = run_parallel_split_pool(
        &mut enumerator, workers, &spec, None, None, &mut adaptive, limiter, 4 * 1024 * 1024,
        Some(&stop), |_| -> Result<bool, ConnectorError> { Ok(false) },
    )
    .expect("stop_flag disconnect must return Ok((_, true))");
    assert!(interrupted, "pool disconnect on stop_flag MUST set interrupted=true");
}

#[test]
fn r1_p0_1b_split_pool_worker_panic_cancels_siblings_no_deadlock() {
    let tid = TableId::new("public", "items");
    let spec = TableSpec::new(tid, schema_id_email(), vec!["id".into()]);
    // Case 1: Single split with 2 workers — whichever worker picks up split 0 panics while the
    // surviving sibling stays blocked in `task_rx.recv()` holding a `res_tx` clone.
    // Case 2: Multi-split mid-stream panic on split 2 while sibling is busy reading other splits.
    for (total_splits, panic_split) in [(1usize, 0u64), (6usize, 2u64)] {
        let mut enumerator = ScriptedSplitSource {
            total_splits, stop_to_trigger: None, panic_on_split: None, sleep_ms: 0,
        };
        let workers: Vec<Box<dyn ManagedBatchSource>> = vec![
            Box::new(ScriptedSplitSource { total_splits, stop_to_trigger: None, panic_on_split: Some(panic_split), sleep_ms: 5 }),
            Box::new(ScriptedSplitSource { total_splits, stop_to_trigger: None, panic_on_split: Some(panic_split), sleep_ms: 15 }),
        ];
        let mut adaptive = AdaptiveChunkController::new(1, 100, 1000);
        let limiter = Arc::new(TokenBucketLimiter::new(None, None));
        let err = run_parallel_split_pool(
            &mut enumerator, workers, &spec, None, None, &mut adaptive, limiter, 4 * 1024 * 1024,
            None, |_| -> Result<bool, ConnectorError> { Ok(false) },
        )
        .expect_err("panicking split worker must fail pool without deadlocking");
        assert!(matches!(err, ConnectorError::Protocol(_)), "unexpected error: {err:?}");
        assert!(err.to_string().contains("panicked"), "expected panic message, got {err}");
    }
}

#[test]
fn r1_p0_1c_split_pool_empty_workers_disconnected_before_exhausted_errors() {
    let tid = TableId::new("public", "items");
    let spec = TableSpec::new(tid, schema_id_email(), vec!["id".into()]);
    let mut enumerator = ScriptedSplitSource {
        total_splits: 3, stop_to_trigger: None, panic_on_split: None, sleep_ms: 0,
    };
    let mut adaptive = AdaptiveChunkController::new(1, 100, 1000);
    let limiter = Arc::new(TokenBucketLimiter::new(None, None));
    let err = run_parallel_split_pool(
        &mut enumerator, Vec::new(), &spec, None, None, &mut adaptive, limiter, 4 * 1024 * 1024,
        None, |_| -> Result<bool, ConnectorError> { Ok(false) },
    )
    .expect_err("premature worker disconnect before exhaustion must error");
    assert!(matches!(err, ConnectorError::Protocol(_)));
}

// =========================================================================
// Shared Mock Sink / Source / Transform Helpers for P0 #3, #5, #8, #9
// =========================================================================

fn make_caps(commit_guarantee: CommitGuarantee) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

#[derive(Default)]
struct SharedSinkState {
    rows_by_id: BTreeMap<i64, Vec<String>>,
    written_batches: Vec<RecordBatch>,
    commit_count: usize,
    abort_labels: Vec<String>,
    apply_plan_count: usize,
    fail_next_commits: usize,
    fail_next_prepares: usize,
    current_spec: Option<TableSpec>,
}

struct FlexMockSink {
    tid: TableId,
    caps: SinkCapabilities,
    state: Arc<Mutex<SharedSinkState>>,
    staged: Vec<RecordBatch>,
    staged_del_ids: Vec<i64>,
}

impl FlexMockSink {
    fn new(tid: TableId, caps: SinkCapabilities, state: Arc<Mutex<SharedSinkState>>) -> Self {
        Self { tid, caps, state, staged: Vec::new(), staged_del_ids: Vec::new() }
    }
}

impl SinkSchemaAdmin for FlexMockSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.state.lock().unwrap().current_spec.clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        let mut g = self.state.lock().unwrap();
        g.apply_plan_count += 1;
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                g.current_spec = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let prev = g.current_spec.as_ref();
                let new_schema = apply_evolutions_to_schema(prev.map(|p| p.schema.as_ref()), actions);
                let pks = prev.map(|p| p.pk_columns.clone()).unwrap_or_default();
                g.current_spec = Some(TableSpec::new(table.clone(), new_schema, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for FlexMockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        self.staged_del_ids.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                self.staged.push(batch.clone());
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(b) | SinkWriteOp::DeleteExactRows(b) => {
                if let Some(col) = b.column_by_name("id").and_then(|c| c.as_any().downcast_ref::<Int64Array>()) {
                    for r in 0..b.num_rows() { self.staged_del_ids.push(col.value(r)); }
                }
                Ok(b.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        let mut g = self.state.lock().unwrap();
        if g.fail_next_prepares > 0 {
            g.fail_next_prepares -= 1;
            return Err(ConnectorError::Transport("injected W1 prepare failure".into()));
        }
        Ok(PreparedToken(label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.state.lock().unwrap();
        if g.fail_next_commits > 0 {
            g.fail_next_commits -= 1;
            return Err(ConnectorError::Transport("injected W2 commit failure".into()));
        }
        g.commit_count += 1;
        for id in self.staged_del_ids.drain(..) { g.rows_by_id.remove(&id); }
        let mut written = 0u64;
        for rb in self.staged.drain(..) {
            written += rb.num_rows() as u64;
            if let Some(id_col) = rb.column_by_name("id").and_then(|c| c.as_any().downcast_ref::<Int64Array>()) {
                for r in 0..rb.num_rows() {
                    let mut vals = Vec::new();
                    for ci in 1..rb.num_columns() {
                        let s = rb.column(ci).as_any().downcast_ref::<StringViewArray>().map(|a| a.value(r).to_string()).unwrap_or_default();
                        vals.push(s);
                    }
                    g.rows_by_id.insert(id_col.value(r), vals);
                }
            }
            g.written_batches.push(rb);
        }
        Ok(SinkReceipt { sink_kind: "mock", epoch_or_version: g.commit_count as u64, physical_rows_written: written, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, label: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        self.staged_del_ids.clear();
        self.state.lock().unwrap().abort_labels.push(label.to_string());
        Ok(())
    }
}

type FcHandle = Arc<RwLock<BTreeSet<String>>>;

struct FailClosedSpyStage {
    prefix: String,
    fc_cols: FcHandle,
    exec_count: Arc<AtomicUsize>,
    published_w2: Arc<AtomicUsize>,
    has_pending_w2: bool,
}

impl FailClosedSpyStage {
    fn new(prefix: &str) -> (Self, FcHandle, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let fc = Arc::new(RwLock::new(BTreeSet::new()));
        let exec = Arc::new(AtomicUsize::new(0));
        let pub_w2 = Arc::new(AtomicUsize::new(0));
        (
            Self { prefix: prefix.into(), fc_cols: Arc::clone(&fc), exec_count: Arc::clone(&exec), published_w2: Arc::clone(&pub_w2), has_pending_w2: false },
            fc, exec, pub_w2,
        )
    }
}

impl BatchTransformStage for FailClosedSpyStage {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        Ok(source_spec.clone())
    }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn transform_and_stage_epoch(&mut self, _: &TableId, _ep: u64, batches: &[ChangelogBatch]) -> Result<TransformedEpoch, ConnectorError> {
        self.exec_count.fetch_add(1, Ordering::Relaxed);
        let fc = self.fc_cols.read().unwrap().clone();
        let mut out_batches = Vec::with_capacity(batches.len());
        let mut rows = 0u64;
        for cb in batches {
            let rb = &cb.batch.payload;
            rows += rb.num_rows() as u64;
            let schema = rb.schema();
            let mut cols = Vec::with_capacity(schema.fields().len());
            for (ci, f) in schema.fields().iter().enumerate() {
                if fc.contains(f.name()) {
                    if let Some(sv) = rb.column(ci).as_any().downcast_ref::<StringViewArray>() {
                        let masked: StringViewArray = (0..sv.len())
                            .map(|r| (!sv.is_null(r)).then(|| format!("{}{}", self.prefix, sv.value(r))))
                            .collect();
                        cols.push(Arc::new(masked) as arrow_array::ArrayRef);
                        continue;
                    }
                }
                cols.push(Arc::clone(rb.column(ci)));
            }
            let new_rb = RecordBatch::try_new(schema, cols)?;
            let new_db = DeltaBatch::try_new(cb.batch.envelope, new_rb, cb.batch.dlq_mask.clone(), cb.batch.z_weights.clone())?;
            out_batches.push(ChangelogBatch::from_deltaring(new_db));
        }
        Ok(TransformedEpoch {
            batches: out_batches,
            ring_ledger: deltaring_connector::SyncIronLedger { source_rows: rows, sink_committed_rows: rows, ..Default::default() },
            dlq_batches: Vec::new(), dlq_codes: Vec::new(), dlq_columns: Vec::new(), dlq_stages: Vec::new(), staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: deltaring_ring::StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: deltaring_ring::StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn stash_pending_w2_epoch(&mut self, _: deltaring_ring::StagedRingEpoch) { self.has_pending_w2 = true; }
    fn publish_pending_w2_epoch(&mut self) -> Result<(), ConnectorError> {
        self.published_w2.fetch_add(1, Ordering::Relaxed);
        self.has_pending_w2 = false;
        Ok(())
    }
    fn register_fail_closed_mask_columns(&mut self, cols: &[String]) -> Result<(), ConnectorError> {
        let mut g = self.fc_cols.write().unwrap();
        for c in cols { g.insert(c.clone()); }
        Ok(())
    }
}

struct MemBatchSource {
    specs: Vec<TableSpec>,
    data: BTreeMap<TableId, Vec<DeltaBatch>>,
}

impl SourceMetadata for MemBatchSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.iter().map(|s| s.id.clone()).collect())
    }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.iter().find(|s| &s.id == id).cloned().ok_or_else(|| ConnectorError::InvalidInput(format!("missing {id}")))
    }
}

impl SplitEnumerator for MemBatchSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cursor.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 0, payload: vec![] }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for MemBatchSource {
    fn read_split(&mut self, spec: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let items = self.data.get(&spec.id).cloned().unwrap_or_default();
        Ok(Box::new(items.into_iter().map(Ok)))
    }
}

struct ScriptedCdc {
    fence_cur: OpaqueCursor,
    events: Arc<Mutex<VecDeque<CdcEvent>>>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: self.fence_cur.clone() })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.lock().unwrap().pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct C2TestHost {
    specs: Vec<TableSpec>,
    src_data: BTreeMap<TableId, Vec<DeltaBatch>>,
    sinks: BTreeMap<TableId, Arc<Mutex<SharedSinkState>>>,
    cdc_events: Arc<Mutex<VecDeque<CdcEvent>>>,
    transforms_built: Arc<AtomicUsize>,
    fc_handles: Arc<Mutex<Vec<FcHandle>>>,
}

impl C2TestHost {
    fn new(specs: Vec<TableSpec>, src_data: BTreeMap<TableId, Vec<DeltaBatch>>) -> Self {
        let mut sinks = BTreeMap::new();
        for s in &specs { sinks.insert(s.id.clone(), Arc::new(Mutex::new(SharedSinkState::default()))); }
        Self {
            specs, src_data, sinks,
            cdc_events: Arc::new(Mutex::new(VecDeque::new())),
            transforms_built: Arc::new(AtomicUsize::new(0)),
            fc_handles: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl JobConnectorHost for C2TestHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemBatchSource { specs: self.specs.clone(), data: self.src_data.clone() }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(ScriptedCdc { fence_cur: OpaqueCursor::from_u64(10), events: Arc::clone(&self.cdc_events) }))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let st = self.sinks.entry(target.clone()).or_default();
        Ok(Box::new(FlexMockSink::new(target.clone(), make_caps(CommitGuarantee::IdempotentReplay), Arc::clone(st))))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, pk_columns: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let st = self.sinks.entry(target.clone()).or_default();
        let g = st.lock().unwrap();
        let spec = g.current_spec.clone().unwrap_or_else(|| {
            let src = self.specs.iter().find(|s| s.id == *target).unwrap();
            TableSpec::new(target.clone(), src.schema.clone(), pk_columns.to_vec())
        });
        let mut batches = Vec::new();
        if !g.rows_by_id.is_empty() {
            let ids: Vec<i64> = g.rows_by_id.keys().copied().collect();
            let mut cols: Vec<arrow_array::ArrayRef> = vec![Arc::new(Int64Array::from(ids))];
            for ci in 1..spec.schema.fields().len() {
                let vals: Vec<String> = g.rows_by_id.values().map(|v| v.get(ci - 1).cloned().unwrap_or_default()).collect();
                cols.push(Arc::new(StringViewArray::from(vals)));
            }
            let rb = RecordBatch::try_new(spec.schema.clone(), cols)?;
            batches.push(DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32), rb, None, None)?);
        }
        let mut data = BTreeMap::new();
        data.insert(target.clone(), batches);
        Ok(Box::new(MemBatchSource { specs: vec![spec], data }))
    }
    fn build_table_transform(&mut self, spec: &deltaring_connector::JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        if spec.transform.is_none() { return Ok(None); }
        self.transforms_built.fetch_add(1, Ordering::Relaxed);
        let (stage, fc, _, _) = FailClosedSpyStage::new("FC:");
        self.fc_handles.lock().unwrap().push(fc);
        Ok(Some(Box::new(stage)))
    }
}

fn c2_job_yaml(read_mode: &str, policy: &str, ckpt_dir: &std::path::Path, key: &str, declared_yaml: &str) -> String {
    let dir_s = ckpt_dir.to_string_lossy().replace('\\', "/");
    let src_yaml = if matches!(read_mode, "cdc_only" | "snapshot_then_cdc") {
        "source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n"
    } else {
        "source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n"
    };
    format!(
        "version: 1\nname: c2_test\npipeline_id: 77\nread_mode: {read_mode}\nwrite_mode: upsert\n\
         {src_yaml}\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: {policy}\n{declared_yaml}\
         state:\n  checkpoint_dir: \"{dir_s}\"\n  poll_interval_ms: 10\n"
    )
}

// =========================================================================
// P0 #3a: C2 new_column_policy enforced across ALL non-VOQ paths
// =========================================================================

#[test]
fn r1_p0_3a_c2_new_column_policy_enforced_across_batch_backfill_recover_reconcile_repair_dryrun() {
    let tid = TableId::new("public", "users");
    let spec3 = TableSpec::new(tid.clone(), schema_id_email_ssn(), vec!["id".into()]);
    let raw_batch = make_batch_3(&[1], &["alice@example.test"], &["999-00-1111"]);
    let mut src_data = BTreeMap::new();
    src_data.insert(tid.clone(), vec![raw_batch]);
    let decl = "    declared_columns:\n      public.users: [id, email]\n";
    let key = ephem_key("c2_all");

    // 1. Batch job (`run_batch_job`): PauseTable rejects with 0 sink rows; MaskDefault masks `ssn`.
    {
        let dir = ScopedTempDir::new("r1_c2_batch_pause");
        let spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "pause_table", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let err = JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None)).expect_err("batch PauseTable must reject");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)));
        assert!(host.sinks[&tid].lock().unwrap().written_batches.is_empty());
    }
    {
        let dir = ScopedTempDir::new("r1_c2_batch_mask");
        let spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "mask_default", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None)).expect("batch MaskDefault must succeed");
        let rows = &host.sinks[&tid].lock().unwrap().rows_by_id;
        assert_eq!(rows[&1][1], "FC:999-00-1111", "undeclared ssn must be masked in batch job");
    }

    // 2. Dry-run (`run_job_dry_run`): PauseTable rejects; MaskDefault masks preview with 0 ckpt writes.
    {
        let dir = ScopedTempDir::new("r1_c2_dryrun_pause");
        let spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "pause_table", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let err = run_job_dry_run(&spec, &mut host, &DryRunOptions::default()).expect_err("dry-run PauseTable must reject");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)));
        assert!(!dir.join("sync_manifest.json").exists());
    }
    {
        let dir = ScopedTempDir::new("r1_c2_dryrun_mask");
        let spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "mask_default", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let rep = run_job_dry_run(&spec, &mut host, &DryRunOptions::default()).expect("dry-run MaskDefault");
        assert!(rep.tables[0].preview_rows_json[0].contains("FC:999-00-1111"));
        assert!(!dir.join("sync_manifest.json").exists(), "dry-run must NOT write sync_manifest.json");
    }

    // 3. Initial SnapshotThenCdc backfill (`run_initial_backfill_tables`): PauseTable quarantines only bad table; MaskDefault masks backfill!
    {
        let dir = ScopedTempDir::new("r1_c2_backfill_pause");
        let ok_tid = TableId::new("public", "healthy");
        let ok_spec = TableSpec::new(ok_tid.clone(), schema_id_email(), vec!["id".into()]);
        let mut both_data = src_data.clone();
        both_data.insert(ok_tid.clone(), vec![make_batch_2(&[10], &["ok@example.test"])]);
        let decl_both = "    declared_columns:\n      public.users: [id, email]\n      public.healthy: [id, email]\n";
        let spec = parse_job_yaml_expanded(&c2_job_yaml("snapshot_then_cdc", "pause_table", dir.path(), &key, decl_both)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone(), ok_spec], both_data);
        let sigs = JobControlSignals::new(None);
        let sig_stop = sigs.shutdown_flag();
        let st_path = dir.join("status.json");
        thread::spawn(move || {
            for _ in 0..200 {
                if fs::read_to_string(&st_path).is_ok_and(|s| s.contains("\"streaming\"")) { break; }
                thread::sleep(Duration::from_millis(25));
            }
            sig_stop.store(true, Ordering::Release);
        });
        JobRunner::run(&spec, None, &mut host, &sigs).expect("snapshot_then_cdc with PauseTable");
        assert!(host.sinks[&tid].lock().unwrap().rows_by_id.is_empty(), "paused table must leak 0 rows");
        assert_eq!(host.sinks[&ok_tid].lock().unwrap().rows_by_id.len(), 1, "sibling healthy table must backfill");
        let ck = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
        assert!(matches!(ck.state.table_progress[&tid.canonical_key()].phase, SyncPhase::Quarantined { .. }));
    }
    {
        let dir = ScopedTempDir::new("r1_c2_backfill_mask");
        let spec = parse_job_yaml_expanded(&c2_job_yaml("snapshot_then_cdc", "mask_default", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let sigs = JobControlSignals::new(None);
        let sig_stop = sigs.shutdown_flag();
        let st_path = dir.join("status.json");
        thread::spawn(move || {
            for _ in 0..200 {
                if fs::read_to_string(&st_path).is_ok_and(|s| s.contains("\"streaming\"")) { break; }
                thread::sleep(Duration::from_millis(25));
            }
            sig_stop.store(true, Ordering::Release);
        });
        JobRunner::run(&spec, None, &mut host, &sigs).expect("snapshot_then_cdc MaskDefault");
        assert_eq!(host.sinks[&tid].lock().unwrap().rows_by_id[&1][1], "FC:999-00-1111");
    }

    // 4. Offline recover (`recover_quarantined_table`): PauseTable rejects keeping Quarantined; MaskDefault masks.
    {
        let dir = ScopedTempDir::new("r1_c2_recover");
        let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 77, ..Default::default() };
        ck.state.table_progress.insert(tid.canonical_key(), TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "prior err".into() },
            split_cursor: None, inflight_splits: vec![], high_fence: None, committed_cursor: None,
        });
        store.save(&ck).unwrap();

        let pause_spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "pause_table", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let err = recover_quarantined_table(&pause_spec, &mut host, "public.users", false, &JobControlSignals::new(None))
            .expect_err("recover PauseTable must reject");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)));
        assert!(host.sinks[&tid].lock().unwrap().rows_by_id.is_empty());
        let ck_after = store.load().unwrap().unwrap();
        assert!(matches!(ck_after.state.table_progress[&tid.canonical_key()].phase, SyncPhase::Quarantined { .. }));

        let mask_spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "mask_default", dir.path(), &key, decl)).unwrap();
        recover_quarantined_table(&mask_spec, &mut host, "public.users", false, &JobControlSignals::new(None)).expect("recover MaskDefault");
        assert_eq!(host.sinks[&tid].lock().unwrap().rows_by_id[&1][1], "FC:999-00-1111");
    }

    // 5. Reconcile & Repair (`run_job_reconcile`): PauseTable rejects; MaskDefault masks repair upserts.
    {
        let dir = ScopedTempDir::new("r1_c2_reconcile");
        let pause_spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "pause_table", dir.path(), &key, decl)).unwrap();
        let mut host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
        let err = run_job_reconcile(&pause_spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() })
            .expect_err("reconcile --repair PauseTable must reject");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)));
        assert!(host.sinks[&tid].lock().unwrap().rows_by_id.is_empty());

        let mask_spec = parse_job_yaml_expanded(&c2_job_yaml("full_snapshot", "mask_default", dir.path(), &key, decl)).unwrap();
        let rep = run_job_reconcile(&mask_spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() })
            .expect("reconcile --repair MaskDefault");
        assert!(rep.all_matched);
        assert_eq!(host.sinks[&tid].lock().unwrap().rows_by_id[&1][1], "FC:999-00-1111");
    }
}

// =========================================================================
// P0 #3b: Online recovery rebuilds transform, enforces C2 & aligns schema
// =========================================================================

#[test]
fn r1_p0_3b_online_recover_rebuilds_transform_enforces_c2_and_aligns_schema() {
    let dir = ScopedTempDir::new("r1_online_recover_c2");
    let tid = TableId::new("public", "users");
    let spec3 = TableSpec::new(tid.clone(), schema_id_email_ssn(), vec!["id".into()]);
    let mut src_data = BTreeMap::new();
    src_data.insert(tid.clone(), vec![make_batch_3(&[1], &["snap@example.test"], &["111-22-3333"])]);
    let decl = "    declared_columns:\n      public.users: [id, email]\n";
    let key = ephem_key("online_rec");

    // Pre-seed checkpoint with `public.users` Quarantined BEFORE restart (registration drops transform!).
    let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ck = PersistedSyncCheckpoint { pipeline_id: 77, ..Default::default() };
    ck.state.table_progress.insert(tid.canonical_key(), TableSyncProgress {
        phase: SyncPhase::Quarantined { reason: "restarted quarantined".into() },
        split_cursor: None, inflight_splits: vec![], high_fence: None, committed_cursor: Some(OpaqueCursor::from_u64(5)),
    });
    store.save(&ck).unwrap();

    // First verify PauseTable online recovery is rejected & table remains quarantined with 0 sink writes.
    let pause_spec = parse_job_yaml_expanded(&c2_job_yaml("cdc_only", "pause_table", dir.path(), &key, decl)).unwrap();
    let mut pause_host = C2TestHost::new(vec![spec3.clone()], src_data.clone());
    request_online_table_recovery(dir.path(), "public.users").unwrap();
    let sigs = JobControlSignals::new(Some(dir.path().to_path_buf()));
    let stop_flag = sigs.shutdown_flag();
    let trig_p = dir.join("recover_table.trigger");
    thread::spawn(move || {
        for _ in 0..200 {
            if !trig_p.exists() { break; }
            thread::sleep(Duration::from_millis(25));
        }
        thread::sleep(Duration::from_millis(50));
        stop_flag.store(true, Ordering::Release);
    });
    JobRunner::run(&pause_spec, None, &mut pause_host, &sigs).unwrap();
    assert!(pause_host.sinks[&tid].lock().unwrap().rows_by_id.is_empty(), "PauseTable online recover must write 0 rows");
    assert_eq!(pause_host.sinks[&tid].lock().unwrap().apply_plan_count, 0, "PauseTable must NOT call align_sink_table_schema");

    // Now test MaskDefault online recovery: rebuilds transform, runs C2 + align_sink_table_schema,
    // masks BOTH background backfill chunk AND subsequent live CDC event!
    let mask_spec = parse_job_yaml_expanded(&c2_job_yaml("cdc_only", "mask_default", dir.path(), &key, decl)).unwrap();
    let mut mask_host = C2TestHost::new(vec![spec3.clone()], src_data);
    let cdc_q = Arc::clone(&mask_host.cdc_events);
    let sink_obs = Arc::clone(&mask_host.sinks[&tid]);
    let sigs2 = JobControlSignals::new(Some(dir.path().to_path_buf()));
    let stop2 = sigs2.shutdown_flag();
    let ckpt_dir_bg = dir.path().to_path_buf();
    let tid_bg = tid.clone();
    thread::spawn(move || {
        let st_path = ckpt_dir_bg.join("status.json");
        for _ in 0..200 {
            if fs::read_to_string(&st_path).is_ok_and(|s| s.contains("\"streaming\"")) { break; }
            thread::sleep(Duration::from_millis(25));
        }
        request_online_table_recovery(&ckpt_dir_bg, "public.users").unwrap();
        // Wait until background backfill commits row 1 AND finishes backfilling (active_tables contains public.users)!
        for _ in 0..200 {
            let has_r1 = sink_obs.lock().unwrap().rows_by_id.contains_key(&1);
            let done_bf = fs::read_to_string(&st_path).is_ok_and(|s| s.contains("\"backfilling_tables\": []"));
            if has_r1 && done_bf { break; }
            thread::sleep(Duration::from_millis(25));
        }
        // Emit live CDC event AFTER backfill finishes!
        cdc_q.lock().unwrap().push_back(CdcEvent::Data {
            xid: None, table: tid_bg, cursor: OpaqueCursor::from_u64(20),
            batch: ChangelogBatch::from_deltaring(make_batch_3(&[2], &["live@example.test"], &["444-55-6666"])),
        });
        for _ in 0..200 {
            if sink_obs.lock().unwrap().rows_by_id.contains_key(&2) { break; }
            thread::sleep(Duration::from_millis(25));
        }
        stop2.store(true, Ordering::Release);
    });
    JobRunner::run(&mask_spec, None, &mut mask_host, &sigs2).expect("online recover MaskDefault");
    let sink_g = mask_host.sinks[&tid].lock().unwrap();
    assert!(sink_g.apply_plan_count >= 1, "online recover must align_sink_table_schema");
    assert_eq!(sink_g.rows_by_id.get(&1).map(|v| v[1].as_str()), Some("FC:111-22-3333"), "backfill row must be masked");
    assert_eq!(sink_g.rows_by_id.get(&2).map(|v| v[1].as_str()), Some("FC:444-55-6666"), "subsequent live CDC row must be masked");
}

// =========================================================================
// P0 #4a & #4c: table_needs_transform + SIGHUP reload compat & diff
// =========================================================================

#[test]
fn r1_p0_4a_table_needs_transform_includes_privacy_when_transform_table_is_set() {
    let key = ephem_key("tnt");
    let yaml = format!(
        "version: 1\nname: multi_priv\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  table: orders\n  sql: \"SELECT id FROM orders\"\n  privacy:\n    key: \"{key}\"\n\
         state:\n  checkpoint_dir: /tmp/ckpt\n"
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let orders = TableId::new("public", "orders");
    let users = TableId::new("public", "users");
    assert!(table_needs_transform(&spec, Some(&orders), &orders));
    assert!(table_needs_transform(&spec, Some(&orders), &users), "sibling table must still receive privacy stage");
}

#[test]
fn r1_p0_4c_reload_compat_and_diff_reject_non_wasm_transform_changes() {
    let key1 = ephem_key("rl1");
    let key2 = ephem_key("rl2");
    let base_yaml = format!(
        "version: 1\nname: reload_priv\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  wasm:\n    path: /tmp/a.wasm\n  privacy:\n    key: \"{key1}\"\n\
         state:\n  checkpoint_dir: /tmp/ckpt_r1_reload\n"
    );
    let base = parse_job_yaml_expanded(&base_yaml).unwrap();

    // Changing ONLY wasm config is ReloadSafe and accepted by validate_reload_compat.
    let mut wasm_only = base.clone();
    wasm_only.transform.as_mut().unwrap().wasm.as_mut().unwrap().fuel_per_row = Some(50_000);
    base.validate_reload_compat(&wasm_only).expect("wasm-only change must stay reload-safe");
    let diff_w = diff_job_specs(&base, &wasm_only).unwrap();
    assert_eq!(diff_w.max_impact, DiffImpact::ReloadSafe);

    // Changing privacy (even while wasm is present!) MUST be rejected & marked RestartRequired.
    let mut priv_changed = base.clone();
    priv_changed.transform.as_mut().unwrap().privacy.as_mut().unwrap().default_domain = key2;
    assert!(base.validate_reload_compat(&priv_changed).is_err(), "privacy change must be rejected on SIGHUP");
    let diff_p = diff_job_specs(&base, &priv_changed).unwrap();
    assert_eq!(diff_p.max_impact, DiffImpact::RestartRequired);

    // Adding transform where none existed MUST be rejected on SIGHUP.
    let mut no_tr = base.clone();
    no_tr.transform = None;
    assert!(no_tr.validate_reload_compat(&base).is_err(), "adding transform must be rejected on SIGHUP");
}

// =========================================================================
// P0 #5: Routed 2-Table Join 2PC W2/W1/Quarantine/Unregister
// =========================================================================

struct Routed2PcFixture {
    driver: MultiTableVoqDriver<MemorySyncCheckpointStore>,
    left: TableId,
    right: TableId,
    joined: TableId,
    sink_st: Arc<Mutex<SharedSinkState>>,
    exec_cnt: Arc<AtomicUsize>,
    pub_w2_cnt: Arc<AtomicUsize>,
}

fn setup_routed_2pc_driver(parallelism: usize) -> Routed2PcFixture {
    let left = TableId::new("public", "orders");
    let right = TableId::new("public", "users");
    let joined = TableId::new("public", "joined");
    let sink_st = Arc::new(Mutex::new(SharedSinkState::default()));
    let sink = Box::new(FlexMockSink::new(joined.clone(), make_caps(CommitGuarantee::TwoPhase), Arc::clone(&sink_st)));
    let (stage, _, exec_cnt, pub_w2_cnt) = FailClosedSpyStage::new("J:");
    let mut driver = MultiTableVoqDriver::new(
        1, SourceCapabilities::default(),
        VoqConfig { max_txn_mem_bytes: 1024 * 1024, max_consecutive_table_errors: 2 },
        Arc::new(MemStateStore::new()), MemorySyncCheckpointStore::default(),
    )
    .unwrap()
    .with_table_parallelism(parallelism);
    driver.register_routed_join_tables(
        TableSpec::new(left.clone(), schema_id_email(), vec!["id".into()]),
        TableSpec::new(right.clone(), schema_id_email(), vec!["id".into()]),
        sink, WriteMode::Upsert, Box::new(stage),
    ).unwrap();
    Routed2PcFixture { driver, left, right, joined, sink_st, exec_cnt, pub_w2_cnt }
}

#[test]
fn r1_p0_5a_routed_join_2pc_w2_failure_drains_without_duplicate_reexecution() {
    for (par, bubble) in [(1usize, false), (2usize, false), (1usize, true), (2usize, true)] {
        let Routed2PcFixture { mut driver, left, joined, sink_st, exec_cnt, pub_w2_cnt, .. } = setup_routed_2pc_driver(par);
        driver = driver.with_bubble_transient_disconnects(bubble);
        // If not bubbling, sibling `users` also calls drain_window2 in the same round -> fail twice so W2 stays pending until round 2.
        sink_st.lock().unwrap().fail_next_commits = if bubble { 1 } else { 2 };
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
            xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
            batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["a@b.test"])),
        }])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let r1 = driver.step_cdc_round(&mut cdc, 16);
        if bubble {
            assert!(r1.is_err(), "bubbling mode must surface transient W2 error (par={par})");
        } else {
            assert_eq!(r1.unwrap().table_epochs_committed, 0);
        }
        assert!(driver.checkpoint().has_pending_token_for(&joined), "W2 token must be persisted (par={par}, bubble={bubble})");
        assert_eq!(exec_cnt.load(Ordering::Relaxed), 1);

        // Next round with ZERO new events: must drain W2 token WITHOUT re-executing segment!
        let rep2 = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep2.table_epochs_committed, 0);
        assert!(!driver.checkpoint().has_pending_token_for(&joined), "W2 token must be drained (par={par}, bubble={bubble})");
        assert_eq!(exec_cnt.load(Ordering::Relaxed), 1, "MUST NOT double-execute routed join segment (par={par}, bubble={bubble})");
        assert_eq!(pub_w2_cnt.load(Ordering::Relaxed), 1, "pending W2 ring publish must run (par={par}, bubble={bubble})");
        assert_eq!(sink_st.lock().unwrap().commit_count, 1);
    }
}

#[test]
fn r1_p0_5b_routed_join_2pc_w1_failure_sets_window1_abort_and_aborts_orphan() {
    let Routed2PcFixture { mut driver, left, sink_st, exec_cnt, .. } = setup_routed_2pc_driver(1);
    sink_st.lock().unwrap().fail_next_prepares = 1; // Fail Window-1 prepare once!
    let evs = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
        xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
        batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["a@b.test"])),
    }])));
    let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
    driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(sink_st.lock().unwrap().commit_count, 0);

    // Retry round: must abort orphan W1 label and commit requeued segment!
    let rep2 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep2.table_epochs_committed, 1);
    assert!(!sink_st.lock().unwrap().abort_labels.is_empty(), "routed W1 failure must trigger abort_by_label on retry");
    assert_eq!(exec_cnt.load(Ordering::Relaxed), 2);
}

#[test]
fn r1_p0_5c_routed_join_persist_quarantine_and_unregister_table_drain() {
    // 1. Quarantine durability on routed source table.
    let Routed2PcFixture { mut driver, left, right, joined: _, sink_st, .. } = setup_routed_2pc_driver(1);
    sink_st.lock().unwrap().fail_next_prepares = 5;
    let evs = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
        xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
        batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["a@b.test"])),
    }])));
    let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
    let _ = driver.step_cdc_round(&mut cdc, 16).unwrap();
    let rep2 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep2.newly_quarantined, vec![left.clone()]);
    assert!(
        matches!(driver.checkpoint().state.table_progress.get(&left.canonical_key()).map(|p| &p.phase), Some(SyncPhase::Quarantined { .. })),
        "routed table quarantine must persist under independent source-leg key in sync_manifest"
    );
    assert!(
        !driver.checkpoint().state.table_progress.contains_key(&right.canonical_key()),
        "sibling join leg progress must stay independent of quarantined leg"
    );

    // 2. unregister_table drains queued routed segments and cleans up routed_sinks when last source leaves.
    let Routed2PcFixture { driver: mut driver2, left: left2, right: right2, sink_st: sink_st2, .. } = setup_routed_2pc_driver(1);
    let evs2 = Arc::new(Mutex::new(VecDeque::from(vec![
        CdcEvent::Data { xid: None, table: left2.clone(), cursor: OpaqueCursor::from_u64(11), batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["l@t"])) },
        CdcEvent::Data { xid: None, table: right2.clone(), cursor: OpaqueCursor::from_u64(12), batch: ChangelogBatch::from_deltaring(make_batch_2(&[2], &["r@t"])) },
    ])));
    // Pause left2 via async DDL? No, directly ingest & drain via unregister_table without stepping flush:
    let mut cdc2 = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs2 };
    driver2.step_cdc_round(&mut cdc2, 2).unwrap();
    assert_eq!(sink_st2.lock().unwrap().rows_by_id.len(), 2);
    driver2.unregister_table(&left2).unwrap();
    assert!(!driver2.active_table_ids().contains(&left2));
    assert!(driver2.active_table_ids().contains(&right2));
    driver2.unregister_table(&right2).unwrap();
    assert!(driver2.active_table_ids().is_empty());
}

// =========================================================================
// P1 #6: Stateless RingTransformStage resets runtime.current_ledger on err
// =========================================================================

struct FailOnSecondCallOp {
    calls: usize,
}

impl OperatorCartridge for FailOnSecondCallOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "fail_second_call", read_columns: &[], write_columns: &[],
            is_associative: true, is_deterministic: true,
        }
    }
    fn process(&mut self, _: &mut EvalContext, batch: DeltaBatch, _: &mut VNodeState) -> Result<DeltaBatch, CoreError> {
        self.calls += 1;
        if self.calls == 2 {
            return Err(CoreError::StateStore("injected batch-1 failure".into()));
        }
        Ok(batch)
    }
}

#[test]
fn r1_p1_6_stateless_ring_stage_err_resets_current_ledger() {
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(FailOnSecondCallOp { calls: 0 })], None);
    let mut stage = RingTransformStage::new(1, 1, false, rt, None);
    let tid = TableId::new("public", "t");
    let b0 = ChangelogBatch::from_deltaring(make_batch_2(&[1, 2, 3], &["a", "b", "c"]));
    let b1 = ChangelogBatch::from_deltaring(make_batch_2(&[4], &["d"]));
    assert!(stage.transform_and_stage_epoch(&tid, 1, &[b0, b1]).is_err());

    let b_next = ChangelogBatch::from_deltaring(make_batch_2(&[10, 11], &["x", "y"]));
    let out = stage.transform_and_stage_epoch(&tid, 2, &[b_next]).expect("subsequent epoch must succeed");
    assert_eq!(out.ring_ledger.source_rows, 2, "stale 3 rows from failed epoch must NOT poison current_ledger");
    assert_eq!(out.ring_ledger.sink_committed_rows, 2);
    out.ring_ledger.verify_conservation().unwrap();
}

// =========================================================================
// P1 #7: IpcSidecarBridge must not advance cursor while other xids are open
// =========================================================================

struct ScriptedSidecarTransport {
    replies: VecDeque<Result<SidecarFrame, SidecarError>>,
    seen_after_cursors: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
}

impl SidecarTransport for ScriptedSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        if let SidecarFrame::Control(bytes) = frame {
            if let Ok(SidecarControlReq::NextCdcEvent { after_cursor }) = serde_json::from_slice(bytes) {
                self.seen_after_cursors.lock().unwrap().push(after_cursor);
            }
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        match self.replies.pop_front() {
            Some(Ok(f)) => Ok(Some(f)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }
    fn terminate(&mut self) {}
}

#[test]
fn r1_p1_7_sidecar_bridge_preserves_cursor_while_concurrent_xid_open() {
    let tid = TableId::new("public", "orders");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let spawn_idx = Arc::new(AtomicUsize::new(0));
    let seen_cl = Arc::clone(&seen);
    let tid_cl = tid.clone();

    let spawner: deltaring_connector::SidecarSpawner = Box::new(move || {
        let gen = spawn_idx.fetch_add(1, Ordering::Relaxed);
        let mut replies: VecDeque<Result<SidecarFrame, SidecarError>> = VecDeque::new();
        let ctrl = |r: SidecarControlResp| Ok(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()));
        if gen == 0 {
            // xid=1 opens at T10; xid=2 commits at T20, autocommit at T30, xid=3 aborts at T40 while xid=1 STILL open!
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), ts_ms: 1 })));
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Begin { xid: 2, cursor: OpaqueCursor::from_u64(15), ts_ms: 2 })));
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Commit { xid: 2, cursor: OpaqueCursor::from_u64(20), ts_ms: 3 })));
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Data {
                xid: None, table: tid_cl.clone(), cursor: OpaqueCursor::from_u64(30), row_kinds: None, changed_cols_mask: None,
            })));
            replies.push_back(Ok(SidecarFrame::Batch(make_batch_2(&[9], &["auto"]))));
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Abort { xid: 3, cursor: Some(OpaqueCursor::from_u64(40)) })));
            // Crash sidecar while xid=1 is still open!
            replies.push_back(Err(SidecarError::UnexpectedEof));
        } else {
            // Respawned sidecar: return Commit(xid=10, T50) when no open xids remain, then crash again to inspect seek cursor!
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Begin { xid: 10, cursor: OpaqueCursor::from_u64(45), ts_ms: 5 })));
            replies.push_back(ctrl(SidecarControlResp::Cdc(SidecarCdcWire::Commit { xid: 10, cursor: OpaqueCursor::from_u64(50), ts_ms: 6 })));
            replies.push_back(Err(SidecarError::UnexpectedEof));
        }
        Ok(Box::new(ScriptedSidecarTransport { replies, seen_after_cursors: Arc::clone(&seen_cl) }))
    });

    let mut bridge = IpcSidecarBridge::new(spawner, "mock", tid, SourceCapabilities::default(), make_caps(CommitGuarantee::IdempotentReplay))
        .with_initial_cdc_cursor(Some(OpaqueCursor::from_u64(5)));
    // Drain 5 normal events, then 6th triggers crash -> synthetic Abort(xid=1)
    for _ in 0..5 { assert!(bridge.next_event().unwrap().is_some()); }
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 1 })));
    // Next call respawns sidecar -> MUST seek from T5 (NOT T20/T30/T40)!
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 10, .. })));
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Commit { xid: 10, .. })));
    // Now open_cdc_xids is empty, so T50 IS committed! Trigger crash -> next spawn seeks from T50!
    let _ = bridge.next_event();
    let cursors = seen.lock().unwrap();
    // Index 0 = initial seek (T5); index 6 = respawn after xid=1 crash (MUST still be T5!); last = respawn after xid=10 commit (T50).
    let non_none: Vec<OpaqueCursor> = cursors.iter().flatten().cloned().collect();
    assert_eq!(non_none[0], OpaqueCursor::from_u64(5));
    assert_eq!(non_none[1], OpaqueCursor::from_u64(5), "respawn must NOT skip open xid=1 past T5");
    assert_eq!(non_none[2], OpaqueCursor::from_u64(50), "cursor must advance once open_cdc_xids is empty");
}

// =========================================================================
// P1 #8: Async DDL drains all scratch backlog + guards Backfilling state
// =========================================================================

#[test]
fn r1_p1_8_async_ddl_drains_all_spilled_scratch_and_rejects_backfilling() {
    let tid = TableId::new("public", "orders");
    let sink_st = Arc::new(Mutex::new(SharedSinkState::default()));
    let sink = Box::new(FlexMockSink::new(tid.clone(), make_caps(CommitGuarantee::IdempotentReplay), Arc::clone(&sink_st)));
    // Tiny max_txn_mem_bytes so finish_async_ddl drains only 1 spilled item into slot.queue, leaving rest in scratch!
    let mut driver = MultiTableVoqDriver::new(
        1, SourceCapabilities::default(),
        VoqConfig { max_txn_mem_bytes: 1, max_consecutive_table_errors: 3 },
        Arc::new(MemStateStore::new()), MemorySyncCheckpointStore::default(),
    ).unwrap();
    driver.register_table_sink(TableSpec::new(tid.clone(), schema_id_email(), vec!["id".into()]), sink, WriteMode::Upsert).unwrap();

    // Enter async DDL #1, spill 3 batches into scratch, then finish_async_ddl #1 (leaves items 2 & 3 in scratch!).
    driver.pause_table_for_async_ddl(&tid).unwrap();
    let evs = Arc::new(Mutex::new(VecDeque::from(vec![
        CdcEvent::Data { xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(1), batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["e1"])) },
        CdcEvent::Data { xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(2), batch: ChangelogBatch::from_deltaring(make_batch_2(&[2], &["e2"])) },
        CdcEvent::Data { xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(3), batch: ChangelogBatch::from_deltaring(make_batch_2(&[3], &["e3"])) },
    ])));
    let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(0), events: evs };
    driver.step_cdc_round(&mut cdc, 10).unwrap();
    assert_eq!(sink_st.lock().unwrap().rows_by_id.len(), 0);
    let _ = driver.complete_async_ddl(&tid, TableSpec::new(tid.clone(), schema_id_email(), vec!["id".into()])).unwrap();

    // Now trigger async DDL #2 immediately BEFORE stepping flush: ALL 3 pre-DDL items (incl. scratch!) must flush BEFORE entering DdlBacklogSpilling!
    driver.pause_table_for_async_ddl(&tid).unwrap();
    assert_eq!(sink_st.lock().unwrap().rows_by_id.len(), 3, "ALL pre-DDL spilled scratch batches must flush before DDL");
    let replayed = driver.complete_async_ddl(&tid, TableSpec::new(tid.clone(), schema_id_email_ssn(), vec!["id".into()])).unwrap();
    assert_eq!(replayed, 0, "zero old pre-DDL spilled events may survive into post-DDL schema");

    // Guard TableVoqState::Backfilling on BOTH driver and VoqCoordinator!
    driver.begin_table_backfill(&tid, OpaqueCursor::from_u64(50)).unwrap();
    let err = driver.pause_table_for_async_ddl(&tid).expect_err("pause_table_for_async_ddl must reject Backfilling");
    assert!(matches!(err, ConnectorError::PreflightRejected(_)));
    assert!(matches!(driver.table_voq_state(&tid), Some(TableVoqState::Backfilling { low_fence, .. }) if *low_fence == OpaqueCursor::from_u64(50)));

    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq.register_table(tid.clone(), None);
    voq.begin_table_backfill(&tid, OpaqueCursor::from_u64(77)).unwrap();
    assert!(matches!(voq.begin_async_ddl_all_segments(&tid), Err(ConnectorError::PreflightRejected(_))));
    assert!(matches!(voq.begin_async_ddl(&tid), Err(ConnectorError::PreflightRejected(_))));
    assert!(matches!(voq.table_state(&tid), Some(TableVoqState::Backfilling { low_fence, .. }) if *low_fence == OpaqueCursor::from_u64(77)));
}

// =========================================================================
// P1 #9: reconcile --repair syncs KeyTracked Fjall per-PK hashes
// =========================================================================

#[test]
fn r1_p1_9_reconcile_repair_syncs_key_tracked_fjall_hashes_for_subsequent_cdc() {
    let dir = ScopedTempDir::new("r1_p1_9_fp_sync");
    let tid = TableId::new("public", "ledger");
    let spec_tbl = TableSpec::new(tid.clone(), schema_id_email(), vec!["id".into()]);
    let yaml = format!(
        "version: 1\nname: fp_sync_job\npipeline_id: 91\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.path().to_string_lossy().replace('\\', "/")
    );
    let job = parse_job_yaml_expanded(&yaml).unwrap();

    // 1. Initial sync of PKs 1, 2, 3 -> writes fingerprints/t1.bin AND Fjall per-PK hashes.
    let mut src_data = BTreeMap::new();
    src_data.insert(tid.clone(), vec![make_batch_2(&[1, 2, 3], &["v1", "v2", "v3"])]);
    let mut host = C2TestHost::new(vec![spec_tbl.clone()], src_data);
    JobRunner::run(&job, None, &mut host, &JobControlSignals::new(None)).unwrap();
    assert!(fingerprint_file_path(dir.path(), 1).exists());

    // 2. Mutate source out-of-band (update PK 2 -> "v2_repaired", delete PK 3) and repair!
    host.src_data.insert(tid.clone(), vec![make_batch_2(&[1, 2], &["v1", "v2_repaired"])]);
    let rep = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() }).unwrap();
    assert!(rep.all_matched);
    assert!(rep.tables[0].repair.as_ref().unwrap().upserts_applied >= 1);
    assert!(rep.tables[0].repair.as_ref().unwrap().deletes_applied >= 1);

    // 3. Simulate next live CDC session updating repaired PK 2 ("v2_cdc") & re-inserting deleted PK 3 ("v3_cdc").
    let ck = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    let cur_ep = ck.table_epochs[&tid.canonical_key()];
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut fp_sess = TableFingerprintSession::open_or_init(
        dir.path(), 1, cur_ep, &spec_tbl, 16, Some(fjall), vec![],
    ).unwrap();
    let cdc_batch = make_batch_2(&[2, 3], &["v2_cdc", "v3_cdc"]);
    let mut sums = BTreeMap::new();
    fp_sess.stage_epoch_upsert_delete(cur_ep + 1, &[&cdc_batch.payload], &[], &[&cdc_batch], &mut sums).unwrap();
    fp_sess.publish_staged().unwrap();

    // 4. Compare updated fingerprints/t1.bin against ground-truth full scan of [1:v1, 2:v2_cdc, 3:v3_cdc]!
    let mut truth_src = MemBatchSource {
        specs: vec![spec_tbl],
        data: BTreeMap::from([(tid.clone(), vec![make_batch_2(&[1, 2, 3], &["v1", "v2_cdc", "v3_cdc"])])]),
    };
    let truth_buckets = scan_table_vnode_fingerprints(&mut truth_src, &tid, None, 100, 16).unwrap();
    let loaded = deltaring_connector::decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), 1)).unwrap()).unwrap();
    assert_eq!(loaded.buckets, truth_buckets, "KeyTracked Fjall hashes MUST match repaired t1.bin so subsequent CDC XOR is exact");
}
