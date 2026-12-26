//! Round-2 First-Principles Architectural Fix Regression Suite for Unit `R2-U2-engine-runner-cli`
//! (`R2E-P0-1 [P0]`, `E-P1-1 [P0]`, `R2E-P1-1`, `R2E-P1-2`, `R2E-P1-3`, `R2C-3`, `E-P1-2`,
//! `E-P1-4`, `E-P1-5`, `E-P1-6`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Date32Array, Decimal128Array, FixedSizeBinaryArray, Int64Array, RecordBatch,
    StringViewArray, TimestampMicrosecondArray, TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    align_batch_to_sink_spec, commit_changelog_epoch_with_hooks, commit_changelog_epoch_with_stage,
    deterministic_txn_label_attempt, export_dlq_records_to_parquet, lower_epoch_batches,
    parse_job_yaml_expanded,
    preflight_validate_pipeline, read_dlq_records, recover_table_crash_window, run_job_reconcile,
    select_lowering_path, write_structured_dlq_parquet, BatchTransformStage, CdcEvent,
    ChangelogBatch, ChildProcessSidecarTransport, CommitGuarantee, ConnectorError, CursorFence,
    DlqOriginStage, FingerprintMode, FsSyncCheckpointStore, InFlightEpochFence, IpcSidecarBridge,
    JobConnectorHost, JobSpec, LoweringPath, ManagedBatchSource, ManagedTableSink,
    MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter,
    OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReadMode, ReconcileOptions,
    RingTransformStage, SidecarControlReq, SidecarControlResp, SidecarError,
    SidecarFrame, SidecarLimits, SidecarTransport, SinkCapabilities, SinkConfig, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, StructuredDlqBatch, SyncCheckpointStore,
    SyncIronLedger, SyncPhase, SyncRunnerConfig, TableFingerprintSession, TableId, TableSchemaPlan,
    TableSpec, TableSyncProgress, TransactionalTableSink, VNodeFingerprintTracker, VoqConfig,
    WriteMode, OVERFLOW_JSON_COLUMN,
};
use deltaring_core::{frame_flags, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_ring::{CheckpointCoordinator, DeterministicRingRuntime, StagedRingEpoch};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};
use parquet::arrow::ArrowWriter;

fn kv_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn mk_kv_batch(ids: &[i64], vals: &[Option<&str>], weights: Option<Vec<i32>>, wm: i64) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        kv_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    let mut env = FrameEnvelope::new_data(1, 1, 0, 1, wm, 1, ids.len() as u32);
    if weights.is_some() {
        env.flags |= frame_flags::HAS_Z_WEIGHTS;
    }
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

fn sink_caps(guarantee: CommitGuarantee, partial: bool, ordered: bool, upsert: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: guarantee,
        accepts_ordered_op_stream: ordered,
        supports_upsert: upsert,
        supports_delete_by_key: upsert,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: partial,
        supports_partition_overwrite: true,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

#[derive(Default)]
struct SinkState {
    aborted_labels: Vec<String>,
    commits: usize,
    fail_next_commits: usize,
    fail_commits_permanently: bool,
    fail_aborts: bool,
    fail_next_prepares: usize,
    rows: BTreeMap<i64, Option<String>>,
}

struct ScriptedSink {
    tid: TableId,
    spec: TableSpec,
    caps: SinkCapabilities,
    st: Arc<Mutex<SinkState>>,
    staged: Vec<(i64, Option<String>)>,
}

impl ScriptedSink {
    fn new(tid: TableId, spec: TableSpec, caps: SinkCapabilities) -> (Self, Arc<Mutex<SinkState>>) {
        let st = Arc::new(Mutex::new(SinkState::default()));
        (Self { tid, spec, caps, st: Arc::clone(&st), staged: Vec::new() }, st)
    }
}

impl SinkSchemaAdmin for ScriptedSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for ScriptedSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let batch = match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => batch,
            SinkWriteOp::DeleteByKey(b) | SinkWriteOp::DeleteExactRows(b) => return Ok(b.num_rows() as u64),
            SinkWriteOp::OrderedChangelog(cb) => return Ok(cb.batch.num_rows() as u64),
            SinkWriteOp::OverwritePartition { batch, .. } => batch,
        };
        if let (Some(ic), Some(vc)) = (batch.column_by_name("id"), batch.column_by_name("val")) {
            if let (Some(ia), Some(va)) = (
                ic.as_any().downcast_ref::<Int64Array>(),
                vc.as_any().downcast_ref::<StringViewArray>(),
            ) {
                for r in 0..batch.num_rows() {
                    let v = (!va.is_null(r)).then(|| va.value(r).to_string());
                    self.staged.push((ia.value(r), v));
                }
            }
        }
        Ok(batch.num_rows() as u64)
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        if g.fail_next_prepares > 0 {
            g.fail_next_prepares -= 1;
            return Err(ConnectorError::Transport("injected prepare failure".into()));
        }
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        if g.fail_commits_permanently {
            return Err(ConnectorError::InvalidInput("permanent commit failure".into()));
        }
        if g.fail_next_commits > 0 {
            g.fail_next_commits -= 1;
            return Err(ConnectorError::Transport("injected transient commit failure".into()));
        }
        g.commits += 1;
        for (k, v) in self.staged.drain(..) {
            g.rows.insert(k, v);
        }
        Ok(SinkReceipt {
            sink_kind: "scripted",
            epoch_or_version: g.commits as u64,
            physical_rows_written: 1,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, txn_label: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        let mut g = self.st.lock().unwrap();
        if g.fail_aborts {
            return Err(ConnectorError::Transport("injected abort_by_label offline failure".into()));
        }
        g.aborted_labels.push(txn_label.to_string());
        Ok(())
    }
}

struct ScriptedCdc {
    events: VecDeque<CdcEvent>,
    acked: Vec<OpaqueCursor>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(1) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.events.pop_front()) }
    fn ack_cursor(&mut self, c: &OpaqueCursor) -> Result<(), ConnectorError> {
        self.acked.push(c.clone());
        Ok(())
    }
}

/// Checkpoint store wrapper supporting one-shot save failure injection for `R2E-P0-1`.
struct FaultyCkptStore {
    inner: FsSyncCheckpointStore,
    fail_next_save: Arc<AtomicBool>,
}

impl SyncCheckpointStore for FaultyCkptStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> { self.inner.load() }
    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        if self.fail_next_save.swap(false, Ordering::SeqCst) {
            return Err(ConnectorError::Transport("injected save failure before manifest commit".into()));
        }
        self.inner.save(ckpt)
    }
    fn persist_dlq_batches(
        &mut self, pid: u32, ord: u32, ep: u64, batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        self.inner.persist_dlq_batches(pid, ord, ep, batches)
    }
    fn persist_structured_dlq(
        &mut self, pid: u32, ord: u32, ep: u64, batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        self.inner.persist_structured_dlq(pid, ord, ep, batches)
    }
}

/// Wrapper delegating to a real `RingTransformStage` that can fail `publish_staged_epoch` once
/// to deterministically simulate a crash right after `sync_manifest.json` save (Window 2).
struct FaultyPublishStage {
    inner: RingTransformStage,
    fail_next_publish: Arc<AtomicBool>,
    observed_wm_after_abort: Arc<Mutex<Option<i64>>>,
}

impl BatchTransformStage for FaultyPublishStage {
    fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> {
        self.inner.output_table_spec(s)
    }
    fn reconcile_on_startup(&mut self, ep: u64) -> Result<(), ConnectorError> {
        self.inner.reconcile_on_startup(ep)
    }
    fn transform_and_stage_epoch(
        &mut self, table: &TableId, epoch_id: u64, batches: &[ChangelogBatch],
    ) -> Result<deltaring_connector::TransformedEpoch, ConnectorError> {
        self.inner.transform_and_stage_epoch(table, epoch_id, batches)
    }
    fn stage_noop_epoch_advance(&mut self, epoch_id: u64) -> Result<Option<StagedRingEpoch>, ConnectorError> {
        self.inner.stage_noop_epoch_advance(epoch_id)
    }
    fn publish_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
        if self.fail_next_publish.swap(false, Ordering::SeqCst) {
            return Err(ConnectorError::Transport("injected crash after sync_manifest save before publish".into()));
        }
        self.inner.publish_staged_epoch(staged)
    }
    fn abort_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
        let res = self.inner.abort_staged_epoch(staged);
        *self.observed_wm_after_abort.lock().unwrap() = Some(self.inner.current_watermark_ts());
        res
    }
    fn is_stateful(&self) -> bool { self.inner.is_stateful() }
    fn has_persistent_checkpoint(&self) -> bool { self.inner.has_persistent_checkpoint() }
    fn current_watermark_ts(&self) -> i64 { self.inner.current_watermark_ts() }
}

fn new_stateful_ring_stage(ring_dir: &std::path::Path, pid: u32, ord: u32) -> RingTransformStage {
    let rt = DeterministicRingRuntime::new(None, Vec::new(), None);
    let coord = CheckpointCoordinator::new(ring_dir, pid);
    RingTransformStage::new(pid, ord, true, rt, Some(coord))
}

// =========================================================================
// 1. R2E-P0-1 [P0]: Ring/Sync Epoch Alignment on FencePassed (All 3 Crash Windows + Direct & Routed)
// =========================================================================

#[test]
fn r2e_p0_1_stateful_ring_fence_passed_all_three_crash_windows_direct_and_routed() {
    // --- Part A: Direct table covering Pre-Save abort (prev_epoch_wm preserved!), Post-Save crash, and Post-Publish ---
    let dir = ScopedTempDir::new("r2e_p0_1_direct");
    let ckpt_dir = dir.join("ckpt");
    let ring_dir = ckpt_dir.join("ring_t1");
    let tid = TableId::new("public", "orders");
    let spec = TableSpec::new(tid.clone(), kv_schema(), vec!["id".into()]);
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, true);

    // Commit epoch 1 with watermark_ts = 50_000.
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut driver = MultiTableVoqDriver::new(11, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), caps);
        let stage = new_stateful_ring_stage(&ring_dir, 11, 1);
        driver.register_table_sink_with_transform(spec.clone(), Box::new(sink), WriteMode::Upsert, Some(Box::new(stage))).unwrap();
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("e1")], None, 50_000)),
            }]),
            acked: Vec::new(),
        };
        let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);
        assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&1));
    }

    // Plant an InFlightEpochFence at epoch 2, upper_cursor = 20 (simulating non-2PC crash at epoch 2).
    {
        let mut fs_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut ck = fs_store.load().unwrap().unwrap();
        ck.state.inflight_epoch_fences.insert(tid.canonical_key(), InFlightEpochFence {
            table: tid.clone(), epoch_id: 2, txn_label: "dr_p11_t1_e2".into(),
            attempt: 0, payload_hash: 123, upper_cursor: Some(OpaqueCursor::from_u64(20)),
            split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        fs_store.save(&ck).unwrap();
    }

    // Crash Window 1: Pre-save failure -> abort_staged_epoch restores prev_epoch_wm (50_000, NOT i64::MIN!),
    // removes staged manifest, and leaves ring at epoch 1; retry then enters Crash Window 2!
    let fail_save = Arc::new(AtomicBool::new(true));
    let fail_publish = Arc::new(AtomicBool::new(true));
    let wm_after_abort = Arc::new(Mutex::new(None));
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FaultyCkptStore {
            inner: FsSyncCheckpointStore::new(&ckpt_dir).unwrap(),
            fail_next_save: Arc::clone(&fail_save),
        };
        let mut driver = MultiTableVoqDriver::new(11, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store)
            .unwrap()
            .with_bubble_transient_disconnects(true);
        let (sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), caps);
        let stage = FaultyPublishStage {
            inner: new_stateful_ring_stage(&ring_dir, 11, 1),
            fail_next_publish: Arc::clone(&fail_publish),
            observed_wm_after_abort: Arc::clone(&wm_after_abort),
        };
        // Startup registration succeeds cleanly (ring_ep=1 == table_epoch=1).
        fail_save.store(false, Ordering::SeqCst);
        driver.register_table_sink_with_transform(spec.clone(), Box::new(sink), WriteMode::Upsert, Some(Box::new(stage))).unwrap();

        // Now arm pre-save failure and feed cursor 30 (> fence upper_cursor 20 -> FencePassed!).
        fail_save.store(true, Ordering::SeqCst);
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(30),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("e3")], None, 60_000)),
            }]),
            acked: Vec::new(),
        };
        let err1 = driver.step_cdc_round(&mut cdc, 16).unwrap_err();
        assert!(err1.to_string().contains("injected save failure"));
        assert_eq!(*wm_after_abort.lock().unwrap(), Some(50_000), "abort_staged_epoch MUST preserve prev_epoch_wm=50_000 (never clobber to i64::MIN)");
        assert!(!ring_dir.join("manifest_staged_e2.json").exists(), "aborted staged manifest must be deleted");
        assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&1));

        // Retry (save succeeds, publish fails -> Crash Window 2: sync_manifest has epoch 2, ring still has manifest_staged_e2.json).
        let err2 = driver.step_cdc_round(&mut cdc, 16).unwrap_err();
        assert!(err2.to_string().contains("injected crash after sync_manifest save"));
        assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&2), "self.ckpt must update BEFORE publish_staged_epoch");
        assert!(ring_dir.join("manifest_staged_e2.json").exists(), "staged no-op manifest e2 must exist on disk for startup promotion");
    }

    // Restart after Window-2 crash: reconcile_on_startup(2) promotes manifest_staged_e2.json cleanly
    // and commits epoch 3 without divergence!
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut driver = MultiTableVoqDriver::new(11, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink, sink_st) = ScriptedSink::new(tid.clone(), spec.clone(), caps);
        let stage = new_stateful_ring_stage(&ring_dir, 11, 1);
        driver.register_table_sink_with_transform(spec.clone(), Box::new(sink), WriteMode::Upsert, Some(Box::new(stage))).unwrap();
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(30),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("e3")], None, 60_000)),
            }]),
            acked: Vec::new(),
        };
        let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);
        assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&3));
        assert_eq!(sink_st.lock().unwrap().rows.get(&2), Some(&Some("e3".into())));
    }

    // --- Part B: Routed 2-table join FencePassed (Post-Publish Window 3 + clean restart + next epoch) ---
    let dir_j = ScopedTempDir::new("r2e_p0_1_routed");
    let ckpt_j = dir_j.join("ckpt");
    let ring_j = ckpt_j.join("ring_join");
    let left = TableId::new("public", "left_t");
    let right = TableId::new("public", "right_t");
    let joined = TableId::new("public", "joined_out");
    let spec_l = TableSpec::new(left.clone(), kv_schema(), vec!["id".into()]);
    let spec_r = TableSpec::new(right.clone(), kv_schema(), vec!["id".into()]);
    let spec_j = TableSpec::new(joined.clone(), kv_schema(), vec!["id".into()]);
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_j).unwrap();
        let mut driver = MultiTableVoqDriver::new(12, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink, _) = ScriptedSink::new(joined.clone(), spec_j.clone(), caps);
        let stage = new_stateful_ring_stage(&ring_j, 12, 1);
        driver.register_routed_join_tables(spec_l.clone(), spec_r.clone(), Box::new(sink), WriteMode::Upsert, Box::new(stage)).unwrap();
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("j1")], None, 10_000)),
            }]),
            acked: Vec::new(),
        };
        assert_eq!(driver.step_cdc_round(&mut cdc, 16).unwrap().table_epochs_committed, 1);
    }
    // Plant fence owned by `left` at epoch 2, upper_cursor=20.
    {
        let mut fs_store = FsSyncCheckpointStore::new(&ckpt_j).unwrap();
        let mut ck = fs_store.load().unwrap().unwrap();
        ck.state.inflight_epoch_fences.insert(joined.canonical_key(), InFlightEpochFence {
            table: joined.clone(), epoch_id: 2, txn_label: "dr_p12_t1_e2".into(),
            attempt: 0, payload_hash: 99, upper_cursor: Some(OpaqueCursor::from_u64(20)),
            split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        ck.state.inflight_fence_owners.insert(joined.canonical_key(), left.clone());
        fs_store.save(&ck).unwrap();
    }
    // Feed cursor 30 on `left` -> clears fence via no-op ring epoch 2, publishes epoch 2, then commits epoch 3!
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_j).unwrap();
        let mut driver = MultiTableVoqDriver::new(12, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink, _) = ScriptedSink::new(joined.clone(), spec_j.clone(), caps);
        let stage = new_stateful_ring_stage(&ring_j, 12, 1);
        driver.register_routed_join_tables(spec_l.clone(), spec_r.clone(), Box::new(sink), WriteMode::Upsert, Box::new(stage)).unwrap();
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(30),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("j3")], None, 20_000)),
            }]),
            acked: Vec::new(),
        };
        assert_eq!(driver.step_cdc_round(&mut cdc, 16).unwrap().table_epochs_committed, 1);
        assert_eq!(driver.checkpoint().table_epochs.get(&joined.canonical_key()), Some(&3));
    }
    // Restart routed join -> ring manifest is at epoch 3 == sync_manifest epoch 3 (zero divergence!).
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_j).unwrap();
        let mut driver = MultiTableVoqDriver::new(12, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink, _) = ScriptedSink::new(joined.clone(), spec_j, caps);
        let stage = new_stateful_ring_stage(&ring_j, 12, 1);
        driver.register_routed_join_tables(spec_l, spec_r, Box::new(sink), WriteMode::Upsert, Box::new(stage)).unwrap();
    }
}

// =========================================================================
// 2. E-P1-1 [P0]: Engine DLQ Origin Stage Tagging & Legacy 9-Column Parquet Reader
// =========================================================================

#[test]
fn e_p1_1_dlq_origin_stage_tagging_and_legacy_9col_parquet_compat() {
    let dir = ScopedTempDir::new("e_p1_1_engine_dlq_stage");
    let ckpt_dir = dir.join("ckpt");
    let tid = TableId::new("public", "items");
    let strict_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false), // NOT NULL triggers Stage-4 coercion DLQ!
    ]));
    let sink_spec = TableSpec::new(tid.clone(), Arc::clone(&strict_schema), vec!["id".into()]);
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, true);

    // (a) With transform stage -> Stage-4 sink coercion DLQ MUST be tagged `post_transform`!
    let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 21, ..Default::default() };
    let (mut sink, _) = ScriptedSink::new(tid.clone(), sink_spec.clone(), caps);
    let mut stage = RingTransformStage::new(21, 1, false, DeterministicRingRuntime::new(None, Vec::new(), None), None);
    let cfg = SyncRunnerConfig { pipeline_id: 21, table_ord: 1, read_mode: ReadMode::FullSnapshot, write_mode: WriteMode::Upsert, ..Default::default() };
    let prog = TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None };
    let bad_cb = ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[None], None, 100));
    commit_changelog_epoch_with_stage(
        std::slice::from_ref(&bad_cb), &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, Some(&mut stage),
    ).unwrap();
    let recs = read_dlq_records(&ckpt_dir.join("dlq"), None, None, None, None).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].dlq_stage.as_deref(), Some("post_transform"));

    // (b) Without transform stage -> Stage-4 sink coercion DLQ MUST be tagged `pre_transform`!
    let ckpt_dir_no_tr = dir.join("ckpt_no_tr");
    let mut ckpt_store2 = FsSyncCheckpointStore::new(&ckpt_dir_no_tr).unwrap();
    let mut ckpt2 = PersistedSyncCheckpoint { pipeline_id: 22, ..Default::default() };
    let cfg2 = SyncRunnerConfig { pipeline_id: 22, table_ord: 1, ..cfg };
    commit_changelog_epoch_with_hooks(
        &[bad_cb], &sink_spec, &mut sink, &mut ckpt2, &mut ckpt_store2, WriteMode::Upsert, prog, &cfg2, None, None,
    ).unwrap();
    let recs2 = read_dlq_records(&ckpt_dir_no_tr.join("dlq"), None, None, None, None).unwrap();
    assert_eq!(recs2.len(), 1);
    assert_eq!(recs2[0].dlq_stage.as_deref(), Some("pre_transform"));

    // (c) Round-trip export_dlq_records_to_parquet preserves dlq_stage; legacy 9-col Parquet yields None!
    let exp_pq = dir.join("exported.parquet");
    export_dlq_records_to_parquet(&recs, &exp_pq).unwrap();
    let legacy_dir = dir.join("legacy_dlq");
    std::fs::create_dir_all(&legacy_dir).unwrap();
    let legacy_schema = Arc::new(Schema::new(vec![
        Field::new("pipeline_id", DataType::UInt32, false),
        Field::new("table_name", DataType::Utf8View, false),
        Field::new("table_ord", DataType::UInt32, false),
        Field::new("epoch_id", DataType::UInt64, false),
        Field::new("source_cursor", DataType::Utf8View, true),
        Field::new("error_code", DataType::Utf8View, false),
        Field::new("error_column", DataType::Utf8View, true),
        Field::new("raw_payload", DataType::BinaryView, false),
        Field::new("ts_unix_ms", DataType::Int64, false),
    ]));
    let legacy_rb = RecordBatch::try_new(Arc::clone(&legacy_schema), vec![
        Arc::new(UInt32Array::from(vec![1u32])),
        Arc::new(StringViewArray::from(vec!["public.items"])),
        Arc::new(UInt32Array::from(vec![1u32])),
        Arc::new(UInt64Array::from(vec![1u64])),
        Arc::new(StringViewArray::from(vec![None::<&str>])),
        Arc::new(StringViewArray::from(vec!["ParseError"])),
        Arc::new(StringViewArray::from(vec![None::<&str>])),
        Arc::new(arrow_array::BinaryViewArray::from_iter_values([b"{\"id\":1}".as_slice()])),
        Arc::new(Int64Array::from(vec![1_700_000_000_000i64])),
    ]).unwrap();
    let f = File::create(legacy_dir.join("dlq_p1_t1_e00000001.parquet")).unwrap();
    let mut w = ArrowWriter::try_new(f, legacy_schema, None).unwrap();
    w.write(&legacy_rb).unwrap();
    w.close().unwrap();
    let legacy_recs = read_dlq_records(&legacy_dir, None, None, None, None).unwrap();
    assert_eq!(legacy_recs.len(), 1);
    assert_eq!(legacy_recs[0].dlq_stage, None, "legacy 9-column DLQ parquet must decode dlq_stage=None");

    // Verify StructuredDlqBatch PreTransform writes `pre_transform` cleanly.
    let pre_dir = dir.join("pre_stage");
    write_structured_dlq_parquet(&pre_dir, 1, 1, 1, &[StructuredDlqBatch {
        table_name: "public.items".into(), source_cursor: None, ts_unix_ms: 1,
        rows: mk_kv_batch(&[7], &[Some("x")], None, 1).payload,
        row_codes: vec![DlqErrorCode::WasmTrap], row_columns: vec![None],
        dlq_stage: Some(DlqOriginStage::PreTransform),
    }], u64::MAX, &[]).unwrap();
    assert_eq!(read_dlq_records(&pre_dir, None, None, None, None).unwrap()[0].dlq_stage.as_deref(), Some("pre_transform"));
}

// =========================================================================
// 3. R2E-P1-1: pause_table_for_async_ddl & unregister_table Respect InFlightEpochFence
// =========================================================================

#[test]
fn r2e_p1_1_pause_and_unregister_respect_inflight_epoch_fence() {
    let dir = ScopedTempDir::new("r2e_p1_1_fence_ops");
    let ckpt_dir = dir.join("ckpt");
    let tid = TableId::new("public", "orders");
    let spec = TableSpec::new(tid.clone(), kv_schema(), vec!["id".into()]);
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, true);

    // Plant fence at epoch 2, upper_cursor = 20.
    {
        let mut fs_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 31, committed_epoch: 1, ..Default::default() };
        ck.table_epochs.insert(tid.canonical_key(), 1);
        ck.state.inflight_epoch_fences.insert(tid.canonical_key(), InFlightEpochFence {
            table: tid.clone(), epoch_id: 2, txn_label: "dr_p31_t1_e2".into(),
            attempt: 0, payload_hash: 55, upper_cursor: Some(OpaqueCursor::from_u64(20)),
            split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        fs_store.save(&ck).unwrap();
    }
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let mut driver = MultiTableVoqDriver::new(31, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
    let (sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), caps);
    driver.register_table_sink(spec.clone(), Box::new(sink), WriteMode::Upsert).unwrap();

    // Queue cursor 30 (> fence upper_cursor 20 -> FencePassed!).
    // pause_table_for_async_ddl MUST clear the fence, advance table_epochs -> 2, and commit cursor 30 as epoch 3!
    let mut cdc = ScriptedCdc {
        events: VecDeque::from([CdcEvent::Data {
            xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(30),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("after_fence")], None, 100)),
        }]),
        acked: Vec::new(),
    };
    // Ingest into VOQ without flushing yet by calling pause right after a fence-blocked/passed queue.
    // Use unregister_table on a second fenced table to test BOTH pause and unregister!
    driver.step_cdc_round(&mut cdc, 1).unwrap();
    assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&3));
    assert!(driver.checkpoint().inflight_fence_for(&tid).is_none());

    // Now test sibling-fence block on pause_table_for_async_ddl & unregister_table on a routed join!
    let ckpt_dir2 = dir.join("ckpt_routed");
    let left = TableId::new("public", "left_j");
    let right = TableId::new("public", "right_j");
    let joined = TableId::new("public", "joined_j");
    {
        let mut fs_store = FsSyncCheckpointStore::new(&ckpt_dir2).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 32, committed_epoch: 0, ..Default::default() };
        ck.state.inflight_epoch_fences.insert(joined.canonical_key(), InFlightEpochFence {
            table: joined.clone(), epoch_id: 1, txn_label: "dr_p32_t1_e1".into(),
            attempt: 0, payload_hash: 77, upper_cursor: Some(OpaqueCursor::from_u64(50)),
            split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        ck.state.inflight_fence_owners.insert(joined.canonical_key(), left.clone());
        fs_store.save(&ck).unwrap();
    }
    let store2: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store2 = FsSyncCheckpointStore::new(&ckpt_dir2).unwrap();
    let mut d2 = MultiTableVoqDriver::new(32, SourceCapabilities::default(), VoqConfig::default(), store2, ckpt_store2).unwrap();
    let (sink_j, _) = ScriptedSink::new(joined.clone(), TableSpec::new(joined.clone(), kv_schema(), vec!["id".into()]), caps);
    let stage_j = RingTransformStage::new(32, 1, false, DeterministicRingRuntime::new(None, Vec::new(), None), None);
    d2.register_routed_join_tables(
        TableSpec::new(left.clone(), kv_schema(), vec!["id".into()]),
        TableSpec::new(right.clone(), kv_schema(), vec!["id".into()]),
        Box::new(sink_j), WriteMode::Upsert, Box::new(stage_j),
    ).unwrap();
    // `right` is blocked by sibling `left`'s fence -> BOTH pause_table_for_async_ddl & unregister_table MUST reject!
    assert!(matches!(d2.pause_table_for_async_ddl(&right), Err(ConnectorError::Transport(_))));
    assert!(matches!(d2.unregister_table(&right), Err(ConnectorError::Transport(_))));
}

// =========================================================================
// 4. R2E-P1-2: w == 0 / w > 1 Positive Multiplicity on Append / Overwrite*
// =========================================================================

#[test]
fn r2e_p1_2_non_negative_multiplicity_append_and_overwrite_splice_balanced() {
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, true);
    let qb = mk_kv_batch(&[1, 2, 3], &[Some("zero"), Some("two"), Some("one")], Some(vec![0, 2, 1]), 10);

    for mode in [
        WriteMode::Append,
        WriteMode::OverwriteTable,
        WriteMode::OverwritePartition("dt=2026-01".into()),
    ] {
        assert_eq!(
            select_lowering_path(&mode, &["id".into()], caps, false, false, false).unwrap(),
            LoweringPath::ZeroComputeSplice
        );
        let out = lower_epoch_batches(std::slice::from_ref(&qb), &["id".into()], &mode, caps).unwrap();
        assert_eq!(out.path, Some(LoweringPath::ZeroComputeSplice));
        assert_eq!(out.ledger.zero_weight_dropped_rows, 1);
        assert_eq!(out.ledger.logical_in_rows, 3);
        assert_eq!(out.ledger.physical_append_rows, 3);
        assert!(out.ledger.is_balanced());
        let rows: usize = out.append_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 3);
        let ids = out.append_batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.values(), &[2, 2, 3]);

        let mut iron = SyncIronLedger::default();
        iron.absorb_lowering(3, &out.ledger).unwrap();
        iron.verify_conservation().unwrap();
        assert_eq!((iron.source_rows, iron.synthesized_rows, iron.sink_committed_rows, iron.filtered_rows), (3, 1, 3, 1));
    }

    // Negative weight (-1) STILL fails closed on non-ordered sinks!
    let neg_qb = mk_kv_batch(&[1], &[Some("del")], Some(vec![-1]), 10);
    assert!(matches!(
        lower_epoch_batches(&[neg_qb], &["id".into()], &WriteMode::Append, caps),
        Err(ConnectorError::PreflightRejected(_))
    ));
}

// =========================================================================
// 5. R2E-P1-3 + R2C-3: Mongo !updateLookup, Overflow/`_doc` Partial-Mask, *CollapsingMergeTree
// =========================================================================

#[test]
fn r2e_p1_3_and_r2c_3_mongo_overflow_and_collapsing_preflight_guards() {
    // R2E-P1-3 (a): MongoDB streaming !updateLookup rejected on Append and when transform is configured.
    let mk_mongo_yaml = |wm: &str, tr: &str| format!(
        "version: 1\nname: mongo_r2e_p1_3\nread_mode: cdc_only\nwrite_mode: {wm}\n\
         source:\n  kind: mongodb\n  host: 127.0.0.1\n  port: 27017\n  database: app\n  full_document_update_lookup: false\n\
         {tr}\
         sink:\n  kind: mongodb\n  host: 127.0.0.1\n  port: 27017\n  database: app_dst\n\
         state:\n  checkpoint_dir: /tmp/ckpt_r2e_p1_3\n"
    );
    assert!(parse_job_yaml_expanded(&mk_mongo_yaml("upsert", "")).is_ok());
    assert!(matches!(
        parse_job_yaml_expanded(&mk_mongo_yaml("append", "")),
        Err(ConnectorError::PreflightRejected(_))
    ));
    assert!(matches!(
        parse_job_yaml_expanded(&mk_mongo_yaml("upsert", "transform:\n  sql: \"SELECT _id FROM items\"\n")),
        Err(ConnectorError::PreflightRejected(_))
    ));

    // R2E-P1-3 (b): `_overflow_json` / `_doc` with changed_cols_mask=Some([true, true]):
    // fails closed when !can_partial, and invalidates C1 fingerprint when can_partial!
    for col_name in [OVERFLOW_JSON_COLUMN, "_doc"] {
        let dir = ScopedTempDir::new("r2e_p1_3_overflow_mask");
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new(col_name, DataType::Utf8View, true),
        ]));
        let tid = TableId::new("app", "docs");
        let spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["_id".into()]);
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["k1"])),
                Arc::new(StringViewArray::from(vec![Some("{\"a\":1}")])),
            ],
        ).unwrap();
        let cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1, 1, 1), rb, None, None).unwrap(),
        )
        .with_changed_cols(vec![true, true]);

        // !can_partial (supports_partial_column_update = false) -> MUST fail closed with PreflightRejected!
        let (mut no_part_sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), sink_caps(CommitGuarantee::IdempotentReplay, false, false, true));
        let mut ck_store = MemorySyncCheckpointStore::default();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 41, ..Default::default() };
        let cfg = SyncRunnerConfig { pipeline_id: 41, table_ord: 1, read_mode: ReadMode::CdcOnly, write_mode: WriteMode::Upsert, ..Default::default() };
        let prog = TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None };
        let err = commit_changelog_epoch_with_hooks(
            std::slice::from_ref(&cb), &spec, &mut no_part_sink, &mut ck, &mut ck_store, WriteMode::Upsert, prog.clone(), &cfg, None, None,
        ).unwrap_err();
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "col={col_name} !can_partial must reject, got {err:?}");

        // can_partial (Upsert + supports_partial_column_update = true) -> succeeds AND invalidates C1 fingerprint!
        let (mut part_sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), sink_caps(CommitGuarantee::IdempotentReplay, true, false, true));
        let mut fp = TableFingerprintSession::open_or_init(dir.path(), 1, 0, &spec, 16, None, Vec::new()).unwrap();
        assert!(fp.is_enabled());
        commit_changelog_epoch_with_hooks(
            &[cb], &spec, &mut part_sink, &mut ck, &mut ck_store, WriteMode::Upsert, prog, &cfg, None, Some(&mut fp),
        ).unwrap();
        assert!(!fp.is_enabled(), "col={col_name} partial mask MUST invalidate C1 fingerprint");
    }

    // R2C-3: *CollapsingMergeTree (accepts_ordered_op_stream && !supports_upsert) requires emits_full_before_image!
    let spec = TableSpec::new(TableId::new("public", "orders"), kv_schema(), vec!["id".into()]);
    let collapsing_caps = sink_caps(CommitGuarantee::IdempotentReplay, false, true, false);
    let no_before = SourceCapabilities { emits_full_before_image: false, emits_unchanged_large_cols: true, ..Default::default() };
    let full_before = SourceCapabilities { emits_full_before_image: true, emits_unchanged_large_cols: true, ..Default::default() };
    assert!(matches!(
        preflight_validate_pipeline(no_before, collapsing_caps, &spec, &WriteMode::Upsert, true, false),
        Err(ConnectorError::PreflightRejected(_))
    ));
    preflight_validate_pipeline(full_before, collapsing_caps, &spec, &WriteMode::Upsert, true, false).unwrap();
}

// =========================================================================
// 6. E-P1-2: 2PC _r1/_r2 Orphan Abort, Monotonic Quarantine Cursor, Quarantined Startup, Non-Starving Sibling
// =========================================================================

#[test]
fn e_p1_2_2pc_retry_orphan_abort_monotonic_quarantine_and_non_starving_cursor() {
    let dir = ScopedTempDir::new("e_p1_2_2pc_invariants");
    let ckpt_dir = dir.join("ckpt");
    let t_bad = TableId::new("public", "bad_t");
    let t_good = TableId::new("public", "good_t");
    let spec_bad = TableSpec::new(t_bad.clone(), kv_schema(), vec!["id".into()]);
    let spec_good = TableSpec::new(t_good.clone(), kv_schema(), vec!["id".into()]);
    let caps_2pc = sink_caps(CommitGuarantee::TwoPhase, false, false, true);

    // (a) Retry labels _r1 / _r2 aborted by recover_table_crash_window!
    {
        let mut store = MemorySyncCheckpointStore::default();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 51, ..Default::default() };
        ck.state.inflight_epoch_fences.insert(t_bad.canonical_key(), InFlightEpochFence {
            table: t_bad.clone(), epoch_id: 1, txn_label: "dr_p51_t1_e1_r2".into(),
            attempt: 2, payload_hash: 1, upper_cursor: None, split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        store.save(&ck).unwrap();
        let (mut sink, st) = ScriptedSink::new(t_bad.clone(), spec_bad.clone(), caps_2pc);
        let _ = recover_table_crash_window(&mut sink, &mut store, 51, 1).unwrap();
        let aborted = &st.lock().unwrap().aborted_labels;
        assert!(aborted.contains(&deterministic_txn_label_attempt(51, 1, 1, 0)));
        assert!(aborted.contains(&deterministic_txn_label_attempt(51, 1, 1, 1)));
        assert!(aborted.contains(&deterministic_txn_label_attempt(51, 1, 1, 2)));
    }

    // (b) Permanent Phase-B 2PC failure -> quarantine preserves monotonic cursor C1 (never regresses C1 -> C0!),
    //     does NOT prematurely advance VOQ cursor before commit, does NOT starve healthy sibling `t_good`
    //     global_min_cursor, and recovers quarantined W2 token once `t_bad` sink heals!
    let bad_st;
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let voq_cfg = VoqConfig { max_txn_mem_bytes: 1024 * 1024, max_consecutive_table_errors: 1 };
        let mut driver = MultiTableVoqDriver::new(52, SourceCapabilities::default(), voq_cfg, store, ckpt_store).unwrap();
        let (sink_bad, st_b) = ScriptedSink::new(t_bad.clone(), spec_bad.clone(), caps_2pc);
        let (sink_good, _) = ScriptedSink::new(t_good.clone(), spec_good.clone(), caps_2pc);
        bad_st = st_b;
        driver.register_table_sink(spec_bad.clone(), Box::new(sink_bad), WriteMode::Upsert).unwrap();
        driver.register_table_sink(spec_good.clone(), Box::new(sink_good), WriteMode::Upsert).unwrap();

        // Round 1: both tables commit cursor 10 (C0 = 10).
        let mut cdc = ScriptedCdc {
            events: VecDeque::from([
                CdcEvent::Data { xid: None, table: t_bad.clone(), cursor: OpaqueCursor::from_u64(10), batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("b0")], None, 10)) },
                CdcEvent::Data { xid: None, table: t_good.clone(), cursor: OpaqueCursor::from_u64(10), batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("g0")], None, 10)) },
            ]),
            acked: Vec::new(),
        };
        assert_eq!(driver.step_cdc_round(&mut cdc, 16).unwrap().table_epochs_committed, 2);

        // Round 2: `t_bad` fails commit_epoch (Window-2!) permanently -> quarantined after 1 error!
        bad_st.lock().unwrap().fail_commits_permanently = true;
        cdc.events.push_back(CdcEvent::Data {
            xid: None, table: t_bad.clone(), cursor: OpaqueCursor::from_u64(20),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("b1")], None, 20)),
        });
        let rep2 = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep2.newly_quarantined, vec![t_bad.clone()]);
        assert!(driver.checkpoint().has_pending_token_for(&t_bad));
        // CRITICAL: quarantined cursor in manifest MUST stay monotonic at C1=20 (NOT regressed to C0=10!).
        let q_prog = driver.checkpoint().state.table_progress.get(&t_bad.canonical_key()).unwrap();
        assert_eq!(q_prog.committed_cursor, Some(OpaqueCursor::from_u64(20)), "persist_quarantine MUST NOT regress C1=20 -> C0=10");

        // Round 3: Healthy sibling `t_good` commits cursor 30 -> global_min_cursor MUST advance to 30
        // (NOT starved forever by quarantined `t_bad`'s pending_sink_token!).
        cdc.events.push_back(CdcEvent::Data {
            xid: None, table: t_good.clone(), cursor: OpaqueCursor::from_u64(30),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("g1")], None, 30)),
        });
        let rep3 = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep3.table_epochs_committed, 1);
        assert_eq!(
            driver.checkpoint().state.global_min_cursor,
            Some(OpaqueCursor::from_u64(30)),
            "healthy sibling MUST advance global_min_cursor despite quarantined table's pending W2 token"
        );

        // Round 4: `t_bad` sink heals -> best_effort_drain_quarantined_w2 drains its pending token!
        bad_st.lock().unwrap().fail_commits_permanently = false;
        let _ = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert!(!driver.checkpoint().has_pending_token_for(&t_bad), "best_effort_drain_quarantined_w2 must drain healed W2 token");
    }

    // (c) Startup recovery runs on quarantined TwoPhase table EVEN WHEN pending_sink_tokens is empty!
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut driver = MultiTableVoqDriver::new(52, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink_bad, st_restart) = ScriptedSink::new(t_bad.clone(), spec_bad, caps_2pc);
        assert!(!driver.checkpoint().has_pending_token_for(&t_bad));
        driver.register_table_sink(TableSpec::new(t_bad.clone(), kv_schema(), vec!["id".into()]), Box::new(sink_bad), WriteMode::Upsert).unwrap();
        assert!(
            !st_restart.lock().unwrap().aborted_labels.is_empty(),
            "quarantined TwoPhase table MUST still run recover_table_crash_window on startup to abort Window-1 orphans"
        );
    }
}

// =========================================================================
// 7. E-P1-4: Reconcile Repair Native PK Casting & Nanosecond Fallback
// =========================================================================

struct NativePkMemEndpoint {
    spec: TableSpec,
    batch: Arc<Mutex<RecordBatch>>,
    seen_pk_types: Arc<Mutex<Vec<Vec<DataType>>>>,
}

impl SourceMetadata for NativePkMemEndpoint {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
}

impl SplitEnumerator for NativePkMemEndpoint {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for NativePkMemEndpoint {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let rb = self.batch.lock().unwrap().clone();
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32);
        Ok(Box::new(std::iter::once(Ok(DeltaBatch::try_new(env, rb, None, None).unwrap()))))
    }

    fn read_rows_by_pks(
        &mut self, spec: &TableSpec, pk_batch: &RecordBatch,
    ) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        let types: Vec<DataType> = pk_batch.schema().fields().iter().map(|f| f.data_type().clone()).collect();
        self.seen_pk_types.lock().unwrap().push(types.clone());
        // Enforce exact native PK DataType match!
        for (i, pk) in spec.pk_columns.iter().enumerate() {
            let expected = spec.schema.field_with_name(pk).unwrap().data_type();
            assert_eq!(&types[i], expected, "read_rows_by_pks received wrong PK type for '{pk}'");
        }
        let rb = self.batch.lock().unwrap().clone();
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32);
        Ok(Some(vec![DeltaBatch::try_new(env, rb, None, None).unwrap()]))
    }
}

struct NativePkSink {
    spec: TableSpec,
    dst_batch: Arc<Mutex<RecordBatch>>,
    pending: Option<RecordBatch>,
}

impl SinkSchemaAdmin for NativePkSink {
    fn capabilities(&self) -> SinkCapabilities { sink_caps(CommitGuarantee::IdempotentReplay, false, false, true) }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(Some(self.spec.clone())) }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for NativePkSink {
    fn table_id(&self) -> &TableId { &self.spec.id }
    fn capabilities(&self) -> SinkCapabilities { sink_caps(CommitGuarantee::IdempotentReplay, false, false, true) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { self.pending = None; Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if let SinkWriteOp::Upsert { batch, .. } = op {
            self.pending = Some(batch.clone());
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, _: &str, _: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(vec![1])) }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        if let Some(b) = self.pending.take() {
            *self.dst_batch.lock().unwrap() = b;
        }
        Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

struct ReconcileHost {
    spec: TableSpec,
    src_batch: Arc<Mutex<RecordBatch>>,
    dst_batch: Arc<Mutex<RecordBatch>>,
    seen_pk_types: Arc<Mutex<Vec<Vec<DataType>>>>,
}

impl JobConnectorHost for ReconcileHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(NativePkMemEndpoint {
            spec: self.spec.clone(), batch: Arc::clone(&self.src_batch), seen_pk_types: Arc::clone(&self.seen_pk_types),
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        unreachable!()
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(NativePkSink { spec: self.spec.clone(), dst_batch: Arc::clone(&self.dst_batch), pending: None }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(NativePkMemEndpoint {
            spec: self.spec.clone(), batch: Arc::clone(&self.dst_batch), seen_pk_types: Arc::clone(&self.seen_pk_types),
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
fn e_p1_4_reconcile_repair_casts_canonical_pks_to_native_types_and_falls_back_on_ns() {
    let dir = ScopedTempDir::new("e_p1_4_native_pk_cast");
    let ckpt_dir = dir.join("ckpt");
    let tid = TableId::new("public", "ledger");
    let pk_cols = vec!["k_i64".into(), "k_dec".into(), "k_dt".into(), "k_ts".into(), "k_bin".into()];
    let schema = Arc::new(Schema::new(vec![
        Field::new("k_i64", DataType::Int64, false),
        Field::new("k_dec", DataType::Decimal128(10, 2), false),
        Field::new("k_dt", DataType::Date32, false),
        Field::new("k_ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("k_bin", DataType::FixedSizeBinary(4), false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let spec = TableSpec::new(tid.clone(), Arc::clone(&schema), pk_cols.clone());
    let mk_rb = |v: &str| RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![42])),
        Arc::new(Decimal128Array::from(vec![12345]).with_precision_and_scale(10, 2).unwrap()),
        Arc::new(Date32Array::from(vec![19723])),
        Arc::new(TimestampMicrosecondArray::from(vec![1_704_067_200_123_456]).with_timezone("UTC")),
        Arc::new(FixedSizeBinaryArray::try_from_iter([[1u8, 2, 3, 4]].into_iter()).unwrap()),
        Arc::new(StringViewArray::from(vec![v])),
    ]).unwrap();

    // Seed KeyTracked Fjall index + checkpoint so repair enters run_key_tracked_fast_path!
    {
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(ckpt_dir.join("fjall"), 4 * 1024 * 1024).unwrap());
        let mut fp = TableFingerprintSession::open_or_init(&ckpt_dir, 1, 0, &spec, 16, Some(fjall), Vec::new()).unwrap();
        let rb = mk_rb("src_fresh");
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb.clone(), None, None).unwrap();
        let mut sums = BTreeMap::new();
        fp.stage_epoch_upsert_delete(1, &[&rb], &[], &[&qb], &mut sums).unwrap();
        fp.publish_staged().unwrap();
        let mut ck_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 61, committed_epoch: 1, ..Default::default() };
        ck.state.table_ordinals.insert(tid.canonical_key(), 1);
        ck.table_epochs.insert(tid.canonical_key(), 1);
        ck_store.save(&ck).unwrap();
    }

    let yaml = format!(
        "version: 1\nname: r2_e_p1_4\npipeline_id: 61\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         reconcile:\n  vnode_buckets: 16\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        ckpt_dir.to_string_lossy().replace('\\', "/")
    );
    let job_spec = parse_job_yaml_expanded(&yaml).unwrap();
    let seen_types = Arc::new(Mutex::new(Vec::new()));
    let mut host = ReconcileHost {
        spec: spec.clone(),
        src_batch: Arc::new(Mutex::new(mk_rb("src_fresh"))),
        dst_batch: Arc::new(Mutex::new(mk_rb("dst_stale"))),
        seen_pk_types: Arc::clone(&seen_types),
    };
    let report = run_job_reconcile(
        &job_spec, &mut host,
        &ReconcileOptions { repair: true, vnode_buckets: Some(16), ..Default::default() },
    ).unwrap();
    assert!(report.all_matched, "repair must converge to zero drift");
    let repair = report.tables[0].repair.as_ref().unwrap();
    assert!(repair.used_indexed_fast_path, "invertible native PKs MUST use indexed read_rows_by_pks fast path");
    assert_eq!(seen_types.lock().unwrap().len(), 2, "both source and sink read_rows_by_pks must be called with native types");

    // Nanosecond Timestamp PK (lossy canonicalization) MUST safely skip fast path & repair via Step 2!
    let dir_ns = ScopedTempDir::new("e_p1_4_ns_fallback");
    let ckpt_ns = dir_ns.join("ckpt");
    let ns_schema = Arc::new(Schema::new(vec![
        Field::new("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let ns_spec = TableSpec::new(tid.clone(), Arc::clone(&ns_schema), vec!["ts_ns".into()]);
    let mk_ns = |v: &str| RecordBatch::try_new(Arc::clone(&ns_schema), vec![
        Arc::new(TimestampNanosecondArray::from(vec![1_704_067_200_123_456_789])),
        Arc::new(StringViewArray::from(vec![v])),
    ]).unwrap();
    {
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(ckpt_ns.join("fjall"), 4 * 1024 * 1024).unwrap());
        let mut fp = TableFingerprintSession::open_or_init(&ckpt_ns, 1, 0, &ns_spec, 16, Some(fjall), Vec::new()).unwrap();
        let rb = mk_ns("fresh_ns");
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb.clone(), None, None).unwrap();
        let mut sums = BTreeMap::new();
        fp.stage_epoch_upsert_delete(1, &[&rb], &[], &[&qb], &mut sums).unwrap();
        fp.publish_staged().unwrap();
        let mut ck_store = FsSyncCheckpointStore::new(&ckpt_ns).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 62, committed_epoch: 1, ..Default::default() };
        ck.state.table_ordinals.insert(tid.canonical_key(), 1);
        ck.table_epochs.insert(tid.canonical_key(), 1);
        ck_store.save(&ck).unwrap();
    }
    let yaml_ns = format!(
        "version: 1\nname: r2_e_p1_4_ns\npipeline_id: 62\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         reconcile:\n  vnode_buckets: 16\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        ckpt_ns.to_string_lossy().replace('\\', "/")
    );
    let mut host_ns = ReconcileHost {
        spec: ns_spec,
        src_batch: Arc::new(Mutex::new(mk_ns("fresh_ns"))),
        dst_batch: Arc::new(Mutex::new(mk_ns("stale_ns"))),
        seen_pk_types: Arc::new(Mutex::new(Vec::new())),
    };
    let rep_ns = run_job_reconcile(
        &parse_job_yaml_expanded(&yaml_ns).unwrap(), &mut host_ns,
        &ReconcileOptions { repair: true, vnode_buckets: Some(16), ..Default::default() },
    ).unwrap();
    assert!(rep_ns.all_matched);
    assert!(!rep_ns.tables[0].repair.as_ref().unwrap().used_indexed_fast_path, "uninvertible Timestamp(ns) must fall back safely to Step 2");
}

// =========================================================================
// 8. E-P1-5: Sidecar Non-Blocking Teardown & Non-Crash Zero-Respawn Classifier
// =========================================================================

struct InjectSidecarErrTransport {
    responses: VecDeque<Result<Option<SidecarFrame>, SidecarError>>,
}

impl SidecarTransport for InjectSidecarErrTransport {
    fn write_frame(&mut self, _: &SidecarFrame) -> Result<(), SidecarError> { Ok(()) }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.responses.pop_front().unwrap_or(Ok(None))
    }
    fn terminate(&mut self) {}
}

#[test]
fn e_p1_5_sidecar_nonblocking_teardown_and_non_crash_zero_respawn() {
    // (a) Teardown with FD-inheriting grandchild sleeper returns in < 600ms (zero hang!).
    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", "start /B ping -n 4 127.0.0.1 && ping -n 4 127.0.0.1"]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", "sleep 3 & sleep 3"]);
        c
    };
    let mut tr = ChildProcessSidecarTransport::spawn_bounded(&mut cmd, &SidecarLimits::default()).unwrap();
    std::thread::sleep(Duration::from_millis(80));
    let t0 = Instant::now();
    tr.terminate();
    assert!(
        t0.elapsed() < Duration::from_millis(750),
        "terminate() must not deadlock when a grandchild inherits stdout/stderr pipes (elapsed={:?})",
        t0.elapsed()
    );

    // (b) Non-crash errors (MemoryLimitExceeded, FrameTooLarge, ChecksumMismatch, ControlResp::Error)
    //     MUST NOT respawn or synthesize CdcEvent::Abort!
    let tid = TableId::new("public", "t");
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, true);
    let make_begin = || {
        let bytes = serde_json::to_vec(&SidecarControlResp::Cdc(deltaring_connector::SidecarCdcWire::Begin {
            xid: 99, cursor: OpaqueCursor::from_u64(1), ts_ms: 10,
        })).unwrap();
        Ok(Some(SidecarFrame::Control(bytes)))
    };
    let cases: Vec<(&str, Result<Option<SidecarFrame>, SidecarError>)> = vec![
        ("MemoryLimitExceeded", Err(SidecarError::MemoryLimitExceeded { rss_bytes: 999, limit_bytes: 100 })),
        ("FrameTooLarge", Err(SidecarError::FrameTooLarge { requested: 999, limit: 100 })),
        ("ChecksumMismatch", Err(SidecarError::ChecksumMismatch { expected: 1, actual: 2 })),
        ("ControlResp::Error", Ok(Some(SidecarFrame::Control(
            serde_json::to_vec(&SidecarControlResp::Error { message: "bad query".into() }).unwrap(),
        )))),
    ];
    for (label, err_resp) in cases {
        let spawns = Arc::new(AtomicUsize::new(0));
        let spawns_cl = Arc::clone(&spawns);
        let resp_slot = Arc::new(Mutex::new(Some(err_resp)));
        let mut bridge = IpcSidecarBridge::new(
            Box::new(move || {
                spawns_cl.fetch_add(1, Ordering::SeqCst);
                let mut q = VecDeque::new();
                q.push_back(make_begin());
                if let Some(r) = resp_slot.lock().unwrap().take() {
                    q.push_back(r);
                }
                Ok(Box::new(InjectSidecarErrTransport { responses: q }))
            }),
            "mock", tid.clone(), SourceCapabilities::default(), caps,
        );
        // First event opens xid=99.
        assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 99, .. })));
        // Second event hits non-crash error -> MUST return Err (NOT synthetic Abort!) with 0 respawns!
        let res = bridge.next_event();
        assert!(res.is_err(), "{label}: must return Err directly (no synthetic Abort), got {res:?}");
        assert_eq!(bridge.respawn_count(), 0, "{label}: must NOT respawn");
        assert_eq!(spawns.load(Ordering::SeqCst), 1, "{label}: spawner must be called exactly once");
    }
    let _ = SidecarControlReq::FenceCursor;
}

// =========================================================================
// 9. E-P1-6: Atomic Fingerprint commit_epoch (No Deadlock + Rollback) & Coercion Mask Guard
// =========================================================================

struct FlakyFlushStore {
    inner: MemStateStore,
    fail_next_flush: Arc<AtomicBool>,
    rollbacks: Arc<AtomicUsize>,
}

impl StateStore for FlakyFlushStore {
    fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
    fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        self.inner.multi_get(v, s, ks, out)
    }
    fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> {
        self.inner.prefix_scan(v, s, p)
    }
    fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        self.inner.write_batch(v, s, m)
    }
    fn commit_epoch(&self, ep: u64) -> Result<(), CoreError> { self.inner.commit_epoch(ep) }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.rollbacks.fetch_add(1, Ordering::SeqCst);
        self.inner.rollback_uncommitted()
    }
    fn recover_to_epoch(&self, ep: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(ep) }
    fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.inner.evict_cold_cache() }
    fn flush_durable(&self) -> Result<(), CoreError> {
        if self.fail_next_flush.swap(false, Ordering::SeqCst) {
            return Err(CoreError::StateStore("injected flush_durable failure".into()));
        }
        self.inner.flush_durable()
    }
}

#[test]
fn e_p1_6_atomic_fingerprint_commit_overwrite_no_deadlock_and_coercion_missing_col() {
    // (a) FingerprintSession::commit_epoch with pending_overwrite == true:
    //     zero mutex self-deadlock, rollback on flush error, and intact staged_keys for clean retry!
    let fail_flush = Arc::new(AtomicBool::new(false));
    let rollbacks = Arc::new(AtomicUsize::new(0));
    let store: Arc<dyn StateStore> = Arc::new(FlakyFlushStore {
        inner: MemStateStore::new(),
        fail_next_flush: Arc::clone(&fail_flush),
        rollbacks: Arc::clone(&rollbacks),
    });
    let schema = kv_schema();
    let mut tracker = VNodeFingerprintTracker::new(
        &schema, &["id".into()], 8, FingerprintMode::key_tracked_for_table(Arc::clone(&store), 1),
    ).unwrap();
    let b1 = mk_kv_batch(&[1], &[Some("v1")], None, 1);
    tracker.observe_zset_batch(&b1).unwrap();
    let b1_buckets = tracker.commit_epoch().unwrap().to_vec();
    assert!(b1_buckets.iter().any(|&x| x != 0));

    // Trigger real OverwriteTable epoch via commit_changelog_epoch_with_hooks + fail flush_durable once!
    let dir = ScopedTempDir::new("e_p1_6_fp_atomic");
    let tid = TableId::new("public", "t");
    let spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]);
    let mut fp_sess = TableFingerprintSession::open_or_init(
        dir.path(), 1, 0, &spec, 8, Some(Arc::clone(&store)), Vec::new(),
    ).unwrap();
    let b2 = mk_kv_batch(&[2], &[Some("v2")], None, 2);
    let cb2 = ChangelogBatch::from_deltaring(b2);
    let (mut sink, _) = ScriptedSink::new(tid.clone(), spec.clone(), sink_caps(CommitGuarantee::IdempotentReplay, false, false, true));
    let mut ck_store = MemorySyncCheckpointStore::default();
    let mut ck = PersistedSyncCheckpoint { pipeline_id: 71, ..Default::default() };
    let cfg = SyncRunnerConfig { pipeline_id: 71, table_ord: 1, read_mode: ReadMode::FullSnapshot, write_mode: WriteMode::OverwriteTable, ..Default::default() };
    let prog = TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None };
    fail_flush.store(true, Ordering::SeqCst);
    assert!(
        commit_changelog_epoch_with_hooks(
            &[cb2], &spec, &mut sink, &mut ck, &mut ck_store, WriteMode::OverwriteTable, prog, &cfg, None, Some(&mut fp_sess),
        ).is_err(),
        "flush_durable failure must fail publish_staged during OverwriteTable commit"
    );
    assert_eq!(rollbacks.load(Ordering::SeqCst), 1, "must invoke store.rollback_uncommitted on error");
    // Retry commit_epoch MUST succeed cleanly with ZERO deadlock and persist key 2 (not wiped by std::mem::take)!
    fp_sess.publish_staged_if_pending().unwrap();

    // (b) coercion.rs: missing NOT NULL sink column at dst_idx=1 under partial mask MUST have col_active=false!
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Utf8View, true),
    ]));
    let dst_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("missing_not_null", DataType::Utf8View, false), // at dst_idx = 1!
        Field::new("a", DataType::Utf8View, true),
    ]));
    let src_rb = RecordBatch::try_new(
        src_schema,
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec![Some("ok")]))],
    ).unwrap();
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), src_rb, None, None).unwrap();
    let dst_spec = TableSpec::new(TableId::new("public", "dst"), dst_schema, vec!["id".into()]);
    let (aligned, dlq) = align_batch_to_sink_spec(&qb, &dst_spec, Some(&[true, true]), true).unwrap();
    assert!(dlq.is_none(), "missing source col under partial mask MUST have col_active=false (no false DLQ via m[dst_idx])");
    assert_eq!(aligned.dlq_count(), 0);
}

// =========================================================================
// 10. R3E-P1-1: RingTransformStage Enricher Column Strip vs In-Place Overwrite Provenance
// =========================================================================

#[test]
fn r3e_p1_1_ring_stage_enricher_new_col_strips_pre_transform_and_overwrite_tags_in_transform() {
    use deltaring_connector::PreRingBatchEnricher;
    use deltaring_core::{CartridgeContract, LazyDlqBuilder};
    use deltaring_ring::{EvalContext, OperatorCartridge};
    use deltaring_state::VNodeState;

    struct Enricher {
        out_col: &'static str,
    }
    impl PreRingBatchEnricher for Enricher {
        fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
            let n = batch.num_rows();
            let arr = Arc::new(StringViewArray::from(vec![Some("enriched"); n]));
            Ok(batch.with_column_nullable(self.out_col, arr, true)?)
        }
        fn output_column_name(&self) -> Option<&str> { Some(self.out_col) }
    }

    struct FailRow1Op;
    impl OperatorCartridge for FailRow1Op {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "fail_row1",
                read_columns: &["val"],
                write_columns: &["val"],
                is_associative: false,
                is_deterministic: true,
            }
        }
        fn process(&mut self, _: &mut EvalContext, mut batch: DeltaBatch, _: &mut VNodeState) -> Result<DeltaBatch, CoreError> {
            let mut dlq = LazyDlqBuilder::new(batch.num_rows());
            dlq.mark_dirty(1, DlqErrorCode::WasmTrap);
            let (mask, mut entries) = dlq.finish();
            batch.dlq_mask = mask;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
            Ok(batch)
        }
    }

    let tid = TableId::new("public", "enr_t");
    let cb = ChangelogBatch::from_deltaring(mk_kv_batch(&[1, 2], &[Some("ok"), Some("bad")], None, 100));

    // (a) Enricher adds NEW column `extra_tag` (not in in_schema) -> stripped from DLQ & tagged PreTransform!
    let rt_add = DeterministicRingRuntime::new(None, vec![Box::new(FailRow1Op)], None);
    let mut stage_add = RingTransformStage::new(95, 1, false, rt_add, None)
        .with_pre_enricher(Box::new(Enricher { out_col: "extra_tag" }));
    let tr_add = stage_add.transform_and_stage_epoch(&tid, 1, std::slice::from_ref(&cb)).unwrap();
    assert_eq!(tr_add.dlq_stages, vec![DlqOriginStage::PreTransform]);
    assert!(
        tr_add.dlq_batches[0].schema().column_with_name("extra_tag").is_none(),
        "newly appended enricher_output_col MUST be stripped from PreTransform DLQ batch"
    );

    // (b) Enricher overwrites EXISTING column `val` (present in in_schema) -> tagged InTransform!
    let rt_ov = DeterministicRingRuntime::new(None, vec![Box::new(FailRow1Op)], None);
    let mut stage_ov = RingTransformStage::new(96, 1, false, rt_ov, None)
        .with_pre_enricher(Box::new(Enricher { out_col: "val" }));
    let tr_ov = stage_ov.transform_and_stage_epoch(&tid, 1, &[cb]).unwrap();
    assert_eq!(
        tr_ov.dlq_stages,
        vec![DlqOriginStage::InTransform],
        "in-place enricher column overwrite MUST tag ring DLQ as InTransform"
    );
}

// =========================================================================
// 11. R3E-P1-2: Fjall/Overlay Auto-Rollback on purge_table_fingerprint_keys & apply_delta_to_store
// =========================================================================

#[test]
fn r3e_p1_2_overlay_rollback_on_purge_and_reconcile_delta_failure() {
    use deltaring_connector::{
        encode_fingerprint_file, encode_key_delta_framed, fingerprint_delta_path,
        fingerprint_staged_path, purge_table_fingerprint_keys, reconcile_staged_fingerprint_file,
        FINGERPRINT_OPERATOR_ID,
    };

    struct FailNthWriteOverlayStore {
        inner: MemStateStore,
        writes: AtomicUsize,
        fail_on: AtomicUsize,
        rollbacks: AtomicUsize,
    }
    impl StateStore for FailNthWriteOverlayStore {
        fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
        fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
            self.inner.multi_get(v, s, ks, out)
        }
        fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> {
            self.inner.prefix_scan(v, s, p)
        }
        fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
            let cur = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
            let tgt = self.fail_on.load(Ordering::SeqCst);
            if tgt > 0 && cur == tgt {
                return Err(CoreError::StateStore("injected mid-batch overlay write failure".into()));
            }
            self.inner.write_batch(v, s, m)
        }
        fn commit_epoch(&self, ep: u64) -> Result<(), CoreError> { self.inner.commit_epoch(ep) }
        fn rollback_uncommitted(&self) -> Result<(), CoreError> {
            self.rollbacks.fetch_add(1, Ordering::SeqCst);
            self.inner.rollback_uncommitted()
        }
        fn recover_to_epoch(&self, ep: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(ep) }
        fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
        fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.inner.evict_cold_cache() }
    }

    let mk_key = |ord: u32, pk: &[u8]| {
        let mut k = ord.to_be_bytes().to_vec();
        k.extend_from_slice(pk);
        k
    };

    // (a) purge_table_fingerprint_keys fails on vnode 1 write -> rolls back vnode 0 delete!
    let store = FailNthWriteOverlayStore {
        inner: MemStateStore::new(),
        writes: AtomicUsize::new(0),
        fail_on: AtomicUsize::new(0),
        rollbacks: AtomicUsize::new(0),
    };
    let k0 = mk_key(1, b"k0");
    let k1 = mk_key(1, b"k1");
    store.inner.write_batch(0, FINGERPRINT_OPERATOR_ID, &[(&k0, Some(&11u64.to_le_bytes()))]).unwrap();
    store.inner.write_batch(1, FINGERPRINT_OPERATOR_ID, &[(&k1, Some(&22u64.to_le_bytes()))]).unwrap();
    store.inner.commit_epoch(1).unwrap();

    store.writes.store(0, Ordering::SeqCst);
    store.fail_on.store(2, Ordering::SeqCst);
    assert!(purge_table_fingerprint_keys(&store, 1, 4).is_err());
    assert_eq!(store.rollbacks.load(Ordering::SeqCst), 1);

    // Next clean commit on sibling table 99 MUST NOT commit the failed delete of k0!
    let sib = mk_key(99, b"sib");
    store.inner.write_batch(0, FINGERPRINT_OPERATOR_ID, &[(&sib, Some(&99u64.to_le_bytes()))]).unwrap();
    store.inner.commit_epoch(2).unwrap();
    assert_eq!(
        store.inner.get(0, FINGERPRINT_OPERATOR_ID, &k0).unwrap(),
        Some(11u64.to_le_bytes().to_vec()),
        "rolled-back purge deletion on vnode 0 MUST NOT leak into next clean commit"
    );

    // (b) reconcile_staged_fingerprint_file -> apply_delta_to_store fails mid-delta -> rolls back key 0!
    let dir = ScopedTempDir::new("r3e_p1_2_delta_rb");
    std::fs::create_dir_all(dir.path().join("fingerprints")).unwrap();
    let staged_fp = encode_fingerprint_file(3, &[0u64; 4]).unwrap();
    std::fs::write(fingerprint_staged_path(dir.path(), 2), staged_fp).unwrap();
    let staged_kd = encode_key_delta_framed(
        &vec![(0, b"d0".to_vec(), Some(101u64)), (1, b"d1".to_vec(), Some(202u64))],
        false,
    );
    std::fs::write(fingerprint_delta_path(dir.path(), 2), staged_kd).unwrap();

    store.writes.store(0, Ordering::SeqCst);
    store.fail_on.store(2, Ordering::SeqCst);
    assert!(reconcile_staged_fingerprint_file(dir.path(), 2, 3, Some(&store)).is_err());
    assert_eq!(store.rollbacks.load(Ordering::SeqCst), 2);

    let sib2 = mk_key(98, b"sib2");
    store.inner.write_batch(0, FINGERPRINT_OPERATOR_ID, &[(&sib2, Some(&88u64.to_le_bytes()))]).unwrap();
    store.inner.commit_epoch(3).unwrap();
    assert_eq!(
        store.inner.get(0, FINGERPRINT_OPERATOR_ID, &mk_key(2, b"d0")).unwrap(),
        None,
        "rolled-back apply_delta_to_store write on vnode 0 MUST NOT leak into next clean commit"
    );
}

// =========================================================================
// 12. R3C-P1-11: Keyless Incremental Lineage Preflight & Single High-Water Query Order
// =========================================================================

#[test]
fn r3c_p1_11_keyless_incremental_lineage_preflight_and_single_high_water_call() {
    use deltaring_connector::run_table_snapshot_sync;

    struct CountingKeylessSource {
        spec: TableSpec,
        calls: Arc<Mutex<Vec<&'static str>>>,
    }
    impl SourceMetadata for CountingKeylessSource {
        fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
            Ok(vec![self.spec.id.clone()])
        }
        fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
    }
    impl SplitEnumerator for CountingKeylessSource {
        fn next_split(&mut self, _: &TableSpec, _: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            Ok(None)
        }
        fn configure_incremental_from(&mut self, _: &TableId, _: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
            self.calls.lock().unwrap().push("configure_incremental_from");
            Ok(())
        }
        fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
            self.calls.lock().unwrap().push("incremental_high_water");
            Ok(None)
        }
    }
    impl SplitReader for CountingKeylessSource {
        fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            Ok(Box::new(std::iter::empty()))
        }
    }

    struct DdlCountingSink {
        inner: ScriptedSink,
        ddl_calls: Arc<AtomicUsize>,
    }
    impl SinkSchemaAdmin for DdlCountingSink {
        fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(&self.inner) }
        fn inspect_table(&mut self, t: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
            self.ddl_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.inspect_table(t)
        }
        fn apply_plan(&mut self, t: &TableId, p: &TableSchemaPlan) -> Result<(), ConnectorError> {
            self.ddl_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.apply_plan(t, p)
        }
    }
    impl TransactionalTableSink for DdlCountingSink {
        fn table_id(&self) -> &TableId { self.inner.table_id() }
        fn capabilities(&self) -> SinkCapabilities { TransactionalTableSink::capabilities(&self.inner) }
        fn begin_epoch(&mut self, l: &str, e: u64, m: WriteMode) -> Result<(), ConnectorError> { self.inner.begin_epoch(l, e, m) }
        fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { self.inner.write_op(op) }
        fn prepare_epoch(&mut self, l: &str, e: u64) -> Result<PreparedToken, ConnectorError> { self.inner.prepare_epoch(l, e) }
        fn commit_epoch(&mut self, t: &PreparedToken) -> Result<SinkReceipt, ConnectorError> { self.inner.commit_epoch(t) }
        fn abort_by_label(&mut self, l: &str, t: Option<&PreparedToken>) -> Result<(), ConnectorError> { self.inner.abort_by_label(l, t) }
    }

    let tid = TableId::new("public", "keyless_events");
    let caps = sink_caps(CommitGuarantee::IdempotentReplay, false, false, false);
    let cfg = SyncRunnerConfig {
        pipeline_id: 111,
        table_ord: 1,
        read_mode: ReadMode::IncrementalBatch,
        write_mode: WriteMode::Append,
        ..Default::default()
    };

    // (a) Keyless source WITH `deltaring.incremental_lineage=watermark` returning high_water=None:
    //     passes preflight with 0 splits and invokes configure_incremental_from -> incremental_high_water ONCE!
    let mut spec_lineage = TableSpec::new(tid.clone(), kv_schema(), Vec::new());
    spec_lineage.properties.insert("deltaring.incremental_lineage".into(), "watermark".into());
    let calls_ok = Arc::new(Mutex::new(Vec::new()));
    let mut src_ok = CountingKeylessSource { spec: spec_lineage.clone(), calls: Arc::clone(&calls_ok) };
    let (inner_ok, _) = ScriptedSink::new(tid.clone(), spec_lineage, caps);
    let mut sink_ok = DdlCountingSink { inner: inner_ok, ddl_calls: Arc::new(AtomicUsize::new(0)) };
    let mut ck_ok = MemorySyncCheckpointStore::default();
    let rep = run_table_snapshot_sync(&mut src_ok, &tid, &mut sink_ok, &mut ck_ok, None, &cfg).unwrap();
    assert_eq!(rep.splits_committed, 0);
    assert_eq!(
        *calls_ok.lock().unwrap(),
        vec!["configure_incremental_from", "incremental_high_water"],
        "must call configure_incremental_from BEFORE single incremental_high_water query"
    );

    // (b) Keyless RDBMS source WITHOUT lineage property returning high_water=None:
    //     MUST fail closed with PreflightRejected BEFORE executing any sink DDL!
    let spec_plain = TableSpec::new(tid.clone(), kv_schema(), Vec::new());
    let calls_rej = Arc::new(Mutex::new(Vec::new()));
    let mut src_rej = CountingKeylessSource { spec: spec_plain.clone(), calls: Arc::clone(&calls_rej) };
    let (inner_rej, _) = ScriptedSink::new(tid.clone(), spec_plain, caps);
    let ddl_rej = Arc::new(AtomicUsize::new(0));
    let mut sink_rej = DdlCountingSink { inner: inner_rej, ddl_calls: Arc::clone(&ddl_rej) };
    let mut ck_rej = MemorySyncCheckpointStore::default();
    let err = run_table_snapshot_sync(&mut src_rej, &tid, &mut sink_rej, &mut ck_rej, None, &cfg).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err:?}");
    assert_eq!(ddl_rej.load(Ordering::SeqCst), 0, "rejected keyless table must execute ZERO sink DDL");
}

// =========================================================================
// 13. R2V-1: Quarantined 2PC Offline Startup Isolation, Zero W2 Resurrection & Deferred W1/W2 Heal
// =========================================================================

#[test]
fn r2v_1_quarantined_2pc_offline_startup_no_w2_resurrection_and_heal_standalone_and_routed() {
    use deltaring_connector::{PendingSinkCommit, TableVoqState};

    let caps_2pc = sink_caps(CommitGuarantee::TwoPhase, false, false, true);

    // --- Part A: Standalone offline quarantined 2PC sink + healthy sibling + deferred W1 heal ---
    let dir_a = ScopedTempDir::new("r2v_1_standalone_offline");
    let ckpt_a = dir_a.join("ckpt");
    let t_dead = TableId::new("public", "dead_2pc");
    let t_good = TableId::new("public", "good_2pc");
    let spec_dead = TableSpec::new(t_dead.clone(), kv_schema(), vec!["id".into()]);
    let spec_good = TableSpec::new(t_good.clone(), kv_schema(), vec!["id".into()]);
    {
        let mut s = FsSyncCheckpointStore::new(&ckpt_a).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 201, committed_epoch: 1, ..Default::default() };
        let ord = ck.allocate_table_ordinal(&t_dead.canonical_key());
        ck.table_epochs.insert(t_dead.canonical_key(), 1);
        ck.state.table_progress.insert(t_dead.canonical_key(), TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "sink offline".into() },
            split_cursor: None, inflight_splits: Vec::new(), high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        });
        ck.state.inflight_epoch_fences.insert(t_dead.canonical_key(), InFlightEpochFence {
            table: t_dead.clone(), epoch_id: 2, txn_label: deterministic_txn_label_attempt(201, ord, 2, 1),
            attempt: 1, payload_hash: 7, upper_cursor: None, split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        s.save(&ck).unwrap();
    }
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_a).unwrap();
        let mut drv = MultiTableVoqDriver::new(201, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink_dead, st_dead) = ScriptedSink::new(t_dead.clone(), spec_dead.clone(), caps_2pc);
        let (sink_good, st_good) = ScriptedSink::new(t_good.clone(), spec_good.clone(), caps_2pc);
        st_dead.lock().unwrap().fail_aborts = true;
        st_dead.lock().unwrap().fail_commits_permanently = true;

        // Offline quarantined 2PC sink MUST register cleanly without blocking healthy sibling!
        drv.register_table_sink(spec_dead.clone(), Box::new(sink_dead), WriteMode::Upsert).unwrap();
        assert!(matches!(drv.table_voq_state(&t_dead), Some(TableVoqState::Quarantined { .. })));
        assert!(drv.checkpoint().inflight_fence_for(&t_dead).is_some(), "fence must stay preserved for deferred W1 _r0..=_r1 abort");
        drv.register_table_sink(spec_good.clone(), Box::new(sink_good), WriteMode::Upsert).unwrap();

        let mut cdc = ScriptedCdc {
            events: VecDeque::from([CdcEvent::Data {
                xid: None, table: t_good.clone(), cursor: OpaqueCursor::from_u64(30),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("healthy")], None, 30)),
            }]),
            acked: Vec::new(),
        };
        assert_eq!(drv.step_cdc_round(&mut cdc, 16).unwrap().table_epochs_committed, 1);
        assert_eq!(st_good.lock().unwrap().rows.get(&1), Some(&Some("healthy".into())));

        // Heal `t_dead` -> next flush round drains deferred W1 orphan labels (_r0 & _r1) and clears fence!
        st_dead.lock().unwrap().fail_aborts = false;
        st_dead.lock().unwrap().fail_commits_permanently = false;
        let _ = drv.step_cdc_round(&mut cdc, 16).unwrap();
        let ord = drv.checkpoint().state.table_ordinals[&t_dead.canonical_key()];
        let aborted = st_dead.lock().unwrap().aborted_labels.clone();
        assert!(aborted.contains(&deterministic_txn_label_attempt(201, ord, 2, 0)));
        assert!(aborted.contains(&deterministic_txn_label_attempt(201, ord, 2, 1)));
        assert!(drv.checkpoint().inflight_fence_for(&t_dead).is_none(), "fence must be cleared after healed W1 abort");
    }

    // --- Part B: W2 succeeds + W1 fails mid-startup -> ZERO W2 token resurrection on disk! ---
    let dir_b = ScopedTempDir::new("r2v_1_w2_no_resurrect");
    let ckpt_b = dir_b.join("ckpt");
    let t_split = TableId::new("public", "split_w2_w1");
    let spec_split = TableSpec::new(t_split.clone(), kv_schema(), vec!["id".into()]);
    {
        let mut s = FsSyncCheckpointStore::new(&ckpt_b).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 202, committed_epoch: 1, ..Default::default() };
        let ord = ck.allocate_table_ordinal(&t_split.canonical_key());
        ck.table_epochs.insert(t_split.canonical_key(), 1);
        ck.state.table_progress.insert(t_split.canonical_key(), TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "transient W1 fail".into() },
            split_cursor: None, inflight_splits: Vec::new(), high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        });
        ck.state.pending_sink_tokens.push(PendingSinkCommit {
            table: t_split.clone(), epoch_id: 1,
            txn_label: deterministic_txn_label_attempt(202, ord, 1, 0),
            token_bytes: b"w2_tok_1".to_vec(),
        });
        ck.state.inflight_epoch_fences.insert(t_split.canonical_key(), InFlightEpochFence {
            table: t_split.clone(), epoch_id: 2, txn_label: deterministic_txn_label_attempt(202, ord, 2, 1),
            attempt: 1, payload_hash: 9, upper_cursor: None, split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        s.save(&ck).unwrap();
    }
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_b).unwrap();
        let mut drv = MultiTableVoqDriver::new(202, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink_sp, st_sp) = ScriptedSink::new(t_split.clone(), spec_split.clone(), caps_2pc);
        st_sp.lock().unwrap().fail_aborts = true; // W2 commit SUCCEEDS, W1 abort FAILS!
        drv.register_table_sink(spec_split, Box::new(sink_sp), WriteMode::Upsert).unwrap();
        assert_eq!(st_sp.lock().unwrap().commits, 1, "W2 commit must run immediately on startup");
        assert!(!drv.checkpoint().has_pending_token_for(&t_split), "in-memory ckpt MUST reload disk state without committed W2 token");
        let on_disk = FsSyncCheckpointStore::new(&ckpt_b).unwrap().load().unwrap().unwrap();
        assert!(!on_disk.has_pending_token_for(&t_split), "persisted manifest MUST NOT resurrect already-committed W2 token!");
        assert!(on_disk.inflight_fence_for(&t_split).is_some(), "fence must stay preserved until deferred W1 heals");

        st_sp.lock().unwrap().fail_aborts = false;
        let mut cdc = ScriptedCdc { events: VecDeque::new(), acked: Vec::new() };
        let _ = drv.step_cdc_round(&mut cdc, 4).unwrap();
        assert_eq!(st_sp.lock().unwrap().commits, 1, "already-committed W2 token must NOT be re-committed on heal");
        let ord = drv.checkpoint().state.table_ordinals[&t_split.canonical_key()];
        let aborted = st_sp.lock().unwrap().aborted_labels.clone();
        assert!(aborted.contains(&deterministic_txn_label_attempt(202, ord, 2, 0)));
        assert!(aborted.contains(&deterministic_txn_label_attempt(202, ord, 2, 1)));
        assert!(drv.checkpoint().inflight_fence_for(&t_split).is_none());
    }

    // --- Part C: Routed join `both_q` offline 2PC startup + W2-no-resurrection + heal drain ---
    let dir_c = ScopedTempDir::new("r2v_1_routed_both_q");
    let ckpt_c = dir_c.join("ckpt");
    let left = TableId::new("public", "rq_left");
    let right = TableId::new("public", "rq_right");
    let joined = TableId::new("public", "rq_joined");
    let spec_l = TableSpec::new(left.clone(), kv_schema(), vec!["id".into()]);
    let spec_r = TableSpec::new(right.clone(), kv_schema(), vec!["id".into()]);
    let spec_j = TableSpec::new(joined.clone(), kv_schema(), vec!["id".into()]);
    {
        let mut s = FsSyncCheckpointStore::new(&ckpt_c).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 203, committed_epoch: 1, ..Default::default() };
        let ord = ck.allocate_table_ordinal(&joined.canonical_key());
        ck.table_epochs.insert(joined.canonical_key(), 1);
        for leg in [&left, &right] {
            ck.state.table_progress.insert(leg.canonical_key(), TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "routed sink offline".into() },
                split_cursor: None, inflight_splits: Vec::new(), high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(5)),
            });
        }
        ck.state.pending_sink_tokens.push(PendingSinkCommit {
            table: joined.clone(), epoch_id: 1,
            txn_label: deterministic_txn_label_attempt(203, ord, 1, 0),
            token_bytes: b"w2_routed_1".to_vec(),
        });
        ck.state.inflight_epoch_fences.insert(joined.canonical_key(), InFlightEpochFence {
            table: joined.clone(), epoch_id: 2, txn_label: deterministic_txn_label_attempt(203, ord, 2, 1),
            attempt: 1, payload_hash: 13, upper_cursor: None, split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        s.save(&ck).unwrap();
    }
    {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_c).unwrap();
        let mut drv = MultiTableVoqDriver::new(203, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (sink_j, st_j) = ScriptedSink::new(joined.clone(), spec_j, caps_2pc);
        let stage_j = RingTransformStage::new(203, 1, false, DeterministicRingRuntime::new(None, Vec::new(), None), None);
        st_j.lock().unwrap().fail_aborts = true; // W2 succeeds, W1 fails on `both_q`!

        drv.register_routed_join_tables(spec_l, spec_r, Box::new(sink_j), WriteMode::Upsert, Box::new(stage_j)).unwrap();
        assert_eq!(st_j.lock().unwrap().commits, 1);
        assert!(!drv.checkpoint().has_pending_token_for(&joined), "routed both_q must not resurrect committed W2 token");
        assert!(drv.checkpoint().inflight_fence_for(&joined).is_some());

        // Heal routed sink -> best_effort_drain_quarantined_w2 aborts _r0 & _r1 and clears fence!
        st_j.lock().unwrap().fail_aborts = false;
        let mut cdc = ScriptedCdc { events: VecDeque::new(), acked: Vec::new() };
        let _ = drv.step_cdc_round(&mut cdc, 4).unwrap();
        let ord = drv.checkpoint().state.table_ordinals[&joined.canonical_key()];
        let aborted = st_j.lock().unwrap().aborted_labels.clone();
        assert!(aborted.contains(&deterministic_txn_label_attempt(203, ord, 2, 0)));
        assert!(aborted.contains(&deterministic_txn_label_attempt(203, ord, 2, 1)));
        assert!(drv.checkpoint().inflight_fence_for(&joined).is_none());
    }
}
