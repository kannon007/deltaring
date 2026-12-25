//! Comprehensive V2 Optimization, Crash-Safety & Determinism Regression Suite
//! for `deltaring-connector`.
//!
//! Verifies:
//! 1. R2 crash-safe multi-split fencing (`AtomicCas` & `IdempotentReplay`, crash-before-commit
//!    AND committed-before-crash lost-ACK exact replay with zero dupes / zero loss).
//! 2. Pipelined `split_pool` reader/commit overlap, ascending `seq_id`, and error propagation.
//! 3. R4 zero-IPC `hash_record_batches` sensitivity to value, null, view, and schema changes.
//! 4. Zero-alloc `coercion` clean fast path + wide dirty-row `dlq_mask`/`row_codes`/`row_columns`.
//! 5. Zero-alloc canonical `VNodeFingerprintTracker` bit-exact parity (`StatelessFullImage` vs
//!    `KeyTracked`, cross-engine `Int64`/`Decimal128`/`UInt64`, composite PK, hoisted checksums).
//! 6. Sparse `DRFD` fingerprint persistence: incremental delta, Window-1/Window-2 crash replay,
//!    read-only replay, and automatic periodic compaction back into `DRFP`.
//! 7. Window-2 merged `global_min_cursor` eliminating redundant 3rd `sync_manifest.json` save
//!    while still calling `cdc.ack_cursor` on both single-table and multi-table group commit.
//! 8. Generic single-PK (`Int32`, `Int64`, `UInt64`, `Utf8View`, `BinaryView`) & composite-PK
//!    `lowering_compact` deterministic sorted output & `LoweringLedger` conservation.
//! 9. Capability-driven wire format negotiation (`prefers_standard_arrow_wire` -> source & workers).
//! 10. Parallel `reconcile` (multi-split + multi-table deterministic order & exact buckets).
//! 11. Dynamic work-stealing backfill (fast tables steal work while a slow table is running).
//! 12. Non-blocking atomic `status.json` writes & steady-state throttle with immediate transitions.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampSecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::runner::{
    accumulate_batch_column_checksums, align_batch_to_sink_spec_with_meta,
    commit_changelog_epoch_timed, decode_bucket_delta, decode_fingerprint_file,
    fingerprint_bucket_delta_path, fingerprint_delta_path, fingerprint_file_path,
    fingerprint_staged_path, read_fingerprint_file_readonly, reconcile_staged_fingerprint_file,
    run_job_reconcile, run_parallel_split_pool, run_table_snapshot_sync_with_options,
    AdaptiveChunkController, BatchTransformStage, JobConnectorHost,
    JobRunner, ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver,
    PersistedSyncCheckpoint, ReconcileMode, ReconcileOptions, SnapshotRunOptions,
    SyncCheckpointStore, SyncFaultHook, SyncRunnerConfig, TableFingerprintSession,
    TokenBucketLimiter, FP_DELTA_MAGIC, FP_MAGIC, KD_MAGIC,
};
use deltaring_connector::{
    lower_epoch_batches_with_kinds, parse_job_yaml_expanded, with_logical_type,
    write_status_atomic, CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence,
    FingerprintMode, JobControlSignals, JobRunState, JobSpec, JobStatus, LogicalType,
    ManagedBatchSource, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PreparedToken,
    ReadMode, RowKind, SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader,
    TableId, TableSchemaPlan, TableSpec, TableSyncProgress, TransactionalTableSink,
    VNodeFingerprintTracker, VoqConfig, WriteMode,
};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn schema_id_val() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn schema_id_amt() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
    ]))
}

fn mk_id_val_batch(ids: &[i64], vals: &[&str], weights: Option<Vec<i32>>) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_val(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, ids.len() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

fn mk_id_amt_batch(pairs: &[(i64, Option<i64>)], weights: Option<Vec<i32>>) -> DeltaBatch {
    let ids: Vec<i64> = pairs.iter().map(|&(k, _)| k).collect();
    let amts: Vec<Option<i64>> = pairs.iter().map(|&(_, v)| v).collect();
    let rb = RecordBatch::try_new(
        schema_id_amt(),
        vec![Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(amts))],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, pairs.len() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

// =========================================================================
// 1. R2 Multi-Split Micro-Batch Fencing Crash Recovery (AtomicCas & IdempotentReplay)
// =========================================================================

struct MultiSplitMemSource {
    spec: TableSpec,
    splits: Vec<(SplitDesc, Vec<(i64, String)>)>,
    wire_pref_log: Arc<Mutex<Vec<bool>>>,
    sleep_per_split_ms: u64,
}

impl SourceMetadata for MultiSplitMemSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for MultiSplitMemSource {
    fn next_split(
        &mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let idx = cursor.map_or(0usize, |c| usize::from_le_bytes(c.0.as_slice().try_into().unwrap()));
        if idx >= self.splits.len() {
            return Ok(None);
        }
        let next_cur = SplitCursor((idx + 1).to_le_bytes().to_vec());
        Ok(Some((self.splits[idx].0.clone(), next_cur)))
    }
}

impl SplitReader for MultiSplitMemSource {
    fn read_split(
        &mut self, _: &TableSpec, split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        if self.sleep_per_split_ms > 0 {
            thread::sleep(Duration::from_millis(self.sleep_per_split_ms));
        }
        let (_, rows) = self.splits.iter().find(|(d, _)| d.split_id == split.split_id).unwrap();
        let ids: Vec<i64> = rows.iter().map(|(k, _)| *k).collect();
        let vals: Vec<&str> = rows.iter().map(|(_, v)| v.as_str()).collect();
        Ok(Box::new(std::iter::once(Ok(mk_id_val_batch(&ids, &vals, None)))))
    }

    fn set_prefer_standard_arrow_wire(&mut self, prefer: bool) {
        self.wire_pref_log.lock().unwrap().push(prefer);
    }
}

#[derive(Default)]
struct IdemSinkState {
    rows: BTreeMap<i64, String>,
    committed_labels: BTreeSet<String>,
    seen_labels: Vec<String>,
    commit_calls: usize,
    duplicate_skips: usize,
}

struct DedupKVTableSink {
    tid: TableId,
    guarantee: CommitGuarantee,
    prefer_std_wire: bool,
    state: Arc<Mutex<IdemSinkState>>,
    spec: Arc<Mutex<Option<TableSpec>>>,
    active_label: String,
    active_epoch: u64,
    staged: Vec<(i64, String)>,
}

impl DedupKVTableSink {
    fn new(tid: TableId, guarantee: CommitGuarantee, state: Arc<Mutex<IdemSinkState>>) -> Self {
        Self {
            tid,
            guarantee,
            prefer_std_wire: false,
            state,
            spec: Arc::new(Mutex::new(None)),
            active_label: String::new(),
            active_epoch: 0,
            staged: Vec::new(),
        }
    }
}

impl SinkSchemaAdmin for DedupKVTableSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: self.guarantee,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.spec.lock().unwrap().clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            *self.spec.lock().unwrap() = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for DedupKVTableSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn prefers_standard_arrow_wire(&self) -> bool { self.prefer_std_wire }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, _mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_label = txn_label.to_string();
        self.active_epoch = epoch_id;
        self.staged.clear();
        self.state.lock().unwrap().seen_labels.push(txn_label.to_string());
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let rb = match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => batch,
            _ => return Ok(0),
        };
        let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        if self.prefer_std_wire {
            let vals = rb.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            for r in 0..rb.num_rows() {
                self.staged.push((ids.value(r), vals.value(r).to_string()));
            }
        } else {
            let vals = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                self.staged.push((ids.value(r), vals.value(r).to_string()));
            }
        }
        Ok(rb.num_rows() as u64)
    }
    fn prepare_epoch(&mut self, txn_label: &str, _epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let label = String::from_utf8(token.0.clone()).unwrap();
        let mut st = self.state.lock().unwrap();
        st.commit_calls += 1;
        if st.committed_labels.contains(&label) {
            st.duplicate_skips += 1;
            return Ok(SinkReceipt {
                sink_kind: "dedup_kv",
                epoch_or_version: self.active_epoch,
                physical_rows_written: 0,
                skipped_duplicate: true,
            });
        }
        st.committed_labels.insert(label);
        let written = self.staged.len() as u64;
        for (k, v) in self.staged.drain(..) {
            st.rows.insert(k, v);
        }
        Ok(SinkReceipt {
            sink_kind: "dedup_kv",
            epoch_or_version: self.active_epoch,
            physical_rows_written: written,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

#[test]
fn r2_multi_split_crash_after_manifest_atomic_cas_and_idempotent_replay_exact_replay() {
    for guarantee in [CommitGuarantee::AtomicCas, CommitGuarantee::IdempotentReplay] {
        for simulate_lost_ack in [false, true] {
            let tid = TableId::new("public", "multi_fence");
            let spec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
            let splits: Vec<(SplitDesc, Vec<(i64, String)>)> = (0..6u64)
                .map(|i| {
                    let base = (i as i64) * 10;
                    (
                        SplitDesc { split_id: i, payload: i.to_le_bytes().to_vec() },
                        vec![(base + 1, format!("v{base}_1")), (base + 2, format!("v{base}_2"))],
                    )
                })
                .collect();
            let mk_src = || MultiSplitMemSource {
                spec: spec.clone(),
                splits: splits.clone(),
                wire_pref_log: Arc::new(Mutex::new(Vec::new())),
                sleep_per_split_ms: 0,
            };
            let sink_state = Arc::new(Mutex::new(IdemSinkState::default()));
            let mut ckpt_store = MemorySyncCheckpointStore::default();

            // Run 1: 2 parallel workers micro-batch all 6 splits into 1 epoch and crash AFTER manifest fence!
            let cfg_crash = SyncRunnerConfig {
                pipeline_id: 901,
                table_ord: 1,
                read_mode: ReadMode::FullSnapshot,
                write_mode: WriteMode::Upsert,
                fault_hook: SyncFaultHook::CrashAfterManifestBeforeCommit,
                ..Default::default()
            };
            let mut src1 = mk_src();
            let workers1: Vec<Box<dyn ManagedBatchSource>> = vec![Box::new(mk_src()), Box::new(mk_src())];
            let mut sink1 = DedupKVTableSink::new(tid.clone(), guarantee, Arc::clone(&sink_state));
            let err = run_table_snapshot_sync_with_options(
                &mut src1, &tid, &mut sink1, &mut ckpt_store, None, &cfg_crash,
                SnapshotRunOptions { parallel_workers: workers1, ..Default::default() },
            )
            .unwrap_err();
            assert!(matches!(err, ConnectorError::Transport(_)));

            // Verify multi-split fence captured ALL 6 ordered split_descs!
            let ck1 = ckpt_store.load().unwrap().unwrap();
            let fence = ck1.inflight_fence_for(&tid).expect("multi-split fence persisted");
            assert_eq!(fence.epoch_id, 1);
            assert_eq!(fence.split_descs.len(), 6, "{guarantee:?}: all 6 splits MUST be persisted in fence.split_descs");
            assert_eq!(fence.txn_label, "deltaring_p901_t1_e1");
            if guarantee == CommitGuarantee::IdempotentReplay {
                assert_ne!(fence.payload_hash, 0, "IdempotentReplay+Upsert MUST compute payload_hash on attempt 0");
            }

            if simulate_lost_ack {
                // Simulate sink actually committed epoch 1 before crash, but Window-2 manifest save was lost!
                let mut st = sink_state.lock().unwrap();
                st.committed_labels.insert(fence.txn_label.clone());
                for (_, rows) in &splits {
                    for (k, v) in rows {
                        st.rows.insert(*k, v.clone());
                    }
                }
            }

            // Run 2 (Restart): replays exact 6 fenced splits into 1 epoch with identical epoch_id & txn_label!
            let cfg_ok = SyncRunnerConfig {
                pipeline_id: 901,
                table_ord: 1,
                read_mode: ReadMode::FullSnapshot,
                write_mode: WriteMode::Upsert,
                fault_hook: SyncFaultHook::None,
                ..Default::default()
            };
            let mut src2 = mk_src();
            let workers2: Vec<Box<dyn ManagedBatchSource>> = vec![Box::new(mk_src()), Box::new(mk_src())];
            let mut sink2 = DedupKVTableSink::new(tid.clone(), guarantee, Arc::clone(&sink_state));
            let (rep2, inter2) = run_table_snapshot_sync_with_options(
                &mut src2, &tid, &mut sink2, &mut ckpt_store, None, &cfg_ok,
                SnapshotRunOptions { parallel_workers: workers2, ..Default::default() },
            )
            .unwrap();
            assert!(!inter2);
            assert_eq!(rep2.epochs_committed, 1, "{guarantee:?}: fenced 6 splits MUST replay as 1 single epoch");
            assert_eq!(rep2.splits_committed, 6);
            rep2.iron_ledger.verify_conservation().unwrap();
            assert_eq!(rep2.iron_ledger.source_rows, 12);
            assert_eq!(rep2.iron_ledger.sink_committed_rows, 12);

            let ck2 = ckpt_store.load().unwrap().unwrap();
            assert!(ck2.inflight_fence_for(&tid).is_none(), "fence MUST be cleared after replay");
            let st = sink_state.lock().unwrap();
            assert_eq!(st.rows.len(), 12, "{guarantee:?} lost_ack={simulate_lost_ack}: zero dupes, zero loss");
            assert_eq!(st.seen_labels.last().map(String::as_str), Some("deltaring_p901_t1_e1"));
            if simulate_lost_ack {
                assert_eq!(st.duplicate_skips, 1, "lost-ACK replay MUST deduplicate via identical txn_label");
            }
        }
    }
}

// =========================================================================
// 2. Pipelined split_pool Ordering, Reader/Commit Overlap & Error Handling
// =========================================================================

#[test]
fn pipelined_split_pool_overlaps_reads_with_slow_commit_and_keeps_strict_seq_order() {
    let tid = TableId::new("public", "pipe_pool");
    let spec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
    let splits: Vec<(SplitDesc, Vec<(i64, String)>)> = (0..12u64)
        .map(|i| (SplitDesc { split_id: i, payload: vec![] }, vec![(i as i64, format!("r{i}"))]))
        .collect();
    let reads_completed = Arc::new(AtomicUsize::new(0));
    struct CountingSplitReader {
        spec: TableSpec,
        splits: Vec<(SplitDesc, Vec<(i64, String)>)>,
        reads: Arc<AtomicUsize>,
    }
    impl SourceMetadata for CountingSplitReader {
        fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.spec.id.clone()]) }
        fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
    }
    impl SplitEnumerator for CountingSplitReader {
        fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            let idx = cursor.map_or(0usize, |c| usize::from_le_bytes(c.0.as_slice().try_into().unwrap()));
            if idx >= self.splits.len() { return Ok(None); }
            Ok(Some((self.splits[idx].0.clone(), SplitCursor((idx + 1).to_le_bytes().to_vec()))))
        }
    }
    impl SplitReader for CountingSplitReader {
        fn read_split(&mut self, _: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            // Delay earlier splits slightly less or out of order to exercise reordering!
            if split.split_id.is_multiple_of(2) {
                thread::sleep(Duration::from_millis(6));
            }
            self.reads.fetch_add(1, Ordering::AcqRel);
            let (_, rows) = &self.splits[split.split_id as usize];
            Ok(Box::new(std::iter::once(Ok(mk_id_val_batch(&[rows[0].0], &[rows[0].1.as_str()], None)))))
        }
    }

    let mut enumerator = CountingSplitReader { spec: spec.clone(), splits: splits.clone(), reads: Arc::clone(&reads_completed) };
    let workers: Vec<Box<dyn ManagedBatchSource>> = (0..3)
        .map(|_| Box::new(CountingSplitReader { spec: spec.clone(), splits: splits.clone(), reads: Arc::clone(&reads_completed) }) as Box<dyn ManagedBatchSource>)
        .collect();
    let mut adaptive = AdaptiveChunkController::new(1, 10, 100);
    let limiter = Arc::new(TokenBucketLimiter::new(None, None));
    let mut seen_seqs = Vec::new();
    let mut reads_during_slow_commit = 0usize;
    let (_, interrupted) = run_parallel_split_pool(
        &mut enumerator, workers, &spec, None, None, &mut adaptive, limiter, 4 * 1024 * 1024, None,
        |done| -> Result<bool, ConnectorError> {
            seen_seqs.push(done.seq_id);
            if done.seq_id == 0 {
                thread::sleep(Duration::from_millis(80));
                reads_during_slow_commit = reads_completed.load(Ordering::Acquire);
            }
            Ok(false)
        },
    )
    .unwrap();
    assert!(!interrupted);
    assert_eq!(seen_seqs, (0..12u64).collect::<Vec<_>>(), "strict ascending seq_id required");
    assert!(reads_during_slow_commit >= 3, "workers must keep reading concurrently during slow commit (saw {reads_during_slow_commit})");
}

// =========================================================================
// 3. R4 Zero-IPC payload_hash Bit-Level Sensitivity & Wire Format Negotiation
// =========================================================================

#[test]
fn r4_zero_ipc_payload_hash_sensitive_to_value_null_and_view_changes() {
    let tid = TableId::new("public", "hash_sens");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8View, true),
        Field::new("f", DataType::Float64, true),
    ]));
    let spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]);

    let hash_for = |ids: Vec<i64>, ss: Vec<Option<&str>>, fs: Vec<Option<f64>>| -> u64 {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringViewArray::from(ss)),
                Arc::new(Float64Array::from(fs)),
            ],
        )
        .unwrap();
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32), rb, None, None).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 7, ..Default::default() };
        let mut store = MemorySyncCheckpointStore::default();
        let mut sink = DedupKVTableSink::new(tid.clone(), CommitGuarantee::IdempotentReplay, Arc::new(Mutex::new(IdemSinkState::default())));
        let cfg = SyncRunnerConfig {
            pipeline_id: 7, table_ord: 1, read_mode: ReadMode::CdcOnly, write_mode: WriteMode::Upsert,
            fault_hook: SyncFaultHook::CrashAfterManifestBeforeCommit, ..Default::default()
        };
        let prog = TableSyncProgress {
            phase: deltaring_connector::SyncPhase::LiveStreaming, split_cursor: None,
            inflight_splits: vec![], high_fence: None, committed_cursor: None,
        };
        let _ = commit_changelog_epoch_timed(&[ChangelogBatch::from_deltaring(qb)], &spec, &mut sink, &mut ckpt, &mut store, WriteMode::Upsert, prog, &cfg, None, None);
        store.load().unwrap().unwrap().inflight_fence_for(&tid).unwrap().payload_hash
    };

    let h_base = hash_for(vec![1, 2], vec![Some("short"), Some("long_out_of_line_string_payload_12345")], vec![Some(1.5), None]);
    let h_same = hash_for(vec![1, 2], vec![Some("short"), Some("long_out_of_line_string_payload_12345")], vec![Some(1.5), None]);
    let h_inline_diff = hash_for(vec![1, 2], vec![Some("shorT"), Some("long_out_of_line_string_payload_12345")], vec![Some(1.5), None]);
    let h_ool_diff = hash_for(vec![1, 2], vec![Some("short"), Some("long_out_of_line_string_payload_12346")], vec![Some(1.5), None]);
    let h_null_diff = hash_for(vec![1, 2], vec![Some("short"), None], vec![Some(1.5), None]);
    let h_float_diff = hash_for(vec![1, 2], vec![Some("short"), Some("long_out_of_line_string_payload_12345")], vec![Some(1.500001), None]);

    assert_eq!(h_base, h_same, "identical batches must hash identically");
    assert_ne!(h_base, h_inline_diff, "inline Utf8View change must change hash");
    assert_ne!(h_base, h_ool_diff, "out-of-line Utf8View change must change hash");
    assert_ne!(h_base, h_null_diff, "null bitmap change must change hash");
    assert_ne!(h_base, h_float_diff, "float value change must change hash");
}

#[test]
fn capability_wire_format_negotiation_sets_preference_on_source_and_parallel_workers() {
    let tid = TableId::new("public", "wire_neg");
    let spec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
    let splits = vec![
        (SplitDesc { split_id: 0, payload: vec![] }, vec![(1, "a".into())]),
        (SplitDesc { split_id: 1, payload: vec![] }, vec![(2, "b".into())]),
    ];
    let log_main = Arc::new(Mutex::new(Vec::new()));
    let log_w1 = Arc::new(Mutex::new(Vec::new()));
    let log_w2 = Arc::new(Mutex::new(Vec::new()));
    let mut main_src = MultiSplitMemSource { spec: spec.clone(), splits: splits.clone(), wire_pref_log: Arc::clone(&log_main), sleep_per_split_ms: 0 };
    let workers: Vec<Box<dyn ManagedBatchSource>> = vec![
        Box::new(MultiSplitMemSource { spec: spec.clone(), splits: splits.clone(), wire_pref_log: Arc::clone(&log_w1), sleep_per_split_ms: 0 }),
        Box::new(MultiSplitMemSource { spec: spec.clone(), splits, wire_pref_log: Arc::clone(&log_w2), sleep_per_split_ms: 0 }),
    ];
    let mut sink = DedupKVTableSink::new(tid.clone(), CommitGuarantee::TwoPhase, Arc::new(Mutex::new(IdemSinkState::default())));
    sink.prefer_std_wire = true;
    let mut store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig { pipeline_id: 12, table_ord: 1, read_mode: ReadMode::FullSnapshot, write_mode: WriteMode::Upsert, ..Default::default() };
    run_table_snapshot_sync_with_options(&mut main_src, &tid, &mut sink, &mut store, None, &cfg, SnapshotRunOptions { parallel_workers: workers, ..Default::default() }).unwrap();
    assert_eq!(*log_main.lock().unwrap(), vec![true]);
    assert_eq!(*log_w1.lock().unwrap(), vec![true]);
    assert_eq!(*log_w2.lock().unwrap(), vec![true]);
}

// =========================================================================
// 4. Zero-Alloc Coercion Clean Fast Path & Wide Dirty-Row DLQ Metadata Parity
// =========================================================================

#[test]
fn coercion_clean_fast_path_and_wide_dirty_row_dlq_meta_parity() {
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("not_null_col", DataType::Int64, true),
        Field::new("price", DataType::Float64, true),
        Field::new("dec", DataType::Utf8View, true),
        Field::new("tag", DataType::Utf8View, true),
    ]));
    let dst_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("not_null_col", DataType::Int64, false),
        Field::new("price", DataType::Float64, true),
        Field::new("dec", DataType::Decimal128(6, 2), true),
        Field::new("tag", DataType::Utf8View, true),
    ]));
    let sink_spec = TableSpec::new(TableId::new("public", "wide"), dst_schema, vec!["id".into()]);

    // Clean batch fast path (0 faults, -0.0 normalized to +0.0)
    let clean_rb = RecordBatch::try_new(
        Arc::clone(&src_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
            Arc::new(Float64Array::from(vec![Some(3.25), Some(-0.0)])),
            Arc::new(StringViewArray::from(vec![Some("12.34"), Some("0.50")])),
            Arc::new(StringViewArray::from(vec![Some("ok"), None])),
        ],
    )
    .unwrap();
    let clean_qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), clean_rb, None, None).unwrap();
    let (aligned_clean, dlq_clean) = align_batch_to_sink_spec_with_meta(&clean_qb, &sink_spec, None, false).unwrap();
    assert!(dlq_clean.is_none());
    assert!(aligned_clean.dlq_mask.is_none());
    let fcol = aligned_clean.payload.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(fcol.value(1).to_bits(), 0.0f64.to_bits(), "-0.0 must normalize to +0.0");

    // Wide dirty batch: row0=pre-existing mask, row1=NULL PK, row2=NOT NULL violation on +1,
    // row3=NaN float, row4=Decimal overflow, row5=valid -1 retraction with NULL non-PK (allowed!), row6=clean!
    let dirty_rb = RecordBatch::try_new(
        src_schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4), Some(5), Some(6), Some(7)])),
            Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4), Some(5), None, Some(7)])),
            Arc::new(Float64Array::from(vec![Some(1.0), Some(2.0), Some(3.0), Some(f64::NAN), Some(5.0), Some(6.0), Some(7.0)])),
            Arc::new(StringViewArray::from(vec![Some("1.00"), Some("2.00"), Some("3.00"), Some("4.00"), Some("99999999.99"), Some("6.00"), Some("7.00")])),
            Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), Some("c"), Some("d"), Some("e"), Some("f"), Some("g")])),
        ],
    )
    .unwrap();
    let pre_mask = BooleanBuffer::from(vec![true, false, false, false, false, false, false]);
    let weights = ScalarBuffer::from(vec![1i32, 1, 1, 1, 1, -1, 1]);
    let dirty_qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 7), dirty_rb, Some(pre_mask), Some(weights)).unwrap();
    let (aligned_dirty, dlq_opt) = align_batch_to_sink_spec_with_meta(&dirty_qb, &sink_spec, None, false).unwrap();
    assert_eq!(aligned_dirty.dlq_count(), 5);
    let (dlq_rb, codes, cols) = dlq_opt.expect("dlq rows expected");
    assert_eq!(dlq_rb.num_rows(), 5);
    assert_eq!(codes, vec![
        DlqErrorCode::ParseError,
        DlqErrorCode::ConstraintViolation,
        DlqErrorCode::ConstraintViolation,
        DlqErrorCode::CastOrNumericOverflow,
        DlqErrorCode::CastOrNumericOverflow,
    ]);
    assert_eq!(cols, vec![None, Some("id".into()), Some("not_null_col".into()), Some("price".into()), Some("dec".into())]);
}

// =========================================================================
// 5. Zero-Alloc Canonical Fingerprint Parity & Hoisted Checksums
// =========================================================================

#[test]
fn canonical_fingerprint_zero_alloc_parity_across_all_types_cross_engine_and_composite_pk() {
    // (a) Cross-engine canonical equivalence: Int64 vs UInt64 vs Decimal128(scale=2) vs DecimalVar Utf8View!
    let s_i64 = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Second, None), true),
    ]));
    let s_dec = Arc::new(Schema::new(vec![
        Field::new("k", DataType::UInt64, false),
        Field::new("n", DataType::Decimal128(18, 2), true),
        Field::new("f", DataType::Float32, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
    ]));
    let s_dvar = Arc::new(Schema::new(vec![
        with_logical_type(Field::new("k", DataType::Utf8View, false), LogicalType::DecimalVar),
        with_logical_type(Field::new("n", DataType::Utf8View, true), LogicalType::DecimalVar),
        Field::new("f", DataType::Float64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]));
    let rb_i64 = RecordBatch::try_new(Arc::clone(&s_i64), vec![
        Arc::new(Int64Array::from(vec![10, 20])),
        Arc::new(Int64Array::from(vec![Some(-42), Some(0)])),
        Arc::new(Float64Array::from(vec![Some(-0.0), Some(f64::NAN)])),
        Arc::new(TimestampSecondArray::from(vec![Some(100), None])),
    ]).unwrap();
    let rb_dec = RecordBatch::try_new(Arc::clone(&s_dec), vec![
        Arc::new(UInt64Array::from(vec![10, 20])),
        Arc::new(Decimal128Array::from(vec![Some(-4200), Some(0)]).with_precision_and_scale(18, 2).unwrap()),
        Arc::new(Float32Array::from(vec![Some(0.0), Some(f32::NAN)])),
        Arc::new(TimestampMillisecondArray::from(vec![Some(100_000), None])),
    ]).unwrap();
    let rb_dvar = RecordBatch::try_new(Arc::clone(&s_dvar), vec![
        Arc::new(StringViewArray::from(vec!["0010.00", "20"])),
        Arc::new(StringViewArray::from(vec![Some("-42.00"), Some("-0.00")])),
        Arc::new(Float64Array::from(vec![Some(0.0), Some(f64::from_bits(0x7ff8_0000_0000_0001))])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(100_000_000), None])),
    ]).unwrap();

    let mut t1 = VNodeFingerprintTracker::new(&s_i64, &["k".into()], 64, FingerprintMode::StatelessFullImage).unwrap();
    let mut t2 = VNodeFingerprintTracker::new(&s_dec, &["k".into()], 64, FingerprintMode::StatelessFullImage).unwrap();
    let mut t3 = VNodeFingerprintTracker::new(&s_dvar, &["k".into()], 64, FingerprintMode::StatelessFullImage).unwrap();
    t1.observe_zset_batch(&DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb_i64, None, None).unwrap()).unwrap();
    t2.observe_zset_batch(&DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb_dec, None, None).unwrap()).unwrap();
    t3.observe_zset_batch(&DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb_dvar, None, None).unwrap()).unwrap();
    assert_eq!(t1.buckets(), t2.buckets(), "Int64 vs Decimal128/UInt64/Float32/TsMs MUST hash identically");
    assert_eq!(t1.buckets(), t3.buckets(), "Int64 vs DecimalVar/NaN-variants/TsUs MUST hash identically");

    // (b) Composite PK + wide types (short/32B/>32B strings, FixedSizeBinary, Date32, Bool, i8/i16/i32/u32)
    //     comparing StatelessFullImage vs KeyTracked upsert+delete!
    let wide_s = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8View, true),
        Field::new("id", DataType::Int32, true),
        Field::new("b", DataType::Boolean, true),
        Field::new("i8c", DataType::Int8, true),
        Field::new("i16c", DataType::Int16, true),
        Field::new("u32c", DataType::UInt32, true),
        Field::new("d32", DataType::Date32, true),
        Field::new("fb", DataType::FixedSizeBinary(4), true),
        Field::new("s", DataType::Utf8View, true),
        Field::new("bv", DataType::BinaryView, true),
    ]));
    let long_str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_extra";
    let exact_32 = "0123456789abcdef0123456789abcdef";
    let rb = RecordBatch::try_new(Arc::clone(&wide_s), vec![
        Arc::new(StringViewArray::from(vec![Some("t1"), Some("t1"), Some("t2"), None])),
        Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), Some(4)])),
        Arc::new(BooleanArray::from(vec![Some(true), Some(false), None, Some(true)])),
        Arc::new(Int8Array::from(vec![Some(-128), Some(127), None, Some(0)])),
        Arc::new(Int16Array::from(vec![Some(-1), Some(32000), Some(0), Some(1)])),
        Arc::new(UInt32Array::from(vec![Some(0), Some(u32::MAX), Some(7), Some(9)])),
        Arc::new(Date32Array::from(vec![Some(19000), Some(-10), None, Some(0)])),
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(vec![Some(b"abcd".as_slice()), Some(b"\0\xff\x01\x02".as_slice()), None, Some(b"zzzz".as_slice())].into_iter(), 4).unwrap()),
        Arc::new(StringViewArray::from(vec![Some(""), Some(exact_32), Some(long_str), Some("skip")])),
        Arc::new(BinaryViewArray::from(vec![Some(b"hi".as_slice()), Some(long_str.as_bytes()), None, Some(b"x".as_slice())])),
    ]).unwrap();
    let pks = vec!["tenant".into(), "id".into()];
    let mut fp_stateless = VNodeFingerprintTracker::new(&wide_s, &pks, 32, FingerprintMode::StatelessFullImage).unwrap();
    let store = Arc::new(MemStateStore::new());
    let mut fp_kt = VNodeFingerprintTracker::new(&wide_s, &pks, 32, FingerprintMode::KeyTracked { store, operator_id: 7 }).unwrap();
    fp_stateless.observe_zset_batch(&DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 4), rb.clone(), None, None).unwrap()).unwrap();
    fp_kt.observe_keyed_upsert(&rb).unwrap();
    fp_kt.commit_epoch().unwrap();
    assert_eq!(fp_stateless.buckets(), fp_kt.buckets(), "StatelessFullImage and KeyTracked must match bit-for-bit on wide composite-PK batch");

    // (c) Hoisted accumulate_batch_column_checksums parity (unit + weighted + dlq_mask + Decimal128)
    let cs_schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("d", DataType::Decimal128(18, 2), true),
        Field::new("f", DataType::Float64, true),
    ]));
    let cs_rb = RecordBatch::try_new(cs_schema, vec![
        Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(999), None])),
        Arc::new(Decimal128Array::from(vec![Some(125), Some(-50), Some(999), Some(100)]).with_precision_and_scale(18, 2).unwrap()),
        Arc::new(Float64Array::from(vec![Some(1.5), Some(2.0), Some(f64::NAN), Some(3.0)])),
    ]).unwrap();
    let mask = BooleanBuffer::from(vec![false, false, true, false]);
    let ws = ScalarBuffer::from(vec![2i32, -1, 1, 0]);
    let cs_qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 4), cs_rb, Some(mask), Some(ws)).unwrap();
    let mut sums = BTreeMap::new();
    accumulate_batch_column_checksums(&mut sums, &[], &cs_qb);
    // i: 10*2 + 20*(-1) = 0 -> 0; d: 1.25*2 + (-0.50)*(-1) = 3.00 -> 3_000_000; f: 1.5*2 + 2.0*(-1) = 1.0 -> 1_000_000
    assert_eq!(sums["i"], 0);
    assert_eq!(sums["d"], 3_000_000);
    assert_eq!(sums["f"], 1_000_000);
}

// =========================================================================
// 6. Sparse DRFD Fingerprint Persistence, Crash Replay & Periodic Compaction
// =========================================================================

#[test]
fn sparse_drfd_fingerprint_window1_window2_crash_replay_readonly_and_compaction() {
    let dir = ScopedTempDir::new("v2_sparse_drfd");
    let vnodes = 512u32;
    let tid = TableId::new("public", "drfd_tbl");
    let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut fp = TableFingerprintSession::open_or_init(dir.path(), 1, 0, &spec, vnodes, Some(Arc::clone(&fjall)), vec!["amount".into()]).unwrap();
    let mut sums = BTreeMap::new();

    // Epoch 1: Base full DRFP write
    let b1 = mk_id_amt_batch(&[(1, Some(100)), (2, Some(200))], None);
    fp.stage_epoch_upsert_delete(1, &[&b1.payload], &[], &[&b1], &mut sums).unwrap();
    fp.publish_staged().unwrap();
    assert!(fingerprint_file_path(dir.path(), 1).exists());
    assert!(!fingerprint_bucket_delta_path(dir.path(), 1).exists());
    let base_raw = fs::read(fingerprint_file_path(dir.path(), 1)).unwrap();
    assert_eq!(&base_raw[0..4], &FP_MAGIC);

    // Epoch 2: Small 1-row incremental CDC update -> sparse DRFD delta!
    let b2 = mk_id_amt_batch(&[(3, Some(300))], None);
    fp.stage_epoch_upsert_delete(2, &[&b2.payload], &[], &[&b2], &mut sums).unwrap();
    let staged2 = fs::read(fingerprint_staged_path(dir.path(), 1)).unwrap();
    assert_eq!(&staged2[0..4], &FP_DELTA_MAGIC, "small CDC update MUST stage compact DRFD delta");
    fp.publish_staged().unwrap();
    assert!(fingerprint_bucket_delta_path(dir.path(), 1).exists(), "published sparse delta lives at t1.delta.bin");
    let d2 = decode_bucket_delta(&fs::read(fingerprint_bucket_delta_path(dir.path(), 1)).unwrap()).unwrap();
    assert_eq!(d2.base_epoch, 1);
    assert_eq!(d2.table_epoch, 2);
    assert_eq!(d2.entries.len(), 1);

    // Ground truth helper
    let truth_for = |rows: &[(i64, i64)]| -> Vec<u64> {
        let pairs: Vec<(i64, Option<i64>)> = rows.iter().map(|&(k, v)| (k, Some(v))).collect();
        let mut tr = VNodeFingerprintTracker::with_bucket_count(&schema_id_amt(), &["id".into()], vnodes, FingerprintMode::StatelessFullImage).unwrap();
        tr.observe_zset_batch(&mk_id_amt_batch(&pairs, None)).unwrap();
        tr.buckets().to_vec()
    };

    // Read-only replay at epoch 2 matches exact ground truth without mutating disk!
    let ro2 = read_fingerprint_file_readonly(dir.path(), 1, 2).unwrap().unwrap();
    assert_eq!(ro2.table_epoch, 2);
    assert_eq!(ro2.buckets, truth_for(&[(1, 100), (2, 200), (3, 300)]));

    // Epoch 3 staged -> simulate Window-1 crash (manifest still at epoch 2)!
    let b3 = mk_id_amt_batch(&[(4, Some(400))], None);
    fp.stage_epoch_upsert_delete(3, &[&b3.payload], &[], &[&b3], &mut sums).unwrap();
    assert!(fingerprint_staged_path(dir.path(), 1).exists());
    assert!(fingerprint_delta_path(dir.path(), 1).exists());
    let rec_w1 = reconcile_staged_fingerprint_file(dir.path(), 1, 2, Some(fjall.as_ref())).unwrap().unwrap();
    assert_eq!(rec_w1.table_epoch, 2);
    assert_eq!(rec_w1.buckets, truth_for(&[(1, 100), (2, 200), (3, 300)]));
    assert!(!fingerprint_staged_path(dir.path(), 1).exists(), "Window-1 must remove stale staged DRFD");
    assert!(!fingerprint_delta_path(dir.path(), 1).exists(), "Window-1 must remove stale staged DRKD");

    // Reload session at epoch 2, stage Epoch 3 again, simulate Window-2 crash (manifest IS at epoch 3)!
    let mut fp = TableFingerprintSession::open_or_init(dir.path(), 1, 2, &spec, vnodes, Some(Arc::clone(&fjall)), vec!["amount".into()]).unwrap();
    fp.stage_epoch_upsert_delete(3, &[&b3.payload], &[], &[&b3], &mut sums).unwrap();
    assert_eq!(&fs::read(fingerprint_staged_path(dir.path(), 1)).unwrap()[0..4], &FP_DELTA_MAGIC);
    assert_eq!(&fs::read(fingerprint_delta_path(dir.path(), 1)).unwrap()[0..4], &KD_MAGIC);
    // Read-only sees epoch 3 via staged DRFD before promotion!
    let ro3 = read_fingerprint_file_readonly(dir.path(), 1, 3).unwrap().unwrap();
    assert_eq!(ro3.table_epoch, 3);
    assert_eq!(ro3.buckets, truth_for(&[(1, 100), (2, 200), (3, 300), (4, 400)]));
    // Restart reconciliation promotes staged DRFD + replays DRKD into Fjall!
    let mut fp = TableFingerprintSession::open_or_init(dir.path(), 1, 3, &spec, vnodes, Some(Arc::clone(&fjall)), vec!["amount".into()]).unwrap();
    assert!(fp.is_enabled());
    assert!(!fingerprint_staged_path(dir.path(), 1).exists());

    // Run 65 more sparse epochs -> MUST trigger automatic compaction back into full DRFP t1.bin!
    let mut expected_rows = vec![(1, 100), (2, 200), (3, 300), (4, 400)];
    for ep in 4u64..=68 {
        let k = ep as i64 + 100;
        let v = k * 10;
        expected_rows.push((k, v));
        let b = mk_id_amt_batch(&[(k, Some(v))], None);
        fp.stage_epoch_upsert_delete(ep, &[&b.payload], &[], &[&b], &mut sums).unwrap();
        fp.publish_staged().unwrap();
    }
    let live_hdr = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), 1)).unwrap()).unwrap();
    assert!(live_hdr.table_epoch > 1, "periodic compaction MUST advance full t1.bin past epoch 1 (got {})", live_hdr.table_epoch);
    let final_ro = read_fingerprint_file_readonly(dir.path(), 1, 68).unwrap().unwrap();
    assert_eq!(final_ro.table_epoch, 68);
    assert_eq!(final_ro.buckets, truth_for(&expected_rows));
}

// =========================================================================
// 7. Window-2 Merged global_min_cursor Eliminates 3rd Manifest Save
// =========================================================================

#[derive(Clone, Default)]
struct CountingCkptStore {
    inner: Arc<Mutex<MemorySyncCheckpointStore>>,
    saves: Arc<AtomicUsize>,
}

impl SyncCheckpointStore for CountingCkptStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        self.inner.lock().unwrap().load()
    }
    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        self.saves.fetch_add(1, Ordering::AcqRel);
        self.inner.lock().unwrap().save(ckpt)
    }
}

struct VecCdc {
    events: VecDeque<CdcEvent>,
    acked: Vec<OpaqueCursor>,
}

impl MultiplexedCdcStream for VecCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        self.acked.push(min_committed.clone());
        Ok(())
    }
}

#[test]
fn window2_merges_global_min_cursor_avoiding_3rd_save_on_single_and_group_commit() {
    for (num_tables, guarantee) in [
        (1usize, CommitGuarantee::TwoPhase),
        (1usize, CommitGuarantee::AtomicCas),
        (2usize, CommitGuarantee::TwoPhase),
        (2usize, CommitGuarantee::AtomicCas),
    ] {
        let store = CountingCkptStore::default();
        let saves = Arc::clone(&store.saves);
        let mut drv = MultiTableVoqDriver::new(
            77, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), store,
        )
        .unwrap()
        .with_table_parallelism(if num_tables > 1 { 2 } else { 1 });

        let mut tids = Vec::new();
        for i in 0..num_tables {
            let tid = TableId::new("public", format!("gm_t{i}"));
            let spec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
            let sink = DedupKVTableSink::new(tid.clone(), guarantee, Arc::new(Mutex::new(IdemSinkState::default())));
            drv.register_table_sink(spec, Box::new(sink), WriteMode::Upsert).unwrap();
            tids.push(tid);
        }
        // Reset save counter after startup registration!
        saves.store(0, Ordering::Release);

        let mut evs = VecDeque::new();
        evs.push_back(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 1 });
        for (i, tid) in tids.iter().enumerate() {
            evs.push_back(CdcEvent::Data {
                xid: Some(1), table: tid.clone(), cursor: OpaqueCursor::from_u64(11 + i as u64),
                batch: ChangelogBatch::from_deltaring(mk_id_val_batch(&[1], &["a"], None)),
            });
        }
        evs.push_back(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(50), commit_ts_ms: 2 });
        let mut cdc = VecCdc { events: evs, acked: Vec::new() };
        let rep = drv.step_cdc_round(&mut cdc, 16).unwrap();

        assert_eq!(rep.table_epochs_committed, num_tables);
        assert_eq!(rep.acked_global_cursor, Some(OpaqueCursor::from_u64(50)));
        assert_eq!(cdc.acked, vec![OpaqueCursor::from_u64(50)], "cdc.ack_cursor MUST still fire!");
        assert_eq!(
            drv.checkpoint().state.global_min_cursor,
            Some(OpaqueCursor::from_u64(50)),
            "persisted checkpoint MUST carry merged global_min_cursor"
        );
        assert_eq!(
            saves.load(Ordering::Acquire),
            2,
            "tables={num_tables} {guarantee:?}: MUST execute exactly 2 saves (Window-1 + Window-2), NOT 3!"
        );
    }
}

// =========================================================================
// 8. Generic Single-PK & Composite-PK lowering_compact Determinism
// =========================================================================

#[test]
fn lowering_compact_specializes_all_single_pk_types_and_composite_pks_deterministically() {
    let caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: false,
    };

    // Helper checking all 5 specialized single-PK types with mixed unsorted duplicates + RowKind deletes + untagged OOO!
    let check_single = |dt: DataType, pk_arr: ArrayRef, expected_up_rows: usize, expected_del_rows: usize, use_kinds: bool| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", dt, true),
            Field::new("v", DataType::Utf8View, true),
        ]));
        let n = pk_arr.len();
        let vals: Vec<&str> = (0..n).map(|i| match i { 0 => "v0", 1 => "v1", 2 => "v2", 3 => "v3", _ => "v4" }).collect();
        let rb = RecordBatch::try_new(schema, vec![pk_arr, Arc::new(StringViewArray::from(vals))]).unwrap();
        // rows: [pk_b (+1), pk_a (+1), pk_a (-1), pk_a (+1), pk_c (-1)]
        let ws = ScalarBuffer::from(vec![1i32, 1, -1, 1, -1]);
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, n as u32), rb, None, Some(ws)).unwrap();
        let kinds_buf: Vec<u8> = vec![
            RowKind::Insert as u8, RowKind::Insert as u8, RowKind::UpdateBefore as u8,
            RowKind::UpdateAfter as u8, RowKind::Delete as u8,
        ];
        let kinds = use_kinds.then_some(kinds_buf.as_slice());
        let out = lower_epoch_batches_with_kinds(&[(&qb, kinds)], &["pk".into()], &WriteMode::Upsert, caps).unwrap();
        assert!(out.ledger.is_balanced(), "ledger must balance");
        assert_eq!(out.upsert_batch.as_ref().map_or(0, RecordBatch::num_rows), expected_up_rows);
        assert_eq!(out.delete_key_batch.as_ref().map_or(0, RecordBatch::num_rows), expected_del_rows);
    };

    for use_kinds in [true, false] {
        check_single(DataType::Int32, Arc::new(Int32Array::from(vec![Some(20), Some(10), Some(10), Some(10), Some(30)])), 2, 1, use_kinds);
        check_single(DataType::Int64, Arc::new(Int64Array::from(vec![Some(20), Some(10), Some(10), Some(10), Some(30)])), 2, 1, use_kinds);
        check_single(DataType::UInt64, Arc::new(UInt64Array::from(vec![Some(20), Some(10), Some(10), Some(10), Some(30)])), 2, 1, use_kinds);
        check_single(DataType::Utf8View, Arc::new(StringViewArray::from(vec![Some("b"), Some("a"), Some("a"), Some("a"), Some("c")])), 2, 1, use_kinds);
        check_single(DataType::BinaryView, Arc::new(BinaryViewArray::from(vec![Some(b"b".as_slice()), Some(b"a".as_slice()), Some(b"a".as_slice()), Some(b"a".as_slice()), Some(b"c".as_slice())])), 2, 1, use_kinds);
    }

    // Sorted unique Int64 snapshot hits zero-copy fast path with exact output
    let sorted_qb = mk_id_val_batch(&[1, 5, 10, 42], &["a", "b", "c", "d"], None);
    let sorted_out = lower_epoch_batches_with_kinds(&[(&sorted_qb, None)], &["id".into()], &WriteMode::Upsert, caps).unwrap();
    assert!(sorted_out.ledger.is_balanced());
    assert_eq!(sorted_out.upsert_batch.unwrap().num_rows(), 4);

    // Composite PK (tenant, id) with out-of-order Z-set update & NULL PK filtering
    let comp_schema = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8View, true),
        Field::new("id", DataType::Int64, true),
        Field::new("val", DataType::Utf8View, true),
    ]));
    let comp_rb = RecordBatch::try_new(comp_schema, vec![
        Arc::new(StringViewArray::from(vec![Some("t2"), Some("t1"), Some("t1"), None])),
        Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(2), Some(9)])),
        Arc::new(StringViewArray::from(vec![Some("x"), Some("new"), Some("old"), Some("drop")])),
    ]).unwrap();
    let comp_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 4), comp_rb, None, Some(ScalarBuffer::from(vec![1i32, 1, -1, 1])),
    ).unwrap();
    let comp_out = lower_epoch_batches_with_kinds(&[(&comp_qb, None)], &["tenant".into(), "id".into()], &WriteMode::Upsert, caps).unwrap();
    assert!(comp_out.ledger.is_balanced());
    let ups = comp_out.upsert_batch.unwrap();
    assert_eq!(ups.num_rows(), 2);
    let tenants = ups.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let vals = ups.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!((tenants.value(0), vals.value(0)), ("t1", "new"));
    assert_eq!((tenants.value(1), vals.value(1)), ("t2", "x"));
}

// =========================================================================
// 9 & 10 & 11 & 12. Parallel Reconcile, Dynamic Work-Stealing Backfill & status.json
// =========================================================================

struct MultiTableMockHost {
    tables: Vec<TableSpec>,
    src_rows: BTreeMap<TableId, Vec<(i64, i64)>>,
    dst_rows: Arc<Mutex<BTreeMap<TableId, BTreeMap<i64, i64>>>>,
    table_delay_ms: BTreeMap<TableId, u64>,
    finish_order: Arc<Mutex<Vec<TableId>>>,
    split_size: usize,
}

struct TableMapSource {
    tables: Vec<TableSpec>,
    rows_by_table: BTreeMap<TableId, Vec<(i64, i64)>>,
    delay_ms: BTreeMap<TableId, u64>,
    finish_order: Arc<Mutex<Vec<TableId>>>,
    split_size: usize,
}

impl SourceMetadata for TableMapSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.tables.iter().map(|t| t.id.clone()).collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.tables.iter().find(|t| &t.id == table).cloned()
            .ok_or_else(|| ConnectorError::InvalidInput(format!("missing {table}")))
    }
}

impl SplitEnumerator for TableMapSource {
    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let rows = self.rows_by_table.get(&spec.id).map_or(&[][..], Vec::as_slice);
        let start = cursor.map_or(0usize, |c| usize::from_le_bytes(c.0.as_slice().try_into().unwrap()));
        if start >= rows.len() { return Ok(None); }
        let end = (start + self.split_size.max(1)).min(rows.len());
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&(start as u64).to_le_bytes());
        payload.extend_from_slice(&(end as u64).to_le_bytes());
        Ok(Some((SplitDesc { split_id: start as u64, payload }, SplitCursor(end.to_le_bytes().to_vec()))))
    }
}

impl SplitReader for TableMapSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let delay = self.delay_ms.get(&spec.id).copied().unwrap_or(0);
        if delay > 0 { thread::sleep(Duration::from_millis(delay)); }
        let rows = self.rows_by_table.get(&spec.id).map_or(&[][..], Vec::as_slice);
        let start = u64::from_le_bytes(split.payload[0..8].try_into().unwrap()) as usize;
        let end = u64::from_le_bytes(split.payload[8..16].try_into().unwrap()) as usize;
        if end >= rows.len() {
            self.finish_order.lock().unwrap().push(spec.id.clone());
        }
        let pairs: Vec<(i64, Option<i64>)> = rows[start..end].iter().map(|&(k, v)| (k, Some(v))).collect();
        Ok(Box::new(std::iter::once(Ok(mk_id_amt_batch(&pairs, None)))))
    }
}

struct SharedMapSink {
    tid: TableId,
    dst: Arc<Mutex<BTreeMap<TableId, BTreeMap<i64, i64>>>>,
    spec: Option<TableSpec>,
    staged: Vec<(i64, i64)>,
}

impl SinkSchemaAdmin for SharedMapSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.spec.clone()) }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            self.spec = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for SharedMapSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { self.staged.clear(); Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let rb = match op { SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => batch, _ => return Ok(0) };
        let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let amts = rb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..rb.num_rows() { self.staged.push((ids.value(r), amts.value(r))); }
        Ok(rb.num_rows() as u64)
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(lbl.as_bytes().to_vec())) }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.dst.lock().unwrap();
        let map = g.entry(self.tid.clone()).or_default();
        let n = self.staged.len() as u64;
        for (k, v) in self.staged.drain(..) { map.insert(k, v); }
        Ok(SinkReceipt { sink_kind: "map", epoch_or_version: 1, physical_rows_written: n, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { self.staged.clear(); Ok(()) }
}

struct StopImmediatelyCdc {
    signals: JobControlSignals,
    signaled: AtomicBool,
}
impl MultiplexedCdcStream for StopImmediatelyCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::ExportedSnapshot { snapshot_id: "snap1".into(), cursor: OpaqueCursor::from_u64(10) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if !self.signaled.swap(true, Ordering::AcqRel) {
            self.signals.request_shutdown();
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct BackfillTestHost {
    inner: MultiTableMockHost,
    signals: JobControlSignals,
}

impl JobConnectorHost for BackfillTestHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(TableMapSource {
            tables: self.inner.tables.clone(),
            rows_by_table: self.inner.src_rows.clone(),
            delay_ms: self.inner.table_delay_ms.clone(),
            finish_order: Arc::clone(&self.inner.finish_order),
            split_size: self.inner.split_size,
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(StopImmediatelyCdc { signals: self.signals.clone(), signaled: AtomicBool::new(false) }))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(SharedMapSink { tid: target.clone(), dst: Arc::clone(&self.inner.dst_rows), spec: None, staged: Vec::new() }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let rows: Vec<(i64, i64)> = self.inner.dst_rows.lock().unwrap().get(target).map(|m| m.iter().map(|(&k, &v)| (k, v)).collect()).unwrap_or_default();
        Ok(Box::new(TableMapSource {
            tables: self.inner.tables.clone(),
            rows_by_table: BTreeMap::from([(target.clone(), rows)]),
            delay_ms: BTreeMap::new(),
            finish_order: Arc::new(Mutex::new(Vec::new())),
            split_size: self.inner.split_size,
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

fn make_job_spec(dir: &Path, read_mode: &str, table_par: usize, snap_par: usize) -> JobSpec {
    let ckpt = dir.to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: v2_par_job\npipeline_id: 505\nread_mode: {read_mode}\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [\"public.*\"]\n\
         limits:\n  table_parallelism: {table_par}\n  snapshot_parallelism: {snap_par}\n\
         reconcile:\n  track_fingerprints: false\n  vnode_buckets: 32\n  checksum_columns: [amount]\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n  poll_interval_ms: 5\n  checkpoint_interval_ms: 60000\n"
    );
    parse_job_yaml_expanded(&yaml).unwrap()
}

#[test]
fn dynamic_work_stealing_backfill_and_parallel_reconcile_deterministic() {
    let dir = ScopedTempDir::new("v2_work_steal_reconcile");
    let mut tables = Vec::new();
    let mut src_rows = BTreeMap::new();
    let mut delays = BTreeMap::new();
    for i in 1..=5 {
        let tid = TableId::new("public", format!("t{i}"));
        tables.push(TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]));
        let rows: Vec<(i64, i64)> = (1..=8i64).map(|k| (k, k * 100 + i as i64)).collect();
        src_rows.insert(tid.clone(), rows);
        // t1 is slow (220ms); t2..t5 are fast (5ms each). With table_parallelism=2,
        // worker 2 MUST steal t3, t4, t5 while worker 1 is still executing t1!
        delays.insert(tid, if i == 1 { 220 } else { 5 });
    }
    let finish_order = Arc::new(Mutex::new(Vec::new()));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let signals = JobControlSignals::new(None);
    let mut host = BackfillTestHost {
        inner: MultiTableMockHost {
            tables: tables.clone(),
            src_rows: src_rows.clone(),
            dst_rows: Arc::clone(&dst_rows),
            table_delay_ms: delays,
            finish_order: Arc::clone(&finish_order),
            split_size: 8,
        },
        signals: signals.clone(),
    };

    let spec = make_job_spec(dir.path(), "snapshot_then_cdc", 2, 1);
    let summary = JobRunner::run(&spec, None, &mut host, &signals).unwrap();
    assert!(summary.ledger_balanced);
    assert_eq!(summary.sink_committed_rows, 40);

    // Dynamic work-stealing assertion: at least 3 fast tables finished BEFORE slow t1!
    let order = finish_order.lock().unwrap().clone();
    let t1_pos = order.iter().position(|t| t.name == "t1").expect("t1 completed");
    assert!(
        t1_pos >= 3,
        "work-stealing worker MUST steal t3/t4/t5 before slow t1 finishes; finish order={order:?}"
    );

    // Parallel reconcile (table_parallelism=4, snapshot_parallelism=4, split_size=2 => 4 splits/table)
    host.inner.table_delay_ms.clear();
    host.inner.split_size = 2;
    let rec_spec = make_job_spec(dir.path(), "snapshot_then_cdc", 4, 4);
    let rep = run_job_reconcile(
        &rec_spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, ..Default::default() },
    )
    .unwrap();
    assert!(rep.all_matched, "parallel reconcile must match: {rep:?}");
    let names: Vec<&str> = rep.tables.iter().map(|t| t.source_table.as_str()).collect();
    assert_eq!(
        names,
        vec!["public.t1", "public.t2", "public.t3", "public.t4", "public.t5"],
        "parallel reconcile MUST preserve deterministic table ordering"
    );
    for t in &rep.tables {
        assert_eq!(t.source_rows, Some(8));
        assert_eq!(t.sink_rows, 8);
        assert!(t.drifted_vnodes.is_empty());
        assert_eq!(t.column_checksums.len(), 1);
        assert_eq!(t.column_checksums[0].diff_scaled_1e6, 0);
    }

    // Mutate 1 row in sink t3 -> parallel reconcile MUST detect drift on t3 only!
    dst_rows.lock().unwrap().get_mut(&TableId::new("public", "t3")).unwrap().insert(4, 999_999);
    let rep_drift = run_job_reconcile(
        &rec_spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, ..Default::default() },
    )
    .unwrap();
    assert!(!rep_drift.all_matched);
    assert!(rep_drift.tables[0].matched && rep_drift.tables[1].matched);
    assert!(!rep_drift.tables[2].matched && !rep_drift.tables[2].drifted_vnodes.is_empty());
    assert!(rep_drift.tables[3].matched && rep_drift.tables[4].matched);

    // Verify non-blocking atomic status.json write/readback works cleanly!
    let mut st = JobStatus::new("status_test".into(), 505, "snapshot_then_cdc", JobRunState::Streaming);
    st.committed_epoch = 42;
    write_status_atomic(dir.path(), &mut st).unwrap();
    let parsed: JobStatus = serde_json::from_slice(&fs::read(dir.path().join("status.json")).unwrap()).unwrap();
    assert_eq!(parsed.committed_epoch, 42);
    assert_eq!(parsed.state, JobRunState::Streaming);
}

#[test]
fn status_json_throttles_steady_state_cdc_and_flushes_immediately_on_transitions() {
    let dir = ScopedTempDir::new("v2_status_throttle");
    let tid = TableId::new("public", "st_tbl");
    let tspec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let signals = JobControlSignals::new(None);
    let mid_disk_epoch = Arc::new(Mutex::new(None::<u64>));
    let ckpt_dir_clone = dir.path().to_path_buf();

    struct ThrottleCdc {
        tid: TableId,
        step: usize,
        ckpt_dir: std::path::PathBuf,
        mid_disk_epoch: Arc<Mutex<Option<u64>>>,
        signals: JobControlSignals,
    }
    impl MultiplexedCdcStream for ThrottleCdc {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
        }
        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
            self.step += 1;
            if self.step <= 4 {
                let id = self.step as i64;
                if self.step == 4 {
                    // After steady-state commits 1..3 with checkpoint_interval_ms=60_000, status.json on disk
                    // MUST still be throttled at epoch 0 (not flushed every steady-state CDC round!).
                    if let Ok(raw) = fs::read(self.ckpt_dir.join("status.json")) {
                        if let Ok(st) = serde_json::from_slice::<JobStatus>(&raw) {
                            *self.mid_disk_epoch.lock().unwrap() = Some(st.committed_epoch);
                        }
                    }
                }
                return Ok(Some(CdcEvent::Data {
                    xid: None,
                    table: self.tid.clone(),
                    cursor: OpaqueCursor::from_u64(self.step as u64 * 10),
                    batch: ChangelogBatch::from_deltaring(mk_id_amt_batch(&[(id, Some(id * 10))], None)),
                }));
            }
            self.signals.request_shutdown();
            Ok(None)
        }
        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    }

    struct ThrottleHost {
        tspec: TableSpec,
        dst_rows: Arc<Mutex<BTreeMap<TableId, BTreeMap<i64, i64>>>>,
        ckpt_dir: std::path::PathBuf,
        mid_disk_epoch: Arc<Mutex<Option<u64>>>,
        signals: JobControlSignals,
    }
    impl JobConnectorHost for ThrottleHost {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(TableMapSource {
                tables: vec![self.tspec.clone()],
                rows_by_table: BTreeMap::new(),
                delay_ms: BTreeMap::new(),
                finish_order: Arc::new(Mutex::new(Vec::new())),
                split_size: 10,
            }))
        }
        fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Ok(Box::new(ThrottleCdc {
                tid: self.tspec.id.clone(),
                step: 0,
                ckpt_dir: self.ckpt_dir.clone(),
                mid_disk_epoch: Arc::clone(&self.mid_disk_epoch),
                signals: self.signals.clone(),
            }))
        }
        fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            Ok(Box::new(SharedMapSink { tid: target.clone(), dst: Arc::clone(&self.dst_rows), spec: None, staged: Vec::new() }))
        }
        fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            unreachable!()
        }
        fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            Ok(None)
        }
    }

    let spec = make_job_spec(dir.path(), "cdc_only", 1, 1);
    let mut host = ThrottleHost {
        tspec,
        dst_rows,
        ckpt_dir: ckpt_dir_clone,
        mid_disk_epoch: Arc::clone(&mid_disk_epoch),
        signals: signals.clone(),
    };
    let summary = JobRunner::run(&spec, None, &mut host, &signals).unwrap();
    assert!(summary.ledger_balanced);
    assert_eq!(summary.sink_committed_rows, 4);
    assert_eq!(
        *mid_disk_epoch.lock().unwrap(),
        Some(0),
        "steady-state CDC commits within checkpoint_interval_ms MUST throttle status.json disk writes"
    );
    let final_st: JobStatus = serde_json::from_slice(&fs::read(dir.path().join("status.json")).unwrap()).unwrap();
    assert_eq!(final_st.state, JobRunState::Stopped, "state transition MUST flush status.json immediately");
    assert_eq!(final_st.iron_ledger.sink_committed_rows, 4);
}
