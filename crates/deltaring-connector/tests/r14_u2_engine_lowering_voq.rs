//! Round-1 Architectural Fix Regression Suite for Unit `U2-engine-lowering-voq`
//! (`E-P0-1`, `E-P0-2`, `E-P0-3`, `E-P1-3`, `E-P0-4`, `E-P0-5`, `_doc` folding & C1 invalidation,
//! and `endpoints_m2.rs` ClickHouse capability sync).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    commit_changelog_epoch, commit_changelog_epoch_with_hooks, decode_fingerprint_file,
    fingerprint_file_path, lower_epoch_batches, lower_epoch_batches_with_kinds,
    select_lowering_path, sink_capabilities_for_config, BackgroundBackfillManager, BackfillMsg,
    BatchTransformStage, CappedPopOutcome, CdcEvent, ChangelogBatch, ClickHouseEngineSpec,
    ClickHouseSinkConfig, CommitGuarantee, ConnectorError, CursorFence, FingerprintMode,
    FsSyncCheckpointStore, InFlightEpochFence, LoweringPath, MemorySyncCheckpointStore,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreparedToken, ReadMode, RowKind, SinkCapabilities, SinkConfig,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger, SyncPhase,
    SyncRunnerConfig, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec,
    TableSyncProgress, TableVoqSegment, TokenBucketLimiter, TransactionalTableSink,
    TransformedEpoch, VNodeFingerprintTracker, VoqConfig, VoqCoordinator, WriteMode,
};
use deltaring_core::{frame_flags, DeltaBatch, FrameEnvelope};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn kv_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn doc_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("_doc", DataType::Utf8View, true),
    ]))
}

fn mk_kv_batch(ids: &[i64], vals: &[Option<&str>], weights: Option<Vec<i32>>) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        kv_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    let mut env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, ids.len() as u32);
    if weights.is_some() {
        env.flags |= frame_flags::HAS_Z_WEIGHTS;
    }
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

fn mk_doc_batch(ids: &[&str], docs: &[Option<&str>]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        doc_schema(),
        vec![
            Arc::new(StringViewArray::from(ids.to_vec())),
            Arc::new(StringViewArray::from(docs.to_vec())),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, ids.len() as u32);
    DeltaBatch::try_new(env, rb, None, None).unwrap()
}

fn base_caps(ordered: bool, partial: bool, exact_keyless: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: ordered,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: exact_keyless,
        supports_partial_column_update: partial,
        supports_partition_overwrite: true,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

type DocStep = Vec<(String, Option<String>)>;

struct RecordingSink {
    tid: TableId,
    caps: SinkCapabilities,
    rows: Arc<Mutex<BTreeMap<i64, Option<String>>>>,
    doc_steps: Arc<Mutex<Vec<DocStep>>>,
    committed_labels: Arc<Mutex<Vec<(String, u64, bool)>>>,
    seen_labels: Arc<Mutex<BTreeSet<String>>>,
    cur_label: String,
    cur_epoch: u64,
    pending_ops: Vec<(i64, Option<String>, bool)>,
    pending_doc_steps: Vec<DocStep>,
}

impl RecordingSink {
    fn new(tid: TableId, caps: SinkCapabilities) -> Self {
        Self {
            tid,
            caps,
            rows: Arc::new(Mutex::new(BTreeMap::new())),
            doc_steps: Arc::new(Mutex::new(Vec::new())),
            committed_labels: Arc::new(Mutex::new(Vec::new())),
            seen_labels: Arc::new(Mutex::new(BTreeSet::new())),
            cur_label: String::new(),
            cur_epoch: 0,
            pending_ops: Vec::new(),
            pending_doc_steps: Vec::new(),
        }
    }
}

impl SinkSchemaAdmin for RecordingSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for RecordingSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.cur_label = txn_label.to_string();
        self.cur_epoch = epoch_id;
        self.pending_ops.clear();
        self.pending_doc_steps.clear();
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } => {
                if batch.schema().field(0).name() == "_id" {
                    let ids = batch.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
                    let docs = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                    let mut step = Vec::with_capacity(batch.num_rows());
                    for r in 0..batch.num_rows() {
                        step.push((ids.value(r).to_string(), (!docs.is_null(r)).then(|| docs.value(r).to_string())));
                    }
                    self.pending_doc_steps.push(step);
                } else {
                    let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let vals = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                    for r in 0..batch.num_rows() {
                        let v = (!vals.is_null(r)).then(|| vals.value(r).to_string());
                        self.pending_ops.push((ids.value(r), v, false));
                    }
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(k) => {
                let ids = k.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..k.num_rows() {
                    self.pending_ops.push((ids.value(r), None, true));
                }
                Ok(k.num_rows() as u64)
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                let rb = &cb.batch.payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let ops = rb.column(2).as_any().downcast_ref::<arrow_array::UInt8Array>().unwrap();
                for r in 0..rb.num_rows() {
                    let is_del = ops.value(r) == 1;
                    let v = (!vals.is_null(r)).then(|| vals.value(r).to_string());
                    self.pending_ops.push((ids.value(r), v, is_del));
                }
                Ok(rb.num_rows() as u64)
            }
            SinkWriteOp::Append(b) => Ok(b.num_rows() as u64),
            _ => Ok(0),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let lbl = String::from_utf8(token.0.clone()).unwrap();
        let is_dup = !self.seen_labels.lock().unwrap().insert(lbl.clone());
        self.committed_labels.lock().unwrap().push((lbl, self.cur_epoch, is_dup));
        if !is_dup {
            let mut rows = self.rows.lock().unwrap();
            for (k, v, is_del) in self.pending_ops.drain(..) {
                if is_del {
                    rows.remove(&k);
                } else {
                    rows.insert(k, v);
                }
            }
            self.doc_steps.lock().unwrap().extend(self.pending_doc_steps.drain(..));
        }
        Ok(SinkReceipt {
            sink_kind: "rec",
            epoch_or_version: self.cur_epoch,
            physical_rows_written: 1,
            skipped_duplicate: is_dup,
        })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.pending_ops.clear();
        self.pending_doc_steps.clear();
        Ok(())
    }
}

struct VecCdc(VecDeque<CdcEvent>);
impl MultiplexedCdcStream for VecCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.0.pop_front()) }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
}

/// Minimal stateful-like transform stage emitting unordered `[+1 new, -1 old]` Z-sets (`row_kinds=None`).
struct UnorderedZsetStage;
impl BatchTransformStage for UnorderedZsetStage {
    fn is_stateful(&self) -> bool { true }
    fn has_persistent_checkpoint(&self) -> bool { false }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn output_table_spec(&mut self, src: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(src.clone()) }
    fn transform_and_stage_epoch(
        &mut self,
        _: &TableId,
        _: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let mut raw_in = 0u64;
        for b in batches {
            raw_in += b.batch.num_rows() as u64;
        }
        // Emit unordered DBSP update: [+1 (1, "new"), -1 (1, "old")] with row_kinds = None!
        let ooo = mk_kv_batch(&[1, 1], &[Some("new"), Some("old")], Some(vec![1, -1]));
        let ledger = SyncIronLedger {
            source_rows: raw_in,
            synthesized_rows: 2u64.saturating_sub(raw_in),
            sink_committed_rows: 2,
            filtered_rows: raw_in.saturating_sub(2),
            ..Default::default()
        };
        Ok(TransformedEpoch {
            batches: vec![ChangelogBatch::from_deltaring(ooo)],
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            ring_ledger: ledger,
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
}

// =========================================================================
// 1. E-P0-1: Untagged `-1 (pk, NULL)` preservation + `_doc` ordered partial fold & C1 invalidation
// =========================================================================

#[test]
fn e_p0_1_untagged_null_retraction_and_mongo_doc_ordered_partial_fold_with_c1_invalidation() {
    let tid = TableId::new("public", "kv");
    let spec = TableSpec::new(tid.clone(), kv_schema(), vec!["id".into()]);
    let caps = base_caps(false, true, false);

    // (a) `lower_epoch_batches`: untagged `[+1 (1, "x"), -1 (1, NULL)]` MUST emit Upsert(1, "x")!
    let qb = mk_kv_batch(&[1, 1], &[Some("x"), None], Some(vec![1, -1]));
    let low = lower_epoch_batches(std::slice::from_ref(&qb), &["id".into()], &WriteMode::Upsert, caps).unwrap();
    assert!(low.delete_key_batch.is_none());
    let ups = low.upsert_batch.unwrap();
    assert_eq!(ups.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[1]);
    assert_eq!(ups.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "x");

    // (b) `partial_fold`: untagged `[+1 (1, "x"), -1 (1, NULL)]` with partial mask MUST emit Upsert(1, "x")!
    let mut sink = RecordingSink::new(tid.clone(), caps);
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 201, ..Default::default() };
    let mut store = MemorySyncCheckpointStore::default();
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
        high_fence: None, committed_cursor: None,
    };
    let cb_part = ChangelogBatch::from_deltaring(qb).with_changed_cols(vec![true, true]);
    commit_changelog_epoch(
        &[cb_part], &spec, &mut sink, &mut ckpt, &mut store, WriteMode::Upsert, prog.clone(), &SyncRunnerConfig::default(),
    )
    .unwrap();
    assert_eq!(sink.rows.lock().unwrap().get(&1), Some(&Some("x".to_string())));

    // (c) Mongo `_doc` table: two sequential partial `$deltaring_partial` updates (`mask=[true, true]`)
    //     for same `_id` in one epoch MUST emit in exact 2-step causal order AND invalidate C1!
    let dir = ScopedTempDir::new("e_p0_1_doc_partial");
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let doc_tid = TableId::new("mongo", "docs");
    let doc_spec = TableSpec::new(doc_tid.clone(), doc_schema(), vec!["_id".into()]);
    let mut doc_sink = RecordingSink::new(doc_tid.clone(), caps);
    let mut doc_ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut doc_ckpt = PersistedSyncCheckpoint { pipeline_id: 202, ..Default::default() };
    let ord = doc_ckpt.allocate_table_ordinal(&doc_tid.canonical_key());
    let mut fp = TableFingerprintSession::open_or_init(
        dir.path(), ord, 0, &doc_spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
    )
    .unwrap();
    let cb_doc1 = ChangelogBatch::from_deltaring(mk_doc_batch(
        &["d1"],
        &[Some(r#"{"_id":"d1","$deltaring_partial":true,"$set":{"a":1}}"#)],
    ))
    .with_changed_cols(vec![true, true]);
    let cb_doc2 = ChangelogBatch::from_deltaring(mk_doc_batch(
        &["d1"],
        &[Some(r#"{"_id":"d1","$deltaring_partial":true,"$set":{"b":2}}"#)],
    ))
    .with_changed_cols(vec![true, true]);
    let cfg = SyncRunnerConfig { pipeline_id: 202, table_ord: ord, read_mode: ReadMode::CdcOnly, ..Default::default() };
    commit_changelog_epoch_with_hooks(
        &[cb_doc1, cb_doc2], &doc_spec, &mut doc_sink, &mut doc_ckpt, &mut doc_ckpt_store,
        WriteMode::Upsert, prog, &cfg, None, Some(&mut fp),
    )
    .unwrap();
    let steps = doc_sink.doc_steps.lock().unwrap();
    assert_eq!(steps.len(), 2, "_doc partial patches for same _id MUST emit as 2 ordered steps");
    assert!(steps[0][0].1.as_deref().unwrap().contains(r#""a":1"#));
    assert!(steps[1][0].1.as_deref().unwrap().contains(r#""b":2"#));
    assert!(!fp.is_enabled(), "C1 fingerprint MUST invalidate on _doc partial updates");
}

// =========================================================================
// 2. E-P0-2: Causal-order-gated OrderedOpStream, C1 KeyTracked alignment, Append/Overwrite fail-closed, CH caps
// =========================================================================

#[test]
fn e_p0_2_unordered_zset_uses_vnode_compaction_and_matches_c1_and_non_upsert_neg_fails_closed() {
    // (a) Stateful RingTransformStage -> OrderedOpStream sink + KeyTracked C1 with `[+1 new, -1 old]`!
    let dir = ScopedTempDir::new("e_p0_2_c1_ooo");
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let tid = TableId::new("olap", "events");
    let spec = TableSpec::new(tid.clone(), kv_schema(), vec!["id".into()]);
    let olap_caps = base_caps(true, false, false);
    let mut sink = RecordingSink::new(tid.clone(), olap_caps);
    let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 203, ..Default::default() };
    let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
    let mut fp = TableFingerprintSession::open_or_init(
        dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
    )
    .unwrap();
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
        high_fence: None, committed_cursor: None,
    };
    let cfg = SyncRunnerConfig { pipeline_id: 203, table_ord: ord, read_mode: ReadMode::CdcOnly, ..Default::default() };
    let mut stage = UnorderedZsetStage;
    let seed = ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("trigger")], None));
    commit_changelog_epoch_with_hooks(
        &[seed], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg,
        Some(&mut stage), Some(&mut fp),
    )
    .unwrap();
    assert_eq!(sink.rows.lock().unwrap().get(&1), Some(&Some("new".to_string())), "E-P0-2: unordered Z-set must NOT delete live PK on OrderedOpStream sink");
    assert!(fp.is_enabled());
    let loaded = decode_fingerprint_file(&std::fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
    let mut expected_fp = VNodeFingerprintTracker::with_bucket_count(
        &kv_schema(), &["id".into()], 16, FingerprintMode::StatelessFullImage,
    ).unwrap();
    expected_fp.observe_zset_batch(&mk_kv_batch(&[1], &[Some("new")], None)).unwrap();
    assert_eq!(loaded.buckets, expected_fp.buckets(), "E-P0-2: C1 KeyTracked buckets must match committed Upsert(1, 'new') bit-for-bit");

    // (b) Direct `stage_epoch_upsert_delete` with unordered Z-set on KeyTracked must compact, never delete!
    let dir2 = ScopedTempDir::new("e_p0_2_c1_direct");
    let fjall2: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir2.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut fp2 = TableFingerprintSession::open_or_init(dir2.path(), 1, 0, &spec, 16, Some(fjall2), Vec::new()).unwrap();
    let ooo = mk_kv_batch(&[1, 1], &[Some("new"), Some("old")], Some(vec![1, -1]));
    let mut sums = BTreeMap::new();
    fp2.stage_epoch_upsert_delete(1, &[], &[], &[&ooo], &mut sums).unwrap();
    fp2.publish_staged().unwrap();
    let loaded2 = decode_fingerprint_file(&std::fs::read(fingerprint_file_path(dir2.path(), 1)).unwrap()).unwrap();
    assert_eq!(loaded2.buckets, expected_fp.buckets());

    // (c) WriteMode::Append / OverwriteTable / OverwritePartition with `-1` on non-OrderedOpStream sink fails closed!
    let non_ord = base_caps(false, false, false);
    let neg_qb = mk_kv_batch(&[1], &[Some("old")], Some(vec![-1]));
    for mode in [
        WriteMode::Append,
        WriteMode::OverwriteTable,
        WriteMode::OverwritePartition("p=1".into()),
    ] {
        let err = lower_epoch_batches(std::slice::from_ref(&neg_qb), &["id".into()], &mode, non_ord)
            .expect_err("non-upsert -1 on non-OrderedOpStream sink must fail closed");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "mode={mode:?} got {err:?}");
    }
    // Unordered `-1` in Append mode on OrderedOpStream sink ALSO fails closed; causally ordered passes!
    assert!(matches!(
        select_lowering_path(&WriteMode::Append, &["id".into()], olap_caps, false, true, false),
        Err(ConnectorError::PreflightRejected(_))
    ));
    assert_eq!(
        select_lowering_path(&WriteMode::Append, &["id".into()], olap_caps, false, true, true).unwrap(),
        LoweringPath::OrderedOpStream
    );
    let rk_del = [RowKind::Delete as u8];
    assert_eq!(
        lower_epoch_batches_with_kinds(&[(&neg_qb, Some(&rk_del))], &["id".into()], &WriteMode::Append, olap_caps)
            .unwrap()
            .path,
        Some(LoweringPath::OrderedOpStream)
    );

    // (d) `sink_capabilities_m2` ClickHouse capability sync (`C-P0-4` / `E-P0-2`)!
    let mk_ch = |engine| SinkConfig::Clickhouse(ClickHouseSinkConfig {
        endpoints: vec!["http://127.0.0.1:8123".into()],
        database: "analytics".into(),
        table_name: None,
        user: "default".into(),
        password: None,
        engine,
        sign_column: "sign".into(),
        version_column: "_version".into(),
        is_deleted_column: "_is_deleted".into(),
        order_by: Vec::new(),
        non_replicated_deduplication_window: 1000,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 5000,
        io_timeout_ms: 30000,
        tls: None,
    });
    for eng in [ClickHouseEngineSpec::CollapsingMergeTree, ClickHouseEngineSpec::VersionedCollapsingMergeTree] {
        let c = sink_capabilities_for_config(&mk_ch(eng), true);
        assert!(c.accepts_ordered_op_stream);
        assert!(!c.supports_upsert, "{eng:?} must NOT advertise supports_upsert");
        assert!(!c.supports_delete_by_key, "{eng:?} must NOT advertise supports_delete_by_key");
    }
    let rep_caps = sink_capabilities_for_config(&mk_ch(ClickHouseEngineSpec::ReplacingMergeTree), true);
    assert!(rep_caps.accepts_ordered_op_stream && rep_caps.supports_upsert && rep_caps.supports_delete_by_key);
    let mt_caps = sink_capabilities_for_config(&mk_ch(ClickHouseEngineSpec::MergeTree), true);
    assert!(!mt_caps.accepts_ordered_op_stream && !mt_caps.supports_upsert && !mt_caps.supports_delete_by_key);
}

// =========================================================================
// 3. E-P0-3 + E-P1-3: Passed fence advance + C1 invalidation across ALL 3 call sites,
//    multi-page spill pump, oversized spill fail-closed, and backfill low_fence pinning
// =========================================================================

#[test]
fn e_p0_3_fence_passed_advances_epoch_invalidates_c1_across_all_three_call_sites() {
    let idemp_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::IdempotentReplay,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };

    // Call sites 1 (voq_driver serial: parallelism=1) & 2 (voq_parallel: parallelism=2):
    for parallelism in [1usize, 2usize] {
        let dir = ScopedTempDir::new(&format!("e_p0_3_site_p{parallelism}"));
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
        let tid = TableId::new("public", "orders");
        let spec = TableSpec::new(tid.clone(), kv_schema(), vec!["id".into()]);

        // Pre-seed checkpoint with non-2PC fence `epoch=1, upper_cursor=5`, table_epochs=0 (crashed in Window-2
        // AFTER sink committed epoch 1 with label `deltaring_p301_t1_e1`, BEFORE Window-2 save!), plus C1 state!
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 301, ..Default::default() };
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let mut fp_init = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        ).unwrap();
        let mut sums = BTreeMap::new();
        let b_old = mk_kv_batch(&[1], &[Some("fenced_e1")], None);
        fp_init.stage_epoch_upsert_delete(0, &[&b_old.payload], &[], &[&b_old], &mut sums).unwrap();
        fp_init.publish_staged().unwrap();
        ckpt.table_numeric_checksums.insert(tid.canonical_key(), BTreeMap::from([("id".into(), 1)]));
        ckpt.state.inflight_epoch_fences.insert(
            tid.canonical_key(),
            InFlightEpochFence {
                table: tid.clone(),
                epoch_id: 1,
                txn_label: "deltaring_p301_t1_e1".into(),
                attempt: 0,
                payload_hash: 42,
                upper_cursor: Some(OpaqueCursor::from_u64(5)),
                split_desc: None,
                split_descs: Vec::new(),
                split_cursor: None,
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let sink = RecordingSink::new(tid.clone(), idemp_caps);
        // Simulate sink already committed epoch 1 label BEFORE crash!
        sink.seen_labels.lock().unwrap().insert("deltaring_p301_t1_e1".into());
        let sink_rows = Arc::clone(&sink.rows);
        let sink_labels = Arc::clone(&sink.committed_labels);

        let mut driver = MultiTableVoqDriver::new(
            301, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall),
            FsSyncCheckpointStore::new(dir.path()).unwrap(),
        )
        .unwrap()
        .with_table_parallelism(parallelism);
        driver.register_table_sink(spec.clone(), Box::new(sink), WriteMode::Upsert).unwrap();
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        ).unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);

        // Source resumes at cursor 6 (> fence cap 5)!
        let mut cdc = VecCdc(VecDeque::from([CdcEvent::Data {
            xid: None,
            table: tid.clone(),
            cursor: OpaqueCursor::from_u64(6),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("post_fence_e2")], None)),
        }]));
        let rep = driver.step_cdc_round(&mut cdc, 10).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);
        assert_eq!(
            sink_rows.lock().unwrap().get(&2),
            Some(&Some("post_fence_e2".to_string())),
            "p={parallelism}: cursor 6 MUST commit (NEVER dropped as duplicate of epoch 1!)"
        );
        let labels = sink_labels.lock().unwrap();
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].1, 2, "p={parallelism}: post-fence commit MUST allocate epoch 2");
        assert!(!labels[0].2, "p={parallelism}: post-fence label MUST NOT collide with epoch 1");
        assert!(driver.checkpoint().state.inflight_epoch_fences.is_empty());
        assert_eq!(driver.checkpoint().table_epochs.get(&tid.canonical_key()), Some(&2));
        assert!(!driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()));
        assert!(!fingerprint_file_path(dir.path(), ord).exists(), "p={parallelism}: C1 fingerprint file must be invalidated when fenced epoch is skipped");
    }

    // Call site 3 (`flush_one_table_serial` on routed 2-table join with parallelism=2):
    // Owner leg `left` has passed fence `cap=5, epoch=1`; sibling leg `right` is blocked by
    // `is_blocked_by_sibling_fence` until `left` clears its fence -> BOTH legs MUST commit!
    {
        struct PassThroughJoinStage;
        impl BatchTransformStage for PassThroughJoinStage {
            fn is_stateful(&self) -> bool { true }
            fn has_persistent_checkpoint(&self) -> bool { false }
            fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
            fn output_table_spec(&mut self, src: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(src.clone()) }
            fn transform_and_stage_epoch(&mut self, _: &TableId, _: u64, batches: &[ChangelogBatch]) -> Result<TransformedEpoch, ConnectorError> {
                let n: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
                Ok(TransformedEpoch {
                    batches: batches.to_vec(),
                    dlq_batches: Vec::new(),
                    dlq_codes: Vec::new(),
                    dlq_columns: Vec::new(),
                    dlq_stages: Vec::new(),
                    ring_ledger: SyncIronLedger { source_rows: n, sink_committed_rows: n, ..Default::default() },
                    staged_ring: None,
                })
            }
            fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
            fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
        }

        let dir = ScopedTempDir::new("e_p0_3_site3_routed");
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
        let t_left = TableId::new("public", "left_src");
        let t_right = TableId::new("public", "right_src");
        let t_sink = TableId::new("public", "joined_out");
        let left_spec = TableSpec::new(t_left.clone(), kv_schema(), vec!["id".into()]);
        let right_spec = TableSpec::new(t_right.clone(), kv_schema(), vec!["id".into()]);

        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 302, ..Default::default() };
        let _ord = ckpt.allocate_table_ordinal(&t_sink.canonical_key());
        ckpt.state.inflight_epoch_fences.insert(
            t_sink.canonical_key(),
            InFlightEpochFence {
                table: t_sink.clone(),
                epoch_id: 1,
                txn_label: "deltaring_p302_t1_e1".into(),
                attempt: 0,
                payload_hash: 99,
                upper_cursor: Some(OpaqueCursor::from_u64(5)),
                split_desc: None,
                split_descs: Vec::new(),
                split_cursor: None,
            },
        );
        // Owner is `t_right` (sorts AFTER `t_left`), so `t_left` is blocked by `is_blocked_by_sibling_fence`
        // on pass 1 and MUST unblock cleanly once `t_right` clears its passed fence via `flush_one_table_serial`!
        ckpt.state.inflight_fence_owners.insert(t_sink.canonical_key(), t_right.clone());
        ckpt_store.save(&ckpt).unwrap();

        let sink = RecordingSink::new(t_sink.clone(), idemp_caps);
        sink.seen_labels.lock().unwrap().insert("deltaring_p302_t1_e1".into());
        let sink_rows = Arc::clone(&sink.rows);
        let sink_labels = Arc::clone(&sink.committed_labels);

        let mut driver = MultiTableVoqDriver::new(
            302, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall),
            FsSyncCheckpointStore::new(dir.path()).unwrap(),
        )
        .unwrap()
        .with_table_parallelism(2);
        driver
            .register_routed_join_tables(left_spec, right_spec, Box::new(sink), WriteMode::Upsert, Box::new(PassThroughJoinStage))
            .unwrap();

        let mut cdc = VecCdc(VecDeque::from([
            CdcEvent::Data {
                xid: None, table: t_left.clone(), cursor: OpaqueCursor::from_u64(6),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[10], &[Some("from_left")], None)),
            },
            CdcEvent::Data {
                xid: None, table: t_right.clone(), cursor: OpaqueCursor::from_u64(7),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[20], &[Some("from_right")], None)),
            },
        ]));
        let rep = driver.step_cdc_round(&mut cdc, 10).unwrap();
        assert_eq!(rep.table_epochs_committed, 2, "call site 3 must clear fence on owner and commit both routed legs");
        assert_eq!(sink_rows.lock().unwrap().get(&10), Some(&Some("from_left".to_string())));
        assert_eq!(sink_rows.lock().unwrap().get(&20), Some(&Some("from_right".to_string())));
        let labels = sink_labels.lock().unwrap();
        assert_eq!(labels[0].1, 2);
        assert_eq!(labels[1].1, 3);
        assert!(labels.iter().all(|(_, _, dup)| !dup));
    }
}

#[test]
fn e_p0_3_and_e_p1_3_multipage_fenced_spill_pump_budget_guard_and_backfill_floor_pinning() {
    let dir = ScopedTempDir::new("e_p0_3_spill_pump");
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let tid = TableId::new("public", "spilled");

    // (a) Fenced epoch spanning 3 spill pages (`max_txn_mem_bytes=256` forces 1 item per drain page) ->
    //     `pop_next_segment_capped(cap=6)` MUST pump all 3+ pages without livelock and stop cleanly at 6!
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 256, max_consecutive_table_errors: 3 },
        Arc::clone(&fjall),
    )
    .unwrap()
    .with_max_backfill_spill_bytes(64 * 1024);
    voq.register_table(tid.clone(), None);
    voq.begin_async_ddl(&tid).unwrap();
    let payload = "X".repeat(300);
    for seq in 1..=7u64 {
        voq.ingest_event(CdcEvent::Data {
            xid: None,
            table: tid.clone(),
            cursor: OpaqueCursor::from_u64(seq),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[seq as i64], &[Some(payload.as_str())], None)),
        })
        .unwrap();
    }
    let drained_p1 = voq.finish_async_ddl(&tid).unwrap();
    assert_eq!(drained_p1, 1, "first page drains 1 item while remaining 6 stay spilled");
    assert!(voq.has_spilled_backlog(&tid));

    let outcome = voq.pop_next_segment_capped(&tid, Some(&OpaqueCursor::from_u64(6))).unwrap();
    let CappedPopOutcome::Segment(TableVoqSegment::Data(run)) = outcome else {
        panic!("expected fenced multi-page data segment, got {outcome:?}");
    };
    let cursors: Vec<u64> = run.iter().map(|(c, _)| c.to_u64().unwrap()).collect();
    assert_eq!(cursors, vec![1, 2, 3, 4, 5, 6], "must pump across spill pages and cap at 6");
    // Next item is cursor 7 > cap 6 -> FencePassed!
    assert!(matches!(
        voq.pop_next_segment_capped(&tid, Some(&OpaqueCursor::from_u64(6))).unwrap(),
        CappedPopOutcome::FencePassed
    ));
    let CappedPopOutcome::Segment(TableVoqSegment::Data(tail)) =
        voq.pop_next_segment_capped(&tid, None).unwrap()
    else {
        panic!("expected cursor 7 uncapped");
    };
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].0.to_u64(), Some(7));

    // (b) Oversized fenced spill exceeding `max_backfill_spill_bytes` before reaching `cap` fails closed!
    let mut voq_oom = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 256, max_consecutive_table_errors: 3 },
        Arc::clone(&fjall),
    )
    .unwrap()
    .with_max_backfill_spill_bytes(2_500);
    voq_oom.register_table(tid.clone(), None);
    voq_oom.begin_async_ddl(&tid).unwrap();
    // Spill 2 items inside 2500B budget, finish DDL (1st drains, 2nd stays spilled), then keep spilling while ActiveInMemory!
    let med = "Y".repeat(320);
    for seq in 1..=2u64 {
        voq_oom.ingest_event(CdcEvent::Data {
            xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(seq),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[seq as i64], &[Some(med.as_str())], None)),
        }).unwrap();
    }
    voq_oom.finish_async_ddl(&tid).unwrap();
    assert!(voq_oom.has_spilled_backlog(&tid));
    for seq in 3..=10u64 {
        voq_oom.ingest_event(CdcEvent::Data {
            xid: None, table: tid.clone(), cursor: OpaqueCursor::from_u64(seq),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[seq as i64], &[Some(med.as_str())], None)),
        }).unwrap();
    }
    let err = voq_oom
        .pop_next_segment_capped(&tid, Some(&OpaqueCursor::from_u64(10)))
        .expect_err("oversized fenced spill exceeding max_backfill_spill_bytes MUST fail closed");
    assert!(err.to_string().contains("max_backfill_spill_bytes"), "got {err:?}");

    // (c) E-P1-3: `begin_table_backfill` with monotonic `low_fence < last_safe_mark` pins global cursor `<= low_fence`!
    let mut voq_bf = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    let t_live = TableId::new("public", "live");
    let t_bf = TableId::new("public", "backfilling");
    voq_bf.register_table(t_live.clone(), Some(OpaqueCursor::from_u64(150)));
    voq_bf.register_table(t_bf.clone(), None);
    voq_bf.ingest_event(CdcEvent::Data {
        xid: None, table: t_live.clone(), cursor: OpaqueCursor::from_u64(200),
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("live")], None)),
    }).unwrap();
    let _ = voq_bf.try_drain_ready_batches(&t_live).unwrap();
    voq_bf.mark_table_committed(&t_live, OpaqueCursor::from_u64(200));
    voq_bf.begin_table_backfill(&t_bf, OpaqueCursor::from_u64(100)).unwrap();
    assert_eq!(
        voq_bf.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(100)),
        "E-P1-3: begin_table_backfill with low_fence=100 < last_safe_mark=200 MUST pin global cursor at 100"
    );
}

// =========================================================================
// 4. E-P0-4: Spill-invariant `op_seq` across memory/spill/pending-commit + monotonic-first `is_replayed_cursor`
// =========================================================================

#[test]
fn e_p0_4_spill_invariant_op_seq_and_monotonic_first_is_replayed_cursor() {
    let tid = TableId::new("public", "ops");
    let run_scenario = |max_txn_mem_bytes: usize, force_pending_blocker: bool| -> Vec<u32> {
        let mut voq = VoqCoordinator::new(
            VoqConfig { max_txn_mem_bytes, max_consecutive_table_errors: 3 },
            Arc::new(MemStateStore::new()),
        )
        .unwrap();
        voq.register_table(tid.clone(), None);
        if force_pending_blocker {
            // Force a prior spilled commit into `pending_spilled_commits` so the target in-memory txn
            // takes the `enqueue_pending_commit_ops` path!
            let big = "B".repeat(max_txn_mem_bytes.saturating_add(1024));
            voq.ingest_event(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 1 }).unwrap();
            voq.ingest_event(CdcEvent::Data {
                xid: Some(1), table: tid.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[99], &[Some(big.as_str())], None)),
            }).unwrap();
            voq.ingest_event(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(11), commit_ts_ms: 1 }).unwrap();
            assert!(voq.has_pending_spilled_commits());
        }

        // Target txn xid=2: op1 (keep) -> SubBegin(20) + op2 (abort!) + SubAbort(20) -> op3 (keep) -> op4 (keep) -> Commit(50)
        voq.ingest_event(CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(50), commit_ts_ms: 2 }).unwrap();
        voq.ingest_event(CdcEvent::Data {
            xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(50),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("op1")], None)),
        }).unwrap();
        voq.ingest_event(CdcEvent::SubBegin { xid: 2, subxid: 20 }).unwrap();
        voq.ingest_event(CdcEvent::Data {
            xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(50),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("aborted_op2")], None)),
        }).unwrap();
        voq.ingest_event(CdcEvent::SubAbort { xid: 2, subxid: 20 }).unwrap();
        voq.ingest_event(CdcEvent::Data {
            xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(50),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[3], &[Some("op3")], None)),
        }).unwrap();
        voq.ingest_event(CdcEvent::Data {
            xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(50),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[4], &[Some("op4")], None)),
        }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(50), commit_ts_ms: 2 }).unwrap();

        while voq.has_pending_spilled_commits() {
            voq.pump_spilled_commits(1024 * 1024).unwrap();
        }
        voq.try_drain_ready_batches(&tid)
            .unwrap()
            .into_iter()
            .filter(|(c, _)| c.to_u64() == Some(50))
            .map(|(c, _)| c.sub_seq())
            .collect()
    };

    let mem_seqs = run_scenario(64 * 1024 * 1024, false);
    let spill_seqs = run_scenario(16, false);
    let pending_seqs = run_scenario(64 * 1024, true);
    assert_eq!(mem_seqs, vec![1, 3, 4], "in-memory txn must preserve ingest op_seq across SubAbort");
    assert_eq!(spill_seqs, mem_seqs, "spilled txn MUST match in-memory op_seq identically");
    assert_eq!(pending_seqs, mem_seqs, "enqueue_pending_commit_ops MUST match in-memory op_seq identically");

    // `is_replayed_cursor` edge cases:
    // (a) Monotonic equal position with differing meta_bytes -> MUST drop as replayed!
    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    let snap_c = OpaqueCursor::from_big_endian_with_meta(100u64.to_be_bytes().to_vec(), b"snap_gtid".to_vec());
    let binlog_c = OpaqueCursor::from_big_endian_with_meta(100u64.to_be_bytes().to_vec(), b"binlog_gtid".to_vec());
    voq.register_table(tid.clone(), Some(snap_c));
    voq.ingest_event(CdcEvent::Data {
        xid: None, table: tid.clone(), cursor: binlog_c,
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("dup_meta")], None)),
    }).unwrap();
    assert!(voq.try_drain_ready_batches(&tid).unwrap().is_empty(), "monotonic equal pos with different meta_bytes must be dropped");

    // (b) `low_fence (sub_seq=0)` vs `(low_fence, sub_seq=1)` -> MUST drop!
    let t_bf = TableId::new("public", "bf_sub");
    voq.register_table(t_bf.clone(), Some(OpaqueCursor::from_u64(50)));
    voq.begin_table_backfill(&t_bf, OpaqueCursor::from_u64(100)).unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None, table: t_bf.clone(), cursor: OpaqueCursor::from_u64(100).with_sub_seq(1),
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[2], &[Some("dup_low_fence")], None)),
    }).unwrap();
    assert_eq!(voq.finish_table_backfill(&t_bf).unwrap(), 0, "(low_fence, sub_seq=1) must be dropped by low_fence(sub_seq=0)");

    // (c) Non-monotonic `(tokA, 2)` committed vs `(tokA, 1)` -> drop; `(tokA, 1)` committed vs `(tokA, 2)` -> pass!
    let t_nm = TableId::new("mongo", "nm");
    let tok_a = OpaqueCursor::opaque_token(b"tokA".to_vec());
    voq.register_table(t_nm.clone(), Some(tok_a.with_sub_seq(2)));
    voq.ingest_event(CdcEvent::Data {
        xid: None, table: t_nm.clone(), cursor: tok_a.with_sub_seq(1),
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[1], &[Some("old_sub")], None)),
    }).unwrap();
    assert!(voq.try_drain_ready_batches(&t_nm).unwrap().is_empty(), "non-monotonic (tokA,1) <= (tokA,2) must drop");
    voq.ingest_event(CdcEvent::Data {
        xid: None, table: t_nm.clone(), cursor: tok_a.with_sub_seq(3),
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(&[3], &[Some("next_sub")], None)),
    }).unwrap();
    assert_eq!(voq.try_drain_ready_batches(&t_nm).unwrap().len(), 1, "non-monotonic (tokA,3) > (tokA,2) must pass");
}

// =========================================================================
// 5. E-P0-5: BackgroundBackfillManager panic / early-exit safety & round-robin fairness
// =========================================================================

struct PanicOrFloodSource {
    spec: TableSpec,
    panic_immediately: bool,
    total_splits: usize,
}

impl SourceMetadata for PanicOrFloodSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.spec.id.clone()]) }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
}

impl SplitEnumerator for PanicOrFloodSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if self.panic_immediately {
            panic!("simulated worker panic in background backfill");
        }
        let idx = cursor.map_or(0, |c| usize::from_le_bytes(c.0.as_slice().try_into().unwrap()));
        if idx >= self.total_splits {
            return Ok(None);
        }
        let next = SplitCursor((idx + 1).to_le_bytes().to_vec());
        Ok(Some((SplitDesc { split_id: idx as u64, payload: Vec::new() }, next)))
    }
}

impl SplitReader for PanicOrFloodSource {
    fn read_split(&mut self, _: &TableSpec, s: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let qb = mk_kv_batch(&[s.split_id as i64], &[Some("row")], None);
        Ok(Box::new(std::iter::once(Ok(qb))))
    }
}

#[test]
fn e_p0_5_background_backfill_panic_safety_and_round_robin_fairness() {
    // (a) Panicking worker MUST emit BackfillMsg::Failed ONCE (never hang!) and clean up via complete_task!
    let mut mgr = BackgroundBackfillManager::new(Arc::new(TokenBucketLimiter::new(None, None)));
    let t_panic = TableId::new("public", "panicker");
    let spec_p = TableSpec::new(t_panic.clone(), kv_schema(), vec!["id".into()]);
    mgr.spawn_table_backfill(
        spec_p.clone(),
        OpaqueCursor::from_u64(10),
        Box::new(PanicOrFloodSource { spec: spec_p, panic_immediately: true, total_splits: 1 }),
        Vec::new(), None, 1, 1, 100, 1024 * 1024,
    )
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut got_failed = false;
    while Instant::now() < deadline {
        if let Some(msg) = mgr.try_recv() {
            match msg {
                BackfillMsg::Failed { table, error } => {
                    assert_eq!(table, t_panic);
                    assert!(error.contains("panicked") || error.contains("exited"), "got {error}");
                    got_failed = true;
                    break;
                }
                other => panic!("expected Failed on panic, got unexpected variant for {:?}", match other {
                    BackfillMsg::Chunk { table, .. } | BackfillMsg::Finished { table, .. } | BackfillMsg::Failed { table, .. } => table,
                }),
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(got_failed, "E-P0-5: panicking background backfill worker MUST emit BackfillMsg::Failed");
    assert!(mgr.is_backfilling(&t_panic), "task metadata must remain until complete_task is called");
    assert!(mgr.try_recv().is_none(), "Failed must be emitted at most once before complete_task");
    mgr.complete_task(&t_panic);
    assert!(!mgr.is_backfilling(&t_panic));

    // (b) 2-table round-robin fairness: even when `aaa` floods its channel, `zzz` MUST NOT starve!
    let mut mgr_rr = BackgroundBackfillManager::new(Arc::new(TokenBucketLimiter::new(None, None)));
    let t_a = TableId::new("public", "aaa_flood");
    let t_b = TableId::new("public", "zzz_peer");
    let spec_a = TableSpec::new(t_a.clone(), kv_schema(), vec!["id".into()]);
    let spec_b = TableSpec::new(t_b.clone(), kv_schema(), vec!["id".into()]);
    for (sp, t) in [(spec_a, &t_a), (spec_b, &t_b)] {
        mgr_rr.spawn_table_backfill(
            sp.clone(), OpaqueCursor::from_u64(1),
            Box::new(PanicOrFloodSource { spec: sp, panic_immediately: false, total_splits: 20 }),
            Vec::new(), None, 1, 1, 100, 1024 * 1024,
        ).unwrap();
        let _ = t;
    }
    // Let both workers saturate their sync_channel(4) buffers before polling!
    std::thread::sleep(Duration::from_millis(80));
    let mut seen_order = Vec::new();
    for _ in 0..8 {
        if let Some(BackfillMsg::Chunk { table, .. }) = mgr_rr.try_recv() {
            seen_order.push(table);
        }
    }
    assert_eq!(seen_order.len(), 8);
    assert_eq!(seen_order[0], t_a);
    assert_eq!(seen_order[1], t_b, "E-P0-5: round-robin try_recv MUST schedule second table on 2nd poll");
    assert_eq!(seen_order[2], t_a);
    assert_eq!(seen_order[3], t_b);
    mgr_rr.shutdown_all();
}
