//! Round 6 P1 Regression Tests (`#299` #2-#4) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    commit_changelog_epoch_timed, decode_fingerprint_file, decode_key_delta,
    decode_key_delta_framed, encode_key_delta_framed, fingerprint_delta_path,
    fingerprint_file_path, fingerprint_staged_path, recover_table_crash_window, SyncFaultHook,
    SyncRunnerConfig, KD_MAGIC,
};
use deltaring_connector::{
    parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage, CdcEvent, ChangelogBatch,
    CommitGuarantee, ConnectorError, CursorFence, FingerprintMode, FsSyncCheckpointStore,
    JobConnectorHost, JobControlSignals, JobRunner, JobSpec, ManagedBatchSource, ManagedTableSink,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreparedToken, ReconcileMode, ReconcileOptions, RowKind,
    SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities,
    SourceConfig, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    SyncCheckpointStore, SyncPhase, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec,
    TableSyncProgress, TransactionalTableSink, VNodeFingerprintTracker, VoqConfig, WriteMode,
    FINGERPRINT_OPERATOR_ID,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

fn sink_caps(commit_guarantee: CommitGuarantee, partial: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: partial,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

fn sink_receipt(token: &PreparedToken, rows: u64) -> SinkReceipt {
    SinkReceipt {
        sink_kind: "mem_r6",
        epoch_or_version: u64::from_le_bytes(token.0.as_slice().try_into().unwrap()),
        physical_rows_written: rows,
        skipped_duplicate: false,
    }
}

fn count_fp_keys(store: &dyn StateStore, table_ord: u32, vnode_count: u32) -> usize {
    let prefix = table_ord.to_be_bytes();
    let mut total = 0usize;
    for v in 0..vnode_count {
        let mut cursor = None;
        loop {
            let page = store
                .scan_prefix_page(
                    v as u16,
                    FINGERPRINT_OPERATOR_ID,
                    &prefix,
                    cursor.as_deref(),
                    1024,
                    4 * 1024 * 1024,
                )
                .unwrap();
            total += page.items.len();
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
    }
    total
}

fn schema_id_amt() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn schema_id_amt_nullable() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
    ]))
}

fn mk_kv_batch(
    pid: u32,
    ord: u32,
    ep: u64,
    rows: &[(i64, Option<i64>)],
    ws: Option<Vec<i32>>,
) -> DeltaBatch {
    let nullable = rows.iter().any(|(_, a)| a.is_none());
    let sc = if nullable { schema_id_amt_nullable() } else { schema_id_amt() };
    let rb = RecordBatch::try_new(
        sc,
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, ord, 0, ep, ep as i64 * 10, 1, rows.len() as u32),
        rb,
        None,
        ws.map(Into::into),
    )
    .unwrap()
}

fn ground_truth_buckets(rows: &[(i64, i64)], vnodes: u32) -> Vec<u64> {
    let sc = schema_id_amt();
    let mut tr = VNodeFingerprintTracker::with_bucket_count(
        &sc,
        &["id".into()],
        vnodes,
        FingerprintMode::StatelessFullImage,
    )
    .unwrap();
    if !rows.is_empty() {
        let pairs: Vec<(i64, Option<i64>)> = rows.iter().map(|&(k, v)| (k, Some(v))).collect();
        tr.observe_zset_batch(&mk_kv_batch(1, 1, 1, &pairs, None)).unwrap();
    }
    tr.commit_epoch().unwrap().to_vec()
}

struct ScriptedCdc {
    events: VecDeque<CdcEvent>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
}

// =========================================================================
// Shared 2PC MemSink (supports OverwriteTable + Upsert + DeleteByKey + crash/restart)
// =========================================================================

#[derive(Clone, Default)]
struct StagedKvOps {
    overwrite: bool,
    upserts: Vec<(i64, i64)>,
    deletes: Vec<i64>,
}

struct TwoPhaseKvSink {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    prepared: Arc<Mutex<BTreeMap<Vec<u8>, StagedKvOps>>>,
    active: StagedKvOps,
}

impl TwoPhaseKvSink {
    fn new(
        tid: TableId,
        rows: Arc<Mutex<BTreeMap<i64, i64>>>,
        prepared: Arc<Mutex<BTreeMap<Vec<u8>, StagedKvOps>>>,
    ) -> Self {
        Self { tid, rows, prepared, active: StagedKvOps::default() }
    }
}

impl SinkSchemaAdmin for TwoPhaseKvSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, false)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), schema_id_amt(), vec!["id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for TwoPhaseKvSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkSchemaAdmin::capabilities(self)
    }
    fn table_id(&self) -> &TableId {
        &self.tid
    }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active = StagedKvOps {
            overwrite: mode == WriteMode::OverwriteTable,
            upserts: Vec::new(),
            deletes: Vec::new(),
        };
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.active.upserts.push((ids.value(r), amts.value(r)));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.active.deletes.push(ids.value(r));
                }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let tok = epoch_id.to_le_bytes().to_vec();
        let ops = std::mem::take(&mut self.active);
        self.prepared.lock().unwrap().insert(tok.clone(), ops);
        Ok(PreparedToken(tok))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let ops = self.prepared.lock().unwrap().remove(&token.0).unwrap_or_default();
        let mut g = self.rows.lock().unwrap();
        if ops.overwrite {
            g.clear();
        }
        for id in ops.deletes {
            g.remove(&id);
        }
        for (id, amt) in ops.upserts {
            g.insert(id, amt);
        }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, tok: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active = StagedKvOps::default();
        if let Some(t) = tok {
            self.prepared.lock().unwrap().remove(&t.0);
        }
        Ok(())
    }
}

// =========================================================================
// #299 P1 #2: DRKD overwrite framing + Window-2 crash recovery purges Fjall
// =========================================================================

#[test]
fn r6_p1_2_overwrite_table_w2_crash_purges_fjall_and_decodes_legacy_delta() {
    // (a) Verify backward-compatible decoding of legacy raw delta AND DRKD overwrite framing.
    let mut legacy_raw = Vec::new();
    legacy_raw.extend_from_slice(&1u32.to_le_bytes());
    legacy_raw.extend_from_slice(&3u16.to_le_bytes());
    legacy_raw.extend_from_slice(&3u32.to_le_bytes());
    legacy_raw.extend_from_slice(b"pk1");
    legacy_raw.push(1);
    legacy_raw.extend_from_slice(&0xDEAD_BEEFu64.to_le_bytes());
    let (legacy_ow, legacy_entries) = decode_key_delta_framed(&legacy_raw).unwrap();
    assert!(!legacy_ow, "legacy raw staged.delta must decode with overwrite=false");
    assert_eq!(legacy_entries, vec![(3u16, b"pk1".to_vec(), Some(0xDEAD_BEEF))]);
    assert_eq!(decode_key_delta(&legacy_raw).unwrap(), legacy_entries);

    let framed = encode_key_delta_framed(&legacy_entries, true);
    assert_eq!(&framed[0..4], &KD_MAGIC);
    assert_eq!(framed[4], 0x01);
    let (framed_ow, framed_entries) = decode_key_delta_framed(&framed).unwrap();
    assert!(framed_ow, "DRKD overwrite bit must round-trip true");
    assert_eq!(framed_entries, legacy_entries);
    assert_eq!(decode_key_delta(&framed).unwrap(), legacy_entries);

    // (b) & (c): Non-empty OverwriteTable (PK=3) AND empty OverwriteTable ([]) Window-2 crash!
    for (case_name, overwrite_rows) in [
        ("non_empty_overwrite", vec![(3i64, 300i64)]),
        ("empty_overwrite", Vec::new()),
    ] {
        let dir = ScopedTempDir::new(&format!("r6_p1_2_{case_name}"));
        let tid = TableId::new("public", "balances");
        let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let prepared = Arc::new(Mutex::new(BTreeMap::new()));
        let vnodes = 16u32;

        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        };

        // Process 1: Epoch 1 commits PK=1 (100), PK=2 (200); Epoch 2 OverwriteTable crashes in Window-2!
        {
            let fjall: Arc<dyn StateStore> = Arc::new(
                FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap(),
            );
            let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
            let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 602, ..Default::default() };
            let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
            let mut sink = TwoPhaseKvSink::new(tid.clone(), Arc::clone(&rows), Arc::clone(&prepared));
            let mut fp = TableFingerprintSession::open_or_init(
                dir.path(), ord, 0, &spec, vnodes, Some(Arc::clone(&fjall)), Vec::new(),
            )
            .unwrap();

            let cfg1 = SyncRunnerConfig {
                pipeline_id: 602,
                table_ord: ord,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            };
            let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(
                602, ord, 1, &[(1, Some(100)), (2, Some(200))], None,
            ));
            commit_changelog_epoch_timed(
                &[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
                prog.clone(), &cfg1, None, Some(&mut fp),
            )
            .unwrap();
            assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 2);

            // Epoch 2: WriteMode::OverwriteTable crashes AFTER Window-1 manifest save, BEFORE commit!
            let cfg2 = SyncRunnerConfig {
                pipeline_id: 602,
                table_ord: ord,
                write_mode: WriteMode::OverwriteTable,
                fault_hook: SyncFaultHook::CrashAfterManifestBeforeCommit,
                ..Default::default()
            };
            let cbs2: Vec<ChangelogBatch> = if overwrite_rows.is_empty() {
                Vec::new()
            } else {
                let pairs: Vec<(i64, Option<i64>)> =
                    overwrite_rows.iter().map(|&(k, v)| (k, Some(v))).collect();
                vec![ChangelogBatch::from_deltaring(mk_kv_batch(602, ord, 2, &pairs, None))]
            };
            let err = commit_changelog_epoch_timed(
                &cbs2, &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::OverwriteTable,
                prog.clone(), &cfg2, None, Some(&mut fp),
            )
            .unwrap_err();
            assert!(matches!(err, ConnectorError::Transport(_)));
            assert!(fingerprint_staged_path(dir.path(), ord).exists());
            assert!(fingerprint_delta_path(dir.path(), ord).exists());
            let raw_delta = fs::read(fingerprint_delta_path(dir.path(), ord)).unwrap();
            assert_eq!(&raw_delta[0..4], &KD_MAGIC, "staged.delta must carry DRKD magic");
            assert_eq!(raw_delta[4] & 0x01, 0x01, "staged.delta must set OVERWRITE flag");
            // Pre-overwrite zombie keys PK=1, PK=2 are still in Fjall before restart recovery!
            assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 2);
        }

        // Process 2 (Restart): recover Window-2, reconcile staged fingerprint, then Epoch 3 upsert PK=1 (500)!
        {
            let fjall: Arc<dyn StateStore> = Arc::new(
                FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap(),
            );
            let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
            let mut sink = TwoPhaseKvSink::new(tid.clone(), Arc::clone(&rows), Arc::clone(&prepared));
            let (mut ckpt, recovered, _) =
                recover_table_crash_window(&mut sink, &mut ckpt_store, 602, 1).unwrap();
            assert_eq!(recovered, 1, "{case_name}: must recover pending 2PC overwrite epoch");
            let ord = *ckpt.state.table_ordinals.get(&tid.canonical_key()).unwrap();
            let cur_ep = ckpt.table_epochs[&tid.canonical_key()];
            assert_eq!(cur_ep, 2);

            let mut fp = TableFingerprintSession::open_or_init(
                dir.path(), ord, cur_ep, &spec, vnodes, Some(Arc::clone(&fjall)), Vec::new(),
            )
            .unwrap();
            assert!(fp.is_enabled());
            assert_eq!(
                count_fp_keys(fjall.as_ref(), ord, vnodes),
                overwrite_rows.len(),
                "{case_name}: restart reconciliation MUST purge pre-overwrite zombie PKs from Fjall"
            );

            // Epoch 3: Upsert PK=1 (500) (previously overwritten PK!) -> must NOT subtract zombie H1!
            let cfg3 = SyncRunnerConfig {
                pipeline_id: 602,
                table_ord: ord,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            };
            let cb3 = ChangelogBatch::from_deltaring(mk_kv_batch(602, ord, 3, &[(1, Some(500))], None));
            commit_changelog_epoch_timed(
                &[cb3], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
                prog.clone(), &cfg3, None, Some(&mut fp),
            )
            .unwrap();

            let mut expected = overwrite_rows.clone();
            expected.push((1, 500));
            let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
            assert_eq!(loaded.table_epoch, 3);
            assert_eq!(
                loaded.buckets,
                ground_truth_buckets(&expected, vnodes),
                "{case_name}: Epoch 3 upsert of previously overwritten PK must match exact ground truth"
            );
            assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), expected.len());
        }
    }
}

// =========================================================================
// #299 P1 #3: 2PC partial-update Window-2 failure must immediately disable fp
// =========================================================================

type PartialRowMap = Arc<Mutex<BTreeMap<i64, (i64, Option<String>)>>>;
type StagedPartial = Vec<(i64, Option<i64>, Option<Option<String>>)>;

struct FaultyPartial2pcSink {
    tid: TableId,
    schema: SchemaRef,
    rows: PartialRowMap,
    prepared: Arc<Mutex<BTreeMap<Vec<u8>, StagedPartial>>>,
    staged: StagedPartial,
    fail_next_commit_protocol: Arc<AtomicBool>,
}

impl FaultyPartial2pcSink {
    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
            Field::new("note", DataType::Utf8View, true),
        ]))
    }
}

impl SinkSchemaAdmin for FaultyPartial2pcSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, true)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), Arc::clone(&self.schema), vec!["id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for FaultyPartial2pcSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkSchemaAdmin::capabilities(self)
    }
    fn table_id(&self) -> &TableId {
        &self.tid
    }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if let SinkWriteOp::Upsert { batch, changed_cols_mask } = op {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let notes = batch.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
            let amt_on = changed_cols_mask.is_none_or(|m| m[1]);
            let note_on = changed_cols_mask.is_none_or(|m| m[2]);
            for r in 0..batch.num_rows() {
                let a = amt_on.then(|| amts.value(r));
                let n = note_on.then(|| (!notes.is_null(r)).then(|| notes.value(r).to_string()));
                self.staged.push((ids.value(r), a, n));
            }
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let tok = epoch_id.to_le_bytes().to_vec();
        let ops = std::mem::take(&mut self.staged);
        self.prepared.lock().unwrap().insert(tok.clone(), ops);
        Ok(PreparedToken(tok))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        if self.fail_next_commit_protocol.swap(false, Ordering::AcqRel) {
            return Err(ConnectorError::Protocol("injected transient 2PC commit failure".into()));
        }
        let ops = self.prepared.lock().unwrap().remove(&token.0).unwrap_or_default();
        let mut g = self.rows.lock().unwrap();
        for (id, amt_opt, note_opt) in ops {
            let ent = g.entry(id).or_insert((0, None));
            if let Some(a) = amt_opt {
                ent.0 = a;
            }
            if let Some(n) = note_opt {
                ent.1 = n;
            }
        }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, tok: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        if let Some(t) = tok {
            self.prepared.lock().unwrap().remove(&t.0);
        }
        Ok(())
    }
}

fn mk_partial_cb(
    pid: u32,
    ord: u32,
    ep: u64,
    rows: &[(i64, i64, Option<&str>)],
    mask: Option<Vec<bool>>,
) -> ChangelogBatch {
    let rb = RecordBatch::try_new(
        FaultyPartial2pcSink::schema(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, ord, 0, ep, ep as i64 * 10, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap();
    let cb = ChangelogBatch::from_deltaring(qb);
    match mask {
        Some(m) => cb.with_changed_cols(m),
        None => cb,
    }
}

#[test]
fn r6_p1_3_2pc_partial_update_w2_failure_invalidates_fp_immediately_direct_and_group_commit() {
    // (a) Direct commit_changelog_epoch_timed with CrashAfterManifestBeforeCommit on Epoch 2 partial update
    {
        let dir = ScopedTempDir::new("r6_p1_3_direct");
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 603, ..Default::default() };
        let tid = TableId::new("public", "docs");
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let spec = TableSpec::new(tid.clone(), FaultyPartial2pcSink::schema(), vec!["id".into()]);
        let rows: PartialRowMap = Arc::new(Mutex::new(BTreeMap::new()));
        let prepared = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FaultyPartial2pcSink {
            tid: tid.clone(),
            schema: FaultyPartial2pcSink::schema(),
            rows: Arc::clone(&rows),
            prepared,
            staged: Vec::new(),
            fail_next_commit_protocol: Arc::new(AtomicBool::new(false)),
        };
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        };

        // Epoch 1: Full insert (1, 100, "keep")
        let cfg1 = SyncRunnerConfig { pipeline_id: 603, table_ord: ord, ..Default::default() };
        let cb1 = mk_partial_cb(603, ord, 1, &[(1, 100, Some("keep"))], None);
        commit_changelog_epoch_timed(
            &[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            prog.clone(), &cfg1, None, Some(&mut fp),
        )
        .unwrap();
        assert!(fingerprint_file_path(dir.path(), ord).exists());
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 1);

        // Epoch 2: Partial update fails in Window-2 AFTER Window-1 manifest save!
        let cfg2 = SyncRunnerConfig {
            pipeline_id: 603,
            table_ord: ord,
            fault_hook: SyncFaultHook::CrashAfterManifestBeforeCommit,
            ..Default::default()
        };
        let cb2 = mk_partial_cb(603, ord, 2, &[(1, 150, None)], Some(vec![true, true, false]));
        let err = commit_changelog_epoch_timed(
            &[cb2], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            prog.clone(), &cfg2, None, Some(&mut fp),
        )
        .unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)));
        assert!(!fp.is_enabled(), "fp MUST be disabled immediately after 2PC Window-1 save");
        assert!(!fingerprint_file_path(dir.path(), ord).exists(), "t1.bin MUST be purged at Window-1");
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 0, "Fjall keys MUST be purged at Window-1");
        assert!(!ckpt.table_numeric_checksums.contains_key(&tid.canonical_key()));

        // Epoch 3: Drains Epoch 2 and commits full insert (2, 200, "ok") using the SAME `fp`!
        let cb3 = mk_partial_cb(603, ord, 3, &[(2, 200, Some("ok"))], None);
        commit_changelog_epoch_timed(
            &[cb3], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            prog, &cfg1, None, Some(&mut fp),
        )
        .unwrap();
        assert_eq!(rows.lock().unwrap().get(&1), Some(&(150, Some("keep".into()))));
        assert_eq!(rows.lock().unwrap().get(&2), Some(&(200, Some("ok".into()))));
        assert!(!fingerprint_file_path(dir.path(), ord).exists(), "Epoch 3 MUST NOT recreate stale t1.bin");
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 0);
        assert!(
            !ckpt.table_numeric_checksums.contains_key(&tid.canonical_key()),
            "Epoch 3 MUST NOT write partial checksums {{\"amount\": 200M}}"
        );
    }

    // (b) MultiTableVoqDriver group-commit (2 tables, parallelism=2): table_a partial update fails
    //     sink.commit_epoch once with retryable Protocol error, then next round drains & commits Epoch 3!
    {
        let dir = ScopedTempDir::new("r6_p1_3_voq_group");
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let tid_a = TableId::new("public", "docs_a");
        let tid_b = TableId::new("public", "docs_b");
        let spec_a = TableSpec::new(tid_a.clone(), FaultyPartial2pcSink::schema(), vec!["id".into()]);
        let spec_b = TableSpec::new(tid_b.clone(), FaultyPartial2pcSink::schema(), vec!["id".into()]);
        let rows_a: PartialRowMap = Arc::new(Mutex::new(BTreeMap::new()));
        let rows_b: PartialRowMap = Arc::new(Mutex::new(BTreeMap::new()));
        let fail_a = Arc::new(AtomicBool::new(false));

        let mut driver = MultiTableVoqDriver::new(
            604,
            SourceCapabilities::default(),
            VoqConfig::default(),
            Arc::clone(&fjall),
            ckpt_store,
        )
        .unwrap()
        .with_table_parallelism(2);
        driver
            .register_table_sink(
                spec_a.clone(),
                Box::new(FaultyPartial2pcSink {
                    tid: tid_a.clone(),
                    schema: FaultyPartial2pcSink::schema(),
                    rows: Arc::clone(&rows_a),
                    prepared: Arc::new(Mutex::new(BTreeMap::new())),
                    staged: Vec::new(),
                    fail_next_commit_protocol: Arc::clone(&fail_a),
                }),
                WriteMode::Upsert,
            )
            .unwrap();
        driver
            .register_table_sink(
                spec_b.clone(),
                Box::new(FaultyPartial2pcSink {
                    tid: tid_b.clone(),
                    schema: FaultyPartial2pcSink::schema(),
                    rows: Arc::clone(&rows_b),
                    prepared: Arc::new(Mutex::new(BTreeMap::new())),
                    staged: Vec::new(),
                    fail_next_commit_protocol: Arc::new(AtomicBool::new(false)),
                }),
                WriteMode::Upsert,
            )
            .unwrap();
        let ord_a = driver.allocate_table_ordinal(&tid_a);
        let ord_b = driver.allocate_table_ordinal(&tid_b);
        let fp_a = TableFingerprintSession::open_or_init(
            dir.path(), ord_a, 0, &spec_a, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        let fp_b = TableFingerprintSession::open_or_init(
            dir.path(), ord_b, 0, &spec_b, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        driver.register_table_fingerprint(tid_a.clone(), fp_a);
        driver.register_table_fingerprint(tid_b.clone(), fp_b);

        // Epoch 1: Full inserts on both tables (group commit!)
        let mut cdc1 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
                CdcEvent::Data { xid: Some(1), table: tid_a.clone(), batch: mk_partial_cb(604, ord_a, 1, &[(1, 100, Some("keep"))], None), cursor: OpaqueCursor::from_u64(2) },
                CdcEvent::Data { xid: Some(1), table: tid_b.clone(), batch: mk_partial_cb(604, ord_b, 1, &[(10, 500, Some("b1"))], None), cursor: OpaqueCursor::from_u64(3) },
                CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 10 },
            ]),
        };
        let rep1 = driver.step_cdc_round(&mut cdc1, 16).unwrap();
        assert_eq!(rep1.table_epochs_committed, 2);
        assert!(fingerprint_file_path(dir.path(), ord_a).exists());
        assert!(fingerprint_file_path(dir.path(), ord_b).exists());

        // Epoch 2: table_a partial update fails sink.commit_epoch once (retryable Protocol error)
        // in group commit alongside table_b normal insert!
        fail_a.store(true, Ordering::Release);
        let mut cdc2 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(5), commit_ts_ms: 20 },
                CdcEvent::Data { xid: Some(2), table: tid_a.clone(), batch: mk_partial_cb(604, ord_a, 2, &[(1, 150, None)], Some(vec![true, true, false])), cursor: OpaqueCursor::from_u64(6) },
                CdcEvent::Data { xid: Some(2), table: tid_b.clone(), batch: mk_partial_cb(604, ord_b, 2, &[(20, 600, Some("b2"))], None), cursor: OpaqueCursor::from_u64(7) },
                CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(8), commit_ts_ms: 20 },
            ]),
        };
        let rep2 = driver.step_cdc_round(&mut cdc2, 16).unwrap();
        assert!(rep2.newly_quarantined.is_empty());
        assert!(!fingerprint_file_path(dir.path(), ord_a).exists(), "group-commit Window-1 MUST purge table_a fingerprint immediately");
        assert_eq!(count_fp_keys(fjall.as_ref(), ord_a, 16), 0);
        assert!(fingerprint_file_path(dir.path(), ord_b).exists(), "sibling table_b fingerprint must stay intact");

        // Epoch 3: Drains table_a pending Window-2 token and commits full insert (2, 200, "ok")!
        let mut cdc3 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 3, cursor: OpaqueCursor::from_u64(9), commit_ts_ms: 30 },
                CdcEvent::Data { xid: Some(3), table: tid_a.clone(), batch: mk_partial_cb(604, ord_a, 3, &[(2, 200, Some("ok"))], None), cursor: OpaqueCursor::from_u64(10) },
                CdcEvent::Commit { xid: 3, cursor: OpaqueCursor::from_u64(11), commit_ts_ms: 30 },
            ]),
        };
        let rep3 = driver.step_cdc_round(&mut cdc3, 16).unwrap();
        assert_eq!(rep3.table_epochs_committed, 1);
        assert_eq!(rows_a.lock().unwrap().get(&1), Some(&(150, Some("keep".into()))));
        assert_eq!(rows_a.lock().unwrap().get(&2), Some(&(200, Some("ok".into()))));
        assert!(!fingerprint_file_path(dir.path(), ord_a).exists(), "table_a MUST NOT emit corrupt epoch-3 fingerprint");
        assert_eq!(count_fp_keys(fjall.as_ref(), ord_a, 16), 0);
        let reloaded = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
        assert!(
            !reloaded.table_numeric_checksums.contains_key(&tid_a.canonical_key()),
            "table_a MUST NOT write bogus partial checksums after Window-2 drain"
        );
        assert_eq!(
            reloaded.table_numeric_checksums.get(&tid_b.canonical_key()).and_then(|m| m.get("amount")),
            Some(&1_100_000_000)
        );
    }
}

// =========================================================================
// #299 P1 #4: Shared Host for Reconcile & IncrementalBatch Verification
// =========================================================================

type SharedIncRows = Arc<Mutex<Vec<(i64, i64)>>>;

struct KvBatchSource {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    incremental_batch_rows: Option<SharedIncRows>,
    high_water: u64,
}

impl SourceMetadata for KvBatchSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities::default()
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.tid.clone()])
    }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), schema_id_amt(), vec!["id".into()]))
    }
}

impl SplitEnumerator for KvBatchSource {
    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(self.incremental_batch_rows.as_ref().map(|_| OpaqueCursor::from_u64(self.high_water)))
    }
    fn next_split(
        &mut self,
        _: &TableSpec,
        cur: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() {
            return Ok(None);
        }
        let empty = match &self.incremental_batch_rows {
            Some(inc) => inc.lock().unwrap().is_empty(),
            None => self.rows.lock().unwrap().is_empty(),
        };
        if empty {
            return Ok(None);
        }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for KvBatchSource {
    fn read_split(
        &mut self,
        _: &TableSpec,
        _: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let pairs: Vec<(i64, Option<i64>)> = match &self.incremental_batch_rows {
            Some(inc) => inc.lock().unwrap().iter().map(|&(k, v)| (k, Some(v))).collect(),
            None => self.rows.lock().unwrap().iter().map(|(&k, &v)| (k, Some(v))).collect(),
        };
        if pairs.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        Ok(Box::new(std::iter::once(Ok(mk_kv_batch(1, 1, 1, &pairs, None)))))
    }
}

struct KvHost {
    tid: TableId,
    src_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    inc_batch: Option<SharedIncRows>,
    high_water: u64,
}

impl JobConnectorHost for KvHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(KvBatchSource {
            tid: self.tid.clone(),
            rows: Arc::clone(&self.src_rows),
            incremental_batch_rows: self.inc_batch.clone(),
            high_water: self.high_water,
        }))
    }
    fn open_cdc_stream(
        &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(
        &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(TwoPhaseKvSink::new(
            target.clone(),
            Arc::clone(&self.dst_rows),
            Arc::new(Mutex::new(BTreeMap::new())),
        )))
    }
    fn open_sink_as_batch_source(
        &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(KvBatchSource {
            tid: target.clone(),
            rows: Arc::clone(&self.dst_rows),
            incremental_batch_rows: None,
            high_water: 0,
        }))
    }
    fn build_table_transform(
        &mut self, _: &JobSpec, _: &TableSpec, _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

fn make_kv_job_spec(dir: &ScopedTempDir, read_mode: &str, key_tracked: bool) -> JobSpec {
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: r6_p1_4\npipeline_id: 605\nread_mode: {read_mode}\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: {ckpt}/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: {ckpt}/out\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: {key_tracked}\n  vnode_buckets: 16\n\
         state:\n  checkpoint_dir: {ckpt}\n"
    );
    parse_job_yaml_expanded(&yaml).unwrap()
}

#[test]
fn r6_p1_4a_key_tracked_upsert_only_and_key_only_delete_clear_checksums_and_preserve_buckets() {
    let tid = TableId::new("public", "ledger");
    let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);

    // Case (i): Upsert-only UPDATE (+1 (1, 150), no -1) + Epoch 3 follow-up INSERT (3, 300)
    {
        let dir = ScopedTempDir::new("r6_p1_4a_upsert_only");
        let job = make_kv_job_spec(&dir, "full_snapshot", true);
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut driver = MultiTableVoqDriver::new(
            605, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
        )
        .unwrap();
        driver
            .register_table_sink(
                spec.clone(),
                Box::new(TwoPhaseKvSink::new(tid.clone(), Arc::clone(&sink_rows), Arc::new(Mutex::new(BTreeMap::new())))),
                WriteMode::Upsert,
            )
            .unwrap();
        let ord = driver.allocate_table_ordinal(&tid);
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);

        // Epoch 1: Insert (1, 100), (2, 200)
        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 1, &[(1, Some(100)), (2, Some(200))], None,
        ))
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Insert as u8]));
        let mut cdc1 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
                CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: cb1, cursor: OpaqueCursor::from_u64(2) },
                CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
            ]),
        };
        driver.step_cdc_round(&mut cdc1, 16).unwrap();
        assert_eq!(
            driver.checkpoint().table_numeric_checksums.get(&tid.canonical_key()).and_then(|m| m.get("amount")),
            Some(&300_000_000)
        );

        // Epoch 2: PG REPLICA IDENTITY DEFAULT / Mongo style UPDATE: +1 (1, 150) with NO -1!
        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(605, ord, 2, &[(1, Some(150))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8]));
        let mut cdc2 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
                CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: cb2, cursor: OpaqueCursor::from_u64(5) },
                CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
            ]),
        };
        driver.step_cdc_round(&mut cdc2, 16).unwrap();

        // KeyTracked buckets stay 100% accurate while numeric checksums are cleared!
        let loaded2 = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded2.table_epoch, 2);
        assert_eq!(loaded2.buckets, ground_truth_buckets(&[(1, 150), (2, 200)], 16));
        assert!(
            !driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()),
            "unpaired upsert-only update MUST clear table_numeric_checksums"
        );

        // Reconcile --mode auto falls back cleanly instead of reporting false drift!
        let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 150), (2, 200)])));
        let mut host = KvHost {
            tid: tid.clone(), src_rows: Arc::clone(&src_rows), dst_rows: Arc::clone(&sink_rows),
            inc_batch: None, high_water: 0,
        };
        let rep_auto = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Auto, ..Default::default() }).unwrap();
        assert!(rep_auto.all_matched, "Auto reconcile must match cleanly: {rep_auto:?}");
        assert_eq!(rep_auto.tables[0].mode_used, "live");
        let err_ckpt = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap_err();
        assert!(matches!(err_ckpt, ConnectorError::PreflightRejected(_)), "Checkpoint mode must reject missing checksums, got {err_ckpt}");

        // Epoch 3: Follow-up INSERT (3, 300) must NOT resurrect bogus partial checksums {id: 3M, amount: 300M}!
        let cb3 = ChangelogBatch::from_deltaring(mk_kv_batch(605, ord, 3, &[(3, Some(300))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8]));
        let mut cdc3 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 3, cursor: OpaqueCursor::from_u64(7), commit_ts_ms: 30 },
                CdcEvent::Data { xid: Some(3), table: tid.clone(), batch: cb3, cursor: OpaqueCursor::from_u64(8) },
                CdcEvent::Commit { xid: 3, cursor: OpaqueCursor::from_u64(9), commit_ts_ms: 30 },
            ]),
        };
        driver.step_cdc_round(&mut cdc3, 16).unwrap();
        let loaded3 = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded3.buckets, ground_truth_buckets(&[(1, 150), (2, 200), (3, 300)], 16));
        assert!(
            !driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()),
            "Epoch 3 insert after checksum invalidation must NOT write partial checksums"
        );
    }

    // Case (ii): Key-only / NULL-non-PK DELETE (-1 (2, NULL)) clears checksums while keeping exact buckets!
    {
        let dir = ScopedTempDir::new("r6_p1_4a_key_only_del");
        let job = make_kv_job_spec(&dir, "full_snapshot", true);
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut driver = MultiTableVoqDriver::new(
            605, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
        )
        .unwrap();
        driver
            .register_table_sink(
                spec.clone(),
                Box::new(TwoPhaseKvSink::new(tid.clone(), Arc::clone(&sink_rows), Arc::new(Mutex::new(BTreeMap::new())))),
                WriteMode::Upsert,
            )
            .unwrap();
        let ord = driver.allocate_table_ordinal(&tid);
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);

        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 1, &[(1, Some(100)), (2, Some(200))], None,
        ));
        let mut cdc1 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
                CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: cb1, cursor: OpaqueCursor::from_u64(2) },
                CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
            ]),
        };
        driver.step_cdc_round(&mut cdc1, 16).unwrap();

        // Key-only DELETE: -1 (id=2, amount=NULL)
        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 2, &[(2, None)], Some(vec![-1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8]));
        let mut cdc2 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
                CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: cb2, cursor: OpaqueCursor::from_u64(5) },
                CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
            ]),
        };
        driver.step_cdc_round(&mut cdc2, 16).unwrap();

        let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded.buckets, ground_truth_buckets(&[(1, 100)], 16));
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 1);
        assert!(
            !driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()),
            "key-only NULL-non-PK delete MUST clear table_numeric_checksums"
        );
        let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100)])));
        let mut host = KvHost {
            tid: tid.clone(), src_rows, dst_rows: Arc::clone(&sink_rows), inc_batch: None, high_water: 0,
        };
        let rep = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Auto, ..Default::default() }).unwrap();
        assert!(rep.all_matched, "Auto reconcile after key-only delete must match cleanly: {rep:?}");
        assert_eq!(rep.tables[0].mode_used, "live");
    }

    // Case (iii): Full before-image UPDATE (-1 old, +1 new) & DELETE (-1 full) preserve checkpoint checksums!
    {
        let dir = ScopedTempDir::new("r6_p1_4a_full_image");
        let job = make_kv_job_spec(&dir, "full_snapshot", true);
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let full_caps = SourceCapabilities { emits_full_before_image: true, ..Default::default() };
        let mut driver = MultiTableVoqDriver::new(
            605, full_caps, VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
        )
        .unwrap();
        driver
            .register_table_sink(
                spec.clone(),
                Box::new(TwoPhaseKvSink::new(tid.clone(), Arc::clone(&sink_rows), Arc::new(Mutex::new(BTreeMap::new())))),
                WriteMode::Upsert,
            )
            .unwrap();
        let ord = driver.allocate_table_ordinal(&tid);
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
        )
        .unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);

        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 1, &[(1, Some(100)), (2, Some(200))], None,
        ));
        let mut cdc1 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
                CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: cb1, cursor: OpaqueCursor::from_u64(2) },
                CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
            ]),
        };
        driver.step_cdc_round(&mut cdc1, 16).unwrap();

        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 2, &[(1, Some(100)), (1, Some(150)), (2, Some(200))], Some(vec![-1, 1, -1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![
            RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8, RowKind::Delete as u8,
        ]));
        let mut cdc2 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
                CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: cb2, cursor: OpaqueCursor::from_u64(5) },
                CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
            ]),
        };
        driver.step_cdc_round(&mut cdc2, 16).unwrap();

        let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 150)])));
        let mut host = KvHost {
            tid, src_rows, dst_rows: sink_rows, inc_batch: None, high_water: 0,
        };
        let rep = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
        assert!(rep.all_matched, "Full before-image UPDATE+DELETE must keep zero-scan checkpoint mode working: {rep:?}");
        assert_eq!(rep.tables[0].mode_used, "checkpoint");
    }
}

#[test]
fn r6_p1_4b_stateless_invalidates_on_no_before_image_cdc_and_incremental_upsert_reruns() {
    let tid = TableId::new("public", "ledger");
    let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);

    // (i) StatelessFullImage (!key_tracked) CDC UPDATE / DELETE when !emits_full_before_image
    for (label, is_delete) in [("cdc_update", false), ("cdc_delete", true)] {
        let dir = ScopedTempDir::new(&format!("r6_p1_4b_{label}"));
        let job = make_kv_job_spec(&dir, "full_snapshot", false);
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut driver = MultiTableVoqDriver::new(
            605, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
        )
        .unwrap();
        driver
            .register_table_sink(
                spec.clone(),
                Box::new(TwoPhaseKvSink::new(tid.clone(), Arc::clone(&sink_rows), Arc::new(Mutex::new(BTreeMap::new())))),
                WriteMode::Upsert,
            )
            .unwrap();
        let ord = driver.allocate_table_ordinal(&tid);
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, None, Vec::new(),
        )
        .unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);

        // Epoch 1: pure Insert -> StatelessFullImage stays valid
        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(
            605, ord, 1, &[(1, Some(100)), (2, Some(200))], None,
        ))
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Insert as u8]));
        let mut cdc1 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
                CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: cb1, cursor: OpaqueCursor::from_u64(2) },
                CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
            ]),
        };
        driver.step_cdc_round(&mut cdc1, 16).unwrap();
        assert!(fingerprint_file_path(dir.path(), ord).exists());

        // Epoch 2: CDC UPDATE or DELETE with !emits_full_before_image -> MUST invalidate & disable session!
        let cb2 = if is_delete {
            ChangelogBatch::from_deltaring(mk_kv_batch(605, ord, 2, &[(2, None)], Some(vec![-1])))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8]))
        } else {
            ChangelogBatch::from_deltaring(mk_kv_batch(605, ord, 2, &[(1, Some(150))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8]))
        };
        let mut cdc2 = ScriptedCdc {
            events: VecDeque::from(vec![
                CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
                CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: cb2, cursor: OpaqueCursor::from_u64(5) },
                CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
            ]),
        };
        driver.step_cdc_round(&mut cdc2, 16).unwrap();
        assert!(
            !fingerprint_file_path(dir.path(), ord).exists(),
            "{label}: StatelessFullImage MUST purge t1.bin on !emits_full_before_image update/delete"
        );
        assert!(!driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()));

        let src_rows = Arc::new(Mutex::new(if is_delete {
            BTreeMap::from([(1, 100)])
        } else {
            BTreeMap::from([(1, 150), (2, 200)])
        }));
        let mut host = KvHost {
            tid: tid.clone(), src_rows, dst_rows: Arc::clone(&sink_rows), inc_batch: None, high_water: 0,
        };
        let rep_auto = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Auto, ..Default::default() }).unwrap();
        assert!(rep_auto.all_matched, "{label}: Auto reconcile must fall back cleanly to live");
        assert_eq!(rep_auto.tables[0].mode_used, "live");
        let err_ckpt = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap_err();
        assert!(matches!(err_ckpt, ConnectorError::PreflightRejected(_)));
    }

    // (ii) IncrementalBatch + WriteMode::Upsert re-runs:
    //      - StatelessFullImage (!key_tracked) invalidates/disables session on Run 2
    //      - KeyTracked keeps accurate t1.bin buckets while clearing table_numeric_checksums!
    for key_tracked in [false, true] {
        let dir = ScopedTempDir::new(&format!("r6_p1_4b_inc_kt_{key_tracked}"));
        let job = make_kv_job_spec(&dir, "incremental_batch", key_tracked);
        let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
        let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let inc_batch = Arc::new(Mutex::new(vec![(1, 100), (2, 200)]));
        let mut host = KvHost {
            tid: tid.clone(),
            src_rows: Arc::clone(&src_rows),
            dst_rows: Arc::clone(&dst_rows),
            inc_batch: Some(Arc::clone(&inc_batch)),
            high_water: 10,
        };

        // Run 1: Initial incremental batch -> checkpoint mode matches!
        JobRunner::run(&job, None, &mut host, &JobControlSignals::default()).unwrap();
        let rep1 = run_job_reconcile(
            &job,
            &mut KvHost {
                tid: tid.clone(), src_rows: Arc::clone(&src_rows), dst_rows: Arc::clone(&dst_rows),
                inc_batch: None, high_water: 0,
            },
            &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() },
        )
        .unwrap();
        assert!(rep1.all_matched);
        assert_eq!(rep1.tables[0].mode_used, "checkpoint");

        // Run 2: Incremental re-run updates PK=1 -> 150 (upsert-only, NO -1 before-image!)
        src_rows.lock().unwrap().insert(1, 150);
        *inc_batch.lock().unwrap() = vec![(1, 150)];
        host.high_water = 20;
        JobRunner::run(&job, None, &mut host, &JobControlSignals::default()).unwrap();

        let ck2 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
        let ord = *ck2.state.table_ordinals.get(&tid.canonical_key()).unwrap();
        assert!(!ck2.table_numeric_checksums.contains_key(&tid.canonical_key()));
        if key_tracked {
            let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
            assert_eq!(loaded.buckets, ground_truth_buckets(&[(1, 150), (2, 200)], 16));
        } else {
            assert!(
                !fingerprint_file_path(dir.path(), ord).exists(),
                "StatelessFullImage MUST invalidate & remove t1.bin on IncrementalBatch+Upsert re-run"
            );
        }

        let mut rec_host = KvHost {
            tid: tid.clone(), src_rows: Arc::clone(&src_rows), dst_rows: Arc::clone(&dst_rows),
            inc_batch: None, high_water: 0,
        };
        let rep2 = run_job_reconcile(&job, &mut rec_host, &ReconcileOptions { mode: ReconcileMode::Auto, ..Default::default() }).unwrap();
        assert!(rep2.all_matched, "Auto reconcile after IncrementalBatch re-run (kt={key_tracked}) must match cleanly");
        assert_eq!(rep2.tables[0].mode_used, "live");
        let err_ckpt = run_job_reconcile(&job, &mut rec_host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap_err();
        assert!(matches!(err_ckpt, ConnectorError::PreflightRejected(_)));
    }
}
