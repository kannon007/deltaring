//! Round 7 P0/P1 Regression Tests (`#319` #1-#4 + `#320` #1) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    commit_changelog_epoch_timed, decode_fingerprint_file, fingerprint_file_path,
    SyncRunnerConfig,
};
use deltaring_connector::{
    parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage, CdcEvent, ChangelogBatch,
    CommitGuarantee, ConnectorError, CursorFence, FingerprintMode, FsSyncCheckpointStore,
    JobConnectorHost, JobControlSignals, JobRunner, JobSpec, ManagedBatchSource, ManagedTableSink,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreRingBatchEnricher, PreparedToken, ReconcileMode, ReconcileOptions,
    RingTransformStage, RowKind, SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, SyncCheckpointStore, SyncPhase, TableFingerprintSession, TableId,
    TableSchemaPlan, TableSpec, TableSyncProgress, TransactionalTableSink, VNodeFingerprintTracker,
    VoqConfig, VoqCoordinator, WriteMode, FINGERPRINT_OPERATOR_ID,
};
use deltaring_core::{frame_flags, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};
use deltaring_ring::{DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore, VNodeState};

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

fn sink_caps(ordered: bool, partial: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: ordered,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: partial,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

// =========================================================================
// #319 P0 #1: RingTransformStage row-meta propagation + fail-closed checks
// =========================================================================

struct DlqBadEmailCartridge;

impl OperatorCartridge for DlqBadEmailCartridge {
    fn contract(&self) -> deltaring_core::CartridgeContract {
        deltaring_core::CartridgeContract {
            name: "dlq_bad_email",
            read_columns: &["email"],
            write_columns: &["email"],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let sc = batch.payload.schema();
        let email_idx = sc.index_of("email").unwrap();
        let emails = batch
            .payload
            .column(email_idx)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let mut dlq = LazyDlqBuilder::new(batch.num_rows());
        let mut out_vals: Vec<Option<String>> = Vec::with_capacity(batch.num_rows());
        for r in 0..batch.num_rows() {
            if emails.is_null(r) {
                out_vals.push(None);
            } else if emails.value(r).starts_with("BAD:") {
                dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
                out_vals.push(None);
            } else {
                out_vals.push(Some(format!("masked:{}", emails.value(r))));
            }
        }
        let mut cols = batch.payload.columns().to_vec();
        cols[email_idx] = Arc::new(StringViewArray::from(out_vals));
        batch.payload = RecordBatch::try_new(sc, cols).map_err(CoreError::Arrow)?;
        let (mask, mut entries) = dlq.finish();
        if let Some(m) = mask {
            batch.dlq_mask = Some(m);
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        Ok(batch)
    }
}

struct AppendTagEnricher {
    in_cols: Vec<String>,
}

impl PreRingBatchEnricher for AppendTagEnricher {
    fn enrich_batch(&mut self, mut batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
        let n = batch.num_rows();
        let mut fields: Vec<Arc<Field>> = batch.payload.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("tag", DataType::Utf8View, true)));
        let mut cols = batch.payload.columns().to_vec();
        cols.push(Arc::new(StringViewArray::from(vec![Some("enriched"); n])));
        batch.payload = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
        Ok(batch)
    }

    fn output_column_name(&self) -> Option<&str> {
        Some("tag")
    }

    fn input_columns(&self) -> &[String] {
        &self.in_cols
    }
}

#[test]
fn r7_p0_1_ring_stage_preserves_changed_cols_mask_row_kinds_and_key_only_deletes() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
        Field::new("bio", DataType::Utf8View, true),
    ]));
    let tid = TableId::new("public", "users");

    // 1. 1:1 stateless stage with enricher (reads `email`, adds `tag`) + ring DLQ on bad email.
    let fc_cols = Arc::new(RwLock::new(BTreeSet::new()));
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(DlqBadEmailCartridge)], None);
    let mut stage = RingTransformStage::new(71, 1, false, rt, None)
        .with_pre_enricher(Box::new(AppendTagEnricher { in_cols: vec!["email".into()] }))
        .with_fail_closed_mask_cols(Arc::clone(&fc_cols))
        .with_partial_mask_passthrough(BTreeSet::from(["email".to_string()]));

    // Mixed RowKind batch with ring DLQ on row 0 (`BAD:`) + partial mask `[true, true, false]`.
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 2])),
            Arc::new(StringViewArray::from(vec![Some("BAD:corrupt"), Some("old@x.test"), Some("new@x.test")])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None, None])),
        ],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(71, 1, 0, 1, 100, 1, 3),
        rb,
        None,
        Some(ScalarBuffer::from(vec![1i32, -1, 1])),
    )
    .unwrap();
    let cb_partial = ChangelogBatch::from_deltaring(qb)
        .with_row_kinds(ScalarBuffer::from(vec![
            RowKind::Insert as u8,
            RowKind::UpdateBefore as u8,
            RowKind::UpdateAfter as u8,
        ]))
        .with_changed_cols(vec![true, true, false]);

    // Also include a KEY_ONLY_DELETES batch in the same epoch.
    let del_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![9])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    let mut del_env = FrameEnvelope::new_data(71, 1, 0, 1, 100, 1, 1);
    del_env.flags |= frame_flags::KEY_ONLY_DELETES;
    let cb_del = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(del_env, del_rb, None, Some(ScalarBuffer::from(vec![-1i32]))).unwrap(),
    )
    .with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8]));

    let tr = stage.transform_and_stage_epoch(&tid, 1, &[cb_partial, cb_del]).unwrap();
    assert_eq!(tr.batches.len(), 2);
    assert_eq!(tr.dlq_batches.len(), 1);
    assert_eq!(tr.dlq_batches[0].num_rows(), 1);

    // Output batch 0: mask extended to `[true, true, false, true]` (added `tag` = true, `bio` = false!),
    // and row_kinds filtered by ring DLQ mask to `[UpdateBefore, UpdateAfter]`!
    assert_eq!(tr.batches[0].changed_cols_mask.as_deref(), Some(&[true, true, false, true][..]));
    assert_eq!(
        tr.batches[0].row_kinds.as_deref(),
        Some(&[RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8][..])
    );

    // Output batch 1: KEY_ONLY_DELETES flag and Delete RowKind survive intact!
    assert_ne!(
        tr.batches[1].batch.envelope.flags & frame_flags::KEY_ONLY_DELETES,
        0,
        "KEY_ONLY_DELETES flag MUST survive RingTransformStage"
    );
    assert_eq!(tr.batches[1].row_kinds.as_deref(), Some(&[RowKind::Delete as u8][..]));

    // 2. Dynamic fail-closed column (`bio`) omitted (`false`) MUST fail closed!
    stage.register_fail_closed_mask_columns(&["bio".into()]).unwrap();
    let rb2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringViewArray::from(vec![Some("ok@x.test")])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    let cb_omitted_fc = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(71, 1, 0, 2, 200, 1, 1), rb2, None, None).unwrap(),
    )
    .with_changed_cols(vec![true, true, false]);
    let err = stage
        .transform_and_stage_epoch(&tid, 2, std::slice::from_ref(&cb_omitted_fc))
        .err()
        .unwrap();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)));

    // 3. Non-1:1 / stateful stage MUST fail closed on partial-mask input!
    let rt_stateful = DeterministicRingRuntime::new(None, Vec::new(), None);
    let mut stateful_stage = RingTransformStage::new(71, 2, true, rt_stateful, None);
    let err_st = stateful_stage.transform_and_stage_epoch(&tid, 1, &[cb_omitted_fc]).err().unwrap();
    assert!(matches!(err_st, ConnectorError::PreflightRejected(_)));
}

// =========================================================================
// Shared Mock Sink / Source Helpers for #319 P1 #2-#4
// =========================================================================

#[derive(Clone, Default)]
struct StagedOps {
    overwrite: bool,
    ops: Vec<(bool, i64, i64)>, // (is_upsert, id, amount)
}

struct FlexKvSink {
    tid: TableId,
    ordered: bool,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    prepared: Arc<Mutex<BTreeMap<Vec<u8>, StagedOps>>>,
    active: StagedOps,
}

impl FlexKvSink {
    fn new(tid: TableId, ordered: bool, rows: Arc<Mutex<BTreeMap<i64, i64>>>) -> Self {
        Self {
            tid,
            ordered,
            rows,
            prepared: Arc::new(Mutex::new(BTreeMap::new())),
            active: StagedOps::default(),
        }
    }
}

impl SinkSchemaAdmin for FlexKvSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(self.ordered, false)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), schema_id_amt(), vec!["id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for FlexKvSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkSchemaAdmin::capabilities(self)
    }
    fn table_id(&self) -> &TableId {
        &self.tid
    }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active = StagedOps { overwrite: mode == WriteMode::OverwriteTable, ops: Vec::new() };
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.active.ops.push((true, ids.value(r), amts.value(r)));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.active.ops.push((false, ids.value(r), 0));
                }
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                let b = &cb.batch.payload;
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let ops = b
                    .column_by_name("__op")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::UInt8Array>()
                    .unwrap();
                for r in 0..b.num_rows() {
                    if ops.value(r) == 1 {
                        self.active.ops.push((false, ids.value(r), 0));
                    } else {
                        self.active.ops.push((true, ids.value(r), amts.value(r)));
                    }
                }
                Ok(b.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let tok = epoch_id.to_le_bytes().to_vec();
        self.prepared.lock().unwrap().insert(tok.clone(), std::mem::take(&mut self.active));
        Ok(PreparedToken(tok))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let ops = self.prepared.lock().unwrap().remove(&token.0).unwrap_or_default();
        let mut g = self.rows.lock().unwrap();
        if ops.overwrite {
            g.clear();
        }
        for (is_up, id, amt) in ops.ops {
            if is_up {
                g.insert(id, amt);
            } else {
                g.remove(&id);
            }
        }
        Ok(SinkReceipt {
            sink_kind: "flex_kv",
            epoch_or_version: u64::from_le_bytes(token.0.as_slice().try_into().unwrap()),
            physical_rows_written: g.len() as u64,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, tok: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active = StagedOps::default();
        if let Some(t) = tok {
            self.prepared.lock().unwrap().remove(&t.0);
        }
        Ok(())
    }
}

struct ScriptedCdc {
    events: VecDeque<CdcEvent>,
    fence: u64,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(self.fence) })
    }
}

// =========================================================================
// #319 P1 #2: TableScopedMutexCheckpointStore clears removed checksums
// =========================================================================

struct MultiTableBackfillSource {
    splits: BTreeMap<TableId, Vec<Vec<(i64, i64)>>>,
    caps: BTreeMap<TableId, SourceCapabilities>,
}

impl SourceMetadata for MultiTableBackfillSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: false,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        }
    }
    fn table_capabilities(&mut self, table: &TableId) -> Result<SourceCapabilities, ConnectorError> {
        Ok(self.caps.get(table).copied().unwrap_or_else(|| self.capabilities()))
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.splits.keys().cloned().collect())
    }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), schema_id_amt(), vec!["id".into()]))
    }
}

impl SplitEnumerator for MultiTableBackfillSource {
    fn next_split(
        &mut self,
        table: &TableSpec,
        cur: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let idx = cur.map_or(0, |c| c.0[0] as usize);
        let list = self.splits.get(&table.id).map(Vec::as_slice).unwrap_or(&[]);
        if idx >= list.len() {
            return Ok(None);
        }
        Ok(Some((
            SplitDesc { split_id: (idx + 1) as u64, payload: vec![idx as u8] },
            SplitCursor(vec![(idx + 1) as u8]),
        )))
    }
}

impl SplitReader for MultiTableBackfillSource {
    fn read_split(
        &mut self,
        table: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>>>, ConnectorError>
    {
        let idx = split.payload[0] as usize;
        let rows = self.splits.get(&table.id).and_then(|v| v.get(idx)).cloned().unwrap_or_default();
        let pairs: Vec<(i64, Option<i64>)> = rows.into_iter().map(|(k, v)| (k, Some(v))).collect();
        Ok(Box::new(std::iter::once(Ok(mk_kv_batch(1, 1, split.split_id, &pairs, None)))))
    }
}

type TableSplitsMap = Arc<Mutex<BTreeMap<TableId, Vec<Vec<(i64, i64)>>>>>;
type TableSinkRowsMap = Arc<Mutex<BTreeMap<TableId, Arc<Mutex<BTreeMap<i64, i64>>>>>>;

struct MultiTableHost {
    src_splits: TableSplitsMap,
    caps: Arc<Mutex<BTreeMap<TableId, SourceCapabilities>>>,
    sink_rows: TableSinkRowsMap,
    cdc_events: Arc<Mutex<VecDeque<CdcEvent>>>,
    stop_after_empty_cdc: Option<JobControlSignals>,
    reload_after_polls: Option<(usize, JobControlSignals, std::path::PathBuf, String)>,
}

struct SignalingCdc {
    events: Arc<Mutex<VecDeque<CdcEvent>>>,
    stop_sig: Option<JobControlSignals>,
    reload_step: Option<(usize, usize, JobControlSignals, std::path::PathBuf, String)>,
}

impl MultiplexedCdcStream for SignalingCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some((ref mut polls, trigger_at, ref sig, ref path, ref new_yaml)) = self.reload_step {
            *polls += 1;
            if *polls == trigger_at {
                fs::write(path, new_yaml)?;
                sig.request_reload();
            }
        }
        if let Some(ev) = self.events.lock().unwrap().pop_front() {
            return Ok(Some(ev));
        }
        if let Some(ref sig) = self.stop_sig {
            let still_pending = self.reload_step.as_ref().is_some_and(|(p, at, ..)| p < at);
            if !still_pending {
                sig.request_shutdown();
            }
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) })
    }
}

impl JobConnectorHost for MultiTableHost {
    fn open_batch_source(
        &mut self,
        _: &SourceConfig,
        _: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MultiTableBackfillSource {
            splits: self.src_splits.lock().unwrap().clone(),
            caps: self.caps.lock().unwrap().clone(),
        }))
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        _: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(SignalingCdc {
            events: Arc::clone(&self.cdc_events),
            stop_sig: self.stop_after_empty_cdc.clone(),
            reload_step: self
                .reload_after_polls
                .clone()
                .map(|(at, sig, p, y)| (0, at, sig, p, y)),
        }))
    }
    fn open_table_sink(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let mut g = self.sink_rows.lock().unwrap();
        let rows = Arc::clone(g.entry(target.clone()).or_insert_with(|| Arc::new(Mutex::new(BTreeMap::new()))));
        Ok(Box::new(FlexKvSink::new(target.clone(), false, rows)))
    }
    fn build_table_transform(
        &mut self,
        _: &JobSpec,
        _: &TableSpec,
        _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
    fn open_sink_as_batch_source(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let rows_map = self
            .sink_rows
            .lock()
            .unwrap()
            .get(target)
            .map(|r| r.lock().unwrap().clone())
            .unwrap_or_default();
        let rows_vec: Vec<(i64, i64)> = rows_map.into_iter().collect();
        let mut splits = BTreeMap::new();
        splits.insert(target.clone(), vec![rows_vec]);
        Ok(Box::new(MultiTableBackfillSource { splits, caps: BTreeMap::new() }))
    }
}

#[test]
fn r7_p1_2_scoped_checkpoint_store_removes_cleared_numeric_checksums_during_parallel_backfill() {
    let dir = ScopedTempDir::new("r7_p1_2_scoped_checksum_clear");
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");

    let yaml = format!(
        "version: 1\nname: r7_p1_2_job\npipeline_id: 702\nread_mode: snapshot_then_cdc\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [\"public.t1\", \"public.t2\"]\n\
         limits:\n  table_parallelism: 2\n  snapshot_parallelism: 1\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n  checksum_columns: [amount]\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 5\n",
        dir.path().to_string_lossy().replace('\\', "/")
    );
    let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
    let signals = JobControlSignals::new(None);

    // t1: Split 1 inserts (1, 100), Split 2 updates existing PK (1, 150) -> invalidates t1 checksum!
    // t2: Split 1 inserts (10, 500) -> keeps exact t2 checksum {amount: 500e6}!
    let mut splits = BTreeMap::new();
    splits.insert(t1.clone(), vec![vec![(1, 100)], vec![(1, 150)]]);
    splits.insert(t2.clone(), vec![vec![(10, 500)]]);
    let mut host = MultiTableHost {
        src_splits: Arc::new(Mutex::new(splits)),
        caps: Arc::new(Mutex::new(BTreeMap::new())),
        sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
        cdc_events: Arc::new(Mutex::new(VecDeque::new())),
        stop_after_empty_cdc: Some(signals.clone()),
        reload_after_polls: None,
    };

    JobRunner::run(&spec, None, &mut host, &signals).unwrap();

    let ckpt = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(
        !ckpt.table_numeric_checksums.contains_key(&t1.canonical_key()),
        "TableScopedMutexCheckpointStore::save MUST remove cleared checksum entry for t1"
    );
    assert_eq!(
        ckpt.table_numeric_checksums.get(&t2.canonical_key()).and_then(|m| m.get("amount")),
        Some(&500_000_000),
        "sibling table t2 checksum MUST remain intact"
    );

    // Update source view to post-backfill ground truth `(1, 150)` and `(10, 500)` and run reconcile --mode auto!
    {
        let mut g = host.src_splits.lock().unwrap();
        g.insert(t1.clone(), vec![vec![(1, 150)]]);
        g.insert(t2.clone(), vec![vec![(10, 500)]]);
    }
    let rec = run_job_reconcile(
        &spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Auto, repair: false, ..Default::default() },
    )
    .unwrap();
    assert!(
        rec.all_matched,
        "reconcile --mode auto MUST report all_matched=true (no false drift from stale Split-1 checksum): {rec:?}"
    );
}

// =========================================================================
// #319 P1 #3: StatelessFullImage overlap catchup, mixed-weight dup PK,
//             Delete+UpdateAfter, and SIGHUP per-table emits_full_before_image
// =========================================================================

#[test]
fn r7_p1_3a_stateless_fingerprint_invalidates_during_catching_up_to_fence_serial_and_parallel() {
    for parallelism in [1usize, 2usize] {
        let dir = ScopedTempDir::new(&format!("r7_p1_3a_overlap_p{parallelism}"));
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
        let tid = TableId::new("public", "orders");
        let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
        let rows = Arc::new(Mutex::new(BTreeMap::from([(1i64, 100i64)])));

        // Pre-seed checkpoint after non-exported snapshot: t1.bin has (1, 100), checksum=100M,
        // phase = CatchingUpToFence (low=10, high=20).
        {
            let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
            let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 703, committed_epoch: 1, ..Default::default() };
            let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
            ckpt.table_epochs.insert(tid.canonical_key(), 1);
            let mut fp = TableFingerprintSession::open_or_init(
                dir.path(), ord, 0, &spec, 16, None, vec!["amount".into()],
            )
            .unwrap()
            .with_emits_full_before_image(true);
            let b1 = mk_kv_batch(703, ord, 1, &[(1, Some(100))], None);
            let mut sums = BTreeMap::new();
            fp.stage_epoch_upsert_delete(1, &[], &[], &[&b1], &mut sums).unwrap();
            fp.publish_staged().unwrap();
            ckpt.table_numeric_checksums.insert(tid.canonical_key(), sums);
            ckpt.state.table_progress.insert(
                tid.canonical_key(),
                TableSyncProgress {
                    phase: SyncPhase::CatchingUpToFence,
                    split_cursor: None,
                    inflight_splits: Vec::new(),
                    high_fence: Some(OpaqueCursor::from_u64(20)),
                    committed_cursor: Some(OpaqueCursor::from_u64(10)),
                },
            );
            ckpt_store.save(&ckpt).unwrap();
        }

        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let src_caps = SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: false,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        };
        let mut driver = MultiTableVoqDriver::new(703, src_caps, VoqConfig::default(), Arc::clone(&fjall), ckpt_store)
            .unwrap()
            .with_table_parallelism(parallelism);
        driver
            .register_table_sink(spec.clone(), Box::new(FlexKvSink::new(tid.clone(), false, Arc::clone(&rows))), WriteMode::Upsert)
            .unwrap();
        let ord = driver.allocate_table_ordinal(&tid);
        let fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 1, &spec, 16, None, vec!["amount".into()],
        )
        .unwrap();
        driver.register_table_fingerprint_with_caps(tid.clone(), fp, true);

        // CDC replays overlapping RowKind::Insert (1, 100) at cursor=15 (< high_fence=20)!
        let cb_overlap = ChangelogBatch::from_deltaring(mk_kv_batch(703, ord, 2, &[(1, Some(100))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8]));
        let mut cdc = ScriptedCdc {
            fence: 20,
            events: VecDeque::from(vec![CdcEvent::Data {
                xid: None,
                table: tid.clone(),
                batch: cb_overlap,
                cursor: OpaqueCursor::from_u64(15),
            }]),
        };
        driver.step_cdc_round(&mut cdc, 8).unwrap();

        assert_eq!(*rows.lock().unwrap(), BTreeMap::from([(1, 100)]));
        assert!(
            !fingerprint_file_path(dir.path(), ord).exists(),
            "parallelism={parallelism}: StatelessFullImage MUST invalidate during CatchingUpToFence overlap"
        );
        assert!(
            !driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()),
            "parallelism={parallelism}: overlap replay MUST clear table_numeric_checksums instead of double-counting"
        );
    }
}

#[test]
fn r7_p1_3b_stateless_fingerprint_invalidates_mixed_weight_dup_pk_and_delete_plus_unpaired_update_after() {
    let tid = TableId::new("public", "ledger");
    let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    };

    // (i) Mixed-weight epoch: Delete on PK=1 (-1) + duplicate positive PK=2 (+1, +1) -> MUST invalidate!
    {
        let dir = ScopedTempDir::new("r7_p1_3b_mixed_dup");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 704, ..Default::default() };
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FlexKvSink::new(tid.clone(), false, Arc::clone(&rows));
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, None, vec!["amount".into()],
        )
        .unwrap()
        .with_emits_full_before_image(true);
        let cfg = SyncRunnerConfig { pipeline_id: 704, table_ord: ord, read_mode: deltaring_connector::ReadMode::CdcOnly, ..Default::default() };

        // Epoch 1: insert PK=1 (100)
        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(704, ord, 1, &[(1, Some(100))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8]));
        commit_changelog_epoch_timed(&[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        assert!(fp.is_enabled());

        // Epoch 2: Delete(1, 100) + Insert(2, 200) + Insert(2, 250) -> duplicate positive PK=2 despite -1 on PK=1!
        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(
            704, ord, 2, &[(1, Some(100)), (2, Some(200)), (2, Some(250))], Some(vec![-1, 1, 1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![
            RowKind::Delete as u8,
            RowKind::Insert as u8,
            RowKind::Insert as u8,
        ]));
        commit_changelog_epoch_timed(&[cb2], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        assert!(!fp.is_enabled(), "mixed-weight epoch with duplicate positive PK MUST invalidate StatelessFullImage");
        assert!(!fingerprint_file_path(dir.path(), ord).exists());
        assert!(!ckpt.table_numeric_checksums.contains_key(&tid.canonical_key()));
    }

    // (ii) 1 Delete (-1, RowKind::Delete) + 1 unpaired UpdateAfter (+1, RowKind::UpdateAfter) -> MUST invalidate!
    {
        let dir = ScopedTempDir::new("r7_p1_3b_del_ua");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 705, ..Default::default() };
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FlexKvSink::new(tid.clone(), false, Arc::clone(&rows));
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, None, vec!["amount".into()],
        )
        .unwrap()
        .with_emits_full_before_image(true);
        let cfg = SyncRunnerConfig { pipeline_id: 705, table_ord: ord, read_mode: deltaring_connector::ReadMode::CdcOnly, ..Default::default() };

        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(705, ord, 1, &[(1, Some(100)), (2, Some(200))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Insert as u8]));
        commit_changelog_epoch_timed(&[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        assert!(fp.is_enabled());

        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(
            705, ord, 2, &[(1, Some(100)), (2, Some(250))], Some(vec![-1, 1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8, RowKind::UpdateAfter as u8]));
        commit_changelog_epoch_timed(&[cb2], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        assert!(!fp.is_enabled(), "Delete + unpaired UpdateAfter MUST invalidate StatelessFullImage");
        assert!(!fingerprint_file_path(dir.path(), ord).exists());
        assert!(!ckpt.table_numeric_checksums.contains_key(&tid.canonical_key()));
    }

    // (iii) Control: valid Insert + UpdateBefore + UpdateAfter on PK=1 stays enabled & exact!
    {
        let dir = ScopedTempDir::new("r7_p1_3b_valid_ctrl");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 706, ..Default::default() };
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FlexKvSink::new(tid.clone(), false, Arc::clone(&rows));
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, 16, None, vec!["amount".into()],
        )
        .unwrap()
        .with_emits_full_before_image(true);
        let cfg = SyncRunnerConfig { pipeline_id: 706, table_ord: ord, read_mode: deltaring_connector::ReadMode::CdcOnly, ..Default::default() };

        let cb = ChangelogBatch::from_deltaring(mk_kv_batch(
            706, ord, 1, &[(1, Some(100)), (1, Some(100)), (1, Some(200))], Some(vec![1, -1, 1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![
            RowKind::Insert as u8,
            RowKind::UpdateBefore as u8,
            RowKind::UpdateAfter as u8,
        ]));
        commit_changelog_epoch_timed(&[cb], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg, None, Some(&mut fp)).unwrap();
        assert!(fp.is_enabled());
        let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded.buckets, ground_truth_buckets(&[(1, 200)], 16));
        assert_eq!(ckpt.table_numeric_checksums[&tid.canonical_key()]["amount"], 200_000_000);
    }
}

#[test]
fn r7_p1_3c_sighup_dynamic_add_stamps_per_table_emits_full_before_image() {
    let dir = ScopedTempDir::new("r7_p1_3c_sighup_caps");
    let t_full = TableId::new("public", "t_full");
    let t_def = TableId::new("public", "t_default");
    let yaml_path = dir.path().join("job.yaml");

    let mk_yaml = |inc: &str| {
        format!(
            "version: 1\nname: r7_p1_3c_job\npipeline_id: 707\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             tables:\n  include: [{inc}]\n\
             reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: false\n  vnode_buckets: 16\n  checksum_columns: [amount]\n\
             state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 5\n",
            dir.path().to_string_lossy().replace('\\', "/")
        )
    };
    let yaml_v1 = mk_yaml("\"public.t_full\"");
    let yaml_v2 = mk_yaml("\"public.t_full\", \"public.t_default\"");
    fs::write(&yaml_path, &yaml_v1).unwrap();
    let spec: JobSpec = parse_job_yaml_expanded(&yaml_v1).unwrap();
    let signals = JobControlSignals::new(None);

    let mut splits = BTreeMap::new();
    splits.insert(t_full.clone(), vec![]);
    splits.insert(t_def.clone(), vec![]);
    let mut caps = BTreeMap::new();
    caps.insert(
        t_full.clone(),
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        },
    );
    caps.insert(
        t_def.clone(),
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        },
    );

    // Event 1 (before SIGHUP): insert (1, 100) on t_full.
    // Poll 2 triggers SIGHUP adding t_default (emits_full_before_image = false!).
    // Event 2..3 (after SIGHUP): insert (10, 500) on t_default, then unpaired UpdateAfter (10, 600) on t_default
    // AND paired UpdateBefore/UpdateAfter on t_full!
    let evs = VecDeque::from(vec![
        CdcEvent::Data {
            xid: None,
            table: t_full.clone(),
            cursor: OpaqueCursor::from_u64(1),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 1, 1, &[(1, Some(100))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8])),
        },
        CdcEvent::Data {
            xid: None,
            table: t_def.clone(),
            cursor: OpaqueCursor::from_u64(2),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 2, 1, &[(10, Some(500))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8])),
        },
        CdcEvent::Data {
            xid: None,
            table: t_def.clone(),
            cursor: OpaqueCursor::from_u64(3),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 2, 2, &[(10, Some(600))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8])),
        },
        CdcEvent::Data {
            xid: None,
            table: t_full.clone(),
            cursor: OpaqueCursor::from_u64(4),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(
                707, 1, 2, &[(1, Some(100)), (1, Some(200))], Some(vec![-1, 1]),
            ))
            .with_row_kinds(ScalarBuffer::from(vec![
                RowKind::UpdateBefore as u8,
                RowKind::UpdateAfter as u8,
            ])),
        },
    ]);
    // Note: max_events_per_round is large by default, so set poll trigger at poll #2 after event 1?
    // Wait: we want event 2 & 3 AFTER SIGHUP reload runs! Let's feed event 2 & 3 only after reload!
    let _ = evs;
    let cdc_events = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
        xid: None,
        table: t_full.clone(),
        cursor: OpaqueCursor::from_u64(1),
        batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 1, 1, &[(1, Some(100))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8])),
    }])));
    let post_reload_events = vec![
        CdcEvent::Data {
            xid: None,
            table: t_def.clone(),
            cursor: OpaqueCursor::from_u64(2),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 2, 1, &[(10, Some(500))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8])),
        },
        CdcEvent::Data {
            xid: None,
            table: t_def.clone(),
            cursor: OpaqueCursor::from_u64(3),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(707, 2, 2, &[(10, Some(600))], None))
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8])),
        },
        CdcEvent::Data {
            xid: None,
            table: t_full.clone(),
            cursor: OpaqueCursor::from_u64(4),
            batch: ChangelogBatch::from_deltaring(mk_kv_batch(
                707, 1, 2, &[(1, Some(100)), (1, Some(200))], Some(vec![-1, 1]),
            ))
            .with_row_kinds(ScalarBuffer::from(vec![
                RowKind::UpdateBefore as u8,
                RowKind::UpdateAfter as u8,
            ])),
        },
    ];

    struct PhasedReloadHost {
        inner: MultiTableHost,
        post_events: Arc<Mutex<Option<Vec<CdcEvent>>>>,
        reloaded: Arc<std::sync::atomic::AtomicBool>,
    }

    struct PhasedReloadCdc {
        events: Arc<Mutex<VecDeque<CdcEvent>>>,
        post_events: Arc<Mutex<Option<Vec<CdcEvent>>>>,
        reloaded: Arc<std::sync::atomic::AtomicBool>,
        sig: JobControlSignals,
        yaml_path: std::path::PathBuf,
        yaml_v2: String,
        triggered_reload: bool,
    }

    impl MultiplexedCdcStream for PhasedReloadCdc {
        fn register_table_schema(&mut self, table: &TableSpec) -> Result<(), ConnectorError> {
            if table.id.name == "t_default" {
                self.reloaded.store(true, std::sync::atomic::Ordering::Release);
                if let Some(evs) = self.post_events.lock().unwrap().take() {
                    self.events.lock().unwrap().extend(evs);
                }
            }
            Ok(())
        }
        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
            if let Some(ev) = self.events.lock().unwrap().pop_front() {
                return Ok(Some(ev));
            }
            if !self.triggered_reload {
                self.triggered_reload = true;
                fs::write(&self.yaml_path, &self.yaml_v2)?;
                self.sig.request_reload();
                return Ok(None);
            }
            if self.reloaded.load(std::sync::atomic::Ordering::Acquire) {
                self.sig.request_shutdown();
            }
            Ok(None)
        }
        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> {
            Ok(())
        }
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
        }
    }

    impl JobConnectorHost for PhasedReloadHost {
        fn open_batch_source(&mut self, c: &SourceConfig, p: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            self.inner.open_batch_source(c, p)
        }
        fn open_cdc_stream(
            &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
        ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Ok(Box::new(PhasedReloadCdc {
                events: Arc::clone(&self.inner.cdc_events),
                post_events: Arc::clone(&self.post_events),
                reloaded: Arc::clone(&self.reloaded),
                sig: self.inner.stop_after_empty_cdc.clone().unwrap(),
                yaml_path: self.inner.reload_after_polls.as_ref().unwrap().2.clone(),
                yaml_v2: self.inner.reload_after_polls.as_ref().unwrap().3.clone(),
                triggered_reload: false,
            }))
        }
        fn open_table_sink(&mut self, c: &SinkConfig, t: &TableId, pk: &[String], p: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            self.inner.open_table_sink(c, t, pk, p)
        }
        fn build_table_transform(
            &mut self,
            _: &JobSpec,
            _: &TableSpec,
            _: u32,
        ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            Ok(None)
        }
    }

    let mut host = PhasedReloadHost {
        inner: MultiTableHost {
            src_splits: Arc::new(Mutex::new(splits)),
            caps: Arc::new(Mutex::new(caps)),
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            cdc_events,
            stop_after_empty_cdc: Some(signals.clone()),
            reload_after_polls: Some((1, signals.clone(), yaml_path.clone(), yaml_v2)),
        },
        post_events: Arc::new(Mutex::new(Some(post_reload_events))),
        reloaded: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    JobRunner::run(&spec, Some(&yaml_path), &mut host, &signals).unwrap();

    let ckpt = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    let ord_full = ckpt.state.table_ordinals[&t_full.canonical_key()];
    let ord_def = ckpt.state.table_ordinals[&t_def.canonical_key()];
    assert!(
        fingerprint_file_path(dir.path(), ord_full).exists(),
        "t_full (emits_full_before_image=true) MUST preserve valid fingerprint"
    );
    let loaded_full = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord_full)).unwrap()).unwrap();
    assert_eq!(loaded_full.buckets, ground_truth_buckets(&[(1, 200)], 16));
    assert!(
        !fingerprint_file_path(dir.path(), ord_def).exists(),
        "SIGHUP-added t_default (emits_full_before_image=false) MUST NOT inherit driver emits_full_before_image=true"
    );
    assert!(!ckpt.table_numeric_checksums.contains_key(&t_def.canonical_key()));
}

// =========================================================================
// #319 P1 #4: KeyTracked on OrderedOpStream & empty VNodeCompaction
// =========================================================================

#[test]
fn r7_p1_4_key_tracked_ordered_op_stream_and_empty_vnode_compaction_stay_exact() {
    let vnodes = 16u32;
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    };

    // (a) OrderedOpStream sink (`accepts_ordered_op_stream: true`, e.g. Doris/ClickHouse)
    //     with KeyTracked + `!emits_full_before_image` source!
    {
        let dir = ScopedTempDir::new("r7_p1_4_ordered_op");
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 708, ..Default::default() };
        let tid = TableId::new("analytics", "metrics_uk");
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FlexKvSink::new(tid.clone(), true, Arc::clone(&rows));
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, vnodes, Some(Arc::clone(&fjall)), vec!["amount".into()],
        )
        .unwrap()
        .with_emits_full_before_image(false);
        let cfg = SyncRunnerConfig { pipeline_id: 708, table_ord: ord, read_mode: deltaring_connector::ReadMode::CdcOnly, ..Default::default() };

        // Epoch 1: OverwriteTable (ZeroComputeSplice -> populates Fjall with 2 keys).
        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(708, ord, 1, &[(1, Some(100)), (2, Some(200))], None));
        commit_changelog_epoch_timed(&[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::OverwriteTable, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 2);
        assert_eq!(ckpt.table_numeric_checksums[&tid.canonical_key()]["amount"], 300_000_000);

        // Epoch 2: Upsert on OrderedOpStream with duplicate +1 PK=1, key-only Delete PK=2, and new Insert PK=3!
        let mut del_env = FrameEnvelope::new_data(708, ord, 0, 2, 20, 1, 1);
        del_env.flags |= frame_flags::KEY_ONLY_DELETES;
        let del_rb = RecordBatch::try_new(
            schema_id_amt_nullable(),
            vec![Arc::new(Int64Array::from(vec![2])), Arc::new(Int64Array::from(vec![None]))],
        )
        .unwrap();
        let cb2_up = ChangelogBatch::from_deltaring(mk_kv_batch(
            708, ord, 2, &[(1, Some(150)), (1, Some(175)), (3, Some(300))], Some(vec![1, 1, 1]),
        ))
        .with_row_kinds(ScalarBuffer::from(vec![
            RowKind::UpdateAfter as u8,
            RowKind::UpdateAfter as u8,
            RowKind::Insert as u8,
        ]));
        let cb2_del = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(del_env, del_rb, None, Some(ScalarBuffer::from(vec![-1i32]))).unwrap(),
        )
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8]));

        commit_changelog_epoch_timed(
            &[cb2_up, cb2_del], &spec, &mut sink, &mut ckpt, &mut ckpt_store,
            WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp),
        )
        .unwrap();

        assert!(fp.is_enabled(), "KeyTracked OrderedOpStream MUST NOT fall back to stateless or disable session");
        assert_eq!(*rows.lock().unwrap(), BTreeMap::from([(1, 175), (3, 300)]));
        let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded.table_epoch, 2);
        assert_eq!(
            loaded.buckets,
            ground_truth_buckets(&[(1, 175), (3, 300)], vnodes),
            "KeyTracked OrderedOpStream buckets MUST match exact deduplicated sink state"
        );
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 2, "Fjall MUST stay synced with OrderedOpStream deletes/upserts");
        assert!(
            !ckpt.table_numeric_checksums.contains_key(&tid.canonical_key()),
            "duplicate +1 PK & key-only delete MUST clear numeric checksums (no double-count)"
        );

        // Epoch 3: Clean insert PK=4 on OrderedOpStream -> still synced with Fjall (3 keys) & exact buckets!
        let cb3 = ChangelogBatch::from_deltaring(mk_kv_batch(708, ord, 3, &[(4, Some(400))], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8]));
        commit_changelog_epoch_timed(&[cb3], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();
        let loaded3 = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded3.buckets, ground_truth_buckets(&[(1, 175), (3, 300), (4, 400)], vnodes));
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 3);
    }

    // (b) VNodeCompaction cancels to empty up_refs/del_refs on KeyTracked + `!emits_full_before_image`:
    //     MUST keep buckets, Fjall, and checksums exact instead of falling back to stateless!
    {
        let dir = ScopedTempDir::new("r7_p1_4_empty_compact");
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 709, ..Default::default() };
        let tid = TableId::new("public", "compact_cancel");
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut sink = FlexKvSink::new(tid.clone(), false, Arc::clone(&rows));
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &spec, vnodes, Some(Arc::clone(&fjall)), vec!["amount".into()],
        )
        .unwrap()
        .with_emits_full_before_image(false);
        let cfg = SyncRunnerConfig { pipeline_id: 709, table_ord: ord, read_mode: deltaring_connector::ReadMode::CdcOnly, ..Default::default() };

        let cb1 = ChangelogBatch::from_deltaring(mk_kv_batch(709, ord, 1, &[(1, Some(100))], None));
        commit_changelog_epoch_timed(&[cb1], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg, None, Some(&mut fp)).unwrap();

        // Epoch 2: Exact self-cancelling [+1 (2, 200), -1 (2, 200)] -> VNodeCompaction yields empty up_refs/del_refs!
        let cb2 = ChangelogBatch::from_deltaring(mk_kv_batch(
            709, ord, 2, &[(2, Some(200)), (2, Some(200))], Some(vec![1, -1]),
        ));
        commit_changelog_epoch_timed(&[cb2], &spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg, None, Some(&mut fp)).unwrap();

        assert!(fp.is_enabled(), "empty VNodeCompaction cancellation MUST NOT fall back to stateless or disable KeyTracked session");
        let loaded = decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
        assert_eq!(loaded.table_epoch, 2);
        assert_eq!(loaded.buckets, ground_truth_buckets(&[(1, 100)], vnodes));
        assert_eq!(count_fp_keys(fjall.as_ref(), ord, vnodes), 1);
        assert_eq!(ckpt.table_numeric_checksums[&tid.canonical_key()]["amount"], 100_000_000);
    }
}

// =========================================================================
// #320 P0 #1: VoqCoordinator out-of-order XA Commit prior_safe & cap_mark fold
// =========================================================================

#[test]
fn r7_p0_5_voq_out_of_order_xa_commit_pins_global_min_cursor_across_queue_inflight_and_spill() {
    let tid = TableId::new("app", "orders");
    let mk_cb = |id: i64| ChangelogBatch::from_deltaring(mk_kv_batch(710, 1, id as u64, &[(id, Some(id * 10))], None));

    // (a) In-memory queue + coalesced pop_next_segment + requeue_segment_front!
    {
        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
        voq.register_table(tid.clone(), Some(OpaqueCursor::from_u64(100)));

        // x1 (XA) starts at prior_safe = 100, stages row 1001.
        voq.ingest_event(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(120), commit_ts_ms: 1 }).unwrap();
        voq.ingest_event(CdcEvent::Data { xid: Some(1), table: tid.clone(), cursor: OpaqueCursor::from_u64(150), batch: mk_cb(1001) }).unwrap();

        // Intermediate empty/other txn advances last_safe_mark to 300, then tx2 starts at prior_safe=300 and commits at 450!
        voq.ingest_event(CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(200), commit_ts_ms: 2 }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 10, cursor: OpaqueCursor::from_u64(300), commit_ts_ms: 2 }).unwrap();

        voq.ingest_event(CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(310), commit_ts_ms: 3 }).unwrap();
        voq.ingest_event(CdcEvent::Data { xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(320), batch: mk_cb(2001) }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(450), commit_ts_ms: 3 }).unwrap();
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));

        // XA COMMIT 'x1' arrives at 500 while tx2 (prior_safe=300) is STILL queued at front of slot.queue!
        voq.ingest_event(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(500), commit_ts_ms: 4 }).unwrap();
        assert_eq!(
            voq.compute_global_min_cursor(),
            Some(OpaqueCursor::from_u64(100)),
            "queued x1 (prior_safe=100) behind tx2 (prior_safe=300) MUST keep global_min_cursor pinned at 100"
        );

        // Pop coalesced segment `[tx2, x1]`: inflight_prior_safe MUST fold cap_mark across BOTH items -> 100!
        let seg = voq.pop_next_segment(&tid).expect("coalesced segment");
        assert_eq!(
            voq.compute_global_min_cursor(),
            Some(OpaqueCursor::from_u64(100)),
            "inflight coalesced segment containing x1 MUST keep global_min_cursor pinned at 100"
        );

        // Retriable sink failure requeues segment to front -> MUST stay pinned at 100!
        voq.requeue_segment_front(&tid, seg);
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));

        // Re-pop and durably commit to sink -> NOW global_min_cursor advances to 500!
        let _seg2 = voq.pop_next_segment(&tid).expect("re-popped segment");
        voq.mark_table_committed(&tid, OpaqueCursor::from_u64(500));
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(500)));
    }

    // (b) Spilled XA transaction (`PendingSpilledCommit`) preserves `entry.prior_safe = 100`!
    {
        let cfg = VoqConfig { max_txn_mem_bytes: 1, max_consecutive_table_errors: 3 };
        let mut voq = VoqCoordinator::new(cfg, Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
        voq.register_table(tid.clone(), Some(OpaqueCursor::from_u64(100)));

        voq.ingest_event(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(120), commit_ts_ms: 1 }).unwrap();
        voq.ingest_event(CdcEvent::Data { xid: Some(1), table: tid.clone(), cursor: OpaqueCursor::from_u64(150), batch: mk_cb(1001) }).unwrap();
        voq.ingest_event(CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(200), commit_ts_ms: 2 }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 10, cursor: OpaqueCursor::from_u64(450), commit_ts_ms: 2 }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(500), commit_ts_ms: 3 }).unwrap();

        assert!(voq.has_pending_spilled_commits());
        assert_eq!(
            voq.compute_global_min_cursor(),
            Some(OpaqueCursor::from_u64(100)),
            "PendingSpilledCommit for XA x1 MUST carry prior_safe=100"
        );
        let pumped = voq.pump_spilled_commits(usize::MAX).unwrap();
        assert_eq!(pumped, 1);
        assert_eq!(
            voq.compute_global_min_cursor(),
            Some(OpaqueCursor::from_u64(100)),
            "pumped XA x1 in slot.queue MUST stay pinned at 100 until committed"
        );
        let drained = voq.drain_ready_batches(&tid);
        assert_eq!(drained.len(), 1);
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));
        voq.mark_table_committed(&tid, OpaqueCursor::from_u64(500));
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(500)));
    }

    // (c) Slot backlog spill (`DdlBacklogSpilling`): tx2 (prior=300) spills BEFORE x1 (prior=100) ->
    //     `oldest_spilled_prior_safe` MUST fold `100`, even across partial bounded spill drain!
    {
        let cfg = VoqConfig { max_txn_mem_bytes: 64 * 1024, max_consecutive_table_errors: 3 };
        let mut voq = VoqCoordinator::new(cfg, Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
        voq.register_table(tid.clone(), Some(OpaqueCursor::from_u64(100)));
        let _ = voq.begin_async_ddl_all_segments(&tid).unwrap();

        voq.ingest_event(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(120), commit_ts_ms: 1 }).unwrap();
        voq.ingest_event(CdcEvent::Data { xid: Some(1), table: tid.clone(), cursor: OpaqueCursor::from_u64(150), batch: mk_cb(1001) }).unwrap();
        voq.ingest_event(CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(200), commit_ts_ms: 2 }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 10, cursor: OpaqueCursor::from_u64(300), commit_ts_ms: 2 }).unwrap();

        // tx2 (prior=300) commits and spills into VOQ_BACKLOG_OPERATOR_ID at seq=0!
        voq.ingest_event(CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(310), commit_ts_ms: 3 }).unwrap();
        voq.ingest_event(CdcEvent::Data { xid: Some(2), table: tid.clone(), cursor: OpaqueCursor::from_u64(320), batch: mk_cb(2001) }).unwrap();
        voq.ingest_event(CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(450), commit_ts_ms: 3 }).unwrap();

        // x1 (prior=100) commits and spills into VOQ_BACKLOG_OPERATOR_ID at seq=1 behind tx2!
        voq.ingest_event(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(500), commit_ts_ms: 4 }).unwrap();
        assert_eq!(
            voq.compute_global_min_cursor(),
            Some(OpaqueCursor::from_u64(100)),
            "spilled x1 (prior=100) behind spilled tx2 (prior=300) MUST pin oldest_spilled_prior_safe at 100"
        );

        let replayed = voq.finish_async_ddl(&tid).unwrap();
        assert_eq!(replayed, 2);
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));
        let _ = voq.drain_ready_batches(&tid);
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));
        voq.mark_table_committed(&tid, OpaqueCursor::from_u64(500));
        assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(500)));
    }
}
