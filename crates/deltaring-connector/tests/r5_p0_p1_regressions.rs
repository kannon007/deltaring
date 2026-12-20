//! Round 5 P0 & P1 Regression Tests (`#283` #2-#6 + `#282` #2) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{
    Array, BooleanArray, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::runner::{
    decode_fingerprint_file, fingerprint_file_path, SyncRunnerConfig,
};
use deltaring_connector::{
    commit_changelog_epoch, parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage,
    CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, FingerprintMode,
    FsSyncCheckpointStore, JobConnectorHost, JobControlSignals, JobRunner, JobSpec,
    ManagedBatchSource, ManagedTableSink, MultiTableVoqDriver, MultiplexedCdcStream,
    NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReconcileMode,
    ReconcileOptions, SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, SyncCheckpointStore, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, VNodeFingerprintTracker, VoqConfig, WriteMode, FINGERPRINT_OPERATOR_ID,
    OVERFLOW_JSON_COLUMN,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

fn sink_caps(commit_guarantee: CommitGuarantee, partial: bool, case_sensitive: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: partial,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: case_sensitive,
    }
}

fn sink_receipt(token: &PreparedToken, rows: u64) -> SinkReceipt {
    SinkReceipt {
        sink_kind: "mem_r5",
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
                .scan_prefix_page(v as u16, FINGERPRINT_OPERATOR_ID, &prefix, cursor.as_deref(), 1024, 4 * 1024 * 1024)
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
// #283 P0 #2a: Mixed-case PK CDC DELETE on case-insensitive sink w/ KeyTracked FP
// =========================================================================

struct CaseInsensitiveMemSink {
    tid: TableId,
    schema: SchemaRef,
    pks: Vec<String>,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    staged_up: Vec<(i64, i64)>,
    staged_del: Vec<i64>,
}

impl SinkSchemaAdmin for CaseInsensitiveMemSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, false, false)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), Arc::clone(&self.schema), self.pks.clone())))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for CaseInsensitiveMemSink {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn table_id(&self) -> &TableId { &self.tid }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged_up.clear();
        self.staged_del.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged_up.push((ids.value(r), amts.value(r)));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged_del.push(ids.value(r));
                }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        for id in self.staged_del.drain(..) { g.remove(&id); }
        for (id, amt) in self.staged_up.drain(..) { g.insert(id, amt); }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_up.clear();
        self.staged_del.clear();
        Ok(())
    }
}

#[test]
fn r5_p0_2a_mixed_case_pk_delete_on_case_insensitive_sink_with_key_tracked_fp() {
    let dir = ScopedTempDir::new("r5_p0_2a_ci_del");
    let fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
    let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let tid = TableId::new("public", "orders");
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("orderId", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let sink_schema = Arc::new(Schema::new(vec![
        Field::new("orderid", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let src_spec = TableSpec::new(tid.clone(), Arc::clone(&src_schema), vec!["orderId".into()]);
    let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));

    let mut driver = MultiTableVoqDriver::new(
        501, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
    ).unwrap();
    driver.register_table_sink(
        src_spec.clone(),
        Box::new(CaseInsensitiveMemSink {
            tid: tid.clone(), schema: sink_schema, pks: vec!["orderid".into()],
            rows: Arc::clone(&sink_rows), staged_up: Vec::new(), staged_del: Vec::new(),
        }),
        WriteMode::Upsert,
    ).unwrap();
    let ord = driver.allocate_table_ordinal(&tid);
    let fp = TableFingerprintSession::open_or_init(
        dir.path(), ord, 0, &src_spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
    ).unwrap();
    driver.register_table_fingerprint(tid.clone(), fp);

    let mk = |rows: &[(i64, i64)], ws: Option<Vec<i32>>| {
        let rb = RecordBatch::try_new(
            Arc::clone(&src_schema),
            vec![
                Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            ],
        ).unwrap();
        DeltaBatch::try_new(
            FrameEnvelope::new_data(501, ord, 0, 1, 100, 1, rows.len() as u32),
            rb, None, ws.map(Into::into),
        ).unwrap()
    };

    let mut cdc = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
            CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: ChangelogBatch::from_deltaring(mk(&[(1, 100), (2, 200)], None)), cursor: OpaqueCursor::from_u64(2) },
            CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
        ]),
    };
    let rep1 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep1.table_epochs_committed, 1);
    assert!(rep1.newly_quarantined.is_empty());
    assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 2);

    // Epoch 2: CDC DELETE on PK=1 (lowered delete_key_batch has column `"orderid"`!)
    let mut cdc_del = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
            CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: ChangelogBatch::from_deltaring(mk(&[(1, 100)], Some(vec![-1]))), cursor: OpaqueCursor::from_u64(5) },
            CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
        ]),
    };
    let rep2 = driver.step_cdc_round(&mut cdc_del, 16).unwrap();
    assert_eq!(rep2.table_epochs_committed, 1);
    assert!(rep2.newly_quarantined.is_empty(), "mixed-case PK delete must NOT quarantine table");
    assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 1);
    assert_eq!(sink_rows.lock().unwrap().len(), 1);
    assert_eq!(sink_rows.lock().unwrap().get(&2), Some(&200));

    // Verify t{ord}.bin bucket hash matches fresh stateless tracker on remaining row (2, 200)!
    let loaded = decode_fingerprint_file(&std::fs::read(fingerprint_file_path(dir.path(), ord)).unwrap()).unwrap();
    let mut ref_tracker = VNodeFingerprintTracker::with_bucket_count(&src_schema, &["orderId".into()], 16, FingerprintMode::StatelessFullImage).unwrap();
    ref_tracker.observe_zset_batch(&mk(&[(2, 200)], None)).unwrap();
    assert_eq!(loaded.buckets, ref_tracker.commit_epoch().unwrap());
}

// =========================================================================
// #283 P0 #2b: Reordered + extra kept-nullable + Date32->Timestamp + Bool->Decimal128 sink
// =========================================================================

#[derive(Clone)]
struct RichRow {
    id: i64,
    date_days: i32,
    active: bool,
    amount: i64,
}

#[derive(Clone)]
struct ReorderedSinkRow {
    amount: i64,
    extra_audit: Option<String>,
    orderdate_us: i64,
    active_dec: i128,
    orderid: i64,
}

struct RichSource {
    tid: TableId,
    rows: Arc<Mutex<Vec<RichRow>>>,
}

impl RichSource {
    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("orderId", DataType::Int64, false),
            Field::new("orderDate", DataType::Date32, false),
            Field::new("active", DataType::Boolean, false),
            Field::new("amount", DataType::Int64, false),
        ]))
    }
}

impl SourceMetadata for RichSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.tid.clone()]) }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), Self::schema(), vec!["orderId".into()]))
    }
}
impl SplitEnumerator for RichSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}
impl SplitReader for RichSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let rows = self.rows.lock().unwrap().clone();
        if rows.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let rb = RecordBatch::try_new(
            Self::schema(),
            vec![
                Arc::new(Int64Array::from(rows.iter().map(|r| r.id).collect::<Vec<_>>())),
                Arc::new(Date32Array::from(rows.iter().map(|r| r.date_days).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(rows.iter().map(|r| r.active).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.amount).collect::<Vec<_>>())),
            ],
        )?;
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 10, 1, rows.len() as u32), rb, None, None)?;
        Ok(Box::new(std::iter::once(Ok(qb))))
    }
}

struct ReorderedSupersetSink {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, ReorderedSinkRow>>>,
    staged: Vec<ReorderedSinkRow>,
    overwrite: bool,
}

impl ReorderedSupersetSink {
    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Int64, false),
            Field::new("extra_audit", DataType::Utf8View, true),
            Field::new("orderdate", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("active", DataType::Decimal128(1, 0), false),
            Field::new("orderid", DataType::Int64, false),
        ]))
    }
}

impl SinkSchemaAdmin for ReorderedSupersetSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, false, false)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), Self::schema(), vec!["orderid".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for ReorderedSupersetSink {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn table_id(&self) -> &TableId { &self.tid }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        self.overwrite = mode == WriteMode::OverwriteTable;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if let SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) = op {
            let amts = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let auds = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let dts = batch.column(2).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            let acts = batch.column(3).as_any().downcast_ref::<Decimal128Array>().unwrap();
            let ids = batch.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..batch.num_rows() {
                self.staged.push(ReorderedSinkRow {
                    amount: amts.value(r),
                    extra_audit: (!auds.is_null(r)).then(|| auds.value(r).to_string()),
                    orderdate_us: dts.value(r),
                    active_dec: acts.value(r),
                    orderid: ids.value(r),
                });
            }
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        if self.overwrite { g.clear(); }
        for row in self.staged.drain(..) { g.insert(row.orderid, row); }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

struct ReorderedSinkReader {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, ReorderedSinkRow>>>,
}
impl SourceMetadata for ReorderedSinkReader {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.tid.clone()]) }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), ReorderedSupersetSink::schema(), vec!["orderid".into()]))
    }
}
impl SplitEnumerator for ReorderedSinkReader {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}
impl SplitReader for ReorderedSinkReader {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let rows: Vec<_> = self.rows.lock().unwrap().values().cloned().collect();
        if rows.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let rb = RecordBatch::try_new(
            ReorderedSupersetSink::schema(),
            vec![
                Arc::new(Int64Array::from(rows.iter().map(|r| r.amount).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from(rows.iter().map(|r| r.extra_audit.as_deref()).collect::<Vec<_>>())),
                Arc::new(TimestampMicrosecondArray::from(rows.iter().map(|r| r.orderdate_us).collect::<Vec<_>>())),
                Arc::new(Decimal128Array::from(rows.iter().map(|r| r.active_dec).collect::<Vec<_>>()).with_precision_and_scale(1, 0)?),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.orderid).collect::<Vec<_>>())),
            ],
        )?;
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 10, 1, rows.len() as u32), rb, None, None)?;
        Ok(Box::new(std::iter::once(Ok(qb))))
    }
}

struct ReorderedHost {
    tid: TableId,
    src_rows: Arc<Mutex<Vec<RichRow>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, ReorderedSinkRow>>>,
}
impl JobConnectorHost for ReorderedHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(RichSource { tid: self.tid.clone(), rows: Arc::clone(&self.src_rows) }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(ReorderedSupersetSink { tid: target.clone(), rows: Arc::clone(&self.dst_rows), staged: Vec::new(), overwrite: false }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(ReorderedSinkReader { tid: target.clone(), rows: Arc::clone(&self.dst_rows) }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> { Ok(None) }
}

#[test]
fn r5_p0_2b_reordered_extra_and_date32_superset_sink_matches_reconcile_checkpoint() {
    let dir = ScopedTempDir::new("r5_p0_2b_superset");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: r5_p0_2b\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: {ckpt}/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: {ckpt}/out\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n\
         state:\n  checkpoint_dir: {ckpt}\n"
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let tid = TableId::new("public", "ledger");
    let src_rows = Arc::new(Mutex::new(vec![
        RichRow { id: 1, date_days: 19_000, active: true, amount: 120 },
        RichRow { id: 2, date_days: 19_750, active: false, amount: 380 },
    ]));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let mut host = ReorderedHost { tid, src_rows, dst_rows };

    JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();

    for mode in [ReconcileMode::Checkpoint, ReconcileMode::Live] {
        let rep = run_job_reconcile(&spec, &mut host, &ReconcileOptions { mode, ..Default::default() }).unwrap();
        assert!(rep.all_matched, "mode={mode:?} must match across reordered/extra/Date32->Timestamp/Bool->Decimal128 sink: {rep:?}");
        assert!(rep.tables[0].drifted_vnodes.is_empty());
        assert_eq!(rep.tables[0].mode_used, if mode == ReconcileMode::Checkpoint { "checkpoint" } else { "live" });
        let cols: Vec<&str> = rep.tables[0].column_checksums.iter().map(|c| c.column.as_str()).collect();
        assert_eq!(cols, vec!["amount", "orderid"], "extra_audit and bool active must not pollute numeric checksums");
    }
}

// =========================================================================
// #283 P1 #3, #5, #6 Shared Harness (Simple 2-col table w/ optional uppercase sink)
// =========================================================================

struct SimpleKvSource {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    uppercase_native: bool,
    strict_pk_casing: bool,
}

impl SimpleKvSource {
    fn schema(&self) -> SchemaRef {
        if self.uppercase_native {
            Arc::new(Schema::new(vec![
                Field::new("ID", DataType::Int64, false),
                Field::new("AMOUNT", DataType::Int64, false),
            ]))
        } else {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("amount", DataType::Int64, false),
            ]))
        }
    }
    fn pk_name(&self) -> String {
        if self.uppercase_native { "ID".into() } else { "id".into() }
    }
    fn build_batch(&self, pairs: &[(i64, i64)]) -> Result<DeltaBatch, ConnectorError> {
        let rb = RecordBatch::try_new(
            self.schema(),
            vec![
                Arc::new(Int64Array::from(pairs.iter().map(|p| p.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(pairs.iter().map(|p| p.1).collect::<Vec<_>>())),
            ],
        )?;
        Ok(DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 10, 1, pairs.len() as u32), rb, None, None)?)
    }
}

impl SourceMetadata for SimpleKvSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.tid.clone()]) }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(id.clone(), self.schema(), vec![self.pk_name()]))
    }
}
impl SplitEnumerator for SimpleKvSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        let rows = self.rows.lock().unwrap();
        if rows.is_empty() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}
impl SplitReader for SimpleKvSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let pairs: Vec<(i64, i64)> = self.rows.lock().unwrap().iter().map(|(&k, &v)| (k, v)).collect();
        if pairs.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let qb = self.build_batch(&pairs)?;
        Ok(Box::new(std::iter::once(Ok(qb))))
    }
    fn read_rows_by_pks(&mut self, spec: &TableSpec, pk_batch: &RecordBatch) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        if self.strict_pk_casing {
            let expected_pk = self.pk_name();
            if spec.pk_columns != [expected_pk.clone()]
                || spec.schema.field(0).name() != &expected_pk
                || pk_batch.schema().field(0).name() != &expected_pk
            {
                return Err(ConnectorError::InvalidInput(format!(
                    "invalid identifier: expected native '{expected_pk}', got spec={:?} pk_batch={}",
                    spec.pk_columns,
                    pk_batch.schema().field(0).name()
                )));
            }
        }
        let col = pk_batch.column(0);
        let pks: Vec<i64> = if let Some(sv) = col.as_any().downcast_ref::<StringViewArray>() {
            (0..sv.len()).map(|r| sv.value(r).parse::<i64>().unwrap()).collect()
        } else {
            let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..arr.len()).map(|r| arr.value(r)).collect()
        };
        let g = self.rows.lock().unwrap();
        let found: Vec<(i64, i64)> = pks.into_iter().filter_map(|k| g.get(&k).map(|&v| (k, v))).collect();
        if found.is_empty() { return Ok(Some(Vec::new())); }
        Ok(Some(vec![self.build_batch(&found)?]))
    }
}

struct SimpleKvSink {
    tid: TableId,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    uppercase_native: bool,
    staged_up: Vec<(i64, i64)>,
    staged_del: Vec<i64>,
    overwrite: bool,
}

impl SimpleKvSink {
    fn schema(&self) -> SchemaRef {
        if self.uppercase_native {
            Arc::new(Schema::new(vec![
                Field::new("ID", DataType::Int64, false),
                Field::new("AMOUNT", DataType::Int64, false),
            ]))
        } else {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("amount", DataType::Int64, false),
            ]))
        }
    }
}

impl SinkSchemaAdmin for SimpleKvSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, false, !self.uppercase_native)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let pk = if self.uppercase_native { "ID" } else { "id" };
        Ok(Some(TableSpec::new(self.tid.clone(), self.schema(), vec![pk.into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for SimpleKvSink {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn table_id(&self) -> &TableId { &self.tid }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.staged_up.clear();
        self.staged_del.clear();
        self.overwrite = mode == WriteMode::OverwriteTable;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() { self.staged_up.push((ids.value(r), amts.value(r))); }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() { self.staged_del.push(ids.value(r)); }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        if self.overwrite { g.clear(); }
        for id in self.staged_del.drain(..) { g.remove(&id); }
        for (id, amt) in self.staged_up.drain(..) { g.insert(id, amt); }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_up.clear();
        self.staged_del.clear();
        Ok(())
    }
}

struct SimpleKvHost {
    tid: TableId,
    src_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    sink_uppercase_native: bool,
    strict_sink_pk_casing: bool,
}
impl JobConnectorHost for SimpleKvHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(SimpleKvSource {
            tid: self.tid.clone(), rows: Arc::clone(&self.src_rows),
            uppercase_native: false, strict_pk_casing: false,
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(SimpleKvSink {
            tid: target.clone(), rows: Arc::clone(&self.dst_rows),
            uppercase_native: self.sink_uppercase_native, staged_up: Vec::new(), staged_del: Vec::new(), overwrite: false,
        }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(SimpleKvSource {
            tid: target.clone(), rows: Arc::clone(&self.dst_rows),
            uppercase_native: self.sink_uppercase_native, strict_pk_casing: self.strict_sink_pk_casing,
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> { Ok(None) }
}

// =========================================================================
// #283 P1 #3: FullSnapshot re-runs & OverwriteTable never accumulate onto Run 1
// =========================================================================

#[test]
fn r5_p1_3_full_snapshot_overwrite_and_upsert_reruns_never_accumulate_prior_state() {
    for (write_mode, key_tracked) in [
        ("overwrite_table", false),
        ("overwrite_table", true),
        ("upsert", false),
        ("upsert", true),
    ] {
        let dir = ScopedTempDir::new(&format!("r5_p1_3_{write_mode}_{key_tracked}"));
        let ckpt = dir.path().to_string_lossy().replace('\\', "/");
        let yaml = format!(
            "version: 1\nname: r5_p1_3\nread_mode: full_snapshot\nwrite_mode: {write_mode}\n\
             source:\n  kind: files\n  format: parquet\n  path: {ckpt}/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: {ckpt}/out\n\
             reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: {key_tracked}\n  vnode_buckets: 16\n\
             state:\n  checkpoint_dir: {ckpt}\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let tid = TableId::new("public", "balances");
        let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
        let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let mut host = SimpleKvHost {
            tid: tid.clone(), src_rows: Arc::clone(&src_rows), dst_rows: Arc::clone(&dst_rows),
            sink_uppercase_native: false, strict_sink_pk_casing: false,
        };

        // Run 1: [(1, 100), (2, 200)]
        JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();
        let rep1 = run_job_reconcile(&spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
        assert!(rep1.all_matched, "Run 1 must match ({write_mode}, kt={key_tracked})");

        if write_mode == "overwrite_table" {
            // Mutate source: delete PK=2, update PK=1 -> 150!
            {
                let mut g = src_rows.lock().unwrap();
                g.clear();
                g.insert(1, 150);
            }
            JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();
            let ck2 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
            assert_eq!(ck2.table_numeric_checksums.get(&tid.canonical_key()).and_then(|m| m.get("amount")), Some(&150_000_000));
            let rep2 = run_job_reconcile(&spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
            assert!(rep2.all_matched, "Run 2 overwrite_table must match without retaining deleted row or doubling checksums");
            if key_tracked {
                let fj = FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap();
                let ord = *ck2.state.table_ordinals.get(&tid.canonical_key()).unwrap();
                assert_eq!(count_fp_keys(&fj, ord, 16), 1, "Run 2 overwrite_table must purge deleted PK from Fjall");
            }

            // Run 3: empty table overwrite_table must zero buckets & clear checksums!
            src_rows.lock().unwrap().clear();
            JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();
            let ck3 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
            assert!(!ck3.table_numeric_checksums.contains_key(&tid.canonical_key()), "empty overwrite must clear prior checksums");
            let rep3 = run_job_reconcile(&spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
            assert!(rep3.all_matched, "Run 3 empty overwrite_table must match in checkpoint mode");
        } else {
            // Upsert re-run with unchanged rows must NEVER double buckets or checksums!
            JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();
            let ck2 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
            assert_eq!(ck2.table_numeric_checksums.get(&tid.canonical_key()).and_then(|m| m.get("amount")), Some(&300_000_000));
            let rep2 = run_job_reconcile(&spec, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
            assert!(rep2.all_matched, "Run 2 full_snapshot upsert must match without doubling buckets/checksums");
        }
    }
}

// =========================================================================
// #283 P1 #4: Partial-column CDC update invalidates fingerprint & checksum session
// =========================================================================

type PartialRowsMap = Arc<Mutex<BTreeMap<i64, (i64, Option<String>)>>>;

struct PartialCapableSink {
    tid: TableId,
    schema: SchemaRef,
    rows: PartialRowsMap,
    staged: Vec<(i64, Option<i64>, Option<Option<String>>)>,
}

impl SinkSchemaAdmin for PartialCapableSink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::TwoPhase, true, true)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), Arc::clone(&self.schema), vec!["id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for PartialCapableSink {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn table_id(&self) -> &TableId { &self.tid }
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
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        for (id, amt_opt, note_opt) in self.staged.drain(..) {
            let ent = g.entry(id).or_insert((0, None));
            if let Some(a) = amt_opt { ent.0 = a; }
            if let Some(n) = note_opt { ent.1 = n; }
        }
        Ok(sink_receipt(token, g.len() as u64))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

#[test]
fn r5_p1_4_partial_column_cdc_update_invalidates_fingerprints_and_checksums() {
    let dir = ScopedTempDir::new("r5_p1_4_partial_fp");
    let fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
    let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let tid = TableId::new("public", "docs");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]);
    let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));

    let mut driver = MultiTableVoqDriver::new(
        504, SourceCapabilities::default(), VoqConfig::default(), Arc::clone(&fjall), ckpt_store,
    ).unwrap();
    driver.register_table_sink(
        spec.clone(),
        Box::new(PartialCapableSink { tid: tid.clone(), schema: Arc::clone(&schema), rows: Arc::clone(&sink_rows), staged: Vec::new() }),
        WriteMode::Upsert,
    ).unwrap();
    let ord = driver.allocate_table_ordinal(&tid);
    let fp = TableFingerprintSession::open_or_init(
        dir.path(), ord, 0, &spec, 16, Some(Arc::clone(&fjall)), Vec::new(),
    ).unwrap();
    driver.register_table_fingerprint(tid.clone(), fp);

    // Epoch 1: Full insert
    let rb1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![100, 200])),
            Arc::new(StringViewArray::from(vec![Some("unchanged_toast"), Some("keep")])),
        ],
    ).unwrap();
    let qb1 = DeltaBatch::try_new(FrameEnvelope::new_data(504, ord, 0, 1, 10, 1, 2), rb1, None, None).unwrap();
    let mut cdc1 = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 10 },
            CdcEvent::Data { xid: Some(1), table: tid.clone(), batch: ChangelogBatch::from_deltaring(qb1), cursor: OpaqueCursor::from_u64(2) },
            CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(3), commit_ts_ms: 10 },
        ]),
    };
    driver.step_cdc_round(&mut cdc1, 16).unwrap();
    assert!(fingerprint_file_path(dir.path(), ord).exists());
    assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 2);
    assert_eq!(driver.checkpoint().table_numeric_checksums.get(&tid.canonical_key()).and_then(|m| m.get("amount")), Some(&300_000_000));

    // Epoch 2: Partial update on PK=1 with unchanged `note` masked `false` (NULL placeholder!)
    let rb2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![150])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
        ],
    ).unwrap();
    let qb2 = DeltaBatch::try_new(FrameEnvelope::new_data(504, ord, 0, 2, 20, 1, 1), rb2, None, None).unwrap();
    let cb2 = ChangelogBatch::from_deltaring(qb2).with_changed_cols(vec![true, true, false]);
    let mut cdc2 = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(4), commit_ts_ms: 20 },
            CdcEvent::Data { xid: Some(2), table: tid.clone(), batch: cb2, cursor: OpaqueCursor::from_u64(5) },
            CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(6), commit_ts_ms: 20 },
        ]),
    };
    let rep2 = driver.step_cdc_round(&mut cdc2, 16).unwrap();
    assert_eq!(rep2.table_epochs_committed, 1);
    assert_eq!(sink_rows.lock().unwrap().get(&1), Some(&(150, Some("unchanged_toast".into()))));
    assert!(!fingerprint_file_path(dir.path(), ord).exists(), "partial update must purge t{{ord}}.bin");
    assert_eq!(count_fp_keys(fjall.as_ref(), ord, 16), 0, "partial update must purge Fjall PK keys");
    let reloaded = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(!reloaded.table_numeric_checksums.contains_key(&tid.canonical_key()), "partial update must clear checksums");
}

// =========================================================================
// #283 P1 #5: Hot repair fast path passes native uppercase sink spec to read_rows_by_pks
// =========================================================================

#[test]
fn r5_p1_5_key_tracked_hot_repair_uses_native_uppercase_sink_spec() {
    let dir = ScopedTempDir::new("r5_p1_5_sf_repair");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: r5_p1_5\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: {ckpt}/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: {ckpt}/out\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n\
         state:\n  checkpoint_dir: {ckpt}\n"
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let tid = TableId::new("public", "sf_orders");
    let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200), (3, 300)])));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let mut host = SimpleKvHost {
        tid, src_rows: Arc::clone(&src_rows), dst_rows: Arc::clone(&dst_rows),
        sink_uppercase_native: true, strict_sink_pk_casing: true,
    };

    JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();
    // Tamper 1 row directly in the uppercase sink to trigger single-VNode hot repair!
    dst_rows.lock().unwrap().insert(2, 999);

    let rep = run_job_reconcile(
        &spec, &mut host,
        &ReconcileOptions { mode: ReconcileMode::Checkpoint, repair: true, ..Default::default() },
    ).unwrap();
    assert!(rep.all_matched, "hot repair against uppercase native sink must succeed: {rep:?}");
    let repair = rep.tables[0].repair.as_ref().expect("repair summary");
    assert!(repair.used_indexed_fast_path, "must execute KeyTracked indexed fast path");
    assert_eq!(repair.upserts_applied, 1);
    assert!(repair.post_repair_drifted_vnodes.is_empty());
    assert_eq!(dst_rows.lock().unwrap().get(&2), Some(&200));
}

// =========================================================================
// #283 P1 #6: Unpersisted --checksum-columns fall back in Auto and fail closed in Checkpoint
// =========================================================================

#[test]
fn r5_p1_6_reconcile_unpersisted_checksum_columns_fallback_in_auto_and_reject_in_checkpoint() {
    let dir = ScopedTempDir::new("r5_p1_6_csum_cov");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: r5_p1_6\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: {ckpt}/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: {ckpt}/out\n\
         reconcile:\n  track_fingerprints: true\n  vnode_buckets: 16\n  checksum_columns: [\"amount\"]\n\
         state:\n  checkpoint_dir: {ckpt}\n"
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let tid = TableId::new("public", "ledger");
    let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let mut host = SimpleKvHost {
        tid, src_rows, dst_rows, sink_uppercase_native: false, strict_sink_pk_casing: false,
    };
    JobRunner::run(&spec, None, &mut host, &JobControlSignals::default()).unwrap();

    // (i) Persisted column ["amount"] -> Checkpoint mode succeeds!
    let rep_ok = run_job_reconcile(&spec, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Checkpoint, checksum_columns: vec!["amount".into()], ..Default::default()
    }).unwrap();
    assert!(rep_ok.all_matched);
    assert_eq!(rep_ok.tables[0].mode_used, "checkpoint");

    // (ii) Unpersisted column ["id"] in Auto -> falls back to live scan and matches!
    let rep_auto_id = run_job_reconcile(&spec, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Auto, checksum_columns: vec!["id".into()], ..Default::default()
    }).unwrap();
    assert!(rep_auto_id.all_matched, "Auto must fall back to live scan when requested checksum column is unpersisted");
    assert_eq!(rep_auto_id.tables[0].mode_used, "live");
    assert_eq!(rep_auto_id.tables[0].column_checksums[0].source_scaled_1e6, 3_000_000);
    assert_eq!(rep_auto_id.tables[0].column_checksums[0].diff_scaled_1e6, 0);

    // (iii) Mixed ["id", "amount"] in Auto -> falls back to live scan and matches!
    let rep_auto_both = run_job_reconcile(&spec, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Auto, checksum_columns: vec!["id".into(), "amount".into()], ..Default::default()
    }).unwrap();
    assert!(rep_auto_both.all_matched);
    assert_eq!(rep_auto_both.tables[0].mode_used, "live");

    // (iv) Unpersisted column ["id"] in Checkpoint -> fails closed with PreflightRejected!
    let err = run_job_reconcile(&spec, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Checkpoint, checksum_columns: vec!["id".into()], ..Default::default()
    }).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(ref msg) if msg.contains("id")), "got {err}");

    // (v) Widening spec.reconcile.checksum_columns in YAML between runs -> Auto falls back to live!
    let mut widened = spec.clone();
    widened.reconcile.checksum_columns = vec!["id".into(), "amount".into()];
    let rep_widened = run_job_reconcile(&widened, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Auto, ..Default::default()
    }).unwrap();
    assert!(rep_widened.all_matched);
    assert_eq!(rep_widened.tables[0].mode_used, "live");
}

// =========================================================================
// #282 P0 #2: partial_fold Mongo `_overflow_json` multi-update chronological order
// =========================================================================

type StagedMongoOp = (bool, String, serde_json::Map<String, serde_json::Value>, Vec<String>);

struct MongoDocApplySink {
    tid: TableId,
    schema: SchemaRef,
    docs: Arc<Mutex<BTreeMap<String, serde_json::Map<String, serde_json::Value>>>>,
    staged_ops: Vec<StagedMongoOp>,
}

impl SinkSchemaAdmin for MongoDocApplySink {
    fn capabilities(&self) -> SinkCapabilities {
        sink_caps(CommitGuarantee::IdempotentReplay, true, true)
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(TableSpec::new(self.tid.clone(), Arc::clone(&self.schema), vec!["_id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for MongoDocApplySink {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn table_id(&self) -> &TableId { &self.tid }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged_ops.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if let SinkWriteOp::Upsert { batch, changed_cols_mask } = op {
            let ids = batch.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            let scores = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            let ovs = batch.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
            // Assert zero duplicate PKs within any single Upsert RecordBatch!
            let mut seen = std::collections::HashSet::new();
            let is_partial_mask = changed_cols_mask.is_some_and(|m| m.iter().any(|&b| !b));
            for r in 0..batch.num_rows() {
                let id = ids.value(r).to_string();
                assert!(seen.insert(id.clone()), "duplicate PK '{id}' inside one Upsert RecordBatch");
                let mut set_fields = serde_json::Map::new();
                let mut unsets = Vec::new();
                let mut row_partial = false;
                if changed_cols_mask.is_none_or(|m| m[1]) {
                    let v = if scores.is_null(r) { serde_json::Value::Null } else { serde_json::Value::from(scores.value(r)) };
                    set_fields.insert("score".into(), v);
                }
                if changed_cols_mask.is_none_or(|m| m[2]) && !ovs.is_null(r) {
                    if let serde_json::Value::Object(ov) = serde_json::from_str::<serde_json::Value>(ovs.value(r)).unwrap() {
                        for (k, v) in ov {
                            if k == "$deltaring_partial" {
                                row_partial = row_partial || v.as_bool().unwrap_or(true);
                            } else if k == "$deltaring_unset" {
                                row_partial = true;
                                if let serde_json::Value::Array(arr) = v {
                                    for item in arr {
                                        if let Some(uk) = item.as_str() { unsets.push(uk.to_string()); }
                                    }
                                }
                            } else {
                                set_fields.insert(k, v);
                            }
                        }
                    }
                }
                for uk in &unsets { set_fields.remove(uk); }
                let eff_partial = is_partial_mask || row_partial || !unsets.is_empty();
                self.staged_ops.push((eff_partial, id, set_fields, unsets));
            }
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.docs.lock().unwrap();
        let n = self.staged_ops.len() as u64;
        for (eff_partial, id, set_fields, unsets) in self.staged_ops.drain(..) {
            if eff_partial {
                let doc = g.entry(id).or_default();
                for (k, v) in set_fields { doc.insert(k, v); }
                for uk in unsets { doc.remove(&uk); }
            } else {
                g.insert(id, set_fields);
            }
        }
        Ok(sink_receipt(token, n))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_ops.clear();
        Ok(())
    }
}

#[test]
fn r5_p0_mongo_overflow_partial_fold_preserves_exact_chronological_doc_state() {
    let tid = TableId::new("app", "events");
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("score", DataType::Int64, true),
        Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true),
    ]));
    let sink_spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["_id".into()]);
    let docs = Arc::new(Mutex::new(BTreeMap::new()));
    let mut sink = MongoDocApplySink { tid: tid.clone(), schema: Arc::clone(&schema), docs: Arc::clone(&docs), staged_ops: Vec::new() };
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 507, ..Default::default() };
    let dir = ScopedTempDir::new("r5_mongo_fold");
    let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let cfg = SyncRunnerConfig { pipeline_id: 507, table_ord: 1, write_mode: WriteMode::Upsert, ..Default::default() };

    let mk_cb = |id: &str, score: Option<i64>, ov: Option<&str>, mask: Option<Vec<bool>>| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec![Some(id)])),
                Arc::new(Int64Array::from(vec![score])),
                Arc::new(StringViewArray::from(vec![ov])),
            ],
        ).unwrap();
        let qb = DeltaBatch::try_new(FrameEnvelope::new_data(507, 1, 0, 1, 10, 1, 1), rb, None, None).unwrap();
        let cb = ChangelogBatch::from_deltaring(qb);
        match mask { Some(m) => cb.with_changed_cols(m), None => cb }
    };
    let prog = deltaring_connector::TableSyncProgress {
        phase: deltaring_connector::SyncPhase::LiveStreaming,
        split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None,
    };

    // Case 1: polymorphic spill (score="N/A") -> typed update (score=42) in ONE epoch!
    let cbs1 = vec![
        mk_cb("d1", None, Some(r#"{"$deltaring_partial":true,"score":"N/A"}"#), Some(vec![true, true, true])),
        mk_cb("d1", Some(42), None, Some(vec![true, true, false])),
    ];
    let (l1, _) = commit_changelog_epoch(&cbs1, &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg).unwrap();
    l1.verify_conservation().unwrap();
    assert_eq!(docs.lock().unwrap()["d1"].get("score"), Some(&serde_json::json!(42)), "Case 1: typed 42 must NOT be clobbered by stale polymorphic 'N/A'");

    // Case 2: ($unset score) -> ($set score=42) in ONE epoch!
    let cbs2 = vec![
        mk_cb("d2", None, Some(r#"{"$deltaring_partial":true,"$deltaring_unset":["score"]}"#), Some(vec![true, true, true])),
        mk_cb("d2", Some(42), None, Some(vec![true, true, false])),
    ];
    let (l2, _) = commit_changelog_epoch(&cbs2, &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg).unwrap();
    l2.verify_conservation().unwrap();
    assert_eq!(docs.lock().unwrap()["d2"].get("score"), Some(&serde_json::json!(42)), "Case 2: $set score=42 must NOT be erased by stale $unset");

    // Case 3: ($set dyn_a=1) -> ($set dyn_b=2) in ONE epoch!
    let cbs3 = vec![
        mk_cb("d3", None, Some(r#"{"$deltaring_partial":true,"dyn_a":1}"#), Some(vec![true, false, true])),
        mk_cb("d3", None, Some(r#"{"$deltaring_partial":true,"dyn_b":2}"#), Some(vec![true, false, true])),
    ];
    let (l3, _) = commit_changelog_epoch(&cbs3, &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg).unwrap();
    l3.verify_conservation().unwrap();
    assert_eq!(docs.lock().unwrap()["d3"].get("dyn_a"), Some(&serde_json::json!(1)), "Case 3: dyn_a must NOT be dropped");
    assert_eq!(docs.lock().unwrap()["d3"].get("dyn_b"), Some(&serde_json::json!(2)), "Case 3: dyn_b must be present");

    // Case 4: Full ReplaceOne -> ($set dyn_a=1) -> ($set dyn_b=2) in ONE epoch!
    let cbs4 = vec![
        mk_cb("d4", Some(10), None, None),
        mk_cb("d4", None, Some(r#"{"$deltaring_partial":true,"dyn_a":1}"#), Some(vec![true, false, true])),
        mk_cb("d4", None, Some(r#"{"$deltaring_partial":true,"dyn_b":2}"#), Some(vec![true, false, true])),
    ];
    let (l4, _) = commit_changelog_epoch(&cbs4, &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg).unwrap();
    l4.verify_conservation().unwrap();
    assert_eq!(docs.lock().unwrap()["d4"].get("score"), Some(&serde_json::json!(10)));
    assert_eq!(docs.lock().unwrap()["d4"].get("dyn_a"), Some(&serde_json::json!(1)));
    assert_eq!(docs.lock().unwrap()["d4"].get("dyn_b"), Some(&serde_json::json!(2)));
}
