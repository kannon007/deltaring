//! Stage-4 Deterministic End-to-End Chaos, Dual-Window 2PC Recovery & N x M Reconciliation Suite:
//! 1. Dual-window 2PC crash rehearsal (`CrashAfterPrepareBeforeManifest` orphan rollback + replay,
//!    and `CrashAfterManifestBeforeCommit` forward commit without rollback), mid-snapshot
//!    `CrashAfterSplits(2)` resume under `WriteMode::OverwriteTable`, cross-engine
//!    `UInt64 <-> Decimal128(20, 0)` coercion + 1-bit DLQ isolation, and 5-item Iron Ledger audit.
//! 2. Multi-table `MultiTableVoqDriver` on `FjallStateStore` across 4 heterogeneous sinks
//!    (`SyncIcebergTransactionalSink`, `OlapTableSink` StarRocks `__op` 2PC, `MongoSidecarConnector`
//!    duplex IPC, and a faulty table): verifies barrier-ordered `Data(v1) -> SchemaChanged(v2) -> Data(v2)`,
//!    manual slow async DDL spilling to `Fjall`, transient error retry with 0 lost rows, bad-table
//!    `Quarantined` isolation unblocking `acked_global_cursor`, and 100% `VNode` fingerprint equality!

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::io::Cursor;
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    apply_evolutions_to_schema, commit_changelog_epoch, recover_table_crash_window,
    run_table_snapshot_sync, scan_table_vnode_fingerprints, CdcEvent, ChangelogBatch,
    CommitGuarantee, ConnectorError, CursorFence, FsSyncCheckpointStore, MemorySyncCheckpointStore,
    MultiplexedCdcStream, MultiTableVoqDriver, NamespaceFilter, OpaqueCursor, PreparedToken,
    ReadMode, RowKind, SidecarSpawner, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    StreamSidecarTransport, SyncFaultHook, SyncRunnerConfig, TableId, TableSchemaPlan, TableSpec,
    TableVoqState, TransactionalTableSink, VoqConfig, WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::{
    serve_mongo_sidecar_loop, BeginTxnResponse, InMemoryMongoBackend, LakehouseError,
    LocalFsBackend, MongoSchemaMode, MongoSidecarConnector, OlapDdlExecutor, OlapDescribeRow,
    OlapDialect, OlapTableSink, StarRocks2PcCommitter, StarRocksTransport,
    SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use deltaring_state::{FjallStateStore, ScopedTempDir};

struct VecSplitSource {
    spec: TableSpec,
    splits: Vec<DeltaBatch>,
}

impl SourceMetadata for VecSplitSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: false,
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

impl SplitEnumerator for VecSplitSource {
    fn next_split(
        &mut self,
        _spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        _target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let idx = match cursor {
            Some(c) => usize::from_le_bytes(c.0.as_slice().try_into().unwrap()),
            None => 0,
        };
        if idx >= self.splits.len() {
            return Ok(None);
        }
        let next = (idx + 1).to_le_bytes().to_vec();
        Ok(Some((
            SplitDesc { split_id: (idx + 1) as u64, payload: idx.to_le_bytes().to_vec() },
            SplitCursor(next),
        )))
    }
}

impl SplitReader for VecSplitSource {
    fn read_split(
        &mut self,
        _spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError>
    {
        let idx = usize::from_le_bytes(split.payload.as_slice().try_into().unwrap());
        Ok(Box::new(std::iter::once(Ok(self.splits[idx].clone()))))
    }
}

type MockRowDelta = BTreeMap<i64, Option<(i128, String)>>;

#[derive(Default)]
struct Shared2PcSinkState {
    schema: Option<Arc<Schema>>,
    pk_columns: Vec<String>,
    rows: BTreeMap<i64, (i128, String)>,
    prepared: BTreeMap<String, (bool, MockRowDelta)>,
    committed_labels: HashSet<String>,
    aborted_labels: Vec<String>,
    fail_remaining: usize,
}

struct Mock2PcSink {
    table: TableId,
    st: Arc<Mutex<Shared2PcSinkState>>,
    active: Option<(String, bool, MockRowDelta, u64)>,
}

impl Mock2PcSink {
    fn new(table: TableId, st: Arc<Mutex<Shared2PcSinkState>>) -> Self {
        Self { table, st, active: None }
    }
}

impl SinkSchemaAdmin for Mock2PcSink {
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
            case_sensitive_identifiers: true,
        }
    }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let g = self.st.lock().unwrap();
        Ok(g.schema.as_ref().map(|s| TableSpec::new(table.clone(), Arc::clone(s), g.pk_columns.clone())))
    }
    fn apply_plan(&mut self, _table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        let mut g = self.st.lock().unwrap();
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                // Simulate PG/Oracle target storing `UInt64` as `Decimal128(20, 0)`!
                let fields: Vec<Field> = schema
                    .fields()
                    .iter()
                    .map(|f| {
                        if f.data_type() == &DataType::UInt64 {
                            Field::new(f.name(), DataType::Decimal128(20, 0), f.is_nullable())
                        } else {
                            (**f).clone()
                        }
                    })
                    .collect();
                g.schema = Some(Arc::new(Schema::new(fields)));
                g.pk_columns = pk_columns.clone();
            }
            TableSchemaPlan::Evolve(acts) => {
                g.schema = Some(apply_evolutions_to_schema(g.schema.as_deref(), acts));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for Mock2PcSink {
    fn table_id(&self) -> &TableId { &self.table }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, txn_label: &str, _epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        let mut g = self.st.lock().unwrap();
        if g.fail_remaining > 0 {
            g.fail_remaining -= 1;
            return Err(ConnectorError::Transport("simulated sink transient/fatal outage".into()));
        }
        if g.prepared.contains_key(txn_label) {
            return Err(ConnectorError::Protocol(format!("duplicate orphan 2PC XID '{txn_label}' not cleaned up!")));
        }
        self.active = Some((txn_label.to_string(), mode == WriteMode::OverwriteTable, BTreeMap::new(), 0));
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let (_, _, ref mut delta, ref mut cnt) = self.active.as_mut().unwrap();
        match op {
            SinkWriteOp::Append(b) | SinkWriteOp::Upsert { batch: b, .. } => {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let seqs = b.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
                let notes = b.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..b.num_rows() {
                    delta.insert(ids.value(r), Some((seqs.value(r), notes.value(r).to_string())));
                }
                *cnt += b.num_rows() as u64;
                Ok(b.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(k) => {
                let ids = k.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..k.num_rows() {
                    delta.insert(ids.value(r), None);
                }
                *cnt += k.num_rows() as u64;
                Ok(k.num_rows() as u64)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported mock op".into())),
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, _epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let (lbl, ovw, delta, cnt) = self.active.take().unwrap();
        assert_eq!(lbl, txn_label);
        self.st.lock().unwrap().prepared.insert(lbl.clone(), (ovw, delta));
        Ok(PreparedToken(format!("{lbl}|{cnt}").into_bytes()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let s = std::str::from_utf8(&token.0).unwrap();
        let (lbl, cnt_s) = s.split_once('|').unwrap();
        let cnt: u64 = cnt_s.parse().unwrap();
        let mut g = self.st.lock().unwrap();
        if g.committed_labels.contains(lbl) {
            return Ok(SinkReceipt { sink_kind: "mock2pc", epoch_or_version: 0, physical_rows_written: 0, skipped_duplicate: true });
        }
        let (ovw, delta) = g.prepared.remove(lbl).expect("prepared 2PC tx missing");
        if ovw {
            g.rows.clear();
        }
        for (k, v) in delta {
            match v {
                Some(row) => { g.rows.insert(k, row); }
                None => { g.rows.remove(&k); }
            }
        }
        g.committed_labels.insert(lbl.to_string());
        Ok(SinkReceipt { sink_kind: "mock2pc", epoch_or_version: 0, physical_rows_written: cnt, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active = None;
        let mut g = self.st.lock().unwrap();
        if g.prepared.remove(txn_label).is_some() {
            g.aborted_labels.push(txn_label.to_string());
        }
        Ok(())
    }
}

struct VecCdcStream {
    events: std::collections::VecDeque<CdcEvent>,
    acked: Vec<OpaqueCursor>,
}

impl MultiplexedCdcStream for VecCdcStream {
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

#[derive(Default)]
struct SrCapture {
    ddls: Vec<String>,
    desc: Option<Vec<OlapDescribeRow>>,
    batches: Vec<RecordBatch>,
    committed: HashSet<String>,
}
struct SrTrans(Arc<Mutex<SrCapture>>);
impl StarRocksTransport for SrTrans {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        if self.0.lock().unwrap().committed.contains(label) {
            Ok(BeginTxnResponse::AlreadyCommitted)
        } else {
            Ok(BeginTxnResponse::Started { txn_id: 99 })
        }
    }
    fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> {
        self.0.lock().unwrap().batches.push(b.clone());
        Ok(b.num_rows() as u64)
    }
    fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
    fn commit(&mut self, label: &str, _: i64) -> Result<(), LakehouseError> {
        self.0.lock().unwrap().committed.insert(label.into());
        Ok(())
    }
    fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
}
struct SrDdl(Arc<Mutex<SrCapture>>);
impl OlapDdlExecutor for SrDdl {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        let mut g = self.0.lock().unwrap();
        g.ddls.push(sql.into());
        if g.desc.is_none() {
            g.desc = Some(vec![
                OlapDescribeRow::new("id", "bigint(20)", "NO", "true"),
                OlapDescribeRow::new("msg", "varchar(64)", "NO", "false"),
            ]);
        }
        Ok(())
    }
    fn describe_table(&mut self, _: &str, _: &str) -> Result<Option<Vec<OlapDescribeRow>>, LakehouseError> {
        Ok(self.0.lock().unwrap().desc.clone())
    }
}

#[test]
fn dual_window_2pc_crash_rehearsal_mid_snapshot_resume_and_iron_ledger() {
    let tmp = ScopedTempDir::new("stage4_2pc_chaos");
    let mut ckpt_store = FsSyncCheckpointStore::new(tmp.join("ckpt")).unwrap();

    let src_tbl = TableId::new("shop", "orders_u64");
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let mk_split = |ep: u64, ids: Vec<Option<i64>>, seqs: Vec<u64>, notes: Vec<&str>, dirty: Option<Vec<bool>>| {
        let n = ids.len();
        let rb = RecordBatch::try_new(
            Arc::clone(&src_schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(UInt64Array::from(seqs)),
                Arc::new(StringViewArray::from(notes)),
            ],
        )
        .unwrap();
        let mask = dirty.map(BooleanBuffer::from);
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, ep, 0, 1, n as u32), rb, mask, None).unwrap()
    };

    let mut source = VecSplitSource {
        spec: TableSpec::new(src_tbl.clone(), Arc::clone(&src_schema), vec!["id".into()]),
        splits: vec![
            mk_split(1, vec![Some(1), Some(2)], vec![10, u64::MAX], vec!["s1_a", "s1_b"], None),
            // Split 2 carries 1 pre-flagged source DLQ row (`id=999`) + 1 NULL-PK row (`None`) -> 2 DLQ rows!
            mk_split(
                2,
                vec![Some(3), Some(999), None],
                vec![30, 40, 50],
                vec!["s2_ok", "zero_date_dlq", "null_pk_dlq"],
                Some(vec![false, true, false]),
            ),
            mk_split(3, vec![Some(4)], vec![400], vec!["s3_tail"], None),
        ],
    };

    let sink_state = Arc::new(Mutex::new(Shared2PcSinkState::default()));
    // Pre-seed stale row `id = 888` to verify `WriteMode::OverwriteTable` wipes on Split 1
    // and does NOT re-wipe Splits 1..2 when resuming Split 3 after crash!
    sink_state.lock().unwrap().rows.insert(888, (888, "stale_must_disappear".into()));
    let mut sink = Mock2PcSink::new(src_tbl.clone(), Arc::clone(&sink_state));

    // 1. Mid-snapshot crash after 2 splits (`CrashAfterSplits(2)`):
    let mut cfg = SyncRunnerConfig {
        pipeline_id: 7,
        table_ord: 1,
        read_mode: ReadMode::SnapshotThenCdc,
        write_mode: WriteMode::OverwriteTable,
        split_target_rows: 2,
        fault_hook: SyncFaultHook::CrashAfterSplits(2),
        ..Default::default()
    };
    assert!(run_table_snapshot_sync(&mut source, &src_tbl, &mut sink, &mut ckpt_store, None, &cfg).is_err());
    assert_eq!(sink_state.lock().unwrap().rows.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);

    // Resume snapshot with `CrashAfterPrepareBeforeManifest` on Split 3 -> leaves orphan prepared 2PC!
    cfg.fault_hook = SyncFaultHook::CrashAfterPrepareBeforeManifest;
    assert!(run_table_snapshot_sync(&mut source, &src_tbl, &mut sink, &mut ckpt_store, None, &cfg).is_err());
    assert_eq!(sink_state.lock().unwrap().prepared.len(), 1, "orphan 2PC tx must sit in prepared state");

    // Resume snapshot with `CrashAfterManifestBeforeCommit` -> MUST abort orphan 2PC first, then prepare & save manifest!
    cfg.fault_hook = SyncFaultHook::CrashAfterManifestBeforeCommit;
    assert!(run_table_snapshot_sync(&mut source, &src_tbl, &mut sink, &mut ckpt_store, None, &cfg).is_err());
    assert_eq!(sink_state.lock().unwrap().aborted_labels, vec!["deltaring_p7_t1_e3"]);
    assert_eq!(sink_state.lock().unwrap().prepared.len(), 1, "new prepared token must await forward commit");

    // Final clean resume -> MUST commit pending token forward (`recovered_pending_commits == 1`) with 0 rollbacks!
    cfg.fault_hook = SyncFaultHook::None;
    let rep = run_table_snapshot_sync(&mut source, &src_tbl, &mut sink, &mut ckpt_store, None, &cfg).unwrap();
    assert_eq!(rep.recovered_pending_commits, 1);
    assert_eq!(sink_state.lock().unwrap().prepared.len(), 0);
    assert_eq!(
        sink_state.lock().unwrap().rows,
        BTreeMap::from([
            (1, (10, "s1_a".into())),
            (2, (i128::from(u64::MAX), "s1_b".into())),
            (3, (30, "s2_ok".into())),
            (4, (400, "s3_tail".into())),
        ])
    );

    // 2. Apply a CDC epoch with `-1` key-only Delete on `id = 1` (NULL non-PK `note` on `-1` row must NOT trigger DLQ!)
    //    and `-1/+1` Update on `id = 3`:
    let sink_spec = sink.inspect_table(&src_tbl).unwrap().unwrap();
    let (mut ckpt, _, _) = recover_table_crash_window(&mut sink, &mut ckpt_store, 7, 1).unwrap();
    let cdc_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("seq_u64", DataType::UInt64, true),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let cdc_rb = RecordBatch::try_new(
        Arc::clone(&cdc_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(3), Some(3)])),
            Arc::new(UInt64Array::from(vec![None, Some(30), Some(303)])),
            Arc::new(StringViewArray::from(vec![None::<&str>, Some("s2_ok"), Some("s2_updated")])),
        ],
    )
    .unwrap();
    let cdc_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(7, 1, 0, 4, 0, 1, 3),
        cdc_rb,
        None,
        Some(ScalarBuffer::from(vec![-1i32, -1, 1])),
    )
    .unwrap();
    let prog = ckpt.state.table_progress.get(&src_tbl.canonical_key()).cloned().unwrap();
    let mut upsert_cfg = cfg.clone();
    upsert_cfg.write_mode = WriteMode::Upsert;
    commit_changelog_epoch(
        &[ChangelogBatch::from_deltaring(cdc_qb)],
        &sink_spec,
        &mut sink,
        &mut ckpt,
        &mut ckpt_store,
        WriteMode::Upsert,
        prog,
        &upsert_cfg,
    )
    .unwrap();

    ckpt.iron_ledger.verify_conservation().unwrap();
    assert_eq!(ckpt.iron_ledger.source_rows, 9); // 6 snapshot + 3 CDC physical rows
    assert_eq!(ckpt.iron_ledger.synthesized_rows, 0);
    assert_eq!(ckpt.iron_ledger.aux_dlq_rows, 2);
    assert_eq!(ckpt.iron_ledger.filtered_rows, 1); // `-1` old variant of `id = 3` folded into `1` physical upsert!
    assert_eq!(ckpt.iron_ledger.sink_committed_rows, 6); // 4 snapshot + 1 delete(`id=1`) + 1 upsert(`id=3`)
    assert_eq!(sink_state.lock().unwrap().rows.get(&1), None);
    assert_eq!(sink_state.lock().unwrap().rows.get(&3), Some(&(303, "s2_updated".into())));
}

#[test]
fn voq_multitable_async_ddl_transient_retry_bad_table_quarantine_and_nxm_iceberg_reconcile() {
    let tmp = ScopedTempDir::new("stage4_voq_nxm");
    let fjall = Arc::new(FjallStateStore::open(tmp.join("fjall"), 8 * 1024 * 1024).unwrap());
    let ckpt_store = MemorySyncCheckpointStore::default();

    let src_caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(
        42,
        src_caps,
        VoqConfig { max_txn_mem_bytes: 1024, max_consecutive_table_errors: 3 },
        fjall,
        ckpt_store,
    )
    .unwrap();

    // Table 1 -> Real `SyncIcebergTransactionalSink`!
    let t_ice = TableId::new("lake", "orders_ice");
    let s_ice_v1 = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let s_ice_v2 = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("note", DataType::Utf8View, false),
        Field::new("discount", DataType::Float64, true),
    ]));
    let ice_dir = tmp.join("ice_tbl");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&ice_dir).unwrap());
    let ice_committer = SyncIcebergV2Committer::open_or_create(ice_be, "orders_ice", Vec::new()).unwrap();
    let ice_sink = SyncIcebergTransactionalSink::new(t_ice.clone(), vec!["_id".into()], ice_committer);
    driver
        .register_table_sink(
            TableSpec::new(t_ice.clone(), Arc::clone(&s_ice_v1), vec!["_id".into()]),
            Box::new(ice_sink),
            WriteMode::Upsert,
        )
        .unwrap();

    // Table 2 -> `OlapTableSink` (StarRocks `OrderedOpStream` zero-HashMap `__op` 2PC)!
    let t_sr = TableId::new("olap", "events_sr");
    let s_sr = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("msg", DataType::Utf8View, false),
    ]));
    let sr_cap = Arc::new(Mutex::new(SrCapture::default()));
    let sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "olap",
        "events_sr",
        StarRocks2PcCommitter::new(42, SrTrans(Arc::clone(&sr_cap))),
        SrDdl(Arc::clone(&sr_cap)),
    );
    driver
        .register_table_sink(
            TableSpec::new(t_sr.clone(), Arc::clone(&s_sr), vec!["id".into()]),
            Box::new(sr_sink),
            WriteMode::Upsert,
        )
        .unwrap();

    // Table 3 -> Faulty table: 1 transient error (requeued & recovered!), then 3 fatal errors -> `Quarantined`!
    let t_bad = TableId::new("app", "flaky_tbl");
    let s_bad = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let bad_state = Arc::new(Mutex::new(Shared2PcSinkState { fail_remaining: 1, ..Default::default() }));
    driver
        .register_table_sink(
            TableSpec::new(t_bad.clone(), Arc::clone(&s_bad), vec!["id".into()]),
            Box::new(Mock2PcSink::new(t_bad.clone(), Arc::clone(&bad_state))),
            WriteMode::Upsert,
        )
        .unwrap();

    let mk_data = |tbl: &TableId, lsn: u64, rb: RecordBatch, weights: Vec<i32>| -> CdcEvent {
        let n = rb.num_rows() as u32;
        let qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(42, 1, 0, lsn, 0, 1, n),
            rb,
            None,
            Some(ScalarBuffer::from(weights)),
        )
        .unwrap();
        CdcEvent::Data {
            xid: None,
            table: tbl.clone(),
            cursor: OpaqueCursor::from_u64(lsn),
            batch: ChangelogBatch::from_deltaring(qb).with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; n as usize])),
        }
    };

    let mut stream = VecCdcStream { events: Default::default(), acked: Vec::new() };
    // Interleaved `Data(v1)` -> `SchemaChanged(v2)` -> `Data(v2)` in one stream + StarRocks `-1/+1` + transient flaky batch!
    stream.events.push_back(mk_data(
        &t_ice,
        10,
        RecordBatch::try_new(Arc::clone(&s_ice_v1), vec![Arc::new(StringViewArray::from(vec!["1", "2"])), Arc::new(StringViewArray::from(vec!["v1_a", "v1_b"]))]).unwrap(),
        vec![1, 1],
    ));
    stream.events.push_back(mk_data(
        &t_sr,
        11,
        RecordBatch::try_new(Arc::clone(&s_sr), vec![Arc::new(Int64Array::from(vec![100, 100])), Arc::new(StringViewArray::from(vec!["old", "new"]))]).unwrap(),
        vec![-1, 1],
    ));
    stream.events.push_back(mk_data(
        &t_bad,
        12,
        RecordBatch::try_new(Arc::clone(&s_bad), vec![Arc::new(Int64Array::from(vec![7])), Arc::new(UInt64Array::from(vec![77])), Arc::new(StringViewArray::from(vec!["survived_transient"]))]).unwrap(),
        vec![1],
    ));
    stream.events.push_back(CdcEvent::SchemaChanged {
        xid: None,
        table: t_ice.clone(),
        new_spec: TableSpec::new(t_ice.clone(), Arc::clone(&s_ice_v2), vec!["_id".into()]),
        cursor: OpaqueCursor::from_u64(13),
    });
    stream.events.push_back(mk_data(
        &t_ice,
        14,
        RecordBatch::try_new(
            Arc::clone(&s_ice_v2),
            vec![
                Arc::new(StringViewArray::from(vec!["2", "3"])),
                Arc::new(StringViewArray::from(vec!["v2_b_upd", "v2_c"])),
                Arc::new(Float64Array::from(vec![Some(0.15), Some(0.25)])),
            ],
        )
        .unwrap(),
        vec![1, 1],
    ));

    // Round 1 breaks right at `SchemaChanged(13)` (flushing `t_ice` v1 + evolving to v2; `t_bad` hits 1 transient error & requeues!)
    let r1 = driver.step_cdc_round(&mut stream, 64).unwrap();
    assert_eq!(r1.ddl_evolutions_applied, 1);
    assert!(r1.newly_quarantined.is_empty());
    assert_eq!(r1.acked_global_cursor, Some(OpaqueCursor::from_u64(11)), "requeued t_bad(12) must hold back acked_global_cursor at 11");

    // Round 2 commits `t_ice` v2 (`lsn 14`) AND commits the requeued `t_bad` (`lsn 12`) with ZERO lost rows;
    // once all queues are drained, idle `t_sr` advances to the global safe watermark (`14`) instead of freezing the WAL slot!
    let r2 = driver.step_cdc_round(&mut stream, 64).unwrap();
    assert_eq!(bad_state.lock().unwrap().rows.get(&7), Some(&(77, "survived_transient".into())));
    assert_eq!(r2.acked_global_cursor, Some(OpaqueCursor::from_u64(14)));

    // Verify StarRocks received zero-HashMap `__op` column (`[1, 0]` for `[-1, +1]`)!
    {
        let g = sr_cap.lock().unwrap();
        assert_eq!(g.batches.len(), 1);
        assert!(g.batches[0].column_by_name(ORDERED_OP_COLUMN).is_some());
    }

    // Now inject 3 consecutive fatal errors on `t_bad` while advancing `t_ice` & `t_sr` to `lsn >= 30`:
    bad_state.lock().unwrap().fail_remaining = 3;
    stream.events.push_back(mk_data(
        &t_bad,
        20,
        RecordBatch::try_new(Arc::clone(&s_bad), vec![Arc::new(Int64Array::from(vec![8])), Arc::new(UInt64Array::from(vec![88])), Arc::new(StringViewArray::from(vec!["fatal"]))]).unwrap(),
        vec![1],
    ));
    stream.events.push_back(mk_data(
        &t_ice,
        30,
        RecordBatch::try_new(Arc::clone(&s_ice_v2), vec![Arc::new(StringViewArray::from(vec!["1"])), Arc::new(StringViewArray::from(vec!["del"])), Arc::new(Float64Array::from(vec![None]))]).unwrap(),
        vec![-1],
    ));
    stream.events.push_back(mk_data(
        &t_sr,
        31,
        RecordBatch::try_new(Arc::clone(&s_sr), vec![Arc::new(Int64Array::from(vec![200])), Arc::new(StringViewArray::from(vec!["ok"]))]).unwrap(),
        vec![1],
    ));
    for _ in 0..3 {
        let _ = driver.step_cdc_round(&mut stream, 64).unwrap();
    }
    assert!(matches!(driver.table_voq_state(&t_bad), Some(TableVoqState::Quarantined { .. })));
    // While `t_bad(20)` was retrying on rounds 1..2, `ack` stayed held at `14`; once `t_bad` is quarantined
    // and both `t_ice(30)` & `t_sr(31)` are drained, global safe watermark advances to `31`!
    assert_eq!(stream.acked.last(), Some(&OpaqueCursor::from_u64(31)));
    driver.iron_ledger().verify_conservation().unwrap();

    // Cross-Connector `N x M` Sync: `SyncIcebergV2Source` (`orders_ice` with Equality Delete + v2 column)
    // -> `MongoSidecarConnector` (`IpcSidecarBridge`), then verify 64-VNode fingerprint parity!
    let mut ice_src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), t_ice.clone()).unwrap();
    let mongo_store = Arc::new(Mutex::new(InMemoryMongoBackend::new(
        MongoSchemaMode::ControlledFlatten { max_expanded_columns: 8 },
        true,
    )));

    // Execute MongoDB sidecar over a stateful loopback TCP `StreamSidecarTransport` worker thread!
    let mongo_coll = TableId::new("lake_mirror", "orders_mongo");
    let st_clone = Arc::clone(&mongo_store);
    let spawner: SidecarSpawner = Box::new(move || {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st_srv = Arc::clone(&st_clone);
        std::thread::spawn(move || {
            if let Ok((srv_sock, _)) = listener.accept() {
                let r_sock = srv_sock.try_clone().unwrap();
                let _ = serve_mongo_sidecar_loop(&mut *st_srv.lock().unwrap(), r_sock, srv_sock);
            }
        });
        let cli = std::net::TcpStream::connect(addr).unwrap();
        let cli_r = cli.try_clone().unwrap();
        Ok(Box::new(StreamSidecarTransport::new(cli_r, cli)))
    });
    let mut mongo_conn = MongoSidecarConnector::new(spawner, mongo_coll.clone(), true);
    let mut m_ckpt = MemorySyncCheckpointStore::default();
    let m_rep = run_table_snapshot_sync(
        &mut ice_src,
        &t_ice,
        &mut mongo_conn,
        &mut m_ckpt,
        None,
        &SyncRunnerConfig {
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::Upsert,
            ..Default::default()
        },
    )
    .unwrap();
    m_rep.iron_ledger.verify_conservation().unwrap();
    assert_eq!(m_rep.iron_ledger.sink_committed_rows, 2); // surviving keys `"2"` ("v2_b_upd", 0.15) & `"3"` ("v2_c", 0.25)

    // Compare 64-VNode content fingerprints across `SyncIcebergV2Source` vs `MongoSidecarConnector`!
    let canonical = TableSpec::new(
        mongo_coll.clone(),
        Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("note", DataType::Utf8View, true),
            Field::new("discount", DataType::Float64, true),
        ])),
        vec!["_id".into()],
    );
    let mut ice_src2 = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), t_ice).unwrap();
    let ice_fp = scan_table_vnode_fingerprints(&mut ice_src2, &TableId::new("lake", "orders_ice"), Some(&canonical), 16, 64).unwrap();
    let mongo_fp = scan_table_vnode_fingerprints(&mut mongo_conn, &mongo_coll, Some(&canonical), 16, 64).unwrap();
    assert_eq!(ice_fp, mongo_fp, "Iceberg v2 Equality-Delete table and MongoDB Sidecar mirror must match all 64 VNodes!");
    let _ = StreamSidecarTransport::<Cursor<Vec<u8>>, Vec<u8>>::new;
}

#[test]
fn stage4_adversarial_p0_p1_regressions_not_null_dlq_neg_scale_aborted_ddl_and_truncate_retry() {
    use deltaring_connector::align_batch_to_sink_spec;
    use deltaring_state::MemStateStore;

    // 1. P0-2 + P1-3 + P1-4: `NOT NULL` sink column receiving overflow / NaN / negative-scale `Decimal128(10, -2)`
    //    must route dirty rows to `1-bit dlq_mask` without `ArrowError::InvalidArgumentError`, and preserve case sensitivity!
    let dst_spec = TableSpec::new(
        TableId::new("fin", "strict_nn"),
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("hundreds", DataType::Decimal128(10, -2), false),
            Field::new("Amount", DataType::Utf8View, false),
            Field::new("amount", DataType::Utf8View, true),
        ])),
        vec!["id".into()],
    );
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("hundreds", DataType::UInt64, false),
        Field::new("Amount", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        src_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            // Row 0: 500 -> unscaled 5 (valid); Row 1: 55 -> not divisible by 100 (DLQ!); Row 2: 700 -> valid, but NaN float!
            Arc::new(UInt64Array::from(vec![500, 55, 700])),
            Arc::new(Float64Array::from(vec![12.5, 1.0, f64::NAN])),
        ],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), rb, None, None).unwrap();
    let (aligned, dlq_rb) = align_batch_to_sink_spec(&qb, &dst_spec, None, true).unwrap();
    assert_eq!(aligned.dlq_count(), 2, "row 1 (55 not multiple of 10^2) and row 2 (NaN -> Utf8View) must be DLQ");
    assert_eq!(dlq_rb.unwrap().num_rows(), 2);
    // Case-sensitive lookup must NOT copy `"Amount"` into `"amount"`!
    assert!(aligned.payload.column(3).is_null(0));

    // 2. P1-7 + P0-6: Aborted transactional `SchemaChanged` must NEVER evolve sink, and transient `Truncate`
    //    error must requeue `TableControlEvent::Truncated` and wipe stale rows on the retry round!
    let store = Arc::new(MemStateStore::default());
    let mut drv = MultiTableVoqDriver::new(
        99,
        SourceCapabilities { supports_cdc: true, ..Default::default() },
        VoqConfig { max_txn_mem_bytes: 4096, max_consecutive_table_errors: 3 },
        store,
        MemorySyncCheckpointStore::default(),
    )
    .unwrap();
    let tbl = TableId::new("app", "tx_ddl");
    let v1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let v2_extra = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("note", DataType::Utf8View, false),
        Field::new("aborted_col", DataType::Utf8View, true),
    ]));
    let st = Arc::new(Mutex::new(Shared2PcSinkState::default()));
    st.lock().unwrap().rows.insert(1, (10, "pre_truncate_stale".into()));
    drv.register_table_sink(
        TableSpec::new(tbl.clone(), Arc::clone(&v1), vec!["id".into()]),
        Box::new(Mock2PcSink::new(tbl.clone(), Arc::clone(&st))),
        WriteMode::Upsert,
    )
    .unwrap();

    let mut cdc = VecCdcStream { events: Default::default(), acked: Vec::new() };
    cdc.events.push_back(CdcEvent::Begin { xid: 500, cursor: OpaqueCursor::from_u64(1), commit_ts_ms: 0 });
    cdc.events.push_back(CdcEvent::SchemaChanged {
        xid: Some(500),
        table: tbl.clone(),
        new_spec: TableSpec::new(tbl.clone(), v2_extra, vec!["id".into()]),
        cursor: OpaqueCursor::from_u64(2),
    });
    cdc.events.push_back(CdcEvent::Abort { xid: 500 });
    // Now emit a real `Truncate` while `fail_remaining = 1` (transient error on round 1 -> succeeds on round 2!)
    st.lock().unwrap().fail_remaining = 1;
    cdc.events.push_back(CdcEvent::Truncate {
        xid: None,
        tables: vec![tbl.clone()],
        cursor: OpaqueCursor::from_u64(3),
    });

    let rep1 = drv.step_cdc_round(&mut cdc, 64).unwrap();
    assert_eq!(rep1.ddl_evolutions_applied, 0, "aborted transactional DDL must never evolve target sink");
    assert_eq!(st.lock().unwrap().schema.as_ref().unwrap().fields().len(), 3);
    assert_eq!(st.lock().unwrap().rows.len(), 1, "transient error blocked truncate on round 1");

    let _rep2 = drv.step_cdc_round(&mut cdc, 64).unwrap();
    assert!(st.lock().unwrap().rows.is_empty(), "requeued Truncated barrier must wipe stale rows on round 2!");
}
