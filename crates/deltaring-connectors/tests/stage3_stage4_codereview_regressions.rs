//! Adversarial Red-Team Regression Suite Covering All 45 Stage-3 & Stage-4 Code-Review Items
//! (`A-01..A-13`, `B-01..B-13`, `C-01..C-09`, `D-01..D-09`, `P2-1..P2-6`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampSecondArray, UInt32Array, UInt64Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    align_batch_to_sink_spec, align_sink_table_schema, cap_dynamic_document_columns,
    commit_changelog_epoch, diff_table_schema, lower_epoch_batches, lower_epoch_batches_with_kinds,
    plan_sink_table_schema, reconcile_split_with_dblog_window, recover_table_crash_window,
    run_table_snapshot_sync, scan_table_vnode_fingerprints, with_logical_type, CappedPopOutcome,
    CdcEvent, ChangelogBatch, ColumnEvolution, CommitGuarantee, ConnectorError, CursorFence,
    DropColumnPolicy, FingerprintMode, FsSyncCheckpointStore, IpcSidecarBridge, LogicalType,
    MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter,
    OpaqueCursor, PreparedToken, RdbmsDialect, ReadMode, RowKind, SidecarCdcWire,
    SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader, SidecarFrameWriter,
    SidecarSpawner, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    StreamSidecarTransport, SyncCheckpointStore, SyncFaultHook, SyncPhase, SyncRunnerConfig,
    TableControlEvent, TableId, TableSchemaPlan, TableSpec, TableSyncProgress, TableVoqSegment,
    TableVoqState, TransactionalTableSink, VNodeFingerprintTracker, VoqConfig, VoqCoordinator,
    WalMutation, WriteMode, OVERFLOW_JSON_COLUMN,
};
use deltaring_connectors::{
    align_params_to_sql_placeholders, arrow_type_to_clickhouse_sql, batch_to_mongo_bulk_ops_multi,
    canonical_id_to_json_value, clickhouse_type_to_arrow, decode_mongo_docs_to_batch, decode_mysql_text_rows, extract_canonical_id,
    infer_mongo_arrow_schema, mongo_sink_capabilities, render_mysql_create_table_sql,
    serve_mongo_sidecar_loop, validate_mongo_cdc_preflight,
    validate_mongo_cdc_preflight_for_target, AdbcDialectExecutor, AdbcDialectSink,
    AdbcDialectSource, BeginTxnResponse, DiscoveredMysqlColumn, DiscoveredMysqlTable,
    EnterpriseRdbmsDialect, InMemoryMongoBackend, LakehouseError, LocalFsBackend, MongoSchemaMode,
    MongoSidecarConnector, MysqlBinlogCursor, MysqlBinlogDecoder, MysqlCatalogSplitAdapter,
    MysqlCommitMode, MysqlError, MysqlPkToken, MysqlQueryResult, MysqlSplitBound, MysqlSqlExecutor,
    MysqlTransactionalSink, OlapDdlExecutor, OlapDescribeRow, OlapDialect, OlapTableSink,
    OracleDialect, PgCommitMode, PgSqlExecutor, PgTransactionalSink, SqlServerDialect,
    StarRocks2PcCommitter, StarRocksTransport, SyncIcebergTransactionalSink,
    SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_core::{frame_flags, DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir};

fn mk_qb(rb: RecordBatch, weights: Option<Vec<i32>>, epoch: u64) -> DeltaBatch {
    let n = rb.num_rows() as u32;
    let env = FrameEnvelope::new_data(1, 1, 0, epoch, 0, 1, n);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

struct DeadSink(TableId);
impl SinkSchemaAdmin for DeadSink {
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
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
}
impl TransactionalTableSink for DeadSink {
    fn table_id(&self) -> &TableId { &self.0 }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
    fn write_op(&mut self, _: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
    fn prepare_epoch(&mut self, _: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        Err(ConnectorError::Transport("dead sink unreachable".into()))
    }
}

#[derive(Default)]
struct SimpleSrState {
    ddls: Vec<String>,
    batches: Vec<RecordBatch>,
    committed: HashSet<String>,
}
#[derive(Clone)]
struct SimpleSrMock(Arc<Mutex<SimpleSrState>>);
impl StarRocksTransport for SimpleSrMock {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        if self.0.lock().unwrap().committed.contains(label) {
            return Ok(BeginTxnResponse::AlreadyCommitted);
        }
        Ok(BeginTxnResponse::Started { txn_id: 1 })
    }
    fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> {
        self.0.lock().unwrap().batches.push(b.clone());
        Ok(b.num_rows() as u64)
    }
    fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
    fn commit(&mut self, label: &str, _: i64) -> Result<(), LakehouseError> {
        self.0.lock().unwrap().committed.insert(label.to_string());
        Ok(())
    }
    fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
}
impl OlapDdlExecutor for SimpleSrMock {
    fn inspect_existing_schema(&mut self, _: &str, _: &str) -> Result<Option<Arc<Schema>>, LakehouseError> { Ok(None) }
    fn describe_table(&mut self, _: &str, _: &str) -> Result<Option<Vec<OlapDescribeRow>>, LakehouseError> {
        Ok(Some(vec![
            OlapDescribeRow::new("id", "bigint", "NO", "true"),
            OlapDescribeRow::new("nn_price", "decimal(10, 2)", "NO", "false"),
            OlapDescribeRow::new("nn_name", "varchar(32)", "NO", "false"),
        ]))
    }
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        self.0.lock().unwrap().ddls.push(sql.to_string());
        Ok(())
    }
}

struct QueueCdc(VecDeque<CdcEvent>, Vec<OpaqueCursor>);
impl MultiplexedCdcStream for QueueCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.0.pop_front()) }
    fn ack_cursor(&mut self, c: &OpaqueCursor) -> Result<(), ConnectorError> { self.1.push(c.clone()); Ok(()) }
}

fn count_iceberg_rows(ice_dir: &std::path::Path, tbl: &TableId) -> usize {
    let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(ice_dir).unwrap()), tbl.clone()).unwrap();
    let spec = src.table_spec(tbl).unwrap();
    let mut cur = None;
    let mut rows = 0usize;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 64).unwrap() {
        cur = Some(nc);
        for qb in src.read_split(&spec, &sp).unwrap() {
            rows += qb.unwrap().num_rows();
        }
    }
    rows
}

#[test]
fn review_group_a_non2pc_window1_fence_prior_safe_watermark_async_ddl_quarantine_and_dlq_durability() {
    let tmp = ScopedTempDir::new("rev_group_a");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let tbl = TableId::new("lake", "items");
    let spec = TableSpec::new(tbl.clone(), Arc::clone(&schema), vec!["id".into()]);

    // A-01: Non-2PC `SyncIcebergTransactionalSink` Window-1 crash (`CrashAfterPrepareBeforeManifest`) on row 1,
    // followed by coalescing `[row 1, row 2]` into `epoch_id = 1`: MUST commit BOTH rows (zero dropped rows)!
    let ice_dir = tmp.join("ice_a01");
    let mut ckpt_store = FsSyncCheckpointStore::new(tmp.join("ckpt_a01")).unwrap();
    let mut ice_sink = SyncIcebergTransactionalSink::new(
        tbl.clone(),
        vec!["id".into()],
        SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&ice_dir).unwrap()), "items", Vec::new()).unwrap(),
    );
    ice_sink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();
    let cb1 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["r1"]))]).unwrap(),
        Some(vec![1]),
        1,
    ));
    let cb2 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![2])), Arc::new(StringViewArray::from(vec!["r2"]))]).unwrap(),
        Some(vec![1]),
        1,
    ));
    let mut cfg = SyncRunnerConfig {
        pipeline_id: 7,
        table_ord: 1,
        fault_hook: SyncFaultHook::CrashAfterPrepareBeforeManifest,
        ..Default::default()
    };
    let (mut ckpt, _, _) = recover_table_crash_window(&mut ice_sink, &mut ckpt_store, 7, 1).unwrap();
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
        high_fence: None, committed_cursor: Some(OpaqueCursor::from_u64(10)),
    };
    assert!(commit_changelog_epoch(std::slice::from_ref(&cb1), &spec, &mut ice_sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog.clone(), &cfg).is_err());
    cfg.fault_hook = SyncFaultHook::None;
    let (ledger, _) = commit_changelog_epoch(&[cb1, cb2], &spec, &mut ice_sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg).unwrap();
    assert_eq!(ledger.sink_committed_rows, 2);
    assert_eq!(count_iceberg_rows(&ice_dir, &tbl), 2, "A-01: Window-1 crash + coalesced retry must preserve both rows");

    // A-11: `Truncated` / 0-row `OverwriteTable` on `SyncIcebergTransactionalSink` & `OlapTableSink` MUST wipe rows!
    let prog2 = TableSyncProgress {
        phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
        high_fence: None, committed_cursor: Some(OpaqueCursor::from_u64(20)),
    };
    commit_changelog_epoch(&[], &spec, &mut ice_sink, &mut ckpt, &mut ckpt_store, WriteMode::OverwriteTable, prog2, &cfg).unwrap();
    assert_eq!(count_iceberg_rows(&ice_dir, &tbl), 0, "A-11: empty OverwriteTable/Truncate on Iceberg must wipe old rows");

    let sr_state = Arc::new(Mutex::new(SimpleSrState::default()));
    let mut sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "t_trunc",
        StarRocks2PcCommitter::new(1, SimpleSrMock(Arc::clone(&sr_state))),
        SimpleSrMock(Arc::clone(&sr_state)),
    );
    sr_sink.begin_epoch("deltaring_sr_trunc", 1, WriteMode::OverwriteTable).unwrap();
    let sr_tok = sr_sink.prepare_epoch("deltaring_sr_trunc", 1).unwrap();
    assert!(sr_state.lock().unwrap().ddls.is_empty(), "Window-1 prepare must not prematurely TRUNCATE");
    sr_sink.commit_epoch(&sr_tok).unwrap();
    assert!(sr_state.lock().unwrap().ddls.iter().any(|s| s == "TRUNCATE TABLE `analytics`.`t_trunc`"));

    // A-02, A-05, A-06, A-08: VOQ open `staged_txns` holdback + `SchemaChanged { xid }` + idle table watermark!
    let fjall = Arc::new(FjallStateStore::open(tmp.join("fjall_a"), 8 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 1024, max_consecutive_table_errors: 3 },
        fjall,
    )
    .unwrap();
    let (ta, tb, tc_idle) = (TableId::new("s", "a"), TableId::new("s", "b"), TableId::new("s", "c_idle"));
    for t in [&ta, &tb, &tc_idle] {
        voq.register_table(t.clone(), None);
    }
    voq.ingest_event(CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(50), commit_ts_ms: 0 }).unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(10),
        table: ta.clone(),
        cursor: OpaqueCursor::from_u64(51),
        batch: ChangelogBatch::from_deltaring(mk_qb(
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["uncommitted"]))]).unwrap(),
            Some(vec![1]),
            1,
        )),
    }).unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: tb.clone(),
        cursor: OpaqueCursor::from_u64(80),
        batch: ChangelogBatch::from_deltaring(mk_qb(
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![2])), Arc::new(StringViewArray::from(vec!["b_ok"]))]).unwrap(),
            Some(vec![1]),
            1,
        )),
    }).unwrap();
    let Some(TableVoqSegment::Data(items)) = voq.pop_next_segment(&tb) else { panic!("expected tb data") };
    let upper_cursor = items.last().unwrap().0.clone();
    voq.mark_table_committed(&tb, upper_cursor);
    assert_eq!(voq.compute_global_min_cursor(), None, "A-02: open txn at 50 with no prior safe cursor must hold back ack");

    let s_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
        Field::new("extra", DataType::Int64, true),
    ]));
    voq.ingest_event(CdcEvent::SchemaChanged {
        xid: None,
        table: tb.clone(),
        new_spec: TableSpec::new(tb.clone(), Arc::clone(&s_v2), vec!["id".into()]),
        cursor: OpaqueCursor::from_u64(85),
    }).unwrap();
    voq.ingest_event(CdcEvent::Abort { xid: 10 }).unwrap();
    let Some(TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec: new_sp, cursor: c85 })) = voq.pop_next_segment(&tb) else {
        panic!("A-06: autocommit SchemaChanged on tb must NOT be rolled back by unrelated session 10 abort!");
    };
    assert_eq!(new_sp.schema.fields().len(), 3);
    voq.mark_table_committed(&tb, c85);
    assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(85)), "A-08: idle tc_idle must not freeze global watermark");

    // A-04: `reconcile_split_with_dblog_window` reconciles concurrent update & delete inside `[low_lsn, high_lsn]`!
    let snap_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(StringViewArray::from(vec!["stale_1", "to_delete_2"]))],
    ).unwrap();
    let upd_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["fresh_1"]))],
    ).unwrap();
    let del_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![2])), Arc::new(StringViewArray::from(vec!["to_delete_2"]))],
    ).unwrap();
    let window_muts = vec![
        WalMutation::Begin { xid: 1, lsn: 105, ts: 0 },
        WalMutation::Upsert { xid: 1, row: upd_rb },
        WalMutation::Delete { xid: 1, old_row: del_rb },
        WalMutation::Commit { xid: 1, lsn: 108, ts: 0 },
    ];
    let reconciled = reconcile_split_with_dblog_window(1, &snap_rb, &[String::from("id")], 100, 110, &window_muts).unwrap();
    let mut tracker = VNodeFingerprintTracker::new(&schema, &[String::from("id")], 8, FingerprintMode::StatelessFullImage).unwrap();
    for qb in &reconciled {
        tracker.observe_zset_batch(qb).unwrap();
    }
    let expected_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["fresh_1"]))],
    ).unwrap();
    let mut exp_tracker = VNodeFingerprintTracker::new(&schema, &[String::from("id")], 8, FingerprintMode::StatelessFullImage).unwrap();
    exp_tracker.observe_zset_batch(&mk_qb(expected_rb, Some(vec![1]), 1)).unwrap();
    assert_eq!(tracker.buckets(), exp_tracker.buckets(), "A-04: DBLog window reconciliation must match updated row 1 & deleted row 2");

    // A-07 & A-09 & A-13: Persisted `Quarantined` dead sink must NOT block restart, and duplicate table registration is rejected!
    let ckpt_dir_q = tmp.join("ckpt_quarantine");
    {
        let mut store = FsSyncCheckpointStore::new(&ckpt_dir_q).unwrap();
        let mut ck = store.load().unwrap().unwrap_or_default();
        ck.pipeline_id = 99;
        ck.state.table_progress.insert(
            TableId::new("s", "dead").canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "sink offline".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        store.save(&ck).unwrap();
    }
    let mut drv = MultiTableVoqDriver::new(
        99,
        SourceCapabilities { supports_cdc: true, ..Default::default() },
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        FsSyncCheckpointStore::new(&ckpt_dir_q).unwrap(),
    ).unwrap();
    let dead_id = TableId::new("s", "dead");
    drv.register_table_sink(
        TableSpec::new(dead_id.clone(), Arc::clone(&schema), vec!["id".into()]),
        Box::new(DeadSink(dead_id.clone())),
        WriteMode::Upsert,
    ).unwrap();
    assert!(matches!(drv.table_voq_state(&dead_id), Some(TableVoqState::Quarantined { .. })));
    assert!(drv.register_table_sink(
        TableSpec::new(dead_id.clone(), Arc::clone(&schema), vec!["id".into()]),
        Box::new(DeadSink(dead_id)),
        WriteMode::Upsert,
    ).is_err(), "A-09: duplicate table registration must be rejected");
    let _ = QueueCdc(VecDeque::new(), Vec::new());
}

#[derive(Default)]
struct HexPkMysqlMock {
    queries: Vec<String>,
}
impl MysqlSqlExecutor for HexPkMysqlMock {
    fn execute_mysql(&mut self, _: &str) -> Result<u64, MysqlError> { Ok(0) }
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
        self.queries.push(sql.to_string());
        if sql.contains("LIMIT 2 OFFSET ") {
            if sql.contains("WHERE") {
                return Ok(MysqlQueryResult::default());
            }
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"hex:4142".to_vec())]],
                affected_rows: 0,
            });
        }
        Ok(MysqlQueryResult {
            columns: Vec::new(),
            rows: vec![vec![Some(b"hex:4142".to_vec())]],
            affected_rows: 0,
        })
    }
    fn inspect_mysql_table(&mut self, db: &str, tbl: &str) -> Result<Option<DiscoveredMysqlTable>, MysqlError> {
        Ok(Some(DiscoveredMysqlTable {
            database: db.into(),
            name: tbl.into(),
            columns: vec![DiscoveredMysqlColumn {
                name: "k".into(), data_type: "varchar".into(), column_type: "varchar(32)".into(),
                nullable: false, char_max_len: Some(32), num_precision: None, num_scale: None, charset_name: None,
            }],
            pk_columns: vec!["k".into()],
        }))
    }
}

fn make_binlog_pkt(event_type: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let total = 19 + body.len();
    let mut pkt = Vec::with_capacity(total);
    pkt.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    pkt.push(event_type);
    pkt.extend_from_slice(&1u32.to_le_bytes());
    pkt.extend_from_slice(&(total as u32).to_le_bytes());
    pkt.extend_from_slice(&next_pos.to_le_bytes());
    pkt.extend_from_slice(&0u16.to_le_bytes());
    pkt.extend_from_slice(body);
    pkt
}

fn make_query_body(db: &str, sql: &str) -> Vec<u8> {
    let mut b = vec![0u8; 13];
    b[8] = db.len() as u8;
    b.extend_from_slice(db.as_bytes());
    b.push(0);
    b.extend_from_slice(sql.as_bytes());
    b
}

#[test]
fn review_group_b_mysql8_json_opaque_binary_pad_enum_xa_minimal_utf8_sql_hex_pk_and_upsert() {
    // B-05: UTF-8 CJK `TRUNCATE /* cmt */ \`ab表\`` (no mid-codepoint panic!) & `TRUNCATE table_orders`!
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor { file: "mysql-bin.000002".into(), pos: 4, gtid: None });
    let ev_cjk = dec.decode_event(&make_binlog_pkt(2, 100, &make_query_body("shop", "/* hdr */ TRUNCATE `ab表`"))).unwrap();
    match ev_cjk {
        Some(CdcEvent::Truncate { tables, .. }) => assert_eq!(tables, vec![TableId::new("shop", "ab表")]),
        other => panic!("expected CJK Truncate, got {other:?}"),
    }
    let ev_prefix = dec.decode_event(&make_binlog_pkt(2, 150, &make_query_body("shop", "TRUNCATE table_orders"))).unwrap();
    match ev_prefix {
        Some(CdcEvent::Truncate { tables, .. }) => assert_eq!(tables, vec![TableId::new("shop", "table_orders")]),
        other => panic!("expected table_orders Truncate, got {other:?}"),
    }

    let disc = DiscoveredMysqlTable {
        database: "shop".into(),
        name: "rich_my".into(),
        columns: vec![
            DiscoveredMysqlColumn {
                name: "bkey".into(), data_type: "binary".into(), column_type: "binary(4)".into(),
                nullable: false, char_max_len: Some(4), num_precision: None, num_scale: None, charset_name: None,
            },
            DiscoveredMysqlColumn {
                name: "st".into(), data_type: "enum".into(), column_type: "enum('draft','paid')".into(),
                nullable: false, char_max_len: Some(5), num_precision: None, num_scale: None, charset_name: Some("latin1".into()),
            },
            DiscoveredMysqlColumn {
                name: "jdoc".into(), data_type: "json".into(), column_type: "json".into(),
                nullable: false, char_max_len: None, num_precision: None, num_scale: None, charset_name: None,
            },
        ],
        pk_columns: vec!["bkey".into()],
    };
    dec.register_discovered_table(&disc);

    let mut tm = Vec::new();
    tm.extend_from_slice(&7u64.to_le_bytes()[..6]);
    tm.extend_from_slice(&0u16.to_le_bytes());
    tm.push(4); tm.extend_from_slice(b"shop\0");
    tm.push(7); tm.extend_from_slice(b"rich_my\0");
    tm.push(3); tm.extend_from_slice(&[254, 254, 245]);
    tm.push(5); tm.extend_from_slice(&[0xFE, 4, 0xF7, 1, 4]);
    tm.push(0);
    assert!(dec.decode_event(&make_binlog_pkt(19, 200, &tm)).unwrap().is_none());

    // Build binary JSON `{"p": 12.34}` via `JSONB_TYPE_SMALL_OBJECT (0x00)` + `JSONB_TYPE_OPAQUE (0x0F)` `NEWDECIMAL (246)`:
    // inside `obj_data` (after type byte 0x00): count=1 (0..2), byte_size=19 (2..4), key_entry=(off=11 u16, len=1 u16) (4..8),
    // val_entry=(type=0x0F, off=12 u16) (8..11), key="p" (@11), opaque=[col_type=246, lenenc=5, p=6, s=2, 0x80, 12, 34] (@12..19)
    let mut jbin = vec![0x00];
    jbin.extend_from_slice(&1u16.to_le_bytes());
    jbin.extend_from_slice(&19u16.to_le_bytes());
    jbin.extend_from_slice(&11u16.to_le_bytes());
    jbin.extend_from_slice(&1u16.to_le_bytes());
    jbin.push(0x0F);
    jbin.extend_from_slice(&12u16.to_le_bytes());
    jbin.push(b'p');
    jbin.extend_from_slice(&[246, 5, 6, 2, 0x80, 12, 34]);

    let mut write_row = Vec::new();
    write_row.extend_from_slice(&7u64.to_le_bytes()[..6]);
    write_row.extend_from_slice(&0u16.to_le_bytes());
    write_row.extend_from_slice(&2u16.to_le_bytes());
    write_row.push(3);
    write_row.push(0b111);
    write_row.push(0);
    write_row.extend_from_slice(&[2, 0xDE, 0xAD]);
    write_row.push(2);
    write_row.extend_from_slice(&(jbin.len() as u32).to_le_bytes());
    write_row.extend_from_slice(&jbin);

    // Rolled-back XA branch `'xa_roll'` emits native `Begin -> Data -> Abort` (0 rows committed in VoqCoordinator)!
    let mut xa_voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    let rich_tid = TableId::new("shop", "rich_my");
    xa_voq.register_table(rich_tid.clone(), None);
    let b_roll = dec.decode_event(&make_binlog_pkt(2, 210, &make_query_body("shop", "XA START 'xa_roll'"))).unwrap().expect("XA Begin");
    let CdcEvent::Begin { xid: roll_xid, .. } = b_roll else { panic!("expected XA Begin, got {b_roll:?}") };
    xa_voq.ingest_event(b_roll).unwrap();
    let d_roll = dec.decode_event(&make_binlog_pkt(30, 250, &write_row)).unwrap().expect("XA Data");
    assert!(matches!(d_roll, CdcEvent::Data { xid: Some(x), .. } if x == roll_xid));
    xa_voq.ingest_event(d_roll).unwrap();
    assert_eq!(dec.cursor.pos, 150, "B-03: committed cursor must NOT advance mid-XA transaction");
    assert!(dec.decode_event(&make_binlog_pkt(2, 260, &make_query_body("shop", "XA END 'xa_roll'"))).unwrap().is_none());
    assert!(dec.decode_event(&make_binlog_pkt(38, 270, &[0u8; 8])).unwrap().is_none());
    let ab_roll = dec.decode_event(&make_binlog_pkt(2, 280, &make_query_body("shop", "XA ROLLBACK 'xa_roll'"))).unwrap().expect("XA Abort");
    assert!(matches!(ab_roll, CdcEvent::Abort { xid } if xid == roll_xid));
    xa_voq.ingest_event(ab_roll).unwrap();
    assert!(xa_voq.drain_ready_batches(&rich_tid).is_empty(), "B-03: XA ROLLBACK must discard staged XA rows");

    // Committed XA branch `'xa_commit'` emits native `Begin -> Data -> Commit`!
    let b_com = dec.decode_event(&make_binlog_pkt(2, 290, &make_query_body("shop", "XA START 'xa_commit'"))).unwrap().expect("XA Begin");
    let CdcEvent::Begin { xid: com_xid, .. } = b_com else { panic!("expected XA Begin, got {b_com:?}") };
    xa_voq.ingest_event(b_com).unwrap();
    let d_com = dec.decode_event(&make_binlog_pkt(30, 320, &write_row)).unwrap().expect("XA Data");
    assert!(matches!(d_com, CdcEvent::Data { xid: Some(x), .. } if x == com_xid));
    xa_voq.ingest_event(d_com).unwrap();
    assert!(dec.decode_event(&make_binlog_pkt(2, 330, &make_query_body("shop", "XA END 'xa_commit'"))).unwrap().is_none());
    assert!(dec.decode_event(&make_binlog_pkt(2, 340, &make_query_body("shop", "XA PREPARE 'xa_commit'"))).unwrap().is_none());
    assert!(xa_voq.drain_ready_batches(&rich_tid).is_empty(), "prepared XA must not drain before XA COMMIT");
    let c_com = dec.decode_event(&make_binlog_pkt(2, 350, &make_query_body("shop", "XA COMMIT 'xa_commit'"))).unwrap().expect("XA Commit");
    assert!(matches!(c_com, CdcEvent::Commit { xid, .. } if xid == com_xid));
    xa_voq.ingest_event(c_com).unwrap();
    let drained = xa_voq.drain_ready_batches(&rich_tid);
    assert_eq!(drained.len(), 1);
    let xa_cb = &drained[0].1;
    let bkey_col = xa_cb.batch.payload.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap();
    let st_col = xa_cb.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    let j_col = xa_cb.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(bkey_col.value(0), &[0xDE, 0xAD, 0x00, 0x00], "B-02: BINARY(4) must right-pad trailing 0x00");
    assert_eq!(st_col.value(0), "paid", "B-02: ENUM index 2 must decode to variant label 'paid'");
    assert_eq!(j_col.value(0), "{\"p\":12.34}", "B-01: JSONB_TYPE_OPAQUE NEWDECIMAL must decode to exact JSON number");

    // B-04: `MINIMAL` `UPDATE_ROWS_V2` (31) where `bm1 = 0b001` (only PK) and `bm2 = 0b010` (only `st` = 'draft', PK omitted!):
    let mut min_upd = Vec::new();
    min_upd.extend_from_slice(&7u64.to_le_bytes()[..6]);
    min_upd.extend_from_slice(&0u16.to_le_bytes());
    min_upd.extend_from_slice(&2u16.to_le_bytes());
    min_upd.push(3);
    min_upd.push(0b001);
    min_upd.push(0b010);
    min_upd.push(0);
    min_upd.extend_from_slice(&[2, 0xDE, 0xAD]);
    min_upd.push(0);
    min_upd.push(1);
    let Some(CdcEvent::Data { batch: min_cb, .. }) = dec.decode_event(&make_binlog_pkt(31, 400, &min_upd)).unwrap() else {
        panic!("expected MINIMAL UPDATE_ROWS_V2 Data");
    };
    assert_eq!(min_cb.batch.dlq_count(), 0, "B-04: MINIMAL partial image with NOT NULL omitted cols must have 0 DLQ");
    let min_pks = min_cb.batch.payload.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!(min_pks.value(1), &[0xDE, 0xAD, 0x00, 0x00], "B-04: after_image PK must be backfilled from before_image");
    assert_eq!(min_cb.changed_cols_mask.as_deref(), Some(&[true, true, false][..]));

    // B-06: `"hex:4142"` string PK must use `'hex:4142'` (never `X'4142'`) and terminate in 1 split!
    let mut hex_mock = HexPkMysqlMock::default();
    let hex_tbl = TableId::new("shop", "hex_keys");
    let mut adapter = MysqlCatalogSplitAdapter::new(&mut hex_mock, 1, 1);
    let hex_spec = adapter.table_spec(&hex_tbl).unwrap();
    let (sp, c1) = adapter.next_split(&hex_spec, None, 1).unwrap().unwrap();
    let bound: MysqlSplitBound = serde_json::from_slice(&sp.payload).unwrap();
    assert_eq!(bound.lower_excl, None);
    let _ = adapter.read_split(&hex_spec, &sp).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert!(adapter.next_split(&hex_spec, Some(&c1), 1).unwrap().is_none());
    let _ = MysqlPkToken::Text("hex:4142".into());

    // B-08, B-11, B-13: Pure-PK join table DDL/Upsert, BinaryView PK + DecimalVar DDL, and NOT NULL dirty row 1-bit DLQ!
    let join_schema = Arc::new(Schema::new(vec![
        Field::new("uid", DataType::BinaryView, false),
        with_logical_type(Field::new("big_dec", DataType::Utf8View, false), LogicalType::DecimalVar),
    ]));
    let ddl = render_mysql_create_table_sql("shop", "join_t", &join_schema, &["uid".into(), "big_dec".into()]).unwrap();
    assert!(ddl.contains("VARBINARY(") && ddl.contains("DECIMAL(65, 18)"), "B-13 DDL: {ddl}");
    let dirty_nn_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tm", DataType::Time64(TimeUnit::Microsecond), false),
    ]));
    let rows = vec![
        vec![Some(b"1".to_vec()), Some(b"-120:30:00.250000".to_vec())],
        vec![Some(b"not_an_int".to_vec()), Some(b"10:00:00".to_vec())],
    ];
    let qb_nn = decode_mysql_text_rows(&dirty_nn_schema, &rows, 1, 1, 1).unwrap();
    assert_eq!(qb_nn.dlq_count(), 1, "B-11: dirty row in NOT NULL column must isolate to 1-bit dlq_mask without failing batch");
}

#[test]
fn review_group_c_mongo_bijective_id_overflow_sql_to_mongo_sidecar_abort_and_adbc_dialects() {
    // C-01 & C-09: Bijective `_id` canonicalization (no collision between `123` and `"123"`, `$oid` and hex string, `""`, composite)!
    let id_int = extract_canonical_id(&serde_json::json!(123)).unwrap();
    let id_str = extract_canonical_id(&serde_json::json!("123")).unwrap();
    let id_empty = extract_canonical_id(&serde_json::json!("")).unwrap();
    let id_lit_ext = extract_canonical_id(&serde_json::json!("$ext:123")).unwrap();
    let id_oid = extract_canonical_id(&serde_json::json!({"$oid": "65a000000000000000000001"})).unwrap();
    let id_oid_str = extract_canonical_id(&serde_json::json!("65a000000000000000000001")).unwrap();
    let id_comp1 = extract_canonical_id(&serde_json::json!({"b": 2, "a": 1})).unwrap();
    let id_comp2 = extract_canonical_id(&serde_json::json!({"a": 1, "b": 2})).unwrap();
    assert_ne!(id_int, id_str);
    assert_ne!(id_int, id_lit_ext);
    assert_ne!(id_oid, id_oid_str);
    assert_eq!(id_empty, "");
    assert_eq!(id_comp1, id_comp2);
    assert_eq!(canonical_id_to_json_value(&id_int).unwrap(), serde_json::json!(123));
    assert_eq!(canonical_id_to_json_value(&id_str).unwrap(), serde_json::json!("123"));
    assert_eq!(canonical_id_to_json_value(&id_lit_ext).unwrap(), serde_json::json!("$ext:123"));
    assert_eq!(canonical_id_to_json_value(&id_oid).unwrap(), serde_json::json!({"$oid": "65a000000000000000000001"}));

    // C-02 & C-09: Empty-collection `ControlledFlatten` ALWAYS has `_overflow_json`, `u64 > i64::MAX` stays exact `UInt64`,
    // `$numberLong` widens to `Float64`, and nested JSON objects retain `LogicalType::Json` across `cap_dynamic_document_columns`!
    let empty_s = infer_mongo_arrow_schema(&[], MongoSchemaMode::ControlledFlatten { max_expanded_columns: 8 });
    assert!(empty_s.column_with_name(OVERFLOW_JSON_COLUMN).is_some(), "C-02: empty collection must still include _overflow_json");
    let qb_dyn = decode_mongo_docs_to_batch(&empty_s, &[String::from("{\"_id\":123,\"late_field\":\"ok\"}")], None, 1).unwrap();
    assert_eq!(qb_dyn.dlq_count(), 0, "C-02: dynamic fields on initially-empty collection must route to _overflow_json, never DLQ");

    let big_u64 = 18_446_744_073_709_551_610u64;
    let d1 = format!("{{\"_id\":1,\"big\":{big_u64},\"w\":{{\"$numberLong\":\"42\"}},\"nested\":{{\"k\":1}}}}");
    let d2 = String::from("{\"_id\":2,\"big\":7,\"w\":1.5,\"nested\":{\"k\":2}}");
    let s_num = infer_mongo_arrow_schema(&[d1.clone(), d2.clone()], MongoSchemaMode::ControlledFlatten { max_expanded_columns: 8 });
    assert_eq!(s_num.field_with_name("big").unwrap().data_type(), &DataType::UInt64);
    assert_eq!(s_num.field_with_name("w").unwrap().data_type(), &DataType::Float64);
    let qb_num = decode_mongo_docs_to_batch(&s_num, &[d1, d2], None, 1).unwrap();
    assert_eq!(qb_num.payload.column_by_name("big").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap().value(0), big_u64);
    assert_eq!(qb_num.payload.column_by_name("w").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 42.0);
    let bulk = batch_to_mongo_bulk_ops_multi(&qb_num.payload, &["_id".into()], false, None).unwrap();
    match &bulk[0] {
        deltaring_connectors::MongoBulkOp::ReplaceOne { doc, .. } => {
            assert_eq!(doc.get("_id"), Some(&serde_json::json!(1)));
            assert_eq!(doc.get("nested"), Some(&serde_json::json!({"k": 1})), "C-02: nested JSON must stay object, not escaped string");
        }
        other => panic!("expected ReplaceOne, got {other:?}"),
    }

    // C-02 & R-P0-5 preflight guard: blocks `updateLookup = false` on non-MongoDB sinks (both modes),
    // while allowing Mongo->Mongo field-merge updates (`$deltaring_partial` / `ControlledFlatten`)!
    let pg_like = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
        supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
        supports_partial_column_update: true, supports_partition_overwrite: false,
        supports_online_ddl: true, case_sensitive_identifiers: true,
    };
    assert!(validate_mongo_cdc_preflight(false, ReadMode::SnapshotThenCdc, &WriteMode::Upsert, pg_like).is_err());
    assert!(validate_mongo_cdc_preflight_for_target(false, MongoSchemaMode::RawDocument, ReadMode::CdcOnly, &WriteMode::Upsert, pg_like, false).is_err());
    assert!(validate_mongo_cdc_preflight_for_target(false, MongoSchemaMode::RawDocument, ReadMode::CdcOnly, &WriteMode::Upsert, mongo_sink_capabilities(), true).is_ok());
    assert!(validate_mongo_cdc_preflight_for_target(false, MongoSchemaMode::default(), ReadMode::CdcOnly, &WriteMode::Upsert, mongo_sink_capabilities(), true).is_ok());

    // C-03: Heterogeneous SQL table (`pk = ["order_id"]`) -> `MongoSidecarConnector` + poisoned failed `WriteOp` + tiny `PreparedToken`!
    let mongo_store = Arc::new(Mutex::new(InMemoryMongoBackend::new(MongoSchemaMode::default(), true)));
    let dst_coll = TableId::new("shop", "sql_orders_mongo");
    let store_bg = Arc::clone(&mongo_store);
    let spawner: SidecarSpawner = Box::new(move || {
        let l = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = l.local_addr()?;
        let s_ref = Arc::clone(&store_bg);
        std::thread::spawn(move || {
            if let Ok((sock, _)) = l.accept() {
                let r = sock.try_clone().unwrap();
                let mut g = s_ref.lock().unwrap();
                let _ = serve_mongo_sidecar_loop(&mut *g, r, sock);
            }
        });
        let c = std::net::TcpStream::connect(addr)?;
        Ok(Box::new(StreamSidecarTransport::new(c.try_clone()?, c)))
    });
    let mut m_conn = MongoSidecarConnector::new(spawner, dst_coll.clone(), true);
    let sql_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    m_conn.apply_plan(&dst_coll, &TableSchemaPlan::CreateTable { schema: Arc::clone(&sql_schema), pk_columns: vec!["order_id".into()] }).unwrap();
    let sql_rb = RecordBatch::try_new(
        Arc::clone(&sql_schema),
        vec![Arc::new(Int64Array::from(vec![101, 102])), Arc::new(Float64Array::from(vec![9.5, 20.0]))],
    ).unwrap();
    m_conn.begin_epoch("deltaring_sql_mongo_e1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(m_conn.write_op(SinkWriteOp::Upsert { batch: &sql_rb, changed_cols_mask: None }).unwrap(), 2);
    assert!(m_conn.write_op(SinkWriteOp::DeleteExactRows(&sql_rb)).is_err());
    assert!(m_conn.prepare_epoch("deltaring_sql_mongo_e1", 1).is_err(), "C-03: failed WriteOp must poison active_epoch so partial epoch cannot prepare");

    m_conn.begin_epoch("deltaring_sql_mongo_e2", 2, WriteMode::Upsert).unwrap();
    m_conn.write_op(SinkWriteOp::Upsert { batch: &sql_rb, changed_cols_mask: None }).unwrap();
    let tok = m_conn.prepare_epoch("deltaring_sql_mongo_e2", 2).unwrap();
    assert!(tok.0.len() < 256, "C-03: Mongo PreparedToken must be a lightweight handle (<256B), got {}B", tok.0.len());
    m_conn.commit_epoch(&tok).unwrap();
    drop(m_conn);
    assert_eq!(mongo_store.lock().unwrap().collection_docs(&dst_coll).unwrap().len(), 2);

    // C-04: `IpcSidecarBridge` `Abort` non-loop + mid-txn worker crash emits synthetic `CdcEvent::Abort { xid }`!
    let attempt = Arc::new(Mutex::new(0u32));
    let att_bg = Arc::clone(&attempt);
    let crash_spawner: SidecarSpawner = Box::new(move || {
        let l = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = l.local_addr()?;
        let att_ref = Arc::clone(&att_bg);
        std::thread::spawn(move || {
            let Ok((sock, _)) = l.accept() else { return };
            let mut r = SidecarFrameReader::new(sock.try_clone().unwrap());
            let mut w = SidecarFrameWriter::new(sock);
            let run_no = { let mut g = att_ref.lock().unwrap(); *g += 1; *g };
            let mut step = 0usize;
            while let Ok(Some(SidecarFrame::Control(req_b))) = r.read_frame() {
                let req: SidecarControlReq = serde_json::from_slice(&req_b).unwrap();
                if matches!(req, SidecarControlReq::NextCdcEvent { .. }) {
                    step += 1;
                    let resp = match (run_no, step) {
                        (1, 1) => SidecarControlResp::Cdc(SidecarCdcWire::Begin { xid: 77, cursor: OpaqueCursor::from_u64(10), ts_ms: 0 }),
                        (1, 2) => return,
                        (2, 1) => SidecarControlResp::Cdc(SidecarCdcWire::Abort { xid: 88, cursor: Some(OpaqueCursor::from_u64(12)) }),
                        _ => SidecarControlResp::Cdc(SidecarCdcWire::None),
                    };
                    w.write_control(&serde_json::to_vec(&resp).unwrap()).unwrap();
                    w.flush().unwrap();
                }
            }
        });
        let c = std::net::TcpStream::connect(addr)?;
        Ok(Box::new(StreamSidecarTransport::new(c.try_clone()?, c)))
    });
    let mut bridge = IpcSidecarBridge::new(
        crash_spawner,
        "mock_sidecar",
        TableId::new("db", "t"),
        SourceCapabilities { supports_cdc: true, ..Default::default() },
        mongo_sink_capabilities(),
    );
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 77, .. })));
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 77 })), "C-04: mid-txn sidecar crash must emit synthetic Abort(77)");
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 88 })));
    assert!(bridge.next_event().unwrap().is_none(), "C-04: Abort event must not infinite-loop");

    // C-05..C-08 & P2-3..P2-4: Oracle/MSSQL type symmetry, bounded PKs, ORA-22858 guard, 8-column positional bind!
    let (ora, mssql) = (OracleDialect::default(), SqlServerDialect::default());
    assert_eq!(ora.to_logical_field("ts", "TIMESTAMP(6)", None, None).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, None));
    assert_eq!(mssql.to_logical_field("tm", "time", None, None).data_type(), &DataType::Time64(TimeUnit::Microsecond));
    assert_eq!(mssql.render_sql_type(&Field::new("d64", DataType::Date64, true)).unwrap(), "DATETIME2(3)");
    assert!(!EnterpriseRdbmsDialect::case_sensitive_identifiers(&mssql));
    assert!(EnterpriseRdbmsDialect::case_sensitive_identifiers(&ora));
    assert!(ora.quote_ident("ORD$COL#1").is_ok());
    let pk_lob_spec = TableSpec::new(
        TableId::new("FIN", "T"),
        Arc::new(Schema::new(vec![Field::new("K_STR", DataType::Utf8View, false), Field::new("K_BIN", DataType::BinaryView, false)])),
        vec!["K_STR".into(), "K_BIN".into()],
    );
    let ora_ddl = ora.render_create_table_sql(&pk_lob_spec).unwrap();
    let ms_ddl = mssql.render_create_table_sql(&pk_lob_spec).unwrap();
    assert!(ora_ddl.contains("VARCHAR2(1000 CHAR)") && ora_ddl.contains("RAW(2000)"), "C-06 Oracle PK DDL: {ora_ddl}");
    assert!(ms_ddl.contains("NVARCHAR(450)") && ms_ddl.contains("VARBINARY(900)"), "C-06 MSSQL PK DDL: {ms_ddl}");
    assert!(ora.render_alter_table_sql(&TableId::new("FIN", "T"), None, &[ColumnEvolution::WidenLength { name: "C".into(), from: 100, to: 5000 }]).is_err());

    let comp_spec = TableSpec::new(
        TableId::new("dbo", "comp"),
        Arc::new(Schema::new(vec![Field::new("k0", DataType::Int64, false), Field::new("k1", DataType::Utf8View, false)])),
        vec!["k0".into(), "k1".into()],
    );
    let mid_split = SplitDesc {
        split_id: 1,
        payload: serde_json::to_vec(&deltaring_connectors::DialectSplitBounds::pk_bounds(true, true)).unwrap(),
    };
    let mid_sql = mssql.build_read_split_query(&comp_spec, &mid_split).unwrap();
    let raw_params = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("low0", DataType::Int64, false),
            Field::new("low1", DataType::Utf8View, false),
            Field::new("high0", DataType::Int64, false),
            Field::new("high1", DataType::Utf8View, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec!["a"])),
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringViewArray::from(vec!["z"])),
        ],
    ).unwrap();
    let expanded_params = align_params_to_sql_placeholders(&mid_sql, &raw_params).unwrap();
    assert_eq!(expanded_params.num_columns(), 8, "C-07: 2-PK (low, high) SQL has 8 placeholders and must bind 8 columns");
}

#[derive(Default)]
struct NonViewMockSource {
    spec: Option<TableSpec>,
    batch: Option<DeltaBatch>,
}
impl SourceMetadata for NonViewMockSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.spec.as_ref().unwrap().id.clone()]) }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone().unwrap()) }
}
impl SplitEnumerator for NonViewMockSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}
impl SplitReader for NonViewMockSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        Ok(Box::new(std::iter::once(Ok(self.batch.clone().unwrap()))))
    }
}

#[derive(Default)]
struct PartialCaptureSink {
    id: Option<TableId>,
    spec: Option<TableSpec>,
    rows: BTreeMap<i64, (String, String)>,
}
impl SinkSchemaAdmin for PartialCaptureSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
            supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
            supports_partial_column_update: true, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: false,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.spec.clone()) }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if matches!(plan, TableSchemaPlan::Evolve(acts) if !acts.is_empty()) {
            return Err(ConnectorError::Protocol(format!("unexpected schema evolution: {plan:?}")));
        }
        Ok(())
    }
}
impl TransactionalTableSink for PartialCaptureSink {
    fn table_id(&self) -> &TableId { self.id.as_ref().unwrap() }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let a = batch.column(1).as_any().downcast_ref::<StringViewArray>();
                let b = batch.column(2).as_any().downcast_ref::<StringViewArray>();
                let sa: Option<&StringArray> = batch.column(1).as_any().downcast_ref::<StringArray>();
                let sb: Option<&StringArray> = batch.column(2).as_any().downcast_ref::<StringArray>();
                for r in 0..batch.num_rows() {
                    let e = self.rows.entry(ids.value(r)).or_insert_with(|| ("init_a".into(), "init_b".into()));
                    if changed_cols_mask.is_none_or(|m| m[1]) {
                        e.0 = a.map(|x| x.value(r).to_string()).or_else(|| sa.map(|x| x.value(r).to_string())).unwrap();
                    }
                    if changed_cols_mask.is_none_or(|m| m[2]) {
                        e.1 = b.map(|x| x.value(r).to_string()).or_else(|| sb.map(|x| x.value(r).to_string())).unwrap();
                    }
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(k) => {
                let ids = k.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..k.num_rows() { self.rows.remove(&ids.value(r)); }
                Ok(k.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, l: &str, _: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(l.as_bytes().to_vec())) }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Ok(SinkReceipt { sink_kind: "cap", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn review_group_d_key_only_tombstone_not_null_olap_non_view_sink_decimal_dlq_partial_zset_and_vnode_fp() {
    let s_kv = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));

    // D-01 (E-P0-1): Untagged `[+1 (2, "a"), -1 (2, NULL)]` MUST preserve `(2, "a")` (never
    // guess key-only delete from NULLs!), while explicit `frame_flags::KEY_ONLY_DELETES` /
    // `RowKind::Delete` MUST lower to `DeleteByKey(2)`, and unordered `[+1 (3, "new"), -1 (3, "old")]`
    // MUST still lower commutatively to `Upsert(3, "new")`!
    let qb_untagged = mk_qb(
        RecordBatch::try_new(
            Arc::clone(&s_kv),
            vec![
                Arc::new(Int64Array::from(vec![2, 2, 3, 3])),
                Arc::new(StringViewArray::from(vec![Some("a"), None, Some("new"), Some("old")])),
            ],
        ).unwrap(),
        Some(vec![1, -1, 1, -1]),
        1,
    );
    let caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
        supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
        supports_partial_column_update: false, supports_partition_overwrite: false,
        supports_online_ddl: true, case_sensitive_identifiers: true,
    };
    let untagged_low = lower_epoch_batches(std::slice::from_ref(&qb_untagged), &[String::from("id")], &WriteMode::Upsert, caps).unwrap();
    let untagged_ups = untagged_low.upsert_batch.unwrap();
    assert_eq!(untagged_ups.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[2, 3]);
    assert!(untagged_low.delete_key_batch.is_none(), "E-P0-1: untagged -1 (2, NULL) must NOT delete live (2, 'a')");

    let mut qb_key_only = mk_qb(
        RecordBatch::try_new(
            Arc::clone(&s_kv),
            vec![
                Arc::new(Int64Array::from(vec![2, 2])),
                Arc::new(StringViewArray::from(vec![Some("a"), None])),
            ],
        ).unwrap(),
        Some(vec![1, -1]),
        1,
    );
    qb_key_only.envelope.flags |= frame_flags::KEY_ONLY_DELETES;
    let qb_ooo = mk_qb(
        RecordBatch::try_new(
            Arc::clone(&s_kv),
            vec![
                Arc::new(Int64Array::from(vec![3, 3])),
                Arc::new(StringViewArray::from(vec![Some("new"), Some("old")])),
            ],
        ).unwrap(),
        Some(vec![1, -1]),
        1,
    );
    let lowered = lower_epoch_batches(&[qb_key_only, qb_ooo.clone()], &[String::from("id")], &WriteMode::Upsert, caps).unwrap();
    let ups = lowered.upsert_batch.unwrap();
    let dels = lowered.delete_key_batch.unwrap();
    assert_eq!(ups.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[3]);
    assert_eq!(ups.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "new");
    assert_eq!(dels.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[2], "D-01: explicit KEY_ONLY_DELETES tombstone must emit DeleteByKey(2)");

    let qb_del_rk = mk_qb(
        RecordBatch::try_new(
            Arc::clone(&s_kv),
            vec![
                Arc::new(Int64Array::from(vec![2, 2])),
                Arc::new(StringViewArray::from(vec![Some("a"), None])),
            ],
        ).unwrap(),
        Some(vec![1, -1]),
        1,
    );
    let rk_del = [RowKind::Insert as u8, RowKind::Delete as u8];
    let lowered_rk = lower_epoch_batches_with_kinds(&[(&qb_del_rk, Some(&rk_del)), (&qb_ooo, None)], &[String::from("id")], &WriteMode::Upsert, caps).unwrap();
    assert_eq!(lowered_rk.delete_key_batch.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[2]);
    assert_eq!(lowered_rk.upsert_batch.unwrap().column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[3]);

    // D-02: Key-only `-1` delete row on StarRocks `OlapTableSink` with `NOT NULL` non-PK columns (`DECIMAL`, `VARCHAR`)!
    let sr_state = Arc::new(Mutex::new(SimpleSrState::default()));
    let mut sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "nn_tbl",
        StarRocks2PcCommitter::new(1, SimpleSrMock(Arc::clone(&sr_state))),
        SimpleSrMock(Arc::clone(&sr_state)),
    );
    let sr_spec = sr_sink.inspect_table(&TableId::new("analytics", "nn_tbl")).unwrap().unwrap();
    let carrier = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("nn_price", DataType::Decimal128(10, 2), true),
        Field::new("nn_name", DataType::Utf8View, true),
    ]));
    let del_cb = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(
            carrier,
            vec![
                Arc::new(Int64Array::from(vec![10, 11])),
                Arc::new(Decimal128Array::from(vec![Some(500), None]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("ok"), None])),
            ],
        ).unwrap(),
        Some(vec![1, -1]),
        1,
    ))
    .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Delete as u8]));
    let mut mem_ckpt = MemorySyncCheckpointStore::default();
    let (mut ck, _, _) = recover_table_crash_window(&mut sr_sink, &mut mem_ckpt, 1, 1).unwrap();
    let prog = TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None };
    commit_changelog_epoch(&[del_cb], &sr_spec, &mut sr_sink, &mut ck, &mut mem_ckpt, WriteMode::Upsert, prog.clone(), &SyncRunnerConfig::default()).unwrap();
    assert_eq!(sr_state.lock().unwrap().batches[0].num_rows(), 2, "D-02: key-only -1 delete on StarRocks NOT NULL schema must succeed");

    // D-03 & D-07: Non-View `Utf8`/`Binary` target `TableSpec` + case-insensitive mixed-case pre-existing table alignment!
    let non_view_id = TableId::new("shop", "mixed_nv");
    let live_mixed = TableSpec::new(
        non_view_id.clone(),
        Arc::new(Schema::new(vec![
            Field::new("Id", DataType::Int64, false),
            Field::new("ColA", DataType::Utf8, false),
            Field::new("ColB", DataType::Utf8, false),
        ])),
        vec!["Id".into()],
    );
    let mut cap_sink = PartialCaptureSink { id: Some(non_view_id.clone()), spec: Some(live_mixed.clone()), rows: BTreeMap::new() };
    let desired_src = TableSpec::new(
        non_view_id.clone(),
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("cola", DataType::Utf8View, false),
            Field::new("colb", DataType::Utf8View, false),
        ])),
        vec!["id".into()],
    );
    let (aligned_sink_spec, evolved) = align_sink_table_schema(SourceCapabilities::default(), &desired_src, &mut cap_sink, &SyncRunnerConfig::default()).unwrap();
    assert!(!evolved, "D-07: case-insensitive mixed-case live table must NOT emit duplicate ADD COLUMN");

    // D-06: Partial-mask Z-set folding (`[+2, -1]` net `+1` -> Upsert, `[+1, -1]` net `0` -> dropped, multi-batch masks merged)!
    let p_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("cola", DataType::Utf8View, true),
        Field::new("colb", DataType::Utf8View, true),
    ]));
    let pb1 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(
            Arc::clone(&p_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 2, 2])),
                Arc::new(StringViewArray::from(vec![Some("A_WIN"), Some("A_WIN"), Some("GONE"), Some("GONE")])),
                Arc::new(StringViewArray::from(vec![None::<&str>; 4])),
            ],
        ).unwrap(),
        Some(vec![2, -1, 1, -1]),
        1,
    )).with_changed_cols(vec![true, true, false]);
    let pb2 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(
            Arc::clone(&p_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
                Arc::new(StringViewArray::from(vec![Some("B_PATCH")])),
            ],
        ).unwrap(),
        Some(vec![1]),
        1,
    )).with_changed_cols(vec![true, false, true]);
    cap_sink.rows.insert(1, ("OLD_A".into(), "OLD_B".into()));
    commit_changelog_epoch(&[pb1, pb2], &aligned_sink_spec, &mut cap_sink, &mut ck, &mut mem_ckpt, WriteMode::Upsert, prog, &SyncRunnerConfig::default()).unwrap();
    assert_eq!(cap_sink.rows.get(&1), Some(&("A_WIN".into(), "B_PATCH".into())), "D-06: [+2, -1] + second partial patch must merge into Upsert");
    assert!(!cap_sink.rows.contains_key(&2), "D-06: [+1, -1] net-zero must cancel without inserting or deleting");

    // D-05 & D-08: Exact lossless `Decimal128 <-> UInt32/Int64/Decimal128/Boolean` coercion & DLQ isolation!
    let src_dec_s = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("u32_col", DataType::Decimal128(10, 2), false),
        Field::new("i64_col", DataType::Decimal128(10, 2), false),
        Field::new("d_narrow", DataType::Decimal128(10, 3), false),
        Field::new("b_col", DataType::Decimal128(3, 0), false),
    ]));
    let dst_strict = TableSpec::new(
        TableId::new("s", "num"),
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("u32_col", DataType::UInt32, false),
            Field::new("i64_col", DataType::Int64, false),
            Field::new("d_narrow", DataType::Decimal128(10, 2), false),
            Field::new("b_col", DataType::Boolean, false),
        ])),
        vec!["id".into()],
    );
    let qb_nums = mk_qb(
        RecordBatch::try_new(
            src_dec_s,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(Decimal128Array::from(vec![1200, -50, 100, 100, 100]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(Decimal128Array::from(vec![-500, 100, 1299, 100, 100]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(Decimal128Array::from(vec![1250, 1000, 1000, 1234, 1000]).with_precision_and_scale(10, 3).unwrap()),
                Arc::new(Decimal128Array::from(vec![1, 0, 0, 0, 2]).with_precision_and_scale(3, 0).unwrap()),
            ],
        ).unwrap(),
        Some(vec![1; 5]),
        1,
    );
    let (clean_qb, dlq_opt) = align_batch_to_sink_spec(&qb_nums, &dst_strict, None, true).unwrap();
    assert_eq!(dlq_opt.unwrap().num_rows(), 4, "D-05/D-08: all 4 lossy/negative/out-of-domain rows must isolate to DLQ");
    assert_eq!(clean_qb.dlq_count(), 4);
    assert_eq!(clean_qb.payload.column(1).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 12);
    assert!(clean_qb.payload.column(4).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));

    // D-03 & D-09: Non-View `Utf8`/`Binary` + `-0.0` vs `+0.0` + `DecimalVar` trailing zeros + `UInt64` vs `Decimal128(20,0)` with `canonical_spec: None`!
    let nv_spec_a = TableSpec::new(
        TableId::new("s", "fp_a"),
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("u", DataType::UInt64, false),
            Field::new("f", DataType::Float64, false),
            with_logical_type(Field::new("dv", DataType::Utf8, false), LogicalType::DecimalVar),
            Field::new("b", DataType::Binary, false),
        ])),
        vec!["k".into()],
    );
    let nv_spec_b = TableSpec::new(
        TableId::new("s", "fp_b"),
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("u", DataType::Decimal128(20, 0), false),
            Field::new("f", DataType::Float64, false),
            with_logical_type(Field::new("dv", DataType::Utf8View, false), LogicalType::DecimalVar),
            Field::new("b", DataType::BinaryView, false),
        ])),
        vec!["k".into()],
    );
    let mut src_a = NonViewMockSource {
        spec: Some(nv_spec_a.clone()),
        batch: Some(mk_qb(
            RecordBatch::try_new(
                nv_spec_a.schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["k1"])),
                    Arc::new(UInt64Array::from(vec![u64::MAX])),
                    Arc::new(Float64Array::from(vec![-0.0])),
                    Arc::new(StringArray::from(vec!["12.30000"])),
                    Arc::new(BinaryArray::from(vec![b"xyz".as_slice()])),
                ],
            ).unwrap(),
            None,
            1,
        )),
    };
    let mut src_b = NonViewMockSource {
        spec: Some(nv_spec_b.clone()),
        batch: Some(mk_qb(
            RecordBatch::try_new(
                nv_spec_b.schema.clone(),
                vec![
                    Arc::new(StringViewArray::from(vec!["k1"])),
                    Arc::new(Decimal128Array::from(vec![i128::from(u64::MAX)]).with_precision_and_scale(20, 0).unwrap()),
                    Arc::new(Float64Array::from(vec![0.0])),
                    Arc::new(StringViewArray::from(vec!["12.3"])),
                    Arc::new(BinaryViewArray::from(vec![b"xyz".as_slice()])),
                ],
            ).unwrap(),
            None,
            1,
        )),
    };
    let fp_a = scan_table_vnode_fingerprints(&mut src_a, &TableId::new("s", "fp_a"), None, 10, 16).unwrap();
    let fp_b = scan_table_vnode_fingerprints(&mut src_b, &TableId::new("s", "fp_b"), None, 10, 16).unwrap();
    assert_eq!(fp_a, fp_b, "D-03/D-09: 64-VNode fingerprints must match across non-View, -0.0/+0.0, DecimalVar trailing zeros, and UInt64/Decimal128(20,0)");

    // D-04: `diff_table_schema` emits `RelaxNullable` when source column becomes nullable!
    let nn_s = Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("c", DataType::Int64, false)]);
    let null_s = Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("c", DataType::Int64, true)]);
    let plan = diff_table_schema(Some(&nn_s), &null_s, &["id".into()], DropColumnPolicy::KeepNullable).unwrap();
    assert_eq!(plan, TableSchemaPlan::Evolve(vec![ColumnEvolution::RelaxNullable { name: "c".into() }]));

    let _ = (
        cap_dynamic_document_columns,
        run_table_snapshot_sync::<NonViewMockSource, DeadSink, MemorySyncCheckpointStore>,
        AdbcDialectSource::<SqlServerDialect, &mut dyn AdbcDialectExecutor>::new,
        AdbcDialectSink::<OracleDialect, &mut dyn AdbcDialectExecutor>::new,
        MysqlTransactionalSink::<HexPkMysqlMock>::new,
        MysqlCommitMode::SingleTxnLedger,
        PgTransactionalSink::<&mut dyn PgSqlExecutor>::new,
        PgCommitMode::SingleTxnLedger,
        Int32Array::from(vec![1]),
        TimestampMicrosecondArray::from(vec![1]),
        TimestampSecondArray::from(vec![1]),
    );
}

#[test]
fn review_group_e_reaudit_p0_p1_regressions() {
    use arrow_array::Date64Array;
    use deltaring_connector::{
        lower_epoch_batches_with_kinds, DbLogConfig, DbLogWatermarkMachine, RowKind,
    };
    use deltaring_connectors::field_to_mysql_sql;

    // 1. NEW-P0-01 & NEW-P1-03: `VoqCoordinator` preserves `set_initial_safe_cursor` with idle tables,
    //    waits for `max_cursor` arrival before popping fenced segments, and caps 3-batch non-monotonic opaque cursors!
    let tmp = ScopedTempDir::new("reaudit_e");
    let store = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(VoqConfig::default(), store).unwrap();
    voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(50)));
    let t_idle = TableId::new("s", "idle_tbl");
    let t_act = TableId::new("s", "act_tbl");
    voq.register_table(t_idle, None);
    voq.register_table(t_act.clone(), Some(OpaqueCursor::from_u64(60)));
    assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(50)), "NEW-P1-03: idle table must not wipe initial_safe_cursor");

    let s1 = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let cb_stub = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(Arc::clone(&s1), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap(),
        None,
        1,
    ));
    let tok1 = OpaqueCursor::opaque_token(b"tok_1".to_vec());
    let tok2 = OpaqueCursor::opaque_token(b"tok_2".to_vec());
    let tok3 = OpaqueCursor::opaque_token(b"tok_3".to_vec());
    let tok4 = OpaqueCursor::opaque_token(b"tok_4".to_vec());
    voq.ingest_event(CdcEvent::Data { xid: None, table: t_act.clone(), cursor: tok1.clone(), batch: cb_stub.clone() }).unwrap();
    voq.ingest_event(CdcEvent::Data { xid: None, table: t_act.clone(), cursor: tok2.clone(), batch: cb_stub.clone() }).unwrap();
    assert!(
        matches!(voq.pop_next_segment_capped(&t_act, Some(&tok3)).unwrap(), CappedPopOutcome::Empty),
        "NEW-P0-01: must wait until fenced upper_cursor arrives"
    );
    voq.ingest_event(CdcEvent::Data { xid: None, table: t_act.clone(), cursor: tok3.clone(), batch: cb_stub.clone() }).unwrap();
    voq.ingest_event(CdcEvent::Data { xid: None, table: t_act.clone(), cursor: tok4.clone(), batch: cb_stub }).unwrap();
    let CappedPopOutcome::Segment(TableVoqSegment::Data(popped)) = voq.pop_next_segment_capped(&t_act, Some(&tok3)).unwrap() else {
        panic!("expected 3-batch fenced segment");
    };
    assert_eq!(popped.len(), 3, "NEW-P0-01: non-monotonic 3-batch fenced epoch must pop [tok1, tok2, tok3]");

    // 2. NEW-P0-02: All-NULL payload update followed by key-only delete (`RowKind::Delete` & `DbLogWatermarkMachine::DeleteByKey`)
    //    plus PK-only table delete MUST emit `DeleteByKey` (never cancel into zombie row)!
    let s_kv = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let qb_null_then_del = mk_qb(
        RecordBatch::try_new(
            Arc::clone(&s_kv),
            vec![
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>])),
            ],
        ).unwrap(),
        Some(vec![1, -1]),
        1,
    );
    let kinds = [RowKind::UpdateAfter as u8, RowKind::Delete as u8];
    let caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
        supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
        supports_partial_column_update: true, supports_partition_overwrite: false,
        supports_online_ddl: true, case_sensitive_identifiers: true,
    };
    let low_del = lower_epoch_batches_with_kinds(&[(&qb_null_then_del, Some(&kinds))], &[String::from("id")], &WriteMode::Upsert, caps).unwrap();
    assert!(low_del.upsert_batch.is_none());
    assert_eq!(low_del.delete_key_batch.unwrap().num_rows(), 1, "NEW-P0-02: [+U(1, NULL), -D(1, NULL)] must emit DeleteByKey(1)");

    let mut dblog = DbLogWatermarkMachine::new(
        DbLogConfig {
            pipeline_id: 1, table_id: 1, vnode_id: 0, epoch_id: 1, schema_ver: 1,
            pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 100,
            initial_chunk_rows: 10, target_chunk_bytes: 65536, target_chunk_delta_ts: 1000,
        },
        Arc::clone(&s_kv),
    ).unwrap();
    // Mark backfill complete via empty final chunk `[LW_1, HW_1]`
    dblog.on_wal_mutation(WalMutation::Begin { xid: 1, lsn: 1, ts: 0 }).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: Some(1), lsn: 1, chunk_id: 0, bound: deltaring_connector::WatermarkBound::Low }).unwrap();
    dblog.on_wal_mutation(WalMutation::Commit { xid: 1, lsn: 1, ts: 0 }).unwrap();
    dblog.supply_chunk_snapshot(0, RecordBatch::new_empty(Arc::clone(&s_kv)), None, true).unwrap();
    dblog.on_wal_mutation(WalMutation::Begin { xid: 2, lsn: 2, ts: 0 }).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: Some(2), lsn: 2, chunk_id: 0, bound: deltaring_connector::WatermarkBound::High }).unwrap();
    dblog.on_wal_mutation(WalMutation::Commit { xid: 2, lsn: 2, ts: 0 }).unwrap();

    let r_null = RecordBatch::try_new(Arc::clone(&s_kv), vec![Arc::new(Int64Array::from(vec![9])), Arc::new(StringViewArray::from(vec![None::<&str>]))]).unwrap();
    dblog.on_wal_mutation(WalMutation::Begin { xid: 3, lsn: 3, ts: 0 }).unwrap();
    dblog.on_wal_mutation(WalMutation::Upsert { xid: 3, row: r_null.clone() }).unwrap();
    dblog.on_wal_mutation(WalMutation::DeleteByKey { xid: 3, key_row: r_null }).unwrap();
    let emitted_dblog = dblog.on_wal_mutation(WalMutation::Commit { xid: 3, lsn: 3, ts: 0 }).unwrap();
    let low_dblog = lower_epoch_batches(&emitted_dblog, &[String::from("id")], &WriteMode::Upsert, caps).unwrap();
    assert_eq!(low_dblog.delete_key_batch.unwrap().num_rows(), 1, "NEW-P0-02: DbLogWatermarkMachine Upsert(NULL)+DeleteByKey must emit DeleteByKey");

    // 3. NEW-P0-03: Consecutive MySQL `MINIMAL` updates on different columns AND setting a column to `NULL`!
    let s3 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Utf8View, true),
        Field::new("b", DataType::Utf8View, true),
    ]));
    let spec3 = TableSpec::new(TableId::new("public", "p3"), Arc::clone(&s3), vec!["id".into()]);
    let cb_u1 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(Arc::clone(&s3), vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(StringViewArray::from(vec![None, Some("X")])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>])),
        ]).unwrap(),
        Some(vec![-1, 1]),
        1,
    )).with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8])).with_changed_cols(vec![true, true, false]);
    let cb_u2 = ChangelogBatch::from_deltaring(mk_qb(
        RecordBatch::try_new(Arc::clone(&s3), vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>])),
            Arc::new(StringViewArray::from(vec![None, Some("Y")])),
        ]).unwrap(),
        Some(vec![-1, 1]),
        2,
    )).with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8])).with_changed_cols(vec![true, false, true]);

    type CapturedPartial = (Vec<Option<String>>, Vec<Option<String>>, Option<Vec<bool>>);
    struct CapturePartialSink { id: TableId, seen: Vec<CapturedPartial> }
    impl TransactionalTableSink for CapturePartialSink {
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
                supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
                supports_partial_column_update: true, supports_partition_overwrite: false,
                supports_online_ddl: true, case_sensitive_identifiers: true,
            }
        }
        fn table_id(&self) -> &TableId { &self.id }
        fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
            if let SinkWriteOp::Upsert { batch, changed_cols_mask } = op {
                let ca = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let cb = batch.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                let va = (0..ca.len()).map(|i| (!ca.is_null(i)).then(|| ca.value(i).to_string())).collect();
                let vb = (0..cb.len()).map(|i| (!cb.is_null(i)).then(|| cb.value(i).to_string())).collect();
                self.seen.push((va, vb, changed_cols_mask.map(|m| m.to_vec())));
                return Ok(batch.num_rows() as u64);
            }
            Ok(0)
        }
        fn prepare_epoch(&mut self, l: &str, _: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(l.as_bytes().to_vec())) }
        fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            Ok(SinkReceipt { sink_kind: "mock", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
        }
        fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
    }
    let mut cap_sink = CapturePartialSink { id: TableId::new("public", "p3"), seen: Vec::new() };
    let mut mstore = MemorySyncCheckpointStore::default();
    let mut mckpt = deltaring_connector::PersistedSyncCheckpoint::default();
    let mprog = TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None };
    commit_changelog_epoch(&[cb_u1, cb_u2], &spec3, &mut cap_sink, &mut mckpt, &mut mstore, WriteMode::Upsert, mprog, &SyncRunnerConfig::default()).unwrap();
    assert_eq!(cap_sink.seen.len(), 1);
    assert_eq!(cap_sink.seen[0].0, vec![Some("X".into())], "NEW-P0-03: second MINIMAL update must preserve col a='X'");
    assert_eq!(cap_sink.seen[0].1, vec![Some("Y".into())], "NEW-P0-03: second MINIMAL update must merge col b='Y'");
    assert_eq!(cap_sink.seen[0].2, Some(vec![true, true, true]));

    // 4. NEW-P0-04: MySQL prepared XA holds back `dec.cursor` until `XA COMMIT` and separates `bqual` branches!
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor { file: "mysql-bin.000003".into(), pos: 100, gtid: None });
    let Some(CdcEvent::Begin { xid: b1_xid, .. }) = dec.decode_event(&make_binlog_pkt(2, 200, &make_query_body("shop", "XA START 'gx', 'b1', 1"))).unwrap() else {
        panic!("expected Begin for XA branch 'b1'");
    };
    assert!(dec.decode_event(&make_binlog_pkt(2, 240, &make_query_body("shop", "XA END 'gx', 'b1', 1"))).unwrap().is_none());
    assert!(dec.decode_event(&make_binlog_pkt(2, 280, &make_query_body("shop", "XA PREPARE 'gx', 'b1', 1"))).unwrap().is_none());
    assert_eq!(dec.cursor.pos, 100, "NEW-P0-04: prepared-but-uncommitted XA must hold back reconnect cursor at pos=100");
    assert!(dec.decode_event(&make_binlog_pkt(2, 320, &make_query_body("shop", "XA ROLLBACK 'gx', 'b2', 1"))).unwrap().is_none());
    assert_eq!(dec.cursor.pos, 100, "NEW-P0-04: rolling back branch 'b2' must NOT discard branch 'b1'");
    assert!(matches!(
        dec.decode_event(&make_binlog_pkt(2, 360, &make_query_body("shop", "XA COMMIT 'gx', 'b1', 1"))).unwrap(),
        Some(CdcEvent::Commit { xid, .. }) if xid == b1_xid
    ));
    assert_eq!(dec.cursor.pos, 360, "NEW-P0-04: committing branch 'b1' must release held-back cursor to 360");

    // 5. NEW-P0-05: MongoDB `ControlledFlatten` partial update touching ALL schema columns + `_overflow_json`
    //    must emit `UpdateSet` (preserving unchanged dynamic keys on target!) and `$unset` top-level `removed_fields`!
    let mode_cf = MongoSchemaMode::ControlledFlatten { max_expanded_columns: 16 };
    let src_mongo = Arc::new(Mutex::new(InMemoryMongoBackend::new(mode_cf, false)));
    let dst_mongo = Arc::new(Mutex::new(InMemoryMongoBackend::new(mode_cf, false)));
    let mc_tbl = TableId::new("app", "users");
    {
        src_mongo.lock().unwrap().insert_json_doc(&mc_tbl, r#"{"_id":"u1","email":"a@b.com","keep_dyn":777}"#).unwrap();
        src_mongo.lock().unwrap().seek_resume_token(1);
        src_mongo.lock().unwrap().update_doc(&mc_tbl, "$ext:\"u1\"", r#"{"new_dyn":888}"#, vec!["email".into()]).unwrap();
        dst_mongo.lock().unwrap().insert_json_doc(&mc_tbl, r#"{"_id":"u1","email":"a@b.com","keep_dyn":777}"#).unwrap();
    }
    let mk_mongo_spawner = |store_ref: Arc<Mutex<InMemoryMongoBackend>>| -> SidecarSpawner {
        Box::new(move || {
            let l = std::net::TcpListener::bind("127.0.0.1:0")?;
            let addr = l.local_addr()?;
            let s_ref = Arc::clone(&store_ref);
            std::thread::spawn(move || {
                if let Ok((sock, _)) = l.accept() {
                    let r = sock.try_clone().unwrap();
                    let mut g = s_ref.lock().unwrap();
                    let _ = serve_mongo_sidecar_loop(&mut *g, r, sock);
                }
            });
            let c = std::net::TcpStream::connect(addr)?;
            Ok(Box::new(StreamSidecarTransport::new(c.try_clone()?, c)))
        })
    };
    {
        let mut sconn = MongoSidecarConnector::new(mk_mongo_spawner(Arc::clone(&src_mongo)), mc_tbl.clone(), true);
        let _ = sconn.table_spec(&mc_tbl).unwrap();
        let Some(CdcEvent::Data { batch: mcb, .. }) = sconn.next_event().unwrap() else { panic!("expected Mongo Update") };
        drop(sconn);
        let mut dconn = MongoSidecarConnector::new(mk_mongo_spawner(Arc::clone(&dst_mongo)), mc_tbl.clone(), true);
        dconn.begin_epoch("m_e1", 1, WriteMode::Upsert).unwrap();
        dconn.write_op(SinkWriteOp::Upsert { batch: &mcb.batch.payload, changed_cols_mask: mcb.changed_cols_mask.as_deref() }).unwrap();
        let mtok = dconn.prepare_epoch("m_e1", 1).unwrap();
        dconn.commit_epoch(&mtok).unwrap();
    }
    {
        let g = dst_mongo.lock().unwrap();
        let docs = g.collection_docs(&mc_tbl).unwrap();
        let u1 = docs.values().next().unwrap();
        assert_eq!(u1.get("keep_dyn").and_then(serde_json::Value::as_i64), Some(777), "NEW-P0-05: unchanged dynamic key must survive partial update");
        assert_eq!(u1.get("new_dyn").and_then(serde_json::Value::as_i64), Some(888));
        assert!(u1.get("email").is_none(), "NEW-P0-05: removed top-level column must be $unset, not $set: null");
    }

    // 6. NEW-P1-01, NEW-P1-02, NEW-P1-04: MySQL `Date64 -> DATETIME(3)`, exact `Utf8 -> Decimal128/Int64` DLQ, and cross-type VNode fingerprints!
    let d64_f = Field::new("dt", DataType::Date64, false);
    assert_eq!(field_to_mysql_sql(&d64_f).unwrap(), "DATETIME(3)", "NEW-P1-01: Date64 must map to DATETIME(3)");
    #[derive(Default)]
    struct CaptureMysqlExec { sqls: Vec<String> }
    impl MysqlSqlExecutor for CaptureMysqlExec {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(MysqlQueryResult::default())
        }
        fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(1)
        }
    }
    let mut cap_my = CaptureMysqlExec::default();
    let d64_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![d64_f])),
        vec![Arc::new(Date64Array::from(vec![1_700_000_000_123i64]))],
    ).unwrap();
    {
        let mut msink = MysqlTransactionalSink::new(&mut cap_my, TableId::new("shop", "t_dt"), Vec::new())
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
        msink.begin_epoch("d64_e1", 1, WriteMode::Append).unwrap();
        msink.write_op(SinkWriteOp::Append(&d64_rb)).unwrap();
    }
    let ins_sql = cap_my.sqls.iter().find(|s| s.starts_with("INSERT INTO")).unwrap();
    assert!(!ins_sql.contains("13T22:"), "NEW-P1-01: Date64 SQL literal must strip ISO 'T': {ins_sql}");

    // 6b. R1-P1-14: MysqlTransactionalSink::apply_plan(CreateTable) refreshes live `_ci` collations
    //     so case-colliding string PKs ('A' vs 'a') deduplicate immediately on auto-created tables!
    {
        use deltaring_connectors::mysql::{DiscoveredMysqlColumn, DiscoveredMysqlTable};
        use std::collections::HashMap;
        #[derive(Default)]
        struct CiCollationMockExec {
            created: bool,
            sqls: Vec<String>,
        }
        impl MysqlSqlExecutor for CiCollationMockExec {
            fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
                self.sqls.push(sql.to_string());
                Ok(MysqlQueryResult::default())
            }
            fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
                self.sqls.push(sql.to_string());
                if sql.starts_with("CREATE TABLE") && sql.contains("`ci_auto`") {
                    self.created = true;
                }
                Ok(1)
            }
            fn inspect_mysql_table_with_collations(
                &mut self,
                db: &str,
                table: &str,
            ) -> Result<Option<(DiscoveredMysqlTable, HashMap<String, String>)>, MysqlError> {
                if !self.created {
                    return Ok(None);
                }
                let disc = DiscoveredMysqlTable {
                    database: db.to_string(),
                    name: table.to_string(),
                    columns: vec![
                        DiscoveredMysqlColumn {
                            name: "k".into(), data_type: "varchar".into(), column_type: "varchar(64)".into(),
                            nullable: false, char_max_len: Some(64), num_precision: None, num_scale: None,
                            charset_name: Some("utf8mb4".into()),
                        },
                        DiscoveredMysqlColumn {
                            name: "v".into(), data_type: "bigint".into(), column_type: "bigint".into(),
                            nullable: false, char_max_len: None, num_precision: Some(20), num_scale: Some(0),
                            charset_name: None,
                        },
                        DiscoveredMysqlColumn {
                            name: "extra".into(), data_type: "varchar".into(), column_type: "varchar(64)".into(),
                            nullable: true, char_max_len: Some(64), num_precision: None, num_scale: None,
                            charset_name: Some("utf8mb4".into()),
                        },
                    ],
                    pk_columns: vec!["k".into()],
                };
                let colls = HashMap::from([
                    ("k".into(), "utf8mb4_0900_ai_ci".into()),
                    ("extra".into(), "utf8mb4_0900_ai_ci".into()),
                ]);
                Ok(Some((disc, colls)))
            }
        }
        let mut ci_exec = CiCollationMockExec::default();
        let ci_tid = TableId::new("shop", "ci_auto");
        let src_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("v", DataType::Int64, false),
            Field::new("extra", DataType::Utf8View, true),
        ]));
        let mut ci_sink = MysqlTransactionalSink::new(&mut ci_exec, ci_tid.clone(), vec!["k".into()])
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
        ci_sink.apply_plan(
            &ci_tid,
            &TableSchemaPlan::CreateTable { schema: Arc::clone(&src_schema), pk_columns: vec!["k".into()] },
        ).unwrap();
        let dup_batch = RecordBatch::try_new(
            Arc::clone(&src_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["A", "a"])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("x"), Some("y")])),
            ],
        ).unwrap();
        ci_sink.begin_epoch("ci_e1", 1, WriteMode::Upsert).unwrap();
        let written = ci_sink
            .write_op(SinkWriteOp::Upsert { batch: &dup_batch, changed_cols_mask: Some(&[true, true, false]) })
            .unwrap();
        assert_eq!(written, 1, "R1-P1-14: auto-created utf8mb4_0900_ai_ci table must collapse 'A' & 'a' to 1 row");
        let upd_sql = ci_exec.sqls.iter().find(|s| s.starts_with("UPDATE `shop`.`ci_auto`")).unwrap();
        assert!(upd_sql.contains("'a' AS `k`, 2 AS `v`"), "last row ('a', 2) must win: {upd_sql}");
        assert!(!upd_sql.contains("'A' AS `k`"), "stale case-colliding row 'A' must be deduplicated: {upd_sql}");
    }

    let dec_src = mk_qb(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                with_logical_type(Field::new("d", DataType::Utf8View, true), LogicalType::DecimalVar),
                Field::new("i", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringViewArray::from(vec![Some("123.4500"), Some("123.456"), Some("10.00"), Some("1e-2147483648")])),
                Arc::new(StringViewArray::from(vec![Some("12.00"), Some("12.00"), Some("12.5"), Some("0")])),
            ],
        ).unwrap(),
        None,
        1,
    );
    let dec_dst = TableSpec::new(
        TableId::new("s", "dec_t"),
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("i", DataType::Int64, true),
        ])),
        vec!["id".into()],
    );
    let (al_dec, dlq_dec) = align_batch_to_sink_spec(&dec_src, &dec_dst, None, true).unwrap();
    assert_eq!(al_dec.dlq_count(), 3, "NEW-P1-02: '123.456', '1e-2147483648', and '12.5' must route to DLQ without overflow panic");
    assert_eq!(dlq_dec.unwrap().num_rows(), 3);

    let s_pg = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(10, 2), false),
        Field::new("ts", DataType::Date64, false),
    ]));
    let s_ora = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Decimal128(19, 0), false),
        Field::new("amt", DataType::Decimal128(18, 4), false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    let mut tr_pg = VNodeFingerprintTracker::new(&s_pg, &["id".into()], 16, FingerprintMode::StatelessFullImage).unwrap();
    let mut tr_ora = VNodeFingerprintTracker::new(&s_ora, &["id".into()], 16, FingerprintMode::StatelessFullImage).unwrap();
    tr_pg.observe_zset_batch(&mk_qb(
        RecordBatch::try_new(Arc::clone(&s_pg), vec![
            Arc::new(Int64Array::from(vec![42])),
            Arc::new(Decimal128Array::from(vec![1250i128]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(Date64Array::from(vec![1_700_000_000_123i64])),
        ]).unwrap(),
        None,
        1,
    )).unwrap();
    tr_ora.observe_zset_batch(&mk_qb(
        RecordBatch::try_new(Arc::clone(&s_ora), vec![
            Arc::new(Decimal128Array::from(vec![42i128]).with_precision_and_scale(19, 0).unwrap()),
            Arc::new(Decimal128Array::from(vec![125_000i128]).with_precision_and_scale(18, 4).unwrap()),
            Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_000i64])),
        ]).unwrap(),
        None,
        1,
    )).unwrap();
    assert_eq!(tr_pg.commit_epoch().unwrap(), tr_ora.commit_epoch().unwrap(), "NEW-P1-04: Int64/Decimal(19,0), Decimal(10,2)/Decimal(18,4), and Date64/Timestamp(us) must match across all VNodes");
}

#[test]
fn clickhouse_and_olap_timestamptz_roundtrip_and_utc_naive_superset() {
    // 1. ClickHouse DDL preserves timezone & clickhouse_type_to_arrow reflects it losslessly
    let utc: Arc<str> = Arc::from("UTC");
    let ny: Arc<str> = Arc::from("America/New_York");
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Second, Some(Arc::clone(&utc))), false).unwrap(),
        "DateTime('UTC')"
    );
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::clone(&utc))), false).unwrap(),
        "DateTime64(3, 'UTC')"
    );
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&utc))), true).unwrap(),
        "Nullable(DateTime64(6, 'UTC'))"
    );
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&ny))), false).unwrap(),
        "DateTime64(6, 'America/New_York')"
    );
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+08:00"))), false).unwrap(),
        "DateTime64(6, 'UTC')"
    );
    assert_eq!(
        arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Microsecond, None), false).unwrap(),
        "DateTime64(6)"
    );
    assert!(arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC'); DROP TABLE x;--"))), false).is_err());

    assert_eq!(
        clickhouse_type_to_arrow("DateTime('UTC')").unwrap(),
        (DataType::Timestamp(TimeUnit::Second, Some(Arc::clone(&utc))), false)
    );
    assert_eq!(
        clickhouse_type_to_arrow("DateTime64(3, 'UTC')").unwrap(),
        (DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::clone(&utc))), false)
    );
    assert_eq!(
        clickhouse_type_to_arrow("Nullable(DateTime64(6, 'UTC'))").unwrap(),
        (DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&utc))), true)
    );
    assert_eq!(
        clickhouse_type_to_arrow("DateTime64(6)").unwrap(),
        (DataType::Timestamp(TimeUnit::Microsecond, None), false)
    );
    assert_eq!(
        clickhouse_type_to_arrow("DateTime64(6, 'America/New_York')").unwrap(),
        (DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&ny))), false)
    );

    // 2. PG TIMESTAMPTZ (UTC) against tz-less OLAP/MySQL DATETIME(6) or pre-existing CH DateTime64(6) -> NoOp!
    let existing_naive = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("created_at", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]);
    let desired_utc = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("created_at", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::clone(&utc))), false),
    ]);
    let plan = plan_sink_table_schema(
        Some(&existing_naive), &desired_utc, &["id".into()], DropColumnPolicy::KeepNullable, true,
    ).unwrap();
    assert_eq!(plan, TableSchemaPlan::NoOp);

    // Reverse: MySQL DATETIME(6) -> pre-existing TIMESTAMPTZ / DateTime64(6, 'UTC') -> NoOp!
    let rev = plan_sink_table_schema(
        Some(&desired_utc), &existing_naive, &["id".into()], DropColumnPolicy::KeepNullable, true,
    ).unwrap();
    assert_eq!(rev, TableSchemaPlan::NoOp);

    // Non-UTC timezone against naive sink column MUST still reject to prevent silent wall-clock shift!
    let desired_ny = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("created_at", DataType::Timestamp(TimeUnit::Microsecond, Some(ny)), false),
    ]);
    assert!(plan_sink_table_schema(
        Some(&existing_naive), &desired_ny, &["id".into()], DropColumnPolicy::KeepNullable, true,
    ).is_err());
}
