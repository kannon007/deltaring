//! P2-FIX regression tests for `deltaring-connector` / `deltaring-connectors` / `deltaring-gateway`:
//! 1. `MultiTableWalMultiplexer` pre-Begin safe LSN for open-txn frames (`Commit` Data, mid-txn
//!    `SchemaEvolution`, non-txn backfill Data) & `confirm_epoch_durable` cap while `active_begin.is_some()`.
//! 2. `MultiTableWalMultiplexer` multi-table `Commit` retry retains Table 1's frames when Table 2 fails.
//! 3. `DbLogWatermarkMachine` off-by-one LSN replay guard (`lsn == prev_commit.end_lsn` accepted for
//!    non-transactional watermarks while completed-chunk replays are still skipped).
//! 4. `DbLogWatermarkMachine` atomic `on_commit`, atomic `evolve_schema`, and monotonic `supply_chunk_snapshot`.
//! 5. `PgWalDbLogBridge` bounded `staged_dlq`, 2-op `OldTuple::Key` pre-check, atomic `handle_relation` /
//!    `handle_commit`, and TOAST `type_oid`-checked remap.

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connectors::dblog::{
    ChunkSpec, DbLogConfig, DbLogError, DbLogWatermarkMachine, WalMutation, WatermarkBound,
};
use deltaring_connectors::pg_wal::{
    encode_pgoutput, encode_table_dblog_watermark, encode_xlog_data, IngestOutcome,
    MultiTableWalMultiplexer, OldTuple, PgColumn, PgOutputMessage, PgRelation, PgWalDbLogBridge,
    PgWalError, TableRegistration, TupleField, XLogData, DBLOG_WATERMARK_PREFIX,
};
use deltaring_core::FrameKind;
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, CreditBackpressureController, MemoryQuotaMonitor,
};

fn base_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn base_rel(rel_id: u32, name: &str) -> PgRelation {
    PgRelation {
        rel_id,
        namespace: "public".into(),
        name: name.into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "val".into(), type_oid: 25, atttypmod: -1 },
        ],
    }
}

fn make_row(id: i64, val: &str) -> RecordBatch {
    RecordBatch::try_new(
        base_schema(),
        vec![
            Arc::new(Int64Array::from(vec![Some(id)])),
            Arc::new(StringViewArray::from(vec![Some(val)])),
        ],
    )
    .unwrap()
}

fn make_config(table_id: u32) -> DbLogConfig {
    DbLogConfig {
        pipeline_id: 1,
        table_id,
        vnode_id: 0,
        epoch_id: 1,
        schema_ver: 1,
        pk_columns: vec!["id".into()],
        initial_chunk_rows: 100,
        min_chunk_rows: 10,
        max_chunk_rows: 1000,
        target_chunk_bytes: 1024 * 1024,
        target_chunk_delta_ts: 1_000_000,
    }
}

fn xlog_frame(wal_start: u64, ts: i64, msg: &PgOutputMessage<'_>) -> Vec<u8> {
    let payload = encode_pgoutput(msg);
    encode_xlog_data(&XLogData {
        wal_start,
        wal_end: wal_start,
        server_ts_us: ts,
        payload: &payload,
    })
}

#[test]
fn multiplexer_pins_safe_lsn_to_pre_begin_for_open_txn_ddl_and_commit_frames() {
    let quota = Arc::new(AtomicQuotaTracker::new(10_000));
    let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 4);
    // Tiny ring (capacity 1) so frames spill into EgressQueue!
    let (tx, mut rx) = create_spsc_ring(1);
    let mut mux = MultiTableWalMultiplexer::new(bp, tx, 200);

    let mut dblog = DbLogWatermarkMachine::new(make_config(1), base_schema()).unwrap();
    // Complete backfill so realtime commits emit Data frames immediately.
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    dblog.supply_chunk_snapshot(0, RecordBatch::new_empty(base_schema()), None, true).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    let bridge = PgWalDbLogBridge::new(dblog);
    mux.register_table(
        TableRegistration { table_id: 1, namespace: "public".into(), name: "t1".into(), rel_id: Some(100), bridge },
        0,
    )
    .unwrap();

    // Relation at LSN 50, then committed txn 1 at LSN 60..100:
    mux.on_copy_data(&xlog_frame(50, 10, &PgOutputMessage::Relation(base_rel(100, "t1"))), 10).unwrap();
    mux.on_copy_data(&xlog_frame(60, 10, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 1 }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(70, 10, &PgOutputMessage::Insert { rel_id: 100, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"a")] }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(100, 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: 90, end_lsn: 100, commit_ts_us: 10 }), 10).unwrap();
    assert_eq!(mux.received_lsn(), 100);
    // Drain ring so ring has 0 items, then fill ring with 1 item so next frame spills.
    assert!(rx.try_pop().is_some());
    mux.confirm_epoch_durable(100, 2);
    assert_eq!(mux.durable_flush_lsn(), 100);

    // Txn 2 begins at LSN 150 (pre-Begin safe LSN is 100!), inserts at LSN 160:
    mux.on_copy_data(&xlog_frame(150, 20, &PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 20, xid: 2 }), 20).unwrap();
    mux.on_copy_data(&xlog_frame(160, 20, &PgOutputMessage::Insert { rel_id: 100, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"b")] }), 20).unwrap();

    // Even with empty egress queue, confirm_epoch_durable while active_begin.is_some() MUST NOT advance past 100!
    mux.confirm_epoch_durable(160, 3);
    assert_eq!(mux.durable_flush_lsn(), 100, "must NOT advance durable_flush_lsn into mid-txn LSN 160");

    // Fill the 2-slot ring with 2 control frames so the next SchemaEvolution frame spills into EgressQueue!
    let dummy_env = deltaring_core::FrameEnvelope::new_control(FrameKind::VNodeMigration, 1, 1, 0, 3, 20, 1);
    assert!(mux.push_control_frame(deltaring_core::DeltaBatch::new_control(dummy_env, base_schema())));
    assert!(mux.push_control_frame(deltaring_core::DeltaBatch::new_control(dummy_env, base_schema())));
    assert_eq!(mux.pending_len(), 0);

    // Mid-txn DDL at LSN 170 emits SchemaEvolution which spills into EgressQueue with safe_lsn == 100!
    let mut evolved_rel = base_rel(100, "t1");
    evolved_rel.columns.push(PgColumn { flags: 0, name: "extra".into(), type_oid: 25, atttypmod: -1 });
    let outcome = mux.on_copy_data(&xlog_frame(170, 25, &PgOutputMessage::Relation(evolved_rel)), 25).unwrap();
    assert!(matches!(outcome, IngestOutcome::Ingested { queued_frames: 1, .. }));

    // Even before Commit, spilled SchemaEvolution MUST pin durable_flush_lsn <= 100:
    mux.confirm_epoch_durable(170, 4);
    assert_eq!(mux.durable_flush_lsn(), 100, "spilled SchemaEvolution must pin durable_flush_lsn <= 100");

    // Drain ring + egress, then refill the 2-slot ring and Commit at LSN 200 so Commit Data spills:
    while rx.try_pop().is_some() {}
    assert_eq!(mux.flush_pending(), 1);
    while rx.try_pop().is_some() {}
    assert!(mux.push_control_frame(deltaring_core::DeltaBatch::new_control(dummy_env, base_schema())));
    assert!(mux.push_control_frame(deltaring_core::DeltaBatch::new_control(dummy_env, base_schema())));
    let commit_out = mux
        .on_copy_data(
            &xlog_frame(200, 30, &PgOutputMessage::Commit { flags: 0, commit_lsn: 190, end_lsn: 200, commit_ts_us: 30 }),
            30,
        )
        .unwrap();
    assert!(matches!(commit_out, IngestOutcome::Ingested { queued_frames: 1, .. }));
    // Spilled Commit Data frame MUST pin durable_flush_lsn to pre-Begin 100 (NOT mid-txn 160 or 170)!
    mux.confirm_epoch_durable(200, 5);
    assert_eq!(mux.durable_flush_lsn(), 100, "spilled Commit Data must pin durable_flush_lsn to pre-Begin 100");
}

#[test]
fn multiplexer_multi_table_commit_retry_preserves_first_table_frames() {
    let quota = Arc::new(AtomicQuotaTracker::new(10_000));
    let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 4);
    let (tx, mut rx) = create_spsc_ring(16);
    let mut mux = MultiTableWalMultiplexer::new(bp, tx, 200);

    // Table 1: backfill complete (commits immediately emit Data).
    let mut d1 = DbLogWatermarkMachine::new(make_config(1), base_schema()).unwrap();
    d1.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    d1.supply_chunk_snapshot(0, RecordBatch::new_empty(base_schema()), None, true).unwrap();
    d1.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    mux.register_table(
        TableRegistration { table_id: 1, namespace: "public".into(), name: "t1".into(), rel_id: Some(101), bridge: PgWalDbLogBridge::new(d1) },
        0,
    ).unwrap();

    // Table 2: active LW for chunk 0, snapshot NOT supplied yet (transactional HW will fail until snapshot supplied!).
    let mut d2 = DbLogWatermarkMachine::new(make_config(2), base_schema()).unwrap();
    d2.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    mux.register_table(
        TableRegistration { table_id: 2, namespace: "public".into(), name: "t2".into(), rel_id: Some(102), bridge: PgWalDbLogBridge::new(d2) },
        0,
    ).unwrap();

    mux.on_copy_data(&xlog_frame(50, 10, &PgOutputMessage::Relation(base_rel(101, "t1"))), 10).unwrap();
    mux.on_copy_data(&xlog_frame(55, 10, &PgOutputMessage::Relation(base_rel(102, "t2"))), 10).unwrap();

    // Multi-table txn touches Table 1 (Insert) AND Table 2 (transactional HW for chunk 0):
    mux.on_copy_data(&xlog_frame(60, 10, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 7 }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(70, 10, &PgOutputMessage::Insert { rel_id: 101, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"from_t1")] }), 10).unwrap();
    let hw_msg = encode_table_dblog_watermark(2, 0, WatermarkBound::High);
    mux.on_copy_data(&xlog_frame(80, 10, &PgOutputMessage::Message { flags: 1, lsn: 80, prefix: DBLOG_WATERMARK_PREFIX, content: &hw_msg }), 10).unwrap();

    // Commit fails on Table 2 (missing snapshot), AFTER Table 1 succeeded!
    let commit_frame = xlog_frame(100, 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: 90, end_lsn: 100, commit_ts_us: 10 });
    assert!(mux.on_copy_data(&commit_frame, 10).is_err());

    // Supply Table 2's chunk snapshot and retry the exact Commit frame:
    mux.table_mut(2).unwrap().dblog_mut().supply_chunk_snapshot(0, make_row(2, "from_t2"), None, true).unwrap();
    mux.on_copy_data(&commit_frame, 10).unwrap();

    // BOTH Table 1's frame AND Table 2's frame MUST arrive in the ring!
    let mut seen_tables = Vec::new();
    while let Some(f) = rx.try_pop() {
        seen_tables.push(f.envelope.table_id);
    }
    seen_tables.sort_unstable();
    assert_eq!(seen_tables, vec![1, 2], "retry must emit BOTH Table 1 and Table 2 frames without loss");
}

#[test]
fn dblog_lsn_off_by_one_atomic_commit_evolve_and_monotonic_window() {
    let mut m = DbLogWatermarkMachine::new(make_config(1), base_schema()).unwrap();

    // Commit with exclusive end_lsn = 200 sets confirmed_lsn = 200:
    m.on_wal_mutation(WalMutation::Begin { xid: 1, lsn: 200, ts: 10 }).unwrap();
    m.on_wal_mutation(WalMutation::Commit { xid: 1, lsn: 200, ts: 10 }).unwrap();
    assert_eq!(m.cursor().confirmed_lsn, 200);

    // Non-transactional LW immediately following at inclusive start lsn == 200 MUST be accepted (NOT skipped)!
    let upper_10 = m.planner().encode_batch_pks(&make_row(10, "x")).unwrap()[0].clone().unwrap();
    m.register_chunk(ChunkSpec {
        chunk_id: 0,
        lower_pk_exclusive: None,
        upper_pk_inclusive: Some(upper_10.clone()),
        target_rows: 100,
        is_final_chunk: false,
    }).unwrap();
    m.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 200, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    assert_eq!(m.metrics().replayed_lsn_commits_skipped, 0);

    // Widening upper_pk_inclusive or setting is_final_chunk = true AFTER LW MUST be rejected!
    let upper_20 = m.planner().encode_batch_pks(&make_row(20, "y")).unwrap()[0].clone().unwrap();
    assert!(matches!(
        m.supply_chunk_snapshot(0, make_row(5, "s"), Some(upper_20), false),
        Err(DbLogError::ChunkState(_))
    ));
    assert!(matches!(
        m.supply_chunk_snapshot(0, make_row(5, "s"), None, true),
        Err(DbLogError::ChunkState(_))
    ));

    // Atomic on_commit: transactional Insert + HW fails because snapshot not supplied yet;
    // txn_buffer and window_overrides/metrics MUST stay intact so retry succeeds!
    m.on_wal_mutation(WalMutation::Begin { xid: 2, lsn: 250, ts: 20 }).unwrap();
    m.on_wal_mutation(WalMutation::Insert { xid: 2, row: make_row(5, "override") }).unwrap();
    m.on_wal_mutation(WalMutation::Watermark { xid: Some(2), lsn: 250, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    assert!(m.on_wal_mutation(WalMutation::Commit { xid: 2, lsn: 250, ts: 20 }).is_err());
    assert_eq!(m.staged_op_count(2), 2, "failed Commit must NOT drop txn_buffer");
    assert_eq!(m.metrics().window_overrides_applied, 0, "failed Commit must NOT mutate metrics");

    // Atomic evolve_schema: non-nullable new column fails while txn_buffer has staged ops;
    // table_schema and staged ops MUST stay intact!
    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("val", DataType::Utf8View, true),
        Field::new("req", DataType::Int64, false),
    ]));
    assert!(m.evolve_schema(bad_schema, 2).is_err());
    assert_eq!(m.table_schema().fields().len(), 2);

    // Supply valid snapshot (bounded <= upper_10) and retry Commit -> succeeds!
    m.supply_chunk_snapshot(0, make_row(5, "snap"), Some(upper_10), false).unwrap();
    let out = m.on_wal_mutation(WalMutation::Commit { xid: 2, lsn: 250, ts: 20 }).unwrap();
    assert_eq!(out.len(), 1);
    let val_col = out[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(val_col.value(0), "override");

    // Replayed non-transactional HW for already-completed chunk 0 at lsn == confirmed_lsn (250) MUST be skipped:
    m.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 250, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    assert_eq!(m.metrics().replayed_lsn_commits_skipped, 1);
}

#[test]
fn bridge_bounds_staged_dlq_prechecks_key_update_and_checks_toast_type_oid() {
    let dblog = DbLogWatermarkMachine::new(make_config(1), base_schema())
        .unwrap()
        .with_max_staged_ops_per_txn(2);
    let mut bridge = PgWalDbLogBridge::new(dblog);
    bridge.on_pgoutput(PgOutputMessage::Relation(base_rel(10, "t1"))).unwrap();

    // 1. Bounded staged_dlq: 2 parse-error rows fill budget=2, 3rd MUST return TxnBufferLimitExceeded!
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 50, commit_ts_us: 10, xid: 1 }).unwrap();
    for _ in 0..2 {
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 10,
            tuple: vec![TupleField::Text(b"not_an_int"), TupleField::Text(b"x")],
        }).unwrap();
    }
    let err = bridge.on_pgoutput(PgOutputMessage::Insert {
        rel_id: 10,
        tuple: vec![TupleField::Text(b"not_an_int"), TupleField::Text(b"y")],
    }).unwrap_err();
    assert!(matches!(err, PgWalError::DbLog(DbLogError::TxnBufferLimitExceeded { xid: 1, limit: 2 })));
    bridge.on_abort(1).unwrap();

    // 2. OldTuple::Key 2-op pre-check: 1 staged op already in txn (budget=2) -> Update with OldTuple::Key
    // needs 2 ops, MUST fail atomically BEFORE inserting DeleteByKey!
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 60, commit_ts_us: 10, xid: 2 }).unwrap();
    bridge.on_pgoutput(PgOutputMessage::Insert {
        rel_id: 10,
        tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"v1")],
    }).unwrap();
    let err2 = bridge.on_pgoutput(PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null])),
        new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"v2")],
    }).unwrap_err();
    assert!(matches!(err2, PgWalError::DbLog(DbLogError::TxnBufferLimitExceeded { xid: 2, limit: 2 })));
    assert_eq!(bridge.dblog().staged_op_count(2), 1, "must NOT leave orphaned DeleteByKey");
    bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 55, end_lsn: 60, commit_ts_us: 10 }).unwrap();

    // 3. TOAST cache remap checks type_oid: altering `val` from text(25) to int8(20) MUST NOT keep
    // old text bytes "v1" in toast_cache for UnchangedToast!
    let mut altered_rel = base_rel(10, "t1");
    altered_rel.columns[1].type_oid = 20; // Int64 instead of Text!
    bridge.on_pgoutput(PgOutputMessage::Relation(altered_rel)).unwrap();
    // Complete backfill so commit emits:
    bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 70, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    let evolved_schema = Arc::clone(bridge.dblog().table_schema());
    bridge.dblog_mut().supply_chunk_snapshot(0, RecordBatch::new_empty(evolved_schema), None, true).unwrap();
    bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 80, chunk_id: 0, bound: WatermarkBound::High }).unwrap();

    // Update id=1 with UnchangedToast on `val` -> incompatible type_oid remap marks cached `val` as
    // Unknown (never silent NULL), so UnchangedToast fails closed with UnresolvedToastColumn!
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 90, commit_ts_us: 20, xid: 3 }).unwrap();
    let toast_err = bridge.on_pgoutput(PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast],
    }).unwrap_err();
    assert!(
        matches!(toast_err, PgWalError::UnresolvedToastColumn { ref relation, ref column } if relation == "t1" && column == "val"),
        "incompatible text->int8 remap must fail closed with UnresolvedToastColumn, got {toast_err:?}"
    );
    bridge.on_abort(3).unwrap();
}

#[test]
fn multiplexer_two_phase_commit_failure_and_reconnect_begin_zero_data_loss() {
    let quota = Arc::new(AtomicQuotaTracker::new(10_000));
    let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 4);
    let (tx, mut rx) = create_spsc_ring(16);
    let mut mux = MultiTableWalMultiplexer::new(bp, tx, 200);

    // Registration validation: mismatched table_id and duplicate table_id / (namespace, name) rejected.
    let bad_d = DbLogWatermarkMachine::new(make_config(99), base_schema()).unwrap();
    assert!(mux.register_table(
        TableRegistration { table_id: 1, namespace: "public".into(), name: "t1".into(), rel_id: Some(101), bridge: PgWalDbLogBridge::new(bad_d) },
        0,
    ).is_err());

    let mut d1 = DbLogWatermarkMachine::new(make_config(1), base_schema()).unwrap();
    d1.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    d1.supply_chunk_snapshot(0, RecordBatch::new_empty(base_schema()), None, true).unwrap();
    d1.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    mux.register_table(
        TableRegistration { table_id: 1, namespace: "public".into(), name: "t1".into(), rel_id: Some(101), bridge: PgWalDbLogBridge::new(d1) },
        0,
    ).unwrap();

    // Duplicate table_id and duplicate (namespace, name) rejected.
    let dup_id = DbLogWatermarkMachine::new(make_config(1), base_schema()).unwrap();
    assert!(mux.register_table(
        TableRegistration { table_id: 1, namespace: "public".into(), name: "other".into(), rel_id: None, bridge: PgWalDbLogBridge::new(dup_id) },
        0,
    ).is_err());
    let dup_name = DbLogWatermarkMachine::new(make_config(3), base_schema()).unwrap();
    assert!(mux.register_table(
        TableRegistration { table_id: 3, namespace: "public".into(), name: "t1".into(), rel_id: None, bridge: PgWalDbLogBridge::new(dup_name) },
        0,
    ).is_err());

    let mut d2 = DbLogWatermarkMachine::new(make_config(2), base_schema()).unwrap();
    d2.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    mux.register_table(
        TableRegistration { table_id: 2, namespace: "public".into(), name: "t2".into(), rel_id: Some(102), bridge: PgWalDbLogBridge::new(d2) },
        0,
    ).unwrap();

    mux.on_copy_data(&xlog_frame(50, 10, &PgOutputMessage::Relation(base_rel(101, "t1"))), 10).unwrap();
    mux.on_copy_data(&xlog_frame(55, 10, &PgOutputMessage::Relation(base_rel(102, "t2"))), 10).unwrap();

    // Txn xid=7 touches Table 1 (Insert) + Table 2 (HW without snapshot -> Commit fails).
    mux.on_copy_data(&xlog_frame(60, 10, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 7 }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(70, 10, &PgOutputMessage::Insert { rel_id: 101, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t1_row")] }), 10).unwrap();
    let hw_msg = encode_table_dblog_watermark(2, 0, WatermarkBound::High);
    mux.on_copy_data(&xlog_frame(80, 10, &PgOutputMessage::Message { flags: 1, lsn: 80, prefix: DBLOG_WATERMARK_PREFIX, content: &hw_msg }), 10).unwrap();
    let commit_frame = xlog_frame(100, 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: 90, end_lsn: 100, commit_ts_us: 10 });
    assert!(mux.on_copy_data(&commit_frame, 10).is_err());

    // Side-effect-free prepare_commit: Table 1 confirmed_lsn MUST NOT have advanced past 20!
    assert_eq!(mux.table(1).unwrap().dblog().cursor().confirmed_lsn, 20);
    assert_eq!(mux.table(1).unwrap().dblog().staged_op_count(7), 1);

    // Simulate reconnect: server replays Begin(xid=7) + Insert + HW + Commit after snapshot is supplied.
    mux.table_mut(2).unwrap().dblog_mut().supply_chunk_snapshot(0, make_row(2, "t2_row"), None, true).unwrap();
    mux.on_copy_data(&xlog_frame(60, 10, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 7 }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(70, 10, &PgOutputMessage::Insert { rel_id: 101, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t1_row")] }), 10).unwrap();
    mux.on_copy_data(&xlog_frame(80, 10, &PgOutputMessage::Message { flags: 1, lsn: 80, prefix: DBLOG_WATERMARK_PREFIX, content: &hw_msg }), 10).unwrap();
    mux.on_copy_data(&commit_frame, 10).unwrap();

    let mut seen_tables = Vec::new();
    while let Some(f) = rx.try_pop() {
        seen_tables.push(f.envelope.table_id);
    }
    seen_tables.sort_unstable();
    assert_eq!(seen_tables, vec![1, 2], "reconnect replay after failed two-phase Commit must emit both tables with 0 data loss");
}

#[test]
fn bridge_update_parse_error_retracts_old_pk_and_pins_standalone_safe_lsn() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("score", DataType::Int64, true),
    ]));
    let rel = PgRelation {
        rel_id: 10,
        namespace: "public".into(),
        name: "scores".into(),
        replica_identity: b'f',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "score".into(), type_oid: 20, atttypmod: -1 },
        ],
    };
    let mut dblog = DbLogWatermarkMachine::new(make_config(1), Arc::clone(&schema)).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    dblog.supply_chunk_snapshot(0, RecordBatch::new_empty(Arc::clone(&schema)), None, true).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    let mut bridge = PgWalDbLogBridge::new(dblog);
    bridge.on_copy_data(&xlog_frame(30, 10, &PgOutputMessage::Relation(rel))).unwrap();

    // Commit xid=1 at LSN 50 -> confirm durable 50.
    bridge.on_copy_data(&xlog_frame(40, 10, &PgOutputMessage::Begin { final_lsn: 50, commit_ts_us: 10, xid: 1 })).unwrap();
    bridge.on_copy_data(&xlog_frame(45, 10, &PgOutputMessage::Insert { rel_id: 10, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"100")] })).unwrap();
    bridge.on_copy_data(&xlog_frame(50, 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: 48, end_lsn: 50, commit_ts_us: 10 })).unwrap();
    bridge.confirm_epoch_durable(50);
    assert_eq!(bridge.durable_flush_lsn(), 50);

    // Begin xid=2 at LSN 60 -> standalone bridge must pin durable_flush_lsn <= 50 while txn is open!
    // Post-backfill (backfill_complete == true): dirty OldTuple::Full / OldTuple::Key updates must
    // route to ParseError DLQ WITHOUT emitting -1 retractions that silently delete live rows!
    bridge.on_copy_data(&xlog_frame(60, 20, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 20, xid: 2 })).unwrap();
    bridge.on_copy_data(&xlog_frame(70, 20, &PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"1"), TupleField::Text(b"100")])),
        new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"bad_int")],
    })).unwrap();
    bridge.on_copy_data(&xlog_frame(80, 20, &PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null])),
        new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"also_bad")],
    })).unwrap();

    bridge.confirm_epoch_durable(80);
    assert_eq!(bridge.durable_flush_lsn(), 50, "standalone bridge must not advance durable_flush_lsn during open txn");

    let out = bridge.on_copy_data(&xlog_frame(100, 20, &PgOutputMessage::Commit { flags: 0, commit_lsn: 90, end_lsn: 100, commit_ts_us: 20 })).unwrap();
    let mut retractions = Vec::new();
    let mut dlq_rows = 0usize;
    for f in &out.frames {
        if f.dlq_count() > 0 {
            dlq_rows += f.dlq_count();
        } else {
            let ids = f.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..f.num_rows() {
                retractions.push((ids.value(i), f.z_weight(i)));
            }
        }
    }
    assert!(retractions.is_empty(), "post-backfill dirty updates must NOT emit -1 retractions for live rows: {retractions:?}");
    assert_eq!(dlq_rows, 2, "both malformed new_tuples must route to ParseError DLQ");

    // During active backfill (backfill_complete == false): dirty OldTuple::Full / OldTuple::Key
    // updates STILL emit -1 retractions to scrub stale snapshot keys while routing dirty rows to DLQ.
    let mut dblog_bf = DbLogWatermarkMachine::new(make_config(2), Arc::clone(&schema)).unwrap();
    dblog_bf.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    let snap = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(Int64Array::from(vec![100, 200, 300]))],
    ).unwrap();
    dblog_bf.supply_chunk_snapshot(0, snap, None, true).unwrap();
    let mut bf_bridge = PgWalDbLogBridge::new(dblog_bf);
    let rel_bf = PgRelation {
        rel_id: 10, namespace: "public".into(), name: "scores".into(), replica_identity: b'f',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "score".into(), type_oid: 20, atttypmod: -1 },
        ],
    };
    bf_bridge.on_copy_data(&xlog_frame(12, 10, &PgOutputMessage::Relation(rel_bf))).unwrap();
    bf_bridge.on_copy_data(&xlog_frame(14, 10, &PgOutputMessage::Begin { final_lsn: 18, commit_ts_us: 10, xid: 3 })).unwrap();
    bf_bridge.on_copy_data(&xlog_frame(15, 10, &PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"1"), TupleField::Text(b"100")])),
        new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"bad_int")],
    })).unwrap();
    bf_bridge.on_copy_data(&xlog_frame(16, 10, &PgOutputMessage::Update {
        rel_id: 10,
        old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null])),
        new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"also_bad")],
    })).unwrap();
    let mut bf_frames = bf_bridge.on_copy_data(&xlog_frame(18, 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: 17, end_lsn: 18, commit_ts_us: 10 })).unwrap().frames;
    bf_frames.extend(bf_bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap());
    let mut bf_live_ids = Vec::new();
    let mut bf_dlq = 0usize;
    for f in &bf_frames {
        bf_dlq += f.dlq_count();
        let ids = f.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..f.num_rows() {
            if f.is_row_valid(i) { bf_live_ids.push(ids.value(i)); }
        }
    }
    assert_eq!(bf_live_ids, vec![3], "during backfill, stale snapshot keys 1 & 2 must be retracted while clean key 3 survives");
    assert_eq!(bf_dlq, 2, "during backfill, both malformed new_tuples must route to ParseError DLQ");
}

#[test]
fn bytea_escape_decoding_and_wire_pgoutput_bounds() {
    use arrow_array::BinaryViewArray;
    use deltaring_connectors::pg_wal::{
        decode_copy_data, decode_pgoutput, decode_standby_status_update, encode_primary_keepalive,
        encode_standby_status_update, PrimaryKeepalive, StandbyStatusUpdate,
    };

    // 1. bytea escape decoding (valid \\, \000\377, plain ASCII; invalid \400, \12, trailing \).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("blob", DataType::BinaryView, true),
    ]));
    let rel = PgRelation {
        rel_id: 10,
        namespace: "public".into(),
        name: "blobs".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "blob".into(), type_oid: 17, atttypmod: -1 },
        ],
    };
    let mut dblog = DbLogWatermarkMachine::new(make_config(1), Arc::clone(&schema)).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: 0, bound: WatermarkBound::Low }).unwrap();
    dblog.supply_chunk_snapshot(0, RecordBatch::new_empty(Arc::clone(&schema)), None, true).unwrap();
    dblog.on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 20, chunk_id: 0, bound: WatermarkBound::High }).unwrap();
    let mut bridge = PgWalDbLogBridge::new(dblog);
    bridge.on_pgoutput(PgOutputMessage::Relation(rel)).unwrap();
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 50, commit_ts_us: 10, xid: 1 }).unwrap();
    bridge.on_pgoutput(PgOutputMessage::Insert {
        rel_id: 10,
        tuple: vec![TupleField::Text(b"1"), TupleField::Text(br"a\\\000\377z")],
    }).unwrap();
    for (id, bad) in [(b"2".as_slice(), br"\400".as_slice()), (b"3", br"\12"), (b"4", br"\")] {
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 10,
            tuple: vec![TupleField::Text(id), TupleField::Text(bad)],
        }).unwrap();
    }
    let frames = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 45, end_lsn: 50, commit_ts_us: 10 }).unwrap();
    let data_f = frames.iter().find(|f| f.dlq_count() == 0).unwrap();
    let blobs = data_f.payload.column(1).as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!(blobs.value(0), &[b'a', b'\\', 0x00, 0xff, b'z']);
    let dlq_f = frames.iter().find(|f| f.dlq_count() > 0).unwrap();
    assert_eq!(dlq_f.dlq_count(), 3, "invalid/truncated bytea escapes must route to ParseError DLQ");

    // 2. pgoutput trailing bytes & ncols OOM bounds.
    let mut begin_trailing = encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 1, commit_ts_us: 2, xid: 3 });
    begin_trailing.push(0x99);
    assert!(matches!(decode_pgoutput(&begin_trailing), Err(PgWalError::Protocol(_))));

    // Relation claiming 5000 columns in a tiny buffer -> Truncated (not OOM).
    let mut bad_rel = vec![b'R', 0, 0, 0, 1, b'p', 0, b't', 0, b'd'];
    bad_rel.extend_from_slice(&5000u16.to_be_bytes());
    assert!(matches!(decode_pgoutput(&bad_rel), Err(PgWalError::Truncated { .. })));

    // Insert TupleData claiming 5000 columns in a tiny buffer -> Truncated (not OOM).
    let mut bad_ins = vec![b'I', 0, 0, 0, 1, b'N'];
    bad_ins.extend_from_slice(&5000u16.to_be_bytes());
    assert!(matches!(decode_pgoutput(&bad_ins), Err(PgWalError::Truncated { .. })));

    // 3. Wire bounds: trailing bytes on PrimaryKeepalive ('k') and StandbyStatusUpdate ('r').
    let mut ka_trailing = encode_primary_keepalive(&PrimaryKeepalive { wal_end: 1, server_ts_us: 2, reply_requested: false }).to_vec();
    ka_trailing.push(0);
    assert!(matches!(decode_copy_data(&ka_trailing), Err(PgWalError::Protocol(_))));

    let mut st_trailing = encode_standby_status_update(&StandbyStatusUpdate {
        write_lsn: 1, flush_lsn: 1, apply_lsn: 1, client_ts_us: 2, reply: false,
    }).to_vec();
    st_trailing.push(0);
    assert!(matches!(decode_standby_status_update(&st_trailing), Err(PgWalError::Protocol(_))));
}
