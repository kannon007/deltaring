//! Unit R3 regression tests:
//! (a) Concurrent multi-table DBLog backfill (`T:<tid>:LOW|HIGH:<cid>`, implicit LOW without
//!     `register_chunk`, unscoped watermark rejection when `tables.len() > 1`);
//! (b) Replay-safe non-transactional `'M'` watermarks (`lsn <= confirmed_lsn`), atomic failed
//!     `HIGH` watermark (both non-transactional and transactional `on_commit`), and
//!     `max_staged_ops_per_txn` limit enforcement;
//! (c) `REPLICA IDENTITY DEFAULT` updates (`+1 new_row`, never fake `-1 new_row`), `OldTuple::Key`
//!     cross-PK update & delete, `BoundedToastCache` FIFO byte cap + `UnresolvedToastColumn` +
//!     stale-TOAST eviction on parse-error DLQ + DDL `staged_toast` remap, exact `received_lsn`,
//!     and `WatermarkHeartbeat` carrying `frame_flags::BROADCAST_VNODE`.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connectors::pg_wal::pgoutput::{
    encode_dblog_watermark, encode_pgoutput, encode_table_dblog_watermark,
    parse_dblog_watermark_scoped, ScopedWatermark,
};
use deltaring_connectors::pg_wal::wire::encode_xlog_data;
use deltaring_connectors::{
    DbLogConfig, DbLogError, DbLogWatermarkMachine, IngestOutcome, MultiTableWalMultiplexer,
    OldTuple, PgColumn, PgOutputMessage, PgRelation, PgWalDbLogBridge, PgWalError,
    TableRegistration, TupleField, WalMutation, WatermarkBound, XLogData, DBLOG_WATERMARK_PREFIX,
};
use deltaring_core::{frame_flags, FrameKind};
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, CreditBackpressureController, MemoryQuotaMonitor,
    IDLE_SOURCE_LEASE_MS,
};

fn kv_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn kv_relation(rel_id: u32, name: &str) -> PgRelation {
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

fn kv_cfg(table_id: u32) -> DbLogConfig {
    DbLogConfig {
        pipeline_id: 1,
        table_id,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: vec!["id".into()],
        min_chunk_rows: 1,
        max_chunk_rows: 1024,
        initial_chunk_rows: 64,
        target_chunk_bytes: 65_536,
        target_chunk_delta_ts: 1_000,
    }
}

fn make_kv_batch(rows: &[(i64, &str)]) -> RecordBatch {
    let ids = Int64Array::from_iter_values(rows.iter().map(|(id, _)| *id));
    let vals = StringViewArray::from_iter_values(rows.iter().map(|(_, v)| *v));
    RecordBatch::try_new(kv_schema(), vec![Arc::new(ids), Arc::new(vals)]).unwrap()
}

fn wrap_xlog(msg: &PgOutputMessage<'_>, wal_start: u64, server_ts_us: i64) -> Vec<u8> {
    let payload = encode_pgoutput(msg);
    encode_xlog_data(&XLogData {
        wal_start,
        wal_end: wal_start + 50_000,
        server_ts_us,
        payload: &payload,
    })
}

#[test]
fn concurrent_multi_table_dblog_backfill_scoped_watermarks_and_broadcast_heartbeats() {
    let quota = Arc::new(AtomicQuotaTracker::new(1_000_000));
    let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 64);
    let (ring_tx, mut ring_rx) = create_spsc_ring(64);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);

    let rel1 = kv_relation(1001, "t1");
    let rel2 = kv_relation(1002, "t2");
    for (tid, rel) in [(1u32, &rel1), (2u32, &rel2)] {
        let dblog = DbLogWatermarkMachine::new(kv_cfg(tid), kv_schema()).unwrap();
        mux.register_table(
            TableRegistration {
                table_id: tid,
                namespace: rel.namespace.clone(),
                name: rel.name.clone(),
                rel_id: Some(rel.rel_id),
                bridge: PgWalDbLogBridge::new(dblog),
            },
            0,
        )
        .unwrap();
        let rel_wire = wrap_xlog(&PgOutputMessage::Relation(rel.clone()), u64::from(tid) * 10, 100);
        mux.on_copy_data(&rel_wire, 0).unwrap();
    }

    // Unscoped watermark MUST be rejected when tables.len() > 1.
    let unscoped = encode_dblog_watermark(0, WatermarkBound::Low);
    assert_eq!(
        parse_dblog_watermark_scoped(DBLOG_WATERMARK_PREFIX, &unscoped).unwrap(),
        Some(ScopedWatermark { table_id: None, chunk_id: 0, bound: WatermarkBound::Low })
    );
    let bad_wm = wrap_xlog(
        &PgOutputMessage::Message {
            flags: 0,
            lsn: 50,
            prefix: DBLOG_WATERMARK_PREFIX,
            content: &unscoped,
        },
        50,
        200,
    );
    assert!(matches!(mux.on_copy_data(&bad_wm, 0), Err(PgWalError::Protocol(_))));

    // Implicit T:1:LOW:0 (WITHOUT pre-calling register_chunk!) and T:2:LOW:0 concurrently!
    let t1_low = encode_table_dblog_watermark(1, 0, WatermarkBound::Low);
    let t2_low = encode_table_dblog_watermark(2, 0, WatermarkBound::Low);
    assert_eq!(
        parse_dblog_watermark_scoped(DBLOG_WATERMARK_PREFIX, &t1_low).unwrap(),
        Some(ScopedWatermark { table_id: Some(1), chunk_id: 0, bound: WatermarkBound::Low })
    );
    for (lsn, payload) in [(100u64, &t1_low), (110u64, &t2_low)] {
        let w = wrap_xlog(
            &PgOutputMessage::Message {
                flags: 0,
                lsn,
                prefix: DBLOG_WATERMARK_PREFIX,
                content: payload,
            },
            lsn,
            300,
        );
        mux.on_copy_data(&w, 10).unwrap();
    }
    assert_eq!(mux.received_lsn(), 110, "received_lsn must equal wal_start, not wal_start + len");

    // Supply distinct snapshots to table 1 and table 2.
    mux.table_mut(1)
        .unwrap()
        .dblog_mut()
        .supply_chunk_snapshot(0, make_kv_batch(&[(1, "t1-old"), (2, "t1-keep")]), None, true)
        .unwrap();
    mux.table_mut(2)
        .unwrap()
        .dblog_mut()
        .supply_chunk_snapshot(0, make_kv_batch(&[(1, "t2-keep")]), None, true)
        .unwrap();

    // Interleave a live REPLICA IDENTITY DEFAULT update on table 1 (id=1) inside [LW, HW].
    for (lsn, msg) in [
        (120u64, PgOutputMessage::Begin { final_lsn: 130, commit_ts_us: 400, xid: 7 }),
        (
            125,
            PgOutputMessage::Update {
                rel_id: rel1.rel_id,
                old_tuple: None,
                new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t1-override")],
            },
        ),
        (130, PgOutputMessage::Commit { flags: 0, commit_lsn: 130, end_lsn: 140, commit_ts_us: 400 }),
    ] {
        mux.on_copy_data(&wrap_xlog(&msg, lsn, 400), 20).unwrap();
    }
    assert_eq!(mux.received_lsn(), 140, "Commit must advance received_lsn to end_lsn.max(commit_lsn)");

    // Close both tables with T:1:HIGH:0 and T:2:HIGH:0.
    for (tid, lsn) in [(1u32, 150u64), (2u32, 160u64)] {
        let hi = encode_table_dblog_watermark(tid, 0, WatermarkBound::High);
        let w = wrap_xlog(
            &PgOutputMessage::Message {
                flags: 0,
                lsn,
                prefix: DBLOG_WATERMARK_PREFIX,
                content: &hi,
            },
            lsn,
            500,
        );
        let out = mux.on_copy_data(&w, 30).unwrap();
        assert!(matches!(out, IngestOutcome::Ingested { pushed_frames, .. } if pushed_frames >= 1));
    }

    let mut t1_rows = Vec::new();
    let mut t2_rows = Vec::new();
    while let Some(qb) = ring_rx.try_pop() {
        assert_eq!(qb.envelope.kind, FrameKind::Data);
        let ids = qb.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let vals = qb.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..qb.num_rows() {
            let pair = (ids.value(r), vals.value(r).to_string());
            if qb.envelope.table_id == 1 {
                t1_rows.push(pair);
            } else {
                t2_rows.push(pair);
            }
        }
    }
    t1_rows.sort();
    t2_rows.sort();
    assert_eq!(t1_rows, vec![(1, "t1-override".into()), (2, "t1-keep".into())]);
    assert_eq!(t2_rows, vec![(1, "t2-keep".into())]);

    // Verify idle WatermarkHeartbeat carries frame_flags::BROADCAST_VNODE.
    let emitted_hbs = mux.tick_idle_heartbeats(30 + IDLE_SOURCE_LEASE_MS + 1);
    assert_eq!(emitted_hbs, 2);
    let mut hb_count = 0;
    while let Some(hb) = ring_rx.try_pop() {
        assert_eq!(hb.envelope.kind, FrameKind::WatermarkHeartbeat);
        assert_ne!(
            hb.envelope.flags & frame_flags::BROADCAST_VNODE,
            0,
            "idle WatermarkHeartbeat must carry BROADCAST_VNODE"
        );
        hb_count += 1;
    }
    assert_eq!(hb_count, 2);
}

#[test]
fn replay_safe_watermarks_atomic_failed_high_and_staged_op_limit() {
    let mut m = DbLogWatermarkMachine::new(kv_cfg(1), kv_schema())
        .unwrap()
        .with_max_staged_ops_per_txn(2);

    // 1. max_staged_ops_per_txn guard rejects the 3rd op in one transaction.
    m.on_wal_mutation(WalMutation::Begin { xid: 1, lsn: 10, ts: 100 }).unwrap();
    m.on_wal_mutation(WalMutation::Insert { xid: 1, row: make_kv_batch(&[(1, "a")]) }).unwrap();
    m.on_wal_mutation(WalMutation::Insert { xid: 1, row: make_kv_batch(&[(2, "b")]) }).unwrap();
    assert!(matches!(
        m.on_wal_mutation(WalMutation::Insert { xid: 1, row: make_kv_batch(&[(3, "c")]) }),
        Err(DbLogError::TxnBufferLimitExceeded { xid: 1, limit: 2 })
    ));
    m.on_wal_mutation(WalMutation::Abort { xid: 1 }).unwrap();

    // 2. Open chunk 0, stage an in-window override, then trigger FAILED HIGH watermark
    //    (snapshot missing) BOTH non-transactionally and transactionally.
    m.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 100,
        chunk_id: 0,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    m.on_wal_mutation(WalMutation::Begin { xid: 2, lsn: 110, ts: 200 }).unwrap();
    m.on_wal_mutation(WalMutation::Upsert { xid: 2, row: make_kv_batch(&[(10, "live-override")]) })
        .unwrap();
    m.on_wal_mutation(WalMutation::Commit { xid: 2, lsn: 110, ts: 200 }).unwrap();

    // Non-transactional failed HIGH (missing snapshot) must preserve active_chunk & confirmed_lsn.
    assert!(matches!(
        m.on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 120,
            chunk_id: 0,
            bound: WatermarkBound::High,
        }),
        Err(DbLogError::ChunkState(_))
    ));
    assert!(m.checkpoint_cursor().is_err(), "active_chunk must still be open after failed HIGH");
    assert_eq!(m.cursor().confirmed_lsn, 0);

    // Transactional failed HIGH must preserve active_chunk, committed_txns, and confirmed_lsn.
    let committed_before = m.metrics().committed_txns;
    m.on_wal_mutation(WalMutation::Begin { xid: 3, lsn: 130, ts: 300 }).unwrap();
    m.on_wal_mutation(WalMutation::Watermark {
        xid: Some(3),
        lsn: 130,
        chunk_id: 0,
        bound: WatermarkBound::High,
    })
    .unwrap();
    assert!(matches!(
        m.on_wal_mutation(WalMutation::Commit { xid: 3, lsn: 130, ts: 300 }),
        Err(DbLogError::ChunkState(_))
    ));
    assert_eq!(m.metrics().committed_txns, committed_before);
    assert!(m.checkpoint_cursor().is_err(), "active_chunk must remain intact after failed commit HIGH");

    // Supply snapshot now and close chunk 0 — the earlier override (10, "live-override") must survive!
    m.supply_chunk_snapshot(0, make_kv_batch(&[(10, "snap-stale"), (20, "snap-keep")]), None, true)
        .unwrap();
    let out = m
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 200,
            chunk_id: 0,
            bound: WatermarkBound::High,
        })
        .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(m.cursor().confirmed_lsn, 200);
    let ids = out[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let vals = out[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    let mut rows: Vec<(i64, String)> =
        (0..out[0].num_rows()).map(|r| (ids.value(r), vals.value(r).to_string())).collect();
    rows.sort();
    assert_eq!(rows, vec![(10, "live-override".into()), (20, "snap-keep".into())]);

    // 3. Replay non-transactional watermarks with lsn <= confirmed_lsn (200) -> idempotent skip!
    let r1 = m
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 100,
            chunk_id: 0,
            bound: WatermarkBound::Low,
        })
        .unwrap();
    let r2 = m
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 200,
            chunk_id: 0,
            bound: WatermarkBound::High,
        })
        .unwrap();
    assert!(r1.is_empty() && r2.is_empty());
    assert_eq!(m.metrics().replayed_lsn_commits_skipped, 2);
}

#[test]
fn replica_identity_default_upsert_delete_by_key_and_bounded_toast_cache() {
    let dblog = DbLogWatermarkMachine::new(kv_cfg(1), kv_schema()).unwrap();
    let mut bridge = PgWalDbLogBridge::new(dblog).with_toast_cache_max_bytes(48);
    let rel = kv_relation(500, "kv");
    bridge.on_pgoutput(PgOutputMessage::Relation(rel.clone())).unwrap();

    // Complete backfill via snapshot so id=1 exists in Completed zone WITHOUT being in toast_cache!
    bridge
        .dblog_mut()
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 10,
            chunk_id: 0,
            bound: WatermarkBound::Low,
        })
        .unwrap();
    bridge
        .dblog_mut()
        .supply_chunk_snapshot(0, make_kv_batch(&[(1, "backfilled")]), None, true)
        .unwrap();
    bridge
        .dblog_mut()
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 20,
            chunk_id: 0,
            bound: WatermarkBound::High,
        })
        .unwrap();

    // 1. REPLICA IDENTITY DEFAULT update (old_tuple: None) on backfilled row MUST emit pure +1 new_row!
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 30, commit_ts_us: 100, xid: 10 }).unwrap();
    bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: rel.rel_id,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"updated-v2")],
        })
        .unwrap();
    let frames = bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 30, end_lsn: 35, commit_ts_us: 100 })
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].num_rows(), 1, "MUST emit 1 pure +1 row, NEVER fake -1 new_row");
    assert_eq!(frames[0].z_weight(0), 1);
    let vals = frames[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(vals.value(0), "updated-v2");

    // 2. OldTuple::Key cross-PK update (1 -> 2) emits -1 key(1) and +1 new(2).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 200, xid: 11 }).unwrap();
    bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: rel.rel_id,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null])),
            new_tuple: vec![TupleField::Text(b"2"), TupleField::UnchangedToast],
        })
        .unwrap();
    let frames = bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 40, end_lsn: 45, commit_ts_us: 200 })
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].num_rows(), 2);
    assert_eq!(frames[0].z_weight(0), -1);
    assert_eq!(frames[0].z_weight(1), 1);
    let ids = frames[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let vals = frames[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(ids.value(0), 1);
    assert_eq!(ids.value(1), 2);
    assert_eq!(vals.value(1), "updated-v2", "UnchangedToast resolved from BoundedToastCache");

    // 3. OldTuple::Key delete emits -1 key(2).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 50, commit_ts_us: 300, xid: 12 }).unwrap();
    bridge
        .on_pgoutput(PgOutputMessage::Delete {
            rel_id: rel.rel_id,
            old_tuple: OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null]),
        })
        .unwrap();
    let frames = bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 50, end_lsn: 55, commit_ts_us: 300 })
        .unwrap();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].num_rows(), 1);
    assert_eq!(frames[0].z_weight(0), -1);

    // 4. BoundedToastCache enforces max_bytes (48B) via FIFO eviction & surfaces UnresolvedToastColumn.
    for i in 100..104i64 {
        let id_s = i.to_string();
        let val_s = format!("payload-{i:04}-0123456789");
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 60 + i as u64, commit_ts_us: 400, xid: i as u32 }).unwrap();
        bridge
            .on_pgoutput(PgOutputMessage::Insert {
                rel_id: rel.rel_id,
                tuple: vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(val_s.as_bytes())],
            })
            .unwrap();
        bridge
            .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 60 + i as u64, end_lsn: 61 + i as u64, commit_ts_us: 400 })
            .unwrap();
        assert!(bridge.toast_cache_used_bytes() <= 48, "toast_cache_used_bytes must stay <= max_bytes");
    }
    assert!(bridge.toast_cache_evictions() >= 1);

    // Evicted key 100 receiving UnchangedToast ('u') must surface PgWalError::UnresolvedToastColumn.
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 500, xid: 200 }).unwrap();
    let err = bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: rel.rel_id,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"100"), TupleField::UnchangedToast],
        })
        .unwrap_err();
    assert!(matches!(err, PgWalError::UnresolvedToastColumn { ref relation, ref column } if relation == "kv" && column == "val"));
    bridge.on_abort(200).unwrap();

    // 5. Update routing to parse-error DLQ must evict stale TOAST entry for old_pk (key 103).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 210, commit_ts_us: 600, xid: 201 }).unwrap();
    bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: rel.rel_id,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"103"), TupleField::Text(&[0xff, 0xfe])], // invalid UTF-8 -> parse DLQ
        })
        .unwrap();
    let dlq_frames = bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 210, end_lsn: 215, commit_ts_us: 600 })
        .unwrap();
    assert_eq!(dlq_frames.len(), 1);
    assert_eq!(dlq_frames[0].dlq_entries.len(), 1);

    // Subsequent 'u' on 103 must fail with UnresolvedToastColumn because stale TOAST was evicted!
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 220, commit_ts_us: 700, xid: 202 }).unwrap();
    let err2 = bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: rel.rel_id,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"103"), TupleField::UnchangedToast],
        })
        .unwrap_err();
    assert!(matches!(err2, PgWalError::UnresolvedToastColumn { .. }));
    bridge.on_abort(202).unwrap();
}
