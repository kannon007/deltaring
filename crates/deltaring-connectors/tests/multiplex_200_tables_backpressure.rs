//! M5 (T2.4b) Integration Test: 256 Heterogeneous Tables Multiplexed over ONE WAL +
//! `75% / 88%` Credit Backpressure + `200ms` Idle Heartbeats + Deterministic VNode Scatter.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connectors::pg_wal::{
    decode_standby_status_update, encode_pgoutput, encode_primary_keepalive, encode_xlog_data,
    IngestOutcome, MultiTableWalMultiplexer, PgColumn, PgOutputMessage, PgRelation,
    PgWalDbLogBridge, PrimaryKeepalive, TableRegistration, TupleField, XLogData,
};
use deltaring_connectors::{DbLogConfig, DbLogCursor, DbLogWatermarkMachine};
use deltaring_core::{deterministic_hash64, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, BackpressureAction, CreditBackpressureController,
    DeterministicRingRuntime, MemoryQuotaMonitor, IDLE_SOURCE_LEASE_MS,
};
use deltaring_state::{MemStateStore, StateStore};

struct InstrumentedStore {
    inner: MemStateStore,
    evict_calls: AtomicU64,
    bytes_per_evict: u64,
}

impl InstrumentedStore {
    fn new(bytes_per_evict: u64) -> Self {
        Self {
            inner: MemStateStore::new(),
            evict_calls: AtomicU64::new(0),
            bytes_per_evict,
        }
    }
    fn evict_calls(&self) -> u64 {
        self.evict_calls.load(Ordering::Relaxed)
    }
}

impl StateStore for InstrumentedStore {
    fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.inner.get(v, s, k)
    }
    fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        self.inner.multi_get(v, s, ks, out)
    }
    fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> {
        self.inner.prefix_scan(v, s, p)
    }
    fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        self.inner.write_batch(v, s, m)
    }
    fn commit_epoch(&self, e: u64) -> Result<(), CoreError> {
        self.inner.commit_epoch(e)
    }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.inner.rollback_uncommitted()
    }
    fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> {
        self.inner.recover_to_epoch(e)
    }
    fn committed_epoch(&self) -> Result<u64, CoreError> {
        self.inner.committed_epoch()
    }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.evict_calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.bytes_per_evict)
    }
}

fn archetype_relation(table_id: u32) -> (PgRelation, SchemaRef) {
    let rel_id = 10_000 + table_id;
    let name = format!("tbl_{table_id:03}");
    let cols = match table_id % 4 {
        0 => vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "sym".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "px".into(), type_oid: 701, atttypmod: -1 },
        ],
        1 => vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "acct".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "qty".into(), type_oid: 23, atttypmod: -1 },
            PgColumn { flags: 0, name: "active".into(), type_oid: 16, atttypmod: -1 },
        ],
        2 => vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "val".into(), type_oid: 700, atttypmod: -1 },
            PgColumn { flags: 0, name: "label".into(), type_oid: 25, atttypmod: -1 },
        ],
        _ => vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "payload".into(), type_oid: 17, atttypmod: -1 },
        ],
    };
    let rel = PgRelation {
        rel_id,
        namespace: "public".into(),
        name,
        replica_identity: b'd',
        columns: cols,
    };
    let schema = rel.to_arrow_schema().unwrap();
    (rel, schema)
}

fn make_insert_xlog(table_id: u32, row_id: i64, lsn: u64, ts_pg_us: i64) -> Vec<u8> {
    let rel_id = 10_000 + table_id;
    let id_s = row_id.to_string();
    let payload = match table_id % 4 {
        0 => encode_pgoutput(&PgOutputMessage::Insert {
            rel_id,
            tuple: vec![
                TupleField::Text(id_s.as_bytes()),
                TupleField::Text(b"BTC"),
                TupleField::Text(b"95000.5"),
            ],
        }),
        1 => encode_pgoutput(&PgOutputMessage::Insert {
            rel_id,
            tuple: vec![
                TupleField::Text(id_s.as_bytes()),
                TupleField::Text(b"acct_a"),
                TupleField::Text(b"42"),
                TupleField::Text(b"t"),
            ],
        }),
        2 => encode_pgoutput(&PgOutputMessage::Insert {
            rel_id,
            tuple: vec![
                TupleField::Text(id_s.as_bytes()),
                TupleField::Text(b"3.25"),
                TupleField::Text(b"cpu"),
            ],
        }),
        _ => encode_pgoutput(&PgOutputMessage::Insert {
            rel_id,
            tuple: vec![
                TupleField::Text(id_s.as_bytes()),
                TupleField::Binary(&[0xde, 0xad, 0xbe, 0xef]),
            ],
        }),
    };
    encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + payload.len() as u64, server_ts_us: ts_pg_us, payload: &payload })
}

fn wrap_xlog(msg: &PgOutputMessage<'_>, lsn: u64, ts_pg_us: i64) -> Vec<u8> {
    let payload = encode_pgoutput(msg);
    encode_xlog_data(&XLogData {
        wal_start: lsn,
        wal_end: lsn + payload.len() as u64,
        server_ts_us: ts_pg_us,
        payload: &payload,
    })
}

fn expected_vnode_for_table_batch(mux: &MultiTableWalMultiplexer, table_id: u32, frame: &DeltaBatch) -> Vec<u16> {
    let pks = mux
        .table(table_id)
        .unwrap()
        .dblog()
        .planner()
        .encode_batch_pks(&frame.payload)
        .unwrap();
    pks.into_iter()
        .map(|opt| opt.map_or(table_id as u16, |b| deterministic_hash64(&b) as u16))
        .collect()
}

#[test]
fn multiplex_256_tables_backpressure_75_88_keepalive_heartbeats_and_iron_ledger() {
    let quota = Arc::new(AtomicQuotaTracker::new(100_000));
    let store = Arc::new(InstrumentedStore::new(8192));
    let bp = CreditBackpressureController::new(
        Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
        Some(Arc::clone(&store) as Arc<dyn StateStore>),
        16,
    );
    let (ring_tx, mut ring_rx) = create_spsc_ring(1024);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);
    let mut rt = DeterministicRingRuntime::new(None, Vec::new(), None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);

    // 1. Register 256 heterogeneous tables & send Relation ('R') messages:
    let mut lsn = 1_000u64;
    let mut ts_pg = 10_000_000i64;
    let mut now_ms = 1_000u64;
    for table_id in 1..=256u32 {
        let (rel, schema) = archetype_relation(table_id);
        let cfg = DbLogConfig {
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
        };
        let mut cursor = DbLogCursor::initial(table_id, 64);
        cursor.backfill_complete = true;
        let dblog = DbLogWatermarkMachine::from_cursor(cfg, schema, cursor).unwrap();
        let bridge = PgWalDbLogBridge::new(dblog);
        mux.register_table(
            TableRegistration {
                table_id,
                namespace: rel.namespace.clone(),
                name: rel.name.clone(),
                rel_id: Some(rel.rel_id),
                bridge,
            },
            now_ms,
        )
        .unwrap();

        let rel_wire = wrap_xlog(&PgOutputMessage::Relation(rel), lsn, ts_pg);
        lsn += 100;
        let out = mux.on_copy_data(&rel_wire, now_ms).unwrap();
        assert!(matches!(out, IngestOutcome::Ingested { pushed_frames: 0, queued_frames: 0, .. }));
    }
    assert_eq!(mux.table_count(), 256);

    let mut seen_data_tables = BTreeSet::new();
    let mut heartbeat_tables = BTreeSet::new();
    let mut expected_total_rows = 0u64;
    let mut xid = 1u32;

    let drain_and_verify = |mux: &MultiTableWalMultiplexer,
                                rt: &mut DeterministicRingRuntime,
                                rx: &mut deltaring_ring::RingConsumer,
                                seen_data: &mut BTreeSet<u32>,
                                seen_hb: &mut BTreeSet<u32>| {
        while let Some(frame) = rx.try_pop() {
            match frame.envelope.kind {
                FrameKind::Data => {
                    let tid = frame.envelope.table_id;
                    seen_data.insert(tid);
                    let vids = expected_vnode_for_table_batch(mux, tid, &frame);
                    assert!(
                        vids.iter().all(|&v| v == frame.envelope.vnode_id),
                        "every row in scattered frame must match envelope.vnode_id"
                    );
                }
                FrameKind::WatermarkHeartbeat => {
                    seen_hb.insert(frame.envelope.table_id);
                }
                _ => {}
            }
            rt.step_frame(frame).unwrap();
        }
    };

    // 2. Phase A (50% Normal): ingest 200 active tables at t+100ms (including multi-row txn spanning distinct PKs):
    quota.record_alloc(50_000);
    now_ms += 100;
    for table_id in 1..=200u32 {
        let rows_in_txn = if table_id <= 10 { 3 } else { 1 };
        let b_wire = wrap_xlog(&PgOutputMessage::Begin { final_lsn: lsn, commit_ts_us: ts_pg, xid }, lsn, ts_pg);
        lsn += 50;
        assert!(matches!(mux.on_copy_data(&b_wire, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
        for r in 0..rows_in_txn {
            let i_wire = make_insert_xlog(table_id, (table_id as i64) * 100 + r, lsn, ts_pg);
            lsn += 50;
            assert!(matches!(mux.on_copy_data(&i_wire, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
            expected_total_rows += 1;
        }
        let c_wire = wrap_xlog(
            &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn, end_lsn: lsn + 20, commit_ts_us: ts_pg },
            lsn,
            ts_pg,
        );
        lsn += 50;
        ts_pg += 1_000;
        xid += 1;
        assert!(matches!(mux.on_copy_data(&c_wire, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
        drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);
    }
    assert_eq!(seen_data_tables.len(), 200);

    // Advance mono clock by 150ms (cold tables silent 250ms >= 200ms; active tables silent 150ms < 200ms):
    now_ms += 150;
    let hb_count = mux.tick_idle_heartbeats(now_ms);
    assert_eq!(hb_count, 56);
    drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);
    assert_eq!(heartbeat_tables.len(), 56);
    for tid in 201..=256u32 {
        assert!(heartbeat_tables.contains(&tid));
    }

    // Confirm durable LSN after Phase A:
    let confirmed_lsn = mux.received_lsn();
    mux.confirm_epoch_durable(confirmed_lsn, 1);
    assert_eq!(mux.durable_flush_lsn(), confirmed_lsn);

    // 3. Phase B (78% EvictColdCache): verify single cache eviction (zero thrashing) & credit throttle to 1:
    quota.record_alloc(28_000); // 78%
    let b_wire = wrap_xlog(&PgOutputMessage::Begin { final_lsn: lsn, commit_ts_us: ts_pg, xid }, lsn, ts_pg);
    lsn += 50;
    let out_b = mux.on_copy_data(&b_wire, now_ms).unwrap();
    assert!(matches!(out_b, IngestOutcome::Ingested { action: BackpressureAction::EvictColdCache, .. }));
    let i_wire = make_insert_xlog(1, 999_001, lsn, ts_pg);
    lsn += 50;
    expected_total_rows += 1;
    let out_i = mux.on_copy_data(&i_wire, now_ms).unwrap();
    assert!(matches!(out_i, IngestOutcome::Ingested { action: BackpressureAction::EvictColdCache, .. }));
    let c_wire = wrap_xlog(
        &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn, end_lsn: lsn + 20, commit_ts_us: ts_pg },
        lsn,
        ts_pg,
    );
    lsn += 50;
    xid += 1;
    let out_c = mux.on_copy_data(&c_wire, now_ms).unwrap();
    assert!(matches!(out_c, IngestOutcome::Ingested { action: BackpressureAction::EvictColdCache, .. }));
    assert_eq!(store.evict_calls(), 1, "transition-triggered poll must NOT thrash cache per frame");
    assert_eq!(mux.backpressure().metrics().evicted_bytes, 8192);
    assert_eq!(mux.backpressure().available_credits(), 1);
    drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);

    // 4. Phase C (91% FreezeSourceCredits): XLogData pauses with 0 drops while Keepalive 'k' -> 'r' works!
    quota.record_alloc(13_000); // 91%
    let paused_begin = wrap_xlog(&PgOutputMessage::Begin { final_lsn: lsn, commit_ts_us: ts_pg, xid }, lsn, ts_pg);
    let paused_res = mux.on_copy_data(&paused_begin, now_ms).unwrap();
    assert_eq!(
        paused_res,
        IngestOutcome::BackpressurePaused { action: BackpressureAction::FreezeSourceCredits }
    );
    assert!(mux.backpressure().is_frozen());
    assert_eq!(mux.backpressure().available_credits(), 0);

    let ka_wire = encode_primary_keepalive(&PrimaryKeepalive {
        wal_end: lsn + 1000,
        server_ts_us: ts_pg + 5_000,
        reply_requested: true,
    });
    match mux.on_copy_data(&ka_wire, now_ms).unwrap() {
        IngestOutcome::Keepalive { status_reply: Some(raw_r), action } => {
            assert_eq!(action, BackpressureAction::FreezeSourceCredits);
            let status = decode_standby_status_update(&raw_r).unwrap();
            assert_eq!(status.flush_lsn, confirmed_lsn);
            assert_eq!(status.apply_lsn, confirmed_lsn);
        }
        other => panic!("expected Keepalive with status_reply under freeze, got {other:?}"),
    }

    // 5. Phase D (60% Normal resumed): replay paused frame + remaining 56 cold tables (201..=256):
    quota.record_dealloc(31_000); // 60%
    assert!(matches!(
        mux.on_copy_data(&paused_begin, now_ms).unwrap(),
        IngestOutcome::Ingested { action: BackpressureAction::Normal, .. }
    ));
    let paused_ins = make_insert_xlog(201, 201_000, lsn + 50, ts_pg);
    let paused_com = wrap_xlog(
        &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn + 100, end_lsn: lsn + 120, commit_ts_us: ts_pg },
        lsn + 100,
        ts_pg,
    );
    lsn += 150;
    xid += 1;
    expected_total_rows += 1;
    assert!(matches!(mux.on_copy_data(&paused_ins, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
    assert!(matches!(mux.on_copy_data(&paused_com, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
    drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);

    for table_id in 202..=256u32 {
        let bw = wrap_xlog(&PgOutputMessage::Begin { final_lsn: lsn, commit_ts_us: ts_pg, xid }, lsn, ts_pg);
        lsn += 50;
        let iw = make_insert_xlog(table_id, (table_id as i64) * 100, lsn, ts_pg);
        lsn += 50;
        let cw = wrap_xlog(
            &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn, end_lsn: lsn + 20, commit_ts_us: ts_pg },
            lsn,
            ts_pg,
        );
        lsn += 50;
        xid += 1;
        expected_total_rows += 1;
        assert!(matches!(mux.on_copy_data(&bw, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
        assert!(matches!(mux.on_copy_data(&iw, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
        assert!(matches!(mux.on_copy_data(&cw, now_ms).unwrap(), IngestOutcome::Ingested { .. }));
        drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);
    }

    assert_eq!(seen_data_tables.len(), 256, "all 256 tables must deliver data frames");

    // 6. Push EpochBarrier via push_control_frame and verify EpochIronLedger conservation:
    let dummy_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 0, 0, 1, ts_pg, 1),
        dummy_schema,
    );
    assert!(mux.push_control_frame(barrier));
    drain_and_verify(&mux, &mut rt, &mut ring_rx, &mut seen_data_tables, &mut heartbeat_tables);

    assert_eq!(rt.sealed_ledgers().len(), 1);
    let ledger = &rt.sealed_ledgers()[0];
    ledger.verify().unwrap();
    assert_eq!(ledger.source_rows, expected_total_rows);
    assert_eq!(ledger.sink_committed_rows, expected_total_rows);
    assert_eq!(ledger.aux_dlq_rows, 0);
    assert_eq!(ledger.filtered_rows, 0);
}

#[test]
fn confirm_epoch_durable_respects_open_dblog_window_and_pending_frames() {
    let quota = Arc::new(AtomicQuotaTracker::new(100_000));
    let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 4);
    let (ring_tx, mut ring_rx) = create_spsc_ring(2);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);

    let (rel, schema) = archetype_relation(1);
    let cfg = DbLogConfig {
        pipeline_id: 1, table_id: 1, vnode_id: 0, schema_ver: 1, epoch_id: 1,
        pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 1024,
        initial_chunk_rows: 64, target_chunk_bytes: 65_536, target_chunk_delta_ts: 1_000,
    };
    let dblog = DbLogWatermarkMachine::new(cfg, schema).unwrap();
    mux.register_table(
        TableRegistration {
            table_id: 1,
            namespace: rel.namespace.clone(),
            name: rel.name.clone(),
            rel_id: Some(rel.rel_id),
            bridge: PgWalDbLogBridge::new(dblog),
        },
        0,
    )
    .unwrap();

    // Open a DBLog [LW, HW] chunk window on table 1: confirmed_lsn == 0.
    let spec = mux.table(1).unwrap().dblog().plan_next_chunk(None, true);
    mux.table_mut(1).unwrap().dblog_mut().register_chunk(spec).unwrap();
    let rel_wire = wrap_xlog(&PgOutputMessage::Relation(rel), 500, 1_000);
    mux.on_copy_data(&rel_wire, 0).unwrap();
    assert_eq!(mux.received_lsn(), 500);

    // Must NOT advance durable_flush_lsn past open DBLog window floor (0):
    mux.confirm_epoch_durable(mux.received_lsn(), 2);
    assert_eq!(mux.durable_flush_lsn(), 0);
    assert!(ring_rx.try_pop().is_none());
}
