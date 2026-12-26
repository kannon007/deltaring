//! Cross-Layer P0 Killer Regression Tests (`deltaring-plan` + `deltaring-state` + `deltaring-ring` + `deltaring-connector` / `deltaring-connectors` / `deltaring-gateway`).
//!
//! - **Killer Test 1 (`P0-1` + `P1-1` + `P1-5`)**: Full dual-mode pipeline
//!   `StreamJoinCartridge` (on real `FjallStateStore`, with `right_value_types`)
//!   -> `CausalVwapCartridge` -> `EventTimeWindowCartridge`
//!   across multiple VNodes spanning distinct `0..32` snapshot groups over `40` epochs (`batch=64`),
//!   with mid-epoch `kill -9` (`E=5`), torn Mode-B commit (`E=12`), wrap-around (`E=36`),
//!   and double-crash during recovery (`recover_and_catch_up` called twice consecutively).
//!   Verifies 100% byte-for-byte Parquet, ledger, Mode-A, and Mode-B equivalence vs uninterrupted run.
//! - **Killer Test 2 (`P0-2`)**: `PgWalDbLogBridge` (`REPLICA IDENTITY DEFAULT` with DBLog chunk
//!   backfill followed by non-PK `UPDATE`, PK-changing `UPDATE`, and key-only `DELETE`)
//!   -> `PkDeduplicateUpsertCartridge` -> `CausalVwapCartridge`.
//!   Verifies true `(-1 old_backfilled_row, +1 new_row)` retraction (NOT self-cancelling `0`),
//!   exact VWAP progression, and balanced `EpochIronLedger` with exact `numeric_checksum`.

use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connectors::{
    encode_table_dblog_watermark, DbLogConfig, DbLogWatermarkMachine, OldTuple, PgColumn,
    PgOutputMessage, PgRelation, PgWalDbLogBridge, TupleField, WatermarkBound,
    DBLOG_WATERMARK_PREFIX,
};
use deltaring_core::{frame_flags, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::{
    EventTimeWindowCartridge, EventTimeWindowConfig, PkDeduplicateUpsertCartridge,
    PkDeduplicateUpsertConfig, StreamJoinCartridge, StreamJoinConfig, WindowAggKind, WindowKind,
};
use deltaring_ring::{CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime};
use deltaring_state::{FjallStateStore, ScopedTempDir, StaggeredStateShardMap, StateStore, SNAPSHOT_GROUPS};

const VNODES: [u16; 4] = [1, 7, 19, 33];
const PIPELINE_ID: u32 = 77;
const TOTAL_EPOCHS: u64 = 40;

fn build_dual_mode_runtime(fjall: Arc<FjallStateStore>) -> DeterministicRingRuntime {
    let sj_cfg = StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec![
            "item_id".into(),
            "sku".into(),
            "qty".into(),
            "unit_price".into(),
        ],
        right_value_types: vec![
            "Int64".into(),
            "Utf8View".into(),
            "Float64".into(),
            "Float64".into(),
        ],
        output_prefix: "right_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    };
    let win_cfg = EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "right_unit_price".into(),
        window_type: WindowKind::Tumbling { size: 1_000 },
        aggregations: vec![
            WindowAggKind::Sum,
            WindowAggKind::Count,
            WindowAggKind::Min,
            WindowAggKind::Max,
        ],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![
            Box::new(StreamJoinCartridge::new(sj_cfg).expect("stream_join")),
            Box::new(CausalVwapCartridge::new()),
            Box::new(EventTimeWindowCartridge::new(win_cfg).expect("event_time_window")),
        ],
        Some("sum".into()),
    );
    rt.state_shards = StaggeredStateShardMap::with_mode_b(fjall);
    rt
}

fn build_order_frame(
    vnode_id: u16,
    epoch_id: u64,
    wm_ts: i64,
    rows: &[(i64, &'static str, i64, f64, f64, i32)],
) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| Some(r.0)).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| Some(r.1)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| Some(r.2)).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
        ],
    )
    .expect("order rb");
    let env = FrameEnvelope::new_data(PIPELINE_ID, 1, vnode_id, epoch_id, wm_ts, 1, rows.len() as u32);
    let weights = ScalarBuffer::from(rows.iter().map(|r| r.5).collect::<Vec<_>>());
    DeltaBatch::try_new(env, rb, None, Some(weights)).expect("order qb")
}

fn build_item_frame(
    vnode_id: u16,
    epoch_id: u64,
    wm_ts: i64,
    rows: &[(i64, i64, String, f64, f64, i32)],
) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("sku", DataType::Utf8View, true),
        Field::new("qty", DataType::Float64, false),
        Field::new("unit_price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| Some(r.0)).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| Some(r.1)).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| Some(r.2.as_str())).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
        ],
    )
    .expect("item rb");
    let env = FrameEnvelope::new_data(PIPELINE_ID, 2, vnode_id, epoch_id, wm_ts, 1, rows.len() as u32);
    let weights = ScalarBuffer::from(rows.iter().map(|r| r.5).collect::<Vec<_>>());
    DeltaBatch::try_new(env, rb, None, Some(weights)).expect("item qb")
}

fn build_broadcast_watermark(epoch_id: u64, wm_ts: i64) -> DeltaBatch {
    let mut env = FrameEnvelope::new_control(
        FrameKind::WatermarkHeartbeat,
        PIPELINE_ID,
        0,
        0,
        epoch_id,
        wm_ts,
        1,
    );
    env.flags = frame_flags::BROADCAST_VNODE;
    DeltaBatch::new_control(env, Arc::new(Schema::empty()))
}

fn build_epoch_barrier(epoch_id: u64, wm_ts: i64) -> DeltaBatch {
    let env = FrameEnvelope::new_control(
        FrameKind::EpochBarrier,
        PIPELINE_ID,
        0,
        0,
        epoch_id,
        wm_ts,
        1,
    );
    DeltaBatch::new_control(env, Arc::new(Schema::empty()))
}

/// Deterministic multi-frame epoch workload (chunked <= 64 rows per frame) across all 4 VNodes.
/// Epoch 1 sends Left Orders BEFORE any Right Items on every VNode (proving `P1-5` pre-right schema).
fn build_epoch_frames(epoch: u64) -> Vec<DeltaBatch> {
    let mut frames = Vec::new();
    let symbols = ["AAPL", "MSFT", "NVDA", "TSLA"];
    let base_ts = (epoch as i64) * 1_000;

    for (v_idx, &vid) in VNODES.iter().enumerate() {
        let sym = symbols[v_idx % symbols.len()];
        let base_ord = (vid as i64) * 100_000 + (epoch as i64) * 100;

        // Frame A: Left orders (always before Right items on epoch 1 -> proves P1-5).
        let mut left_rows = Vec::new();
        for k in 0..4i64 {
            let oid = base_ord + k;
            let ts = base_ts + k * 100;
            let price = 100.0 + (epoch as f64) * 1.5 + (k as f64);
            let vol = 10.0 + (v_idx as f64) * 2.0 + (k as f64);
            left_rows.push((oid, sym, ts, price, vol, 1));
        }
        frames.push(build_order_frame(vid, epoch, base_ts + 200, &left_rows));

        // Frame B: Right items matching current epoch orders (1-to-many: 2 items per order).
        let mut right_rows = Vec::new();
        for k in 0..4i64 {
            let oid = base_ord + k;
            for j in 0..2i64 {
                let item_id = oid * 10 + j;
                let sku = format!("SKU-{vid}-{epoch}-{k}-{j}");
                let qty = 1.0 + (j as f64);
                let up = 20.0 + (epoch as f64) * 0.5 + (k as f64) + (j as f64) * 3.0;
                right_rows.push((oid, item_id, sku, qty, up, 1));
            }
        }
        frames.push(build_item_frame(vid, epoch, base_ts + 400, &right_rows));

        // Frame C: Intra-epoch item update (-1 old, +1 new) & delete (-1) on previous epoch's order.
        if epoch >= 2 {
            let prev_ord = (vid as i64) * 100_000 + ((epoch - 1) as i64) * 100;
            let upd_item = prev_ord * 10;
            let del_item = prev_ord * 10 + 1;
            let mut mut_rows = Vec::new();
            mut_rows.push((
                prev_ord,
                upd_item,
                format!("SKU-{vid}-{}-0-0", epoch - 1),
                1.0,
                20.0 + ((epoch - 1) as f64) * 0.5,
                -1,
            ));
            mut_rows.push((
                prev_ord,
                upd_item,
                format!("SKU-{vid}-{}-0-0-UPD", epoch - 1),
                3.0,
                25.0 + (epoch as f64) * 0.5,
                1,
            ));
            mut_rows.push((
                prev_ord,
                del_item,
                format!("SKU-{vid}-{}-0-1", epoch - 1),
                2.0,
                23.0 + ((epoch - 1) as f64) * 0.5,
                -1,
            ));
            frames.push(build_item_frame(vid, epoch, base_ts + 600, &mut_rows));
        }
    }

    // Periodic BROADCAST_VNODE watermark heartbeat to flush tumbling windows across all VNodes.
    if epoch.is_multiple_of(2) || epoch == TOTAL_EPOCHS {
        frames.push(build_broadcast_watermark(epoch, base_ts + 1_000));
    }

    frames.push(build_epoch_barrier(epoch, base_ts + 1_000));
    frames
}

fn replay_epochs(from_epoch: u64, to_epoch: u64) -> Result<Vec<DeltaBatch>, deltaring_core::CoreError> {
    let mut out = Vec::new();
    for ep in from_epoch..=to_epoch {
        out.extend(build_epoch_frames(ep));
    }
    Ok(out)
}

#[test]
fn killer_1_dual_mode_fjall_40_epochs_multi_crash_and_double_recovery_bit_exact() {
    let ref_root = ScopedTempDir::new("killer_k1_ref");
    let rec_root = ScopedTempDir::new("killer_k1_rec");

    // 1. Uninterrupted 40-epoch reference run.
    let fjall_ref = Arc::new(FjallStateStore::open(ref_root.join("fjall"), 8 * 1024 * 1024).expect("fjall ref"));
    let mut rt_ref = build_dual_mode_runtime(Arc::clone(&fjall_ref));
    let mut coord_ref = CheckpointCoordinator::new(ref_root.join("ckpt"), PIPELINE_ID);
    for ep in 1..=TOTAL_EPOCHS {
        for frame in build_epoch_frames(ep) {
            rt_ref.step_frame(frame).expect("ref step");
        }
        coord_ref
            .commit_epoch(&mut rt_ref, ep, ep.to_le_bytes().to_vec())
            .expect("ref commit");
    }

    // 2. Crash-injected run:
    //    - E=1..=4 normal
    //    - E=5 mid-epoch kill -9 (partial frames, no barrier, no manifest)
    //    - E=5..=11 resumed & committed
    //    - E=12 torn Mode-B commit (EpochBarrier commits Fjall to 12, crash before manifest.json)
    //    - E=12..=35 resumed & committed
    //    - E=36 wrap-around (> 32 groups) crash + DOUBLE-CRASH during recovery
    //      (call recover_and_catch_up twice in a row on same checkpoint dir!)
    //    - E=36..=40 resumed & committed
    let rec_fjall_dir = rec_root.join("fjall");
    let rec_ckpt_dir = rec_root.join("ckpt");

    // Phase A: E=1..=4 commit, then mid-epoch crash at E=5.
    {
        let fjall = Arc::new(FjallStateStore::open(&rec_fjall_dir, 8 * 1024 * 1024).expect("fjall A"));
        let mut rt = build_dual_mode_runtime(Arc::clone(&fjall));
        let mut coord = CheckpointCoordinator::new(&rec_ckpt_dir, PIPELINE_ID);
        for ep in 1..=4 {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("step A");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit A");
        }
        // Mid-epoch kill -9 at E=5: apply first half of frames, drop without barrier/commit.
        let ep5 = build_epoch_frames(5);
        for frame in ep5.into_iter().take(4) {
            rt.step_frame(frame).expect("partial E5");
        }
    }

    // Phase B: Recover from E=4, commit E=5..=11, then torn Mode-B commit at E=12.
    {
        let fjall = Arc::new(FjallStateStore::open(&rec_fjall_dir, 8 * 1024 * 1024).expect("fjall B"));
        let mut rt = build_dual_mode_runtime(Arc::clone(&fjall));
        let mut coord = CheckpointCoordinator::new(&rec_ckpt_dir, PIPELINE_ID);
        let m = coord.recover_and_catch_up(&mut rt, replay_epochs).expect("recover B");
        assert_eq!(m.committed_epoch, 4);

        for ep in 5..=11 {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("step B");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit B");
        }

        // Torn Mode-B commit at E=12: EpochBarrier commits Fjall to 12, crash before manifest.json!
        for frame in build_epoch_frames(12) {
            rt.step_frame(frame).expect("torn E12");
        }
        assert_eq!(fjall.committed_epoch().expect("fjall ep"), 12);
        assert_eq!(coord.manifest().committed_epoch, 11);
    }

    // Phase C: Recover from torn E=12 (manifest at 11), commit E=12..=35, then crash mid-E=36.
    {
        let fjall = Arc::new(FjallStateStore::open(&rec_fjall_dir, 8 * 1024 * 1024).expect("fjall C"));
        let mut rt = build_dual_mode_runtime(Arc::clone(&fjall));
        let mut coord = CheckpointCoordinator::new(&rec_ckpt_dir, PIPELINE_ID);
        let m = coord.recover_and_catch_up(&mut rt, replay_epochs).expect("recover C");
        assert_eq!(m.committed_epoch, 11);

        for ep in 12..=35 {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("step C");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit C");
        }

        // Wrap-around crash at E=36 (> 32 groups): apply partial frames and drop.
        let ep36 = build_epoch_frames(36);
        for frame in ep36.into_iter().take(5) {
            rt.step_frame(frame).expect("partial E36");
        }
    }

    // Phase D1: First recovery at E=36, then CRASH AGAIN during recovery before committing E=36!
    {
        let fjall = Arc::new(FjallStateStore::open(&rec_fjall_dir, 8 * 1024 * 1024).expect("fjall D1"));
        let mut rt = build_dual_mode_runtime(Arc::clone(&fjall));
        let mut coord = CheckpointCoordinator::new(&rec_ckpt_dir, PIPELINE_ID);
        let m = coord.recover_and_catch_up(&mut rt, replay_epochs).expect("recover D1");
        assert_eq!(m.committed_epoch, 35);
        // Simulate immediate second crash before E=36 finishes.
    }

    // Phase D2: Second consecutive recovery on the SAME checkpoint dir & FjallStateStore, then finish E=36..=40!
    let fjall_rec = Arc::new(FjallStateStore::open(&rec_fjall_dir, 8 * 1024 * 1024).expect("fjall D2"));
    let mut rt_rec = build_dual_mode_runtime(Arc::clone(&fjall_rec));
    let mut coord_rec = CheckpointCoordinator::new(&rec_ckpt_dir, PIPELINE_ID);
    let m2 = coord_rec.recover_and_catch_up(&mut rt_rec, replay_epochs).expect("recover D2");
    assert_eq!(m2.committed_epoch, 35);

    for ep in 36..=TOTAL_EPOCHS {
        for frame in build_epoch_frames(ep) {
            rt_rec.step_frame(frame).expect("step D2");
        }
        coord_rec
            .commit_epoch(&mut rt_rec, ep, ep.to_le_bytes().to_vec())
            .expect("commit D2");
    }

    // 3. Assert 100% byte-for-byte equivalence across Parquet, Ledgers, Mode-A, and Mode-B!
    let pq_ref = coord_ref
        .export_all_committed_parquet(rt_ref.committed_batches())
        .expect("pq ref");
    let pq_rec = coord_rec
        .export_all_committed_parquet(rt_rec.committed_batches())
        .expect("pq rec");
    assert_eq!(pq_ref, pq_rec, "committed Parquet bytes must match 100% byte-for-byte");
    assert!(!pq_ref.is_empty());

    assert_eq!(
        rt_ref.sealed_ledgers(), rt_rec.sealed_ledgers(),
        "sealed_ledgers must match 100%"
    );
    assert_eq!(rt_ref.sealed_ledgers().len(), TOTAL_EPOCHS as usize);

    for g in 0..SNAPSHOT_GROUPS {
        let a_ref = rt_ref
            .state_shards
            .freeze_group(g, TOTAL_EPOCHS)
            .to_parquet_bytes()
            .expect("freeze ref");
        let a_rec = rt_rec
            .state_shards
            .freeze_group(g, TOTAL_EPOCHS)
            .to_parquet_bytes()
            .expect("freeze rec");
        assert_eq!(a_ref, a_rec, "Mode-A group {g} must match byte-for-byte");
    }

    assert_eq!(fjall_ref.committed_epoch().expect("ref ep"), TOTAL_EPOCHS);
    assert_eq!(fjall_rec.committed_epoch().expect("rec ep"), TOTAL_EPOCHS);
    for vid in VNODES {
        let b_ref = fjall_ref.prefix_scan(vid, 0, b"").expect("scan ref");
        let b_rec = fjall_rec.prefix_scan(vid, 0, b"").expect("scan rec");
        assert_eq!(b_ref, b_rec, "Mode-B Fjall state for vnode {vid} must match byte-for-byte");
        assert!(!b_ref.is_empty(), "vnode {vid} should hold Mode-B join state");
    }

    drop(rt_ref);
    drop(rt_rec);
    drop(fjall_ref);
    drop(fjall_rec);
}

#[test]
fn killer_2_pg_wal_default_backfill_then_updates_and_deletes_emit_true_retractions() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("price", DataType::Float64, true),
        Field::new("volume", DataType::Float64, true),
    ]));
    let dblog_cfg = DbLogConfig {
        pipeline_id: 88,
        table_id: 1,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: vec!["id".into()],
        min_chunk_rows: 1,
        max_chunk_rows: 1_000,
        initial_chunk_rows: 100,
        target_chunk_bytes: 1_024 * 1_024,
        target_chunk_delta_ts: 1_000_000,
    };
    let dblog = DbLogWatermarkMachine::new(dblog_cfg, Arc::clone(&schema)).expect("dblog");
    let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table("public", "trades");

    let dedup_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec!["symbol".into(), "price".into(), "volume".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![
            Box::new(PkDeduplicateUpsertCartridge::new(dedup_cfg).expect("pk_dedup")),
            Box::new(CausalVwapCartridge::new()),
        ],
        Some("vwap_factor".into()),
    );

    // 1. Relation (REPLICA IDENTITY DEFAULT = b'd') + DBLog chunk 0 snapshot backfill.
    let rel = PgRelation {
        rel_id: 1001,
        namespace: "public".into(),
        name: "trades".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "symbol".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "price".into(), type_oid: 701, atttypmod: -1 },
            PgColumn { flags: 0, name: "volume".into(), type_oid: 701, atttypmod: -1 },
        ],
    };
    for f in bridge.on_pgoutput(PgOutputMessage::Relation(rel)).expect("relation") {
        rt.step_frame(f).expect("step rel");
    }

    let spec = bridge.dblog().plan_next_chunk(None, true);
    bridge.dblog_mut().register_chunk(spec).expect("register chunk");
    let low_wm = encode_table_dblog_watermark(1, 0, WatermarkBound::Low);
    for f in bridge
        .on_pgoutput(PgOutputMessage::Message {
            flags: 0,
            lsn: 100,
            prefix: DBLOG_WATERMARK_PREFIX,
            content: &low_wm,
        })
        .expect("low wm")
    {
        rt.step_frame(f).expect("step low");
    }

    let snap = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
            Arc::new(StringViewArray::from(vec![Some("AAPL"), Some("AAPL"), Some("MSFT")])),
            Arc::new(Float64Array::from(vec![Some(100.0), Some(200.0), Some(300.0)])),
            Arc::new(Float64Array::from(vec![Some(10.0), Some(10.0), Some(5.0)])),
        ],
    )
    .expect("snapshot rb");
    bridge
        .dblog_mut()
        .supply_chunk_snapshot(0, snap, None, true)
        .expect("supply snapshot");

    let high_wm = encode_table_dblog_watermark(1, 0, WatermarkBound::High);
    let backfill_frames = bridge
        .on_pgoutput(PgOutputMessage::Message {
            flags: 0,
            lsn: 200,
            prefix: DBLOG_WATERMARK_PREFIX,
            content: &high_wm,
        })
        .expect("high wm");
    assert!(!backfill_frames.is_empty(), "chunk 0 backfill must emit frames");
    for f in backfill_frames {
        rt.step_frame(f).expect("step backfill");
    }

    // 2. Non-PK UPDATE on backfilled id=1 (old_tuple: None, new_tuple: (1, AAPL, 250, 10)).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 300, commit_ts_us: 10_000, xid: 10 }).expect("b1");
    bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: 1001,
            old_tuple: None,
            new_tuple: vec![
                TupleField::Text(b"1"),
                TupleField::Text(b"AAPL"),
                TupleField::Text(b"250.0"),
                TupleField::Text(b"10.0"),
            ],
        })
        .expect("u1");
    for f in bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 300, end_lsn: 310, commit_ts_us: 10_000 })
        .expect("c1")
    {
        rt.step_frame(f).expect("step u1");
    }

    // 3. PK-changing UPDATE on backfilled id=2 -> 20 (OldTuple::Key(2), new_tuple: (20, AAPL, 400, 10)).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 400, commit_ts_us: 20_000, xid: 11 }).expect("b2");
    bridge
        .on_pgoutput(PgOutputMessage::Update {
            rel_id: 1001,
            old_tuple: Some(OldTuple::Key(vec![
                TupleField::Text(b"2"),
                TupleField::Null,
                TupleField::Null,
                TupleField::Null,
            ])),
            new_tuple: vec![
                TupleField::Text(b"20"),
                TupleField::Text(b"AAPL"),
                TupleField::Text(b"400.0"),
                TupleField::Text(b"10.0"),
            ],
        })
        .expect("u2");
    for f in bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 400, end_lsn: 410, commit_ts_us: 20_000 })
        .expect("c2")
    {
        rt.step_frame(f).expect("step u2");
    }

    // 4. Key-only DELETE on backfilled id=3 (OldTuple::Key(3)).
    bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 500, commit_ts_us: 30_000, xid: 12 }).expect("b3");
    bridge
        .on_pgoutput(PgOutputMessage::Delete {
            rel_id: 1001,
            old_tuple: OldTuple::Key(vec![
                TupleField::Text(b"3"),
                TupleField::Null,
                TupleField::Null,
                TupleField::Null,
            ]),
        })
        .expect("d3");
    for f in bridge
        .on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 500, end_lsn: 510, commit_ts_us: 30_000 })
        .expect("c3")
    {
        rt.step_frame(f).expect("step d3");
    }

    // 5. Seal EpochBarrier(1) and assert exact VWAP progression, ledger conservation, and numeric_checksum.
    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 88, 1, 0, 1, 40_000, 1),
        Arc::new(Schema::empty()),
    );
    rt.step_frame(barrier).expect("barrier");

    assert_eq!(rt.sealed_ledgers().len(), 1);
    let ledger = rt.sealed_ledgers()[0];
    ledger.verify().expect("EpochIronLedger must be 100% balanced");
    assert!(
        ledger.synthesized_rows >= 1,
        "non-PK UPDATE on backfilled row must synthesize (-1 old, +1 new), got synthesized_rows={}",
        ledger.synthesized_rows
    );

    let mut observed: Vec<(String, f64)> = Vec::new();
    for b in rt.committed_batches() {
        let sym_col = b
            .column_by_name("symbol")
            .expect("symbol")
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("StringViewArray");
        let vwap_col = b
            .column_by_name("vwap_factor")
            .expect("vwap_factor")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64Array");
        for r in 0..b.num_rows() {
            observed.push((sym_col.value(r).to_string(), vwap_col.value(r)));
        }
    }

    // Expected exact VWAP trajectory:
    // Backfill:
    //   +1 (1, AAPL, 100, 10) -> AAPL = 100.0
    //   +1 (2, AAPL, 200, 10) -> AAPL = 150.0
    //   +1 (3, MSFT, 300,  5) -> MSFT = 300.0
    // Non-PK UPDATE id=1 (100 -> 250):
    //   -1 (1, AAPL, 100, 10) -> AAPL = 200.0
    //   +1 (1, AAPL, 250, 10) -> AAPL = 225.0
    // PK-changing UPDATE id=2 -> 20 (200 -> 400):
    //   -1 (2, AAPL, 200, 10) -> AAPL = 250.0
    //   +1 (20, AAPL, 400, 10) -> AAPL = 325.0
    // Key-only DELETE id=3:
    //   -1 (3, MSFT, 300, 5)  -> MSFT = 0.0
    let expected: Vec<(&str, f64, i32)> = vec![
        ("AAPL", 100.0, 1),
        ("AAPL", 150.0, 1),
        ("MSFT", 300.0, 1),
        ("AAPL", 200.0, -1),
        ("AAPL", 225.0, 1),
        ("AAPL", 250.0, -1),
        ("AAPL", 325.0, 1),
        ("MSFT", 0.0, -1),
    ];
    assert_eq!(observed.len(), expected.len(), "observed={observed:?}");
    for ((obs_sym, obs_v), (exp_sym, exp_v, _)) in observed.iter().zip(expected.iter()) {
        assert_eq!(obs_sym, exp_sym);
        assert!(
            (obs_v - exp_v).abs() < 1e-9,
            "VWAP mismatch for {obs_sym}: got {obs_v}, expected {exp_v} (all={observed:?})"
        );
    }

    // Independently compute expected numeric_checksum = sum(round(vwap_factor * 1e6) * z_weight)
    let expected_checksum: i128 = expected
        .iter()
        .map(|(_, v, w)| ((*v * 1_000_000.0).round() as i128) * i128::from(*w))
        .sum();
    assert_eq!(
        ledger.numeric_checksum, expected_checksum,
        "numeric_checksum must match exact weighted fixed-point sum"
    );
}
