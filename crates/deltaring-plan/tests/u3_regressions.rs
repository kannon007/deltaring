//! UNIT R-U3 regression tests for `deltaring-plan`:
//! 1. `EventTimeWindowCartridge` in-place `recover_and_catch_up(&mut rt, ...)` identity verification.
//! 2. `EventTimeWindowCartridge` signed extremes (`-1` before `+1` for `Min`/`Max`).
//! 3. Two-table `CausalAsOfJoinCartridge` + zero entity leaks + same-ts `A -> B -> A` quote bounce.
//! 4. Config validation regressions (`OnlineMomentsFaer`, `MultiTableRegexRouter`, `StreamJoin`,
//!    `PkDeduplicateUpsert`, `ScdType2`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::{
    CausalAsOfJoinCartridge, CausalAsOfJoinConfig, EventTimeWindowCartridge, EventTimeWindowConfig,
    MultiTableRegexRouter, MultiTableRegexRouterConfig, OnlineMomentsFaerCartridge,
    OnlineMomentsFaerConfig, PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig,
    RegexRouteRule, ScdType2Cartridge, ScdType2Config, StreamJoinCartridge, StreamJoinConfig,
    UnmatchedRouteAction, WindowAggKind, WindowKind,
};
use deltaring_ring::{CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{ScopedTempDir, VNodeState};

fn make_win_batch(
    epoch_id: u64,
    wm_ts: i64,
    rows: &[(&str, i64, f64, i32)],
) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .expect("win rb");
    let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, wm_ts, 1, rows.len() as u32);
    let weights = ScalarBuffer::from(rows.iter().map(|r| r.3).collect::<Vec<_>>());
    DeltaBatch::try_new(env, rb, None, Some(weights)).expect("win qb")
}

#[test]
fn event_time_window_in_place_recover_and_catch_up_rebuilds_stale_open_cache() {
    let ckpt_dir = ScopedTempDir::new("etw_inplace_recover");
    let cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 1_000 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count, WindowAggKind::Min, WindowAggKind::Max],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(EventTimeWindowCartridge::new(cfg).expect("win"))],
        Some("agg_sum".into()),
    );
    let mut coord = CheckpointCoordinator::new(ckpt_dir.path(), 1);

    // Epoch 1: open window [0, 1000) for AAPL (not yet closed; wm=500), commit checkpoint.
    let e1_data = make_win_batch(1, 500, &[("AAPL", 100, 10.0, 1)]);
    let e1_bar = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 500, 1),
        Arc::new(Schema::empty()),
    );
    rt.step_frame(e1_data.clone()).expect("e1 data");
    rt.step_frame(e1_bar.clone()).expect("e1 bar");
    coord.commit_epoch(&mut rt, 1, 1u64.to_le_bytes().to_vec()).expect("commit e1");

    // Epoch 2 (uncommitted): open window [1000, 2000) for MSFT and close [0, 1000) in RAM, then crash!
    let e2_dirty = make_win_batch(2, 1_500, &[("MSFT", 1_100, 999.0, 1)]);
    rt.step_frame(e2_dirty).expect("uncommitted e2");

    // In-place recovery on the SAME `rt` instance (cartridge still has stale `open_cache` from dirty E2!).
    let m = coord
        .recover_and_catch_up(&mut rt, |from, to| {
            let mut out = Vec::new();
            for ep in from..=to {
                if ep == 1 {
                    out.push(e1_data.clone());
                    out.push(e1_bar.clone());
                }
            }
            Ok(out)
        })
        .expect("in-place recover");
    assert_eq!(m.committed_epoch, 1);

    // Advance watermark to 2_000 in Epoch 2: MUST flush ONLY committed AAPL [0, 1000) with sum=10,
    // NEVER the rolled-back uncommitted MSFT [1000, 2000)!
    let wm = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 1, 1, 0, 2, 2_000, 1),
        Arc::new(Schema::empty()),
    );
    let e2_bar = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 2, 2_000, 1),
        Arc::new(Schema::empty()),
    );
    rt.step_frame(wm).expect("wm");
    rt.step_frame(e2_bar).expect("e2 bar");

    let mut emitted = Vec::new();
    for b in rt.committed_batches() {
        let syms = b.column_by_name("sym").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let sums = b.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..b.num_rows() {
            emitted.push((syms.value(r).to_string(), sums.value(r)));
        }
    }
    assert_eq!(emitted, vec![("AAPL".to_string(), 10.0)]);
}

#[test]
fn event_time_window_signed_extremes_handles_retraction_before_insertion() {
    let cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 1_000 },
        aggregations: vec![WindowAggKind::Count, WindowAggKind::Min, WindowAggKind::Max],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let mut op = EventTimeWindowCartridge::new(cfg).expect("win");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 500, filtered_rows: 0, synthesized_rows: 0 };

    // Out-of-order Z-set: -1 for 5.0 and -1 for 50.0 arrive BEFORE their matching +1s, plus +1 for 10.0 and 20.0.
    let b1 = make_win_batch(1, 500, &[("AAPL", 100, 5.0, -1), ("AAPL", 200, 50.0, -1)]);
    op.process(&mut ctx, b1, &mut state).expect("b1");
    let b2 = make_win_batch(
        1,
        1_000,
        &[("AAPL", 100, 5.0, 1), ("AAPL", 200, 50.0, 1), ("AAPL", 300, 10.0, 1), ("AAPL", 400, 20.0, 1)],
    );
    ctx.watermark_ts = 1_000;
    let out = op.process(&mut ctx, b2, &mut state).expect("b2");
    assert_eq!(out.num_rows(), 1);
    let cnt = out.payload.column_by_name("agg_count").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    let min = out.payload.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    let max = out.payload.column_by_name("agg_max").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(cnt.value(0), 2);
    assert_eq!(min.value(0), 10.0);
    assert_eq!(max.value(0), 20.0);
}

#[test]
fn causal_asof_two_table_zero_entity_leaks_and_same_ts_quote_bounce() {
    let cfg = CausalAsOfJoinConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "q_".into(),
        matched_ts_column: Some("matched_ts".into()),
        max_lookback: None,
        max_history_per_key: 64,
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
    };
    let mut op = CausalAsOfJoinCartridge::new(cfg).expect("asof");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    let left_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("trade_px", DataType::Float64, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("bid", DataType::Float64, false),
    ]));

    let mk_left = |rows: &[(&str, i64, f64)]| {
        let rb = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(StringViewArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, rows.len() as u32), rb, None, None).unwrap()
    };
    let mk_right = |rows: &[(&str, i64, f64, i32)]| {
        let rb = RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(StringViewArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let w = ScalarBuffer::from(rows.iter().map(|r| r.3).collect::<Vec<_>>());
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 2, 0, 1, 100, 1, rows.len() as u32), rb, None, Some(w)).unwrap()
    };

    // 1. Left probe on absent keys (no `bid` column in Left schema!) -> must NOT fail and MUST NOT leak entities.
    let probe0 = op.process(&mut ctx, mk_left(&[("GHOST_1", 100, 50.0), ("GHOST_2", 100, 60.0)]), &mut state).expect("left probe");
    assert_eq!(probe0.num_rows(), 2);
    assert!(probe0.payload.column_by_name("q_bid").unwrap().is_null(0));
    assert_eq!(state.index.active_entities(), 0, "left probes must not allocate symbol entities");

    // 2. Retract absent right key -> must NOT allocate entities.
    op.process(&mut ctx, mk_right(&[("GHOST_3", 100, 10.0, -1)]), &mut state).expect("absent retract");
    assert_eq!(state.index.active_entities(), 0);

    // 3. Same-timestamp quote bounce A(100.0) -> B(101.0) -> A(100.0) at ts=100.
    op.process(
        &mut ctx,
        mk_right(&[("AAPL", 100, 100.0, 1), ("AAPL", 100, 101.0, 1), ("AAPL", 100, 100.0, 1)]),
        &mut state,
    )
    .expect("bounce insert");
    let p_after_bounce = op.process(&mut ctx, mk_left(&[("AAPL", 100, 100.5)]), &mut state).expect("probe bounce");
    let q_bid = p_after_bounce.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(q_bid.value(0), 100.0, "latest quote at ts=100 after A->B->A bounce must be A (100.0)");

    // 4. Retract tail A(100.0) -> reverse cancellation exposes B(101.0)!
    op.process(&mut ctx, mk_right(&[("AAPL", 100, 100.0, -1)]), &mut state).expect("retract tail A");
    let p_after_retract = op.process(&mut ctx, mk_left(&[("AAPL", 100, 100.5)]), &mut state).expect("probe after retract");
    let q_bid2 = p_after_retract.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(q_bid2.value(0), 101.0, "cancelling tail A must reveal B (101.0)");

    // 5. Retract remaining B and first A -> symbol entity AND block entity must BOTH retire (0 active_entities)!
    op.process(&mut ctx, mk_right(&[("AAPL", 100, 101.0, -1), ("AAPL", 100, 100.0, -1)]), &mut state).expect("retract all");
    assert_eq!(state.index.active_entities(), 0, "retiring last quote must retire symbol entity too");
}

#[test]
fn config_validation_rejects_duplicate_outputs_oversized_bloom_and_bad_columns() {
    // OnlineMomentsFaer duplicate output columns
    let dup_moments = OnlineMomentsFaerConfig {
        key_column: "sym".into(),
        target_column: "px".into(),
        feature_columns: vec![],
        rolling_window: 16,
        ridge_lambda: 1e-4,
        mean_column: "same".into(),
        variance_column: "same".into(),
        z_score_column: "z".into(),
        prediction_column: "p".into(),
    };
    assert!(OnlineMomentsFaerCartridge::new(dup_moments).is_err());

    // MultiTableRegexRouter route_id_column == route_column
    let dup_router = MultiTableRegexRouterConfig {
        table_catalog: BTreeMap::new(),
        table_name_column: Some("tbl".into()),
        routes: vec![RegexRouteRule { pattern: "^a".into(), route_name: "a".into(), target_pipeline_id: 1 }],
        unmatched_action: UnmatchedRouteAction::Drop,
        route_column: "_route".into(),
        route_id_column: Some("_route".into()),
    };
    assert!(MultiTableRegexRouter::new(dup_router).is_err());

    // StreamJoin bloom_bits_per_vnode > 16_777_216
    let big_bloom = StreamJoinConfig {
        key_columns: vec!["k".into()],
        left_pk_columns: vec!["k".into()],
        right_pk_columns: vec!["rk".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["v".into()],
        right_value_types: vec![],
        output_prefix: "r_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_777_217,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    };
    assert!(StreamJoinCartridge::new(big_bloom).is_err());

    // PkDeduplicateUpsert blank/duplicate value_columns
    let bad_pk = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec!["v".into(), "v".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    assert!(PkDeduplicateUpsertCartridge::new(bad_pk).is_err());
    let blank_pk = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec!["  ".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    assert!(PkDeduplicateUpsertCartridge::new(blank_pk).is_err());

    // ScdType2 blank/duplicate tracked_columns
    let bad_scd = ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec!["s".into(), "s".into()],
        valid_from_column: "vf".into(),
        valid_to_column: "vt".into(),
        is_current_column: "cur".into(),
    };
    assert!(ScdType2Cartridge::new(bad_scd).is_err());
    let blank_scd = ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec!["".into()],
        valid_from_column: "vf".into(),
        valid_to_column: "vt".into(),
        is_current_column: "cur".into(),
    };
    assert!(ScdType2Cartridge::new(blank_scd).is_err());
}
