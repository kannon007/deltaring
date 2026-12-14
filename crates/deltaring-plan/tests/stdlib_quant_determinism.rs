//! Comprehensive unit, E2E, Four Iron Ledgers, and `batch=64` vs `batch=16,384`
//! bit-exact determinism tests for all 4 T1.4 Stream-Batch & Quant Stateful Operators.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{EpochIronLedger, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::{
    encode_topology, CausalAsOfJoinConfig, EventTimeWindowConfig, MultiTableRegexRouterConfig,
    OnlineMomentsFaerConfig, OperatorNode, PipelineAssembler, PipelineTopology, PlanError,
    RegexRouteRule, UnmatchedRouteAction, WindowAggKind, WindowKind,
};
use deltaring_ring::slice_into_deltaring_frames;

fn make_node(node_id: u32, kind: &str, config: Vec<u8>) -> OperatorNode {
    OperatorNode {
        node_id,
        operator_kind: kind.to_string(),
        contract: None,
        config_payload: config,
        wasm_module: None,
    }
}

fn single_op_wire(kind: &str, config: Vec<u8>) -> Vec<u8> {
    encode_topology(&PipelineTopology {
        pipeline_id: 400,
        name: format!("test_{kind}"),
        schema_version: 1,
        nodes: vec![make_node(1, kind, config)],
        edges: vec![],
    })
}

enum StepInput<'a> {
    Data {
        table_id: u32,
        batch: &'a RecordBatch,
        weights: Option<&'a [i32]>,
        watermark_ts: i64,
    },
    Watermark {
        watermark_ts: i64,
    },
}

fn run_dual_mode(
    wire: &[u8],
    steps: &[StepInput<'_>],
    chunk_rows: usize,
    checksum_col: Option<&str>,
) -> (Vec<u8>, Vec<RecordBatch>, EpochIronLedger, usize) {
    let assembler = PipelineAssembler::with_builtins();
    let mut rt = assembler
        .decode_and_assemble(wire)
        .expect("decode and assemble")
        .into_runtime(None, checksum_col.map(str::to_string));

    let mut seq = 1u64;
    let mut last_schema = None;
    for step in steps {
        match *step {
            StepInput::Data {
                table_id,
                batch,
                weights,
                watermark_ts,
            } => {
                last_schema = Some(batch.schema());
                let env = FrameEnvelope::new_data(
                    400,
                    table_id,
                    0,
                    seq,
                    watermark_ts,
                    1,
                    batch.num_rows() as u32,
                );
                let frames =
                    slice_into_deltaring_frames(env, batch, weights, chunk_rows).expect("slice");
                for f in frames {
                    rt.step_frame(f).expect("step data frame");
                    seq += 1;
                }
            }
            StepInput::Watermark { watermark_ts } => {
                let hb = DeltaBatch::new_control(
                    FrameEnvelope::new_control(
                        FrameKind::WatermarkHeartbeat,
                        400,
                        0,
                        0,
                        1,
                        watermark_ts,
                        1,
                    ),
                    last_schema.clone().expect("schema"),
                );
                rt.step_frame(hb).expect("step watermark heartbeat");
            }
        }
    }

    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 400, 0, 0, 1, i64::MIN, 1),
        last_schema.expect("at least one data frame"),
    );
    rt.step_frame(barrier).expect("epoch barrier verifies ledger");

    let pq = rt.export_committed_parquet().expect("parquet export");
    let dlq_rows: usize = rt.aux_dlq_batches().iter().map(RecordBatch::num_rows).sum();
    (pq, rt.committed_batches().to_vec(), rt.sealed_ledgers()[0], dlq_rows)
}

#[test]
fn assembler_registers_all_quant_builtins_and_rejects_invalid_configs() {
    let assembler = PipelineAssembler::with_builtins();

    let asof_cfg = serde_json::to_vec(&CausalAsOfJoinConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "right_".into(),
        matched_ts_column: Some("matched_ts".into()),
        max_lookback: Some(1_000),
        max_history_per_key: 4096,
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
    })
    .unwrap();
    let win_cfg = serde_json::to_vec(&EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "price".into(),
        window_type: WindowKind::Tumbling { size: 100 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    })
    .unwrap();
    let moments_cfg = serde_json::to_vec(&OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "ret".into(),
        feature_columns: vec!["f1".into(), "f2".into()],
        rolling_window: 32,
        ridge_lambda: 1e-4,
        mean_column: "online_mean".into(),
        variance_column: "online_variance".into(),
        z_score_column: "online_z_score".into(),
        prediction_column: "ridge_prediction".into(),
    })
    .unwrap();
    let router_cfg = serde_json::to_vec(&MultiTableRegexRouterConfig {
        table_catalog: BTreeMap::from([(1, "orders_us".into())]),
        table_name_column: None,
        routes: vec![RegexRouteRule {
            pattern: "^orders_.*$".into(),
            route_name: "orders".into(),
            target_pipeline_id: 10,
        }],
        unmatched_action: UnmatchedRouteAction::Drop,
        route_column: "_route_name".into(),
        route_id_column: Some("_route_id".into()),
    })
    .unwrap();

    for (kind, cfg) in [
        ("causal_asof_join", asof_cfg.clone()),
        ("asof_join", asof_cfg),
        ("event_time_window", win_cfg.clone()),
        ("event_time_window_agg", win_cfg),
        ("online_moments_faer", moments_cfg.clone()),
        ("online_moments", moments_cfg),
        ("multi_table_regex_router", router_cfg.clone()),
        ("regex_router", router_cfg),
    ] {
        let wire = single_op_wire(kind, cfg);
        let assembled = assembler
            .decode_and_assemble(&wire)
            .unwrap_or_else(|e| panic!("failed to assemble {kind}: {e}"));
        assert_eq!(assembled.operators.len(), 1);
    }

    // Invalid configs must fail with PlanError::InvalidConfig.
    let bad_cases: [(&str, &[u8]); 6] = [
        // Missing right_table_id and side_column
        (
            "causal_asof_join",
            br#"{"key_columns":["s"],"timestamp_column":"ts","right_value_columns":["bid"]}"#,
        ),
        // Unknown JSON field
        (
            "causal_asof_join",
            br#"{"key_columns":["s"],"timestamp_column":"ts","right_value_columns":["bid"],"right_table_id":2,"extra":1}"#,
        ),
        // Sliding window with slide > size
        (
            "event_time_window",
            br#"{"key_columns":["s"],"timestamp_column":"ts","value_column":"v","window_type":{"Sliding":{"size":10,"slide":20}},"aggregations":["Sum"]}"#,
        ),
        // Sliding window fan-out > 1024
        (
            "event_time_window",
            br#"{"key_columns":["s"],"timestamp_column":"ts","value_column":"v","window_type":{"Sliding":{"size":5000,"slide":1}},"aggregations":["Sum"]}"#,
        ),
        // Ridge lambda < 1e-8
        (
            "online_moments_faer",
            br#"{"key_column":"s","target_column":"y","ridge_lambda":1e-12}"#,
        ),
        // Invalid regex pattern
        (
            "multi_table_regex_router",
            br#"{"routes":[{"pattern":"[unclosed","route_name":"bad"}]}"#,
        ),
    ];

    for (kind, payload) in bad_cases {
        let wire = single_op_wire(kind, payload.to_vec());
        assert!(
            matches!(
                assembler.decode_and_assemble(&wire),
                Err(PlanError::InvalidConfig { .. })
            ),
            "expected InvalidConfig for {kind} with payload {}",
            String::from_utf8_lossy(payload)
        );
    }
}

#[test]
fn causal_asof_join_future_poison_guard_lookback_and_dual_mode_determinism() {
    let cfg = CausalAsOfJoinConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "quote_".into(),
        matched_ts_column: Some("quote_ts".into()),
        max_lookback: Some(50),
        max_history_per_key: 4096,
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
    };
    let wire = single_op_wire("causal_asof_join", serde_json::to_vec(&cfg).unwrap());

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("side", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("trade_px", DataType::Float64, true),
        Field::new("bid", DataType::Float64, true),
    ]));

    // Build dataset with:
    // 1) Pre-ingested FUTURE-TIMESTAMP POISON right quotes (t_right = t_left + 1 and +10_000, bid = 999_999.0)
    // 2) Valid historical quotes (t_right <= t_left)
    // 3) Stale quotes exceeding max_lookback=50
    // 4) Dirty rows (NaN right bid & NULL symbol) -> must route to Aux DLQ
    let mut syms: Vec<Option<&str>> = Vec::new();
    let mut sides: Vec<&str> = Vec::new();
    let mut tss: Vec<i64> = Vec::new();
    let mut trade_pxs: Vec<Option<f64>> = Vec::new();
    let mut bids: Vec<Option<f64>> = Vec::new();

    // Poison future quotes ingested FIRST (strictly > max trade ts, plus a dedicated POISON_ONLY
    // key whose only quotes are at t=101 and t=10_100 while its trade is at t=100)!
    let max_trade_ts = 100 + 160 * 100 + 90;
    for sym in ["AAPL", "NVDA"] {
        for future_t in [max_trade_ts + 1, max_trade_ts + 10_000] {
            syms.push(Some(sym));
            sides.push("R");
            tss.push(future_t);
            trade_pxs.push(None);
            bids.push(Some(999_999.0));
        }
    }
    for future_t in [101i64, 10_100] {
        syms.push(Some("POISON_ONLY"));
        sides.push("R");
        tss.push(future_t);
        trade_pxs.push(None);
        bids.push(Some(999_999.0));
    }
    syms.push(Some("POISON_ONLY"));
    sides.push("L");
    tss.push(100);
    trade_pxs.push(Some(100.0));
    bids.push(None);

    // Legitimate quotes & trades interleaved across 300+ rows so batch=64 splits mid-stream.
    for i in 0..160i64 {
        let sym = if i % 2 == 0 { "AAPL" } else { "NVDA" };
        let base_t = 100 + i * 100;
        // Quote at base_t - 10 (within lookback=50 for trade at base_t)
        syms.push(Some(sym));
        sides.push("R");
        tss.push(base_t - 10);
        trade_pxs.push(None);
        bids.push(Some(100.0 + i as f64));

        // Trade at base_t -> must match base_t - 10 (NEVER future_t = base_t + 1!)
        syms.push(Some(sym));
        sides.push("L");
        tss.push(base_t);
        trade_pxs.push(Some(100.5 + i as f64));
        bids.push(None);

        // Stale trade at base_t + 90 -> delta = 100 > max_lookback=50 -> must be NULL!
        if i % 10 == 0 {
            syms.push(Some(sym));
            sides.push("L");
            tss.push(base_t + 90);
            trade_pxs.push(Some(101.0));
            bids.push(None);
        }

        // Dirty rows: NaN bid on right row and NULL key on left row
        if i % 37 == 0 {
            syms.push(Some(sym));
            sides.push("R");
            tss.push(base_t - 5);
            trade_pxs.push(None);
            bids.push(Some(f64::NAN));

            syms.push(None);
            sides.push("L");
            tss.push(base_t);
            trade_pxs.push(Some(50.0));
            bids.push(None);
        }
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(StringViewArray::from(sides)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(Float64Array::from(trade_pxs)),
            Arc::new(Float64Array::from(bids)),
        ],
    )
    .unwrap();

    let steps = [StepInput::Data {
        table_id: 1,
        batch: &batch,
        weights: None,
        watermark_ts: 1_000_000,
    }];

    let (pq_stream, batches_stream, ledger_stream, dlq_stream) =
        run_dual_mode(&wire, &steps, 64, Some("quote_bid"));
    let (pq_batch, _, ledger_batch, dlq_batch) =
        run_dual_mode(&wire, &steps, 16_384, Some("quote_bid"));

    assert_eq!(pq_stream, pq_batch, "AS OF JOIN must be bit-exact across batch sizes");
    assert_eq!(ledger_stream, ledger_batch);
    assert_eq!(dlq_stream, dlq_batch);
    assert!(dlq_stream > 0, "expected dirty rows routed to Aux DLQ");
    assert!(ledger_stream.is_balanced(), "AS OF JOIN ledger must balance: {ledger_stream:?}");

    // MISTAKE-002 Poison Guard: verify ZERO future timestamps and ZERO 999_999.0 poison values leaked!
    let mut matched_count = 0usize;
    let mut unmatched_count = 0usize;
    for b in &batches_stream {
        let t_left = b.column_by_name("ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let q_bid = b.column_by_name("quote_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let q_ts = b.column_by_name("quote_ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..b.num_rows() {
            if q_ts.is_null(r) {
                assert!(q_bid.is_null(r));
                unmatched_count += 1;
            } else {
                let tr = q_ts.value(r);
                let tl = t_left.value(r);
                assert!(tr <= tl, "CAUSALITY VIOLATION: t_right={tr} > t_left={tl}");
                assert!(tl - tr <= 50, "max_lookback violated: delta={}", tl - tr);
                assert!(
                    (q_bid.value(r) - 999_999.0).abs() > 1.0,
                    "POISON VALUE LEAKED at t_left={tl}"
                );
                matched_count += 1;
            }
        }
    }
    assert!(matched_count >= 160, "expected >= 160 matched trades");
    assert!(unmatched_count > 0, "expected stale trades rejected by max_lookback");
}

#[test]
fn event_time_window_tumbling_sliding_heartbeat_and_dual_mode_determinism() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));

    // Include negative timestamps, Z-weight retraction, and dirty NaN row.
    let mut syms: Vec<Option<&str>> = Vec::new();
    let mut tss: Vec<i64> = Vec::new();
    let mut prices: Vec<f64> = Vec::new();
    let mut weights: Vec<i32> = Vec::new();

    // Window [-10, 0): AAPL has -10 (10.0) and -5 (20.0) => sum=30, count=2, min=10, max=20, avg=15
    syms.extend([Some("AAPL"), Some("AAPL")]);
    tss.extend([-10, -5]);
    prices.extend([10.0, 20.0]);
    weights.extend([1, 1]);

    // Window [0, 10): AAPL has 1 (100.0), 2 (200.0), retraction of 200.0 (-1), and 5 (300.0)
    // Net: sum=400, count=2, min=100, max=300, avg=200
    syms.extend([Some("AAPL"), Some("AAPL"), Some("AAPL"), Some("AAPL")]);
    tss.extend([1, 2, 2, 5]);
    prices.extend([100.0, 200.0, 200.0, 300.0]);
    weights.extend([1, 1, -1, 1]);

    // Add 150 more events across windows [10, 100) + dirty rows to span multiple batch=64 chunks.
    for i in 0..150i64 {
        let sym = if i % 2 == 0 { "AAPL" } else { "MSFT" };
        syms.push(Some(sym));
        tss.push(10 + (i % 90));
        prices.push(if i % 41 == 0 { f64::NAN } else { 10.0 + (i % 17) as f64 });
        weights.push(1);
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(Float64Array::from(prices)),
        ],
    )
    .unwrap();

    // 1) Tumbling window size=10, flushed ONLY via WatermarkHeartbeat (data watermark = i64::MIN).
    let tumbling_cfg = EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "price".into(),
        window_type: WindowKind::Tumbling { size: 10 },
        aggregations: vec![
            WindowAggKind::Sum,
            WindowAggKind::Count,
            WindowAggKind::Min,
            WindowAggKind::Max,
            WindowAggKind::Avg,
        ],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let wire_tumble = single_op_wire("event_time_window", serde_json::to_vec(&tumbling_cfg).unwrap());
    let steps = [
        StepInput::Data {
            table_id: 1,
            batch: &batch,
            weights: Some(&weights),
            watermark_ts: i64::MIN,
        },
        // Advance watermark via WatermarkHeartbeat to flush all windows <= 200!
        StepInput::Watermark { watermark_ts: 200 },
    ];

    let (pq64, batches64, ledger64, dlq64) =
        run_dual_mode(&wire_tumble, &steps, 64, Some("agg_sum"));
    let (pq16k, _, ledger16k, dlq16k) =
        run_dual_mode(&wire_tumble, &steps, 16_384, Some("agg_sum"));

    assert_eq!(pq64, pq16k, "Tumbling window Parquet must be bit-exact");
    assert_eq!(ledger64, ledger16k);
    assert_eq!(dlq64, dlq16k);
    assert!(dlq64 > 0);
    assert!(ledger64.is_balanced(), "tumbling window ledger must balance: {ledger64:?}");
    let actual_committed: u64 = batches64.iter().map(|b| b.num_rows() as u64).sum();
    assert_eq!(
        ledger64.sink_committed_rows, actual_committed,
        "sink_committed_rows must equal true physical rows emitted by WatermarkHeartbeat"
    );
    assert!(ledger64.sink_committed_rows > 0 && ledger64.synthesized_rows > 0);

    // Check exact aggregates for [-10, 0) and [0, 10) on AAPL.
    let mut found_neg = false;
    let mut found_zero = false;
    for b in &batches64 {
        let sym = b.column_by_name("symbol").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let ws = b.column_by_name("window_start").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let we = b.column_by_name("window_end").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let sum = b.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let cnt = b.column_by_name("agg_count").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let min = b.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let max = b.column_by_name("agg_max").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let avg = b.column_by_name("agg_avg").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..b.num_rows() {
            if sym.value(r) == "AAPL" && ws.value(r) == -10 && we.value(r) == 0 {
                assert_eq!(cnt.value(r), 2);
                assert!((sum.value(r) - 30.0).abs() < 1e-9);
                assert!((min.value(r) - 10.0).abs() < 1e-9);
                assert!((max.value(r) - 20.0).abs() < 1e-9);
                assert!((avg.value(r) - 15.0).abs() < 1e-9);
                found_neg = true;
            }
            if sym.value(r) == "AAPL" && ws.value(r) == 0 && we.value(r) == 10 {
                assert_eq!(cnt.value(r), 2);
                assert!((sum.value(r) - 400.0).abs() < 1e-9);
                assert!((min.value(r) - 100.0).abs() < 1e-9);
                assert!((max.value(r) - 300.0).abs() < 1e-9);
                assert!((avg.value(r) - 200.0).abs() < 1e-9);
                found_zero = true;
            }
        }
    }
    assert!(found_neg && found_zero, "expected exact [-10,0) and [0,10) windows");

    // 2) Sliding window size=20, slide=10 with mid-stream watermark on Data + final WatermarkHeartbeat.
    let sliding_cfg = EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "price".into(),
        window_type: WindowKind::Sliding { size: 20, slide: 10 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let wire_slide = single_op_wire("event_time_window", serde_json::to_vec(&sliding_cfg).unwrap());
    let (spq64, _, sledger64, sdlq64) = run_dual_mode(&wire_slide, &steps, 64, Some("agg_sum"));
    let (spq16k, _, sledger16k, sdlq16k) =
        run_dual_mode(&wire_slide, &steps, 16_384, Some("agg_sum"));
    assert_eq!(spq64, spq16k, "Sliding window Parquet must be bit-exact");
    assert_eq!(sledger64, sledger16k);
    assert_eq!(sdlq64, sdlq16k);
}

#[test]
fn online_moments_faer_welford_retraction_singular_ridge_and_dual_mode_determinism() {
    let cfg = OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "y".into(),
        feature_columns: vec!["x1".into(), "x2".into()],
        rolling_window: 16,
        ridge_lambda: 1e-6,
        mean_column: "online_mean".into(),
        variance_column: "online_variance".into(),
        z_score_column: "online_z_score".into(),
        prediction_column: "ridge_prediction".into(),
    };
    let wire = single_op_wire("online_moments_faer", serde_json::to_vec(&cfg).unwrap());

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("y", DataType::Float64, false),
        Field::new("x1", DataType::Float64, false),
        Field::new("x2", DataType::Float64, false),
    ]));

    let mut syms: Vec<Option<&str>> = Vec::new();
    let mut ys: Vec<f64> = Vec::new();
    let mut x1s: Vec<f64> = Vec::new();
    let mut x2s: Vec<f64> = Vec::new();
    let mut weights: Vec<i32> = Vec::new();

    // Test 1: Welford +1 then -1 retraction back to W=0 (must NOT produce NaN!)
    syms.extend([Some("RETRACT"), Some("RETRACT")]);
    ys.extend([42.0, 42.0]);
    x1s.extend([1.0, 1.0]);
    x2s.extend([1.0, 1.0]);
    weights.extend([1, -1]);

    // Test 2: Rank-deficient / collinear features (x2 == 2 * x1) and all-zero rows -> Ridge must stay finite!
    for i in 0..200usize {
        if i % 43 == 0 {
            // Dirty NaN feature -> routes to Aux DLQ without corrupting state
            syms.push(Some("COLLINEAR"));
            ys.push(10.0);
            x1s.push(f64::NAN);
            x2s.push(0.0);
            weights.push(1);
            continue;
        }
        let sym = match i % 3 {
            0 => "COLLINEAR",
            1 => "ZEROS",
            _ => "ALPHA",
        };
        syms.push(Some(sym));
        if sym == "ZEROS" {
            ys.push(5.0 + (i % 7) as f64);
            x1s.push(0.0);
            x2s.push(0.0);
        } else if sym == "COLLINEAR" {
            let x = (i % 19) as f64;
            ys.push(3.0 * x + 1.0);
            x1s.push(x);
            x2s.push(2.0 * x);
        } else {
            let a = (i % 13) as f64;
            let b = ((i * 7) % 11) as f64;
            ys.push(2.0 * a - 0.5 * b);
            x1s.push(a);
            x2s.push(b);
        }
        weights.push(1);
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Float64Array::from(ys)),
            Arc::new(Float64Array::from(x1s)),
            Arc::new(Float64Array::from(x2s)),
        ],
    )
    .unwrap();

    let steps = [StepInput::Data {
        table_id: 1,
        batch: &batch,
        weights: Some(&weights),
        watermark_ts: 1000,
    }];

    let (pq64, batches64, ledger64, dlq64) =
        run_dual_mode(&wire, &steps, 64, Some("ridge_prediction"));
    let (pq16k, _, ledger16k, dlq16k) =
        run_dual_mode(&wire, &steps, 16_384, Some("ridge_prediction"));

    assert_eq!(pq64, pq16k, "OnlineMomentsFaer Parquet must be bit-exact");
    assert_eq!(ledger64, ledger16k);
    assert_eq!(dlq64, dlq16k);
    assert!(dlq64 > 0, "expected dirty NaN feature rows in Aux DLQ");
    assert!(ledger64.is_balanced(), "moments ledger must balance: {ledger64:?}");

    // Every committed output float across all 4 columns MUST be finite (zero NaN/Inf).
    for b in &batches64 {
        for col_name in [
            "online_mean",
            "online_variance",
            "online_z_score",
            "ridge_prediction",
        ] {
            let arr = b
                .column_by_name(col_name)
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for r in 0..arr.len() {
                assert!(
                    arr.value(r).is_finite(),
                    "non-finite value in {col_name} at row {r}"
                );
            }
        }
    }
}

#[test]
fn online_moments_faer_overflowing_features_dlq_without_poisoning_state() {
    let cfg = OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "y".into(),
        feature_columns: vec!["x1".into(), "x2".into()],
        rolling_window: 3,
        ridge_lambda: 1e-4,
        mean_column: "online_mean".into(),
        variance_column: "online_variance".into(),
        z_score_column: "online_z_score".into(),
        prediction_column: "ridge_prediction".into(),
    };
    let wire = single_op_wire("online_moments_faer", serde_json::to_vec(&cfg).unwrap());

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("y", DataType::Float64, false),
        Field::new("x1", DataType::Float64, false),
        Field::new("x2", DataType::Float64, false),
    ]));

    // Clean baseline: 4 valid rows (rolling_window = 3 is full before row 3).
    let clean_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["GUARD"; 4])),
            Arc::new(Float64Array::from(vec![5.0, 11.0, 14.0, 19.0])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
            Arc::new(Float64Array::from(vec![1.0, 2.3, 2.7, 3.7])),
        ],
    )
    .unwrap();

    // Same sequence with an overflowing 1e200 feature row (and extreme y=999.0) injected
    // right after the window reaches capacity, before the final valid row.
    let poisoned_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec!["GUARD"; 5])),
            Arc::new(Float64Array::from(vec![5.0, 11.0, 14.0, 999.0, 19.0])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 1e200, 4.0])),
            Arc::new(Float64Array::from(vec![1.0, 2.3, 2.7, 1e200, 3.7])),
        ],
    )
    .unwrap();

    let clean_steps = [StepInput::Data {
        table_id: 1,
        batch: &clean_batch,
        weights: None,
        watermark_ts: 1000,
    }];
    let poisoned_steps = [StepInput::Data {
        table_id: 1,
        batch: &poisoned_batch,
        weights: None,
        watermark_ts: 1000,
    }];

    let (_, clean_out, clean_ledger, clean_dlq) =
        run_dual_mode(&wire, &clean_steps, 64, Some("ridge_prediction"));
    let (_, poisoned_out, poisoned_ledger, poisoned_dlq) =
        run_dual_mode(&wire, &poisoned_steps, 64, Some("ridge_prediction"));

    assert_eq!(clean_dlq, 0);
    assert_eq!(clean_ledger.sink_committed_rows, 4);
    assert_eq!(poisoned_dlq, 1, "overflowing 1e200 row must route to Aux DLQ");
    assert_eq!(poisoned_ledger.source_rows, 5);
    assert_eq!(poisoned_ledger.sink_committed_rows, 4);
    assert_eq!(poisoned_ledger.aux_dlq_rows, 1);

    // Every committed output column (including the final valid row AFTER the 1e200 row)
    // must match the clean baseline bit-for-bit, proving neither Welford state nor
    // ridge_windows was mutated or poisoned.
    for col_name in [
        "online_mean",
        "online_variance",
        "online_z_score",
        "ridge_prediction",
    ] {
        let clean_vals: Vec<u64> = clean_out
            .iter()
            .flat_map(|b| {
                let arr = b
                    .column_by_name(col_name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (0..arr.len()).map(move |i| arr.value(i).to_bits())
            })
            .collect();
        let poisoned_vals: Vec<u64> = poisoned_out
            .iter()
            .flat_map(|b| {
                let arr = b
                    .column_by_name(col_name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                (0..arr.len()).map(move |i| arr.value(i).to_bits())
            })
            .collect();
        assert_eq!(
            clean_vals, poisoned_vals,
            "overflowing 1e200 row poisoned state for column {col_name}"
        );
    }
}

#[test]
fn multi_table_regex_router_frame_and_row_modes_with_dual_mode_determinism() {
    // 1) Frame-level catalog routing with Drop policy (including upstream dirty-row preservation).
    let frame_cfg = MultiTableRegexRouterConfig {
        table_catalog: BTreeMap::from([
            (1, "prod_orders_us".into()),
            (2, "prod_trades_eu".into()),
            (3, "staging_scratch".into()),
        ]),
        table_name_column: None,
        routes: vec![
            RegexRouteRule {
                pattern: "^prod_orders_.*$".into(),
                route_name: "orders_sink".into(),
                target_pipeline_id: 101,
            },
            RegexRouteRule {
                pattern: "^prod_trades_.*$".into(),
                route_name: "trades_sink".into(),
                target_pipeline_id: 102,
            },
        ],
        unmatched_action: UnmatchedRouteAction::Drop,
        route_column: "_route_name".into(),
        route_id_column: Some("_route_id".into()),
    };
    let wire_frame = single_op_wire(
        "multi_table_regex_router",
        serde_json::to_vec(&frame_cfg).unwrap(),
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((0..100i64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..100).map(|i| i as f64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((100..200i64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((100..200).map(|i| i as f64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let b3 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((200..250i64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((200..250).map(|i| i as f64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();

    let steps = [
        StepInput::Data { table_id: 1, batch: &b1, weights: None, watermark_ts: 10 },
        StepInput::Data { table_id: 2, batch: &b2, weights: None, watermark_ts: 20 },
        StepInput::Data { table_id: 3, batch: &b3, weights: None, watermark_ts: 30 },
    ];

    let (pq64, batches64, ledger64, _) = run_dual_mode(&wire_frame, &steps, 64, Some("val"));
    let (pq16k, _, ledger16k, _) = run_dual_mode(&wire_frame, &steps, 16_384, Some("val"));
    assert_eq!(pq64, pq16k, "Frame-level regex router must be bit-exact");
    assert_eq!(ledger64, ledger16k);
    assert_eq!(ledger64.source_rows, 250);
    assert_eq!(ledger64.sink_committed_rows, 200);
    assert_eq!(ledger64.filtered_rows, 50);
    assert_eq!(ledger64.aux_dlq_rows, 0);

    // 2) Row-level routing with DefaultRoute and Dlq policies.
    let row_schema = Arc::new(Schema::new(vec![
        Field::new("tbl", DataType::Utf8View, true),
        Field::new("val", DataType::Float64, false),
    ]));
    let mut tbls: Vec<Option<&str>> = Vec::new();
    let mut vals: Vec<f64> = Vec::new();
    for i in 0..180usize {
        tbls.push(match i % 4 {
            0 => Some("orders_v1"),
            1 => Some("trades_v2"),
            2 => Some("unknown_tbl"),
            _ => None, // NULL table name -> DLQ
        });
        vals.push(i as f64);
    }
    let row_batch = RecordBatch::try_new(
        row_schema,
        vec![
            Arc::new(StringViewArray::from(tbls)),
            Arc::new(Float64Array::from(vals)),
        ],
    )
    .unwrap();

    let row_cfg = MultiTableRegexRouterConfig {
        table_catalog: BTreeMap::new(),
        table_name_column: Some("tbl".into()),
        routes: vec![
            RegexRouteRule {
                pattern: "^orders_.*$".into(),
                route_name: "orders".into(),
                target_pipeline_id: 11,
            },
            RegexRouteRule {
                pattern: "^trades_.*$".into(),
                route_name: "trades".into(),
                target_pipeline_id: 12,
            },
        ],
        unmatched_action: UnmatchedRouteAction::DefaultRoute {
            route_name: "fallback".into(),
            target_pipeline_id: 99,
        },
        route_column: "_route_name".into(),
        route_id_column: Some("_route_id".into()),
    };
    let wire_row = single_op_wire("regex_router", serde_json::to_vec(&row_cfg).unwrap());
    let row_steps = [StepInput::Data {
        table_id: 0,
        batch: &row_batch,
        weights: None,
        watermark_ts: 100,
    }];
    let (rpq64, rbatches64, rledger64, rdlq64) =
        run_dual_mode(&wire_row, &row_steps, 64, Some("val"));
    let (rpq16k, _, rledger16k, rdlq16k) =
        run_dual_mode(&wire_row, &row_steps, 16_384, Some("val"));

    assert_eq!(rpq64, rpq16k, "Row-level regex router must be bit-exact");
    assert_eq!(rledger64, rledger16k);
    assert_eq!(rdlq64, rdlq16k);
    assert_eq!(rledger64.source_rows, 180);
    assert_eq!(rledger64.aux_dlq_rows, 45);
    assert_eq!(rledger64.sink_committed_rows, 135);

    // Verify route names and IDs on row-level output.
    let mut seen_fallback = 0usize;
    for b in &rbatches64 {
        let rname = b.column_by_name("_route_name").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let rid = b.column_by_name("_route_id").unwrap().as_any().downcast_ref::<UInt32Array>().unwrap();
        for r in 0..b.num_rows() {
            if rname.value(r) == "fallback" {
                assert_eq!(rid.value(r), 99);
                seen_fallback += 1;
            }
        }
    }
    assert_eq!(seen_fallback, 45);
    assert!(!batches64.is_empty());
}

#[test]
fn event_time_window_data_frame_watermark_advancement_dual_mode_determinism() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));

    // Build 220 rows spanning ts in 0..100 so batch=64 splits each StepInput::Data into 4 slices.
    let mut syms1 = Vec::new();
    let mut tss1 = Vec::new();
    let mut pxs1 = Vec::new();
    for i in 0..220i64 {
        syms1.push(if i % 2 == 0 { "AAPL" } else { "NVDA" });
        tss1.push(i % 100);
        pxs1.push(10.0 + (i % 23) as f64);
    }
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms1)),
            Arc::new(Int64Array::from(tss1)),
            Arc::new(Float64Array::from(pxs1)),
        ],
    )
    .unwrap();

    // Second batch advances watermark directly on StepInput::Data to 200.
    let mut syms2 = Vec::new();
    let mut tss2 = Vec::new();
    let mut pxs2 = Vec::new();
    for i in 0..140i64 {
        syms2.push(if i % 2 == 0 { "AAPL" } else { "NVDA" });
        tss2.push(50 + (i % 100));
        pxs2.push(20.0 + (i % 19) as f64);
    }
    let b2 = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms2)),
            Arc::new(Int64Array::from(tss2)),
            Arc::new(Float64Array::from(pxs2)),
        ],
    )
    .unwrap();

    let cfg = EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "price".into(),
        window_type: WindowKind::Tumbling { size: 25 },
        aggregations: vec![
            WindowAggKind::Sum,
            WindowAggKind::Count,
            WindowAggKind::Min,
            WindowAggKind::Max,
            WindowAggKind::Avg,
        ],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let wire = single_op_wire("event_time_window", serde_json::to_vec(&cfg).unwrap());
    let steps = [
        StepInput::Data { table_id: 1, batch: &b1, weights: None, watermark_ts: 50 },
        StepInput::Data { table_id: 1, batch: &b2, weights: None, watermark_ts: 200 },
    ];

    let (pq64, batches64, ledger64, dlq64) = run_dual_mode(&wire, &steps, 64, Some("agg_sum"));
    let (pq16k, _, ledger16k, dlq16k) = run_dual_mode(&wire, &steps, 16_384, Some("agg_sum"));

    assert_eq!(pq64, pq16k, "Data-frame watermark flush must be bit-exact across batch=64 vs 16,384");
    assert_eq!(ledger64, ledger16k);
    assert_eq!(dlq64, dlq16k);
    assert!(ledger64.is_balanced());
    assert!(ledger64.sink_committed_rows > 0 && !batches64.is_empty());
}

#[test]
fn quant_cartridges_crash_recovery_from_vnode_state() {
    use arrow_buffer::ScalarBuffer;
    use deltaring_plan::{
        CausalAsOfJoinCartridge, EventTimeWindowCartridge, MultiTableRegexRouter,
        OnlineMomentsFaerCartridge,
    };
    use deltaring_ring::{EvalContext, OperatorCartridge};
    use deltaring_state::VNodeState;

    // 1) EventTimeWindow crash recovery: fresh cartridge receives WatermarkHeartbeat as VERY FIRST frame!
    let win_cfg = EventTimeWindowConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        value_column: "price".into(),
        window_type: WindowKind::Tumbling { size: 10 },
        aggregations: vec![
            WindowAggKind::Sum,
            WindowAggKind::Count,
            WindowAggKind::Min,
            WindowAggKind::Max,
            WindowAggKind::Avg,
        ],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let win_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let win_batch = RecordBatch::try_new(
        win_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "NVDA"])),
            Arc::new(Int64Array::from(vec![1, 5, 2])),
            Arc::new(Float64Array::from(vec![100.0, 200.0, 50.0])),
        ],
    )
    .unwrap();
    let mut win_state = VNodeState::new(3);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: i64::MIN, filtered_rows: 0, synthesized_rows: 0 };
    {
        let mut op1 = EventTimeWindowCartridge::new(win_cfg.clone()).unwrap();
        let (r, w) = op1.resolved_columns();
        assert!(r.contains(&"symbol".to_string()) && r.contains(&"ts".to_string()) && r.contains(&"price".to_string()));
        assert!(w.contains(&"window_start".to_string()) && w.contains(&"agg_sum".to_string()));
        let env = FrameEnvelope::new_data(1, 1, 3, 1, i64::MIN, 1, 3);
        let out = op1.process(&mut ctx, DeltaBatch::try_new(env, win_batch, None, None).unwrap(), &mut win_state).unwrap();
        assert_eq!(out.num_rows(), 0);
    }
    // Simulate crash & restart: fresh cartridge receives WatermarkHeartbeat FIRST.
    let mut op2 = EventTimeWindowCartridge::new(win_cfg).unwrap();
    let flushed = op2.on_watermark(&mut ctx, 100, 3, &mut win_state).unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].num_rows(), 2);
    let sym_arr = flushed[0].payload.column_by_name("symbol").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    let sum_arr = flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    let min_arr = flushed[0].payload.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    let max_arr = flushed[0].payload.column_by_name("agg_max").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(sym_arr.value(0), "AAPL");
    assert_eq!(sum_arr.value(0), 300.0);
    assert_eq!(min_arr.value(0), 100.0);
    assert_eq!(max_arr.value(0), 200.0);
    assert_eq!(sym_arr.value(1), "NVDA");
    assert_eq!(sum_arr.value(1), 50.0);

    // 2) CausalAsOfJoin crash recovery (including > 64 quotes triggering block split).
    let asof_cfg = CausalAsOfJoinConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "q_".into(),
        matched_ts_column: Some("q_ts".into()),
        max_lookback: Some(100),
        max_history_per_key: 4096,
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
    };
    let asof_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("side", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("bid", DataType::Float64, true),
    ]));
    let r_batch = RecordBatch::try_new(
        Arc::clone(&asof_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL"; 80])),
            Arc::new(StringViewArray::from(vec!["R"; 80])),
            Arc::new(Int64Array::from((0..80i64).map(|i| i * 10).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..80).map(|i| Some(100.0 + i as f64)).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let mut asof_state = VNodeState::new(4);
    let mut asof_ctx = EvalContext { epoch_id: 1, watermark_ts: i64::MIN, filtered_rows: 0, synthesized_rows: 0 };
    {
        let mut op1 = CausalAsOfJoinCartridge::new(asof_cfg.clone()).unwrap();
        let (r, w) = op1.resolved_columns();
        assert!(r.contains(&"symbol".to_string()) && r.contains(&"bid".to_string()) && r.contains(&"side".to_string()));
        assert!(w.contains(&"q_bid".to_string()) && w.contains(&"q_ts".to_string()));
        let env = FrameEnvelope::new_data(1, 1, 4, 1, i64::MIN, 1, 80);
        op1.process(&mut asof_ctx, DeltaBatch::try_new(env, r_batch, None, None).unwrap(), &mut asof_state).unwrap();
    }
    let l_batch = RecordBatch::try_new(
        asof_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL", "AAPL"])),
            Arc::new(StringViewArray::from(vec!["L", "L"])),
            Arc::new(Int64Array::from(vec![355, 795])),
            Arc::new(Float64Array::from(vec![None, None])),
        ],
    )
    .unwrap();
    let mut asof_op2 = CausalAsOfJoinCartridge::new(asof_cfg).unwrap();
    let l_env = FrameEnvelope::new_data(1, 1, 4, 2, i64::MIN, 1, 2);
    let joined = asof_op2.process(&mut asof_ctx, DeltaBatch::try_new(l_env, l_batch, None, None).unwrap(), &mut asof_state).unwrap();
    let q_bid = joined.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    let q_ts = joined.payload.column_by_name("q_ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(q_ts.value(0), 350);
    assert_eq!(q_bid.value(0), 135.0);
    assert_eq!(q_ts.value(1), 790);
    assert_eq!(q_bid.value(1), 179.0);

    // 3) OnlineMomentsFaer crash recovery + z_weight == 0 no-op + z_weight < 0 Ridge cancellation.
    let mom_cfg = OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "y".into(),
        feature_columns: vec!["x1".into(), "x2".into()],
        rolling_window: 8,
        ridge_lambda: 1e-4,
        mean_column: "m".into(),
        variance_column: "v".into(),
        z_score_column: "z".into(),
        prediction_column: "p".into(),
    };
    let mom_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("y", DataType::Float64, false),
        Field::new("x1", DataType::Float64, false),
        Field::new("x2", DataType::Float64, false),
    ]));
    let m_b1 = RecordBatch::try_new(
        Arc::clone(&mom_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL"; 3])),
            Arc::new(Float64Array::from(vec![3.0, 7.0, 11.0])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            Arc::new(Float64Array::from(vec![1.0, 3.0, 5.0])),
        ],
    )
    .unwrap();
    let m_b2 = RecordBatch::try_new(
        mom_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL"; 3])),
            Arc::new(Float64Array::from(vec![15.0, 11.0, 15.0])),
            Arc::new(Float64Array::from(vec![4.0, 3.0, 4.0])),
            Arc::new(Float64Array::from(vec![7.0, 5.0, 7.0])),
        ],
    )
    .unwrap();
    let m_w2 = ScalarBuffer::from(vec![0i32, -1, 1]);

    // Continuous run vs crash-recovered run must match bit-for-bit.
    let mut state_cont = VNodeState::new(5);
    let mut state_rec = VNodeState::new(5);
    let mut m_ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let env1 = FrameEnvelope::new_data(1, 1, 5, 1, 100, 1, 3);
    let env2 = FrameEnvelope::new_data(1, 1, 5, 2, 100, 1, 3);

    let mut cont_op = OnlineMomentsFaerCartridge::new(mom_cfg.clone()).unwrap();
    let (mr, mw) = cont_op.resolved_columns();
    assert!(mr.contains(&"symbol".to_string()) && mr.contains(&"x1".to_string()) && mw.contains(&"p".to_string()));
    cont_op.process(&mut m_ctx, DeltaBatch::try_new(env1, m_b1.clone(), None, None).unwrap(), &mut state_cont).unwrap();
    let out_cont = cont_op.process(&mut m_ctx, DeltaBatch::try_new(env2, m_b2.clone(), None, Some(m_w2.clone())).unwrap(), &mut state_cont).unwrap();

    {
        let mut rec_op1 = OnlineMomentsFaerCartridge::new(mom_cfg.clone()).unwrap();
        rec_op1.process(&mut m_ctx, DeltaBatch::try_new(env1, m_b1, None, None).unwrap(), &mut state_rec).unwrap();
    }
    let mut rec_op2 = OnlineMomentsFaerCartridge::new(mom_cfg).unwrap();
    let out_rec = rec_op2.process(&mut m_ctx, DeltaBatch::try_new(env2, m_b2, None, Some(m_w2)).unwrap(), &mut state_rec).unwrap();

    for col in ["m", "v", "z", "p"] {
        let a = out_cont.payload.column_by_name(col).unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let b = out_rec.payload.column_by_name(col).unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..3 {
            assert_eq!(a.value(r).to_bits(), b.value(r).to_bits(), "crash recovery mismatch in {col} row {r}");
        }
    }
    // Row 0 had z_weight == 0 -> mean must remain (3+7+11)/3 = 7.0!
    let m_arr = out_rec.payload.column_by_name("m").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert!((m_arr.value(0) - 7.0).abs() < 1e-12, "z_weight == 0 must not mutate Welford mean");

    // 4) Verify MultiTableRegexRouter::resolved_columns.
    let router = MultiTableRegexRouter::new(MultiTableRegexRouterConfig {
        table_catalog: BTreeMap::new(),
        table_name_column: Some("tbl".into()),
        routes: vec![RegexRouteRule { pattern: "^a".into(), route_name: "r".into(), target_pipeline_id: 1 }],
        unmatched_action: UnmatchedRouteAction::Drop,
        route_column: "_rname".into(),
        route_id_column: Some("_rid".into()),
    })
    .unwrap();
    let (rr, rw) = router.resolved_columns();
    assert_eq!(rr, vec!["tbl".to_string()]);
    assert_eq!(rw, vec!["_rid".to_string(), "_rname".to_string()]);
}

#[test]
fn chained_online_moments_and_asof_same_ts_retraction_determinism() {
    use deltaring_plan::{ChannelEdge, PartitionStrategy};

    // 1) Two OnlineMomentsFaer nodes chained in one pipeline (zero VNodeState slot collision).
    let cfg1 = OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "y".into(),
        feature_columns: vec!["x1".into()],
        rolling_window: 8,
        ridge_lambda: 1e-4,
        mean_column: "m1".into(),
        variance_column: "v1".into(),
        z_score_column: "z1".into(),
        prediction_column: "p1".into(),
    };
    let cfg2 = OnlineMomentsFaerConfig {
        key_column: "symbol".into(),
        target_column: "p1".into(),
        feature_columns: vec!["x1".into(), "m1".into()],
        rolling_window: 16,
        ridge_lambda: 1e-3,
        mean_column: "m2".into(),
        variance_column: "v2".into(),
        z_score_column: "z2".into(),
        prediction_column: "p2".into(),
    };
    let wire_chain = encode_topology(&PipelineTopology {
        pipeline_id: 401,
        name: "chained_moments".into(),
        schema_version: 1,
        nodes: vec![
            make_node(1, "online_moments_faer", serde_json::to_vec(&cfg1).unwrap()),
            make_node(2, "online_moments_faer", serde_json::to_vec(&cfg2).unwrap()),
        ],
        edges: vec![ChannelEdge {
            from_node_id: 1,
            to_node_id: 2,
            partition: PartitionStrategy::Forward as i32,
        }],
    });

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("y", DataType::Float64, false),
        Field::new("x1", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from((0..150).map(|i| if i % 2 == 0 { "AAPL" } else { "MSFT" }).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..150).map(|i| 10.0 + (i % 17) as f64).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..150).map(|i| 1.0 + (i % 11) as f64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let steps = [StepInput::Data { table_id: 1, batch: &batch, weights: None, watermark_ts: 1000 }];
    let (pq64, batches64, l64, _) = run_dual_mode(&wire_chain, &steps, 64, Some("p2"));
    let (pq16k, _, l16k, _) = run_dual_mode(&wire_chain, &steps, 16_384, Some("p2"));
    assert_eq!(pq64, pq16k, "Chained OnlineMomentsFaer must be bit-exact");
    assert_eq!(l64, l16k);
    assert!(l64.is_balanced());
    assert!(batches64[0].schema().index_of("p1").is_ok() && batches64[0].schema().index_of("p2").is_ok());

    // 2) Same-timestamp out-of-order +1/-1 quote retraction in CausalAsOfJoin (including block split).
    let asof_cfg = CausalAsOfJoinConfig {
        key_columns: vec!["symbol".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "q_".into(),
        matched_ts_column: Some("q_ts".into()),
        max_lookback: None,
        max_history_per_key: 4096,
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
    };
    let wire_asof = single_op_wire("causal_asof_join", serde_json::to_vec(&asof_cfg).unwrap());
    let asof_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("side", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("bid", DataType::Float64, true),
    ]));

    // Insert 70 quotes all at ts=100 (forces 64->32/32 block split across same ts=100!),
    // plus an earlier quote at ts=50 (bid=50.0), then retract the first quote at ts=100 (bid=100.0)
    // and retract the last quote at ts=100 (bid=169.0), then query at ts=100!
    let mut syms = vec!["AAPL"];
    let mut sides = vec!["R"];
    let mut tss = vec![50i64];
    let mut bids = vec![Some(50.0)];
    let mut weights = vec![1i32];

    for i in 0..70 {
        syms.push("AAPL");
        sides.push("R");
        tss.push(100);
        bids.push(Some(100.0 + i as f64));
        weights.push(1);
    }
    // Retract bid=100.0 (lives in left split block) and bid=169.0 (lives in right split block).
    syms.extend(["AAPL", "AAPL", "AAPL"]);
    sides.extend(["R", "R", "L"]);
    tss.extend([100, 100, 100]);
    bids.extend([Some(100.0), Some(169.0), None]);
    weights.extend([-1, -1, 1]);

    let r_batch = RecordBatch::try_new(
        asof_schema,
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(StringViewArray::from(sides)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(Float64Array::from(bids)),
        ],
    )
    .unwrap();
    let asof_steps = [StepInput::Data {
        table_id: 1,
        batch: &r_batch,
        weights: Some(&weights),
        watermark_ts: i64::MIN,
    }];
    let (apq64, abatches64, al64, _) = run_dual_mode(&wire_asof, &asof_steps, 64, Some("q_bid"));
    let (apq16k, _, al16k, _) = run_dual_mode(&wire_asof, &asof_steps, 16_384, Some("q_bid"));
    assert_eq!(apq64, apq16k);
    assert_eq!(al64, al16k);
    assert!(al64.is_balanced());
    let q_bid = abatches64[0].column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(q_bid.value(0), 168.0, "retracting 169.0 must expose previous active quote 168.0");
}
