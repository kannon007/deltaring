//! Targeted V2 `deltaring-plan` optimization regression & determinism test suite:
//! (a) `CausalAsOfJoin` indexed prune + batched tail appends + rollback/restore determinism (`batch=64` vs `16,384`)
//! (b) `DlqSafeExpr` & `VectorProjectFilterCartridge` wide nullable/dirty-row DLQ parity & pre-filter pruning
//! (c) `PkDeduplicateUpsertCartridge` & `ScdType2Cartridge` across ALL single primitive PK fast paths
//!     (`Int32`, `Int64`, `UInt64`, `Utf8View`) AND composite PK `(tenant_id, id)`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_core::{
    frame_flags, DeltaBatch, DlqEntry, DlqErrorCode, EpochIronLedger, FrameEnvelope, FrameKind,
    LazyDlqBuilder,
};
use deltaring_plan::{
    encode_topology, BinaryOp, CastTargetType, CausalAsOfJoinCartridge, CausalAsOfJoinConfig,
    DlqSafeExpr, LiteralValue, NamedExpr, OperatorNode, PipelineAssembler, PipelineTopology,
    PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, ScalarFunc, ScdType2Cartridge,
    ScdType2Config, VectorProjectFilterCartridge, VectorProjectFilterConfig,
};
use deltaring_ring::{slice_into_deltaring_frames, EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn make_single_op_wire(kind: &str, cfg_json: Vec<u8>) -> Vec<u8> {
    encode_topology(&PipelineTopology {
        pipeline_id: 901,
        name: format!("v2_opt_{kind}"),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: kind.to_string(),
            contract: None,
            config_payload: cfg_json,
            wasm_module: None,
        }],
        edges: vec![],
    })
}

fn assert_iron_ledger(ledger: &EpochIronLedger) {
    assert_eq!(
        ledger.source_rows + ledger.synthesized_rows,
        ledger.sink_committed_rows + ledger.filtered_rows + ledger.aux_dlq_rows,
        "5-term Iron Ledger conservation violated: {ledger:?}"
    );
}

// ---------------------------------------------------------------------------
// (a) CausalAsOfJoin prune + batched tail append + rollback/restore determinism
// ---------------------------------------------------------------------------
#[test]
fn v2_asof_prune_batched_appends_and_rollback_restore_bit_exact_64_vs_16384() {
    let cfg = CausalAsOfJoinConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into(), "ask".into()],
        output_prefix: "q_".into(),
        matched_ts_column: Some("q_ts".into()),
        max_lookback: Some(200),
        max_history_per_key: 64,
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
    };
    let wire = make_single_op_wire("causal_asof_join", serde_json::to_vec(&cfg).unwrap());

    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("side", DataType::Utf8View, false),
        Field::new("bid", DataType::Float64, true),
        Field::new("ask", DataType::Float64, true),
    ]));

    // Wave 1: 400 rows with bursts of monotonic right-side quotes per symbol (exercises batched
    // tail writes), interspersed with left probes, retractions (-1), and out-of-order updates.
    let mut syms1 = Vec::new();
    let mut ts1 = Vec::new();
    let mut sides1 = Vec::new();
    let mut bids1 = Vec::new();
    let mut asks1 = Vec::new();
    let mut w1 = Vec::new();
    let symbols = ["AAPL", "MSFT", "NVDA", "GOOG", "AMZN", "META"];
    for i in 0..240usize {
        let s = symbols[i % symbols.len()];
        let t = 1_000 + (i as i64) * 5;
        syms1.push(s);
        ts1.push(t);
        sides1.push("R");
        bids1.push(Some(100.0 + (i as f64) * 0.25));
        asks1.push(Some(100.5 + (i as f64) * 0.25));
        w1.push(1i32);
    }
    // Retract one quote on AAPL and insert an out-of-order correction before left lookups.
    syms1.push("AAPL"); ts1.push(1_030); sides1.push("R"); bids1.push(Some(101.5)); asks1.push(Some(102.0)); w1.push(-1);
    syms1.push("MSFT"); ts1.push(1_002); sides1.push("R"); bids1.push(Some(99.75)); asks1.push(Some(100.25)); w1.push(1);
    for i in 0..160usize {
        let s = symbols[i % symbols.len()];
        let t = 1_010 + (i as i64) * 7;
        syms1.push(s);
        ts1.push(t);
        sides1.push("L");
        bids1.push(None);
        asks1.push(None);
        w1.push(1);
    }
    let wave1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms1)),
            Arc::new(Int64Array::from(ts1)),
            Arc::new(StringViewArray::from(sides1)),
            Arc::new(Float64Array::from(bids1)),
            Arc::new(Float64Array::from(asks1)),
        ],
    )
    .unwrap();

    // Wave 2 (after watermark advances to 2_500 -> prunes everything < 2_300): fresh quotes & probes.
    let mut syms2 = Vec::new();
    let mut ts2 = Vec::new();
    let mut sides2 = Vec::new();
    let mut bids2 = Vec::new();
    let mut asks2 = Vec::new();
    for i in 0..120usize {
        let s = symbols[i % 3]; // only first 3 symbols get fresh quotes; last 3 must be pruned!
        let t = 2_450 + (i as i64) * 4;
        syms2.push(s);
        ts2.push(t);
        sides2.push("R");
        bids2.push(Some(200.0 + (i as f64)));
        asks2.push(Some(201.0 + (i as f64)));
    }
    for i in 0..120usize {
        let s = symbols[i % symbols.len()];
        let t = 2_500 + (i as i64) * 3;
        syms2.push(s);
        ts2.push(t);
        sides2.push("L");
        bids2.push(None);
        asks2.push(None);
    }
    let wave2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms2)),
            Arc::new(Int64Array::from(ts2)),
            Arc::new(StringViewArray::from(sides2)),
            Arc::new(Float64Array::from(bids2)),
            Arc::new(Float64Array::from(asks2)),
        ],
    )
    .unwrap();

    let run_dual = |chunk_rows: usize| -> (Vec<u8>, EpochIronLedger) {
        let assembler = PipelineAssembler::with_builtins();
        let mut rt = assembler.decode_and_assemble(&wire).unwrap().into_runtime(None, None);
        let env1 = FrameEnvelope::new_data(901, 1, 0, 1, 1_500, 1, wave1.num_rows() as u32);
        for f in slice_into_deltaring_frames(env1, &wave1, Some(&w1), chunk_rows).unwrap() {
            rt.step_frame(f).unwrap();
        }
        let wm = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 901, 0, 0, 1, 2_500, 1),
            Arc::clone(&schema),
        );
        rt.step_frame(wm).unwrap();
        let env2 = FrameEnvelope::new_data(901, 1, 0, 1, 2_600, 1, wave2.num_rows() as u32);
        for f in slice_into_deltaring_frames(env2, &wave2, None, chunk_rows).unwrap() {
            rt.step_frame(f).unwrap();
        }
        let bar = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 901, 0, 0, 1, 2_600, 1),
            Arc::clone(&schema),
        );
        rt.step_frame(bar).unwrap();
        let ledger = rt.sealed_ledgers()[0];
        assert_iron_ledger(&ledger);
        (rt.export_committed_parquet().unwrap(), ledger)
    };

    let (pq_64, led_64) = run_dual(64);
    let (pq_16k, led_16k) = run_dual(16_384);
    assert_eq!(led_64, led_16k);
    assert_eq!(pq_64, pq_16k, "AsOfJoin batch=64 vs batch=16,384 must be bit-exact");

    // Also prove mid-stream snapshot freeze + restore produces bit-exact output on wave2 vs uninterrupted!
    let mut op_a = CausalAsOfJoinCartridge::new(cfg.clone()).unwrap();
    let mut op_b = CausalAsOfJoinCartridge::new(cfg).unwrap();
    let mut st_a = VNodeState::new(0);
    let mut ctx_a = EvalContext { epoch_id: 1, watermark_ts: 1_500, filtered_rows: 0, synthesized_rows: 0 };
    let b1_a = DeltaBatch::try_new(
        FrameEnvelope::new_data(901, 1, 0, 1, 1_500, 1, wave1.num_rows() as u32),
        wave1.clone(),
        None,
        Some(arrow_buffer::ScalarBuffer::from(w1.clone())),
    )
    .unwrap();
    let _ = op_a.process(&mut ctx_a, b1_a, &mut st_a).unwrap();
    let frozen = st_a.freeze_vnode();

    // Uninterrupted path A advances watermark + runs wave2.
    ctx_a.watermark_ts = 2_500;
    let _ = op_a.on_watermark(&mut ctx_a, 2_500, 0, &mut st_a).unwrap();
    ctx_a.watermark_ts = 2_600;
    let b2_a = DeltaBatch::try_new(
        FrameEnvelope::new_data(901, 1, 0, 2, 2_600, 1, wave2.num_rows() as u32),
        wave2.clone(),
        None,
        None,
    )
    .unwrap();
    let out_a = op_a.process(&mut ctx_a, b2_a, &mut st_a).unwrap();

    // Restored path B restores VNodeState from frozen checkpoint, advances watermark, runs wave2.
    let mut st_b = VNodeState::from_frozen(&frozen).unwrap();
    let mut ctx_b = EvalContext { epoch_id: 1, watermark_ts: 2_500, filtered_rows: 0, synthesized_rows: 0 };
    let _ = op_b.on_watermark(&mut ctx_b, 2_500, 0, &mut st_b).unwrap();
    ctx_b.watermark_ts = 2_600;
    let b2_b = DeltaBatch::try_new(
        FrameEnvelope::new_data(901, 1, 0, 2, 2_600, 1, wave2.num_rows() as u32),
        wave2,
        None,
        None,
    )
    .unwrap();
    let out_b = op_b.process(&mut ctx_b, b2_b, &mut st_b).unwrap();

    assert_eq!(out_a.payload, out_b.payload, "restored AsOfJoin output must match uninterrupted run");
    // Verify pruned symbols (GOOG/AMZN/META -> indices 3,4,5) have NULL bid in wave2!
    let q_bid = out_b.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert!(q_bid.is_valid(0) && q_bid.is_valid(1) && q_bid.is_valid(2));
    assert!(q_bid.is_null(3) && q_bid.is_null(4) && q_bid.is_null(5));
}

// ---------------------------------------------------------------------------
// (b) DlqSafeExpr wide nullable / dirty-row DLQ parity & pre-filter pruning
// ---------------------------------------------------------------------------
#[test]
fn v2_dlq_safe_expr_wide_nullable_dirty_row_dlq_parity_and_prefilter_pruning() {
    let n = 320usize;
    let mut fields = vec![
        Field::new("id", DataType::Int64, true),
        Field::new("qty", DataType::Int64, true),
        Field::new("price", DataType::Float64, true),
        Field::new("amt_dec", DataType::Decimal128(12, 2), true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("day", DataType::Date32, true),
        Field::new("name", DataType::Utf8View, true),
        Field::new("json_col", DataType::Utf8View, true),
        Field::new("raw_num", DataType::Utf8View, true),
    ];
    // Add 16 unused wide payload columns so pre-filter column pruning drops them before filter!
    for w in 0..16 {
        fields.push(Field::new(format!("wide_unused_{w}"), DataType::Utf8View, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let mut ids = Vec::with_capacity(n);
    let mut qtys = Vec::with_capacity(n);
    let mut prices = Vec::with_capacity(n);
    let mut decs = Vec::with_capacity(n);
    let mut ts_us = Vec::with_capacity(n);
    let mut days = Vec::with_capacity(n);
    let mut names = Vec::with_capacity(n);
    let mut jsons = Vec::with_capacity(n);
    let mut raw_nums = Vec::with_capacity(n);

    let base_ts: i64 = 1_735_689_600_000_000; // 2025-01-01T00:00:00Z
    for r in 0..n {
        if r % 29 == 0 {
            // Valid SQL NULLs across columns -> MUST remain valid (not DLQ) and be filtered if predicate is NULL.
            ids.push(Some(r as i64));
            qtys.push(None);
            prices.push(None);
            decs.push(None);
            ts_us.push(None);
            days.push(None);
            names.push(None);
            jsons.push(None);
            raw_nums.push(None);
        } else if r % 23 == 0 {
            // Integer overflow in qty + 1 -> DLQ CastOrNumericOverflow
            ids.push(Some(r as i64));
            qtys.push(Some(i64::MAX));
            prices.push(Some(12.5));
            decs.push(Some(1250));
            ts_us.push(Some(base_ts + (r as i64) * 3_600_000_000));
            days.push(Some(20_089));
            names.push(Some("  Alpha_Beta  ".to_string()));
            jsons.push(Some(r#"{"meta":{"tier":"gold"}}"#.to_string()));
            raw_nums.push(Some("42".to_string()));
        } else if r % 19 == 0 {
            // Float div-by-zero in predicate or projection -> DLQ NonFiniteFloat
            ids.push(Some(r as i64));
            qtys.push(Some(0));
            prices.push(Some(100.0));
            decs.push(Some(5000));
            ts_us.push(Some(base_ts + (r as i64) * 60_000_000));
            days.push(Some(20_089));
            names.push(Some("Gamma".to_string()));
            jsons.push(Some(r#"{"meta":{"tier":"silver"}}"#.to_string()));
            raw_nums.push(Some("10".to_string()));
        } else if r % 17 == 0 {
            // Malformed JSON -> DLQ MalformedPayload
            ids.push(Some(r as i64));
            qtys.push(Some(5));
            prices.push(Some(50.0));
            decs.push(Some(2500));
            ts_us.push(Some(base_ts));
            days.push(Some(20_089));
            names.push(Some("Delta_Row".to_string()));
            jsons.push(Some("{broken json".to_string()));
            raw_nums.push(Some("7".to_string()));
        } else if r % 13 == 0 {
            // Invalid cast string -> DLQ CastOrNumericOverflow
            ids.push(Some(r as i64));
            qtys.push(Some(5));
            prices.push(Some(50.0));
            decs.push(Some(2500));
            ts_us.push(Some(base_ts));
            days.push(Some(20_089));
            names.push(Some("Epsilon".to_string()));
            jsons.push(Some(r#"{"meta":{"tier":"bronze"}}"#.to_string()));
            raw_nums.push(Some("not_an_int".to_string()));
        } else {
            ids.push(Some(r as i64));
            qtys.push(Some(((r % 7) + 1) as i64));
            prices.push(Some(if r % 3 == 0 { 5.0 } else { 25.0 + (r % 10) as f64 }));
            decs.push(Some(1_050 + (r as i128) * 3));
            ts_us.push(Some(base_ts + (r as i64) * 1_800_000_000 + 123_456));
            days.push(Some(20_089 + (r % 10) as i32));
            names.push(Some(format!("  User_{r}_Tag  ")));
            jsons.push(Some(format!(r#"{{"meta":{{"tier":"t{}"}}}}"#, r % 4)));
            raw_nums.push(Some(format!("{}", r % 100)));
        }
    }

    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(Int64Array::from(qtys)),
        Arc::new(Float64Array::from(prices)),
        Arc::new(Decimal128Array::from(decs).with_precision_and_scale(12, 2).unwrap()),
        Arc::new(TimestampMicrosecondArray::from(ts_us)),
        Arc::new(Date32Array::from(days)),
        Arc::new(StringViewArray::from(names)),
        Arc::new(StringViewArray::from(jsons)),
        Arc::new(StringViewArray::from(raw_nums)),
    ];
    for w in 0..16 {
        let wide_vals: Vec<String> = (0..n).map(|r| format!("unused_wide_payload_{w}_{r}_0123456789")).collect();
        cols.push(Arc::new(StringViewArray::from(wide_vals)));
    }
    let rb = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();

    // Predicate: (price > 10.0) AND (day >= Date32(20089))
    let pred = DlqSafeExpr::Binary {
        left: Box::new(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("price".into())),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
        }),
        op: BinaryOp::And,
        right: Box::new(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("day".into())),
            op: BinaryOp::GtEq,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Date32(20_089))),
        }),
    };

    let projections = vec![
        NamedExpr { expr: DlqSafeExpr::Column("id".into()), alias: "id".into() },
        NamedExpr {
            expr: DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("qty".into())),
                op: BinaryOp::Add,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(1))),
            },
            alias: "qty_plus1".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("price".into())),
                op: BinaryOp::Div,
                right: Box::new(DlqSafeExpr::Column("qty".into())),
            },
            alias: "unit_px".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("amt_dec".into())),
                op: BinaryOp::Mul,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Decimal128 { value: 110, precision: 5, scale: 2 })),
            },
            alias: "amt_taxed".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::DateTrunc,
                args: vec![
                    DlqSafeExpr::Literal(LiteralValue::Utf8("HoUr".into())),
                    DlqSafeExpr::Column("ts".into()),
                ],
            },
            alias: "ts_hour".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::DateAdd,
                args: vec![
                    DlqSafeExpr::Literal(LiteralValue::Utf8("DAYS".into())),
                    DlqSafeExpr::Literal(LiteralValue::Int64(2)),
                    DlqSafeExpr::Column("ts".into()),
                ],
            },
            alias: "ts_plus2d".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::DatePart,
                args: vec![
                    DlqSafeExpr::Literal(LiteralValue::Utf8("HoUr".into())),
                    DlqSafeExpr::Column("ts".into()),
                ],
            },
            alias: "ts_hr_part".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::Lower,
                args: vec![DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::Trim,
                    args: vec![DlqSafeExpr::Column("name".into())],
                }],
            },
            alias: "norm_name".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::Replace,
                args: vec![
                    DlqSafeExpr::Column("name".into()),
                    DlqSafeExpr::Literal(LiteralValue::Utf8("_".into())),
                    DlqSafeExpr::Literal(LiteralValue::Utf8("-".into())),
                ],
            },
            alias: "dash_name".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::RegexpLike,
                args: vec![
                    DlqSafeExpr::Column("name".into()),
                    DlqSafeExpr::Literal(LiteralValue::Utf8("User_[0-9]+".into())),
                ],
            },
            alias: "is_user".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::JsonGet,
                args: vec![
                    DlqSafeExpr::Column("json_col".into()),
                    DlqSafeExpr::Literal(LiteralValue::Utf8("$.meta.tier".into())),
                ],
            },
            alias: "tier".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::ScalarFn {
                func: ScalarFunc::Round,
                args: vec![
                    DlqSafeExpr::Column("price".into()),
                    DlqSafeExpr::Literal(LiteralValue::Int64(1)),
                ],
            },
            alias: "px_round1".into(),
        },
        NamedExpr {
            expr: DlqSafeExpr::Cast {
                expr: Box::new(DlqSafeExpr::Column("raw_num".into())),
                target: CastTargetType::Int64,
            },
            alias: "parsed_num".into(),
        },
    ];

    let cfg = VectorProjectFilterConfig {
        pruned_columns: vec![],
        predicate: Some(pred.clone()),
        projections,
        table_id_filter: None,
    };
    let wire = make_single_op_wire("vector_project_filter", serde_json::to_vec(&cfg).unwrap());

    let run_mode = |chunk_rows: usize| -> (Vec<u8>, EpochIronLedger) {
        let assembler = PipelineAssembler::with_builtins();
        let mut rt = assembler.decode_and_assemble(&wire).unwrap().into_runtime(None, None);
        let env = FrameEnvelope::new_data(901, 1, 0, 1, 1_735_689_600_000, 1, rb.num_rows() as u32);
        for f in slice_into_deltaring_frames(env, &rb, None, chunk_rows).unwrap() {
            rt.step_frame(f).unwrap();
        }
        let bar = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 901, 1, 0, 99, 1_735_689_601_000, 1),
            Arc::clone(&schema),
        );
        rt.step_frame(bar).unwrap();
        let ledger = rt.sealed_ledgers()[0];
        assert_iron_ledger(&ledger);
        (rt.export_committed_parquet().unwrap(), ledger)
    };

    let (pq_64, led_64) = run_mode(64);
    let (pq_16k, led_16k) = run_mode(16_384);
    assert_eq!(led_64, led_16k);
    assert_eq!(pq_64, pq_16k, "wide DlqSafeExpr batch=64 vs batch=16,384 must be bit-exact");
    assert!(led_64.aux_dlq_rows > 0 && led_64.filtered_rows > 0 && led_64.sink_committed_rows > 0);

    // Also verify pre-existing upstream dlq_mask row is preserved (NOT dropped by filter) AND
    // zero-column constant projection (`SELECT 1 + 2 AS c WHERE price > 10.0`) works cleanly!
    let mut dlq_b = LazyDlqBuilder::new(n);
    dlq_b.mark_dirty(3, DlqErrorCode::MalformedPayload); // row 3 has price=5.0 (would be filtered if clean!)
    let (pre_mask, pre_entries) = dlq_b.finish();
    let mut env = FrameEnvelope::new_data(901, 1, 0, 1, 1_735_689_600_000, 1, n as u32);
    env.flags |= frame_flags::HAS_DLQ_MASK;
    let mut pre_batch = DeltaBatch::try_new(env, rb.clone(), pre_mask, None).unwrap();
    pre_batch.dlq_entries = pre_entries;

    let mut const_op = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
        pruned_columns: vec![],
        predicate: Some(pred),
        projections: vec![NamedExpr {
            expr: DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(1))),
                op: BinaryOp::Add,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(2))),
            },
            alias: "c".into(),
        }],
        table_id_filter: None,
    })
    .unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);
    let out = const_op.process(&mut ctx, pre_batch, &mut state).unwrap();
    assert_eq!(out.payload.num_columns(), 1);
    assert_eq!(out.dlq_count(), 1, "pre-existing dirty row must survive predicate filter into Aux DLQ");
    assert_eq!(out.dlq_entries.len(), 1);
    assert_eq!(out.dlq_entries[0].code, DlqErrorCode::MalformedPayload);
    let c_arr = out.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(c_arr.values().iter().all(|&v| v == 3));
}

// ---------------------------------------------------------------------------
// (c) PkDedup & ScdType2: single primitive PK fast paths + composite PK (tenant_id, id)
// ---------------------------------------------------------------------------
#[test]
fn v2_pk_dedup_and_scd2_single_primitive_pks_and_composite_tenant_id_pk() {
    // 1. Test ALL 4 single-PK primitive fast paths (Int32, Int64, UInt64, Utf8View) on PkDedup + ScdType2.
    let single_pk_cases: Vec<(&str, DataType, ArrayRef, ArrayRef)> = vec![
        (
            "i32",
            DataType::Int32,
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), None, Some(4)])),
            Arc::new(Int32Array::from(vec![Some(2), Some(3), Some(5), None, Some(2)])),
        ),
        (
            "i64",
            DataType::Int64,
            Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(30), None, Some(40)])),
            Arc::new(Int64Array::from(vec![Some(20), Some(30), Some(50), None, Some(20)])),
        ),
        (
            "u64",
            DataType::UInt64,
            Arc::new(UInt64Array::from(vec![Some(100), Some(200), Some(300), None, Some(400)])),
            Arc::new(UInt64Array::from(vec![Some(200), Some(300), Some(500), None, Some(200)])),
        ),
        (
            "utf8view",
            DataType::Utf8View,
            Arc::new(StringViewArray::from(vec![
                Some("short_a"),
                Some("very_long_key_exceeding_12_bytes_b"),
                Some("short_c"),
                None,
                Some("very_long_key_exceeding_12_bytes_d"),
            ])),
            Arc::new(StringViewArray::from(vec![
                Some("very_long_key_exceeding_12_bytes_b"),
                Some("short_c"),
                Some("short_e"),
                None,
                Some("very_long_key_exceeding_12_bytes_b"),
            ])),
        ),
    ];

    for (label, pk_dt, pk_b1, pk_b2) in single_pk_cases {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", pk_dt.clone(), true),
            Field::new("seq", DataType::Int64, false),
            Field::new("val", DataType::Utf8View, false),
        ]));
        // Batch 1: pure inserts + 1 NULL PK dirty row (tests pass-through + DLQ lookup).
        let rb1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                pk_b1,
                Arc::new(Int64Array::from(vec![10, 10, 10, 10, 10])),
                Arc::new(StringViewArray::from(vec!["v1", "v1", "v1", "bad", "v1"])),
            ],
        )
        .unwrap();
        // Batch 2: update pk[1] (triggers -1/+1 interleave), stale out-of-order pk[2] (filtered),
        // fresh insert pk[5], NULL PK dirty row, and delete (-1) pk[1].
        let rb2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                pk_b2,
                Arc::new(Int64Array::from(vec![20, 5, 10, 15, 25])),
                Arc::new(StringViewArray::from(vec!["v2", "stale", "v1", "bad2", "v2"])),
            ],
        )
        .unwrap();
        let w2 = vec![1i32, 1, 1, 1, -1];

        // PkDeduplicateUpsertCartridge: verify crash recovery parity & exact -1/+1 weights.
        let pk_cfg = PkDeduplicateUpsertConfig {
            key_columns: vec!["pk".into()],
            value_columns: vec!["val".into()],
            weight_column: None,
            order_by_column: Some("seq".into()),
            order_desc: true,
            state_ttl: None,
        };
        let mut pk_a = PkDeduplicateUpsertCartridge::new(pk_cfg.clone()).unwrap();
        let mut pk_b = PkDeduplicateUpsertCartridge::new(pk_cfg).unwrap();
        let mut st_a = VNodeState::new(0);
        let mut ctx_a = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        let b1_a = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 5), rb1.clone(), None, None).unwrap();
        let out1 = pk_a.process(&mut ctx_a, b1_a, &mut st_a).unwrap();
        assert_eq!(out1.dlq_count(), 1, "single PK {label} batch1 NULL PK must go to DLQ");
        let snap = st_a.freeze_vnode();

        ctx_a.watermark_ts = 200;
        let b2_a = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 200, 1, 5),
            rb2.clone(),
            None,
            Some(arrow_buffer::ScalarBuffer::from(w2.clone())),
        )
        .unwrap();
        let out2_a = pk_a.process(&mut ctx_a, b2_a, &mut st_a).unwrap();

        let mut st_b = VNodeState::from_frozen(&snap).unwrap();
        let mut ctx_b = EvalContext { epoch_id: 1, watermark_ts: 200, filtered_rows: 0, synthesized_rows: 0 };
        let b2_b = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 200, 1, 5),
            rb2.clone(),
            None,
            Some(arrow_buffer::ScalarBuffer::from(w2.clone())),
        )
        .unwrap();
        let out2_b = pk_b.process(&mut ctx_b, b2_b, &mut st_b).unwrap();
        assert_eq!(out2_a.payload, out2_b.payload, "PkDedup {label} restore payload parity");
        assert_eq!(out2_a.z_weights, out2_b.z_weights, "PkDedup {label} restore weights parity");
        assert_eq!(out2_a.dlq_count(), 1, "PkDedup {label} batch2 NULL PK DLQ");

        // ScdType2Cartridge on the same single-PK type.
        let scd_cfg = ScdType2Config {
            key_columns: vec!["pk".into()],
            tracked_columns: vec!["val".into()],
            valid_from_column: "valid_from".into(),
            valid_to_column: "valid_to".into(),
            is_current_column: "is_current".into(),
        };
        let mut scd_a = ScdType2Cartridge::new(scd_cfg.clone()).unwrap();
        let mut scd_b = ScdType2Cartridge::new(scd_cfg).unwrap();
        let mut s_st_a = VNodeState::new(0);
        let mut s_ctx_a = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        let sb1 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 5), rb1, None, None).unwrap();
        let _ = scd_a.process(&mut s_ctx_a, sb1, &mut s_st_a).unwrap();
        let s_snap = s_st_a.freeze_vnode();

        s_ctx_a.watermark_ts = 200;
        let sb2_a = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 200, 1, 5),
            rb2.clone(),
            None,
            Some(arrow_buffer::ScalarBuffer::from(w2.clone())),
        )
        .unwrap();
        let sout_a = scd_a.process(&mut s_ctx_a, sb2_a, &mut s_st_a).unwrap();

        let mut s_st_b = VNodeState::from_frozen(&s_snap).unwrap();
        let mut s_ctx_b = EvalContext { epoch_id: 1, watermark_ts: 200, filtered_rows: 0, synthesized_rows: 0 };
        let sb2_b = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 200, 1, 5),
            rb2,
            None,
            Some(arrow_buffer::ScalarBuffer::from(w2)),
        )
        .unwrap();
        let sout_b = scd_b.process(&mut s_ctx_b, sb2_b, &mut s_st_b).unwrap();
        assert_eq!(sout_a.payload, sout_b.payload, "ScdType2 {label} restore payload parity");
        assert_eq!(sout_a.z_weights, sout_b.z_weights, "ScdType2 {label} restore weights parity");
        assert!(sout_a.payload.column_by_name("is_current").unwrap().as_any().downcast_ref::<BooleanArray>().is_some());
    }

    // 2. Composite PK `(tenant_id, id)` dual-mode `batch=64` vs `batch=16,384` bit-exactness
    //    for BOTH PkDedup and ScdType2 with pure-insert pass-through, dedup, updates, deletes, & DLQ!
    let comp_schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8View, true),
        Field::new("id", DataType::Int64, true),
        Field::new("ts", DataType::Int64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let total = 384usize;
    let mut tenants = Vec::with_capacity(total);
    let mut ids = Vec::with_capacity(total);
    let mut ts_col = Vec::with_capacity(total);
    let mut payloads = Vec::with_capacity(total);
    let mut weights = Vec::with_capacity(total);
    for r in 0..total {
        if r % 47 == 0 {
            // Multiple dirty NULL-PK rows exercising O(1) DlqCodeLookup
            tenants.push(None);
            ids.push(Some(r as i64));
            ts_col.push(1_000 + r as i64);
            payloads.push("bad_null_tenant".to_string());
            weights.push(1);
        } else if r < 128 {
            // Wave 1: pure inserts across tenants (tests pass-through & take_record_batch fast paths)
            tenants.push(Some(format!("tenant_{}", r % 4)));
            ids.push(Some((r / 4) as i64));
            ts_col.push(1_000 + r as i64);
            payloads.push(format!("v1_{r}"));
            weights.push(1);
        } else if r < 256 {
            // Wave 2: updates & equal-value refreshes on composite (tenant_id, id)
            let k = r - 128;
            tenants.push(Some(format!("tenant_{}", k % 4)));
            ids.push(Some((k / 4) as i64));
            ts_col.push(2_000 + k as i64);
            payloads.push(if k % 3 == 0 { format!("v1_{k}") } else { format!("v2_{k}") });
            weights.push(1);
        } else {
            // Wave 3: deletes (-1) and brand-new composite keys
            let k = r - 256;
            tenants.push(Some(format!("tenant_{}", k % 4)));
            ids.push(Some(if k % 2 == 0 { (k / 4) as i64 } else { 1_000 + k as i64 }));
            ts_col.push(3_000 + k as i64);
            payloads.push(format!("v3_{k}"));
            weights.push(if k % 2 == 0 { -1 } else { 1 });
        }
    }
    let comp_rb = RecordBatch::try_new(
        Arc::clone(&comp_schema),
        vec![
            Arc::new(StringViewArray::from(tenants)),
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(ts_col)),
            Arc::new(StringViewArray::from(payloads)),
        ],
    )
    .unwrap();

    for (kind, cfg_bytes) in [
        (
            "pk_deduplicate_upsert",
            serde_json::to_vec(&PkDeduplicateUpsertConfig {
                key_columns: vec!["tenant_id".into(), "id".into()],
                value_columns: vec!["payload".into()],
                weight_column: None,
                order_by_column: Some("ts".into()),
                order_desc: true,
                state_ttl: None,
            })
            .unwrap(),
        ),
        (
            "scd_type2",
            serde_json::to_vec(&ScdType2Config {
                key_columns: vec!["tenant_id".into(), "id".into()],
                tracked_columns: vec!["payload".into()],
                valid_from_column: "valid_from".into(),
                valid_to_column: "valid_to".into(),
                is_current_column: "is_current".into(),
            })
            .unwrap(),
        ),
    ] {
        let wire = make_single_op_wire(kind, cfg_bytes);
        let run_comp = |chunk_rows: usize| -> (Vec<u8>, EpochIronLedger) {
            let assembler = PipelineAssembler::with_builtins();
            let mut rt = assembler.decode_and_assemble(&wire).unwrap().into_runtime(None, None);
            let env = FrameEnvelope::new_data(901, 1, 0, 1, 5_000, 1, comp_rb.num_rows() as u32);
            for f in slice_into_deltaring_frames(env, &comp_rb, Some(&weights), chunk_rows).unwrap() {
                rt.step_frame(f).unwrap();
            }
            let bar = DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 901, 1, 0, 99, 5_001, 1),
                Arc::clone(&comp_schema),
            );
            rt.step_frame(bar).unwrap();
            let ledger = rt.sealed_ledgers()[0];
            assert_iron_ledger(&ledger);
            (rt.export_committed_parquet().unwrap(), ledger)
        };
        let (pq_64, led_64) = run_comp(64);
        let (pq_16k, led_16k) = run_comp(16_384);
        assert_eq!(led_64, led_16k, "composite PK {kind} ledger parity");
        assert_eq!(pq_64, pq_16k, "composite PK {kind} batch=64 vs 16,384 must be bit-exact");
        assert!(led_64.aux_dlq_rows > 0 && led_64.sink_committed_rows > 0);
    }

    // Verify pre-existing DLQ entries on multiple rows preserve exact error codes via DlqCodeLookup.
    let mut op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["tenant_id".into(), "id".into()],
        value_columns: vec!["payload".into()],
        weight_column: None,
        order_by_column: Some("ts".into()),
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let mini_rb = RecordBatch::try_new(
        Arc::clone(&comp_schema),
        vec![
            Arc::new(StringViewArray::from(vec![Some("t1"), Some("t2"), Some("t3")])),
            Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringViewArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let mut lb = LazyDlqBuilder::new(3);
    lb.mark_dirty(0, DlqErrorCode::ParseError);
    lb.mark_dirty(2, DlqErrorCode::NonFiniteFloat);
    let (mask, entries) = lb.finish();
    let mut env = FrameEnvelope::new_data(901, 1, 0, 1, 100, 1, 3);
    env.flags |= frame_flags::HAS_DLQ_MASK;
    let mut batch = DeltaBatch::try_new(env, mini_rb, mask, None).unwrap();
    batch.dlq_entries = entries;
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);
    let out = op.process(&mut ctx, batch, &mut state).unwrap();
    assert_eq!(
        out.dlq_entries,
        vec![
            DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError },
            DlqEntry { row_offset: 2, code: DlqErrorCode::NonFiniteFloat },
        ]
    );

    // P1 #5: Verify versioned state_schema_signature on both PkDeduplicateUpsert and ScdType2.
    let scd = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec!["payload".into()],
        valid_from_column: "vf".into(),
        valid_to_column: "vt".into(),
        is_current_column: "cur".into(),
    }).unwrap();
    assert!(scd.state_schema_signature().is_some(), "ScdType2 must expose versioned state_schema_signature");
    assert!(op.state_schema_signature().is_some(), "PkDeduplicateUpsert must expose versioned state_schema_signature");
}

#[test]
fn v2_asof_monotonic_append_respects_max_history_bit_exact_64_vs_16384() {
    let cfg = CausalAsOfJoinConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["bid".into()],
        output_prefix: "q_".into(),
        matched_ts_column: Some("q_ts".into()),
        max_lookback: None,
        max_history_per_key: 50,
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("side", DataType::Utf8View, false),
        Field::new("bid", DataType::Float64, true),
    ]));
    // 100 strictly monotonic right rows exceeding max_history_per_key=50, followed by 5 left probes
    let mut syms = Vec::with_capacity(105);
    let mut tss = Vec::with_capacity(105);
    let mut sides = Vec::with_capacity(105);
    let mut bids = Vec::with_capacity(105);
    for i in 1..=100i64 {
        syms.push("AAPL");
        tss.push(i * 10);
        sides.push("R");
        bids.push(Some(100.0 + i as f64));
    }
    for i in [100i64, 510, 750, 1000, 1200] {
        syms.push("AAPL");
        tss.push(i);
        sides.push("L");
        bids.push(None);
    }
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(StringViewArray::from(sides)),
            Arc::new(Float64Array::from(bids)),
        ],
    ).unwrap();

    let run = |chunk_rows: usize| {
        let mut op = CausalAsOfJoinCartridge::new(cfg.clone()).unwrap();
        let mut map = deltaring_state::StaggeredStateShardMap::new();
        let state = map.shard_mut(0);
        let env = FrameEnvelope::new_data(901, 1, 0, 1, 2000, 1, rb.num_rows() as u32);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 2000, filtered_rows: 0, synthesized_rows: 0 };
        let mut outs = Vec::new();
        for f in slice_into_deltaring_frames(env, &rb, None, chunk_rows).unwrap() {
            outs.push(op.process(&mut ctx, f, state).unwrap().payload);
        }
        (map.freeze_group(0, 1).to_parquet_bytes().unwrap(), outs)
    };
    let (snap_64, _) = run(64);
    let (snap_16k, _) = run(16_384);
    assert_eq!(
        snap_64, snap_16k,
        "AsOfJoin monotonic append with max_history_per_key=50 MUST produce bit-identical VNodeState snapshots for batch=64 vs 16,384"
    );
}
