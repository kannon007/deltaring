//! Round-1 audit regressions for `deltaring-plan` (#186 P0 #4, P1 #5, P1 #7):
//! - P0 #4: Duplicate cross-table `<=`/`>=` rejection in SQL `AS OF JOIN`.
//! - P1 #5: Widened common supertype & `FaultSet` DLQ tracking in `CASE` / `COALESCE`.
//! - P1 #7: `EventTimeWindowCartridge` `WindowKind::Sliding` near `i64::MAX`/`i64::MIN` clamping.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_plan::{
    DlqSafeExpr, EventTimeWindowCartridge, EventTimeWindowConfig, LiteralValue, NamedExpr,
    VectorProjectFilterCartridge, VectorProjectFilterConfig, WindowAggKind, WindowKind,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn run_vpf(cfg: VectorProjectFilterConfig, rb: RecordBatch) -> DeltaBatch {
    let mut op = VectorProjectFilterCartridge::new(cfg).expect("vpf");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32);
    let batch = DeltaBatch::try_new(env, rb, None, None).unwrap();
    op.process(&mut ctx, batch, &mut state).unwrap()
}

#[cfg(feature = "sql-compiler")]
#[test]
fn p0_4_sql_asof_rejects_duplicate_causal_inequality_predicates() {
    use deltaring_plan::{PlanError, SqlCompiler};

    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("qty", DataType::Float64, false),
    ]));
    let quotes_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("bid", DataType::Float64, false),
    ]));

    let mut compiler = SqlCompiler::new();
    compiler.register_table_with_id("orders", 1, orders_schema);
    compiler.register_table_with_id("quotes", 2, quotes_schema);

    // Valid single causal predicate succeeds.
    compiler
        .compile_sql(
            1,
            "asof_ok",
            1,
            "SELECT l.sym, l.ts, r.bid FROM orders l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts",
        )
        .expect("single causal predicate must compile");

    // Duplicate cross-table <= on different column MUST be rejected (no silent overwrite of causal_ts_col).
    let err1 = compiler
        .compile_sql(
            1,
            "asof_dup_col",
            1,
            "SELECT l.sym, l.ts, r.bid FROM orders l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts AND r.seq <= l.seq",
        )
        .expect_err("duplicate causal inequality must be rejected");
    assert!(matches!(err1, PlanError::SqlCompile(ref m) if m.contains("exactly one causal")));

    // Duplicate cross-table <=/>= via MATCH_CONDITION + ON MUST also be rejected.
    let err2 = compiler
        .compile_sql(
            1,
            "asof_dup_mc",
            1,
            "SELECT l.sym, l.ts, r.bid FROM orders l AS OF JOIN quotes r MATCH_CONDITION(r.ts <= l.ts) ON l.sym = r.sym AND l.seq >= r.seq",
        )
        .expect_err("duplicate causal inequality across MATCH_CONDITION and ON must be rejected");
    assert!(matches!(err2, PlanError::SqlCompile(ref m) if m.contains("exactly one causal")));
}

#[cfg(feature = "sql-compiler")]
#[test]
fn p1_5_sql_case_and_coalesce_widen_mixed_numerics_without_truncation() {
    use arrow_array::Int32Array;
    use deltaring_plan::{PipelineAssembler, SqlCompiler};

    let schema = Arc::new(Schema::new(vec![
        Field::new("price", DataType::Float64, false),
        Field::new("i32_col", DataType::Int32, true),
        Field::new("i64_col", DataType::Int64, true),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("ticks", Arc::clone(&schema));

    let sql = "SELECT CASE WHEN price > 100.0 THEN 0 ELSE price END AS adj_px, COALESCE(i32_col, i64_col) AS widened_id FROM ticks";
    let topo = compiler.compile_sql(1, "case_widen", 1, sql).expect("compile");
    let mut assembled = PipelineAssembler::with_builtins().assemble(&topo).expect("assemble");

    let big_i64 = i64::from(i32::MAX) + 500;
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float64Array::from(vec![12.75, 150.0, 99.5])),
            Arc::new(Int32Array::from(vec![Some(7), None, Some(-3)])),
            Arc::new(Int64Array::from(vec![Some(999), Some(big_i64), Some(42)])),
        ],
    )
    .unwrap();
    let batch = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), rb, None, None).unwrap();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let out = assembled.operators[0].process(&mut ctx, batch, &mut state).unwrap();

    assert_eq!(out.dlq_count(), 0);
    assert_eq!(out.payload.column(0).data_type(), &DataType::Float64);
    assert_eq!(out.payload.column(1).data_type(), &DataType::Int64);
    let adj = out.payload.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    let wid = out.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((adj.value(0), adj.value(1), adj.value(2)), (12.75, 0.0, 99.5));
    assert_eq!((wid.value(0), wid.value(1), wid.value(2)), (7, big_i64, -3));
}

#[test]
fn p1_5_case_coalesce_decimal_widening_overflow_and_non_finite_fault_isolation() {
    // 1. Mixed Decimal128(38, 2) + Decimal128(10, 4) -> widens to Decimal128(38, 4).
    //    Row 0 fits (123.45 -> 123.4500), Row 1 overflows scale +2 (10^36 * 100 > 10^38) -> DLQ!
    // 2. Fallback cast failure in COALESCE(i64_col, str_col): row 0 short-circuits on valid i64,
    //    row 1 falls through to unparseable str -> DLQ CastOrNumericOverflow!
    // 3. NonFiniteFloat in CASE branch: taken NaN -> DLQ NonFiniteFloat; untaken NaN -> short-circuited!
    let schema = Arc::new(Schema::new(vec![
        Field::new("d_big", DataType::Decimal128(38, 2), true),
        Field::new("d_fine", DataType::Decimal128(10, 4), true),
        Field::new("i64_col", DataType::Int64, true),
        Field::new("str_col", DataType::Utf8View, true),
        Field::new("px", DataType::Float64, false),
    ]));
    let overflow_d38: i128 = 10_i128.pow(36);
    let d_big = Decimal128Array::from(vec![Some(12_345_i128), Some(overflow_d38), None])
        .with_precision_and_scale(38, 2)
        .unwrap();
    let d_fine = Decimal128Array::from(vec![Some(10_000_i128), Some(20_000_i128), Some(51_234_i128)])
        .with_precision_and_scale(10, 4)
        .unwrap();
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(d_big),
            Arc::new(d_fine),
            Arc::new(Int64Array::from(vec![Some(10), Some(20), None])),
            Arc::new(StringViewArray::from(vec![Some("bad_untaken"), Some("55"), Some("not_int")])),
            Arc::new(Float64Array::from(vec![1.5, 2.5, f64::NAN])),
        ],
    )
    .unwrap();

    // Test A: Decimal128 widening + overflow DLQ on row 1, clean value on rows 0 & 2.
    let out_dec = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["d_big".into(), "d_fine".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("d_big".into()),
                    DlqSafeExpr::Column("d_fine".into()),
                ]),
                alias: "d_out".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert_eq!(out_dec.payload.column(0).data_type(), &DataType::Decimal128(38, 4));
    assert!(out_dec.is_row_valid(0));
    assert!(!out_dec.is_row_valid(1), "overflowing Decimal128 coercion must DLQ row 1");
    assert!(out_dec.is_row_valid(2));
    assert_eq!(out_dec.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    let dec_out = out_dec.payload.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(dec_out.value(0), 1_234_500_i128);
    assert_eq!(dec_out.value(2), 51_234_i128);

    // Test B: Fallback coercion failure in COALESCE(i64_col, str_col) faults ONLY when taken (row 2).
    let out_cast = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["i64_col".into(), "str_col".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("i64_col".into()),
                    DlqSafeExpr::Column("str_col".into()),
                ]),
                alias: "c_out".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_cast.is_row_valid(0), "untaken bad cast on row 0 must short-circuit");
    assert!(out_cast.is_row_valid(1));
    assert!(!out_cast.is_row_valid(2), "taken bad cast on row 2 must DLQ");
    assert_eq!(out_cast.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);

    // Test C: NonFiniteFloat in taken CASE ELSE branch -> DLQ NonFiniteFloat.
    let out_nan = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["i64_col".into(), "px".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Case {
                    when_then: vec![(
                        DlqSafeExpr::IsNotNull(Box::new(DlqSafeExpr::Column("i64_col".into()))),
                        DlqSafeExpr::Literal(LiteralValue::Int64(0)),
                    )],
                    else_expr: Some(Box::new(DlqSafeExpr::Column("px".into()))),
                },
                alias: "f_out".into(),
            }],
            table_id_filter: None,
        },
        rb,
    );
    assert!(out_nan.is_row_valid(0));
    assert!(out_nan.is_row_valid(1));
    assert!(!out_nan.is_row_valid(2), "taken NaN float in CASE branch must DLQ");
    assert_eq!(out_nan.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
}

#[test]
fn p1_7_sliding_event_time_window_handles_near_i64_max_without_dropping_or_inverting() {
    let cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Sliding { size: 100, slide: 50 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let mut op = EventTimeWindowCartridge::new(cfg).unwrap();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };

    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL"])),
            Arc::new(Int64Array::from(vec![i64::MAX - 5])),
            Arc::new(Float64Array::from(vec![42.0])),
        ],
    )
    .unwrap();
    let batch = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1),
        rb,
        None,
        Some(ScalarBuffer::from(vec![1i32])),
    )
    .unwrap();
    let out = op.process(&mut ctx, batch, &mut state).unwrap();
    assert_eq!(out.dlq_count(), 0);

    // Advance watermark to i64::MAX -> both clamped sliding panes must flush with w_start < w_end == i64::MAX!
    let flushed = op.on_watermark(&mut ctx, i64::MAX, 0, &mut state).unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].num_rows(), 2, "both sliding panes near i64::MAX must be emitted");
    let starts = flushed[0].payload.column_by_name("window_start").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    let ends = flushed[0].payload.column_by_name("window_end").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    let sums = flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    for r in 0..2 {
        assert!(starts.value(r) < ends.value(r), "window must not be inverted");
        assert_eq!(ends.value(r), i64::MAX);
        assert_eq!(sums.value(r), 42.0);
    }
}
