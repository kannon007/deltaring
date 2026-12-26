//! Round-2 Unit `R2-U1-kernel-wasm-plan` Architectural Fix Regression Suite:
//! - `K-P1-1`: WASM ABI v2 referenced-slice compaction + batch-wide cumulative readback byte cap
//!   (`WasmError::MemoryBounds`), transactional rollback of `batch_readback_bytes` on partial-tile
//!   multi-column failure, DLQ isolation, and per-batch counter reset.
//! - `K-P1-3`: Lossless type-widening & fail-closed `eval_list_contains` (`Int8..64`/`UInt8..64`,
//!   `Float32`/`Float64`, checked-rescaled `Decimal128`, `Date32/64`, `Time32/64`, `Timestamp`,
//!   `Binary*`/`FixedSizeBinary`, `Boolean`, `Utf8*`, `Dictionary`, `List<Null>`, and fail-closed
//!   `PlanError::ExprEval` on unsupported/mixed pairs).
//! - `R2K-P1-1`: `AS OF JOIN` skips `PushDownFilter` so right-side `WHERE` predicates (`r.px > 10.0`,
//!   `l.px > 5.0 AND r.px > 10.0`, `r.sym IS NOT NULL`, `r.sym IS NULL`, `r.sym = 'AAPL'`) evaluate
//!   strictly post-join with zero stale-quote lookback corruption, zero unmatched-NULL leaks, and
//!   bit-exact `batch=64 == batch=16,384` determinism.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, DictionaryArray, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeListArray, ListArray,
    NullArray, RecordBatch, StringArray, StringViewArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_plan::{DlqSafeExpr, LiteralValue, PlanError, ScalarFunc};

fn mk_batch(cols: Vec<(&str, ArrayRef)>) -> DeltaBatch {
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
        .collect();
    let arrays: Vec<ArrayRef> = cols.into_iter().map(|(_, a)| a).collect();
    let rows = arrays[0].len();
    let rb = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, rows as u32), rb, None, None)
        .unwrap()
}

fn mk_list(values: ArrayRef, offsets: Vec<i32>, nulls: Option<NullBuffer>) -> ArrayRef {
    let field = Arc::new(Field::new("item", values.data_type().clone(), true));
    Arc::new(ListArray::new(field, OffsetBuffer::new(offsets.into()), values, nulls))
}

fn eval_lc_col(list: ArrayRef, needle: ArrayRef) -> Result<Vec<Option<bool>>, PlanError> {
    let mut batch = mk_batch(vec![("l", list), ("n", needle)]);
    let expr = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::ListContains,
        args: vec![DlqSafeExpr::Column("l".into()), DlqSafeExpr::Column("n".into())],
    };
    let out = expr.evaluate(&mut batch)?;
    assert_eq!(batch.dlq_count(), 0);
    Ok(out.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect())
}

fn eval_lc_lit(list: ArrayRef, lit: LiteralValue) -> Result<Vec<Option<bool>>, PlanError> {
    let mut batch = mk_batch(vec![("l", list)]);
    let expr = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::ListContains,
        args: vec![DlqSafeExpr::Column("l".into()), DlqSafeExpr::Literal(lit)],
    };
    let out = expr.evaluate(&mut batch)?;
    assert_eq!(batch.dlq_count(), 0);
    Ok(out.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect())
}

#[test]
fn k_p1_3_list_contains_lossless_widening_and_all_supported_types() {
    // 1. List<Int32> vs Int64 (array & scalar, with NULLs)
    let list_i32 = mk_list(
        Arc::new(Int32Array::from(vec![Some(-5), Some(10), None, Some(42)])),
        vec![0, 2, 4, 4],
        Some(NullBuffer::from(vec![true, true, false])),
    );
    let needle_i64 = Arc::new(Int64Array::from(vec![Some(10), Some(42), Some(10)])) as ArrayRef;
    assert_eq!(eval_lc_col(Arc::clone(&list_i32), needle_i64).unwrap(), vec![Some(true), Some(true), None]);
    assert_eq!(eval_lc_lit(Arc::clone(&list_i32), LiteralValue::Int64(-5)).unwrap(), vec![Some(true), Some(false), None]);
    assert_eq!(
        eval_lc_col(Arc::clone(&list_i32), Arc::new(Int64Array::from(vec![None, Some(99), Some(1)]))).unwrap(),
        vec![None, Some(false), None]
    );

    // 2. List<UInt64> vs Int64 (u64::MAX must NEVER collide with -1i64 under i128 widening!)
    let list_u64 = mk_list(
        Arc::new(UInt64Array::from(vec![u64::MAX, 42, 0])),
        vec![0, 2, 3],
        None,
    );
    assert_eq!(
        eval_lc_col(Arc::clone(&list_u64), Arc::new(Int64Array::from(vec![-1, 0]))).unwrap(),
        vec![Some(false), Some(true)]
    );
    assert_eq!(
        eval_lc_lit(list_u64, LiteralValue::Int64(42)).unwrap(),
        vec![Some(true), Some(false)]
    );

    // 3. Cross-width signed/unsigned integers (Int8/16 vs UInt8/16/32) + LargeList
    let list_i8 = mk_list(Arc::new(Int8Array::from(vec![-1i8, 7, 127])), vec![0, 3], None);
    assert_eq!(eval_lc_col(list_i8, Arc::new(UInt32Array::from(vec![127u32]))).unwrap(), vec![Some(true)]);
    let list_u16 = mk_list(Arc::new(UInt16Array::from(vec![300u16, 500])), vec![0, 2], None);
    assert_eq!(eval_lc_col(list_u16, Arc::new(Int16Array::from(vec![500i16]))).unwrap(), vec![Some(true)]);
    let list_u8 = mk_list(Arc::new(UInt8Array::from(vec![1u8, 255])), vec![0, 2], None);
    assert_eq!(eval_lc_col(list_u8, Arc::new(Int32Array::from(vec![255i32]))).unwrap(), vec![Some(true)]);
    let large_list = Arc::new(LargeListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::new(vec![0i64, 2, 3].into()),
        Arc::new(Int32Array::from(vec![10, 20, 30])),
        None,
    )) as ArrayRef;
    assert_eq!(eval_lc_lit(large_list, LiteralValue::Int64(20)).unwrap(), vec![Some(true), Some(false)]);

    // 4. List<Float32> vs Float64 (IEEE equality: -0.0 == 0.0, NaN != NaN)
    let list_f32 = mk_list(
        Arc::new(Float32Array::from(vec![1.5f32, -0.0, f32::NAN])),
        vec![0, 2, 3],
        None,
    );
    assert_eq!(
        eval_lc_col(Arc::clone(&list_f32), Arc::new(Float64Array::from(vec![0.0f64, f64::NAN]))).unwrap(),
        vec![Some(true), Some(false)]
    );
    assert_eq!(eval_lc_lit(list_f32, LiteralValue::Float64(1.5)).unwrap(), vec![Some(true), Some(false)]);

    // 5. List<Decimal128(10,2)> vs Decimal128(12,4) (and reverse scale direction)
    let dec_elems = Decimal128Array::from(vec![Some(12_345i128), Some(-500), Some(0)])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let list_dec = mk_list(Arc::new(dec_elems), vec![0, 2, 3], None);
    let dec_needle_match = Decimal128Array::from(vec![Some(1_234_500i128), Some(0)])
        .with_precision_and_scale(12, 4)
        .unwrap();
    assert_eq!(eval_lc_col(Arc::clone(&list_dec), Arc::new(dec_needle_match)).unwrap(), vec![Some(true), Some(true)]);
    let dec_needle_frac = Decimal128Array::from(vec![Some(1_234_501i128), Some(-50_000)])
        .with_precision_and_scale(12, 4)
        .unwrap();
    assert_eq!(eval_lc_col(Arc::clone(&list_dec), Arc::new(dec_needle_frac)).unwrap(), vec![Some(false), Some(false)]);
    assert_eq!(
        eval_lc_lit(Arc::clone(&list_dec), LiteralValue::Decimal128 { value: -5, precision: 8, scale: 0 }).unwrap(),
        vec![Some(true), Some(false)]
    );

    // 6. Temporal types: Date32, Date64, Time32(Second), Time64(Microsecond), Timestamp(Microsecond, UTC & None)
    let list_d32 = mk_list(Arc::new(Date32Array::from(vec![19_000, 19_001])), vec![0, 2], None);
    assert_eq!(eval_lc_lit(Arc::clone(&list_d32), LiteralValue::Date32(19_001)).unwrap(), vec![Some(true)]);
    assert_eq!(eval_lc_col(list_d32, Arc::new(Date32Array::from(vec![19_002]))).unwrap(), vec![Some(false)]);

    let list_d64 = mk_list(Arc::new(Date64Array::from(vec![86_400_000])), vec![0, 1], None);
    assert_eq!(eval_lc_col(list_d64, Arc::new(Date64Array::from(vec![86_400_000]))).unwrap(), vec![Some(true)]);

    let list_t32 = mk_list(Arc::new(Time32SecondArray::from(vec![3600, 7200])), vec![0, 2], None);
    assert_eq!(eval_lc_col(list_t32, Arc::new(Time32SecondArray::from(vec![7200]))).unwrap(), vec![Some(true)]);

    let list_t64 = mk_list(Arc::new(Time64MicrosecondArray::from(vec![1_000_000])), vec![0, 1], None);
    assert_eq!(eval_lc_col(list_t64, Arc::new(Time64MicrosecondArray::from(vec![1_000_000]))).unwrap(), vec![Some(true)]);

    let ts_utc = TimestampMicrosecondArray::from(vec![1_700_000_000_000_000]).with_timezone("UTC");
    let list_ts_utc = mk_list(Arc::new(ts_utc), vec![0, 1], None);
    let needle_ts_utc = TimestampMicrosecondArray::from(vec![1_700_000_000_000_000]).with_timezone("UTC");
    assert_eq!(eval_lc_col(list_ts_utc, Arc::new(needle_ts_utc)).unwrap(), vec![Some(true)]);

    let list_ts_naive = mk_list(Arc::new(TimestampMicrosecondArray::from(vec![500, 900])), vec![0, 2], None);
    assert_eq!(eval_lc_lit(list_ts_naive, LiteralValue::TimestampMicros(900)).unwrap(), vec![Some(true)]);

    // 7. BinaryView vs Binary & LargeBinary vs FixedSizeBinary
    let list_bv = mk_list(Arc::new(BinaryViewArray::from(vec![b"abcd".as_slice(), b"efgh".as_slice()])), vec![0, 2], None);
    assert_eq!(eval_lc_col(Arc::clone(&list_bv), Arc::new(BinaryArray::from(vec![b"efgh".as_slice()]))).unwrap(), vec![Some(true)]);
    let list_lb = mk_list(Arc::new(LargeBinaryArray::from(vec![b"wxyz".as_slice()])), vec![0, 1], None);
    let fsb = FixedSizeBinaryArray::try_from_iter([b"wxyz".as_slice()].into_iter()).unwrap();
    assert_eq!(eval_lc_col(list_lb, Arc::new(fsb)).unwrap(), vec![Some(true)]);

    // 8. Boolean & Dictionary<Utf8View>
    let list_bool = mk_list(Arc::new(BooleanArray::from(vec![true, false, false])), vec![0, 2, 3], None);
    assert_eq!(eval_lc_lit(list_bool, LiteralValue::Boolean(true)).unwrap(), vec![Some(true), Some(false)]);
    let list_str = mk_list(Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])), vec![0, 2, 3], None);
    let dict_needle = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1)]),
        Arc::new(StringViewArray::from(vec![Some("alpha"), None])),
    )
    .unwrap();
    assert_eq!(eval_lc_col(list_str, Arc::new(dict_needle)).unwrap(), vec![Some(true), None]);

    // 9. DataType::Null list elements -> valid SQL false (with 3-valued NULL preservation)
    let list_null = mk_list(
        Arc::new(NullArray::new(2)),
        vec![0, 2, 2, 2],
        Some(NullBuffer::from(vec![true, true, false])),
    );
    assert_eq!(
        eval_lc_col(list_null, Arc::new(Int64Array::from(vec![Some(1), None, Some(1)]))).unwrap(),
        vec![Some(false), None, None]
    );
}

#[test]
fn k_p1_3_list_contains_fails_closed_on_incompatible_pairs() {
    // 1. List<Int64> vs Utf8
    let list_i64 = mk_list(Arc::new(Int64Array::from(vec![1, 2])), vec![0, 2], None);
    assert!(matches!(
        eval_lc_lit(Arc::clone(&list_i64), LiteralValue::Utf8("1".into())),
        Err(PlanError::ExprEval(_))
    ));

    // 2. Mixed int/float fails closed
    assert!(matches!(
        eval_lc_lit(list_i64, LiteralValue::Float64(1.0)),
        Err(PlanError::ExprEval(_))
    ));

    // 3. Cross-unit Timestamp fails closed
    let list_ts_us = mk_list(
        Arc::new(TimestampMicrosecondArray::from(vec![1_000]).with_timezone("UTC")),
        vec![0, 1],
        None,
    );
    let needle_ts_ms = TimestampMillisecondArray::from(vec![1]).with_timezone("UTC");
    assert!(matches!(
        eval_lc_col(Arc::clone(&list_ts_us), Arc::new(needle_ts_ms)),
        Err(PlanError::ExprEval(_))
    ));

    // 4. Cross-timezone Timestamp fails closed
    let needle_ts_naive = TimestampMicrosecondArray::from(vec![1_000]);
    assert!(matches!(
        eval_lc_col(list_ts_us, Arc::new(needle_ts_naive)),
        Err(PlanError::ExprEval(_))
    ));

    // 5. Cross-unit Time32 & Date32 vs Date64 fail closed
    let list_t32_s = mk_list(Arc::new(Time32SecondArray::from(vec![1])), vec![0, 1], None);
    assert!(matches!(
        eval_lc_col(list_t32_s, Arc::new(Time32MillisecondArray::from(vec![1_000]))),
        Err(PlanError::ExprEval(_))
    ));
    let list_d32 = mk_list(Arc::new(Date32Array::from(vec![1])), vec![0, 1], None);
    assert!(matches!(
        eval_lc_col(list_d32, Arc::new(Date64Array::from(vec![86_400_000]))),
        Err(PlanError::ExprEval(_))
    ));
}

#[cfg(feature = "sql-compiler")]
mod r2k_p1_1_asof_filter_tests {
    use std::sync::Arc;

    use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, EpochIronLedger, FrameEnvelope, FrameKind};
    use deltaring_plan::{PipelineAssembler, PipelineTopology, SqlCompiler};
    use deltaring_ring::{export_batches_to_alp_parquet, slice_into_deltaring_frames};

    fn run_asof_dual(
        topo: &PipelineTopology,
        quotes: &RecordBatch,
        trades: &RecordBatch,
        chunk_rows: usize,
    ) -> (Vec<u8>, Vec<RecordBatch>, EpochIronLedger) {
        let asm = PipelineAssembler::with_builtins();
        let mut rt = asm
            .assemble(topo)
            .expect("assemble")
            .try_into_runtime(None, None)
            .expect("runtime");

        let q_env = FrameEnvelope::new_data(topo.pipeline_id, 2, 0, 1, 1_000, 1, quotes.num_rows() as u32);
        for f in slice_into_deltaring_frames(q_env, quotes, None, chunk_rows).unwrap() {
            rt.step_frame(f).unwrap();
        }
        let t_env = FrameEnvelope::new_data(topo.pipeline_id, 1, 0, 2, 1_000, 1, trades.num_rows() as u32);
        for f in slice_into_deltaring_frames(t_env, trades, None, chunk_rows).unwrap() {
            rt.step_frame(f).unwrap();
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, topo.pipeline_id, 1, 0, 3, 1_000, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        let ledger = rt.sealed_ledgers()[0];
        assert!(ledger.is_balanced(), "Iron Ledger unbalanced: {ledger:?}");
        let pq = if rt.committed_batches().is_empty() {
            Vec::new()
        } else {
            export_batches_to_alp_parquet(rt.committed_batches()).unwrap()
        };
        (pq, rt.committed_batches().to_vec(), ledger)
    }

    #[test]
    fn r2k_p1_1_asof_join_where_filters_preserve_causal_lookback_and_left_nulls_bit_exact() {
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_id("trades", 1, Arc::clone(&l_schema));
        compiler.register_table_with_id("quotes", 2, Arc::clone(&r_schema));

        // AAPL has an early high quote (t=10, px=50.0), then a newer low quote (t=15, px=5.0),
        // then (t=30, px=25.0). MSFT has (t=10, px=15.0). NVDA has NO quotes.
        let quotes = RecordBatch::try_new(
            Arc::clone(&r_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "AAPL", "MSFT"])),
                Arc::new(Int64Array::from(vec![10, 15, 30, 10])),
                Arc::new(Float64Array::from(vec![50.0, 5.0, 25.0, 15.0])),
            ],
        )
        .unwrap();

        // Core probe rows + 70 extra matched AAPL trades at t=45 (px=12.0) to span multiple 64-row chunks!
        let mut t_syms = vec!["AAPL", "AAPL", "AAPL", "AAPL", "AAPL", "MSFT", "NVDA"];
        let mut t_ts = vec![5i64, 12, 20, 35, 40, 20, 50];
        let mut t_px = vec![20.0f64, 20.0, 20.0, 2.0, 8.0, 10.0, 100.0];
        for i in 0..70i64 {
            t_syms.push("AAPL");
            t_ts.push(45 + i);
            t_px.push(12.0);
        }
        let trades = RecordBatch::try_new(
            Arc::clone(&l_schema),
            vec![
                Arc::new(StringViewArray::from(t_syms)),
                Arc::new(Int64Array::from(t_ts)),
                Arc::new(Float64Array::from(t_px)),
            ],
        )
        .unwrap();

        // 1. WHERE r.px > 10.0:
        //    - AAPL t=20's latest quote is (t=15, px=5.0), NOT stale (t=10, px=50.0) -> MUST be filtered out!
        //    - Unmatched AAPL t=5 and NVDA t=50 -> MUST be filtered out (no leaked NULLs)!
        let sql_r_gt = "SELECT l.sym, l.ts, l.px AS l_px, r.px AS r_px \
                        FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts \
                        WHERE r.px > 10.0";
        let topo1 = compiler.compile_sql(801, "asof_r_gt", 1, sql_r_gt).unwrap();
        assert_eq!(
            topo1.nodes[0].operator_kind, "causal_asof_join",
            "AS OF JOIN must NEVER push WHERE predicates ahead of causal_asof_join"
        );
        let (pq64, b64, l64) = run_asof_dual(&topo1, &quotes, &trades, 64);
        let (pq16k, _, l16k) = run_asof_dual(&topo1, &quotes, &trades, 16_384);
        assert_eq!(pq64, pq16k, "WHERE r.px > 10.0 must be bit-exact 64 == 16,384");
        assert_eq!(l64, l16k);
        let rows1: Vec<(String, i64, f64)> = b64
            .iter()
            .flat_map(|b| {
                let syms = b.column_by_name("sym").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                let tss = b.column_by_name("ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let rpx = b.column_by_name("r_px").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                (0..b.num_rows()).map(move |r| {
                    assert!(!rpx.is_null(r), "unmatched NULL r_px leaked past WHERE r.px > 10.0");
                    (syms.value(r).to_string(), tss.value(r), rpx.value(r))
                })
            })
            .collect();
        assert!(!rows1.iter().any(|(s, t, _)| s == "AAPL" && *t == 20), "stale quote lookback corrupted AAPL t=20!");
        assert!(!rows1.iter().any(|(s, t, _)| (s == "AAPL" && *t == 5) || s == "NVDA"), "unmatched rows must be filtered");
        assert_eq!(rows1.len(), 74); // AAPL t=12,35,40 + MSFT t=20 + 70 extra AAPL

        // 2. WHERE l.px > 5.0 AND r.px > 10.0: also drops AAPL t=35 (l.px=2.0).
        let sql_both = "SELECT l.sym, l.ts, r.px AS r_px \
                        FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts \
                        WHERE l.px > 5.0 AND r.px > 10.0";
        let topo2 = compiler.compile_sql(802, "asof_both", 1, sql_both).unwrap();
        let (pq64, b64, l64) = run_asof_dual(&topo2, &quotes, &trades, 64);
        let (pq16k, _, l16k) = run_asof_dual(&topo2, &quotes, &trades, 16_384);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);
        let count2: usize = b64.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(count2, 73); // 74 - AAPL t=35

        // 3. WHERE r.sym IS NOT NULL: drops ONLY the 2 unmatched left rows (AAPL t=5, NVDA t=50),
        //    retaining AAPL t=20 with its true causal quote (r.px=5.0).
        let sql_nn = "SELECT l.sym, l.ts, r.px AS r_px \
                      FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts \
                      WHERE r.sym IS NOT NULL";
        let topo3 = compiler.compile_sql(803, "asof_nn", 1, sql_nn).unwrap();
        let (pq64, b64, l64) = run_asof_dual(&topo3, &quotes, &trades, 64);
        let (pq16k, _, l16k) = run_asof_dual(&topo3, &quotes, &trades, 16_384);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);
        let count3: usize = b64.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(count3, 75); // 77 total trades - 2 unmatched

        // 4. WHERE r.sym IS NULL: keeps ONLY the 2 unmatched left rows (AAPL t=5, NVDA t=50).
        let sql_null = "SELECT l.sym, l.ts \
                        FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts \
                        WHERE r.sym IS NULL";
        let topo4 = compiler.compile_sql(804, "asof_null", 1, sql_null).unwrap();
        let (pq64, b64, l64) = run_asof_dual(&topo4, &quotes, &trades, 64);
        let (pq16k, _, l16k) = run_asof_dual(&topo4, &quotes, &trades, 16_384);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);
        let unmatched: Vec<(String, i64)> = b64
            .iter()
            .flat_map(|b| {
                let syms = b.column_by_name("sym").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                let tss = b.column_by_name("ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                (0..b.num_rows()).map(move |r| (syms.value(r).to_string(), tss.value(r)))
            })
            .collect();
        assert_eq!(unmatched, vec![("AAPL".to_string(), 5), ("NVDA".to_string(), 50)]);

        // 5. WHERE r.sym = 'AAPL': keeps ONLY matched AAPL rows (excludes unmatched AAPL t=5 & MSFT & NVDA).
        let sql_eq = "SELECT l.sym, l.ts, r.px AS r_px \
                      FROM trades l AS OF JOIN quotes r ON l.sym = r.sym AND r.ts <= l.ts \
                      WHERE r.sym = 'AAPL'";
        let topo5 = compiler.compile_sql(805, "asof_eq", 1, sql_eq).unwrap();
        let (pq64, b64, l64) = run_asof_dual(&topo5, &quotes, &trades, 64);
        let (pq16k, _, l16k) = run_asof_dual(&topo5, &quotes, &trades, 16_384);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);
        let count5: usize = b64.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(count5, 74); // AAPL t=12,20,35,40 + 70 extra AAPL
    }
}

#[cfg(feature = "wasm-jit")]
mod k_p1_1_wasm_readback_cap_tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
    use deltaring_ring::{
        export_batches_to_alp_parquet, slice_into_deltaring_frames, DeterministicRingRuntime,
        EvalContext, OperatorCartridge,
    };
    use deltaring_state::VNodeState;
    use deltaring_wasm::{
        HotSwappableWasmCartridge, TrapPolicy, WasmArrowType, WasmColumnSpec, WasmRuntimeEngine,
        WasmSandboxConfig,
    };

    /// Guest pointing `data_buf_len = 32768` at a huge sparse 32 KiB buffer while every row
    /// references only a 20-byte slice at offset 16,384.
    fn wat_sparse_guest() -> &'static str {
        r#"(module
          (memory (export "memory") 2)
          (global $bump (mut i32) (i32.const 65536))
          (data (i32.const 64) "sparse_payload_01234")
          (func (export "deltaring_abi_version") (result i32) (i32.const 2))
          (func (export "deltaring_reset_arena") (global.set $bump (i32.const 65536)))
          (func (export "deltaring_alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
            (local.get $ptr))
          (func (export "deltaring_process_batch_v2") (param $in i32) (param $out i32) (result i32)
            (local $n i32) (local $i i32) (local $out_cols i32) (local $o_vals i32) (local $dst i32)
            (local.set $n (i32.load (local.get $in)))
            (local.set $out_cols (i32.load (i32.add (local.get $out) (i32.const 8))))
            (local.set $o_vals (i32.load (i32.add (local.get $out_cols) (i32.const 8))))
            ;; Place 20B string at offset 16384 inside sparse 32 KiB buffer [32768..65536)
            (memory.copy (i32.const 49152) (i32.const 64) (i32.const 20))
            (i32.store (i32.add (local.get $out_cols) (i32.const 16)) (i32.const 32768))
            (i32.store (i32.add (local.get $out_cols) (i32.const 20)) (i32.const 32768))
            (block $done
              (loop $lp
                (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
                (local.set $dst (i32.add (local.get $o_vals) (i32.shl (local.get $i) (i32.const 4))))
                (i32.store (local.get $dst) (i32.const 20))
                (i32.store (i32.add (local.get $dst) (i32.const 4)) (i32.load (i32.const 64)))
                (i32.store (i32.add (local.get $dst) (i32.const 8)) (i32.const 0))
                (i32.store (i32.add (local.get $dst) (i32.const 12)) (i32.const 16384))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $lp)))
            (i32.const 0)))"#
    }

    /// Guest emitting TWO `Utf8View` columns (`o1`, `o2`) whose per-row string length is controlled
    /// by the tile's first input `sel`: `sel == 0` -> 200B per row per col (25,600 B/tile),
    /// `sel == 1` -> 20B per row per col (2,560 B/tile).
    fn wat_two_col_budget_guest() -> String {
        let payload_200 = "A".repeat(200);
        format!(
            r#"(module
              (memory (export "memory") 1)
              (global $bump (mut i32) (i32.const 1024))
              (data (i32.const 256) "{payload_200}")
              (func (export "deltaring_abi_version") (result i32) (i32.const 2))
              (func (export "deltaring_reset_arena") (global.set $bump (i32.const 1024)))
              (func (export "deltaring_alloc") (param $len i32) (result i32)
                (local $ptr i32)
                (local.set $ptr (global.get $bump))
                (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
                (local.get $ptr))
              (func (export "deltaring_process_batch_v2") (param $in i32) (param $out i32) (result i32)
                (local $n i32) (local $i i32)
                (local $in_cols i32) (local $out_cols i32)
                (local $i_sel i32) (local $slen i32)
                (local $o1_vals i32) (local $o1_buf i32)
                (local $o2_vals i32) (local $o2_buf i32)
                (local $dst i32) (local $pref i32)
                (local.set $n (i32.load (local.get $in)))
                (local.set $in_cols (i32.load (i32.add (local.get $in) (i32.const 8))))
                (local.set $out_cols (i32.load (i32.add (local.get $out) (i32.const 8))))
                (local.set $i_sel (i32.load (i32.add (local.get $in_cols) (i32.const 8))))
                (local.set $slen (select (i32.const 20) (i32.const 200) (i64.eq (i64.load (local.get $i_sel)) (i64.const 1))))
                (local.set $o1_vals (i32.load (i32.add (local.get $out_cols) (i32.const 8))))
                (local.set $o1_buf  (i32.load (i32.add (local.get $out_cols) (i32.const 16))))
                (local.set $o2_vals (i32.load (i32.add (local.get $out_cols) (i32.const 40))))
                (local.set $o2_buf  (i32.load (i32.add (local.get $out_cols) (i32.const 48))))
                (memory.copy (local.get $o1_buf) (i32.const 256) (local.get $slen))
                (memory.copy (local.get $o2_buf) (i32.const 256) (local.get $slen))
                (i32.store (i32.add (local.get $out_cols) (i32.const 20)) (local.get $slen))
                (i32.store (i32.add (local.get $out_cols) (i32.const 52)) (local.get $slen))
                (local.set $pref (i32.load (i32.const 256)))
                (block $done
                  (loop $lp
                    (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
                    (local.set $dst (i32.add (local.get $o1_vals) (i32.shl (local.get $i) (i32.const 4))))
                    (i32.store (local.get $dst) (local.get $slen))
                    (i32.store (i32.add (local.get $dst) (i32.const 4)) (local.get $pref))
                    (i32.store (i32.add (local.get $dst) (i32.const 8)) (i32.const 0))
                    (i32.store (i32.add (local.get $dst) (i32.const 12)) (i32.const 0))
                    (local.set $dst (i32.add (local.get $o2_vals) (i32.shl (local.get $i) (i32.const 4))))
                    (i32.store (local.get $dst) (local.get $slen))
                    (i32.store (i32.add (local.get $dst) (i32.const 4)) (local.get $pref))
                    (i32.store (i32.add (local.get $dst) (i32.const 8)) (i32.const 0))
                    (i32.store (i32.add (local.get $dst) (i32.const 12)) (i32.const 0))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $lp)))
                (i32.const 0)))"#
        )
    }

    #[test]
    fn k_p1_1_sparse_guest_data_buf_compacts_only_referenced_bytes_across_tiles_bit_exact() {
        let engine = WasmRuntimeEngine::new().unwrap();
        let plugin = engine.prepare_module(wat_sparse_guest().as_bytes()).unwrap();
        let cfg = WasmSandboxConfig {
            max_memory_bytes: 128 * 1024,
            base_fuel: 200_000,
            fuel_per_row: 5_000,
            trap_policy: TrapPolicy::BypassToDlq,
            input_columns: vec!["id".into()],
            output_columns: vec![WasmColumnSpec {
                name: "s_out".into(),
                data_type: WasmArrowType::Utf8View,
            }],
            ..Default::default()
        };

        // 1,024 rows = 16 tiles; uncompacted guest data_buf would be 16 * 32 KiB = 512 KiB (> 128 KiB),
        // while compacted referenced slices are only 1,024 * 20 = 20,480 bytes!
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from((0..1_024i64).collect::<Vec<_>>()))],
        )
        .unwrap();

        let mut cart = HotSwappableWasmCartridge::new(cfg.clone(), Arc::clone(&plugin)).unwrap();
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };
        let mut st = VNodeState::new(0);
        let out = cart
            .process(
                &mut ctx,
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1_024), rb.clone(), None, None).unwrap(),
                &mut st,
            )
            .unwrap();
        assert_eq!(cart.trap_count(), 0);
        assert_eq!(out.dlq_count(), 0);
        let sv = out.payload.column_by_name("s_out").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let host_bytes: usize = sv.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(host_bytes, 1_024 * 20, "must allocate ONLY referenced 20B slices, not 512 KiB sparse guest buffers");
        assert_eq!(sv.value(0), "sparse_payload_01234");
        assert_eq!(sv.value(1_023), "sparse_payload_01234");

        // Bit-exact stream (64) vs batch (16,384) parity
        let run_mode = |chunk_rows: usize| -> Vec<u8> {
            let c = HotSwappableWasmCartridge::new(cfg.clone(), Arc::clone(&plugin)).unwrap();
            let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(c)], None);
            let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1_024);
            for f in slice_into_deltaring_frames(env, &rb, None, chunk_rows).unwrap() {
                rt.step_frame(f).unwrap();
            }
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 2, 1_000, 1),
                Arc::clone(&schema),
            ))
            .unwrap();
            assert!(rt.sealed_ledgers()[0].is_balanced());
            export_batches_to_alp_parquet(rt.committed_batches()).unwrap()
        };
        assert_eq!(run_mode(64), run_mode(16_384));
    }

    #[test]
    fn k_p1_1_cumulative_readback_cap_rolls_back_counter_isolates_dlq_and_resets_per_batch() {
        let engine = WasmRuntimeEngine::new().unwrap();
        let plugin = engine.prepare_module(wat_two_col_budget_guest().as_bytes()).unwrap();
        let cfg = WasmSandboxConfig {
            max_memory_bytes: 64 * 1024, // 65,536 bytes batch-wide cumulative cap
            base_fuel: 200_000,
            fuel_per_row: 5_000,
            trap_policy: TrapPolicy::BypassToDlq,
            input_columns: vec!["sel".into()],
            output_columns: vec![
                WasmColumnSpec { name: "o1".into(), data_type: WasmArrowType::Utf8View },
                WasmColumnSpec { name: "o2".into(), data_type: WasmArrowType::Utf8View },
            ],
            ..Default::default()
        };

        // 4 tiles (256 rows):
        // - Tile 0 (sel=0): 25,600 B -> total 25,600 (OK)
        // - Tile 1 (sel=0): 25,600 B -> total 51,200 (OK)
        // - Tile 2 (sel=0): o1 +12,800 (64,000 OK), o2 +12,800 (76,800 > 65,536 -> MemoryBounds!)
        //   Rolls back o1, o2 AND batch_readback_bytes back to 51,200; isolates tile 2 to DLQ!
        // - Tile 3 (sel=1): 2,560 B -> total 53,760 <= 65,536 (OK ONLY because tile 2 rolled back!)
        let mut sels = vec![0i64; 192];
        sels.extend(std::iter::repeat_n(1i64, 64));
        let schema = Arc::new(Schema::new(vec![Field::new("sel", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(sels))]).unwrap();

        let mut cart = HotSwappableWasmCartridge::new(cfg, plugin).unwrap();
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };
        let mut st = VNodeState::new(0);
        let out = cart
            .process(
                &mut ctx,
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 256), rb, None, None).unwrap(),
                &mut st,
            )
            .unwrap();

        assert_eq!(cart.trap_count(), 1, "only tile 2 should trip cumulative readback cap");
        assert_eq!(out.dlq_count(), 64, "exactly tile 2 (64 rows) must be isolated to dlq_mask");
        for r in 0..128 { assert!(out.is_row_valid(r)); }
        for r in 128..192 { assert!(!out.is_row_valid(r)); }
        for r in 192..256 { assert!(out.is_row_valid(r), "tile 3 must succeed after tile 2 rollback"); }
        assert!(out.dlq_entries.iter().all(|e| e.code == DlqErrorCode::WasmTrap));

        let o1 = out.payload.column_by_name("o1").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let o2 = out.payload.column_by_name("o2").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let total_host_bytes: usize = o1.data_buffers().iter().chain(o2.data_buffers().iter()).map(|b| b.len()).sum();
        assert_eq!(total_host_bytes, 53_760);
        assert_eq!(o1.value(0), "A".repeat(200));
        assert!(o1.is_null(128) && o2.is_null(128));
        assert_eq!(o1.value(192), "A".repeat(20));
        assert_eq!(o2.value(255), "A".repeat(20));

        // Second process() call must reset batch_readback_bytes to 0 so 2 tiles (51,200 B) succeed cleanly!
        let rb2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![0i64; 128]))],
        )
        .unwrap();
        let out2 = cart
            .process(
                &mut ctx,
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 2_000, 1, 128), rb2, None, None).unwrap(),
                &mut st,
            )
            .unwrap();
        assert_eq!(cart.trap_count(), 1, "batch_readback_bytes must reset per process() batch");
        assert_eq!(out2.dlq_count(), 0);
    }
}
