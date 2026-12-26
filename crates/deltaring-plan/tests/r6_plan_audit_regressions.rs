//! Round-6 audit regressions for `deltaring-core` & `deltaring-plan` (#300 P0 #1):
//! Verifies accurate logical NULL semantics across `DataType::Null` (`NullArray`),
//! `DataType::RunEndEncoded`, `DataType::Union` (Sparse & Dense), and value-null
//! `DataType::Dictionary` at every expression, coercion, nested, privacy, stdlib-sync,
//! and core `DeltaBatch` cast site.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Int32Array, Int64Array, ListArray,
    NullArray, RecordBatch, RunArray, StringViewArray, StructArray, TimestampMicrosecondArray,
    UnionArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit, UnionFields, UnionMode};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_plan::{
    BinaryOp, CastTargetType, DlqSafeExpr, LiteralValue, MaskRuleKind,
    PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, PrivacyColumnRule,
    PrivacyMaskCartridge, PrivacyMaskConfig, ScalarFunc, ScdType2Cartridge, ScdType2Config,
    StreamJoinCartridge, StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge,
    VectorProjectFilterConfig,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn make_batch(rb: RecordBatch) -> DeltaBatch {
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_700_000_000_000_000, 1, rb.num_rows() as u32);
    DeltaBatch::try_new(env, rb, None, None).unwrap()
}

fn eval_expr(expr: &DlqSafeExpr, rb: RecordBatch) -> (ArrayRef, DeltaBatch) {
    let mut batch = make_batch(rb);
    let out = expr.evaluate(&mut batch).expect("evaluate");
    (out, batch)
}

#[test]
fn r6_p0_1a_cast_null_and_logical_nulls_never_route_to_dlq() {
    // Struct with DataType::Null field `n`
    let st_fields: Fields = vec![Arc::new(Field::new("n", DataType::Null, true))].into();
    let st_arr = StructArray::new(st_fields.clone(), vec![Arc::new(NullArray::new(4)) as ArrayRef], None);

    // Dictionary<Int32, Utf8View>: row0="42", row1=key-null, row2=value-null, row3="bad"
    let dict_vals = Arc::new(StringViewArray::from(vec![Some("42"), None, Some("bad")]));
    let dict_arr = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(2)]),
        dict_vals,
    )
    .unwrap();

    // RunEndEncoded<Int32, Utf8View>: [Some("10"), None, Some("bad"), Some("bad")]
    let ree_arr = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 2, 4]),
        &StringViewArray::from(vec![Some("10"), None, Some("bad")]),
    )
    .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Struct(st_fields), true),
        Field::new("d", dict_arr.data_type().clone(), true),
        Field::new("r", ree_arr.data_type().clone(), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(st_arr),
            Arc::new(dict_arr),
            Arc::new(ree_arr),
        ],
    )
    .unwrap();

    // 1. CAST(NULL AS BIGINT / VARCHAR / DOUBLE / DATE / TIMESTAMP / DECIMAL) -> 0 DLQ
    for (target, expected_dt) in [
        (CastTargetType::Int64, DataType::Int64),
        (CastTargetType::Utf8View, DataType::Utf8View),
        (CastTargetType::Float64, DataType::Float64),
        (CastTargetType::Date32, DataType::Date32),
        (CastTargetType::TimestampMicros, DataType::Timestamp(TimeUnit::Microsecond, None)),
        (CastTargetType::Decimal128 { precision: 10, scale: 2 }, DataType::Decimal128(10, 2)),
    ] {
        let expr = DlqSafeExpr::Cast {
            expr: Box::new(DlqSafeExpr::Literal(LiteralValue::Null)),
            target,
        };
        let (out, batch) = eval_expr(&expr, rb.clone());
        assert_eq!(batch.dlq_count(), 0, "CAST(NULL AS {target:?}) must not DLQ rows");
        assert_eq!(out.data_type(), &expected_dt);
        assert_eq!(out.null_count(), 4);
    }

    // 2. CAST(struct_field(s, 'n') AS BIGINT) -> 0 DLQ
    let sf_cast = DlqSafeExpr::Cast {
        expr: Box::new(DlqSafeExpr::ScalarFn {
            func: ScalarFunc::StructField,
            args: vec![
                DlqSafeExpr::Column("s".into()),
                DlqSafeExpr::Literal(LiteralValue::Utf8("n".into())),
            ],
        }),
        target: CastTargetType::Int64,
    };
    let (out, batch) = eval_expr(&sf_cast, rb.clone());
    assert_eq!(batch.dlq_count(), 0);
    assert_eq!(out.as_any().downcast_ref::<Int64Array>().unwrap().null_count(), 4);

    // 3. CAST(CASE WHEN id > 0 THEN NULL END AS BIGINT) -> 0 DLQ
    let case_null_cast = DlqSafeExpr::Cast {
        expr: Box::new(DlqSafeExpr::Case {
            when_then: vec![(
                DlqSafeExpr::Binary {
                    left: Box::new(DlqSafeExpr::Column("id".into())),
                    op: BinaryOp::Gt,
                    right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(0))),
                },
                DlqSafeExpr::Literal(LiteralValue::Null),
            )],
            else_expr: None,
        }),
        target: CastTargetType::Int64,
    };
    let (out, batch) = eval_expr(&case_null_cast, rb.clone());
    assert_eq!(batch.dlq_count(), 0);
    assert_eq!(out.as_any().downcast_ref::<Int64Array>().unwrap().null_count(), 4);

    // 4. CAST(dict_col AS BIGINT): key-null (row 1) & value-null (row 2) -> 0 DLQ; "bad" (row 3) -> DLQ
    let dict_cast = DlqSafeExpr::Cast {
        expr: Box::new(DlqSafeExpr::Column("d".into())),
        target: CastTargetType::Int64,
    };
    let (out, batch) = eval_expr(&dict_cast, rb.clone());
    let arr = out.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(arr.iter().collect::<Vec<_>>(), vec![Some(42), None, None, None]);
    assert_eq!(batch.dlq_count(), 1);
    assert!(batch.is_row_valid(0) && batch.is_row_valid(1) && batch.is_row_valid(2));
    assert!(!batch.is_row_valid(3));
    assert_eq!(batch.dlq_entries[0].row_offset, 3);
    assert_eq!(batch.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);

    // 5. CAST(ree_col AS BIGINT): logical null (row 1) -> 0 DLQ; "bad" (rows 2 & 3) -> DLQ
    let ree_cast = DlqSafeExpr::Cast {
        expr: Box::new(DlqSafeExpr::Column("r".into())),
        target: CastTargetType::Int64,
    };
    let (out, batch) = eval_expr(&ree_cast, rb);
    let arr = out.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(arr.iter().collect::<Vec<_>>(), vec![Some(10), None, None, None]);
    assert_eq!(batch.dlq_count(), 2);
    assert!(batch.is_row_valid(0) && batch.is_row_valid(1));
    assert!(!batch.is_row_valid(2) && !batch.is_row_valid(3));
}

#[test]
fn r6_p0_1b_is_null_and_is_not_null_on_null_array_ree_union_and_dict() {
    let st_fields: Fields = vec![Arc::new(Field::new("n", DataType::Null, true))].into();
    let st_arr = StructArray::new(st_fields.clone(), vec![Arc::new(NullArray::new(4)) as ArrayRef], None);

    // REE: [Some(10), None, None, Some(20)]
    let ree_arr = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 3, 4]),
        &Int64Array::from(vec![Some(10), None, Some(20)]),
    )
    .unwrap();

    // Sparse Union: [Some(1), Null(variant 1), None(variant 0), Some(4)]
    let ufields: UnionFields = [
        (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
        (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
    ]
    .into_iter()
    .collect();
    let u_sparse = UnionArray::try_new(
        ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 1, 0, 0]),
        None,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(9), None, Some(4)])) as ArrayRef,
            Arc::new(NullArray::new(4)) as ArrayRef,
        ],
    )
    .unwrap();

    // Dense Union: [Some(1), Null(variant 1), None(variant 0), Some(4)]
    let u_dense = UnionArray::try_new(
        ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 1, 0, 0]),
        Some(ScalarBuffer::from(vec![0_i32, 0, 1, 2])),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None, Some(4)])) as ArrayRef,
            Arc::new(NullArray::new(1)) as ArrayRef,
        ],
    )
    .unwrap();

    // Dictionary with value-null at row 2 & key-null at row 1
    let dict_arr = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(0)]),
        Arc::new(StringViewArray::from(vec![Some("a"), None])),
    )
    .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Struct(st_fields), true),
        Field::new("r", ree_arr.data_type().clone(), true),
        Field::new("us", DataType::Union(ufields.clone(), UnionMode::Sparse), true),
        Field::new("ud", DataType::Union(ufields, UnionMode::Dense), true),
        Field::new("d", dict_arr.data_type().clone(), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(st_arr),
            Arc::new(ree_arr),
            Arc::new(u_sparse),
            Arc::new(u_dense),
            Arc::new(dict_arr),
        ],
    )
    .unwrap();

    // NULL IS NULL => [true; 4], NULL IS NOT NULL => [false; 4]
    let (is_n, b1) = eval_expr(&DlqSafeExpr::IsNull(Box::new(DlqSafeExpr::Literal(LiteralValue::Null))), rb.clone());
    assert_eq!(b1.dlq_count(), 0);
    assert_eq!(
        is_n.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
        vec![Some(true); 4]
    );
    let (is_nn, b2) = eval_expr(&DlqSafeExpr::IsNotNull(Box::new(DlqSafeExpr::Literal(LiteralValue::Null))), rb.clone());
    assert_eq!(b2.dlq_count(), 0);
    assert_eq!(
        is_nn.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
        vec![Some(false); 4]
    );

    // WHERE struct_field(s, 'n') IS NULL retains all 4 rows (0 dropped, 0 DLQ)
    let sf_n = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::StructField,
        args: vec![
            DlqSafeExpr::Column("s".into()),
            DlqSafeExpr::Literal(LiteralValue::Utf8("n".into())),
        ],
    };
    let mut vpf = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
        pruned_columns: vec!["id".into(), "s".into()],
        predicate: Some(DlqSafeExpr::IsNull(Box::new(sf_n.clone()))),
        projections: vec![],
        table_id_filter: None,
    })
    .unwrap();
    let mut st = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let kept = vpf.process(&mut ctx, make_batch(rb.clone()), &mut st).unwrap();
    assert_eq!(kept.num_rows(), 4);
    assert_eq!(ctx.filtered_rows, 0);
    assert_eq!(kept.dlq_count(), 0);

    // WHERE struct_field(s, 'n') IS NOT NULL filters all 4 rows
    let mut vpf_nn = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
        pruned_columns: vec!["id".into(), "s".into()],
        predicate: Some(DlqSafeExpr::IsNotNull(Box::new(sf_n))),
        projections: vec![],
        table_id_filter: None,
    })
    .unwrap();
    let mut ctx2 = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let dropped = vpf_nn.process(&mut ctx2, make_batch(rb.clone()), &mut st).unwrap();
    assert_eq!(dropped.num_rows(), 0);
    assert_eq!(ctx2.filtered_rows, 4);

    // REE, Sparse Union, Dense Union, Dictionary IS NULL / IS NOT NULL
    for col in ["r", "us", "ud", "d"] {
        let (a_is_null, b) = eval_expr(&DlqSafeExpr::IsNull(Box::new(DlqSafeExpr::Column(col.into()))), rb.clone());
        assert_eq!(b.dlq_count(), 0);
        assert_eq!(
            a_is_null.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
            vec![Some(false), Some(true), Some(true), Some(false)],
            "{col} IS NULL mismatch"
        );
        let (a_is_not_null, b) = eval_expr(&DlqSafeExpr::IsNotNull(Box::new(DlqSafeExpr::Column(col.into()))), rb.clone());
        assert_eq!(b.dlq_count(), 0);
        assert_eq!(
            a_is_not_null.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
            vec![Some(true), Some(false), Some(false), Some(true)],
            "{col} IS NOT NULL mismatch"
        );
    }
}

#[test]
fn r6_p0_1c_datetime_funcs_on_null_and_logical_nulls_zero_dlq() {
    let ts_arr = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), Some(1_700_086_400_000_000)]);
    let ree_null = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 2]),
        &StringViewArray::from(vec![None, Some("bad_date")]),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("ree_s", ree_null.data_type().clone(), true),
    ]));
    let rb = RecordBatch::try_new(schema, vec![Arc::new(ts_arr), Arc::new(ree_null)]).unwrap();

    let null_lit = || DlqSafeExpr::Literal(LiteralValue::Null);
    let day_lit = || DlqSafeExpr::Literal(LiteralValue::Utf8("day".into()));
    let year_lit = || DlqSafeExpr::Literal(LiteralValue::Utf8("year".into()));
    let ts_col = || DlqSafeExpr::Column("ts".into());

    let cases = [
        ("TO_DATE(NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::ToDate, args: vec![null_lit()] }),
        ("TO_TIMESTAMP(NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::ToTimestamp, args: vec![null_lit()] }),
        ("DATE_TRUNC('day', NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateTrunc, args: vec![day_lit(), null_lit()] }),
        ("DATE_TRUNC(NULL, ts)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateTrunc, args: vec![null_lit(), ts_col()] }),
        ("DATE_PART('year', NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DatePart, args: vec![year_lit(), null_lit()] }),
        ("DATE_ADD('day', 1, NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateAdd, args: vec![day_lit(), DlqSafeExpr::Literal(LiteralValue::Int64(1)), null_lit()] }),
        ("DATE_ADD('day', NULL, ts)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateAdd, args: vec![day_lit(), null_lit(), ts_col()] }),
        ("DATE_DIFF('day', NULL, ts)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateDiff, args: vec![day_lit(), null_lit(), ts_col()] }),
        ("DATE_DIFF('day', ts, NULL)", DlqSafeExpr::ScalarFn { func: ScalarFunc::DateDiff, args: vec![day_lit(), ts_col(), null_lit()] }),
    ];
    for (label, expr) in cases {
        let (out, batch) = eval_expr(&expr, rb.clone());
        assert_eq!(batch.dlq_count(), 0, "{label} must not route NULL to DLQ");
        assert_eq!(out.null_count(), 2, "{label} must return all-NULL");
    }

    // REE logical NULL on row 0 -> NULL (0 DLQ); non-null unsupported/bad value on row 1 -> ParseError DLQ
    let ree_to_date = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::ToDate,
        args: vec![DlqSafeExpr::Column("ree_s".into())],
    };
    let (out, batch) = eval_expr(&ree_to_date, rb);
    assert_eq!(out.as_any().downcast_ref::<Date32Array>().unwrap().null_count(), 2);
    assert!(batch.is_row_valid(0), "REE logical NULL row must not DLQ");
    assert!(!batch.is_row_valid(1), "non-null unparseable row must DLQ");
    assert_eq!(batch.dlq_entries.len(), 1);
    assert_eq!(batch.dlq_entries[0].code, DlqErrorCode::ParseError);
}

#[test]
fn r6_p0_1d_case_coercion_struct_and_list_with_null_children_zero_dlq() {
    // Branch 1: Struct<x: Null>, Branch 2: Struct<x: Int64>
    let sf_null: Fields = vec![Arc::new(Field::new("x", DataType::Null, true))].into();
    let sf_i64: Fields = vec![Arc::new(Field::new("x", DataType::Int64, true))].into();
    let st_null = StructArray::new(sf_null.clone(), vec![Arc::new(NullArray::new(3)) as ArrayRef], None);
    let st_i64 = StructArray::new(
        sf_i64.clone(),
        vec![Arc::new(Int64Array::from(vec![Some(10), Some(20), Some(30)])) as ArrayRef],
        None,
    );

    // Branch 1: List<Null>, Branch 2: List<Int64>
    let list_null = ListArray::new(
        Arc::new(Field::new("item", DataType::Null, true)),
        OffsetBuffer::new(vec![0_i32, 2, 3, 3].into()),
        Arc::new(NullArray::new(3)),
        None,
    );
    let list_i64 = ListArray::new(
        Arc::new(Field::new("item", DataType::Int64, true)),
        OffsetBuffer::new(vec![0_i32, 1, 3, 4].into()),
        Arc::new(Int64Array::from(vec![Some(7), Some(8), Some(9), Some(10)])),
        None,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, false),
        Field::new("st_null", DataType::Struct(sf_null), true),
        Field::new("st_i64", DataType::Struct(sf_i64), true),
        Field::new("list_null", list_null.data_type().clone(), true),
        Field::new("list_i64", list_i64.data_type().clone(), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(st_null),
            Arc::new(st_i64),
            Arc::new(list_null),
            Arc::new(list_i64),
        ],
    )
    .unwrap();

    // CASE WHEN flag THEN st_null ELSE st_i64 END -> 0 DLQ!
    let case_st = DlqSafeExpr::Case {
        when_then: vec![(DlqSafeExpr::Column("flag".into()), DlqSafeExpr::Column("st_null".into()))],
        else_expr: Some(Box::new(DlqSafeExpr::Column("st_i64".into()))),
    };
    let (out_st, b_st) = eval_expr(&case_st, rb.clone());
    assert_eq!(b_st.dlq_count(), 0, "Struct<Null> branch coercion must NOT trigger false-positive DLQ");
    let st = out_st.as_any().downcast_ref::<StructArray>().unwrap();
    let x_col = st.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(x_col.iter().collect::<Vec<_>>(), vec![None, Some(20), None]);

    // CASE WHEN flag THEN list_null ELSE list_i64 END -> 0 DLQ!
    let case_list = DlqSafeExpr::Case {
        when_then: vec![(DlqSafeExpr::Column("flag".into()), DlqSafeExpr::Column("list_null".into()))],
        else_expr: Some(Box::new(DlqSafeExpr::Column("list_i64".into()))),
    };
    let (out_list, b_list) = eval_expr(&case_list, rb);
    assert_eq!(b_list.dlq_count(), 0, "List<Null> branch coercion must NOT trigger false-positive DLQ");
    let la = out_list.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(la.value(0).as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>(), vec![None, None]);
    assert_eq!(la.value(1).as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>(), vec![Some(8), Some(9)]);
    assert_eq!(la.value(2).len(), 0);
}

#[test]
fn r6_p0_1e_list_contains_coalesce_privacy_has_null_in_cols_and_core_batch() {
    // --- 1. LIST_CONTAINS(tags, NULL) -> SQL NULL (not Some(false)) ---
    let tags = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8View, true)),
        OffsetBuffer::new(vec![0_i32, 2, 3].into()),
        Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), Some("c")])),
        None,
    );
    let dict_needle = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1)]),
        Arc::new(StringViewArray::from(vec![Some("a"), None])),
    )
    .unwrap();
    let rb_lc = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tags", tags.data_type().clone(), true),
            Field::new("dn", dict_needle.data_type().clone(), true),
        ])),
        vec![Arc::new(tags), Arc::new(dict_needle)],
    )
    .unwrap();
    let lc_null = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::ListContains,
        args: vec![
            DlqSafeExpr::Column("tags".into()),
            DlqSafeExpr::Literal(LiteralValue::Null),
        ],
    };
    let (out_lc, b_lc) = eval_expr(&lc_null, rb_lc.clone());
    assert_eq!(b_lc.dlq_count(), 0);
    assert_eq!(
        out_lc.as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
        vec![None, None],
        "LIST_CONTAINS(tags, NULL) must return SQL NULL, not Some(false)"
    );
    let lc_dict_null = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::ListContains,
        args: vec![DlqSafeExpr::Column("tags".into()), DlqSafeExpr::Column("dn".into())],
    };
    let (out_lcd, b_lcd) = eval_expr(&lc_dict_null, rb_lc);
    assert_eq!(b_lcd.dlq_count(), 0);
    assert!(out_lcd.as_any().downcast_ref::<BooleanArray>().unwrap().is_null(1), "value-null dictionary needle must yield NULL");

    // --- 2. COALESCE on REE, Union (Sparse & Dense), and value-null Dictionary ---
    let ree_a = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 3, 4]),
        &Int64Array::from(vec![Some(10), None, Some(40)]),
    )
    .unwrap();
    let ree_b = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![2, 4]),
        &Int64Array::from(vec![Some(99), Some(88)]),
    )
    .unwrap();
    let ufields: UnionFields = [
        (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
        (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
    ]
    .into_iter()
    .collect();
    let u_a = UnionArray::try_new(
        ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 1, 0, 0]),
        None,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(0), None, Some(4)])) as ArrayRef,
            Arc::new(NullArray::new(4)) as ArrayRef,
        ],
    )
    .unwrap();
    let u_b = UnionArray::try_new(
        ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 0, 0, 0]),
        None,
        vec![
            Arc::new(Int32Array::from(vec![Some(70), Some(71), Some(72), Some(73)])) as ArrayRef,
            Arc::new(NullArray::new(4)) as ArrayRef,
        ],
    )
    .unwrap();
    let dict_a = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(0)]),
        Arc::new(StringViewArray::from(vec![Some("hi"), None])),
    )
    .unwrap();
    let dict_b = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1), Some(1), Some(0)]),
        Arc::new(StringViewArray::from(vec![Some("fb0"), Some("fb1")])),
    )
    .unwrap();
    let rb_coal = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("ra", ree_a.data_type().clone(), true),
            Field::new("rb", ree_b.data_type().clone(), true),
            Field::new("ua", DataType::Union(ufields.clone(), UnionMode::Sparse), true),
            Field::new("ub", DataType::Union(ufields, UnionMode::Sparse), true),
            Field::new("da", dict_a.data_type().clone(), true),
            Field::new("db", dict_b.data_type().clone(), true),
        ])),
        vec![
            Arc::new(ree_a),
            Arc::new(ree_b),
            Arc::new(u_a),
            Arc::new(u_b),
            Arc::new(dict_a),
            Arc::new(dict_b),
        ],
    )
    .unwrap();

    let (coal_r, br) = eval_expr(
        &DlqSafeExpr::Coalesce(vec![DlqSafeExpr::Column("ra".into()), DlqSafeExpr::Column("rb".into())]),
        rb_coal.clone(),
    );
    assert_eq!(br.dlq_count(), 0);
    let coal_r_i64 = cast(&coal_r, &DataType::Int64).unwrap();
    assert_eq!(
        coal_r_i64.as_any().downcast_ref::<Int64Array>().unwrap().iter().collect::<Vec<_>>(),
        vec![Some(10), Some(99), Some(88), Some(40)],
        "COALESCE must fall back on REE logical NULLs"
    );

    let (coal_u, bu) = eval_expr(
        &DlqSafeExpr::Coalesce(vec![DlqSafeExpr::Column("ua".into()), DlqSafeExpr::Column("ub".into())]),
        rb_coal.clone(),
    );
    assert_eq!(bu.dlq_count(), 0);
    assert_eq!(coal_u.logical_null_count(), 0);
    let ua_out = coal_u.as_any().downcast_ref::<UnionArray>().unwrap();
    let ua_vals: Vec<i32> = (0..4)
        .map(|r| {
            assert_eq!(ua_out.type_id(r), 0);
            ua_out.child(0).as_any().downcast_ref::<Int32Array>().unwrap().value(ua_out.value_offset(r))
        })
        .collect();
    assert_eq!(ua_vals, vec![1, 71, 72, 4], "COALESCE must fall back on Union logical NULLs");

    let (coal_d, bd) = eval_expr(
        &DlqSafeExpr::Coalesce(vec![DlqSafeExpr::Column("da".into()), DlqSafeExpr::Column("db".into())]),
        rb_coal,
    );
    assert_eq!(bd.dlq_count(), 0);
    let coal_d_str = cast(&coal_d, &DataType::Utf8View).unwrap();
    assert_eq!(
        coal_d_str.as_any().downcast_ref::<StringViewArray>().unwrap().iter().collect::<Vec<_>>(),
        vec![Some("hi"), Some("fb1"), Some("fb1"), Some("hi")],
        "COALESCE must fall back on Dictionary value-nulls & key-nulls"
    );

    // --- 3. Privacy masking on NullArray / REE / Union / value-null Dictionary -> NULL (never HMAC("")) ---
    let p_ree = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 2, 3]),
        &StringViewArray::from(vec![Some("alice"), None, Some("bob")]),
    )
    .unwrap();
    let p_dict = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1), None]),
        Arc::new(StringViewArray::from(vec![Some("secret"), None])),
    )
    .unwrap();
    let rb_priv = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Null, true),
            Field::new("r", p_ree.data_type().clone(), true),
            Field::new("d", p_dict.data_type().clone(), true),
        ])),
        vec![Arc::new(NullArray::new(3)), Arc::new(p_ree), Arc::new(p_dict)],
    )
    .unwrap();
    let ephemeral_key = format!("r6_ephemeral_test_{}", 42_u64);
    let mut priv_op = PrivacyMaskCartridge::new(PrivacyMaskConfig {
        key: ephemeral_key,
        default_domain: "test".into(),
        rules: vec![
            PrivacyColumnRule {
                column: "n".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: None, hex_len: None },
            },
            PrivacyColumnRule {
                column: "r".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: None, hex_len: None },
            },
            PrivacyColumnRule {
                column: "d".into(),
                kind: MaskRuleKind::Constant { value: "REDACTED".into() },
            },
        ],
    })
    .unwrap();
    let mut st = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let priv_out = priv_op.process(&mut ctx, make_batch(rb_priv), &mut st).unwrap();
    assert_eq!(priv_out.dlq_count(), 0);
    let n_masked = priv_out.col_str_view("n").unwrap();
    assert_eq!(n_masked.iter().collect::<Vec<_>>(), vec![None, None, None], "NullArray must mask to NULL, not HMAC(\"\")");
    let r_masked = priv_out.col_str_view("r").unwrap();
    assert!(r_masked.is_valid(0) && r_masked.is_null(1) && r_masked.is_valid(2));
    let d_masked = priv_out.col_str_view("d").unwrap();
    assert_eq!(d_masked.iter().collect::<Vec<_>>(), vec![Some("REDACTED"), None, None]);

    // --- 4. has_null_in_cols across PkDedup, ScdType2, and StreamJoin on Null/REE/Union/Dict keys ---
    let null_pk_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Null, true),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![Arc::new(NullArray::new(2)), Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let mut pk_op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["pk".into()],
        value_columns: vec!["v".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let pk_null_out = pk_op.process(&mut ctx, make_batch(null_pk_rb.clone()), &mut VNodeState::new(0)).unwrap();
    assert_eq!(pk_null_out.dlq_count(), 2, "DataType::Null PK must route all rows to DLQ");
    assert!(pk_null_out.dlq_entries.iter().all(|e| e.code == DlqErrorCode::ConstraintViolation));

    // Value-null Dictionary PK in PkDedup, ScdType2, and StreamJoin: row 0 valid, row 1 (value-null) -> DLQ!
    let dict_pk = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1)]),
        Arc::new(StringViewArray::from(vec![Some("k1"), None])),
    )
    .unwrap();
    let dict_pk_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("pk", dict_pk.data_type().clone(), true),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![Arc::new(dict_pk), Arc::new(Int64Array::from(vec![10, 20]))],
    )
    .unwrap();
    let pk_dict_out = pk_op.process(&mut ctx, make_batch(dict_pk_rb.clone()), &mut VNodeState::new(0)).unwrap();
    assert_eq!(pk_dict_out.dlq_count(), 1);
    assert!(pk_dict_out.is_row_valid(0) && !pk_dict_out.is_row_valid(1));
    assert_eq!(pk_dict_out.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);

    let mut scd_op = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["pk".into()],
        tracked_columns: vec!["v".into()],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let scd_out = scd_op.process(&mut ctx, make_batch(dict_pk_rb), &mut VNodeState::new(0)).unwrap();
    assert_eq!(scd_out.dlq_count(), 1);
    assert!(scd_out.is_row_valid(0) && !scd_out.is_row_valid(1));
    assert_eq!(scd_out.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);

    // Value-null Dictionary join key in StreamJoin -> row 0 valid, row 1 (value-null) -> ConstraintViolation DLQ!
    let dict_jk = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), Some(1)]),
        Arc::new(StringViewArray::from(vec![Some("k100"), None])),
    )
    .unwrap();
    let sj_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("jk", dict_jk.data_type().clone(), true),
        ])),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(dict_jk)],
    )
    .unwrap();
    let mut sj_op = StreamJoinCartridge::new(StreamJoinConfig {
        key_columns: vec!["jk".into()],
        left_pk_columns: vec!["id".into()],
        right_pk_columns: vec!["id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["id".into()],
        right_value_types: vec!["Int64".into()],
        output_prefix: "r_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1024,
        max_emit_rows_per_batch: 10_000,
        max_emit_bytes_per_batch: 16 * 1024 * 1024,
        join_type: StreamJoinType::Left,
        state_ttl: None,
    })
    .unwrap();
    let sj_out = sj_op.process(&mut ctx, make_batch(sj_rb), &mut VNodeState::new(0)).unwrap();
    assert_eq!(sj_out.dlq_count(), 1, "value-null Dictionary join key must route to DLQ");
    assert_eq!(sj_out.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);

    // --- 5. deltaring-core DeltaBatch::{col_f64_or_dlq, col_i64_or_dlq} DLQ code classification ---
    let d_f64 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(2)]),
        Arc::new(StringViewArray::from(vec![Some("12.5"), None, Some("not_f64")])),
    )
    .unwrap();
    let d_i64 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(0), None, Some(1), Some(2)]),
        Arc::new(StringViewArray::from(vec![Some("42"), None, Some("not_i64")])),
    )
    .unwrap();
    let rb_core = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Null, true),
            Field::new("df", d_f64.data_type().clone(), true),
            Field::new("di", d_i64.data_type().clone(), true),
        ])),
        vec![Arc::new(NullArray::new(4)), Arc::new(d_f64), Arc::new(d_i64)],
    )
    .unwrap();

    let mut b_nf = make_batch(rb_core.clone());
    let _ = b_nf.col_f64_or_dlq("n").unwrap();
    assert_eq!(b_nf.dlq_count(), 4);
    assert!(
        b_nf.dlq_entries.iter().all(|e| e.code == DlqErrorCode::ConstraintViolation),
        "NullArray in col_f64_or_dlq must classify as ConstraintViolation, not CastOrNumericOverflow"
    );

    let mut b_ni = make_batch(rb_core.clone());
    let _ = b_ni.col_i64_or_dlq("n").unwrap();
    assert_eq!(b_ni.dlq_count(), 4);
    assert!(
        b_ni.dlq_entries.iter().all(|e| e.code == DlqErrorCode::ConstraintViolation),
        "NullArray in col_i64_or_dlq must classify as ConstraintViolation, not CastOrNumericOverflow"
    );

    let mut b_df = make_batch(rb_core.clone());
    let fvals = b_df.col_f64_or_dlq("df").unwrap();
    assert_eq!(fvals.value(0), 12.5);
    assert_eq!(b_df.dlq_count(), 3);
    assert_eq!(
        b_df.dlq_entries.iter().map(|e| (e.row_offset, e.code)).collect::<Vec<_>>(),
        vec![
            (1, DlqErrorCode::ConstraintViolation),
            (2, DlqErrorCode::ConstraintViolation),
            (3, DlqErrorCode::CastOrNumericOverflow),
        ]
    );

    let mut b_di = make_batch(rb_core);
    let ivals = b_di.col_i64_or_dlq("di").unwrap();
    assert_eq!(ivals.value(0), 42);
    assert_eq!(b_di.dlq_count(), 3);
    assert_eq!(
        b_di.dlq_entries.iter().map(|e| (e.row_offset, e.code)).collect::<Vec<_>>(),
        vec![
            (1, DlqErrorCode::ConstraintViolation),
            (2, DlqErrorCode::ConstraintViolation),
            (3, DlqErrorCode::CastOrNumericOverflow),
        ]
    );
}

#[cfg(feature = "sql-compiler")]
mod sql_null_regressions {
    use std::sync::Arc;

    use arrow_array::{
        Array, BooleanArray, Date32Array, Int64Array, RecordBatch, StringViewArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, FrameEnvelope, FrameKind};
    use deltaring_plan::{PipelineAssembler, SqlCompiler};
    use deltaring_ring::{export_batches_to_alp_parquet, slice_into_deltaring_frames};

    #[test]
    fn r6_p0_1_sql_compiled_null_cast_is_null_and_datetime_zero_dlq_deterministic() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_pk("t", 1, Arc::clone(&schema), vec!["id".into()]);

        let sql = "SELECT id, \
                   CAST(NULL AS BIGINT) AS c_i64, \
                   CAST(NULL AS VARCHAR) AS c_str, \
                   NULL IS NULL AS is_n, \
                   NULL IS NOT NULL AS is_nn, \
                   TO_DATE(NULL) AS td, \
                   DATE_TRUNC('day', NULL) AS dt \
                   FROM t WHERE NULL IS NULL";
        let topo = compiler.compile_sql(66, "r6_sql_null_repro", 1, sql).expect("compile sql");

        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4]))],
        )
        .unwrap();

        let run_chunk = |chunk: usize| -> (Vec<u8>, Vec<RecordBatch>) {
            let mut rt = PipelineAssembler::with_builtins()
                .assemble(&topo)
                .unwrap()
                .into_runtime(None, None);
            let env = FrameEnvelope::new_data(66, 1, 0, 1, 100, 1, rb.num_rows() as u32);
            for fr in slice_into_deltaring_frames(env, &rb, None, chunk).unwrap() {
                rt.step_frame(fr).unwrap();
            }
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 66, 1, 0, 1, 100, 1),
                Arc::new(Schema::empty()),
            ))
            .unwrap();
            let ledger = &rt.sealed_ledgers()[0];
            assert!(ledger.is_balanced(), "5-term Iron Ledger violated");
            assert_eq!(ledger.aux_dlq_rows, 0, "SQL NULL expressions must NOT leak rows to DLQ");
            assert_eq!(ledger.filtered_rows, 0, "WHERE NULL IS NULL must retain 100% of rows");
            assert_eq!(ledger.sink_committed_rows, 4);
            let batches = rt.committed_batches().to_vec();
            let pq = export_batches_to_alp_parquet(&batches).expect("parquet export");
            (pq, batches)
        };

        let (pq1, _) = run_chunk(1);
        let (pq_full, batches_full) = run_chunk(16_384);
        assert_eq!(pq1, pq_full, "batch=1 vs batch=16384 must be bit-identical");

        let out = &batches_full[0];
        assert_eq!(out.num_rows(), 4);
        assert_eq!(out.column_by_name("c_i64").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().null_count(), 4);
        assert_eq!(out.column_by_name("c_str").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().null_count(), 4);
        assert_eq!(
            out.column_by_name("is_n").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
            vec![Some(true); 4]
        );
        assert_eq!(
            out.column_by_name("is_nn").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap().iter().collect::<Vec<_>>(),
            vec![Some(false); 4]
        );
        assert_eq!(out.column_by_name("td").unwrap().as_any().downcast_ref::<Date32Array>().unwrap().null_count(), 4);
        assert_eq!(
            out.column_by_name("dt").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().null_count(),
            4
        );
    }
}
