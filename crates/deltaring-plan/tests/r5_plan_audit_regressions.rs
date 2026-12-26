//! Round-5 audit regressions for `deltaring-plan` (#281 P1 #1 & P1 #2):
//! - P1 #1: `format_canonical_type` & `parse_canonical_arrow_type` preserve exact `TimeUnit`
//!   (`Second`/`Millisecond`/`Microsecond`/`Nanosecond`), arbitrary timezone strings, `"Timestamptz"`
//!   backward-compatibility alias, and negative `Decimal128` scale (`-38..=p`), ensuring SQL
//!   `LEFT JOIN` emits identical schemas on Left-before-Right and Right-before-Left batches with
//!   zero `CoreError::SchemaConflict` at Parquet export / epoch commit.
//! - P1 #2: `eval_struct_field_named` (`struct_field(s, 'n')`) on nullable `StructArray` with
//!   `null_count() > 0` short-circuits for `DataType::Null`, masks outer struct NULLs via
//!   `arrow_select::nullif` for `DataType::RunEndEncoded` and `DataType::Union` (rejecting
//!   non-nullable variants with `PlanError::ExprEval`), and merges `NullBuffer` for standard
//!   children, preserving `batch=1` vs `batch=full` determinism with zero stale value leakage.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    make_array, Array, ArrayRef, Decimal128Array, Int32Array, Int64Array, NullArray, RecordBatch,
    RunArray, StringViewArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, UnionArray,
};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit, UnionFields, UnionMode};
use arrow_select::concat::concat_batches;
use deltaring_core::{DeltaBatch, FrameEnvelope, LogicalNullMask};
use deltaring_plan::{
    DlqSafeExpr, LiteralValue, NamedExpr, PlanError, ScalarFunc, StreamJoinCartridge,
    StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge, VectorProjectFilterConfig,
};
use deltaring_ring::{export_batches_to_alp_parquet, EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn run_vpf(cfg: VectorProjectFilterConfig, rb: RecordBatch) -> DeltaBatch {
    let mut op = VectorProjectFilterCartridge::new(cfg).expect("vpf");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32);
    let batch = DeltaBatch::try_new(env, rb, None, None).unwrap();
    op.process(&mut ctx, batch, &mut state).unwrap()
}

#[test]
fn r5_p1_2_struct_field_nullable_struct_with_null_ree_and_union_children_deterministic() {
    // Build a nullable StructArray with null_count() == 2 (rows 1 and 3 are NULL structs).
    let ree_run_ends = Int32Array::from(vec![2, 4]);
    let ree_values = Int64Array::from(vec![100, 200]);
    let ree_arr = RunArray::<Int32Type>::try_new(&ree_run_ends, &ree_values).unwrap();
    let ree_dt = ree_arr.data_type().clone();

    // Sparse Union with NON-NULL variant values at NULL struct rows 1 & 3 (88 & 99 must be masked!)
    let union_fields: UnionFields = [
        (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
        (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
    ]
    .into_iter()
    .collect();
    let union_arr = UnionArray::try_new(
        union_fields.clone(),
        ScalarBuffer::from(vec![0_i8, 0, 0, 0]),
        None,
        vec![
            Arc::new(Int32Array::from(vec![Some(7), Some(88), Some(9), Some(99)])) as ArrayRef,
            Arc::new(NullArray::new(4)) as ArrayRef,
        ],
    )
    .unwrap();
    let union_dt = DataType::Union(union_fields, UnionMode::Sparse);

    let st_fields: Fields = vec![
        Arc::new(Field::new("n", DataType::Null, true)),
        Arc::new(Field::new("v", DataType::Int64, true)),
        Arc::new(Field::new("r", ree_dt, true)),
        Arc::new(Field::new("u", union_dt, true)),
    ]
    .into();
    let st_nulls = NullBuffer::from(vec![true, false, true, false]);
    let st_arr = StructArray::new(
        st_fields.clone(),
        vec![
            Arc::new(NullArray::new(4)) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(10), Some(20), None, Some(40)])) as ArrayRef,
            Arc::new(ree_arr) as ArrayRef,
            Arc::new(union_arr) as ArrayRef,
        ],
        Some(st_nulls),
    );
    assert_eq!(st_arr.null_count(), 2);

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Struct(st_fields), true),
        Field::new("fname", DataType::Utf8View, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(st_arr),
            Arc::new(StringViewArray::from(vec!["n", "n", "n", "n"])),
        ],
    )
    .unwrap();

    let make_cfg = || VectorProjectFilterConfig {
        pruned_columns: vec!["s".into(), "fname".into()],
        predicate: None,
        projections: vec![
            // Literal fast path (expr_eval.rs:155 -> eval_struct_field_named)
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("n".into())),
                    ],
                },
                alias: "n_lit".into(),
            },
            // Dynamic path (expr_nested.rs:78 -> eval_struct_field_named)
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Column("fname".into()),
                    ],
                },
                alias: "n_dyn".into(),
            },
            // Normal nullable child still inherits outer struct nulls on rows 1 and 3
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("v".into())),
                    ],
                },
                alias: "v_out".into(),
            },
            // Non-null-bitmap Arrow children guarded against invalid top-level NullBuffer
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("r".into())),
                    ],
                },
                alias: "r_out".into(),
            },
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("u".into())),
                    ],
                },
                alias: "u_out".into(),
            },
        ],
        table_id_filter: None,
    };

    // Full batch (null_count == 2)
    let full = run_vpf(make_cfg(), rb.clone());
    assert_eq!(full.dlq_count(), 0);
    assert_eq!(full.payload.num_rows(), 4);
    assert_eq!(full.payload.column_by_name("n_lit").unwrap().data_type(), &DataType::Null);
    assert_eq!(full.payload.column_by_name("n_lit").unwrap().logical_null_count(), 4);
    assert_eq!(
        full.payload.column_by_name("n_lit").unwrap().logical_nulls().unwrap().null_count(),
        4
    );
    assert_eq!(full.payload.column_by_name("n_dyn").unwrap().data_type(), &DataType::Null);
    assert_eq!(full.payload.column_by_name("n_dyn").unwrap().logical_null_count(), 4);
    assert_eq!(
        full.payload.column_by_name("n_dyn").unwrap().logical_nulls().unwrap().null_count(),
        4
    );
    let r_full = full.payload.column_by_name("r_out").unwrap();
    assert!(matches!(r_full.data_type(), DataType::RunEndEncoded(_, _)));
    assert_eq!(r_full.logical_null_count(), 2, "outer struct NULLs must mask REE rows 1 & 3");
    let r_full_i64 = cast(r_full, &DataType::Int64).unwrap();
    let r_full_vals: Vec<Option<i64>> = r_full_i64
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect();
    assert_eq!(r_full_vals, vec![Some(100), None, Some(200), None]);

    let u_full = full.payload.column_by_name("u_out").unwrap();
    assert!(matches!(u_full.data_type(), DataType::Union(_, _)));
    assert_eq!(u_full.logical_null_count(), 2, "outer struct NULLs must mask Union rows 1 & 3");
    let u_full_mask = LogicalNullMask::from_array(u_full.as_ref());
    let u_full_arr = u_full.as_any().downcast_ref::<UnionArray>().unwrap();
    assert!(u_full_mask.is_valid(0) && u_full_mask.is_null(1) && u_full_mask.is_valid(2) && u_full_mask.is_null(3));
    assert_eq!(u_full_arr.type_id(0), 0);
    assert_eq!(
        u_full_arr.child(0).as_any().downcast_ref::<Int32Array>().unwrap().value(u_full_arr.value_offset(0)),
        7
    );
    assert_eq!(u_full_arr.type_id(2), 0);
    assert_eq!(
        u_full_arr.child(0).as_any().downcast_ref::<Int32Array>().unwrap().value(u_full_arr.value_offset(2)),
        9
    );

    let v_full = full.payload.column_by_name("v_out").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(v_full.value(0), 10);
    assert!(v_full.is_null(1), "outer struct NULL must mask row 1");
    assert!(v_full.is_null(2), "inner child NULL must remain NULL on row 2");
    assert!(v_full.is_null(3), "outer struct NULL must mask row 3");

    // Slice batch=1 (slices 0 & 2 have null_count==0; slices 1 & 3 have null_count==1)
    let mut single_batches = Vec::with_capacity(4);
    for (i, &expected_r) in r_full_vals.iter().enumerate() {
        let out_i = run_vpf(make_cfg(), rb.slice(i, 1));
        assert_eq!(out_i.dlq_count(), 0);
        // Verify exact logical nulls & values on REE and Union slices match full batch
        let r_i = cast(out_i.payload.column_by_name("r_out").unwrap(), &DataType::Int64).unwrap();
        let r_i_val = r_i.as_any().downcast_ref::<Int64Array>().unwrap().iter().next().unwrap();
        assert_eq!(r_i_val, expected_r, "batch=1 r_out mismatch at row {i}");

        let u_i = out_i.payload.column_by_name("u_out").unwrap();
        let u_i_mask = LogicalNullMask::from_array(u_i.as_ref());
        assert_eq!(u_i_mask.is_null(0), u_full_mask.is_null(i), "batch=1 u_out null mismatch at row {i}");
        if u_i_mask.is_valid(0) {
            let ua = u_i.as_any().downcast_ref::<UnionArray>().unwrap();
            assert_eq!(ua.type_id(0), 0);
            let got = ua.child(0).as_any().downcast_ref::<Int32Array>().unwrap().value(ua.value_offset(0));
            let exp = if i == 0 { 7 } else { 9 };
            assert_eq!(got, exp, "batch=1 u_out value mismatch at row {i}");
        }
        single_batches.push(out_i.payload);
    }
    let st_full_n_v = full.payload.project(&[0, 1, 2]).unwrap();
    let single_n_v: Vec<RecordBatch> = single_batches.iter().map(|b| b.project(&[0, 1, 2]).unwrap()).collect();
    let concat_single = concat_batches(&st_full_n_v.schema(), &single_n_v).unwrap();
    assert_eq!(
        concat_single, st_full_n_v,
        "batch=1 vs batch=full must be bit-identical for struct_field(s, 'n') and outer-null propagation"
    );
}

#[test]
fn r6_p1_2_struct_field_dense_union_and_non_nullable_ree_union_errors() {
    // 1. Dense Union with non-null entries at NULL struct rows (1 & 3) AND inner union NULL at row 2
    let ufields: UnionFields = [
        (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
        (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
    ]
    .into_iter()
    .collect();
    let dense_union = UnionArray::try_new(
        ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 0, 1, 0]),
        Some(ScalarBuffer::from(vec![0_i32, 1, 0, 2])),
        vec![
            Arc::new(Int32Array::from(vec![Some(11), Some(88), Some(99)])) as ArrayRef,
            Arc::new(NullArray::new(1)) as ArrayRef,
        ],
    )
    .unwrap();
    let st_fields: Fields =
        vec![Arc::new(Field::new("du", DataType::Union(ufields, UnionMode::Dense), true))].into();
    let st_arr = StructArray::new(
        st_fields.clone(),
        vec![Arc::new(dense_union) as ArrayRef],
        Some(NullBuffer::from(vec![true, false, true, false])),
    );
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(st_fields), true)])),
        vec![Arc::new(st_arr)],
    )
    .unwrap();
    let expr = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::StructField,
        args: vec![
            DlqSafeExpr::Column("s".into()),
            DlqSafeExpr::Literal(LiteralValue::Utf8("du".into())),
        ],
    };
    let mut batch = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 4), rb, None, None).unwrap();
    let out = expr.evaluate(&mut batch).expect("dense union struct_field");
    assert_eq!(batch.dlq_count(), 0);
    let mask = LogicalNullMask::from_array(out.as_ref());
    assert_eq!(
        (0..4).map(|r| mask.is_null(r)).collect::<Vec<_>>(),
        vec![false, true, true, true],
        "row 0 valid (11), rows 1 & 3 masked by outer struct NULL, row 2 inner union NULL"
    );
    let ua = out.as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(ua.type_id(0), 0);
    assert_eq!(ua.child(0).as_any().downcast_ref::<Int32Array>().unwrap().value(ua.value_offset(0)), 11);

    // 2. Non-nullable REE child inside nullable StructArray with null_count() > 0 -> PlanError::ExprEval
    let ree_non_null_dt = DataType::RunEndEncoded(
        Arc::new(Field::new("run_ends", DataType::Int32, false)),
        Arc::new(Field::new("values", DataType::Int64, false)),
    );
    let ree_non_null_data = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![1, 2]),
        &Int64Array::from(vec![10, 20]),
    )
    .unwrap()
    .to_data()
    .into_builder()
    .data_type(ree_non_null_dt.clone())
    .build()
    .unwrap();
    let ree_non_null = make_array(ree_non_null_data);
    let st_ree_fields: Fields = vec![Arc::new(Field::new("r", ree_non_null_dt, true))].into();
    let st_ree = StructArray::new(
        st_ree_fields.clone(),
        vec![ree_non_null],
        Some(NullBuffer::from(vec![true, false])),
    );
    let rb_ree = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(st_ree_fields), true)])),
        vec![Arc::new(st_ree)],
    )
    .unwrap();
    let mut b_ree = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb_ree, None, None).unwrap();
    let expr_r = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::StructField,
        args: vec![
            DlqSafeExpr::Column("s".into()),
            DlqSafeExpr::Literal(LiteralValue::Utf8("r".into())),
        ],
    };
    let err_ree = expr_r.evaluate(&mut b_ree).unwrap_err();
    assert!(matches!(err_ree, PlanError::ExprEval(_)), "expected ExprEval, got {err_ree:?}");

    // 3. Union with ALL non-nullable variants inside nullable StructArray with null_count() > 0 -> PlanError::ExprEval
    let nn_ufields: UnionFields =
        [(0_i8, Arc::new(Field::new("i", DataType::Int32, false)))].into_iter().collect();
    let nn_union = UnionArray::try_new(
        nn_ufields.clone(),
        ScalarBuffer::from(vec![0_i8, 0]),
        None,
        vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef],
    )
    .unwrap();
    let st_u_fields: Fields =
        vec![Arc::new(Field::new("u", DataType::Union(nn_ufields, UnionMode::Sparse), true))].into();
    let st_u = StructArray::new(
        st_u_fields.clone(),
        vec![Arc::new(nn_union) as ArrayRef],
        Some(NullBuffer::from(vec![true, false])),
    );
    let rb_u = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(st_u_fields), true)])),
        vec![Arc::new(st_u)],
    )
    .unwrap();
    let mut b_u = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb_u, None, None).unwrap();
    let expr_u = DlqSafeExpr::ScalarFn {
        func: ScalarFunc::StructField,
        args: vec![
            DlqSafeExpr::Column("s".into()),
            DlqSafeExpr::Literal(LiteralValue::Utf8("u".into())),
        ],
    };
    let err_u = expr_u.evaluate(&mut b_u).unwrap_err();
    assert!(matches!(err_u, PlanError::ExprEval(_)), "expected ExprEval, got {err_u:?}");
}

#[test]
fn r5_p1_1_stream_join_preserves_timestamp_units_timezones_legacy_alias_and_neg_decimal_scale() {
    let cfg = StreamJoinConfig {
        key_columns: vec!["user_id".into()],
        left_pk_columns: vec!["id".into()],
        right_pk_columns: vec!["user_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec![
            "created_ms".into(),
            "ny_ns".into(),
            "legacy_tz".into(),
            "neg_dec".into(),
        ],
        right_value_types: vec![
            "Timestamp(Millisecond)".into(),
            "Timestamp(Nanosecond, America/New_York)".into(),
            "Timestamptz".into(),
            "Decimal128(10, -2)".into(),
        ],
        output_prefix: "u_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1024,
        max_emit_rows_per_batch: 100_000,
        max_emit_bytes_per_batch: 16 * 1024 * 1024,
        join_type: StreamJoinType::Left,
        state_ttl: None,
    };

    let left_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("created_ms", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        Field::new(
            "ny_ns",
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York"))),
            true,
        ),
        Field::new(
            "legacy_tz",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ),
        Field::new("neg_dec", DataType::Decimal128(10, -2), true),
    ]));

    let left_rb = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2])),
            Arc::new(Int64Array::from(vec![10_i64, 20])),
        ],
    )
    .unwrap();
    let right_rb = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![
            Arc::new(Int64Array::from(vec![10_i64])),
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_700_000_000_123)])),
            Arc::new(
                TimestampNanosecondArray::from(vec![Some(1_700_000_000_123_456_789)])
                    .with_timezone("America/New_York"),
            ),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000)]).with_timezone("UTC")),
            Arc::new(
                Decimal128Array::from(vec![Some(42_i128)])
                    .with_data_type(DataType::Decimal128(10, -2)),
            ),
        ],
    )
    .unwrap();

    // Left-before-Right: pre-right Batch 1 and post-right Batch 2 must have identical schema!
    let mut op_lr = StreamJoinCartridge::new(cfg.clone()).expect("op_lr");
    let mut st_lr = VNodeState::new(0);
    let mut ctx_lr = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let b1 = op_lr
        .process(
            &mut ctx_lr,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2), left_rb.clone(), None, None).unwrap(),
            &mut st_lr,
        )
        .unwrap();
    let b2 = op_lr
        .process(
            &mut ctx_lr,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 2, 0, 1, 200, 2, 1), right_rb.clone(), None, None).unwrap(),
            &mut st_lr,
        )
        .unwrap();
    assert_eq!(b1.payload.schema(), b2.payload.schema());

    // Right-before-Left: schema must match Left-before-Right identically!
    let mut op_rl = StreamJoinCartridge::new(cfg).expect("op_rl");
    let mut st_rl = VNodeState::new(0);
    let mut ctx_rl = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let _ = op_rl
        .process(
            &mut ctx_rl,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 2, 0, 1, 100, 1, 1), right_rb, None, None).unwrap(),
            &mut st_rl,
        )
        .unwrap();
    let b_rl = op_rl
        .process(
            &mut ctx_rl,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 200, 2, 2), left_rb, None, None).unwrap(),
            &mut st_rl,
        )
        .unwrap();
    assert_eq!(b1.payload.schema(), b_rl.payload.schema());

    // Parquet export across timestamp/tz columns (b1 + b2 projected without neg-scale Decimal128,
    // since Parquet logical DECIMAL spec forbids scale < 0) must succeed with zero SchemaConflict!
    let ts_indices = [0, 1, 2, 3, 4];
    let b1_ts = b1.payload.project(&ts_indices).unwrap();
    let b2_ts = b2.payload.project(&ts_indices).unwrap();
    let pq = export_batches_to_alp_parquet(&[b1_ts, b2_ts]).expect("parquet export");
    assert!(!pq.is_empty());

    // Concatenating full batches (including Decimal128(10, -2)) must also succeed with identical schema!
    let combined = concat_batches(&b1.payload.schema(), &[b1.payload, b2.payload]).expect("concat");
    assert_eq!(combined.schema().field_with_name("u_neg_dec").unwrap().data_type(), &DataType::Decimal128(10, -2));
}

#[cfg(feature = "sql-compiler")]
mod sql_left_join_timestamp_tests {
    use std::sync::Arc;

    use arrow_array::{
        Decimal128Array, Int64Array, RecordBatch, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray,
    };
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_core::{DeltaBatch, FrameEnvelope, FrameKind};
    use deltaring_plan::{PipelineAssembler, SqlCompiler, StreamJoinConfig};
    use deltaring_ring::{export_batches_to_alp_parquet, slice_into_deltaring_frames};

    fn run_sql_feeds(
        topo: &deltaring_plan::PipelineTopology,
        feeds: &[(u32, &RecordBatch, i64)],
        chunk_rows: usize,
    ) -> (Vec<u8>, Vec<RecordBatch>) {
        let asm = PipelineAssembler::with_builtins();
        let mut rt = asm.assemble(topo).expect("assemble").into_runtime(None, None);
        let mut last_wm = 0_i64;
        for (tid, rb, wm) in feeds {
            last_wm = last_wm.max(*wm);
            let env = FrameEnvelope::new_data(topo.pipeline_id, *tid, 0, 1, *wm, 1, rb.num_rows() as u32);
            for fr in slice_into_deltaring_frames(env, rb, None, chunk_rows).unwrap() {
                rt.step_frame(fr).unwrap();
            }
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, topo.pipeline_id, 1, 0, 1, last_wm, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        assert!(rt.sealed_ledgers()[0].is_balanced(), "5-term Iron Ledger violated");
        let batches = rt.committed_batches().to_vec();
        assert!(!batches.is_empty());
        let pq = export_batches_to_alp_parquet(&batches).expect("export must not fail with SchemaConflict");
        (pq, batches)
    }

    #[test]
    fn r5_p1_1_sql_left_join_non_us_and_tz_timestamps_identical_schema_both_orders() {
        let orders_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("user_id", DataType::Int64, false),
        ]));
        let users_schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("created_at", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new(
                "ny_ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York"))),
                true,
            ),
            Field::new(
                "sec_utc",
                DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC"))),
                true,
            ),
        ]));

        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_pk("orders", 1, Arc::clone(&orders_schema), vec!["id".into()]);
        compiler.register_table_with_pk("users", 2, Arc::clone(&users_schema), vec!["user_id".into()]);

        let sql = "SELECT o.id, u.created_at, u.ny_ts, u.sec_utc \
                   FROM orders o LEFT JOIN users u ON o.user_id = u.user_id";
        let topo = compiler.compile_sql(55, "orders_users_left_ts", 1, sql).expect("compile sql");

        // Verify StreamJoinConfig preserves exact TimeUnit + timezone.
        let sj_node = topo.nodes.iter().find(|n| n.operator_kind == "stream_join").expect("stream_join node");
        let sj_cfg: StreamJoinConfig = serde_json::from_slice(&sj_node.config_payload).expect("sj cfg");
        assert_eq!(
            sj_cfg.right_value_types,
            vec![
                "Int64",
                "Timestamp(Millisecond)",
                "Timestamp(Nanosecond, America/New_York)",
                "Timestamp(Second, UTC)",
            ]
        );

        let orders_b1 = RecordBatch::try_new(
            Arc::clone(&orders_schema),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2])),
                Arc::new(Int64Array::from(vec![100_i64, 200])),
            ],
        )
        .unwrap();
        let orders_b2 = RecordBatch::try_new(
            Arc::clone(&orders_schema),
            vec![
                Arc::new(Int64Array::from(vec![3_i64])),
                Arc::new(Int64Array::from(vec![100_i64])),
            ],
        )
        .unwrap();
        let users_b = RecordBatch::try_new(
            Arc::clone(&users_schema),
            vec![
                Arc::new(Int64Array::from(vec![100_i64])),
                Arc::new(TimestampMillisecondArray::from(vec![Some(1_700_000_001_234)])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(1_700_000_001_234_567_890)])
                        .with_timezone("America/New_York"),
                ),
                Arc::new(TimestampSecondArray::from(vec![Some(1_700_000_001)]).with_timezone("UTC")),
            ],
        )
        .unwrap();

        // 1. Exact #281 trigger SQL (`SELECT o.id, u.created_at, ...`):
        //    Left-before-Right emits Batch 1 (NULLs from configured_right_val_schema), then Right
        //    arrives with real Timestamp(Millisecond, None) & Timestamp(Nanosecond, America/New_York).
        let (pq_lr_1, batches_lr_1) = run_sql_feeds(&topo, &[(1, &orders_b1, 10), (2, &users_b, 20), (1, &orders_b2, 30)], 1);
        let (pq_lr_full, batches_lr_full) = run_sql_feeds(&topo, &[(1, &orders_b1, 10), (2, &users_b, 20), (1, &orders_b2, 30)], 16_384);
        assert_eq!(pq_lr_1, pq_lr_full, "Left-before-Right batch=1 vs batch=16384 must be bit-exact");

        let expected_id_schema = batches_lr_full[0].schema();
        assert_eq!(
            expected_id_schema.field_with_name("created_at").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        assert_eq!(
            expected_id_schema.field_with_name("ny_ts").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York")))
        );
        assert_eq!(
            expected_id_schema.field_with_name("sec_utc").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC")))
        );
        for b in batches_lr_1.iter().chain(batches_lr_full.iter()) {
            assert_eq!(b.schema(), expected_id_schema);
        }

        // 2. Symmetric Left-before-Right vs Right-before-Left SQL LEFT JOIN schema & export parity:
        let sym_sql = "SELECT o.user_id, u.created_at, u.ny_ts, u.sec_utc \
                       FROM orders o LEFT JOIN users u ON o.user_id = u.user_id";
        let sym_topo = compiler.compile_sql(57, "orders_users_left_ts_sym", 1, sym_sql).expect("compile sym sql");
        let (sym_pq_lr_1, sym_lr_1) = run_sql_feeds(&sym_topo, &[(1, &orders_b1, 10), (2, &users_b, 20), (1, &orders_b2, 30)], 1);
        let (sym_pq_lr_full, sym_lr_full) = run_sql_feeds(&sym_topo, &[(1, &orders_b1, 10), (2, &users_b, 20), (1, &orders_b2, 30)], 16_384);
        assert_eq!(sym_pq_lr_1, sym_pq_lr_full, "Symmetric Left-before-Right batch=1 vs 16384 must be bit-exact");

        let (sym_pq_rl_1, sym_rl_1) = run_sql_feeds(&sym_topo, &[(2, &users_b, 10), (1, &orders_b1, 20), (1, &orders_b2, 30)], 1);
        let (sym_pq_rl_full, sym_rl_full) = run_sql_feeds(&sym_topo, &[(2, &users_b, 10), (1, &orders_b1, 20), (1, &orders_b2, 30)], 16_384);
        assert_eq!(sym_pq_rl_1, sym_pq_rl_full, "Symmetric Right-before-Left batch=1 vs 16384 must be bit-exact");

        let expected_sym_schema = sym_lr_full[0].schema();
        assert_eq!(
            expected_sym_schema.field_with_name("created_at").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        assert_eq!(
            expected_sym_schema.field_with_name("ny_ts").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York")))
        );
        assert_eq!(
            expected_sym_schema.field_with_name("sec_utc").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC")))
        );
        for b in sym_lr_1
            .iter()
            .chain(sym_lr_full.iter())
            .chain(sym_rl_1.iter())
            .chain(sym_rl_full.iter())
        {
            assert_eq!(
                b.schema(),
                expected_sym_schema,
                "every committed batch across Left-before-Right and Right-before-Left must share identical schema"
            );
        }

        // Also verify SQL LEFT JOIN compilation with negative-scale Decimal128(10, -2) succeeds.
        let neg_users_schema = Arc::new(Schema::new(vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("neg_dec", DataType::Decimal128(10, -2), true),
        ]));
        let mut neg_compiler = SqlCompiler::new();
        neg_compiler.register_table_with_pk("orders", 1, Arc::clone(&orders_schema), vec!["id".into()]);
        neg_compiler.register_table_with_pk("users", 2, Arc::clone(&neg_users_schema), vec!["user_id".into()]);
        let neg_topo = neg_compiler
            .compile_sql(56, "orders_users_neg_dec", 1, "SELECT o.id, u.neg_dec FROM orders o LEFT JOIN users u ON o.user_id = u.user_id")
            .expect("compile sql with Decimal128(10, -2)");
        let neg_sj = neg_topo.nodes.iter().find(|n| n.operator_kind == "stream_join").expect("sj");
        let neg_cfg: StreamJoinConfig = serde_json::from_slice(&neg_sj.config_payload).expect("cfg");
        assert_eq!(neg_cfg.right_value_types, vec!["Int64", "Decimal128(10, -2)"]);
        let neg_users_b = RecordBatch::try_new(
            neg_users_schema,
            vec![
                Arc::new(Int64Array::from(vec![100_i64])),
                Arc::new(Decimal128Array::from(vec![Some(75_i128)]).with_data_type(DataType::Decimal128(10, -2))),
            ],
        )
        .unwrap();
        let mut rt = PipelineAssembler::with_builtins().assemble(&neg_topo).unwrap().into_runtime(None, None);
        for (tid, rb, wm) in [(1_u32, &orders_b1, 10_i64), (2, &neg_users_b, 20)] {
            let env = FrameEnvelope::new_data(56, tid, 0, 1, wm, 1, rb.num_rows() as u32);
            for fr in slice_into_deltaring_frames(env, rb, None, 16_384).unwrap() {
                rt.step_frame(fr).unwrap();
            }
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 56, 1, 0, 1, 20, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        assert!(rt.sealed_ledgers()[0].is_balanced());
        let neg_batches = rt.committed_batches();
        assert!(neg_batches.len() >= 2);
        for b in neg_batches {
            assert_eq!(b.schema(), neg_batches[0].schema());
            assert_eq!(b.schema().field_with_name("neg_dec").unwrap().data_type(), &DataType::Decimal128(10, -2));
        }
    }
}
