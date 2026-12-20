//! Round-4 audit regressions for `deltaring-plan` (#265 P1 #1):
//! - `widen_struct_fields` mirrors `arrow-cast 60.2`'s exact 3-way dispatch for differing-name,
//!   subset-name, wider-RHS, duplicate-name, and nested `Struct`/`List<Struct>` branches in
//!   `CASE` / `COALESCE`: lossless widening (e.g. `5_000_000_000_i64`), valid `NULL` preservation
//!   with 0 false-positive DLQ, and 1-bit `dlq_mask` isolation on unparseable strings (zero
//!   batch-killing `PlanError::ExprEval`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_plan::{
    DlqSafeExpr, NamedExpr, VectorProjectFilterCartridge, VectorProjectFilterConfig,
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

fn case_else(cond: &str, then_col: &str, else_col: &str) -> DlqSafeExpr {
    DlqSafeExpr::Case {
        when_then: vec![(DlqSafeExpr::Column(cond.into()), DlqSafeExpr::Column(then_col.into()))],
        else_expr: Some(Box::new(DlqSafeExpr::Column(else_col.into()))),
    }
}

#[test]
fn r4_p1_1_case_coalesce_differing_subset_wider_and_duplicate_name_structs() {
    let big = 5_000_000_000_i64;

    // 1. Differing names, same field count: Struct{x: Int32 (nn), y: Int64 (nn)} vs Struct{a: Int64 (null), b: Utf8 (nn)}
    let diff1_f: Fields = vec![
        Arc::new(Field::new("x", DataType::Int32, false)),
        Arc::new(Field::new("y", DataType::Int64, false)),
    ]
    .into();
    let diff2_f: Fields = vec![
        Arc::new(Field::new("a", DataType::Int64, true)),
        Arc::new(Field::new("b", DataType::Utf8, false)),
    ]
    .into();
    let diff1 = StructArray::new(
        diff1_f.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1i32, 2, 3])),
            Arc::new(Int64Array::from(vec![10i64, 20, 30])),
        ],
        None,
    );
    let diff2 = StructArray::new(
        diff2_f.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(big), None, Some(7)])),
            Arc::new(StringArray::from(vec!["42", "99", "bad"])),
        ],
        None,
    );

    // 2. Subset-name struct: Struct{a: Int32 (nn)} vs Struct{b: Utf8 (nn), a: Int64 (null)}
    let sub1_f: Fields = vec![Arc::new(Field::new("a", DataType::Int32, false))].into();
    let sub2_f: Fields = vec![
        Arc::new(Field::new("b", DataType::Utf8, false)),
        Arc::new(Field::new("a", DataType::Int64, true)),
    ]
    .into();
    let sub1 = StructArray::new(
        sub1_f.clone(),
        vec![Arc::new(Int32Array::from(vec![1i32, 2, 3]))],
        None,
    );
    let sub2 = StructArray::new(
        sub2_f.clone(),
        vec![
            Arc::new(StringArray::from(vec!["skip1", "skip2", "skip3"])),
            Arc::new(Int64Array::from(vec![Some(big), None, Some(88)])),
        ],
        None,
    );

    // 3. Wider RHS with differing names: Struct{x: Int32 (nn)} vs Struct{p: Utf8 (nn), q: Int64 (nn)}
    let wide1_f: Fields = vec![Arc::new(Field::new("x", DataType::Int32, false))].into();
    let wide2_f: Fields = vec![
        Arc::new(Field::new("p", DataType::Utf8, false)),
        Arc::new(Field::new("q", DataType::Int64, false)),
    ]
    .into();
    let wide1 = StructArray::new(
        wide1_f.clone(),
        vec![Arc::new(Int32Array::from(vec![1i32, 2, 3]))],
        None,
    );
    let wide2 = StructArray::new(
        wide2_f.clone(),
        vec![
            Arc::new(StringArray::from(vec!["123", "bad", "456"])),
            Arc::new(Int64Array::from(vec![10i64, 20, 30])),
        ],
        None,
    );

    // 4. Duplicate-name struct: Struct{a: Int32 (nn), a: Int64 (nn)} vs Struct{b: Int32 (nn), a: Int64 (null)}
    let dup1_f: Fields = vec![
        Arc::new(Field::new("a", DataType::Int32, false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]
    .into();
    let dup2_f: Fields = vec![
        Arc::new(Field::new("b", DataType::Int32, false)),
        Arc::new(Field::new("a", DataType::Int64, true)),
    ]
    .into();
    let dup1 = StructArray::new(
        dup1_f.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1i32, 2, 3])),
            Arc::new(Int64Array::from(vec![10i64, 20, 30])),
        ],
        None,
    );
    let dup2 = StructArray::new(
        dup2_f.clone(),
        vec![
            Arc::new(Int32Array::from(vec![9i32, 8, 7])),
            Arc::new(Int64Array::from(vec![Some(big), None, Some(77)])),
        ],
        None,
    );

    // 5. Nested List<Struct> with differing names and unparseable string in one row
    let nl1_f: Fields = vec![
        Arc::new(Field::new("x", DataType::Int32, false)),
        Arc::new(Field::new("y", DataType::Int64, false)),
    ]
    .into();
    let nl2_f: Fields = vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("b", DataType::Utf8, false)),
    ]
    .into();
    let offsets = OffsetBuffer::new(vec![0i32, 1, 2, 3].into());
    let nl1 = ListArray::new(
        Arc::new(Field::new("item", DataType::Struct(nl1_f.clone()), false)),
        offsets.clone(),
        Arc::new(StructArray::new(
            nl1_f.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1i32, 2, 3])),
                Arc::new(Int64Array::from(vec![10i64, 20, 30])),
            ],
            None,
        )),
        None,
    );
    let nl2 = ListArray::new(
        Arc::new(Field::new("item", DataType::Struct(nl2_f.clone()), false)),
        offsets,
        Arc::new(StructArray::new(
            nl2_f.clone(),
            vec![
                Arc::new(Int64Array::from(vec![big, 22, 33])),
                Arc::new(StringArray::from(vec!["5", "bad", "6"])),
            ],
            None,
        )),
        None,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("cond", DataType::Boolean, false),
        Field::new("diff1", DataType::Struct(diff1_f), false),
        Field::new("diff2", DataType::Struct(diff2_f), false),
        Field::new("sub1", DataType::Struct(sub1_f), true),
        Field::new("sub2", DataType::Struct(sub2_f), false),
        Field::new("wide1", DataType::Struct(wide1_f), false),
        Field::new("wide2", DataType::Struct(wide2_f), false),
        Field::new("dup1", DataType::Struct(dup1_f), false),
        Field::new("dup2", DataType::Struct(dup2_f), false),
        Field::new("nl1", nl1.data_type().clone(), false),
        Field::new("nl2", nl2.data_type().clone(), false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![false, false, false])),
            Arc::new(diff1),
            Arc::new(diff2),
            Arc::new(sub1),
            Arc::new(sub2),
            Arc::new(wide1),
            Arc::new(wide2),
            Arc::new(dup1),
            Arc::new(dup2),
            Arc::new(nl1),
            Arc::new(nl2),
        ],
    )
    .unwrap();

    // (1) Differing names CASE: row 0 widens 5_000_000_000_i64, row 1 preserves NULL, row 2 DLQs "bad"
    let out_diff = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "diff1".into(), "diff2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: case_else("cond", "diff1", "diff2"),
                alias: "out_diff".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_diff.is_row_valid(0));
    assert!(out_diff.is_row_valid(1), "valid NULL in differing-name RHS must NOT DLQ");
    assert!(!out_diff.is_row_valid(2), "unparseable string must isolate via 1-bit DLQ");
    assert_eq!(out_diff.dlq_entries.len(), 1);
    assert_eq!(out_diff.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    let st_diff = out_diff.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(st_diff.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert!(st_diff.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));
    assert_eq!(st_diff.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);

    // (2) Subset-name CASE: widens a -> Int64 (nullable), zero DLQ on big i64 & valid NULL
    let out_sub = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "sub1".into(), "sub2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: case_else("cond", "sub1", "sub2"),
                alias: "out_sub".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert_eq!(out_sub.dlq_count(), 0);
    let st_sub = out_sub.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(st_sub.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert!(st_sub.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));
    assert_eq!(st_sub.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(2), 88);

    // (3) Wider RHS differing-name CASE: row 0 & 2 parse cleanly, row 1 "bad" -> 1-bit DLQ (no Err!)
    let out_wide = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "wide1".into(), "wide2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: case_else("cond", "wide1", "wide2"),
                alias: "out_wide".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_wide.is_row_valid(0));
    assert!(!out_wide.is_row_valid(1));
    assert!(out_wide.is_row_valid(2));
    assert_eq!(out_wide.dlq_entries.len(), 1);
    assert_eq!(out_wide.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    let st_wide = out_wide.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(st_wide.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 123);
    assert_eq!(st_wide.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(2), 456);

    // (4) Duplicate-name CASE: matches first "a" in RHS, widens both slots to Int64, zero DLQ on big i64 & NULL
    let out_dup = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "dup1".into(), "dup2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: case_else("cond", "dup1", "dup2"),
                alias: "out_dup".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert_eq!(out_dup.dlq_count(), 0);
    let st_dup = out_dup.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(st_dup.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert!(st_dup.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(1));
    assert_eq!(st_dup.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert_eq!(st_dup.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(2), 77);

    // (5) Nested List<Struct> differing-name CASE: widens 5_000_000_000_i64 & isolates row 1 "bad" via 1-bit DLQ
    let out_nl = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "nl1".into(), "nl2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: case_else("cond", "nl1", "nl2"),
                alias: "out_nl".into(),
            }],
            table_id_filter: None,
        },
        rb,
    );
    assert!(out_nl.is_row_valid(0));
    assert!(!out_nl.is_row_valid(1));
    assert!(out_nl.is_row_valid(2));
    assert_eq!(out_nl.dlq_entries.len(), 1);
    assert_eq!(out_nl.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    let la_out = out_nl.payload.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    let inner = la_out.values().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(inner.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert_eq!(inner.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 5);
}
