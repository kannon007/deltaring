//! Round-3 audit regressions for `deltaring-plan` (#247 P1 #3 & P1 #4):
//! - P1 #3: Reordered-field `Struct` branches in `CASE`/`COALESCE` widen by name, preserve valid
//!   `NULL`s without false-positive DLQ, avoid silent narrowing, and quarantine invalid casts via
//!   1-bit `dlq_mask` instead of returning a batch-killing `Err`.
//! - P1 #4: `Date64` + `Timestamp(Second, Some("UTC"))` coercion succeeds end-to-end in
//!   `VectorProjectFilterCartridge` (`CASE`/`COALESCE`) with exact millisecond preservation.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Date64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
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

#[test]
fn r3_p1_3_case_coalesce_reordered_structs_zero_false_dlq_and_safe_widening() {
    let f_s1: Fields = vec![
        Arc::new(Field::new("a", DataType::Int64, true)),
        Arc::new(Field::new("b", DataType::Utf8, true)),
    ]
    .into();
    let f_s2: Fields = vec![
        Arc::new(Field::new("b", DataType::Utf8, true)),
        Arc::new(Field::new("a", DataType::Int64, true)),
    ]
    .into();
    let s1 = StructArray::new(
        f_s1.clone(),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            Arc::new(StringArray::from(vec![Some("p"), Some("q")])),
        ],
        None,
    );
    let s2 = StructArray::new(
        f_s2.clone(),
        vec![
            Arc::new(StringArray::from(vec![Some("ok"), Some("ok2")])),
            Arc::new(Int64Array::from(vec![None, Some(77)])),
        ],
        None,
    );

    let f_nn1: Fields = vec![
        Arc::new(Field::new("a", DataType::Int32, false)),
        Arc::new(Field::new("b", DataType::Int64, false)),
    ]
    .into();
    let f_nn2: Fields = vec![
        Arc::new(Field::new("b", DataType::Utf8, false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]
    .into();
    let big = 5_000_000_000_i64;
    let nn1 = StructArray::new(
        f_nn1.clone(),
        vec![
            Arc::new(Int32Array::from(vec![3i32, 4])),
            Arc::new(Int64Array::from(vec![30i64, 40])),
        ],
        None,
    );
    let nn2 = StructArray::new(
        f_nn2.clone(),
        vec![
            Arc::new(StringArray::from(vec!["99", "bad_num"])),
            Arc::new(Int64Array::from(vec![big, 12])),
        ],
        None,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("cond", DataType::Boolean, false),
        Field::new("s1", DataType::Struct(f_s1), false),
        Field::new("s2", DataType::Struct(f_s2), false),
        Field::new("nn1", DataType::Struct(f_nn1), false),
        Field::new("nn2", DataType::Struct(f_nn2), false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![false, false])),
            Arc::new(s1),
            Arc::new(s2),
            Arc::new(nn1),
            Arc::new(nn2),
        ],
    )
    .unwrap();

    // (a) Valid NULL inside reordered struct must produce 0 DLQ rows!
    let out_valid = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "s1".into(), "s2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Case {
                    when_then: vec![(
                        DlqSafeExpr::Column("cond".into()),
                        DlqSafeExpr::Column("s1".into()),
                    )],
                    else_expr: Some(Box::new(DlqSafeExpr::Column("s2".into()))),
                },
                alias: "reordered_ok".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert_eq!(out_valid.dlq_count(), 0, "valid NULL in reordered struct must not DLQ");
    let st_ok = out_valid.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert!(st_ok.column(0).as_any().downcast_ref::<Int64Array>().unwrap().is_null(0));
    assert_eq!(st_ok.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(1), 77);
    assert_eq!(st_ok.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "ok");

    // (b) Reordered non-null mixed-type structs widen cleanly and quarantine only row 1 via 1-bit DLQ!
    let out_mixed = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["cond".into(), "nn1".into(), "nn2".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Case {
                    when_then: vec![(
                        DlqSafeExpr::Column("cond".into()),
                        DlqSafeExpr::Column("nn1".into()),
                    )],
                    else_expr: Some(Box::new(DlqSafeExpr::Column("nn2".into()))),
                },
                alias: "reordered_mixed".into(),
            }],
            table_id_filter: None,
        },
        rb,
    );
    assert!(out_mixed.is_row_valid(0), "row 0 casts cleanly without narrowing");
    assert!(!out_mixed.is_row_valid(1), "row 1 invalid string cast must route to 1-bit DLQ");
    assert_eq!(out_mixed.dlq_entries.len(), 1);
    assert_eq!(out_mixed.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    let st_m = out_mixed.payload.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(st_m.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big);
    assert_eq!(st_m.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 99);
}

#[test]
fn r3_p1_4_coalesce_date64_and_utc_timestamp_end_to_end() {
    let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
    let d64_ms = 1_700_000_000_789_i64;
    let ts_sec = 1_700_000_001_i64;

    let schema = Arc::new(Schema::new(vec![
        Field::new("d64", DataType::Date64, true),
        Field::new("ts_utc", DataType::Timestamp(TimeUnit::Second, utc.clone()), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Date64Array::from(vec![Some(d64_ms), None])),
            Arc::new(TimestampSecondArray::from(vec![None, Some(ts_sec)]).with_timezone_opt(utc.clone())),
        ],
    )
    .unwrap();

    let out = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["d64".into(), "ts_utc".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("d64".into()),
                    DlqSafeExpr::Column("ts_utc".into()),
                ]),
                alias: "ts_out".into(),
            }],
            table_id_filter: None,
        },
        rb,
    );
    assert_eq!(out.dlq_count(), 0);
    assert_eq!(
        out.payload.column(0).data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, utc)
    );
    let ts_ms = out.payload.column(0).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
    assert_eq!(ts_ms.value(0), d64_ms);
    assert_eq!(ts_ms.value(1), ts_sec * 1_000);
}
