//! Round 8 audit P1 regression tests for `deltaring-plan`:
//! - P1 #1: `restore_decoded_column` Struct DDL field reordering (same-type, mixed-type, field drop
//!   with non-nullable `Dictionary` child, nested `List<Struct>` / `FixedSizeList<Struct>` incl.
//!   degenerate `size == 0` non-null lists) in `PkDeduplicateUpsertCartridge` & `ScdType2Cartridge`.
//! - P1 #2: `EventTimeWindowCartridge` key-column `DataType` immutability guard returning explicit
//!   `Err(CoreError::SchemaConflict)` on live widening (`Int32 -> Int64`), live narrowing
//!   (`Int64 -> Int32`), and post-recovery widening (even with 0 overlapping open windows), while
//!   permitting top-level nullability changes with identical `DataType`.

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, FixedSizeListArray, Float64Array, Int32Array,
    Int64Array, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use deltaring_core::{CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_plan::{
    EventTimeWindowCartridge, EventTimeWindowConfig, PkDeduplicateUpsertCartridge,
    PkDeduplicateUpsertConfig, ScdType2Cartridge, ScdType2Config, WindowAggKind, WindowKind,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn dict_str_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View))
}

fn dict_logical_strings(col: &ArrayRef) -> Vec<Option<String>> {
    let dict = col
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .expect("Dictionary(Int32, Utf8View)");
    let vals = dict
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("StringViewArray dictionary values");
    let keys = dict.keys();
    (0..dict.len())
        .map(|i| {
            if keys.is_null(i) {
                None
            } else {
                let idx = keys.value(i) as usize;
                (!vals.is_null(idx)).then(|| vals.value(idx).to_string())
            }
        })
        .collect()
}

fn make_batch(wm: i64, schema_ver: u32, rb: RecordBatch, weights: Option<Vec<i32>>) -> DeltaBatch {
    let env = FrameEnvelope::new_data(800, 1, 0, 1, wm, schema_ver, rb.num_rows() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

/// Builds Wave 1 (`schema_id=0`) and Wave 2 (`schema_id=1`) batches exercising:
/// 1) `same`: `{ a: Int64, b: Int64 } -> { b: Int64, a: Int64 }`
/// 2) `mixed`: `{ a: Int64, b: Utf8View } -> { b: Utf8View, a: Int64 }`
/// 3) `dropped`: nullable `{ drop_me: Utf8View, d: Dict(Int32, Utf8View) non-null, a: Int64 }`
///    -> nullable `{ a: Int64, d: Dict(Int32, Utf8View) non-null }` (row 1 is struct-NULL!)
/// 4) `items`: `List<Struct { a: Int64, b: Utf8View }> -> List<Struct { b: Utf8View, a: Int64 }>`
/// 5) `zero_fsl`: non-null `FixedSizeList<Struct { a: Int64, b: Int64 }, 0>`
///    -> `FixedSizeList<Struct { b: Int64, a: Int64 }, 0>`
fn build_struct_ddl_waves() -> (RecordBatch, RecordBatch) {
    let dict_dt = dict_str_type();

    // --- Wave 1 (schema_id=0) ---
    let same_f1 = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("b", DataType::Int64, false)),
    ]);
    let mixed_f1 = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("b", DataType::Utf8View, false)),
    ]);
    let drop_f1 = Fields::from(vec![
        Arc::new(Field::new("drop_me", DataType::Utf8View, true)),
        Arc::new(Field::new("d", dict_dt.clone(), false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]);
    let item_f1 = Arc::new(Field::new("item", DataType::Struct(mixed_f1.clone()), false));
    let zero_item_f1 = Arc::new(Field::new("item", DataType::Struct(same_f1.clone()), false));

    let same1 = StructArray::try_new(
        same_f1.clone(),
        vec![
            Arc::new(Int64Array::from(vec![10, 30])) as ArrayRef,
            Arc::new(Int64Array::from(vec![20, 40])),
        ],
        None,
    )
    .unwrap();
    let mixed1 = StructArray::try_new(
        mixed_f1.clone(),
        vec![
            Arc::new(Int64Array::from(vec![10, 30])) as ArrayRef,
            Arc::new(StringViewArray::from(vec!["alpha", "beta"])),
        ],
        None,
    )
    .unwrap();
    let drop1 = StructArray::try_new(
        drop_f1.clone(),
        vec![
            Arc::new(StringViewArray::from(vec![Some("old_extra"), None])) as ArrayRef,
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 0]),
                    Arc::new(StringViewArray::from(vec![Some("tag_old")])),
                )
                .unwrap(),
            ),
            Arc::new(Int64Array::from(vec![111, 222])),
        ],
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let list_vals1 = StructArray::try_new(
        mixed_f1.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringViewArray::from(vec!["x", "y", "z"])),
        ],
        None,
    )
    .unwrap();
    let items1 = ListArray::try_new(
        Arc::clone(&item_f1),
        OffsetBuffer::new(vec![0, 2, 3].into()),
        Arc::new(list_vals1),
        None,
    )
    .unwrap();
    let empty_struct1 = StructArray::try_new(
        same_f1.clone(),
        vec![
            Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
            Arc::new(Int64Array::from(Vec::<i64>::new())),
        ],
        None,
    )
    .unwrap();
    let zero_fsl1 = FixedSizeListArray::try_new_with_length(
        Arc::clone(&zero_item_f1),
        0,
        Arc::new(empty_struct1),
        None,
        2,
    )
    .unwrap();

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("same", DataType::Struct(same_f1), false),
        Field::new("mixed", DataType::Struct(mixed_f1), false),
        Field::new("dropped", DataType::Struct(drop_f1), true),
        Field::new("items", DataType::List(item_f1), false),
        Field::new("zero_fsl", DataType::FixedSizeList(zero_item_f1, 0), false),
    ]));
    let rb1 = RecordBatch::try_new(
        s1,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(same1),
            Arc::new(mixed1),
            Arc::new(drop1),
            Arc::new(items1),
            Arc::new(zero_fsl1),
        ],
    )
    .unwrap();

    // --- Wave 2 (schema_id=1): Reorder fields + drop `drop_me` ---
    let same_f2 = Fields::from(vec![
        Arc::new(Field::new("b", DataType::Int64, false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]);
    let mixed_f2 = Fields::from(vec![
        Arc::new(Field::new("b", DataType::Utf8View, false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]);
    let drop_f2 = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("d", dict_dt, false)),
    ]);
    let item_f2 = Arc::new(Field::new("item", DataType::Struct(mixed_f2.clone()), false));
    let zero_item_f2 = Arc::new(Field::new("item", DataType::Struct(same_f2.clone()), false));

    let same2 = StructArray::try_new(
        same_f2.clone(),
        vec![
            Arc::new(Int64Array::from(vec![200, 400])) as ArrayRef,
            Arc::new(Int64Array::from(vec![100, 300])),
        ],
        None,
    )
    .unwrap();
    let mixed2 = StructArray::try_new(
        mixed_f2.clone(),
        vec![
            Arc::new(StringViewArray::from(vec!["alpha2", "beta2"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![100, 300])),
        ],
        None,
    )
    .unwrap();
    let drop2 = StructArray::try_new(
        drop_f2.clone(),
        vec![
            Arc::new(Int64Array::from(vec![333, 444])) as ArrayRef,
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 1]),
                    Arc::new(StringViewArray::from(vec![Some("tag_new1"), Some("tag_new2")])),
                )
                .unwrap(),
            ),
        ],
        Some(NullBuffer::from(vec![true, true])),
    )
    .unwrap();
    let list_vals2 = StructArray::try_new(
        mixed_f2.clone(),
        vec![
            Arc::new(StringViewArray::from(vec!["u", "v"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
        None,
    )
    .unwrap();
    let items2 = ListArray::try_new(
        Arc::clone(&item_f2),
        OffsetBuffer::new(vec![0, 1, 2].into()),
        Arc::new(list_vals2),
        None,
    )
    .unwrap();
    let empty_struct2 = StructArray::try_new(
        same_f2.clone(),
        vec![
            Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
            Arc::new(Int64Array::from(Vec::<i64>::new())),
        ],
        None,
    )
    .unwrap();
    let zero_fsl2 = FixedSizeListArray::try_new_with_length(
        Arc::clone(&zero_item_f2),
        0,
        Arc::new(empty_struct2),
        None,
        2,
    )
    .unwrap();

    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("same", DataType::Struct(same_f2), false),
        Field::new("mixed", DataType::Struct(mixed_f2), false),
        Field::new("dropped", DataType::Struct(drop_f2), true),
        Field::new("items", DataType::List(item_f2), false),
        Field::new("zero_fsl", DataType::FixedSizeList(zero_item_f2, 0), false),
    ]));
    let rb2 = RecordBatch::try_new(
        s2,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(same2),
            Arc::new(mixed2),
            Arc::new(drop2),
            Arc::new(items2),
            Arc::new(zero_fsl2),
        ],
    )
    .unwrap();

    (rb1, rb2)
}

/// Verifies the 4 interleaved output rows (`[old_id1, new_id1, old_id2, new_id2]`) after Wave 2 DDL.
fn assert_struct_ddl_rows(payload: &RecordBatch) {
    assert_eq!(payload.num_rows(), 4);
    let ids = payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 1, 2, 2]);

    // 1) `same` = Struct { b: Int64, a: Int64 } — ZERO value swap on retractions!
    let same = payload.column_by_name("same").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(same.fields()[0].name(), "b");
    assert_eq!(same.fields()[1].name(), "a");
    let same_b = same.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let same_a = same.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(same_b.values().as_ref(), &[20, 200, 40, 400]);
    assert_eq!(same_a.values().as_ref(), &[10, 100, 30, 300]);

    // 2) `mixed` = Struct { b: Utf8View, a: Int64 } — non-numeric strings preserved, zero NULLs!
    let mixed = payload.column_by_name("mixed").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(mixed.fields()[0].name(), "b");
    assert_eq!(mixed.fields()[1].name(), "a");
    let mixed_b = mixed.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let mixed_a = mixed.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(mixed_b.null_count(), 0);
    assert_eq!(
        (0..4).map(|i| mixed_b.value(i)).collect::<Vec<_>>(),
        vec!["alpha", "alpha2", "beta", "beta2"]
    );
    assert_eq!(mixed_a.values().as_ref(), &[10, 100, 30, 300]);

    // 3) `dropped` = nullable Struct { a: Int64, d: Dict(Int32, Utf8View) non-null }
    let dropped = payload.column_by_name("dropped").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(dropped.num_columns(), 2);
    assert_eq!(dropped.fields()[0].name(), "a");
    assert_eq!(dropped.fields()[1].name(), "d");
    assert!(!dropped.fields()[1].is_nullable());
    assert_eq!(dropped.column(1).null_count(), 0, "non-nullable Dictionary child keys must have 0 nulls");
    assert!(dropped.is_valid(0) && dropped.is_valid(1) && dropped.is_null(2) && dropped.is_valid(3));
    let drop_a = dropped.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(drop_a.value(0), 111);
    assert_eq!(drop_a.value(1), 333);
    assert_eq!(drop_a.value(3), 444);
    let drop_d = dict_logical_strings(dropped.column(1));
    assert_eq!(drop_d[0].as_deref(), Some("tag_old"));
    assert_eq!(drop_d[1].as_deref(), Some("tag_new1"));
    assert_eq!(drop_d[3].as_deref(), Some("tag_new2"));

    // 4) `items` = List<Struct { b: Utf8View, a: Int64 }>
    let items = payload.column_by_name("items").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    let item_s = items.values().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(item_s.fields()[0].name(), "b");
    assert_eq!(item_s.fields()[1].name(), "a");
    let ib = item_s.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let ia = item_s.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    // Row 0 (old id=1): [{b:"x", a:1}, {b:"y", a:2}]
    // Row 1 (new id=1): [{b:"u", a:10}]
    // Row 2 (old id=2): [{b:"z", a:3}]
    // Row 3 (new id=2): [{b:"v", a:20}]
    assert_eq!((0..5).map(|i| ib.value(i)).collect::<Vec<_>>(), vec!["x", "y", "u", "z", "v"]);
    assert_eq!(ia.values().as_ref(), &[1, 2, 10, 3, 20]);

    // 5) `zero_fsl` = non-null FixedSizeList<Struct { b, a }, 0> preserves exact len == 4!
    let zfsl = payload.column_by_name("zero_fsl").unwrap().as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    assert_eq!(zfsl.len(), 4);
    assert_eq!(zfsl.value_length(), 0);
    assert_eq!(zfsl.null_count(), 0);
}

#[test]
fn r8_p1_1_pk_dedup_struct_ddl_reordering_mixed_field_drop_and_nested_list() {
    let (rb1, rb2) = build_struct_ddl_waves();
    let mut op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec![],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    let out1 = op.process(&mut ctx, make_batch(100, 1, rb1, None), &mut state).unwrap();
    assert_eq!(out1.dlq_count(), 0);
    assert_eq!(out1.num_rows(), 2);

    ctx.watermark_ts = 200;
    let out2 = op.process(&mut ctx, make_batch(200, 2, rb2, None), &mut state).unwrap();
    assert_eq!(out2.dlq_count(), 0);
    assert_eq!((0..4).map(|i| out2.z_weight(i)).collect::<Vec<_>>(), vec![-1, 1, -1, 1]);
    assert_struct_ddl_rows(&out2.payload);
}

#[test]
fn r8_p1_1_scd_type2_struct_ddl_reordering_mixed_field_drop_and_nested_list() {
    let (rb1, rb2) = build_struct_ddl_waves();
    let mut op = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec![],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    let out1 = op.process(&mut ctx, make_batch(100, 1, rb1, None), &mut state).unwrap();
    assert_eq!(out1.dlq_count(), 0);
    assert_eq!(out1.num_rows(), 2);

    ctx.watermark_ts = 200;
    let out2 = op.process(&mut ctx, make_batch(200, 2, rb2, None), &mut state).unwrap();
    assert_eq!(out2.dlq_count(), 0);
    assert_struct_ddl_rows(&out2.payload);

    let is_cur = out2.payload.column_by_name("is_current").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!((0..4).map(|i| is_cur.value(i)).collect::<Vec<_>>(), vec![false, true, false, true]);
    let vt = out2.payload.column_by_name("valid_to").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        (0..4).map(|i| (!vt.is_null(i)).then(|| vt.value(i))).collect::<Vec<_>>(),
        vec![Some(200), None, Some(200), None]
    );
}

fn win_cfg(keys: Vec<&str>) -> EventTimeWindowConfig {
    EventTimeWindowConfig {
        key_columns: keys.into_iter().map(str::to_string).collect(),
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 100 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    }
}

fn mk_i32_win_batch(wm: i64, nullable: bool, rows: &[(Option<i32>, i64, f64)]) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Int32, nullable),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let sym: ArrayRef = if nullable {
        Arc::new(Int32Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>()))
    } else {
        Arc::new(Int32Array::from(rows.iter().map(|r| r.0.expect("non-null")).collect::<Vec<_>>()))
    };
    let rb = RecordBatch::try_new(
        schema,
        vec![
            sym,
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    make_batch(wm, 1, rb, None)
}

fn mk_i64_win_batch(wm: i64, rows: &[(i64, i64, f64)]) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    make_batch(wm, 2, rb, None)
}

#[test]
fn r8_p1_2_event_time_window_key_type_change_returns_schema_conflict() {
    // --- 1) Live widening Int32 -> Int64 with open window [0, 100) (both non-empty AND 0-row batch) ---
    let cfg = win_cfg(vec!["sym"]);
    let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut st = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };

    op.process(&mut ctx, mk_i32_win_batch(50, false, &[(Some(42), 10, 5.0)]), &mut st).unwrap();
    let pre_entities = st.index.active_entities();
    assert_eq!(pre_entities, 1);

    ctx.watermark_ts = 100;
    let err_non_empty = op
        .process(&mut ctx, mk_i64_win_batch(100, &[(99, 120, 7.0)]), &mut st)
        .expect_err("live Int32 -> Int64 widening must return SchemaConflict, not panic");
    assert!(matches!(err_non_empty, CoreError::SchemaConflict { .. }), "got {err_non_empty:?}");

    let err_empty = op
        .process(&mut ctx, mk_i64_win_batch(100, &[]), &mut st)
        .expect_err("0-row Int32 -> Int64 flush batch must also return SchemaConflict");
    assert!(matches!(err_empty, CoreError::SchemaConflict { .. }), "got {err_empty:?}");

    // State and context must remain completely untouched after SchemaConflict!
    assert_eq!(st.index.active_entities(), pre_entities);
    assert_eq!(st.get_scalar_i64("__wm"), Some(50));
    assert_eq!(ctx.filtered_rows, 1);
    assert_eq!(ctx.synthesized_rows, 0);

    // Subsequent on_watermark(100) flushes original Int32(42) window intact!
    let flushed = op.on_watermark(&mut ctx, 100, 0, &mut st).unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].num_rows(), 1);
    assert_eq!(
        flushed[0].payload.column_by_name("sym").unwrap().as_any().downcast_ref::<Int32Array>().unwrap().value(0),
        42
    );
    assert_eq!(
        flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0),
        5.0
    );

    // --- 2) Live narrowing Int64 -> Int32 with open window [0, 100) ---
    let mut op_narrow = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut st_narrow = VNodeState::new(0);
    let mut ctx_n = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };
    op_narrow.process(&mut ctx_n, mk_i64_win_batch(50, &[(1, 10, 11.0)]), &mut st_narrow).unwrap();

    ctx_n.watermark_ts = 100;
    let err_narrow = op_narrow
        .process(&mut ctx_n, mk_i32_win_batch(100, false, &[(Some(2), 120, 3.0)]), &mut st_narrow)
        .expect_err("live Int64 -> Int32 narrowing must return SchemaConflict, not corrupt keys");
    assert!(matches!(err_narrow, CoreError::SchemaConflict { .. }), "got {err_narrow:?}");

    let flushed_n = op_narrow.on_watermark(&mut ctx_n, 100, 0, &mut st_narrow).unwrap();
    assert_eq!(
        flushed_n[0].payload.column_by_name("sym").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        1
    );
    assert_eq!(
        flushed_n[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0),
        11.0
    );

    // --- 3) Post-recovery widening Int32 -> Int64 with ZERO overlapping open windows ---
    let mut op_w1 = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut st_w1 = VNodeState::new(0);
    let mut ctx_r = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let f_w1 = op_w1.process(&mut ctx_r, mk_i32_win_batch(100, false, &[(Some(7), 10, 5.0)]), &mut st_w1).unwrap();
    assert_eq!(f_w1.num_rows(), 1);
    assert_eq!(st_w1.index.active_entities(), 0, "all windows closed before crash");

    let mut st_rec = VNodeState::from_frozen(&st_w1.freeze_vnode()).unwrap();
    let mut op_rec = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    ctx_r.watermark_ts = 150;
    let err_rec = op_rec
        .process(&mut ctx_r, mk_i64_win_batch(150, &[(1, 110, 9.0)]), &mut st_rec)
        .expect_err("post-recovery Int32 -> Int64 widening must return SchemaConflict");
    assert!(matches!(err_rec, CoreError::SchemaConflict { .. }), "got {err_rec:?}");
    assert_eq!(st_rec.index.active_entities(), 0, "rejected batch must not ingest any window");
    assert!(op_rec.on_watermark(&mut ctx_r, 200, 0, &mut st_rec).unwrap().is_empty());

    // --- 4) Struct key field reordering also returns SchemaConflict ---
    let mut op_struct = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut st_struct = VNodeState::new(0);
    let mut ctx_s = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };
    let sf1 = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("b", DataType::Int64, false)),
    ]);
    let sf2 = Fields::from(vec![
        Arc::new(Field::new("b", DataType::Int64, false)),
        Arc::new(Field::new("a", DataType::Int64, false)),
    ]);
    let srb1 = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Struct(sf1.clone()), false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StructArray::try_new(sf1, vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef, Arc::new(Int64Array::from(vec![2]))], None).unwrap()),
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(Float64Array::from(vec![3.0])),
        ],
    )
    .unwrap();
    let srb2 = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Struct(sf2.clone()), false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StructArray::try_new(sf2, vec![Arc::new(Int64Array::from(vec![2])) as ArrayRef, Arc::new(Int64Array::from(vec![1]))], None).unwrap()),
            Arc::new(Int64Array::from(vec![20])),
            Arc::new(Float64Array::from(vec![4.0])),
        ],
    )
    .unwrap();
    op_struct.process(&mut ctx_s, make_batch(50, 1, srb1, None), &mut st_struct).unwrap();
    let err_struct = op_struct
        .process(&mut ctx_s, make_batch(60, 2, srb2, None), &mut st_struct)
        .expect_err("reordering Struct key fields must return SchemaConflict");
    assert!(matches!(err_struct, CoreError::SchemaConflict { .. }), "got {err_struct:?}");

    // --- 5) Top-level nullability evolution with identical DataType IS permitted ---
    let mut op_null = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut st_null = VNodeState::new(0);
    let mut ctx_null = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };

    // Wave 1: non-nullable Int32 -> opens [0, 100) for sym=42
    op_null.process(&mut ctx_null, mk_i32_win_batch(50, false, &[(Some(42), 10, 5.0)]), &mut st_null).unwrap();
    // Wave 2: nullable Int32 (same DataType!) with valid sym=42 + NULL sym (DLQ) + open [100, 200)
    ctx_null.watermark_ts = 100;
    let out_null = op_null
        .process(
            &mut ctx_null,
            mk_i32_win_batch(100, true, &[(Some(42), 20, 10.0), (None, 30, 99.0), (Some(7), 110, 8.0)]),
            &mut st_null,
        )
        .unwrap();
    assert_eq!(out_null.num_rows(), 2, "1 flushed window + 1 DLQ row");
    assert_eq!(out_null.dlq_count(), 1);
    assert_eq!(out_null.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);
    assert_eq!(
        out_null.payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0),
        15.0
    );

    // Verify live vs crash-recovered on_watermark(200) emit identical schema (persisted non-nullable Int32) and values!
    let mut st_null_rec = VNodeState::from_frozen(&st_null.freeze_vnode()).unwrap();
    let mut op_null_rec = EventTimeWindowCartridge::new(cfg).unwrap();
    let mut ctx_rec = ctx_null;
    let f_live = op_null.on_watermark(&mut ctx_null, 200, 0, &mut st_null).unwrap();
    let f_rec = op_null_rec.on_watermark(&mut ctx_rec, 200, 0, &mut st_null_rec).unwrap();
    assert_eq!(f_live.len(), 1);
    assert_eq!(f_rec.len(), 1);
    assert_eq!(f_live[0].payload.schema(), f_rec[0].payload.schema());
    assert!(!f_live[0].payload.schema().field(0).is_nullable());
    assert_eq!(
        f_live[0].payload.column_by_name("sym").unwrap().as_any().downcast_ref::<Int32Array>().unwrap().value(0),
        7
    );
    assert_eq!(
        f_rec[0].payload.column_by_name("sym").unwrap().as_any().downcast_ref::<Int32Array>().unwrap().value(0),
        7
    );
}
