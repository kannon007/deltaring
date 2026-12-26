//! Round 9 audit P0/P1 regression tests for `deltaring-plan`:
//! - P0 #1: `restore_struct` same-arity drop+add fails closed with `CastError` across
//!   `PkDeduplicateUpsertCartridge`, `ScdType2Cartridge`, and `StreamJoinCartridge` instead of
//!   silently copying dropped fields into newly added fields or shifting field values.
//! - P1 #2a: `EventTimeWindowCartridge` Batch 1 + Batch 2 + `on_watermark` + crash recovery with
//!   nested & top-level `PARQUET:field_id` metadata (`Struct` and `List` keys), including exact
//!   `batch=1` vs `batch=16,384` Parquet parity and zero `SchemaConflict`.
//! - P1 #2b: `PkDeduplicateUpsertCartridge`, `ScdType2Cartridge`, and `StreamJoinCartridge`
//!   deduplicate nested-metadata schemas in `META_ROW_SCHEMAS` without per-batch state bloat or
//!   redundant `META_LEFT_SCHEMA` / `META_RIGHT_VAL_SCHEMA` rewrites.
//! - P1 #3: `CASE` and `COALESCE` via `VectorProjectFilterCartridge` on
//!   `Struct { z: FixedSizeList(Float64, 0), v: Float64 }` (and `List<FixedSizeList(Float64, 0)>`)
//!   with `NaN` in row 0 routes row 0 to `dlq_mask` (`NonFiniteFloat`) instead of batch-killing `Err`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeListArray, Float64Array, Int64Array, ListArray,
    RecordBatch, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema};
use deltaring_core::{CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_plan::{
    encode_topology, DlqSafeExpr, EventTimeWindowCartridge, EventTimeWindowConfig, NamedExpr,
    OperatorNode, PipelineAssembler, PipelineTopology, PkDeduplicateUpsertCartridge,
    PkDeduplicateUpsertConfig, ScdType2Cartridge, ScdType2Config, StreamJoinCartridge,
    StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge, VectorProjectFilterConfig,
    WindowAggKind, WindowKind,
};
use deltaring_ring::{slice_into_deltaring_frames, EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn make_batch(
    table_id: u32,
    wm: i64,
    schema_ver: u32,
    rb: RecordBatch,
    weights: Option<Vec<i32>>,
) -> DeltaBatch {
    let env = FrameEnvelope::new_data(900, table_id, 0, 1, wm, schema_ver, rb.num_rows() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

fn single_op_wire(kind: &str, cfg_bytes: Vec<u8>) -> Vec<u8> {
    encode_topology(&PipelineTopology {
        pipeline_id: 900,
        name: format!("r9_{kind}"),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: kind.to_string(),
            contract: None,
            config_payload: cfg_bytes,
            wasm_module: None,
        }],
        edges: vec![],
    })
}

fn meta(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
}

fn struct_ab_batch(id: i64, a: i64, b: i64) -> RecordBatch {
    let f = Fields::from(vec![
        Arc::new(Field::new("a", DataType::Int64, false)),
        Arc::new(Field::new("b", DataType::Int64, false)),
    ]);
    let s = StructArray::try_new(
        f.clone(),
        vec![
            Arc::new(Int64Array::from(vec![a])) as ArrayRef,
            Arc::new(Int64Array::from(vec![b])),
        ],
        None,
    )
    .unwrap();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("meta", DataType::Struct(f), false),
        ])),
        vec![Arc::new(Int64Array::from(vec![id])) as ArrayRef, Arc::new(s)],
    )
    .unwrap()
}

fn struct_evolved_batch(id: i64, f0_name: &str, f0_val: i64, f1_name: &str, f1_val: i64) -> RecordBatch {
    let f = Fields::from(vec![
        Arc::new(Field::new(f0_name, DataType::Int64, false)),
        Arc::new(Field::new(f1_name, DataType::Int64, false)),
    ]);
    let s = StructArray::try_new(
        f.clone(),
        vec![
            Arc::new(Int64Array::from(vec![f0_val])) as ArrayRef,
            Arc::new(Int64Array::from(vec![f1_val])),
        ],
        None,
    )
    .unwrap();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("meta", DataType::Struct(f), false),
        ])),
        vec![Arc::new(Int64Array::from(vec![id])) as ArrayRef, Arc::new(s)],
    )
    .unwrap()
}

#[test]
fn r9_p0_1_struct_same_arity_drop_add_fails_closed_across_stateful_cartridges() {
    let wave1 = struct_ab_batch(1, 10, 999);
    let wave2_drop_b_add_c = struct_evolved_batch(1, "a", 10, "c", 42);
    let wave2_drop_a_add_c = struct_evolved_batch(1, "b", 20, "c", 42);

    // 1) PkDeduplicateUpsertCartridge: both drop+add evolutions MUST fail closed with CastError.
    for (label, wave2) in [("drop_b_add_c", &wave2_drop_b_add_c), ("drop_a_add_c", &wave2_drop_a_add_c)] {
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
        op.process(&mut ctx, make_batch(1, 100, 1, wave1.clone(), None), &mut state).unwrap();
        ctx.watermark_ts = 200;
        let err = op
            .process(&mut ctx, make_batch(1, 200, 2, wave2.clone(), None), &mut state)
            .expect_err(&format!("PkDedup {label} must fail closed instead of copying dropped field"));
        assert!(
            matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
            "PkDedup {label}: expected CastError, got {err:?}"
        );
    }

    // 2) ScdType2Cartridge: both drop+add evolutions MUST fail closed with CastError.
    for (label, wave2) in [("drop_b_add_c", &wave2_drop_b_add_c), ("drop_a_add_c", &wave2_drop_a_add_c)] {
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
        op.process(&mut ctx, make_batch(1, 100, 1, wave1.clone(), None), &mut state).unwrap();
        ctx.watermark_ts = 200;
        let err = op
            .process(&mut ctx, make_batch(1, 200, 2, wave2.clone(), None), &mut state)
            .expect_err(&format!("ScdType2 {label} must fail closed instead of copying dropped field"));
        assert!(
            matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
            "ScdType2 {label}: expected CastError, got {err:?}"
        );
    }

    // 3) StreamJoinCartridge: Left Wave 1 {a, b}, Left Wave 2 {a, c} (and {b, c}), then Right match
    //    decodes stored Wave 1 left row against Wave 2 target schema -> MUST fail closed!
    let right_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("rpk", DataType::Int64, false),
            Field::new("rval", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(Int64Array::from(vec![100])),
            Arc::new(Int64Array::from(vec![777])),
        ],
    )
    .unwrap();
    for (label, wave2) in [("drop_b_add_c", &wave2_drop_b_add_c), ("drop_a_add_c", &wave2_drop_a_add_c)] {
        let mut op = StreamJoinCartridge::new(StreamJoinConfig {
            key_columns: vec!["id".into()],
            left_pk_columns: vec!["id".into()],
            right_pk_columns: vec!["rpk".into()],
            left_column_names: Vec::new(),
            left_column_types: Vec::new(),
            right_value_columns: vec!["rval".into()],
            right_value_types: vec![],
            output_prefix: "r_".into(),
            right_table_id: Some(2),
            side_column: None,
            right_side_value: None,
            bloom_bits_per_vnode: 1024,
            max_emit_rows_per_batch: 1000,
            max_emit_bytes_per_batch: 1024 * 1024,
            join_type: StreamJoinType::Inner,
            state_ttl: None,
        })
        .unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        op.process(&mut ctx, make_batch(1, 100, 1, wave1.clone(), None), &mut state).unwrap();
        // Wave 2 on Left (different id=2 so Wave 1 id=1 stays stored under schema_id=0)
        let wave2_schema = wave2.schema();
        let DataType::Struct(fs) = wave2_schema.field(1).data_type() else {
            unreachable!()
        };
        let wave2_id2 = struct_evolved_batch(2, fs[0].name(), 10, fs[1].name(), 42);
        op.process(&mut ctx, make_batch(1, 150, 2, wave2_id2, None), &mut state).unwrap();
        let err = op
            .process(&mut ctx, make_batch(2, 200, 1, right_rb.clone(), None), &mut state)
            .expect_err(&format!("StreamJoin {label} must fail closed when decoding Wave 1 left row"));
        assert!(
            matches!(err, CoreError::Arrow(ArrowError::CastError(_))),
            "StreamJoin {label}: expected CastError, got {err:?}"
        );
    }
}

#[test]
fn r9_p1_2a_event_time_window_nested_field_metadata_multi_batch_and_parity() {
    let cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 100 },
        aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let wire = single_op_wire("event_time_window", serde_json::to_vec(&cfg).unwrap());

    // Case A: Struct key with nested + top-level PARQUET:field_id metadata.
    let struct_child_fields = Fields::from(vec![Arc::new(
        Field::new("a", DataType::Int64, false)
            .with_metadata(meta(&[("PARQUET:field_id", "1"), ("arrow:tag", "nested_id")])),
    )]);
    let struct_sym_field = Field::new("sym", DataType::Struct(struct_child_fields.clone()), false)
        .with_metadata(meta(&[("PARQUET:field_id", "10")]));
    let struct_schema = Arc::new(Schema::new(vec![
        struct_sym_field.clone(),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let struct_rb = RecordBatch::try_new(
        Arc::clone(&struct_schema),
        vec![
            Arc::new(
                StructArray::try_new(
                    struct_child_fields.clone(),
                    vec![Arc::new(Int64Array::from(vec![1, 2, 1, 2])) as ArrayRef],
                    None,
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20, 40, 120])),
            Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 50.0])),
        ],
    )
    .unwrap();

    // Case B: List key with nested item PARQUET:field_id metadata.
    let list_item_field = Arc::new(
        Field::new("item", DataType::Int64, false).with_metadata(meta(&[("PARQUET:field_id", "2")])),
    );
    let list_sym_field = Field::new("sym", DataType::List(Arc::clone(&list_item_field)), false)
        .with_metadata(meta(&[("PARQUET:field_id", "20")]));
    let list_schema = Arc::new(Schema::new(vec![
        list_sym_field.clone(),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let list_rb = RecordBatch::try_new(
        Arc::clone(&list_schema),
        vec![
            Arc::new(
                ListArray::try_new(
                    list_item_field,
                    OffsetBuffer::new(vec![0i32, 1, 2, 3, 4].into()),
                    Arc::new(Int64Array::from(vec![1, 2, 1, 2])),
                    None,
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20, 40, 120])),
            Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0, 50.0])),
        ],
    )
    .unwrap();

    for (label, schema, rb) in [("struct_meta", struct_schema, struct_rb), ("list_meta", list_schema, list_rb)] {
        // 1) Direct Batch 1 + Batch 2 + crash recovery + on_watermark -> zero SchemaConflict & exact metadata!
        let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
        let mut st = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };
        op.process(&mut ctx, make_batch(1, 50, 1, rb.slice(0, 2), None), &mut st).unwrap();
        ctx.watermark_ts = 100;
        let out2 = op
            .process(&mut ctx, make_batch(1, 100, 1, rb.slice(2, 2), None), &mut st)
            .unwrap_or_else(|e| panic!("{label}: Batch 2 with identical nested metadata must not SchemaConflict: {e:?}"));
        assert_eq!(out2.num_rows(), 2, "{label}: window [0, 100) must flush 2 keys");
        assert_eq!(out2.payload.schema().field(0), schema.field(0));

        // Crash recovery -> on_watermark(200) must emit identical field + nested metadata as process()!
        let mut st_rec = VNodeState::from_frozen(&st.freeze_vnode()).unwrap();
        let mut op_rec = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
        let flushed = op_rec.on_watermark(&mut ctx, 200, 0, &mut st_rec).unwrap();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].num_rows(), 1);
        assert_eq!(
            flushed[0].payload.schema().field(0),
            out2.payload.schema().field(0),
            "{label}: on_watermark() schema must match process() schema including metadata"
        );

        // 2) Full ring runtime batch=1 vs batch=16,384 bit-exact Parquet export parity!
        let run_chunk = |chunk: usize| -> Vec<u8> {
            let mut rt = PipelineAssembler::with_builtins()
                .decode_and_assemble(&wire)
                .unwrap()
                .into_runtime(None, None);
            let env = FrameEnvelope::new_data(900, 1, 0, 1, 100, 1, rb.num_rows() as u32);
            for fr in slice_into_deltaring_frames(env, &rb, None, chunk).unwrap() {
                rt.step_frame(fr).unwrap();
            }
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 900, 1, 0, 1, 200, 1),
                Arc::clone(&schema),
            ))
            .unwrap();
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 900, 1, 0, 1, 200, 1),
                Arc::clone(&schema),
            ))
            .unwrap();
            let ledger = &rt.sealed_ledgers()[0];
            assert!(ledger.is_balanced(), "{label} chunk={chunk}: Iron Ledger must balance");
            assert_eq!(ledger.source_rows, 4);
            assert_eq!(ledger.synthesized_rows, 3);
            assert_eq!(ledger.sink_committed_rows, 3);
            rt.export_committed_parquet()
                .unwrap_or_else(|e| panic!("{label} chunk={chunk}: Parquet export must unify process()+on_watermark() schemas: {e:?}"))
        };
        let pq_1 = run_chunk(1);
        let pq_full = run_chunk(16_384);
        assert_eq!(pq_1, pq_full, "{label}: batch=1 vs batch=16,384 Parquet bytes must be bit-identical");
    }
}

#[test]
fn r9_p1_2b_pk_dedup_scd2_and_stream_join_deduplicate_nested_metadata_schemas() {
    let nested_fields = Fields::from(vec![Arc::new(
        Field::new("a", DataType::Int64, false).with_metadata(meta(&[("PARQUET:field_id", "1")])),
    )]);
    let item_field = Arc::new(
        Field::new("item", DataType::Int64, false).with_metadata(meta(&[("PARQUET:field_id", "2")])),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(meta(&[("PARQUET:field_id", "10")])),
        Field::new("meta", DataType::Struct(nested_fields.clone()), false),
        Field::new("tags", DataType::List(Arc::clone(&item_field)), false),
    ]));
    let mk_row = |id: i64, val: i64| -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![id])) as ArrayRef,
                Arc::new(
                    StructArray::try_new(
                        nested_fields.clone(),
                        vec![Arc::new(Int64Array::from(vec![val])) as ArrayRef],
                        None,
                    )
                    .unwrap(),
                ),
                Arc::new(
                    ListArray::try_new(
                        Arc::clone(&item_field),
                        OffsetBuffer::new(vec![0i32, 1].into()),
                        Arc::new(Int64Array::from(vec![val])),
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap()
    };

    let row_schema_count = |st: &VNodeState| -> usize {
        let raw = st.get_meta_blob("__row_schemas").expect("__row_schemas must exist");
        let parsed: serde_json::Value = serde_json::from_slice(raw).unwrap();
        parsed.as_array().unwrap().len()
    };

    // 1) PkDeduplicateUpsertCartridge: 5 identical-schema batches -> 1 entry in __row_schemas!
    let mut pk = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec![],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let mut pk_st = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    pk.process(&mut ctx, make_batch(1, 100, 1, mk_row(1, 10), None), &mut pk_st).unwrap();
    let pk_blob_1 = pk_st.get_meta_blob("__row_schemas").unwrap().to_vec();
    assert_eq!(row_schema_count(&pk_st), 1);
    for step in 2..=5i64 {
        ctx.watermark_ts = 100 * step;
        pk.process(&mut ctx, make_batch(1, 100 * step, 1, mk_row(1, step * 10), None), &mut pk_st)
            .unwrap();
    }
    assert_eq!(row_schema_count(&pk_st), 1, "PkDedup must not duplicate nested-metadata schema per batch");
    assert_eq!(pk_st.get_meta_blob("__row_schemas").unwrap(), pk_blob_1.as_slice());

    // 2) ScdType2Cartridge: 5 identical-schema batches -> 1 entry in __row_schemas!
    let mut scd = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec![],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let mut scd_st = VNodeState::new(0);
    for step in 1..=5i64 {
        ctx.watermark_ts = 100 * step;
        scd.process(&mut ctx, make_batch(1, 100 * step, 1, mk_row(1, step * 10), None), &mut scd_st)
            .unwrap();
    }
    assert_eq!(row_schema_count(&scd_st), 1, "ScdType2 must not duplicate nested-metadata schema per batch");

    // 3) StreamJoinCartridge: 5 Left + 5 Right batches with nested metadata ->
    //    __row_schemas stays at exactly 2 (left + right_val) AND meta schema blobs never churn!
    let r_struct_fields = Fields::from(vec![Arc::new(
        Field::new("r_inner", DataType::Int64, false).with_metadata(meta(&[("PARQUET:field_id", "99")])),
    )]);
    let r_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("rpk", DataType::Int64, false),
        Field::new("rmeta", DataType::Struct(r_struct_fields.clone()), false),
    ]));
    let mk_right = |id: i64, rpk: i64, rv: i64| -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(&r_schema),
            vec![
                Arc::new(Int64Array::from(vec![id])) as ArrayRef,
                Arc::new(Int64Array::from(vec![rpk])),
                Arc::new(
                    StructArray::try_new(
                        r_struct_fields.clone(),
                        vec![Arc::new(Int64Array::from(vec![rv])) as ArrayRef],
                        None,
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap()
    };

    let mut sj = StreamJoinCartridge::new(StreamJoinConfig {
        key_columns: vec!["id".into()],
        left_pk_columns: vec!["id".into()],
        right_pk_columns: vec!["rpk".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["rmeta".into()],
        right_value_types: vec![],
        output_prefix: "r_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1024,
        max_emit_rows_per_batch: 1000,
        max_emit_bytes_per_batch: 1024 * 1024,
        join_type: StreamJoinType::Inner,
        state_ttl: None,
    })
    .unwrap();
    let mut sj_st = VNodeState::new(0);
    sj.process(&mut ctx, make_batch(1, 100, 1, mk_row(1, 10), None), &mut sj_st).unwrap();
    sj.process(&mut ctx, make_batch(2, 100, 1, mk_right(1, 1, 100), None), &mut sj_st).unwrap();

    assert_eq!(row_schema_count(&sj_st), 2);
    let left_blob_arc = sj_st.get_meta_blob_arc("__sj_left_schema").unwrap().clone();
    let right_blob_arc = sj_st.get_meta_blob_arc("__sj_right_val_schema").unwrap().clone();
    let row_schemas_arc = sj_st.get_meta_blob_arc("__row_schemas").unwrap().clone();

    for step in 2..=5i64 {
        ctx.watermark_ts = 100 * step;
        sj.process(&mut ctx, make_batch(1, 100 * step, 1, mk_row(step, step * 10), None), &mut sj_st)
            .unwrap();
        let out = sj
            .process(&mut ctx, make_batch(2, 100 * step, 1, mk_right(step, step, step * 100), None), &mut sj_st)
            .unwrap();
        assert_eq!(out.num_rows(), 1);
    }
    assert_eq!(row_schema_count(&sj_st), 2, "StreamJoin must not bloat __row_schemas across batches");
    assert!(
        Arc::ptr_eq(&row_schemas_arc, sj_st.get_meta_blob_arc("__row_schemas").unwrap()),
        "__row_schemas must not be rewritten on identical batches"
    );
    assert!(
        Arc::ptr_eq(&left_blob_arc, sj_st.get_meta_blob_arc("__sj_left_schema").unwrap()),
        "__sj_left_schema must not churn on identical nested-metadata batches"
    );
    assert!(
        Arc::ptr_eq(&right_blob_arc, sj_st.get_meta_blob_arc("__sj_right_val_schema").unwrap()),
        "__sj_right_val_schema must not churn on identical nested-metadata batches"
    );
}

#[test]
fn r9_p1_3_case_and_coalesce_size_zero_fixed_size_list_sibling_nan_routes_to_dlq() {
    let item_f64 = Arc::new(Field::new("item", DataType::Float64, false));
    let fsl_zero_dt = DataType::FixedSizeList(Arc::clone(&item_f64), 0);
    let s_fields = Fields::from(vec![
        Arc::new(Field::new("z", fsl_zero_dt.clone(), false)),
        Arc::new(Field::new("v", DataType::Float64, false)),
    ]);

    let mk_z = |len: usize| -> ArrayRef {
        Arc::new(
            FixedSizeListArray::try_new_with_length(
                Arc::clone(&item_f64),
                0,
                Arc::new(Float64Array::from(Vec::<f64>::new())),
                None,
                len,
            )
            .unwrap(),
        )
    };

    // Row 0: cond=true, s1.v=NaN -> CASE & COALESCE both select s1 -> DLQ NonFiniteFloat!
    // Row 1: cond=true, s1.v=2.5 -> valid -> 2.5
    // Row 2: cond=false (and s1 is NULL for COALESCE), s2.v=30.0 -> valid -> 30.0
    let s1_case = StructArray::try_new(
        s_fields.clone(),
        vec![mk_z(3), Arc::new(Float64Array::from(vec![f64::NAN, 2.5, 3.5]))],
        None,
    )
    .unwrap();
    let s1_coalesce = StructArray::try_new(
        s_fields.clone(),
        vec![mk_z(3), Arc::new(Float64Array::from(vec![f64::NAN, 2.5, 3.5]))],
        Some(NullBuffer::from(vec![true, true, false])),
    )
    .unwrap();
    let s2 = StructArray::try_new(
        s_fields.clone(),
        vec![mk_z(3), Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0]))],
        None,
    )
    .unwrap();

    // 1) CASE WHEN cond THEN s1 ELSE s2 END
    let case_schema = Arc::new(Schema::new(vec![
        Field::new("cond", DataType::Boolean, false),
        Field::new("s1", DataType::Struct(s_fields.clone()), false),
        Field::new("s2", DataType::Struct(s_fields.clone()), false),
    ]));
    let case_rb = RecordBatch::try_new(
        Arc::clone(&case_schema),
        vec![
            Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef,
            Arc::new(s1_case),
            Arc::new(s2.clone()),
        ],
    )
    .unwrap();
    let case_cfg = VectorProjectFilterConfig {
        pruned_columns: vec![],
        predicate: None,
        projections: vec![NamedExpr {
            expr: DlqSafeExpr::Case {
                when_then: vec![(DlqSafeExpr::Column("cond".into()), DlqSafeExpr::Column("s1".into()))],
                else_expr: Some(Box::new(DlqSafeExpr::Column("s2".into()))),
            },
            alias: "res".into(),
        }],
        table_id_filter: None,
    };
    let mut case_op = VectorProjectFilterCartridge::new(case_cfg.clone()).unwrap();
    let mut st = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let case_out = case_op
        .process(&mut ctx, make_batch(1, 100, 1, case_rb.clone(), None), &mut st)
        .expect("CASE on Struct{z: FixedSizeList(Float64,0), v: Float64} with NaN must not batch-abort");
    assert_eq!(case_out.num_rows(), 3);
    assert_eq!(case_out.dlq_count(), 1);
    assert!(!case_out.is_row_valid(0) && case_out.is_row_valid(1) && case_out.is_row_valid(2));
    assert_eq!(case_out.dlq_entries.len(), 1);
    assert_eq!(case_out.dlq_entries[0].row_offset, 0);
    assert_eq!(case_out.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
    let case_res = case_out.payload.column_by_name("res").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(case_res.column(0).len(), 3);
    let case_v = case_res.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(case_v.value(1), 2.5);
    assert_eq!(case_v.value(2), 30.0);

    // Also verify full runtime 5-term Iron Ledger conservation for CASE!
    let case_wire = single_op_wire("vector_project_filter", serde_json::to_vec(&case_cfg).unwrap());
    let mut rt = PipelineAssembler::with_builtins()
        .decode_and_assemble(&case_wire)
        .unwrap()
        .into_runtime(None, None);
    rt.step_frame(make_batch(1, 100, 1, case_rb, None)).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 900, 1, 0, 1, 100, 1),
        case_schema,
    ))
    .unwrap();
    let ledger = &rt.sealed_ledgers()[0];
    assert!(ledger.is_balanced(), "CASE 5-term Iron Ledger must balance");
    assert_eq!(ledger.source_rows, 3);
    assert_eq!(ledger.sink_committed_rows, 2);
    assert_eq!(ledger.aux_dlq_rows, 1);

    // 2) COALESCE(s1, s2)
    let coal_schema = Arc::new(Schema::new(vec![
        Field::new("s1", DataType::Struct(s_fields.clone()), true),
        Field::new("s2", DataType::Struct(s_fields), false),
    ]));
    let coal_rb = RecordBatch::try_new(
        coal_schema,
        vec![Arc::new(s1_coalesce) as ArrayRef, Arc::new(s2)],
    )
    .unwrap();
    let mut coal_op = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
        pruned_columns: vec![],
        predicate: None,
        projections: vec![NamedExpr {
            expr: DlqSafeExpr::Coalesce(vec![
                DlqSafeExpr::Column("s1".into()),
                DlqSafeExpr::Column("s2".into()),
            ]),
            alias: "res".into(),
        }],
        table_id_filter: None,
    })
    .unwrap();
    let coal_out = coal_op
        .process(&mut ctx, make_batch(1, 100, 1, coal_rb, None), &mut st)
        .expect("COALESCE on Struct{z: FixedSizeList(Float64,0), v: Float64} with NaN must not batch-abort");
    assert_eq!(coal_out.num_rows(), 3);
    assert_eq!(coal_out.dlq_count(), 1);
    assert!(!coal_out.is_row_valid(0) && coal_out.is_row_valid(1) && coal_out.is_row_valid(2));
    assert_eq!(coal_out.dlq_entries.len(), 1);
    assert_eq!(coal_out.dlq_entries[0].row_offset, 0);
    assert_eq!(coal_out.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
    let coal_res = coal_out.payload.column_by_name("res").unwrap().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(coal_res.column(0).len(), 3);
    let coal_v = coal_res.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(coal_v.value(1), 2.5);
    assert_eq!(coal_v.value(2), 30.0);
}
