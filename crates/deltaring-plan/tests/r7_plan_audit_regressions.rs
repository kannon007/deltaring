//! Round 7 audit P1 regression tests for `deltaring-plan`:
//! - P1 #1: `EventTimeWindowCartridge` Dictionary partition key restoration (nullable & non-nullable),
//!   1-bit DLQ isolation, batch=1 vs full determinism, and atomic flush-before-retire state safety.
//! - P1 #2: `PkDeduplicateUpsertCartridge` & `ScdType2Cartridge` non-nullable `Dictionary` PK and
//!   non-PK columns containing value-nulls (uniform + multi-schema DDL paths, exact `logical_nulls()`).

use std::sync::Arc;

use arrow_array::types::{Int32Type, Int8Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, FixedSizeListArray, Float64Array, Int32Array,
    Int64Array, Int8Array, ListArray, RecordBatch, StringViewArray, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use arrow_select::concat::concat_batches;
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_plan::{
    encode_topology, EventTimeWindowCartridge, EventTimeWindowConfig, OperatorNode,
    PipelineAssembler, PipelineTopology, PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig,
    ScdType2Cartridge, ScdType2Config, WindowAggKind, WindowKind,
};
use deltaring_ring::{slice_into_deltaring_frames, EvalContext, OperatorCartridge};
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
                if vals.is_null(idx) {
                    None
                } else {
                    Some(vals.value(idx).to_string())
                }
            }
        })
        .collect()
}

fn make_data_batch(wm: i64, rb: RecordBatch, weights: Option<Vec<i32>>) -> DeltaBatch {
    let env = FrameEnvelope::new_data(700, 1, 0, 1, wm, 1, rb.num_rows() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

fn single_op_wire(kind: &str, cfg_bytes: Vec<u8>) -> Vec<u8> {
    encode_topology(&PipelineTopology {
        pipeline_id: 700,
        name: format!("r7_{kind}"),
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

fn window_cfg() -> EventTimeWindowConfig {
    EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 100 },
        aggregations: vec![
            WindowAggKind::Sum,
            WindowAggKind::Count,
            WindowAggKind::Min,
            WindowAggKind::Max,
        ],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    }
}

#[test]
fn r7_p1_1_event_time_window_nullable_and_non_nullable_dict_keys_dlq_flush_and_determinism() {
    let wire = single_op_wire("event_time_window", serde_json::to_vec(&window_cfg()).unwrap());

    for nullable in [true, false] {
        // Build input batch with Dictionary(Int32, Utf8View) partition key:
        // - Nullable case includes key-null, value-null, NaN value, and clean rows across 2 windows.
        // - Non-nullable case includes value-null (keys.null_count()==0!), NaN value, and clean rows.
        let (keys, ts, px, expected_dlq_rows, expected_dlq_logical_nulls): (
            Int32Array,
            Vec<i64>,
            Vec<f64>,
            usize,
            Vec<bool>,
        ) = if nullable {
            (
                Int32Array::from(vec![
                    Some(0), // AAPL, ts=10, px=100.0 -> clean [0,100)
                    None,    // key-null -> ConstraintViolation DLQ
                    Some(2), // value-null -> ConstraintViolation DLQ
                    Some(1), // MSFT, ts=30, px=200.0 -> clean [0,100)
                    Some(0), // AAPL, ts=40, px=NaN -> NonFiniteFloat DLQ
                    Some(0), // AAPL, ts=50, px=150.0 -> clean [0,100)
                    Some(1), // MSFT, ts=120, px=300.0 -> clean [100,200)
                ]),
                vec![10, 20, 25, 30, 40, 50, 120],
                vec![100.0, 10.0, 15.0, 200.0, f64::NAN, 150.0, 300.0],
                3,
                vec![true, true, false],
            )
        } else {
            (
                Int32Array::from(vec![
                    0, // AAPL, ts=10, px=100.0 -> clean [0,100)
                    2, // value-null -> ConstraintViolation DLQ
                    1, // MSFT, ts=30, px=200.0 -> clean [0,100)
                    0, // AAPL, ts=40, px=NaN -> NonFiniteFloat DLQ
                    0, // AAPL, ts=50, px=150.0 -> clean [0,100)
                    1, // MSFT, ts=120, px=300.0 -> clean [100,200)
                ]),
                vec![10, 25, 30, 40, 50, 120],
                vec![100.0, 15.0, 200.0, f64::NAN, 150.0, 300.0],
                2,
                vec![true, false],
            )
        };

        let dict_col = DictionaryArray::<Int32Type>::try_new(
            keys,
            Arc::new(StringViewArray::from(vec![Some("AAPL"), Some("MSFT"), None])),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", dict_str_type(), nullable),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(dict_col) as ArrayRef,
                Arc::new(Int64Array::from(ts)),
                Arc::new(Float64Array::from(px)),
            ],
        )
        .unwrap();

        let run_chunk = |chunk: usize| -> (Vec<u8>, Vec<RecordBatch>, Vec<RecordBatch>) {
            let mut rt = PipelineAssembler::with_builtins()
                .decode_and_assemble(&wire)
                .unwrap()
                .into_runtime(None, None);
            // Wave 1 (wm=100): ingests all rows, isolates DLQ rows, and flushes [0,100) on final slice!
            let env = FrameEnvelope::new_data(700, 1, 0, 1, 100, 1, rb.num_rows() as u32);
            for fr in slice_into_deltaring_frames(env, &rb, None, chunk).unwrap() {
                rt.step_frame(fr).unwrap();
            }
            // Wave 2 (on_watermark wm=200): flushes [100,200)!
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 700, 1, 0, 1, 200, 1),
                Arc::clone(&schema),
            ))
            .unwrap();
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 700, 1, 0, 1, 200, 1),
                Arc::clone(&schema),
            ))
            .unwrap();

            let ledger = &rt.sealed_ledgers()[0];
            assert!(ledger.is_balanced(), "5-term Iron Ledger violated (nullable={nullable}, chunk={chunk})");
            assert_eq!(ledger.source_rows, rb.num_rows() as u64);
            assert_eq!(ledger.aux_dlq_rows, expected_dlq_rows as u64);
            assert_eq!(ledger.filtered_rows, (rb.num_rows() - expected_dlq_rows) as u64);
            assert_eq!(ledger.synthesized_rows, 3);
            assert_eq!(ledger.sink_committed_rows, 3);

            let pq = rt.export_committed_parquet().expect("parquet export");
            (pq, rt.committed_batches().to_vec(), rt.aux_dlq_batches().to_vec())
        };

        let (pq_1, committed_1, dlq_1) = run_chunk(1);
        let (pq_full, committed_full, dlq_full) = run_chunk(16_384);
        assert_eq!(
            pq_1, pq_full,
            "batch=1 vs full Parquet bytes must be bit-identical (nullable={nullable})"
        );

        let merged_out = concat_batches(&committed_full[0].schema(), &committed_full).unwrap();
        assert_eq!(merged_out.schema().field(0).data_type(), &dict_str_type());
        assert_eq!(merged_out.schema().field(0).is_nullable(), nullable);
        assert_eq!(
            dict_logical_strings(merged_out.column(0)),
            vec![Some("AAPL".into()), Some("MSFT".into()), Some("MSFT".into())]
        );
        let w_starts = merged_out.column_by_name("window_start").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let sums = merged_out.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let cnts = merged_out.column_by_name("agg_count").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(w_starts.values().as_ref(), &[0, 0, 100]);
        assert_eq!(sums.values().as_ref(), &[250.0, 200.0, 300.0]);
        assert_eq!(cnts.values().as_ref(), &[2, 1, 1]);

        let merged_1 = concat_batches(&committed_1[0].schema(), &committed_1).unwrap();
        assert_eq!(dict_logical_strings(merged_1.column(0)), dict_logical_strings(merged_out.column(0)));

        // Verify DLQ batches preserve exact Dictionary type, nullability contract, and logical_nulls().
        for dlq_batches in [&dlq_1, &dlq_full] {
            let merged_dlq = concat_batches(&dlq_batches[0].schema(), dlq_batches).unwrap();
            assert_eq!(merged_dlq.num_rows(), expected_dlq_rows);
            assert_eq!(merged_dlq.schema().field(0).data_type(), &dict_str_type());
            assert_eq!(merged_dlq.schema().field(0).is_nullable(), nullable);
            if !nullable {
                assert_eq!(
                    merged_dlq.column(0).null_count(),
                    0,
                    "non-nullable Dictionary DLQ column must encode nulls in values, not keys"
                );
            }
            let ln = merged_dlq.column(0).logical_nulls().expect("DLQ logical_nulls");
            assert_eq!(
                (0..merged_dlq.num_rows()).map(|i| ln.is_null(i)).collect::<Vec<_>>(),
                expected_dlq_logical_nulls
            );
        }
    }
}

#[test]
fn r7_p1_1_event_time_window_atomic_flush_preserves_closed_windows_on_decode_error() {
    let cfg = window_cfg();
    let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };

    let src_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    // 1) Ingest 129 distinct Utf8View keys into window [0, 100), then point __key_schema to
    //    Dictionary(Int8, Utf8View) (identical arrow-row wire format, so ensure_cached_state and
    //    RowConverter::convert_rows succeed, then restore_decoded_column fails on Int8 key overflow!).
    let keys_129: Vec<String> = (0..129).map(|i| format!("SYM{i:03}")).collect();
    let rb_in = RecordBatch::try_new(
        Arc::clone(&src_schema),
        vec![
            Arc::new(StringViewArray::from(keys_129)) as ArrayRef,
            Arc::new(Int64Array::from(vec![10; 129])),
            Arc::new(Float64Array::from(vec![42.5; 129])),
        ],
    )
    .unwrap();
    op.process(&mut ctx, make_data_batch(50, rb_in, Some(vec![1; 129])), &mut state).unwrap();
    let pre_entities = state.index.active_entities();
    assert!(pre_entities >= 129);
    let saved_meta = state.get_meta_blob_arc("__key_schema").cloned().unwrap();

    let overflowing_dict_schema_json = br#"[{"n":"sym","t":{"Dict":["I8","Utf8View"]},"u":false}]"#;
    state.set_meta_blob("__key_schema", Arc::from(overflowing_dict_schema_json.as_slice()));
    let mut op_cold = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
    let pre_synth = ctx.synthesized_rows;
    assert!(
        op_cold.on_watermark(&mut ctx, 200, 0, &mut state).is_err(),
        "129 distinct keys cast to Dictionary(Int8, Utf8View) must fail inside build_window_output_batch"
    );
    assert_eq!(state.index.active_entities(), pre_entities, "decode error in on_watermark must NOT retire closed windows");
    assert_eq!(state.get_scalar_i64("__wm"), Some(50), "decode error must NOT advance __wm");
    assert_eq!(ctx.synthesized_rows, pre_synth, "decode error must NOT increment synthesized_rows");

    // Restoring valid __key_schema & flushing must emit all 129 intact windows [0, 100) with sum=42.5!
    state.set_meta_blob("__key_schema", saved_meta);
    let flushed = op_cold.on_watermark(&mut ctx, 200, 0, &mut state).unwrap();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].num_rows(), 129);
    assert_eq!(
        flushed[0].payload.column_by_name("sym").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        "SYM000"
    );
    assert_eq!(
        flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0),
        42.5
    );
    assert_eq!(state.index.active_entities(), 0, "successful flush must cleanly retire all closed windows");

    // 2) Verify process() flush path with a genuine restore_decoded_column Err (zero metadata tampering):
    //    128 distinct clean Dictionary(Int8, Utf8View) non-nullable windows + 1 value-null dirty row
    //    at wm=200 overflows i8 dictionary keys during build_window_output_batch -> MUST NOT wipe the 128 windows!
    let mut op_i8 = EventTimeWindowCartridge::new(cfg).unwrap();
    let mut st_i8 = VNodeState::new(0);
    let mut ctx_i8 = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };
    let i8_dict_dt = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8View));
    let i8_schema = Arc::new(Schema::new(vec![
        Field::new("sym", i8_dict_dt, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let distinct_vals: Vec<String> = (0..128).map(|i| format!("K{i:03}")).collect();
    let keys_128: Vec<i8> = (0..128).map(|i| i as i8).collect();
    let rb_128 = RecordBatch::try_new(
        Arc::clone(&i8_schema),
        vec![
            Arc::new(
                DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(keys_128),
                    Arc::new(StringViewArray::from(distinct_vals)),
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![10; 128])),
            Arc::new(Float64Array::from(vec![1.0; 128])),
        ],
    )
    .unwrap();
    op_i8.process(&mut ctx_i8, make_data_batch(50, rb_128, None), &mut st_i8).unwrap();
    let pre_128_entities = st_i8.index.active_entities();
    assert!(pre_128_entities >= 128);

    // Dirty value-null row at wm=200 attempts to flush 128 distinct keys + 1 null -> 129 entries > i8::MAX + 1.
    let rb_null = RecordBatch::try_new(
        Arc::clone(&i8_schema),
        vec![
            Arc::new(
                DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(vec![0_i8]),
                    Arc::new(StringViewArray::from(vec![None::<&str>])),
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![20])),
            Arc::new(Float64Array::from(vec![5.0])),
        ],
    )
    .unwrap();
    ctx_i8.watermark_ts = 200;
    assert!(
        op_i8.process(&mut ctx_i8, make_data_batch(200, rb_null, None), &mut st_i8).is_err(),
        "Int8 dictionary key overflow in build_window_output_batch must return Err"
    );
    assert_eq!(st_i8.index.active_entities(), pre_128_entities, "process flush error must preserve all 128 windows");
    assert_eq!(st_i8.get_scalar_i64("__wm"), Some(50), "process flush error must NOT advance __wm");
    assert_eq!(ctx_i8.synthesized_rows, 0);

    // Subsequent clean on_watermark flushes all 128 intact windows cleanly!
    let flushed_128 = op_i8.on_watermark(&mut ctx_i8, 200, 0, &mut st_i8).unwrap();
    assert_eq!(flushed_128.len(), 1);
    assert_eq!(flushed_128[0].num_rows(), 128);
    assert_eq!(ctx_i8.synthesized_rows, 128);
    assert_eq!(st_i8.index.active_entities(), 0);
}

#[test]
fn r7_p1_2_pk_dedup_non_nullable_dict_pk_and_non_pk_value_nulls_and_ddl() {
    // --- A) Non-nullable Dictionary(Int32, Utf8View) PK column containing value-null ---
    let pk_dict = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(StringViewArray::from(vec![Some("k1"), None])),
    )
    .unwrap();
    let pk_schema = Arc::new(Schema::new(vec![
        Field::new("pk", dict_str_type(), false),
        Field::new("v", DataType::Int64, false),
    ]));
    let pk_rb = RecordBatch::try_new(
        Arc::clone(&pk_schema),
        vec![Arc::new(pk_dict) as ArrayRef, Arc::new(Int64Array::from(vec![10, 20]))],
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
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let out = pk_op.process(&mut ctx, make_data_batch(100, pk_rb, None), &mut state).unwrap();
    assert_eq!(out.num_rows(), 2);
    assert_eq!(out.dlq_count(), 1);
    assert!(out.is_row_valid(0) && !out.is_row_valid(1));
    assert_eq!(out.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);
    assert!(!out.payload.schema().field(0).is_nullable());
    assert_eq!(out.payload.column(0).null_count(), 0, "keys.null_count() must stay 0");
    let pk_ln = out.payload.column(0).logical_nulls().expect("logical nulls");
    assert!(!pk_ln.is_null(0) && pk_ln.is_null(1));
    assert_eq!(dict_logical_strings(out.payload.column(0)), vec![Some("k1".into()), None]);
    assert_eq!(state.index.active_entities(), 1);

    // --- B) Non-nullable Dictionary(Int32, Utf8View) non-PK column containing value-nulls (uniform + DDL multi-schema) ---
    let mut val_op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec!["tag".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let mut val_state = VNodeState::new(0);
    let mut val_ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", dict_str_type(), false),
    ]));
    let tag1 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(StringViewArray::from(vec![Some("alpha"), None])),
    )
    .unwrap();
    let rb1 = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(tag1) as ArrayRef],
    )
    .unwrap();
    let out1 = val_op.process(&mut val_ctx, make_data_batch(100, rb1, None), &mut val_state).unwrap();
    assert_eq!(out1.dlq_count(), 0);
    assert!(!out1.payload.schema().field(1).is_nullable());
    assert_eq!(out1.payload.column(1).null_count(), 0);
    let ln1 = out1.payload.column(1).logical_nulls().unwrap();
    assert!(!ln1.is_null(0) && ln1.is_null(1));
    assert_eq!(dict_logical_strings(out1.payload.column(1)), vec![Some("alpha".into()), None]);

    // Wave 2 with DDL evolution (+ nullable `extra` column) updates id=1 -> None and id=2 -> "beta",
    // hitting row_codec's multi-schema path (old schema_id=0 retractions + new schema_id=1 inserts).
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", dict_str_type(), false),
        Field::new("extra", DataType::Int64, true),
    ]));
    let tag2 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![1, 0]),
        Arc::new(StringViewArray::from(vec![Some("beta"), None])),
    )
    .unwrap();
    let rb2 = RecordBatch::try_new(
        Arc::clone(&s2),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(tag2) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(99), None])),
        ],
    )
    .unwrap();
    let out2 = val_op.process(&mut val_ctx, make_data_batch(200, rb2, None), &mut val_state).unwrap();
    assert_eq!(out2.dlq_count(), 0);
    assert_eq!(out2.num_rows(), 4, "2 retractions (-1) + 2 upserts (+1)");
    assert!(!out2.payload.schema().field(1).is_nullable());
    assert_eq!(out2.payload.column(1).null_count(), 0);
    assert_eq!(
        dict_logical_strings(out2.payload.column(1)),
        vec![Some("alpha".into()), None, None, Some("beta".into())]
    );
    let ln2 = out2.payload.column(1).logical_nulls().unwrap();
    assert_eq!((0..4).map(|i| ln2.is_null(i)).collect::<Vec<_>>(), vec![false, true, true, false]);
    assert_eq!(
        (0..4).map(|i| out2.z_weight(i)).collect::<Vec<_>>(),
        vec![-1, 1, -1, 1]
    );
}

#[test]
fn r7_p1_2_scd_type2_non_nullable_dict_pk_and_non_pk_value_nulls_and_ddl() {
    // --- A) Non-nullable Dictionary(Int32, Utf8View) PK column containing value-null ---
    let pk_dict = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(StringViewArray::from(vec![Some("k1"), None])),
    )
    .unwrap();
    let pk_schema = Arc::new(Schema::new(vec![
        Field::new("pk", dict_str_type(), false),
        Field::new("v", DataType::Int64, false),
    ]));
    let pk_rb = RecordBatch::try_new(
        Arc::clone(&pk_schema),
        vec![Arc::new(pk_dict) as ArrayRef, Arc::new(Int64Array::from(vec![10, 20]))],
    )
    .unwrap();

    let mut scd_pk = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["pk".into()],
        tracked_columns: vec!["v".into()],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let mut st_pk = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let out_pk = scd_pk.process(&mut ctx, make_data_batch(100, pk_rb, None), &mut st_pk).unwrap();
    assert_eq!(out_pk.num_rows(), 2);
    assert_eq!(out_pk.dlq_count(), 1);
    assert!(out_pk.is_row_valid(0) && !out_pk.is_row_valid(1));
    assert_eq!(out_pk.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);
    assert!(!out_pk.payload.schema().field(0).is_nullable());
    assert_eq!(out_pk.payload.column(0).null_count(), 0);
    let pk_ln = out_pk.payload.column(0).logical_nulls().unwrap();
    assert!(!pk_ln.is_null(0) && pk_ln.is_null(1));
    assert_eq!(dict_logical_strings(out_pk.payload.column(0)), vec![Some("k1".into()), None]);

    // --- B) Non-nullable Dictionary(Int32, Utf8View) non-PK tracked column with value-nulls + DDL ---
    let mut scd_val = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec!["tag".into()],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let mut st_val = VNodeState::new(0);
    let mut ctx_val = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", dict_str_type(), false),
    ]));
    let tag1 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![0, 1]),
        Arc::new(StringViewArray::from(vec![Some("v1"), None])),
    )
    .unwrap();
    let rb1 = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(tag1) as ArrayRef],
    )
    .unwrap();
    let out1 = scd_val.process(&mut ctx_val, make_data_batch(100, rb1, None), &mut st_val).unwrap();
    assert_eq!(out1.dlq_count(), 0);
    assert!(!out1.payload.schema().field(1).is_nullable());
    assert_eq!(out1.payload.column(1).null_count(), 0);
    assert_eq!(dict_logical_strings(out1.payload.column(1)), vec![Some("v1".into()), None]);

    // Wave 2 at wm=200 with DDL evolution (+ nullable `note`): transitions id=1 ("v1" -> None) and id=2 (None -> "v2").
    ctx_val.watermark_ts = 200;
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", dict_str_type(), false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let tag2 = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![1, 0]),
        Arc::new(StringViewArray::from(vec![Some("v2"), None])),
    )
    .unwrap();
    let rb2 = RecordBatch::try_new(
        Arc::clone(&s2),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(tag2) as ArrayRef,
            Arc::new(StringViewArray::from(vec![Some("closed"), None])),
        ],
    )
    .unwrap();
    let out2 = scd_val.process(&mut ctx_val, make_data_batch(200, rb2, None), &mut st_val).unwrap();
    assert_eq!(out2.dlq_count(), 0);
    assert_eq!(out2.num_rows(), 4);
    assert!(!out2.payload.schema().field(1).is_nullable());
    assert_eq!(out2.payload.column(1).null_count(), 0);
    assert_eq!(
        dict_logical_strings(out2.payload.column(1)),
        vec![Some("v1".into()), None, None, Some("v2".into())]
    );
    let ln2 = out2.payload.column(1).logical_nulls().unwrap();
    assert_eq!((0..4).map(|i| ln2.is_null(i)).collect::<Vec<_>>(), vec![false, true, true, false]);
    let is_cur = out2.payload.column_by_name("is_current").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(
        (0..4).map(|i| is_cur.value(i)).collect::<Vec<_>>(),
        vec![false, true, false, true]
    );
    let vt = out2.payload.column_by_name("valid_to").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        (0..4).map(|i| (!vt.is_null(i)).then(|| vt.value(i))).collect::<Vec<_>>(),
        vec![Some(200), None, Some(200), None]
    );
}

#[test]
fn r7_p1_nested_struct_list_and_fsl_dict_end_to_end_across_sync_and_window() {
    let dict_dt = dict_str_type();

    // 1) PkDeduplicateUpsert + ScdType2 with nested Struct, List, and FixedSizeList holding Dictionary children
    let struct_fields = Fields::from(vec![
        Arc::new(Field::new("d", dict_dt.clone(), false)),
        Arc::new(Field::new("n", DataType::Int64, false)),
    ]);
    let s_col = StructArray::try_new(
        struct_fields.clone(),
        vec![
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 0]),
                    Arc::new(StringViewArray::from(vec![Some("s1")])),
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let l_col = ListArray::try_new(
        Arc::new(Field::new("item", dict_dt.clone(), true)),
        OffsetBuffer::new(vec![0, 2, 3].into()),
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 1, 2]),
                Arc::new(StringViewArray::from(vec![Some("a"), None, Some("b")])),
            )
            .unwrap(),
        ),
        None,
    )
    .unwrap();
    let fl_col = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", dict_dt.clone(), false)),
        2,
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 1, 0, 1]),
                Arc::new(StringViewArray::from(vec![Some("p"), Some("q")])),
            )
            .unwrap(),
        ),
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let nested_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Struct(struct_fields.clone()), true),
        Field::new("ls", DataType::List(Arc::new(Field::new("item", dict_dt.clone(), true))), false),
        Field::new("fl", DataType::FixedSizeList(Arc::new(Field::new("item", dict_dt.clone(), false)), 2), true),
    ]));
    let nested_rb = RecordBatch::try_new(
        Arc::clone(&nested_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(s_col),
            Arc::new(l_col),
            Arc::new(fl_col),
        ],
    )
    .unwrap();

    let mut pk_op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec![],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let pk_out = pk_op
        .process(&mut ctx, make_data_batch(100, nested_rb.clone(), None), &mut VNodeState::new(0))
        .unwrap();
    assert_eq!(pk_out.dlq_count(), 0);
    assert_eq!(pk_out.payload.schema(), nested_schema);
    let out_la = pk_out.payload.column(2).as_any().downcast_ref::<ListArray>().unwrap();
    let out_ln = out_la.values().logical_nulls().unwrap();
    assert_eq!((0..3).map(|i| out_ln.is_null(i)).collect::<Vec<_>>(), vec![false, true, false]);

    let mut scd_op = ScdType2Cartridge::new(ScdType2Config {
        key_columns: vec!["id".into()],
        tracked_columns: vec![],
        valid_from_column: "valid_from".into(),
        valid_to_column: "valid_to".into(),
        is_current_column: "is_current".into(),
    })
    .unwrap();
    let scd_out = scd_op
        .process(&mut ctx, make_data_batch(100, nested_rb, None), &mut VNodeState::new(0))
        .unwrap();
    assert_eq!(scd_out.dlq_count(), 0);
    assert_eq!(scd_out.payload.column(1).data_type(), nested_schema.field(1).data_type());
    assert_eq!(scd_out.payload.column(3).data_type(), nested_schema.field(3).data_type());

    // 2) EventTimeWindowCartridge with a Struct partition key containing a non-nullable Dictionary child
    let win_key = StructArray::try_new(
        struct_fields.clone(),
        vec![
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0, 0]),
                    Arc::new(StringViewArray::from(vec![Some("AAPL")])),
                )
                .unwrap(),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1])),
        ],
        Some(NullBuffer::from(vec![true, false])),
    )
    .unwrap();
    let win_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Struct(struct_fields), true),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let win_rb = RecordBatch::try_new(
        Arc::clone(&win_schema),
        vec![
            Arc::new(win_key) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Float64Array::from(vec![50.0, 99.0])),
        ],
    )
    .unwrap();
    let mut win_op = EventTimeWindowCartridge::new(window_cfg()).unwrap();
    let mut win_state = VNodeState::new(0);
    let mut win_ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let win_out = win_op.process(&mut win_ctx, make_data_batch(100, win_rb, None), &mut win_state).unwrap();
    assert_eq!(win_out.num_rows(), 2, "1 flushed window + 1 DLQ row for NULL struct key");
    assert_eq!(win_out.dlq_count(), 1);
    assert!(win_out.is_row_valid(0) && !win_out.is_row_valid(1));
    assert_eq!(win_out.payload.column(0).data_type(), win_schema.field(0).data_type());
}
