//! Round-2 audit regressions for `deltaring-plan` (#221 P1 #2, P1 #4, P1 #5):
//! - P1 #2: `CASE`/`COALESCE` recursive widening on `List`/`LargeList`/`Struct` (nullability,
//!   inner supertype widening, inner overflow DLQ, short-circuit safety), `Float16` non-finite
//!   sanitization (top-level & nested), and `Date64 + Timestamp(Second)` ms preservation.
//! - P1 #4: `VNodeState::state_tag()` stability for slot-0 `EventTimeWindowCartridge` and
//!   `PkDeduplicateUpsertCartridge(state_ttl)` when downstream slot >= 1 mutates state.
//! - P1 #5: Composed multi-stage ejected-style Mode-B cartridge at runtime slot >= 1 uses
//!   non-colliding hierarchical `slot_id`s across live execution and Parquet checkpoint recovery.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::types::Float16Type;
use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, Date64Array, Decimal128Array, Float16Array,
    Float64Array, Int32Array, Int64Array, LargeListArray, ListArray, RecordBatch, StringViewArray,
    StructArray, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_plan::{
    DlqSafeExpr, EventTimeWindowCartridge, EventTimeWindowConfig, LiteralValue, NamedExpr,
    PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, StreamJoinCartridge,
    StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge, VectorProjectFilterConfig,
    WindowAggKind, WindowKind,
};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, EvalContext,
    OperatorCartridge,
};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore, VNodeState};

fn run_vpf(cfg: VectorProjectFilterConfig, rb: RecordBatch) -> DeltaBatch {
    let mut op = VectorProjectFilterCartridge::new(cfg).expect("vpf");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32);
    let batch = DeltaBatch::try_new(env, rb, None, None).unwrap();
    op.process(&mut ctx, batch, &mut state).unwrap()
}

#[test]
fn r2_p1_2a_case_coalesce_nested_list_and_struct_widening_never_aborts_or_corrupts() {
    let non_null_i64_field = Arc::new(Field::new("item", DataType::Int64, false));
    let nullable_i64_field = Arc::new(Field::new("item", DataType::Int64, true));
    let nullable_i32_field = Arc::new(Field::new("item", DataType::Int32, true));

    // Branch 0: List(Int64, non-null) = [[1, 2], [3]]
    let l_nn = ListArray::new(
        Arc::clone(&non_null_i64_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3])),
        Arc::new(Int64Array::from(vec![1i64, 2, 3])),
        None,
    );
    // Branch 1: List(Int64, nullable) = [[None, Some(5_000_000_000)], [Some(42)]]
    let big_val = 5_000_000_000_i64;
    let l_null = ListArray::new(
        Arc::clone(&nullable_i64_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3])),
        Arc::new(Int64Array::from(vec![None, Some(big_val), Some(42)])),
        None,
    );
    // Branch 2: List(Int32, nullable) = [[Some(10)], [Some(20)]]
    let l_i32 = ListArray::new(
        Arc::clone(&nullable_i32_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
        Arc::new(Int32Array::from(vec![Some(10i32), Some(20)])),
        None,
    );
    // Branch 3: LargeList(Int64, nullable) = [[Some(big_val)], [Some(7)]]
    let ll_i64 = LargeListArray::new(
        Arc::clone(&nullable_i64_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 1, 2])),
        Arc::new(Int64Array::from(vec![Some(big_val), Some(7)])),
        None,
    );

    // Struct branches: non-null Int32 vs nullable Int64 containing NULL & 5_000_000_000.
    let st_nn_fields: Fields = vec![Arc::new(Field::new("x", DataType::Int32, false))].into();
    let st_null_fields: Fields = vec![Arc::new(Field::new("x", DataType::Int64, true))].into();
    let st_nn = StructArray::new(
        st_nn_fields.clone(),
        vec![Arc::new(Int32Array::from(vec![7i32, 8]))],
        None,
    );
    let st_null = StructArray::new(
        st_null_fields.clone(),
        vec![Arc::new(Int64Array::from(vec![None, Some(big_val)]))],
        None,
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("cond", DataType::Boolean, false),
        Field::new("l_nn", DataType::List(non_null_i64_field), false),
        Field::new("l_null", DataType::List(nullable_i64_field), false),
        Field::new("l_i32", DataType::List(nullable_i32_field), false),
        Field::new("ll_i64", DataType::LargeList(Arc::new(Field::new("item", DataType::Int64, true))), false),
        Field::new("st_nn", DataType::Struct(st_nn_fields), false),
        Field::new("st_null", DataType::Struct(st_null_fields), false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![false, false])),
            Arc::new(l_nn),
            Arc::new(l_null),
            Arc::new(l_i32),
            Arc::new(ll_i64),
            Arc::new(st_nn),
            Arc::new(st_null),
        ],
    )
    .unwrap();

    let out = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec![
                "cond".into(), "l_nn".into(), "l_null".into(), "l_i32".into(),
                "ll_i64".into(), "st_nn".into(), "st_null".into(),
            ],
            predicate: None,
            projections: vec![
                // 1. Non-null List vs Nullable List with inner NULL (must NOT abort!)
                NamedExpr {
                    expr: DlqSafeExpr::Case {
                        when_then: vec![(
                            DlqSafeExpr::Column("cond".into()),
                            DlqSafeExpr::Column("l_nn".into()),
                        )],
                        else_expr: Some(Box::new(DlqSafeExpr::Column("l_null".into()))),
                    },
                    alias: "case_list_null".into(),
                },
                // 2. List(Int32) vs List(Int64) with 5_000_000_000 (must widen to Int64 without corrupting!)
                NamedExpr {
                    expr: DlqSafeExpr::Case {
                        when_then: vec![(
                            DlqSafeExpr::Column("cond".into()),
                            DlqSafeExpr::Column("l_i32".into()),
                        )],
                        else_expr: Some(Box::new(DlqSafeExpr::Column("l_null".into()))),
                    },
                    alias: "case_list_widen".into(),
                },
                // 3. List(Int32) vs LargeList(Int64) -> LargeList(Int64)
                NamedExpr {
                    expr: DlqSafeExpr::Case {
                        when_then: vec![(
                            DlqSafeExpr::Column("cond".into()),
                            DlqSafeExpr::Column("l_i32".into()),
                        )],
                        else_expr: Some(Box::new(DlqSafeExpr::Column("ll_i64".into()))),
                    },
                    alias: "case_llist".into(),
                },
                // 4. Struct { x: Int32 non-null } vs Struct { x: Int64 nullable } -> Struct { x: Int64 nullable }
                NamedExpr {
                    expr: DlqSafeExpr::Case {
                        when_then: vec![(
                            DlqSafeExpr::Column("cond".into()),
                            DlqSafeExpr::Column("st_nn".into()),
                        )],
                        else_expr: Some(Box::new(DlqSafeExpr::Column("st_null".into()))),
                    },
                    alias: "case_struct".into(),
                },
            ],
            table_id_filter: None,
        },
        rb,
    );

    assert_eq!(out.dlq_count(), 0);
    // Check case_list_null row 0 = [None, Some(5_000_000_000)]
    let c0 = out.payload.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    let c0_r0 = c0.value(0);
    let c0_i64 = c0_r0.as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(c0_i64.is_null(0));
    assert_eq!(c0_i64.value(1), big_val);

    // Check case_list_widen widened inner element to Int64 (exact 5_000_000_000, not truncated to null!)
    let c1 = out.payload.column(1).as_any().downcast_ref::<ListArray>().unwrap();
    let c1_r0 = c1.value(0);
    let c1_i64 = c1_r0.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(c1_i64.value(1), big_val);

    // Check case_llist widened to LargeList(Int64)
    let c2 = out.payload.column(2).as_any().downcast_ref::<LargeListArray>().unwrap();
    assert_eq!(c2.value(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), big_val);

    // Check case_struct widened to Struct { x: Int64 nullable } with row 0 = NULL, row 1 = 5_000_000_000
    let c3 = out.payload.column(3).as_any().downcast_ref::<StructArray>().unwrap();
    let sx = c3.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(sx.is_null(0));
    assert_eq!(sx.value(1), big_val);
}

#[test]
fn r2_p1_2b_nested_inner_overflow_float16_non_finite_and_date64_ms_preservation() {
    type F16 = <Float16Type as ArrowPrimitiveType>::Native;
    let f16_ok = F16::from_f32(1.5);
    let f16_nan = F16::NAN;
    let f16_inf = F16::INFINITY;

    let overflow_d38: i128 = 10_i128.pow(36);
    let d38_field = Arc::new(Field::new("item", DataType::Decimal128(38, 2), false));
    let d10_field = Arc::new(Field::new("item", DataType::Decimal128(10, 4), true));
    // Row 0 fits (123.45), Row 1 overflows Decimal128(38, 4) inside list (non-null field!), Row 2 fits (50.00).
    let list_d38 = ListArray::new(
        Arc::clone(&d38_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 3])),
        Arc::new(
            Decimal128Array::from(vec![12_345_i128, overflow_d38, 5_000_i128])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
        None,
    );
    let list_d10 = ListArray::new(
        Arc::clone(&d10_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 3])),
        Arc::new(
            Decimal128Array::from(vec![Some(10_000_i128), Some(20_000_i128), Some(30_000_i128)])
                .with_precision_and_scale(10, 4)
                .unwrap(),
        ),
        None,
    );

    let f16_list_field = Arc::new(Field::new("item", DataType::Float16, false));
    let list_f16 = ListArray::new(
        Arc::clone(&f16_list_field),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2, 3])),
        Arc::new(Float16Array::from(vec![f16_ok, f16_inf, f16_ok])),
        None,
    );

    let d64_ms = 1_700_000_000_789_i64;
    let ts_sec = 1_700_000_001_i64;
    let schema = Arc::new(Schema::new(vec![
        Field::new("take_a", DataType::Boolean, false),
        Field::new("list_d38", DataType::List(d38_field), false),
        Field::new("list_d10", DataType::List(d10_field), false),
        Field::new("f16_col", DataType::Float16, true),
        Field::new("list_f16", DataType::List(f16_list_field), false),
        Field::new("d64", DataType::Date64, true),
        Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![true, true, false])),
            Arc::new(list_d38),
            Arc::new(list_d10),
            Arc::new(Float16Array::from(vec![Some(f16_ok), Some(f16_nan), Some(f16_ok)])),
            Arc::new(list_f16),
            Arc::new(Date64Array::from(vec![Some(d64_ms), None, Some(d64_ms + 1)])),
            Arc::new(TimestampSecondArray::from(vec![Some(ts_sec), Some(ts_sec), None])),
        ],
    )
    .unwrap();

    // 1. Inner decimal overflow inside non-null List routes row 1 to DLQ CastOrNumericOverflow without abort!
    let out_ov = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["take_a".into(), "list_d38".into(), "list_d10".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Case {
                    when_then: vec![(
                        DlqSafeExpr::Column("take_a".into()),
                        DlqSafeExpr::Column("list_d38".into()),
                    )],
                    else_expr: Some(Box::new(DlqSafeExpr::Column("list_d10".into()))),
                },
                alias: "d_list".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_ov.is_row_valid(0));
    assert!(!out_ov.is_row_valid(1), "inner list Decimal128 overflow must DLQ row 1");
    assert!(out_ov.is_row_valid(2));
    assert_eq!(out_ov.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);

    // 2. Top-level Float16 NaN in COALESCE -> DLQ NonFiniteFloat & sanitized!
    let out_f16 = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["f16_col".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("f16_col".into()),
                    DlqSafeExpr::Literal(LiteralValue::Null),
                ]),
                alias: "f16_out".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_f16.is_row_valid(0));
    assert!(!out_f16.is_row_valid(1), "Float16::NAN must route to DLQ NonFiniteFloat");
    assert!(out_f16.is_row_valid(2));
    assert_eq!(out_f16.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
    let f16_arr = out_f16.payload.column(0).as_any().downcast_ref::<Float16Array>().unwrap();
    assert!(f16_arr.value(1).is_finite(), "non-finite Float16 must be scrubbed");

    // 3. Nested List(Float16) containing INFINITY on row 1 -> DLQ NonFiniteFloat & scrubbed!
    let out_lf16 = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["list_f16".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("list_f16".into()),
                    DlqSafeExpr::Literal(LiteralValue::Null),
                ]),
                alias: "lf16_out".into(),
            }],
            table_id_filter: None,
        },
        rb.clone(),
    );
    assert!(out_lf16.is_row_valid(0));
    assert!(!out_lf16.is_row_valid(1), "nested List(Float16::INFINITY) must route to DLQ");
    assert!(out_lf16.is_row_valid(2));
    assert_eq!(out_lf16.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
    let lf16_arr = out_lf16.payload.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    assert!(lf16_arr.value(1).as_any().downcast_ref::<Float16Array>().unwrap().value(0).is_finite());

    // 4. Date64 + Timestamp(Second, None) -> Timestamp(Millisecond, None) preserving 789ms!
    let out_ts = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["d64".into(), "ts_s".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("d64".into()),
                    DlqSafeExpr::Column("ts_s".into()),
                ]),
                alias: "ts_out".into(),
            }],
            table_id_filter: None,
        },
        rb,
    );
    assert_eq!(out_ts.dlq_count(), 0);
    assert_eq!(out_ts.payload.column(0).data_type(), &DataType::Timestamp(TimeUnit::Millisecond, None));
    let ts_ms = out_ts.payload.column(0).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
    assert_eq!(ts_ms.value(0), d64_ms, "Date64 milliseconds must NOT be truncated");
    assert_eq!(ts_ms.value(1), ts_sec * 1_000);
    assert_eq!(ts_ms.value(2), d64_ms + 1);
}

#[test]
fn r2_p1_4_slot0_state_tag_stays_stable_when_slot1_stateful_operator_mutates() {
    // 2-stage pipeline: slot 0 = EventTimeWindowCartridge, slot 1 = CausalVwapCartridge.
    // Mutating slot 1 MUST NOT invalidate slot 0's state_tag()!
    let win_cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "px".into(),
        window_type: WindowKind::Tumbling { size: 100 },
        aggregations: vec![WindowAggKind::Sum],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![
            Box::new(EventTimeWindowCartridge::new(win_cfg).unwrap()),
            Box::new(CausalVwapCartridge::new()),
        ],
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let mk_frame = |ts: i64, px: f64| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL"])),
                Arc::new(Int64Array::from(vec![ts])),
                Arc::new(Float64Array::from(vec![px])),
                Arc::new(StringViewArray::from(vec!["AAPL"])),
                Arc::new(Float64Array::from(vec![px])),
                Arc::new(Float64Array::from(vec![10.0])),
            ],
        )
        .unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, ts, 1, 1), rb, None, None).unwrap()
    };

    rt.step_frame(mk_frame(10, 100.0)).unwrap();
    let tag_after_batch1 = rt.state_shards.shard(0).unwrap().state_tag();
    let total_after_batch1 = rt.state_shards.shard(0).unwrap().total_mutation_gen();

    // Mutate slot 1 directly (as downstream operator does on every micro-batch / watermark).
    rt.state_shards.shard_mut(0).slot_mut(1).set_scalar_i64("downstream_tick", 1);
    assert_eq!(
        rt.state_shards.shard(0).unwrap().state_tag(),
        tag_after_batch1,
        "slot-1 mutation must NOT invalidate slot-0 state_tag() cache key"
    );
    assert_ne!(
        rt.state_shards.shard(0).unwrap().total_mutation_gen(),
        total_after_batch1,
        "total_mutation_gen() must still reflect slot-1 mutation for checkpoint persistence"
    );

    // Also verify PkDeduplicateUpsertCartridge(state_ttl) at slot 0 + slot 1 stateful op!
    let dedup_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["pk".into()],
        value_columns: vec!["v".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: Some(1_000),
    };
    let mut rt_dedup = DeterministicRingRuntime::new(
        None,
        vec![Box::new(PkDeduplicateUpsertCartridge::new(dedup_cfg).unwrap())],
        None,
    );
    let d_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Utf8View, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let drb = RecordBatch::try_new(
        Arc::clone(&d_schema),
        vec![Arc::new(StringViewArray::from(vec!["K1"])), Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    rt_dedup
        .step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 50, 1, 1), drb, None, None).unwrap())
        .unwrap();
    let dedup_tag = rt_dedup.state_shards.shard(0).unwrap().state_tag();
    rt_dedup.state_shards.shard_mut(0).slot_mut(1).set_scalar_i64("sibling_mut", 99);
    assert_eq!(rt_dedup.state_shards.shard(0).unwrap().state_tag(), dedup_tag);
}

/// Mimics a 2-stage ejected cartridge (`deltaring eject`) whose `process` calls
/// `state.slot_mut(0)` and `state.slot_mut(1)` on two Mode-B `StreamJoinCartridge` stages.
struct EjectedTwoStageJoin {
    stage_0: StreamJoinCartridge,
    stage_1: StreamJoinCartridge,
}

impl OperatorCartridge for EjectedTwoStageJoin {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "ejected_two_stage_join",
            read_columns: &["k", "side", "val"],
            write_columns: &["s0_val", "s1_val"],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        // Stage 0 joins side=="R0"; Stage 1 joins side=="R1" on the EXACT same key "K1"!
        batch = self.stage_0.process(ctx, batch, state.slot_mut(0))?;
        self.stage_1.process(ctx, batch, state.slot_mut(1))
    }
}

struct DummySlot0Op;
impl OperatorCartridge for DummySlot0Op {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "dummy_slot0",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }
    fn process(&mut self, _ctx: &mut EvalContext, batch: DeltaBatch, state: &mut VNodeState) -> Result<DeltaBatch, CoreError> {
        state.set_scalar_i64("seen", state.get_scalar_i64("seen").unwrap_or(0) + 1);
        Ok(batch)
    }
}

fn join_cfg(right_side: &str, prefix: &str) -> StreamJoinConfig {
    StreamJoinConfig {
        key_columns: vec!["k".into()],
        left_pk_columns: vec!["pk".into()],
        right_pk_columns: vec!["pk".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["val".into()],
        right_value_types: Vec::new(),
        output_prefix: prefix.into(),
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some(right_side.into()),
        bloom_bits_per_vnode: 4_096,
        max_emit_rows_per_batch: 1_000,
        max_emit_bytes_per_batch: 1024 * 1024,
        join_type: StreamJoinType::Inner,
        state_ttl: None,
    }
}

#[test]
fn r2_p1_5_nested_ejected_mode_b_cartridge_at_slot_1_has_isolated_keys_and_checkpoint_parity() {
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mk_ops = || -> Vec<Box<dyn OperatorCartridge>> {
        vec![
            Box::new(DummySlot0Op),
            Box::new(EjectedTwoStageJoin {
                stage_0: StreamJoinCartridge::new(join_cfg("R0", "s0_")).unwrap(),
                stage_1: StreamJoinCartridge::new(join_cfg("R1", "s1_")).unwrap(),
            }),
            Box::new(StreamJoinCartridge::new(join_cfg("R2", "s2_")).unwrap()),
        ]
    };
    let mut rt = DeterministicRingRuntime::new(None, mk_ops(), None).with_mode_b(Arc::clone(&store));
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        Field::new("pk", DataType::Utf8View, false),
        Field::new("side", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let mk_row = |epoch: u64, side: &str, pk: &str, val: i64| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["K1"])),
                Arc::new(StringViewArray::from(vec![pk])),
                Arc::new(StringViewArray::from(vec![side])),
                Arc::new(Int64Array::from(vec![val])),
            ],
        )
        .unwrap();
        let env = FrameEnvelope::new_data(1, 1, 0, epoch, (epoch * 100) as i64, 1, 1);
        DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(vec![1i32]))).unwrap()
    };

    // Populate right side of stage_0 (slot_id=1), stage_1 (nested slot_id=65), and op 2 (slot_id=2)
    // using the EXACT SAME join key "K1" and pk "P1", with distinct values 111, 222, 333!
    // Note: an R0 frame gets consumed by stage_0 (as right-side); R1 passes through stage_0 as left-side
    // (0 matches until R0 is seeded? So seed R0, R1, R2 using separate direct stage checks or distinct order!):
    // Seed R2 first? Actually in a 3-join chain, R0 is consumed by stage_0; R1 is NOT R0 so stage_0 treats R1
    // as a left probe (joins with R0 -> emits row with side="R1"!), which stage_1 then consumes as R1 right-side!
    // And R2 probes stage_0 (matches R0) -> probes stage_1 (matches R1) -> consumed by op 2 as R2 right-side!
    rt.step_frame(mk_row(1, "R0", "P1", 111)).unwrap();
    rt.step_frame(mk_row(1, "R1", "P1", 222)).unwrap();
    rt.step_frame(mk_row(1, "R2", "P1", 333)).unwrap();
    // Now send left probe "L" -> MUST match ALL THREE stages with 111, 222, 333 (zero key collision!).
    rt.step_frame(mk_row(1, "L", "PL1", 999)).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 100, 1),
        Arc::clone(&schema),
    ))
    .unwrap();

    // Verify slot_ids are strictly distinct: 0, 1, 65 (nested 1->1), 2!
    let shard = rt.state_shards.shard(0).unwrap();
    let id_op1_s0 = shard.slot(1).unwrap().slot_id;
    let id_op1_s1 = shard.slot(1).unwrap().slot(1).unwrap().slot_id;
    let id_op2 = shard.slot(2).unwrap().slot_id;
    assert_eq!(id_op1_s0, 1);
    assert_eq!(id_op2, 2);
    assert_ne!(id_op1_s1, id_op1_s0);
    assert_ne!(id_op1_s1, id_op2);

    // Check emitted probe row has exact distinct values 111, 222, 333 from the 3 isolated Mode-B slots!
    let last_out = rt.committed_batches().last().expect("probe must emit joined row");
    assert_eq!(last_out.column_by_name("s0_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 111);
    assert_eq!(last_out.column_by_name("s1_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 222);
    assert_eq!(last_out.column_by_name("s2_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 333);

    // Checkpoint & restore into fresh runtime over the same Mode-B store, then probe again!
    let dir = ScopedTempDir::new("r2_p1_5_nested_slot_ckpt");
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);
    coord.commit_epoch(&mut rt, 1, vec![1]).unwrap();

    let mut rt2 = DeterministicRingRuntime::new(None, mk_ops(), None).with_mode_b(Arc::clone(&store));
    let mut coord2 = CheckpointCoordinator::new(dir.path(), 1);
    coord2.recover_and_catch_up(&mut rt2, |_from, _to| Ok(Vec::<DeltaBatch>::new())).unwrap();

    let shard2 = rt2.state_shards.shard(0).unwrap();
    assert_eq!(shard2.slot(1).unwrap().slot_id, id_op1_s0);
    assert_eq!(shard2.slot(1).unwrap().slot(1).unwrap().slot_id, id_op1_s1);
    assert_eq!(shard2.slot(2).unwrap().slot_id, id_op2);

    rt2.step_frame(mk_row(2, "L", "PL2", 888)).unwrap();
    let probe2 = rt2.committed_batches().last().expect("post-recovery probe must still join all 3 slots");
    assert_eq!(probe2.column_by_name("s0_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 111);
    assert_eq!(probe2.column_by_name("s1_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 222);
    assert_eq!(probe2.column_by_name("s2_val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 333);
}
