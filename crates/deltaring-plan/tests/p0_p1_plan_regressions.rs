//! P0 & P1 Regression Suite for `deltaring-plan` (#103 & #106):
//! - `eject.rs`: forbids plaintext `PrivacyMaskConfig.key`, requires `${ENV:VAR}` runtime lookup,
//!   and forwards composite `state_schema_signature()` + `enable_intra_batch_zset_cancel()`.
//! - `privacy_eval.rs` & `privacy_crypto.rs`: deterministic non-string HMAC tokens across
//!   `batch=64` vs `16,384`, `Int64` output for `HmacInt64` on `Int32`, precision-bounded
//!   `Decimal128` perturbation, and DLQ on invalid string `NumericPerturb`.
//! - `expr_nested.rs`, `expr_decimal.rs`, `expr_math.rs`, `expr_funcs.rs`, `expr_str.rs`:
//!   `CASE`/`COALESCE` per-row fault short-circuiting, empty-batch `StructField`, string arity,
//!   `Decimal128` scale/shift/precision fixes, `DateTrunc` `i64::MIN` guard, ASCII `LIKE` & regex cache.
//! - `sql_asof.rs`, `sql_stateful.rs`, `sql_window.rs`, `sql_validate.rs`: UTF-8 boundary safety,
//!   lookback column validation, AST `QUALIFY` rewrite, `LEFT JOIN` residuals, self-join, stacked
//!   projections/filters, multi-col `ORDER BY`, `DISTINCT`/`FILTER`/`COUNT(nullable)`, and `rn = 1`.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringViewArray, StructArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use deltaring_core::{DeltaBatch, FrameEnvelope, FrameKind};
use deltaring_plan::eject::combine_ejected_state_schemas;
use deltaring_plan::{
    eject_rust_cartridge, BinaryOp, ChannelEdge, DlqSafeExpr, LiteralValue, MaskRuleKind,
    NamedExpr, OperatorNode, PartitionStrategy, PipelineTopology, PlanError, PrivacyColumnRule,
    PrivacyMaskCartridge, PrivacyMaskConfig, ScalarFunc, VectorProjectFilterCartridge,
    VectorProjectFilterConfig,
};
use deltaring_ring::{
    export_batches_to_alp_parquet, slice_into_deltaring_frames, DeterministicRingRuntime,
    EvalContext, OperatorCartridge, OperatorStateSchema,
};
use deltaring_state::VNodeState;

fn run_vpf(cfg: VectorProjectFilterConfig, rb: RecordBatch) -> Result<DeltaBatch, deltaring_core::CoreError> {
    let mut op = VectorProjectFilterCartridge::new(cfg).expect("vpf cfg");
    let rows = rb.num_rows() as u32;
    let batch = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, rows),
        rb,
        None,
        None,
    )
    .expect("batch");
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);
    op.process(&mut ctx, batch, &mut state)
}

#[test]
fn eject_rejects_plaintext_privacy_key_and_emits_env_lookup_and_composite_schema() {
    let plaintext_topo = PipelineTopology {
        pipeline_id: 1,
        name: "pii_plain".into(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "privacy_mask".into(),
            contract: None,
            config_payload: serde_json::to_vec(&PrivacyMaskConfig {
                key: "PLAINTEXT_SUPER_SECRET".into(),
                default_domain: "d".into(),
                rules: vec![PrivacyColumnRule {
                    column: "email".into(),
                    kind: MaskRuleKind::HmacToken { domain: None, prefix: None, hex_len: Some(16) },
                }],
            })
            .unwrap(),
            wasm_module: None,
        }],
        edges: vec![],
    };
    let err = eject_rust_cartridge(&plaintext_topo).expect_err("plaintext key must be rejected");
    assert!(matches!(err, PlanError::InvalidConfig { .. }));

    let env_topo = PipelineTopology {
        pipeline_id: 2,
        name: "pii_env_multi".into(),
        schema_version: 1,
        nodes: vec![
            OperatorNode {
                node_id: 1,
                operator_kind: "privacy_mask".into(),
                contract: None,
                config_payload: serde_json::to_vec(&PrivacyMaskConfig {
                    key: "${ENV:DR_TEST_PRIVACY_KEY}".into(),
                    default_domain: "d".into(),
                    rules: vec![PrivacyColumnRule {
                        column: "sym".into(),
                        kind: MaskRuleKind::HmacToken { domain: None, prefix: None, hex_len: Some(16) },
                    }],
                })
                .unwrap(),
                wasm_module: None,
            },
            OperatorNode {
                node_id: 2,
                operator_kind: "pk_deduplicate_upsert".into(),
                contract: None,
                config_payload: br#"{"key_columns":["sym"],"value_columns":["px"]}"#.to_vec(),
                wasm_module: None,
            },
        ],
        edges: vec![ChannelEdge {
            from_node_id: 1,
            to_node_id: 2,
            partition: PartitionStrategy::Forward as i32,
        }],
    };
    let src = eject_rust_cartridge(&env_topo).expect("env placeholder must eject");
    assert!(src.contains("std::env::var(\"DR_TEST_PRIVACY_KEY\")"));
    assert!(src.contains("state_schema_signature"));
    assert!(src.contains("combine_ejected_state_schemas"));
    assert!(src.contains("self.stage_0.enable_intra_batch_zset_cancel() || self.stage_1.enable_intra_batch_zset_cancel()"));
    assert!(!src.contains("PLAINTEXT"));

    let s1 = OperatorStateSchema {
        slot_id: 0,
        operator_kind: "pk_deduplicate_upsert".into(),
        key_columns: vec!["sym".into()],
        state_columns: vec!["px".into()],
        config_compat_hash: 42,
    };
    let combined = combine_ejected_state_schemas("pii_env_multi", &[None, Some(s1.clone())]).unwrap();
    assert_eq!(combined.key_columns, vec!["s1:sym"]);
    assert_eq!(combined.state_columns, vec!["s1:px"]);
    assert!(combine_ejected_state_schemas("stateless", &[None, None]).is_none());
}

#[test]
fn privacy_hmac_non_string_types_are_batch_size_deterministic_and_int32_matches_int64() {
    let cfg = PrivacyMaskConfig {
        key: "det-privacy-test-key".into(),
        default_domain: "dom".into(),
        rules: vec![
            PrivacyColumnRule {
                column: "u64_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("u_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "i16_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("i_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "f32_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("f_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "bool_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("b_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "date_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("d_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "ts_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("t_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "bin_col".into(),
                kind: MaskRuleKind::HmacToken { domain: None, prefix: Some("x_".into()), hex_len: Some(16) },
            },
            PrivacyColumnRule {
                column: "k32".into(),
                kind: MaskRuleKind::HmacInt64 { domain: Some("join_k".into()) },
            },
            PrivacyColumnRule {
                column: "k64".into(),
                kind: MaskRuleKind::HmacInt64 { domain: Some("join_k".into()) },
            },
        ],
    };
    let n = 192usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("u64_col", DataType::UInt64, false),
        Field::new("i16_col", DataType::Int16, false),
        Field::new("f32_col", DataType::Float32, false),
        Field::new("bool_col", DataType::Boolean, false),
        Field::new("date_col", DataType::Date32, false),
        Field::new("ts_col", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false),
        Field::new("bin_col", DataType::BinaryView, false),
        Field::new("k32", DataType::Int32, false),
        Field::new("k64", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt64Array::from(vec![777u64; n])),
            Arc::new(Int16Array::from(vec![-42i16; n])),
            Arc::new(Float32Array::from(vec![3.25f32; n])),
            Arc::new(BooleanArray::from(vec![true; n])),
            Arc::new(Date32Array::from(vec![19_700i32; n])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_000_000i64; n])),
            Arc::new(BinaryViewArray::from(vec![b"\xDE\xAD\xBE\xEF".as_slice(); n])),
            Arc::new(Int32Array::from((0..n as i32).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>())),
        ],
    )
    .unwrap();

    let run_mode = |chunk: usize| -> (Vec<u8>, Vec<RecordBatch>) {
        let mut rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(PrivacyMaskCartridge::new(cfg.clone()).unwrap())],
            None,
        );
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, n as u32);
        for f in slice_into_deltaring_frames(env, &rb, None, chunk).unwrap() {
            rt.step_frame(f).unwrap();
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 1_000, 1),
            Arc::clone(&schema),
        ))
        .unwrap();
        let pq = export_batches_to_alp_parquet(rt.committed_batches()).unwrap();
        (pq, rt.committed_batches().to_vec())
    };

    let (pq64, b64) = run_mode(64);
    let (pq16k, _) = run_mode(16_384);
    assert_eq!(pq64, pq16k, "all non-string HMAC tokens must be bit-identical across batch=64 vs 16,384");

    // Equal values across rows MUST produce identical tokens (no row index `r` mixed in),
    // and Int32 HmacInt64 MUST produce exact Int64 parity with Int64 HmacInt64!
    let first_u64 = b64[0].column_by_name("u64_col").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0);
    for b in &b64 {
        let u_col = b.column_by_name("u64_col").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let k32 = b.column_by_name("k32").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let k64 = b.column_by_name("k64").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..b.num_rows() {
            assert_eq!(u_col.value(r), first_u64);
            assert_eq!(k32.value(r), k64.value(r), "Int32 and Int64 HmacInt64 must match bit-for-bit");
        }
    }
}

#[test]
fn privacy_decimal128_precision_clamped_and_string_perturb_marks_dlq() {
    let mut cart = PrivacyMaskCartridge::new(PrivacyMaskConfig {
        key: "prec-test-key".into(),
        default_domain: "fin".into(),
        rules: vec![
            PrivacyColumnRule {
                column: "small_dec".into(),
                kind: MaskRuleKind::NumericPerturb { max_pct: 0.25, domain: None },
            },
            PrivacyColumnRule {
                column: "huge_dec".into(),
                kind: MaskRuleKind::NumericPerturb { max_pct: 0.10, domain: None },
            },
            PrivacyColumnRule {
                column: "str_num".into(),
                kind: MaskRuleKind::NumericPerturb { max_pct: 0.05, domain: None },
            },
        ],
    })
    .unwrap();
    let max_38: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    let schema = Arc::new(Schema::new(vec![
        Field::new("small_dec", DataType::Decimal128(5, 2), true),
        Field::new("huge_dec", DataType::Decimal128(38, 2), true),
        Field::new("str_num", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Decimal128Array::from(vec![Some(99_999), Some(-99_999), Some(100_000)]).with_precision_and_scale(5, 2).unwrap()),
            Arc::new(Decimal128Array::from(vec![Some(max_38), Some(-max_38), Some(50_000_000_000)]).with_precision_and_scale(38, 2).unwrap()),
            Arc::new(StringViewArray::from(vec![Some("100.0"), Some("not_a_number"), Some("100.0")])),
        ],
    )
    .unwrap();
    let batch = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 3), rb, None, None).unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };
    let mut st = VNodeState::new(0);
    let out = cart.process(&mut ctx, batch, &mut st).unwrap();

    assert!(out.is_row_valid(0), "boundary Decimal128(5,2) & (38,2) must clamp within precision");
    assert!(!out.is_row_valid(1), "invalid string NumericPerturb MUST mark 1-bit dlq_mask");
    assert!(!out.is_row_valid(2), "out-of-precision Decimal128 input MUST mark 1-bit dlq_mask");
    let small = out.payload.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert!(small.value(0).abs() <= 99_999);
    let huge = out.payload.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert!(huge.value(0).abs() <= max_38);
}

#[test]
fn expr_case_coalesce_short_circuit_struct_empty_arity_decimal_and_date_trunc() {
    // 1. CASE WHEN vol > 0 THEN px / vol ELSE 0 END + COALESCE(x, 10 / y) short-circuit faults
    let schema = Arc::new(Schema::new(vec![
        Field::new("px", DataType::Float64, false),
        Field::new("vol", DataType::Float64, false),
        Field::new("x", DataType::Float64, true),
        Field::new("y", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float64Array::from(vec![100.0, 100.0, 100.0])),
            Arc::new(Float64Array::from(vec![0.0, 2.0, 4.0])),
            Arc::new(Float64Array::from(vec![Some(7.0), None, None])),
            Arc::new(Float64Array::from(vec![0.0, 2.0, 0.0])),
        ],
    )
    .unwrap();
    let cfg = VectorProjectFilterConfig {
        pruned_columns: vec!["px".into(), "vol".into(), "x".into(), "y".into()],
        predicate: None,
        projections: vec![
            NamedExpr {
                expr: DlqSafeExpr::Case {
                    when_then: vec![(
                        DlqSafeExpr::Binary {
                            left: Box::new(DlqSafeExpr::Column("vol".into())),
                            op: BinaryOp::Gt,
                            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
                        },
                        DlqSafeExpr::Binary {
                            left: Box::new(DlqSafeExpr::Column("px".into())),
                            op: BinaryOp::Div,
                            right: Box::new(DlqSafeExpr::Column("vol".into())),
                        },
                    )],
                    else_expr: Some(Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0)))),
                },
                alias: "safe_div".into(),
            },
            NamedExpr {
                expr: DlqSafeExpr::Coalesce(vec![
                    DlqSafeExpr::Column("x".into()),
                    DlqSafeExpr::Binary {
                        left: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
                        op: BinaryOp::Div,
                        right: Box::new(DlqSafeExpr::Column("y".into())),
                    },
                ]),
                alias: "safe_coal".into(),
            },
        ],
        table_id_filter: None,
    };
    let out = run_vpf(cfg, rb).unwrap();
    assert!(out.is_row_valid(0), "untaken CASE THEN and COALESCE fallback div-by-zero must NOT DLQ row 0");
    assert!(out.is_row_valid(1), "row 1 valid");
    assert!(!out.is_row_valid(2), "row 2 taken COALESCE 10/0 MUST DLQ");
    let sd = out.payload.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
    let sc = out.payload.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!((sd.value(0), sc.value(0)), (0.0, 7.0));
    assert_eq!((sd.value(1), sc.value(1)), (50.0, 5.0));

    // 2. Empty-batch StructField must NOT panic
    let user_fields = Fields::from(vec![Field::new("tier", DataType::Utf8View, true)]);
    let empty_struct = StructArray::new_empty_fields(0, None);
    let _ = empty_struct;
    let st_empty = StructArray::new(
        user_fields.clone(),
        vec![Arc::new(StringViewArray::from(Vec::<Option<&str>>::new()))],
        None,
    );
    let rb_empty = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("user", DataType::Struct(user_fields), true)])),
        vec![Arc::new(st_empty)],
    )
    .unwrap();
    let out_empty = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["user".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::StructField,
                    args: vec![
                        DlqSafeExpr::Column("user".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("tier".into())),
                    ],
                },
                alias: "tier".into(),
            }],
            table_id_filter: None,
        },
        rb_empty,
    )
    .unwrap();
    assert_eq!(out_empty.num_rows(), 0);
    assert_eq!(out_empty.payload.schema().field(0).data_type(), &DataType::Utf8View);

    // 3. String arity check returns Err instead of OOB panic
    let rb_one = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, false)])),
        vec![Arc::new(StringViewArray::from(vec!["hello"]))],
    )
    .unwrap();
    let arity_err = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["s".into()],
            predicate: None,
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::ScalarFn { func: ScalarFunc::Lower, args: vec![] },
                alias: "lo".into(),
            }],
            table_id_filter: None,
        },
        rb_one,
    );
    assert!(arity_err.is_err(), "Lower with 0 args must return Err, not panic");

    // 4. Decimal128 mismatched-scale Add, negative-scale Mul, extreme Round, and DateTrunc(i64::MIN)
    let dec_schema = Arc::new(Schema::new(vec![
        Field::new("d_int", DataType::Decimal128(10, 0), false),
        Field::new("d_frac", DataType::Decimal128(10, 4), false),
        Field::new("d_neg", DataType::Decimal128(10, -2), false),
        Field::new("d_hi", DataType::Decimal128(38, 38), false),
        Field::new("ts", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), false),
    ]));
    let dec_rb = RecordBatch::try_new(
        dec_schema,
        vec![
            Arc::new(Decimal128Array::from(vec![100_000_000i128]).with_precision_and_scale(10, 0).unwrap()),
            Arc::new(Decimal128Array::from(vec![1i128]).with_precision_and_scale(10, 4).unwrap()),
            Arc::new(Decimal128Array::from(vec![5i128]).with_precision_and_scale(10, -2).unwrap()),
            Arc::new(Decimal128Array::from(vec![60_000_000_000_000_000_000_000_000_000_000_000_000i128]).with_precision_and_scale(38, 38).unwrap()),
            Arc::new(TimestampMicrosecondArray::from(vec![i64::MIN])),
        ],
    )
    .unwrap();
    let dec_out = run_vpf(
        VectorProjectFilterConfig {
            pruned_columns: vec!["d_int".into(), "d_frac".into(), "d_neg".into(), "d_hi".into(), "ts".into()],
            predicate: None,
            projections: vec![
                NamedExpr {
                    expr: DlqSafeExpr::Binary {
                        left: Box::new(DlqSafeExpr::Column("d_int".into())),
                        op: BinaryOp::Add,
                        right: Box::new(DlqSafeExpr::Column("d_frac".into())),
                    },
                    alias: "sum_d".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::Binary {
                        left: Box::new(DlqSafeExpr::Column("d_neg".into())),
                        op: BinaryOp::Mul,
                        right: Box::new(DlqSafeExpr::Column("d_neg".into())),
                    },
                    alias: "mul_neg".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::Round,
                        args: vec![
                            DlqSafeExpr::Column("d_hi".into()),
                            DlqSafeExpr::Literal(LiteralValue::Int64(i64::MIN)),
                        ],
                    },
                    alias: "round_min".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::DateTrunc,
                        args: vec![
                            DlqSafeExpr::Literal(LiteralValue::Utf8("second".into())),
                            DlqSafeExpr::Column("ts".into()),
                        ],
                    },
                    alias: "dt_min".into(),
                },
            ],
            table_id_filter: None,
        },
        dec_rb,
    )
    .unwrap();
    let sum_d = dec_out.payload.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(sum_d.value(0), 1_000_000_000_001);
    let mul_neg = dec_out.payload.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(mul_neg.value(0), 25);
    assert_eq!(mul_neg.scale(), -4);
    let round_min = dec_out.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(round_min.value(0), 0);
    assert!(!dec_out.is_row_valid(0), "DateTrunc(second, i64::MIN) must cleanly DLQ instead of panicking");

    // 5. LIKE / ILIKE ASCII fast path & Unicode fallback + cached regex across batches
    let str_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, false)]));
    let str_rb = RecordBatch::try_new(
        str_schema,
        vec![Arc::new(StringViewArray::from(vec!["Alpha_123", "BETA_456", "café_789"]))],
    )
    .unwrap();
    let str_cfg = VectorProjectFilterConfig {
        pruned_columns: vec!["s".into()],
        predicate: None,
        projections: vec![
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::Like,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("Alpha_%".into())),
                    ],
                },
                alias: "lk".into(),
            },
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::ILike,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("beta_%".into())),
                    ],
                },
                alias: "ilk".into(),
            },
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::ILike,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8("CAFÉ_%".into())),
                    ],
                },
                alias: "uni_ilk".into(),
            },
            NamedExpr {
                expr: DlqSafeExpr::ScalarFn {
                    func: ScalarFunc::RegexpLike,
                    args: vec![
                        DlqSafeExpr::Column("s".into()),
                        DlqSafeExpr::Literal(LiteralValue::Utf8(r"_\d{3}$".into())),
                    ],
                },
                alias: "re_ok".into(),
            },
        ],
        table_id_filter: None,
    };
    let s1 = run_vpf(str_cfg.clone(), str_rb.clone()).unwrap();
    let s2 = run_vpf(str_cfg, str_rb).unwrap();
    for out_b in [s1, s2] {
        let lk = out_b.payload.column(0).as_any().downcast_ref::<BooleanArray>().unwrap();
        let ilk = out_b.payload.column(1).as_any().downcast_ref::<BooleanArray>().unwrap();
        let uni = out_b.payload.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
        let re = out_b.payload.column(3).as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!((lk.value(0), lk.value(1), lk.value(2)), (true, false, false));
        assert_eq!((ilk.value(0), ilk.value(1), ilk.value(2)), (false, true, false));
        assert_eq!((uni.value(0), uni.value(1), uni.value(2)), (false, false, true));
        assert_eq!((re.value(0), re.value(1), re.value(2)), (true, true, true));
    }
}

#[cfg(feature = "sql-compiler")]
#[test]
fn sql_compiler_rejects_miscompilations_utf8_safe_and_qualify_ast_rewrite() {
    use deltaring_plan::SqlCompiler;

    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("status", DataType::Int64, false),
        Field::new("opt_col", DataType::Float64, true),
    ]));
    let items_schema = Arc::new(Schema::new(vec![
        Field::new("item_id", DataType::Int64, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("bid", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table_with_pk("orders", 1, Arc::clone(&orders_schema), vec!["order_id".into()]);
    compiler.register_table_with_pk("items", 2, Arc::clone(&items_schema), vec!["item_id".into()]);

    // 1. Multi-byte UTF-8 near byte 9 in SQL must NOT panic
    let _ = compiler.compile_sql(1, "utf8_safe", 1, "SELECT order_id, '日本語テスト' AS lbl FROM orders");

    // 2. AS OF JOIN non-ts lookback rejected; valid ts lookback accepted
    assert!(compiler
        .compile_sql(
            2,
            "bad_lb",
            1,
            "SELECT o.order_id, i.bid FROM orders o AS OF JOIN items i ON o.order_id = i.order_id AND i.ts <= o.ts AND o.price - i.bid <= 5"
        )
        .is_err());
    let ok_lb = compiler
        .compile_sql(
            3,
            "ok_lb",
            1,
            "SELECT o.order_id, i.bid FROM orders o AS OF JOIN items i ON o.order_id = i.order_id AND o.ts - i.ts <= 50 AND i.ts <= o.ts",
        )
        .expect("valid ts lookback in any order");
    assert_eq!(ok_lb.nodes[0].operator_kind, "causal_asof_join");

    // 3. LEFT JOIN with non-equi ON residuals (cross-table or left-side ON filter) MUST be rejected
    for bad_left in [
        "SELECT o.order_id, i.bid FROM orders o LEFT JOIN items i ON o.order_id = i.order_id AND o.price > i.bid",
        "SELECT o.order_id, i.bid FROM orders o LEFT JOIN items i ON o.order_id = i.order_id AND o.price > 10.0",
    ] {
        assert!(
            compiler.compile_sql(4, "left_res", 1, bad_left).is_err(),
            "must reject non-pushable LEFT JOIN ON residual: {bad_left}"
        );
    }

    // 4. Self-join MUST be rejected
    assert!(compiler
        .compile_sql(
            5,
            "self_j",
            1,
            "SELECT a.order_id, b.price FROM orders a INNER JOIN orders b ON a.order_id = b.order_id"
        )
        .is_err());

    // 5. Pre-join and pre-window computed projections MUST be rejected
    assert!(compiler
        .compile_sql(
            6,
            "pre_proj",
            1,
            "SELECT o.order_id, o.price, i.bid FROM (SELECT order_id, price * 2.0 AS price FROM orders) o INNER JOIN items i ON o.order_id = i.order_id"
        )
        .is_err());
    assert!(compiler
        .compile_sql(
            6,
            "pre_win_proj",
            1,
            "SELECT order_id, SUM(price) AS s FROM (SELECT order_id, ts, price * 2.0 AS price FROM orders) sub GROUP BY order_id, TUMBLE(ts, 100)"
        )
        .is_err());

    // 6. Stacked projections above JOIN / Aggregate MUST be rejected
    assert!(compiler
        .compile_sql(
            7,
            "stack_j",
            1,
            "SELECT p2 + 1.0 AS p3 FROM (SELECT o.price * 2.0 AS p2 FROM orders o INNER JOIN items i ON o.order_id = i.order_id) sub"
        )
        .is_err());

    // 7. Window DISTINCT, FILTER, COUNT(nullable) MUST be rejected
    for bad_win in [
        "SELECT order_id, SUM(DISTINCT price) AS s FROM orders GROUP BY order_id, TUMBLE(ts, 100)",
        "SELECT order_id, SUM(price) FILTER (WHERE price > 0.0) AS s FROM orders GROUP BY order_id, TUMBLE(ts, 100)",
        "SELECT order_id, COUNT(opt_col) AS c FROM orders GROUP BY order_id, TUMBLE(ts, 100)",
    ] {
        assert!(compiler.compile_sql(8, "bad_win", 1, bad_win).is_err(), "must reject: {bad_win}");
    }
    // COUNT(*) and COUNT(non-nullable) still work
    assert!(compiler
        .compile_sql(9, "ok_cnt", 1, "SELECT order_id, COUNT(*) AS c FROM orders GROUP BY order_id, TUMBLE(ts, 100)")
        .is_ok());

    // 8. ROW_NUMBER(): reject WHERE status = 1 (when Window is live!), multi-col ORDER BY, stacked filters
    for bad_rn in [
        "SELECT order_id, rn FROM (SELECT order_id, status, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ts DESC) AS rn FROM orders) WHERE status = 1",
        "SELECT order_id FROM (SELECT order_id, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ts DESC, price ASC) AS rn FROM orders) WHERE rn = 1",
        "SELECT order_id FROM (SELECT * FROM (SELECT order_id, status, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ts DESC) AS rn FROM orders) WHERE rn = 1) WHERE status = 1",
    ] {
        assert!(compiler.compile_sql(10, "bad_rn", 1, bad_rn).is_err(), "must reject: {bad_rn}");
    }

    // 9. QUALIFY with string literal containing ` FROM ` + aliased computed expr (evaluated ONCE!)
    let qualify_sql = "SELECT order_id, 'a FROM b' AS tag, price + 1.0 AS price FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY ts DESC) = 1";
    let q_topo = compiler.compile_sql(11, "qualify_ok", 1, qualify_sql).expect("valid QUALIFY");
    let rb = RecordBatch::try_new(
        orders_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Float64Array::from(vec![100.0, 200.0])),
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(Float64Array::from(vec![Some(1.0), None])),
        ],
    )
    .unwrap();
    let mut rt = deltaring_plan::PipelineAssembler::with_builtins()
        .assemble(&q_topo)
        .unwrap()
        .into_runtime(None, None);
    let env = FrameEnvelope::new_data(11, 1, 0, 1, 100, 1, 2);
    rt.step_frame(DeltaBatch::try_new(env, rb, None, None).unwrap()).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 11, 1, 0, 1, 100, 1),
        Arc::new(Schema::empty()),
    ))
    .unwrap();
    let last_batch = rt.committed_batches().last().expect("committed");
    let last_row = last_batch.num_rows() - 1;
    let px_val = last_batch.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(last_row);
    let tag_val = last_batch.column_by_name("tag").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(last_row);
    assert_eq!(px_val, 201.0, "price + 1.0 must be evaluated ONCE, not twice (202.0)!");
    assert_eq!(tag_val, "a FROM b", "string literal containing FROM must remain intact");
}

#[cfg(feature = "sql-compiler")]
#[test]
fn sql_row_number_preserves_explicit_rn_projections_and_strips_wildcard_only() {
    use deltaring_plan::SqlCompiler;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table_with_pk("t", 1, Arc::clone(&schema), vec!["id".into()]);

    let exec = |sql: &str| -> RecordBatch {
        let topo = compiler.compile_sql(20, "rn_proj", 1, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int64Array::from(vec![5, 7])),
            ],
        )
        .unwrap();
        let mut rt = deltaring_plan::PipelineAssembler::with_builtins()
            .assemble(&topo)
            .unwrap()
            .into_runtime(None, None);
        rt.step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(20, 1, 0, 1, 100, 1, 2), rb, None, None).unwrap()).unwrap();
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 20, 1, 0, 1, 100, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        rt.committed_batches().last().unwrap().clone()
    };

    // Explicit rn, 1 AS rn, rn AS rank_one, rn + 1 AS next_rn for BOTH identity and non-identity inner projections.
    for inner_val in ["val", "val * 2 AS val"] {
        let sql_explicit = format!(
            "SELECT id, val, rn, rn AS rank_one, rn + 1 AS next_rn FROM (SELECT id, {inner_val}, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1"
        );
        let out = exec(&sql_explicit);
        let row = out.num_rows() - 1;
        assert_eq!(out.column_by_name("rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row), 1);
        assert_eq!(out.column_by_name("rank_one").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row), 1);
        assert_eq!(out.column_by_name("next_rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row), 2);
        let expected_val = if inner_val == "val" { 7 } else { 14 };
        assert_eq!(out.column_by_name("val").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row), expected_val);

        let sql_lit = format!(
            "SELECT id, val, 1 AS rn FROM (SELECT id, {inner_val}, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1"
        );
        let out_lit = exec(&sql_lit);
        let row_lit = out_lit.num_rows() - 1;
        assert_eq!(out_lit.column_by_name("rn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(row_lit), 1);

        let sql_star = format!(
            "SELECT * FROM (SELECT id, {inner_val}, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1"
        );
        let out_star = exec(&sql_star);
        assert!(out_star.schema().index_of("rn").is_err(), "SELECT * must strip bare rn for inner={inner_val}");

        let sql_star_alias = format!(
            "SELECT *, rn AS rank_one FROM (SELECT id, {inner_val}, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1"
        );
        let out_star_alias = exec(&sql_star_alias);
        assert!(out_star_alias.schema().index_of("rn").is_err(), "SELECT *, rn AS rank_one must strip bare rn for inner={inner_val}");
        assert_eq!(out_star_alias.column_by_name("rank_one").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(out_star_alias.num_rows() - 1), 1);
    }

    // QUALIFY wildcard strips synthetic __dr_rn.
    let out_q = exec("SELECT * FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) = 1");
    assert!(out_q.schema().index_of("__dr_rn").is_err());
    assert!(out_q.schema().index_of("id").is_ok());

    // Optimizer-fused computed expression over inner expression evaluates accurately (7 * 2 + 1 = 15).
    let out_v3 = exec(
        "SELECT id, v2 + 1 AS v3 FROM (SELECT id, val * 2 AS v2, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM t) WHERE rn = 1",
    );
    assert_eq!(out_v3.column_by_name("v3").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(out_v3.num_rows() - 1), 15);
}
