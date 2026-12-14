//! Comprehensive unit, E2E, Four Iron Ledgers, and `batch=64` vs `batch=16,384`
//! bit-exact determinism tests for all 4 T1.3 Core Incremental Sync StdLib operators.

use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{
    DlqErrorCode, EpochIronLedger, FrameEnvelope, FrameKind, DeltaBatch,
};
use deltaring_plan::{
    encode_topology, BinaryOp, CastTargetType, ChannelEdge, DlqSafeExpr, JsonExtractField,
    LiteralValue, NamedExpr, OperatorNode, PartitionStrategy, PipelineAssembler, PipelineTopology,
    PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, PlanError, ScdType2Cartridge,
    ScdType2Config, StringViewJsonExtractCartridge, StringViewJsonExtractConfig,
    VectorProjectFilterCartridge, VectorProjectFilterConfig,
};
use deltaring_ring::{slice_into_deltaring_frames, EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

fn make_node(node_id: u32, kind: &str, config: Vec<u8>) -> OperatorNode {
    OperatorNode {
        node_id,
        operator_kind: kind.to_string(),
        contract: None,
        config_payload: config,
        wasm_module: None,
    }
}

fn make_edge(from: u32, to: u32) -> ChannelEdge {
    ChannelEdge {
        from_node_id: from,
        to_node_id: to,
        partition: PartitionStrategy::Forward as i32,
    }
}

fn run_dual_mode(
    wire: &[u8],
    chunks: &[(&RecordBatch, Option<&[i32]>, i64)],
    chunk_rows: usize,
) -> (Vec<u8>, EpochIronLedger, usize) {
    let assembler = PipelineAssembler::with_builtins();
    let mut rt = assembler
        .decode_and_assemble(wire)
        .expect("decode and assemble")
        .into_runtime(None, None);

    let mut seq = 1u64;
    let mut last_schema = None;
    for &(rb, weights, wm) in chunks {
        last_schema = Some(rb.schema());
        let env = FrameEnvelope::new_data(1, 1, 0, seq, wm, 1, rb.num_rows() as u32);
        let frames = slice_into_deltaring_frames(env, rb, weights, chunk_rows).expect("slice");
        for f in frames {
            rt.step_frame(f).expect("step data frame");
            seq += 1;
        }
    }

    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, i64::MAX / 2, 1),
        last_schema.expect("at least one batch"),
    );
    rt.step_frame(barrier).expect("epoch barrier");

    let pq = rt.export_committed_parquet().expect("parquet");
    let dlq_rows: usize = rt.aux_dlq_batches().iter().map(RecordBatch::num_rows).sum();
    (pq, rt.sealed_ledgers()[0], dlq_rows)
}

#[test]
fn assembler_registers_all_sync_builtins_and_rejects_invalid_configs() {
    let assembler = PipelineAssembler::with_builtins();

    // Verify all 4 operators + aliases assemble cleanly from Protobuf wire bytes.
    let vpf_cfg = serde_json::to_vec(&VectorProjectFilterConfig {
        pruned_columns: vec!["a".to_string()],
        predicate: None,
        projections: vec![NamedExpr {
            expr: DlqSafeExpr::Column("a".to_string()),
            alias: "a".to_string(),
        }],
        table_id_filter: None,
    })
    .unwrap();
    let pk_cfg = serde_json::to_vec(&PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec![],
        weight_column: Some("_z".to_string()),
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let json_cfg = serde_json::to_vec(&StringViewJsonExtractConfig {
        source_column: "raw".to_string(),
        fields: vec![JsonExtractField {
            path: "user.name".to_string(),
            alias: "uname".to_string(),
            redact: false,
            redact_replacement: None,
        }],
        drop_source: false,
    })
    .unwrap();
    let scd_cfg = serde_json::to_vec(&ScdType2Config {
        key_columns: vec!["id".to_string()],
        tracked_columns: vec![],
        valid_from_column: "valid_from".to_string(),
        valid_to_column: "valid_to".to_string(),
        is_current_column: "is_current".to_string(),
    })
    .unwrap();

    for (kind, cfg) in [
        ("vector_project_filter", vpf_cfg),
        ("pk_deduplicate_upsert", pk_cfg.clone()),
        ("pk_dedup_upsert", pk_cfg),
        ("string_view_json_extract", json_cfg.clone()),
        ("json_extract", json_cfg),
        ("scd_type2", scd_cfg.clone()),
        ("scd_type2_tracker", scd_cfg),
    ] {
        let topo = PipelineTopology {
            pipeline_id: 1,
            name: format!("test_{kind}"),
            schema_version: 1,
            nodes: vec![make_node(1, kind, cfg)],
            edges: vec![],
        };
        let wire = encode_topology(&topo);
        let assembled = assembler.decode_and_assemble(&wire).expect("valid config");
        assert_eq!(assembled.operators.len(), 1);
    }

    // Invalid configs must return PlanError::InvalidConfig
    let bad_cases: Vec<(&str, &[u8])> = vec![
        (
            "vector_project_filter",
            br#"{"pruned_columns":[],"predicate":null,"projections":[{"expr":{"Column":"a"},"alias":"x"},{"expr":{"Column":"b"},"alias":"x"}]}"#,
        ),
        ("pk_deduplicate_upsert", br#"{"key_columns":[]}"#),
        (
            "pk_deduplicate_upsert",
            br#"{"key_columns":["id"],"unknown_field":true}"#,
        ),
        (
            "string_view_json_extract",
            br#"{"source_column":"raw","fields":[{"path":"a..b","alias":"x"}]}"#,
        ),
        (
            "string_view_json_extract",
            br#"{"source_column":"raw","fields":[{"path":"a","alias":"x"},{"path":"b","alias":"x"}]}"#,
        ),
        ("scd_type2", br#"{"key_columns":[]}"#),
        (
            "scd_type2",
            br#"{"key_columns":["id"],"valid_from_column":"ts","valid_to_column":"ts"}"#,
        ),
    ];

    for (kind, cfg) in bad_cases {
        let topo = PipelineTopology {
            pipeline_id: 2,
            name: "bad".to_string(),
            schema_version: 1,
            nodes: vec![make_node(7, kind, cfg.to_vec())],
            edges: vec![],
        };
        assert!(
            matches!(
                assembler.assemble(&topo),
                Err(PlanError::InvalidConfig { node_id: 7, .. })
            ),
            "expected InvalidConfig for {kind} with {}",
            String::from_utf8_lossy(cfg)
        );
    }
}

#[test]
fn vector_project_filter_dlq_zero_row_and_dual_mode_determinism() {
    let cfg = VectorProjectFilterConfig {
        pruned_columns: vec!["price".to_string(), "qty".to_string(), "raw_id".to_string()],
        predicate: Some(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("price".to_string())),
                op: BinaryOp::Div,
                right: Box::new(DlqSafeExpr::Column("qty".to_string())),
            }),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
        }),
        projections: vec![
            NamedExpr {
                expr: DlqSafeExpr::Cast {
                    expr: Box::new(DlqSafeExpr::Column("raw_id".to_string())),
                    target: CastTargetType::Int64,
                },
                alias: "id_i64".to_string(),
            },
            NamedExpr {
                expr: DlqSafeExpr::Binary {
                    left: Box::new(DlqSafeExpr::Column("price".to_string())),
                    op: BinaryOp::Div,
                    right: Box::new(DlqSafeExpr::Column("qty".to_string())),
                },
                alias: "unit_price".to_string(),
            },
        ],
        table_id_filter: None,
    };

    // 0-row batch after filtering preserves projected schema.
    let mut direct_op = VectorProjectFilterCartridge::new(cfg.clone()).expect("op");
    let schema = Arc::new(Schema::new(vec![
        Field::new("price", DataType::Float64, true),
        Field::new("qty", DataType::Float64, true),
        Field::new("raw_id", DataType::Utf8View, true),
    ]));
    let all_filtered_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(vec![Some(5.0), None])),
            Arc::new(Float64Array::from(vec![Some(2.0), Some(2.0)])),
            Arc::new(StringViewArray::from(vec![Some("1"), Some("2")])),
        ],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2),
        all_filtered_rb,
        None,
        None,
    )
    .unwrap();
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 100,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let mut state = VNodeState::new(0);
    let out = direct_op.process(&mut ctx, qb, &mut state).unwrap();
    assert_eq!(out.num_rows(), 0);
    assert_eq!(ctx.filtered_rows, 2);
    assert_eq!(out.payload.schema().fields().len(), 2);
    assert_eq!(out.payload.schema().field(0).name(), "id_i64");
    assert_eq!(out.payload.schema().field(1).name(), "unit_price");

    // Dual-mode determinism (batch=64 vs batch=16,384) with div-by-zero, cast errors, and SQL NULLs
    let total = 1_536usize;
    let mut prices = Vec::with_capacity(total);
    let mut qtys = Vec::with_capacity(total);
    let mut raw_ids = Vec::with_capacity(total);
    let mut expected_dirty = 0u64;
    let mut expected_filtered = 0u64;

    for i in 0..total {
        if i % 41 == 0 {
            prices.push(Some(100.0));
            qtys.push(Some(0.0)); // div-by-zero -> Aux DLQ
            raw_ids.push(Some(i.to_string()));
            expected_dirty += 1;
        } else if i % 29 == 0 {
            prices.push(Some(100.0));
            qtys.push(Some(2.0));
            raw_ids.push(Some("NOT_AN_INT".to_string())); // cast error in projection -> Aux DLQ
            expected_dirty += 1;
        } else if i % 17 == 0 {
            prices.push(None); // SQL NULL predicate -> filtered, NOT DLQ
            qtys.push(Some(2.0));
            raw_ids.push(Some(i.to_string()));
            expected_filtered += 1;
        } else if i % 5 == 0 {
            prices.push(Some(12.0)); // 12 / 2 = 6 <= 10 -> filtered
            qtys.push(Some(2.0));
            raw_ids.push(Some(i.to_string()));
            expected_filtered += 1;
        } else {
            prices.push(Some(50.0 + (i % 70) as f64));
            qtys.push(Some(2.0));
            raw_ids.push(Some(i.to_string()));
        }
    }

    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(qtys)),
            Arc::new(StringViewArray::from(
                raw_ids.iter().map(|o| o.as_deref()).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();

    let topo = PipelineTopology {
        pipeline_id: 10,
        name: "vpf_det".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "vector_project_filter",
            serde_json::to_vec(&cfg).unwrap(),
        )],
        edges: vec![],
    };
    let wire = encode_topology(&topo);

    let (pq64, l64, dlq64) = run_dual_mode(&wire, &[(&rb, None, 1_000)], 64);
    let (pq16k, l16k, dlq16k) = run_dual_mode(&wire, &[(&rb, None, 1_000)], 16_384);

    assert_eq!(pq64, pq16k, "batch=64 vs batch=16384 Parquet must be bit-exact");
    assert_eq!(l64, l16k);
    assert_eq!(dlq64, dlq16k);
    assert!(l64.is_balanced());
    assert_eq!(l64.source_rows, total as u64);
    assert_eq!(l64.aux_dlq_rows, expected_dirty);
    assert_eq!(l64.filtered_rows, expected_filtered);
}

#[cfg(feature = "sql-compiler")]
#[test]
fn sql_compiler_e2e_through_vector_project_filter() {
    use deltaring_plan::SqlCompiler;

    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("orders", Arc::clone(&schema));

    let topo = compiler
        .compile_sql(
            77,
            "sql_e2e",
            1,
            "SELECT sym, price * qty AS notional FROM orders WHERE qty > 5.0",
        )
        .expect("compile sql");
    let wire = encode_topology(&topo);

    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL", "MSFT", "NVDA"])),
            Arc::new(Float64Array::from(vec![100.0, 200.0, 300.0])),
            Arc::new(Float64Array::from(vec![10.0, 2.0, 8.0])),
        ],
    )
    .unwrap();

    let (pq64, l64, _) = run_dual_mode(&wire, &[(&rb, None, 500)], 64);
    let (pq16k, l16k, _) = run_dual_mode(&wire, &[(&rb, None, 500)], 16_384);
    assert_eq!(pq64, pq16k);
    assert_eq!(l64, l16k);
    assert_eq!(l64.source_rows, 3);
    assert_eq!(l64.sink_committed_rows, 2);
    assert_eq!(l64.filtered_rows, 1);
    assert_eq!(l64.aux_dlq_rows, 0);
}

#[test]
fn pk_deduplicate_upsert_direct_retractions_and_dual_mode_determinism() {
    let cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec!["val".to_string()],
        weight_column: Some("_z".to_string()),
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    let mut op = PkDeduplicateUpsertCartridge::new(cfg.clone()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, true),
        Field::new("val", DataType::Int64, true),
    ]));

    // Sequence:
    // 0: (k1, 10, +1) -> insert (+1)
    // 1: (k1, 10, +1) -> idempotent dup (dropped -> filtered_rows += 1)
    // 2: (k1, 20, +1) -> update -> emit (k1, 10, -1) + (k1, 20, +1), synthesized_rows += 1
    // 3: (k1, 20, -1) -> delete -> emit (k1, 20, -1)
    // 4: (k1, 20, -1) -> redundant delete (dropped -> filtered_rows += 1)
    // 5: (NULL, 99, +1) -> NULL PK -> Aux DLQ (ConstraintViolation)
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![
                Some("k1"),
                Some("k1"),
                Some("k1"),
                Some("k1"),
                Some("k1"),
                None,
            ])),
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(10),
                Some(20),
                Some(20),
                Some(20),
                Some(99),
            ])),
        ],
    )
    .unwrap();
    let weights = ScalarBuffer::from(vec![1i32, 1, 1, -1, -1, 1]);
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 6),
        rb,
        None,
        Some(weights),
    )
    .unwrap();

    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 100,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let mut state = VNodeState::new(0);
    let out = op.process(&mut ctx, qb, &mut state).unwrap();

    assert_eq!(ctx.filtered_rows, 2);
    assert_eq!(ctx.synthesized_rows, 1);
    assert_eq!(out.num_rows(), 5); // +1(10), -1(10), +1(20), -1(20), DLQ(NULL)
    assert_eq!(out.dlq_count(), 1);
    assert_eq!(out.dlq_entries[0].code, DlqErrorCode::ConstraintViolation);

    let vals = out
        .payload
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let zs = out
        .payload
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let got: Vec<(i64, i32, bool)> = (0..out.num_rows())
        .map(|r| (vals.value(r), zs.value(r), out.is_row_valid(r)))
        .collect();
    assert_eq!(
        got,
        vec![
            (10, 1, true),
            (10, -1, true),
            (20, 1, true),
            (20, -1, true),
            (99, 1, false),
        ]
    );

    // Dual-mode determinism (batch=64 vs batch=16,384)
    let total = 1_500usize;
    let mut ids: Vec<Option<String>> = Vec::with_capacity(total);
    let mut v_col: Vec<Option<i64>> = Vec::with_capacity(total);
    let mut w_col: Vec<i32> = Vec::with_capacity(total);

    for i in 0..total {
        if i % 67 == 0 {
            ids.push(None);
            v_col.push(Some(i as i64));
            w_col.push(1);
        } else {
            let k = i % 32;
            ids.push(Some(format!("order_{k:03}")));
            // Repeat same value occasionally to exercise idempotent duplicate drops
            let version = (i / 64) as i64;
            v_col.push(Some(version * 100 + k as i64));
            w_col.push(if i % 19 == 0 { -1 } else { 1 });
        }
    }

    let big_rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(
                ids.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(v_col)),
        ],
    )
    .unwrap();

    let topo = PipelineTopology {
        pipeline_id: 20,
        name: "pk_dedup_det".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "pk_deduplicate_upsert",
            serde_json::to_vec(&cfg).unwrap(),
        )],
        edges: vec![],
    };
    let wire = encode_topology(&topo);

    let (pq64, l64, dlq64) = run_dual_mode(&wire, &[(&big_rb, Some(&w_col), 1_000)], 64);
    let (pq16k, l16k, dlq16k) = run_dual_mode(&wire, &[(&big_rb, Some(&w_col), 1_000)], 16_384);

    assert_eq!(pq64, pq16k);
    assert_eq!(l64, l16k);
    assert_eq!(dlq64, dlq16k);
    assert!(l64.is_balanced());
    assert_eq!(l64.source_rows, total as u64);
    assert!(l64.filtered_rows > 0);
    assert!(l64.aux_dlq_rows > 0);
}

#[test]
fn string_view_json_extract_edge_cases_redaction_and_dual_mode_determinism() {
    let cfg = StringViewJsonExtractConfig {
        source_column: "payload".to_string(),
        fields: vec![
            JsonExtractField {
                path: "user.name".to_string(),
                alias: "user_name".to_string(),
                redact: false,
                redact_replacement: None,
            },
            JsonExtractField {
                path: "user.secret".to_string(),
                alias: "secret".to_string(),
                redact: true,
                redact_replacement: Some("***".to_string()),
            },
            JsonExtractField {
                path: "meta.score".to_string(),
                alias: "score".to_string(),
                redact: false,
                redact_replacement: None,
            },
            JsonExtractField {
                path: "meta.active".to_string(),
                alias: "active".to_string(),
                redact: false,
                redact_replacement: None,
            },
        ],
        drop_source: true,
    };

    let mut op = StringViewJsonExtractCartridge::new(cfg.clone()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8View,
        true,
    )]));

    // Depth-bomb JSON (> 64 nested objects)
    let deep_bomb = format!("{}{}", "{\"a\":".repeat(70), "1".to_string() + &"}".repeat(70));

    let rows: Vec<Option<String>> = vec![
        // 0: valid nested + escaped unicode + redaction
        Some(r#"{"user":{"name":"Alice \"A\"\n\u0042","secret":"tok_123"},"meta":{"score":42.5,"active":true}}"#.to_string()),
        // 1: JSON null secret must remain NULL (NOT redacted!) & missing path
        Some(r#"{"user":{"name":"Bob","secret":null}}"#.to_string()),
        // 2: SQL NULL input -> valid row with NULL outputs (NOT DLQ!)
        None,
        // 3: trailing garbage -> MalformedPayload DLQ
        Some(r#"{"user":{"name":"Eve"}} trailing"#.to_string()),
        // 4: truncated JSON -> MalformedPayload DLQ
        Some(r#"{"user":{"name":"Truncated""#.to_string()),
        // 5: non-object root (array) -> MalformedPayload DLQ
        Some(r#"[1, 2, 3]"#.to_string()),
        // 6: invalid escape -> MalformedPayload DLQ
        Some(r#"{"user":{"name":"\q"}}"#.to_string()),
        // 7: depth > 64 stack bomb -> MalformedPayload DLQ
        Some(deep_bomb),
    ];

    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringViewArray::from(
            rows.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
        ))],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap();
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 100,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let mut state = VNodeState::new(0);
    let out = op.process(&mut ctx, qb, &mut state).unwrap();

    // Source dropped -> 4 extracted columns, all explicitly nullable
    assert_eq!(out.payload.num_columns(), 4);
    assert!(out.payload.schema().fields().iter().all(|f| f.is_nullable()));

    // Rows 0, 1, 2 valid; rows 3..=7 dirty
    assert!(out.is_row_valid(0));
    assert!(out.is_row_valid(1));
    assert!(out.is_row_valid(2));
    for r in 3..8 {
        assert!(!out.is_row_valid(r), "row {r} must be marked dirty");
    }
    assert_eq!(out.dlq_count(), 5);
    assert!(out
        .dlq_entries
        .iter()
        .all(|e| e.code == DlqErrorCode::MalformedPayload));

    let names = out.col_str_view("user_name").unwrap();
    let secrets = out.col_str_view("secret").unwrap();
    let scores = out.col_str_view("score").unwrap();
    let actives = out.col_str_view("active").unwrap();

    assert_eq!(names.value(0), "Alice \"A\"\nB");
    assert_eq!(secrets.value(0), "***");
    assert_eq!(scores.value(0), "42.5");
    assert_eq!(actives.value(0), "true");

    assert_eq!(names.value(1), "Bob");
    assert!(secrets.is_null(1), "JSON null must remain NULL, not redacted");
    assert!(scores.is_null(1));
    assert!(names.is_null(2));

    // Dual-mode determinism (batch=64 vs batch=16,384)
    let total = 1_280usize;
    let mut payloads: Vec<Option<String>> = Vec::with_capacity(total);
    for i in 0..total {
        if i % 31 == 0 {
            payloads.push(Some("{broken_json".to_string()));
        } else if i % 23 == 0 {
            payloads.push(None);
        } else if i % 7 == 0 {
            payloads.push(Some(format!(
                r#"{{"user":{{"name":"u_{i}","secret":null}},"meta":{{"score":{i},"active":false}}}}"#
            )));
        } else {
            payloads.push(Some(format!(
                r#"{{"user":{{"name":"u_{i}","secret":"s_{i}"}},"meta":{{"score":{i}.5,"active":true}}}}"#
            )));
        }
    }
    let big_rb = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringViewArray::from(
            payloads.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
        ))],
    )
    .unwrap();

    let topo = PipelineTopology {
        pipeline_id: 30,
        name: "json_det".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "string_view_json_extract",
            serde_json::to_vec(&cfg).unwrap(),
        )],
        edges: vec![],
    };
    let wire = encode_topology(&topo);

    let (pq64, l64, dlq64) = run_dual_mode(&wire, &[(&big_rb, None, 1_000)], 64);
    let (pq16k, l16k, dlq16k) = run_dual_mode(&wire, &[(&big_rb, None, 1_000)], 16_384);

    assert_eq!(pq64, pq16k);
    assert_eq!(l64, l16k);
    assert_eq!(dlq64, dlq16k);
    assert!(l64.is_balanced());
    assert_eq!(l64.source_rows, total as u64);
    assert!(l64.aux_dlq_rows > 0);
}

#[test]
fn scd_type2_intervals_watermarks_and_dual_mode_determinism() {
    let cfg = ScdType2Config {
        key_columns: vec!["acct".to_string()],
        tracked_columns: vec!["tier".to_string()],
        valid_from_column: "valid_from".to_string(),
        valid_to_column: "valid_to".to_string(),
        is_current_column: "is_current".to_string(),
    };
    let mut op = ScdType2Cartridge::new(cfg.clone()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("acct", DataType::Utf8View, true),
        Field::new("tier", DataType::Utf8View, true),
    ]));

    let mut state = VNodeState::new(0);

    // t1 = 1000: insert A1=silver, duplicate A1=silver (dropped), NULL PK -> DLQ
    let rb1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![Some("A1"), Some("A1"), None])),
            Arc::new(StringViewArray::from(vec![
                Some("silver"),
                Some("silver"),
                Some("gold"),
            ])),
        ],
    )
    .unwrap();
    let mut ctx1 = EvalContext {
        epoch_id: 1,
        watermark_ts: 1_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let out1 = op
        .process(
            &mut ctx1,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 3), rb1, None, None)
                .unwrap(),
            &mut state,
        )
        .unwrap();
    assert_eq!(ctx1.filtered_rows, 1);
    assert_eq!(ctx1.synthesized_rows, 0);
    assert_eq!(out1.num_rows(), 2); // A1 valid + NULL PK DLQ
    assert_eq!(out1.dlq_count(), 1);
    assert!(out1.payload.schema().field_with_name("valid_to").unwrap().is_nullable());
    assert!(!out1.payload.schema().field_with_name("valid_from").unwrap().is_nullable());
    assert!(!out1.payload.schema().field_with_name("is_current").unwrap().is_nullable());

    // t2 = 2000: update A1=gold -> closes [1000, 2000, false, z=-1] & opens [2000, NULL, true, z=+1]
    let rb2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![Some("A1")])),
            Arc::new(StringViewArray::from(vec![Some("gold")])),
        ],
    )
    .unwrap();
    let mut ctx2 = EvalContext {
        epoch_id: 1,
        watermark_ts: 2_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let out2 = op
        .process(
            &mut ctx2,
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 2_000, 1, 1), rb2, None, None)
                .unwrap(),
            &mut state,
        )
        .unwrap();
    assert_eq!(ctx2.synthesized_rows, 1);
    assert_eq!(out2.num_rows(), 2);
    let tiers2 = out2.col_str_view("tier").unwrap();
    let vf2 = out2.payload.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let vt2 = out2.payload.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    let cur2 = out2.payload.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(tiers2.value(0), "silver");
    assert_eq!(vf2.value(0), 1_000);
    assert_eq!(vt2.value(0), 2_000);
    assert!(!cur2.value(0));
    assert_eq!(out2.z_weight(0), -1);

    assert_eq!(tiers2.value(1), "gold");
    assert_eq!(vf2.value(1), 2_000);
    assert!(vt2.is_null(1));
    assert!(cur2.value(1));
    assert_eq!(out2.z_weight(1), 1);

    // t3 = 3000: delete A1 -> closes [2000, 3000, false, z=-1]
    let rb3 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![Some("A1")])),
            Arc::new(StringViewArray::from(vec![Some("gold")])),
        ],
    )
    .unwrap();
    let mut ctx3 = EvalContext {
        epoch_id: 1,
        watermark_ts: 3_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let out3 = op
        .process(
            &mut ctx3,
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, 3, 3_000, 1, 1),
                rb3,
                None,
                Some(ScalarBuffer::from(vec![-1i32])),
            )
            .unwrap(),
            &mut state,
        )
        .unwrap();
    assert_eq!(out3.num_rows(), 1);
    let vf3 = out3.payload.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let vt3 = out3.payload.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    let cur3 = out3.payload.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(vf3.value(0), 2_000);
    assert_eq!(vt3.value(0), 3_000);
    assert!(!cur3.value(0));
    assert_eq!(out3.z_weight(0), -1);

    // Dual-mode determinism across 3 distinct watermarks
    let build_wave = |wave: usize| -> (RecordBatch, Vec<i32>) {
        let n = 512usize;
        let mut accts = Vec::with_capacity(n);
        let mut tiers = Vec::with_capacity(n);
        let mut ws = Vec::with_capacity(n);
        let pool = ["bronze", "silver", "gold", "platinum"];
        for i in 0..n {
            if i % 73 == 0 {
                accts.push(None);
                tiers.push(Some("silver"));
                ws.push(1);
            } else {
                accts.push(Some(format!("acct_{:03}", i % 40)));
                tiers.push(Some(pool[(wave + i / 80) % pool.len()]));
                ws.push(if i % 29 == 0 { -1 } else { 1 });
            }
        }
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(
                    accts.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
                )),
                Arc::new(StringViewArray::from(tiers)),
            ],
        )
        .unwrap();
        (rb, ws)
    };

    let (w1, ws1) = build_wave(0);
    let (w2, ws2) = build_wave(1);
    let (w3, ws3) = build_wave(2);

    let topo = PipelineTopology {
        pipeline_id: 40,
        name: "scd2_det".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "scd_type2",
            serde_json::to_vec(&cfg).unwrap(),
        )],
        edges: vec![],
    };
    let wire = encode_topology(&topo);
    let waves = [
        (&w1, Some(ws1.as_slice()), 10_000),
        (&w2, Some(ws2.as_slice()), 20_000),
        (&w3, Some(ws3.as_slice()), 30_000),
    ];

    let (pq64, l64, dlq64) = run_dual_mode(&wire, &waves, 64);
    let (pq16k, l16k, dlq16k) = run_dual_mode(&wire, &waves, 16_384);

    assert_eq!(pq64, pq16k);
    assert_eq!(l64, l16k);
    assert_eq!(dlq64, dlq16k);
    assert!(l64.is_balanced());
    assert_eq!(l64.source_rows, 512 * 3);
    assert!(l64.filtered_rows > 0);
    assert!(l64.aux_dlq_rows > 0);
}

#[test]
fn chained_pipeline_json_project_filter_pk_dedup_and_scd2_zero_vnode_collision() {
    let json_cfg = StringViewJsonExtractConfig {
        source_column: "raw".to_string(),
        fields: vec![
            JsonExtractField {
                path: "id".to_string(),
                alias: "id".to_string(),
                redact: false,
                redact_replacement: None,
            },
            JsonExtractField {
                path: "tier".to_string(),
                alias: "tier".to_string(),
                redact: false,
                redact_replacement: None,
            },
            JsonExtractField {
                path: "amount".to_string(),
                alias: "amount_str".to_string(),
                redact: false,
                redact_replacement: None,
            },
        ],
        drop_source: true,
    };

    let vpf_cfg = VectorProjectFilterConfig {
        pruned_columns: vec![
            "id".to_string(),
            "tier".to_string(),
            "amount_str".to_string(),
        ],
        predicate: Some(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Cast {
                expr: Box::new(DlqSafeExpr::Column("amount_str".to_string())),
                target: CastTargetType::Float64,
            }),
            op: BinaryOp::GtEq,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(50.0))),
        }),
        projections: vec![
            NamedExpr {
                expr: DlqSafeExpr::Column("id".to_string()),
                alias: "id".to_string(),
            },
            NamedExpr {
                expr: DlqSafeExpr::Column("tier".to_string()),
                alias: "tier".to_string(),
            },
            NamedExpr {
                expr: DlqSafeExpr::Cast {
                    expr: Box::new(DlqSafeExpr::Column("amount_str".to_string())),
                    target: CastTargetType::Float64,
                },
                alias: "amount".to_string(),
            },
        ],
        table_id_filter: None,
    };

    let pk_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec!["tier".to_string(), "amount".to_string()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };

    let scd_cfg = ScdType2Config {
        key_columns: vec!["id".to_string()],
        tracked_columns: vec!["tier".to_string(), "amount".to_string()],
        valid_from_column: "valid_from".to_string(),
        valid_to_column: "valid_to".to_string(),
        is_current_column: "is_current".to_string(),
    };

    // Chain ALL 4 operators in one pipeline sharing the same VNodeState!
    let topo = PipelineTopology {
        pipeline_id: 99,
        name: "full_sync_chain".to_string(),
        schema_version: 1,
        nodes: vec![
            make_node(1, "json_extract", serde_json::to_vec(&json_cfg).unwrap()),
            make_node(
                2,
                "vector_project_filter",
                serde_json::to_vec(&vpf_cfg).unwrap(),
            ),
            make_node(3, "pk_dedup_upsert", serde_json::to_vec(&pk_cfg).unwrap()),
            make_node(4, "scd_type2_tracker", serde_json::to_vec(&scd_cfg).unwrap()),
        ],
        edges: vec![make_edge(1, 2), make_edge(2, 3), make_edge(3, 4)],
    };
    let wire = encode_topology(&topo);

    let schema = Arc::new(Schema::new(vec![Field::new(
        "raw",
        DataType::Utf8View,
        true,
    )]));
    let total = 1_024usize;
    let mut raws = Vec::with_capacity(total);
    let tiers = ["basic", "pro", "enterprise"];
    for i in 0..total {
        if i % 53 == 0 {
            raws.push(Some("{malformed".to_string()));
        } else if i % 43 == 0 {
            raws.push(Some(format!(
                r#"{{"id":"k_{}","tier":"pro","amount":"bad_num"}}"#,
                i % 20
            )));
        } else if i % 7 == 0 {
            raws.push(Some(format!(
                r#"{{"id":"k_{}","tier":"basic","amount":10.0}}"#,
                i % 20
            )));
        } else {
            let k = i % 20;
            let t = tiers[(i / 100) % tiers.len()];
            let amt = 100.0 + ((i / 120) as f64) * 25.0;
            raws.push(Some(format!(
                r#"{{"id":"k_{k}","tier":"{t}","amount":{amt}}}"#
            )));
        }
    }

    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringViewArray::from(
            raws.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
        ))],
    )
    .unwrap();

    let (pq64, l64, dlq64) = run_dual_mode(&wire, &[(&rb, None, 50_000)], 64);
    let (pq16k, l16k, dlq16k) = run_dual_mode(&wire, &[(&rb, None, 50_000)], 16_384);

    assert_eq!(pq64, pq16k, "chained 4-op pipeline must be 100% bit-exact");
    assert_eq!(l64, l16k);
    assert_eq!(dlq64, dlq16k);
    assert!(l64.is_balanced());
    assert_eq!(l64.source_rows, total as u64);
    assert!(l64.filtered_rows > 0);
    assert!(l64.aux_dlq_rows > 0);

    // Regression test: z_weights = Some(...) with identical (+1, -1) row pairs separated by >64 rows
    // (same 16,384 batch, different 64-row batches). Intra-batch Z-set consolidation must NOT fire
    // when downstream operators are non-associative or when consolidation keys are empty.
    let mut raws_z = raws;
    let mut weights = vec![1i32; total];
    for p in 0..16usize {
        let ins_idx = 10 + p * 3;
        let del_idx = ins_idx + 128; // >64 rows apart: distinct 64-row batches, same 16,384 batch
        let payload = format!(r#"{{"id":"z_pair_{p}","tier":"pro","amount":250.0}}"#);
        raws_z[ins_idx] = Some(payload.clone());
        weights[ins_idx] = 1;
        raws_z[del_idx] = Some(payload);
        weights[del_idx] = -1;
    }
    let rb_z = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringViewArray::from(
            raws_z.iter().map(|s| s.as_deref()).collect::<Vec<_>>(),
        ))],
    )
    .unwrap();

    let (pq64_z, l64_z, dlq64_z) =
        run_dual_mode(&wire, &[(&rb_z, Some(weights.as_slice()), 60_000)], 64);
    let (pq16k_z, l16k_z, dlq16k_z) =
        run_dual_mode(&wire, &[(&rb_z, Some(weights.as_slice()), 60_000)], 16_384);

    assert_eq!(
        pq64_z, pq16k_z,
        "chained 4-op pipeline with z_weights spanning >64 rows must be 100% bit-exact"
    );
    assert_eq!(l64_z, l16k_z);
    assert_eq!(dlq64_z, dlq16k_z);
    assert!(l64_z.is_balanced());
    assert_eq!(l64_z.source_rows, total as u64);
    assert!(l64_z.filtered_rows > 0);
    assert!(l64_z.aux_dlq_rows > 0);
}

#[test]
fn chained_two_pk_dedup_stages_zero_slot_collision() {
    let stage1_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec!["val".to_string()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    let stage2_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec!["val".to_string(), "extra".to_string()],
        weight_column: Some("_z".to_string()),
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };

    let topo = PipelineTopology {
        pipeline_id: 101,
        name: "two_pk_dedup_chain".to_string(),
        schema_version: 1,
        nodes: vec![
            make_node(
                1,
                "pk_deduplicate_upsert",
                serde_json::to_vec(&stage1_cfg).unwrap(),
            ),
            make_node(
                2,
                "pk_deduplicate_upsert",
                serde_json::to_vec(&stage2_cfg).unwrap(),
            ),
        ],
        edges: vec![make_edge(1, 2)],
    };
    let wire = encode_topology(&topo);

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, false),
        Field::new("extra", DataType::Utf8View, false),
    ]));
    // 0: (k1, 10, a, +1) -> stage1 emits +1; stage2 emits +1 (k1, 10, a)
    // 1: (k1, 10, b, +1) -> stage1 filters (val unchanged); stage2 unaffected
    // 2: (k1, 20, b, +1) -> stage1 emits -1(10,a), +1(20,b); stage2 emits -1(10,a), +1(20,b)
    // 3: (k1, 20, b, -1) -> stage1 emits -1(20,b); stage2 emits -1(20,b)
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k1", "k1", "k1"])),
            Arc::new(Int64Array::from(vec![10, 10, 20, 20])),
            Arc::new(StringViewArray::from(vec!["a", "b", "b", "b"])),
        ],
    )
    .unwrap();
    let weights = vec![1i32, 1, 1, -1];

    let assembler = PipelineAssembler::with_builtins();
    let mut rt = assembler
        .decode_and_assemble(&wire)
        .unwrap()
        .into_runtime(None, None);
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(101, 1, 0, 1, 1_000, 1, 4),
        rb.clone(),
        None,
        Some(ScalarBuffer::from(weights.clone())),
    )
    .unwrap();
    rt.step_frame(qb).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 101, 1, 0, 1, 2_000, 1),
        Arc::clone(&schema),
    ))
    .unwrap();
    assert!(rt.sealed_ledgers()[0].is_balanced());
    assert_eq!(rt.committed_batches().len(), 1);
    let out = &rt.committed_batches()[0];
    let vals = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let extras = out
        .column(2)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let zs = out.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
    let got: Vec<(i64, &str, i32)> = (0..out.num_rows())
        .map(|r| (vals.value(r), extras.value(r), zs.value(r)))
        .collect();
    assert_eq!(
        got,
        vec![(10, "a", 1), (10, "a", -1), (20, "b", 1), (20, "b", -1)]
    );

    // Dual-mode determinism check across both slots.
    let (pq64, l64, _) = run_dual_mode(&wire, &[(&rb, Some(&weights), 1_000)], 64);
    let (pq16k, l16k, _) = run_dual_mode(&wire, &[(&rb, Some(&weights), 1_000)], 16_384);
    assert_eq!(pq64, pq16k);
    assert_eq!(l64, l16k);
    assert!(l64.is_balanced());
}

#[test]
fn crash_recovery_pure_soa_pk_dedup_and_scd2_exact_retractions() {
    // Verify resolved_columns() on all 3 stdlib_sync cartridges.
    let pk_cfg = PkDeduplicateUpsertConfig {
        key_columns: vec!["id".to_string()],
        value_columns: vec!["val".to_string()],
        weight_column: Some("_z".to_string()),
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    };
    let scd_cfg = ScdType2Config {
        key_columns: vec!["acct".to_string()],
        tracked_columns: vec!["tier".to_string()],
        valid_from_column: "valid_from".to_string(),
        valid_to_column: "valid_to".to_string(),
        is_current_column: "is_current".to_string(),
    };
    let json_op = StringViewJsonExtractCartridge::new(StringViewJsonExtractConfig {
        source_column: "raw".to_string(),
        fields: vec![
            JsonExtractField {
                path: "b".to_string(),
                alias: "z_col".to_string(),
                redact: false,
                redact_replacement: None,
            },
            JsonExtractField {
                path: "a".to_string(),
                alias: "a_col".to_string(),
                redact: false,
                redact_replacement: None,
            },
        ],
        drop_source: false,
    })
    .unwrap();
    assert_eq!(
        json_op.resolved_columns(),
        (
            vec!["raw".to_string()],
            vec!["a_col".to_string(), "z_col".to_string()],
        )
    );

    // 1. PkDeduplicateUpsert crash recovery + slot retirement
    let mut pk1 = PkDeduplicateUpsertCartridge::new(pk_cfg.clone()).unwrap();
    assert_eq!(
        pk1.resolved_columns(),
        (
            vec!["id".to_string(), "val".to_string()],
            vec!["_z".to_string()],
        )
    );
    let pk_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&pk_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k2"])),
            Arc::new(Int64Array::from(vec![100, 200])),
        ],
    )
    .unwrap();
    let mut state_pk = VNodeState::new(7);
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 1_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    pk1.process(
        &mut ctx,
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 7, 1, 1_000, 1, 2), b1, None, None)
            .unwrap(),
        &mut state_pk,
    )
    .unwrap();
    let mut recovered_pk = state_pk.clone();
    drop(pk1);

    let mut pk2 = PkDeduplicateUpsertCartridge::new(pk_cfg).unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&pk_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k1", "k2"])),
            Arc::new(Int64Array::from(vec![100, 150, 999])),
        ],
    )
    .unwrap();
    let mut ctx2 = EvalContext {
        epoch_id: 2,
        watermark_ts: 2_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let out_pk = pk2
        .process(
            &mut ctx2,
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 7, 2, 2_000, 1, 3),
                b2,
                None,
                Some(ScalarBuffer::from(vec![1i32, 1, -1])),
            )
            .unwrap(),
            &mut recovered_pk,
        )
        .unwrap();
    assert_eq!(ctx2.filtered_rows, 1);
    assert_eq!(ctx2.synthesized_rows, 1);
    let ids = out_pk.col_str_view("id").unwrap();
    let vals = out_pk.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let zs = out_pk.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
    let got_pk: Vec<(&str, i64, i32)> = (0..out_pk.num_rows())
        .map(|r| (ids.value(r), vals.value(r), zs.value(r)))
        .collect();
    // k2 delete MUST retract true stored 200, NOT incoming 999!
    assert_eq!(got_pk, vec![("k1", 100, -1), ("k1", 150, 1), ("k2", 200, -1)]);
    assert_eq!(recovered_pk.index.active_entities(), 1);

    // Re-insert new key k3 and confirm retired slot is recycled (hwm stays 2).
    let b3 = RecordBatch::try_new(
        Arc::clone(&pk_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k3"])),
            Arc::new(Int64Array::from(vec![300])),
        ],
    )
    .unwrap();
    pk2.process(
        &mut ctx2,
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 7, 3, 3_000, 1, 1), b3, None, None)
            .unwrap(),
        &mut recovered_pk,
    )
    .unwrap();
    assert_eq!(recovered_pk.index.active_entities(), 2);
    assert_eq!(recovered_pk.index.high_water_mark(), 2);

    // 2. ScdType2 crash recovery
    let mut scd1 = ScdType2Cartridge::new(scd_cfg.clone()).unwrap();
    assert_eq!(
        scd1.resolved_columns(),
        (
            vec!["acct".to_string(), "tier".to_string()],
            vec![
                "is_current".to_string(),
                "valid_from".to_string(),
                "valid_to".to_string(),
            ],
        )
    );
    let scd_schema = Arc::new(Schema::new(vec![
        Field::new("acct", DataType::Utf8View, false),
        Field::new("tier", DataType::Utf8View, false),
    ]));
    let s1 = RecordBatch::try_new(
        Arc::clone(&scd_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["A1", "A2"])),
            Arc::new(StringViewArray::from(vec!["silver", "bronze"])),
        ],
    )
    .unwrap();
    let mut state_scd = VNodeState::new(3);
    let mut sctx1 = EvalContext {
        epoch_id: 1,
        watermark_ts: 1_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    scd1.process(
        &mut sctx1,
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 3, 1, 1_000, 1, 2), s1, None, None)
            .unwrap(),
        &mut state_scd,
    )
    .unwrap();
    let mut recovered_scd = state_scd.clone();
    drop(scd1);

    let mut scd2 = ScdType2Cartridge::new(scd_cfg).unwrap();
    let s2 = RecordBatch::try_new(
        Arc::clone(&scd_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["A1", "A1", "A2"])),
            Arc::new(StringViewArray::from(vec!["silver", "gold", "WRONG_VAL"])),
        ],
    )
    .unwrap();
    let mut sctx2 = EvalContext {
        epoch_id: 2,
        watermark_ts: 2_500,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let out_scd = scd2
        .process(
            &mut sctx2,
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 3, 2, 2_500, 1, 3),
                s2,
                None,
                Some(ScalarBuffer::from(vec![1i32, 1, -1])),
            )
            .unwrap(),
            &mut recovered_scd,
        )
        .unwrap();
    assert_eq!(sctx2.filtered_rows, 1);
    assert_eq!(sctx2.synthesized_rows, 1);
    assert_eq!(out_scd.num_rows(), 3);
    let accts = out_scd.col_str_view("acct").unwrap();
    let tiers = out_scd.col_str_view("tier").unwrap();
    let vfs = out_scd.payload.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let vts = out_scd.payload.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    let curs = out_scd.payload.column(4).as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!((accts.value(0), tiers.value(0), vfs.value(0), vts.value(0), curs.value(0), out_scd.z_weight(0)), ("A1", "silver", 1_000, 2_500, false, -1));
    assert_eq!((accts.value(1), tiers.value(1), vfs.value(1), vts.is_null(1), curs.value(1), out_scd.z_weight(1)), ("A1", "gold", 2_500, true, true, 1));
    assert_eq!((accts.value(2), tiers.value(2), vfs.value(2), vts.value(2), curs.value(2), out_scd.z_weight(2)), ("A2", "bronze", 1_000, 2_500, false, -1));
    assert_eq!(recovered_scd.index.active_entities(), 1);
}

#[test]
fn mid_stream_schema_evolution_add_column_updates_pre_ddl_key() {
    let schema_v1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, true),
    ]));
    let schema_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, true),
        Field::new("note", DataType::Utf8View, true),
    ]));

    let b1 = RecordBatch::try_new(
        Arc::clone(&schema_v1),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k2"])),
            Arc::new(Int64Array::from(vec![Some(10), Some(20)])),
        ],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema_v2),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k2"])),
            Arc::new(Int64Array::from(vec![Some(99), Some(0)])),
            Arc::new(StringViewArray::from(vec![Some("evolved"), Some("ignored")])),
        ],
    )
    .unwrap();

    // 1. PkDeduplicateUpsert across inline ALTER TABLE ADD COLUMN
    let pk_topo = PipelineTopology {
        pipeline_id: 201,
        name: "pk_ddl".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "pk_deduplicate_upsert",
            serde_json::to_vec(&PkDeduplicateUpsertConfig {
                key_columns: vec!["id".to_string()],
                value_columns: vec![],
                weight_column: Some("_z".to_string()),
                order_by_column: None,
                order_desc: true,
                state_ttl: None,
            })
            .unwrap(),
        )],
        edges: vec![],
    };
    let assembler = PipelineAssembler::with_builtins();
    let mut rt_pk = assembler
        .assemble(&pk_topo)
        .unwrap()
        .into_runtime(None, None);
    rt_pk
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(201, 1, 0, 1, 1_000, 1, 2),
                b1.clone(),
                None,
                None,
            )
            .unwrap(),
        )
        .unwrap();
    rt_pk
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::SchemaEvolution, 201, 1, 0, 1, 1_500, 2),
            Arc::clone(&schema_v2),
        ))
        .unwrap();
    rt_pk
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(201, 1, 0, 2, 2_000, 2, 2),
                b2.clone(),
                None,
                Some(ScalarBuffer::from(vec![1i32, -1])),
            )
            .unwrap(),
        )
        .unwrap();
    rt_pk
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 201, 1, 0, 1, 3_000, 2),
            Arc::clone(&schema_v2),
        ))
        .unwrap();
    assert!(rt_pk.sealed_ledgers()[0].is_balanced());
    assert_eq!(rt_pk.committed_batches().len(), 2);
    let out2 = &rt_pk.committed_batches()[1];
    assert_eq!(out2.num_rows(), 3);
    let ids = out2.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let vals = out2.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let notes = out2.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
    let zs = out2.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!((ids.value(0), vals.value(0), notes.is_null(0), zs.value(0)), ("k1", 10, true, -1));
    assert_eq!((ids.value(1), vals.value(1), notes.value(1), zs.value(1)), ("k1", 99, "evolved", 1));
    assert_eq!((ids.value(2), vals.value(2), notes.is_null(2), zs.value(2)), ("k2", 20, true, -1));
    assert!(!rt_pk.export_committed_parquet().unwrap().is_empty());

    // 2. ScdType2 across inline ALTER TABLE ADD COLUMN
    let scd_topo = PipelineTopology {
        pipeline_id: 202,
        name: "scd_ddl".to_string(),
        schema_version: 1,
        nodes: vec![make_node(
            1,
            "scd_type2",
            serde_json::to_vec(&ScdType2Config {
                key_columns: vec!["id".to_string()],
                tracked_columns: vec![],
                valid_from_column: "valid_from".to_string(),
                valid_to_column: "valid_to".to_string(),
                is_current_column: "is_current".to_string(),
            })
            .unwrap(),
        )],
        edges: vec![],
    };
    let mut rt_scd = assembler
        .assemble(&scd_topo)
        .unwrap()
        .into_runtime(None, None);
    rt_scd
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(202, 1, 0, 1, 1_000, 1, 2),
                b1,
                None,
                None,
            )
            .unwrap(),
        )
        .unwrap();
    rt_scd
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::SchemaEvolution, 202, 1, 0, 1, 1_500, 2),
            Arc::clone(&schema_v2),
        ))
        .unwrap();
    rt_scd
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(202, 1, 0, 2, 2_000, 2, 2),
                b2,
                None,
                Some(ScalarBuffer::from(vec![1i32, -1])),
            )
            .unwrap(),
        )
        .unwrap();
    rt_scd
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 202, 1, 0, 1, 3_000, 2),
            Arc::clone(&schema_v2),
        ))
        .unwrap();
    assert!(rt_scd.sealed_ledgers()[0].is_balanced());
    assert_eq!(rt_scd.committed_batches().len(), 2);
    let scd_out2 = &rt_scd.committed_batches()[1];
    assert_eq!(scd_out2.num_rows(), 3);
    let s_ids = scd_out2.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let s_vals = scd_out2.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let s_notes = scd_out2.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
    let s_vf = scd_out2.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    let s_vt = scd_out2.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
    let s_cur = scd_out2.column(5).as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!((s_ids.value(0), s_vals.value(0), s_notes.is_null(0), s_vf.value(0), s_vt.value(0), s_cur.value(0)), ("k1", 10, true, 1_000, 2_000, false));
    assert_eq!((s_ids.value(1), s_vals.value(1), s_notes.value(1), s_vf.value(1), s_vt.is_null(1), s_cur.value(1)), ("k1", 99, "evolved", 2_000, true, true));
    assert_eq!((s_ids.value(2), s_vals.value(2), s_notes.is_null(2), s_vf.value(2), s_vt.value(2), s_cur.value(2)), ("k2", 20, true, 1_000, 2_000, false));
    assert!(!rt_scd.export_committed_parquet().unwrap().is_empty());
}
