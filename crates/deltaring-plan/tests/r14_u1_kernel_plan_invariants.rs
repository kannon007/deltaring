//! Round-1 Architectural Fix Regression Suite (`U1-kernel-invariants` — `deltaring-plan`):
//! - `K-P1-5`: 65-operator `PipelineTopology` rejected fail-closed with `PlanError::NonLinearTopology`
//!   (zero panic); 64-operator topology succeeds via `try_into_runtime`.
//! - `K-P0-2`: Right-before-left `StreamJoin` SQL & cartridge preserve complete left schema without
//!   `CoreError::ColumnNotFound`, bit-exact `batch=64 == 16,384`.
//! - `K-P1-2`: `AS OF JOIN` right-key projection & `WHERE r.k IS NULL` preserve NULL on unmatched left
//!   rows and exact alias `"k"` on `SELECT r.k`.
//! - `K-P0-3`: Unit-aware `INTERVAL` scaling across `Second`/`Millisecond`/`Microsecond`/`Nanosecond`,
//!   sub-unit truncation rejection, `Int64 + INTERVAL` rejection, and `i64` overflow rejection.
//! - `K-P1-4`: Recursive post-window expression pre-rewrite (`COALESCE`, `CASE`, `CAST`, `BETWEEN`, `IN`).
//! - `K-P0-4`: Monotonic `ctx.watermark_ts` TTL clock in `PkDeduplicateUpsert` & `StreamJoin` prevents
//!   self-eviction of unwatermarked (`i64::MIN`) and lagging frames, bit-exact `64 == 16,384`.

#![forbid(unsafe_code)]

#[cfg(feature = "sql-compiler")]
mod u1_plan_invariant_tests {
    use std::sync::Arc;

    use arrow_array::{
        Array, Float64Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_core::{frame_flags, DeltaBatch, EpochIronLedger, FrameEnvelope, FrameKind};
    use deltaring_plan::{
        ChannelEdge, EventTimeWindowConfig, OperatorNode, PartitionStrategy, PipelineAssembler,
        PipelineTopology, PkDeduplicateUpsertConfig, PlanError, SqlCompiler, StreamJoinCartridge,
        StreamJoinConfig, StreamJoinType, WindowKind,
    };
    use deltaring_ring::{export_batches_to_alp_parquet, slice_into_deltaring_frames};
    use deltaring_state::{FjallStateStore, ScopedTempDir, StaggeredStateShardMap, MAX_PIPELINE_SLOTS};

    enum Feed<'a> {
        Data {
            table_id: u32,
            batch: &'a RecordBatch,
            weights: Option<&'a [i32]>,
            wm: i64,
        },
        Watermark(i64),
    }

    type DualRunResult = (
        Vec<u8>,
        Vec<RecordBatch>,
        Vec<Option<ScalarBuffer<i32>>>,
        EpochIronLedger,
    );

    fn run_dual(
        topo: &PipelineTopology,
        feeds: &[Feed<'_>],
        chunk_rows: usize,
        use_mode_b: bool,
    ) -> DualRunResult {
        let dir = ScopedTempDir::new("u1_plan_dual");
        let asm = PipelineAssembler::with_builtins();
        let mut rt = asm
            .assemble(topo)
            .expect("assemble")
            .try_into_runtime(None, None)
            .expect("try_into_runtime");
        if use_mode_b {
            let fjall = Arc::new(FjallStateStore::open(dir.join("fjall"), 8 * 1024 * 1024).unwrap());
            rt.state_shards = StaggeredStateShardMap::with_mode_b(fjall);
        }
        let mut last_wm = 0i64;
        for f in feeds {
            match f {
                Feed::Data { table_id, batch, weights, wm } => {
                    if *wm != i64::MIN {
                        last_wm = last_wm.max(*wm);
                    }
                    let env = FrameEnvelope::new_data(
                        topo.pipeline_id,
                        *table_id,
                        0,
                        1,
                        *wm,
                        1,
                        batch.num_rows() as u32,
                    );
                    let frames = slice_into_deltaring_frames(env, batch, *weights, chunk_rows).unwrap();
                    for fr in frames {
                        rt.step_frame(fr).unwrap();
                    }
                }
                Feed::Watermark(wm) => {
                    last_wm = last_wm.max(*wm);
                    let mut env = FrameEnvelope::new_control(
                        FrameKind::WatermarkHeartbeat,
                        topo.pipeline_id,
                        1,
                        0,
                        1,
                        *wm,
                        1,
                    );
                    env.flags |= frame_flags::BROADCAST_VNODE;
                    rt.step_frame(DeltaBatch::new_control(env, Arc::new(Schema::empty()))).unwrap();
                }
            }
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, topo.pipeline_id, 1, 0, 1, last_wm, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        let ledger = rt.sealed_ledgers()[0];
        assert!(ledger.is_balanced(), "Iron Ledger unbalanced: {ledger:?}");
        let pq = if rt.committed_batches().is_empty() {
            Vec::new()
        } else {
            export_batches_to_alp_parquet(rt.committed_batches()).unwrap()
        };
        (pq, rt.committed_batches().to_vec(), rt.committed_z_weights().to_vec(), ledger)
    }

    fn linear_chain_topo(count: usize) -> PipelineTopology {
        let mut nodes = Vec::with_capacity(count);
        let mut edges = Vec::with_capacity(count.saturating_sub(1));
        for i in 1..=(count as u32) {
            nodes.push(OperatorNode {
                node_id: i,
                operator_kind: "min_volume_filter".into(),
                contract: None,
                config_payload: br#"{"min_volume":0.0}"#.to_vec(),
                wasm_module: None,
            });
            if i > 1 {
                edges.push(ChannelEdge {
                    from_node_id: i - 1,
                    to_node_id: i,
                    partition: PartitionStrategy::Forward as i32,
                });
            }
        }
        PipelineTopology {
            pipeline_id: 901,
            name: format!("chain_{count}"),
            schema_version: 1,
            nodes,
            edges,
        }
    }

    #[test]
    fn k_p1_5_dag_validate_rejects_65_operators_and_accepts_64() {
        let asm = PipelineAssembler::with_builtins();

        let topo_65 = linear_chain_topo(MAX_PIPELINE_SLOTS + 1);
        let err = match asm.assemble(&topo_65) {
            Ok(_) => panic!("65-operator topology must fail closed"),
            Err(e) => e,
        };
        assert!(
            matches!(err, PlanError::NonLinearTopology { .. }),
            "expected PlanError::NonLinearTopology, got {err:?}"
        );

        let topo_64 = linear_chain_topo(MAX_PIPELINE_SLOTS);
        let assembled = asm.assemble(&topo_64).expect("64-operator chain must assemble");
        let rt = assembled.try_into_runtime(None, None).expect("64-operator runtime must construct");
        assert_eq!(rt.operator_count(), MAX_PIPELINE_SLOTS);
    }

    #[test]
    fn k_p0_2_right_before_left_sql_join_preserves_full_left_schema_bit_exact() {
        let left_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("l_val", DataType::Utf8View, false),
        ]));
        let right_schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int64, false),
            Field::new("k", DataType::Int64, false),
            Field::new("r_val", DataType::Float64, false),
        ]));

        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_pk("l", 1, Arc::clone(&left_schema), vec!["k".into()]);
        compiler.register_table_with_pk("r", 2, Arc::clone(&right_schema), vec!["rk".into()]);

        // Right batch arrives BEFORE any Left batch (both valid rows and a right NULL-key DLQ row):
        let r_rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("rk", DataType::Int64, false),
                Field::new("k", DataType::Int64, true),
                Field::new("r_val", DataType::Float64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![101, 102, 103])),
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None])),
                Arc::new(Float64Array::from(vec![10.5, 20.5, 99.0])),
            ],
        )
        .unwrap();
        let l_rb = RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int64Array::from((1..=80).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from((1..=80).map(|i| format!("lv_{i}")).collect::<Vec<_>>())),
            ],
        )
        .unwrap();

        let feeds = [
            Feed::Data { table_id: 2, batch: &r_rb, weights: None, wm: 100 },
            Feed::Data { table_id: 1, batch: &l_rb, weights: None, wm: 200 },
        ];

        for (join_kw, pid) in [("INNER JOIN", 910), ("LEFT JOIN", 911)] {
            let sql = format!("SELECT l.k, l.l_val, r.r_val FROM l {join_kw} r ON l.k = r.k");
            let topo = compiler.compile_sql(pid, "r_before_l", 1, &sql).expect("compile join");

            let (pq64, batches64, _, l64) = run_dual(&topo, &feeds, 64, true);
            let (pq16k, _, _, l16k) = run_dual(&topo, &feeds, 16_384, true);
            assert_eq!(pq64, pq16k, "{join_kw} right-before-left must be bit-exact 64 == 16,384");
            assert_eq!(l64, l16k);
            assert_eq!(l64.aux_dlq_rows, 1, "right NULL key must isolate cleanly to DLQ");

            let total_rows: usize = batches64.iter().map(RecordBatch::num_rows).sum();
            if join_kw == "INNER JOIN" {
                assert_eq!(total_rows, 2);
            } else {
                assert_eq!(total_rows, 80);
            }
        }

        // Config validation rejects mismatched left_column_names / left_column_types lengths:
        let bad_cfg = StreamJoinConfig {
            key_columns: vec!["k".into()],
            left_pk_columns: vec!["k".into()],
            right_pk_columns: vec!["rk".into()],
            left_column_names: vec!["k".into(), "l_val".into()],
            left_column_types: vec!["Int64".into()],
            right_value_columns: vec!["r_val".into()],
            right_value_types: vec!["Float64".into()],
            output_prefix: "right_".into(),
            right_table_id: Some(2),
            side_column: None,
            right_side_value: None,
            bloom_bits_per_vnode: 1024,
            max_emit_rows_per_batch: 1_000_000,
            max_emit_bytes_per_batch: 64 * 1024 * 1024,
            join_type: StreamJoinType::Left,
            state_ttl: None,
        };
        assert!(StreamJoinCartridge::new(bad_cfg).is_err());
    }

    #[test]
    fn k_p1_2_asof_join_right_key_preserves_null_and_output_alias() {
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("l_px", DataType::Float64, false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_id("l", 1, Arc::clone(&l_schema));
        compiler.register_table_with_id("r", 2, Arc::clone(&r_schema));

        // Right quote ONLY for "AAPL" at ts=100; left trades have matched ("AAPL", ts=150) AND
        // unmatched ("AAPL", ts=50 before quote; "NVDA", ts=200 unknown symbol).
        let r_rb = RecordBatch::try_new(
            Arc::clone(&r_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL"])),
                Arc::new(Int64Array::from(vec![100])),
                Arc::new(Float64Array::from(vec![185.5])),
            ],
        )
        .unwrap();
        let l_rb = RecordBatch::try_new(
            Arc::clone(&l_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "NVDA"])),
                Arc::new(Int64Array::from(vec![50, 150, 200])),
                Arc::new(Float64Array::from(vec![180.0, 186.0, 900.0])),
            ],
        )
        .unwrap();
        let feeds = [
            Feed::Data { table_id: 2, batch: &r_rb, weights: None, wm: 200 },
            Feed::Data { table_id: 1, batch: &l_rb, weights: None, wm: 200 },
        ];

        // 1) SELECT l.k, r.k AS rk, r.px -> matched emits rk="AAPL", unmatched emits rk IS NULL!
        let sql_both = "SELECT l.k, r.k AS rk, r.px FROM l AS OF JOIN r ON l.k = r.k AND r.ts <= l.ts";
        let topo_both = compiler.compile_sql(920, "asof_rk", 1, sql_both).expect("compile asof rk");
        let (pq64, batches, _, l64) = run_dual(&topo_both, &feeds, 64, false);
        let (pq16k, _, _, l16k) = run_dual(&topo_both, &feeds, 16_384, false);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);
        let b = &batches[0];
        assert_eq!(b.num_rows(), 3);
        let lk = b.column_by_name("k").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let rk = b.column_by_name("rk").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let rpx = b.column_by_name("px").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(lk.value(0), "AAPL");
        assert!(rk.is_null(0) && rpx.is_null(0), "unmatched early trade must have rk IS NULL");
        assert_eq!(lk.value(1), "AAPL");
        assert!(!rk.is_null(1) && rk.value(1) == "AAPL" && rpx.value(1) == 185.5);
        assert_eq!(lk.value(2), "NVDA");
        assert!(rk.is_null(2) && rpx.is_null(2), "unmatched symbol must have rk IS NULL");

        // 2) SELECT r.k, r.px -> output alias MUST remain "k" (captured BEFORE CASE rewrite)!
        let sql_unaliased = "SELECT r.k, r.px FROM l AS OF JOIN r ON l.k = r.k AND r.ts <= l.ts";
        let topo_un = compiler.compile_sql(921, "asof_unaliased", 1, sql_unaliased).expect("compile");
        let (_, batches_un, _, _) = run_dual(&topo_un, &feeds, 64, false);
        let bu = &batches_un[0];
        let rk_col = bu.column_by_name("k").expect("output alias must stay 'k'")
            .as_any().downcast_ref::<StringViewArray>().unwrap();
        assert!(rk_col.is_null(0));
        assert_eq!(rk_col.value(1), "AAPL");
        assert!(rk_col.is_null(2));

        // 3) WHERE r.k IS NULL -> keeps ONLY the 2 unmatched left rows!
        let sql_null_filter = "SELECT l.k, l.l_px FROM l AS OF JOIN r ON l.k = r.k AND r.ts <= l.ts WHERE r.k IS NULL";
        let topo_nf = compiler.compile_sql(922, "asof_where_rk_null", 1, sql_null_filter).expect("compile");
        let (_, batches_nf, _, _) = run_dual(&topo_nf, &feeds, 64, false);
        let bnf = &batches_nf[0];
        assert_eq!(bnf.num_rows(), 2, "WHERE r.k IS NULL must return only the 2 unmatched left rows");
        let lpx = bnf.column_by_name("l_px").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(lpx.values().as_ref(), &[180.0, 900.0]);
    }

    #[test]
    fn k_p0_3_and_k_p1_4_unit_aware_intervals_and_recursive_post_window_expressions() {
        // 1) TUMBLE(ts, INTERVAL '10' SECOND) across all 4 Arrow TimeUnits:
        let expected_units = [
            (TimeUnit::Second, 10i64),
            (TimeUnit::Millisecond, 10_000i64),
            (TimeUnit::Microsecond, 10_000_000i64),
            (TimeUnit::Nanosecond, 10_000_000_000i64),
        ];
        for (unit, expected_ticks) in expected_units {
            let schema = Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Timestamp(unit, None), false),
                Field::new("v", DataType::Float64, false),
            ]));
            let mut compiler = SqlCompiler::new();
            compiler.register_table("ticks", schema);
            let sql = "SELECT sym, SUM(v) AS s FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '10' SECOND)";
            let topo = compiler.compile_sql(930, "win_unit", 1, sql).expect("compile interval window");
            let win_node = topo.nodes.iter().find(|n| n.operator_kind == "event_time_window").unwrap();
            let cfg: EventTimeWindowConfig = serde_json::from_slice(&win_node.config_payload).unwrap();
            assert_eq!(
                cfg.window_type,
                WindowKind::Tumbling { size: expected_ticks },
                "INTERVAL '10' SECOND for Timestamp({unit:?}) must scale to {expected_ticks} ticks"
            );
        }

        // 2) Sub-unit truncation rejection (500ms on Timestamp(Second)):
        {
            let schema = Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Timestamp(TimeUnit::Second, None), false),
                Field::new("v", DataType::Float64, false),
            ]));
            let mut compiler = SqlCompiler::new();
            compiler.register_table("ticks", schema);
            assert!(
                compiler
                    .compile_sql(931, "trunc", 1, "SELECT sym, SUM(v) FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '500' MILLISECOND)")
                    .is_err(),
                "sub-unit INTERVAL truncation must fail closed"
            );
            assert!(
                compiler
                    .compile_sql(932, "month", 1, "SELECT sym, SUM(v) FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '1' MONTH)")
                    .is_err(),
                "month interval must fail closed"
            );
        }

        // 3) Unitless Int64 + INTERVAL rejection AND Nanosecond overflow rejection:
        {
            let i64_schema = Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Int64, false),
                Field::new("v", DataType::Float64, false),
            ]));
            let mut c_i64 = SqlCompiler::new();
            c_i64.register_table("ticks", i64_schema);
            assert!(
                c_i64
                    .compile_sql(933, "int64_iv", 1, "SELECT sym, SUM(v) FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '10' SECOND)")
                    .is_err(),
                "INTERVAL on unitless Int64 column must fail closed"
            );

            let ns_schema = Arc::new(Schema::new(vec![
                Field::new("sym", DataType::Utf8View, false),
                Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
                Field::new("v", DataType::Float64, false),
            ]));
            let mut c_ns = SqlCompiler::new();
            c_ns.register_table("ticks", ns_schema);
            assert!(
                c_ns
                    .compile_sql(934, "ns_ovf", 1, "SELECT sym, SUM(v) FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '1000000' DAY)")
                    .is_err(),
                "i64 tick overflow on Nanosecond interval must fail closed"
            );
        }

        // 4) End-to-end Microsecond execution + K-P1-4 deeply nested post-window expressions
        //    (COALESCE(TUMBLE_START(), 0), COALESCE(TUMBLE(...), 0), CASE WHEN SUM(v) > 0, CAST, BETWEEN, IN):
        let us_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            Field::new("v", DataType::Float64, false),
        ]));
        let mut compiler = SqlCompiler::new();
        compiler.register_table("ticks", Arc::clone(&us_schema));
        let sql = "SELECT sym, \
                   COALESCE(TUMBLE_START(), 0) AS ws_fn, \
                   COALESCE(TUMBLE(ts, INTERVAL '10' SECOND), 0) AS ws_grp, \
                   CASE WHEN SUM(v) > 15.0 THEN 1 ELSE 0 END AS is_big, \
                   CAST(TUMBLE_END() AS VARCHAR) AS we_str, \
                   SUM(v) AS total \
                   FROM ticks \
                   GROUP BY sym, TUMBLE(ts, INTERVAL '10' SECOND) \
                   HAVING SUM(v) BETWEEN 5.0 AND 100.0 AND TUMBLE_START() IN (0, 10000000)";
        let topo = compiler.compile_sql(935, "win_nested", 1, sql).expect("compile nested window expr");

        // Window [0, 10s): two AAPL events at 2s and 7s -> sum = 20.0 (is_big=1);
        // Window [10s, 20s): one AAPL event at 12s -> sum = 10.0 (is_big=0).
        let rb = RecordBatch::try_new(
            Arc::clone(&us_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "AAPL"])),
                Arc::new(TimestampMicrosecondArray::from(vec![2_000_000, 7_000_000, 12_000_000])),
                Arc::new(Float64Array::from(vec![8.0, 12.0, 10.0])),
            ],
        )
        .unwrap();
        let feeds = [
            Feed::Data { table_id: 1, batch: &rb, weights: None, wm: 0 },
            Feed::Watermark(30_000_000),
        ];
        let (pq64, batches, _, l64) = run_dual(&topo, &feeds, 64, false);
        let (pq16k, _, _, l16k) = run_dual(&topo, &feeds, 16_384, false);
        assert_eq!(pq64, pq16k);
        assert_eq!(l64, l16k);

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 2, "2s and 7s must coalesce into single 10s microsecond window [0, 10_000_000)");
        let b = &batches[0];
        let ws_fn = b.column_by_name("ws_fn").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let ws_grp = b.column_by_name("ws_grp").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let is_big = b.column_by_name("is_big").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let we_str = b.column_by_name("we_str").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let totals = b.column_by_name("total").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(ws_fn.values().as_ref(), &[0, 10_000_000]);
        assert_eq!(ws_grp.values().as_ref(), &[0, 10_000_000]);
        assert_eq!(is_big.values().as_ref(), &[1, 0]);
        assert_eq!(we_str.value(0), "10000000");
        assert_eq!(we_str.value(1), "20000000");
        assert_eq!(totals.values().as_ref(), &[20.0, 10.0]);
    }

    #[test]
    fn k_p0_4_pk_dedup_and_stream_join_ttl_use_monotonic_ctx_watermark_bit_exact() {
        // 1) PkDeduplicateUpsert(state_ttl=100) at wm=1000 receiving unwatermarked (i64::MIN) and
        //    lagging (500) frames MUST keep inserted rows live (never self-evict!).
        let pk_cfg = PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec!["val".into()],
            weight_column: None,
            order_by_column: None,
            order_desc: true,
            state_ttl: Some(100),
        };
        let pk_topo = PipelineTopology {
            pipeline_id: 940,
            name: "pk_ttl_mono".into(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "pk_deduplicate_upsert".into(),
                contract: None,
                config_payload: serde_json::to_vec(&pk_cfg).unwrap(),
                wasm_module: None,
            }],
            edges: Vec::new(),
        };
        let pk_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Utf8View, false),
        ]));
        let mk_pk = |ids: &[i64], vals: &[&str]| {
            RecordBatch::try_new(
                Arc::clone(&pk_schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringViewArray::from(vals.to_vec())),
                ],
            )
            .unwrap()
        };
        let b_unwm = mk_pk(&[1, 2], &["a", "b"]);
        let b_lag = mk_pk(&[3], &["c"]);
        let b_dup = mk_pk(&[1, 2, 3], &["a", "b", "c"]);
        let b_after_evict = mk_pk(&[1], &["a"]);
        let pk_feeds = [
            Feed::Watermark(1_000),
            // Unwatermarked (i64::MIN) and lagging (500) frames at runtime wm=1000:
            Feed::Data { table_id: 1, batch: &b_unwm, weights: None, wm: i64::MIN },
            Feed::Data { table_id: 1, batch: &b_lag, weights: None, wm: 500 },
            // Duplicate arrival at wm=1050: MUST be filtered (all 3 rows stayed live, NOT self-evicted!)
            Feed::Data { table_id: 1, batch: &b_dup, weights: None, wm: 1_050 },
            // Watermark 1200 (cutoff=1100 >= 1050) evicts all keys; re-insert id=1 MUST emit (+1)!
            Feed::Watermark(1_200),
            Feed::Data { table_id: 1, batch: &b_after_evict, weights: None, wm: 1_200 },
        ];
        let (pq64, _, _, l64) = run_dual(&pk_topo, &pk_feeds, 64, false);
        let (pq16k, _, _, l16k) = run_dual(&pk_topo, &pk_feeds, 16_384, false);
        assert_eq!(pq64, pq16k, "PkDedup TTL monotonic clock must be bit-exact 64 == 16,384");
        assert_eq!(l64, l16k);
        assert_eq!(l64.source_rows, 7);
        assert_eq!(l64.filtered_rows, 3, "duplicates of unwatermarked+lagging rows must be filtered (not self-evicted)");
        assert_eq!(l64.sink_committed_rows, 4, "3 initial inserts + 1 post-TTL re-insert");

        // 2) StreamJoin(state_ttl=100) at wm=1000 receiving right rows with wm=i64::MIN and lagging wm=500:
        //    rows MUST stay live and match left rows at wm=1050!
        let sj_cfg = StreamJoinConfig {
            key_columns: vec!["k".into()],
            left_pk_columns: vec!["k".into()],
            right_pk_columns: vec!["rk".into()],
            left_column_names: vec!["k".into(), "lv".into()],
            left_column_types: vec!["Int64".into(), "Utf8View".into()],
            right_value_columns: vec!["rk".into(), "rv".into()],
            right_value_types: vec!["Int64".into(), "Utf8View".into()],
            output_prefix: "r_".into(),
            right_table_id: Some(2),
            side_column: None,
            right_side_value: None,
            bloom_bits_per_vnode: 1024,
            max_emit_rows_per_batch: 1_000_000,
            max_emit_bytes_per_batch: 64 * 1024 * 1024,
            join_type: StreamJoinType::Inner,
            state_ttl: Some(100),
        };
        let sj_topo = PipelineTopology {
            pipeline_id: 941,
            name: "sj_ttl_mono".into(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "stream_join".into(),
                contract: None,
                config_payload: serde_json::to_vec(&sj_cfg).unwrap(),
                wasm_module: None,
            }],
            edges: Vec::new(),
        };
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("rk", DataType::Int64, false),
            Field::new("rv", DataType::Utf8View, false),
        ]));
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("lv", DataType::Utf8View, false),
        ]));
        let r_unwm = RecordBatch::try_new(
            Arc::clone(&r_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![101])),
                Arc::new(StringViewArray::from(vec!["from_unwm"])),
            ],
        )
        .unwrap();
        let r_lag = RecordBatch::try_new(
            Arc::clone(&r_schema),
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(Int64Array::from(vec![201])),
                Arc::new(StringViewArray::from(vec!["from_lag"])),
            ],
        )
        .unwrap();
        let l_probe = RecordBatch::try_new(
            Arc::clone(&l_schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec!["L1", "L2"])),
            ],
        )
        .unwrap();
        let l_after_ttl = RecordBatch::try_new(
            Arc::clone(&l_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec!["L1_late"])),
            ],
        )
        .unwrap();
        let sj_feeds = [
            Feed::Watermark(1_000),
            Feed::Data { table_id: 2, batch: &r_unwm, weights: None, wm: i64::MIN },
            Feed::Data { table_id: 2, batch: &r_lag, weights: None, wm: 500 },
            Feed::Data { table_id: 1, batch: &l_probe, weights: None, wm: 1_050 },
            Feed::Watermark(1_200),
            Feed::Data { table_id: 1, batch: &l_after_ttl, weights: None, wm: 1_200 },
        ];
        let (spq64, sbatches, _, sl64) = run_dual(&sj_topo, &sj_feeds, 64, true);
        let (spq16k, _, _, sl16k) = run_dual(&sj_topo, &sj_feeds, 16_384, true);
        assert_eq!(spq64, spq16k, "StreamJoin TTL monotonic clock must be bit-exact 64 == 16,384");
        assert_eq!(sl64, sl16k);
        let matched_rows: usize = sbatches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(matched_rows, 2, "both unwatermarked and lagging right rows must survive until TTL cutoff");
    }
}
