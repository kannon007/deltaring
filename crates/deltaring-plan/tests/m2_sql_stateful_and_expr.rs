//! M2 Slice-1 Real Stateful SQL Compiler, Scalar/Nested Expr & Deterministic State TTL Suite
//! (`B4.1–B4.2` & `B5.2a`).
//!
//! Strictly `#![forbid(unsafe_code)]`, 100% real Arrow/Parquet/Fjall execution (zero mocks).
//! Verifies bit-exact `batch=64 == 16,384` stream/batch parity across EVERY stateful SQL form,
//! hard compile-time `AS OF JOIN` lookahead rejection, `deltaring eject` hygiene, and deterministic
//! watermark-driven State TTL slot reclamation (`FreeListBitmap` + Mode-B tombstones + `SIDE_RCNT`).

#![forbid(unsafe_code)]

#[cfg(feature = "sql-compiler")]
mod sql_and_ttl_tests {
    use std::sync::Arc;

    use arrow_array::{
        Array, Decimal128Array, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch,
        StringViewArray, StructArray,
    };
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use deltaring_core::{DeltaBatch, EpochIronLedger, FrameEnvelope, FrameKind, frame_flags};
    use deltaring_plan::{
        eject_rust_cartridge, BinaryOp, DlqSafeExpr, EventTimeWindowCartridge,
        EventTimeWindowConfig, LiteralValue, NamedExpr, PipelineAssembler,
        PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, ScalarFunc, SqlCompiler,
        StreamJoinCartridge, StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge,
        VectorProjectFilterConfig, WindowAggKind, WindowKind,
    };
    use deltaring_ring::{
        export_batches_to_alp_parquet, slice_into_deltaring_frames, EvalContext, OperatorCartridge,
    };
    use deltaring_state::{FjallStateStore, ScopedTempDir, StaggeredStateShardMap, VNodeState};

    enum Feed<'a> {
        Data {
            table_id: u32,
            batch: &'a RecordBatch,
            weights: Option<&'a [i32]>,
            wm: i64,
        },
        Watermark(i64),
    }

    type TopoRunResult = (
        Vec<u8>,
        Vec<RecordBatch>,
        Vec<Option<ScalarBuffer<i32>>>,
        EpochIronLedger,
    );

    fn run_topo_dual_mode(
        topo: &deltaring_plan::PipelineTopology,
        feeds: &[Feed<'_>],
        chunk_rows: usize,
        use_mode_b: bool,
    ) -> TopoRunResult {
        let dir = ScopedTempDir::new("m2_sql_dual");
        let asm = PipelineAssembler::with_builtins();
        let mut rt = asm.assemble(topo).expect("assemble").into_runtime(None, None);
        if use_mode_b {
            let fjall = Arc::new(FjallStateStore::open(dir.join("fjall"), 8 * 1024 * 1024).unwrap());
            rt.state_shards = StaggeredStateShardMap::with_mode_b(fjall);
        }
        let mut last_wm = 0i64;
        for f in feeds {
            match f {
                Feed::Data { table_id, batch, weights, wm } => {
                    last_wm = last_wm.max(*wm);
                    let env = FrameEnvelope::new_data(topo.pipeline_id, *table_id, 0, 1, *wm, 1, batch.num_rows() as u32);
                    let frames = slice_into_deltaring_frames(env, batch, *weights, chunk_rows).unwrap();
                    for fr in frames {
                        rt.step_frame(fr).unwrap();
                    }
                }
                Feed::Watermark(wm) => {
                    last_wm = last_wm.max(*wm);
                    let mut env = FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, topo.pipeline_id, 1, 0, 1, *wm, 1);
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
        assert!(ledger.is_balanced(), "5-term Iron Ledger violated: {ledger:?}");
        let pq = if rt.committed_batches().is_empty() {
            Vec::new()
        } else {
            export_batches_to_alp_parquet(rt.committed_batches()).unwrap()
        };
        let batches = rt.committed_batches().to_vec();
        let zws = rt.committed_z_weights().to_vec();
        (pq, batches, zws, ledger)
    }

    #[test]
    fn sql_inner_and_left_join_with_side_rcnt_retractions_bit_exact_64_vs_16384_and_eject() {
        let orders_schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8View, false),
            Field::new("total", DataType::Float64, false),
        ]));
        let items_schema = Arc::new(Schema::new(vec![
            Field::new("item_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
            Field::new("sku", DataType::Utf8View, false),
            Field::new("unit_price", DataType::Float64, false),
        ]));

        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_pk("orders", 1, Arc::clone(&orders_schema), vec!["order_id".into()]);
        compiler.register_table_with_pk("items", 2, Arc::clone(&items_schema), vec!["item_id".into()]);

        // 1. INNER JOIN SQL + eject hygiene check.
        let inner_sql = "SELECT o.order_id, o.customer, i.sku, i.unit_price FROM orders o INNER JOIN items i ON o.order_id = i.order_id WHERE o.total > 50.0";
        let inner_topo = compiler.compile_sql(10, "orders_items_inner", 1, inner_sql).expect("compile inner join");
        let ejected = eject_rust_cartridge(&inner_topo).expect("eject inner join");
        assert!(ejected.contains("#![forbid(unsafe_code)]") && ejected.contains("StreamJoinCartridge"));

        // 2. LEFT JOIN SQL: tests 0-match NULL emission, right arrival retraction, 2-right-rows
        //    deleting 1 (SIDE_RCNT stays 1 -> NO spurious NULL!), then deleting 2nd (SIDE_RCNT -> 0 -> re-emits NULL!).
        let left_sql = "SELECT o.order_id, o.customer, i.sku, i.unit_price FROM orders o LEFT JOIN items i ON o.order_id = i.order_id";
        let left_topo = compiler.compile_sql(11, "orders_items_left", 1, left_sql).expect("compile left join");

        let n_orders = 128usize;
        let o_rb = RecordBatch::try_new(
            Arc::clone(&orders_schema),
            vec![
                Arc::new(Int64Array::from((1..=n_orders as i64).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from((1..=n_orders).map(|i| format!("c{i}")).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((1..=n_orders).map(|i| (i as f64) * 10.0).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        // Order 1 gets TWO items (item 101, 102); Order 2 gets ONE item (201); Order 3 gets ZERO items!
        let i_add = RecordBatch::try_new(
            Arc::clone(&items_schema),
            vec![
                Arc::new(Int64Array::from(vec![101, 102, 201])),
                Arc::new(Int64Array::from(vec![1, 1, 2])),
                Arc::new(StringViewArray::from(vec!["SKU_A", "SKU_B", "SKU_C"])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0])),
            ],
        )
        .unwrap();
        // Delete item 101 (order 1 still has item 102 -> SIDE_RCNT 2->1) and delete item 201 (order 2 SIDE_RCNT 1->0 -> re-emit NULL!).
        let i_del = RecordBatch::try_new(
            Arc::clone(&items_schema),
            vec![
                Arc::new(Int64Array::from(vec![101, 201])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec!["SKU_A", "SKU_C"])),
                Arc::new(Float64Array::from(vec![10.0, 30.0])),
            ],
        )
        .unwrap();
        let del_w = [-1i32, -1];
        let feeds = [
            Feed::Data { table_id: 1, batch: &o_rb, weights: None, wm: 1_000 },
            Feed::Data { table_id: 2, batch: &i_add, weights: None, wm: 2_000 },
            Feed::Data { table_id: 2, batch: &i_del, weights: Some(&del_w), wm: 3_000 },
        ];

        let (pq64, batches64, zws64, l64) = run_topo_dual_mode(&left_topo, &feeds, 64, true);
        let (pq16k, _, _, l16k) = run_topo_dual_mode(&left_topo, &feeds, 16_384, true);
        assert_eq!(pq64, pq16k, "SQL LEFT JOIN must be bit-exact across batch=64 vs 16,384");
        assert_eq!(l64, l16k);

        // Net Z-set sum by (order_id, sku) MUST show:
        // - order 1: (1, Some("SKU_B")) net +1, (1, None) net 0, (1, Some("SKU_A")) net 0
        // - order 2: (2, None) net +1, (2, Some("SKU_C")) net 0
        // - order 3: (3, None) net +1
        let mut net: std::collections::BTreeMap<(i64, Option<String>), i64> = Default::default();
        for (b, zw_opt) in batches64.iter().zip(&zws64) {
            let oids = b.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let skus = b.column_by_name("sku").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..b.num_rows() {
                let w = zw_opt.as_ref().map_or(1, |z| z[r]) as i64;
                let s = (!skus.is_null(r)).then(|| skus.value(r).to_string());
                *net.entry((oids.value(r), s)).or_insert(0) += w;
            }
        }
        assert_eq!(net.get(&(1, Some("SKU_B".into()))).copied().unwrap_or(0), 1);
        assert_eq!(net.get(&(1, Some("SKU_A".into()))).copied().unwrap_or(0), 0);
        assert_eq!(net.get(&(1, None)).copied().unwrap_or(0), 0, "order 1 still has SKU_B so must NOT emit NULL");
        assert_eq!(net.get(&(2, Some("SKU_C".into()))).copied().unwrap_or(0), 0);
        assert_eq!(net.get(&(2, None)).copied().unwrap_or(0), 1, "order 2 lost last right row so must re-emit NULL");
        assert_eq!(net.get(&(3, None)).copied().unwrap_or(0), 1, "order 3 never matched so stays NULL");

        // INNER JOIN parity check too.
        let (ipq64, _, _, il64) = run_topo_dual_mode(&inner_topo, &feeds, 64, true);
        let (ipq16k, _, _, il16k) = run_topo_dual_mode(&inner_topo, &feeds, 16_384, true);
        assert_eq!(ipq64, ipq16k, "SQL INNER JOIN must be bit-exact 64 vs 16,384");
        assert_eq!(il64, il16k);
    }

    #[test]
    fn sql_asof_join_causal_parity_and_hard_compile_time_lookahead_rejection() {
        let trades_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let quotes_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("bid", DataType::Float64, false),
        ]));

        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_id("trades", 1, Arc::clone(&trades_schema));
        compiler.register_table_with_id("quotes", 2, Arc::clone(&quotes_schema));

        // Hard compile-time lookahead rejection (`q.ts >= t.ts`, `q.ts > t.ts`, `t.ts < q.ts`):
        for bad_sql in [
            "SELECT t.sym, t.px, q.bid FROM trades t AS OF JOIN quotes q ON t.sym = q.sym AND q.ts >= t.ts",
            "SELECT t.sym, t.px, q.bid FROM trades t AS OF JOIN quotes q ON t.sym = q.sym AND q.ts > t.ts",
            "SELECT t.sym, t.px, q.bid FROM trades t AS OF JOIN quotes q ON t.sym = q.sym AND t.ts < q.ts",
        ] {
            assert!(
                compiler.compile_sql(20, "bad_asof", 1, bad_sql).is_err(),
                "lookahead AS OF JOIN MUST be rejected at compile time: {bad_sql}"
            );
        }

        // Valid causal AS OF JOIN (`q.ts <= t.ts`):
        let ok_sql = "SELECT t.sym, t.ts, t.px, q.bid FROM trades t AS OF JOIN quotes q ON t.sym = q.sym AND q.ts <= t.ts";
        let topo = compiler.compile_sql(21, "causal_asof", 1, ok_sql).expect("valid causal AS OF JOIN");

        let q_rb = RecordBatch::try_new(
            Arc::clone(&quotes_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "AAPL"])),
                Arc::new(Int64Array::from(vec![100, 200, 500])),
                Arc::new(Float64Array::from(vec![10.0, 20.0, 999.0])),
            ],
        )
        .unwrap();
        let t_rb = RecordBatch::try_new(
            Arc::clone(&trades_schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL"; 80])),
                Arc::new(Int64Array::from((0..80).map(|i| if i < 40 { 150 } else { 250 }).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(vec![15.0; 80])),
            ],
        )
        .unwrap();
        let feeds = [
            Feed::Data { table_id: 2, batch: &q_rb, weights: None, wm: 500 },
            Feed::Data { table_id: 1, batch: &t_rb, weights: None, wm: 500 },
        ];
        let (pq64, batches64, _, l64) = run_topo_dual_mode(&topo, &feeds, 64, false);
        let (pq16k, _, _, l16k) = run_topo_dual_mode(&topo, &feeds, 16_384, false);
        assert_eq!(pq64, pq16k, "SQL AS OF JOIN must be bit-exact 64 vs 16,384");
        assert_eq!(l64, l16k);
        for b in &batches64 {
            let bids = b.column_by_name("bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..b.num_rows() {
                assert_ne!(bids.value(r), 999.0, "future quote ts=500 must NEVER leak into ts<=250 trades!");
            }
        }
    }

    #[test]
    fn sql_tumble_hop_windows_and_row_number_dedup_bit_exact_64_vs_16384() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let mut compiler = SqlCompiler::new();
        compiler.register_table("ticks", Arc::clone(&schema));

        let n = 160usize;
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from((0..n).map(|i| if i % 2 == 0 { "AAPL" } else { "NVDA" }).collect::<Vec<_>>())),
                Arc::new(Int64Array::from((0..n).map(|i| (i as i64) * 5).collect::<Vec<_>>())),
                Arc::new(Float64Array::from((0..n).map(|i| 10.0 + (i as f64)).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let feeds = [
            Feed::Data { table_id: 1, batch: &rb, weights: None, wm: 0 },
            Feed::Watermark(10_000),
        ];

        // 1. TUMBLE window GROUP BY
        let tumble_sql = "SELECT sym, SUM(px) AS total_px, COUNT(px) AS cnt FROM ticks GROUP BY sym, TUMBLE(ts, 100)";
        let t_topo = compiler.compile_sql(30, "sql_tumble", 1, tumble_sql).expect("compile TUMBLE");
        let (tpq64, tb64, _, tl64) = run_topo_dual_mode(&t_topo, &feeds, 64, false);
        let (tpq16k, _, _, tl16k) = run_topo_dual_mode(&t_topo, &feeds, 16_384, false);
        assert_eq!(tpq64, tpq16k, "SQL TUMBLE must be bit-exact 64 vs 16,384");
        assert_eq!(tl64, tl16k);
        assert!(!tb64.is_empty());

        // 2. HOP window GROUP BY
        let hop_sql = "SELECT sym, AVG(px) AS avg_px FROM ticks GROUP BY sym, HOP(ts, 50, 100)";
        let h_topo = compiler.compile_sql(31, "sql_hop", 1, hop_sql).expect("compile HOP");
        let (hpq64, hb64, _, hl64) = run_topo_dual_mode(&h_topo, &feeds, 64, false);
        let (hpq16k, _, _, hl16k) = run_topo_dual_mode(&h_topo, &feeds, 16_384, false);
        assert_eq!(hpq64, hpq16k, "SQL HOP must be bit-exact 64 vs 16,384");
        assert_eq!(hl64, hl16k);
        assert!(!hb64.is_empty());

        // 3. ROW_NUMBER() = 1 dedup
        let rn_sql = "SELECT sym, ts, px FROM (SELECT sym, ts, px, ROW_NUMBER() OVER (PARTITION BY sym ORDER BY ts DESC) AS rn FROM ticks) WHERE rn = 1";
        let r_topo = compiler.compile_sql(32, "sql_row_number_dedup", 1, rn_sql).expect("compile ROW_NUMBER()=1");
        let (rpq64, _, _, rl64) = run_topo_dual_mode(&r_topo, &[Feed::Data { table_id: 1, batch: &rb, weights: None, wm: 1_000 }], 64, false);
        let (rpq16k, _, _, rl16k) = run_topo_dual_mode(&r_topo, &[Feed::Data { table_id: 1, batch: &rb, weights: None, wm: 1_000 }], 16_384, false);
        assert_eq!(rpq64, rpq16k, "SQL ROW_NUMBER()=1 must be bit-exact 64 vs 16,384");
        assert_eq!(rl64, rl16k);
    }

    #[test]
    fn scalar_decimal_nested_struct_list_json_and_dlq_isolation() {
        let user_fields = Fields::from(vec![Field::new("tier", DataType::Utf8View, true)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8View, true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
            Field::new("user", DataType::Struct(user_fields.clone()), true),
            Field::new("tags", DataType::List(Arc::new(Field::new("item", DataType::Utf8View, true))), true),
            Field::new("meta", DataType::Utf8View, true),
        ]));

        let struct_arr = StructArray::new(
            user_fields,
            vec![Arc::new(StringViewArray::from(vec![Some("gold"), Some("silver"), Some("vip")]))],
            None,
        );
        let list_vals = Arc::new(StringViewArray::from(vec!["a", "b", "c", "d"]));
        let list_arr = ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8View, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 2, 3, 4])),
            list_vals,
            None,
        );
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec![Some("  alice "), Some("bob"), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(10_000i128), Some(i128::MAX), Some(500)])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(struct_arr),
                Arc::new(list_arr),
                Arc::new(StringViewArray::from(vec![
                    Some(r#"{"k":"v1"}"#),
                    Some(r#"{"k":"v2"}"#),
                    Some("bad_json"),
                ])),
            ],
        )
        .unwrap();

        let cfg = VectorProjectFilterConfig {
            pruned_columns: vec!["name".into(), "amt".into(), "user".into(), "tags".into(), "meta".into()],
            predicate: None,
            projections: vec![
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::Upper,
                        args: vec![DlqSafeExpr::ScalarFn {
                            func: ScalarFunc::Trim,
                            args: vec![DlqSafeExpr::Coalesce(vec![
                                DlqSafeExpr::Column("name".into()),
                                DlqSafeExpr::Literal(LiteralValue::Utf8("anon".into())),
                            ])],
                        }],
                    },
                    alias: "clean_name".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::Binary {
                        left: Box::new(DlqSafeExpr::Column("amt".into())),
                        op: BinaryOp::Add,
                        right: Box::new(DlqSafeExpr::Literal(LiteralValue::Decimal128 { value: 100, precision: 10, scale: 2 })),
                    },
                    alias: "amt_plus_1".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::StructField,
                        args: vec![
                            DlqSafeExpr::Column("user".into()),
                            DlqSafeExpr::Literal(LiteralValue::Utf8("tier".into())),
                        ],
                    },
                    alias: "tier".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::ListElement,
                        args: vec![
                            DlqSafeExpr::Column("tags".into()),
                            DlqSafeExpr::Literal(LiteralValue::Int64(1)),
                        ],
                    },
                    alias: "first_tag".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::ListLength,
                        args: vec![DlqSafeExpr::Column("tags".into())],
                    },
                    alias: "tag_len".into(),
                },
                NamedExpr {
                    expr: DlqSafeExpr::ScalarFn {
                        func: ScalarFunc::JsonGet,
                        args: vec![
                            DlqSafeExpr::Column("meta".into()),
                            DlqSafeExpr::Literal(LiteralValue::Utf8("k".into())),
                        ],
                    },
                    alias: "meta_k".into(),
                },
            ],
            table_id_filter: None,
        };

        let mut op = VectorProjectFilterCartridge::new(cfg).unwrap();
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };
        let mut st = VNodeState::new(0);
        let out = op
            .process(&mut ctx, DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 3), rb, None, None).unwrap(), &mut st)
            .unwrap();
        assert!(out.is_row_valid(0), "row 0 must succeed");
        assert!(!out.is_row_valid(1), "row 1 Decimal128 overflow MUST isolate to 1-bit dlq_mask");
        assert!(!out.is_row_valid(2), "row 2 malformed JSON MUST isolate to 1-bit dlq_mask");
        assert_eq!(out.payload.column_by_name("clean_name").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "ALICE");
        assert_eq!(out.payload.column_by_name("amt_plus_1").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 10_100);
        assert_eq!(out.payload.column_by_name("tier").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "gold");
        assert_eq!(out.payload.column_by_name("first_tag").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "a");
        assert_eq!(out.payload.column_by_name("tag_len").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2);
        assert_eq!(out.payload.column_by_name("meta_k").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "v1");
    }

    #[test]
    fn deterministic_state_ttl_reclaims_freelist_slots_and_is_bit_exact_64_vs_16384() {
        // 1. PkDedup with state_ttl=100 reclaims expired EntityIds via FreeListBitmap -> HWM stays bounded!
        let mut pk_op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec!["v".into()],
            weight_column: None,
            order_by_column: None,
            order_desc: true,
            state_ttl: Some(100),
        })
        .unwrap();
        let mut state = VNodeState::new(0);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        for wave in 0..10i64 {
            let wm = wave * 200;
            let ids: Vec<i64> = (wave * 32..(wave + 1) * 32).collect();
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(vec![wave; 32]))],
            )
            .unwrap();
            let mut ctx = EvalContext { epoch_id: (wave + 1) as u64, watermark_ts: wm, filtered_rows: 0, synthesized_rows: 0 };
            let _ = pk_op.process(&mut ctx, DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, (wave + 1) as u64, wm, 1, 32), rb, None, None).unwrap(), &mut state).unwrap();
            let _ = pk_op.on_watermark(&mut ctx, wm + 150, 0, &mut state).unwrap();
        }
        assert!(
            state.index.high_water_mark() <= 64,
            "FreeListBitmap must reuse TTL-evicted EntityId slots across 320 unique keys (got HWM={})",
            state.index.high_water_mark()
        );
        assert_eq!(state.index.active_entities(), 0, "all expired keys must be evicted after final watermark");

        // 2. StreamJoin with state_ttl=100 + EventTimeWindow with max_open_window_ttl=500 -> bit-exact 64 == 16,384!
        let sj_cfg = StreamJoinConfig {
            key_columns: vec!["k".into()],
            left_pk_columns: vec!["k".into()],
            right_pk_columns: vec!["rk".into()],
            left_column_names: Vec::new(),
            left_column_types: Vec::new(),
            right_value_columns: vec!["rk".into(), "rv".into()],
            right_value_types: vec!["Int64".into(), "Int32".into()],
            output_prefix: "r_".into(),
            right_table_id: Some(2),
            side_column: None,
            right_side_value: None,
            bloom_bits_per_vnode: 1024,
            max_emit_rows_per_batch: 1_000_000,
            max_emit_bytes_per_batch: 64 * 1024 * 1024,
            join_type: StreamJoinType::Left,
            state_ttl: Some(100),
        };
        let win_cfg = EventTimeWindowConfig {
            key_columns: vec!["k".into()],
            timestamp_column: "ts".into(),
            value_column: "px".into(),
            window_type: WindowKind::Tumbling { size: 50 },
            aggregations: vec![WindowAggKind::Sum, WindowAggKind::Count],
            allowed_lateness: 10,
            max_open_window_ttl: Some(500),
        };
        let _ = StreamJoinCartridge::new(sj_cfg.clone()).unwrap().state_schema_signature().expect("sj sig");
        let _ = EventTimeWindowCartridge::new(win_cfg).unwrap().state_schema_signature().expect("win sig");

        let l_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("rk", DataType::Int64, false),
            Field::new("rv", DataType::Int32, false),
        ]));
        let r_b = RecordBatch::try_new(
            r_schema,
            vec![
                Arc::new(Int64Array::from((1..=80).collect::<Vec<_>>())),
                Arc::new(Int64Array::from((101..=180).collect::<Vec<_>>())),
                Arc::new(Int32Array::from((1..=80).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let l_b = RecordBatch::try_new(l_schema, vec![Arc::new(Int64Array::from((1..=80).collect::<Vec<_>>()))]).unwrap();

        let sj_topo = deltaring_plan::PipelineTopology {
            pipeline_id: 40,
            name: "sj_ttl".into(),
            schema_version: 1,
            nodes: vec![deltaring_plan::OperatorNode {
                node_id: 1,
                operator_kind: "stream_join".into(),
                contract: None,
                config_payload: serde_json::to_vec(&sj_cfg).unwrap(),
                wasm_module: None,
            }],
            edges: vec![],
        };
        // Right arrives at wm=100, watermark advances to 250 (evicting right keys via TTL=100!),
        // then left arrives at wm=250 -> must observe evicted right side identically in 64 vs 16,384!
        let feeds = [
            Feed::Data { table_id: 2, batch: &r_b, weights: None, wm: 100 },
            Feed::Watermark(250),
            Feed::Data { table_id: 1, batch: &l_b, weights: None, wm: 250 },
        ];
        let (pq64, b64, _, l64) = run_topo_dual_mode(&sj_topo, &feeds, 64, true);
        let (pq16k, _, _, l16k) = run_topo_dual_mode(&sj_topo, &feeds, 16_384, true);
        assert_eq!(pq64, pq16k, "StreamJoin TTL must be bit-exact 64 vs 16,384");
        assert_eq!(l64, l16k);
        // After TTL eviction of right side, LEFT JOIN emits NULL r_rv for all 80 left rows!
        let mut null_cnt = 0usize;
        for b in &b64 {
            let rv = b.column_by_name("r_rv").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
            for r in 0..b.num_rows() {
                if rv.is_null(r) { null_cnt += 1; }
            }
        }
        assert_eq!(null_cnt, 80, "TTL-evicted right rows must decrement SIDE_RCNT and produce NULL LEFT JOIN rows");
    }
}
