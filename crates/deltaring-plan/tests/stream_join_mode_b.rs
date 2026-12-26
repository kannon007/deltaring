use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::proto::{OperatorNode, PipelineTopology};
use deltaring_plan::{eject_rust_cartridge, StreamJoinCartridge, StreamJoinConfig};
use deltaring_ring::{DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{FjallStateStore, ScopedTempDir, StaggeredStateShardMap, StateStore, VNodeState};

struct CountingStateStore {
    inner: Arc<dyn StateStore>,
    prefix_scans: Arc<AtomicUsize>,
}

impl CountingStateStore {
    fn new(inner: Arc<dyn StateStore>) -> (Self, Arc<AtomicUsize>) {
        let scans = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner,
                prefix_scans: Arc::clone(&scans),
            },
            scans,
        )
    }
}

impl StateStore for CountingStateStore {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.inner.get(vnode, slot, key)
    }

    fn multi_get(
        &self,
        vnode: u16,
        slot: u16,
        keys: &[&[u8]],
        out: &mut Vec<Option<Vec<u8>>>,
    ) -> Result<(), CoreError> {
        self.inner.multi_get(vnode, slot, keys, out)
    }

    fn prefix_scan(
        &self,
        vnode: u16,
        slot: u16,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> {
        self.prefix_scans.fetch_add(1, Ordering::Relaxed);
        self.inner.prefix_scan(vnode, slot, prefix)
    }

    fn write_batch(
        &self,
        vnode: u16,
        slot: u16,
        mutations: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError> {
        self.inner.write_batch(vnode, slot, mutations)
    }

    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError> {
        self.inner.commit_epoch(epoch_id)
    }

    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.inner.rollback_uncommitted()
    }

    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError> {
        self.inner.recover_to_epoch(target_epoch)
    }

    fn committed_epoch(&self) -> Result<u64, CoreError> {
        self.inner.committed_epoch()
    }

    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.inner.evict_cold_cache()
    }
}

fn make_separate_config() -> StreamJoinConfig {
    StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["item_id".into(), "sku".into(), "qty".into(), "unit_price".into()],
        right_value_types: Vec::new(),
        output_prefix: "right_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    }
}

fn make_unified_config() -> StreamJoinConfig {
    StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["item_id".into(), "sku".into(), "qty".into(), "unit_price".into()],
        right_value_types: Vec::new(),
        output_prefix: "right_".into(),
        right_table_id: None,
        side_column: Some("side".into()),
        right_side_value: Some("R".into()),
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    }
}

fn build_orders_batch(
    order_ids: Vec<Option<&str>>,
    customers: Vec<Option<&str>>,
    totals: Vec<f64>,
    weights: Vec<i32>,
    epoch_id: u64,
) -> DeltaBatch {
    let n = order_ids.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Utf8View, true),
        Field::new("customer", DataType::Utf8View, true),
        Field::new("order_total", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(order_ids)),
            Arc::new(StringViewArray::from(customers)),
            Arc::new(Float64Array::from(totals)),
        ],
    )
    .expect("orders batch");
    let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 1_000, 1, n as u32);
    DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(weights))).expect("qbatch")
}

fn build_items_batch(
    order_ids: Vec<Option<&str>>,
    item_ids: Vec<Option<i64>>,
    skus: Vec<Option<&str>>,
    qtys: Vec<i64>,
    prices: Vec<f64>,
    weights: Vec<i32>,
    epoch_id: u64,
) -> DeltaBatch {
    let n = order_ids.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Utf8View, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("sku", DataType::Utf8View, true),
        Field::new("qty", DataType::Int64, false),
        Field::new("unit_price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(order_ids)),
            Arc::new(Int64Array::from(item_ids)),
            Arc::new(StringViewArray::from(skus)),
            Arc::new(Int64Array::from(qtys)),
            Arc::new(Float64Array::from(prices)),
        ],
    )
    .expect("items batch");
    let env = FrameEnvelope::new_data(1, 2, 0, epoch_id, 1_000, 1, n as u32);
    DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(weights))).expect("qbatch")
}

fn make_epoch_barrier(epoch_id: u64) -> DeltaBatch {
    let env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 0, 0, epoch_id, 2_000, 1);
    DeltaBatch::new_control(env, Arc::new(Schema::empty()))
}

#[test]
fn prefix_bloom_blocks_absent_keys_and_survives_fjall_reopen_with_zero_false_negatives() {
    let dir = ScopedTempDir::new("sj_bloom_reopen");
    let saved_meta;

    // Phase 1: insert 200 orders (Left), then probe 200 completely absent line-item keys (Right).
    {
        let fjall = Arc::new(FjallStateStore::open(&dir, 4 * 1024 * 1024).expect("open fjall"));
        let (counting, scans) = CountingStateStore::new(fjall.clone());
        let store: Arc<dyn StateStore> = Arc::new(counting);

        let mut state = VNodeState::new(0).with_mode_b(Arc::clone(&store));
        let mut op = StreamJoinCartridge::new(make_separate_config()).expect("op");
        let mut ctx = EvalContext {
            epoch_id: 1,
            watermark_ts: 1_000,
            filtered_rows: 0,
            synthesized_rows: 0,
        };

        let order_keys: Vec<String> = (0..200).map(|i| format!("ORD-{i:04}")).collect();
        let orders_batch = build_orders_batch(
            order_keys.iter().map(|s| Some(s.as_str())).collect(),
            vec![Some("alice"); 200],
            vec![100.0; 200],
            vec![1; 200],
            1,
        );
        let out_l = op.process(&mut ctx, orders_batch, &mut state).expect("left");
        assert_eq!(out_l.num_rows(), 0);
        // Right bloom is completely empty -> ZERO prefix_scans on Left insert!
        assert_eq!(scans.load(Ordering::Relaxed), 0);

        // Probe 100 absent order keys from Right side: Bloom must block almost all (16,384 bits / 200 keys -> FP < 0.001%)
        let absent_keys: Vec<String> = (10_000..10_100).map(|i| format!("MISSING-{i:05}")).collect();
        let absent_items = build_items_batch(
            absent_keys.iter().map(|s| Some(s.as_str())).collect(),
            (0..100).map(Some).collect(),
            vec![Some("SKU-X"); 100],
            vec![1; 100],
            vec![9.5; 100],
            vec![1; 100],
            1,
        );
        let out_absent = op.process(&mut ctx, absent_items, &mut state).expect("absent");
        assert_eq!(out_absent.num_rows(), 0);
        assert!(
            scans.load(Ordering::Relaxed) <= 2,
            "PrefixBloomFilter must block absent keys from prefix_scan, got {} scans",
            scans.load(Ordering::Relaxed)
        );

        store.commit_epoch(1).expect("commit epoch 1");
        let frozen = state.freeze_vnode();
        saved_meta = frozen.meta_blobs;
    }

    // Phase 2: reopen Fjall from disk, restore meta_blobs (Blooms + schemas), and probe all 200 inserted orders!
    {
        let fjall = Arc::new(FjallStateStore::open(&dir, 4 * 1024 * 1024).expect("reopen fjall"));
        assert_eq!(fjall.committed_epoch().expect("epoch"), 1);

        let mut restored_state = VNodeState::new(0).with_mode_b(fjall);
        for (k, v) in saved_meta {
            restored_state.set_meta_blob(&k, v);
        }

        let mut op = StreamJoinCartridge::new(make_separate_config()).expect("op");
        let mut ctx = EvalContext {
            epoch_id: 2,
            watermark_ts: 2_000,
            filtered_rows: 0,
            synthesized_rows: 0,
        };

        let order_keys: Vec<String> = (0..200).map(|i| format!("ORD-{i:04}")).collect();
        let matching_items = build_items_batch(
            order_keys.iter().map(|s| Some(s.as_str())).collect(),
            (1_000..1_200).map(Some).collect(),
            vec![Some("SKU-HIT"); 200],
            vec![3; 200],
            vec![42.0; 200],
            vec![1; 200],
            2,
        );
        let out = op
            .process(&mut ctx, matching_items, &mut restored_state)
            .expect("post-reopen probe");
        assert_eq!(
            out.num_rows(),
            200,
            "reopened FjallStateStore + meta_blobs must have 0 false negatives"
        );
    }
}

#[test]
fn one_to_many_orders_items_separate_tables_batch64_vs_16384_bit_exact_on_fjall() {
    // Build a rich event stream of (table_id=1 Orders, table_id=2 LineItems) with:
    // - 1-to-many (3 items per order), updates (-1/+1), deletes (-1), and Left & Right NULL-key DLQ rows
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();

    for ord in 0..80i64 {
        let oid = format!("O-{ord:04}");
        left_rows.push((Some(oid.clone()), Some(format!("cust_{}", ord % 10)), 100.0 + ord as f64, 1));
        if ord % 20 == 0 {
            // Left NULL-key DLQ row
            left_rows.push((None, Some("bad_cust".into()), 0.0, 1));
        }
        for k in 0..3i64 {
            let item_id = ord * 10 + k;
            right_rows.push((Some(oid.clone()), Some(item_id), Some(format!("SKU-{k}")), k + 1, 10.5, 1));
        }
        // Update item 0 (-1 old, +1 new) and delete item 2 (-1)
        if ord % 4 == 0 {
            right_rows.push((Some(oid.clone()), Some(ord * 10), Some("SKU-0".into()), 1, 10.5, -1));
            right_rows.push((Some(oid.clone()), Some(ord * 10), Some("SKU-0-UPD".into()), 5, 12.0, 1));
            right_rows.push((Some(oid.clone()), Some(ord * 10 + 2), Some("SKU-2".into()), 3, 10.5, -1));
        }
        if ord % 25 == 0 {
            // Right NULL-key DLQ row
            right_rows.push((None, Some(999_000 + ord), Some("BAD-SKU".into()), 1, 1.0, 1));
        }
    }

    let run_with_chunk = |chunk_size: usize, tag: &str| -> (Vec<u8>, usize, u64) {
        let dir = ScopedTempDir::new(&format!("sj_{tag}"));
        let fjall = Arc::new(FjallStateStore::open(&dir, 4 * 1024 * 1024).expect("open fjall"));
        let mut rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(StreamJoinCartridge::new(make_separate_config()).expect("op"))],
            Some("right_unit_price".into()),
        );
        rt.state_shards = StaggeredStateShardMap::with_mode_b(fjall.clone());

        // Feed Left chunks, then Right chunks (chunk_size = 64 vs 16,384)
        for chunk in left_rows.chunks(chunk_size) {
            let qb = build_orders_batch(
                chunk.iter().map(|r| r.0.as_deref()).collect(),
                chunk.iter().map(|r| r.1.as_deref()).collect(),
                chunk.iter().map(|r| r.2).collect(),
                chunk.iter().map(|r| r.3).collect(),
                1,
            );
            rt.step_frame(qb).expect("step left");
        }
        for chunk in right_rows.chunks(chunk_size) {
            let qb = build_items_batch(
                chunk.iter().map(|r| r.0.as_deref()).collect(),
                chunk.iter().map(|r| r.1).collect(),
                chunk.iter().map(|r| r.2.as_deref()).collect(),
                chunk.iter().map(|r| r.3).collect(),
                chunk.iter().map(|r| r.4).collect(),
                chunk.iter().map(|r| r.5).collect(),
                1,
            );
            rt.step_frame(qb).expect("step right");
        }

        rt.step_frame(make_epoch_barrier(1)).expect("epoch barrier");

        assert_eq!(fjall.committed_epoch().expect("committed"), 1);
        assert_eq!(rt.sealed_ledgers().len(), 1);
        rt.sealed_ledgers()[0].verify().expect("iron ledger balanced");
        let committed_rows = rt.sealed_ledgers()[0].sink_committed_rows;
        let dlq_rows: usize = rt.aux_dlq_batches().iter().map(|b| b.num_rows()).sum();
        let parquet = rt.export_committed_parquet().expect("parquet");
        (parquet, dlq_rows, committed_rows)
    };

    let (pq_64, dlq_64, rows_64) = run_with_chunk(64, "sep_64");
    let (pq_16k, dlq_16k, rows_16k) = run_with_chunk(16_384, "sep_16k");

    assert_eq!(pq_64, pq_16k, "batch=64 vs batch=16,384 Parquet must be 100% byte-identical");
    assert_eq!(dlq_64, dlq_16k);
    assert_eq!(dlq_64, 8, "4 left NULL-key + 4 right NULL-key DLQ rows");
    assert_eq!(rows_64, rows_16k);
    assert!(rows_64 > 240, "expected 1-to-many + update/delete emitted rows, got {rows_64}");
}

#[test]
fn unified_side_column_interleaved_batch64_vs_16384_bit_exact_on_fjall() {
    // Interleaved Left & Right rows in one unified schema (testing symmetric probing in BOTH directions!)
    #[derive(Clone)]
    struct Row {
        side: &'static str,
        order_id: Option<String>,
        customer: Option<String>,
        item_id: Option<i64>,
        sku: Option<String>,
        qty: i64,
        price: f64,
        w: i32,
    }

    let mut rows = Vec::new();
    for i in 0..60i64 {
        let oid = format!("U-{i:04}");
        // Even orders: Right arrives BEFORE Left; Odd orders: Left arrives BEFORE Right
        if i % 2 == 0 {
            rows.push(Row { side: "R", order_id: Some(oid.clone()), customer: None, item_id: Some(i * 10), sku: Some("A".into()), qty: 2, price: 5.0, w: 1 });
            rows.push(Row { side: "R", order_id: Some(oid.clone()), customer: None, item_id: Some(i * 10 + 1), sku: Some("B".into()), qty: 4, price: 7.5, w: 1 });
            rows.push(Row { side: "L", order_id: Some(oid.clone()), customer: Some("C1".into()), item_id: None, sku: None, qty: 0, price: 0.0, w: 1 });
        } else {
            rows.push(Row { side: "L", order_id: Some(oid.clone()), customer: Some("C2".into()), item_id: None, sku: None, qty: 0, price: 0.0, w: 1 });
            rows.push(Row { side: "R", order_id: Some(oid.clone()), customer: None, item_id: Some(i * 10), sku: Some("C".into()), qty: 1, price: 9.0, w: 1 });
            // Retract the order (-1)
            rows.push(Row { side: "L", order_id: Some(oid.clone()), customer: Some("C2".into()), item_id: None, sku: None, qty: 0, price: 0.0, w: -1 });
        }
        if i % 30 == 0 {
            rows.push(Row { side: "L", order_id: None, customer: Some("DLQ".into()), item_id: None, sku: None, qty: 0, price: 0.0, w: 1 });
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("side", DataType::Utf8View, true),
        Field::new("order_id", DataType::Utf8View, true),
        Field::new("customer", DataType::Utf8View, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("sku", DataType::Utf8View, true),
        Field::new("qty", DataType::Int64, false),
        Field::new("unit_price", DataType::Float64, false),
    ]));

    let run = |chunk_size: usize, tag: &str| -> (Vec<u8>, usize) {
        let dir = ScopedTempDir::new(&format!("sj_{tag}"));
        let fjall = Arc::new(FjallStateStore::open(&dir, 4 * 1024 * 1024).expect("fjall"));
        let mut rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(StreamJoinCartridge::new(make_unified_config()).expect("op"))],
            None,
        );
        rt.state_shards = StaggeredStateShardMap::with_mode_b(fjall.clone());

        for chunk in rows.chunks(chunk_size) {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringViewArray::from(chunk.iter().map(|r| Some(r.side)).collect::<Vec<_>>())),
                    Arc::new(StringViewArray::from(chunk.iter().map(|r| r.order_id.as_deref()).collect::<Vec<_>>())),
                    Arc::new(StringViewArray::from(chunk.iter().map(|r| r.customer.as_deref()).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(chunk.iter().map(|r| r.item_id).collect::<Vec<_>>())),
                    Arc::new(StringViewArray::from(chunk.iter().map(|r| r.sku.as_deref()).collect::<Vec<_>>())),
                    Arc::new(Int64Array::from(chunk.iter().map(|r| r.qty).collect::<Vec<_>>())),
                    Arc::new(Float64Array::from(chunk.iter().map(|r| r.price).collect::<Vec<_>>())),
                ],
            )
            .expect("unified batch");
            let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, chunk.len() as u32);
            let weights = ScalarBuffer::from(chunk.iter().map(|r| r.w).collect::<Vec<_>>());
            let qb = DeltaBatch::try_new(env, rb, None, Some(weights)).expect("qb");
            rt.step_frame(qb).expect("step");
        }
        rt.step_frame(make_epoch_barrier(1)).expect("barrier");
        rt.sealed_ledgers()[0].verify().expect("ledger");
        assert_eq!(fjall.committed_epoch().expect("epoch"), 1);

        let dlq_rows: usize = rt.aux_dlq_batches().iter().map(|b| b.num_rows()).sum();
        let pq = rt.export_committed_parquet().expect("parquet");
        (pq, dlq_rows)
    };

    let (pq_64, dlq_64) = run(64, "uni_64");
    let (pq_16k, dlq_16k) = run(16_384, "uni_16k");
    assert_eq!(pq_64, pq_16k);
    assert_eq!(dlq_64, dlq_16k);
    assert_eq!(dlq_64, 2);
}

#[test]
fn eject_supports_stream_join_aliases_and_rejects_prefix_collision() {
    let cfg_json = serde_json::to_vec(&make_separate_config()).expect("json");
    for kind in ["stream_join", "wide_stream_join"] {
        let topo = PipelineTopology {
            pipeline_id: 42,
            name: format!("test_{kind}"),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: kind.into(),
                contract: None,
                config_payload: cfg_json.clone(),
                wasm_module: None,
            }],
            edges: vec![],
        };
        let src = eject_rust_cartridge(&topo).expect("eject");
        assert!(src.contains("#![forbid(unsafe_code)]"));
        assert!(src.contains("StreamJoinCartridge"));
        assert!(!src.contains("read_columns: &[],"));
        assert!(!src.contains("write_columns: &[],"));
    }

    // Verify SchemaConflict when left already contains `right_qty`:
    let mut op = StreamJoinCartridge::new(make_separate_config()).expect("op");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 1_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let colliding_left_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Utf8View, false),
        Field::new("right_qty", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(
        colliding_left_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["O1"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .expect("rb");
    let qb_l = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), rb, None, None)
        .expect("qb_l");
    op.process(&mut ctx, qb_l, &mut state).expect("left alone ok");

    let qb_r = build_items_batch(vec![Some("O1")], vec![Some(1)], vec![Some("S")], vec![2], vec![3.0], vec![1], 1);
    let err = op.process(&mut ctx, qb_r, &mut state).expect_err("collision must error");
    assert!(matches!(err, CoreError::SchemaConflict { .. }));
}

#[test]
fn right_schema_evolution_decodes_older_right_rows_without_uniform_fast_path_corruption() {
    let mut op = StreamJoinCartridge::new(make_separate_config()).expect("op");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 1_000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };

    // 1. Insert right-side row under schema v1 where `qty` is Int32 (4 bytes in arrow-row).
    let v1_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Utf8View, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("sku", DataType::Utf8View, true),
        Field::new("qty", DataType::Int32, false),
        Field::new("unit_price", DataType::Float64, false),
    ]));
    let v1_rb = RecordBatch::try_new(
        v1_schema,
        vec![
            Arc::new(StringViewArray::from(vec![Some("O-OLD")])),
            Arc::new(Int64Array::from(vec![Some(101)])),
            Arc::new(StringViewArray::from(vec![Some("SKU-V1")])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(Float64Array::from(vec![19.5])),
        ],
    )
    .expect("v1_rb");
    let qb_r_v1 = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 2, 0, 1, 1_000, 1, 1),
        v1_rb,
        None,
        Some(ScalarBuffer::from(vec![1i32])),
    )
    .expect("qb_r_v1");
    op.process(&mut ctx, qb_r_v1, &mut state).expect("right v1");

    // 2. Evolve right-side schema to v2 where `qty` is Int64 (8 bytes in arrow-row).
    let qb_r_v2 = build_items_batch(
        vec![Some("O-NEW")],
        vec![Some(202)],
        vec![Some("SKU-V2")],
        vec![99],
        vec![42.25],
        vec![1],
        1,
    );
    op.process(&mut ctx, qb_r_v2, &mut state).expect("right v2");

    // 3. Probe from Left matching ONLY "O-OLD" (entire emitted right run carries v1 schema_id).
    let qb_l = build_orders_batch(
        vec![Some("O-OLD")],
        vec![Some("alice")],
        vec![136.5],
        vec![1],
        1,
    );
    let out = op.process(&mut ctx, qb_l, &mut state).expect("join old right after evolution");
    assert_eq!(out.num_rows(), 1);
    let qty_col = out
        .payload
        .column_by_name("right_qty")
        .expect("right_qty")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array");
    assert_eq!(qty_col.value(0), 7);
    let price_col = out
        .payload
        .column_by_name("right_unit_price")
        .expect("right_unit_price")
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("Float64Array");
    assert!((price_col.value(0) - 19.5).abs() < 1e-12);
}

#[test]
fn right_value_types_validation_and_pre_right_deterministic_schema() {
    // 1. Legacy JSON without `right_value_types` still deserializes cleanly.
    let legacy_json = br#"{"key_columns":["order_id"],"left_pk_columns":["order_id"],"right_pk_columns":["item_id"],"right_value_columns":["item_id","unit_price"],"right_table_id":2}"#;
    let legacy_cfg: StreamJoinConfig = serde_json::from_slice(legacy_json).expect("legacy json");
    assert!(legacy_cfg.right_value_types.is_empty());

    // 2. Length mismatch & unknown canonical Arrow type name must be rejected.
    let mut bad_len = make_separate_config();
    bad_len.right_value_types = vec!["Int64".into()];
    assert!(StreamJoinCartridge::new(bad_len).is_err());

    let mut bad_ty = make_separate_config();
    bad_ty.right_value_types = vec!["Int64".into(), "Utf8View".into(), "Int64".into(), "Decimal128".into()];
    assert!(StreamJoinCartridge::new(bad_ty).is_err());

    // 3. All 7 canonical Arrow type names are accepted.
    let all_seven = StreamJoinConfig {
        key_columns: vec!["k".into()],
        left_pk_columns: vec!["k".into()],
        right_pk_columns: vec!["rk".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["c1".into(), "c2".into(), "c3".into(), "c4".into(), "c5".into(), "c6".into(), "c7".into()],
        right_value_types: vec!["Boolean".into(), "Int32".into(), "Int64".into(), "Float32".into(), "Float64".into(), "Utf8View".into(), "BinaryView".into()],
        output_prefix: "r_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1_024,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    };
    assert!(StreamJoinCartridge::new(all_seven).is_ok());

    // 4. Pre-right Left batch emits full (left + prefixed_right) schema on 0-row & DLQ output.
    let mut cfg = make_separate_config();
    cfg.right_value_types = vec!["Int64".into(), "Utf8View".into(), "Int64".into(), "Float64".into()];
    let mut op = StreamJoinCartridge::new(cfg).expect("op");
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };

    let pre_right_orders = build_orders_batch(
        vec![Some("O-PRE"), None],
        vec![Some("alice"), Some("bad")],
        vec![50.0, 0.0],
        vec![1, 1],
        1,
    );
    let out = op.process(&mut ctx, pre_right_orders, &mut state).expect("pre-right left");
    assert_eq!(out.num_rows(), 1, "only DLQ row emitted pre-right");
    let out_schema = out.payload.schema();
    let names: Vec<&str> = out_schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec!["order_id", "customer", "order_total", "right_item_id", "right_sku", "right_qty", "right_unit_price"]
    );
    assert_eq!(out.payload.schema().field_with_name("right_unit_price").unwrap().data_type(), &DataType::Float64);
    assert_eq!(out.payload.schema().field_with_name("right_sku").unwrap().data_type(), &DataType::Utf8View);
}

#[test]
fn hot_cache_reuses_handles_and_invalidates_on_restored_vnode_state() {
    let mut op = StreamJoinCartridge::new(make_separate_config()).expect("op");
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };

    // Populate state_a on vnode 0 with order "O-1" and item "O-1" -> matches.
    let mut state_a = VNodeState::new(0);
    let o1 = build_orders_batch(vec![Some("O-1")], vec![Some("alice")], vec![10.0], vec![1], 1);
    op.process(&mut ctx, o1, &mut state_a).expect("o1");
    let gen_after_first = state_a.get_scalar_i64("__sj_gen").expect("__sj_gen set");
    assert!(gen_after_first >= 2);

    // Repeat identical key/schema update: bloom bit already set & schema unchanged -> __sj_gen stable!
    let o1_again = build_orders_batch(vec![Some("O-1")], vec![Some("alice")], vec![12.0], vec![1], 1);
    op.process(&mut ctx, o1_again, &mut state_a).expect("o1 again");
    assert_eq!(state_a.get_scalar_i64("__sj_gen"), Some(gen_after_first));

    // Now invoke the SAME `op` on a fresh/rolled-back state_b with the SAME vnode_id=0.
    // Hot cache must detect generation mismatch and reload empty Blooms from state_b!
    let mut state_b = VNodeState::new(0);
    let item_for_o1 = build_items_batch(vec![Some("O-1")], vec![Some(1)], vec![Some("S")], vec![1], vec![5.0], vec![1], 1);
    let out_b = op.process(&mut ctx, item_for_o1, &mut state_b).expect("item on fresh state_b");
    assert_eq!(out_b.num_rows(), 0, "must not leak state_a bloom/data into fresh state_b");
}

#[test]
fn real_fjall_stream_join_paginated_scan_and_emit_budget_cap() {
    let tmp = deltaring_state::ScopedTempDir::new("real_sj_budget");
    let fjall = Arc::new(
        deltaring_state::FjallStateStore::open(tmp.path().join("fjall"), 8 * 1024 * 1024).unwrap(),
    );

    // Seed 300 right-side items sharing one hot join key ("HOT") (> 1 scan page of 256 items) on real Fjall.
    let mut cfg = make_separate_config();
    cfg.max_emit_rows_per_batch = 500;
    let mut op = StreamJoinCartridge::new(cfg).unwrap();
    let mut state = VNodeState::new(0).with_mode_b(Arc::clone(&fjall) as Arc<dyn StateStore>);
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1_000, filtered_rows: 0, synthesized_rows: 0 };

    let order_ids: Vec<Option<&str>> = vec![Some("HOT"); 300];
    let item_ids: Vec<Option<i64>> = (1..=300).map(Some).collect();
    let skus: Vec<Option<&str>> = vec![Some("SKU"); 300];
    let qtys: Vec<i64> = vec![1; 300];
    let prices: Vec<f64> = vec![9.5; 300];
    let r_batch = build_items_batch(order_ids, item_ids, skus, qtys, prices, vec![1; 300], 1);
    op.process(&mut ctx, r_batch, &mut state).unwrap();
    fjall.commit_epoch(1).unwrap();

    // 1. Probing with 1 left row spans multiple 256-item Fjall pages cleanly and emits exact 300 rows!
    let l1 = build_orders_batch(vec![Some("HOT")], vec![Some("alice")], vec![100.0], vec![1], 2);
    let out = op.process(&mut ctx, l1, &mut state).unwrap();
    assert_eq!(out.num_rows(), 300, "paginated scan across >256 real Fjall keys must emit all 300 matches");

    // 2. Tightening max_emit_rows_per_batch below fan-out returns a clean budget Err (zero OOM!).
    let mut capped_cfg = make_separate_config();
    capped_cfg.max_emit_rows_per_batch = 50;
    let mut capped_op = StreamJoinCartridge::new(capped_cfg).unwrap();
    let l2 = build_orders_batch(vec![Some("HOT")], vec![Some("bob")], vec![200.0], vec![1], 3);
    let err = capped_op
        .process(&mut ctx, l2, &mut state)
        .expect_err("fan-out 300 > cap 50 must fail cleanly");
    assert!(err.to_string().contains("output budget exceeded"), "unexpected error: {err}");
}
