use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, Float64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    AutoSkewCombiner, CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime,
    EvalContext, FugueMigrationCoordinator, HeavyHitterDetector, OperatorCartridge,
    SchemaEvolutionAligner, SkewCombinerConfig, VNodePartitionRouter,
};
use deltaring_state::{
    EntityKeyRef, FjallStateStore, MemStateStore, ScopedTempDir, StateStore, VNodeState,
    TOTAL_VNODES,
};

fn trade_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn make_trade_batch(
    vnode_id: u16,
    epoch_id: u64,
    watermark_ts: i64,
    symbols: Vec<Option<&str>>,
    prices: Vec<f64>,
    volumes: Vec<f64>,
    weights: Option<Vec<i32>>,
) -> DeltaBatch {
    let schema = trade_schema();
    let payload = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(symbols)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(volumes)),
        ],
    )
    .expect("valid trade batch");
    let env = FrameEnvelope::new_data(1, 1, vnode_id, epoch_id, watermark_ts, 1, payload.num_rows() as u32);
    DeltaBatch::try_new(env, payload, None, weights.map(ScalarBuffer::from)).expect("deltaring batch")
}

fn make_control(kind: FrameKind, vnode_id: u16, epoch_id: u64, watermark_ts: i64) -> DeltaBatch {
    let env = FrameEnvelope::new_control(kind, 1, 1, vnode_id, epoch_id, watermark_ts, 1);
    DeltaBatch::try_new(env, RecordBatch::new_empty(trade_schema()), None, None).expect("control")
}

/// Associative stateful Z-set sum/count operator (`is_associative = true`) for skew tests.
#[derive(Default)]
struct AssociativeZSumCartridge {
    eids_scratch: Vec<u32>,
}

impl OperatorCartridge for AssociativeZSumCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "associative_z_sum",
            read_columns: &["symbol", "volume"],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() == 0 {
            return Ok(batch);
        }
        let symbols = batch.col_str_view("symbol")?;
        let volumes = batch.col_f64_or_dlq("volume")?;
        state.index.resolve_str_views(&symbols, &mut self.eids_scratch);
        let mut sum_v = state.take_f64_col("sum_v");
        let mut net_cnt = state.take_i64_col("net_cnt");
        for (row, &eid) in self.eids_scratch.iter().enumerate() {
            if !batch.is_row_valid(row) {
                continue;
            }
            let w = batch.z_weight(row);
            sum_v.write(eid, sum_v.get(eid) + f64::from(w) * volumes.value(row));
            net_cnt.write(eid, net_cnt.get(eid) + i64::from(w));
        }
        state.put_f64_col("sum_v", sum_v);
        state.put_i64_col("net_cnt", net_cnt);
        Ok(batch)
    }
}

/// Mode-B stateful volume accumulator (slot 1) paired with Mode-A `CausalVwapCartridge` (slot 0).
struct ModeBVolumeAccumulator {
    fail_on_symbol: Option<String>,
}

impl OperatorCartridge for ModeBVolumeAccumulator {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "mode_b_vol_acc",
            read_columns: &["symbol", "volume"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() == 0 {
            return Ok(batch);
        }
        let symbols = batch.col_str_view("symbol")?;
        let volumes = batch.col_f64_or_dlq("volume")?;
        let store = state.ensure_mode_b();
        let mut delta_by_key: std::collections::BTreeMap<Vec<u8>, f64> = std::collections::BTreeMap::new();
        for r in 0..batch.num_rows() {
            if !batch.is_row_valid(r) {
                continue;
            }
            let sym = if symbols.is_null(r) { "__NULL__" } else { symbols.value(r) };
            if self.fail_on_symbol.as_deref() == Some(sym) {
                return Err(CoreError::StateStore(format!("injected Mode-B failure on {sym}")));
            }
            let w = f64::from(batch.z_weight(r));
            *delta_by_key.entry(sym.as_bytes().to_vec()).or_insert(0.0) += w * volumes.value(r);
        }
        let mut encoded: Vec<(Vec<u8>, [u8; 8])> = Vec::with_capacity(delta_by_key.len());
        for (k, dv) in delta_by_key {
            let prev = store
                .get(state.vnode_id, state.slot_id, &k)?
                .map(|b| f64::from_le_bytes(b.try_into().expect("8-byte f64")))
                .unwrap_or(0.0);
            encoded.push((k, (prev + dv).to_le_bytes()));
        }
        let mutations: Vec<(&[u8], Option<&[u8]>)> =
            encoded.iter().map(|(k, v)| (k.as_slice(), Some(v.as_slice()))).collect();
        store.write_batch(state.vnode_id, state.slot_id, &mutations)?;
        Ok(batch)
    }
}

#[test]
fn skew_combiner_storm_activates_bypasses_and_preserves_iron_ledger() {
    let cfg = SkewCombinerConfig {
        key_columns: vec!["symbol".into()],
        max_slots: 16,
        activate_ratio: 0.30,
        deactivate_ratio: 0.15,
        window_rows: 256,
    };
    let mut combined_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(AssociativeZSumCartridge::default())],
        Some("volume".into()),
    )
    .with_skew_combiner(AutoSkewCombiner::try_new(cfg).expect("combiner"));

    let mut baseline_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(AssociativeZSumCartridge::default())],
        Some("volume".into()),
    );

    let cold_syms: Vec<String> = (0..25).map(|i| format!("SYM_{i:02}")).collect();
    let mut frames = Vec::new();

    // Phase 1: 45% hot-key ("BTC") storm across 4 batches (256 rows each) -> triggers activation & consolidation.
    for b in 0..4u64 {
        let mut syms = Vec::with_capacity(256);
        let mut prices = Vec::with_capacity(256);
        let mut vols = Vec::with_capacity(256);
        let mut weights = Vec::with_capacity(256);
        for i in 0..256usize {
            if i % 20 < 9 {
                syms.push(Some("BTC"));
                prices.push(100.0);
                vols.push(2.5);
                weights.push(1);
            } else {
                syms.push(Some(cold_syms[i % cold_syms.len()].as_str()));
                prices.push(50.0);
                vols.push(1.0);
                weights.push(1);
            }
        }
        frames.push(make_trade_batch(7, 1, 1_000 + b as i64 * 10, syms, prices, vols, Some(weights)));
    }
    frames.push(make_control(FrameKind::EpochBarrier, 7, 1, 1_100));

    // Phase 2: 5% uniform distribution across 20 keys (4 batches of 256) -> auto-deactivates combiner.
    for b in 0..4u64 {
        let mut syms = Vec::with_capacity(256);
        let mut prices = Vec::with_capacity(256);
        let mut vols = Vec::with_capacity(256);
        let mut weights = Vec::with_capacity(256);
        for i in 0..256usize {
            syms.push(Some(cold_syms[i % 20].as_str()));
            prices.push(50.0);
            vols.push(1.5);
            weights.push(1);
        }
        frames.push(make_trade_batch(7, 2, 2_000 + b as i64 * 10, syms, prices, vols, Some(weights)));
    }
    frames.push(make_control(FrameKind::EpochBarrier, 7, 2, 2_100));

    // Phase 3: Mixed +1/-1 retractions, SQL NULL vs "" key, and dirty NaN row routed to Aux DLQ.
    let mixed = make_trade_batch(
        7,
        3,
        3_000,
        vec![Some("BTC"), Some("BTC"), None, Some(""), Some("ETH")],
        vec![100.0, 100.0, 10.0, 10.0, 20.0],
        vec![2.5, 2.5, 4.0, 6.0, f64::NAN],
        Some(vec![1, -1, 1, 1, 1]),
    );
    frames.push(mixed);
    frames.push(make_control(FrameKind::EpochBarrier, 7, 3, 3_100));

    for frame in frames {
        combined_rt.step_frame(frame.clone()).expect("combined step");
        baseline_rt.step_frame(frame).expect("baseline step");
    }

    let combiner = combined_rt.skew_combiner().expect("combiner attached");
    assert!(combiner.activations >= 1, "expected heavy-hitter activation during 45% storm");
    assert!(combiner.combined_batches > 0, "expected associative Z-set consolidation");
    assert!(combiner.rows_eliminated > 0, "expected duplicate hot rows eliminated");
    assert!(!combiner.active, "expected auto-deactivation after dropping to 5% uniform traffic");
    assert!(combiner.bypasses > 0, "expected bypasses once deactivated");

    // 100% Epoch Iron Ledger conservation & numeric checksum parity across all 3 epochs:
    assert_eq!(combined_rt.sealed_ledgers().len(), 3);
    for (c_led, b_led) in combined_rt.sealed_ledgers().iter().zip(baseline_rt.sealed_ledgers()) {
        c_led.verify().expect("combined iron ledger conservation");
        b_led.verify().expect("baseline iron ledger conservation");
        assert_eq!(c_led.source_rows, b_led.source_rows);
        assert_eq!(c_led.aux_dlq_rows, b_led.aux_dlq_rows);
        assert_eq!(c_led.numeric_checksum, b_led.numeric_checksum);
    }

    // Bit-exact Mode-A state parity for every key (including NULL and "" separation):
    let c_st = combined_rt.state_shards.shard(7).expect("combined shard");
    let b_st = baseline_rt.state_shards.shard(7).expect("baseline shard");
    assert_eq!(c_st.index.active_entities(), b_st.index.active_entities());
    let find_null = |st: &VNodeState| {
        (0..st.index.high_water_mark()).find(|&eid| matches!(st.index.entity_key(eid), Some(EntityKeyRef::Null)))
    };
    for key in [Some(b"BTC".as_slice()), Some(b"".as_slice()), None, Some(b"SYM_00".as_slice())] {
        let c_eid = match key {
            Some(k) => c_st.index.lookup_bytes(k),
            None => find_null(c_st),
        }
        .expect("combined eid");
        let b_eid = match key {
            Some(k) => b_st.index.lookup_bytes(k),
            None => find_null(b_st),
        }
        .expect("baseline eid");
        assert_eq!(
            c_st.get_f64_col("sum_v").unwrap().get(c_eid).to_bits(),
            b_st.get_f64_col("sum_v").unwrap().get(b_eid).to_bits()
        );
        assert_eq!(
            c_st.get_i64_col("net_cnt").unwrap().get(c_eid),
            b_st.get_i64_col("net_cnt").unwrap().get(b_eid)
        );
    }
}

#[test]
fn skew_combiner_bypasses_non_associative_vwap_and_validates_config() {
    assert!(HeavyHitterDetector::new(0, 0.30, 0.15, 64).is_err());
    assert!(HeavyHitterDetector::new(16, 0.30, 0.15, 0).is_err());
    assert!(HeavyHitterDetector::new(16, 0.30, 0.0, 64).is_err());
    assert!(HeavyHitterDetector::new(16, 0.20, 0.25, 64).is_err());
    assert!(HeavyHitterDetector::new(16, 1.5, 0.15, 64).is_err());
    assert!(HeavyHitterDetector::new(16, f64::NAN, 0.15, 64).is_err());

    // NULL vs "" must never conflate inside HeavyHitterDetector:
    let mut det = HeavyHitterDetector::new(4, 0.60, 0.30, 10).expect("valid detector");
    for _ in 0..5 {
        det.observe_key(None);
        det.observe_key(Some(b""));
    }
    assert!(!det.is_active(), "5 NULL + 5 empty strings = 50% each, must NOT merge to 100%");

    // Non-associative CausalVwapCartridge MUST bypass consolidation even when detector activates:
    let cfg = SkewCombinerConfig {
        key_columns: vec!["symbol".into()],
        max_slots: 16,
        activate_ratio: 0.30,
        deactivate_ratio: 0.15,
        window_rows: 128,
    };
    let mut combined_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    )
    .with_skew_combiner(AutoSkewCombiner::try_new(cfg).expect("combiner"));
    let mut baseline_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );

    for b in 0..3u64 {
        let syms: Vec<Option<&str>> = (0..128).map(|i| if i % 2 == 0 { Some("BTC") } else { Some("ETH") }).collect();
        let prices = vec![100.0 + b as f64; 128];
        let vols = vec![2.0; 128];
        let weights = vec![1; 128];
        let f = make_trade_batch(3, 1, 100 + b as i64, syms, prices, vols, Some(weights));
        combined_rt.step_frame(f.clone()).expect("combined");
        baseline_rt.step_frame(f).expect("baseline");
    }
    let bar = make_control(FrameKind::EpochBarrier, 3, 1, 200);
    combined_rt.step_frame(bar.clone()).expect("combined bar");
    baseline_rt.step_frame(bar).expect("baseline bar");

    let combiner = combined_rt.skew_combiner().expect("combiner");
    assert!(combiner.active, "detector should activate on 50% BTC");
    assert_eq!(combiner.combined_batches, 0, "non-associative VWAP must never consolidate");
    assert_eq!(combiner.rows_eliminated, 0);
    assert_eq!(combiner.bypasses, 3);
    assert_eq!(
        combined_rt.export_committed_parquet().expect("c parquet"),
        baseline_rt.export_committed_parquet().expect("b parquet")
    );
}

#[test]
fn fugue_two_node_live_migration_16_epochs_bit_exact_and_sub_ms_cutover() {
    let dir0 = ScopedTempDir::new("p4m1_node0");
    let dir1 = ScopedTempDir::new("p4m1_node1");
    let dir_base = ScopedTempDir::new("p4m1_baseline");

    let store0: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir0.path(), 16 * 1024 * 1024).expect("fjall 0"));
    let store1: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir1.path(), 16 * 1024 * 1024).expect("fjall 1"));
    let store_base: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir_base.path(), 16 * 1024 * 1024).expect("fjall base"));

    let make_rt = |store: Arc<dyn StateStore>| {
        DeterministicRingRuntime::new(
            Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
            vec![
                Box::new(CausalVwapCartridge::new()),
                Box::new(ModeBVolumeAccumulator { fail_on_symbol: None }),
            ],
            Some("vwap_factor".into()),
        )
        .with_mode_b(store)
    };

    let mut rt0 = make_rt(Arc::clone(&store0));
    let mut rt1 = make_rt(Arc::clone(&store1)).with_skew_combiner(AutoSkewCombiner::for_key_column("symbol"));
    let mut baseline_rt = make_rt(Arc::clone(&store_base));

    // Initial routing: vnode 5 -> node 0, vnode 6 -> node 0, vnode 17 -> node 1.
    let mut router = VNodePartitionRouter::single_node(0);
    router.reassign(17, 1);
    assert_eq!(router.node_of(5), 0);
    assert_eq!(router.node_of(6), 0);
    assert_eq!(router.node_of(17), 1);

    let dispatch = |frame: DeltaBatch,
                        rt0: &mut DeterministicRingRuntime,
                        rt1: &mut DeterministicRingRuntime,
                        base: &mut DeterministicRingRuntime,
                        router: &VNodePartitionRouter| {
        base.step_frame(frame.clone()).expect("baseline step");
        match router.node_of(frame.envelope.vnode_id) {
            0 => rt0.step_frame(frame).expect("rt0 step"),
            1 => rt1.step_frame(frame).expect("rt1 step"),
            other => panic!("unexpected node {other}"),
        }
    };

    let mut cutover_us = 0u128;

    for epoch in 1..=16u64 {
        let base_ts = (epoch as i64) * 1000;
        // Advance vnode 17 on node 1 to a HIGHER watermark so catchup must isolate target_rt's watermark!
        let f17 = make_trade_batch(
            17, epoch, base_ts + 900,
            vec![Some("SOL"), Some("SOL")],
            vec![150.0 + epoch as f64, 151.0 + epoch as f64],
            vec![5.0, 3.0],
            None,
        );
        dispatch(f17, &mut rt0, &mut rt1, &mut baseline_rt, &router);

        let f6 = make_trade_batch(
            6, epoch, base_ts + 100,
            vec![Some("ETH"), Some("AAPL")],
            vec![3000.0 + epoch as f64, 200.0 + epoch as f64],
            vec![2.0, 4.0],
            None,
        );
        dispatch(f6, &mut rt0, &mut rt1, &mut baseline_rt, &router);

        let f5_a = make_trade_batch(
            5, epoch, base_ts + 200,
            vec![Some("BTC"), Some("NVDA")],
            vec![90_000.0 + epoch as f64 * 10.0, 120.0 + epoch as f64],
            vec![1.5, 10.0],
            None,
        );
        dispatch(f5_a, &mut rt0, &mut rt1, &mut baseline_rt, &router);

        if epoch == 6 {
            // Phase 1: begin_precopy on node 0 for vnode 5 -> node 1
            let pkg = FugueMigrationCoordinator::begin_precopy(&mut rt0, 5, 1, router.route_epoch())
                .expect("phase 1 precopy");

            // Live frames arrive DURING pre-copy window!
            let f5_tail_1 = make_trade_batch(
                5, epoch, base_ts + 350,
                vec![Some("BTC"), Some("BTC")],
                vec![91_500.0, 91_600.0],
                vec![2.0, 3.0],
                None,
            );
            let f5_tail_2 = make_trade_batch(
                5, epoch, base_ts + 450,
                vec![Some("NVDA"), Some("TSLA")],
                vec![130.0, 250.0],
                vec![4.0, 6.0],
                None,
            );
            dispatch(f5_tail_1, &mut rt0, &mut rt1, &mut baseline_rt, &router);
            dispatch(f5_tail_2, &mut rt0, &mut rt1, &mut baseline_rt, &router);

            // Phase 2: Sub-ms barrier cutover on node 0 (zero Parquet/fsync on cutover path)
            let barrier = make_control(FrameKind::VNodeMigration, 5, epoch, base_ts + 500);
            let t0 = Instant::now();
            let tail_delta = FugueMigrationCoordinator::cutover_on_barrier(&mut rt0, &mut router, 5, 1, barrier)
                .expect("phase 2 cutover");
            cutover_us = t0.elapsed().as_micros();
            assert_eq!(tail_delta.entries.len(), 2, "expected 2 live frames captured in pre-copy tail");
            assert_eq!(router.node_of(5), 1, "router must atomically flip vnode 5 to node 1");

            // Phase 3: Install & catchup on node 1 (must NOT pollute rt1.skew_combiner!)
            let pre_bypasses = rt1.skew_combiner().unwrap().bypasses;
            let pre_win = rt1.skew_combiner().unwrap().detector().window_observed();
            FugueMigrationCoordinator::install_and_catchup(&mut rt1, &pkg, &tail_delta)
                .expect("phase 3 install & catchup");
            assert_eq!(rt1.skew_combiner().unwrap().bypasses, pre_bypasses);
            assert_eq!(rt1.skew_combiner().unwrap().detector().window_observed(), pre_win);

            // Verify source node 0 retired vnode 5 completely (Mode A + Mode B)
            assert!(rt0.state_shards.shard(5).is_none());
            assert!(store0.prefix_scan(5, 1, b"").expect("scan").is_empty());
        }

        // Post-migration live frame in same epoch (epoch 6) and all subsequent epochs (7..=16)
        let f5_b = make_trade_batch(
            5, epoch, base_ts + 600,
            vec![Some("BTC"), Some("TSLA")],
            vec![90_500.0 + epoch as f64 * 5.0, 240.0 + epoch as f64],
            vec![2.5, 1.5],
            None,
        );
        dispatch(f5_b, &mut rt0, &mut rt1, &mut baseline_rt, &router);

        // Seal epoch barrier on both nodes and baseline:
        let bar0 = make_control(FrameKind::EpochBarrier, 0, epoch, base_ts + 950);
        rt0.step_frame(bar0.clone()).expect("rt0 barrier");
        rt1.step_frame(bar0.clone()).expect("rt1 barrier");
        baseline_rt.step_frame(bar0).expect("baseline barrier");
    }

    #[cfg(not(debug_assertions))]
    let cutover_limit_us = 1_000u128;
    #[cfg(debug_assertions)]
    let cutover_limit_us = 50_000u128;
    assert!(
        cutover_us < cutover_limit_us,
        "Fugue cutover pause must be < {cutover_limit_us} us, observed {cutover_us} us"
    );

    // 1. Verify per-epoch merged Iron Ledgers & numeric checksums match baseline 100%:
    assert_eq!(baseline_rt.sealed_ledgers().len(), 16);
    for e in 0..16 {
        let l0 = &rt0.sealed_ledgers()[e];
        let l1 = &rt1.sealed_ledgers()[e];
        let lb = &baseline_rt.sealed_ledgers()[e];
        l0.verify().expect("rt0 ledger");
        l1.verify().expect("rt1 ledger");
        lb.verify().expect("base ledger");
        assert_eq!(l0.source_rows + l1.source_rows, lb.source_rows);
        assert_eq!(l0.sink_committed_rows + l1.sink_committed_rows, lb.sink_committed_rows);
        assert_eq!(l0.filtered_rows + l1.filtered_rows, lb.filtered_rows);
        assert_eq!(l0.aux_dlq_rows + l1.aux_dlq_rows, lb.aux_dlq_rows);
        assert_eq!(l0.numeric_checksum + l1.numeric_checksum, lb.numeric_checksum, "epoch {} checksum drift", e + 1);
    }

    // 2. Verify Mode-A & Mode-B state is 100% byte-for-byte identical vs un-migrated baseline:
    let assert_vnode_exact = |vid: u16, owner_rt: &DeterministicRingRuntime, owner_store: &Arc<dyn StateStore>| {
        let m_st = owner_rt.state_shards.shard(vid).expect("migrated shard");
        let b_st = baseline_rt.state_shards.shard(vid).expect("baseline shard");
        assert_eq!(m_st.index.active_entities(), b_st.index.active_entities());
        for sym in ["BTC", "NVDA", "TSLA", "ETH", "AAPL", "SOL"] {
            assert_eq!(m_st.index.lookup_bytes(sym.as_bytes()), b_st.index.lookup_bytes(sym.as_bytes()));
            if let Some(eid) = m_st.index.lookup_bytes(sym.as_bytes()) {
                assert_eq!(
                    m_st.get_f64_col("sum_pv").unwrap().get(eid).to_bits(),
                    b_st.get_f64_col("sum_pv").unwrap().get(eid).to_bits()
                );
                assert_eq!(
                    m_st.get_f64_col("sum_v").unwrap().get(eid).to_bits(),
                    b_st.get_f64_col("sum_v").unwrap().get(eid).to_bits()
                );
            }
        }
        let m_kv = owner_store.prefix_scan(vid, 1, b"").expect("owner mode-b scan");
        let b_kv = store_base.prefix_scan(vid, 1, b"").expect("base mode-b scan");
        assert_eq!(m_kv, b_kv, "Mode-B KV mismatch for vnode {vid}");
    };
    assert_vnode_exact(5, &rt1, &store1);
    assert_vnode_exact(6, &rt0, &store0);
    assert_vnode_exact(17, &rt1, &store1);

    // 3. Verify total committed Parquet rows match baseline identically:
    let cluster_rows: usize = rt0.committed_batches().iter().chain(rt1.committed_batches()).map(|b| b.num_rows()).sum();
    let base_rows: usize = baseline_rt.committed_batches().iter().map(|b| b.num_rows()).sum();
    assert_eq!(cluster_rows, base_rows);
    assert!(!rt0.export_committed_parquet().expect("rt0 parquet").is_empty());
    assert!(!rt1.export_committed_parquet().expect("rt1 parquet").is_empty());
}

#[test]
fn fugue_router_atomic_guards_and_sibling_safe_rollback() {
    assert!(VNodePartitionRouter::uniform(0).is_err());
    let mut router = VNodePartitionRouter::uniform(4).expect("4-node router");
    assert_eq!(router.route_epoch(), 0);
    let total_assigned: usize = (0..4u16).map(|n| router.vnodes_for_node(n).len()).sum();
    assert_eq!(total_assigned, TOTAL_VNODES);
    assert_eq!(router.reassign(42, 3), 1);
    assert_eq!(router.node_of(42), 3);
    assert_eq!(router.route_epoch(), 1);

    // Build source and target runtimes with MemStateStore; target injects failure on "POISON":
    let store_src: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let store_dst: Arc<dyn StateStore> = Arc::new(MemStateStore::new());

    let mut src_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(ModeBVolumeAccumulator { fail_on_symbol: None })],
        None,
    )
    .with_mode_b(Arc::clone(&store_src));

    let mut dst_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(ModeBVolumeAccumulator { fail_on_symbol: Some("POISON".into()) })],
        None,
    )
    .with_mode_b(Arc::clone(&store_dst));

    // Seed sibling vnode 17 on dst_rt (healthy sibling that must survive rollback!):
    dst_rt
        .step_frame(make_trade_batch(17, 1, 5000, vec![Some("SOL")], vec![100.0], vec![9.0], None))
        .expect("seed sibling 17");

    // Seed Mode-B-only vnode 5 on src_rt (no Mode-A columns, Mode-B slot 0):
    src_rt
        .step_frame(make_trade_batch(5, 1, 1000, vec![Some("BTC")], vec![90_000.0], vec![3.0], None))
        .expect("seed vnode 5");

    // VNode 5 is initially owned by node 1 (`5 % 4 == 1`); migrate it to target_node = 2:
    assert_eq!(router.node_of(5), 1);
    let pkg = FugueMigrationCoordinator::begin_precopy(&mut src_rt, 5, 2, router.route_epoch())
        .expect("precopy vnode 5");
    // Duplicate begin_precopy must be rejected:
    assert!(FugueMigrationCoordinator::begin_precopy(&mut src_rt, 5, 2, router.route_epoch()).is_err());

    // Live frame with "POISON" arrives during pre-copy (succeeds on src_rt, will fail on dst_rt):
    src_rt
        .step_frame(make_trade_batch(5, 1, 1200, vec![Some("POISON")], vec![1.0], vec![1.0], None))
        .expect("src accepts poison");

    // Guard rejections on cutover_on_barrier must NOT flip router or drop migrating_tails:
    let wrong_kind = make_control(FrameKind::EpochBarrier, 5, 1, 1300);
    assert!(FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 5, 2, wrong_kind).is_err());
    let wrong_vid = make_control(FrameKind::VNodeMigration, 6, 1, 1300);
    assert!(FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 5, 2, wrong_vid).is_err());
    let wrong_target = make_control(FrameKind::VNodeMigration, 5, 1, 1300);
    assert!(FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 5, 3, wrong_target).is_err());
    // Self-migration (target_node == current router owner) must be rejected:
    let cur_owner = router.node_of(5);
    let self_bar = make_control(FrameKind::VNodeMigration, 5, 1, 1300);
    assert!(FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 5, cur_owner, self_bar).is_err());
    assert_eq!(router.route_epoch(), 1, "failed cutover guards must not mutate router");

    // Valid cutover succeeds:
    let valid_bar = make_control(FrameKind::VNodeMigration, 5, 1, 1300);
    let tail = FugueMigrationCoordinator::cutover_on_barrier(&mut src_rt, &mut router, 5, 2, valid_bar)
        .expect("valid cutover");
    assert_eq!(router.node_of(5), 2);

    // Mismatched route_epoch between package and tail_delta must be rejected before touching target:
    let mut bad_tail = tail.clone();
    bad_tail.route_epoch = pkg.route_epoch + 99;
    assert!(FugueMigrationCoordinator::install_and_catchup(&mut dst_rt, &pkg, &bad_tail).is_err());
    assert!(!dst_rt.is_tainted());
    assert!(!dst_rt.state_shards.has_unsealed_dirty_groups());

    // Phase 3 fails on "POISON" during tail replay -> must roll back cleanly WITHOUT tainting dst_rt!
    let err = FugueMigrationCoordinator::install_and_catchup(&mut dst_rt, &pkg, &tail);
    assert!(err.is_err(), "expected injected tail replay failure");
    assert!(!dst_rt.is_tainted(), "failed install_and_catchup must NOT taint target runtime");
    assert!(dst_rt.state_shards.shard(5).is_none(), "rolled-back Mode-A shard must be removed");
    assert!(store_dst.prefix_scan(5, 0, b"").expect("scan").is_empty(), "rolled-back Mode-B keys must be absent");
    assert_eq!(dst_rt.watermark_ts(), 5000, "target watermark must be restored on rollback");

    // Healthy sibling vnode 17 on dst_rt must continue executing cleanly:
    dst_rt
        .step_frame(make_trade_batch(17, 1, 5100, vec![Some("SOL")], vec![101.0], vec![1.0], None))
        .expect("sibling 17 still healthy after rollback");
    let sol_bytes = store_dst.get(17, 0, b"SOL").expect("get").expect("SOL present");
    let sol_vol = f64::from_le_bytes(sol_bytes.try_into().expect("8 bytes"));
    assert_eq!(sol_vol.to_bits(), 10.0f64.to_bits());
}

#[test]
fn fugue_migration_staggered_checkpoint_crash_recovery_bit_exact() {
    let dir0 = ScopedTempDir::new("p4m1_ckpt_fjall0");
    let dir1 = ScopedTempDir::new("p4m1_ckpt_fjall1");
    let ckpt0_dir = ScopedTempDir::new("p4m1_ckpt_dir0");
    let ckpt1_dir = ScopedTempDir::new("p4m1_ckpt_dir1");

    let make_rt = |store: Arc<dyn StateStore>| {
        DeterministicRingRuntime::new(
            Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
            vec![
                Box::new(CausalVwapCartridge::new()),
                Box::new(ModeBVolumeAccumulator { fail_on_symbol: None }),
            ],
            Some("vwap_factor".into()),
        )
        .with_mode_b(store)
    };

    let mut router = VNodePartitionRouter::single_node(0);
    router.reassign(17, 1);

    let mut node0_log: Vec<(u64, DeltaBatch)> = Vec::new();
    let mut node1_log: Vec<(u64, DeltaBatch)> = Vec::new();
    let (pre_crash_sum_pv, pre_crash_sum_v, pre_crash_mode_b);

    {
        let store0: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir0.path(), 16 * 1024 * 1024).expect("fjall0"));
        let store1: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir1.path(), 16 * 1024 * 1024).expect("fjall1"));
        let mut rt0 = make_rt(Arc::clone(&store0));
        let mut rt1 = make_rt(Arc::clone(&store1));
        let mut ckpt0 = CheckpointCoordinator::new(ckpt0_dir.path(), 1);
        let mut ckpt1 = CheckpointCoordinator::new(ckpt1_dir.path(), 2);

        // Epoch 1: seed vnode 5 & 6 on node 0, vnode 17 on node 1; commit epoch 1 (rotates group 0).
        let f5_e1 = make_trade_batch(5, 1, 100, vec![Some("BTC"), Some("NVDA")], vec![90_000.0, 120.0], vec![2.0, 5.0], None);
        let f6_e1 = make_trade_batch(6, 1, 110, vec![Some("ETH")], vec![3_000.0], vec![4.0], None);
        let f17_e1 = make_trade_batch(17, 1, 120, vec![Some("SOL")], vec![150.0], vec![6.0], None);
        rt0.step_frame(f5_e1.clone()).expect("rt0 f5 e1");
        rt0.step_frame(f6_e1.clone()).expect("rt0 f6 e1");
        rt1.step_frame(f17_e1.clone()).expect("rt1 f17 e1");
        node0_log.push((1, f5_e1));
        node0_log.push((1, f6_e1));
        node1_log.push((1, f17_e1));

        let bar1 = make_control(FrameKind::EpochBarrier, 0, 1, 200);
        rt0.step_frame(bar1.clone()).expect("rt0 bar1");
        rt1.step_frame(bar1).expect("rt1 bar1");
        ckpt0.commit_epoch(&mut rt0, 1, b"c0_e1".to_vec()).expect("ckpt0 e1");
        ckpt1.commit_epoch(&mut rt1, 1, b"c1_e1".to_vec()).expect("ckpt1 e1");

        // Epoch 2: migrate vnode 5 (group 5 != rotated group 1) from node 0 -> node 1.
        let f5_e2a = make_trade_batch(5, 2, 300, vec![Some("BTC")], vec![91_000.0], vec![3.0], None);
        rt0.step_frame(f5_e2a.clone()).expect("rt0 f5 e2a");
        node0_log.push((2, f5_e2a));

        let pkg = FugueMigrationCoordinator::begin_precopy(&mut rt0, 5, 1, router.route_epoch()).expect("precopy");
        assert!(rt0.has_inflight_migrations());
        let err_inflight = ckpt0.commit_epoch(&mut rt0, 2, b"bad".to_vec()).unwrap_err();
        assert!(err_inflight.to_string().contains("in flight"), "unexpected err: {err_inflight}");

        let f5_tail = make_trade_batch(5, 2, 350, vec![Some("BTC"), Some("TSLA")], vec![92_000.0, 250.0], vec![1.0, 2.0], None);
        rt0.step_frame(f5_tail.clone()).expect("rt0 f5 tail");
        node0_log.push((2, f5_tail));

        let mig_bar = make_control(FrameKind::VNodeMigration, 5, 2, 400);
        let tail = FugueMigrationCoordinator::cutover_on_barrier(&mut rt0, &mut router, 5, 1, mig_bar).expect("cutover");
        assert!(rt0.state_shards.has_unsealed_dirty_groups());
        let err_dirty_src = ckpt0.commit_epoch(&mut rt0, 2, b"bad".to_vec()).unwrap_err();
        assert!(err_dirty_src.to_string().contains("unsealed"), "unexpected err: {err_dirty_src}");

        FugueMigrationCoordinator::install_and_catchup(&mut rt1, &pkg, &tail).expect("install");
        assert!(rt1.state_shards.has_unsealed_dirty_groups());
        let err_dirty_dst = ckpt1.commit_epoch(&mut rt1, 2, b"bad".to_vec()).unwrap_err();
        assert!(err_dirty_dst.to_string().contains("unsealed"), "unexpected err: {err_dirty_dst}");

        let f5_e2b = make_trade_batch(5, 2, 450, vec![Some("BTC")], vec![93_000.0], vec![2.0], None);
        rt1.step_frame(f5_e2b.clone()).expect("rt1 f5 e2b");
        node1_log.push((2, f5_e2b));

        // EpochBarrier(2) seals rotated group 1 AND dirty group 5 on both nodes!
        let bar2 = make_control(FrameKind::EpochBarrier, 0, 2, 500);
        rt0.step_frame(bar2.clone()).expect("rt0 bar2");
        rt1.step_frame(bar2).expect("rt1 bar2");
        assert!(!rt0.state_shards.has_unsealed_dirty_groups());
        assert!(!rt1.state_shards.has_unsealed_dirty_groups());

        ckpt0.commit_epoch(&mut rt0, 2, b"c0_e2".to_vec()).expect("ckpt0 e2");
        ckpt1.commit_epoch(&mut rt1, 2, b"c1_e2".to_vec()).expect("ckpt1 e2");

        let sh5 = rt1.state_shards.shard(5).expect("pre-crash vnode 5");
        let btc_eid = sh5.index.lookup_bytes(b"BTC").expect("BTC eid");
        pre_crash_sum_pv = sh5.get_f64_col("sum_pv").unwrap().get(btc_eid).to_bits();
        pre_crash_sum_v = sh5.get_f64_col("sum_v").unwrap().get(btc_eid).to_bits();
        pre_crash_mode_b = store1.prefix_scan(5, 1, b"").expect("pre-crash mode_b");
    }

    // Crash & recover both nodes from durable Fjall + staggered CheckpointCoordinator:
    let store0_rec: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir0.path(), 16 * 1024 * 1024).expect("fjall0 rec"));
    let store1_rec: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(dir1.path(), 16 * 1024 * 1024).expect("fjall1 rec"));
    let mut rt0_rec = make_rt(Arc::clone(&store0_rec));
    let mut rt1_rec = make_rt(Arc::clone(&store1_rec));
    let mut ckpt0_rec = CheckpointCoordinator::new(ckpt0_dir.path(), 1);
    let mut ckpt1_rec = CheckpointCoordinator::new(ckpt1_dir.path(), 2);

    ckpt0_rec
        .recover_and_catch_up(&mut rt0_rec, |lo, hi| {
            Ok(node0_log.iter().filter(|(ep, _)| *ep >= lo && *ep <= hi).map(|(_, f)| f.clone()).collect::<Vec<_>>())
        })
        .expect("recover node 0");
    ckpt1_rec
        .recover_and_catch_up(&mut rt1_rec, |lo, hi| {
            Ok(node1_log.iter().filter(|(ep, _)| *ep >= lo && *ep <= hi).map(|(_, f)| f.clone()).collect::<Vec<_>>())
        })
        .expect("recover node 1");

    // Source node 0 MUST have NO zombie vnode 5 in Mode-A or Mode-B:
    assert!(rt0_rec.state_shards.shard(5).is_none(), "zombie vnode 5 resurrected on source node 0!");
    assert!(store0_rec.prefix_scan(5, 1, b"").expect("src mode_b").is_empty());
    assert!(rt0_rec.state_shards.shard(6).is_some(), "healthy vnode 6 must survive on node 0");

    // Target node 1 MUST restore vnode 5 Mode-A & Mode-B 100% bit-exact:
    let rec_sh5 = rt1_rec.state_shards.shard(5).expect("recovered vnode 5 on target node 1");
    let rec_btc = rec_sh5.index.lookup_bytes(b"BTC").expect("recovered BTC");
    assert_eq!(rec_sh5.get_f64_col("sum_pv").unwrap().get(rec_btc).to_bits(), pre_crash_sum_pv);
    assert_eq!(rec_sh5.get_f64_col("sum_v").unwrap().get(rec_btc).to_bits(), pre_crash_sum_v);
    assert_eq!(store1_rec.prefix_scan(5, 1, b"").expect("rec mode_b"), pre_crash_mode_b);
}

#[test]
fn skew_combiner_stream_64_vs_batch_16384_is_100_percent_bit_exact() {
    let total_rows = 16_384usize;
    let cold_syms: Vec<String> = (0..25).map(|i| format!("COLD_{i:02}")).collect();
    let mut syms: Vec<Option<&str>> = Vec::with_capacity(total_rows);
    let mut prices = Vec::with_capacity(total_rows);
    let mut vols = Vec::with_capacity(total_rows);
    let mut weights = Vec::with_capacity(total_rows);

    for i in 0..total_rows {
        if i % 512 == 37 {
            syms.push(Some("DIRTY"));
            prices.push(10.0);
            vols.push(f64::NAN);
            weights.push(1);
        } else if i % 20 < 9 {
            syms.push(Some("HOT_BTC"));
            prices.push(100.0);
            vols.push(2.5);
            weights.push(if i % 100 == 0 { -1 } else { 1 });
        } else {
            syms.push(Some(cold_syms[i % cold_syms.len()].as_str()));
            prices.push(50.0);
            vols.push(1.0);
            weights.push(if i % 73 == 0 { -1 } else { 1 });
        }
    }

    let make_cfg = || SkewCombinerConfig {
        key_columns: vec!["symbol".into()],
        max_slots: 16,
        activate_ratio: 0.30,
        deactivate_ratio: 0.15,
        window_rows: 256,
    };
    let mut stream_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(AssociativeZSumCartridge::default())],
        Some("volume".into()),
    )
    .with_skew_combiner(AutoSkewCombiner::try_new(make_cfg()).expect("stream combiner"));

    let mut batch_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![Box::new(AssociativeZSumCartridge::default())],
        Some("volume".into()),
    )
    .with_skew_combiner(AutoSkewCombiner::try_new(make_cfg()).expect("batch combiner"));

    for chunk_idx in 0..(total_rows / 64) {
        let s = chunk_idx * 64;
        let e = s + 64;
        let f = make_trade_batch(
            7, 1, 1_000,
            syms[s..e].to_vec(), prices[s..e].to_vec(), vols[s..e].to_vec(), Some(weights[s..e].to_vec()),
        );
        stream_rt.step_frame(f).expect("stream 64 step");
    }
    let big_batch = make_trade_batch(7, 1, 1_000, syms.clone(), prices.clone(), vols.clone(), Some(weights.clone()));
    batch_rt.step_frame(big_batch.clone()).expect("batch 16384 step");

    let bar = make_control(FrameKind::EpochBarrier, 7, 1, 2_000);
    stream_rt.step_frame(bar.clone()).expect("stream bar");
    batch_rt.step_frame(bar).expect("batch bar");

    assert!(stream_rt.skew_combiner().unwrap().rows_eliminated > 0);
    assert_eq!(stream_rt.sealed_ledgers(), batch_rt.sealed_ledgers(), "EpochIronLedger must match 100%");
    assert_eq!(
        stream_rt.export_committed_parquet().expect("stream pq"),
        batch_rt.export_committed_parquet().expect("batch pq"),
        "committed Parquet must be byte-for-byte identical between 256x64 and 1x16384"
    );

    let s_st = stream_rt.state_shards.shard(7).expect("stream shard");
    let b_st = batch_rt.state_shards.shard(7).expect("batch shard");
    assert_eq!(s_st.index.active_entities(), b_st.index.active_entities());
    for key in std::iter::once("HOT_BTC").chain(cold_syms.iter().map(String::as_str)) {
        let s_eid = s_st.index.lookup_bytes(key.as_bytes()).expect("stream eid");
        let b_eid = b_st.index.lookup_bytes(key.as_bytes()).expect("batch eid");
        assert_eq!(s_st.get_f64_col("sum_v").unwrap().get(s_eid).to_bits(), b_st.get_f64_col("sum_v").unwrap().get(b_eid).to_bits());
        assert_eq!(s_st.get_i64_col("net_cnt").unwrap().get(s_eid), b_st.get_i64_col("net_cnt").unwrap().get(b_eid));
    }

    // 0-operator runtime with AutoSkewCombiner must NEVER consolidate:
    let mut empty_rt = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
        vec![],
        None,
    )
    .with_skew_combiner(AutoSkewCombiner::try_new(make_cfg()).expect("empty combiner"));
    empty_rt.step_frame(big_batch).expect("empty rt step");
    let c = empty_rt.skew_combiner().unwrap();
    assert!(c.active, "detector should activate on 45% hot key");
    assert_eq!(c.combined_batches, 0, "0-operator runtime must never consolidate");
    assert_eq!(c.rows_eliminated, 0);
}

#[test]
fn auto_skew_combiner_with_mode_b_staggered_recover_and_catch_up_converges_bit_exact() {
    struct AssociativeModeBVolOp;
    impl OperatorCartridge for AssociativeModeBVolOp {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "assoc_mode_b_vol",
                read_columns: &["symbol", "volume"],
                write_columns: &[],
                is_associative: true,
                is_deterministic: true,
            }
        }
        fn process(
            &mut self,
            _ctx: &mut EvalContext,
            mut batch: DeltaBatch,
            state: &mut VNodeState,
        ) -> Result<DeltaBatch, CoreError> {
            let syms = batch.col_str_view("symbol")?;
            let vols = batch.col_f64_or_dlq("volume")?;
            let mut delta: std::collections::BTreeMap<Vec<u8>, f64> = std::collections::BTreeMap::new();
            for r in 0..batch.num_rows() {
                if !batch.is_row_valid(r) || syms.is_null(r) { continue; }
                let w = batch.z_weights.as_ref().map_or(1.0, |ws| f64::from(ws[r]));
                *delta.entry(syms.value(r).as_bytes().to_vec()).or_insert(0.0) += w * vols.value(r);
            }
            let Some(store) = state.mode_b().cloned() else { return Ok(batch); };
            let mut encoded: Vec<(Vec<u8>, [u8; 8])> = Vec::with_capacity(delta.len());
            for (k, d) in delta {
                let prev = store.get(state.vnode_id, state.slot_id, &k)?
                    .map(|b| f64::from_le_bytes(b.try_into().unwrap())).unwrap_or(0.0);
                encoded.push((k, (prev + d).to_le_bytes()));
            }
            let mutations: Vec<(&[u8], Option<&[u8]>)> = encoded.iter().map(|(k, v)| (k.as_slice(), Some(v.as_slice()))).collect();
            store.write_batch(state.vnode_id, state.slot_id, &mutations)?;
            Ok(batch)
        }
    }

    let dir = ScopedTempDir::new("cr_p0_2_skew_mode_b");
    let fjall_dir = dir.join("fjall");
    let ckpt_dir = dir.join("ckpt");

    let make_cfg = || SkewCombinerConfig {
        key_columns: vec!["symbol".into()],
        max_slots: 8,
        activate_ratio: 0.30,
        deactivate_ratio: 0.15,
        window_rows: 64,
    };
    let make_rt = |store: Arc<dyn StateStore>| {
        DeterministicRingRuntime::new(
            Some(SchemaEvolutionAligner::new(trade_schema(), 1).expect("aligner")),
            vec![
                Box::new(AssociativeZSumCartridge::default()),
                Box::new(AssociativeModeBVolOp),
            ],
            None,
        )
        .with_mode_b(store)
        .with_skew_combiner(AutoSkewCombiner::try_new(make_cfg()).expect("combiner"))
    };

    // Build 6 epochs across VNodes 0 (group 0) and 5 (group 5) with heavy-hitter skew + retractions:
    let mut wal: Vec<(u64, Vec<DeltaBatch>)> = Vec::new();
    for ep in 1..=6u64 {
        let mut frames = Vec::new();
        for &vid in &[0u16, 5u16] {
            let mut syms = Vec::with_capacity(64);
            let mut prices = Vec::with_capacity(64);
            let mut vols = Vec::with_capacity(64);
            let mut weights = Vec::with_capacity(64);
            for i in 0..64usize {
                if i % 2 == 0 {
                    syms.push(Some("HOT_BTC"));
                    prices.push(50_000.0);
                    vols.push(2.0);
                    weights.push(if i % 4 == 0 { 1 } else { -1 });
                } else {
                    syms.push(Some("ETH"));
                    prices.push(3_000.0);
                    vols.push(1.0 + (ep as f64));
                    weights.push(1);
                }
            }
            frames.push(make_trade_batch(vid, ep, (ep * 100) as i64, syms, prices, vols, Some(weights)));
        }
        frames.push(make_control(FrameKind::EpochBarrier, 0, ep, (ep * 100 + 50) as i64));
        wal.push((ep, frames));
    }

    // Reference uninterrupted run:
    let ref_store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut ref_rt = make_rt(Arc::clone(&ref_store));
    for (_, frames) in &wal {
        for f in frames {
            ref_rt.step_frame(f.clone()).expect("ref step");
        }
    }
    let ref_snap_ep4 = ref_rt.barrier_meta().get(&4).unwrap().skew.clone().expect("skew snap ep4");

    // Primary run commits epochs 1..=4, then crashes before epoch 5:
    {
        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 16 * 1024 * 1024).expect("fjall"));
        let mut rt = make_rt(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 42);
        for ep in 1..=4u64 {
            for f in &wal[(ep - 1) as usize].1 {
                rt.step_frame(f.clone()).expect("step");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
        }
        assert!(!coord.manifest().skew_history.is_empty(), "skew_history must be persisted");
    }

    // Recover into a fresh runtime + reopened Fjall store and finish epochs 5..=6:
    let rec_store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 16 * 1024 * 1024).expect("reopen fjall"));
    let mut rec_rt = make_rt(Arc::clone(&rec_store));
    let mut rec_coord = CheckpointCoordinator::new(&ckpt_dir, 42);
    let manifest = rec_coord
        .recover_and_catch_up(&mut rec_rt, |from_ep, to_ep| {
            let mut out = Vec::new();
            for (ep, frames) in &wal {
                if *ep >= from_ep && *ep <= to_ep {
                    out.extend(frames.iter().cloned());
                }
            }
            Ok(out)
        })
        .expect("recover skew + mode_b");
    assert_eq!(manifest.committed_epoch, 4);
    assert_eq!(
        rec_rt.skew_combiner().unwrap().snapshot(),
        ref_snap_ep4,
        "recovered AutoSkewCombiner state at epoch 4 must match uninterrupted run bit-exact"
    );

    for ep in 5..=6u64 {
        for f in &wal[(ep - 1) as usize].1 {
            rec_rt.step_frame(f.clone()).expect("resume step");
        }
        rec_coord.commit_epoch(&mut rec_rt, ep, ep.to_le_bytes().to_vec()).expect("resume commit");
    }

    for &vid in &[0u16, 5u16] {
        let r_st = ref_rt.state_shards.shard(vid).expect("ref shard");
        let c_st = rec_rt.state_shards.shard(vid).expect("rec shard");
        for sym in ["HOT_BTC", "ETH"] {
            let r_eid = r_st.index.lookup_bytes(sym.as_bytes());
            let c_eid = c_st.index.lookup_bytes(sym.as_bytes());
            assert_eq!(r_eid, c_eid, "entity index presence mismatch for {sym} on vnode {vid}");
            if let (Some(re), Some(ce)) = (r_eid, c_eid) {
                assert_eq!(r_st.get_f64_col("sum_v").unwrap().get(re).to_bits(), c_st.get_f64_col("sum_v").unwrap().get(ce).to_bits());
            }
            assert_eq!(ref_store.get(vid, 1, sym.as_bytes()).unwrap(), rec_store.get(vid, 1, sym.as_bytes()).unwrap());
        }
    }
    assert!(rec_rt.skew_combiner().unwrap().rows_eliminated > 0, "combiner must eliminate skewed rows");
    assert_eq!(
        rec_rt.skew_combiner().unwrap().snapshot(),
        ref_rt.skew_combiner().unwrap().snapshot(),
        "post-resume AutoSkewCombiner state must match uninterrupted run 100%"
    );
}
