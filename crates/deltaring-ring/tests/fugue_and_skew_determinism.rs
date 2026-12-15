use std::sync::Arc;

use arrow_array::{Array, Float64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    AutoSkewCombiner, CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime,
    EvalContext, HeavyHitterDetector, OperatorCartridge, SchemaEvolutionAligner,
    SkewCombinerConfig,
};
use deltaring_state::{
    EntityKeyRef, FjallStateStore, MemStateStore, ScopedTempDir, StateStore, VNodeState,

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
