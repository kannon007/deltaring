//! Phase-0 Hardware Falsification Benchmark Runner (`Gate 0.1 ~ Gate 0.4`).
//!
//! Run in release mode (`cargo bench -p deltaring-ring --bench phase0_gates`) to measure:
//! - Gate 0.1: `FrameEnvelope` 64B & `StringView` zero-copy filter + full-tuple Z-set cancellation.
//! - Gate 0.2: Stream (`batch=64`) vs FastLanes Batch (`batch=16,384`) bit-exact Parquet verification.
//! - Gate 0.3: Cross-thread pinned `rtrb` SPSC 64-row micro-batch P50/P99/P99.9 latency (`< 2 ms`)
//!   & real 1,048,576-registered-key staggered 32-group snapshot freeze + CoW overhead (`< 3%`).
//! - Gate 0.4: 1,048,576 active-key online VWAP SoA (`VNodePagedColumn` + ROF prefetch + `16,384`
//!   FastLanes batch) vs both 16B Binary Row SerDe `HashMap` and Text KV SerDe `HashMap`.

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{
    consolidate_z_batch, deterministic_hash64, FrameEnvelope, FrameKind, DeltaBatch,
};
use deltaring_ring::{
    create_spsc_ring, pin_compute_thread, slice_into_deltaring_frames, CausalVwapCartridge,
    DeterministicRingRuntime, OperatorCartridge, MAX_BATCH_ROWS, MIN_STREAM_BATCH_ROWS,
};
use deltaring_state::{StaggeredStateShardMap, VNodeState};

fn bench_gate01_zset_and_string_view() {
    let rows = MAX_BATCH_ROWS;
    let schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Utf8View, false),
        Field::new("payload", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let mut pks = Vec::with_capacity(rows);
    let mut payloads = Vec::with_capacity(rows);
    let mut amounts = Vec::with_capacity(rows);
    let mut weights = Vec::with_capacity(rows);
    for i in 0..rows {
        if i % 10 < 8 {
            pks.push("hot_order_id_0001");
            payloads.push("long_json_string_view_payload_zero_copy_segment_alpha");
            amounts.push(199.95);
            weights.push(if i % 2 == 0 { 1 } else { -1 });
        } else {
            pks.push(if i % 3 == 0 {
                "steady_order_a"
            } else {
                "steady_order_b"
            });
            payloads.push("long_json_string_view_payload_zero_copy_segment_bravo");
            amounts.push(88.50);
            weights.push(1);
        }
    }
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(pks)),
            Arc::new(StringViewArray::from(payloads)),
            Arc::new(Float64Array::from(amounts)),
        ],
    )
    .expect("rb");
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, rows as u32),
        rb,
        None,
        Some(arrow_buffer::ScalarBuffer::from(weights)),
    )
    .expect("qb");

    let iters = 200;
    let t0 = Instant::now();
    let mut eliminated = 0;
    for _ in 0..iters {
        let (out, elim) = consolidate_z_batch(black_box(&qb)).expect("zset");
        eliminated = elim;
        black_box(out);
    }
    let elapsed = t0.elapsed();
    let mrows_sec = ((rows * iters) as f64 / elapsed.as_secs_f64()) / 1_000_000.0;
    let cancel_pct = (eliminated as f64 / rows as f64) * 100.0;

    println!(
        "[Gate 0.1] FrameEnvelope={}B | Full-tuple Z-set storm cancellation={:.2}% ({}/{}) | consolidation throughput={:.2} M rows/s",
        core::mem::size_of::<FrameEnvelope>(),
        cancel_pct,
        eliminated,
        rows,
        mrows_sec
    );
}

fn bench_gate02_bit_exact_determinism() {
    let total = MAX_BATCH_ROWS * 4; // 65,536 rows
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let pool = ["AAPL", "NVDA", "MSFT", "AMZN", "META", "GOOG", "TSLA", "AVGO"];
    let mut syms = Vec::with_capacity(total);
    let mut prices = Vec::with_capacity(total);
    let mut vols = Vec::with_capacity(total);
    let mut weights = Vec::with_capacity(total);

    for i in 0..total {
        syms.push(pool[i & 7]);
        prices.push(if i % 4099 == 17 {
            f64::NAN
        } else {
            150.0 + ((i % 100) as f64) * 0.125
        });
        vols.push(10.0 + ((i % 50) as f64));
        weights.push(if i % 127 == 9 { -1 } else { 1 });
    }
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(vols)),
        ],
    )
    .expect("rb");

    let run_mode = |chunk: usize| -> (u64, deltaring_core::EpochIronLedger) {
        let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
        let mut rt = DeterministicRingRuntime::new(None, ops, Some("vwap_factor".to_string()));
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 10_000, 1, 0);
        for f in slice_into_deltaring_frames(env, &rb, Some(&weights), chunk).expect("frames") {
            rt.step_frame(f).expect("step");
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 20_000, 1),
            Arc::clone(&schema),
        ))
        .expect("barrier");
        let pq = rt.export_committed_parquet().expect("parquet");
        (deterministic_hash64(&pq), rt.sealed_ledgers()[0])
    };

    let (h64, l64) = run_mode(MIN_STREAM_BATCH_ROWS);
    let (h16k, l16k) = run_mode(MAX_BATCH_ROWS);
    assert_eq!(h64, h16k);
    assert_eq!(l64, l16k);
    assert!(l64.is_balanced());

    println!(
        "[Gate 0.2] Stream(64) vs Batch(16384) Parquet Hash=0x{:016x} (100% MATCH) | IronLedger(src={}, synth={}, committed={}, filtered={}, dlq={})",
        h64, l64.source_rows, l64.synthesized_rows, l64.sink_committed_rows, l64.filtered_rows, l64.aux_dlq_rows
    );
}

fn bench_gate03_ring_p99_latency_and_staggered_snapshot() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let pool = ["AAPL", "NVDA", "MSFT", "AMZN", "META", "GOOG", "TSLA", "AVGO"];
    let syms: Vec<&str> = (0..MIN_STREAM_BATCH_ROWS)
        .map(|i| pool[i & 7])
        .collect();
    let prices: Vec<f64> = (0..MIN_STREAM_BATCH_ROWS)
        .map(|i| 180.0 + (i as f64) * 0.125)
        .collect();
    let vols: Vec<f64> = (0..MIN_STREAM_BATCH_ROWS)
        .map(|i| 10.0 + (i & 31) as f64)
        .collect();
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(vols)),
        ],
    )
    .expect("rb");
    let template = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, MIN_STREAM_BATCH_ROWS as u32),
        rb,
        None,
        None,
    )
    .expect("template");

    // True cross-thread wait-free SPSC push-to-drain latency measurement:
    let warmup = 500usize;
    let samples = 10_000usize;
    let total_frames = warmup + samples;
    let (mut tx, mut rx) = create_spsc_ring(64);
    let (mut ts_tx, mut ts_rx) = rtrb::RingBuffer::<Instant>::new(64);
    let (mut ack_tx, mut ack_rx) = rtrb::RingBuffer::<()>::new(64);

    let mut latencies_ns = Vec::with_capacity(samples);
    std::thread::scope(|s| {
        let producer = s.spawn(move || {
            let _ = pin_compute_thread(1);
            for _ in 0..total_frames {
                let mut frame = template.clone();
                let sent_at = Instant::now();
                while ts_tx.push(sent_at).is_err() {
                    std::hint::spin_loop();
                }
                loop {
                    match tx.try_push(frame) {
                        Ok(()) => break,
                        Err(returned) => {
                            frame = returned;
                            std::hint::spin_loop();
                        }
                    }
                }
                // Wait for consumer ack so we measure single-frame cross-thread latency (not queue backlog)
                while ack_rx.pop().is_err() {
                    std::hint::spin_loop();
                }
            }
        });

        let _ = pin_compute_thread(0);
        let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
        let mut rt = DeterministicRingRuntime::new(None, ops, None);
        for idx in 0..total_frames {
            let frame = loop {
                if let Some(f) = rx.try_pop() {
                    break f;
                }
                std::hint::spin_loop();
            };
            let sent_at = loop {
                if let Ok(t) = ts_rx.pop() {
                    break t;
                }
                std::hint::spin_loop();
            };
            rt.step_frame(frame).expect("step");
            let elapsed_ns = sent_at.elapsed().as_nanos() as u64;
            let _ = rt.drain_committed_with_weights();
            if idx >= warmup {
                latencies_ns.push(elapsed_ns);
            }
            while ack_tx.push(()).is_err() {
                std::hint::spin_loop();
            }
        }
        producer.join().expect("producer join");
    });

    latencies_ns.sort_unstable();
    let p50_us = latencies_ns[samples / 2] as f64 / 1_000.0;
    let p99_us = latencies_ns[(samples * 99) / 100] as f64 / 1_000.0;
    let p999_us = latencies_ns[(samples * 999) / 1_000] as f64 / 1_000.0;

    // 1,048,576 REAL registered active keys across 64 VNodes (32 staggered groups, 16,384 keys/VNode):
    let mut shards = StaggeredStateShardMap::new();
    let vnode_count = 64u16;
    let keys_per_vnode = 16_384u32;
    for vid in 0..vnode_count {
        let st = shards.shard_mut(vid);
        for eid in 0..keys_per_vnode {
            let key = format!("S{vid:02}_{eid:05}");
            let assigned = st.index.resolve_bytes(key.as_bytes());
            debug_assert_eq!(assigned, eid);
        }
        let col = st.ensure_f64_col("vwap");
        for eid in 0..keys_per_vnode {
            col.write(eid, 100.0);
        }
    }

    let t_snap = Instant::now();
    let frozen_g0 = shards.freeze_group(0, 1);
    let snap_freeze_us = t_snap.elapsed().as_nanos() as f64 / 1_000.0;
    let frozen_active_keys: usize = frozen_g0
        .vnodes
        .iter()
        .map(|v| v.active_entities as usize)
        .sum();
    assert_eq!(
        frozen_active_keys, 32_768,
        "Group 0 must contain 2 VNodes * 16,384 registered active keys"
    );

    // Concurrent 1,024-row random micro-batch across all 64 VNodes while group 0 is frozen:
    for i in 0..1024u32 {
        let h = deterministic_hash64(&i.to_le_bytes());
        let vid = (h as u16) & (vnode_count - 1);
        let eid = ((h >> 16) as u32) & (keys_per_vnode - 1);
        let col = shards.shard_mut(vid).ensure_f64_col("vwap");
        col.write(eid, col.get(eid) + 1.0);
    }

    let mut copied_pages = 0usize;
    for snap_v in &frozen_g0.vnodes {
        let live_handles = shards
            .shard(snap_v.vnode_id)
            .expect("shard")
            .get_f64_col("vwap")
            .expect("col")
            .snapshot_handles();
        copied_pages += live_handles
            .iter()
            .zip(snap_v.f64_pages["vwap"].iter())
            .filter(|(a, b)| !Arc::ptr_eq(a, b))
            .count();
    }
    let total_pages: usize = (0..vnode_count)
        .map(|vid| shards.shard(vid).expect("shard").get_f64_col("vwap").expect("col").num_pages())
        .sum();
    let mem_overhead_pct = (copied_pages as f64 / total_pages as f64) * 100.0;

    println!(
        "[Gate 0.3] Cross-Thread 64-row Ring Latency: P50={:.2} us, P99={:.2} us, P99.9={:.2} us (target <2000 us) | 1M-Registered-Key Staggered Snapshot Freeze={:.2} us ({} keys/group), CoW Mem Overhead={:.2}% ({}/{} pages, target <3%)",
        p50_us, p99_us, p999_us, snap_freeze_us, frozen_active_keys, mem_overhead_pct, copied_pages, total_pages
    );
}

fn bench_gate04_1m_keys_vwap_throughput_vs_row_serde_hashmap() {
    let active_keys = 1_048_576usize;
    let batch_len = MAX_BATCH_ROWS;
    let num_batches = 64usize;

    let key_strings: Vec<String> = (0..active_keys).map(|i| format!("SYM_{i:07}")).collect();

    let mut q_state = VNodeState::new(0);
    for k in &key_strings {
        let _ = q_state.index.resolve_bytes(k.as_bytes());
    }
    q_state.ensure_f64_col("sum_pv").write((active_keys - 1) as u32, 0.0);
    q_state.ensure_f64_col("sum_v").write((active_keys - 1) as u32, 0.0);

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let mut q_batches = Vec::with_capacity(num_batches);
    let mut raw_batches_for_baseline: Vec<Vec<(&str, f64, f64)>> = Vec::with_capacity(num_batches);

    for b in 0..num_batches {
        let mut syms = Vec::with_capacity(batch_len);
        let mut prices = Vec::with_capacity(batch_len);
        let mut vols = Vec::with_capacity(batch_len);
        let mut raw_rows = Vec::with_capacity(batch_len);
        for r in 0..batch_len {
            let idx = (deterministic_hash64(&((b * batch_len + r) as u64).to_le_bytes()) as usize)
                & (active_keys - 1);
            let s = key_strings[idx].as_str();
            let p = 100.0 + ((r & 63) as f64) * 0.5;
            let v = 10.0 + ((r & 31) as f64);
            syms.push(s);
            prices.push(p);
            vols.push(v);
            raw_rows.push((s, p, v));
        }
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(syms)),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(vols)),
            ],
        )
        .expect("rb");
        q_batches.push(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, batch_len as u32),
                rb,
                None,
                None,
            )
            .expect("qb"),
        );
        raw_batches_for_baseline.push(raw_rows);
    }

    // 1. DeltaRing SoA + Inline KeyEntry + ROF Prefetch + FastLanes 16,384 Batch:
    let mut vwap_op = CausalVwapCartridge::new();
    let mut ctx = deltaring_ring::EvalContext {
        epoch_id: 1,
        watermark_ts: 1000,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let total_rows = (num_batches * batch_len) as f64;
    let mut deltaring_outs = Vec::with_capacity(num_batches);
    let t_deltaring = Instant::now();
    for qb in q_batches {
        let out = vwap_op
            .process(&mut ctx, qb, &mut q_state)
            .expect("deltaring vwap");
        deltaring_outs.push(out);
    }
    let deltaring_sec = t_deltaring.elapsed().as_secs_f64();
    black_box(deltaring_outs);
    let deltaring_mrows = (total_rows / deltaring_sec) / 1_000_000.0;

    // 2. Fair Baseline A: 16B Binary Row SerDe `HashMap<String, [u8; 16]>` (`from_le_bytes` / `to_le_bytes`):
    let mut bin_map: HashMap<String, [u8; 16]> = HashMap::with_capacity(active_keys);
    for k in &key_strings {
        bin_map.insert(k.clone(), [0u8; 16]);
    }
    let t_bin = Instant::now();
    let mut out_sink = Vec::with_capacity(batch_len);
    for raw_batch in &raw_batches_for_baseline {
        out_sink.clear();
        for &(sym, price, vol) in raw_batch {
            let entry = bin_map.get_mut(sym).expect("present");
            let prev_pv = f64::from_le_bytes(entry[0..8].try_into().expect("8"));
            let prev_v = f64::from_le_bytes(entry[8..16].try_into().expect("8"));
            let next_pv = prev_pv + price * vol;
            let next_v = prev_v + vol;
            entry[0..8].copy_from_slice(&next_pv.to_le_bytes());
            entry[8..16].copy_from_slice(&next_v.to_le_bytes());
            out_sink.push(next_pv / next_v);
        }
        black_box(&out_sink);
    }
    let bin_sec = t_bin.elapsed().as_secs_f64();
    let bin_mrows = (total_rows / bin_sec) / 1_000_000.0;
    let bin_speedup = deltaring_mrows / bin_mrows;

    // 3. Baseline B: Text KV SerDe `HashMap<String, Vec<u8>>` (simulating row text/JSON state unpack):
    let mut kv_map: HashMap<String, Vec<u8>> = HashMap::with_capacity(active_keys);
    for k in &key_strings {
        kv_map.insert(k.clone(), b"0.0,0.0".to_vec());
    }
    let t_text = Instant::now();
    for raw_batch in &raw_batches_for_baseline {
        out_sink.clear();
        for &(sym, price, vol) in raw_batch {
            let key_owned = sym.to_string();
            let raw_bytes = kv_map.get(&key_owned).expect("present");
            let text = std::str::from_utf8(raw_bytes).expect("utf8");
            let (pv_s, v_s) = text.split_once(',').expect("pair");
            let next_pv: f64 = pv_s.parse::<f64>().unwrap_or(0.0) + price * vol;
            let next_v: f64 = v_s.parse::<f64>().unwrap_or(0.0) + vol;
            let serialized = format!("{next_pv:.6},{next_v:.6}").into_bytes();
            kv_map.insert(key_owned, serialized);
            out_sink.push(next_pv / next_v);
        }
        black_box(&out_sink);
    }
    let text_sec = t_text.elapsed().as_secs_f64();
    let text_mrows = (total_rows / text_sec) / 1_000_000.0;
    let text_speedup = deltaring_mrows / text_mrows;

    println!(
        "[Gate 0.4] 1M Active Keys Online VWAP: DeltaRing={:.2} M rows/s ({:.1} ms) | vs 16B-Binary HashMap={:.2} M rows/s ({:.1} ms, {:.2}x) | vs Text-SerDe HashMap={:.2} M rows/s ({:.1} ms, {:.2}x)",
        deltaring_mrows,
        deltaring_sec * 1000.0,
        bin_mrows,
        bin_sec * 1000.0,
        bin_speedup,
        text_mrows,
        text_sec * 1000.0,
        text_speedup
    );
}

fn main() {
    println!("=== DeltaRing — Phase-0 Hardware Falsification Benchmarks ===");
    bench_gate01_zset_and_string_view();
    bench_gate02_bit_exact_determinism();
    bench_gate03_ring_p99_latency_and_staggered_snapshot();
    bench_gate04_1m_keys_vwap_throughput_vs_row_serde_hashmap();
}
