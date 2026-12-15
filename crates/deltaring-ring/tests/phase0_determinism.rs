//! Phase-0 End-to-End Falsification Suite (`Gate 0.1 ~ Gate 0.3`).
//!
//! Verifies:
//! 1. 100% Bit-Exact Determinism between `batch_size = 64` (Stream) and `batch_size = 16,384`
//!    (FastLanes Batch) across dirty data (`1-bit DLQ`), DBSP retractions (`+1/-1`), idle
//!    `WatermarkHeartbeat` frames, and mid-stream `SchemaEvolution` (`ALTER TABLE ADD COLUMN`).
//! 2. Exact Four Iron Ledgers conservation (`Source == Committed + Filtered + AuxDLQ`).
//! 3. Staggered 32-group `VNode` snapshot CoW memory fluctuation strictly `< 3%`.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    deterministic_hash64, CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch,
};
use deltaring_ring::{
    create_spsc_ring, pin_compute_thread, slice_into_deltaring_frames, CausalVwapCartridge,
    DeterministicRingRuntime, EvalContext, IdleSourceLeaseTracker, MinVolumeFilterCartridge,
    OperatorCartridge, SchemaEvolutionAligner, IDLE_SOURCE_LEASE_MS, MAX_BATCH_ROWS,
    MIN_STREAM_BATCH_ROWS,
};
use deltaring_state::{StaggeredStateShardMap, VNodeState, SNAPSHOT_GROUPS};

fn schema_v1() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn schema_v2_with_added_ddl_col() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("venue_tag", DataType::Utf8View, true),
    ]))
}

/// Builds deterministic synthetic market + CDC stream (`32,768` rows = `2 * 16,384` = `512 * 64`)
/// split into Part 1 (`schema_v1`, `16,384` rows) and Part 2 (`schema_v2`, `16,384` rows after DDL).
fn build_mixed_workload() -> ((RecordBatch, Vec<i32>), (RecordBatch, Vec<i32>)) {
    let half = MAX_BATCH_ROWS; // 16,384 rows per half -> 32,768 total rows
    let symbols_pool = ["AAPL", "NVDA", "MSFT", "AMZN", "META", "GOOG", "TSLA", "AVGO"];

    let build_half = |part: usize, with_venue: bool| -> (RecordBatch, Vec<i32>) {
        let mut syms = Vec::with_capacity(half);
        let mut prices = Vec::with_capacity(half);
        let mut vols = Vec::with_capacity(half);
        let mut weights = Vec::with_capacity(half);
        let mut venues: Vec<Option<&str>> = Vec::with_capacity(half);

        for i in 0..half {
            let global_idx = part * half + i;
            let sym = symbols_pool[global_idx % symbols_pool.len()];
            syms.push(sym);

            // Inject deterministic dirty rows every 997th row:
            if global_idx % 997 == 42 {
                prices.push("DIRTY_HEX_0xFFFF".to_string());
                vols.push(25.0);
                weights.push(1);
            } else if global_idx % 251 == 10 && i > 0 {
                // Inject DBSP retraction (-1) of a small trade:
                prices.push(format!("{:.2}", 100.0 + ((global_idx % 50) as f64) * 0.5));
                vols.push(15.0);
                weights.push(-1);
            } else if global_idx % 89 == 3 {
                // Inject sub-threshold volume (< 10.0) filtered by MinVolumeFilterCartridge:
                prices.push("150.25".to_string());
                vols.push(2.5);
                weights.push(1);
            } else {
                prices.push(format!("{:.4}", 120.0 + ((global_idx % 200) as f64) * 0.25));
                vols.push(10.0 + ((global_idx % 40) as f64));
                weights.push(1);
            }

            if with_venue {
                venues.push(if global_idx.is_multiple_of(2) {
                    Some("XNAS_DIRECT_FEED")
                } else {
                    None
                });
            }
        }

        let price_refs: Vec<&str> = prices.iter().map(String::as_str).collect();
        let batch = if with_venue {
            RecordBatch::try_new(
                schema_v2_with_added_ddl_col(),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(StringViewArray::from(price_refs)),
                    Arc::new(Float64Array::from(vols)),
                    Arc::new(StringViewArray::from(venues)),
                ],
            )
            .expect("v2 batch")
        } else {
            RecordBatch::try_new(
                schema_v1(),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(StringViewArray::from(price_refs)),
                    Arc::new(Float64Array::from(vols)),
                ],
            )
            .expect("v1 batch")
        };
        (batch, weights)
    };

    (build_half(0, false), build_half(1, true))
}

fn execute_pipeline_at_batch_size(
    part1: &(RecordBatch, Vec<i32>),
    part2: &(RecordBatch, Vec<i32>),
    chunk_rows: usize,
) -> DeterministicRingRuntime {
    let aligner = SchemaEvolutionAligner::new(schema_v1(), 1).expect("aligner");
    let ops: Vec<Box<dyn OperatorCartridge>> = vec![
        Box::new(CausalVwapCartridge::new()),
        Box::new(MinVolumeFilterCartridge { min_volume: 10.0 }),
    ];
    let mut runtime =
        DeterministicRingRuntime::new(Some(aligner), ops, Some("vwap_factor".to_string()));

    let (mut tx, mut rx) = create_spsc_ring(128);

    let env1 = FrameEnvelope::new_data(1, 10, 7, 1, 1_700_000_001_000, 1, 0);
    let frames_p1 =
        slice_into_deltaring_frames(env1, &part1.0, Some(&part1.1), chunk_rows).expect("slice p1");

    // Idle source lease check (`200ms` silence -> emits WatermarkHeartbeat)
    let mut lease = IdleSourceLeaseTracker::new(IDLE_SOURCE_LEASE_MS);
    lease.register_partition(deltaring_ring::barriers::PartitionLeaseConfig {
        pipeline_id: 1,
        table_id: 99,
        vnode_id: 7,
        schema_ver: 1,
        empty_schema: schema_v1(),
        now_mono_ms: 0,
        initial_watermark_ts: 1_700_000_000_000,
    });
    let heartbeats = lease.emit_due_heartbeats(250, 1_700_000_001_500, 1);
    assert_eq!(heartbeats.len(), 1);

    // Inline DDL SchemaEvolution barrier (`ALTER TABLE ADD COLUMN venue_tag`) + Epoch 1 Barrier
    let epoch1_barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 10, 7, 1, 1_700_000_002_000, 1),
        schema_v1(),
    );
    let ddl_barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::SchemaEvolution, 1, 10, 7, 2, 1_700_000_002_001, 2),
        schema_v2_with_added_ddl_col(),
    );

    let env2 = FrameEnvelope::new_data(1, 10, 7, 2, 1_700_000_003_000, 2, 0);
    let frames_p2 =
        slice_into_deltaring_frames(env2, &part2.0, Some(&part2.1), chunk_rows).expect("slice p2");
    let epoch2_barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 10, 7, 2, 1_700_000_004_000, 2),
        schema_v2_with_added_ddl_col(),
    );

    let mut all_frames = Vec::new();
    all_frames.extend(frames_p1);
    all_frames.extend(heartbeats);
    all_frames.push(epoch1_barrier);
    all_frames.push(ddl_barrier);
    all_frames.extend(frames_p2);
    all_frames.push(epoch2_barrier);

    // Drive over cross-thread wait-free `rtrb` SPSC ring onto a pinned synchronous compute thread:
    std::thread::scope(|s| {
        let producer_handle = s.spawn(move || {
            for mut f in all_frames {
                loop {
                    match tx.try_push(f) {
                        Ok(()) => break,
                        Err(returned) => {
                            f = returned;
                            std::thread::yield_now();
                        }
                    }
                }
            }
        });

        let _ = pin_compute_thread(0);
        while !producer_handle.is_finished() || rx.queued_frames() > 0 {
            runtime.drain_spsc(&mut rx).expect("deterministic step");
            if rx.queued_frames() == 0 {
                std::thread::yield_now();
            }
        }
        producer_handle.join().expect("producer clean exit");
        runtime.drain_spsc(&mut rx).expect("final drain");
    });

    runtime
}

#[test]
fn gate02_stream_64_vs_batch_16384_bit_exact_determinism_and_iron_ledgers() {
    let (part1, part2) = build_mixed_workload();

    let rt_stream = execute_pipeline_at_batch_size(&part1, &part2, MIN_STREAM_BATCH_ROWS);
    let rt_batch = execute_pipeline_at_batch_size(&part1, &part2, MAX_BATCH_ROWS);

    // 1. Verify Four Iron Ledgers conservation & exact Epoch-by-Epoch equivalence:
    assert_eq!(rt_stream.sealed_ledgers().len(), 2);
    assert_eq!(rt_batch.sealed_ledgers().len(), 2);
    for (l_s, l_b) in rt_stream
        .sealed_ledgers()
        .iter()
        .zip(rt_batch.sealed_ledgers().iter())
    {
        assert!(l_s.is_balanced(), "stream ledger must balance: {l_s:?}");
        assert!(l_b.is_balanced(), "batch ledger must balance: {l_b:?}");
        assert_eq!(l_s, l_b, "EpochIronLedger must match 100% across batch sizes");
        assert!(l_s.aux_dlq_rows > 0, "dirty rows must be captured in AuxDLQ");
        assert!(l_s.filtered_rows > 0, "low-vol rows must be captured in Filtered");
    }

    // 2. Verify 100% Bit-Exact Parquet output bytes:
    let parquet_stream = rt_stream
        .export_committed_parquet()
        .expect("stream parquet");
    let parquet_batch = rt_batch.export_committed_parquet().expect("batch parquet");
    assert!(!parquet_stream.is_empty());
    assert_eq!(
        deterministic_hash64(&parquet_stream),
        deterministic_hash64(&parquet_batch),
        "Parquet output hashes must be 100% bit-identical between batch=64 and batch=16,384"
    );
    assert_eq!(parquet_stream, parquet_batch);

    // 3. Verify 100% Bit-Exact VNode SoA state (`f64::to_bits()`):
    let st_s = rt_stream.state_shards.shard(7).expect("vnode 7");
    let st_b = rt_batch.state_shards.shard(7).expect("vnode 7");
    assert_eq!(st_s.index.active_entities(), 8);
    for eid in 0..8 {
        let pv_s = st_s.get_f64_col("sum_pv").expect("pv").get(eid).to_bits();
        let pv_b = st_b.get_f64_col("sum_pv").expect("pv").get(eid).to_bits();
        assert_eq!(pv_s, pv_b, "bit-exact state mismatch at eid={eid}");
    }
}

/// Associative net-position aggregator verifying DBSP intra-batch `+1/-1` cancellation.
struct AssociativeNetVolumeCartridge;

impl OperatorCartridge for AssociativeNetVolumeCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "associative_net_volume",
            read_columns: &["symbol", "volume"],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn enable_intra_batch_zset_cancel(&self) -> bool {
        true
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let syms = batch.col_str_view("symbol")?;
        let vols = batch.col_f64_or_dlq("volume")?;
        let mut eids = Vec::new();
        state.index.resolve_str_views(&syms, &mut eids);
        let mut net_vol = state.take_f64_col("net_vol");
        let _ = batch.map_valid_rows_f64(|r, w| {
            let eid = eids[r];
            let next = net_vol.get(eid) + (w as f64) * vols.value(r);
            net_vol.write(eid, next);
            next
        });
        state.put_f64_col("net_vol", net_vol);
        Ok(batch)
    }
}

#[test]
fn gate02_associative_zset_storm_cancels_over_70_percent_and_preserves_exact_state() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    // 4,096 rows where 80% are transient +1/-1 pairs on the same (symbol, volume):
    let total = 4096;
    let mut syms = Vec::with_capacity(total);
    let mut vols = Vec::with_capacity(total);
    let mut weights = Vec::with_capacity(total);
    for i in 0..total {
        if i % 10 < 8 {
            // 8 of every 10 rows form 4 exact (+1, -1) retract pairs!
            syms.push("HOT_KEY");
            vols.push(100.0);
            weights.push(if i % 2 == 0 { 1 } else { -1 });
        } else {
            syms.push(if i % 2 == 0 { "AAPL" } else { "NVDA" });
            vols.push(50.0);
            weights.push(1);
        }
    }
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(syms)),
            Arc::new(Float64Array::from(vols)),
        ],
    )
    .expect("batch");

    let run = |chunk: usize| -> DeterministicRingRuntime {
        let mut rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(AssociativeNetVolumeCartridge)],
            None,
        );
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 0);
        for f in slice_into_deltaring_frames(env, &batch, Some(&weights), chunk).expect("frames") {
            rt.step_frame(f).expect("step");
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2000, 1),
            Arc::clone(&schema),
        ))
        .expect("barrier");
        rt
    };

    let rt_64 = run(64);
    let rt_4k = run(4096);

    assert!(rt_64.sealed_ledgers()[0].is_balanced());
    assert!(rt_4k.sealed_ledgers()[0].is_balanced());
    assert!(
        rt_4k.sealed_ledgers()[0].filtered_rows as f64 / (total as f64) > 0.75,
        "intra-batch Z-set cancellation must eliminate >75% of transient retraction rows"
    );

    let s64 = rt_64.state_shards.shard(0).expect("s64");
    let s4k = rt_4k.state_shards.shard(0).expect("s4k");
    assert!(
        s4k.index.lookup_bytes(b"HOT_KEY").is_none(),
        "100% cancelled HOT_KEY must never enter VNode state"
    );
    let expected_net_vol: f64 = 409.0 * 50.0;
    for key in [b"AAPL".as_slice(), b"NVDA".as_slice()] {
        let eid64 = s64.index.lookup_bytes(key).expect("present in s64");
        let eid4k = s4k.index.lookup_bytes(key).expect("present in s4k");
        let v64 = s64.get_f64_col("net_vol").expect("col").get(eid64);
        let v4k = s4k.get_f64_col("net_vol").expect("col").get(eid4k);
        assert_eq!(v64.to_bits(), expected_net_vol.to_bits());
        assert_eq!(v4k.to_bits(), expected_net_vol.to_bits());
    }
}

#[test]
fn gate03_staggered_32_group_snapshot_cow_memory_overhead_stays_under_3_percent() {
    let mut shards = StaggeredStateShardMap::new();
    // 64 VNodes (2 per snapshot group) * 32,768 entities -> 512 pages total, 16 pages in group 0
    let vnode_count = (SNAPSHOT_GROUPS * 2) as u16;
    let entities_per_vnode = 32_768u32;
    for vid in 0..vnode_count {
        let col = shards.shard_mut(vid).ensure_f64_col("vwap");
        col.write(entities_per_vnode - 1, 100.0);
        for eid in (0..entities_per_vnode).step_by(4096) {
            col.write(eid, 100.0);
        }
    }

    let total_pages: usize = (0..vnode_count)
        .map(|vid| {
            shards
                .shard(vid)
                .expect("shard")
                .get_f64_col("vwap")
                .expect("col")
                .num_pages()
        })
        .sum();
    assert_eq!(total_pages, 512, "64 VNodes * 8 pages (4096/page) = 512 pages");

    // Freeze ONLY snapshot group 0 (2 VNodes = 16 pages):
    let frozen_group0 = shards.freeze_group(0, 1);
    assert_eq!(frozen_group0.vnodes.len(), 2);
    let count_cow_pages = |shards: &StaggeredStateShardMap| -> usize {
        frozen_group0
            .vnodes
            .iter()
            .map(|snap_v| {
                let live = shards
                    .shard(snap_v.vnode_id)
                    .expect("live vnode")
                    .get_f64_col("vwap")
                    .expect("col")
                    .snapshot_handles();
                live.iter()
                    .zip(snap_v.f64_pages["vwap"].iter())
                    .filter(|(a, b)| !Arc::ptr_eq(a, b))
                    .count()
            })
            .sum()
    };
    assert_eq!(count_cow_pages(&shards), 0, "zero CoW copies before concurrent writes");

    // Arrive: 1,024-row micro-batch uniformly across all 64 VNodes while group 0 is frozen:
    for i in 0..1024u32 {
        let h = deterministic_hash64(&i.to_le_bytes());
        let vid = (h as u16) & (vnode_count - 1);
        let eid = ((h >> 16) as u32) & (entities_per_vnode - 1);
        let col = shards.shard_mut(vid).ensure_f64_col("vwap");
        col.write(eid, col.get(eid) + 1.0);
    }

    let cow_copied_pages = count_cow_pages(&shards);
    let overhead_pct = (cow_copied_pages as f64 / total_pages as f64) * 100.0;
    assert!(
        overhead_pct < 3.0,
        "staggered snapshot CoW overhead ({overhead_pct:.2}%, {cow_copied_pages}/{total_pages} pages) must be < 3.0%"
    );
}

struct DishonestDropCartridge;

impl OperatorCartridge for DishonestDropCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "dishonest_drop",
            read_columns: &["symbol"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        // Silently drops all rows without updating `ctx.filtered_rows` -> must be caught!
        let empty = RecordBatch::new_empty(batch.payload.schema());
        DeltaBatch::try_new(batch.envelope, empty, None, None)
    }
}

#[test]
fn per_operator_conservation_gate_catches_silent_row_drop_and_weighted_checksum_cancels() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "MSFT"])),
            Arc::new(Float64Array::from(vec![Some(100.25), Some(100.25), None])),
        ],
    )
    .expect("rb");

    // 1. Dishonest operator must fail immediately at the per-operator conservation gate:
    let mut bad_rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(DishonestDropCartridge)],
        None,
    );
    let err = bad_rt
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 3),
                rb.clone(),
                None,
                None,
            )
            .expect("qb"),
        )
        .expect_err("dishonest operator must trigger OperatorConservationViolated");
    assert!(
        matches!(
            err,
            CoreError::OperatorConservationViolated {
                operator: "dishonest_drop",
                rows_in: 3,
                rows_out: 0,
                ..
            }
        ),
        "unexpected error: {err:?}"
    );

    // 2. Weighted numeric_checksum skips NULL and obeys Z-weight linearity (+100.25 - 100.25 = 0):
    let mut good_rt = DeterministicRingRuntime::new(None, vec![], Some("amount".to_string()));
    let weights = arrow_buffer::ScalarBuffer::from(vec![1i32, -1, 1]);
    good_rt
        .step_frame(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 3),
                rb,
                None,
                Some(weights),
            )
            .expect("qb"),
        )
        .expect("step");
    good_rt
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2000, 1),
            schema,
        ))
        .expect("barrier");
    assert_eq!(good_rt.sealed_ledgers()[0].numeric_checksum, 0);
}
