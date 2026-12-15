use std::sync::Arc;

use arrow_array::{Array, Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch,
};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, EvalContext,
    IdleSourceLeaseTracker, MinVolumeFilterCartridge, OperatorCartridge, PartitionLeaseConfig,
    SchemaEvolutionAligner, IDLE_SOURCE_LEASE_MS,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore, VNodeState};

/// Custom dual-mode operator exercising Mode-A (`VNodeEntityIndex` with multi-hole retirement,
/// `f64`/`i64`/`blob` columns, `scalars_i64`, `meta_blobs`) AND Mode-B (`FjallStateStore`).
#[derive(Default)]
struct DualModeLedgerCartridge {
    eids_scratch: Vec<u32>,
}

impl OperatorCartridge for DualModeLedgerCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "dual_mode_ledger",
            read_columns: &["symbol", "vwap_factor"],
            write_columns: &["ema_vwap"],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() == 0 {
            return batch.with_column("ema_vwap", Arc::new(Float64Array::from(Vec::<f64>::new())));
        }
        let symbols = batch.col_str_view("symbol")?;
        let vwaps = batch
            .payload
            .column_by_name("vwap_factor")
            .ok_or_else(|| CoreError::ColumnNotFound("vwap_factor".into()))?
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| CoreError::TypeMismatch {
                column: "vwap_factor".into(),
                expected: "Float64",
                actual: "other".into(),
            })?
            .clone();
        let tags_opt = batch.payload.column_by_name("tag").and_then(|c| {
            c.as_any().downcast_ref::<StringViewArray>().cloned()
        });
        let regions_opt = batch.payload.column_by_name("region").and_then(|c| {
            c.as_any().downcast_ref::<StringViewArray>().cloned()
        });

        state.index.resolve_str_views(&symbols, &mut self.eids_scratch);
        let mut ema_col = state.take_f64_col("ema_vwap");
        let mut hits_col = state.take_i64_col("hits");
        let mut tag_col = state.take_blob_col("last_tag");
        let eids = &self.eids_scratch;

        let mut mode_b_updates: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let out_ema = batch.map_valid_rows_f64(|row, _w| {
            let eid = eids[row];
            let prev_hits = hits_col.get(eid);
            let next_hits = prev_hits + 1;
            let v = vwaps.value(row);
            let next_ema = if prev_hits == 0 {
                v
            } else {
                0.7 * ema_col.get(eid) + 0.3 * v
            };
            ema_col.write(eid, next_ema);
            hits_col.write(eid, next_hits);

            let tag_str = tags_opt
                .as_ref()
                .and_then(|t| (!t.is_null(row)).then(|| t.value(row)))
                .unwrap_or("v1_default");
            let region_str = regions_opt
                .as_ref()
                .and_then(|r| (!r.is_null(row)).then(|| r.value(row)))
                .unwrap_or("global");
            let combined = format!("{tag_str}:{region_str}:ep{}", ctx.epoch_id);
            tag_col.write_bytes(eid, combined.as_bytes());

            let sym_bytes = symbols.value(row).as_bytes().to_vec();
            let mut val_bytes = Vec::with_capacity(16);
            val_bytes.extend_from_slice(&next_hits.to_le_bytes());
            val_bytes.extend_from_slice(&next_ema.to_bits().to_le_bytes());
            mode_b_updates.push((sym_bytes, val_bytes));
            next_ema
        });

        state.put_f64_col("ema_vwap", ema_col);
        state.put_i64_col("hits", hits_col);
        state.put_blob_col("last_tag", tag_col);

        // Exercise non-descending multi-hole retirement on epoch 4 & 21:
        if (ctx.epoch_id == 4 || ctx.epoch_id == 21) && state.index.high_water_mark() >= 3 {
            let _ = state.retire_entity(0);
            let _ = state.retire_entity(2);
        }

        let prev_sum = state.get_scalar_i64("epoch_sum").unwrap_or(0);
        state.set_scalar_i64("epoch_sum", prev_sum + ctx.epoch_id as i64);
        state.set_meta_blob(
            "last_cursor",
            Arc::from(format!("ep:{}:wm:{}", ctx.epoch_id, ctx.watermark_ts).as_bytes()),
        );

        if let Some(store) = state.mode_b() {
            let refs: Vec<(&[u8], Option<&[u8]>)> = mode_b_updates
                .iter()
                .map(|(k, v)| (k.as_slice(), Some(v.as_slice())))
                .collect();
            store.write_batch(state.vnode_id, state.slot_id, &refs)?;
        }

        batch.with_column("ema_vwap", Arc::new(out_ema))
    }

    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        watermark_ts: i64,
        _vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        let prev = state.get_scalar_i64("wm_seen_sum").unwrap_or(0);
        state.set_scalar_i64("wm_seen_sum", prev.wrapping_add(watermark_ts));
        state.set_scalar_i64("last_wm", watermark_ts);
        Ok(Vec::new())
    }
}

fn schema_v1() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn schema_v2() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("tag", DataType::Utf8View, true),
    ]))
}

fn schema_v3() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("tag", DataType::Utf8View, true),
        Field::new("region", DataType::Utf8View, true),
    ]))
}

const FJALL_CACHE_BYTES: u64 = 4 * 1024 * 1024;
const TEST_VNODES: &[u16] = &[0, 3, 7, 15, 22, 31, 32, 35];

fn build_epoch_frames(epoch_id: u64) -> Vec<DeltaBatch> {
    let mut frames = Vec::new();
    // Out-of-order lower frame watermark at epoch 6 to verify watermark seeding at min_group_epoch!
    let wm = if epoch_id == 6 {
        500
    } else {
        (epoch_id as i64) * 1_000
    };

    if epoch_id == 3 {
        let env = FrameEnvelope::new_control(FrameKind::SchemaEvolution, 7, 1, 0, epoch_id, wm, 2);
        frames.push(DeltaBatch::new_control(env, schema_v2()));
    } else if epoch_id == 20 {
        let env = FrameEnvelope::new_control(FrameKind::SchemaEvolution, 7, 1, 0, epoch_id, wm, 3);
        frames.push(DeltaBatch::new_control(env, schema_v3()));
    }

    let schema_ver = if epoch_id >= 20 {
        3
    } else if epoch_id >= 3 {
        2
    } else {
        1
    };

    for &vid in TEST_VNODES {
        let syms = if epoch_id == 5 || epoch_id == 22 {
            vec![
                format!("NEW_A_v{vid}_e{epoch_id}"),
                format!("NEW_B_v{vid}_e{epoch_id}"),
                format!("SYM_1_v{vid}"),
                format!("SYM_3_v{vid}"),
            ]
        } else {
            vec![
                format!("SYM_0_v{vid}"),
                format!("SYM_1_v{vid}"),
                format!("SYM_2_v{vid}"),
                format!("SYM_3_v{vid}"),
            ]
        };
        let dirty_price = (epoch_id + u64::from(vid)).is_multiple_of(7);
        let prices = vec![
            format!("{:.2}", 100.0 + epoch_id as f64 + f64::from(vid) * 0.1),
            if dirty_price {
                "CORRUPT_PX".to_string()
            } else {
                format!("{:.2}", 105.0 + epoch_id as f64)
            },
            format!("{:.2}", 110.0 + epoch_id as f64),
            format!("{:.2}", 115.0 + epoch_id as f64),
        ];
        // Row 2 has volume 2.0 < 5.0 -> filtered by MinVolumeFilterCartridge
        let vols = vec![10.0, 12.0, 2.0, 25.0];

        let batch = match schema_ver {
            1 => RecordBatch::try_new(
                schema_v1(),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(StringViewArray::from(prices)),
                    Arc::new(Float64Array::from(vols)),
                ],
            )
            .expect("v1 batch"),
            2 => RecordBatch::try_new(
                schema_v2(),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(StringViewArray::from(prices)),
                    Arc::new(Float64Array::from(vols)),
                    Arc::new(StringViewArray::from(vec![
                        Some("alpha"),
                        Some("beta"),
                        None,
                        Some("gamma"),
                    ])),
                ],
            )
            .expect("v2 batch"),
            _ => RecordBatch::try_new(
                schema_v3(),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(StringViewArray::from(prices)),
                    Arc::new(Float64Array::from(vols)),
                    Arc::new(StringViewArray::from(vec![
                        Some("alpha"),
                        Some("beta"),
                        None,
                        Some("gamma"),
                    ])),
                    Arc::new(StringViewArray::from(vec![
                        Some("us"),
                        Some("eu"),
                        Some("apac"),
                        None,
                    ])),
                ],
            )
            .expect("v3 batch"),
        };

        let env = FrameEnvelope::new_data(7, 1, vid, epoch_id, wm, schema_ver, batch.num_rows() as u32);
        frames.push(DeltaBatch::try_new(env, batch, None, None).expect("data frame"));

        let hb_env = FrameEnvelope::new_control(
            FrameKind::WatermarkHeartbeat,
            7,
            1,
            vid,
            epoch_id,
            wm,
            schema_ver,
        );
        frames.push(DeltaBatch::new_control(hb_env, schema_v1()));
    }

    let barrier_env = FrameEnvelope::new_control(
        FrameKind::EpochBarrier,
        7,
        1,
        0,
        epoch_id,
        wm,
        schema_ver,
    );
    frames.push(DeltaBatch::new_control(barrier_env, schema_v1()));
    frames
}

fn build_runtime(store: Arc<dyn StateStore>) -> DeterministicRingRuntime {
    let aligner = SchemaEvolutionAligner::new(schema_v1(), 1).expect("v1 aligner");
    let ops: Vec<Box<dyn OperatorCartridge>> = vec![
        Box::new(MinVolumeFilterCartridge { min_volume: 5.0 }),
        Box::new(CausalVwapCartridge::new()),
        Box::new(DualModeLedgerCartridge::default()),
    ];
    DeterministicRingRuntime::new(Some(aligner), ops, Some("ema_vwap".into())).with_mode_b(store)
}

fn replay_range(start_epoch: u64, end_epoch: u64) -> Result<Vec<DeltaBatch>, CoreError> {
    let mut frames = Vec::new();
    for ep in start_epoch..=end_epoch {
        frames.extend(build_epoch_frames(ep));
    }
    Ok(frames)
}

fn assert_runtimes_bit_exact(
    label: &str,
    ref_rt: &DeterministicRingRuntime,
    ref_store: &dyn StateStore,
    cand_rt: &DeterministicRingRuntime,
    cand_coord: &CheckpointCoordinator,
    cand_store: &dyn StateStore,
) {
    assert_eq!(
        cand_rt.sealed_ledgers(), ref_rt.sealed_ledgers(),
        "[{label}] sealed_ledgers diverged"
    );
    assert_eq!(
        cand_rt.watermark_ts(),
        ref_rt.watermark_ts(),
        "[{label}] watermark_ts diverged"
    );
    assert_eq!(
        cand_coord
            .export_all_committed_parquet(cand_rt.committed_batches())
            .expect("cand pq"),
        ref_rt.export_committed_parquet().expect("ref pq"),
        "[{label}] committed Parquet bytes diverged"
    );
    assert_eq!(
        cand_coord
            .total_dlq_rows(cand_rt.aux_dlq_batches())
            .expect("cand dlq"),
        ref_rt.aux_dlq_batches().iter().map(|b| b.num_rows()).sum::<usize>(),
        "[{label}] DLQ row count diverged"
    );

    // Compare Mode-A state across every VNode and every operator slot (0, 1, 2):
    for &vid in TEST_VNODES {
        let r_sh = ref_rt.state_shards.shard(vid).expect("ref shard");
        let c_sh = cand_rt.state_shards.shard(vid).expect("cand shard");
        for slot_idx in 0..=2 {
            let rs = r_sh.slot(slot_idx).expect("ref slot");
            let cs = c_sh.slot(slot_idx).expect("cand slot");
            assert_eq!(
                cs.index.high_water_mark(),
                rs.index.high_water_mark(),
                "[{label}] vnode={vid} slot={slot_idx} hwm mismatch"
            );
            assert_eq!(
                cs.index.active_entities(),
                rs.index.active_entities(),
                "[{label}] vnode={vid} slot={slot_idx} active_entities mismatch"
            );
            for eid in 0..rs.index.high_water_mark() {
                assert_eq!(
                    cs.index.is_occupied(eid),
                    rs.index.is_occupied(eid),
                    "[{label}] vnode={vid} slot={slot_idx} eid={eid} occupied mismatch"
                );
                assert_eq!(
                    cs.index.entity_key(eid),
                    rs.index.entity_key(eid),
                    "[{label}] vnode={vid} slot={slot_idx} eid={eid} key mismatch"
                );
                for fcol in ["sum_pv", "sum_v", "ema_vwap"] {
                    assert_eq!(
                        cs.get_f64_col(fcol).map(|c| c.get(eid).to_bits()),
                        rs.get_f64_col(fcol).map(|c| c.get(eid).to_bits()),
                        "[{label}] vnode={vid} slot={slot_idx} eid={eid} f64 {fcol} mismatch"
                    );
                }
                assert_eq!(
                    cs.get_i64_col("hits").map(|c| c.get(eid)),
                    rs.get_i64_col("hits").map(|c| c.get(eid)),
                    "[{label}] vnode={vid} slot={slot_idx} eid={eid} hits mismatch"
                );
                assert_eq!(
                    cs.get_blob_col("last_tag").and_then(|c| c.get_bytes(eid)),
                    rs.get_blob_col("last_tag").and_then(|c| c.get_bytes(eid)),
                    "[{label}] vnode={vid} slot={slot_idx} eid={eid} last_tag mismatch"
                );
            }
            for sc in ["epoch_sum", "wm_seen_sum", "last_wm"] {
                assert_eq!(
                    cs.get_scalar_i64(sc),
                    rs.get_scalar_i64(sc),
                    "[{label}] vnode={vid} slot={slot_idx} scalar {sc} mismatch"
                );
            }
            assert_eq!(
                cs.get_meta_blob("last_cursor"),
                rs.get_meta_blob("last_cursor"),
                "[{label}] vnode={vid} slot={slot_idx} meta_blob mismatch"
            );
        }

        // Compare Mode-B FjallStateStore committed KV state:
        let r_kv = ref_store.prefix_scan(vid, 2, b"").expect("ref prefix_scan");
        let c_kv = cand_store.prefix_scan(vid, 2, b"").expect("cand prefix_scan");
        assert_eq!(c_kv, r_kv, "[{label}] vnode={vid} Mode-B FjallStateStore diverged");
    }
}

#[test]
fn kill9_crash_restart_recovery_matches_reference_run_100_percent_bit_exact() {
    const TOTAL_EPOCHS: u64 = 40;

    // 1. Uninterrupted 40-epoch reference run:
    let ref_dir = ScopedTempDir::new("m3_reference");
    let ref_store: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(ref_dir.join("fjall"), FJALL_CACHE_BYTES).expect("open ref fjall"));
    let mut ref_rt = build_runtime(Arc::clone(&ref_store));
    for ep in 1..=TOTAL_EPOCHS {
        for frame in build_epoch_frames(ep) {
            ref_rt.step_frame(frame).expect("ref step");
        }
    }

    // Scenario (a): Mid-epoch E=5 crash (before 32 groups snapshotted, dirty Mode-A & Mode-B RAM,
    // AND recover onto the SAME dirty runtime to verify clean-slate clear of None-group shards).
    {
        let dir = ScopedTempDir::new("m3_crash_a_e5");
        let fjall_dir = dir.join("fjall");
        let ckpt_dir = dir.join("ckpt");
        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("fjall"));
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);

        for ep in 1..=4 {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("step");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
            assert!(rt.snapshots().is_empty(), "snapshots must drain after commit");
            assert!(rt.committed_batches().is_empty(), "committed_batches must drain after commit");
            assert!(rt.aux_dlq_batches().is_empty(), "aux_dlq_batches must drain after commit");
        }
        // Dirty partial E=5 writes (no EpochBarrier, no commit_epoch):
        for frame in build_epoch_frames(5).into_iter().take(4) {
            rt.step_frame(frame).expect("dirty partial e5");
        }

        // Recover directly onto the dirty runtime (simulating warm restart / clean-slate check):
        let manifest = coord
            .recover_and_catch_up(&mut rt, replay_range)
            .expect("recover a");
        assert_eq!(manifest.committed_epoch, 4);
        assert_eq!(manifest.min_group_epoch(), 0);
        assert!(rt.committed_batches().is_empty(), "recovery must not bloat committed_batches RAM");

        for ep in 5..=TOTAL_EPOCHS {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("resume a");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit a");
            assert!(rt.snapshots().is_empty());
            assert!(rt.committed_batches().is_empty());
        }
        assert_runtimes_bit_exact("scenario_a_e5", &ref_rt, ref_store.as_ref(), &rt, &coord, store.as_ref());
    }

    // Scenario (b): Torn-crash injection right AFTER FjallStateStore::commit_epoch(12) succeeds
    // on disk BEFORE manifest.json renames 11 -> 12!
    {
        let dir = ScopedTempDir::new("m3_crash_b_torn_e12");
        let fjall_dir = dir.join("fjall");
        let ckpt_dir = dir.join("ckpt");
        {
            let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("fjall"));
            let mut rt = build_runtime(Arc::clone(&store));
            let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
            for ep in 1..=11 {
                for frame in build_epoch_frames(ep) {
                    rt.step_frame(frame).expect("step");
                }
                coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
            }
            // Execute full Epoch 12 including EpochBarrier -> FjallStateStore::commit_epoch(12)
            // succeeds on disk, then SIMULATE kill -9 BEFORE coord.commit_epoch(12)!
            for frame in build_epoch_frames(12) {
                rt.step_frame(frame).expect("torn e12");
            }
            assert_eq!(store.committed_epoch().expect("mode_b ep"), 12);
            assert_eq!(coord.manifest().committed_epoch, 11);
        }

        // Fresh process restart: reopen FjallStateStore from disk (at epoch 12!), recover to 11:
        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("reopen fjall"));
        assert_eq!(store.committed_epoch().expect("pre-heal ep"), 12);
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
        let manifest = coord
            .recover_and_catch_up(&mut rt, replay_range)
            .expect("recover torn b");
        assert_eq!(manifest.committed_epoch, 11);
        assert_eq!(store.committed_epoch().expect("post-heal ep"), 11);

        for ep in 12..=TOTAL_EPOCHS {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("resume b");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit b");
        }
        assert_runtimes_bit_exact("scenario_b_torn_e12", &ref_rt, ref_store.as_ref(), &rt, &coord, store.as_ref());
    }

    // Scenario (c): Mid-epoch E=23 crash after SchemaEvolution(v3) at E=20.
    {
        let dir = ScopedTempDir::new("m3_crash_c_e23");
        let fjall_dir = dir.join("fjall");
        let ckpt_dir = dir.join("ckpt");
        {
            let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("fjall"));
            let mut rt = build_runtime(Arc::clone(&store));
            let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
            for ep in 1..=22 {
                for frame in build_epoch_frames(ep) {
                    rt.step_frame(frame).expect("step");
                }
                coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
            }
            for frame in build_epoch_frames(23).into_iter().take(5) {
                rt.step_frame(frame).expect("dirty e23");
            }
        }

        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("reopen fjall"));
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
        let manifest = coord
            .recover_and_catch_up(&mut rt, replay_range)
            .expect("recover c");
        assert_eq!(manifest.committed_epoch, 22);
        assert_eq!(manifest.active_schema_ver, 3);

        for ep in 23..=TOTAL_EPOCHS {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("resume c");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit c");
        }
        assert_runtimes_bit_exact("scenario_c_e23", &ref_rt, ref_store.as_ref(), &rt, &coord, store.as_ref());
    }

    // Scenario (d): Crash after E=36 (past full 32-group wrap-around where min_group_epoch == 5 > 3,
    // proving pre-min-epoch SchemaEvolution v1->v2 at E=3 survives via schema_history, v2->v3 replays
    // at E=20, watermark seeding handles out-of-order E=6, old group files are GC'd, and catch-up
    // replays ONLY epochs 6..=36!).
    {
        let dir = ScopedTempDir::new("m3_crash_d_wrap_e36");
        let fjall_dir = dir.join("fjall");
        let ckpt_dir = dir.join("ckpt");
        {
            let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("fjall"));
            let mut rt = build_runtime(Arc::clone(&store));
            let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
            for ep in 1..=36 {
                for frame in build_epoch_frames(ep) {
                    rt.step_frame(frame).expect("step");
                }
                coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
                assert!(rt.snapshots().is_empty());
                assert!(rt.committed_batches().is_empty());
            }
            // Verify superseded group Parquet files (epochs 1..=4) were garbage-collected from disk
            // while replacement snapshots (epochs 33..=36) remain intact!
            for g in 0..4usize {
                let old_ep = (g + 1) as u64;
                let new_ep = (g + 33) as u64;
                let old_path = ckpt_dir.join(format!("groups/group_{g:02}_epoch_{old_ep:08}.parquet"));
                let new_path = ckpt_dir.join(format!("groups/group_{g:02}_epoch_{new_ep:08}.parquet"));
                assert!(!old_path.exists(), "superseded snapshot {} must be GC'd", old_path.display());
                assert!(new_path.exists(), "current snapshot {} must exist", new_path.display());
            }
            // Dirty partial E=37 before crash:
            for frame in build_epoch_frames(37).into_iter().take(3) {
                rt.step_frame(frame).expect("dirty e37");
            }
        }

        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("reopen fjall"));
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 7);
        let mut observed_replay_range = None;
        let manifest = coord
            .recover_and_catch_up(&mut rt, |start, end| {
                observed_replay_range = Some((start, end));
                replay_range(start, end)
            })
            .expect("recover d");
        assert_eq!(manifest.committed_epoch, 36);
        assert_eq!(manifest.min_group_epoch(), 5);
        assert_eq!(
            observed_replay_range,
            Some((6, 36)),
            "staggered wrap-around catch-up must replay ONLY (min_group_epoch + 1)..=E"
        );

        for ep in 37..=TOTAL_EPOCHS {
            for frame in build_epoch_frames(ep) {
                rt.step_frame(frame).expect("resume d");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit d");
        }
        assert_runtimes_bit_exact("scenario_d_wrap_e36", &ref_rt, ref_store.as_ref(), &rt, &coord, store.as_ref());
    }
}

#[test]
fn broadcast_vnode_watermark_fanout_and_lockstep_catchup_converge_bit_exact() {
    const TOTAL_EPOCHS: u64 = 10;

    fn build_broadcast_epoch_frames(epoch_id: u64) -> Vec<DeltaBatch> {
        let mut frames = Vec::new();
        let wm = (epoch_id as i64) * 1_000;
        for &vid in TEST_VNODES {
            let batch = RecordBatch::try_new(
                schema_v1(),
                vec![
                    Arc::new(StringViewArray::from(vec![
                        format!("SYM_0_v{vid}"),
                        format!("SYM_1_v{vid}"),
                    ])),
                    Arc::new(StringViewArray::from(vec![
                        format!("{:.2}", 100.0 + epoch_id as f64),
                        format!("{:.2}", 105.0 + epoch_id as f64),
                    ])),
                    Arc::new(Float64Array::from(vec![10.0, 20.0])),
                ],
            )
            .expect("batch");
            let env = FrameEnvelope::new_data(9, 1, vid, epoch_id, wm, 1, 2);
            frames.push(DeltaBatch::try_new(env, batch, None, None).expect("data"));
        }

        // Emit a single BROADCAST_VNODE heartbeat via IdleSourceLeaseTracker (vnode_id = 0)
        // that must fan out deterministically across EVERY active VNode in TEST_VNODES!
        let mut tracker = IdleSourceLeaseTracker::new(IDLE_SOURCE_LEASE_MS);
        tracker.register_partition(PartitionLeaseConfig {
            pipeline_id: 9,
            table_id: 1,
            vnode_id: 0,
            schema_ver: 1,
            empty_schema: schema_v1(),
            now_mono_ms: 0,
            initial_watermark_ts: 0,
        });
        let mut hbs = tracker.emit_due_broadcast_heartbeats(IDLE_SOURCE_LEASE_MS + 10, wm + 500, epoch_id);
        assert_eq!(hbs.len(), 1);
        assert_ne!(hbs[0].envelope.flags & frame_flags::BROADCAST_VNODE, 0);
        frames.push(hbs.remove(0));

        let barrier_env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 9, 1, 0, epoch_id, wm + 500, 1);
        frames.push(DeltaBatch::new_control(barrier_env, schema_v1()));
        frames
    }

    let ref_dir = ScopedTempDir::new("m3_bcast_ref");
    let ref_store: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(ref_dir.join("fjall"), FJALL_CACHE_BYTES).expect("ref fjall"));
    let mut ref_rt = build_runtime(Arc::clone(&ref_store));
    for ep in 1..=TOTAL_EPOCHS {
        for f in build_broadcast_epoch_frames(ep) {
            ref_rt.step_frame(f).expect("ref step");
        }
    }
    // Every active VNode must have received all 10 broadcast watermarks!
    let expected_wm_sum: i64 = (1..=TOTAL_EPOCHS).map(|ep| (ep as i64) * 1_000 + 500).sum();
    for &vid in TEST_VNODES {
        let s = ref_rt.state_shards.shard(vid).unwrap().slot(2).unwrap();
        assert_eq!(s.get_scalar_i64("wm_seen_sum"), Some(expected_wm_sum), "vnode={vid}");
    }

    // Crash after epoch 6 and recover with staggered catch-up + Mode-B lockstep verification:
    let dir = ScopedTempDir::new("m3_bcast_crash");
    let fjall_dir = dir.join("fjall");
    let ckpt_dir = dir.join("ckpt");
    {
        let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("fjall"));
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 9);
        for ep in 1..=6 {
            for f in build_broadcast_epoch_frames(ep) {
                rt.step_frame(f).expect("step");
            }
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
        }
    }

    let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, FJALL_CACHE_BYTES).expect("reopen fjall"));
    let mut rt = build_runtime(Arc::clone(&store));
    let mut coord = CheckpointCoordinator::new(&ckpt_dir, 9);
    let manifest = coord
        .recover_and_catch_up(&mut rt, |start, end| {
            let mut frames = Vec::new();
            for ep in start..=end {
                frames.extend(build_broadcast_epoch_frames(ep));
            }
            Ok(frames)
        })
        .expect("recover broadcast");
    assert_eq!(manifest.committed_epoch, 6);

    for ep in 7..=TOTAL_EPOCHS {
        for f in build_broadcast_epoch_frames(ep) {
            rt.step_frame(f).expect("resume");
        }
        coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).expect("commit");
    }
    assert_runtimes_bit_exact("broadcast_vnode_catchup", &ref_rt, ref_store.as_ref(), &rt, &coord, store.as_ref());
}
