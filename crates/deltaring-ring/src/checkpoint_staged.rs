//! Two-Step Staged Publish & Startup Reconciliation for [`CheckpointCoordinator`],
//! routed through [`CheckpointFs`].

use std::collections::BTreeMap;
use std::path::PathBuf;

use deltaring_core::{deterministic_hash64, CoreError, DeltaBatch, EpochIronLedger};
use deltaring_state::{CheckpointFs, FrozenGroupSnapshot, SNAPSHOT_GROUPS};

use crate::checkpoint::{
    CheckpointCoordinator, CheckpointManifest, GroupCheckpointMeta, SerializableLedger,
};
use crate::checkpoint_gc::{archive_previous_manifest, validate_manifest_upgrade_compat};
use crate::checkpoint_io::{
    read_verified_manifest, update_schema_history, update_skew_history, verify_epoch_files,
    verify_file_checksum, write_file_atomic,
};
use crate::executor::DeterministicRingRuntime;

const STAGED_PREFIX: &str = "manifest_staged_e";
const STAGED_SUFFIX: &str = ".json";

/// In-flight staged ring checkpoint awaiting downstream `sync_manifest.json` durability.
#[derive(Clone, Debug)]
pub struct StagedRingEpoch {
    pub epoch_id: u64,
    pub staged_path: PathBuf,
    pub staged_rel_path: String,
    pub(crate) next_manifest: CheckpointManifest,
    pub(crate) superseded_files: Vec<String>,
    pub(crate) persisted_group_gens: Vec<(usize, u64)>,
}

fn staged_manifest_rel(epoch_id: u64) -> String { format!("{STAGED_PREFIX}{epoch_id}{STAGED_SUFFIX}") }

fn list_staged_manifest_rels(fs: &dyn CheckpointFs) -> Result<Vec<String>, CoreError> {
    let names = fs.list_dir("").map_err(|e| CoreError::StateStore(format!("list checkpoint root: {e}")))?;
    Ok(names.into_iter().filter(|s| s.starts_with(STAGED_PREFIX) && s.ends_with(STAGED_SUFFIX)).collect())
}

fn remove_staged_rels(fs: &dyn CheckpointFs, rels: &[String]) -> Result<(), CoreError> {
    for rel in rels {
        fs.remove(rel).map_err(|e| CoreError::StateStore(format!("remove stray staged manifest {rel}: {e}")))?;
    }
    Ok(())
}

impl CheckpointCoordinator {
    /// Stages ring epoch `epoch_id` as `manifest_staged_e{epoch_id}.json` without advancing
    /// `manifest.json` or GC'ing superseded group Parquet files yet.
    pub fn stage_epoch(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        epoch_id: u64,
        source_cursor_bytes: Vec<u8>,
    ) -> Result<StagedRingEpoch, CoreError> {
        self.validate_commit_preconditions(runtime, epoch_id)?;
        let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
        let mut next_manifest = self.manifest.clone();

        let mut latest_by_group: BTreeMap<usize, &FrozenGroupSnapshot> = BTreeMap::new();
        for snap in runtime.snapshots() {
            if snap.epoch_id <= epoch_id {
                latest_by_group.insert(snap.group_idx, snap);
            }
        }

        let mut superseded_files: Vec<String> = Vec::new();
        let mut persisted_group_gens: Vec<(usize, u64)> = Vec::new();
        let wm_now = runtime.watermark_ts();
        for (group_idx, group_slot) in next_manifest.groups.iter_mut().enumerate().take(SNAPSHOT_GROUPS) {
            let cur_gen = runtime.state_shards.group_mutation_gen(group_idx);
            let is_unpersisted = runtime.state_shards.is_group_unpersisted(group_idx);
            let exact_snap = latest_by_group.get(&group_idx).copied().filter(|s| s.epoch_id == epoch_id);

            // Freeze any group holding unpersisted mutations (from Data, WatermarkHeartbeat, or
            // prior un-staged epochs) so stage_epoch NEVER stamps `epoch_id` onto stale/empty state.
            let fresh_owned;
            let snap_to_write: Option<(&FrozenGroupSnapshot, i64)> = if let Some(snap) = exact_snap {
                let snap_wm = runtime.barrier_meta().get(&snap.epoch_id).map_or(wm_now, |m| m.watermark_ts);
                Some((snap, snap_wm))
            } else if is_unpersisted
                || (group_slot.is_none() && runtime.state_shards.group_has_nonempty_shards(group_idx))
            {
                fresh_owned = runtime.state_shards.freeze_group(group_idx, epoch_id);
                Some((&fresh_owned, wm_now))
            } else if let Some(snap) = latest_by_group.get(&group_idx).copied() {
                let needs_write = group_slot.as_ref().is_none_or(|m| m.epoch_id < snap.epoch_id);
                if needs_write {
                    let snap_wm = runtime.barrier_meta().get(&snap.epoch_id).map_or(wm_now, |m| m.watermark_ts);
                    Some((snap, snap_wm))
                } else {
                    None
                }
            } else {
                None
            };

            if let Some((snap, snap_wm)) = snap_to_write {
                if snap.vnodes.is_empty() {
                    if let Some(old_meta) = group_slot.as_ref() {
                        if !old_meta.parquet_file.is_empty() {
                            superseded_files.push(old_meta.parquet_file.clone());
                        }
                    }
                    *group_slot = Some(GroupCheckpointMeta {
                        epoch_id,
                        watermark_ts: snap_wm,
                        parquet_file: String::new(),
                        checksum_u64: 0,
                    });
                } else {
                    let snap_pq = snap.to_parquet_bytes()?;
                    let snap_rel = format!("groups/group_{group_idx:02}_epoch_{epoch_id:08}.parquet");
                    write_file_atomic(self.fs.as_ref(), &snap_rel, &snap_pq)?;
                    if let Some(old_meta) = group_slot.as_ref() {
                        if !old_meta.parquet_file.is_empty() && old_meta.parquet_file != snap_rel {
                            superseded_files.push(old_meta.parquet_file.clone());
                        }
                    }
                    *group_slot = Some(GroupCheckpointMeta {
                        epoch_id,
                        watermark_ts: snap_wm,
                        parquet_file: snap_rel,
                        checksum_u64: deterministic_hash64(&snap_pq),
                    });
                }
                persisted_group_gens.push((group_idx, cur_gen));
            } else if let Some(existing) = group_slot.as_mut() {
                // Group is provably unchanged since its persisted snapshot at `existing.parquet_file`.
                existing.epoch_id = epoch_id;
                existing.watermark_ts = wm_now;
            } else {
                // Group is provably empty (zero shards and zero unpersisted mutations).
                *group_slot = Some(GroupCheckpointMeta {
                    epoch_id,
                    watermark_ts: wm_now,
                    parquet_file: String::new(),
                    checksum_u64: 0,
                });
            }
        }

        self.finish_staged_manifest(
            runtime, next_manifest, epoch_id, wm_now, Some(source_cursor_bytes), true,
            mirror_errs_before, superseded_files, persisted_group_gens,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_staged_manifest(
        &mut self, runtime: &mut DeterministicRingRuntime, mut next_manifest: CheckpointManifest,
        epoch_id: u64, wm_now: i64, source_cursor_bytes: Option<Vec<u8>>, refresh_ledgers: bool,
        mirror_errs_before: u64, superseded_files: Vec<String>, persisted_group_gens: Vec<(usize, u64)>,
    ) -> Result<StagedRingEpoch, CoreError> {
        let mut mode_b_epoch = next_manifest.mode_b_epoch;
        if let Some(store) = runtime.state_shards.mode_b() {
            if store.committed_epoch()? < epoch_id { store.commit_epoch(epoch_id)?; }
            store.flush_durable()?;
            mode_b_epoch = store.committed_epoch()?;
        }
        update_schema_history(&mut next_manifest, runtime, epoch_id)?;
        update_skew_history(&mut next_manifest, runtime, epoch_id);
        next_manifest.operator_state_fingerprints = runtime.collect_state_schema_fingerprints();
        next_manifest.committed_epoch = epoch_id;
        next_manifest.watermark_ts = wm_now;
        if let Some(cur) = source_cursor_bytes { next_manifest.source_cursor_bytes = cur; }
        if refresh_ledgers {
            next_manifest.sealed_ledgers = runtime.sealed_ledgers().iter().map(SerializableLedger::from).collect();
            next_manifest.cumulative_ledger = SerializableLedger::from(&runtime.cumulative_ledger());
        }
        next_manifest.mode_b_epoch = mode_b_epoch;
        next_manifest.next_snapshot_group = runtime.state_shards.next_group();
        next_manifest.checksum_u64 = next_manifest.compute_checksum()?;

        let staged_rel_path = staged_manifest_rel(epoch_id);
        let staged_path = self.checkpoint_dir.join(&staged_rel_path);
        let manifest_bytes = serde_json::to_vec_pretty(&next_manifest)
            .map_err(|e| CoreError::StateStore(format!("serialize staged manifest: {e}")))?;
        self.try_pre_publish_mirror_catchup(&next_manifest, None, mirror_errs_before, false, true);
        write_file_atomic(self.fs.as_ref(), &staged_rel_path, &manifest_bytes)?;
        Ok(StagedRingEpoch {
            epoch_id, staged_path, staged_rel_path, next_manifest, superseded_files, persisted_group_gens,
        })
    }

    /// Stages a no-op ring epoch advance (`epoch_id = committed_epoch + 1`) without stepping new
    /// frames, keeping `manifest.json` aligned when a passed non-2PC `InFlightEpochFence` advances
    /// `sync_manifest.json` `table_epochs[sink_key]`.
    pub fn stage_noop_epoch_advance(
        &mut self, runtime: &mut DeterministicRingRuntime, epoch_id: u64,
    ) -> Result<StagedRingEpoch, CoreError> {
        runtime.check_not_tainted()?;
        if runtime.state_shards.has_unsealed_dirty_groups() || runtime.has_unsealed_frames() {
            return Err(CoreError::StateStore("cannot stage no-op epoch advance with unsealed frames or VNode migration".into()));
        }
        if (0..SNAPSHOT_GROUPS).any(|g| runtime.state_shards.is_group_unpersisted(g)) {
            return Err(CoreError::StateStore("cannot stage no-op epoch advance with unpersisted state mutations".into()));
        }
        if epoch_id != self.manifest.committed_epoch.saturating_add(1) {
            return Err(CoreError::StateStore(format!(
                "non-contiguous no-op ring epoch advance {epoch_id} != {}", self.manifest.committed_epoch.saturating_add(1)
            )));
        }
        let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
        let mut next_manifest = self.manifest.clone();
        let wm_now = runtime.watermark_ts();
        for group_slot in next_manifest.groups.iter_mut().take(SNAPSHOT_GROUPS) {
            if let Some(existing) = group_slot.as_mut() {
                (existing.epoch_id, existing.watermark_ts) = (epoch_id, wm_now);
            } else {
                *group_slot = Some(GroupCheckpointMeta {
                    epoch_id, watermark_ts: wm_now, parquet_file: String::new(), checksum_u64: 0,
                });
            }
        }
        self.finish_staged_manifest(
            runtime, next_manifest, epoch_id, wm_now, None, false, mirror_errs_before, Vec::new(), Vec::new(),
        )
    }

    /// Removes an uncommitted staged manifest via [`CheckpointFs`].
    pub fn abort_staged_manifest(&self, staged: &StagedRingEpoch) -> Result<(), CoreError> {
        self.fs
            .remove(&staged.staged_rel_path)
            .map_err(|e| CoreError::StateStore(format!("abort staged {}: {e}", staged.staged_rel_path)))
    }

    /// Atomically publishes a previously staged ring epoch onto `manifest.json`, clears runtime
    /// checkpoint buffers, catches up any lagging mirror, and GCs superseded group files.
    pub fn publish_staged_epoch(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        staged: StagedRingEpoch,
    ) -> Result<&CheckpointManifest, CoreError> {
        let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
        archive_previous_manifest(self.fs.as_ref(), &self.manifest, self.retain_checkpoints)?;
        self.try_pre_publish_mirror_catchup(
            &staged.next_manifest,
            Some(&staged.staged_rel_path),
            mirror_errs_before,
            false,
            false,
        );
        self.fs
            .rename(&staged.staged_rel_path, "manifest.json")
            .map_err(|e| {
                CoreError::StateStore(format!(
                    "publish staged manifest {} -> manifest.json: {e}",
                    staged.staged_rel_path
                ))
            })?;

        let _ = staged.superseded_files;
        for (g, gen) in staged.persisted_group_gens {
            runtime.state_shards.confirm_group_persisted(g, gen);
        }
        self.manifest = staged.next_manifest;
        if runtime.last_sealed_epoch_id < self.manifest.committed_epoch {
            runtime.last_sealed_epoch_id = self.manifest.committed_epoch;
            runtime.current_ledger =
                EpochIronLedger::new(self.manifest.committed_epoch.saturating_add(1));
        }
        runtime.clear_after_checkpoint();
        self.maybe_catchup_lagging_mirror(mirror_errs_before);
        if !self.fs.mirror_stats().mirror_lagging {
            let _ = self.fs.remove(&staged.staged_rel_path);
        }
        self.finalize_post_publish_gc();
        Ok(&self.manifest)
    }

    /// Reconciles `manifest.json` and any leftover `manifest_staged_e*.json` against downstream
    /// `target_sync_epoch` on startup, restoring `runtime` and Mode-B to exact `target_sync_epoch`.
    pub fn reconcile_staged_on_startup(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        target_sync_epoch: u64,
    ) -> Result<u64, CoreError> {
        let existing_manifest = self.load_verified_manifest()?;
        let ring_ep = existing_manifest.as_ref().map_or(0, |m| m.committed_epoch);
        let all_staged = list_staged_manifest_rels(self.fs.as_ref())?;

        if target_sync_epoch == ring_ep {
            if let Some(ref m) = existing_manifest {
                validate_manifest_upgrade_compat(m, runtime)?;
            }
            remove_staged_rels(self.fs.as_ref(), &all_staged)?;
            if ring_ep == 0 {
                if let Some(store) = runtime.state_shards.mode_b() {
                    if store.committed_epoch()? > 0 {
                        store.recover_to_epoch(0)?;
                    }
                }
                runtime.state_shards.clear();
                runtime.clear_after_checkpoint();
                runtime.clear_tainted();
                runtime.clear_unsealed_frames();
                runtime.restore_ledgers(Vec::new(), 1);
                self.manifest = CheckpointManifest::empty(self.manifest.pipeline_id);
                return Ok(0);
            }
            if let (Some(store), Some(ref m)) = (runtime.state_shards.mode_b(), &existing_manifest) {
                if store.committed_epoch()? > m.mode_b_epoch {
                    store.recover_to_epoch(m.mode_b_epoch)?;
                }
            }
            let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
            let recovered =
                self.recover_and_catch_up(runtime, |_from, _to| Ok(Vec::<DeltaBatch>::new()))?;
            let was_lagging = self.fs.mirror_stats().mirror_lagging;
            self.maybe_catchup_lagging_mirror(mirror_errs_before);
            if (was_lagging || self.fs.is_mirrored()) && !self.fs.mirror_stats().mirror_lagging {
                let _ = remove_staged_rels(self.fs.as_ref(), &all_staged);
                self.finalize_post_publish_gc();
            }
            return Ok(recovered.committed_epoch);
        }

        if target_sync_epoch == ring_ep.saturating_add(1) {
            let expected_rel = staged_manifest_rel(target_sync_epoch);
            let exists = self
                .fs
                .exists(&expected_rel)
                .map_err(|e| CoreError::StateStore(format!("exists {expected_rel}: {e}")))?;
            if !exists {
                return Err(CoreError::StateStore(format!(
                    "ring/sync checkpoint divergence: ring_epoch={ring_ep}, target_sync_epoch={target_sync_epoch}, missing {expected_rel}"
                )));
            }
            let staged_m = read_verified_manifest(self.fs.as_ref(), &expected_rel)?;
            if staged_m.committed_epoch != target_sync_epoch {
                return Err(CoreError::StateStore(format!(
                    "staged manifest epoch {} != target_sync_epoch {target_sync_epoch}",
                    staged_m.committed_epoch
                )));
            }
            for meta in staged_m.groups.iter().flatten() {
                if !meta.parquet_file.is_empty() {
                    let _ = verify_file_checksum(
                        self.fs.as_ref(),
                        &meta.parquet_file,
                        meta.checksum_u64,
                    )?;
                }
            }
            verify_epoch_files(self.fs.as_ref(), &staged_m.committed_epoch_files)?;
            verify_epoch_files(self.fs.as_ref(), &staged_m.dlq_epoch_files)?;
            validate_manifest_upgrade_compat(&staged_m, runtime)?;
            if let Some(ref prev_m) = existing_manifest {
                archive_previous_manifest(self.fs.as_ref(), prev_m, self.retain_checkpoints)?;
            }
            let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
            let was_lagging = self.fs.mirror_stats().mirror_lagging;
            self.try_pre_publish_mirror_catchup(
                &staged_m,
                Some(&expected_rel),
                mirror_errs_before,
                true,
                false,
            );
            self.fs
                .rename(&expected_rel, "manifest.json")
                .map_err(|e| CoreError::StateStore(format!("promote staged manifest {expected_rel}: {e}")))?;
            let others: Vec<String> = all_staged.into_iter().filter(|r| r != &expected_rel).collect();
            remove_staged_rels(self.fs.as_ref(), &others)?;
            let recovered =
                self.recover_and_catch_up(runtime, |_from, _to| Ok(Vec::<DeltaBatch>::new()))?;
            self.maybe_catchup_lagging_mirror(mirror_errs_before);
            if !self.fs.mirror_stats().mirror_lagging {
                let _ = self.fs.remove(&expected_rel);
                if was_lagging || self.fs.is_mirrored() {
                    self.finalize_post_publish_gc();
                }
            }
            return Ok(recovered.committed_epoch);
        }

        Err(CoreError::StateStore(format!(
            "ring/sync checkpoint divergence: ring_epoch={ring_ep}, target_sync_epoch={target_sync_epoch}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtins::{CausalVwapCartridge, MinVolumeFilterCartridge};
    use arrow_array::{Float64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{FrameEnvelope, FrameKind};
    use deltaring_state::ScopedTempDir;
    use std::sync::Arc;

    fn sample_batch(epoch: u64, price: f64) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL"])),
                Arc::new(Float64Array::from(vec![price])),
                Arc::new(Float64Array::from(vec![10.0])),
            ],
        )
        .unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(7, 1, 0, epoch, (epoch * 1000) as i64, 1, 1), rb, None, None).unwrap()
    }

    fn sample_barrier(epoch: u64) -> DeltaBatch {
        DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 1, 0, epoch, (epoch * 1000) as i64, 1),
            Arc::new(Schema::empty()),
        )
    }

    #[test]
    fn r6_k3_reconcile_staged_validates_compat_before_promote_or_delete_and_archives_prev() {
        let dir = ScopedTempDir::new("r6_k3_reconcile_preflight");
        let mut rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(CausalVwapCartridge::new())],
            Some("vwap_factor".into()),
        );
        let mut coord = CheckpointCoordinator::new(dir.path(), 7).with_retain_checkpoints(3);

        // Commit epoch 1, then stage epoch 2 and plant an extra stray staged file.
        rt.step_frame(sample_batch(1, 100.0)).unwrap();
        rt.step_frame(sample_barrier(1)).unwrap();
        coord.commit_epoch(&mut rt, 1, 1u64.to_le_bytes().to_vec()).unwrap();
        rt.step_frame(sample_batch(2, 101.0)).unwrap();
        rt.step_frame(sample_barrier(2)).unwrap();
        let staged = coord.stage_epoch(&mut rt, 2, 2u64.to_le_bytes().to_vec()).unwrap();
        coord.fs.write_atomic("manifest_staged_e99.json", b"{}").unwrap();

        // 1. Incompatible topology on ring_ep + 1 MUST fail BEFORE renaming or deleting staged files.
        let mut rt_bad = DeterministicRingRuntime::new(
            None,
            vec![Box::new(MinVolumeFilterCartridge { min_volume: 1.0 }), Box::new(CausalVwapCartridge::new())],
            Some("vwap_factor".into()),
        );
        let err = coord.reconcile_staged_on_startup(&mut rt_bad, 2).unwrap_err();
        assert!(matches!(err, CoreError::SchemaConflict { .. }), "got {err:?}");
        let m_after_err = read_verified_manifest(coord.fs.as_ref(), "manifest.json").unwrap();
        assert_eq!(m_after_err.committed_epoch, 1, "manifest.json must stay at epoch 1");
        assert!(coord.fs.exists(&staged.staged_rel_path).unwrap(), "staged e2 must remain intact");
        assert!(coord.fs.exists("manifest_staged_e99.json").unwrap(), "stray staged must remain intact");
        assert!(!coord.fs.exists("history/manifest_e00000001.json").unwrap(), "rejected promote must not archive");

        // 2. Incompatible topology on target_sync_epoch == ring_ep MUST fail BEFORE deleting staged files.
        let err_eq = coord.reconcile_staged_on_startup(&mut rt_bad, 1).unwrap_err();
        assert!(matches!(err_eq, CoreError::SchemaConflict { .. }), "got {err_eq:?}");
        assert!(coord.fs.exists(&staged.staged_rel_path).unwrap());
        assert!(coord.fs.exists("manifest_staged_e99.json").unwrap());

        // 3. Compatible topology promotes epoch 2 AND archives epoch 1 when retain_checkpoints > 1.
        let mut rt_ok = DeterministicRingRuntime::new(
            None,
            vec![Box::new(CausalVwapCartridge::new())],
            Some("vwap_factor".into()),
        );
        assert_eq!(coord.reconcile_staged_on_startup(&mut rt_ok, 2).unwrap(), 2);
        assert!(coord.fs.exists("history/manifest_e00000001.json").unwrap());
        let archived = read_verified_manifest(coord.fs.as_ref(), "history/manifest_e00000001.json").unwrap();
        assert_eq!(archived.committed_epoch, 1);
    }
}
