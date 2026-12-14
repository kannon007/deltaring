//! Two-Step Staged Publish & Startup Reconciliation for [`CheckpointCoordinator`].
//!
//! Eliminates SIGKILL split-brain between stateful `DeterministicRingRuntime` checkpoints
//! (`ring/t{ord}/manifest.json`) and downstream connector manifests (`sync_manifest.json`):
//! 1. [`CheckpointCoordinator::stage_epoch`] writes touched group Parquet snapshots, carries
//!    forward untouched/empty groups so `min_group_epoch() == committed_epoch == E+1`, flushes
//!    Mode-B, and atomically writes `manifest_staged_e{E+1}.json` leaving `manifest.json` at `E`.
//! 2. After `sync_manifest.json` commits `E+1`, [`CheckpointCoordinator::publish_staged_epoch`]
//!    atomically renames `manifest_staged_e{E+1}.json` -> `manifest.json` + `sync_parent_dir`
//!    and garbage-collects superseded group files.
//! 3. On restart, [`CheckpointCoordinator::reconcile_staged_on_startup`] reconciles `ring_ep`
//!    against `target_sync_epoch` deterministically (rolling back Mode-B on `==`, promoting
//!    verified staged manifest on `+1`, or failing fast on divergence).

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use deltaring_core::{deterministic_hash64, CoreError, DeltaBatch};
use deltaring_state::{sync_parent_dir, FrozenGroupSnapshot, SNAPSHOT_GROUPS};

use crate::checkpoint::{
    CheckpointCoordinator, CheckpointManifest, GroupCheckpointMeta, SerializableLedger,
};
use crate::checkpoint_gc::archive_previous_manifest;
use crate::checkpoint_io::{verify_file_checksum, write_file_atomic};
use crate::executor::DeterministicRingRuntime;

const STAGED_PREFIX: &str = "manifest_staged_e";
const STAGED_SUFFIX: &str = ".json";

/// In-flight staged ring checkpoint awaiting downstream `sync_manifest.json` durability.
#[derive(Clone, Debug)]
pub struct StagedRingEpoch {
    pub epoch_id: u64,
    pub staged_path: PathBuf,
    pub(crate) next_manifest: CheckpointManifest,
    pub(crate) superseded_files: Vec<String>,
}

fn staged_manifest_path(checkpoint_dir: &std::path::Path, epoch_id: u64) -> PathBuf {
    checkpoint_dir.join(format!("{STAGED_PREFIX}{epoch_id}{STAGED_SUFFIX}"))
}

fn list_staged_manifest_paths(checkpoint_dir: &std::path::Path) -> Result<Vec<PathBuf>, CoreError> {
    let entries = match fs::read_dir(checkpoint_dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(CoreError::StateStore(format!(
                "read_dir {}: {e}",
                checkpoint_dir.display()
            )));
        }
    };
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| CoreError::StateStore(format!("read_dir entry: {e}")))?;
        let name = entry.file_name();
        if let Some(s) = name.to_str() {
            if s.starts_with(STAGED_PREFIX) && s.ends_with(STAGED_SUFFIX) {
                out.push(entry.path());
            }
        }
    }
    out.sort();
    Ok(out)
}

fn remove_staged_files(paths: &[PathBuf]) -> Result<(), CoreError> {
    for p in paths {
        match fs::remove_file(p) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => {
                return Err(CoreError::StateStore(format!(
                    "remove stray staged manifest {}: {e}",
                    p.display()
                )));
            }
        }
    }
    Ok(())
}

impl CheckpointCoordinator {
    /// Stages ring epoch `epoch_id` onto disk as `manifest_staged_e{epoch_id}.json` without
    /// advancing `manifest.json` or GC'ing superseded group Parquet files yet.
    ///
    /// Guarantees `next_manifest.min_group_epoch() == epoch_id` on EVERY epoch (including Epoch 1)
    /// by writing touched non-empty groups, marking empty groups with `parquet_file: ""`, and
    /// carrying forward unchanged group files at `epoch_id`.
    pub fn stage_epoch(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        epoch_id: u64,
        source_cursor_bytes: Vec<u8>,
    ) -> Result<StagedRingEpoch, CoreError> {
        self.validate_commit_preconditions(runtime, epoch_id)?;
        let mut next_manifest = self.manifest.clone();

        let mut latest_by_group: BTreeMap<usize, &FrozenGroupSnapshot> = BTreeMap::new();
        for snap in runtime.snapshots() {
            if snap.epoch_id <= epoch_id {
                latest_by_group.insert(snap.group_idx, snap);
            }
        }

        let mut superseded_files: Vec<String> = Vec::new();
        let wm_now = runtime.watermark_ts();
        for group_idx in 0..SNAPSHOT_GROUPS {
            if let Some(snap) = latest_by_group.get(&group_idx) {
                let snap_wm = runtime
                    .barrier_meta()
                    .get(&snap.epoch_id)
                    .map_or(wm_now, |m| m.watermark_ts);
                if snap.vnodes.is_empty() {
                    if let Some(old_meta) = next_manifest.groups[group_idx].as_ref() {
                        if !old_meta.parquet_file.is_empty() {
                            superseded_files.push(old_meta.parquet_file.clone());
                        }
                    }
                    next_manifest.groups[group_idx] = Some(GroupCheckpointMeta {
                        epoch_id,
                        watermark_ts: snap_wm,
                        parquet_file: String::new(),
                        checksum_u64: 0,
                    });
                } else {
                    let snap_pq = snap.to_parquet_bytes()?;
                    let snap_rel = format!("groups/group_{group_idx:02}_epoch_{epoch_id:08}.parquet");
                    write_file_atomic(&self.checkpoint_dir.join(&snap_rel), &snap_pq)?;
                    if let Some(old_meta) = next_manifest.groups[group_idx].as_ref() {
                        if !old_meta.parquet_file.is_empty() && old_meta.parquet_file != snap_rel {
                            superseded_files.push(old_meta.parquet_file.clone());
                        }
                    }
                    next_manifest.groups[group_idx] = Some(GroupCheckpointMeta {
                        epoch_id,
                        watermark_ts: snap_wm,
                        parquet_file: snap_rel,
                        checksum_u64: deterministic_hash64(&snap_pq),
                    });
                }
            } else if let Some(existing) = next_manifest.groups[group_idx].as_mut() {
                existing.epoch_id = epoch_id;
                existing.watermark_ts = wm_now;
            } else {
                next_manifest.groups[group_idx] = Some(GroupCheckpointMeta {
                    epoch_id,
                    watermark_ts: wm_now,
                    parquet_file: String::new(),
                    checksum_u64: 0,
                });
            }
        }

        let mut mode_b_epoch = next_manifest.mode_b_epoch;
        if let Some(store) = runtime.state_shards.mode_b() {
            if store.committed_epoch()? < epoch_id {
                store.commit_epoch(epoch_id)?;
            }
            store.flush_durable()?;
            mode_b_epoch = store.committed_epoch()?;
        }

        Self::update_schema_history(&mut next_manifest, runtime, epoch_id)?;
        Self::update_skew_history(&mut next_manifest, runtime, epoch_id);
        next_manifest.operator_state_fingerprints = runtime.collect_state_schema_fingerprints();

        next_manifest.committed_epoch = epoch_id;
        next_manifest.watermark_ts = wm_now;
        next_manifest.source_cursor_bytes = source_cursor_bytes;
        next_manifest.sealed_ledgers = runtime
            .sealed_ledgers()
            .iter()
            .map(SerializableLedger::from)
            .collect();
        next_manifest.cumulative_ledger = SerializableLedger::from(&runtime.cumulative_ledger());
        next_manifest.mode_b_epoch = mode_b_epoch;
        next_manifest.next_snapshot_group = runtime.state_shards.next_group();
        next_manifest.checksum_u64 = next_manifest.compute_checksum()?;

        let staged_path = staged_manifest_path(&self.checkpoint_dir, epoch_id);
        let manifest_bytes = serde_json::to_vec_pretty(&next_manifest)
            .map_err(|e| CoreError::StateStore(format!("serialize staged manifest: {e}")))?;
        write_file_atomic(&staged_path, &manifest_bytes)?;

        Ok(StagedRingEpoch {
            epoch_id,
            staged_path,
            next_manifest,
            superseded_files,
        })
    }

    /// Atomically publishes a previously staged ring epoch onto `manifest.json`, clears runtime
    /// checkpoint buffers, and GCs superseded group files.
    pub fn publish_staged_epoch(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        staged: StagedRingEpoch,
    ) -> Result<&CheckpointManifest, CoreError> {
        archive_previous_manifest(&self.checkpoint_dir, &self.manifest, self.retain_checkpoints)?;
        let dst = self.manifest_path();
        fs::rename(&staged.staged_path, &dst).map_err(|e| {
            CoreError::StateStore(format!(
                "publish staged manifest {} -> {}: {e}",
                staged.staged_path.display(),
                dst.display()
            ))
        })?;
        sync_parent_dir(&dst)
            .map_err(|e| CoreError::StateStore(format!("sync_parent_dir {}: {e}", dst.display())))?;

        let _ = staged.superseded_files;
        self.manifest = staged.next_manifest;
        runtime.clear_after_checkpoint();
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
        let manifest_path = self.manifest_path();
        let existing_manifest = if manifest_path.exists() {
            let raw = fs::read(&manifest_path)
                .map_err(|e| CoreError::StateStore(format!("read manifest.json: {e}")))?;
            let m: CheckpointManifest = serde_json::from_slice(&raw)
                .map_err(|e| CoreError::StateStore(format!("parse manifest.json: {e}")))?;
            m.verify_checksum()?;
            Some(m)
        } else {
            None
        };
        let ring_ep = existing_manifest.as_ref().map_or(0, |m| m.committed_epoch);
        let all_staged = list_staged_manifest_paths(&self.checkpoint_dir)?;

        if target_sync_epoch == ring_ep {
            remove_staged_files(&all_staged)?;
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
            let recovered =
                self.recover_and_catch_up(runtime, |_from, _to| Ok(Vec::<DeltaBatch>::new()))?;
            return Ok(recovered.committed_epoch);
        }

        if target_sync_epoch == ring_ep.saturating_add(1) {
            let expected = staged_manifest_path(&self.checkpoint_dir, target_sync_epoch);
            if !expected.exists() {
                return Err(CoreError::StateStore(format!(
                    "ring/sync checkpoint divergence: ring_epoch={ring_ep}, target_sync_epoch={target_sync_epoch}, missing {}",
                    expected.display()
                )));
            }
            let raw = fs::read(&expected)
                .map_err(|e| CoreError::StateStore(format!("read {}: {e}", expected.display())))?;
            let staged_m: CheckpointManifest = serde_json::from_slice(&raw)
                .map_err(|e| CoreError::StateStore(format!("parse {}: {e}", expected.display())))?;
            staged_m.verify_checksum()?;
            if staged_m.committed_epoch != target_sync_epoch {
                return Err(CoreError::StateStore(format!(
                    "staged manifest epoch {} != target_sync_epoch {target_sync_epoch}",
                    staged_m.committed_epoch
                )));
            }
            for meta in staged_m.groups.iter().flatten() {
                if !meta.parquet_file.is_empty() {
                    let _ = verify_file_checksum(
                        &self.checkpoint_dir.join(&meta.parquet_file),
                        meta.checksum_u64,
                    )?;
                }
            }
            fs::rename(&expected, &manifest_path).map_err(|e| {
                CoreError::StateStore(format!("promote staged manifest {}: {e}", expected.display()))
            })?;
            sync_parent_dir(&manifest_path)
                .map_err(|e| CoreError::StateStore(format!("sync_parent_dir: {e}")))?;
            let others: Vec<PathBuf> = all_staged.into_iter().filter(|p| p != &expected).collect();
            remove_staged_files(&others)?;
            let recovered =
                self.recover_and_catch_up(runtime, |_from, _to| Ok(Vec::<DeltaBatch>::new()))?;
            return Ok(recovered.committed_epoch);
        }

        Err(CoreError::StateStore(format!(
            "ring/sync checkpoint divergence: ring_epoch={ring_ep}, target_sync_epoch={target_sync_epoch}"
        )))
    }
}
