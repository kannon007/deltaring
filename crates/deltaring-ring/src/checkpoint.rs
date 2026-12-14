use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use arrow_array::RecordBatch;
use deltaring_core::{deterministic_hash64, CoreError, EpochIronLedger, DeltaBatch};
use deltaring_state::FrozenGroupSnapshot;

use crate::barriers::SchemaEvolutionAligner;
use crate::checkpoint_io::{
    count_verified_epoch_rows, export_all_committed_parquet, read_verified_file,
    verify_epoch_files, write_file_atomic,
};
pub use crate::checkpoint_manifest::{
    CheckpointManifest, EpochFileMeta, GroupCheckpointMeta, OperatorStateSchema,
    SchemaHistoryEntry, SerializableLedger, SkewCombinerSnapshot, SkewHistoryEntry,
};
use crate::checkpoint_gc::{archive_previous_manifest, validate_manifest_upgrade_compat};
use crate::executor::DeterministicRingRuntime;
use crate::export::{
    export_batches_to_parquet, export_schema_to_parquet, import_schema_from_parquet,
};

/// Atomic checkpoint persistence and staggered crash-recovery coordinator.
pub struct CheckpointCoordinator {
    pub(crate) checkpoint_dir: PathBuf,
    pub(crate) manifest: CheckpointManifest,
    pub(crate) last_gc_error: Option<String>,
    pub(crate) retain_checkpoints: usize,
    pub(crate) deferred_gc: bool,
    pub(crate) pending_gc_paths: Vec<PathBuf>,
}

impl CheckpointCoordinator {
    pub fn new(checkpoint_dir: impl Into<PathBuf>, pipeline_id: u32) -> Self {
        Self {
            checkpoint_dir: checkpoint_dir.into(),
            manifest: CheckpointManifest::empty(pipeline_id),
            last_gc_error: None,
            retain_checkpoints: 1,
            deferred_gc: false,
            pending_gc_paths: Vec::new(),
        }
    }

    pub fn last_gc_error(&self) -> Option<&str> {
        self.last_gc_error.as_deref()
    }

    pub fn manifest(&self) -> &CheckpointManifest {
        &self.manifest
    }

    pub fn manifest_path(&self) -> PathBuf {
        self.checkpoint_dir.join("manifest.json")
    }

    /// Persists epoch sink/DLQ Parquet, ALL buffered frozen group Parquet snapshots, Mode-B
    /// durability sync, complete schema history, and atomically renames `manifest.json.tmp` ->
    /// `manifest.json`.
    ///
    /// Strictly after `manifest.json` is atomically durable, drains `runtime.snapshots`,
    /// `runtime.barrier_meta`, `runtime.committed_batches`, and `runtime.aux_dlq_batches` and
    /// garbage-collects all superseded group Parquet files from disk.
    pub(crate) fn validate_commit_preconditions(
        &self,
        runtime: &DeterministicRingRuntime,
        epoch_id: u64,
    ) -> Result<(), CoreError> {
        if runtime.has_inflight_migrations() {
            return Err(CoreError::StateStore("cannot commit checkpoint while Fugue VNode pre-copy migration is in flight".into()));
        }
        if runtime.state_shards.has_unsealed_dirty_groups() {
            return Err(CoreError::StateStore("cannot commit checkpoint with unsealed VNode migration; step EpochBarrier first".into()));
        }
        if runtime.has_unsealed_frames() {
            return Err(CoreError::StateStore("cannot commit checkpoint with unsealed post-barrier frames".into()));
        }
        if epoch_id <= self.manifest.committed_epoch {
            return Err(CoreError::StateStore(format!("non-monotonic checkpoint epoch {epoch_id} <= {}", self.manifest.committed_epoch)));
        }
        if runtime.last_sealed_epoch_id() != epoch_id {
            return Err(CoreError::StateStore(format!("sealed_ledgers tail mismatch for epoch {epoch_id}")));
        }
        if runtime.snapshots().last().filter(|s| s.epoch_id == epoch_id).is_none() {
            return Err(CoreError::StateStore(format!("missing frozen snapshot for epoch {epoch_id}")));
        }
        Ok(())
    }

    pub fn commit_epoch(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        epoch_id: u64,
        source_cursor_bytes: Vec<u8>,
    ) -> Result<&CheckpointManifest, CoreError> {
        self.validate_commit_preconditions(runtime, epoch_id)?;

        let mut next_manifest = self.manifest.clone();

        if !runtime.committed_batches().is_empty() {
            let pq = export_batches_to_parquet(runtime.committed_batches())?;
            let rel = format!("committed/epoch_{epoch_id:08}.parquet");
            write_file_atomic(&self.checkpoint_dir.join(&rel), &pq)?;
            next_manifest.committed_epoch_files.push(EpochFileMeta {
                epoch_id,
                parquet_file: rel,
                checksum_u64: deterministic_hash64(&pq),
            });
        }

        if !runtime.aux_dlq_batches().is_empty() {
            let pq = export_batches_to_parquet(runtime.aux_dlq_batches())?;
            let rel = format!("dlq/epoch_{epoch_id:08}.parquet");
            write_file_atomic(&self.checkpoint_dir.join(&rel), &pq)?;
            next_manifest.dlq_epoch_files.push(EpochFileMeta {
                epoch_id,
                parquet_file: rel,
                checksum_u64: deterministic_hash64(&pq),
            });
        }

        // Deduplicate all buffered snapshots, keeping the latest frozen snapshot per group_idx.
        let mut latest_by_group: BTreeMap<usize, &FrozenGroupSnapshot> = BTreeMap::new();
        for snap in runtime.snapshots() {
            if snap.epoch_id <= epoch_id {
                latest_by_group.insert(snap.group_idx, snap);
            }
        }
        let mut superseded_files: Vec<String> = Vec::new();
        for (group_idx, snap) in latest_by_group {
            let snap_pq = snap.to_parquet_bytes()?;
            let snap_rel = format!(
                "groups/group_{group_idx:02}_epoch_{:08}.parquet",
                snap.epoch_id
            );
            write_file_atomic(&self.checkpoint_dir.join(&snap_rel), &snap_pq)?;
            if let Some(old_meta) = next_manifest.groups[group_idx].as_ref() {
                if old_meta.parquet_file != snap_rel {
                    superseded_files.push(old_meta.parquet_file.clone());
                }
            }
            let snap_wm = runtime
                .barrier_meta()
                .get(&snap.epoch_id)
                .map_or(runtime.watermark_ts(), |m| m.watermark_ts);
            next_manifest.groups[group_idx] = Some(GroupCheckpointMeta {
                epoch_id: snap.epoch_id,
                watermark_ts: snap_wm,
                parquet_file: snap_rel,
                checksum_u64: deterministic_hash64(&snap_pq),
            });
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
        next_manifest.watermark_ts = runtime.watermark_ts();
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

        archive_previous_manifest(&self.checkpoint_dir, &self.manifest, self.retain_checkpoints)?;
        let manifest_bytes = serde_json::to_vec_pretty(&next_manifest)
            .map_err(|e| CoreError::StateStore(format!("serialize manifest.json: {e}")))?;
        write_file_atomic(&self.manifest_path(), &manifest_bytes)?;

        // Strictly AFTER atomic manifest.json rename succeeds: publish, drain RAM, GC obsolete files.
        let _ = superseded_files;
        self.manifest = next_manifest;
        runtime.clear_after_checkpoint();
        self.finalize_post_publish_gc();
        Ok(&self.manifest)
    }

    pub(crate) fn update_schema_history(
        next_manifest: &mut CheckpointManifest,
        runtime: &DeterministicRingRuntime,
        epoch_id: u64,
    ) -> Result<(), CoreError> {
        if next_manifest.schema_history.is_empty() && next_manifest.committed_epoch == 0 {
            if let Some((init_schema, init_ver)) = runtime.initial_schema() {
                next_manifest.schema_history.push(SchemaHistoryEntry {
                    epoch_id: 0,
                    schema_ver: *init_ver,
                    schema_parquet_bytes: export_schema_to_parquet(init_schema)?,
                });
                next_manifest.active_schema_ver = *init_ver;
            }
        }
        for (&ep, meta) in runtime.barrier_meta() {
            if ep > epoch_id {
                break;
            }
            if let Some((ref schema, ver)) = meta.schema {
                if next_manifest.schema_history.last().map(|e| e.schema_ver) != Some(ver) {
                    next_manifest.schema_history.push(SchemaHistoryEntry {
                        epoch_id: ep,
                        schema_ver: ver,
                        schema_parquet_bytes: export_schema_to_parquet(schema)?,
                    });
                }
                next_manifest.active_schema_ver = ver;
            }
        }
        let min_ep = next_manifest.min_group_epoch();
        if let Some(pos) = next_manifest
            .schema_history
            .iter()
            .rposition(|e| e.epoch_id <= min_ep)
        {
            next_manifest.schema_history.drain(..pos);
        }
        Ok(())
    }

    pub(crate) fn update_skew_history(
        next_manifest: &mut CheckpointManifest,
        runtime: &DeterministicRingRuntime,
        epoch_id: u64,
    ) {
        if next_manifest.skew_history.is_empty()
            && next_manifest.committed_epoch == 0
            && runtime.skew_combiner().is_some()
        {
            next_manifest.skew_history.push(SkewHistoryEntry {
                epoch_id: 0,
                snapshot: SkewCombinerSnapshot::default(),
            });
        }
        for (&ep, meta) in runtime.barrier_meta() {
            if ep > epoch_id { break; }
            if let Some(ref snap) = meta.skew {
                if next_manifest.skew_history.last().map(|e| e.epoch_id) != Some(ep) {
                    next_manifest.skew_history.push(SkewHistoryEntry { epoch_id: ep, snapshot: snap.clone() });
                }
            }
        }
        let min_ep = next_manifest.min_group_epoch();
        if let Some(pos) = next_manifest.skew_history.iter().rposition(|e| e.epoch_id <= min_ep) {
            next_manifest.skew_history.drain(..pos);
        }
    }

    /// Exports all checksum-verified persisted committed Parquet files concatenated with any
    /// unpersisted in-memory tail batches into unified deterministic Zstd Parquet bytes.
    pub fn export_all_committed_parquet(
        &self,
        unpersisted_tail: &[RecordBatch],
    ) -> Result<Vec<u8>, CoreError> {
        export_all_committed_parquet(
            &self.checkpoint_dir,
            &self.manifest.committed_epoch_files,
            unpersisted_tail,
        )
    }

    /// Returns the total checksum-verified DLQ row count across all persisted DLQ epoch files
    /// (read from Parquet footer metadata in `O(1)`) plus any unpersisted in-memory tail batches.
    pub fn total_dlq_rows(&self, unpersisted_tail: &[RecordBatch]) -> Result<usize, CoreError> {
        count_verified_epoch_rows(
            &self.checkpoint_dir,
            &self.manifest.dlq_epoch_files,
            unpersisted_tail,
        )
    }

    /// Loads & verifies `manifest.json`, verifies persisted epoch Parquet checksums without
    /// bloating RAM, restores all present group snapshots, prepares lockstep Mode-B staggered
    /// catch-up, replays `(min_group_epoch + 1)..=committed_epoch`, and verifies convergence.
    pub fn recover_and_catch_up<F, I>(
        &mut self,
        runtime: &mut DeterministicRingRuntime,
        replay_provider: F,
    ) -> Result<CheckpointManifest, CoreError>
    where
        F: FnOnce(u64, u64) -> Result<I, CoreError>,
        I: IntoIterator<Item = DeltaBatch>,
    {
        let raw = fs::read(self.manifest_path())
            .map_err(|e| CoreError::StateStore(format!("read manifest.json: {e}")))?;
        let manifest: CheckpointManifest = serde_json::from_slice(&raw)
            .map_err(|e| CoreError::StateStore(format!("parse manifest.json: {e}")))?;
        manifest.verify_checksum()?;
        validate_manifest_upgrade_compat(&manifest, runtime)?;
        verify_epoch_files(&self.checkpoint_dir, &manifest.committed_epoch_files)?;
        verify_epoch_files(&self.checkpoint_dir, &manifest.dlq_epoch_files)?;

        runtime.state_shards.clear();
        runtime.clear_after_checkpoint();
        runtime.clear_tainted();
        runtime.clear_unsealed_frames();

        let recovery_res: Result<(), CoreError> = (|| {
            for meta in manifest.groups.iter().flatten() {
                if meta.parquet_file.is_empty() {
                    continue;
                }
                let bytes =
                    read_verified_file(&self.checkpoint_dir.join(&meta.parquet_file), meta.checksum_u64)?;
                let snap = FrozenGroupSnapshot::from_parquet_bytes(&bytes)?;
                runtime.state_shards.restore_group(&snap)?;
            }
            runtime
                .state_shards
                .set_next_group(manifest.next_snapshot_group);

            let ledgers: Vec<EpochIronLedger> = manifest
                .sealed_ledgers
                .iter()
                .map(EpochIronLedger::from)
                .collect();
            if manifest.cumulative_ledger.epoch_id > 0 {
                runtime.restore_ledgers_with_cumulative(
                    ledgers,
                    EpochIronLedger::from(&manifest.cumulative_ledger),
                    manifest.committed_epoch + 1,
                );
            } else {
                runtime.restore_ledgers(ledgers, manifest.committed_epoch + 1);
            }

            let min_ep = manifest.min_group_epoch();
            if let Some(seed) = manifest
                .schema_history
                .iter()
                .rfind(|e| e.epoch_id <= min_ep)
            {
                let schema = import_schema_from_parquet(&seed.schema_parquet_bytes)?;
                runtime.schema_aligner = Some(SchemaEvolutionAligner::new(schema, seed.schema_ver)?);
            } else {
                runtime.schema_aligner = None;
            }
            runtime.set_watermark_ts(manifest.watermark_at_min_group_epoch());
            if let Some(combiner) = runtime.skew_combiner_mut() {
                if let Some(entry) = manifest.skew_history.iter().rfind(|e| e.epoch_id <= min_ep) {
                    combiner.restore(&entry.snapshot);
                } else if manifest.committed_epoch == min_ep {
                    if let Some(entry) = manifest.skew_history.iter().rfind(|e| e.epoch_id == manifest.committed_epoch) {
                        combiner.restore(&entry.snapshot);
                    } else { combiner.reset(); }
                } else {
                    combiner.reset();
                }
            }

            let group_epochs = manifest.group_epochs();
            if let Some(store) = runtime.state_shards.mode_b() {
                store.prepare_staggered_catchup(manifest.mode_b_epoch, &group_epochs)?;
            }
            if manifest.committed_epoch > min_ep {
                for frame in replay_provider(min_ep + 1, manifest.committed_epoch)? {
                    runtime.step_frame_catchup(frame, &group_epochs)?;
                }
            }
            if let Some(store) = runtime.state_shards.mode_b() {
                store.finish_staggered_catchup()?;
            }
            Ok(())
        })();
        if let Err(err) = recovery_res {
            runtime.mark_tainted();
            if let Some(store) = runtime.state_shards.mode_b() {
                if let Err(rb_err) = store.rollback_uncommitted() {
                    return Err(CoreError::StateStore(format!(
                        "{err}; recovery rollback_uncommitted failed: {rb_err}"
                    )));
                }
            }
            return Err(err);
        }

        runtime.set_watermark_ts(manifest.watermark_ts.max(runtime.watermark_ts()));
        self.manifest = manifest.clone();
        Ok(manifest)
    }
}
