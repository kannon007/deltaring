//! Shared Commercial C2 New-Column Guard Enforcement & Routed-Join / Online-Recovery Helpers
//! (`deltaring-connector::runner::c2_guard`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::Path;

use arrow_schema::Schema;
use deltaring_state::CheckpointFs;

use crate::coordinator::TableVoqState;
use crate::job::JobSpec;
use crate::model::{
    ConnectorError, ReadMode, SourceCapabilities, SyncPhase, TableId, TableSpec, TableSyncProgress,
};
use crate::new_column_guard::{
    evaluate_new_columns, guard_rejection_error, NewColumnAction, NewColumnGuardConfig,
};
use crate::runner::checkpoint_store::{
    load_checkpoint_readonly, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::job_stream_init::reject_stateful_fresh_rescan;
use crate::runner::pipeline_runner::{align_sink_table_schema, SyncRunnerConfig};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::voq_driver::MultiTableVoqDriver;

/// Evaluates `spec.transform.privacy` C2 new-column guard against an in-memory checkpoint.
/// Returns `Ok(true)` if `ckpt.baseline_declared_columns` was updated and must be persisted.
pub fn enforce_job_new_column_guard_on_ckpt(
    spec: &JobSpec,
    source_table: &TableId,
    observed_schema: &Schema,
    ckpt: &mut PersistedSyncCheckpoint,
    transform: Option<&mut Box<dyn BatchTransformStage>>,
) -> Result<bool, ConnectorError> {
    let Some(guard_cfg) = spec
        .transform
        .as_ref()
        .and_then(|t| t.privacy.as_ref())
        .map(|p| p.guard_config())
    else {
        return Ok(false);
    };
    let decision = evaluate_new_columns(
        source_table,
        observed_schema,
        &guard_cfg,
        &ckpt.baseline_declared_columns,
    );
    let mut baseline_changed = false;
    if let Some(baseline) = decision.baseline_to_persist {
        ckpt.baseline_declared_columns
            .insert(source_table.canonical_key(), baseline);
        baseline_changed = true;
    }
    apply_guard_action(source_table, decision.action, transform)?;
    Ok(baseline_changed)
}

/// Evaluates `spec.transform.privacy` C2 new-column guard against `ckpt_store`, persisting
/// initial `baseline_declared_columns` atomically on first discovery.
pub fn enforce_job_new_column_guard_with_store<C: SyncCheckpointStore>(
    spec: &JobSpec,
    source_table: &TableId,
    observed_schema: &Schema,
    ckpt_store: &mut C,
    pipeline_id: u32,
    transform: Option<&mut Box<dyn BatchTransformStage>>,
) -> Result<(), ConnectorError> {
    if spec.transform.as_ref().and_then(|t| t.privacy.as_ref()).is_none() {
        return Ok(());
    }
    let mut ckpt = ckpt_store
        .load()?
        .unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });
    let changed = enforce_job_new_column_guard_on_ckpt(
        spec,
        source_table,
        observed_schema,
        &mut ckpt,
        transform,
    )?;
    if changed {
        ckpt_store.save(&ckpt)?;
    }
    Ok(())
}

/// Read-only C2 guard evaluation (zero checkpoint writes) for `dry-run` and read-only `reconcile`.
pub fn enforce_job_new_column_guard_readonly(
    spec: &JobSpec,
    source_table: &TableId,
    observed_schema: &Schema,
    persisted_baselines: &BTreeMap<String, Vec<String>>,
    transform: Option<&mut Box<dyn BatchTransformStage>>,
) -> Result<(), ConnectorError> {
    let Some(guard_cfg) = spec
        .transform
        .as_ref()
        .and_then(|t| t.privacy.as_ref())
        .map(|p| p.guard_config())
    else {
        return Ok(());
    };
    let decision = evaluate_new_columns(
        source_table,
        observed_schema,
        &guard_cfg,
        persisted_baselines,
    );
    apply_guard_action(source_table, decision.action, transform)
}

/// Loads persisted `baseline_declared_columns` from `sync_manifest.json` without creating dirs or files.
pub fn read_persisted_baselines_readonly(
    checkpoint_dir: &Path,
    mirror_fs: Option<&dyn CheckpointFs>,
) -> Result<BTreeMap<String, Vec<String>>, ConnectorError> {
    Ok(load_checkpoint_readonly(checkpoint_dir, mirror_fs)?
        .map(|c| c.baseline_declared_columns)
        .unwrap_or_default())
}

/// Marks `target_tbl` as `SyncPhase::Quarantined` inside `ckpt` (used when `PauseTable`
/// rejects a table during initial `SnapshotThenCdc` backfill so sibling tables proceed safely).
pub(crate) fn apply_quarantine_to_ckpt(
    ckpt: &mut PersistedSyncCheckpoint,
    target_tbl: &TableId,
    reason: String,
) {
    let tbl_key = target_tbl.canonical_key();
    let prev_cur = ckpt
        .state
        .table_progress
        .get(&tbl_key)
        .and_then(|p| p.committed_cursor.clone());
    ckpt.state.table_progress.insert(
        tbl_key,
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason },
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: prev_cur,
        },
    );
}

fn apply_guard_action(
    source_table: &TableId,
    action: NewColumnAction,
    transform: Option<&mut Box<dyn BatchTransformStage>>,
) -> Result<(), ConnectorError> {
    match action {
        NewColumnAction::Allow => Ok(()),
        NewColumnAction::MaskColumns(cols) => match transform {
            Some(tr) => tr.register_fail_closed_mask_columns(&cols),
            None => Err(guard_rejection_error(format!(
                "C2 new_column_policy=mask_default for '{}' requires an active privacy_mask transform stage (undeclared columns {:?})",
                source_table.qualified_name(),
                cols
            ))),
        },
        NewColumnAction::PauseTable { reason } => Err(guard_rejection_error(reason)),
    }
}

/// Evaluates whether a C2 guard action is a `PauseTable` rejection for `source_table`.
pub(crate) fn evaluate_guard_config_for_spec(spec: &JobSpec) -> Option<NewColumnGuardConfig> {
    spec.transform
        .as_ref()
        .and_then(|t| t.privacy.as_ref())
        .map(|p| p.guard_config())
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Resolves the physical sink [`TableId`] for either a direct table or a routed join source.
    pub(crate) fn sink_table_id_for_source(&self, source_table: &TableId) -> Option<&TableId> {
        if let Some(entry) = self.tables.get(source_table) {
            Some(entry.sink.table_id())
        } else {
            self.route_to_table
                .get(source_table)
                .and_then(|sink_id| self.routed_sinks.get(sink_id))
                .map(|slot| slot.sink.table_id())
        }
    }

    /// Resolves the `table_progress` checkpoint key for `source_table`:
    /// routed join legs persist independent per-source progress (`source_table.canonical_key()`),
    /// while direct tables persist under their sink table's canonical key.
    pub(crate) fn progress_key_for_source(&self, source_table: &TableId) -> Option<String> {
        if self.route_to_table.contains_key(source_table) {
            Some(source_table.canonical_key())
        } else {
            self.tables
                .get(source_table)
                .map(|e| e.sink.table_id().canonical_key())
        }
    }

    /// Loads saved per-leg progress for a routed 2-table join, materializing legacy shared
    /// `sink_key` progress onto both `left_id` and `right_id` (and removing distinct `sink_key`)
    /// so committing one leg never drops the sibling leg's `committed_cursor` across restarts.
    pub(crate) fn routed_join_saved_leg_progress(
        &mut self,
        left_id: &TableId,
        right_id: &TableId,
        sink_key: &str,
    ) -> (Option<TableSyncProgress>, Option<TableSyncProgress>) {
        let left_key = left_id.canonical_key();
        let right_key = right_id.canonical_key();
        let left_p = self.ckpt.state.table_progress.get(&left_key).cloned();
        let right_p = self.ckpt.state.table_progress.get(&right_key).cloned();
        if left_p.is_none() && right_p.is_none() {
            if let Some(legacy) = self.ckpt.state.table_progress.get(sink_key).cloned() {
                if sink_key != left_key && sink_key != right_key {
                    self.ckpt.state.table_progress.remove(sink_key);
                }
                self.ckpt.state.table_progress.insert(left_key, legacy.clone());
                self.ckpt.state.table_progress.insert(right_key, legacy.clone());
                return (Some(legacy.clone()), Some(legacy));
            }
        }
        (left_p, right_p)
    }

    /// Returns `true` if `source_table`'s shared sink currently holds a pending non-2PC
    /// `InFlightEpochFence` owned by a different sibling source table.
    pub(crate) fn is_blocked_by_sibling_fence(&self, source_table: &TableId) -> bool {
        let Some(sink_id) = self.sink_table_id_for_source(source_table) else {
            return false;
        };
        let Some(fence) = self.ckpt.inflight_fence_for(sink_id) else {
            return false;
        };
        let next_ep = self.ckpt.next_table_epoch(&sink_id.canonical_key());
        fence.epoch_id == next_ep
            && self
                .ckpt
                .inflight_fence_owner(sink_id)
                .is_some_and(|owner| owner != source_table)
    }

    /// Returns `true` if `source_table` (direct OR routed join) has a persisted Window-2 2PC token.
    pub(crate) fn has_pending_w2_for_source(&self, source_table: &TableId) -> bool {
        self.sink_table_id_for_source(source_table)
            .is_some_and(|sink_id| self.ckpt.has_pending_token_for(sink_id))
    }

    /// Collects all tables (direct and routed) that transitioned to `Quarantined` in VOQ
    /// (e.g. spill limit exceeded) without yet persisting `SyncPhase::Quarantined` to manifest.
    pub(crate) fn collect_unpersisted_spill_quarantines(&self) -> Vec<(TableId, String)> {
        self.all_registered_source_tables()
            .into_iter()
            .filter_map(|tid| {
                let TableVoqState::Quarantined { reason, .. } = self.voq.table_state(&tid)? else {
                    return None;
                };
                let key = self.progress_key_for_source(&tid)?;
                let persisted = self
                    .ckpt
                    .state
                    .table_progress
                    .get(&key)
                    .is_some_and(|p| matches!(p.phase, SyncPhase::Quarantined { .. }));
                (!persisted).then(|| (tid, reason.clone()))
            })
            .collect()
    }

    /// Re-attaches a rebuilt transform, re-runs C2 new-column guard, and aligns sink schema for a
    /// quarantined table BEFORE `--online` background backfill starts (closing restart-quarantine
    /// transform loss and C2 bypass).
    pub fn prepare_table_for_online_recovery(&mut self, source_spec: TableSpec, transform: Option<Box<dyn BatchTransformStage>>) -> Result<TableSpec, ConnectorError> {
        self.prepare_table_for_online_recovery_with_caps(source_spec, transform, None)
    }

    pub(crate) fn prepare_table_for_online_recovery_with_caps(
        &mut self, source_spec: TableSpec, mut transform: Option<Box<dyn BatchTransformStage>>, source_caps: Option<SourceCapabilities>,
    ) -> Result<TableSpec, ConnectorError> {
        let tid = source_spec.id.clone();
        if !self.tables.contains_key(&tid) {
            return Err(ConnectorError::PreflightRejected(format!(
                "online recovery requires a registered non-routed table '{}'",
                tid.qualified_name()
            )));
        }
        self.drain_window2_pending_for_table(&tid)?;
        let sink_key = self
            .tables
            .get(&tid)
            .expect("registered table")
            .sink
            .table_id()
            .canonical_key();
        let cur_table_epoch = self.ckpt.table_epochs.get(&sink_key).copied().unwrap_or(0);
        reject_stateful_fresh_rescan("online recover-table", &tid, transform.as_deref(), cur_table_epoch)?;
        if let Some(ref mut tr) = transform {
            tr.reconcile_on_startup(cur_table_epoch)?;
        }
        self.enforce_new_column_guard_with_stage(
            &tid,
            source_spec.schema.as_ref(),
            transform.as_mut(),
        )?;
        let eff_spec = match transform.as_mut() {
            Some(tr) => tr.output_table_spec(&source_spec)?,
            None => source_spec.clone(),
        };
        let entry = self.tables.get_mut(&tid).expect("registered table");
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
            write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once, ..Default::default()
        };
        let eff_caps = source_caps.unwrap_or(entry.source_caps);
        let (new_sink_spec, _) =
            align_sink_table_schema(eff_caps, &eff_spec, &mut *entry.sink, &cfg)?;
        entry.source_caps = eff_caps;
        entry.source_spec = source_spec;
        entry.sink_spec = new_sink_spec;
        if let Some(tr) = transform {
            self.transforms.insert(tid.clone(), tr);
        } else {
            self.transforms.remove(&tid);
        }
        self.fingerprints.remove(&tid);
        if self.ckpt.table_numeric_checksums.remove(&sink_key).is_some() {
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(eff_spec)
    }

    /// Purges persisted `fingerprints/t{ord}.*` files, `KeyTracked` Fjall keys, in-memory
    /// [`crate::runner::fingerprint_io::TableFingerprintSession`], and `table_numeric_checksums`
    /// for `source_table` after DDL evolution or `TRUNCATE`.
    pub(crate) fn invalidate_table_fingerprint_and_checksums(
        &mut self,
        source_table: &TableId,
        persist_ckpt: bool,
    ) -> Result<bool, ConnectorError> {
        let removed_fp = self.fingerprints.remove(source_table);
        let entry_info = self
            .tables
            .get(source_table)
            .map(|e| (e.table_ord, e.sink.table_id().canonical_key()));
        if let Some(fp) = removed_fp {
            let store = fp
                .tracker
                .tracked_store()
                .map_or(self.voq.store.as_ref(), |s| s.as_ref());
            crate::runner::reconcile_fp_sync::invalidate_table_fingerprint_state(
                &fp.ckpt_dir,
                fp.table_ord,
                fp.tracker.vnode_count(),
                Some(store),
            )?;
        } else if let (Some((table_ord, _)), Some(dir)) =
            (entry_info.as_ref(), self.ckpt_store.checkpoint_dir())
        {
            crate::runner::reconcile_fp_sync::invalidate_table_fingerprint_state(
                dir,
                *table_ord,
                0,
                Some(self.voq.store.as_ref()),
            )?;
        }
        let mut ckpt_dirty = false;
        if let Some((_, sink_key)) = entry_info {
            if self.ckpt.table_numeric_checksums.remove(&sink_key).is_some() {
                ckpt_dirty = true;
                if persist_ckpt {
                    self.ckpt_store.save(&self.ckpt)?;
                    ckpt_dirty = false;
                }
            }
        }
        Ok(ckpt_dirty)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use deltaring_state::ScopedTempDir;
    use super::*;
    use crate::model::InFlightEpochFence;

    #[test]
    fn r6_pe_2_read_persisted_baselines_errors_on_corrupt_manifest() {
        let dir = ScopedTempDir::new("r6_pe_2_baselines");
        assert!(read_persisted_baselines_readonly(dir.path(), None).unwrap().is_empty());
        fs::write(dir.path().join("sync_manifest.json"), b"{truncated").unwrap();
        assert!(read_persisted_baselines_readonly(dir.path(), None).is_err());
    }

    #[test]
    fn r6_pe_1_apply_quarantine_preserves_existing_inflight_fence() {
        let tid = TableId::new("public", "orders");
        let key = tid.canonical_key();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1, ..Default::default() };
        ckpt.state.inflight_epoch_fences.insert(
            key.clone(),
            InFlightEpochFence {
                table: tid.clone(),
                epoch_id: 3,
                txn_label: "lbl_3".into(),
                attempt: 1,
                payload_hash: 42,
                upper_cursor: None,
                split_desc: None,
                split_descs: Vec::new(),
                split_cursor: None,
            },
        );
        ckpt.state.inflight_fence_owners.insert(key.clone(), tid.clone());
        apply_quarantine_to_ckpt(&mut ckpt, &tid, "pause".into());
        assert!(ckpt.state.inflight_epoch_fences.contains_key(&key));
        assert!(ckpt.state.inflight_fence_owners.contains_key(&key));
        assert!(matches!(
            ckpt.state.table_progress.get(&key).map(|p| &p.phase),
            Some(SyncPhase::Quarantined { .. })
        ));
    }
}
