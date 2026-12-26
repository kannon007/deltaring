//! End-to-End Heterogeneous Sync Pipeline Runner, Dual-Window 2PC & Non-2PC Fenced Recovery
//! (`deltaring-connector::runner::pipeline_runner`).

use std::cmp::Ordering;
use std::time::Instant;

use arrow_array::RecordBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, InFlightEpochFence, OpaqueCursor, PendingSinkCommit, ReadMode,
    SyncPhase, TableId, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
pub use crate::runner::crash_recovery::recover_table_crash_window;
pub(crate) use crate::runner::crash_recovery::{
    abort_and_chain, abort_window1_orphan_labels, drain_pending_2pc_for_table,
};
pub use crate::runner::epoch_writer::align_sink_table_schema;
use crate::runner::fingerprint_io::TableFingerprintSession;
pub(crate) use crate::runner::pipeline_prepare::{
    abort_staged_state, apply_epoch_checksums, prepare_table_epoch, PrepareEpochInputs,
    PreparedTableEpoch,
};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::stage_timing::StageTimingMicros;
use crate::schema_planner::DropColumnPolicy;
use crate::sink_api::TransactionalTableSink;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum SyncFaultHook {
    #[default]
    None,
    CrashAfterPrepareBeforeManifest,
    CrashAfterManifestBeforeCommit,
    CrashAfterSplits(usize),
}

#[derive(Clone, Debug)]
pub struct SyncRunnerConfig {
    pub pipeline_id: u32,
    pub table_ord: u32,
    pub read_mode: ReadMode,
    pub write_mode: WriteMode,
    pub split_target_rows: usize,
    pub drop_policy: DropColumnPolicy,
    pub require_exact_once: bool,
    pub low_fence: Option<OpaqueCursor>,
    pub fault_hook: SyncFaultHook,
    /// Optional incoming source table ID when multiple source tables route into one shared sink
    /// (`route_to_table` streaming joins) so `RingTransformStage` stamps the exact source `table_id`.
    pub source_table_id: Option<TableId>,
}

impl Default for SyncRunnerConfig {
    fn default() -> Self {
        Self {
            pipeline_id: 1,
            table_ord: 1,
            read_mode: ReadMode::SnapshotThenCdc,
            write_mode: WriteMode::Upsert,
            split_target_rows: 10_000,
            drop_policy: DropColumnPolicy::KeepNullable,
            require_exact_once: false,
            low_fence: None,
            fault_hook: SyncFaultHook::None,
            source_table_id: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SyncRunReport {
    pub epochs_committed: u64,
    pub splits_committed: usize,
    pub recovered_pending_commits: usize,
    pub aborted_orphan_2pc: usize,
    pub schema_evolutions: usize,
    pub iron_ledger: SyncIronLedger,
    pub dlq_batches: Vec<RecordBatch>,
}

pub(crate) fn format_cursor_for_dlq(cursor: Option<&OpaqueCursor>) -> Option<String> {
    cursor.map(|c| {
        c.to_u64()
            .map(|v| format!("{:X}/{:X}", (v >> 32) as u32, v as u32))
            .unwrap_or_else(|| format!("cursor:{}B", c.raw_bytes().len()))
    })
}

pub(crate) fn build_prepare_inputs(
    sink_table: &TableId,
    ckpt: &mut PersistedSyncCheckpoint,
    effective_mode: WriteMode,
    committed_cursor: Option<&OpaqueCursor>,
    cfg: &SyncRunnerConfig,
) -> PrepareEpochInputs {
    let tbl_key = sink_table.canonical_key();
    let eff_ord = if cfg.table_ord > 0 {
        cfg.table_ord
    } else {
        ckpt.allocate_table_ordinal(&tbl_key)
    };
    let epoch_id = ckpt.next_table_epoch(&tbl_key);
    let prior_fence = ckpt
        .inflight_fence_for(sink_table)
        .filter(|f| f.epoch_id == epoch_id)
        .filter(|_| {
            ckpt.inflight_fence_owner(sink_table)
                .is_none_or(|owner| cfg.source_table_id.as_ref() == Some(owner))
        })
        .cloned();
    let prev_checksums = if effective_mode == WriteMode::OverwriteTable {
        std::collections::BTreeMap::new()
    } else {
        ckpt.table_numeric_checksums
            .get(&tbl_key)
            .cloned()
            .unwrap_or_default()
    };
    let progress_key = cfg
        .source_table_id
        .as_ref()
        .map_or_else(|| tbl_key.clone(), TableId::canonical_key);
    let in_overlap_catchup = ckpt
        .state
        .table_progress
        .get(&progress_key)
        .is_some_and(|p| p.phase == SyncPhase::CatchingUpToFence);
    PrepareEpochInputs {
        tbl_key,
        eff_ord,
        epoch_id,
        prior_fence,
        prev_checksums,
        effective_mode,
        in_overlap_catchup,
        src_cursor_str: format_cursor_for_dlq(committed_cursor),
        cfg: cfg.clone(),
    }
}

/// Advances `ckpt.state.global_min_cursor` in-place during Window-2 save when safe (no active
/// non-quarantined pending 2PC tokens or inflight fences and non-regressing against persisted cursor).
pub(crate) fn merge_safe_global_cursor(ckpt: &mut PersistedSyncCheckpoint, next_cur: Option<OpaqueCursor>) {
    let Some(cur) = next_cur else { return };
    let is_quarantined = |t: &TableId| {
        ckpt.state
            .table_progress
            .get(&t.canonical_key())
            .is_some_and(|p| matches!(p.phase, SyncPhase::Quarantined { .. }))
    };
    if ckpt.state.pending_sink_tokens.iter().any(|p| !is_quarantined(&p.table))
        || ckpt.state.inflight_epoch_fences.values().any(|f| !is_quarantined(&f.table))
    {
        return;
    }
    let regressed = ckpt.state.global_min_cursor.as_ref().is_some_and(|prev| {
        matches!(cur.compare_monotonic(prev), Some(Ordering::Less))
    });
    if !regressed {
        ckpt.state.global_min_cursor = Some(cur);
    }
}

/// Serial Phase 2: persists structured DLQ, saves 2PC/fence manifest, commits sink epoch,
/// saves final manifest, and publishes staged fingerprint & ring state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_table_epoch<K, C>(
    mut prep: PreparedTableEpoch, sink: &mut K, ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
    mut stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    mut fp_session: Option<&mut TableFingerprintSession>,
    next_global_cursor: Option<OpaqueCursor>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>, StageTimingMicros), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let t_commit = Instant::now();
    let mut preview_ledger = ckpt.iron_ledger.clone();
    if let Err(e) = preview_ledger.merge(&prep.epoch_ledger) {
        let chained = abort_and_chain(sink, &prep.active_label, Some(&prep.token), e);
        return Err(abort_staged_state(chained, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
    }
    let (rotated_dlq, pending_dlq_unlinks) = match ckpt_store.stage_structured_dlq(
        cfg.pipeline_id, prep.eff_ord, prep.epoch_id, &prep.structured_dlq,
    ) {
        Ok(pair) => pair,
        Err(e) => {
            let chained = abort_and_chain(sink, &prep.active_label, Some(&prep.token), e);
            return Err(abort_staged_state(chained, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
    };

    let mut final_prog = progress_after;
    let fenced_split_descs = std::mem::take(&mut final_prog.inflight_splits);
    let fenced_split_desc = fenced_split_descs.first().cloned();
    let progress_key = cfg.source_table_id.as_ref().map_or_else(|| prep.tbl_key.clone(), TableId::canonical_key);

    if prep.is_2pc {
        let mut staged = ckpt.clone();
        staged.committed_epoch = staged.committed_epoch.saturating_add(1);
        staged.table_epochs.insert(prep.tbl_key.clone(), prep.epoch_id);
        staged.iron_ledger = preview_ledger;
        staged.rotated_dlq_rows = staged.rotated_dlq_rows.saturating_add(rotated_dlq);
        apply_epoch_checksums(&mut staged.table_numeric_checksums, &mut prep);
        staged.state.table_progress.insert(progress_key, final_prog);
        staged.state.overwrite_first_split_tables.remove(&prep.tbl_key);
        staged.state.pending_sink_tokens.push(PendingSinkCommit {
            table: sink.table_id().clone(), epoch_id: prep.epoch_id,
            txn_label: prep.active_label.clone(), token_bytes: prep.token.0.clone(),
        });
        if let Err(save_err) = ckpt_store.save(&staged) {
            ckpt_store.abort_dlq_rotations(&pending_dlq_unlinks);
            let chained = abort_and_chain(sink, &prep.active_label, Some(&prep.token), save_err);
            return Err(abort_staged_state(chained, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
        ckpt_store.commit_dlq_rotations(&pending_dlq_unlinks);
        *ckpt = staged.clone();
        if prep.invalidate_fingerprint {
            if let Some(fp) = fp_session.as_deref_mut() {
                if let Err(inv_err) = fp.invalidate_and_disable() {
                    if let (Some(s), Some(sr)) = (stage.as_deref_mut(), prep.staged_ring.take()) {
                        s.stash_pending_w2_epoch(sr);
                    }
                    return Err(inv_err);
                }
            }
        }
        let w2_res = if cfg.fault_hook == SyncFaultHook::CrashAfterManifestBeforeCommit {
            Err(ConnectorError::Transport("injected fault: CrashAfterManifestBeforeCommit".into()))
        } else {
            sink.commit_epoch(&prep.token).and_then(|_| {
                staged.state.pending_sink_tokens.retain(|p| !(p.table == *sink.table_id() && p.epoch_id == prep.epoch_id));
                merge_safe_global_cursor(&mut staged, next_global_cursor);
                ckpt_store.save(&staged)
            })
        };
        if let Err(w2_err) = w2_res {
            if let (Some(s), Some(sr)) = (stage.as_deref_mut(), prep.staged_ring.take()) {
                s.stash_pending_w2_epoch(sr);
            }
            return Err(w2_err);
        }
        *ckpt = staged;
    } else {
        let mut fenced = ckpt.clone();
        fenced.state.inflight_epoch_fences.insert(prep.tbl_key.clone(), InFlightEpochFence {
            table: sink.table_id().clone(), epoch_id: prep.epoch_id, txn_label: prep.active_label.clone(),
            attempt: prep.next_attempt, payload_hash: prep.payload_hash,
            upper_cursor: final_prog.committed_cursor.clone(),
            split_desc: fenced_split_desc, split_descs: fenced_split_descs,
            split_cursor: final_prog.split_cursor.clone(),
        });
        if let Some(ref src_tid) = cfg.source_table_id {
            fenced.state.inflight_fence_owners.insert(prep.tbl_key.clone(), src_tid.clone());
        } else {
            fenced.state.inflight_fence_owners.remove(&prep.tbl_key);
        }
        if let Err(save_err) = ckpt_store.save(&fenced) {
            ckpt_store.abort_dlq_rotations(&pending_dlq_unlinks);
            let chained = abort_and_chain(sink, &prep.active_label, Some(&prep.token), save_err);
            return Err(abort_staged_state(chained, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
        *ckpt = fenced.clone();
        if cfg.fault_hook == SyncFaultHook::CrashAfterManifestBeforeCommit {
            ckpt_store.abort_dlq_rotations(&pending_dlq_unlinks);
            let fault = ConnectorError::Transport("injected fault: CrashAfterManifestBeforeCommit".into());
            let chained = abort_and_chain(sink, &prep.active_label, Some(&prep.token), fault);
            return Err(abort_staged_state(chained, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
        if let Err(commit_err) = sink.commit_epoch(&prep.token) {
            ckpt_store.abort_dlq_rotations(&pending_dlq_unlinks);
            return Err(abort_staged_state(commit_err, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
        let mut committed = fenced;
        committed.state.inflight_epoch_fences.remove(&prep.tbl_key);
        committed.state.inflight_fence_owners.remove(&prep.tbl_key);
        committed.committed_epoch = committed.committed_epoch.saturating_add(1);
        committed.table_epochs.insert(prep.tbl_key.clone(), prep.epoch_id);
        committed.iron_ledger = preview_ledger;
        committed.rotated_dlq_rows = committed.rotated_dlq_rows.saturating_add(rotated_dlq);
        apply_epoch_checksums(&mut committed.table_numeric_checksums, &mut prep);
        committed.state.table_progress.insert(progress_key, final_prog);
        committed.state.overwrite_first_split_tables.remove(&prep.tbl_key);
        merge_safe_global_cursor(&mut committed, next_global_cursor);
        if let Err(save2_err) = ckpt_store.save(&committed) {
            ckpt_store.abort_dlq_rotations(&pending_dlq_unlinks);
            return Err(abort_staged_state(save2_err, fp_session.as_deref_mut(), stage.as_deref_mut(), &mut prep.staged_ring));
        }
        ckpt_store.commit_dlq_rotations(&pending_dlq_unlinks);
        *ckpt = committed;
    }

    if let Some(fp) = fp_session {
        if prep.invalidate_fingerprint {
            if !prep.is_2pc { fp.invalidate_and_disable()?; }
        } else {
            fp.publish_staged()?;
        }
    }
    if let Some(s) = stage {
        if let Some(sr) = prep.staged_ring { s.publish_staged_epoch(sr)?; }
        s.commit_side_effects()?;
    }

    prep.timing.commit_ack_us = t_commit.elapsed().as_micros() as u64;
    prep.timing.epochs_timed = 1;
    Ok((prep.epoch_ledger, prep.dlq_batches, prep.timing))
}

/// Commits one atomic epoch of [`ChangelogBatch`]es with `TwoPhase` or fenced non-2PC persistence.
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch<K: TransactionalTableSink + ?Sized, C: SyncCheckpointStore>(
    batches: &[ChangelogBatch], sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C, effective_mode: WriteMode,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError> {
    commit_changelog_epoch_with_stage(
        batches, sink_spec, sink, ckpt, ckpt_store, effective_mode, progress_after, cfg, None,
    )
}

/// Commits one atomic epoch through an optional [`BatchTransformStage`] with crash-safe 2-step
/// staged ring publish (`stage_epoch` -> `sync_manifest.json` -> `publish_staged_epoch`).
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch_with_stage<K: TransactionalTableSink + ?Sized, C: SyncCheckpointStore>(
    batches: &[ChangelogBatch], sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C, effective_mode: WriteMode,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
    stage: Option<&mut (dyn BatchTransformStage + 'static)>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError> {
    commit_changelog_epoch_with_hooks(
        batches, sink_spec, sink, ckpt, ckpt_store, effective_mode, progress_after, cfg, stage,
        None,
    )
}

/// Full atomic epoch commit supporting optional [`BatchTransformStage`] and optional 2-step
/// staged C1 [`TableFingerprintSession`] (`stage -> sync_manifest.json -> publish`).
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch_with_hooks<K: TransactionalTableSink + ?Sized, C: SyncCheckpointStore>(
    batches: &[ChangelogBatch], sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C, effective_mode: WriteMode,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
    stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    fp_session: Option<&mut TableFingerprintSession>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError> {
    let (ledger, dlq, _) = commit_changelog_epoch_timed(
        batches, sink_spec, sink, ckpt, ckpt_store, effective_mode, progress_after, cfg, stage,
        fp_session,
    )?;
    Ok((ledger, dlq))
}

/// Same as [`commit_changelog_epoch_with_hooks`] while returning per-stage microsecond timings.
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch_timed<K: TransactionalTableSink + ?Sized, C: SyncCheckpointStore>(
    batches: &[ChangelogBatch], sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C, effective_mode: WriteMode,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
    stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    fp_session: Option<&mut TableFingerprintSession>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>, StageTimingMicros), ConnectorError> {
    commit_changelog_epoch_timed_with_global_cursor(
        batches, sink_spec, sink, ckpt, ckpt_store, effective_mode, progress_after, cfg, stage, fp_session, None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_changelog_epoch_timed_with_global_cursor<K: TransactionalTableSink + ?Sized, C: SyncCheckpointStore>(
    batches: &[ChangelogBatch], sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint, ckpt_store: &mut C, effective_mode: WriteMode,
    progress_after: TableSyncProgress, cfg: &SyncRunnerConfig,
    mut stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    mut fp_session: Option<&mut TableFingerprintSession>,
    next_global_cursor: Option<OpaqueCursor>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>, StageTimingMicros), ConnectorError> {
    let drained = drain_pending_2pc_for_table(sink, ckpt, ckpt_store)?;
    if drained > 0 {
        if let Some(fp) = fp_session.as_deref_mut() { fp.publish_staged_if_pending()?; }
        if let Some(s) = stage.as_deref_mut() { s.publish_pending_w2_epoch()?; }
    }
    let inputs = build_prepare_inputs(
        sink.table_id(), ckpt, effective_mode, progress_after.committed_cursor.as_ref(), cfg,
    );
    let prep = prepare_table_epoch(
        batches, sink_spec, sink, inputs, stage.as_deref_mut(), fp_session.as_deref_mut(),
    )?;
    finalize_table_epoch(prep, sink, ckpt, ckpt_store, progress_after, cfg, stage, fp_session, next_global_cursor)
}
