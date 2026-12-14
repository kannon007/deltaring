//! End-to-End Heterogeneous Sync Pipeline Runner, Dual-Window 2PC & Non-2PC Fenced Recovery
//! (`deltaring-connector::runner::pipeline_runner`).

use arrow_array::RecordBatch;
use deltaring_core::DlqErrorCode;

use crate::model::{
    deterministic_txn_label_attempt, ChangelogBatch, CommitGuarantee, ConnectorError,
    InFlightEpochFence, OpaqueCursor, PendingSinkCommit, ReadMode, TableId, TableSpec,
    TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
pub(crate) use crate::runner::crash_recovery::{abort_and_chain, chain_err, drain_pending_2pc_for_table};
pub use crate::runner::crash_recovery::recover_table_crash_window;
use crate::runner::dlq_store::StructuredDlqBatch;
pub use crate::runner::epoch_writer::align_sink_table_schema;
use crate::runner::epoch_writer::{
    dispatch_lowered_to_sink, prepare_epoch_bundle, PreparedEpochPlan,
};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::partial_fold::dispatch_folded_partial;
use crate::runner::ring_stage::{combine_ring_and_sink_ledgers, BatchTransformStage};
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
            pipeline_id: 1, table_ord: 1, read_mode: ReadMode::SnapshotThenCdc,
            write_mode: WriteMode::Upsert, split_target_rows: 10_000,
            drop_policy: DropColumnPolicy::KeepNullable, require_exact_once: false,
            low_fence: None, fault_hook: SyncFaultHook::None, source_table_id: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SyncRunReport {
    pub epochs_committed: u64, pub splits_committed: usize, pub recovered_pending_commits: usize,
    pub aborted_orphan_2pc: usize, pub schema_evolutions: usize,
    pub iron_ledger: SyncIronLedger, pub dlq_batches: Vec<RecordBatch>,
}

/// Commits one atomic epoch of [`ChangelogBatch`]es with `TwoPhase` or fenced non-2PC persistence.
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch<K, C>(
    batches: &[ChangelogBatch],
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    effective_mode: WriteMode,
    progress_after: TableSyncProgress,
    cfg: &SyncRunnerConfig,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    commit_changelog_epoch_with_stage(
        batches,
        sink_spec,
        sink,
        ckpt,
        ckpt_store,
        effective_mode,
        progress_after,
        cfg,
        None,
    )
}

/// Commits one atomic epoch through an optional [`BatchTransformStage`] with crash-safe 2-step
/// staged ring publish (`stage_epoch` -> pre-begin DLQ/ledger -> `sync_manifest.json` -> `publish_staged_epoch`).
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch_with_stage<K, C>(
    batches: &[ChangelogBatch],
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    effective_mode: WriteMode,
    progress_after: TableSyncProgress,
    cfg: &SyncRunnerConfig,
    stage: Option<&mut (dyn BatchTransformStage + 'static)>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    commit_changelog_epoch_with_hooks(
        batches,
        sink_spec,
        sink,
        ckpt,
        ckpt_store,
        effective_mode,
        progress_after,
        cfg,
        stage,
        None,
    )
}

/// Full atomic epoch commit supporting optional [`BatchTransformStage`] and optional 2-step
/// staged C1 [`TableFingerprintSession`] (`stage -> sync_manifest.json -> publish`).
#[allow(clippy::too_many_arguments)]
pub fn commit_changelog_epoch_with_hooks<K, C>(
    batches: &[ChangelogBatch],
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    effective_mode: WriteMode,
    progress_after: TableSyncProgress,
    cfg: &SyncRunnerConfig,
    mut stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    mut fp_session: Option<&mut TableFingerprintSession>,
) -> Result<(SyncIronLedger, Vec<RecordBatch>), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let _ = drain_pending_2pc_for_table(sink, ckpt, ckpt_store)?;
    let tbl_key = sink.table_id().canonical_key();
    let eff_ord = if cfg.table_ord > 0 { cfg.table_ord } else { ckpt.allocate_table_ordinal(&tbl_key) };
    let epoch_id = ckpt.next_table_epoch(&tbl_key);
    let prior_fence = ckpt.inflight_fence_for(sink.table_id()).filter(|f| f.epoch_id == epoch_id).cloned();
    let sink_caps = TransactionalTableSink::capabilities(sink);
    let can_partial = sink_caps.supports_partial_column_update
        && !sink_caps.accepts_ordered_op_stream
        && !sink_spec.pk_columns.is_empty()
        && effective_mode == WriteMode::Upsert;
    let src_cursor_str = progress_after.committed_cursor.as_ref().map(|c| {
        c.to_u64()
            .map(|v| format!("{:X}/{:X}", (v >> 32) as u32, v as u32))
            .unwrap_or_else(|| format!("cursor:{}B", c.raw_bytes().len()))
    });

    let mut dlq_batches = Vec::new();
    let mut structured_dlq = Vec::new();
    let mut ring_ledger_opt: Option<SyncIronLedger> = None;
    let mut staged_ring = None;
    let transformed_storage: Vec<ChangelogBatch>;
    let eff_batches: &[ChangelogBatch] = if let Some(s) = stage.as_deref_mut() {
        let tr_tid = cfg.source_table_id.as_ref().unwrap_or_else(|| sink.table_id());
        let tr = s.transform_and_stage_epoch(tr_tid, epoch_id, batches)?;
        for (bi, db) in tr.dlq_batches.iter().enumerate() {
            let nr = db.num_rows();
            if nr > 0 {
                let row_codes = tr
                    .dlq_codes
                    .get(bi)
                    .filter(|v| v.len() == nr)
                    .cloned()
                    .unwrap_or_else(|| vec![DlqErrorCode::WasmTrap; nr]);
                let row_columns = tr
                    .dlq_columns
                    .get(bi)
                    .filter(|v| v.len() == nr)
                    .cloned()
                    .unwrap_or_else(|| vec![None; nr]);
                structured_dlq.push(StructuredDlqBatch {
                    table_name: sink.table_id().qualified_name(),
                    source_cursor: src_cursor_str.clone(),
                    ts_unix_ms: 0,
                    rows: db.clone(),
                    row_codes,
                    row_columns,
                });
            }
        }
        dlq_batches.extend(tr.dlq_batches);
        ring_ledger_opt = Some(tr.ring_ledger);
        staged_ring = tr.staged_ring;
        transformed_storage = tr.batches;
        &transformed_storage
    } else {
        batches
    };

    macro_rules! abort_stage_on_err {
        ($expr:expr) => {
            match $expr {
                Ok(v) => v,
                Err(e) => {
                    if let Some(fp) = fp_session.as_deref_mut() {
                        fp.abort_staged();
                    }
                    if let (Some(s), Some(sr)) = (stage.as_deref_mut(), staged_ring.take()) {
                        if let Err(ab_err) = s.abort_staged_epoch(sr) {
                            return Err(chain_err(e, "and abort_staged_epoch failed", ab_err));
                        }
                    }
                    return Err(e);
                }
            }
        };
    }

    let any_partial = can_partial && eff_batches.iter().any(|b| b.changed_cols_mask.is_some());
    let bundle = abort_stage_on_err!(prepare_epoch_bundle(
        eff_batches, sink_spec, sink.table_id(), src_cursor_str, &effective_mode, sink_caps, any_partial,
    ));
    dlq_batches.extend(bundle.raw_dlq);
    structured_dlq.extend(bundle.structured_dlq);
    let (plan, payload_hash, sink_ledger) = (bundle.plan, bundle.payload_hash, bundle.sink_ledger);

    let epoch_ledger = match ring_ledger_opt {
        Some(ref rl) => abort_stage_on_err!(combine_ring_and_sink_ledgers(rl, &sink_ledger)),
        None => sink_ledger,
    };
    let mut preview_ledger = ckpt.iron_ledger.clone();
    abort_stage_on_err!(preview_ledger.merge(&epoch_ledger));

    let mut preview_checksums = ckpt.table_numeric_checksums.get(&tbl_key).cloned().unwrap_or_default();
    if let Some(fp) = fp_session.as_deref_mut() {
        let mut up_refs: Vec<&RecordBatch> = Vec::new();
        let mut del_refs: Vec<&RecordBatch> = Vec::new();
        match &plan {
            PreparedEpochPlan::Lowered(l) => {
                if let Some(ref u) = l.upsert_batch { up_refs.push(u); }
                up_refs.extend(l.append_batches.iter());
                if let Some(ref d) = l.delete_key_batch { del_refs.push(d); }
            }
            PreparedEpochPlan::Partial(f) => {
                for (u, _) in &f.upserts { up_refs.push(u); }
                if let Some(ref d) = f.delete_keys { del_refs.push(d); }
            }
        }
        let zrefs: Vec<&_> = bundle.aligned_batches.iter().collect();
        abort_stage_on_err!(fp.stage_epoch_upsert_delete(
            epoch_id, &up_refs, &del_refs, &zrefs, &mut preview_checksums
        ));
    }

    let next_attempt = if prior_fence.as_ref().is_some_and(|f| f.payload_hash != payload_hash)
        && sink_caps.commit_guarantee == CommitGuarantee::IdempotentReplay
        && effective_mode == WriteMode::Upsert
    {
        prior_fence.as_ref().map_or(1, |f| f.attempt.saturating_add(1))
    } else {
        prior_fence.as_ref().map_or(0, |f| f.attempt)
    };
    let active_label = deterministic_txn_label_attempt(cfg.pipeline_id, eff_ord, epoch_id, next_attempt);
    let rotated_dlq = abort_stage_on_err!(ckpt_store.persist_structured_dlq(
        cfg.pipeline_id, eff_ord, epoch_id, &structured_dlq
    ));

    abort_stage_on_err!(sink.begin_epoch(&active_label, epoch_id, effective_mode.clone()));
    let dispatch_res = match &plan {
        PreparedEpochPlan::Lowered(lowered) => {
            dispatch_lowered_to_sink(sink, lowered, sink_spec, &effective_mode, epoch_id)
        }
        PreparedEpochPlan::Partial(folded) => dispatch_folded_partial(sink, folded),
    };
    if let Err(e) = dispatch_res {
        let chained = abort_and_chain(sink, &active_label, None, e);
        abort_stage_on_err!(Err(chained));
    }

    let token = abort_stage_on_err!(sink.prepare_epoch(&active_label, epoch_id));
    let is_2pc = sink_caps.commit_guarantee == CommitGuarantee::TwoPhase;
    if cfg.fault_hook == SyncFaultHook::CrashAfterPrepareBeforeManifest {
        let fault = ConnectorError::Transport("injected fault: CrashAfterPrepareBeforeManifest".into());
        let final_err = if !is_2pc { abort_and_chain(sink, &active_label, Some(&token), fault) } else { fault };
        abort_stage_on_err!(Err(final_err));
    }

    let mut final_prog = progress_after;
    let fenced_split_desc = final_prog.inflight_splits.first().cloned();
    final_prog.inflight_splits.clear();

    if is_2pc {
        let mut staged = ckpt.clone();
        staged.committed_epoch = staged.committed_epoch.saturating_add(1);
        staged.table_epochs.insert(tbl_key.clone(), epoch_id);
        staged.iron_ledger = preview_ledger;
        staged.rotated_dlq_rows = staged.rotated_dlq_rows.saturating_add(rotated_dlq);
        if !preview_checksums.is_empty() {
            staged.table_numeric_checksums.insert(tbl_key.clone(), preview_checksums);
        }
        staged.state.table_progress.insert(tbl_key, final_prog);
        staged.state.pending_sink_tokens.push(PendingSinkCommit {
            table: sink.table_id().clone(),
            epoch_id,
            txn_label: active_label.clone(),
            token_bytes: token.0.clone(),
        });
        if let Err(save_err) = ckpt_store.save(&staged) {
            let chained = abort_and_chain(sink, &active_label, Some(&token), save_err);
            abort_stage_on_err!(Err(chained));
        }
        *ckpt = staged.clone();
        if cfg.fault_hook == SyncFaultHook::CrashAfterManifestBeforeCommit {
            return Err(ConnectorError::Transport("injected fault: CrashAfterManifestBeforeCommit".into()));
        }
        sink.commit_epoch(&token)?;
        staged.state.pending_sink_tokens.retain(|p| !(p.table == *sink.table_id() && p.epoch_id == epoch_id));
        ckpt_store.save(&staged)?;
        *ckpt = staged;
    } else {
        let mut fenced = ckpt.clone();
        fenced.state.inflight_epoch_fences.insert(
            tbl_key.clone(),
            InFlightEpochFence {
                table: sink.table_id().clone(),
                epoch_id,
                txn_label: active_label.clone(),
                attempt: next_attempt,
                payload_hash,
                upper_cursor: final_prog.committed_cursor.clone(),
                split_desc: fenced_split_desc,
                split_cursor: final_prog.split_cursor.clone(),
            },
        );
        if let Err(save_err) = ckpt_store.save(&fenced) {
            let chained = abort_and_chain(sink, &active_label, Some(&token), save_err);
            abort_stage_on_err!(Err(chained));
        }
        *ckpt = fenced.clone();
        if cfg.fault_hook == SyncFaultHook::CrashAfterManifestBeforeCommit {
            let fault = ConnectorError::Transport("injected fault: CrashAfterManifestBeforeCommit".into());
            let chained = abort_and_chain(sink, &active_label, Some(&token), fault);
            abort_stage_on_err!(Err(chained));
        }
        sink.commit_epoch(&token)?;
        let mut committed = fenced;
        committed.state.inflight_epoch_fences.remove(&tbl_key);
        committed.committed_epoch = committed.committed_epoch.saturating_add(1);
        committed.table_epochs.insert(tbl_key.clone(), epoch_id);
        committed.iron_ledger = preview_ledger;
        committed.rotated_dlq_rows = committed.rotated_dlq_rows.saturating_add(rotated_dlq);
        if !preview_checksums.is_empty() {
            committed.table_numeric_checksums.insert(tbl_key.clone(), preview_checksums);
        }
        committed.state.table_progress.insert(tbl_key, final_prog);
        ckpt_store.save(&committed)?;
        *ckpt = committed;
    }
    if let Some(fp) = fp_session {
        fp.publish_staged()?;
    }
    if let Some(s) = stage {
        if let Some(sr) = staged_ring {
            s.publish_staged_epoch(sr)?;
        }
        s.commit_side_effects()?;
    }
    Ok((epoch_ledger, dlq_batches))
}
