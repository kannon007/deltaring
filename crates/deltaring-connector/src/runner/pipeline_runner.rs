//! End-to-End Heterogeneous Sync Pipeline Runner, Dual-Window 2PC & Non-2PC Fenced Recovery
//! (`deltaring-connector::runner::pipeline_runner`).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};

use crate::lowering::lower_epoch_batches_with_kinds;
use crate::model::{
    deterministic_txn_label, ChangelogBatch, CommitGuarantee, ConnectorError, InFlightEpochFence,
    OpaqueCursor, PendingSinkCommit, ReadMode, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
use crate::runner::coercion::align_batch_to_sink_spec;
use crate::runner::epoch_writer::{
    dispatch_lowered_to_sink, hash_lowered_output, is_lossless_sink_superset,
};
use crate::runner::partial_fold::write_partial_mask_epoch;
use crate::schema_planner::{
    diff_table_schema, normalize_table_spec, preflight_validate_pipeline, CasePolicy,
    DropColumnPolicy, TableSchemaPlan,
};
use crate::sink_api::{PreparedToken, SinkSchemaAdmin, TransactionalTableSink};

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

pub(crate) fn drain_pending_2pc_for_table<K, C>(
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
) -> Result<usize, ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let target_tbl = sink.table_id().clone();
    if !ckpt.has_pending_token_for(&target_tbl) {
        return Ok(0);
    }
    let mut recovered = 0usize;
    let mut remaining = Vec::new();
    let mut it = std::mem::take(&mut ckpt.state.pending_sink_tokens).into_iter();
    while let Some(p) = it.next() {
        if p.table == target_tbl {
            if let Err(e) = sink.commit_epoch(&PreparedToken(p.token_bytes.clone())) {
                remaining.push(p);
                remaining.extend(it);
                ckpt.state.pending_sink_tokens = remaining;
                if recovered > 0 {
                    let _ = ckpt_store.save(ckpt);
                }
                return Err(e);
            }
            recovered += 1;
        } else {
            remaining.push(p);
        }
    }
    ckpt.state.pending_sink_tokens = remaining;
    if recovered > 0 {
        ckpt_store.save(ckpt)?;
    }
    Ok(recovered)
}

/// Executes startup crash-window recovery (`CONNECTOR_ARCHITECTURE.md` §8.4).
pub fn recover_table_crash_window<K, C>(
    sink: &mut K,
    ckpt_store: &mut C,
    pipeline_id: u32,
    table_ord: u32,
) -> Result<(PersistedSyncCheckpoint, usize, usize), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let loaded = ckpt_store.load()?;
    let had_prior = loaded.is_some();
    let mut ckpt = match loaded {
        Some(c) if c.pipeline_id != pipeline_id => {
            return Err(ConnectorError::InvalidInput(format!(
                "checkpoint pipeline_id mismatch: manifest={} vs requested={pipeline_id}",
                c.pipeline_id
            )));
        }
        Some(c) => c,
        None => PersistedSyncCheckpoint { pipeline_id, ..Default::default() },
    };
    let tbl_key = sink.table_id().canonical_key();
    let eff_ord = if table_ord > 0 {
        ckpt.state.table_ordinals.entry(tbl_key.clone()).or_insert(table_ord);
        table_ord
    } else {
        ckpt.allocate_table_ordinal(&tbl_key)
    };
    let recovered = drain_pending_2pc_for_table(sink, &mut ckpt, ckpt_store)?;
    let orphan_epoch = ckpt.next_table_epoch(&tbl_key);
    sink.abort_by_label(&deterministic_txn_label(pipeline_id, eff_ord, orphan_epoch), None)?;
    let is_2pc = TransactionalTableSink::capabilities(sink).commit_guarantee == CommitGuarantee::TwoPhase;
    let aborted = usize::from(is_2pc && had_prior && recovered == 0);
    Ok((ckpt, recovered, aborted))
}

/// Validates source/sink capabilities and creates or evolves the target sink schema outside any tx.
pub fn align_sink_table_schema<K>(
    source_caps: crate::model::SourceCapabilities,
    source_spec: &TableSpec,
    sink: &mut K,
    cfg: &SyncRunnerConfig,
) -> Result<(TableSpec, bool), ConnectorError>
where
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
{
    let sink_caps = SinkSchemaAdmin::capabilities(sink);
    let has_cdc = matches!(cfg.read_mode, ReadMode::CdcOnly | ReadMode::SnapshotThenCdc);
    preflight_validate_pipeline(
        source_caps,
        sink_caps,
        source_spec,
        &cfg.write_mode,
        has_cdc,
        cfg.require_exact_once,
    )?;

    let sink_tbl = sink.table_id().clone();
    let desired = if sink_caps.case_sensitive_identifiers {
        TableSpec::new(sink_tbl.clone(), source_spec.schema.clone(), source_spec.pk_columns.clone())
    } else {
        let norm = normalize_table_spec(source_spec, CasePolicy::Lowercase, false)?;
        TableSpec::new(sink_tbl.clone(), norm.schema, norm.pk_columns)
    };

    let existing = match sink.inspect_table(&sink_tbl)? {
        Some(live) if !sink_caps.case_sensitive_identifiers => {
            Some(normalize_table_spec(&live, CasePolicy::Lowercase, false)?)
        }
        other => other,
    };

    let adjusted_desired = if let Some(ref live) = existing {
        let fields: Vec<Field> = desired
            .schema
            .fields()
            .iter()
            .map(|df| {
                let is_pk = desired.pk_columns.iter().any(|k| {
                    if sink_caps.case_sensitive_identifiers { k == df.name() } else { k.eq_ignore_ascii_case(df.name()) }
                });
                match live.schema.column_with_name(df.name()) {
                    Some((_, ef)) if is_lossless_sink_superset(df, ef, is_pk) => ef.clone(),
                    _ => (**df).clone(),
                }
            })
            .collect();
        Arc::new(Schema::new(fields))
    } else {
        Arc::clone(&desired.schema)
    };

    let plan = diff_table_schema(
        existing.as_ref().map(|s| s.schema.as_ref()),
        adjusted_desired.as_ref(),
        &desired.pk_columns,
        cfg.drop_policy,
    )?;
    let changed = !matches!(plan, TableSchemaPlan::NoOp);
    if changed {
        sink.apply_plan(&sink_tbl, &plan)?;
    }
    let final_spec = match sink.inspect_table(&sink_tbl)? {
        Some(live) if !sink_caps.case_sensitive_identifiers => {
            normalize_table_spec(&live, CasePolicy::Lowercase, false)?
        }
        Some(live) => live,
        None => desired,
    };
    Ok((final_spec, changed))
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
    let _ = drain_pending_2pc_for_table(sink, ckpt, ckpt_store)?;
    let tbl_key = sink.table_id().canonical_key();
    let eff_ord = if cfg.table_ord > 0 { cfg.table_ord } else { ckpt.allocate_table_ordinal(&tbl_key) };
    let epoch_id = ckpt.next_table_epoch(&tbl_key);
    let base_label = deterministic_txn_label(cfg.pipeline_id, eff_ord, epoch_id);
    let prior_fence = ckpt.inflight_fence_for(sink.table_id()).filter(|f| f.epoch_id == epoch_id).cloned();
    let sink_caps = TransactionalTableSink::capabilities(sink);
    let cs = sink_caps.case_sensitive_identifiers;
    let can_partial = sink_caps.supports_partial_column_update
        && !sink_caps.accepts_ordered_op_stream
        && !sink_spec.pk_columns.is_empty()
        && effective_mode == WriteMode::Upsert;

    let mut epoch_ledger = SyncIronLedger::default();
    let mut dlq_batches = Vec::new();
    let mut payload_hash = 0u64;
    let mut active_label = base_label.clone();

    let write_res: Result<(), ConnectorError> = (|| {
        let any_partial = can_partial && batches.iter().any(|b| b.changed_cols_mask.is_some());
        if !any_partial {
            let mut raw_in = 0u64;
            let mut aligned_qbs = Vec::with_capacity(batches.len());
            for cb in batches {
                raw_in += cb.batch.num_rows() as u64;
                let (aqb, dlq_rb) = align_batch_to_sink_spec(&cb.batch, sink_spec, None, cs)?;
                if let Some(d) = dlq_rb { dlq_batches.push(d); }
                aligned_qbs.push((aqb, cb.row_kinds.as_deref()));
            }
            let pairs: Vec<_> = aligned_qbs.iter().map(|(q, k)| (q, *k)).collect();
            let lowered = lower_epoch_batches_with_kinds(&pairs, &sink_spec.pk_columns, &effective_mode, sink_caps)?;
            payload_hash = hash_lowered_output(&lowered);
            if prior_fence.as_ref().is_some_and(|f| f.payload_hash != payload_hash)
                && sink_caps.commit_guarantee == CommitGuarantee::IdempotentReplay
                && effective_mode == WriteMode::Upsert
            {
                active_label = format!("{base_label}_r");
            }
            sink.begin_epoch(&active_label, epoch_id, effective_mode.clone())?;
            epoch_ledger.absorb_lowering(raw_in, &lowered.ledger)?;
            dispatch_lowered_to_sink(sink, &lowered, sink_spec, &effective_mode, epoch_id)?;
        } else {
            sink.begin_epoch(&active_label, epoch_id, effective_mode.clone())?;
            payload_hash = write_partial_mask_epoch(sink, batches, sink_spec, cs, &mut dlq_batches, &mut epoch_ledger)?;
        }
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = sink.abort_by_label(&active_label, None);
        return Err(e);
    }

    let token = sink.prepare_epoch(&active_label, epoch_id)?;
    let is_2pc = sink_caps.commit_guarantee == CommitGuarantee::TwoPhase;
    if cfg.fault_hook == SyncFaultHook::CrashAfterPrepareBeforeManifest {
        if !is_2pc {
            let _ = sink.abort_by_label(&active_label, Some(&token));
        }
        return Err(ConnectorError::Transport("injected fault: CrashAfterPrepareBeforeManifest".into()));
    }

    ckpt_store.persist_dlq_batches(cfg.pipeline_id, eff_ord, epoch_id, &dlq_batches)?;
    let mut final_prog = progress_after;
    let fenced_split_desc = final_prog.inflight_splits.first().cloned();
    final_prog.inflight_splits.clear();

    if is_2pc {
        let mut staged = ckpt.clone();
        staged.committed_epoch = staged.committed_epoch.saturating_add(1);
        staged.table_epochs.insert(tbl_key.clone(), epoch_id);
        if let Err(e) = staged.iron_ledger.merge(&epoch_ledger) {
            let _ = sink.abort_by_label(&active_label, Some(&token));
            return Err(e);
        }
        staged.state.table_progress.insert(tbl_key, final_prog);
        staged.state.pending_sink_tokens.push(PendingSinkCommit {
            table: sink.table_id().clone(),
            epoch_id,
            txn_label: active_label.clone(),
            token_bytes: token.0.clone(),
        });
        if let Err(save_err) = ckpt_store.save(&staged) {
            let _ = sink.abort_by_label(&active_label, Some(&token));
            return Err(save_err);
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
                payload_hash,
                upper_cursor: final_prog.committed_cursor.clone(),
                split_desc: fenced_split_desc,
                split_cursor: final_prog.split_cursor.clone(),
            },
        );
        if let Err(save_err) = ckpt_store.save(&fenced) {
            let _ = sink.abort_by_label(&active_label, Some(&token));
            return Err(save_err);
        }
        *ckpt = fenced.clone();
        if cfg.fault_hook == SyncFaultHook::CrashAfterManifestBeforeCommit {
            let _ = sink.abort_by_label(&active_label, Some(&token));
            return Err(ConnectorError::Transport("injected fault: CrashAfterManifestBeforeCommit".into()));
        }
        sink.commit_epoch(&token)?;
        let mut committed = fenced;
        committed.state.inflight_epoch_fences.remove(&tbl_key);
        committed.committed_epoch = committed.committed_epoch.saturating_add(1);
        committed.table_epochs.insert(tbl_key.clone(), epoch_id);
        committed.iron_ledger.merge(&epoch_ledger)?;
        committed.state.table_progress.insert(tbl_key, final_prog);
        ckpt_store.save(&committed)?;
        *ckpt = committed;
    }
    Ok((epoch_ledger, dlq_batches))
}
