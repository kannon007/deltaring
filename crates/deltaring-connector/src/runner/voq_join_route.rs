//! M2 Extensions for [`MultiTableVoqDriver`]:
//! - `B4.1` 2-table `route_to_table` streaming joins sharing ONE `sink_ord` & `RingTransformStage`
//! - `B5.1` Startup-only once-per-namespace PG orphan `_qst_p{pid}_*` staging table cleanup
//! - `C2` Explicit New-Column DDL Guard (`Allow | MaskDefault | PauseTable`) across restarts
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use arrow_array::RecordBatch;
use arrow_schema::Schema;

use crate::coordinator::{TableControlEvent, TableVoqSegment, TableVoqState};
use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, SourceCapabilities, SyncPhase,
    TableId, TableSpec, TableSyncProgress, WriteMode,
};
use crate::new_column_guard::{
    evaluate_new_columns, guard_rejection_error, NewColumnAction, NewColumnGuardConfig,
};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
use crate::runner::job_stream_init::resolve_cdc_flush_write_mode;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch_timed_with_global_cursor,
    recover_table_crash_window, SyncRunnerConfig,
};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::voq_driver::{ManagedTableSink, MultiTableVoqDriver, VoqRoundReport};

/// Shared physical sink & stateful ring transform slot backing a 2-table streaming join
/// (`route_to_table`: both source tables share ONE `sink_ord`, ONE `ring/t{sink_ord}/`,
/// and ONE `table_epochs[sink_key]`).
pub(crate) struct RoutedSinkSlot {
    pub(crate) table_ord: u32,
    pub(crate) sink_spec: TableSpec,
    pub(crate) write_mode: WriteMode,
    pub(crate) needs_window1_abort: bool,
    pub(crate) sink: Box<dyn ManagedTableSink>,
    pub(crate) transform: Box<dyn BatchTransformStage>,
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Attaches the Commercial C2 explicit new-column DDL guard (`Allow | MaskDefault | PauseTable`).
    pub fn with_new_column_guard(mut self, guard: NewColumnGuardConfig) -> Self {
        self.new_column_guard = guard;
        self
    }

    /// Evaluates the C2 new-column guard against `observed_schema` BEFORE `sink.apply_plan`:
    /// - Persists `baseline_declared_columns` atomically on first discovery when no explicit list is set.
    /// - Under `MaskDefault`: registers undeclared columns on `transform` BEFORE any batch flows.
    /// - Under `PauseTable`: returns `Err(ConnectorError::PreflightRejected(...))` BEFORE DDL!
    pub(crate) fn enforce_new_column_guard_with_stage(
        &mut self,
        source_table: &TableId,
        observed_schema: &Schema,
        transform: Option<&mut Box<dyn BatchTransformStage>>,
    ) -> Result<(), ConnectorError> {
        let decision = evaluate_new_columns(
            source_table, observed_schema, &self.new_column_guard, &self.ckpt.baseline_declared_columns,
        );
        if let Some(baseline) = decision.baseline_to_persist {
            self.ckpt.baseline_declared_columns.insert(source_table.canonical_key(), baseline);
            self.ckpt_store.save(&self.ckpt)?;
        }
        match decision.action {
            NewColumnAction::Allow => Ok(()),
            NewColumnAction::MaskColumns(cols) => match transform {
                Some(tr) => tr.register_fail_closed_mask_columns(&cols),
                None => Err(guard_rejection_error(format!(
                    "C2 new_column_policy=mask_default for '{}' requires an active privacy_mask transform stage (undeclared columns {:?})",
                    source_table.qualified_name(), cols
                ))),
            },
            NewColumnAction::PauseTable { reason } => Err(guard_rejection_error(reason)),
        }
    }

    /// Evaluates the C2 guard for an already-registered table (live CDC `SchemaChanged` / async DDL).
    pub(crate) fn enforce_new_column_guard_for_registered(
        &mut self,
        source_table: &TableId,
        observed_schema: &Schema,
    ) -> Result<(), ConnectorError> {
        let mut tr = self.transforms.remove(source_table);
        let res = self.enforce_new_column_guard_with_stage(source_table, observed_schema, tr.as_mut());
        if let Some(t) = tr { self.transforms.insert(source_table.clone(), t); }
        res
    }

    /// Evaluates the C2 guard for a routed join source table against the shared routed transform.
    pub(crate) fn enforce_new_column_guard_for_routed(
        &mut self,
        source_table: &TableId,
        target_sink_id: &TableId,
        observed_schema: &Schema,
    ) -> Result<(), ConnectorError> {
        let mut slot = self.routed_sinks.remove(target_sink_id);
        let res = self.enforce_new_column_guard_with_stage(
            source_table, observed_schema, slot.as_mut().map(|s| &mut s.transform),
        );
        if let Some(s) = slot { self.routed_sinks.insert(target_sink_id.clone(), s); }
        res
    }

    /// Quarantines a table during startup registration (e.g. offline `ALTER TABLE ADD COLUMN`
    /// detected across restart under `NewColumnPolicy::PauseTable`) BEFORE `sink.apply_plan`,
    /// preserving sibling tables and preventing any plaintext leakage.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn quarantine_on_startup_rejection(
        &mut self,
        source_spec: TableSpec,
        sink: Box<dyn ManagedTableSink>,
        ord: u32,
        write_mode: WriteMode,
        source_caps: SourceCapabilities,
        reason: String,
        deferred_w1_abort: bool,
    ) -> Result<(), ConnectorError> {
        let sink_key = sink.table_id().canonical_key();
        let saved_cur = self
            .ckpt
            .state
            .table_progress
            .get(&sink_key)
            .and_then(|p| p.committed_cursor.clone());
        self.voq.register_table(source_spec.id.clone(), saved_cur.clone());
        self.voq.restore_quarantined(&source_spec.id, reason.clone())?;
        if !deferred_w1_abort {
            self.ckpt.state.inflight_epoch_fences.remove(&sink_key);
            self.ckpt.state.inflight_fence_owners.remove(&sink_key);
        }
        self.ckpt.state.table_progress.insert(
            sink_key,
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: saved_cur,
            },
        );
        let fb = TableSpec::new(
            sink.table_id().clone(),
            source_spec.schema.clone(),
            source_spec.pk_columns.clone(),
        );
        self.tables.insert(
            source_spec.id.clone(),
            crate::runner::voq_driver::RegisteredTableEntry {
                table_ord: ord,
                source_caps,
                source_spec,
                sink_spec: fb,
                write_mode,
                needs_window1_abort: deferred_w1_abort,
                sink,
            },
        );
        self.ckpt_store.save(&self.ckpt)?;
        Ok(())
    }

    /// Registers TWO source tables (`left_spec`, `right_spec`) routing into ONE shared sink table,
    /// ONE `sink_ord`, and ONE shared stateful [`BatchTransformStage`] (`ring/t{sink_ord}/`).
    pub fn register_routed_join_tables(
        &mut self,
        left_spec: TableSpec,
        right_spec: TableSpec,
        mut sink: Box<dyn ManagedTableSink>,
        write_mode: WriteMode,
        mut transform: Box<dyn BatchTransformStage>,
    ) -> Result<(), ConnectorError> {
        let (sink_id, sink_key) = (sink.table_id().clone(), sink.table_id().canonical_key());
        if self.tables.contains_key(&left_spec.id) || self.tables.contains_key(&right_spec.id)
            || self.route_to_table.contains_key(&left_spec.id) || self.route_to_table.contains_key(&right_spec.id)
            || self.routed_sinks.contains_key(&sink_id)
        {
            return Err(ConnectorError::InvalidInput(format!(
                "duplicate routed join registration for '{}' / '{}' -> '{}'", left_spec.id, right_spec.id, sink_id
            )));
        }
        let ord = self.ckpt.allocate_table_ordinal(&sink_key);
        let (left_prog, right_prog) =
            self.routed_join_saved_leg_progress(&left_spec.id, &right_spec.id, &sink_key);
        let left_q = left_prog.as_ref().and_then(|p| match &p.phase { SyncPhase::Quarantined { reason } => Some(reason.clone()), _ => None });
        let right_q = right_prog.as_ref().and_then(|p| match &p.phase { SyncPhase::Quarantined { reason } => Some(reason.clone()), _ => None });
        let left_cur = left_prog.and_then(|p| p.committed_cursor);
        let right_cur = right_prog.and_then(|p| p.committed_cursor);
        let both_q = left_q.is_some() && right_q.is_some();
        self.ckpt_store.save(&self.ckpt)?;

        let (sink_spec, deferred_w1_abort) = if both_q {
            let deferred = self.recover_quarantined_sink_best_effort(&mut *sink, ord)?;
            let cur_table_epoch = self.ckpt.table_epochs.get(&sink_key).copied().unwrap_or(0);
            transform.reconcile_on_startup(cur_table_epoch)?;
            if !deferred
                && (self.ckpt.state.inflight_epoch_fences.remove(&sink_key).is_some()
                    || self.ckpt.state.inflight_fence_owners.remove(&sink_key).is_some())
            {
                self.ckpt_store.save(&self.ckpt)?;
            }
            (TableSpec::new(sink_id.clone(), left_spec.schema.clone(), left_spec.pk_columns.clone()), deferred)
        } else {
            let (recovered_ckpt, _, _) =
                recover_table_crash_window(&mut *sink, &mut self.ckpt_store, self.pipeline_id, ord)?;
            self.ckpt = recovered_ckpt;
            let cur_table_epoch = self.ckpt.table_epochs.get(&sink_key).copied().unwrap_or(0);
            transform.reconcile_on_startup(cur_table_epoch)?;
            if left_q.is_none() {
                self.enforce_new_column_guard_with_stage(&left_spec.id, left_spec.schema.as_ref(), Some(&mut transform))?;
            }
            if right_q.is_none() {
                self.enforce_new_column_guard_with_stage(&right_spec.id, right_spec.schema.as_ref(), Some(&mut transform))?;
            }
            let out_spec = transform.output_table_spec(&left_spec)?;
            let eff_spec = TableSpec::new(sink_id.clone(), out_spec.schema, out_spec.pk_columns);
            let cfg = SyncRunnerConfig {
                pipeline_id: self.pipeline_id, table_ord: ord, read_mode: ReadMode::CdcOnly,
                write_mode: write_mode.clone(), drop_policy: self.drop_policy,
                require_exact_once: self.require_exact_once, ..Default::default()
            };
            (align_sink_table_schema(self.source_caps, &eff_spec, &mut *sink, &cfg)?.0, false)
        };
        self.voq.register_table(left_spec.id.clone(), left_cur);
        self.voq.register_table(right_spec.id.clone(), right_cur);
        if let Some(reason) = left_q { self.voq.restore_quarantined(&left_spec.id, reason)?; }
        if let Some(reason) = right_q { self.voq.restore_quarantined(&right_spec.id, reason)?; }
        self.route_to_table.insert(left_spec.id, sink_id.clone());
        self.route_to_table.insert(right_spec.id, sink_id.clone());
        self.routed_sinks.insert(
            sink_id,
            RoutedSinkSlot {
                table_ord: ord,
                sink_spec,
                write_mode,
                needs_window1_abort: deferred_w1_abort,
                sink,
                transform,
            },
        );
        Ok(())
    }

    /// Invoked strictly ONCE at job startup AFTER ALL matched tables finish `recover_table_crash_window`.
    /// Deduplicates by sink namespace so orphan `_qst_p{pid}_*` cleanup runs once per target schema.
    pub fn cleanup_orphan_staging_tables_once(&mut self) -> Result<usize, ConnectorError> {
        let mut seen_ns = BTreeSet::new();
        let mut total = 0usize;
        for entry in self.tables.values_mut() {
            let ns = entry.sink.table_id().namespace.clone();
            if seen_ns.insert(ns) {
                total += entry.sink.cleanup_orphan_staging_tables(self.pipeline_id)?;
            }
        }
        for slot in self.routed_sinks.values_mut() {
            let ns = slot.sink.table_id().namespace.clone();
            if seen_ns.insert(ns) {
                total += slot.sink.cleanup_orphan_staging_tables(self.pipeline_id)?;
            }
        }
        Ok(total)
    }

    /// Returns all registered source table IDs (including routed 2-table join sources).
    pub(crate) fn all_registered_source_tables(&self) -> Vec<TableId> {
        let mut ids: Vec<TableId> = self
            .tables
            .keys()
            .chain(self.route_to_table.keys())
            .cloned()
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn table_voq_state(&self, source_table: &TableId) -> Option<&TableVoqState> { self.voq.table_state(source_table) }
    pub fn iron_ledger(&self) -> &SyncIronLedger { &self.ckpt.iron_ledger }
    pub fn checkpoint(&self) -> &PersistedSyncCheckpoint { &self.ckpt }

    pub fn active_table_ids(&self) -> Vec<TableId> {
        self.all_registered_source_tables().into_iter()
            .filter(|tid| !matches!(self.voq.table_state(tid), Some(TableVoqState::Quarantined { .. })))
            .collect()
    }

    pub fn quarantined_table_ids(&self) -> Vec<TableId> {
        self.all_registered_source_tables().into_iter()
            .filter(|tid| matches!(self.voq.table_state(tid), Some(TableVoqState::Quarantined { .. })))
            .collect()
    }

    pub fn backfilling_table_ids(&self) -> Vec<TableId> {
        self.all_registered_source_tables().into_iter()
            .filter(|tid| matches!(self.voq.table_state(tid), Some(TableVoqState::Backfilling { .. })))
            .collect()
    }

    pub fn reload_all_wasm(&mut self) -> Result<Option<u64>, ConnectorError> {
        let mut latest = None;
        for tr in self.transforms.values_mut().chain(self.routed_sinks.values_mut().map(|s| &mut s.transform)) {
            if let Some(gen) = tr.reload_wasm()? { latest = Some(gen); }
        }
        Ok(latest)
    }

    pub(crate) fn quarantine_routed_siblings_on_truncate(
        &mut self, tid: &TableId, msg: &str, seg: Option<&TableVoqSegment>, rep: &mut VoqRoundReport,
    ) -> Result<(), ConnectorError> {
        if !matches!(seg, Some(TableVoqSegment::Control(TableControlEvent::Truncated { .. }))) { return Ok(()); }
        let Some(target_sink_id) = self.route_to_table.get(tid).cloned() else { return Ok(()); };
        let siblings: Vec<TableId> = self.route_to_table.iter()
            .filter(|(k, v)| *v == &target_sink_id && *k != tid)
            .map(|(k, _)| k.clone())
            .collect();
        for sib in siblings {
            if !matches!(self.voq.table_state(&sib), Some(TableVoqState::Quarantined { .. })) {
                self.voq.restore_quarantined(&sib, msg.to_string())?;
                self.persist_quarantine(&sib, msg.to_string())?;
                rep.newly_quarantined.push(sib);
            }
        }
        Ok(())
    }

    /// Flushes batches from one side of a 2-table `route_to_table` streaming join through the
    /// shared target sink & shared `RingTransformStage` (`ring/t{sink_ord}/`).
    pub(crate) fn flush_routed_join_batches(
        &mut self,
        source_table: &TableId,
        target_sink_id: &TableId,
        drained: Vec<(OpaqueCursor, ChangelogBatch)>,
        override_mode: Option<WriteMode>,
        explicit_cursor: Option<OpaqueCursor>,
    ) -> Result<Vec<RecordBatch>, ConnectorError> {
        if matches!(override_mode, Some(WriteMode::OverwriteTable | WriteMode::OverwritePartition(_))) {
            return Err(ConnectorError::PreflightRejected(format!(
                "destructive overwrite on routed join '{}' -> '{}' is rejected to prevent phantom join state",
                source_table.qualified_name(), target_sink_id.qualified_name()
            )));
        }
        if self.is_blocked_by_sibling_fence(source_table) {
            return Err(ConnectorError::Transport(format!(
                "routed join sink '{}' has a pending inflight epoch fence owned by sibling source table",
                target_sink_id.qualified_name()
            )));
        }
        self.drain_window2_pending_for_table(source_table)?;
        let last_cur = explicit_cursor.or_else(|| drained.last().map(|(c, _)| c.clone()));
        let batches: Vec<_> = drained.into_iter().map(|(_, b)| b).collect();
        let preview_global = last_cur.as_ref().and_then(|_| {
            self.voq.preview_global_min_cursor_assuming_committed(&[source_table])
        });
        let Some(slot) = self.routed_sinks.get_mut(target_sink_id) else {
            return Ok(Vec::new());
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: slot.table_ord, read_mode: ReadMode::CdcOnly,
            write_mode: slot.write_mode.clone(), drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once, source_table_id: Some(source_table.clone()),
            ..Default::default()
        };
        let prev_prog = self.ckpt.state.table_progress.get(&source_table.canonical_key());
        let eff_cur = last_cur.clone().or_else(|| prev_prog.and_then(|p| p.committed_cursor.clone()));
        let prog = crate::runner::voq_group_commit::build_progress(prev_prog, &eff_cur);
        let mode = resolve_cdc_flush_write_mode(source_table, &slot.write_mode, override_mode)?;
        let res = commit_changelog_epoch_timed_with_global_cursor(
            &batches, &slot.sink_spec, &mut *slot.sink, &mut self.ckpt, &mut self.ckpt_store,
            mode, prog, &cfg, Some(slot.transform.as_mut()), None, preview_global,
        );
        if res.is_ok() {
            if let Some(c) = last_cur {
                self.voq.mark_table_committed(source_table, c);
            }
        }
        res.map(|(_, dlqs, timing)| {
            self.last_table_work_us.insert(source_table.clone(), timing.per_table_work_us());
            self.stage_timings.record_table_epoch(&source_table.qualified_name(), &timing);
            dlqs
        })
    }
}
