//! Per-Table Segment Execution, Quarantine Persistence & Async-DDL Helpers for [`MultiTableVoqDriver`].

use arrow_array::RecordBatch;

use crate::coordinator::{CappedPopOutcome, TableControlEvent, TableVoqSegment, TableVoqState};
use crate::model::{
    deterministic_txn_label, ChangelogBatch, CommitGuarantee, ConnectorError, OpaqueCursor,
    ReadMode, SyncPhase, TableId, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::job_stream_init::resolve_cdc_flush_write_mode;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch_timed_with_global_cursor,
    drain_pending_2pc_for_table, SyncRunnerConfig,
};
use crate::runner::voq_driver::{MultiTableVoqDriver, VoqRoundReport};
use crate::runner::voq_group_commit::build_progress;
use crate::sink_api::TransactionalTableSink;
use crate::source_api::MultiplexedCdcStream;

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Flushes ALL pre-DDL `Data` and `Control` segments (incl. Fjall scratch backlog) in causal
    /// order before entering `DdlBacklogSpilling`; rejects while `Backfilling` and restores exact
    /// segment ordering if any pre-DDL segment fails (`A-05`).
    pub fn pause_table_for_async_ddl(&mut self, source_table: &TableId) -> Result<(), ConnectorError> {
        if matches!(self.voq.table_state(source_table), Some(TableVoqState::Backfilling { .. })) {
            return Err(ConnectorError::PreflightRejected(format!(
                "cannot pause '{source_table}' for async DDL while table is Backfilling"
            )));
        }
        if matches!(
            self.voq.table_state(source_table),
            Some(TableVoqState::Quarantined { .. } | TableVoqState::DdlBacklogSpilling)
        ) {
            return Ok(());
        }
        self.drain_window2_pending_for_table(source_table)?;
        while self.voq.has_spilled_backlog(source_table) || self.voq.has_queued_items(source_table) {
            if self.voq.has_spilled_backlog(source_table) {
                self.voq.pump_table_spill_backlog(source_table)?;
            }
            let CappedPopOutcome::Segment(seg) =
                self.voq.pop_next_segment_capped(source_table, None)?
            else {
                break;
            };
            let backup = seg.clone();
            if let Err(e) = self.execute_single_segment(source_table, seg) {
                if !self.has_pending_w2_for_source(source_table) {
                    self.voq.requeue_segment_front(source_table, backup);
                }
                return Err(e);
            }
        }
        let pre_segs = self.voq.begin_async_ddl_all_segments(source_table)?;
        let mut iter = pre_segs.into_iter();
        while let Some(seg) = iter.next() {
            let backup = seg.clone();
            if let Err(e) = self.execute_single_segment(source_table, seg) {
                let mut unexecuted = Vec::new();
                if !self.has_pending_w2_for_source(source_table) {
                    unexecuted.push(backup);
                }
                unexecuted.extend(iter);
                if let Err(cancel_err) = self.voq.cancel_async_ddl(source_table, unexecuted) {
                    return Err(ConnectorError::Protocol(format!(
                        "{e}; and cancel_async_ddl failed: {cancel_err}"
                    )));
                }
                return Err(e);
            }
        }
        Ok(())
    }

    fn apply_table_schema_evolution(
        &mut self,
        source_table: &TableId,
        new_source_spec: TableSpec,
        persist_ckpt: bool,
    ) -> Result<bool, ConnectorError> {
        if self.tables.contains_key(source_table) {
            self.drain_window2_pending_for_table(source_table)?;
            self.enforce_new_column_guard_for_registered(source_table, new_source_spec.schema.as_ref())?;
            let eff_spec = match self.transforms.get_mut(source_table) {
                Some(tr) => tr.output_table_spec(&new_source_spec)?,
                None => new_source_spec.clone(),
            };
            let entry = self.tables.get_mut(source_table).expect("registered table");
            let cfg = SyncRunnerConfig {
                pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
                write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy,
                require_exact_once: self.require_exact_once, ..Default::default()
            };
            let (new_sink_spec, _) =
                align_sink_table_schema(entry.source_caps, &eff_spec, &mut *entry.sink, &cfg)?;
            entry.source_spec = new_source_spec;
            entry.sink_spec = new_sink_spec;
            return self.invalidate_table_fingerprint_and_checksums(source_table, persist_ckpt);
        }
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            self.drain_window2_pending_for_table(source_table)?;
            self.enforce_new_column_guard_for_routed(
                source_table,
                &target_sink_id,
                new_source_spec.schema.as_ref(),
            )?;
        }
        Ok(false)
    }

    pub fn complete_async_ddl(
        &mut self,
        source_table: &TableId,
        new_source_spec: TableSpec,
    ) -> Result<usize, ConnectorError> {
        let _ = self.apply_table_schema_evolution(source_table, new_source_spec, true)?;
        self.voq.finish_async_ddl(source_table)
    }

    pub(crate) fn drain_window2_pending_for_table(
        &mut self,
        source_table: &TableId,
    ) -> Result<(), ConnectorError> {
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            if let Some(slot) = self.routed_sinks.get_mut(&target_sink_id) {
                let drained = drain_pending_2pc_for_table(&mut *slot.sink, &mut self.ckpt, &mut self.ckpt_store)?;
                if slot.needs_window1_abort {
                    let tbl_key = slot.sink.table_id().canonical_key();
                    let orphan_epoch = self.ckpt.next_table_epoch(&tbl_key);
                    let lbl = deterministic_txn_label(self.pipeline_id, slot.table_ord, orphan_epoch);
                    slot.sink.abort_by_label(&lbl, None)?;
                    slot.needs_window1_abort = false;
                }
                if drained > 0 {
                    slot.transform.publish_pending_w2_epoch()?;
                }
            }
            return Ok(());
        }
        let Some(entry) = self.tables.get_mut(source_table) else {
            return Ok(());
        };
        let drained = drain_pending_2pc_for_table(&mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store)?;
        if entry.needs_window1_abort {
            let tbl_key = entry.sink.table_id().canonical_key();
            let orphan_epoch = self.ckpt.next_table_epoch(&tbl_key);
            let lbl = deterministic_txn_label(self.pipeline_id, entry.table_ord, orphan_epoch);
            entry.sink.abort_by_label(&lbl, None)?;
            entry.needs_window1_abort = false;
        }
        if drained > 0 {
            if let Some(fp) = self.fingerprints.get_mut(source_table) {
                fp.publish_staged_if_pending()?;
            }
            if self.fingerprints.get(source_table).is_some_and(|f| !f.is_enabled()) {
                self.fingerprints.remove(source_table);
            }
            if let Some(stage) = self.transforms.get_mut(source_table) {
                stage.publish_pending_w2_epoch()?;
            }
        }
        Ok(())
    }

    pub(crate) fn persist_quarantine(
        &mut self,
        source_table: &TableId,
        reason: String,
    ) -> Result<(), ConnectorError> {
        let prev_cur = self.voq.table_committed_cursor(source_table).cloned();
        if let Some(sink_id) = self.sink_table_id_for_source(source_table).cloned() {
            let fence_key = sink_id.canonical_key();
            if self.ckpt.inflight_fence_owner(&sink_id).is_none_or(|o| o == source_table) {
                self.ckpt.state.inflight_epoch_fences.remove(&fence_key);
                self.ckpt.state.inflight_fence_owners.remove(&fence_key);
            }
            let prog_key = self.progress_key_for_source(source_table).unwrap_or(fence_key);
            let prog = TableSyncProgress {
                phase: SyncPhase::Quarantined { reason },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: prev_cur,
            };
            self.ckpt.state.table_progress.insert(prog_key, prog);
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(())
    }

    pub(crate) fn record_seg_err(
        &mut self,
        tid: &TableId,
        msg: String,
        requeue_seg: Option<TableVoqSegment>,
        force_quarantine: bool,
        rep: &mut VoqRoundReport,
    ) -> Result<(), ConnectorError> {
        let in_w2 = self.has_pending_w2_for_source(tid);
        if !in_w2 {
            if let Some(en) = self.tables.get_mut(tid) {
                if TransactionalTableSink::capabilities(&*en.sink).commit_guarantee == CommitGuarantee::TwoPhase {
                    en.needs_window1_abort = true;
                }
            } else if let Some(target_sink_id) = self.route_to_table.get(tid).cloned() {
                if let Some(slot) = self.routed_sinks.get_mut(&target_sink_id) {
                    if TransactionalTableSink::capabilities(&*slot.sink).commit_guarantee == CommitGuarantee::TwoPhase {
                        slot.needs_window1_abort = true;
                    }
                }
            }
        }
        let quarantined = if force_quarantine {
            self.voq.restore_quarantined(tid, msg.clone())?;
            true
        } else {
            self.voq.record_table_error(tid, &msg)?
        };
        if quarantined {
            self.persist_quarantine(tid, msg.clone())?;
            rep.newly_quarantined.push(tid.clone());
            self.quarantine_routed_siblings_on_truncate(tid, &msg, requeue_seg.as_ref(), rep)?;
        } else if !in_w2 {
            if let Some(seg) = requeue_seg { self.voq.requeue_segment_front(tid, seg); }
        }
        Ok(())
    }

    pub(crate) fn execute_single_segment(
        &mut self,
        tid: &TableId,
        seg: TableVoqSegment,
    ) -> Result<(bool, Vec<RecordBatch>), ConnectorError> {
        match seg {
            TableVoqSegment::Data(batches) => {
                self.flush_batches_for_table(tid, batches, None, None).map(|d| (false, d))
            }
            TableVoqSegment::Control(TableControlEvent::Truncated { cursor }) => {
                self.check_truncate_allowed(tid)?;
                self.drain_window2_pending_for_table(tid)?;
                let _ = self.invalidate_table_fingerprint_and_checksums(tid, true)?;
                self.flush_batches_for_table(tid, Vec::new(), Some(WriteMode::OverwriteTable), Some(cursor))
                    .map(|d| (false, d))
            }
            TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, cursor }) => {
                let mut ckpt_dirty = self.apply_table_schema_evolution(tid, new_spec, false)?;
                let staged_prog = (!self.voq.has_queued_items(tid))
                    .then(|| self.progress_key_for_source(tid))
                    .flatten()
                    .map(|key| {
                        ckpt_dirty = true;
                        (key.clone(), build_progress(self.ckpt.state.table_progress.get(&key), &Some(cursor.clone())))
                    });
                if ckpt_dirty {
                    let mut staged = self.ckpt.clone();
                    if let Some((key, prog)) = staged_prog { staged.state.table_progress.insert(key, prog); }
                    self.ckpt_store.save(&staged)?;
                    self.ckpt = staged;
                }
                self.voq.mark_table_committed(tid, cursor);
                Ok((true, Vec::new()))
            }
        }
    }

    pub(crate) fn flush_batches_for_table(
        &mut self,
        source_table: &TableId,
        drained: Vec<(OpaqueCursor, ChangelogBatch)>,
        override_mode: Option<WriteMode>,
        explicit_cursor: Option<OpaqueCursor>,
    ) -> Result<Vec<RecordBatch>, ConnectorError> {
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            return self.flush_routed_join_batches(
                source_table,
                &target_sink_id,
                drained,
                override_mode,
                explicit_cursor,
            );
        }
        self.drain_window2_pending_for_table(source_table)?;
        let last_cur = explicit_cursor.or_else(|| drained.last().map(|(c, _)| c.clone()));
        let batches: Vec<_> = drained.into_iter().map(|(_, b)| b).collect();
        let preview_global = last_cur.as_ref().and_then(|_| {
            self.voq.preview_global_min_cursor_assuming_committed(&[source_table])
        });
        let Some(entry) = self.tables.get_mut(source_table) else {
            return Ok(Vec::new());
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
            write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once, ..Default::default()
        };
        let prev_prog = self.ckpt.state.table_progress.get(&entry.sink.table_id().canonical_key());
        let prog = build_progress(prev_prog, &last_cur);
        let mode = resolve_cdc_flush_write_mode(source_table, &entry.write_mode, override_mode)?;
        let stage = self.transforms.get_mut(source_table).map(|b| b.as_mut());
        let fp = self.fingerprints.get_mut(source_table);
        let res = commit_changelog_epoch_timed_with_global_cursor(
            &batches, &entry.sink_spec, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store,
            mode, prog, &cfg, stage, fp, preview_global,
        );
        let sink_tbl = entry.sink.table_id().clone();
        if res.is_ok() || self.ckpt.has_pending_token_for(&sink_tbl) {
            if let Some(c) = last_cur {
                self.voq.mark_table_committed(source_table, c);
            }
        }
        if self.fingerprints.get(source_table).is_some_and(|f| !f.is_enabled()) {
            self.fingerprints.remove(source_table);
        }
        res.map(|(_, dlqs, timing)| {
            self.last_table_work_us.insert(source_table.clone(), timing.per_table_work_us());
            self.stage_timings.record_table_epoch(&source_table.qualified_name(), &timing);
            dlqs
        })
    }

    /// Cleanly drains pending Window-2 and queued committed segments for `source_table` (direct or
    /// routed join) before unregistering it on `SIGHUP` table-filter reload.
    pub fn unregister_table(&mut self, source_table: &TableId) -> Result<(), ConnectorError> {
        let is_direct = self.tables.contains_key(source_table);
        let routed_target = self.route_to_table.get(source_table).cloned();
        if !is_direct && routed_target.is_none() {
            return Ok(());
        }
        self.drain_window2_pending_for_table(source_table)?;
        loop {
            if self.voq.has_spilled_backlog(source_table) {
                self.voq.pump_table_spill_backlog(source_table)?;
            }
            let CappedPopOutcome::Segment(seg) =
                self.voq.pop_next_segment_capped(source_table, None)?
            else {
                break;
            };
            let backup = seg.clone();
            if let Err(e) = self.execute_single_segment(source_table, seg) {
                if !self.has_pending_w2_for_source(source_table) {
                    self.voq.requeue_segment_front(source_table, backup);
                }
                return Err(e);
            }
        }
        self.voq.unregister_table(source_table)?;
        self.tables.remove(source_table);
        self.transforms.remove(source_table);
        self.fingerprints.remove(source_table);
        if let Some(target_sink_id) = routed_target {
            self.route_to_table.remove(source_table);
            if !self.route_to_table.values().any(|t| t == &target_sink_id) {
                self.routed_sinks.remove(&target_sink_id);
            }
        }
        Ok(())
    }

    /// Graceful `SIGTERM`/`SIGINT` drain: does NOT pull any new CDC events and NEVER flushes
    /// uncommitted `staged_txns`, draining ONLY committed VOQ segments + pending spilled commits
    /// and saving `sync_manifest.json` BEFORE `cdc.ack_cursor`.
    pub fn drain_committed_for_shutdown<S: MultiplexedCdcStream + ?Sized>(
        &mut self,
        cdc: &mut S,
    ) -> Result<VoqRoundReport, ConnectorError> {
        let mut rep = VoqRoundReport::default();
        let mut had_error = self.flush_active_tables(&mut rep)?;
        let chunk_budget = self.voq.config.max_txn_mem_bytes.max(1);
        while !had_error && self.voq.has_pending_spilled_commits() {
            let pumped = self.voq.pump_spilled_commits(chunk_budget)?;
            had_error = self.flush_active_tables(&mut rep)?;
            if pumped == 0 && !self.voq.has_pending_spilled_commits() {
                break;
            }
        }
        if let Some(min_cur) = self.voq.compute_global_min_cursor() {
            let regressed = self.ckpt.state.global_min_cursor.as_ref().is_some_and(|prev| {
                matches!(min_cur.compare_monotonic(prev), Some(std::cmp::Ordering::Less))
            });
            if !regressed {
                if self.ckpt.state.global_min_cursor.as_ref() != Some(&min_cur) {
                    self.ckpt.state.global_min_cursor = Some(min_cur.clone());
                    self.ckpt_store.save(&self.ckpt)?;
                }
                if self.last_acked_global_cursor.as_ref() != Some(&min_cur) {
                    cdc.ack_cursor(&min_cur)?;
                    self.last_acked_global_cursor = Some(min_cur);
                }
            }
            rep.acked_global_cursor = self.ckpt.state.global_min_cursor.clone();
        }
        Ok(rep)
    }
}
