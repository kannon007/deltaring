//! Table-Level Parallel Prepare + Canonical-Order Serial Commit Loop
//! (`deltaring-connector::runner::voq_parallel`).
//!
//! Runs per-table stages 3..=6 (`ring_compute`, `lowering`, `fingerprint`, `sink_prepare`) across
//! independent standalone tables using [`TableExecutorKind`] with LPT (longest-processing-time
//! first) dispatch, then commits downstream sinks and `sync_manifest.json` serially in exact
//! canonical `TableId` order so outputs and 5-term Iron Ledgers remain bit-identical to serial.

#![forbid(unsafe_code)]

use std::time::Instant;

use crate::coordinator::{TableVoqSegment, TableVoqState};
use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, TableId, TableSyncProgress,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_stream_init::resolve_cdc_flush_write_mode;
use crate::runner::pipeline_runner::{
    build_prepare_inputs, finalize_table_epoch, prepare_table_epoch, PrepareEpochInputs,
    PreparedTableEpoch, SyncFaultHook, SyncRunnerConfig,
};
use crate::runner::retry::is_transient_error;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::table_executor::{InlineTableExecutor, ScopedThreadPoolExecutor, TableExecutorKind};
use crate::runner::voq_driver::{MultiTableVoqDriver, RegisteredTableEntry, VoqRoundReport};
use crate::runner::voq_group_commit::{build_progress, ReadyGroupTable};

struct ParallelTableWork {
    canonical_idx: usize,
    tid: TableId,
    backup: TableVoqSegment,
    last_cur: Option<OpaqueCursor>,
    batches: Vec<ChangelogBatch>,
    prog: TableSyncProgress,
    cfg: SyncRunnerConfig,
    inputs: PrepareEpochInputs,
    entry: RegisteredTableEntry,
    transform: Option<Box<dyn BatchTransformStage>>,
    fp: Option<TableFingerprintSession>,
}

struct ParallelTableDone {
    canonical_idx: usize,
    tid: TableId,
    backup: TableVoqSegment,
    last_cur: Option<OpaqueCursor>,
    prog: TableSyncProgress,
    cfg: SyncRunnerConfig,
    entry: RegisteredTableEntry,
    transform: Option<Box<dyn BatchTransformStage>>,
    fp: Option<TableFingerprintSession>,
    prep_res: Result<PreparedTableEpoch, ConnectorError>,
}

fn run_single_prepare(mut work: ParallelTableWork) -> ParallelTableDone {
    let prep_res = prepare_table_epoch(
        &work.batches,
        &work.entry.sink_spec,
        &mut *work.entry.sink,
        work.inputs,
        work.transform.as_deref_mut(),
        work.fp.as_mut(),
    );
    ParallelTableDone {
        canonical_idx: work.canonical_idx,
        tid: work.tid,
        backup: work.backup,
        last_cur: work.last_cur,
        prog: work.prog,
        cfg: work.cfg,
        entry: work.entry,
        transform: work.transform,
        fp: work.fp,
        prep_res,
    }
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Configures table-level parallel prepare workers (`<= 1` uses zero-overhead inline mode).
    pub fn with_table_parallelism(mut self, workers: usize) -> Self {
        self.table_executor = if workers <= 1 {
            TableExecutorKind::Inline(InlineTableExecutor)
        } else {
            TableExecutorKind::ScopedPool(ScopedThreadPoolExecutor::new(workers))
        };
        self
    }

    /// Injects a custom [`TableExecutorKind`] (e.g. `SeededOrder` for S1/S3 DST verification).
    pub fn with_table_executor(mut self, executor: TableExecutorKind) -> Self {
        self.table_executor = executor;
        self
    }

    /// Aggregates checkpoint mirror stats across `sync_manifest.json` and all stateful ring stages.
    pub fn checkpoint_mirror_stats(&self) -> deltaring_state::CheckpointMirrorStats {
        let mut agg = self.ckpt_store.mirror_stats();
        for tr in self.transforms.values().chain(self.routed_sinks.values().map(|s| &s.transform)) {
            let s = tr.mirror_stats();
            agg.checkpoint_repairs_total = agg.checkpoint_repairs_total.saturating_add(s.checkpoint_repairs_total);
            agg.mirror_write_errors_total = agg.mirror_write_errors_total.saturating_add(s.mirror_write_errors_total);
            agg.mirror_lagging |= s.mirror_lagging;
        }
        agg
    }

    /// Parallel-prepare + canonical-order serial-commit loop across all active standalone tables.
    pub(crate) fn flush_active_tables_parallel(
        &mut self,
        rep: &mut VoqRoundReport,
    ) -> Result<bool, ConnectorError> {
        let mut had_table_error = false;
        let table_ids = self.all_registered_source_tables();

        loop {
            let mut work_batch: Vec<(u64, ParallelTableWork)> = Vec::new();
            let mut made_serial_progress = false;

            for (canonical_idx, tid) in table_ids.iter().enumerate() {
                if !matches!(self.voq.table_state(tid), Some(TableVoqState::ActiveInMemory)) {
                    continue;
                }
                if let Err(e) = self.drain_window2_pending_for_table(tid) {
                    if self.bubble_transient_disconnects && is_transient_error(&e) {
                        return Err(e);
                    }
                    had_table_error = true;
                    let msg = e.to_string();
                    if self.voq.record_table_error(tid, &msg)? {
                        self.persist_quarantine(tid, msg)?;
                        rep.newly_quarantined.push(tid.clone());
                    }
                    continue;
                }
                if self.route_to_table.contains_key(tid) {
                    if self.is_blocked_by_sibling_fence(tid) {
                        continue;
                    }
                    let had_fence = self.sink_table_id_for_source(tid)
                        .is_some_and(|s| self.ckpt.inflight_fence_for(s).is_some());
                    if self.flush_one_table_serial(tid, rep)? {
                        had_table_error = true;
                    }
                    if had_fence && self.sink_table_id_for_source(tid).is_none_or(|s| self.ckpt.inflight_fence_for(s).is_none()) {
                        made_serial_progress = true;
                    }
                    continue;
                }

                if self.voq.has_spilled_backlog(tid) {
                    self.voq.pump_table_spill_backlog(tid)?;
                }
                let cap_cur = self
                    .tables
                    .get(tid)
                    .and_then(|en| self.ckpt.inflight_fence_for(en.sink.table_id()))
                    .and_then(|f| f.upper_cursor.clone());
                let t_deq = Instant::now();
                let seg_opt = self.voq.pop_next_segment_capped(tid, cap_cur.as_ref());
                let deq_us = t_deq.elapsed().as_micros() as u64;
                let Some(seg) = seg_opt else {
                    continue;
                };
                self.stage_timings.record_voq_dequeue(Some(&tid.qualified_name()), deq_us);

                match seg {
                    TableVoqSegment::Data(drained) => {
                        let backup = TableVoqSegment::Data(drained.clone());
                        if let Some(en) = self.tables.get(tid) {
                            if let Err(e) = resolve_cdc_flush_write_mode(tid, &en.write_mode, None) {
                                had_table_error = true;
                                self.record_seg_err(tid, e.to_string(), Some(backup), true, rep)?;
                                continue;
                            }
                        }
                        let last_cur = drained.last().map(|(c, _)| c.clone());
                        let batches: Vec<ChangelogBatch> = drained.into_iter().map(|(_, b)| b).collect();
                        let Some(entry) = self.tables.remove(tid) else { continue };
                        let (transform, fp) = (self.transforms.remove(tid), self.fingerprints.remove(tid));
                        let cfg = SyncRunnerConfig {
                            pipeline_id: self.pipeline_id, table_ord: entry.table_ord,
                            read_mode: ReadMode::CdcOnly, write_mode: entry.write_mode.clone(),
                            drop_policy: self.drop_policy, require_exact_once: self.require_exact_once,
                            ..Default::default()
                        };
                        let prog = build_progress(
                            self.ckpt.state.table_progress.get(&entry.sink.table_id().canonical_key()),
                            &last_cur,
                        );
                        let inputs = build_prepare_inputs(
                            entry.sink.table_id(), &mut self.ckpt, entry.write_mode.clone(), last_cur.as_ref(), &cfg,
                        );
                        let prev_us = self.last_table_work_us.get(tid).copied().unwrap_or(0);
                        work_batch.push((prev_us, ParallelTableWork {
                            canonical_idx, tid: tid.clone(), backup, last_cur, batches, prog, cfg, inputs, entry, transform, fp,
                        }));
                    }
                    ctrl_seg => {
                        made_serial_progress = true;
                        if self.run_control_segment_serial(tid, ctrl_seg, rep)? {
                            had_table_error = true;
                        }
                    }
                }
            }

            if work_batch.is_empty() {
                if !made_serial_progress {
                    break;
                }
                continue;
            }

            // LPT dispatch: heaviest previous-round tables launch first; tie-break canonically.
            work_batch.sort_by(|(ua, wa), (ub, wb)| {
                ub.cmp(ua).then_with(|| wa.canonical_idx.cmp(&wb.canonical_idx))
            });
            let tasks: Vec<ParallelTableWork> = work_batch.into_iter().map(|(_, w)| w).collect();
            let mut completed = self.table_executor.run_tasks(tasks, run_single_prepare);
            completed.sort_by_key(|d| d.canonical_idx);

            let mut commit_queue = Vec::with_capacity(completed.len());
            for done in completed {
                self.tables.insert(done.tid.clone(), done.entry);
                if let Some(tr) = done.transform {
                    self.transforms.insert(done.tid.clone(), tr);
                }
                if let Some(fp) = done.fp {
                    self.fingerprints.insert(done.tid.clone(), fp);
                }
                commit_queue.push((
                    done.canonical_idx, done.tid, done.backup, done.last_cur, done.prog, done.cfg, done.prep_res,
                ));
            }

            let first_ok_is_2pc = commit_queue.iter().find_map(|(_, _, _, _, _, _, r)| {
                r.as_ref().ok().map(|p| p.is_2pc)
            });
            let group_eligible = commit_queue.len() >= 2
                && first_ok_is_2pc.is_some_and(|mode_2pc| {
                    commit_queue.iter().all(|(_, _, _, _, _, cfg, r)| match r {
                        Ok(p) => p.is_2pc == mode_2pc && cfg.fault_hook == SyncFaultHook::None,
                        Err(e) => !(self.bubble_transient_disconnects && is_transient_error(e)),
                    })
                });
            if group_eligible {
                let mode_2pc = first_ok_is_2pc.unwrap_or(false);
                let mut ready_group = Vec::with_capacity(commit_queue.len());
                for (canonical_idx, tid, backup, last_cur, prog, cfg, prep_res) in commit_queue {
                    match prep_res {
                        Ok(prep) => ready_group.push(ReadyGroupTable {
                            canonical_idx, tid, backup, last_cur, prog, cfg, prep,
                        }),
                        Err(e) => {
                            had_table_error = true;
                            let force_q = matches!(e, ConnectorError::PreflightRejected(_));
                            self.record_seg_err(&tid, e.to_string(), Some(backup), force_q, rep)?;
                        }
                    }
                }
                if ready_group.len() >= 2 {
                    if self.commit_group_batch(ready_group, mode_2pc, rep)? {
                        had_table_error = true;
                    }
                    continue;
                }
                commit_queue = ready_group
                    .into_iter()
                    .map(|r| (r.canonical_idx, r.tid, r.backup, r.last_cur, r.prog, r.cfg, Ok(r.prep)))
                    .collect();
            }

            let mut iter = commit_queue.into_iter();
            while let Some((_, tid, backup, last_cur, prog, cfg, prep_res)) = iter.next() {
                let commit_res = match prep_res {
                    Ok(prep) => {
                        let preview_global = last_cur.as_ref().and_then(|_| {
                            self.voq.preview_global_min_cursor_assuming_committed(&[&tid])
                        });
                        let entry = self.tables.get_mut(&tid).expect("restored table entry");
                        let stage = self.transforms.get_mut(&tid).map(|b| b.as_mut());
                        let fp = self.fingerprints.get_mut(&tid);
                        let res = finalize_table_epoch(
                            prep, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store,
                            prog, &cfg, stage, fp, preview_global,
                        );
                        let sink_tbl = entry.sink.table_id().clone();
                        if res.is_ok() || self.ckpt.has_pending_token_for(&sink_tbl) {
                            if let Some(c) = last_cur {
                                self.voq.mark_table_committed(&tid, c);
                            }
                        }
                        if self.fingerprints.get(&tid).is_some_and(|f| !f.is_enabled()) {
                            self.fingerprints.remove(&tid);
                        }
                        res
                    }
                    Err(e) => Err(e),
                };

                match commit_res {
                    Ok((_, dlqs, timing)) => {
                        self.last_table_work_us.insert(tid.clone(), timing.per_table_work_us());
                        self.stage_timings.record_table_epoch(&tid.qualified_name(), &timing);
                        rep.table_epochs_committed += 1;
                        for d in dlqs {
                            rep.dlq_batches.push((tid.clone(), d));
                        }
                    }
                    Err(e) => {
                        if self.bubble_transient_disconnects && is_transient_error(&e) {
                            if !self.has_pending_w2_for_source(&tid) {
                                self.voq.requeue_segment_front(&tid, backup);
                            }
                            for (_, rem_tid, rem_backup, _, _, _, rem_res) in iter {
                                self.abort_uncommitted_parallel(&rem_tid, rem_backup, rem_res);
                            }
                            return Err(e);
                        }
                        had_table_error = true;
                        let force_q = matches!(e, ConnectorError::PreflightRejected(_));
                        self.record_seg_err(&tid, e.to_string(), Some(backup), force_q, rep)?;
                    }
                }
            }
        }

        Ok(had_table_error)
    }

    fn run_control_segment_serial(
        &mut self,
        tid: &TableId,
        ctrl_seg: TableVoqSegment,
        rep: &mut VoqRoundReport,
    ) -> Result<bool, ConnectorError> {
        let backup = ctrl_seg.clone();
        match self.execute_single_segment(tid, ctrl_seg) {
            Ok((is_ddl, dlqs)) => {
                if is_ddl {
                    rep.ddl_evolutions_applied += 1;
                } else {
                    rep.table_epochs_committed += 1;
                }
                for d in dlqs {
                    rep.dlq_batches.push((tid.clone(), d));
                }
                Ok(false)
            }
            Err(e) => {
                if self.bubble_transient_disconnects && is_transient_error(&e) {
                    if !self.has_pending_w2_for_source(tid) {
                        self.voq.requeue_segment_front(tid, backup);
                    }
                    return Err(e);
                }
                let force_q = matches!(e, ConnectorError::PreflightRejected(_));
                self.record_seg_err(tid, e.to_string(), Some(backup), force_q, rep)?;
                Ok(true)
            }
        }
    }

    fn flush_one_table_serial(
        &mut self,
        tid: &TableId,
        rep: &mut VoqRoundReport,
    ) -> Result<bool, ConnectorError> {
        let mut had_err = false;
        loop {
            if self.is_blocked_by_sibling_fence(tid) {
                break;
            }
            if self.voq.has_spilled_backlog(tid) {
                self.voq.pump_table_spill_backlog(tid)?;
            }
            let cap_cur = self
                .sink_table_id_for_source(tid)
                .filter(|sink_id| self.ckpt.inflight_fence_owner(sink_id).is_none_or(|o| o == tid))
                .and_then(|sink_id| self.ckpt.inflight_fence_for(sink_id))
                .and_then(|f| f.upper_cursor.clone());
            let t_deq = Instant::now();
            let seg_opt = self.voq.pop_next_segment_capped(tid, cap_cur.as_ref());
            let deq_us = t_deq.elapsed().as_micros() as u64;
            let Some(seg) = seg_opt else { break };
            self.stage_timings.record_voq_dequeue(Some(&tid.qualified_name()), deq_us);
            if self.run_control_segment_serial(tid, seg, rep)? {
                had_err = true;
                break;
            }
        }
        Ok(had_err)
    }
}
