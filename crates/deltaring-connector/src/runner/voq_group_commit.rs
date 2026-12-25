//! Atomic Group-Commit Multi-Table Fast Path (`deltaring-connector::runner::voq_group_commit`).
//!
//! Collapses `2 * M` serial `sync_manifest.json` fsyncs per round down to exactly **2** atomic
//! saves for BOTH `TwoPhase` sinks (batched `pending_sink_tokens`) AND non-2PC `AtomicCas` /
//! `IdempotentReplay` sinks (batched `inflight_epoch_fences`), while executing independent
//! `sink.commit_epoch` calls via [`TableExecutorKind`] and preserving bit-identical manifests,
//! 5-term Iron Ledgers, and crash-recovery guarantees.

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::path::PathBuf;
use std::time::Instant;

use crate::coordinator::TableVoqSegment;
use crate::model::{
    ConnectorError, InFlightEpochFence, OpaqueCursor, PendingSinkCommit, SyncPhase, TableId,
    TableSyncProgress,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::crash_recovery::abort_and_chain;
use crate::runner::pipeline_runner::{
    abort_staged_state, apply_epoch_checksums, merge_safe_global_cursor, PreparedTableEpoch,
    SyncRunnerConfig,
};
use crate::runner::retry::is_transient_error;
use crate::runner::voq_driver::{MultiTableVoqDriver, RegisteredTableEntry, VoqRoundReport};
use crate::sink_api::PreparedToken;

pub(crate) fn build_progress(
    prev_prog: Option<&TableSyncProgress>,
    last_cur: &Option<OpaqueCursor>,
) -> TableSyncProgress {
    let (phase, kept_high_fence) = match prev_prog {
        Some(p) if p.phase == SyncPhase::CatchingUpToFence => {
            let caught_up = match (last_cur, &p.high_fence) {
                (Some(c), Some(hf)) => {
                    matches!(c.compare_monotonic(hf), Some(Ordering::Greater | Ordering::Equal))
                }
                _ => true,
            };
            if caught_up {
                (SyncPhase::LiveStreaming, None)
            } else {
                (SyncPhase::CatchingUpToFence, p.high_fence.clone())
            }
        }
        _ => (SyncPhase::LiveStreaming, None),
    };
    TableSyncProgress {
        phase,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: kept_high_fence,
        committed_cursor: last_cur.clone(),
    }
}

pub(crate) struct ReadyGroupTable {
    pub(crate) canonical_idx: usize,
    pub(crate) tid: TableId,
    pub(crate) backup: TableVoqSegment,
    pub(crate) last_cur: Option<OpaqueCursor>,
    pub(crate) prog: TableSyncProgress,
    pub(crate) cfg: SyncRunnerConfig,
    pub(crate) prep: PreparedTableEpoch,
}

struct AcceptedGroupTable {
    canonical_idx: usize,
    tid: TableId,
    sink_tid: TableId,
    backup: TableVoqSegment,
    last_cur: Option<OpaqueCursor>,
    final_prog: TableSyncProgress,
    rotated_dlq: u64,
    pending_dlq_unlinks: Vec<PathBuf>,
    prep: PreparedTableEpoch,
}

struct CommitSinkWork {
    canonical_idx: usize,
    tid: TableId,
    entry: RegisteredTableEntry,
    token: PreparedToken,
}

struct CommitSinkDone {
    canonical_idx: usize,
    tid: TableId,
    entry: RegisteredTableEntry,
    res: Result<(), ConnectorError>,
    commit_us: u64,
}

fn run_single_sink_commit(mut w: CommitSinkWork) -> CommitSinkDone {
    let t0 = Instant::now();
    let res = w.entry.sink.commit_epoch(&w.token).map(|_| ());
    let commit_us = t0.elapsed().as_micros() as u64;
    CommitSinkDone {
        canonical_idx: w.canonical_idx,
        tid: w.tid,
        entry: w.entry,
        res,
        commit_us,
    }
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Commits a homogeneous (`is_2pc`) batch of ready tables in canonical order using 2 atomic
    /// `sync_manifest.json` saves and parallel `sink.commit_epoch` via `self.table_executor`.
    pub(crate) fn commit_group_batch(
        &mut self,
        ready: Vec<ReadyGroupTable>,
        is_2pc: bool,
        rep: &mut VoqRoundReport,
    ) -> Result<bool, ConnectorError> {
        let mut had_table_error = false;
        let t_phase_a = Instant::now();
        let mut staged = self.ckpt.clone();
        let mut dry_ledger = staged.iron_ledger.clone();
        let mut accepted: Vec<AcceptedGroupTable> = Vec::with_capacity(ready.len());

        // Phase A: Canonical Window-1 ledger check, DLQ persist, and batch fence/token staging.
        for item in ready {
            let ReadyGroupTable { canonical_idx, tid, backup, last_cur, mut prog, cfg, mut prep } = item;
            let Some(sink_tid) = self.tables.get(&tid).map(|e| e.sink.table_id().clone()) else {
                continue;
            };
            let mut preview_ledger = dry_ledger.clone();
            if let Err(e) = preview_ledger.merge(&prep.epoch_ledger) {
                let err = self.abort_one_staged_table(&tid, &mut prep, e);
                had_table_error = true;
                self.record_seg_err(&tid, err.to_string(), Some(backup), false, rep)?;
                continue;
            }
            let (rotated_dlq, pending_dlq_unlinks) = match self.ckpt_store.stage_structured_dlq(
                cfg.pipeline_id,
                prep.eff_ord,
                prep.epoch_id,
                &prep.structured_dlq,
            ) {
                Ok(pair) => pair,
                Err(e) => {
                    let err = self.abort_one_staged_table(&tid, &mut prep, e);
                    had_table_error = true;
                    self.record_seg_err(&tid, err.to_string(), Some(backup), false, rep)?;
                    continue;
                }
            };
            dry_ledger = preview_ledger.clone();

            let fenced_split_descs = std::mem::take(&mut prog.inflight_splits);
            let fenced_split_desc = fenced_split_descs.first().cloned();
            if is_2pc {
                staged.committed_epoch = staged.committed_epoch.saturating_add(1);
                staged.table_epochs.insert(prep.tbl_key.clone(), prep.epoch_id);
                staged.iron_ledger = preview_ledger;
                staged.rotated_dlq_rows = staged.rotated_dlq_rows.saturating_add(rotated_dlq);
                apply_epoch_checksums(&mut staged.table_numeric_checksums, &mut prep);
                staged.state.table_progress.insert(prep.tbl_key.clone(), prog.clone());
                staged.state.pending_sink_tokens.push(PendingSinkCommit {
                    table: sink_tid.clone(), epoch_id: prep.epoch_id,
                    txn_label: prep.active_label.clone(), token_bytes: prep.token.0.clone(),
                });
            } else {
                staged.state.inflight_epoch_fences.insert(
                    prep.tbl_key.clone(),
                    InFlightEpochFence {
                        table: sink_tid.clone(), epoch_id: prep.epoch_id,
                        txn_label: prep.active_label.clone(), attempt: prep.next_attempt,
                        payload_hash: prep.payload_hash, upper_cursor: prog.committed_cursor.clone(),
                        split_desc: fenced_split_desc, split_descs: fenced_split_descs,
                        split_cursor: prog.split_cursor.clone(),
                    },
                );
                staged.state.inflight_fence_owners.remove(&prep.tbl_key);
            }
            accepted.push(AcceptedGroupTable {
                canonical_idx, tid, sink_tid, backup, last_cur, final_prog: prog, rotated_dlq, pending_dlq_unlinks, prep,
            });
        }

        if accepted.is_empty() {
            return Ok(had_table_error);
        }

        if let Err(save_err) = self.ckpt_store.save(&staged) {
            for mut acc in accepted {
                self.ckpt_store.abort_dlq_rotations(&acc.pending_dlq_unlinks);
                let reason = ConnectorError::Transport("group Window-1 manifest save failed".into());
                let _ = self.abort_one_staged_table(&acc.tid, &mut acc.prep, reason);
                self.voq.requeue_segment_front(&acc.tid, acc.backup);
            }
            return Err(save_err);
        }
        self.ckpt = staged.clone();
        if is_2pc {
            let mut inv_err: Option<ConnectorError> = None;
            for acc in &mut accepted {
                self.ckpt_store.commit_dlq_rotations(&acc.pending_dlq_unlinks);
                acc.pending_dlq_unlinks.clear();
                if let Some(ref c) = acc.last_cur {
                    self.voq.mark_table_committed(&acc.tid, c.clone());
                }
                if acc.prep.invalidate_fingerprint {
                    if let Some(mut fp) = self.fingerprints.remove(&acc.tid) {
                        if let Err(e) = fp.invalidate_and_disable() {
                            inv_err.get_or_insert(e);
                        }
                    }
                }
            }
            if let Some(e) = inv_err {
                for mut acc in accepted {
                    if let (Some(st), Some(sr)) = (self.transforms.get_mut(&acc.tid), acc.prep.staged_ring.take()) {
                        st.stash_pending_w2_epoch(sr);
                    }
                }
                return Err(e);
            }
        }
        let phase_a_us = t_phase_a.elapsed().as_micros() as u64;

        // Phase B: Parallel `sink.commit_epoch` across independent tables via `table_executor`.
        let mut commit_tasks = Vec::with_capacity(accepted.len());
        for acc in &accepted {
            let entry = self.tables.remove(&acc.tid).expect("registered table entry");
            commit_tasks.push(CommitSinkWork {
                canonical_idx: acc.canonical_idx,
                tid: acc.tid.clone(),
                entry,
                token: acc.prep.token.clone(),
            });
        }
        let mut commit_done = self.table_executor.run_tasks(commit_tasks, run_single_sink_commit);
        commit_done.sort_by_key(|d| d.canonical_idx);

        let mut results_ordered = Vec::with_capacity(commit_done.len());
        for done in commit_done {
            self.tables.insert(done.tid.clone(), done.entry);
            results_ordered.push((done.res, done.commit_us));
        }

        // Phase C: Single durable Window-2 save clearing committed tokens/fences, then publish.
        let t_phase_c = Instant::now();
        let mut any_committed = false;
        for (acc, (res, _)) in accepted.iter_mut().zip(results_ordered.iter()) {
            if res.is_ok() {
                any_committed = true;
                if is_2pc {
                    staged
                        .state
                        .pending_sink_tokens
                        .retain(|p| !(p.table == acc.sink_tid && p.epoch_id == acc.prep.epoch_id));
                } else {
                    staged.state.inflight_epoch_fences.remove(&acc.prep.tbl_key);
                    staged.state.inflight_fence_owners.remove(&acc.prep.tbl_key);
                    staged.committed_epoch = staged.committed_epoch.saturating_add(1);
                    staged.table_epochs.insert(acc.prep.tbl_key.clone(), acc.prep.epoch_id);
                    staged.iron_ledger.merge(&acc.prep.epoch_ledger)?;
                    staged.rotated_dlq_rows = staged.rotated_dlq_rows.saturating_add(acc.rotated_dlq);
                    apply_epoch_checksums(&mut staged.table_numeric_checksums, &mut acc.prep);
                    staged.state.table_progress.insert(acc.prep.tbl_key.clone(), acc.final_prog.clone());
                }
            }
        }
        if any_committed {
            let committed_tids: Vec<&TableId> = accepted.iter().zip(results_ordered.iter())
                .filter_map(|(acc, (res, _))| (res.is_ok() && acc.last_cur.is_some()).then_some(&acc.tid))
                .collect();
            let preview_global = if is_2pc {
                self.voq.compute_global_min_cursor()
            } else {
                self.voq.preview_global_min_cursor_assuming_committed(&committed_tids)
            };
            merge_safe_global_cursor(&mut staged, preview_global);
            if let Err(save_err) = self.ckpt_store.save(&staged) {
                for mut acc in accepted {
                    self.ckpt_store.abort_dlq_rotations(&acc.pending_dlq_unlinks);
                    if is_2pc {
                        if let (Some(st), Some(sr)) = (self.transforms.get_mut(&acc.tid), acc.prep.staged_ring.take()) {
                            st.stash_pending_w2_epoch(sr);
                        }
                    } else {
                        let _ = abort_staged_state(
                            ConnectorError::Transport("group Window-2 save failed".into()),
                            self.fingerprints.get_mut(&acc.tid),
                            self.transforms.get_mut(&acc.tid).map(|b| b.as_mut()),
                            &mut acc.prep.staged_ring,
                        );
                        self.voq.requeue_segment_front(&acc.tid, acc.backup);
                    }
                }
                return Err(save_err);
            }
            self.ckpt = staged;
        }
        let phase_c_us = t_phase_c.elapsed().as_micros() as u64;
        let shared_manifest_us = (phase_a_us + phase_c_us) / (accepted.len().max(1) as u64);

        let mut first_err: Option<ConnectorError> = None;
        let mut first_transient: Option<ConnectorError> = None;
        for (mut acc, (res, commit_us)) in accepted.into_iter().zip(results_ordered) {
            match res {
                Ok(()) => {
                    if !is_2pc {
                        self.ckpt_store.commit_dlq_rotations(&acc.pending_dlq_unlinks);
                        if let Some(ref c) = acc.last_cur {
                            self.voq.mark_table_committed(&acc.tid, c.clone());
                        }
                    }
                    if acc.prep.invalidate_fingerprint {
                        if let Some(mut fp) = self.fingerprints.remove(&acc.tid) {
                            if let Err(e) = fp.invalidate_and_disable() { first_err.get_or_insert(e); }
                        }
                    } else if let Some(fp) = self.fingerprints.get_mut(&acc.tid) {
                        if let Err(e) = fp.publish_staged() { first_err.get_or_insert(e); }
                    }
                    if let Some(stage) = self.transforms.get_mut(&acc.tid) {
                        if let Some(sr) = acc.prep.staged_ring.take() {
                            if let Err(e) = stage.publish_staged_epoch(sr) { first_err.get_or_insert(e); }
                        }
                        if let Err(e) = stage.commit_side_effects() { first_err.get_or_insert(e); }
                    }
                    acc.prep.timing.commit_ack_us = commit_us.saturating_add(shared_manifest_us);
                    acc.prep.timing.epochs_timed = 1;
                    self.last_table_work_us.insert(acc.tid.clone(), acc.prep.timing.per_table_work_us());
                    self.stage_timings.record_table_epoch(&acc.tid.qualified_name(), &acc.prep.timing);
                    rep.table_epochs_committed += 1;
                    for d in acc.prep.dlq_batches { rep.dlq_batches.push((acc.tid.clone(), d)); }
                }
                Err(e) => {
                    if is_2pc {
                        if let (Some(stage), Some(sr)) = (self.transforms.get_mut(&acc.tid), acc.prep.staged_ring.take()) {
                            stage.stash_pending_w2_epoch(sr);
                        }
                    } else {
                        self.ckpt_store.abort_dlq_rotations(&acc.pending_dlq_unlinks);
                        let _ = abort_staged_state(
                            ConnectorError::Transport("non-2PC commit failed; rollback staged side state".into()),
                            self.fingerprints.get_mut(&acc.tid),
                            self.transforms.get_mut(&acc.tid).map(|b| b.as_mut()),
                            &mut acc.prep.staged_ring,
                        );
                    }
                    if self.bubble_transient_disconnects && is_transient_error(&e) {
                        if !is_2pc { self.voq.requeue_segment_front(&acc.tid, acc.backup); }
                        first_transient.get_or_insert(e);
                    } else {
                        had_table_error = true;
                        let force_q = matches!(e, ConnectorError::PreflightRejected(_));
                        let req_backup = if is_2pc { None } else { Some(acc.backup) };
                        if let Err(re) = self.record_seg_err(&acc.tid, e.to_string(), req_backup, force_q, rep) {
                            first_err.get_or_insert(re);
                        }
                    }
                }
            }
        }
        if let Some(err) = first_err.or(first_transient) { return Err(err); }
        Ok(had_table_error)
    }

    pub(crate) fn abort_uncommitted_parallel(
        &mut self,
        rem_tid: &TableId,
        rem_backup: TableVoqSegment,
        rem_res: Result<PreparedTableEpoch, ConnectorError>,
    ) {
        if let Ok(mut rem_prep) = rem_res {
            let reason = ConnectorError::Transport("aborted sibling on transient disconnect".into());
            let _ = self.abort_one_staged_table(rem_tid, &mut rem_prep, reason);
        }
        self.voq.requeue_segment_front(rem_tid, rem_backup);
    }

    fn abort_one_staged_table(
        &mut self,
        tid: &TableId,
        prep: &mut PreparedTableEpoch,
        err: ConnectorError,
    ) -> ConnectorError {
        let chained = match self.tables.get_mut(tid) {
            Some(en) => abort_and_chain(&mut *en.sink, &prep.active_label, Some(&prep.token), err),
            None => err,
        };
        abort_staged_state(
            chained,
            self.fingerprints.get_mut(tid),
            self.transforms.get_mut(tid).map(|b| b.as_mut()),
            &mut prep.staged_ring,
        )
    }
}
