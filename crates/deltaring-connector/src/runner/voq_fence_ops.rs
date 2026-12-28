//! Atomic Passed-Fence Clearing, Fence-Aware Async-DDL/Unregister Drain & Window-2 2PC Drain
//! for [`MultiTableVoqDriver`] (`deltaring-connector::runner::voq_fence_ops`).

#![forbid(unsafe_code)]

use std::time::Instant;

use crate::coordinator::{CappedPopOutcome, TableVoqSegment, TableVoqState};
use crate::model::{CommitGuarantee, ConnectorError, TableId};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::crash_recovery::chain_err;
use crate::runner::pipeline_runner::{
    abort_window1_orphan_labels, drain_pending_2pc_for_table, recover_table_crash_window,
};
use crate::runner::voq_driver::{ManagedTableSink, MultiTableVoqDriver};
use crate::sink_api::TransactionalTableSink;

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Atomically clears an already-passed non-2PC `InFlightEpochFence` for `tid`:
    /// 1. Invalidates C1 fingerprint files/Fjall keys and numeric checksums for `tid`.
    /// 2. Stages a matching no-op ring epoch advance (`stage_noop_epoch_advance`) when a stateful
    ///    `RingTransformStage` backs `tid` or its routed sink so ring & sync epochs never diverge.
    /// 3. Removes `inflight_epoch_fences[sink_key]`, advances `table_epochs[sink_key]`, and
    ///    durably saves `sync_manifest.json` BEFORE publishing the staged ring epoch.
    pub(crate) fn clear_passed_epoch_fence(&mut self, tid: &TableId) -> Result<bool, ConnectorError> {
        let Some(sink_id) = self.sink_table_id_for_source(tid).cloned() else {
            return Ok(false);
        };
        if !self.ckpt.inflight_fence_owner(&sink_id).is_none_or(|o| o == tid) {
            return Ok(false);
        }
        let sink_key = sink_id.canonical_key();
        let Some(fenced) = self.ckpt.state.inflight_epoch_fences.get(&sink_key).cloned() else {
            return Ok(false);
        };
        let _ = self.invalidate_table_fingerprint_and_checksums(tid, false)?;
        let mut staged = self.ckpt.clone();
        staged.state.inflight_epoch_fences.remove(&sink_key);
        staged.state.inflight_fence_owners.remove(&sink_key);
        let cur_ep = staged.table_epochs.get(&sink_key).copied().unwrap_or(0);
        let next_ep = cur_ep.max(fenced.epoch_id);
        staged.table_epochs.insert(sink_key, next_ep);

        let noop_staged = if next_ep > cur_ep {
            if let Some(tr) = self.transforms.get_mut(tid) {
                tr.stage_noop_epoch_advance(next_ep)?
            } else if let Some(slot) = self.routed_sinks.get_mut(&sink_id) {
                slot.transform.stage_noop_epoch_advance(next_ep)?
            } else {
                None
            }
        } else {
            None
        };

        if let Err(save_err) = self.ckpt_store.save(&staged) {
            if let Some(sr) = noop_staged {
                let ab_res = if let Some(tr) = self.transforms.get_mut(tid) {
                    tr.abort_staged_epoch(sr)
                } else if let Some(slot) = self.routed_sinks.get_mut(&sink_id) {
                    slot.transform.abort_staged_epoch(sr)
                } else {
                    Ok(())
                };
                if let Err(ab_err) = ab_res {
                    return Err(chain_err(save_err, "and abort_staged_epoch failed", ab_err));
                }
            }
            return Err(save_err);
        }

        // Durable `sync_manifest.json` is now authoritative: commit `self.ckpt` BEFORE ring publish.
        self.ckpt = staged;
        if let Some(sr) = noop_staged {
            if let Some(tr) = self.transforms.get_mut(tid) {
                tr.publish_staged_epoch(sr)?;
            } else if let Some(slot) = self.routed_sinks.get_mut(&sink_id) {
                slot.transform.publish_staged_epoch(sr)?;
            }
        }
        Ok(true)
    }

    /// Pops the next segment for `tid` respecting any owned `InFlightEpochFence`. If the source
    /// already resumed past the fence (`CappedPopOutcome::FencePassed`), atomically clears and
    /// advances the fence via [`Self::clear_passed_epoch_fence`] and immediately re-pops uncapped.
    ///
    /// Returns `(segment_opt, fence_cleared, dequeue_micros)`.
    pub(crate) fn pop_next_segment_resolving_fence(
        &mut self,
        tid: &TableId,
    ) -> Result<(Option<TableVoqSegment>, bool, u64), ConnectorError> {
        if self.voq.has_spilled_backlog(tid) {
            self.voq.pump_table_spill_backlog(tid)?;
        }
        let cap_cur = self
            .sink_table_id_for_source(tid)
            .filter(|sink_id| self.ckpt.inflight_fence_owner(sink_id).is_none_or(|o| o == tid))
            .and_then(|sink_id| self.ckpt.inflight_fence_for(sink_id))
            .and_then(|f| f.upper_cursor.clone());
        let t_deq = Instant::now();
        match self.voq.pop_next_segment_capped(tid, cap_cur.as_ref())? {
            CappedPopOutcome::Empty => Ok((None, false, t_deq.elapsed().as_micros() as u64)),
            CappedPopOutcome::Segment(seg) => {
                Ok((Some(seg), false, t_deq.elapsed().as_micros() as u64))
            }
            CappedPopOutcome::FencePassed => {
                let cleared = self.clear_passed_epoch_fence(tid)?;
                let seg = match self.voq.pop_next_segment_capped(tid, None)? {
                    CappedPopOutcome::Segment(s) => Some(s),
                    CappedPopOutcome::Empty | CappedPopOutcome::FencePassed => None,
                };
                Ok((seg, cleared, t_deq.elapsed().as_micros() as u64))
            }
        }
    }

    /// Best-effort startup crash-window recovery for an already-quarantined sink (standalone or
    /// routed join `both_q`): commits W2 & aborts W1 immediately when online, or on non-`InvalidInput`
    /// sink errors reloads `self.ckpt` from disk (preventing resurrection of W2 tokens already
    /// committed & persisted before W1 failed!) and returns `Ok(true)` so W1/W2 drains upon heal.
    pub(crate) fn recover_quarantined_sink_best_effort(
        &mut self,
        sink: &mut dyn ManagedTableSink,
        ord: u32,
    ) -> Result<bool, ConnectorError> {
        let is_2pc = TransactionalTableSink::capabilities(&*sink).commit_guarantee
            == CommitGuarantee::TwoPhase;
        let needs = self.ckpt.has_pending_token_for(sink.table_id())
            || is_2pc
            || self.ckpt.inflight_fence_for(sink.table_id()).is_some();
        if !needs {
            return Ok(false);
        }
        self.ckpt_store.save(&self.ckpt)?;
        match recover_table_crash_window(sink, &mut self.ckpt_store, self.pipeline_id, ord) {
            Ok((recovered_ckpt, _, _)) => {
                self.ckpt = recovered_ckpt;
                Ok(false)
            }
            Err(e @ ConnectorError::InvalidInput(_)) => Err(e),
            Err(_) => {
                if let Some(reloaded) = self.ckpt_store.load()? {
                    self.ckpt = reloaded;
                }
                Ok(is_2pc || self.ckpt.inflight_fence_for(sink.table_id()).is_some())
            }
        }
    }

    /// Drains any pending 2PC Window-2 token and aborts Window-1 orphan labels (incl. `_r1..=_rN`)
    /// for `source_table`, advancing VOQ committed cursors strictly after sink commit succeeds.
    pub(crate) fn drain_window2_pending_for_table(
        &mut self,
        source_table: &TableId,
    ) -> Result<(), ConnectorError> {
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            let sink_key = target_sink_id.canonical_key();
            let mut aborted_w1 = false;
            let drained = if let Some(slot) = self.routed_sinks.get_mut(&target_sink_id) {
                let d = drain_pending_2pc_for_table(&mut *slot.sink, &mut self.ckpt, &mut self.ckpt_store)?;
                if slot.needs_window1_abort {
                    let _ = abort_window1_orphan_labels(
                        &mut *slot.sink, &self.ckpt, self.pipeline_id, slot.table_ord,
                    )?;
                    slot.needs_window1_abort = false;
                    aborted_w1 = true;
                }
                if d > 0 {
                    slot.transform.publish_pending_w2_epoch()?;
                }
                d
            } else {
                0
            };
            let legs: Vec<TableId> = self
                .route_to_table
                .iter()
                .filter(|(_, tgt)| *tgt == &target_sink_id)
                .map(|(src, _)| src.clone())
                .collect();
            let is_q = |leg: &TableId| {
                matches!(self.voq.table_state(leg), Some(TableVoqState::Quarantined { .. }))
            };
            let owner_q = self
                .ckpt
                .inflight_fence_owner(&target_sink_id)
                .map_or_else(|| legs.iter().all(is_q), is_q);
            if aborted_w1 && owner_q {
                let rm_f = self.ckpt.state.inflight_epoch_fences.remove(&sink_key).is_some();
                let rm_o = self.ckpt.state.inflight_fence_owners.remove(&sink_key).is_some();
                if rm_f || rm_o {
                    self.ckpt_store.save(&self.ckpt)?;
                }
            }
            if drained > 0 {
                for leg in legs {
                    if let Some(cur) = self
                        .ckpt
                        .state
                        .table_progress
                        .get(&leg.canonical_key())
                        .and_then(|p| p.committed_cursor.clone())
                    {
                        self.voq.mark_table_committed(&leg, cur);
                    }
                }
            }
            return Ok(());
        }
        let Some(entry) = self.tables.get_mut(source_table) else {
            return Ok(());
        };
        let sink_key = entry.sink.table_id().canonical_key();
        let drained = drain_pending_2pc_for_table(&mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store)?;
        let mut aborted_w1 = false;
        if entry.needs_window1_abort {
            let _ = abort_window1_orphan_labels(
                &mut *entry.sink, &self.ckpt, self.pipeline_id, entry.table_ord,
            )?;
            entry.needs_window1_abort = false;
            aborted_w1 = true;
        }
        if aborted_w1
            && matches!(self.voq.table_state(source_table), Some(TableVoqState::Quarantined { .. }))
        {
            let rm_f = self.ckpt.state.inflight_epoch_fences.remove(&sink_key).is_some();
            let rm_o = self.ckpt.state.inflight_fence_owners.remove(&sink_key).is_some();
            if rm_f || rm_o {
                self.ckpt_store.save(&self.ckpt)?;
            }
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
            if let Some(cur) = self
                .progress_key_for_source(source_table)
                .and_then(|k| self.ckpt.state.table_progress.get(&k))
                .and_then(|p| p.committed_cursor.clone())
            {
                self.voq.mark_table_committed(source_table, cur);
            }
        }
        Ok(())
    }

    /// Best-effort single pass per flush round to commit pending 2PC Window-2 tokens and abort
    /// deferred Window-1 orphan labels held by quarantined tables once their sink recovers,
    /// without blocking healthy siblings.
    pub(crate) fn best_effort_drain_quarantined_w2(&mut self) {
        for tid in self.quarantined_table_ids() {
            let needs_w1 = self.tables.get(&tid).is_some_and(|e| e.needs_window1_abort)
                || self
                    .route_to_table
                    .get(&tid)
                    .and_then(|s| self.routed_sinks.get(s))
                    .is_some_and(|slot| slot.needs_window1_abort);
            if self.has_pending_w2_for_source(&tid) || needs_w1 {
                let _ = self.drain_window2_pending_for_table(&tid);
            }
        }
    }

    fn drain_queued_respecting_fence(
        &mut self,
        source_table: &TableId,
        op_name: &str,
    ) -> Result<(), ConnectorError> {
        if self.is_blocked_by_sibling_fence(source_table) {
            return Err(ConnectorError::Transport(format!(
                "cannot {op_name} '{}' while shared sink holds a sibling inflight epoch fence",
                source_table.qualified_name()
            )));
        }
        self.drain_window2_pending_for_table(source_table)?;
        while self.voq.has_spilled_backlog(source_table) || self.voq.has_queued_items(source_table) {
            let (Some(seg), _, _) = self.pop_next_segment_resolving_fence(source_table)? else {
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
        let has_remaining =
            self.voq.has_spilled_backlog(source_table) || self.voq.has_queued_items(source_table);
        let has_active_fence = self
            .sink_table_id_for_source(source_table)
            .is_some_and(|s| self.ckpt.inflight_fence_for(s).is_some());
        if has_remaining && has_active_fence {
            return Err(ConnectorError::Transport(format!(
                "cannot {op_name} '{}' while an active inflight epoch fence awaits its upper cursor",
                source_table.qualified_name()
            )));
        }
        Ok(())
    }

    /// Flushes ALL pre-DDL `Data` and `Control` segments in causal order (respecting any active
    /// `InFlightEpochFence`) before entering `DdlBacklogSpilling`; rejects while `Backfilling`.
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
        self.drain_queued_respecting_fence(source_table, "pause for async DDL")?;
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

    /// Cleanly drains pending Window-2 and queued committed segments (respecting any active
    /// `InFlightEpochFence`) before unregistering `source_table` on `SIGHUP` table-filter reload.
    pub fn unregister_table(&mut self, source_table: &TableId) -> Result<(), ConnectorError> {
        let is_direct = self.tables.contains_key(source_table);
        let routed_target = self.route_to_table.get(source_table).cloned();
        if !is_direct && routed_target.is_none() {
            return Ok(());
        }
        self.drain_queued_respecting_fence(source_table, "unregister")?;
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
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use arrow_schema::{DataType, Field, Schema};
    use deltaring_ring::StagedRingEpoch;
    use deltaring_state::{FjallStateStore, ScopedTempDir};

    use super::*;
    use crate::coordinator::VoqConfig;
    use crate::model::{
        ChangelogBatch, InFlightEpochFence, OpaqueCursor, SinkCapabilities, TableSpec, WriteMode,
    };
    use crate::runner::checkpoint_store::FsSyncCheckpointStore;
    use crate::runner::ring_stage::{BatchTransformStage, TransformedEpoch};
    use crate::runner::voq_join_route::RoutedSinkSlot;
    use crate::schema_planner::TableSchemaPlan;
    use crate::sink_api::{PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp};
    use crate::SourceCapabilities;

    struct NoopStage;
    impl BatchTransformStage for NoopStage {
        fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(s.clone()) }
        fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
        fn transform_and_stage_epoch(&mut self, _: &TableId, _: u64, _: &[ChangelogBatch]) -> Result<TransformedEpoch, ConnectorError> {
            Err(ConnectorError::Protocol("unused".into()))
        }
        fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
        fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    }

    struct AbortLogSink { id: TableId, aborted: Arc<Mutex<Vec<String>>> }
    impl AbortLogSink {
        fn caps() -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas, accepts_ordered_op_stream: false,
                supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
                supports_partial_column_update: false, supports_partition_overwrite: false,
                supports_online_ddl: true, case_sensitive_identifiers: true,
            }
        }
    }
    impl SinkSchemaAdmin for AbortLogSink {
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
    }
    impl TransactionalTableSink for AbortLogSink {
        fn table_id(&self) -> &TableId { &self.id }
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, _: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { Ok(0) }
        fn prepare_epoch(&mut self, _: &str, _: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken::default()) }
        fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: 0, physical_rows_written: 0, skipped_duplicate: false })
        }
        fn abort_by_label(&mut self, lbl: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
            self.aborted.lock().unwrap().push(lbl.to_string());
            Ok(())
        }
    }

    struct RoutedFixture {
        _dir: ScopedTempDir,
        drv: MultiTableVoqDriver<FsSyncCheckpointStore>,
        left: TableId,
        right: TableId,
        sink_id: TableId,
        aborted: Arc<Mutex<Vec<String>>>,
    }

    fn setup_routed_driver(owner: Option<TableId>) -> RoutedFixture {
        let dir = ScopedTempDir::new("r7_pe_2_fence_owner");
        let store = Arc::new(FjallStateStore::open(dir.path().join("fjall"), 4 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut drv = MultiTableVoqDriver::new(71, SourceCapabilities::default(), VoqConfig::default(), store, ckpt_store).unwrap();
        let (left, right, sink_id) = (TableId::new("public", "left"), TableId::new("public", "right"), TableId::new("public", "joined"));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let sink_spec = TableSpec::new(sink_id.clone(), schema, vec!["id".into()]);
        let aborted = Arc::new(Mutex::new(Vec::new()));
        drv.voq.register_table(left.clone(), None);
        drv.voq.register_table(right.clone(), None);
        drv.voq.restore_quarantined(&left, "sink down").unwrap();
        drv.route_to_table.insert(left.clone(), sink_id.clone());
        drv.route_to_table.insert(right.clone(), sink_id.clone());
        drv.routed_sinks.insert(sink_id.clone(), RoutedSinkSlot {
            table_ord: 1, sink_spec, write_mode: WriteMode::Upsert, needs_window1_abort: true,
            sink: Box::new(AbortLogSink { id: sink_id.clone(), aborted: Arc::clone(&aborted) }),
            transform: Box::new(NoopStage),
        });
        let sink_key = sink_id.canonical_key();
        drv.ckpt.state.inflight_epoch_fences.insert(sink_key.clone(), InFlightEpochFence {
            table: sink_id.clone(), epoch_id: 1, txn_label: "lbl".into(), attempt: 2, payload_hash: 0,
            upper_cursor: Some(OpaqueCursor::from_u64(10)), split_desc: None, split_descs: Vec::new(), split_cursor: None,
        });
        if let Some(o) = owner {
            drv.ckpt.state.inflight_fence_owners.insert(sink_key, o);
        }
        drv.ckpt_store.save(&drv.ckpt).unwrap();
        RoutedFixture { _dir: dir, drv, left, right, sink_id, aborted }
    }

    #[test]
    fn r7_pe_2_routed_join_fence_clear_is_owner_aware() {
        // Case A: quarantined owner `left` finishes deferred W1 abort -> clears fence + owner, unblocks active `right`.
        let RoutedFixture { _dir: _d1, mut drv, left, right, sink_id, aborted } = setup_routed_driver(Some(TableId::new("public", "left")));
        assert!(drv.is_blocked_by_sibling_fence(&right));
        drv.drain_window2_pending_for_table(&left).unwrap();
        assert!(!aborted.lock().unwrap().is_empty());
        assert!(drv.ckpt.inflight_fence_for(&sink_id).is_none());
        assert!(drv.ckpt.state.inflight_fence_owners.is_empty());
        assert!(!drv.is_blocked_by_sibling_fence(&right));
        let disk = drv.ckpt_store.load().unwrap().unwrap();
        assert!(disk.inflight_fence_for(&sink_id).is_none());

        // Case B: active sibling `right` owns fence -> draining quarantined `left` MUST retain fence + owner.
        let RoutedFixture { _dir: _d2, drv: mut drv2, left: left2, right: right2, sink_id: sink_id2, .. } = setup_routed_driver(Some(right2_id()));
        drv2.drain_window2_pending_for_table(&left2).unwrap();
        assert!(drv2.ckpt.inflight_fence_for(&sink_id2).is_some());
        assert_eq!(drv2.ckpt.inflight_fence_owner(&sink_id2), Some(&right2));

        // Case C: legacy unowned fence -> draining `left` while `right` is active MUST retain fence.
        let RoutedFixture { _dir: _d3, drv: mut drv3, left: left3, sink_id: sink_id3, .. } = setup_routed_driver(None);
        drv3.drain_window2_pending_for_table(&left3).unwrap();
        assert!(drv3.ckpt.inflight_fence_for(&sink_id3).is_some());
    }

    fn right2_id() -> TableId { TableId::new("public", "right") }
}
