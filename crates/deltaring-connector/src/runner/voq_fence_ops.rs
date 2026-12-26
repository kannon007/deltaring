//! Atomic Passed-Fence Clearing & Capped Segment Resolution for [`MultiTableVoqDriver`]
//! (`deltaring-connector::runner::voq_fence_ops`).

#![forbid(unsafe_code)]

use std::time::Instant;

use crate::coordinator::{CappedPopOutcome, TableVoqSegment};
use crate::model::{ConnectorError, TableId};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::voq_driver::MultiTableVoqDriver;

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Atomically clears an already-passed non-2PC `InFlightEpochFence` for `tid`:
    /// 1. Invalidates C1 fingerprint files/Fjall keys and numeric checksums for `tid` (preventing
    ///    stale hashes from the skipped fenced epoch).
    /// 2. Removes `inflight_epoch_fences[sink_key]` and `inflight_fence_owners[sink_key]`.
    /// 3. Advances `table_epochs[sink_key] = cur.max(fenced.epoch_id)` so the subsequent uncapped
    ///    pop allocates `fenced.epoch_id + 1` (fresh `txn_label`, never deduplicated by the sink).
    /// 4. Durably saves `sync_manifest.json` BEFORE any uncapped re-pop occurs.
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
        staged.table_epochs.insert(sink_key, cur_ep.max(fenced.epoch_id));
        self.ckpt_store.save(&staged)?;
        self.ckpt = staged;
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
}
