//! Staged Checkpoint Lifecycle & Startup Reconciliation for [`RingTransformStage`]
//! (`deltaring-connector::runner::ring_stage_ckpt`).

#![forbid(unsafe_code)]

use std::fs;
use std::io::ErrorKind;

use deltaring_ring::StagedRingEpoch;

use crate::model::ConnectorError;
use crate::runner::ring_stage::RingTransformStage;

impl RingTransformStage {
    pub(crate) fn restore_wm_and_runtime_on_err(&mut self, prev_wm: (i64, i64, i64)) {
        (self.last_watermark_ts, self.max_observed_event_ts, self.last_wm_ood_scaled) = prev_wm;
        if let Some(ref mut coord) = self.checkpoint_coord {
            let ring_ep = coord.manifest().committed_epoch;
            let _ = coord.reconcile_staged_on_startup(&mut self.runtime, ring_ep);
            if ring_ep == 0 {
                self.runtime.set_watermark_ts(self.last_watermark_ts);
            }
        } else {
            let _ = self.runtime.drain_committed_with_weights();
            let _ = self.runtime.drain_aux_dlq_with_codes();
            let _ = self.runtime.drain_snapshots();
            self.runtime.clear_barrier_meta();
            self.runtime.clear_tainted();
            self.runtime.reset_current_ledger();
            self.runtime.set_watermark_ts(self.last_watermark_ts);
        }
    }

    pub(crate) fn reconcile_on_startup_impl(&mut self, target_table_epoch: u64) -> Result<(), ConnectorError> {
        if let Some(ref mut coord) = self.checkpoint_coord {
            let recovered_ep = coord.reconcile_staged_on_startup(&mut self.runtime, target_table_epoch)?;
            if recovered_ep != target_table_epoch {
                return Err(ConnectorError::Protocol(format!(
                    "ring startup reconciliation mismatch: recovered {recovered_ep} != target {target_table_epoch}"
                )));
            }
            let rt_wm = self.runtime.watermark_ts();
            if rt_wm > self.last_watermark_ts {
                self.last_watermark_ts = rt_wm;
            }
        }
        Ok(())
    }

    pub(crate) fn preflight_upgrade_compat_impl(&self) -> Result<(), ConnectorError> {
        if let Some(ref coord) = self.checkpoint_coord {
            coord.preflight_upgrade_compat(&self.runtime)?;
        }
        Ok(())
    }

    pub(crate) fn checkpoint_committed_epoch_impl(&self) -> Result<u64, ConnectorError> {
        let Some(ref coord) = self.checkpoint_coord else { return Ok(0); };
        Ok(coord.load_verified_manifest()?.map_or(0, |m| m.committed_epoch))
    }

    pub(crate) fn stage_noop_epoch_advance_impl(
        &mut self,
        epoch_id: u64,
    ) -> Result<Option<StagedRingEpoch>, ConnectorError> {
        let Some(ref mut coord) = self.checkpoint_coord else {
            return Ok(None);
        };
        if coord.manifest().committed_epoch >= epoch_id {
            return Ok(None);
        }
        // Snapshot current watermark tuple BEFORE staging so abort_staged_epoch restores it verbatim
        // instead of clobbering last_watermark_ts back to i64::MIN.
        self.prev_epoch_wm = (
            self.last_watermark_ts,
            self.max_observed_event_ts,
            self.last_wm_ood_scaled,
        );
        Ok(Some(coord.stage_noop_epoch_advance(&mut self.runtime, epoch_id)?))
    }

    pub(crate) fn publish_staged_epoch_impl(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
        if let Some(ref mut coord) = self.checkpoint_coord {
            coord.publish_staged_epoch(&mut self.runtime, staged)?;
            let gc_paths = coord.take_pending_gc_paths();
            if !gc_paths.is_empty() {
                if let Some(ref reaper) = self.gc_reaper {
                    reaper.enqueue(gc_paths);
                } else {
                    for p in gc_paths {
                        let _ = fs::remove_file(p);
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn abort_staged_epoch_impl(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
        (self.last_watermark_ts, self.max_observed_event_ts, self.last_wm_ood_scaled) = self.prev_epoch_wm;
        if let Some(ref mut coord) = self.checkpoint_coord {
            coord.abort_staged_manifest(&staged)?;
            let ring_ep = coord.manifest().committed_epoch;
            let _ = coord.reconcile_staged_on_startup(&mut self.runtime, ring_ep)?;
            if ring_ep == 0 {
                self.runtime.set_watermark_ts(self.last_watermark_ts);
            }
        } else {
            match fs::remove_file(&staged.staged_path) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(ConnectorError::Io(e)),
            }
            self.runtime.set_watermark_ts(self.last_watermark_ts);
        }
        Ok(())
    }

    pub(crate) fn stash_pending_w2_epoch_impl(&mut self, staged: StagedRingEpoch) {
        self.pending_w2_staged = Some(staged);
    }

    pub(crate) fn publish_pending_w2_epoch_impl(&mut self) -> Result<(), ConnectorError> {
        if let Some(staged) = self.pending_w2_staged.take() {
            self.publish_staged_epoch_impl(staged)?;
        }
        Ok(())
    }
}
