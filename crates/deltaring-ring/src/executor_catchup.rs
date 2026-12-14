//! Staggered crash-recovery catch-up replay for [`DeterministicRingRuntime`].

use deltaring_core::{frame_flags, CoreError, DeltaBatch, FrameKind};
use deltaring_state::{snapshot_group_of, SNAPSHOT_GROUPS};

use crate::executor::DeterministicRingRuntime;

impl DeterministicRingRuntime {
    /// Replays a single frame during staggered crash-recovery catch-up:
    /// - Replays `Mode A` and `Mode B` catch-up overlay in lockstep ONLY for VNodes whose
    ///   restored `group_epochs[group] < epoch_id`.
    /// - Suppresses duplicate sink/DLQ egress and ledger mutations; rolls back Mode-B overlay on `Err`.
    pub fn step_frame_catchup(
        &mut self,
        frame: DeltaBatch,
        group_epochs: &[Option<u64>; SNAPSHOT_GROUPS],
    ) -> Result<(), CoreError> {
        self.check_not_tainted()?;
        let prev_wm = self.current_watermark_ts;
        self.current_watermark_ts = self.current_watermark_ts.max(frame.envelope.watermark_ts);
        let epoch_id = frame.envelope.epoch_id;
        let res: Result<(), CoreError> = match frame.envelope.kind {
            FrameKind::VNodeMigration | FrameKind::EpochBarrier => Ok(()),
            FrameKind::SchemaEvolution => self.apply_schema_evolution(frame),
            FrameKind::WatermarkHeartbeat
                if (frame.envelope.flags & frame_flags::BROADCAST_VNODE) != 0 =>
            {
                let wm = self.current_watermark_ts;
                let pre_gens: Vec<(u16, u64)> = self
                    .state_shards
                    .active_vnode_ids()
                    .into_iter()
                    .filter(|&vid| epoch_id > group_epochs[snapshot_group_of(vid)].unwrap_or(0))
                    .map(|vid| (vid, self.vnode_gen(vid)))
                    .collect();
                let r = pre_gens
                    .iter()
                    .try_for_each(|&(vid, _)| self.run_watermark_pipeline(vid, epoch_id, wm).map(|_| ()));
                if r.is_err() && pre_gens.iter().any(|&(vid, pre)| self.vnode_gen(vid) != pre) {
                    self.mark_tainted();
                }
                r
            }
            FrameKind::WatermarkHeartbeat => {
                let vid = frame.envelope.vnode_id;
                if epoch_id <= group_epochs[snapshot_group_of(vid)].unwrap_or(0) {
                    Ok(())
                } else {
                    let pre = self.vnode_gen(vid);
                    let r = self
                        .run_watermark_pipeline(vid, epoch_id, self.current_watermark_ts)
                        .map(|_| ());
                    if r.is_err() && self.vnode_gen(vid) != pre {
                        self.mark_tainted();
                    }
                    r
                }
            }
            FrameKind::Data => {
                let vid = frame.envelope.vnode_id;
                if frame.num_rows() == 0 {
                    Ok(())
                } else if epoch_id <= group_epochs[snapshot_group_of(vid)].unwrap_or(0) {
                    let aligned = match self.schema_aligner {
                        Some(ref aligner) => aligner.align_batch(frame)?,
                        None => frame,
                    };
                    if let Some(ref mut c) = self.skew_combiner_mut() {
                        c.observe_only(&aligned)?;
                    }
                    Ok(())
                } else {
                    let (pre, existed) =
                        (self.vnode_gen(vid), self.state_shards.shard(vid).is_some());
                    let r = self.run_data_pipeline(frame, true, false).map(|_| ());
                    if r.is_err() {
                        if self.vnode_gen(vid) != pre {
                            self.mark_tainted();
                        } else if !existed {
                            self.state_shards.remove_shard(vid);
                        }
                    }
                    r
                }
            }
        };
        if let Err(err) = res {
            self.current_watermark_ts = prev_wm;
            if let Some(store) = self.state_shards.mode_b() {
                if let Err(rb_err) = store.rollback_uncommitted() {
                    self.mark_tainted();
                    return Err(CoreError::StateStore(format!(
                        "{err}; Mode-B rollback_uncommitted failed: {rb_err}"
                    )));
                }
            }
            return Err(err);
        }
        Ok(())
    }
}
