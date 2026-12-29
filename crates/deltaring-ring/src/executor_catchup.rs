//! Staggered crash-recovery catch-up replay for [`DeterministicRingRuntime`].

use std::collections::HashMap;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_buffer::ScalarBuffer;
use deltaring_core::{frame_flags, CoreError, DeltaBatch, DlqErrorCode, EpochIronLedger, FrameKind};
use deltaring_state::{snapshot_group_of, SNAPSHOT_GROUPS};

use crate::executor::DeterministicRingRuntime;

pub(crate) type SplitEgress =
    (RecordBatch, Option<ScalarBuffer<i32>>, Option<(RecordBatch, Vec<DlqErrorCode>)>);

/// Owned egress split pairing any DLQ batch with per-row [`DlqErrorCode`]s while avoiding
/// `RecordBatch` / `ScalarBuffer` clones on clean frames.
#[inline]
pub(crate) fn split_egress_owned(batch: DeltaBatch) -> Result<SplitEgress, CoreError> {
    let dlq_codes = batch
        .dlq_mask
        .as_ref()
        .map(|_| extract_dlq_codes(&batch, batch.dlq_count()));
    let (v, w, dlq_opt) = batch.into_egress_with_weights()?;
    let dlq_pair = dlq_opt.map(|b| (b, dlq_codes.unwrap_or_default()));
    Ok((v, w, dlq_pair))
}

/// Splits egress while preserving exact unmodified pre-operator source rows (`is_pre_transform = true`)
/// whenever `pre_op_payload` is available and row-count-aligned with `batch.dlq_mask`; otherwise
/// emits in-transform DLQ rows with `is_pre_transform = false`.
pub(crate) fn split_egress_with_pre_transform(
    batch: DeltaBatch,
    pre_op_payload: Option<RecordBatch>,
) -> Result<(SplitEgress, bool), CoreError> {
    let dlq_count = batch.dlq_count();
    if dlq_count == 0 {
        return Ok((split_egress_owned(batch)?, true));
    }
    if let (Some(pre_rb), Some(mask)) = (pre_op_payload, batch.dlq_mask.as_ref()) {
        if pre_rb.num_rows() == batch.num_rows() {
            let codes = extract_dlq_codes(&batch, dlq_count);
            let dlq_filter = BooleanArray::new(mask.clone(), None);
            let pre_dlq_rb = arrow_select::filter::filter_record_batch(&pre_rb, &dlq_filter)?;
            let (v, w, _) = batch.into_egress_with_weights()?;
            return Ok(((v, w, Some((pre_dlq_rb, codes))), true));
        }
    }
    Ok((split_egress_owned(batch)?, false))
}

pub(crate) fn fold_ledger_into(acc: &mut EpochIronLedger, l: &EpochIronLedger) {
    acc.epoch_id = acc.epoch_id.max(l.epoch_id);
    acc.source_rows = acc.source_rows.saturating_add(l.source_rows);
    acc.synthesized_rows = acc.synthesized_rows.saturating_add(l.synthesized_rows);
    acc.sink_committed_rows = acc.sink_committed_rows.saturating_add(l.sink_committed_rows);
    acc.filtered_rows = acc.filtered_rows.saturating_add(l.filtered_rows);
    acc.aux_dlq_rows = acc.aux_dlq_rows.saturating_add(l.aux_dlq_rows);
    acc.numeric_checksum = acc.numeric_checksum.saturating_add(l.numeric_checksum);
}

/// Extracts per-row [`DlqErrorCode`] values aligned 1:1 with `split_for_egress_with_weights`'s DLQ rows.
pub(crate) fn extract_dlq_codes(frame: &DeltaBatch, dlq_rows: usize) -> Vec<DlqErrorCode> {
    let Some(ref mask) = frame.dlq_mask else {
        return vec![DlqErrorCode::MalformedPayload; dlq_rows];
    };
    let mut by_row: HashMap<u32, DlqErrorCode> = HashMap::with_capacity(frame.dlq_entries.len());
    for entry in &frame.dlq_entries {
        by_row.entry(entry.row_offset).or_insert(entry.code);
    }
    let mut codes = Vec::with_capacity(dlq_rows);
    for r in 0..frame.num_rows() {
        if mask.value(r) {
            codes.push(
                by_row
                    .get(&(r as u32))
                    .copied()
                    .unwrap_or(DlqErrorCode::MalformedPayload),
            );
        }
    }
    debug_assert_eq!(codes.len(), dlq_rows);
    codes
}

impl DeterministicRingRuntime {
    pub(crate) fn finalize_single_mutation(&mut self, is_err: bool, vid: u16, mutated: bool, existed: bool) {
        if is_err {
            if mutated { self.mark_tainted(); }
            else if !existed { self.state_shards.remove_shard(vid); }
        } else if mutated {
            self.state_shards.mark_group_mutated(vid);
        }
    }

    pub(crate) fn finalize_batch_mutations(&mut self, is_err: bool, pre_gens: &[(u16, u64, bool)]) {
        if is_err {
            if pre_gens.iter().any(|&(vid, pre, _)| self.vnode_gen(vid) != pre) {
                self.mark_tainted();
            } else {
                for &(vid, _, existed) in pre_gens {
                    if !existed { self.state_shards.remove_shard(vid); }
                }
            }
        } else {
            for &(vid, pre, _) in pre_gens {
                if self.vnode_gen(vid) != pre { self.state_shards.mark_group_mutated(vid); }
            }
        }
    }

    /// Atomically drains auxiliary DLQ batches paired 1:1 with per-row [`DlqErrorCode`] vectors
    /// and a provenance flag (`true` = exact unmodified pre-operator source rows safe for stateless
    /// `PreTransform` replay; `false` = in-transform rows).
    pub fn drain_aux_dlq_with_provenance(&mut self) -> Vec<(RecordBatch, Vec<DlqErrorCode>, bool)> {
        debug_assert_eq!(self.aux_dlq_batches.len(), self.aux_dlq_codes.len());
        debug_assert_eq!(self.aux_dlq_batches.len(), self.aux_dlq_pre_transform.len());
        self.aux_dlq_batches
            .drain(..)
            .zip(self.aux_dlq_codes.drain(..))
            .zip(self.aux_dlq_pre_transform.drain(..))
            .map(|((rb, codes), is_pre)| (rb, codes, is_pre))
            .collect()
    }

    pub fn restore_ledgers(&mut self, ledgers: Vec<EpochIronLedger>, next_epoch_id: u64) {
        let mut cumulative = EpochIronLedger::new(0);
        for l in &ledgers { fold_ledger_into(&mut cumulative, l); }
        self.restore_ledgers_with_cumulative(ledgers, cumulative, next_epoch_id);
    }

    pub fn restore_ledgers_with_cumulative(
        &mut self,
        mut ledgers: Vec<EpochIronLedger>,
        cumulative: EpochIronLedger,
        next_epoch_id: u64,
    ) {
        if ledgers.len() > self.max_retained_sealed_ledgers {
            let excess = ledgers.len() - self.max_retained_sealed_ledgers;
            ledgers.drain(..excess);
        }
        self.last_sealed_epoch_id = ledgers
            .last()
            .map_or(cumulative.epoch_id, |l| l.epoch_id)
            .max(next_epoch_id.saturating_sub(1));
        self.cumulative_ledger = cumulative;
        self.sealed_ledgers = ledgers;
        self.current_ledger = EpochIronLedger::new(next_epoch_id);
        self.has_unsealed_frames = false;
    }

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
                let pre_gens: Vec<(u16, u64, bool)> = self
                    .state_shards
                    .active_vnode_ids()
                    .into_iter()
                    .filter(|&vid| epoch_id > group_epochs[snapshot_group_of(vid)].unwrap_or(0))
                    .map(|vid| (vid, self.vnode_gen(vid), true))
                    .collect();
                let r = pre_gens
                    .iter()
                    .try_for_each(|&(vid, _, _)| self.run_watermark_pipeline(vid, epoch_id, wm).map(|_| ()));
                self.finalize_batch_mutations(r.is_err(), &pre_gens);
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
                    let mutated = self.vnode_gen(vid) != pre;
                    self.finalize_single_mutation(r.is_err(), vid, mutated, true);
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
                    let (mut mutated, mut existed) = (false, true);
                    let r = self
                        .run_data_pipeline(frame, true, &mut mutated, &mut existed)
                        .map(|_| ());
                    self.finalize_single_mutation(r.is_err(), vid, mutated, existed);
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
