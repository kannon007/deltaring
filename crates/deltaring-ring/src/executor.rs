use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::ScalarBuffer;
use arrow_schema::SchemaRef;
use deltaring_core::{
    consolidate_z_batch, frame_flags, CoreError, DeltaBatch, DlqErrorCode, EpochIronLedger,
    FrameKind,
};
use deltaring_state::{
    FrozenGroupSnapshot, StaggeredStateShardMap, StateStore, VNodeState,
};

use crate::alp_export::export_batches_to_alp_parquet;
use crate::barriers::SchemaEvolutionAligner;
use crate::checkpoint_compat::{collect_operator_fingerprints, validate_pipeline_slot_limit};
use crate::checkpoint_manifest::SkewCombinerSnapshot;
use crate::executor_catchup::{
    fold_ledger_into, split_egress_owned, split_egress_with_pre_transform, SplitEgress,
};
use crate::export::{accumulate_numeric_checksum, export_batches_to_parquet};
use crate::operator::{run_checked_process, run_checked_watermark};
pub use crate::operator::{EvalContext, OperatorCartridge};
use crate::skew_combiner::AutoSkewCombiner;
use crate::spsc::RingConsumer;

/// Per-epoch barrier metadata recorded at every [`FrameKind::EpochBarrier`] so multi-epoch
/// checkpoints preserve exact per-group watermarks and intermediate schema transitions.
#[derive(Clone, Debug)]
pub struct EpochBarrierMeta {
    pub watermark_ts: i64,
    pub schema: Option<(SchemaRef, u32)>,
    pub skew: Option<SkewCombinerSnapshot>,
}

/// Maximum recent per-epoch ledgers retained in RAM and `manifest.json` (older epochs fold into `cumulative_ledger`).
pub const DEFAULT_MAX_RETAINED_SEALED_LEDGERS: usize = 256;

/// Pure synchronous deterministic compute ring runtime (`deltaring-ring`).
pub struct DeterministicRingRuntime {
    pub state_shards: StaggeredStateShardMap,
    pub schema_aligner: Option<SchemaEvolutionAligner>,
    initial_schema: Option<(SchemaRef, u32)>,
    barrier_meta: BTreeMap<u64, EpochBarrierMeta>,
    operators: Vec<Box<dyn OperatorCartridge>>,
    all_assoc: bool,
    force_cancel_enabled: bool,
    checksum_column: Option<String>,
    skew_combiner: Option<AutoSkewCombiner>,
    pub(crate) current_watermark_ts: i64,
    pub(crate) current_ledger: EpochIronLedger,
    pub(crate) cumulative_ledger: EpochIronLedger,
    pub(crate) last_sealed_epoch_id: u64,
    pub(crate) max_retained_sealed_ledgers: usize,
    tainted: bool,
    pub(crate) has_unsealed_frames: bool,
    pub(crate) sealed_ledgers: Vec<EpochIronLedger>,
    committed_batches: Vec<RecordBatch>,
    committed_z_weights: Vec<Option<ScalarBuffer<i32>>>,
    pub(crate) aux_dlq_batches: Vec<RecordBatch>,
    pub(crate) aux_dlq_codes: Vec<Vec<DlqErrorCode>>,
    pub(crate) aux_dlq_pre_transform: Vec<bool>,
    snapshots: Vec<FrozenGroupSnapshot>,
}

impl DeterministicRingRuntime {
    /// Fallible constructor enforcing `operators.len() <= deltaring_state::MAX_PIPELINE_SLOTS`.
    pub fn try_new(
        initial_aligner: Option<SchemaEvolutionAligner>,
        operators: Vec<Box<dyn OperatorCartridge>>,
        checksum_column: Option<String>,
    ) -> Result<Self, CoreError> {
        validate_pipeline_slot_limit(operators.len())?;
        let initial_schema = initial_aligner.as_ref().map(|a| (a.active_schema().clone(), a.active_schema_ver()));
        let all_assoc = !operators.is_empty() && operators.iter().all(|op| op.contract().is_associative);
        let force_cancel_enabled =
            all_assoc && operators.first().is_some_and(|op| op.enable_intra_batch_zset_cancel());
        Ok(Self {
            state_shards: StaggeredStateShardMap::new(), schema_aligner: initial_aligner, initial_schema,
            barrier_meta: BTreeMap::new(), operators, all_assoc, force_cancel_enabled,
            checksum_column, skew_combiner: None, current_watermark_ts: i64::MIN,
            current_ledger: EpochIronLedger::new(0), cumulative_ledger: EpochIronLedger::new(0),
            last_sealed_epoch_id: 0, max_retained_sealed_ledgers: DEFAULT_MAX_RETAINED_SEALED_LEDGERS,
            tainted: false, has_unsealed_frames: false, sealed_ledgers: Vec::new(),
            committed_batches: Vec::new(), committed_z_weights: Vec::new(),
            aux_dlq_batches: Vec::new(), aux_dlq_codes: Vec::new(), aux_dlq_pre_transform: Vec::new(), snapshots: Vec::new(),
        })
    }

    pub fn new(
        initial_aligner: Option<SchemaEvolutionAligner>,
        operators: Vec<Box<dyn OperatorCartridge>>,
        checksum_column: Option<String>,
    ) -> Self {
        Self::try_new(initial_aligner, operators, checksum_column)
            .expect("pipeline operator count exceeds MAX_PIPELINE_SLOTS")
    }

    #[inline] pub fn sealed_ledgers(&self) -> &[EpochIronLedger] { &self.sealed_ledgers }
    #[inline] pub fn cumulative_ledger(&self) -> EpochIronLedger { self.cumulative_ledger }
    #[inline] pub fn last_sealed_epoch_id(&self) -> u64 { self.last_sealed_epoch_id }
    #[inline] pub fn committed_batches(&self) -> &[RecordBatch] { &self.committed_batches }
    #[inline] pub fn committed_z_weights(&self) -> &[Option<ScalarBuffer<i32>>] { &self.committed_z_weights }
    #[inline] pub fn aux_dlq_batches(&self) -> &[RecordBatch] { &self.aux_dlq_batches }
    #[inline] pub fn snapshots(&self) -> &[FrozenGroupSnapshot] { &self.snapshots }
    pub fn with_max_retained_sealed_ledgers(mut self, max: usize) -> Self {
        self.max_retained_sealed_ledgers = max;
        self
    }

    /// Atomically drains committed batches paired 1:1 with their optional Z-weight buffers.
    pub fn drain_committed_with_weights(&mut self) -> Vec<(RecordBatch, Option<ScalarBuffer<i32>>)> {
        debug_assert_eq!(self.committed_batches.len(), self.committed_z_weights.len());
        self.committed_batches.drain(..).zip(self.committed_z_weights.drain(..)).collect()
    }
    pub fn drain_aux_dlq(&mut self) -> Vec<RecordBatch> {
        self.aux_dlq_codes.clear(); self.aux_dlq_pre_transform.clear();
        std::mem::take(&mut self.aux_dlq_batches)
    }
    /// Atomically drains auxiliary DLQ batches paired 1:1 with per-row [`DlqErrorCode`] vectors.
    pub fn drain_aux_dlq_with_codes(&mut self) -> Vec<(RecordBatch, Vec<DlqErrorCode>)> {
        debug_assert_eq!(self.aux_dlq_batches.len(), self.aux_dlq_codes.len());
        self.aux_dlq_pre_transform.clear();
        self.aux_dlq_batches.drain(..).zip(self.aux_dlq_codes.drain(..)).collect()
    }
    pub fn drain_snapshots(&mut self) -> Vec<FrozenGroupSnapshot> { std::mem::take(&mut self.snapshots) }
    pub(crate) fn clear_after_checkpoint(&mut self) {
        self.snapshots.clear(); self.barrier_meta.clear();
        self.committed_batches.clear(); self.committed_z_weights.clear();
        self.aux_dlq_batches.clear(); self.aux_dlq_codes.clear(); self.aux_dlq_pre_transform.clear();
    }

    #[inline] pub fn watermark_ts(&self) -> i64 { self.current_watermark_ts }
    #[inline] pub fn is_tainted(&self) -> bool { self.tainted }
    #[inline] pub fn clear_tainted(&mut self) { self.tainted = false; }
    #[inline] pub(crate) fn mark_tainted(&mut self) { self.tainted = true; }
    #[inline] pub fn has_unsealed_frames(&self) -> bool { self.has_unsealed_frames }
    #[inline] pub(crate) fn clear_unsealed_frames(&mut self) { self.has_unsealed_frames = false; }
    /// Resets the in-progress uncommitted epoch iron ledger and unsealed-frame flag after a rolled-back batch.
    pub fn reset_current_ledger(&mut self) {
        self.current_ledger = EpochIronLedger::new(self.last_sealed_epoch_id.saturating_add(1));
        self.has_unsealed_frames = false;
    }
    #[inline] pub(crate) fn check_not_tainted(&self) -> Result<(), CoreError> {
        if self.tainted { Err(CoreError::StateStore("runtime tainted by partial Mode-A mutation; recover from checkpoint".into())) } else { Ok(()) }
    }
    #[inline] pub(crate) fn vnode_gen(&self, vid: u16) -> u64 {
        self.state_shards.shard(vid).map_or(0, VNodeState::total_mutation_gen)
    }
    #[inline] pub fn initial_schema(&self) -> Option<&(SchemaRef, u32)> { self.initial_schema.as_ref() }
    #[inline] pub fn barrier_meta(&self) -> &BTreeMap<u64, EpochBarrierMeta> { &self.barrier_meta }
    #[inline] pub fn clear_barrier_meta(&mut self) { self.barrier_meta.clear(); }
    pub fn with_mode_b(mut self, store: Arc<dyn StateStore>) -> Self { self.state_shards.set_mode_b(store); self }
    pub fn set_mode_b(&mut self, store: Arc<dyn StateStore>) { self.state_shards.set_mode_b(store); }
    #[inline] pub fn set_watermark_ts(&mut self, watermark_ts: i64) { self.current_watermark_ts = watermark_ts; }
    #[inline] pub fn operator_count(&self) -> usize { self.operators.len() }

    /// Collects structural state schema fingerprints across all stateful operator slots.
    pub fn collect_state_schema_fingerprints(&self) -> Vec<crate::checkpoint_manifest::OperatorStateSchema> {
        collect_operator_fingerprints(&self.operators)
    }
    pub fn with_skew_combiner(mut self, combiner: AutoSkewCombiner) -> Self { self.skew_combiner = Some(combiner); self }
    #[inline] pub fn skew_combiner(&self) -> Option<&AutoSkewCombiner> { self.skew_combiner.as_ref() }
    #[inline] pub(crate) fn skew_combiner_mut(&mut self) -> Option<&mut AutoSkewCombiner> { self.skew_combiner.as_mut() }

    pub(crate) fn apply_schema_evolution(&mut self, frame: DeltaBatch) -> Result<(), CoreError> {
        if let Some(ref mut aligner) = self.schema_aligner {
            aligner.apply_evolution(frame.payload.schema(), frame.envelope.schema_ver)?;
        } else {
            self.schema_aligner = Some(SchemaEvolutionAligner::new(
                frame.payload.schema(),
                frame.envelope.schema_ver,
            )?);
        }
        Ok(())
    }

    pub(crate) fn run_watermark_pipeline(
        &mut self,
        vnode_id: u16,
        epoch_id: u64,
        wm: i64,
    ) -> Result<(Vec<DeltaBatch>, EvalContext), CoreError> {
        let mut ctx = EvalContext { epoch_id, watermark_ts: wm, filtered_rows: 0, synthesized_rows: 0 };
        let mut out_batches = Vec::new();
        for idx in 0..self.operators.len() {
            let emitted = {
                let slot_state = self.state_shards.shard_mut(vnode_id).slot_mut(idx);
                run_checked_watermark(self.operators[idx].as_mut(), &mut ctx, wm, vnode_id, slot_state)?
            };
            for mut batch in emitted {
                let shard_state = self.state_shards.shard_mut(vnode_id);
                for next_idx in (idx + 1)..self.operators.len() {
                    batch = run_checked_process(self.operators[next_idx].as_mut(), &mut ctx, batch, shard_state.slot_mut(next_idx))?;
                }
                out_batches.push(batch);
            }
        }
        Ok((out_batches, ctx))
    }

    pub(crate) fn run_data_pipeline(
        &mut self,
        mut frame: DeltaBatch,
        apply_skew_combiner: bool,
        out_mutated: &mut bool,
        out_existed: &mut bool,
    ) -> Result<(DeltaBatch, EvalContext, Option<RecordBatch>), CoreError> {
        if let Some(ref aligner) = self.schema_aligner { frame = aligner.align_batch(frame)?; }
        let mut ctx = EvalContext { epoch_id: frame.envelope.epoch_id, watermark_ts: self.current_watermark_ts, filtered_rows: 0, synthesized_rows: 0 };
        if self.force_cancel_enabled && frame.z_weights.is_some() {
            if apply_skew_combiner {
                if let Some(ref mut combiner) = self.skew_combiner { combiner.observe_only(&frame)?; }
            }
            let (consolidated, eliminated) = consolidate_z_batch(&frame)?;
            (frame, ctx.filtered_rows) = (consolidated, ctx.filtered_rows + eliminated);
        } else if apply_skew_combiner {
            if let Some(ref mut combiner) = self.skew_combiner {
                let (next, elim, _) = combiner.maybe_combine(frame, self.all_assoc)?;
                (frame, ctx.filtered_rows) = (next, ctx.filtered_rows + elim);
            }
        }
        let (pre_op_payload, f0, s0) = (frame.payload.clone(), ctx.filtered_rows, ctx.synthesized_rows);
        if self.operators.is_empty() { return Ok((frame, ctx, Some(pre_op_payload))); }
        let has_stateful_op = self.operators.iter().any(|op| op.state_schema_signature().is_some());
        let (shard_state, existed) = self.state_shards.shard_mut_with_existed(frame.envelope.vnode_id);
        *out_existed = existed;
        let pre_gen = shard_state.total_mutation_gen();
        let mut pipe_res = Ok(frame);
        for (idx, op) in self.operators.iter_mut().enumerate() {
            match pipe_res {
                Ok(f) => pipe_res = run_checked_process(op.as_mut(), &mut ctx, f, shard_state.slot_mut(idx)),
                Err(_) => break,
            }
        }
        *out_mutated = shard_state.total_mutation_gen() != pre_gen;
        let pre_ok = !has_stateful_op && !*out_mutated && ctx.filtered_rows == f0 && ctx.synthesized_rows == s0;
        pipe_res.map(|f| { let pre = (pre_ok && f.num_rows() == pre_op_payload.num_rows()).then_some(pre_op_payload); (f, ctx, pre) })
    }

    /// Drains all currently queued frames from a Wait-Free `rtrb` SPSC consumer.
    pub fn drain_spsc(&mut self, consumer: &mut RingConsumer) -> Result<usize, CoreError> {
        let mut processed = 0;
        while let Some(frame) = consumer.try_pop() {
            self.step_frame(frame)?;
            processed += 1;
        }
        Ok(processed)
    }

    fn apply_split_egress(&mut self, (valid_out, valid_weights, dlq_out): SplitEgress, is_pre_transform: bool) {
        let committed_rows = valid_out.num_rows() as u64;
        let dlq_rows = dlq_out.as_ref().map_or(0, |(b, _)| b.num_rows() as u64);

        self.current_ledger.sink_committed_rows += committed_rows;
        self.current_ledger.aux_dlq_rows += dlq_rows;
        accumulate_numeric_checksum(
            &mut self.current_ledger.numeric_checksum,
            self.checksum_column.as_deref(),
            &valid_out,
            valid_weights.as_deref(),
        );

        if committed_rows > 0 {
            self.committed_batches.push(valid_out); self.committed_z_weights.push(valid_weights);
        }
        if let Some((dlq_b, codes)) = dlq_out {
            if dlq_b.num_rows() > 0 { self.aux_dlq_batches.push(dlq_b); self.aux_dlq_codes.push(codes); self.aux_dlq_pre_transform.push(is_pre_transform); }
        }
    }

    pub(crate) fn with_mode_b_savepoint<F: FnOnce(&mut Self) -> Result<(), CoreError>>(&mut self, f: F) -> Result<(), CoreError> {
        let mode_b = self.state_shards.mode_b().cloned();
        if let Some(ref store) = mode_b { store.begin_savepoint()?; }
        match f(self) {
            Ok(()) => { if let Some(ref store) = mode_b { store.commit_savepoint()?; } Ok(()) }
            Err(err) => {
                if let Some(ref store) = mode_b {
                    if let Err(rb_err) = store.rollback_savepoint() {
                        self.tainted = true;
                        return Err(CoreError::StateStore(format!("{err}; Mode-B rollback_savepoint failed: {rb_err}")));
                    }
                }
                Err(err)
            }
        }
    }

    fn step_watermark_atomic(&mut self, frame: &DeltaBatch) -> Result<(), CoreError> {
        let pre_gens: Vec<(u16, u64, bool)> = if (frame.envelope.flags & frame_flags::BROADCAST_VNODE) != 0 {
            self.state_shards.active_vnode_ids().into_iter().map(|vid| (vid, self.vnode_gen(vid), true)).collect()
        } else {
            let vid = frame.envelope.vnode_id;
            vec![(vid, self.vnode_gen(vid), self.state_shards.shard(vid).is_some())]
        };
        let (epoch_id, wm) = (frame.envelope.epoch_id, self.current_watermark_ts);
        let res = self.with_mode_b_savepoint(|rt| {
            let (mut staged_egress, mut total_filtered, mut total_synthesized) = (Vec::new(), 0u64, 0u64);
            for &(vid, _, _) in &pre_gens {
                let (batches, ctx) = rt.run_watermark_pipeline(vid, epoch_id, wm)?;
                for batch in batches {
                    staged_egress.push(split_egress_owned(batch)?);
                }
                total_filtered += ctx.filtered_rows;
                total_synthesized += ctx.synthesized_rows;
            }
            for split in staged_egress { rt.apply_split_egress(split, false); }
            rt.current_ledger.filtered_rows += total_filtered;
            rt.current_ledger.synthesized_rows += total_synthesized;
            Ok(())
        });
        if res.is_err() {
            if pre_gens.iter().any(|&(vid, pre, _)| self.vnode_gen(vid) != pre) { self.tainted = true; }
            else { for &(vid, _, existed) in &pre_gens { if !existed { self.state_shards.remove_shard(vid); } } }
        } else {
            for &(vid, pre, _) in &pre_gens {
                if self.vnode_gen(vid) != pre { self.state_shards.mark_group_mutated(vid); }
            }
        }
        res
    }

    /// Processes a single `DeltaBatch` control or data frame synchronously on the pinned core.
    pub fn step_frame(&mut self, frame: DeltaBatch) -> Result<(), CoreError> {
        self.check_not_tainted()?;
        let kind = frame.envelope.kind;
        let prev_wm = self.current_watermark_ts;
        self.current_watermark_ts = self.current_watermark_ts.max(frame.envelope.watermark_ts);
        let res = match kind {
            FrameKind::VNodeMigration => Ok(()),
            FrameKind::WatermarkHeartbeat => self.step_watermark_atomic(&frame),
            FrameKind::SchemaEvolution => self.apply_schema_evolution(frame),
            FrameKind::EpochBarrier => (|| {
                let prev = self.last_sealed_epoch_id;
                if frame.envelope.epoch_id <= prev {
                    return Err(CoreError::StateStore(format!("non-monotonic or zero epoch_id {} <= {prev}", frame.envelope.epoch_id)));
                }
                let mut candidate = self.current_ledger;
                candidate.epoch_id = frame.envelope.epoch_id;
                candidate.verify()?;
                if let Some(store) = self.state_shards.mode_b() { store.commit_epoch(frame.envelope.epoch_id)?; }
                fold_ledger_into(&mut self.cumulative_ledger, &candidate);
                self.last_sealed_epoch_id = candidate.epoch_id;
                if self.max_retained_sealed_ledgers > 0 {
                    self.sealed_ledgers.push(candidate);
                    if self.sealed_ledgers.len() > self.max_retained_sealed_ledgers {
                        let excess = self.sealed_ledgers.len() - self.max_retained_sealed_ledgers;
                        self.sealed_ledgers.drain(..excess);
                    }
                }
                self.state_shards.freeze_epoch_groups(frame.envelope.epoch_id, &mut self.snapshots);
                let schema = self.schema_aligner.as_ref().map(|a| (a.active_schema().clone(), a.active_schema_ver()));
                let skew = self.skew_combiner.as_ref().map(AutoSkewCombiner::snapshot);
                self.barrier_meta.insert(frame.envelope.epoch_id, EpochBarrierMeta { watermark_ts: self.current_watermark_ts, schema, skew });
                self.current_ledger = EpochIronLedger::new(frame.envelope.epoch_id.saturating_add(1));
                self.has_unsealed_frames = false;
                Ok(())
            })(),
            FrameKind::Data => {
                let source_rows = frame.num_rows() as u64;
                if source_rows == 0 { Ok(()) } else {
                    let vid = frame.envelope.vnode_id;
                    let (mut mutated, mut existed) = (false, true);
                    let step_res = self.with_mode_b_savepoint(|rt| {
                        let (out_frame, ctx, pre_op) = rt.run_data_pipeline(frame, true, &mut mutated, &mut existed)?;
                        let (split, is_pre) = split_egress_with_pre_transform(out_frame, pre_op)?;
                        rt.apply_split_egress(split, is_pre);
                        rt.current_ledger.source_rows += source_rows;
                        rt.current_ledger.filtered_rows += ctx.filtered_rows;
                        rt.current_ledger.synthesized_rows += ctx.synthesized_rows;
                        Ok(())
                    });
                    if step_res.is_err() {
                        if mutated { self.tainted = true; }
                        else if !existed { self.state_shards.remove_shard(vid); }
                    } else if mutated {
                        self.state_shards.mark_group_mutated(vid);
                    }
                    step_res
                }
            }
        };
        if res.is_err() {
            self.current_watermark_ts = prev_wm;
        } else if matches!(kind, FrameKind::Data | FrameKind::WatermarkHeartbeat | FrameKind::SchemaEvolution) {
            self.has_unsealed_frames = true;
        }
        res
    }

    /// Exports committed batches as deterministic Zstd Parquet bytes.
    pub fn export_committed_parquet(&self) -> Result<Vec<u8>, CoreError> { export_batches_to_parquet(&self.committed_batches) }

    /// Exports committed batches as deterministic Zstd Parquet bytes with native `Encoding::ALP`.
    pub fn export_committed_alp_parquet(&self) -> Result<Vec<u8>, CoreError> { export_batches_to_alp_parquet(&self.committed_batches) }
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::FrameEnvelope;

    use super::*;

    #[test]
    fn committed_z_weights_stays_parallel_to_committed_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut rt = DeterministicRingRuntime::new(None, Vec::new(), None);

        let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let f1 = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2),
            b1,
            None,
            Some(ScalarBuffer::from(vec![1i32, -1])),
        ).unwrap();
        rt.step_frame(f1).unwrap();

        let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![3]))]).unwrap();
        let f2 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 200, 1, 1), b2, None, None).unwrap();
        rt.step_frame(f2).unwrap();

        assert_eq!(rt.committed_batches().len(), 2);
        assert_eq!(rt.committed_z_weights().len(), 2);
        assert_eq!(rt.committed_z_weights()[0].as_deref(), Some(&[1i32, -1][..]));
        assert_eq!(rt.committed_z_weights()[1], None);
    }

    #[test]
    fn reset_current_ledger_clears_partial_epoch_counts_and_unsealed_flag() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut rt = DeterministicRingRuntime::new(None, Vec::new(), None);

        // Batch 0 of an aborted epoch succeeds, advancing current_ledger & has_unsealed_frames.
        let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let f1 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2), b1, None, None).unwrap();
        rt.step_frame(f1).unwrap();
        assert!(rt.has_unsealed_frames());

        // Caller discards buffered egress and resets current_ledger before retrying epoch 1.
        let _ = rt.drain_committed_with_weights();
        rt.reset_current_ledger();
        assert!(!rt.has_unsealed_frames());

        let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![3]))]).unwrap();
        let f2 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 200, 1, 1), b2, None, None).unwrap();
        rt.step_frame(f2).unwrap();
        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 200, 1),
            Arc::clone(&schema),
        );
        rt.step_frame(barrier).unwrap();

        let sealed = rt.sealed_ledgers().last().copied().unwrap();
        assert_eq!(sealed.epoch_id, 1);
        assert_eq!(sealed.source_rows, 1);
        assert_eq!(sealed.sink_committed_rows, 1);
        assert_eq!(rt.committed_batches().iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }
}
