//! Optional Synchronous Ring Compute Stage (`RingTransformStage`) bridging
//! `DeterministicRingRuntime` (and optional pre-ring `PreRingBatchEnricher`) between Source/VOQ
//! and Sink Lowering.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::sync::{Arc, RwLock};

use arrow_schema::SchemaRef;
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, StagedRingEpoch,
};

use crate::job::config_m2::WatermarkConfig;
use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec};
use crate::runner::checkpoint_gc::AsyncCheckpointReaper;
pub use crate::runner::ring_stage_api::{
    combine_ring_and_sink_ledgers, BatchTransformStage, PreRingBatchEnricher, TransformedEpoch,
};
use crate::runner::ring_stage_api::{
    epoch_ledger_to_sync, has_non_injective_fail_closed_pk, split_pre_ring_dlq,
};
use crate::runner::ring_stage_meta::{
    filter_pre_ring_row_kinds, has_mixed_row_kinds, validate_partial_mask_batches,
    EpochOutputCollector, StepMetaContext,
};

pub type WasmReloadFn = Box<dyn FnMut() -> Result<u64, ConnectorError> + Send>;
pub type SchemaProbeFn = Box<dyn Fn(&SchemaRef) -> Result<SchemaRef, ConnectorError> + Send>;

/// Concrete [`BatchTransformStage`] backed by [`DeterministicRingRuntime`] + optional staged
/// [`CheckpointCoordinator`] (stateful operators only), optional [`PreRingBatchEnricher`] (`P4`),
/// and `< 5ms` Wasm hot-swap hook.
pub struct RingTransformStage {
    pipeline_id: u32,
    table_ord: u32,
    is_stateful: bool,
    runtime: DeterministicRingRuntime,
    checkpoint_coord: Option<CheckpointCoordinator>,
    pre_enricher: Option<Box<dyn PreRingBatchEnricher>>,
    reload_wasm_fn: Option<WasmReloadFn>,
    schema_probe_fn: Option<SchemaProbeFn>,
    wasm_generation: u64,
    last_watermark_ts: i64,
    watermark_cfg: Option<WatermarkConfig>,
    max_observed_event_ts: i64,
    last_wm_ood_scaled: i64,
    prev_epoch_wm: (i64, i64, i64),
    pending_w2_staged: Option<StagedRingEpoch>,
    src_table_ids: BTreeMap<TableId, u32>,
    gc_reaper: Option<Arc<AsyncCheckpointReaper>>,
    fail_closed_mask_cols: Option<Arc<RwLock<BTreeSet<String>>>>,
    preserve_row_meta: bool,
    partial_mask_read_cols: BTreeSet<String>,
    output_pk_override: Option<Vec<String>>,
}

impl RingTransformStage {
    pub fn new(
        pipeline_id: u32, table_ord: u32, is_stateful: bool,
        runtime: DeterministicRingRuntime, checkpoint_coord: Option<CheckpointCoordinator>,
    ) -> Self {
        let preserve_row_meta = !is_stateful && runtime.operator_count() == 0;
        Self {
            pipeline_id, table_ord, is_stateful, runtime,
            checkpoint_coord: if is_stateful { checkpoint_coord } else { None },
            pre_enricher: None, reload_wasm_fn: None, schema_probe_fn: None, wasm_generation: 0,
            last_watermark_ts: i64::MIN, watermark_cfg: None, max_observed_event_ts: i64::MIN,
            last_wm_ood_scaled: 0, prev_epoch_wm: (i64::MIN, i64::MIN, 0), pending_w2_staged: None,
            src_table_ids: BTreeMap::new(), gc_reaper: None, fail_closed_mask_cols: None,
            preserve_row_meta, partial_mask_read_cols: BTreeSet::new(), output_pk_override: None,
        }
    }

    pub fn with_pre_enricher(mut self, e: Box<dyn PreRingBatchEnricher>) -> Self { self.pre_enricher = Some(e); self }
    pub fn with_watermark(mut self, cfg: WatermarkConfig) -> Self { self.watermark_cfg = Some(cfg); self }
    pub fn with_source_table_ids(mut self, ids: BTreeMap<TableId, u32>) -> Self { self.src_table_ids = ids; self }
    pub fn with_gc_reaper(mut self, reaper: Arc<AsyncCheckpointReaper>) -> Self { self.gc_reaper = Some(reaper); self }
    pub fn with_fail_closed_mask_cols(mut self, h: Arc<RwLock<BTreeSet<String>>>) -> Self { self.fail_closed_mask_cols = Some(h); self }
    pub fn with_partial_mask_passthrough(mut self, read_cols: BTreeSet<String>) -> Self {
        if !self.is_stateful {
            self.preserve_row_meta = true;
            self.partial_mask_read_cols = read_cols;
        }
        self
    }
    pub fn with_wasm_reload(mut self, initial_gen: u64, reload_fn: WasmReloadFn) -> Self {
        self.wasm_generation = initial_gen;
        self.reload_wasm_fn = Some(reload_fn);
        self
    }
    pub fn with_schema_probe(mut self, probe_fn: SchemaProbeFn) -> Self { self.schema_probe_fn = Some(probe_fn); self }
    pub fn with_output_pk_override(mut self, pk_columns: Vec<String>) -> Self { self.output_pk_override = Some(pk_columns); self }

    fn restore_wm_and_runtime_on_err(&mut self, prev_wm: (i64, i64, i64)) {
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

    fn run_transform_and_stage_epoch(
        &mut self,
        table: &TableId,
        epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        validate_partial_mask_batches(
            batches, self.preserve_row_meta, &self.partial_mask_read_cols,
            self.fail_closed_mask_cols.as_ref(),
            self.watermark_cfg.as_ref().map(|w| w.event_time_column.as_str()),
            self.pre_enricher.as_deref().map_or(&[], PreRingBatchEnricher::input_columns),
            self.pre_enricher.as_deref().and_then(PreRingBatchEnricher::output_column_name),
        )?;
        let mut last_schema: Option<SchemaRef> = None;
        let frame_tid = self.src_table_ids.get(table).copied().unwrap_or(self.table_ord);
        let mut saw_wm_ts = false;
        let mut out = EpochOutputCollector::with_capacity(batches.len());

        for cb in batches {
            let in_schema = cb.batch.payload.schema();
            let in_mask = cb.changed_cols_mask.as_deref();
            let in_key_only = (cb.batch.envelope.flags & frame_flags::KEY_ONLY_DELETES) != 0;
            let mut frame = cb.batch.clone();
            (frame.envelope.pipeline_id, frame.envelope.table_id, frame.envelope.epoch_id) =
                (self.pipeline_id, frame_tid, epoch_id);
            if let Some(ref mut enricher) = self.pre_enricher {
                frame = enricher.enrich_batch(frame)?;
            }
            if let Some(ref wm_cfg) = self.watermark_cfg {
                if let Some((max_ts, ood)) = wm_cfg.extract_batch_max_event_ts(&frame) {
                    (self.max_observed_event_ts, self.last_wm_ood_scaled, saw_wm_ts) =
                        (self.max_observed_event_ts.max(max_ts), ood, true);
                }
            } else {
                self.last_watermark_ts = self.last_watermark_ts.max(frame.envelope.watermark_ts);
            }
            last_schema = Some(frame.payload.schema());

            let surviving_kinds = filter_pre_ring_row_kinds(
                self.preserve_row_meta, cb.row_kinds.as_ref(), &frame,
            );
            let enricher_output_col =
                self.pre_enricher.as_deref().and_then(PreRingBatchEnricher::output_column_name);
            let next_frame = if self.pre_enricher.is_some() || frame.dlq_count() > 0 {
                let default_code = if self.pre_enricher.is_some() {
                    DlqErrorCode::ExternalCalloutDegraded
                } else {
                    DlqErrorCode::MalformedPayload
                };
                let (clean_opt, pre_dlq) =
                    split_pre_ring_dlq(frame, default_code, enricher_output_col)?;
                if let Some((rb, codes, cols)) = pre_dlq {
                    out.push_pre_dlq(rb, codes, cols);
                }
                clean_opt
            } else {
                Some(frame)
            };

            if let Some(clean_frame) = next_frame {
                if self.is_stateful && clean_frame.num_rows() > 0 {
                    self.runtime.state_shards.mark_group_dirty(clean_frame.envelope.vnode_id);
                }
                let clean_ref = (self.preserve_row_meta
                    && surviving_kinds.as_deref().is_some_and(has_mixed_row_kinds))
                .then(|| clean_frame.clone());
                self.runtime.step_frame(clean_frame)?;
                let meta_ctx = StepMetaContext {
                    pipeline_id: self.pipeline_id, table_ord: self.table_ord, epoch_id,
                    preserve_row_meta: self.preserve_row_meta, in_schema: in_schema.as_ref(),
                    in_mask, in_key_only, enricher_output_col, clean_ref: clean_ref.as_ref(),
                    surviving_kinds: surviving_kinds.as_deref(),
                    static_read_cols: &self.partial_mask_read_cols,
                    fail_closed_cols: self.fail_closed_mask_cols.as_ref(),
                };
                let committed = self.runtime.drain_committed_with_weights();
                let dlq = self.runtime.drain_aux_dlq_with_codes();
                out.push_step_outputs(&meta_ctx, committed, dlq)?;
            }
        }

        let barrier_epoch = if self.is_stateful {
            epoch_id
        } else {
            self.runtime.last_sealed_epoch_id().saturating_add(1).max(epoch_id)
        };
        let barrier_schema = last_schema.unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));

        if self.watermark_cfg.is_some() && saw_wm_ts && self.max_observed_event_ts > i64::MIN {
            let candidate_wm = self.max_observed_event_ts.saturating_sub(self.last_wm_ood_scaled);
            if candidate_wm > self.last_watermark_ts {
                self.last_watermark_ts = candidate_wm;
                let mut wm_env = FrameEnvelope::new_control(
                    FrameKind::WatermarkHeartbeat, self.pipeline_id, frame_tid, 0,
                    barrier_epoch, self.last_watermark_ts, 1,
                );
                wm_env.flags |= frame_flags::BROADCAST_VNODE;
                self.runtime.step_frame(DeltaBatch::new_control(wm_env, Arc::clone(&barrier_schema)))?;
                if self.is_stateful {
                    for vid in self.runtime.state_shards.active_vnode_ids() {
                        self.runtime.state_shards.mark_group_dirty(vid);
                    }
                }
            }
        }
        let eff_wm = if self.last_watermark_ts == i64::MIN { 0 } else { self.last_watermark_ts };
        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(
                FrameKind::EpochBarrier, self.pipeline_id, frame_tid, 0, barrier_epoch, eff_wm, 1,
            ),
            barrier_schema,
        );
        self.runtime.step_frame(barrier)?;

        let sealed = self.runtime.sealed_ledgers().last().copied()
            .ok_or_else(|| ConnectorError::Protocol("ring missing sealed EpochIronLedger".into()))?;
        let mut ring_ledger = epoch_ledger_to_sync(&sealed);
        if out.pre_dlq_rows > 0 {
            ring_ledger.source_rows = ring_ledger.source_rows.saturating_add(out.pre_dlq_rows);
            ring_ledger.aux_dlq_rows = ring_ledger.aux_dlq_rows.saturating_add(out.pre_dlq_rows);
        }
        ring_ledger.verify_conservation()?;
        let tail_committed = self.runtime.drain_committed_with_weights();
        let tail_dlq = self.runtime.drain_aux_dlq_with_codes();
        out.push_tail_outputs(self.pipeline_id, self.table_ord, epoch_id, eff_wm, tail_committed, tail_dlq)?;

        let staged_ring = if let Some(ref mut coord) = self.checkpoint_coord {
            Some(coord.stage_epoch(&mut self.runtime, barrier_epoch, Vec::new())?)
        } else {
            let _ = self.runtime.drain_snapshots();
            self.runtime.clear_barrier_meta();
            None
        };

        Ok(TransformedEpoch {
            batches: out.out_batches, ring_ledger,
            dlq_batches: out.dlq_batches, dlq_codes: out.dlq_codes,
            dlq_columns: out.dlq_columns, staged_ring,
        })
    }
}

impl BatchTransformStage for RingTransformStage {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        let out_schema = match &self.schema_probe_fn {
            Some(probe) => probe(&source_spec.schema)?,
            None => Arc::clone(&source_spec.schema),
        };
        let cand = self.output_pk_override.as_deref().unwrap_or(&source_spec.pk_columns);
        let pk_columns = if !cand.is_empty()
            && !has_non_injective_fail_closed_pk(cand, out_schema.as_ref(), self.fail_closed_mask_cols.as_ref())
            && cand.iter().all(|pk| out_schema.column_with_name(pk).is_some())
        { cand.to_vec() } else { Vec::new() };
        Ok(TableSpec::new(source_spec.id.clone(), out_schema, pk_columns))
    }

    fn reconcile_on_startup(&mut self, target_table_epoch: u64) -> Result<(), ConnectorError> {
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

    fn preflight_upgrade_compat(&self) -> Result<(), ConnectorError> {
        if let Some(ref coord) = self.checkpoint_coord {
            coord.preflight_upgrade_compat(&self.runtime)?;
        }
        Ok(())
    }

    fn checkpoint_committed_epoch(&self) -> Result<u64, ConnectorError> {
        let Some(ref coord) = self.checkpoint_coord else { return Ok(0); };
        Ok(coord.load_verified_manifest()?.map_or(0, |m| m.committed_epoch))
    }

    fn current_watermark_ts(&self) -> i64 {
        self.last_watermark_ts.max(self.runtime.watermark_ts())
    }

    fn transform_and_stage_epoch(
        &mut self,
        table: &TableId,
        epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let prev_wm = (self.last_watermark_ts, self.max_observed_event_ts, self.last_wm_ood_scaled);
        self.prev_epoch_wm = prev_wm;
        match self.run_transform_and_stage_epoch(table, epoch_id, batches) {
            Ok(out) => Ok(out),
            Err(err) => {
                self.restore_wm_and_runtime_on_err(prev_wm);
                Err(err)
            }
        }
    }

    fn publish_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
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

    fn abort_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError> {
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

    fn stash_pending_w2_epoch(&mut self, staged: StagedRingEpoch) { self.pending_w2_staged = Some(staged); }

    fn publish_pending_w2_epoch(&mut self) -> Result<(), ConnectorError> {
        if let Some(staged) = self.pending_w2_staged.take() { self.publish_staged_epoch(staged)?; }
        Ok(())
    }

    fn commit_side_effects(&mut self) -> Result<(), ConnectorError> {
        if let Some(ref mut enricher) = self.pre_enricher { let _ = enricher.flush_cache()?; }
        Ok(())
    }

    fn reload_wasm(&mut self) -> Result<Option<u64>, ConnectorError> {
        if let Some(ref mut f) = self.reload_wasm_fn {
            let new_gen = f()?;
            self.wasm_generation = new_gen;
            return Ok(Some(new_gen));
        }
        Ok(None)
    }

    fn wasm_generation(&self) -> u64 { self.wasm_generation }
    fn is_stateful(&self) -> bool { self.is_stateful }
    fn has_persistent_checkpoint(&self) -> bool { self.checkpoint_coord.is_some() }
    fn mirror_stats(&self) -> deltaring_state::CheckpointMirrorStats {
        self.checkpoint_coord.as_ref().map_or_else(Default::default, CheckpointCoordinator::mirror_stats)
    }

    fn register_fail_closed_mask_columns(&mut self, cols: &[String]) -> Result<(), ConnectorError> {
        if cols.is_empty() { return Ok(()); }
        let Some(ref handle) = self.fail_closed_mask_cols else {
            return Err(ConnectorError::PreflightRejected(format!(
                "new_column_policy=mask_default requires an active privacy_mask transform stage for columns {cols:?}"
            )));
        };
        let mut guard = handle.write().unwrap_or_else(|p| p.into_inner());
        for c in cols { guard.insert(c.clone()); }
        Ok(())
    }
}
