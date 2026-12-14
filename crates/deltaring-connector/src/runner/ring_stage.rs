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
    CheckpointCoordinator, CheckpointManifest, DeterministicRingRuntime, StagedRingEpoch,
};

use crate::job::config_m2::WatermarkConfig;
use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec};
use crate::runner::checkpoint_gc::AsyncCheckpointReaper;
pub use crate::runner::ring_stage_api::{
    combine_ring_and_sink_ledgers, BatchTransformStage, PreRingBatchEnricher, TransformedEpoch,
};
use crate::runner::ring_stage_api::{epoch_ledger_to_sync, split_pre_ring_dlq};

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
    src_table_ids: BTreeMap<TableId, u32>,
    gc_reaper: Option<Arc<AsyncCheckpointReaper>>,
    fail_closed_mask_cols: Option<Arc<RwLock<BTreeSet<String>>>>,
}

impl RingTransformStage {
    pub fn new(
        pipeline_id: u32,
        table_ord: u32,
        is_stateful: bool,
        runtime: DeterministicRingRuntime,
        checkpoint_coord: Option<CheckpointCoordinator>,
    ) -> Self {
        Self {
            pipeline_id,
            table_ord,
            is_stateful,
            runtime,
            checkpoint_coord: if is_stateful { checkpoint_coord } else { None },
            pre_enricher: None,
            reload_wasm_fn: None,
            schema_probe_fn: None,
            wasm_generation: 0,
            last_watermark_ts: i64::MIN,
            watermark_cfg: None,
            max_observed_event_ts: i64::MIN,
            src_table_ids: BTreeMap::new(),
            gc_reaper: None,
            fail_closed_mask_cols: None,
        }
    }

    pub fn with_pre_enricher(mut self, enricher: Box<dyn PreRingBatchEnricher>) -> Self {
        self.pre_enricher = Some(enricher);
        self
    }

    pub fn with_watermark(mut self, cfg: WatermarkConfig) -> Self {
        self.watermark_cfg = Some(cfg);
        self
    }

    pub fn with_source_table_ids(mut self, ids: BTreeMap<TableId, u32>) -> Self {
        self.src_table_ids = ids;
        self
    }

    pub fn with_gc_reaper(mut self, reaper: Arc<AsyncCheckpointReaper>) -> Self {
        self.gc_reaper = Some(reaper);
        self
    }

    pub fn with_fail_closed_mask_cols(mut self, handle: Arc<RwLock<BTreeSet<String>>>) -> Self {
        self.fail_closed_mask_cols = Some(handle);
        self
    }

    pub fn with_wasm_reload(mut self, initial_gen: u64, reload_fn: WasmReloadFn) -> Self {
        self.wasm_generation = initial_gen;
        self.reload_wasm_fn = Some(reload_fn);
        self
    }

    pub fn with_schema_probe(mut self, probe_fn: SchemaProbeFn) -> Self {
        self.schema_probe_fn = Some(probe_fn);
        self
    }
}

impl BatchTransformStage for RingTransformStage {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        let out_schema = match &self.schema_probe_fn {
            Some(probe) => probe(&source_spec.schema)?,
            None => Arc::clone(&source_spec.schema),
        };
        let pk_columns: Vec<String> = source_spec
            .pk_columns
            .iter()
            .filter(|pk| out_schema.column_with_name(pk).is_some())
            .cloned()
            .collect();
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
        let path = coord.manifest_path();
        if !path.exists() {
            return Ok(0);
        }
        let raw = fs::read(&path)?;
        let manifest: CheckpointManifest = serde_json::from_slice(&raw)
            .map_err(|e| ConnectorError::Protocol(format!("parse ring manifest: {e}")))?;
        manifest.verify_checksum()?;
        Ok(manifest.committed_epoch)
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
        let mut last_schema: Option<SchemaRef> = None;
        let frame_tid = self.src_table_ids.get(table).copied().unwrap_or(self.table_ord);
        let mut wm_ood_scaled = 0i64;
        let mut dlq_batches = Vec::new();
        let mut dlq_codes = Vec::new();
        let mut dlq_columns = Vec::new();
        let mut pre_dlq_rows = 0u64;

        for cb in batches {
            let mut frame = cb.batch.clone();
            frame.envelope.pipeline_id = self.pipeline_id;
            frame.envelope.table_id = frame_tid;
            frame.envelope.epoch_id = epoch_id;
            if let Some(ref mut enricher) = self.pre_enricher {
                frame = enricher.enrich_batch(frame)?;
            }
            if let Some(ref wm_cfg) = self.watermark_cfg {
                if let Some((max_ts, ood)) = wm_cfg.extract_batch_max_event_ts(&frame) {
                    self.max_observed_event_ts = self.max_observed_event_ts.max(max_ts);
                    wm_ood_scaled = ood;
                }
            } else {
                self.last_watermark_ts = self.last_watermark_ts.max(frame.envelope.watermark_ts);
            }
            last_schema = Some(frame.payload.schema());

            let next_frame = if let Some(ref enricher) = self.pre_enricher {
                let col_name = enricher.output_column_name();
                let (clean_opt, pre_dlq) = split_pre_ring_dlq(
                    frame,
                    DlqErrorCode::ExternalCalloutDegraded,
                    col_name,
                )?;
                if let Some((rb, codes, cols)) = pre_dlq {
                    pre_dlq_rows = pre_dlq_rows.saturating_add(rb.num_rows() as u64);
                    dlq_batches.push(rb);
                    dlq_codes.push(codes);
                    dlq_columns.push(cols);
                }
                clean_opt
            } else {
                Some(frame)
            };

            if let Some(clean_frame) = next_frame {
                if self.is_stateful && clean_frame.num_rows() > 0 {
                    self.runtime.state_shards.mark_group_dirty(clean_frame.envelope.vnode_id);
                }
                self.runtime.step_frame(clean_frame)?;
            }
        }

        let barrier_epoch = if self.is_stateful {
            epoch_id
        } else {
            self.runtime.last_sealed_epoch_id().saturating_add(1).max(epoch_id)
        };
        let barrier_schema = last_schema.unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));

        if self.watermark_cfg.is_some() && self.max_observed_event_ts > i64::MIN {
            let candidate_wm = self.max_observed_event_ts.saturating_sub(wm_ood_scaled);
            if candidate_wm > self.last_watermark_ts {
                self.last_watermark_ts = candidate_wm;
                let mut wm_env = FrameEnvelope::new_control(
                    FrameKind::WatermarkHeartbeat,
                    self.pipeline_id,
                    frame_tid,
                    0,
                    barrier_epoch,
                    self.last_watermark_ts,
                    1,
                );
                wm_env.flags |= frame_flags::BROADCAST_VNODE;
                self.runtime.step_frame(DeltaBatch::new_control(wm_env, Arc::clone(&barrier_schema)))?;
            }
        }
        let eff_wm = if self.last_watermark_ts == i64::MIN { 0 } else { self.last_watermark_ts };
        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(
                FrameKind::EpochBarrier,
                self.pipeline_id,
                frame_tid,
                0,
                barrier_epoch,
                eff_wm,
                1,
            ),
            barrier_schema,
        );
        self.runtime.step_frame(barrier)?;

        let sealed = self
            .runtime
            .sealed_ledgers()
            .last()
            .copied()
            .ok_or_else(|| ConnectorError::Protocol("ring missing sealed EpochIronLedger".into()))?;
        let mut ring_ledger = epoch_ledger_to_sync(&sealed);
        if pre_dlq_rows > 0 {
            ring_ledger.source_rows = ring_ledger.source_rows.saturating_add(pre_dlq_rows);
            ring_ledger.aux_dlq_rows = ring_ledger.aux_dlq_rows.saturating_add(pre_dlq_rows);
        }
        ring_ledger.verify_conservation()?;
        let committed_pairs = self.runtime.drain_committed_with_weights();
        for rb in self.runtime.drain_aux_dlq() {
            let n = rb.num_rows();
            dlq_batches.push(rb);
            dlq_codes.push(vec![DlqErrorCode::WasmTrap; n]);
            dlq_columns.push(vec![None; n]);
        }

        let staged_ring = if let Some(ref mut coord) = self.checkpoint_coord {
            Some(coord.stage_epoch(&mut self.runtime, barrier_epoch, Vec::new())?)
        } else {
            let _ = self.runtime.drain_snapshots();
            self.runtime.clear_barrier_meta();
            None
        };

        let mut out_batches = Vec::with_capacity(committed_pairs.len());
        for (rb, z_weights) in committed_pairs {
            let rows = rb.num_rows() as u32;
            let env = FrameEnvelope::new_data(
                self.pipeline_id,
                self.table_ord,
                0,
                epoch_id,
                eff_wm,
                1,
                rows,
            );
            let qb = DeltaBatch::try_new(env, rb, None, z_weights)?;
            out_batches.push(ChangelogBatch::from_deltaring(qb));
        }

        Ok(TransformedEpoch {
            batches: out_batches,
            ring_ledger,
            dlq_batches,
            dlq_codes,
            dlq_columns,
            staged_ring,
        })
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
        match fs::remove_file(&staged.staged_path) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(ConnectorError::Io(e)),
        }
        if let Some(ref mut coord) = self.checkpoint_coord {
            let ring_ep = coord.manifest().committed_epoch;
            let _ = coord.reconcile_staged_on_startup(&mut self.runtime, ring_ep)?;
        }
        Ok(())
    }

    fn commit_side_effects(&mut self) -> Result<(), ConnectorError> {
        if let Some(ref mut enricher) = self.pre_enricher {
            let _ = enricher.flush_cache()?;
        }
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
