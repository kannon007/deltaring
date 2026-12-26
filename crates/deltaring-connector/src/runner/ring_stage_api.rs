//! Transform Stage Trait Contracts (`BatchTransformStage`, `PreRingBatchEnricher`),
//! `TransformedEpoch`, Ledger Composition & Pre-Ring DLQ Splitter (`ring_stage_api`).

#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, RwLock};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema};
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, EpochIronLedger};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::CheckpointMirrorStats;

use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::dlq_store::DlqOriginStage;

/// Output of transforming one table epoch through a [`BatchTransformStage`].
pub struct TransformedEpoch {
    pub batches: Vec<ChangelogBatch>,
    pub ring_ledger: SyncIronLedger,
    pub dlq_batches: Vec<RecordBatch>,
    /// Per-batch per-row DLQ error codes aligned 1:1 with `dlq_batches`.
    pub dlq_codes: Vec<Vec<DlqErrorCode>>,
    /// Per-batch per-row offending column names aligned 1:1 with `dlq_batches`.
    pub dlq_columns: Vec<Vec<Option<String>>>,
    /// Per-batch origin stage aligned 1:1 with `dlq_batches` (`PreTransform` vs `InTransform`).
    pub dlq_stages: Vec<DlqOriginStage>,
    pub staged_ring: Option<StagedRingEpoch>,
}

/// Optional synchronous pre-ring batch enricher (e.g., `P4` HTTP Micro-Batch Callout or
/// offline `L0DeterministicCache` replay) executing strictly OUTSIDE `DeterministicRingRuntime`.
pub trait PreRingBatchEnricher: Send {
    fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError>;

    /// Atomically flushes any recorded L0 callout cache after durable epoch commit.
    fn flush_cache(&mut self) -> Result<bool, ConnectorError> {
        Ok(false)
    }

    /// Output column name attached or replaced in place by this enricher (used both to tag
    /// `ExternalCalloutDegraded` DLQ rows and to force its `changed_cols_mask` bit to `true`).
    fn output_column_name(&self) -> Option<&str> {
        None
    }

    /// Input columns read by this enricher (fail-closed if omitted by a partial-column mask).
    fn input_columns(&self) -> &[String] {
        &[]
    }
}

/// Optional synchronous compute stage plugged between Source/VOQ and Sink lowering.
/// Pure-sync jobs pass `None` to preserve the zero-copy fast path.
pub trait BatchTransformStage: Send {
    /// Returns the output [`TableSpec`] after applying the transform stage to `source_spec`.
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError>;

    /// Reconciles stateful ring checkpoints on startup against `target_table_epoch` from `sync_manifest.json`.
    fn reconcile_on_startup(&mut self, target_table_epoch: u64) -> Result<(), ConnectorError>;

    /// Runs `batches` through the ring, seals `EpochBarrier(epoch_id)`, and stages any stateful snapshot.
    fn transform_and_stage_epoch(
        &mut self,
        table: &TableId,
        epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError>;

    /// Atomically publishes a previously staged ring epoch strictly AFTER `sync_manifest.json` durability.
    fn publish_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError>;

    /// Aborts a staged ring epoch if sink preparation or `sync_manifest.json` save fails BEFORE commit.
    fn abort_staged_epoch(&mut self, staged: StagedRingEpoch) -> Result<(), ConnectorError>;

    /// Stages a no-op ring epoch advance (`epoch_id = committed + 1`) when a passed non-2PC
    /// `InFlightEpochFence` advances `table_epochs[sink_key]` without stepping new ring frames.
    fn stage_noop_epoch_advance(&mut self, _epoch_id: u64) -> Result<Option<StagedRingEpoch>, ConnectorError> {
        Ok(None)
    }

    /// Stashes a 2PC Window-2 staged ring epoch whose sink `commit_epoch` failed without crashing,
    /// so it is published cleanly once `drain_pending_2pc_for_table` completes Window-2.
    fn stash_pending_w2_epoch(&mut self, _staged: StagedRingEpoch) {}

    /// Publishes any previously stashed 2PC Window-2 staged ring epoch after sink commit succeeds.
    fn publish_pending_w2_epoch(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Flushes post-commit side effects (e.g., `<checkpoint_dir>/callout_l0.bin`) strictly AFTER
    /// epoch durability for both stateful AND stateless pipelines.
    fn commit_side_effects(&mut self) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Validates startup upgrade compatibility against any persisted ring manifest without mutating state.
    fn preflight_upgrade_compat(&self) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Returns the persisted ring manifest's committed epoch (`0` if stateless or absent).
    fn checkpoint_committed_epoch(&self) -> Result<u64, ConnectorError> {
        Ok(0)
    }

    /// Returns the stage's current monotonic watermark timestamp (`i64::MIN` if uninitialized).
    fn current_watermark_ts(&self) -> i64 {
        i64::MIN
    }

    /// Triggers `< 5ms` Wasm module hot-swap at an `EpochBarrier` boundary, returning new generation.
    fn reload_wasm(&mut self) -> Result<Option<u64>, ConnectorError> {
        Ok(None)
    }

    fn wasm_generation(&self) -> u64 {
        0
    }

    fn is_stateful(&self) -> bool {
        false
    }

    /// Returns `true` when this stage owns a persistent checkpoint coordinator targeting disk/mirror.
    fn has_persistent_checkpoint(&self) -> bool {
        false
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        CheckpointMirrorStats::default()
    }

    /// Registers undeclared columns for immediate fail-closed masking (`NewColumnPolicy::MaskDefault`).
    fn register_fail_closed_mask_columns(&mut self, cols: &[String]) -> Result<(), ConnectorError> {
        if cols.is_empty() {
            return Ok(());
        }
        Err(ConnectorError::PreflightRejected(format!(
            "new_column_policy=mask_default requires an active privacy_mask transform stage for columns {cols:?}"
        )))
    }
}

/// Algebraically combines ring-stage and sink-stage 5-term Iron Ledgers so `ring_out == sink_in`
/// cancels cleanly without double-counting:
/// `R_in + (ring_synth + sink_synth) == sink_committed + (ring_filt + sink_filt) + (ring_dlq + sink_dlq)`.
pub fn combine_ring_and_sink_ledgers(
    ring: &SyncIronLedger,
    sink: &SyncIronLedger,
) -> Result<SyncIronLedger, ConnectorError> {
    ring.verify_conservation()?;
    sink.verify_conservation()?;
    if ring.sink_committed_rows != sink.source_rows {
        return Err(ConnectorError::Protocol(format!(
            "ring/sink handoff mismatch: ring_out({}) != sink_in({})",
            ring.sink_committed_rows, sink.source_rows
        )));
    }
    let add = |a: u64, b: u64, label: &str| {
        a.checked_add(b)
            .ok_or_else(|| ConnectorError::Protocol(format!("Iron Ledger '{label}' u64 overflow")))
    };
    let combined = SyncIronLedger {
        source_rows: ring.source_rows,
        synthesized_rows: add(ring.synthesized_rows, sink.synthesized_rows, "synthesized_rows")?,
        sink_committed_rows: sink.sink_committed_rows,
        filtered_rows: add(ring.filtered_rows, sink.filtered_rows, "filtered_rows")?,
        aux_dlq_rows: add(ring.aux_dlq_rows, sink.aux_dlq_rows, "aux_dlq_rows")?,
    };
    combined.verify_conservation()?;
    Ok(combined)
}

pub(crate) fn epoch_ledger_to_sync(l: &EpochIronLedger) -> SyncIronLedger {
    SyncIronLedger {
        source_rows: l.source_rows,
        synthesized_rows: l.synthesized_rows,
        sink_committed_rows: l.sink_committed_rows,
        filtered_rows: l.filtered_rows,
        aux_dlq_rows: l.aux_dlq_rows,
    }
}

pub(crate) type PreDlqSplit = (
    Option<DeltaBatch>,
    Option<(RecordBatch, Vec<DlqErrorCode>, Vec<Option<String>>)>,
);

/// Extracts pre-ring DLQ rows (e.g. `DlqErrorCode::ExternalCalloutDegraded`) before handing clean
/// rows to `DeterministicRingRuntime`, preserving exact per-row error codes & column attribution.
pub(crate) fn split_pre_ring_dlq(
    frame: DeltaBatch,
    default_code: DlqErrorCode,
    callout_col: Option<&str>,
) -> Result<PreDlqSplit, ConnectorError> {
    if frame.dlq_count() == 0 {
        return Ok((Some(frame), None));
    }
    let mut entry_map: HashMap<u32, DlqErrorCode> = HashMap::with_capacity(frame.dlq_entries.len());
    for e in &frame.dlq_entries {
        entry_map.entry(e.row_offset).or_insert(e.code);
    }
    let mut codes = Vec::new();
    let mut cols = Vec::new();
    for r in 0..frame.num_rows() {
        if !frame.is_row_valid(r) {
            let code = entry_map.get(&(r as u32)).copied().unwrap_or(default_code);
            let col = if code == DlqErrorCode::ExternalCalloutDegraded {
                callout_col.map(str::to_string)
            } else {
                None
            };
            codes.push(code);
            cols.push(col);
        }
    }
    let mut env = frame.envelope;
    let (clean_rb, clean_z, dlq_rb_opt) = frame.split_for_egress_with_weights()?;
    let clean_frame = if clean_rb.num_rows() > 0 {
        env.row_count = clean_rb.num_rows() as u32;
        env.flags &= !frame_flags::HAS_DLQ_MASK;
        Some(DeltaBatch::try_new(env, clean_rb, None, clean_z)?)
    } else {
        None
    };
    let dlq_bundle = dlq_rb_opt.and_then(|rb| (rb.num_rows() > 0).then_some((rb, codes, cols)));
    Ok((clean_frame, dlq_bundle))
}

/// Returns `true` if any candidate PK column was dynamically registered in `fail_closed_cols`
/// (`NewColumnPolicy::MaskDefault`) and received the non-injective `RedactNull` fallback
/// (anything other than `Utf8View` from `HmacToken` or `Int64` from `HmacInt64`).
pub(crate) fn has_non_injective_fail_closed_pk(
    candidate: &[String],
    out_schema: &Schema,
    fail_closed_cols: Option<&Arc<RwLock<BTreeSet<String>>>>,
) -> bool {
    fail_closed_cols.is_some_and(|h| {
        let g = h.read().unwrap_or_else(|p| p.into_inner());
        candidate.iter().any(|pk| {
            g.contains(pk)
                && out_schema
                    .column_with_name(pk)
                    .is_some_and(|(_, f)| !matches!(f.data_type(), DataType::Utf8View | DataType::Int64))
        })
    })
}
