//! Per-Table Parallelizable Prepare Phase (`deltaring-connector::runner::pipeline_prepare`).
//!
//! Executes stages 3..=6 strictly on table-owned state (`stage`, `fp_session`, `sink`) with ZERO
//! access to shared `PersistedSyncCheckpoint` or `SyncCheckpointStore`:
//! 3. Ring compute (`transform_and_stage_epoch`)
//! 4. Lowering & payload hash (`prepare_epoch_bundle`)
//! 5. C1 fingerprint staging (`stage_epoch_upsert_delete`)
//! 6. Sink `begin_epoch` + encode/write dispatch + `prepare_epoch`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::Instant;

use arrow_array::RecordBatch;
use deltaring_core::DlqErrorCode;
use deltaring_ring::StagedRingEpoch;

use crate::lowering::LoweringPath;
use crate::model::{
    deterministic_txn_label_attempt, ChangelogBatch, CommitGuarantee, ConnectorError,
    InFlightEpochFence, ReadMode, TableId, TableSpec, WriteMode,
};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::coercion::has_overflow_or_doc_column;
use crate::runner::crash_recovery::{abort_and_chain, chain_err};
use crate::runner::dlq_store::{DlqOriginStage, StructuredDlqBatch};
use crate::runner::epoch_writer::{
    dispatch_lowered_to_sink, prepare_epoch_bundle, PreparedEpochPlan,
};
use crate::runner::fingerprint_check::KeyedFingerprintDispatch;
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::partial_fold::dispatch_folded_partial;
use crate::runner::pipeline_runner::{SyncFaultHook, SyncRunnerConfig};
use crate::runner::ring_stage::{combine_ring_and_sink_ledgers, BatchTransformStage};
use crate::runner::stage_timing::StageTimingMicros;
use crate::sink_api::{PreparedToken, TransactionalTableSink};

/// Read-only snapshot of checkpoint context required to prepare one table epoch without holding
/// `&mut PersistedSyncCheckpoint` or `&mut SyncCheckpointStore`.
#[derive(Clone, Debug)]
pub(crate) struct PrepareEpochInputs {
    pub(crate) tbl_key: String,
    pub(crate) eff_ord: u32,
    pub(crate) epoch_id: u64,
    pub(crate) prior_fence: Option<InFlightEpochFence>,
    pub(crate) prev_checksums: BTreeMap<String, i128>,
    pub(crate) effective_mode: WriteMode,
    pub(crate) in_overlap_catchup: bool,
    pub(crate) src_cursor_str: Option<String>,
    pub(crate) cfg: SyncRunnerConfig,
}

/// Output of the per-table prepare phase awaiting serial commit & manifest durability.
pub(crate) struct PreparedTableEpoch {
    pub(crate) tbl_key: String,
    pub(crate) eff_ord: u32,
    pub(crate) epoch_id: u64,
    pub(crate) active_label: String,
    pub(crate) next_attempt: u32,
    pub(crate) payload_hash: u64,
    pub(crate) token: PreparedToken,
    pub(crate) is_2pc: bool,
    pub(crate) epoch_ledger: SyncIronLedger,
    pub(crate) preview_checksums: BTreeMap<String, i128>,
    pub(crate) replace_checksums: bool,
    pub(crate) invalidate_fingerprint: bool,
    pub(crate) dlq_batches: Vec<RecordBatch>,
    pub(crate) structured_dlq: Vec<StructuredDlqBatch>,
    pub(crate) staged_ring: Option<StagedRingEpoch>,
    pub(crate) timing: StageTimingMicros,
}

/// Applies staged numeric checksum updates/removals atomically onto a checkpoint map.
pub(crate) fn apply_epoch_checksums(
    table_numeric_checksums: &mut BTreeMap<String, BTreeMap<String, i128>>,
    prep: &mut PreparedTableEpoch,
) {
    if prep.invalidate_fingerprint {
        table_numeric_checksums.remove(&prep.tbl_key);
    } else if !prep.preview_checksums.is_empty() {
        table_numeric_checksums
            .insert(prep.tbl_key.clone(), std::mem::take(&mut prep.preview_checksums));
    } else if prep.replace_checksums {
        table_numeric_checksums.remove(&prep.tbl_key);
    }
}

/// Aborts any staged fingerprint & ring state cleanly when an error occurs before commit.
pub(crate) fn abort_staged_state(
    err: ConnectorError,
    fp_session: Option<&mut TableFingerprintSession>,
    stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    staged_ring: &mut Option<StagedRingEpoch>,
) -> ConnectorError {
    if let Some(fp) = fp_session {
        fp.abort_staged();
    }
    if let (Some(s), Some(sr)) = (stage, staged_ring.take()) {
        if let Err(ab_err) = s.abort_staged_epoch(sr) {
            return chain_err(err, "and abort_staged_epoch failed", ab_err);
        }
    }
    err
}

/// Executes per-table stages 3..=6 (Ring compute, lowering, fingerprint staging, sink prepare)
/// and records exact microsecond timings for each stage.
pub(crate) fn prepare_table_epoch<K: TransactionalTableSink + ?Sized>(
    batches: &[ChangelogBatch],
    sink_spec: &TableSpec,
    sink: &mut K,
    inputs: PrepareEpochInputs,
    mut stage: Option<&mut (dyn BatchTransformStage + 'static)>,
    mut fp_session: Option<&mut TableFingerprintSession>,
) -> Result<PreparedTableEpoch, ConnectorError> {
    let mut timing = StageTimingMicros::default();
    let sink_caps = TransactionalTableSink::capabilities(sink);
    let can_partial = sink_caps.supports_partial_column_update
        && !sink_caps.accepts_ordered_op_stream
        && !sink_spec.pk_columns.is_empty()
        && inputs.effective_mode == WriteMode::Upsert;

    let mut dlq_batches = Vec::new();
    let mut structured_dlq = Vec::new();
    let mut ring_ledger_opt: Option<SyncIronLedger> = None;
    let mut staged_ring = None;
    let transformed_storage: Vec<ChangelogBatch>;

    let has_transform_stage = stage.is_some();
    // Stage 3: Ring compute & staged snapshot.
    let eff_batches: &[ChangelogBatch] = if let Some(s) = stage.as_deref_mut() {
        let t0 = Instant::now();
        let tr_tid: &TableId = inputs
            .cfg
            .source_table_id
            .as_ref()
            .unwrap_or_else(|| sink.table_id());
        let tr = s.transform_and_stage_epoch(tr_tid, inputs.epoch_id, batches)?;
        timing.ring_compute_us = t0.elapsed().as_micros() as u64;
        for (bi, db) in tr.dlq_batches.iter().enumerate() {
            let nr = db.num_rows();
            if nr > 0 {
                let row_codes = tr
                    .dlq_codes
                    .get(bi)
                    .filter(|v| v.len() == nr)
                    .cloned()
                    .unwrap_or_else(|| vec![DlqErrorCode::WasmTrap; nr]);
                let row_columns = tr
                    .dlq_columns
                    .get(bi)
                    .filter(|v| v.len() == nr)
                    .cloned()
                    .unwrap_or_else(|| vec![None; nr]);
                structured_dlq.push(StructuredDlqBatch {
                    table_name: sink.table_id().qualified_name(),
                    source_cursor: inputs.src_cursor_str.clone(),
                    ts_unix_ms: 0,
                    rows: db.clone(),
                    row_codes,
                    row_columns,
                    dlq_stage: Some(
                        tr.dlq_stages.get(bi).copied().unwrap_or(DlqOriginStage::InTransform),
                    ),
                });
            }
        }
        dlq_batches.extend(tr.dlq_batches);
        ring_ledger_opt = Some(tr.ring_ledger);
        staged_ring = tr.staged_ring;
        transformed_storage = tr.batches;
        &transformed_storage
    } else {
        batches
    };

    macro_rules! abort_on_err {
        ($expr:expr) => {
            match $expr {
                Ok(v) => v,
                Err(e) => {
                    return Err(abort_staged_state(
                        e,
                        fp_session.as_deref_mut(),
                        stage.as_deref_mut(),
                        &mut staged_ring,
                    ));
                }
            }
        };
    }

    // Stage 4: Lowering, coercion & payload hash.
    let t_low = Instant::now();
    let has_omitted_partial = eff_batches.iter().any(|b| {
        b.batch.num_rows() > 0 && b.changed_cols_mask.as_deref().is_some_and(|m| m.iter().any(|&bit| !bit))
    });
    let has_partial_mask = eff_batches.iter().any(|b| b.batch.num_rows() > 0 && b.changed_cols_mask.is_some());
    let has_overflow_col = has_overflow_or_doc_column(sink_spec.schema.as_ref(), sink_caps.case_sensitive_identifiers);
    if has_omitted_partial && !can_partial {
        abort_on_err!(Err(ConnectorError::PreflightRejected(format!(
            "table '{}': partial-column CDC update omits unchanged columns (changed_cols_mask has false bits) \
             while sink/mode cannot execute partial-column updates; enable full row image or partial-update Upsert",
            sink.table_id()
        ))));
    }
    if has_overflow_col && has_partial_mask && !can_partial {
        abort_on_err!(Err(ConnectorError::PreflightRejected(format!(
            "table '{}': partial-column update containing overflow/'_doc' column requires supports_partial_column_update with WriteMode::Upsert",
            sink.table_id()
        ))));
    }
    let any_partial = can_partial && has_partial_mask;
    let bundle = abort_on_err!(prepare_epoch_bundle(
        eff_batches, sink_spec, sink.table_id(), inputs.src_cursor_str,
        &inputs.effective_mode, sink_caps, any_partial, has_transform_stage,
    ));
    timing.lowering_us = t_low.elapsed().as_micros() as u64;

    dlq_batches.extend(bundle.raw_dlq);
    structured_dlq.extend(bundle.structured_dlq);
    let (plan, payload_hash, sink_ledger) = (bundle.plan, bundle.payload_hash, bundle.sink_ledger);

    let epoch_ledger = match ring_ledger_opt {
        Some(ref rl) => abort_on_err!(combine_ring_and_sink_ledgers(rl, &sink_ledger)),
        None => sink_ledger,
    };

    // Stage 5: C1 fingerprint staging & numeric column checksums.
    let mut replace_checksums = inputs.effective_mode == WriteMode::OverwriteTable;
    let mut invalidate_fingerprint = has_omitted_partial
        || (has_overflow_col && has_partial_mask)
        || matches!(&plan, PreparedEpochPlan::Partial(f) if f.upserts.iter().any(|(_, m)| m.iter().any(|&b| !b)));
    let mut preview_checksums = if invalidate_fingerprint || replace_checksums {
        BTreeMap::new()
    } else {
        inputs.prev_checksums
    };
    if !invalidate_fingerprint {
        if let Some(fp) = fp_session.as_deref_mut() {
            if !fp.is_enabled() {
                preview_checksums.clear();
            } else {
                let t_fp = Instant::now();
                let is_overwrite = inputs.effective_mode == WriteMode::OverwriteTable;
                let has_valid_rows =
                    bundle.aligned_batches.iter().any(|qb| qb.num_rows() > qb.dlq_count());
                let had_prior = inputs.epoch_id > 1 || fp.has_prior_rows();
                let inc_upsert_rerun = inputs.cfg.read_mode == ReadMode::IncrementalBatch
                    && inputs.effective_mode == WriteMode::Upsert
                    && has_valid_rows
                    && had_prior;
                let cdc_untagged_upsert = inputs.cfg.read_mode == ReadMode::CdcOnly
                    && inputs.effective_mode == WriteMode::Upsert
                    && !fp.emits_full_before_image()
                    && has_valid_rows
                    && had_prior
                    && eff_batches
                        .iter()
                        .any(|cb| cb.row_kinds.is_none() && cb.batch.num_rows() > cb.batch.dlq_count());
                let overlap_catchup = inputs.in_overlap_catchup && !is_overwrite && has_valid_rows;
                let mut up_refs: Vec<&RecordBatch> = Vec::new();
                let mut del_refs: Vec<&RecordBatch> = Vec::new();
                let mut is_ordered_op = false;
                match &plan {
                    PreparedEpochPlan::Lowered(l) => {
                        is_ordered_op = l.path == Some(LoweringPath::OrderedOpStream);
                        if let Some(ref u) = l.upsert_batch { up_refs.push(u); }
                        up_refs.extend(l.append_batches.iter());
                        if let Some(ref d) = l.delete_key_batch { del_refs.push(d); }
                    }
                    PreparedEpochPlan::Partial(f) => {
                        for (u, _) in &f.upserts { up_refs.push(u); }
                        if let Some(ref d) = f.delete_keys { del_refs.push(d); }
                    }
                }
                let dispatch = if !fp.is_key_tracked() {
                    KeyedFingerprintDispatch::StatelessFallback
                } else if is_ordered_op {
                    KeyedFingerprintDispatch::OrderedOpStream
                } else {
                    KeyedFingerprintDispatch::CompactedOps
                };
                let force_stateless_invalidate = dispatch == KeyedFingerprintDispatch::StatelessFallback
                    && (inc_upsert_rerun || cdc_untagged_upsert || overlap_catchup);
                if is_overwrite {
                    fp.begin_overwrite_epoch();
                }
                let zrefs: Vec<&_> = bundle.aligned_batches.iter().collect();
                let rk_refs: Vec<Option<&[u8]>> =
                    eff_batches.iter().map(|cb| cb.row_kinds.as_deref()).collect();
                let outcome = abort_on_err!(fp.stage_epoch_upsert_delete_checked(
                    inputs.epoch_id,
                    &up_refs,
                    &del_refs,
                    &zrefs,
                    &rk_refs,
                    &mut preview_checksums,
                    force_stateless_invalidate,
                    dispatch,
                ));
                if outcome.invalidate_session {
                    fp.abort_staged();
                    invalidate_fingerprint = true;
                    preview_checksums.clear();
                } else if outcome.invalidate_checksums {
                    replace_checksums = true;
                    preview_checksums.clear();
                }
                timing.fingerprint_us = t_fp.elapsed().as_micros() as u64;
            }
        }
    }

    let next_attempt = if inputs
        .prior_fence
        .as_ref()
        .is_some_and(|f| f.payload_hash != payload_hash)
        && sink_caps.commit_guarantee == CommitGuarantee::IdempotentReplay
        && inputs.effective_mode == WriteMode::Upsert
    {
        inputs.prior_fence.as_ref().map_or(1, |f| f.attempt.saturating_add(1))
    } else {
        inputs.prior_fence.as_ref().map_or(0, |f| f.attempt)
    };
    let active_label = deterministic_txn_label_attempt(
        inputs.cfg.pipeline_id,
        inputs.eff_ord,
        inputs.epoch_id,
        next_attempt,
    );

    // Stage 6: Sink begin + encode/write dispatch + prepare.
    let t_prep = Instant::now();
    abort_on_err!(sink.begin_epoch(
        &active_label,
        inputs.epoch_id,
        inputs.effective_mode.clone(),
    ));
    let dispatch_res = match &plan {
        PreparedEpochPlan::Lowered(lowered) => dispatch_lowered_to_sink(
            sink,
            lowered,
            sink_spec,
            &inputs.effective_mode,
            inputs.epoch_id,
        ),
        PreparedEpochPlan::Partial(folded) => dispatch_folded_partial(sink, folded),
    };
    if let Err(e) = dispatch_res {
        let chained = abort_and_chain(sink, &active_label, None, e);
        abort_on_err!(Err(chained));
    }
    let token = abort_on_err!(sink.prepare_epoch(&active_label, inputs.epoch_id));
    timing.sink_prepare_us = t_prep.elapsed().as_micros() as u64;

    let is_2pc = sink_caps.commit_guarantee == CommitGuarantee::TwoPhase;
    if inputs.cfg.fault_hook == SyncFaultHook::CrashAfterPrepareBeforeManifest {
        let fault =
            ConnectorError::Transport("injected fault: CrashAfterPrepareBeforeManifest".into());
        let final_err = if !is_2pc {
            abort_and_chain(sink, &active_label, Some(&token), fault)
        } else {
            fault
        };
        abort_on_err!(Err(final_err));
    }

    Ok(PreparedTableEpoch {
        tbl_key: inputs.tbl_key,
        eff_ord: inputs.eff_ord,
        epoch_id: inputs.epoch_id,
        active_label,
        next_attempt,
        payload_hash,
        token,
        is_2pc,
        epoch_ledger,
        preview_checksums,
        replace_checksums,
        invalidate_fingerprint,
        dlq_batches,
        structured_dlq,
        staged_ring,
        timing,
    })
}
