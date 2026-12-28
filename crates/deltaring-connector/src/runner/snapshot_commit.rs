//! Split Commit, Parallel Micro-Batch Flushing & Empty-Table Finalization Helpers for
//! `snapshot_runner` (`deltaring-connector::runner::snapshot_commit`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, SinkCapabilities, SplitCursor,
    SplitDesc, SyncPhase, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{PersistedSyncCheckpoint, SyncCheckpointStore};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::pipeline_runner::{
    commit_changelog_epoch_with_hooks, SyncFaultHook, SyncRunReport, SyncRunnerConfig,
};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::split_pool::{AdaptiveChunkController, TokenBucketLimiter};
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::{SourceMetadata, SplitEnumerator, SplitReader};

const MAX_REPORT_DLQ_BATCHES: usize = 16;

#[derive(Default)]
pub(crate) struct PendingParallelBatch {
    pub(crate) cbs: Vec<ChangelogBatch>,
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
    pub(crate) splits: usize,
    pub(crate) split_descs: Vec<SplitDesc>,
    pub(crate) last_cursor: Option<SplitCursor>,
}

/// Computes the exact per-split [`WriteMode`] respecting both durable `overwrite_first` recovery
/// intent (`P0-2`) and [`SinkCapabilities::supports_upsert`] (`P0-1`) so keyed non-upsert sinks
/// (e.g. ClickHouse MergeTree, IcebergRest, BigQuery streaming_insert) never receive `Upsert`.
pub(crate) fn effective_split_write_mode(
    first_split: bool,
    overwrite_first: bool,
    cfg: &SyncRunnerConfig,
    sink_spec: &TableSpec,
    sink_caps: SinkCapabilities,
) -> WriteMode {
    if first_split && overwrite_first && cfg.write_mode == WriteMode::Append {
        return WriteMode::OverwriteTable;
    }
    match &cfg.write_mode {
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) if first_split => {
            cfg.write_mode.clone()
        }
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) => {
            if !sink_spec.pk_columns.is_empty() && sink_caps.supports_upsert {
                WriteMode::Upsert
            } else {
                WriteMode::Append
            }
        }
        WriteMode::Append if overwrite_first => {
            if !sink_spec.pk_columns.is_empty() && sink_caps.supports_upsert {
                WriteMode::Upsert
            } else {
                WriteMode::Append
            }
        }
        other => other.clone(),
    }
}

pub(crate) fn append_report_dlq(report: &mut SyncRunReport, dlqs: Vec<arrow_array::RecordBatch>) {
    let room = MAX_REPORT_DLQ_BATCHES.saturating_sub(report.dlq_batches.len());
    if room > 0 {
        report.dlq_batches.extend(dlqs.into_iter().take(room));
    }
}

pub(crate) fn split_progress_committed_cursor(
    cfg: &SyncRunnerConfig,
    inc_cur: &Option<OpaqueCursor>,
) -> Option<OpaqueCursor> {
    match cfg.read_mode {
        ReadMode::IncrementalBatch => inc_cur.clone(),
        ReadMode::SnapshotThenCdc => cfg.low_fence.clone(),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_parallel_batch<K, C>(
    pending: &mut PendingParallelBatch,
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    cfg: &SyncRunnerConfig,
    high_fence: &Option<OpaqueCursor>,
    last_non_exhausted_cur: &Option<OpaqueCursor>,
    first_split: &mut bool,
    overwrite_first: bool,
    transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&mut TableFingerprintSession>,
    report: &mut SyncRunReport,
) -> Result<(), ConnectorError>
where
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    if pending.splits == 0 {
        return Ok(());
    }
    let cbs = std::mem::take(&mut pending.cbs);
    let splits = std::mem::replace(&mut pending.splits, 0);
    pending.rows = 0;
    pending.bytes = 0;
    let inflight_splits = std::mem::take(&mut pending.split_descs);
    let sink_caps = TransactionalTableSink::capabilities(sink);
    let mode = effective_split_write_mode(*first_split, overwrite_first, cfg, sink_spec, sink_caps);
    let prog = TableSyncProgress {
        phase: SyncPhase::EnumeratingSplits,
        split_cursor: pending.last_cursor.take(),
        inflight_splits,
        high_fence: high_fence.clone(),
        committed_cursor: split_progress_committed_cursor(cfg, last_non_exhausted_cur),
    };
    let (_, dlqs) = commit_changelog_epoch_with_hooks(
        &cbs, sink_spec, sink, ckpt, ckpt_store, mode, prog, cfg, transform, fingerprint,
    )?;
    append_report_dlq(report, dlqs);
    report.epochs_committed += 1;
    report.splits_committed += splits;
    report.iron_ledger = ckpt.iron_ledger.clone();
    *first_split = false;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_snapshot_table<K, C>(
    tbl_key: &str,
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    cfg: &SyncRunnerConfig,
    split_cur: Option<SplitCursor>,
    high_fence: Option<OpaqueCursor>,
    inc_high_water: Option<OpaqueCursor>,
    last_non_exhausted_cur: Option<OpaqueCursor>,
    resume_cur: Option<OpaqueCursor>,
    first_split: bool,
    overwrite_first: bool,
    transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&mut TableFingerprintSession>,
    mut report: SyncRunReport,
) -> Result<(SyncRunReport, bool), ConnectorError>
where
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let final_committed_cursor = if cfg.read_mode == ReadMode::IncrementalBatch {
        inc_high_water.or(last_non_exhausted_cur)
    } else {
        resume_cur
    };
    let has_overlap = cfg.read_mode == ReadMode::SnapshotThenCdc
        && cfg.low_fence.is_some()
        && (high_fence.is_none() || cfg.low_fence != high_fence);
    let final_prog = TableSyncProgress {
        phase: if has_overlap { SyncPhase::CatchingUpToFence } else { SyncPhase::LiveStreaming },
        split_cursor: split_cur,
        inflight_splits: Vec::new(),
        high_fence,
        committed_cursor: final_committed_cursor,
    };
    let empty_overwrite_mode = if first_split {
        if matches!(cfg.write_mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            Some(cfg.write_mode.clone())
        } else if overwrite_first && cfg.write_mode == WriteMode::Append {
            Some(WriteMode::OverwriteTable)
        } else {
            None
        }
    } else {
        None
    };
    if let Some(ov_mode) = empty_overwrite_mode {
        let _ = commit_changelog_epoch_with_hooks(
            &[], sink_spec, sink, ckpt, ckpt_store, ov_mode, final_prog, cfg, transform, fingerprint,
        )?;
        report.epochs_committed += 1;
    } else {
        ckpt.state.overwrite_first_split_tables.remove(tbl_key);
        ckpt.state.table_progress.insert(tbl_key.to_string(), final_prog);
        ckpt_store.save(ckpt)?;
    }
    report.iron_ledger = ckpt.iron_ledger.clone();
    Ok((report, false))
}

/// Replays any persisted single- or multi-split [`crate::model::InFlightEpochFence`] verbatim into
/// ONE single fenced epoch with the exact same `epoch_id`, `txn_label`, `split_descs`, and `split_cursor`.
/// Returns `Ok(true)` if interrupted by `stop_flag` before committing the fenced epoch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn replay_fenced_splits_if_any<S, K, C>(
    source: &mut S,
    src_spec: &TableSpec,
    sink_spec: &TableSpec,
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
    cfg: &SyncRunnerConfig,
    high_fence: &Option<OpaqueCursor>,
    last_non_exhausted_cur: &mut Option<OpaqueCursor>,
    split_cur: &mut Option<SplitCursor>,
    first_split: &mut bool,
    overwrite_first: bool,
    splits_this_run: &mut usize,
    adaptive: &mut AdaptiveChunkController,
    limiter: &TokenBucketLimiter,
    stop_flag: Option<&AtomicBool>,
    transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&mut TableFingerprintSession>,
    report: &mut SyncRunReport,
) -> Result<bool, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let Some((fenced_splits, fenced_cur)) = ckpt.inflight_fence_for(sink.table_id()).and_then(|f| {
        let splits = f.fenced_splits();
        let cur = f.split_cursor.clone()?;
        (!splits.is_empty()).then_some((splits, cur))
    }) else {
        return Ok(false);
    };
    if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
        report.iron_ledger = ckpt.iron_ledger.clone();
        return Ok(true);
    }
    if let SyncFaultHook::CrashAfterSplits(limit) = cfg.fault_hook {
        if *splits_this_run >= limit {
            return Err(ConnectorError::Transport(format!("injected fault: CrashAfterSplits({limit})")));
        }
    }
    if cfg.read_mode == ReadMode::IncrementalBatch {
        if let Some(hw) = source.extract_incremental_resume_cursor(&fenced_cur) {
            *last_non_exhausted_cur = Some(hw);
        }
    }
    let mut cbs = Vec::new();
    for split_desc in &fenced_splits {
        let t0 = Instant::now();
        let raw_qbs: Vec<DeltaBatch> = source
            .read_split(src_spec, split_desc)?
            .collect::<Result<Vec<_>, _>>()?;
        adaptive.observe_split_latency_ms(t0.elapsed().as_millis() as u64);
        let rows: u64 = raw_qbs.iter().map(|b| b.num_rows() as u64).sum();
        let bytes: u64 = raw_qbs.iter().map(|b| b.payload.get_array_memory_size() as u64).sum();
        if limiter.acquire(rows, bytes, stop_flag) {
            report.iron_ledger = ckpt.iron_ledger.clone();
            return Ok(true);
        }
        cbs.extend(raw_qbs.into_iter().map(ChangelogBatch::from_deltaring));
    }
    let sink_caps = TransactionalTableSink::capabilities(sink);
    let mode = effective_split_write_mode(*first_split, overwrite_first, cfg, sink_spec, sink_caps);
    let split_count = fenced_splits.len();
    let prog = TableSyncProgress {
        phase: SyncPhase::EnumeratingSplits,
        split_cursor: Some(fenced_cur.clone()),
        inflight_splits: fenced_splits,
        high_fence: high_fence.clone(),
        committed_cursor: split_progress_committed_cursor(cfg, last_non_exhausted_cur),
    };
    let (_, dlqs) = commit_changelog_epoch_with_hooks(
        &cbs, sink_spec, sink, ckpt, ckpt_store, mode, prog, cfg, transform, fingerprint,
    )?;
    append_report_dlq(report, dlqs);
    report.epochs_committed += 1;
    report.splits_committed += split_count;
    report.iron_ledger = ckpt.iron_ledger.clone();
    *split_cur = Some(fenced_cur);
    *first_split = false;
    *splits_this_run += split_count;
    Ok(false)
}
