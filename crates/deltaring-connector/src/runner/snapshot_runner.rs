//! Resumable Snapshot Backfill & Netflix DBLog Chunk-Window Reconciliation
//! (`deltaring-connector::runner::snapshot_runner`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, CommitGuarantee, ConnectorError, OpaqueCursor, ReadMode, SplitCursor,
    SplitDesc, SyncPhase, TableId, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
pub use crate::runner::crash_recovery::reconcile_split_with_dblog_window;
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_stream_init::reject_stateful_fresh_rescan;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch_with_hooks, recover_table_crash_window,
    SyncFaultHook, SyncRunReport, SyncRunnerConfig,
};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::split_pool::{
    run_parallel_split_pool, AdaptiveChunkController, TokenBucketLimiter,
};
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

const PARALLEL_MICRO_BATCH_ROWS: usize = 262_144;
const PARALLEL_MICRO_BATCH_BYTES: usize = 32 * 1024 * 1024;
const MAX_REPORT_DLQ_BATCHES: usize = 16;

#[derive(Default)]
struct PendingParallelBatch {
    cbs: Vec<ChangelogBatch>,
    rows: usize,
    bytes: usize,
    splits: usize,
    single_split_desc: Option<SplitDesc>,
    last_cursor: Option<SplitCursor>,
}

/// Optional hooks for single-job batch/backfill execution (`transform`, `fingerprint`,
/// parallel split workers, rate limiting, graceful stop, fresh re-run).
pub struct SnapshotRunOptions<'a> {
    pub transform: Option<&'a mut (dyn BatchTransformStage + 'static)>,
    pub fingerprint: Option<&'a mut TableFingerprintSession>,
    pub stop_flag: Option<&'a AtomicBool>,
    pub fresh_full_snapshot_if_completed: bool,
    pub parallel_workers: Vec<Box<dyn ManagedBatchSource>>,
    pub limiter: Option<Arc<TokenBucketLimiter>>,
    pub min_split_target_rows: usize,
    pub split_target_latency_ms: u64,
    pub max_reorder_bytes: usize,
}

impl Default for SnapshotRunOptions<'_> {
    fn default() -> Self {
        Self {
            transform: None, fingerprint: None, stop_flag: None,
            fresh_full_snapshot_if_completed: false, parallel_workers: Vec::new(),
            limiter: None, min_split_target_rows: 256, split_target_latency_ms: 2_000,
            max_reorder_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Runs resumable full/incremental snapshot synchronization from `source` to `sink`.
pub fn run_table_snapshot_sync<S, K, C>(
    source: &mut S, source_table: &TableId, sink: &mut K, ckpt_store: &mut C,
    high_fence: Option<OpaqueCursor>, cfg: &SyncRunnerConfig,
) -> Result<SyncRunReport, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let (report, _) = run_table_snapshot_sync_with_options(
        source, source_table, sink, ckpt_store, high_fence, cfg, SnapshotRunOptions::default(),
    )?;
    Ok(report)
}

/// Extended snapshot/incremental batch sync supporting optional [`BatchTransformStage`],
/// graceful stop checks between splits, and `FullSnapshot`/`IncrementalBatch` cycle semantics.
pub fn run_table_snapshot_sync_with_options<
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
>(
    source: &mut S, source_table: &TableId, sink: &mut K, ckpt_store: &mut C,
    high_fence: Option<OpaqueCursor>, cfg: &SyncRunnerConfig, mut opts: SnapshotRunOptions<'_>,
) -> Result<(SyncRunReport, bool), ConnectorError> {
    let (mut ckpt, recovered, aborted) =
        recover_table_crash_window(sink, ckpt_store, cfg.pipeline_id, cfg.table_ord)?;
    let tbl_key = sink.table_id().canonical_key();
    let cur_table_epoch = ckpt.table_epochs.get(&tbl_key).copied().unwrap_or(0);
    let existing_prog = ckpt.state.table_progress.get(&tbl_key).cloned();
    let prev_completed = existing_prog.as_ref().is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming));
    let fresh_rescan = cfg.read_mode != ReadMode::IncrementalBatch
        && ((prev_completed && opts.fresh_full_snapshot_if_completed)
            || (!prev_completed
                && existing_prog.as_ref().and_then(|p| p.split_cursor.as_ref()).is_none()
                && ckpt.inflight_fence_for(sink.table_id()).and_then(|f| f.split_cursor.as_ref()).is_none()));
    if fresh_rescan { reject_stateful_fresh_rescan("fresh full snapshot", source_table, opts.transform.as_deref(), cur_table_epoch)?; }
    if let Some(stage) = opts.transform.as_deref_mut() { stage.reconcile_on_startup(cur_table_epoch)?; }

    let src_spec = source.table_spec(source_table)?;
    if cfg.read_mode == ReadMode::IncrementalBatch
        && src_spec.pk_columns.is_empty()
        && source.incremental_high_water(source_table)?.is_none()
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "IncrementalBatch on keyless RDBMS table '{}' requires a primary key or snapshot lineage",
            src_spec.id
        )));
    }
    let effective_src_spec = match opts.transform.as_deref_mut() {
        Some(stage) => stage.output_table_spec(&src_spec)?,
        None => src_spec.clone(),
    };
    if cfg.read_mode == ReadMode::SnapshotThenCdc
        && (src_spec.pk_columns.is_empty()
            || effective_src_spec.pk_columns.is_empty()
            || cfg.write_mode == WriteMode::Append
            || opts.transform.as_deref().is_some_and(BatchTransformStage::is_stateful))
        && cfg.low_fence.is_some()
        && (high_fence.is_none() || cfg.low_fence != high_fence)
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "live SnapshotThenCdc on '{}' with overlap (low_fence != high_fence) and non-keyed/Append/stateful mode requires exported snapshot",
            src_spec.id,
        )));
    }
    let src_caps = SourceMetadata::table_capabilities(source, source_table)?;
    if let Some(fp) = opts.fingerprint.as_deref_mut() { fp.set_emits_full_before_image(src_caps.emits_full_before_image); }
    let (sink_spec, evolved) = align_sink_table_schema(src_caps, &effective_src_spec, sink, cfg)?;
    let mut report = SyncRunReport {
        recovered_pending_commits: recovered, aborted_orphan_2pc: aborted,
        schema_evolutions: usize::from(evolved), iron_ledger: ckpt.iron_ledger.clone(), ..Default::default()
    };

    if prev_completed && cfg.read_mode == ReadMode::SnapshotThenCdc { return Ok((report, false)); }

    let mut inc_high_water: Option<OpaqueCursor> = None;
    let (mut split_cur, mut first_split, mut splits_this_run) = if cfg.read_mode == ReadMode::IncrementalBatch {
        let since = existing_prog.as_ref().and_then(|p| p.committed_cursor.as_ref());
        source.configure_incremental_from(source_table, since)?;
        inc_high_water = source.incremental_high_water(source_table)?;
        let initial_cur = if prev_completed {
            if inc_high_water.is_some() { None }
            else { since.filter(|c| !c.is_monotonic()).map(|c| SplitCursor(c.raw_bytes().to_vec())) }
        } else {
            existing_prog.as_ref().and_then(|p| p.split_cursor.clone())
        };
        (initial_cur, existing_prog.is_none(), 0usize)
    } else if prev_completed && opts.fresh_full_snapshot_if_completed {
        if let Some(fp) = opts.fingerprint.as_deref_mut() { fp.reset_for_fresh_snapshot()?; }
        if ckpt.table_numeric_checksums.remove(&tbl_key).is_some() { ckpt_store.save(&ckpt)?; }
        (None, true, 0usize)
    } else if prev_completed {
        return Ok((report, false));
    } else {
        let prior_split = existing_prog.as_ref().and_then(|p| p.split_cursor.clone());
        let is_first = prior_split.is_none();
        (prior_split, is_first, 0usize)
    };
    let mut last_non_exhausted_cur = existing_prog.as_ref().and_then(|p| p.committed_cursor.clone());
    let resume_cur = cfg.low_fence.clone().or_else(|| high_fence.clone());
    let mut adaptive = AdaptiveChunkController::new(opts.min_split_target_rows, cfg.split_target_rows, opts.split_target_latency_ms);
    let limiter = opts.limiter.unwrap_or_else(|| Arc::new(TokenBucketLimiter::new(None, None)));

    let use_parallel = opts.parallel_workers.len() > 1
        && cfg.fault_hook == SyncFaultHook::None
        && !src_spec.pk_columns.is_empty()
        && !(cfg.read_mode == ReadMode::SnapshotThenCdc
            && !source.table_capabilities(source_table)?.supports_exported_snapshot
            && (cfg.write_mode == WriteMode::Append
                || opts.transform.as_deref().is_some_and(BatchTransformStage::is_stateful)));

    if use_parallel {
        let fenced_first = ckpt
            .inflight_fence_for(sink.table_id())
            .and_then(|f| Some((f.split_desc.clone()?, f.split_cursor.clone()?)));
        let is_2pc = TransactionalTableSink::capabilities(sink).commit_guarantee == CommitGuarantee::TwoPhase;
        let allow_micro_batch = is_2pc
            && matches!(cfg.write_mode, WriteMode::Append | WriteMode::Upsert | WriteMode::OverwriteTable);
        let mut pending = PendingParallelBatch::default();
        let (final_cur, was_interrupted) = run_parallel_split_pool(
            source, opts.parallel_workers, &src_spec, split_cur.clone(), fenced_first,
            &mut adaptive, Arc::clone(&limiter), opts.max_reorder_bytes, opts.stop_flag,
            |done| -> Result<bool, ConnectorError> {
                let has_inc = done.incremental_cursor.is_some();
                if let Some(hw) = done.incremental_cursor { last_non_exhausted_cur = Some(hw); }
                let split_rows: usize = done.batches.iter().map(DeltaBatch::num_rows).sum();
                pending.rows = pending.rows.saturating_add(split_rows);
                pending.bytes = pending.bytes.saturating_add(done.approx_bytes);
                pending.single_split_desc = if pending.splits == 0 { Some(done.split_desc) } else { None };
                pending.splits += 1;
                pending.last_cursor = Some(done.next_cursor);
                pending.cbs.extend(done.batches.into_iter().map(ChangelogBatch::from_deltaring));
                let stopped = opts.stop_flag.is_some_and(|f| f.load(Ordering::Acquire));
                if !allow_micro_batch || has_inc || stopped
                    || pending.rows >= PARALLEL_MICRO_BATCH_ROWS
                    || pending.bytes >= PARALLEL_MICRO_BATCH_BYTES
                {
                    flush_parallel_batch(
                        &mut pending, &sink_spec, sink, &mut ckpt, ckpt_store, cfg,
                        &high_fence, &last_non_exhausted_cur, &mut first_split,
                        opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(), &mut report,
                    )?;
                }
                Ok(stopped)
            },
        )?;
        if pending.splits > 0 {
            flush_parallel_batch(
                &mut pending, &sink_spec, sink, &mut ckpt, ckpt_store, cfg,
                &high_fence, &last_non_exhausted_cur, &mut first_split,
                opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(), &mut report,
            )?;
        }
        if was_interrupted {
            report.iron_ledger = ckpt.iron_ledger.clone();
            return Ok((report, true));
        }
        split_cur = final_cur;
        return finalize_snapshot_table(
            &tbl_key, &sink_spec, sink, &mut ckpt, ckpt_store, cfg, split_cur,
            high_fence, inc_high_water, last_non_exhausted_cur, resume_cur, first_split,
            opts.transform, opts.fingerprint, report,
        );
    }

    loop {
        if opts.stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
            report.iron_ledger = ckpt.iron_ledger.clone();
            return Ok((report, true));
        }
        if let SyncFaultHook::CrashAfterSplits(limit) = cfg.fault_hook {
            if splits_this_run >= limit {
                return Err(ConnectorError::Transport(format!("injected fault: CrashAfterSplits({limit})")));
            }
        }
        let fenced_split = ckpt
            .inflight_fence_for(sink.table_id())
            .and_then(|f| Some((f.split_desc.clone()?, f.split_cursor.clone()?)));
        let next_pair = match fenced_split {
            Some(pair) => Some(pair),
            None => source.next_split(&src_spec, split_cur.as_ref(), adaptive.current_rows())?,
        };
        let Some((split_desc, next_cur)) = next_pair else {
            return finalize_snapshot_table(
                &tbl_key, &sink_spec, sink, &mut ckpt, ckpt_store, cfg, split_cur,
                high_fence, inc_high_water, last_non_exhausted_cur, resume_cur, first_split,
                opts.transform, opts.fingerprint, report,
            );
        };

        if let Some(hw) = source.extract_incremental_resume_cursor(&next_cur) {
            last_non_exhausted_cur = Some(hw);
        }
        let t0 = Instant::now();
        let raw_qbs: Vec<DeltaBatch> = source
            .read_split(&src_spec, &split_desc)?
            .collect::<Result<Vec<_>, _>>()?;
        adaptive.observe_split_latency_ms(t0.elapsed().as_millis() as u64);
        let rows: u64 = raw_qbs.iter().map(|b| b.num_rows() as u64).sum();
        let bytes: u64 = raw_qbs.iter().map(|b| b.payload.get_array_memory_size() as u64).sum();
        if limiter.acquire(rows, bytes, opts.stop_flag) {
            report.iron_ledger = ckpt.iron_ledger.clone();
            return Ok((report, true));
        }
        let cbs: Vec<ChangelogBatch> = raw_qbs.into_iter().map(ChangelogBatch::from_deltaring).collect();
        let mode = effective_split_write_mode(first_split, cfg, &sink_spec);
        let prog = TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: Some(next_cur.clone()),
            inflight_splits: vec![split_desc],
            high_fence: high_fence.clone(),
            committed_cursor: split_progress_committed_cursor(cfg, &last_non_exhausted_cur),
        };
        let (_, dlqs) = commit_changelog_epoch_with_hooks(
            &cbs, &sink_spec, sink, &mut ckpt, ckpt_store, mode, prog, cfg,
            opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(),
        )?;
        append_report_dlq(&mut report, dlqs);
        report.epochs_committed += 1;
        report.splits_committed += 1;
        report.iron_ledger = ckpt.iron_ledger.clone();
        split_cur = Some(next_cur);
        first_split = false;
        splits_this_run += 1;
    }
}

pub(crate) fn effective_split_write_mode(first_split: bool, cfg: &SyncRunnerConfig, sink_spec: &TableSpec) -> WriteMode {
    match &cfg.write_mode {
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) if first_split => cfg.write_mode.clone(),
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) => {
            if sink_spec.pk_columns.is_empty() { WriteMode::Append } else { WriteMode::Upsert }
        }
        other => other.clone(),
    }
}

fn append_report_dlq(report: &mut SyncRunReport, dlqs: Vec<arrow_array::RecordBatch>) {
    let room = MAX_REPORT_DLQ_BATCHES.saturating_sub(report.dlq_batches.len());
    if room > 0 { report.dlq_batches.extend(dlqs.into_iter().take(room)); }
}

fn split_progress_committed_cursor(cfg: &SyncRunnerConfig, inc_cur: &Option<OpaqueCursor>) -> Option<OpaqueCursor> {
    match cfg.read_mode {
        ReadMode::IncrementalBatch => inc_cur.clone(),
        ReadMode::SnapshotThenCdc => cfg.low_fence.clone(),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn flush_parallel_batch<K, C>(
    pending: &mut PendingParallelBatch, sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut crate::runner::PersistedSyncCheckpoint, ckpt_store: &mut C,
    cfg: &SyncRunnerConfig, high_fence: &Option<OpaqueCursor>,
    last_non_exhausted_cur: &Option<OpaqueCursor>, first_split: &mut bool,
    transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&mut TableFingerprintSession>, report: &mut SyncRunReport,
) -> Result<(), ConnectorError>
where
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    if pending.splits == 0 { return Ok(()); }
    let cbs = std::mem::take(&mut pending.cbs);
    let splits = std::mem::replace(&mut pending.splits, 0);
    pending.rows = 0;
    pending.bytes = 0;
    let inflight_splits = pending.single_split_desc.take().into_iter().collect();
    let mode = effective_split_write_mode(*first_split, cfg, sink_spec);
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
fn finalize_snapshot_table<K, C>(
    tbl_key: &str, sink_spec: &TableSpec, sink: &mut K,
    ckpt: &mut crate::runner::PersistedSyncCheckpoint, ckpt_store: &mut C,
    cfg: &SyncRunnerConfig, split_cur: Option<SplitCursor>, high_fence: Option<OpaqueCursor>,
    inc_high_water: Option<OpaqueCursor>, last_non_exhausted_cur: Option<OpaqueCursor>,
    resume_cur: Option<OpaqueCursor>, first_split: bool,
    transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&mut TableFingerprintSession>, mut report: SyncRunReport,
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
    if first_split && matches!(cfg.write_mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
        let _ = commit_changelog_epoch_with_hooks(
            &[], sink_spec, sink, ckpt, ckpt_store, cfg.write_mode.clone(),
            final_prog, cfg, transform, fingerprint,
        )?;
        report.epochs_committed += 1;
    } else {
        ckpt.state.table_progress.insert(tbl_key.to_string(), final_prog);
        ckpt_store.save(ckpt)?;
    }
    report.iron_ledger = ckpt.iron_ledger.clone();
    Ok((report, false))
}
