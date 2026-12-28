//! Resumable Snapshot Backfill & Netflix DBLog Chunk-Window Reconciliation
//! (`deltaring-connector::runner::snapshot_runner`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, CommitGuarantee, ConnectorError, OpaqueCursor, ReadMode, SplitCursor,
    SyncPhase, TableId, TableSyncProgress, WriteMode,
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
use crate::runner::snapshot_commit::{
    append_report_dlq, effective_split_write_mode, finalize_snapshot_table, flush_parallel_batch,
    replay_fenced_splits_if_any, split_progress_committed_cursor, PendingParallelBatch,
};
use crate::runner::split_pool::{
    run_parallel_split_pool_opt, AdaptiveChunkController, TokenBucketLimiter,
};
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

const PARALLEL_MICRO_BATCH_ROWS: usize = 262_144;
const PARALLEL_MICRO_BATCH_BYTES: usize = 32 * 1024 * 1024;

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
    let overwrite_first = ckpt.state.overwrite_first_split_tables.contains(&tbl_key);
    let prev_completed = existing_prog.as_ref().is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming));
    let fresh_rescan = cfg.read_mode != ReadMode::IncrementalBatch
        && ((prev_completed && opts.fresh_full_snapshot_if_completed)
            || (!prev_completed
                && existing_prog.as_ref().and_then(|p| p.split_cursor.as_ref()).is_none()
                && ckpt.inflight_fence_for(sink.table_id()).and_then(|f| f.split_cursor.as_ref()).is_none()));
    if fresh_rescan { reject_stateful_fresh_rescan("fresh full snapshot", source_table, opts.transform.as_deref(), cur_table_epoch)?; }
    if let Some(stage) = opts.transform.as_deref_mut() { stage.reconcile_on_startup(cur_table_epoch)?; }

    let src_spec = source.table_spec(source_table)?;
    let has_lineage_prop = src_spec.properties.contains_key("deltaring.incremental_lineage");
    let inc_high_water = if cfg.read_mode == ReadMode::IncrementalBatch {
        let since = existing_prog.as_ref().and_then(|p| p.committed_cursor.as_ref());
        source.configure_incremental_from(source_table, since)?;
        let hw = source.incremental_high_water(source_table)?;
        if src_spec.pk_columns.is_empty() && hw.is_none() && !has_lineage_prop {
            return Err(ConnectorError::PreflightRejected(format!(
                "IncrementalBatch on keyless RDBMS table '{}' requires a primary key or snapshot lineage",
                src_spec.id
            )));
        }
        hw
    } else {
        None
    };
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

    let (mut split_cur, mut first_split, mut splits_this_run) = if cfg.read_mode == ReadMode::IncrementalBatch {
        let since = existing_prog.as_ref().and_then(|p| p.committed_cursor.as_ref());
        let initial_cur = if prev_completed {
            if inc_high_water.is_some() || has_lineage_prop { None }
            else { since.filter(|c| !c.is_monotonic()).map(|c| SplitCursor(c.raw_bytes().to_vec())) }
        } else {
            existing_prog.as_ref().and_then(|p| p.split_cursor.clone())
        };
        let is_first = existing_prog
            .as_ref()
            .is_none_or(|p| !prev_completed && p.split_cursor.is_none() && p.committed_cursor.is_none());
        (initial_cur, is_first, 0usize)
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

    let prefer_std_wire = sink.prefers_standard_arrow_wire() && opts.transform.is_none();
    source.set_prefer_standard_arrow_wire(prefer_std_wire);
    for w in &mut opts.parallel_workers {
        w.set_prefer_standard_arrow_wire(prefer_std_wire);
    }

    if replay_fenced_splits_if_any(
        source, &src_spec, &sink_spec, sink, &mut ckpt, ckpt_store, cfg, &high_fence,
        &mut last_non_exhausted_cur, &mut split_cur, &mut first_split, overwrite_first,
        &mut splits_this_run, &mut adaptive, &limiter, opts.stop_flag,
        opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(), &mut report,
    )? {
        return Ok((report, true));
    }

    let use_parallel = opts.parallel_workers.len() > 1
        && !matches!(cfg.fault_hook, SyncFaultHook::CrashAfterSplits(_))
        && !src_spec.pk_columns.is_empty()
        && !(cfg.read_mode == ReadMode::SnapshotThenCdc
            && !source.table_capabilities(source_table)?.supports_exported_snapshot
            && (cfg.write_mode == WriteMode::Append
                || opts.transform.as_deref().is_some_and(BatchTransformStage::is_stateful)));

    if use_parallel {
        let guarantee = TransactionalTableSink::capabilities(sink).commit_guarantee;
        let allow_micro_batch = matches!(
            guarantee,
            CommitGuarantee::TwoPhase | CommitGuarantee::AtomicCas | CommitGuarantee::IdempotentReplay
        ) && matches!(cfg.write_mode, WriteMode::Append | WriteMode::Upsert | WriteMode::OverwriteTable);
        let mut pending = PendingParallelBatch::default();
        let (final_cur, was_interrupted) = run_parallel_split_pool_opt(
            source, opts.parallel_workers, &src_spec, split_cur.clone(), None,
            &mut adaptive, Arc::clone(&limiter), opts.max_reorder_bytes, opts.stop_flag,
            |done| -> Result<bool, ConnectorError> {
                let has_inc = cfg.read_mode == ReadMode::IncrementalBatch && done.incremental_cursor.is_some();
                if let Some(hw) = done.incremental_cursor { last_non_exhausted_cur = Some(hw); }
                let split_rows: usize = done.batches.iter().map(DeltaBatch::num_rows).sum();
                pending.rows = pending.rows.saturating_add(split_rows);
                pending.bytes = pending.bytes.saturating_add(done.approx_bytes);
                pending.split_descs.push(done.split_desc);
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
                        &high_fence, &last_non_exhausted_cur, &mut first_split, overwrite_first,
                        opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(), &mut report,
                    )?;
                }
                Ok(stopped || opts.stop_flag.is_some_and(|f| f.load(Ordering::Acquire)))
            },
            cfg.read_mode == ReadMode::IncrementalBatch,
        )?;
        if pending.splits > 0 {
            flush_parallel_batch(
                &mut pending, &sink_spec, sink, &mut ckpt, ckpt_store, cfg,
                &high_fence, &last_non_exhausted_cur, &mut first_split, overwrite_first,
                opts.transform.as_deref_mut(), opts.fingerprint.as_deref_mut(), &mut report,
            )?;
        }
        if was_interrupted || opts.stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
            report.iron_ledger = ckpt.iron_ledger.clone();
            return Ok((report, true));
        }
        split_cur = final_cur;
        return finalize_snapshot_table(
            &tbl_key, &sink_spec, sink, &mut ckpt, ckpt_store, cfg, split_cur,
            high_fence, inc_high_water, last_non_exhausted_cur, resume_cur, first_split,
            overwrite_first, opts.transform, opts.fingerprint, report,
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
                overwrite_first, opts.transform, opts.fingerprint, report,
            );
        };

        if cfg.read_mode == ReadMode::IncrementalBatch {
            if let Some(hw) = source.extract_incremental_resume_cursor(&next_cur) {
                last_non_exhausted_cur = Some(hw);
            }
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
        let sink_caps = TransactionalTableSink::capabilities(sink);
        let mode = effective_split_write_mode(first_split, overwrite_first, cfg, &sink_spec, sink_caps);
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering as AtomOrd};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_state::ScopedTempDir;

    use super::*;
    use crate::model::{SinkCapabilities, SourceCapabilities, SplitDesc, TableSpec};
    use crate::runner::checkpoint_store::FsSyncCheckpointStore;
    use crate::schema_planner::TableSchemaPlan;
    use crate::sink_api::{PreparedToken, SinkReceipt};
    use crate::source_api::NamespaceFilter;

    struct CountingSrc { spec: TableSpec, splits: usize, inc_calls: Arc<AtomicUsize> }
    impl SourceMetadata for CountingSrc {
        fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.spec.id.clone()]) }
        fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
    }
    impl SplitEnumerator for CountingSrc {
        fn next_split(&mut self, _: &TableSpec, _: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            if self.splits == 0 { return Ok(None); }
            self.splits -= 1;
            let n = self.splits as u64;
            Ok(Some((SplitDesc { split_id: n, payload: format!("s{n}").into_bytes() }, SplitCursor(format!("s{n}").into_bytes()))))
        }
        fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
            self.inc_calls.fetch_add(1, AtomOrd::SeqCst);
            Some(OpaqueCursor::opaque_token(cursor.0.clone()))
        }
    }
    impl SplitReader for CountingSrc {
        fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            Ok(Box::new(std::iter::empty()))
        }
    }

    struct SinkStub(TableId);
    impl SinkStub {
        fn caps() -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas, accepts_ordered_op_stream: false,
                supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
                supports_partial_column_update: false, supports_partition_overwrite: false,
                supports_online_ddl: true, case_sensitive_identifiers: true,
            }
        }
    }
    impl SinkSchemaAdmin for SinkStub {
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
    }
    impl TransactionalTableSink for SinkStub {
        fn table_id(&self) -> &TableId { &self.0 }
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, _: crate::sink_api::SinkWriteOp<'_>) -> Result<u64, ConnectorError> { Ok(0) }
        fn prepare_epoch(&mut self, _: &str, ep: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(ep.to_le_bytes().to_vec())) }
        fn commit_epoch(&mut self, tok: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: u64::from_le_bytes(tok.0.as_slice().try_into().unwrap_or([0; 8])), physical_rows_written: 0, skipped_duplicate: false })
        }
        fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn r7_rl_4_skips_extract_incremental_resume_cursor_outside_incremental_mode() {
        let tid = TableId::new("public", "items");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let tspec = TableSpec::new(tid.clone(), schema, vec!["id".into()]);
        for (mode, expect_called) in [(ReadMode::FullSnapshot, false), (ReadMode::IncrementalBatch, true)] {
            for parallel in [false, true] {
                let dir = ScopedTempDir::new("r7_rl_4_skip");
                let calls = Arc::new(AtomicUsize::new(0));
                let mut src = CountingSrc { spec: tspec.clone(), splits: 2, inc_calls: Arc::clone(&calls) };
                let mut sink = SinkStub(tid.clone());
                let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
                let cfg = SyncRunnerConfig { pipeline_id: 74, table_ord: 1, read_mode: mode, write_mode: WriteMode::Upsert, ..Default::default() };
                let workers: Vec<Box<dyn ManagedBatchSource>> = if parallel {
                    vec![
                        Box::new(CountingSrc { spec: tspec.clone(), splits: 0, inc_calls: Arc::clone(&calls) }),
                        Box::new(CountingSrc { spec: tspec.clone(), splits: 0, inc_calls: Arc::clone(&calls) }),
                    ]
                } else { Vec::new() };
                run_table_snapshot_sync_with_options(
                    &mut src, &tid, &mut sink, &mut store, None, &cfg,
                    SnapshotRunOptions { parallel_workers: workers, ..Default::default() },
                ).unwrap();
                assert_eq!(calls.load(AtomOrd::SeqCst) > 0, expect_called, "mode={mode:?} parallel={parallel}");
            }
        }
    }
}
