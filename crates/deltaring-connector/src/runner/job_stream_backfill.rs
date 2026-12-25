//! Multi-Table Dynamic Work-Stealing Initial Backfill for `SnapshotThenCdc`
//! (`deltaring-connector::runner::job_stream_backfill`).
//!
//! Eliminates rigid wave barriers: up to `table_conc` worker threads execute tables concurrently
//! and immediately pick up the next pending table as soon as any table completes.

use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;

use deltaring_state::{FjallStateStore, StateStore};

use crate::job::{JobControlSignals, JobRunState, JobSpec, JobStatus};
use crate::model::{ConnectorError, OpaqueCursor, TableId, TableSpec, WriteMode};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::job_runner::{publish_status, JobConnectorHost};
use crate::runner::job_stream_backfill_prep::{
    build_snapshot_opts, prepare_table_with_ckpt, record_post_fence, stop_outcome,
    table_already_backfilled, table_missing_post_fence, BackfillCtx, PreparedTable,
    SharedCkptAccessor,
};
pub(crate) use crate::runner::job_stream_backfill_prep::InitialBackfillOutcome;
use crate::runner::pipeline_runner::SyncRunReport;
use crate::runner::scoped_ckpt_store::{SharedCheckpointState, TableScopedMutexCheckpointStore};
use crate::runner::snapshot_runner::run_table_snapshot_sync_with_options;
use crate::runner::split_pool::TokenBucketLimiter;
use crate::source_api::{CursorFence, ManagedBatchSource, MultiplexedCdcStream};

const MAX_CONCURRENT_BACKFILL_TABLES: usize = 8;

struct BackfillJob {
    tbl_src: Box<dyn ManagedBatchSource>,
    res: PreparedTable,
}

struct BackfillDone {
    tbl_key: String,
    res: Result<(SyncRunReport, bool), ConnectorError>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_initial_backfill_tables(
    spec: &JobSpec, matched: &[TableSpec], transform_target: Option<&TableId>,
    host: &mut dyn JobConnectorHost, batch_src: &mut dyn ManagedBatchSource,
    cdc: &mut dyn MultiplexedCdcStream, signals: &JobControlSignals,
    ckpt_store: &mut FsSyncCheckpointStore, limiter: &Arc<TokenBucketLimiter>,
    prior_global_cur: Option<&OpaqueCursor>, allow_persist_global_floor: bool,
    write_mode: &WriteMode, pipeline_id: u32,
    status: &mut JobStatus, shared_status: &Arc<RwLock<JobStatus>>,
) -> Result<InitialBackfillOutcome, ConnectorError> {
    let existing_ckpt = ckpt_store.load()?;
    let pending: Vec<&TableSpec> = matched.iter()
        .filter(|ts| !table_already_backfilled(existing_ckpt.as_ref(), &spec.sink.target_table_for(&ts.id).canonical_key()))
        .collect();
    let missing_hf_keys: Vec<String> = matched.iter()
        .map(|ts| spec.sink.target_table_for(&ts.id).canonical_key())
        .filter(|k| table_missing_post_fence(existing_ckpt.as_ref(), k))
        .collect();
    if pending.is_empty() && missing_hf_keys.is_empty() {
        return Ok(InitialBackfillOutcome { low_fence: prior_global_cur.cloned(), backfill_epochs: 0, backfill_splits: 0, interrupted: false });
    }

    let fence = cdc.fence_cursor()?;
    let exported_sid = match &fence {
        CursorFence::ExportedSnapshot { snapshot_id, .. } => Some(snapshot_id.clone()),
        CursorFence::DrainedWatermark { .. } => None,
    };
    let fence_cur = fence.cursor().clone();
    let global_low_fence = prior_global_cur.cloned().unwrap_or_else(|| fence_cur.clone());
    let low_fence = allow_persist_global_floor.then(|| global_low_fence.clone());
    if !missing_hf_keys.is_empty() {
        record_post_fence(cdc, ckpt_store, None, &global_low_fence, &missing_hf_keys)?;
        if pending.is_empty() {
            return Ok(InitialBackfillOutcome { low_fence, backfill_epochs: 0, backfill_splits: 0, interrupted: false });
        }
    }

    let mut pre_ckpt = existing_ckpt.unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });
    if pre_ckpt.state.global_min_cursor.is_none() && low_fence.is_some() {
        pre_ckpt.state.global_min_cursor = low_fence.clone();
        ckpt_store.save(&pre_ckpt)?;
    }
    if let Some(ref sid) = exported_sid { batch_src.pin_exported_snapshot(sid)?; }

    status.state = JobRunState::Backfilling;
    status.active_tables = matched.iter().map(|t| t.id.qualified_name()).collect();
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;

    let init_fp_fjall: Option<Arc<dyn StateStore>> =
        if spec.reconcile.track_fingerprints && spec.reconcile.key_tracked_fingerprints {
            Some(Arc::new(FjallStateStore::open(spec.state.checkpoint_dir.join("fjall"), spec.limits.fjall_cache_bytes as u64)?))
        } else { None };
    let ctx = BackfillCtx {
        spec, transform_target, init_fp_fjall, exported_sid, fence_cur, prior_global_cur, write_mode, pipeline_id,
    };

    let table_conc = spec.limits.resolved_table_parallelism().min(pending.len()).min(MAX_CONCURRENT_BACKFILL_TABLES);
    let (mut backfill_epochs, mut backfill_splits) = (0u64, 0usize);
    let mut next_idx = 0usize;

    if table_conc > 1 && pending.len() > 1 {
        let per_tbl_par = (spec.limits.snapshot_parallelism / table_conc.max(1)).max(1);
        let (ep, sp, inter, completed, par_err, consumed) = run_dynamic_work_stealing(
            &ctx, &pending, table_conc, per_tbl_par, host, ckpt_store, signals, limiter, status, shared_status,
        )?;
        backfill_epochs += ep;
        backfill_splits += sp;
        next_idx = consumed;
        if let Some(c) = ckpt_store.load()? { status.iron_ledger = c.iron_ledger; }
        record_post_fence(cdc, ckpt_store, ctx.exported_sid.as_deref(), &ctx.fence_cur, &completed)?;
        if let Some(err) = par_err { return Err(err); }
        if inter { return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits); }
        publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
    }

    while next_idx < pending.len() {
        if signals.poll_shutdown()? {
            return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits);
        }
        let Some(mut res) = prepare_table_with_ckpt(
            &ctx, pending[next_idx], host, batch_src, ckpt_store, spec.limits.snapshot_parallelism,
        )? else {
            next_idx += 1;
            continue;
        };
        let stop_arc = signals.shutdown_flag();
        let (rep, inter) = run_table_snapshot_sync_with_options(
            batch_src, &res.tspec.id, &mut *res.sink, ckpt_store, res.snap_hf, &res.cfg,
            build_snapshot_opts(spec, res.transform.as_deref_mut(), res.fp_session.as_mut(), &stop_arc, res.parallel_workers, limiter),
        )?;
        backfill_epochs += rep.epochs_committed;
        backfill_splits += rep.splits_committed;
        status.iron_ledger = rep.iron_ledger;
        if inter { return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits); }
        record_post_fence(cdc, ckpt_store, ctx.exported_sid.as_deref(), &ctx.fence_cur, &[res.tbl_key])?;
        next_idx += 1;
    }

    drop(ctx);
    Ok(InitialBackfillOutcome { low_fence, backfill_epochs, backfill_splits, interrupted: false })
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn run_dynamic_work_stealing(
    ctx: &BackfillCtx<'_>,
    pending: &[&TableSpec],
    table_conc: usize,
    per_tbl_par: usize,
    host: &mut dyn JobConnectorHost,
    ckpt_store: &mut FsSyncCheckpointStore,
    signals: &JobControlSignals,
    limiter: &Arc<TokenBucketLimiter>,
    status: &mut JobStatus,
    shared_status: &Arc<RwLock<JobStatus>>,
) -> Result<(u64, usize, bool, Vec<String>, Option<ConnectorError>, usize), ConnectorError> {
    let latest = ckpt_store.load()?
        .unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id: ctx.pipeline_id, ..Default::default() });
    let shared = Mutex::new(SharedCheckpointState { store: ckpt_store, latest });
    let stop_arc = signals.shutdown_flag();

    let mut next_idx = 0usize;
    let mut initial_jobs: Vec<BackfillJob> = Vec::with_capacity(table_conc);
    let mut serial_fallback = false;
    let mut first_err: Option<ConnectorError> = None;

    while initial_jobs.len() < table_conc && next_idx < pending.len() {
        if signals.poll_shutdown()? {
            return Ok((0, 0, true, Vec::new(), None, next_idx));
        }
        let mut tbl_src = match host.open_batch_source(&ctx.spec.source, ctx.pipeline_id) {
            Ok(s) => s,
            Err(_) => { serial_fallback = true; break; }
        };
        if let Some(ref sid) = ctx.exported_sid { tbl_src.pin_exported_snapshot(sid)?; }
        let mut acc = SharedCkptAccessor(&shared);
        match prepare_table_with_ckpt(ctx, pending[next_idx], host, &mut *tbl_src, &mut acc, per_tbl_par) {
            Ok(Some(res)) => {
                next_idx += 1;
                initial_jobs.push(BackfillJob { tbl_src, res });
            }
            Ok(None) => { next_idx += 1; }
            Err(e) => { first_err = Some(e); break; }
        }
    }

    if let Some(e) = first_err {
        return Ok((0, 0, false, Vec::new(), Some(e), next_idx));
    }
    if initial_jobs.is_empty() {
        return Ok((0, 0, false, Vec::new(), None, next_idx));
    }
    if serial_fallback && initial_jobs.len() == 1 && next_idx == 1 {
        // Host only allowed 1 connection; drop pre-opened job and let serial fallback run cleanly.
        drop(initial_jobs);
        return Ok((0, 0, false, Vec::new(), None, 0));
    }

    let worker_count = initial_jobs.len().min(table_conc);
    let (job_tx, job_rx) = mpsc::sync_channel::<BackfillJob>(table_conc);
    let job_rx = Arc::new(Mutex::new(job_rx));
    let (done_tx, done_rx) = mpsc::channel::<BackfillDone>();

    let (mut epochs, mut splits, mut any_inter) = (0u64, 0usize, false);
    let mut completed: Vec<String> = Vec::new();
    let mut first_err: Option<ConnectorError> = None;

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            let (rx, tx, shared_ref, stop_ref, lim) =
                (Arc::clone(&job_rx), done_tx.clone(), &shared, &stop_arc, Arc::clone(limiter));
            handles.push(scope.spawn(move || {
                struct PanicGuard<'a> {
                    tbl_key: Option<String>,
                    tx: &'a mpsc::Sender<BackfillDone>,
                    stop: &'a std::sync::atomic::AtomicBool,
                }
                impl Drop for PanicGuard<'_> {
                    fn drop(&mut self) {
                        if let Some(tbl_key) = self.tbl_key.take() {
                            self.stop.store(true, std::sync::atomic::Ordering::Release);
                            let _ = self.tx.send(BackfillDone {
                                tbl_key,
                                res: Err(ConnectorError::Protocol("backfill worker thread panicked".into())),
                            });
                        }
                    }
                }
                loop {
                    let Ok(mut job) = rx.lock().unwrap_or_else(|e| e.into_inner()).recv() else { break };
                    let mut guard = PanicGuard { tbl_key: Some(job.res.tbl_key.clone()), tx: &tx, stop: stop_ref };
                    let mut scoped = TableScopedMutexCheckpointStore::new(shared_ref, job.res.target_tbl);
                    let run_res = run_table_snapshot_sync_with_options(
                        &mut *job.tbl_src, &job.res.tspec.id, &mut *job.res.sink, &mut scoped,
                        job.res.snap_hf, &job.res.cfg,
                        build_snapshot_opts(
                            ctx.spec, job.res.transform.as_deref_mut(), job.res.fp_session.as_mut(),
                            stop_ref, job.res.parallel_workers, &lim,
                        ),
                    );
                    guard.tbl_key = None;
                    if tx.send(BackfillDone { tbl_key: job.res.tbl_key, res: run_res }).is_err() {
                        break;
                    }
                }
            }));
        }
        drop(done_tx);
        drop(job_rx);

        let mut in_flight = 0usize;
        for job in initial_jobs {
            if job_tx.send(job).is_ok() {
                in_flight += 1;
            }
        }

        while in_flight > 0 {
            if signals.poll_shutdown().unwrap_or(false) {
                any_inter = true;
            }
            match done_rx.recv_timeout(Duration::from_millis(25)) {
                Ok(done) => {
                    in_flight -= 1;
                    match done.res {
                        Ok((rep, inter)) => {
                            epochs += rep.epochs_committed;
                            splits += rep.splits_committed;
                            any_inter |= inter;
                            if !inter { completed.push(done.tbl_key); }
                        }
                        Err(e) if first_err.is_none() => first_err = Some(e),
                        Err(_) => {}
                    }
                    if let Ok(g) = shared.lock() {
                        status.iron_ledger = g.latest.iron_ledger.clone();
                    }
                    let _ = publish_status(&ctx.spec.state.checkpoint_dir, status, shared_status);

                    // Dynamic work-stealing refill: immediately enqueue next pending table without waiting!
                    while !serial_fallback && first_err.is_none() && !any_inter && next_idx < pending.len() {
                        if signals.poll_shutdown().unwrap_or(false) {
                            any_inter = true;
                            break;
                        }
                        let mut tbl_src = match host.open_batch_source(&ctx.spec.source, ctx.pipeline_id) {
                            Ok(s) => s,
                            Err(_) => { serial_fallback = true; break; }
                        };
                        if let Some(ref sid) = ctx.exported_sid {
                            if let Err(e) = tbl_src.pin_exported_snapshot(sid) {
                                first_err = Some(e);
                                break;
                            }
                        }
                        let mut acc = SharedCkptAccessor(&shared);
                        match prepare_table_with_ckpt(ctx, pending[next_idx], host, &mut *tbl_src, &mut acc, per_tbl_par) {
                            Ok(Some(res)) => {
                                next_idx += 1;
                                if job_tx.send(BackfillJob { tbl_src, res }).is_ok() {
                                    in_flight += 1;
                                }
                                break;
                            }
                            Ok(None) => { next_idx += 1; }
                            Err(e) => { first_err = Some(e); break; }
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        drop(job_tx);
        for h in handles {
            if h.join().is_err() && first_err.is_none() {
                first_err = Some(ConnectorError::Protocol("backfill worker thread panicked".into()));
            }
        }
    });

    Ok((epochs, splits, any_inter, completed, first_err, next_idx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{SyncPhase, TableSyncProgress};
    use crate::runner::checkpoint_store::MemorySyncCheckpointStore;

    #[test]
    fn table_scoped_mutex_checkpoint_store_merges_4_concurrent_tables_without_clobber() {
        let mut backing = MemorySyncCheckpointStore::default();
        let initial = PersistedSyncCheckpoint { pipeline_id: 42, ..Default::default() };
        backing.save(&initial).expect("init save");
        let shared = Mutex::new(SharedCheckpointState { store: &mut backing, latest: initial });

        thread::scope(|scope| {
            for idx in 1u64..=4 {
                let shared_ref = &shared;
                scope.spawn(move || {
                    let tbl = TableId::new("public", format!("t{idx}"));
                    let key = tbl.canonical_key();
                    let mut scoped = TableScopedMutexCheckpointStore::new(shared_ref, tbl);
                    let mut ckpt = scoped.load().expect("load").expect("some");
                    for step in 1u64..=3 {
                        let rows = idx * 10;
                        ckpt.committed_epoch += 1;
                        ckpt.table_epochs.insert(key.clone(), step);
                        ckpt.iron_ledger.source_rows += rows;
                        ckpt.iron_ledger.sink_committed_rows += rows;
                        ckpt.state.table_ordinals.insert(key.clone(), idx as u32);
                        ckpt.state.table_progress.insert(
                            key.clone(),
                            TableSyncProgress {
                                phase: if step == 3 { SyncPhase::LiveStreaming } else { SyncPhase::ReconcilingSplit },
                                split_cursor: None,
                                inflight_splits: Vec::new(),
                                high_fence: None,
                                committed_cursor: Some(OpaqueCursor::from_u64(idx * 100 + step)),
                            },
                        );
                        scoped.save(&ckpt).expect("save");
                    }
                });
            }
        });

        let final_ckpt = backing.load().expect("load final").expect("some final");
        assert_eq!(final_ckpt.committed_epoch, 12);
        assert_eq!(final_ckpt.state.table_progress.len(), 4);
        assert_eq!(final_ckpt.table_epochs.len(), 4);
        assert_eq!(final_ckpt.iron_ledger.source_rows, 300);
        assert_eq!(final_ckpt.iron_ledger.sink_committed_rows, 300);
        final_ckpt.iron_ledger.verify_conservation().expect("iron ledger balanced");
        for idx in 1u64..=4 {
            let key = TableId::new("public", format!("t{idx}")).canonical_key();
            assert_eq!(final_ckpt.table_epochs.get(&key), Some(&3));
            assert_eq!(final_ckpt.state.table_ordinals.get(&key), Some(&(idx as u32)));
            let prog = final_ckpt.state.table_progress.get(&key).expect("progress present");
            assert_eq!(prog.phase, SyncPhase::LiveStreaming);
            assert_eq!(prog.committed_cursor, Some(OpaqueCursor::from_u64(idx * 100 + 3)));
        }
    }
}
