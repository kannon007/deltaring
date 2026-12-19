//! Multi-Table Concurrent Initial Backfill for `SnapshotThenCdc`
//! (`deltaring-connector::runner::job_stream_backfill`).

use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::thread;

use arrow_array::RecordBatch;
use deltaring_state::{CheckpointMirrorStats, FjallStateStore, StateStore};

use crate::job::{JobControlSignals, JobRunState, JobSpec, JobStatus};
use crate::model::{ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId, TableSpec, WriteMode};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
use crate::runner::dlq_store::StructuredDlqBatch;
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_runner::{publish_status, JobConnectorHost};
use crate::runner::job_stream_init::allocate_or_load_table_ord;
use crate::runner::job_stream_ops::table_needs_transform;
use crate::runner::pipeline_runner::{SyncFaultHook, SyncRunReport, SyncRunnerConfig};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::snapshot_runner::{run_table_snapshot_sync_with_options, SnapshotRunOptions};
use crate::runner::split_pool::TokenBucketLimiter;
use crate::runner::voq_driver::ManagedTableSink;
use crate::source_api::{CursorFence, ManagedBatchSource, MultiplexedCdcStream};

const MAX_CONCURRENT_BACKFILL_TABLES: usize = 8;

pub(crate) struct InitialBackfillOutcome {
    pub low_fence: Option<OpaqueCursor>,
    pub backfill_epochs: u64,
    pub backfill_splits: usize,
    pub interrupted: bool,
}

struct SharedCheckpointState<'a, C: SyncCheckpointStore> { store: &'a mut C, latest: PersistedSyncCheckpoint }

#[derive(Clone, Default)]
struct TableDeltaCursor { committed_epoch: u64, rotated_dlq_rows: u64, iron_ledger: SyncIronLedger }

impl TableDeltaCursor {
    fn sync_from(&mut self, ckpt: &PersistedSyncCheckpoint) {
        self.committed_epoch = ckpt.committed_epoch;
        self.rotated_dlq_rows = ckpt.rotated_dlq_rows;
        self.iron_ledger = ckpt.iron_ledger.clone();
    }
    fn ledger_delta(&self, next: &SyncIronLedger) -> SyncIronLedger {
        SyncIronLedger {
            source_rows: next.source_rows.saturating_sub(self.iron_ledger.source_rows),
            synthesized_rows: next.synthesized_rows.saturating_sub(self.iron_ledger.synthesized_rows),
            sink_committed_rows: next.sink_committed_rows.saturating_sub(self.iron_ledger.sink_committed_rows),
            filtered_rows: next.filtered_rows.saturating_sub(self.iron_ledger.filtered_rows),
            aux_dlq_rows: next.aux_dlq_rows.saturating_sub(self.iron_ledger.aux_dlq_rows),
        }
    }
}

/// Table-scoped mutex wrapper around a shared [`SyncCheckpointStore`].
pub(crate) struct TableScopedMutexCheckpointStore<'a, C: SyncCheckpointStore> {
    shared: &'a Mutex<SharedCheckpointState<'a, C>>,
    target_table: TableId,
    tbl_key: String,
    cursor: Mutex<TableDeltaCursor>,
}

fn lock_or_err<'a, T>(m: &'a Mutex<T>, label: &str) -> Result<MutexGuard<'a, T>, ConnectorError> {
    m.lock().map_err(|_| ConnectorError::Protocol(format!("{label} mutex poisoned")))
}

impl<'a, C: SyncCheckpointStore> TableScopedMutexCheckpointStore<'a, C> {
    fn new(shared: &'a Mutex<SharedCheckpointState<'a, C>>, target_table: TableId) -> Self {
        let mut init = TableDeltaCursor::default();
        if let Ok(g) = shared.lock() { init.sync_from(&g.latest); }
        let tbl_key = target_table.canonical_key();
        Self { shared, target_table, tbl_key, cursor: Mutex::new(init) }
    }
}

impl<C: SyncCheckpointStore> SyncCheckpointStore for TableScopedMutexCheckpointStore<'_, C> {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        let g = lock_or_err(self.shared, "checkpoint")?;
        if let Ok(mut cur) = self.cursor.lock() { cur.sync_from(&g.latest); }
        Ok(Some(g.latest.clone()))
    }

    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        let mut g = lock_or_err(self.shared, "checkpoint")?;
        let mut cur = lock_or_err(&self.cursor, "table cursor")?;
        let mut merged = g.latest.clone();
        merged.committed_epoch = merged.committed_epoch.saturating_add(ckpt.committed_epoch.saturating_sub(cur.committed_epoch));
        merged.rotated_dlq_rows = merged.rotated_dlq_rows.saturating_add(ckpt.rotated_dlq_rows.saturating_sub(cur.rotated_dlq_rows));
        merged.iron_ledger.merge(&cur.ledger_delta(&ckpt.iron_ledger))?;

        if let Some(&ep) = ckpt.table_epochs.get(&self.tbl_key) { merged.table_epochs.insert(self.tbl_key.clone(), ep); }
        if let Some(cs) = ckpt.table_numeric_checksums.get(&self.tbl_key) { merged.table_numeric_checksums.insert(self.tbl_key.clone(), cs.clone()); }
        if let Some(cols) = ckpt.baseline_declared_columns.get(&self.tbl_key) { merged.baseline_declared_columns.insert(self.tbl_key.clone(), cols.clone()); }
        if let Some(&ord) = ckpt.state.table_ordinals.get(&self.tbl_key) { merged.state.table_ordinals.insert(self.tbl_key.clone(), ord); }
        if let Some(prog) = ckpt.state.table_progress.get(&self.tbl_key) { merged.state.table_progress.insert(self.tbl_key.clone(), prog.clone()); }
        match ckpt.state.inflight_epoch_fences.get(&self.tbl_key) {
            Some(f) => { merged.state.inflight_epoch_fences.insert(self.tbl_key.clone(), f.clone()); }
            None => { merged.state.inflight_epoch_fences.remove(&self.tbl_key); }
        }
        merged.state.pending_sink_tokens.retain(|p| p.table != self.target_table);
        merged.state.pending_sink_tokens.extend(ckpt.state.pending_sink_tokens.iter().filter(|p| p.table == self.target_table).cloned());
        if merged.state.global_min_cursor.is_none() { merged.state.global_min_cursor = ckpt.state.global_min_cursor.clone(); }

        g.store.save(&merged)?;
        g.latest = merged;
        cur.sync_from(ckpt);
        Ok(())
    }

    fn persist_dlq_batches(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        lock_or_err(self.shared, "checkpoint")?.store.persist_dlq_batches(pipeline_id, table_ord, epoch_id, batches)
    }

    fn persist_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        lock_or_err(self.shared, "checkpoint")?.store.persist_structured_dlq(pipeline_id, table_ord, epoch_id, batches)
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        self.shared.lock().map(|g| g.store.mirror_stats()).unwrap_or_default()
    }
}

struct BackfillCtx<'a> {
    spec: &'a JobSpec,
    transform_target: Option<&'a TableId>,
    init_fp_fjall: Option<Arc<dyn StateStore>>,
    exported_sid: Option<String>,
    eff_low_fence: OpaqueCursor,
    write_mode: &'a WriteMode,
    pipeline_id: u32,
}

struct PreparedTable {
    tspec: TableSpec,
    target_tbl: TableId,
    tbl_key: String,
    sink: Box<dyn ManagedTableSink>,
    transform: Option<Box<dyn BatchTransformStage>>,
    fp_session: Option<TableFingerprintSession>,
    parallel_workers: Vec<Box<dyn ManagedBatchSource>>,
    cfg: SyncRunnerConfig,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_initial_backfill_tables(
    spec: &JobSpec, matched: &[TableSpec], transform_target: Option<&TableId>,
    host: &mut dyn JobConnectorHost, batch_src: &mut dyn ManagedBatchSource,
    cdc: &mut dyn MultiplexedCdcStream, signals: &JobControlSignals,
    ckpt_store: &mut FsSyncCheckpointStore, limiter: &Arc<TokenBucketLimiter>,
    prior_global_cur: Option<&OpaqueCursor>, write_mode: &WriteMode, pipeline_id: u32,
    status: &mut JobStatus, shared_status: &Arc<RwLock<JobStatus>>,
) -> Result<InitialBackfillOutcome, ConnectorError> {
    let existing_ckpt = ckpt_store.load()?;
    let pending: Vec<&TableSpec> = matched.iter()
        .filter(|ts| !table_already_backfilled(existing_ckpt.as_ref(), &spec.sink.target_table_for(&ts.id).canonical_key()))
        .collect();
    if pending.is_empty() {
        return Ok(InitialBackfillOutcome { low_fence: prior_global_cur.cloned(), backfill_epochs: 0, backfill_splits: 0, interrupted: false });
    }

    let fence = cdc.fence_cursor()?;
    let exported_sid = match &fence {
        CursorFence::ExportedSnapshot { snapshot_id, .. } => Some(snapshot_id.clone()),
        CursorFence::DrainedWatermark { .. } => None,
    };
    let fence_cur = fence.cursor().clone();
    let low_fence = prior_global_cur.cloned().or_else(|| Some(fence_cur.clone()));
    let eff_low_fence = low_fence.clone().unwrap_or(fence_cur);

    let mut pre_ckpt = existing_ckpt.unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });
    if pre_ckpt.state.global_min_cursor.is_none() {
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
    let ctx = BackfillCtx { spec, transform_target, init_fp_fjall, exported_sid, eff_low_fence, write_mode, pipeline_id };

    let table_conc = spec.limits.resolved_table_parallelism().min(pending.len()).min(MAX_CONCURRENT_BACKFILL_TABLES);
    let (mut backfill_epochs, mut backfill_splits) = (0u64, 0usize);
    let mut serial_fallback = table_conc <= 1 || pending.len() <= 1;
    let mut idx = 0usize;

    while idx < pending.len() {
        if signals.poll_shutdown()? {
            return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits);
        }
        if !serial_fallback && pending.len() - idx > 1 {
            let batch_end = (idx + table_conc).min(pending.len());
            let per_tbl_par = (spec.limits.snapshot_parallelism / table_conc.max(1)).max(1);
            let mut batch_items = Vec::with_capacity(batch_end - idx);
            let mut preopen_ok = true;
            for &tspec in &pending[idx..batch_end] {
                let mut tbl_src = match host.open_batch_source(&spec.source, pipeline_id) {
                    Ok(s) => s,
                    Err(_) => { preopen_ok = false; break; }
                };
                if let Some(ref sid) = ctx.exported_sid { tbl_src.pin_exported_snapshot(sid)?; }
                let res = prepare_table(&ctx, tspec, host, &mut *tbl_src, ckpt_store, per_tbl_par)?;
                batch_items.push((tbl_src, res));
            }
            if preopen_ok {
                let (ep, sp, inter, completed) = run_parallel_batch(&ctx, batch_items, ckpt_store, signals, limiter)?;
                backfill_epochs += ep; backfill_splits += sp;
                if let Some(c) = ckpt_store.load()? { status.iron_ledger = c.iron_ledger; }
                if inter { return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits); }
                record_post_fence(cdc, ckpt_store, ctx.exported_sid.as_deref(), &ctx.eff_low_fence, &completed)?;
                publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
                idx = batch_end;
                continue;
            }
            serial_fallback = true;
        }

        let mut res = prepare_table(&ctx, pending[idx], host, batch_src, ckpt_store, spec.limits.snapshot_parallelism)?;
        let stop_arc = signals.shutdown_flag();
        let (rep, inter) = run_table_snapshot_sync_with_options(
            batch_src, &res.tspec.id, &mut *res.sink, ckpt_store, Some(ctx.eff_low_fence.clone()), &res.cfg,
            build_snapshot_opts(spec, res.transform.as_deref_mut(), res.fp_session.as_mut(), &stop_arc, res.parallel_workers, limiter),
        )?;
        backfill_epochs += rep.epochs_committed; backfill_splits += rep.splits_committed;
        status.iron_ledger = rep.iron_ledger;
        if inter { return stop_outcome(spec, status, shared_status, low_fence, backfill_epochs, backfill_splits); }
        record_post_fence(cdc, ckpt_store, ctx.exported_sid.as_deref(), &ctx.eff_low_fence, &[res.tbl_key])?;
        idx += 1;
    }

    drop(ctx);
    Ok(InitialBackfillOutcome { low_fence, backfill_epochs, backfill_splits, interrupted: false })
}

fn stop_outcome(
    spec: &JobSpec, status: &mut JobStatus, shared_status: &Arc<RwLock<JobStatus>>,
    low_fence: Option<OpaqueCursor>, backfill_epochs: u64, backfill_splits: usize,
) -> Result<InitialBackfillOutcome, ConnectorError> {
    status.state = JobRunState::Stopped;
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
    Ok(InitialBackfillOutcome { low_fence, backfill_epochs, backfill_splits, interrupted: true })
}

fn build_snapshot_opts<'a>(
    spec: &JobSpec, transform: Option<&'a mut (dyn BatchTransformStage + 'static)>,
    fingerprint: Option<&'a mut TableFingerprintSession>, stop_flag: &'a std::sync::atomic::AtomicBool,
    parallel_workers: Vec<Box<dyn ManagedBatchSource>>, limiter: &Arc<TokenBucketLimiter>,
) -> SnapshotRunOptions<'a> {
    SnapshotRunOptions {
        transform, fingerprint, stop_flag: Some(stop_flag), fresh_full_snapshot_if_completed: false,
        parallel_workers, limiter: Some(Arc::clone(limiter)),
        min_split_target_rows: spec.limits.min_split_target_rows,
        split_target_latency_ms: spec.limits.split_target_latency_ms,
        max_reorder_bytes: spec.limits.max_txn_mem_bytes,
    }
}

fn prepare_table(
    ctx: &BackfillCtx<'_>, tspec: &TableSpec, host: &mut dyn JobConnectorHost,
    tbl_src: &mut dyn ManagedBatchSource, ckpt_store: &mut FsSyncCheckpointStore, split_par: usize,
) -> Result<PreparedTable, ConnectorError> {
    let target_tbl = ctx.spec.sink.target_table_for(&tspec.id);
    let tbl_key = target_tbl.canonical_key();
    let ord = allocate_or_load_table_ord(ckpt_store, ctx.pipeline_id, &target_tbl)?;
    let mut transform = if table_needs_transform(ctx.spec, ctx.transform_target, &tspec.id) {
        host.build_table_transform(ctx.spec, tspec, ord)?
    } else { None };
    let eff_spec = match transform.as_deref_mut() {
        Some(tr) => tr.output_table_spec(tspec)?,
        None => tspec.clone(),
    };
    let sink = host.open_table_sink(&ctx.spec.sink, &target_tbl, &eff_spec.pk_columns, ctx.pipeline_id)?;
    let fp_session = if ctx.spec.reconcile.track_fingerprints {
        let cur_ep = ckpt_store.load()?.and_then(|c| c.table_epochs.get(&tbl_key).copied()).unwrap_or(0);
        Some(TableFingerprintSession::open_or_init(
            &ctx.spec.state.checkpoint_dir, ord, cur_ep, &eff_spec, ctx.spec.reconcile.vnode_buckets,
            ctx.init_fp_fjall.clone(), ctx.spec.reconcile.checksum_columns.clone(),
        )?)
    } else { None };
    let tc = tbl_src.table_capabilities(&tspec.id)?;
    let allow_p = split_par > 1
        && !tspec.pk_columns.is_empty()
        && !matches!(&ctx.spec.source, crate::SourceConfig::Mssql(m) if m.snapshot_isolation)
        && (tc.supports_exported_snapshot
            || (*ctx.write_mode != WriteMode::Append && !transform.as_deref().is_some_and(|t| t.is_stateful())));
    let mut parallel_workers = Vec::new();
    if allow_p {
        for _ in 0..split_par {
            let mut w = host.open_batch_source(&ctx.spec.source, ctx.pipeline_id)?;
            if let Some(ref sid) = ctx.exported_sid { w.pin_exported_snapshot(sid)?; }
            parallel_workers.push(w);
        }
    }
    let cfg = SyncRunnerConfig {
        pipeline_id: ctx.pipeline_id, table_ord: ord, read_mode: ReadMode::SnapshotThenCdc,
        write_mode: ctx.write_mode.clone(), split_target_rows: ctx.spec.limits.split_target_rows,
        drop_policy: ctx.spec.sink.drop_policy(), require_exact_once: ctx.spec.sink.require_exact_once(),
        low_fence: Some(ctx.eff_low_fence.clone()), fault_hook: SyncFaultHook::None, source_table_id: None,
    };
    Ok(PreparedTable { tspec: tspec.clone(), target_tbl, tbl_key, sink, transform, fp_session, parallel_workers, cfg })
}

fn run_parallel_batch(
    ctx: &BackfillCtx<'_>, batch_items: Vec<(Box<dyn ManagedBatchSource>, PreparedTable)>,
    ckpt_store: &mut FsSyncCheckpointStore, signals: &JobControlSignals, limiter: &Arc<TokenBucketLimiter>,
) -> Result<(u64, usize, bool, Vec<String>), ConnectorError> {
    let latest = ckpt_store.load()?.unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id: ctx.pipeline_id, ..Default::default() });
    let shared = Mutex::new(SharedCheckpointState { store: ckpt_store, latest });
    let stop_arc = signals.shutdown_flag();

    let results: Vec<Result<(String, SyncRunReport, bool), ConnectorError>> = thread::scope(|scope| {
        let handles: Vec<_> = batch_items.into_iter().map(|(mut tbl_src, mut res)| {
            let (shared_ref, stop_ref, lim, fence) = (&shared, &stop_arc, Arc::clone(limiter), ctx.eff_low_fence.clone());
            scope.spawn(move || {
                let mut scoped = TableScopedMutexCheckpointStore::new(shared_ref, res.target_tbl);
                let (rep, inter) = run_table_snapshot_sync_with_options(
                    &mut *tbl_src, &res.tspec.id, &mut *res.sink, &mut scoped, Some(fence), &res.cfg,
                    build_snapshot_opts(ctx.spec, res.transform.as_deref_mut(), res.fp_session.as_mut(), stop_ref, res.parallel_workers, &lim),
                )?;
                Ok((res.tbl_key, rep, inter))
            })
        }).collect();
        handles.into_iter()
            .map(|h| h.join().unwrap_or_else(|_| Err(ConnectorError::Protocol("backfill worker thread panicked".into()))))
            .collect()
    });

    let (mut epochs, mut splits, mut any_inter, mut completed, mut first_err) = (0u64, 0usize, false, Vec::new(), None);
    for res in results {
        match res {
            Ok((key, rep, inter)) => {
                epochs += rep.epochs_committed; splits += rep.splits_committed; any_inter |= inter;
                if !inter { completed.push(key); }
            }
            Err(e) if first_err.is_none() => first_err = Some(e),
            Err(_) => {}
        }
    }
    if let Some(err) = first_err { return Err(err); }
    Ok((epochs, splits, any_inter, completed))
}

fn table_already_backfilled(ckpt: Option<&PersistedSyncCheckpoint>, tbl_key: &str) -> bool {
    ckpt.is_some_and(|c| c.state.table_progress.get(tbl_key).is_some_and(|p| {
        matches!(p.phase, SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence | SyncPhase::Quarantined { .. })
    }))
}

fn record_post_fence(
    cdc: &mut dyn MultiplexedCdcStream, ckpt_store: &mut FsSyncCheckpointStore,
    exported_sid: Option<&str>, eff_low_fence: &OpaqueCursor, completed_keys: &[String],
) -> Result<(), ConnectorError> {
    if exported_sid.is_some() || completed_keys.is_empty() { return Ok(()); }
    let Ok(post_f) = cdc.fence_cursor() else { return Ok(()); };
    let hf = post_f.cursor().clone();
    if hf != *eff_low_fence {
        if let Some(mut c) = ckpt_store.load()? {
            for key in completed_keys {
                if let Some(p) = c.state.table_progress.get_mut(key) {
                    p.high_fence = Some(hf.clone());
                    p.phase = SyncPhase::CatchingUpToFence;
                }
            }
            ckpt_store.save(&c)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TableSyncProgress;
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
