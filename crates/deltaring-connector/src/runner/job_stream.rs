//! Foreground Streaming Execution Loop (`CdcOnly` / `SnapshotThenCdc`), Autonomous B2.1
//! Backfill + Overlap Handoff, Graceful Shutdown Drain & `< 5ms` `SIGHUP` Hot-Reload
//! (`deltaring-connector::runner::job_stream`).

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use deltaring_state::{FjallStateStore, StateStore};

use crate::coordinator::VoqConfig;
use crate::job::{
    JobControlSignals, JobExitSummary, JobReadMode, JobRunState, JobSpec, JobStatus,
    WebhookDispatcher, EXIT_CODE_OK,
};
use crate::model::{ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId, WriteMode};
use crate::runner::backfill_bg::BackgroundBackfillManager;
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_runner::{publish_status, JobConnectorHost};
use crate::runner::job_stream_init::{
    allocate_or_load_table_ord, discover_matched_tables,
    register_streaming_tables_and_cleanup_orphans, validate_matched_tables,
};
use crate::runner::job_stream_ops::{
    handle_online_recover_requests, handle_streaming_reload, poll_background_backfill,
    poll_resource_guard_step, sync_status_from_driver, table_needs_transform,
};
use crate::runner::pipeline_runner::{SyncFaultHook, SyncRunnerConfig};
use crate::runner::resource_guard::ResourceGuard;
use crate::runner::snapshot_runner::{run_table_snapshot_sync_with_options, SnapshotRunOptions};
use crate::runner::split_pool::TokenBucketLimiter;
use crate::runner::voq_driver::MultiTableVoqDriver;
use crate::source_api::CursorFence;

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_streaming_job(
    spec: &JobSpec,
    yaml_source_path: Option<&Path>,
    host: &mut dyn JobConnectorHost,
    signals: &JobControlSignals,
    mut ckpt_store: FsSyncCheckpointStore,
    status: &mut JobStatus,
    shared_status: &Arc<RwLock<JobStatus>>,
    webhook: &mut WebhookDispatcher,
    started: Instant,
) -> Result<JobExitSummary, ConnectorError> {
    let pipeline_id = spec.resolved_pipeline_id();
    let write_mode = spec.write_mode.parse_write_mode()?;
    let mut batch_src = host.open_batch_source(&spec.source, pipeline_id)?;
    let matched = discover_matched_tables(&mut *batch_src, &spec.tables)?;
    let transform_target = validate_matched_tables(spec, &matched)?;
    let mut source_caps = batch_src.capabilities();
    if !matched.is_empty() {
        source_caps.emits_full_before_image = true;
        source_caps.emits_unchanged_large_cols = true;
        for t in &matched {
            let tc = batch_src.table_capabilities(&t.id)?;
            source_caps.supports_cdc &= tc.supports_cdc;
            source_caps.supports_exported_snapshot &= tc.supports_exported_snapshot;
            source_caps.emits_full_before_image &= tc.emits_full_before_image;
            source_caps.emits_unchanged_large_cols &= tc.emits_unchanged_large_cols;
        }
    }

    let prior_global_cur = ckpt_store.load()?.and_then(|c| c.state.global_min_cursor);
    let poll_sleep = Duration::from_millis(spec.state.poll_interval_ms);
    let mut cdc = host.open_cdc_stream(
        &spec.source,
        pipeline_id,
        &matched,
        prior_global_cur.as_ref(),
        poll_sleep,
    )?;
    let limiter = Arc::new(TokenBucketLimiter::new(
        spec.limits.max_rows_per_sec,
        spec.limits.max_bytes_per_sec,
    ));
    let mut low_fence: Option<OpaqueCursor> = prior_global_cur.clone();
    let (mut backfill_epochs, mut backfill_splits) = (0u64, 0usize);

    if spec.read_mode == JobReadMode::SnapshotThenCdc {
        let needs_backfill = {
            let ckpt = ckpt_store.load()?;
            matched.iter().any(|tspec| {
                let key = spec.sink.target_table_for(&tspec.id).canonical_key();
                !ckpt.as_ref().is_some_and(|c| {
                    c.state.table_progress.get(&key).is_some_and(|p| {
                        matches!(
                            p.phase,
                            SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence | SyncPhase::Quarantined { .. }
                        )
                    })
                })
            })
        };
        if needs_backfill {
            let fence = cdc.fence_cursor()?;
            let exported_sid = match &fence {
                CursorFence::ExportedSnapshot { snapshot_id, .. } => Some(snapshot_id.clone()),
                CursorFence::DrainedWatermark { .. } => None,
            };
            let fence_cur = fence.cursor().clone();
            low_fence = prior_global_cur.clone().or_else(|| Some(fence_cur.clone()));
            let eff_low_fence = low_fence.clone().unwrap_or_else(|| fence_cur.clone());

            // Persist low_fence as global_min_cursor BEFORE starting backfill so mid-backfill
            // SIGKILL never loses the CDC start position for already-completed tables!
            let mut pre_ckpt = ckpt_store
                .load()?
                .unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });
            if pre_ckpt.state.global_min_cursor.is_none() {
                pre_ckpt.state.global_min_cursor = low_fence.clone();
                ckpt_store.save(&pre_ckpt)?;
            }

            if let Some(ref sid) = exported_sid {
                batch_src.pin_exported_snapshot(sid)?;
            }
            status.state = JobRunState::Backfilling;
            status.active_tables = matched.iter().map(|t| t.id.qualified_name()).collect();
            publish_status(&spec.state.checkpoint_dir, status, shared_status)?;

            let init_fp_fjall: Option<Arc<dyn StateStore>> =
                if spec.reconcile.track_fingerprints && spec.reconcile.key_tracked_fingerprints {
                    Some(Arc::new(FjallStateStore::open(
                        spec.state.checkpoint_dir.join("fjall"),
                        spec.limits.fjall_cache_bytes as u64,
                    )?))
                } else {
                    None
                };

            for tspec in &matched {
                if signals.poll_shutdown()? {
                    status.state = JobRunState::Stopped;
                    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
                    return Ok(JobExitSummary::from_ledger(
                        spec.name.clone(), spec.read_mode.as_str(), JobRunState::Stopped,
                        EXIT_CODE_OK, 0, backfill_epochs, backfill_splits, &status.iron_ledger,
                        started.elapsed().as_millis() as u64,
                    ));
                }
                let target_tbl = spec.sink.target_table_for(&tspec.id);
                let tbl_key = target_tbl.canonical_key();
                if ckpt_store.load()?.is_some_and(|c| {
                    c.state.table_progress.get(&tbl_key).is_some_and(|p| {
                        matches!(
                            p.phase,
                            SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence | SyncPhase::Quarantined { .. }
                        )
                    })
                }) {
                    continue;
                }
                let ord = allocate_or_load_table_ord(&mut ckpt_store, pipeline_id, &target_tbl)?;
                let mut transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
                    host.build_table_transform(spec, tspec, ord)?
                } else {
                    None
                };
                let eff_spec = match transform.as_deref_mut() {
                    Some(tr) => tr.output_table_spec(tspec)?,
                    None => tspec.clone(),
                };
                let mut sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
                let mut fp_session = if spec.reconcile.track_fingerprints {
                    let cur_ep = ckpt_store
                        .load()?
                        .and_then(|c| c.table_epochs.get(&tbl_key).copied())
                        .unwrap_or(0);
                    Some(TableFingerprintSession::open_or_init(
                        &spec.state.checkpoint_dir,
                        ord,
                        cur_ep,
                        &eff_spec,
                        spec.reconcile.vnode_buckets,
                        init_fp_fjall.clone(),
                        spec.reconcile.checksum_columns.clone(),
                    )?)
                } else {
                    None
                };

                let mut parallel_workers = Vec::new();
                let tc = batch_src.table_capabilities(&tspec.id)?;
                let allow_p = spec.limits.snapshot_parallelism > 1
                    && !tspec.pk_columns.is_empty()
                    && !matches!(&spec.source, crate::SourceConfig::Mssql(m) if m.snapshot_isolation)
                    && (tc.supports_exported_snapshot
                        || (write_mode != WriteMode::Append
                            && !transform.as_deref().is_some_and(|t| t.is_stateful())));
                if allow_p {
                    for _ in 0..spec.limits.snapshot_parallelism {
                        let mut w = host.open_batch_source(&spec.source, pipeline_id)?;
                        if let Some(ref sid) = exported_sid {
                            w.pin_exported_snapshot(sid)?;
                        }
                        parallel_workers.push(w);
                    }
                }
                let cfg = SyncRunnerConfig {
                    pipeline_id,
                    table_ord: ord,
                    read_mode: ReadMode::SnapshotThenCdc,
                    write_mode: write_mode.clone(),
                    split_target_rows: spec.limits.split_target_rows,
                    drop_policy: spec.sink.drop_policy(),
                    require_exact_once: spec.sink.require_exact_once(),
                    low_fence: Some(eff_low_fence.clone()),
                    fault_hook: SyncFaultHook::None,
                    source_table_id: None,
                };
                let stop_arc = signals.shutdown_flag();
                let (rep, inter) = run_table_snapshot_sync_with_options(
                    &mut *batch_src,
                    &tspec.id,
                    &mut *sink,
                    &mut ckpt_store,
                    Some(eff_low_fence.clone()),
                    &cfg,
                    SnapshotRunOptions {
                        transform: transform.as_deref_mut(),
                        fingerprint: fp_session.as_mut(),
                        stop_flag: Some(&stop_arc),
                        fresh_full_snapshot_if_completed: false,
                        parallel_workers,
                        limiter: Some(Arc::clone(&limiter)),
                        min_split_target_rows: spec.limits.min_split_target_rows,
                        split_target_latency_ms: spec.limits.split_target_latency_ms,
                        max_reorder_bytes: spec.limits.max_txn_mem_bytes,
                    },
                )?;
                backfill_epochs += rep.epochs_committed;
                backfill_splits += rep.splits_committed;
                status.iron_ledger = rep.iron_ledger;
                if inter {
                    status.state = JobRunState::Stopped;
                    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
                    return Ok(JobExitSummary::from_ledger(
                        spec.name.clone(), spec.read_mode.as_str(), JobRunState::Stopped,
                        EXIT_CODE_OK, 0, backfill_epochs, backfill_splits, &status.iron_ledger,
                        started.elapsed().as_millis() as u64,
                    ));
                }
                // Record post-snapshot high_fence when live writes overlapped [low_fence, high_fence].
                if exported_sid.is_none() {
                    if let Ok(post_f) = cdc.fence_cursor() {
                        let hf = post_f.cursor().clone();
                        if hf != eff_low_fence {
                            if let Some(mut c) = ckpt_store.load()? {
                                if let Some(p) = c.state.table_progress.get_mut(&tbl_key) {
                                    p.high_fence = Some(hf);
                                    p.phase = SyncPhase::CatchingUpToFence;
                                }
                                ckpt_store.save(&c)?;
                            }
                        }
                    }
                }
            }
            drop(init_fp_fjall);
        }
    }
    drop(batch_src);

    let fjall_dir = spec.state.checkpoint_dir.join("fjall");
    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open_with_max_undo(
        &fjall_dir,
        spec.limits.fjall_cache_bytes as u64,
        spec.state.retention.retain_checkpoints.max(4),
    )?);
    let voq_cfg = VoqConfig {
        max_txn_mem_bytes: spec.limits.max_txn_mem_bytes,
        max_consecutive_table_errors: spec.limits.max_consecutive_table_errors,
    };
    let mut driver = MultiTableVoqDriver::new(pipeline_id, source_caps, voq_cfg, Arc::clone(&fjall), ckpt_store)?
        .with_drop_policy(spec.sink.drop_policy())
        .with_bubble_transient_disconnects(true)
        .with_table_parallelism(spec.limits.resolved_table_parallelism())
        .with_max_backfill_spill_bytes(spec.limits.resolved_max_backfill_spill_bytes());
    if let Some(guard_cfg) = spec.transform.as_ref().and_then(|t| t.privacy.as_ref()).map(|p| p.guard_config()) {
        driver = driver.with_new_column_guard(guard_cfg);
    }
    if driver.checkpoint().state.global_min_cursor.is_none() && low_fence.is_some() {
        driver.set_initial_safe_cursor(low_fence);
    }

    register_streaming_tables_and_cleanup_orphans(
        spec,
        &matched,
        transform_target.as_ref(),
        host,
        &mut driver,
        &fjall,
        &write_mode,
        pipeline_id,
        status,
    )?;

    let mut resource_guard = ResourceGuard::start(
        spec.limits.resource_guard.clone(),
        &spec.state.checkpoint_dir,
        Some(Arc::clone(&fjall)),
        4,
    );
    let mut bg_backfill = BackgroundBackfillManager::new(limiter);
    status.state = JobRunState::Streaming;
    sync_status_from_driver(status, &driver);
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;

    let mut last_flush = Instant::now();
    let ckpt_interval = Duration::from_millis(spec.state.checkpoint_interval_ms);
    let mut stream_epochs = backfill_epochs;

    loop {
        if signals.poll_shutdown()? {
            break;
        }
        if signals.take_reload()? {
            handle_streaming_reload(
                spec, yaml_source_path, host, &mut *cdc, &mut driver, &mut bg_backfill, &fjall, status,
            );
            publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
        }
        let recover_reqs = signals.take_recover_table_requests()?;
        if !recover_reqs.is_empty() {
            handle_online_recover_requests(
                spec, &recover_reqs, host, &mut *cdc, &mut driver, &mut bg_backfill, &fjall, status,
            );
            publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
        }
        if poll_resource_guard_step(&mut resource_guard, status, webhook)? {
            publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
            thread::sleep(poll_sleep);
            continue;
        }

        let (bg_ep, bg_sp) = poll_background_backfill(&mut *cdc, &mut driver, &mut bg_backfill, webhook, status)?;
        stream_epochs += bg_ep;
        backfill_splits += bg_sp;

        let rep = driver.step_cdc_round(&mut *cdc, spec.limits.max_events_per_round)?;
        stream_epochs += rep.table_epochs_committed as u64;
        if rep.table_epochs_committed > 0
            && spec.compact.as_ref().and_then(|c| c.auto_trigger_small_files).is_some()
        {
            for tid in driver.active_table_ids() {
                let target_tbl = spec.sink.target_table_for(&tid);
                let _ = host.maybe_auto_compact_sink(spec, &target_tbl);
            }
        }
        if !rep.newly_quarantined.is_empty() {
            for qt in &rep.newly_quarantined {
                bg_backfill.complete_task(qt);
            }
        }
        if rep.table_epochs_committed > 0
            || rep.ddl_evolutions_applied > 0
            || !rep.newly_quarantined.is_empty()
            || bg_ep > 0
            || last_flush.elapsed() >= ckpt_interval
        {
            let newly_q: Vec<String> = rep.newly_quarantined.iter().map(TableId::qualified_name).collect();
            sync_status_from_driver(status, &driver);
            webhook.observe_status(status, &newly_q);
            publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
            last_flush = Instant::now();
        }
        if rep.cdc_events_ingested == 0 && rep.table_epochs_committed == 0 && bg_ep == 0 {
            thread::sleep(poll_sleep);
        }
    }

    bg_backfill.shutdown_all();
    let drain_rep = driver.drain_committed_for_shutdown(&mut *cdc)?;
    stream_epochs += drain_rep.table_epochs_committed as u64;
    fjall.flush_durable()?;
    driver.iron_ledger().verify_conservation()?;
    status.state = JobRunState::Stopped;
    sync_status_from_driver(status, &driver);
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;

    Ok(JobExitSummary::from_ledger(
        spec.name.clone(),
        spec.read_mode.as_str(),
        JobRunState::Stopped,
        EXIT_CODE_OK,
        driver.active_table_ids().len(),
        stream_epochs,
        backfill_splits,
        driver.iron_ledger(),
        started.elapsed().as_millis() as u64,
    ))
}
