//! Foreground Streaming Execution Loop (`CdcOnly` / `SnapshotThenCdc`), Autonomous B2.1
//! Backfill + Overlap Handoff, Graceful Shutdown Drain & `< 5ms` `SIGHUP` Hot-Reload
//! (`deltaring-connector::runner::job_stream`).

use std::collections::BTreeMap;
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
use crate::model::{ConnectorError, OpaqueCursor, SyncPhase, TableId, TableSpec};
use crate::runner::backfill_bg::BackgroundBackfillManager;
use crate::runner::checkpoint_store::{FsSyncCheckpointStore, SyncCheckpointStore};
use crate::runner::job_runner::{publish_status, JobConnectorHost};
use crate::runner::job_stream_backfill::run_initial_backfill_tables;
use crate::runner::job_stream_init::{
    compute_stream_resume_floor, discover_matched_tables,
    register_streaming_tables_and_cleanup_orphans, validate_matched_tables,
};
use crate::runner::job_stream_ops::{
    handle_online_recover_requests, handle_streaming_reload, poll_background_backfill,
    poll_resource_guard_step, sync_status_from_driver,
};
use crate::runner::resource_guard::ResourceGuard;
use crate::runner::split_pool::TokenBucketLimiter;
use crate::runner::voq_driver::MultiTableVoqDriver;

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
    let mut table_caps = BTreeMap::new();
    if !matched.is_empty() {
        source_caps.emits_full_before_image = true;
        source_caps.emits_unchanged_large_cols = true;
        for t in &matched {
            let tc = batch_src.table_capabilities(&t.id)?;
            table_caps.insert(t.id.clone(), tc);
            source_caps.supports_cdc &= tc.supports_cdc;
            source_caps.supports_exported_snapshot &= tc.supports_exported_snapshot;
            source_caps.emits_full_before_image &= tc.emits_full_before_image;
            source_caps.emits_unchanged_large_cols &= tc.emits_unchanged_large_cols;
        }
    }

    let existing_ckpt = ckpt_store.load()?;
    let cdc_resume_tables: Vec<TableSpec> = if spec.read_mode == JobReadMode::CdcOnly {
        matched
            .iter()
            .filter(|ts| {
                let key = spec.sink.target_table_for(&ts.id).canonical_key();
                existing_ckpt.as_ref().and_then(|c| c.state.table_progress.get(&key)).is_some_and(|p| {
                    matches!(p.phase, SyncPhase::EnumeratingSplits | SyncPhase::ReconcilingSplit)
                        || (p.phase == SyncPhase::CatchingUpToFence && p.high_fence.is_none())
                })
            })
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let backfill_tables: &[TableSpec] = if spec.read_mode == JobReadMode::SnapshotThenCdc {
        &matched
    } else {
        &cdc_resume_tables
    };
    let (prior_global_cur, allow_global_floor) =
        compute_stream_resume_floor(spec, existing_ckpt.as_ref(), &matched, backfill_tables);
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

    if !backfill_tables.is_empty() {
        let out = run_initial_backfill_tables(
            spec,
            backfill_tables,
            transform_target.as_ref(),
            host,
            &mut *batch_src,
            &mut *cdc,
            signals,
            &mut ckpt_store,
            &limiter,
            prior_global_cur.as_ref(),
            allow_global_floor,
            &write_mode,
            pipeline_id,
            status,
            shared_status,
        )?;
        low_fence = out.low_fence;
        backfill_epochs += out.backfill_epochs;
        backfill_splits += out.backfill_splits;
        if out.interrupted {
            return Ok(JobExitSummary::from_ledger(
                spec.name.clone(),
                spec.read_mode.as_str(),
                JobRunState::Stopped,
                EXIT_CODE_OK,
                0,
                backfill_epochs,
                backfill_splits,
                &status.iron_ledger,
                started.elapsed().as_millis() as u64,
            ));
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
        .with_require_exact_once(spec.sink.require_exact_once())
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
        &table_caps,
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
        let prev_state = status.state;
        if poll_resource_guard_step(&mut resource_guard, status, webhook)? {
            if prev_state != status.state || last_flush.elapsed() >= ckpt_interval {
                publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
                last_flush = Instant::now();
            } else {
                update_shared_status_only(status, shared_status);
            }
            thread::sleep(poll_sleep);
            continue;
        }
        let state_transitioned = prev_state != status.state;

        let prev_active_len = status.active_tables.len();
        let prev_bf_len = status.backfilling_tables.len();
        let prev_q_len = status.quarantined_tables.len();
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
        let membership_changed = driver.active_table_ids().len() != prev_active_len
            || driver.backfilling_table_ids().len() != prev_bf_len
            || driver.quarantined_table_ids().len() != prev_q_len;
        let urgent_disk_write = state_transitioned
            || membership_changed
            || rep.ddl_evolutions_applied > 0
            || !rep.newly_quarantined.is_empty()
            || last_flush.elapsed() >= ckpt_interval;
        if rep.table_epochs_committed > 0 || bg_ep > 0 || urgent_disk_write {
            let newly_q: Vec<String> = rep.newly_quarantined.iter().map(TableId::qualified_name).collect();
            sync_status_from_driver(status, &driver);
            webhook.observe_status(status, &newly_q);
            if urgent_disk_write {
                publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
                last_flush = Instant::now();
            } else {
                update_shared_status_only(status, shared_status);
            }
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

fn update_shared_status_only(status: &mut JobStatus, shared: &Arc<RwLock<JobStatus>>) {
    status.touch_timestamp();
    if let Ok(mut g) = shared.write() {
        *g = status.clone();
    }
}
