//! Streaming Hot-Reload (`SIGHUP`), B2.1 Background Backfill Handoff & `--online` Table Recovery
//! Helpers for `job_stream` (`deltaring-connector::runner::job_stream_ops`).

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use deltaring_state::StateStore;

use crate::job::{
    parse_job_yaml_expanded, redact_secrets, JobReadMode, JobRunState, JobSpec, JobStatus,
    WebhookDispatcher,
};
use crate::model::{ConnectorError, OpaqueCursor, SourceCapabilities, TableId, TableSpec, WriteMode};
use crate::runner::backfill_bg::{BackgroundBackfillManager, BackfillMsg};
use crate::runner::checkpoint_store::FsSyncCheckpointStore;
use crate::runner::job_runner::JobConnectorHost;
use crate::runner::job_stream_init::{
    discover_matched_tables, find_table_by_name, maybe_attach_driver_fingerprint,
    reject_stateful_fresh_rescan, validate_matched_tables,
};
use crate::runner::reconcile_fp_sync::invalidate_table_fingerprint_state;
use crate::runner::resource_guard::ResourceGuard;
use crate::runner::retry::is_transient_error;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::voq_driver::MultiTableVoqDriver;
use crate::source_api::{CursorFence, MultiplexedCdcStream};

pub(crate) fn format_cursor_opt(cur: Option<&OpaqueCursor>) -> Option<String> {
    let c = cur?;
    if let Some(v) = c.to_u64() {
        return Some(format!("{:X}/{:X}", (v >> 32) as u32, v as u32));
    }
    if let Ok(s) = std::str::from_utf8(c.meta_bytes()) {
        if !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic() || b == b' ') {
            return Some(s.to_string());
        }
    }
    if let Ok(s) = std::str::from_utf8(c.raw_bytes()) {
        if !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic() || b == b' ') {
            return Some(s.to_string());
        }
    }
    Some(format!("cursor:{}B", c.raw_bytes().len()))
}

pub(crate) fn sync_status_from_driver(
    status: &mut JobStatus,
    driver: &MultiTableVoqDriver<FsSyncCheckpointStore>,
) {
    status.committed_epoch = driver.checkpoint().committed_epoch;
    status.global_min_cursor = format_cursor_opt(driver.checkpoint().state.global_min_cursor.as_ref());
    status.active_tables = driver.active_table_ids().iter().map(TableId::qualified_name).collect();
    status.quarantined_tables = driver.quarantined_table_ids().iter().map(TableId::qualified_name).collect();
    status.backfilling_tables = driver.backfilling_table_ids().iter().map(TableId::qualified_name).collect();
    status.iron_ledger = driver.iron_ledger().clone();
    status.stage_timings = driver.stage_timings().clone();
    status.checkpoint_mirror = driver.checkpoint_mirror_stats();
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_streaming_reload(
    spec: &JobSpec,
    yaml_source_path: Option<&Path>,
    host: &mut dyn JobConnectorHost,
    cdc: &mut dyn MultiplexedCdcStream,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    bg_backfill: &mut BackgroundBackfillManager,
    fjall: &Arc<dyn StateStore>,
    status: &mut JobStatus,
) {
    let t0 = Instant::now();
    let mut errs: Vec<String> = Vec::new();
    match driver.reload_all_wasm() {
        Ok(Some(gen)) => status.wasm_generation = gen,
        Ok(None) => {}
        Err(e) => errs.push(format!("wasm reload: {e}")),
    }
    if let Some(path) = yaml_source_path {
        if let Err(e) = reload_table_filter(spec, path, host, cdc, driver, bg_backfill, fjall) {
            errs.push(format!("table-filter reload: {e}"));
        }
    }
    status.reload_generation = status.reload_generation.saturating_add(1);
    status.last_reload_latency_us = Some(t0.elapsed().as_micros() as u64);
    status.last_reload_error = if errs.is_empty() {
        None
    } else {
        let secrets = spec.secret_values();
        Some(redact_secrets(&errs.join("; "), &secrets))
    };
    sync_status_from_driver(status, driver);
}

fn reload_table_filter(
    current: &JobSpec,
    yaml_path: &Path,
    host: &mut dyn JobConnectorHost,
    cdc: &mut dyn MultiplexedCdcStream,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    bg_backfill: &mut BackgroundBackfillManager,
    fjall: &Arc<dyn StateStore>,
) -> Result<(), ConnectorError> {
    let raw = fs::read_to_string(yaml_path)?;
    let updated = parse_job_yaml_expanded(&raw)?;
    current.validate_reload_compat(&updated)?;
    if current.transform.as_ref().is_some_and(|t| t.join_route.is_some()) {
        return Ok(());
    }
    let pipeline_id = current.resolved_pipeline_id();
    let write_mode = current.write_mode.parse_write_mode()?;

    let mut src = host.open_batch_source(&current.source, pipeline_id)?;
    let desired = discover_matched_tables(&mut *src, &updated.tables)?;
    let transform_target = validate_matched_tables(current, &desired)?;
    let desired_ids: BTreeSet<TableId> = desired.iter().map(|t| t.id.clone()).collect();
    let registered_ids: BTreeSet<TableId> = driver.all_registered_source_tables().into_iter().collect();

    for removed in registered_ids.difference(&desired_ids) {
        bg_backfill.complete_task(removed);
        driver.unregister_table(removed)?;
    }
    let added: Vec<&TableSpec> = desired.iter().filter(|t| !registered_ids.contains(&t.id)).collect();
    for tspec in added {
        host.validate_cdc_table_add(&current.source, &tspec.id)?;
        let caps = src.table_capabilities(&tspec.id)?;
        if current.read_mode == JobReadMode::SnapshotThenCdc {
            let target_tbl = current.sink.target_table_for(&tspec.id);
            let ord = driver.allocate_table_ordinal(&target_tbl);
            let mut transform = if table_needs_transform(current, transform_target.as_ref(), &tspec.id) {
                host.build_table_transform(current, tspec, ord)?
            } else { None };
            let eff_pk_empty = transform.as_deref_mut().map_or(Ok(tspec.pk_columns.is_empty()), |tr| {
                tr.output_table_spec(tspec).map(|s| s.pk_columns.is_empty())
            })?;
            let is_stateful_tr = transform.as_deref().is_some_and(BatchTransformStage::is_stateful);
            if (tspec.pk_columns.is_empty() || eff_pk_empty || write_mode == WriteMode::Append || is_stateful_tr)
                && !caps.supports_exported_snapshot
            {
                return Err(ConnectorError::PreflightRejected(format!(
                    "SIGHUP add of '{}' in snapshot_then_cdc requires keyed stateless Upsert or exported snapshot",
                    tspec.id.qualified_name()
                )));
            }
            start_background_table_backfill(
                current, tspec, host, cdc, driver, bg_backfill, fjall, write_mode.clone(),
                false, caps, transform,
            )?;
        } else {
            let target_tbl = current.sink.target_table_for(&tspec.id);
            let ord = driver.allocate_table_ordinal(&target_tbl);
            let mut transform = if table_needs_transform(current, transform_target.as_ref(), &tspec.id) {
                host.build_table_transform(current, tspec, ord)?
            } else { None };
            let eff_spec = match transform.as_deref_mut() {
                Some(tr) => tr.output_table_spec(tspec)?,
                None => tspec.clone(),
            };
            let sink = host.open_table_sink(&current.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
            driver.register_table_sink_with_transform_and_caps(tspec.clone(), sink, write_mode.clone(), transform, caps)?;
            cdc.register_table_schema(tspec)?;
            maybe_attach_driver_fingerprint(
                current, driver, fjall, &eff_spec, &target_tbl, ord, caps.emits_full_before_image,
            )?;
        }
    }
    Ok(())
}

/// Starts B2.1 non-blocking background backfill for a newly added or `--online`-recovered table.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start_background_table_backfill(
    spec: &JobSpec, tspec: &TableSpec, host: &mut dyn JobConnectorHost, cdc: &mut dyn MultiplexedCdcStream,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>, bg_backfill: &mut BackgroundBackfillManager,
    fjall: &Arc<dyn StateStore>, write_mode: WriteMode, is_recovery: bool,
    source_caps: SourceCapabilities, mut transform: Option<Box<dyn BatchTransformStage>>,
) -> Result<(), ConnectorError> {
    let pipeline_id = spec.resolved_pipeline_id();
    let fence = cdc.fence_cursor()?;
    let exported_sid = match &fence {
        CursorFence::ExportedSnapshot { snapshot_id, .. } => Some(snapshot_id.clone()),
        CursorFence::DrainedWatermark { .. } => None,
    };
    let eff_spec = match transform.as_deref_mut() {
        Some(tr) => tr.output_table_spec(tspec)?,
        None => tspec.clone(),
    };
    let is_stateful_tr = transform.as_deref().is_some_and(BatchTransformStage::is_stateful);
    if exported_sid.is_none()
        && (tspec.pk_columns.is_empty() || eff_spec.pk_columns.is_empty() || write_mode == WriteMode::Append || is_stateful_tr)
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "background backfill of '{}' without exported snapshot requires keyed stateless Upsert",
            tspec.id.qualified_name()
        )));
    }
    let target_tbl = spec.sink.target_table_for(&tspec.id);
    let cur_ep = driver.checkpoint().table_epochs.get(&target_tbl.canonical_key()).copied().unwrap_or(0);
    reject_stateful_fresh_rescan(
        if is_recovery { "online recover-table" } else { "background backfill" },
        &tspec.id, transform.as_deref(), cur_ep,
    )?;
    let low_fence = fence.cursor().clone();
    // Open enumerator + parallel workers and pin exported snapshot BEFORE mutating driver/CDC.
    let mut enumerator = host.open_batch_source(&spec.source, pipeline_id)?;
    if let Some(ref sid) = exported_sid { enumerator.pin_exported_snapshot(sid)?; }
    let eff_p = if spec.limits.snapshot_parallelism > 1 && !tspec.pk_columns.is_empty() {
        spec.limits.snapshot_parallelism
    } else { 1 };
    let mut workers = Vec::new();
    if eff_p > 1 {
        for _ in 0..eff_p {
            let mut w = host.open_batch_source(&spec.source, pipeline_id)?;
            if let Some(ref sid) = exported_sid { w.pin_exported_snapshot(sid)?; }
            workers.push(w);
        }
    }

    let ord = driver.allocate_table_ordinal(&target_tbl);
    let mut attached_eff_spec = None;
    if is_recovery {
        invalidate_table_fingerprint_state(
            &spec.state.checkpoint_dir, ord, spec.reconcile.vnode_buckets, Some(fjall.as_ref()),
        )?;
        let _ = driver.prepare_table_for_online_recovery_with_caps(tspec.clone(), transform, Some(source_caps))?;
    } else {
        let sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
        driver.register_table_sink_with_transform_and_caps(tspec.clone(), sink, write_mode, transform, source_caps)?;
        if driver.quarantined_table_ids().contains(&tspec.id) { return Ok(()); }
        attached_eff_spec = Some(eff_spec);
    }
    let setup_res = (|| -> Result<(), ConnectorError> {
        if let Some(ref eff_spec) = attached_eff_spec {
            maybe_attach_driver_fingerprint(
                spec, driver, fjall, eff_spec, &target_tbl, ord, source_caps.emits_full_before_image,
            )?;
        }
        cdc.register_table_schema(tspec)?;
        driver.begin_table_backfill_with_recovery(&tspec.id, low_fence.clone(), is_recovery)
    })();
    if let Err(e) = setup_res {
        if !is_recovery { let _ = driver.unregister_table(&tspec.id); }
        return Err(e);
    }
    if let Err(e) = bg_backfill.spawn_table_backfill_with_flags(
        tspec.clone(), low_fence, enumerator, workers, None, spec.limits.min_split_target_rows,
        spec.limits.split_target_rows, spec.limits.split_target_latency_ms, spec.limits.max_txn_mem_bytes,
        is_recovery, exported_sid.is_some(),
    ) {
        let _ = driver.fail_table_backfill(&tspec.id, format!("spawn background backfill failed: {e}"));
        if !is_recovery { let _ = driver.unregister_table(&tspec.id); }
        return Err(e);
    }
    Ok(())
}

/// Drains ready background backfill messages on the single-writer main loop.
pub(crate) fn poll_background_backfill(
    cdc: &mut dyn MultiplexedCdcStream,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    bg_backfill: &mut BackgroundBackfillManager,
    webhook: &mut WebhookDispatcher,
    status: &mut JobStatus,
) -> Result<(u64, usize), ConnectorError> {
    let (mut epochs, mut splits) = (0u64, 0usize);
    for _ in 0..4 {
        let Some(msg) = bg_backfill.try_recv() else { break };
        match msg {
            BackfillMsg::Chunk { table, split_desc, next_cursor, batches } => {
                if let Some(lf) = bg_backfill.low_fence_of(&table).cloned() {
                    let is_rec = bg_backfill.is_recovery_of(&table);
                    if let Err(e) = driver.commit_backfill_chunk_for_recovery(&table, split_desc, next_cursor, batches, &lf, is_rec) {
                        if is_transient_error(&e) && driver.has_pending_w2_for_source(&table) { return Err(e); }
                        driver.fail_table_backfill(&table, format!("background backfill commit failed: {e}"))?;
                        bg_backfill.complete_task(&table);
                        sync_status_from_driver(status, driver);
                        webhook.observe_status(status, &[table.qualified_name()]);
                    } else { (epochs, splits) = (epochs + 1, splits + 1); }
                }
            }
            BackfillMsg::Finished { table, .. } => {
                if let Some(lf) = bg_backfill.low_fence_of(&table).cloned() {
                    let (is_rec, used_exp) = (bg_backfill.is_recovery_of(&table), bg_backfill.used_exported_snapshot_of(&table));
                    let hf = if used_exp { Some(lf.clone()) } else { Some(cdc.fence_cursor()?.cursor().clone()) };
                    if let Err(e) = driver.complete_table_backfill_with_recovery(&table, lf, hf, is_rec) {
                        driver.fail_table_backfill(&table, format!("background backfill finalize failed: {e}"))?;
                        bg_backfill.complete_task(&table);
                        sync_status_from_driver(status, driver);
                        webhook.observe_status(status, &[table.qualified_name()]);
                        continue;
                    }
                }
                bg_backfill.complete_task(&table);
            }
            BackfillMsg::Failed { table, error } => {
                driver.fail_table_backfill(&table, format!("background backfill failed: {error}"))?;
                bg_backfill.complete_task(&table);
                sync_status_from_driver(status, driver);
                webhook.observe_status(status, &[table.qualified_name()]);
            }
        }
    }
    Ok((epochs, splits))
}

/// Handles `--online` `recover_table.trigger` requests for quarantined tables.
#[allow(clippy::too_many_arguments)]
pub(crate) fn handle_online_recover_requests(
    spec: &JobSpec, requests: &[String], host: &mut dyn JobConnectorHost, cdc: &mut dyn MultiplexedCdcStream,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>, bg_backfill: &mut BackgroundBackfillManager,
    fjall: &Arc<dyn StateStore>, status: &mut JobStatus,
) {
    if requests.is_empty() { return; }
    let pipeline_id = spec.resolved_pipeline_id();
    let secrets = spec.secret_values();
    let write_mode = match spec.write_mode.parse_write_mode() {
        Ok(m) => m,
        Err(e) => {
            status.last_reload_error = Some(redact_secrets(&format!("online recover write_mode: {e}"), &secrets));
            return;
        }
    };
    let mut src = match host.open_batch_source(&spec.source, pipeline_id) {
        Ok(s) => s,
        Err(e) => {
            status.last_reload_error = Some(redact_secrets(&format!("online recover open_batch_source: {e}"), &secrets));
            return;
        }
    };
    let matched = match discover_matched_tables(&mut *src, &spec.tables) {
        Ok(m) => m,
        Err(e) => { status.last_reload_error = Some(redact_secrets(&format!("online recover discover_tables: {e}"), &secrets)); return; }
    };
    let transform_target = match validate_matched_tables(spec, &matched) {
        Ok(t) => t,
        Err(e) => { status.last_reload_error = Some(redact_secrets(&format!("online recover validate_tables: {e}"), &secrets)); return; }
    };
    for req in requests {
        let Some(tspec) = find_table_by_name(&matched, req) else { continue; };
        if !driver.quarantined_table_ids().contains(&tspec.id) { continue; }
        let caps = match src.table_capabilities(&tspec.id) {
            Ok(c) => c,
            Err(e) => { status.last_reload_error = Some(redact_secrets(&format!("online recover '{req}': {e}"), &secrets)); continue; }
        };
        let target_tbl = spec.sink.target_table_for(&tspec.id);
        let ord = driver.allocate_table_ordinal(&target_tbl);
        let transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
            match host.build_table_transform(spec, tspec, ord) {
                Ok(t) => t,
                Err(e) => { status.last_reload_error = Some(redact_secrets(&format!("online recover '{req}': {e}"), &secrets)); continue; }
            }
        } else { None };
        if let Err(e) = start_background_table_backfill(
            spec, tspec, host, cdc, driver, bg_backfill, fjall, write_mode.clone(), true, caps, transform,
        ) {
            status.last_reload_error = Some(redact_secrets(&format!("online recover '{req}': {e}"), &secrets));
        }
    }
    sync_status_from_driver(status, driver);
}

/// Polls [`ResourceGuard`] and updates `status` RSS/disk metrics + `PausedBackpressure` state.
/// Returns `true` when upstream ingestion must pause (either `>= 88%` RSS freeze or disk-full).
pub(crate) fn poll_resource_guard_step(
    guard: &mut ResourceGuard,
    status: &mut JobStatus,
    webhook: &mut WebhookDispatcher,
) -> Result<bool, ConnectorError> {
    let snap = guard.poll()?;
    status.rss_bytes = snap.rss_bytes;
    status.rss_limit_bytes = snap.rss_limit_bytes;
    status.disk_free_bytes = snap.disk_free_bytes;
    let paused = guard.should_pause_ingestion();
    if paused {
        let transitioned = status.state != JobRunState::PausedBackpressure;
        status.state = JobRunState::PausedBackpressure;
        if transitioned {
            webhook.observe_status(status, &[]);
        }
    } else if status.state == JobRunState::PausedBackpressure {
        status.state = JobRunState::Streaming;
    }
    Ok(paused)
}

/// Resolves whether a matched table should receive a transform stage under `spec.transform`.
pub fn table_needs_transform(
    spec: &JobSpec,
    transform_target: Option<&TableId>,
    table: &TableId,
) -> bool {
    if transform_target == Some(table) {
        return true;
    }
    spec.transform.as_ref().is_some_and(|tr| tr.privacy.is_some())
}
