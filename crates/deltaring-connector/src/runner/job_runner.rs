//! Unified Single-Job Execution Entry Point, B2.3 Jittered Reconnect Loop, B6.1 Observability
//! Hooks & Batch Runner (`deltaring-connector::runner::job_runner`).

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use deltaring_ring::pin_compute_thread;
use deltaring_state::{
    CheckpointFs, FjallStateStore, LocalCheckpointFs, MirroredCheckpointFs, StateStore,
};

use crate::job::{
    redact_secrets, write_status_atomic, JobControlSignals, JobExitSummary, JobRunState, JobSpec,
    JobStatus, MetricsHttpServer, SinkConfig, SourceConfig, WebhookDispatcher,
    EXIT_CODE_INTERRUPTED, EXIT_CODE_OK,
};
use crate::model::{ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId, TableSpec};
use crate::runner::c2_guard::enforce_job_new_column_guard_with_store;
use crate::runner::checkpoint_gc::{AsyncCheckpointReaper, SyncManifestRetention};
use crate::runner::checkpoint_store::{FsSyncCheckpointStore, SyncCheckpointStore};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_stream::run_streaming_job;
pub(crate) use crate::runner::job_stream_init::{
    allocate_or_load_table_ord, discover_matched_tables, reject_stateful_fresh_rescan,
    validate_matched_tables,
};
pub(crate) use crate::runner::job_stream_ops::table_needs_transform;
use crate::runner::pipeline_runner::{SyncFaultHook, SyncRunnerConfig};
use crate::runner::recover::acquire_daemon_lock;
use crate::runner::retry::{is_transient_error, sleep_interruptible, RetryPolicy};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::snapshot_runner::{run_table_snapshot_sync_with_options, SnapshotRunOptions};
use crate::runner::split_pool::TokenBucketLimiter;
use crate::runner::voq_driver::ManagedTableSink;
use crate::source_api::{ManagedBatchSource, MultiplexedCdcStream};

/// Host connector & transform factory injected by L2/L3 (`deltaring-connectors` + `bins/deltaringd`).
pub trait JobConnectorHost {
    fn open_batch_source(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError>;

    fn open_cdc_stream(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError>;

    fn open_table_sink(
        &mut self,
        cfg: &SinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError>;

    /// Opens a sink endpoint as a read-only [`ManagedBatchSource`] for C1 reconciliation.
    fn open_sink_as_batch_source(
        &mut self,
        _cfg: &SinkConfig,
        _target_table: &TableId,
        _pk_columns: &[String],
        _pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Err(ConnectorError::InvalidInput(
            "this sink connector does not support readback for reconciliation".into(),
        ))
    }

    fn validate_cdc_table_add(
        &mut self,
        _cfg: &SourceConfig,
        _table: &TableId,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn build_table_transform(
        &mut self,
        spec: &JobSpec,
        table: &TableSpec,
        table_ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError>;

    /// Builds a shared stateful transform stage for a 2-table `route_to_table` streaming join.
    fn build_join_transform(
        &mut self,
        _spec: &JobSpec,
        _left: &TableSpec,
        _right: &TableSpec,
        _sink_ord: u32,
    ) -> Result<Box<dyn BatchTransformStage>, ConnectorError> {
        Err(ConnectorError::InvalidInput(
            "host does not support 2-table join_route transform".into(),
        ))
    }

    /// Optional low-priority post-commit Iceberg small-file compaction trigger between epochs (C4).
    fn maybe_auto_compact_sink(
        &mut self,
        _spec: &JobSpec,
        _target_table: &TableId,
    ) -> Result<bool, ConnectorError> {
        Ok(false)
    }

    /// Optional S2 secondary checkpoint mirror backend (`dir`, explicit `s3`, or sink S3).
    fn open_checkpoint_mirror_fs(
        &mut self,
        spec: &JobSpec,
        sub_prefix: &str,
    ) -> Result<Option<Arc<dyn CheckpointFs>>, ConnectorError> {
        let Some(ref m) = spec.state.checkpoint_mirror else {
            return Ok(None);
        };
        if let Some(ref dir) = m.dir {
            let target = if sub_prefix.is_empty() { dir.clone() } else { dir.join(sub_prefix) };
            return Ok(Some(Arc::new(LocalCheckpointFs::new(target))));
        }
        Ok(None)
    }
}

pub(crate) fn publish_status(
    checkpoint_dir: &Path,
    status: &mut JobStatus,
    shared: &Arc<RwLock<JobStatus>>,
) -> Result<(), ConnectorError> {
    write_status_atomic(checkpoint_dir, status)?;
    if let Ok(mut g) = shared.write() {
        *g = status.clone();
    }
    Ok(())
}

pub struct JobRunner;

impl JobRunner {
    /// Executes a validated [`JobSpec`] end-to-end with B2.3 jittered backoff reconnect and
    /// optional B6.1 sync HTTP `/metrics` + anomaly Webhook.
    pub fn run(
        spec: &JobSpec,
        yaml_source_path: Option<&Path>,
        host: &mut dyn JobConnectorHost,
        signals: &JobControlSignals,
    ) -> Result<JobExitSummary, ConnectorError> {
        spec.validate()?;
        let _daemon_lock = acquire_daemon_lock(&spec.state.checkpoint_dir)?;
        if let Some(core_id) = spec.limits.cpu_pin_core {
            if !pin_compute_thread(core_id) {
                return Err(ConnectorError::InvalidInput(format!("failed to pin compute thread to cpu_pin_core={core_id}")));
            }
        }
        let started = Instant::now();
        let pipeline_id = spec.resolved_pipeline_id();
        let secrets: Vec<String> = spec.secret_values().into_iter().map(str::to_string).collect();
        let retry_policy = RetryPolicy::new(
            spec.limits.max_retry_attempts, spec.limits.retry_initial_backoff_ms, spec.limits.retry_max_backoff_ms,
        );
        let mut status = JobStatus::new(spec.name.clone(), pipeline_id, spec.read_mode.as_str(), JobRunState::Starting);
        let shared_status = Arc::new(RwLock::new(status.clone()));
        publish_status(&spec.state.checkpoint_dir, &mut status, &shared_status)?;

        let _metrics_srv = match spec.observability.metrics_bind.as_deref() {
            Some(bind) => Some(MetricsHttpServer::start(bind, Arc::clone(&shared_status))?),
            None => None,
        };
        let mut webhook = WebhookDispatcher::try_from_config(&spec.observability)?;
        let _ = SyncManifestRetention::sweep_stray_tmp_files(&spec.state.checkpoint_dir);
        let reaper = Arc::new(AsyncCheckpointReaper::spawn());

        let mut consecutive_retries = 0u32;
        loop {
            let mut ckpt_store = FsSyncCheckpointStore::new(&spec.state.checkpoint_dir)?
                .with_dlq_dir(spec.state.resolved_dlq_dir())
                .with_max_dlq_bytes(spec.state.max_dlq_bytes)
                .with_retain_checkpoints(spec.state.retention.retain_checkpoints)
                .with_reaper(Arc::clone(&reaper))
                .with_secrets(secrets.clone());
            if let Some(mirror_fs) = host.open_checkpoint_mirror_fs(spec, "")? {
                let policy = spec.state.checkpoint_mirror.as_ref().map_or_else(Default::default, |m| m.on_mirror_error);
                let primary: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(&spec.state.checkpoint_dir));
                ckpt_store = ckpt_store.with_checkpoint_fs(Arc::new(MirroredCheckpointFs::new(primary, mirror_fs, policy)));
            }
            let epoch_before = ckpt_store.load()?.map_or(0, |c| c.committed_epoch);

            let run_res = if spec.read_mode.is_streaming() {
                run_streaming_job(
                    spec, yaml_source_path, host, signals, ckpt_store, &mut status,
                    &shared_status, &mut webhook, started,
                )
            } else {
                run_batch_job(
                    spec, host, signals, ckpt_store, &mut status, &shared_status, &mut webhook, started,
                )
            };

            match run_res {
                Ok(summary) => return Ok(summary),
                Err(err) => {
                    let epoch_after = FsSyncCheckpointStore::new(&spec.state.checkpoint_dir)
                        .ok()
                        .and_then(|s| s.load().ok().flatten())
                        .map_or(epoch_before, |c| c.committed_epoch);
                    if epoch_after > epoch_before {
                        consecutive_retries = 0;
                    }
                    let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
                    let scrubbed = redact_secrets(&err.to_string(), &secret_refs);

                    if is_transient_error(&err) && consecutive_retries < retry_policy.max_attempts {
                        let delay = retry_policy.backoff_for_attempt(
                            consecutive_retries,
                            epoch_after ^ u64::from(pipeline_id),
                        );
                        consecutive_retries += 1;
                        status.reconnect_count = status.reconnect_count.saturating_add(1);
                        status.state = JobRunState::Reconnecting;
                        status.last_error = Some(scrubbed);
                        let _ = publish_status(&spec.state.checkpoint_dir, &mut status, &shared_status);
                        if sleep_interruptible(delay, signals)? {
                            status.state = JobRunState::Interrupted;
                            let _ = publish_status(&spec.state.checkpoint_dir, &mut status, &shared_status);
                            return Ok(JobExitSummary::from_ledger(
                                spec.name.clone(), spec.read_mode.as_str(), JobRunState::Interrupted,
                                EXIT_CODE_INTERRUPTED, 0, 0, 0, &status.iron_ledger,
                                started.elapsed().as_millis() as u64,
                            ));
                        }
                        continue;
                    }

                    status.state = JobRunState::Failed;
                    status.last_error = Some(scrubbed.clone());
                    let _ = publish_status(&spec.state.checkpoint_dir, &mut status, &shared_status);
                    return Err(match err {
                        ConnectorError::InvalidInput(_) => ConnectorError::InvalidInput(scrubbed),
                        ConnectorError::PreflightRejected(_) => ConnectorError::PreflightRejected(scrubbed),
                        ConnectorError::Transport(_) => ConnectorError::Transport(scrubbed),
                        _ => ConnectorError::Protocol(scrubbed),
                    });
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_batch_job(
    spec: &JobSpec,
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
    let read_mode = spec.read_mode.into_read_mode();
    let mut source = host.open_batch_source(&spec.source, pipeline_id)?;
    let matched = discover_matched_tables(&mut *source, &spec.tables)?;
    let transform_target = validate_matched_tables(spec, &matched)?;

    let fp_fjall: Option<Arc<dyn StateStore>> =
        if spec.reconcile.track_fingerprints && spec.reconcile.key_tracked_fingerprints {
            let fjall_dir = spec.state.checkpoint_dir.join("fjall");
            Some(Arc::new(FjallStateStore::open(
                &fjall_dir,
                spec.limits.fjall_cache_bytes as u64,
            )?))
        } else {
            None
        };

    status.state = JobRunState::Backfilling;
    status.active_tables = matched.iter().map(|t| t.id.qualified_name()).collect();
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;

    let limiter = Arc::new(TokenBucketLimiter::new(
        spec.limits.max_rows_per_sec,
        spec.limits.max_bytes_per_sec,
    ));
    let (mut total_epochs, mut total_splits, mut tables_done, mut interrupted) = (0u64, 0usize, 0usize, false);
    for tspec in &matched {
        if signals.poll_shutdown()? {
            interrupted = true;
            break;
        }
        let target_tbl = spec.sink.target_table_for(&tspec.id);
        let ord = allocate_or_load_table_ord(&mut ckpt_store, pipeline_id, &target_tbl)?;
        let mut transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
            host.build_table_transform(spec, tspec, ord)?
        } else { None };
        let (tbl_key, ck_pre) = (target_tbl.canonical_key(), ckpt_store.load()?);
        let fresh = read_mode == ReadMode::FullSnapshot
            && ck_pre.as_ref().and_then(|c| c.state.table_progress.get(&tbl_key))
                .is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming));
        let cur_ep = ck_pre.as_ref().and_then(|c| c.table_epochs.get(&tbl_key).copied()).unwrap_or(0);
        if fresh {
            reject_stateful_fresh_rescan("fresh full_snapshot re-run", &tspec.id, transform.as_deref(), cur_ep)?;
        }
        enforce_job_new_column_guard_with_store(
            spec, &tspec.id, tspec.schema.as_ref(), &mut ckpt_store, pipeline_id, transform.as_mut(),
        )?;
        let eff_spec = match transform.as_deref_mut() {
            Some(tr) => tr.output_table_spec(tspec)?,
            None => tspec.clone(),
        };
        let mut sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
        let mut fp_session = if spec.reconcile.track_fingerprints {
            let fp = if fresh {
                TableFingerprintSession::open_fresh(
                    &spec.state.checkpoint_dir, ord, &eff_spec, spec.reconcile.vnode_buckets,
                    fp_fjall.clone(), spec.reconcile.checksum_columns.clone(),
                )?
            } else {
                TableFingerprintSession::open_or_init(
                    &spec.state.checkpoint_dir, ord, cur_ep, &eff_spec, spec.reconcile.vnode_buckets,
                    fp_fjall.clone(), spec.reconcile.checksum_columns.clone(),
                )?
            };
            fp.is_enabled().then_some(fp)
        } else { None };

        let mut parallel_workers = Vec::new();
        let single_conn_snap_clamp = read_mode == ReadMode::FullSnapshot
            && (matches!(&spec.source, SourceConfig::Mysql { .. }) || matches!(&spec.source, SourceConfig::Mssql(m) if m.snapshot_isolation));
        if spec.limits.snapshot_parallelism > 1 && !tspec.pk_columns.is_empty() && !single_conn_snap_clamp {
            for _ in 0..spec.limits.snapshot_parallelism {
                parallel_workers.push(host.open_batch_source(&spec.source, pipeline_id)?);
            }
        }
        let cfg = SyncRunnerConfig {
            pipeline_id, table_ord: ord, read_mode, write_mode: write_mode.clone(),
            split_target_rows: spec.limits.split_target_rows, drop_policy: spec.sink.drop_policy(),
            require_exact_once: spec.sink.require_exact_once(), low_fence: None,
            fault_hook: SyncFaultHook::None, source_table_id: None,
        };
        let stop_arc = signals.shutdown_flag();
        let (rep, table_interrupted) = run_table_snapshot_sync_with_options(
            &mut *source, &tspec.id, &mut *sink, &mut ckpt_store, None, &cfg,
            SnapshotRunOptions {
                transform: transform.as_deref_mut(), fingerprint: fp_session.as_mut(),
                stop_flag: Some(&stop_arc),
                fresh_full_snapshot_if_completed: read_mode == ReadMode::FullSnapshot,
                parallel_workers, limiter: Some(Arc::clone(&limiter)),
                min_split_target_rows: spec.limits.min_split_target_rows,
                split_target_latency_ms: spec.limits.split_target_latency_ms,
                max_reorder_bytes: spec.limits.max_txn_mem_bytes,
            },
        )?;
        total_epochs += rep.epochs_committed;
        total_splits += rep.splits_committed;
        status.iron_ledger = rep.iron_ledger;
        status.committed_epoch = ckpt_store.load()?.map_or(0, |c| c.committed_epoch);
        if let Some(ref tr) = transform {
            status.wasm_generation = status.wasm_generation.max(tr.wasm_generation());
        }
        webhook.observe_status(status, &[]);
        if table_interrupted {
            interrupted = true;
            break;
        }
        tables_done += 1;
        if spec.compact.as_ref().and_then(|c| c.auto_trigger_small_files).is_some() {
            let _ = host.maybe_auto_compact_sink(spec, &target_tbl);
        }
        publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
    }

    status.iron_ledger.verify_conservation()?;
    let (final_state, exit_code) = if interrupted {
        (JobRunState::Interrupted, EXIT_CODE_INTERRUPTED)
    } else {
        (JobRunState::Completed, EXIT_CODE_OK)
    };
    status.state = final_state;
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
    Ok(JobExitSummary::from_ledger(
        spec.name.clone(),
        spec.read_mode.as_str(),
        final_state,
        exit_code,
        tables_done,
        total_epochs,
        total_splits,
        &status.iron_ledger,
        started.elapsed().as_millis() as u64,
    ))
}
