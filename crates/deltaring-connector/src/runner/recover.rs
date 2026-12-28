//! Quarantined Table Single-Table Recovery (`B2.4`) & Live-Daemon Fjall OS Lock Guard.

use std::fs::{self, File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use deltaring_state::{
    write_file_atomic, CheckpointFs, FjallStateStore, LocalCheckpointFs, MirroredCheckpointFs,
};
use serde::Serialize;

use crate::job::{
    write_status_atomic, JobControlSignals, JobReadMode, JobRunState, JobSpec, JobStatus,
};
use crate::model::{ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableSyncProgress, WriteMode};
use crate::runner::c2_guard::enforce_job_new_column_guard_on_ckpt;
use crate::runner::checkpoint_store::{FsSyncCheckpointStore, SyncCheckpointStore};
use crate::runner::fingerprint_delta::fingerprint_bucket_delta_path;
use crate::runner::fingerprint_io::{
    fingerprint_delta_path, fingerprint_file_path, fingerprint_staged_path,
};
use crate::runner::job_runner::{
    discover_matched_tables, table_needs_transform, validate_matched_tables, JobConnectorHost,
};
use crate::runner::job_stream_init::{
    reject_join_route, reject_stateful_fresh_rescan, resolve_recover_global_cursor,
};
use crate::runner::reconcile_fp_sync::invalidate_table_fingerprint_state;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::pipeline_runner::{recover_table_crash_window, SyncFaultHook, SyncRunnerConfig};
use crate::runner::snapshot_runner::{run_table_snapshot_sync_with_options, SnapshotRunOptions};
use crate::runner::split_pool::TokenBucketLimiter;

/// Acquires an OS-kernel-managed exclusive lock on `<checkpoint_dir>/daemon.lock`
/// (`flock` on Unix / `share_mode(0)` on Windows; auto-released by the OS kernel on `SIGKILL`).
pub fn acquire_daemon_lock(checkpoint_dir: &Path) -> Result<File, ConnectorError> {
    fs::create_dir_all(checkpoint_dir)?;
    let lock_path = checkpoint_dir.join("daemon.lock");
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(0)
            .open(&lock_path)
            .map_err(|e| {
                ConnectorError::PreflightRejected(format!(
                    "checkpoint '{}' is locked by an already running deltaring daemon ({e}); stop it or pass --online",
                    checkpoint_dir.display()
                ))
            })?
    };
    #[cfg(not(windows))]
    let file = {
        let f = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&lock_path)?;
        f.try_lock().map_err(|e| {
            ConnectorError::PreflightRejected(format!(
                "checkpoint '{}' is locked by an already running deltaring daemon ({e}); stop it or pass --online",
                checkpoint_dir.display()
            ))
        })?;
        f
    };
    Ok(file)
}

/// Acquires the OS-kernel exclusive lock on `<checkpoint_dir>/daemon.lock`, verifies no live
/// daemon holds the Fjall store, and returns the lock [`File`] so offline writers hold it until completion.
pub fn acquire_daemon_lock_and_probe_fjall(checkpoint_dir: &Path) -> Result<File, ConnectorError> {
    let lock = acquire_daemon_lock(checkpoint_dir)?;
    let fjall_dir = checkpoint_dir.join("fjall");
    if fjall_dir.exists() {
        let store = FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).map_err(|e| {
            ConnectorError::PreflightRejected(format!(
                "checkpoint '{}' appears locked by an already running deltaring daemon ({e}); stop it or pass --online",
                checkpoint_dir.display()
            ))
        })?;
        drop(store);
    }
    Ok(lock)
}

/// Verifies no live streaming `deltaringd` holds `<checkpoint_dir>` via OS kernel lock
/// (`daemon.lock` + `fjall` directory probe, auto-released by OS kernel on `SIGKILL`).
pub fn ensure_no_live_daemon_lock(checkpoint_dir: &Path) -> Result<(), ConnectorError> {
    let _lock = acquire_daemon_lock_and_probe_fjall(checkpoint_dir)?;
    Ok(())
}

/// Opens an [`FsSyncCheckpointStore`] configured with `dlq_dir`, `max_dlq_bytes`,
/// `retain_checkpoints`, secret redaction, and optional S2 [`MirroredCheckpointFs`].
pub fn open_job_checkpoint_store(
    spec: &JobSpec,
    host: &mut dyn JobConnectorHost,
) -> Result<FsSyncCheckpointStore, ConnectorError> {
    let secrets: Vec<String> = spec.secret_values().into_iter().map(str::to_string).collect();
    let mut store = FsSyncCheckpointStore::new(&spec.state.checkpoint_dir)?
        .with_dlq_dir(spec.state.resolved_dlq_dir())
        .with_max_dlq_bytes(spec.state.max_dlq_bytes)
        .with_retain_checkpoints(spec.state.retention.retain_checkpoints)
        .with_secrets(secrets);
    if let Some(mirror_fs) = host.open_checkpoint_mirror_fs(spec, "")? {
        let policy = spec
            .state
            .checkpoint_mirror
            .as_ref()
            .map_or_else(Default::default, |m| m.on_mirror_error);
        let primary: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(&spec.state.checkpoint_dir));
        store = store.with_checkpoint_fs(Arc::new(MirroredCheckpointFs::new(primary, mirror_fs, policy)));
    }
    Ok(store)
}

/// Removes persisted and staged fingerprint files (`fingerprints/t{ord}.*`) after out-of-band
/// table mutations (offline recovery or DLQ replay) so startup never trusts stale buckets.
pub fn clear_table_fingerprint_files(checkpoint_dir: &Path, table_ord: u32) {
    let _ = fs::remove_file(fingerprint_file_path(checkpoint_dir, table_ord));
    let _ = fs::remove_file(fingerprint_bucket_delta_path(checkpoint_dir, table_ord));
    let _ = fs::remove_file(fingerprint_staged_path(checkpoint_dir, table_ord));
    let _ = fs::remove_file(fingerprint_delta_path(checkpoint_dir, table_ord));
}

/// Signals a running streaming job to recover a quarantined table via `<checkpoint_dir>/recover_table.trigger`.
pub fn request_online_table_recovery(
    checkpoint_dir: &Path,
    table_name: &str,
) -> Result<(), ConnectorError> {
    if table_name.trim().is_empty() {
        return Err(ConnectorError::InvalidInput("--table must be non-empty".into()));
    }
    let path = checkpoint_dir.join("recover_table.trigger");
    write_file_atomic(&path, format!("{}\n", table_name.trim()).as_bytes())?;
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct RecoverTableReport {
    pub job_name: String,
    pub table: String,
    pub target_table: String,
    pub epochs_committed: u64,
    pub splits_committed: usize,
    pub admitted_cursor: Option<String>,
    pub ledger_balanced: bool,
}

/// Offline single-table recovery of a `Quarantined` table (`B2.4`), re-syncing ONLY the target
/// table at `low_fence >= global_min_cursor` and re-admitting it cleanly without touching healthy tables.
pub fn recover_quarantined_table(
    spec: &JobSpec,
    host: &mut dyn JobConnectorHost,
    table_arg: &str,
    force: bool,
    signals: &JobControlSignals,
) -> Result<RecoverTableReport, ConnectorError> {
    spec.validate()?;
    reject_join_route("offline recover-table", spec)?;
    let _daemon_lock = acquire_daemon_lock_and_probe_fjall(&spec.state.checkpoint_dir)?;
    let pipeline_id = spec.resolved_pipeline_id();
    let write_mode = spec.write_mode.parse_write_mode()?;
    let mut ckpt_store = open_job_checkpoint_store(spec, host)?;

    let mut ckpt = ckpt_store.load()?.ok_or_else(|| {
        ConnectorError::PreflightRejected("no existing sync_manifest.json found in checkpoint_dir".into())
    })?;
    if ckpt.pipeline_id != pipeline_id {
        return Err(ConnectorError::InvalidInput(format!(
            "checkpoint pipeline_id {} mismatches job {}",
            ckpt.pipeline_id, pipeline_id
        )));
    }

    let mut source = host.open_batch_source(&spec.source, pipeline_id)?;
    let matched = discover_matched_tables(&mut *source, &spec.tables)?;
    let transform_target = validate_matched_tables(spec, &matched)?;
    let tspec = matched
        .iter()
        .find(|t| {
            t.id.qualified_name() == table_arg
                || format!("{}.{}", t.id.namespace, t.id.name) == table_arg
                || t.id.name == table_arg
        })
        .ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "table '{table_arg}' does not match any discovered table in job '{}'",
                spec.name
            ))
        })?
        .clone();

    let target_tbl = spec.sink.target_table_for(&tspec.id);
    let tbl_key = target_tbl.canonical_key();
    let is_quarantined = ckpt
        .state
        .table_progress
        .get(&tbl_key)
        .is_some_and(|p| matches!(p.phase, SyncPhase::Quarantined { .. }));
    if !is_quarantined && !force {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}' is not in Quarantined state (pass --force to re-sync anyway)",
            tspec.id.qualified_name()
        )));
    }

    let preserved_global = ckpt.state.global_min_cursor.clone();
    let mut low_fence: Option<OpaqueCursor> = preserved_global.clone();
    let mut exported_snap_id: Option<String> = None;
    let mut cdc_opt = if spec.read_mode.is_streaming() {
        let poll = Duration::from_millis(spec.state.poll_interval_ms);
        let mut cdc = host.open_cdc_stream(
            &spec.source, pipeline_id, std::slice::from_ref(&tspec), preserved_global.as_ref(), poll,
        )?;
        let fence = cdc.fence_cursor()?;
        if let crate::source_api::CursorFence::ExportedSnapshot { ref snapshot_id, .. } = fence {
            exported_snap_id = Some(snapshot_id.clone());
        }
        low_fence = Some(fence.cursor().clone());
        Some(cdc)
    } else {
        None
    };

    let ord = ckpt.allocate_table_ordinal(&tbl_key);
    let mut transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
        host.build_table_transform(spec, &tspec, ord)?
    } else {
        None
    };
    let cur_table_epoch = ckpt.table_epochs.get(&tbl_key).copied().unwrap_or(0);
    reject_stateful_fresh_rescan("offline recover-table", &tspec.id, transform.as_deref(), cur_table_epoch)?;
    let eff_spec = match transform.as_deref_mut() {
        Some(tr) => tr.output_table_spec(&tspec)?,
        None => tspec.clone(),
    };
    if spec.read_mode.is_streaming()
        && exported_snap_id.is_none()
        && (tspec.pk_columns.is_empty()
            || eff_spec.pk_columns.is_empty()
            || write_mode == WriteMode::Append
            || transform.as_deref().is_some_and(BatchTransformStage::is_stateful))
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "offline recover-table of '{}' in streaming mode without exported snapshot requires keyed stateless Upsert",
            tspec.id.qualified_name()
        )));
    }
    if enforce_job_new_column_guard_on_ckpt(spec, &tspec.id, tspec.schema.as_ref(), &mut ckpt, transform.as_mut())? {
        ckpt_store.save(&ckpt)?;
    }
    let eff_pk = eff_spec.pk_columns;
    let mut sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_pk, pipeline_id)?;
    let (mut ckpt, _, _) =
        recover_table_crash_window(&mut *sink, &mut ckpt_store, pipeline_id, ord)?;

    // Clear quarantined progress, stale fingerprints, and stale checksums for ONLY this table,
    // persisting low_fence upfront so mid-snapshot interruption never drops CDC events.
    let snap_high_fence = exported_snap_id.as_ref().and_then(|_| low_fence.clone());
    if write_mode == WriteMode::Append {
        ckpt.state.overwrite_first_split_tables.insert(tbl_key.clone());
    } else {
        ckpt.state.overwrite_first_split_tables.remove(&tbl_key);
    }
    let effective_global = if spec.read_mode.is_streaming() {
        let g = resolve_recover_global_cursor(spec, &ckpt, &matched, &tbl_key, low_fence.as_ref());
        ckpt.state.global_min_cursor = g.clone();
        ckpt.state.table_progress.insert(
            tbl_key.clone(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits, split_cursor: None, inflight_splits: Vec::new(),
                high_fence: snap_high_fence.clone(), committed_cursor: low_fence.clone(),
            },
        );
        g
    } else {
        ckpt.state.table_progress.insert(
            tbl_key.clone(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits, split_cursor: None, inflight_splits: Vec::new(),
                high_fence: None, committed_cursor: None,
            },
        );
        preserved_global.clone()
    };
    ckpt.state.inflight_epoch_fences.remove(&tbl_key);
    ckpt.state.inflight_fence_owners.remove(&tbl_key);
    ckpt.table_numeric_checksums.remove(&tbl_key);
    ckpt_store.save(&ckpt)?;

    invalidate_table_fingerprint_state(&spec.state.checkpoint_dir, ord, spec.reconcile.vnode_buckets, None)?;
    let eff_write_mode = if write_mode == WriteMode::Append {
        WriteMode::OverwriteTable
    } else {
        write_mode
    };
    let cfg = SyncRunnerConfig {
        pipeline_id, table_ord: ord,
        read_mode: if spec.read_mode == JobReadMode::CdcOnly {
            ReadMode::SnapshotThenCdc
        } else {
            spec.read_mode.into_read_mode()
        },
        write_mode: eff_write_mode, split_target_rows: spec.limits.split_target_rows,
        drop_policy: spec.sink.drop_policy(), require_exact_once: spec.sink.require_exact_once(),
        low_fence: low_fence.clone(), fault_hook: SyncFaultHook::None, source_table_id: None,
    };

    let mut parallel_workers = Vec::new();
    let eff_p = if spec.limits.snapshot_parallelism > 1 && !tspec.pk_columns.is_empty() {
        spec.limits.snapshot_parallelism
    } else { 1 };
    if let Some(ref sid) = exported_snap_id { source.pin_exported_snapshot(sid)?; }
    if eff_p > 1 {
        for _ in 0..eff_p {
            let mut w = host.open_batch_source(&spec.source, pipeline_id)?;
            if let Some(ref sid) = exported_snap_id { w.pin_exported_snapshot(sid)?; }
            parallel_workers.push(w);
        }
    }

    let limiter = Arc::new(TokenBucketLimiter::new(
        spec.limits.max_rows_per_sec,
        spec.limits.max_bytes_per_sec,
    ));
    let stop_arc = signals.shutdown_flag();
    let (rep, interrupted) = run_table_snapshot_sync_with_options(
        &mut *source, &tspec.id, &mut *sink, &mut ckpt_store, snap_high_fence, &cfg,
        SnapshotRunOptions {
            transform: transform.as_deref_mut(), fingerprint: None, stop_flag: Some(&stop_arc),
            fresh_full_snapshot_if_completed: true, parallel_workers, limiter: Some(limiter),
            min_split_target_rows: spec.limits.min_split_target_rows,
            split_target_latency_ms: spec.limits.split_target_latency_ms,
            max_reorder_bytes: spec.limits.max_txn_mem_bytes,
        },
    )?;
    if interrupted {
        return Err(ConnectorError::Transport("recover-table interrupted by shutdown signal".into()));
    }

    let high_fence = if exported_snap_id.is_some() {
        low_fence.clone()
    } else {
        match cdc_opt.as_mut() {
            Some(cdc) => Some(cdc.fence_cursor()?.cursor().clone()),
            None => low_fence.clone(),
        }
    };
    let mut final_ckpt = ckpt_store.load()?.unwrap_or(ckpt);
    final_ckpt.table_numeric_checksums.remove(&tbl_key);
    if spec.read_mode.is_streaming() {
        final_ckpt.state.global_min_cursor = effective_global;
        if let Some(prog) = final_ckpt.state.table_progress.get_mut(&tbl_key) {
            prog.high_fence = high_fence.clone();
            prog.committed_cursor = low_fence.clone();
            prog.phase = if low_fence.is_some() && high_fence.is_some() && low_fence != high_fence {
                SyncPhase::CatchingUpToFence
            } else {
                SyncPhase::LiveStreaming
            };
        }
    }
    final_ckpt.iron_ledger.verify_conservation()?;
    ckpt_store.save(&final_ckpt)?;

    // Refresh status.json if present so `deltaring status` reflects recovery immediately.
    let status_path = spec.state.checkpoint_dir.join("status.json");
    if let Ok(raw) = std::fs::read(&status_path) {
        if let Ok(mut st) = serde_json::from_slice::<JobStatus>(&raw) {
            st.quarantined_tables.retain(|q| q != &tspec.id.qualified_name());
            if !st.active_tables.contains(&tspec.id.qualified_name()) {
                st.active_tables.push(tspec.id.qualified_name());
            }
            st.iron_ledger = final_ckpt.iron_ledger.clone();
            st.committed_epoch = final_ckpt.committed_epoch;
            if st.state == JobRunState::Failed {
                st.state = JobRunState::Stopped;
            }
            let _ = write_status_atomic(&spec.state.checkpoint_dir, &mut st);
        }
    }

    Ok(RecoverTableReport {
        job_name: spec.name.clone(),
        table: tspec.id.qualified_name(),
        target_table: target_tbl.qualified_name(),
        epochs_committed: rep.epochs_committed,
        splits_committed: rep.splits_committed,
        admitted_cursor: low_fence.and_then(|c| c.to_u64().map(|v| format!("{:X}/{:X}", (v >> 32) as u32, v as u32))),
        ledger_balanced: final_ckpt.iron_ledger.verify_conservation().is_ok(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::DeltaBatch;
    use deltaring_state::ScopedTempDir;

    use super::*;
    use crate::job::{parse_job_yaml_expanded, SinkConfig, SourceConfig};
    use crate::model::{
        deterministic_txn_label, deterministic_txn_label_attempt, CommitGuarantee,
        InFlightEpochFence, SinkCapabilities, SourceCapabilities, SplitCursor, SplitDesc, TableId,
        TableSpec,
    };
    use crate::runner::voq_driver::ManagedTableSink;
    use crate::schema_planner::TableSchemaPlan;
    use crate::sink_api::{PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TransactionalTableSink};
    use crate::source_api::{ManagedBatchSource, MultiplexedCdcStream, NamespaceFilter, SourceMetadata, SplitEnumerator, SplitReader};

    struct TestSrc { spec: TableSpec, store: FsSyncCheckpointStore, log: Arc<Mutex<Vec<String>>>, split_done: bool }
    impl SourceMetadata for TestSrc {
        fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.spec.id.clone()]) }
        fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> { Ok(self.spec.clone()) }
    }
    impl SplitEnumerator for TestSrc {
        fn next_split(&mut self, _: &TableSpec, _: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
            let has_fence = self.store.load()?.is_some_and(|c| c.inflight_fence_for(&self.spec.id).is_some());
            self.log.lock().unwrap().push(format!("next_split:fence={has_fence}"));
            if self.split_done { return Ok(None); }
            self.split_done = true;
            Ok(Some((SplitDesc { split_id: 2, payload: b"fresh".to_vec() }, SplitCursor(b"c1".to_vec()))))
        }
    }
    impl SplitReader for TestSrc {
        fn read_split(&mut self, _: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
            self.log.lock().unwrap().push(format!("read_split:{}", split.split_id));
            Ok(Box::new(std::iter::empty()))
        }
    }

    struct TestSink { id: TableId, store: FsSyncCheckpointStore, log: Arc<Mutex<Vec<String>>>, fail_r1: bool }
    impl TestSink {
        fn caps() -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
                supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
                supports_partial_column_update: false, supports_partition_overwrite: false,
                supports_online_ddl: true, case_sensitive_identifiers: true,
            }
        }
    }
    impl SinkSchemaAdmin for TestSink {
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
    }
    impl TransactionalTableSink for TestSink {
        fn table_id(&self) -> &TableId { &self.id }
        fn capabilities(&self) -> SinkCapabilities { Self::caps() }
        fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, _: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { Ok(0) }
        fn prepare_epoch(&mut self, _: &str, ep: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(ep.to_le_bytes().to_vec())) }
        fn commit_epoch(&mut self, tok: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            let ep = u64::from_le_bytes(tok.0.as_slice().try_into().unwrap_or([0; 8]));
            Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: ep, physical_rows_written: 0, skipped_duplicate: false })
        }
        fn abort_by_label(&mut self, lbl: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
            let has_fence = self.store.load()?.is_some_and(|c| c.inflight_fence_for(&self.id).is_some());
            self.log.lock().unwrap().push(format!("abort:{lbl}:fence={has_fence}"));
            if self.fail_r1 && lbl.ends_with("_r1") {
                return Err(ConnectorError::Transport("simulated abort outage".into()));
            }
            Ok(())
        }
    }

    struct TestHost { spec: TableSpec, dir: std::path::PathBuf, log: Arc<Mutex<Vec<String>>>, fail_r1: bool }
    impl JobConnectorHost for TestHost {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(TestSrc { spec: self.spec.clone(), store: FsSyncCheckpointStore::new(&self.dir)?, log: Arc::clone(&self.log), split_done: false }))
        }
        fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Err(ConnectorError::Protocol("unused".into()))
        }
        fn open_table_sink(&mut self, _: &SinkConfig, id: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            Ok(Box::new(TestSink { id: id.clone(), store: FsSyncCheckpointStore::new(&self.dir)?, log: Arc::clone(&self.log), fail_r1: self.fail_r1 }))
        }
        fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> { Ok(None) }
    }

    fn seed_fenced_quarantine(dir: &Path, tid: &TableId) -> JobSpec {
        let mut store = FsSyncCheckpointStore::new(dir).unwrap();
        let mut ckpt = crate::runner::checkpoint_store::PersistedSyncCheckpoint { pipeline_id: 703, ..Default::default() };
        let key = tid.canonical_key();
        ckpt.state.table_ordinals.insert(key.clone(), 1);
        ckpt.table_epochs.insert(key.clone(), 5);
        ckpt.state.table_progress.insert(key.clone(), TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "crash".into() },
            split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None,
        });
        ckpt.state.inflight_epoch_fences.insert(key.clone(), InFlightEpochFence {
            table: tid.clone(), epoch_id: 6, txn_label: deterministic_txn_label(703, 1, 6), attempt: 2,
            payload_hash: 0, upper_cursor: None,
            split_desc: Some(SplitDesc { split_id: 1, payload: b"stale_fenced".to_vec() }),
            split_descs: Vec::new(), split_cursor: Some(SplitCursor(b"stale".to_vec())),
        });
        ckpt.state.inflight_fence_owners.insert(key, tid.clone());
        store.save(&ckpt).unwrap();
        let yaml = format!(
            "version: 1\nname: r7_pe_3\npipeline_id: 703\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             tables:\n  include: [\"public.orders\"]\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.to_string_lossy().replace('\\', "/")
        );
        parse_job_yaml_expanded(&yaml).unwrap()
    }

    #[test]
    fn r7_pe_3_aborts_fence_retries_before_clearing_and_retains_on_error() {
        let tid = TableId::new("public", "orders");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let tspec = TableSpec::new(tid.clone(), schema, vec!["id".into()]);
        let base = deterministic_txn_label(703, 1, 6);
        let r1 = deterministic_txn_label_attempt(703, 1, 6, 1);
        let r2 = deterministic_txn_label_attempt(703, 1, 6, 2);

        // Failure path: abort error on _r1 MUST retain fence, owner, and Quarantined state on disk.
        let d_fail = ScopedTempDir::new("r7_pe_3_fail");
        let spec_fail = seed_fenced_quarantine(d_fail.path(), &tid);
        let log_fail = Arc::new(Mutex::new(Vec::new()));
        let mut h_fail = TestHost { spec: tspec.clone(), dir: d_fail.path().to_path_buf(), log: Arc::clone(&log_fail), fail_r1: true };
        let err = recover_quarantined_table(&spec_fail, &mut h_fail, "public.orders", false, &JobControlSignals::new(None)).unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)));
        let kept = FsSyncCheckpointStore::new(d_fail.path()).unwrap().load().unwrap().unwrap();
        assert!(kept.inflight_fence_for(&tid).is_some(), "fence MUST remain on disk after abort failure");
        assert_eq!(kept.inflight_fence_owner(&tid), Some(&tid));
        assert!(matches!(kept.state.table_progress[&tid.canonical_key()].phase, SyncPhase::Quarantined { .. }));

        // Happy path: base, _r1, _r2 are aborted WHILE fence is on disk, THEN fence is cleared before snapshot splits run.
        let d_ok = ScopedTempDir::new("r7_pe_3_ok");
        let spec_ok = seed_fenced_quarantine(d_ok.path(), &tid);
        let log_ok = Arc::new(Mutex::new(Vec::new()));
        let mut h_ok = TestHost { spec: tspec, dir: d_ok.path().to_path_buf(), log: Arc::clone(&log_ok), fail_r1: false };
        recover_quarantined_table(&spec_ok, &mut h_ok, "public.orders", false, &JobControlSignals::new(None)).unwrap();
        let events = log_ok.lock().unwrap().clone();
        assert!(events.contains(&format!("abort:{base}:fence=true")), "events={events:?}");
        assert!(events.contains(&format!("abort:{r1}:fence=true")), "events={events:?}");
        assert!(events.contains(&format!("abort:{r2}:fence=true")), "events={events:?}");
        let idx_r2 = events.iter().position(|e| e == &format!("abort:{r2}:fence=true")).unwrap();
        let idx_ns = events.iter().position(|e| e == "next_split:fence=false").unwrap();
        assert!(idx_r2 < idx_ns, "fence retries must abort before clearing and before snapshot splits: {events:?}");
        assert!(!events.iter().any(|e| e == "read_split:1"), "stale fenced split must NOT replay: {events:?}");
        let final_ckpt = FsSyncCheckpointStore::new(d_ok.path()).unwrap().load().unwrap().unwrap();
        assert!(final_ckpt.inflight_fence_for(&tid).is_none());
        assert!(final_ckpt.state.inflight_fence_owners.is_empty());
    }
}
