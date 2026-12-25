//! Per-Table Preparation, Wire Negotiation & Fence Helpers for Dynamic Work-Stealing Backfill
//! (`deltaring-connector::runner::job_stream_backfill_prep`).

#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex, RwLock};

use deltaring_state::StateStore;

use crate::job::{JobRunState, JobSpec, JobStatus};
use crate::model::{
    ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId, TableSpec, WriteMode,
};
use crate::new_column_guard::{evaluate_new_columns, guard_rejection_error, NewColumnAction};
use crate::runner::c2_guard::{apply_quarantine_to_ckpt, evaluate_guard_config_for_spec};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_runner::{publish_status, JobConnectorHost};
use crate::runner::job_stream_init::reject_stateful_fresh_rescan;
use crate::runner::job_stream_ops::table_needs_transform;
use crate::runner::pipeline_runner::{SyncFaultHook, SyncRunnerConfig};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::scoped_ckpt_store::SharedCheckpointState;
use crate::runner::snapshot_runner::SnapshotRunOptions;
use crate::runner::split_pool::TokenBucketLimiter;
use crate::runner::voq_driver::ManagedTableSink;
use crate::source_api::{ManagedBatchSource, MultiplexedCdcStream};

pub(crate) struct InitialBackfillOutcome {
    pub low_fence: Option<OpaqueCursor>,
    pub backfill_epochs: u64,
    pub backfill_splits: usize,
    pub interrupted: bool,
}

pub(crate) struct BackfillCtx<'a> {
    pub spec: &'a JobSpec,
    pub transform_target: Option<&'a TableId>,
    pub init_fp_fjall: Option<Arc<dyn StateStore>>,
    pub exported_sid: Option<String>,
    pub fence_cur: OpaqueCursor,
    pub prior_global_cur: Option<&'a OpaqueCursor>,
    pub write_mode: &'a WriteMode,
    pub pipeline_id: u32,
}

pub(crate) struct PreparedTable {
    pub tspec: TableSpec,
    pub target_tbl: TableId,
    pub tbl_key: String,
    pub sink: Box<dyn ManagedTableSink>,
    pub transform: Option<Box<dyn BatchTransformStage>>,
    pub fp_session: Option<TableFingerprintSession>,
    pub parallel_workers: Vec<Box<dyn ManagedBatchSource>>,
    pub cfg: SyncRunnerConfig,
    pub snap_hf: Option<OpaqueCursor>,
}

pub(crate) trait CheckpointAccessor {
    fn read_ckpt(&self, pipeline_id: u32) -> Result<PersistedSyncCheckpoint, ConnectorError>;
    fn mutate_ckpt<F, R>(&mut self, pipeline_id: u32, f: F) -> Result<R, ConnectorError>
    where
        F: FnOnce(&mut PersistedSyncCheckpoint) -> (bool, R);
}

impl CheckpointAccessor for FsSyncCheckpointStore {
    fn read_ckpt(&self, pipeline_id: u32) -> Result<PersistedSyncCheckpoint, ConnectorError> {
        Ok(self.load()?.unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() }))
    }

    fn mutate_ckpt<F, R>(&mut self, pipeline_id: u32, f: F) -> Result<R, ConnectorError>
    where
        F: FnOnce(&mut PersistedSyncCheckpoint) -> (bool, R),
    {
        let mut ck = self.read_ckpt(pipeline_id)?;
        let (dirty, out) = f(&mut ck);
        if dirty {
            self.save(&ck)?;
        }
        Ok(out)
    }
}

pub(crate) struct SharedCkptAccessor<'a>(pub &'a Mutex<SharedCheckpointState<'a, FsSyncCheckpointStore>>);

impl CheckpointAccessor for SharedCkptAccessor<'_> {
    fn read_ckpt(&self, _pipeline_id: u32) -> Result<PersistedSyncCheckpoint, ConnectorError> {
        let g = self.0.lock().map_err(|_| ConnectorError::Protocol("checkpoint mutex poisoned".into()))?;
        Ok(g.latest.clone())
    }

    fn mutate_ckpt<F, R>(&mut self, _pipeline_id: u32, f: F) -> Result<R, ConnectorError>
    where
        F: FnOnce(&mut PersistedSyncCheckpoint) -> (bool, R),
    {
        let mut g = self.0.lock().map_err(|_| ConnectorError::Protocol("checkpoint mutex poisoned".into()))?;
        let mut next = g.latest.clone();
        let (dirty, out) = f(&mut next);
        if dirty {
            g.store.save(&next)?;
            g.latest = next;
        }
        Ok(out)
    }
}

pub(crate) fn stop_outcome(
    spec: &JobSpec, status: &mut JobStatus, shared_status: &Arc<RwLock<JobStatus>>,
    low_fence: Option<OpaqueCursor>, backfill_epochs: u64, backfill_splits: usize,
) -> Result<InitialBackfillOutcome, ConnectorError> {
    status.state = JobRunState::Stopped;
    publish_status(&spec.state.checkpoint_dir, status, shared_status)?;
    Ok(InitialBackfillOutcome { low_fence, backfill_epochs, backfill_splits, interrupted: true })
}

pub(crate) fn build_snapshot_opts<'a>(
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

pub(crate) fn prepare_table_with_ckpt<A: CheckpointAccessor>(
    ctx: &BackfillCtx<'_>, tspec: &TableSpec, host: &mut dyn JobConnectorHost,
    tbl_src: &mut dyn ManagedBatchSource, ckpt_acc: &mut A, split_par: usize,
) -> Result<Option<PreparedTable>, ConnectorError> {
    let target_tbl = ctx.spec.sink.target_table_for(&tspec.id);
    let tbl_key = target_tbl.canonical_key();
    let ord = ckpt_acc.mutate_ckpt(ctx.pipeline_id, |ck| {
        if let Some(&existing) = ck.state.table_ordinals.get(&tbl_key) {
            (false, existing)
        } else {
            let allocated = ck.allocate_table_ordinal(&tbl_key);
            (true, allocated)
        }
    })?;
    let mut transform = if table_needs_transform(ctx.spec, ctx.transform_target, &tspec.id) {
        host.build_table_transform(ctx.spec, tspec, ord)?
    } else { None };
    if let Some(guard_cfg) = evaluate_guard_config_for_spec(ctx.spec) {
        let dec = ckpt_acc.mutate_ckpt(ctx.pipeline_id, |ck| {
            let d = evaluate_new_columns(&tspec.id, tspec.schema.as_ref(), &guard_cfg, &ck.baseline_declared_columns);
            if let Some(ref b) = d.baseline_to_persist {
                ck.baseline_declared_columns.insert(tspec.id.canonical_key(), b.clone());
                (true, d)
            } else {
                (false, d)
            }
        })?;
        match dec.action {
            NewColumnAction::Allow => {}
            NewColumnAction::MaskColumns(cols) => match transform.as_mut() {
                Some(tr) => tr.register_fail_closed_mask_columns(&cols)?,
                None => return Err(guard_rejection_error(format!(
                    "C2 new_column_policy=mask_default for '{}' requires an active privacy_mask transform stage (undeclared columns {:?})",
                    tspec.id.qualified_name(), cols
                ))),
            },
            NewColumnAction::PauseTable { reason } => {
                ckpt_acc.mutate_ckpt(ctx.pipeline_id, |ck| {
                    apply_quarantine_to_ckpt(ck, &target_tbl, reason);
                    (true, ())
                })?;
                return Ok(None);
            }
        }
    }
    let eff_spec = match transform.as_deref_mut() {
        Some(tr) => tr.output_table_spec(tspec)?,
        None => tspec.clone(),
    };
    let existing_ckpt = ckpt_acc.read_ckpt(ctx.pipeline_id)?;
    let existing_prog = existing_ckpt.state.table_progress.get(&tbl_key);
    let inflight_fence = existing_ckpt.inflight_fence_for(&target_tbl);
    let has_prior_split = existing_prog.is_some_and(|p| p.split_cursor.is_some())
        || inflight_fence.is_some_and(|f| f.split_cursor.is_some());
    let cur_ep = existing_ckpt.table_epochs.get(&tbl_key).copied().unwrap_or(0);
    if !has_prior_split {
        reject_stateful_fresh_rescan("initial backfill", &tspec.id, transform.as_deref(), cur_ep)?;
    }
    let prior_table_cur = existing_prog
        .and_then(|p| p.committed_cursor.clone())
        .or_else(|| inflight_fence.and_then(|f| f.upper_cursor.clone()))
        .or_else(|| ctx.prior_global_cur.cloned());
    if has_prior_split && prior_table_cur.is_none() {
        return Err(ConnectorError::PreflightRejected(format!(
            "cannot resume split backfill on '{}' without a persisted low_fence cursor; run recover-table",
            tspec.id.qualified_name()
        )));
    }
    let two_snapshot_overlap = ctx.exported_sid.is_some()
        && has_prior_split
        && prior_table_cur.as_ref() != Some(&ctx.fence_cur);
    if (ctx.exported_sid.is_none() || two_snapshot_overlap)
        && (tspec.pk_columns.is_empty()
            || eff_spec.pk_columns.is_empty()
            || *ctx.write_mode == WriteMode::Append
            || transform.as_deref().is_some_and(BatchTransformStage::is_stateful))
    {
        let mode_desc = if two_snapshot_overlap {
            "resuming split backfill across two exported snapshots"
        } else {
            "live SnapshotThenCdc without exported snapshot"
        };
        return Err(ConnectorError::PreflightRejected(format!(
            "{mode_desc} on '{}' requires keyed stateless Upsert", tspec.id.qualified_name()
        )));
    }
    let (table_low_fence, snap_hf) = if ctx.exported_sid.is_some() {
        if two_snapshot_overlap {
            (prior_table_cur.unwrap_or_else(|| ctx.fence_cur.clone()), Some(ctx.fence_cur.clone()))
        } else {
            (ctx.fence_cur.clone(), Some(ctx.fence_cur.clone()))
        }
    } else if has_prior_split {
        (prior_table_cur.unwrap_or_else(|| ctx.fence_cur.clone()), None)
    } else {
        (ctx.fence_cur.clone(), None)
    };
    let sink = host.open_table_sink(&ctx.spec.sink, &target_tbl, &eff_spec.pk_columns, ctx.pipeline_id)?;
    let prefer_std = sink.prefers_standard_arrow_wire() && transform.is_none();
    tbl_src.set_prefer_standard_arrow_wire(prefer_std);
    let fp_session = if ctx.spec.reconcile.track_fingerprints {
        let fp = TableFingerprintSession::open_or_init(
            &ctx.spec.state.checkpoint_dir, ord, cur_ep, &eff_spec, ctx.spec.reconcile.vnode_buckets,
            ctx.init_fp_fjall.clone(), ctx.spec.reconcile.checksum_columns.clone(),
        )?;
        fp.is_enabled().then_some(fp)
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
            w.set_prefer_standard_arrow_wire(prefer_std);
            parallel_workers.push(w);
        }
    }
    let cfg = SyncRunnerConfig {
        pipeline_id: ctx.pipeline_id, table_ord: ord, read_mode: ReadMode::SnapshotThenCdc,
        write_mode: ctx.write_mode.clone(), split_target_rows: ctx.spec.limits.split_target_rows,
        drop_policy: ctx.spec.sink.drop_policy(), require_exact_once: ctx.spec.sink.require_exact_once(),
        low_fence: Some(table_low_fence), fault_hook: SyncFaultHook::None, source_table_id: None,
    };
    Ok(Some(PreparedTable {
        tspec: tspec.clone(), target_tbl, tbl_key, sink, transform, fp_session, parallel_workers, cfg, snap_hf,
    }))
}

pub(crate) fn table_already_backfilled(ckpt: Option<&PersistedSyncCheckpoint>, tbl_key: &str) -> bool {
    ckpt.is_some_and(|c| c.state.table_progress.get(tbl_key).is_some_and(|p| {
        matches!(p.phase, SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence | SyncPhase::Quarantined { .. })
    }))
}

pub(crate) fn table_missing_post_fence(ckpt: Option<&PersistedSyncCheckpoint>, tbl_key: &str) -> bool {
    ckpt.is_some_and(|c| c.state.table_progress.get(tbl_key).is_some_and(|p| {
        p.phase == SyncPhase::CatchingUpToFence && p.high_fence.is_none()
    }))
}

pub(crate) fn record_post_fence(
    cdc: &mut dyn MultiplexedCdcStream, ckpt_store: &mut FsSyncCheckpointStore,
    exported_sid: Option<&str>, fallback_low_fence: &OpaqueCursor, completed_keys: &[String],
) -> Result<(), ConnectorError> {
    if exported_sid.is_some() || completed_keys.is_empty() { return Ok(()); }
    let post_f = cdc.fence_cursor()?;
    let hf = post_f.cursor().clone();
    if let Some(mut c) = ckpt_store.load()? {
        for key in completed_keys {
            if let Some(p) = c.state.table_progress.get_mut(key) {
                let table_lf = p.committed_cursor.as_ref().unwrap_or(fallback_low_fence);
                if hf != *table_lf {
                    p.high_fence = Some(hf.clone());
                    p.phase = SyncPhase::CatchingUpToFence;
                } else {
                    p.high_fence = None;
                    p.phase = SyncPhase::LiveStreaming;
                }
            }
        }
        ckpt_store.save(&c)?;
    }
    Ok(())
}
