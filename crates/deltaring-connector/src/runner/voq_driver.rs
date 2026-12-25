//! Multi-Table Multiplexed CDC + `VoqCoordinator` Driver (`deltaring-connector::runner::voq_driver`).
//!
//! Orchestrates per-table isolated sinks over one shared [`MultiplexedCdcStream`] with causal
//! `TableVoqSegment` barrier ordering, bounded spilled-commit FIFO streaming, non-2PC
//! `InFlightEpochFence` batch capping, Window-1/Window-2 recovery, durable save-before-ack
//! watermarks, and post-restart quarantine isolation.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use deltaring_state::StateStore;

use crate::coordinator::{TableVoqState, VoqConfig, VoqCoordinator};
use crate::model::{
    ConnectorError, OpaqueCursor, ReadMode, SourceCapabilities, SyncPhase, TableId, TableSpec,
    WriteMode,
};
use crate::new_column_guard::NewColumnGuardConfig;
use crate::runner::checkpoint_store::{PersistedSyncCheckpoint, SyncCheckpointStore};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, recover_table_crash_window, SyncRunnerConfig,
};
use crate::runner::retry::is_transient_error;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::stage_timing::PipelineStageTimings;
use crate::runner::table_executor::TableExecutorKind;
use crate::runner::voq_join_route::RoutedSinkSlot;
use crate::schema_planner::DropColumnPolicy;
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::MultiplexedCdcStream;

pub trait ManagedTableSink: SinkSchemaAdmin + TransactionalTableSink + Send {}
impl<T: SinkSchemaAdmin + TransactionalTableSink + Send> ManagedTableSink for T {}

pub(crate) struct RegisteredTableEntry {
    pub(crate) table_ord: u32,
    pub(crate) source_caps: SourceCapabilities,
    pub(crate) source_spec: TableSpec,
    pub(crate) sink_spec: TableSpec,
    pub(crate) write_mode: WriteMode,
    pub(crate) needs_window1_abort: bool,
    pub(crate) sink: Box<dyn ManagedTableSink>,
}

#[derive(Clone, Debug, Default)]
pub struct VoqRoundReport {
    pub cdc_events_ingested: usize,
    pub table_epochs_committed: usize,
    pub ddl_evolutions_applied: usize,
    pub newly_quarantined: Vec<TableId>,
    pub acked_global_cursor: Option<OpaqueCursor>,
    pub dlq_batches: Vec<(TableId, RecordBatch)>,
}

pub struct MultiTableVoqDriver<C: SyncCheckpointStore> {
    pub(crate) pipeline_id: u32,
    pub(crate) source_caps: SourceCapabilities,
    pub(crate) drop_policy: DropColumnPolicy,
    pub(crate) require_exact_once: bool,
    pub(crate) voq: VoqCoordinator,
    pub(crate) ckpt: PersistedSyncCheckpoint,
    pub(crate) ckpt_store: C,
    pub(crate) tables: BTreeMap<TableId, RegisteredTableEntry>,
    pub(crate) transforms: BTreeMap<TableId, Box<dyn BatchTransformStage>>,
    pub(crate) fingerprints: BTreeMap<TableId, TableFingerprintSession>,
    pub(crate) bubble_transient_disconnects: bool,
    pub(crate) new_column_guard: NewColumnGuardConfig,
    pub(crate) route_to_table: BTreeMap<TableId, TableId>,
    pub(crate) routed_sinks: BTreeMap<TableId, RoutedSinkSlot>,
    pub(crate) stage_timings: PipelineStageTimings,
    pub(crate) last_table_work_us: BTreeMap<TableId, u64>,
    pub(crate) table_executor: TableExecutorKind,
    pub(crate) last_acked_global_cursor: Option<OpaqueCursor>,
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    pub fn new(
        pipeline_id: u32,
        source_caps: SourceCapabilities,
        voq_cfg: VoqConfig,
        store: Arc<dyn StateStore>,
        ckpt_store: C,
    ) -> Result<Self, ConnectorError> {
        let ckpt = match ckpt_store.load()? {
            Some(c) if c.pipeline_id != pipeline_id => {
                return Err(ConnectorError::InvalidInput(format!(
                    "checkpoint pipeline_id mismatch: {} != {pipeline_id}",
                    c.pipeline_id
                )));
            }
            Some(c) => c,
            None => PersistedSyncCheckpoint { pipeline_id, ..Default::default() },
        };
        let mut voq = VoqCoordinator::new(voq_cfg, store)?;
        let last_acked_global_cursor = ckpt.state.global_min_cursor.clone();
        voq.set_initial_safe_cursor(last_acked_global_cursor.clone());
        Ok(Self {
            pipeline_id, source_caps, drop_policy: DropColumnPolicy::KeepNullable,
            require_exact_once: false, voq, ckpt, ckpt_store, tables: BTreeMap::new(),
            transforms: BTreeMap::new(), fingerprints: BTreeMap::new(),
            bubble_transient_disconnects: false, new_column_guard: NewColumnGuardConfig::default(),
            route_to_table: BTreeMap::new(), routed_sinks: BTreeMap::new(),
            stage_timings: PipelineStageTimings::default(), last_table_work_us: BTreeMap::new(),
            table_executor: TableExecutorKind::default(), last_acked_global_cursor,
        })
    }

    pub fn stage_timings(&self) -> &PipelineStageTimings { &self.stage_timings }

    pub fn with_bubble_transient_disconnects(mut self, enabled: bool) -> Self {
        self.bubble_transient_disconnects = enabled;
        self
    }

    pub fn with_max_backfill_spill_bytes(mut self, bytes: usize) -> Self {
        self.voq = self.voq.with_max_backfill_spill_bytes(bytes);
        self
    }

    pub fn register_table_fingerprint(&mut self, table: TableId, mut fp: TableFingerprintSession) {
        fp.set_emits_full_before_image(self.source_caps.emits_full_before_image);
        self.fingerprints.insert(table, fp);
    }

    pub fn register_table_fingerprint_with_caps(&mut self, table: TableId, mut fp: TableFingerprintSession, emits_full_before_image: bool) {
        fp.set_emits_full_before_image(emits_full_before_image);
        self.fingerprints.insert(table, fp);
    }

    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
    pub fn with_require_exact_once(mut self, enabled: bool) -> Self { self.require_exact_once = enabled; self }
    pub fn set_initial_safe_cursor(&mut self, cursor: Option<OpaqueCursor>) { self.voq.set_initial_safe_cursor(cursor); }
    pub fn allocate_table_ordinal(&mut self, sink_table: &TableId) -> u32 { self.ckpt.allocate_table_ordinal(&sink_table.canonical_key()) }

    pub fn register_table_sink(&mut self, source_spec: TableSpec, sink: Box<dyn ManagedTableSink>, write_mode: WriteMode) -> Result<(), ConnectorError> {
        self.register_table_sink_with_transform_and_caps(source_spec, sink, write_mode, None, self.source_caps)
    }

    pub fn register_table_sink_with_transform(
        &mut self,
        source_spec: TableSpec,
        sink: Box<dyn ManagedTableSink>,
        write_mode: WriteMode,
        transform: Option<Box<dyn BatchTransformStage>>,
    ) -> Result<(), ConnectorError> {
        self.register_table_sink_with_transform_and_caps(source_spec, sink, write_mode, transform, self.source_caps)
    }

    pub fn register_table_sink_with_transform_and_caps(
        &mut self,
        source_spec: TableSpec,
        mut sink: Box<dyn ManagedTableSink>,
        write_mode: WriteMode,
        mut transform: Option<Box<dyn BatchTransformStage>>,
        source_caps: SourceCapabilities,
    ) -> Result<(), ConnectorError> {
        if self.tables.contains_key(&source_spec.id)
            || self.tables.values().any(|e| e.sink.table_id() == sink.table_id())
        {
            return Err(ConnectorError::InvalidInput(format!(
                "duplicate table registration in MultiTableVoqDriver: '{}'",
                source_spec.id
            )));
        }
        let sink_key = sink.table_id().canonical_key();
        let ord = self.ckpt.allocate_table_ordinal(&sink_key);
        let saved_prog = self.ckpt.state.table_progress.get(&sink_key).cloned();
        let saved_cur = saved_prog.as_ref().and_then(|p| p.committed_cursor.clone());

        if let Some(ref prog) = saved_prog {
            let quarantine_reason = match &prog.phase {
                SyncPhase::Quarantined { reason } => Some(reason.clone()),
                SyncPhase::EnumeratingSplits | SyncPhase::ReconcilingSplit => Some(format!(
                    "unfinished backfill ({:?}) cannot enter live CDC directly; run recover-table",
                    prog.phase
                )),
                _ => None,
            };
            if let Some(reason) = quarantine_reason {
                if self.ckpt.has_pending_token_for(sink.table_id()) {
                    self.ckpt_store.save(&self.ckpt)?;
                    let (recovered_ckpt, _, _) =
                        recover_table_crash_window(&mut *sink, &mut self.ckpt_store, self.pipeline_id, ord)?;
                    self.ckpt = recovered_ckpt;
                }
                return self.quarantine_on_startup_rejection(
                    source_spec, sink, ord, write_mode, source_caps, reason,
                );
            }
        }
        self.ckpt_store.save(&self.ckpt)?;
        let (recovered_ckpt, _, _) =
            recover_table_crash_window(&mut *sink, &mut self.ckpt_store, self.pipeline_id, ord)?;
        self.ckpt = recovered_ckpt;
        let cur_table_epoch = self.ckpt.table_epochs.get(&sink_key).copied().unwrap_or(0);
        if let Some(ref mut tr) = transform {
            tr.reconcile_on_startup(cur_table_epoch)?;
        }
        if let Err(err) = self.enforce_new_column_guard_with_stage(
            &source_spec.id,
            source_spec.schema.as_ref(),
            transform.as_mut(),
        ) {
            if let ConnectorError::PreflightRejected(reason) = err {
                return self.quarantine_on_startup_rejection(source_spec, sink, ord, write_mode, source_caps, reason);
            }
            return Err(err);
        }
        let effective_spec = if let Some(ref mut tr) = transform {
            tr.output_table_spec(&source_spec)?
        } else {
            source_spec.clone()
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: ord, read_mode: ReadMode::CdcOnly,
            write_mode: write_mode.clone(), drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once, ..Default::default()
        };
        let (sink_spec, _) = align_sink_table_schema(source_caps, &effective_spec, &mut *sink, &cfg)?;
        self.voq.register_table(source_spec.id.clone(), saved_cur);
        if let Some(tr) = transform {
            self.transforms.insert(source_spec.id.clone(), tr);
        }
        self.tables.insert(
            source_spec.id.clone(),
            RegisteredTableEntry {
                table_ord: ord,
                source_caps,
                source_spec,
                sink_spec,
                write_mode,
                needs_window1_abort: false,
                sink,
            },
        );
        Ok(())
    }

    pub(crate) fn flush_active_tables(&mut self, rep: &mut VoqRoundReport) -> Result<bool, ConnectorError> {
        if self.table_executor.max_workers() > 1 {
            return self.flush_active_tables_parallel(rep);
        }
        let mut had_table_error = false;
        let table_ids = self.all_registered_source_tables();
        loop {
            let (mut deferred, mut cleared_fence) = (false, false);
            for tid in &table_ids {
                if !matches!(self.voq.table_state(tid), Some(TableVoqState::ActiveInMemory)) {
                    continue;
                }
                if self.is_blocked_by_sibling_fence(tid) {
                    deferred = true;
                    continue;
                }
                if let Err(e) = self.drain_window2_pending_for_table(tid) {
                    if self.bubble_transient_disconnects && is_transient_error(&e) {
                        return Err(e);
                    }
                    had_table_error = true;
                    let msg = e.to_string();
                    if self.voq.record_table_error(tid, &msg)? {
                        self.persist_quarantine(tid, msg)?;
                        rep.newly_quarantined.push(tid.clone());
                    }
                    continue;
                }
                let had_fence = self
                    .sink_table_id_for_source(tid)
                    .is_some_and(|s| self.ckpt.inflight_fence_for(s).is_some());
                loop {
                    if self.voq.has_spilled_backlog(tid) {
                        self.voq.pump_table_spill_backlog(tid)?;
                    }
                    let cap_cur = self
                        .sink_table_id_for_source(tid)
                        .filter(|sink_id| self.ckpt.inflight_fence_owner(sink_id).is_none_or(|o| o == tid))
                        .and_then(|sink_id| self.ckpt.inflight_fence_for(sink_id))
                        .and_then(|f| f.upper_cursor.clone());
                    let t_deq = Instant::now();
                    let seg_opt = self.voq.pop_next_segment_capped(tid, cap_cur.as_ref());
                    let deq_us = t_deq.elapsed().as_micros() as u64;
                    let Some(seg) = seg_opt else { break };
                    self.stage_timings.record_voq_dequeue(Some(&tid.qualified_name()), deq_us);
                    let backup = seg.clone();
                    match self.execute_single_segment(tid, seg) {
                        Ok((is_ddl, dlqs)) => {
                            if is_ddl { rep.ddl_evolutions_applied += 1; } else { rep.table_epochs_committed += 1; }
                            for d in dlqs { rep.dlq_batches.push((tid.clone(), d)); }
                        }
                        Err(e) => {
                            if self.bubble_transient_disconnects && is_transient_error(&e) {
                                if !self.has_pending_w2_for_source(tid) {
                                    self.voq.requeue_segment_front(tid, backup);
                                }
                                return Err(e);
                            }
                            had_table_error = true;
                            let force_q = matches!(e, ConnectorError::PreflightRejected(_));
                            self.record_seg_err(tid, e.to_string(), Some(backup), force_q, rep)?;
                            break;
                        }
                    }
                }
                if had_fence && self.sink_table_id_for_source(tid).is_none_or(|s| self.ckpt.inflight_fence_for(s).is_none()) {
                    cleared_fence = true;
                }
            }
            if !deferred || !cleared_fence { break; }
        }
        Ok(had_table_error)
    }

    pub fn step_cdc_round<S: MultiplexedCdcStream + ?Sized>(
        &mut self,
        cdc: &mut S,
        max_events: usize,
    ) -> Result<VoqRoundReport, ConnectorError> {
        let mut rep = VoqRoundReport::default();
        if !self.voq.has_pending_spilled_commits() {
            let t_src = Instant::now();
            for _ in 0..max_events.max(1) {
                let Some(ev) = cdc.next_event()? else { break };
                self.voq.ingest_event(ev)?;
                rep.cdc_events_ingested += 1;
                if self.voq.has_pending_active_control() || self.voq.has_pending_spilled_commits() {
                    break;
                }
            }
            if rep.cdc_events_ingested > 0 {
                self.stage_timings.record_source_decode(t_src.elapsed().as_micros() as u64);
            }
        }

        let mut had_error = self.flush_active_tables(&mut rep)?;
        let chunk_budget = self.voq.config.max_txn_mem_bytes.max(1);
        while !had_error && self.voq.has_pending_spilled_commits() {
            let t_pump = Instant::now();
            let pumped = self.voq.pump_spilled_commits(chunk_budget)?;
            self.stage_timings.record_voq_dequeue(None, t_pump.elapsed().as_micros() as u64);
            had_error = self.flush_active_tables(&mut rep)?;
            if pumped == 0 && !self.voq.has_pending_spilled_commits() {
                break;
            }
        }

        for (tid, reason) in self.collect_unpersisted_spill_quarantines() {
            self.persist_quarantine(&tid, reason)?;
            rep.newly_quarantined.push(tid);
        }

        if let Some(min_cur) = self.voq.compute_global_min_cursor() {
            let regressed = self.ckpt.state.global_min_cursor.as_ref().is_some_and(|prev| {
                matches!(min_cur.compare_monotonic(prev), Some(std::cmp::Ordering::Less))
            });
            if regressed {
                rep.acked_global_cursor = self.ckpt.state.global_min_cursor.clone();
            } else {
                let needs_save = self.ckpt.state.global_min_cursor.as_ref() != Some(&min_cur);
                let needs_ack = needs_save || self.last_acked_global_cursor.as_ref() != Some(&min_cur);
                if needs_ack {
                    let t_ack = Instant::now();
                    if needs_save {
                        self.ckpt.state.global_min_cursor = Some(min_cur.clone());
                        self.ckpt_store.save(&self.ckpt)?;
                    }
                    cdc.ack_cursor(&min_cur)?;
                    self.last_acked_global_cursor = Some(min_cur.clone());
                    self.stage_timings.record_global_commit_ack(t_ack.elapsed().as_micros() as u64);
                }
                rep.acked_global_cursor = Some(min_cur);
            }
        }
        Ok(rep)
    }

    pub(crate) fn check_truncate_allowed(&self, tid: &TableId) -> Result<(), ConnectorError> {
        if let Some(target_sink_id) = self.route_to_table.get(tid) {
            return Err(ConnectorError::PreflightRejected(format!(
                "live CDC TRUNCATE on routed join source '{}' -> '{}' is rejected to prevent phantom join state corruption",
                tid.qualified_name(), target_sink_id.qualified_name()
            )));
        }
        if self.transforms.get(tid).is_some_and(|t| t.is_stateful() || t.has_persistent_checkpoint()) {
            return Err(ConnectorError::PreflightRejected(format!(
                "live CDC TRUNCATE on '{}' is rejected for stateful/checkpoint-backed transform; rebuild job state",
                tid.qualified_name()
            )));
        }
        Ok(())
    }
}
