//! Multi-Table Multiplexed CDC + `VoqCoordinator` Driver (`deltaring-connector::runner::voq_driver`).
//!
//! Orchestrates per-table isolated sinks over one shared [`MultiplexedCdcStream`] with causal
//! `TableVoqSegment` barrier ordering, non-2PC `InFlightEpochFence` batch capping, Window-1/Window-2
//! recovery, idle-table watermark advancement, and post-restart quarantine isolation.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_state::StateStore;

use crate::coordinator::{
    TableControlEvent, TableVoqSegment, TableVoqState, VoqConfig, VoqCoordinator,
};
use crate::model::{
    deterministic_txn_label, ChangelogBatch, CommitGuarantee, ConnectorError, OpaqueCursor,
    ReadMode, SourceCapabilities, SyncPhase, TableId, TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch, drain_pending_2pc_for_table,
    recover_table_crash_window, SyncRunnerConfig,
};
use crate::schema_planner::DropColumnPolicy;
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::MultiplexedCdcStream;

pub trait ManagedTableSink: SinkSchemaAdmin + TransactionalTableSink {}
impl<T: SinkSchemaAdmin + TransactionalTableSink> ManagedTableSink for T {}

struct RegisteredTableEntry {
    table_ord: u32,
    source_spec: TableSpec,
    sink_spec: TableSpec,
    write_mode: WriteMode,
    needs_window1_abort: bool,
    sink: Box<dyn ManagedTableSink>,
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
    pipeline_id: u32,
    source_caps: SourceCapabilities,
    drop_policy: DropColumnPolicy,
    voq: VoqCoordinator,
    ckpt: PersistedSyncCheckpoint,
    ckpt_store: C,
    tables: BTreeMap<TableId, RegisteredTableEntry>,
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
                return Err(ConnectorError::InvalidInput(format!("checkpoint pipeline_id mismatch: {} != {pipeline_id}", c.pipeline_id)));
            }
            Some(c) => c,
            None => PersistedSyncCheckpoint { pipeline_id, ..Default::default() },
        };
        let mut voq = VoqCoordinator::new(voq_cfg, store);
        voq.set_initial_safe_cursor(ckpt.state.global_min_cursor.clone());
        Ok(Self {
            pipeline_id, source_caps, drop_policy: DropColumnPolicy::KeepNullable,
            voq, ckpt, ckpt_store, tables: BTreeMap::new(),
        })
    }

    pub fn register_table_sink(
        &mut self,
        source_spec: TableSpec,
        mut sink: Box<dyn ManagedTableSink>,
        write_mode: WriteMode,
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

        if let Some(SyncPhase::Quarantined { ref reason }) = saved_prog.as_ref().map(|p| &p.phase) {
            if !self.ckpt.has_pending_token_for(sink.table_id()) {
                self.voq.register_table(source_spec.id.clone(), saved_cur);
                self.voq.restore_quarantined(&source_spec.id, reason.clone())?;
                let fb = TableSpec::new(sink.table_id().clone(), Arc::clone(&source_spec.schema), source_spec.pk_columns.clone());
                self.tables.insert(source_spec.id.clone(), RegisteredTableEntry {
                    table_ord: ord, source_spec, sink_spec: fb, write_mode, needs_window1_abort: false, sink,
                });
                self.ckpt_store.save(&self.ckpt)?;
                return Ok(());
            }
        }
        self.ckpt_store.save(&self.ckpt)?;
        let (recovered_ckpt, _, _) =
            recover_table_crash_window(&mut *sink, &mut self.ckpt_store, self.pipeline_id, ord)?;
        self.ckpt = recovered_ckpt;
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: ord, read_mode: ReadMode::CdcOnly,
            write_mode: write_mode.clone(), drop_policy: self.drop_policy, ..Default::default()
        };
        let (sink_spec, _) = align_sink_table_schema(self.source_caps, &source_spec, &mut *sink, &cfg)?;
        self.voq.register_table(source_spec.id.clone(), saved_cur);
        self.tables.insert(source_spec.id.clone(), RegisteredTableEntry {
            table_ord: ord, source_spec, sink_spec, write_mode, needs_window1_abort: false, sink,
        });
        Ok(())
    }

    pub fn table_voq_state(&self, source_table: &TableId) -> Option<&TableVoqState> {
        self.voq.table_state(source_table)
    }

    pub fn iron_ledger(&self) -> &SyncIronLedger {
        &self.ckpt.iron_ledger
    }

    pub fn checkpoint(&self) -> &PersistedSyncCheckpoint {
        &self.ckpt
    }

    /// Flushes ALL pre-DDL `Data` and `Control` segments in causal order before entering
    /// `DdlBacklogSpilling`; restores exact segment ordering if any pre-DDL segment fails (`A-05`).
    pub fn pause_table_for_async_ddl(&mut self, source_table: &TableId) -> Result<(), ConnectorError> {
        let pre_segs = self.voq.begin_async_ddl_all_segments(source_table)?;
        let mut iter = pre_segs.into_iter();
        while let Some(seg) = iter.next() {
            let backup = seg.clone();
            if let Err(e) = self.execute_single_segment(source_table, seg) {
                let mut unexecuted = Vec::new();
                let in_w2 = self
                    .tables
                    .get(source_table)
                    .is_some_and(|en| self.ckpt.has_pending_token_for(en.sink.table_id()));
                if !in_w2 {
                    unexecuted.push(backup);
                }
                unexecuted.extend(iter);
                let _ = self.voq.cancel_async_ddl(source_table, unexecuted);
                return Err(e);
            }
        }
        Ok(())
    }

    pub fn complete_async_ddl(
        &mut self,
        source_table: &TableId,
        new_source_spec: TableSpec,
    ) -> Result<usize, ConnectorError> {
        if self.tables.contains_key(source_table) {
            self.drain_window2_pending_for_table(source_table)?;
            let entry = self.tables.get_mut(source_table).unwrap();
            let cfg = SyncRunnerConfig {
                pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
                write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy, ..Default::default()
            };
            let (new_sink_spec, _) = align_sink_table_schema(self.source_caps, &new_source_spec, &mut *entry.sink, &cfg)?;
            entry.source_spec = new_source_spec;
            entry.sink_spec = new_sink_spec;
        }
        self.voq.finish_async_ddl(source_table)
    }

    fn drain_window2_pending_for_table(&mut self, source_table: &TableId) -> Result<(), ConnectorError> {
        let Some(entry) = self.tables.get_mut(source_table) else { return Ok(()); };
        let _ = drain_pending_2pc_for_table(&mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store)?;
        if entry.needs_window1_abort {
            let tbl_key = entry.sink.table_id().canonical_key();
            let orphan_epoch = self.ckpt.next_table_epoch(&tbl_key);
            let lbl = deterministic_txn_label(self.pipeline_id, entry.table_ord, orphan_epoch);
            entry.sink.abort_by_label(&lbl, None)?;
            entry.needs_window1_abort = false;
        }
        Ok(())
    }

    fn persist_quarantine(&mut self, source_table: &TableId, reason: String) -> Result<(), ConnectorError> {
        let prev_cur = self.voq.table_committed_cursor(source_table).cloned();
        if let Some(entry) = self.tables.get(source_table) {
            let tbl_key = entry.sink.table_id().canonical_key();
            self.ckpt.state.inflight_epoch_fences.remove(&tbl_key);
            let prog = TableSyncProgress {
                phase: SyncPhase::Quarantined { reason }, split_cursor: None,
                inflight_splits: Vec::new(), high_fence: None, committed_cursor: prev_cur,
            };
            self.ckpt.state.table_progress.insert(tbl_key, prog);
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(())
    }

    fn record_seg_err(
        &mut self,
        tid: &TableId,
        msg: String,
        requeue_seg: Option<TableVoqSegment>,
        rep: &mut VoqRoundReport,
    ) -> Result<(), ConnectorError> {
        let in_w2 = self
            .tables
            .get(tid)
            .is_some_and(|en| self.ckpt.has_pending_token_for(en.sink.table_id()));
        if !in_w2 {
            if let Some(en) = self.tables.get_mut(tid) {
                if TransactionalTableSink::capabilities(&*en.sink).commit_guarantee
                    == CommitGuarantee::TwoPhase
                {
                    en.needs_window1_abort = true;
                }
            }
        }
        if self.voq.record_table_error(tid, &msg)? {
            self.persist_quarantine(tid, msg)?;
            rep.newly_quarantined.push(tid.clone());
        } else if !in_w2 {
            if let Some(seg) = requeue_seg {
                self.voq.requeue_segment_front(tid, seg);
            }
        }
        Ok(())
    }

    fn execute_single_segment(
        &mut self,
        tid: &TableId,
        seg: TableVoqSegment,
    ) -> Result<(bool, Vec<RecordBatch>), ConnectorError> {
        match seg {
            TableVoqSegment::Data(batches) => {
                self.flush_batches_for_table(tid, batches, None, None).map(|d| (false, d))
            }
            TableVoqSegment::Control(TableControlEvent::Truncated { cursor }) => self
                .flush_batches_for_table(tid, Vec::new(), Some(WriteMode::OverwriteTable), Some(cursor))
                .map(|d| (false, d)),
            TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, cursor }) => {
                if let Some(entry) = self.tables.get_mut(tid) {
                    let cfg = SyncRunnerConfig {
                        pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
                        write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy, ..Default::default()
                    };
                    let (ns, _) = align_sink_table_schema(self.source_caps, &new_spec, &mut *entry.sink, &cfg)?;
                    entry.source_spec = new_spec;
                    entry.sink_spec = ns;
                }
                self.voq.mark_table_committed(tid, cursor.clone());
                if !self.voq.has_queued_items(tid) {
                    if let Some(entry) = self.tables.get(tid) {
                        let prog = TableSyncProgress {
                            phase: SyncPhase::LiveStreaming,
                            split_cursor: None,
                            inflight_splits: Vec::new(),
                            high_fence: None,
                            committed_cursor: Some(cursor),
                        };
                        self.ckpt
                            .state
                            .table_progress
                            .insert(entry.sink.table_id().canonical_key(), prog);
                        self.ckpt_store.save(&self.ckpt)?;
                    }
                }
                Ok((true, Vec::new()))
            }
        }
    }

    fn flush_batches_for_table(
        &mut self,
        source_table: &TableId,
        drained: Vec<(OpaqueCursor, ChangelogBatch)>,
        override_mode: Option<WriteMode>,
        explicit_cursor: Option<OpaqueCursor>,
    ) -> Result<Vec<RecordBatch>, ConnectorError> {
        self.drain_window2_pending_for_table(source_table)?;
        let last_cur = explicit_cursor.or_else(|| drained.last().map(|(c, _)| c.clone()));
        let batches: Vec<_> = drained.into_iter().map(|(_, b)| b).collect();
        let Some(entry) = self.tables.get_mut(source_table) else {
            return Ok(Vec::new());
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
            write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy, ..Default::default()
        };
        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming, split_cursor: None,
            inflight_splits: Vec::new(), high_fence: None, committed_cursor: last_cur.clone(),
        };
        let mode = override_mode.unwrap_or_else(|| entry.write_mode.clone());
        let res = commit_changelog_epoch(
            &batches, &entry.sink_spec, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store, mode, prog, &cfg,
        );
        let sink_tbl = entry.sink.table_id().clone();
        if res.is_ok() || self.ckpt.has_pending_token_for(&sink_tbl) {
            if let Some(c) = last_cur {
                self.voq.mark_table_committed(source_table, c);
            }
        }
        res.map(|(_, dlqs)| dlqs)
    }

    pub fn step_cdc_round<S: MultiplexedCdcStream>(
        &mut self,
        cdc: &mut S,
        max_events: usize,
    ) -> Result<VoqRoundReport, ConnectorError> {
        let mut rep = VoqRoundReport::default();
        for _ in 0..max_events.max(1) {
            let Some(ev) = cdc.next_event()? else { break };
            self.voq.ingest_event(ev)?;
            rep.cdc_events_ingested += 1;
            if self.voq.has_pending_active_control() {
                break;
            }
        }

        let table_ids: Vec<TableId> = self.tables.keys().cloned().collect();
        for tid in table_ids {
            if !matches!(self.voq.table_state(&tid), Some(TableVoqState::ActiveInMemory)) {
                continue;
            }
            if let Err(e) = self.drain_window2_pending_for_table(&tid) {
                let msg = e.to_string();
                if self.voq.record_table_error(&tid, &msg)? {
                    self.persist_quarantine(&tid, msg)?;
                    rep.newly_quarantined.push(tid);
                }
                continue;
            }

            loop {
                let cap_cur = self
                    .tables
                    .get(&tid)
                    .and_then(|en| self.ckpt.inflight_fence_for(en.sink.table_id()))
                    .and_then(|f| f.upper_cursor.clone());
                let Some(seg) = self.voq.pop_next_segment_capped(&tid, cap_cur.as_ref()) else {
                    break;
                };
                let backup = seg.clone();
                match self.execute_single_segment(&tid, seg) {
                    Ok((is_ddl, dlqs)) => {
                        if is_ddl {
                            rep.ddl_evolutions_applied += 1;
                        } else {
                            rep.table_epochs_committed += 1;
                        }
                        for d in dlqs {
                            rep.dlq_batches.push((tid.clone(), d));
                        }
                    }
                    Err(e) => {
                        self.record_seg_err(&tid, e.to_string(), Some(backup), &mut rep)?;
                        break;
                    }
                }
            }
        }

        if let Some(min_cur) = self.voq.compute_global_min_cursor() {
            let regressed = self.ckpt.state.global_min_cursor.as_ref().is_some_and(|prev| {
                matches!(min_cur.compare_monotonic(prev), Some(std::cmp::Ordering::Less))
            });
            if regressed {
                rep.acked_global_cursor = self.ckpt.state.global_min_cursor.clone();
            } else {
                if self.ckpt.state.global_min_cursor.as_ref() != Some(&min_cur) {
                    cdc.ack_cursor(&min_cur)?;
                    self.ckpt.state.global_min_cursor = Some(min_cur.clone());
                    self.ckpt_store.save(&self.ckpt)?;
                }
                rep.acked_global_cursor = Some(min_cur);
            }
        }
        Ok(rep)
    }
}
