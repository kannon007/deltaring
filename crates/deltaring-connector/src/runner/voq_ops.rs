//! Per-Table Segment Execution, Quarantine Persistence & Async-DDL Helpers for [`MultiTableVoqDriver`].

use std::cmp::Ordering;

use arrow_array::RecordBatch;

use crate::coordinator::{TableControlEvent, TableVoqSegment};
use crate::model::{
    ChangelogBatch, CommitGuarantee, ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId,
    TableSpec, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::job_stream_init::resolve_cdc_flush_write_mode;
use crate::runner::pipeline_runner::{
    abort_window1_orphan_labels, align_sink_table_schema,
    commit_changelog_epoch_timed_with_global_cursor, SyncRunnerConfig,
};
use crate::runner::voq_driver::{MultiTableVoqDriver, VoqRoundReport};
use crate::runner::voq_group_commit::build_progress;
use crate::sink_api::TransactionalTableSink;
use crate::source_api::MultiplexedCdcStream;

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    fn apply_table_schema_evolution(
        &mut self,
        source_table: &TableId,
        new_source_spec: TableSpec,
        persist_ckpt: bool,
    ) -> Result<bool, ConnectorError> {
        if self.tables.contains_key(source_table) {
            self.drain_window2_pending_for_table(source_table)?;
            self.enforce_new_column_guard_for_registered(source_table, new_source_spec.schema.as_ref())?;
            let eff_spec = match self.transforms.get_mut(source_table) {
                Some(tr) => tr.output_table_spec(&new_source_spec)?,
                None => new_source_spec.clone(),
            };
            let entry = self.tables.get_mut(source_table).expect("registered table");
            let cfg = SyncRunnerConfig {
                pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
                write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy,
                require_exact_once: self.require_exact_once, ..Default::default()
            };
            let (new_sink_spec, _) =
                align_sink_table_schema(entry.source_caps, &eff_spec, &mut *entry.sink, &cfg)?;
            entry.source_spec = new_source_spec;
            entry.sink_spec = new_sink_spec;
            return self.invalidate_table_fingerprint_and_checksums(source_table, persist_ckpt);
        }
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            self.drain_window2_pending_for_table(source_table)?;
            self.enforce_new_column_guard_for_routed(
                source_table,
                &target_sink_id,
                new_source_spec.schema.as_ref(),
            )?;
        }
        Ok(false)
    }

    pub fn complete_async_ddl(
        &mut self,
        source_table: &TableId,
        new_source_spec: TableSpec,
    ) -> Result<usize, ConnectorError> {
        let _ = self.apply_table_schema_evolution(source_table, new_source_spec, true)?;
        self.voq.finish_async_ddl(source_table)
    }

    pub(crate) fn persist_quarantine(
        &mut self,
        source_table: &TableId,
        reason: String,
    ) -> Result<(), ConnectorError> {
        let mut abort_ok = true;
        // Best-effort abort of Window-1 orphan & retry labels (_r1..=_rN) BEFORE removing the fence.
        if let Some(entry) = self.tables.get_mut(source_table) {
            if TransactionalTableSink::capabilities(&*entry.sink).commit_guarantee
                == CommitGuarantee::TwoPhase
                || self.ckpt.inflight_fence_for(entry.sink.table_id()).is_some()
            {
                abort_ok = abort_window1_orphan_labels(
                    &mut *entry.sink, &self.ckpt, self.pipeline_id, entry.table_ord,
                )
                .is_ok();
                entry.needs_window1_abort = !abort_ok;
            }
        } else if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            let owns_fence = self
                .ckpt
                .inflight_fence_owner(&target_sink_id)
                .is_none_or(|o| o == source_table);
            if owns_fence {
                if let Some(slot) = self.routed_sinks.get_mut(&target_sink_id) {
                    if TransactionalTableSink::capabilities(&*slot.sink).commit_guarantee
                        == CommitGuarantee::TwoPhase
                        || self.ckpt.inflight_fence_for(slot.sink.table_id()).is_some()
                    {
                        abort_ok = abort_window1_orphan_labels(
                            &mut *slot.sink, &self.ckpt, self.pipeline_id, slot.table_ord,
                        )
                        .is_ok();
                        slot.needs_window1_abort = !abort_ok;
                    }
                }
            }
        }

        if let Some(sink_id) = self.sink_table_id_for_source(source_table).cloned() {
            let fence_key = sink_id.canonical_key();
            if abort_ok && self.ckpt.inflight_fence_owner(&sink_id).is_none_or(|o| o == source_table) {
                self.ckpt.state.inflight_epoch_fences.remove(&fence_key);
                self.ckpt.state.inflight_fence_owners.remove(&fence_key);
            }
            let prog_key = self.progress_key_for_source(source_table).unwrap_or(fence_key);
            let voq_cur = self.voq.table_committed_cursor(source_table);
            let ckpt_cur = self
                .ckpt
                .state
                .table_progress
                .get(&prog_key)
                .and_then(|p| p.committed_cursor.as_ref());
            let committed_cursor = match (ckpt_cur, voq_cur) {
                (Some(c), Some(v)) => match v.compare_monotonic(c) {
                    Some(Ordering::Greater) => Some(v.clone()),
                    _ => Some(c.clone()),
                },
                (Some(c), None) => Some(c.clone()),
                (None, Some(v)) => Some(v.clone()),
                (None, None) => None,
            };
            let prog = TableSyncProgress {
                phase: SyncPhase::Quarantined { reason },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor,
            };
            self.ckpt.state.table_progress.insert(prog_key, prog);
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(())
    }

    pub(crate) fn record_seg_err(
        &mut self,
        tid: &TableId,
        msg: String,
        requeue_seg: Option<TableVoqSegment>,
        force_quarantine: bool,
        rep: &mut VoqRoundReport,
    ) -> Result<(), ConnectorError> {
        let in_w2 = self.has_pending_w2_for_source(tid);
        if !in_w2 {
            if let Some(en) = self.tables.get_mut(tid) {
                if TransactionalTableSink::capabilities(&*en.sink).commit_guarantee == CommitGuarantee::TwoPhase {
                    en.needs_window1_abort = true;
                }
            } else if let Some(target_sink_id) = self.route_to_table.get(tid).cloned() {
                if let Some(slot) = self.routed_sinks.get_mut(&target_sink_id) {
                    if TransactionalTableSink::capabilities(&*slot.sink).commit_guarantee == CommitGuarantee::TwoPhase {
                        slot.needs_window1_abort = true;
                    }
                }
            }
        }
        let quarantined = if force_quarantine {
            self.voq.restore_quarantined(tid, msg.clone())?;
            true
        } else {
            self.voq.record_table_error(tid, &msg)?
        };
        if quarantined {
            self.persist_quarantine(tid, msg.clone())?;
            rep.newly_quarantined.push(tid.clone());
            self.quarantine_routed_siblings_on_truncate(tid, &msg, requeue_seg.as_ref(), rep)?;
        } else if !in_w2 {
            if let Some(seg) = requeue_seg { self.voq.requeue_segment_front(tid, seg); }
        }
        Ok(())
    }

    pub(crate) fn execute_single_segment(
        &mut self,
        tid: &TableId,
        seg: TableVoqSegment,
    ) -> Result<(bool, Vec<RecordBatch>), ConnectorError> {
        match seg {
            TableVoqSegment::Data(batches) => {
                self.flush_batches_for_table(tid, batches, None, None).map(|d| (false, d))
            }
            TableVoqSegment::Control(TableControlEvent::Truncated { cursor }) => {
                self.check_truncate_allowed(tid)?;
                self.drain_window2_pending_for_table(tid)?;
                let _ = self.invalidate_table_fingerprint_and_checksums(tid, true)?;
                self.flush_batches_for_table(tid, Vec::new(), Some(WriteMode::OverwriteTable), Some(cursor))
                    .map(|d| (false, d))
            }
            TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, cursor }) => {
                let mut ckpt_dirty = self.apply_table_schema_evolution(tid, new_spec, false)?;
                let staged_prog = (!self.voq.has_queued_items(tid))
                    .then(|| self.progress_key_for_source(tid))
                    .flatten()
                    .map(|key| {
                        ckpt_dirty = true;
                        (key.clone(), build_progress(self.ckpt.state.table_progress.get(&key), &Some(cursor.clone())))
                    });
                if ckpt_dirty {
                    let mut staged = self.ckpt.clone();
                    if let Some((key, prog)) = staged_prog { staged.state.table_progress.insert(key, prog); }
                    self.ckpt_store.save(&staged)?;
                    self.ckpt = staged;
                }
                self.voq.mark_table_committed(tid, cursor);
                Ok((true, Vec::new()))
            }
        }
    }

    pub(crate) fn flush_batches_for_table(
        &mut self,
        source_table: &TableId,
        drained: Vec<(OpaqueCursor, ChangelogBatch)>,
        override_mode: Option<WriteMode>,
        explicit_cursor: Option<OpaqueCursor>,
    ) -> Result<Vec<RecordBatch>, ConnectorError> {
        if let Some(target_sink_id) = self.route_to_table.get(source_table).cloned() {
            return self.flush_routed_join_batches(
                source_table,
                &target_sink_id,
                drained,
                override_mode,
                explicit_cursor,
            );
        }
        self.drain_window2_pending_for_table(source_table)?;
        let last_cur = explicit_cursor.or_else(|| drained.last().map(|(c, _)| c.clone()));
        let batches: Vec<_> = drained.into_iter().map(|(_, b)| b).collect();
        let preview_global = last_cur.as_ref().and_then(|_| {
            self.voq.preview_global_min_cursor_assuming_committed(&[source_table])
        });
        let Some(entry) = self.tables.get_mut(source_table) else {
            return Ok(Vec::new());
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id, table_ord: entry.table_ord, read_mode: ReadMode::CdcOnly,
            write_mode: entry.write_mode.clone(), drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once, ..Default::default()
        };
        let prev_prog = self.ckpt.state.table_progress.get(&entry.sink.table_id().canonical_key());
        let prog = build_progress(prev_prog, &last_cur);
        let mode = resolve_cdc_flush_write_mode(source_table, &entry.write_mode, override_mode)?;
        let stage = self.transforms.get_mut(source_table).map(|b| b.as_mut());
        let fp = self.fingerprints.get_mut(source_table);
        let res = commit_changelog_epoch_timed_with_global_cursor(
            &batches, &entry.sink_spec, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store,
            mode, prog, &cfg, stage, fp, preview_global,
        );
        if res.is_ok() {
            if let Some(c) = last_cur {
                self.voq.mark_table_committed(source_table, c);
            }
        }
        if self.fingerprints.get(source_table).is_some_and(|f| !f.is_enabled()) {
            self.fingerprints.remove(source_table);
        }
        res.map(|(_, dlqs, timing)| {
            self.last_table_work_us.insert(source_table.clone(), timing.per_table_work_us());
            self.stage_timings.record_table_epoch(&source_table.qualified_name(), &timing);
            dlqs
        })
    }

    /// Graceful `SIGTERM`/`SIGINT` drain: does NOT pull any new CDC events and NEVER flushes
    /// uncommitted `staged_txns`, draining ONLY committed VOQ segments + pending spilled commits
    /// and saving `sync_manifest.json` BEFORE `cdc.ack_cursor`.
    pub fn drain_committed_for_shutdown<S: MultiplexedCdcStream + ?Sized>(
        &mut self,
        cdc: &mut S,
    ) -> Result<VoqRoundReport, ConnectorError> {
        let mut rep = VoqRoundReport::default();
        let mut had_error = self.flush_active_tables(&mut rep)?;
        let chunk_budget = self.voq.config.max_txn_mem_bytes.max(1);
        while !had_error && self.voq.has_pending_spilled_commits() {
            let pumped = self.voq.pump_spilled_commits(chunk_budget)?;
            had_error = self.flush_active_tables(&mut rep)?;
            if pumped == 0 && !self.voq.has_pending_spilled_commits() {
                break;
            }
        }
        if let Some(min_cur) = self.voq.compute_global_min_cursor() {
            let regressed = self.ckpt.state.global_min_cursor.as_ref().is_some_and(|prev| {
                matches!(min_cur.compare_monotonic(prev), Some(std::cmp::Ordering::Less))
            });
            if !regressed {
                if self.ckpt.state.global_min_cursor.as_ref() != Some(&min_cur) {
                    self.ckpt.state.global_min_cursor = Some(min_cur.clone());
                    self.ckpt_store.save(&self.ckpt)?;
                }
                if self.last_acked_global_cursor.as_ref() != Some(&min_cur) {
                    cdc.ack_cursor(&min_cur)?;
                    self.last_acked_global_cursor = Some(min_cur);
                }
            }
            rep.acked_global_cursor = self.ckpt.state.global_min_cursor.clone();
        }
        Ok(rep)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use deltaring_state::MemStateStore;

    use super::*;
    use crate::coordinator::VoqConfig;
    use crate::model::{InFlightEpochFence, SinkCapabilities, SourceCapabilities};
    use crate::runner::checkpoint_store::MemorySyncCheckpointStore;
    use crate::runner::voq_driver::RegisteredTableEntry;
    use crate::schema_planner::TableSchemaPlan;
    use crate::sink_api::{PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp};

    struct FaultAbortSink {
        table: TableId,
        fail_abort: Arc<AtomicBool>,
    }

    impl SinkSchemaAdmin for FaultAbortSink {
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::TwoPhase,
                accepts_ordered_op_stream: false,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_exact_keyless_delete: false,
                supports_partial_column_update: false,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                case_sensitive_identifiers: true,
            }
        }
        fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn apply_plan(&mut self, _table: &TableId, _plan: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
    }

    impl TransactionalTableSink for FaultAbortSink {
        fn table_id(&self) -> &TableId { &self.table }
        fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
        fn begin_epoch(&mut self, _l: &str, _e: u64, _m: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, _op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { Ok(0) }
        fn prepare_epoch(&mut self, _l: &str, _e: u64) -> Result<PreparedToken, ConnectorError> {
            Ok(PreparedToken(vec![]))
        }
        fn commit_epoch(&mut self, _t: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            Ok(SinkReceipt { sink_kind: "mock", epoch_or_version: 1, physical_rows_written: 0, skipped_duplicate: false })
        }
        fn abort_by_label(&mut self, _l: &str, _t: Option<&PreparedToken>) -> Result<(), ConnectorError> {
            if self.fail_abort.load(Ordering::Acquire) {
                Err(ConnectorError::Transport("injected abort failure".into()))
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn r6_pe_1_persist_quarantine_retains_fence_and_flag_until_abort_succeeds() {
        let tid = TableId::new("public", "orders");
        let key = tid.canonical_key();
        let fail_abort = Arc::new(AtomicBool::new(true));
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let spec = TableSpec::new(tid.clone(), schema, vec!["id".into()]);
        let store = Arc::new(MemStateStore::new());
        let mut driver = MultiTableVoqDriver::new(
            7,
            SourceCapabilities::default(),
            VoqConfig::default(),
            store,
            MemorySyncCheckpointStore::default(),
        )
        .unwrap();
        driver.ckpt.state.inflight_epoch_fences.insert(
            key.clone(),
            InFlightEpochFence {
                table: tid.clone(),
                epoch_id: 2,
                txn_label: "lbl_2".into(),
                attempt: 1,
                payload_hash: 99,
                upper_cursor: None,
                split_desc: None,
                split_descs: Vec::new(),
                split_cursor: None,
            },
        );
        driver.ckpt.state.inflight_fence_owners.insert(key.clone(), tid.clone());
        driver.voq.register_table(tid.clone(), None);
        driver.tables.insert(
            tid.clone(),
            RegisteredTableEntry {
                table_ord: 1,
                source_caps: SourceCapabilities::default(),
                source_spec: spec.clone(),
                sink_spec: spec,
                write_mode: WriteMode::Upsert,
                needs_window1_abort: false,
                sink: Box::new(FaultAbortSink {
                    table: tid.clone(),
                    fail_abort: Arc::clone(&fail_abort),
                }),
            },
        );

        driver.persist_quarantine(&tid, "boom".into()).unwrap();
        assert!(driver.tables.get(&tid).unwrap().needs_window1_abort);
        assert!(driver.ckpt.state.inflight_epoch_fences.contains_key(&key));
        assert!(driver.ckpt.state.inflight_fence_owners.contains_key(&key));

        fail_abort.store(false, Ordering::Release);
        driver.persist_quarantine(&tid, "boom".into()).unwrap();
        assert!(!driver.tables.get(&tid).unwrap().needs_window1_abort);
        assert!(!driver.ckpt.state.inflight_epoch_fences.contains_key(&key));
        assert!(!driver.ckpt.state.inflight_fence_owners.contains_key(&key));
    }
}
