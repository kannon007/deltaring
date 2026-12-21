//! Driver-Side Background Backfill Lifecycle (`MultiTableVoqDriver`) (`B2.1` + `P0-3`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, SplitCursor, SplitDesc, SyncPhase,
    TableId, TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::pipeline_runner::{commit_changelog_epoch_with_hooks, SyncRunnerConfig};
use crate::runner::snapshot_commit::effective_split_write_mode;
use crate::runner::voq_driver::MultiTableVoqDriver;
use crate::sink_api::TransactionalTableSink;

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Places a newly added or recovered table into `TableVoqState::Backfilling` and durably
    /// persists `SyncPhase::EnumeratingSplits` with `low_fence` BEFORE spawning background reads.
    pub fn begin_table_backfill(
        &mut self,
        source_table: &TableId,
        low_fence: OpaqueCursor,
    ) -> Result<(), ConnectorError> {
        self.begin_table_backfill_with_recovery(source_table, low_fence, false)
    }

    /// Places a newly added or `--online`-recovered table into `TableVoqState::Backfilling`,
    /// durably persisting `overwrite_first_split_tables` when `is_recovery && write_mode == Append`.
    pub(crate) fn begin_table_backfill_with_recovery(
        &mut self,
        source_table: &TableId,
        low_fence: OpaqueCursor,
        is_recovery: bool,
    ) -> Result<(), ConnectorError> {
        if self.voq.table_state(source_table).is_none() {
            return Err(ConnectorError::InvalidInput(format!("unregistered table '{source_table}'")));
        }
        let mut staged = self.ckpt.clone();
        if let Some(entry) = self.tables.get(source_table) {
            let tbl_key = entry.sink.table_id().canonical_key();
            if is_recovery && entry.write_mode == WriteMode::Append {
                staged.state.overwrite_first_split_tables.insert(tbl_key.clone());
            } else {
                staged.state.overwrite_first_split_tables.remove(&tbl_key);
            }
            staged.state.table_progress.insert(
                tbl_key,
                TableSyncProgress {
                    phase: SyncPhase::EnumeratingSplits,
                    split_cursor: None,
                    inflight_splits: Vec::new(),
                    high_fence: None,
                    committed_cursor: Some(low_fence.clone()),
                },
            );
            self.ckpt_store.save(&staged)?;
        }
        self.voq.begin_table_backfill(source_table, low_fence)?;
        self.ckpt = staged;
        Ok(())
    }

    /// Commits one ordered snapshot split chunk delivered from [`crate::runner::BackgroundBackfillManager`]
    /// on the single-writer main loop.
    pub fn commit_backfill_chunk(
        &mut self,
        source_table: &TableId,
        split_desc: SplitDesc,
        next_cursor: SplitCursor,
        batches: Vec<DeltaBatch>,
        low_fence: &OpaqueCursor,
    ) -> Result<(), ConnectorError> {
        self.commit_backfill_chunk_for_recovery(
            source_table, split_desc, next_cursor, batches, low_fence, false,
        )
    }

    /// Commits one ordered snapshot split chunk, upgrading split 0 of `WriteMode::Append` to
    /// `WriteMode::OverwriteTable` during `--online` recovery to prevent 2x duplication / PK errors.
    pub(crate) fn commit_backfill_chunk_for_recovery(
        &mut self,
        source_table: &TableId,
        split_desc: SplitDesc,
        next_cursor: SplitCursor,
        batches: Vec<DeltaBatch>,
        low_fence: &OpaqueCursor,
        is_recovery: bool,
    ) -> Result<(), ConnectorError> {
        let Some(entry) = self.tables.get_mut(source_table) else { return Ok(()); };
        let tbl_key = entry.sink.table_id().canonical_key();
        let first_split = self
            .ckpt
            .state
            .table_progress
            .get(&tbl_key)
            .and_then(|p| p.split_cursor.as_ref())
            .is_none();
        let overwrite_first = is_recovery || self.ckpt.state.overwrite_first_split_tables.contains(&tbl_key);
        let cbs: Vec<ChangelogBatch> = batches.into_iter().map(ChangelogBatch::from_deltaring).collect();
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id,
            table_ord: entry.table_ord,
            read_mode: ReadMode::SnapshotThenCdc,
            write_mode: entry.write_mode.clone(),
            drop_policy: self.drop_policy,
            require_exact_once: self.require_exact_once,
            low_fence: Some(low_fence.clone()),
            ..Default::default()
        };
        let sink_caps = TransactionalTableSink::capabilities(&*entry.sink);
        let eff_mode = effective_split_write_mode(first_split, overwrite_first, &cfg, &entry.sink_spec, sink_caps);
        let prog = TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: Some(next_cursor),
            inflight_splits: vec![split_desc],
            high_fence: None,
            committed_cursor: Some(low_fence.clone()),
        };
        let stage = self.transforms.get_mut(source_table).map(|b| b.as_mut());
        let fp = self.fingerprints.get_mut(source_table);
        let _ = commit_changelog_epoch_with_hooks(
            &cbs, &entry.sink_spec, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store,
            eff_mode, prog, &cfg, stage, fp,
        )?;
        Ok(())
    }

    /// Finishes background backfill for `source_table`, draining any Fjall-spilled live CDC backlog
    /// into `ActiveInMemory` and transitioning to `CatchingUpToFence` or `LiveStreaming`.
    pub fn complete_table_backfill(
        &mut self,
        source_table: &TableId,
        low_fence: OpaqueCursor,
        high_fence: Option<OpaqueCursor>,
    ) -> Result<usize, ConnectorError> {
        self.complete_table_backfill_with_recovery(source_table, low_fence, high_fence, false)
    }

    /// Finishes background backfill, committing an empty `OverwriteTable` epoch when 0 splits were
    /// emitted under `is_recovery && WriteMode::Append` (or `WriteMode::OverwriteTable`).
    pub(crate) fn complete_table_backfill_with_recovery(
        &mut self,
        source_table: &TableId,
        low_fence: OpaqueCursor,
        high_fence: Option<OpaqueCursor>,
        is_recovery: bool,
    ) -> Result<usize, ConnectorError> {
        let mut empty_overwrite_mode: Option<WriteMode> = None;
        let mut final_prog_opt: Option<(String, TableSyncProgress)> = None;
        if let Some(entry) = self.tables.get(source_table) {
            let tbl_key = entry.sink.table_id().canonical_key();
            let no_splits = self
                .ckpt
                .state
                .table_progress
                .get(&tbl_key)
                .and_then(|p| p.split_cursor.as_ref())
                .is_none();
            let overwrite_first = is_recovery || self.ckpt.state.overwrite_first_split_tables.contains(&tbl_key);
            let has_overlap = high_fence.as_ref().is_some_and(|hf| hf != &low_fence);
            final_prog_opt = Some((
                tbl_key,
                TableSyncProgress {
                    phase: if has_overlap { SyncPhase::CatchingUpToFence } else { SyncPhase::LiveStreaming },
                    split_cursor: None,
                    inflight_splits: Vec::new(),
                    high_fence,
                    committed_cursor: Some(low_fence.clone()),
                },
            ));
            if no_splits {
                if overwrite_first && entry.write_mode == WriteMode::Append {
                    empty_overwrite_mode = Some(WriteMode::OverwriteTable);
                } else if matches!(entry.write_mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
                    empty_overwrite_mode = Some(entry.write_mode.clone());
                }
            }
        }
        if let (Some(ov_mode), Some((_, final_prog))) = (empty_overwrite_mode, final_prog_opt.as_ref()) {
            let entry = self.tables.get_mut(source_table).expect("checked registered");
            let cfg = SyncRunnerConfig {
                pipeline_id: self.pipeline_id,
                table_ord: entry.table_ord,
                read_mode: ReadMode::SnapshotThenCdc,
                write_mode: ov_mode.clone(),
                drop_policy: self.drop_policy,
                require_exact_once: self.require_exact_once,
                low_fence: Some(low_fence),
                ..Default::default()
            };
            let stage = self.transforms.get_mut(source_table).map(|b| b.as_mut());
            let fp = self.fingerprints.get_mut(source_table);
            let _ = commit_changelog_epoch_with_hooks(
                &[], &entry.sink_spec, &mut *entry.sink, &mut self.ckpt, &mut self.ckpt_store,
                ov_mode, final_prog.clone(), &cfg, stage, fp,
            )?;
            return self.voq.finish_table_backfill(source_table);
        }
        let replayed = self.voq.finish_table_backfill(source_table)?;
        if let Some((tbl_key, final_prog)) = final_prog_opt {
            self.ckpt.state.overwrite_first_split_tables.remove(&tbl_key);
            self.ckpt.state.table_progress.insert(tbl_key, final_prog);
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(replayed)
    }

    pub fn fail_table_backfill(&mut self, source_table: &TableId, reason: String) -> Result<(), ConnectorError> {
        self.voq.restore_quarantined(source_table, reason.clone())?;
        self.persist_quarantine(source_table, reason)
    }
}
