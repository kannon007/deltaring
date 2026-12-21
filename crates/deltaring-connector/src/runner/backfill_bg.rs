//! Single-Writer Non-Blocking SIGHUP Background Table Backfill Manager (`B2.1`).
//!
//! Background reader thread(s) enumerate & read snapshot splits through [`TokenBucketLimiter`]
//! and stream bounded chunks over `sync_channel(4)` to the main streaming loop, preserving
//! single-writer ownership of `sync_manifest.json`, `SyncIronLedger`, and `status.json`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, SplitCursor, SplitDesc, SyncPhase,
    TableId, TableSpec, TableSyncProgress,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::pipeline_runner::{commit_changelog_epoch_with_hooks, SyncRunnerConfig};
use crate::runner::snapshot_runner::effective_split_write_mode;
use crate::runner::split_pool::{
    run_parallel_split_pool, AdaptiveChunkController, TokenBucketLimiter,
};
use crate::runner::voq_driver::MultiTableVoqDriver;
use crate::source_api::ManagedBatchSource;

pub enum BackfillMsg {
    Chunk {
        table: TableId,
        split_desc: SplitDesc,
        next_cursor: SplitCursor,
        batches: Vec<DeltaBatch>,
    },
    Finished {
        table: TableId,
        final_split_cursor: Option<SplitCursor>,
    },
    Failed {
        table: TableId,
        error: String,
    },
}

struct ActiveBackfillTask {
    low_fence: OpaqueCursor,
    stop: Arc<AtomicBool>,
    rx: Option<mpsc::Receiver<BackfillMsg>>,
    handle: Option<JoinHandle<()>>,
}

fn send_or_stop(
    tx: &mpsc::SyncSender<BackfillMsg>,
    mut msg: BackfillMsg,
    stop: &AtomicBool,
) -> bool {
    loop {
        if stop.load(Ordering::Acquire) {
            return false;
        }
        match tx.try_send(msg) {
            Ok(()) => return true,
            Err(mpsc::TrySendError::Full(m)) => {
                msg = m;
                thread::sleep(Duration::from_millis(2));
            }
            Err(mpsc::TrySendError::Disconnected(_)) => return false,
        }
    }
}

/// Manages live background snapshot backfills for tables dynamically added via `SIGHUP`
/// or recovered via `--online` `recover-table`.
pub struct BackgroundBackfillManager {
    tasks: BTreeMap<TableId, ActiveBackfillTask>,
    limiter: Arc<TokenBucketLimiter>,
}

impl BackgroundBackfillManager {
    pub fn new(limiter: Arc<TokenBucketLimiter>) -> Self {
        Self { tasks: BTreeMap::new(), limiter }
    }

    pub fn active_tables(&self) -> Vec<TableId> {
        self.tasks.keys().cloned().collect()
    }

    pub fn is_backfilling(&self, table: &TableId) -> bool {
        self.tasks.contains_key(table)
    }

    pub fn low_fence_of(&self, table: &TableId) -> Option<&OpaqueCursor> {
        self.tasks.get(table).map(|t| &t.low_fence)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn_table_backfill(
        &mut self,
        src_spec: TableSpec,
        low_fence: OpaqueCursor,
        mut enumerator: Box<dyn ManagedBatchSource>,
        workers: Vec<Box<dyn ManagedBatchSource>>,
        initial_split_cursor: Option<SplitCursor>,
        min_rows: usize,
        max_rows: usize,
        target_latency_ms: u64,
        max_reorder_bytes: usize,
    ) -> Result<(), ConnectorError> {
        if self.tasks.contains_key(&src_spec.id) {
            return Ok(());
        }
        let table_id = src_spec.id.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let (tx, rx) = mpsc::sync_channel(4);
        let limiter = Arc::clone(&self.limiter);
        let t_name = format!("deltaring-bg-bf-{}", table_id.name);

        let handle = thread::Builder::new()
            .name(t_name)
            .spawn(move || {
                let mut adaptive = AdaptiveChunkController::new(min_rows, max_rows, target_latency_ms);
                let run_res = if workers.len() <= 1 {
                    run_inline_bg_splits(
                        &mut *enumerator,
                        &src_spec,
                        initial_split_cursor,
                        &mut adaptive,
                        &limiter,
                        &stop_bg,
                        &tx,
                    )
                } else {
                    run_parallel_split_pool(
                        &mut *enumerator,
                        workers,
                        &src_spec,
                        initial_split_cursor,
                        None,
                        &mut adaptive,
                        limiter,
                        max_reorder_bytes,
                        Some(&stop_bg),
                        |done| -> Result<bool, ConnectorError> {
                            let msg = BackfillMsg::Chunk {
                                table: src_spec.id.clone(),
                                split_desc: done.split_desc,
                                next_cursor: done.next_cursor,
                                batches: done.batches,
                            };
                            Ok(!send_or_stop(&tx, msg, &stop_bg))
                        },
                    )
                };

                match run_res {
                    Ok((final_cur, false)) => {
                        let _ = send_or_stop(
                            &tx,
                            BackfillMsg::Finished {
                                table: src_spec.id,
                                final_split_cursor: final_cur,
                            },
                            &stop_bg,
                        );
                    }
                    Ok((_, true)) => {}
                    Err(e) => {
                        let _ = send_or_stop(
                            &tx,
                            BackfillMsg::Failed {
                                table: src_spec.id,
                                error: e.to_string(),
                            },
                            &stop_bg,
                        );
                    }
                }
            })
            .map_err(|e| ConnectorError::Transport(format!("spawn background backfill thread: {e}")))?;

        self.tasks.insert(
            table_id,
            ActiveBackfillTask { low_fence, stop, rx: Some(rx), handle: Some(handle) },
        );
        Ok(())
    }

    pub fn try_recv(&self) -> Option<BackfillMsg> {
        for task in self.tasks.values() {
            if let Some(ref rx) = task.rx {
                if let Ok(msg) = rx.try_recv() {
                    return Some(msg);
                }
            }
        }
        None
    }

    pub fn complete_task(&mut self, table: &TableId) {
        if let Some(mut task) = self.tasks.remove(table) {
            task.stop.store(true, Ordering::Release);
            let _ = task.rx.take();
            if let Some(h) = task.handle.take() {
                let _ = h.join();
            }
        }
    }

    pub fn shutdown_all(&mut self) {
        let tasks = std::mem::take(&mut self.tasks);
        let mut handles = Vec::with_capacity(tasks.len());
        for mut task in tasks.into_values() {
            task.stop.store(true, Ordering::Release);
            let _ = task.rx.take();
            if let Some(h) = task.handle.take() {
                handles.push(h);
            }
        }
        for h in handles {
            let _ = h.join();
        }
    }
}

impl Drop for BackgroundBackfillManager {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

fn run_inline_bg_splits(
    source: &mut dyn ManagedBatchSource,
    src_spec: &TableSpec,
    mut cur: Option<SplitCursor>,
    adaptive: &mut AdaptiveChunkController,
    limiter: &TokenBucketLimiter,
    stop: &AtomicBool,
    tx: &mpsc::SyncSender<BackfillMsg>,
) -> Result<(Option<SplitCursor>, bool), ConnectorError> {
    while !stop.load(Ordering::Acquire) {
        let Some((split_desc, next_cur)) = source.next_split(src_spec, cur.as_ref(), adaptive.current_rows())? else {
            return Ok((cur, false));
        };
        let t0 = std::time::Instant::now();
        let batches: Vec<DeltaBatch> = source
            .read_split(src_spec, &split_desc)?
            .collect::<Result<Vec<_>, _>>()?;
        adaptive.observe_split_latency_ms(t0.elapsed().as_millis() as u64);
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let bytes: u64 = batches.iter().map(|b| b.payload.get_array_memory_size() as u64).sum();
        if limiter.acquire(rows, bytes, Some(stop)) {
            return Ok((cur, true));
        }
        if !send_or_stop(
            tx,
            BackfillMsg::Chunk {
                table: src_spec.id.clone(),
                split_desc,
                next_cursor: next_cur.clone(),
                batches,
            },
            stop,
        ) {
            return Ok((cur, true));
        }
        cur = Some(next_cur);
    }
    Ok((cur, true))
}

impl<C: SyncCheckpointStore> MultiTableVoqDriver<C> {
    /// Places a newly added or recovered table into `TableVoqState::Backfilling` and durably
    /// persists `SyncPhase::EnumeratingSplits` with `low_fence` BEFORE spawning background reads.
    pub fn begin_table_backfill(
        &mut self,
        source_table: &TableId,
        low_fence: OpaqueCursor,
    ) -> Result<(), ConnectorError> {
        if self.voq.table_state(source_table).is_none() {
            return Err(ConnectorError::InvalidInput(format!("unregistered table '{source_table}'")));
        }
        let mut staged = self.ckpt.clone();
        if let Some(entry) = self.tables.get(source_table) {
            let tbl_key = entry.sink.table_id().canonical_key();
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

    /// Commits one ordered snapshot split chunk delivered from [`BackgroundBackfillManager`]
    /// on the single-writer main loop.
    pub fn commit_backfill_chunk(
        &mut self,
        source_table: &TableId,
        split_desc: SplitDesc,
        next_cursor: SplitCursor,
        batches: Vec<DeltaBatch>,
        low_fence: &OpaqueCursor,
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
        let cbs: Vec<ChangelogBatch> = batches.into_iter().map(ChangelogBatch::from_deltaring).collect();
        let cfg = SyncRunnerConfig {
            pipeline_id: self.pipeline_id,
            table_ord: entry.table_ord,
            read_mode: ReadMode::SnapshotThenCdc,
            write_mode: entry.write_mode.clone(),
            drop_policy: self.drop_policy,
            low_fence: Some(low_fence.clone()),
            ..Default::default()
        };
        let eff_mode = effective_split_write_mode(first_split, &cfg, &entry.sink_spec);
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
        let replayed = self.voq.finish_table_backfill(source_table)?;
        if let Some(entry) = self.tables.get(source_table) {
            let tbl_key = entry.sink.table_id().canonical_key();
            let has_overlap = high_fence.as_ref().is_some_and(|hf| hf != &low_fence);
            self.ckpt.state.table_progress.insert(
                tbl_key,
                TableSyncProgress {
                    phase: if has_overlap { SyncPhase::CatchingUpToFence } else { SyncPhase::LiveStreaming },
                    split_cursor: None,
                    inflight_splits: Vec::new(),
                    high_fence,
                    committed_cursor: Some(low_fence),
                },
            );
            self.ckpt_store.save(&self.ckpt)?;
        }
        Ok(replayed)
    }

    pub fn fail_table_backfill(&mut self, source_table: &TableId, reason: String) -> Result<(), ConnectorError> {
        self.voq.restore_quarantined(source_table, reason.clone())?;
        self.persist_quarantine(source_table, reason)
    }
}
