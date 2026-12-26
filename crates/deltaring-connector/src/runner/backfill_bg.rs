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

use crate::model::{ConnectorError, OpaqueCursor, SplitCursor, SplitDesc, TableId, TableSpec};
use crate::runner::split_pool::{
    run_parallel_split_pool, AdaptiveChunkController, TokenBucketLimiter,
};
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
    is_recovery: bool,
    used_exported_snapshot: bool,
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

struct BgBackfillPanicGuard {
    table: TableId,
    tx: mpsc::SyncSender<BackfillMsg>,
    stop: Arc<AtomicBool>,
    sent_terminal: bool,
}

impl Drop for BgBackfillPanicGuard {
    fn drop(&mut self) {
        if !self.sent_terminal && !self.stop.load(Ordering::Acquire) {
            let err = if thread::panicking() {
                "background backfill worker thread panicked"
            } else {
                "background backfill worker exited unexpectedly"
            };
            let _ = send_or_stop(
                &self.tx,
                BackfillMsg::Failed { table: self.table.clone(), error: err.into() },
                &self.stop,
            );
        }
    }
}

/// Manages live background snapshot backfills for tables dynamically added via `SIGHUP`
/// or recovered via `--online` `recover-table`.
pub struct BackgroundBackfillManager {
    tasks: BTreeMap<TableId, ActiveBackfillTask>,
    limiter: Arc<TokenBucketLimiter>,
    rr_cursor: usize,
}

impl BackgroundBackfillManager {
    pub fn new(limiter: Arc<TokenBucketLimiter>) -> Self {
        Self { tasks: BTreeMap::new(), limiter, rr_cursor: 0 }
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

    pub fn is_recovery_of(&self, table: &TableId) -> bool {
        self.tasks.get(table).is_some_and(|t| t.is_recovery)
    }

    pub fn used_exported_snapshot_of(&self, table: &TableId) -> bool {
        self.tasks.get(table).is_some_and(|t| t.used_exported_snapshot)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn_table_backfill(
        &mut self,
        src_spec: TableSpec,
        low_fence: OpaqueCursor,
        enumerator: Box<dyn ManagedBatchSource>,
        workers: Vec<Box<dyn ManagedBatchSource>>,
        initial_split_cursor: Option<SplitCursor>,
        min_rows: usize,
        max_rows: usize,
        target_latency_ms: u64,
        max_reorder_bytes: usize,
    ) -> Result<(), ConnectorError> {
        self.spawn_table_backfill_with_flags(
            src_spec, low_fence, enumerator, workers, initial_split_cursor,
            min_rows, max_rows, target_latency_ms, max_reorder_bytes, false, false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_table_backfill_with_flags(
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
        is_recovery: bool,
        used_exported_snapshot: bool,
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

        let guard_table = table_id.clone();
        let handle = thread::Builder::new()
            .name(t_name)
            .spawn(move || {
                let mut guard = BgBackfillPanicGuard {
                    table: guard_table,
                    tx: tx.clone(),
                    stop: Arc::clone(&stop_bg),
                    sent_terminal: false,
                };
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
                        guard.sent_terminal = true;
                        let _ = send_or_stop(
                            &tx,
                            BackfillMsg::Finished {
                                table: src_spec.id,
                                final_split_cursor: final_cur,
                            },
                            &stop_bg,
                        );
                    }
                    Ok((_, true)) => {
                        if stop_bg.load(Ordering::Acquire) {
                            guard.sent_terminal = true;
                        }
                    }
                    Err(e) => {
                        guard.sent_terminal = true;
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
            ActiveBackfillTask {
                low_fence, is_recovery, used_exported_snapshot, stop, rx: Some(rx), handle: Some(handle),
            },
        );
        Ok(())
    }

    pub fn try_recv(&mut self) -> Option<BackfillMsg> {
        let len = self.tasks.len();
        if len == 0 {
            self.rr_cursor = 0;
            return None;
        }
        let start = self.rr_cursor % len;
        let mut hit = None;
        for (idx, (table, task)) in self.tasks.iter_mut().enumerate().skip(start) {
            if let Some(res) = poll_task_rx(idx, table, task, len) {
                hit = Some(res);
                break;
            }
        }
        if hit.is_none() {
            for (idx, (table, task)) in self.tasks.iter_mut().enumerate().take(start) {
                if let Some(res) = poll_task_rx(idx, table, task, len) {
                    hit = Some(res);
                    break;
                }
            }
        }
        if let Some((next_cursor, msg)) = hit {
            self.rr_cursor = next_cursor;
            return Some(msg);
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

fn poll_task_rx(
    idx: usize,
    table: &TableId,
    task: &mut ActiveBackfillTask,
    len: usize,
) -> Option<(usize, BackfillMsg)> {
    let rx = task.rx.as_ref()?;
    match rx.try_recv() {
        Ok(msg) => {
            if matches!(msg, BackfillMsg::Finished { .. } | BackfillMsg::Failed { .. }) {
                task.rx = None;
            }
            Some(((idx + 1) % len, msg))
        }
        Err(mpsc::TryRecvError::Empty) => None,
        Err(mpsc::TryRecvError::Disconnected) => {
            task.rx = None;
            Some((
                (idx + 1) % len,
                BackfillMsg::Failed {
                    table: table.clone(),
                    error: "background backfill worker exited unexpectedly".into(),
                },
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disconnected_worker_channel_emits_single_failed_msg_and_preserves_task_until_complete() {
        let mut mgr = BackgroundBackfillManager::new(Arc::new(TokenBucketLimiter::new(None, None)));
        let tid = TableId::new("public", "early_exit");
        let (tx, rx) = mpsc::sync_channel(1);
        drop(tx);
        mgr.tasks.insert(
            tid.clone(),
            ActiveBackfillTask {
                low_fence: OpaqueCursor::from_u64(1),
                is_recovery: false,
                used_exported_snapshot: false,
                stop: Arc::new(AtomicBool::new(false)),
                rx: Some(rx),
                handle: None,
            },
        );
        let msg = mgr.try_recv().expect("disconnected rx must synthesize Failed");
        assert!(matches!(msg, BackfillMsg::Failed { ref table, .. } if table == &tid));
        assert!(mgr.is_backfilling(&tid), "task must stay registered until complete_task");
        assert!(mgr.try_recv().is_none(), "disconnected Failed must emit once");
        mgr.complete_task(&tid);
        assert!(!mgr.is_backfilling(&tid));
    }

    #[test]
    fn panic_guard_emits_failed_on_unexpected_non_panic_early_exit() {
        let tid = TableId::new("public", "unexpected_cancel");
        let (tx, rx) = mpsc::sync_channel(2);
        let stop = Arc::new(AtomicBool::new(false));
        {
            let _guard = BgBackfillPanicGuard {
                table: tid.clone(),
                tx,
                stop,
                sent_terminal: false,
            };
        }
        let msg = rx.try_recv().expect("guard Drop without sent_terminal or stop must send Failed");
        assert!(matches!(msg, BackfillMsg::Failed { ref table, .. } if table == &tid));
    }
}
