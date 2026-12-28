//! Bounded Concurrent `SplitReader` Pool (`std::thread::scope`, zero `tokio`),
//! Dual Token-Bucket Rate Limiter (rows/s & bytes/s), and AIMD Adaptive Chunk Controller (`B2.2`).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use deltaring_core::DeltaBatch;

use crate::model::{ConnectorError, OpaqueCursor, SplitCursor, SplitDesc, TableSpec};
pub use crate::runner::split_pool_ctrl::{AdaptiveChunkController, TokenBucketLimiter};
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

/// Completed split ready for strict monotonic `seq_id` commit.
pub struct CompletedSplit {
    pub seq_id: u64,
    pub split_desc: SplitDesc,
    pub next_cursor: SplitCursor,
    pub incremental_cursor: Option<OpaqueCursor>,
    pub batches: Vec<DeltaBatch>,
    pub elapsed_ms: u64,
    pub approx_bytes: usize,
}

struct SplitTask {
    seq_id: u64,
    split_desc: SplitDesc,
    next_cursor: SplitCursor,
    incremental_cursor: Option<OpaqueCursor>,
}

struct WorkerPanicGuard<'a> {
    cancel: &'a AtomicBool,
    tx: mpsc::Sender<Result<CompletedSplit, ConnectorError>>,
}

impl Drop for WorkerPanicGuard<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.cancel.store(true, Ordering::Release);
            let _ = self.tx.send(Err(ConnectorError::Protocol("split worker panicked".into())));
        }
    }
}

struct SharedPoolState {
    ordered: VecDeque<CompletedSplit>,
    dispatched: u64,
    received: u64,
    committed: u64,
    buffered_bytes: usize,
    reorder_done: bool,
    error: Option<ConnectorError>,
}

impl SharedPoolState {
    #[inline]
    fn inflight(&self) -> usize {
        self.dispatched.saturating_sub(self.received) as usize
    }
    #[inline]
    fn buffered_splits(&self) -> usize {
        self.received.saturating_sub(self.committed) as usize
    }
}

/// Runs bounded pipelined parallel `SplitReader` workers (`std::thread::scope`, zero `tokio`):
/// reader workers + dedicated reorder collector thread run concurrently with `on_ordered_split`
/// commit, strictly honoring `max_reorder_bytes` memory cap, ascending `seq_id` order,
/// cancellation, `stop_flag`, and panic/error propagation.
#[allow(clippy::too_many_arguments)]
pub fn run_parallel_split_pool<S, F, E>(
    enumerator: &mut S,
    workers: Vec<Box<dyn ManagedBatchSource>>,
    src_spec: &TableSpec,
    initial_cursor: Option<SplitCursor>,
    fenced_first: Option<(SplitDesc, SplitCursor)>,
    adaptive: &mut AdaptiveChunkController,
    limiter: Arc<TokenBucketLimiter>,
    max_reorder_bytes: usize,
    stop_flag: Option<&AtomicBool>,
    on_ordered_split: F,
) -> Result<(Option<SplitCursor>, bool), ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    F: FnMut(CompletedSplit) -> Result<bool, E>,
    E: Into<ConnectorError>,
{
    run_parallel_split_pool_opt(
        enumerator, workers, src_spec, initial_cursor, fenced_first,
        adaptive, limiter, max_reorder_bytes, stop_flag, on_ordered_split, true,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_parallel_split_pool_opt<S, F, E>(
    enumerator: &mut S,
    mut workers: Vec<Box<dyn ManagedBatchSource>>,
    src_spec: &TableSpec,
    initial_cursor: Option<SplitCursor>,
    fenced_first: Option<(SplitDesc, SplitCursor)>,
    adaptive: &mut AdaptiveChunkController,
    limiter: Arc<TokenBucketLimiter>,
    max_reorder_bytes: usize,
    stop_flag: Option<&AtomicBool>,
    mut on_ordered_split: F,
    extract_inc_cursor: bool,
) -> Result<(Option<SplitCursor>, bool), ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    F: FnMut(CompletedSplit) -> Result<bool, E>,
    E: Into<ConnectorError>,
{
    let p = workers.len().max(1);
    let max_inflight = (p.saturating_mul(3)).clamp(4, 24);
    let mem_cap = if max_reorder_bytes == 0 {
        64 * 1024 * 1024
    } else {
        max_reorder_bytes.max(1024 * 1024)
    };
    let cancel = AtomicBool::new(false);
    let shared = Mutex::new(SharedPoolState {
        ordered: VecDeque::new(),
        dispatched: 0,
        received: 0,
        committed: 0,
        buffered_bytes: 0,
        reorder_done: false,
        error: None,
    });
    let cvar = Condvar::new();

    let (task_tx, task_rx) = mpsc::sync_channel::<SplitTask>(max_inflight);
    let mut task_tx_opt = Some(task_tx);
    let task_rx = Arc::new(Mutex::new(task_rx));

    let mut enum_cur = initial_cursor.clone();
    let mut committed_cur = initial_cursor;
    let mut fenced = fenced_first;
    let mut next_dispatch_seq = 0u64;
    let mut exhausted = false;
    let mut interrupted = false;
    let mut first_err: Option<ConnectorError> = None;
    let mut pending_task: Option<SplitTask> = None;

    thread::scope(|s| {
        let (res_tx, res_rx) = mpsc::channel::<Result<CompletedSplit, ConnectorError>>();
        let mut handles = Vec::with_capacity(workers.len() + 1);
        for mut wsrc in workers.drain(..) {
            let (rx, tx, lim, spec_ref, cancel_ref) =
                (Arc::clone(&task_rx), res_tx.clone(), Arc::clone(&limiter), src_spec, &cancel);
            handles.push(s.spawn(move || {
                let guard = WorkerPanicGuard { cancel: cancel_ref, tx };
                loop {
                    if cancel_ref.load(Ordering::Acquire) || stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                        break;
                    }
                    let Ok(task) = rx.lock().unwrap_or_else(|e| e.into_inner()).recv() else { break };
                    let t0 = Instant::now();
                    let read_res = wsrc.read_split(spec_ref, &task.split_desc).and_then(|it| it.collect::<Result<Vec<_>, _>>());
                    let elapsed_ms = t0.elapsed().as_millis() as u64;
                    match read_res {
                        Ok(batches) => {
                            let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
                            let approx_bytes: usize = batches.iter().map(|b| b.payload.get_array_memory_size().max(64)).sum();
                            if lim.acquire(rows, approx_bytes as u64, stop_flag) {
                                cancel_ref.store(true, Ordering::Release);
                                break;
                            }
                            let done = CompletedSplit {
                                seq_id: task.seq_id, split_desc: task.split_desc, next_cursor: task.next_cursor,
                                incremental_cursor: task.incremental_cursor, batches, elapsed_ms, approx_bytes,
                            };
                            if guard.tx.send(Ok(done)).is_err() { break; }
                        }
                        Err(e) => {
                            cancel_ref.store(true, Ordering::Release);
                            let _ = guard.tx.send(Err(e));
                            break;
                        }
                    }
                }
            }));
        }
        drop(res_tx);
        drop(task_rx);

        // Dedicated reorderer thread continuously drains worker results into ascending `seq_id` order
        // so reader workers never stall behind slow `on_ordered_split` sink commits.
        let (shared_ref, cvar_ref, cancel_ref) = (&shared, &cvar, &cancel);
        handles.push(s.spawn(move || {
            let mut reorder: BTreeMap<u64, CompletedSplit> = BTreeMap::new();
            let mut next_ready_seq = 0u64;
            while let Ok(msg) = res_rx.recv() {
                match msg {
                    Ok(done) => {
                        let bytes = done.approx_bytes;
                        reorder.insert(done.seq_id, done);
                        let mut st = shared_ref.lock().unwrap_or_else(|e| e.into_inner());
                        st.received += 1;
                        st.buffered_bytes = st.buffered_bytes.saturating_add(bytes);
                        while let Some(ready) = reorder.remove(&next_ready_seq) {
                            next_ready_seq += 1;
                            st.ordered.push_back(ready);
                        }
                        cvar_ref.notify_all();
                    }
                    Err(e) => {
                        cancel_ref.store(true, Ordering::Release);
                        let mut st = shared_ref.lock().unwrap_or_else(|e| e.into_inner());
                        if st.error.is_none() { st.error = Some(e); }
                        st.reorder_done = true;
                        cvar_ref.notify_all();
                        return;
                    }
                }
            }
            let mut st = shared_ref.lock().unwrap_or_else(|e| e.into_inner());
            st.reorder_done = true;
            cvar_ref.notify_all();
        }));

        loop {
            if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                interrupted = true;
                cancel.store(true, Ordering::Release);
                break;
            }
            // Top up split dispatch queue BEFORE committing ordered splits so workers run in parallel!
            loop {
                if (exhausted && pending_task.is_none())
                    || cancel.load(Ordering::Acquire)
                    || stop_flag.is_some_and(|f| f.load(Ordering::Acquire))
                {
                    break;
                }
                let can_dispatch = {
                    let st = shared.lock().unwrap_or_else(|e| e.into_inner());
                    st.inflight() < max_inflight
                        && (st.buffered_bytes < mem_cap || (st.inflight() == 0 && st.buffered_splits() == 0))
                };
                if !can_dispatch {
                    break;
                }
                let task = if let Some(t) = pending_task.take() {
                    t
                } else {
                    let next_pair = if let Some(pair) = fenced.take() {
                        Ok(Some(pair))
                    } else {
                        enumerator.next_split(src_spec, enum_cur.as_ref(), adaptive.current_rows())
                    };
                    match next_pair {
                        Ok(Some((split_desc, next_cursor))) => {
                            enum_cur = Some(next_cursor.clone());
                            let incremental_cursor = if extract_inc_cursor {
                                enumerator.extract_incremental_resume_cursor(&next_cursor)
                            } else {
                                None
                            };
                            let seq_id = next_dispatch_seq;
                            next_dispatch_seq += 1;
                            SplitTask { seq_id, split_desc, next_cursor, incremental_cursor }
                        }
                        Ok(None) => {
                            exhausted = true;
                            task_tx_opt.take();
                            break;
                        }
                        Err(e) => {
                            first_err = Some(e);
                            cancel.store(true, Ordering::Release);
                            break;
                        }
                    }
                };
                let Some(ref tx) = task_tx_opt else { pending_task = Some(task); break; };
                // Increment `dispatched` BEFORE `try_send` so a fast worker+reorderer completing
                // immediately can NEVER race `received` ahead of `dispatched`.
                {
                    let mut st = shared.lock().unwrap_or_else(|e| e.into_inner());
                    st.dispatched += 1;
                }
                match tx.try_send(task) {
                    Ok(()) => {}
                    Err(mpsc::TrySendError::Full(t) | mpsc::TrySendError::Disconnected(t)) => {
                        let mut st = shared.lock().unwrap_or_else(|e| e.into_inner());
                        st.dispatched -= 1;
                        pending_task = Some(t);
                        break;
                    }
                }
            }
            if first_err.is_some() { break; }
            if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                interrupted = true;
                cancel.store(true, Ordering::Release);
                break;
            }

            let next_ready = {
                let mut st = shared.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(e) = st.error.take() {
                    first_err = Some(e);
                    cancel.store(true, Ordering::Release);
                    break;
                }
                if let Some(ready) = st.ordered.pop_front() {
                    Some(ready)
                } else if exhausted && pending_task.is_none() && st.committed == st.dispatched {
                    break;
                } else if st.reorder_done {
                    if let Some(e) = st.error.take() {
                        first_err = Some(e);
                    } else if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                        interrupted = true;
                    } else if !exhausted || pending_task.is_some() || st.committed < st.dispatched {
                        first_err = Some(ConnectorError::Protocol(
                            "split worker pool disconnected before snapshot completed".into(),
                        ));
                    }
                    cancel.store(true, Ordering::Release);
                    break;
                } else {
                    let (mut st2, _) = cvar.wait_timeout(st, Duration::from_millis(25)).unwrap_or_else(|e| e.into_inner());
                    if let Some(e) = st2.error.take() {
                        first_err = Some(e);
                        cancel.store(true, Ordering::Release);
                        break;
                    }
                    st2.ordered.pop_front()
                }
            };

            if let Some(ready) = next_ready {
                let ready_bytes = ready.approx_bytes;
                let done_cur = ready.next_cursor.clone();
                adaptive.observe_split_latency_ms(ready.elapsed_ms);
                let cb_res = on_ordered_split(ready);
                {
                    let mut st = shared.lock().unwrap_or_else(|e| e.into_inner());
                    st.buffered_bytes = st.buffered_bytes.saturating_sub(ready_bytes);
                    st.committed += 1;
                }
                match cb_res {
                    Ok(should_stop) => {
                        committed_cur = Some(done_cur);
                        if should_stop {
                            interrupted = true;
                            cancel.store(true, Ordering::Release);
                            break;
                        }
                    }
                    Err(e) => {
                        first_err = Some(e.into());
                        cancel.store(true, Ordering::Release);
                        break;
                    }
                }
            }
        }

        cancel.store(true, Ordering::Release);
        task_tx_opt.take();
        for h in handles {
            if h.join().is_err() && first_err.is_none() {
                first_err = Some(ConnectorError::Protocol("split worker panicked".into()));
            }
        }
    });

    if let Some(e) = first_err {
        return Err(e);
    }
    Ok((committed_cur, interrupted))
}
