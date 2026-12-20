//! Bounded Concurrent `SplitReader` Pool (`std::thread::scope`, zero `tokio`),
//! Dual Token-Bucket Rate Limiter (rows/s & bytes/s), and AIMD Adaptive Chunk Controller (`B2.2`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use deltaring_core::DeltaBatch;

use crate::model::{ConnectorError, OpaqueCursor, SplitCursor, SplitDesc, TableSpec};
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

struct BucketAxis {
    rate_per_sec: f64,
    burst: f64,
    tokens: f64,
}

impl BucketAxis {
    fn new(rate_per_sec: u64) -> Self {
        let r = rate_per_sec.max(1) as f64;
        Self { rate_per_sec: r, burst: r, tokens: r }
    }

    fn refill(&mut self, elapsed_secs: f64) {
        self.tokens = (self.tokens + elapsed_secs * self.rate_per_sec).min(self.burst);
    }

    fn take_or_wait_secs(&mut self, units: u64) -> f64 {
        let cost = (units as f64).min(self.burst);
        self.tokens -= cost;
        if self.tokens >= 0.0 {
            0.0
        } else {
            (-self.tokens) / self.rate_per_sec
        }
    }
}

struct LimiterState {
    last_refill: Instant,
    rows: Option<BucketAxis>,
    bytes: Option<BucketAxis>,
}

/// Thread-safe token-bucket rate limiter capping snapshot read throughput in rows/s and bytes/s.
pub struct TokenBucketLimiter {
    inner: Mutex<LimiterState>,
}

impl TokenBucketLimiter {
    pub fn new(max_rows_per_sec: Option<u64>, max_bytes_per_sec: Option<u64>) -> Self {
        Self {
            inner: Mutex::new(LimiterState {
                last_refill: Instant::now(),
                rows: max_rows_per_sec.map(BucketAxis::new),
                bytes: max_bytes_per_sec.map(BucketAxis::new),
            }),
        }
    }

    pub fn is_active(&self) -> bool {
        let g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        g.rows.is_some() || g.bytes.is_some()
    }

    /// Consumes `(rows, bytes)` tokens and sleeps in `<= 50ms` slices if over quota.
    /// Returns `true` if interrupted by `stop_flag`.
    pub fn acquire(&self, rows: u64, bytes: u64, stop_flag: Option<&AtomicBool>) -> bool {
        let wait_secs = {
            let mut g = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if g.rows.is_none() && g.bytes.is_none() {
                return false;
            }
            let now = Instant::now();
            let elapsed = now.duration_since(g.last_refill).as_secs_f64();
            g.last_refill = now;
            let mut wait = 0.0f64;
            if let Some(ref mut r) = g.rows {
                r.refill(elapsed);
                wait = wait.max(r.take_or_wait_secs(rows));
            }
            if let Some(ref mut b) = g.bytes {
                b.refill(elapsed);
                wait = wait.max(b.take_or_wait_secs(bytes));
            }
            wait
        };
        if wait_secs <= 0.0 {
            return false;
        }
        let mut rem = Duration::from_secs_f64(wait_secs.min(60.0));
        while !rem.is_zero() {
            if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                return true;
            }
            let step = rem.min(Duration::from_millis(50));
            thread::sleep(step);
            rem = rem.saturating_sub(step);
        }
        false
    }
}

/// AIMD chunk-row controller halving chunk size when source read latency spikes above target.
#[derive(Clone, Debug)]
pub struct AdaptiveChunkController {
    min_rows: usize,
    max_rows: usize,
    current_rows: usize,
    target_latency_ms: u64,
    ewma_ms: f64,
}

impl AdaptiveChunkController {
    pub fn new(min_rows: usize, max_rows: usize, target_latency_ms: u64) -> Self {
        let hi = max_rows.max(1);
        let lo = min_rows.max(1).min(hi);
        Self {
            min_rows: lo,
            max_rows: hi,
            current_rows: hi,
            target_latency_ms: target_latency_ms.max(1),
            ewma_ms: 0.0,
        }
    }

    pub fn current_rows(&self) -> usize {
        self.current_rows
    }

    pub fn observe_split_latency_ms(&mut self, observed_ms: u64) -> usize {
        let obs = observed_ms as f64;
        self.ewma_ms = if self.ewma_ms == 0.0 { obs } else { 0.7 * self.ewma_ms + 0.3 * obs };
        let target = self.target_latency_ms as f64;
        if obs > target || self.ewma_ms > target {
            self.current_rows = (self.current_rows / 2).max(self.min_rows);
        } else if self.ewma_ms < target * 0.5 && self.current_rows < self.max_rows {
            let inc = (self.max_rows / 8).max(1);
            self.current_rows = self.current_rows.saturating_add(inc).min(self.max_rows);
        }
        self.current_rows
    }
}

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

/// Runs bounded parallel `SplitReader` workers (`std::thread::scope`, zero `tokio`),
/// capping sync channel capacity to `P.clamp(2, 6)`, in-flight splits to `(P + 2).min(2 * P)`,
/// and reorder buffer RAM to `max_reorder_bytes`, invoking `on_ordered_split` strictly in ascending `seq_id` order.
#[allow(clippy::too_many_arguments)]
pub fn run_parallel_split_pool<S, F, E>(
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
) -> Result<(Option<SplitCursor>, bool), ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
    F: FnMut(CompletedSplit) -> Result<bool, E>,
    E: Into<ConnectorError>,
{
    let p = workers.len().max(1);
    let chan_cap = p.clamp(2, 6);
    let max_inflight = p.saturating_add(2).min(p * 2).max(2);
    let mem_cap = if max_reorder_bytes == 0 {
        64 * 1024 * 1024
    } else {
        max_reorder_bytes.max(1024 * 1024)
    };
    let cancel = AtomicBool::new(false);

    let (task_tx, task_rx) = mpsc::sync_channel::<SplitTask>(chan_cap);
    let task_rx = Arc::new(Mutex::new(task_rx));

    let mut enum_cur = initial_cursor.clone();
    let mut committed_cur = initial_cursor;
    let mut fenced = fenced_first;
    let mut next_dispatch_seq = 0u64;
    let mut next_commit_seq = 0u64;
    let mut inflight = 0usize;
    let mut reorder_bytes = 0usize;
    let mut exhausted = false;
    let mut interrupted = false;
    let mut reorder: BTreeMap<u64, CompletedSplit> = BTreeMap::new();
    let mut first_err: Option<ConnectorError> = None;

    thread::scope(|s| {
        let (res_tx, res_rx) = mpsc::sync_channel::<Result<CompletedSplit, ConnectorError>>(chan_cap);
        for mut wsrc in workers.drain(..) {
            let rx = Arc::clone(&task_rx);
            let tx = res_tx.clone();
            let lim = Arc::clone(&limiter);
            let spec_ref = src_spec;
            let cancel_ref = &cancel;
            s.spawn(move || loop {
                if cancel_ref.load(Ordering::Acquire) || stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                    break;
                }
                let task = {
                    let guard = rx.lock().unwrap_or_else(|e| e.into_inner());
                    guard.recv()
                };
                let Ok(task) = task else { break };
                let t0 = Instant::now();
                let read_res = wsrc
                    .read_split(spec_ref, &task.split_desc)
                    .and_then(|it| it.collect::<Result<Vec<_>, _>>());
                let elapsed_ms = t0.elapsed().as_millis() as u64;
                match read_res {
                    Ok(batches) => {
                        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
                        let approx_bytes: usize = batches
                            .iter()
                            .map(|b| b.payload.get_array_memory_size().max(64))
                            .sum();
                        if lim.acquire(rows, approx_bytes as u64, stop_flag) {
                            cancel_ref.store(true, Ordering::Release);
                            break;
                        }
                        let done = CompletedSplit {
                            seq_id: task.seq_id,
                            split_desc: task.split_desc,
                            next_cursor: task.next_cursor,
                            incremental_cursor: task.incremental_cursor,
                            batches,
                            elapsed_ms,
                            approx_bytes,
                        };
                        if tx.send(Ok(done)).is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        cancel_ref.store(true, Ordering::Release);
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            });
        }
        drop(res_tx);
        drop(task_rx);

        loop {
            if stop_flag.is_some_and(|f| f.load(Ordering::Acquire)) {
                interrupted = true;
                cancel.store(true, Ordering::Release);
                break;
            }
            while !exhausted
                && !cancel.load(Ordering::Acquire)
                && !stop_flag.is_some_and(|f| f.load(Ordering::Acquire))
                && inflight < max_inflight
                && (reorder_bytes < mem_cap || !reorder.contains_key(&next_commit_seq) && inflight == 0)
            {
                let next_pair = if let Some(pair) = fenced.take() {
                    Ok(Some(pair))
                } else {
                    enumerator.next_split(src_spec, enum_cur.as_ref(), adaptive.current_rows())
                };
                match next_pair {
                    Ok(Some((split_desc, next_cursor))) => {
                        enum_cur = Some(next_cursor.clone());
                        let incremental_cursor =
                            enumerator.extract_incremental_resume_cursor(&next_cursor);
                        let task = SplitTask {
                            seq_id: next_dispatch_seq,
                            split_desc,
                            next_cursor,
                            incremental_cursor,
                        };
                        if task_tx.send(task).is_err() {
                            break;
                        }
                        next_dispatch_seq += 1;
                        inflight += 1;
                    }
                    Ok(None) => {
                        exhausted = true;
                        break;
                    }
                    Err(e) => {
                        first_err = Some(e);
                        cancel.store(true, Ordering::Release);
                        break;
                    }
                }
            }
            if first_err.is_some() || (exhausted && inflight == 0 && reorder.is_empty()) {
                break;
            }
            match res_rx.recv_timeout(Duration::from_millis(50)) {
                Ok(Ok(done)) => {
                    inflight = inflight.saturating_sub(1);
                    adaptive.observe_split_latency_ms(done.elapsed_ms);
                    reorder_bytes = reorder_bytes.saturating_add(done.approx_bytes);
                    reorder.insert(done.seq_id, done);
                    while let Some(ready) = reorder.remove(&next_commit_seq) {
                        reorder_bytes = reorder_bytes.saturating_sub(ready.approx_bytes);
                        let done_cur = ready.next_cursor.clone();
                        match on_ordered_split(ready) {
                            Ok(should_stop) => {
                                committed_cur = Some(done_cur);
                                next_commit_seq += 1;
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
                    if interrupted || first_err.is_some() {
                        break;
                    }
                }
                Ok(Err(e)) => {
                    first_err = Some(e);
                    cancel.store(true, Ordering::Release);
                    break;
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        cancel.store(true, Ordering::Release);
        drop(task_tx);
        drop(res_rx);
    });

    if let Some(e) = first_err {
        return Err(e);
    }
    Ok((committed_cur, interrupted))
}
