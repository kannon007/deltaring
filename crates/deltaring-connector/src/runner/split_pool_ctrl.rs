//! Rate Limiting & AIMD Chunk Control Helpers for `split_pool`
//! (`deltaring-connector::runner::split_pool_ctrl`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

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
