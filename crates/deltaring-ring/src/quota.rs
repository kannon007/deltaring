use std::sync::atomic::{AtomicU64, Ordering};

/// Memory backpressure watermark action polled periodically by the host resource guard.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BackpressureAction {
    Normal,
    /// >= 75% RSS quota: trigger cold-page cache eviction immediately.
    EvictColdCache,
    /// >= 88% RSS quota: freeze upstream Source pull credits to guarantee zero OOM.
    FreezeSourceCredits,
}

#[inline]
pub const fn evaluate_quota_watermark(used_bytes: u64, limit_bytes: u64) -> BackpressureAction {
    if limit_bytes == 0 {
        return BackpressureAction::Normal;
    }
    let pct = ((used_bytes as u128) * 100) / (limit_bytes as u128);
    if pct >= 88 {
        BackpressureAction::FreezeSourceCredits
    } else if pct >= 75 {
        BackpressureAction::EvictColdCache
    } else {
        BackpressureAction::Normal
    }
}

/// Platform-portable physical memory quota monitor.
///
/// Backed by `tikv-jemallocator` Arena RSS hooks on Linux production deployments and
/// lock-free atomic byte accounting across Windows/macOS development hosts.
pub trait MemoryQuotaMonitor: Send + Sync {
    fn used_bytes(&self) -> u64;
    fn limit_bytes(&self) -> u64;

    #[inline]
    fn poll_backpressure(&self) -> BackpressureAction {
        evaluate_quota_watermark(self.used_bytes(), self.limit_bytes())
    }
}

#[derive(Debug)]
pub struct AtomicQuotaTracker {
    used: AtomicU64,
    limit: AtomicU64,
}

impl AtomicQuotaTracker {
    pub const fn new(limit_bytes: u64) -> Self {
        Self {
            used: AtomicU64::new(0),
            limit: AtomicU64::new(limit_bytes),
        }
    }

    #[inline]
    pub fn set_used_bytes(&self, bytes: u64) {
        self.used.store(bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn set_limit_bytes(&self, limit_bytes: u64) {
        self.limit.store(limit_bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_alloc(&self, delta: u64) {
        self.used.fetch_add(delta, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_dealloc(&self, delta: u64) {
        let mut cur = self.used.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(delta);
            match self.used.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl MemoryQuotaMonitor for AtomicQuotaTracker {
    #[inline]
    fn used_bytes(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    #[inline]
    fn limit_bytes(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }
}

/// Pins the current compute ring OS thread to `core_index` if core affinity is available.
pub fn pin_compute_thread(core_index: usize) -> bool {
    let Some(cores) = core_affinity::get_core_ids() else {
        return false;
    };
    if cores.is_empty() {
        return false;
    }
    let target = cores[core_index % cores.len()];
    core_affinity::set_for_current(target)
}
