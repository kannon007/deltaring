//! Credit-based memory backpressure controller (`75%` eviction / `88%` freeze) for `deltaring-ring`.
//!
//! Strictly deterministic and `#![forbid(unsafe_code)]`.

use std::sync::Arc;

use deltaring_core::CoreError;
use deltaring_state::StateStore;

use crate::quota::{BackpressureAction, MemoryQuotaMonitor};

/// Default number of steady `EvictColdCache` ingests between periodic cold-cache evictions.
pub const DEFAULT_PERIODIC_EVICT_INTERVAL: u64 = 32;

/// Cumulative observability counters recorded by [`CreditBackpressureController`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct BackpressureMetrics {
    pub poll_count: u64,
    pub eviction_calls: u64,
    pub evicted_bytes: u64,
    pub freeze_transitions: u64,
    pub last_action: BackpressureAction,
}

impl Default for BackpressureMetrics {
    fn default() -> Self {
        Self {
            poll_count: 0,
            eviction_calls: 0,
            evicted_bytes: 0,
            freeze_transitions: 0,
            last_action: BackpressureAction::Normal,
        }
    }
}

/// Deterministic two-tier (`75% / 88%`) credit-based backpressure controller.
///
/// - `< 75%` (`Normal`): restores full source ingestion credit budget (`max_credits`).
/// - `75%..87%` (`EvictColdCache`): evicts cold cache pages from the optional Mode-B
///   [`StateStore`] and throttles available data credits to `1`.
/// - `>= 88%` (`FreezeSourceCredits`): freezes data credits to `0` (`try_acquire_credit() == false`)
///   to prevent OOM while [`Self::allow_keepalive_ack`] unconditionally returns `true`.
pub struct CreditBackpressureController {
    monitor: Arc<dyn MemoryQuotaMonitor>,
    state_store: Option<Arc<dyn StateStore>>,
    max_credits: usize,
    in_flight_credits: usize,
    last_action: BackpressureAction,
    periodic_evict_interval: u64,
    evict_band_ingests: u64,
    metrics: BackpressureMetrics,
}

impl CreditBackpressureController {
    pub fn new(
        monitor: Arc<dyn MemoryQuotaMonitor>,
        state_store: Option<Arc<dyn StateStore>>,
        max_credits: usize,
    ) -> Self {
        let cap = max_credits.max(1);
        Self {
            monitor,
            state_store,
            max_credits: cap,
            in_flight_credits: 0,
            last_action: BackpressureAction::Normal,
            periodic_evict_interval: DEFAULT_PERIODIC_EVICT_INTERVAL,
            evict_band_ingests: 0,
            metrics: BackpressureMetrics::default(),
        }
    }

    #[inline]
    const fn active_cap(&self) -> usize {
        match self.last_action {
            BackpressureAction::Normal => self.max_credits,
            BackpressureAction::EvictColdCache => 1,
            BackpressureAction::FreezeSourceCredits => 0,
        }
    }

    /// Configures the periodic eviction cadence (in ingests, clamped to `>= 1`) while sustained
    /// in the `75%..87%` (`EvictColdCache`) band.
    pub fn with_periodic_evict_interval(mut self, interval: u64) -> Self {
        self.periodic_evict_interval = interval.max(1);
        self
    }

    #[inline]
    pub const fn periodic_evict_interval(&self) -> u64 {
        self.periodic_evict_interval
    }

    /// Pure read of the current quota watermark band without mutating state or triggering eviction.
    #[inline]
    pub fn peek_action(&self) -> BackpressureAction {
        self.monitor.poll_backpressure()
    }

    /// Fast-path ingest hook: runs [`Self::poll_and_update`] on every watermark-band transition
    /// AND periodically every `periodic_evict_interval` ingests while sustained in `EvictColdCache`.
    pub fn poll_on_ingest(&mut self) -> Result<BackpressureAction, CoreError> {
        let current = self.peek_action();
        if current != self.last_action {
            return self.poll_and_update();
        }
        if current == BackpressureAction::EvictColdCache {
            self.evict_band_ingests = self.evict_band_ingests.saturating_add(1);
            if self.evict_band_ingests >= self.periodic_evict_interval {
                return self.poll_and_update();
            }
            return Ok(current);
        }
        self.evict_band_ingests = 0;
        Ok(current)
    }

    /// Polls the memory quota monitor, executes tier actions (`75%` cache eviction / `88%` freeze),
    /// and updates the active backpressure tier without minting phantom credits.
    pub fn poll_and_update(&mut self) -> Result<BackpressureAction, CoreError> {
        let action = self.monitor.poll_backpressure();
        self.metrics.poll_count += 1;
        match action {
            BackpressureAction::Normal => {
                self.evict_band_ingests = 0;
            }
            BackpressureAction::EvictColdCache => {
                if let Some(ref store) = self.state_store {
                    let evicted = store.evict_cold_cache()?;
                    self.metrics.eviction_calls += 1;
                    self.metrics.evicted_bytes = self.metrics.evicted_bytes.saturating_add(evicted);
                }
                self.evict_band_ingests = 0;
            }
            BackpressureAction::FreezeSourceCredits => {
                if self.last_action != BackpressureAction::FreezeSourceCredits {
                    self.metrics.freeze_transitions += 1;
                }
                self.evict_band_ingests = 0;
            }
        }
        self.last_action = action;
        self.metrics.last_action = action;
        Ok(action)
    }

    /// Attempts to consume `1` upstream data ingestion credit.
    #[inline]
    pub fn try_acquire_credit(&mut self) -> bool {
        if self.in_flight_credits >= self.active_cap() {
            return false;
        }
        self.in_flight_credits += 1;
        true
    }

    /// Releases `1` in-flight credit after a frame completes downstream processing.
    #[inline]
    pub fn release_credit(&mut self) {
        self.in_flight_credits = self.in_flight_credits.saturating_sub(1);
    }

    /// Keepalive acknowledgements (`'r'` `StandbyStatusUpdate`) are ALWAYS permitted even at `>= 88%`.
    #[inline]
    pub const fn allow_keepalive_ack(&self) -> bool {
        true
    }

    #[inline]
    pub const fn available_credits(&self) -> usize {
        self.active_cap().saturating_sub(self.in_flight_credits)
    }

    #[inline]
    pub const fn in_flight_credits(&self) -> usize {
        self.in_flight_credits
    }

    #[inline]
    pub const fn max_credits(&self) -> usize {
        self.max_credits
    }

    #[inline]
    pub const fn last_action(&self) -> BackpressureAction {
        self.last_action
    }

    #[inline]
    pub const fn is_frozen(&self) -> bool {
        matches!(self.last_action, BackpressureAction::FreezeSourceCredits)
    }

    #[inline]
    pub const fn metrics(&self) -> &BackpressureMetrics {
        &self.metrics
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use deltaring_state::MemStateStore;

    use super::*;
    use crate::quota::AtomicQuotaTracker;

    struct CountingEvictStore {
        inner: MemStateStore,
        calls: AtomicU64,
        bytes_per_evict: u64,
        fail_next: AtomicBool,
    }

    impl CountingEvictStore {
        fn new(bytes_per_evict: u64) -> Self {
            Self {
                inner: MemStateStore::new(),
                calls: AtomicU64::new(0),
                bytes_per_evict,
                fail_next: AtomicBool::new(false),
            }
        }
    }

    impl StateStore for CountingEvictStore {
        fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
            self.inner.get(v, s, k)
        }
        fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
            self.inner.multi_get(v, s, ks, out)
        }
        fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> {
            self.inner.prefix_scan(v, s, p)
        }
        fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
            self.inner.write_batch(v, s, m)
        }
        fn commit_epoch(&self, e: u64) -> Result<(), CoreError> {
            self.inner.commit_epoch(e)
        }
        fn rollback_uncommitted(&self) -> Result<(), CoreError> {
            self.inner.rollback_uncommitted()
        }
        fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> {
            self.inner.recover_to_epoch(e)
        }
        fn committed_epoch(&self) -> Result<u64, CoreError> {
            self.inner.committed_epoch()
        }
        fn evict_cold_cache(&self) -> Result<u64, CoreError> {
            if self.fail_next.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("transient eviction error".into()));
            }
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.bytes_per_evict)
        }
    }

    #[test]
    fn two_tier_backpressure_evicts_at_75_freezes_at_88_and_recovers() {
        let quota = Arc::new(AtomicQuotaTracker::new(1_000));
        let store = Arc::new(CountingEvictStore::new(4096));
        let mut ctrl = CreditBackpressureController::new(
            Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
            Some(Arc::clone(&store) as Arc<dyn StateStore>),
            4,
        );

        // 50% -> Normal
        quota.record_alloc(500);
        assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::Normal);
        assert_eq!(ctrl.available_credits(), 4);
        assert!(ctrl.try_acquire_credit());
        assert_eq!(ctrl.available_credits(), 3);
        ctrl.release_credit();
        assert_eq!(ctrl.available_credits(), 4);

        // 78% -> EvictColdCache
        quota.record_alloc(280);
        assert_eq!(ctrl.peek_action(), BackpressureAction::EvictColdCache);
        assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::EvictColdCache);
        assert_eq!(ctrl.available_credits(), 1);
        assert_eq!(ctrl.metrics().eviction_calls, 1);
        assert_eq!(ctrl.metrics().evicted_bytes, 4096);
        assert!(ctrl.try_acquire_credit());
        assert!(!ctrl.try_acquire_credit());
        ctrl.release_credit();
        assert_eq!(ctrl.available_credits(), 1);

        // 90% -> FreezeSourceCredits
        quota.record_alloc(120);
        assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::FreezeSourceCredits);
        assert!(ctrl.is_frozen());
        assert_eq!(ctrl.available_credits(), 0);
        assert!(!ctrl.try_acquire_credit());
        assert!(ctrl.allow_keepalive_ack());
        ctrl.release_credit();
        assert_eq!(ctrl.available_credits(), 0);
        assert_eq!(ctrl.metrics().freeze_transitions, 1);

        // Drop back to 60% -> Normal restored
        quota.record_dealloc(300);
        assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::Normal);
        assert!(!ctrl.is_frozen());
        assert_eq!(ctrl.available_credits(), 4);
    }

    #[test]
    fn poll_on_ingest_evicts_periodically_under_sustained_78_to_85_pressure_and_retries_errors() {
        let quota = Arc::new(AtomicQuotaTracker::new(1_000));
        let store = Arc::new(CountingEvictStore::new(2048));
        let mut ctrl = CreditBackpressureController::new(
            Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
            Some(Arc::clone(&store) as Arc<dyn StateStore>),
            4,
        )
        .with_periodic_evict_interval(4);
        assert_eq!(ctrl.periodic_evict_interval(), 4);

        // Steady Normal at 40% -> zero evictions, zero polls.
        quota.record_alloc(400);
        for _ in 0..5 {
            assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::Normal);
        }
        assert_eq!(ctrl.metrics().eviction_calls, 0);

        // Transition into 78% (EvictColdCache) -> immediate eviction #1.
        quota.record_alloc(380);
        assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
        assert_eq!(ctrl.metrics().eviction_calls, 1);

        // Sustained 78% -> 85% pressure: ingests 1..3 skip eviction, ingest 4 fires eviction #2.
        for _ in 0..3 {
            assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
            assert_eq!(ctrl.metrics().eviction_calls, 1);
        }
        quota.record_alloc(70); // 85% (still in EvictColdCache blind-spot band)
        assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
        assert_eq!(ctrl.metrics().eviction_calls, 2);

        // Inject transient eviction error on periodic trigger #3 -> must NOT reset counter,
        // so the very next poll_on_ingest() retries immediately and succeeds!
        for _ in 0..3 {
            assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
        }
        store.fail_next.store(true, Ordering::SeqCst);
        assert!(ctrl.poll_on_ingest().is_err());
        assert_eq!(ctrl.metrics().eviction_calls, 2);
        assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
        assert_eq!(ctrl.metrics().eviction_calls, 3);
        assert_eq!(ctrl.metrics().evicted_bytes, 3 * 2048);
    }
}
