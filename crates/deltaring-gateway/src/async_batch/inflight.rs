//! Deadlock-free, unwind-safe two-phase `watch` single-flight registry for `AsyncBatchOperator`.
//!
//! Coalesces concurrent misses for identical `InputHash128` keys even when
//! `max_in_flight_batches > 1`:
//! - Waiters never hold leader keys while awaiting -> bipartite wait-for graph (zero cycles).
//! - Direct result broadcast via `tokio::sync::watch<Option<Option<CachedResponse>>>` resolves
//!   waiters in a single round for both valid responses (even if oversize for L0 cache) and
//!   leader failures/timeouts/quota denials without re-entering leadership.
//! - `InFlightLeaderGuard::drop` removes remaining unpublished keys under a poison-recovered
//!   lock before signaling `tx.send(Some(None))`, guaranteeing cancellation-, panic-, timeout-,
//!   and error-safety.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use crate::async_batch::cache::{CachedResponse, InputHash128, L0DeterministicCache};

/// `None` = still in flight; `Some(Some(resp))` = resolved; `Some(None)` = failed/degraded.
type FlightOutcome = Option<Option<CachedResponse>>;

pub(crate) struct MissGroup {
    pub hash: InputHash128,
    pub key_bytes: Vec<u8>,
    pub rows: Vec<usize>,
}

#[derive(Debug, Default)]
pub(crate) struct SingleFlightRegistry {
    in_flight: Arc<Mutex<HashMap<InputHash128, watch::Receiver<FlightOutcome>>>>,
}

pub(crate) struct InFlightLeaderGuard {
    in_flight: Arc<Mutex<HashMap<InputHash128, watch::Receiver<FlightOutcome>>>>,
    owned: HashMap<InputHash128, watch::Sender<FlightOutcome>>,
}

impl InFlightLeaderGuard {
    /// Removes `hash` from `in_flight` and broadcasts `Some(outcome)` to all coalesced waiters.
    pub(crate) fn complete_key(&mut self, hash: InputHash128, outcome: Option<CachedResponse>) {
        if let Some(tx) = self.owned.remove(&hash) {
            {
                let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
                map.remove(&hash);
            }
            let _ = tx.send(Some(outcome));
        }
    }
}

impl SingleFlightRegistry {
    /// Two-phase deadlock-free acquisition with 1-round direct outcome broadcast:
    /// - Phase A: Resolve any keys already populated in `cache` (strict lock order:
    ///   `in_flight -> cache`). Any remaining uncached key that is currently in-flight is
    ///   paired with a cloned `watch::Receiver<FlightOutcome>` without inserting any leader
    ///   keys; after releasing the lock, waiters resolve directly from the broadcast outcome
    ///   (`Some(Some(resp))` -> populate `row_values` + `stage2_resolved`, `Some(None)` ->
    ///   mark `degraded_mask[row] = true`) without re-entering leadership.
    /// - Phase B: Once zero remaining uncached keys are in-flight, atomically claim
    ///   leadership for all remaining keys under the same lock and return the RAII guard.
    pub(crate) async fn acquire_or_wait(
        &self,
        mut miss_groups: Vec<MissGroup>,
        cache: &L0DeterministicCache,
        row_values: &mut [Option<CachedResponse>],
        degraded_mask: &mut [bool],
        stage2_resolved: &mut HashMap<InputHash128, CachedResponse>,
    ) -> (Vec<MissGroup>, Option<InFlightLeaderGuard>, u64) {
        let mut coalesced_hits = 0u64;

        loop {
            let mut wait_groups: Vec<(MissGroup, watch::Receiver<FlightOutcome>)> = Vec::new();
            let mut unclaimed: Vec<MissGroup> = Vec::with_capacity(miss_groups.len());

            {
                let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());

                // Phase A: resolve newly cached keys and partition remaining into in-flight vs unclaimed.
                for group in miss_groups {
                    if let Some(resp) = cache.get(group.hash) {
                        coalesced_hits += group.rows.len() as u64;
                        stage2_resolved.insert(group.hash, resp.clone());
                        for row in group.rows {
                            row_values[row] = Some(resp.clone());
                        }
                    } else if let Some(rx) = map.get(&group.hash) {
                        wait_groups.push((group, rx.clone()));
                    } else {
                        unclaimed.push(group);
                    }
                }

                if wait_groups.is_empty() {
                    if unclaimed.is_empty() {
                        return (Vec::new(), None, coalesced_hits);
                    }
                    // Phase B: zero remaining keys in-flight -> atomically claim leadership.
                    let mut owned = HashMap::with_capacity(unclaimed.len());
                    for group in &unclaimed {
                        let (tx, rx) = watch::channel(None);
                        map.insert(group.hash, rx);
                        owned.insert(group.hash, tx);
                    }
                    let guard = InFlightLeaderGuard {
                        in_flight: Arc::clone(&self.in_flight),
                        owned,
                    };
                    return (unclaimed, Some(guard), coalesced_hits);
                }
            }

            // Wait outside lock without holding any leader keys (zero wait-for cycles).
            for (group, mut rx) in wait_groups {
                let outcome = match rx.wait_for(|v| v.is_some()).await {
                    Ok(val) => val.clone().flatten(),
                    Err(_) => None,
                };
                match outcome {
                    Some(resp) => {
                        coalesced_hits += group.rows.len() as u64;
                        stage2_resolved.insert(group.hash, resp.clone());
                        for row in group.rows {
                            row_values[row] = Some(resp.clone());
                        }
                    }
                    None => {
                        for row in group.rows {
                            degraded_mask[row] = true;
                        }
                    }
                }
            }

            if unclaimed.is_empty() {
                return (Vec::new(), None, coalesced_hits);
            }
            miss_groups = unclaimed;
        }
    }
}

impl Drop for InFlightLeaderGuard {
    fn drop(&mut self) {
        if self.owned.is_empty() {
            return;
        }
        {
            let mut map = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            for hash in self.owned.keys() {
                map.remove(hash);
            }
        }
        for (_, tx) in self.owned.drain() {
            let _ = tx.send(Some(None));
        }
    }
}
