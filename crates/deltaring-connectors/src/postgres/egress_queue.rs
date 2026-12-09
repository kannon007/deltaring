//! Ordered SPSC ring egress queue with FIFO spill buffer and credit release tracking.

use std::collections::VecDeque;

use deltaring_core::DeltaBatch;
use deltaring_ring::{CreditBackpressureController, RingProducer};

struct PendingFrame {
    frame: DeltaBatch,
    prior_safe_lsn: Option<u64>,
    holds_credit: bool,
}

/// Manages wait-free pushes to `RingProducer` with a deterministic FIFO spill queue.
pub(crate) struct EgressQueue {
    ring_tx: RingProducer,
    pending: VecDeque<PendingFrame>,
}

impl EgressQueue {
    pub(crate) fn new(ring_tx: RingProducer) -> Self {
        Self { ring_tx, pending: VecDeque::new() }
    }

    #[inline] pub(crate) fn is_empty(&self) -> bool { self.pending.is_empty() }
    #[inline] pub(crate) fn len(&self) -> usize { self.pending.len() }

    /// Minimum `prior_safe_lsn` among un-drained spilled `Data`/`SchemaEvolution` frames.
    #[inline]
    pub(crate) fn min_prior_safe_lsn(&self) -> Option<u64> {
        self.pending.iter().filter_map(|p| p.prior_safe_lsn).min()
    }

    /// Drains spilled frames into `ring_tx` in strict FIFO order, releasing backpressure credits.
    pub(crate) fn flush(&mut self, backpressure: &mut CreditBackpressureController) -> usize {
        let mut pushed = 0;
        while let Some(item) = self.pending.pop_front() {
            match self.ring_tx.try_push(item.frame) {
                Ok(()) => {
                    if item.holds_credit {
                        backpressure.release_credit();
                    }
                    pushed += 1;
                }
                Err(frame) => {
                    self.pending.push_front(PendingFrame { frame, ..item });
                    break;
                }
            }
        }
        pushed
    }

    /// Pushes `frame` directly if the spill queue is empty, or appends to preserve FIFO order.
    pub(crate) fn enqueue(
        &mut self,
        backpressure: &mut CreditBackpressureController,
        frame: DeltaBatch,
        prior_safe_lsn: Option<u64>,
        holds_credit: bool,
    ) -> bool {
        self.flush(backpressure);
        if self.pending.is_empty() {
            match self.ring_tx.try_push(frame) {
                Ok(()) => {
                    if holds_credit {
                        backpressure.release_credit();
                    }
                    return true;
                }
                Err(f) => {
                    self.pending.push_back(PendingFrame { frame: f, prior_safe_lsn, holds_credit });
                    return false;
                }
            }
        }
        self.pending.push_back(PendingFrame { frame, prior_safe_lsn, holds_credit });
        false
    }
}
