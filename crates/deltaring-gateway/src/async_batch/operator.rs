//! Outer Tokio I/O ingress micro-batch external callout executor (`AsyncBatchOperator`).
//!
//! Runs strictly outside the synchronous `DeterministicRingRuntime` core:
//! - Enforces 3D hard guards: concurrency (`Semaphore`), session quota (`SessionBudgetGuard`),
//!   and per-batch timeout (`tokio::time::timeout`).
//! - Performs differential (`dlq_mask == 1` and `z_weight <= 0` zero-spend), L0 cache,
//!   intra-batch, and deadlock-free single-flight deduplication.
//! - Degrades all external faults and unresolved retraction misses gracefully without ever
//!   aborting the pipeline.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use deltaring_core::{CoreError, FrameKind, DeltaBatch};
use deltaring_ring::RingProducer;
use tokio::sync::Semaphore;

use crate::async_batch::budget::{AsyncBatchConfig, SessionBudgetGuard};
use crate::async_batch::cache::{CachedResponse, InputHash128, L0DeterministicCache};
use crate::async_batch::column::{
    attach_empty_output_column, attach_enriched_column, EncodedBatchKeys,
};
use crate::async_batch::inflight::{MissGroup, SingleFlightRegistry};

/// Zero-macro boxed future alias for [`AsyncBatchProvider`].
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// External async micro-batch callout port (e.g. LLM, Embedding, or external dimension service).
pub trait AsyncBatchProvider: Send + Sync {
    /// Evaluates a deduplicated batch of canonical `arrow-row` keys and returns one
    /// [`CachedResponse`] per input key in identical order.
    fn call_batch(&self, keys: Vec<Vec<u8>>) -> BoxFuture<'_, Result<Vec<CachedResponse>, String>>;
}

/// Point-in-time operational telemetry snapshot for [`AsyncBatchOperator`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct AsyncBatchMetricsSnapshot {
    pub provider_calls: u64,
    pub billed_items: u64,
    pub deduped_items: u64,
    pub skipped_retraction_rows: u64,
    pub degraded_rows: u64,
    pub quota_denied_batches: u64,
    pub timeout_batches: u64,
    pub provider_error_batches: u64,
}

#[derive(Debug, Default)]
struct AsyncBatchMetrics {
    provider_calls: AtomicU64,
    billed_items: AtomicU64,
    deduped_items: AtomicU64,
    skipped_retraction_rows: AtomicU64,
    degraded_rows: AtomicU64,
    quota_denied_batches: AtomicU64,
    timeout_batches: AtomicU64,
    provider_error_batches: AtomicU64,
}

impl AsyncBatchMetrics {
    fn snapshot(&self) -> AsyncBatchMetricsSnapshot {
        AsyncBatchMetricsSnapshot {
            provider_calls: self.provider_calls.load(Ordering::Relaxed),
            billed_items: self.billed_items.load(Ordering::Relaxed),
            deduped_items: self.deduped_items.load(Ordering::Relaxed),
            skipped_retraction_rows: self.skipped_retraction_rows.load(Ordering::Relaxed),
            degraded_rows: self.degraded_rows.load(Ordering::Relaxed),
            quota_denied_batches: self.quota_denied_batches.load(Ordering::Relaxed),
            timeout_batches: self.timeout_batches.load(Ordering::Relaxed),
            provider_error_batches: self.provider_error_batches.load(Ordering::Relaxed),
        }
    }
}

/// Tokio-powered micro-batch external callout operator with L0 deterministic recording cache
/// and 3D hard session budget protection.
pub struct AsyncBatchOperator<P: AsyncBatchProvider> {
    config: AsyncBatchConfig,
    provider: Arc<P>,
    cache: Arc<L0DeterministicCache>,
    budget: Arc<SessionBudgetGuard>,
    in_flight: Arc<Semaphore>,
    single_flight: Arc<SingleFlightRegistry>,
    metrics: Arc<AsyncBatchMetrics>,
}

impl<P: AsyncBatchProvider> AsyncBatchOperator<P> {
    pub fn try_new(
        config: AsyncBatchConfig,
        provider: Arc<P>,
        cache: Arc<L0DeterministicCache>,
    ) -> Result<Self, CoreError> {
        let budget = Arc::new(SessionBudgetGuard::new(
            config.max_session_calls,
            config.max_session_items,
        ));
        Self::try_new_with_budget(config, provider, cache, budget)
    }

    pub fn try_new_with_budget(
        config: AsyncBatchConfig,
        provider: Arc<P>,
        cache: Arc<L0DeterministicCache>,
        budget: Arc<SessionBudgetGuard>,
    ) -> Result<Self, CoreError> {
        config.validate()?;
        let in_flight = Arc::new(Semaphore::new(config.max_in_flight_batches));
        Ok(Self {
            config,
            provider,
            cache,
            budget,
            in_flight,
            single_flight: Arc::new(SingleFlightRegistry::default()),
            metrics: Arc::new(AsyncBatchMetrics::default()),
        })
    }

    #[inline]
    pub fn cache(&self) -> &Arc<L0DeterministicCache> {
        &self.cache
    }

    #[inline]
    pub fn budget(&self) -> &Arc<SessionBudgetGuard> {
        &self.budget
    }

    pub fn metrics(&self) -> AsyncBatchMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Enriches a single [`DeltaBatch`] through the 4-stage dedup, 3D-guarded callout,
    /// deferred retraction resolution, and columnar materialization pipeline.
    pub async fn enrich_batch(&self, batch: DeltaBatch) -> Result<DeltaBatch, CoreError> {
        // Stage 0: Control frames pass through untouched; 0-row data frames attach empty output col.
        if batch.envelope.kind != FrameKind::Data {
            return Ok(batch);
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return attach_empty_output_column(batch, &self.config);
        }

        // Stage 1: Differential + L0 cache + intra-batch deduplication (pure sync).
        // Retractions whose key has NOT been seen as a prior +1 miss in this batch are resolved
        // immediately from L0 cache (immune to Stage 2 FIFO evictions and strictly causal).
        let encoded = EncodedBatchKeys::encode(&batch.payload, &self.config.input_columns)?;
        let mut row_values: Vec<Option<CachedResponse>> = vec![None; num_rows];
        let mut degraded_mask: Vec<bool> = vec![false; num_rows];
        let mut deferred_retractions: Vec<(usize, InputHash128)> = Vec::new();
        let mut miss_groups: Vec<MissGroup> = Vec::new();
        let mut miss_index: HashMap<InputHash128, usize> = HashMap::new();
        let mut deduped = 0u64;
        let mut skipped_retractions = 0u64;

        for (row, slot) in row_values.iter_mut().enumerate() {
            if !batch.is_row_valid(row) {
                continue;
            }
            let hash = encoded.hash_of(row);
            if batch.z_weight(row) <= 0 {
                skipped_retractions += 1;
                if miss_index.contains_key(&hash) {
                    // Causal intra-batch (+1 before -1): defer until Stage 2 populates `stage2_resolved`.
                    deferred_retractions.push((row, hash));
                } else if let Some(resp) = self.cache.get(hash) {
                    *slot = Some(resp);
                } else {
                    degraded_mask[row] = true;
                }
                continue;
            }
            if let Some(resp) = self.cache.get(hash) {
                *slot = Some(resp);
                deduped += 1;
                continue;
            }
            if let Some(&group_idx) = miss_index.get(&hash) {
                miss_groups[group_idx].rows.push(row);
                deduped += 1;
            } else {
                let idx = miss_groups.len();
                miss_index.insert(hash, idx);
                miss_groups.push(MissGroup {
                    hash,
                    key_bytes: encoded.raw_key_bytes(row),
                    rows: vec![row],
                });
            }
        }

        if deduped > 0 {
            self.metrics.deduped_items.fetch_add(deduped, Ordering::Relaxed);
        }
        if skipped_retractions > 0 {
            self.metrics
                .skipped_retraction_rows
                .fetch_add(skipped_retractions, Ordering::Relaxed);
        }

        // Stage 2: Single-flight coalescing + 3D Hard Guard & external micro-batch callout.
        let mut stage2_resolved: HashMap<InputHash128, CachedResponse> = HashMap::new();
        if !miss_groups.is_empty() {
            self.dispatch_misses(
                miss_groups,
                &mut row_values,
                &mut degraded_mask,
                &mut stage2_resolved,
            )
            .await?;
        }

        // Stage 3: Resolve only causally deferred (-1 after +1) retractions from `stage2_resolved`.
        for (row, hash) in deferred_retractions {
            if let Some(resp) = stage2_resolved.get(&hash) {
                row_values[row] = Some(resp.clone());
            } else {
                degraded_mask[row] = true;
            }
        }

        // Stage 4: Materialize nullable output column & apply DegradePolicy routing.
        let (out_batch, degraded_count) =
            attach_enriched_column(batch, &self.config, &row_values, &mut degraded_mask)?;
        if degraded_count > 0 {
            self.metrics
                .degraded_rows
                .fetch_add(degraded_count, Ordering::Relaxed);
        }
        Ok(out_batch)
    }

    async fn dispatch_misses(
        &self,
        miss_groups: Vec<MissGroup>,
        row_values: &mut [Option<CachedResponse>],
        degraded_mask: &mut [bool],
        stage2_resolved: &mut HashMap<InputHash128, CachedResponse>,
    ) -> Result<(), CoreError> {
        let (remaining, mut leader_guard, coalesced_hits) = self
            .single_flight
            .acquire_or_wait(
                miss_groups,
                &self.cache,
                row_values,
                degraded_mask,
                stage2_resolved,
            )
            .await;

        if coalesced_hits > 0 {
            self.metrics
                .deduped_items
                .fetch_add(coalesced_hits, Ordering::Relaxed);
        }
        if remaining.is_empty() {
            return Ok(());
        }

        // Acquire concurrency permit BEFORE budget reservation so future cancellation while
        // queued never leaks session quota.
        let _permit = self.in_flight.acquire().await.map_err(|_| {
            CoreError::StateStore("AsyncBatchOperator in_flight semaphore closed".to_string())
        })?;

        let item_count = remaining.len() as u64;
        if !self.budget.try_reserve(item_count) {
            self.metrics
                .quota_denied_batches
                .fetch_add(1, Ordering::Relaxed);
            mark_groups_degraded(remaining, degraded_mask);
            drop(leader_guard);
            return Ok(());
        }

        self.metrics.provider_calls.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .billed_items
            .fetch_add(item_count, Ordering::Relaxed);

        let keys: Vec<Vec<u8>> = remaining.iter().map(|g| g.key_bytes.clone()).collect();
        let timeout_dur = Duration::from_millis(self.config.batch_timeout_ms);
        match tokio::time::timeout(timeout_dur, self.provider.call_batch(keys)).await {
            Ok(Ok(responses)) if responses.len() == remaining.len() => {
                for (group, resp) in remaining.into_iter().zip(responses) {
                    if resp.matches_output_type(self.config.output_type) {
                        self.cache.insert(group.hash, resp.clone());
                        stage2_resolved.insert(group.hash, resp.clone());
                        for row in group.rows {
                            row_values[row] = Some(resp.clone());
                        }
                        if let Some(guard) = leader_guard.as_mut() {
                            guard.complete_key(group.hash, Some(resp));
                        }
                    } else {
                        for row in group.rows {
                            degraded_mask[row] = true;
                        }
                        if let Some(guard) = leader_guard.as_mut() {
                            guard.complete_key(group.hash, None);
                        }
                    }
                }
            }
            Err(_elapsed) => {
                self.metrics.timeout_batches.fetch_add(1, Ordering::Relaxed);
                mark_groups_degraded(remaining, degraded_mask);
            }
            Ok(Err(_)) | Ok(Ok(_)) => {
                self.metrics
                    .provider_error_batches
                    .fetch_add(1, Ordering::Relaxed);
                mark_groups_degraded(remaining, degraded_mask);
            }
        }
        drop(leader_guard);
        Ok(())
    }

    /// Enriches `batch` and pushes it into the wait-free SPSC `ring_tx`, yielding cleanly on
    /// backpressure and failing fast if the downstream `RingConsumer` was abandoned.
    pub async fn enrich_and_push(
        &self,
        batch: DeltaBatch,
        ring_tx: &mut RingProducer,
    ) -> Result<(), CoreError> {
        let mut pending = self.enrich_batch(batch).await?;
        loop {
            match ring_tx.try_push(pending) {
                Ok(()) => return Ok(()),
                Err(returned) => {
                    if ring_tx.is_abandoned() {
                        return Err(CoreError::StateStore(
                            "SPSC RingConsumer abandoned during enrich_and_push".to_string(),
                        ));
                    }
                    pending = returned;
                    tokio::task::yield_now().await;
                }
            }
        }
    }
}

fn mark_groups_degraded(groups: Vec<MissGroup>, degraded_mask: &mut [bool]) {
    for group in groups {
        for row in group.rows {
            degraded_mask[row] = true;
        }
    }
}
