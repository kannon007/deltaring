//! Pure-Synchronous 3-Pass Micro-Batch Callout Executor (`P4`, zero `tokio`, zero idle thread pool).
//!
//! Executes strictly OUTSIDE `DeterministicRingRuntime`:
//! - **Pass 1**: Collect unique valid `+1` cache-miss keys in deterministic ascending first-seen
//!   order (pure retraction batches and all-hit batches trigger **0** external HTTP calls).
//! - **Pass 2**: Chunk misses by `batch_size`, reserve [`SessionBudgetGuard::try_reserve`] in
//!   strict ascending chunk order, dispatch `<= max_in_flight_batches` via `std::thread::scope`,
//!   and insert successful typed responses into [`L0DeterministicCache`] in deterministic ascending
//!   chunk/row order (guaranteeing deterministic FIFO `callout_l0.bin` contents).
//! - **Pass 3**: Resolve ALL valid rows (`+1` AND `<= 0`) identically to
//!   [`crate::async_batch::DeterministicCacheEnrichCartridge`], guaranteeing **100% live-vs-replay
//!   bit-exactness** even when `(K, -1)` precedes `(K, +1)` in the same batch!

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use deltaring_core::{CoreError, DeltaBatch, FrameKind};
use deltaring_state::write_file_atomic;
use serde_json::{Map, Value};

use crate::async_batch::budget::{
    AsyncBatchConfig, OutputColumnType, SessionBudgetGuard, MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES,
};
use crate::async_batch::cache::{CachedResponse, InputHash128, L0DeterministicCache};
use crate::async_batch::column::{
    attach_empty_output_column, attach_enriched_column, EncodedBatchKeys,
};
pub use crate::async_batch::json_row::encode_arrow_row_to_json;

pub const MAX_SYNC_CALLOUT_BATCH_SIZE: usize = 1024;

type GrantedChunk = (Vec<InputHash128>, Vec<Map<String, Value>>);
type ChunkOutcome = Result<Vec<Option<CachedResponse>>, String>;

/// Synchronous micro-batch JSON callout transport port (`Send + Sync`, zero `tokio`).
pub trait SyncBatchCalloutProvider: Send + Sync {
    /// Evaluates one chunk of deduplicated JSON row items and returns one `Option<CachedResponse>`
    /// per item in identical order (`None` degrades ONLY that item's rows; `Err` degrades the chunk).
    fn call_json_batch(
        &self,
        columns: &[String],
        items: &[Map<String, Value>],
        output_type: OutputColumnType,
    ) -> Result<Vec<Option<CachedResponse>>, String>;
}

/// Point-in-time operational telemetry snapshot for [`SyncBatchCalloutExecutor`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncCalloutMetricsSnapshot {
    pub provider_calls: u64,
    pub billed_items: u64,
    pub deduped_items: u64,
    pub skipped_retraction_rows: u64,
    pub degraded_rows: u64,
    pub quota_denied_batches: u64,
    pub provider_error_batches: u64,
    pub item_decode_errors: u64,
}

#[derive(Debug, Default)]
struct SyncCalloutMetrics {
    provider_calls: AtomicU64,
    billed_items: AtomicU64,
    deduped_items: AtomicU64,
    skipped_retraction_rows: AtomicU64,
    degraded_rows: AtomicU64,
    quota_denied_batches: AtomicU64,
    provider_error_batches: AtomicU64,
    item_decode_errors: AtomicU64,
}

impl SyncCalloutMetrics {
    fn snapshot(&self) -> SyncCalloutMetricsSnapshot {
        SyncCalloutMetricsSnapshot {
            provider_calls: self.provider_calls.load(Ordering::Relaxed),
            billed_items: self.billed_items.load(Ordering::Relaxed),
            deduped_items: self.deduped_items.load(Ordering::Relaxed),
            skipped_retraction_rows: self.skipped_retraction_rows.load(Ordering::Relaxed),
            degraded_rows: self.degraded_rows.load(Ordering::Relaxed),
            quota_denied_batches: self.quota_denied_batches.load(Ordering::Relaxed),
            provider_error_batches: self.provider_error_batches.load(Ordering::Relaxed),
            item_decode_errors: self.item_decode_errors.load(Ordering::Relaxed),
        }
    }
}

/// Pure-synchronous 3-pass micro-batch callout executor with bounded `std::thread::scope`
/// concurrency, sequential deterministic quota reservation & FIFO L0 cache recording.
pub struct SyncBatchCalloutExecutor<P: SyncBatchCalloutProvider> {
    config: AsyncBatchConfig,
    batch_size: usize,
    provider: Arc<P>,
    cache: Arc<L0DeterministicCache>,
    budget: Arc<SessionBudgetGuard>,
    metrics: SyncCalloutMetrics,
    dirty_inserts: AtomicU64,
}

impl<P: SyncBatchCalloutProvider> SyncBatchCalloutExecutor<P> {
    pub fn try_new(
        config: AsyncBatchConfig,
        batch_size: usize,
        provider: Arc<P>,
        cache: Arc<L0DeterministicCache>,
    ) -> Result<Self, CoreError> {
        let budget = Arc::new(SessionBudgetGuard::new(
            config.max_session_calls,
            config.max_session_items,
        ));
        Self::try_new_with_budget(config, batch_size, provider, cache, budget)
    }

    pub fn try_new_with_budget(
        config: AsyncBatchConfig,
        batch_size: usize,
        provider: Arc<P>,
        cache: Arc<L0DeterministicCache>,
        budget: Arc<SessionBudgetGuard>,
    ) -> Result<Self, CoreError> {
        config.validate()?;
        if !(1..=MAX_SYNC_CALLOUT_BATCH_SIZE).contains(&batch_size) {
            return Err(CoreError::SchemaConflict {
                reason: format!("callout batch_size must be in 1..={MAX_SYNC_CALLOUT_BATCH_SIZE}"),
            });
        }
        Ok(Self {
            config,
            batch_size,
            provider,
            cache,
            budget,
            metrics: SyncCalloutMetrics::default(),
            dirty_inserts: AtomicU64::new(0),
        })
    }

    #[inline] pub fn config(&self) -> &AsyncBatchConfig { &self.config }
    #[inline] pub fn cache(&self) -> &Arc<L0DeterministicCache> { &self.cache }
    #[inline] pub fn budget(&self) -> &Arc<SessionBudgetGuard> { &self.budget }
    #[inline] pub fn metrics(&self) -> SyncCalloutMetricsSnapshot { self.metrics.snapshot() }

    /// Loads an existing `<checkpoint_dir>/callout_l0.bin` snapshot if present, or creates a fresh
    /// bounded [`L0DeterministicCache`] if absent.
    pub fn load_or_new_cache(
        path: &Path,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Arc<L0DeterministicCache>, CoreError> {
        if path.exists() {
            let bytes = fs::read(path)
                .map_err(|e| CoreError::StateStore(format!("read {}: {e}", path.display())))?;
            return Ok(Arc::new(L0DeterministicCache::from_bytes(&bytes)?));
        }
        Ok(Arc::new(L0DeterministicCache::new(max_entries, max_bytes)))
    }

    /// Atomically persists the L0 cache to `path` via [`write_file_atomic`] ONLY if new entries
    /// were recorded since the last flush. Returns `true` if a file write occurred.
    pub fn flush_cache_to_path(&self, path: &Path) -> Result<bool, CoreError> {
        let dirty = self.dirty_inserts.load(Ordering::Acquire);
        if dirty == 0 {
            return Ok(false);
        }
        let bytes = self.cache.to_bytes();
        write_file_atomic(path, &bytes)
            .map_err(|e| CoreError::StateStore(format!("write callout cache '{}': {e}", path.display())))?;
        let mut cur = self.dirty_inserts.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(dirty);
            match self.dirty_inserts.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        Ok(true)
    }

    /// Enriches `batch` via the exact 3-pass intra-batch algorithm (zero HTTP calls on pure
    /// retraction / all-hit batches; 100% live-vs-replay parity including `[(K, -1), (K, +1)]`).
    pub fn enrich_batch(&self, batch: DeltaBatch) -> Result<DeltaBatch, CoreError> {
        if batch.envelope.kind != FrameKind::Data {
            return Ok(batch);
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return attach_empty_output_column(batch, &self.config);
        }

        let encoded = EncodedBatchKeys::encode(&batch.payload, &self.config.input_columns)?;
        let col_indices = resolve_input_indices(&batch.payload, &self.config.input_columns)?;

        // Pass 1: Snapshot ALL valid rows' cached hits under a SINGLE mutex acquisition, then
        // collect unique valid `+1` misses in deterministic ascending first-seen order.
        let mut batch_local: HashMap<InputHash128, CachedResponse> = HashMap::new();
        self.cache.snapshot_hits_into(
            num_rows,
            |row| batch.is_row_valid(row).then(|| encoded.hash_of(row)),
            &mut batch_local,
        );
        let mut misses: Vec<(InputHash128, usize)> = Vec::new();
        let mut miss_seen: HashMap<InputHash128, ()> = HashMap::new();
        let mut deduped = 0u64;
        let mut skipped_retractions = 0u64;
        for row in 0..num_rows {
            if !batch.is_row_valid(row) {
                continue;
            }
            if batch.z_weight(row) <= 0 {
                skipped_retractions += 1;
                continue;
            }
            let hash = encoded.hash_of(row);
            if batch_local.contains_key(&hash) || miss_seen.contains_key(&hash) {
                deduped += 1;
                continue;
            }
            miss_seen.insert(hash, ());
            misses.push((hash, row));
        }
        if deduped > 0 {
            self.metrics.deduped_items.fetch_add(deduped, Ordering::Relaxed);
        }
        if skipped_retractions > 0 {
            self.metrics
                .skipped_retraction_rows
                .fetch_add(skipped_retractions, Ordering::Relaxed);
        }

        // Pass 2: Chunk misses, sequentially reserve quota in ascending order, dispatch bounded
        // via `std::thread::scope`, then insert successful responses into BOTH `batch_local` and
        // `self.cache` (single batch lock, ascending chunk/row order).
        if !misses.is_empty() {
            self.execute_pass2(&batch.payload, &col_indices, &misses, &mut batch_local);
        }

        // Pass 3: Resolve ALL valid rows (`+1` & `<=0`) strictly from `batch_local` so intra-batch
        // FIFO eviction in `self.cache` can NEVER drop paid Pass 1/Pass 2 responses mid-batch!
        let mut row_values: Vec<Option<CachedResponse>> = Vec::with_capacity(num_rows);
        let mut degraded_mask: Vec<bool> = vec![false; num_rows];
        let (mut hits, mut miss_cnt) = (0u64, 0u64);
        for (row, degraded) in degraded_mask.iter_mut().enumerate() {
            if !batch.is_row_valid(row) {
                row_values.push(None);
                continue;
            }
            match batch_local.get(&encoded.hash_of(row)) {
                Some(resp) => {
                    hits += 1;
                    row_values.push(Some(resp.clone()));
                }
                None => {
                    miss_cnt += 1;
                    row_values.push(None);
                    *degraded = true;
                }
            }
        }
        self.cache.record_lookup_stats(hits, miss_cnt);

        let (out_batch, degraded_count) =
            attach_enriched_column(batch, &self.config, &row_values, &mut degraded_mask)?;
        if degraded_count > 0 {
            self.metrics.degraded_rows.fetch_add(degraded_count, Ordering::Relaxed);
        }
        Ok(out_batch)
    }

    fn execute_pass2(
        &self,
        payload: &RecordBatch,
        col_indices: &[usize],
        misses: &[(InputHash128, usize)],
        batch_local: &mut HashMap<InputHash128, CachedResponse>,
    ) {
        let mut granted: Vec<GrantedChunk> = Vec::new();
        for chunk in misses.chunks(self.batch_size) {
            if !self.budget.try_reserve(chunk.len() as u64) {
                self.metrics.quota_denied_batches.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let mut hashes = Vec::with_capacity(chunk.len());
            let mut items = Vec::with_capacity(chunk.len());
            for &(h, row) in chunk {
                hashes.push(h);
                items.push(encode_arrow_row_to_json(
                    payload,
                    col_indices,
                    &self.config.input_columns,
                    row,
                ));
            }
            granted.push((hashes, items));
        }
        if granted.is_empty() {
            return;
        }

        let chunk_outcomes: Vec<ChunkOutcome> =
            if granted.len() == 1 || self.config.max_in_flight_batches <= 1 {
                granted
                    .iter()
                    .map(|(_, items)| {
                        self.provider.call_json_batch(
                            &self.config.input_columns,
                            items,
                            self.config.output_type,
                        )
                    })
                    .collect()
            } else {
                let next_idx = AtomicUsize::new(0);
                let slots: Mutex<Vec<Option<ChunkOutcome>>> =
                    Mutex::new((0..granted.len()).map(|_| None).collect());
                let workers = granted
                    .len()
                    .min(self.config.max_in_flight_batches)
                    .min(MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES);
                std::thread::scope(|s| {
                    for _ in 0..workers {
                        s.spawn(|| loop {
                            let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                            if idx >= granted.len() {
                                break;
                            }
                            let res = self.provider.call_json_batch(
                                &self.config.input_columns,
                                &granted[idx].1,
                                self.config.output_type,
                            );
                            let mut g = slots.lock().unwrap_or_else(|e| e.into_inner());
                            g[idx] = Some(res);
                        });
                    }
                });
                slots
                    .into_inner()
                    .unwrap_or_else(|e| e.into_inner())
                    .into_iter()
                    .map(|o| o.unwrap_or_else(|| Err("missing chunk outcome".into())))
                    .collect()
            };

        let mut to_cache: Vec<(InputHash128, CachedResponse)> = Vec::new();
        for ((hashes, _), outcome) in granted.into_iter().zip(chunk_outcomes) {
            self.metrics.provider_calls.fetch_add(1, Ordering::Relaxed);
            self.metrics.billed_items.fetch_add(hashes.len() as u64, Ordering::Relaxed);
            match outcome {
                Ok(resps) if resps.len() == hashes.len() => {
                    for (hash, resp_opt) in hashes.into_iter().zip(resps) {
                        match resp_opt {
                            Some(resp)
                                if resp.matches_output_type(self.config.output_type)
                                    && !matches!(resp, CachedResponse::Float64(v) if !v.is_finite()) =>
                            {
                                batch_local.insert(hash, resp.clone());
                                to_cache.push((hash, resp));
                            }
                            _ => {
                                self.metrics.item_decode_errors.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
                _ => {
                    self.metrics.provider_error_batches.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        if !to_cache.is_empty() {
            let inserted = to_cache.len() as u64;
            self.cache.insert_batch(to_cache);
            self.dirty_inserts.fetch_add(inserted, Ordering::AcqRel);
        }
    }
}

fn resolve_input_indices(batch: &RecordBatch, cols: &[String]) -> Result<Vec<usize>, CoreError> {
    let schema = batch.schema();
    cols.iter()
        .map(|name| schema.index_of(name).map_err(|_| CoreError::ColumnNotFound(name.clone())))
        .collect()
}
