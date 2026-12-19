//! Global `(table, range)` Parallel Fast Backfill Pool (`std::thread::scope`, zero `tokio`),
//! Range-Level Checkpoint Resume (zero `TRUNCATE`), `TokenBucketLimiter` Throttling, and
//! Deterministic Concurrent Fingerprint / Five-Term Iron Ledger Merging (`P2-c`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Mutex};
use std::thread;

use serde::{Deserialize, Serialize};

use crate::fingerprint::VNodeFingerprintTracker;
use crate::model::{ConnectorError, OpaqueCursor, TableId};
use crate::runner::split_pool::TokenBucketLimiter;

/// Homomorphic per-VNode `u64` (mod `2^64`) content fingerprint table produced by
/// [`VNodeFingerprintTracker`] over a table or range, supporting associative/commutative merging.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VNodeFingerprintTable {
    buckets: Vec<u64>,
}

impl VNodeFingerprintTable {
    pub fn new(vnode_count: usize) -> Self { Self { buckets: vec![0u64; vnode_count] } }
    pub fn from_buckets(buckets: Vec<u64>) -> Self { Self { buckets } }
    pub fn from_tracker(tracker: &VNodeFingerprintTracker) -> Self {
        Self { buckets: tracker.buckets().to_vec() }
    }
    pub fn buckets(&self) -> &[u64] { &self.buckets }
    pub fn vnode_count(&self) -> usize { self.buckets.len() }

    /// Homomorphically merges `other` into `self` via element-wise wrapping addition mod `2^64`.
    pub fn merge_assign(&mut self, other: &Self) -> Result<(), ConnectorError> {
        if self.buckets.len() != other.buckets.len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint bucket count mismatch: {} != {}",
                self.buckets.len(),
                other.buckets.len()
            )));
        }
        for (dst, &src) in self.buckets.iter_mut().zip(other.buckets.iter()) {
            *dst = dst.wrapping_add(src);
        }
        Ok(())
    }
}

/// Configuration for [`run_fast_backfill_pool`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FastBackfillConfig {
    /// Concurrent worker count (default `4`, clamped to `[1, 32]`).
    pub workers: usize,
    /// Persist checkpoint every `N` completed ranges (default `1`, minimum `1`).
    pub checkpoint_every_ranges: usize,
}

impl Default for FastBackfillConfig {
    fn default() -> Self { Self { workers: 4, checkpoint_every_ranges: 1 } }
}

impl FastBackfillConfig {
    pub fn effective_workers(&self) -> usize { self.workers.clamp(1, 32) }
    pub fn effective_checkpoint_every(&self) -> usize { self.checkpoint_every_ranges.max(1) }
}

/// Single `(table, range)` unit of work scheduled across the global fast-backfill pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeWorkItem {
    pub table_id: TableId,
    pub range_id: u64,
    pub cursor_token: OpaqueCursor,
    pub estimated_rows: u64,
}

mod completed_ranges_serde {
    use std::collections::{BTreeMap, BTreeSet};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::model::TableId;

    pub fn serialize<S: Serializer>(
        map: &BTreeMap<TableId, BTreeSet<u64>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let entries: Vec<(&TableId, &BTreeSet<u64>)> = map.iter().collect();
        entries.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<TableId, BTreeSet<u64>>, D::Error> {
        let entries = Vec::<(TableId, BTreeSet<u64>)>::deserialize(deserializer)?;
        Ok(entries.into_iter().collect())
    }
}

/// Crash-resumable range completion bitmap persisted at range checkpoints (never `TRUNCATE`s).
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct BackfillResumeState {
    #[serde(with = "completed_ranges_serde")]
    pub completed_ranges: BTreeMap<TableId, BTreeSet<u64>>,
}

impl BackfillResumeState {
    pub fn is_completed(&self, table_id: &TableId, range_id: u64) -> bool {
        self.completed_ranges.get(table_id).is_some_and(|set| set.contains(&range_id))
    }

    pub fn mark_completed(&mut self, table_id: TableId, range_id: u64) {
        self.completed_ranges.entry(table_id).or_default().insert(range_id);
    }

    pub fn completed_count(&self) -> usize {
        self.completed_ranges.values().map(BTreeSet::len).sum()
    }

    pub fn to_json_bytes(&self) -> Result<Vec<u8>, ConnectorError> {
        serde_json::to_vec(self)
            .map_err(|e| ConnectorError::Protocol(format!("serialize BackfillResumeState: {e}")))
    }

    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, ConnectorError> {
        serde_json::from_slice(bytes)
            .map_err(|e| ConnectorError::Protocol(format!("deserialize BackfillResumeState: {e}")))
    }
}

/// Five-term iron ledger delta for a single range or merged backfill run:
/// `source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeLedgerDelta {
    pub source_rows: u64,
    pub synthesized_rows: u64,
    pub sink_committed_rows: u64,
    pub filtered_rows: u64,
    pub aux_dlq_rows: u64,
    pub bytes_processed: u64,
}

impl RangeLedgerDelta {
    pub fn is_conserved(&self) -> bool {
        let lhs = u128::from(self.source_rows) + u128::from(self.synthesized_rows);
        let rhs = u128::from(self.sink_committed_rows)
            + u128::from(self.filtered_rows)
            + u128::from(self.aux_dlq_rows);
        lhs == rhs
    }

    pub fn add_assign(&mut self, other: &Self) {
        self.source_rows = self.source_rows.saturating_add(other.source_rows);
        self.synthesized_rows = self.synthesized_rows.saturating_add(other.synthesized_rows);
        self.sink_committed_rows = self.sink_committed_rows.saturating_add(other.sink_committed_rows);
        self.filtered_rows = self.filtered_rows.saturating_add(other.filtered_rows);
        self.aux_dlq_rows = self.aux_dlq_rows.saturating_add(other.aux_dlq_rows);
        self.bytes_processed = self.bytes_processed.saturating_add(other.bytes_processed);
    }
}

/// Result produced by a worker after completing one `(table, range)` item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeExecutionResult {
    pub table_id: TableId,
    pub range_id: u64,
    pub ledger: RangeLedgerDelta,
    pub local_fingerprint: Option<VNodeFingerprintTable>,
}

/// Summary returned by [`run_fast_backfill_pool`] after completion or graceful interruption.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FastBackfillSummary {
    pub ranges_executed: usize,
    pub ranges_skipped_resumed: usize,
    pub interrupted: bool,
    pub total_ledger: RangeLedgerDelta,
    pub merged_fingerprints: BTreeMap<TableId, VNodeFingerprintTable>,
}

fn ledger_violation_error(res: &RangeExecutionResult) -> ConnectorError {
    let l = &res.ledger;
    ConnectorError::Protocol(format!(
        "five-term iron ledger conservation violated for table={} range={}: \
         source({}) + synth({}) != committed({}) + filtered({}) + dlq({})",
        res.table_id, res.range_id, l.source_rows, l.synthesized_rows,
        l.sink_committed_rows, l.filtered_rows, l.aux_dlq_rows
    ))
}

struct PanicCancelGuard<'a>(&'a AtomicBool);
impl Drop for PanicCancelGuard<'_> {
    fn drop(&mut self) {
        if thread::panicking() { self.0.store(true, Ordering::Release); }
    }
}

fn flush_checkpoint<C: FnMut(&BackfillResumeState) -> Result<(), ConnectorError>>(
    resume_state: &mut BackfillResumeState,
    pending_ckpt: &mut Vec<(TableId, u64)>,
    on_checkpoint: &mut C,
) -> Result<(), ConnectorError> {
    if pending_ckpt.is_empty() { return Ok(()); }
    let mut newly_inserted = Vec::with_capacity(pending_ckpt.len());
    for (tid, rid) in pending_ckpt.iter() {
        if resume_state.completed_ranges.entry(tid.clone()).or_default().insert(*rid) {
            newly_inserted.push((tid.clone(), *rid));
        }
    }
    if let Err(err) = on_checkpoint(resume_state) {
        for (tid, rid) in newly_inserted {
            if let Some(set) = resume_state.completed_ranges.get_mut(&tid) {
                set.remove(&rid);
                if set.is_empty() { resume_state.completed_ranges.remove(&tid); }
            }
        }
        return Err(err);
    }
    pending_ckpt.clear();
    Ok(())
}

/// Executes `(table, range)` backfill items across a bounded `std::thread::scope` worker pool
/// with range-level checkpoint resume, rate-limiter injection, strict five-term iron ledger
/// verification, and deterministic `(table_id, range_id)`-ordered fingerprint merging.
pub fn run_fast_backfill_pool<W, C>(
    work_items: Vec<RangeWorkItem>,
    resume_state: &mut BackfillResumeState,
    cfg: &FastBackfillConfig,
    limiter: &TokenBucketLimiter,
    stop_flag: &AtomicBool,
    worker_fn: W,
    mut on_checkpoint: C,
) -> Result<FastBackfillSummary, ConnectorError>
where
    W: Fn(&RangeWorkItem, &TokenBucketLimiter, &AtomicBool) -> Result<RangeExecutionResult, ConnectorError>
        + Sync,
    C: FnMut(&BackfillResumeState) -> Result<(), ConnectorError>,
{
    let mut pending = VecDeque::new();
    let mut seen_keys = BTreeSet::new();
    let mut ranges_skipped_resumed = 0usize;
    for item in work_items {
        if !seen_keys.insert((item.table_id.clone(), item.range_id)) {
            return Err(ConnectorError::InvalidInput(format!(
                "duplicate backfill range ({}, {})",
                item.table_id, item.range_id
            )));
        }
        if resume_state.is_completed(&item.table_id, item.range_id) {
            ranges_skipped_resumed += 1;
        } else {
            pending.push_back(item);
        }
    }

    if pending.is_empty() || stop_flag.load(Ordering::Acquire) {
        return Ok(FastBackfillSummary {
            ranges_executed: 0,
            ranges_skipped_resumed,
            interrupted: stop_flag.load(Ordering::Acquire),
            total_ledger: RangeLedgerDelta::default(),
            merged_fingerprints: BTreeMap::new(),
        });
    }

    let worker_count = cfg.effective_workers().min(pending.len());
    let ckpt_every = cfg.effective_checkpoint_every();
    let queue = Mutex::new(pending);
    let cancel = AtomicBool::new(false);
    let worker_ref = &worker_fn;

    let mut completed_results: BTreeMap<(TableId, u64), RangeExecutionResult> = BTreeMap::new();
    let mut pending_ckpt: Vec<(TableId, u64)> = Vec::new();
    let mut interrupted = false;
    let mut first_err: Option<ConnectorError> = None;

    thread::scope(|s| {
        let (res_tx, res_rx) =
            mpsc::sync_channel::<Result<RangeExecutionResult, ConnectorError>>(
                (worker_count * 2).max(2),
            );

        for _ in 0..worker_count {
            let tx = res_tx.clone();
            let q = &queue;
            let c = &cancel;
            s.spawn(move || {
                let _panic_guard = PanicCancelGuard(c);
                loop {
                    if c.load(Ordering::Acquire) || stop_flag.load(Ordering::Acquire) {
                        break;
                    }
                    let item = {
                        let mut guard = q.lock().unwrap_or_else(|e| e.into_inner());
                        guard.pop_front()
                    };
                    let Some(item) = item else { break };
                    match worker_ref(&item, limiter, stop_flag) {
                        Ok(res) => {
                            if res.table_id != item.table_id || res.range_id != item.range_id {
                                c.store(true, Ordering::Release);
                                let _ = tx.send(Err(ConnectorError::Protocol(format!(
                                    "worker returned mismatched range ({}, {}) for ({}, {})",
                                    res.table_id, res.range_id, item.table_id, item.range_id
                                ))));
                                break;
                            }
                            if !res.ledger.is_conserved() {
                                c.store(true, Ordering::Release);
                                let _ = tx.send(Err(ledger_violation_error(&res)));
                                break;
                            }
                            if tx.send(Ok(res)).is_err() {
                                break;
                            }
                        }
                        Err(err) => {
                            c.store(true, Ordering::Release);
                            let _ = tx.send(Err(err));
                            break;
                        }
                    }
                }
            });
        }
        drop(res_tx);

        for msg in &res_rx {
            match msg {
                Ok(res) => {
                    if !res.ledger.is_conserved() {
                        first_err = Some(ledger_violation_error(&res));
                        cancel.store(true, Ordering::Release);
                        break;
                    }
                    let key = (res.table_id.clone(), res.range_id);
                    pending_ckpt.push(key.clone());
                    completed_results.insert(key, res);
                    if pending_ckpt.len() >= ckpt_every {
                        if let Err(err) =
                            flush_checkpoint(resume_state, &mut pending_ckpt, &mut on_checkpoint)
                        {
                            first_err = Some(err);
                            cancel.store(true, Ordering::Release);
                            break;
                        }
                    }
                    if stop_flag.load(Ordering::Acquire) {
                        interrupted = true;
                    }
                }
                Err(err) => {
                    first_err = Some(err);
                    cancel.store(true, Ordering::Release);
                    break;
                }
            }
        }
        // Drop receiver before scope exit so any worker blocked on `sync_channel::send` unblocks.
        drop(res_rx);
    });

    if let Some(err) = first_err {
        return Err(err);
    }
    if stop_flag.load(Ordering::Acquire) {
        interrupted = true;
    }
    flush_checkpoint(resume_state, &mut pending_ckpt, &mut on_checkpoint)?;

    let ranges_executed = completed_results.len();
    let mut total_ledger = RangeLedgerDelta::default();
    let mut merged_fingerprints: BTreeMap<TableId, VNodeFingerprintTable> = BTreeMap::new();
    for ((table_id, _range_id), res) in completed_results {
        total_ledger.add_assign(&res.ledger);
        if let Some(local_fp) = res.local_fingerprint {
            match merged_fingerprints.get_mut(&table_id) {
                Some(existing) => existing.merge_assign(&local_fp)?,
                None => {
                    merged_fingerprints.insert(table_id, local_fp);
                }
            }
        }
    }

    Ok(FastBackfillSummary {
        ranges_executed,
        ranges_skipped_resumed,
        interrupted,
        total_ledger,
        merged_fingerprints,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, FrameEnvelope};

    use super::*;
    use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker};

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Utf8View, false),
        ]))
    }

    fn build_range_batch(table_tag: i64, range_id: u64, rows_per_range: usize) -> DeltaBatch {
        let base = table_tag * 100_000 + (range_id as i64) * (rows_per_range as i64);
        let ids: Vec<i64> = (0..rows_per_range as i64).map(|i| base + i).collect();
        let vals: Vec<String> = ids.iter().map(|id| format!("t{table_tag}_r{range_id}_{id}")).collect();
        let rb = RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringViewArray::from(vals)),
            ],
        )
        .expect("record batch");
        let env = FrameEnvelope::new_data(1, 1, 0, range_id + 1, 100, 1, 1);
        DeltaBatch::try_new(env, rb, None, None).expect("delta batch")
    }

    fn make_work_items(tables: &[TableId], ranges_per_table: u64, rows_per_range: u64) -> Vec<RangeWorkItem> {
        let mut items = Vec::new();
        for tid in tables {
            for r in 0..ranges_per_table {
                items.push(RangeWorkItem {
                    table_id: tid.clone(),
                    range_id: r,
                    cursor_token: OpaqueCursor::from_u64(r),
                    estimated_rows: rows_per_range,
                });
            }
        }
        items
    }

    #[test]
    fn parallel_fingerprint_matches_sequential_bit_for_bit() {
        let schema = test_schema();
        let pk = vec!["id".to_string()];
        let t1 = TableId::new("public", "orders");
        let t2 = TableId::with_catalog("prod", "public", "items");
        let tables = vec![t1.clone(), t2.clone()];
        let rows_per_range = 25usize;
        let items = make_work_items(&tables, 10, rows_per_range as u64);

        // Single-threaded sequential baseline using VNodeFingerprintTracker.
        let mut seq_fp_t1 =
            VNodeFingerprintTracker::new(&schema, &pk, 64, FingerprintMode::StatelessFullImage).unwrap();
        let mut seq_fp_t2 =
            VNodeFingerprintTracker::new(&schema, &pk, 64, FingerprintMode::StatelessFullImage).unwrap();
        for r in 0..10u64 {
            seq_fp_t1.observe_zset_batch(&build_range_batch(1, r, rows_per_range)).unwrap();
            seq_fp_t2.observe_zset_batch(&build_range_batch(2, r, rows_per_range)).unwrap();
        }
        let expected_t1 = VNodeFingerprintTable::from_tracker(&seq_fp_t1);
        let expected_t2 = VNodeFingerprintTable::from_tracker(&seq_fp_t2);

        let mut resume = BackfillResumeState::default();
        let cfg = FastBackfillConfig { workers: 4, checkpoint_every_ranges: 3 };
        let limiter = TokenBucketLimiter::new(None, None);
        let stop = AtomicBool::new(false);
        let mut ckpt_calls = 0usize;

        let summary = run_fast_backfill_pool(
            items,
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |item, _lim, _stop| {
                // Add tiny jitter based on range_id to force out-of-order completion.
                thread::sleep(Duration::from_millis((item.range_id % 3) * 2));
                let tag = if item.table_id.name == "orders" { 1 } else { 2 };
                let batch = build_range_batch(tag, item.range_id, rows_per_range);
                let mut tracker = VNodeFingerprintTracker::new(
                    &schema,
                    &pk,
                    64,
                    FingerprintMode::StatelessFullImage,
                )?;
                tracker.observe_zset_batch(&batch)?;
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: rows_per_range as u64,
                        synthesized_rows: 0,
                        sink_committed_rows: rows_per_range as u64,
                        filtered_rows: 0,
                        aux_dlq_rows: 0,
                        bytes_processed: (rows_per_range * 32) as u64,
                    },
                    local_fingerprint: Some(VNodeFingerprintTable::from_tracker(&tracker)),
                })
            },
            |_state| {
                ckpt_calls += 1;
                Ok(())
            },
        )
        .expect("parallel pool succeeds");

        assert_eq!(summary.ranges_executed, 20);
        assert_eq!(summary.ranges_skipped_resumed, 0);
        assert!(!summary.interrupted);
        assert!(summary.total_ledger.is_conserved());
        assert_eq!(summary.total_ledger.source_rows, 20 * rows_per_range as u64);
        assert_eq!(summary.total_ledger.sink_committed_rows, 20 * rows_per_range as u64);
        assert_eq!(resume.completed_count(), 20);
        assert!(ckpt_calls >= 7);
        assert_eq!(summary.merged_fingerprints.get(&t1), Some(&expected_t1));
        assert_eq!(summary.merged_fingerprints.get(&t2), Some(&expected_t2));
    }

    #[test]
    fn crash_interrupt_and_json_resume_completes_with_zero_reexecution() {
        let schema = test_schema();
        let pk = vec!["id".to_string()];
        let t1 = TableId::new("public", "orders");
        let t2 = TableId::with_catalog("analytics", "sales", "events");
        let tables = vec![t1.clone(), t2.clone()];
        let rows_per_range = 16usize;
        let items = make_work_items(&tables, 10, rows_per_range as u64);

        // Baseline sequential fingerprints across all 20 ranges.
        let mut seq_fp_t1 =
            VNodeFingerprintTracker::new(&schema, &pk, 32, FingerprintMode::StatelessFullImage).unwrap();
        let mut seq_fp_t2 =
            VNodeFingerprintTracker::new(&schema, &pk, 32, FingerprintMode::StatelessFullImage).unwrap();
        for r in 0..10u64 {
            seq_fp_t1.observe_zset_batch(&build_range_batch(1, r, rows_per_range)).unwrap();
            seq_fp_t2.observe_zset_batch(&build_range_batch(2, r, rows_per_range)).unwrap();
        }

        // Run 1: single worker to deterministically interrupt right after 9th range.
        let mut resume_run1 = BackfillResumeState::default();
        let cfg1 = FastBackfillConfig { workers: 1, checkpoint_every_ranges: 1 };
        let limiter = TokenBucketLimiter::new(None, None);
        let stop1 = AtomicBool::new(false);
        let executed_run1 = Mutex::new(BTreeSet::<(TableId, u64)>::new());
        let mut persisted_bytes = Vec::new();

        let summary1 = run_fast_backfill_pool(
            items.clone(),
            &mut resume_run1,
            &cfg1,
            &limiter,
            &stop1,
            |item, _lim, stop| {
                let tag = if item.table_id.name == "orders" { 1 } else { 2 };
                let batch = build_range_batch(tag, item.range_id, rows_per_range);
                let mut tracker = VNodeFingerprintTracker::new(
                    &schema,
                    &pk,
                    32,
                    FingerprintMode::StatelessFullImage,
                )?;
                tracker.observe_zset_batch(&batch)?;
                let mut seen = executed_run1.lock().unwrap();
                seen.insert((item.table_id.clone(), item.range_id));
                if seen.len() == 9 {
                    stop.store(true, Ordering::Release);
                }
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: rows_per_range as u64,
                        synthesized_rows: 1,
                        sink_committed_rows: rows_per_range as u64,
                        filtered_rows: 1,
                        aux_dlq_rows: 0,
                        bytes_processed: 512,
                    },
                    local_fingerprint: Some(VNodeFingerprintTable::from_tracker(&tracker)),
                })
            },
            |state| {
                persisted_bytes = state.to_json_bytes()?;
                Ok(())
            },
        )
        .expect("run 1 interrupted cleanly");

        assert!(summary1.interrupted);
        assert_eq!(summary1.ranges_executed, 9);
        assert_eq!(summary1.ranges_skipped_resumed, 0);
        assert_eq!(resume_run1.completed_count(), 9);

        // Deserialize checkpoint into fresh process state and resume with 4 workers.
        let mut resume_run2 = BackfillResumeState::from_json_bytes(&persisted_bytes).unwrap();
        assert_eq!(resume_run2, resume_run1);

        let cfg2 = FastBackfillConfig { workers: 4, checkpoint_every_ranges: 2 };
        let stop2 = AtomicBool::new(false);
        let executed_run2 = Mutex::new(BTreeSet::<(TableId, u64)>::new());

        let summary2 = run_fast_backfill_pool(
            items,
            &mut resume_run2,
            &cfg2,
            &limiter,
            &stop2,
            |item, _lim, _stop| {
                let tag = if item.table_id.name == "orders" { 1 } else { 2 };
                let batch = build_range_batch(tag, item.range_id, rows_per_range);
                let mut tracker = VNodeFingerprintTracker::new(
                    &schema,
                    &pk,
                    32,
                    FingerprintMode::StatelessFullImage,
                )?;
                tracker.observe_zset_batch(&batch)?;
                executed_run2.lock().unwrap().insert((item.table_id.clone(), item.range_id));
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: rows_per_range as u64,
                        synthesized_rows: 1,
                        sink_committed_rows: rows_per_range as u64,
                        filtered_rows: 1,
                        aux_dlq_rows: 0,
                        bytes_processed: 512,
                    },
                    local_fingerprint: Some(VNodeFingerprintTable::from_tracker(&tracker)),
                })
            },
            |_state| Ok(()),
        )
        .expect("run 2 resumes cleanly");

        assert!(!summary2.interrupted);
        assert_eq!(summary2.ranges_skipped_resumed, 9);
        assert_eq!(summary2.ranges_executed, 11);
        assert_eq!(resume_run2.completed_count(), 20);

        // Zero overlap between run 1 and run 2.
        let s1 = executed_run1.lock().unwrap();
        let s2 = executed_run2.lock().unwrap();
        assert!(s1.is_disjoint(&s2));
        assert_eq!(s1.len() + s2.len(), 20);

        // Combined ledger & fingerprints match full uninterrupted baseline bit-for-bit.
        let mut combined_ledger = summary1.total_ledger;
        combined_ledger.add_assign(&summary2.total_ledger);
        assert!(combined_ledger.is_conserved());
        assert_eq!(combined_ledger.source_rows, 20 * rows_per_range as u64);
        assert_eq!(combined_ledger.synthesized_rows, 20);
        assert_eq!(combined_ledger.sink_committed_rows, 20 * rows_per_range as u64);
        assert_eq!(combined_ledger.filtered_rows, 20);

        let mut combined_fps = summary1.merged_fingerprints;
        for (tid, fp) in summary2.merged_fingerprints {
            match combined_fps.get_mut(&tid) {
                Some(existing) => existing.merge_assign(&fp).unwrap(),
                None => {
                    combined_fps.insert(tid, fp);
                }
            }
        }
        assert_eq!(combined_fps.get(&t1), Some(&VNodeFingerprintTable::from_tracker(&seq_fp_t1)));
        assert_eq!(combined_fps.get(&t2), Some(&VNodeFingerprintTable::from_tracker(&seq_fp_t2)));
    }

    #[test]
    fn rate_limiter_throttles_concurrent_pool() {
        let t1 = TableId::new("public", "throttled");
        let items = make_work_items(&[t1], 6, 50);
        let mut resume = BackfillResumeState::default();
        let cfg = FastBackfillConfig { workers: 4, checkpoint_every_ranges: 6 };
        // Initial burst = 200 rows; total = 300 rows => >= 100 rows over burst => >= ~400ms wait.
        let limiter = TokenBucketLimiter::new(Some(200), None);
        let stop = AtomicBool::new(false);
        let calls = AtomicUsize::new(0);

        let t0 = Instant::now();
        let summary = run_fast_backfill_pool(
            items,
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |item, lim, stop_f| {
                let _ = lim.acquire(item.estimated_rows, 0, Some(stop_f));
                calls.fetch_add(1, Ordering::AcqRel);
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: item.estimated_rows,
                        synthesized_rows: 0,
                        sink_committed_rows: item.estimated_rows,
                        filtered_rows: 0,
                        aux_dlq_rows: 0,
                        bytes_processed: item.estimated_rows * 16,
                    },
                    local_fingerprint: None,
                })
            },
            |_| Ok(()),
        )
        .expect("throttled pool completes");

        let elapsed = t0.elapsed();
        assert_eq!(calls.load(Ordering::Acquire), 6);
        assert_eq!(summary.ranges_executed, 6);
        assert!(
            elapsed >= Duration::from_millis(300),
            "expected token bucket throttling >= 300ms, got {elapsed:?}"
        );
    }

    #[test]
    fn rejects_unconserved_ledger_immediately() {
        let t1 = TableId::new("public", "corrupt_ledger");
        let items = make_work_items(&[t1], 8, 100);
        let mut resume = BackfillResumeState::default();
        let cfg = FastBackfillConfig { workers: 4, checkpoint_every_ranges: 1 };
        let limiter = TokenBucketLimiter::new(None, None);
        let stop = AtomicBool::new(false);

        let err = run_fast_backfill_pool(
            items,
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |item, _lim, _stop| {
                let bad = item.range_id == 2;
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: 100,
                        synthesized_rows: 0,
                        sink_committed_rows: if bad { 99 } else { 100 },
                        filtered_rows: 0,
                        aux_dlq_rows: 0,
                        bytes_processed: 1024,
                    },
                    local_fingerprint: None,
                })
            },
            |_| Ok(()),
        )
        .expect_err("unconserved ledger must fail");

        let msg = err.to_string();
        assert!(msg.contains("conservation violated"), "unexpected error: {msg}");
    }

    #[test]
    fn checkpoint_error_and_worker_failure_do_not_drift_resume_state() {
        let t1 = TableId::new("public", "ckpt_drift");
        let items = make_work_items(std::slice::from_ref(&t1), 6, 10);
        let mut resume = BackfillResumeState::default();
        let cfg = FastBackfillConfig { workers: 1, checkpoint_every_ranges: 2 };
        let limiter = TokenBucketLimiter::new(None, None);
        let stop = AtomicBool::new(false);
        let mut persisted = BackfillResumeState::default();
        let mut ckpt_attempts = 0usize;

        let err = run_fast_backfill_pool(
            items.clone(),
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |item, _lim, _stop| {
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: 10,
                        synthesized_rows: 0,
                        sink_committed_rows: 10,
                        filtered_rows: 0,
                        aux_dlq_rows: 0,
                        bytes_processed: 160,
                    },
                    local_fingerprint: None,
                })
            },
            |state| {
                ckpt_attempts += 1;
                if ckpt_attempts == 2 {
                    return Err(ConnectorError::Protocol("disk full on ckpt 2".into()));
                }
                persisted = state.clone();
                Ok(())
            },
        )
        .expect_err("second checkpoint must fail");
        assert!(err.to_string().contains("disk full"));
        assert_eq!(resume, persisted, "resume_state must roll back failed checkpoint batch");
        assert_eq!(resume.completed_count(), 2);

        // Worker failure before next checkpoint threshold must also leave resume_state untouched.
        let before_worker_err = resume.clone();
        let err2 = run_fast_backfill_pool(
            items,
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |item, _lim, _stop| {
                if item.range_id == 3 {
                    return Err(ConnectorError::Transport("pg connection reset".into()));
                }
                Ok(RangeExecutionResult {
                    table_id: item.table_id.clone(),
                    range_id: item.range_id,
                    ledger: RangeLedgerDelta {
                        source_rows: 10,
                        synthesized_rows: 0,
                        sink_committed_rows: 10,
                        filtered_rows: 0,
                        aux_dlq_rows: 0,
                        bytes_processed: 160,
                    },
                    local_fingerprint: None,
                })
            },
            |_| Ok(()),
        )
        .expect_err("worker error must abort pool");
        assert!(err2.to_string().contains("pg connection reset"));
        assert_eq!(resume, before_worker_err, "unpersisted pending_ckpt must not leak into resume_state");
    }

    #[test]
    fn rejects_duplicate_table_range_work_items() {
        let t1 = TableId::new("public", "dup_tbl");
        let mut items = make_work_items(std::slice::from_ref(&t1), 3, 10);
        items.push(RangeWorkItem {
            table_id: t1,
            range_id: 1,
            cursor_token: OpaqueCursor::from_u64(1),
            estimated_rows: 10,
        });
        let mut resume = BackfillResumeState::default();
        let cfg = FastBackfillConfig::default();
        let limiter = TokenBucketLimiter::new(None, None);
        let stop = AtomicBool::new(false);
        let called = AtomicUsize::new(0);

        let err = run_fast_backfill_pool(
            items,
            &mut resume,
            &cfg,
            &limiter,
            &stop,
            |_item, _lim, _stop| {
                called.fetch_add(1, Ordering::AcqRel);
                unreachable!("worker must not run when duplicate range is rejected");
            },
            |_| Ok(()),
        )
        .expect_err("duplicate range must be rejected");
        assert!(matches!(err, ConnectorError::InvalidInput(_)));
        assert!(err.to_string().contains("duplicate backfill range"));
        assert_eq!(called.load(Ordering::Acquire), 0);
    }
}
