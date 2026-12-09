use std::collections::BTreeMap;

use arrow_array::RecordBatch;

use crate::dblog::chunk_planner::ChunkPlanner;
use crate::dblog::reconcile::EmitAccum;
use crate::dblog::types::{DbLogCursor, DbLogError, DbLogMetrics, WatermarkBound};

#[derive(Clone, Debug)]
pub(crate) enum StagedOp {
    Insert(RecordBatch),
    Upsert(RecordBatch),
    Update {
        old_row: RecordBatch,
        new_row: RecordBatch,
    },
    Delete(RecordBatch),
    DeleteByKey(RecordBatch),
    Watermark {
        chunk_id: u64,
        bound: WatermarkBound,
    },
}

#[derive(Clone)]
pub(crate) struct ActiveChunkState {
    pub chunk_id: u64,
    pub upper_pk_inclusive: Option<Vec<u8>>,
    pub is_final_chunk: bool,
    pub lw_seen: bool,
    pub lw_ts: i64,
    pub snapshot: Option<RecordBatch>,
    pub window_overrides: BTreeMap<Vec<u8>, Option<RecordBatch>>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum PkZone {
    Completed,
    ActiveWindow,
    FutureSuppressed,
}

#[inline]
pub(crate) fn classify_pk(
    cursor: &DbLogCursor,
    active_chunk: Option<&ActiveChunkState>,
    pk: &[u8],
) -> PkZone {
    if cursor.backfill_complete || cursor.completed_upper_pk.as_deref().is_some_and(|u| pk <= u) {
        return PkZone::Completed;
    }
    if let Some(chunk) = active_chunk {
        if chunk.lw_seen
            && (chunk.is_final_chunk
                || chunk.upper_pk_inclusive.as_deref().is_none_or(|u| pk <= u))
        {
            return PkZone::ActiveWindow;
        }
    }
    PkZone::FutureSuppressed
}

pub(crate) fn route_insert_batch(
    planner: &ChunkPlanner,
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    batch: RecordBatch,
    accum: &mut EmitAccum,
) -> Result<(), DbLogError> {
    for (r, pk_opt) in planner.encode_batch_pks(&batch)?.into_iter().enumerate() {
        let row = batch.slice(r, 1);
        match pk_opt {
            Some(pk) => route_upsert(cursor, active_chunk, metrics, pk, row, accum),
            None => {
                metrics.dlq_null_pk_rows += 1;
                accum.push_dlq(row, 1);
            }
        }
    }
    Ok(())
}

pub(crate) fn route_delete_batch(
    planner: &ChunkPlanner,
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    batch: RecordBatch,
    accum: &mut EmitAccum,
) -> Result<(), DbLogError> {
    for (r, pk_opt) in planner.encode_batch_pks(&batch)?.into_iter().enumerate() {
        let row = batch.slice(r, 1);
        match pk_opt {
            Some(pk) => route_delete(cursor, active_chunk, metrics, pk, row, accum),
            None => {
                metrics.dlq_null_pk_rows += 1;
                accum.push_dlq(row, -1);
            }
        }
    }
    Ok(())
}

/// Exhaustive 5-arm Update routing covering same-PK, cross-PK, and all NULL-PK combinations.
pub(crate) fn route_update_batch(
    planner: &ChunkPlanner,
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    old_row: RecordBatch,
    new_row: RecordBatch,
    accum: &mut EmitAccum,
) -> Result<(), DbLogError> {
    let old_pks = planner.encode_batch_pks(&old_row)?;
    let new_pks = planner.encode_batch_pks(&new_row)?;
    for (r, (old_pk, new_pk)) in old_pks.into_iter().zip(new_pks).enumerate() {
        let (old_s, new_s) = (old_row.slice(r, 1), new_row.slice(r, 1));
        match (old_pk, new_pk) {
            (Some(o), Some(n)) if o == n => {
                route_same_pk_update(cursor, active_chunk, metrics, o, old_s, new_s, accum);
            }
            (Some(o), Some(n)) => {
                route_delete(cursor, active_chunk, metrics, o, old_s, accum);
                route_upsert(cursor, active_chunk, metrics, n, new_s, accum);
            }
            (Some(o), None) => {
                route_delete(cursor, active_chunk, metrics, o, old_s, accum);
                metrics.dlq_null_pk_rows += 1;
                accum.push_dlq(new_s, 1);
            }
            (None, Some(n)) => {
                metrics.dlq_null_pk_rows += 1;
                accum.push_dlq(old_s, -1);
                route_upsert(cursor, active_chunk, metrics, n, new_s, accum);
            }
            (None, None) => {
                metrics.dlq_null_pk_rows += 2;
                accum.push_dlq(old_s, -1);
                accum.push_dlq(new_s, 1);
            }
        }
    }
    Ok(())
}

fn route_upsert(
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    pk: Vec<u8>,
    row: RecordBatch,
    accum: &mut EmitAccum,
) {
    match classify_pk(cursor, active_chunk.as_ref(), &pk) {
        PkZone::Completed => {
            metrics.emitted_realtime_rows += 1;
            accum.push_valid(row, 1);
        }
        PkZone::ActiveWindow => {
            if let Some(c) = active_chunk.as_mut() {
                c.window_overrides.insert(pk, Some(row));
                metrics.window_overrides_applied += 1;
            }
        }
        PkZone::FutureSuppressed => metrics.suppressed_future_pk_events += 1,
    }
}

fn route_delete(
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    pk: Vec<u8>,
    old_row: RecordBatch,
    accum: &mut EmitAccum,
) {
    match classify_pk(cursor, active_chunk.as_ref(), &pk) {
        PkZone::Completed => {
            metrics.emitted_realtime_rows += 1;
            accum.push_valid(old_row, -1);
        }
        PkZone::ActiveWindow => {
            if let Some(c) = active_chunk.as_mut() {
                c.window_overrides.insert(pk, None);
                metrics.window_overrides_applied += 1;
            }
        }
        PkZone::FutureSuppressed => metrics.suppressed_future_pk_events += 1,
    }
}

fn route_same_pk_update(
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    metrics: &mut DbLogMetrics,
    pk: Vec<u8>,
    old_row: RecordBatch,
    new_row: RecordBatch,
    accum: &mut EmitAccum,
) {
    match classify_pk(cursor, active_chunk.as_ref(), &pk) {
        PkZone::Completed => {
            metrics.emitted_realtime_rows += 2;
            accum.push_valid(old_row, -1);
            accum.push_valid(new_row, 1);
        }
        PkZone::ActiveWindow => {
            if let Some(c) = active_chunk.as_mut() {
                c.window_overrides.insert(pk, Some(new_row));
                metrics.window_overrides_applied += 1;
            }
        }
        PkZone::FutureSuppressed => metrics.suppressed_future_pk_events += 1,
    }
}
