//! Atomic `[LW, HW]` backfill chunk window lifecycle helpers for [`crate::dblog::DbLogWatermarkMachine`].

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_core::{normalize_to_views, DeltaBatch};

use crate::dblog::chunk_planner::ChunkPlanner;
use crate::dblog::reconcile::reconcile_chunk_snapshot;
use crate::dblog::routing::ActiveChunkState;
use crate::dblog::schema_align::validate_batch_columns;
use crate::dblog::types::{ChunkSpec, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics};

pub(crate) fn ensure_chunk_openable(
    cursor: &DbLogCursor,
    chunk_id: u64,
    upper: Option<&[u8]>,
) -> Result<(), DbLogError> {
    if cursor.backfill_complete {
        return Err(DbLogError::ChunkState("backfill is already complete".into()));
    }
    if chunk_id != cursor.next_chunk_id {
        return Err(DbLogError::ChunkState(format!(
            "expected chunk_id {}, got {chunk_id}",
            cursor.next_chunk_id
        )));
    }
    if let (Some(prev), Some(next)) = (cursor.completed_upper_pk.as_deref(), upper) {
        if next <= prev {
            return Err(DbLogError::ChunkState(
                "upper_pk_inclusive must be strictly > completed_upper_pk".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn register_active_chunk(
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    last_watermark_ts: i64,
    spec: ChunkSpec,
) -> Result<(), DbLogError> {
    ensure_chunk_openable(cursor, spec.chunk_id, spec.upper_pk_inclusive.as_deref())?;
    if active_chunk.is_some() {
        return Err(DbLogError::ChunkState("another chunk is already active".into()));
    }
    *active_chunk = Some(ActiveChunkState {
        chunk_id: spec.chunk_id,
        upper_pk_inclusive: spec.upper_pk_inclusive,
        is_final_chunk: spec.is_final_chunk,
        lw_seen: false,
        lw_ts: last_watermark_ts,
        snapshot: None,
        window_overrides: BTreeMap::new(),
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn supply_active_snapshot(
    cursor: &DbLogCursor,
    table_schema: &SchemaRef,
    active_chunk: &mut Option<ActiveChunkState>,
    last_watermark_ts: i64,
    chunk_id: u64,
    snapshot: RecordBatch,
    upper_pk_inclusive: Option<Vec<u8>>,
    is_final_chunk: bool,
) -> Result<(), DbLogError> {
    ensure_chunk_openable(cursor, chunk_id, upper_pk_inclusive.as_deref())?;
    let norm = normalize_to_views(snapshot)?;
    validate_batch_columns(table_schema, &norm)?;

    if let Some(ref mut chunk) = active_chunk {
        if chunk.chunk_id != chunk_id {
            return Err(DbLogError::ChunkState(format!(
                "active chunk_id {} != snapshot chunk_id {chunk_id}",
                chunk.chunk_id
            )));
        }
        if chunk.snapshot.is_some() {
            return Err(DbLogError::ChunkState(format!(
                "snapshot already supplied for chunk_id {chunk_id}"
            )));
        }
        if chunk.lw_seen && !chunk.is_final_chunk {
            if let Some(ref prev_upper) = chunk.upper_pk_inclusive {
                if is_final_chunk {
                    return Err(DbLogError::ChunkState(format!(
                        "cannot mark chunk {chunk_id} as final after Low watermark with bounded upper_pk_inclusive"
                    )));
                }
                if let Some(ref next_upper) = upper_pk_inclusive {
                    if next_upper.as_slice() > prev_upper.as_slice() {
                        return Err(DbLogError::ChunkState(format!(
                            "cannot widen upper_pk_inclusive for chunk {chunk_id} after Low watermark"
                        )));
                    }
                }
            }
        }
        chunk.snapshot = Some(norm);
        if upper_pk_inclusive.is_some() {
            chunk.upper_pk_inclusive = upper_pk_inclusive;
        }
        chunk.is_final_chunk = chunk.is_final_chunk || is_final_chunk;
    } else {
        *active_chunk = Some(ActiveChunkState {
            chunk_id,
            upper_pk_inclusive,
            is_final_chunk,
            lw_seen: false,
            lw_ts: last_watermark_ts,
            snapshot: Some(norm),
            window_overrides: BTreeMap::new(),
        });
    }
    Ok(())
}

pub(crate) fn apply_low_watermark(
    cursor: &DbLogCursor,
    active_chunk: &mut Option<ActiveChunkState>,
    logical_ts: i64,
    chunk_id: u64,
) -> Result<(), DbLogError> {
    ensure_chunk_openable(cursor, chunk_id, None)?;
    if let Some(ref mut chunk) = active_chunk {
        if chunk.chunk_id != chunk_id {
            return Err(DbLogError::ChunkState(format!(
                "active chunk_id {} != Low watermark chunk_id {chunk_id}",
                chunk.chunk_id
            )));
        }
        if chunk.lw_seen {
            return Err(DbLogError::ChunkState(format!(
                "duplicate Low watermark for chunk {chunk_id}"
            )));
        }
        chunk.lw_seen = true;
        chunk.lw_ts = logical_ts;
    } else {
        *active_chunk = Some(ActiveChunkState {
            chunk_id,
            upper_pk_inclusive: None,
            is_final_chunk: false,
            lw_seen: true,
            lw_ts: logical_ts,
            snapshot: None,
            window_overrides: BTreeMap::new(),
        });
    }
    Ok(())
}

/// Atomically reconciles and closes the active `[LW, HW]` window.
///
/// Borrows `active_chunk` to run `reconcile_chunk_snapshot` BEFORE mutating any state, so any
/// error leaves `active_chunk`, `window_overrides`, `cursor`, and `metrics` 100% intact.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_high_watermark(
    planner: &ChunkPlanner,
    table_schema: &SchemaRef,
    config: &DbLogConfig,
    cursor: &mut DbLogCursor,
    metrics: &mut DbLogMetrics,
    active_chunk: &mut Option<ActiveChunkState>,
    logical_ts: i64,
    seen_lsn: u64,
    chunk_id: u64,
) -> Result<Option<DeltaBatch>, DbLogError> {
    let chunk_ref = active_chunk.as_ref().ok_or_else(|| {
        DbLogError::ChunkState(format!("High watermark {chunk_id} without active chunk"))
    })?;
    if chunk_ref.chunk_id != chunk_id || !chunk_ref.lw_seen {
        return Err(DbLogError::ChunkState(format!(
            "High watermark {chunk_id} invalid (active={}, lw_seen={}, has_snapshot={})",
            chunk_ref.chunk_id,
            chunk_ref.lw_seen,
            chunk_ref.snapshot.is_some()
        )));
    }
    let snapshot = chunk_ref.snapshot.as_ref().ok_or_else(|| {
        DbLogError::ChunkState(format!(
            "High watermark {chunk_id} invalid (active={}, lw_seen={}, has_snapshot=false)",
            chunk_ref.chunk_id, chunk_ref.lw_seen
        ))
    })?;

    let snap_rows = snapshot.num_rows();
    let snap_bytes = ChunkPlanner::estimate_batch_bytes(snapshot);
    let delta_ts = logical_ts.saturating_sub(chunk_ref.lw_ts);
    let is_final_chunk = chunk_ref.is_final_chunk;

    let outcome = reconcile_chunk_snapshot(
        planner,
        table_schema,
        config,
        logical_ts,
        cursor.completed_upper_pk.as_deref(),
        chunk_ref.upper_pk_inclusive.as_deref(),
        is_final_chunk,
        snapshot,
        &chunk_ref.window_overrides,
    )?;

    *active_chunk = None;
    cursor.completed_upper_pk = outcome.next_upper_pk;
    if is_final_chunk {
        cursor.backfill_complete = true;
    }
    cursor.next_chunk_id += 1;
    cursor.adaptive_chunk_rows =
        planner.adapt_chunk_rows(cursor.adaptive_chunk_rows, snap_rows, snap_bytes, delta_ts);
    cursor.confirmed_lsn = cursor.confirmed_lsn.max(seen_lsn);
    metrics.emitted_backfill_rows += outcome.valid_rows;
    metrics.dlq_null_pk_rows += outcome.dlq_rows;
    metrics.suppressed_future_pk_events += outcome.suppressed_future;
    metrics.chunks_completed += 1;
    Ok(outcome.batch)
}
