//! Shared zero-unsafe helpers for incremental sync stdlib cartridges.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, ScalarBuffer};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::Schema;
use arrow_select::filter::filter_record_batch;
use deltaring_core::{CoreError, DlqEntry, DeltaBatch};
use serde::Deserialize;

use crate::error::PlanError;
use crate::proto::OperatorNode;

/// Parses a strict JSON configuration payload from an [`OperatorNode`].
pub(crate) fn parse_strict_config<T>(node: &OperatorNode) -> Result<T, PlanError>
where
    T: for<'de> Deserialize<'de>,
{
    serde_json::from_slice(&node.config_payload).map_err(|err| PlanError::InvalidConfig {
        node_id: node.node_id,
        kind: node.operator_kind.clone(),
        reason: err.to_string(),
    })
}

/// Resolves column names to indices in `schema`, failing with [`CoreError::ColumnNotFound`].
pub(crate) fn resolve_column_indices(
    schema: &Schema,
    names: &[String],
) -> Result<Vec<usize>, CoreError> {
    let mut indices = Vec::with_capacity(names.len());
    for name in names {
        let idx = schema
            .index_of(name)
            .map_err(|_| CoreError::ColumnNotFound(name.clone()))?;
        indices.push(idx);
    }
    Ok(indices)
}

/// Filters a [`DeltaBatch`] by `keep_mask`, preserving `dlq_mask`, `dlq_entries`, and `z_weights`.
pub(crate) fn filter_deltaring_batch(
    batch: &DeltaBatch,
    keep_mask: &BooleanArray,
) -> Result<DeltaBatch, CoreError> {
    let rows = batch.num_rows();
    let next_payload = filter_record_batch(&batch.payload, keep_mask)?;
    let kept_rows = next_payload.num_rows();

    let next_dlq = if let Some(ref mask) = batch.dlq_mask {
        let mut builder = BooleanBufferBuilder::new(kept_rows);
        let mut any_dirty = false;
        for r in 0..rows {
            if keep_mask.is_valid(r) && keep_mask.value(r) {
                let dirty = mask.value(r);
                any_dirty |= dirty;
                builder.append(dirty);
            }
        }
        any_dirty.then(|| builder.finish())
    } else {
        None
    };

    let remapped_entries = if batch.dlq_entries.is_empty() {
        Vec::new()
    } else {
        let mut old_to_new: Vec<Option<u32>> = vec![None; rows];
        let mut next_idx = 0u32;
        for (r, slot) in old_to_new.iter_mut().enumerate() {
            if keep_mask.is_valid(r) && keep_mask.value(r) {
                *slot = Some(next_idx);
                next_idx += 1;
            }
        }
        batch
            .dlq_entries
            .iter()
            .filter_map(|e| {
                old_to_new
                    .get(e.row_offset as usize)
                    .and_then(|opt| *opt)
                    .map(|new_offset| DlqEntry {
                        row_offset: new_offset,
                        code: e.code,
                    })
            })
            .collect()
    };

    let next_weights = if let Some(ref w) = batch.z_weights {
        let mut kept_w = Vec::with_capacity(kept_rows);
        for r in 0..rows {
            if keep_mask.is_valid(r) && keep_mask.value(r) {
                kept_w.push(w[r]);
            }
        }
        Some(ScalarBuffer::from(kept_w))
    } else {
        None
    };

    let mut out = DeltaBatch::try_new(batch.envelope, next_payload, next_dlq, next_weights)?;
    out.dlq_entries = remapped_entries;
    Ok(out)
}

/// Deterministically encodes `col_indices` into comparable byte rows via `arrow-row`.
pub(crate) fn encode_key_rows(
    batch: &RecordBatch,
    col_indices: &[usize],
) -> Result<Rows, CoreError> {
    let fields: Vec<SortField> = col_indices
        .iter()
        .map(|&i| SortField::new(batch.column(i).data_type().clone()))
        .collect();
    let cols: Vec<ArrayRef> = col_indices
        .iter()
        .map(|&i| Arc::clone(batch.column(i)))
        .collect();
    let converter = RowConverter::new(fields)?;
    Ok(converter.convert_columns(&cols)?)
}

/// Deterministically encodes optional value/tracked `col_indices` into `arrow-row` bytes.
/// Returns `None` when `col_indices` is empty (every row's value slice is `&[]`).
pub(crate) fn encode_optional_rows(
    batch: &RecordBatch,
    col_indices: &[usize],
) -> Result<Option<Rows>, CoreError> {
    if col_indices.is_empty() {
        return Ok(None);
    }
    Ok(Some(encode_key_rows(batch, col_indices)?))
}

/// Returns `true` if any column in `col_indices` is NULL at `row`.
#[inline]
pub(crate) fn has_null_in_cols(batch: &RecordBatch, col_indices: &[usize], row: usize) -> bool {
    col_indices.iter().any(|&i| batch.column(i).is_null(row))
}

/// Builds an optional 1-bit `BooleanBuffer` from per-row dirty flags (returns `None` if all clean).
pub(crate) fn build_dlq_mask(flags: &[bool]) -> Option<BooleanBuffer> {
    if !flags.iter().any(|&b| b) {
        return None;
    }
    let mut builder = BooleanBufferBuilder::new(flags.len());
    for &b in flags {
        builder.append(b);
    }
    Some(builder.finish())
}
