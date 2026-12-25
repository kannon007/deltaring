//! Shared zero-unsafe helpers for incremental sync stdlib cartridges.

use std::collections::HashMap;

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, ScalarBuffer};
use arrow_schema::Schema;
use arrow_select::filter::filter_record_batch;
use deltaring_core::{CoreError, DeltaBatch, DlqEntry, DlqErrorCode, LogicalNullMask};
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

/// Precomputes per-column logical NULL masks once outside row loops (`O(1)` per row check).
pub(crate) fn prepare_null_masks<'a>(
    batch: &'a RecordBatch,
    col_indices: &[usize],
) -> Vec<LogicalNullMask<'a>> {
    col_indices
        .iter()
        .map(|&i| LogicalNullMask::from_array(batch.column(i).as_ref()))
        .collect()
}

/// Returns `true` if any precomputed column mask is logically NULL at `row`.
#[inline]
pub(crate) fn has_null_in_cols(masks: &[LogicalNullMask<'_>], row: usize) -> bool {
    masks.iter().any(|m| m.is_null(row))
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

/// O(1) amortized lookup for upstream `dlq_entries`, eliminating O(D^2) scans on dirty batches.
pub(crate) enum DlqCodeLookup<'a> {
    Empty,
    Sorted { entries: &'a [DlqEntry], cursor: usize },
    Map(HashMap<u32, DlqErrorCode>),
}

impl<'a> DlqCodeLookup<'a> {
    pub(crate) fn new(entries: &'a [DlqEntry]) -> Self {
        if entries.is_empty() {
            return Self::Empty;
        }
        if entries.windows(2).all(|w| w[0].row_offset <= w[1].row_offset) {
            Self::Sorted { entries, cursor: 0 }
        } else {
            let mut map = HashMap::with_capacity(entries.len());
            for e in entries {
                map.entry(e.row_offset).or_insert(e.code);
            }
            Self::Map(map)
        }
    }

    #[inline]
    pub(crate) fn code_for(&mut self, row: usize) -> DlqErrorCode {
        let target = row as u32;
        match self {
            Self::Empty => DlqErrorCode::MalformedPayload,
            Self::Sorted { entries, cursor } => {
                while *cursor < entries.len() && entries[*cursor].row_offset < target {
                    *cursor += 1;
                }
                if *cursor < entries.len() && entries[*cursor].row_offset == target {
                    entries[*cursor].code
                } else {
                    DlqErrorCode::MalformedPayload
                }
            }
            Self::Map(map) => map.get(&target).copied().unwrap_or(DlqErrorCode::MalformedPayload),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Int32Type;
    use arrow_array::{
        Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, NullArray, RecordBatch, RunArray,
        StringViewArray, UnionArray,
    };
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema, UnionFields, UnionMode};

    use super::{has_null_in_cols, prepare_null_masks};

    #[test]
    fn has_null_in_cols_detects_null_array_ree_union_and_value_null_dictionary() {
        let ree = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2, 3]),
            &Int64Array::from(vec![Some(10), None, Some(30)]),
        )
        .unwrap();
        let ufields: UnionFields = [
            (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
            (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
        ]
        .into_iter()
        .collect();
        let u_sparse = UnionArray::try_new(
            ufields.clone(),
            ScalarBuffer::from(vec![0_i8, 1, 0]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None])) as ArrayRef,
                Arc::new(NullArray::new(3)) as ArrayRef,
            ],
        )
        .unwrap();
        let dict = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(0), Some(1), None]),
            Arc::new(StringViewArray::from(vec![Some("ok"), None])),
        )
        .unwrap();
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Null, true),
                Field::new("r", ree.data_type().clone(), true),
                Field::new("u", DataType::Union(ufields, UnionMode::Sparse), true),
                Field::new("d", dict.data_type().clone(), true),
            ])),
            vec![Arc::new(NullArray::new(3)), Arc::new(ree), Arc::new(u_sparse), Arc::new(dict)],
        )
        .unwrap();

        let m_null = prepare_null_masks(&rb, &[0]);
        assert!((0..3).all(|r| has_null_in_cols(&m_null, r)));

        let m_ree = prepare_null_masks(&rb, &[1]);
        assert_eq!((0..3).map(|r| has_null_in_cols(&m_ree, r)).collect::<Vec<_>>(), vec![false, true, false]);

        let m_union = prepare_null_masks(&rb, &[2]);
        assert_eq!((0..3).map(|r| has_null_in_cols(&m_union, r)).collect::<Vec<_>>(), vec![false, true, true]);

        let m_dict = prepare_null_masks(&rb, &[3]);
        assert_eq!((0..3).map(|r| has_null_in_cols(&m_dict, r)).collect::<Vec<_>>(), vec![false, true, true]);
    }
}
