//! Deterministic per-row VNode scatter routing for multiplexed `DeltaBatch` frames.
//!
//! Routes every row to `vnode_id = deterministic_hash64(pk) as u16` (falling back to
//! `table_id as u16` for NULL-PK DLQ rows), with a zero-copy fast path when all rows
//! in a batch already map to the same VNode.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, ScalarBuffer};
use arrow_row::{RowConverter, SortField};
use arrow_select::take::take_record_batch;
use deltaring_core::{deterministic_hash64, CoreError, DlqEntry, DeltaBatch};

use crate::pg_wal::wire::PgWalError;

/// Scatters a `Data` [`DeltaBatch`] by deterministic per-row primary-key VNode hash.
///
/// Preserves per-VNode row order, DBSP `z_weights`, 1-bit `dlq_mask`, and remapped `dlq_entries`.
pub fn scatter_batch_by_vnode(
    mut frame: DeltaBatch,
    pks: &[Option<Vec<u8>>],
    table_id: u32,
) -> Result<Vec<DeltaBatch>, PgWalError> {
    let n = frame.num_rows();
    if n == 0 {
        frame.envelope.table_id = table_id;
        frame.envelope.vnode_id = table_id as u16;
        return Ok(vec![frame]);
    }

    let fallback_vnode = table_id as u16;
    let mut vnodes: Vec<u16> = Vec::with_capacity(n);
    for i in 0..n {
        let vid = pks
            .get(i)
            .and_then(|o| o.as_deref())
            .map_or(fallback_vnode, |pk| deterministic_hash64(pk) as u16);
        vnodes.push(vid);
    }

    let first_vnode = vnodes[0];
    if vnodes.iter().all(|&v| v == first_vnode) {
        frame.envelope.table_id = table_id;
        frame.envelope.vnode_id = first_vnode;
        return Ok(vec![frame]);
    }

    let mut groups: BTreeMap<u16, Vec<u32>> = BTreeMap::new();
    for (row_idx, &vid) in vnodes.iter().enumerate() {
        groups.entry(vid).or_default().push(row_idx as u32);
    }

    let mut out = Vec::with_capacity(groups.len());
    for (vnode_id, indices) in groups {
        let idx_arr = UInt32Array::from(indices.clone());
        let sub_payload = take_record_batch(&frame.payload, &idx_arr)?;

        let sub_weights = frame.z_weights.as_ref().map(|w| {
            let vals: Vec<i32> = indices.iter().map(|&i| w[i as usize]).collect();
            ScalarBuffer::from(vals)
        });

        let sub_mask = slice_dlq_mask(frame.dlq_mask.as_ref(), &indices);
        let sub_entries = remap_dlq_entries(&frame.dlq_entries, &indices);

        let mut env = frame.envelope;
        env.table_id = table_id;
        env.vnode_id = vnode_id;
        env.row_count = indices.len() as u32;

        let mut sub_batch = DeltaBatch::try_new(env, sub_payload, sub_mask, sub_weights)?;
        sub_batch.dlq_entries = sub_entries;
        out.push(sub_batch);
    }
    Ok(out)
}

/// Scatters a `Data` [`DeltaBatch`] by `deterministic_hash64(arrow_row(key_columns)) as u16`,
/// preserving DBSP `z_weights`, 1-bit `dlq_mask`, and `dlq_entries` across multi-stage join shuffles.
pub fn scatter_batch_by_key_columns(
    frame: DeltaBatch,
    key_columns: &[&str],
    table_id: u32,
) -> Result<Vec<DeltaBatch>, PgWalError> {
    if key_columns.is_empty() {
        return Err(PgWalError::Protocol("scatter_batch_by_key_columns requires >= 1 key column".into()));
    }
    let n = frame.num_rows();
    if n == 0 {
        return scatter_batch_by_vnode(frame, &[], table_id);
    }
    let schema = frame.payload.schema();
    let mut sort_fields = Vec::with_capacity(key_columns.len());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(key_columns.len());
    for &name in key_columns {
        let idx = schema
            .index_of(name)
            .map_err(|_| PgWalError::Core(CoreError::ColumnNotFound(name.to_string())))?;
        sort_fields.push(SortField::new(schema.field(idx).data_type().clone()));
        cols.push(Arc::clone(frame.payload.column(idx)));
    }
    let conv = RowConverter::new(sort_fields)?;
    let rows = conv.convert_columns(&cols)?;
    let mut keys = Vec::with_capacity(n);
    for r in 0..n {
        if cols.iter().any(|c| c.is_null(r)) {
            keys.push(None);
        } else {
            keys.push(Some(rows.row(r).as_ref().to_vec()));
        }
    }
    scatter_batch_by_vnode(frame, &keys, table_id)
}

fn slice_dlq_mask(mask: Option<&BooleanBuffer>, indices: &[u32]) -> Option<BooleanBuffer> {
    let m = mask?;
    let mut any_dirty = false;
    let mut builder = BooleanBufferBuilder::new(indices.len());
    for &orig in indices {
        let dirty = m.value(orig as usize);
        any_dirty |= dirty;
        builder.append(dirty);
    }
    any_dirty.then(|| builder.finish())
}

fn remap_dlq_entries(entries: &[DlqEntry], indices: &[u32]) -> Vec<DlqEntry> {
    if entries.is_empty() {
        return Vec::new();
    }
    let pos_map: HashMap<u32, u32> = indices
        .iter()
        .enumerate()
        .map(|(local, &orig)| (orig, local as u32))
        .collect();
    let mut remapped = Vec::new();
    for entry in entries {
        if let Some(&local_offset) = pos_map.get(&entry.row_offset) {
            remapped.push(DlqEntry {
                row_offset: local_offset,
                code: entry.code,
            });
        }
    }
    remapped
}
