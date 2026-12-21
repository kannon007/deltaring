//! Zero-copy hash-compaction kernels for [`LoweringPath::VNodeCompaction`] (`lowering`).

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{Row, RowConverter, SortField};
use arrow_schema::Schema;
use arrow_select::take::take_record_batch;
use hashbrown::HashMap;

use crate::lowering::LoweredEpochOutput;
use crate::model::{ConnectorError, RowKind};

#[derive(Clone, Copy)]
struct RowVariantEntry<'a> {
    full_key: Row<'a>,
    net_weight: i64,
    latest_idx: u32,
    latest_seq: usize,
}

enum Variants<'a> {
    Empty,
    Single(RowVariantEntry<'a>),
    Multi(HashMap<Row<'a>, RowVariantEntry<'a>>),
}

impl<'a> Variants<'a> {
    #[inline]
    fn is_absent_or_non_positive(&self, full_key: Row<'a>) -> bool {
        match self {
            Self::Empty => true,
            Self::Single(v) => v.full_key != full_key || v.net_weight <= 0,
            Self::Multi(m) => m.get(&full_key).is_none_or(|v| v.net_weight <= 0),
        }
    }

    #[inline]
    fn zero_positive_weights(&mut self) {
        match self {
            Self::Empty => {}
            Self::Single(v) => if v.net_weight > 0 { v.net_weight = 0; },
            Self::Multi(m) => for v in m.values_mut() { if v.net_weight > 0 { v.net_weight = 0; } },
        }
    }

    #[inline]
    fn add(&mut self, full_key: Row<'a>, w: i32, r: usize) {
        match self {
            Self::Empty => {
                *self = Self::Single(RowVariantEntry {
                    full_key, net_weight: i64::from(w), latest_idx: r as u32, latest_seq: r,
                });
            }
            Self::Single(v) if v.full_key == full_key => {
                v.net_weight += i64::from(w);
                if w > 0 { v.latest_idx = r as u32; v.latest_seq = r; }
            }
            Self::Single(existing) => {
                let first = *existing;
                let mut map = HashMap::with_capacity(4);
                map.insert(first.full_key, first);
                map.insert(full_key, RowVariantEntry {
                    full_key, net_weight: i64::from(w), latest_idx: r as u32, latest_seq: r,
                });
                *self = Self::Multi(map);
            }
            Self::Multi(map) => {
                let var = map.entry(full_key).or_insert(RowVariantEntry {
                    full_key, net_weight: 0, latest_idx: r as u32, latest_seq: r,
                });
                var.net_weight += i64::from(w);
                if w > 0 { var.latest_idx = r as u32; var.latest_seq = r; }
            }
        }
    }

    #[inline]
    fn summarize(&self) -> (Option<u32>, i64) {
        match self {
            Self::Empty => (None, 0),
            Self::Single(v) => ((v.net_weight > 0).then_some(v.latest_idx), v.net_weight),
            Self::Multi(map) => {
                let mut best: Option<(usize, u32)> = None;
                let mut total_net = 0i64;
                for v in map.values() {
                    total_net += v.net_weight;
                    if v.net_weight > 0 && best.is_none_or(|(seq, _)| v.latest_seq > seq) {
                        best = Some((v.latest_seq, v.latest_idx));
                    }
                }
                (best.map(|(_, idx)| idx), total_net)
            }
        }
    }
}

struct PkBucket<'a> {
    variants: Variants<'a>,
    last_neg_idx: Option<u32>,
    tombstone_delete_idx: Option<u32>,
    abs_in: u64,
}

pub(crate) fn compact_keyed_pk(
    combined: &RecordBatch,
    weights: &[i32],
    kinds: &[Option<u8>],
    pk_columns: &[String],
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError> {
    let schema = combined.schema();
    let (mut pk_indices, mut pk_sort, mut pk_cols, mut pk_schema_fields) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for pk in pk_columns {
        let idx = schema.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("missing pk column '{pk}'")))?;
        pk_indices.push(idx);
        let f = schema.field(idx);
        pk_sort.push(SortField::new(f.data_type().clone()));
        pk_cols.push(Arc::clone(combined.column(idx)));
        pk_schema_fields.push(f.clone());
    }
    let pk_has_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
    let non_pk_indices: Vec<usize> = (0..schema.fields().len()).filter(|i| !pk_indices.contains(i)).collect();
    let full_sort: Vec<SortField> = schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let pk_rows = RowConverter::new(pk_sort)?.convert_columns(&pk_cols)?;
    let full_rows = RowConverter::new(full_sort)?.convert_columns(combined.columns())?;

    let mut buckets: HashMap<Row<'_>, PkBucket<'_>> = HashMap::with_capacity(weights.len());
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 { out.ledger.zero_weight_dropped_rows += 1; continue; }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        if pk_has_nulls && pk_cols.iter().any(|c| c.is_null(r)) {
            out.ledger.cancelled_rows += mag;
            continue;
        }
        let pk_key = pk_rows.row(r);
        let b = buckets.entry(pk_key).or_insert(PkBucket {
            variants: Variants::Empty, last_neg_idx: None, tombstone_delete_idx: None, abs_in: 0,
        });
        b.abs_in += mag;
        let rk = kinds.get(r).copied().flatten();
        if w < 0 && rk == Some(RowKind::UpdateBefore as u8) {
            b.variants.zero_positive_weights();
            if r + 1 < weights.len() && weights[r + 1] > 0 && pk_key == pk_rows.row(r + 1) {
                continue;
            }
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            continue;
        }
        let full_key = full_rows.row(r);
        let is_key_only_tombstone = w < 0
            && (rk == Some(RowKind::Delete as u8)
                || (rk.is_none()
                    && !non_pk_indices.is_empty()
                    && non_pk_indices.iter().all(|&i| combined.column(i).is_null(r))
                    && b.variants.is_absent_or_non_positive(full_key)));
        if is_key_only_tombstone {
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            b.variants.zero_positive_weights();
            continue;
        }
        if w < 0 { b.last_neg_idx = Some(r as u32); } else { b.tombstone_delete_idx = None; }
        b.variants.add(full_key, w, r);
    }

    let mut upserts: Vec<(Row<'_>, u32)> = Vec::new();
    let mut deletes: Vec<(Row<'_>, u32)> = Vec::new();
    for (pk_key, b) in buckets {
        let (best_pos, total_net) = b.variants.summarize();
        if let Some(winner_idx) = best_pos {
            upserts.push((pk_key, winner_idx));
            out.ledger.physical_upsert_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if let Some(tomb_idx) = b.tombstone_delete_idx {
            deletes.push((pk_key, tomb_idx));
            out.ledger.physical_delete_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if total_net < 0 {
            if let Some(neg_idx) = b.last_neg_idx {
                deletes.push((pk_key, neg_idx));
                out.ledger.physical_delete_rows += 1;
                out.ledger.cancelled_rows += b.abs_in - 1;
            } else {
                out.ledger.cancelled_rows += b.abs_in;
            }
        } else {
            out.ledger.cancelled_rows += b.abs_in;
        }
    }

    if !upserts.is_empty() {
        upserts.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let idx: Vec<u32> = upserts.into_iter().map(|(_, i)| i).collect();
        out.upsert_batch = Some(take_record_batch(combined, &UInt32Array::from(idx))?);
    }
    if !deletes.is_empty() {
        deletes.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let idx: Vec<u32> = deletes.into_iter().map(|(_, i)| i).collect();
        let full_del = take_record_batch(combined, &UInt32Array::from(idx))?;
        let key_arrays: Vec<ArrayRef> = pk_indices.iter().map(|&i| Arc::clone(full_del.column(i))).collect();
        out.delete_key_batch = Some(RecordBatch::try_new(Arc::new(Schema::new(pk_schema_fields)), key_arrays)?);
    }
    Ok(())
}

pub(crate) fn compact_keyless_multiset(
    combined: &RecordBatch,
    weights: &[i32],
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError> {
    let sort_fields: Vec<SortField> =
        combined.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let full_rows = RowConverter::new(sort_fields)?.convert_columns(combined.columns())?;

    let mut bag: HashMap<Row<'_>, (i64, u32, u64)> = HashMap::with_capacity(weights.len());
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 { out.ledger.zero_weight_dropped_rows += 1; continue; }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        let entry = bag.entry(full_rows.row(r)).or_insert((0, r as u32, 0));
        entry.0 += i64::from(w);
        entry.1 = r as u32;
        entry.2 += mag;
    }

    let mut appends: Vec<(Row<'_>, u32, u64)> = Vec::new();
    let mut del_exacts: Vec<(Row<'_>, u32, u64)> = Vec::new();
    for (row_bytes, (net, sample_idx, abs_in)) in bag {
        let emitted = net.unsigned_abs();
        if emitted > 1_048_576 {
            return Err(ConnectorError::Protocol(format!("keyless multiset |net| {emitted} exceeds expansion bound")));
        }
        if net > 0 {
            appends.push((row_bytes, sample_idx, emitted));
            out.ledger.physical_append_rows += emitted;
        } else if net < 0 {
            del_exacts.push((row_bytes, sample_idx, emitted));
            out.ledger.physical_delete_rows += emitted;
        }
        out.ledger.cancelled_rows += abs_in - emitted;
    }
    if !appends.is_empty() {
        appends.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut idx = Vec::new();
        for (_, sample_idx, emitted) in appends {
            idx.extend(std::iter::repeat_n(sample_idx, emitted as usize));
        }
        out.append_batches.push(take_record_batch(combined, &UInt32Array::from(idx))?);
    }
    if !del_exacts.is_empty() {
        del_exacts.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut idx = Vec::new();
        for (_, sample_idx, emitted) in del_exacts {
            idx.extend(std::iter::repeat_n(sample_idx, emitted as usize));
        }
        out.delete_exact_batch = Some(take_record_batch(combined, &UInt32Array::from(idx))?);
    }
    Ok(())
}
