//! Zero-copy hash-compaction kernels for [`LoweringPath::VNodeCompaction`] (`lowering`).
//!
//! Specializes single-PK compaction for all standard primitive/view types (`Int32`, `Int64`,
//! `UInt64`, `Utf8View`, `BinaryView`) avoiding `RowConverter` overhead, while preserving fast
//! `RowConverter` compaction for composite/other PKs and bit-identical sorted output + `LoweringLedger`.

use std::hash::Hash;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Int32Array, Int64Array, RecordBatch,
    StringArray, StringViewArray, UInt32Array, UInt64Array,
};
use arrow_row::{Row, RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take_record_batch;
use hashbrown::HashMap;

use crate::lowering::LoweredEpochOutput;
use crate::lowering_compact_variants::compact_pk_with_variants;
use crate::model::{ConnectorError, RowKind};

#[derive(Default)]
struct FastPkBucket {
    last_pos_idx: Option<u32>,
    last_neg_idx: Option<u32>,
    tombstone_delete_idx: Option<u32>,
    abs_in: u64,
}

pub(crate) fn emit_compacted_outputs<K: Ord>(
    combined: &RecordBatch,
    pk_indices: &[usize],
    pk_schema_fields: Vec<Field>,
    mut upserts: Vec<(K, u32)>,
    mut deletes: Vec<(K, u32)>,
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError> {
    if !upserts.is_empty() {
        let already_identity = upserts.len() == combined.num_rows()
            && upserts.iter().enumerate().all(|(i, (_, idx))| *idx == i as u32)
            && upserts.windows(2).all(|w| w[0].0 <= w[1].0);
        if already_identity {
            out.upsert_batch = Some(combined.clone());
        } else {
            upserts.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let idx: Vec<u32> = upserts.into_iter().map(|(_, i)| i).collect();
            out.upsert_batch = Some(take_record_batch(combined, &UInt32Array::from(idx))?);
        }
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

/// Fast path when every negative-weight row carries an explicit `UpdateBefore`/`Delete` `RowKind`
/// (including 100% of pure-positive snapshots and standard CDC streams), avoiding full-row `RowConverter`.
#[allow(clippy::too_many_arguments)]
fn compact_pk_fast<K, FNull, FKey>(
    combined: &RecordBatch,
    weights: &[i32],
    kinds: &[Option<u8>],
    pk_indices: &[usize],
    pk_schema_fields: Vec<Field>,
    pk_has_nulls: bool,
    is_pk_null: FNull,
    key_at: FKey,
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError>
where
    K: Copy + Eq + Hash + Ord,
    FNull: Fn(usize) -> bool,
    FKey: Fn(usize) -> K,
{
    let n = weights.len();
    // Ultra-fast zero-HashMap check for strictly ascending unique positive-weight batches (sorted snapshots).
    if !pk_has_nulls && n > 0 && weights.iter().all(|&w| w > 0) {
        let mut prev = key_at(0);
        let mut strictly_asc = true;
        for r in 1..n {
            let cur = key_at(r);
            if cur <= prev {
                strictly_asc = false;
                break;
            }
            prev = cur;
        }
        if strictly_asc {
            let mut mag_sum = 0u64;
            for &w in weights {
                let m = i64::from(w).unsigned_abs();
                mag_sum += m;
                out.ledger.cancelled_rows += m - 1;
            }
            out.ledger.logical_in_rows += mag_sum;
            out.ledger.physical_upsert_rows += n as u64;
            out.upsert_batch = Some(combined.clone());
            return Ok(());
        }
    }

    let mut buckets: HashMap<K, FastPkBucket> = HashMap::with_capacity(n);
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 { out.ledger.zero_weight_dropped_rows += 1; continue; }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        if pk_has_nulls && is_pk_null(r) {
            out.ledger.cancelled_rows += mag;
            continue;
        }
        let pk_key = key_at(r);
        let b = buckets.entry(pk_key).or_default();
        b.abs_in += mag;
        let rk = kinds.get(r).copied().flatten();
        if w < 0 && rk == Some(RowKind::UpdateBefore as u8) {
            b.last_pos_idx = None;
            if r + 1 < n && weights[r + 1] > 0 && !(pk_has_nulls && is_pk_null(r + 1)) && pk_key == key_at(r + 1) {
                continue;
            }
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            continue;
        }
        if w < 0 {
            b.last_pos_idx = None;
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
        } else {
            b.tombstone_delete_idx = None;
            b.last_pos_idx = Some(r as u32);
        }
    }

    let mut upserts: Vec<(K, u32)> = Vec::with_capacity(buckets.len());
    let mut deletes: Vec<(K, u32)> = Vec::new();
    for (pk_key, b) in buckets {
        if let Some(winner_idx) = b.last_pos_idx {
            upserts.push((pk_key, winner_idx));
            out.ledger.physical_upsert_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if let Some(tomb_idx) = b.tombstone_delete_idx.or(b.last_neg_idx) {
            deletes.push((pk_key, tomb_idx));
            out.ledger.physical_delete_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else {
            out.ledger.cancelled_rows += b.abs_in;
        }
    }
    emit_compacted_outputs(combined, pk_indices, pk_schema_fields, upserts, deletes, out)
}

pub(crate) fn compact_keyed_pk(
    combined: &RecordBatch,
    weights: &[i32],
    kinds: &[Option<u8>],
    pk_columns: &[String],
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError> {
    let schema = combined.schema();
    let mut pk_indices = Vec::with_capacity(pk_columns.len());
    let mut pk_cols = Vec::with_capacity(pk_columns.len());
    let mut pk_schema_fields = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = schema.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("missing pk column '{pk}'")))?;
        pk_indices.push(idx);
        pk_cols.push(Arc::clone(combined.column(idx)));
        pk_schema_fields.push(schema.field(idx).clone());
    }
    let pk_has_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
    let non_pk_indices: Vec<usize> = (0..schema.fields().len()).filter(|i| !pk_indices.contains(i)).collect();
    let needs_full_variants = weights.iter().enumerate().any(|(r, &w)| {
        w < 0 && !matches!(kinds.get(r).copied().flatten(), Some(k) if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8)
    });

    macro_rules! dispatch_single_pk {
        ($arr:expr) => {{
            let a = $arr;
            if !needs_full_variants {
                return compact_pk_fast(combined, weights, kinds, &pk_indices, pk_schema_fields, pk_has_nulls, |r| a.is_null(r), |r| a.value(r), out);
            } else {
                return compact_pk_with_variants(combined, weights, kinds, &pk_indices, &non_pk_indices, pk_schema_fields, pk_has_nulls, |r| a.is_null(r), |r| a.value(r), out);
            }
        }};
    }

    if pk_cols.len() == 1 {
        let col = pk_cols[0].as_ref();
        match col.data_type() {
            DataType::Int32 => dispatch_single_pk!(col.as_any().downcast_ref::<Int32Array>().unwrap()),
            DataType::Int64 => dispatch_single_pk!(col.as_any().downcast_ref::<Int64Array>().unwrap()),
            DataType::UInt64 => dispatch_single_pk!(col.as_any().downcast_ref::<UInt64Array>().unwrap()),
            DataType::Utf8 => dispatch_single_pk!(col.as_any().downcast_ref::<StringArray>().unwrap()),
            DataType::Binary => dispatch_single_pk!(col.as_any().downcast_ref::<BinaryArray>().unwrap()),
            DataType::Utf8View => dispatch_single_pk!(col.as_any().downcast_ref::<StringViewArray>().unwrap()),
            DataType::BinaryView => dispatch_single_pk!(col.as_any().downcast_ref::<BinaryViewArray>().unwrap()),
            _ => {}
        }
    }

    let pk_sort: Vec<SortField> = pk_schema_fields.iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let pk_rows = RowConverter::new(pk_sort)?.convert_columns(&pk_cols)?;
    let is_null = |r: usize| pk_cols.iter().any(|c| c.is_null(r));
    if !needs_full_variants {
        compact_pk_fast(combined, weights, kinds, &pk_indices, pk_schema_fields, pk_has_nulls, is_null, |r| pk_rows.row(r), out)
    } else {
        compact_pk_with_variants(combined, weights, kinds, &pk_indices, &non_pk_indices, pk_schema_fields, pk_has_nulls, is_null, |r| pk_rows.row(r), out)
    }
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
