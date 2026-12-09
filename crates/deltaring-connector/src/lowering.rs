//! Three-Path Progressive Sink Lowering Engine (`deltaring-connector::lowering`).
//!
//! 1. [`LoweringPath::ZeroComputeSplice`]: pure append/overwrite with all-`+1` weights slices straight out.
//! 2. [`LoweringPath::OrderedOpStream`]: sinks with `accepts_ordered_op_stream` receive Arrow batches
//!    with `__op` (`0=Upsert, 1=Delete`), filtering `w == 0` and expanding `|w| > 1` with zero PK HashMap.
//! 3. [`LoweringPath::VNodeCompaction`]: algebraically folds `(pk_bytes -> full_row_multiset)` so
//!    out-of-order Z-set updates (`[+1 new, -1 old]`), duplicate intra-batch PK upserts, `w == 0`, and
//!    `|w| > 1` all produce exact unique-PK `Upsert` / `DeleteByKey` batches and balanced `sum(|w|)` ledgers.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, UInt8Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_core::{frame_flags, split_valid_and_dlq_with_weights, DeltaBatch};

use crate::model::{ConnectorError, RowKind, SinkCapabilities, WriteMode};

pub const ORDERED_OP_COLUMN: &str = "__op";

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LoweringPath {
    ZeroComputeSplice,
    OrderedOpStream,
    VNodeCompaction,
}

/// Exact algebraic multiplicity ledger (`logical_in_rows == sum(|w|)`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoweringLedger {
    pub logical_in_rows: u64,
    pub zero_weight_dropped_rows: u64,
    pub dlq_bypassed_rows: u64,
    pub cancelled_rows: u64,
    pub ordered_stream_rows: u64,
    pub physical_upsert_rows: u64,
    pub physical_delete_rows: u64,
    pub physical_append_rows: u64,
}

impl LoweringLedger {
    pub fn is_balanced(&self) -> bool {
        self.logical_in_rows
            == self.cancelled_rows + self.ordered_stream_rows + self.physical_upsert_rows
                + self.physical_delete_rows + self.physical_append_rows
    }
}

#[derive(Clone, Debug, Default)]
pub struct LoweredEpochOutput {
    pub path: Option<LoweringPath>,
    pub ordered_op_batches: Vec<RecordBatch>,
    pub append_batches: Vec<RecordBatch>,
    pub upsert_batch: Option<RecordBatch>,
    pub delete_key_batch: Option<RecordBatch>,
    pub delete_exact_batch: Option<RecordBatch>,
    pub ledger: LoweringLedger,
}

pub fn select_lowering_path(
    write_mode: &WriteMode, pk_columns: &[String], sink_caps: SinkCapabilities, all_unit_positive: bool,
) -> LoweringPath {
    if matches!(write_mode, WriteMode::Append | WriteMode::OverwriteTable | WriteMode::OverwritePartition(_))
        && all_unit_positive
    {
        return LoweringPath::ZeroComputeSplice;
    }
    if sink_caps.accepts_ordered_op_stream { return LoweringPath::OrderedOpStream; }
    if all_unit_positive && pk_columns.is_empty() { return LoweringPath::ZeroComputeSplice; }
    LoweringPath::VNodeCompaction
}

fn attach_op_column_expanded(
    batch: &RecordBatch,
    weights: Option<&[i32]>,
    zero_dropped: &mut u64,
) -> Result<Option<RecordBatch>, ConnectorError> {
    let rows = batch.num_rows();
    let (base_batch, ops): (RecordBatch, Vec<u8>) = match weights {
        None => (batch.clone(), vec![0u8; rows]),
        Some(ws) if ws.iter().all(|&w| w == 1 || w == -1) => {
            let ops = ws.iter().map(|&w| if w < 0 { 1u8 } else { 0u8 }).collect();
            (batch.clone(), ops)
        }
        Some(ws) => {
            let mut take_idx = Vec::with_capacity(rows);
            let mut ops = Vec::with_capacity(rows);
            for (r, &w) in ws.iter().enumerate() {
                if w == 0 {
                    *zero_dropped += 1;
                    continue;
                }
                let op = if w < 0 { 1u8 } else { 0u8 };
                let mag = i64::from(w).unsigned_abs() as usize;
                if mag > 1_048_576 {
                    return Err(ConnectorError::Protocol(format!("single-row |z_weight| {mag} exceeds expansion bound")));
                }
                for _ in 0..mag {
                    take_idx.push(r as u32);
                    ops.push(op);
                }
            }
            if take_idx.is_empty() {
                return Ok(None);
            }
            (take_record_batch(batch, &UInt32Array::from(take_idx))?, ops)
        }
    };
    let mut fields: Vec<Arc<Field>> = base_batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false)));
    let mut cols: Vec<ArrayRef> = base_batch.columns().to_vec();
    cols.push(Arc::new(UInt8Array::from(ops)));
    Ok(Some(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?))
}

pub fn lower_epoch_batches(
    batches: &[DeltaBatch],
    pk_columns: &[String],
    write_mode: &WriteMode,
    sink_caps: SinkCapabilities,
) -> Result<LoweredEpochOutput, ConnectorError> {
    let pairs: Vec<(&DeltaBatch, Option<&[u8]>)> = batches.iter().map(|b| (b, None)).collect();
    lower_epoch_batches_with_kinds(&pairs, pk_columns, write_mode, sink_caps)
}

type CleanLoweringPart = (RecordBatch, Option<Vec<i32>>, Vec<Option<u8>>);

pub fn lower_epoch_batches_with_kinds(
    batches: &[(&DeltaBatch, Option<&[u8]>)],
    pk_columns: &[String],
    write_mode: &WriteMode,
    sink_caps: SinkCapabilities,
) -> Result<LoweredEpochOutput, ConnectorError> {
    let mut clean_parts: Vec<CleanLoweringPart> = Vec::with_capacity(batches.len());
    let mut dlq_bypassed = 0u64;
    let mut all_unit_positive = true;

    for &(qb, kinds_opt) in batches {
        let (valid, valid_weights, dlq) =
            split_valid_and_dlq_with_weights(&qb.payload, qb.dlq_mask.as_ref(), qb.z_weights.as_ref())?;
        if let Some(ref d) = dlq {
            dlq_bypassed += d.num_rows() as u64;
        }
        if valid.num_rows() > 0 {
            let key_only_flag = (qb.envelope.flags & frame_flags::KEY_ONLY_DELETES) != 0;
            let mut vkinds = Vec::with_capacity(valid.num_rows());
            for r in 0..qb.num_rows() {
                if qb.is_row_valid(r) {
                    let k = kinds_opt.and_then(|ks| ks.get(r).copied()).or_else(|| {
                        (key_only_flag && qb.z_weight(r) < 0).then_some(RowKind::Delete as u8)
                    });
                    vkinds.push(k);
                }
            }
            let ws = valid_weights.map(|sb| {
                if sb.iter().any(|&w| w != 1) { all_unit_positive = false; }
                sb.to_vec()
            });
            clean_parts.push((valid, ws, vkinds));
        }
    }

    let mut out = LoweredEpochOutput::default();
    out.ledger.dlq_bypassed_rows = dlq_bypassed;
    if clean_parts.is_empty() {
        return Ok(out);
    }

    let path = select_lowering_path(write_mode, pk_columns, sink_caps, all_unit_positive);
    out.path = Some(path);

    match path {
        LoweringPath::ZeroComputeSplice => {
            for (b, _, _) in clean_parts {
                let n = b.num_rows() as u64;
                out.ledger.logical_in_rows += n;
                out.ledger.physical_append_rows += n;
                out.append_batches.push(b);
            }
        }
        LoweringPath::OrderedOpStream => {
            for (b, ws, _) in clean_parts {
                if let Some(op_batch) =
                    attach_op_column_expanded(&b, ws.as_deref(), &mut out.ledger.zero_weight_dropped_rows)?
                {
                    let n = op_batch.num_rows() as u64;
                    out.ledger.logical_in_rows += n;
                    out.ledger.ordered_stream_rows += n;
                    out.ordered_op_batches.push(op_batch);
                }
            }
        }
        LoweringPath::VNodeCompaction => {
            let schema: SchemaRef = clean_parts[0].0.schema();
            let raw_batches: Vec<RecordBatch> = clean_parts.iter().map(|(b, _, _)| b.clone()).collect();
            let combined = concat_batches(&schema, &raw_batches)?;
            let mut all_weights = Vec::with_capacity(combined.num_rows());
            let mut all_kinds = Vec::with_capacity(combined.num_rows());
            for (b, ws, ks) in &clean_parts {
                match ws {
                    Some(v) => all_weights.extend_from_slice(v),
                    None => all_weights.extend(std::iter::repeat_n(1i32, b.num_rows())),
                }
                all_kinds.extend_from_slice(ks);
            }
            if pk_columns.is_empty() {
                compact_keyless_multiset(&combined, &all_weights, &mut out)?;
            } else {
                compact_keyed_pk(&combined, &all_weights, &all_kinds, pk_columns, &mut out)?;
            }
        }
    }
    Ok(out)
}

struct RowVariantEntry {
    net_weight: i64,
    latest_idx: u32,
    latest_seq: usize,
}

struct PkBucket {
    variants: BTreeMap<Vec<u8>, RowVariantEntry>,
    last_neg_idx: Option<u32>,
    tombstone_delete_idx: Option<u32>,
    abs_in: u64,
}

fn compact_keyed_pk(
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
    let non_pk_indices: Vec<usize> = (0..schema.fields().len()).filter(|i| !pk_indices.contains(i)).collect();
    let full_sort: Vec<SortField> = schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let pk_rows = RowConverter::new(pk_sort)?.convert_columns(&pk_cols)?;
    let full_rows = RowConverter::new(full_sort)?.convert_columns(combined.columns())?;

    let mut buckets: BTreeMap<Vec<u8>, PkBucket> = BTreeMap::new();
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 {
            out.ledger.zero_weight_dropped_rows += 1;
            continue;
        }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        if pk_cols.iter().any(|c| c.is_null(r)) {
            out.ledger.cancelled_rows += mag;
            continue;
        }
        let b = buckets.entry(pk_rows.row(r).as_ref().to_vec()).or_insert_with(|| PkBucket {
            variants: BTreeMap::new(), last_neg_idx: None, tombstone_delete_idx: None, abs_in: 0,
        });
        b.abs_in += mag;
        let rk = kinds.get(r).copied().flatten();
        if w < 0
            && rk == Some(RowKind::UpdateBefore as u8)
            && !non_pk_indices.is_empty()
            && non_pk_indices.iter().all(|&i| combined.column(i).is_null(r))
            && r + 1 < weights.len()
            && weights[r + 1] > 0
            && pk_rows.row(r) == pk_rows.row(r + 1)
        {
            continue;
        }
        let full_key = full_rows.row(r).as_ref().to_vec();
        let is_key_only_tombstone = w < 0
            && (rk == Some(RowKind::Delete as u8)
                || (rk.is_none()
                    && !non_pk_indices.is_empty()
                    && non_pk_indices.iter().all(|&i| combined.column(i).is_null(r))
                    && b.variants.get(&full_key).is_none_or(|v| v.net_weight <= 0)));
        if is_key_only_tombstone {
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            for v in b.variants.values_mut() { if v.net_weight > 0 { v.net_weight = 0; } }
            continue;
        }
        if w < 0 {
            b.last_neg_idx = Some(r as u32);
        } else {
            b.tombstone_delete_idx = None;
        }
        let var = b
            .variants
            .entry(full_key)
            .or_insert(RowVariantEntry { net_weight: 0, latest_idx: r as u32, latest_seq: r });
        var.net_weight += i64::from(w);
        if w > 0 {
            var.latest_idx = r as u32;
            var.latest_seq = r;
        }
    }

    let mut upsert_idx = Vec::new();
    let mut delete_idx = Vec::new();
    for (_pk, b) in buckets {
        let best_pos = b.variants.values().filter(|v| v.net_weight > 0).max_by_key(|v| v.latest_seq);
        let total_net: i64 = b.variants.values().map(|v| v.net_weight).sum();
        if let Some(winner) = best_pos {
            upsert_idx.push(winner.latest_idx);
            out.ledger.physical_upsert_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if let Some(tomb_idx) = b.tombstone_delete_idx {
            delete_idx.push(tomb_idx);
            out.ledger.physical_delete_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if total_net < 0 {
            if let Some(neg_idx) = b.last_neg_idx {
                delete_idx.push(neg_idx);
                out.ledger.physical_delete_rows += 1;
                out.ledger.cancelled_rows += b.abs_in - 1;
            } else {
                out.ledger.cancelled_rows += b.abs_in;
            }
        } else {
            out.ledger.cancelled_rows += b.abs_in;
        }
    }

    if !upsert_idx.is_empty() {
        out.upsert_batch = Some(take_record_batch(combined, &UInt32Array::from(upsert_idx))?);
    }
    if !delete_idx.is_empty() {
        let full_del = take_record_batch(combined, &UInt32Array::from(delete_idx))?;
        let key_arrays: Vec<ArrayRef> =
            pk_indices.iter().map(|&i| Arc::clone(full_del.column(i))).collect();
        out.delete_key_batch =
            Some(RecordBatch::try_new(Arc::new(Schema::new(pk_schema_fields)), key_arrays)?);
    }
    Ok(())
}

fn compact_keyless_multiset(
    combined: &RecordBatch,
    weights: &[i32],
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError> {
    let sort_fields: Vec<SortField> =
        combined.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let full_rows = RowConverter::new(sort_fields)?.convert_columns(combined.columns())?;

    let mut bag: BTreeMap<Vec<u8>, (i64, u32, u64)> = BTreeMap::new();
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 {
            out.ledger.zero_weight_dropped_rows += 1;
            continue;
        }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        let entry = bag.entry(full_rows.row(r).as_ref().to_vec()).or_insert((0, r as u32, 0));
        entry.0 += i64::from(w);
        entry.1 = r as u32;
        entry.2 += mag;
    }

    let mut append_idx = Vec::new();
    let mut del_exact_idx = Vec::new();
    for (_row_bytes, (net, sample_idx, abs_in)) in bag {
        let emitted = net.unsigned_abs();
        if emitted > 1_048_576 {
            return Err(ConnectorError::Protocol(format!("keyless multiset |net| {emitted} exceeds expansion bound")));
        }
        if net > 0 {
            append_idx.extend(std::iter::repeat_n(sample_idx, emitted as usize));
            out.ledger.physical_append_rows += emitted;
        } else if net < 0 {
            del_exact_idx.extend(std::iter::repeat_n(sample_idx, emitted as usize));
            out.ledger.physical_delete_rows += emitted;
        }
        out.ledger.cancelled_rows += abs_in - emitted;
    }
    if !append_idx.is_empty() {
        out.append_batches.push(take_record_batch(combined, &UInt32Array::from(append_idx))?);
    }
    if !del_exact_idx.is_empty() {
        out.delete_exact_batch = Some(take_record_batch(combined, &UInt32Array::from(del_exact_idx))?);
    }
    Ok(())
}
