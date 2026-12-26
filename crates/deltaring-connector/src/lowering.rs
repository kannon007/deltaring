//! Three-Path Progressive Sink Lowering Engine (`deltaring-connector::lowering`).
//!
//! 1. [`LoweringPath::ZeroComputeSplice`]: pure append/overwrite with all-`+1` weights slices straight out.
//! 2. [`LoweringPath::OrderedOpStream`]: sinks with `accepts_ordered_op_stream` receive Arrow batches
//!    with `__op` (`0=Upsert, 1=Delete`), filtering `w == 0` and expanding `|w| > 1` with zero PK HashMap.
//! 3. [`LoweringPath::VNodeCompaction`]: delegates to `lowering_compact` (`hashbrown::HashMap<&[u8], ...>`
//!    + inline single-variant fast path + deterministic sorted emission).

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_core::{frame_flags, split_valid_and_dlq_with_weights, DeltaBatch};

use crate::lowering_compact::{compact_keyed_pk, compact_keyless_multiset};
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
    write_mode: &WriteMode,
    pk_columns: &[String],
    sink_caps: SinkCapabilities,
    all_unit_positive: bool,
    has_negative_weight: bool,
    is_causally_ordered: bool,
) -> Result<LoweringPath, ConnectorError> {
    match write_mode {
        WriteMode::Append | WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) => {
            if !has_negative_weight {
                return Ok(LoweringPath::ZeroComputeSplice);
            }
            if sink_caps.accepts_ordered_op_stream && is_causally_ordered {
                return Ok(LoweringPath::OrderedOpStream);
            }
            if matches!(write_mode, WriteMode::Append)
                && pk_columns.is_empty()
                && sink_caps.supports_exact_keyless_delete
            {
                return Ok(LoweringPath::VNodeCompaction);
            }
            Err(ConnectorError::PreflightRejected(format!(
                "write_mode {write_mode:?} received negative Z-set retractions, but sink cannot \
                 safely apply them (accepts_ordered_op_stream={}, is_causally_ordered={}, \
                 supports_exact_keyless_delete={})",
                sink_caps.accepts_ordered_op_stream,
                is_causally_ordered,
                sink_caps.supports_exact_keyless_delete,
            )))
        }
        WriteMode::Upsert => {
            if sink_caps.accepts_ordered_op_stream && !pk_columns.is_empty() && is_causally_ordered {
                return Ok(LoweringPath::OrderedOpStream);
            }
            if all_unit_positive && pk_columns.is_empty() {
                return Ok(LoweringPath::ZeroComputeSplice);
            }
            Ok(LoweringPath::VNodeCompaction)
        }
    }
}

fn expand_non_negative_batch(
    batch: &RecordBatch,
    weights: &[i32],
    zero_dropped: &mut u64,
) -> Result<Option<RecordBatch>, ConnectorError> {
    let mut take_idx = Vec::with_capacity(batch.num_rows());
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 {
            *zero_dropped += 1;
            continue;
        }
        let mag = usize::try_from(w)
            .map_err(|_| ConnectorError::Protocol(format!("unexpected negative weight {w} in ZeroComputeSplice")))?;
        if mag > 1_048_576 {
            return Err(ConnectorError::Protocol(format!(
                "single-row |z_weight| {mag} exceeds expansion bound"
            )));
        }
        for _ in 0..mag {
            take_idx.push(r as u32);
        }
    }
    if take_idx.is_empty() {
        return Ok(None);
    }
    Ok(Some(take_record_batch(batch, &UInt32Array::from(take_idx))?))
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
    let mut has_negative_weight = false;
    let mut is_causally_ordered = true;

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
            let mut batch_unit_pos = true;
            let ws = valid_weights.map(|sb| {
                for &w in sb.iter() {
                    if w != 1 {
                        all_unit_positive = false;
                        batch_unit_pos = false;
                    }
                    if w < 0 {
                        has_negative_weight = true;
                    }
                }
                sb.to_vec()
            });
            let has_explicit_kinds = kinds_opt.is_some_and(|ks| ks.len() >= qb.num_rows());
            if !has_explicit_kinds && !batch_unit_pos {
                is_causally_ordered = false;
            }
            clean_parts.push((valid, ws, vkinds));
        }
    }

    let mut out = LoweredEpochOutput::default();
    out.ledger.dlq_bypassed_rows = dlq_bypassed;
    if clean_parts.is_empty() {
        return Ok(out);
    }

    let path = select_lowering_path(
        write_mode,
        pk_columns,
        sink_caps,
        all_unit_positive,
        has_negative_weight,
        is_causally_ordered,
    )?;
    out.path = Some(path);

    match path {
        LoweringPath::ZeroComputeSplice => {
            for (b, ws, _) in clean_parts {
                let expanded_opt = match ws.as_deref() {
                    None => Some(b),
                    Some(weights) if weights.iter().all(|&w| w == 1) => Some(b),
                    Some(weights) => expand_non_negative_batch(
                        &b,
                        weights,
                        &mut out.ledger.zero_weight_dropped_rows,
                    )?,
                };
                if let Some(out_b) = expanded_opt {
                    let n = out_b.num_rows() as u64;
                    out.ledger.logical_in_rows += n;
                    out.ledger.physical_append_rows += n;
                    out.append_batches.push(out_b);
                }
            }
        }
        LoweringPath::OrderedOpStream => {
            let mut op_parts: Vec<RecordBatch> = Vec::with_capacity(clean_parts.len());
            for (b, ws, _) in clean_parts {
                if let Some(op_batch) =
                    attach_op_column_expanded(&b, ws.as_deref(), &mut out.ledger.zero_weight_dropped_rows)?
                {
                    let n = op_batch.num_rows() as u64;
                    out.ledger.logical_in_rows += n;
                    out.ledger.ordered_stream_rows += n;
                    op_parts.push(op_batch);
                }
            }
            if op_parts.len() > 1 && op_parts.windows(2).all(|w| w[0].schema() == w[1].schema()) {
                let sc = op_parts[0].schema();
                out.ordered_op_batches.push(concat_batches(&sc, &op_parts)?);
            } else {
                out.ordered_op_batches.extend(op_parts);
            }
        }
        LoweringPath::VNodeCompaction => {
            let combined = if clean_parts.len() == 1 {
                clean_parts[0].0.clone()
            } else {
                let schema: SchemaRef = clean_parts[0].0.schema();
                let raw_batches: Vec<RecordBatch> = clean_parts.iter().map(|(b, _, _)| b.clone()).collect();
                concat_batches(&schema, &raw_batches)?
            };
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
