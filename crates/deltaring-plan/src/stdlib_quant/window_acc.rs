//! Accumulators, Euclidean window assignment, compact sorted `extremes` blobs, and vectorized
//! output batch builder for pure-SoA `EventTimeWindowCartridge`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CoreError, DlqEntry, DlqErrorCode};
use serde::{Deserialize, Serialize};

pub(crate) const MAX_SLIDING_PANES_PER_EVENT: i128 = 1024;
const EXTREME_ENTRY_BYTES: usize = 16;

/// Event-time window geometry (units match `timestamp_column` and `watermark_ts`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum WindowKind {
    Tumbling { size: i64 },
    Sliding { size: i64, slide: i64 },
}

/// Supported deterministic event-time window aggregations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum WindowAggKind {
    Sum,
    Count,
    Min,
    Max,
    Avg,
}

impl WindowAggKind {
    pub(crate) fn output_field(self) -> Field {
        match self {
            Self::Sum => Field::new("agg_sum", DataType::Float64, false),
            Self::Count => Field::new("agg_count", DataType::Int64, false),
            Self::Min => Field::new("agg_min", DataType::Float64, false),
            Self::Max => Field::new("agg_max", DataType::Float64, false),
            Self::Avg => Field::new("agg_avg", DataType::Float64, false),
        }
    }

    pub(crate) fn needs_extremes(aggs: &[Self]) -> bool {
        aggs.iter().any(|a| matches!(a, Self::Min | Self::Max))
    }
}

/// Materialized closed window record ready for canonical sorting and vectorized output decoding.
pub(crate) struct FlushedWindow {
    pub(crate) w_end: i64,
    pub(crate) w_start: i64,
    pub(crate) key_bytes: Vec<u8>,
    pub(crate) count: i64,
    pub(crate) sum: f64,
    pub(crate) min_val: f64,
    pub(crate) max_val: f64,
}

impl FlushedWindow {
    #[inline]
    fn avg_value(&self) -> f64 {
        if self.count > 0 { self.sum / (self.count as f64) } else { 0.0 }
    }
}

enum AggBuffer {
    Float(Vec<f64>),
    Int(Vec<i64>),
}

impl AggBuffer {
    fn new(kind: WindowAggKind, cap: usize) -> Self {
        match kind {
            WindowAggKind::Count => Self::Int(Vec::with_capacity(cap)),
            _ => Self::Float(Vec::with_capacity(cap)),
        }
    }

    fn push_flushed(&mut self, kind: WindowAggKind, w: &FlushedWindow) {
        match (self, kind) {
            (Self::Int(v), WindowAggKind::Count) => v.push(w.count),
            (Self::Float(v), WindowAggKind::Sum) => v.push(w.sum),
            (Self::Float(v), WindowAggKind::Min) => v.push(w.min_val),
            (Self::Float(v), WindowAggKind::Max) => v.push(w.max_val),
            (Self::Float(v), WindowAggKind::Avg) => v.push(w.avg_value()),
            _ => unreachable!("buffer variant matches agg kind"),
        }
    }

    fn push_zero(&mut self) {
        match self {
            Self::Int(v) => v.push(0),
            Self::Float(v) => v.push(0.0),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Int(v) => Arc::new(Int64Array::from(v)),
            Self::Float(v) => Arc::new(Float64Array::from(v)),
        }
    }
}

pub(crate) fn build_window_output_schema(key_schema: &Schema, aggs: &[WindowAggKind]) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = key_schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("window_start", DataType::Int64, false)));
    fields.push(Arc::new(Field::new("window_end", DataType::Int64, false)));
    for &agg in aggs {
        fields.push(Arc::new(agg.output_field()));
    }
    Arc::new(Schema::new(fields))
}

/// Decodes all flushed window keys and dirty row keys in one vectorized `RowConverter` pass.
pub(crate) fn build_window_output_batch(
    key_schema: &SchemaRef,
    aggs: &[WindowAggKind],
    flushed: Vec<FlushedWindow>,
    dirty_rows: Vec<(Vec<u8>, DlqErrorCode)>,
) -> Result<(RecordBatch, Vec<bool>, Vec<DlqEntry>), CoreError> {
    let total = flushed.len() + dirty_rows.len();
    let out_schema = build_window_output_schema(key_schema, aggs);
    if total == 0 {
        return Ok((RecordBatch::new_empty(out_schema), Vec::new(), Vec::new()));
    }

    let (mut starts, mut ends) = (Vec::with_capacity(total), Vec::with_capacity(total));
    let mut agg_bufs: Vec<AggBuffer> = aggs.iter().map(|&k| AggBuffer::new(k, total)).collect();
    let mut out_dlq = Vec::with_capacity(total);
    let mut out_entries = Vec::with_capacity(dirty_rows.len());

    let sort_fields: Vec<SortField> = key_schema
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)?;
    let parser = converter.parser();
    let mut parsed_keys = Vec::with_capacity(total);

    for w in &flushed {
        parsed_keys.push(parser.parse(&w.key_bytes));
        starts.push(w.w_start);
        ends.push(w.w_end);
        for (buf, &kind) in agg_bufs.iter_mut().zip(aggs) {
            buf.push_flushed(kind, w);
        }
        out_dlq.push(false);
    }
    for (kb, code) in &dirty_rows {
        out_entries.push(DlqEntry { row_offset: parsed_keys.len() as u32, code: *code });
        parsed_keys.push(parser.parse(kb));
        starts.push(0);
        ends.push(0);
        for buf in &mut agg_bufs {
            buf.push_zero();
        }
        out_dlq.push(true);
    }

    let mut cols: Vec<ArrayRef> = converter.convert_rows(parsed_keys)?;
    cols.push(Arc::new(Int64Array::from(starts)));
    cols.push(Arc::new(Int64Array::from(ends)));
    for buf in agg_bufs {
        cols.push(buf.finish());
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(total));
    let payload = RecordBatch::try_new_with_options(out_schema, cols, &opts)?;
    Ok((payload, out_dlq, out_entries))
}

/// Updates a compact sorted `(ordered_u64 LE, count_i64 LE)` 16B-entry blob with `(value, z_weight)`.
pub(crate) fn update_extremes_blob(existing: Option<&[u8]>, value: f64, z_weight: i64, out: &mut Vec<u8>) {
    out.clear();
    if let Some(src) = existing {
        out.extend_from_slice(src);
    }
    if z_weight == 0 {
        return;
    }
    let ord = f64_to_ordered_u64(value);
    let n = out.len() / EXTREME_ENTRY_BYTES;
    let (mut lo, mut hi) = (0usize, n);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if read_ord(out, mid) < ord { lo = mid + 1; } else { hi = mid; }
    }
    if lo < n && read_ord(out, lo) == ord {
        let off = lo * EXTREME_ENTRY_BYTES;
        let next = i64::from_le_bytes(out[off + 8..off + 16].try_into().expect("8B")) + z_weight;
        if next == 0 {
            out.drain(off..off + EXTREME_ENTRY_BYTES);
        } else {
            out[off + 8..off + 16].copy_from_slice(&next.to_le_bytes());
        }
    } else {
        let mut entry = [0u8; EXTREME_ENTRY_BYTES];
        entry[..8].copy_from_slice(&ord.to_le_bytes());
        entry[8..16].copy_from_slice(&z_weight.to_le_bytes());
        let off = lo * EXTREME_ENTRY_BYTES;
        out.splice(off..off, entry);
    }
}

#[inline]
pub(crate) fn extremes_min(blob: Option<&[u8]>) -> f64 {
    let Some(b) = blob else { return 0.0; };
    let n = b.len() / EXTREME_ENTRY_BYTES;
    for i in 0..n {
        if read_weight(b, i) > 0 {
            return ordered_u64_to_f64(read_ord(b, i));
        }
    }
    0.0
}

#[inline]
pub(crate) fn extremes_max(blob: Option<&[u8]>) -> f64 {
    let Some(b) = blob else { return 0.0; };
    let n = b.len() / EXTREME_ENTRY_BYTES;
    for i in (0..n).rev() {
        if read_weight(b, i) > 0 {
            return ordered_u64_to_f64(read_ord(b, i));
        }
    }
    0.0
}

#[inline]
fn read_ord(buf: &[u8], idx: usize) -> u64 {
    let off = idx * EXTREME_ENTRY_BYTES;
    u64::from_le_bytes(buf[off..off + 8].try_into().expect("8B"))
}

#[inline]
fn read_weight(buf: &[u8], idx: usize) -> i64 {
    let off = idx * EXTREME_ENTRY_BYTES;
    i64::from_le_bytes(buf[off + 8..off + 16].try_into().expect("8B"))
}

pub(crate) fn assign_windows(ts: i64, kind: WindowKind) -> Vec<(i64, i64)> {
    match kind {
        WindowKind::Tumbling { size } => {
            let start = ts.div_euclid(size).saturating_mul(size);
            vec![(start, start.saturating_add(size))]
        }
        WindowKind::Sliding { size, slide } => {
            let (w, s, t) = (i128::from(size), i128::from(slide), i128::from(ts));
            let x = t - w + 1;
            let rem = x.rem_euclid(s);
            let first_start = x.div_euclid(s) * s + if rem == 0 { 0 } else { s };
            let last_start = t.div_euclid(s) * s;
            let mut out = Vec::new();
            let mut cur = first_start;
            while cur <= last_start {
                out.push((cur as i64, (cur + w) as i64));
                cur += s;
            }
            out
        }
    }
}

#[inline]
fn f64_to_ordered_u64(v: f64) -> u64 {
    let bits = if v == 0.0 { 0.0f64.to_bits() } else { v.to_bits() };
    if (bits >> 63) != 0 { !bits } else { bits ^ (1u64 << 63) }
}

#[inline]
fn ordered_u64_to_f64(ord: u64) -> f64 {
    let bits = if (ord >> 63) != 0 { ord ^ (1u64 << 63) } else { !ord };
    f64::from_bits(bits)
}
