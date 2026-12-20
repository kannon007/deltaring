//! Accumulators, Euclidean window assignment, and vectorized output batch builder
//! for pure-SoA `EventTimeWindowCartridge`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{deterministic_hash64, CoreError, DeltaBatch, DlqEntry, DlqErrorCode, FrameEnvelope};
use deltaring_ring::OperatorStateSchema;
use deltaring_state::{VNodeBlobColumn, VNodePagedColumn, VNodeState};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::stdlib_quant::event_time_window::EventTimeWindowConfig;
use crate::stdlib_quant::window_extremes::{
    ExtremesCols, COL_EXTREMES, COL_EXT_BLK, COL_EXT_FLAGS, COL_MAX, COL_MIN,
};
use crate::stdlib_sync::common::build_dlq_mask;
use crate::stdlib_sync::row_codec::{relax_dict_nullability, restore_decoded_column};

pub(crate) const MAX_SLIDING_PANES_PER_EVENT: i128 = 1024;
const SCALAR_PIPELINE_ID: &str = "__win_pipeline_id";
const SCALAR_TABLE_ID: &str = "__win_table_id";
const SCALAR_SCHEMA_VER: &str = "__win_schema_ver";

pub(crate) fn persist_window_envelope_meta(state: &mut VNodeState, env: &FrameEnvelope) {
    for (k, v) in [(SCALAR_PIPELINE_ID, env.pipeline_id), (SCALAR_TABLE_ID, env.table_id), (SCALAR_SCHEMA_VER, env.schema_ver)] {
        if state.get_scalar_i64(k) != Some(i64::from(v)) { state.set_scalar_i64(k, i64::from(v)); }
    }
}

pub(crate) fn validate_key_schema_compat(persisted: &Schema, incoming: &Schema) -> Result<(), CoreError> {
    let mismatch = persisted.fields().len() != incoming.fields().len()
        || persisted.fields().iter().zip(incoming.fields().iter())
            .any(|(prev, next)| prev.name() != next.name() || prev.data_type() != next.data_type());
    if mismatch {
        return Err(CoreError::SchemaConflict {
            reason: format!("event_time_window key schema changed: persisted {:?} vs incoming {:?}", persisted.fields(), incoming.fields()),
        });
    }
    Ok(())
}

pub(crate) fn read_window_envelope_meta(state: &VNodeState) -> (u32, u32, u32) {
    (
        state.get_scalar_i64(SCALAR_PIPELINE_ID).map_or(0, |v| v as u32),
        state.get_scalar_i64(SCALAR_TABLE_ID).map_or(0, |v| v as u32),
        state.get_scalar_i64(SCALAR_SCHEMA_VER).map_or(1, |v| v as u32),
    )
}

pub(crate) fn window_state_signature(
    cfg: &EventTimeWindowConfig,
    needs_extremes: bool,
) -> OperatorStateSchema {
    let mut cols = vec![
        "__win_start:I64".to_string(),
        "__win_end:I64".to_string(),
        "__win_count:I64".to_string(),
        "__win_sum:F64".to_string(),
        "__win_key_row:Blob".to_string(),
    ];
    if needs_extremes {
        cols.push(format!("{COL_MIN}:F64"));
        cols.push(format!("{COL_MAX}:F64"));
        cols.push(format!("{COL_EXT_FLAGS}:I64"));
        cols.push(format!("{COL_EXTREMES}:Blob"));
        cols.push(format!("{COL_EXT_BLK}:Blob"));
    }
    let structural = format!(
        "event_time_window_v2|{:?}|{:?}|{}|{}",
        cfg.window_type, cfg.aggregations, cfg.timestamp_column, cfg.value_column
    );
    OperatorStateSchema {
        slot_id: 0,
        operator_kind: "event_time_window".into(),
        key_columns: cfg.key_columns.clone(),
        state_columns: cols,
        config_compat_hash: deterministic_hash64(structural.as_bytes()),
    }
}

pub(crate) fn validate_window_config(config: &EventTimeWindowConfig) -> Result<(), PlanError> {
    if config.key_columns.is_empty() {
        return Err(PlanError::ExprEval("event_time_window requires at least one key column".into()));
    }
    let mut seen_keys = std::collections::BTreeSet::new();
    for col in &config.key_columns {
        if col.trim().is_empty() || !seen_keys.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!("invalid or duplicate event_time_window key column '{col}'")));
        }
    }
    if config.timestamp_column.trim().is_empty() || config.value_column.trim().is_empty() {
        return Err(PlanError::ExprEval("event_time_window timestamp_column and value_column must be non-empty".into()));
    }
    match config.window_type {
        WindowKind::Tumbling { size } if size <= 0 => {
            return Err(PlanError::ExprEval("tumbling window size must be > 0".into()));
        }
        WindowKind::Sliding { size, slide } => {
            if size <= 0 || slide <= 0 || slide > size {
                return Err(PlanError::ExprEval("sliding window requires size > 0, slide > 0, and slide <= size".into()));
            }
            let panes = (i128::from(size) + i128::from(slide) - 1) / i128::from(slide);
            if panes > MAX_SLIDING_PANES_PER_EVENT {
                return Err(PlanError::ExprEval(format!("sliding window pane fan-out {panes} exceeds cap {MAX_SLIDING_PANES_PER_EVENT}")));
            }
        }
        WindowKind::Tumbling { .. } => {}
    }
    if config.aggregations.is_empty() {
        return Err(PlanError::ExprEval("event_time_window requires at least one aggregation".into()));
    }
    let mut seen_aggs = std::collections::BTreeSet::new();
    for &agg in &config.aggregations {
        if !seen_aggs.insert(agg) {
            return Err(PlanError::ExprEval(format!("duplicate event_time_window aggregation '{agg:?}'")));
        }
    }
    if config.allowed_lateness < 0 || config.max_open_window_ttl.is_some_and(|t| t < 0) {
        return Err(PlanError::ExprEval("event_time_window allowed_lateness and max_open_window_ttl must be >= 0".into()));
    }
    Ok(())
}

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
    flushed: &[FlushedWindow],
    dirty_rows: &[(Vec<u8>, DlqErrorCode)],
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
        .map(|f| SortField::new(relax_dict_nullability(f.data_type())))
        .collect();
    let converter = RowConverter::new(sort_fields)?;
    let parser = converter.parser();
    let mut parsed_keys = Vec::with_capacity(total);

    for w in flushed {
        parsed_keys.push(parser.parse(&w.key_bytes));
        starts.push(w.w_start);
        ends.push(w.w_end);
        for (buf, &kind) in agg_bufs.iter_mut().zip(aggs) {
            buf.push_flushed(kind, w);
        }
        out_dlq.push(false);
    }
    for (kb, code) in dirty_rows {
        out_entries.push(DlqEntry { row_offset: parsed_keys.len() as u32, code: *code });
        parsed_keys.push(parser.parse(kb));
        starts.push(0);
        ends.push(0);
        for buf in &mut agg_bufs {
            buf.push_zero();
        }
        out_dlq.push(true);
    }

    let decoded_keys = converter.convert_rows(parsed_keys)?;
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(out_schema.fields().len());
    for (col, key_field) in decoded_keys.into_iter().zip(key_schema.fields()) {
        cols.push(restore_decoded_column(col, key_field)?);
    }
    cols.push(Arc::new(Int64Array::from(starts)));
    cols.push(Arc::new(Int64Array::from(ends)));
    for buf in agg_bufs {
        cols.push(buf.finish());
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(total));
    let payload = RecordBatch::try_new_with_options(out_schema, cols, &opts)?;
    Ok((payload, out_dlq, out_entries))
}

/// Collects and canonically sorts all closed windows ready for output without mutating state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_flushed_windows(
    to_close: &[(i64, u32)],
    close_cutoff: i64,
    ttl_cutoff: Option<i64>,
    w_start_col: &VNodePagedColumn<i64>,
    count_col: &VNodePagedColumn<i64>,
    sum_col: &VNodePagedColumn<f64>,
    key_row_col: &VNodeBlobColumn,
    ext_cols: Option<&ExtremesCols>,
) -> Vec<FlushedWindow> {
    let mut flushed = Vec::with_capacity(to_close.len());
    for &(w_end, eid) in to_close {
        let count = count_col.get(eid);
        let expired_silent = w_end > close_cutoff && ttl_cutoff.is_some_and(|tc| w_end <= tc);
        if count > 0 && !expired_silent {
            if let Some(kb) = key_row_col.get_bytes(eid) {
                let (min_val, max_val) = ext_cols.map_or((0.0, 0.0), |ec| ec.compute_min_max(eid));
                flushed.push(FlushedWindow {
                    w_end, w_start: w_start_col.get(eid), key_bytes: kb.to_vec(), count,
                    sum: sum_col.get(eid), min_val, max_val,
                });
            }
        }
    }
    flushed.sort_by(|a, b| (a.w_end, a.w_start, a.key_bytes.as_slice()).cmp(&(b.w_end, b.w_start, b.key_bytes.as_slice())));
    flushed
}

/// Builds and validates a complete window output `DeltaBatch` before retiring closed state slots.
pub(crate) fn build_window_delta_batch(
    key_schema: &SchemaRef,
    aggs: &[WindowAggKind],
    flushed: &[FlushedWindow],
    dirty_rows: &[(Vec<u8>, DlqErrorCode)],
    envelope: FrameEnvelope,
) -> Result<DeltaBatch, CoreError> {
    let (payload, out_dlq, out_entries) =
        build_window_output_batch(key_schema, aggs, flushed, dirty_rows)?;
    let mut out = DeltaBatch::try_new(envelope, payload, build_dlq_mask(&out_dlq), None)?;
    out.dlq_entries = out_entries;
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn check_panes_finite(
    state: &VNodeState,
    panes: &[(i64, i64)],
    allowed_lateness: i64,
    prev_wm: i64,
    kb: &[u8],
    w64: i64,
    delta_sum: f64,
    count_col: &VNodePagedColumn<i64>,
    sum_col: &VNodePagedColumn<f64>,
    key_buf: &mut Vec<u8>,
) -> Option<DlqErrorCode> {
    for &(w_start, w_end) in panes {
        if w_end.saturating_add(allowed_lateness) <= prev_wm {
            continue;
        }
        key_buf.clear();
        key_buf.push(0x03);
        key_buf.extend_from_slice(&w_end.to_le_bytes());
        key_buf.extend_from_slice(&w_start.to_le_bytes());
        key_buf.extend_from_slice(kb);
        if let Some(eid) = state.index.lookup_bytes(key_buf) {
            if count_col.get(eid).checked_add(w64).is_none() {
                return Some(DlqErrorCode::CastOrNumericOverflow);
            }
            if !(sum_col.get(eid) + delta_sum).is_finite() {
                return Some(DlqErrorCode::NonFiniteFloat);
            }
        }
    }
    None
}

pub(crate) fn assign_windows(ts: i64, kind: WindowKind) -> Vec<(i64, i64)> {
    match kind {
        WindowKind::Tumbling { size } => {
            let start = ts.div_euclid(size).saturating_mul(size);
            vec![(start, start.saturating_add(size))]
        }
        WindowKind::Sliding { size, slide } => {
            let (w, s, t) = (i128::from(size), i128::from(slide), i128::from(ts));
            let (lo, hi) = (i128::from(i64::MIN), i128::from(i64::MAX));
            let x = t - w + 1;
            let rem = x.rem_euclid(s);
            let first_start = x.div_euclid(s) * s + if rem == 0 { 0 } else { s };
            let last_start = t.div_euclid(s) * s;
            let mut out = Vec::new();
            let mut cur = first_start;
            while cur <= last_start {
                let w_start = cur.clamp(lo, hi) as i64;
                let w_end = (cur + w).clamp(lo, hi) as i64;
                out.push((w_start, w_end));
                cur += s;
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_assign_windows_clamps_near_i64_bounds_without_wraparound() {
        let near_max = assign_windows(i64::MAX - 5, WindowKind::Sliding { size: 100, slide: 50 });
        assert_eq!(near_max.len(), 2);
        for &(w_start, w_end) in &near_max {
            assert!(w_start < w_end, "inverted sliding window near i64::MAX: ({w_start}, {w_end})");
            assert_eq!(w_end, i64::MAX);
        }
        assert_ne!(near_max[0], near_max[1]);

        let at_max = assign_windows(i64::MAX, WindowKind::Sliding { size: 100, slide: 50 });
        assert_eq!(at_max.len(), 2);
        for &(w_start, w_end) in &at_max {
            assert!(w_start < w_end, "inverted sliding window at i64::MAX: ({w_start}, {w_end})");
            assert_eq!(w_end, i64::MAX);
        }

        let at_min = assign_windows(i64::MIN, WindowKind::Sliding { size: 100, slide: 50 });
        assert_eq!(at_min.len(), 2);
        for &(w_start, w_end) in &at_min {
            assert!(w_start < w_end, "inverted sliding window at i64::MIN: ({w_start}, {w_end})");
            assert_eq!(w_start, i64::MIN);
            assert!(w_end > i64::MIN);
        }
        assert_ne!(at_min[0], at_min[1]);
    }
}
