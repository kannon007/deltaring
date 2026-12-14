//! `EventTimeWindowCartridge` — pure-SoA deterministic Tumbling & Sliding event-time windows.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and zero persistent
//! state on `self`. All window accumulators, watermarks, and key schemas live in `VNodeState`,
//! surviving crash recovery and guaranteeing bit-exact determinism across `batch=64` vs `16,384`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_core::{
    deterministic_hash64, frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqErrorCode,
    FrameEnvelope,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::{VNodePagedColumn, VNodeState};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_quant::window_acc::{
    assign_windows, build_window_output_batch, extremes_max, extremes_min, update_extremes_blob,
    FlushedWindow, WindowAggKind, WindowKind, MAX_SLIDING_PANES_PER_EVENT,
};
use crate::stdlib_sync::common::{
    build_dlq_mask, encode_key_rows, has_null_in_cols, parse_strict_config, resolve_column_indices,
};
use crate::stdlib_sync::row_codec::{decode_schema_json, encode_schema_json};

const MAX_OPEN_CACHE_ENTRIES: usize = 256;
const WIN_KEY_TAG: u8 = 0x03;
const SCALAR_WM: &str = "__wm";
const META_KEY_SCHEMA: &str = "__key_schema";
const COL_W_START: &str = "__win_start";
const COL_W_END: &str = "__win_end";
const COL_COUNT: &str = "__win_count";
const COL_SUM: &str = "__win_sum";
const COL_KEY_ROW: &str = "__win_key_row";
const COL_EXTREMES: &str = "__win_extremes";

/// Strict JSON configuration for `event_time_window` / `event_time_window_agg`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventTimeWindowConfig {
    pub key_columns: Vec<String>,
    pub timestamp_column: String,
    pub value_column: String,
    pub window_type: WindowKind,
    pub aggregations: Vec<WindowAggKind>,
    #[serde(default)]
    pub allowed_lateness: i64,
    #[serde(default)]
    pub max_open_window_ttl: Option<i64>,
}

struct CachedWindowState {
    tag: (u64, u64),
    key_schema: Option<SchemaRef>,
    open_set: BTreeSet<(i64, u32)>,
}

/// Pure-SoA deterministic event-time Tumbling & Sliding window aggregation cartridge.
pub struct EventTimeWindowCartridge {
    config: EventTimeWindowConfig,
    needs_extremes: bool,
    /// Identity-verified transient cache `(w_end, eid)` per `(vnode_id, slot_id)`; rebuilt on tag mismatch.
    open_cache: BTreeMap<(u16, u16), CachedWindowState>,
    last_envelope: Option<FrameEnvelope>,
    key_buf: Vec<u8>,
    ext_buf: Vec<u8>,
}

impl EventTimeWindowCartridge {
    /// Validates configuration and constructs an [`EventTimeWindowCartridge`].
    pub fn new(config: EventTimeWindowConfig) -> Result<Self, PlanError> {
        if config.key_columns.is_empty() {
            return Err(PlanError::ExprEval("event_time_window requires at least one key column".into()));
        }
        let mut seen_keys = BTreeSet::new();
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
        let mut seen_aggs = BTreeSet::new();
        for &agg in &config.aggregations {
            if !seen_aggs.insert(agg) {
                return Err(PlanError::ExprEval(format!("duplicate event_time_window aggregation '{agg:?}'")));
            }
        }
        if config.allowed_lateness < 0 || config.max_open_window_ttl.is_some_and(|t| t < 0) {
            return Err(PlanError::ExprEval("event_time_window allowed_lateness and max_open_window_ttl must be >= 0".into()));
        }
        let needs_extremes = WindowAggKind::needs_extremes(&config.aggregations);
        Ok(Self {
            config,
            needs_extremes,
            open_cache: BTreeMap::new(),
            last_envelope: None,
            key_buf: Vec::with_capacity(64),
            ext_buf: Vec::with_capacity(128),
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: EventTimeWindowConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn ensure_cached_state(
        &mut self, state: &VNodeState, pre_tag: (u64, u64), w_end_col: &VNodePagedColumn<i64>,
    ) -> Result<&mut CachedWindowState, CoreError> {
        let key = (state.vnode_id, state.slot_id);
        if !self.open_cache.get(&key).is_some_and(|c| c.tag == pre_tag) {
            let mut open_set = BTreeSet::new();
            if state.index.active_entities() > 0 {
                for eid in 0..state.index.high_water_mark() {
                    if state.index.is_occupied(eid) {
                        open_set.insert((w_end_col.get(eid), eid));
                    }
                }
            }
            let key_schema = state.get_meta_blob(META_KEY_SCHEMA).map(decode_schema_json).transpose()?;
            if !self.open_cache.contains_key(&key) {
                while self.open_cache.len() >= MAX_OPEN_CACHE_ENTRIES { self.open_cache.pop_first(); }
            }
            self.open_cache.insert(key, CachedWindowState { tag: pre_tag, key_schema, open_set });
        }
        Ok(self.open_cache.get_mut(&key).expect("open_cache entry"))
    }

    fn persist_key_schema(&self, state: &mut VNodeState, key_schema: &SchemaRef) -> Result<(), CoreError> {
        if state.get_meta_blob(META_KEY_SCHEMA).is_none() {
            state.set_meta_blob(META_KEY_SCHEMA, Arc::from(encode_schema_json(key_schema)?));
        }
        Ok(())
    }

    fn resolve_key_schema(&mut self, state: &VNodeState) -> Result<Option<SchemaRef>, CoreError> {
        let (key, cur_tag) = ((state.vnode_id, state.slot_id), state.state_tag());
        if let Some(s) = self.open_cache.get(&key).filter(|c| c.tag == cur_tag).and_then(|c| c.key_schema.as_ref()) {
            return Ok(Some(Arc::clone(s)));
        }
        let schema = state.get_meta_blob(META_KEY_SCHEMA).map(decode_schema_json).transpose()?;
        if let (Some(c), Some(s)) = (self.open_cache.get_mut(&key).filter(|c| c.tag == cur_tag), &schema) {
            c.key_schema = Some(Arc::clone(s));
        }
        Ok(schema)
    }

    fn flush_closed_windows(&mut self, state: &mut VNodeState, wm: i64) -> Result<Vec<FlushedWindow>, CoreError> {
        if wm == i64::MIN { return Ok(Vec::new()); }
        let pre_tag = state.state_tag();
        let prev = state.get_scalar_i64(SCALAR_WM).unwrap_or(i64::MIN);
        let effective_wm = prev.max(wm);
        if effective_wm != prev { state.set_scalar_i64(SCALAR_WM, effective_wm); }

        let (mut w_start_col, mut w_end_col) = (state.take_i64_col(COL_W_START), state.take_i64_col(COL_W_END));
        let (mut count_col, mut sum_col) = (state.take_i64_col(COL_COUNT), state.take_f64_col(COL_SUM));
        let mut key_row_col = state.take_blob_col(COL_KEY_ROW);
        let mut ext_col = self.needs_extremes.then(|| state.take_blob_col(COL_EXTREMES));

        let close_cutoff = effective_wm.saturating_sub(self.config.allowed_lateness);
        let ttl_cutoff = self.config.max_open_window_ttl.map(|t| effective_wm.saturating_sub(t));
        let max_cutoff = ttl_cutoff.map_or(close_cutoff, |t| close_cutoff.max(t));
        let open_set = &mut self.ensure_cached_state(state, pre_tag, &w_end_col)?.open_set;
        let to_close: Vec<(i64, u32)> = open_set.range(..=(max_cutoff, u32::MAX)).copied().collect();
        let mut flushed = Vec::with_capacity(to_close.len());

        for (w_end, eid) in to_close {
            open_set.remove(&(w_end, eid));
            let count = count_col.get(eid);
            let expired_silent = w_end > close_cutoff && ttl_cutoff.is_some_and(|tc| w_end <= tc);
            if count > 0 && !expired_silent {
                if let Some(kb) = key_row_col.get_bytes(eid) {
                    let ext_bytes = ext_col.as_ref().and_then(|c| c.get_bytes(eid));
                    flushed.push(FlushedWindow {
                        w_end, w_start: w_start_col.get(eid), key_bytes: kb.to_vec(), count,
                        sum: sum_col.get(eid), min_val: extremes_min(ext_bytes), max_val: extremes_max(ext_bytes),
                    });
                }
            }
            w_start_col.reset_slot(eid); w_end_col.reset_slot(eid);
            count_col.reset_slot(eid); sum_col.reset_slot(eid); key_row_col.reset_slot(eid);
            if let Some(ref mut ec) = ext_col { ec.reset_slot(eid); }
            state.index.retire_entity(eid);
        }

        state.put_i64_col(COL_W_START, w_start_col); state.put_i64_col(COL_W_END, w_end_col);
        state.put_i64_col(COL_COUNT, count_col); state.put_f64_col(COL_SUM, sum_col);
        state.put_blob_col(COL_KEY_ROW, key_row_col);
        if let Some(ec) = ext_col { state.put_blob_col(COL_EXTREMES, ec); }
        if let Some(c) = self.open_cache.get_mut(&(state.vnode_id, state.slot_id)) { c.tag = state.state_tag(); }

        flushed.sort_by(|a, b| (a.w_end, a.w_start, a.key_bytes.as_slice()).cmp(&(b.w_end, b.w_start, b.key_bytes.as_slice())));
        Ok(flushed)
    }
}

impl OperatorCartridge for EventTimeWindowCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "event_time_window",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let mut read: BTreeSet<String> = self.config.key_columns.iter().cloned().collect();
        read.insert(self.config.timestamp_column.clone());
        read.insert(self.config.value_column.clone());
        let mut write: BTreeSet<String> = self.config.key_columns.iter().cloned().collect();
        write.insert("window_start".to_string());
        write.insert("window_end".to_string());
        for &agg in &self.config.aggregations {
            write.insert(agg.output_field().name().clone());
        }
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        let mut cols = vec![
            "__win_start:I64".into(), "__win_end:I64".into(),
            "__win_count:I64".into(), "__win_sum:F64".into(), "__win_key_row:Blob".into(),
        ];
        if self.needs_extremes { cols.push("__win_extremes:Blob".into()); }
        let structural = format!("event_time_window|{:?}|{:?}|{}|{}", self.config.window_type, self.config.aggregations, self.config.timestamp_column, self.config.value_column);
        Some(OperatorStateSchema {
            slot_id: 0, operator_kind: "event_time_window".into(),
            key_columns: self.config.key_columns.clone(), state_columns: cols,
            config_compat_hash: deterministic_hash64(structural.as_bytes()),
        })
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let key_indices = resolve_column_indices(&src_schema, &self.config.key_columns)?;
        let key_schema = batch.payload.project(&key_indices)?.schema();
        self.persist_key_schema(state, &key_schema)?;
        self.last_envelope = Some(batch.envelope);

        let ts_arr = batch.col_i64_or_dlq(&self.config.timestamp_column)?;
        let val_arr = batch.col_f64_or_dlq(&self.config.value_column)?;
        let rows = batch.num_rows();
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;

        let mut dirty_rows: Vec<(Vec<u8>, DlqErrorCode)> = Vec::new();
        if rows > 0 {
            let encoded_keys = encode_key_rows(&batch.payload, &key_indices)?;
            let prev_wm = state.get_scalar_i64(SCALAR_WM).unwrap_or(i64::MIN);
            let pre_tag = state.state_tag();

            let (mut w_start_col, mut w_end_col) = (state.take_i64_col(COL_W_START), state.take_i64_col(COL_W_END));
            let (mut count_col, mut sum_col) = (state.take_i64_col(COL_COUNT), state.take_f64_col(COL_SUM));
            let mut key_row_col = state.take_blob_col(COL_KEY_ROW);
            let mut ext_col = self.needs_extremes.then(|| state.take_blob_col(COL_EXTREMES));
            let cache_key = (state.vnode_id, state.slot_id);
            let cached = self.ensure_cached_state(state, pre_tag, &w_end_col)?;
            cached.key_schema = Some(Arc::clone(&key_schema));

            for r in 0..rows {
                let kb = encoded_keys.row(r);
                let kb = kb.as_ref();
                if !batch.is_row_valid(r) {
                    let code = batch.dlq_entries.iter().find(|e| e.row_offset == r as u32)
                        .map_or(DlqErrorCode::MalformedPayload, |e| e.code);
                    dirty_rows.push((kb.to_vec(), code));
                    continue;
                }
                if has_null_in_cols(&batch.payload, &key_indices, r) {
                    dirty_rows.push((kb.to_vec(), DlqErrorCode::ConstraintViolation));
                    continue;
                }

                let (ts, val, w) = (ts_arr.value(r), val_arr.value(r), batch.z_weight(r));
                if w != 0 {
                    let w64 = i64::from(w);
                    for (w_start, w_end) in assign_windows(ts, self.config.window_type) {
                        if w_end.saturating_add(self.config.allowed_lateness) <= prev_wm {
                            continue;
                        }
                        self.key_buf.clear();
                        self.key_buf.push(WIN_KEY_TAG);
                        self.key_buf.extend_from_slice(&w_end.to_le_bytes());
                        self.key_buf.extend_from_slice(&w_start.to_le_bytes());
                        self.key_buf.extend_from_slice(kb);
                        let eid = state.index.resolve_bytes(&self.key_buf);
                        if key_row_col.get_bytes(eid).is_none() {
                            w_start_col.write(eid, w_start);
                            w_end_col.write(eid, w_end);
                            key_row_col.write_bytes(eid, kb);
                            self.open_cache.get_mut(&cache_key).expect("open_cache").open_set.insert((w_end, eid));
                        }
                        count_col.write(eid, count_col.get(eid) + w64);
                        sum_col.write(eid, sum_col.get(eid) + val * (w64 as f64));
                        if let Some(ref mut ec) = ext_col {
                            update_extremes_blob(ec.get_bytes(eid), val, w64, &mut self.ext_buf);
                            if self.ext_buf.is_empty() { ec.reset_slot(eid); } else { ec.write_bytes(eid, &self.ext_buf); }
                        }
                    }
                }
                ctx.filtered_rows += 1;
            }

            state.put_i64_col(COL_W_START, w_start_col); state.put_i64_col(COL_W_END, w_end_col);
            state.put_i64_col(COL_COUNT, count_col); state.put_f64_col(COL_SUM, sum_col);
            state.put_blob_col(COL_KEY_ROW, key_row_col);
            if let Some(ec) = ext_col { state.put_blob_col(COL_EXTREMES, ec); }
            if let Some(c) = self.open_cache.get_mut(&cache_key) { c.tag = state.state_tag(); }
        }

        let flushed = if is_final_slice { self.flush_closed_windows(state, ctx.watermark_ts)? } else { Vec::new() };
        ctx.synthesized_rows += flushed.len() as u64;
        let (payload, out_dlq, out_entries) =
            build_window_output_batch(&key_schema, &self.config.aggregations, flushed, dirty_rows)?;
        let mut out = DeltaBatch::try_new(batch.envelope, payload, build_dlq_mask(&out_dlq), None)?;
        out.dlq_entries = out_entries;
        Ok(out)
    }

    fn on_watermark(
        &mut self,
        ctx: &mut EvalContext,
        watermark_ts: i64,
        vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        let flushed = self.flush_closed_windows(state, watermark_ts)?;
        if flushed.is_empty() {
            return Ok(Vec::new());
        }
        let Some(key_schema) = self.resolve_key_schema(state)? else {
            return Ok(Vec::new());
        };
        let n = flushed.len();
        ctx.synthesized_rows += n as u64;
        let (payload, _, _) =
            build_window_output_batch(&key_schema, &self.config.aggregations, flushed, Vec::new())?;
        let base = self.last_envelope.unwrap_or_else(|| {
            FrameEnvelope::new_data(0, 0, vnode_id, 0, watermark_ts, 1, n as u32)
        });
        let env = FrameEnvelope::new_data(
            base.pipeline_id, base.table_id, vnode_id, ctx.epoch_id, watermark_ts, base.schema_ver, n as u32,
        );
        Ok(vec![DeltaBatch::try_new(env, payload, None, None)?])
    }
}
