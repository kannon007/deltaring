//! `EventTimeWindowCartridge` — pure-SoA deterministic Tumbling & Sliding event-time windows.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and zero persistent
//! state on `self`. All window accumulators, watermarks, envelope IDs, and key schemas live in
//! `VNodeState`, surviving crash recovery and guaranteeing bit-exact `batch=64 == 16,384` parity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::{VNodeBlobColumn, VNodePagedColumn, VNodeState};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_quant::window_acc::{
    assign_windows_iter, build_window_delta_batch, collect_flushed_windows,
    persist_window_envelope_meta, read_window_envelope_meta, validate_key_schema_compat,
    validate_window_config, window_state_signature, WindowAggKind, WindowKind,
};
use crate::stdlib_quant::window_extremes::WindowCols;
use crate::stdlib_sync::common::{
    has_null_in_cols, parse_strict_config, prepare_null_masks, resolve_column_indices,
    DlqCodeLookup,
};
use crate::stdlib_sync::row_cache::CachedRowConverter;
use crate::stdlib_sync::row_codec::{decode_schema_json, encode_schema_json};

const MAX_OPEN_CACHE_ENTRIES: usize = 256;
const WIN_KEY_TAG: u8 = 0x03;
const SCALAR_WM: &str = "__wm";
const META_KEY_SCHEMA: &str = "__key_schema";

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
    key_conv: CachedRowConverter,
    key_buf: Vec<u8>,
    ext_buf: Vec<u8>,
    pane_eids_scratch: Vec<(i64, i64, Option<u32>)>,
}

impl EventTimeWindowCartridge {
    /// Validates configuration and constructs an [`EventTimeWindowCartridge`].
    pub fn new(config: EventTimeWindowConfig) -> Result<Self, PlanError> {
        validate_window_config(&config)?;
        let needs_extremes = WindowAggKind::needs_extremes(&config.aggregations);
        Ok(Self {
            config,
            needs_extremes,
            open_cache: BTreeMap::new(),
            key_conv: CachedRowConverter::default(),
            key_buf: Vec::with_capacity(64),
            ext_buf: Vec::with_capacity(256),
            pane_eids_scratch: Vec::with_capacity(16),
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
        &mut self,
        state: &VNodeState,
        pre_tag: (u64, u64),
        w_end_col: &VNodePagedColumn<i64>,
        key_row_col: &VNodeBlobColumn,
    ) -> Result<&mut CachedWindowState, CoreError> {
        let key = (state.vnode_id, state.slot_id);
        if !self.open_cache.get(&key).is_some_and(|c| c.tag == pre_tag) {
            let mut open_set = BTreeSet::new();
            if state.index.active_entities() > 0 {
                for eid in 0..state.index.high_water_mark() {
                    if state.index.is_occupied(eid) && key_row_col.get_bytes(eid).is_some() {
                        open_set.insert((w_end_col.get(eid), eid));
                    }
                }
            }
            let key_schema = state.get_meta_blob(META_KEY_SCHEMA).map(decode_schema_json).transpose()?;
            if !self.open_cache.contains_key(&key) {
                while self.open_cache.len() >= MAX_OPEN_CACHE_ENTRIES {
                    self.open_cache.pop_first();
                }
            }
            self.open_cache.insert(key, CachedWindowState { tag: pre_tag, key_schema, open_set });
        }
        Ok(self.open_cache.get_mut(&key).expect("open_cache entry"))
    }

    fn validate_or_persist_key_schema(&self, state: &mut VNodeState, key_schema: &SchemaRef) -> Result<(), CoreError> {
        let cached = self.open_cache.get(&(state.vnode_id, state.slot_id))
            .filter(|c| c.tag == state.state_tag()).and_then(|c| c.key_schema.as_ref());
        if let Some(prev) = cached {
            return validate_key_schema_compat(prev, key_schema);
        }
        if let Some(raw) = state.get_meta_blob(META_KEY_SCHEMA) {
            return validate_key_schema_compat(decode_schema_json(raw)?.as_ref(), key_schema);
        }
        state.set_meta_blob(META_KEY_SCHEMA, Arc::from(encode_schema_json(key_schema)?));
        Ok(())
    }

    #[inline]
    fn build_window_key(buf: &mut Vec<u8>, w_end: i64, w_start: i64, kb: &[u8]) {
        buf.clear();
        buf.push(WIN_KEY_TAG);
        buf.extend_from_slice(&w_end.to_le_bytes());
        buf.extend_from_slice(&w_start.to_le_bytes());
        buf.extend_from_slice(kb);
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_pane_update(
        &mut self, state: &mut VNodeState, cols: &mut WindowCols, cache_key: (u16, u16),
        w_start: i64, w_end: i64, kb: &[u8], opt_eid: Option<u32>, key_built: bool,
        val: f64, w64: i64, delta_sum: f64, batch_ext: &mut BTreeMap<u32, Vec<(u64, i64)>>,
    ) {
        let eid = match opt_eid {
            Some(e) => e,
            None => {
                if !key_built { Self::build_window_key(&mut self.key_buf, w_end, w_start, kb); }
                let e = state.index.resolve_bytes(&self.key_buf);
                if cols.key_row_col.get_bytes(e).is_none() {
                    cols.w_start_col.write(e, w_start);
                    cols.w_end_col.write(e, w_end);
                    cols.key_row_col.write_bytes(e, kb);
                    self.open_cache.get_mut(&cache_key).expect("open_cache").open_set.insert((w_end, e));
                }
                e
            }
        };
        let (next_count, next_sum) = (cols.count_col.get(eid) + w64, cols.sum_col.get(eid) + delta_sum);
        cols.count_col.write(eid, next_count);
        cols.sum_col.write(eid, next_sum);
        if let Some(ref mut ec) = cols.ext_cols { ec.record_row(eid, val, w64, batch_ext); }
        if w64 < 0 && next_count == 0 && next_sum == 0.0
            && cols.ext_cols.as_ref().is_none_or(|ec| ec.is_window_empty(eid, batch_ext.get(&eid).map(Vec::as_slice)))
        {
            batch_ext.remove(&eid);
            self.open_cache.get_mut(&cache_key).expect("open_cache").open_set.remove(&(w_end, eid));
            cols.reset_and_retire(state, eid);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_closed_with_cols(
        &mut self, state: &mut VNodeState, cols: &mut WindowCols, cache_key: (u16, u16),
        wm: i64, key_schema: Option<&SchemaRef>, dirty_rows: &[(Vec<u8>, DlqErrorCode)],
        envelope_for: impl FnOnce(usize) -> FrameEnvelope,
    ) -> Result<(Option<DeltaBatch>, usize), CoreError> {
        let prev = state.get_scalar_i64(SCALAR_WM).unwrap_or(i64::MIN);
        let effective_wm = prev.max(wm);
        let close_cutoff = effective_wm.saturating_sub(self.config.allowed_lateness);
        let ttl_cutoff = self.config.max_open_window_ttl.map(|t| effective_wm.saturating_sub(t));
        let max_cutoff = ttl_cutoff.map_or(close_cutoff, |t| close_cutoff.max(t));
        let (to_close, cached_schema) = {
            let cached = self.open_cache.get(&cache_key).expect("open_cache");
            (cached.open_set.range(..=(max_cutoff, u32::MAX)).copied().collect::<Vec<_>>(), cached.key_schema.clone())
        };
        let flushed = collect_flushed_windows(
            &to_close, close_cutoff, ttl_cutoff,
            &cols.w_start_col, &cols.count_col, &cols.sum_col, &cols.key_row_col, cols.ext_cols.as_ref(),
        );
        let effective_schema = key_schema.cloned().or(cached_schema);
        let built = if key_schema.is_some() || (!flushed.is_empty() && effective_schema.is_some()) {
            let ks = effective_schema.as_ref().expect("effective_schema checked");
            Some(build_window_delta_batch(ks, &self.config.aggregations, &flushed, dirty_rows, envelope_for(flushed.len()))?)
        } else { None };
        let open_set = &mut self.open_cache.get_mut(&cache_key).expect("open_cache").open_set;
        for (w_end, eid) in to_close { open_set.remove(&(w_end, eid)); cols.reset_and_retire(state, eid); }
        if effective_wm != prev { state.set_scalar_i64(SCALAR_WM, effective_wm); }
        Ok((built, flushed.len()))
    }
}

#[inline]
fn check_slot_finite(cols: &WindowCols, eid: u32, w64: i64, delta_sum: f64) -> Option<DlqErrorCode> {
    if cols.count_col.get(eid).checked_add(w64).is_none() { return Some(DlqErrorCode::CastOrNumericOverflow); }
    if !(cols.sum_col.get(eid) + delta_sum).is_finite() { return Some(DlqErrorCode::NonFiniteFloat); }
    None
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
        Some(window_state_signature(&self.config, self.needs_extremes))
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
        self.validate_or_persist_key_schema(state, &key_schema)?;
        persist_window_envelope_meta(state, &batch.envelope);

        let ts_arr = batch.col_i64_or_dlq(&self.config.timestamp_column)?;
        let val_arr = batch.col_f64_or_dlq(&self.config.value_column)?;
        let rows = batch.num_rows();
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;
        let will_flush = is_final_slice && ctx.watermark_ts != i64::MIN;
        if rows == 0 && !will_flush {
            return build_window_delta_batch(&key_schema, &self.config.aggregations, &[], &[], batch.envelope);
        }

        let prev_wm = state.get_scalar_i64(SCALAR_WM).unwrap_or(i64::MIN);
        let pre_tag = state.state_tag();
        let cache_key = (state.vnode_id, state.slot_id);
        let mut cols = WindowCols::take(state, self.needs_extremes);
        let mut dirty_rows: Vec<(Vec<u8>, DlqErrorCode)> = Vec::new();

        let res: Result<(Option<DeltaBatch>, usize), CoreError> = (|| {
            let _ = self.ensure_cached_state(state, pre_tag, &cols.w_end_col, &cols.key_row_col)?;
            if rows > 0 {
                let encoded_keys = self.key_conv.encode_cols(&batch.payload, &key_indices)?;
                let key_nulls = prepare_null_masks(&batch.payload, &key_indices);
                let mut dlq_lookup = DlqCodeLookup::new(&batch.dlq_entries);
                let mut batch_ext: BTreeMap<u32, Vec<(u64, i64)>> = BTreeMap::new();
                let lateness = self.config.allowed_lateness;

                for r in 0..rows {
                    let kb_row = encoded_keys.row(r);
                    let kb = kb_row.as_ref();
                    if !batch.is_row_valid(r) {
                        dirty_rows.push((kb.to_vec(), dlq_lookup.code_for(r)));
                        continue;
                    }
                    if has_null_in_cols(&key_nulls, r) {
                        dirty_rows.push((kb.to_vec(), DlqErrorCode::ConstraintViolation));
                        continue;
                    }
                    let (ts, val, w) = (ts_arr.value(r), val_arr.value(r), batch.z_weight(r));
                    if w != 0 {
                        let w64 = i64::from(w);
                        let delta_sum = val * (w64 as f64);
                        if !delta_sum.is_finite() {
                            dirty_rows.push((kb.to_vec(), DlqErrorCode::NonFiniteFloat));
                            continue;
                        }
                        if let WindowKind::Tumbling { size } = self.config.window_type {
                            let w_start = ts.div_euclid(size).saturating_mul(size);
                            let w_end = w_start.saturating_add(size);
                            if w_end.saturating_add(lateness) > prev_wm {
                                Self::build_window_key(&mut self.key_buf, w_end, w_start, kb);
                                let opt_eid = state.index.lookup_bytes(&self.key_buf);
                                if let Some(code) = opt_eid.and_then(|e| check_slot_finite(&cols, e, w64, delta_sum)) {
                                    dirty_rows.push((kb.to_vec(), code));
                                    continue;
                                }
                                self.apply_pane_update(
                                    state, &mut cols, cache_key, w_start, w_end, kb, opt_eid, true,
                                    val, w64, delta_sum, &mut batch_ext,
                                );
                            }
                        } else {
                            self.pane_eids_scratch.clear();
                            let mut fault_code = None;
                            for (w_start, w_end) in assign_windows_iter(ts, self.config.window_type) {
                                if w_end.saturating_add(lateness) <= prev_wm { continue; }
                                Self::build_window_key(&mut self.key_buf, w_end, w_start, kb);
                                let opt_eid = state.index.lookup_bytes(&self.key_buf);
                                if let Some(code) = opt_eid.and_then(|e| check_slot_finite(&cols, e, w64, delta_sum)) {
                                    fault_code = Some(code);
                                    break;
                                }
                                self.pane_eids_scratch.push((w_start, w_end, opt_eid));
                            }
                            if let Some(code) = fault_code { dirty_rows.push((kb.to_vec(), code)); continue; }
                            for idx in 0..self.pane_eids_scratch.len() {
                                let (w_start, w_end, opt_eid) = self.pane_eids_scratch[idx];
                                self.apply_pane_update(
                                    state, &mut cols, cache_key, w_start, w_end, kb, opt_eid, false,
                                    val, w64, delta_sum, &mut batch_ext,
                                );
                            }
                        }
                    }
                    ctx.filtered_rows += 1;
                }
                if let Some(ref mut ec) = cols.ext_cols {
                    ec.flush_batch(state, batch_ext, &mut self.ext_buf);
                }
            }
            if will_flush {
                self.flush_closed_with_cols(
                    state, &mut cols, cache_key, ctx.watermark_ts, Some(&key_schema), &dirty_rows, |_| batch.envelope,
                )
            } else {
                Ok((None, 0))
            }
        })();

        cols.put(state);
        if res.is_ok() {
            if let Some(c) = self.open_cache.get_mut(&cache_key) { c.tag = state.state_tag(); }
        } else {
            self.open_cache.remove(&cache_key);
        }
        let (flushed_batch, flushed_n) = res?;
        if let Some(out) = flushed_batch {
            ctx.synthesized_rows += flushed_n as u64;
            return Ok(out);
        }
        build_window_delta_batch(&key_schema, &self.config.aggregations, &[], &dirty_rows, batch.envelope)
    }

    fn on_watermark(
        &mut self, ctx: &mut EvalContext, watermark_ts: i64, vnode_id: u16, state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        if watermark_ts == i64::MIN { return Ok(Vec::new()); }
        let (pipeline_id, table_id, schema_ver) = read_window_envelope_meta(state);
        let (pre_tag, cache_key) = (state.state_tag(), (state.vnode_id, state.slot_id));
        let mut cols = WindowCols::take(state, self.needs_extremes);
        let res = (|| {
            let _ = self.ensure_cached_state(state, pre_tag, &cols.w_end_col, &cols.key_row_col)?;
            self.flush_closed_with_cols(state, &mut cols, cache_key, watermark_ts, None, &[], |cnt| {
                FrameEnvelope::new_data(pipeline_id, table_id, vnode_id, ctx.epoch_id, watermark_ts, schema_ver, cnt as u32)
            })
        })();
        cols.put(state);
        if res.is_ok() {
            if let Some(c) = self.open_cache.get_mut(&cache_key) { c.tag = state.state_tag(); }
        } else {
            self.open_cache.remove(&cache_key);
        }
        let (built, n) = res?;
        Ok(built.map_or_else(Vec::new, |b| { ctx.synthesized_rows += n as u64; vec![b] }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema};

    use crate::stdlib_quant::window_extremes::{COL_EXT_FLAGS, EXT_APPEND_ONLY, EXT_RETRACTED};

    fn mk_batch(pid: u32, tid: u32, vnode: u16, sver: u32, wm: i64, rows: &[(&str, i64, f64, i32)]) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let env = FrameEnvelope::new_data(pid, tid, vnode, 1, wm, sver, rows.len() as u32);
        let w = ScalarBuffer::from(rows.iter().map(|r| r.3).collect::<Vec<_>>());
        DeltaBatch::try_new(env, rb, None, Some(w)).unwrap()
    }

    fn base_cfg(window_type: WindowKind, aggs: Vec<WindowAggKind>) -> EventTimeWindowConfig {
        EventTimeWindowConfig {
            key_columns: vec!["sym".into()],
            timestamp_column: "ts".into(),
            value_column: "px".into(),
            window_type,
            aggregations: aggs,
            allowed_lateness: 0,
            max_open_window_ttl: None,
        }
    }

    #[test]
    fn event_time_window_preserves_all_state_columns_on_error() {
        let cfg = base_cfg(
            WindowKind::Tumbling { size: 100 },
            vec![WindowAggKind::Sum, WindowAggKind::Count, WindowAggKind::Min, WindowAggKind::Max],
        );
        let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };

        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 50, &[("AAPL", 10, 42.0, 1)]), &mut state).unwrap();
        let saved_meta = state.get_meta_blob_arc(META_KEY_SCHEMA).cloned().unwrap();

        // Corrupt META_KEY_SCHEMA + use fresh cartridge (cold cache) -> both process() and on_watermark() must Err
        // WITHOUT dropping any taken state columns!
        state.set_meta_blob(META_KEY_SCHEMA, Arc::from(b"{corrupt_json".as_slice()));
        let mut op_cold = EventTimeWindowCartridge::new(cfg).unwrap();
        assert!(op_cold.on_watermark(&mut ctx, 200, 0, &mut state).is_err());
        assert!(op_cold.process(&mut ctx, mk_batch(1, 1, 0, 1, 60, &[("AAPL", 20, 10.0, 1)]), &mut state).is_err());

        // Restore valid schema meta -> original window MUST still flush intact!
        state.set_meta_blob(META_KEY_SCHEMA, saved_meta);
        let flushed = op_cold.on_watermark(&mut ctx, 200, 0, &mut state).unwrap();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].num_rows(), 1);
        let sum = flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let min = flushed[0].payload.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(sum.value(0), 42.0);
        assert_eq!(min.value(0), 42.0);
    }

    #[test]
    fn event_time_window_non_finite_sum_routes_to_dlq_atomically() {
        let cfg = base_cfg(
            WindowKind::Sliding { size: 20, slide: 10 },
            vec![WindowAggKind::Sum, WindowAggKind::Count],
        );
        let mut op = EventTimeWindowCartridge::new(cfg).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };

        // Row 1 populates panes [0, 20) and [10, 30) with 1e308.
        let out1 = op.process(&mut ctx, mk_batch(1, 1, 0, 1, 0, &[("AAPL", 15, 1.0e308, 1)]), &mut state).unwrap();
        assert_eq!(out1.dlq_count(), 0);
        assert_eq!(ctx.filtered_rows, 1);

        // Row 2 overflows sum to +Inf across panes -> MUST route to DLQ without mutating any pane or filtered_rows!
        let out2 = op.process(&mut ctx, mk_batch(1, 1, 0, 1, 0, &[("AAPL", 15, 1.0e308, 1)]), &mut state).unwrap();
        assert_eq!(out2.dlq_count(), 1);
        assert_eq!(out2.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
        assert_eq!(ctx.filtered_rows, 1, "DLQ row must not increment filtered_rows");

        let flushed = op.on_watermark(&mut ctx, 100, 0, &mut state).unwrap();
        assert_eq!(flushed[0].num_rows(), 2);
        let sums = flushed[0].payload.column_by_name("agg_sum").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let cnts = flushed[0].payload.column_by_name("agg_count").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..2 {
            assert_eq!(cnts.value(r), 1);
            assert_eq!(sums.value(r), 1.0e308);
        }
    }

    #[test]
    fn event_time_window_persists_envelope_ids_across_recovery_and_vnodes() {
        let cfg = base_cfg(WindowKind::Tumbling { size: 100 }, vec![WindowAggKind::Sum]);
        let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
        let mut s1 = VNodeState::new(1);
        let mut s2 = VNodeState::new(2);
        let mut ctx = EvalContext { epoch_id: 5, watermark_ts: 50, filtered_rows: 0, synthesized_rows: 0 };

        op.process(&mut ctx, mk_batch(77, 9, 1, 3, 50, &[("A", 10, 5.0, 1)]), &mut s1).unwrap();
        op.process(&mut ctx, mk_batch(88, 12, 2, 5, 50, &[("B", 10, 7.0, 1)]), &mut s2).unwrap();

        // Crash-recover s1 into a brand-new cartridge and flush via on_watermark FIRST.
        let mut s1_rec = VNodeState::from_frozen(&s1.freeze_vnode()).unwrap();
        let mut op_rec = EventTimeWindowCartridge::new(cfg).unwrap();
        let f1 = op_rec.on_watermark(&mut ctx, 200, 1, &mut s1_rec).unwrap();
        assert_eq!(f1[0].envelope.pipeline_id, 77);
        assert_eq!(f1[0].envelope.table_id, 9);
        assert_eq!(f1[0].envelope.schema_ver, 3);
        assert_eq!(f1[0].envelope.vnode_id, 1);

        // VNode 2 must preserve its own independent envelope IDs (zero cross-vnode aliasing).
        let f2 = op.on_watermark(&mut ctx, 200, 2, &mut s2).unwrap();
        assert_eq!(f2[0].envelope.pipeline_id, 88);
        assert_eq!(f2[0].envelope.table_id, 12);
        assert_eq!(f2[0].envelope.schema_ver, 5);
    }

    #[test]
    fn event_time_window_minmax_fast_path_retraction_fallback_and_early_retire() {
        let cfg = base_cfg(
            WindowKind::Tumbling { size: 1000 },
            vec![WindowAggKind::Count, WindowAggKind::Min, WindowAggKind::Max],
        );
        let mut op = EventTimeWindowCartridge::new(cfg.clone()).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 500, filtered_rows: 0, synthesized_rows: 0 };

        // 1) Append-only fast path with 3,000 distinct values -> flags stay EXT_APPEND_ONLY.
        let rows: Vec<(&str, i64, f64, i32)> = (0..3_000).map(|i| ("FAST", 100, (i as f64) - 1000.0, 1)).collect();
        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 500, &rows), &mut state).unwrap();
        let flags_col = state.get_i64_col(COL_EXT_FLAGS).unwrap();
        assert_eq!(flags_col.get(0), EXT_APPEND_ONLY);
        let f_fast = op.on_watermark(&mut ctx, 1000, 0, &mut state).unwrap();
        assert_eq!(f_fast[0].payload.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), -1000.0);
        assert_eq!(f_fast[0].payload.column_by_name("agg_max").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 1999.0);
        assert_eq!(state.index.active_entities(), 0, "all window and chunk entities must retire on close");

        // 2) Late w=-1 does NOT leak any entity.
        ctx.watermark_ts = 1000;
        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 1000, &[("LATE", 100, 1.0, -1)]), &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 0);

        // 3) Append-only batch followed by retraction of BOTH min (5.0) and max (50.0) in next batch!
        ctx.watermark_ts = 1500;
        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 1500, &[("MIX", 1100, 5.0, 1), ("MIX", 1200, 10.0, 1), ("MIX", 1300, 20.0, 1), ("MIX", 1400, 50.0, 1)]), &mut state).unwrap();
        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 1500, &[("MIX", 1100, 5.0, -1), ("MIX", 1400, 50.0, -1)]), &mut state).unwrap();
        assert_eq!(state.get_i64_col(COL_EXT_FLAGS).unwrap().get(0), EXT_RETRACTED);
        let f_mix = op.on_watermark(&mut ctx, 2000, 0, &mut state).unwrap();
        assert_eq!(f_mix[0].payload.column_by_name("agg_min").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 10.0);
        assert_eq!(f_mix[0].payload.column_by_name("agg_max").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 20.0);
        assert_eq!(state.index.active_entities(), 0);

        // 4) Open window whose net state cancels completely to empty retires immediately!
        ctx.watermark_ts = 2500;
        op.process(&mut ctx, mk_batch(1, 1, 0, 1, 2500, &[("ZERO", 2100, 15.0, 1), ("ZERO", 2100, 15.0, -1)]), &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 0, "cancelled-to-empty window must retire immediately");
    }
}
