//! `CausalAsOfJoinCartridge` — pure-SoA causal vectorized `AS OF JOIN` (`t_right <= t_left`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero persistent state
//! on `self`. All right-table history lives in `VNodeState` block-directory blob columns,
//! surviving crash recovery and guaranteeing 100% bit-exact `batch=64` vs `16,384` determinism.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringViewArray, UInt32Array};
use arrow_buffer::ScalarBuffer;
use arrow_select::take::take_record_batch;
use deltaring_core::{
    deterministic_hash64, frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqEntry,
    DlqErrorCode,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_quant::asof_blocks::{apply_right_event, lookup_causal, COL_BLK, COL_DIR, SYM_KEY_TAG};
use crate::stdlib_quant::asof_prune::{
    assemble_asof_output, cast_right_value_columns, ensure_asof_prune_cache,
    ensure_asof_schema_plan, flush_pending_tail, prune_before_cutoff_indexed,
    try_buffer_monotonic_append, validate_unique_non_empty, CachedAsofPrune, CachedAsofSchema,
    PendingSymTail,
};
use crate::stdlib_sync::common::{
    build_dlq_mask, has_null_in_cols, parse_strict_config, prepare_null_masks,
    resolve_column_indices, DlqCodeLookup,
};
use crate::stdlib_sync::row_cache::CachedRowConverter;

fn default_output_prefix() -> String { "right_".into() }
fn default_max_history_per_key() -> usize { 4096 }

/// Strict JSON configuration for `causal_asof_join` / `asof_join`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CausalAsOfJoinConfig {
    pub key_columns: Vec<String>,
    pub timestamp_column: String,
    pub right_value_columns: Vec<String>,
    #[serde(default = "default_output_prefix")]
    pub output_prefix: String,
    #[serde(default)]
    pub matched_ts_column: Option<String>,
    #[serde(default)]
    pub max_lookback: Option<i64>,
    #[serde(default = "default_max_history_per_key")]
    pub max_history_per_key: usize,
    #[serde(default)]
    pub right_table_id: Option<u32>,
    #[serde(default)]
    pub side_column: Option<String>,
    #[serde(default)]
    pub right_side_value: Option<String>,
}

/// Pure-SoA stateful causal `AS OF JOIN` cartridge strictly enforcing `t_right <= t_left`.
pub struct CausalAsOfJoinCartridge {
    config: CausalAsOfJoinConfig,
    prefixed_right_names: Vec<String>,
    prune_cache: BTreeMap<(u16, u16), CachedAsofPrune>,
    key_conv: CachedRowConverter,
    schema_cache: Option<CachedAsofSchema>,
    sym_key_buf: Vec<u8>,
    vals_bytes_buf: Vec<u8>,
    blk_buf: Vec<u8>,
    dir_buf: Vec<u8>,
    match_vals_buf: Vec<f64>,
}

impl CausalAsOfJoinCartridge {
    /// Validates configuration and constructs a [`CausalAsOfJoinCartridge`].
    pub fn new(config: CausalAsOfJoinConfig) -> Result<Self, PlanError> {
        validate_unique_non_empty(&config.key_columns, "key_columns")?;
        validate_unique_non_empty(&config.right_value_columns, "right_value_columns")?;
        if config.timestamp_column.trim().is_empty() || config.output_prefix.trim().is_empty() {
            return Err(PlanError::ExprEval("causal_asof_join timestamp_column and output_prefix must be non-empty".into()));
        }
        if config.matched_ts_column.as_deref().is_some_and(|s| s.trim().is_empty())
            || config.side_column.as_deref().is_some_and(|s| s.trim().is_empty())
        {
            return Err(PlanError::ExprEval("causal_asof_join optional column names must be non-empty".into()));
        }
        if config.max_lookback.is_some_and(|lb| lb < 0) || config.max_history_per_key == 0 {
            return Err(PlanError::ExprEval("causal_asof_join requires max_lookback >= 0 and max_history_per_key > 0".into()));
        }
        if config.right_table_id.is_none() && config.side_column.is_none() {
            return Err(PlanError::ExprEval("causal_asof_join requires right_table_id or side_column".into()));
        }
        let prefixed_right_names: Vec<String> = config
            .right_value_columns
            .iter()
            .map(|rcol| format!("{}{}", config.output_prefix, rcol))
            .collect();
        if let Some(ref mts) = config.matched_ts_column {
            for prefixed in &prefixed_right_names {
                if prefixed == mts {
                    return Err(PlanError::ExprEval(format!("causal_asof_join matched_ts_column '{mts}' collides with '{prefixed}'")));
                }
            }
        }
        let k = config.right_value_columns.len();
        Ok(Self {
            config,
            prefixed_right_names,
            prune_cache: BTreeMap::new(),
            key_conv: CachedRowConverter::default(),
            schema_cache: None,
            sym_key_buf: Vec::with_capacity(64),
            vals_bytes_buf: Vec::with_capacity(k * 8),
            blk_buf: Vec::with_capacity(2048),
            dir_buf: Vec::with_capacity(256),
            match_vals_buf: Vec::with_capacity(k),
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: CausalAsOfJoinConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn prune_with_taken_cols(
        &mut self,
        state: &mut VNodeState,
        dir_col: &mut deltaring_state::VNodeBlobColumn,
        blk_col: &mut deltaring_state::VNodeBlobColumn,
        watermark_ts: i64,
    ) {
        if let Some(lb) = self.config.max_lookback {
            if watermark_ts != i64::MIN {
                let cache_key = (state.vnode_id, state.slot_id);
                if let Some(entry) = self.prune_cache.get_mut(&cache_key) {
                    prune_before_cutoff_indexed(
                        state, dir_col, blk_col, &mut entry.min_ts_set,
                        watermark_ts.saturating_sub(lb), self.config.right_value_columns.len(), &mut self.dir_buf,
                    );
                }
            }
        }
    }
}

impl OperatorCartridge for CausalAsOfJoinCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "causal_asof_join",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let mut read: BTreeSet<String> = self.config.key_columns.iter().cloned().collect();
        read.insert(self.config.timestamp_column.clone());
        read.extend(self.config.right_value_columns.iter().cloned());
        read.extend(self.config.side_column.iter().cloned());
        let mut write: BTreeSet<String> = self.prefixed_right_names.iter().cloned().collect();
        write.extend(self.config.matched_ts_column.iter().cloned());
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        let structural = format!(
            "causal_asof_join|{}|{:?}|{}",
            self.config.timestamp_column, self.config.right_value_columns, self.config.output_prefix
        );
        Some(OperatorStateSchema {
            slot_id: 0, operator_kind: "causal_asof_join".into(),
            key_columns: self.config.key_columns.clone(),
            state_columns: vec!["__asof_dir:Blob".into(), "__asof_blk:Blob".into()],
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
        let out_schema = Arc::clone(
            &ensure_asof_schema_plan(
                &mut self.schema_cache,
                &src_schema,
                &self.prefixed_right_names,
                self.config.matched_ts_column.as_deref(),
            )
            .out_schema,
        );
        let side_col: Option<StringViewArray> = match &self.config.side_column {
            Some(name) => Some(batch.col_str_view(name)?),
            None => None,
        };
        let unified = self.config.side_column.is_some();
        let frame_is_right = self.config.right_table_id == Some(batch.envelope.table_id);
        let right_cols = if unified || frame_is_right {
            Some(cast_right_value_columns(&batch.payload, &self.config.right_value_columns)?)
        } else {
            None
        };
        let ts_arr = batch.col_i64_or_dlq(&self.config.timestamp_column)?;

        let rows = batch.num_rows();
        let num_right_vals = self.config.right_value_columns.len();
        let stride = 16 + num_right_vals * 8;
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;
        if rows == 0 {
            if is_final_slice && self.config.max_lookback.is_some() && ctx.watermark_ts != i64::MIN {
                let _ = self.on_watermark(ctx, ctx.watermark_ts, state.vnode_id, state)?;
            }
            return DeltaBatch::try_new(batch.envelope, RecordBatch::new_empty(out_schema), None, batch.z_weights);
        }

        let encoded_keys = self.key_conv.encode_cols(&batch.payload, &key_indices)?;
        let right_tag = self.config.right_side_value.as_deref().unwrap_or("R");
        let has_mts = self.config.matched_ts_column.is_some();
        let track_prune = self.config.max_lookback.is_some();
        let cache_key = (state.vnode_id, state.slot_id);
        let pre_tag = state.state_tag();

        let (mut kept_indices, mut out_dlq, mut out_entries) =
            (Vec::with_capacity(rows), Vec::with_capacity(rows), Vec::new());
        let mut joined_vals: Vec<Vec<Option<f64>>> = (0..num_right_vals).map(|_| Vec::with_capacity(rows)).collect();
        let mut matched_ts: Vec<Option<i64>> = if has_mts { Vec::with_capacity(rows) } else { Vec::new() };
        let mut dir_col = state.take_blob_col(COL_DIR);
        let mut blk_col = state.take_blob_col(COL_BLK);
        if track_prune {
            let _ = ensure_asof_prune_cache(&mut self.prune_cache, state, pre_tag, &dir_col);
        }

        let push_dirty = |r: usize, code: DlqErrorCode, kept: &mut Vec<u32>, dlq: &mut Vec<bool>, entries: &mut Vec<DlqEntry>, joined: &mut [Vec<Option<f64>>], mts: &mut Vec<Option<i64>>| {
            entries.push(DlqEntry { row_offset: kept.len() as u32, code });
            kept.push(r as u32);
            dlq.push(true);
            for col in joined.iter_mut() { col.push(None); }
            if has_mts { mts.push(None); }
        };

        let key_nulls = prepare_null_masks(&batch.payload, &key_indices);
        let mut dlq_lookup = DlqCodeLookup::new(&batch.dlq_entries);
        let mut pending_tails: BTreeMap<u32, PendingSymTail> = BTreeMap::new();
        let max_hist = self.config.max_history_per_key;

        for r in 0..rows {
            if !batch.is_row_valid(r) {
                push_dirty(r, dlq_lookup.code_for(r), &mut kept_indices, &mut out_dlq, &mut out_entries, &mut joined_vals, &mut matched_ts);
                continue;
            }
            if has_null_in_cols(&key_nulls, r) {
                push_dirty(r, DlqErrorCode::ConstraintViolation, &mut kept_indices, &mut out_dlq, &mut out_entries, &mut joined_vals, &mut matched_ts);
                continue;
            }
            let is_right = if let Some(ref s_arr) = side_col {
                if s_arr.is_null(r) {
                    push_dirty(r, DlqErrorCode::ConstraintViolation, &mut kept_indices, &mut out_dlq, &mut out_entries, &mut joined_vals, &mut matched_ts);
                    continue;
                }
                frame_is_right || s_arr.value(r) == right_tag
            } else {
                frame_is_right
            };

            let ts = ts_arr.value(r);
            self.sym_key_buf.clear();
            self.sym_key_buf.push(SYM_KEY_TAG);
            self.sym_key_buf.extend_from_slice(encoded_keys.row(r).as_ref());

            if is_right {
                self.vals_bytes_buf.clear();
                let mut dirty_code = None;
                for col in right_cols.as_deref().unwrap_or(&[]) {
                    if col.is_null(r) { dirty_code = Some(DlqErrorCode::ConstraintViolation); break; }
                    let v = col.value(r);
                    if !v.is_finite() { dirty_code = Some(DlqErrorCode::NonFiniteFloat); break; }
                    self.vals_bytes_buf.extend_from_slice(&v.to_le_bytes());
                }
                if let Some(code) = dirty_code {
                    push_dirty(r, code, &mut kept_indices, &mut out_dlq, &mut out_entries, &mut joined_vals, &mut matched_ts);
                    continue;
                }
                let w = i64::from(batch.z_weight(r));
                let sym_eid_opt = if w > 0 { Some(state.index.resolve_bytes(&self.sym_key_buf)) } else { state.index.lookup_bytes(&self.sym_key_buf) };
                if let Some(sym_eid) = sym_eid_opt {
                    if !try_buffer_monotonic_append(&mut pending_tails, &dir_col, &blk_col, sym_eid, ts, w, &self.vals_bytes_buf, max_hist) {
                        if let Some(pend) = pending_tails.remove(&sym_eid) {
                            let prune_opt = track_prune.then(|| &mut self.prune_cache.get_mut(&cache_key).expect("prune").min_ts_set);
                            flush_pending_tail(state, &mut dir_col, &mut blk_col, sym_eid, &pend.recs, stride, max_hist, &mut self.blk_buf, &mut self.dir_buf, prune_opt);
                        }
                        let prune_opt = track_prune.then(|| &mut self.prune_cache.get_mut(&cache_key).expect("prune").min_ts_set);
                        apply_right_event(state, &mut dir_col, &mut blk_col, sym_eid, ts, w, &self.vals_bytes_buf, max_hist, &mut self.blk_buf, &mut self.dir_buf, prune_opt);
                    }
                }
                ctx.filtered_rows += 1;
            } else {
                let matched = state.index.lookup_bytes(&self.sym_key_buf).and_then(|sym_eid| {
                    if let Some(pend) = pending_tails.remove(&sym_eid) {
                        let prune_opt = track_prune.then(|| &mut self.prune_cache.get_mut(&cache_key).expect("prune").min_ts_set);
                        flush_pending_tail(state, &mut dir_col, &mut blk_col, sym_eid, &pend.recs, stride, max_hist, &mut self.blk_buf, &mut self.dir_buf, prune_opt);
                    }
                    lookup_causal(&dir_col, &blk_col, sym_eid, ts, num_right_vals, self.config.max_lookback, &mut self.match_vals_buf)
                });
                if let Some(t_right) = matched {
                    for (j, &v) in self.match_vals_buf.iter().enumerate() { joined_vals[j].push(Some(v)); }
                    if has_mts { matched_ts.push(Some(t_right)); }
                } else {
                    for col in &mut joined_vals { col.push(None); }
                    if has_mts { matched_ts.push(None); }
                }
                kept_indices.push(r as u32);
                out_dlq.push(false);
            }
        }

        for (sym_eid, pend) in pending_tails {
            let prune_opt = track_prune.then(|| &mut self.prune_cache.get_mut(&cache_key).expect("prune").min_ts_set);
            flush_pending_tail(state, &mut dir_col, &mut blk_col, sym_eid, &pend.recs, stride, max_hist, &mut self.blk_buf, &mut self.dir_buf, prune_opt);
        }
        if is_final_slice {
            self.prune_with_taken_cols(state, &mut dir_col, &mut blk_col, ctx.watermark_ts);
        }
        state.put_blob_col(COL_DIR, dir_col);
        state.put_blob_col(COL_BLK, blk_col);
        if track_prune {
            if let Some(c) = self.prune_cache.get_mut(&cache_key) {
                c.tag = state.state_tag();
            }
        }

        let kept_len = kept_indices.len();
        let (out_weights, base) = if kept_len == 0 {
            (
                batch.z_weights.as_ref().map(|_| ScalarBuffer::from(Vec::<i32>::new())),
                RecordBatch::new_empty(Arc::clone(&src_schema)),
            )
        } else if kept_len == rows {
            (batch.z_weights, batch.payload)
        } else {
            let ow = batch.z_weights.as_ref().map(|w| {
                ScalarBuffer::from(kept_indices.iter().map(|&idx| w[idx as usize]).collect::<Vec<_>>())
            });
            let taken = take_record_batch(&batch.payload, &UInt32Array::from(kept_indices))?;
            (ow, taken)
        };
        let plan = ensure_asof_schema_plan(
            &mut self.schema_cache,
            &src_schema,
            &self.prefixed_right_names,
            self.config.matched_ts_column.as_deref(),
        );
        let out_payload = assemble_asof_output(plan, &base, joined_vals, matched_ts, has_mts, kept_len)?;
        let mut out = DeltaBatch::try_new(batch.envelope, out_payload, build_dlq_mask(&out_dlq), out_weights)?;
        out.dlq_entries = out_entries;
        Ok(out)
    }

    fn on_watermark(&mut self, _ctx: &mut EvalContext, watermark_ts: i64, _vnode_id: u16, state: &mut VNodeState) -> Result<Vec<DeltaBatch>, CoreError> {
        if self.config.max_lookback.is_none() || watermark_ts == i64::MIN {
            return Ok(Vec::new());
        }
        let pre_tag = state.state_tag();
        let cache_key = (state.vnode_id, state.slot_id);
        let mut dir_col = state.take_blob_col(COL_DIR);
        let mut blk_col = state.take_blob_col(COL_BLK);
        let _ = ensure_asof_prune_cache(&mut self.prune_cache, state, pre_tag, &dir_col);
        self.prune_with_taken_cols(state, &mut dir_col, &mut blk_col, watermark_ts);
        state.put_blob_col(COL_DIR, dir_col);
        state.put_blob_col(COL_BLK, blk_col);
        if let Some(c) = self.prune_cache.get_mut(&cache_key) {
            c.tag = state.state_tag();
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int64Array};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::FrameEnvelope;

    use super::*;

    impl CausalAsOfJoinCartridge {
        fn prune_cache_rebuilds(&self, vnode_id: u16, slot_id: u16) -> u64 {
            self.prune_cache.get(&(vnode_id, slot_id)).map_or(0, |c| c.rebuilds)
        }
    }

    #[test]
    fn asof_prune_index_hits_across_batches_and_rebuilds_cleanly_on_snapshot_rollback() {
        let mut op = CausalAsOfJoinCartridge::new(CausalAsOfJoinConfig {
            key_columns: vec!["sym".into()],
            timestamp_column: "ts".into(),
            right_value_columns: vec!["bid".into()],
            output_prefix: "q_".into(),
            matched_ts_column: Some("q_ts".into()),
            max_lookback: Some(50),
            max_history_per_key: 64,
            right_table_id: None,
            side_column: Some("side".into()),
            right_side_value: Some("R".into()),
        })
        .expect("valid asof config");

        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("side", DataType::Utf8View, false),
            Field::new("bid", DataType::Float64, true),
        ]));
        let mk_batch = |seq: u64, wm: i64, syms: Vec<&str>, ts: Vec<i64>, sides: Vec<&str>, bids: Vec<Option<f64>>| {
            let n = syms.len() as u32;
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringViewArray::from(syms)),
                    Arc::new(Int64Array::from(ts)),
                    Arc::new(StringViewArray::from(sides)),
                    Arc::new(Float64Array::from(bids)),
                ],
            )
            .unwrap();
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, seq, wm, 1, n), rb, None, None).unwrap()
        };

        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 45, filtered_rows: 0, synthesized_rows: 0 };

        // Batch 1: monotonic right-side appends for AAPL (batched tail write) and MSFT.
        let b1 = mk_batch(
            1, 45,
            vec!["AAPL", "AAPL", "AAPL", "MSFT"],
            vec![10, 20, 40, 15],
            vec!["R", "R", "R", "R"],
            vec![Some(100.0), Some(101.0), Some(102.0), Some(200.0)],
        );
        let _ = op.process(&mut ctx, b1, &mut state).unwrap();
        assert_eq!(op.prune_cache_rebuilds(0, 0), 1);

        // Freeze checkpoint BEFORE later batches/prunes so we can simulate rollback/restore!
        let frozen_before_prune = state.freeze_vnode();

        // Batch 2 + watermark 110 -> cutoff = 60 prunes AAPL(10,20,40) & MSFT(15) via BTreeSet index WITHOUT rebuild!
        ctx.watermark_ts = 110;
        let b2 = mk_batch(2, 110, vec!["AAPL"], vec![110], vec!["R"], vec![Some(110.0)]);
        let _ = op.process(&mut ctx, b2, &mut state).unwrap();
        let _ = op.on_watermark(&mut ctx, 110, 0, &mut state).unwrap();
        assert_eq!(op.prune_cache_rebuilds(0, 0), 1, "prune cache must hit across batches and watermarks");

        // Verify MSFT was pruned (no match at ts=115), while AAPL matches ts=110.
        let b3 = mk_batch(3, 115, vec!["AAPL", "MSFT"], vec![115, 115], vec!["L", "L"], vec![None, None]);
        ctx.watermark_ts = 115;
        let out3 = op.process(&mut ctx, b3, &mut state).unwrap();
        let bids3 = out3.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(bids3.value(0), 110.0);
        assert!(bids3.is_null(1), "MSFT ts=15 must have been pruned by watermark 110");
        assert_eq!(op.prune_cache_rebuilds(0, 0), 1);

        // Rollback/restore state from `frozen_before_prune` (new instance_id -> state_tag changes!).
        let mut restored = VNodeState::from_frozen(&frozen_before_prune).unwrap();
        ctx.watermark_ts = 45;
        let b_after_restore = mk_batch(4, 45, vec!["AAPL", "MSFT"], vec![35, 35], vec!["L", "L"], vec![None, None]);
        let out_restored = op.process(&mut ctx, b_after_restore, &mut restored).unwrap();
        assert_eq!(
            op.prune_cache_rebuilds(0, 0), 2,
            "snapshot rollback/restore must lazily rebuild transient prune index exactly once"
        );
        let bids_r = out_restored.payload.column_by_name("q_bid").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let mts_r = out_restored.payload.column_by_name("q_ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(bids_r.value(0), 101.0); // causal t_right=20 <= 35 (must NOT see future ts=40!)
        assert_eq!(mts_r.value(0), 20);
        assert_eq!(bids_r.value(1), 200.0); // MSFT restored from snapshot!
        assert_eq!(mts_r.value(1), 15);
    }
}
