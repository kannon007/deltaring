//! `OnlineMomentsFaerCartridge` — pure-SoA Z-weight-aware Welford online moments over
//! `VNodePagedColumn<f64>` paired with `faer 0.24` rolling multi-factor Ridge regression stored in
//! `VNodeBlobColumn` (`lambda >= 1e-8`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero persistent state
//! on `self`, ROF prefetching, and batch-invariant non-null output schema.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::{VNodeState, ROF_PREFETCH_DISTANCE};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_quant::ridge_buffer::{
    commit_ridge_add, eval_ridge_add, eval_ridge_retract, online_moments_state_signature,
    solve_ridge_readonly, validate_moments_config, RidgeScratch,
};
use crate::stdlib_sync::common::parse_strict_config;

const MOMENTS_KEY_TAG: u8 = 0x05;
const NONE_EID: u32 = u32::MAX;
const COL_W_SUM: &str = "__moments_w_sum";
const COL_MEAN: &str = "__moments_mean";
const COL_M2: &str = "__moments_m2";
const COL_RIDGE: &str = "__moments_ridge";

fn default_rolling_window() -> usize { 64 }
fn default_ridge_lambda() -> f64 { 1e-4 }
fn default_mean_column() -> String { "online_mean".into() }
fn default_variance_column() -> String { "online_variance".into() }
fn default_z_score_column() -> String { "online_z_score".into() }
fn default_prediction_column() -> String { "ridge_prediction".into() }

/// Strict JSON configuration for `online_moments_faer` / `online_moments`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnlineMomentsFaerConfig {
    pub key_column: String,
    pub target_column: String,
    #[serde(default)]
    pub feature_columns: Vec<String>,
    #[serde(default = "default_rolling_window")]
    pub rolling_window: usize,
    #[serde(default = "default_ridge_lambda")]
    pub ridge_lambda: f64,
    #[serde(default = "default_mean_column")]
    pub mean_column: String,
    #[serde(default = "default_variance_column")]
    pub variance_column: String,
    #[serde(default = "default_z_score_column")]
    pub z_score_column: String,
    #[serde(default = "default_prediction_column")]
    pub prediction_column: String,
}

/// Pure-SoA Z-weight-aware Welford + `faer 0.24` rolling Ridge regression cartridge.
pub struct OnlineMomentsFaerCartridge {
    config: OnlineMomentsFaerConfig,
    eids_scratch: Vec<u32>,
    key_buf: Vec<u8>,
    ridge_buf: Vec<u8>,
    ridge_scratch: RidgeScratch,
}

impl OnlineMomentsFaerCartridge {
    /// Validates configuration and constructs an [`OnlineMomentsFaerCartridge`].
    pub fn new(config: OnlineMomentsFaerConfig) -> Result<Self, PlanError> {
        validate_moments_config(&config)?;
        let ridge_scratch = RidgeScratch::new(config.feature_columns.len());
        Ok(Self {
            config,
            eids_scratch: Vec::with_capacity(1024),
            key_buf: Vec::with_capacity(64),
            ridge_buf: Vec::with_capacity(1024),
            ridge_scratch,
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: OnlineMomentsFaerConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn output_col_names(&self) -> [&String; 4] {
        [
            &self.config.mean_column,
            &self.config.variance_column,
            &self.config.z_score_column,
            &self.config.prediction_column,
        ]
    }

    fn build_output_schema(&self, src_schema: &Schema) -> SchemaRef {
        let mut fields: Vec<Arc<Field>> = src_schema.fields().iter().cloned().collect();
        for col in self.output_col_names() {
            let f = Arc::new(Field::new(col, DataType::Float64, false));
            if let Some(pos) = fields.iter().position(|x| x.name() == col) {
                fields[pos] = f;
            } else {
                fields.push(f);
            }
        }
        Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()))
    }

    fn attach_outputs(
        &self,
        mut batch: DeltaBatch,
        means: Vec<f64>,
        vars: Vec<f64>,
        zscores: Vec<f64>,
        preds: Vec<f64>,
    ) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let out_schema = self.build_output_schema(&src_schema);
        let mut cols: Vec<ArrayRef> = batch.payload.columns().to_vec();
        let arrays: [ArrayRef; 4] = [
            Arc::new(Float64Array::from(means)),
            Arc::new(Float64Array::from(vars)),
            Arc::new(Float64Array::from(zscores)),
            Arc::new(Float64Array::from(preds)),
        ];
        for (name, arr) in self.output_col_names().into_iter().zip(arrays) {
            if let Ok(idx) = src_schema.index_of(name) {
                cols[idx] = arr;
            } else {
                cols.push(arr);
            }
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        batch.payload = RecordBatch::try_new_with_options(out_schema, cols, &opts)?;
        Ok(batch)
    }
}

#[inline]
fn eval_welford(prev_w: f64, prev_mean: f64, prev_m2: f64, y: f64, w_i32: i32) -> (f64, f64, f64, f64, f64, f64) {
    if w_i32 == 0 {
        if prev_w <= 1e-12 {
            return (prev_w, prev_mean, prev_m2, 0.0, 0.0, 0.0);
        }
        let var = if prev_w > 1.0 { prev_m2 / prev_w } else { 0.0 };
        let sd = var.sqrt();
        let z = if sd > 1e-12 { (y - prev_mean) / sd } else { 0.0 };
        return (prev_w, prev_mean, prev_m2, prev_mean, var, z);
    }
    let w = w_i32 as f64;
    let next_w = prev_w + w;
    if next_w <= 1e-12 {
        return (0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    }
    let delta = y - prev_mean;
    let next_mean = prev_mean + (w / next_w) * delta;
    let raw_m2 = prev_m2 + w * delta * (y - next_mean);
    let next_m2 = if raw_m2.is_finite() { raw_m2.max(0.0) } else { raw_m2 };
    let var = if next_w > 1.0 { next_m2 / next_w } else { 0.0 };
    let sd = var.sqrt();
    let z = if sd > 1e-12 { (y - next_mean) / sd } else { 0.0 };
    (next_w, next_mean, next_m2, next_mean, var, z)
}

impl OperatorCartridge for OnlineMomentsFaerCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "online_moments_faer",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let mut read: BTreeSet<String> = self.config.feature_columns.iter().cloned().collect();
        read.insert(self.config.key_column.clone());
        read.insert(self.config.target_column.clone());
        let write: BTreeSet<String> = self.output_col_names().into_iter().cloned().collect();
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(online_moments_state_signature(&self.config))
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let rows = batch.num_rows();
        let keys = batch.col_str_view(&self.config.key_column)?;
        let targets = batch.col_f64_or_dlq(&self.config.target_column)?;
        let mut feat_cols = Vec::with_capacity(self.config.feature_columns.len());
        for f_name in &self.config.feature_columns {
            feat_cols.push(batch.col_f64_or_dlq(f_name)?);
        }
        if rows == 0 {
            return self.attach_outputs(batch, vec![], vec![], vec![], vec![]);
        }

        let mut extra_dlq = LazyDlqBuilder::new(rows);
        for r in 0..rows {
            if batch.is_row_valid(r) && keys.is_null(r) {
                extra_dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
            }
        }
        let (key_mask, mut key_entries) = extra_dlq.finish();
        if key_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), key_mask.as_ref())?;
            batch.dlq_entries.append(&mut key_entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }

        self.eids_scratch.clear();
        self.eids_scratch.reserve(rows);
        for r in 0..rows {
            if batch.is_row_valid(r) {
                self.key_buf.clear();
                self.key_buf.push(MOMENTS_KEY_TAG);
                self.key_buf.extend_from_slice(keys.value(r).as_bytes());
                self.eids_scratch.push(state.index.lookup_bytes(&self.key_buf).unwrap_or(NONE_EID));
            } else {
                self.eids_scratch.push(NONE_EID);
            }
        }

        let mut w_sum_col = state.take_f64_col(COL_W_SUM);
        let mut mean_col = state.take_f64_col(COL_MEAN);
        let mut m2_col = state.take_f64_col(COL_M2);
        let num_feats = feat_cols.len();
        let mut ridge_col = (num_feats > 0).then(|| state.take_blob_col(COL_RIDGE));

        let (mut means, mut vars, mut zscores, mut preds) = (
            Vec::with_capacity(rows),
            Vec::with_capacity(rows),
            Vec::with_capacity(rows),
            Vec::with_capacity(rows),
        );
        let mut pred_dlq = LazyDlqBuilder::new(rows);
        let mut x_scratch = vec![0.0f64; num_feats];
        let mut batch_ridge: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut index_mutated = false;

        for r in 0..rows {
            if r + ROF_PREFETCH_DISTANCE < rows {
                let ahead = self.eids_scratch[r + ROF_PREFETCH_DISTANCE];
                if ahead != NONE_EID {
                    w_sum_col.prefetch(ahead);
                    mean_col.prefetch(ahead);
                    m2_col.prefetch(ahead);
                }
            }
            if !batch.is_row_valid(r) {
                means.push(0.0); vars.push(0.0); zscores.push(0.0); preds.push(0.0);
                continue;
            }

            let cached_eid = self.eids_scratch[r];
            let existing_eid = if !index_mutated && cached_eid != NONE_EID {
                Some(cached_eid)
            } else {
                self.key_buf.clear();
                self.key_buf.push(MOMENTS_KEY_TAG);
                self.key_buf.extend_from_slice(keys.value(r).as_bytes());
                state.index.lookup_bytes(&self.key_buf)
            };

            let (y, w_i32) = (targets.value(r), batch.z_weight(r));
            let (prev_w, prev_mean, prev_m2) = existing_eid
                .map_or((0.0, 0.0, 0.0), |e| (w_sum_col.get(e), mean_col.get(e), m2_col.get(e)));
            let (cw, cm, cm2, om, ov, oz) = eval_welford(prev_w, prev_mean, prev_m2, y, w_i32);
            let welford_ok = cw.is_finite() && cm.is_finite() && cm2.is_finite()
                && om.is_finite() && ov.is_finite() && oz.is_finite();

            let mut pending_sub_ops = 0u32;
            let pred = if num_feats > 0 {
                for (j, fc) in feat_cols.iter().enumerate() { x_scratch[j] = fc.value(r); }
                let cur_ridge: &[u8] = match existing_eid {
                    Some(e) => batch_ridge.get(&e).map(Vec::as_slice)
                        .or_else(|| ridge_col.as_ref().and_then(|c| c.get_bytes(e))).unwrap_or(&[]),
                    None => &[],
                };
                if w_i32 == 0 {
                    solve_ridge_readonly(self.config.ridge_lambda, (!cur_ridge.is_empty()).then_some(cur_ridge), &x_scratch, &mut self.ridge_scratch)
                } else if w_i32 > 0 {
                    let add = eval_ridge_add(cur_ridge, self.config.rolling_window, self.config.ridge_lambda, &x_scratch, y, w_i32 as f64, &mut self.ridge_scratch);
                    pending_sub_ops = add.next_sub_ops;
                    add.pred
                } else if existing_eid.is_none() || cw <= 1e-12 {
                    0.0
                } else {
                    eval_ridge_retract(cur_ridge, self.config.rolling_window, self.config.ridge_lambda, &x_scratch, y, w_i32 as f64, &mut self.ridge_buf, &mut self.ridge_scratch)
                }
            } else {
                0.0
            };

            if !welford_ok || !pred.is_finite() {
                pred_dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat);
                means.push(0.0); vars.push(0.0); zscores.push(0.0); preds.push(0.0);
                continue;
            }
            if w_i32 > 0 {
                let eid = match existing_eid {
                    Some(e) => e,
                    None => {
                        index_mutated = true;
                        state.index.resolve_bytes(&self.key_buf)
                    }
                };
                w_sum_col.write(eid, cw);
                mean_col.write(eid, cm);
                m2_col.write(eid, cm2);
                if num_feats > 0 {
                    let entry = batch_ridge.entry(eid).or_insert_with(|| {
                        ridge_col.as_ref().and_then(|c| c.get_bytes(eid)).map_or_else(Vec::new, |b| b.to_vec())
                    });
                    commit_ridge_add(
                        entry, self.config.rolling_window, &x_scratch, y, w_i32 as f64,
                        pending_sub_ops, &self.ridge_scratch,
                    );
                }
            } else if w_i32 < 0 {
                if let Some(eid) = existing_eid {
                    if cw <= 1e-12 {
                        batch_ridge.remove(&eid);
                        w_sum_col.reset_slot(eid);
                        mean_col.reset_slot(eid);
                        m2_col.reset_slot(eid);
                        if let Some(ref mut rc) = ridge_col { rc.reset_slot(eid); }
                        state.index.retire_entity(eid);
                        index_mutated = true;
                    } else {
                        w_sum_col.write(eid, cw);
                        mean_col.write(eid, cm);
                        m2_col.write(eid, cm2);
                        if num_feats > 0 {
                            let entry = batch_ridge.entry(eid).or_default();
                            std::mem::swap(entry, &mut self.ridge_buf);
                        }
                    }
                }
            }
            means.push(om); vars.push(ov); zscores.push(oz); preds.push(pred);
        }

        if let Some(ref mut rc) = ridge_col {
            for (eid, buf) in batch_ridge {
                if buf.is_empty() { rc.reset_slot(eid); } else { rc.write_bytes(eid, &buf); }
            }
        }
        state.put_f64_col(COL_W_SUM, w_sum_col);
        state.put_f64_col(COL_MEAN, mean_col);
        state.put_f64_col(COL_M2, m2_col);
        if let Some(rc) = ridge_col {
            state.put_blob_col(COL_RIDGE, rc);
        }
        let (p_mask, mut p_entries) = pred_dlq.finish();
        if p_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), p_mask.as_ref())?;
            batch.dlq_entries.append(&mut p_entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        self.attach_outputs(batch, means, vars, zscores, preds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringViewArray;
    use arrow_buffer::ScalarBuffer;
    use deltaring_core::FrameEnvelope;
    use faer::linalg::solvers::Solve;
    use faer::{Mat, Side};

    fn mk_moments_batch(syms: &[&str], ys: &[f64], x1: &[f64], x2: &[f64], ws: &[i32]) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("y", DataType::Float64, false),
            Field::new("x1", DataType::Float64, false),
            Field::new("x2", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(syms.to_vec())),
                Arc::new(Float64Array::from(ys.to_vec())),
                Arc::new(Float64Array::from(x1.to_vec())),
                Arc::new(Float64Array::from(x2.to_vec())),
            ],
        )
        .unwrap();
        DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, syms.len() as u32),
            rb,
            None,
            Some(ScalarBuffer::from(ws.to_vec())),
        )
        .unwrap()
    }

    fn test_cfg(feats: Vec<&str>, window: usize) -> OnlineMomentsFaerConfig {
        OnlineMomentsFaerConfig {
            key_column: "sym".into(),
            target_column: "y".into(),
            feature_columns: feats.into_iter().map(String::from).collect(),
            rolling_window: window,
            ridge_lambda: 1e-4,
            mean_column: "m".into(),
            variance_column: "v".into(),
            z_score_column: "z".into(),
            prediction_column: "p".into(),
        }
    }

    #[test]
    fn online_moments_welford_nan_and_neg_inf_m2_dlq_without_poisoning() {
        // Direct guard: negative-weight overflow producing -Inf/NaN must NOT be clamped to 0.0!
        let (_, _, cm2_neg_inf, _, _, _) = eval_welford(2.0, 0.0, 1.0e308, 1.0e200, -1);
        assert!(!cm2_neg_inf.is_finite(), "(-Inf) raw_m2 must remain non-finite instead of clamping to 0.0");
        let (_, _, cm2_nan, _, _, _) = eval_welford(2.0, 0.0, f64::INFINITY, 1.0e200, -1);
        assert!(cm2_nan.is_nan(), "NaN raw_m2 must remain NaN instead of clamping to 0.0");

        // End-to-end DLQ isolation: seed huge m2, then trigger -Inf m2 retraction -> DLQ without poisoning!
        let mut op = OnlineMomentsFaerCartridge::new(test_cfg(vec![], 16)).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        let b_seed = mk_moments_batch(&["K", "K"], &[0.0, 1.0e154], &[0.0, 0.0], &[0.0, 0.0], &[1, 1]);
        op.process(&mut ctx, b_seed, &mut state).unwrap();
        let saved_m2 = state.get_f64_col(COL_M2).unwrap().get(0);
        assert!(saved_m2.is_finite() && saved_m2 > 0.0);

        let b_bad = mk_moments_batch(&["K"], &[1.0e200], &[0.0], &[0.0], &[-1]);
        let out = op.process(&mut ctx, b_bad, &mut state).unwrap();
        assert_eq!(out.dlq_count(), 1, "non-finite Welford retraction must route to Aux DLQ");
        assert_eq!(out.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
        assert_eq!(state.get_f64_col(COL_M2).unwrap().get(0).to_bits(), saved_m2.to_bits());
    }

    #[test]
    fn online_moments_negative_weight_no_leak_retirement_and_schema_signature() {
        let op_no_feat = OnlineMomentsFaerCartridge::new(test_cfg(vec![], 16)).unwrap();
        let sig_no_feat = op_no_feat.state_schema_signature().expect("schema signature");
        assert_eq!(sig_no_feat.operator_kind, "online_moments_faer");
        assert!(!sig_no_feat.state_columns.iter().any(|c| c.contains("__moments_ridge")));

        let mut op = OnlineMomentsFaerCartridge::new(test_cfg(vec!["x1", "x2"], 16)).unwrap();
        let sig = op.state_schema_signature().expect("schema signature");
        assert!(sig.state_columns.iter().any(|c| c == "__moments_ridge:Blob"));
        assert_ne!(sig.config_compat_hash, sig_no_feat.config_compat_hash);

        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

        // w == 0 and w < 0 on absent keys must allocate ZERO entities!
        op.process(&mut ctx, mk_moments_batch(&["G0", "G1"], &[1.0, 2.0], &[1.0, 2.0], &[3.0, 4.0], &[0, -1]), &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 0);
        assert_eq!(state.index.high_water_mark(), 0);

        // Insert + retract back to w <= 1e-12 -> retires entity cleanly, then recycles mid-batch!
        op.process(
            &mut ctx,
            mk_moments_batch(&["A", "A", "B", "A"], &[10.0, 10.0, 20.0, 30.0], &[1.0, 1.0, 2.0, 3.0], &[1.0, 1.0, 4.0, 5.0], &[1, -1, 1, 1]),
            &mut state,
        )
        .unwrap();
        assert_eq!(state.index.active_entities(), 2);
        op.process(&mut ctx, mk_moments_batch(&["A", "B"], &[30.0, 20.0], &[3.0, 2.0], &[5.0, 4.0], &[-1, -1]), &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 0, "retiring all entities must leave 0 active");
    }

    #[test]
    fn online_moments_incremental_ridge_matches_naive_reference_and_batch_determinism() {
        let win = 24usize;
        let lambda = 1e-4;
        let n = 340usize; // > REBUILD_INTERVAL (256) + exercises evictions, scale spikes, and retractions.
        let mut syms = Vec::with_capacity(n);
        let mut ys = Vec::with_capacity(n);
        let mut x1s = Vec::with_capacity(n);
        let mut x2s = Vec::with_capacity(n);
        let mut ws = Vec::with_capacity(n);

        for i in 0..n {
            syms.push("S");
            if i == 40 {
                // Large spike that enters and later gets evicted -> triggers cancellation guard!
                x1s.push(1.0e6);
                x2s.push(2.0e6);
                ys.push(5.0e6);
                ws.push(1);
            } else if i == 100 {
                // Retract previous sample i == 99!
                x1s.push(x1s[99]);
                x2s.push(x2s[99]);
                ys.push(ys[99]);
                ws.push(-1);
            } else {
                let a = ((i % 13) as f64) + 0.5;
                let b = (((i * 7) % 11) as f64) - 2.0;
                x1s.push(a);
                x2s.push(b);
                ys.push(2.5 * a - 1.25 * b + ((i % 5) as f64) * 0.1);
                ws.push(1);
            }
        }

        let run_chunked = |chunk: usize| -> Vec<u64> {
            let mut op = OnlineMomentsFaerCartridge::new(test_cfg(vec!["x1", "x2"], win)).unwrap();
            let mut state = VNodeState::new(0);
            let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
            let mut out_bits = Vec::with_capacity(n);
            for s in (0..n).step_by(chunk) {
                let e = (s + chunk).min(n);
                let out = op
                    .process(&mut ctx, mk_moments_batch(&syms[s..e], &ys[s..e], &x1s[s..e], &x2s[s..e], &ws[s..e]), &mut state)
                    .unwrap();
                let p = out.payload.column_by_name("p").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                for r in 0..p.len() { out_bits.push(p.value(r).to_bits()); }
            }
            out_bits
        };

        let b1 = run_chunked(1);
        let b64 = run_chunked(64);
        let b_all = run_chunked(n);
        assert_eq!(b1, b64, "batch=1 vs batch=64 must be bit-exact");
        assert_eq!(b64, b_all, "batch=64 vs full batch must be bit-exact");

        // Compare every row against an independent naive O(W * p^2) reference solver!
        let mut ref_win: Vec<([f64; 2], f64, f64)> = Vec::new();
        for i in 0..n {
            let x = [x1s[i], x2s[i]];
            let y = ys[i];
            let w = ws[i] as f64;
            if w > 0.0 {
                if ref_win.len() == win { ref_win.remove(0); }
                ref_win.push((x, y, w));
            } else if let Some(pos) = ref_win.iter().rposition(|&(rx, ry, _)| rx == x && ry == y) {
                ref_win.remove(pos);
            }
            let mut xtx = Mat::<f64>::zeros(2, 2);
            let mut xty = Mat::<f64>::zeros(2, 1);
            for &(rx, ry, rw) in &ref_win {
                for r in 0..2 {
                    xty[(r, 0)] += rw * rx[r] * ry;
                    for c in 0..2 { xtx[(r, c)] += rw * rx[r] * rx[c]; }
                }
            }
            xtx[(0, 0)] += lambda;
            xtx[(1, 1)] += lambda;
            let beta = xtx.llt(Side::Lower).unwrap().solve(&xty);
            let ref_pred = x[0] * beta[(0, 0)] + x[1] * beta[(1, 0)];
            let got_pred = f64::from_bits(b64[i]);
            let tol = 1e-8 * (1.0 + ref_pred.abs());
            assert!(
                (got_pred - ref_pred).abs() <= tol,
                "row {i}: incremental pred {got_pred} drifted from naive reference {ref_pred}"
            );
        }
    }
}
