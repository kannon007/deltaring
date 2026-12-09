//! `OnlineMomentsFaerCartridge` — pure-SoA Z-weight-aware Welford online moments over
//! `VNodePagedColumn<f64>` paired with `faer 0.24` rolling multi-factor Ridge regression stored in
//! `VNodeBlobColumn` (`lambda >= 1e-8`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero persistent state
//! on `self`, ROF prefetching, and batch-invariant non-null output schema.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::{VNodeState, ROF_PREFETCH_DISTANCE};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_quant::ridge_buffer::{prepare_ridge_buffer, solve_ridge_from_blob};
use crate::stdlib_sync::common::parse_strict_config;

const MOMENTS_KEY_TAG: u8 = 0x05;
const COL_W_SUM: &str = "__moments_w_sum";
const COL_MEAN: &str = "__moments_mean";
const COL_M2: &str = "__moments_m2";
const COL_RIDGE: &str = "__moments_ridge";
const MAX_FEATURE_COLS: usize = 16;
const MAX_ROLLING_WINDOW: usize = 4096;
const MIN_RIDGE_LAMBDA: f64 = 1e-8;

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
}

impl OnlineMomentsFaerCartridge {
    /// Validates configuration and constructs an [`OnlineMomentsFaerCartridge`].
    pub fn new(config: OnlineMomentsFaerConfig) -> Result<Self, PlanError> {
        if config.key_column.trim().is_empty() || config.target_column.trim().is_empty() {
            return Err(PlanError::ExprEval(
                "online_moments_faer key_column and target_column must be non-empty".into(),
            ));
        }
        if config.feature_columns.len() > MAX_FEATURE_COLS {
            return Err(PlanError::ExprEval(format!(
                "online_moments_faer supports at most {MAX_FEATURE_COLS} feature columns"
            )));
        }
        let mut seen = BTreeSet::new();
        for f in &config.feature_columns {
            if f.trim().is_empty() || !seen.insert(f.as_str()) {
                return Err(PlanError::ExprEval(format!("invalid or duplicate feature '{f}'")));
            }
        }
        if config.rolling_window == 0 || config.rolling_window > MAX_ROLLING_WINDOW {
            return Err(PlanError::ExprEval(format!(
                "rolling_window must be in 1..={MAX_ROLLING_WINDOW}"
            )));
        }
        if !config.ridge_lambda.is_finite() || config.ridge_lambda < MIN_RIDGE_LAMBDA {
            return Err(PlanError::ExprEval(format!(
                "ridge_lambda must be finite and >= {MIN_RIDGE_LAMBDA:e}"
            )));
        }
        let out_cols = [
            config.mean_column.as_str(),
            config.variance_column.as_str(),
            config.z_score_column.as_str(),
            config.prediction_column.as_str(),
        ];
        if out_cols.iter().any(|c| c.trim().is_empty()) {
            return Err(PlanError::ExprEval("output column names must be non-empty".into()));
        }
        if out_cols.into_iter().collect::<BTreeSet<_>>().len() != 4 {
            return Err(PlanError::ExprEval("online_moments_faer output column names must be distinct".into()));
        }
        Ok(Self {
            config,
            eids_scratch: Vec::with_capacity(1024),
            key_buf: Vec::with_capacity(64),
            ridge_buf: Vec::with_capacity(1024),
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
    let next_m2 = (prev_m2 + w * delta * (y - next_mean)).max(0.0);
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
                self.eids_scratch.push(state.index.resolve_bytes(&self.key_buf));
            } else {
                self.eids_scratch.push(0);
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

        for r in 0..rows {
            if r + ROF_PREFETCH_DISTANCE < rows && batch.is_row_valid(r + ROF_PREFETCH_DISTANCE) {
                let ahead = self.eids_scratch[r + ROF_PREFETCH_DISTANCE];
                w_sum_col.prefetch(ahead);
                mean_col.prefetch(ahead);
                m2_col.prefetch(ahead);
            }
            if !batch.is_row_valid(r) {
                means.push(0.0); vars.push(0.0); zscores.push(0.0); preds.push(0.0);
                continue;
            }

            let eid = self.eids_scratch[r];
            let (y, w_i32) = (targets.value(r), batch.z_weight(r));
            let (cw, cm, cm2, om, ov, oz) =
                eval_welford(w_sum_col.get(eid), mean_col.get(eid), m2_col.get(eid), y, w_i32);
            let welford_ok = cw.is_finite() && cm.is_finite() && cm2.is_finite() && ov.is_finite() && oz.is_finite();

            let pred = if num_feats > 0 {
                for (j, fc) in feat_cols.iter().enumerate() {
                    x_scratch[j] = fc.value(r);
                }
                let existing = ridge_col.as_ref().and_then(|c| c.get_bytes(eid));
                if w_i32 == 0 {
                    solve_ridge_from_blob(self.config.ridge_lambda, existing.unwrap_or(&[]), &x_scratch)
                } else {
                    prepare_ridge_buffer(existing, self.config.rolling_window, &x_scratch, y, w_i32 as f64, &mut self.ridge_buf);
                    solve_ridge_from_blob(self.config.ridge_lambda, &self.ridge_buf, &x_scratch)
                }
            } else {
                0.0
            };

            if !welford_ok || !pred.is_finite() {
                pred_dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat);
                means.push(0.0); vars.push(0.0); zscores.push(0.0); preds.push(0.0);
                continue;
            }
            if w_i32 != 0 {
                w_sum_col.write(eid, cw);
                mean_col.write(eid, cm);
                m2_col.write(eid, cm2);
                if let Some(ref mut rc) = ridge_col {
                    if self.ridge_buf.is_empty() { rc.reset_slot(eid); } else { rc.write_bytes(eid, &self.ridge_buf); }
                }
            }
            means.push(om); vars.push(ov); zscores.push(oz); preds.push(pred);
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
