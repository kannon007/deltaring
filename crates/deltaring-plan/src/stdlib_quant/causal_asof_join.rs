//! `CausalAsOfJoinCartridge` — pure-SoA causal vectorized `AS OF JOIN` (`t_right <= t_left`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero persistent state
//! on `self`. All right-table history lives in `VNodeState` block-directory blob columns,
//! surviving crash recovery and guaranteeing 100% bit-exact `batch=64` vs `16,384` determinism.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    UInt32Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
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
use crate::stdlib_quant::asof_blocks::{
    apply_right_event, lookup_causal, prune_before_cutoff, COL_BLK, COL_DIR, SYM_KEY_TAG,
};
use crate::stdlib_sync::common::{
    build_dlq_mask, encode_key_rows, has_null_in_cols, parse_strict_config, prepare_null_masks,
    resolve_column_indices,
};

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
        if let Some(ref mts) = config.matched_ts_column {
            for rcol in &config.right_value_columns {
                let prefixed = format!("{}{}", config.output_prefix, rcol);
                if prefixed == *mts {
                    return Err(PlanError::ExprEval(format!("causal_asof_join matched_ts_column '{mts}' collides with '{prefixed}'")));
                }
            }
        }
        let k = config.right_value_columns.len();
        Ok(Self {
            config,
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

    fn build_output_schema(&self, src_schema: &Schema) -> SchemaRef {
        let mut fields: Vec<Arc<Field>> = src_schema.fields().iter().cloned().collect();
        let upsert = |fields: &mut Vec<Arc<Field>>, name: &str, dt: DataType| {
            let f = Arc::new(Field::new(name, dt, true));
            if let Some(pos) = fields.iter().position(|x| x.name() == name) { fields[pos] = f; } else { fields.push(f); }
        };
        for name in &self.config.right_value_columns {
            upsert(&mut fields, &format!("{}{}", self.config.output_prefix, name), DataType::Float64);
        }
        if let Some(ref ts_col) = self.config.matched_ts_column {
            upsert(&mut fields, ts_col, DataType::Int64);
        }
        Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()))
    }

    fn cast_right_value_columns(&self, batch: &RecordBatch) -> Result<Vec<Float64Array>, CoreError> {
        let schema = batch.schema();
        let mut out = Vec::with_capacity(self.config.right_value_columns.len());
        let opts = CastOptions { safe: true, ..Default::default() };
        for name in &self.config.right_value_columns {
            let idx = schema.index_of(name).map_err(|_| CoreError::ColumnNotFound(name.clone()))?;
            let src = batch.column(idx);
            let casted: ArrayRef = if src.data_type() == &DataType::Float64 {
                Arc::clone(src)
            } else {
                cast_with_options(src, &DataType::Float64, &opts)?
            };
            let arr = casted.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                CoreError::TypeMismatch { column: name.clone(), expected: "Float64", actual: format!("{:?}", casted.data_type()) }
            })?;
            out.push(arr.clone());
        }
        Ok(out)
    }

    fn maybe_prune(&self, state: &mut VNodeState, watermark_ts: i64) {
        if let Some(lb) = self.config.max_lookback {
            if watermark_ts != i64::MIN {
                prune_before_cutoff(state, watermark_ts.saturating_sub(lb), self.config.right_value_columns.len());
            }
        }
    }

    fn assemble_output(
        &self,
        src_schema: &SchemaRef,
        out_schema: SchemaRef,
        base: &RecordBatch,
        joined_vals: Vec<Vec<Option<f64>>>,
        matched_ts: Vec<Option<i64>>,
        kept_len: usize,
    ) -> Result<RecordBatch, CoreError> {
        let mut cols: Vec<ArrayRef> = base.columns().to_vec();
        for (name, vals) in self.config.right_value_columns.iter().zip(joined_vals) {
            let out_name = format!("{}{}", self.config.output_prefix, name);
            let arr: ArrayRef = Arc::new(Float64Array::from(vals));
            if let Ok(idx) = src_schema.index_of(&out_name) { cols[idx] = arr; } else { cols.push(arr); }
        }
        if let Some(ref ts_col) = self.config.matched_ts_column {
            let arr: ArrayRef = Arc::new(Int64Array::from(matched_ts));
            if let Ok(idx) = src_schema.index_of(ts_col) { cols[idx] = arr; } else { cols.push(arr); }
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(kept_len));
        Ok(RecordBatch::try_new_with_options(out_schema, cols, &opts)?)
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
        let mut write: BTreeSet<String> = self
            .config
            .right_value_columns
            .iter()
            .map(|c| format!("{}{}", self.config.output_prefix, c))
            .collect();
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
        let out_schema = self.build_output_schema(&src_schema);
        let side_col: Option<StringViewArray> = match &self.config.side_column {
            Some(name) => Some(batch.col_str_view(name)?),
            None => None,
        };
        let unified = self.config.side_column.is_some();
        let frame_is_right = self.config.right_table_id == Some(batch.envelope.table_id);
        let right_cols = if unified || frame_is_right {
            Some(self.cast_right_value_columns(&batch.payload)?)
        } else {
            None
        };
        let ts_arr = batch.col_i64_or_dlq(&self.config.timestamp_column)?;

        let rows = batch.num_rows();
        let num_right_vals = self.config.right_value_columns.len();
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;
        if rows == 0 {
            if is_final_slice {
                self.maybe_prune(state, ctx.watermark_ts);
            }
            return DeltaBatch::try_new(batch.envelope, RecordBatch::new_empty(out_schema), None, batch.z_weights);
        }

        let encoded_keys = encode_key_rows(&batch.payload, &key_indices)?;
        let right_tag = self.config.right_side_value.as_deref().unwrap_or("R");
        let has_mts = self.config.matched_ts_column.is_some();

        let (mut kept_indices, mut out_dlq, mut out_entries) =
            (Vec::with_capacity(rows), Vec::with_capacity(rows), Vec::new());
        let mut joined_vals: Vec<Vec<Option<f64>>> = (0..num_right_vals).map(|_| Vec::with_capacity(rows)).collect();
        let mut matched_ts: Vec<Option<i64>> = if has_mts { Vec::with_capacity(rows) } else { Vec::new() };
        let mut dir_col = state.take_blob_col(COL_DIR);
        let mut blk_col = state.take_blob_col(COL_BLK);

        let push_dirty = |r: usize, code: DlqErrorCode, kept: &mut Vec<u32>, dlq: &mut Vec<bool>, entries: &mut Vec<DlqEntry>, joined: &mut [Vec<Option<f64>>], mts: &mut Vec<Option<i64>>| {
            entries.push(DlqEntry { row_offset: kept.len() as u32, code });
            kept.push(r as u32);
            dlq.push(true);
            for col in joined.iter_mut() { col.push(None); }
            if has_mts { mts.push(None); }
        };

        let key_nulls = prepare_null_masks(&batch.payload, &key_indices);
        for r in 0..rows {
            if !batch.is_row_valid(r) {
                let code = batch.dlq_entries.iter().find(|e| e.row_offset == r as u32)
                    .map_or(DlqErrorCode::MalformedPayload, |e| e.code);
                push_dirty(r, code, &mut kept_indices, &mut out_dlq, &mut out_entries, &mut joined_vals, &mut matched_ts);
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
                let sym_eid_opt = if w > 0 {
                    Some(state.index.resolve_bytes(&self.sym_key_buf))
                } else {
                    state.index.lookup_bytes(&self.sym_key_buf)
                };
                if let Some(sym_eid) = sym_eid_opt {
                    apply_right_event(
                        state, &mut dir_col, &mut blk_col, sym_eid, ts, w,
                        &self.vals_bytes_buf, self.config.max_history_per_key, &mut self.blk_buf, &mut self.dir_buf,
                    );
                }
                ctx.filtered_rows += 1;
            } else {
                let matched = state.index.lookup_bytes(&self.sym_key_buf).and_then(|sym_eid| {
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

        state.put_blob_col(COL_DIR, dir_col);
        state.put_blob_col(COL_BLK, blk_col);
        if is_final_slice {
            self.maybe_prune(state, ctx.watermark_ts);
        }

        let kept_len = kept_indices.len();
        let base = if kept_len == 0 {
            RecordBatch::new_empty(Arc::clone(&src_schema))
        } else {
            take_record_batch(&batch.payload, &UInt32Array::from(kept_indices.clone()))?
        };
        let out_payload = self.assemble_output(&src_schema, out_schema, &base, joined_vals, matched_ts, kept_len)?;
        let out_weights = batch.z_weights.as_ref().map(|w| {
            ScalarBuffer::from(kept_indices.iter().map(|&idx| w[idx as usize]).collect::<Vec<_>>())
        });
        let mut out = DeltaBatch::try_new(batch.envelope, out_payload, build_dlq_mask(&out_dlq), out_weights)?;
        out.dlq_entries = out_entries;
        Ok(out)
    }

    fn on_watermark(&mut self, _ctx: &mut EvalContext, watermark_ts: i64, _vnode_id: u16, state: &mut VNodeState) -> Result<Vec<DeltaBatch>, CoreError> {
        self.maybe_prune(state, watermark_ts);
        Ok(Vec::new())
    }
}

fn validate_unique_non_empty(cols: &[String], label: &str) -> Result<(), PlanError> {
    if cols.is_empty() {
        return Err(PlanError::ExprEval(format!("causal_asof_join requires at least one column in {label}")));
    }
    let mut seen = BTreeSet::new();
    for col in cols {
        if col.trim().is_empty() || !seen.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!("invalid or duplicate causal_asof_join {label} column '{col}'")));
        }
    }
    Ok(())
}
