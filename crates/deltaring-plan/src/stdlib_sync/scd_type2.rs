//! `ScdType2Cartridge` — pure-SoA stateful Slowly Changing Dimension Type-2 interval tracker.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero per-VNode state
//! on `self`. Interval timestamps (`valid_from`, `valid_to`) derive exclusively from
//! `EvalContext.watermark_ts`, and all state lives in `VNodeState`.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use deltaring_core::{
    deterministic_hash64, CartridgeContract, CoreError, DlqEntry, DlqErrorCode, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    build_dlq_mask, encode_key_rows, encode_optional_rows, has_null_in_cols, parse_strict_config,
    prepare_null_masks, resolve_column_indices,
};
use crate::stdlib_sync::row_codec::{
    decode_emitted_rows, encode_full_rows, pack_row_blob, register_schema, unpack_row_blob,
    EmittedRowBuf, COL_ROW_BLOB,
};

const SCD2_KEY_TAG: u8 = 0x02;
const COL_ACTIVE: &str = "__scd2_active";
const COL_HASH: &str = "__scd2_hash";
const COL_VALID_FROM: &str = "__scd2_valid_from";
const COL_VAL_BLOB: &str = "__scd2_val_blob";

fn default_valid_from() -> String { "valid_from".to_string() }
fn default_valid_to() -> String { "valid_to".to_string() }
fn default_is_current() -> String { "is_current".to_string() }

/// Strict JSON configuration for `scd_type2` / `scd_type2_tracker`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScdType2Config {
    pub key_columns: Vec<String>,
    #[serde(default)]
    pub tracked_columns: Vec<String>,
    #[serde(default = "default_valid_from")]
    pub valid_from_column: String,
    #[serde(default = "default_valid_to")]
    pub valid_to_column: String,
    #[serde(default = "default_is_current")]
    pub is_current_column: String,
}

struct ScdOutBuf {
    emitted: EmittedRowBuf,
    valid_from: Vec<i64>,
    valid_to: Vec<Option<i64>>,
    is_current: Vec<bool>,
    dlq: Vec<bool>,
    entries: Vec<DlqEntry>,
    weights: Vec<i32>,
}

impl ScdOutBuf {
    fn with_capacity(cur_schema_id: u32, cap: usize) -> Self {
        Self {
            emitted: EmittedRowBuf::with_capacity(cur_schema_id, cap),
            valid_from: Vec::with_capacity(cap),
            valid_to: Vec::with_capacity(cap),
            is_current: Vec::with_capacity(cap),
            dlq: Vec::with_capacity(cap),
            entries: Vec::new(),
            weights: Vec::with_capacity(cap),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        schema_id: u32,
        row_bytes: &[u8],
        vf: i64,
        vt: Option<i64>,
        cur: bool,
        dirty: Option<DlqErrorCode>,
        weight: i32,
    ) {
        if let Some(code) = dirty {
            self.entries.push(DlqEntry { row_offset: self.emitted.len() as u32, code });
        }
        self.emitted.push(schema_id, row_bytes);
        self.valid_from.push(vf);
        self.valid_to.push(vt);
        self.is_current.push(cur);
        self.dlq.push(dirty.is_some());
        self.weights.push(weight);
    }
}

/// Pure-SoA stateful SCD Type-2 interval closer backed by `VNodeState`.
pub struct ScdType2Cartridge {
    config: ScdType2Config,
    key_buf: Vec<u8>,
    blob_buf: Vec<u8>,
}

impl ScdType2Cartridge {
    /// Validates configuration and constructs an [`ScdType2Cartridge`].
    pub fn new(config: ScdType2Config) -> Result<Self, PlanError> {
        if config.key_columns.is_empty() {
            return Err(PlanError::ExprEval("scd_type2 requires at least one key column".to_string()));
        }
        let mut seen_keys = BTreeSet::new();
        for col in &config.key_columns {
            if col.trim().is_empty() || !seen_keys.insert(col.as_str()) {
                return Err(PlanError::ExprEval(format!("invalid or duplicate scd_type2 key column '{col}'")));
            }
        }
        let mut seen_tracked = BTreeSet::new();
        for col in &config.tracked_columns {
            if col.trim().is_empty() || !seen_tracked.insert(col.as_str()) {
                return Err(PlanError::ExprEval(format!("invalid or duplicate scd_type2 tracked column '{col}'")));
            }
        }
        let scd_cols = [
            config.valid_from_column.as_str(),
            config.valid_to_column.as_str(),
            config.is_current_column.as_str(),
        ];
        if scd_cols.iter().any(|c| c.trim().is_empty()) {
            return Err(PlanError::ExprEval("scd_type2 metadata column names must be non-empty".to_string()));
        }
        if scd_cols.into_iter().collect::<BTreeSet<_>>().len() != 3 {
            return Err(PlanError::ExprEval(
                "scd_type2 valid_from, valid_to, and is_current column names must be distinct".to_string(),
            ));
        }
        Ok(Self { config, key_buf: Vec::with_capacity(64), blob_buf: Vec::with_capacity(128) })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: ScdType2Config = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn resolve_tracked_indices(&self, schema: &Schema, key_indices: &[usize]) -> Result<Vec<usize>, CoreError> {
        if self.config.tracked_columns.is_empty() {
            Ok((0..schema.fields().len()).filter(|i| !key_indices.contains(i)).collect())
        } else {
            resolve_column_indices(schema, &self.config.tracked_columns)
        }
    }

    fn attach_scd_columns(
        &self,
        payload: RecordBatch,
        valid_from: Vec<i64>,
        valid_to: Vec<Option<i64>>,
        is_current: Vec<bool>,
    ) -> Result<RecordBatch, CoreError> {
        let orig_schema = payload.schema();
        let mut fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        let mut cols: Vec<ArrayRef> = payload.columns().to_vec();

        // Explicit batch-invariant nullability: valid_from=false, valid_to=true, is_current=false.
        let additions: [(&str, Arc<Field>, ArrayRef); 3] = [
            (
                &self.config.valid_from_column,
                Arc::new(Field::new(&self.config.valid_from_column, DataType::Int64, false)),
                Arc::new(Int64Array::from(valid_from)),
            ),
            (
                &self.config.valid_to_column,
                Arc::new(Field::new(&self.config.valid_to_column, DataType::Int64, true)),
                Arc::new(Int64Array::from(valid_to)),
            ),
            (
                &self.config.is_current_column,
                Arc::new(Field::new(&self.config.is_current_column, DataType::Boolean, false)),
                Arc::new(BooleanArray::from(is_current)),
            ),
        ];

        for (name, field, arr) in additions {
            if let Some(pos) = fields.iter().position(|f| f.name() == name) {
                fields[pos] = field;
                cols[pos] = arr;
            } else {
                fields.push(field);
                cols.push(arr);
            }
        }
        let schema = Arc::new(Schema::new_with_metadata(fields, orig_schema.metadata().clone()));
        let opts = RecordBatchOptions::new().with_row_count(Some(payload.num_rows()));
        Ok(RecordBatch::try_new_with_options(schema, cols, &opts)?)
    }
}

fn missing_row_err(eid: u32) -> CoreError {
    CoreError::Arrow(ArrowError::InvalidArgumentError(format!(
        "scd_type2: active eid {eid} missing __row_blob snapshot"
    )))
}

impl OperatorCartridge for ScdType2Cartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "scd_type2",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let read: BTreeSet<String> = self
            .config
            .key_columns
            .iter()
            .chain(self.config.tracked_columns.iter())
            .cloned()
            .collect();
        let write: BTreeSet<String> = [
            self.config.valid_from_column.clone(),
            self.config.valid_to_column.clone(),
            self.config.is_current_column.clone(),
        ]
        .into_iter()
        .collect();
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let key_indices = resolve_column_indices(&src_schema, &self.config.key_columns)?;
        let tracked_indices = self.resolve_tracked_indices(&src_schema, &key_indices)?;
        let rows = batch.num_rows();

        if rows == 0 {
            let empty = self.attach_scd_columns(
                RecordBatch::new_empty(src_schema), Vec::new(), Vec::new(), Vec::new(),
            )?;
            return DeltaBatch::try_new(batch.envelope, empty, None, Some(ScalarBuffer::from(Vec::<i32>::new())));
        }

        let ts = ctx.watermark_ts;
        let cur_schema_id = register_schema(state, &src_schema)?;
        let encoded_keys = encode_key_rows(&batch.payload, &key_indices)?;
        let encoded_vals = encode_optional_rows(&batch.payload, &tracked_indices)?;
        let full_rows = encode_full_rows(&batch.payload)?;

        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut vf_col = state.take_i64_col(COL_VALID_FROM);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut out = ScdOutBuf::with_capacity(cur_schema_id, rows);

        let key_nulls = prepare_null_masks(&batch.payload, &key_indices);
        let loop_res: Result<(), CoreError> = (|| {
            for r in 0..rows {
                let full_row = full_rows.row(r);
                let full_bytes = full_row.as_ref();
                if !batch.is_row_valid(r) {
                    let code = batch
                        .dlq_entries
                        .iter()
                        .find(|e| e.row_offset == r as u32)
                        .map_or(DlqErrorCode::MalformedPayload, |e| e.code);
                    out.push(cur_schema_id, full_bytes, ts, None, false, Some(code), batch.z_weight(r));
                    continue;
                }
                if has_null_in_cols(&key_nulls, r) {
                    out.push(
                        cur_schema_id, full_bytes, ts, None, false,
                        Some(DlqErrorCode::ConstraintViolation), batch.z_weight(r),
                    );
                    continue;
                }

                let w = batch.z_weight(r);
                if w == 0 {
                    ctx.filtered_rows += 1;
                    continue;
                }
                self.key_buf.clear();
                self.key_buf.push(SCD2_KEY_TAG);
                self.key_buf.extend_from_slice(encoded_keys.row(r).as_ref());

                if w < 0 {
                    if let Some(eid) = state.index.lookup_bytes(&self.key_buf) {
                        if active_col.get(eid) != 0 {
                            let old_vf = vf_col.get(eid);
                            let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                            let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                            out.push(old_sid, old_bytes, old_vf, Some(ts), false, None, -1);

                            active_col.reset_slot(eid); hash_col.reset_slot(eid); vf_col.reset_slot(eid);
                            val_blob_col.reset_slot(eid); row_blob_col.reset_slot(eid);
                            state.index.retire_entity(eid);
                        } else {
                            ctx.filtered_rows += 1;
                        }
                    } else {
                        ctx.filtered_rows += 1;
                    }
                } else {
                    let eid = state.index.resolve_bytes(&self.key_buf);
                    active_col.ensure_capacity(eid); hash_col.ensure_capacity(eid); vf_col.ensure_capacity(eid);
                    val_blob_col.ensure_capacity(eid); row_blob_col.ensure_capacity(eid);
                    let is_active = active_col.get(eid) != 0;
                    let val_row = encoded_vals.as_ref().map(|v| v.row(r));
                    let val_bytes: &[u8] = val_row.as_ref().map_or(&[], AsRef::as_ref);
                    let next_hash = deterministic_hash64(val_bytes) as i64;
                    if !is_active {
                        pack_row_blob(cur_schema_id, full_bytes, &mut self.blob_buf);
                        active_col.write(eid, 1);
                        hash_col.write(eid, next_hash);
                        vf_col.write(eid, ts);
                        val_blob_col.write_bytes(eid, val_bytes);
                        row_blob_col.write_bytes(eid, &self.blob_buf);
                        out.push(cur_schema_id, full_bytes, ts, None, true, None, 1);
                    } else if hash_col.get(eid) == next_hash
                        && val_blob_col.get_bytes(eid) == Some(val_bytes)
                    {
                        ctx.filtered_rows += 1;
                    } else {
                        let old_vf = vf_col.get(eid);
                        let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                        let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                        out.push(old_sid, old_bytes, old_vf, Some(ts), false, None, -1);

                        pack_row_blob(cur_schema_id, full_bytes, &mut self.blob_buf);
                        hash_col.write(eid, next_hash);
                        vf_col.write(eid, ts);
                        val_blob_col.write_bytes(eid, val_bytes);
                        row_blob_col.write_bytes(eid, &self.blob_buf);

                        out.push(cur_schema_id, full_bytes, ts, None, true, None, 1);
                        ctx.synthesized_rows += 1;
                    }
                }
            }
            Ok(())
        })();

        state.put_i64_col(COL_ACTIVE, active_col);
        state.put_i64_col(COL_HASH, hash_col);
        state.put_i64_col(COL_VALID_FROM, vf_col);
        state.put_blob_col(COL_VAL_BLOB, val_blob_col);
        state.put_blob_col(COL_ROW_BLOB, row_blob_col);
        loop_res?;

        let merged = decode_emitted_rows(state, &src_schema, &out.emitted)?;
        let out_payload = self.attach_scd_columns(merged, out.valid_from, out.valid_to, out.is_current)?;
        let mut qb = DeltaBatch::try_new(
            batch.envelope, out_payload, build_dlq_mask(&out.dlq), Some(ScalarBuffer::from(out.weights)),
        )?;
        qb.dlq_entries = out.entries;
        Ok(qb)
    }
}
