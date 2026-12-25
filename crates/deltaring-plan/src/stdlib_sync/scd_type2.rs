//! `ScdType2Cartridge` — pure-SoA stateful Slowly Changing Dimension Type-2 interval tracker.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero per-VNode state
//! on `self`. Interval timestamps (`valid_from`, `valid_to`) derive exclusively from
//! `EvalContext.watermark_ts`, and all state lives in `VNodeState`.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    deterministic_hash64, CartridgeContract, CoreError, DlqEntry, DlqErrorCode, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    build_dlq_mask, parse_strict_config, resolve_column_indices, DlqCodeLookup,
};
use crate::stdlib_sync::row_cache::{
    CachedRowConverter, HybridEmitBuf, PkKeySource, SchemaRegCache,
};
use crate::stdlib_sync::row_codec::{pack_row_blob, unpack_row_blob, COL_ROW_BLOB};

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
    emitted: HybridEmitBuf,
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
            emitted: HybridEmitBuf::with_capacity(cur_schema_id, cap),
            valid_from: Vec::with_capacity(cap),
            valid_to: Vec::with_capacity(cap),
            is_current: Vec::with_capacity(cap),
            dlq: Vec::with_capacity(cap),
            entries: Vec::new(),
            weights: Vec::with_capacity(cap),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn push_input(&mut self, r: usize, vf: i64, vt: Option<i64>, cur: bool, dirty: Option<DlqErrorCode>, weight: i32) {
        if let Some(code) = dirty {
            self.entries.push(DlqEntry { row_offset: self.emitted.len() as u32, code });
        }
        self.emitted.push_input(r);
        self.valid_from.push(vf); self.valid_to.push(vt); self.is_current.push(cur);
        self.dlq.push(dirty.is_some()); self.weights.push(weight);
    }

    #[allow(clippy::too_many_arguments)]
    fn push_retracted(&mut self, sid: u32, row_bytes: &[u8], vf: i64, vt: Option<i64>, cur: bool, weight: i32) {
        self.emitted.push_retracted(sid, row_bytes);
        self.valid_from.push(vf); self.valid_to.push(vt); self.is_current.push(cur);
        self.dlq.push(false); self.weights.push(weight);
    }
}

/// Pure-SoA stateful SCD Type-2 interval closer backed by `VNodeState`.
pub struct ScdType2Cartridge {
    config: ScdType2Config,
    schema_cache: SchemaRegCache,
    key_conv: CachedRowConverter,
    val_conv: CachedRowConverter,
    full_conv: CachedRowConverter,
    scd_schema_cache: Option<(SchemaRef, SchemaRef, [Option<usize>; 3])>,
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
        Ok(Self {
            config,
            schema_cache: SchemaRegCache::default(),
            key_conv: CachedRowConverter::default(),
            val_conv: CachedRowConverter::default(),
            full_conv: CachedRowConverter::default(),
            scd_schema_cache: None,
            key_buf: Vec::with_capacity(64),
            blob_buf: Vec::with_capacity(128),
        })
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
        &mut self,
        payload: RecordBatch,
        valid_from: Vec<i64>,
        valid_to: Vec<Option<i64>>,
        is_current: Vec<bool>,
    ) -> Result<RecordBatch, CoreError> {
        let orig_schema = payload.schema();
        let hit = self
            .scd_schema_cache
            .as_ref()
            .is_some_and(|(s, _, _)| Arc::ptr_eq(s, &orig_schema));
        if !hit {
            let mut fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
            let specs = [
                (&self.config.valid_from_column, DataType::Int64, false),
                (&self.config.valid_to_column, DataType::Int64, true),
                (&self.config.is_current_column, DataType::Boolean, false),
            ];
            let mut dst = [None; 3];
            for (i, (name, dt, nullable)) in specs.into_iter().enumerate() {
                let field = Arc::new(Field::new(name, dt, nullable));
                if let Some(pos) = fields.iter().position(|f| f.name() == name) {
                    fields[pos] = field;
                    dst[i] = Some(pos);
                } else {
                    fields.push(field);
                }
            }
            let out_s = Arc::new(Schema::new_with_metadata(fields, orig_schema.metadata().clone()));
            self.scd_schema_cache = Some((Arc::clone(&orig_schema), out_s, dst));
        }
        let (_, out_schema, dst) = self.scd_schema_cache.as_ref().expect("scd schema cache");
        let mut cols: Vec<ArrayRef> = payload.columns().to_vec();
        let arrs: [ArrayRef; 3] = [
            Arc::new(Int64Array::from(valid_from)),
            Arc::new(Int64Array::from(valid_to)),
            Arc::new(BooleanArray::from(is_current)),
        ];
        for (pos_opt, arr) in dst.iter().zip(arrs) {
            if let Some(pos) = *pos_opt { cols[pos] = arr; } else { cols.push(arr); }
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(payload.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(out_schema), cols, &opts)?)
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
            name: "scd_type2", read_columns: &[], write_columns: &[],
            is_associative: false, is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let read: BTreeSet<String> = self.config.key_columns.iter().chain(&self.config.tracked_columns).cloned().collect();
        let write: BTreeSet<String> = [
            self.config.valid_from_column.clone(), self.config.valid_to_column.clone(), self.config.is_current_column.clone(),
        ].into_iter().collect();
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        let sig = format!(
            "scd_type2_v2|{:?}|{}|{}|{}",
            self.config.tracked_columns, self.config.valid_from_column,
            self.config.valid_to_column, self.config.is_current_column,
        );
        Some(OperatorStateSchema {
            slot_id: 0, operator_kind: "scd_type2".into(), key_columns: self.config.key_columns.clone(),
            state_columns: vec![
                "__scd2_active:I64".into(), "__scd2_hash:I64".into(),
                "__scd2_valid_from:I64".into(), "__scd2_val_blob:Blob".into(), "__row_blob:Blob".into(),
            ],
            config_compat_hash: deterministic_hash64(sig.as_bytes()),
        })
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
        let cur_schema_id = self.schema_cache.register_schema(state, &src_schema)?;
        let pk_source = PkKeySource::build(&batch.payload, &key_indices, &mut self.key_conv)?;
        let encoded_vals = self.val_conv.encode_optional(&batch.payload, &tracked_indices)?;
        let mut full_rows_opt = None;

        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut vf_col = state.take_i64_col(COL_VALID_FROM);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut out = ScdOutBuf::with_capacity(cur_schema_id, rows);
        let mut dlq_lookup = DlqCodeLookup::new(&batch.dlq_entries);
        let mut cap_slots = active_col.capacity_slots() as u32;
        let mut pk_stack = [0u8; 10];

        let loop_res: Result<(), CoreError> = (|| {
            for r in 0..rows {
                if !batch.is_row_valid(r) {
                    out.push_input(r, ts, None, false, Some(dlq_lookup.code_for(r)), batch.z_weight(r));
                    continue;
                }
                if pk_source.is_null(r) {
                    out.push_input(r, ts, None, false, Some(DlqErrorCode::ConstraintViolation), batch.z_weight(r));
                    continue;
                }

                let w = batch.z_weight(r);
                if w == 0 {
                    ctx.filtered_rows += 1;
                    continue;
                }
                let pk_bytes = pk_source.encode_into(SCD2_KEY_TAG, r, &mut pk_stack, &mut self.key_buf);

                if w < 0 {
                    if let Some(eid) = state.index.lookup_bytes(pk_bytes) {
                        if active_col.get(eid) != 0 {
                            let old_vf = vf_col.get(eid);
                            let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                            let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                            out.push_retracted(old_sid, old_bytes, old_vf, Some(ts), false, -1);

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
                    let eid = state.index.resolve_bytes(pk_bytes);
                    if eid >= cap_slots {
                        active_col.ensure_capacity(eid); hash_col.ensure_capacity(eid); vf_col.ensure_capacity(eid);
                        val_blob_col.ensure_capacity(eid); row_blob_col.ensure_capacity(eid);
                        cap_slots = active_col.capacity_slots() as u32;
                    }
                    let is_active = active_col.get(eid) != 0;
                    let val_row = encoded_vals.as_ref().map(|v| v.row(r));
                    let val_bytes: &[u8] = val_row.as_ref().map_or(&[], AsRef::as_ref);
                    let next_hash = deterministic_hash64(val_bytes) as i64;
                    if !is_active {
                        if full_rows_opt.is_none() {
                            full_rows_opt = Some(self.full_conv.encode_all(&batch.payload)?);
                        }
                        let full_row = full_rows_opt.as_ref().expect("full rows").row(r);
                        pack_row_blob(cur_schema_id, full_row.as_ref(), &mut self.blob_buf);
                        active_col.write(eid, 1);
                        hash_col.write(eid, next_hash);
                        vf_col.write(eid, ts);
                        val_blob_col.write_bytes(eid, val_bytes);
                        row_blob_col.write_bytes(eid, &self.blob_buf);
                        out.push_input(r, ts, None, true, None, 1);
                    } else if hash_col.get(eid) == next_hash
                        && val_blob_col.get_bytes(eid) == Some(val_bytes)
                    {
                        ctx.filtered_rows += 1;
                    } else {
                        let old_vf = vf_col.get(eid);
                        let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                        let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                        out.push_retracted(old_sid, old_bytes, old_vf, Some(ts), false, -1);

                        if full_rows_opt.is_none() {
                            full_rows_opt = Some(self.full_conv.encode_all(&batch.payload)?);
                        }
                        let full_row = full_rows_opt.as_ref().expect("full rows").row(r);
                        pack_row_blob(cur_schema_id, full_row.as_ref(), &mut self.blob_buf);
                        hash_col.write(eid, next_hash);
                        vf_col.write(eid, ts);
                        val_blob_col.write_bytes(eid, val_bytes);
                        row_blob_col.write_bytes(eid, &self.blob_buf);

                        out.push_input(r, ts, None, true, None, 1);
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

        let merged = out.emitted.finish(state, batch.payload, &mut self.schema_cache)?;
        let out_payload = self.attach_scd_columns(merged, out.valid_from, out.valid_to, out.is_current)?;
        let mut qb = DeltaBatch::try_new(
            batch.envelope, out_payload, build_dlq_mask(&out.dlq), Some(ScalarBuffer::from(out.weights)),
        )?;
        qb.dlq_entries = out.entries;
        Ok(qb)
    }
}
