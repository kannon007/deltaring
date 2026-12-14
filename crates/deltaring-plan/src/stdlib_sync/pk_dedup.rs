//! `PkDeduplicateUpsertCartridge` — pure-SoA stateful PK deduplication & DBSP `-1/+1` retraction.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero per-VNode state
//! on `self`. All state lives in `VNodeState` (`i64` paged columns + `VNodeBlobColumn`s + schema
//! registry in `meta_blobs`), surviving crash recovery and inline DDL evolution.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use deltaring_core::{
    deterministic_hash64, frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqEntry,
    DlqErrorCode,
};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    build_dlq_mask, encode_key_rows, encode_optional_rows, has_null_in_cols, parse_strict_config,
    resolve_column_indices,
};
use crate::stdlib_sync::pk_dedup_ttl::{
    ensure_pk_ttl_cache, evict_expired_pk_slots, extract_order_keys_i64, pk_dedup_state_signature,
    CachedPkTtl, COL_LAST_TS, COL_ORDER_KEY,
};
use crate::stdlib_sync::row_codec::{
    decode_emitted_rows, encode_full_rows, pack_row_blob, register_schema, unpack_row_blob,
    EmittedRowBuf, COL_ROW_BLOB,
};

const PK_DEDUP_KEY_TAG: u8 = 0x01;
const COL_ACTIVE: &str = "__pk_dedup_active";
const COL_HASH: &str = "__pk_dedup_hash";
const COL_VAL_BLOB: &str = "__pk_dedup_val_blob";
fn default_order_desc() -> bool { true }

/// Strict JSON configuration for `pk_deduplicate_upsert` / `pk_dedup_upsert`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PkDeduplicateUpsertConfig {
    pub key_columns: Vec<String>,
    #[serde(default)]
    pub value_columns: Vec<String>,
    #[serde(default)]
    pub weight_column: Option<String>,
    #[serde(default)]
    pub order_by_column: Option<String>,
    #[serde(default = "default_order_desc")]
    pub order_desc: bool,
    #[serde(default)]
    pub state_ttl: Option<i64>,
}

/// Pure-SoA stateful primary-key deduplication & upsert retraction cartridge.
pub struct PkDeduplicateUpsertCartridge {
    config: PkDeduplicateUpsertConfig,
    ttl_cache: BTreeMap<(u16, u16), CachedPkTtl>,
    key_buf: Vec<u8>,
    blob_buf: Vec<u8>,
}

impl PkDeduplicateUpsertCartridge {
    /// Validates configuration and constructs a [`PkDeduplicateUpsertCartridge`].
    pub fn new(config: PkDeduplicateUpsertConfig) -> Result<Self, PlanError> {
        if config.key_columns.is_empty() {
            return Err(PlanError::ExprEval(
                "pk_deduplicate_upsert requires at least one key column".to_string(),
            ));
        }
        let mut seen = BTreeSet::new();
        for col in &config.key_columns {
            if col.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "pk_deduplicate_upsert key column name must be non-empty".to_string(),
                ));
            }
            if !seen.insert(col.as_str()) {
                return Err(PlanError::ExprEval(format!(
                    "duplicate pk_deduplicate_upsert key column '{col}'"
                )));
            }
        }
        let mut seen_vals = BTreeSet::new();
        for col in &config.value_columns {
            if col.trim().is_empty() || !seen_vals.insert(col.as_str()) {
                return Err(PlanError::ExprEval(format!(
                    "invalid or duplicate pk_deduplicate_upsert value column '{col}'"
                )));
            }
        }
        if let Some(ref w_col) = config.weight_column {
            if w_col.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "pk_deduplicate_upsert weight_column must be non-empty".to_string(),
                ));
            }
        }
        if config.order_by_column.as_deref().is_some_and(|c| c.trim().is_empty()) {
            return Err(PlanError::ExprEval("pk_deduplicate_upsert order_by_column must be non-empty".into()));
        }
        if config.state_ttl.is_some_and(|t| t < 0) {
            return Err(PlanError::ExprEval("pk_deduplicate_upsert state_ttl must be >= 0".into()));
        }
        Ok(Self {
            config,
            ttl_cache: BTreeMap::new(),
            key_buf: Vec::with_capacity(64),
            blob_buf: Vec::with_capacity(128),
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: PkDeduplicateUpsertConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn resolve_value_indices(
        &self,
        schema: &Schema,
        key_indices: &[usize],
    ) -> Result<Vec<usize>, CoreError> {
        if self.config.value_columns.is_empty() {
            Ok((0..schema.fields().len())
                .filter(|i| !key_indices.contains(i))
                .collect())
        } else {
            resolve_column_indices(schema, &self.config.value_columns)
        }
    }

    fn attach_weight_column(
        &self,
        payload: RecordBatch,
        weights: &[i32],
    ) -> Result<RecordBatch, CoreError> {
        let Some(ref w_col) = self.config.weight_column else {
            return Ok(payload);
        };
        let orig_schema = payload.schema();
        let mut fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        let mut cols: Vec<ArrayRef> = payload.columns().to_vec();
        let w_arr: ArrayRef = Arc::new(Int32Array::from(weights.to_vec()));
        let w_field = Arc::new(Field::new(w_col, DataType::Int32, false));

        if let Some(pos) = fields.iter().position(|f| f.name() == w_col) {
            fields[pos] = w_field;
            cols[pos] = w_arr;
        } else {
            fields.push(w_field);
            cols.push(w_arr);
        }

        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            orig_schema.metadata().clone(),
        ));
        let opts = RecordBatchOptions::new().with_row_count(Some(payload.num_rows()));
        Ok(RecordBatch::try_new_with_options(schema, cols, &opts)?)
    }
}

fn missing_row_err(eid: u32) -> CoreError {
    CoreError::Arrow(ArrowError::InvalidArgumentError(format!(
        "pk_deduplicate_upsert: active eid {eid} missing __row_blob snapshot"
    )))
}

impl OperatorCartridge for PkDeduplicateUpsertCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "pk_deduplicate_upsert",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let mut read: BTreeSet<String> = self
            .config
            .key_columns
            .iter()
            .chain(self.config.value_columns.iter())
            .cloned()
            .collect();
        read.extend(self.config.order_by_column.iter().cloned());
        let write = self.config.weight_column.iter().cloned().collect();
        (read.into_iter().collect(), write)
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(pk_dedup_state_signature(&self.config))
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let key_indices = resolve_column_indices(&src_schema, &self.config.key_columns)?;
        let val_indices = self.resolve_value_indices(&src_schema, &key_indices)?;
        let order_keys = self
            .config
            .order_by_column
            .as_deref()
            .map(|c| extract_order_keys_i64(&batch.payload, c))
            .transpose()?;
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;
        let row_event_ts = if batch.envelope.watermark_ts != i64::MIN { batch.envelope.watermark_ts } else { 0 };
        let rows = batch.num_rows();

        if rows == 0 {
            if is_final_slice {
                let _ = self.on_watermark(ctx, ctx.watermark_ts, state.vnode_id, state)?;
            }
            let empty = self.attach_weight_column(RecordBatch::new_empty(src_schema), &[])?;
            return DeltaBatch::try_new(batch.envelope, empty, None, Some(ScalarBuffer::from(Vec::<i32>::new())));
        }

        let cur_schema_id = register_schema(state, &src_schema)?;
        let encoded_keys = encode_key_rows(&batch.payload, &key_indices)?;
        let encoded_vals = encode_optional_rows(&batch.payload, &val_indices)?;
        let full_rows = encode_full_rows(&batch.payload)?;

        let pre_tag = state.state_tag();
        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut order_col = self.config.order_by_column.is_some().then(|| state.take_i64_col(COL_ORDER_KEY));
        let mut last_ts_col = self.config.state_ttl.is_some().then(|| state.take_i64_col(COL_LAST_TS));
        if let Some(ref ltc) = last_ts_col {
            let _ = ensure_pk_ttl_cache(&mut self.ttl_cache, state, pre_tag, &active_col, ltc);
        }

        let mut emitted = EmittedRowBuf::with_capacity(cur_schema_id, rows);
        let mut out_dlq: Vec<bool> = Vec::with_capacity(rows);
        let mut out_entries: Vec<DlqEntry> = Vec::new();
        let mut out_weights: Vec<i32> = Vec::with_capacity(rows);
        let cache_key = (state.vnode_id, state.slot_id);

        let loop_res: Result<(), CoreError> = (|| {
            for r in 0..rows {
                let full_row = full_rows.row(r);
                let full_bytes = full_row.as_ref();
                if !batch.is_row_valid(r) {
                    let code = batch.dlq_entries.iter().find(|e| e.row_offset == r as u32)
                        .map_or(DlqErrorCode::MalformedPayload, |e| e.code);
                    out_entries.push(DlqEntry { row_offset: emitted.len() as u32, code });
                    emitted.push(cur_schema_id, full_bytes); out_dlq.push(true); out_weights.push(batch.z_weight(r));
                    continue;
                }
                let ord_val = order_keys.as_ref().map(|ks| ks[r]);
                if has_null_in_cols(&batch.payload, &key_indices, r) || ord_val.is_some_and(|v| v.is_none()) {
                    out_entries.push(DlqEntry { row_offset: emitted.len() as u32, code: DlqErrorCode::ConstraintViolation });
                    emitted.push(cur_schema_id, full_bytes); out_dlq.push(true); out_weights.push(batch.z_weight(r));
                    continue;
                }
                let w = batch.z_weight(r);
                if w == 0 { ctx.filtered_rows += 1; continue; }

                self.key_buf.clear();
                self.key_buf.push(PK_DEDUP_KEY_TAG);
                self.key_buf.extend_from_slice(encoded_keys.row(r).as_ref());

                if w < 0 {
                    let Some(eid) = state.index.lookup_bytes(&self.key_buf) else { ctx.filtered_rows += 1; continue; };
                    if active_col.get(eid) != 0 {
                        let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                        let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                        emitted.push(old_sid, old_bytes); out_dlq.push(false); out_weights.push(-1);
                        if let (Some(ref mut ltc), Some(c)) = (&mut last_ts_col, self.ttl_cache.get_mut(&cache_key)) {
                            c.ts_set.remove(&(ltc.get(eid), eid));
                            ltc.reset_slot(eid);
                        }
                        active_col.reset_slot(eid); hash_col.reset_slot(eid);
                        val_blob_col.reset_slot(eid); row_blob_col.reset_slot(eid);
                        if let Some(ref mut oc) = order_col { oc.reset_slot(eid); }
                        state.index.retire_entity(eid);
                    } else {
                        ctx.filtered_rows += 1;
                    }
                } else {
                    let eid = state.index.resolve_bytes(&self.key_buf);
                    active_col.ensure_capacity(eid); hash_col.ensure_capacity(eid);
                    val_blob_col.ensure_capacity(eid); row_blob_col.ensure_capacity(eid);
                    if let Some(ref mut oc) = order_col { oc.ensure_capacity(eid); }
                    if let Some(ref mut ltc) = last_ts_col { ltc.ensure_capacity(eid); }

                    let is_active = active_col.get(eid) != 0;
                    let val_row = encoded_vals.as_ref().map(|v| v.row(r));
                    let val_bytes: &[u8] = val_row.as_ref().map_or(&[], AsRef::as_ref);
                    let next_hash = deterministic_hash64(val_bytes) as i64;
                    let new_ord = ord_val.flatten().unwrap_or(0);

                    if !is_active {
                        pack_row_blob(cur_schema_id, full_bytes, &mut self.blob_buf);
                        active_col.write(eid, 1); hash_col.write(eid, next_hash);
                        val_blob_col.write_bytes(eid, val_bytes); row_blob_col.write_bytes(eid, &self.blob_buf);
                        if let Some(ref mut oc) = order_col { oc.write(eid, new_ord); }
                        if let (Some(ref mut ltc), Some(c)) = (&mut last_ts_col, self.ttl_cache.get_mut(&cache_key)) {
                            ltc.write(eid, row_event_ts);
                            c.ts_set.insert((row_event_ts, eid));
                        }
                        emitted.push(cur_schema_id, full_bytes); out_dlq.push(false); out_weights.push(1);
                    } else {
                        let loses_order = order_col.as_ref().is_some_and(|oc| {
                            let old_ord = oc.get(eid);
                            if self.config.order_desc { new_ord < old_ord } else { new_ord >= old_ord }
                        });
                        if loses_order || (hash_col.get(eid) == next_hash && val_blob_col.get_bytes(eid) == Some(val_bytes)) {
                            ctx.filtered_rows += 1;
                        } else {
                            let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                            let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                            emitted.push(old_sid, old_bytes); out_dlq.push(false); out_weights.push(-1);
                            pack_row_blob(cur_schema_id, full_bytes, &mut self.blob_buf);
                            hash_col.write(eid, next_hash); val_blob_col.write_bytes(eid, val_bytes);
                            row_blob_col.write_bytes(eid, &self.blob_buf);
                            if let Some(ref mut oc) = order_col { oc.write(eid, new_ord); }
                            if let (Some(ref mut ltc), Some(c)) = (&mut last_ts_col, self.ttl_cache.get_mut(&cache_key)) {
                                c.ts_set.remove(&(ltc.get(eid), eid));
                                ltc.write(eid, row_event_ts);
                                c.ts_set.insert((row_event_ts, eid));
                            }
                            emitted.push(cur_schema_id, full_bytes); out_dlq.push(false); out_weights.push(1);
                            ctx.synthesized_rows += 1;
                        }
                    }
                }
            }
            Ok(())
        })();

        if loop_res.is_ok() && is_final_slice {
            if let (Some(ttl), Some(ref mut ltc)) = (self.config.state_ttl, &mut last_ts_col) {
                evict_expired_pk_slots(
                    &mut self.ttl_cache, state, ttl, ctx.watermark_ts, self.config.order_by_column.is_some(),
                    &mut active_col, &mut hash_col, &mut val_blob_col, &mut row_blob_col, &mut order_col, ltc,
                );
            }
        }
        state.put_i64_col(COL_ACTIVE, active_col); state.put_i64_col(COL_HASH, hash_col);
        state.put_blob_col(COL_VAL_BLOB, val_blob_col); state.put_blob_col(COL_ROW_BLOB, row_blob_col);
        if let Some(oc) = order_col { state.put_i64_col(COL_ORDER_KEY, oc); }
        if let Some(ltc) = last_ts_col {
            state.put_i64_col(COL_LAST_TS, ltc);
            if let Some(c) = self.ttl_cache.get_mut(&cache_key) { c.tag = state.state_tag(); }
        }
        loop_res?;

        let merged = decode_emitted_rows(state, &src_schema, &emitted)?;
        let out_payload = self.attach_weight_column(merged, &out_weights)?;
        let mut out = DeltaBatch::try_new(batch.envelope, out_payload, build_dlq_mask(&out_dlq), Some(ScalarBuffer::from(out_weights)))?;
        out.dlq_entries = out_entries;
        Ok(out)
    }

    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        watermark_ts: i64,
        _vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        let Some(ttl) = self.config.state_ttl else { return Ok(Vec::new()); };
        if watermark_ts == i64::MIN { return Ok(Vec::new()); }
        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut order_col = self.config.order_by_column.is_some().then(|| state.take_i64_col(COL_ORDER_KEY));
        let mut last_ts_col = state.take_i64_col(COL_LAST_TS);
        evict_expired_pk_slots(
            &mut self.ttl_cache, state, ttl, watermark_ts, self.config.order_by_column.is_some(),
            &mut active_col, &mut hash_col, &mut val_blob_col, &mut row_blob_col, &mut order_col, &mut last_ts_col,
        );
        state.put_i64_col(COL_ACTIVE, active_col); state.put_i64_col(COL_HASH, hash_col);
        state.put_blob_col(COL_VAL_BLOB, val_blob_col); state.put_blob_col(COL_ROW_BLOB, row_blob_col);
        if let Some(oc) = order_col { state.put_i64_col(COL_ORDER_KEY, oc); }
        state.put_i64_col(COL_LAST_TS, last_ts_col);
        if let Some(c) = self.ttl_cache.get_mut(&(state.vnode_id, state.slot_id)) { c.tag = state.state_tag(); }
        Ok(Vec::new())
    }
}
