//! `PkDeduplicateUpsertCartridge` — pure-SoA stateful PK deduplication & DBSP `-1/+1` retraction.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero per-VNode state
//! on `self`. All state lives in `VNodeState` (`i64` paged columns + `VNodeBlobColumn`s + schema
//! registry in `meta_blobs`), surviving crash recovery and inline DDL evolution.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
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
    build_dlq_mask, parse_strict_config, resolve_column_indices, DlqCodeLookup,
};
use crate::stdlib_sync::pk_dedup_ttl::{
    ensure_pk_ttl_cache, evict_expired_pk_slots, extract_order_keys_i64, pk_dedup_state_signature,
    refresh_order_and_ttl, validate_pk_dedup_config, CachedPkTtl, COL_LAST_TS, COL_ORDER_KEY,
};
use crate::stdlib_sync::row_cache::{
    CachedRowConverter, HybridEmitBuf, PkKeySource, SchemaRegCache,
};
use crate::stdlib_sync::row_codec::{pack_row_blob, unpack_row_blob, COL_ROW_BLOB};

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
    schema_cache: SchemaRegCache,
    key_conv: CachedRowConverter,
    val_conv: CachedRowConverter,
    full_conv: CachedRowConverter,
    weight_schema_cache: Option<(SchemaRef, SchemaRef, Option<usize>)>,
    key_buf: Vec<u8>,
    blob_buf: Vec<u8>,
}

impl PkDeduplicateUpsertCartridge {
    /// Validates configuration and constructs a [`PkDeduplicateUpsertCartridge`].
    pub fn new(config: PkDeduplicateUpsertConfig) -> Result<Self, PlanError> {
        validate_pk_dedup_config(&config)?;
        Ok(Self {
            config,
            ttl_cache: BTreeMap::new(),
            schema_cache: SchemaRegCache::default(),
            key_conv: CachedRowConverter::default(),
            val_conv: CachedRowConverter::default(),
            full_conv: CachedRowConverter::default(),
            weight_schema_cache: None,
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
        &mut self,
        payload: RecordBatch,
        weights: &[i32],
    ) -> Result<RecordBatch, CoreError> {
        let Some(ref w_col) = self.config.weight_column else {
            return Ok(payload);
        };
        let orig_schema = payload.schema();
        let hit = self
            .weight_schema_cache
            .as_ref()
            .is_some_and(|(s, _, _)| Arc::ptr_eq(s, &orig_schema));
        if !hit {
            let mut fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
            let w_field = Arc::new(Field::new(w_col, DataType::Int32, false));
            let pos = fields.iter().position(|f| f.name() == w_col);
            if let Some(p) = pos { fields[p] = w_field; } else { fields.push(w_field); }
            let out_s = Arc::new(Schema::new_with_metadata(fields, orig_schema.metadata().clone()));
            self.weight_schema_cache = Some((Arc::clone(&orig_schema), out_s, pos));
        }
        let (_, out_schema, pos) = self.weight_schema_cache.as_ref().expect("weight schema cache");
        let mut cols: Vec<ArrayRef> = payload.columns().to_vec();
        let w_arr: ArrayRef = Arc::new(Int32Array::from(weights.to_vec()));
        if let Some(p) = *pos { cols[p] = w_arr; } else { cols.push(w_arr); }
        let opts = RecordBatchOptions::new().with_row_count(Some(payload.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(out_schema), cols, &opts)?)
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
        let row_event_ts = if ctx.watermark_ts != i64::MIN {
            ctx.watermark_ts
        } else if batch.envelope.watermark_ts != i64::MIN {
            batch.envelope.watermark_ts
        } else {
            0
        };
        let rows = batch.num_rows();

        if rows == 0 {
            if is_final_slice {
                let _ = self.on_watermark(ctx, ctx.watermark_ts, state.vnode_id, state)?;
            }
            let empty = self.attach_weight_column(RecordBatch::new_empty(src_schema), &[])?;
            return DeltaBatch::try_new(batch.envelope, empty, None, Some(ScalarBuffer::from(Vec::<i32>::new())));
        }

        let pre_tag = state.state_tag();
        let cur_schema_id = self.schema_cache.register_schema(state, &src_schema)?;
        let pk_source = PkKeySource::build(&batch.payload, &key_indices, &mut self.key_conv)?;
        let encoded_vals = self.val_conv.encode_optional(&batch.payload, &val_indices)?;
        let mut full_rows_opt = None;

        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut order_col = self.config.order_by_column.is_some().then(|| state.take_i64_col(COL_ORDER_KEY));
        let mut last_ts_col = self.config.state_ttl.is_some().then(|| state.take_i64_col(COL_LAST_TS));
        if let Some(ref ltc) = last_ts_col {
            let _ = ensure_pk_ttl_cache(&mut self.ttl_cache, state, pre_tag, &active_col, ltc);
        }

        let mut emitted = HybridEmitBuf::with_capacity(cur_schema_id, rows);
        let mut out_dlq: Vec<bool> = Vec::with_capacity(rows);
        let mut out_entries: Vec<DlqEntry> = Vec::new();
        let mut out_weights: Vec<i32> = Vec::with_capacity(rows);
        let mut dlq_lookup = DlqCodeLookup::new(&batch.dlq_entries);
        let cache_key = (state.vnode_id, state.slot_id);
        let mut cap_slots = active_col.capacity_slots() as u32;
        let mut pk_stack = [0u8; 10];

        let loop_res: Result<(), CoreError> = (|| {
            for r in 0..rows {
                if !batch.is_row_valid(r) {
                    out_entries.push(DlqEntry { row_offset: emitted.len() as u32, code: dlq_lookup.code_for(r) });
                    emitted.push_input(r); out_dlq.push(true); out_weights.push(batch.z_weight(r));
                    continue;
                }
                let ord_val = order_keys.as_ref().map(|ks| ks[r]);
                if pk_source.is_null(r) || ord_val.is_some_and(|v| v.is_none()) {
                    out_entries.push(DlqEntry { row_offset: emitted.len() as u32, code: DlqErrorCode::ConstraintViolation });
                    emitted.push_input(r); out_dlq.push(true); out_weights.push(batch.z_weight(r));
                    continue;
                }
                let w = batch.z_weight(r);
                if w == 0 { ctx.filtered_rows += 1; continue; }

                let pk_bytes = pk_source.encode_into(PK_DEDUP_KEY_TAG, r, &mut pk_stack, &mut self.key_buf);

                if w < 0 {
                    let Some(eid) = state.index.lookup_bytes(pk_bytes) else { ctx.filtered_rows += 1; continue; };
                    if active_col.get(eid) != 0 {
                        let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                        let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                        emitted.push_retracted(old_sid, old_bytes); out_dlq.push(false); out_weights.push(-1);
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
                    let eid = state.index.resolve_bytes(pk_bytes);
                    if eid >= cap_slots {
                        active_col.ensure_capacity(eid); hash_col.ensure_capacity(eid);
                        val_blob_col.ensure_capacity(eid); row_blob_col.ensure_capacity(eid);
                        if let Some(ref mut oc) = order_col { oc.ensure_capacity(eid); }
                        if let Some(ref mut ltc) = last_ts_col { ltc.ensure_capacity(eid); }
                        cap_slots = active_col.capacity_slots() as u32;
                    }

                    let is_active = active_col.get(eid) != 0;
                    let val_row = encoded_vals.as_ref().map(|v| v.row(r));
                    let val_bytes: &[u8] = val_row.as_ref().map_or(&[], AsRef::as_ref);
                    let next_hash = deterministic_hash64(val_bytes) as i64;
                    let new_ord = ord_val.flatten().unwrap_or(0);

                    if !is_active {
                        if full_rows_opt.is_none() {
                            full_rows_opt = Some(self.full_conv.encode_all(&batch.payload)?);
                        }
                        let full_row = full_rows_opt.as_ref().expect("full rows").row(r);
                        pack_row_blob(cur_schema_id, full_row.as_ref(), &mut self.blob_buf);
                        active_col.write(eid, 1); hash_col.write(eid, next_hash);
                        val_blob_col.write_bytes(eid, val_bytes); row_blob_col.write_bytes(eid, &self.blob_buf);
                        if let Some(ref mut oc) = order_col { oc.write(eid, new_ord); }
                        if let (Some(ref mut ltc), Some(c)) = (&mut last_ts_col, self.ttl_cache.get_mut(&cache_key)) {
                            ltc.write(eid, row_event_ts);
                            c.ts_set.insert((row_event_ts, eid));
                        }
                        emitted.push_input(r); out_dlq.push(false); out_weights.push(1);
                    } else {
                        let loses_order = order_col.as_ref().is_some_and(|oc| {
                            let old_ord = oc.get(eid);
                            if self.config.order_desc { new_ord < old_ord } else { new_ord >= old_ord }
                        });
                        if loses_order {
                            ctx.filtered_rows += 1;
                        } else if hash_col.get(eid) == next_hash && val_blob_col.get_bytes(eid) == Some(val_bytes) {
                            refresh_order_and_ttl(eid, new_ord, row_event_ts, &mut order_col, &mut last_ts_col, self.ttl_cache.get_mut(&cache_key));
                            ctx.filtered_rows += 1;
                        } else {
                            let raw_old = row_blob_col.get_bytes(eid).ok_or_else(|| missing_row_err(eid))?;
                            let (old_sid, old_bytes) = unpack_row_blob(raw_old)?;
                            emitted.push_retracted(old_sid, old_bytes); out_dlq.push(false); out_weights.push(-1);
                            if full_rows_opt.is_none() {
                                full_rows_opt = Some(self.full_conv.encode_all(&batch.payload)?);
                            }
                            let full_row = full_rows_opt.as_ref().expect("full rows").row(r);
                            pack_row_blob(cur_schema_id, full_row.as_ref(), &mut self.blob_buf);
                            hash_col.write(eid, next_hash); val_blob_col.write_bytes(eid, val_bytes);
                            row_blob_col.write_bytes(eid, &self.blob_buf);
                            refresh_order_and_ttl(eid, new_ord, row_event_ts, &mut order_col, &mut last_ts_col, self.ttl_cache.get_mut(&cache_key));
                            emitted.push_input(r); out_dlq.push(false); out_weights.push(1);
                            ctx.synthesized_rows += 1;
                        }
                    }
                }
            }
            Ok(())
        })();

        if loop_res.is_ok() && is_final_slice {
            if let (Some(ttl), Some(ref mut ltc), Some(entry)) = (
                self.config.state_ttl, &mut last_ts_col, self.ttl_cache.get_mut(&cache_key),
            ) {
                evict_expired_pk_slots(
                    entry, state, ttl, ctx.watermark_ts, self.config.order_by_column.is_some(),
                    &mut active_col, &mut hash_col, &mut val_blob_col, &mut row_blob_col, &mut order_col, ltc,
                );
            }
        }
        state.put_i64_col(COL_ACTIVE, active_col); state.put_i64_col(COL_HASH, hash_col);
        state.put_blob_col(COL_VAL_BLOB, val_blob_col); state.put_blob_col(COL_ROW_BLOB, row_blob_col);
        if let Some(oc) = order_col { state.put_i64_col(COL_ORDER_KEY, oc); }
        if let Some(ltc) = last_ts_col {
            state.put_i64_col(COL_LAST_TS, ltc);
            if loop_res.is_ok() {
                if let Some(c) = self.ttl_cache.get_mut(&cache_key) { c.tag = state.state_tag(); }
            } else {
                self.ttl_cache.remove(&cache_key);
            }
        }
        loop_res?;

        let merged = emitted.finish(state, batch.payload, &mut self.schema_cache)?;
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
        let pre_tag = state.state_tag();
        let mut active_col = state.take_i64_col(COL_ACTIVE);
        let mut hash_col = state.take_i64_col(COL_HASH);
        let mut val_blob_col = state.take_blob_col(COL_VAL_BLOB);
        let mut row_blob_col = state.take_blob_col(COL_ROW_BLOB);
        let mut order_col = self.config.order_by_column.is_some().then(|| state.take_i64_col(COL_ORDER_KEY));
        let mut last_ts_col = state.take_i64_col(COL_LAST_TS);
        let entry = ensure_pk_ttl_cache(&mut self.ttl_cache, state, pre_tag, &active_col, &last_ts_col);
        evict_expired_pk_slots(
            entry, state, ttl, watermark_ts, self.config.order_by_column.is_some(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringViewArray};
    use deltaring_core::FrameEnvelope;

    fn mk_pk_batch(wm: i64, ids: &[i64], vals: &[&str], seqs: &[i64]) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Utf8View, false),
            Field::new("seq", DataType::Int64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringViewArray::from(vals.to_vec())),
                Arc::new(Int64Array::from(seqs.to_vec())),
            ],
        )
        .unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, wm, 1, ids.len() as u32), rb, None, None).unwrap()
    }

    #[test]
    fn pk_dedup_ttl_cache_hits_across_batches_and_watermarks_without_rebuild() {
        let cfg = PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec!["val".into()],
            weight_column: None,
            order_by_column: Some("seq".into()),
            order_desc: true,
            state_ttl: Some(100),
        };
        let mut op = PkDeduplicateUpsertCartridge::new(cfg).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

        // Wave 1: builds cache ONCE (rebuilds == 1).
        op.process(&mut ctx, mk_pk_batch(100, &[1, 2, 3], &["a", "b", "c"], &[1, 1, 1]), &mut state).unwrap();
        assert_eq!(op.ttl_cache.get(&(0, 0)).unwrap().rebuilds, 1);

        // Wave 2..4 + multiple on_watermark calls MUST hit cache (rebuilds stays 1!).
        ctx.watermark_ts = 150;
        op.process(&mut ctx, mk_pk_batch(150, &[4, 5], &["d", "e"], &[1, 1]), &mut state).unwrap();
        ctx.watermark_ts = 180;
        op.process(&mut ctx, mk_pk_batch(180, &[1, 2], &["a2", "b"], &[2, 2]), &mut state).unwrap();
        op.on_watermark(&mut ctx, 210, 0, &mut state).unwrap();
        ctx.watermark_ts = 220;
        op.process(&mut ctx, mk_pk_batch(220, &[6], &["f"], &[1]), &mut state).unwrap();
        op.on_watermark(&mut ctx, 400, 0, &mut state).unwrap();
        assert_eq!(
            op.ttl_cache.get(&(0, 0)).unwrap().rebuilds,
            1,
            "TTL cache must achieve 100% hit rate across batches and watermarks without rebuilding"
        );
        assert_eq!(state.index.active_entities(), 0);

        // Swapping in a distinct VNodeState (crash recovery / rollback) MUST detect tag mismatch & rebuild.
        let mut fresh_state = VNodeState::new(0);
        ctx.watermark_ts = 500;
        op.process(&mut ctx, mk_pk_batch(500, &[99], &["z"], &[1]), &mut fresh_state).unwrap();
        assert_eq!(op.ttl_cache.get(&(0, 0)).unwrap().rebuilds, 2);
        assert_eq!(fresh_state.index.active_entities(), 1);
    }

    #[test]
    fn pk_dedup_equal_value_newer_row_advances_order_col_and_refreshes_ttl() {
        // 1) order_desc = true (latest seq wins) + state_ttl = 100
        let cfg = PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec!["val".into()],
            weight_column: None,
            order_by_column: Some("seq".into()),
            order_desc: true,
            state_ttl: Some(100),
        };
        let mut op = PkDeduplicateUpsertCartridge::new(cfg).unwrap();
        let mut state = VNodeState::new(0);
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

        // Insert (id=1, val="A", seq=10) at wm=100 -> emitted (+1).
        let out1 = op.process(&mut ctx, mk_pk_batch(100, &[1], &["A"], &[10]), &mut state).unwrap();
        assert_eq!(out1.num_rows(), 1);

        // Equal-value NEWER row (id=1, val="A", seq=20) at wm=180 -> filtered, MUST advance order_col=20 & last_ts=180!
        ctx.watermark_ts = 180;
        let out2 = op.process(&mut ctx, mk_pk_batch(180, &[1], &["A"], &[20]), &mut state).unwrap();
        assert_eq!(out2.num_rows(), 0);
        assert_eq!(ctx.filtered_rows, 1);

        // Out-of-order stale row (id=1, val="STALE", seq=15) -> 15 < 20 MUST be rejected!
        ctx.watermark_ts = 190;
        let out3 = op.process(&mut ctx, mk_pk_batch(190, &[1], &["STALE"], &[15]), &mut state).unwrap();
        assert_eq!(out3.num_rows(), 0, "stale seq=15 must NOT overwrite newer equal-value seq=20");
        assert_eq!(ctx.filtered_rows, 2);

        // Watermark 220 (cutoff=120): original last_ts=100 would have expired, refreshed last_ts=180 stays alive!
        op.on_watermark(&mut ctx, 220, 0, &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 1, "refreshed TTL must keep active key alive at wm=220");

        // Watermark 285 (cutoff=185 >= 180): now evicts cleanly.
        op.on_watermark(&mut ctx, 285, 0, &mut state).unwrap();
        assert_eq!(state.index.active_entities(), 0);

        // 2) order_desc = false (earliest seq wins): equal-value earlier seq=5 lowers order_col so seq=7 loses.
        let cfg_asc = PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec!["val".into()],
            weight_column: None,
            order_by_column: Some("seq".into()),
            order_desc: false,
            state_ttl: None,
        };
        let mut op_asc = PkDeduplicateUpsertCartridge::new(cfg_asc).unwrap();
        let mut st_asc = VNodeState::new(0);
        let mut ctx_asc = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
        op_asc.process(&mut ctx_asc, mk_pk_batch(100, &[1], &["A"], &[10]), &mut st_asc).unwrap();
        let eq_early = op_asc.process(&mut ctx_asc, mk_pk_batch(100, &[1], &["A"], &[5]), &mut st_asc).unwrap();
        assert_eq!(eq_early.num_rows(), 0);
        let mid_loser = op_asc.process(&mut ctx_asc, mk_pk_batch(100, &[1], &["BAD"], &[7]), &mut st_asc).unwrap();
        assert_eq!(mid_loser.num_rows(), 0, "seq=7 must lose against updated order_col=5");
    }
}
