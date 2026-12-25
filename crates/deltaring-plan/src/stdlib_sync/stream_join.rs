//! Symmetric DBSP 1-to-Many `StreamJoinCartridge` backed by `Mode B` (`StateStore` + Bloom).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero per-VNode
//! business state on `self`. Sequential bilinear update-and-probe guarantees 100% byte-identical
//! output across `batch=64` and `batch=16,384` and exact Epoch Iron Ledger conservation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::SchemaRef;
use deltaring_core::{frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqErrorCode};
use deltaring_ring::{EvalContext, OperatorCartridge, OperatorStateSchema};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    build_dlq_mask, has_null_in_cols, parse_strict_config, prepare_null_masks,
    resolve_column_indices, DlqCodeLookup,
};
use crate::stdlib_sync::row_cache::{CachedRowConverter, SchemaRegCache};
use crate::stdlib_sync::stream_join_cache::{
    commit_and_reinsert_vnode_handles, overlay_get, overlay_visit_prefix_paged,
    prepare_schema_update, take_or_load_vnode_handles, CachedVNodeHandles, EmitAcc,
    LocalModeBOverlay,
};
use crate::stdlib_sync::stream_join_codec::{
    append_bloom_delta_key, assemble_joined_batch, build_configured_right_schema,
    decode_nullable_rows, derive_left_target_schema, encode_join_prefix, encode_join_row_key,
    extract_projected_schema, pack_weighted_row, resolve_validated_join_schemas,
    unpack_weighted_row, validate_unique_non_empty, CachedJoinSchemas, NullableEmittedRowBuf,
    META_BLOOM_LEFT_DELTA, META_BLOOM_RIGHT_DELTA, SIDE_LEFT, SIDE_RIGHT,
};
pub use crate::stdlib_sync::stream_join_ttl::StreamJoinType;
use crate::stdlib_sync::stream_join_ttl::{
    evict_expired_stream_join_ttl, probe_left_join_row, read_rcnt, stage_ttl_index_mutation,
    stream_join_state_signature, update_right_distinct_rcnt,
};

const MAX_BLOOM_BITS_PER_VNODE: usize = 16_777_216;
pub const DEFAULT_MAX_EMIT_ROWS_PER_BATCH: usize = 1_000_000;
pub const DEFAULT_MAX_EMIT_BYTES_PER_BATCH: usize = 64 * 1024 * 1024;
fn default_output_prefix() -> String { "right_".to_string() }
fn default_bloom_bits_per_vnode() -> usize { 16_384 }
fn default_max_emit_rows_per_batch() -> usize { DEFAULT_MAX_EMIT_ROWS_PER_BATCH }
fn default_max_emit_bytes_per_batch() -> usize { DEFAULT_MAX_EMIT_BYTES_PER_BATCH }

/// Strict JSON configuration for `stream_join` / `wide_stream_join`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamJoinConfig {
    pub key_columns: Vec<String>,
    pub left_pk_columns: Vec<String>,
    pub right_pk_columns: Vec<String>,
    pub right_value_columns: Vec<String>,
    #[serde(default)]
    pub right_value_types: Vec<String>,
    #[serde(default = "default_output_prefix")]
    pub output_prefix: String,
    #[serde(default)]
    pub right_table_id: Option<u32>,
    #[serde(default)]
    pub side_column: Option<String>,
    #[serde(default)]
    pub right_side_value: Option<String>,
    #[serde(default = "default_bloom_bits_per_vnode")]
    pub bloom_bits_per_vnode: usize,
    #[serde(default = "default_max_emit_rows_per_batch")]
    pub max_emit_rows_per_batch: usize,
    #[serde(default = "default_max_emit_bytes_per_batch")]
    pub max_emit_bytes_per_batch: usize,
    #[serde(default)]
    pub join_type: StreamJoinType,
    #[serde(default)]
    pub state_ttl: Option<i64>,
}

#[derive(Default)]
struct StreamJoinConvs {
    schema_cache: SchemaRegCache,
    right_decode_cache: SchemaRegCache,
    join_schemas_cache: Option<CachedJoinSchemas>,
    key_conv_l: CachedRowConverter,
    key_conv_r: CachedRowConverter,
    l_pk_conv: CachedRowConverter,
    r_pk_conv: CachedRowConverter,
    r_val_conv: CachedRowConverter,
    full_conv: CachedRowConverter,
}

/// Symmetric DBSP 1-to-many wide-table stream join cartridge (`Mode B` + `PrefixBloomFilter`).
pub struct StreamJoinCartridge {
    config: StreamJoinConfig,
    configured_right_val_schema: Option<SchemaRef>,
    vnode_cache: BTreeMap<(u16, u16), CachedVNodeHandles>,
    convs: StreamJoinConvs,
    own_key_buf: Vec<u8>,
    opp_prefix_buf: Vec<u8>,
    rcnt_key_buf: Vec<u8>,
    val_buf: Vec<u8>,
    l_new_bloom_keys: Vec<u8>,
    r_new_bloom_keys: Vec<u8>,
}

impl StreamJoinCartridge {
    /// Validates configuration and constructs a [`StreamJoinCartridge`].
    pub fn new(config: StreamJoinConfig) -> Result<Self, PlanError> {
        validate_unique_non_empty(&config.key_columns, "key_columns")?;
        validate_unique_non_empty(&config.left_pk_columns, "left_pk_columns")?;
        validate_unique_non_empty(&config.right_pk_columns, "right_pk_columns")?;
        validate_unique_non_empty(&config.right_value_columns, "right_value_columns")?;
        let configured_right_val_schema = build_configured_right_schema(&config.right_value_columns, &config.right_value_types)
            .map_err(PlanError::ExprEval)?;
        if config.output_prefix.trim().is_empty() || config.side_column.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(PlanError::ExprEval("stream_join output_prefix and side_column must be non-empty".into()));
        }
        if config.right_table_id.is_none() && config.side_column.is_none() {
            return Err(PlanError::ExprEval("stream_join requires right_table_id or side_column".into()));
        }
        if config.bloom_bits_per_vnode == 0 || config.bloom_bits_per_vnode > MAX_BLOOM_BITS_PER_VNODE {
            return Err(PlanError::ExprEval(format!("stream_join bloom_bits_per_vnode must be in 1..={MAX_BLOOM_BITS_PER_VNODE}")));
        }
        if config.max_emit_rows_per_batch == 0 || config.max_emit_bytes_per_batch == 0 || config.state_ttl.is_some_and(|t| t < 0) {
            return Err(PlanError::ExprEval("stream_join budgets must be >= 1 and state_ttl >= 0".into()));
        }
        Ok(Self {
            config, configured_right_val_schema, vnode_cache: BTreeMap::new(), convs: StreamJoinConvs::default(),
            own_key_buf: Vec::with_capacity(128), opp_prefix_buf: Vec::with_capacity(96),
            rcnt_key_buf: Vec::with_capacity(96), val_buf: Vec::with_capacity(160),
            l_new_bloom_keys: Vec::with_capacity(256), r_new_bloom_keys: Vec::with_capacity(256),
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: StreamJoinConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id, kind: node.operator_kind.clone(), reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }
}

impl OperatorCartridge for StreamJoinCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "stream_join", read_columns: &[], write_columns: &[],
            is_associative: false, is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let mut read: BTreeSet<String> = self.config.key_columns.iter().cloned().collect();
        read.extend(self.config.left_pk_columns.iter().cloned());
        read.extend(self.config.right_pk_columns.iter().cloned());
        read.extend(self.config.right_value_columns.iter().cloned());
        read.extend(self.config.side_column.iter().cloned());
        let write: BTreeSet<String> = self.config.right_value_columns.iter()
            .map(|c| format!("{}{}", self.config.output_prefix, c)).collect();
        (read.into_iter().collect(), write.into_iter().collect())
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(stream_join_state_signature(&self.config))
    }

    fn process(&mut self, ctx: &mut EvalContext, batch: DeltaBatch, state: &mut VNodeState) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let key_indices = resolve_column_indices(&src_schema, &self.config.key_columns)?;
        let unified = self.config.side_column.is_some();
        let frame_is_right = self.config.right_table_id == Some(batch.envelope.table_id);

        let side_col: Option<StringViewArray> = self.config.side_column.as_deref().map(|n| batch.col_str_view(n)).transpose()?;
        let left_pk_idx = (unified || !frame_is_right)
            .then(|| resolve_column_indices(&src_schema, &self.config.left_pk_columns)).transpose()?;
        let (right_pk_idx, right_val_idx) = if unified || frame_is_right {
            (Some(resolve_column_indices(&src_schema, &self.config.right_pk_columns)?),
             Some(resolve_column_indices(&src_schema, &self.config.right_value_columns)?))
        } else { (None, None) };

        let cur_rvs = right_val_idx.as_ref().map(|i| extract_projected_schema(&src_schema, i));
        let cur_ls = (unified || !frame_is_right).then_some(src_schema.as_ref());
        let mut handles = take_or_load_vnode_handles(&mut self.vnode_cache, state, self.config.bloom_bits_per_vnode)?;
        let pending_left_schema = prepare_schema_update(&mut handles.left_schema, cur_ls)?;
        let pending_right_schema = prepare_schema_update(&mut handles.right_val_schema, cur_rvs.as_deref())?;
        let effective_rvs = handles.right_val_schema.as_ref().or(self.configured_right_val_schema.as_ref());
        let left_target_schema = derive_left_target_schema(handles.left_schema.as_ref(), &src_schema, &key_indices, unified, frame_is_right);
        let has_join_schemas = effective_rvs.map(|rvs| {
            resolve_validated_join_schemas(&mut self.convs.join_schemas_cache, &left_target_schema, rvs, &self.config.output_prefix).map(|_| ())
        }).transpose()?.is_some();
        let is_final_slice = (batch.envelope.flags & frame_flags::PARTIAL_SLICE) == 0;
        let row_event_ts = if batch.envelope.watermark_ts != i64::MIN { batch.envelope.watermark_ts } else { 0 };
        let rows = batch.num_rows();
        if rows == 0 {
            let empty_left = RecordBatch::new_empty(Arc::clone(&left_target_schema));
            let js = has_join_schemas.then(|| self.convs.join_schemas_cache.as_ref().expect("cached"));
            let out_payload = assemble_joined_batch(state, empty_left, js, None, &NullableEmittedRowBuf::with_capacity(0), &mut self.convs.right_decode_cache)?;
            let out = DeltaBatch::try_new(batch.envelope, out_payload, None, Some(ScalarBuffer::from(Vec::<i32>::new())))?;
            commit_and_reinsert_vnode_handles(&mut self.vnode_cache, state, handles, &[], &[], false, pending_left_schema, pending_right_schema);
            if is_final_slice { if let Some(ttl) = self.config.state_ttl { evict_expired_stream_join_ttl(state, self.config.join_type, ttl, ctx.watermark_ts)?; } }
            return Ok(out);
        }

        let src_sid = (unified || !frame_is_right)
            .then(|| self.convs.schema_cache.register_schema(state, &src_schema))
            .transpose()?;
        let left_target_sid = handles.left_schema.as_ref()
            .map(|ls| self.convs.schema_cache.register_schema(state, ls))
            .transpose()?.or(src_sid);
        let right_target_sid = handles.right_val_schema.as_ref()
            .map(|rvs| self.convs.schema_cache.register_schema(state, rvs))
            .transpose()?;
        let right_val_sid = cur_rvs.as_ref().and(right_target_sid);

        let key_conv = if !unified && frame_is_right { &mut self.convs.key_conv_r } else { &mut self.convs.key_conv_l };
        let enc_keys = key_conv.encode_cols(&batch.payload, &key_indices)?;
        let enc_l_pks = left_pk_idx.as_ref().map(|i| self.convs.l_pk_conv.encode_cols(&batch.payload, i)).transpose()?;
        let enc_r_pks = right_pk_idx.as_ref().map(|i| self.convs.r_pk_conv.encode_cols(&batch.payload, i)).transpose()?;
        let enc_r_vals = right_val_idx.as_ref().map(|i| self.convs.r_val_conv.encode_cols(&batch.payload, i)).transpose()?;
        let full_rows = (unified || !frame_is_right).then(|| self.convs.full_conv.encode_all(&batch.payload)).transpose()?;
        let key_nulls = prepare_null_masks(&batch.payload, &key_indices);
        let (lpk_nulls, rpk_nulls) = (
            left_pk_idx.as_deref().map(|i| prepare_null_masks(&batch.payload, i)),
            right_pk_idx.as_deref().map(|i| prepare_null_masks(&batch.payload, i)),
        );

        let (vnode, slot) = (state.vnode_id, state.slot_id);
        let store = state.ensure_mode_b();
        self.l_new_bloom_keys.clear();
        self.r_new_bloom_keys.clear();
        let mut local_overlay: LocalModeBOverlay = BTreeMap::new();
        let (mut delta_filtered, mut delta_synthesized) = (0u64, 0u64);
        let right_tag = self.config.right_side_value.as_deref().unwrap_or("R");
        let mut dlq_lookup = DlqCodeLookup::new(&batch.dlq_entries);
        let mut acc = EmitAcc::with_capacity(
            rows.min(self.config.max_emit_rows_per_batch),
            self.config.max_emit_rows_per_batch,
            self.config.max_emit_bytes_per_batch,
        );

        for r in 0..rows {
            let full_row = full_rows.as_ref().map(|fr| fr.row(r));
            let dlq_left_opt = src_sid.zip(full_row.as_ref().map(AsRef::as_ref));
            let row_is_right_hint = frame_is_right
                || side_col.as_ref().is_some_and(|s| !s.is_null(r) && s.value(r) == right_tag);
            let r_val_row = enc_r_vals.as_ref().map(|rv| rv.row(r));
            let dlq_right_opt = if row_is_right_hint { right_val_sid.zip(r_val_row.as_ref().map(AsRef::as_ref)) } else { None };
            if !batch.is_row_valid(r) {
                acc.push_dlq(dlq_lookup.code_for(r), dlq_left_opt, dlq_right_opt, batch.z_weight(r))?;
                continue;
            }
            let is_right = if let Some(ref s_arr) = side_col {
                if s_arr.is_null(r) {
                    acc.push_dlq(DlqErrorCode::ConstraintViolation, dlq_left_opt, None, batch.z_weight(r))?;
                    continue;
                }
                frame_is_right || s_arr.value(r) == right_tag
            } else {
                frame_is_right
            };
            let active_pk_nulls = if is_right { rpk_nulls.as_deref().expect("right pks") } else { lpk_nulls.as_deref().expect("left pks") };
            if has_null_in_cols(&key_nulls, r) || has_null_in_cols(active_pk_nulls, r) {
                acc.push_dlq(DlqErrorCode::ConstraintViolation, dlq_left_opt, dlq_right_opt, batch.z_weight(r))?;
                continue;
            }
            let w_in = batch.z_weight(r);
            if w_in == 0 { delta_filtered += 1; continue; }

            let jk_row = enc_keys.row(r);
            let join_key = jk_row.as_ref();
            let (own_side, opp_side, own_sid, own_row_bytes, pk_row) = if is_right {
                (SIDE_RIGHT, SIDE_LEFT, right_val_sid.expect("r_sid"), r_val_row.as_ref().expect("r_vals").as_ref(), enc_r_pks.as_ref().expect("r_pks").row(r))
            } else {
                (SIDE_LEFT, SIDE_RIGHT, src_sid.expect("l_sid"), full_row.as_ref().expect("full_row").as_ref(), enc_l_pks.as_ref().expect("l_pks").row(r))
            };

            encode_join_row_key(own_side, join_key, pk_row.as_ref(), &mut self.own_key_buf);
            let old_w = match overlay_get(&local_overlay, store.as_ref(), vnode, slot, &self.own_key_buf)? {
                Some(raw) => unpack_weighted_row(&raw)?.0,
                None => 0,
            };
            let new_w = old_w.saturating_add(i64::from(w_in));
            if new_w == 0 {
                local_overlay.insert(self.own_key_buf.clone(), None);
            } else {
                pack_weighted_row(new_w, own_sid, own_row_bytes, &mut self.val_buf);
                local_overlay.insert(self.own_key_buf.clone(), Some(self.val_buf.clone()));
                let (bloom, new_keys) = if is_right {
                    (&mut handles.r_bloom, &mut self.r_new_bloom_keys)
                } else {
                    (&mut handles.l_bloom, &mut self.l_new_bloom_keys)
                };
                if !bloom.may_contain(join_key) {
                    bloom.insert(join_key);
                    append_bloom_delta_key(new_keys, join_key);
                }
            }
            if self.config.state_ttl.is_some() {
                stage_ttl_index_mutation(
                    &mut local_overlay, store.as_ref(), vnode, slot, &self.own_key_buf, new_w, row_event_ts,
                )?;
            }

            let opp_may_exist = if is_right { handles.l_bloom.may_contain(join_key) } else { handles.r_bloom.may_contain(join_key) };
            let matched = if self.config.join_type == StreamJoinType::Left {
                let rcnt_trans = if is_right {
                    update_right_distinct_rcnt(&mut local_overlay, store.as_ref(), vnode, slot, join_key, old_w, new_w, &mut self.rcnt_key_buf)?
                } else {
                    let cur = read_rcnt(&local_overlay, store.as_ref(), vnode, slot, join_key, &mut self.rcnt_key_buf)?;
                    (cur, cur)
                };
                probe_left_join_row(
                    &local_overlay, store.as_ref(), vnode, slot, is_right, opp_may_exist, join_key,
                    own_sid, own_row_bytes, w_in, (old_w, new_w), rcnt_trans, &mut self.opp_prefix_buf, &mut acc,
                )?
            } else {
                let mut m = 0u64;
                if opp_may_exist {
                    encode_join_prefix(opp_side, join_key, &mut self.opp_prefix_buf);
                    overlay_visit_prefix_paged(&local_overlay, store.as_ref(), vnode, slot, &self.opp_prefix_buf, |_, raw_opp| {
                        let (w_opp, opp_sid, opp_bytes) = unpack_weighted_row(raw_opp)?;
                        if w_opp == 0 { return Ok(()); }
                        let out_w = i64::from(w_in).saturating_mul(w_opp).clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32;
                        if out_w == 0 { return Ok(()); }
                        if is_right { acc.push_match(opp_sid, opp_bytes, own_sid, own_row_bytes, out_w)?; }
                        else { acc.push_match(own_sid, own_row_bytes, opp_sid, opp_bytes, out_w)?; }
                        m += 1;
                        Ok(())
                    })?;
                }
                m
            };
            if matched == 0 { delta_filtered += 1; } else if matched > 1 { delta_synthesized += matched - 1; }
        }

        let left_batch = decode_nullable_rows(
            state, &left_target_schema, &left_target_schema, left_target_sid, &acc.left, &mut self.convs.schema_cache,
        )?;
        let js = has_join_schemas.then(|| self.convs.join_schemas_cache.as_ref().expect("cached"));
        let out_payload = assemble_joined_batch(
            state, left_batch, js, right_target_sid, &acc.right, &mut self.convs.right_decode_cache,
        )?;
        let mut out = DeltaBatch::try_new(batch.envelope, out_payload, build_dlq_mask(&acc.dlq), Some(ScalarBuffer::from(acc.weights)))?;
        out.dlq_entries = acc.entries;

        if !local_overlay.is_empty() {
            let mutations: Vec<(&[u8], Option<&[u8]>)> = local_overlay.iter().map(|(k, v)| (k.as_slice(), v.as_deref())).collect();
            store.write_batch(vnode, slot, &mutations)?;
        }
        commit_and_reinsert_vnode_handles(
            &mut self.vnode_cache, state, handles, &self.l_new_bloom_keys, &self.r_new_bloom_keys,
            false, pending_left_schema, pending_right_schema,
        );
        if is_final_slice {
            if let Some(ttl) = self.config.state_ttl {
                evict_expired_stream_join_ttl(state, self.config.join_type, ttl, ctx.watermark_ts)?;
            }
        }
        ctx.filtered_rows += delta_filtered;
        ctx.synthesized_rows += delta_synthesized;
        Ok(out)
    }

    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        watermark_ts: i64,
        _vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        let has_bloom_delta = state.get_meta_blob(META_BLOOM_LEFT_DELTA).is_some_and(|b| !b.is_empty())
            || state.get_meta_blob(META_BLOOM_RIGHT_DELTA).is_some_and(|b| !b.is_empty());
        if has_bloom_delta {
            let handles = take_or_load_vnode_handles(&mut self.vnode_cache, state, self.config.bloom_bits_per_vnode)?;
            commit_and_reinsert_vnode_handles(&mut self.vnode_cache, state, handles, &[], &[], true, None, None);
        }
        if let Some(ttl) = self.config.state_ttl {
            evict_expired_stream_join_ttl(state, self.config.join_type, ttl, watermark_ts)?;
        }
        Ok(Vec::new())
    }
}
