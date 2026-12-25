//! Transient `(min_ts, sym_eid)` prune index and per-symbol batched monotonic tail appends
//! for `CausalAsOfJoinCartridge`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. The prune cache is
//! strictly transient and bound to `VNodeState::state_tag()` so any snapshot restore or rollback
//! lazily rebuilds it from `VNodeState` deterministically.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::CoreError;
use deltaring_state::{VNodeBlobColumn, VNodeState};

use crate::stdlib_quant::asof_blocks::{
    alloc_block, blk_pp, decode_dir, dir_entry, encode_rec, enforce_max_history, rec_ts,
    retire_block, write_dir, DIR_ENTRY_BYTES, MAX_RECS_PER_BLOCK, SPLIT_LEFT_RECS, SYM_KEY_TAG,
};

const MAX_PRUNE_CACHE_ENTRIES: usize = 256;

/// Identity-verified transient `(min_ts, sym_eid)` ordered index per `(vnode_id, slot_id)`.
pub(crate) struct CachedAsofPrune {
    pub(crate) tag: (u64, u64),
    pub(crate) min_ts_set: BTreeSet<(i64, u32)>,
    pub(crate) rebuilds: u64,
}

/// Pending monotonic positive-weight right-side appends buffered for one `sym_eid` within a batch.
pub(crate) struct PendingSymTail {
    pub(crate) last_ts: i64,
    pub(crate) existing_recs: usize,
    pub(crate) recs: Vec<u8>,
}

/// Ensures `cache` has an entry matching `pre_tag` for `(state.vnode_id, state.slot_id)`,
/// lazily rebuilding from `dir_col` on first access or any snapshot restore / rollback.
pub(crate) fn ensure_asof_prune_cache<'a>(
    cache: &'a mut BTreeMap<(u16, u16), CachedAsofPrune>,
    state: &VNodeState,
    pre_tag: (u64, u64),
    dir_col: &VNodeBlobColumn,
) -> &'a mut CachedAsofPrune {
    let key = (state.vnode_id, state.slot_id);
    if !cache.get(&key).is_some_and(|c| c.tag == pre_tag) {
        let prev_rebuilds = cache.get(&key).map_or(0, |c| c.rebuilds);
        let mut min_ts_set = BTreeSet::new();
        if state.index.active_entities() > 0 {
            for sym_eid in 0..state.index.high_water_mark() {
                if !state.index.is_occupied(sym_eid)
                    || state.index.key_bytes(sym_eid).and_then(|b| b.first()) != Some(&SYM_KEY_TAG)
                {
                    continue;
                }
                if let Some(raw_dir) = dir_col.get_bytes(sym_eid) {
                    if raw_dir.len() >= DIR_ENTRY_BYTES {
                        min_ts_set.insert((dir_entry(raw_dir, 0).0, sym_eid));
                    }
                }
            }
        }
        if !cache.contains_key(&key) {
            while cache.len() >= MAX_PRUNE_CACHE_ENTRIES {
                cache.pop_first();
            }
        }
        cache.insert(
            key,
            CachedAsofPrune {
                tag: pre_tag,
                min_ts_set,
                rebuilds: prev_rebuilds + 1,
            },
        );
    }
    cache.get_mut(&key).expect("asof prune cache entry")
}

/// Synchronizes a symbol's `(min_ts, sym_eid)` entry inside the transient prune index.
#[inline]
pub(crate) fn sync_prune_min_ts(
    prune_set: Option<&mut BTreeSet<(i64, u32)>>,
    sym_eid: u32,
    old_min: Option<i64>,
    new_min: Option<i64>,
) {
    if old_min == new_min {
        return;
    }
    if let Some(set) = prune_set {
        if let Some(old) = old_min {
            set.remove(&(old, sym_eid));
        }
        if let Some(new) = new_min {
            set.insert((new, sym_eid));
        }
    }
}

/// Checks whether `(ts, w > 0)` can be appended to `pending_tails[sym_eid]` in strictly monotonic
/// timestamp order without touching `blk_col` yet. Returns `true` if buffered.
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_buffer_monotonic_append(
    pending: &mut BTreeMap<u32, PendingSymTail>,
    dir_col: &VNodeBlobColumn,
    blk_col: &VNodeBlobColumn,
    sym_eid: u32,
    ts: i64,
    w: i64,
    vals_bytes: &[u8],
    max_history: usize,
) -> bool {
    if w <= 0 { return false; }
    let stride = 16 + vals_bytes.len();
    if let Some(tail) = pending.get_mut(&sym_eid) {
        if ts <= tail.last_ts { return false; }
        if max_history > 0 && tail.existing_recs + (tail.recs.len() / stride) >= max_history { return false; }
        tail.last_ts = ts;
        encode_rec(ts, w, vals_bytes, &mut tail.recs);
        return true;
    }
    let (can_append, existing_recs) = match dir_col.get_bytes(sym_eid) {
        None => (true, 0usize),
        Some(raw_dir) if raw_dir.len() < DIR_ENTRY_BYTES => (true, 0usize),
        Some(raw_dir) => {
            let nblks = raw_dir.len() / DIR_ENTRY_BYTES;
            let last_eid = dir_entry(raw_dir, nblks - 1).1;
            let ok = blk_col.get_bytes(last_eid).is_some_and(|t| {
                let n = t.len() / stride;
                n > 0 && rec_ts(t, n - 1, stride) < ts
            });
            let total = if ok && max_history > 0 {
                (0..nblks).filter_map(|i| blk_col.get_bytes(dir_entry(raw_dir, i).1)).map(|b| b.len() / stride).sum()
            } else { 0 };
            (ok, total)
        }
    };
    if !can_append || (max_history > 0 && existing_recs >= max_history) { return false; }
    let mut recs = Vec::with_capacity(stride * 4);
    encode_rec(ts, w, vals_bytes, &mut recs);
    pending.insert(sym_eid, PendingSymTail { last_ts: ts, existing_recs, recs });
    true
}

/// Flushes a buffered monotonic append batch for `sym_eid` in one tail-block write (and exact
/// `SPLIT_LEFT_RECS` splits if > `MAX_RECS_PER_BLOCK`), eliminating O(B^2) arena churn.
#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_pending_tail(
    state: &mut VNodeState,
    dir_col: &mut VNodeBlobColumn,
    blk_col: &mut VNodeBlobColumn,
    sym_eid: u32,
    pending_recs: &[u8],
    stride: usize,
    max_history: usize,
    blk_buf: &mut Vec<u8>,
    dir_buf: &mut Vec<u8>,
    prune_set: Option<&mut BTreeSet<(i64, u32)>>,
) {
    if pending_recs.is_empty() {
        return;
    }
    let raw_dir = dir_col.get_bytes(sym_eid);
    let old_min = raw_dir
        .filter(|b| b.len() >= DIR_ENTRY_BYTES)
        .map(|b| dir_entry(b, 0).0);
    let mut dir = decode_dir(raw_dir);

    blk_buf.clear();
    let existing_tail_eid = if let Some(&(_, last_eid)) = dir.last() {
        if let Some(tail) = blk_col.get_bytes(last_eid) {
            blk_buf.extend_from_slice(tail);
        }
        Some(last_eid)
    } else {
        None
    };
    blk_buf.extend_from_slice(pending_recs);

    let mut slice_start = 0usize;
    let total_bytes = blk_buf.len();
    let mut dir_changed = false;

    if let Some(last_eid) = existing_tail_eid {
        let total_recs = total_bytes / stride;
        if total_recs <= MAX_RECS_PER_BLOCK {
            blk_col.write_bytes(last_eid, blk_buf);
            slice_start = total_bytes;
        } else {
            let split_bytes = SPLIT_LEFT_RECS * stride;
            blk_col.write_bytes(last_eid, &blk_buf[..split_bytes]);
            slice_start = split_bytes;
        }
    }

    while slice_start < total_bytes {
        let rem_recs = (total_bytes - slice_start) / stride;
        let take_recs = if rem_recs <= MAX_RECS_PER_BLOCK {
            rem_recs
        } else {
            SPLIT_LEFT_RECS
        };
        let end = slice_start + take_recs * stride;
        let chunk = &blk_buf[slice_start..end];
        let new_eid = alloc_block(state, blk_col, chunk);
        dir.push((rec_ts(chunk, 0, stride), new_eid));
        dir_changed = true;
        slice_start = end;
    }

    let trimmed = enforce_max_history(
        state, dir_col, blk_col, sym_eid, &mut dir, stride, max_history, dir_buf,
    );
    if dir_changed && !trimmed {
        write_dir(state, dir_col, sym_eid, &dir, dir_buf);
    }
    let new_min = dir.first().map(|&(ts, _)| ts);
    sync_prune_min_ts(prune_set, sym_eid, old_min, new_min);
}

/// Prunes ONLY symbols whose `min_ts < cutoff_ts` via the transient ordered `BTreeSet` index,
/// eliminating O(HWM) scans per batch while preserving 100% deterministic retirement order.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prune_before_cutoff_indexed(
    state: &mut VNodeState,
    dir_col: &mut VNodeBlobColumn,
    blk_col: &mut VNodeBlobColumn,
    min_ts_set: &mut BTreeSet<(i64, u32)>,
    cutoff_ts: i64,
    num_vals: usize,
    dir_buf: &mut Vec<u8>,
) {
    if min_ts_set.is_empty() || cutoff_ts == i64::MIN {
        return;
    }
    let expired: Vec<(i64, u32)> = min_ts_set.range(..(cutoff_ts, 0)).copied().collect();
    if expired.is_empty() {
        return;
    }
    let stride = 16 + num_vals * 8;
    for (old_min, sym_eid) in expired {
        min_ts_set.remove(&(old_min, sym_eid));
        let Some(raw_dir) = dir_col.get_bytes(sym_eid) else {
            continue;
        };
        let mut dir = decode_dir(Some(raw_dir));
        let mut changed = false;
        while !dir.is_empty() {
            let blk_eid = dir[0].1;
            let Some(blk) = blk_col.get_bytes(blk_eid) else {
                dir.remove(0);
                changed = true;
                continue;
            };
            let n = blk.len() / stride;
            if n == 0 || rec_ts(blk, n - 1, stride) < cutoff_ts {
                dir.remove(0);
                retire_block(state, blk_col, blk_eid);
                changed = true;
            } else {
                let keep = blk_pp(blk, stride, |rts| rts < cutoff_ts);
                if keep > 0 {
                    let trimmed = blk[keep * stride..].to_vec();
                    dir[0].0 = rec_ts(&trimmed, 0, stride);
                    blk_col.write_bytes(blk_eid, &trimmed);
                    changed = true;
                }
                break;
            }
        }
        if changed {
            write_dir(state, dir_col, sym_eid, &dir, dir_buf);
        }
        if let Some(&(new_min, _)) = dir.first() {
            min_ts_set.insert((new_min, sym_eid));
        }
    }
}

pub(crate) struct CachedAsofSchema {
    pub(crate) in_schema: SchemaRef,
    pub(crate) out_schema: SchemaRef,
    pub(crate) right_dst_indices: Vec<Option<usize>>,
    pub(crate) mts_dst_index: Option<usize>,
}

pub(crate) fn ensure_asof_schema_plan<'a>(
    cache: &'a mut Option<CachedAsofSchema>,
    src_schema: &SchemaRef,
    prefixed_right_names: &[String],
    matched_ts_column: Option<&str>,
) -> &'a CachedAsofSchema {
    let hit = cache.as_ref().is_some_and(|c| Arc::ptr_eq(&c.in_schema, src_schema));
    if !hit {
        let mut fields: Vec<Arc<Field>> = src_schema.fields().iter().cloned().collect();
        let mut right_dst_indices = Vec::with_capacity(prefixed_right_names.len());
        for name in prefixed_right_names {
            let f = Arc::new(Field::new(name, DataType::Float64, true));
            if let Some(pos) = fields.iter().position(|x| x.name() == name) {
                fields[pos] = f;
                right_dst_indices.push(Some(pos));
            } else {
                fields.push(f);
                right_dst_indices.push(None);
            }
        }
        let mts_dst_index = if let Some(ts_col) = matched_ts_column {
            let f = Arc::new(Field::new(ts_col, DataType::Int64, true));
            if let Some(pos) = fields.iter().position(|x| x.name() == ts_col) {
                fields[pos] = f;
                Some(pos)
            } else {
                fields.push(f);
                None
            }
        } else {
            None
        };
        let out_schema = Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()));
        *cache = Some(CachedAsofSchema {
            in_schema: Arc::clone(src_schema),
            out_schema,
            right_dst_indices,
            mts_dst_index,
        });
    }
    cache.as_ref().expect("asof schema cache")
}

pub(crate) fn cast_right_value_columns(
    batch: &RecordBatch,
    right_value_columns: &[String],
) -> Result<Vec<Float64Array>, CoreError> {
    let schema = batch.schema();
    let mut out = Vec::with_capacity(right_value_columns.len());
    let opts = CastOptions { safe: true, ..Default::default() };
    for name in right_value_columns {
        let idx = schema.index_of(name).map_err(|_| CoreError::ColumnNotFound(name.clone()))?;
        let src = batch.column(idx);
        let casted: ArrayRef = if src.data_type() == &DataType::Float64 {
            Arc::clone(src)
        } else {
            cast_with_options(src, &DataType::Float64, &opts)?
        };
        let arr = casted.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
            CoreError::TypeMismatch {
                column: name.clone(),
                expected: "Float64",
                actual: format!("{:?}", casted.data_type()),
            }
        })?;
        out.push(arr.clone());
    }
    Ok(out)
}

pub(crate) fn assemble_asof_output(
    plan: &CachedAsofSchema,
    base: &RecordBatch,
    joined_vals: Vec<Vec<Option<f64>>>,
    matched_ts: Vec<Option<i64>>,
    has_mts: bool,
    kept_len: usize,
) -> Result<RecordBatch, CoreError> {
    let mut cols: Vec<ArrayRef> = base.columns().to_vec();
    for (&dst_opt, vals) in plan.right_dst_indices.iter().zip(joined_vals) {
        let arr: ArrayRef = Arc::new(Float64Array::from(vals));
        if let Some(idx) = dst_opt { cols[idx] = arr; } else { cols.push(arr); }
    }
    if has_mts {
        let arr: ArrayRef = Arc::new(Int64Array::from(matched_ts));
        if let Some(idx) = plan.mts_dst_index { cols[idx] = arr; } else { cols.push(arr); }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(kept_len));
    Ok(RecordBatch::try_new_with_options(Arc::clone(&plan.out_schema), cols, &opts)?)
}

pub(crate) fn validate_unique_non_empty(cols: &[String], label: &str) -> Result<(), crate::error::PlanError> {
    if cols.is_empty() {
        return Err(crate::error::PlanError::ExprEval(format!("causal_asof_join requires at least one column in {label}")));
    }
    let mut seen = BTreeSet::new();
    for col in cols {
        if col.trim().is_empty() || !seen.insert(col.as_str()) {
            return Err(crate::error::PlanError::ExprEval(format!("invalid or duplicate causal_asof_join {label} column '{col}'")));
        }
    }
    Ok(())
}
