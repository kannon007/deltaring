//! Identity-verified transient VNode hot cache and local batch overlay helpers for `StreamJoinCartridge`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Uses a take-and-reinsert protocol keyed by `(vnode_id, slot_id)` and verified against BOTH
//! `VNodeState::get_scalar_i64("__sj_gen")` and `Arc::ptr_eq` on all four `meta_blobs` handles so
//! cache hits cannot alias across distinct `VNodeState` instances sharing equal generation counters.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use deltaring_core::{CoreError, DlqEntry, DlqErrorCode};
use deltaring_state::{next_prefix_bound, PrefixBloomFilter, StateStore, VNodeState};

use crate::stdlib_sync::row_codec::{decode_schema_json, encode_schema_json};
use crate::stdlib_sync::stream_join_codec::{
    load_bloom_with_delta, save_bloom, NullableEmittedRowBuf, META_BLOOM_LEFT,
    META_BLOOM_LEFT_DELTA, META_BLOOM_RIGHT, META_BLOOM_RIGHT_DELTA, META_LEFT_SCHEMA,
    META_RIGHT_VAL_SCHEMA,
};

/// Monotonic per-VNode generation scalar persisted in `VNodeState::scalars_i64`.
pub(crate) const SCALAR_SJ_GEN: &str = "__sj_gen";
const MAX_VNODE_CACHE_ENTRIES: usize = 256;

/// Per-batch local Mode-B write buffer flushed atomically only after output assembly succeeds.
pub(crate) type LocalModeBOverlay = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

const STREAM_JOIN_SCAN_PAGE_ITEMS: usize = 256;
const STREAM_JOIN_SCAN_PAGE_BYTES: usize = 2 * 1024 * 1024;

/// Transient in-RAM handles mirrored from `VNodeState::meta_blobs` for steady-state batches.
pub(crate) struct CachedVNodeHandles {
    pub(crate) gen: i64,
    pub(crate) needs_gen_init: bool,
    pub(crate) l_bloom: PrefixBloomFilter,
    pub(crate) r_bloom: PrefixBloomFilter,
    pub(crate) l_delta_buf: Vec<u8>,
    pub(crate) r_delta_buf: Vec<u8>,
    pub(crate) left_schema: Option<SchemaRef>,
    pub(crate) right_val_schema: Option<SchemaRef>,
    pub(crate) l_bloom_blob: Option<Arc<[u8]>>,
    pub(crate) r_bloom_blob: Option<Arc<[u8]>>,
    pub(crate) l_delta_blob: Option<Arc<[u8]>>,
    pub(crate) r_delta_blob: Option<Arc<[u8]>>,
    pub(crate) left_schema_blob: Option<Arc<[u8]>>,
    pub(crate) right_val_schema_blob: Option<Arc<[u8]>>,
}

#[inline]
fn arc_opt_ptr_eq(a: Option<&Arc<[u8]>>, b: Option<&Arc<[u8]>>) -> bool {
    match (a, b) {
        (Some(x), Some(y)) => Arc::ptr_eq(x, y),
        (None, None) => true,
        _ => false,
    }
}

/// Removes any cached entry for `(vnode_id, slot_id)` upfront (so early errors evict rather than
/// leaving torn RAM state). On generation AND `Arc::ptr_eq` meta-blob match, returns the cached
/// handles without touching `state.meta_blobs`; otherwise reloads without mutating `state`.
pub(crate) fn take_or_load_vnode_handles(
    cache: &mut BTreeMap<(u16, u16), CachedVNodeHandles>,
    state: &VNodeState,
    min_bits: usize,
) -> Result<CachedVNodeHandles, CoreError> {
    let cache_key = (state.vnode_id, state.slot_id);
    let state_gen = state.get_scalar_i64(SCALAR_SJ_GEN);
    if let Some(cached) = cache.remove(&cache_key) {
        if state_gen == Some(cached.gen)
            && !cached.needs_gen_init
            && arc_opt_ptr_eq(cached.l_bloom_blob.as_ref(), state.get_meta_blob_arc(META_BLOOM_LEFT))
            && arc_opt_ptr_eq(cached.r_bloom_blob.as_ref(), state.get_meta_blob_arc(META_BLOOM_RIGHT))
            && arc_opt_ptr_eq(cached.l_delta_blob.as_ref(), state.get_meta_blob_arc(META_BLOOM_LEFT_DELTA))
            && arc_opt_ptr_eq(cached.r_delta_blob.as_ref(), state.get_meta_blob_arc(META_BLOOM_RIGHT_DELTA))
            && arc_opt_ptr_eq(cached.left_schema_blob.as_ref(), state.get_meta_blob_arc(META_LEFT_SCHEMA))
            && arc_opt_ptr_eq(cached.right_val_schema_blob.as_ref(), state.get_meta_blob_arc(META_RIGHT_VAL_SCHEMA))
        {
            return Ok(cached);
        }
    }

    let (l_bloom, l_delta_buf) = load_bloom_with_delta(state, META_BLOOM_LEFT, META_BLOOM_LEFT_DELTA, min_bits)?;
    let (r_bloom, r_delta_buf) = load_bloom_with_delta(state, META_BLOOM_RIGHT, META_BLOOM_RIGHT_DELTA, min_bits)?;
    let left_schema = load_meta_schema(state, META_LEFT_SCHEMA)?;
    let right_val_schema = load_meta_schema(state, META_RIGHT_VAL_SCHEMA)?;
    let (gen, needs_gen_init) = match state_gen {
        Some(existing) => (existing, false),
        None => (1, true),
    };

    Ok(CachedVNodeHandles {
        gen,
        needs_gen_init,
        l_bloom,
        r_bloom,
        l_delta_buf,
        r_delta_buf,
        left_schema,
        right_val_schema,
        l_bloom_blob: state.get_meta_blob_arc(META_BLOOM_LEFT).cloned(),
        r_bloom_blob: state.get_meta_blob_arc(META_BLOOM_RIGHT).cloned(),
        l_delta_blob: state.get_meta_blob_arc(META_BLOOM_LEFT_DELTA).cloned(),
        r_delta_blob: state.get_meta_blob_arc(META_BLOOM_RIGHT_DELTA).cloned(),
        left_schema_blob: state.get_meta_blob_arc(META_LEFT_SCHEMA).cloned(),
        right_val_schema_blob: state.get_meta_blob_arc(META_RIGHT_VAL_SCHEMA).cloned(),
    })
}

/// Encodes a changed schema into a pending `Arc<[u8]>` blob and updates `slot` without mutating
/// `state.meta_blobs` until commit.
pub(crate) fn prepare_schema_update(
    slot: &mut Option<SchemaRef>,
    current: Option<&Schema>,
) -> Result<Option<Arc<[u8]>>, CoreError> {
    let Some(schema) = current else {
        return Ok(None);
    };
    if slot
        .as_deref()
        .is_some_and(|existing| schemas_match_fields(existing, schema))
    {
        return Ok(None);
    }
    let encoded: Arc<[u8]> = Arc::from(encode_schema_json(schema)?);
    *slot = Some(decode_schema_json(&encoded)?);
    Ok(Some(encoded))
}

#[allow(clippy::too_many_arguments)]
fn persist_bloom_delta_or_compact(
    state: &mut VNodeState,
    base_key: &str,
    delta_key: &str,
    bloom: &PrefixBloomFilter,
    delta_buf: &mut Vec<u8>,
    base_blob: &mut Option<Arc<[u8]>>,
    delta_blob: &mut Option<Arc<[u8]>>,
    new_keys: &[u8],
    force_compact: bool,
) -> bool {
    if new_keys.is_empty() && (!force_compact || delta_buf.is_empty()) {
        return false;
    }
    delta_buf.extend_from_slice(new_keys);
    let compact_threshold = (bloom.num_bits() / 32).max(256);
    if force_compact || delta_buf.len() >= compact_threshold {
        *base_blob = Some(save_bloom(state, base_key, bloom));
        delta_buf.clear();
        if delta_blob.is_some() {
            let empty: Arc<[u8]> = Arc::from(&[][..]);
            state.set_meta_blob(delta_key, Arc::clone(&empty));
            *delta_blob = Some(empty);
        }
    } else {
        let blob: Arc<[u8]> = Arc::from(delta_buf.as_slice());
        state.set_meta_blob(delta_key, Arc::clone(&blob));
        *delta_blob = Some(blob);
    }
    true
}

/// Persists dirty Bloom deltas (compacting to full Bloom only when delta exceeds threshold or
/// `force_compact` on watermark), persists pending schema blobs, updates `__sj_gen`, and reinserts.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_and_reinsert_vnode_handles(
    cache: &mut BTreeMap<(u16, u16), CachedVNodeHandles>,
    state: &mut VNodeState,
    mut handles: CachedVNodeHandles,
    l_new_keys: &[u8],
    r_new_keys: &[u8],
    force_compact: bool,
    pending_left_schema: Option<Arc<[u8]>>,
    pending_right_schema: Option<Arc<[u8]>>,
) {
    let mut meta_dirty = persist_bloom_delta_or_compact(
        state, META_BLOOM_LEFT, META_BLOOM_LEFT_DELTA, &handles.l_bloom,
        &mut handles.l_delta_buf, &mut handles.l_bloom_blob, &mut handles.l_delta_blob,
        l_new_keys, force_compact,
    );
    meta_dirty |= persist_bloom_delta_or_compact(
        state, META_BLOOM_RIGHT, META_BLOOM_RIGHT_DELTA, &handles.r_bloom,
        &mut handles.r_delta_buf, &mut handles.r_bloom_blob, &mut handles.r_delta_blob,
        r_new_keys, force_compact,
    );
    if let Some(blob) = pending_left_schema {
        state.set_meta_blob(META_LEFT_SCHEMA, Arc::clone(&blob));
        handles.left_schema_blob = Some(blob);
        meta_dirty = true;
    }
    if let Some(blob) = pending_right_schema {
        state.set_meta_blob(META_RIGHT_VAL_SCHEMA, Arc::clone(&blob));
        handles.right_val_schema_blob = Some(blob);
        meta_dirty = true;
    }
    if meta_dirty {
        handles.gen = handles.gen.wrapping_add(1);
        handles.needs_gen_init = false;
        state.set_scalar_i64(SCALAR_SJ_GEN, handles.gen);
    } else if handles.needs_gen_init {
        handles.needs_gen_init = false;
        state.set_scalar_i64(SCALAR_SJ_GEN, handles.gen);
    }
    let key = (state.vnode_id, state.slot_id);
    if !cache.contains_key(&key) {
        while cache.len() >= MAX_VNODE_CACHE_ENTRIES {
            cache.pop_first();
        }
    }
    cache.insert(key, handles);
}

/// Reads `key` through the per-batch local overlay first, falling back to `store.get`.
pub(crate) fn overlay_get(
    overlay: &LocalModeBOverlay, store: &dyn StateStore, vnode: u16, slot: u16, key: &[u8],
) -> Result<Option<Vec<u8>>, CoreError> {
    if let Some(v_opt) = overlay.get(key) { return Ok(v_opt.clone()); }
    store.get(vnode, slot, key)
}

/// Streams paginated `store.scan_prefix_page` merged with uncommitted `overlay` writes for `prefix`
/// in strict lexicographic order without materializing full opposite-side buckets in RAM.
pub(crate) fn overlay_visit_prefix_paged<F>(
    overlay: &LocalModeBOverlay, store: &dyn StateStore, vnode: u16, slot: u16, prefix: &[u8], mut visit: F,
) -> Result<(), CoreError>
where
    F: FnMut(&[u8], &[u8]) -> Result<(), CoreError>,
{
    let bounds = (
        Bound::Included(prefix.to_vec()),
        next_prefix_bound(prefix).map_or(Bound::Unbounded, Bound::Excluded),
    );
    let mut ov_it = overlay.range(bounds).peekable();
    let mut cursor: Option<Vec<u8>> = None;

    loop {
        let page = store.scan_prefix_page(
            vnode, slot, prefix, cursor.as_deref(), STREAM_JOIN_SCAN_PAGE_ITEMS, STREAM_JOIN_SCAN_PAGE_BYTES,
        )?;
        let has_more = page.next_cursor.is_some();
        let page_end = page.items.last().map(|(k, _)| k.clone());
        let mut disk_it = page.items.into_iter().peekable();

        loop {
            let take_ov = match (disk_it.peek(), ov_it.peek()) {
                (None, None) => break,
                (Some(_), None) => false,
                (None, Some((ok, _))) => {
                    if has_more && page_end.as_deref().is_some_and(|pe| ok.as_slice() > pe) { break; }
                    true
                }
                (Some((dk, _)), Some((ok, _))) => ok.as_slice() <= dk.as_slice(),
            };
            if take_ov {
                let (ok, ov_val) = ov_it.next().expect("ov");
                if disk_it.peek().is_some_and(|(dk, _)| dk == ok) { let _ = disk_it.next(); }
                if let Some(v) = ov_val { visit(ok, v)?; }
            } else {
                let (dk, dv) = disk_it.next().expect("disk");
                visit(&dk, &dv)?;
            }
        }
        cursor = page.next_cursor;
        if cursor.is_none() { break; }
    }
    Ok(())
}

fn load_meta_schema(state: &VNodeState, meta_key: &str) -> Result<Option<SchemaRef>, CoreError> {
    state.get_meta_blob(meta_key).map(decode_schema_json).transpose()
}

fn schemas_match_fields(a: &Schema, b: &Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields().iter().zip(b.fields().iter()).all(|(fa, fb)| {
            fa.name() == fb.name() && fa.data_type() == fb.data_type() && fa.is_nullable() == fb.is_nullable()
        })
}

/// Bounded per-batch output accumulator enforcing row/byte caps and checked `u32` DLQ offsets.
pub(crate) struct EmitAcc {
    pub(crate) left: NullableEmittedRowBuf,
    pub(crate) right: NullableEmittedRowBuf,
    pub(crate) dlq: Vec<bool>,
    pub(crate) entries: Vec<DlqEntry>,
    pub(crate) weights: Vec<i32>,
    emitted_bytes: usize,
    max_rows: usize,
    max_bytes: usize,
}

impl EmitAcc {
    pub(crate) fn with_capacity(cap: usize, max_rows: usize, max_bytes: usize) -> Self {
        Self {
            left: NullableEmittedRowBuf::with_capacity(cap),
            right: NullableEmittedRowBuf::with_capacity(cap),
            dlq: Vec::with_capacity(cap),
            entries: Vec::new(),
            weights: Vec::with_capacity(cap),
            emitted_bytes: 0,
            max_rows,
            max_bytes,
        }
    }

    fn check_budget(&self, add_bytes: usize) -> Result<u32, CoreError> {
        let next_rows = self.left.len().saturating_add(1);
        let next_bytes = self.emitted_bytes.saturating_add(add_bytes);
        if next_rows > self.max_rows || next_bytes > self.max_bytes {
            return Err(CoreError::StateStore(format!(
                "stream_join output budget exceeded: rows={next_rows}/{} bytes={next_bytes}/{}",
                self.max_rows, self.max_bytes
            )));
        }
        u32::try_from(self.left.len())
            .map_err(|_| CoreError::StateStore("stream_join emitted row offset overflows u32".into()))
    }

    pub(crate) fn push_dlq(
        &mut self,
        code: DlqErrorCode,
        left_val: Option<(u32, &[u8])>,
        right_val: Option<(u32, &[u8])>,
        weight: i32,
    ) -> Result<(), CoreError> {
        let add = left_val
            .map_or(0, |(_, b)| b.len())
            .saturating_add(right_val.map_or(0, |(_, b)| b.len()));
        let row_offset = self.check_budget(add)?;
        self.entries.push(DlqEntry { row_offset, code });
        match left_val {
            Some((l_sid, l_bytes)) => self.left.push_some(l_sid, l_bytes),
            None => self.left.push_null(),
        }
        match right_val {
            Some((r_sid, r_bytes)) => self.right.push_some(r_sid, r_bytes),
            None => self.right.push_null(),
        }
        self.dlq.push(true);
        self.weights.push(weight);
        self.emitted_bytes = self.emitted_bytes.saturating_add(add);
        Ok(())
    }

    pub(crate) fn push_match(
        &mut self,
        l_sid: u32,
        l_bytes: &[u8],
        r_sid: u32,
        r_bytes: &[u8],
        weight: i32,
    ) -> Result<(), CoreError> {
        let add = l_bytes.len().saturating_add(r_bytes.len());
        let _ = self.check_budget(add)?;
        self.left.push_some(l_sid, l_bytes);
        self.right.push_some(r_sid, r_bytes);
        self.dlq.push(false);
        self.weights.push(weight);
        self.emitted_bytes = self.emitted_bytes.saturating_add(add);
        Ok(())
    }

    pub(crate) fn push_left_only(
        &mut self,
        l_sid: u32,
        l_bytes: &[u8],
        weight: i32,
    ) -> Result<(), CoreError> {
        let add = l_bytes.len();
        let _ = self.check_budget(add)?;
        self.left.push_some(l_sid, l_bytes);
        self.right.push_null();
        self.dlq.push(false);
        self.weights.push(weight);
        self.emitted_bytes = self.emitted_bytes.saturating_add(add);
        Ok(())
    }
}
