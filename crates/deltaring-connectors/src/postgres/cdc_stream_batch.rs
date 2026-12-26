//! Columnar WAL micro-batch accumulator supporting `Text` + `Binary` tuples, on-demand TOAST
//! backfill, 1-bit `dlq_mask` isolation, and strict-boundary cross-short-txn micro-batching.

#![forbid(unsafe_code)]

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{CdcEvent, ChangelogBatch, ConnectorError, OpaqueCursor, RowKind, TableId};

use crate::pg_wal::cdc_stream_ctrl::stage_toast;
use crate::pg_wal::cdc_stream_dml::{handle_delete, handle_insert, handle_update, pg_err, PgTrackedTable};
use crate::pg_wal::cdc_stream_meta::permute_tuple_to_parent;
use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::pgoutput::{OldTupleRef, PgRelation, TupleField};
use crate::pg_wal::toast_cache::{CachedColRef, CachedRow, StagedToastOp};
use crate::pg_wal::toast_partial::resolve_toast_for_batch;
use crate::pg_wal::wal_columnar::{encode_pk_from_cells_into, ColumnarWalCols, WalCell};
use crate::pg_wal::wire::pg_ts_us_to_unix_us;

pub(super) const WAL_MICRO_BATCH_MAX_ROWS: usize = 4096;
const TOAST_CACHE_MIN_COL_BYTES: usize = 128;
const TOAST_CACHE_MIN_TUPLE_BYTES: usize = 128;
const TOAST_MIN_VARLENA_BYTES: usize = 18;
const PG_HEAP_TUPLE_HDR_BYTES: usize = 24;
pub(crate) const DEFAULT_IDLE_FLUSH_WINDOW_MS: u64 = 5;

pub(super) struct PendingWalBatch {
    table_key: (String, String), table_id: TableId, table_ord: u32,
    xid: Option<u64>, subxid: Option<u64>, last_ts_us: i64, last_cur: OpaqueCursor,
    cols: ColumnarWalCols, weights: Vec<i32>, kinds: Vec<u8>,
    changed_cols_mask: Option<Vec<bool>>,
}

impl PendingWalBatch {
    fn new(key: &(String, String), entry: &PgTrackedTable, xid: Option<u64>, subxid: Option<u64>, last_ts_us: i64, cur: OpaqueCursor, changed_cols_mask: Option<Vec<bool>>) -> Result<Self, ConnectorError> {
        let cols = ColumnarWalCols::from_dlq_schema(Arc::clone(&entry.dlq_schema), 64).map_err(pg_err)?;
        Ok(Self { table_key: key.clone(), table_id: entry.spec.id.clone(), table_ord: entry.table_ord, xid, subxid, last_ts_us, last_cur: cur, cols, weights: Vec::with_capacity(64), kinds: Vec::with_capacity(64), changed_cols_mask })
    }
    fn matches(&self, key: &(String, String), dlq_schema: &SchemaRef, xid: Option<u64>, subxid: Option<u64>, changed_cols_mask: Option<&[bool]>) -> bool { self.table_key == *key && self.xid == xid && self.subxid == subxid && self.changed_cols_mask.as_deref() == changed_cols_mask && self.cols.same_dlq_schema(dlq_schema) }
    fn into_event(self, pipeline_id: u32) -> Result<CdcEvent, ConnectorError> {
        let mut db = self.cols.finish(pipeline_id, self.table_ord, pg_ts_us_to_unix_us(self.last_ts_us)).map_err(pg_err)?;
        db.z_weights = Some(ScalarBuffer::from(self.weights));
        db.envelope.flags |= deltaring_core::frame_flags::HAS_Z_WEIGHTS;
        let mut cb = ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(self.kinds));
        if let Some(m) = self.changed_cols_mask { cb = cb.with_changed_cols(m); }
        Ok(CdcEvent::Data { xid: self.xid, table: self.table_id, cursor: self.last_cur, batch: cb })
    }
}

pub(super) fn flush_pending_wal(pending: &mut Option<PendingWalBatch>, pipeline_id: u32, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> {
    if let Some(buf) = pending.take().filter(|b| !b.cols.is_empty()) { queued.push_back(buf.into_event(pipeline_id)?); }
    Ok(())
}

fn align_fast<'a>(rel_meta: &BTreeMap<u32, PgRelation>, rel_id: u32, parent_rel: &PgRelation, tuple: &'a [TupleField<'a>]) -> Option<Vec<TupleField<'a>>> {
    rel_meta.get(&rel_id).filter(|c| c.columns != parent_rel.columns).map(|c| permute_tuple_to_parent(c, parent_rel, tuple))
}

#[inline]
fn pg_oid_is_structured_varlena(oid: u32) -> bool {
    !matches!(oid, 16..=21 | 23..=29 | 114 | 142 | 600 | 601 | 603 | 628 | 700..=704 | 718
        | 774 | 790 | 829 | 1033 | 1042 | 1043 | 1082 | 1083 | 1114 | 1184 | 1186 | 1266
        | 2202..=2206 | 2950 | 3220 | 3734 | 3769 | 4089 | 4096 | 4191 | 5069)
}

#[inline]
fn pg_col_min_heap_bytes(field: Option<&Field>, oid: Option<u32>) -> usize {
    let Some(f) = field else { return 8; };
    match oid {
        Some(19) => 64, Some(604) => 56, Some(601..=603) => 32,
        Some(628 | 718 | 869 | 650 | 3802 | 3614 | 3615) => 24,
        Some(600 | 1186 | 2950 | 1266) => 16,
        Some(o) if pg_oid_is_structured_varlena(o) => 28,
        _ => if matches!(f.data_type(), DataType::Decimal128(_, _)) { 24 } else { 8 },
    }
}

#[inline]
fn slice_may_toast(lens: impl ExactSizeIterator<Item = Option<usize>>, schema: Option<&Schema>) -> bool {
    let ncols = lens.len();
    let null_bitmap = if ncols == 0 { 0 } else { ncols.div_ceil(8).next_multiple_of(8) };
    let (mut total, mut has_varlena) = (PG_HEAP_TUPLE_HDR_BYTES.saturating_add(null_bitmap), false);
    for (i, opt_n) in lens.enumerate() {
        let Some(n) = opt_n else { continue; };
        if n >= TOAST_CACHE_MIN_COL_BYTES { return true; }
        let field = schema.and_then(|s| s.fields().get(i).map(AsRef::as_ref));
        let oid = field.and_then(|f| f.metadata().get(PG_OID_META_KEY)).and_then(|v| v.parse::<u32>().ok());
        let is_struct = oid.is_some_and(pg_oid_is_structured_varlena);
        if n >= TOAST_MIN_VARLENA_BYTES || (is_struct && n >= 2) { has_varlena = true; }
        let min_b = pg_col_min_heap_bytes(field, oid);
        let est = if is_struct { n.saturating_mul(4).max(min_b) } else { n.max(min_b) };
        total = total.saturating_add(est.saturating_add(4));
    }
    has_varlena && total >= TOAST_CACHE_MIN_TUPLE_BYTES
}

#[inline]
fn tuple_may_trigger_toast_with_schema(fields: &[TupleField<'_>], schema: Option<&Schema>) -> bool {
    fields.iter().any(|f| matches!(f, TupleField::UnchangedToast)) || slice_may_toast(
        fields.iter().map(|f| match f {
            TupleField::Text(b) | TupleField::Binary(b) => Some(b.len()),
            TupleField::Null | TupleField::UnchangedToast => None,
        }),
        schema,
    )
}

#[inline]
fn cached_may_trigger_toast(row: &CachedRow, schema: Option<&Schema>) -> bool {
    slice_may_toast((0..row.len()).map(|i| match row.get(i) {
        Some(CachedColRef::Text(b) | CachedColRef::Binary(b)) => Some(b.len()),
        _ => None,
    }), schema)
}

#[inline]
fn tuple_needs_toast_track(entry: &PgTrackedTable, fields: &[TupleField<'_>]) -> bool {
    entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty()
        || tuple_may_trigger_toast_with_schema(fields, Some(entry.spec.schema.as_ref()))
}

#[allow(clippy::too_many_arguments)]
fn prepare_pending<'a>(
    pending: &'a mut Option<PendingWalBatch>, pipeline_id: u32, queued: &mut VecDeque<CdcEvent>,
    key: &(String, String), entry: &PgTrackedTable, xid: Option<u64>, subxid: Option<u64>,
    last_ts_us: i64, cur: OpaqueCursor, incoming: usize, changed_cols_mask: Option<&[bool]>,
) -> Result<&'a mut PendingWalBatch, ConnectorError> {
    if pending.as_ref().is_some_and(|b| !b.matches(key, &entry.dlq_schema, xid, subxid, changed_cols_mask) || b.cols.len() + incoming > WAL_MICRO_BATCH_MAX_ROWS) {
        flush_pending_wal(pending, pipeline_id, queued)?;
    }
    if pending.is_none() {
        *pending = Some(PendingWalBatch::new(key, entry, xid, subxid, last_ts_us, cur.clone(), changed_cols_mask.map(|m| m.to_vec()))?);
    }
    let buf = pending.as_mut().expect("initialized");
    buf.last_ts_us = last_ts_us;
    buf.last_cur = cur;
    Ok(buf)
}

fn maybe_stage_tuple_upsert(
    entry: &mut PgTrackedTable, xid: Option<u64>, subxid: Option<u64>,
    fields: &[TupleField<'_>], fallback: Option<&CachedRow>,
) {
    if tuple_needs_toast_track(entry, fields)
        || fallback.is_some_and(|fb| cached_may_trigger_toast(fb, Some(entry.spec.schema.as_ref())))
    {
        let mut scratch = std::mem::take(&mut entry.pk_scratch);
        let ok = encode_pk_from_cells_into(entry, |i| WalCell::from_tuple(&fields[i], fallback.and_then(|fb| fb.get(i))), &mut scratch);
        if ok {
            let pk = scratch.clone();
            let row = CachedRow::from_tuple_varlena(fields, entry.active_rel.as_ref(), fallback);
            entry.pk_scratch = scratch;
            stage_toast(entry, xid, subxid, StagedToastOp::Upsert(pk, row));
        } else {
            entry.pk_scratch = scratch;
        }
    }
}

fn maybe_stage_tuple_evict(
    entry: &mut PgTrackedTable, xid: Option<u64>, subxid: Option<u64>,
    fields: &[TupleField<'_>], fallback: Option<&CachedRow>,
) {
    if entry.toast_cache.used_bytes() == 0 && entry.staged_toast.is_empty() { return; }
    let mut scratch = std::mem::take(&mut entry.pk_scratch);
    let ok = encode_pk_from_cells_into(entry, |i| WalCell::from_tuple(&fields[i], fallback.and_then(|fb| fb.get(i))), &mut scratch);
    let hit = ok && entry.resolve_cached_ref(xid, &scratch).is_some();
    let pk = hit.then(|| scratch.clone());
    entry.pk_scratch = scratch;
    if let Some(pk) = pk { stage_toast(entry, xid, subxid, StagedToastOp::Evict(pk)); }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_insert(
    pending: &mut Option<PendingWalBatch>, tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>, rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32, last_ts: i64, xid: Option<u64>, subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>, rel_id: u32, tuple: &[TupleField<'_>], cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let (Some(key), Some(entry)) = (rel_to_key.get(&rel_id), rel_to_key.get(&rel_id).and_then(|k| tables.get_mut(k))) else { return Ok(()); };
    if let Some(parent_rel) = entry.active_rel.as_ref() {
        let perm = align_fast(rel_meta, rel_id, parent_rel, tuple);
        let eff = perm.as_deref().unwrap_or(tuple);
        if eff.len() == entry.spec.schema.fields().len() && !eff.iter().any(|f| matches!(f, TupleField::UnchangedToast)) {
            let buf = prepare_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur, 1, None)?;
            let dirty = buf.cols.push_tuple(eff, None).map_err(pg_err)?;
            buf.weights.push(1);
            buf.kinds.push(RowKind::Insert as u8);
            if buf.cols.len() >= WAL_MICRO_BATCH_MAX_ROWS { flush_pending_wal(pending, pipeline_id, queued)?; }
            if !dirty { maybe_stage_tuple_upsert(entry, xid, subxid, eff, None); }
            return Ok(());
        }
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_insert(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_update(
    pending: &mut Option<PendingWalBatch>, tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>, rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32, last_ts: i64, xid: Option<u64>, subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>, rel_id: u32, old_tuple: Option<OldTupleRef<'_>>, new_tuple: &[TupleField<'_>], cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let buffered = (|| -> Result<bool, ConnectorError> {
        let (Some(key), Some(entry)) = (rel_to_key.get(&rel_id), rel_to_key.get(&rel_id).and_then(|k| tables.get_mut(k))) else { return Ok(true); };
        let Some(parent_rel) = entry.active_rel.as_ref() else { return Ok(false); };
        let ncols = entry.spec.schema.fields().len();
        let perm_new = align_fast(rel_meta, rel_id, parent_rel, new_tuple);
        let eff_new = perm_new.as_deref().unwrap_or(new_tuple);
        if eff_new.len() != ncols { return Ok(false); }
        let mut scratch = std::mem::take(&mut entry.pk_scratch);
        let res = match old_tuple {
            Some(OldTupleRef::Full(old_fs)) => {
                let perm_old = align_fast(rel_meta, rel_id, parent_rel, old_fs);
                let eff_old = perm_old.as_deref().unwrap_or(old_fs);
                let Some(old_res) = resolve_toast_for_batch(entry, &mut scratch, xid, eff_old, None, false).map_err(pg_err)? else { entry.pk_scratch = scratch; return Ok(false); };
                let old_fb = old_res.fallback;
                let Some((ref pk_idxs, _)) = entry.pk_row_conv else { entry.pk_scratch = scratch; return Ok(false); };
                let old_has_toast = eff_old.iter().any(|f| matches!(f, TupleField::UnchangedToast));
                let new_has_toast = eff_new.iter().any(|f| matches!(f, TupleField::UnchangedToast));
                let old_mat = (new_has_toast || old_has_toast).then(|| CachedRow::from_tuple_varlena(eff_old, Some(parent_rel), old_fb.as_deref()));
                let new_fb_opt = if new_has_toast {
                    let Some(new_res) = resolve_toast_for_batch(entry, &mut scratch, xid, eff_new, old_mat.as_ref(), false).map_err(pg_err)? else { entry.pk_scratch = scratch; return Ok(false); };
                    new_res.fallback.or_else(|| old_mat.as_ref().map(Cow::Borrowed))
                } else { None };
                let cell_eq = |i: usize| -> Option<bool> {
                    let a = WalCell::from_tuple(&eff_old[i], old_fb.as_deref().and_then(|r| r.get(i)))?;
                    let b = WalCell::from_tuple(&eff_new[i], new_fb_opt.as_deref().and_then(|r| r.get(i)))?;
                    if matches!(a, WalCell::Null) || matches!(b, WalCell::Null) { return None; }
                    Some(match (a, b) {
                        (WalCell::Text(x), WalCell::Text(y)) | (WalCell::Binary(x), WalCell::Binary(y)) => x == y,
                        _ => false,
                    })
                };
                let mut pk_changed = false;
                for &i in pk_idxs {
                    let Some(eq) = cell_eq(i) else { entry.pk_scratch = scratch; return Ok(false); };
                    if !eq { pk_changed = true; }
                }
                let buf = prepare_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(), 2, None)?;
                let old_dirty = buf.cols.push_tuple(eff_old, old_fb.as_deref()).map_err(pg_err)?;
                let new_dirty = buf.cols.push_tuple(eff_new, new_fb_opt.as_deref()).map_err(pg_err)?;
                let pair_dirty = old_dirty || new_dirty;
                if pair_dirty { buf.cols.mark_last_pair_dirty(); }
                let bk = if pk_changed && !pair_dirty { RowKind::Delete } else { RowKind::UpdateBefore };
                buf.weights.push(-1); buf.kinds.push(bk as u8);
                buf.weights.push(1); buf.kinds.push(RowKind::UpdateAfter as u8);
                if buf.cols.len() >= WAL_MICRO_BATCH_MAX_ROWS { flush_pending_wal(pending, pipeline_id, queued)?; }
                let old_fb_owned = (pair_dirty || pk_changed).then(|| old_fb.map(Cow::into_owned)).flatten();
                let new_fb_owned = (!pair_dirty).then(|| new_fb_opt.map(Cow::into_owned)).flatten();
                entry.pk_scratch = scratch;
                if (pair_dirty || pk_changed) && tuple_needs_toast_track(entry, eff_old) {
                    maybe_stage_tuple_evict(entry, xid, subxid, eff_old, old_fb_owned.as_ref());
                }
                if !pair_dirty { maybe_stage_tuple_upsert(entry, xid, subxid, eff_new, new_fb_owned.as_ref()); }
                Ok(true)
            }
            None => {
                let resolved = match resolve_toast_for_batch(entry, &mut scratch, xid, eff_new, None, true) {
                    Ok(Some(r)) => r,
                    Ok(None) => { entry.pk_scratch = scratch; return Ok(false); }
                    Err(e) => { entry.pk_scratch = scratch; return Err(pg_err(e)); }
                };
                let partial_mask = resolved.partial_mask;
                let buf = prepare_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(), 1, partial_mask.as_deref())?;
                let new_dirty = if partial_mask.is_some() {
                    let pk_idxs = entry.pk_row_conv.as_ref().map_or(&[][..], |(idxs, _)| idxs.as_slice());
                    buf.cols.push_tuple_partial(eff_new, resolved.fallback.as_deref(), pk_idxs).map_err(pg_err)?
                } else {
                    buf.cols.push_tuple(eff_new, resolved.fallback.as_deref()).map_err(pg_err)?
                };
                buf.weights.push(1); buf.kinds.push(RowKind::UpdateAfter as u8);
                if buf.cols.len() >= WAL_MICRO_BATCH_MAX_ROWS { flush_pending_wal(pending, pipeline_id, queued)?; }
                let fb_owned = resolved.fallback.map(Cow::into_owned);
                entry.pk_scratch = scratch;
                if new_dirty || partial_mask.is_some() { maybe_stage_tuple_evict(entry, xid, subxid, eff_new, fb_owned.as_ref()); }
                else { maybe_stage_tuple_upsert(entry, xid, subxid, eff_new, fb_owned.as_ref()); }
                Ok(true)
            }
            Some(OldTupleRef::Key(_)) => { entry.pk_scratch = scratch; Ok(false) }
        };
        res
    })()?;
    if buffered { return Ok(()); }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_update(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, new_tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_delete(
    pending: &mut Option<PendingWalBatch>, tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>, rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32, last_ts: i64, xid: Option<u64>, subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>, rel_id: u32, old_tuple: OldTupleRef<'_>, cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let (Some(key), Some(entry)) = (rel_to_key.get(&rel_id), rel_to_key.get(&rel_id).and_then(|k| tables.get_mut(k))) else { return Ok(()); };
    if let (OldTupleRef::Full(old_fs), Some(parent_rel)) = (old_tuple, entry.active_rel.as_ref()) {
        let perm = align_fast(rel_meta, rel_id, parent_rel, old_fs);
        let eff = perm.as_deref().unwrap_or(old_fs);
        let mut scratch = std::mem::take(&mut entry.pk_scratch);
        if let Some(res) = resolve_toast_for_batch(entry, &mut scratch, xid, eff, None, false).map_err(pg_err)? {
            let buf = prepare_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur, 1, None)?;
            let _ = buf.cols.push_tuple(eff, res.fallback.as_deref()).map_err(pg_err)?;
            buf.weights.push(-1); buf.kinds.push(RowKind::Delete as u8);
            if buf.cols.len() >= WAL_MICRO_BATCH_MAX_ROWS { flush_pending_wal(pending, pipeline_id, queued)?; }
            let fb_owned = res.fallback.map(Cow::into_owned);
            entry.pk_scratch = scratch;
            maybe_stage_tuple_evict(entry, xid, subxid, eff, fb_owned.as_ref());
            return Ok(());
        }
        entry.pk_scratch = scratch;
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_delete(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, cur)
}

/// Strict transaction-boundary cross-short-txn columnar micro-batcher.
pub(crate) struct CrossTxnMicroBatcher {
    pipeline_id: u32, max_rows: usize, idle_window_ms: u64,
    inflight: BTreeMap<u64, Vec<PendingWalBatch>>,
    committed: Option<(PendingWalBatch, u64, OpaqueCursor, i64, u64)>,
}

impl CrossTxnMicroBatcher {
    pub(crate) fn new(pipeline_id: u32, max_rows: usize, idle_window_ms: u64) -> Self {
        Self { pipeline_id, max_rows: max_rows.max(1), idle_window_ms, inflight: BTreeMap::new(), committed: None }
    }
    pub(crate) fn stage_batch(&mut self, xid: u64, batch: PendingWalBatch) {
        if !batch.cols.is_empty() { self.inflight.entry(xid).or_default().push(batch); }
    }
    pub(crate) fn on_commit(&mut self, xid: u64, commit_cur: OpaqueCursor, commit_ts_ms: i64, now_ms: u64, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> {
        let mut tx = self.inflight.remove(&xid).unwrap_or_default();
        tx.retain(|b| !b.cols.is_empty());
        if tx.is_empty() {
            if let Some((ref cb, _, ref mut c, ref mut t, ref mut x)) = self.committed {
                if !cb.cols.is_empty() { *c = commit_cur; *t = commit_ts_ms; *x = xid; return Ok(()); }
            }
            queued.push_back(CdcEvent::Commit { xid, cursor: commit_cur, commit_ts_ms });
            return Ok(());
        }
        if tx.len() == 1 {
            let mut tb = tx.pop().expect("len 1");
            tb.xid = None;
            if let Some((ref mut cb, _, ref mut c, ref mut t, ref mut x)) = self.committed {
                if !cb.cols.is_empty() && cb.table_key == tb.table_key && cb.changed_cols_mask == tb.changed_cols_mask && cb.cols.same_dlq_schema(tb.cols.dlq_schema()) && cb.cols.len() + tb.cols.len() <= self.max_rows {
                    cb.cols.append(&mut tb.cols); cb.weights.append(&mut tb.weights); cb.kinds.append(&mut tb.kinds);
                    cb.last_ts_us = tb.last_ts_us; cb.last_cur = tb.last_cur; cb.xid = None;
                    *c = commit_cur; *t = commit_ts_ms; *x = xid;
                    if cb.cols.len() >= self.max_rows { self.flush_committed(queued)?; }
                    return Ok(());
                }
            }
            self.flush_committed(queued)?;
            if tb.cols.len() < self.max_rows { self.committed = Some((tb, now_ms, commit_cur, commit_ts_ms, xid)); return Ok(()); }
            tx.push(tb);
        } else { self.flush_committed(queued)?; }
        for (idx, mut tb) in tx.into_iter().enumerate() {
            tb.xid = None;
            tb.last_cur = commit_cur.with_sub_seq(u32::try_from(idx + 1).unwrap_or(u32::MAX));
            queued.push_back(tb.into_event(self.pipeline_id)?);
        }
        queued.push_back(CdcEvent::Commit { xid, cursor: commit_cur, commit_ts_ms });
        Ok(())
    }
    pub(crate) fn on_abort(&mut self, xid: u64, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> { self.inflight.remove(&xid); self.flush_committed(queued) }
    pub(crate) fn on_ddl_or_truncate(&mut self, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> { self.flush_committed(queued) }
    pub(crate) fn flush_if_idle(&mut self, now_ms: u64, queued: &mut VecDeque<CdcEvent>) -> Result<bool, ConnectorError> {
        if self.committed.as_ref().is_some_and(|(_, t0, _, _, _)| now_ms.saturating_sub(*t0) >= self.idle_window_ms) { self.flush_committed(queued)?; return Ok(true); }
        Ok(false)
    }
    pub(crate) fn flush_committed(&mut self, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> {
        let Some((mut batch, _, cursor, commit_ts_ms, xid)) = self.committed.take() else { return Ok(()); };
        if !batch.cols.is_empty() {
            batch.xid = None;
            batch.last_cur = cursor.clone();
            queued.push_back(batch.into_event(self.pipeline_id)?);
        }
        queued.push_back(CdcEvent::Commit { xid, cursor, commit_ts_ms });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int16Array, Int32Array, Int64Array, StringViewArray,
        Time64MicrosecondArray, TimestampMicrosecondArray,
    };
    use arrow_schema::Schema;
    use deltaring_connector::TableSpec;
    use deltaring_core::DeltaBatch;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;
    use crate::pg_wal::pgoutput::{OldTuple, PgColumn};
    use crate::pg_wal::toast_cache::CachedCol;
    use crate::pg_wal::wire::PgWalError;

    type TestCachedRow = Vec<CachedCol>;

    fn decode_cached_rows_columnar(
        schema: &SchemaRef, rows: &[TestCachedRow], pipeline_id: u32, table_id: u32, watermark_ts: i64,
    ) -> Result<DeltaBatch, PgWalError> {
        let mut cols = ColumnarWalCols::from_dlq_schema(crate::pg_wal::wal_columnar::nullable_schema(schema), rows.len())?;
        for row in rows {
            cols.push_cached_row(row)?;
        }
        cols.finish(pipeline_id, table_id, watermark_ts)
    }

    fn tuple_may_trigger_toast(fields: &[TupleField<'_>]) -> bool {
        tuple_may_trigger_toast_with_schema(fields, None)
    }

    impl CrossTxnMicroBatcher {
        #[allow(clippy::too_many_arguments)]
        fn stage_row(&mut self, xid: u64, key: &(String, String), entry: &PgTrackedTable, ts_us: i64, cur: OpaqueCursor, row: TestCachedRow, weight: i32, kind: RowKind) {
            let batches = self.inflight.entry(xid).or_default();
            if batches.last().is_none_or(|b| b.table_key != *key || !b.cols.same_dlq_schema(&entry.dlq_schema)) {
                batches.push(PendingWalBatch::new(key, entry, Some(xid), None, ts_us, cur.clone(), None).unwrap());
            }
            let b = batches.last_mut().expect("non-empty");
            b.last_ts_us = ts_us; b.last_cur = cur;
            b.cols.push_cached_row(&row).unwrap();
            b.weights.push(weight); b.kinds.push(kind as u8);
        }
    }

    fn pack_typmod(p: i32, s: i32) -> i32 { (((p & 0xFFFF) << 16) | (s & 0x7ff)) + 4 }

    fn encode_pg_numeric(ndigits: i16, weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + digits.len() * 2);
        out.extend_from_slice(&ndigits.to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for &d in digits { out.extend_from_slice(&d.to_be_bytes()); }
        out
    }

    fn make_tracked_table(name: &str, rel_id: u32, cols: Vec<PgColumn>, pk: &[&str]) -> (PgRelation, PgTrackedTable) {
        let rel = PgRelation { rel_id, namespace: "public".into(), name: name.into(), replica_identity: b'f', columns: cols };
        let schema = rel.to_arrow_schema().unwrap();
        let spec = TableSpec::new(TableId::new("public", name), schema, pk.iter().map(|s| s.to_string()).collect());
        let mut entry = PgTrackedTable::new(spec);
        entry.rel_id = Some(rel_id);
        entry.active_rel = Some(rel.clone());
        (rel, entry)
    }

    #[test]
    fn binary_and_text_columnar_decode_are_bit_identical_plus_dlq() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("b", 16, -1, true),
            pg_col_to_arrow_field("i2", 21, -1, true),
            pg_col_to_arrow_field("i4", 23, -1, true),
            pg_col_to_arrow_field("i8", 20, -1, true),
            pg_col_to_arrow_field("oid_c", 26, -1, true),
            pg_col_to_arrow_field("f4", 700, -1, true),
            pg_col_to_arrow_field("f8", 701, -1, true),
            pg_col_to_arrow_field("dt", 1082, -1, true),
            pg_col_to_arrow_field("tm", 1083, -1, true),
            pg_col_to_arrow_field("ts", 1114, -1, true),
            pg_col_to_arrow_field("tstz", 1184, -1, true),
            pg_col_to_arrow_field("txt", 25, -1, true),
            pg_col_to_arrow_field("bin", 17, -1, true),
            pg_col_to_arrow_field("u", 2950, -1, true),
            pg_col_to_arrow_field("jb", 3802, -1, true),
            pg_col_to_arrow_field("num", 1700, pack_typmod(12, 2), true),
            pg_col_to_arrow_field("num_var", 1700, -1, true),
        ]));
        let uuid_bytes: [u8; 16] = [0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00];
        let mut jb_bin = vec![0x01u8];
        jb_bin.extend_from_slice(br#"{"k":1}"#);
        let num_bin = encode_pg_numeric(2, 0, 0x4000, 2, &[1234, 5000]); // -1234.50

        let text_row: TestCachedRow = vec![
            CachedCol::Text(b"t".to_vec()), CachedCol::Text(b"-42".to_vec()), CachedCol::Text(b"1024".to_vec()),
            CachedCol::Text(b"-9000000000".to_vec()), CachedCol::Text(b"3000000000".to_vec()),
            CachedCol::Text(b"1.5".to_vec()), CachedCol::Text(b"-0.0".to_vec()),
            CachedCol::Text(b"2000-01-01".to_vec()), CachedCol::Text(b"00:00:01".to_vec()),
            CachedCol::Text(b"2000-01-01 00:00:00".to_vec()), CachedCol::Text(b"2000-01-01 00:00:00+00".to_vec()),
            CachedCol::Text(b"hello".to_vec()), CachedCol::Text(b"\\xdeadbeef".to_vec()),
            CachedCol::Text(b"550e8400-e29b-41d4-a716-446655440000".to_vec()),
            CachedCol::Text(br#"{"k":1}"#.to_vec()), CachedCol::Text(b"-1234.50".to_vec()),
            CachedCol::Text(b"-1234.50".to_vec()),
        ];
        let bin_row: TestCachedRow = vec![
            CachedCol::Binary(vec![1]), CachedCol::Binary((-42i16).to_be_bytes().to_vec()),
            CachedCol::Binary(1024i32.to_be_bytes().to_vec()), CachedCol::Binary((-9_000_000_000i64).to_be_bytes().to_vec()),
            CachedCol::Binary(3_000_000_000u32.to_be_bytes().to_vec()), CachedCol::Binary(1.5f32.to_be_bytes().to_vec()),
            CachedCol::Binary((-0.0f64).to_be_bytes().to_vec()), CachedCol::Binary(0i32.to_be_bytes().to_vec()),
            CachedCol::Binary(1_000_000i64.to_be_bytes().to_vec()), CachedCol::Binary(0i64.to_be_bytes().to_vec()),
            CachedCol::Binary(0i64.to_be_bytes().to_vec()), CachedCol::Binary(b"hello".to_vec()),
            CachedCol::Binary(vec![0xde, 0xad, 0xbe, 0xef]), CachedCol::Binary(uuid_bytes.to_vec()),
            CachedCol::Binary(jb_bin), CachedCol::Binary(num_bin.clone()), CachedCol::Binary(num_bin),
        ];

        let db_txt = decode_cached_rows_columnar(&schema, &[text_row], 1, 1, 100).unwrap();
        let db_bin = decode_cached_rows_columnar(&schema, &[bin_row], 1, 1, 100).unwrap();
        assert_eq!(db_txt.dlq_count(), 0);
        assert_eq!(db_bin.dlq_count(), 0);
        assert_eq!(db_txt.payload.column(0).as_any().downcast_ref::<BooleanArray>().unwrap().value(0), db_bin.payload.column(0).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(1).as_any().downcast_ref::<Int16Array>().unwrap().value(0), db_bin.payload.column(1).as_any().downcast_ref::<Int16Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(0), db_bin.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(3).as_any().downcast_ref::<Int64Array>().unwrap().value(0), db_bin.payload.column(3).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(4).as_any().downcast_ref::<Int64Array>().unwrap().value(0), db_bin.payload.column(4).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(5).as_any().downcast_ref::<Float32Array>().unwrap().value(0).to_bits(), db_bin.payload.column(5).as_any().downcast_ref::<Float32Array>().unwrap().value(0).to_bits());
        assert_eq!(db_txt.payload.column(6).as_any().downcast_ref::<Float64Array>().unwrap().value(0).to_bits(), db_bin.payload.column(6).as_any().downcast_ref::<Float64Array>().unwrap().value(0).to_bits());
        assert_eq!(db_txt.payload.column(7).as_any().downcast_ref::<Date32Array>().unwrap().value(0), db_bin.payload.column(7).as_any().downcast_ref::<Date32Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(8).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), db_bin.payload.column(8).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(9).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), db_bin.payload.column(9).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(10).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), db_bin.payload.column(10).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(11).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), db_bin.payload.column(11).as_any().downcast_ref::<StringViewArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(12).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), db_bin.payload.column(12).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(13).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), db_bin.payload.column(13).as_any().downcast_ref::<StringViewArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(14).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), db_bin.payload.column(14).as_any().downcast_ref::<StringViewArray>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(15).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), db_bin.payload.column(15).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0));
        assert_eq!(db_txt.payload.column(16).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), db_bin.payload.column(16).as_any().downcast_ref::<StringViewArray>().unwrap().value(0));

        // Invalid binary values isolate via 1-bit dlq_mask
        let mut dirty_uuid = vec![CachedCol::Null; 17];
        dirty_uuid[13] = CachedCol::Binary(vec![1, 2, 3]);
        let mut dirty_num = vec![CachedCol::Null; 17];
        dirty_num[15] = CachedCol::Binary(encode_pg_numeric(0, 0, 0xC000, 0, &[])); // NaN
        let mut dirty_jb = vec![CachedCol::Null; 17];
        dirty_jb[14] = CachedCol::Binary(vec![0x02, b'{', b'}']);
        let db_dlq = decode_cached_rows_columnar(&schema, &[dirty_uuid, dirty_num, dirty_jb, vec![CachedCol::Null; 17]], 1, 1, 100).unwrap();
        assert_eq!(db_dlq.dlq_count(), 3);
        assert!(!db_dlq.is_row_valid(0) && !db_dlq.is_row_valid(1) && !db_dlq.is_row_valid(2) && db_dlq.is_row_valid(3));
    }

    #[test]
    fn binary_wal_tuples_and_unchanged_toast_use_columnar_fast_path_without_degrading() {
        let cols = vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ];
        let (rel, entry) = make_tracked_table("docs", 10, cols, &["id"]);
        let key = ("public".to_string(), "docs".to_string());
        let mut tables = BTreeMap::from([(key.clone(), entry)]);
        let rel_to_key = BTreeMap::from([(10u32, key)]);
        let rel_meta = BTreeMap::from([(10u32, rel)]);
        let (mut pending, mut queued) = (None, VecDeque::new());

        let big_body = "X".repeat(1024);
        let id_bin = 7i64.to_be_bytes();
        dispatch_insert(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(100), None,
            &mut queued, 10, &[TupleField::Binary(&id_bin), TupleField::Binary(big_body.as_bytes())],
            OpaqueCursor::from_u64(10),
        ).unwrap();
        assert!(pending.is_some() && queued.is_empty(), "binary insert stays on columnar fast path");

        dispatch_update(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(100), None,
            &mut queued, 10, None, &[TupleField::Binary(&id_bin), TupleField::UnchangedToast],
            OpaqueCursor::from_u64(20),
        ).unwrap();
        assert!(pending.is_some() && queued.is_empty(), "UnchangedToast backfills on demand without degrading");

        flush_pending_wal(&mut pending, 1, &mut queued).unwrap();
        assert_eq!(queued.len(), 1);
        let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else { panic!("expected Data"); };
        assert_eq!(batch.batch.num_rows(), 2);
        let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(bodies.value(0), big_body);
        assert_eq!(bodies.value(1), big_body);
    }

    #[test]
    fn cross_txn_micro_batcher_respects_strict_transaction_boundaries() {
        assert_eq!(WAL_MICRO_BATCH_MAX_ROWS, 4096);
        let cols = vec![PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 }];
        let (_rel, entry) = make_tracked_table("t", 1, cols, &["id"]);
        let key = ("public".to_string(), "t".to_string());
        let mut batcher = CrossTxnMicroBatcher::new(1, 3, 5);
        let mut q = VecDeque::new();

        // Uncommitted txn 10 is never merged or emitted
        batcher.stage_row(10, &key, &entry, 0, OpaqueCursor::from_u64(1), vec![CachedCol::Binary(1i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        assert!(!batcher.flush_if_idle(100, &mut q).unwrap() && q.is_empty());

        // Commit txn 10 -> buffered; txn 11 aborts -> txn 11 dropped, txn 10 flushed immediately
        batcher.on_commit(10, OpaqueCursor::from_u64(2), 1000, 10, &mut q).unwrap();
        assert!(q.is_empty());
        batcher.stage_row(11, &key, &entry, 0, OpaqueCursor::from_u64(3), vec![CachedCol::Binary(99i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_abort(11, &mut q).unwrap();
        assert_eq!(q.len(), 2);
        let CdcEvent::Data { cursor, batch, .. } = q.pop_front().unwrap() else { panic!("expected Data"); };
        assert_eq!(cursor, OpaqueCursor::from_u64(2), "single committed short txn must emit commit end_lsn, not wal_start");
        assert_eq!(batch.batch.num_rows(), 1);
        assert_eq!(batch.batch.payload.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 1);
        assert!(matches!(q.pop_front().unwrap(), CdcEvent::Commit { xid: 10, .. }));

        // Two committed short txns coalesce and flush immediately at cap=3
        batcher.stage_row(20, &key, &entry, 0, OpaqueCursor::from_u64(4), vec![CachedCol::Binary(2i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_commit(20, OpaqueCursor::from_u64(5), 2000, 20, &mut q).unwrap();
        batcher.stage_row(21, &key, &entry, 0, OpaqueCursor::from_u64(6), vec![CachedCol::Binary(3i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.stage_row(21, &key, &entry, 0, OpaqueCursor::from_u64(7), vec![CachedCol::Binary(4i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_commit(21, OpaqueCursor::from_u64(8), 2001, 21, &mut q).unwrap();
        assert_eq!(q.len(), 2);
        let CdcEvent::Data { xid, cursor, batch, .. } = q.pop_front().unwrap() else { panic!("expected Data"); };
        assert!(xid.is_none());
        assert_eq!(cursor, OpaqueCursor::from_u64(8), "coalesced short txns must emit latest commit end_lsn");
        assert_eq!(batch.batch.num_rows(), 3);
        assert!(matches!(q.pop_front().unwrap(), CdcEvent::Commit { xid: 21, .. }));

        // DDL / Truncate immediately flushes committed batch
        batcher.stage_row(30, &key, &entry, 0, OpaqueCursor::from_u64(9), vec![CachedCol::Binary(5i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_commit(30, OpaqueCursor::from_u64(10), 3000, 30, &mut q).unwrap();
        batcher.on_ddl_or_truncate(&mut q).unwrap();
        assert_eq!(q.len(), 2);
        q.clear();

        // Idle flush window flushes once elapsed >= idle_window_ms
        batcher.stage_row(40, &key, &entry, 0, OpaqueCursor::from_u64(11), vec![CachedCol::Binary(6i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_commit(40, OpaqueCursor::from_u64(12), 4000, 50, &mut q).unwrap();
        assert!(!batcher.flush_if_idle(54, &mut q).unwrap());
        assert!(batcher.flush_if_idle(55, &mut q).unwrap());
        assert_eq!(q.len(), 2);
        let CdcEvent::Data { cursor, .. } = q.pop_front().unwrap() else { panic!("expected Data"); };
        assert_eq!(cursor, OpaqueCursor::from_u64(12));
        q.clear();

        // Multi-table short txn stamps commit_cur with sequential sub_seq so same-LSN batches never collide
        let key2 = ("public".to_string(), "t2".to_string());
        let (_rel2, entry2) = make_tracked_table("t2", 2, vec![PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 }], &["id"]);
        batcher.stage_row(50, &key, &entry, 0, OpaqueCursor::from_u64(13), vec![CachedCol::Binary(7i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.stage_row(50, &key2, &entry2, 0, OpaqueCursor::from_u64(13), vec![CachedCol::Binary(8i32.to_be_bytes().to_vec())], 1, RowKind::Insert);
        batcher.on_commit(50, OpaqueCursor::from_u64(14), 5000, 60, &mut q).unwrap();
        let CdcEvent::Data { cursor: c1, .. } = q.pop_front().unwrap() else { panic!("expected Data 1"); };
        let CdcEvent::Data { cursor: c2, .. } = q.pop_front().unwrap() else { panic!("expected Data 2"); };
        assert_eq!(c1, OpaqueCursor::from_u64(14).with_sub_seq(1));
        assert_eq!(c2, OpaqueCursor::from_u64(14).with_sub_seq(2));
        assert!(matches!(q.pop_front().unwrap(), CdcEvent::Commit { xid: 50, .. }));
    }

    #[test]
    fn wide_multi_col_and_low_toast_target_rows_resolve_unchanged_toast_while_narrow_skips() {
        // 1) 8 TEXT columns of 350B each (2800B total, all < 512B) on REPLICA IDENTITY DEFAULT
        let mut wide_cols = vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }];
        for i in 0..8 {
            wide_cols.push(PgColumn { flags: 0, name: format!("c{i}"), type_oid: 25, atttypmod: -1 });
        }
        let (mut rel, mut entry) = make_tracked_table("wide_docs", 20, wide_cols, &["id"]);
        rel.replica_identity = b'd';
        entry.active_rel = Some(rel.clone());
        let key = ("public".to_string(), "wide_docs".to_string());
        let mut tables = BTreeMap::from([(key.clone(), entry)]);
        let rel_to_key = BTreeMap::from([(20u32, key)]);
        let rel_meta = BTreeMap::from([(20u32, rel)]);
        let (mut pending, mut queued) = (None, VecDeque::new());

        let vals: Vec<String> = (0..8).map(|i| format!("{:03}", i).repeat(117)).collect(); // 351B each
        let mut ins_fields = vec![TupleField::Text(b"42")];
        for v in &vals { ins_fields.push(TupleField::Text(v.as_bytes())); }
        dispatch_insert(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
            &mut queued, 20, &ins_fields, OpaqueCursor::from_u64(1),
        ).unwrap();

        // UPDATE modifies c0 and emits UnchangedToast for c1..c7 -> must NOT fail with UnresolvedToastColumn!
        let mut upd_fields = vec![TupleField::Text(b"42"), TupleField::Text(b"updated_c0")];
        for _ in 1..8 { upd_fields.push(TupleField::UnchangedToast); }
        dispatch_update(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
            &mut queued, 20, None, &upd_fields, OpaqueCursor::from_u64(2),
        ).unwrap();
        flush_pending_wal(&mut pending, 1, &mut queued).unwrap();
        let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else { panic!("expected Data"); };
        assert_eq!(batch.batch.num_rows(), 2);
        for (i, expected) in vals.iter().enumerate().skip(1) {
            let col = batch.batch.payload.column(i + 1).as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(col.value(1), expected.as_str(), "c{i} UnchangedToast must resolve from wide-row cache");
        }

        // 2) Low toast_tuple_target=128 scenario (4x 40B TEXT cols = 160B total) -> triggers cache!
        let low_target = [
            TupleField::Text(b"1"),
            TupleField::Text(&[b'a'; 40]),
            TupleField::Text(&[b'b'; 40]),
            TupleField::Text(&[b'c'; 40]),
            TupleField::Text(&[b'd'; 40]),
        ];
        assert!(tuple_may_trigger_toast(&low_target));

        // 3) Narrow binary OLTP tuple (id: 8B, val: 8B) -> stays off TOAST cache fast path!
        let narrow = [TupleField::Binary(&[0u8; 8]), TupleField::Binary(&[1u8; 8])];
        assert!(!tuple_may_trigger_toast(&narrow));
    }

    #[test]
    fn pgoutput_text_bigint_wide_row_and_18b_external_varlena_resolve_unchanged_toast() {
        // Case A & B: 13 BIGINT cols ("0" = 1B text, 8B PG heap each) + 1 TEXT col (20B and 18B!).
        // PG heap size is 24 + 104 + 19..21 = 147..149B > 128 (toast_tuple_target=128) and
        // 18B + 1B short header = 19B > TOAST_POINTER_SIZE (18B) under STORAGE EXTERNAL.
        for (tbl_name, rel_id, payload) in [
            ("low_tgt_20b", 30u32, "T".repeat(20)),
            ("ext_18b", 31u32, "E".repeat(18)),
        ] {
            let mut cols = vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }];
            for i in 1..13 {
                cols.push(PgColumn { flags: 0, name: format!("b{i}"), type_oid: 20, atttypmod: -1 });
            }
            cols.push(PgColumn { flags: 0, name: "txt".into(), type_oid: 25, atttypmod: -1 });
            let (mut rel, mut entry) = make_tracked_table(tbl_name, rel_id, cols, &["id"]);
            rel.replica_identity = b'd';
            entry.active_rel = Some(rel.clone());
            let key = ("public".to_string(), tbl_name.to_string());
            let mut tables = BTreeMap::from([(key.clone(), entry)]);
            let rel_to_key = BTreeMap::from([(rel_id, key)]);
            let rel_meta = BTreeMap::from([(rel_id, rel)]);
            let (mut pending, mut queued) = (None, VecDeque::new());

            let mut ins = vec![TupleField::Text(b"7")];
            for _ in 1..13 { ins.push(TupleField::Text(b"0")); }
            ins.push(TupleField::Text(payload.as_bytes()));
            dispatch_insert(
                &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
                &mut queued, rel_id, &ins, OpaqueCursor::from_u64(1),
            ).unwrap();

            let mut upd = vec![TupleField::Text(b"7"), TupleField::Text(b"9")];
            for _ in 2..13 { upd.push(TupleField::Text(b"0")); }
            upd.push(TupleField::UnchangedToast);
            dispatch_update(
                &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
                &mut queued, rel_id, None, &upd, OpaqueCursor::from_u64(2),
            ).unwrap();
            flush_pending_wal(&mut pending, 1, &mut queued).unwrap();

            let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else { panic!("expected Data"); };
            assert_eq!(batch.batch.num_rows(), 2);
            let txt = batch.batch.payload.column(13).as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(txt.value(1), payload.as_str(), "{tbl_name}: UnchangedToast must resolve cleanly");
        }

        // Case C: 6 INTERVAL cols (OID 1186, 16B fixed PG heap, 2B text) + 18B TEXT -> triggers with schema!
        let iv_schema = Schema::new(vec![
            pg_col_to_arrow_field("i0", 1186, -1, true),
            pg_col_to_arrow_field("i1", 1186, -1, true),
            pg_col_to_arrow_field("i2", 1186, -1, true),
            pg_col_to_arrow_field("i3", 1186, -1, true),
            pg_col_to_arrow_field("i4", 1186, -1, true),
            pg_col_to_arrow_field("i5", 1186, -1, true),
            pg_col_to_arrow_field("txt", 25, -1, true),
        ]);
        let iv_tuple = [
            TupleField::Text(b"0s"), TupleField::Text(b"0s"), TupleField::Text(b"0s"),
            TupleField::Text(b"0s"), TupleField::Text(b"0s"), TupleField::Text(b"0s"),
            TupleField::Text(&[b'x'; 18]),
        ];
        assert!(tuple_may_trigger_toast_with_schema(&iv_tuple, Some(&iv_schema)));

        // Case D: 17B varlena (17 + 1 = 18 <= TOAST_POINTER_SIZE) stays off TOAST cache fast path!
        let mut sub_toast = vec![TupleField::Text(b"0"); 13];
        sub_toast.push(TupleField::Text(&[b'z'; 17]));
        assert!(!tuple_may_trigger_toast(&sub_toast));
    }

    #[test]
    fn structured_varlena_oids_int4_array_polygon_int8range_and_5b_jsonb_resolve_unchanged_toast() {
        // Every structured varlena below has text < 18B yet on-disk VARSIZE > 18B (TOAST_POINTER_SIZE):
        //   INT4[] (OID 1007): "{1}" (n=3, 28B), POLYGON (OID 604): "((0,0))" (n=7, 56B),
        //   INT8RANGE (OID 3926): "[1,2)" (n=5, 25B), JSONB (OID 3802): "[0,0]" (n=5, 24B).
        for (idx, (tbl_name, type_oid, literal)) in [
            ("sv_int4_arr", 1007u32, "{1}"),
            ("sv_polygon", 604u32, "((0,0))"),
            ("sv_int8range", 3926u32, "[1,2)"),
            ("sv_jsonb_5b", 3802u32, "[0,0]"),
        ]
        .into_iter()
        .enumerate()
        {
            let rel_id = 40u32 + idx as u32;
            let mut cols = vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }];
            for i in 1..10 {
                cols.push(PgColumn { flags: 0, name: format!("b{i}"), type_oid: 20, atttypmod: -1 });
            }
            cols.push(PgColumn { flags: 0, name: "sv".into(), type_oid, atttypmod: -1 });
            let (mut rel, mut entry) = make_tracked_table(tbl_name, rel_id, cols, &["id"]);
            rel.replica_identity = b'd';
            entry.active_rel = Some(rel.clone());
            let key = ("public".to_string(), tbl_name.to_string());
            let mut tables = BTreeMap::from([(key.clone(), entry)]);
            let rel_to_key = BTreeMap::from([(rel_id, key)]);
            let rel_meta = BTreeMap::from([(rel_id, rel)]);
            let (mut pending, mut queued) = (None, VecDeque::new());

            let mut ins = vec![TupleField::Text(b"11")];
            for _ in 1..10 { ins.push(TupleField::Text(b"0")); }
            ins.push(TupleField::Text(literal.as_bytes()));
            dispatch_insert(
                &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
                &mut queued, rel_id, &ins, OpaqueCursor::from_u64(1),
            ).unwrap();

            let mut upd = vec![TupleField::Text(b"11"), TupleField::Text(b"99")];
            for _ in 2..10 { upd.push(TupleField::Text(b"0")); }
            upd.push(TupleField::UnchangedToast);
            dispatch_update(
                &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
                &mut queued, rel_id, None, &upd, OpaqueCursor::from_u64(2),
            ).unwrap();
            flush_pending_wal(&mut pending, 1, &mut queued).unwrap();

            let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else { panic!("expected Data"); };
            assert_eq!(batch.batch.num_rows(), 2);
            let sv = batch.batch.payload.column(10).as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(sv.value(1), literal, "{tbl_name}: UnchangedToast must resolve cleanly");
        }

        // Compact 3-column table (id BIGINT + 2x POLYGON "((0,0))" = 24 + 8 + 56 + 56 = 144B > 128B toast_tuple_target):
        // verifies pg_col_min_heap_bytes accounts for POLYGON's 56B heap size even with few columns!
        let poly_schema = Schema::new(vec![
            pg_col_to_arrow_field("id", 20, -1, false),
            pg_col_to_arrow_field("p1", 604, -1, true),
            pg_col_to_arrow_field("p2", 604, -1, true),
        ]);
        let poly_tuple = [TupleField::Text(b"1"), TupleField::Text(b"((0,0))"), TupleField::Text(b"((0,0))")];
        assert!(tuple_may_trigger_toast_with_schema(&poly_tuple, Some(&poly_schema)));
    }

    #[test]
    fn cross_txn_and_pending_wal_guard_exact_dlq_schema_before_coalescing() {
        let key = ("public".to_string(), "orders".to_string());
        // 1) Type widen: Int32 -> Int64 (previously panicked at wal_columnar.rs:202!)
        let (_, e_i32) = make_tracked_table("orders", 1, vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
            PgColumn { flags: 0, name: "amt".into(), type_oid: 1700, atttypmod: pack_typmod(10, 2) },
        ], &["id"]);
        let (_, e_i64_add) = make_tracked_table("orders", 1, vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "amt".into(), type_oid: 1700, atttypmod: pack_typmod(10, 2) },
            PgColumn { flags: 0, name: "extra".into(), type_oid: 25, atttypmod: -1 },
        ], &["id"]);
        // 2) Decimal scale change: Decimal128(10, 2) -> Decimal128(10, 4) (same WalColBuf variant, different scale!)
        let (_, e_dec4) = make_tracked_table("orders", 1, vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "amt".into(), type_oid: 1700, atttypmod: pack_typmod(10, 4) },
            PgColumn { flags: 0, name: "extra".into(), type_oid: 25, atttypmod: -1 },
        ], &["id"]);

        // PendingWalBatch::matches MUST reject schema or changed_cols_mask changes for the same (table_key, xid, subxid)
        let pb = PendingWalBatch::new(&key, &e_i32, Some(1), None, 100, OpaqueCursor::from_u64(1), None).unwrap();
        assert!(pb.matches(&key, &e_i32.dlq_schema, Some(1), None, None));
        assert!(!pb.matches(&key, &e_i32.dlq_schema, Some(1), None, Some(&[true, false])));
        assert!(!pb.matches(&key, &e_i64_add.dlq_schema, Some(1), None, None));
        assert!(!pb.matches(&key, &e_dec4.dlq_schema, Some(1), None, None));

        // CrossTxnMicroBatcher::on_commit MUST flush cb instead of coalescing across type widen, col add, or Decimal scale change!
        let mut batcher = CrossTxnMicroBatcher::new(1, 64, 5);
        let mut q = VecDeque::new();
        batcher.stage_row(1, &key, &e_i32, 10, OpaqueCursor::from_u64(10), vec![CachedCol::Text(b"7".to_vec()), CachedCol::Text(b"12.34".to_vec())], 1, RowKind::Insert);
        batcher.on_commit(1, OpaqueCursor::from_u64(11), 100, 1, &mut q).unwrap();
        assert!(q.is_empty(), "txn 1 buffered in cross_txn");

        batcher.stage_row(2, &key, &e_i64_add, 20, OpaqueCursor::from_u64(20), vec![CachedCol::Text(b"9000000001".to_vec()), CachedCol::Text(b"56.78".to_vec()), CachedCol::Text(b"hi".to_vec())], 1, RowKind::Insert);
        batcher.on_commit(2, OpaqueCursor::from_u64(21), 200, 2, &mut q).unwrap();
        assert_eq!(q.len(), 2, "txn 1 must flush before buffering mismatched schema txn 2");

        batcher.stage_row(3, &key, &e_dec4, 30, OpaqueCursor::from_u64(30), vec![CachedCol::Text(b"9000000002".to_vec()), CachedCol::Text(b"1.2345".to_vec()), CachedCol::Text(b"ok".to_vec())], 1, RowKind::Insert);
        batcher.on_commit(3, OpaqueCursor::from_u64(31), 300, 3, &mut q).unwrap();
        batcher.flush_committed(&mut q).unwrap();

        let batches: Vec<_> = q.into_iter().filter_map(|e| match e { CdcEvent::Data { batch, .. } => Some(batch.batch.payload), _ => None }).collect();
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 7);
        assert_eq!(batches[0].column(1).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 1234);
        assert_eq!(batches[1].num_columns(), 3);
        assert_eq!(batches[1].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 9_000_000_001);
        assert_eq!(batches[1].column(1).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 5678);
        assert_eq!(batches[1].column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hi");
        assert_eq!(batches[2].num_columns(), 3);
        let d4 = batches[2].column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(d4.data_type(), &DataType::Decimal128(10, 4));
        assert_eq!(d4.value(0), 12_345);
    }

    #[test]
    fn pending_wal_batch_into_event_sets_has_z_weights_flag_for_sidecar_ipc() {
        use std::io::Cursor;
        use deltaring_connector::{SidecarFrame, SidecarFrameReader, SidecarFrameWriter};
        use deltaring_core::frame_flags;

        let cols = vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
            PgColumn { flags: 0, name: "val".into(), type_oid: 25, atttypmod: -1 },
        ];
        let (rel, entry) = make_tracked_table("items", 77, cols, &["id"]);
        let key = ("public".to_string(), "items".to_string());
        let mut tables = BTreeMap::from([(key.clone(), entry)]);
        let rel_to_key = BTreeMap::from([(77u32, key)]);
        let rel_meta = BTreeMap::from([(77u32, rel)]);
        let (mut pending, mut queued) = (None, VecDeque::new());

        dispatch_insert(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(10), None,
            &mut queued, 77, &[TupleField::Text(b"1"), TupleField::Text(b"a")],
            OpaqueCursor::from_u64(10),
        ).unwrap();
        dispatch_delete(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(10), None,
            &mut queued, 77, OldTuple::Full(vec![TupleField::Text(b"1"), TupleField::Text(b"a")]).as_ref(),
            OpaqueCursor::from_u64(20),
        ).unwrap();
        flush_pending_wal(&mut pending, 1, &mut queued).unwrap();

        let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else {
            panic!("expected Data event");
        };
        assert_eq!(batch.batch.z_weights.as_ref().unwrap().as_ref(), &[1, -1]);
        assert_ne!(
            batch.batch.envelope.flags & frame_flags::HAS_Z_WEIGHTS,
            0,
            "PendingWalBatch::into_event must set frame_flags::HAS_Z_WEIGHTS"
        );

        let mut wire = Vec::new();
        SidecarFrameWriter::new(&mut wire).write_batch(&batch.batch).unwrap();
        let frame = SidecarFrameReader::new(Cursor::new(&wire)).read_frame().unwrap().unwrap();
        let SidecarFrame::Batch(decoded) = frame else { panic!("expected SidecarFrame::Batch"); };
        assert_eq!(decoded.z_weights.as_ref().unwrap().as_ref(), &[1, -1]);
    }

    #[test]
    fn dirty_fast_path_update_isolates_pair_and_evicts_stale_toast_instead_of_upserting() {
        let cols = vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ];
        let (rel, entry) = make_tracked_table("docs", 88, cols, &["id"]);
        let key = ("public".to_string(), "docs".to_string());
        let mut tables = BTreeMap::from([(key.clone(), entry)]);
        let rel_to_key = BTreeMap::from([(88u32, key.clone())]);
        let rel_meta = BTreeMap::from([(88u32, rel)]);
        let (mut pending, mut queued) = (None, VecDeque::new());

        let big_v1 = "V".repeat(512);
        let big_dirty = "D".repeat(512);
        // Seed id=1 and id=2 into TOAST cache via clean inserts
        for id in [b"1".as_slice(), b"2".as_slice()] {
            dispatch_insert(
                &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(1), None,
                &mut queued, 88, &[TupleField::Text(id), TupleField::Text(b"2026-01-01"), TupleField::Text(big_v1.as_bytes())],
                OpaqueCursor::from_u64(1),
            ).unwrap();
        }
        tables.get_mut(&key).unwrap().apply_commit(1);
        flush_pending_wal(&mut pending, 1, &mut queued).unwrap();
        queued.clear();

        // 1) OldTuple::Full dirty update on id=1 -> marks BOTH rows dirty AND evicts stale TOAST (never upserts big_dirty!)
        let old_full = OldTuple::Full(vec![TupleField::Text(b"1"), TupleField::Text(b"2026-01-01"), TupleField::Text(big_v1.as_bytes())]);
        dispatch_update(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(2), None, &mut queued, 88,
            Some(old_full.as_ref()),
            &[TupleField::Text(b"1"), TupleField::Text(b"infinity"), TupleField::Text(big_dirty.as_bytes())],
            OpaqueCursor::from_u64(2),
        ).unwrap();
        // 2) OldTuple::None dirty update on id=2 -> marks row dirty AND evicts stale TOAST!
        dispatch_update(
            &mut pending, &mut tables, &rel_to_key, &rel_meta, 1, 0, Some(2), None, &mut queued, 88,
            None, &[TupleField::Text(b"2"), TupleField::Text(b"infinity"), TupleField::Text(big_dirty.as_bytes())],
            OpaqueCursor::from_u64(3),
        ).unwrap();
        tables.get_mut(&key).unwrap().apply_commit(2);
        flush_pending_wal(&mut pending, 1, &mut queued).unwrap();

        let CdcEvent::Data { batch, .. } = queued.pop_front().unwrap() else { panic!("expected Data"); };
        assert_eq!(batch.batch.num_rows(), 3);
        assert_eq!(batch.batch.dlq_count(), 3, "all 3 rows (full pair + default dirty row) must be DLQ-isolated");
        assert!(!batch.batch.is_row_valid(0) && !batch.batch.is_row_valid(1) && !batch.batch.is_row_valid(2));
        // Both id=1 and id=2 must be evicted from toast_cache!
        assert_eq!(tables.get(&key).unwrap().toast_cache.used_bytes(), 0, "stale TOAST for id=1 & id=2 must be evicted");
    }
}
