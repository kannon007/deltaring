//! Columnar WAL Micro-Batch Accumulator for [`PgMultiplexedCdcStream`] (`cdc_stream_batch`).
//!
//! Coalesces contiguous text-format `INSERT` / `UPDATE` / `DELETE` WAL tuples for the same
//! `(table, xid, subxid)` into columnar Arrow batches (up to `WAL_MICRO_BATCH_MAX_ROWS`) via
//! [`decode_text_rows_columnar`], avoiding per-row `RecordBatch` allocations, per-row
//! `RowConverter` PK encoding, and unnecessary TOAST cache cloning for normal small OLTP tuples.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow_buffer::ScalarBuffer;
use arrow_schema::SchemaRef;
use deltaring_connector::{CdcEvent, ChangelogBatch, ConnectorError, OpaqueCursor, RowKind, TableId};

use crate::pg_wal::cdc_stream_dml::{
    handle_delete, handle_insert, handle_update, pg_err, PgTrackedTable,
};
use crate::pg_wal::cdc_stream_meta::permute_tuple_to_parent;
use crate::pg_wal::pgoutput::{OldTuple, PgRelation, TupleField};
use crate::pg_wal::tuple_text_builder::decode_text_rows_columnar;
use crate::pg_wal::wire::pg_ts_us_to_unix_us;

/// Maximum rows coalesced into one columnar `CdcEvent::Data` batch before flushing.
pub(super) const WAL_MICRO_BATCH_MAX_ROWS: usize = 2048;

type WalTextRow = Vec<Option<Vec<u8>>>;

/// Conservative byte threshold well below PostgreSQL's ~2 KiB `TOAST_TUPLE_THRESHOLD`.
/// Tuples where every column is `< TOAST_CACHE_MIN_COL_BYTES` cannot be externally TOASTed.
const TOAST_CACHE_MIN_COL_BYTES: usize = 512;

pub(super) struct PendingWalBatch {
    table_key: (String, String),
    table_id: TableId,
    table_ord: u32,
    schema: SchemaRef,
    xid: Option<u64>,
    subxid: Option<u64>,
    last_ts_us: i64,
    last_cur: OpaqueCursor,
    rows: Vec<WalTextRow>,
    weights: Vec<i32>,
    kinds: Vec<u8>,
}

impl PendingWalBatch {
    fn matches(&self, key: &(String, String), xid: Option<u64>, subxid: Option<u64>) -> bool {
        self.table_key == *key && self.xid == xid && self.subxid == subxid
    }
}

/// Flushes any buffered columnar WAL rows into `queued` as a single `CdcEvent::Data`.
pub(super) fn flush_pending_wal(
    pending: &mut Option<PendingWalBatch>,
    pipeline_id: u32,
    queued: &mut VecDeque<CdcEvent>,
) -> Result<(), ConnectorError> {
    let Some(buf) = pending.take() else { return Ok(()); };
    if buf.rows.is_empty() {
        return Ok(());
    }
    let ts = pg_ts_us_to_unix_us(buf.last_ts_us);
    let mut db = decode_text_rows_columnar(
        &buf.schema,
        &buf.rows,
        pipeline_id,
        buf.table_ord,
        0,
        1,
        ts,
        1,
    )
    .map_err(pg_err)?;
    db.z_weights = Some(ScalarBuffer::from(buf.weights));
    let cb = ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(buf.kinds));
    queued.push_back(CdcEvent::Data {
        xid: buf.xid,
        table: buf.table_id,
        cursor: buf.last_cur,
        batch: cb,
    });
    Ok(())
}

fn tuple_is_fast_small_text(fields: &[TupleField<'_>], expected_cols: usize) -> bool {
    if fields.len() != expected_cols {
        return false;
    }
    fields.iter().all(|f| match f {
        TupleField::Null => true,
        TupleField::Text(b) => b.len() < TOAST_CACHE_MIN_COL_BYTES,
        TupleField::Binary(_) | TupleField::UnchangedToast => false,
    })
}

fn fields_to_text_row(fields: &[TupleField<'_>]) -> WalTextRow {
    let mut row = Vec::with_capacity(fields.len());
    for f in fields {
        match f {
            TupleField::Null => row.push(None),
            TupleField::Text(b) => row.push(Some(b.to_vec())),
            TupleField::Binary(_) | TupleField::UnchangedToast => row.push(None),
        }
    }
    row
}

fn align_fast<'a>(
    rel_meta: &BTreeMap<u32, PgRelation>,
    rel_id: u32,
    parent_rel: &PgRelation,
    tuple: &'a [TupleField<'a>],
) -> Option<Vec<TupleField<'a>>> {
    match rel_meta.get(&rel_id) {
        Some(child_rel) if child_rel.columns != parent_rel.columns => {
            Some(permute_tuple_to_parent(child_rel, parent_rel, tuple))
        }
        _ => None,
    }
}

fn pk_indices_for_spec(entry: &PgTrackedTable) -> Option<Vec<usize>> {
    let mut idxs = Vec::with_capacity(entry.spec.pk_columns.len());
    for pk in &entry.spec.pk_columns {
        idxs.push(entry.spec.schema.index_of(pk).ok()?);
    }
    Some(idxs)
}

#[allow(clippy::too_many_arguments)]
fn push_rows_into_pending(
    pending: &mut Option<PendingWalBatch>,
    pipeline_id: u32,
    queued: &mut VecDeque<CdcEvent>,
    key: &(String, String),
    entry: &PgTrackedTable,
    xid: Option<u64>,
    subxid: Option<u64>,
    last_ts_us: i64,
    cur: OpaqueCursor,
    to_push: &[(WalTextRow, i32, RowKind)],
) -> Result<(), ConnectorError> {
    let need_flush = pending.as_ref().is_some_and(|b| {
        !b.matches(key, xid, subxid) || b.rows.len() + to_push.len() > WAL_MICRO_BATCH_MAX_ROWS
    });
    if need_flush {
        flush_pending_wal(pending, pipeline_id, queued)?;
    }
    let buf = pending.get_or_insert_with(|| PendingWalBatch {
        table_key: key.clone(),
        table_id: entry.spec.id.clone(),
        table_ord: entry.table_ord,
        schema: Arc::clone(&entry.spec.schema),
        xid,
        subxid,
        last_ts_us,
        last_cur: cur.clone(),
        rows: Vec::with_capacity(64),
        weights: Vec::with_capacity(64),
        kinds: Vec::with_capacity(64),
    });
    buf.last_ts_us = last_ts_us;
    buf.last_cur = cur;
    for (row, w, kind) in to_push {
        buf.rows.push(row.clone());
        buf.weights.push(*w);
        buf.kinds.push(*kind as u8);
    }
    if buf.rows.len() >= WAL_MICRO_BATCH_MAX_ROWS {
        flush_pending_wal(pending, pipeline_id, queued)?;
    }
    Ok(())
}

/// Attempts fast columnar buffering for a small text `INSERT`. Returns `Ok(true)` if handled.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_buffer_insert(
    pending: &mut Option<PendingWalBatch>,
    tables: &BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    tuple: &[TupleField<'_>],
    cur: &OpaqueCursor,
) -> Result<bool, ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id) else { return Ok(true); };
    let Some(entry) = tables.get(key) else { return Ok(true); };
    if entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty() {
        return Ok(false);
    }
    let Some(parent_rel) = entry.active_rel.as_ref() else { return Ok(false); };
    let perm = align_fast(rel_meta, rel_id, parent_rel, tuple);
    let eff = perm.as_deref().unwrap_or(tuple);
    if !tuple_is_fast_small_text(eff, entry.spec.schema.fields().len()) {
        return Ok(false);
    }
    let row = fields_to_text_row(eff);
    push_rows_into_pending(
        pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(),
        &[(row, 1, RowKind::Insert)],
    )?;
    Ok(true)
}

/// Attempts fast columnar buffering for a small text `UPDATE` with `OldTuple::Full`.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_buffer_update(
    pending: &mut Option<PendingWalBatch>,
    tables: &BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    old_tuple: Option<&OldTuple<'_>>,
    new_tuple: &[TupleField<'_>],
    cur: &OpaqueCursor,
) -> Result<bool, ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id) else { return Ok(true); };
    let Some(entry) = tables.get(key) else { return Ok(true); };
    if entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty() {
        return Ok(false);
    }
    let Some(parent_rel) = entry.active_rel.as_ref() else { return Ok(false); };
    let Some(OldTuple::Full(old_fs)) = old_tuple else { return Ok(false); };
    let ncols = entry.spec.schema.fields().len();
    let perm_old = align_fast(rel_meta, rel_id, parent_rel, old_fs);
    let perm_new = align_fast(rel_meta, rel_id, parent_rel, new_tuple);
    let eff_old = perm_old.as_deref().unwrap_or(old_fs);
    let eff_new = perm_new.as_deref().unwrap_or(new_tuple);
    if !tuple_is_fast_small_text(eff_old, ncols) || !tuple_is_fast_small_text(eff_new, ncols) {
        return Ok(false);
    }
    let Some(pk_idxs) = pk_indices_for_spec(entry) else { return Ok(false); };
    if pk_idxs.iter().any(|&i| matches!(eff_old[i], TupleField::Null) || matches!(eff_new[i], TupleField::Null)) {
        return Ok(false);
    }
    let pk_changed = pk_idxs.iter().any(|&i| eff_old[i] != eff_new[i]);
    let before_kind = if pk_changed { RowKind::Delete } else { RowKind::UpdateBefore };
    let old_row = fields_to_text_row(eff_old);
    let new_row = fields_to_text_row(eff_new);
    push_rows_into_pending(
        pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(),
        &[(old_row, -1, before_kind), (new_row, 1, RowKind::UpdateAfter)],
    )?;
    Ok(true)
}

/// Attempts fast columnar buffering for a small text `DELETE` with `OldTuple::Full`.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_buffer_delete(
    pending: &mut Option<PendingWalBatch>,
    tables: &BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    old_tuple: &OldTuple<'_>,
    cur: &OpaqueCursor,
) -> Result<bool, ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id) else { return Ok(true); };
    let Some(entry) = tables.get(key) else { return Ok(true); };
    if entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty() {
        return Ok(false);
    }
    let Some(parent_rel) = entry.active_rel.as_ref() else { return Ok(false); };
    let OldTuple::Full(old_fs) = old_tuple else { return Ok(false); };
    let perm = align_fast(rel_meta, rel_id, parent_rel, old_fs);
    let eff = perm.as_deref().unwrap_or(old_fs);
    if !tuple_is_fast_small_text(eff, entry.spec.schema.fields().len()) {
        return Ok(false);
    }
    let row = fields_to_text_row(eff);
    push_rows_into_pending(
        pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(),
        &[(row, -1, RowKind::Delete)],
    )?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_insert(
    pending: &mut Option<PendingWalBatch>,
    tables: &mut BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    tuple: &[TupleField<'_>],
    cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    if try_buffer_insert(pending, tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, tuple, &cur)? {
        return Ok(());
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_insert(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_update(
    pending: &mut Option<PendingWalBatch>,
    tables: &mut BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    old_tuple: Option<&OldTuple<'_>>,
    new_tuple: &[TupleField<'_>],
    cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    if try_buffer_update(pending, tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, new_tuple, &cur)? {
        return Ok(());
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_update(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, new_tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_delete(
    pending: &mut Option<PendingWalBatch>,
    tables: &mut BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32,
    last_ts: i64,
    xid: Option<u64>,
    subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>,
    rel_id: u32,
    old_tuple: &OldTuple<'_>,
    cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    if try_buffer_delete(pending, tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, &cur)? {
        return Ok(());
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_delete(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, cur)
}
