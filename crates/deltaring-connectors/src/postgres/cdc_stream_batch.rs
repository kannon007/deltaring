//! Columnar WAL micro-batch accumulator supporting `Text` + `Binary` tuples, on-demand TOAST
//! backfill, 1-bit `dlq_mask` isolation, and strict-boundary cross-short-txn micro-batching.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringViewBuilder,
    Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{CdcEvent, ChangelogBatch, ConnectorError, OpaqueCursor, RowKind, TableId};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::pg_wal::cdc_stream_dml::{handle_delete, handle_insert, handle_update, pg_err, stage_toast, PgTrackedTable};
use crate::pg_wal::cdc_stream_meta::permute_tuple_to_parent;
use crate::pg_wal::pg_copy_binary::{
    format_pg_binary_numeric_text, parse_pg_binary_jsonb, parse_pg_binary_numeric,
    parse_pg_binary_uuid,
};
use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY,
};
use crate::pg_wal::pgoutput::{OldTuple, PgRelation, TupleField};
use crate::pg_wal::toast_cache::{CachedCol, CachedRow, StagedToastOp};
use crate::pg_wal::wire::{pg_ts_us_to_unix_us, PgWalError, PG_EPOCH_UNIX_OFFSET_US};

pub(super) const WAL_MICRO_BATCH_MAX_ROWS: usize = 4096;
const TOAST_CACHE_MIN_COL_BYTES: usize = 512;
pub(crate) const DEFAULT_IDLE_FLUSH_WINDOW_MS: u64 = 5;

fn nullable_schema(schema: &SchemaRef) -> SchemaRef {
    let fs = schema.fields().iter().map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone()))).collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fs, schema.metadata().clone()))
}

fn decode_col(field: &Field, col_idx: usize, rows: &[CachedRow], row_dirty: &mut [bool]) -> Result<ArrayRef, PgWalError> {
    let n = rows.len();
    macro_rules! col_prim {
        ($builder:expr, $txt:expr, $bin:expr) => {{
            let mut b = $builder;
            for (r, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    CachedCol::Null => b.append_null(),
                    CachedCol::Text(raw) => match std::str::from_utf8(raw).ok().and_then($txt) { Some(v) => b.append_value(v), None => { b.append_null(); row_dirty[r] = true; } },
                    CachedCol::Binary(raw) => match $bin(raw.as_slice()) { Some(v) => b.append_value(v), None => { b.append_null(); row_dirty[r] = true; } },
                }
            }
            b.finish()
        }};
    }
    let pg_oid = field.metadata().get(PG_OID_META_KEY).map(String::as_str);
    match field.data_type() {
        DataType::Boolean => Ok(Arc::new(col_prim!(BooleanBuilder::with_capacity(n), |s| match s { "t" | "true" | "1" => Some(true), "f" | "false" | "0" => Some(false), _ => None }, |b: &[u8]| (b.len() == 1).then(|| b[0] != 0)))),
        DataType::Int16 => Ok(Arc::new(col_prim!(Int16Builder::with_capacity(n), |s| s.parse::<i16>().ok(), |b: &[u8]| b.try_into().ok().map(i16::from_be_bytes)))),
        DataType::Int32 => Ok(Arc::new(col_prim!(Int32Builder::with_capacity(n), |s| s.parse::<i32>().ok(), |b: &[u8]| b.try_into().ok().map(i32::from_be_bytes)))),
        DataType::Int64 => {
            let is_oid = pg_oid == Some("26");
            Ok(Arc::new(col_prim!(Int64Builder::with_capacity(n), |s| s.parse::<i64>().ok(), |b: &[u8]| if is_oid { b.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a))) } else { b.try_into().ok().map(i64::from_be_bytes) })))
        }
        DataType::Float32 => Ok(Arc::new(col_prim!(Float32Builder::with_capacity(n), |s| s.parse::<f32>().ok().filter(|v| v.is_finite()), |b: &[u8]| b.try_into().ok().map(f32::from_be_bytes).filter(|v| v.is_finite())))),
        DataType::Float64 => Ok(Arc::new(col_prim!(Float64Builder::with_capacity(n), |s| s.parse::<f64>().ok().filter(|v| v.is_finite()), |b: &[u8]| b.try_into().ok().map(f64::from_be_bytes).filter(|v| v.is_finite())))),
        DataType::Decimal128(p, s) => Ok(Arc::new(col_prim!(Decimal128Builder::with_capacity(n), |t| parse_pg_decimal128(t, *p, *s), |b: &[u8]| parse_pg_binary_numeric(b, *s, *p)).with_precision_and_scale(*p, *s)?)),
        DataType::Date32 => Ok(Arc::new(col_prim!(Date32Builder::with_capacity(n), parse_pg_date, |b: &[u8]| { let d = i32::from_be_bytes(b.try_into().ok()?); (d != i32::MIN && d != i32::MAX).then(|| d.checked_add(PG_DATE_UNIX_OFFSET_DAYS))? }))),
        DataType::Time64(TimeUnit::Microsecond) => Ok(Arc::new(col_prim!(Time64MicrosecondBuilder::with_capacity(n), parse_pg_time_us, |b: &[u8]| { let us = i64::from_be_bytes(b.try_into().ok()?); (0..US_PER_DAY).contains(&us).then_some(us) }))),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let with_tz = tz.is_some();
            Ok(Arc::new(col_prim!(TimestampMicrosecondBuilder::with_capacity(n), |t| if with_tz { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) }, |b: &[u8]| { let us = i64::from_be_bytes(b.try_into().ok()?); (us != i64::MIN && us != i64::MAX).then(|| us.checked_add(PG_EPOCH_UNIX_OFFSET_US))? }).with_timezone_opt(tz.clone())))
        }
        DataType::Utf8View => {
            let mut b = StringViewBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                let ok = match &row[col_idx] {
                    CachedCol::Null => { b.append_null(); true }
                    CachedCol::Text(raw) => std::str::from_utf8(raw).map(|s| b.append_value(s)).is_ok(),
                    CachedCol::Binary(raw) => match pg_oid {
                        Some("2950") => parse_pg_binary_uuid(raw).map(|u| b.append_value(&u)).is_some(),
                        Some("3802") => parse_pg_binary_jsonb(raw).and_then(|s| std::str::from_utf8(s).ok()).map(|s| b.append_value(s)).is_some(),
                        Some("1700") => format_pg_binary_numeric_text(raw).map(|s| b.append_value(&s)).is_some(),
                        _ => std::str::from_utf8(raw).map(|s| b.append_value(s)).is_ok(),
                    },
                };
                if !ok { b.append_null(); row_dirty[r] = true; }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::BinaryView => {
            let mut b = BinaryViewBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match &row[col_idx] {
                    CachedCol::Null => b.append_null(),
                    CachedCol::Binary(raw) => b.append_value(raw.as_slice()),
                    CachedCol::Text(raw) => match parse_pg_bytea(raw) { Some(bytes) => b.append_value(&bytes), None => { b.append_null(); row_dirty[r] = true; } },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(PgWalError::Protocol(format!("unsupported Arrow target type {other:?}"))),
    }
}

pub(crate) fn decode_cached_rows_columnar(
    schema: &SchemaRef, rows: &[CachedRow], pipeline_id: u32, table_id: u32, watermark_ts: i64,
) -> Result<DeltaBatch, PgWalError> {
    let dlq_schema = nullable_schema(schema);
    if rows.is_empty() {
        return Ok(DeltaBatch::try_new(FrameEnvelope::new_data(pipeline_id, table_id, 0, 1, watermark_ts, 1, 0), RecordBatch::new_empty(dlq_schema), None, None)?);
    }
    let (mut row_dirty, mut arrays) = (vec![false; rows.len()], Vec::with_capacity(dlq_schema.fields().len()));
    for (col_idx, field) in dlq_schema.fields().iter().enumerate() { arrays.push(decode_col(field, col_idx, rows, &mut row_dirty)?); }
    let payload = RecordBatch::try_new_with_options(dlq_schema, arrays, &RecordBatchOptions::new().with_row_count(Some(rows.len())))?;
    let mut dlq = LazyDlqBuilder::new(rows.len());
    for (idx, &dirty) in row_dirty.iter().enumerate() { if dirty { dlq.mark_dirty(idx, DlqErrorCode::ParseError); } }
    let (dlq_mask, dlq_entries) = dlq.finish();
    let mut db = DeltaBatch::try_new(FrameEnvelope::new_data(pipeline_id, table_id, 0, 1, watermark_ts, 1, payload.num_rows() as u32), payload, dlq_mask, None)?;
    db.dlq_entries = dlq_entries;
    Ok(db)
}

pub(super) struct PendingWalBatch {
    table_key: (String, String), table_id: TableId, table_ord: u32, schema: SchemaRef,
    xid: Option<u64>, subxid: Option<u64>, last_ts_us: i64, last_cur: OpaqueCursor,
    rows: Vec<CachedRow>, weights: Vec<i32>, kinds: Vec<u8>,
}

impl PendingWalBatch {
    fn new(key: &(String, String), entry: &PgTrackedTable, xid: Option<u64>, subxid: Option<u64>, last_ts_us: i64, cur: OpaqueCursor) -> Self {
        Self { table_key: key.clone(), table_id: entry.spec.id.clone(), table_ord: entry.table_ord, schema: Arc::clone(&entry.spec.schema), xid, subxid, last_ts_us, last_cur: cur, rows: Vec::with_capacity(64), weights: Vec::with_capacity(64), kinds: Vec::with_capacity(64) }
    }
    fn matches(&self, key: &(String, String), xid: Option<u64>, subxid: Option<u64>) -> bool { self.table_key == *key && self.xid == xid && self.subxid == subxid }
    fn into_event(self, pipeline_id: u32) -> Result<CdcEvent, ConnectorError> {
        let mut db = decode_cached_rows_columnar(&self.schema, &self.rows, pipeline_id, self.table_ord, pg_ts_us_to_unix_us(self.last_ts_us)).map_err(pg_err)?;
        db.z_weights = Some(ScalarBuffer::from(self.weights));
        Ok(CdcEvent::Data { xid: self.xid, table: self.table_id, cursor: self.last_cur, batch: ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(self.kinds)) })
    }
}

pub(super) fn flush_pending_wal(pending: &mut Option<PendingWalBatch>, pipeline_id: u32, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> {
    if let Some(buf) = pending.take().filter(|b| !b.rows.is_empty()) { queued.push_back(buf.into_event(pipeline_id)?); }
    Ok(())
}

fn align_fast<'a>(rel_meta: &BTreeMap<u32, PgRelation>, rel_id: u32, parent_rel: &PgRelation, tuple: &'a [TupleField<'a>]) -> Option<Vec<TupleField<'a>>> {
    rel_meta.get(&rel_id).filter(|c| c.columns != parent_rel.columns).map(|c| permute_tuple_to_parent(c, parent_rel, tuple))
}

fn encode_pk_from_row(entry: &PgTrackedTable, row: &CachedRow) -> Result<Option<Vec<u8>>, ConnectorError> {
    let Some((ref idxs, ref conv)) = entry.pk_row_conv else { return Ok(None); };
    let (slice, mut cols, mut dirty) = (std::slice::from_ref(row), Vec::with_capacity(idxs.len()), [false]);
    for &idx in idxs {
        let arr = decode_col(entry.spec.schema.field(idx), idx, slice, &mut dirty).map_err(pg_err)?;
        if dirty[0] || arr.is_null(0) { return Ok(None); }
        cols.push(arr);
    }
    Ok(Some(conv.convert_columns(&cols).map_err(|e| ConnectorError::Protocol(e.to_string()))?.row(0).as_ref().to_vec()))
}

fn has_large_col(row: &[CachedCol]) -> bool {
    row.iter().any(|c| matches!(c, CachedCol::Text(b) | CachedCol::Binary(b) if b.len() >= TOAST_CACHE_MIN_COL_BYTES))
}

fn resolve_tuple_row(entry: &PgTrackedTable, xid: Option<u64>, fields: &[TupleField<'_>], fallback_old: Option<&[CachedCol]>) -> Result<Option<CachedRow>, ConnectorError> {
    let ncols = entry.spec.schema.fields().len();
    if fields.len() != ncols { return Ok(None); }
    let (mut has_toast, mut row) = (false, Vec::with_capacity(ncols));
    for (i, f) in fields.iter().enumerate() {
        match f {
            TupleField::Null => row.push(CachedCol::Null),
            TupleField::Text(b) => row.push(CachedCol::Text(b.to_vec())),
            TupleField::Binary(b) => row.push(CachedCol::Binary(b.to_vec())),
            TupleField::UnchangedToast => match fallback_old.and_then(|fb| fb.get(i)) {
                Some(prev) => row.push(prev.clone()),
                None => { has_toast = true; row.push(CachedCol::Null); }
            },
        }
    }
    if !has_toast { return Ok(Some(row)); }
    let Some(pk) = encode_pk_from_row(entry, &row)? else { return Ok(None); };
    let Some(cached) = entry.resolve_cached(xid, &pk).filter(|c| c.len() == ncols) else { return Ok(None); };
    for (i, f) in fields.iter().enumerate() {
        if matches!(f, TupleField::UnchangedToast) && fallback_old.and_then(|fb| fb.get(i)).is_none() { row[i] = cached[i].clone(); }
    }
    Ok(Some(row))
}

#[allow(clippy::too_many_arguments)]
fn push_rows_into_pending(
    pending: &mut Option<PendingWalBatch>, pipeline_id: u32, queued: &mut VecDeque<CdcEvent>,
    key: &(String, String), entry: &PgTrackedTable, xid: Option<u64>, subxid: Option<u64>,
    last_ts_us: i64, cur: OpaqueCursor, to_push: Vec<(CachedRow, i32, RowKind)>,
) -> Result<(), ConnectorError> {
    if pending.as_ref().is_some_and(|b| !b.matches(key, xid, subxid) || b.rows.len() + to_push.len() > WAL_MICRO_BATCH_MAX_ROWS) {
        flush_pending_wal(pending, pipeline_id, queued)?;
    }
    let buf = pending.get_or_insert_with(|| PendingWalBatch::new(key, entry, xid, subxid, last_ts_us, cur.clone()));
    buf.last_ts_us = last_ts_us;
    buf.last_cur = cur;
    for (row, w, kind) in to_push { buf.rows.push(row); buf.weights.push(w); buf.kinds.push(kind as u8); }
    if buf.rows.len() >= WAL_MICRO_BATCH_MAX_ROWS { flush_pending_wal(pending, pipeline_id, queued)?; }
    Ok(())
}

fn maybe_stage_upsert(entry: &mut PgTrackedTable, xid: Option<u64>, subxid: Option<u64>, row: &CachedRow) -> Result<(), ConnectorError> {
    if has_large_col(row) || entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty() {
        if let Some(pk) = encode_pk_from_row(entry, row)? { stage_toast(entry, xid, subxid, StagedToastOp::Upsert(pk, row.clone())); }
    }
    Ok(())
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
        if !eff.iter().any(|f| matches!(f, TupleField::UnchangedToast)) {
            if let Some(row) = resolve_tuple_row(entry, xid, eff, None)? {
                maybe_stage_upsert(entry, xid, subxid, &row)?;
                return push_rows_into_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur, vec![(row, 1, RowKind::Insert)]);
            }
        }
    }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_insert(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_update(
    pending: &mut Option<PendingWalBatch>, tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>, rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32, last_ts: i64, xid: Option<u64>, subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>, rel_id: u32, old_tuple: Option<&OldTuple<'_>>, new_tuple: &[TupleField<'_>], cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let buffered = (|| -> Result<bool, ConnectorError> {
        let (Some(key), Some(entry)) = (rel_to_key.get(&rel_id), rel_to_key.get(&rel_id).and_then(|k| tables.get_mut(k))) else { return Ok(true); };
        let Some(parent_rel) = entry.active_rel.as_ref() else { return Ok(false); };
        let perm_new = align_fast(rel_meta, rel_id, parent_rel, new_tuple);
        let eff_new = perm_new.as_deref().unwrap_or(new_tuple);
        match old_tuple {
            Some(OldTuple::Full(old_fs)) => {
                let perm_old = align_fast(rel_meta, rel_id, parent_rel, old_fs);
                let Some(old_row) = resolve_tuple_row(entry, xid, perm_old.as_deref().unwrap_or(old_fs), None)? else { return Ok(false); };
                let Some(new_row) = resolve_tuple_row(entry, xid, eff_new, Some(&old_row))? else { return Ok(false); };
                let Some((ref pk_idxs, _)) = entry.pk_row_conv else { return Ok(false); };
                if pk_idxs.iter().any(|&i| matches!(old_row[i], CachedCol::Null) || matches!(new_row[i], CachedCol::Null)) { return Ok(false); }
                let pk_changed = pk_idxs.iter().any(|&i| old_row[i] != new_row[i]);
                if pk_changed && (has_large_col(&old_row) || entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty()) {
                    if let Some(opk) = encode_pk_from_row(entry, &old_row)? { stage_toast(entry, xid, subxid, StagedToastOp::Evict(opk)); }
                }
                maybe_stage_upsert(entry, xid, subxid, &new_row)?;
                let bk = if pk_changed { RowKind::Delete } else { RowKind::UpdateBefore };
                push_rows_into_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(), vec![(old_row, -1, bk), (new_row, 1, RowKind::UpdateAfter)])?;
                Ok(true)
            }
            None => {
                let Some(new_row) = resolve_tuple_row(entry, xid, eff_new, None)? else { return Ok(false); };
                maybe_stage_upsert(entry, xid, subxid, &new_row)?;
                push_rows_into_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur.clone(), vec![(new_row, 1, RowKind::UpdateAfter)])?;
                Ok(true)
            }
            Some(OldTuple::Key(_)) => Ok(false),
        }
    })()?;
    if buffered { return Ok(()); }
    flush_pending_wal(pending, pipeline_id, queued)?;
    handle_update(tables, rel_to_key, rel_meta, pipeline_id, last_ts, xid, subxid, queued, rel_id, old_tuple, new_tuple, cur)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch_delete(
    pending: &mut Option<PendingWalBatch>, tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>, rel_meta: &BTreeMap<u32, PgRelation>,
    pipeline_id: u32, last_ts: i64, xid: Option<u64>, subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>, rel_id: u32, old_tuple: &OldTuple<'_>, cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let (Some(key), Some(entry)) = (rel_to_key.get(&rel_id), rel_to_key.get(&rel_id).and_then(|k| tables.get_mut(k))) else { return Ok(()); };
    if let (OldTuple::Full(old_fs), Some(parent_rel)) = (old_tuple, entry.active_rel.as_ref()) {
        let perm = align_fast(rel_meta, rel_id, parent_rel, old_fs);
        if let Some(row) = resolve_tuple_row(entry, xid, perm.as_deref().unwrap_or(old_fs), None)? {
            if entry.toast_cache.used_bytes() > 0 || !entry.staged_toast.is_empty() {
                if let Some(pk) = encode_pk_from_row(entry, &row)? { stage_toast(entry, xid, subxid, StagedToastOp::Evict(pk)); }
            }
            return push_rows_into_pending(pending, pipeline_id, queued, key, entry, xid, subxid, last_ts, cur, vec![(row, -1, RowKind::Delete)]);
        }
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
        if !batch.rows.is_empty() { self.inflight.entry(xid).or_default().push(batch); }
    }
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage_row(&mut self, xid: u64, key: &(String, String), entry: &PgTrackedTable, ts_us: i64, cur: OpaqueCursor, row: CachedRow, weight: i32, kind: RowKind) {
        let batches = self.inflight.entry(xid).or_default();
        if batches.last().is_none_or(|b| b.table_key != *key) { batches.push(PendingWalBatch::new(key, entry, Some(xid), None, ts_us, cur.clone())); }
        let b = batches.last_mut().expect("non-empty");
        b.last_ts_us = ts_us; b.last_cur = cur; b.rows.push(row); b.weights.push(weight); b.kinds.push(kind as u8);
    }
    pub(crate) fn on_commit(&mut self, xid: u64, commit_cur: OpaqueCursor, commit_ts_ms: i64, now_ms: u64, queued: &mut VecDeque<CdcEvent>) -> Result<(), ConnectorError> {
        let mut tx = self.inflight.remove(&xid).unwrap_or_default();
        tx.retain(|b| !b.rows.is_empty());
        if tx.is_empty() {
            if let Some((ref cb, _, ref mut c, ref mut t, ref mut x)) = self.committed {
                if !cb.rows.is_empty() { *c = commit_cur; *t = commit_ts_ms; *x = xid; return Ok(()); }
            }
            queued.push_back(CdcEvent::Commit { xid, cursor: commit_cur, commit_ts_ms });
            return Ok(());
        }
        if tx.len() == 1 {
            let mut tb = tx.pop().expect("len 1");
            tb.xid = None;
            if let Some((ref mut cb, _, ref mut c, ref mut t, ref mut x)) = self.committed {
                if !cb.rows.is_empty() && cb.table_key == tb.table_key && cb.rows.len() + tb.rows.len() <= self.max_rows {
                    cb.rows.append(&mut tb.rows); cb.weights.append(&mut tb.weights); cb.kinds.append(&mut tb.kinds);
                    cb.last_ts_us = tb.last_ts_us; cb.last_cur = tb.last_cur; cb.xid = None;
                    *c = commit_cur; *t = commit_ts_ms; *x = xid;
                    if cb.rows.len() >= self.max_rows { self.flush_committed(queued)?; }
                    return Ok(());
                }
            }
            self.flush_committed(queued)?;
            if tb.rows.len() < self.max_rows { self.committed = Some((tb, now_ms, commit_cur, commit_ts_ms, xid)); return Ok(()); }
            tx.push(tb);
        } else { self.flush_committed(queued)?; }
        for mut tb in tx { tb.xid = None; queued.push_back(tb.into_event(self.pipeline_id)?); }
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
        let Some((batch, _, cursor, commit_ts_ms, xid)) = self.committed.take() else { return Ok(()); };
        if !batch.rows.is_empty() { queued.push_back(batch.into_event(self.pipeline_id)?); }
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
    use deltaring_connector::TableSpec;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;
    use crate::pg_wal::pgoutput::PgColumn;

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

        let text_row: CachedRow = vec![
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
        let bin_row: CachedRow = vec![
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
        let CdcEvent::Data { batch, .. } = q.pop_front().unwrap() else { panic!("expected Data"); };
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
        let CdcEvent::Data { xid, batch, .. } = q.pop_front().unwrap() else { panic!("expected Data"); };
        assert!(xid.is_none());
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
    }
}
