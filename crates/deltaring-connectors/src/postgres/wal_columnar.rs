//! Direct Columnar WAL Accumulator (`postgres::wal_columnar`).
//!
//! Appends PostgreSQL `TupleField<'_>` slices directly into flat typed column buffers with
//! zero per-row `Vec<CachedCol>` or per-field `Vec<u8>` allocations, supports O(cols)
//! cross-transaction coalescing, and preserves 1-bit `DlqErrorCode::ParseError` isolation.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, RecordBatchOptions, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::ConnectorError;
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::pg_wal::cdc_stream_dml::{pg_err, PgTrackedTable};
use crate::pg_wal::pg_copy_binary::{
    format_pg_binary_numeric_text, parse_pg_binary_jsonb, parse_pg_binary_numeric,
    parse_pg_binary_uuid,
};
use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY,
};
use crate::pg_wal::pgoutput::TupleField;
use crate::pg_wal::toast_cache::CachedCol;
use crate::pg_wal::wire::{PgWalError, PG_EPOCH_UNIX_OFFSET_US};

#[derive(Copy, Clone)]
pub(crate) enum WalCell<'a> {
    Null,
    Text(&'a [u8]),
    Binary(&'a [u8]),
}

impl<'a> WalCell<'a> {
    #[inline]
    pub(crate) fn from_cached(c: &'a CachedCol) -> Option<Self> {
        match c {
            CachedCol::Null => Some(Self::Null),
            CachedCol::Unknown => None,
            CachedCol::Text(b) => Some(Self::Text(b.as_slice())),
            CachedCol::Binary(b) => Some(Self::Binary(b.as_slice())),
        }
    }

    #[inline]
    pub(crate) fn from_tuple(f: &'a TupleField<'a>, fallback: Option<&'a CachedCol>) -> Option<Self> {
        match f {
            TupleField::Null => Some(Self::Null),
            TupleField::Text(b) => Some(Self::Text(b)),
            TupleField::Binary(b) => Some(Self::Binary(b)),
            TupleField::UnchangedToast => fallback.and_then(Self::from_cached),
        }
    }
}

enum WalColBuf {
    Bool(Vec<Option<bool>>),
    Int16(Vec<Option<i16>>),
    Int32(Vec<Option<i32>>),
    Int64 { vals: Vec<Option<i64>>, is_oid: bool },
    Float32(Vec<Option<f32>>),
    Float64(Vec<Option<f64>>),
    Decimal128 { vals: Vec<Option<i128>>, p: u8, s: i8 },
    Date32(Vec<Option<i32>>),
    Time64Us(Vec<Option<i64>>),
    TsUs { vals: Vec<Option<i64>>, tz: Option<Arc<str>> },
    Utf8 { data: Vec<u8>, spans: Vec<Option<(usize, usize)>>, pg_oid: Option<u32> },
    Binary { data: Vec<u8>, spans: Vec<Option<(usize, usize)>> },
}

impl WalColBuf {
    fn new(field: &Field, cap: usize) -> Result<Self, PgWalError> {
        let oid = field.metadata().get(PG_OID_META_KEY).and_then(|s| s.parse::<u32>().ok());
        Ok(match field.data_type() {
            DataType::Boolean => Self::Bool(Vec::with_capacity(cap)),
            DataType::Int16 => Self::Int16(Vec::with_capacity(cap)),
            DataType::Int32 => Self::Int32(Vec::with_capacity(cap)),
            DataType::Int64 => Self::Int64 { vals: Vec::with_capacity(cap), is_oid: oid == Some(26) },
            DataType::Float32 => Self::Float32(Vec::with_capacity(cap)),
            DataType::Float64 => Self::Float64(Vec::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Decimal128 { vals: Vec::with_capacity(cap), p: *p, s: *s },
            DataType::Date32 => Self::Date32(Vec::with_capacity(cap)),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us(Vec::with_capacity(cap)),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TsUs { vals: Vec::with_capacity(cap), tz: tz.clone() },
            DataType::Utf8View => Self::Utf8 { data: Vec::with_capacity(cap * 16), spans: Vec::with_capacity(cap), pg_oid: oid },
            DataType::BinaryView => Self::Binary { data: Vec::with_capacity(cap * 16), spans: Vec::with_capacity(cap) },
            other => return Err(PgWalError::Protocol(format!("unsupported Arrow target type {other:?}"))),
        })
    }

    #[inline]
    fn push_cell(&mut self, cell: WalCell<'_>) -> bool {
        macro_rules! push_prim {
            ($vec:expr, $txt:expr, $bin:expr) => {{
                match cell {
                    WalCell::Null => { $vec.push(None); false }
                    WalCell::Text(raw) => match std::str::from_utf8(raw).ok().and_then($txt) {
                        Some(v) => { $vec.push(Some(v)); false }
                        None => { $vec.push(None); true }
                    },
                    WalCell::Binary(raw) => match $bin(raw) {
                        Some(v) => { $vec.push(Some(v)); false }
                        None => { $vec.push(None); true }
                    },
                }
            }};
        }
        match self {
            Self::Bool(v) => push_prim!(
                v,
                |s| match s { "t" | "true" | "1" => Some(true), "f" | "false" | "0" => Some(false), _ => None },
                |b: &[u8]| (b.len() == 1).then(|| b[0] != 0)
            ),
            Self::Int16(v) => push_prim!(v, |s| s.parse::<i16>().ok(), |b: &[u8]| b.try_into().ok().map(i16::from_be_bytes)),
            Self::Int32(v) => push_prim!(v, |s| s.parse::<i32>().ok(), |b: &[u8]| b.try_into().ok().map(i32::from_be_bytes)),
            Self::Int64 { vals, is_oid } => {
                let oid_mode = *is_oid;
                push_prim!(
                    vals,
                    |s| s.parse::<i64>().ok(),
                    |b: &[u8]| if oid_mode { b.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a))) } else { b.try_into().ok().map(i64::from_be_bytes) }
                )
            }
            Self::Float32(v) => push_prim!(v, |s| s.parse::<f32>().ok().filter(|x| x.is_finite()), |b: &[u8]| b.try_into().ok().map(f32::from_be_bytes).filter(|x| x.is_finite())),
            Self::Float64(v) => push_prim!(v, |s| s.parse::<f64>().ok().filter(|x| x.is_finite()), |b: &[u8]| b.try_into().ok().map(f64::from_be_bytes).filter(|x| x.is_finite())),
            Self::Decimal128 { vals, p, s } => {
                let (prec, scale) = (*p, *s);
                push_prim!(vals, |t| parse_pg_decimal128(t, prec, scale), |b: &[u8]| parse_pg_binary_numeric(b, scale, prec))
            }
            Self::Date32(v) => push_prim!(v, parse_pg_date, |b: &[u8]| {
                let d = i32::from_be_bytes(b.try_into().ok()?);
                (d != i32::MIN && d != i32::MAX).then(|| d.checked_add(PG_DATE_UNIX_OFFSET_DAYS))?
            }),
            Self::Time64Us(v) => push_prim!(v, parse_pg_time_us, |b: &[u8]| {
                let us = i64::from_be_bytes(b.try_into().ok()?);
                (0..US_PER_DAY).contains(&us).then_some(us)
            }),
            Self::TsUs { vals, tz } => {
                let with_tz = tz.is_some();
                push_prim!(
                    vals,
                    |t| if with_tz { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) },
                    |b: &[u8]| {
                        let us = i64::from_be_bytes(b.try_into().ok()?);
                        (us != i64::MIN && us != i64::MAX).then(|| us.checked_add(PG_EPOCH_UNIX_OFFSET_US))?
                    }
                )
            }
            Self::Utf8 { data, spans, pg_oid } => match cell {
                WalCell::Null => { spans.push(None); false }
                WalCell::Text(raw) => match std::str::from_utf8(raw) {
                    Ok(s) => { let st = data.len(); data.extend_from_slice(s.as_bytes()); spans.push(Some((st, data.len()))); false }
                    Err(_) => { spans.push(None); true }
                },
                WalCell::Binary(raw) => {
                    let st = data.len();
                    let ok = match *pg_oid {
                        Some(2950) => parse_pg_binary_uuid(raw).map(|u| data.extend_from_slice(u.as_bytes())).is_some(),
                        Some(3802) => parse_pg_binary_jsonb(raw).and_then(|s| std::str::from_utf8(s).ok()).map(|s| data.extend_from_slice(s.as_bytes())).is_some(),
                        Some(1700) => format_pg_binary_numeric_text(raw).map(|s| data.extend_from_slice(s.as_bytes())).is_some(),
                        None | Some(19 | 25 | 114 | 1042 | 1043) => std::str::from_utf8(raw).map(|s| data.extend_from_slice(s.as_bytes())).is_ok(),
                        Some(_) => false,
                    };
                    if ok { spans.push(Some((st, data.len()))); false } else { data.truncate(st); spans.push(None); true }
                }
            },
            Self::Binary { data, spans } => match cell {
                WalCell::Null => { spans.push(None); false }
                WalCell::Binary(raw) => { let st = data.len(); data.extend_from_slice(raw); spans.push(Some((st, data.len()))); false }
                WalCell::Text(raw) => match parse_pg_bytea(raw) {
                    Some(bytes) => { let st = data.len(); data.extend_from_slice(&bytes); spans.push(Some((st, data.len()))); false }
                    None => { spans.push(None); true }
                },
            },
        }
    }

    fn append(&mut self, other: &mut Self) {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.append(b),
            (Self::Int16(a), Self::Int16(b)) => a.append(b),
            (Self::Int32(a), Self::Int32(b)) => a.append(b),
            (Self::Int64 { vals: a, .. }, Self::Int64 { vals: b, .. }) => a.append(b),
            (Self::Float32(a), Self::Float32(b)) => a.append(b),
            (Self::Float64(a), Self::Float64(b)) => a.append(b),
            (Self::Decimal128 { vals: a, .. }, Self::Decimal128 { vals: b, .. }) => a.append(b),
            (Self::Date32(a), Self::Date32(b)) => a.append(b),
            (Self::Time64Us(a), Self::Time64Us(b)) => a.append(b),
            (Self::TsUs { vals: a, .. }, Self::TsUs { vals: b, .. }) => a.append(b),
            (Self::Utf8 { data: da, spans: sa, .. }, Self::Utf8 { data: db, spans: sb, .. })
            | (Self::Binary { data: da, spans: sa }, Self::Binary { data: db, spans: sb }) => {
                let base = da.len();
                da.extend_from_slice(db);
                sa.extend(sb.drain(..).map(|opt| opt.map(|(s, e)| (base + s, base + e))));
                db.clear();
            }
            _ => unreachable!("mismatched WalColBuf variants in same-schema append"),
        }
    }

    fn finish(self) -> Result<ArrayRef, PgWalError> {
        Ok(match self {
            Self::Bool(v) => Arc::new(BooleanArray::from(v)),
            Self::Int16(v) => Arc::new(Int16Array::from(v)),
            Self::Int32(v) => Arc::new(Int32Array::from(v)),
            Self::Int64 { vals, .. } => Arc::new(Int64Array::from(vals)),
            Self::Float32(v) => Arc::new(Float32Array::from(v)),
            Self::Float64(v) => Arc::new(Float64Array::from(v)),
            Self::Decimal128 { vals, p, s } => Arc::new(Decimal128Array::from(vals).with_precision_and_scale(p, s)?),
            Self::Date32(v) => Arc::new(Date32Array::from(v)),
            Self::Time64Us(v) => Arc::new(Time64MicrosecondArray::from(v)),
            Self::TsUs { vals, tz } => Arc::new(TimestampMicrosecondArray::from(vals).with_timezone_opt(tz)),
            Self::Utf8 { data, spans, .. } => {
                let mut b = StringViewBuilder::with_capacity(spans.len());
                for sp in spans {
                    match sp {
                        None => b.append_null(),
                        Some((s, e)) => b.append_value(std::str::from_utf8(&data[s..e]).map_err(PgWalError::InvalidUtf8)?),
                    }
                }
                Arc::new(b.finish())
            }
            Self::Binary { data, spans } => {
                let mut b = BinaryViewBuilder::with_capacity(spans.len());
                for sp in spans {
                    match sp {
                        None => b.append_null(),
                        Some((s, e)) => b.append_value(&data[s..e]),
                    }
                }
                Arc::new(b.finish())
            }
        })
    }
}

pub(crate) fn nullable_schema(schema: &SchemaRef) -> SchemaRef {
    let fs = schema.fields().iter()
        .map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone())))
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fs, schema.metadata().clone()))
}

pub(crate) struct ColumnarWalCols {
    dlq_schema: SchemaRef,
    cols: Vec<WalColBuf>,
    row_dirty: Vec<bool>,
}

impl ColumnarWalCols {
    pub(crate) fn from_dlq_schema(dlq_schema: SchemaRef, cap: usize) -> Result<Self, PgWalError> {
        let mut cols = Vec::with_capacity(dlq_schema.fields().len());
        for f in dlq_schema.fields() {
            cols.push(WalColBuf::new(f, cap)?);
        }
        Ok(Self { dlq_schema, cols, row_dirty: Vec::with_capacity(cap) })
    }

    #[inline] pub(crate) fn dlq_schema(&self) -> &SchemaRef { &self.dlq_schema }
    #[inline] pub(crate) fn same_dlq_schema(&self, other: &SchemaRef) -> bool {
        Arc::ptr_eq(&self.dlq_schema, other) || self.dlq_schema == *other
    }
    #[inline] pub(crate) fn len(&self) -> usize { self.row_dirty.len() }
    #[inline] pub(crate) fn is_empty(&self) -> bool { self.row_dirty.is_empty() }

    pub(crate) fn push_tuple(&mut self, fields: &[TupleField<'_>], fallback: Option<&[CachedCol]>) -> Result<bool, PgWalError> {
        if fields.len() != self.cols.len() {
            return Err(PgWalError::Protocol(format!("tuple column count {} != schema {}", fields.len(), self.cols.len())));
        }
        let fb = fallback.filter(|fb| fb.len() == fields.len());
        let mut dirty = false;
        for (i, (col, f)) in self.cols.iter_mut().zip(fields.iter()).enumerate() {
            let cell = WalCell::from_tuple(f, fb.and_then(|r| r.get(i)))
                .ok_or_else(|| PgWalError::UnresolvedToastColumn {
                    relation: String::new(),
                    column: self.dlq_schema.field(i).name().clone(),
                })?;
            dirty |= col.push_cell(cell);
        }
        self.row_dirty.push(dirty);
        Ok(dirty)
    }

    #[inline]
    pub(crate) fn mark_last_pair_dirty(&mut self) {
        let len = self.row_dirty.len();
        if len >= 2 {
            self.row_dirty[len - 2] = true;
            self.row_dirty[len - 1] = true;
        }
    }

    #[cfg(test)]
    pub(crate) fn push_cached_row(&mut self, row: &[CachedCol]) -> Result<(), PgWalError> {
        if row.len() != self.cols.len() {
            return Err(PgWalError::Protocol(format!("cached row count {} != schema {}", row.len(), self.cols.len())));
        }
        let mut dirty = false;
        for (i, (col, c)) in self.cols.iter_mut().zip(row.iter()).enumerate() {
            let cell = WalCell::from_cached(c).ok_or_else(|| PgWalError::UnresolvedToastColumn {
                relation: String::new(),
                column: self.dlq_schema.field(i).name().clone(),
            })?;
            dirty |= col.push_cell(cell);
        }
        self.row_dirty.push(dirty);
        Ok(())
    }

    pub(crate) fn append(&mut self, other: &mut Self) {
        debug_assert!(self.same_dlq_schema(&other.dlq_schema));
        for (a, b) in self.cols.iter_mut().zip(other.cols.iter_mut()) {
            a.append(b);
        }
        self.row_dirty.append(&mut other.row_dirty);
    }

    pub(crate) fn finish(self, pipeline_id: u32, table_id: u32, watermark_ts: i64) -> Result<DeltaBatch, PgWalError> {
        let n = self.row_dirty.len();
        if n == 0 {
            return Ok(DeltaBatch::try_new(
                FrameEnvelope::new_data(pipeline_id, table_id, 0, 1, watermark_ts, 1, 0),
                RecordBatch::new_empty(self.dlq_schema),
                None,
                None,
            )?);
        }
        let mut arrays = Vec::with_capacity(self.cols.len());
        for col in self.cols {
            arrays.push(col.finish()?);
        }
        let payload = RecordBatch::try_new_with_options(
            self.dlq_schema,
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )?;
        let mut dlq = LazyDlqBuilder::new(n);
        for (idx, &dirty) in self.row_dirty.iter().enumerate() {
            if dirty { dlq.mark_dirty(idx, DlqErrorCode::ParseError); }
        }
        let (dlq_mask, dlq_entries) = dlq.finish();
        let mut db = DeltaBatch::try_new(
            FrameEnvelope::new_data(pipeline_id, table_id, 0, 1, watermark_ts, 1, payload.num_rows() as u32),
            payload,
            dlq_mask,
            None,
        )?;
        db.dlq_entries = dlq_entries;
        Ok(db)
    }
}

pub(crate) fn encode_pk_from_cells<'a>(
    entry: &PgTrackedTable,
    mut get_cell: impl FnMut(usize) -> Option<WalCell<'a>>,
) -> Result<Option<Vec<u8>>, ConnectorError> {
    let Some((ref idxs, ref conv)) = entry.pk_row_conv else { return Ok(None); };
    let mut cols = Vec::with_capacity(idxs.len());
    for &idx in idxs {
        let Some(cell) = get_cell(idx) else { return Ok(None); };
        if matches!(cell, WalCell::Null) { return Ok(None); }
        let mut buf = WalColBuf::new(entry.spec.schema.field(idx), 1).map_err(pg_err)?;
        if buf.push_cell(cell) { return Ok(None); }
        let arr = buf.finish().map_err(pg_err)?;
        if arr.is_null(0) { return Ok(None); }
        cols.push(arr);
    }
    Ok(Some(conv.convert_columns(&cols).map_err(|e| ConnectorError::Protocol(e.to_string()))?.row(0).as_ref().to_vec()))
}
