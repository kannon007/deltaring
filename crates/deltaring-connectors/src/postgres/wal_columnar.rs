//! Direct Columnar WAL Accumulator (`postgres::wal_columnar`).
//!
//! Appends PostgreSQL `TupleField<'_>` slices directly into flat typed buffers (zero
//! `Vec<Option<T>>` double-copy, lazy null bitmaps, direct `StringViewBuilder`/`BinaryViewBuilder`
//! with single-pass UTF-8 validation), supports O(cols) cross-transaction coalescing, and
//! preserves 1-bit `DlqErrorCode::ParseError` isolation.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::pg_wal::cdc_stream_dml::PgTrackedTable;
use crate::pg_wal::pg_copy_binary::{
    format_pg_binary_numeric_text, format_pg_binary_uuid_buf, parse_pg_binary_jsonb,
    parse_pg_binary_numeric,
};
use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY,
};
use crate::pg_wal::pgoutput::TupleField;
use crate::pg_wal::pk_codec::{parse_pg_ascii_i16, parse_pg_ascii_i32, parse_pg_ascii_i64};
use crate::pg_wal::toast_cache::{CachedColRef, CachedRow};
use crate::pg_wal::wal_flat_col::{FlatBoolCol, FlatPrimCol};
use crate::pg_wal::wire::{PgWalError, PG_EPOCH_UNIX_OFFSET_US};

#[derive(Copy, Clone)]
pub(crate) enum WalCell<'a> {
    Null,
    Text(&'a [u8]),
    Binary(&'a [u8]),
}

impl<'a> WalCell<'a> {
    #[inline]
    pub(crate) fn from_cached_ref(c: CachedColRef<'a>) -> Option<Self> {
        match c {
            CachedColRef::Null => Some(Self::Null),
            CachedColRef::Unknown => None,
            CachedColRef::Text(b) => Some(Self::Text(b)),
            CachedColRef::Binary(b) => Some(Self::Binary(b)),
        }
    }

    #[inline]
    pub(crate) fn from_tuple(f: &'a TupleField<'a>, fallback: Option<CachedColRef<'a>>) -> Option<Self> {
        match f {
            TupleField::Null => Some(Self::Null),
            TupleField::Text(b) => Some(Self::Text(b)),
            TupleField::Binary(b) => Some(Self::Binary(b)),
            TupleField::UnchangedToast => fallback.and_then(Self::from_cached_ref),
        }
    }
}

enum WalColBuf {
    Bool(FlatBoolCol),
    Int16(FlatPrimCol<i16>),
    Int32(FlatPrimCol<i32>),
    Int64 { vals: FlatPrimCol<i64>, is_oid: bool },
    Float32(FlatPrimCol<f32>),
    Float64(FlatPrimCol<f64>),
    Decimal128 { vals: FlatPrimCol<i128>, p: u8, s: i8 },
    Date32(FlatPrimCol<i32>),
    Time64Us(FlatPrimCol<i64>),
    TsUs { vals: FlatPrimCol<i64>, tz: Option<Arc<str>> },
    Utf8 { b: StringViewBuilder, pg_oid: Option<u32> },
    Binary(BinaryViewBuilder),
}

impl WalColBuf {
    fn new(field: &Field, cap: usize) -> Result<Self, PgWalError> {
        let oid = field.metadata().get(PG_OID_META_KEY).and_then(|s| s.parse::<u32>().ok());
        Ok(match field.data_type() {
            DataType::Boolean => Self::Bool(FlatBoolCol::with_capacity(cap)),
            DataType::Int16 => Self::Int16(FlatPrimCol::with_capacity(cap)),
            DataType::Int32 => Self::Int32(FlatPrimCol::with_capacity(cap)),
            DataType::Int64 => Self::Int64 { vals: FlatPrimCol::with_capacity(cap), is_oid: oid == Some(26) },
            DataType::Float32 => Self::Float32(FlatPrimCol::with_capacity(cap)),
            DataType::Float64 => Self::Float64(FlatPrimCol::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Decimal128 { vals: FlatPrimCol::with_capacity(cap), p: *p, s: *s },
            DataType::Date32 => Self::Date32(FlatPrimCol::with_capacity(cap)),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us(FlatPrimCol::with_capacity(cap)),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TsUs { vals: FlatPrimCol::with_capacity(cap), tz: tz.clone() },
            DataType::Utf8View => Self::Utf8 { b: StringViewBuilder::with_capacity(cap), pg_oid: oid },
            DataType::BinaryView => Self::Binary(BinaryViewBuilder::with_capacity(cap)),
            other => return Err(PgWalError::Protocol(format!("unsupported Arrow target type {other:?}"))),
        })
    }

    #[inline]
    fn push_cell(&mut self, cell: WalCell<'_>) -> bool {
        macro_rules! push_prim_str {
            ($col:expr, $txt:expr, $bin:expr) => {{
                match cell {
                    WalCell::Null => { $col.push_null(); false }
                    WalCell::Text(raw) => match std::str::from_utf8(raw).ok().and_then($txt) {
                        Some(v) => { $col.push_value(v); false }
                        None => { $col.push_null(); true }
                    },
                    WalCell::Binary(raw) => match $bin(raw) {
                        Some(v) => { $col.push_value(v); false }
                        None => { $col.push_null(); true }
                    },
                }
            }};
        }
        macro_rules! push_prim_bytes {
            ($col:expr, $txt:expr, $bin:expr) => {{
                match cell {
                    WalCell::Null => { $col.push_null(); false }
                    WalCell::Text(raw) => match $txt(raw) {
                        Some(v) => { $col.push_value(v); false }
                        None => { $col.push_null(); true }
                    },
                    WalCell::Binary(raw) => match $bin(raw) {
                        Some(v) => { $col.push_value(v); false }
                        None => { $col.push_null(); true }
                    },
                }
            }};
        }
        match self {
            Self::Bool(c) => match cell {
                WalCell::Null => { c.push_null(); false }
                WalCell::Text(b"t" | b"true" | b"1") => { c.push_value(true); false }
                WalCell::Text(b"f" | b"false" | b"0") => { c.push_value(false); false }
                WalCell::Binary(b) if b.len() == 1 => { c.push_value(b[0] != 0); false }
                _ => { c.push_null(); true }
            },
            Self::Int16(c) => push_prim_bytes!(c, parse_pg_ascii_i16, |b: &[u8]| b.try_into().ok().map(i16::from_be_bytes)),
            Self::Int32(c) => push_prim_bytes!(c, parse_pg_ascii_i32, |b: &[u8]| b.try_into().ok().map(i32::from_be_bytes)),
            Self::Int64 { vals, is_oid } => {
                let oid_mode = *is_oid;
                push_prim_bytes!(
                    vals, parse_pg_ascii_i64,
                    |b: &[u8]| if oid_mode { b.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a))) } else { b.try_into().ok().map(i64::from_be_bytes) }
                )
            }
            Self::Float32(c) => push_prim_str!(c, |s| s.parse::<f32>().ok().filter(|x| x.is_finite()), |b: &[u8]| b.try_into().ok().map(f32::from_be_bytes).filter(|x| x.is_finite())),
            Self::Float64(c) => push_prim_str!(c, |s| s.parse::<f64>().ok().filter(|x| x.is_finite()), |b: &[u8]| b.try_into().ok().map(f64::from_be_bytes).filter(|x| x.is_finite())),
            Self::Decimal128 { vals, p, s } => {
                let (prec, scale) = (*p, *s);
                push_prim_str!(vals, |t| parse_pg_decimal128(t, prec, scale), |b: &[u8]| parse_pg_binary_numeric(b, scale, prec))
            }
            Self::Date32(c) => push_prim_str!(c, parse_pg_date, |b: &[u8]| {
                let d = i32::from_be_bytes(b.try_into().ok()?);
                (d != i32::MIN && d != i32::MAX).then(|| d.checked_add(PG_DATE_UNIX_OFFSET_DAYS))?
            }),
            Self::Time64Us(c) => push_prim_str!(c, parse_pg_time_us, |b: &[u8]| {
                let us = i64::from_be_bytes(b.try_into().ok()?);
                (0..US_PER_DAY).contains(&us).then_some(us)
            }),
            Self::TsUs { vals, tz } => {
                let with_tz = tz.is_some();
                push_prim_str!(
                    vals,
                    |t| if with_tz { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) },
                    |b: &[u8]| {
                        let us = i64::from_be_bytes(b.try_into().ok()?);
                        (us != i64::MIN && us != i64::MAX).then(|| us.checked_add(PG_EPOCH_UNIX_OFFSET_US))?
                    }
                )
            }
            Self::Utf8 { b, pg_oid } => match cell {
                WalCell::Null => { b.append_null(); false }
                WalCell::Text(raw) => match std::str::from_utf8(raw) {
                    Ok(s) => { b.append_value(s); false }
                    Err(_) => { b.append_null(); true }
                },
                WalCell::Binary(raw) => match *pg_oid {
                    Some(2950) => match format_pg_binary_uuid_buf(raw).and_then(|u| std::str::from_utf8(&u).ok().map(|s| b.append_value(s))) {
                        Some(()) => false,
                        None => { b.append_null(); true }
                    },
                    Some(3802) => match parse_pg_binary_jsonb(raw).and_then(|j| std::str::from_utf8(j).ok()) {
                        Some(s) => { b.append_value(s); false }
                        None => { b.append_null(); true }
                    },
                    Some(1700) => match format_pg_binary_numeric_text(raw) {
                        Some(s) => { b.append_value(&s); false }
                        None => { b.append_null(); true }
                    },
                    None | Some(19 | 25 | 114 | 1042 | 1043) => match std::str::from_utf8(raw) {
                        Ok(s) => { b.append_value(s); false }
                        Err(_) => { b.append_null(); true }
                    },
                    Some(_) => { b.append_null(); true }
                },
            },
            Self::Binary(b) => match cell {
                WalCell::Null => { b.append_null(); false }
                WalCell::Binary(raw) => { b.append_value(raw); false }
                WalCell::Text(raw) => match parse_pg_bytea(raw) {
                    Some(bytes) => { b.append_value(&bytes); false }
                    None => { b.append_null(); true }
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
            (Self::Utf8 { b: a, .. }, Self::Utf8 { b: other_b, .. }) => {
                let arr = other_b.finish();
                for i in 0..arr.len() {
                    if arr.is_null(i) { a.append_null(); } else { a.append_value(arr.value(i)); }
                }
            }
            (Self::Binary(a), Self::Binary(other_b)) => {
                let arr = other_b.finish();
                for i in 0..arr.len() {
                    if arr.is_null(i) { a.append_null(); } else { a.append_value(arr.value(i)); }
                }
            }
            _ => unreachable!("mismatched WalColBuf variants in same-schema append"),
        }
    }

    fn finish(self) -> Result<ArrayRef, PgWalError> {
        Ok(match self {
            Self::Bool(c) => Arc::new(c.finish()),
            Self::Int16(c) => Arc::new(c.finish_prim::<Int16Type>()),
            Self::Int32(c) => Arc::new(c.finish_prim::<Int32Type>()),
            Self::Int64 { vals, .. } => Arc::new(vals.finish_prim::<Int64Type>()),
            Self::Float32(c) => Arc::new(c.finish_prim::<Float32Type>()),
            Self::Float64(c) => Arc::new(c.finish_prim::<Float64Type>()),
            Self::Decimal128 { vals, p, s } => Arc::new(vals.finish_prim::<Decimal128Type>().with_precision_and_scale(p, s)?),
            Self::Date32(c) => Arc::new(c.finish_prim::<Date32Type>()),
            Self::Time64Us(c) => Arc::new(c.finish_prim::<Time64MicrosecondType>()),
            Self::TsUs { vals, tz } => Arc::new(vals.finish_prim::<TimestampMicrosecondType>().with_timezone_opt(tz)),
            Self::Utf8 { mut b, .. } => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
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

    pub(crate) fn push_tuple(&mut self, fields: &[TupleField<'_>], fallback: Option<&CachedRow>) -> Result<bool, PgWalError> {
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

    /// Appends a tuple for partial-column `UPDATE`, resolving `'u'` from `fallback` when present
    /// and emitting `NULL` for unresolved non-PK columns (failing closed on PK/keyless columns).
    pub(crate) fn push_tuple_partial(
        &mut self,
        fields: &[TupleField<'_>],
        fallback: Option<&CachedRow>,
        pk_col_indices: &[usize],
    ) -> Result<bool, PgWalError> {
        if fields.len() != self.cols.len() {
            return Err(PgWalError::Protocol(format!("tuple column count {} != schema {}", fields.len(), self.cols.len())));
        }
        let fb = fallback.filter(|fb| fb.len() == fields.len());
        let mut dirty = false;
        for (i, (col, f)) in self.cols.iter_mut().zip(fields.iter()).enumerate() {
            let cell = match WalCell::from_tuple(f, fb.and_then(|r| r.get(i))) {
                Some(c) => c,
                None => {
                    if pk_col_indices.is_empty() || pk_col_indices.contains(&i) {
                        return Err(PgWalError::UnresolvedToastColumn {
                            relation: String::new(),
                            column: self.dlq_schema.field(i).name().clone(),
                        });
                    }
                    WalCell::Null
                }
            };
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

#[inline]
pub(crate) fn encode_pk_from_cells_into<'a>(
    entry: &PgTrackedTable,
    get_cell: impl FnMut(usize) -> Option<WalCell<'a>>,
    scratch: &mut Vec<u8>,
) -> bool {
    let Some((ref idxs, ref codec)) = entry.pk_row_conv else { return false; };
    codec.encode_cells_into(idxs, get_cell, scratch)
}

#[cfg(test)]
impl ColumnarWalCols {
    pub(crate) fn push_cached_row(&mut self, row: &[crate::pg_wal::toast_cache::CachedCol]) -> Result<(), PgWalError> {
        if row.len() != self.cols.len() {
            return Err(PgWalError::Protocol(format!("cached row count {} != schema {}", row.len(), self.cols.len())));
        }
        let mut dirty = false;
        for (i, (col, c)) in self.cols.iter_mut().zip(row.iter()).enumerate() {
            let cell = WalCell::from_cached_ref(c.as_ref()).ok_or_else(|| PgWalError::UnresolvedToastColumn {
                relation: String::new(),
                column: self.dlq_schema.field(i).name().clone(),
            })?;
            dirty |= col.push_cell(cell);
        }
        self.row_dirty.push(dirty);
        Ok(())
    }
}
