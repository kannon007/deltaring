//! MySQL 8.0 `information_schema` Type Mapping & 1-Bit DLQ Text Row Decoder (`mysql::types`).

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, Int8Builder,
    StringBuilder, StringViewBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
    UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{with_logical_type, LogicalType};
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use super::parse_ascii::{
    parse_ascii_i16, parse_ascii_i32, parse_ascii_i64, parse_ascii_i8, parse_ascii_u16,
    parse_ascii_u32, parse_ascii_u64, parse_ascii_u8, parse_mysql_date_bytes,
    parse_mysql_decimal128_bytes, parse_mysql_time_us_bytes, parse_mysql_timestamp_us_bytes,
};
use crate::mysql::wire::MysqlError;

pub(crate) fn days_from_civil_mysql(year: i64, month: u32, day: u32) -> Option<i32> {
    let leap = (year % 4 == 0) && (year % 100 != 0 || year % 400 == 0);
    let max_d = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if leap { 29 } else { 28 },
        _ => return None,
    };
    if !(1..=31).contains(&day) || day > max_d || year <= 0 {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let (m, d) = (i64::from(month), i64::from(day));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    i32::try_from(era.checked_mul(146_097)?.checked_add(doe)?.checked_sub(719_468)?).ok()
}

#[inline] pub(crate) fn parse_mysql_date(s: &str) -> Option<i32> { parse_mysql_date_bytes(s.as_bytes()) }
/// Parses MySQL `TIME` (`[-838:59:59.999999, +838:59:59.999999]`) into signed microseconds.
#[inline] pub(crate) fn parse_mysql_time_us(s: &str) -> Option<i64> { parse_mysql_time_us_bytes(s.as_bytes()) }
#[inline] pub(crate) fn parse_mysql_timestamp_us(s: &str) -> Option<i64> { parse_mysql_timestamp_us_bytes(s.as_bytes()) }
#[inline] pub(crate) fn parse_mysql_decimal128(s: &str, precision: u8, scale: i8) -> Option<i128> { parse_mysql_decimal128_bytes(s.as_bytes(), precision, scale) }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredMysqlColumn {
    pub name: String, pub data_type: String, pub column_type: String, pub nullable: bool,
    pub char_max_len: Option<u32>, pub num_precision: Option<u8>, pub num_scale: Option<i8>,
    pub charset_name: Option<String>,
}

/// Parses `enum('pending','paid')` or `set('r','w')` into `(is_set, variants)`.
pub(crate) fn parse_enum_or_set_variants(column_type: &str) -> Option<(bool, Vec<String>)> {
    let t = column_type.trim();
    let (is_set, inner) = if t.len() >= 5 && t.as_bytes()[..5].eq_ignore_ascii_case(b"enum(") && t.ends_with(')') {
        (false, &t[5..t.len() - 1])
    } else if t.len() >= 4 && t.as_bytes()[..4].eq_ignore_ascii_case(b"set(") && t.ends_with(')') {
        (true, &t[4..t.len() - 1])
    } else {
        return None;
    };
    let (mut out, mut chars) = (Vec::new(), inner.chars().peekable());
    while let Some(c) = chars.next() {
        if c.is_whitespace() || c == ',' || c != '\'' { continue; }
        let mut val = String::new();
        while let Some(ch) = chars.next() {
            match ch {
                '\'' if chars.peek() == Some(&'\'') => { let _ = chars.next(); val.push('\''); }
                '\'' => break,
                '\\' => { if let Some(esc) = chars.next() { val.push(esc); } }
                other => val.push(other),
            }
        }
        out.push(val);
    }
    Some((is_set, out))
}

pub fn mysql_col_to_arrow_field(col: &DiscoveredMysqlColumn, force_nullable: bool) -> Field {
    let dt_low = col.data_type.trim().to_ascii_lowercase();
    let ct_low = col.column_type.trim().to_ascii_lowercase();
    let is_unsigned = ct_low.contains("unsigned");
    let nullable = force_nullable || col.nullable;
    if dt_low == "tinyint" && ct_low.starts_with("tinyint(1)") && !is_unsigned {
        return Field::new(&col.name, DataType::Boolean, nullable);
    }
    match dt_low.as_str() {
        "bit" if col.num_precision == Some(1) => Field::new(&col.name, DataType::Boolean, nullable),
        "tinyint" => Field::new(&col.name, if is_unsigned { DataType::UInt8 } else { DataType::Int8 }, nullable),
        "smallint" | "year" => Field::new(&col.name, if is_unsigned { DataType::UInt16 } else { DataType::Int16 }, nullable),
        "mediumint" | "int" | "integer" => Field::new(&col.name, if is_unsigned { DataType::UInt32 } else { DataType::Int32 }, nullable),
        "bigint" if is_unsigned => with_logical_type(Field::new(&col.name, DataType::UInt64, nullable), LogicalType::UInt64),
        "bigint" => Field::new(&col.name, DataType::Int64, nullable),
        "float" => Field::new(&col.name, DataType::Float32, nullable),
        "double" | "real" => Field::new(&col.name, DataType::Float64, nullable),
        "decimal" | "numeric" => match (col.num_precision, col.num_scale) {
            (Some(p), Some(s)) if (1..=38).contains(&p) && s >= 0 && (s as u8) <= p => Field::new(&col.name, DataType::Decimal128(p, s), nullable),
            _ => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::DecimalVar),
        },
        "date" => Field::new(&col.name, DataType::Date32, nullable),
        "time" => Field::new(&col.name, DataType::Time64(TimeUnit::Microsecond), nullable),
        "datetime" => Field::new(&col.name, DataType::Timestamp(TimeUnit::Microsecond, None), nullable),
        "timestamp" => Field::new(&col.name, DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), nullable),
        "json" => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::Json),
        "varchar" => match col.char_max_len {
            Some(n) if n > 0 => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::Varchar(n)),
            _ => Field::new(&col.name, DataType::Utf8View, nullable),
        },
        "char" => match col.char_max_len {
            Some(n) if n > 0 => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::Char(n)),
            _ => Field::new(&col.name, DataType::Utf8View, nullable),
        },
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit" => Field::new(&col.name, DataType::BinaryView, nullable),
        "geometry" | "point" | "linestring" | "polygon"
        | "multipoint" | "multilinestring" | "multipolygon"
        | "geomcollection" | "geometrycollection" => {
            with_logical_type(Field::new(&col.name, DataType::BinaryView, nullable), LogicalType::Geometry)
        }
        _ => Field::new(&col.name, DataType::Utf8View, nullable),
    }
}

enum ColBuilder {
    Bool(BooleanBuilder),
    I8(Int8Builder), I16(Int16Builder), I32(Int32Builder), I64(Int64Builder),
    U8(UInt8Builder), U16(UInt16Builder), U32(UInt32Builder), U64(UInt64Builder),
    F32(Float32Builder), F64(Float64Builder),
    Dec128(Decimal128Builder, u8, i8),
    Date32(Date32Builder),
    Time64Us(Time64MicrosecondBuilder),
    TsUs(TimestampMicrosecondBuilder, Option<Arc<str>>),
    BinView(BinaryViewBuilder),
    BinStd(BinaryBuilder),
    StrView(StringViewBuilder),
    StrUtf8(StringBuilder),
}

macro_rules! push_bytes {
    ($b:expr, $cell:expr, $r:expr, $nl:expr, $dirty:expr, $err:expr, $zero:expr, $parse:expr) => {{
        match $cell {
            None if $nl => $b.append_null(),
            None => { $dirty.push(($r, DlqErrorCode::ConstraintViolation)); $b.append_value($zero); }
            Some(raw) => match $parse(raw) {
                Some(v) => $b.append_value(v),
                None => {
                    $dirty.push(($r, $err));
                    if $nl { $b.append_null(); } else { $b.append_value($zero); }
                }
            },
        }
    }};
}

macro_rules! push_parsed {
    ($b:expr, $cell:expr, $r:expr, $nl:expr, $dirty:expr, $err:expr, $zero:expr, $parse:expr) => {{
        match $cell {
            None if $nl => $b.append_null(),
            None => { $dirty.push(($r, DlqErrorCode::ConstraintViolation)); $b.append_value($zero); }
            Some(raw) => match std::str::from_utf8(raw).ok().and_then($parse) {
                Some(v) => $b.append_value(v),
                None => {
                    $dirty.push(($r, $err));
                    if $nl { $b.append_null(); } else { $b.append_value($zero); }
                }
            },
        }
    }};
}

fn normalize_mysql_out_schema(schema: &SchemaRef, use_string_view: bool) -> SchemaRef {
    if use_string_view { return Arc::clone(schema); }
    let fields: Vec<Arc<Field>> = schema.fields().iter().map(|f| {
        let dt = match f.data_type() {
            DataType::Utf8View => DataType::Utf8,
            DataType::BinaryView => DataType::Binary,
            other => other.clone(),
        };
        Arc::new(Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone()))
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

impl ColBuilder {
    fn from_field(field: &Field, cap: usize, use_string_view: bool) -> Self {
        use DataType as D;
        match field.data_type() {
            D::Boolean => Self::Bool(BooleanBuilder::with_capacity(cap)),
            D::Int8 => Self::I8(Int8Builder::with_capacity(cap)),
            D::Int16 => Self::I16(Int16Builder::with_capacity(cap)),
            D::Int32 => Self::I32(Int32Builder::with_capacity(cap)),
            D::Int64 => Self::I64(Int64Builder::with_capacity(cap)),
            D::UInt8 => Self::U8(UInt8Builder::with_capacity(cap)),
            D::UInt16 => Self::U16(UInt16Builder::with_capacity(cap)),
            D::UInt32 => Self::U32(UInt32Builder::with_capacity(cap)),
            D::UInt64 => Self::U64(UInt64Builder::with_capacity(cap)),
            D::Float32 => Self::F32(Float32Builder::with_capacity(cap)),
            D::Float64 => Self::F64(Float64Builder::with_capacity(cap)),
            D::Decimal128(p, s) => Self::Dec128(Decimal128Builder::with_capacity(cap), *p, *s),
            D::Date32 => Self::Date32(Date32Builder::with_capacity(cap)),
            D::Time64(TimeUnit::Microsecond) => Self::Time64Us(Time64MicrosecondBuilder::with_capacity(cap)),
            D::Timestamp(TimeUnit::Microsecond, tz) => Self::TsUs(TimestampMicrosecondBuilder::with_capacity(cap), tz.clone()),
            D::Binary | D::LargeBinary | D::BinaryView => if use_string_view {
                Self::BinView(BinaryViewBuilder::with_capacity(cap))
            } else {
                Self::BinStd(BinaryBuilder::with_capacity(cap, cap * 16))
            },
            _ => if use_string_view {
                Self::StrView(StringViewBuilder::with_capacity(cap))
            } else {
                Self::StrUtf8(StringBuilder::with_capacity(cap, cap * 16))
            },
        }
    }

    fn push(&mut self, cell: Option<&[u8]>, r: usize, nl: bool, dirty: &mut Vec<(usize, DlqErrorCode)>) {
        match self {
            Self::Bool(b) => match cell {
                None if nl => b.append_null(),
                None => { dirty.push((r, DlqErrorCode::ConstraintViolation)); b.append_value(false); }
                Some(b"1" | b"true" | b"TRUE" | b"\x01") => b.append_value(true),
                Some(b"0" | b"false" | b"FALSE" | b"\x00") => b.append_value(false),
                Some(raw) => match parse_ascii_i16(raw) {
                    Some(iv) => b.append_value(iv != 0),
                    None => { dirty.push((r, DlqErrorCode::ParseError)); if nl { b.append_null(); } else { b.append_value(false); } }
                },
            },
            Self::I8(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_i8),
            Self::I16(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_i16),
            Self::I32(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_i32),
            Self::I64(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_i64),
            Self::U8(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_u8),
            Self::U16(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_u16),
            Self::U32(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_u32),
            Self::U64(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_ascii_u64),
            Self::F32(b) => push_parsed!(b, cell, r, nl, dirty, DlqErrorCode::NonFiniteFloat, 0.0, |s| s.trim().parse::<f32>().ok().filter(|v| v.is_finite())),
            Self::F64(b) => push_parsed!(b, cell, r, nl, dirty, DlqErrorCode::NonFiniteFloat, 0.0, |s| s.trim().parse::<f64>().ok().filter(|v| v.is_finite())),
            Self::Dec128(b, p, s) => { let (p, sc) = (*p, *s); push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, |raw| parse_mysql_decimal128_bytes(raw, p, sc)); }
            Self::Date32(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_mysql_date_bytes),
            Self::Time64Us(b) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_mysql_time_us_bytes),
            Self::TsUs(b, _) => push_bytes!(b, cell, r, nl, dirty, DlqErrorCode::ParseError, 0, parse_mysql_timestamp_us_bytes),
            Self::BinView(b) => match cell {
                Some(raw) => b.append_value(raw),
                None if nl => b.append_null(),
                None => { dirty.push((r, DlqErrorCode::ConstraintViolation)); b.append_value(&[][..]); }
            },
            Self::BinStd(b) => match cell {
                Some(raw) => b.append_value(raw),
                None if nl => b.append_null(),
                None => { dirty.push((r, DlqErrorCode::ConstraintViolation)); b.append_value(&[][..]); }
            },
            Self::StrView(b) => match cell {
                None if nl => b.append_null(),
                None => { dirty.push((r, DlqErrorCode::ConstraintViolation)); b.append_value(""); }
                Some(raw) => match std::str::from_utf8(raw) { Ok(s) => b.append_value(s), Err(_) => { dirty.push((r, DlqErrorCode::ParseError)); if nl { b.append_null(); } else { b.append_value(""); } } },
            },
            Self::StrUtf8(b) => match cell {
                None if nl => b.append_null(),
                None => { dirty.push((r, DlqErrorCode::ConstraintViolation)); b.append_value(""); }
                Some(raw) => match std::str::from_utf8(raw) { Ok(s) => b.append_value(s), Err(_) => { dirty.push((r, DlqErrorCode::ParseError)); if nl { b.append_null(); } else { b.append_value(""); } } },
            },
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, MysqlError> {
        Ok(match self {
            Self::Bool(b) => Arc::new(b.finish()), Self::I8(b) => Arc::new(b.finish()), Self::I16(b) => Arc::new(b.finish()),
            Self::I32(b) => Arc::new(b.finish()), Self::I64(b) => Arc::new(b.finish()), Self::U8(b) => Arc::new(b.finish()),
            Self::U16(b) => Arc::new(b.finish()), Self::U32(b) => Arc::new(b.finish()), Self::U64(b) => Arc::new(b.finish()),
            Self::F32(b) => Arc::new(b.finish()), Self::F64(b) => Arc::new(b.finish()),
            Self::Dec128(b, p, s) => Arc::new(b.finish().with_precision_and_scale(*p, *s).map_err(|e| MysqlError::Protocol(e.to_string()))?),
            Self::Date32(b) => Arc::new(b.finish()), Self::Time64Us(b) => Arc::new(b.finish()),
            Self::TsUs(b, tz) => { let arr = b.finish(); if let Some(t) = tz { Arc::new(arr.with_timezone(Arc::clone(t))) } else { Arc::new(arr) } }
            Self::BinView(b) => Arc::new(b.finish()), Self::BinStd(b) => Arc::new(b.finish()),
            Self::StrView(b) => Arc::new(b.finish()), Self::StrUtf8(b) => Arc::new(b.finish()),
        })
    }
}

/// Reusable streaming columnar Arrow builder for MySQL text result sets.
///
/// Accepts zero-copy `&[Option<&[u8]>]` rows directly from `MysqlWireClient::query_rows_streaming`,
/// flushes `DeltaBatch` chunks every `batch_rows`, and eliminates intermediate `Vec<Vec<Option<Vec<u8>>>>`
/// and per-cell `String` heap allocations.
pub struct MysqlColumnarTextBuilder {
    schema: SchemaRef, cols: Vec<ColBuilder>, nullables: Vec<bool>, dirty: Vec<(usize, DlqErrorCode)>,
    row_count: usize, batch_rows: usize, use_string_view: bool, pipeline_id: u32, table_id: u32, epoch_id: u64,
}

impl MysqlColumnarTextBuilder {
    pub fn new(schema: SchemaRef, batch_rows: usize, pipeline_id: u32, table_id: u32, epoch_id: u64) -> Self {
        Self::new_with_string_view(schema, batch_rows, true, pipeline_id, table_id, epoch_id)
    }

    pub fn new_with_string_view(
        schema: SchemaRef, batch_rows: usize, use_string_view: bool, pipeline_id: u32, table_id: u32, epoch_id: u64,
    ) -> Self {
        let cap = batch_rows.max(1);
        let out_schema = normalize_mysql_out_schema(&schema, use_string_view);
        let cols = out_schema.fields().iter().map(|f| ColBuilder::from_field(f, cap, use_string_view)).collect();
        let nullables = out_schema.fields().iter().map(|f| f.is_nullable()).collect();
        Self { schema: out_schema, cols, nullables, dirty: Vec::new(), row_count: 0, batch_rows: cap, use_string_view, pipeline_id, table_id, epoch_id }
    }

    pub fn len(&self) -> usize { self.row_count }
    pub fn is_empty(&self) -> bool { self.row_count == 0 }

    fn push_row_inner(&mut self, row: &[Option<&[u8]>]) {
        let r = self.row_count;
        for (i, builder) in self.cols.iter_mut().enumerate() {
            let cell = row.get(i).copied().flatten();
            builder.push(cell, r, self.nullables[i], &mut self.dirty);
        }
        self.row_count += 1;
    }

    /// Appends one zero-copy MySQL text row and flushes a [`DeltaBatch`] once `batch_rows` is reached.
    pub fn push_row(&mut self, row: &[Option<&[u8]>]) -> Result<Option<DeltaBatch>, MysqlError> {
        self.push_row_inner(row);
        if self.row_count >= self.batch_rows { self.flush_batch() } else { Ok(None) }
    }

    /// Flushes any accumulated rows into a [`DeltaBatch`], resetting all column builders for reuse.
    pub fn flush_batch(&mut self) -> Result<Option<DeltaBatch>, MysqlError> {
        if self.row_count == 0 { return Ok(None); }
        self.finish_inner().map(Some)
    }

    fn finish_inner(&mut self) -> Result<DeltaBatch, MysqlError> {
        let n = self.row_count;
        self.row_count = 0;
        let mut arrays = Vec::with_capacity(self.cols.len());
        for b in &mut self.cols {
            arrays.push(b.finish()?);
        }
        let rb = RecordBatch::try_new(Arc::clone(&self.schema), arrays).map_err(|e| MysqlError::Protocol(e.to_string()))?;
        let (mask, entries) = if self.dirty.is_empty() {
            (None, Vec::new())
        } else {
            let mut dlq = LazyDlqBuilder::new(n);
            for (r, code) in self.dirty.drain(..) { dlq.mark_dirty(r, code); }
            dlq.finish()
        };
        let mut env = FrameEnvelope::new_data(self.pipeline_id, self.table_id, 0, self.epoch_id, 0, 1, n as u32);
        if self.use_string_view {
            let mut qb = DeltaBatch::try_new(env, rb, mask, None).map_err(|e| MysqlError::Protocol(e.to_string()))?;
            qb.dlq_entries = entries;
            Ok(qb)
        } else {
            let dlq_mask = mask.filter(|m| m.count_set_bits() > 0);
            if dlq_mask.is_some() { env.flags |= frame_flags::HAS_DLQ_MASK; }
            Ok(DeltaBatch { envelope: env, payload: rb, dlq_mask, dlq_entries: entries, z_weights: None })
        }
    }
}

pub type MysqlRowCallback<'a> = dyn FnMut(&[Option<&[u8]>]) -> Result<(), MysqlError> + 'a;

pub(crate) fn visit_mysql_row_slices(
    rows: &[Vec<Option<Vec<u8>>>], col_count: Option<usize>, on_row: &mut MysqlRowCallback<'_>,
) -> Result<(), MysqlError> {
    let max_cols = col_count.unwrap_or_else(|| rows.iter().map(Vec::len).max().unwrap_or(0));
    let (mut stack, mut heap) = ([None::<&[u8]>; 64], Vec::new());
    for row in rows {
        let n = col_count.unwrap_or(row.len());
        if max_cols <= 64 {
            for (i, slot) in stack[..n].iter_mut().enumerate() { *slot = row.get(i).and_then(Option::as_deref); }
            on_row(&stack[..n])?;
        } else {
            heap.clear();
            heap.extend((0..n).map(|i| row.get(i).and_then(Option::as_deref)));
            on_row(&heap)?;
        }
    }
    Ok(())
}

pub fn decode_mysql_text_rows(
    schema: &SchemaRef, rows: &[Vec<Option<Vec<u8>>>], pipeline_id: u32, table_id: u32, epoch_id: u64,
) -> Result<DeltaBatch, MysqlError> {
    let mut builder = MysqlColumnarTextBuilder::new(Arc::clone(schema), rows.len().max(1), pipeline_id, table_id, epoch_id);
    visit_mysql_row_slices(rows, Some(schema.fields().len()), &mut |s| { builder.push_row_inner(s); Ok(()) })?;
    builder.finish_inner()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{BinaryViewArray, Int64Array, StringViewArray};

    #[test]
    fn streaming_columnar_builder_flushes_reuses_and_isolates_dlq() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("raw", DataType::BinaryView, true),
        ]));
        let mut b = MysqlColumnarTextBuilder::new(Arc::clone(&schema), 2, 1, 2, 3);
        assert!(b.is_empty());

        assert!(b.push_row(&[Some(b"10"), Some(b"alice"), Some(b"\xde\xad")]).unwrap().is_none());
        assert_eq!(b.len(), 1);

        let batch1 = b
            .push_row(&[Some(b"bad_int"), Some(b"bob"), None])
            .unwrap()
            .expect("batch_rows=2 should flush");
        assert!(b.is_empty());
        assert_eq!(batch1.num_rows(), 2);
        assert_eq!(batch1.dlq_count(), 1);
        let ids = batch1.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.value(0), 10);
        let names = batch1.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");
        let raws = batch1.payload.column(2).as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert_eq!(raws.value(0), b"\xde\xad");

        // Reuse the same builder for a second partial batch.
        assert!(b.push_row(&[Some(b"30"), Some(b"carol"), Some(b"ok")]).unwrap().is_none());
        let batch2 = b.flush_batch().unwrap().expect("partial flush");
        assert_eq!(batch2.num_rows(), 1);
        assert_eq!(batch2.dlq_count(), 0);
        assert!(b.flush_batch().unwrap().is_none());
    }
}
