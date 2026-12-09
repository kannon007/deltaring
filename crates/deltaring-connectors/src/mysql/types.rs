//! MySQL 8.0 `information_schema` Type Mapping & 1-Bit DLQ Text Row Decoder (`mysql::types`).

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringViewArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::{DataType, Field, SchemaRef, TimeUnit};
use deltaring_connector::{with_logical_type, LogicalType};
use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder, DeltaBatch};

use crate::mysql::wire::MysqlError;

fn days_from_civil_mysql(year: i64, month: u32, day: u32) -> Option<i32> {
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
    i32::try_from(era * 146_097 + doe - 719_468).ok()
}

pub(crate) fn parse_mysql_date(s: &str) -> Option<i32> {
    let mut p = s.trim().split('-');
    let (y, m, d) = (p.next()?.parse::<i64>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
    if p.next().is_some() { return None; }
    days_from_civil_mysql(y, m, d)
}

/// Parses MySQL `TIME` (`[-838:59:59.999999, +838:59:59.999999]`) into signed microseconds.
pub(crate) fn parse_mysql_time_us(s: &str) -> Option<i64> {
    let t = s.trim();
    let (neg, body) = match t.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, t.strip_prefix('+').unwrap_or(t)),
    };
    let (hms, frac) = body.split_once('.').map_or((body, None), |(l, r)| (l, Some(r)));
    let mut p = hms.split(':');
    let (h, m, sec) = (p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
    if p.next().is_some() || h > 838 || m > 59 || sec > 59 { return None; }
    let fus = match frac {
        None => 0i64,
        Some(f) if !f.is_empty() && f.len() <= 6 && f.bytes().all(|b| b.is_ascii_digit()) => {
            let mut v = f.parse::<i64>().ok()?;
            for _ in f.len()..6 { v *= 10; }
            v
        }
        Some(_) => return None,
    };
    let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(sec)) * 1_000_000 + fus;
    Some(if neg { -mag } else { mag })
}

pub(crate) fn parse_mysql_timestamp_us(s: &str) -> Option<i64> {
    let t = s.trim();
    let (dp, tp) = t.split_once(' ').or_else(|| t.split_once('T'))?;
    let tp = tp.strip_suffix('Z').unwrap_or(tp);
    if tp.starts_with('-') { return None; }
    let days = parse_mysql_date(dp)?;
    let us = parse_mysql_time_us(tp)?;
    if !(0..86_400_000_000).contains(&us) { return None; }
    i64::try_from(i128::from(days) * 86_400_000_000i128 + i128::from(us)).ok()
}

pub(crate) fn parse_mysql_decimal128(s: &str, precision: u8, scale: i8) -> Option<i128> {
    if !(1..=38).contains(&precision) || scale < 0 || (scale as u8) > precision { return None; }
    let t = s.trim();
    let &first = t.as_bytes().first()?;
    let (neg, body) = match first {
        b'-' => (true, &t[1..]),
        b'+' => (false, &t[1..]),
        _ => (false, t),
    };
    let (ip, fp) = body.split_once('.').map_or((body, ""), |(l, r)| (l, r));
    if (ip.is_empty() && fp.is_empty()) || !ip.bytes().all(|b| b.is_ascii_digit()) || !fp.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let sc = scale as usize;
    if fp.len() > sc && fp[sc..].bytes().any(|b| b != b'0') {
        return None;
    }
    let mut mag = 0u128;
    for &b in ip.as_bytes() { mag = mag.checked_mul(10)?.checked_add(u128::from(b - b'0'))?; }
    for i in 0..sc {
        let d = fp.as_bytes().get(i).map_or(0, |&b| b - b'0');
        mag = mag.checked_mul(10)?.checked_add(u128::from(d))?;
    }
    if mag >= 10u128.pow(u32::from(precision)) { return None; }
    let signed = i128::try_from(mag).ok()?;
    Some(if neg && signed != 0 { -signed } else { signed })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredMysqlColumn {
    pub name: String,
    pub data_type: String,
    pub column_type: String,
    pub nullable: bool,
    pub char_max_len: Option<u32>,
    pub num_precision: Option<u8>,
    pub num_scale: Option<i8>,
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
    let mut out = Vec::new();
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() || c == ',' {
            continue;
        }
        if c == '\'' {
            let mut val = String::new();
            while let Some(ch) = chars.next() {
                if ch == '\'' {
                    if chars.peek() == Some(&'\'') {
                        let _ = chars.next();
                        val.push('\'');
                    } else {
                        break;
                    }
                } else if ch == '\\' {
                    if let Some(esc) = chars.next() {
                        val.push(esc);
                    }
                } else {
                    val.push(ch);
                }
            }
            out.push(val);
        }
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
        "mediumint" | "int" | "integer" => {
            Field::new(&col.name, if is_unsigned { DataType::UInt32 } else { DataType::Int32 }, nullable)
        }
        "bigint" => {
            if is_unsigned {
                with_logical_type(Field::new(&col.name, DataType::UInt64, nullable), LogicalType::UInt64)
            } else {
                Field::new(&col.name, DataType::Int64, nullable)
            }
        }
        "float" => Field::new(&col.name, DataType::Float32, nullable),
        "double" | "real" => Field::new(&col.name, DataType::Float64, nullable),
        "decimal" | "numeric" => match (col.num_precision, col.num_scale) {
            (Some(p), Some(s)) if (1..=38).contains(&p) && s >= 0 && (s as u8) <= p => {
                Field::new(&col.name, DataType::Decimal128(p, s), nullable)
            }
            _ => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::DecimalVar),
        },
        "date" => Field::new(&col.name, DataType::Date32, nullable),
        "time" => Field::new(&col.name, DataType::Time64(TimeUnit::Microsecond), nullable),
        "datetime" => Field::new(&col.name, DataType::Timestamp(TimeUnit::Microsecond, None), nullable),
        "timestamp" => Field::new(&col.name, DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), nullable),
        "json" => with_logical_type(Field::new(&col.name, DataType::Utf8View, nullable), LogicalType::Json),
        "varchar" => {
            let f = Field::new(&col.name, DataType::Utf8View, nullable);
            match col.char_max_len {
                Some(n) if n > 0 => with_logical_type(f, LogicalType::Varchar(n)),
                _ => f,
            }
        }
        "char" => {
            let f = Field::new(&col.name, DataType::Utf8View, nullable);
            match col.char_max_len {
                Some(n) if n > 0 => with_logical_type(f, LogicalType::Char(n)),
                _ => f,
            }
        }
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit" => {
            Field::new(&col.name, DataType::BinaryView, nullable)
        }
        "geometry" | "point" | "linestring" | "polygon" => {
            with_logical_type(Field::new(&col.name, DataType::BinaryView, nullable), LogicalType::Geometry)
        }
        _ => Field::new(&col.name, DataType::Utf8View, nullable),
    }
}

fn fill_non_nullable_opt<T: Copy>(mut vals: Vec<Option<T>>, nullable: bool, sentinel: T, dlq: &mut LazyDlqBuilder) -> Vec<Option<T>> {
    if !nullable {
        for (r, slot) in vals.iter_mut().enumerate() {
            if slot.is_none() {
                dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                *slot = Some(sentinel);
            }
        }
    }
    vals
}

pub fn decode_mysql_text_rows(
    schema: &SchemaRef,
    rows: &[Vec<Option<Vec<u8>>>],
    pipeline_id: u32,
    table_id: u32,
    epoch_id: u64,
) -> Result<DeltaBatch, MysqlError> {
    let n = rows.len();
    let mut dlq = LazyDlqBuilder::new(n);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    let as_str = |cell: &Option<Vec<u8>>, r: usize, dlq: &mut LazyDlqBuilder| -> Option<String> {
        let bytes = cell.as_ref()?;
        match std::str::from_utf8(bytes) {
            Ok(s) => Some(s.to_string()),
            Err(_) => {
                dlq.mark_dirty(r, DlqErrorCode::ParseError);
                None
            }
        }
    };

    for (c_idx, field) in schema.fields().iter().enumerate() {
        let nl = field.is_nullable();
        let cell_at = |r: usize| -> &Option<Vec<u8>> { rows[r].get(c_idx).unwrap_or(&None) };
        use DataType as D;
        let arr: ArrayRef = match field.data_type() {
            D::Boolean => {
                let mut v = Vec::with_capacity(n);
                for r in 0..n {
                    let c = cell_at(r);
                    if c.is_none() { v.push(None); continue; }
                    match c.as_deref() {
                        Some(b"1" | b"true" | b"TRUE" | b"\x01") => v.push(Some(true)),
                        Some(b"0" | b"false" | b"FALSE" | b"\x00") => v.push(Some(false)),
                        Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.trim().parse::<i16>().ok()) {
                            Some(iv) => v.push(Some(iv != 0)),
                            None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); v.push(None); }
                        },
                        None => v.push(None),
                    }
                }
                Arc::new(BooleanArray::from(fill_non_nullable_opt(v, nl, false, &mut dlq)))
            }
            D::Int8 => Arc::new(Int8Array::from(fill_non_nullable_opt(parse_num_col::<i8>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::Int16 => Arc::new(Int16Array::from(fill_non_nullable_opt(parse_num_col::<i16>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::Int32 => Arc::new(Int32Array::from(fill_non_nullable_opt(parse_num_col::<i32>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::Int64 => Arc::new(Int64Array::from(fill_non_nullable_opt(parse_num_col::<i64>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::UInt8 => Arc::new(UInt8Array::from(fill_non_nullable_opt(parse_num_col::<u8>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::UInt16 => Arc::new(UInt16Array::from(fill_non_nullable_opt(parse_num_col::<u16>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::UInt32 => Arc::new(UInt32Array::from(fill_non_nullable_opt(parse_num_col::<u32>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::UInt64 => Arc::new(UInt64Array::from(fill_non_nullable_opt(parse_num_col::<u64>(n, cell_at, &mut dlq), nl, 0, &mut dlq))),
            D::Float32 => Arc::new(Float32Array::from(fill_non_nullable_opt(parse_finite_float_col::<f32>(n, cell_at, &mut dlq, f32::is_finite), nl, 0.0, &mut dlq))),
            D::Float64 => Arc::new(Float64Array::from(fill_non_nullable_opt(parse_finite_float_col::<f64>(n, cell_at, &mut dlq, f64::is_finite), nl, 0.0, &mut dlq))),
            D::Decimal128(p, s) => {
                let v = parse_mapped_str_col(n, cell_at, &mut dlq, |st| parse_mysql_decimal128(st, *p, *s));
                Arc::new(Decimal128Array::from(fill_non_nullable_opt(v, nl, 0, &mut dlq)).with_precision_and_scale(*p, *s).map_err(|e| MysqlError::Protocol(e.to_string()))?)
            }
            D::Date32 => {
                let v = parse_mapped_str_col(n, cell_at, &mut dlq, parse_mysql_date);
                Arc::new(Date32Array::from(fill_non_nullable_opt(v, nl, 0, &mut dlq)))
            }
            D::Time64(TimeUnit::Microsecond) => {
                let v = parse_mapped_str_col(n, cell_at, &mut dlq, parse_mysql_time_us);
                Arc::new(Time64MicrosecondArray::from(fill_non_nullable_opt(v, nl, 0, &mut dlq)))
            }
            D::Timestamp(TimeUnit::Microsecond, tz) => {
                let v = parse_mapped_str_col(n, cell_at, &mut dlq, parse_mysql_timestamp_us);
                let base = TimestampMicrosecondArray::from(fill_non_nullable_opt(v, nl, 0, &mut dlq));
                if let Some(t) = tz { Arc::new(base.with_timezone(Arc::clone(t))) } else { Arc::new(base) }
            }
            D::Binary | D::LargeBinary | D::BinaryView => {
                let mut vals: Vec<Option<&[u8]>> = Vec::with_capacity(n);
                for r in 0..n {
                    match cell_at(r).as_deref() {
                        Some(b) => vals.push(Some(b)),
                        None if nl => vals.push(None),
                        None => { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); vals.push(Some(&[][..])); }
                    }
                }
                Arc::new(BinaryViewArray::from(vals))
            }
            _ => {
                let mut v: Vec<Option<String>> = Vec::with_capacity(n);
                for r in 0..n {
                    let c = cell_at(r);
                    if c.is_none() {
                        if nl { v.push(None); } else { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); v.push(Some(String::new())); }
                        continue;
                    }
                    match as_str(c, r, &mut dlq) {
                        Some(s) => v.push(Some(s)),
                        None if nl => v.push(None),
                        None => v.push(Some(String::new())),
                    }
                }
                Arc::new(StringViewArray::from(v))
            }
        };
        cols.push(arr);
    }

    let rb = RecordBatch::try_new(Arc::clone(schema), cols).map_err(|e| MysqlError::Protocol(e.to_string()))?;
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pipeline_id, table_id, 0, epoch_id, 0, 1, n as u32);
    let mut qb = DeltaBatch::try_new(env, rb, mask, None).map_err(|e| MysqlError::Protocol(e.to_string()))?;
    qb.dlq_entries = entries;
    Ok(qb)
}

fn parse_mapped_str_col<'a, T>(
    n: usize,
    cell_at: impl Fn(usize) -> &'a Option<Vec<u8>>,
    dlq: &mut LazyDlqBuilder,
    map_fn: impl Fn(&str) -> Option<T>,
) -> Vec<Option<T>> {
    let mut out = Vec::with_capacity(n);
    for r in 0..n {
        let Some(bytes) = cell_at(r).as_deref() else { out.push(None); continue; };
        match std::str::from_utf8(bytes).ok().and_then(&map_fn) {
            Some(v) => out.push(Some(v)),
            None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); out.push(None); }
        }
    }
    out
}

fn parse_num_col<'a, T: std::str::FromStr>(
    n: usize,
    cell_at: impl Fn(usize) -> &'a Option<Vec<u8>>,
    dlq: &mut LazyDlqBuilder,
) -> Vec<Option<T>> {
    parse_mapped_str_col(n, cell_at, dlq, |s| s.trim().parse::<T>().ok())
}

fn parse_finite_float_col<'a, T: std::str::FromStr + Copy>(
    n: usize,
    cell_at: impl Fn(usize) -> &'a Option<Vec<u8>>,
    dlq: &mut LazyDlqBuilder,
    is_fin: fn(T) -> bool,
) -> Vec<Option<T>> {
    let mut out = Vec::with_capacity(n);
    for r in 0..n {
        let Some(bytes) = cell_at(r).as_deref() else { out.push(None); continue; };
        match std::str::from_utf8(bytes).ok().and_then(|s| s.trim().parse::<T>().ok()).filter(|&v| is_fin(v)) {
            Some(v) => out.push(Some(v)),
            None => { dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat); out.push(None); }
        }
    }
    out
}
