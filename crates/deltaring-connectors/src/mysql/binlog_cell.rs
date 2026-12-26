//! MySQL 8.0 Binlog Row v2 Binary Cell & Temporal2 Decoder (`mysql::binlog_cell`).

use std::sync::Arc;

use arrow_array::builder::{Float32Builder, Float64Builder, PrimitiveBuilder};
use arrow_array::types::ArrowPrimitiveType;
use arrow_array::ArrayRef;
use arrow_schema::DataType;
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};

pub(super) use super::binlog_temporal::{decode_temporal2_cell, format_unix_ts_utc};
use super::decimal_bin::{
    decode_legacy_temporal_cell, decode_newdecimal_i128, decode_newdecimal_str,
};
use super::json_bin::decode_mysql_json_binary;
use super::types::days_from_civil_mysql;
use super::wire::MysqlError;

fn read_le_u64(buf: &[u8], off: &mut usize, nbytes: usize, ctx: &str) -> Result<u64, MysqlError> {
    if *off + nbytes > buf.len() || nbytes > 8 { return Err(MysqlError::Protocol(format!("truncated {ctx}"))); }
    let mut val = 0u64;
    for i in 0..nbytes { val |= u64::from(buf[*off + i]) << (i * 8); }
    *off += nbytes;
    Ok(val)
}

/// Strongly-typed zero-intermediate-text Binlog Row v2 cell value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BinlogCellValue<'a> {
    Null,
    Int64(i64),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Date32(i32),
    Time64Us(i64),
    TimestampUs(i64),
    Decimal128 { val: i128, scale: i8 },
    InvalidTemporal,
    Bytes(&'a [u8]),
    OwnedBytes(Vec<u8>),
}

impl<'a> BinlogCellValue<'a> {
    #[inline]
    pub(crate) fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            Self::OwnedBytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }
}

fn read_var_borrow<'a>(buf: &'a [u8], off: &mut usize, len_bytes: usize, ctx: &str) -> Result<&'a [u8], MysqlError> {
    let len = read_le_u64(buf, off, len_bytes, ctx)? as usize;
    let end = off.checked_add(len).filter(|&e| e <= buf.len())
        .ok_or_else(|| MysqlError::Protocol(format!("truncated {ctx} data")))?;
    let out = &buf[*off..end];
    *off = end;
    Ok(out)
}

fn maybe_transcode_borrow<'a>(raw: &'a [u8], charset: Option<&str>, is_binary_arrow: bool) -> BinlogCellValue<'a> {
    if is_binary_arrow || std::str::from_utf8(raw).is_ok() {
        return BinlogCellValue::Bytes(raw);
    }
    if charset.is_some_and(|cs| cs.eq_ignore_ascii_case("latin1")) {
        let s: String = raw.iter().copied().map(char::from).collect();
        return BinlogCellValue::OwnedBytes(s.into_bytes());
    }
    BinlogCellValue::Bytes(raw)
}

pub(crate) fn decode_row_v2_cell_native<'a>(
    buf: &'a [u8],
    off: &mut usize,
    col_type: u8,
    meta: u16,
    arrow_dt: Option<&DataType>,
    charset: Option<&str>,
    enum_set: Option<&(bool, Vec<String>)>,
) -> Result<BinlogCellValue<'a>, MysqlError> {
    let is_unsigned = matches!(arrow_dt, Some(DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64));
    let is_binary_arrow = matches!(arrow_dt, Some(DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)));
    match col_type {
        1 => {
            let b = *buf.get(*off).ok_or_else(|| MysqlError::Protocol("truncated TINY".into()))?;
            *off += 1;
            Ok(if is_unsigned { BinlogCellValue::UInt64(u64::from(b)) } else { BinlogCellValue::Int64(i64::from(b as i8)) })
        }
        2 => {
            if *off + 2 > buf.len() { return Err(MysqlError::Protocol("truncated SHORT".into())); }
            let raw = [buf[*off], buf[*off + 1]];
            *off += 2;
            Ok(if is_unsigned { BinlogCellValue::UInt64(u64::from(u16::from_le_bytes(raw))) } else { BinlogCellValue::Int64(i64::from(i16::from_le_bytes(raw))) })
        }
        13 => {
            let b = *buf.get(*off).ok_or_else(|| MysqlError::Protocol("truncated YEAR".into()))?;
            *off += 1;
            Ok(BinlogCellValue::UInt64(u64::from(if b == 0 { 0u16 } else { 1900 + u16::from(b) })))
        }
        9 => {
            if *off + 3 > buf.len() { return Err(MysqlError::Protocol("truncated INT24".into())); }
            let u = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off += 3;
            if is_unsigned { Ok(BinlogCellValue::UInt64(u64::from(u))) } else {
                let s = if (u & 0x0080_0000) != 0 { (u | 0xFF00_0000) as i32 } else { u as i32 };
                Ok(BinlogCellValue::Int64(i64::from(s)))
            }
        }
        3 => {
            if *off + 4 > buf.len() { return Err(MysqlError::Protocol("truncated LONG".into())); }
            let raw = [buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]];
            *off += 4;
            Ok(if is_unsigned { BinlogCellValue::UInt64(u64::from(u32::from_le_bytes(raw))) } else { BinlogCellValue::Int64(i64::from(i32::from_le_bytes(raw))) })
        }
        8 => {
            if *off + 8 > buf.len() { return Err(MysqlError::Protocol("truncated LONGLONG".into())); }
            let mut raw = [0u8; 8];
            raw.copy_from_slice(&buf[*off..*off + 8]);
            *off += 8;
            Ok(if is_unsigned { BinlogCellValue::UInt64(u64::from_le_bytes(raw)) } else { BinlogCellValue::Int64(i64::from_le_bytes(raw)) })
        }
        4 => {
            if *off + 4 > buf.len() { return Err(MysqlError::Protocol("truncated FLOAT".into())); }
            let v = f32::from_le_bytes([buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]]);
            *off += 4;
            Ok(BinlogCellValue::Float32(v))
        }
        5 => {
            if *off + 8 > buf.len() { return Err(MysqlError::Protocol("truncated DOUBLE".into())); }
            let mut raw = [0u8; 8];
            raw.copy_from_slice(&buf[*off..*off + 8]);
            *off += 8;
            Ok(BinlogCellValue::Float64(f64::from_le_bytes(raw)))
        }
        246 => {
            let (p, s) = ((meta >> 8) as usize, (meta & 0xFF) as usize);
            if matches!(arrow_dt, Some(DataType::Decimal128(_, _))) && p <= 38 && s <= p {
                match decode_newdecimal_i128(buf, off, p, s)? {
                    Some(val) => Ok(BinlogCellValue::Decimal128 { val, scale: s as i8 }),
                    None => Ok(BinlogCellValue::InvalidTemporal),
                }
            } else {
                Ok(BinlogCellValue::OwnedBytes(decode_newdecimal_str(buf, off, p, s)?.into_bytes()))
            }
        }
        7 | 11 | 12 => decode_legacy_temporal_cell(buf, off, col_type, arrow_dt),
        10 | 14 => {
            if *off + 3 > buf.len() { return Err(MysqlError::Protocol("truncated DATE".into())); }
            let v = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off += 3;
            let (day, month, year) = (v & 31, (v >> 5) & 15, v >> 9);
            if matches!(arrow_dt, Some(DataType::Date32)) {
                Ok(days_from_civil_mysql(i64::from(year), month, day)
                    .map_or(BinlogCellValue::InvalidTemporal, BinlogCellValue::Date32))
            } else {
                Ok(BinlogCellValue::OwnedBytes(format!("{year:04}-{month:02}-{day:02}").into_bytes()))
            }
        }
        17..=19 => decode_temporal2_cell(buf, off, col_type, meta, arrow_dt),
        15 | 253 => {
            let raw = read_var_borrow(buf, off, if meta < 256 { 1 } else { 2 }, "VARCHAR")?;
            Ok(maybe_transcode_borrow(raw, charset, is_binary_arrow))
        }
        254 => {
            let (b0, b1) = ((meta >> 8) as u8, (meta & 0xFF) as u8);
            if b0 == 247 || b0 == 248 {
                let pack = usize::from(b1).clamp(1, 8);
                let code = read_le_u64(buf, off, pack, "ENUM/SET")?;
                if let Some((is_set, vars)) = enum_set {
                    if !*is_set {
                        let s = if code == 0 { "" } else { vars.get((code - 1) as usize).map_or("", String::as_str) };
                        return Ok(BinlogCellValue::OwnedBytes(s.as_bytes().to_vec()));
                    }
                    let mut picked = Vec::new();
                    for (bit_i, label) in vars.iter().enumerate().take(64) {
                        if (code & (1u64 << bit_i)) != 0 {
                            picked.push(label.as_str());
                        }
                    }
                    return Ok(BinlogCellValue::OwnedBytes(picked.join(",").into_bytes()));
                }
                return Ok(BinlogCellValue::UInt64(code));
            }
            let max_len = if (b0 & 0x30) != 0x30 { (usize::from((b0 & 0x30) ^ 0x30) << 4) | usize::from(b1) } else { usize::from(b1) };
            let raw = read_var_borrow(buf, off, if max_len < 256 { 1 } else { 2 }, "STRING")?;
            if is_binary_arrow && raw.len() < max_len {
                let mut padded = Vec::with_capacity(max_len);
                padded.extend_from_slice(raw);
                padded.resize(max_len, 0u8);
                return Ok(BinlogCellValue::OwnedBytes(padded));
            }
            Ok(maybe_transcode_borrow(raw, charset, is_binary_arrow))
        }
        245 => {
            let len_bytes = if (meta & 0xFF) == 0 { 4 } else { usize::from(meta & 0xFF).clamp(1, 4) };
            let raw = read_var_borrow(buf, off, len_bytes, "JSON")?;
            Ok(BinlogCellValue::OwnedBytes(decode_mysql_json_binary(raw).unwrap_or_else(|_| vec![0xFF])))
        }
        252 | 255 => {
            let raw = read_var_borrow(buf, off, usize::from(meta & 0xFF).clamp(1, 4), "BLOB")?;
            Ok(maybe_transcode_borrow(raw, charset, is_binary_arrow))
        }
        16 => {
            let nbits = ((meta >> 8) * 8 + (meta & 0xFF)) as usize;
            let nbytes = nbits.div_ceil(8);
            if *off + nbytes > buf.len() { return Err(MysqlError::Protocol("truncated BIT".into())); }
            let slice = &buf[*off..*off + nbytes];
            *off += nbytes;
            if matches!(arrow_dt, Some(DataType::Boolean)) {
                Ok(BinlogCellValue::Int64(i64::from(slice.iter().any(|&b| b != 0))))
            } else {
                Ok(BinlogCellValue::Bytes(slice))
            }
        }
        other => Err(MysqlError::Protocol(format!("unsupported MySQL binlog column type {other}"))),
    }
}

#[inline]
pub(crate) fn append_null_or_default<T: ArrowPrimitiveType>(b: &mut PrimitiveBuilder<T>, nl: bool)
where
    T::Native: Default,
{
    if nl { b.append_null(); } else { b.append_value(T::Native::default()); }
}

pub(crate) fn build_int_col<T>(
    cells: &[BinlogCellValue<'_>], n: usize, ncols: usize, c_idx: usize, nl: bool, dlq: &mut LazyDlqBuilder,
) -> ArrayRef
where
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i64> + TryFrom<u64> + std::str::FromStr + Default,
{
    let mut b = PrimitiveBuilder::<T>::with_capacity(n);
    for r in 0..n {
        let cell = if c_idx < ncols { &cells[r * ncols + c_idx] } else { &BinlogCellValue::Null };
        match cell {
            BinlogCellValue::Null => { if !nl { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); } append_null_or_default(&mut b, nl); }
            BinlogCellValue::Int64(v) => match T::Native::try_from(*v) {
                Ok(x) => b.append_value(x),
                Err(_) => { dlq.mark_dirty(r, DlqErrorCode::ParseError); append_null_or_default(&mut b, nl); }
            },
            BinlogCellValue::UInt64(v) => match T::Native::try_from(*v) {
                Ok(x) => b.append_value(x),
                Err(_) => { dlq.mark_dirty(r, DlqErrorCode::ParseError); append_null_or_default(&mut b, nl); }
            },
            c => match c.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()).and_then(|s| s.trim().parse::<T::Native>().ok()) {
                Some(x) => b.append_value(x),
                None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); append_null_or_default(&mut b, nl); }
            },
        }
    }
    Arc::new(b.finish())
}

pub(crate) fn build_float32_col(
    cells: &[BinlogCellValue<'_>], n: usize, ncols: usize, c_idx: usize, nl: bool, dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let mut b = Float32Builder::with_capacity(n);
    for r in 0..n {
        match if c_idx < ncols { &cells[r * ncols + c_idx] } else { &BinlogCellValue::Null } {
            BinlogCellValue::Null => { if !nl { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); } append_null_or_default(&mut b, nl); }
            BinlogCellValue::Float32(v) if v.is_finite() => b.append_value(*v),
            BinlogCellValue::Float64(v) if (*v as f32).is_finite() => b.append_value(*v as f32),
            BinlogCellValue::Int64(v) => b.append_value(*v as f32),
            BinlogCellValue::UInt64(v) => b.append_value(*v as f32),
            c => match c.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()).and_then(|s| s.trim().parse::<f32>().ok()).filter(|v| v.is_finite()) {
                Some(v) => b.append_value(v),
                None => { dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat); append_null_or_default(&mut b, nl); }
            },
        }
    }
    Arc::new(b.finish())
}

pub(crate) fn build_float64_col(
    cells: &[BinlogCellValue<'_>], n: usize, ncols: usize, c_idx: usize, nl: bool, dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let mut b = Float64Builder::with_capacity(n);
    for r in 0..n {
        match if c_idx < ncols { &cells[r * ncols + c_idx] } else { &BinlogCellValue::Null } {
            BinlogCellValue::Null => { if !nl { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); } append_null_or_default(&mut b, nl); }
            BinlogCellValue::Float64(v) if v.is_finite() => b.append_value(*v),
            BinlogCellValue::Float32(v) if f64::from(*v).is_finite() => b.append_value(f64::from(*v)),
            BinlogCellValue::Int64(v) => b.append_value(*v as f64),
            BinlogCellValue::UInt64(v) => b.append_value(*v as f64),
            c => match c.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()).and_then(|s| s.trim().parse::<f64>().ok()).filter(|v| v.is_finite()) {
                Some(v) => b.append_value(v),
                None => { dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat); append_null_or_default(&mut b, nl); }
            },
        }
    }
    Arc::new(b.finish())
}

#[cfg(test)]
impl<'a> BinlogCellValue<'a> {
    pub(crate) fn to_legacy_text_bytes(&self) -> Option<Vec<u8>> {
        match self {
            Self::Null => None,
            Self::Int64(v) => Some(v.to_string().into_bytes()),
            Self::UInt64(v) => Some(v.to_string().into_bytes()),
            Self::Float32(v) => Some(v.to_string().into_bytes()),
            Self::Float64(v) => Some(v.to_string().into_bytes()),
            Self::Date32(days) => {
                let s = format_unix_ts_utc(i64::from(*days) * 86_400, 0);
                Some(s.as_bytes()[..10].to_vec())
            }
            Self::Time64Us(us) => {
                let sign = if *us < 0 { "-" } else { "" };
                let abs = us.unsigned_abs();
                let (secs, fus) = (abs / 1_000_000, abs % 1_000_000);
                Some(format!("{sign}{:02}:{:02}:{:02}.{fus:06}", secs / 3600, (secs % 3600) / 60, secs % 60).into_bytes())
            }
            Self::TimestampUs(us) => {
                let sec = us.div_euclid(1_000_000);
                let fus = us.rem_euclid(1_000_000);
                Some(format_unix_ts_utc(sec, fus).into_bytes())
            }
            Self::Decimal128 { val, scale } => {
                let sc = (*scale).max(0) as u32;
                let neg = *val < 0;
                let abs = val.unsigned_abs();
                let sign = if neg { "-" } else { "" };
                if sc == 0 {
                    Some(format!("{sign}{abs}").into_bytes())
                } else {
                    let div = 10u128.pow(sc);
                    Some(format!("{sign}{}.{:0width$}", abs / div, abs % div, width = sc as usize).into_bytes())
                }
            }
            Self::InvalidTemporal => Some(b"0000-00-00".to_vec()),
            Self::Bytes(b) => Some(b.to_vec()),
            Self::OwnedBytes(b) => Some(b.clone()),
        }
    }
}
