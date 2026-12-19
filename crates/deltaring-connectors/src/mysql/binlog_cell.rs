//! MySQL 8.0 Binlog Row v2 Binary Cell & Temporal2 Decoder (`mysql::binlog_cell`).

use std::sync::Arc;

use arrow_array::builder::{Float32Builder, Float64Builder, PrimitiveBuilder};
use arrow_array::types::ArrowPrimitiveType;
use arrow_array::ArrayRef;
use arrow_schema::DataType;
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};

use super::json_bin::{decode_mysql_json_binary, decode_newdecimal_str};
use super::wire::MysqlError;

fn read_frac_us(buf: &[u8], off: &mut usize, fsp: u8) -> Result<i64, MysqlError> {
    if fsp > 6 {
        return Err(MysqlError::Protocol(format!("invalid MySQL temporal2 fsp {fsp} > 6")));
    }
    let n = usize::from(fsp).div_ceil(2);
    if n == 0 { return Ok(0); }
    if *off + n > buf.len() { return Err(MysqlError::Protocol("truncated temporal2 frac".into())); }
    let mut v = 0i64;
    for &b in &buf[*off..*off + n] { v = (v << 8) | i64::from(b); }
    *off += n;
    Ok(if fsp % 2 == 1 { (v / 10) * (10i64.pow(6 - u32::from(fsp))) } else { v * (10i64.pow(6 - u32::from(fsp))) })
}

fn decode_time2_str(buf: &[u8], off: &mut usize, fsp: u8) -> Result<String, MysqlError> {
    if fsp > 6 {
        return Err(MysqlError::Protocol(format!("invalid TIME2 fsp {fsp}")));
    }
    let frac_bytes = usize::from(fsp).div_ceil(2);
    let total = 3 + frac_bytes;
    if *off + total > buf.len() {
        return Err(MysqlError::Protocol("truncated TIME2".into()));
    }
    let mut v48 = 0u64;
    for &b in &buf[*off..*off + total] {
        v48 = (v48 << 8) | u64::from(b);
    }
    *off += total;
    v48 <<= (6 - total) * 8;
    let neg = (v48 & 0x8000_0000_0000) == 0;
    let abs48 = if neg {
        0x8000_0000_0000u64.wrapping_sub(v48)
    } else {
        v48 ^ 0x8000_0000_0000
    };
    let int_part = abs48 >> 24;
    let frac_raw = abs48 & 0xFF_FFFF;
    let fus = if frac_bytes == 0 {
        0u64
    } else {
        let top = frac_raw >> ((3 - frac_bytes) * 8);
        if fsp % 2 == 1 { (top / 10) * 10u64.pow(6 - u32::from(fsp)) } else { top * 10u64.pow(6 - u32::from(fsp)) }
    };
    let (h, m, s) = ((int_part >> 12) & 0x3FF, (int_part >> 6) & 0x3F, int_part & 0x3F);
    let sign = if neg && (int_part != 0 || fus != 0) { "-" } else { "" };
    Ok(format!("{sign}{h:02}:{m:02}:{s:02}.{fus:06}"))
}

fn format_unix_ts_utc(mut sec: i64, us: i64) -> String {
    if us < 0 { sec -= 1; }
    let days = sec.div_euclid(86_400);
    let sod = sec.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let (hh, mm, ss) = (sod / 3600, (sod % 3600) / 60, sod % 60);
    if us == 0 {
        format!("{year:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
    } else {
        format!("{year:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{us:06}")
    }
}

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
    if *off + len > buf.len() { return Err(MysqlError::Protocol(format!("truncated {ctx} data"))); }
    let out = &buf[*off..*off + len];
    *off += len;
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
            Ok(BinlogCellValue::OwnedBytes(decode_newdecimal_str(buf, off, p, s)?.into_bytes()))
        }
        10 | 14 => {
            if *off + 3 > buf.len() { return Err(MysqlError::Protocol("truncated DATE".into())); }
            let v = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off += 3;
            let (day, month, year) = (v & 31, (v >> 5) & 15, v >> 9);
            Ok(BinlogCellValue::OwnedBytes(format!("{year:04}-{month:02}-{day:02}").into_bytes()))
        }
        19 => Ok(BinlogCellValue::OwnedBytes(decode_time2_str(buf, off, (meta & 0xFF) as u8)?.into_bytes())),
        18 => {
            if *off + 5 > buf.len() { return Err(MysqlError::Protocol("truncated DATETIME2".into())); }
            let mut v = 0u64;
            for &b in &buf[*off..*off + 5] { v = (v << 8) | u64::from(b); }
            *off += 5;
            v ^= 0x80_0000_0000;
            let fus = read_frac_us(buf, off, (meta & 0xFF) as u8)?;
            let ym = v >> 22;
            let (year, month) = (ym / 13, ym % 13);
            let (day, h, m, s) = ((v >> 17) & 31, (v >> 12) & 31, (v >> 6) & 63, v & 63);
            Ok(BinlogCellValue::OwnedBytes(
                format!("{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{s:02}.{fus:06}").into_bytes(),
            ))
        }
        17 => {
            if *off + 4 > buf.len() { return Err(MysqlError::Protocol("truncated TIMESTAMP2".into())); }
            let sec = i64::from(u32::from_be_bytes([buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]]));
            *off += 4;
            let fus = read_frac_us(buf, off, (meta & 0xFF) as u8)?;
            Ok(BinlogCellValue::OwnedBytes(format_unix_ts_utc(sec, fus).into_bytes()))
        }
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
            Self::Bytes(b) => Some(b.to_vec()),
            Self::OwnedBytes(b) => Some(b.clone()),
        }
    }
}
