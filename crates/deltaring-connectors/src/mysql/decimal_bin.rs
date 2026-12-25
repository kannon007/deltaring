//! MySQL Packed Binary `NEWDECIMAL` Decoders & Binlog Column Mapping Helpers (`mysql::decimal_bin`).

#![forbid(unsafe_code)]

use arrow_array::builder::PrimitiveBuilder;
use arrow_array::types::ArrowPrimitiveType;
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};

use super::binlog_cell::{append_null_or_default, format_unix_ts_utc, BinlogCellValue};
use super::types::days_from_civil_mysql;
use super::wire::MysqlError;

const DIG2BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

/// Direct zero-heap-allocation binary `NEWDECIMAL` -> `i128` decoder for Arrow `Decimal128`.
pub(crate) fn decode_newdecimal_i128(
    buf: &[u8],
    off: &mut usize,
    precision: usize,
    scale: usize,
) -> Result<Option<i128>, MysqlError> {
    if scale > precision || precision == 0 || precision > 38 {
        return Ok(None);
    }
    let intg = precision - scale;
    let (intg0, intg0x) = (intg / 9, intg % 9);
    let (frac0, frac0x) = (scale / 9, scale % 9);
    let bin_size = intg0 * 4 + DIG2BYTES[intg0x] + frac0 * 4 + DIG2BYTES[frac0x];
    if bin_size == 0 || bin_size > 32 || off.checked_add(bin_size).is_none_or(|e| e > buf.len()) {
        return Err(MysqlError::Protocol("truncated MySQL NEWDECIMAL".into()));
    }
    let mut raw = [0u8; 32];
    raw[..bin_size].copy_from_slice(&buf[*off..*off + bin_size]);
    *off += bin_size;
    let is_pos = (raw[0] & 0x80) != 0;
    raw[0] ^= 0x80;
    if !is_pos {
        for b in &mut raw[..bin_size] { *b ^= 0xFF; }
    }
    let read_be = |s: &[u8]| -> u32 { s.iter().fold(0u32, |v, &b| (v << 8) | u32::from(b)) };
    let (mut pos, mut mag) = (0usize, 0u128);
    if intg0x > 0 {
        let nb = DIG2BYTES[intg0x];
        let g = u128::from(read_be(&raw[pos..pos + nb]));
        if g >= 10u128.pow(intg0x as u32) { return Ok(None); }
        mag = g;
        pos += nb;
    }
    for _ in 0..intg0 {
        let g = u128::from(read_be(&raw[pos..pos + 4]));
        if g >= 1_000_000_000 { return Ok(None); }
        mag = match mag.checked_mul(1_000_000_000).and_then(|v| v.checked_add(g)) { Some(v) => v, None => return Ok(None) };
        pos += 4;
    }
    for _ in 0..frac0 {
        let g = u128::from(read_be(&raw[pos..pos + 4]));
        if g >= 1_000_000_000 { return Ok(None); }
        mag = match mag.checked_mul(1_000_000_000).and_then(|v| v.checked_add(g)) { Some(v) => v, None => return Ok(None) };
        pos += 4;
    }
    if frac0x > 0 {
        let nb = DIG2BYTES[frac0x];
        let pow = 10u128.pow(frac0x as u32);
        let g = u128::from(read_be(&raw[pos..pos + nb]));
        if g >= pow { return Ok(None); }
        mag = match mag.checked_mul(pow).and_then(|v| v.checked_add(g)) { Some(v) => v, None => return Ok(None) };
    }
    if mag >= 10u128.pow(precision as u32) { return Ok(None); }
    let Ok(signed) = i128::try_from(mag) else { return Ok(None); };
    Ok(Some(if !is_pos && signed != 0 { -signed } else { signed }))
}

pub(crate) fn decode_newdecimal_str(
    buf: &[u8],
    off: &mut usize,
    precision: usize,
    scale: usize,
) -> Result<String, MysqlError> {
    let intg = precision.saturating_sub(scale);
    let (intg0, intg0x) = (intg / 9, intg % 9);
    let (frac0, frac0x) = (scale / 9, scale % 9);
    let bin_size = intg0 * 4 + DIG2BYTES[intg0x] + frac0 * 4 + DIG2BYTES[frac0x];
    if bin_size == 0 || off.checked_add(bin_size).is_none_or(|e| e > buf.len()) {
        return Err(MysqlError::Protocol("truncated MySQL NEWDECIMAL".into()));
    }
    let mut raw = buf[*off..*off + bin_size].to_vec();
    *off += bin_size;
    let is_pos = (raw[0] & 0x80) != 0;
    raw[0] ^= 0x80;
    if !is_pos {
        for b in &mut raw { *b ^= 0xFF; }
    }
    let read_be = |s: &[u8]| -> u32 { s.iter().fold(0u32, |v, &b| (v << 8) | u32::from(b)) };
    let (mut pos, mut int_str) = (0usize, String::new());
    if intg0x > 0 {
        let nb = DIG2BYTES[intg0x];
        int_str.push_str(&read_be(&raw[pos..pos + nb]).to_string());
        pos += nb;
    }
    for _ in 0..intg0 {
        let grp = read_be(&raw[pos..pos + 4]);
        pos += 4;
        if int_str.is_empty() { int_str.push_str(&grp.to_string()); } else { int_str.push_str(&format!("{grp:09}")); }
    }
    let trimmed_int = int_str.trim_start_matches('0');
    let final_int = if trimmed_int.is_empty() { "0" } else { trimmed_int };
    let mut frac_str = String::new();
    for _ in 0..frac0 {
        let grp = read_be(&raw[pos..pos + 4]);
        pos += 4;
        frac_str.push_str(&format!("{grp:09}"));
    }
    if frac0x > 0 {
        let nb = DIG2BYTES[frac0x];
        let grp = read_be(&raw[pos..pos + nb]);
        frac_str.push_str(&format!("{grp:0width$}", width = frac0x));
    }
    let sign = if !is_pos && (final_int != "0" || frac_str.bytes().any(|b| b != b'0')) { "-" } else { "" };
    Ok(if scale == 0 { format!("{sign}{final_int}") } else { format!("{sign}{final_int}.{frac_str}") })
}

pub(crate) fn rescale_decimal128(val: i128, src_scale: i8, dst_prec: u8, dst_scale: i8) -> Option<i128> {
    if !(1..=38).contains(&dst_prec) || dst_scale < 0 || (dst_scale as u8) > dst_prec { return None; }
    let scaled = if src_scale == dst_scale {
        val
    } else if dst_scale > src_scale {
        let diff = (dst_scale - src_scale) as u32;
        val.checked_mul(10i128.checked_pow(diff)?)?
    } else {
        let diff = (src_scale - dst_scale) as u32;
        let div = 10i128.checked_pow(diff)?;
        if val % div != 0 { return None; }
        val / div
    };
    (scaled.unsigned_abs() < 10u128.pow(u32::from(dst_prec))).then_some(scaled)
}

pub(crate) fn decode_col_metadata(col_types: &[u8], meta: &[u8]) -> Vec<u16> {
    let mut out = Vec::with_capacity(col_types.len());
    let mut m = 0usize;
    for &ct in col_types {
        let val = match ct {
            4 | 5 | 17 | 18 | 19 | 245 | 252 | 255 => { let v = meta.get(m).copied().unwrap_or(0); m += 1; u16::from(v) }
            15 | 16 | 253 => {
                let (lo, hi) = (meta.get(m).copied().unwrap_or(0), meta.get(m + 1).copied().unwrap_or(0));
                m += 2;
                u16::from_le_bytes([lo, hi])
            }
            246 | 254 => {
                let (b0, b1) = (meta.get(m).copied().unwrap_or(0), meta.get(m + 1).copied().unwrap_or(0));
                m += 2;
                u16::from_be_bytes([b0, b1])
            }
            // Legacy temporal types 7 (TIMESTAMP), 11 (TIME), 12 (DATETIME) carry 0 metadata bytes.
            7 | 11 | 12 => 0,
            _ => 0,
        };
        out.push(val);
    }
    out
}

/// Decodes MySQL pre-5.6.4 legacy binary temporal binlog cells:
/// - type `7`  (`MYSQL_TYPE_TIMESTAMP`): 4B LE unsigned Unix seconds (`0` -> `InvalidTemporal`),
/// - type `11` (`MYSQL_TYPE_TIME`): 3B LE signed `HHMMSS` (`[-838:59:59, +838:59:59]`),
/// - type `12` (`MYSQL_TYPE_DATETIME`): 8B LE unsigned `YYYYMMDDHHMMSS` (`0` / invalid -> `InvalidTemporal`).
pub(crate) fn decode_legacy_temporal_cell<'a>(
    buf: &'a [u8],
    off: &mut usize,
    col_type: u8,
    arrow_dt: Option<&DataType>,
) -> Result<BinlogCellValue<'a>, MysqlError> {
    match col_type {
        7 => {
            if *off + 4 > buf.len() { return Err(MysqlError::Protocol("truncated legacy TIMESTAMP".into())); }
            let sec = u32::from_le_bytes([buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]]);
            *off += 4;
            if matches!(arrow_dt, Some(DataType::Timestamp(TimeUnit::Microsecond, _))) {
                Ok(if sec == 0 {
                    BinlogCellValue::InvalidTemporal
                } else {
                    BinlogCellValue::TimestampUs(i64::from(sec) * 1_000_000)
                })
            } else if sec == 0 {
                Ok(BinlogCellValue::OwnedBytes(b"0000-00-00 00:00:00".to_vec()))
            } else {
                Ok(BinlogCellValue::OwnedBytes(format_unix_ts_utc(i64::from(sec), 0).into_bytes()))
            }
        }
        11 => {
            if *off + 3 > buf.len() { return Err(MysqlError::Protocol("truncated legacy TIME".into())); }
            let u = u32::from(buf[*off]) | (u32::from(buf[*off + 1]) << 8) | (u32::from(buf[*off + 2]) << 16);
            *off += 3;
            let signed = if (u & 0x0080_0000) != 0 { (u | 0xFF00_0000) as i32 } else { u as i32 };
            let neg = signed < 0;
            let abs = signed.unsigned_abs();
            let (h, m, s) = (abs / 10_000, (abs / 100) % 100, abs % 100);
            if matches!(arrow_dt, Some(DataType::Time64(TimeUnit::Microsecond))) {
                if h <= 838 && m <= 59 && s <= 59 {
                    let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(s)) * 1_000_000;
                    Ok(BinlogCellValue::Time64Us(if neg { -mag } else { mag }))
                } else {
                    Ok(BinlogCellValue::InvalidTemporal)
                }
            } else {
                let sign = if neg { "-" } else { "" };
                Ok(BinlogCellValue::OwnedBytes(format!("{sign}{h:02}:{m:02}:{s:02}").into_bytes()))
            }
        }
        12 => {
            if *off + 8 > buf.len() { return Err(MysqlError::Protocol("truncated legacy DATETIME".into())); }
            let mut raw = [0u8; 8];
            raw.copy_from_slice(&buf[*off..*off + 8]);
            *off += 8;
            let val = u64::from_le_bytes(raw);
            let (dpart, tpart) = (val / 1_000_000, val % 1_000_000);
            let (year, month, day) = (dpart / 10_000, (dpart / 100) % 100, dpart % 100);
            let (h, m, s) = (tpart / 10_000, (tpart / 100) % 100, tpart % 100);
            if matches!(arrow_dt, Some(DataType::Timestamp(TimeUnit::Microsecond, _))) {
                let ts_opt = (year <= 9999 && h <= 23 && m <= 59 && s <= 59)
                    .then(|| days_from_civil_mysql(year as i64, month as u32, day as u32))
                    .flatten()
                    .and_then(|days| {
                        let tod = (i128::from(h) * 3600 + i128::from(m) * 60 + i128::from(s)) * 1_000_000;
                        i64::try_from(i128::from(days) * 86_400_000_000i128 + tod).ok()
                    });
                Ok(ts_opt.map_or(BinlogCellValue::InvalidTemporal, BinlogCellValue::TimestampUs))
            } else {
                Ok(BinlogCellValue::OwnedBytes(
                    format!("{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{s:02}").into_bytes(),
                ))
            }
        }
        other => Err(MysqlError::Protocol(format!("unexpected legacy temporal col_type {other}"))),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_mapped_col<T>(
    cells: &[BinlogCellValue<'_>], n: usize, ncols: usize, c_idx: usize, nl: bool,
    dlq: &mut LazyDlqBuilder,
    native_fn: impl Fn(&BinlogCellValue<'_>) -> Option<Option<T::Native>>,
    map_fn: impl Fn(&str) -> Option<T::Native>,
) -> PrimitiveBuilder<T>
where
    T: ArrowPrimitiveType,
    T::Native: Default,
{
    let mut b = PrimitiveBuilder::<T>::with_capacity(n);
    for r in 0..n {
        let cell = if c_idx < ncols { &cells[r * ncols + c_idx] } else { &BinlogCellValue::Null };
        if matches!(cell, BinlogCellValue::Null) {
            if !nl { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); }
            append_null_or_default(&mut b, nl);
            continue;
        }
        let parsed = match native_fn(cell) {
            Some(opt) => opt,
            None => cell.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()).and_then(&map_fn),
        };
        match parsed {
            Some(v) => b.append_value(v),
            None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); append_null_or_default(&mut b, nl); }
        }
    }
    b
}
