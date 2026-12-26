//! MySQL 5.6+/8.0 Binlog Row v2 Temporal2 (`TIMESTAMP2`, `DATETIME2`, `TIME2`) Binary Decoders
//! (`mysql::binlog_temporal`).

#![forbid(unsafe_code)]

use arrow_schema::{DataType, TimeUnit};

use super::binlog_cell::BinlogCellValue;
use super::types::days_from_civil_mysql;
use super::wire::MysqlError;

fn read_frac_us(buf: &[u8], off: &mut usize, fsp: u8) -> Result<i64, MysqlError> {
    if fsp > 6 {
        return Err(MysqlError::Protocol(format!("invalid MySQL temporal2 fsp {fsp} > 6")));
    }
    let n = usize::from(fsp).div_ceil(2);
    if n == 0 {
        return Ok(0);
    }
    if off.checked_add(n).is_none_or(|e| e > buf.len()) {
        return Err(MysqlError::Protocol("truncated temporal2 frac".into()));
    }
    let mut v = 0i64;
    for &b in &buf[*off..*off + n] {
        v = (v << 8) | i64::from(b);
    }
    *off += n;
    Ok(if fsp % 2 == 1 {
        (v / 10) * (10i64.pow(6 - u32::from(fsp)))
    } else {
        v * (10i64.pow(6 - u32::from(fsp)))
    })
}

fn decode_time2_parts(buf: &[u8], off: &mut usize, fsp: u8) -> Result<(bool, u64, u64, u64, u64), MysqlError> {
    if fsp > 6 {
        return Err(MysqlError::Protocol(format!("invalid TIME2 fsp {fsp}")));
    }
    let frac_bytes = usize::from(fsp).div_ceil(2);
    let total = 3 + frac_bytes;
    if off.checked_add(total).is_none_or(|e| e > buf.len()) {
        return Err(MysqlError::Protocol("truncated TIME2".into()));
    }
    let mut v48 = 0u64;
    for &b in &buf[*off..*off + total] {
        v48 = (v48 << 8) | u64::from(b);
    }
    *off += total;
    v48 <<= (6 - total) * 8;
    let neg = (v48 & 0x8000_0000_0000) == 0;
    let abs48 = if neg { 0x8000_0000_0000u64.wrapping_sub(v48) } else { v48 ^ 0x8000_0000_0000 };
    let (int_part, frac_raw) = (abs48 >> 24, abs48 & 0xFF_FFFF);
    let fus = if frac_bytes == 0 {
        0u64
    } else {
        let top = frac_raw >> ((3 - frac_bytes) * 8);
        if fsp % 2 == 1 {
            (top / 10) * 10u64.pow(6 - u32::from(fsp))
        } else {
            top * 10u64.pow(6 - u32::from(fsp))
        }
    };
    let (h, m, s) = ((int_part >> 12) & 0x3FF, (int_part >> 6) & 0x3F, int_part & 0x3F);
    Ok((neg && (int_part != 0 || fus != 0), h, m, s, fus))
}

pub(super) fn format_unix_ts_utc(mut sec: i64, us: i64) -> String {
    if us < 0 {
        sec -= 1;
    }
    let (days, sod) = (sec.div_euclid(86_400), sec.rem_euclid(86_400));
    let z = days + 719_468;
    let (era, doe) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let year = yoe + era * 400 + i64::from(m <= 2);
    let (hh, mm, ss) = (sod / 3600, (sod % 3600) / 60, sod % 60);
    if us == 0 {
        format!("{year:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
    } else {
        format!("{year:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{us:06}")
    }
}

/// Decodes MySQL 5.6+/8.0 binary temporal2 binlog cells:
/// - type `17` (`MYSQL_TYPE_TIMESTAMP2`): 4B BE Unix seconds + `fsp` frac (`0, 0` -> `InvalidTemporal`),
/// - type `18` (`MYSQL_TYPE_DATETIME2`): 5B BE civil bitfield + `fsp` frac,
/// - type `19` (`MYSQL_TYPE_TIME2`): 3B BE signed time bitfield + `fsp` frac.
pub(super) fn decode_temporal2_cell<'a>(
    buf: &'a [u8],
    off: &mut usize,
    col_type: u8,
    meta: u16,
    arrow_dt: Option<&DataType>,
) -> Result<BinlogCellValue<'a>, MysqlError> {
    match col_type {
        19 => {
            let (neg, h, m, s, fus) = decode_time2_parts(buf, off, (meta & 0xFF) as u8)?;
            if matches!(arrow_dt, Some(DataType::Time64(TimeUnit::Microsecond))) {
                if h <= 838 && m <= 59 && s <= 59 && fus < 1_000_000 {
                    let mag = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000 + fus as i64;
                    Ok(BinlogCellValue::Time64Us(if neg { -mag } else { mag }))
                } else {
                    Ok(BinlogCellValue::InvalidTemporal)
                }
            } else {
                let sign = if neg { "-" } else { "" };
                Ok(BinlogCellValue::OwnedBytes(
                    format!("{sign}{h:02}:{m:02}:{s:02}.{fus:06}").into_bytes(),
                ))
            }
        }
        18 => {
            if *off + 5 > buf.len() {
                return Err(MysqlError::Protocol("truncated DATETIME2".into()));
            }
            let mut v = 0u64;
            for &b in &buf[*off..*off + 5] {
                v = (v << 8) | u64::from(b);
            }
            *off += 5;
            v ^= 0x80_0000_0000;
            let fus = read_frac_us(buf, off, (meta & 0xFF) as u8)?;
            let ym = v >> 22;
            let (year, month) = (ym / 13, ym % 13);
            let (day, h, m, s) = ((v >> 17) & 31, (v >> 12) & 31, (v >> 6) & 63, v & 63);
            if matches!(arrow_dt, Some(DataType::Timestamp(TimeUnit::Microsecond, _))) {
                let ts_opt = days_from_civil_mysql(year as i64, month as u32, day as u32)
                    .filter(|_| h <= 23 && m <= 59 && s <= 59 && (0..1_000_000).contains(&fus))
                    .and_then(|days| {
                        let tod = (i128::from(h) * 3600 + i128::from(m) * 60 + i128::from(s)) * 1_000_000
                            + i128::from(fus);
                        i64::try_from(i128::from(days) * 86_400_000_000i128 + tod).ok()
                    });
                Ok(ts_opt.map_or(BinlogCellValue::InvalidTemporal, BinlogCellValue::TimestampUs))
            } else {
                Ok(BinlogCellValue::OwnedBytes(
                    format!("{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{s:02}.{fus:06}").into_bytes(),
                ))
            }
        }
        17 => {
            if *off + 4 > buf.len() {
                return Err(MysqlError::Protocol("truncated TIMESTAMP2".into()));
            }
            let sec = i64::from(u32::from_be_bytes([buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]]));
            *off += 4;
            let fsp = (meta & 0xFF) as u8;
            let fus = read_frac_us(buf, off, fsp)?;
            if sec == 0 && fus == 0 {
                if matches!(arrow_dt, Some(DataType::Timestamp(TimeUnit::Microsecond, _))) {
                    return Ok(BinlogCellValue::InvalidTemporal);
                }
                let zero = if fsp == 0 {
                    b"0000-00-00 00:00:00".to_vec()
                } else {
                    format!("0000-00-00 00:00:00.{:0width$}", 0, width = usize::from(fsp)).into_bytes()
                };
                return Ok(BinlogCellValue::OwnedBytes(zero));
            }
            if matches!(arrow_dt, Some(DataType::Timestamp(TimeUnit::Microsecond, _))) {
                if !(0..1_000_000).contains(&fus) {
                    return Ok(BinlogCellValue::InvalidTemporal);
                }
                Ok(BinlogCellValue::TimestampUs(sec * 1_000_000 + fus))
            } else {
                Ok(BinlogCellValue::OwnedBytes(format_unix_ts_utc(sec, fus).into_bytes()))
            }
        }
        other => Err(MysqlError::Protocol(format!("unexpected temporal2 col_type {other}"))),
    }
}
