//! MySQL SQL Literal & UTC Temporal Cell Formatting Helpers (`mysql::sink_cell`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, TimeUnit};

use super::wire::MysqlError;

pub(crate) fn validate_mysql_txn_label(label: &str) -> Result<&str, MysqlError> {
    if label.is_empty()
        || label.len() > 64
        || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
    {
        return Err(MysqlError::Protocol(format!("unsafe MySQL XA/ledger label '{label}'")));
    }
    Ok(label)
}

fn append_civil_ymd(out: &mut String, days: i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let _ = write!(out, "{year:04}-{m:02}-{d:02}");
}

fn append_utc_datetime_us(out: &mut String, total_us: i128) {
    let sec = total_us.div_euclid(1_000_000) as i64;
    let fus = total_us.rem_euclid(1_000_000) as u32;
    let days = sec.div_euclid(86_400);
    let sod = sec.rem_euclid(86_400);
    let (h, m, s) = (sod / 3600, (sod % 3600) / 60, sod % 60);
    out.push('\'');
    append_civil_ymd(out, days);
    if fus == 0 {
        let _ = write!(out, " {h:02}:{m:02}:{s:02}'");
    } else {
        let _ = write!(out, " {h:02}:{m:02}:{s:02}.{fus:06}'");
    }
}

fn append_hex_literal(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len() * 2 + 3);
    out.push_str("X'");
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out.push('\'');
}

pub(super) fn append_escaped_mysql_str_mode(
    out: &mut String,
    s: &str,
    replace_t: bool,
    no_backslash_escapes: bool,
) {
    if no_backslash_escapes {
        if s.bytes().any(|b| matches!(b, b'\\' | b'\0' | b'\r' | b'\n' | 0x1a)) {
            out.push_str("_utf8mb4 ");
            if replace_t {
                append_hex_literal(out, s.replace('T', " ").as_bytes());
            } else {
                append_hex_literal(out, s.as_bytes());
            }
            return;
        }
        out.reserve(s.len() + 2);
        out.push('\'');
        for ch in s.chars() {
            match ch {
                'T' if replace_t => out.push(' '),
                '\'' => out.push_str("''"),
                c => out.push(c),
            }
        }
        out.push('\'');
        return;
    }
    out.reserve(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            'T' if replace_t => out.push(' '),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            c => out.push(c),
        }
    }
    out.push('\'');
}

pub(crate) fn is_valid_mysql_decimal_literal(s: &str) -> bool {
    let body = s.strip_prefix('-').unwrap_or(s);
    match body.split_once('.') {
        Some((int_part, frac_part)) => {
            !int_part.is_empty()
                && !frac_part.is_empty()
                && int_part.bytes().all(|b| b.is_ascii_digit())
                && frac_part.bytes().all(|b| b.is_ascii_digit())
        }
        None => !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()),
    }
}

#[cfg(test)]
pub(crate) fn append_mysql_cell(
    out: &mut String,
    array: &dyn Array,
    fmt_opt: Option<&ArrayFormatter<'_>>,
    row: usize,
    scratch: &mut String,
) -> Result<(), MysqlError> {
    append_mysql_cell_mode(out, array, fmt_opt, row, scratch, false)
}

pub(crate) fn append_mysql_decimal_var_cell_mode(
    out: &mut String,
    array: &dyn Array,
    fmt_opt: Option<&ArrayFormatter<'_>>,
    row: usize,
    scratch: &mut String,
    no_backslash_escapes: bool,
) -> Result<(), MysqlError> {
    if array.is_null(row) {
        out.push_str("NULL");
        return Ok(());
    }
    let raw_opt = match array.data_type() {
        DataType::Utf8 => Some(array.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => Some(array.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::Utf8View => Some(array.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        _ => None,
    };
    if let Some(raw) = raw_opt {
        let trimmed = raw.trim();
        if !is_valid_mysql_decimal_literal(trimmed) {
            return Err(MysqlError::Protocol(format!("invalid MySQL DECIMAL literal '{raw}'")));
        }
        out.push_str(trimmed);
        Ok(())
    } else {
        append_mysql_cell_mode(out, array, fmt_opt, row, scratch, no_backslash_escapes)
    }
}

pub(crate) fn append_mysql_cell_mode(
    out: &mut String,
    array: &dyn Array,
    fmt_opt: Option<&ArrayFormatter<'_>>,
    row: usize,
    scratch: &mut String,
    no_backslash_escapes: bool,
) -> Result<(), MysqlError> {
    if array.is_null(row) {
        out.push_str("NULL");
        return Ok(());
    }
    use DataType as D;
    match array.data_type() {
        D::Boolean => out.push(if array.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { '1' } else { '0' }),
        D::Int8 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int8Array>().unwrap().value(row)); }
        D::Int16 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int16Array>().unwrap().value(row)); }
        D::Int32 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int32Array>().unwrap().value(row)); }
        D::Int64 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int64Array>().unwrap().value(row)); }
        D::UInt8 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)); }
        D::UInt16 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)); }
        D::UInt32 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)); }
        D::UInt64 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)); }
        D::Float32 => {
            let v = array.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL FLOAT rejects NaN/Inf".into())); }
            let _ = write!(out, "{v}");
        }
        D::Float64 => {
            let v = array.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL DOUBLE rejects NaN/Inf".into())); }
            let _ = write!(out, "{v}");
        }
        D::Date32 => {
            let days = i64::from(array.as_any().downcast_ref::<Date32Array>().unwrap().value(row));
            out.push('\'');
            append_civil_ymd(out, days);
            out.push('\'');
        }
        D::Date64 => {
            let ms = i128::from(array.as_any().downcast_ref::<Date64Array>().unwrap().value(row));
            append_utc_datetime_us(out, ms * 1_000);
        }
        D::Timestamp(TimeUnit::Second, _) => {
            let v = i128::from(array.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row));
            append_utc_datetime_us(out, v * 1_000_000);
        }
        D::Timestamp(TimeUnit::Millisecond, _) => {
            let v = i128::from(array.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row));
            append_utc_datetime_us(out, v * 1_000);
        }
        D::Timestamp(TimeUnit::Microsecond, _) => {
            let v = i128::from(array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row));
            append_utc_datetime_us(out, v);
        }
        D::Timestamp(TimeUnit::Nanosecond, _) => {
            let v = i128::from(array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row));
            append_utc_datetime_us(out, v.div_euclid(1_000));
        }
        D::Time64(TimeUnit::Microsecond) => {
            let us = array.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row);
            let sign = if us < 0 { "-" } else { "" };
            let abs = us.unsigned_abs();
            let (secs, fus) = (abs / 1_000_000, abs % 1_000_000);
            let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
            let _ = write!(out, "'{sign}{h:02}:{m:02}:{s:02}.{fus:06}'");
        }
        D::Utf8 => append_escaped_mysql_str_mode(out, array.as_any().downcast_ref::<StringArray>().unwrap().value(row), false, no_backslash_escapes),
        D::LargeUtf8 => append_escaped_mysql_str_mode(out, array.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row), false, no_backslash_escapes),
        D::Utf8View => append_escaped_mysql_str_mode(out, array.as_any().downcast_ref::<StringViewArray>().unwrap().value(row), false, no_backslash_escapes),
        D::Binary => append_hex_literal(out, array.as_any().downcast_ref::<BinaryArray>().unwrap().value(row)),
        D::LargeBinary => append_hex_literal(out, array.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row)),
        D::BinaryView => append_hex_literal(out, array.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row)),
        D::FixedSizeBinary(_) => append_hex_literal(out, array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row)),
        D::Decimal128(_, s) | D::Decimal256(_, s) => {
            let formatter = fmt_opt.ok_or_else(|| MysqlError::Protocol("missing Arrow formatter".into()))?;
            scratch.clear();
            formatter.value(row).write(scratch).map_err(|e| MysqlError::Protocol(e.to_string()))?;
            if !is_valid_mysql_decimal_literal(scratch) {
                return Err(MysqlError::Protocol(format!("invalid MySQL DECIMAL literal '{scratch}'")));
            }
            if *s > 30 {
                out.push('\'');
                out.push_str(scratch);
                out.push('\'');
            } else {
                out.push_str(scratch);
            }
        }
        dt => {
            let formatter = fmt_opt.ok_or_else(|| MysqlError::Protocol("missing Arrow formatter".into()))?;
            scratch.clear();
            formatter.value(row).write(scratch).map_err(|e| MysqlError::Protocol(e.to_string()))?;
            if matches!(dt, D::Timestamp(_, _) | D::Date64) {
                append_escaped_mysql_str_mode(out, scratch.trim_end_matches('Z'), true, no_backslash_escapes);
            } else {
                append_escaped_mysql_str_mode(out, scratch, false, no_backslash_escapes);
            }
        }
    }
    Ok(())
}

pub(crate) fn build_formatters(batch: &RecordBatch) -> Result<Vec<Option<ArrayFormatter<'_>>>, MysqlError> {
    let opts = FormatOptions::default();
    let mut out = Vec::with_capacity(batch.num_columns());
    for (col, f) in batch.columns().iter().zip(batch.schema().fields().iter()) {
        use DataType as D;
        let needs = !matches!(
            f.data_type(),
            D::Boolean | D::Int8 | D::Int16 | D::Int32 | D::Int64
                | D::UInt8 | D::UInt16 | D::UInt32 | D::UInt64
                | D::Float32 | D::Float64 | D::Date32 | D::Date64 | D::Timestamp(_, _)
                | D::Time64(TimeUnit::Microsecond)
                | D::Utf8 | D::LargeUtf8 | D::Utf8View
                | D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_)
        );
        out.push(if needs {
            Some(ArrayFormatter::try_new(col.as_ref(), &opts).map_err(|e| MysqlError::Protocol(e.to_string()))?)
        } else {
            None
        });
    }
    Ok(out)
}
