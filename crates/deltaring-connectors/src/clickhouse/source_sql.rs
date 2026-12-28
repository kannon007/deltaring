//! ClickHouse SQL Predicate, TSV Boundary Guard & Arrow PK Literal Helpers (`clickhouse::source_sql`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use deltaring_connector::ConnectorError;

use crate::auth_crypto::hex_lower;
use crate::clickhouse::ddl::quote_ch_ident;

pub fn format_pk_cmp(pks: &[String], vals: &[String], op: &str) -> Result<String, ConnectorError> {
    if pks.is_empty() || pks.len() != vals.len() {
        return Err(ConnectorError::Protocol(format!(
            "ClickHouse PK predicate arity mismatch: {} cols vs {} values",
            pks.len(),
            vals.len()
        )));
    }
    if pks.len() == 1 {
        Ok(format!("{} {op} {}", quote_ch_ident(&pks[0])?, vals[0]))
    } else {
        let lhs = pks
            .iter()
            .map(|k| quote_ch_ident(k.as_str()))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        Ok(format!("({lhs}) {op} ({})", vals.join(", ")))
    }
}

fn escape_ch_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\0' => out.push_str("\\0"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Unescapes a single ClickHouse `TabSeparated` cell preserving arbitrary raw bytes (`0x80..=0xFF`, `\0`, etc.).
pub(crate) fn unescape_tsv_bytes(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0usize;
    while i < raw.len() {
        if raw[i] == b'\\' {
            if i + 1 < raw.len() {
                match raw[i + 1] {
                    b'0' => out.push(0x00),
                    b'b' => out.push(0x08),
                    b'f' => out.push(0x0C),
                    b't' => out.push(b'\t'),
                    b'n' => out.push(b'\n'),
                    b'r' => out.push(b'\r'),
                    b'\\' => out.push(b'\\'),
                    b'\'' => out.push(b'\''),
                    other => {
                        out.push(b'\\');
                        out.push(other);
                    }
                }
                i += 2;
            } else {
                out.push(b'\\');
                i += 1;
            }
        } else {
            out.push(raw[i]);
            i += 1;
        }
    }
    out
}

/// Parses ClickHouse `TabSeparated` wire bytes preserving SQL `NULL` (`\N`) as `None`
/// while distinguishing escaped literal `\\N` and raw binary bytes (`0x00`, `0x80..=0xFF`).
pub(crate) fn parse_tsv_nullable_bytes(raw: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    if raw.is_empty() {
        return Vec::new();
    }
    let trimmed = raw.strip_suffix(b"\n").unwrap_or(raw);
    trimmed
        .split(|&b| b == b'\n')
        .map(|line| {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            line.split(|&b| b == b'\t')
                .map(|cell| {
                    if cell == br"\N" {
                        None
                    } else {
                        Some(unescape_tsv_bytes(cell))
                    }
                })
                .collect()
        })
        .collect()
}

/// Formats raw unescaped ClickHouse TSV cell bytes as a SQL literal, encoding binary types
/// directly via `unhex(...)` without lossy UTF-8 replacement.
pub fn format_tsv_bytes_sql_literal(raw: &[u8], dt: &DataType) -> Result<String, ConnectorError> {
    if matches!(
        dt,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_)
    ) {
        return Ok(format!("unhex('{}')", hex_lower(raw)));
    }
    let text = std::str::from_utf8(raw).map_err(|_| {
        ConnectorError::Protocol(format!(
            "non-UTF8 ClickHouse TSV boundary for non-binary PK type {dt:?}"
        ))
    })?;
    format_tsv_sql_literal(text, dt)
}

fn is_valid_decimal_text(s: &str) -> bool {
    let rest = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    if rest.is_empty() {
        return false;
    }
    let mut saw_dot = false;
    let mut saw_digit = false;
    for b in rest.bytes() {
        if b.is_ascii_digit() {
            saw_digit = true;
        } else if b == b'.' && !saw_dot {
            saw_dot = true;
        } else {
            return false;
        }
    }
    saw_digit
}

/// Validates and renders a non-NULL unescaped ClickHouse `TabSeparated` boundary cell as a SQL literal.
/// Raw wire SQL `NULL` (`\N`) must already be isolated as `Option::None` prior to unescaping so
/// literal string PK values equal to `"\N"` are preserved while numeric/bool/decimal parsers still reject it.
pub fn format_tsv_sql_literal(raw: &str, dt: &DataType) -> Result<String, ConnectorError> {
    let trimmed = raw.trim();
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            trimmed.parse::<i64>().map(|v| v.to_string()).map_err(|_| {
                ConnectorError::Protocol(format!("invalid ClickHouse signed integer TSV literal '{trimmed}'"))
            })
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            trimmed.parse::<u64>().map(|v| v.to_string()).map_err(|_| {
                ConnectorError::Protocol(format!("invalid ClickHouse unsigned integer TSV literal '{trimmed}'"))
            })
        }
        DataType::Float32 => {
            let v: f32 = trimmed.parse().map_err(|_| {
                ConnectorError::Protocol(format!("invalid ClickHouse Float32 TSV literal '{trimmed}'"))
            })?;
            if !v.is_finite() {
                return Err(ConnectorError::Protocol(format!(
                    "non-finite ClickHouse Float32 PK boundary '{trimmed}' unsupported in keyset SQL"
                )));
            }
            Ok(v.to_string())
        }
        DataType::Float64 => {
            let v: f64 = trimmed.parse().map_err(|_| {
                ConnectorError::Protocol(format!("invalid ClickHouse Float64 TSV literal '{trimmed}'"))
            })?;
            if !v.is_finite() {
                return Err(ConnectorError::Protocol(format!(
                    "non-finite ClickHouse Float64 PK boundary '{trimmed}' unsupported in keyset SQL"
                )));
            }
            Ok(v.to_string())
        }
        DataType::Decimal128(_, scale) => {
            if !(0..=38).contains(scale) {
                return Err(ConnectorError::Protocol(format!(
                    "unsupported ClickHouse Decimal128 scale {scale} (expected 0..=38)"
                )));
            }
            if !is_valid_decimal_text(trimmed) {
                return Err(ConnectorError::Protocol(format!(
                    "invalid ClickHouse Decimal TSV literal '{trimmed}'"
                )));
            }
            Ok(format!("toDecimal128('{trimmed}', {scale})"))
        }
        DataType::Decimal256(_, scale) => {
            if !(0..=76).contains(scale) {
                return Err(ConnectorError::Protocol(format!(
                    "unsupported ClickHouse Decimal256 scale {scale} (expected 0..=76)"
                )));
            }
            if !is_valid_decimal_text(trimmed) {
                return Err(ConnectorError::Protocol(format!(
                    "invalid ClickHouse Decimal TSV literal '{trimmed}'"
                )));
            }
            Ok(format!("toDecimal256('{trimmed}', {scale})"))
        }
        DataType::Boolean => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "1" => Ok("true".into()),
            "false" | "0" => Ok("false".into()),
            _ => Err(ConnectorError::Protocol(format!(
                "invalid ClickHouse Bool TSV literal '{trimmed}'"
            ))),
        },
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => {
            Ok(format!("unhex('{}')", hex_lower(raw.as_bytes())))
        }
        _ => Ok(escape_ch_string(raw)),
    }
}

fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + i64::from(m <= 2), m, d)
}

fn format_date_sql(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("'{y:04}-{m:02}-{d:02}'")
}

fn format_timestamp_sql(val: i64, unit: TimeUnit) -> String {
    let (div, width) = match unit {
        TimeUnit::Second => (1i64, 0usize),
        TimeUnit::Millisecond => (1_000, 3),
        TimeUnit::Microsecond => (1_000_000, 6),
        TimeUnit::Nanosecond => (1_000_000_000, 9),
    };
    let secs = val.div_euclid(div);
    let frac = val.rem_euclid(div) as u64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let (y, mo, d) = civil_from_days(days);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let mut out = String::with_capacity(32);
    if width == 0 {
        let _ = write!(&mut out, "'{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}'");
    } else {
        let _ = write!(&mut out, "'{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{frac:0width$}'");
    }
    out
}

fn format_timestamp_tz_sql(val: i64, unit: TimeUnit, tz_opt: Option<&str>) -> String {
    let lit = format_timestamp_sql(val, unit);
    if !tz_opt.is_some_and(|t| !t.trim().is_empty()) {
        return lit;
    }
    match unit {
        TimeUnit::Second if (0..=i64::from(u32::MAX)).contains(&val) => {
            format!("toDateTime({lit}, 'UTC')")
        }
        TimeUnit::Second => format!("toDateTime64({lit}, 0, 'UTC')"),
        TimeUnit::Millisecond => format!("toDateTime64({lit}, 3, 'UTC')"),
        TimeUnit::Microsecond => format!("toDateTime64({lit}, 6, 'UTC')"),
        TimeUnit::Nanosecond => format!("toDateTime64({lit}, 9, 'UTC')"),
    }
}

fn format_time_sql(total_units: i64, div: u64, width: usize) -> String {
    let sign = if total_units < 0 { "-" } else { "" };
    let abs = total_units.unsigned_abs();
    let (secs, frac) = (abs / div, abs % div);
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    if width == 0 {
        format!("'{sign}{h:02}:{m:02}:{s:02}'")
    } else {
        format!("'{sign}{h:02}:{m:02}:{s:02}.{frac:0width$}'")
    }
}

fn format_decimal_digits_with_scale(signed_int_text: &str, scale: i8) -> String {
    let (neg, digits) = match signed_int_text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", signed_int_text),
    };
    if scale == 0 {
        format!("{neg}{digits}")
    } else if scale > 0 {
        let s = scale as usize;
        if digits.len() <= s {
            format!("{neg}0.{}{digits}", "0".repeat(s - digits.len()))
        } else {
            let split = digits.len() - s;
            format!("{neg}{}.{}", &digits[..split], &digits[split..])
        }
    } else {
        format!("{neg}{digits}{}", "0".repeat(scale.unsigned_abs() as usize))
    }
}

/// Renders an Arrow PK cell value as a valid ClickHouse SQL literal for point-lookup `IN (...)` predicates.
pub fn arrow_pk_cell_sql_literal(col: &dyn Array, row: usize) -> Result<String, ConnectorError> {
    if col.is_null(row) {
        return Ok("NULL".into());
    }
    Ok(match col.data_type() {
        DataType::Boolean => if col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { "true".into() } else { "false".into() },
        DataType::Int8 => col.as_any().downcast_ref::<Int8Array>().unwrap().value(row).to_string(),
        DataType::Int16 => col.as_any().downcast_ref::<Int16Array>().unwrap().value(row).to_string(),
        DataType::Int32 => col.as_any().downcast_ref::<Int32Array>().unwrap().value(row).to_string(),
        DataType::Int64 => col.as_any().downcast_ref::<Int64Array>().unwrap().value(row).to_string(),
        DataType::UInt8 => col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row).to_string(),
        DataType::UInt16 => col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row).to_string(),
        DataType::UInt32 => col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row).to_string(),
        DataType::UInt64 => col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row).to_string(),
        DataType::Float32 => {
            let v = col.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if !v.is_finite() {
                return Err(ConnectorError::InvalidInput(format!("non-finite Float32 ClickHouse PK value '{v}'")));
            }
            v.to_string()
        }
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if !v.is_finite() {
                return Err(ConnectorError::InvalidInput(format!("non-finite Float64 ClickHouse PK value '{v}'")));
            }
            v.to_string()
        }
        DataType::Decimal128(_, scale) => {
            if !(0..=38).contains(scale) {
                return Err(ConnectorError::InvalidInput(format!(
                    "unsupported ClickHouse Decimal128 scale {scale} (expected 0..=38)"
                )));
            }
            let v = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            let lit = format_decimal_digits_with_scale(&v.to_string(), *scale);
            format!("toDecimal128('{lit}', {scale})")
        }
        DataType::Decimal256(_, scale) => {
            if !(0..=76).contains(scale) {
                return Err(ConnectorError::InvalidInput(format!(
                    "unsupported ClickHouse Decimal256 scale {scale} (expected 0..=76)"
                )));
            }
            let v = col.as_any().downcast_ref::<Decimal256Array>().unwrap().value(row);
            let lit = format_decimal_digits_with_scale(&v.to_string(), *scale);
            format!("toDecimal256('{lit}', {scale})")
        }
        DataType::Date32 => format_date_sql(i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Date64 => format_timestamp_sql(col.as_any().downcast_ref::<Date64Array>().unwrap().value(row), TimeUnit::Millisecond),
        DataType::Timestamp(TimeUnit::Second, tz) => format_timestamp_tz_sql(col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row), TimeUnit::Second, tz.as_deref()),
        DataType::Timestamp(TimeUnit::Millisecond, tz) => format_timestamp_tz_sql(col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row), TimeUnit::Millisecond, tz.as_deref()),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => format_timestamp_tz_sql(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row), TimeUnit::Microsecond, tz.as_deref()),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => format_timestamp_tz_sql(col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row), TimeUnit::Nanosecond, tz.as_deref()),
        DataType::Time32(TimeUnit::Second) => format_time_sql(i64::from(col.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)), 1, 0),
        DataType::Time32(TimeUnit::Millisecond) => format_time_sql(i64::from(col.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)), 1_000, 3),
        DataType::Time64(TimeUnit::Microsecond) => format_time_sql(col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row), 1_000_000, 6),
        DataType::Time64(TimeUnit::Nanosecond) => format_time_sql(col.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row), 1_000_000_000, 9),
        DataType::Utf8 => escape_ch_string(col.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => escape_ch_string(col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::Utf8View => escape_ch_string(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Binary => format!("unhex('{}')", hex_lower(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => format!("unhex('{}')", hex_lower(col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        DataType::BinaryView => format!("unhex('{}')", hex_lower(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::FixedSizeBinary(_) => format!("unhex('{}')", hex_lower(col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))),
        other => return Err(ConnectorError::InvalidInput(format!("unsupported ClickHouse PK type {other:?}"))),
    })
}
