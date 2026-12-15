//! Complete PostgreSQL -> Arrow type mapping and pure Safe Rust zero-dependency codecs.
//!
//! Tier-1 exact Arrow types cover `BOOL`, `INT2`, `INT4`, `INT8`/`OID`, `FLOAT4`, `FLOAT8`,
//! bounded `NUMERIC(p, s)` (`1 <= p <= 38, 0 <= s <= p`, using PostgreSQL 15/16's 11-bit
//! signed scale `atttypmod` layout), `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, and `BYTEA`.
//! All remaining PostgreSQL built-in, geometric, network, range, array, and user-defined
//! (`ENUM`/`DOMAIN`/`COMPOSITE`) OIDs map losslessly to `Utf8View` with `deltaring:pg_oid` metadata.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_connector::{LogicalType, LOGICAL_TYPE_META_KEY};

use crate::pg_wal::wire::PgWalError;

/// Arrow `Field` metadata key preserving the original PostgreSQL type OID for OID 26 and
/// Tier-2 `Utf8View` fallback columns.
pub const PG_OID_META_KEY: &str = "deltaring:pg_oid";

/// Microseconds in one 24-hour calendar day (`00:00:00..=23:59:59.999999`).
pub const US_PER_DAY: i64 = 86_400_000_000;

/// Days between Unix epoch (`1970-01-01`) and PostgreSQL epoch (`2000-01-01`).
pub const PG_DATE_UNIX_OFFSET_DAYS: i32 = 10_957;

/// Decodes PostgreSQL 15/16 `NUMERIC` `atttypmod` into `(precision, scale)` iff representable
/// in Arrow `Decimal128(p, s)` (`1 <= p <= 38`, `0 <= s <= p`).
///
/// PostgreSQL 15+ (`src/backend/utils/adt/numeric.c`) packs scale as an 11-bit two's-complement
/// signed integer (`scale & 0x7ff`), sign-extended via `((raw & 0x7ff) ^ 1024) - 1024`.
#[inline]
pub fn decode_numeric_typmod(atttypmod: i32) -> Option<(u8, i8)> {
    if atttypmod < 4 { return None; }
    let raw = atttypmod - 4;
    let p = (raw >> 16) & 0xFFFF;
    let s = ((raw & 0x7ff) ^ 1024) - 1024;
    ((1..=38).contains(&p) && s >= 0 && s <= p).then_some((p as u8, s as i8))
}

/// Maps any PostgreSQL `(type_oid, atttypmod)` pair to a canonical DeltaRing Arrow [`DataType`].
pub fn pg_col_to_arrow_type(type_oid: u32, atttypmod: i32) -> DataType {
    match type_oid {
        16 => DataType::Boolean,
        21 => DataType::Int16,
        23 => DataType::Int32,
        20 | 26 => DataType::Int64,
        700 => DataType::Float32,
        701 => DataType::Float64,
        1700 => decode_numeric_typmod(atttypmod)
            .map_or(DataType::Utf8View, |(p, s)| DataType::Decimal128(p, s)),
        1082 => DataType::Date32,
        1083 => DataType::Time64(TimeUnit::Microsecond),
        1114 => DataType::Timestamp(TimeUnit::Microsecond, None),
        1184 => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        17 => DataType::BinaryView,
        _ => DataType::Utf8View,
    }
}

/// Builds an Arrow [`Field`] for a PostgreSQL column, attaching `"deltaring:pg_oid"` metadata
/// on `OID` (26) and Tier-2 `Utf8View` fallback types, plus neutral `"deltaring:logical_type"`
/// annotations (`varchar(n)`, `char(n)`, `decimal_var`, `uuid`, `json`, `time_tz`, `inet`, `geometry`, `xml`).
pub fn pg_col_to_arrow_field(name: &str, type_oid: u32, atttypmod: i32, nullable: bool) -> Field {
    let dt = pg_col_to_arrow_type(type_oid, atttypmod);
    let attach_oid = match type_oid {
        16 | 17 | 20 | 21 | 23 | 25 | 700 | 701 | 1043 | 1082 | 1083 | 1114 | 1184 => false,
        1700 => !matches!(dt, DataType::Decimal128(_, _)),
        _ => true,
    };
    let logical = match type_oid {
        1043 if atttypmod > 4 => Some(LogicalType::Varchar((atttypmod - 4) as u32)),
        1042 if atttypmod > 4 => Some(LogicalType::Char((atttypmod - 4) as u32)),
        1700 if !matches!(dt, DataType::Decimal128(_, _)) => Some(LogicalType::DecimalVar),
        2950 => Some(LogicalType::Uuid),
        114 | 3802 => Some(LogicalType::Json),
        1266 => Some(LogicalType::TimeTz),
        869 | 650 => Some(LogicalType::Inet),
        142 => Some(LogicalType::Xml),
        600..=604 | 628 | 718 => Some(LogicalType::Geometry),
        _ => None,
    };
    let field = Field::new(name, dt, nullable);
    if !attach_oid && logical.is_none() {
        return field;
    }
    let mut meta = HashMap::new();
    if attach_oid {
        meta.insert(PG_OID_META_KEY.to_string(), type_oid.to_string());
    }
    if let Some(lt) = logical {
        meta.insert(LOGICAL_TYPE_META_KEY.to_string(), lt.to_meta_value());
    }
    field.with_metadata(meta)
}

/// Backwards-compatible OID-only mapping (equivalent to `pg_col_to_arrow_type(type_oid, -1)`).
pub fn pg_oid_to_arrow_type(type_oid: u32) -> Result<DataType, PgWalError> {
    Ok(pg_col_to_arrow_type(type_oid, -1))
}

#[inline]
const fn is_leap_year(year: i64) -> bool { (year % 4 == 0) && (year % 100 != 0 || year % 400 == 0) }

/// Converts a proleptic Gregorian astronomical civil date (`year = 0` is `1 BC`) into
/// signed days since `1970-01-01` using Howard Hinnant's exact civil-to-days algorithm.
pub fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i32> {
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap_year(year) { 29 } else { 28 },
        _ => return None,
    };
    if day < 1 || day > max_day { return None; }
    let y = if month <= 2 { year.checked_sub(1)? } else { year };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let (m, d) = (i64::from(month), i64::from(day));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era.checked_mul(146_097)?.checked_add(doe)?.checked_sub(719_468)?;
    i32::try_from(days).ok()
}

fn strip_bc_suffix(s: &str) -> (&str, bool) {
    s.strip_suffix(" BC").or_else(|| s.strip_suffix(" bc")).map_or((s, false), |r| (r, true))
}

fn parse_two_digit_u32(s: &str) -> Option<u32> {
    if s.len() != 2 || !s.bytes().all(|b| b.is_ascii_digit()) { return None; }
    let b = s.as_bytes();
    Some(u32::from(b[0] - b'0') * 10 + u32::from(b[1] - b'0'))
}

fn parse_pg_date_parts(date_str: &str, is_bc: bool) -> Option<i32> {
    let mut parts = date_str.split('-');
    let (year_s, month_s, day_s) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || year_s.is_empty() || !year_s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let raw_year = i64::try_from(year_s.parse::<u64>().ok()?).ok()?;
    if raw_year <= 0 { return None; }
    let year = if is_bc { 1i64.checked_sub(raw_year)? } else { raw_year };
    days_from_civil(year, parse_two_digit_u32(month_s)?, parse_two_digit_u32(day_s)?)
}

/// Parses a PostgreSQL ISO `DATE` text literal (`YYYY-MM-DD[ BC]`, including 5+ digit years)
/// into Arrow `Date32` days since `1970-01-01`. Rejects `infinity`/`-infinity` and invalid dates.
pub fn parse_pg_date(s: &str) -> Option<i32> {
    let (core, is_bc) = strip_bc_suffix(s.trim());
    parse_pg_date_parts(core, is_bc)
}

/// Parses a PostgreSQL `TIME` text literal (`HH:MM:SS[.ffffff]`) into microseconds since midnight.
///
/// Strictly enforces `0 <= us < 86_400_000_000`, rejecting PostgreSQL `'24:00:00'` to maintain
/// Arrow / Apache Iceberg v2 / PyArrow / PyIceberg invariants.
pub fn parse_pg_time_us(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    let (hms, frac_opt) = trimmed.split_once('.').map_or((trimmed, None), |(l, r)| (l, Some(r)));
    let mut parts = hms.split(':');
    let (h, m, sec) = (
        parse_two_digit_u32(parts.next()?)?,
        parse_two_digit_u32(parts.next()?)?,
        parse_two_digit_u32(parts.next()?)?,
    );
    if parts.next().is_some() || h > 23 || m > 59 || sec > 59 { return None; }
    let frac_us = match frac_opt {
        None => 0i64,
        Some(f) => {
            if f.is_empty() || f.len() > 6 || !f.bytes().all(|b| b.is_ascii_digit()) { return None; }
            let mut val = 0i64;
            for &b in f.as_bytes() { val = val * 10 + i64::from(b - b'0'); }
            for _ in f.len()..6 { val *= 10; }
            val
        }
    };
    let us = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(sec)) * 1_000_000 + frac_us;
    (0..US_PER_DAY).contains(&us).then_some(us)
}

#[inline]
fn split_date_time(s: &str) -> Option<(&str, &str)> { s.split_once(' ').or_else(|| s.split_once('T')) }

/// Parses a PostgreSQL ISO `TIMESTAMP WITHOUT TIME ZONE` text literal (`YYYY-MM-DD HH:MM:SS[.ffffff][ BC]`)
/// into Arrow `Timestamp(Microsecond, None)`. Rejects `infinity`/`-infinity` and timezone suffixes.
pub fn parse_pg_timestamp_us(s: &str) -> Option<i64> {
    let (core, is_bc) = strip_bc_suffix(s.trim());
    let (date_part, time_part) = split_date_time(core)?;
    let days = parse_pg_date_parts(date_part, is_bc)?;
    let time_us = parse_pg_time_us(time_part)?;
    i64::try_from(i128::from(days) * i128::from(US_PER_DAY) + i128::from(time_us)).ok()
}

fn parse_tz_suffix(time_and_tz: &str) -> Option<(&str, i64)> {
    if let Some(t) = time_and_tz.strip_suffix('Z').or_else(|| time_and_tz.strip_suffix('z')) {
        return Some((t, 0));
    }
    let idx = time_and_tz.rfind(['+', '-'])?;
    let sign = if time_and_tz.as_bytes()[idx] == b'+' { 1i64 } else { -1i64 };
    let (time_part, tz_body) = (&time_and_tz[..idx], &time_and_tz[idx + 1..]);
    let (h, m, s) = if tz_body.contains(':') {
        let mut parts = tz_body.split(':');
        let (hh, mm) = (parse_two_digit_u32(parts.next()?)?, parse_two_digit_u32(parts.next()?)?);
        let ss = match parts.next() {
            Some(sec_s) if parts.next().is_none() => parse_two_digit_u32(sec_s)?,
            Some(_) => return None,
            None => 0,
        };
        (hh, mm, ss)
    } else if tz_body.len() == 2 {
        (parse_two_digit_u32(tz_body)?, 0, 0)
    } else if tz_body.len() == 4 {
        (parse_two_digit_u32(&tz_body[..2])?, parse_two_digit_u32(&tz_body[2..])?, 0)
    } else {
        return None;
    };
    if h > 23 || m > 59 || s > 59 { return None; }
    Some((time_part, sign * (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(s))))
}

/// Parses a PostgreSQL ISO `TIMESTAMPTZ` text literal (`YYYY-MM-DD HH:MM:SS[.ffffff](Z|±HH[:MM[:SS]])[ BC]`)
/// into UTC microseconds (`Timestamp(Microsecond, Some("UTC"))`). Rejects missing TZ or `±infinity`.
pub fn parse_pg_timestamptz_us(s: &str) -> Option<i64> {
    let (core, is_bc) = strip_bc_suffix(s.trim());
    let (date_part, time_and_tz) = split_date_time(core)?;
    let (time_part, offset_secs) = parse_tz_suffix(time_and_tz)?;
    let days = parse_pg_date_parts(date_part, is_bc)?;
    let time_us = parse_pg_time_us(time_part)?;
    let utc_us = i128::from(days) * i128::from(US_PER_DAY) + i128::from(time_us)
        - i128::from(offset_secs) * 1_000_000;
    i64::try_from(utc_us).ok()
}

/// Parses a PostgreSQL `NUMERIC(p, s)` text literal into an unscaled `Decimal128` `i128`.
///
/// Rejects `NaN`, `Infinity`, `-Infinity`, non-zero digits beyond `scale`, and values whose
/// magnitude exceeds `10^precision - 1`. Uses unsigned `u128` accumulation to prevent `i128::MIN`
/// overflow edge cases.
pub fn parse_pg_decimal128(s: &str, precision: u8, scale: i8) -> Option<i128> {
    if !(1..=38).contains(&precision) || scale < 0 || (scale as u8) > precision { return None; }
    let trimmed = s.trim();
    let &first = trimmed.as_bytes().first()?;
    let (neg, unsigned) = match first {
        b'-' => (true, &trimmed[1..]),
        b'+' => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) if !f.contains('.') && (!i.is_empty() || !f.is_empty()) => (i, f),
        Some(_) => return None,
        None if !unsigned.is_empty() => (unsigned, ""),
        None => return None,
    };
    if !int_part.bytes().all(|b| b.is_ascii_digit()) || !frac_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut mag = 0u128;
    for &b in int_part.as_bytes() {
        mag = mag.checked_mul(10)?.checked_add(u128::from(b - b'0'))?;
    }
    let scale_len = scale as usize;
    let frac_bytes = frac_part.as_bytes();
    for (idx, &b) in frac_bytes.iter().enumerate() {
        if idx < scale_len {
            mag = mag.checked_mul(10)?.checked_add(u128::from(b - b'0'))?;
        } else if b != b'0' {
            return None;
        }
    }
    for _ in frac_bytes.len()..scale_len { mag = mag.checked_mul(10)?; }
    if mag > 10u128.pow(u32::from(precision)) - 1 { return None; }
    if mag == 0 { return Some(0); }
    let signed = i128::try_from(mag).ok()?;
    if neg { signed.checked_neg() } else { Some(signed) }
}

/// Decodes PostgreSQL text-format `BYTEA` (`\x...` hex or legacy escape `\\` / `\ooo` octal).
pub fn parse_pg_bytea(raw: &[u8]) -> Option<Vec<u8>> {
    if let Some(hex) = raw.strip_prefix(b"\\x") {
        if !hex.len().is_multiple_of(2) { return None; }
        let mut out = Vec::with_capacity(hex.len() / 2);
        for pair in hex.as_chunks::<2>().0 {
            out.push((hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?);
        }
        return Some(out);
    }
    let (mut out, mut i) = (Vec::with_capacity(raw.len()), 0usize);
    while i < raw.len() {
        if raw[i] != b'\\' { out.push(raw[i]); i += 1; continue; }
        if i + 1 >= raw.len() { return None; }
        if raw[i + 1] == b'\\' { out.push(b'\\'); i += 2; continue; }
        if i + 3 >= raw.len() { return None; }
        let (d0, d1, d2) = (raw[i + 1], raw[i + 2], raw[i + 3]);
        if !(b'0'..=b'3').contains(&d0) || !(b'0'..=b'7').contains(&d1) || !(b'0'..=b'7').contains(&d2) {
            return None;
        }
        out.push(((d0 - b'0') << 6) | ((d1 - b'0') << 3) | (d2 - b'0'));
        i += 4;
    }
    Some(out)
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack_pg15_numeric_typmod(precision: i32, scale: i32) -> i32 {
        (((precision & 0xFFFF) << 16) | (scale & 0x7ff)) + 4
    }

    #[test]
    fn numeric_typmod_pg15_positive_negative_and_out_of_range() {
        assert_eq!(decode_numeric_typmod(-1), None);
        assert_eq!(decode_numeric_typmod(i32::MIN), None);
        assert_eq!(decode_numeric_typmod(0), None);
        assert_eq!(decode_numeric_typmod(3), None);

        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(10, 2)), Some((10, 2)));
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(38, 0)), Some((38, 0)));
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(38, 38)), Some((38, 38)));

        // PG 15/16 negative scales (11-bit signed) and scale > precision MUST fall back to Utf8View
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(5, -2)), None);
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(10, -1000)), None);
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(2, 5)), None);
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(39, 2)), None);
        assert_eq!(decode_numeric_typmod(pack_pg15_numeric_typmod(0, 0)), None);

        assert_eq!(
            pg_col_to_arrow_type(1700, pack_pg15_numeric_typmod(12, 4)),
            DataType::Decimal128(12, 4)
        );
        assert_eq!(pg_col_to_arrow_type(1700, -1), DataType::Utf8View);
        assert_eq!(pg_col_to_arrow_type(1700, pack_pg15_numeric_typmod(5, -2)), DataType::Utf8View);
    }

    #[test]
    fn field_metadata_attaches_oid_only_on_oid26_and_tier2_fallback() {
        let f_int = pg_col_to_arrow_field("id", 20, -1, true);
        assert!(f_int.metadata().is_empty());

        let f_dec = pg_col_to_arrow_field("amt", 1700, pack_pg15_numeric_typmod(10, 2), true);
        assert_eq!(f_dec.data_type(), &DataType::Decimal128(10, 2));
        assert!(f_dec.metadata().is_empty());

        let f_unbounded_num = pg_col_to_arrow_field("big_num", 1700, -1, true);
        assert_eq!(f_unbounded_num.data_type(), &DataType::Utf8View);
        assert_eq!(f_unbounded_num.metadata().get(PG_OID_META_KEY).map(String::as_str), Some("1700"));

        let f_oid = pg_col_to_arrow_field("reg", 26, -1, true);
        assert_eq!(f_oid.data_type(), &DataType::Int64);
        assert_eq!(f_oid.metadata().get(PG_OID_META_KEY).map(String::as_str), Some("26"));

        let f_uuid = pg_col_to_arrow_field("u", 2950, -1, true);
        assert_eq!(f_uuid.data_type(), &DataType::Utf8View);
        assert_eq!(f_uuid.metadata().get(PG_OID_META_KEY).map(String::as_str), Some("2950"));

        assert_eq!(pg_oid_to_arrow_type(21).unwrap(), DataType::Int16);
        assert_eq!(pg_oid_to_arrow_type(999_999).unwrap(), DataType::Utf8View);
    }

    #[test]
    fn date_bc_extended_years_leap_and_infinities() {
        assert_eq!(parse_pg_date("1970-01-01"), Some(0));
        assert_eq!(parse_pg_date("1969-12-31"), Some(-1));
        assert_eq!(parse_pg_date("2000-01-01"), Some(PG_DATE_UNIX_OFFSET_DAYS));
        assert_eq!(parse_pg_date("2000-02-29"), Some(PG_DATE_UNIX_OFFSET_DAYS + 59));
        assert_eq!(parse_pg_date("1900-02-28"), Some(-25_509));
        assert_eq!(parse_pg_date("1900-02-29"), None);
        assert_eq!(parse_pg_date("0001-01-01"), Some(-719_162));
        assert_eq!(parse_pg_date("0001-12-31 BC"), Some(-719_163));
        assert_eq!(parse_pg_date("0001-02-29 BC"), Some(-719_469));
        assert_eq!(parse_pg_date("0001-03-01 BC"), Some(-719_468));
        assert_eq!(parse_pg_date("0002-02-29 BC"), None);
        assert_eq!(parse_pg_date("0044-03-15 BC"), days_from_civil(-43, 3, 15));
        assert_eq!(parse_pg_date("10000-01-01"), days_from_civil(10_000, 1, 1));
        assert_eq!(parse_pg_date("0000-01-01 BC"), None);
        assert_eq!(parse_pg_date("0000-01-01"), None);
        assert_eq!(parse_pg_date("infinity"), None);
        assert_eq!(parse_pg_date("-infinity"), None);
    }

    #[test]
    fn time_rejects_24_00_00_and_parses_microseconds() {
        assert_eq!(parse_pg_time_us("00:00:00"), Some(0));
        assert_eq!(parse_pg_time_us("12:34:56.7"), Some((12 * 3600 + 34 * 60 + 56) * 1_000_000 + 700_000));
        assert_eq!(parse_pg_time_us("23:59:59.999999"), Some(US_PER_DAY - 1));
        assert_eq!(parse_pg_time_us("24:00:00"), None);
        assert_eq!(parse_pg_time_us("24:00:00.000000"), None);
        assert_eq!(parse_pg_time_us("23:59:60"), None);
        assert_eq!(parse_pg_time_us("12:00:00.1234567"), None);
    }

    #[test]
    fn timestamp_and_timestamptz_bc_pre1970_and_lmt_offsets() {
        assert_eq!(parse_pg_timestamp_us("1970-01-01 00:00:00"), Some(0));
        assert_eq!(parse_pg_timestamp_us("1969-12-31 23:59:59.999999"), Some(-1));
        assert_eq!(parse_pg_timestamp_us("2000-01-01 00:00:00"), Some(946_684_800_000_000));
        assert_eq!(parse_pg_timestamp_us("infinity"), None);
        assert_eq!(parse_pg_timestamp_us("-infinity"), None);
        assert_eq!(parse_pg_timestamp_us("2024-01-01 00:00:00+00"), None);

        assert_eq!(parse_pg_timestamptz_us("1970-01-01 00:00:00+00"), Some(0));
        assert_eq!(parse_pg_timestamptz_us("1970-01-01 08:00:00+08"), Some(0));
        assert_eq!(parse_pg_timestamptz_us("1969-12-31 18:30:00-05:30"), Some(0));
        assert_eq!(parse_pg_timestamptz_us("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_pg_timestamptz_us("1900-01-01 00:19:32.5+00:19:32"),
            parse_pg_timestamp_us("1900-01-01 00:00:00.5")
        );
        assert_eq!(
            parse_pg_timestamptz_us("0044-03-15 12:00:00+00 BC"),
            parse_pg_timestamp_us("0044-03-15 12:00:00 BC")
        );
        assert_eq!(parse_pg_timestamptz_us("2024-01-01 00:00:00"), None);
        assert_eq!(parse_pg_timestamptz_us("infinity"), None);
        assert_eq!(parse_pg_timestamptz_us("-infinity"), None);
    }

    #[test]
    fn decimal128_38_digits_and_special_rejections() {
        assert_eq!(parse_pg_decimal128("123.45", 10, 2), Some(12_345));
        assert_eq!(parse_pg_decimal128("-123.4", 10, 2), Some(-12_340));
        assert_eq!(parse_pg_decimal128("-0.00", 10, 2), Some(0));
        assert_eq!(parse_pg_decimal128("1.2300", 5, 2), Some(123));
        assert_eq!(parse_pg_decimal128("1.234", 5, 2), None);
        assert_eq!(parse_pg_decimal128("1000.00", 5, 2), None);
        assert_eq!(parse_pg_decimal128("NaN", 10, 2), None);
        assert_eq!(parse_pg_decimal128("Infinity", 10, 2), None);
        assert_eq!(parse_pg_decimal128("-Infinity", 10, 2), None);
        let max38 = "99999999999999999999999999999999999999";
        let min38 = "-99999999999999999999999999999999999999";
        assert_eq!(parse_pg_decimal128(max38, 38, 0), Some(10i128.pow(38) - 1));
        assert_eq!(parse_pg_decimal128(min38, 38, 0), Some(-(10i128.pow(38) - 1)));
        assert_eq!(parse_pg_decimal128("100000000000000000000000000000000000000", 38, 0), None);
    }

    #[test]
    fn bytea_hex_and_escape_decoding() {
        assert_eq!(parse_pg_bytea(b"\\x"), Some(vec![]));
        assert_eq!(parse_pg_bytea(b"\\xdeadBEEF"), Some(vec![0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(parse_pg_bytea(b"\\xZZ"), None);
        assert_eq!(parse_pg_bytea(b"\\xabc"), None);
        assert_eq!(parse_pg_bytea(b"hello\\\\\\000\\377"), Some(b"hello\\\x00\xff".to_vec()));
        assert_eq!(parse_pg_bytea(b"\\400"), None);
        assert_eq!(parse_pg_bytea(b"\\"), None);
    }
}
