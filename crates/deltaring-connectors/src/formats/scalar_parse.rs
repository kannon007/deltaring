//! Pure Safe-Rust Strict Scalar Parsers & Formatters for Columnar Stream Codecs (`formats::scalar_parse`).
//!
//! Handles exact integer-only `Decimal128(p, s)` parsing/formatting, proleptic Gregorian ISO-8601
//! `Date32`, `Time64(us)`, `Timestamp(s/ms/us/ns, tz)` via `chrono` + `deltaring_core`, and `hex`/`base64` `BinaryView`.

use arrow_schema::TimeUnit;
use chrono::{DateTime, NaiveTime, Timelike};
pub(crate) use deltaring_core::{civil_from_days, days_from_civil, format_decimal128};

use crate::auth_crypto::{base64_decode, hex_lower};

/// Parses `YYYY-MM-DD` (or integer days since Unix epoch) into `Date32`.
pub(crate) fn parse_date32(raw: &str) -> Option<i32> {
    let s = raw.trim();
    if let Ok(days) = s.parse::<i32>() {
        return Some(days);
    }
    let mut parts = s.split('-');
    let y = parts.next()?.parse::<i64>().ok()?;
    let m = parts.next()?.parse::<u32>().ok()?;
    let d = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    days_from_civil(y, m, d)
}

/// Parses `HH:MM:SS[.fffffffff]` into `(seconds_from_midnight, nanos)` (strictly rejects `sec == 60`).
fn parse_hms_frac_nanos(s: &str) -> Option<(u32, i64)> {
    let (hms, frac) = match s.split_once('.') {
        Some((l, r)) => (l, Some(r)),
        None => (s, None),
    };
    let mut parts = hms.split(':');
    let h = parts.next()?.parse::<u32>().ok()?;
    let m = parts.next()?.parse::<u32>().ok()?;
    let sec = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let t = NaiveTime::from_hms_nano_opt(h, m, sec, 0)?;
    Some((t.num_seconds_from_midnight(), parse_frac_nanos(frac)?))
}

/// Parses `HH:MM:SS[.frac]` (or integer seconds) into `Time32(Second)`.
pub(crate) fn parse_time32_s(raw: &str) -> Option<i32> {
    let s = raw.trim();
    if let Ok(sec) = s.parse::<i32>() {
        return (0..86_400).contains(&sec).then_some(sec);
    }
    let (secs, _) = parse_hms_frac_nanos(s)?;
    Some(secs as i32)
}

/// Parses `HH:MM:SS[.frac]` (or integer milliseconds) into `Time32(Millisecond)`.
pub(crate) fn parse_time32_ms(raw: &str) -> Option<i32> {
    let s = raw.trim();
    if let Ok(ms) = s.parse::<i32>() {
        return (0..86_400_000).contains(&ms).then_some(ms);
    }
    let (secs, ns) = parse_hms_frac_nanos(s)?;
    Some((secs * 1_000) as i32 + (ns / 1_000_000) as i32)
}

/// Parses `HH:MM:SS[.fffffffff]` (or integer microseconds) into `Time64(Microsecond)`.
pub(crate) fn parse_time64_us(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(us) = s.parse::<i64>() {
        return (0..86_400_000_000).contains(&us).then_some(us);
    }
    let (secs, ns) = parse_hms_frac_nanos(s)?;
    Some(i64::from(secs) * 1_000_000 + ns / 1_000)
}

/// Parses `HH:MM:SS[.fffffffff]` (or integer nanoseconds) into `Time64(Nanosecond)`.
pub(crate) fn parse_time_ns(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(ns) = s.parse::<i64>() {
        return (0..86_400_000_000_000).contains(&ns).then_some(ns);
    }
    let (secs, ns) = parse_hms_frac_nanos(s)?;
    Some(i64::from(secs) * 1_000_000_000 + ns)
}

fn parse_frac_nanos(frac: Option<&str>) -> Option<i64> {
    let Some(f) = frac else { return Some(0) };
    if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut ns = 0i64;
    let mut scale = 100_000_000i64;
    for b in f.bytes().take(9) {
        ns += i64::from(b - b'0') * scale;
        scale /= 10;
    }
    Some(ns)
}

fn scale_epoch_secs(total_secs: i64, ns: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => Some(total_secs),
        TimeUnit::Millisecond => total_secs.checked_mul(1_000)?.checked_add(ns / 1_000_000),
        TimeUnit::Microsecond => total_secs.checked_mul(1_000_000)?.checked_add(ns / 1_000),
        TimeUnit::Nanosecond => total_secs.checked_mul(1_000_000_000)?.checked_add(ns),
    }
}

/// Parses ISO-8601 `YYYY-MM-DD[T ]HH:MM:SS[.frac][Z|+HH[:MM]]` or raw integer into `unit`.
pub(crate) fn parse_timestamp(raw: &str, unit: TimeUnit) -> Option<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() {
        return Some(v);
    }
    if s.is_ascii() && s.len() >= 19 && !s.starts_with('-') {
        let dt_opt = DateTime::parse_from_rfc3339(s).ok().or_else(|| {
            let b = s.as_bytes();
            let norm = if b.len() >= 24
                && matches!(b[b.len() - 5], b'+' | b'-')
                && b[b.len() - 4..].iter().all(u8::is_ascii_digit)
            {
                format!("{}:{}", &s[..s.len() - 2], &s[s.len() - 2..])
            } else if b.len() >= 22
                && matches!(b[b.len() - 3], b'+' | b'-')
                && b[b.len() - 2..].iter().all(u8::is_ascii_digit)
            {
                format!("{s}:00")
            } else if b[11..].iter().all(|&c| c.is_ascii_digit() || matches!(c, b':' | b'.')) {
                format!("{s}Z")
            } else {
                return None;
            };
            DateTime::parse_from_rfc3339(&norm).ok()
        });
        if let Some(dt) = dt_opt {
            if dt.nanosecond() >= 1_000_000_000 {
                return None;
            }
            return scale_epoch_secs(dt.timestamp(), i64::from(dt.timestamp_subsec_nanos()), unit);
        }
    }
    let sep = s.find(['T', 't', ' '])?;
    let days = i64::from(parse_date32(&s[..sep])?);
    let time_tz = &s[sep + 1..];
    let (time_part, tz_secs) = if let Some(stripped) = time_tz.strip_suffix(['Z', 'z']) {
        (stripped, 0i64)
    } else if let Some(idx) = time_tz.rfind(['+', '-']) {
        let tz = &time_tz[idx..];
        let sign = if tz.starts_with('+') { 1i64 } else { -1i64 };
        let rest = &tz[1..];
        if !rest.is_ascii() { return None; }
        let (hh, mm) = if let Some((h, m)) = rest.split_once(':') {
            (h.parse::<u32>().ok()?, m.parse::<u32>().ok()?)
        } else if rest.len() == 4 {
            (rest[..2].parse::<u32>().ok()?, rest[2..4].parse::<u32>().ok()?)
        } else if rest.len() == 2 {
            (rest.parse::<u32>().ok()?, 0u32)
        } else {
            return None;
        };
        if hh > 23 || mm > 59 { return None; }
        (&time_tz[..idx], sign * (i64::from(hh) * 3600 + i64::from(mm) * 60))
    } else {
        (time_tz, 0i64)
    };
    let (secs_of_day, ns) = parse_hms_frac_nanos(time_part)?;
    let total_secs = days.checked_mul(86_400)?.checked_add(i64::from(secs_of_day))?.checked_sub(tz_secs)?;
    scale_epoch_secs(total_secs, ns, unit)
}

/// Exact integer-only `Decimal128(precision, scale)` parser (rejects `NaN`/`Inf`/precision overflow).
pub(crate) fn parse_decimal128(raw: &str, precision: u8, scale: i8) -> Option<i128> {
    let s = raw.trim();
    if s.is_empty() || precision == 0 || precision > 38 || scale < 0 || scale as u8 > precision {
        return None;
    }
    let (neg, body) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if body.is_empty() {
        return None;
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((l, r)) => (l, r),
        None => (body, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let sc = scale as usize;
    if frac_part.len() > sc && frac_part[sc..].bytes().any(|b| b != b'0') {
        return None;
    }
    let mut acc = 0i128;
    for b in int_part.bytes() {
        acc = acc.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    for i in 0..sc {
        let d = frac_part.as_bytes().get(i).map_or(0, |&b| i128::from(b - b'0'));
        acc = acc.checked_mul(10)?.checked_add(d)?;
    }
    let limit = 10i128.checked_pow(u32::from(precision))?;
    if acc >= limit {
        return None;
    }
    Some(if neg { -acc } else { acc })
}

pub(crate) fn format_date32(days: i32) -> String {
    let (y, m, d) = civil_from_days(i64::from(days));
    format!("{y:04}-{m:02}-{d:02}")
}

fn format_signed_time(total: i64, div: u64, width: usize) -> String {
    let sign = if total < 0 { "-" } else { "" };
    let abs = total.unsigned_abs();
    let (secs, rem) = (abs / div, abs % div);
    if rem == 0 {
        format!("{sign}{:02}:{:02}:{:02}", secs / 3600, (secs % 3600) / 60, secs % 60)
    } else {
        format!("{sign}{:02}:{:02}:{:02}.{rem:0width$}", secs / 3600, (secs % 3600) / 60, secs % 60)
    }
}

pub(crate) fn format_time_s(s: i32) -> String { format_signed_time(i64::from(s), 1, 0) }
pub(crate) fn format_time_ms(ms: i32) -> String { format_signed_time(i64::from(ms), 1_000, 3) }
pub(crate) fn format_time_ns(ns: i64) -> String { format_signed_time(ns, 1_000_000_000, 9) }

pub(crate) fn format_time64_us(us: i64) -> String {
    let (secs, rem_us) = (us.div_euclid(1_000_000), us.rem_euclid(1_000_000));
    let (hh, mm, ss) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    if rem_us == 0 { format!("{hh:02}:{mm:02}:{ss:02}") } else { format!("{hh:02}:{mm:02}:{ss:02}.{rem_us:06}") }
}

/// Formats a timestamp, truncating `Nanosecond` precision down to microseconds (Euclidean floor).
#[cfg(feature = "cloud_dw")]
pub(crate) fn format_timestamp_trunc_us(val: i64, unit: TimeUnit, has_tz: bool) -> String {
    match unit {
        TimeUnit::Nanosecond => format_timestamp(val.div_euclid(1_000), TimeUnit::Microsecond, has_tz),
        _ => format_timestamp(val, unit, has_tz),
    }
}

pub(crate) fn format_timestamp(val: i64, unit: TimeUnit, has_tz: bool) -> String {
    let (secs, frac, width) = match unit {
        TimeUnit::Second => (val, 0u32, 0usize),
        TimeUnit::Millisecond => (val.div_euclid(1_000), val.rem_euclid(1_000) as u32, 3),
        TimeUnit::Microsecond => (val.div_euclid(1_000_000), val.rem_euclid(1_000_000) as u32, 6),
        TimeUnit::Nanosecond => (val.div_euclid(1_000_000_000), val.rem_euclid(1_000_000_000) as u32, 9),
    };
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400) as u32);
    let (y, m, d) = civil_from_days(days);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let z = if has_tz { "Z" } else { "" };
    if width == 0 {
        format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}{z}")
    } else {
        format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{frac:0width$}{z}")
    }
}

/// Parses hex (`\x...` / `0x...`) or standard Base64 into bytes.
pub(crate) fn parse_binary_text(raw: &str) -> Option<Vec<u8>> {
    let s = raw.trim();
    if let Some(h) = s.strip_prefix("\\x").or_else(|| s.strip_prefix("0x")).or_else(|| s.strip_prefix("0X")) {
        return hex::decode(h).ok();
    }
    base64_decode(s).ok()
}

pub(crate) fn format_binary_hex(bytes: &[u8]) -> String {
    format!("0x{}", hex_lower(bytes))
}
