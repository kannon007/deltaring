//! MongoDB Extended JSON v2 scalar/metadata codecs (`$numberDouble`, `$date`, `$oid`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{Field, TimeUnit};
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};
use serde_json::{Map, Value};

/// Arrow [`Field::metadata`] key preserving MongoDB Extended JSON sub-types on string columns.
pub const MONGO_EXT_TYPE_META_KEY: &str = "deltaring:mongo_ext_type";
/// Metadata value tagging a `Utf8View` column whose values are 24-hex BSON ObjectIds (`$oid`).
pub const MONGO_EXT_OID: &str = "oid";

pub(crate) fn with_mongo_ext_type(mut field: Field, ext_ty: &str) -> Field {
    let mut meta: HashMap<String, String> = field.metadata().clone().into();
    meta.insert(MONGO_EXT_TYPE_META_KEY.to_string(), ext_ty.to_string());
    field.set_metadata(meta);
    field
}

pub(crate) fn is_mongo_oid_field(field: &Field) -> bool {
    field.metadata().get(MONGO_EXT_TYPE_META_KEY).map(String::as_str) == Some(MONGO_EXT_OID)
}

pub(crate) fn is_valid_oid_hex(s: &str) -> bool {
    s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn parse_ext_num_str<'a>(o: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    if o.len() != 1 {
        return None;
    }
    keys.iter().find_map(|&k| o.get(k).and_then(Value::as_str))
}

/// Parses Extended JSON floating-point wrappers, accepting IEEE non-finite `$numberDouble`
/// (`"NaN"`, `"Infinity"`, `"-Infinity"`) while requiring finite values for `$numberLong`/`$numberInt`.
pub(crate) fn parse_ext_float64(o: &Map<String, Value>) -> Option<f64> {
    if o.len() != 1 {
        return None;
    }
    if let Some(s) = o.get("$numberDouble").and_then(Value::as_str) {
        return s.parse::<f64>().ok();
    }
    parse_ext_num_str(o, &["$numberLong", "$numberInt"])
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|x| x.is_finite())
}

/// Parses the inner value of a MongoDB `{"$date": <val>}` object (Canonical `{"$numberLong": ...}`,
/// integer epoch millis, or Relaxed ISO-8601/RFC3339 timestamp string) into UTC epoch milliseconds.
pub(crate) fn parse_mongo_ext_date_millis(v: &Value) -> Option<i64> {
    match v {
        Value::Object(inner) if inner.len() == 1 => {
            inner.get("$numberLong").and_then(Value::as_str)?.parse::<i64>().ok()
        }
        Value::Number(n) => n.as_i64(),
        Value::String(s) => parse_iso8601_millis(s),
        _ => None,
    }
}

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn days_in_month(y: i64, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap_year(y) { 29 } else { 28 },
        _ => 0,
    }
}

fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    let y = year.checked_sub(i64::from(month <= 2))?;
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era.checked_mul(146_097)?.checked_add(doe)?.checked_sub(719_468)
}

fn parse_2digits(s: &str) -> Option<u32> {
    let b = s.as_bytes();
    if b.len() == 2 && b[0].is_ascii_digit() && b[1].is_ascii_digit() {
        Some(u32::from(b[0] - b'0') * 10 + u32::from(b[1] - b'0'))
    } else {
        None
    }
}

/// Pure-Rust RFC3339 / ISO-8601 UTC/offset timestamp parser returning epoch milliseconds.
pub(crate) fn parse_iso8601_millis(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if !s.is_ascii() {
        return None;
    }
    let (sign, rest) = if let Some(r) = s.strip_prefix('-') {
        (-1i64, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (1i64, r)
    } else {
        (1i64, s)
    };
    let dash1 = rest.find('-')?;
    let year_str = &rest[..dash1];
    if year_str.is_empty() || !year_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year_abs: i64 = year_str.parse().ok()?;
    let year = sign.checked_mul(year_abs)?;
    let rem = rest.get(dash1 + 1..)?;
    if rem.len() < 14 {
        return None;
    }
    let month = parse_2digits(rem.get(0..2)?)?;
    if rem.as_bytes().get(2) != Some(&b'-') { return None; }
    let day = parse_2digits(rem.get(3..5)?)?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    if !matches!(rem.as_bytes().get(5), Some(b'T' | b't' | b' ')) { return None; }
    let hour = parse_2digits(rem.get(6..8)?)?;
    if rem.as_bytes().get(8) != Some(&b':') { return None; }
    let minute = parse_2digits(rem.get(9..11)?)?;
    if rem.as_bytes().get(11) != Some(&b':') { return None; }
    let second = parse_2digits(rem.get(12..14)?)?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut tail = &rem[14..];
    let mut millis: i64 = 0;
    if let Some(after_dot) = tail.strip_prefix('.') {
        let digits = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 { return None; }
        let frac = &after_dot[..digits];
        let mut mul = 100i64;
        for b in frac.bytes().take(3) {
            millis += i64::from(b - b'0') * mul;
            mul /= 10;
        }
        tail = &after_dot[digits..];
    }
    let tz_offset_secs: i64 = if tail.eq_ignore_ascii_case("Z") || tail.is_empty() {
        0
    } else if tail.starts_with('+') || tail.starts_with('-') {
        let tz_sign = if tail.starts_with('-') { -1i64 } else { 1i64 };
        let tz = &tail[1..];
        if !tz.is_ascii() {
            return None;
        }
        let (th, tm) = if tz.len() == 5 && tz.as_bytes()[2] == b':' {
            (parse_2digits(&tz[0..2])?, parse_2digits(&tz[3..5])?)
        } else if tz.len() == 4 {
            (parse_2digits(&tz[0..2])?, parse_2digits(&tz[2..4])?)
        } else {
            return None;
        };
        if th > 23 || tm > 59 { return None; }
        tz_sign * (i64::from(th) * 3600 + i64::from(tm) * 60)
    } else {
        return None;
    };
    let days = days_from_civil(year, month, day)?;
    let secs = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))?
        .checked_sub(tz_offset_secs)?;
    secs.checked_mul(1_000)?.checked_add(millis)
}

pub(crate) fn decode_timestamp_col(
    parsed_maps: &[Option<(String, Map<String, Value>)>],
    name: &str,
    unit: &TimeUnit,
    tz: &Option<Arc<str>>,
    has_overflow: bool,
    overflow_per_row: &mut [Map<String, Value>],
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let mut v: Vec<Option<i64>> = Vec::with_capacity(parsed_maps.len());
    for (r, e) in parsed_maps.iter().enumerate() {
        let cell = e.as_ref().and_then(|(_, m)| m.get(name));
        let ms_res = match cell {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Object(o)) if o.len() == 1 => {
                o.get("$date").and_then(parse_mongo_ext_date_millis).map(Some).ok_or(())
            }
            Some(Value::String(s)) => parse_iso8601_millis(s).map(Some).ok_or(()),
            Some(_) => Err(()),
        };
        let scaled = ms_res.and_then(|opt| match opt {
            None => Ok(None),
            Some(ms) => match unit {
                TimeUnit::Second => Ok(Some(ms.div_euclid(1_000))),
                TimeUnit::Millisecond => Ok(Some(ms)),
                TimeUnit::Microsecond => ms.checked_mul(1_000).map(Some).ok_or(()),
                TimeUnit::Nanosecond => ms.checked_mul(1_000_000).map(Some).ok_or(()),
            },
        });
        match scaled {
            Ok(opt) => v.push(opt),
            Err(()) => {
                if let (true, Some(other)) = (has_overflow, cell) {
                    overflow_per_row[r].insert(name.into(), other.clone());
                } else {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                }
                v.push(None);
            }
        }
    }
    match unit {
        TimeUnit::Second => Arc::new(TimestampSecondArray::from(v).with_timezone_opt(tz.clone())),
        TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(v).with_timezone_opt(tz.clone())),
        TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(v).with_timezone_opt(tz.clone())),
        TimeUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from(v).with_timezone_opt(tz.clone())),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_string_or_ext_col(
    parsed_maps: &[Option<(String, Map<String, Value>)>],
    name: &str,
    is_json: bool,
    is_dec_var: bool,
    is_oid: bool,
    has_overflow: bool,
    overflow_per_row: &mut [Map<String, Value>],
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let mut v: Vec<Option<String>> = Vec::with_capacity(parsed_maps.len());
    for (r, e) in parsed_maps.iter().enumerate() {
        let cell = e.as_ref().and_then(|(_, m)| m.get(name));
        if is_oid {
            let parsed = match cell {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Object(o)) if o.len() == 1 => o
                    .get("$oid")
                    .and_then(Value::as_str)
                    .filter(|s| is_valid_oid_hex(s))
                    .map(|s| Some(s.to_string()))
                    .ok_or(()),
                Some(_) => Err(()),
            };
            match parsed {
                Ok(opt) => v.push(opt),
                Err(()) => {
                    if let (true, Some(other)) = (has_overflow, cell) {
                        overflow_per_row[r].insert(name.into(), other.clone());
                    } else {
                        dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    }
                    v.push(None);
                }
            }
            continue;
        }
        if is_dec_var {
            let parsed = match cell {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Number(num)) => Ok(Some(num.to_string())),
                Some(Value::Object(o)) => parse_ext_num_str(
                    o,
                    &["$numberDecimal", "$numberLong", "$numberInt"],
                )
                .map(|s| Some(s.to_string()))
                .ok_or(()),
                Some(_) => Err(()),
            };
            match parsed {
                Ok(opt) => v.push(opt),
                Err(()) => {
                    if let (true, Some(other)) = (has_overflow, cell) {
                        overflow_per_row[r].insert(name.into(), other.clone());
                    } else {
                        dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    }
                    v.push(None);
                }
            }
            continue;
        }
        match cell {
            None | Some(Value::Null) => v.push(None),
            Some(Value::String(s)) => {
                v.push(if is_json { serde_json::to_string(s).ok() } else { Some(s.clone()) })
            }
            Some(other) => v.push(serde_json::to_string(other).ok()),
        }
    }
    Arc::new(StringViewArray::from(v))
}
