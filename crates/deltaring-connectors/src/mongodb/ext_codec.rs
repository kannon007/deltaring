//! MongoDB Extended JSON v2 scalar/metadata codecs (`$numberDouble`, `$date`, `$oid`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{Field, TimeUnit};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime, TimeZone, Timelike};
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

/// RFC3339 / ISO-8601 UTC/offset timestamp parser returning epoch milliseconds (rejects non-ASCII & leap seconds).
pub(crate) fn parse_iso8601_millis(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if !s.is_ascii() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return (dt.nanosecond() < 1_000_000_000).then(|| dt.timestamp_millis());
    }
    // Fallback for signed/non-4-digit years, optional TZ, or compact +HHMM/-HHMM offsets.
    let (sign, body) = match s.as_bytes().first()? {
        b'-' => (-1i32, &s[1..]),
        b'+' => (1i32, &s[1..]),
        _ => (1i32, s),
    };
    let (y_str, rem) = body.split_once('-')?;
    if y_str.is_empty() || !y_str.bytes().all(|b| b.is_ascii_digit()) || rem.len() < 14 {
        return None;
    }
    let year = sign.checked_mul(y_str.parse::<i32>().ok()?)?;
    let month: u32 = rem.get(0..2).filter(|p| p.bytes().all(|b| b.is_ascii_digit()))?.parse().ok()?;
    let day: u32 = rem.get(3..5).filter(|p| p.bytes().all(|b| b.is_ascii_digit()))?.parse().ok()?;
    if rem.as_bytes().get(2) != Some(&b'-')
        || !matches!(rem.as_bytes().get(5), Some(b'T' | b't' | b' '))
    {
        return None;
    }
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    let time_and_tz = &rem[6..];
    let (time_str, tz_str) = match time_and_tz.bytes().skip(8).position(|b| matches!(b, b'Z' | b'z' | b'+' | b'-')) {
        Some(rel) => (&time_and_tz[..8 + rel], &time_and_tz[8 + rel..]),
        None => (time_and_tz, ""),
    };
    if time_str.ends_with('.') || time_str.len() < 8 {
        return None;
    }
    let time = NaiveTime::parse_from_str(time_str, "%H:%M:%S%.f").ok()?;
    if time.nanosecond() >= 1_000_000_000 {
        return None;
    }
    let tz_secs: i32 = if tz_str.is_empty() || tz_str.eq_ignore_ascii_case("Z") {
        0
    } else {
        let off_sign = if tz_str.starts_with('-') { -1i32 } else { 1i32 };
        let d = &tz_str[1..];
        let (hh, mm) = if d.len() == 5 && d.as_bytes()[2] == b':' {
            (&d[0..2], &d[3..5])
        } else if d.len() == 4 {
            (&d[0..2], &d[2..4])
        } else {
            return None;
        };
        if !hh.bytes().all(|b| b.is_ascii_digit()) || !mm.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let (th, tm): (i32, i32) = (hh.parse().ok()?, mm.parse().ok()?);
        if th > 23 || tm > 59 {
            return None;
        }
        off_sign * (th * 3600 + tm * 60)
    };
    let offset = FixedOffset::east_opt(tz_secs)?;
    Some(offset.from_local_datetime(&date.and_time(time)).single()?.timestamp_millis())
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
