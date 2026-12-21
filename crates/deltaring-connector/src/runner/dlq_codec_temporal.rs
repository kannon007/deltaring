//! Temporal Column Decoders (`Date32`/`Date64`/`Timestamp`/`Time32`/`Time64`) for Typed DLQ Replay.
//!
//! Accepts both raw integer epochs (JSON numbers or integer strings for lossless backward
//! compatibility with `arrow_cell_to_json`) and ISO-8601 date/time/timestamp strings,
//! isolating per-row parse/overflow failures to `1-bit dlq_mask` (`DlqErrorCode::ParseError`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Date32Array, Date64Array, StringArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};
use serde_json::{Map, Value};

use crate::runner::coercion_num::parse_exact_scaled_i128;
use crate::runner::dlq_codec_decode::{cell_for, parse_json_int_i128};

fn is_raw_int_str(s: &str) -> bool {
    let body = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit())
}

fn collect_epoch_or_iso<'a>(
    rows: &'a [Option<Map<String, Value>>],
    name: &str,
    min_v: i128,
    max_v: i128,
    dlq: &mut LazyDlqBuilder,
) -> (Vec<Option<i64>>, Vec<(usize, &'a str)>) {
    let mut vals: Vec<Option<i64>> = vec![None; rows.len()];
    let mut iso_rows: Vec<(usize, &'a str)> = Vec::new();
    for (r, row) in rows.iter().enumerate() {
        match cell_for(row, name) {
            None | Some(Value::Null) => {}
            Some(v @ Value::Number(_)) => match parse_json_int_i128(v, min_v, max_v) {
                Some(iv) => vals[r] = Some(iv as i64),
                None => dlq.mark_dirty(r, DlqErrorCode::ParseError),
            },
            Some(Value::String(s)) => {
                let st = s.trim();
                if is_raw_int_str(st) {
                    match parse_exact_scaled_i128(st, 0, min_v, max_v) {
                        Some(iv) => vals[r] = Some(iv as i64),
                        None => dlq.mark_dirty(r, DlqErrorCode::ParseError),
                    }
                } else {
                    iso_rows.push((r, st));
                }
            }
            Some(_) => dlq.mark_dirty(r, DlqErrorCode::ParseError),
        }
    }
    (vals, iso_rows)
}

pub(crate) fn decode_date_or_timestamp_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let (min_v, max_v) = if matches!(dt, DataType::Date32) {
        (i128::from(i32::MIN), i128::from(i32::MAX))
    } else {
        (i128::from(i64::MIN), i128::from(i64::MAX))
    };
    let (mut vals, iso_rows) = collect_epoch_or_iso(rows, name, min_v, max_v, dlq);
    if !iso_rows.is_empty() {
        let str_arr = StringArray::from_iter_values(iso_rows.iter().map(|(_, s)| *s));
        let opts = CastOptions { safe: true, ..Default::default() };
        match cast_with_options(&str_arr, dt, &opts) {
            Ok(casted) => {
                for (i, &(r, _)) in iso_rows.iter().enumerate() {
                    if casted.is_null(i) {
                        dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    } else {
                        let v = match dt {
                            DataType::Date32 => i64::from(casted.as_any().downcast_ref::<Date32Array>().unwrap().value(i)),
                            DataType::Date64 => casted.as_any().downcast_ref::<Date64Array>().unwrap().value(i),
                            DataType::Timestamp(TimeUnit::Second, _) => casted.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(i),
                            DataType::Timestamp(TimeUnit::Millisecond, _) => casted.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(i),
                            DataType::Timestamp(TimeUnit::Microsecond, _) => casted.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(i),
                            DataType::Timestamp(TimeUnit::Nanosecond, _) => casted.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(i),
                            _ => unreachable!(),
                        };
                        vals[r] = Some(v);
                    }
                }
            }
            Err(_) => {
                for &(r, _) in &iso_rows {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                }
            }
        }
    }
    match dt {
        DataType::Date32 => {
            Arc::new(Date32Array::from(vals.into_iter().map(|o| o.map(|v| v as i32)).collect::<Vec<_>>()))
        }
        DataType::Date64 => Arc::new(Date64Array::from(vals)),
        DataType::Timestamp(TimeUnit::Second, tz) => {
            Arc::new(TimestampSecondArray::from(vals).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            Arc::new(TimestampMillisecondArray::from(vals).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            Arc::new(TimestampMicrosecondArray::from(vals).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Arc::new(TimestampNanosecondArray::from(vals).with_timezone_opt(tz.clone()))
        }
        _ => unreachable!(),
    }
}

fn parse_iso_time_to_ticks(raw: &str, unit: TimeUnit) -> Option<i64> {
    let mut parts = raw.trim().split(':');
    let hh: u32 = parts.next()?.parse().ok()?;
    let mm: u32 = parts.next()?.parse().ok()?;
    let ss_part = parts.next().unwrap_or("0");
    if parts.next().is_some() || hh >= 24 || mm >= 60 {
        return None;
    }
    let (ss_str, frac_str) = match ss_part.split_once('.') {
        Some((sec, frac)) if !frac.is_empty() && frac.bytes().all(|b| b.is_ascii_digit()) => {
            (sec, frac)
        }
        Some(_) => return None,
        None => (ss_part, ""),
    };
    let ss: u32 = ss_str.parse().ok()?;
    if ss >= 60 {
        return None;
    }
    let base_secs = i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss);
    let (scale_digits, mul): (usize, i64) = match unit {
        TimeUnit::Second => (0, 1),
        TimeUnit::Millisecond => (3, 1_000),
        TimeUnit::Microsecond => (6, 1_000_000),
        TimeUnit::Nanosecond => (9, 1_000_000_000),
    };
    if frac_str.len() > scale_digits && frac_str[scale_digits..].bytes().any(|b| b != b'0') {
        return None;
    }
    let frac_val: i64 = if scale_digits == 0 || frac_str.is_empty() {
        0
    } else {
        let kept = &frac_str[..frac_str.len().min(scale_digits)];
        let padded = format!("{kept}{}", "0".repeat(scale_digits - kept.len()));
        padded.parse().ok()?
    };
    base_secs.checked_mul(mul)?.checked_add(frac_val)
}

pub(crate) fn decode_time_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let (unit, is_i32) = match dt {
        DataType::Time32(u @ (TimeUnit::Second | TimeUnit::Millisecond)) => (*u, true),
        DataType::Time64(u @ (TimeUnit::Microsecond | TimeUnit::Nanosecond)) => (*u, false),
        _ => unreachable!(),
    };
    let (min_v, max_v) = if is_i32 {
        (i128::from(i32::MIN), i128::from(i32::MAX))
    } else {
        (i128::from(i64::MIN), i128::from(i64::MAX))
    };
    let (mut vals, iso_rows) = collect_epoch_or_iso(rows, name, min_v, max_v, dlq);
    for (r, st) in iso_rows {
        let parsed = parse_iso_time_to_ticks(st, unit)
            .filter(|&v| !is_i32 || i32::try_from(v).is_ok());
        match parsed {
            Some(v) => vals[r] = Some(v),
            None => dlq.mark_dirty(r, DlqErrorCode::ParseError),
        }
    }
    match dt {
        DataType::Time32(TimeUnit::Second) => {
            Arc::new(Time32SecondArray::from(vals.into_iter().map(|o| o.map(|v| v as i32)).collect::<Vec<_>>()))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            Arc::new(Time32MillisecondArray::from(vals.into_iter().map(|o| o.map(|v| v as i32)).collect::<Vec<_>>()))
        }
        DataType::Time64(TimeUnit::Microsecond) => Arc::new(Time64MicrosecondArray::from(vals)),
        DataType::Time64(TimeUnit::Nanosecond) => Arc::new(Time64NanosecondArray::from(vals)),
        _ => unreachable!(),
    }
}
