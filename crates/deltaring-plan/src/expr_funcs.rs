//! Vectorized Date/Time, String/Regex (`Utf8View`), and Numeric scalar functions for [`DlqSafeExpr`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads (pure civil calendar
//! math), ReDoS-bounded regex compilation (`1 MiB`), per-row faults routed to `1-bit dlq_mask`.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Date32Array, Int64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampSecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::expr_decimal::extract_str_opt;
use crate::expr_eval::{EvalOut, FaultSet};

const US_PER_SEC: i64 = 1_000_000;
const US_PER_MIN: i64 = 60 * US_PER_SEC;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
const US_PER_DAY: i64 = 86_400 * US_PER_SEC;

/// Supported vectorized scalar functions in [`DlqSafeExpr::ScalarFn`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScalarFunc {
    // Date / Time (pure civil calendar, zero wall-clock)
    DateTrunc,
    DatePart,
    DateAdd,
    DateDiff,
    ToTimestamp,
    ToDate,
    // String & Regex (output Utf8View)
    Lower,
    Upper,
    Trim,
    LTrim,
    RTrim,
    CharLength,
    Concat,
    Substring,
    Replace,
    SplitPart,
    StartsWith,
    EndsWith,
    Contains,
    Like,
    ILike,
    RegexpLike,
    RegexpReplace,
    RegexpExtract,
    // Math / Decimal
    Abs,
    Round,
    Floor,
    Ceil,
    // Nested Struct / List / JSON (evaluated in expr_nested.rs)
    StructField,
    ListElement,
    ListLength,
    ListContains,
    JsonGet,
}

/// Howard Hinnant's exact civil-date-to-days-since-epoch formula (proleptic Gregorian).
#[inline]
pub(crate) fn days_from_civil(y: i32, m: u32, d: u32) -> Option<i32> {
    if !(1..=12).contains(&m) || d == 0 {
        return None;
    }
    let max_d = days_in_month(y, m);
    if d > max_d {
        return None;
    }
    let y = i64::from(y) - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    i32::try_from(era * 146_097 + (doe as i64) - 719_468).ok()
}

/// Howard Hinnant's exact days-since-epoch-to-civil `(year, month, day)`.
#[inline]
pub(crate) fn civil_from_days(z: i32) -> (i32, u32, u32) {
    let z = i64::from(z) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    ((y + i64::from(m <= 2)) as i32, m, d)
}

#[inline]
fn days_in_month(y: i32, m: u32) -> u32 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0) { 29 } else { 28 },
        _ => 0,
    }
}

/// Parses `"YYYY-MM-DD"` into `Date32` (days since 1970-01-01).
pub(crate) fn parse_iso_date32(s: &str) -> Option<i32> {
    let s = s.trim();
    let mut parts = s.split('-');
    let y: i32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let d: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    days_from_civil(y, m, d)
}

/// Parses `"YYYY-MM-DD[T| ]HH:MM:SS[.ffffff][Z]"` or `"YYYY-MM-DD"` into microseconds since Unix epoch.
pub(crate) fn parse_iso_timestamp_us(s: &str) -> Option<i64> {
    let s = s.trim().strip_suffix('Z').or_else(|| s.trim().strip_suffix('z')).unwrap_or(s.trim());
    let (date_s, time_s) = match s.split_once('T').or_else(|| s.split_once(' ')) {
        Some((d, t)) => (d, Some(t)),
        None => (s, None),
    };
    let days = i64::from(parse_iso_date32(date_s)?);
    let Some(t) = time_s else {
        return days.checked_mul(US_PER_DAY);
    };
    let (hms, frac) = match t.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (t, None),
    };
    let mut tp = hms.split(':');
    let hh: i64 = tp.next()?.parse().ok()?;
    let mm: i64 = tp.next()?.parse().ok()?;
    let ss: i64 = tp.next()?.parse().ok()?;
    if tp.next().is_some() || !(0..=23).contains(&hh) || !(0..=59).contains(&mm) || !(0..=59).contains(&ss) {
        return None;
    }
    let mut micros = 0i64;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut mul = 100_000i64;
        for b in f.bytes().take(6) {
            micros += i64::from(b - b'0') * mul;
            mul /= 10;
        }
    }
    days.checked_mul(US_PER_DAY)?
        .checked_add(hh * US_PER_HOUR + mm * US_PER_MIN + ss * US_PER_SEC + micros)
}

fn as_ts_us(arr: &ArrayRef, r: usize) -> Option<i64> {
    if arr.is_null(r) {
        return None;
    }
    match arr.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            arr.as_any().downcast_ref::<TimestampMicrosecondArray>().map(|a| a.value(r))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            arr.as_any().downcast_ref::<TimestampMillisecondArray>().and_then(|a| a.value(r).checked_mul(1_000))
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            arr.as_any().downcast_ref::<TimestampSecondArray>().and_then(|a| a.value(r).checked_mul(US_PER_SEC))
        }
        DataType::Date32 => arr.as_any().downcast_ref::<Date32Array>().and_then(|a| i64::from(a.value(r)).checked_mul(US_PER_DAY)),
        DataType::Int64 => arr.as_any().downcast_ref::<Int64Array>().map(|a| a.value(r)),
        _ => None,
    }
}

fn as_i64_opt(arr: &ArrayRef, r: usize) -> Option<i64> {
    if arr.is_null(r) { return None; }
    match arr.data_type() {
        DataType::Int64 => arr.as_any().downcast_ref::<Int64Array>().map(|a| a.value(r)),
        DataType::Int32 => arr.as_any().downcast_ref::<arrow_array::Int32Array>().map(|a| i64::from(a.value(r))),
        _ => None,
    }
}

fn split_ts_us(ts_us: i64) -> (i32, u32, u32, i64, i64, i64) {
    let days = ts_us.div_euclid(US_PER_DAY);
    let rem = ts_us.rem_euclid(US_PER_DAY);
    let (y, m, d) = civil_from_days(days as i32);
    let hh = rem / US_PER_HOUR;
    let mm = (rem % US_PER_HOUR) / US_PER_MIN;
    let ss = (rem % US_PER_MIN) / US_PER_SEC;
    (y, m, d, hh, mm, ss)
}

pub(crate) fn eval_scalar_func(
    func: ScalarFunc,
    args: Vec<EvalOut>,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let mut faults = FaultSet::new();
    let arrays: Vec<ArrayRef> = args.into_iter().map(|a| { faults.merge(a.faults); a.array }).collect();
    let rows = batch.num_rows();
    match func {
        ScalarFunc::StructField | ScalarFunc::ListElement | ScalarFunc::ListLength | ScalarFunc::ListContains | ScalarFunc::JsonGet => {
            crate::expr_nested::eval_nested_func(func, &arrays, batch, faults)
        }
        ScalarFunc::DateTrunc | ScalarFunc::DatePart | ScalarFunc::DateAdd | ScalarFunc::DateDiff | ScalarFunc::ToTimestamp | ScalarFunc::ToDate => {
            eval_datetime_fn(func, &arrays, rows, batch, faults)
        }
        ScalarFunc::Abs | ScalarFunc::Round | ScalarFunc::Floor | ScalarFunc::Ceil => {
            crate::expr_str::eval_math_fn(func, &arrays, rows, batch, faults)
        }
        _ => crate::expr_str::eval_string_fn(func, &arrays, rows, batch, faults),
    }
}

fn eval_datetime_fn(
    func: ScalarFunc,
    args: &[ArrayRef],
    rows: usize,
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    match func {
        ScalarFunc::ToDate => {
            if args.len() != 1 { return Err(PlanError::ExprEval("to_date expects 1 arg".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if args[0].is_null(r) { out.push(None); continue; }
                let parsed = if let Some(s) = extract_str_opt(&args[0], r) {
                    parse_iso_date32(s)
                } else {
                    as_ts_us(&args[0], r).map(|us| us.div_euclid(US_PER_DAY) as i32)
                };
                match parsed {
                    Some(d) => out.push(Some(d)),
                    None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(Date32Array::from(out)), faults })
        }
        ScalarFunc::ToTimestamp => {
            if args.len() != 1 { return Err(PlanError::ExprEval("to_timestamp expects 1 arg".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if args[0].is_null(r) { out.push(None); continue; }
                let parsed = if let Some(s) = extract_str_opt(&args[0], r) {
                    parse_iso_timestamp_us(s)
                } else {
                    as_ts_us(&args[0], r)
                };
                match parsed {
                    Some(us) => out.push(Some(us)),
                    None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults })
        }
        ScalarFunc::DateTrunc => {
            if args.len() != 2 { return Err(PlanError::ExprEval("date_trunc expects (unit, ts)".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), as_ts_us(&args[1], r)) {
                    (Some(unit), Some(us)) => {
                        let (y, m, d, hh, mm, _) = split_ts_us(us);
                        let res = match unit.to_ascii_lowercase().as_str() {
                            "year" => days_from_civil(y, 1, 1).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
                            "month" => days_from_civil(y, m, 1).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
                            "day" => days_from_civil(y, m, d).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
                            "hour" => days_from_civil(y, m, d).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)?.checked_add(hh * US_PER_HOUR)),
                            "minute" => days_from_civil(y, m, d).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)?.checked_add(hh * US_PER_HOUR + mm * US_PER_MIN)),
                            "second" => Some(us - us.rem_euclid(US_PER_SEC)),
                            _ => None,
                        };
                        match res {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                        }
                    }
                    _ if args[0].is_null(r) || args[1].is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults })
        }
        ScalarFunc::DatePart => {
            if args.len() != 2 { return Err(PlanError::ExprEval("date_part expects (unit, ts)".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), as_ts_us(&args[1], r)) {
                    (Some(unit), Some(us)) => {
                        let (y, m, d, hh, mm, ss) = split_ts_us(us);
                        let val = match unit.to_ascii_lowercase().as_str() {
                            "year" => Some(i64::from(y)),
                            "month" => Some(i64::from(m)),
                            "day" => Some(i64::from(d)),
                            "hour" => Some(hh),
                            "minute" => Some(mm),
                            "second" => Some(ss),
                            "epoch" => Some(us.div_euclid(US_PER_SEC)),
                            _ => None,
                        };
                        match val {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                        }
                    }
                    _ if args[0].is_null(r) || args[1].is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        ScalarFunc::DateAdd => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_add expects (unit, amount, ts)".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), as_i64_opt(&args[1], r), as_ts_us(&args[2], r)) {
                    (Some(unit), Some(amt), Some(us)) => {
                        let step = match unit.to_ascii_lowercase().as_str() {
                            "day" | "days" => Some(US_PER_DAY),
                            "hour" | "hours" => Some(US_PER_HOUR),
                            "minute" | "minutes" => Some(US_PER_MIN),
                            "second" | "seconds" => Some(US_PER_SEC),
                            "millisecond" | "milliseconds" => Some(1_000),
                            "microsecond" | "microseconds" => Some(1),
                            _ => None,
                        };
                        match step.and_then(|s| amt.checked_mul(s)?.checked_add(us)) {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(None); }
                        }
                    }
                    _ if args.iter().any(|a| a.is_null(r)) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults })
        }
        ScalarFunc::DateDiff => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_diff expects (unit, ts_start, ts_end)".into())); }
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), as_ts_us(&args[1], r), as_ts_us(&args[2], r)) {
                    (Some(unit), Some(a), Some(b)) => {
                        let div = match unit.to_ascii_lowercase().as_str() {
                            "day" | "days" => Some(US_PER_DAY),
                            "hour" | "hours" => Some(US_PER_HOUR),
                            "minute" | "minutes" => Some(US_PER_MIN),
                            "second" | "seconds" => Some(US_PER_SEC),
                            "millisecond" | "milliseconds" => Some(1_000),
                            "microsecond" | "microseconds" => Some(1),
                            _ => None,
                        };
                        match div.and_then(|d| b.checked_sub(a).map(|diff| diff / d)) {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(None); }
                        }
                    }
                    _ if args.iter().any(|a| a.is_null(r)) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        _ => unreachable!(),
    }
}
