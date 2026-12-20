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
use deltaring_core::{
    civil_from_days as core_civil_from_days, days_from_civil as core_days_from_civil, DeltaBatch,
    DlqErrorCode, LogicalNullMask,
};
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

#[inline]
fn days_from_civil(y: i32, m: u32, d: u32) -> Option<i32> {
    core_days_from_civil(i64::from(y), m, d)
}

#[inline]
fn civil_from_days(z: i32) -> (i32, u32, u32) {
    let (y, m, d) = core_civil_from_days(i64::from(z));
    (y as i32, m, d)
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
            crate::expr_math::eval_math_fn(func, &arrays, rows, batch, faults)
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
            let n0 = LogicalNullMask::from_array(args[0].as_ref());
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) { out.push(None); continue; }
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
            let n0 = LogicalNullMask::from_array(args[0].as_ref());
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) { out.push(None); continue; }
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
            let (n0, n1) = (LogicalNullMask::from_array(args[0].as_ref()), LogicalNullMask::from_array(args[1].as_ref()));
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
                            "second" => us.checked_sub(us.rem_euclid(US_PER_SEC)),
                            _ => None,
                        };
                        match res {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                        }
                    }
                    _ if n0.is_null(r) || n1.is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults })
        }
        ScalarFunc::DatePart => {
            if args.len() != 2 { return Err(PlanError::ExprEval("date_part expects (unit, ts)".into())); }
            let (n0, n1) = (LogicalNullMask::from_array(args[0].as_ref()), LogicalNullMask::from_array(args[1].as_ref()));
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
                    _ if n0.is_null(r) || n1.is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        ScalarFunc::DateAdd => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_add expects (unit, amount, ts)".into())); }
            let (n0, n1, n2) = (
                LogicalNullMask::from_array(args[0].as_ref()),
                LogicalNullMask::from_array(args[1].as_ref()),
                LogicalNullMask::from_array(args[2].as_ref()),
            );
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
                    _ if n0.is_null(r) || n1.is_null(r) || n2.is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults })
        }
        ScalarFunc::DateDiff => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_diff expects (unit, ts_start, ts_end)".into())); }
            let (n0, n1, n2) = (
                LogicalNullMask::from_array(args[0].as_ref()),
                LogicalNullMask::from_array(args[1].as_ref()),
                LogicalNullMask::from_array(args[2].as_ref()),
            );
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
                    _ if n0.is_null(r) || n1.is_null(r) || n2.is_null(r) => out.push(None),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        _ => unreachable!(),
    }
}
