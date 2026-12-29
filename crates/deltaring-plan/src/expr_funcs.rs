//! Vectorized Date/Time, String/Regex (`Utf8View`), and Numeric scalar functions for [`DlqSafeExpr`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads (pure civil calendar
//! math), zero per-row string allocation for unit matching, per-row faults routed to `1-bit dlq_mask`.

use std::sync::Arc;

use arrow_array::{Date32Array, Int64Array, TimestampMicrosecondArray};
use chrono::{Datelike, NaiveDate, NaiveTime, Timelike};
use deltaring_core::{
    civil_from_days as core_civil_from_days, days_from_civil as core_days_from_civil, DeltaBatch,
    DlqErrorCode, LogicalNullMask,
};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::expr::LiteralValue;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_val::{ColumnarValue, IntArg, StrArg, TsArg};

const US_PER_SEC: i64 = 1_000_000;
const US_PER_MIN: i64 = 60 * US_PER_SEC;
const US_PER_HOUR: i64 = 3_600 * US_PER_SEC;
const US_PER_DAY: i64 = 86_400 * US_PER_SEC;

/// Supported vectorized scalar functions in [`DlqSafeExpr::ScalarFn`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScalarFunc {
    // Date / Time (pure civil calendar, zero wall-clock)
    DateTrunc, DatePart, DateAdd, DateDiff, ToTimestamp, ToDate,
    // String & Regex (output Utf8View)
    Lower, Upper, Trim, LTrim, RTrim, CharLength, Concat, Substring, Replace, SplitPart,
    StartsWith, EndsWith, Contains, Like, ILike, RegexpLike, RegexpReplace, RegexpExtract,
    // Math / Decimal
    Abs, Round, Floor, Ceil,
    // Nested Struct / List / JSON (evaluated in expr_nested.rs)
    StructField, ListElement, ListLength, ListContains, JsonGet,
}

#[derive(Copy, Clone)]
enum TruncUnit { Year, Month, Day, Hour, Minute, Second }

#[derive(Copy, Clone)]
enum PartUnit { Year, Month, Day, Hour, Minute, Second, Epoch }

enum ValNulls<'a> {
    AlwaysNull,
    NeverNull,
    Mask(LogicalNullMask<'a>),
}

impl<'a> ValNulls<'a> {
    fn from_val(v: &'a ColumnarValue) -> Self {
        match v {
            ColumnarValue::Scalar(LiteralValue::Null) => Self::AlwaysNull,
            ColumnarValue::Scalar(_) => Self::NeverNull,
            ColumnarValue::Array(a) => Self::Mask(LogicalNullMask::from_array(a.as_ref())),
        }
    }

    #[inline]
    fn is_null(&self, r: usize) -> bool {
        match self {
            Self::AlwaysNull => true,
            Self::NeverNull => false,
            Self::Mask(m) => m.is_null(r),
        }
    }
}

#[inline]
fn parse_trunc_unit(u: &str) -> Option<TruncUnit> {
    if u.eq_ignore_ascii_case("year") { Some(TruncUnit::Year) }
    else if u.eq_ignore_ascii_case("month") { Some(TruncUnit::Month) }
    else if u.eq_ignore_ascii_case("day") { Some(TruncUnit::Day) }
    else if u.eq_ignore_ascii_case("hour") { Some(TruncUnit::Hour) }
    else if u.eq_ignore_ascii_case("minute") { Some(TruncUnit::Minute) }
    else if u.eq_ignore_ascii_case("second") { Some(TruncUnit::Second) }
    else { None }
}

#[inline]
fn parse_part_unit(u: &str) -> Option<PartUnit> {
    if u.eq_ignore_ascii_case("year") { Some(PartUnit::Year) }
    else if u.eq_ignore_ascii_case("month") { Some(PartUnit::Month) }
    else if u.eq_ignore_ascii_case("day") { Some(PartUnit::Day) }
    else if u.eq_ignore_ascii_case("hour") { Some(PartUnit::Hour) }
    else if u.eq_ignore_ascii_case("minute") { Some(PartUnit::Minute) }
    else if u.eq_ignore_ascii_case("second") { Some(PartUnit::Second) }
    else if u.eq_ignore_ascii_case("epoch") { Some(PartUnit::Epoch) }
    else { None }
}

#[inline]
fn parse_duration_unit_us(u: &str) -> Option<i64> {
    if u.eq_ignore_ascii_case("day") || u.eq_ignore_ascii_case("days") { Some(US_PER_DAY) }
    else if u.eq_ignore_ascii_case("hour") || u.eq_ignore_ascii_case("hours") { Some(US_PER_HOUR) }
    else if u.eq_ignore_ascii_case("minute") || u.eq_ignore_ascii_case("minutes") { Some(US_PER_MIN) }
    else if u.eq_ignore_ascii_case("second") || u.eq_ignore_ascii_case("seconds") { Some(US_PER_SEC) }
    else if u.eq_ignore_ascii_case("millisecond") || u.eq_ignore_ascii_case("milliseconds") { Some(1_000) }
    else if u.eq_ignore_ascii_case("microsecond") || u.eq_ignore_ascii_case("microseconds") { Some(1) }
    else { None }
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

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

/// Parses `"YYYY-MM-DD"` into `Date32` (days since 1970-01-01).
pub(crate) fn parse_iso_date32(s: &str) -> Option<i32> {
    let mut parts = s.trim().split('-');
    let y: i32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let d: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() { return None; }
    NaiveDate::from_ymd_opt(y, m, d).map(|dt| dt.num_days_from_ce() - UNIX_EPOCH_CE_DAYS)
}

/// Parses `"YYYY-MM-DD[T| ]HH:MM:SS[.ffffff][Z]"` or `"YYYY-MM-DD"` into microseconds since Unix epoch.
pub(crate) fn parse_iso_timestamp_us(s: &str) -> Option<i64> {
    let trimmed = s.trim();
    let s = trimmed.strip_suffix('Z').or_else(|| trimmed.strip_suffix('z')).unwrap_or(trimmed);
    let (date_s, time_s) = match s.split_once('T').or_else(|| s.split_once(' ')) {
        Some((d, t)) => (d, Some(t)),
        None => (s, None),
    };
    let days = i64::from(parse_iso_date32(date_s)?);
    let Some(t) = time_s else { return days.checked_mul(US_PER_DAY); };
    let (hms, frac) = match t.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (t, None),
    };
    let mut tp = hms.split(':');
    let hh: u32 = tp.next()?.parse().ok()?;
    let mm: u32 = tp.next()?.parse().ok()?;
    let ss: u32 = tp.next()?.parse().ok()?;
    if tp.next().is_some() { return None; }
    let mut micros = 0u32;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) { return None; }
        let mut mul = 100_000u32;
        for b in f.bytes().take(6) {
            micros += u32::from(b - b'0') * mul;
            mul /= 10;
        }
    }
    let time = NaiveTime::from_hms_micro_opt(hh, mm, ss, micros)?;
    let secs = i64::from(time.num_seconds_from_midnight());
    days.checked_mul(US_PER_DAY)?
        .checked_add(secs * US_PER_SEC + i64::from(micros))
}

#[inline]
fn split_ts_us(ts_us: i64) -> (i32, u32, u32, i64, i64, i64) {
    let days = ts_us.div_euclid(US_PER_DAY);
    let rem = ts_us.rem_euclid(US_PER_DAY);
    let (y, m, d) = civil_from_days(days as i32);
    (y, m, d, rem / US_PER_HOUR, (rem % US_PER_HOUR) / US_PER_MIN, (rem % US_PER_MIN) / US_PER_SEC)
}

#[inline]
fn apply_date_trunc(unit: TruncUnit, us: i64) -> Option<i64> {
    if matches!(unit, TruncUnit::Second) {
        return us.checked_sub(us.rem_euclid(US_PER_SEC));
    }
    let (y, m, d, hh, mm, _) = split_ts_us(us);
    match unit {
        TruncUnit::Year => days_from_civil(y, 1, 1).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
        TruncUnit::Month => days_from_civil(y, m, 1).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
        TruncUnit::Day => days_from_civil(y, m, d).and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)),
        TruncUnit::Hour => days_from_civil(y, m, d)
            .and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)?.checked_add(hh * US_PER_HOUR)),
        TruncUnit::Minute => days_from_civil(y, m, d)
            .and_then(|dd| i64::from(dd).checked_mul(US_PER_DAY)?.checked_add(hh * US_PER_HOUR + mm * US_PER_MIN)),
        TruncUnit::Second => unreachable!(),
    }
}

#[inline]
fn apply_date_part(unit: PartUnit, us: i64) -> i64 {
    if matches!(unit, PartUnit::Epoch) {
        return us.div_euclid(US_PER_SEC);
    }
    let (y, m, d, hh, mm, ss) = split_ts_us(us);
    match unit {
        PartUnit::Year => i64::from(y),
        PartUnit::Month => i64::from(m),
        PartUnit::Day => i64::from(d),
        PartUnit::Hour => hh,
        PartUnit::Minute => mm,
        PartUnit::Second => ss,
        PartUnit::Epoch => unreachable!(),
    }
}

pub(crate) fn eval_scalar_func(
    func: ScalarFunc, args: Vec<EvalOut>, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let mut faults = FaultSet::new();
    let vals: Vec<ColumnarValue> = args.into_iter().map(|a| { faults.merge(a.faults); a.val }).collect();
    let rows = batch.num_rows();
    match func {
        ScalarFunc::StructField | ScalarFunc::ListElement | ScalarFunc::ListLength
        | ScalarFunc::ListContains | ScalarFunc::JsonGet => {
            crate::expr_nested::eval_nested_func(func, &vals, batch, faults)
        }
        ScalarFunc::DateTrunc | ScalarFunc::DatePart | ScalarFunc::DateAdd
        | ScalarFunc::DateDiff | ScalarFunc::ToTimestamp | ScalarFunc::ToDate => {
            eval_datetime_fn(func, &vals, rows, batch, faults)
        }
        ScalarFunc::Abs | ScalarFunc::Round | ScalarFunc::Floor | ScalarFunc::Ceil => {
            crate::expr_math::eval_math_fn(func, &vals, rows, batch, faults)
        }
        _ => crate::expr_str::eval_string_fn(func, &vals, rows, batch, faults),
    }
}

fn eval_datetime_fn(
    func: ScalarFunc, args: &[ColumnarValue], rows: usize, batch: &DeltaBatch, mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    match func {
        ScalarFunc::ToDate => {
            if args.len() != 1 { return Err(PlanError::ExprEval("to_date expects 1 arg".into())); }
            let (n0, sv, tv) = (ValNulls::from_val(&args[0]), StrArg::from_val(&args[0]), TsArg::from_val(&args[0]));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) { out.push(None); continue; }
                let parsed = if let Some(s) = sv.get(r) { parse_iso_date32(s) }
                    else { tv.get(r).map(|us| us.div_euclid(US_PER_DAY) as i32) };
                match parsed {
                    Some(d) => out.push(Some(d)),
                    None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Date32Array::from(out))), faults })
        }
        ScalarFunc::ToTimestamp => {
            if args.len() != 1 { return Err(PlanError::ExprEval("to_timestamp expects 1 arg".into())); }
            let (n0, sv, tv) = (ValNulls::from_val(&args[0]), StrArg::from_val(&args[0]), TsArg::from_val(&args[0]));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) { out.push(None); continue; }
                let parsed = if let Some(s) = sv.get(r) { parse_iso_timestamp_us(s) } else { tv.get(r) };
                match parsed {
                    Some(us) => out.push(Some(us)),
                    None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))), faults })
        }
        ScalarFunc::DateTrunc => {
            if args.len() != 2 { return Err(PlanError::ExprEval("date_trunc expects (unit, ts)".into())); }
            let (n0, n1) = (ValNulls::from_val(&args[0]), ValNulls::from_val(&args[1]));
            let (uv, tv) = (StrArg::from_val(&args[0]), TsArg::from_val(&args[1]));
            let const_u = uv.as_const().map(|o| o.and_then(parse_trunc_unit));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) || n1.is_null(r) { out.push(None); continue; }
                let unit = match const_u { Some(u) => u, None => uv.get(r).and_then(parse_trunc_unit) };
                match (unit, tv.get(r)) {
                    (Some(u), Some(us)) => match apply_date_trunc(u, us) {
                        Some(v) => out.push(Some(v)),
                        None => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                    },
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))), faults })
        }
        ScalarFunc::DatePart => {
            if args.len() != 2 { return Err(PlanError::ExprEval("date_part expects (unit, ts)".into())); }
            let (n0, n1) = (ValNulls::from_val(&args[0]), ValNulls::from_val(&args[1]));
            let (uv, tv) = (StrArg::from_val(&args[0]), TsArg::from_val(&args[1]));
            let const_u = uv.as_const().map(|o| o.and_then(parse_part_unit));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) || n1.is_null(r) { out.push(None); continue; }
                let unit = match const_u { Some(u) => u, None => uv.get(r).and_then(parse_part_unit) };
                match (unit, tv.get(r)) {
                    (Some(u), Some(us)) => out.push(Some(apply_date_part(u, us))),
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Int64Array::from(out))), faults })
        }
        ScalarFunc::DateAdd => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_add expects (unit, amount, ts)".into())); }
            let (n0, n1, n2) = (ValNulls::from_val(&args[0]), ValNulls::from_val(&args[1]), ValNulls::from_val(&args[2]));
            let (uv, av, tv) = (StrArg::from_val(&args[0]), IntArg::from_val(&args[1]), TsArg::from_val(&args[2]));
            let const_step = uv.as_const().map(|o| o.and_then(parse_duration_unit_us));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) || n1.is_null(r) || n2.is_null(r) { out.push(None); continue; }
                match (av.get(r), tv.get(r)) {
                    (Some(amt), Some(us)) => {
                        let step = match const_step {
                            Some(s) => s,
                            None => uv.get(r).and_then(parse_duration_unit_us),
                        };
                        match step.and_then(|s| amt.checked_mul(s)?.checked_add(us)) {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(None); }
                        }
                    }
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))), faults })
        }
        ScalarFunc::DateDiff => {
            if args.len() != 3 { return Err(PlanError::ExprEval("date_diff expects (unit, ts_start, ts_end)".into())); }
            let (n0, n1, n2) = (ValNulls::from_val(&args[0]), ValNulls::from_val(&args[1]), ValNulls::from_val(&args[2]));
            let (uv, av, bv) = (StrArg::from_val(&args[0]), TsArg::from_val(&args[1]), TsArg::from_val(&args[2]));
            let const_div = uv.as_const().map(|o| o.and_then(parse_duration_unit_us));
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if n0.is_null(r) || n1.is_null(r) || n2.is_null(r) { out.push(None); continue; }
                match (av.get(r), bv.get(r)) {
                    (Some(a), Some(b)) => {
                        let div = match const_div {
                            Some(d) => d,
                            None => uv.get(r).and_then(parse_duration_unit_us),
                        };
                        match div.and_then(|d| b.checked_sub(a).map(|diff| diff / d)) {
                            Some(v) => out.push(Some(v)),
                            None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(None); }
                        }
                    }
                    _ => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Int64Array::from(out))), faults })
        }
        _ => unreachable!(),
    }
}
