//! Vectorized String & ReDoS-bounded Regex (`Utf8View`) scalar functions for [`DlqSafeExpr`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Every regex compile
//! error or invalid split index routes strictly to `1-bit dlq_mask` (`DlqErrorCode::ParseError`).

use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};
use regex::RegexBuilder;

use crate::error::PlanError;
use crate::expr_decimal::{extract_str_opt, fits_precision, pow10_i128};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;

const REGEX_SIZE_LIMIT: usize = 1 << 20;

fn as_i64_opt(arr: &ArrayRef, r: usize) -> Option<i64> {
    if arr.is_null(r) {
        return None;
    }
    match arr.data_type() {
        DataType::Int64 => arr.as_any().downcast_ref::<Int64Array>().map(|a| a.value(r)),
        DataType::Int32 => arr
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .map(|a| i64::from(a.value(r))),
        _ => None,
    }
}

fn sql_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let t: Vec<char> = if case_insensitive {
        text.chars().flat_map(char::to_lowercase).collect()
    } else {
        text.chars().collect()
    };
    let p: Vec<char> = if case_insensitive {
        pattern.chars().flat_map(char::to_lowercase).collect()
    } else {
        pattern.chars().collect()
    };
    let (mut ti, mut pi, mut star, mut m) = (0usize, 0usize, None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star = Some(pi);
            pi += 1;
            m = ti;
        } else if let Some(sp) = star {
            pi = sp + 1;
            m += 1;
            ti = m;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

fn compile_bounded_regex(pat: &str) -> Result<regex::Regex, ()> {
    RegexBuilder::new(pat).size_limit(REGEX_SIZE_LIMIT).build().map_err(|_| ())
}

fn get_or_compile_re<'a>(
    cached: &'a mut Option<(String, regex::Regex)>,
    pat: &str,
) -> Result<&'a regex::Regex, ()> {
    if !cached.as_ref().is_some_and(|(p, _)| p == pat) {
        *cached = Some((pat.to_string(), compile_bounded_regex(pat)?));
    }
    Ok(&cached.as_ref().expect("cached re").1)
}

pub(crate) fn eval_string_fn(
    func: ScalarFunc,
    args: &[ArrayRef],
    rows: usize,
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    match func {
        ScalarFunc::CharLength => {
            if args.len() != 1 {
                return Err(PlanError::ExprEval("char_length expects 1 arg".into()));
            }
            let out: Int64Array = (0..rows)
                .map(|r| extract_str_opt(&args[0], r).map(|s| s.chars().count() as i64))
                .collect();
            Ok(EvalOut {
                array: Arc::new(out),
                faults,
            })
        }
        ScalarFunc::StartsWith
        | ScalarFunc::EndsWith
        | ScalarFunc::Contains
        | ScalarFunc::Like
        | ScalarFunc::ILike => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval(format!("{func:?} expects 2 args")));
            }
            let out: BooleanArray = (0..rows)
                .map(|r| {
                    let (a, b) = (extract_str_opt(&args[0], r)?, extract_str_opt(&args[1], r)?);
                    Some(match func {
                        ScalarFunc::StartsWith => a.starts_with(b),
                        ScalarFunc::EndsWith => a.ends_with(b),
                        ScalarFunc::Contains => a.contains(b),
                        ScalarFunc::Like => sql_like_match(a, b, false),
                        ScalarFunc::ILike => sql_like_match(a, b, true),
                        _ => unreachable!(),
                    })
                })
                .collect();
            Ok(EvalOut {
                array: Arc::new(out),
                faults,
            })
        }
        ScalarFunc::RegexpLike => {
            if args.len() != 2 {
                return Err(PlanError::ExprEval("regexp_like expects 2 args".into()));
            }
            let mut out = Vec::with_capacity(rows);
            let mut cached: Option<(String, regex::Regex)> = None;
            for r in 0..rows {
                match (extract_str_opt(&args[0], r), extract_str_opt(&args[1], r)) {
                    (Some(s), Some(pat)) => match get_or_compile_re(&mut cached, pat) {
                        Ok(re) => out.push(Some(re.is_match(s))),
                        Err(()) => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(Some(false)); }
                    },
                    _ => out.push(None),
                }
            }
            Ok(EvalOut {
                array: Arc::new(BooleanArray::from(out)),
                faults,
            })
        }
        _ => eval_string_view_out(func, args, rows, batch, faults),
    }
}

fn eval_string_view_out(
    func: ScalarFunc,
    args: &[ArrayRef],
    rows: usize,
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    let mut b = StringViewBuilder::with_capacity(rows);
    let mut cached_re: Option<(String, regex::Regex)> = None;
    for r in 0..rows {
        match func {
            ScalarFunc::Lower => match extract_str_opt(&args[0], r) {
                Some(s) => b.append_value(s.to_lowercase()),
                None => b.append_null(),
            },
            ScalarFunc::Upper => match extract_str_opt(&args[0], r) {
                Some(s) => b.append_value(s.to_uppercase()),
                None => b.append_null(),
            },
            ScalarFunc::Trim => match extract_str_opt(&args[0], r) {
                Some(s) => b.append_value(s.trim()),
                None => b.append_null(),
            },
            ScalarFunc::LTrim => match extract_str_opt(&args[0], r) {
                Some(s) => b.append_value(s.trim_start()),
                None => b.append_null(),
            },
            ScalarFunc::RTrim => match extract_str_opt(&args[0], r) {
                Some(s) => b.append_value(s.trim_end()),
                None => b.append_null(),
            },
            ScalarFunc::Concat => {
                let mut acc = String::new();
                for a in args {
                    if let Some(s) = extract_str_opt(a, r) {
                        acc.push_str(s);
                    }
                }
                b.append_value(acc);
            }
            ScalarFunc::Substring => {
                if args.len() < 2 || args.len() > 3 {
                    return Err(PlanError::ExprEval("substring expects 2 or 3 args".into()));
                }
                match (extract_str_opt(&args[0], r), as_i64_opt(&args[1], r)) {
                    (Some(s), Some(start1)) => {
                        let skip = start1.saturating_sub(1).max(0) as usize;
                        let out_s: String = if let Some(len_arr) = args.get(2) {
                            match as_i64_opt(len_arr, r) {
                                Some(len) if len >= 0 => {
                                    s.chars().skip(skip).take(len as usize).collect()
                                }
                                Some(_) => String::new(),
                                None => {
                                    b.append_null();
                                    continue;
                                }
                            }
                        } else {
                            s.chars().skip(skip).collect()
                        };
                        b.append_value(out_s);
                    }
                    _ => b.append_null(),
                }
            }
            ScalarFunc::Replace => {
                if args.len() != 3 {
                    return Err(PlanError::ExprEval("replace expects 3 args".into()));
                }
                match (
                    extract_str_opt(&args[0], r),
                    extract_str_opt(&args[1], r),
                    extract_str_opt(&args[2], r),
                ) {
                    (Some(s), Some(from), Some(to)) => b.append_value(s.replace(from, to)),
                    _ => b.append_null(),
                }
            }
            ScalarFunc::SplitPart => {
                if args.len() != 3 {
                    return Err(PlanError::ExprEval("split_part expects 3 args".into()));
                }
                match (
                    extract_str_opt(&args[0], r),
                    extract_str_opt(&args[1], r),
                    as_i64_opt(&args[2], r),
                ) {
                    (Some(s), Some(delim), Some(idx)) if idx >= 1 => {
                        b.append_value(s.split(delim).nth((idx - 1) as usize).unwrap_or(""));
                    }
                    (Some(_), Some(_), Some(_)) => {
                        faults.record(batch, r, DlqErrorCode::ParseError);
                        b.append_null();
                    }
                    _ => b.append_null(),
                }
            }
            ScalarFunc::RegexpReplace => {
                if args.len() != 3 {
                    return Err(PlanError::ExprEval("regexp_replace expects 3 args".into()));
                }
                match (
                    extract_str_opt(&args[0], r),
                    extract_str_opt(&args[1], r),
                    extract_str_opt(&args[2], r),
                ) {
                    (Some(s), Some(pat), Some(rep)) => match get_or_compile_re(&mut cached_re, pat) {
                        Ok(re) => b.append_value(re.replace_all(s, rep).as_ref()),
                        Err(()) => { faults.record(batch, r, DlqErrorCode::ParseError); b.append_null(); }
                    },
                    _ => b.append_null(),
                }
            }
            ScalarFunc::RegexpExtract => {
                if args.len() < 2 || args.len() > 3 {
                    return Err(PlanError::ExprEval("regexp_extract expects 2 or 3 args".into()));
                }
                match (extract_str_opt(&args[0], r), extract_str_opt(&args[1], r)) {
                    (Some(s), Some(pat)) => {
                        let group = args.get(2).and_then(|g| as_i64_opt(g, r)).unwrap_or(0).max(0) as usize;
                        match get_or_compile_re(&mut cached_re, pat) {
                            Ok(re) => match re.captures(s).and_then(|c| c.get(group)) {
                                Some(m) => b.append_value(m.as_str()),
                                None => b.append_null(),
                            },
                            Err(()) => { faults.record(batch, r, DlqErrorCode::ParseError); b.append_null(); }
                        }
                    }
                    _ => b.append_null(),
                }
            }
            _ => return Err(PlanError::ExprEval(format!("unexpected string func {func:?}"))),
        }
    }
    Ok(EvalOut {
        array: Arc::new(b.finish()),
        faults,
    })
}

pub(crate) fn eval_math_fn(
    func: ScalarFunc,
    args: &[ArrayRef],
    rows: usize,
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    if args.is_empty() || (func != ScalarFunc::Round && args.len() != 1) || args.len() > 2 {
        return Err(PlanError::ExprEval(format!("{func:?} invalid argument count")));
    }
    match args[0].data_type() {
        DataType::Int64 => {
            let a = args[0].as_any().downcast_ref::<Int64Array>().expect("i64");
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) { out.push(None); continue; }
                let v = a.value(r);
                let res = if func == ScalarFunc::Abs { v.checked_abs() } else { Some(v) };
                match res {
                    Some(x) => out.push(Some(x)),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(Some(0)); }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        DataType::Float64 => {
            let a = args[0].as_any().downcast_ref::<Float64Array>().expect("f64");
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) { out.push(None); continue; }
                let v = a.value(r);
                let digits = args.get(1).and_then(|d| as_i64_opt(d, r)).unwrap_or(0).clamp(-15, 15) as i32;
                let res = match func {
                    ScalarFunc::Abs => v.abs(),
                    ScalarFunc::Floor => v.floor(),
                    ScalarFunc::Ceil => v.ceil(),
                    ScalarFunc::Round => { let f = 10_f64.powi(digits); (v * f).round() / f }
                    _ => unreachable!(),
                };
                if res.is_finite() { out.push(Some(res)); } else {
                    faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                    out.push(Some(0.0));
                }
            }
            Ok(EvalOut { array: Arc::new(Float64Array::from(out)), faults })
        }
        DataType::Decimal128(p, s) => {
            let a = args[0].as_any().downcast_ref::<Decimal128Array>().expect("dec");
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) { out.push(None); continue; }
                let v = a.value(r);
                let res = match func {
                    ScalarFunc::Abs => v.checked_abs(),
                    ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Round => {
                        let td = if func == ScalarFunc::Round { args.get(1).and_then(|d| as_i64_opt(d, r)).unwrap_or(0) } else { 0 };
                        let shift = i64::from(*s) - td;
                        if shift <= 0 { Some(v) } else if let Some(fac) = pow10_i128(shift as u32) {
                            let (q, rem) = (v / fac, v % fac);
                            let adj = match func {
                                ScalarFunc::Floor => if rem < 0 { q.checked_sub(1) } else { Some(q) },
                                ScalarFunc::Ceil => if rem > 0 { q.checked_add(1) } else { Some(q) },
                                ScalarFunc::Round => if rem.abs() * 2 >= fac { if v >= 0 { q.checked_add(1) } else { q.checked_sub(1) } } else { Some(q) },
                                _ => Some(q),
                            };
                            adj.and_then(|x| x.checked_mul(fac))
                        } else { Some(0) }
                    }
                    _ => unreachable!(),
                };
                match res.filter(|&x| fits_precision(x, *p)) {
                    Some(x) => out.push(Some(x)),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(Some(0)); }
                }
            }
            let arr = Decimal128Array::from(out).with_precision_and_scale(*p, *s).map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Ok(EvalOut { array: Arc::new(arr), faults })
        }
        other => Err(PlanError::ExprEval(format!("{func:?} unsupported type {other:?}"))),
    }
}
