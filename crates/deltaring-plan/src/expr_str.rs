//! Vectorized String & ReDoS-bounded Regex (`Utf8View`) scalar functions for [`DlqSafeExpr`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Every regex compile
//! error or invalid split index routes strictly to `1-bit dlq_mask` (`DlqErrorCode::ParseError`).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};
use regex::RegexBuilder;

use crate::error::PlanError;
use crate::expr_decimal::extract_str_opt;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;

const REGEX_SIZE_LIMIT: usize = 1 << 20;
const REGEX_CACHE_MAX_ENTRIES: usize = 128;

thread_local! {
    static COMPILED_REGEX_CACHE: RefCell<BTreeMap<String, regex::Regex>> =
        const { RefCell::new(BTreeMap::new()) };
}

pub(crate) fn as_i64_opt(arr: &ArrayRef, r: usize) -> Option<i64> {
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

fn sql_like_match_ascii(t: &[u8], p: &[u8], case_insensitive: bool) -> bool {
    let (mut ti, mut pi, mut star, mut m) = (0usize, 0usize, None, 0usize);
    while ti < t.len() {
        if pi < p.len()
            && (p[pi] == b'_'
                || if case_insensitive {
                    p[pi].eq_ignore_ascii_case(&t[ti])
                } else {
                    p[pi] == t[ti]
                })
        {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'%' {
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
    while pi < p.len() && p[pi] == b'%' {
        pi += 1;
    }
    pi == p.len()
}

fn sql_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    if text.is_ascii() && pattern.is_ascii() {
        return sql_like_match_ascii(text.as_bytes(), pattern.as_bytes(), case_insensitive);
    }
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
        let re = COMPILED_REGEX_CACHE.with(|cell| -> Result<regex::Regex, ()> {
            let mut map = cell.borrow_mut();
            if let Some(existing) = map.get(pat) {
                return Ok(existing.clone());
            }
            let compiled = compile_bounded_regex(pat)?;
            if map.len() >= REGEX_CACHE_MAX_ENTRIES {
                map.clear();
            }
            map.insert(pat.to_string(), compiled.clone());
            Ok(compiled)
        })?;
        *cached = Some((pat.to_string(), re));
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

fn validate_string_view_arity(func: ScalarFunc, argc: usize) -> Result<(), PlanError> {
    let ok = match func {
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Trim
        | ScalarFunc::LTrim
        | ScalarFunc::RTrim => argc == 1,
        ScalarFunc::Concat => true,
        ScalarFunc::Substring | ScalarFunc::RegexpExtract => (2..=3).contains(&argc),
        ScalarFunc::Replace | ScalarFunc::SplitPart | ScalarFunc::RegexpReplace => argc == 3,
        _ => return Err(PlanError::ExprEval(format!("unexpected string func {func:?}"))),
    };
    if !ok {
        return Err(PlanError::ExprEval(format!("{func:?} invalid argument count {argc}")));
    }
    Ok(())
}

fn eval_string_view_out(
    func: ScalarFunc,
    args: &[ArrayRef],
    rows: usize,
    batch: &DeltaBatch,
    mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    validate_string_view_arity(func, args.len())?;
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
            _ => unreachable!(),
        }
    }
    Ok(EvalOut {
        array: Arc::new(b.finish()),
        faults,
    })
}
