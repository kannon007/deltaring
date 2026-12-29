//! Vectorized String & ReDoS-bounded Regex (`Utf8View`) scalar functions for [`DlqSafeExpr`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Hoists typed column
//! views and operator dispatch outside row loops and reuses a single scratch `String` across rows.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{Array, BooleanArray, Datum, Int64Array, Scalar, StringViewArray};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::DataType;
use arrow_string::like::{ilike, like};
use deltaring_core::{DeltaBatch, DlqErrorCode};
use regex::RegexBuilder;

use crate::error::PlanError;
use crate::expr::LiteralValue;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;
use crate::expr_val::{ColumnarValue, IntArg, StrArg};

const REGEX_SIZE_LIMIT: usize = 1 << 20;
const REGEX_CACHE_MAX_ENTRIES: usize = 128;

thread_local! {
    static COMPILED_REGEX_CACHE: RefCell<BTreeMap<String, regex::Regex>> =
        const { RefCell::new(BTreeMap::new()) };
}

enum ViewDatum<'a> {
    Borrowed(&'a dyn Array),
    Owned(StringViewArray),
    Scalar(Scalar<StringViewArray>),
}
impl ViewDatum<'_> {
    fn as_datum(&self) -> &dyn Datum {
        match self { Self::Borrowed(a) => *a, Self::Owned(a) => a, Self::Scalar(s) => s }
    }
}
fn to_view_datum<'a>(sv: &StrArg<'a>, arg: &'a ColumnarValue, rows: usize) -> ViewDatum<'a> {
    if let ColumnarValue::Array(a) = arg {
        if a.data_type() == &DataType::Utf8View { return ViewDatum::Borrowed(a.as_ref()); }
    }
    if let Some(Some(s)) = sv.as_const() {
        return ViewDatum::Scalar(Scalar::new(StringViewArray::from(vec![s])));
    }
    ViewDatum::Owned(StringViewArray::from_iter((0..rows).map(|r| sv.get(r))))
}

fn compile_cached_regex(pat: &str) -> Result<regex::Regex, ()> {
    COMPILED_REGEX_CACHE.with(|cell| {
        let mut map = cell.borrow_mut();
        if let Some(existing) = map.get(pat) {
            return Ok(existing.clone());
        }
        let compiled = RegexBuilder::new(pat).size_limit(REGEX_SIZE_LIMIT).build().map_err(|_| ())?;
        if map.len() >= REGEX_CACHE_MAX_ENTRIES {
            map.clear();
        }
        map.insert(pat.to_string(), compiled.clone());
        Ok(compiled)
    })
}

fn get_or_compile_re<'a>(
    cached: &'a mut Option<(String, regex::Regex)>, pat: &str,
) -> Result<&'a regex::Regex, ()> {
    if !cached.as_ref().is_some_and(|(p, _)| p == pat) {
        let re = compile_cached_regex(pat)?;
        *cached = Some((pat.to_string(), re));
    }
    Ok(&cached.as_ref().expect("cached re").1)
}

#[inline]
fn replace_into<'a>(s: &'a str, from: &str, to: &str, scratch: &'a mut String) -> &'a str {
    if !from.is_empty() && !s.contains(from) {
        return s;
    }
    scratch.clear();
    let mut last = 0usize;
    for (idx, part) in s.match_indices(from) {
        scratch.push_str(&s[last..idx]);
        scratch.push_str(to);
        last = idx + part.len();
    }
    scratch.push_str(&s[last..]);
    scratch.as_str()
}

pub(crate) fn eval_string_fn(
    func: ScalarFunc, args: &[ColumnarValue], rows: usize, batch: &DeltaBatch, mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    match func {
        ScalarFunc::CharLength => {
            if args.len() != 1 { return Err(PlanError::ExprEval("char_length expects 1 arg".into())); }
            let sv = StrArg::from_val(&args[0]);
            if let Some(opt) = sv.as_const() {
                let val = match opt {
                    Some(s) => ColumnarValue::Scalar(LiteralValue::Int64(
                        if s.is_ascii() { s.len() } else { s.chars().count() } as i64
                    )),
                    None => ColumnarValue::Array(Arc::new(Int64Array::from(vec![None; rows]))),
                };
                return Ok(EvalOut { val, faults });
            }
            let nulls = match &args[0] { ColumnarValue::Array(a) => a.nulls().cloned(), _ => None };
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match sv.get(r) {
                    Some(s) => out.push(if s.is_ascii() { s.len() } else { s.chars().count() } as i64),
                    None => out.push(0),
                }
            }
            let arr = if matches!(sv, StrArg::Other) {
                Int64Array::from(vec![None; rows])
            } else {
                Int64Array::new(ScalarBuffer::from(out), nulls)
            };
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(arr)), faults })
        }
        ScalarFunc::StartsWith | ScalarFunc::EndsWith | ScalarFunc::Contains
        | ScalarFunc::Like | ScalarFunc::ILike => {
            if args.len() != 2 { return Err(PlanError::ExprEval(format!("{func:?} expects 2 args"))); }
            let (sv0, sv1) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]));
            if let (Some(Some(a)), Some(Some(b))) = (sv0.as_const(), sv1.as_const()) {
                let res = match func {
                    ScalarFunc::StartsWith => a.starts_with(b),
                    ScalarFunc::EndsWith => a.ends_with(b),
                    ScalarFunc::Contains => a.contains(b),
                    ScalarFunc::Like | ScalarFunc::ILike => {
                        let (l, r) = (StringViewArray::from(vec![a]), StringViewArray::from(vec![b]));
                        let out = if matches!(func, ScalarFunc::ILike) { ilike(&l, &r) } else { like(&l, &r) };
                        match out {
                            Ok(arr) => arr.value(0),
                            Err(_) => {
                                (0..rows).for_each(|row| faults.record(batch, row, DlqErrorCode::ParseError));
                                return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::from(vec![None; rows]))), faults });
                            }
                        }
                    }
                    _ => unreachable!(),
                };
                return Ok(EvalOut { val: ColumnarValue::Scalar(LiteralValue::Boolean(res)), faults });
            }
            if matches!(sv0, StrArg::Other) || matches!(sv1, StrArg::Other)
                || sv0.as_const() == Some(None) || sv1.as_const() == Some(None)
            {
                return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::from(vec![None; rows]))), faults });
            }
            if matches!(func, ScalarFunc::Like | ScalarFunc::ILike) {
                let (l, r) = (to_view_datum(&sv0, &args[0], rows), to_view_datum(&sv1, &args[1], rows));
                let out = if matches!(func, ScalarFunc::ILike) { ilike(l.as_datum(), r.as_datum()) } else { like(l.as_datum(), r.as_datum()) };
                let arr = out.unwrap_or_else(|_| {
                    for row in 0..rows {
                        if sv0.get(row).is_some() && sv1.get(row).is_some() { faults.record(batch, row, DlqErrorCode::ParseError); }
                    }
                    BooleanArray::from(vec![None; rows])
                });
                return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(arr)), faults });
            }
            let n0 = match &args[0] { ColumnarValue::Array(a) => a.nulls(), _ => None };
            let n1 = match &args[1] { ColumnarValue::Array(a) => a.nulls(), _ => None };
            let out_nulls = NullBuffer::union(n0, n1);
            let mut b = BooleanBufferBuilder::new(rows);
            macro_rules! run_pred {
                ($f:expr) => {
                    for r in 0..rows {
                        match (sv0.get(r), sv1.get(r)) {
                            (Some(x), Some(y)) => b.append($f(x, y)),
                            _ => b.append(false),
                        }
                    }
                };
            }
            match func {
                ScalarFunc::StartsWith => run_pred!(|x: &str, y: &str| x.starts_with(y)),
                ScalarFunc::EndsWith => run_pred!(|x: &str, y: &str| x.ends_with(y)),
                ScalarFunc::Contains => run_pred!(|x: &str, y: &str| x.contains(y)),
                _ => unreachable!(),
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::new(b.finish(), out_nulls))), faults })
        }
        ScalarFunc::RegexpLike => {
            if args.len() != 2 { return Err(PlanError::ExprEval("regexp_like expects 2 args".into())); }
            let (sv0, sv1) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]));
            let const_re = sv1.as_const().and_then(|o| o.map(compile_cached_regex));
            let mut cached: Option<(String, regex::Regex)> = None;
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match (sv0.get(r), sv1.get(r)) {
                    (Some(s), Some(pat)) => match resolve_re(&const_re, &mut cached, pat) {
                        Ok(re) => out.push(Some(re.is_match(s))),
                        Err(()) => { faults.record(batch, r, DlqErrorCode::ParseError); out.push(Some(false)); }
                    },
                    _ => out.push(None),
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::from(out))), faults })
        }
        _ => eval_string_view_out(func, args, rows, batch, faults),
    }
}

fn validate_string_view_arity(func: ScalarFunc, argc: usize) -> Result<(), PlanError> {
    let ok = match func {
        ScalarFunc::Lower | ScalarFunc::Upper | ScalarFunc::Trim | ScalarFunc::LTrim | ScalarFunc::RTrim => argc == 1,
        ScalarFunc::Concat => true,
        ScalarFunc::Substring | ScalarFunc::RegexpExtract => (2..=3).contains(&argc),
        ScalarFunc::Replace | ScalarFunc::SplitPart | ScalarFunc::RegexpReplace => argc == 3,
        _ => return Err(PlanError::ExprEval(format!("unexpected string func {func:?}"))),
    };
    if !ok { return Err(PlanError::ExprEval(format!("{func:?} invalid argument count {argc}"))); }
    Ok(())
}

fn resolve_re<'a>(
    const_re: &'a Option<Result<regex::Regex, ()>>,
    cached_re: &'a mut Option<(String, regex::Regex)>,
    pat: &str,
) -> Result<&'a regex::Regex, ()> {
    match const_re {
        Some(Ok(re)) => Ok(re),
        Some(Err(())) => Err(()),
        None => get_or_compile_re(cached_re, pat),
    }
}

fn eval_case_change(sv: &StrArg<'_>, rows: usize, upper: bool, b: &mut StringViewBuilder, scratch: &mut String) {
    for r in 0..rows {
        match sv.get(r) {
            Some(s) => {
                scratch.clear();
                if s.is_ascii() {
                    scratch.push_str(s);
                    if upper { scratch.make_ascii_uppercase(); } else { scratch.make_ascii_lowercase(); }
                } else if upper {
                    for c in s.chars() { for uc in c.to_uppercase() { scratch.push(uc); } }
                } else {
                    for c in s.chars() { for lc in c.to_lowercase() { scratch.push(lc); } }
                }
                b.append_value(scratch.as_str());
            }
            None => b.append_null(),
        }
    }
}

fn eval_string_view_out(
    func: ScalarFunc, args: &[ColumnarValue], rows: usize, batch: &DeltaBatch, mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    validate_string_view_arity(func, args.len())?;
    let mut b = StringViewBuilder::with_capacity(rows);
    let mut scratch = String::new();

    match func {
        ScalarFunc::Lower => eval_case_change(&StrArg::from_val(&args[0]), rows, false, &mut b, &mut scratch),
        ScalarFunc::Upper => eval_case_change(&StrArg::from_val(&args[0]), rows, true, &mut b, &mut scratch),
        ScalarFunc::Trim | ScalarFunc::LTrim | ScalarFunc::RTrim => {
            let sv = StrArg::from_val(&args[0]);
            for r in 0..rows {
                match sv.get(r) {
                    Some(s) => b.append_value(match func {
                        ScalarFunc::Trim => s.trim(),
                        ScalarFunc::LTrim => s.trim_start(),
                        ScalarFunc::RTrim => s.trim_end(),
                        _ => unreachable!(),
                    }),
                    None => b.append_null(),
                }
            }
        }
        ScalarFunc::Concat => {
            let views: Vec<StrArg<'_>> = args.iter().map(StrArg::from_val).collect();
            for r in 0..rows {
                scratch.clear();
                for v in &views {
                    if let Some(s) = v.get(r) { scratch.push_str(s); }
                }
                b.append_value(&scratch);
            }
        }
        ScalarFunc::Substring => {
            let (sv, st) = (StrArg::from_val(&args[0]), IntArg::from_val(&args[1]));
            let len_v = args.get(2).map(IntArg::from_val);
            for r in 0..rows {
                match (sv.get(r), st.get(r)) {
                    (Some(s), Some(start1)) => {
                        let skip = start1.saturating_sub(1).max(0) as usize;
                        if let Some(ref lv) = len_v {
                            match lv.get(r) {
                                Some(len) if len >= 0 => {
                                    let take = len as usize;
                                    if s.is_ascii() {
                                        let lo = skip.min(s.len());
                                        let hi = lo.saturating_add(take).min(s.len());
                                        b.append_value(&s[lo..hi]);
                                    } else {
                                        scratch.clear();
                                        scratch.extend(s.chars().skip(skip).take(take));
                                        b.append_value(&scratch);
                                    }
                                }
                                Some(_) => b.append_value(""),
                                None => b.append_null(),
                            }
                        } else if s.is_ascii() {
                            b.append_value(&s[skip.min(s.len())..]);
                        } else {
                            scratch.clear();
                            scratch.extend(s.chars().skip(skip));
                            b.append_value(&scratch);
                        }
                    }
                    _ => b.append_null(),
                }
            }
        }
        ScalarFunc::Replace => {
            let (sv0, sv1, sv2) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]), StrArg::from_val(&args[2]));
            for r in 0..rows {
                match (sv0.get(r), sv1.get(r), sv2.get(r)) {
                    (Some(s), Some(from), Some(to)) => b.append_value(replace_into(s, from, to, &mut scratch)),
                    _ => b.append_null(),
                }
            }
        }
        ScalarFunc::SplitPart => {
            let (sv0, sv1, iv2) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]), IntArg::from_val(&args[2]));
            for r in 0..rows {
                match (sv0.get(r), sv1.get(r), iv2.get(r)) {
                    (Some(s), Some(delim), Some(idx)) if idx >= 1 => {
                        b.append_value(s.split(delim).nth((idx - 1) as usize).unwrap_or(""));
                    }
                    (Some(_), Some(_), Some(_)) => { faults.record(batch, r, DlqErrorCode::ParseError); b.append_null(); }
                    _ => b.append_null(),
                }
            }
        }
        ScalarFunc::RegexpReplace => {
            let (sv0, sv1, sv2) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]), StrArg::from_val(&args[2]));
            let const_re = sv1.as_const().and_then(|o| o.map(compile_cached_regex));
            let mut cached_re: Option<(String, regex::Regex)> = None;
            for r in 0..rows {
                match (sv0.get(r), sv1.get(r), sv2.get(r)) {
                    (Some(s), Some(pat), Some(rep)) => match resolve_re(&const_re, &mut cached_re, pat) {
                        Ok(re) => b.append_value(re.replace_all(s, rep).as_ref()),
                        Err(()) => { faults.record(batch, r, DlqErrorCode::ParseError); b.append_null(); }
                    },
                    _ => b.append_null(),
                }
            }
        }
        ScalarFunc::RegexpExtract => {
            let (sv0, sv1) = (StrArg::from_val(&args[0]), StrArg::from_val(&args[1]));
            let grp_v = args.get(2).map(IntArg::from_val);
            let const_re = sv1.as_const().and_then(|o| o.map(compile_cached_regex));
            let mut cached_re: Option<(String, regex::Regex)> = None;
            for r in 0..rows {
                match (sv0.get(r), sv1.get(r)) {
                    (Some(s), Some(pat)) => {
                        let group = grp_v.as_ref().and_then(|g| g.get(r)).unwrap_or(0).max(0) as usize;
                        match resolve_re(&const_re, &mut cached_re, pat) {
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
        }
        _ => unreachable!(),
    }
    Ok(EvalOut { val: ColumnarValue::Array(Arc::new(b.finish())), faults })
}
