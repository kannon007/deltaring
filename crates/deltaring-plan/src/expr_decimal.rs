//! Checked `Decimal128(precision, scale)` vectorized arithmetic, comparison, and cast kernels.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Every overflow,
//! division-by-zero, or parse failure routes strictly to `1-bit dlq_mask`.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr::BinaryOp;
use crate::expr_eval::{EvalOut, FaultSet};

const MAX_DEC_PREC: u8 = 38;

#[inline]
pub(crate) fn pow10_i128(exp: u32) -> Option<i128> {
    10_i128.checked_pow(exp)
}

#[inline]
pub(crate) fn max_unscaled_for_precision(precision: u8) -> i128 {
    let p = precision.clamp(1, MAX_DEC_PREC);
    if p == 38 {
        99_999_999_999_999_999_999_999_999_999_999_999_999_i128
    } else {
        10_i128.pow(u32::from(p)) - 1
    }
}

#[inline]
pub(crate) fn fits_precision(v: i128, precision: u8) -> bool {
    let limit = max_unscaled_for_precision(precision);
    v >= -limit && v <= limit
}

/// Rescales `v` from `from_scale` to `to_scale` using half-away-from-zero rounding.
pub(crate) fn rescale_i128(v: i128, from_scale: i8, to_scale: i8) -> Option<i128> {
    let diff = i32::from(to_scale) - i32::from(from_scale);
    if diff == 0 {
        return Some(v);
    }
    if diff > 0 {
        let factor = pow10_i128(diff as u32)?;
        v.checked_mul(factor)
    } else {
        let factor = pow10_i128((-diff) as u32)?;
        let q = v / factor;
        let r = v % factor;
        let half = factor / 2;
        if r.abs() >= half {
            if v >= 0 { q.checked_add(1) } else { q.checked_sub(1) }
        } else {
            Some(q)
        }
    }
}

/// Parses a decimal string like `"-123.45"` into unscaled `i128` at `(precision, scale)`.
pub(crate) fn parse_decimal128_str(raw: &str, precision: u8, scale: i8) -> Option<i128> {
    let s = raw.trim();
    if s.is_empty() || !(1..=MAX_DEC_PREC).contains(&precision) || scale < 0 || (scale as u8) > precision {
        return None;
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut unscaled: i128 = 0;
    for b in int_part.bytes() {
        unscaled = unscaled.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    let mut src_scale: i8 = 0;
    for b in frac_part.bytes() {
        if src_scale >= 38 {
            return None;
        }
        unscaled = unscaled.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
        src_scale += 1;
    }
    if neg {
        unscaled = unscaled.checked_neg()?;
    }
    let scaled = rescale_i128(unscaled, src_scale, scale)?;
    fits_precision(scaled, precision).then_some(scaled)
}

struct DecView<'a> {
    arr: DecKind<'a>,
    precision: u8,
    scale: i8,
}

enum DecKind<'a> {
    Dec(&'a Decimal128Array),
    I64(&'a Int64Array),
    I32(&'a arrow_array::Int32Array),
}

impl<'a> DecView<'a> {
    fn from(a: &'a ArrayRef) -> Option<Self> {
        match a.data_type() {
            DataType::Decimal128(p, s) => Some(Self {
                arr: DecKind::Dec(a.as_any().downcast_ref()?),
                precision: *p,
                scale: *s,
            }),
            DataType::Int64 => Some(Self {
                arr: DecKind::I64(a.as_any().downcast_ref()?),
                precision: 19,
                scale: 0,
            }),
            DataType::Int32 => Some(Self {
                arr: DecKind::I32(a.as_any().downcast_ref()?),
                precision: 10,
                scale: 0,
            }),
            _ => None,
        }
    }

    #[inline]
    fn get(&self, r: usize) -> Option<i128> {
        match self.arr {
            DecKind::Dec(a) => a.is_valid(r).then(|| a.value(r)),
            DecKind::I64(a) => a.is_valid(r).then(|| i128::from(a.value(r))),
            DecKind::I32(a) => a.is_valid(r).then(|| i128::from(a.value(r))),
        }
    }
}

pub(crate) fn is_decimal_pair(l: &DataType, r: &DataType) -> bool {
    matches!(l, DataType::Decimal128(_, _)) || matches!(r, DataType::Decimal128(_, _))
}

pub(crate) fn eval_decimal_arith(
    left: &ArrayRef,
    op: BinaryOp,
    right: &ArrayRef,
    batch: &DeltaBatch,
    faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let Some(lv) = DecView::from(left) else {
        return Err(PlanError::ExprEval(format!("unsupported decimal operand {:?}", left.data_type())));
    };
    let Some(rv) = DecView::from(right) else {
        return Err(PlanError::ExprEval(format!("unsupported decimal operand {:?}", right.data_type())));
    };

    let (out_p, out_s) = match op {
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mod => {
            let s = lv.scale.max(rv.scale);
            let max_int = (i32::from(lv.precision) - i32::from(lv.scale))
                .max(i32::from(rv.precision) - i32::from(rv.scale));
            let min_p = i32::from(s).max(1);
            let p = (max_int + i32::from(s) + 1).clamp(min_p, i32::from(MAX_DEC_PREC)) as u8;
            (p, s)
        }
        BinaryOp::Mul => {
            let raw_s = i32::from(lv.scale) + i32::from(rv.scale);
            let s = raw_s.clamp(-i32::from(MAX_DEC_PREC), i32::from(MAX_DEC_PREC)) as i8;
            let min_p = i32::from(s).max(1) as u8;
            let p = lv.precision.saturating_add(rv.precision).clamp(min_p, MAX_DEC_PREC);
            (p, s)
        }
        BinaryOp::Div => {
            let s = lv.scale.max(rv.scale).max(6).min(MAX_DEC_PREC as i8);
            (MAX_DEC_PREC, s)
        }
        _ => unreachable!(),
    };

    let mut out: Vec<Option<i128>> = Vec::with_capacity(rows);
    for r in 0..rows {
        match (lv.get(r), rv.get(r)) {
            (Some(a), Some(b)) => {
                let res = match op {
                    BinaryOp::Add => rescale_i128(a, lv.scale, out_s)
                        .and_then(|la| rescale_i128(b, rv.scale, out_s).and_then(|rb| la.checked_add(rb))),
                    BinaryOp::Sub => rescale_i128(a, lv.scale, out_s)
                        .and_then(|la| rescale_i128(b, rv.scale, out_s).and_then(|rb| la.checked_sub(rb))),
                    BinaryOp::Mul => a.checked_mul(b).and_then(|prod| {
                        let raw_s = i32::from(lv.scale) + i32::from(rv.scale);
                        if raw_s == i32::from(out_s) {
                            Some(prod)
                        } else if raw_s > i32::from(out_s) {
                            pow10_i128((raw_s - i32::from(out_s)) as u32).map(|f| prod / f)
                        } else {
                            pow10_i128((i32::from(out_s) - raw_s) as u32).and_then(|f| prod.checked_mul(f))
                        }
                    }),
                    BinaryOp::Div => {
                        if b == 0 {
                            None
                        } else {
                            let scale_shift = i32::from(out_s) + i32::from(rv.scale) - i32::from(lv.scale);
                            let scaled_a = if scale_shift >= 0 {
                                pow10_i128(scale_shift as u32).and_then(|f| a.checked_mul(f))
                            } else {
                                pow10_i128((-scale_shift) as u32).map(|f| a / f)
                            };
                            scaled_a.and_then(|num| num.checked_div(b))
                        }
                    }
                    BinaryOp::Mod => rescale_i128(a, lv.scale, out_s).and_then(|la| {
                        rescale_i128(b, rv.scale, out_s)
                            .and_then(|rb| if rb == 0 { None } else { la.checked_rem(rb) })
                    }),
                    _ => unreachable!(),
                };
                match res.filter(|&v| fits_precision(v, out_p)) {
                    Some(v) => out.push(Some(v)),
                    None => {
                        faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(Some(0));
                    }
                }
            }
            _ => out.push(None),
        }
    }
    let arr = Decimal128Array::from(out)
        .with_precision_and_scale(out_p, out_s)
        .map_err(|e| PlanError::ExprEval(format!("decimal result type: {e}")))?;
    Ok(Arc::new(arr))
}

pub(crate) fn eval_decimal_cmp(
    left: &ArrayRef,
    op: BinaryOp,
    right: &ArrayRef,
    batch: &DeltaBatch,
    faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let Some(lv) = DecView::from(left) else {
        return Err(PlanError::ExprEval(format!("unsupported decimal cmp {:?}", left.data_type())));
    };
    let Some(rv) = DecView::from(right) else {
        return Err(PlanError::ExprEval(format!("unsupported decimal cmp {:?}", right.data_type())));
    };
    let common_s = lv.scale.max(rv.scale);
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        match (lv.get(r), rv.get(r)) {
            (Some(a), Some(b)) => {
                match (rescale_i128(a, lv.scale, common_s), rescale_i128(b, rv.scale, common_s)) {
                    (Some(la), Some(rb)) => {
                        let ord = la.cmp(&rb);
                        let bval = match op {
                            BinaryOp::Eq => ord == Ordering::Equal,
                            BinaryOp::NotEq => ord != Ordering::Equal,
                            BinaryOp::Lt => ord == Ordering::Less,
                            BinaryOp::LtEq => ord != Ordering::Greater,
                            BinaryOp::Gt => ord == Ordering::Greater,
                            BinaryOp::GtEq => ord != Ordering::Less,
                            _ => unreachable!(),
                        };
                        out.push(Some(bval));
                    }
                    _ => {
                        faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(Some(false));
                    }
                }
            }
            _ => out.push(None),
        }
    }
    Ok(Arc::new(BooleanArray::from(out)))
}

pub(crate) fn cast_to_decimal128(
    mut src: EvalOut,
    precision: u8,
    scale: i8,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    if !(1..=MAX_DEC_PREC).contains(&precision) || scale < 0 || (scale as u8) > precision {
        return Err(PlanError::ExprEval(format!("invalid Decimal128({precision}, {scale})")));
    }
    let rows = src.array.len();
    let mut vals: Vec<Option<i128>> = Vec::with_capacity(rows);
    match src.array.data_type() {
        DataType::Decimal128(_, src_s) => {
            let a = src.array.as_any().downcast_ref::<Decimal128Array>().expect("dec");
            for r in 0..rows {
                if a.is_null(r) {
                    vals.push(None);
                } else if let Some(v) = rescale_i128(a.value(r), *src_s, scale).filter(|&v| fits_precision(v, precision)) {
                    vals.push(Some(v));
                } else {
                    src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                    vals.push(None);
                }
            }
        }
        DataType::Int64 | DataType::Int32 => {
            let dv = DecView::from(&src.array).expect("int");
            for r in 0..rows {
                match dv.get(r) {
                    None => vals.push(None),
                    Some(v) => match rescale_i128(v, 0, scale).filter(|&x| fits_precision(x, precision)) {
                        Some(x) => vals.push(Some(x)),
                        None => {
                            src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                            vals.push(None);
                        }
                    },
                }
            }
        }
        DataType::Float64 => {
            let a = src.array.as_any().downcast_ref::<Float64Array>().expect("f64");
            let factor = 10_f64.powi(i32::from(scale));
            for r in 0..rows {
                if a.is_null(r) {
                    vals.push(None);
                } else {
                    let f = a.value(r);
                    let scaled = (f * factor).round();
                    if !f.is_finite() || !scaled.is_finite() || scaled < (i128::MIN as f64) || scaled > (i128::MAX as f64) {
                        src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                        vals.push(None);
                    } else {
                        let v = scaled as i128;
                        if fits_precision(v, precision) {
                            vals.push(Some(v));
                        } else {
                            src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                            vals.push(None);
                        }
                    }
                }
            }
        }
        DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => {
            for r in 0..rows {
                let s = extract_str_opt(&src.array, r);
                match s {
                    None => vals.push(None),
                    Some(text) => match parse_decimal128_str(text, precision, scale) {
                        Some(v) => vals.push(Some(v)),
                        None => {
                            src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                            vals.push(None);
                        }
                    },
                }
            }
        }
        DataType::Null => vals.resize(rows, None),
        other => {
            return Err(PlanError::ExprEval(format!("cannot CAST {other:?} to Decimal128({precision},{scale})")));
        }
    }
    let arr = Decimal128Array::from(vals)
        .with_precision_and_scale(precision, scale)
        .map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { array: Arc::new(arr), faults: src.faults })
}

pub(crate) fn extract_str_opt(arr: &ArrayRef, r: usize) -> Option<&str> {
    if r >= arr.len() {
        return None;
    }
    match arr.data_type() {
        DataType::Utf8View => {
            let a = arr.as_any().downcast_ref::<arrow_array::StringViewArray>()?;
            a.is_valid(r).then(|| a.value(r))
        }
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<arrow_array::StringArray>()?;
            a.is_valid(r).then(|| a.value(r))
        }
        DataType::LargeUtf8 => {
            let a = arr.as_any().downcast_ref::<arrow_array::LargeStringArray>()?;
            a.is_valid(r).then(|| a.value(r))
        }
        _ => None,
    }
}
