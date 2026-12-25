//! Checked `Decimal128(precision, scale)` vectorized arithmetic, comparison, and cast kernels.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Every overflow,
//! division-by-zero, or parse failure routes strictly to `1-bit dlq_mask`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int32Array, Int64Array};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, ScalarBuffer};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr::{BinaryOp, LiteralValue};
use crate::expr_cmp::apply_ordering;
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_val::{ColumnarValue, StrArg};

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
        v.checked_mul(pow10_i128(diff as u32)?)
    } else {
        let factor = pow10_i128((-diff) as u32)?;
        let (q, r) = (v / factor, v % factor);
        if r.abs() >= factor / 2 {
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
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') { (true, r) }
        else if let Some(r) = s.strip_prefix('+') { (false, r) }
        else { (false, s) };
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
        if src_scale >= 38 { return None; }
        unscaled = unscaled.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
        src_scale += 1;
    }
    if neg { unscaled = unscaled.checked_neg()?; }
    let scaled = rescale_i128(unscaled, src_scale, scale)?;
    fits_precision(scaled, precision).then_some(scaled)
}

enum DecKind<'a> {
    Scalar(i128),
    Dec(&'a Decimal128Array),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
}

struct DecView<'a> {
    kind: DecKind<'a>,
    precision: u8,
    scale: i8,
}

impl<'a> DecView<'a> {
    fn from_val(v: &'a ColumnarValue) -> Option<Self> {
        match v {
            ColumnarValue::Scalar(LiteralValue::Decimal128 { value, precision, scale }) => {
                Some(Self { kind: DecKind::Scalar(*value), precision: *precision, scale: *scale })
            }
            ColumnarValue::Scalar(LiteralValue::Int64(x)) => {
                Some(Self { kind: DecKind::Scalar(i128::from(*x)), precision: 19, scale: 0 })
            }
            ColumnarValue::Array(a) => match a.data_type() {
                DataType::Decimal128(p, s) => Some(Self {
                    kind: DecKind::Dec(a.as_any().downcast_ref()?), precision: *p, scale: *s,
                }),
                DataType::Int64 => Some(Self {
                    kind: DecKind::I64(a.as_any().downcast_ref()?), precision: 19, scale: 0,
                }),
                DataType::Int32 => Some(Self {
                    kind: DecKind::I32(a.as_any().downcast_ref()?), precision: 10, scale: 0,
                }),
                _ => None,
            },
            _ => None,
        }
    }

    #[inline]
    fn nulls(&self) -> Option<&'a NullBuffer> {
        match self.kind {
            DecKind::Scalar(_) => None,
            DecKind::Dec(a) => a.nulls(),
            DecKind::I64(a) => a.nulls(),
            DecKind::I32(a) => a.nulls(),
        }
    }

    #[inline]
    fn value_unchecked(&self, r: usize) -> i128 {
        match self.kind {
            DecKind::Scalar(v) => v,
            DecKind::Dec(a) => a.value(r),
            DecKind::I64(a) => i128::from(a.value(r)),
            DecKind::I32(a) => i128::from(a.value(r)),
        }
    }
}

pub(crate) fn is_decimal_pair(l: &DataType, r: &DataType) -> bool {
    matches!(l, DataType::Decimal128(_, _)) || matches!(r, DataType::Decimal128(_, _))
}

#[inline]
fn scale_up(v: i128, fac: Option<i128>) -> Option<i128> {
    match fac { Some(1) => Some(v), Some(f) => v.checked_mul(f), None => None }
}

pub(crate) fn eval_decimal_arith(
    left: &ColumnarValue, op: BinaryOp, right: &ColumnarValue,
    batch: &DeltaBatch, faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let lv = DecView::from_val(left)
        .ok_or_else(|| PlanError::ExprEval(format!("unsupported decimal operand {:?}", left.data_type())))?;
    let rv = DecView::from_val(right)
        .ok_or_else(|| PlanError::ExprEval(format!("unsupported decimal operand {:?}", right.data_type())))?;

    let (out_p, out_s) = match op {
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mod => {
            let s = lv.scale.max(rv.scale);
            let max_int = (i32::from(lv.precision) - i32::from(lv.scale))
                .max(i32::from(rv.precision) - i32::from(rv.scale));
            let p = (max_int + i32::from(s) + 1).clamp(i32::from(s).max(1), i32::from(MAX_DEC_PREC)) as u8;
            (p, s)
        }
        BinaryOp::Mul => {
            let raw_s = i32::from(lv.scale) + i32::from(rv.scale);
            let s = raw_s.clamp(-i32::from(MAX_DEC_PREC), i32::from(MAX_DEC_PREC)) as i8;
            let p = lv.precision.saturating_add(rv.precision).clamp(i32::from(s).max(1) as u8, MAX_DEC_PREC);
            (p, s)
        }
        BinaryOp::Div => (MAX_DEC_PREC, lv.scale.max(rv.scale).max(6).min(MAX_DEC_PREC as i8)),
        _ => unreachable!(),
    };

    let limit = max_unscaled_for_precision(out_p);
    let out_nulls = NullBuffer::union(lv.nulls(), rv.nulls());
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    let mut out = Vec::with_capacity(rows);

    macro_rules! eval_rows {
        ($op_fn:expr) => {
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) {
                    out.push(0);
                    continue;
                }
                match ($op_fn)(lv.value_unchecked(r), rv.value_unchecked(r))
                    .filter(|&v| v >= -limit && v <= limit)
                {
                    Some(v) => out.push(v),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(0); }
                }
            }
        };
    }

    match op {
        BinaryOp::Add => {
            let lf = pow10_i128((i32::from(out_s) - i32::from(lv.scale)) as u32);
            let rf = pow10_i128((i32::from(out_s) - i32::from(rv.scale)) as u32);
            eval_rows!(|a, b| scale_up(a, lf)?.checked_add(scale_up(b, rf)?));
        }
        BinaryOp::Sub => {
            let lf = pow10_i128((i32::from(out_s) - i32::from(lv.scale)) as u32);
            let rf = pow10_i128((i32::from(out_s) - i32::from(rv.scale)) as u32);
            eval_rows!(|a, b| scale_up(a, lf)?.checked_sub(scale_up(b, rf)?));
        }
        BinaryOp::Mod => {
            let lf = pow10_i128((i32::from(out_s) - i32::from(lv.scale)) as u32);
            let rf = pow10_i128((i32::from(out_s) - i32::from(rv.scale)) as u32);
            eval_rows!(|a, b| {
                let (la, rb) = (scale_up(a, lf)?, scale_up(b, rf)?);
                if rb == 0 { None } else { la.checked_rem(rb) }
            });
        }
        BinaryOp::Mul => {
            let shift = i32::from(out_s) - (i32::from(lv.scale) + i32::from(rv.scale));
            let fac = pow10_i128(shift.unsigned_abs());
            eval_rows!(|a: i128, b: i128| {
                let prod = a.checked_mul(b)?;
                if shift == 0 { Some(prod) }
                else if shift < 0 { fac.map(|f| prod / f) }
                else { fac.and_then(|f| prod.checked_mul(f)) }
            });
        }
        BinaryOp::Div => {
            let shift = i32::from(out_s) + i32::from(rv.scale) - i32::from(lv.scale);
            let fac = pow10_i128(shift.unsigned_abs());
            eval_rows!(|a: i128, b: i128| {
                if b == 0 { return None; }
                let scaled_a = if shift == 0 { Some(a) }
                    else if shift > 0 { fac.and_then(|f| a.checked_mul(f)) }
                    else { fac.map(|f| a / f) };
                scaled_a?.checked_div(b)
            });
        }
        _ => unreachable!(),
    }

    let arr = Decimal128Array::new(ScalarBuffer::from(out), out_nulls)
        .with_precision_and_scale(out_p, out_s)
        .map_err(|e| PlanError::ExprEval(format!("decimal result type: {e}")))?;
    Ok(Arc::new(arr))
}

pub(crate) fn eval_decimal_cmp(
    left: &ColumnarValue, op: BinaryOp, right: &ColumnarValue,
    batch: &DeltaBatch, faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let lv = DecView::from_val(left)
        .ok_or_else(|| PlanError::ExprEval(format!("unsupported decimal cmp {:?}", left.data_type())))?;
    let rv = DecView::from_val(right)
        .ok_or_else(|| PlanError::ExprEval(format!("unsupported decimal cmp {:?}", right.data_type())))?;

    let common_s = lv.scale.max(rv.scale);
    let lf = pow10_i128((i32::from(common_s) - i32::from(lv.scale)) as u32);
    let rf = pow10_i128((i32::from(common_s) - i32::from(rv.scale)) as u32);
    let out_nulls = NullBuffer::union(lv.nulls(), rv.nulls());
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    let mut b = BooleanBufferBuilder::new(rows);

    for r in 0..rows {
        if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) {
            b.append(false);
            continue;
        }
        match (scale_up(lv.value_unchecked(r), lf), scale_up(rv.value_unchecked(r), rf)) {
            (Some(la), Some(rb)) => b.append(apply_ordering(la.cmp(&rb), op)),
            _ => {
                faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                b.append(false);
            }
        }
    }
    Ok(Arc::new(BooleanArray::new(b.finish(), out_nulls)))
}

pub(crate) fn cast_to_decimal128(
    mut src: EvalOut, precision: u8, scale: i8, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    if !(1..=MAX_DEC_PREC).contains(&precision) || scale < 0 || (scale as u8) > precision {
        return Err(PlanError::ExprEval(format!("invalid Decimal128({precision}, {scale})")));
    }
    let rows = batch.num_rows();
    let limit = max_unscaled_for_precision(precision);
    let dt = src.val.data_type();
    let mut vals: Vec<Option<i128>> = Vec::with_capacity(rows);

    match dt {
        DataType::Decimal128(_, src_s) => {
            let dv = DecView::from_val(&src.val).expect("dec");
            let nulls = dv.nulls();
            for r in 0..rows {
                if nulls.is_some_and(|n| n.is_null(r)) { vals.push(None); }
                else if let Some(v) = rescale_i128(dv.value_unchecked(r), src_s, scale)
                    .filter(|&v| v >= -limit && v <= limit)
                {
                    vals.push(Some(v));
                } else {
                    src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                    vals.push(None);
                }
            }
        }
        DataType::Int64 | DataType::Int32 => {
            let dv = DecView::from_val(&src.val).expect("int");
            let fac = pow10_i128(scale as u32);
            let nulls = dv.nulls();
            for r in 0..rows {
                if nulls.is_some_and(|n| n.is_null(r)) { vals.push(None); }
                else if let Some(x) = scale_up(dv.value_unchecked(r), fac)
                    .filter(|&v| v >= -limit && v <= limit)
                {
                    vals.push(Some(x));
                } else {
                    src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                    vals.push(None);
                }
            }
        }
        DataType::Float64 => {
            let arr = src.val.into_array(rows, batch, &mut src.faults)?;
            let a = arr.as_any().downcast_ref::<Float64Array>().expect("f64");
            let factor = 10_f64.powi(i32::from(scale));
            for r in 0..rows {
                if a.is_null(r) { vals.push(None); continue; }
                let f = a.value(r);
                let scaled = (f * factor).round();
                if !f.is_finite() || !scaled.is_finite() || scaled < (i128::MIN as f64) || scaled > (i128::MAX as f64) {
                    src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                    vals.push(None);
                } else {
                    let v = scaled as i128;
                    if v >= -limit && v <= limit { vals.push(Some(v)); }
                    else { src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); vals.push(None); }
                }
            }
        }
        DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => {
            let sv = StrArg::from_val(&src.val);
            for r in 0..rows {
                match sv.get(r) {
                    None => vals.push(None),
                    Some(text) => match parse_decimal128_str(text, precision, scale) {
                        Some(v) => vals.push(Some(v)),
                        None => { src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); vals.push(None); }
                    },
                }
            }
        }
        DataType::Null => vals.resize(rows, None),
        other => return Err(PlanError::ExprEval(format!("cannot CAST {other:?} to Decimal128({precision},{scale})"))),
    }
    let arr = Decimal128Array::from(vals)
        .with_precision_and_scale(precision, scale)
        .map_err(|e| PlanError::ExprEval(e.to_string()))?;
    Ok(EvalOut { val: ColumnarValue::Array(Arc::new(arr)), faults: src.faults })
}
