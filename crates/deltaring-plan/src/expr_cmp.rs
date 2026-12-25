//! Vectorized lossless comparison kernels for [`DlqSafeExpr`] supporting `Scalar` & `Array`
//! operands, hoisted operator dispatch, direct `BooleanBufferBuilder`, and zero-copy null unions.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
    TimestampMicrosecondArray,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer};
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr::{BinaryOp, LiteralValue};
use crate::expr_decimal::{eval_decimal_cmp, is_decimal_pair};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_val::{ColumnarValue, StrArg};

/// Lossless exact comparison between an `i64` and a finite `f64` over `[-2^63, 2^63)`.
#[inline]
pub(crate) fn cmp_i64_f64(i: i64, f: f64) -> Ordering {
    if f >= 9_223_372_036_854_775_808.0 { return Ordering::Less; }
    if f < -9_223_372_036_854_775_808.0 { return Ordering::Greater; }
    let trunc = f.trunc() as i64;
    match i.cmp(&trunc) {
        Ordering::Equal => {
            let frac = f - f.trunc();
            if frac > 0.0 { Ordering::Less } else if frac < 0.0 { Ordering::Greater } else { Ordering::Equal }
        }
        ord => ord,
    }
}

#[inline]
pub(crate) fn apply_ordering(ord: Ordering, op: BinaryOp) -> bool {
    match op {
        BinaryOp::Eq => ord == Ordering::Equal,
        BinaryOp::NotEq => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::LtEq => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::GtEq => ord != Ordering::Less,
        _ => unreachable!(),
    }
}

#[inline]
fn flip_cmp(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Eq => BinaryOp::Eq,
        BinaryOp::NotEq => BinaryOp::NotEq,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => unreachable!(),
    }
}

fn cmp_slice_scalar<T: Ord + Copy>(vals: &[T], nulls: Option<&NullBuffer>, rhs: T, op: BinaryOp) -> ArrayRef {
    let mut b = BooleanBufferBuilder::new(vals.len());
    match op {
        BinaryOp::Eq => for &v in vals { b.append(v == rhs); },
        BinaryOp::NotEq => for &v in vals { b.append(v != rhs); },
        BinaryOp::Lt => for &v in vals { b.append(v < rhs); },
        BinaryOp::LtEq => for &v in vals { b.append(v <= rhs); },
        BinaryOp::Gt => for &v in vals { b.append(v > rhs); },
        BinaryOp::GtEq => for &v in vals { b.append(v >= rhs); },
        _ => unreachable!(),
    }
    Arc::new(BooleanArray::new(b.finish(), nulls.cloned()))
}

fn cmp_slice_slice<T: Ord + Copy>(
    la: &[T], ln: Option<&NullBuffer>, ra: &[T], rn: Option<&NullBuffer>, op: BinaryOp,
) -> ArrayRef {
    let mut b = BooleanBufferBuilder::new(la.len());
    match op {
        BinaryOp::Eq => for (&x, &y) in la.iter().zip(ra) { b.append(x == y); },
        BinaryOp::NotEq => for (&x, &y) in la.iter().zip(ra) { b.append(x != y); },
        BinaryOp::Lt => for (&x, &y) in la.iter().zip(ra) { b.append(x < y); },
        BinaryOp::LtEq => for (&x, &y) in la.iter().zip(ra) { b.append(x <= y); },
        BinaryOp::Gt => for (&x, &y) in la.iter().zip(ra) { b.append(x > y); },
        BinaryOp::GtEq => for (&x, &y) in la.iter().zip(ra) { b.append(x >= y); },
        _ => unreachable!(),
    }
    Arc::new(BooleanArray::new(b.finish(), NullBuffer::union(ln, rn)))
}

fn cmp_f64_scalar(
    vals: &[f64], nulls: Option<&NullBuffer>, rhs: f64, op: BinaryOp, batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let mut b = BooleanBufferBuilder::new(vals.len());
    let has_nulls = nulls.is_some_and(|n| n.null_count() > 0);
    if !has_nulls {
        for (r, &v) in vals.iter().enumerate() {
            if !v.is_finite() {
                faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                b.append(false);
            } else {
                b.append(match op {
                    BinaryOp::Eq => v == rhs, BinaryOp::NotEq => v != rhs,
                    BinaryOp::Lt => v < rhs, BinaryOp::LtEq => v <= rhs,
                    BinaryOp::Gt => v > rhs, BinaryOp::GtEq => v >= rhs,
                    _ => unreachable!(),
                });
            }
        }
    } else {
        let n = nulls.expect("nulls");
        for (r, &v) in vals.iter().enumerate() {
            if n.is_null(r) {
                b.append(false);
            } else if !v.is_finite() {
                faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                b.append(false);
            } else {
                b.append(match op {
                    BinaryOp::Eq => v == rhs, BinaryOp::NotEq => v != rhs,
                    BinaryOp::Lt => v < rhs, BinaryOp::LtEq => v <= rhs,
                    BinaryOp::Gt => v > rhs, BinaryOp::GtEq => v >= rhs,
                    _ => unreachable!(),
                });
            }
        }
    }
    Arc::new(BooleanArray::new(b.finish(), nulls.cloned()))
}

fn cmp_f64_f64(
    la: &[f64], ln: Option<&NullBuffer>, ra: &[f64], rn: Option<&NullBuffer>,
    op: BinaryOp, batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let out_nulls = NullBuffer::union(ln, rn);
    let mut b = BooleanBufferBuilder::new(la.len());
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    for r in 0..la.len() {
        if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) {
            b.append(false);
            continue;
        }
        let (x, y) = (la[r], ra[r]);
        if !x.is_finite() || !y.is_finite() {
            faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
            b.append(false);
        } else {
            b.append(match op {
                BinaryOp::Eq => x == y, BinaryOp::NotEq => x != y,
                BinaryOp::Lt => x < y, BinaryOp::LtEq => x <= y,
                BinaryOp::Gt => x > y, BinaryOp::GtEq => x >= y,
                _ => unreachable!(),
            });
        }
    }
    Arc::new(BooleanArray::new(b.finish(), out_nulls))
}

fn cmp_scalar_scalar(l: &LiteralValue, op: BinaryOp, r: &LiteralValue) -> Result<Option<ColumnarValue>, PlanError> {
    let ord = match (l, r) {
        (LiteralValue::Int64(a), LiteralValue::Int64(b)) => Some(a.cmp(b)),
        (LiteralValue::Int64(a), LiteralValue::Float64(b)) => Some(cmp_i64_f64(*a, *b)),
        (LiteralValue::Float64(a), LiteralValue::Int64(b)) => Some(cmp_i64_f64(*b, *a).reverse()),
        (LiteralValue::Float64(a), LiteralValue::Float64(b)) => a.partial_cmp(b),
        (LiteralValue::Date32(a), LiteralValue::Date32(b)) => Some(a.cmp(b)),
        (LiteralValue::TimestampMicros(a), LiteralValue::TimestampMicros(b)) => Some(a.cmp(b)),
        (LiteralValue::Utf8(a), LiteralValue::Utf8(b)) => Some(a.cmp(b)),
        (LiteralValue::Boolean(a), LiteralValue::Boolean(b)) => Some(a.cmp(b)),
        _ => None,
    };
    Ok(ord.map(|o| ColumnarValue::Scalar(LiteralValue::Boolean(apply_ordering(o, op)))))
}

fn cmp_array_scalar(
    arr: &ArrayRef, op: BinaryOp, lit: &LiteralValue, batch: &DeltaBatch, faults: &mut FaultSet,
) -> Option<ArrayRef> {
    let rows = arr.len();
    match (arr.data_type(), lit) {
        (DataType::Int64, LiteralValue::Int64(rhs)) => {
            let a = arr.as_any().downcast_ref::<Int64Array>()?;
            Some(cmp_slice_scalar(a.values(), a.nulls(), *rhs, op))
        }
        (DataType::Int32, LiteralValue::Int64(rhs)) => {
            let a = arr.as_any().downcast_ref::<Int32Array>()?;
            let mut b = BooleanBufferBuilder::new(rows);
            for &v in a.values() { b.append(apply_ordering(i64::from(v).cmp(rhs), op)); }
            Some(Arc::new(BooleanArray::new(b.finish(), a.nulls().cloned())))
        }
        (DataType::Float64, LiteralValue::Float64(rhs)) => {
            let a = arr.as_any().downcast_ref::<Float64Array>()?;
            Some(cmp_f64_scalar(a.values(), a.nulls(), *rhs, op, batch, faults))
        }
        (DataType::Float64, LiteralValue::Int64(rhs)) => {
            let a = arr.as_any().downcast_ref::<Float64Array>()?;
            let mut b = BooleanBufferBuilder::new(rows);
            let nulls = a.nulls();
            for (r, &f) in a.values().iter().enumerate() {
                if nulls.is_some_and(|n| n.is_null(r)) { b.append(false); }
                else if !f.is_finite() { faults.record(batch, r, DlqErrorCode::NonFiniteFloat); b.append(false); }
                else { b.append(apply_ordering(cmp_i64_f64(*rhs, f).reverse(), op)); }
            }
            Some(Arc::new(BooleanArray::new(b.finish(), nulls.cloned())))
        }
        (DataType::Int64, LiteralValue::Float64(rhs)) => {
            let a = arr.as_any().downcast_ref::<Int64Array>()?;
            let mut b = BooleanBufferBuilder::new(rows);
            for &i in a.values() { b.append(apply_ordering(cmp_i64_f64(i, *rhs), op)); }
            Some(Arc::new(BooleanArray::new(b.finish(), a.nulls().cloned())))
        }
        (DataType::Date32, LiteralValue::Date32(rhs)) => {
            let a = arr.as_any().downcast_ref::<Date32Array>()?;
            Some(cmp_slice_scalar(a.values(), a.nulls(), *rhs, op))
        }
        (DataType::Timestamp(TimeUnit::Microsecond, _), LiteralValue::TimestampMicros(rhs)) => {
            let a = arr.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
            Some(cmp_slice_scalar(a.values(), a.nulls(), *rhs, op))
        }
        (DataType::Boolean, LiteralValue::Boolean(rhs)) => {
            let a = arr.as_any().downcast_ref::<BooleanArray>()?;
            let mut b = BooleanBufferBuilder::new(rows);
            for r in 0..rows { b.append(apply_ordering(a.value(r).cmp(rhs), op)); }
            Some(Arc::new(BooleanArray::new(b.finish(), a.nulls().cloned())))
        }
        (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8, LiteralValue::Utf8(rhs)) => {
            let sv = StrArg::from_array(arr);
            let mut b = BooleanBufferBuilder::new(rows);
            let nulls = arr.nulls();
            let has_nulls = nulls.is_some_and(|n| n.null_count() > 0);
            for r in 0..rows {
                if has_nulls && nulls.expect("nulls").is_null(r) { b.append(false); continue; }
                let s = sv.get(r).unwrap_or("");
                b.append(match op {
                    BinaryOp::Eq => s == rhs.as_str(), BinaryOp::NotEq => s != rhs.as_str(),
                    BinaryOp::Lt => s < rhs.as_str(), BinaryOp::LtEq => s <= rhs.as_str(),
                    BinaryOp::Gt => s > rhs.as_str(), BinaryOp::GtEq => s >= rhs.as_str(),
                    _ => unreachable!(),
                });
            }
            Some(Arc::new(BooleanArray::new(b.finish(), nulls.cloned())))
        }
        _ => None,
    }
}

fn eval_cmp_int_float_arr(
    ia: &ArrayRef, fa: &ArrayRef, rev: bool, op: BinaryOp, batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let rows = batch.num_rows();
    let out_nulls = NullBuffer::union(ia.nulls(), fa.nulls());
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    let mut b = BooleanBufferBuilder::new(rows);
    let i64a = ia.as_any().downcast_ref::<Int64Array>();
    let i32a = ia.as_any().downcast_ref::<Int32Array>();
    let f64a = fa.as_any().downcast_ref::<Float64Array>();
    let f32a = fa.as_any().downcast_ref::<Float32Array>();
    for r in 0..rows {
        if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { b.append(false); continue; }
        let i = i64a.map_or_else(|| i64::from(i32a.expect("i32").value(r)), |a| a.value(r));
        let f = f64a.map_or_else(|| f64::from(f32a.expect("f32").value(r)), |a| a.value(r));
        if !f.is_finite() {
            faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
            b.append(false);
        } else {
            let ord = cmp_i64_f64(i, f);
            b.append(apply_ordering(if rev { ord.reverse() } else { ord }, op));
        }
    }
    Arc::new(BooleanArray::new(b.finish(), out_nulls))
}

pub(crate) fn eval_comparison(
    mut left: EvalOut, op: BinaryOp, right: EvalOut, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    left.faults.merge(right.faults);
    let mut faults = left.faults;

    if left.val.is_null_type() || right.val.is_null_type() {
        return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::from(vec![None; rows]))), faults });
    }
    let (ldt, rdt) = (left.val.data_type(), right.val.data_type());
    if is_decimal_pair(&ldt, &rdt) {
        let array = eval_decimal_cmp(&left.val, op, &right.val, batch, &mut faults)?;
        return Ok(EvalOut { val: ColumnarValue::Array(array), faults });
    }
    match (&left.val, &right.val) {
        (ColumnarValue::Scalar(lv), ColumnarValue::Scalar(rv)) => {
            if let Some(folded) = cmp_scalar_scalar(lv, op, rv)? {
                return Ok(EvalOut { val: folded, faults });
            }
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(rv)) => {
            if let Some(arr) = cmp_array_scalar(la, op, rv, batch, &mut faults) {
                return Ok(EvalOut { val: ColumnarValue::Array(arr), faults });
            }
        }
        (ColumnarValue::Scalar(lv), ColumnarValue::Array(ra)) => {
            if let Some(arr) = cmp_array_scalar(ra, flip_cmp(op), lv, batch, &mut faults) {
                return Ok(EvalOut { val: ColumnarValue::Array(arr), faults });
            }
        }
        _ => {}
    }

    let la = left.val.into_array(rows, batch, &mut faults)?;
    let ra = right.val.into_array(rows, batch, &mut faults)?;
    let array: ArrayRef = match (la.data_type(), ra.data_type()) {
        (DataType::Int64, DataType::Int64) => {
            let (x, y) = (la.as_any().downcast_ref::<Int64Array>().expect("i64"), ra.as_any().downcast_ref::<Int64Array>().expect("i64"));
            cmp_slice_slice(x.values(), x.nulls(), y.values(), y.nulls(), op)
        }
        (DataType::Int32, DataType::Int32) => {
            let (x, y) = (la.as_any().downcast_ref::<Int32Array>().expect("i32"), ra.as_any().downcast_ref::<Int32Array>().expect("i32"));
            cmp_slice_slice(x.values(), x.nulls(), y.values(), y.nulls(), op)
        }
        (DataType::Int64 | DataType::Int32, DataType::Int64 | DataType::Int32) => {
            let out_nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let mut b = BooleanBufferBuilder::new(rows);
            let (li64, li32) = (la.as_any().downcast_ref::<Int64Array>(), la.as_any().downcast_ref::<Int32Array>());
            let (ri64, ri32) = (ra.as_any().downcast_ref::<Int64Array>(), ra.as_any().downcast_ref::<Int32Array>());
            for r in 0..rows {
                let x = li64.map_or_else(|| i64::from(li32.expect("i32").value(r)), |a| a.value(r));
                let y = ri64.map_or_else(|| i64::from(ri32.expect("i32").value(r)), |a| a.value(r));
                b.append(apply_ordering(x.cmp(&y), op));
            }
            Arc::new(BooleanArray::new(b.finish(), out_nulls))
        }
        (DataType::Float64, DataType::Float64) => {
            let (x, y) = (la.as_any().downcast_ref::<Float64Array>().expect("f64"), ra.as_any().downcast_ref::<Float64Array>().expect("f64"));
            cmp_f64_f64(x.values(), x.nulls(), y.values(), y.nulls(), op, batch, &mut faults)
        }
        (DataType::Float64 | DataType::Float32, DataType::Float64 | DataType::Float32) => {
            let out_nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
            let mut b = BooleanBufferBuilder::new(rows);
            let (lf64, lf32) = (la.as_any().downcast_ref::<Float64Array>(), la.as_any().downcast_ref::<Float32Array>());
            let (rf64, rf32) = (ra.as_any().downcast_ref::<Float64Array>(), ra.as_any().downcast_ref::<Float32Array>());
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { b.append(false); continue; }
                let x = lf64.map_or_else(|| f64::from(lf32.expect("f32").value(r)), |a| a.value(r));
                let y = rf64.map_or_else(|| f64::from(rf32.expect("f32").value(r)), |a| a.value(r));
                if !x.is_finite() || !y.is_finite() { faults.record(batch, r, DlqErrorCode::NonFiniteFloat); b.append(false); }
                else { b.append(apply_ordering(x.partial_cmp(&y).unwrap_or(Ordering::Equal), op)); }
            }
            Arc::new(BooleanArray::new(b.finish(), out_nulls))
        }
        (DataType::Int64 | DataType::Int32, DataType::Float64 | DataType::Float32) => {
            eval_cmp_int_float_arr(&la, &ra, false, op, batch, &mut faults)
        }
        (DataType::Float64 | DataType::Float32, DataType::Int64 | DataType::Int32) => {
            eval_cmp_int_float_arr(&ra, &la, true, op, batch, &mut faults)
        }
        (DataType::Date32, DataType::Date32) => {
            let (x, y) = (la.as_any().downcast_ref::<Date32Array>().expect("d32"), ra.as_any().downcast_ref::<Date32Array>().expect("d32"));
            cmp_slice_slice(x.values(), x.nulls(), y.values(), y.nulls(), op)
        }
        (DataType::Timestamp(TimeUnit::Microsecond, _), DataType::Timestamp(TimeUnit::Microsecond, _)) => {
            let (x, y) = (la.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts"), ra.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts"));
            cmp_slice_slice(x.values(), x.nulls(), y.values(), y.nulls(), op)
        }
        (DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) => {
            let (lv, rv) = (StrArg::from_array(&la), StrArg::from_array(&ra));
            let out_nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
            let mut b = BooleanBufferBuilder::new(rows);
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { b.append(false); continue; }
                b.append(apply_ordering(lv.get(r).unwrap_or("").cmp(rv.get(r).unwrap_or("")), op));
            }
            Arc::new(BooleanArray::new(b.finish(), out_nulls))
        }
        (DataType::Boolean, DataType::Boolean) => {
            let (x, y) = (la.as_any().downcast_ref::<BooleanArray>().expect("b"), ra.as_any().downcast_ref::<BooleanArray>().expect("b"));
            let out_nulls = NullBuffer::union(x.nulls(), y.nulls());
            let mut b = BooleanBufferBuilder::new(rows);
            for r in 0..rows { b.append(apply_ordering(x.value(r).cmp(&y.value(r)), op)); }
            Arc::new(BooleanArray::new(b.finish(), out_nulls))
        }
        (lt, rt) => return Err(PlanError::ExprEval(format!("unsupported comparison types {lt:?} {op:?} {rt:?}"))),
    };
    Ok(EvalOut { val: ColumnarValue::Array(array), faults })
}
