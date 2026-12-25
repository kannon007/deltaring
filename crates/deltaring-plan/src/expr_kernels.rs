//! Vectorized cast and arithmetic kernels for [`DlqSafeExpr`] supporting `Scalar`/`Array`,
//! hoisted type/operator/null-count dispatch, and direct `Vec<T>` -> `ScalarBuffer` writes.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array, NullArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode, LogicalNullMask};

use crate::error::PlanError;
use crate::expr::{BinaryOp, CastTargetType, LiteralValue};
use crate::expr_decimal::{cast_to_decimal128, eval_decimal_arith, is_decimal_pair};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::{parse_iso_date32, parse_iso_timestamp_us};
use crate::expr_val::{ColumnarValue, StrArg};

pub(crate) fn eval_cast(
    mut src: EvalOut,
    target: CastTargetType,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    if let CastTargetType::Decimal128 { precision, scale } = target {
        return cast_to_decimal128(src, precision, scale, batch);
    }
    let src_dt = src.val.data_type();
    if matches!(src_dt, DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) {
        if target == CastTargetType::Date32 {
            let sv = StrArg::from_val(&src.val);
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match sv.get(r) {
                    None => out.push(None),
                    Some(s) => match parse_iso_date32(s) {
                        Some(d) => out.push(Some(d)),
                        None => { src.faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                    },
                }
            }
            return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Date32Array::from(out))), faults: src.faults });
        }
        if target == CastTargetType::TimestampMicros {
            let sv = StrArg::from_val(&src.val);
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                match sv.get(r) {
                    None => out.push(None),
                    Some(s) => match parse_iso_timestamp_us(s) {
                        Some(us) => out.push(Some(us)),
                        None => { src.faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                    },
                }
            }
            return Ok(EvalOut { val: ColumnarValue::Array(Arc::new(TimestampMicrosecondArray::from(out))), faults: src.faults });
        }
    }
    let src_arr = src.val.into_array(rows, batch, &mut src.faults)?;
    let dt = target.to_arrow_type();
    let opts = CastOptions { safe: true, ..Default::default() };
    let casted = cast_with_options(&src_arr, &dt, &opts)
        .map_err(|e| PlanError::ExprEval(format!("CAST to {dt:?} failed: {e}")))?;

    let complex_nulls = matches!(
        src_arr.data_type(),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) | DataType::Union(_, _)
    );
    if complex_nulls || casted.null_count() != src_arr.null_count() {
        let src_nulls = LogicalNullMask::from_array(src_arr.as_ref());
        let dst_nulls = LogicalNullMask::from_array(casted.as_ref());
        for r in 0..rows {
            if src_nulls.is_valid(r) && dst_nulls.is_null(r) {
                src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
            }
        }
    }
    if target == CastTargetType::Float64 {
        let f_arr = casted.as_any().downcast_ref::<Float64Array>()
            .ok_or_else(|| PlanError::ExprEval("expected Float64Array after cast".to_string()))?;
        let vals = f_arr.values();
        let has_nulls = f_arr.null_count() > 0;
        let all_finite = if !has_nulls {
            vals.iter().all(|v| v.is_finite())
        } else {
            (0..rows).all(|r| f_arr.is_null(r) || vals[r].is_finite())
        };
        if !all_finite {
            let mut clean = Vec::with_capacity(rows);
            for (r, &v) in vals.iter().enumerate() {
                if has_nulls && f_arr.is_null(r) {
                    clean.push(0.0);
                } else if v.is_finite() {
                    clean.push(v);
                } else {
                    src.faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                    clean.push(0.0);
                }
            }
            return Ok(EvalOut {
                val: ColumnarValue::Array(Arc::new(Float64Array::new(ScalarBuffer::from(clean), f_arr.nulls().cloned()))),
                faults: src.faults,
            });
        }
    }
    Ok(EvalOut { val: ColumnarValue::Array(casted), faults: src.faults })
}

#[inline]
fn i64_op(a: i64, b: i64, op: BinaryOp) -> Option<i64> {
    match op {
        BinaryOp::Add => a.checked_add(b), BinaryOp::Sub => a.checked_sub(b),
        BinaryOp::Mul => a.checked_mul(b), BinaryOp::Div => a.checked_div(b),
        BinaryOp::Mod => a.checked_rem(b), _ => unreachable!(),
    }
}

#[inline]
fn f64_op_checked(a: f64, b: f64, op: BinaryOp) -> Option<f64> {
    let res = match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        BinaryOp::Div => { if b == 0.0 || !b.is_finite() { return None; } a / b }
        BinaryOp::Mod => { if b == 0.0 || !a.is_finite() || !b.is_finite() { return None; } a % b }
        _ => unreachable!(),
    };
    res.is_finite().then_some(res)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn run_scalar_kernel<T: Copy>(
    vals: &[T], nulls: Option<&NullBuffer>, rhs: T, rev: bool, zero: T,
    code: DlqErrorCode, batch: &DeltaBatch, faults: &mut FaultSet,
    op_fn: impl Fn(T, T) -> Option<T>,
) -> Vec<T> {
    let mut out = Vec::with_capacity(vals.len());
    if nulls.is_none_or(|n| n.null_count() == 0) {
        for (r, &v) in vals.iter().enumerate() {
            let (a, b) = if rev { (rhs, v) } else { (v, rhs) };
            match op_fn(a, b) {
                Some(x) => out.push(x),
                None => { faults.record(batch, r, code); out.push(zero); }
            }
        }
    } else {
        let n = nulls.expect("nulls");
        for (r, &v) in vals.iter().enumerate() {
            if n.is_null(r) { out.push(zero); continue; }
            let (a, b) = if rev { (rhs, v) } else { (v, rhs) };
            match op_fn(a, b) {
                Some(x) => out.push(x),
                None => { faults.record(batch, r, code); out.push(zero); }
            }
        }
    }
    out
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn run_binary_kernel<T: Copy>(
    la: &[T], ra: &[T], out_nulls: Option<&NullBuffer>, zero: T,
    code: DlqErrorCode, batch: &DeltaBatch, faults: &mut FaultSet,
    op_fn: impl Fn(T, T) -> Option<T>,
) -> Vec<T> {
    let mut out = Vec::with_capacity(la.len());
    if out_nulls.is_none_or(|n| n.null_count() == 0) {
        for (r, (&a, &b)) in la.iter().zip(ra).enumerate() {
            match op_fn(a, b) {
                Some(x) => out.push(x),
                None => { faults.record(batch, r, code); out.push(zero); }
            }
        }
    } else {
        let n = out_nulls.expect("nulls");
        for r in 0..la.len() {
            if n.is_null(r) { out.push(zero); continue; }
            match op_fn(la[r], ra[r]) {
                Some(x) => out.push(x),
                None => { faults.record(batch, r, code); out.push(zero); }
            }
        }
    }
    out
}

fn arith_i64_scalar(
    vals: &[i64], nulls: Option<&NullBuffer>, rhs: i64, rev: bool, op: BinaryOp,
    batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let c = DlqErrorCode::CastOrNumericOverflow;
    let out = match op {
        BinaryOp::Add => run_scalar_kernel(vals, nulls, rhs, rev, 0, c, batch, faults, i64::checked_add),
        BinaryOp::Sub => run_scalar_kernel(vals, nulls, rhs, rev, 0, c, batch, faults, i64::checked_sub),
        BinaryOp::Mul => run_scalar_kernel(vals, nulls, rhs, rev, 0, c, batch, faults, i64::checked_mul),
        BinaryOp::Div => run_scalar_kernel(vals, nulls, rhs, rev, 0, c, batch, faults, i64::checked_div),
        BinaryOp::Mod => run_scalar_kernel(vals, nulls, rhs, rev, 0, c, batch, faults, i64::checked_rem),
        _ => unreachable!(),
    };
    Arc::new(Int64Array::new(ScalarBuffer::from(out), nulls.cloned()))
}

fn arith_i64_i64(
    la: &[i64], ln: Option<&NullBuffer>, ra: &[i64], rn: Option<&NullBuffer>,
    op: BinaryOp, batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let out_nulls = NullBuffer::union(ln, rn);
    let c = DlqErrorCode::CastOrNumericOverflow;
    let out = match op {
        BinaryOp::Add => run_binary_kernel(la, ra, out_nulls.as_ref(), 0, c, batch, faults, i64::checked_add),
        BinaryOp::Sub => run_binary_kernel(la, ra, out_nulls.as_ref(), 0, c, batch, faults, i64::checked_sub),
        BinaryOp::Mul => run_binary_kernel(la, ra, out_nulls.as_ref(), 0, c, batch, faults, i64::checked_mul),
        BinaryOp::Div => run_binary_kernel(la, ra, out_nulls.as_ref(), 0, c, batch, faults, i64::checked_div),
        BinaryOp::Mod => run_binary_kernel(la, ra, out_nulls.as_ref(), 0, c, batch, faults, i64::checked_rem),
        _ => unreachable!(),
    };
    Arc::new(Int64Array::new(ScalarBuffer::from(out), out_nulls))
}

#[inline] fn f64_add(a: f64, b: f64) -> Option<f64> { let x = a + b; x.is_finite().then_some(x) }
#[inline] fn f64_sub(a: f64, b: f64) -> Option<f64> { let x = a - b; x.is_finite().then_some(x) }
#[inline] fn f64_mul(a: f64, b: f64) -> Option<f64> { let x = a * b; x.is_finite().then_some(x) }
#[inline] fn f64_div(a: f64, b: f64) -> Option<f64> {
    if b == 0.0 || !b.is_finite() { return None; }
    let x = a / b; x.is_finite().then_some(x)
}
#[inline] fn f64_mod(a: f64, b: f64) -> Option<f64> {
    if b == 0.0 || !a.is_finite() || !b.is_finite() { return None; }
    let x = a % b; x.is_finite().then_some(x)
}

fn arith_f64_scalar(
    vals: &[f64], nulls: Option<&NullBuffer>, rhs: f64, rev: bool, op: BinaryOp,
    batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let c = DlqErrorCode::NonFiniteFloat;
    let out = match op {
        BinaryOp::Add => run_scalar_kernel(vals, nulls, rhs, rev, 0.0, c, batch, faults, f64_add),
        BinaryOp::Sub => run_scalar_kernel(vals, nulls, rhs, rev, 0.0, c, batch, faults, f64_sub),
        BinaryOp::Mul => run_scalar_kernel(vals, nulls, rhs, rev, 0.0, c, batch, faults, f64_mul),
        BinaryOp::Div => run_scalar_kernel(vals, nulls, rhs, rev, 0.0, c, batch, faults, f64_div),
        BinaryOp::Mod => run_scalar_kernel(vals, nulls, rhs, rev, 0.0, c, batch, faults, f64_mod),
        _ => unreachable!(),
    };
    Arc::new(Float64Array::new(ScalarBuffer::from(out), nulls.cloned()))
}

fn arith_f64_f64(
    la: &[f64], ln: Option<&NullBuffer>, ra: &[f64], rn: Option<&NullBuffer>,
    op: BinaryOp, batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let out_nulls = NullBuffer::union(ln, rn);
    let c = DlqErrorCode::NonFiniteFloat;
    let out = match op {
        BinaryOp::Add => run_binary_kernel(la, ra, out_nulls.as_ref(), 0.0, c, batch, faults, f64_add),
        BinaryOp::Sub => run_binary_kernel(la, ra, out_nulls.as_ref(), 0.0, c, batch, faults, f64_sub),
        BinaryOp::Mul => run_binary_kernel(la, ra, out_nulls.as_ref(), 0.0, c, batch, faults, f64_mul),
        BinaryOp::Div => run_binary_kernel(la, ra, out_nulls.as_ref(), 0.0, c, batch, faults, f64_div),
        BinaryOp::Mod => run_binary_kernel(la, ra, out_nulls.as_ref(), 0.0, c, batch, faults, f64_mod),
        _ => unreachable!(),
    };
    Arc::new(Float64Array::new(ScalarBuffer::from(out), out_nulls))
}

fn arith_scalar_scalar(
    l: &LiteralValue, op: BinaryOp, r: &LiteralValue, rows: usize, batch: &DeltaBatch, faults: &mut FaultSet,
) -> Option<ColumnarValue> {
    let fold_f64 = |a: f64, b: f64, f: &mut FaultSet| match f64_op_checked(a, b, op) {
        Some(v) => ColumnarValue::Scalar(LiteralValue::Float64(v)),
        None => {
            for row in 0..rows { f.record(batch, row, DlqErrorCode::NonFiniteFloat); }
            ColumnarValue::Scalar(LiteralValue::Float64(0.0))
        }
    };
    match (l, r) {
        (LiteralValue::Int64(a), LiteralValue::Int64(b)) => match i64_op(*a, *b, op) {
            Some(v) => Some(ColumnarValue::Scalar(LiteralValue::Int64(v))),
            None => {
                for row in 0..rows { faults.record(batch, row, DlqErrorCode::CastOrNumericOverflow); }
                Some(ColumnarValue::Scalar(LiteralValue::Int64(0)))
            }
        },
        (LiteralValue::Float64(a), LiteralValue::Float64(b)) => Some(fold_f64(*a, *b, faults)),
        (LiteralValue::Int64(a), LiteralValue::Float64(b)) => Some(fold_f64(*a as f64, *b, faults)),
        (LiteralValue::Float64(a), LiteralValue::Int64(b)) => Some(fold_f64(*a, *b as f64, faults)),
        _ => None,
    }
}

pub(crate) fn eval_arithmetic(
    mut left: EvalOut, op: BinaryOp, right: EvalOut, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    left.faults.merge(right.faults);
    let mut faults = left.faults;

    let (ldt, rdt) = (left.val.data_type(), right.val.data_type());
    if ldt == DataType::Null || rdt == DataType::Null {
        let dt = if ldt == DataType::Null { &rdt } else { &ldt };
        let array: ArrayRef = match dt {
            DataType::Int64 | DataType::Int32 => Arc::new(Int64Array::from(vec![None; rows])),
            DataType::Float64 | DataType::Float32 => Arc::new(Float64Array::from(vec![None; rows])),
            DataType::Decimal128(p, s) => Arc::new(
                arrow_array::Decimal128Array::from(vec![None; rows])
                    .with_precision_and_scale(*p, *s).map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ),
            DataType::Null => Arc::new(NullArray::new(rows)),
            other => return Err(PlanError::ExprEval(format!("unsupported arithmetic operand type {other:?}"))),
        };
        return Ok(EvalOut { val: ColumnarValue::Array(array), faults });
    }
    if is_decimal_pair(&ldt, &rdt) {
        let array = eval_decimal_arith(&left.val, op, &right.val, batch, &mut faults)?;
        return Ok(EvalOut { val: ColumnarValue::Array(array), faults });
    }
    match (&left.val, &right.val) {
        (ColumnarValue::Scalar(lv), ColumnarValue::Scalar(rv)) => {
            if let Some(folded) = arith_scalar_scalar(lv, op, rv, rows, batch, &mut faults) {
                return Ok(EvalOut { val: folded, faults });
            }
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(LiteralValue::Int64(rv))) if la.data_type() == &DataType::Int64 => {
            let a = la.as_any().downcast_ref::<Int64Array>().expect("i64");
            return Ok(EvalOut { val: ColumnarValue::Array(arith_i64_scalar(a.values(), a.nulls(), *rv, false, op, batch, &mut faults)), faults });
        }
        (ColumnarValue::Scalar(LiteralValue::Int64(lv)), ColumnarValue::Array(ra)) if ra.data_type() == &DataType::Int64 => {
            let a = ra.as_any().downcast_ref::<Int64Array>().expect("i64");
            return Ok(EvalOut { val: ColumnarValue::Array(arith_i64_scalar(a.values(), a.nulls(), *lv, true, op, batch, &mut faults)), faults });
        }
        (ColumnarValue::Array(la), ColumnarValue::Scalar(LiteralValue::Float64(rv))) if la.data_type() == &DataType::Float64 => {
            let a = la.as_any().downcast_ref::<Float64Array>().expect("f64");
            return Ok(EvalOut { val: ColumnarValue::Array(arith_f64_scalar(a.values(), a.nulls(), *rv, false, op, batch, &mut faults)), faults });
        }
        (ColumnarValue::Scalar(LiteralValue::Float64(lv)), ColumnarValue::Array(ra)) if ra.data_type() == &DataType::Float64 => {
            let a = ra.as_any().downcast_ref::<Float64Array>().expect("f64");
            return Ok(EvalOut { val: ColumnarValue::Array(arith_f64_scalar(a.values(), a.nulls(), *lv, true, op, batch, &mut faults)), faults });
        }
        _ => {}
    }

    let la = left.val.into_array(rows, batch, &mut faults)?;
    let ra = right.val.into_array(rows, batch, &mut faults)?;
    match (la.data_type(), ra.data_type()) {
        (DataType::Int64, DataType::Int64) => {
            let (x, y) = (la.as_any().downcast_ref::<Int64Array>().expect("i64"), ra.as_any().downcast_ref::<Int64Array>().expect("i64"));
            Ok(EvalOut { val: ColumnarValue::Array(arith_i64_i64(x.values(), x.nulls(), y.values(), y.nulls(), op, batch, &mut faults)), faults })
        }
        (DataType::Float64, DataType::Float64) => {
            let (x, y) = (la.as_any().downcast_ref::<Float64Array>().expect("f64"), ra.as_any().downcast_ref::<Float64Array>().expect("f64"));
            Ok(EvalOut { val: ColumnarValue::Array(arith_f64_f64(x.values(), x.nulls(), y.values(), y.nulls(), op, batch, &mut faults)), faults })
        }
        (DataType::Int64 | DataType::Int32, DataType::Int64 | DataType::Int32) => {
            let out_nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
            let mut out = Vec::with_capacity(rows);
            let (li64, li32) = (la.as_any().downcast_ref::<Int64Array>(), la.as_any().downcast_ref::<Int32Array>());
            let (ri64, ri32) = (ra.as_any().downcast_ref::<Int64Array>(), ra.as_any().downcast_ref::<Int32Array>());
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { out.push(0); continue; }
                let a = li64.map_or_else(|| i64::from(li32.expect("i32").value(r)), |x| x.value(r));
                let b = ri64.map_or_else(|| i64::from(ri32.expect("i32").value(r)), |x| x.value(r));
                match i64_op(a, b, op) {
                    Some(v) => out.push(v),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(0); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Int64Array::new(ScalarBuffer::from(out), out_nulls))), faults })
        }
        (DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Float32,
         DataType::Int64 | DataType::Int32 | DataType::Float64 | DataType::Float32) => {
            let out_nulls = NullBuffer::union(la.nulls(), ra.nulls());
            let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
            let mut out = Vec::with_capacity(rows);
            let (lf64, lf32, li64, li32) = (la.as_any().downcast_ref::<Float64Array>(), la.as_any().downcast_ref::<Float32Array>(), la.as_any().downcast_ref::<Int64Array>(), la.as_any().downcast_ref::<Int32Array>());
            let (rf64, rf32, ri64, ri32) = (ra.as_any().downcast_ref::<Float64Array>(), ra.as_any().downcast_ref::<Float32Array>(), ra.as_any().downcast_ref::<Int64Array>(), ra.as_any().downcast_ref::<Int32Array>());
            for r in 0..rows {
                if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) { out.push(0.0); continue; }
                let a = lf64.map(|x| x.value(r)).or_else(|| lf32.map(|x| f64::from(x.value(r))))
                    .or_else(|| li64.map(|x| x.value(r) as f64)).unwrap_or_else(|| f64::from(li32.expect("i32").value(r)));
                let b = rf64.map(|x| x.value(r)).or_else(|| rf32.map(|x| f64::from(x.value(r))))
                    .or_else(|| ri64.map(|x| x.value(r) as f64)).unwrap_or_else(|| f64::from(ri32.expect("i32").value(r)));
                match f64_op_checked(a, b, op) {
                    Some(v) => out.push(v),
                    None => { faults.record(batch, r, DlqErrorCode::NonFiniteFloat); out.push(0.0); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Float64Array::new(ScalarBuffer::from(out), out_nulls))), faults })
        }
        (lt, rt) => Err(PlanError::ExprEval(format!("unsupported arithmetic types {lt:?} {op:?} {rt:?}"))),
    }
}
