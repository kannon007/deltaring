//! Vectorized numeric & Decimal128 math scalar functions (`Abs`, `Round`, `Floor`, `Ceil`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Hoists type/op
//! dispatch and constant rounding factors outside row loops; writes directly to `ScalarBuffer`.

use std::sync::Arc;

use arrow_array::{Array, Decimal128Array, Float64Array, Int64Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr_decimal::{max_unscaled_for_precision, pow10_i128};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;
use crate::expr_val::{ColumnarValue, IntArg};

#[inline]
fn round_dec_val(v: i128, shift: i128, func: ScalarFunc) -> Option<i128> {
    if shift <= 0 {
        return Some(v);
    }
    if shift > 38 {
        return match func {
            ScalarFunc::Round => Some(0),
            ScalarFunc::Floor => (v >= 0).then_some(0),
            ScalarFunc::Ceil => (v <= 0).then_some(0),
            _ => Some(0),
        };
    }
    let fac = pow10_i128(shift as u32)?;
    let (q, rem) = (v / fac, v % fac);
    let adj = match func {
        ScalarFunc::Floor => if rem < 0 { q.checked_sub(1) } else { Some(q) },
        ScalarFunc::Ceil => if rem > 0 { q.checked_add(1) } else { Some(q) },
        ScalarFunc::Round => {
            if rem.abs() >= fac / 2 {
                if v >= 0 { q.checked_add(1) } else { q.checked_sub(1) }
            } else {
                Some(q)
            }
        }
        _ => Some(q),
    };
    adj.and_then(|x| x.checked_mul(fac))
}

pub(crate) fn eval_math_fn(
    func: ScalarFunc, args: &[ColumnarValue], rows: usize, batch: &DeltaBatch, mut faults: FaultSet,
) -> Result<EvalOut, PlanError> {
    if args.is_empty() || (func != ScalarFunc::Round && args.len() != 1) || args.len() > 2 {
        return Err(PlanError::ExprEval(format!("{func:?} invalid argument count")));
    }
    let a0 = args[0].to_array(rows, batch, &mut faults)?;
    let digits_arg = args.get(1).map(IntArg::from_val);
    let const_digits = match &digits_arg {
        None => Some(0i64),
        Some(arg) => arg.as_const().map(|o| o.unwrap_or(0)),
    };

    match a0.data_type() {
        DataType::Int64 => {
            if func != ScalarFunc::Abs {
                return Ok(EvalOut { val: ColumnarValue::Array(a0), faults });
            }
            let a = a0.as_any().downcast_ref::<Int64Array>().expect("i64");
            let has_nulls = a.null_count() > 0;
            let mut out = Vec::with_capacity(rows);
            for (r, &v) in a.values().iter().enumerate() {
                if has_nulls && a.is_null(r) { out.push(0); continue; }
                match v.checked_abs() {
                    Some(x) => out.push(x),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(0); }
                }
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Int64Array::new(ScalarBuffer::from(out), a.nulls().cloned()))), faults })
        }
        DataType::Float64 => {
            let a = a0.as_any().downcast_ref::<Float64Array>().expect("f64");
            let has_nulls = a.null_count() > 0;
            let vals = a.values();
            let mut out = Vec::with_capacity(rows);
            macro_rules! run_f {
                ($op:expr) => {
                    for (r, &v) in vals.iter().enumerate() {
                        if has_nulls && a.is_null(r) { out.push(0.0); continue; }
                        let res = ($op)(r, v);
                        if res.is_finite() { out.push(res); }
                        else { faults.record(batch, r, DlqErrorCode::NonFiniteFloat); out.push(0.0); }
                    }
                };
            }
            match func {
                ScalarFunc::Abs => run_f!(|_, v: f64| v.abs()),
                ScalarFunc::Floor => run_f!(|_, v: f64| v.floor()),
                ScalarFunc::Ceil => run_f!(|_, v: f64| v.ceil()),
                ScalarFunc::Round => {
                    if let Some(d) = const_digits {
                        let f = 10_f64.powi(d.clamp(-15, 15) as i32);
                        run_f!(|_, v: f64| (v * f).round() / f);
                    } else {
                        let dv = digits_arg.as_ref().expect("digits");
                        run_f!(|r, v: f64| {
                            let f = 10_f64.powi(dv.get(r).unwrap_or(0).clamp(-15, 15) as i32);
                            (v * f).round() / f
                        });
                    }
                }
                _ => unreachable!(),
            }
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(Float64Array::new(ScalarBuffer::from(out), a.nulls().cloned()))), faults })
        }
        DataType::Decimal128(p, s) => {
            let a = a0.as_any().downcast_ref::<Decimal128Array>().expect("dec");
            let has_nulls = a.null_count() > 0;
            let limit = max_unscaled_for_precision(*p);
            let mut out = Vec::with_capacity(rows);
            for (r, &v) in a.values().iter().enumerate() {
                if has_nulls && a.is_null(r) { out.push(0); continue; }
                let res = match func {
                    ScalarFunc::Abs => v.checked_abs(),
                    ScalarFunc::Floor | ScalarFunc::Ceil => round_dec_val(v, i128::from(*s), func),
                    ScalarFunc::Round => {
                        let td = match const_digits {
                            Some(d) => d,
                            None => digits_arg.as_ref().and_then(|g| g.get(r)).unwrap_or(0),
                        };
                        round_dec_val(v, i128::from(*s) - i128::from(td), func)
                    }
                    _ => unreachable!(),
                };
                match res.filter(|&x| x >= -limit && x <= limit) {
                    Some(x) => out.push(x),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(0); }
                }
            }
            let arr = Decimal128Array::new(ScalarBuffer::from(out), a.nulls().cloned())
                .with_precision_and_scale(*p, *s)
                .map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Ok(EvalOut { val: ColumnarValue::Array(Arc::new(arr)), faults })
        }
        other => Err(PlanError::ExprEval(format!("{func:?} unsupported type {other:?}"))),
    }
}
