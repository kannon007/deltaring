//! Vectorized numeric & Decimal128 math scalar functions (`Abs`, `Round`, `Floor`, `Ceil`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Every overflow or
//! non-finite float routes strictly to `1-bit dlq_mask`.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Decimal128Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr_decimal::{fits_precision, pow10_i128};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::ScalarFunc;
use crate::expr_str::as_i64_opt;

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
                if a.is_null(r) {
                    out.push(None);
                    continue;
                }
                let v = a.value(r);
                let res = if func == ScalarFunc::Abs { v.checked_abs() } else { Some(v) };
                match res {
                    Some(x) => out.push(Some(x)),
                    None => {
                        faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(Some(0));
                    }
                }
            }
            Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults })
        }
        DataType::Float64 => {
            let a = args[0].as_any().downcast_ref::<Float64Array>().expect("f64");
            let mut out = Vec::with_capacity(rows);
            for r in 0..rows {
                if a.is_null(r) {
                    out.push(None);
                    continue;
                }
                let v = a.value(r);
                let digits = args.get(1).and_then(|d| as_i64_opt(d, r)).unwrap_or(0).clamp(-15, 15) as i32;
                let res = match func {
                    ScalarFunc::Abs => v.abs(),
                    ScalarFunc::Floor => v.floor(),
                    ScalarFunc::Ceil => v.ceil(),
                    ScalarFunc::Round => {
                        let f = 10_f64.powi(digits);
                        (v * f).round() / f
                    }
                    _ => unreachable!(),
                };
                if res.is_finite() {
                    out.push(Some(res));
                } else {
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
                if a.is_null(r) {
                    out.push(None);
                    continue;
                }
                let v = a.value(r);
                let res = match func {
                    ScalarFunc::Abs => v.checked_abs(),
                    ScalarFunc::Floor | ScalarFunc::Ceil | ScalarFunc::Round => {
                        let td = if func == ScalarFunc::Round {
                            args.get(1).and_then(|d| as_i64_opt(d, r)).unwrap_or(0)
                        } else {
                            0
                        };
                        let shift = i128::from(*s) - i128::from(td);
                        if shift <= 0 {
                            Some(v)
                        } else if shift > 38 {
                            match func {
                                ScalarFunc::Round => Some(0),
                                ScalarFunc::Floor => (v >= 0).then_some(0),
                                ScalarFunc::Ceil => (v <= 0).then_some(0),
                                _ => Some(0),
                            }
                        } else if let Some(fac) = pow10_i128(shift as u32) {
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
                        } else {
                            None
                        }
                    }
                    _ => unreachable!(),
                };
                match res.filter(|&x| fits_precision(x, *p)) {
                    Some(x) => out.push(Some(x)),
                    None => {
                        faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(Some(0));
                    }
                }
            }
            let arr = Decimal128Array::from(out)
                .with_precision_and_scale(*p, *s)
                .map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Ok(EvalOut { array: Arc::new(arr), faults })
        }
        other => Err(PlanError::ExprEval(format!("{func:?} unsupported type {other:?}"))),
    }
}
