//! Widened common supertype inference and DLQ-safe branch coercion for `CASE` / `COALESCE`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Computes the lossless widened supertype across all non-`Null` branches (preventing silent
//! narrowing/truncation) and records `CastOrNumericOverflow` / `NonFiniteFloat` per branch in
//! [`FaultSet`] whenever casting a non-null value yields `NULL` or a non-finite float.

use std::sync::Arc;

use arrow_array::{new_null_array, Array, ArrayRef, Float32Array, Float64Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr_eval::FaultSet;

const MAX_DEC_PREC: u8 = 38;

fn normalize_single_dt(dt: &DataType) -> DataType {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        other => other.clone(),
    }
}

fn signed_bits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(16),
        DataType::Int32 => Some(32),
        DataType::Int64 => Some(64),
        _ => None,
    }
}

fn unsigned_bits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::UInt8 => Some(8),
        DataType::UInt16 => Some(16),
        DataType::UInt32 => Some(32),
        DataType::UInt64 => Some(64),
        _ => None,
    }
}

fn float_bits(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Float16 => Some(16),
        DataType::Float32 => Some(32),
        DataType::Float64 => Some(64),
        _ => None,
    }
}

fn int_dec_precision(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 => Some(19),
        DataType::UInt64 => Some(20),
        _ => None,
    }
}

fn is_str_dt(dt: &DataType) -> bool {
    matches!(dt, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn is_bin_dt(dt: &DataType) -> bool {
    matches!(dt, DataType::Binary | DataType::LargeBinary | DataType::BinaryView)
}

fn widen_decimal(p1: u8, s1: i8, p2: u8, s2: i8) -> DataType {
    let s = s1.max(s2);
    let int_digits = (i32::from(p1) - i32::from(s1)).max(i32::from(p2) - i32::from(s2));
    let min_p = i32::from(s).max(1);
    let p = (int_digits + i32::from(s)).clamp(min_p, i32::from(MAX_DEC_PREC)) as u8;
    DataType::Decimal128(p, s)
}

fn time_unit_rank(u: &TimeUnit) -> u8 {
    match u {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// Computes the widened common supertype of two non-`Null` Arrow data types.
pub(crate) fn widen_two_types(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return normalize_single_dt(a);
    }
    if is_str_dt(a) && is_str_dt(b) {
        return DataType::Utf8View;
    }
    if is_bin_dt(a) && is_bin_dt(b) {
        return DataType::BinaryView;
    }
    if let (Some(sa), Some(sb)) = (signed_bits(a), signed_bits(b)) {
        return match sa.max(sb) {
            8 => DataType::Int8,
            16 => DataType::Int16,
            32 => DataType::Int32,
            _ => DataType::Int64,
        };
    }
    if let (Some(ua), Some(ub)) = (unsigned_bits(a), unsigned_bits(b)) {
        return match ua.max(ub) {
            8 => DataType::UInt8,
            16 => DataType::UInt16,
            32 => DataType::UInt32,
            _ => DataType::UInt64,
        };
    }
    if let Some((sb, ub)) = signed_bits(a)
        .zip(unsigned_bits(b))
        .or_else(|| signed_bits(b).zip(unsigned_bits(a)))
    {
        if ub >= 64 {
            return DataType::Decimal128(20, 0);
        }
        return match sb.max(ub.saturating_mul(2)) {
            16 => DataType::Int16,
            32 => DataType::Int32,
            _ => DataType::Int64,
        };
    }
    if let (Some(fa), Some(fb)) = (float_bits(a), float_bits(b)) {
        return match fa.max(fb) {
            16 => DataType::Float16,
            32 => DataType::Float32,
            _ => DataType::Float64,
        };
    }
    if (float_bits(a).is_some() && (int_dec_precision(b).is_some() || matches!(b, DataType::Decimal128(_, _))))
        || (float_bits(b).is_some() && (int_dec_precision(a).is_some() || matches!(a, DataType::Decimal128(_, _))))
    {
        return DataType::Float64;
    }
    match (a, b) {
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => widen_decimal(*p1, *s1, *p2, *s2),
        (DataType::Decimal128(p, s), other) | (other, DataType::Decimal128(p, s))
            if int_dec_precision(other).is_some() =>
        {
            widen_decimal(*p, *s, int_dec_precision(other).expect("int prec"), 0)
        }
        (DataType::Date32, DataType::Date64) | (DataType::Date64, DataType::Date32) => DataType::Date64,
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(u, tz))
        | (DataType::Timestamp(u, tz), DataType::Date32 | DataType::Date64) => {
            DataType::Timestamp(*u, tz.clone())
        }
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) => {
            let u = if time_unit_rank(u1) >= time_unit_rank(u2) { *u1 } else { *u2 };
            DataType::Timestamp(u, tz1.clone().or_else(|| tz2.clone()))
        }
        _ => normalize_single_dt(a),
    }
}

/// Computes the widened common supertype across all non-`Null` branch types.
pub(crate) fn common_branch_supertype<'a>(types: impl IntoIterator<Item = &'a DataType>) -> DataType {
    let mut acc: Option<DataType> = None;
    for dt in types {
        if *dt == DataType::Null {
            continue;
        }
        acc = Some(match acc {
            None => normalize_single_dt(dt),
            Some(prev) => widen_two_types(&prev, dt),
        });
    }
    acc.unwrap_or(DataType::Null)
}

fn is_non_finite_float_at(arr: &ArrayRef, r: usize) -> bool {
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        return a.is_valid(r) && !a.value(r).is_finite();
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        return a.is_valid(r) && !a.value(r).is_finite();
    }
    false
}

fn sanitize_non_finite_floats(
    arr: ArrayRef,
    faults: &mut FaultSet,
    batch: &DeltaBatch,
) -> ArrayRef {
    match arr.data_type() {
        DataType::Float64 => {
            let f_arr = arr.as_any().downcast_ref::<Float64Array>().expect("f64");
            let mut dirty = false;
            for r in 0..f_arr.len() {
                if f_arr.is_valid(r) && !f_arr.value(r).is_finite() {
                    faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                    dirty = true;
                }
            }
            if dirty {
                let clean: Float64Array = (0..f_arr.len())
                    .map(|r| f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { 0.0 }))
                    .collect();
                return Arc::new(clean);
            }
            arr
        }
        DataType::Float32 => {
            let f_arr = arr.as_any().downcast_ref::<Float32Array>().expect("f32");
            let mut dirty = false;
            for r in 0..f_arr.len() {
                if f_arr.is_valid(r) && !f_arr.value(r).is_finite() {
                    faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                    dirty = true;
                }
            }
            if dirty {
                let clean: Float32Array = (0..f_arr.len())
                    .map(|r| f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { 0.0 }))
                    .collect();
                return Arc::new(clean);
            }
            arr
        }
        _ => arr,
    }
}

/// Coerces all `CASE`/`COALESCE` branch arrays to their widened common supertype, recording
/// per-branch `CastOrNumericOverflow` / `NonFiniteFloat` faults into `branch_faults`.
pub(crate) fn unify_branch_arrays(
    arrays: Vec<ArrayRef>,
    branch_faults: &mut [FaultSet],
    batch: &DeltaBatch,
) -> Result<Vec<ArrayRef>, PlanError> {
    debug_assert_eq!(arrays.len(), branch_faults.len());
    let eff_dt = common_branch_supertype(arrays.iter().map(|a| a.data_type()));
    if eff_dt == DataType::Null {
        return Ok(arrays);
    }
    let opts = CastOptions { safe: true, ..Default::default() };
    let mut out = Vec::with_capacity(arrays.len());
    for (a, faults) in arrays.into_iter().zip(branch_faults.iter_mut()) {
        let coerced = if a.data_type() == &DataType::Null {
            new_null_array(&eff_dt, a.len())
        } else if a.data_type() == &eff_dt {
            sanitize_non_finite_floats(a, faults, batch)
        } else {
            let casted = cast_with_options(&a, &eff_dt, &opts)
                .map_err(|e| PlanError::ExprEval(format!("branch coercion to {eff_dt:?}: {e}")))?;
            for r in 0..a.len() {
                if !a.is_null(r) && casted.is_null(r) {
                    let code = if is_non_finite_float_at(&a, r) {
                        DlqErrorCode::NonFiniteFloat
                    } else {
                        DlqErrorCode::CastOrNumericOverflow
                    };
                    faults.record(batch, r, code);
                }
            }
            sanitize_non_finite_floats(casted, faults, batch)
        };
        out.push(coerced);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_branch_supertype_widens_mixed_numerics_and_decimals() {
        assert_eq!(common_branch_supertype(&[DataType::Int64, DataType::Float64]), DataType::Float64);
        assert_eq!(common_branch_supertype(&[DataType::Int32, DataType::Int64]), DataType::Int64);
        assert_eq!(common_branch_supertype(&[DataType::Int32, DataType::Float32]), DataType::Float64);
        assert_eq!(common_branch_supertype(&[DataType::UInt32, DataType::Int32]), DataType::Int64);
        assert_eq!(common_branch_supertype(&[DataType::UInt64, DataType::Int64]), DataType::Decimal128(20, 0));
        assert_eq!(
            common_branch_supertype(&[DataType::Decimal128(10, 2), DataType::Decimal128(12, 4)]),
            DataType::Decimal128(12, 4)
        );
        assert_eq!(
            common_branch_supertype(&[DataType::Int64, DataType::Decimal128(10, 2)]),
            DataType::Decimal128(21, 2)
        );
        assert_eq!(
            common_branch_supertype(&[DataType::Null, DataType::Decimal128(10, 2), DataType::Float64]),
            DataType::Float64
        );
        assert_eq!(common_branch_supertype(&[DataType::Utf8, DataType::Utf8View]), DataType::Utf8View);
    }
}
