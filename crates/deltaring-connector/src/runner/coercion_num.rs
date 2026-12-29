//! Exact Lossless Numeric, Decimal, Float & Boolean Coercion with `1-Bit dlq_mask` Isolation
//! (`deltaring-connector::runner::coercion_num`).
//!
//! Eliminates silent truncation, negative-to-unsigned zeroing (`-0.50 -> 0u32`), silent decimal
//! rounding, and batch-killing `ArrowError::CastError` on extreme scale deltas.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeStringArray, StringArray, StringViewArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::DataType;
use deltaring_core::{DlqErrorCode, LazyDlqBuilder};

use crate::model::ConnectorError;

pub(crate) fn sanitize_non_finite_and_neg_zero(col: &ArrayRef, dlq: &mut LazyDlqBuilder) -> ArrayRef {
    macro_rules! clean_floats {
        ($ty:ty, $prim:ty) => {{
            let arr = col.as_any().downcast_ref::<$ty>().unwrap();
            let neg0 = (-0.0 as $prim).to_bits();
            let clean = if arr.null_count() == 0 {
                arr.values().iter().all(|&v| v.is_finite() && v.to_bits() != neg0)
            } else {
                (0..arr.len()).all(|r| arr.is_null(r) || { let v = arr.value(r); v.is_finite() && v.to_bits() != neg0 })
            };
            if clean { return Arc::clone(col); }
            let mut out = Vec::with_capacity(arr.len());
            for r in 0..arr.len() {
                if arr.is_null(r) { out.push(None); } else {
                    let v = arr.value(r);
                    if !v.is_finite() { dlq.mark_dirty(r, DlqErrorCode::NonFiniteFloat); out.push(None); }
                    else { out.push(Some(if v == 0.0 { 0.0 } else { v })); }
                }
            }
            Arc::new(<$ty>::from(out))
        }};
    }
    match col.data_type() {
        DataType::Float64 => clean_floats!(Float64Array, f64),
        DataType::Float32 => clean_floats!(Float32Array, f32),
        _ => Arc::clone(col),
    }
}

fn extract_str_cell(col: &ArrayRef, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => Some(col.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => Some(col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::Utf8View => Some(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        _ => None,
    }
}

/// Parses a decimal/scientific string scaled exactly to `target_scale` with zero rounding.
/// Returns `Some((is_negative, scaled_digits))` (`scaled_digits == "0"` for zero).
pub(crate) fn parse_exact_scaled_digits(
    raw: &str, target_scale: i8, max_digits: usize,
) -> Option<(bool, String)> {
    let s = raw.trim();
    if s.is_empty() { return None; }
    let (neg, body) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (mant, exp): (&str, i32) = match body.find(['e', 'E']) {
        Some(pos) => (&body[..pos], body[pos + 1..].parse::<i32>().ok()?),
        None => (body, 0),
    };
    let (int_s, frac_s) = mant.split_once('.').unwrap_or((mant, ""));
    if (int_s.is_empty() && frac_s.is_empty())
        || !int_s.bytes().all(|b| b.is_ascii_digit())
        || !frac_s.bytes().all(|b| b.is_ascii_digit())
    { return None; }
    let shift = i32::from(target_scale).checked_add(exp)?.checked_sub(i32::try_from(frac_s.len()).ok()?)?;
    let combined = format!("{int_s}{frac_s}");
    let digits = combined.trim_start_matches('0');
    if digits.is_empty() { return Some((false, "0".into())); }
    let scaled = if shift < 0 {
        let drop_n = shift.unsigned_abs() as usize;
        if drop_n >= digits.len() || digits[digits.len() - drop_n..].bytes().any(|b| b != b'0') {
            return None;
        }
        digits[..digits.len() - drop_n].to_string()
    } else {
        let sh = shift as usize;
        if digits.len().saturating_add(sh) > max_digits { return None; }
        format!("{digits}{}", "0".repeat(sh))
    };
    (scaled.len() <= max_digits).then_some((neg, scaled))
}

pub(crate) fn parse_exact_scaled_i128(raw: &str, target_scale: i8, min_v: i128, max_v: i128) -> Option<i128> {
    let (neg, digits) = parse_exact_scaled_digits(raw, target_scale, 39)?;
    let mag = digits.parse::<u128>().ok()?;
    let signed = if neg {
        let lim = (i128::MAX as u128) + 1;
        if mag > lim { return None; }
        if mag == lim { i128::MIN } else { -(mag as i128) }
    } else {
        if mag > i128::MAX as u128 { return None; }
        mag as i128
    };
    (min_v..=max_v).contains(&signed).then_some(signed)
}

pub(crate) fn max_decimal_unscaled(precision: u8) -> u128 {
    10u128
        .checked_pow(u32::from(precision))
        .map_or(u128::MAX, |v| v - 1)
}

fn scale_int_to_decimal128(val: i128, p: u8, s: i8) -> Option<i128> {
    if val == 0 {
        return Some(0);
    }
    let scaled = if s >= 0 {
        10i128.checked_pow(s as u32).and_then(|m| val.checked_mul(m))?
    } else {
        let div = 10i128.checked_pow(s.unsigned_abs() as u32)?;
        if div == 0 || val % div != 0 {
            return None;
        }
        val / div
    };
    (scaled.unsigned_abs() <= max_decimal_unscaled(p)).then_some(scaled)
}

fn unscale_decimal128_to_int(raw: i128, s: i8, min_v: i128, max_v: i128) -> Option<i128> {
    if raw == 0 {
        return (0 >= min_v && 0 <= max_v).then_some(0);
    }
    let unscaled = if s >= 0 {
        let div = 10i128.checked_pow(s as u32)?;
        if div == 0 || raw % div != 0 {
            return None;
        }
        raw / div
    } else {
        10i128
            .checked_pow(s.unsigned_abs() as u32)
            .and_then(|m| raw.checked_mul(m))?
    };
    (unscaled >= min_v && unscaled <= max_v).then_some(unscaled)
}

fn rescale_decimal128(raw: i128, s1: i8, p2: u8, s2: i8) -> Option<i128> {
    if raw == 0 {
        return Some(0);
    }
    let delta = i32::from(s2) - i32::from(s1);
    let scaled = if delta == 0 {
        raw
    } else if delta > 0 {
        let pow = u32::try_from(delta).ok()?;
        10i128.checked_pow(pow).and_then(|m| raw.checked_mul(m))?
    } else {
        let pow = u32::try_from(-delta).ok()?;
        let div = 10i128.checked_pow(pow)?;
        if div == 0 || raw % div != 0 {
            return None;
        }
        raw / div
    };
    (scaled.unsigned_abs() <= max_decimal_unscaled(p2)).then_some(scaled)
}

fn extract_int_as_i128(col: &ArrayRef, r: usize) -> Option<Option<i128>> {
    if col.is_null(r) {
        return Some(None);
    }
    let v = match col.data_type() {
        DataType::Boolean => i128::from(u8::from(col.as_any().downcast_ref::<BooleanArray>()?.value(r))),
        DataType::Int8 => i128::from(col.as_any().downcast_ref::<Int8Array>()?.value(r)),
        DataType::Int16 => i128::from(col.as_any().downcast_ref::<Int16Array>()?.value(r)),
        DataType::Int32 => i128::from(col.as_any().downcast_ref::<Int32Array>()?.value(r)),
        DataType::Int64 => i128::from(col.as_any().downcast_ref::<Int64Array>()?.value(r)),
        DataType::UInt8 => i128::from(col.as_any().downcast_ref::<UInt8Array>()?.value(r)),
        DataType::UInt16 => i128::from(col.as_any().downcast_ref::<UInt16Array>()?.value(r)),
        DataType::UInt32 => i128::from(col.as_any().downcast_ref::<UInt32Array>()?.value(r)),
        DataType::UInt64 => i128::from(col.as_any().downcast_ref::<UInt64Array>()?.value(r)),
        _ => return None,
    };
    Some(Some(v))
}

pub(crate) fn int_target_bounds(dt: &DataType) -> Option<(i128, i128)> {
    Some(match dt {
        DataType::Boolean => (0, 1),
        DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        DataType::Int64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        DataType::UInt8 => (0, i128::from(u8::MAX)),
        DataType::UInt16 => (0, i128::from(u16::MAX)),
        DataType::UInt32 => (0, i128::from(u32::MAX)),
        DataType::UInt64 => (0, i128::from(u64::MAX)),
        _ => return None,
    })
}

pub(crate) fn build_int_array_from_i128(dt: &DataType, vals: Vec<Option<i128>>) -> ArrayRef {
    match dt {
        DataType::Boolean => Arc::new(BooleanArray::from(
            vals.into_iter().map(|o| o.map(|v| v != 0)).collect::<Vec<_>>(),
        )),
        DataType::Int8 => Arc::new(Int8Array::from(vals.into_iter().map(|o| o.map(|v| v as i8)).collect::<Vec<_>>())),
        DataType::Int16 => Arc::new(Int16Array::from(vals.into_iter().map(|o| o.map(|v| v as i16)).collect::<Vec<_>>())),
        DataType::Int32 => Arc::new(Int32Array::from(vals.into_iter().map(|o| o.map(|v| v as i32)).collect::<Vec<_>>())),
        DataType::Int64 => Arc::new(Int64Array::from(vals.into_iter().map(|o| o.map(|v| v as i64)).collect::<Vec<_>>())),
        DataType::UInt8 => Arc::new(UInt8Array::from(vals.into_iter().map(|o| o.map(|v| v as u8)).collect::<Vec<_>>())),
        DataType::UInt16 => Arc::new(UInt16Array::from(vals.into_iter().map(|o| o.map(|v| v as u16)).collect::<Vec<_>>())),
        DataType::UInt32 => Arc::new(UInt32Array::from(vals.into_iter().map(|o| o.map(|v| v as u32)).collect::<Vec<_>>())),
        DataType::UInt64 => Arc::new(UInt64Array::from(vals.into_iter().map(|o| o.map(|v| v as u64)).collect::<Vec<_>>())),
        _ => unreachable!(),
    }
}

pub(crate) fn cast_column_dlq_safe(
    raw_src_col: &ArrayRef,
    dst_dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> Result<ArrayRef, ConnectorError> {
    let src_col = sanitize_non_finite_and_neg_zero(raw_src_col, dlq);
    if src_col.data_type() == dst_dt {
        return Ok(src_col);
    }

    // 1. Exact Decimal128(p1, s1) -> Decimal128(p2, s2) rescaling (zero silent rounding or >38 scale crash)
    if let (DataType::Decimal128(_, s1), DataType::Decimal128(p2, s2)) = (src_col.data_type(), dst_dt) {
        let decs = src_col.as_any().downcast_ref::<Decimal128Array>().unwrap();
        let mut out = Vec::with_capacity(decs.len());
        for r in 0..decs.len() {
            if decs.is_null(r) {
                out.push(None);
            } else if let Some(v) = rescale_decimal128(decs.value(r), *s1, *p2, *s2) {
                out.push(Some(v));
            } else {
                dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                out.push(None);
            }
        }
        return Ok(Arc::new(Decimal128Array::from(out).with_precision_and_scale(*p2, *s2)?));
    }

    // 2. Exact Boolean / Int* / UInt* -> Decimal128(p, s)
    if let DataType::Decimal128(p, s) = dst_dt {
        if matches!(
            src_col.data_type(),
            DataType::Boolean
                | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        ) {
            let mut out = Vec::with_capacity(src_col.len());
            for r in 0..src_col.len() {
                match extract_int_as_i128(&src_col, r).flatten() {
                    None => out.push(None),
                    Some(iv) => match scale_int_to_decimal128(iv, *p, *s) {
                        Some(sv) => out.push(Some(sv)),
                        None => {
                            dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                            out.push(None);
                        }
                    },
                }
            }
            return Ok(Arc::new(Decimal128Array::from(out).with_precision_and_scale(*p, *s)?));
        }
    }

    // 3. Exact Decimal128(_, s) -> Boolean / Int* / UInt* (zero fractional truncation or negative->0!)
    if let DataType::Decimal128(_, s) = src_col.data_type() {
        if let Some((min_v, max_v)) = int_target_bounds(dst_dt) {
            let decs = src_col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let mut out = Vec::with_capacity(decs.len());
            for r in 0..decs.len() {
                if decs.is_null(r) {
                    out.push(None);
                } else if let Some(iv) = unscale_decimal128_to_int(decs.value(r), *s, min_v, max_v) {
                    out.push(Some(iv));
                } else {
                    dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                    out.push(None);
                }
            }
            return Ok(build_int_array_from_i128(dst_dt, out));
        }
    }

    // 4. Exact Float32 / Float64 -> Int* / UInt* (reject non-integer fractional values instead of truncating!)
    if matches!(src_col.data_type(), DataType::Float32 | DataType::Float64) {
        if let Some((min_v, max_v)) = int_target_bounds(dst_dt) {
            if *dst_dt != DataType::Boolean {
                let mut out = Vec::with_capacity(src_col.len());
                for r in 0..src_col.len() {
                    if src_col.is_null(r) {
                        out.push(None);
                        continue;
                    }
                    let fv = if *src_col.data_type() == DataType::Float64 {
                        src_col.as_any().downcast_ref::<Float64Array>().unwrap().value(r)
                    } else {
                        f64::from(src_col.as_any().downcast_ref::<Float32Array>().unwrap().value(r))
                    };
                    // Compare safely within exact i128 float conversion domain
                    let ok_val = (fv.fract() == 0.0 && (-1.7e38..=1.7e38).contains(&fv))
                        .then_some(fv as i128)
                        .filter(|&iv| (min_v..=max_v).contains(&iv) && (iv as f64) == fv);
                    match ok_val {
                        Some(iv) => out.push(Some(iv)),
                        None => {
                            dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                            out.push(None);
                        }
                    }
                }
                return Ok(build_int_array_from_i128(dst_dt, out));
            }
        }
    }

    // 5. Exact Utf8* / Float* -> Decimal128(p, s) and Utf8* -> Int* / UInt* (zero silent rounding!)
    if matches!(src_col.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Float32 | DataType::Float64) {
        if let DataType::Decimal128(p, s) = dst_dt {
            let max_u = max_decimal_unscaled(*p).min(i128::MAX as u128) as i128;
            let mut out = Vec::with_capacity(src_col.len());
            for r in 0..src_col.len() {
                if src_col.is_null(r) {
                    out.push(None);
                    continue;
                }
                let parsed = if let Some(sv) = extract_str_cell(&src_col, r) {
                    parse_exact_scaled_i128(sv, *s, -max_u, max_u)
                } else {
                    let fv = if *src_col.data_type() == DataType::Float64 {
                        src_col.as_any().downcast_ref::<Float64Array>().unwrap().value(r)
                    } else {
                        f64::from(src_col.as_any().downcast_ref::<Float32Array>().unwrap().value(r))
                    };
                    parse_exact_scaled_i128(&fv.to_string(), *s, -max_u, max_u)
                };
                match parsed {
                    Some(v) => out.push(Some(v)),
                    None => {
                        dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(None);
                    }
                }
            }
            return Ok(Arc::new(Decimal128Array::from(out).with_precision_and_scale(*p, *s)?));
        }
        if matches!(src_col.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) && *dst_dt != DataType::Boolean {
            if let Some((min_v, max_v)) = int_target_bounds(dst_dt) {
                let mut out = Vec::with_capacity(src_col.len());
                for r in 0..src_col.len() {
                    if src_col.is_null(r) {
                        out.push(None);
                    } else if let Some(iv) = extract_str_cell(&src_col, r).and_then(|sv| parse_exact_scaled_i128(sv, 0, min_v, max_v)) {
                        out.push(Some(iv));
                    } else {
                        dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
                        out.push(None);
                    }
                }
                return Ok(build_int_array_from_i128(dst_dt, out));
            }
        }
    }

    let safe_opts = CastOptions { safe: true, ..Default::default() };
    let casted = cast_with_options(src_col.as_ref(), dst_dt, &safe_opts).map_err(|_| {
        ConnectorError::InvalidInput(format!(
            "incompatible cross-engine column cast {:?} -> {:?}",
            src_col.data_type(),
            dst_dt
        ))
    })?;
    if casted.null_count() > src_col.null_count() {
        for r in 0..src_col.len() {
            if !src_col.is_null(r) && casted.is_null(r) {
                dlq.mark_dirty(r, DlqErrorCode::CastOrNumericOverflow);
            }
        }
    }
    Ok(sanitize_non_finite_and_neg_zero(&casted, dlq))
}
