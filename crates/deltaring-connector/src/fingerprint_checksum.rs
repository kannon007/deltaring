//! Hoisted `1e6` Fixed-Point Numeric / `Decimal128` Column Checksum Accumulator.
//!
//! Dispatches `col.data_type()` & `downcast_ref` strictly ONCE per column outside the `0..num_rows`
//! loop, with a clean-batch unmasked slice fast path for integer and `Decimal128` arrays.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use arrow_array::{
    Array, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use deltaring_core::DeltaBatch;

const SCALE_1E6: i128 = 1_000_000;

/// Hoisted `1e6` fixed-point column checksum accumulator (dispatches `data_type()` & `downcast_ref`
/// strictly ONCE per column outside the `0..num_rows` loop).
pub(crate) fn accumulate_batch_column_checksums_fast(
    sums: &mut BTreeMap<String, i128>,
    target_cols: &[String],
    qbatch: &DeltaBatch,
) {
    let rb = &qbatch.payload;
    let nrows = rb.num_rows();
    if nrows == 0 {
        return;
    }
    let dlq_mask = qbatch.dlq_mask.as_ref();
    let weights = qbatch.z_weights.as_deref();
    let clean_unit = dlq_mask.is_none() && weights.is_none();
    let schema = rb.schema();

    macro_rules! acc_int_col {
        ($col:expr, $ty:ty, $entry:expr) => {{
            let a = $col.as_any().downcast_ref::<$ty>().unwrap();
            let mut sum = 0i128;
            if clean_unit && a.null_count() == 0 {
                for &v in a.values().iter() {
                    sum = sum.wrapping_add(i128::from(v));
                }
            } else {
                for r in 0..nrows {
                    if a.is_null(r) || dlq_mask.is_some_and(|m| m.value(r)) { continue; }
                    let w = weights.map_or(1i128, |ws| i128::from(ws[r]));
                    if w != 0 { sum = sum.wrapping_add(i128::from(a.value(r)).wrapping_mul(w)); }
                }
            }
            *$entry = $entry.wrapping_add(sum.wrapping_mul(SCALE_1E6));
        }};
    }

    for (ci, field) in schema.fields().iter().enumerate() {
        if !target_cols.is_empty() && !target_cols.iter().any(|c| c.eq_ignore_ascii_case(field.name())) {
            continue;
        }
        let col = rb.column(ci);
        match col.data_type() {
            DataType::Int8 => acc_int_col!(col, Int8Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::Int16 => acc_int_col!(col, Int16Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::Int32 => acc_int_col!(col, Int32Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::Int64 => acc_int_col!(col, Int64Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::UInt8 => acc_int_col!(col, UInt8Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::UInt16 => acc_int_col!(col, UInt16Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::UInt32 => acc_int_col!(col, UInt32Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::UInt64 => acc_int_col!(col, UInt64Array, sums.entry(field.name().to_ascii_lowercase()).or_insert(0)),
            DataType::Float32 => {
                let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
                let entry = sums.entry(field.name().to_ascii_lowercase()).or_insert(0);
                for r in 0..nrows {
                    if a.is_null(r) || dlq_mask.is_some_and(|m| m.value(r)) { continue; }
                    let w = weights.map_or(1i128, |ws| i128::from(ws[r]));
                    if w == 0 { continue; }
                    let v = f64::from(a.value(r));
                    if v.is_finite() { *entry = entry.wrapping_add(((v * (SCALE_1E6 as f64)).round() as i128).wrapping_mul(w)); }
                }
            }
            DataType::Float64 => {
                let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
                let entry = sums.entry(field.name().to_ascii_lowercase()).or_insert(0);
                for r in 0..nrows {
                    if a.is_null(r) || dlq_mask.is_some_and(|m| m.value(r)) { continue; }
                    let w = weights.map_or(1i128, |ws| i128::from(ws[r]));
                    if w == 0 { continue; }
                    let v = a.value(r);
                    if v.is_finite() { *entry = entry.wrapping_add(((v * (SCALE_1E6 as f64)).round() as i128).wrapping_mul(w)); }
                }
            }
            DataType::Decimal128(_, scale) => {
                let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
                let entry = sums.entry(field.name().to_ascii_lowercase()).or_insert(0);
                let diff = 6i32 - i32::from(*scale);
                let factor_opt = if diff >= 0 { 10i128.checked_pow(diff as u32) } else { 10i128.checked_pow(diff.unsigned_abs()) };
                let Some(factor) = factor_opt else { continue };
                if clean_unit && a.null_count() == 0 {
                    let mut sum = 0i128;
                    if diff >= 0 {
                        for &v in a.values().iter() { sum = sum.wrapping_add(v.wrapping_mul(factor)); }
                    } else {
                        for &v in a.values().iter() { sum = sum.wrapping_add(v / factor); }
                    }
                    *entry = entry.wrapping_add(sum);
                } else {
                    for r in 0..nrows {
                        if a.is_null(r) || dlq_mask.is_some_and(|m| m.value(r)) { continue; }
                        let w = weights.map_or(1i128, |ws| i128::from(ws[r]));
                        if w == 0 { continue; }
                        let scaled = if diff >= 0 { a.value(r).wrapping_mul(factor) } else { a.value(r) / factor };
                        *entry = entry.wrapping_add(scaled.wrapping_mul(w));
                    }
                }
            }
            _ => {}
        }
    }
}
