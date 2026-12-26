//! Native Primary-Key Type Casting for C1 KeyTracked `read_rows_by_pks` Fast Path
//! (`deltaring-connector::runner::reconcile_pk_cast`).
//!
//! Converts `RowConverter`-decoded canonical fingerprint PK columns (`Utf8View` ints/decimals,
//! `Int64` microsecond temporal epochs, `BinaryView` fixed-size binaries, `Float64`) back into
//! the target source/sink's native Arrow `TableSpec` PK types. Returns `Ok(None)` on any
//! uninvertible/lossy type (e.g. nanosecond timestamps/times) so `reconcile_repair` safely falls
//! back to its streaming bucket-filtered pass without issuing mismatched PK lookups.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, TimeUnit};

use crate::model::{ConnectorError, TableSpec};
use crate::runner::reconcile_fp_sync::build_pk_batch;

/// Casts `RowConverter`-decoded canonical PK arrays into `target_spec`'s native PK `DataType`s.
/// Returns `Ok(None)` when any PK column cannot be losslessly inverted.
pub(crate) fn build_native_pk_batch(
    target_spec: &TableSpec,
    fallback_names: &[String],
    canon_arrays: &[ArrayRef],
) -> Result<Option<RecordBatch>, ConnectorError> {
    let pk_names = if target_spec.pk_columns.len() == canon_arrays.len() {
        &target_spec.pk_columns
    } else {
        fallback_names
    };
    let mut native_arrays = Vec::with_capacity(canon_arrays.len());
    for (pk_name, canon_arr) in pk_names.iter().zip(canon_arrays.iter()) {
        let Some(field) = find_field_ci(&target_spec.schema, pk_name) else {
            return Ok(None);
        };
        let Some(casted) = cast_canonical_pk_array(canon_arr, field.data_type())? else {
            return Ok(None);
        };
        native_arrays.push(casted);
    }
    build_pk_batch(&target_spec.pk_columns, fallback_names, &native_arrays).map(Some)
}

fn find_field_ci<'a>(schema: &'a arrow_schema::Schema, name: &str) -> Option<&'a Field> {
    schema
        .column_with_name(name)
        .map(|(_, f)| f)
        .or_else(|| schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(name)).map(AsRef::as_ref))
}

fn parse_decimal128_str(raw: &str, precision: u8, scale: i8) -> Option<i128> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let (neg, body) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit()) || !frac_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let scaled: i128 = if scale >= 0 {
        let sc = scale as usize;
        let frac_trimmed = frac_part.trim_end_matches('0');
        if frac_trimmed.len() > sc {
            return None;
        }
        let mut digits = String::with_capacity(int_part.len() + sc);
        digits.push_str(if int_part.is_empty() { "0" } else { int_part });
        digits.push_str(frac_trimmed);
        for _ in 0..(sc - frac_trimmed.len()) {
            digits.push('0');
        }
        digits.parse::<i128>().ok()?
    } else {
        if !frac_part.trim_end_matches('0').is_empty() {
            return None;
        }
        let div = 10i128.checked_pow(scale.unsigned_abs() as u32)?;
        let raw_i = int_part.parse::<i128>().ok()?;
        if raw_i % div != 0 {
            return None;
        }
        raw_i / div
    };
    let signed = if neg { scaled.checked_neg()? } else { scaled };
    let max_abs = 10i128.checked_pow(u32::from(precision)).map(|p| p - 1).unwrap_or(i128::MAX);
    (signed.unsigned_abs() <= max_abs.unsigned_abs()).then_some(signed)
}

fn cast_canonical_pk_array(
    arr: &ArrayRef,
    target_dt: &DataType,
) -> Result<Option<ArrayRef>, ConnectorError> {
    if arr.data_type() == target_dt {
        return Ok(Some(Arc::clone(arr)));
    }
    let n = arr.len();
    if let Some(sv) = arr.as_any().downcast_ref::<StringViewArray>() {
        macro_rules! parse_int_arr {
            ($ty:ty, $arr_ty:ty) => {{
                let mut out: Vec<Option<$ty>> = Vec::with_capacity(n);
                for i in 0..n {
                    if sv.is_null(i) {
                        out.push(None);
                    } else {
                        let Some(v) = sv.value(i).parse::<$ty>().ok() else { return Ok(None); };
                        out.push(Some(v));
                    }
                }
                return Ok(Some(Arc::new(<$arr_ty>::from(out))));
            }};
        }
        return match target_dt {
            DataType::Int8 => parse_int_arr!(i8, Int8Array),
            DataType::Int16 => parse_int_arr!(i16, Int16Array),
            DataType::Int32 => parse_int_arr!(i32, Int32Array),
            DataType::Int64 => parse_int_arr!(i64, Int64Array),
            DataType::UInt8 => parse_int_arr!(u8, UInt8Array),
            DataType::UInt16 => parse_int_arr!(u16, UInt16Array),
            DataType::UInt32 => parse_int_arr!(u32, UInt32Array),
            DataType::UInt64 => parse_int_arr!(u64, UInt64Array),
            DataType::Decimal128(p, s) => {
                let mut out: Vec<Option<i128>> = Vec::with_capacity(n);
                for i in 0..n {
                    if sv.is_null(i) {
                        out.push(None);
                    } else {
                        let Some(v) = parse_decimal128_str(sv.value(i), *p, *s) else { return Ok(None); };
                        out.push(Some(v));
                    }
                }
                let dec = Decimal128Array::from(out).with_precision_and_scale(*p, *s)?;
                Ok(Some(Arc::new(dec)))
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(Some(cast(arr.as_ref(), target_dt)?)),
            _ => Ok(None),
        };
    }

    if let Some(i64a) = arr.as_any().downcast_ref::<Int64Array>() {
        macro_rules! div_exact_i64 {
            ($div:expr, $ctor:expr) => {{
                let mut out: Vec<Option<i64>> = Vec::with_capacity(n);
                for i in 0..n {
                    if i64a.is_null(i) {
                        out.push(None);
                    } else {
                        let v = i64a.value(i);
                        if v % $div != 0 { return Ok(None); }
                        out.push(Some(v / $div));
                    }
                }
                return Ok(Some($ctor(out)));
            }};
        }
        macro_rules! div_exact_i32 {
            ($div:expr, $arr_ty:ty) => {{
                let mut out: Vec<Option<i32>> = Vec::with_capacity(n);
                for i in 0..n {
                    if i64a.is_null(i) {
                        out.push(None);
                    } else {
                        let v = i64a.value(i);
                        if v % $div != 0 { return Ok(None); }
                        let Ok(q) = i32::try_from(v / $div) else { return Ok(None); };
                        out.push(Some(q));
                    }
                }
                return Ok(Some(Arc::new(<$arr_ty>::from(out))));
            }};
        }
        return match target_dt {
            DataType::Date32 => div_exact_i32!(86_400_000_000i64, Date32Array),
            DataType::Date64 => div_exact_i64!(1_000i64, |v| Arc::new(Date64Array::from(v)) as ArrayRef),
            DataType::Timestamp(TimeUnit::Second, tz) => div_exact_i64!(1_000_000i64, |v| {
                Arc::new(TimestampSecondArray::from(v).with_timezone_opt(tz.clone())) as ArrayRef
            }),
            DataType::Timestamp(TimeUnit::Millisecond, tz) => div_exact_i64!(1_000i64, |v| {
                Arc::new(TimestampMillisecondArray::from(v).with_timezone_opt(tz.clone())) as ArrayRef
            }),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                let vals: Vec<Option<i64>> = (0..n).map(|i| (!i64a.is_null(i)).then(|| i64a.value(i))).collect();
                Ok(Some(Arc::new(TimestampMicrosecondArray::from(vals).with_timezone_opt(tz.clone()))))
            }
            DataType::Time32(TimeUnit::Second) => div_exact_i32!(1_000_000i64, Time32SecondArray),
            DataType::Time32(TimeUnit::Millisecond) => div_exact_i32!(1_000i64, Time32MillisecondArray),
            DataType::Time64(TimeUnit::Microsecond) => {
                let vals: Vec<Option<i64>> = (0..n).map(|i| (!i64a.is_null(i)).then(|| i64a.value(i))).collect();
                Ok(Some(Arc::new(Time64MicrosecondArray::from(vals))))
            }
            // Nanosecond canonicalization truncates sub-microsecond bits -> uninvertible, fall back safely!
            DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Time64(TimeUnit::Nanosecond) => Ok(None),
            _ => Ok(None),
        };
    }

    if let Some(bv) = arr.as_any().downcast_ref::<BinaryViewArray>() {
        return match target_dt {
            DataType::FixedSizeBinary(sz) => {
                let Ok(len) = usize::try_from(*sz) else { return Ok(None); };
                let mut b = FixedSizeBinaryBuilder::with_capacity(n, *sz);
                for i in 0..n {
                    if bv.is_null(i) {
                        b.append_null();
                    } else {
                        let bytes = bv.value(i);
                        if bytes.len() != len { return Ok(None); }
                        b.append_value(bytes)?;
                    }
                }
                Ok(Some(Arc::new(b.finish())))
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Ok(Some(cast(arr.as_ref(), target_dt)?)),
            _ => Ok(None),
        };
    }

    if arr.as_any().downcast_ref::<Float64Array>().is_some() && matches!(target_dt, DataType::Float32) {
        return Ok(Some(cast(arr.as_ref(), target_dt)?));
    }

    if let Some(ba) = arr.as_any().downcast_ref::<BooleanArray>() {
        if let DataType::Decimal128(p, s) = target_dt {
            if *s == 0 && *p >= 1 {
                let vals: Vec<Option<i128>> =
                    (0..n).map(|i| (!ba.is_null(i)).then(|| i128::from(ba.value(i)))).collect();
                let dec = Decimal128Array::from(vals).with_precision_and_scale(*p, 0)?;
                return Ok(Some(Arc::new(dec)));
            }
        }
    }

    Ok(None)
}
