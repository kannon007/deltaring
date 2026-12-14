//! Cross-Engine Canonical Value Hashing Helpers for [`crate::fingerprint::VNodeFingerprintTracker`].

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Date64Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, TimeUnit};

use crate::model::{extract_logical_type, LogicalType};

pub(crate) fn canonicalize_decimal_str(raw: &str) -> String {
    let s = raw.trim();
    let (neg, body) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_p, frac_p) = match body.split_once('.') {
        Some((i, f)) => (i.trim_start_matches('0'), f.trim_end_matches('0')),
        None => (body.trim_start_matches('0'), ""),
    };
    let norm_int = if int_p.is_empty() { "0" } else { int_p };
    if norm_int == "0" && frac_p.is_empty() {
        return "0".into();
    }
    let sign = if neg { "-" } else { "" };
    if frac_p.is_empty() {
        format!("{sign}{norm_int}")
    } else {
        format!("{sign}{norm_int}.{frac_p}")
    }
}

pub(crate) fn format_decimal128_canonical(val: i128, scale: i8) -> String {
    if val == 0 {
        return "0".into();
    }
    let neg = if val < 0 { "-" } else { "" };
    let digits = val.unsigned_abs().to_string();
    if scale <= 0 {
        return format!("{neg}{digits}{}", "0".repeat(scale.unsigned_abs() as usize));
    }
    let sc = scale as usize;
    let raw = if digits.len() <= sc {
        format!("{neg}0.{}{digits}", "0".repeat(sc - digits.len()))
    } else {
        let split = digits.len() - sc;
        format!("{neg}{}.{}", &digits[..split], &digits[split..])
    };
    canonicalize_decimal_str(&raw)
}

pub(crate) fn canonical_fingerprint_type(field: &Field) -> DataType {
    match field.data_type() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Decimal128(_, _) => DataType::Utf8View,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        DataType::Date64 | DataType::Timestamp(_, _)
        | DataType::Time32(_) | DataType::Time64(_) => DataType::Int64,
        DataType::FixedSizeBinary(_) => DataType::BinaryView,
        other => other.clone(),
    }
}

pub(crate) fn canonicalize_hash_column(col: &ArrayRef, field: &Field) -> ArrayRef {
    let n = col.len();
    macro_rules! int_sv {
        ($ty:ty) => {{
            let a = col.as_any().downcast_ref::<$ty>().unwrap();
            Arc::new((0..n).map(|i| (!a.is_null(i)).then(|| a.value(i).to_string())).collect::<StringViewArray>())
        }};
    }
    macro_rules! scale_i64 {
        ($ty:ty, $f:expr) => {{
            let a = col.as_any().downcast_ref::<$ty>().unwrap();
            let f: fn(_) -> i64 = $f;
            Arc::new((0..n).map(|i| (!a.is_null(i)).then(|| f(a.value(i)))).collect::<Int64Array>())
        }};
    }
    match col.data_type() {
        DataType::Int8 => int_sv!(Int8Array),
        DataType::Int16 => int_sv!(Int16Array),
        DataType::Int32 => int_sv!(Int32Array),
        DataType::Int64 => int_sv!(Int64Array),
        DataType::UInt8 => int_sv!(UInt8Array),
        DataType::UInt16 => int_sv!(UInt16Array),
        DataType::UInt32 => int_sv!(UInt32Array),
        DataType::UInt64 => int_sv!(UInt64Array),
        DataType::Decimal128(_, s) => {
            let arr = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| format_decimal128_canonical(arr.value(i), *s))).collect::<StringViewArray>())
        }
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| { let v = arr.value(i); if v.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else if v == 0.0 { 0.0 } else { v } })).collect::<Float64Array>())
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| { let v = f64::from(arr.value(i)); if v.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else if v == 0.0 { 0.0 } else { v } })).collect::<Float64Array>())
        }
        DataType::Date64 => scale_i64!(Date64Array, |v: i64| v.saturating_mul(1_000)),
        DataType::Timestamp(TimeUnit::Second, _) => scale_i64!(TimestampSecondArray, |v: i64| v.saturating_mul(1_000_000)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => scale_i64!(TimestampMillisecondArray, |v: i64| v.saturating_mul(1_000)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => scale_i64!(TimestampMicrosecondArray, |v: i64| v),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => scale_i64!(TimestampNanosecondArray, |v: i64| v / 1_000),
        DataType::Time32(TimeUnit::Second) => scale_i64!(Time32SecondArray, |v: i32| i64::from(v) * 1_000_000),
        DataType::Time32(TimeUnit::Millisecond) => scale_i64!(Time32MillisecondArray, |v: i32| i64::from(v) * 1_000),
        DataType::Time64(TimeUnit::Microsecond) => scale_i64!(Time64MicrosecondArray, |v: i64| v),
        DataType::Time64(TimeUnit::Nanosecond) => scale_i64!(Time64NanosecondArray, |v: i64| v / 1_000),
        DataType::FixedSizeBinary(_) => {
            let arr = col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i))).collect::<BinaryViewArray>())
        }
        DataType::Utf8View if extract_logical_type(field) == Some(LogicalType::DecimalVar) => {
            let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| canonicalize_decimal_str(arr.value(i)))).collect::<StringViewArray>())
        }
        _ => Arc::clone(col),
    }
}
