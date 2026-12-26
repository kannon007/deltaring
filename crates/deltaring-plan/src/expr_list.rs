//! Lossless type-widening & fail-closed `LIST_CONTAINS` / `ARRAY_CONTAINS` evaluator (`K-P1-3`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Supports lossless integer (`Int8..64`/`UInt8..64` -> `i128`), float (`Float32`/`Float64` -> `f64`),
//! checked-rescaled `Decimal128`, string, binary (`Binary`/`LargeBinary`/`BinaryView`/`FixedSizeBinary`),
//! `Boolean`, exact-matching temporal types (`Date32`, `Date64`, `Time32`, `Time64`, `Timestamp`),
//! dictionary unpacking, and `DataType::Null` list elements while failing closed on unsupported pairs.

use std::sync::Arc;

use arrow_array::types::{
    Date32Type, Date64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryArray, BinaryViewArray, BooleanArray,
    Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, LargeBinaryArray, LargeListArray, ListArray, PrimitiveArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, NullBufferBuilder};
use arrow_cast::cast;
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::LogicalNullMask;

use crate::error::PlanError;
use crate::expr::LiteralValue;
use crate::expr_val::{ColumnarValue, StrArg};

#[derive(Clone, Copy)]
enum ListOffsets<'a> { I32(&'a [i32]), I64(&'a [i64]) }

impl ListOffsets<'_> {
    #[inline]
    fn range(&self, r: usize) -> (usize, usize) {
        match self {
            Self::I32(o) => (o[r] as usize, o[r + 1] as usize),
            Self::I64(o) => (o[r] as usize, o[r + 1] as usize),
        }
    }
}

fn eval_rows<F>(
    rows: usize,
    offsets: ListOffsets<'_>,
    out_nulls: Option<NullBuffer>,
    mut contains_row: F,
) -> ArrayRef
where
    F: FnMut(usize, usize, usize) -> bool,
{
    let has_nulls = out_nulls.as_ref().is_some_and(|n| n.null_count() > 0);
    let mut b = BooleanBufferBuilder::new(rows);
    for r in 0..rows {
        if has_nulls && out_nulls.as_ref().expect("nulls").is_null(r) {
            b.append(false);
            continue;
        }
        let (s, e) = offsets.range(r);
        b.append(contains_row(r, s, e));
    }
    Arc::new(BooleanArray::new(b.finish(), out_nulls))
}

enum Int128View<'a> {
    Scalar(i128),
    I8(&'a Int8Array), I16(&'a Int16Array), I32(&'a Int32Array), I64(&'a Int64Array),
    U8(&'a UInt8Array), U16(&'a UInt16Array), U32(&'a UInt32Array), U64(&'a UInt64Array),
}

impl<'a> Int128View<'a> {
    fn from_array(a: &'a ArrayRef) -> Option<Self> {
        match a.data_type() {
            DataType::Int8 => a.as_any().downcast_ref().map(Self::I8),
            DataType::Int16 => a.as_any().downcast_ref().map(Self::I16),
            DataType::Int32 => a.as_any().downcast_ref().map(Self::I32),
            DataType::Int64 => a.as_any().downcast_ref().map(Self::I64),
            DataType::UInt8 => a.as_any().downcast_ref().map(Self::U8),
            DataType::UInt16 => a.as_any().downcast_ref().map(Self::U16),
            DataType::UInt32 => a.as_any().downcast_ref().map(Self::U32),
            DataType::UInt64 => a.as_any().downcast_ref().map(Self::U64),
            _ => None,
        }
    }

    fn from_val(v: &'a ColumnarValue) -> Option<Self> {
        match v {
            ColumnarValue::Scalar(LiteralValue::Int64(x)) => Some(Self::Scalar(i128::from(*x))),
            ColumnarValue::Array(a) => Self::from_array(a),
            _ => None,
        }
    }

    #[inline]
    fn get(&self, i: usize) -> Option<i128> {
        match self {
            Self::Scalar(x) => Some(*x),
            Self::I8(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::I16(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::I32(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::I64(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::U8(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::U16(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::U32(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
            Self::U64(a) => a.is_valid(i).then(|| i128::from(a.value(i))),
        }
    }
}

enum Float64View<'a> { Scalar(f64), F32(&'a Float32Array), F64(&'a Float64Array) }

impl<'a> Float64View<'a> {
    fn from_array(a: &'a ArrayRef) -> Option<Self> {
        match a.data_type() {
            DataType::Float32 => a.as_any().downcast_ref().map(Self::F32),
            DataType::Float64 => a.as_any().downcast_ref().map(Self::F64),
            _ => None,
        }
    }

    fn from_val(v: &'a ColumnarValue) -> Option<Self> {
        match v {
            ColumnarValue::Scalar(LiteralValue::Float64(x)) => Some(Self::Scalar(*x)),
            ColumnarValue::Array(a) => Self::from_array(a),
            _ => None,
        }
    }

    #[inline]
    fn get(&self, i: usize) -> Option<f64> {
        match self {
            Self::Scalar(x) => Some(*x),
            Self::F32(a) => a.is_valid(i).then(|| f64::from(a.value(i))),
            Self::F64(a) => a.is_valid(i).then(|| a.value(i)),
        }
    }
}

enum BinArg<'a> {
    Bin(&'a BinaryArray), Large(&'a LargeBinaryArray),
    View(&'a BinaryViewArray), Fixed(&'a FixedSizeBinaryArray),
}

impl<'a> BinArg<'a> {
    fn from_array(a: &'a ArrayRef) -> Option<Self> {
        match a.data_type() {
            DataType::Binary => a.as_any().downcast_ref().map(Self::Bin),
            DataType::LargeBinary => a.as_any().downcast_ref().map(Self::Large),
            DataType::BinaryView => a.as_any().downcast_ref().map(Self::View),
            DataType::FixedSizeBinary(_) => a.as_any().downcast_ref().map(Self::Fixed),
            _ => None,
        }
    }

    fn from_val(v: &'a ColumnarValue) -> Option<Self> {
        match v { ColumnarValue::Array(a) => Self::from_array(a), ColumnarValue::Scalar(_) => None }
    }

    #[inline]
    fn get(&self, i: usize) -> Option<&'a [u8]> {
        match self {
            Self::Bin(a) => a.is_valid(i).then(|| a.value(i)),
            Self::Large(a) => a.is_valid(i).then(|| a.value(i)),
            Self::View(a) => a.is_valid(i).then(|| a.value(i)),
            Self::Fixed(a) => a.is_valid(i).then(|| a.value(i)),
        }
    }
}

/// Rescales `nv` (at scale `s2`) into `elem`'s scale `s1` for exact lossless equality.
#[inline]
fn rescale_decimal_target(nv: i128, s1: i8, s2: i8) -> Option<i128> {
    let diff = i32::from(s1) - i32::from(s2);
    if diff == 0 {
        Some(nv)
    } else if diff > 0 {
        10_i128.checked_pow(diff as u32).map_or_else(|| (nv == 0).then_some(0), |f| nv.checked_mul(f))
    } else {
        10_i128
            .checked_pow((-diff) as u32)
            .map_or_else(|| (nv == 0).then_some(0), |f| (nv % f == 0).then_some(nv / f))
    }
}

fn eval_prim_contains<T>(
    values: &ArrayRef,
    needle_val: &ColumnarValue,
    scalar_val: Option<T::Native>,
    rows: usize,
    offsets: ListOffsets<'_>,
    out_nulls: Option<NullBuffer>,
) -> Result<ArrayRef, PlanError>
where
    T: ArrowPrimitiveType,
    T::Native: PartialEq,
{
    let elem = values.as_any().downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| PlanError::ExprEval(format!("unexpected list element type {:?}", values.data_type())))?;
    let needle_arr = match needle_val {
        ColumnarValue::Array(a) => Some(
            a.as_any().downcast_ref::<PrimitiveArray<T>>()
                .ok_or_else(|| PlanError::ExprEval(format!("unexpected needle type {:?}", a.data_type())))?,
        ),
        ColumnarValue::Scalar(_) => None,
    };
    Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
        let target = match needle_arr { Some(a) => a.is_valid(r).then(|| a.value(r)), None => scalar_val };
        target.is_some_and(|t| (s..e).any(|i| elem.is_valid(i) && elem.value(i) == t))
    }))
}

fn unpack_dictionary(arr: &ArrayRef) -> Result<ArrayRef, PlanError> {
    if let DataType::Dictionary(_, val_dt) = arr.data_type() {
        cast(arr.as_ref(), val_dt).map_err(|e| PlanError::ExprEval(format!("list_contains dictionary unpack: {e}")))
    } else {
        Ok(Arc::clone(arr))
    }
}

fn compute_out_nulls(list_arr: &ArrayRef, needle_val: &ColumnarValue, rows: usize) -> Option<NullBuffer> {
    match needle_val {
        ColumnarValue::Scalar(_) => list_arr.nulls().cloned(),
        ColumnarValue::Array(a) => {
            if matches!(
                a.data_type(),
                DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) | DataType::Union(_, _)
            ) {
                let (m0, m1) = (LogicalNullMask::from_array(list_arr.as_ref()), LogicalNullMask::from_array(a.as_ref()));
                let mut nb = NullBufferBuilder::new(rows);
                for r in 0..rows { nb.append(m0.is_valid(r) && m1.is_valid(r)); }
                nb.finish()
            } else {
                NullBuffer::union(list_arr.nulls(), a.nulls())
            }
        }
    }
}

pub(crate) fn eval_list_contains(
    list_arr: &ArrayRef,
    needle_val: &ColumnarValue,
    rows: usize,
) -> Result<ArrayRef, PlanError> {
    let (raw_values, offsets) = match list_arr.data_type() {
        DataType::List(_) => {
            let la = list_arr.as_any().downcast_ref::<ListArray>().expect("list");
            (la.values(), ListOffsets::I32(la.value_offsets()))
        }
        DataType::LargeList(_) => {
            let la = list_arr.as_any().downcast_ref::<LargeListArray>().expect("llist");
            (la.values(), ListOffsets::I64(la.value_offsets()))
        }
        other => return Err(PlanError::ExprEval(format!("list_contains expects List, got {other:?}"))),
    };
    if matches!(needle_val, ColumnarValue::Scalar(LiteralValue::Null))
        || needle_val.data_type() == DataType::Null
    {
        return Ok(Arc::new(BooleanArray::from(vec![None; rows])));
    }

    let out_nulls = compute_out_nulls(list_arr, needle_val, rows);
    let values = unpack_dictionary(raw_values)?;
    let unpacked_needle;
    let needle = match needle_val {
        ColumnarValue::Array(a) if matches!(a.data_type(), DataType::Dictionary(_, _)) => {
            unpacked_needle = ColumnarValue::Array(unpack_dictionary(a)?);
            &unpacked_needle
        }
        other => other,
    };

    let ndt = needle.data_type();
    if ndt == DataType::Null {
        return Ok(Arc::new(BooleanArray::from(vec![None; rows])));
    }
    if values.data_type() == &DataType::Null {
        return Ok(eval_rows(rows, offsets, out_nulls, |_, _, _| false));
    }
    if let (Some(elem), Some(nv)) = (Int128View::from_array(&values), Int128View::from_val(needle)) {
        return Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
            nv.get(r).is_some_and(|t| (s..e).any(|i| elem.get(i) == Some(t)))
        }));
    }
    if let (Some(elem), Some(nv)) = (Float64View::from_array(&values), Float64View::from_val(needle)) {
        return Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
            nv.get(r).is_some_and(|t| (s..e).any(|i| elem.get(i) == Some(t)))
        }));
    }
    if let (Some(elem), Some(nv)) = (BinArg::from_array(&values), BinArg::from_val(needle)) {
        return Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
            nv.get(r).is_some_and(|t| (s..e).any(|i| elem.get(i) == Some(t)))
        }));
    }

    match (values.data_type(), &ndt) {
        (DataType::Decimal128(_, s1), DataType::Decimal128(_, s2)) => {
            let elem = values.as_any().downcast_ref::<Decimal128Array>().expect("dec128");
            let (s1, s2) = (*s1, *s2);
            let needle_arr = match needle {
                ColumnarValue::Array(a) => Some(a.as_any().downcast_ref::<Decimal128Array>().expect("dec128")),
                ColumnarValue::Scalar(_) => None,
            };
            let sv = match needle { ColumnarValue::Scalar(LiteralValue::Decimal128 { value, .. }) => Some(*value), _ => None };
            Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
                let raw = match needle_arr { Some(a) => a.is_valid(r).then(|| a.value(r)), None => sv };
                raw.and_then(|nv| rescale_decimal_target(nv, s1, s2))
                    .is_some_and(|t| (s..e).any(|i| elem.is_valid(i) && elem.value(i) == t))
            }))
        }
        (
            DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8,
            DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8,
        ) => {
            let (elem, nv) = (StrArg::from_array(&values), StrArg::from_val(needle));
            Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
                nv.get(r).is_some_and(|t| (s..e).any(|i| elem.get(i) == Some(t)))
            }))
        }
        (DataType::Boolean, DataType::Boolean) => {
            let elem = values.as_any().downcast_ref::<BooleanArray>().expect("bool");
            let needle_arr = match needle {
                ColumnarValue::Array(a) => Some(a.as_any().downcast_ref::<BooleanArray>().expect("bool")),
                ColumnarValue::Scalar(_) => None,
            };
            let sb = match needle { ColumnarValue::Scalar(LiteralValue::Boolean(b)) => Some(*b), _ => None };
            Ok(eval_rows(rows, offsets, out_nulls, |r, s, e| {
                let target = match needle_arr { Some(a) => a.is_valid(r).then(|| a.value(r)), None => sb };
                target.is_some_and(|t| (s..e).any(|i| elem.is_valid(i) && elem.value(i) == t))
            }))
        }
        (DataType::Date32, DataType::Date32) => {
            let sv = match needle { ColumnarValue::Scalar(LiteralValue::Date32(d)) => Some(*d), _ => None };
            eval_prim_contains::<Date32Type>(&values, needle, sv, rows, offsets, out_nulls)
        }
        (DataType::Date64, DataType::Date64) => eval_prim_contains::<Date64Type>(&values, needle, None, rows, offsets, out_nulls),
        (DataType::Time32(TimeUnit::Second), DataType::Time32(TimeUnit::Second)) => {
            eval_prim_contains::<Time32SecondType>(&values, needle, None, rows, offsets, out_nulls)
        }
        (DataType::Time32(TimeUnit::Millisecond), DataType::Time32(TimeUnit::Millisecond)) => {
            eval_prim_contains::<Time32MillisecondType>(&values, needle, None, rows, offsets, out_nulls)
        }
        (DataType::Time64(TimeUnit::Microsecond), DataType::Time64(TimeUnit::Microsecond)) => {
            eval_prim_contains::<Time64MicrosecondType>(&values, needle, None, rows, offsets, out_nulls)
        }
        (DataType::Time64(TimeUnit::Nanosecond), DataType::Time64(TimeUnit::Nanosecond)) => {
            eval_prim_contains::<Time64NanosecondType>(&values, needle, None, rows, offsets, out_nulls)
        }
        (DataType::Timestamp(u1, tz1), DataType::Timestamp(u2, tz2)) if u1 == u2 && tz1 == tz2 => match u1 {
            TimeUnit::Second => eval_prim_contains::<TimestampSecondType>(&values, needle, None, rows, offsets, out_nulls),
            TimeUnit::Millisecond => eval_prim_contains::<TimestampMillisecondType>(&values, needle, None, rows, offsets, out_nulls),
            TimeUnit::Microsecond => {
                let sv = match needle { ColumnarValue::Scalar(LiteralValue::TimestampMicros(v)) => Some(*v), _ => None };
                eval_prim_contains::<TimestampMicrosecondType>(&values, needle, sv, rows, offsets, out_nulls)
            }
            TimeUnit::Nanosecond => eval_prim_contains::<TimestampNanosecondType>(&values, needle, None, rows, offsets, out_nulls),
        },
        (elt, ndt) => Err(PlanError::ExprEval(format!(
            "list_contains does not support element type {elt:?} with needle type {ndt:?}"
        ))),
    }
}
