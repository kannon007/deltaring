//! Direct columnar hashing and bit-exact tuple equality fast path for [`crate::zset::consolidate_z_batch`].
//!
//! Eliminates `arrow_row::RowConverter` allocations and byte copying for common primitive and
//! Arrow view schemas (`Utf8View`, `BinaryView`, integer/float/bool/temporal/decimal primitives),
//! while complex/nested types cleanly fall back to `RowConverter`.

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    DurationMicrosecondArray, DurationMillisecondArray, DurationNanosecondArray,
    DurationSecondArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, TimeUnit};

use crate::fast_hash::{fast_hash64, fast_hash_u128, mix_hash64};

const HASH_SEED: u64 = 0x243f_6a88_85a3_08d3;
const NULL_SENTINEL: u64 = 0x9e37_79b9_7f4a_7c15;

pub(crate) enum FastCol<'a> {
    StrView(&'a StringViewArray, bool),
    BinView(&'a BinaryViewArray, bool),
    Bool(&'a BooleanArray, bool),
    I8(&'a [i8], Option<&'a NullBuffer>),
    U8(&'a [u8], Option<&'a NullBuffer>),
    I16(&'a [i16], Option<&'a NullBuffer>),
    U16(&'a [u16], Option<&'a NullBuffer>),
    I32(&'a [i32], Option<&'a NullBuffer>),
    U32(&'a [u32], Option<&'a NullBuffer>),
    I64(&'a [i64], Option<&'a NullBuffer>),
    U64(&'a [u64], Option<&'a NullBuffer>),
    F32(&'a [f32], Option<&'a NullBuffer>),
    F64(&'a [f64], Option<&'a NullBuffer>),
    Dec128(&'a [i128], Option<&'a NullBuffer>),
}

#[inline]
fn opt_nulls(arr: &dyn Array) -> Option<&NullBuffer> {
    (arr.null_count() > 0).then(|| arr.nulls()).flatten()
}

pub(crate) fn try_build_fast_cols(arrays: &[ArrayRef]) -> Option<Vec<FastCol<'_>>> {
    let mut cols = Vec::with_capacity(arrays.len());
    for arr in arrays {
        let a = arr.as_any();
        let fc = match arr.data_type() {
            DataType::Utf8View => {
                let sv = a.downcast_ref::<StringViewArray>()?;
                FastCol::StrView(sv, sv.null_count() > 0)
            }
            DataType::BinaryView => {
                let bv = a.downcast_ref::<BinaryViewArray>()?;
                FastCol::BinView(bv, bv.null_count() > 0)
            }
            DataType::Boolean => {
                let b = a.downcast_ref::<BooleanArray>()?;
                FastCol::Bool(b, b.null_count() > 0)
            }
            DataType::Int8 => {
                let p = a.downcast_ref::<Int8Array>()?;
                FastCol::I8(p.values().as_ref(), opt_nulls(p))
            }
            DataType::UInt8 => {
                let p = a.downcast_ref::<UInt8Array>()?;
                FastCol::U8(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Int16 => {
                let p = a.downcast_ref::<Int16Array>()?;
                FastCol::I16(p.values().as_ref(), opt_nulls(p))
            }
            DataType::UInt16 => {
                let p = a.downcast_ref::<UInt16Array>()?;
                FastCol::U16(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Int32 => {
                let p = a.downcast_ref::<Int32Array>()?;
                FastCol::I32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Date32 => {
                let p = a.downcast_ref::<Date32Array>()?;
                FastCol::I32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Time32(TimeUnit::Second) => {
                let p = a.downcast_ref::<Time32SecondArray>()?;
                FastCol::I32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                let p = a.downcast_ref::<Time32MillisecondArray>()?;
                FastCol::I32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::UInt32 => {
                let p = a.downcast_ref::<UInt32Array>()?;
                FastCol::U32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Int64 => {
                let p = a.downcast_ref::<Int64Array>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Date64 => {
                let p = a.downcast_ref::<Date64Array>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                let p = a.downcast_ref::<TimestampSecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                let p = a.downcast_ref::<TimestampMillisecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                let p = a.downcast_ref::<TimestampMicrosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                let p = a.downcast_ref::<TimestampNanosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Time64(TimeUnit::Microsecond) => {
                let p = a.downcast_ref::<Time64MicrosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                let p = a.downcast_ref::<Time64NanosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Duration(TimeUnit::Second) => {
                let p = a.downcast_ref::<DurationSecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Duration(TimeUnit::Millisecond) => {
                let p = a.downcast_ref::<DurationMillisecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Duration(TimeUnit::Microsecond) => {
                let p = a.downcast_ref::<DurationMicrosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Duration(TimeUnit::Nanosecond) => {
                let p = a.downcast_ref::<DurationNanosecondArray>()?;
                FastCol::I64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::UInt64 => {
                let p = a.downcast_ref::<UInt64Array>()?;
                FastCol::U64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Float32 => {
                let p = a.downcast_ref::<Float32Array>()?;
                FastCol::F32(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Float64 => {
                let p = a.downcast_ref::<Float64Array>()?;
                FastCol::F64(p.values().as_ref(), opt_nulls(p))
            }
            DataType::Decimal128(_, _) => {
                let p = a.downcast_ref::<Decimal128Array>()?;
                FastCol::Dec128(p.values().as_ref(), opt_nulls(p))
            }
            _ => return None,
        };
        cols.push(fc);
    }
    Some(cols)
}

#[inline(always)]
fn is_null_opt(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_some_and(|n| n.is_null(row))
}

#[inline]
pub(crate) fn hash_fast_row(cols: &[FastCol<'_>], row: usize) -> u64 {
    let mut h = HASH_SEED;
    for col in cols {
        let ch = match *col {
            FastCol::StrView(sv, has_nulls) => {
                if has_nulls && sv.is_null(row) {
                    NULL_SENTINEL
                } else {
                    let v = sv.views()[row];
                    if (v as u32) <= 12 {
                        fast_hash_u128(v)
                    } else {
                        fast_hash64(sv.value(row).as_bytes())
                    }
                }
            }
            FastCol::BinView(bv, has_nulls) => {
                if has_nulls && bv.is_null(row) {
                    NULL_SENTINEL
                } else {
                    let v = bv.views()[row];
                    if (v as u32) <= 12 {
                        fast_hash_u128(v)
                    } else {
                        fast_hash64(bv.value(row))
                    }
                }
            }
            FastCol::Bool(b, has_nulls) => {
                if has_nulls && b.is_null(row) {
                    NULL_SENTINEL
                } else {
                    u64::from(b.value(row))
                }
            }
            FastCol::I8(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row] as u64 }
            }
            FastCol::U8(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { u64::from(vals[row]) }
            }
            FastCol::I16(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row] as u64 }
            }
            FastCol::U16(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { u64::from(vals[row]) }
            }
            FastCol::I32(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row] as u64 }
            }
            FastCol::U32(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { u64::from(vals[row]) }
            }
            FastCol::I64(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row] as u64 }
            }
            FastCol::U64(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row] }
            }
            FastCol::F32(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { u64::from(vals[row].to_bits()) }
            }
            FastCol::F64(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { vals[row].to_bits() }
            }
            FastCol::Dec128(vals, nulls) => {
                if is_null_opt(nulls, row) { NULL_SENTINEL } else { fast_hash_u128(vals[row] as u128) }
            }
        };
        h = mix_hash64(h, ch);
    }
    h
}

#[inline]
pub(crate) fn fast_rows_equal(cols: &[FastCol<'_>], r1: usize, r2: usize) -> bool {
    for col in cols {
        let eq = match *col {
            FastCol::StrView(sv, has_nulls) => {
                if has_nulls {
                    let (n1, n2) = (sv.is_null(r1), sv.is_null(r2));
                    if n1 != n2 { return false; }
                    if n1 { continue; }
                }
                let views = sv.views();
                let (v1, v2) = (views[r1], views[r2]);
                if v1 == v2 {
                    true
                } else if (v1 as u32) <= 12 || (v1 as u64) != (v2 as u64) {
                    false
                } else {
                    sv.value(r1) == sv.value(r2)
                }
            }
            FastCol::BinView(bv, has_nulls) => {
                if has_nulls {
                    let (n1, n2) = (bv.is_null(r1), bv.is_null(r2));
                    if n1 != n2 { return false; }
                    if n1 { continue; }
                }
                let views = bv.views();
                let (v1, v2) = (views[r1], views[r2]);
                if v1 == v2 {
                    true
                } else if (v1 as u32) <= 12 || (v1 as u64) != (v2 as u64) {
                    false
                } else {
                    bv.value(r1) == bv.value(r2)
                }
            }
            FastCol::Bool(b, has_nulls) => {
                if has_nulls {
                    let (n1, n2) = (b.is_null(r1), b.is_null(r2));
                    if n1 != n2 { return false; }
                    if n1 { continue; }
                }
                b.value(r1) == b.value(r2)
            }
            FastCol::I8(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::U8(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::I16(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::U16(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::I32(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::U32(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::I64(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::U64(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
            FastCol::F32(v, n) => prim_eq(v[r1].to_bits(), v[r2].to_bits(), n, r1, r2),
            FastCol::F64(v, n) => prim_eq(v[r1].to_bits(), v[r2].to_bits(), n, r1, r2),
            FastCol::Dec128(v, n) => prim_eq(v[r1], v[r2], n, r1, r2),
        };
        if !eq {
            return false;
        }
    }
    true
}

#[inline(always)]
fn prim_eq<T: Eq>(a: T, b: T, nulls: Option<&NullBuffer>, r1: usize, r2: usize) -> bool {
    if let Some(nb) = nulls {
        let (n1, n2) = (nb.is_null(r1), nb.is_null(r2));
        if n1 != n2 {
            return false;
        }
        if n1 {
            return true;
        }
    }
    a == b
}
