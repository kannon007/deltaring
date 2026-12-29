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
    macro_rules! prim {
        ($a:expr, $arr_ty:ty, $variant:ident) => {{
            let p = $a.downcast_ref::<$arr_ty>()?;
            FastCol::$variant(p.values().as_ref(), opt_nulls(p))
        }};
    }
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
            DataType::Int8 => prim!(a, Int8Array, I8),
            DataType::UInt8 => prim!(a, UInt8Array, U8),
            DataType::Int16 => prim!(a, Int16Array, I16),
            DataType::UInt16 => prim!(a, UInt16Array, U16),
            DataType::Int32 => prim!(a, Int32Array, I32),
            DataType::Date32 => prim!(a, Date32Array, I32),
            DataType::Time32(TimeUnit::Second) => prim!(a, Time32SecondArray, I32),
            DataType::Time32(TimeUnit::Millisecond) => prim!(a, Time32MillisecondArray, I32),
            DataType::UInt32 => prim!(a, UInt32Array, U32),
            DataType::Int64 => prim!(a, Int64Array, I64),
            DataType::Date64 => prim!(a, Date64Array, I64),
            DataType::Timestamp(TimeUnit::Second, _) => prim!(a, TimestampSecondArray, I64),
            DataType::Timestamp(TimeUnit::Millisecond, _) => prim!(a, TimestampMillisecondArray, I64),
            DataType::Timestamp(TimeUnit::Microsecond, _) => prim!(a, TimestampMicrosecondArray, I64),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => prim!(a, TimestampNanosecondArray, I64),
            DataType::Time64(TimeUnit::Microsecond) => prim!(a, Time64MicrosecondArray, I64),
            DataType::Time64(TimeUnit::Nanosecond) => prim!(a, Time64NanosecondArray, I64),
            DataType::Duration(TimeUnit::Second) => prim!(a, DurationSecondArray, I64),
            DataType::Duration(TimeUnit::Millisecond) => prim!(a, DurationMillisecondArray, I64),
            DataType::Duration(TimeUnit::Microsecond) => prim!(a, DurationMicrosecondArray, I64),
            DataType::Duration(TimeUnit::Nanosecond) => prim!(a, DurationNanosecondArray, I64),
            DataType::UInt64 => prim!(a, UInt64Array, U64),
            DataType::Float32 => prim!(a, Float32Array, F32),
            DataType::Float64 => prim!(a, Float64Array, F64),
            DataType::Decimal128(_, _) => prim!(a, Decimal128Array, Dec128),
            _ => return None,
        };
        cols.push(fc);
    }
    Some(cols)
}

#[inline(always)]
fn hash_opt(nulls: Option<&NullBuffer>, row: usize, f: impl FnOnce() -> u64) -> u64 {
    if nulls.is_some_and(|n| n.is_null(row)) { NULL_SENTINEL } else { f() }
}

#[inline(always)]
fn hash_byte_view<'a>(views: &[u128], row: usize, bytes: impl FnOnce() -> &'a [u8]) -> u64 {
    let v = views[row];
    if (v as u32) <= 12 { fast_hash_u128(v) } else { fast_hash64(bytes()) }
}

#[inline(always)]
fn eq_byte_view(views: &[u128], r1: usize, r2: usize, eq_full: impl FnOnce() -> bool) -> bool {
    let (v1, v2) = (views[r1], views[r2]);
    if v1 == v2 {
        true
    } else if (v1 as u32) <= 12 || (v1 as u64) != (v2 as u64) {
        false
    } else {
        eq_full()
    }
}

#[inline]
pub(crate) fn hash_fast_row(cols: &[FastCol<'_>], row: usize) -> u64 {
    let mut h = HASH_SEED;
    for col in cols {
        let ch = match *col {
            FastCol::StrView(sv, has_nulls) => {
                if has_nulls && sv.is_null(row) { NULL_SENTINEL }
                else { hash_byte_view(sv.views(), row, || sv.value(row).as_bytes()) }
            }
            FastCol::BinView(bv, has_nulls) => {
                if has_nulls && bv.is_null(row) { NULL_SENTINEL }
                else { hash_byte_view(bv.views(), row, || bv.value(row)) }
            }
            FastCol::Bool(b, has_nulls) => {
                if has_nulls && b.is_null(row) { NULL_SENTINEL } else { u64::from(b.value(row)) }
            }
            FastCol::I8(v, n) => hash_opt(n, row, || v[row] as u64),
            FastCol::U8(v, n) => hash_opt(n, row, || u64::from(v[row])),
            FastCol::I16(v, n) => hash_opt(n, row, || v[row] as u64),
            FastCol::U16(v, n) => hash_opt(n, row, || u64::from(v[row])),
            FastCol::I32(v, n) => hash_opt(n, row, || v[row] as u64),
            FastCol::U32(v, n) => hash_opt(n, row, || u64::from(v[row])),
            FastCol::I64(v, n) => hash_opt(n, row, || v[row] as u64),
            FastCol::U64(v, n) => hash_opt(n, row, || v[row]),
            FastCol::F32(v, n) => hash_opt(n, row, || u64::from(v[row].to_bits())),
            FastCol::F64(v, n) => hash_opt(n, row, || v[row].to_bits()),
            FastCol::Dec128(v, n) => hash_opt(n, row, || fast_hash_u128(v[row] as u128)),
        };
        h = mix_hash64(h, ch);
    }
    h
}

#[inline]
pub(crate) fn fast_rows_equal(cols: &[FastCol<'_>], r1: usize, r2: usize) -> bool {
    macro_rules! check_nulls {
        ($arr:expr, $has_nulls:expr) => {
            if $has_nulls {
                let (n1, n2) = ($arr.is_null(r1), $arr.is_null(r2));
                if n1 != n2 { return false; }
                if n1 { continue; }
            }
        };
    }
    for col in cols {
        let eq = match *col {
            FastCol::StrView(sv, hn) => {
                check_nulls!(sv, hn);
                eq_byte_view(sv.views(), r1, r2, || sv.value(r1) == sv.value(r2))
            }
            FastCol::BinView(bv, hn) => {
                check_nulls!(bv, hn);
                eq_byte_view(bv.views(), r1, r2, || bv.value(r1) == bv.value(r2))
            }
            FastCol::Bool(b, hn) => {
                check_nulls!(b, hn);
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
