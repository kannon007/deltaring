//! Zero-Alloc Canonical Value Streaming Encoder (Bit-Identical to `arrow-row 60.2`)
//! for [`crate::fingerprint::VNodeFingerprintTracker`].

#![forbid(unsafe_code)]

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_core::DeterministicHasher64;

use crate::fingerprint_canon::{canonicalize_decimal_str, format_decimal128_canonical};
use crate::model::{extract_logical_type, LogicalType};

const CANON_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;

/// Byte sink accepting exact `arrow-row` encoded column bytes (implemented for both streaming
/// [`DeterministicHasher64`] and reusable [`Vec<u8>`] PK buffers).
pub(crate) trait RowSink {
    fn write_bytes(&mut self, bytes: &[u8]);
    #[inline]
    fn write_byte(&mut self, b: u8) {
        self.write_bytes(&[b]);
    }
}

impl RowSink for DeterministicHasher64 {
    #[inline]
    fn write_bytes(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
}

impl RowSink for Vec<u8> {
    #[inline]
    fn write_bytes(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

#[inline]
fn encode_row_bool(sink: &mut impl RowSink, v: Option<bool>) {
    match v {
        None => sink.write_bytes(&[0, 0]),
        Some(b) => sink.write_bytes(&[1, u8::from(b)]),
    }
}

#[inline]
fn encode_row_i64(sink: &mut impl RowSink, v: Option<i64>) {
    match v {
        None => sink.write_bytes(&[0u8; 9]),
        Some(x) => {
            let mut out = [0u8; 9];
            out[0] = 1;
            let mut be = x.to_be_bytes();
            be[0] ^= 0x80;
            out[1..].copy_from_slice(&be);
            sink.write_bytes(&out);
        }
    }
}

#[inline]
fn encode_row_f64_canon(sink: &mut impl RowSink, v: Option<f64>) {
    match v {
        None => sink.write_bytes(&[0u8; 9]),
        Some(raw) => {
            let norm = if raw.is_nan() { f64::from_bits(CANON_NAN_BITS) } else if raw == 0.0 { 0.0 } else { raw };
            let s = norm.to_bits() as i64;
            encode_row_i64(sink, Some(s ^ (((s >> 63) as u64) >> 1) as i64));
        }
    }
}

#[inline]
fn encode_var_blocks<const N: usize>(sink: &mut impl RowSink, val: &[u8], force_cont_last: bool) {
    let (chunks, rem) = val.as_chunks::<N>();
    let full_count = chunks.len();
    for (i, chunk) in chunks.iter().enumerate() {
        let is_last = rem.is_empty() && i + 1 == full_count;
        sink.write_bytes(chunk);
        sink.write_byte(if is_last && !force_cont_last { N as u8 } else { 0xFF });
    }
    if !rem.is_empty() {
        let mut padded = [0u8; N];
        padded[..rem.len()].copy_from_slice(rem);
        sink.write_bytes(&padded);
        sink.write_byte(if force_cont_last { 0xFF } else { rem.len() as u8 });
    }
}

#[inline]
pub(crate) fn encode_row_var_bytes(sink: &mut impl RowSink, v: Option<&[u8]>) {
    match v {
        None => sink.write_byte(0),
        Some([]) => sink.write_byte(1),
        Some(val) => {
            sink.write_byte(2);
            if val.len() <= 32 {
                encode_var_blocks::<8>(sink, val, false);
            } else {
                let (first32, rem) = val.split_at(32);
                encode_var_blocks::<8>(sink, first32, true);
                encode_var_blocks::<32>(sink, rem, false);
            }
        }
    }
}

const DIGIT_PAIRS: &[u8; 200] = b"00010203040506070809101112131415161718192021222324252627282930313233343536373839404142434445464748495051525354555657585960616263646566676869707172737475767778798081828384858687888990919293949596979899";

#[inline]
fn format_u64_stack(mut v: u64, neg: bool, buf: &mut [u8; 24]) -> &[u8] {
    let mut pos = buf.len();
    while v >= 100 {
        let rem = ((v % 100) as usize) * 2;
        v /= 100;
        pos -= 2;
        buf[pos] = DIGIT_PAIRS[rem];
        buf[pos + 1] = DIGIT_PAIRS[rem + 1];
    }
    if v >= 10 {
        let rem = (v as usize) * 2;
        pos -= 2;
        buf[pos] = DIGIT_PAIRS[rem];
        buf[pos + 1] = DIGIT_PAIRS[rem + 1];
    } else {
        pos -= 1;
        buf[pos] = b'0' + (v as u8);
    }
    if neg { pos -= 1; buf[pos] = b'-'; }
    &buf[pos..]
}

#[inline]
fn format_u128_stack(mut v: u128, neg: bool, buf: &mut [u8; 64]) -> &[u8] {
    if v <= u128::from(u64::MAX) {
        let mut s = [0u8; 24];
        let out = format_u64_stack(v as u64, neg, &mut s);
        let start = buf.len() - out.len();
        buf[start..].copy_from_slice(out);
        return &buf[start..];
    }
    let mut pos = buf.len();
    while v > 0 { pos -= 1; buf[pos] = b'0' + (v % 10) as u8; v /= 10; }
    if neg { pos -= 1; buf[pos] = b'-'; }
    &buf[pos..]
}

#[inline]
fn encode_row_decimal128(sink: &mut impl RowSink, val: i128, scale: i8) {
    if val == 0 { encode_row_var_bytes(sink, Some(b"0")); return; }
    if scale == 0 {
        let mut buf = [0u8; 64];
        encode_row_var_bytes(sink, Some(format_u128_stack(val.unsigned_abs(), val < 0, &mut buf)));
        return;
    }
    if scale < 0 {
        let zeros = scale.unsigned_abs() as usize;
        if zeros <= 20 {
            let mut dbuf = [0u8; 64];
            let mut pos = 64 - zeros;
            dbuf[pos..64].fill(b'0');
            let mut u = val.unsigned_abs();
            while u > 0 { pos -= 1; dbuf[pos] = b'0' + (u % 10) as u8; u /= 10; }
            if val < 0 { pos -= 1; dbuf[pos] = b'-'; }
            encode_row_var_bytes(sink, Some(&dbuf[pos..64]));
            return;
        }
    } else if (scale as usize) <= 40 {
        let sc = scale as usize;
        let mut raw_d = [0u8; 40];
        let mut dpos = 40usize;
        let mut u = val.unsigned_abs();
        while u > 0 { dpos -= 1; raw_d[dpos] = b'0' + (u % 10) as u8; u /= 10; }
        let digits = &raw_d[dpos..40];
        let mut out = [0u8; 64];
        let mut len = 0usize;
        if val < 0 { out[len] = b'-'; len += 1; }
        if digits.len() <= sc {
            let mut end = digits.len();
            while end > 0 && digits[end - 1] == b'0' { end -= 1; }
            out[len..len + 2].copy_from_slice(b"0.");
            len += 2;
            let lead_zeros = sc - digits.len();
            out[len..len + lead_zeros].fill(b'0');
            len += lead_zeros;
            out[len..len + end].copy_from_slice(&digits[..end]);
            len += end;
        } else {
            let split = digits.len() - sc;
            out[len..len + split].copy_from_slice(&digits[..split]);
            len += split;
            let frac = &digits[split..];
            let mut end = frac.len();
            while end > 0 && frac[end - 1] == b'0' { end -= 1; }
            if end > 0 {
                out[len] = b'.';
                len += 1;
                out[len..len + end].copy_from_slice(&frac[..end]);
                len += end;
            }
        }
        encode_row_var_bytes(sink, Some(&out[..len]));
        return;
    }
    encode_row_var_bytes(sink, Some(format_decimal128_canonical(val, scale).as_bytes()));
}

#[inline]
fn encode_row_decimal_str(sink: &mut impl RowSink, raw: &str) {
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
        encode_row_var_bytes(sink, Some(b"0"));
        return;
    }
    let need = usize::from(neg) + norm_int.len() + if frac_p.is_empty() { 0 } else { 1 + frac_p.len() };
    if need <= 64 {
        let mut buf = [0u8; 64];
        let mut len = 0usize;
        if neg { buf[len] = b'-'; len += 1; }
        buf[len..len + norm_int.len()].copy_from_slice(norm_int.as_bytes());
        len += norm_int.len();
        if !frac_p.is_empty() {
            buf[len] = b'.';
            len += 1;
            buf[len..len + frac_p.len()].copy_from_slice(frac_p.as_bytes());
            len += frac_p.len();
        }
        encode_row_var_bytes(sink, Some(&buf[..len]));
    } else {
        let owned = canonicalize_decimal_str(raw);
        encode_row_var_bytes(sink, Some(owned.as_bytes()));
    }
}

/// Pre-resolved downcast column accessor hoisting all type dispatch out of row loops.
pub(crate) enum FastCanonCol<'a> {
    Bool(&'a BooleanArray),
    I8(&'a Int8Array),
    I16(&'a Int16Array),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    U64(&'a UInt64Array),
    DecAsBool(&'a Decimal128Array),
    Dec128(&'a Decimal128Array, i8),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    TsSec(&'a TimestampSecondArray),
    TsMs(&'a TimestampMillisecondArray),
    TsUs(&'a TimestampMicrosecondArray),
    TsNs(&'a TimestampNanosecondArray),
    Time32Sec(&'a Time32SecondArray),
    Time32Ms(&'a Time32MillisecondArray),
    Time64Us(&'a Time64MicrosecondArray),
    Time64Ns(&'a Time64NanosecondArray),
    FixedBin(&'a FixedSizeBinaryArray),
    Utf8View(&'a StringViewArray),
    Utf8ViewDecVar(&'a StringViewArray),
    Utf8(&'a StringArray),
    Utf8DecVar(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    LargeUtf8DecVar(&'a LargeStringArray),
    BinView(&'a BinaryViewArray),
    Bin(&'a BinaryArray),
    LargeBin(&'a LargeBinaryArray),
}

impl<'a> FastCanonCol<'a> {
    pub(crate) fn try_from_array(col: &'a dyn Array, field: &Field) -> Option<Self> {
        let is_dec_var = extract_logical_type(field) == Some(LogicalType::DecimalVar);
        Some(match col.data_type() {
            DataType::Boolean => Self::Bool(col.as_any().downcast_ref()?),
            DataType::Int8 => Self::I8(col.as_any().downcast_ref()?),
            DataType::Int16 => Self::I16(col.as_any().downcast_ref()?),
            DataType::Int32 => Self::I32(col.as_any().downcast_ref()?),
            DataType::Int64 => Self::I64(col.as_any().downcast_ref()?),
            DataType::UInt8 => Self::U8(col.as_any().downcast_ref()?),
            DataType::UInt16 => Self::U16(col.as_any().downcast_ref()?),
            DataType::UInt32 => Self::U32(col.as_any().downcast_ref()?),
            DataType::UInt64 => Self::U64(col.as_any().downcast_ref()?),
            DataType::Decimal128(_, _) if field.data_type() == &DataType::Boolean => {
                Self::DecAsBool(col.as_any().downcast_ref()?)
            }
            DataType::Decimal128(_, s) => Self::Dec128(col.as_any().downcast_ref()?, *s),
            DataType::Float32 => Self::F32(col.as_any().downcast_ref()?),
            DataType::Float64 => Self::F64(col.as_any().downcast_ref()?),
            DataType::Date32 => Self::Date32(col.as_any().downcast_ref()?),
            DataType::Date64 => Self::Date64(col.as_any().downcast_ref()?),
            DataType::Timestamp(TimeUnit::Second, _) => Self::TsSec(col.as_any().downcast_ref()?),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Self::TsMs(col.as_any().downcast_ref()?),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Self::TsUs(col.as_any().downcast_ref()?),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Self::TsNs(col.as_any().downcast_ref()?),
            DataType::Time32(TimeUnit::Second) => Self::Time32Sec(col.as_any().downcast_ref()?),
            DataType::Time32(TimeUnit::Millisecond) => Self::Time32Ms(col.as_any().downcast_ref()?),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us(col.as_any().downcast_ref()?),
            DataType::Time64(TimeUnit::Nanosecond) => Self::Time64Ns(col.as_any().downcast_ref()?),
            DataType::FixedSizeBinary(_) => Self::FixedBin(col.as_any().downcast_ref()?),
            DataType::Utf8View if is_dec_var => Self::Utf8ViewDecVar(col.as_any().downcast_ref()?),
            DataType::Utf8View => Self::Utf8View(col.as_any().downcast_ref()?),
            DataType::Utf8 if is_dec_var => Self::Utf8DecVar(col.as_any().downcast_ref()?),
            DataType::Utf8 => Self::Utf8(col.as_any().downcast_ref()?),
            DataType::LargeUtf8 if is_dec_var => Self::LargeUtf8DecVar(col.as_any().downcast_ref()?),
            DataType::LargeUtf8 => Self::LargeUtf8(col.as_any().downcast_ref()?),
            DataType::BinaryView => Self::BinView(col.as_any().downcast_ref()?),
            DataType::Binary => Self::Bin(col.as_any().downcast_ref()?),
            DataType::LargeBinary => Self::LargeBin(col.as_any().downcast_ref()?),
            _ => return None,
        })
    }

    #[inline]
    pub(crate) fn encode_cell(&self, row: usize, sink: &mut impl RowSink) {
        macro_rules! enc_signed {
            ($a:expr) => {{
                if $a.null_count() > 0 && $a.is_null(row) {
                    encode_row_var_bytes(sink, None);
                } else {
                    let v = i64::from($a.value(row));
                    let mut buf = [0u8; 24];
                    encode_row_var_bytes(sink, Some(format_u64_stack(v.unsigned_abs(), v < 0, &mut buf)));
                }
            }};
        }
        macro_rules! enc_unsigned {
            ($a:expr) => {{
                if $a.null_count() > 0 && $a.is_null(row) {
                    encode_row_var_bytes(sink, None);
                } else {
                    let mut buf = [0u8; 24];
                    encode_row_var_bytes(sink, Some(format_u64_stack(u64::from($a.value(row)), false, &mut buf)));
                }
            }};
        }
        match self {
            Self::Bool(a) => encode_row_bool(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::I8(a) => enc_signed!(a),
            Self::I16(a) => enc_signed!(a),
            Self::I32(a) => enc_signed!(a),
            Self::I64(a) => enc_signed!(a),
            Self::U8(a) => enc_unsigned!(a),
            Self::U16(a) => enc_unsigned!(a),
            Self::U32(a) => enc_unsigned!(a),
            Self::U64(a) => enc_unsigned!(a),
            Self::DecAsBool(a) => encode_row_bool(sink, (!a.is_null(row)).then(|| a.value(row) != 0)),
            Self::Dec128(a, s) => {
                if a.is_null(row) { encode_row_var_bytes(sink, None); } else { encode_row_decimal128(sink, a.value(row), *s); }
            }
            Self::F32(a) => encode_row_f64_canon(sink, (!a.is_null(row)).then(|| f64::from(a.value(row)))),
            Self::F64(a) => encode_row_f64_canon(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::Date32(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| i64::from(a.value(row)).saturating_mul(86_400_000_000))),
            Self::Date64(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row).saturating_mul(1_000))),
            Self::TsSec(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row).saturating_mul(1_000_000))),
            Self::TsMs(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row).saturating_mul(1_000))),
            Self::TsUs(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::TsNs(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row) / 1_000)),
            Self::Time32Sec(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| i64::from(a.value(row)) * 1_000_000)),
            Self::Time32Ms(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| i64::from(a.value(row)) * 1_000)),
            Self::Time64Us(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::Time64Ns(a) => encode_row_i64(sink, (!a.is_null(row)).then(|| a.value(row) / 1_000)),
            Self::FixedBin(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::Utf8View(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row).as_bytes())),
            Self::Utf8ViewDecVar(a) => if a.is_null(row) { encode_row_var_bytes(sink, None); } else { encode_row_decimal_str(sink, a.value(row)); },
            Self::Utf8(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row).as_bytes())),
            Self::Utf8DecVar(a) => if a.is_null(row) { encode_row_var_bytes(sink, None); } else { encode_row_decimal_str(sink, a.value(row)); },
            Self::LargeUtf8(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row).as_bytes())),
            Self::LargeUtf8DecVar(a) => if a.is_null(row) { encode_row_var_bytes(sink, None); } else { encode_row_decimal_str(sink, a.value(row)); },
            Self::BinView(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::Bin(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row))),
            Self::LargeBin(a) => encode_row_var_bytes(sink, (!a.is_null(row)).then(|| a.value(row))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int64Array, StringViewArray, TimestampMicrosecondArray, UInt64Array,
    };
    use arrow_row::{RowConverter, SortField};
    use arrow_schema::{DataType, Field, TimeUnit};

    use super::*;
    use crate::fingerprint_canon::{canonical_fingerprint_type, canonicalize_hash_column};
    use crate::model::{with_logical_type, LogicalType};

    #[test]
    fn fast_canon_encoder_is_bit_exact_with_arrow_row_converter() {
        let cols: Vec<(Field, ArrayRef)> = vec![
            (Field::new("b", DataType::Boolean, true), Arc::new(BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(false), Some(true)]))),
            (Field::new("i", DataType::Int64, true), Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(-1), Some(0), None, Some(42), Some(i64::MAX)]))),
            (Field::new("u", DataType::UInt64, true), Arc::new(UInt64Array::from(vec![Some(0), Some(1), None, Some(u64::MAX), Some(999_999), Some(10)]))),
            (Field::new("d_pos", DataType::Decimal128(20, 4), true), Arc::new(Decimal128Array::from(vec![Some(0), Some(10000), Some(-12345), Some(5), None, Some(12345678901234567890)]).with_precision_and_scale(20, 4).unwrap())),
            (Field::new("d_neg", DataType::Decimal128(18, -2), true), Arc::new(Decimal128Array::from(vec![Some(0), Some(7), Some(-42), None, Some(100), Some(-1)]).with_precision_and_scale(18, -2).unwrap())),
            (Field::new("f64", DataType::Float64, true), Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), Some(f64::NAN), Some(-3.5), Some(1e200), None]))),
            (Field::new("f32", DataType::Float32, true), Arc::new(Float32Array::from(vec![Some(-0.0), Some(f32::NAN), Some(1.25), None, Some(-9.5), Some(0.0)]))),
            (Field::new("dt", DataType::Date32, true), Arc::new(Date32Array::from(vec![Some(0), Some(19723), Some(-1), None, Some(1), Some(100)]))),
            (Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true), Arc::new(TimestampMicrosecondArray::from(vec![Some(0), Some(-500), None, Some(1_700_000_000_000_000), Some(1), Some(99)]))),
            (Field::new("s", DataType::Utf8View, true), Arc::new(StringViewArray::from(vec![
                Some(""),
                Some("a"),
                Some("12345678"),
                Some("0123456789abcdef0123456789abcdef"),
                Some("0123456789abcdef0123456789abcdefX"),
                None,
            ]))),
            (with_logical_type(Field::new("dv", DataType::Utf8View, true), LogicalType::DecimalVar), Arc::new(StringViewArray::from(vec![
                Some("000.00"),
                Some("-0.00"),
                Some("+0012.3400"),
                Some("-00042.0"),
                None,
                Some("12345678901234567890123456789012345678901234567890123456789012345.0010"),
            ]))),
            (Field::new("bin", DataType::BinaryView, true), Arc::new(BinaryViewArray::from(vec![
                Some(b"".as_slice()),
                Some(b"\x00\xff\x01".as_slice()),
                Some(&[0xAB; 32]),
                Some(&[0xCD; 65]),
                None,
                Some(&[0xEF; 64]),
            ]))),
        ];

        let sort_fields: Vec<SortField> = cols.iter().map(|(f, _)| SortField::new(canonical_fingerprint_type(f))).collect();
        let conv = RowConverter::new(sort_fields).unwrap();
        let canon_cols: Vec<ArrayRef> = cols.iter().map(|(f, a)| canonicalize_hash_column(a, f)).collect();
        let expected_rows = conv.convert_columns(&canon_cols).unwrap();
        let fast_cols: Vec<FastCanonCol<'_>> = cols
            .iter()
            .map(|(f, a)| FastCanonCol::try_from_array(a.as_ref(), f).expect("supported fast col"))
            .collect();

        for r in 0..6 {
            let mut got = Vec::new();
            let mut hasher = DeterministicHasher64::new();
            for col in &fast_cols {
                col.encode_cell(r, &mut got);
                col.encode_cell(r, &mut hasher);
            }
            let exp = expected_rows.row(r);
            assert_eq!(got.as_slice(), exp.as_ref(), "row {r} bytes differ from arrow-row");
            assert_eq!(hasher.finish(), deltaring_core::deterministic_hash64(exp.as_ref()), "row {r} hash differs");
        }
    }
}
