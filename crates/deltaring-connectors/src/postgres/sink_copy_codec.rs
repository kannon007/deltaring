//! Pure Safe Rust Arrow -> PostgreSQL `PGCOPY\n\xff\r\n\0` Binary Tuple Codec (`sink_copy_codec`).
//!
//! Resolves Arrow array downcasts once per column outside the row loop to avoid per-cell `TypeId`
//! dispatch overhead during bulk `COPY ... FROM STDIN (FORMAT BINARY)` streaming.

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};

use crate::pg_wal::pg_types::PG_DATE_UNIX_OFFSET_DAYS;
use crate::pg_wal::wire::{PgWalError, PG_EPOCH_UNIX_OFFSET_US};

const PGCOPY_SIGNATURE: &[u8; 19] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
const COPY_CHUNK_TARGET_BYTES: usize = 128 * 1024;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum PgBinaryWireKind {
    Bool, Int2, Int4, Int8, Float4, Float8, Numeric { scale: i8 },
    Date, Time, Timestamp, Timestamptz, Bytea, Text, Json, Jsonb, Uuid,
}

enum TextCol<'a> {
    Utf8View(&'a StringViewArray),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    BinView(&'a BinaryViewArray),
    Bin(&'a BinaryArray),
    LargeBin(&'a LargeBinaryArray),
}

impl<'a> TextCol<'a> {
    fn resolve(arr: &'a dyn Array, col_name: &str) -> Result<Self, PgWalError> {
        if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() { Ok(Self::Utf8View(a)) }
        else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() { Ok(Self::Utf8(a)) }
        else if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() { Ok(Self::LargeUtf8(a)) }
        else if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() { Ok(Self::BinView(a)) }
        else if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() { Ok(Self::Bin(a)) }
        else if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() { Ok(Self::LargeBin(a)) }
        else { Err(PgWalError::Protocol(format!("expected Utf8/Binary text array on '{col_name}'"))) }
    }

    #[inline]
    fn str_at(&self, row: usize, col_name: &str) -> Result<&'a str, PgWalError> {
        let s = match *self {
            Self::Utf8View(a) => a.value(row),
            Self::Utf8(a) => a.value(row),
            Self::LargeUtf8(a) => a.value(row),
            Self::BinView(a) => std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?,
            Self::Bin(a) => std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?,
            Self::LargeBin(a) => std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?,
        };
        if s.as_bytes().contains(&0) {
            return Err(PgWalError::Protocol(format!(
                "PostgreSQL text value on '{col_name}' cannot contain NUL byte"
            )));
        }
        Ok(s)
    }
}

enum CopyCol<'a> {
    Bool(&'a BooleanArray),
    I16(&'a Int16Array),
    I8AsI16(&'a Int8Array),
    U8AsI16(&'a UInt8Array),
    I32(&'a Int32Array),
    U16AsI32(&'a UInt16Array),
    I64(&'a Int64Array),
    U32AsI64(&'a UInt32Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Dec128(&'a Decimal128Array, u32),
    U64Num(&'a UInt64Array),
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    TimeSec(&'a Time32SecondArray),
    TimeMs(&'a Time32MillisecondArray),
    TimeUs(&'a Time64MicrosecondArray),
    TimeNs(&'a Time64NanosecondArray),
    TsSec(&'a TimestampSecondArray),
    TsMs(&'a TimestampMillisecondArray),
    TsUs(&'a TimestampMicrosecondArray),
    TsNs(&'a TimestampNanosecondArray),
    ByteaView(&'a BinaryViewArray),
    ByteaBin(&'a BinaryArray),
    ByteaLarge(&'a LargeBinaryArray),
    ByteaFixed(&'a FixedSizeBinaryArray),
    Text(TextCol<'a>, &'a str),
    Jsonb(TextCol<'a>, &'a str),
    UuidFixed(&'a FixedSizeBinaryArray, &'a str),
    UuidText(TextCol<'a>, &'a str),
}

fn resolve_copy_col<'a>(arr: &'a dyn Array, kind: PgBinaryWireKind, name: &'a str) -> Result<CopyCol<'a>, PgWalError> {
    Ok(match kind {
        PgBinaryWireKind::Bool => CopyCol::Bool(arr.as_any().downcast_ref::<BooleanArray>().unwrap()),
        PgBinaryWireKind::Int2 => {
            if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() { CopyCol::I16(a) }
            else if let Some(a) = arr.as_any().downcast_ref::<Int8Array>() { CopyCol::I8AsI16(a) }
            else { CopyCol::U8AsI16(arr.as_any().downcast_ref::<UInt8Array>().unwrap()) }
        }
        PgBinaryWireKind::Int4 => {
            if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() { CopyCol::I32(a) }
            else { CopyCol::U16AsI32(arr.as_any().downcast_ref::<UInt16Array>().unwrap()) }
        }
        PgBinaryWireKind::Int8 => {
            if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() { CopyCol::I64(a) }
            else { CopyCol::U32AsI64(arr.as_any().downcast_ref::<UInt32Array>().unwrap()) }
        }
        PgBinaryWireKind::Float4 => CopyCol::F32(arr.as_any().downcast_ref::<Float32Array>().unwrap()),
        PgBinaryWireKind::Float8 => CopyCol::F64(arr.as_any().downcast_ref::<Float64Array>().unwrap()),
        PgBinaryWireKind::Numeric { scale } => {
            if let Some(a) = arr.as_any().downcast_ref::<Decimal128Array>() { CopyCol::Dec128(a, scale.max(0) as u32) }
            else { CopyCol::U64Num(arr.as_any().downcast_ref::<UInt64Array>().unwrap()) }
        }
        PgBinaryWireKind::Date => {
            if let Some(a) = arr.as_any().downcast_ref::<Date32Array>() { CopyCol::Date32(a) }
            else { CopyCol::Date64(arr.as_any().downcast_ref::<Date64Array>().unwrap()) }
        }
        PgBinaryWireKind::Time => match arr.data_type() {
            DataType::Time32(TimeUnit::Second) => CopyCol::TimeSec(arr.as_any().downcast_ref().unwrap()),
            DataType::Time32(TimeUnit::Millisecond) => CopyCol::TimeMs(arr.as_any().downcast_ref().unwrap()),
            DataType::Time64(TimeUnit::Microsecond) => CopyCol::TimeUs(arr.as_any().downcast_ref().unwrap()),
            DataType::Time64(TimeUnit::Nanosecond) => CopyCol::TimeNs(arr.as_any().downcast_ref().unwrap()),
            other => return Err(PgWalError::Protocol(format!("unexpected Time type {other:?}"))),
        },
        PgBinaryWireKind::Timestamp | PgBinaryWireKind::Timestamptz => match arr.data_type() {
            DataType::Timestamp(TimeUnit::Second, _) => CopyCol::TsSec(arr.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Millisecond, _) => CopyCol::TsMs(arr.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Microsecond, _) => CopyCol::TsUs(arr.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => CopyCol::TsNs(arr.as_any().downcast_ref().unwrap()),
            other => return Err(PgWalError::Protocol(format!("unexpected timestamp type {other:?}"))),
        },
        PgBinaryWireKind::Bytea => {
            if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() { CopyCol::ByteaView(a) }
            else if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() { CopyCol::ByteaBin(a) }
            else if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() { CopyCol::ByteaLarge(a) }
            else { CopyCol::ByteaFixed(arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap()) }
        }
        PgBinaryWireKind::Text | PgBinaryWireKind::Json => CopyCol::Text(TextCol::resolve(arr, name)?, name),
        PgBinaryWireKind::Jsonb => CopyCol::Jsonb(TextCol::resolve(arr, name)?, name),
        PgBinaryWireKind::Uuid => {
            if let Some(a) = arr.as_any().downcast_ref::<FixedSizeBinaryArray>() { CopyCol::UuidFixed(a, name) }
            else { CopyCol::UuidText(TextCol::resolve(arr, name)?, name) }
        }
    })
}

/// Encodes `batch` into `128 KiB` `PGCOPY` binary `CopyData` chunks according to `wire_kinds`.
pub(crate) fn encode_pg_copy_chunks(
    batch: &RecordBatch,
    wire_kinds: &[PgBinaryWireKind],
) -> Result<Vec<Vec<u8>>, PgWalError> {
    let schema = batch.schema();
    let ncols = i16::try_from(wire_kinds.len())
        .map_err(|_| PgWalError::Protocol("too many columns for PostgreSQL COPY BINARY".into()))?;
    let resolved: Vec<(&dyn Array, CopyCol<'_>)> = wire_kinds
        .iter()
        .enumerate()
        .map(|(i, &k)| {
            let arr = batch.column(i).as_ref();
            Ok((arr, resolve_copy_col(arr, k, schema.field(i).name())?))
        })
        .collect::<Result<_, PgWalError>>()?;

    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut buf = Vec::with_capacity(COPY_CHUNK_TARGET_BYTES + 4096);
    buf.extend_from_slice(PGCOPY_SIGNATURE);

    let ncols_be = ncols.to_be_bytes();
    for row in 0..batch.num_rows() {
        buf.extend_from_slice(&ncols_be);
        for (arr, col) in &resolved {
            if arr.is_null(row) {
                buf.extend_from_slice(&(-1i32).to_be_bytes());
                continue;
            }
            encode_resolved_cell(&mut buf, col, row)?;
        }
        if buf.len() >= COPY_CHUNK_TARGET_BYTES {
            chunks.push(std::mem::replace(&mut buf, Vec::with_capacity(COPY_CHUNK_TARGET_BYTES + 4096)));
        }
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    chunks.push(buf);
    Ok(chunks)
}

#[inline]
fn write_field_bytes(buf: &mut Vec<u8>, payload: &[u8]) -> Result<(), PgWalError> {
    let len = i32::try_from(payload.len())
        .map_err(|_| PgWalError::Protocol("COPY BINARY field exceeds 2 GiB".into()))?;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    Ok(())
}

#[inline]
fn encode_resolved_cell(buf: &mut Vec<u8>, col: &CopyCol<'_>, row: usize) -> Result<(), PgWalError> {
    match col {
        CopyCol::Bool(a) => write_field_bytes(buf, &[u8::from(a.value(row))]),
        CopyCol::I16(a) => write_field_bytes(buf, &a.value(row).to_be_bytes()),
        CopyCol::I8AsI16(a) => write_field_bytes(buf, &i16::from(a.value(row)).to_be_bytes()),
        CopyCol::U8AsI16(a) => write_field_bytes(buf, &i16::from(a.value(row)).to_be_bytes()),
        CopyCol::I32(a) => write_field_bytes(buf, &a.value(row).to_be_bytes()),
        CopyCol::U16AsI32(a) => write_field_bytes(buf, &i32::from(a.value(row)).to_be_bytes()),
        CopyCol::I64(a) => write_field_bytes(buf, &a.value(row).to_be_bytes()),
        CopyCol::U32AsI64(a) => write_field_bytes(buf, &i64::from(a.value(row)).to_be_bytes()),
        CopyCol::F32(a) => write_field_bytes(buf, &a.value(row).to_bits().to_be_bytes()),
        CopyCol::F64(a) => write_field_bytes(buf, &a.value(row).to_bits().to_be_bytes()),
        CopyCol::Dec128(a, sc) => {
            let raw = a.value(row);
            encode_pg_numeric_binary(buf, raw.unsigned_abs(), raw < 0, *sc);
            Ok(())
        }
        CopyCol::U64Num(a) => { encode_pg_numeric_binary(buf, u128::from(a.value(row)), false, 0); Ok(()) }
        CopyCol::Date32(a) => {
            let pg_days = a.value(row).checked_sub(PG_DATE_UNIX_OFFSET_DAYS)
                .ok_or_else(|| PgWalError::Protocol("Date32 underflow".into()))?;
            write_field_bytes(buf, &pg_days.to_be_bytes())
        }
        CopyCol::Date64(a) => {
            let d = i32::try_from(a.value(row).div_euclid(86_400_000))
                .map_err(|_| PgWalError::Protocol("Date64 out of PG DATE range".into()))?;
            let pg_days = d.checked_sub(PG_DATE_UNIX_OFFSET_DAYS)
                .ok_or_else(|| PgWalError::Protocol("Date64 underflow".into()))?;
            write_field_bytes(buf, &pg_days.to_be_bytes())
        }
        CopyCol::TimeSec(a) => write_field_bytes(buf, &(i64::from(a.value(row)) * 1_000_000).to_be_bytes()),
        CopyCol::TimeMs(a) => write_field_bytes(buf, &(i64::from(a.value(row)) * 1_000).to_be_bytes()),
        CopyCol::TimeUs(a) => write_field_bytes(buf, &a.value(row).to_be_bytes()),
        CopyCol::TimeNs(a) => write_field_bytes(buf, &a.value(row).div_euclid(1_000).to_be_bytes()),
        CopyCol::TsSec(a) => write_pg_ts(buf, a.value(row).checked_mul(1_000_000).ok_or_else(|| PgWalError::Protocol("Timestamp(s) overflow".into()))?),
        CopyCol::TsMs(a) => write_pg_ts(buf, a.value(row).checked_mul(1_000).ok_or_else(|| PgWalError::Protocol("Timestamp(ms) overflow".into()))?),
        CopyCol::TsUs(a) => write_pg_ts(buf, a.value(row)),
        CopyCol::TsNs(a) => write_pg_ts(buf, a.value(row).div_euclid(1_000)),
        CopyCol::ByteaView(a) => write_field_bytes(buf, a.value(row)),
        CopyCol::ByteaBin(a) => write_field_bytes(buf, a.value(row)),
        CopyCol::ByteaLarge(a) => write_field_bytes(buf, a.value(row)),
        CopyCol::ByteaFixed(a) => write_field_bytes(buf, a.value(row)),
        CopyCol::Text(tc, name) => write_field_bytes(buf, tc.str_at(row, name)?.as_bytes()),
        CopyCol::Jsonb(tc, name) => {
            let s = tc.str_at(row, name)?;
            let len = i32::try_from(s.len() + 1).map_err(|_| PgWalError::Protocol("JSONB field exceeds 2 GiB".into()))?;
            buf.extend_from_slice(&len.to_be_bytes());
            buf.push(1u8);
            buf.extend_from_slice(s.as_bytes());
            Ok(())
        }
        CopyCol::UuidFixed(a, name) => {
            let bytes = a.value(row);
            if bytes.len() != 16 {
                return Err(PgWalError::Protocol(format!("UUID FixedSizeBinary on '{name}' must be 16 bytes")));
            }
            write_field_bytes(buf, bytes)
        }
        CopyCol::UuidText(tc, name) => write_field_bytes(buf, &parse_uuid_16(tc.str_at(row, name)?, name)?),
    }
}

#[inline]
fn write_pg_ts(buf: &mut Vec<u8>, unix_us: i64) -> Result<(), PgWalError> {
    let pg_us = unix_us.checked_sub(PG_EPOCH_UNIX_OFFSET_US)
        .ok_or_else(|| PgWalError::Protocol("Timestamp underflow".into()))?;
    write_field_bytes(buf, &pg_us.to_be_bytes())
}

fn parse_uuid_16(s: &str, col_name: &str) -> Result<[u8; 16], PgWalError> {
    let trimmed = s.trim();
    let body = trimmed.strip_prefix('{').and_then(|r| r.strip_suffix('}')).unwrap_or(trimmed);
    let (mut out, mut nibbles, mut cur) = ([0u8; 16], 0usize, 0u8);
    for &b in body.as_bytes() {
        if b == b'-' { continue; }
        let nib = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            _ => return Err(PgWalError::Protocol(format!("invalid UUID literal '{s}' on '{col_name}'"))),
        };
        if nibbles >= 32 { return Err(PgWalError::Protocol(format!("UUID literal '{s}' too long on '{col_name}'"))); }
        if nibbles % 2 == 0 { cur = nib << 4; } else { out[nibbles / 2] = cur | nib; }
        nibbles += 1;
    }
    if nibbles != 32 {
        return Err(PgWalError::Protocol(format!("UUID literal '{s}' must have 32 hex digits on '{col_name}'")));
    }
    Ok(out)
}

/// Encodes an unsigned `u128` magnitude + sign + non-negative `scale` into PostgreSQL `numeric_recv`
/// base-`10_000` (`NBASE`) binary wire layout without `u128` overflow up to full 38-digit precision.
pub(crate) fn encode_pg_numeric_binary(buf: &mut Vec<u8>, mut mag: u128, is_neg: bool, scale: u32) {
    let dscale = (scale as u16).to_be_bytes();
    if mag == 0 {
        buf.extend_from_slice(&8i32.to_be_bytes());
        buf.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        buf.extend_from_slice(&dscale);
        return;
    }
    let lowest_exp = -(scale.div_ceil(4) as i16);
    let mut groups: Vec<i16> = Vec::with_capacity(11);
    let rem = scale % 4;
    if rem != 0 {
        let div = 10u128.pow(rem);
        groups.push(((mag % div) * 10u128.pow(4 - rem)) as i16);
        mag /= div;
    }
    while mag > 0 {
        groups.push((mag % 10_000) as i16);
        mag /= 10_000;
    }
    let mut weight = lowest_exp + (groups.len() as i16) - 1;
    groups.reverse();
    let mut start = 0usize;
    while start < groups.len() && groups[start] == 0 { start += 1; weight -= 1; }
    let mut end = groups.len();
    while end > start && groups[end - 1] == 0 { end -= 1; }
    let trimmed = &groups[start..end];
    let sign: u16 = if is_neg { 0x4000 } else { 0x0000 };
    buf.extend_from_slice(&(8 + (trimmed.len() as i32) * 2).to_be_bytes());
    buf.extend_from_slice(&(trimmed.len() as i16).to_be_bytes());
    buf.extend_from_slice(&weight.to_be_bytes());
    buf.extend_from_slice(&sign.to_be_bytes());
    buf.extend_from_slice(&dscale);
    for &d in trimmed { buf.extend_from_slice(&d.to_be_bytes()); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_binary_base10000_handles_zero_negatives_unaligned_scale_and_38_digits() {
        let mut b = Vec::new();
        encode_pg_numeric_binary(&mut b, 0, false, 4);
        assert_eq!(&b[..12], &[0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 4]);

        b.clear();
        encode_pg_numeric_binary(&mut b, 1234, true, 2);
        assert_eq!(i16::from_be_bytes([b[4], b[5]]), 2);
        assert_eq!(i16::from_be_bytes([b[6], b[7]]), 0);
        assert_eq!(u16::from_be_bytes([b[8], b[9]]), 0x4000);
        assert_eq!(u16::from_be_bytes([b[10], b[11]]), 2);
        assert_eq!(i16::from_be_bytes([b[12], b[13]]), 12);
        assert_eq!(i16::from_be_bytes([b[14], b[15]]), 3400);

        b.clear();
        encode_pg_numeric_binary(&mut b, 5, false, 5);
        assert_eq!(i16::from_be_bytes([b[4], b[5]]), 1);
        assert_eq!(i16::from_be_bytes([b[6], b[7]]), -2);
        assert_eq!(i16::from_be_bytes([b[12], b[13]]), 5000);

        b.clear();
        encode_pg_numeric_binary(&mut b, 10u128.pow(38) - 1, false, 18);
        assert_eq!(i16::from_be_bytes([b[4], b[5]]), 10);
    }
}
