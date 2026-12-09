//! Pure Safe Rust Arrow -> PostgreSQL `PGCOPY\n\xff\r\n\0` Binary Tuple Codec (`sink_copy_codec`).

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
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric { scale: i8 },
    Date,
    Time,
    Timestamp,
    Timestamptz,
    Bytea,
    Text,
    Json,
    Jsonb,
    Uuid,
}

/// Encodes `batch` into `128 KiB` `PGCOPY` binary `CopyData` chunks according to `wire_kinds`.
pub(crate) fn encode_pg_copy_chunks(
    batch: &RecordBatch,
    wire_kinds: &[PgBinaryWireKind],
) -> Result<Vec<Vec<u8>>, PgWalError> {
    let schema = batch.schema();
    let ncols = i16::try_from(wire_kinds.len())
        .map_err(|_| PgWalError::Protocol("too many columns for PostgreSQL COPY BINARY".into()))?;
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut buf = Vec::with_capacity(COPY_CHUNK_TARGET_BYTES + 4096);
    buf.extend_from_slice(PGCOPY_SIGNATURE);

    let ncols_be = ncols.to_be_bytes();
    for row in 0..batch.num_rows() {
        buf.extend_from_slice(&ncols_be);
        for (c_idx, &kind) in wire_kinds.iter().enumerate() {
            encode_cell_binary(&mut buf, batch.column(c_idx).as_ref(), row, kind, schema.field(c_idx).name())?;
        }
        if buf.len() >= COPY_CHUNK_TARGET_BYTES {
            chunks.push(std::mem::replace(&mut buf, Vec::with_capacity(COPY_CHUNK_TARGET_BYTES + 4096)));
        }
    }
    buf.extend_from_slice(&(-1i16).to_be_bytes());
    chunks.push(buf);
    Ok(chunks)
}

fn write_field_bytes(buf: &mut Vec<u8>, payload: &[u8]) -> Result<(), PgWalError> {
    let len = i32::try_from(payload.len())
        .map_err(|_| PgWalError::Protocol("COPY BINARY field exceeds 2 GiB".into()))?;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    Ok(())
}

fn extract_utf8_str<'a>(arr: &'a dyn Array, row: usize, col_name: &str) -> Result<&'a str, PgWalError> {
    let s = if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() {
        a.value(row)
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        a.value(row)
    } else if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        a.value(row)
    } else if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() {
        std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?
    } else if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() {
        std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?
    } else if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
        std::str::from_utf8(a.value(row)).map_err(PgWalError::InvalidUtf8)?
    } else {
        return Err(PgWalError::Protocol(format!("expected Utf8/Binary text array on '{col_name}'")));
    };
    if s.as_bytes().contains(&0) {
        return Err(PgWalError::Protocol(format!(
            "PostgreSQL text value on '{col_name}' cannot contain NUL byte"
        )));
    }
    Ok(s)
}

fn parse_uuid_16(s: &str, col_name: &str) -> Result<[u8; 16], PgWalError> {
    let trimmed = s.trim();
    let body = trimmed.strip_prefix('{').and_then(|r| r.strip_suffix('}')).unwrap_or(trimmed);
    let mut out = [0u8; 16];
    let mut nibbles = 0usize;
    let mut cur = 0u8;
    for &b in body.as_bytes() {
        if b == b'-' {
            continue;
        }
        let nib = match b {
            b'0'..=b'9' => b - b'0',
            b'a'..=b'f' => b - b'a' + 10,
            b'A'..=b'F' => b - b'A' + 10,
            _ => return Err(PgWalError::Protocol(format!("invalid UUID literal '{s}' on '{col_name}'"))),
        };
        if nibbles >= 32 {
            return Err(PgWalError::Protocol(format!("UUID literal '{s}' too long on '{col_name}'")));
        }
        if nibbles % 2 == 0 {
            cur = nib << 4;
        } else {
            out[nibbles / 2] = cur | nib;
        }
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
        buf.extend_from_slice(&[0, 0, 0, 0, 0, 0]); // ndigits=0, weight=0, NUMERIC_POS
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
    while start < groups.len() && groups[start] == 0 {
        start += 1;
        weight -= 1;
    }
    let mut end = groups.len();
    while end > start && groups[end - 1] == 0 {
        end -= 1;
    }
    let trimmed = &groups[start..end];
    let sign: u16 = if is_neg { 0x4000 } else { 0x0000 };
    buf.extend_from_slice(&(8 + (trimmed.len() as i32) * 2).to_be_bytes());
    buf.extend_from_slice(&(trimmed.len() as i16).to_be_bytes());
    buf.extend_from_slice(&weight.to_be_bytes());
    buf.extend_from_slice(&sign.to_be_bytes());
    buf.extend_from_slice(&dscale);
    for &d in trimmed {
        buf.extend_from_slice(&d.to_be_bytes());
    }
}

fn timestamp_to_unix_us(arr: &dyn Array, row: usize) -> Result<i64, PgWalError> {
    match arr.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => arr
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap()
            .value(row)
            .checked_mul(1_000_000)
            .ok_or_else(|| PgWalError::Protocol("Timestamp(s) overflow".into())),
        DataType::Timestamp(TimeUnit::Millisecond, _) => arr
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .value(row)
            .checked_mul(1_000)
            .ok_or_else(|| PgWalError::Protocol("Timestamp(ms) overflow".into())),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Ok(arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            Ok(arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row).div_euclid(1_000))
        }
        other => Err(PgWalError::Protocol(format!("unexpected timestamp type {other:?}"))),
    }
}

fn encode_cell_binary(
    buf: &mut Vec<u8>,
    arr: &dyn Array,
    row: usize,
    kind: PgBinaryWireKind,
    col_name: &str,
) -> Result<(), PgWalError> {
    if arr.is_null(row) {
        buf.extend_from_slice(&(-1i32).to_be_bytes());
        return Ok(());
    }
    match kind {
        PgBinaryWireKind::Bool => write_field_bytes(buf, &[u8::from(arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row))]),
        PgBinaryWireKind::Int2 => {
            let v = if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() {
                a.value(row)
            } else if let Some(a) = arr.as_any().downcast_ref::<Int8Array>() {
                i16::from(a.value(row))
            } else {
                i16::from(arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row))
            };
            write_field_bytes(buf, &v.to_be_bytes())
        }
        PgBinaryWireKind::Int4 => {
            let v = if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                a.value(row)
            } else {
                i32::from(arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row))
            };
            write_field_bytes(buf, &v.to_be_bytes())
        }
        PgBinaryWireKind::Int8 => {
            let v = if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                a.value(row)
            } else {
                i64::from(arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row))
            };
            write_field_bytes(buf, &v.to_be_bytes())
        }
        PgBinaryWireKind::Float4 => write_field_bytes(buf, &arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row).to_bits().to_be_bytes()),
        PgBinaryWireKind::Float8 => write_field_bytes(buf, &arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row).to_bits().to_be_bytes()),
        PgBinaryWireKind::Numeric { scale } => {
            if let Some(a) = arr.as_any().downcast_ref::<Decimal128Array>() {
                let raw = a.value(row);
                encode_pg_numeric_binary(buf, raw.unsigned_abs(), raw < 0, scale.max(0) as u32);
            } else {
                let raw = arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row);
                encode_pg_numeric_binary(buf, u128::from(raw), false, 0);
            }
            Ok(())
        }
        PgBinaryWireKind::Date => {
            let days = if let Some(a) = arr.as_any().downcast_ref::<Date32Array>() {
                a.value(row)
            } else {
                let d64 = arr.as_any().downcast_ref::<Date64Array>().unwrap().value(row).div_euclid(86_400_000);
                i32::try_from(d64).map_err(|_| PgWalError::Protocol("Date64 out of PG DATE range".into()))?
            };
            let pg_days = days.checked_sub(PG_DATE_UNIX_OFFSET_DAYS).ok_or_else(|| PgWalError::Protocol("Date32 underflow".into()))?;
            write_field_bytes(buf, &pg_days.to_be_bytes())
        }
        PgBinaryWireKind::Time => {
            let us: i64 = match arr.data_type() {
                DataType::Time32(TimeUnit::Second) => i64::from(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)) * 1_000_000,
                DataType::Time32(TimeUnit::Millisecond) => i64::from(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)) * 1_000,
                DataType::Time64(TimeUnit::Microsecond) => arr.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row),
                DataType::Time64(TimeUnit::Nanosecond) => arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row).div_euclid(1_000),
                other => return Err(PgWalError::Protocol(format!("unexpected Time type {other:?}"))),
            };
            write_field_bytes(buf, &us.to_be_bytes())
        }
        PgBinaryWireKind::Timestamp | PgBinaryWireKind::Timestamptz => {
            let pg_us = timestamp_to_unix_us(arr, row)?
                .checked_sub(PG_EPOCH_UNIX_OFFSET_US)
                .ok_or_else(|| PgWalError::Protocol("Timestamp underflow".into()))?;
            write_field_bytes(buf, &pg_us.to_be_bytes())
        }
        PgBinaryWireKind::Bytea => {
            let b: &[u8] = if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() {
                a.value(row)
            } else if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() {
                a.value(row)
            } else if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
                a.value(row)
            } else {
                arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row)
            };
            write_field_bytes(buf, b)
        }
        PgBinaryWireKind::Text | PgBinaryWireKind::Json => {
            write_field_bytes(buf, extract_utf8_str(arr, row, col_name)?.as_bytes())
        }
        PgBinaryWireKind::Jsonb => {
            let s = extract_utf8_str(arr, row, col_name)?;
            let len = i32::try_from(s.len() + 1).map_err(|_| PgWalError::Protocol("JSONB field exceeds 2 GiB".into()))?;
            buf.extend_from_slice(&len.to_be_bytes());
            buf.push(1u8);
            buf.extend_from_slice(s.as_bytes());
            Ok(())
        }
        PgBinaryWireKind::Uuid => {
            if let Some(a) = arr.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                let bytes = a.value(row);
                if bytes.len() != 16 {
                    return Err(PgWalError::Protocol(format!("UUID FixedSizeBinary on '{col_name}' must be 16 bytes")));
                }
                return write_field_bytes(buf, bytes);
            }
            write_field_bytes(buf, &parse_uuid_16(extract_utf8_str(arr, row, col_name)?, col_name)?)
        }
    }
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
