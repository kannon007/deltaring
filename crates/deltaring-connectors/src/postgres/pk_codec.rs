//! Zero-Allocation Canonical Primary-Key Encoder (`postgres::pk_codec`).
//!
//! Encodes single and composite PostgreSQL primary keys directly from `WalCell<'_>` (text or
//! binary wire mode) or 1-row Arrow `RecordBatch` into a reusable scratch `Vec<u8>`, guaranteeing
//! bit-identical canonical bytes across text wire mode, binary wire mode, and Arrow batches.

#![forbid(unsafe_code)]

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, TimeUnit};
use deltaring_connector::{ConnectorError, TableSpec};

use crate::pg_wal::pg_copy_binary::{
    format_pg_binary_numeric_text, format_pg_binary_uuid_buf, parse_pg_binary_jsonb,
    parse_pg_binary_numeric,
};
use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY,
};
use crate::pg_wal::wal_columnar::WalCell;
use crate::pg_wal::wire::PG_EPOCH_UNIX_OFFSET_US;

#[inline]
pub(crate) fn parse_pg_ascii_i64(raw: &[u8]) -> Option<i64> {
    let (&first, rest) = raw.split_first()?;
    let (neg, digits) = match first {
        b'-' => (true, rest),
        b'+' => (false, rest),
        _ => (false, raw),
    };
    if digits.is_empty() { return None; }
    if digits.len() <= 18 {
        let mut acc = 0u64;
        for &b in digits {
            let d = b.wrapping_sub(b'0');
            if d > 9 { return None; }
            acc = acc * 10 + u64::from(d);
        }
        return Some(if neg { -(acc as i64) } else { acc as i64 });
    }
    let mut acc = 0u64;
    for &b in digits {
        let d = b.wrapping_sub(b'0');
        if d > 9 { return None; }
        acc = acc.checked_mul(10)?.checked_add(u64::from(d))?;
    }
    if neg {
        let max_neg = (i64::MAX as u64) + 1;
        if acc == max_neg { Some(i64::MIN) } else if acc < max_neg { Some(-(acc as i64)) } else { None }
    } else {
        i64::try_from(acc).ok()
    }
}

#[inline]
pub(crate) fn parse_pg_ascii_i32(raw: &[u8]) -> Option<i32> {
    parse_pg_ascii_i64(raw).and_then(|v| i32::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_pg_ascii_i16(raw: &[u8]) -> Option<i16> {
    parse_pg_ascii_i64(raw).and_then(|v| i16::try_from(v).ok())
}

#[inline]
fn write_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) -> bool {
    let Ok(len) = u32::try_from(bytes.len()) else { return false; };
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    true
}

#[inline]
fn canon_f32_bits(v: f32) -> Option<u32> {
    v.is_finite().then(|| if v == 0.0 { 0.0f32.to_bits() } else { v.to_bits() })
}

#[inline]
fn canon_f64_bits(v: f64) -> Option<u64> {
    v.is_finite().then(|| if v == 0.0 { 0.0f64.to_bits() } else { v.to_bits() })
}

#[derive(Clone, Debug)]
enum PkColPlan {
    Bool,
    Int16,
    Int32,
    Int64 { is_oid: bool },
    Float32,
    Float64,
    Decimal128 { precision: u8, scale: i8 },
    Date32,
    Time64Us,
    TimestampUs { with_tz: bool },
    Utf8 { pg_oid: Option<u32> },
    Binary,
}

impl PkColPlan {
    fn from_field(field: &Field) -> Option<Self> {
        let oid = field.metadata().get(PG_OID_META_KEY).and_then(|s| s.parse::<u32>().ok());
        Some(match field.data_type() {
            DataType::Boolean => Self::Bool,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64 { is_oid: oid == Some(26) },
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Decimal128(precision, scale) => Self::Decimal128 { precision: *precision, scale: *scale },
            DataType::Date32 => Self::Date32,
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us,
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TimestampUs { with_tz: tz.is_some() },
            DataType::Utf8View | DataType::Utf8 => Self::Utf8 { pg_oid: oid },
            DataType::BinaryView | DataType::Binary => Self::Binary,
            _ => return None,
        })
    }

    #[inline]
    fn encode_cell(&self, cell: WalCell<'_>, out: &mut Vec<u8>) -> bool {
        if matches!(cell, WalCell::Null) { return false; }
        match *self {
            Self::Bool => {
                let v = match cell {
                    WalCell::Text(b"t" | b"true" | b"1") => true,
                    WalCell::Text(b"f" | b"false" | b"0") => false,
                    WalCell::Binary(b) if b.len() == 1 => b[0] != 0,
                    _ => return false,
                };
                out.push(u8::from(v));
                true
            }
            Self::Int16 => {
                let v = match cell {
                    WalCell::Text(raw) => parse_pg_ascii_i16(raw),
                    WalCell::Binary(b) => b.try_into().ok().map(i16::from_be_bytes),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Int32 => {
                let v = match cell {
                    WalCell::Text(raw) => parse_pg_ascii_i32(raw),
                    WalCell::Binary(b) => b.try_into().ok().map(i32::from_be_bytes),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Int64 { is_oid } => {
                let v = match cell {
                    WalCell::Text(raw) => parse_pg_ascii_i64(raw),
                    WalCell::Binary(b) if is_oid => b.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a))),
                    WalCell::Binary(b) => b.try_into().ok().map(i64::from_be_bytes),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Float32 => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(|s| s.parse::<f32>().ok()),
                    WalCell::Binary(b) => b.try_into().ok().map(f32::from_be_bytes),
                    WalCell::Null => None,
                };
                let Some(bits) = v.and_then(canon_f32_bits) else { return false; };
                out.extend_from_slice(&bits.to_le_bytes());
                true
            }
            Self::Float64 => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(|s| s.parse::<f64>().ok()),
                    WalCell::Binary(b) => b.try_into().ok().map(f64::from_be_bytes),
                    WalCell::Null => None,
                };
                let Some(bits) = v.and_then(canon_f64_bits) else { return false; };
                out.extend_from_slice(&bits.to_le_bytes());
                true
            }
            Self::Decimal128 { precision, scale } => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(|t| parse_pg_decimal128(t, precision, scale)),
                    WalCell::Binary(b) => parse_pg_binary_numeric(b, scale, precision),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Date32 => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(parse_pg_date),
                    WalCell::Binary(b) => b.try_into().ok().map(i32::from_be_bytes)
                        .filter(|&d| d != i32::MIN && d != i32::MAX)
                        .and_then(|d| d.checked_add(PG_DATE_UNIX_OFFSET_DAYS)),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Time64Us => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(parse_pg_time_us),
                    WalCell::Binary(b) => b.try_into().ok().map(i64::from_be_bytes)
                        .filter(|us| (0..US_PER_DAY).contains(us)),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::TimestampUs { with_tz } => {
                let v = match cell {
                    WalCell::Text(raw) => std::str::from_utf8(raw).ok().and_then(|t| {
                        if with_tz { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) }
                    }),
                    WalCell::Binary(b) => b.try_into().ok().map(i64::from_be_bytes)
                        .filter(|&us| us != i64::MIN && us != i64::MAX)
                        .and_then(|us| us.checked_add(PG_EPOCH_UNIX_OFFSET_US)),
                    WalCell::Null => None,
                };
                let Some(v) = v else { return false; };
                out.extend_from_slice(&v.to_le_bytes());
                true
            }
            Self::Utf8 { pg_oid } => match cell {
                WalCell::Text(raw) => std::str::from_utf8(raw).is_ok() && write_len_prefixed(out, raw),
                WalCell::Binary(raw) => match pg_oid {
                    Some(2950) => format_pg_binary_uuid_buf(raw).is_some_and(|u| write_len_prefixed(out, &u)),
                    Some(3802) => parse_pg_binary_jsonb(raw).is_some_and(|j| write_len_prefixed(out, j)),
                    Some(1700) => format_pg_binary_numeric_text(raw).is_some_and(|s| write_len_prefixed(out, s.as_bytes())),
                    None | Some(19 | 25 | 114 | 1042 | 1043) => std::str::from_utf8(raw).is_ok() && write_len_prefixed(out, raw),
                    Some(_) => false,
                },
                WalCell::Null => false,
            },
            Self::Binary => match cell {
                WalCell::Binary(raw) => write_len_prefixed(out, raw),
                WalCell::Text(raw) => parse_pg_bytea(raw).is_some_and(|b| write_len_prefixed(out, &b)),
                WalCell::Null => false,
            },
        }
    }

    #[inline]
    fn encode_batch_row0(&self, col: &ArrayRef, out: &mut Vec<u8>) -> bool {
        if col.is_null(0) { return false; }
        match *self {
            Self::Bool => col.as_any().downcast_ref::<BooleanArray>().is_some_and(|a| { out.push(u8::from(a.value(0))); true }),
            Self::Int16 => col.as_any().downcast_ref::<Int16Array>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Int32 => col.as_any().downcast_ref::<Int32Array>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Int64 { .. } => col.as_any().downcast_ref::<Int64Array>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Float32 => col.as_any().downcast_ref::<Float32Array>().and_then(|a| canon_f32_bits(a.value(0))).is_some_and(|b| { out.extend_from_slice(&b.to_le_bytes()); true }),
            Self::Float64 => col.as_any().downcast_ref::<Float64Array>().and_then(|a| canon_f64_bits(a.value(0))).is_some_and(|b| { out.extend_from_slice(&b.to_le_bytes()); true }),
            Self::Decimal128 { .. } => col.as_any().downcast_ref::<Decimal128Array>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Date32 => col.as_any().downcast_ref::<Date32Array>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Time64Us => col.as_any().downcast_ref::<Time64MicrosecondArray>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::TimestampUs { .. } => col.as_any().downcast_ref::<TimestampMicrosecondArray>().is_some_and(|a| { out.extend_from_slice(&a.value(0).to_le_bytes()); true }),
            Self::Utf8 { .. } => {
                if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                    write_len_prefixed(out, a.value(0).as_bytes())
                } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                    write_len_prefixed(out, a.value(0).as_bytes())
                } else {
                    false
                }
            }
            Self::Binary => {
                if let Some(a) = col.as_any().downcast_ref::<BinaryViewArray>() {
                    write_len_prefixed(out, a.value(0))
                } else if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
                    write_len_prefixed(out, a.value(0))
                } else {
                    false
                }
            }
        }
    }
}

/// Pre-compiled zero-allocation canonical PK byte encoder for a tracked PostgreSQL table.
#[derive(Clone, Debug)]
pub(crate) struct PgPkCodec {
    cols: Vec<PkColPlan>,
}

impl PgPkCodec {
    pub(crate) fn from_spec(spec: &TableSpec) -> Option<(Vec<usize>, Self)> {
        if spec.pk_columns.is_empty() { return None; }
        let mut idxs = Vec::with_capacity(spec.pk_columns.len());
        let mut cols = Vec::with_capacity(spec.pk_columns.len());
        for pk in &spec.pk_columns {
            let idx = spec.schema.index_of(pk).ok()?;
            idxs.push(idx);
            cols.push(PkColPlan::from_field(spec.schema.field(idx))?);
        }
        Some((idxs, Self { cols }))
    }

    #[inline]
    pub(crate) fn encode_cells_into<'a>(
        &self,
        idxs: &[usize],
        mut get_cell: impl FnMut(usize) -> Option<WalCell<'a>>,
        out: &mut Vec<u8>,
    ) -> bool {
        out.clear();
        for (plan, &idx) in self.cols.iter().zip(idxs.iter()) {
            let Some(cell) = get_cell(idx) else { return false; };
            if !plan.encode_cell(cell, out) { return false; }
        }
        true
    }

    #[inline]
    pub(crate) fn encode_batch_row0_into(
        &self,
        idxs: &[usize],
        batch: &RecordBatch,
        out: &mut Vec<u8>,
    ) -> Result<bool, ConnectorError> {
        if batch.num_rows() == 0 { return Ok(false); }
        out.clear();
        for (plan, &idx) in self.cols.iter().zip(idxs.iter()) {
            let Some(col) = batch.columns().get(idx) else { return Ok(false); };
            if !plan.encode_batch_row0(col, out) { return Ok(false); }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_schema::Schema;
    use deltaring_connector::TableId;

    use super::*;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;
    use crate::pg_wal::toast_cache::CachedCol;
    use crate::pg_wal::tuple_codec::decode_cached_cols_to_row;

    fn pack_typmod(p: i32, s: i32) -> i32 { (((p & 0xFFFF) << 16) | (s & 0x7ff)) + 4 }

    #[test]
    fn ascii_int_parsers_match_std_parse_at_extremes() {
        for s in ["0", "-0", "+0", "42", "-42", "9223372036854775807", "-9223372036854775808",
                  "9223372036854775808", "-9223372036854775809", "", "+", "-", " 1", "1 ", "12a"] {
            assert_eq!(parse_pg_ascii_i64(s.as_bytes()), s.parse::<i64>().ok(), "i64 mismatch for '{s}'");
            assert_eq!(parse_pg_ascii_i32(s.as_bytes()), s.parse::<i32>().ok(), "i32 mismatch for '{s}'");
            assert_eq!(parse_pg_ascii_i16(s.as_bytes()), s.parse::<i16>().ok(), "i16 mismatch for '{s}'");
        }
    }

    #[test]
    fn pk_codec_canonical_equivalence_across_text_binary_and_record_batch() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("b", 16, -1, false),
            pg_col_to_arrow_field("i2", 21, -1, false),
            pg_col_to_arrow_field("i4", 23, -1, false),
            pg_col_to_arrow_field("i8", 20, -1, false),
            pg_col_to_arrow_field("oid_c", 26, -1, false),
            pg_col_to_arrow_field("f4", 700, -1, false),
            pg_col_to_arrow_field("f8", 701, -1, false),
            pg_col_to_arrow_field("dec", 1700, pack_typmod(10, 2), false),
            pg_col_to_arrow_field("dt", 1082, -1, false),
            pg_col_to_arrow_field("tm", 1083, -1, false),
            pg_col_to_arrow_field("ts", 1114, -1, false),
            pg_col_to_arrow_field("tstz", 1184, -1, false),
            pg_col_to_arrow_field("txt", 25, -1, false),
            pg_col_to_arrow_field("u", 2950, -1, false),
            pg_col_to_arrow_field("bin", 17, -1, false),
        ]));
        let pk_names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let spec = TableSpec::new(TableId::new("public", "all_pk"), Arc::clone(&schema), pk_names);
        let (idxs, codec) = PgPkCodec::from_spec(&spec).unwrap();

        let uuid_bin = [0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00];
        let mut num_bin = Vec::new();
        for w in [2u16, 0u16, 0x4000u16, 2u16, 1234u16, 5000u16] { num_bin.extend_from_slice(&w.to_be_bytes()); }

        let txt_cells = [
            WalCell::Text(b"t"), WalCell::Text(b"-7"), WalCell::Text(b"1024"),
            WalCell::Text(b"-9000000000"), WalCell::Text(b"3000000000"),
            WalCell::Text(b"-0.0"), WalCell::Text(b"1.25"),
            WalCell::Text(b"-1234.50"), WalCell::Text(b"2000-01-01"), WalCell::Text(b"00:00:01"),
            WalCell::Text(b"2000-01-01 00:00:00"), WalCell::Text(b"2000-01-01 00:00:00+00"),
            WalCell::Text(b"hello"), WalCell::Text(b"550e8400-e29b-41d4-a716-446655440000"),
            WalCell::Text(b"\\xdeadbeef"),
        ];
        let i2b = (-7i16).to_be_bytes();
        let i4b = 1024i32.to_be_bytes();
        let i8b = (-9_000_000_000i64).to_be_bytes();
        let oidb = 3_000_000_000u32.to_be_bytes();
        let f4b = 0.0f32.to_be_bytes();
        let f8b = 1.25f64.to_be_bytes();
        let dtb = 0i32.to_be_bytes();
        let tmb = 1_000_000i64.to_be_bytes();
        let tsb = 0i64.to_be_bytes();
        let bin_cells = [
            WalCell::Binary(&[1]), WalCell::Binary(&i2b), WalCell::Binary(&i4b),
            WalCell::Binary(&i8b), WalCell::Binary(&oidb), WalCell::Binary(&f4b),
            WalCell::Binary(&f8b), WalCell::Binary(&num_bin), WalCell::Binary(&dtb),
            WalCell::Binary(&tmb), WalCell::Binary(&tsb), WalCell::Binary(&tsb),
            WalCell::Binary(b"hello"), WalCell::Binary(&uuid_bin), WalCell::Binary(&[0xde, 0xad, 0xbe, 0xef]),
        ];

        let cached_txt: Vec<CachedCol> = txt_cells.iter().map(|c| match c {
            WalCell::Text(b) => CachedCol::Text(b.to_vec()),
            WalCell::Binary(b) => CachedCol::Binary(b.to_vec()),
            WalCell::Null => CachedCol::Null,
        }).collect();
        let dec_batch = decode_cached_cols_to_row(&schema, &cached_txt).unwrap();

        let (mut k_txt, mut k_bin, mut k_rb) = (Vec::new(), Vec::new(), Vec::new());
        assert!(codec.encode_cells_into(&idxs, |i| Some(txt_cells[i]), &mut k_txt));
        assert!(codec.encode_cells_into(&idxs, |i| Some(bin_cells[i]), &mut k_bin));
        assert!(codec.encode_batch_row0_into(&idxs, &dec_batch.batch, &mut k_rb).unwrap());
        assert_eq!(k_txt, k_bin, "text and binary wire PKs must encode identically");
        assert_eq!(k_txt, k_rb, "text wire and RecordBatch PKs must encode identically");

        // Composite variable-length PKs must not collide: ("ab", "c") != ("a", "bc")
        let s2 = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("a", 25, -1, false),
            pg_col_to_arrow_field("b", 25, -1, false),
        ]));
        let spec2 = TableSpec::new(TableId::new("public", "c"), s2, vec!["a".into(), "b".into()]);
        let (idx2, c2) = PgPkCodec::from_spec(&spec2).unwrap();
        let (mut ka, mut kb) = (Vec::new(), Vec::new());
        assert!(c2.encode_cells_into(&idx2, |i| Some(if i == 0 { WalCell::Text(b"ab") } else { WalCell::Text(b"c") }), &mut ka));
        assert!(c2.encode_cells_into(&idx2, |i| Some(if i == 0 { WalCell::Text(b"a") } else { WalCell::Text(b"bc") }), &mut kb));
        assert_ne!(ka, kb);
    }
}
