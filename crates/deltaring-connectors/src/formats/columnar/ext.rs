//! Extended Columnar Builders & Formatters (`Decimal256`, `Time32`, `Time64(ns)`, `FixedSizeBinary`).

use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, Decimal256Builder, FixedSizeBinaryBuilder, Time32MillisecondBuilder,
    Time32SecondBuilder, Time64NanosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, Decimal256Array, FixedSizeBinaryArray, Time32MillisecondArray,
    Time32SecondArray, Time64NanosecondArray,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, TimeUnit};
use deltaring_connector::ConnectorError;

use crate::auth_crypto::base64_encode;
use crate::common_util::write_json_escaped_str;
use crate::formats::scalar_parse::{
    format_binary_hex, format_time_ms, format_time_ns, format_time_s, parse_binary_text,
    parse_time32_ms, parse_time32_s, parse_time_ns,
};

pub(crate) enum ExtColumnBuilder {
    Decimal256 { builder: Decimal256Builder, precision: u8, scale: i8 },
    Time32Sec(Time32SecondBuilder),
    Time32Ms(Time32MillisecondBuilder),
    Time64Ns(Time64NanosecondBuilder),
    FixedSizeBin { builder: FixedSizeBinaryBuilder, byte_width: usize },
}

impl ExtColumnBuilder {
    pub(crate) fn try_new(dt: &DataType, cap: usize) -> Result<Option<Self>, ConnectorError> {
        Ok(match dt {
            DataType::Decimal256(p, s) => Some(Self::Decimal256 {
                builder: Decimal256Builder::with_capacity(cap).with_precision_and_scale(*p, *s)?,
                precision: *p,
                scale: *s,
            }),
            DataType::Time32(TimeUnit::Second) => {
                Some(Self::Time32Sec(Time32SecondBuilder::with_capacity(cap)))
            }
            DataType::Time32(TimeUnit::Millisecond) => {
                Some(Self::Time32Ms(Time32MillisecondBuilder::with_capacity(cap)))
            }
            DataType::Time64(TimeUnit::Nanosecond) => {
                Some(Self::Time64Ns(Time64NanosecondBuilder::with_capacity(cap)))
            }
            DataType::FixedSizeBinary(len) => {
                if *len < 0 {
                    return Err(ConnectorError::InvalidInput(format!(
                        "invalid FixedSizeBinary byte width: {len}"
                    )));
                }
                Some(Self::FixedSizeBin {
                    builder: FixedSizeBinaryBuilder::with_capacity(cap, *len),
                    byte_width: *len as usize,
                })
            }
            _ => None,
        })
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Decimal256 { builder, .. } => builder.len(),
            Self::Time32Sec(b) => b.len(),
            Self::Time32Ms(b) => b.len(),
            Self::Time64Ns(b) => b.len(),
            Self::FixedSizeBin { builder, .. } => builder.len(),
        }
    }

    pub(crate) fn append_null(&mut self) {
        match self {
            Self::Decimal256 { builder, .. } => builder.append_null(),
            Self::Time32Sec(b) => b.append_null(),
            Self::Time32Ms(b) => b.append_null(),
            Self::Time64Ns(b) => b.append_null(),
            Self::FixedSizeBin { builder, .. } => builder.append_null(),
        }
    }

    pub(crate) fn append_str(&mut self, t: &str) -> bool {
        match self {
            Self::Decimal256 { builder, precision, scale } => {
                match parse_decimal256(t, *precision, *scale) {
                    Some(v) => { builder.append_value(v); true }
                    None => { builder.append_null(); false }
                }
            }
            Self::Time32Sec(b) => match parse_time32_s(t) {
                Some(v) => { b.append_value(v); true }
                None => { b.append_null(); false }
            },
            Self::Time32Ms(b) => match parse_time32_ms(t) {
                Some(v) => { b.append_value(v); true }
                None => { b.append_null(); false }
            },
            Self::Time64Ns(b) => match parse_time_ns(t) {
                Some(v) => { b.append_value(v); true }
                None => { b.append_null(); false }
            },
            Self::FixedSizeBin { builder, byte_width } => match parse_binary_text(t) {
                Some(bytes) if bytes.len() == *byte_width => builder.append_value(&bytes).is_ok(),
                _ => { builder.append_null(); false }
            },
        }
    }

    pub(crate) fn append_bytes(&mut self, bytes: &[u8]) -> bool {
        match self {
            Self::FixedSizeBin { builder, byte_width } if bytes.len() == *byte_width => {
                builder.append_value(bytes).is_ok()
            }
            _ => { self.append_null(); false }
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Decimal256 { mut builder, .. } => Arc::new(builder.finish()),
            Self::Time32Sec(mut b) => Arc::new(b.finish()),
            Self::Time32Ms(mut b) => Arc::new(b.finish()),
            Self::Time64Ns(mut b) => Arc::new(b.finish()),
            Self::FixedSizeBin { mut builder, .. } => Arc::new(builder.finish()),
        }
    }
}

/// Exact integer-only `Decimal256(precision, scale)` parser (rejects overflow and non-zero truncation).
pub(crate) fn parse_decimal256(raw: &str, precision: u8, scale: i8) -> Option<i256> {
    let s = raw.trim();
    if s.is_empty() || precision == 0 || precision > 76 || scale < 0 || scale as u8 > precision {
        return None;
    }
    let (neg, body) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if body.is_empty() {
        return None;
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((l, r)) => (l, r),
        None => (body, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let sc = scale as usize;
    if frac_part.len() > sc && frac_part[sc..].bytes().any(|b| b != b'0') {
        return None;
    }
    let ten = i256::from_i128(10);
    let mut acc = i256::ZERO;
    for b in int_part.bytes() {
        acc = acc.checked_mul(ten)?.checked_add(i256::from_i128(i128::from(b - b'0')))?;
    }
    for i in 0..sc {
        let d = frac_part.as_bytes().get(i).map_or(0, |&b| i128::from(b - b'0'));
        acc = acc.checked_mul(ten)?.checked_add(i256::from_i128(d))?;
    }
    let mut limit = i256::ONE;
    for _ in 0..precision {
        limit = limit.checked_mul(ten)?;
    }
    if acc >= limit {
        return None;
    }
    if neg { acc.checked_neg() } else { Some(acc) }
}

/// Formats an exact `Decimal256` integer with `scale` digits (handles negative values and `i256::MIN`).
pub(crate) fn format_decimal256(val: i256, scale: i8) -> String {
    let s = val.to_string();
    let (neg, digits) = match s.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", s.as_str()),
    };
    if scale == 0 {
        format!("{neg}{digits}")
    } else if scale > 0 {
        let sc = scale as usize;
        if digits.len() <= sc {
            format!("{neg}0.{}{digits}", "0".repeat(sc - digits.len()))
        } else {
            let split = digits.len() - sc;
            format!("{neg}{}.{}", &digits[..split], &digits[split..])
        }
    } else {
        format!("{neg}{digits}{}", "0".repeat((-scale) as usize))
    }
}

/// Writes an extended Arrow cell as JSON (`FixedSizeBinary` uses Base64 per BigQuery/JSON convention).
pub(crate) fn write_ext_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> bool {
    match arr.data_type() {
        DataType::Decimal256(_, s) => write_json_escaped_str(out, &format_decimal256(arr.as_any().downcast_ref::<Decimal256Array>().unwrap().value(row), *s)),
        DataType::Time32(TimeUnit::Second) => write_json_escaped_str(out, &format_time_s(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row))),
        DataType::Time32(TimeUnit::Millisecond) => write_json_escaped_str(out, &format_time_ms(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row))),
        DataType::Time64(TimeUnit::Nanosecond) => write_json_escaped_str(out, &format_time_ns(arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row))),
        DataType::FixedSizeBinary(_) => write_json_escaped_str(out, &base64_encode(arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))),
        _ => return false,
    }
    true
}

/// Writes an extended Arrow cell as plain UTF-8 text (`FixedSizeBinary` uses `0x` lowercase hex).
pub(crate) fn write_ext_cell_text(out: &mut String, arr: &dyn Array, row: usize) -> bool {
    match arr.data_type() {
        DataType::Decimal256(_, s) => out.push_str(&format_decimal256(arr.as_any().downcast_ref::<Decimal256Array>().unwrap().value(row), *s)),
        DataType::Time32(TimeUnit::Second) => out.push_str(&format_time_s(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row))),
        DataType::Time32(TimeUnit::Millisecond) => out.push_str(&format_time_ms(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row))),
        DataType::Time64(TimeUnit::Nanosecond) => out.push_str(&format_time_ns(arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row))),
        DataType::FixedSizeBinary(_) => out.push_str(&format_binary_hex(arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))),
        _ => return false,
    }
    true
}
