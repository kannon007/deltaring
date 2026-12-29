//! Schema-Typed JSON -> Arrow `DeltaBatch` Decoder for Offline DLQ Replay (`B3.2`).
//!
//! Decodes JSON object rows directly into native Arrow columns matching the target schema
//! (preserving exact source Arrow types for `PrivacyMaskCartridge`, temporal round-trips,
//! and lossless numeric/decimal parsing) while isolating per-row parse/overflow failures into
//! `1-bit dlq_mask` (`DlqErrorCode::ParseError`) without batch-killing errors.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, RecordBatchOptions, StringArray, StringViewArray,
};
use arrow_buffer::{i256, BooleanBuffer};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{DlqEntry, DlqErrorCode, LazyDlqBuilder};
use serde_json::{Map, Value};

use crate::model::ConnectorError;
use crate::runner::coercion_num::{
    build_int_array_from_i128, int_target_bounds, max_decimal_unscaled, parse_exact_scaled_digits,
    parse_exact_scaled_i128,
};
use crate::runner::dlq_codec::{decode_hex_or_raw, lookup_case_insensitive};
use crate::runner::dlq_codec_temporal::{decode_date_or_timestamp_col, decode_time_col};

/// Decodes JSON object payloads into a native schema-typed [`RecordBatch`] alongside its
/// `1-bit dlq_mask` and [`DlqEntry`] diagnostics (`DlqErrorCode::ParseError` for any per-row
/// malformed JSON, type/format mismatch, or numeric/precision overflow).
pub fn json_payloads_to_typed_replay_batch(
    json_rows: &[String],
    target_schema: &SchemaRef,
) -> Result<(RecordBatch, Option<BooleanBuffer>, Vec<DlqEntry>), ConnectorError> {
    let n = json_rows.len();
    if n == 0 {
        return Ok((RecordBatch::new_empty(Arc::clone(target_schema)), None, Vec::new()));
    }
    let mut dlq = LazyDlqBuilder::new(n);
    let mut parsed: Vec<Option<Map<String, Value>>> = Vec::with_capacity(n);
    for (idx, line) in json_rows.iter().enumerate() {
        match serde_json::from_str::<Value>(line) {
            Ok(Value::Object(map)) => parsed.push(Some(map)),
            _ => {
                dlq.mark_dirty(idx, DlqErrorCode::ParseError);
                parsed.push(None);
            }
        }
    }

    let mut out_fields = Vec::with_capacity(target_schema.fields().len());
    let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for f in target_schema.fields() {
        let col = decode_column_typed(&parsed, f.name(), f.data_type(), &mut dlq)?;
        let nullable = f.is_nullable() || col.null_count() > 0;
        out_fields.push(
            Field::new(f.name(), col.data_type().clone(), nullable)
                .with_metadata(f.metadata().clone()),
        );
        out_cols.push(col);
    }

    let batch_schema =
        Arc::new(Schema::new_with_metadata(out_fields, target_schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(n));
    let rb = RecordBatch::try_new_with_options(batch_schema, out_cols, &opts)?;
    let (mask, entries) = dlq.finish();
    Ok((rb, mask, entries))
}

#[inline]
pub(crate) fn cell_for<'a>(row: &'a Option<Map<String, Value>>, name: &str) -> Option<&'a Value> {
    row.as_ref().and_then(|m| lookup_case_insensitive(m, name))
}

fn decode_rows_opt<T, F>(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dlq: &mut LazyDlqBuilder,
    mut parse: F,
) -> Vec<Option<T>>
where
    F: FnMut(&Value) -> Option<T>,
{
    let mut out = Vec::with_capacity(rows.len());
    for (r, row) in rows.iter().enumerate() {
        match cell_for(row, name) {
            None | Some(Value::Null) => out.push(None),
            Some(v) => match parse(v) {
                Some(parsed) => out.push(Some(parsed)),
                None => {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    out.push(None);
                }
            },
        }
    }
    out
}

pub(crate) fn parse_json_int_i128(val: &Value, min_v: i128, max_v: i128) -> Option<i128> {
    match val {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                let v = i128::from(i);
                (min_v..=max_v).contains(&v).then_some(v)
            } else if let Some(u) = n.as_u64() {
                let v = i128::from(u);
                (min_v..=max_v).contains(&v).then_some(v)
            } else {
                parse_exact_scaled_i128(&n.to_string(), 0, min_v, max_v)
            }
        }
        Value::String(s) => parse_exact_scaled_i128(s, 0, min_v, max_v),
        _ => None,
    }
}

fn decode_column_typed(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> Result<ArrayRef, ConnectorError> {
    match dt {
        DataType::Boolean => Ok(decode_bool_col(rows, name, dlq)),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Ok(decode_int_col(rows, name, dt, dlq)),
        DataType::Float32 => Ok(decode_float_col(rows, name, true, dlq)),
        DataType::Float64 => Ok(decode_float_col(rows, name, false, dlq)),
        DataType::Decimal128(p, s) => decode_decimal128_col(rows, name, *p, *s, dlq),
        DataType::Decimal256(p, s) => decode_decimal256_col(rows, name, *p, *s, dlq),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(decode_str_col(rows, name, dt)),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => decode_bin_col(rows, name, dt, dlq),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            Ok(decode_date_or_timestamp_col(rows, name, dt, dlq))
        }
        DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => {
            Ok(decode_time_col(rows, name, dt, dlq))
        }
        DataType::Null => Ok(new_null_array(&DataType::Null, rows.len())),
        other => Ok(decode_fallback_col(rows, name, other, dlq)),
    }
}

fn decode_bool_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let out = decode_rows_opt(rows, name, dlq, |v| match v {
        Value::Bool(b) => Some(*b),
        Value::Number(n) if n.as_i64() == Some(1) => Some(true),
        Value::Number(n) if n.as_i64() == Some(0) => Some(false),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" => Some(true),
            "false" | "f" | "0" | "no" | "n" => Some(false),
            _ => None,
        },
        _ => None,
    });
    Arc::new(BooleanArray::from(out))
}

fn decode_int_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let (min_v, max_v) = int_target_bounds(dt).expect("integer DataType");
    let vals = decode_rows_opt(rows, name, dlq, |v| parse_json_int_i128(v, min_v, max_v));
    build_int_array_from_i128(dt, vals)
}

fn decode_float_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    as_f32: bool,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let out = decode_rows_opt(rows, name, dlq, |v| {
        let f = match v {
            Value::Number(n) => n.as_f64()?,
            Value::String(s) => s.trim().parse::<f64>().ok()?,
            _ => return None,
        };
        (f.is_finite() && (!as_f32 || (f as f32).is_finite())).then_some(f)
    });
    if as_f32 {
        Arc::new(Float32Array::from(out.into_iter().map(|o| o.map(|v| v as f32)).collect::<Vec<_>>()))
    } else {
        Arc::new(Float64Array::from(out))
    }
}

fn decode_decimal128_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    p: u8,
    s: i8,
    dlq: &mut LazyDlqBuilder,
) -> Result<ArrayRef, ConnectorError> {
    let max_u = max_decimal_unscaled(p).min(i128::MAX as u128) as i128;
    let out = decode_rows_opt(rows, name, dlq, |v| match v {
        Value::String(st) => parse_exact_scaled_i128(st, s, -max_u, max_u),
        Value::Number(n) => parse_exact_scaled_i128(&n.to_string(), s, -max_u, max_u),
        _ => None,
    });
    Ok(Arc::new(Decimal128Array::from(out).with_precision_and_scale(p, s)?))
}

fn parse_exact_scaled_i256(raw: &str, precision: u8, target_scale: i8) -> Option<i256> {
    if precision == 0 || precision > 76 {
        return None;
    }
    let (neg, scaled_digits) = parse_exact_scaled_digits(raw, target_scale, usize::from(precision))?;
    if scaled_digits == "0" {
        return Some(i256::ZERO);
    }
    let signed = if neg { format!("-{scaled_digits}") } else { scaled_digits };
    i256::from_string(&signed)
}

fn decode_decimal256_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    p: u8,
    s: i8,
    dlq: &mut LazyDlqBuilder,
) -> Result<ArrayRef, ConnectorError> {
    let out = decode_rows_opt(rows, name, dlq, |v| match v {
        Value::String(st) => parse_exact_scaled_i256(st, p, s),
        Value::Number(n) => parse_exact_scaled_i256(&n.to_string(), p, s),
        _ => None,
    });
    Ok(Arc::new(Decimal256Array::from(out).with_precision_and_scale(p, s)?))
}

fn decode_str_col(rows: &[Option<Map<String, Value>>], name: &str, dt: &DataType) -> ArrayRef {
    let vals: Vec<Option<String>> = rows
        .iter()
        .map(|row| match cell_for(row, name) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Bool(b)) => Some(b.to_string()),
            Some(Value::Number(n)) => Some(n.to_string()),
            Some(other) => Some(other.to_string()),
        })
        .collect();
    match dt {
        DataType::Utf8 => Arc::new(StringArray::from(vals)),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(vals)),
        _ => Arc::new(StringViewArray::from(vals)),
    }
}

fn decode_bin_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> Result<ArrayRef, ConnectorError> {
    let fixed_len = match dt {
        DataType::FixedSizeBinary(len) => Some(*len),
        _ => None,
    };
    let vals = decode_rows_opt(rows, name, dlq, |v| {
        let b = match v {
            Value::String(s) => decode_hex_or_raw(s).ok()?,
            other => other.to_string().into_bytes(),
        };
        fixed_len.is_none_or(|l| b.len() == l as usize).then_some(b)
    });
    Ok(match dt {
        DataType::Binary => Arc::new(BinaryArray::from_iter(vals.iter().map(|v| v.as_deref()))),
        DataType::LargeBinary => {
            Arc::new(LargeBinaryArray::from_iter(vals.iter().map(|v| v.as_deref())))
        }
        DataType::FixedSizeBinary(len) => Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vals.iter().map(|v| v.as_deref()),
                *len,
            )?,
        ),
        _ => Arc::new(BinaryViewArray::from_iter(vals.iter().map(|v| v.as_deref()))),
    })
}

fn decode_fallback_col(
    rows: &[Option<Map<String, Value>>],
    name: &str,
    dt: &DataType,
    dlq: &mut LazyDlqBuilder,
) -> ArrayRef {
    let sv = decode_str_col(rows, name, &DataType::Utf8View);
    let opts = CastOptions { safe: true, ..Default::default() };
    match cast_with_options(sv.as_ref(), dt, &opts) {
        Ok(casted) => {
            for r in 0..sv.len() {
                if !sv.is_null(r) && casted.is_null(r) {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                }
            }
            casted
        }
        Err(_) => sv,
    }
}
