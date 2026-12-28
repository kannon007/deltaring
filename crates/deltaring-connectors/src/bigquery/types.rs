//! Apache Arrow `<->` Google BigQuery Type Mapping & 1-Bit DLQ Row Decoding (`bigquery::types`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{extract_logical_type, with_logical_type, ConnectorError, LogicalType};
use deltaring_core::{DeltaBatch, DlqErrorCode};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::auth_crypto::base64_decode;
use crate::auth_jwt::sanitize_http_error_snippet;
use crate::bigquery::sql::is_iso_datetime;
use crate::formats::columnar::{ColumnBuilder, RowBatchBuilder};

/// Internal staging column storing DBSP Z-set operation sign (`+1` upsert/insert, `-1` delete).
pub const BQ_STAGING_OP_COLUMN: &str = "_dr_op";
/// Internal staging column storing monotonic per-epoch row order for `QUALIFY ROW_NUMBER()` dedup.
pub const BQ_STAGING_SEQ_COLUMN: &str = "_dr_seq";

fn de_opt_str_or_u64<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<Value>::deserialize(de)?.and_then(|v| match v {
        Value::String(s) => Some(s),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }))
}

/// BigQuery REST v2 `TableFieldSchema` wire descriptor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BqFieldSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, deserialize_with = "de_opt_str_or_u64", skip_serializing_if = "Option::is_none")]
    pub precision: Option<String>,
    #[serde(default, deserialize_with = "de_opt_str_or_u64", skip_serializing_if = "Option::is_none")]
    pub scale: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<BqFieldSpec>,
}

/// Canonicalizes legacy BigQuery REST `TableFieldSchema.type` aliases (`INTEGER`, `FLOAT`,
/// `BOOLEAN`) to Standard SQL type names (`INT64`, `FLOAT64`, `BOOL`) required by `QueryParameterType`.
pub(crate) fn canonicalize_bq_type(raw: &str) -> String {
    match raw.trim().to_ascii_uppercase().as_str() {
        "INTEGER" => "INT64".to_string(),
        "FLOAT" => "FLOAT64".to_string(),
        "BOOLEAN" => "BOOL".to_string(),
        other => other.to_string(),
    }
}

/// Maps an Apache Arrow [`DataType`] to the canonical BigQuery Standard SQL type name.
pub fn arrow_type_to_bq_type(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOL",
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => "INT64",
        DataType::UInt64 | DataType::Decimal256(_, _) => "BIGNUMERIC",
        DataType::Float32 | DataType::Float64 => "FLOAT64",
        DataType::Decimal128(p, s)
            if *p <= 38 && *s >= 0 && *s <= 9 && (i16::from(*p) - i16::from(*s)) <= 29 =>
        {
            "NUMERIC"
        }
        DataType::Decimal128(_, _) => "BIGNUMERIC",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Time32(_) | DataType::Time64(_) => "TIME",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        DataType::Timestamp(_, None) => "DATETIME",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => "BYTES",
        _ => "STRING",
    }
}

/// Converts an Arrow [`Field`] (respecting [`LogicalType`] metadata) to a [`BqFieldSpec`].
pub fn arrow_field_to_bq_field(field: &Field) -> BqFieldSpec {
    let field_type = match extract_logical_type(field) {
        Some(LogicalType::Json | LogicalType::Variant) => "JSON",
        Some(LogicalType::DecimalVar) => "BIGNUMERIC",
        _ => arrow_type_to_bq_type(field.data_type()),
    };
    BqFieldSpec {
        name: field.name().clone(),
        field_type: field_type.to_string(),
        mode: Some(if field.is_nullable() { "NULLABLE" } else { "REQUIRED" }.to_string()),
        precision: None,
        scale: None,
        fields: Vec::new(),
    }
}

/// Converts an Arrow [`Schema`] to BigQuery REST `schema.fields`.
pub fn arrow_schema_to_bq_fields(schema: &Schema) -> Vec<BqFieldSpec> {
    schema.fields().iter().map(|f| arrow_field_to_bq_field(f)).collect()
}

/// Translates a BigQuery [`BqFieldSpec`] into a canonical Arrow [`Field`].
pub fn bq_field_to_arrow_field(f: &BqFieldSpec) -> Field {
    let mode_upper = f.mode.as_deref().unwrap_or("NULLABLE").to_ascii_uppercase();
    let nullable = mode_upper != "REQUIRED";
    if mode_upper == "REPEATED" {
        return with_logical_type(Field::new(&f.name, DataType::Utf8View, true), LogicalType::Json);
    }
    match f.field_type.to_ascii_uppercase().as_str() {
        "INT64" | "INTEGER" => Field::new(&f.name, DataType::Int64, nullable),
        "FLOAT64" | "FLOAT" => Field::new(&f.name, DataType::Float64, nullable),
        "BOOL" | "BOOLEAN" => Field::new(&f.name, DataType::Boolean, nullable),
        "STRING" => Field::new(&f.name, DataType::Utf8View, nullable),
        "BYTES" => Field::new(&f.name, DataType::BinaryView, nullable),
        "NUMERIC" => {
            let parsed_p = f.precision.as_deref().and_then(|s| s.parse::<u8>().ok());
            let p = parsed_p.unwrap_or(38).clamp(1, 38);
            let default_s = if parsed_p.is_some() { 0 } else { 9 };
            let s = f.scale.as_deref().and_then(|s| s.parse::<i8>().ok()).unwrap_or(default_s).clamp(0, p as i8);
            Field::new(&f.name, DataType::Decimal128(p, s), nullable)
        }
        "BIGNUMERIC" => match f.precision.as_deref().and_then(|s| s.parse::<u8>().ok()).filter(|&p| p > 0 && p <= 38) {
            Some(p) => Field::new(
                &f.name,
                DataType::Decimal128(p, f.scale.as_deref().and_then(|s| s.parse::<i8>().ok()).unwrap_or(0).clamp(0, p as i8)),
                nullable,
            ),
            None => with_logical_type(Field::new(&f.name, DataType::Utf8View, nullable), LogicalType::DecimalVar),
        },
        "DATE" => Field::new(&f.name, DataType::Date32, nullable),
        "TIME" => Field::new(&f.name, DataType::Time64(TimeUnit::Microsecond), nullable),
        "TIMESTAMP" => Field::new(&f.name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), nullable),
        "DATETIME" => Field::new(&f.name, DataType::Timestamp(TimeUnit::Microsecond, None), nullable),
        "JSON" | "STRUCT" | "RECORD" => with_logical_type(Field::new(&f.name, DataType::Utf8View, nullable), LogicalType::Json),
        "GEOGRAPHY" => with_logical_type(Field::new(&f.name, DataType::Utf8View, nullable), LogicalType::Geometry),
        _ => Field::new(&f.name, DataType::Utf8View, nullable),
    }
}

/// Translates BigQuery REST `schema.fields` into a canonical Arrow [`SchemaRef`].
pub fn bq_schema_to_arrow_schema(fields: &[BqFieldSpec]) -> SchemaRef {
    Arc::new(Schema::new(fields.iter().map(bq_field_to_arrow_field).collect::<Vec<_>>()))
}

/// Parses a BigQuery REST `TIMESTAMP` epoch-seconds float/scientific string (`"1.700000000123456E9"`)
/// into exact integer units without `f64` precision loss or `i32` exponent overflow.
pub fn parse_bq_timestamp(raw: &str, unit: TimeUnit) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() { return None; }
    let (neg, body) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let (mantissa, exp) = match body.find(['e', 'E']) {
        Some(idx) => (&body[..idx], body[idx + 1..].parse::<i64>().ok()?),
        None => (body, 0i64),
    };
    let (int_p, frac_p) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (int_p.is_empty() && frac_p.is_empty())
        || !int_p.bytes().all(|b| b.is_ascii_digit())
        || !frac_p.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let unit_pow: i64 = match unit {
        TimeUnit::Second => 0, TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6, TimeUnit::Nanosecond => 9,
    };
    let mut digits = String::with_capacity(int_p.len() + frac_p.len());
    digits.push_str(int_p);
    digits.push_str(frac_p);
    let frac_len = i64::try_from(frac_p.len()).ok()?;
    let shift = exp.checked_sub(frac_len)?.checked_add(unit_pow)?;
    let val_u: i128 = if shift >= 0 {
        let pow = u32::try_from(shift).ok()?;
        let base = digits.parse::<i128>().ok()?;
        if base == 0 { 0 } else { base.checked_mul(10i128.checked_pow(pow)?)? }
    } else {
        let drop_n = usize::try_from(shift.unsigned_abs()).unwrap_or(usize::MAX);
        if drop_n >= digits.len() { 0 } else { digits[..digits.len() - drop_n].parse::<i128>().ok()? }
    };
    i64::try_from(if neg { val_u.checked_neg()? } else { val_u }).ok()
}

/// Decodes BigQuery REST v2 `rows: [{"f": [{"v": ...}]}]` straight into Arrow builders with
/// per-row `1-bit dlq_mask` isolation (never fails an entire batch on a dirty cell).
pub fn decode_bq_rows_to_delta_batch(
    rows: &[Value], schema: &SchemaRef, pipeline_id: u32, epoch_id: u64,
) -> Result<DeltaBatch, ConnectorError> {
    let mut builder = RowBatchBuilder::new(schema, rows.len())?;
    let ncols = schema.fields().len();
    for row in rows {
        let Some(cells) = row.get("f").and_then(Value::as_array) else {
            builder.push_null_row(Some(DlqErrorCode::ParseError));
            continue;
        };
        let mut dirty = cells.len() != ncols;
        for col_idx in 0..ncols {
            let ok = match cells.get(col_idx).and_then(|c| c.get("v")) {
                None | Some(Value::Null) => { builder.cols[col_idx].append_null(); true }
                Some(v) => append_bq_cell(&mut builder.cols[col_idx], v),
            };
            if !ok { dirty = true; }
        }
        builder.pad_current_row(dirty);
    }
    Ok(builder.finish(pipeline_id, 0, epoch_id, 0, None, None)?.batch)
}

fn append_bq_cell(col: &mut ColumnBuilder, val: &Value) -> bool {
    match col {
        ColumnBuilder::Timestamp { unit, values, .. } => match val {
            Value::String(s) if is_iso_datetime(s) => col.append_str(s),
            Value::String(s) => match parse_bq_timestamp(s, *unit) {
                Some(v) => { values.push(Some(v)); true }
                None => { values.push(None); false }
            },
            Value::Number(n) => match parse_bq_timestamp(&n.to_string(), *unit) {
                Some(v) => { values.push(Some(v)); true }
                None => { values.push(None); false }
            },
            _ => { values.push(None); false }
        },
        // BigQuery REST v2 BYTES values are strictly Base64-encoded (never `0x` hex).
        ColumnBuilder::BinaryView(b) => match val {
            Value::String(s) => match base64_decode(s.trim()) {
                Ok(bytes) => { b.append_value(&bytes); true }
                Err(_) => { b.append_null(); false }
            },
            _ => { b.append_null(); false }
        },
        ColumnBuilder::Utf8View(_) => match val {
            Value::String(s) => col.append_str(s),
            Value::Bool(b) => col.append_bool(*b),
            Value::Number(n) => col.append_str(&n.to_string()),
            Value::Array(_) | Value::Object(_) => col.append_str(&val.to_string()),
            Value::Null => { col.append_null(); true }
        },
        _ => match val {
            Value::String(s) => col.append_str(s),
            Value::Bool(b) => col.append_bool(*b),
            Value::Number(n) => col.append_str(&n.to_string()),
            _ => { col.append_null(); false }
        },
    }
}

pub(crate) fn check_bq_job_error(job: &Value, job_id: &str, used_token: &str) -> Result<(), ConnectorError> {
    if let Some(err) = job.pointer("/status/errorResult").filter(|v| !v.is_null()) {
        let snippet = sanitize_http_error_snippet(err.to_string().as_bytes(), &[used_token]);
        return Err(ConnectorError::Protocol(format!("BigQuery job '{job_id}' failed: {snippet}")));
    }
    Ok(())
}

pub(crate) fn parse_bq_json(body: &[u8], op: &str) -> Result<Value, ConnectorError> {
    serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("BigQuery {op} invalid JSON: {e}")))
}

pub(crate) fn parse_bq_fields(val: &Value) -> Result<Vec<BqFieldSpec>, ConnectorError> {
    Ok(val
        .pointer("/schema/fields")
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .map_err(|e| ConnectorError::Protocol(format!("invalid BigQuery schema fields: {e}")))?
        .unwrap_or_default())
}

pub(crate) fn parse_bq_u64(v: Option<&Value>) -> Option<u64> {
    v.and_then(|x| x.as_u64().or_else(|| x.as_str().and_then(|s| s.parse::<u64>().ok())))
}

pub(crate) fn parse_bq_pk_columns(val: &Value) -> Vec<String> {
    val.pointer("/tableConstraints/primaryKey/columns")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect())
        .unwrap_or_default()
}

pub(crate) fn parse_has_streaming_buffer(val: &Value) -> bool {
    val.get("streamingBuffer").is_some_and(|sb| {
        sb.as_object().is_some_and(|m| {
            !m.is_empty()
                && (parse_bq_u64(m.get("estimatedRows")).is_none_or(|r| r > 0)
                    || parse_bq_u64(m.get("estimatedBytes")).is_some_and(|b| b > 0)
                    || m.get("oldestEntryTime").is_some_and(|v| !v.is_null()))
        })
    })
}
