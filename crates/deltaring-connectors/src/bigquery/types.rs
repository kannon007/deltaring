//! Apache Arrow `<->` Google BigQuery Type Mapping, Row Decoding & Parquet/NDJSON Encoding
//! (`bigquery::types`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, Int8Array, LargeBinaryArray,
    RecordBatch, UInt32Array, UInt64Array,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{extract_logical_type, with_logical_type, ConnectorError, LogicalType};
use deltaring_core::{DeltaBatch, DlqErrorCode};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::auth_crypto::base64_encode;
use crate::formats::columnar::{write_arrow_cell_json, ColumnBuilder, RowBatchBuilder};
use crate::lakehouse::files_writer::write_json_escaped_str;

/// Internal staging column storing DBSP Z-set operation sign (`+1` upsert/insert, `-1` delete).
pub const BQ_STAGING_OP_COLUMN: &str = "_dr_op";

fn de_opt_str_or_u64<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<Value>::deserialize(de)?.and_then(|v| match v {
        Value::String(s) => Some(s), Value::Number(n) => Some(n.to_string()), _ => None,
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

/// Maps an Apache Arrow [`DataType`] to the canonical BigQuery Standard SQL type name.
pub fn arrow_type_to_bq_type(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOL",
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => "INT64",
        DataType::UInt64 | DataType::Decimal256(_, _) => "BIGNUMERIC",
        DataType::Float32 | DataType::Float64 => "FLOAT64",
        DataType::Decimal128(p, s) if *p <= 38 && *s >= 0 && *s <= 9 && (i16::from(*p) - i16::from(*s)) <= 29 => "NUMERIC",
        DataType::Decimal128(_, _) => "BIGNUMERIC",
        DataType::Date32 | DataType::Date64 => "DATE",
        DataType::Time32(_) | DataType::Time64(_) => "TIME",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        DataType::Timestamp(_, None) => "DATETIME",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BYTES",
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
        name: field.name().clone(), field_type: field_type.to_string(),
        mode: Some(if field.is_nullable() { "NULLABLE" } else { "REQUIRED" }.to_string()),
        precision: None, scale: None, fields: Vec::new(),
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
            let p = f.precision.as_deref().and_then(|s| s.parse::<u8>().ok()).unwrap_or(38).clamp(1, 38);
            let s = f.scale.as_deref().and_then(|s| s.parse::<i8>().ok()).unwrap_or(9).clamp(0, p as i8);
            Field::new(&f.name, DataType::Decimal128(p, s), nullable)
        }
        "BIGNUMERIC" => match f.precision.as_deref().and_then(|s| s.parse::<u8>().ok()).filter(|&p| p > 0 && p <= 38) {
            Some(p) => Field::new(&f.name, DataType::Decimal128(p, f.scale.as_deref().and_then(|s| s.parse::<i8>().ok()).unwrap_or(0).clamp(0, p as i8)), nullable),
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
/// into exact integer units without `f64` precision loss.
pub fn parse_bq_timestamp(raw: &str, unit: TimeUnit) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() { return None; }
    let (neg, body) = match s.as_bytes()[0] { b'-' => (true, &s[1..]), b'+' => (false, &s[1..]), _ => (false, s) };
    let (mantissa, exp) = match body.find(['e', 'E']) {
        Some(idx) => (&body[..idx], body[idx + 1..].parse::<i32>().ok()?),
        None => (body, 0i32),
    };
    let (int_p, frac_p) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if (int_p.is_empty() && frac_p.is_empty())
        || !int_p.bytes().all(|b| b.is_ascii_digit())
        || !frac_p.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let unit_pow = match unit { TimeUnit::Second => 0, TimeUnit::Millisecond => 3, TimeUnit::Microsecond => 6, TimeUnit::Nanosecond => 9 };
    let mut digits = String::with_capacity(int_p.len() + frac_p.len());
    digits.push_str(int_p);
    digits.push_str(frac_p);
    let shift = exp - (frac_p.len() as i32) + unit_pow;
    let val_u: i128 = if shift >= 0 {
        digits.parse::<i128>().ok()?.checked_mul(10i128.checked_pow(shift as u32)?)?
    } else {
        let drop_n = (-shift) as usize;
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
            Value::String(s) if s.contains('-') && (s.contains('T') || s.contains('t') || s.contains(' ')) => col.append_str(s),
            Value::String(s) => match parse_bq_timestamp(s, *unit) { Some(v) => { values.push(Some(v)); true } None => { values.push(None); false } },
            Value::Number(n) => match parse_bq_timestamp(&n.to_string(), *unit) { Some(v) => { values.push(Some(v)); true } None => { values.push(None); false } },
            _ => { values.push(None); false }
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

/// Staged write operation passed into Parquet / NDJSON / `insertAll` encoders.
pub(crate) struct BqStagedBatch { pub batch: RecordBatch, pub signs: Option<Vec<i8>>, pub is_delete: bool }

struct SharedVecBuf(Arc<Mutex<Vec<u8>>>);
impl Write for SharedVecBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

/// Builds the staging schema `(target columns with non-PK nullable, _dr_op: Int8)` for `MERGE`.
pub(crate) fn build_staging_schema(target: &Schema, pk_columns: &[String]) -> SchemaRef {
    let mut fields: Vec<Field> = target.fields().iter().map(|f| {
        let is_pk = pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(f.name()));
        Field::new(f.name(), f.data_type().clone(), if is_pk { f.is_nullable() } else { true }).with_metadata(f.metadata().clone())
    }).collect();
    fields.push(Field::new(BQ_STAGING_OP_COLUMN, DataType::Int8, false));
    Arc::new(Schema::new(fields))
}

fn align_batch_for_bq(st: &BqStagedBatch, out_schema: &SchemaRef, include_op: bool) -> Result<Option<RecordBatch>, ConnectorError> {
    let nrows = st.batch.num_rows();
    if nrows == 0 { return Ok(None); }
    let keep: Option<Vec<usize>> = st.signs.as_ref().map(|s| s.iter().enumerate().filter_map(|(i, &v)| (v != 0).then_some(i)).collect());
    let active_rows = keep.as_ref().map_or(nrows, Vec::len);
    if active_rows == 0 { return Ok(None); }
    let base = match &keep {
        Some(idxs) if idxs.len() != nrows => {
            let ti = UInt32Array::from(idxs.iter().map(|&i| i as u32).collect::<Vec<_>>());
            let cols = st.batch.columns().iter().map(|c| arrow_select::take::take(c.as_ref(), &ti, None)).collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new(st.batch.schema(), cols)?
        }
        _ => st.batch.clone(),
    };
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let data_cols = if include_op { out_schema.fields().len() - 1 } else { out_schema.fields().len() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(out_schema.fields().len());
    for f in &out_schema.fields()[..data_cols] {
        match base.schema().fields().iter().position(|sf| sf.name().eq_ignore_ascii_case(f.name())) {
            Some(idx) => {
                let c = base.column(idx);
                cols.push(if c.data_type() == f.data_type() { Arc::clone(c) } else { cast_with_options(c, f.data_type(), &cast_opts)? });
            }
            None => cols.push(new_null_array(f.data_type(), active_rows)),
        }
    }
    if include_op {
        let ops: Vec<i8> = match (&st.signs, &keep) {
            (Some(s), Some(idxs)) => idxs.iter().map(|&i| s[i]).collect(),
            (Some(s), None) => s.clone(),
            (None, _) => vec![if st.is_delete { -1 } else { 1 }; active_rows],
        };
        cols.push(Arc::new(Int8Array::from(ops)));
    }
    Ok(Some(RecordBatch::try_new(Arc::clone(out_schema), cols)?))
}

/// Streams staged batches directly into a single Zstd-compressed Parquet payload (`parquet 60.2`).
pub(crate) fn encode_batches_to_parquet(
    staged: &[BqStagedBatch], out_schema: &SchemaRef, include_op: bool,
) -> Result<(Vec<u8>, u64), ConnectorError> {
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by("DeltaRing-v0.4-BigQueryParquet".to_string())
        .build();
    let opts = ArrowWriterOptions::new().with_properties(props).with_skip_arrow_metadata(true);
    let buf = Arc::new(Mutex::new(Vec::<u8>::with_capacity(16 * 1024)));
    let mut writer = ArrowWriter::try_new_with_options(SharedVecBuf(Arc::clone(&buf)), Arc::clone(out_schema), opts)
        .map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet writer init failed: {e}")))?;
    let mut total_rows = 0u64;
    for st in staged {
        if let Some(aligned) = align_batch_for_bq(st, out_schema, include_op)? {
            total_rows += aligned.num_rows() as u64;
            writer.write(&aligned).map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet write failed: {e}")))?;
        }
    }
    writer.close().map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet close failed: {e}")))?;
    let bytes = Arc::try_unwrap(buf)
        .map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()))
        .unwrap_or_else(|a| a.lock().unwrap_or_else(|e| e.into_inner()).clone());
    Ok((bytes, total_rows))
}

/// Zero-DOM streaming NDJSON encoder for `load_format: ndjson` (Base64 `BYTES`, optional `_dr_op`).
pub(crate) fn encode_batches_to_ndjson(
    staged: &[BqStagedBatch], target_schema: &Schema, include_op: bool,
) -> Result<(Vec<u8>, u64), ConnectorError> {
    let (mut out, mut total_rows) = (Vec::with_capacity(8 * 1024), 0u64);
    for st in staged {
        let col_map: Vec<Option<usize>> = target_schema.fields().iter()
            .map(|f| st.batch.schema().fields().iter().position(|sf| sf.name().eq_ignore_ascii_case(f.name()))).collect();
        for r in 0..st.batch.num_rows() {
            let sign = match &st.signs { Some(s) => s[r], None => if st.is_delete { -1 } else { 1 } };
            if sign == 0 { continue; }
            out.push(b'{');
            write_bq_row_json_fields(&mut out, &st.batch, target_schema, &col_map, r)?;
            if include_op {
                if !target_schema.fields().is_empty() { out.push(b','); }
                out.extend_from_slice(if sign < 0 { br#""_dr_op":-1"# } else { br#""_dr_op":1"# });
            }
            out.extend_from_slice(b"}\n");
            total_rows += 1;
        }
    }
    Ok((out, total_rows))
}

/// Writes `k:v,...` JSON object fields for one row directly into `out` (zero `serde_json::Value`).
pub(crate) fn write_bq_row_json_fields(
    out: &mut Vec<u8>, batch: &RecordBatch, target_schema: &Schema, col_map: &[Option<usize>], row: usize,
) -> Result<(), ConnectorError> {
    for (i, (field, src_idx)) in target_schema.fields().iter().zip(col_map).enumerate() {
        if i > 0 { out.push(b','); }
        write_json_escaped_str(out, field.name());
        out.push(b':');
        match src_idx {
            Some(idx) => write_bq_arrow_cell_json(out, batch.column(*idx).as_ref(), row)?,
            None => out.extend_from_slice(b"null"),
        }
    }
    Ok(())
}

/// Zero-DOM Arrow cell -> BigQuery JSON encoder (Base64 for `BYTES`, quoted `UInt64`, delegates rest).
pub(crate) fn write_bq_arrow_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> Result<(), ConnectorError> {
    if arr.is_null(row) { out.extend_from_slice(b"null"); return Ok(()); }
    match arr.data_type() {
        DataType::BinaryView => write_json_escaped_str(out, &base64_encode(arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::Binary => write_json_escaped_str(out, &base64_encode(arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => write_json_escaped_str(out, &base64_encode(arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        DataType::UInt64 => {
            let mut s = String::new();
            let _ = write!(&mut s, "{}", arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row));
            write_json_escaped_str(out, &s);
        }
        _ => write_arrow_cell_json(out, arr, row)?,
    }
    Ok(())
}
