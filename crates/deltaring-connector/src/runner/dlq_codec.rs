//! Arrow <-> JSON & Zstd Parquet Export Codecs for the Rolling DLQ Store (`B3.1–B3.2`).

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::DlqErrorCode;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::{Map, Value};

use crate::model::{ConnectorError, TableId};
use crate::runner::dlq_store::{canonical_dlq_schema, DlqRecordRow, StructuredDlqBatch};

/// Converts a single row of any Arrow [`RecordBatch`] into a canonical lossless JSON object string.
pub fn record_batch_row_to_json(batch: &RecordBatch, row: usize) -> String {
    let mut obj = Map::with_capacity(batch.num_columns());
    for (ci, field) in batch.schema().fields().iter().enumerate() {
        obj.insert(field.name().clone(), arrow_cell_to_json(batch.column(ci), row));
    }
    Value::Object(obj).to_string()
}

pub fn arrow_cell_to_json(col: &ArrayRef, row: usize) -> Value {
    if col.is_null(row) {
        return Value::Null;
    }
    match col.data_type() {
        DataType::Boolean => Value::Bool(col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row)),
        DataType::Int8 => Value::from(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row)),
        DataType::Int16 => Value::from(col.as_any().downcast_ref::<Int16Array>().unwrap().value(row)),
        DataType::Int32 => Value::from(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row)),
        DataType::Int64 => Value::from(col.as_any().downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::UInt8 => Value::from(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)),
        DataType::UInt16 => Value::from(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)),
        DataType::UInt32 => Value::from(col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)),
        DataType::UInt64 => Value::from(col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)),
        DataType::Float32 => {
            let v = f64::from(col.as_any().downcast_ref::<Float32Array>().unwrap().value(row));
            serde_json::Number::from_f64(v).map(Value::Number).unwrap_or_else(|| Value::String(v.to_string()))
        }
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            serde_json::Number::from_f64(v).map(Value::Number).unwrap_or_else(|| Value::String(v.to_string()))
        }
        DataType::Decimal128(_, scale) => {
            let v = col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            Value::String(format_decimal_i128(v, *scale))
        }
        DataType::Decimal256(_, _) => {
            let arr = col.as_any().downcast_ref::<Decimal256Array>().unwrap();
            Value::String(arr.value_as_string(row))
        }
        DataType::Utf8 => Value::String(col.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        DataType::LargeUtf8 => Value::String(col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).to_string()),
        DataType::Utf8View => Value::String(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_string()),
        DataType::Binary => Value::String(hex_prefixed(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => Value::String(hex_prefixed(col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        DataType::BinaryView => Value::String(hex_prefixed(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::FixedSizeBinary(_) => Value::String(hex_prefixed(col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))),
        DataType::Date32 => Value::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row)),
        DataType::Date64 => Value::from(col.as_any().downcast_ref::<Date64Array>().unwrap().value(row)),
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => Value::from(col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row)),
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => Value::from(col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row)),
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => Value::from(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row)),
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => Value::from(col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row)),
        DataType::Time32(arrow_schema::TimeUnit::Second) => Value::from(col.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)),
        DataType::Time32(arrow_schema::TimeUnit::Millisecond) => Value::from(col.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)),
        DataType::Time64(arrow_schema::TimeUnit::Microsecond) => Value::from(col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row)),
        DataType::Time64(arrow_schema::TimeUnit::Nanosecond) => Value::from(col.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row)),
        _ => Value::String(format!("<{:?}>", col.data_type())),
    }
}

fn format_decimal_i128(val: i128, scale: i8) -> String {
    if scale <= 0 {
        return format!("{val}{}", "0".repeat(scale.unsigned_abs() as usize));
    }
    let neg = if val < 0 { "-" } else { "" };
    let digits = val.unsigned_abs().to_string();
    let sc = scale as usize;
    if digits.len() <= sc {
        format!("{neg}0.{}{digits}", "0".repeat(sc - digits.len()))
    } else {
        let split = digits.len() - sc;
        format!("{neg}{}.{}", &digits[..split], &digits[split..])
    }
}

fn hex_prefixed(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(4 + bytes.len() * 2);
    s.push_str("hex:");
    for &b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Reconstructs a `Utf8View`/`BinaryView`-normalized `RecordBatch` from JSON object rows aligned
/// by column names to `target_schema`, ready for `align_batch_to_sink_spec` + `commit_changelog_epoch`.
pub fn json_payloads_to_replay_batch(
    json_rows: &[String],
    target_schema: &SchemaRef,
) -> Result<RecordBatch, ConnectorError> {
    let mut parsed: Vec<Map<String, Value>> = Vec::with_capacity(json_rows.len());
    for (idx, line) in json_rows.iter().enumerate() {
        let val: Value = serde_json::from_str(line)
            .map_err(|e| ConnectorError::InvalidInput(format!("DLQ replay JSON row {idx}: {e}")))?;
        let Value::Object(map) = val else {
            return Err(ConnectorError::InvalidInput(format!("DLQ replay row {idx} must be a JSON object")));
        };
        parsed.push(map);
    }
    let mut out_fields = Vec::with_capacity(target_schema.fields().len());
    let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for f in target_schema.fields() {
        let is_bin = matches!(
            f.data_type(),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)
        );
        if is_bin {
            let mut vals: Vec<Option<Vec<u8>>> = Vec::with_capacity(parsed.len());
            for row in &parsed {
                let cell = lookup_case_insensitive(row, f.name());
                vals.push(match cell {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(decode_hex_or_raw(s)?),
                    Some(other) => Some(other.to_string().into_bytes()),
                });
            }
            out_fields.push(Field::new(f.name(), DataType::BinaryView, true));
            out_cols.push(Arc::new(BinaryViewArray::from_iter(vals.iter().map(|v| v.as_deref()))));
        } else {
            let mut vals: Vec<Option<String>> = Vec::with_capacity(parsed.len());
            for row in &parsed {
                let cell = lookup_case_insensitive(row, f.name());
                vals.push(match cell {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(Value::Bool(b)) => Some(b.to_string()),
                    Some(Value::Number(n)) => Some(n.to_string()),
                    Some(other) => Some(other.to_string()),
                });
            }
            out_fields.push(Field::new(f.name(), DataType::Utf8View, true));
            out_cols.push(Arc::new(StringViewArray::from(vals)));
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols)?)
}

pub(crate) fn lookup_case_insensitive<'a>(map: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    map.get(name)
        .or_else(|| map.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
}

pub(crate) fn decode_hex_or_raw(s: &str) -> Result<Vec<u8>, ConnectorError> {
    if let Some(hex) = s.strip_prefix("hex:") {
        if !hex.len().is_multiple_of(2) {
            return Err(ConnectorError::InvalidInput("odd-length hex binary in DLQ replay".into()));
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        for chunk in hex.as_bytes().as_chunks::<2>().0 {
            let hs = std::str::from_utf8(chunk).map_err(|_| ConnectorError::InvalidInput("invalid hex".into()))?;
            let b = u8::from_str_radix(hs, 16).map_err(|_| ConnectorError::InvalidInput("invalid hex byte".into()))?;
            out.push(b);
        }
        Ok(out)
    } else {
        Ok(s.as_bytes().to_vec())
    }
}

/// Exports decoded [`DlqRecordRow`] rows into a single Zstd-compressed canonical DLQ Parquet file.
pub fn export_dlq_records_to_parquet(records: &[DlqRecordRow], out_path: &Path) -> Result<(), ConnectorError> {
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let schema = canonical_dlq_schema();
    let pids: Vec<u32> = records.iter().map(|r| r.pipeline_id).collect();
    let tables: Vec<&str> = records.iter().map(|r| r.table_name.as_str()).collect();
    let ords: Vec<u32> = records.iter().map(|r| r.table_ord).collect();
    let epochs: Vec<u64> = records.iter().map(|r| r.epoch_id).collect();
    let cursors: Vec<Option<&str>> = records.iter().map(|r| r.source_cursor.as_deref()).collect();
    let codes: Vec<&str> = records.iter().map(|r| r.error_code.as_str()).collect();
    let cols: Vec<Option<&str>> = records.iter().map(|r| r.error_column.as_deref()).collect();
    let raws: Vec<&[u8]> = records.iter().map(|r| r.raw_payload.as_bytes()).collect();
    let tss: Vec<i64> = records.iter().map(|r| r.ts_unix_ms).collect();
    let stages: Vec<Option<&str>> = records.iter().map(|r| r.dlq_stage.as_deref()).collect();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt32Array::from(pids)),
            Arc::new(StringViewArray::from(tables)),
            Arc::new(UInt32Array::from(ords)),
            Arc::new(UInt64Array::from(epochs)),
            Arc::new(StringViewArray::from(cursors)),
            Arc::new(StringViewArray::from(codes)),
            Arc::new(StringViewArray::from(cols)),
            Arc::new(BinaryViewArray::from_iter_values(raws)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(StringViewArray::from(stages)),
        ],
    )?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap_or_default()))
        .build();
    let file = File::create(out_path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))
        .map_err(|e| ConnectorError::Protocol(format!("dlq export parquet init: {e}")))?;
    writer
        .write(&batch)
        .map_err(|e| ConnectorError::Protocol(format!("dlq export parquet write: {e}")))?;
    writer
        .close()
        .map_err(|e| ConnectorError::Protocol(format!("dlq export parquet close: {e}")))?;
    Ok(())
}

/// Converts a raw legacy DLQ [`RecordBatch`] (e.g. from ring stage) into a [`StructuredDlqBatch`].
pub fn wrap_plain_dlq_batch(
    table: &TableId,
    source_cursor: Option<String>,
    ts_unix_ms: i64,
    batch: RecordBatch,
    default_code: DlqErrorCode,
    default_col: Option<String>,
) -> StructuredDlqBatch {
    let n = batch.num_rows();
    StructuredDlqBatch {
        table_name: table.qualified_name(),
        source_cursor,
        ts_unix_ms,
        rows: batch,
        row_codes: vec![default_code; n],
        row_columns: vec![default_col; n],
        dlq_stage: None,
    }
}
