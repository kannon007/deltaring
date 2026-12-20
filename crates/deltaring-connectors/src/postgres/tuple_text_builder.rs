//! Columnar Arrow Builder Decoder for PostgreSQL Text-Format `DataRow` Batches (`tuple_text_builder`).
//!
//! Decodes all rows column-by-column directly into pre-sized Arrow column builders with zero
//! per-cell `Vec<u8>` clones, zero 1-row `RecordBatch` allocations, and zero `concat_batches`,
//! preserving identical `DlqErrorCode::ParseError` 1-bit `dlq_mask` fault isolation.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder,
    Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringViewBuilder,
    Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us,
};
use crate::pg_wal::wire::PgWalError;

pub(super) fn nullable_schema_clone(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            Arc::new(
                Field::new(f.name(), f.data_type().clone(), true)
                    .with_metadata(f.metadata().clone()),
            )
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn decode_text_column(
    field: &Field,
    col_idx: usize,
    rows: &[Vec<Option<Vec<u8>>>],
    row_dirty: &mut [bool],
) -> Result<ArrayRef, PgWalError> {
    let n = rows.len();
    match field.data_type() {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match raw {
                        b"t" | b"true" | b"1" => b.append_value(true),
                        b"f" | b"false" | b"0" => b.append_value(false),
                        _ => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int16 => {
            let mut b = Int16Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.parse::<i16>().ok()) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.parse::<i32>().ok()) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.parse::<i64>().ok()) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.parse::<f32>().ok()).filter(|v| v.is_finite()) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.parse::<f64>().ok()).filter(|v| v.is_finite()) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Decimal128(p, s) => {
            let mut b = Decimal128Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(|t| parse_pg_decimal128(t, *p, *s)) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish().with_precision_and_scale(*p, *s)?))
        }
        DataType::Date32 => {
            let mut b = Date32Builder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(parse_pg_date) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let mut b = Time64MicrosecondBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw).ok().and_then(parse_pg_time_us) {
                        Some(v) => b.append_value(v),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut b = TimestampMicrosecondBuilder::with_capacity(n);
            let with_tz = tz.is_some();
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => {
                        let parsed = std::str::from_utf8(raw).ok().and_then(|t| {
                            if with_tz { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) }
                        });
                        match parsed {
                            Some(v) => b.append_value(v),
                            None => { b.append_null(); row_dirty[r] = true; }
                        }
                    }
                }
            }
            Ok(Arc::new(b.finish().with_timezone_opt(tz.clone())))
        }
        DataType::Utf8View => {
            let mut b = StringViewBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match std::str::from_utf8(raw) {
                        Ok(s) => b.append_value(s),
                        Err(_) => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::BinaryView => {
            let mut b = BinaryViewBuilder::with_capacity(n);
            for (r, row) in rows.iter().enumerate() {
                match row[col_idx].as_deref() {
                    None => b.append_null(),
                    Some(raw) => match parse_pg_bytea(raw) {
                        Some(bytes) => b.append_value(&bytes),
                        None => { b.append_null(); row_dirty[r] = true; }
                    },
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(PgWalError::Protocol(format!("unsupported Arrow target type {other:?}"))),
    }
}

/// Columnar direct-builder decoder for PostgreSQL text-format SQL `DataRow`s.
#[allow(clippy::too_many_arguments)]
pub(crate) fn decode_text_rows_columnar(
    schema: &SchemaRef,
    rows: &[Vec<Option<Vec<u8>>>],
    pipeline_id: u32,
    table_id: u32,
    vnode_id: u16,
    epoch_id: u64,
    watermark_ts: i64,
    schema_ver: u32,
) -> Result<DeltaBatch, PgWalError> {
    let dlq_schema = nullable_schema_clone(schema);
    if rows.is_empty() {
        let env = FrameEnvelope::new_data(
            pipeline_id, table_id, vnode_id, epoch_id, watermark_ts, schema_ver, 0,
        );
        return Ok(DeltaBatch::try_new(env, RecordBatch::new_empty(dlq_schema), None, None)?);
    }
    let ncols = dlq_schema.fields().len();
    for row in rows {
        if row.len() != ncols {
            return Err(PgWalError::Protocol(format!(
                "cached column count {} != schema column count {ncols}",
                row.len()
            )));
        }
    }
    let mut row_dirty = vec![false; rows.len()];
    let mut arrays = Vec::with_capacity(ncols);
    for (col_idx, field) in dlq_schema.fields().iter().enumerate() {
        arrays.push(decode_text_column(field, col_idx, rows, &mut row_dirty)?);
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let payload = RecordBatch::try_new_with_options(dlq_schema, arrays, &opts)?;
    let mut dlq = LazyDlqBuilder::new(rows.len());
    for (idx, &dirty) in row_dirty.iter().enumerate() {
        if dirty {
            dlq.mark_dirty(idx, DlqErrorCode::ParseError);
        }
    }
    let (dlq_mask, dlq_entries) = dlq.finish();
    let env = FrameEnvelope::new_data(
        pipeline_id, table_id, vnode_id, epoch_id, watermark_ts, schema_ver, payload.num_rows() as u32,
    );
    let mut qb = DeltaBatch::try_new(env, payload, dlq_mask, None)?;
    qb.dlq_entries = dlq_entries;
    Ok(qb)
}
