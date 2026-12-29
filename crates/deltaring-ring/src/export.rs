use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions,
};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use deltaring_core::{normalize_to_views, CoreError};

/// Unifies schemas across `batches` (promoting `nullable` flags and aligning mid-run DDL columns)
/// and concatenates them into a single `RecordBatch`, short-circuiting zero-copy when only one
/// non-empty batch is present.
pub(crate) fn unify_and_concat_batches(
    batches: &[RecordBatch],
) -> Result<(SchemaRef, RecordBatch), CoreError> {
    if let [single] = batches {
        return Ok((single.schema(), single.clone()));
    }
    let first_schema = batches[0].schema();
    if batches[1..].iter().all(|b| Arc::ptr_eq(&first_schema, &b.schema())) {
        let merged = concat_batches(&first_schema, batches)?;
        return Ok((first_schema, merged));
    }
    let unified_schema = build_unified_export_schema(batches)?;
    let mut normalized = Vec::with_capacity(batches.len());
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        if Arc::ptr_eq(&b.schema(), &unified_schema) || b.schema() == unified_schema {
            normalized.push(b.clone());
        } else {
            normalized.push(align_record_batch_to_schema(b, &unified_schema, true)?);
        }
    }
    if normalized.len() == 1 {
        let single = normalized.pop().expect("single normalized batch");
        return Ok((unified_schema, single));
    }
    let merged = concat_batches(&unified_schema, &normalized)?;
    Ok((unified_schema, merged))
}

/// Estimates compressed Parquet output buffer capacity from Arrow array memory size (`[4 KiB, 16 MiB]`).
pub(crate) fn estimate_parquet_capacity(batch: &RecordBatch) -> usize {
    (batch.get_array_memory_size() / 4).clamp(4 * 1024, 16 * 1024 * 1024)
}

/// Converts a `ParquetError` into `CoreError::Arrow(ArrowError::ExternalError(...))`.
pub(crate) fn map_parquet_err(e: parquet::errors::ParquetError) -> CoreError {
    CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e)))
}

/// Concatenates committed output batches with cross-batch `nullable` promotion and DDL column
/// alignment, writing deterministic Zstd-compressed Apache Parquet bytes.
pub(crate) fn export_batches_to_parquet(batches: &[RecordBatch]) -> Result<Vec<u8>, CoreError> {
    if batches.iter().all(|b| b.num_rows() == 0) {
        return Ok(Vec::new());
    }

    let (unified_schema, merged) = unify_and_concat_batches(batches)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by("DeltaRing-v0.1.0-Deterministic".to_string())
        .build();
    let mut buf = Vec::with_capacity(estimate_parquet_capacity(&merged));
    let mut writer = ArrowWriter::try_new(&mut buf, unified_schema, Some(props)).map_err(map_parquet_err)?;
    writer.write(&merged).map_err(map_parquet_err)?;
    writer.close().map_err(map_parquet_err)?;
    Ok(buf)
}

/// Reads all [`RecordBatch`]es from Parquet bytes and normalizes string/binary columns to views.
pub(crate) fn import_batches_from_parquet(bytes: &[u8]) -> Result<Vec<RecordBatch>, CoreError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|e| CoreError::StateStore(format!("invalid epoch parquet: {e}")))?
        .build()
        .map_err(|e| CoreError::StateStore(format!("build epoch parquet reader failed: {e}")))?;
    let mut out = Vec::new();
    for batch_res in reader {
        let batch = normalize_to_views(batch_res?)?;
        if batch.num_rows() > 0 {
            out.push(batch);
        }
    }
    Ok(out)
}

/// Serializes an Arrow [`SchemaRef`] as a deterministic 0-row Parquet payload.
pub(crate) fn export_schema_to_parquet(schema: &SchemaRef) -> Result<Vec<u8>, CoreError> {
    let empty = RecordBatch::new_empty(Arc::clone(schema));
    let props = WriterProperties::builder()
        .set_created_by("DeltaRing-v0.1.0-Schema".to_string())
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(schema), Some(props)).map_err(map_parquet_err)?;
    writer.write(&empty).map_err(map_parquet_err)?;
    writer.close().map_err(map_parquet_err)?;
    Ok(buf)
}

/// Restores an Arrow [`SchemaRef`] from a 0-row Parquet payload and normalizes to views.
pub(crate) fn import_schema_from_parquet(bytes: &[u8]) -> Result<SchemaRef, CoreError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .map_err(|e| CoreError::StateStore(format!("invalid schema parquet: {e}")))?;
    let raw = Arc::clone(builder.schema());
    Ok(normalize_to_views(RecordBatch::new_empty(raw))?.schema())
}

fn build_unified_export_schema(batches: &[RecordBatch]) -> Result<SchemaRef, CoreError> {
    let first_schema = batches[0].schema();
    if batches[1..].iter().all(|b| Arc::ptr_eq(&first_schema, &b.schema())) {
        return Ok(first_schema);
    }
    let last_schema = batches.last().expect("non-empty").schema();
    let mut fields: Vec<Arc<Field>> = last_schema.fields().iter().cloned().collect();

    for b in batches {
        for f in b.schema().fields() {
            if let Some(pos) = fields.iter().position(|existing| existing.name() == f.name()) {
                if fields[pos].data_type() != f.data_type() {
                    return Err(CoreError::SchemaConflict {
                        reason: format!(
                            "incompatible types for column '{}': {:?} vs {:?}",
                            f.name(),
                            fields[pos].data_type(),
                            f.data_type()
                        ),
                    });
                }
                if f.is_nullable() && !fields[pos].is_nullable() {
                    fields[pos] = Arc::new(
                        Field::new(f.name(), f.data_type().clone(), true)
                            .with_metadata(fields[pos].metadata().clone()),
                    );
                }
            } else {
                fields.push(Arc::new(
                    Field::new(f.name(), f.data_type().clone(), true)
                        .with_metadata(f.metadata().clone()),
                ));
            }
        }
    }

    for field in &mut fields {
        if !field.is_nullable()
            && batches
                .iter()
                .any(|b| b.schema().index_of(field.name()).is_err())
        {
            *field = Arc::new(
                Field::new(field.name(), field.data_type().clone(), true)
                    .with_metadata(field.metadata().clone()),
            );
        }
    }

    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        last_schema.metadata().clone(),
    )))
}

pub(crate) fn align_record_batch_to_schema(
    batch: &RecordBatch,
    target: &SchemaRef,
    allow_missing_non_null: bool,
) -> Result<RecordBatch, CoreError> {
    let rows = batch.num_rows();
    let src_schema = batch.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        if let Ok(idx) = src_schema.index_of(field.name()) {
            cols.push(Arc::clone(batch.column(idx)));
        } else if allow_missing_non_null || field.is_nullable() {
            cols.push(new_null_array(field.data_type(), rows));
        } else {
            return Err(CoreError::ColumnNotFound(field.name().clone()));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(target),
        cols,
        &opts,
    )?)
}

/// Safe magnitude bound (`|v * 1e6| <= 9e18 < i64::MAX`) where `f64 as i64` (`cvttsd2si`)
/// is 100% bit-identical to `f64 as i128` without invoking software `__fixdfti`.
const SAFE_F64_I64_LIMIT: f64 = 9.0e12;

#[inline(always)]
fn scale_f64_to_i128(v: f64) -> i128 {
    let scaled = (v * 1_000_000.0).round();
    if v.abs() <= SAFE_F64_I64_LIMIT {
        i128::from(scaled as i64)
    } else {
        scaled as i128
    }
}

/// Accumulates fixed-point (`1e6`) DBSP weight-signed numeric checksum into `checksum`.
pub(crate) fn accumulate_numeric_checksum(
    checksum: &mut i128,
    col_name: Option<&str>,
    valid_out: &RecordBatch,
    valid_weights: Option<&[i32]>,
) {
    let Some(col_name) = col_name else {
        return;
    };
    if valid_out.num_rows() == 0 {
        return;
    }
    let Ok(col_idx) = valid_out.schema().index_of(col_name) else {
        return;
    };
    let col = valid_out.column(col_idx);
    let mut acc = *checksum;
    #[inline(always)]
    fn conv_f64(v: f64) -> Option<i128> {
        v.is_finite().then(|| scale_f64_to_i128(v))
    }
    #[inline(always)]
    fn conv_i64(v: i64) -> Option<i128> {
        Some(i128::from(v).wrapping_mul(1_000_000))
    }
    macro_rules! accum_numeric {
        ($arr:expr, $conv:ident) => {{
            let vals = $arr.values().as_ref();
            if $arr.null_count() == 0 {
                match valid_weights {
                    None => {
                        for &v in vals {
                            if let Some(s) = $conv(v) { acc = acc.wrapping_add(s); }
                        }
                    }
                    Some(ws) => {
                        for (&v, &w) in vals.iter().zip(ws) {
                            if let Some(s) = $conv(v) { acc = acc.wrapping_add(s.wrapping_mul(i128::from(w))); }
                        }
                    }
                }
            } else {
                for (i, &v) in vals.iter().enumerate() {
                    if !$arr.is_null(i) {
                        if let Some(s) = $conv(v) {
                            let w = valid_weights.map_or(1i128, |ws| i128::from(ws[i]));
                            acc = acc.wrapping_add(s.wrapping_mul(w));
                        }
                    }
                }
            }
        }};
    }
    if let Some(f_arr) = col.as_any().downcast_ref::<Float64Array>() {
        accum_numeric!(f_arr, conv_f64);
    } else if let Some(i_arr) = col.as_any().downcast_ref::<Int64Array>() {
        accum_numeric!(i_arr, conv_i64);
    }
    *checksum = acc;
}
