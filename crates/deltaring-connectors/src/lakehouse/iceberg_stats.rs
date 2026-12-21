//! Arrow-to-Iceberg v2 physical type normalization, Parquet column metrics extraction,
//! and Apache Iceberg v2 Appendix D single-value binary serialization for column bounds.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::file::metadata::ParquetMetaData;

use crate::lakehouse::LakehouseError;

/// Per-data-file statistics embedded in Iceberg v2 `manifest_entry.data_file`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IcebergFileStats {
    pub column_sizes: BTreeMap<i32, i64>,
    pub value_counts: BTreeMap<i32, i64>,
    pub null_value_counts: BTreeMap<i32, i64>,
    pub nan_value_counts: BTreeMap<i32, i64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    pub split_offsets: Vec<i64>,
}

const ICEBERG_TIME_MAX_US_EXCL: i64 = 86_400_000_000;

/// Maps an Iceberg-normalized physical Arrow [`DataType`] to its Iceberg v2 type string.
pub(crate) fn arrow_type_to_iceberg(dt: &DataType) -> Result<String, LakehouseError> {
    match dt {
        DataType::Boolean => Ok("boolean".into()),
        DataType::Int32 => Ok("int".into()),
        DataType::Int64 => Ok("long".into()),
        DataType::Float32 => Ok("float".into()),
        DataType::Float64 => Ok("double".into()),
        DataType::Utf8View => Ok("string".into()),
        DataType::BinaryView => Ok("binary".into()),
        DataType::Date32 => Ok("date".into()),
        DataType::Time64(TimeUnit::Microsecond) => Ok("time".into()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if !tz.is_empty() => {
            Ok("timestamptz".into())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok("timestamp".into()),
        DataType::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => {
            Ok(format!("decimal({p},{s})"))
        }
        other => Err(LakehouseError::InvalidInput(format!(
            "unsupported Arrow DataType for Iceberg v2: {other:?}"
        ))),
    }
}

pub(crate) fn normalized_iceberg_datatype(dt: &DataType) -> Result<DataType, LakehouseError> {
    match dt {
        DataType::Boolean
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Time64(TimeUnit::Microsecond)
        | DataType::Utf8View
        | DataType::BinaryView => Ok(dt.clone()),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
            Ok(DataType::Int32)
        }
        DataType::UInt32 => Ok(DataType::Int64),
        DataType::UInt64 => Err(LakehouseError::InvalidInput(
            "UInt64 is unsupported in Iceberg v2 (cast explicitly to Int64 or Decimal128)".into(),
        )),
        DataType::Date64 => Ok(DataType::Date32),
        DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond) => {
            Ok(DataType::Time64(TimeUnit::Microsecond))
        }
        DataType::Time64(TimeUnit::Nanosecond) => Err(LakehouseError::InvalidInput(
            "Time64(Nanosecond) is unsupported in Iceberg v2 (requires Microsecond precision)".into(),
        )),
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond, tz) => {
            let norm_tz = match tz {
                Some(z) if !z.is_empty() => Some(Arc::from("UTC")),
                _ => None,
            };
            Ok(DataType::Timestamp(TimeUnit::Microsecond, norm_tz))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Err(LakehouseError::InvalidInput(
            "Timestamp(Nanosecond) is unsupported in Iceberg v2 (requires Microsecond precision)"
                .into(),
        )),
        DataType::Decimal128(p, s) => {
            if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p {
                Ok(DataType::Decimal128(*p, *s))
            } else {
                Err(LakehouseError::InvalidInput(format!(
                    "invalid Decimal128({p},{s}) for Iceberg v2: requires 1 <= precision <= 38 and 0 <= scale <= precision"
                )))
            }
        }
        DataType::Utf8 | DataType::LargeUtf8 => Ok(DataType::Utf8View),
        DataType::Binary | DataType::LargeBinary => Ok(DataType::BinaryView),
        other => Err(LakehouseError::InvalidInput(format!(
            "unsupported Arrow DataType for Iceberg v2: {other:?}"
        ))),
    }
}

/// Normalizes a [`Schema`] (without requiring any data rows) into strict Iceberg v2 physical
/// Arrow field types, used for empty-table auto-creation and 0-row DDL schema evolution.
pub fn normalize_schema_for_iceberg(schema: &Schema) -> Result<SchemaRef, LakehouseError> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let target_dt = normalized_iceberg_datatype(field.data_type())?;
        fields.push(Arc::new(
            Field::new(field.name(), target_dt, field.is_nullable())
                .with_metadata(field.metadata().clone()),
        ));
    }
    Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
}

/// Normalizes a [`RecordBatch`] into strict Iceberg v2 physical Arrow types using checked
/// non-lossy casts (`safe: false`), rejecting unsupported types or overflows with `InvalidInput`.
pub fn normalize_batch_for_iceberg(batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
    let schema = batch.schema();
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut new_fields = Vec::with_capacity(schema.fields().len());
    let mut new_cols = Vec::with_capacity(batch.num_columns());
    let mut changed = false;

    for (field, col) in schema.fields().iter().zip(batch.columns().iter()) {
        let target_dt = normalized_iceberg_datatype(field.data_type())?;
        let out_col = if &target_dt == field.data_type() {
            new_fields.push(Arc::clone(field));
            Arc::clone(col)
        } else {
            changed = true;
            let casted = cast_with_options(col, &target_dt, &cast_opts).map_err(|e| {
                LakehouseError::InvalidInput(format!(
                    "failed to normalize column '{}' ({:?} -> {:?}): {e}",
                    field.name(),
                    field.data_type(),
                    target_dt
                ))
            })?;
            new_fields.push(Arc::new(
                Field::new(field.name(), target_dt.clone(), field.is_nullable())
                    .with_metadata(field.metadata().clone()),
            ));
            casted
        };
        if target_dt == DataType::Time64(TimeUnit::Microsecond) {
            let a = out_col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
            for i in 0..a.len() {
                if !a.is_null(i) && !(0..ICEBERG_TIME_MAX_US_EXCL).contains(&a.value(i)) {
                    return Err(LakehouseError::InvalidInput(format!(
                        "column '{}' Time64(Microsecond) value {} out of Iceberg v2 range [0, {ICEBERG_TIME_MAX_US_EXCL})",
                        field.name(), a.value(i)
                    )));
                }
            }
        }
        new_cols.push(out_col);
    }

    if !changed {
        return Ok(batch.clone());
    }
    let out_schema = Arc::new(Schema::new_with_metadata(new_fields, schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(out_schema, new_cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(format!("normalized batch build failed: {e}")))
}

/// Iceberg v2 Appendix D minimal big-endian two's-complement binary encoding for `Decimal128`.
pub fn encode_iceberg_decimal_unscaled(val: i128) -> Vec<u8> {
    let be = val.to_be_bytes();
    let mut start = 0usize;
    while start + 1 < be.len()
        && ((be[start] == 0x00 && (be[start + 1] & 0x80) == 0)
            || (be[start] == 0xFF && (be[start + 1] & 0x80) != 0))
    {
        start += 1;
    }
    be[start..].to_vec()
}

type ColumnBounds = (Option<i64>, Option<Vec<u8>>, Option<Vec<u8>>);

fn update_ord<T: Copy + Ord>(min_v: &mut Option<T>, max_v: &mut Option<T>, v: T) {
    *min_v = Some(min_v.map_or(v, |cur| cur.min(v)));
    *max_v = Some(max_v.map_or(v, |cur| cur.max(v)));
}

fn extract_column_bounds(
    batches: &[RecordBatch],
    col_idx: usize,
    dt: &DataType,
) -> Result<ColumnBounds, LakehouseError> {
    match dt {
        DataType::Boolean => {
            let (mut lo, mut hi) = (None::<bool>, None::<bool>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<BooleanArray>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(|v| vec![u8::from(v)]), hi.map(|v| vec![u8::from(v)])))
        }
        DataType::Int32 => {
            let (mut lo, mut hi) = (None::<i32>, None::<i32>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Int32Array>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Date32 => {
            let (mut lo, mut hi) = (None::<i32>, None::<i32>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Date32Array>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Int64 => {
            let (mut lo, mut hi) = (None::<i64>, None::<i64>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let (mut lo, mut hi) = (None::<i64>, None::<i64>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) {
                        let v = a.value(i);
                        if !(0..ICEBERG_TIME_MAX_US_EXCL).contains(&v) {
                            return Err(LakehouseError::InvalidInput(format!(
                                "Time64(Microsecond) value {v} out of Iceberg v2 range [0, {ICEBERG_TIME_MAX_US_EXCL})"
                            )));
                        }
                        update_ord(&mut lo, &mut hi, v);
                    }
                }
            }
            Ok((None, lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let (mut lo, mut hi) = (None::<i64>, None::<i64>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Float32 => {
            let (mut nans, mut lo, mut hi) = (0i64, None::<f32>, None::<f32>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Float32Array>().unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) { continue; }
                    let v = a.value(i);
                    if v.is_nan() { nans += 1; continue; }
                    lo = Some(lo.map_or(v, |c| if v.total_cmp(&c) == Ordering::Less { v } else { c }));
                    hi = Some(hi.map_or(v, |c| if v.total_cmp(&c) == Ordering::Greater { v } else { c }));
                }
            }
            Ok((Some(nans), lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Float64 => {
            let (mut nans, mut lo, mut hi) = (0i64, None::<f64>, None::<f64>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Float64Array>().unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) { continue; }
                    let v = a.value(i);
                    if v.is_nan() { nans += 1; continue; }
                    lo = Some(lo.map_or(v, |c| if v.total_cmp(&c) == Ordering::Less { v } else { c }));
                    hi = Some(hi.map_or(v, |c| if v.total_cmp(&c) == Ordering::Greater { v } else { c }));
                }
            }
            Ok((Some(nans), lo.map(|v| v.to_le_bytes().to_vec()), hi.map(|v| v.to_le_bytes().to_vec())))
        }
        DataType::Decimal128(_, _) => {
            let (mut lo, mut hi) = (None::<i128>, None::<i128>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<Decimal128Array>().unwrap();
                for i in 0..a.len() {
                    if !a.is_null(i) { update_ord(&mut lo, &mut hi, a.value(i)); }
                }
            }
            Ok((None, lo.map(encode_iceberg_decimal_unscaled), hi.map(encode_iceberg_decimal_unscaled)))
        }
        DataType::Utf8View => {
            let (mut lo, mut hi) = (None::<&str>, None::<&str>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<StringViewArray>().unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) { continue; }
                    let s = a.value(i);
                    lo = Some(lo.map_or(s, |c| if s < c { s } else { c }));
                    hi = Some(hi.map_or(s, |c| if s > c { s } else { c }));
                }
            }
            Ok((None, lo.map(|s| s.as_bytes().to_vec()), hi.map(|s| s.as_bytes().to_vec())))
        }
        DataType::BinaryView => {
            let (mut lo, mut hi) = (None::<&[u8]>, None::<&[u8]>);
            for b in batches {
                let a = b.column(col_idx).as_any().downcast_ref::<BinaryViewArray>().unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) { continue; }
                    let s = a.value(i);
                    lo = Some(lo.map_or(s, |c| if s < c { s } else { c }));
                    hi = Some(hi.map_or(s, |c| if s > c { s } else { c }));
                }
            }
            Ok((None, lo.map(|s| s.to_vec()), hi.map(|s| s.to_vec())))
        }
        other => Err(LakehouseError::InvalidInput(format!(
            "cannot extract Iceberg v2 bounds for unsupported DataType: {other:?}"
        ))),
    }
}

/// Extracts Parquet `column_sizes`, `split_offsets`, and per-column Iceberg v2 counts & bounds
/// directly from aligned normalized `batches` and `ArrowWriter::close()`'s [`ParquetMetaData`].
pub fn extract_iceberg_file_stats(
    batches: &[RecordBatch],
    field_ids: &[i32],
    parquet_meta: &ParquetMetaData,
) -> Result<IcebergFileStats, LakehouseError> {
    let mut stats = IcebergFileStats::default();
    for rg in parquet_meta.row_groups() {
        let offset = rg.file_offset().or_else(|| {
            rg.columns().first().map(|c| {
                c.dictionary_page_offset()
                    .filter(|&d| d > 0 && d < c.data_page_offset())
                    .unwrap_or_else(|| c.data_page_offset())
            })
        });
        if let Some(off) = offset {
            stats.split_offsets.push(off);
        }
        for col in rg.columns() {
            let basic = col.column_descr().self_type().get_basic_info();
            if basic.has_id() {
                *stats.column_sizes.entry(basic.id()).or_insert(0) += col.compressed_size();
            }
        }
    }

    let Some(first) = batches.first() else { return Ok(stats) };
    let schema = first.schema();
    if field_ids.len() != schema.fields().len() {
        return Err(LakehouseError::InvalidInput(
            "field_ids length mismatch against aligned batch schema".into(),
        ));
    }

    let total_rows: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();
    for (col_idx, (&field_id, field)) in field_ids.iter().zip(schema.fields().iter()).enumerate() {
        let null_count: i64 = batches.iter().map(|b| b.column(col_idx).null_count() as i64).sum();
        stats.value_counts.insert(field_id, total_rows);
        stats.null_value_counts.insert(field_id, null_count);
        let (nan_opt, lo_opt, hi_opt) =
            extract_column_bounds(batches, col_idx, field.data_type())?;
        if let Some(nans) = nan_opt {
            stats.nan_value_counts.insert(field_id, nans);
        }
        if let Some(lo) = lo_opt {
            stats.lower_bounds.insert(field_id, lo);
        }
        if let Some(hi) = hi_opt {
            stats.upper_bounds.insert(field_id, hi);
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        Date64Array, Int16Array, TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array,
        UInt64Array,
    };

    use super::*;

    #[test]
    fn decimal_unscaled_minimal_big_endian_twos_complement_vectors() {
        assert_eq!(encode_iceberg_decimal_unscaled(0), vec![0x00]);
        assert_eq!(encode_iceberg_decimal_unscaled(127), vec![0x7F]);
        assert_eq!(encode_iceberg_decimal_unscaled(128), vec![0x00, 0x80]);
        assert_eq!(encode_iceberg_decimal_unscaled(-1), vec![0xFF]);
        assert_eq!(encode_iceberg_decimal_unscaled(-128), vec![0x80]);
        assert_eq!(encode_iceberg_decimal_unscaled(-129), vec![0xFF, 0x7F]);
        assert_eq!(encode_iceberg_decimal_unscaled(i128::MAX).len(), 16);
        assert_eq!(encode_iceberg_decimal_unscaled(i128::MIN).len(), 16);
    }

    #[test]
    fn type_normalization_casts_supported_and_rejects_unsupported_and_overflows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i16_c", DataType::Int16, false),
            Field::new("u32_c", DataType::UInt32, false),
            Field::new("d64_c", DataType::Date64, false),
            Field::new("ts_ms_utc", DataType::Timestamp(TimeUnit::Millisecond, Some("America/New_York".into())), false),
            Field::new("ts_empty_tz", DataType::Timestamp(TimeUnit::Microsecond, Some("".into())), false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int16Array::from(vec![-7, 42])),
                Arc::new(UInt32Array::from(vec![0, u32::MAX])),
                Arc::new(Date64Array::from(vec![0, 86_400_000])),
                Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_123, 1_700_000_001_456]).with_timezone("America/New_York")),
                Arc::new(TimestampMicrosecondArray::from(vec![100, 200]).with_timezone("")),
            ],
        )
        .expect("batch");

        let norm = normalize_batch_for_iceberg(&batch).expect("normalize");
        assert_eq!(norm.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(norm.schema().field(1).data_type(), &DataType::Int64);
        assert_eq!(norm.schema().field(2).data_type(), &DataType::Date32);
        assert_eq!(
            norm.schema().field(3).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
        );
        assert_eq!(
            norm.schema().field(4).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(arrow_type_to_iceberg(norm.schema().field(3).data_type()).unwrap(), "timestamptz");
        assert_eq!(arrow_type_to_iceberg(norm.schema().field(4).data_type()).unwrap(), "timestamp");

        let u64_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("u", DataType::UInt64, false)])),
            vec![Arc::new(UInt64Array::from(vec![1u64]))],
        )
        .unwrap();
        assert!(matches!(normalize_batch_for_iceberg(&u64_batch), Err(LakehouseError::InvalidInput(_))));

        let ns_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("t", DataType::Timestamp(TimeUnit::Nanosecond, None), false)])),
            vec![Arc::new(TimestampNanosecondArray::from(vec![1i64]))],
        )
        .unwrap();
        assert!(matches!(normalize_batch_for_iceberg(&ns_batch), Err(LakehouseError::InvalidInput(_))));

        let overflow_ts = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("t", DataType::Timestamp(TimeUnit::Millisecond, None), false)])),
            vec![Arc::new(TimestampMillisecondArray::from(vec![i64::MAX]))],
        )
        .unwrap();
        assert!(matches!(normalize_batch_for_iceberg(&overflow_ts), Err(LakehouseError::InvalidInput(_))));

        let bad_dec_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Decimal128(10, -1), true)]));
        let bad_dec = RecordBatch::new_empty(bad_dec_schema);
        assert!(matches!(normalize_batch_for_iceberg(&bad_dec), Err(LakehouseError::InvalidInput(_))));
    }
}
