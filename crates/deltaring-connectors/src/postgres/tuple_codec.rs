//! Strict PostgreSQL text/binary TupleData -> Arrow RecordBatch decoding,
//! unchanged-TOAST (`'u'`) fallback resolution, and `DlqErrorCode::ParseError` batch construction.

use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch,
    RecordBatchOptions, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder, DeltaBatch};

use deltaring_connector::dblog::DbLogConfig;
use deltaring_connector::LOGICAL_TYPE_META_KEY;
use crate::pg_wal::pg_copy_binary::{
    format_pg_binary_numeric_text, format_pg_binary_uuid_buf, parse_pg_binary_jsonb,
    parse_pg_binary_numeric,
};
use crate::pg_wal::pg_types::{
    parse_pg_bytea, parse_pg_date, parse_pg_decimal128, parse_pg_time_us, parse_pg_timestamp_us,
    parse_pg_timestamptz_us, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY,
};
use crate::pg_wal::pgoutput::{PgRelation, TupleField};
use crate::pg_wal::toast_cache::{CachedCol, CachedColRef, CachedRow};
use crate::pg_wal::tuple_text_builder::{decode_text_rows_columnar, nullable_schema_clone};
use crate::pg_wal::wire::{PgWalError, PG_EPOCH_UNIX_OFFSET_US};

/// Single-row Arrow decode outcome carrying compact varlena-only cached row and parse fault flag.
pub(crate) struct DecodedRow {
    pub batch: RecordBatch,
    pub raw_cols: CachedRow,
    pub has_parse_error: bool,
}

/// Overlays a key-only tuple (`'K'`) onto an optional cached full row, preserving cached values
/// wherever the key tuple emits `Null` or `UnchangedToast`.
pub(crate) fn overlay_key_tuple_on_cached(
    fields: &[TupleField<'_>],
    cached: Option<&CachedRow>,
) -> Vec<CachedCol> {
    let mut out = match cached {
        Some(c) if c.len() == fields.len() => (0..fields.len()).map(|i| match c.get(i) {
            Some(CachedColRef::Null) => CachedCol::Null,
            Some(CachedColRef::Text(b)) => CachedCol::Text(b.to_vec()),
            Some(CachedColRef::Binary(b)) => CachedCol::Binary(b.to_vec()),
            _ => CachedCol::Unknown,
        }).collect(),
        _ => vec![CachedCol::Null; fields.len()],
    };
    for (i, f) in fields.iter().enumerate() {
        match f {
            TupleField::Text(b) => out[i] = CachedCol::Text(b.to_vec()),
            TupleField::Binary(b) => out[i] = CachedCol::Binary(b.to_vec()),
            TupleField::Null | TupleField::UnchangedToast => {}
        }
    }
    out
}

/// Resolves `TupleField::UnchangedToast` (`'u'`) from `fallback_old` and decodes into a 1-row Arrow batch.
pub(crate) fn decode_tuple_to_row(
    schema: &SchemaRef,
    rel: &PgRelation,
    fields: &[TupleField<'_>],
    fallback_old: Option<&CachedRow>,
) -> Result<DecodedRow, PgWalError> {
    if fields.len() != rel.columns.len() || schema.fields().len() != rel.columns.len() {
        return Err(PgWalError::Protocol(format!(
            "tuple column count {} != relation '{}' column count {}",
            fields.len(), rel.name, rel.columns.len()
        )));
    }
    let fb = fallback_old.filter(|f| f.len() == fields.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    let mut out_fields: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
    let mut has_parse_error = false;
    for (i, (field, f)) in schema.fields().iter().zip(fields.iter()).enumerate() {
        let cell = match f {
            TupleField::Null => CachedColRef::Null,
            TupleField::Text(b) => CachedColRef::Text(b),
            TupleField::Binary(b) => CachedColRef::Binary(b),
            TupleField::UnchangedToast => fb
                .and_then(|r| r.get(i))
                .filter(|c| !matches!(c, CachedColRef::Unknown))
                .ok_or_else(|| PgWalError::UnresolvedToastColumn {
                    relation: rel.name.clone(),
                    column: rel.columns[i].name.clone(),
                })?,
        };
        let (arr, err) = decode_single_col(field, cell)?;
        has_parse_error |= err;
        if arr.null_count() > 0 && !field.is_nullable() {
            out_fields.push(Arc::new(Field::new(field.name(), field.data_type().clone(), true).with_metadata(field.metadata().clone())));
        } else {
            out_fields.push(Arc::clone(field));
        }
        arrays.push(arr);
    }
    let row_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let batch = RecordBatch::try_new_with_options(row_schema, arrays, &RecordBatchOptions::new().with_row_count(Some(1)))?;
    let raw_cols = CachedRow::from_tuple_varlena(fields, Some(rel), fb);
    Ok(DecodedRow { batch, raw_cols, has_parse_error })
}

/// Decodes ONLY `pk_columns` of `fields` into a 1-row Arrow batch (using 1-row NULL arrays for
/// non-PK columns) so `REPLICA IDENTITY DEFAULT` TOAST probes avoid decoding the full tuple twice.
pub(crate) fn decode_pk_only_tuple(
    schema: &SchemaRef,
    pk_columns: &[String],
    fields: &[TupleField<'_>],
) -> Result<(RecordBatch, bool), PgWalError> {
    if fields.len() != schema.fields().len() {
        return Err(PgWalError::Protocol(format!(
            "tuple column count {} != schema column count {}",
            fields.len(), schema.fields().len()
        )));
    }
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    let mut out_fields: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
    let mut has_pk_parse_err = false;
    for (field, tf) in schema.fields().iter().zip(fields.iter()) {
        if pk_columns.iter().any(|pk| pk == field.name()) {
            let raw = match tf {
                TupleField::Text(b) => CachedColRef::Text(b),
                TupleField::Binary(b) => CachedColRef::Binary(b),
                TupleField::Null | TupleField::UnchangedToast => CachedColRef::Null,
            };
            let (arr, err) = decode_single_col(field, raw)?;
            has_pk_parse_err |= err;
            if arr.null_count() > 0 && !field.is_nullable() {
                out_fields.push(Arc::new(Field::new(field.name(), field.data_type().clone(), true).with_metadata(field.metadata().clone())));
            } else {
                out_fields.push(Arc::clone(field));
            }
            arrays.push(arr);
        } else {
            out_fields.push(Arc::new(Field::new(field.name(), field.data_type().clone(), true).with_metadata(field.metadata().clone())));
            arrays.push(new_null_array(field.data_type(), 1));
        }
    }
    let row_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let batch = RecordBatch::try_new_with_options(row_schema, arrays, &RecordBatchOptions::new().with_row_count(Some(1)))?;
    Ok((batch, has_pk_parse_err))
}

/// Decodes resolved [`CachedCol`] values into a 1-row Arrow `RecordBatch`, flagging parse errors
/// instead of aborting the replication pipeline.
pub(crate) fn decode_cached_cols_to_row(
    schema: &SchemaRef,
    cols: &[CachedCol],
) -> Result<DecodedRow, PgWalError> {
    if cols.len() != schema.fields().len() {
        return Err(PgWalError::Protocol(format!(
            "cached column count {} != schema column count {}",
            cols.len(), schema.fields().len()
        )));
    }
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
    let mut out_fields: Vec<Arc<Field>> = Vec::with_capacity(cols.len());
    let mut has_parse_error = false;
    for (field, raw) in schema.fields().iter().zip(cols.iter()) {
        let (arr, err) = decode_single_col(field, raw.as_ref())?;
        has_parse_error |= err;
        if arr.null_count() > 0 && !field.is_nullable() {
            out_fields.push(Arc::new(Field::new(field.name(), field.data_type().clone(), true).with_metadata(field.metadata().clone())));
        } else {
            out_fields.push(Arc::clone(field));
        }
        arrays.push(arr);
    }
    let row_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let batch = RecordBatch::try_new_with_options(row_schema, arrays, &RecordBatchOptions::new().with_row_count(Some(1)))?;
    Ok(DecodedRow { batch, raw_cols: CachedRow::from_cached_cols(cols), has_parse_error })
}

fn decode_via<T, A: Array + 'static>(
    field_name: &str,
    raw: CachedColRef<'_>,
    make: impl Fn(Option<T>) -> Result<A, PgWalError>,
    parse_txt: impl Fn(&str) -> Option<T>,
    parse_bin: impl Fn(&[u8]) -> Option<T>,
) -> Result<(ArrayRef, bool), PgWalError> {
    match raw {
        CachedColRef::Null => Ok((Arc::new(make(None)?), false)),
        CachedColRef::Unknown => Err(PgWalError::UnresolvedToastColumn {
            relation: String::new(),
            column: field_name.to_string(),
        }),
        CachedColRef::Text(b) => match std::str::from_utf8(b).ok().and_then(parse_txt) {
            Some(v) => Ok((Arc::new(make(Some(v))?), false)),
            None => Ok((Arc::new(make(None)?), true)),
        },
        CachedColRef::Binary(b) => match parse_bin(b) {
            Some(v) => Ok((Arc::new(make(Some(v))?), false)),
            None => Ok((Arc::new(make(None)?), true)),
        },
    }
}

fn decode_single_col(field: &Field, raw: CachedColRef<'_>) -> Result<(ArrayRef, bool), PgWalError> {
    if matches!(raw, CachedColRef::Unknown) {
        return Err(PgWalError::UnresolvedToastColumn {
            relation: String::new(),
            column: field.name().clone(),
        });
    }
    match field.data_type() {
        DataType::Boolean => decode_via(
            field.name(),
            raw,
            |v| Ok(BooleanArray::from(vec![v])),
            |s| match s { "t" | "true" | "1" => Some(true), "f" | "false" | "0" => Some(false), _ => None },
            |b| (b.len() == 1).then(|| b[0] != 0),
        ),
        DataType::Int16 => decode_via(
            field.name(),
            raw,
            |v| Ok(Int16Array::from(vec![v])),
            |s| s.parse::<i16>().ok(),
            |b| b.try_into().ok().map(i16::from_be_bytes),
        ),
        DataType::Int32 => decode_via(
            field.name(),
            raw,
            |v| Ok(Int32Array::from(vec![v])),
            |s| s.parse::<i32>().ok(),
            |b| b.try_into().ok().map(i32::from_be_bytes),
        ),
        DataType::Int64 => {
            let is_oid = field.metadata().get(PG_OID_META_KEY).is_some_and(|v| v == "26");
            decode_via(
                field.name(),
                raw,
                |v| Ok(Int64Array::from(vec![v])),
                |s| s.parse::<i64>().ok(),
                |b| {
                    if is_oid {
                        b.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a)))
                    } else {
                        b.try_into().ok().map(i64::from_be_bytes)
                    }
                },
            )
        }
        DataType::Float32 => decode_via(
            field.name(),
            raw,
            |v| Ok(Float32Array::from(vec![v])),
            |s| s.parse::<f32>().ok().filter(|v| v.is_finite()),
            |b| b.try_into().ok().map(f32::from_be_bytes).filter(|v| v.is_finite()),
        ),
        DataType::Float64 => decode_via(
            field.name(),
            raw,
            |v| Ok(Float64Array::from(vec![v])),
            |s| s.parse::<f64>().ok().filter(|v| v.is_finite()),
            |b| b.try_into().ok().map(f64::from_be_bytes).filter(|v| v.is_finite()),
        ),
        DataType::Decimal128(p, s) => decode_via(
            field.name(),
            raw,
            |v| Ok(Decimal128Array::from(vec![v]).with_precision_and_scale(*p, *s)?),
            |t| parse_pg_decimal128(t, *p, *s),
            |b| parse_pg_binary_numeric(b, *s, *p),
        ),
        DataType::Date32 => decode_via(
            field.name(),
            raw,
            |v| Ok(Date32Array::from(vec![v])),
            parse_pg_date,
            |b| {
                let pg_days = i32::from_be_bytes(b.try_into().ok()?);
                (pg_days != i32::MIN && pg_days != i32::MAX)
                    .then(|| pg_days.checked_add(PG_DATE_UNIX_OFFSET_DAYS))?
            },
        ),
        DataType::Time64(TimeUnit::Microsecond) => decode_via(
            field.name(),
            raw,
            |v| Ok(Time64MicrosecondArray::from(vec![v])),
            parse_pg_time_us,
            |b| {
                let us = i64::from_be_bytes(b.try_into().ok()?);
                (0..US_PER_DAY).contains(&us).then_some(us)
            },
        ),
        DataType::Timestamp(TimeUnit::Microsecond, tz) => decode_via(
            field.name(),
            raw,
            |v| Ok(TimestampMicrosecondArray::from(vec![v]).with_timezone_opt(tz.clone())),
            |t| if tz.is_some() { parse_pg_timestamptz_us(t) } else { parse_pg_timestamp_us(t) },
            |b| {
                let pg_us = i64::from_be_bytes(b.try_into().ok()?);
                (pg_us != i64::MIN && pg_us != i64::MAX)
                    .then(|| pg_us.checked_add(PG_EPOCH_UNIX_OFFSET_US))?
            },
        ),
        DataType::Utf8View => match raw {
            CachedColRef::Null => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), false)),
            CachedColRef::Unknown => unreachable!("handled above"),
            CachedColRef::Text(b) => match std::str::from_utf8(b) {
                Ok(s) => Ok((Arc::new(StringViewArray::from(vec![Some(s)])), false)),
                Err(_) => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
            },
            CachedColRef::Binary(b) => match field.metadata().get(PG_OID_META_KEY).map(String::as_str) {
                Some("2950") => match format_pg_binary_uuid_buf(b).and_then(|u| std::str::from_utf8(&u).ok().map(|s| Arc::new(StringViewArray::from(vec![Some(s)])) as ArrayRef)) {
                    Some(arr) => Ok((arr, false)),
                    None => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
                },
                Some("3802") => match parse_pg_binary_jsonb(b).and_then(|j| std::str::from_utf8(j).ok()) {
                    Some(s) => Ok((Arc::new(StringViewArray::from(vec![Some(s)])), false)),
                    None => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
                },
                Some("1700") => match format_pg_binary_numeric_text(b) {
                    Some(s) => Ok((Arc::new(StringViewArray::from(vec![Some(s.as_str())])), false)),
                    None => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
                },
                None | Some("19" | "25" | "114" | "1042" | "1043") => match std::str::from_utf8(b) {
                    Ok(s) => Ok((Arc::new(StringViewArray::from(vec![Some(s)])), false)),
                    Err(_) => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
                },
                Some(_) => Ok((Arc::new(StringViewArray::from(vec![None::<&str>])), true)),
            },
        },
        DataType::BinaryView => match raw {
            CachedColRef::Null => Ok((Arc::new(BinaryViewArray::from(vec![None::<&[u8]>])), false)),
            CachedColRef::Unknown => unreachable!("handled above"),
            CachedColRef::Binary(b) => Ok((Arc::new(BinaryViewArray::from(vec![Some(b)])), false)),
            CachedColRef::Text(b) => match parse_pg_bytea(b) {
                Some(bytes) => Ok((Arc::new(BinaryViewArray::from(vec![Some(bytes.as_slice())])), false)),
                None => Ok((Arc::new(BinaryViewArray::from(vec![None::<&[u8]>])), true)),
            },
        },
        other => Err(PgWalError::Protocol(format!("unsupported Arrow target type {other:?}"))),
    }
}

/// Decodes raw PostgreSQL text-format SQL `DataRow`s into a single [`DeltaBatch`] with
/// direct columnar Arrow builders and 1-bit `DlqErrorCode::ParseError` isolation.
#[allow(clippy::too_many_arguments)]
pub fn decode_text_rows_to_deltaring_batch(
    schema: &SchemaRef,
    rows: &[Vec<Option<Vec<u8>>>],
    pipeline_id: u32,
    table_id: u32,
    vnode_id: u16,
    epoch_id: u64,
    watermark_ts: i64,
    schema_ver: u32,
) -> Result<DeltaBatch, PgWalError> {
    decode_text_rows_columnar(
        schema, rows, pipeline_id, table_id, vnode_id, epoch_id, watermark_ts, schema_ver,
    )
}

/// Concatenates parse-fault rows into a `DeltaBatch` with every row marked dirty via
/// 1-bit `dlq_mask` (`DlqErrorCode::ParseError`).
pub(crate) fn build_parse_dlq_batch(
    table_schema: &SchemaRef,
    config: &DbLogConfig,
    logical_ts: i64,
    rows: Vec<RecordBatch>,
) -> Result<DeltaBatch, PgWalError> {
    let dlq_schema = nullable_schema_clone(table_schema);
    let mut aligned = Vec::with_capacity(rows.len());
    for b in &rows {
        let opts = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
        aligned.push(RecordBatch::try_new_with_options(Arc::clone(&dlq_schema), b.columns().to_vec(), &opts)?);
    }
    let payload = concat_batches(&dlq_schema, &aligned)?;
    let n = payload.num_rows();
    let mut dlq = LazyDlqBuilder::new(n);
    for r in 0..n {
        dlq.mark_dirty(r, DlqErrorCode::ParseError);
    }
    let (dlq_mask, dlq_entries) = dlq.finish();
    let env = FrameEnvelope::new_data(
        config.pipeline_id, config.table_id, config.vnode_id, config.epoch_id, logical_ts, config.schema_ver, n as u32,
    );
    let mut qb = DeltaBatch::try_new(env, payload, dlq_mask, None)?;
    qb.dlq_entries = dlq_entries;
    Ok(qb)
}

/// Checks whether two schemas have identical column count, names, data types, and PG wire/logical metadata (ignoring nullability).
pub(crate) fn schemas_same_columns(a: &SchemaRef, b: &SchemaRef) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields().iter().zip(b.fields().iter()).all(|(fa, fb)| {
            fa.name() == fb.name()
                && fa.data_type() == fb.data_type()
                && fa.metadata().get(PG_OID_META_KEY) == fb.metadata().get(PG_OID_META_KEY)
                && fa.metadata().get(LOGICAL_TYPE_META_KEY) == fb.metadata().get(LOGICAL_TYPE_META_KEY)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;

    fn pack_typmod(p: i32, s: i32) -> i32 { (((p & 0xFFFF) << 16) | (s & 0x7ff)) + 4 }

    #[test]
    fn decodes_all_tier1_and_oid26_binary_plus_temporal_sentinels() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("i16", 21, -1, true),
            pg_col_to_arrow_field("oid_c", 26, -1, true),
            pg_col_to_arrow_field("dec", 1700, pack_typmod(10, 2), true),
            pg_col_to_arrow_field("dt", 1082, -1, true),
            pg_col_to_arrow_field("tm", 1083, -1, true),
            pg_col_to_arrow_field("ts", 1114, -1, true),
            pg_col_to_arrow_field("tstz", 1184, -1, true),
            pg_col_to_arrow_field("f64_c", 701, -1, true),
        ]));

        let ok_row = decode_cached_cols_to_row(
            &schema,
            &[
                CachedCol::Text(b"-32000".to_vec()),
                CachedCol::Text(b"3000000000".to_vec()),
                CachedCol::Text(b"-1234.50".to_vec()),
                CachedCol::Text(b"2000-01-01".to_vec()),
                CachedCol::Text(b"23:59:59.999999".to_vec()),
                CachedCol::Text(b"1969-12-31 23:59:59.999999".to_vec()),
                CachedCol::Text(b"1970-01-01 08:00:00+08".to_vec()),
                CachedCol::Text(b"-0.0".to_vec()),
            ],
        )
        .unwrap();
        assert!(!ok_row.has_parse_error);
        assert_eq!(ok_row.batch.column(0).as_any().downcast_ref::<Int16Array>().unwrap().value(0), -32000);
        assert_eq!(ok_row.batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3_000_000_000);
        let dec = ok_row.batch.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(dec.data_type(), &DataType::Decimal128(10, 2));
        assert_eq!(dec.value(0), -123_450);
        assert_eq!(ok_row.batch.column(3).as_any().downcast_ref::<Date32Array>().unwrap().value(0), PG_DATE_UNIX_OFFSET_DAYS);
        assert_eq!(ok_row.batch.column(4).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), US_PER_DAY - 1);
        assert_eq!(ok_row.batch.column(5).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), -1);
        let tstz = ok_row.batch.column(6).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        assert_eq!(tstz.data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(tstz.value(0), 0);
        let f64_v = ok_row.batch.column(7).as_any().downcast_ref::<Float64Array>().unwrap().value(0);
        assert_eq!(f64_v.to_bits(), (-0.0_f64).to_bits());

        let bin_row = decode_cached_cols_to_row(
            &schema,
            &[
                CachedCol::Binary(42i16.to_be_bytes().to_vec()),
                CachedCol::Binary(3_000_000_000u32.to_be_bytes().to_vec()),
                CachedCol::Null,
                CachedCol::Binary(0i32.to_be_bytes().to_vec()),
                CachedCol::Binary(1_000_000i64.to_be_bytes().to_vec()),
                CachedCol::Binary(0i64.to_be_bytes().to_vec()),
                CachedCol::Binary(0i64.to_be_bytes().to_vec()),
                CachedCol::Binary((-0.0f64).to_be_bytes().to_vec()),
            ],
        )
        .unwrap();
        assert!(!bin_row.has_parse_error);
        assert_eq!(bin_row.batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3_000_000_000);
        assert_eq!(bin_row.batch.column(3).as_any().downcast_ref::<Date32Array>().unwrap().value(0), PG_DATE_UNIX_OFFSET_DAYS);
        assert_eq!(bin_row.batch.column(5).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), PG_EPOCH_UNIX_OFFSET_US);

        let rows = vec![
            vec![None, None, Some(b"1.00".to_vec()), Some(b"2024-01-01".to_vec()), Some(b"24:00:00".to_vec()), None, None, None],
            vec![None, None, Some(b"NaN".to_vec()), Some(b"2024-01-01".to_vec()), Some(b"12:00:00".to_vec()), None, None, None],
            vec![None, None, Some(b"1.00".to_vec()), Some(b"2024-01-01".to_vec()), Some(b"12:00:00".to_vec()), None, None, None],
        ];
        let qb = decode_text_rows_to_deltaring_batch(&schema, &rows, 1, 1, 0, 1, 100, 1).unwrap();
        assert_eq!(qb.num_rows(), 3);
        assert_eq!(qb.dlq_count(), 2);
        assert!(!qb.is_row_valid(0));
        assert!(!qb.is_row_valid(1));
        assert!(qb.is_row_valid(2));
        assert_eq!(qb.dlq_entries.len(), 2);

        let bin_inf = decode_cached_cols_to_row(
            &schema,
            &[
                CachedCol::Null, CachedCol::Null, CachedCol::Null,
                CachedCol::Binary(i32::MAX.to_be_bytes().to_vec()),
                CachedCol::Binary(US_PER_DAY.to_be_bytes().to_vec()),
                CachedCol::Binary(i64::MIN.to_be_bytes().to_vec()),
                CachedCol::Null, CachedCol::Null,
            ],
        )
        .unwrap();
        assert!(bin_inf.has_parse_error);
    }

    #[test]
    fn decodes_binary_decimal_uuid_jsonb_and_unbounded_numeric() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("dec", 1700, pack_typmod(10, 2), true),
            pg_col_to_arrow_field("u", 2950, -1, true),
            pg_col_to_arrow_field("jb", 3802, -1, true),
            pg_col_to_arrow_field("num_var", 1700, -1, true),
        ]));
        let mut num_bin = Vec::new();
        for w in [2u16, 0u16, 0x4000u16, 2u16, 1234u16, 5000u16] {
            num_bin.extend_from_slice(&w.to_be_bytes());
        }
        let uuid_bin = [0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00, 0x00];
        let mut jb_bin = vec![0x01u8];
        jb_bin.extend_from_slice(br#"{"ok":true}"#);

        let row = decode_cached_cols_to_row(
            &schema,
            &[
                CachedCol::Binary(num_bin.clone()),
                CachedCol::Binary(uuid_bin.to_vec()),
                CachedCol::Binary(jb_bin),
                CachedCol::Binary(num_bin),
            ],
        )
        .unwrap();
        assert!(!row.has_parse_error);
        assert_eq!(row.batch.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), -123_450);
        assert_eq!(row.batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(row.batch.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), r#"{"ok":true}"#);
        assert_eq!(row.batch.column(3).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "-1234.50");
    }

    #[test]
    fn schemas_same_columns_checks_pg_oid_and_logical_type_and_rejects_nonstandard_binary_utf8() {
        use crate::pg_wal::wal_columnar::{nullable_schema, ColumnarWalCols};

        let s_text = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 25, -1, true)]));
        let s_jsonb = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 3802, -1, true)]));
        let s_json = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 114, -1, true)]));
        let s_uuid = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 2950, -1, true)]));
        let s_numvar = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 1700, -1, true)]));
        let s_i8 = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 20, -1, true)]));
        let s_oid = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 26, -1, true)]));
        let s_vc32 = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 1043, 36, true)]));
        let s_vc64 = Arc::new(Schema::new(vec![pg_col_to_arrow_field("v", 1043, 68, true)]));

        assert!(!schemas_same_columns(&s_text, &s_jsonb));
        assert!(!schemas_same_columns(&s_text, &s_uuid));
        assert!(!schemas_same_columns(&s_text, &s_numvar));
        assert!(!schemas_same_columns(&s_json, &s_jsonb));
        assert!(!schemas_same_columns(&s_i8, &s_oid));
        assert!(!schemas_same_columns(&s_vc32, &s_vc64));
        assert!(schemas_same_columns(&s_jsonb, &s_jsonb));

        // Non-standard binary OIDs (INET 869, INT4[] 1007, INTERVAL 1186) whose raw bytes are all < 0x80 (valid ASCII)
        // MUST be rejected to ParseError DLQ instead of silently corrupting to control-byte strings!
        let s_nonstd = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("ip", 869, -1, true),
            pg_col_to_arrow_field("tags", 1007, -1, true),
            pg_col_to_arrow_field("dur", 1186, -1, true),
        ]));
        let inet_bin = vec![2u8, 32, 0, 4, 10, 20, 30, 40]; // 10.20.30.40 - all ASCII < 0x80!
        let int4_arr_bin = vec![0u8, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 23, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 42];
        let interval_bin = vec![0u8; 16];

        let row = decode_cached_cols_to_row(
            &s_nonstd,
            &[
                CachedCol::Binary(inet_bin.clone()),
                CachedCol::Binary(int4_arr_bin.clone()),
                CachedCol::Binary(interval_bin.clone()),
            ],
        ).unwrap();
        assert!(row.has_parse_error, "non-standard binary OIDs must trigger parse error, not UTF-8 passthrough");
        assert!(row.batch.column(0).is_null(0));
        assert!(row.batch.column(1).is_null(0));
        assert!(row.batch.column(2).is_null(0));

        let mut wal_cols = ColumnarWalCols::from_dlq_schema(nullable_schema(&s_nonstd), 1).unwrap();
        wal_cols.push_tuple(
            &[TupleField::Binary(&inet_bin), TupleField::Binary(&int4_arr_bin), TupleField::Binary(&interval_bin)],
            None,
        ).unwrap();
        let db = wal_cols.finish(1, 1, 0).unwrap();
        assert_eq!(db.dlq_count(), 1, "WalColBuf::Utf8 must isolate non-standard binary OIDs to DLQ");
        assert!(db.payload.column(0).is_null(0));
        assert!(db.payload.column(1).is_null(0));
        assert!(db.payload.column(2).is_null(0));
    }

    #[test]
    fn decode_tuple_to_row_rejects_mismatched_length_fallback_for_unchanged_toast() {
        use crate::pg_wal::pgoutput::PgColumn;

        let rel = PgRelation {
            rel_id: 42,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let schema = rel.to_arrow_schema().unwrap();
        let val_a = "A".repeat(200);
        let val_b = "B".repeat(200);
        let stale_3col = CachedRow::from_cached_cols(&[
            CachedCol::Binary(1i64.to_be_bytes().to_vec()),
            CachedCol::Binary(val_a.as_bytes().to_vec()),
            CachedCol::Binary(val_b.as_bytes().to_vec()),
        ]);

        // Mismatched 3-col fallback for a 2-col relation (after DROP COLUMN a) MUST fail instead of
        // silently resolving column `b` (index 1) from dropped column `a`!
        let err = decode_tuple_to_row(
            &schema,
            &rel,
            &[TupleField::Text(b"1"), TupleField::UnchangedToast],
            Some(&stale_3col),
        )
        .err()
        .expect("mismatched-length fallback must return UnresolvedToastColumn");
        assert!(
            matches!(err, PgWalError::UnresolvedToastColumn { ref relation, ref column } if relation == "docs" && column == "b"),
            "unexpected error: {err:?}"
        );

        // Properly remapped 2-col fallback resolves column `b` to `"B"*200` cleanly.
        let remapped_2col = CachedRow::from_cached_cols(&[
            CachedCol::Binary(1i64.to_be_bytes().to_vec()),
            CachedCol::Binary(val_b.as_bytes().to_vec()),
        ]);
        let ok = decode_tuple_to_row(
            &schema,
            &rel,
            &[TupleField::Text(b"1"), TupleField::UnchangedToast],
            Some(&remapped_2col),
        )
        .unwrap();
        assert!(!ok.has_parse_error);
        assert_eq!(ok.batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), val_b);
    }
}
