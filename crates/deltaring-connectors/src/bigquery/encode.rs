//! Google BigQuery Zstd-Parquet, Zero-DOM NDJSON & `insertAll` Streaming Encoders (`bigquery::encode`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, Decimal128Array, Int64Array,
    Int8Array, LargeBinaryArray, RecordBatch, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, ORDERED_OP_COLUMN};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

use crate::auth_crypto::base64_encode;
use crate::bigquery::types::{BQ_STAGING_OP_COLUMN, BQ_STAGING_SEQ_COLUMN};
use crate::formats::columnar::write_arrow_cell_json;
use crate::lakehouse::files_writer::write_json_escaped_str;

const STREAMING_CHUNK_MAX_ROWS: usize = 500;
const STREAMING_CHUNK_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Staged write operation passed into Parquet / NDJSON / `insertAll` encoders.
pub(crate) struct BqStagedBatch {
    pub batch: RecordBatch,
    pub signs: Option<Vec<i8>>,
    pub is_delete: bool,
}

/// Builds the staging schema `(target columns with non-PK nullable, _dr_op: Int8, _dr_seq: Int64)`.
pub(crate) fn build_staging_schema(target: &Schema, pk_columns: &[String]) -> SchemaRef {
    let mut fields: Vec<Field> = target
        .fields()
        .iter()
        .map(|f| {
            let is_pk = pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(f.name()));
            Field::new(f.name(), f.data_type().clone(), if is_pk { f.is_nullable() } else { true })
                .with_metadata(f.metadata().clone())
        })
        .collect();
    fields.push(Field::new(BQ_STAGING_OP_COLUMN, DataType::Int8, false));
    fields.push(Field::new(BQ_STAGING_SEQ_COLUMN, DataType::Int64, false));
    Arc::new(Schema::new(fields))
}

fn normalize_bq_parquet_type(dt: &DataType) -> DataType {
    match dt {
        DataType::UInt64 => DataType::Decimal128(38, 0),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
        other => other.clone(),
    }
}

fn normalize_bq_parquet_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            Field::new(f.name(), normalize_bq_parquet_type(f.data_type()), f.is_nullable())
                .with_metadata(f.metadata().clone())
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn cast_bq_parquet_column(c: &ArrayRef, dst_dt: &DataType, cast_opts: &CastOptions<'_>) -> Result<ArrayRef, ConnectorError> {
    if c.data_type() == dst_dt {
        return Ok(Arc::clone(c));
    }
    match (c.data_type(), dst_dt) {
        (DataType::UInt64, DataType::Decimal128(38, 0)) => {
            let arr = c.as_any().downcast_ref::<UInt64Array>().unwrap();
            let dec = Decimal128Array::from_iter(arr.iter().map(|opt| opt.map(i128::from)))
                .with_precision_and_scale(38, 0)?;
            Ok(Arc::new(dec))
        }
        (DataType::Timestamp(TimeUnit::Nanosecond, _), DataType::Timestamp(TimeUnit::Microsecond, tz)) => {
            let arr = c.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            let us = TimestampMicrosecondArray::from_iter(arr.iter().map(|opt| opt.map(|ns| ns.div_euclid(1_000))))
                .with_timezone_opt(tz.clone());
            Ok(Arc::new(us))
        }
        _ => Ok(cast_with_options(c, dst_dt, cast_opts)?),
    }
}

fn align_batch_for_bq(
    st: &BqStagedBatch,
    out_schema: &SchemaRef,
    include_op: bool,
    seq_counter: &mut i64,
) -> Result<Option<RecordBatch>, ConnectorError> {
    let nrows = st.batch.num_rows();
    if nrows == 0 { return Ok(None); }
    let keep: Option<Vec<usize>> = st
        .signs
        .as_ref()
        .map(|s| s.iter().enumerate().filter_map(|(i, &v)| (v != 0).then_some(i)).collect());
    let active_rows = keep.as_ref().map_or(nrows, Vec::len);
    if active_rows == 0 { return Ok(None); }
    let base = match &keep {
        Some(idxs) if idxs.len() != nrows => {
            let ti = UInt32Array::from(idxs.iter().map(|&i| i as u32).collect::<Vec<_>>());
            let cols = st
                .batch
                .columns()
                .iter()
                .map(|c| arrow_select::take::take(c.as_ref(), &ti, None))
                .collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new(st.batch.schema(), cols)?
        }
        _ => st.batch.clone(),
    };
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let data_cols = if include_op { out_schema.fields().len() - 2 } else { out_schema.fields().len() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(out_schema.fields().len());
    for f in &out_schema.fields()[..data_cols] {
        match base.schema().fields().iter().position(|sf| sf.name().eq_ignore_ascii_case(f.name())) {
            Some(idx) => cols.push(cast_bq_parquet_column(base.column(idx), f.data_type(), &cast_opts)?),
            None => cols.push(new_null_array(f.data_type(), active_rows)),
        }
    }
    if include_op {
        let ops: Vec<i8> = match (&st.signs, &keep) {
            (Some(s), Some(idxs)) => idxs.iter().map(|&i| s[i]).collect(),
            (Some(s), None) => s.clone(),
            (None, _) => vec![if st.is_delete { -1 } else { 1 }; active_rows],
        };
        let start = *seq_counter;
        let seqs: Vec<i64> = (0..active_rows).map(|i| start + i as i64).collect();
        *seq_counter = start + active_rows as i64;
        cols.push(Arc::new(Int8Array::from(ops)));
        cols.push(Arc::new(Int64Array::from(seqs)));
    }
    Ok(Some(RecordBatch::try_new(Arc::clone(out_schema), cols)?))
}

/// Streams staged batches directly into a single Zstd-compressed Parquet payload (`parquet 60.2`),
/// normalizing `UInt64 -> Decimal128(38, 0)` and `Timestamp(ns, tz) -> Timestamp(us, tz)`.
pub(crate) fn encode_batches_to_parquet(
    staged: &[BqStagedBatch], out_schema: &SchemaRef, include_op: bool,
) -> Result<(Vec<u8>, u64), ConnectorError> {
    let pq_schema = normalize_bq_parquet_schema(out_schema);
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by("DeltaRing-v0.4-BigQueryParquet".to_string())
        .build();
    let opts = ArrowWriterOptions::new().with_properties(props).with_skip_arrow_metadata(true);
    let mut buf = Vec::<u8>::with_capacity(16 * 1024);
    let mut writer = ArrowWriter::try_new_with_options(&mut buf, Arc::clone(&pq_schema), opts)
        .map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet writer init failed: {e}")))?;
    let (mut total_rows, mut seq_counter) = (0u64, 0i64);
    for st in staged {
        if let Some(aligned) = align_batch_for_bq(st, &pq_schema, include_op, &mut seq_counter)? {
            total_rows += aligned.num_rows() as u64;
            writer.write(&aligned).map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet write failed: {e}")))?;
        }
    }
    writer.close().map_err(|e| ConnectorError::Protocol(format!("BigQuery Parquet close failed: {e}")))?;
    Ok((buf, total_rows))
}

/// Zero-DOM streaming NDJSON encoder for `load_format: ndjson` (Base64 `BYTES`, optional `_dr_op`/`_dr_seq`).
pub(crate) fn encode_batches_to_ndjson(
    staged: &[BqStagedBatch], target_schema: &Schema, include_op: bool,
) -> Result<(Vec<u8>, u64), ConnectorError> {
    let (mut out, mut total_rows, mut seq_counter) = (Vec::with_capacity(8 * 1024), 0u64, 0i64);
    let mut seq_buf = String::with_capacity(32);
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
                seq_buf.clear();
                let op_v = if sign < 0 { -1 } else { 1 };
                let _ = write!(&mut seq_buf, r#""{BQ_STAGING_OP_COLUMN}":{op_v},"{BQ_STAGING_SEQ_COLUMN}":{seq_counter}"#);
                seq_counter += 1;
                out.extend_from_slice(seq_buf.as_bytes());
            }
            out.extend_from_slice(b"}\n");
            total_rows += 1;
        }
    }
    Ok((out, total_rows))
}

/// Encodes staged batches into bounded `tableData.insertAll` JSON request chunks with deterministic `insertId`.
pub(crate) fn encode_streaming_chunks(
    txn_label: &str, target_schema: &SchemaRef, staged: &[BqStagedBatch],
) -> Result<(Vec<Vec<u8>>, u64), ConnectorError> {
    let (mut chunks, mut total_rows, mut row_seq) = (Vec::new(), 0u64, 0u64);
    let (mut cur, mut cur_rows) = (Vec::new(), 0usize);
    let (mut item, mut id_buf) = (Vec::with_capacity(512), String::with_capacity(64));
    let start_chunk = |buf: &mut Vec<u8>| {
        buf.clear();
        buf.extend_from_slice(br#"{"kind":"bigquery#tableDataInsertAllRequest","skipInvalidRows":false,"ignoreUnknownValues":false,"rows":["#);
    };
    start_chunk(&mut cur);
    for st in staged {
        if st.is_delete || st.signs.as_ref().is_some_and(|sv| sv.iter().any(|&s| s < 0)) {
            return Err(ConnectorError::InvalidInput("BigQuery write_strategy=streaming_insert does not support deletes; use load_job".into()));
        }
        let col_map: Vec<Option<usize>> = target_schema.fields().iter()
            .map(|f| st.batch.schema().fields().iter().position(|sf| sf.name().eq_ignore_ascii_case(f.name()))).collect();
        for r in 0..st.batch.num_rows() {
            if st.signs.as_ref().is_some_and(|sv| sv[r] == 0) { continue; }
            item.clear(); id_buf.clear();
            let _ = write!(&mut id_buf, "{txn_label}:{row_seq}");
            row_seq += 1;
            item.extend_from_slice(br#"{"insertId":"#);
            write_json_escaped_str(&mut item, &id_buf);
            item.extend_from_slice(br#","json":{"#);
            write_bq_row_json_fields(&mut item, &st.batch, target_schema, &col_map, r)?;
            item.extend_from_slice(b"}}");
            if cur_rows > 0 && (cur_rows >= STREAMING_CHUNK_MAX_ROWS || cur.len() + item.len() + 4 > STREAMING_CHUNK_MAX_BYTES) {
                cur.extend_from_slice(b"]}"); chunks.push(std::mem::take(&mut cur)); start_chunk(&mut cur); cur_rows = 0;
            }
            if cur_rows > 0 { cur.push(b','); }
            cur.extend_from_slice(&item);
            cur_rows += 1; total_rows += 1;
        }
    }
    if cur_rows > 0 { cur.extend_from_slice(b"]}"); chunks.push(cur); }
    Ok((chunks, total_rows))
}

pub(crate) fn validate_full_column_mask(
    mask: Option<&[bool]>,
    expected_cols: usize,
    sink_name: &str,
) -> Result<(), ConnectorError> {
    if let Some(m) = mask {
        if m.len() != expected_cols {
            return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
        }
        if m.iter().any(|&c| !c) {
            return Err(ConnectorError::InvalidInput(format!(
                "{sink_name} does not support partial-column masks (supports_partial_column_update = false)"
            )));
        }
    }
    Ok(())
}

pub(crate) fn extract_ordered_signs(cb: &ChangelogBatch) -> Result<Option<(RecordBatch, Vec<i8>, u64)>, ConnectorError> {
    let (src, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 { return Ok(None); }
    let op_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let (mut signs, mut count) = (Vec::with_capacity(nrows), 0u64);
    for r in 0..nrows {
        let s = if !cb.batch.is_row_valid(r) { 0 } else if let Some(ref zw) = cb.batch.z_weights {
            if zw[r] > 0 { 1 } else if zw[r] < 0 { -1 } else { 0 }
        } else if let Some(ref rk) = cb.row_kinds {
            match rk[r] {
                k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1,
                k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1,
                _ => 0,
            }
        } else if let Some(arr) = op_arr { if arr.value(r) == 1 { -1 } else { 1 } } else { 1 };
        signs.push(s);
        if s != 0 { count += 1; }
    }
    if count == 0 { return Ok(None); }
    let base = match op_idx {
        Some(di) => src.project(&(0..src.num_columns()).filter(|&i| i != di).collect::<Vec<_>>())?,
        None => src.clone(),
    };
    Ok(Some((base, signs, count)))
}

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

fn write_bq_time_us_json(out: &mut Vec<u8>, us: i64) {
    let secs = us.div_euclid(1_000_000).rem_euclid(86_400) as u32;
    let rem_us = us.rem_euclid(1_000_000) as u32;
    let mut s = String::with_capacity(16);
    if rem_us == 0 {
        let _ = write!(&mut s, "{:02}:{:02}:{:02}", secs / 3600, (secs % 3600) / 60, secs % 60);
    } else {
        let _ = write!(&mut s, "{:02}:{:02}:{:02}.{:06}", secs / 3600, (secs % 3600) / 60, secs % 60, rem_us);
    }
    write_json_escaped_str(out, &s);
}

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
        DataType::Time32(TimeUnit::Second) => {
            write_bq_time_us_json(out, i64::from(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)) * 1_000_000);
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            write_bq_time_us_json(out, i64::from(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)) * 1_000);
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            write_bq_time_us_json(out, arr.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row));
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            write_bq_time_us_json(out, arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row).div_euclid(1_000));
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let ns = arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row);
            write_json_escaped_str(out, &crate::formats::columnar::format_timestamp_trunc_us(ns, TimeUnit::Nanosecond, tz.is_some()));
        }
        _ => write_arrow_cell_json(out, arr, row)?,
    }
    Ok(())
}
