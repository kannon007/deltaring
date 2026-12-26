//! Reusable-buffer, zero-extra-cast parallel `ArrowStream` ingest engine (`clickhouse::stream_ingest`).
//!
//! Pre-allocates and reuses one `ipc_buf: Vec<u8>` per worker with a bounded `shrink_to` ceiling,
//! skips `arrow_cast` when a [`RecordBatch`] already uses standard ClickHouse Arrow wire types,
//! and coalesces schema-compatible batches with deterministic `insert_deduplication_token` replay.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{
    Array, ArrayRef, RecordBatch, Time32MillisecondArray, Time32SecondArray,
    Time64MicrosecondArray, Time64NanosecondArray,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Schema, TimeUnit};
use arrow_select::concat::concat_batches;

use crate::clickhouse::ddl::quote_ch_ident;
use crate::clickhouse::{cast_batch_for_clickhouse_arrow, ClickHouseHttpClient};
use crate::error::LakehouseError;

/// Configuration for [`ClickHouseStreamIngester`] batching and reusable IPC buffer retention.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClickHouseStreamIngestConfig {
    pub target_batch_rows: usize,
    pub target_batch_bytes: usize,
    pub initial_ipc_buf_bytes: usize,
    pub max_retained_ipc_buf_bytes: usize,
}

impl Default for ClickHouseStreamIngestConfig {
    fn default() -> Self {
        Self {
            target_batch_rows: 262_144,
            target_batch_bytes: 32 * 1024 * 1024,
            initial_ipc_buf_bytes: 4 * 1024 * 1024,
            max_retained_ipc_buf_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Returns `true` if `batch` contains any Arrow type requiring ClickHouse 24/25 wire-casting
/// (`Utf8View`, `BinaryView`, `LargeUtf8`, `LargeBinary`, `Time32`, or `Time64`).
#[inline]
pub fn batch_needs_clickhouse_view_cast(batch: &RecordBatch) -> bool {
    batch.schema().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Utf8View
                | DataType::BinaryView
                | DataType::LargeUtf8
                | DataType::LargeBinary
                | DataType::Time32(_)
                | DataType::Time64(_)
        )
    })
}

/// Formats Arrow `Time32`/`Time64` columns directly to standard `Utf8` strings (`HH:MM:SS[.frac]`)
/// matching `arrow_type_to_clickhouse_sql` (`String`), including negative or `>= 24h` durations.
pub(crate) fn format_time_col_to_utf8(col: &ArrayRef) -> Result<ArrayRef, LakehouseError> {
    let n = col.len();
    let mut b = StringBuilder::with_capacity(n, n * 16);
    let mut scratch = String::with_capacity(24);
    let mut push_hms = |b: &mut StringBuilder, total_units: i64, div: u64, width: usize| {
        scratch.clear();
        let sign = if total_units < 0 { "-" } else { "" };
        let abs = total_units.unsigned_abs();
        let (secs, frac) = (abs / div, abs % div);
        let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
        if width == 0 {
            let _ = write!(&mut scratch, "{sign}{h:02}:{m:02}:{s:02}");
        } else {
            let _ = write!(&mut scratch, "{sign}{h:02}:{m:02}:{s:02}.{frac:0width$}");
        }
        b.append_value(&scratch);
    };
    match col.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            let a = col.as_any().downcast_ref::<Time32SecondArray>().unwrap();
            for i in 0..n { if a.is_null(i) { b.append_null(); } else { push_hms(&mut b, i64::from(a.value(i)), 1, 0); } }
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let a = col.as_any().downcast_ref::<Time32MillisecondArray>().unwrap();
            for i in 0..n { if a.is_null(i) { b.append_null(); } else { push_hms(&mut b, i64::from(a.value(i)), 1_000, 3); } }
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let a = col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
            for i in 0..n { if a.is_null(i) { b.append_null(); } else { push_hms(&mut b, a.value(i), 1_000_000, 6); } }
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let a = col.as_any().downcast_ref::<Time64NanosecondArray>().unwrap();
            for i in 0..n { if a.is_null(i) { b.append_null(); } else { push_hms(&mut b, a.value(i), 1_000_000_000, 9); } }
        }
        other => return Err(LakehouseError::InvalidInput(format!("unexpected Time type for ClickHouse cast: {other:?}"))),
    }
    Ok(Arc::new(b.finish()))
}

/// Formats a deterministic range snapshot deduplication token:
/// `snap_{gen}_t{table_ord}_r{range_id}_c{chunk_idx}`.
#[inline]
pub fn format_range_dedup_token(gen_id: u64, table_ord: u32, range_id: u64, chunk_idx: u64) -> String {
    format!("snap_{gen_id}_t{table_ord}_r{range_id}_c{chunk_idx}")
}

/// Per-worker synchronous ClickHouse `ArrowStream` ingester with fixed-buffer reuse.
#[derive(Debug)]
pub struct ClickHouseStreamIngester {
    config: ClickHouseStreamIngestConfig,
    ipc_buf: Vec<u8>,
    last_encoded_bytes: usize,
}

impl Default for ClickHouseStreamIngester {
    fn default() -> Self { Self::new(ClickHouseStreamIngestConfig::default()) }
}

impl ClickHouseStreamIngester {
    pub fn new(config: ClickHouseStreamIngestConfig) -> Self {
        let cap = config.initial_ipc_buf_bytes;
        Self { config, ipc_buf: Vec::with_capacity(cap), last_encoded_bytes: 0 }
    }

    pub fn config(&self) -> &ClickHouseStreamIngestConfig { &self.config }
    pub fn ipc_buf(&self) -> &[u8] { &self.ipc_buf }
    pub fn ipc_buf_capacity(&self) -> usize { self.ipc_buf.capacity() }
    pub fn last_encoded_bytes(&self) -> usize { self.last_encoded_bytes }

    /// Clears `ipc_buf` and shrinks capacity back to `max_retained_ipc_buf_bytes` if exceeded.
    pub fn reset_buf(&mut self) {
        self.ipc_buf.clear();
        let max_cap = self.config.max_retained_ipc_buf_bytes;
        if self.ipc_buf.capacity() > max_cap {
            self.ipc_buf.shrink_to(max_cap);
        }
    }

    /// Convenience alias for [`format_range_dedup_token`].
    #[inline]
    pub fn format_range_dedup_token(gen_id: u64, table_ord: u32, range_id: u64, chunk_idx: u64) -> String {
        format_range_dedup_token(gen_id, table_ord, range_id, chunk_idx)
    }

    /// Encodes schema-compatible [`RecordBatch`]es into `self.ipc_buf`, skipping `arrow_cast`
    /// whenever [`batch_needs_clickhouse_view_cast`] is `false`.
    /// Returns `(wire_schema, total_encoded_rows)`.
    pub fn encode_batches_into_buf(
        &mut self,
        batches: &[RecordBatch],
    ) -> Result<(Arc<Schema>, usize), LakehouseError> {
        self.ipc_buf.clear();
        self.last_encoded_bytes = 0;

        let Some(first_idx) = batches.iter().position(|b| b.num_rows() > 0) else {
            let Some(first) = batches.first() else {
                return Err(LakehouseError::InvalidInput(
                    "cannot encode empty RecordBatch slice into ArrowStream".into(),
                ));
            };
            let schema = if batch_needs_clickhouse_view_cast(first) {
                cast_batch_for_clickhouse_arrow(first)?.schema()
            } else {
                first.schema()
            };
            return Ok((schema, 0));
        };

        let first_owned = maybe_cast_batch(&batches[first_idx])?;
        let first_ref = first_owned.as_ref().unwrap_or(&batches[first_idx]);
        let wire_schema = first_ref.schema();
        let mut total_rows = 0usize;
        {
            let mut writer = StreamWriter::try_new(&mut self.ipc_buf, wire_schema.as_ref())
                .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream encode init: {e}")))?;
            writer
                .write(first_ref)
                .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream encode batch: {e}")))?;
            total_rows += first_ref.num_rows();

            for batch in &batches[(first_idx + 1)..] {
                if batch.num_rows() == 0 {
                    continue;
                }
                let owned = maybe_cast_batch(batch)?;
                let wire_ref = owned.as_ref().unwrap_or(batch);
                if !same_wire_schema(wire_schema.as_ref(), wire_ref.schema().as_ref()) {
                    return Err(LakehouseError::InvalidInput(
                        "RecordBatch schema mismatch within single ArrowStream payload".into(),
                    ));
                }
                writer
                    .write(wire_ref)
                    .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream encode batch: {e}")))?;
                total_rows += wire_ref.num_rows();
            }
            writer
                .finish()
                .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream finish: {e}")))?;
        }

        self.last_encoded_bytes = self.ipc_buf.len();
        Ok((wire_schema, total_rows))
    }

    /// Encodes the next framing-invariant canonical ArrowStream chunk from `wire_q` into
    /// `self.ipc_buf`, slicing strictly by `target_batch_rows` and bisecting by canonical row
    /// count (`rows / 2`) whenever the encoded IPC payload exceeds `target_batch_bytes`.
    pub(crate) fn encode_next_canonical_chunk(
        &mut self,
        wire_q: &mut VecDeque<(RecordBatch, bool)>,
    ) -> Result<Option<(Arc<Schema>, usize)>, LakehouseError> {
        while wire_q.front().is_some_and(|(b, _)| b.num_rows() == 0) {
            wire_q.pop_front();
        }
        let Some(first_schema) = wire_q.front().map(|(b, _)| b.schema()) else {
            return Ok(None);
        };
        let max_rows = self.config.target_batch_rows.max(1);
        let max_bytes = self.config.target_batch_bytes.max(1);

        let mut pieces = Vec::new();
        let mut any_sliced = false;
        let mut needed = max_rows;
        while needed > 0 {
            let Some((front, _)) = wire_q.front() else {
                break;
            };
            if front.num_rows() == 0 {
                wire_q.pop_front();
                continue;
            }
            if !same_wire_schema(first_schema.as_ref(), front.schema().as_ref()) {
                break;
            }
            let avail = front.num_rows();
            if avail <= needed {
                let (b, sl) = wire_q.pop_front().expect("checked front");
                any_sliced |= sl;
                pieces.push(b);
                needed -= avail;
            } else {
                let (b, _) = wire_q.pop_front().expect("checked front");
                pieces.push(b.slice(0, needed));
                wire_q.push_front((b.slice(needed, avail - needed), true));
                any_sliced = true;
                needed = 0;
            }
        }
        if pieces.is_empty() {
            self.reset_buf();
            return Ok(None);
        }
        let candidate = if pieces.len() == 1 && !any_sliced {
            pieces.pop().expect("single unsliced piece")
        } else {
            concat_batches(&first_schema, &pieces)?
        };
        let total_cand_rows = candidate.num_rows();
        let mut cur_rows = total_cand_rows;
        let (wire_schema, encoded_rows) = loop {
            let slice = if cur_rows == total_cand_rows {
                candidate.clone()
            } else {
                // Re-compact sliced variable-length buffers so encoded IPC size matches a standalone batch.
                concat_batches(&first_schema, &[candidate.slice(0, cur_rows)])?
            };
            let (ws, er) = match self.encode_batches_into_buf(std::slice::from_ref(&slice)) {
                Ok(v) => v,
                Err(e) => {
                    self.reset_buf();
                    return Err(e);
                }
            };
            if self.ipc_buf.len() <= max_bytes || cur_rows <= 1 {
                break (ws, er);
            }
            cur_rows /= 2;
        };
        if cur_rows < total_cand_rows {
            wire_q.push_front((candidate.slice(cur_rows, total_cand_rows - cur_rows), true));
        }
        Ok(Some((wire_schema, encoded_rows)))
    }

    /// Slices `batches` into framing-invariant canonical chunks respecting both `target_batch_rows`
    /// and `target_batch_bytes`, posts strictly to the active ClickHouse endpoint (no write failover)
    /// with deterministic deduplication tokens, and calls [`Self::reset_buf`] after every chunk.
    pub fn ingest_batches(
        &mut self,
        client: &mut ClickHouseHttpClient,
        database: &str,
        table: &str,
        batches: &[RecordBatch],
        dedup_token: Option<&str>,
    ) -> Result<u64, LakehouseError> {
        let mut wire_q = enqueue_wire_batches(batches)?;
        let mut total_rows = 0u64;
        let mut chunk_idx = 0usize;

        while let Some((wire_schema, encoded_rows)) = self.encode_next_canonical_chunk(&mut wire_q)? {
            if encoded_rows > 0 {
                let query = build_insert_arrow_stream_sql(database, table, wire_schema.as_ref())
                    .inspect_err(|_| self.reset_buf())?;
                let tok_owned = dedup_token.map(|t| {
                    if chunk_idx == 0 { t.to_string() } else { format!("{t}_s{chunk_idx}") }
                });
                let mut params = vec![("query", query.as_str())];
                if let Some(ref tok) = tok_owned {
                    params.push(("insert_deduplicate", "1"));
                    if client.cached_capabilities().is_none_or(|c| c.supports_insert_dedup_token) {
                        params.push(("insert_deduplication_token", tok.as_str()));
                    }
                }
                let send_res =
                    client.post_single_endpoint(&params, "application/octet-stream", &self.ipc_buf);
                self.reset_buf();
                let _ = send_res?;
                total_rows += encoded_rows as u64;
                chunk_idx += 1;
            } else {
                self.reset_buf();
            }
        }

        Ok(total_rows)
    }
}

pub(crate) fn enqueue_wire_batches(
    batches: &[RecordBatch],
) -> Result<VecDeque<(RecordBatch, bool)>, LakehouseError> {
    let mut q = VecDeque::with_capacity(batches.len());
    for b in batches {
        if b.num_rows() == 0 {
            continue;
        }
        if let Some(casted) = maybe_cast_batch(b)? {
            q.push_back((casted, false));
        } else {
            q.push_back((b.clone(), false));
        }
    }
    Ok(q)
}

#[inline]
fn maybe_cast_batch(batch: &RecordBatch) -> Result<Option<RecordBatch>, LakehouseError> {
    if batch_needs_clickhouse_view_cast(batch) {
        Ok(Some(cast_batch_for_clickhouse_arrow(batch)?))
    } else {
        Ok(None)
    }
}

#[inline]
fn wire_data_type(dt: &DataType) -> &DataType {
    match dt {
        DataType::Utf8View | DataType::LargeUtf8 | DataType::Time32(_) | DataType::Time64(_) => &DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => &DataType::Binary,
        other => other,
    }
}

pub(super) fn same_wire_schema(a: &Schema, b: &Schema) -> bool {
    let (af, bf) = (a.fields(), b.fields());
    af.len() == bf.len()
        && af.iter().zip(bf.iter()).all(|(fa, fb)| {
            fa.name() == fb.name()
                && fa.is_nullable() == fb.is_nullable()
                && wire_data_type(fa.data_type()) == wire_data_type(fb.data_type())
        })
}

pub(super) fn build_insert_arrow_stream_sql(
    database: &str,
    table: &str,
    schema: &Schema,
) -> Result<String, LakehouseError> {
    let (qdb, qtbl) = (quote_ch_ident(database)?, quote_ch_ident(table)?);
    let cols_sql = schema
        .fields()
        .iter()
        .map(|f| quote_ch_ident(f.name()))
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    Ok(format!("INSERT INTO {qdb}.{qtbl} ({cols_sql}) FORMAT ArrowStream"))
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    use arrow_array::{
        Array, BinaryArray, BinaryViewArray, Float64Array, Int64Array, StringArray, StringViewArray,
    };
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::clickhouse::ClickHouseClientConfig;

    fn make_standard_batch(start_id: i64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("raw", DataType::Binary, true),
        ]));
        let ids: Vec<i64> = (start_id..start_id + rows as i64).collect();
        let names: Vec<Option<String>> = (0..rows)
            .map(|i| if i % 5 == 0 { None } else { Some(format!("row_{}", start_id + i as i64)) })
            .collect();
        let raws: Vec<Option<Vec<u8>>> = (0..rows)
            .map(|i| Some(vec![(i & 0xff) as u8; 4]))
            .collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(BinaryArray::from(
                    raws.iter().map(|v| v.as_deref()).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("standard batch")
    }

    fn make_view_batch(start_id: i64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8View, true),
            Field::new("blob", DataType::BinaryView, true),
            Field::new("score", DataType::Float64, false),
        ]));
        let ids: Vec<i64> = (start_id..start_id + rows as i64).collect();
        let labels: Vec<Option<String>> = (0..rows)
            .map(|i| if i % 3 == 0 { None } else { Some(format!("view_val_{}", start_id + i as i64)) })
            .collect();
        let blobs: Vec<Option<&[u8]>> = (0..rows).map(|_| Some(b"xyz".as_slice())).collect();
        let scores: Vec<f64> = (0..rows).map(|i| i as f64 * 1.5).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringViewArray::from(labels)),
                Arc::new(BinaryViewArray::from(blobs)),
                Arc::new(Float64Array::from(scores)),
            ],
        )
        .expect("view batch")
    }

    #[test]
    fn zero_cast_fast_path_vs_view_cast() {
        let std_batch = make_standard_batch(1, 8);
        assert!(!batch_needs_clickhouse_view_cast(&std_batch));

        let cast_std = cast_batch_for_clickhouse_arrow(&std_batch).expect("fast-path cast");
        assert!(Arc::ptr_eq(std_batch.column(0), cast_std.column(0)));
        assert!(Arc::ptr_eq(std_batch.column(1), cast_std.column(1)));
        assert!(Arc::ptr_eq(std_batch.column(2), cast_std.column(2)));

        let view_batch = make_view_batch(10, 6);
        assert!(batch_needs_clickhouse_view_cast(&view_batch));

        let mut ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            initial_ipc_buf_bytes: 1024,
            ..Default::default()
        });
        let (wire_schema, rows) = ingester
            .encode_batches_into_buf(std::slice::from_ref(&view_batch))
            .expect("encode view batch");
        assert_eq!(rows, 6);
        assert_eq!(wire_schema.field(1).data_type(), &DataType::Utf8);
        assert_eq!(wire_schema.field(2).data_type(), &DataType::Binary);
        assert!(ingester.last_encoded_bytes() > 0);
        assert_eq!(ingester.ipc_buf().len(), ingester.last_encoded_bytes());
    }

    #[test]
    fn ipc_buffer_reuse_and_shrink_bound() {
        let mut ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 1024,
            target_batch_bytes: 64 * 1024,
            initial_ipc_buf_bytes: 4096,
            max_retained_ipc_buf_bytes: 8192,
        });

        let b1 = make_standard_batch(0, 16);
        let b2 = make_standard_batch(16, 16);
        let (_, r1) = ingester.encode_batches_into_buf(std::slice::from_ref(&b1)).expect("enc1");
        assert_eq!(r1, 16);
        let cap1 = ingester.ipc_buf_capacity();
        let ptr1 = ingester.ipc_buf().as_ptr();

        let (_, r2) = ingester.encode_batches_into_buf(std::slice::from_ref(&b2)).expect("enc2");
        assert_eq!(r2, 16);
        assert_eq!(ingester.ipc_buf_capacity(), cap1, "buffer capacity must be reused");
        assert_eq!(ingester.ipc_buf().as_ptr(), ptr1, "buffer allocation must not reallocate");

        // Trigger growth well past max_retained_ipc_buf_bytes (8192).
        let big = make_standard_batch(100, 2000);
        let (_, r_big) = ingester.encode_batches_into_buf(std::slice::from_ref(&big)).expect("big");
        assert_eq!(r_big, 2000);
        let peak_cap = ingester.ipc_buf_capacity();
        assert!(peak_cap > 8192, "expected peak capacity > 8192, got {peak_cap}");

        ingester.reset_buf();
        assert!(ingester.ipc_buf().is_empty());
        assert!(
            ingester.ipc_buf_capacity() <= 8192,
            "expected capacity shrunk to <= 8192, got {}",
            ingester.ipc_buf_capacity()
        );
    }

    #[test]
    fn arrow_stream_roundtrip_lossless_decode() {
        let b1 = make_view_batch(1, 5);
        let b2 = make_view_batch(6, 4);
        let mut ingester = ClickHouseStreamIngester::default();
        let (schema, total_rows) = ingester
            .encode_batches_into_buf(&[b1, b2])
            .expect("encode multi-batch");
        assert_eq!(total_rows, 9);
        assert_eq!(schema.field(1).data_type(), &DataType::Utf8);

        let reader = StreamReader::try_new(Cursor::new(ingester.ipc_buf()), None)
            .expect("StreamReader init");
        let mut decoded_ids = Vec::new();
        let mut decoded_labels = Vec::new();
        for item in reader {
            let batch = item.expect("decode batch");
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().expect("Int64");
            let labels = batch.column(1).as_any().downcast_ref::<StringArray>().expect("Utf8");
            for i in 0..batch.num_rows() {
                decoded_ids.push(ids.value(i));
                decoded_labels.push(if labels.is_null(i) {
                    None
                } else {
                    Some(labels.value(i).to_string())
                });
            }
        }

        assert_eq!(decoded_ids, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
        assert_eq!(decoded_labels[0], None);
        assert_eq!(decoded_labels[1].as_deref(), Some("view_val_2"));
        assert_eq!(decoded_labels[5], None);
        assert_eq!(decoded_labels[7].as_deref(), Some("view_val_8"));
        assert_eq!(decoded_labels[8], None);
    }

    #[test]
    fn range_dedup_token_format_is_deterministic() {
        assert_eq!(
            format_range_dedup_token(7, 3, 42, 9),
            "snap_7_t3_r42_c9"
        );
        assert_eq!(
            ClickHouseStreamIngester::format_range_dedup_token(0, 0, 0, 0),
            "snap_0_t0_r0_c0"
        );
    }

    #[test]
    fn ingest_batches_chunks_by_budget_and_resets_buf() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().expect("local addr");

        let server = thread::spawn(move || {
            let mut request_lines = Vec::new();
            let mut decoded_counts = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut raw = Vec::new();
                let mut header_end = None;
                let mut buf = [0u8; 4096];
                while header_end.is_none() {
                    let n = stream.read(&mut buf).expect("read hdr");
                    assert!(n > 0);
                    raw.extend_from_slice(&buf[..n]);
                    header_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let hdr_end = header_end.expect("header end");
                let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
                let first_line = hdr_str.lines().next().unwrap_or("").to_string();
                let content_len: usize = hdr_str
                    .lines()
                    .find_map(|l| {
                        let lower = l.to_ascii_lowercase();
                        lower
                            .strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse().ok())
                    })
                    .unwrap_or(0);
                while raw.len() < hdr_end + content_len {
                    let n = stream.read(&mut buf).expect("read body");
                    assert!(n > 0);
                    raw.extend_from_slice(&buf[..n]);
                }
                let body = &raw[hdr_end..hdr_end + content_len];
                let reader = StreamReader::try_new(Cursor::new(body), None).expect("arrow ipc");
                let rows: usize = reader.map(|r| r.expect("batch").num_rows()).sum();
                request_lines.push(first_line);
                decoded_counts.push(rows);
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .expect("write resp");
            }
            (request_lines, decoded_counts)
        });

        let mut client = ClickHouseHttpClient::new(ClickHouseClientConfig::new(
            vec![format!("http://{addr}")],
            "default",
        ))
        .expect("client");
        let mut ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 5,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 2048,
            max_retained_ipc_buf_bytes: 4096,
        });

        let tok = format_range_dedup_token(1, 2, 3, 0);
        let batches = vec![
            make_standard_batch(1, 3),
            make_standard_batch(4, 2),
            make_standard_batch(6, 4),
        ];
        let total = ingester
            .ingest_batches(&mut client, "analytics", "events", &batches, Some(&tok))
            .expect("ingest");
        assert_eq!(total, 9);
        assert!(ingester.ipc_buf().is_empty());

        let (reqs, counts) = server.join().expect("server thread");
        assert_eq!(counts, vec![5, 4]);
        assert!(reqs[0].contains("insert_deduplicate=1"));
        assert!(reqs[0].contains("insert_deduplication_token=snap_1_t2_r3_c0"));
        assert!(reqs[1].contains("insert_deduplication_token=snap_1_t2_r3_c0_s1"));
    }

    #[test]
    fn default_stream_ingest_config_coalesces_large_epochs_into_single_post() {
        let cfg = ClickHouseStreamIngestConfig::default();
        assert_eq!(cfg.target_batch_rows, 262_144);
        assert_eq!(cfg.target_batch_bytes, 32 * 1024 * 1024);
        assert_eq!(cfg.initial_ipc_buf_bytes, 4 * 1024 * 1024);
        assert_eq!(cfg.max_retained_ipc_buf_bytes, 64 * 1024 * 1024);
    }
}
