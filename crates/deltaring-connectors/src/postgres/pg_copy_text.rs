//! Streaming PostgreSQL `COPY ... TO STDOUT (FORMAT text)` fallback decoder (`postgres::pg_copy_text`).
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BinaryViewArray, RecordBatch, RecordBatchOptions, StringArray,
    StringViewArray,
};
use arrow_schema::{DataType, SchemaRef};
use deltaring_core::DeltaBatch;

use crate::pg_wal::pg_copy_binary::normalize_copy_schema;
use crate::pg_wal::tuple_text_builder::decode_text_rows_columnar;
use crate::pg_wal::wire::PgWalError;

/// Upper bound on rows buffered in memory per decoded text COPY batch.
pub const MAX_TEXT_COPY_BATCH_ROWS: usize = 4096;
/// Upper bound on approximate buffered text COPY bytes before forcing an eager batch flush (`4 MiB`).
pub const MAX_TEXT_COPY_BUFFERED_BYTES: usize = 4 * 1024 * 1024;

/// Streaming PostgreSQL `COPY ... TO STDOUT (FORMAT text)` fallback decoder.
pub struct PgCopyTextDecoder {
    view_schema: SchemaRef,
    out_schema: SchemaRef,
    use_string_view: bool,
    batch_rows: usize,
    line_buf: Vec<u8>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    buffered_bytes: usize,
    done: bool,
}

impl PgCopyTextDecoder {
    /// Creates a streaming text COPY decoder for `schema`.
    pub fn new(schema: SchemaRef, batch_rows: usize, use_string_view: bool) -> Self {
        Self {
            view_schema: normalize_copy_schema(&schema, true),
            out_schema: normalize_copy_schema(&schema, use_string_view),
            use_string_view,
            batch_rows: batch_rows.clamp(1, MAX_TEXT_COPY_BATCH_ROWS),
            line_buf: Vec::new(),
            rows: Vec::new(),
            buffered_bytes: 0,
            done: false,
        }
    }

    /// Feeds an arbitrary byte slice from text `CopyData` (`'d'`) and emits full batches into `out`.
    pub fn feed_chunk(&mut self, chunk: &[u8], out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if chunk.is_empty() || self.done { return Ok(()); }
        self.line_buf.extend_from_slice(chunk);
        let mut start = 0usize;
        while let Some(rel) = self.line_buf[start..].iter().position(|&b| b == b'\n') {
            let line = &self.line_buf[start..start + rel];
            start += rel + 1;
            if line == b"\\." { self.done = true; break; }
            let row: Vec<Option<Vec<u8>>> = line.split(|&b| b == b'\t').map(unescape_copy_field).collect();
            self.buffered_bytes = self
                .buffered_bytes
                .saturating_add(line.len().saturating_add(row.len().saturating_mul(24)));
            self.rows.push(row);
            if self.rows.len() >= self.batch_rows || self.buffered_bytes >= MAX_TEXT_COPY_BUFFERED_BYTES {
                self.flush_batch(out)?;
            }
        }
        if start > 0 { self.line_buf.drain(..start); }
        Ok(())
    }

    /// Flushes any trailing unterminated line and buffered rows into `out`.
    pub fn finish(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if !self.done && !self.line_buf.is_empty() {
            let line = std::mem::take(&mut self.line_buf);
            if line != b"\\." {
                let row: Vec<Option<Vec<u8>>> = line.split(|&b| b == b'\t').map(unescape_copy_field).collect();
                self.buffered_bytes = self
                    .buffered_bytes
                    .saturating_add(line.len().saturating_add(row.len().saturating_mul(24)));
                self.rows.push(row);
            }
        }
        if !self.rows.is_empty() { self.flush_batch(out)?; }
        Ok(())
    }

    fn flush_batch(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        let rows = std::mem::take(&mut self.rows);
        self.buffered_bytes = 0;
        let mut batch = decode_text_rows_columnar(&self.view_schema, &rows, 0, 0, 0, 0, 0, 0)?;
        if !self.use_string_view {
            let cols: Vec<ArrayRef> = batch.payload.columns().iter().map(|col| match col.data_type() {
                DataType::Utf8View => Arc::new(col.as_any().downcast_ref::<StringViewArray>().unwrap().iter().collect::<StringArray>()) as ArrayRef,
                DataType::BinaryView => Arc::new(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().iter().collect::<BinaryArray>()) as ArrayRef,
                _ => Arc::clone(col),
            }).collect();
            batch.payload = RecordBatch::try_new_with_options(
                Arc::clone(&self.out_schema),
                cols,
                &RecordBatchOptions::new().with_row_count(Some(batch.payload.num_rows())),
            )?;
        }
        out.push(batch);
        Ok(())
    }
}

fn unescape_copy_field(raw: &[u8]) -> Option<Vec<u8>> {
    if raw == b"\\N" { return None; }
    if !raw.contains(&b'\\') { return Some(raw.to_vec()); }
    let (mut out, mut i) = (Vec::with_capacity(raw.len()), 0usize);
    while i < raw.len() {
        if raw[i] != b'\\' { out.push(raw[i]); i += 1; continue; }
        i += 1;
        if i >= raw.len() { out.push(b'\\'); break; }
        match raw[i] {
            b'b' => { out.push(0x08); i += 1; }
            b'f' => { out.push(0x0C); i += 1; }
            b'n' => { out.push(b'\n'); i += 1; }
            b'r' => { out.push(b'\r'); i += 1; }
            b't' => { out.push(b'\t'); i += 1; }
            b'v' => { out.push(0x0B); i += 1; }
            b'\\' => { out.push(b'\\'); i += 1; }
            b'x' => {
                i += 1;
                let (mut v, mut n) = (0u8, 0u8);
                while n < 2 && i < raw.len() {
                    let Some(d) = (raw[i] as char).to_digit(16) else { break; };
                    v = (v << 4) | (d as u8);
                    i += 1;
                    n += 1;
                }
                out.push(if n > 0 { v } else { b'x' });
            }
            b'0'..=b'7' => {
                let (mut v, mut n) = (0u8, 0u8);
                while n < 3 && i < raw.len() && (b'0'..=b'7').contains(&raw[i]) {
                    v = v.wrapping_shl(3) | (raw[i] - b'0');
                    i += 1;
                    n += 1;
                }
                out.push(v);
            }
            other => { out.push(other); i += 1; }
        }
    }
    Some(out)
}
