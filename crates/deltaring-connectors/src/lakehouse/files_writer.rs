//! Streaming Partitioned Parquet / JSONL / CSV File Writer (`lakehouse::files_writer`).
//!
//! Eliminates full-epoch `concat_batches` and `O(log N)` re-encode halving:
//! streams Arrow batches directly into rolling `ArrowWriter` (Parquet), zero-DOM JSONL,
//! or RFC 4180 CSV buffers with deterministic CAS uploads and zero `formats` feature dependency.

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Float32Array, Float64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{FilesCompressionSpec, FilesFormatSpec};
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;

use crate::error::LakehouseError;
use crate::lakehouse::files_hive::write_arrow_scalar_plain;
use crate::lakehouse::storage::SyncObjectBackend;

/// Maps declarative [`FilesCompressionSpec`] to Arrow/Parquet [`Compression`].
pub fn parquet_compression(spec: FilesCompressionSpec) -> Compression {
    match spec {
        FilesCompressionSpec::Zstd => Compression::ZSTD(ZstdLevel::default()),
        FilesCompressionSpec::Snappy => Compression::SNAPPY,
        FilesCompressionSpec::None => Compression::UNCOMPRESSED,
    }
}

/// Shared immutable parameters for streaming partition writes within one epoch.
#[derive(Clone, Debug)]
pub struct FilesWriteParams {
    pub norm_prefix: String,
    pub format: FilesFormatSpec,
    pub compression: FilesCompressionSpec,
    pub max_rows_per_file: usize,
    pub max_bytes_per_file: usize,
    pub delimiter: u8,
    pub write_header: bool,
    pub null_literal: Option<String>,
    pub pipeline_id: u32,
    pub table_ord: u32,
    pub epoch_id: u64,
}

/// Deterministic upload result for a single Hive partition.
#[derive(Clone, Debug, Default)]
pub struct PartUploadState {
    pub all_keys: Vec<String>,
    pub newly_created_keys: Vec<String>,
    pub physical_rows_written: u64,
}

struct PartCtx<'a> {
    backend: &'a dyn SyncObjectBackend,
    params: &'a FilesWriteParams,
    pdir: &'a str,
    pidx: usize,
    created_registry: &'a Mutex<Vec<String>>,
}

impl PartCtx<'_> {
    fn key_for(&self, fidx: u32) -> String {
        let ext = match self.params.format {
            FilesFormatSpec::Parquet => "parquet",
            FilesFormatSpec::Csv => "csv",
            FilesFormatSpec::Jsonl => "jsonl",
        };
        let f = format!(
            "part_p{}_t{}_e{:012}_{:04}_{fidx:04}.{ext}",
            self.params.pipeline_id, self.params.table_ord, self.params.epoch_id, self.pidx
        );
        match (self.params.norm_prefix.is_empty(), self.pdir.is_empty()) {
            (true, true) => f,
            (false, true) => format!("{}/{f}", self.params.norm_prefix),
            (true, false) => format!("{}/{f}", self.pdir),
            (false, false) => format!("{}/{}/{f}", self.params.norm_prefix, self.pdir),
        }
    }

    fn upload_cas(&self, fidx: u32, rows: usize, payload: &[u8], st: &mut PartUploadState) -> Result<(), LakehouseError> {
        let rel = self.key_for(fidx);
        match self.backend.put_if_absent(&rel, payload, self.params.epoch_id.saturating_sub(1), self.params.epoch_id) {
            Ok(()) => {
                self.created_registry.lock().unwrap_or_else(|e| e.into_inner()).push(rel.clone());
                st.newly_created_keys.push(rel.clone());
                st.physical_rows_written = st.physical_rows_written.saturating_add(rows as u64);
            }
            Err(LakehouseError::OptimisticLockConflict { .. }) => {}
            Err(e) => {
                // Track attempted key for rollback in case the PUT landed before a timeout/reset.
                self.created_registry.lock().unwrap_or_else(|e| e.into_inner()).push(rel);
                return Err(e);
            }
        }
        st.all_keys.push(rel);
        Ok(())
    }
}

struct SharedBuf(Arc<Mutex<Vec<u8>>>);
impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

/// Streams a single partition's `RecordBatch` slices into rolling Parquet/JSONL/CSV CAS files.
pub fn write_partition_files(
    backend: &dyn SyncObjectBackend,
    params: &FilesWriteParams,
    pidx: usize,
    pdir: &str,
    batches: &[RecordBatch],
    created_registry: &Mutex<Vec<String>>,
) -> Result<PartUploadState, LakehouseError> {
    if batches.iter().all(|b| b.num_rows() == 0) {
        return Ok(PartUploadState::default());
    }
    let ctx = PartCtx { backend, params, pdir, pidx, created_registry };
    match params.format {
        FilesFormatSpec::Parquet => write_partition_parquet(&ctx, batches),
        FilesFormatSpec::Jsonl => write_partition_jsonl(&ctx, batches),
        FilesFormatSpec::Csv => write_partition_csv(&ctx, batches),
    }
}

struct TextFileRoller<'a> {
    ctx: &'a PartCtx<'a>,
    header: Vec<u8>,
    file_buf: Vec<u8>,
    file_rows: usize,
    fidx: u32,
    state: PartUploadState,
}

impl<'a> TextFileRoller<'a> {
    fn new(ctx: &'a PartCtx<'a>, header: Vec<u8>) -> Self {
        Self {
            ctx, header, file_buf: Vec::with_capacity(ctx.params.max_bytes_per_file.clamp(1, 256 * 1024)),
            file_rows: 0, fidx: 0, state: PartUploadState::default(),
        }
    }

    fn flush(&mut self) -> Result<(), LakehouseError> {
        if self.file_rows == 0 { return Ok(()); }
        self.ctx.upload_cas(self.fidx, self.file_rows, &self.file_buf, &mut self.state)?;
        self.fidx += 1; self.file_buf.clear(); self.file_rows = 0;
        Ok(())
    }

    fn push_line(&mut self, line: &[u8]) -> Result<(), LakehouseError> {
        let (max_rows, max_bytes) = (self.ctx.params.max_rows_per_file.max(1), self.ctx.params.max_bytes_per_file.max(1));
        if self.file_rows > 0 && (self.file_rows >= max_rows || self.file_buf.len() + line.len() > max_bytes) { self.flush()?; }
        if self.file_rows == 0 && !self.header.is_empty() { self.file_buf.extend_from_slice(&self.header); }
        self.file_buf.extend_from_slice(line);
        self.file_rows += 1;
        if self.file_rows >= max_rows || self.file_buf.len() >= max_bytes { self.flush()?; }
        Ok(())
    }

    fn finish(mut self) -> Result<PartUploadState, LakehouseError> { self.flush()?; Ok(self.state) }
}

fn unify_batch_schema(batches: &[RecordBatch]) -> Result<SchemaRef, LakehouseError> {
    let first = batches[0].schema();
    if batches.iter().all(|b| b.schema() == first) { return Ok(first); }
    let mut fields: Vec<Field> = first.fields().iter().map(|f| f.as_ref().clone()).collect();
    for b in &batches[1..] {
        let s = b.schema();
        if s.fields().len() != fields.len() { return Err(LakehouseError::InvalidInput("inconsistent column count across epoch batches".into())); }
        for (dst, src) in fields.iter_mut().zip(s.fields().iter()) {
            let dt = match (dst.data_type(), src.data_type()) {
                (a, b) if a == b => a.clone(),
                (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => DataType::Utf8View,
                (DataType::Binary | DataType::LargeBinary | DataType::BinaryView, DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => DataType::BinaryView,
                (a, b) => return Err(LakehouseError::InvalidInput(format!("incompatible column '{}' types: {a:?} vs {b:?}", dst.name()))),
            };
            *dst = Field::new(dst.name(), dt, dst.is_nullable() || src.is_nullable()).with_metadata(dst.metadata().clone());
        }
    }
    Ok(Arc::new(Schema::new_with_metadata(fields, first.metadata().clone())))
}

fn align_to_writer_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, LakehouseError> {
    if batch.schema() == *target { return Ok(batch.clone()); }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let cols = target.fields().iter().enumerate().map(|(i, tf)| {
        let c = batch.column(i);
        if c.data_type() == tf.data_type() { Ok(Arc::clone(c)) } else { Ok(cast_with_options(c, tf.data_type(), &opts)?) }
    }).collect::<Result<Vec<_>, LakehouseError>>()?;
    Ok(RecordBatch::try_new(Arc::clone(target), cols)?)
}

fn build_parquet_options(schema: &Schema, compression: FilesCompressionSpec) -> ArrowWriterOptions {
    let mut b = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(parquet_compression(compression))
        .set_created_by("DeltaRing-v0.4-FilesStreamParquet".to_string());
    for f in schema.fields() {
        if matches!(f.data_type(), DataType::Float32 | DataType::Float64) {
            let p = ColumnPath::from(f.name().as_str());
            b = b.set_column_dictionary_enabled(p.clone(), false).set_column_encoding(p, Encoding::BYTE_STREAM_SPLIT);
        }
    }
    ArrowWriterOptions::new().with_properties(b.build()).with_skip_arrow_metadata(true)
}

type ActiveParquetWriter = (ArrowWriter<SharedBuf>, Arc<Mutex<Vec<u8>>>);

fn write_partition_parquet(ctx: &PartCtx<'_>, batches: &[RecordBatch]) -> Result<PartUploadState, LakehouseError> {
    let schema = unify_batch_schema(batches)?;
    let (max_rows, max_bytes) = (ctx.params.max_rows_per_file.max(1), ctx.params.max_bytes_per_file.max(1));
    let rg_limit = max_rows.clamp(1, 65_536);
    let step_cap = if max_bytes < 64 * 1024 { max_rows.clamp(1, 64) }
        else if max_bytes < 1024 * 1024 { max_rows.clamp(1, 256) } else { rg_limit };
    let mut state = PartUploadState::default();
    let mut active: Option<ActiveParquetWriter> = None;
    let (mut file_rows, mut rg_rows, mut fidx) = (0usize, 0usize, 0u32);

    let flush_file = |active: &mut Option<ActiveParquetWriter>,
                      file_rows: &mut usize, rg_rows: &mut usize, fidx: &mut u32,
                      state: &mut PartUploadState| -> Result<(), LakehouseError> {
        let Some((writer, buf)) = active.take() else { return Ok(()); };
        let rows = *file_rows;
        *file_rows = 0; *rg_rows = 0;
        if rows == 0 { return Ok(()); }
        let _ = writer.close()?;
        let bytes = Arc::try_unwrap(buf).map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()))
            .unwrap_or_else(|a| a.lock().unwrap_or_else(|e| e.into_inner()).clone());
        ctx.upload_cas(*fidx, rows, &bytes, state)?;
        *fidx += 1;
        Ok(())
    };

    for raw in batches {
        if raw.num_rows() == 0 { continue; }
        let aligned = align_to_writer_schema(raw, &schema)?;
        let mut offset = 0usize;
        while offset < aligned.num_rows() {
            let take = (aligned.num_rows() - offset).min(max_rows.saturating_sub(file_rows).max(1)).min(step_cap);
            let slice = if offset == 0 && take == aligned.num_rows() { aligned.clone() } else { aligned.slice(offset, take) };
            if active.is_none() {
                let buf = Arc::new(Mutex::new(Vec::new()));
                let opts = build_parquet_options(schema.as_ref(), ctx.params.compression);
                active = Some((ArrowWriter::try_new_with_options(SharedBuf(Arc::clone(&buf)), Arc::clone(&schema), opts)?, buf));
            }
            let (writer, buf) = active.as_mut().expect("active parquet writer");
            writer.write(&slice)?;
            file_rows += take; rg_rows += take; offset += take;
            if rg_rows >= rg_limit { writer.flush()?; rg_rows = 0; }
            let est_bytes = buf.lock().unwrap_or_else(|e| e.into_inner()).len() + writer.in_progress_size();
            if file_rows >= max_rows || est_bytes >= max_bytes {
                flush_file(&mut active, &mut file_rows, &mut rg_rows, &mut fidx, &mut state)?;
            }
        }
    }
    flush_file(&mut active, &mut file_rows, &mut rg_rows, &mut fidx, &mut state)?;
    Ok(state)
}

fn write_partition_jsonl(ctx: &PartCtx<'_>, batches: &[RecordBatch]) -> Result<PartUploadState, LakehouseError> {
    let mut roller = TextFileRoller::new(ctx, Vec::new());
    let (mut line_buf, mut scratch) = (Vec::with_capacity(256), String::with_capacity(32));
    for batch in batches {
        if batch.num_rows() == 0 { continue; }
        let key_prefixes: Vec<Vec<u8>> = batch.schema().fields().iter().enumerate().map(|(i, f)| {
            let mut kp = Vec::with_capacity(f.name().len() + 4);
            if i > 0 { kp.push(b','); }
            write_json_escaped_str(&mut kp, f.name());
            kp.push(b':');
            kp
        }).collect();
        for row in 0..batch.num_rows() {
            line_buf.clear();
            line_buf.push(b'{');
            for (c, kp) in key_prefixes.iter().enumerate() {
                line_buf.extend_from_slice(kp);
                write_arrow_cell_json(&mut line_buf, batch.column(c).as_ref(), row, &mut scratch)?;
            }
            line_buf.extend_from_slice(b"}\n");
            roller.push_line(&line_buf)?;
        }
    }
    roller.finish()
}

fn write_partition_csv(ctx: &PartCtx<'_>, batches: &[RecordBatch]) -> Result<PartUploadState, LakehouseError> {
    let mut header = Vec::new();
    if ctx.params.write_header {
        for (i, f) in batches[0].schema().fields().iter().enumerate() {
            if i > 0 { header.push(ctx.params.delimiter); }
            write_csv_cell(&mut header, f.name(), ctx.params.delimiter);
        }
        header.push(b'\n');
    }
    let null_str = ctx.params.null_literal.as_deref().unwrap_or("");
    let mut roller = TextFileRoller::new(ctx, header);
    let (mut line_buf, mut cell_buf) = (Vec::with_capacity(256), String::with_capacity(64));
    for batch in batches {
        for row in 0..batch.num_rows() {
            line_buf.clear();
            for c in 0..batch.num_columns() {
                if c > 0 { line_buf.push(ctx.params.delimiter); }
                cell_buf.clear();
                if write_arrow_scalar_plain(&mut cell_buf, batch.column(c).as_ref(), row)? {
                    write_csv_cell(&mut line_buf, &cell_buf, ctx.params.delimiter);
                } else { line_buf.extend_from_slice(null_str.as_bytes()); }
            }
            line_buf.push(b'\n');
            roller.push_line(&line_buf)?;
        }
    }
    roller.finish()
}

fn write_csv_cell(out: &mut Vec<u8>, cell: &str, delimiter: u8) {
    if !cell.as_bytes().iter().any(|&b| b == delimiter || b == b'"' || b == b'\n' || b == b'\r') {
        out.extend_from_slice(cell.as_bytes());
        return;
    }
    out.push(b'"');
    for &b in cell.as_bytes() { if b == b'"' { out.push(b'"'); } out.push(b); }
    out.push(b'"');
}

/// Zero-DOM RFC 8259 JSON string escaping directly into `out`.
pub(crate) fn write_json_escaped_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""), '\\' => out.extend_from_slice(b"\\\\"),
            '\x08' => out.extend_from_slice(b"\\b"), '\x0c' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"), '\r' => out.extend_from_slice(b"\\r"), '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => { let mut tmp = String::new(); let _ = write!(&mut tmp, "\\u{:04x}", c as u32); out.extend_from_slice(tmp.as_bytes()); }
            c => { let mut buf = [0u8; 4]; out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes()); }
        }
    }
    out.push(b'"');
}

/// Zero-DOM standalone Arrow cell -> JSON value writer (zero `formats` feature dependency).
pub(crate) fn write_arrow_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize, scratch: &mut String) -> Result<(), LakehouseError> {
    if arr.is_null(row) || matches!(arr.data_type(), DataType::Null) { out.extend_from_slice(b"null"); return Ok(()); }
    match arr.data_type() {
        DataType::Float32 if !arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row).is_finite() => { out.extend_from_slice(b"null"); return Ok(()); }
        DataType::Float64 if !arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row).is_finite() => { out.extend_from_slice(b"null"); return Ok(()); }
        DataType::Utf8View => { write_json_escaped_str(out, arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)); return Ok(()); }
        DataType::Utf8 => { write_json_escaped_str(out, arr.as_any().downcast_ref::<StringArray>().unwrap().value(row)); return Ok(()); }
        DataType::LargeUtf8 => { write_json_escaped_str(out, arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)); return Ok(()); }
        _ => {}
    }
    scratch.clear();
    if !write_arrow_scalar_plain(scratch, arr, row)? { out.extend_from_slice(b"null"); return Ok(()); }
    let unquoted = matches!(arr.data_type(),
        DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 | DataType::Float32 | DataType::Float64
    );
    if unquoted { out.extend_from_slice(scratch.as_bytes()); } else { write_json_escaped_str(out, scratch); }
    Ok(())
}
