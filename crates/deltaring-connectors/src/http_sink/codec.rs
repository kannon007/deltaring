//! Zero-DOM JSON / NDJSON / CDC Chunk Encoder & HMAC-SHA256 Payload Signer (`http_sink::codec`).
//!
//! Streams Arrow `RecordBatch` / `SinkWriteOp` rows directly into row- and byte-bounded `Vec<u8>`
//! chunks with zero `serde_json::Value` allocations per row, reusing `formats::columnar` and
//! `deltaring_core::fmt_util`.

#![forbid(unsafe_code)]

use std::fmt::Write as _;

use arrow_array::{
    Array, FixedSizeBinaryArray, RecordBatch, Time32MillisecondArray, Time32SecondArray,
    Time64NanosecondArray, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, HttpSinkBodyFormat, RowKind, ORDERED_OP_COLUMN,
};

use crate::auth_crypto::{hex_lower, hmac_sha256};
use crate::formats::columnar::write_arrow_cell_json;

const MAX_Z_WEIGHT_EXPANSION: usize = 1_048_576;

/// Computes `sha256=<lowercase_hex(HMAC-SHA256(secret, body))>` for webhook signature headers.
pub fn sign_hmac_sha256_header(secret: &[u8], body: &[u8]) -> String {
    format!("sha256={}", hex_lower(&hmac_sha256(secret, body)))
}

/// Returns the default HTTP `Content-Type` MIME type for the configured [`HttpSinkBodyFormat`].
#[inline]
pub fn body_format_content_type(format: HttpSinkBodyFormat) -> &'static str {
    match format {
        HttpSinkBodyFormat::JsonArray => "application/json",
        HttpSinkBodyFormat::Ndjson | HttpSinkBodyFormat::CdcJson => "application/x-ndjson",
    }
}

/// Staged write operation buffered between `write_op` and `prepare_epoch` (dropped in `prepare_epoch`).
pub enum StagedHttpOp {
    Append(RecordBatch),
    Upsert { batch: RecordBatch, col_mask: Option<Vec<bool>> },
    Delete(RecordBatch),
    OrderedChangelog(ChangelogBatch),
}

/// Pre-encoded, bounded HTTP chunk with exact row count and optional pre-computed HMAC signature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedHttpChunk {
    pub chunk_index: usize,
    pub body: Vec<u8>,
    pub row_count: u64,
    pub hmac_signature: Option<String>,
}

/// Zero-DOM streaming bulk HTTP chunk encoder (`json_array`, `ndjson`, `cdc_json`).
pub struct HttpChunkEncoder {
    format: HttpSinkBodyFormat,
    max_batch_rows: usize,
    max_batch_bytes: usize,
    hmac_secret: Option<Vec<u8>>,
    cdc_table_json: Vec<u8>,
    chunks: Vec<EncodedHttpChunk>,
    cur_buf: Vec<u8>,
    cur_rows: usize,
    row_scratch: Vec<u8>,
}

impl HttpChunkEncoder {
    pub fn new(
        format: HttpSinkBodyFormat,
        table_name: &str,
        max_batch_rows: usize,
        max_batch_bytes: usize,
        hmac_secret: Option<&[u8]>,
    ) -> Self {
        let mut cdc_table_json = Vec::with_capacity(table_name.len() + 2);
        write_json_escaped_str(&mut cdc_table_json, table_name);
        Self {
            format,
            max_batch_rows: max_batch_rows.max(1),
            max_batch_bytes: max_batch_bytes.max(256),
            hmac_secret: hmac_secret.map(|s| s.to_vec()),
            cdc_table_json,
            chunks: Vec::new(),
            cur_buf: Vec::with_capacity(max_batch_bytes.clamp(256, 65_536)),
            cur_rows: 0,
            row_scratch: Vec::with_capacity(512),
        }
    }

    pub fn encode_staged_ops(mut self, ops: Vec<StagedHttpOp>) -> Result<Vec<EncodedHttpChunk>, ConnectorError> {
        for op in ops {
            match op {
                StagedHttpOp::Append(rb) => self.encode_append(&rb)?,
                StagedHttpOp::Upsert { batch, col_mask } => self.encode_cdc_uniform(b'u', &batch, col_mask.as_deref(), false)?,
                StagedHttpOp::Delete(rb) => self.encode_cdc_uniform(b'd', &rb, None, true)?,
                StagedHttpOp::OrderedChangelog(cb) => self.encode_ordered_changelog(&cb)?,
            }
        }
        Ok(self.finish())
    }

    pub fn encode_append(&mut self, rb: &RecordBatch) -> Result<(), ConnectorError> {
        let cols = precompute_active_columns(rb, None, None)?;
        for row in 0..rb.num_rows() {
            self.row_scratch.clear();
            match self.format {
                HttpSinkBodyFormat::JsonArray => write_row_object(&mut self.row_scratch, rb, row, &cols)?,
                HttpSinkBodyFormat::Ndjson => {
                    write_row_object(&mut self.row_scratch, rb, row, &cols)?;
                    self.row_scratch.push(b'\n');
                }
                HttpSinkBodyFormat::CdcJson => self.write_cdc_envelope(b'c', rb, None, Some(row), &cols)?,
            }
            self.push_scratch_row();
        }
        Ok(())
    }

    fn encode_cdc_uniform(
        &mut self, op: u8, rb: &RecordBatch, col_mask: Option<&[bool]>, is_before: bool,
    ) -> Result<(), ConnectorError> {
        if self.format != HttpSinkBodyFormat::CdcJson {
            return Err(ConnectorError::InvalidInput("HTTP sink Upsert/Delete requires body_format=cdc_json".into()));
        }
        let cols = precompute_active_columns(rb, None, col_mask)?;
        for row in 0..rb.num_rows() {
            self.row_scratch.clear();
            let (before, after) = if is_before { (Some(row), None) } else { (None, Some(row)) };
            self.write_cdc_envelope(op, rb, before, after, &cols)?;
            self.push_scratch_row();
        }
        Ok(())
    }

    pub fn encode_ordered_changelog(&mut self, cb: &ChangelogBatch) -> Result<(), ConnectorError> {
        if self.format != HttpSinkBodyFormat::CdcJson {
            return Err(ConnectorError::InvalidInput("HTTP sink OrderedChangelog requires body_format=cdc_json".into()));
        }
        let rb = &cb.batch.payload;
        let (op_idx, _) = extract_op_column(rb)?;
        let cols = precompute_active_columns(rb, op_idx, cb.changed_cols_mask.as_deref())?;
        visit_ordered_changelog(cb, |op, before, after| {
            self.row_scratch.clear();
            self.write_cdc_envelope(op, rb, before, after, &cols)?;
            self.push_scratch_row();
            Ok(())
        })
    }

    pub fn finish(mut self) -> Vec<EncodedHttpChunk> {
        if self.cur_rows > 0 { self.flush_chunk(); }
        self.chunks
    }

    fn write_cdc_envelope(
        &mut self, op: u8, rb: &RecordBatch, before: Option<usize>, after: Option<usize>,
        cols: &[(usize, Vec<u8>)],
    ) -> Result<(), ConnectorError> {
        self.row_scratch.extend_from_slice(b"{\"op\":\"");
        self.row_scratch.push(op);
        self.row_scratch.extend_from_slice(b"\",\"table\":");
        self.row_scratch.extend_from_slice(&self.cdc_table_json);
        self.row_scratch.extend_from_slice(b",\"before\":");
        match before {
            Some(r) => write_row_object(&mut self.row_scratch, rb, r, cols)?,
            None => self.row_scratch.extend_from_slice(b"null"),
        }
        self.row_scratch.extend_from_slice(b",\"after\":");
        match after {
            Some(r) => write_row_object(&mut self.row_scratch, rb, r, cols)?,
            None => self.row_scratch.extend_from_slice(b"null"),
        }
        self.row_scratch.extend_from_slice(b"}\n");
        Ok(())
    }

    fn push_scratch_row(&mut self) {
        let row_len = self.row_scratch.len();
        let extra = if self.format == HttpSinkBodyFormat::JsonArray { 2 } else { 0 };
        if self.cur_rows > 0
            && (self.cur_rows >= self.max_batch_rows
                || self.cur_buf.len().saturating_add(row_len).saturating_add(extra) > self.max_batch_bytes)
        {
            self.flush_chunk();
        }
        if self.format == HttpSinkBodyFormat::JsonArray {
            self.cur_buf.push(if self.cur_rows == 0 { b'[' } else { b',' });
        }
        self.cur_buf.extend_from_slice(&self.row_scratch);
        self.cur_rows += 1;
    }

    fn flush_chunk(&mut self) {
        if self.format == HttpSinkBodyFormat::JsonArray { self.cur_buf.push(b']'); }
        let body = std::mem::replace(&mut self.cur_buf, Vec::with_capacity(self.max_batch_bytes.clamp(256, 65_536)));
        let hmac_signature = self.hmac_secret.as_deref().map(|sec| sign_hmac_sha256_header(sec, &body));
        let (chunk_index, row_count) = (self.chunks.len(), self.cur_rows as u64);
        self.cur_rows = 0;
        self.chunks.push(EncodedHttpChunk { chunk_index, body, row_count, hmac_signature });
    }
}

/// Counts exact CDC events that will be emitted from an `OrderedChangelog` batch.
pub(crate) fn count_ordered_changelog_events(cb: &ChangelogBatch) -> Result<u64, ConnectorError> {
    let mut count = 0u64;
    visit_ordered_changelog(cb, |_, _, _| { count += 1; Ok(()) })?;
    Ok(count)
}

fn visit_ordered_changelog<F>(cb: &ChangelogBatch, mut on_event: F) -> Result<(), ConnectorError>
where
    F: FnMut(u8, Option<usize>, Option<usize>) -> Result<(), ConnectorError>,
{
    let (rb, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 { return Ok(()); }
    let (_, op_arr) = extract_op_column(rb)?;
    let mut r = 0usize;
    while r < nrows {
        if !cb.batch.is_row_valid(r) { r += 1; continue; }
        if let Some(ref kinds) = cb.row_kinds {
            if cb.batch.z_weight(r) == 0 { r += 1; continue; }
            let kind = decode_row_kind(kinds[r]);
            if kind == RowKind::UpdateBefore && r + 1 < nrows && cb.batch.is_row_valid(r + 1)
                && cb.batch.z_weight(r + 1) != 0 && decode_row_kind(kinds[r + 1]) == RowKind::UpdateAfter
            {
                on_event(b'u', Some(r), Some(r + 1))?;
                r += 2;
                continue;
            }
            match kind {
                RowKind::Insert => on_event(b'c', None, Some(r))?,
                RowKind::UpdateAfter => on_event(b'u', None, Some(r))?,
                RowKind::UpdateBefore | RowKind::Delete => on_event(b'd', Some(r), None)?,
            }
        } else if let Some(arr) = op_arr {
            if cb.batch.z_weight(r) == 0 { r += 1; continue; }
            if !arr.is_null(r) && arr.value(r) == 1 { on_event(b'd', Some(r), None)?; }
            else { on_event(b'u', None, Some(r))?; }
        } else if let Some(ref zw) = cb.batch.z_weights {
            let w = zw[r];
            if w != 0 {
                let mag = i64::from(w).unsigned_abs() as usize;
                if mag > MAX_Z_WEIGHT_EXPANSION {
                    return Err(ConnectorError::Protocol(format!("single-row |z_weight| {mag} exceeds expansion bound")));
                }
                for _ in 0..mag {
                    if w < 0 { on_event(b'd', Some(r), None)?; } else { on_event(b'u', None, Some(r))?; }
                }
            }
        } else {
            on_event(b'c', None, Some(r))?;
        }
        r += 1;
    }
    Ok(())
}

fn extract_op_column(rb: &RecordBatch) -> Result<(Option<usize>, Option<&UInt8Array>), ConnectorError> {
    let Ok(idx) = rb.schema().index_of(ORDERED_OP_COLUMN) else { return Ok((None, None)); };
    let arr = rb.column(idx).as_any().downcast_ref::<UInt8Array>()
        .ok_or_else(|| ConnectorError::Protocol("OrderedChangelog __op column must be UInt8".into()))?;
    Ok((Some(idx), Some(arr)))
}

#[inline]
fn decode_row_kind(v: u8) -> RowKind {
    match v {
        x if x == RowKind::UpdateBefore as u8 => RowKind::UpdateBefore,
        x if x == RowKind::UpdateAfter as u8 => RowKind::UpdateAfter,
        x if x == RowKind::Delete as u8 => RowKind::Delete,
        _ => RowKind::Insert,
    }
}

fn precompute_active_columns(
    rb: &RecordBatch, skip_col: Option<usize>, col_mask: Option<&[bool]>,
) -> Result<Vec<(usize, Vec<u8>)>, ConnectorError> {
    let ncols = rb.num_columns();
    let mask_excludes_skip = if let Some(m) = col_mask {
        if m.len() == ncols { false }
        else if skip_col.is_some() && m.len() + 1 == ncols { true }
        else { return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into())); }
    } else {
        false
    };
    let schema = rb.schema();
    let (mut out, mut data_idx) = (Vec::with_capacity(ncols), 0usize);
    for c in 0..ncols {
        if skip_col == Some(c) { continue; }
        let m_idx = if mask_excludes_skip { data_idx } else { c };
        data_idx += 1;
        if let Some(m) = col_mask {
            if !*m.get(m_idx).ok_or_else(|| ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()))? {
                continue;
            }
        }
        let name = schema.field(c).name();
        let mut prefix = Vec::with_capacity(name.len() + 4);
        if !out.is_empty() { prefix.push(b','); }
        write_json_escaped_str(&mut prefix, name);
        prefix.push(b':');
        out.push((c, prefix));
    }
    Ok(out)
}

fn write_row_object(out: &mut Vec<u8>, rb: &RecordBatch, row: usize, cols: &[(usize, Vec<u8>)]) -> Result<(), ConnectorError> {
    out.push(b'{');
    for (col_idx, key_prefix) in cols {
        out.extend_from_slice(key_prefix);
        write_cell_json(out, rb.column(*col_idx).as_ref(), row)?;
    }
    out.push(b'}');
    Ok(())
}

fn write_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> Result<(), ConnectorError> {
    if arr.is_null(row) { out.extend_from_slice(b"null"); return Ok(()); }
    match arr.data_type() {
        DataType::Time32(TimeUnit::Second) => {
            let s = i64::from(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row));
            write_hms_frac(out, s, 0, 0);
            Ok(())
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let ms = i64::from(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row));
            write_hms_frac(out, ms.div_euclid(1_000), ms.rem_euclid(1_000) as u32, 3);
            Ok(())
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let ns = arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row);
            write_hms_frac(out, ns.div_euclid(1_000_000_000), ns.rem_euclid(1_000_000_000) as u32, 9);
            Ok(())
        }
        DataType::FixedSizeBinary(_) => {
            let bytes = arr.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row);
            out.extend_from_slice(b"\"0x");
            out.extend_from_slice(hex_lower(bytes).as_bytes());
            out.push(b'"');
            Ok(())
        }
        _ => write_arrow_cell_json(out, arr, row),
    }
}

fn write_hms_frac(out: &mut Vec<u8>, secs: i64, frac: u32, width: usize) {
    let rem = secs.rem_euclid(86_400) as u32;
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let mut tmp = String::with_capacity(20);
    if width == 0 || frac == 0 { let _ = write!(&mut tmp, "\"{hh:02}:{mm:02}:{ss:02}\""); }
    else { let _ = write!(&mut tmp, "\"{hh:02}:{mm:02}:{ss:02}.{frac:0width$}\""); }
    out.extend_from_slice(tmp.as_bytes());
}

/// Fast RFC 8259 JSON string escaper writing unescaped UTF-8 slices directly into `out`.
pub(crate) fn write_json_escaped_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let (bytes, mut start) = (s.as_bytes(), 0usize);
    for (i, &b) in bytes.iter().enumerate() {
        let esc: Option<&[u8]> = match b {
            b'"' => Some(b"\\\""), b'\\' => Some(b"\\\\"), 0x08 => Some(b"\\b"),
            0x0c => Some(b"\\f"), b'\n' => Some(b"\\n"), b'\r' => Some(b"\\r"),
            b'\t' => Some(b"\\t"), 0x00..=0x1f => None, _ => continue,
        };
        if start < i { out.extend_from_slice(&bytes[start..i]); }
        if let Some(lit) = esc {
            out.extend_from_slice(lit);
        } else {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.extend_from_slice(&[b'\\', b'u', b'0', b'0', HEX[(b >> 4) as usize], HEX[(b & 0x0f) as usize]]);
        }
        start = i + 1;
    }
    if start < bytes.len() { out.extend_from_slice(&bytes[start..]); }
    out.push(b'"');
}
