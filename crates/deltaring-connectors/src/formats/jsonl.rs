//! Zero-DOM Columnar Flat JSONL & Generic CDC JSON Envelope Codecs (`formats::jsonl`).
//!
//! Uses `formats::json_scan` to stream directly from raw JSON bytes into batch-allocated
//! Arrow column builders (`RowBatchBuilder`) with 1-bit `dlq_mask` isolation for malformed rows.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use deltaring_core::DlqErrorCode;

use super::columnar::{write_arrow_cell_json, ColumnBuilder, RowBatchBuilder};
use super::json_scan::{scan_cdc_envelope, scan_flat_object, JsonToken};
use super::scalar_parse::write_json_escaped_str;
use super::{extract_pk_key_bytes, EncodedMessage, StreamFormatCodec};

fn build_col_index(schema: &SchemaRef) -> HashMap<&str, usize> {
    schema.fields().iter().enumerate().map(|(i, f)| (f.name().as_str(), i)).collect()
}

/// Appends a single JSON token into a `ColumnBuilder`, returning `false` on type/parse mismatch.
fn append_json_token(col: &mut ColumnBuilder, tok: JsonToken<'_>) -> bool {
    match tok {
        JsonToken::Null => { col.append_null(); true }
        JsonToken::Bool(v) => col.append_bool(v),
        JsonToken::Number(num_str) => col.append_str(num_str),
        JsonToken::String(s) => col.append_str(s.as_ref()),
        JsonToken::RawJson(raw) => match col {
            ColumnBuilder::Utf8View(_) => col.append_str(raw),
            ColumnBuilder::BinaryView(_) => col.append_bytes(raw.as_bytes()),
            _ => { col.append_null(); false }
        },
    }
}

/// Scans one top-level JSON object directly into `builder` for row `expected - 1` without
/// padding, returning `true` iff syntax and every mapped field parsed cleanly.
pub(crate) fn scan_json_object_into_row(
    raw: &str,
    col_map: &HashMap<&str, usize>,
    builder: &mut RowBatchBuilder,
    expected: usize,
) -> bool {
    let mut clean = true;
    let ok = scan_flat_object(raw, &mut |k, tok| {
        if let Some(&ci) = col_map.get(k) {
            if builder.cols[ci].len() < expected && !append_json_token(&mut builder.cols[ci], tok) {
                clean = false;
            }
        }
    });
    clean && ok.is_ok()
}

/// Parses one JSON object slice directly into `builder`'s next row, padding missing columns with
/// NULLs and isolating syntax or per-field parse errors via `dlq_mask`.
fn decode_json_object_row(
    raw: &str,
    col_map: &HashMap<&str, usize>,
    builder: &mut RowBatchBuilder,
) {
    let expected = builder.rows + 1;
    let dirty = !scan_json_object_into_row(raw, col_map, builder, expected);
    builder.pad_current_row(dirty);
}

fn write_row_json_object(out: &mut Vec<u8>, rb: &RecordBatch, row: usize) -> Result<(), ConnectorError> {
    let schema = rb.schema();
    out.push(b'{');
    for c in 0..rb.num_columns() {
        if c > 0 { out.push(b','); }
        write_json_escaped_str(out, schema.field(c).name());
        out.push(b':');
        write_arrow_cell_json(out, rb.column(c).as_ref(), row)?;
    }
    out.push(b'}');
    Ok(())
}

/// Flat JSON / JSONL columnar codec (`1 JSON object per Kafka message` or newline-delimited lines).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JsonlCodec;

impl StreamFormatCodec for JsonlCodec {
    fn name(&self) -> &'static str { "jsonl" }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let col_map = build_col_index(target_schema);
        let mut builder = RowBatchBuilder::new(target_schema, records.len())?;
        let mut row_kinds = Vec::with_capacity(records.len());
        let mut max_ts = 0i64;

        for &(raw, ts_ms) in records {
            max_ts = max_ts.max(ts_ms);
            let Ok(text) = std::str::from_utf8(raw) else {
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                row_kinds.push(RowKind::Insert as u8);
                continue;
            };
            let trimmed = text.trim();
            if trimmed.is_empty() {
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                row_kinds.push(RowKind::Insert as u8);
                continue;
            }
            if trimmed.contains('\n') {
                if serde_json::from_str::<serde_json::Value>(trimmed).is_ok() {
                    decode_json_object_row(trimmed, &col_map, &mut builder);
                    row_kinds.push(RowKind::Insert as u8);
                } else {
                    for line in trimmed.lines().map(str::trim).filter(|l| !l.is_empty()) {
                        decode_json_object_row(line, &col_map, &mut builder);
                        row_kinds.push(RowKind::Insert as u8);
                    }
                }
            } else {
                decode_json_object_row(trimmed, &col_map, &mut builder);
                row_kinds.push(RowKind::Insert as u8);
            }
        }
        builder.finish(pipeline_id, table_id, epoch_id, max_ts, None, Some(row_kinds))
    }

    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let rb = &batch.batch.payload;
        let schema = rb.schema();
        let pk_indices: Vec<usize> = pk_columns.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        let mut out = Vec::with_capacity(rb.num_rows());
        for row in 0..rb.num_rows() {
            if !batch.batch.is_row_valid(row) { continue; }
            let key = extract_pk_key_bytes(rb, &pk_indices, row)?;
            let mut payload = Vec::with_capacity(rb.num_columns() * 24);
            write_row_json_object(&mut payload, rb, row)?;
            out.push(EncodedMessage { key, value: Some(payload), timestamp_ms: Some(batch.batch.envelope.watermark_ts) });
        }
        Ok(out)
    }
}

/// Generic / Debezium CDC JSON Envelope codec (`op`, `before`, `after`, `ts_ms`) mapping directly
/// to `+I / -U / +U / -D` `RowKind`s and DBSP `z_weights` (`+1 / -1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CdcJsonCodec {
    pub op_field: String,
    pub before_field: String,
    pub after_field: String,
    pub ts_field: String,
}

impl Default for CdcJsonCodec {
    fn default() -> Self {
        Self { op_field: "op".into(), before_field: "before".into(), after_field: "after".into(), ts_field: "ts_ms".into() }
    }
}

impl StreamFormatCodec for CdcJsonCodec {
    fn name(&self) -> &'static str { "cdc_json" }
    fn supports_cdc_ops(&self) -> bool { true }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let col_map = build_col_index(target_schema);
        let mut builder = RowBatchBuilder::new(target_schema, records.len())?;
        let mut z_weights = Vec::with_capacity(records.len());
        let mut row_kinds = Vec::with_capacity(records.len());
        let mut max_ts = 0i64;

        for &(raw, rec_ts) in records {
            let Ok(text) = std::str::from_utf8(raw) else {
                max_ts = max_ts.max(rec_ts);
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                z_weights.push(1);
                row_kinds.push(RowKind::Insert as u8);
                continue;
            };
            let Ok(env) = scan_cdc_envelope(
                text,
                &self.op_field,
                &self.before_field,
                &self.after_field,
                &self.ts_field,
            ) else {
                max_ts = max_ts.max(rec_ts);
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                z_weights.push(1);
                row_kinds.push(RowKind::Insert as u8);
                continue;
            };
            max_ts = max_ts.max(env.ts_ms.unwrap_or(rec_ts));
            let op = env.op.as_deref().unwrap_or("");
            match op {
                "c" | "r" | "i" | "+I" | "INSERT" | "insert" => {
                    if let Some(after) = env.after {
                        decode_json_object_row(after, &col_map, &mut builder);
                    } else {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                    }
                    z_weights.push(1);
                    row_kinds.push(RowKind::Insert as u8);
                }
                "d" | "-D" | "DELETE" | "delete" => {
                    if let Some(before) = env.before {
                        decode_json_object_row(before, &col_map, &mut builder);
                        z_weights.push(-1);
                        row_kinds.push(RowKind::Delete as u8);
                    } else {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                        z_weights.push(1);
                        row_kinds.push(RowKind::Insert as u8);
                    }
                }
                "u" | "UPDATE" | "update" => match (env.before, env.after) {
                    (Some(before), Some(after)) => {
                        let (before_idx, dlq0) = (builder.rows, builder.dlq_indices.len());
                        decode_json_object_row(before, &col_map, &mut builder);
                        let before_dirty = builder.dlq_indices.len() > dlq0;
                        z_weights.push(-1);
                        row_kinds.push(RowKind::UpdateBefore as u8);
                        let (after_idx, dlq1) = (builder.rows, builder.dlq_indices.len());
                        decode_json_object_row(after, &col_map, &mut builder);
                        let after_dirty = builder.dlq_indices.len() > dlq1;
                        z_weights.push(1);
                        row_kinds.push(RowKind::UpdateAfter as u8);
                        // Isolate half-corrupt (-U, +U) pairs atomically in dlq_mask.
                        if before_dirty && !after_dirty {
                            builder.dlq_indices.push((after_idx, DlqErrorCode::ParseError));
                        } else if after_dirty && !before_dirty {
                            builder.dlq_indices.insert(dlq1, (before_idx, DlqErrorCode::ParseError));
                        }
                    }
                    (None, Some(after)) => {
                        decode_json_object_row(after, &col_map, &mut builder);
                        z_weights.push(1);
                        row_kinds.push(RowKind::UpdateAfter as u8);
                    }
                    _ => {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                        z_weights.push(1);
                        row_kinds.push(RowKind::Insert as u8);
                    }
                },
                "-U" => {
                    if let Some(before) = env.before.or(env.after) {
                        decode_json_object_row(before, &col_map, &mut builder);
                        z_weights.push(-1);
                        row_kinds.push(RowKind::UpdateBefore as u8);
                    } else {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                        z_weights.push(1);
                        row_kinds.push(RowKind::Insert as u8);
                    }
                }
                "+U" => {
                    if let Some(after) = env.after {
                        decode_json_object_row(after, &col_map, &mut builder);
                        z_weights.push(1);
                        row_kinds.push(RowKind::UpdateAfter as u8);
                    } else {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                        z_weights.push(1);
                        row_kinds.push(RowKind::Insert as u8);
                    }
                }
                _ => {
                    builder.push_null_row(Some(DlqErrorCode::ParseError));
                    z_weights.push(1);
                    row_kinds.push(RowKind::Insert as u8);
                }
            }
        }
        builder.finish(pipeline_id, table_id, epoch_id, max_ts, Some(z_weights), Some(row_kinds))
    }

    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let rb = &batch.batch.payload;
        let schema = rb.schema();
        let pk_indices: Vec<usize> = pk_columns.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        let ts = batch.batch.envelope.watermark_ts;
        let n = rb.num_rows();
        let mut out = Vec::with_capacity(n);
        let mut r = 0usize;
        while r < n {
            if !batch.batch.is_row_valid(r) {
                r += 1;
                continue;
            }
            let kind = row_kind_of(batch, r);
            // Pair adjacent (-U, +U) into a single canonical `"op":"u"` CDC envelope.
            if kind == RowKind::UpdateBefore
                && r + 1 < n
                && batch.batch.is_row_valid(r + 1)
                && row_kind_of(batch, r + 1) == RowKind::UpdateAfter
            {
                let key = extract_pk_key_bytes(rb, &pk_indices, r + 1)?;
                let mut buf = Vec::with_capacity(rb.num_columns() * 48);
                self.write_envelope(&mut buf, "u", Some(r), Some(r + 1), rb, ts)?;
                out.push(EncodedMessage { key, value: Some(buf), timestamp_ms: Some(ts) });
                r += 2;
                continue;
            }
            let key = extract_pk_key_bytes(rb, &pk_indices, r)?;
            let mut buf = Vec::with_capacity(rb.num_columns() * 28);
            match kind {
                RowKind::Insert => self.write_envelope(&mut buf, "c", None, Some(r), rb, ts)?,
                RowKind::Delete => self.write_envelope(&mut buf, "d", Some(r), None, rb, ts)?,
                RowKind::UpdateBefore => self.write_envelope(&mut buf, "-U", Some(r), None, rb, ts)?,
                RowKind::UpdateAfter => self.write_envelope(&mut buf, "+U", None, Some(r), rb, ts)?,
            }
            out.push(EncodedMessage { key, value: Some(buf), timestamp_ms: Some(ts) });
            r += 1;
        }
        Ok(out)
    }
}

impl CdcJsonCodec {
    fn write_envelope(
        &self,
        out: &mut Vec<u8>,
        op: &str,
        before_row: Option<usize>,
        after_row: Option<usize>,
        rb: &RecordBatch,
        ts_ms: i64,
    ) -> Result<(), ConnectorError> {
        out.push(b'{');
        write_json_escaped_str(out, &self.op_field);
        out.push(b':');
        write_json_escaped_str(out, op);
        out.push(b',');
        write_json_escaped_str(out, &self.before_field);
        out.push(b':');
        match before_row {
            Some(r) => write_row_json_object(out, rb, r)?,
            None => out.extend_from_slice(b"null"),
        }
        out.push(b',');
        write_json_escaped_str(out, &self.after_field);
        out.push(b':');
        match after_row {
            Some(r) => write_row_json_object(out, rb, r)?,
            None => out.extend_from_slice(b"null"),
        }
        out.push(b',');
        write_json_escaped_str(out, &self.ts_field);
        out.push(b':');
        out.extend_from_slice(ts_ms.to_string().as_bytes());
        out.push(b'}');
        Ok(())
    }
}

fn row_kind_of(batch: &ChangelogBatch, row: usize) -> RowKind {
    if let Some(ref kinds) = batch.row_kinds {
        if let Some(&b) = kinds.get(row) {
            return match b {
                x if x == RowKind::UpdateBefore as u8 => RowKind::UpdateBefore,
                x if x == RowKind::UpdateAfter as u8 => RowKind::UpdateAfter,
                x if x == RowKind::Delete as u8 => RowKind::Delete,
                _ => RowKind::Insert,
            };
        }
    }
    if batch.batch.z_weights.as_ref().and_then(|w| w.get(row)).is_some_and(|&w| w < 0) {
        RowKind::Delete
    } else {
        RowKind::Insert
    }
}
