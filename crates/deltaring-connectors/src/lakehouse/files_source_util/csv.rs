//! Streaming CSV Schema Inference & Bounded Unclosed-Quote Recovery
//! (`deltaring-connectors::lakehouse::files_source_util::csv`).

#![forbid(unsafe_code)]

#[cfg(feature = "formats")]
use std::collections::HashSet;
use std::sync::Arc;

#[cfg(feature = "formats")]
use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
#[cfg(feature = "formats")]
use deltaring_connector::ConnectorError;
#[cfg(feature = "formats")]
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::error::LakehouseError;
#[cfg(feature = "formats")]
use crate::lakehouse::files_hive::{inject_hive_into_delta_batch, parse_hive_path_segments};
#[cfg(feature = "formats")]
use crate::lakehouse::files_source_util::build_file_decode_schema;

fn first_nonempty_csv_line_utf8(raw: &[u8]) -> Result<Option<&str>, LakehouseError> {
    for slice in raw.split(|&b| b == b'\n') {
        let line = slice.strip_suffix(b"\r").unwrap_or(slice);
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        let text = std::str::from_utf8(line)
            .map_err(|_| LakehouseError::InvalidInput("CSV header/first line is not valid UTF-8".into()))?;
        if !text.trim().is_empty() {
            return Ok(Some(text));
        }
    }
    Ok(None)
}

fn parse_csv_row_fields(line: &str, delim: u8) -> Vec<String> {
    let bytes = line.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0usize);
    loop {
        if i >= bytes.len() { out.push(String::new()); break; }
        if bytes[i] == b'"' {
            i += 1;
            let mut cell = String::new();
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') { cell.push('"'); i += 2; }
                    else { i += 1; break; }
                } else {
                    let ch = line[i..].chars().next().unwrap_or('\0');
                    cell.push(ch); i += ch.len_utf8();
                }
            }
            while i < bytes.len() && bytes[i] != delim { i += 1; }
            out.push(cell);
            if i < bytes.len() && bytes[i] == delim { i += 1; continue; }
            break;
        }
        let start = i;
        while i < bytes.len() && bytes[i] != delim { i += 1; }
        out.push(line[start..i].trim().to_string());
        if i < bytes.len() && bytes[i] == delim { i += 1; continue; }
        break;
    }
    out
}

pub(crate) fn infer_csv_schema(raw: &[u8], delim: u8, has_header: bool) -> Result<SchemaRef, LakehouseError> {
    let first = first_nonempty_csv_line_utf8(raw)?
        .ok_or_else(|| LakehouseError::InvalidInput("empty CSV file cannot infer schema".into()))?;
    let cols = parse_csv_row_fields(first, delim);
    let fields: Vec<Field> = if has_header {
        cols.into_iter().enumerate().map(|(i, col)| {
            let clean = col.trim();
            Field::new(if clean.is_empty() { format!("col_{i}") } else { clean.to_string() }, DataType::Utf8View, true)
        }).collect()
    } else {
        (0..cols.len()).map(|i| Field::new(format!("col_{i}"), DataType::Utf8View, true)).collect()
    };
    Ok(Arc::new(Schema::new(fields)))
}

#[cfg(feature = "formats")]
fn csv_present_columns(raw: &[u8], delim: u8, has_header: bool, target: &SchemaRef, hive_key: &str) -> HashSet<String> {
    let Ok(Some(first)) = first_nonempty_csv_line_utf8(raw) else { return HashSet::new() };
    let cols = parse_csv_row_fields(first, delim);
    if has_header {
        return cols.into_iter().map(|c| c.trim().to_string()).collect();
    }
    let hive_cols: HashSet<String> = parse_hive_path_segments(hive_key).into_iter().map(|(k, _)| k).collect();
    let hive_in_target = target.fields().iter().filter(|f| hive_cols.contains(f.name())).count();
    if cols.len() + hive_in_target == target.fields().len() { HashSet::new() }
    else { target.fields().iter().map(|f| f.name().clone()).collect() }
}

#[cfg(feature = "formats")]
fn skip_blank_lines(raw: &[u8], pos: &mut usize) {
    while *pos < raw.len() {
        if raw[*pos] == b'\r' && raw.get(*pos + 1) == Some(&b'\n') { *pos += 2; }
        else if raw[*pos] == b'\n' { *pos += 1; }
        else { break; }
    }
}

#[cfg(feature = "formats")]
enum CsvScanOutcome {
    Record(usize, usize),
    UnclosedQuoteLine(usize, usize),
}

#[cfg(feature = "formats")]
fn scan_one_csv_record(raw: &[u8], pos: &mut usize, single_line_only: bool) -> Option<CsvScanOutcome> {
    skip_blank_lines(raw, pos);
    if *pos >= raw.len() { return None; }
    let start = *pos;
    if single_line_only {
        while *pos < raw.len() && raw[*pos] != b'\n' { *pos += 1; }
        let nl_pos = *pos;
        let end = if nl_pos > start && raw[nl_pos - 1] == b'\r' { nl_pos - 1 } else { nl_pos };
        if *pos < raw.len() { *pos += 1; }
        let quotes = raw[start..end].iter().filter(|&&b| b == b'"').count();
        return Some(if quotes % 2 == 1 {
            CsvScanOutcome::UnclosedQuoteLine(start, end)
        } else {
            CsvScanOutcome::Record(start, end)
        });
    }
    let (mut in_quotes, mut first_nl) = (false, None::<usize>);
    while *pos < raw.len() {
        let b = raw[*pos];
        if b == b'"' {
            if in_quotes && raw.get(*pos + 1) == Some(&b'"') { *pos += 2; continue; }
            in_quotes = !in_quotes; *pos += 1; continue;
        }
        if b == b'\n' {
            if !in_quotes {
                let end = if *pos > start && raw[*pos - 1] == b'\r' { *pos - 1 } else { *pos };
                *pos += 1;
                return Some(CsvScanOutcome::Record(start, end));
            }
            if first_nl.is_none() { first_nl = Some(*pos); }
        }
        *pos += 1;
    }
    if in_quotes {
        let nl_pos = first_nl.unwrap_or(raw.len());
        let end = if nl_pos > start && raw[nl_pos - 1] == b'\r' { nl_pos - 1 } else { nl_pos };
        *pos = (nl_pos + 1).min(raw.len());
        return Some(CsvScanOutcome::UnclosedQuoteLine(start, end));
    }
    let end = if *pos > start && raw[*pos - 1] == b'\r' { *pos - 1 } else { *pos };
    Some(CsvScanOutcome::Record(start, end))
}

#[cfg(feature = "formats")]
fn make_unclosed_quote_dlq_batch(
    decode_schema: &SchemaRef,
    pipeline_id: u32,
    split_id: u64,
) -> Result<DeltaBatch, ConnectorError> {
    let nullable_schema = Arc::new(Schema::new_with_metadata(
        decode_schema
            .fields()
            .iter()
            .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
            .collect::<Vec<_>>(),
        decode_schema.metadata().clone(),
    ));
    let cols: Vec<ArrayRef> = nullable_schema
        .fields()
        .iter()
        .map(|f| new_null_array(f.data_type(), 1))
        .collect();
    let batch = RecordBatch::try_new_with_options(
        nullable_schema,
        cols,
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let mut dlq = LazyDlqBuilder::new(1);
    dlq.mark_dirty(0, DlqErrorCode::ParseError);
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pipeline_id, 1, 0, split_id + 1, 0, 1, 1);
    let mut db = DeltaBatch::try_new(env, batch, mask, None)?;
    db.dlq_entries = entries;
    Ok(db)
}

#[cfg(feature = "formats")]
pub(crate) struct ActiveCsvFile {
    hive_key: String, raw: Vec<u8>, offset: usize, header_line: Vec<u8>,
    delimiter: u8, has_header: bool, null_literal: Option<String>,
    decode_schema: SchemaRef, inject_hive: bool,
    eof_unclosed_hits: u32, pending_dlq: bool,
}

#[cfg(feature = "formats")]
impl ActiveCsvFile {
    pub(crate) fn open(
        hive_key: String, raw: Vec<u8>, delimiter: u8, has_header: bool,
        null_literal: Option<String>, target_schema: &SchemaRef, infer_hive_partitions: bool,
    ) -> Self {
        let (decode_schema, inject_hive) = if infer_hive_partitions {
            build_file_decode_schema(
                target_schema, &hive_key,
                &csv_present_columns(&raw, delimiter, has_header, target_schema, &hive_key),
            )
        } else { (Arc::clone(target_schema), false) };
        let mut offset = 0usize;
        let header_line = if has_header {
            match scan_one_csv_record(&raw, &mut offset, false) {
                Some(CsvScanOutcome::Record(s, e) | CsvScanOutcome::UnclosedQuoteLine(s, e)) => raw[s..e].to_vec(),
                None => Vec::new(),
            }
        } else { Vec::new() };
        Self {
            hive_key, raw, offset, header_line, delimiter, has_header, null_literal,
            decode_schema, inject_hive, eof_unclosed_hits: 0, pending_dlq: false,
        }
    }

    pub(crate) fn next_chunk(
        &mut self, batch_size: usize, pipeline_id: u32, split_id: u64, target_schema: &SchemaRef,
    ) -> Result<Option<DeltaBatch>, ConnectorError> {
        use crate::formats::{CsvCodec, StreamFormatCodec};
        loop {
            if self.pending_dlq {
                self.pending_dlq = false;
                let mut db = make_unclosed_quote_dlq_batch(&self.decode_schema, pipeline_id, split_id)?;
                if self.inject_hive { db = inject_hive_into_delta_batch(db, &self.hive_key, target_schema)?; }
                return Ok(Some(db));
            }
            skip_blank_lines(&self.raw, &mut self.offset);
            if self.offset >= self.raw.len() { return Ok(None); }
            let (chunk_start, mut chunk_end, mut rows) = (self.offset, self.offset, 0usize);
            while rows < batch_size.max(1) {
                let single_line = self.eof_unclosed_hits >= 2;
                match scan_one_csv_record(&self.raw, &mut self.offset, single_line) {
                    Some(CsvScanOutcome::Record(_, _)) => {
                        chunk_end = self.offset;
                        rows += 1;
                    }
                    Some(CsvScanOutcome::UnclosedQuoteLine(_, _)) => {
                        self.eof_unclosed_hits = self.eof_unclosed_hits.saturating_add(1);
                        if rows == 0 {
                            let mut db = make_unclosed_quote_dlq_batch(&self.decode_schema, pipeline_id, split_id)?;
                            if self.inject_hive { db = inject_hive_into_delta_batch(db, &self.hive_key, target_schema)?; }
                            return Ok(Some(db));
                        }
                        self.pending_dlq = true;
                        break;
                    }
                    None => break,
                }
            }
            if rows == 0 { return Ok(None); }
            let body_slice = &self.raw[chunk_start..chunk_end];
            let chunk_buf: Vec<u8>;
            let payload: &[u8] = if self.has_header && !self.header_line.is_empty() {
                let mut buf = Vec::with_capacity(self.header_line.len() + 1 + body_slice.len());
                buf.extend_from_slice(&self.header_line);
                buf.push(b'\n');
                buf.extend_from_slice(body_slice);
                chunk_buf = buf;
                &chunk_buf
            } else { body_slice };
            let codec = CsvCodec {
                delimiter: self.delimiter, quote: b'"', escape: None,
                has_header: self.has_header && !self.header_line.is_empty(),
                null_literal: self.null_literal.clone(),
            };
            let mut db = codec.decode_batch(&[(payload, 0)], &self.decode_schema, pipeline_id, 1, split_id + 1)?.batch;
            if db.num_rows() == 0 { continue; }
            if self.inject_hive { db = inject_hive_into_delta_batch(db, &self.hive_key, target_schema)?; }
            return Ok(Some(db));
        }
    }
}

#[cfg(all(test, feature = "formats"))]
mod tests {
    use super::*;
    use arrow_array::Int64Array;

    #[test]
    fn r6_rl_5_single_line_only_isolates_odd_quote_and_keeps_valid_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, false),
        ]));
        let raw = b"id,name\n\"odd_bad,x\n10,\"a\"\"b\"\n20,ok\n".to_vec();
        let mut f = ActiveCsvFile::open(String::new(), raw, b',', true, None, &schema, false);
        f.eof_unclosed_hits = 2; // Force `single_line_only = true` branch.

        let mut dlq_rows = 0usize;
        let mut valid_ids = Vec::new();
        while let Some(db) = f.next_chunk(16, 1, 0, &schema).unwrap() {
            let ids = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..db.payload.num_rows() {
                if db.dlq_mask.as_ref().is_some_and(|m| m.value(r)) {
                    assert!(db.payload.schema().field(0).is_nullable());
                    assert!(db.payload.schema().field(1).is_nullable());
                    dlq_rows += 1;
                } else {
                    valid_ids.push(ids.value(r));
                }
            }
        }
        assert_eq!(dlq_rows, 1);
        assert_eq!(valid_ids, vec![10, 20]);
    }
}
