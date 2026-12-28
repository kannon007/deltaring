//! Zero-Dependency Pure Safe-Rust RFC 4180 CSV Columnar Codec (`formats::csv_codec`).
//!
//! Supports configurable delimiter, quoting, optional escape character, header-row column remapping,
//! null literal, zero-copy `Cow::Borrowed` unquoted fields, and strict 1-bit `dlq_mask` isolation
//! on malformed UTF-8, unclosed quotes, arity mismatches, or per-cell parse failures.

use std::borrow::Cow;

use arrow_schema::SchemaRef;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use deltaring_core::DlqErrorCode;

use super::columnar::{write_arrow_cell_text, RowBatchBuilder};
use super::{extract_pk_key_bytes, EncodedMessage, StreamFormatCodec};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvCodec {
    pub delimiter: u8,
    pub quote: u8,
    pub escape: Option<u8>,
    pub has_header: bool,
    pub null_literal: Option<String>,
}

impl Default for CsvCodec {
    fn default() -> Self {
        Self {
            delimiter: b',',
            quote: b'"',
            escape: None,
            has_header: false,
            null_literal: None,
        }
    }
}

impl CsvCodec {
    /// Rejects non-ASCII `delimiter`, `quote`, or `escape` bytes which could split multi-byte UTF-8 codepoints.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if !self.delimiter.is_ascii() {
            return Err(ConnectorError::InvalidInput(format!(
                "CSV delimiter byte 0x{:02X} must be ASCII (0..=127)",
                self.delimiter
            )));
        }
        if !self.quote.is_ascii() {
            return Err(ConnectorError::InvalidInput(format!(
                "CSV quote byte 0x{:02X} must be ASCII (0..=127)",
                self.quote
            )));
        }
        if let Some(esc) = self.escape {
            if !esc.is_ascii() {
                return Err(ConnectorError::InvalidInput(format!(
                    "CSV escape byte 0x{:02X} must be ASCII (0..=127)",
                    esc
                )));
            }
        }
        Ok(())
    }

    /// Splits a multi-row CSV buffer into individual logical records (respecting quoted newlines).
    fn parse_rows<'a>(&self, text: &'a str) -> Vec<Result<Vec<Cow<'a, str>>, ()>> {
        let bytes = text.as_bytes();
        let mut pos = 0usize;
        let mut rows = Vec::new();
        while pos < bytes.len() {
            if bytes[pos] == b'\r' && bytes.get(pos + 1) == Some(&b'\n') {
                pos += 2;
                continue;
            }
            if bytes[pos] == b'\n' {
                pos += 1;
                continue;
            }
            rows.push(self.parse_one_record(text, bytes, &mut pos));
        }
        rows
    }

    fn parse_one_record<'a>(
        &self,
        text: &'a str,
        bytes: &'a [u8],
        pos: &mut usize,
    ) -> Result<Vec<Cow<'a, str>>, ()> {
        let mut fields = Vec::new();
        loop {
            if *pos >= bytes.len() {
                fields.push(Cow::Borrowed(""));
                return Ok(fields);
            }
            if bytes[*pos] == self.quote {
                *pos += 1;
                let start = *pos;
                let mut owned: Option<String> = None;
                let mut closed = false;
                let mut first_nl: Option<usize> = None;
                while *pos < bytes.len() {
                    let b = bytes[*pos];
                    if b == b'\n' && first_nl.is_none() {
                        first_nl = Some(*pos);
                    }
                    if let Some(esc) = self.escape {
                        if b == esc && *pos + 1 < bytes.len() {
                            let buf = owned.get_or_insert_with(|| text[start..*pos].to_string());
                            *pos += 1;
                            let ch = text[*pos..].chars().next().ok_or(())?;
                            buf.push(ch);
                            *pos += ch.len_utf8();
                            continue;
                        }
                    }
                    if b == self.quote {
                        if bytes.get(*pos + 1) == Some(&self.quote) {
                            let buf = owned.get_or_insert_with(|| text[start..*pos].to_string());
                            buf.push(self.quote as char);
                            *pos += 2;
                            continue;
                        }
                        let end = *pos;
                        *pos += 1;
                        fields.push(match owned {
                            Some(s) => Cow::Owned(s),
                            None => Cow::Borrowed(&text[start..end]),
                        });
                        closed = true;
                        break;
                    }
                    let ch = text[*pos..].chars().next().ok_or(())?;
                    if let Some(ref mut buf) = owned {
                        buf.push(ch);
                    }
                    *pos += ch.len_utf8();
                }
                if !closed {
                    // Rewind to the line after the opening line so subsequent records stay isolated.
                    *pos = first_nl.map_or(bytes.len(), |nl| nl + 1);
                    return Err(());
                }
                match bytes.get(*pos).copied() {
                    Some(b) if b == self.delimiter => {
                        *pos += 1;
                        continue;
                    }
                    Some(b'\r') if bytes.get(*pos + 1) == Some(&b'\n') => {
                        *pos += 2;
                        return Ok(fields);
                    }
                    Some(b'\n') => {
                        *pos += 1;
                        return Ok(fields);
                    }
                    None => return Ok(fields),
                    _ => {
                        while *pos < bytes.len() && bytes[*pos] != b'\n' {
                            *pos += 1;
                        }
                        if *pos < bytes.len() {
                            *pos += 1;
                        }
                        return Err(());
                    }
                }
            } else {
                let start = *pos;
                while *pos < bytes.len()
                    && bytes[*pos] != self.delimiter
                    && bytes[*pos] != b'\n'
                    && bytes[*pos] != b'\r'
                {
                    if bytes[*pos] == self.quote {
                        while *pos < bytes.len() && bytes[*pos] != b'\n' {
                            *pos += 1;
                        }
                        if *pos < bytes.len() {
                            *pos += 1;
                        }
                        return Err(());
                    }
                    *pos += 1;
                }
                fields.push(Cow::Borrowed(&text[start..*pos]));
                match bytes.get(*pos).copied() {
                    Some(b) if b == self.delimiter => {
                        *pos += 1;
                        continue;
                    }
                    Some(b'\r') if bytes.get(*pos + 1) == Some(&b'\n') => {
                        *pos += 2;
                        return Ok(fields);
                    }
                    Some(b'\n') => {
                        *pos += 1;
                        return Ok(fields);
                    }
                    Some(b'\r') => {
                        *pos += 1;
                        return Ok(fields);
                    }
                    None => return Ok(fields),
                    _ => return Err(()),
                }
            }
        }
    }

    fn is_null_token(&self, cell: &str) -> bool {
        match &self.null_literal {
            Some(lit) => cell == lit.as_str(),
            None => cell.is_empty(),
        }
    }

    fn write_csv_cell(&self, out: &mut Vec<u8>, cell: &str) {
        let needs_quote = cell.as_bytes().iter().any(|&b| {
            b == self.delimiter || b == self.quote || b == b'\n' || b == b'\r'
        });
        if !needs_quote {
            out.extend_from_slice(cell.as_bytes());
            return;
        }
        out.push(self.quote);
        for &b in cell.as_bytes() {
            if b == self.quote {
                out.push(self.quote);
            }
            out.push(b);
        }
        out.push(self.quote);
    }
}

impl StreamFormatCodec for CsvCodec {
    fn name(&self) -> &'static str {
        "csv"
    }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        self.validate()?;
        let mut builder = RowBatchBuilder::new(target_schema, records.len())?;
        let mut row_kinds = Vec::with_capacity(records.len());
        let mut max_ts = 0i64;
        let ncols = target_schema.fields().len();

        for &(raw, ts_ms) in records {
            max_ts = max_ts.max(ts_ms);
            let Ok(text) = std::str::from_utf8(raw) else {
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                row_kinds.push(RowKind::Insert as u8);
                continue;
            };
            let parsed = self.parse_rows(text);
            if parsed.is_empty() || text.trim().is_empty() {
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                row_kinds.push(RowKind::Insert as u8);
                continue;
            }
            let mut col_map: Option<Vec<Option<usize>>> = None;
            let mut start_idx = 0usize;
            if self.has_header {
                if let Ok(hdr) = &parsed[0] {
                    let map: Vec<Option<usize>> = hdr
                        .iter()
                        .map(|h| target_schema.index_of(h.trim()).ok())
                        .collect();
                    col_map = Some(map);
                    start_idx = 1;
                }
            }
            for rec_res in parsed.into_iter().skip(start_idx) {
                let Ok(fields) = rec_res else {
                    builder.push_null_row(Some(DlqErrorCode::ParseError));
                    row_kinds.push(RowKind::Insert as u8);
                    continue;
                };
                if col_map.is_none() && fields.len() != ncols {
                    builder.push_null_row(Some(DlqErrorCode::ParseError));
                    row_kinds.push(RowKind::Insert as u8);
                    continue;
                }
                let mut dirty = false;
                let expected = builder.rows + 1;
                if let Some(ref map) = col_map {
                    if fields.len() != map.len() {
                        builder.push_null_row(Some(DlqErrorCode::ParseError));
                        row_kinds.push(RowKind::Insert as u8);
                        continue;
                    }
                    for (fi, cell) in fields.iter().enumerate() {
                        if let Some(ci) = map[fi] {
                            if builder.cols[ci].len() < expected {
                                if self.is_null_token(cell.as_ref()) {
                                    builder.cols[ci].append_null();
                                } else if !builder.cols[ci].append_str(cell.as_ref()) {
                                    dirty = true;
                                }
                            }
                        }
                    }
                } else {
                    for (ci, cell) in fields.iter().enumerate() {
                        if self.is_null_token(cell.as_ref()) {
                            builder.cols[ci].append_null();
                        } else if !builder.cols[ci].append_str(cell.as_ref()) {
                            dirty = true;
                        }
                    }
                }
                builder.pad_current_row(dirty);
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
        self.validate()?;
        let rb = &batch.batch.payload;
        let schema = rb.schema();
        let pk_indices: Vec<usize> = pk_columns
            .iter()
            .filter_map(|pk| schema.index_of(pk).ok())
            .collect();
        let null_str = self.null_literal.as_deref().unwrap_or("");
        let mut out = Vec::with_capacity(rb.num_rows());
        let mut cell_buf = String::new();
        for row in 0..rb.num_rows() {
            if !batch.batch.is_row_valid(row) {
                continue;
            }
            let key = extract_pk_key_bytes(rb, &pk_indices, row)?;
            let mut line = Vec::with_capacity(rb.num_columns() * 12);
            for c in 0..rb.num_columns() {
                if c > 0 {
                    line.push(self.delimiter);
                }
                cell_buf.clear();
                let non_null = write_arrow_cell_text(&mut cell_buf, rb.column(c).as_ref(), row)?;
                if non_null {
                    self.write_csv_cell(&mut line, &cell_buf);
                } else {
                    line.extend_from_slice(null_str.as_bytes());
                }
            }
            out.push(EncodedMessage {
                key,
                value: Some(line),
                timestamp_ms: Some(batch.batch.envelope.watermark_ts),
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn r6_rl_5_unclosed_quote_isolates_row_one_and_preserves_row_two() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("val", DataType::Utf8View, true),
        ]));
        let codec = CsvCodec::default();
        let buf = b"\"unclosed,bad\n2,good\n";
        let cb = codec.decode_batch(&[(buf.as_slice(), 100)], &schema, 1, 1, 1).unwrap();
        assert_eq!(cb.batch.num_rows(), 2);
        assert_eq!(cb.batch.dlq_count(), 1);
        assert!(!cb.batch.is_row_valid(0));
        assert!(cb.batch.is_row_valid(1));
        assert_eq!(cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(1), 2);
        assert_eq!(cb.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "good");
    }
}
