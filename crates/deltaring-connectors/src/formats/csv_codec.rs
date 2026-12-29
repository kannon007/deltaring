//! Pure Safe-Rust RFC 4180 CSV Columnar Codec (`formats::csv_codec`).
//!
//! Pairs strict per-record boundary framing (preserving `r6_rl_5` unclosed-quote single-row
//! `dlq_mask` isolation, bare mid-field quote rejection, and trailing-garbage rejection) with
//! `csv_core::Reader` DFA unescaping.

use arrow_schema::SchemaRef;
use csv_core::{ReadRecordResult, Reader, ReaderBuilder};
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
        Self { delimiter: b',', quote: b'"', escape: None, has_header: false, null_literal: None }
    }
}

impl CsvCodec {
    /// Rejects non-ASCII `delimiter`, `quote`, or `escape` bytes which could split multi-byte UTF-8 codepoints.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        for (label, byte) in [("delimiter", self.delimiter), ("quote", self.quote)] {
            if !byte.is_ascii() {
                return Err(ConnectorError::InvalidInput(format!(
                    "CSV {label} byte 0x{byte:02X} must be ASCII (0..=127)"
                )));
            }
        }
        if let Some(esc) = self.escape.filter(|b| !b.is_ascii()) {
            return Err(ConnectorError::InvalidInput(format!(
                "CSV escape byte 0x{esc:02X} must be ASCII (0..=127)"
            )));
        }
        Ok(())
    }

    fn skip_to_next_line(bytes: &[u8], pos: &mut usize) {
        while *pos < bytes.len() && bytes[*pos] != b'\n' {
            *pos += 1;
        }
        if *pos < bytes.len() {
            *pos += 1;
        }
    }

    /// Frames one RFC 4180 record, isolating unclosed quotes, bare mid-field quotes, and
    /// trailing characters after closing quotes to a single line for `dlq_mask` recovery.
    fn frame_record(&self, bytes: &[u8], pos: &mut usize) -> Result<usize, ()> {
        let (mut in_quotes, mut field_start, mut after_quote) = (false, true, false);
        let mut first_nl: Option<usize> = None;
        while *pos < bytes.len() {
            let b = bytes[*pos];
            if in_quotes {
                if b == b'\n' && first_nl.is_none() {
                    first_nl = Some(*pos);
                }
                if self.escape.is_some_and(|e| e != self.quote && b == e) && *pos + 1 < bytes.len() {
                    *pos += 2;
                    continue;
                }
                if b == self.quote {
                    if bytes.get(*pos + 1) == Some(&self.quote) {
                        *pos += 2;
                        continue;
                    }
                    in_quotes = false;
                    after_quote = true;
                    *pos += 1;
                    continue;
                }
                *pos += 1;
            } else if after_quote {
                if b == self.delimiter {
                    after_quote = false;
                    field_start = true;
                    *pos += 1;
                } else if b == b'\r' && bytes.get(*pos + 1) == Some(&b'\n') {
                    let end = *pos;
                    *pos += 2;
                    return Ok(end);
                } else if b == b'\n' {
                    let end = *pos;
                    *pos += 1;
                    return Ok(end);
                } else {
                    Self::skip_to_next_line(bytes, pos);
                    return Err(());
                }
            } else if field_start && b == self.quote {
                in_quotes = true;
                field_start = false;
                *pos += 1;
            } else if b == self.quote {
                Self::skip_to_next_line(bytes, pos);
                return Err(());
            } else if b == self.delimiter {
                field_start = true;
                *pos += 1;
            } else if b == b'\r' && bytes.get(*pos + 1) == Some(&b'\n') {
                let end = *pos;
                *pos += 2;
                return Ok(end);
            } else if b == b'\n' || b == b'\r' {
                let end = *pos;
                *pos += 1;
                return Ok(end);
            } else {
                field_start = false;
                *pos += 1;
            }
        }
        if in_quotes {
            *pos = first_nl.map_or(bytes.len(), |nl| nl + 1);
            return Err(());
        }
        Ok(bytes.len())
    }

    fn decode_framed_record(
        rdr: &mut Reader,
        slice: &[u8],
        out: &mut Vec<u8>,
        ends: &mut Vec<usize>,
    ) -> Result<Vec<String>, ()> {
        if out.len() < slice.len().max(16) {
            out.resize(slice.len().max(16), 0);
        }
        let (mut in_pos, mut out_pos, mut end_pos) = (0usize, 0usize, 0usize);
        let mut need_flush = false;
        loop {
            let (res, nin, nout, nend) =
                rdr.read_record(&slice[in_pos..], &mut out[out_pos..], &mut ends[end_pos..]);
            in_pos += nin;
            out_pos += nout;
            end_pos += nend;
            match res {
                ReadRecordResult::OutputFull => out.resize(out.len() * 2, 0),
                ReadRecordResult::OutputEndsFull => ends.resize(ends.len() * 2, 0),
                ReadRecordResult::InputEmpty if in_pos < slice.len() => {}
                ReadRecordResult::InputEmpty => {
                    need_flush = true;
                    break;
                }
                ReadRecordResult::Record | ReadRecordResult::End => break,
            }
        }
        if need_flush {
            loop {
                let (res, _, nout, nend) =
                    rdr.read_record(&[], &mut out[out_pos..], &mut ends[end_pos..]);
                out_pos += nout;
                end_pos += nend;
                match res {
                    ReadRecordResult::OutputFull => out.resize(out.len() * 2, 0),
                    ReadRecordResult::OutputEndsFull => ends.resize(ends.len() * 2, 0),
                    ReadRecordResult::Record | ReadRecordResult::End | ReadRecordResult::InputEmpty => break,
                }
            }
        }
        let mut fields = Vec::with_capacity(end_pos);
        let mut start = 0usize;
        for &end in &ends[..end_pos] {
            fields.push(std::str::from_utf8(&out[start..end]).map_err(|_| ())?.to_string());
            start = end;
        }
        Ok(fields)
    }

    /// Splits a multi-row CSV buffer into individual logical records (respecting quoted newlines).
    fn parse_rows(&self, text: &str) -> Vec<Result<Vec<String>, ()>> {
        let bytes = text.as_bytes();
        let mut rdr = ReaderBuilder::new()
            .delimiter(self.delimiter)
            .quote(self.quote)
            .escape(self.escape)
            .double_quote(true)
            .build();
        let (mut out, mut ends) = (vec![0u8; 128], vec![0usize; 32]);
        let (mut pos, mut rows) = (0usize, Vec::new());
        while pos < bytes.len() {
            if bytes[pos] == b'\r' && bytes.get(pos + 1) == Some(&b'\n') {
                pos += 2;
                continue;
            }
            if bytes[pos] == b'\n' {
                pos += 1;
                continue;
            }
            let start = pos;
            match self.frame_record(bytes, &mut pos) {
                Ok(end) => rows.push(Self::decode_framed_record(&mut rdr, &bytes[start..end], &mut out, &mut ends)),
                Err(()) => rows.push(Err(())),
            }
        }
        rows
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
                    col_map = Some(hdr.iter().map(|h| target_schema.index_of(h.trim()).ok()).collect());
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
                                if self.is_null_token(cell.as_str()) {
                                    builder.cols[ci].append_null();
                                } else if !builder.cols[ci].append_str(cell.as_str()) {
                                    dirty = true;
                                }
                            }
                        }
                    }
                } else {
                    for (ci, cell) in fields.iter().enumerate() {
                        if self.is_null_token(cell.as_str()) {
                            builder.cols[ci].append_null();
                        } else if !builder.cols[ci].append_str(cell.as_str()) {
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
