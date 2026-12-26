//! True Streaming ClickHouse HTTP `ArrowStream` Reader (`clickhouse::stream_read`).
//!
//! Streams the HTTP response body directly from `ureq` `.into_body().into_reader()` through
//! `BufReader` into `arrow_ipc::reader::StreamReader` with zero whole-response `Vec<u8>`
//! buffering (O(batch) memory), multi-endpoint failover, and same-origin 307/308 redirect guards.

#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader, Read};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Schema, SchemaRef};

use crate::clickhouse::{normalize_clickhouse_arrow_batch_for_schema, ClickHouseHttpClient};
use crate::error::LakehouseError;
use crate::http_sync::{parse_http_url, resolve_redirect_url, validate_followup_url};

const STREAM_BUF_BYTES: usize = 64 * 1024;
const MAX_ERROR_BODY_BYTES: u64 = 64 * 1024;
const MAX_STREAM_REDIRECTS: u8 = 4;

fn schema_has_binary(schema: &Schema) -> bool {
    schema.fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
        )
    })
}

/// Streaming iterator yielding normalized Arrow [`RecordBatch`]es directly from a live
/// ClickHouse `FORMAT ArrowStream` HTTP response without buffering the whole payload.
pub struct ClickHouseArrowStreamIter {
    reader: Option<StreamReader<BufReader<Box<dyn Read + Send>>>>,
    target_schema: Option<SchemaRef>,
    done: bool,
}

impl ClickHouseArrowStreamIter {
    fn empty() -> Self {
        Self { reader: None, target_schema: None, done: true }
    }
}

impl Iterator for ClickHouseArrowStreamIter {
    type Item = Result<RecordBatch, LakehouseError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let Some(reader) = self.reader.as_mut() else {
            self.done = true;
            return None;
        };
        loop {
            match reader.next() {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    match normalize_clickhouse_arrow_batch_for_schema(&batch, self.target_schema.as_ref()) {
                        Ok(norm) => return Some(Ok(norm)),
                        Err(e) => {
                            self.done = true;
                            self.reader = None;
                            return Some(Err(e));
                        }
                    }
                }
                Some(Err(e)) => {
                    self.done = true;
                    self.reader = None;
                    return Some(Err(LakehouseError::Transport(format!(
                        "ArrowStream decode batch: {e}"
                    ))));
                }
                None => {
                    self.done = true;
                    self.reader = None;
                    return None;
                }
            }
        }
    }
}

fn read_bounded_error_body(resp: ureq::http::Response<ureq::Body>) -> String {
    let mut buf = Vec::new();
    let mut reader = resp.into_body().into_reader().take(MAX_ERROR_BODY_BYTES);
    let _ = reader.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

impl ClickHouseHttpClient {
    fn post_streaming_once(
        &self,
        url: &str,
        body: &[u8],
    ) -> Result<ureq::http::Response<ureq::Body>, LakehouseError> {
        let origin = parse_http_url(url)?;
        let mut parsed = origin.clone();
        for hop in 0..=MAX_STREAM_REDIRECTS {
            let norm_url = format!(
                "{}://{}{}",
                parsed.scheme.as_str(),
                parsed.host_header,
                parsed.path_and_query
            );
            if let Some(ref tls) = self.http.config().tls {
                tls.validate_for_http_url("http", &norm_url)
                    .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
            }
            let mut req = self
                .stream_agent
                .post(&norm_url)
                .header("Content-Type", "text/plain; charset=utf-8")
                .header("X-ClickHouse-User", self.user.as_str())
                .header("X-ClickHouse-Database", self.database.as_str());
            if !self.password.is_empty() {
                req = req.header("X-ClickHouse-Key", self.password.as_str());
            }
            let resp = req
                .send(body)
                .map_err(|e| LakehouseError::Transport(e.to_string()))?;
            let status = resp.status().as_u16();
            if matches!(status, 307 | 308) && hop < MAX_STREAM_REDIRECTS {
                let loc = resp
                    .headers()
                    .get("location")
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        LakehouseError::Transport(format!("HTTP {status} missing Location header"))
                    })?;
                let next_raw = resolve_redirect_url(&parsed, loc)?;
                parsed = validate_followup_url(
                    &origin,
                    &parsed,
                    &next_raw,
                    false,
                    "ClickHouse stream redirect",
                )?;
                drop(resp.into_body());
                continue;
            }
            return Ok(resp);
        }
        Err(LakehouseError::Transport("exceeded max HTTP redirects".into()))
    }

    /// Executes `sql` with `FORMAT ArrowStream` and returns a true streaming iterator over
    /// normalized Arrow [`RecordBatch`]es directly from the HTTP response socket (O(batch) RAM).
    pub fn query_arrow_stream_iter(
        &mut self,
        sql: &str,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        self.query_arrow_stream_iter_inner(sql, None)
    }

    /// Schema-aware streaming `FORMAT ArrowStream` query. Switches
    /// `output_format_arrow_string_as_string=0` ONLY when `target_schema` contains binary types
    /// (preserving ClickHouse 22.8 UTF-8 compatibility for non-binary tables and across fallbacks).
    pub fn query_arrow_stream_iter_for_schema(
        &mut self,
        sql: &str,
        target_schema: &SchemaRef,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        self.query_arrow_stream_iter_inner(sql, Some(Arc::clone(target_schema)))
    }

    /// Schema-aware `FORMAT ArrowStream` query collecting all normalized [`RecordBatch`]es.
    pub fn query_arrow_stream_for_schema(
        &mut self,
        sql: &str,
        target_schema: &SchemaRef,
    ) -> Result<Vec<RecordBatch>, LakehouseError> {
        self.query_arrow_stream_iter_for_schema(sql, target_schema)?.collect()
    }

    /// Schema-aware streaming `FORMAT ArrowStream` query with `SETTINGS max_block_size = <bs>`.
    pub fn query_arrow_stream_iter_with_block_size_for_schema(
        &mut self,
        sql: &str,
        max_block_size: usize,
        target_schema: &SchemaRef,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        let bs = max_block_size.max(1);
        let trimmed = sql.trim().trim_end_matches(';').trim_end();
        let sql_with_settings = format!("{trimmed} SETTINGS max_block_size = {bs}");
        self.query_arrow_stream_iter_inner(&sql_with_settings, Some(Arc::clone(target_schema)))
    }

    fn query_arrow_stream_iter_inner(
        &mut self,
        sql: &str,
        target_schema: Option<SchemaRef>,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        let full = format!("{sql} FORMAT ArrowStream");
        let sas = if target_schema.as_deref().is_some_and(schema_has_binary) {
            '0'
        } else {
            '1'
        };
        let use_comp_param = !self.arrow_compression_unsupported
            && self.cached_caps.is_none_or(|c| c.supports_arrow_compression_setting());
        let suffix = if use_comp_param {
            format!(
                "/?output_format_arrow_compression_method=none&output_format_arrow_string_as_string={sas}"
            )
        } else {
            format!("/?output_format_arrow_string_as_string={sas}")
        };
        match self.query_arrow_stream_iter_with_suffix(&full, &suffix, target_schema.clone()) {
            Err(LakehouseError::Transport(ref msg))
                if use_comp_param
                    && msg.contains("output_format_arrow_compression_method")
                    && (msg.contains("Unknown setting") || msg.contains("UNKNOWN_SETTING")) =>
            {
                self.arrow_compression_unsupported = true;
                let fallback = format!("/?output_format_arrow_string_as_string={sas}");
                self.query_arrow_stream_iter_with_suffix(&full, &fallback, target_schema)
            }
            other => other,
        }
    }

    fn query_arrow_stream_iter_with_suffix(
        &mut self,
        full_sql: &str,
        suffix: &str,
        target_schema: Option<SchemaRef>,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        let count = self.endpoints.len();
        let mut last_err = None;

        for step in 0..count {
            let idx = (self.active_idx + step) % count;
            let url = format!("{}{suffix}", self.endpoints[idx]);
            match self.post_streaming_once(&url, full_sql.as_bytes()) {
                Ok(resp) if resp.status().as_u16() == 200 => {
                    self.active_idx = idx;
                    let raw_reader: Box<dyn Read + Send> =
                        Box::new(resp.into_body().into_reader());
                    let mut buf_reader = BufReader::with_capacity(STREAM_BUF_BYTES, raw_reader);
                    let first = buf_reader.fill_buf().map_err(|e| {
                        LakehouseError::Transport(format!("ArrowStream read init: {e}"))
                    })?;
                    if first.is_empty() {
                        return Ok(ClickHouseArrowStreamIter::empty());
                    }
                    let sr = StreamReader::try_new(buf_reader, None).map_err(|e| {
                        LakehouseError::Transport(format!("ArrowStream decode init: {e}"))
                    })?;
                    return Ok(ClickHouseArrowStreamIter {
                        reader: Some(sr),
                        target_schema,
                        done: false,
                    });
                }
                Ok(resp) if resp.status().as_u16() >= 500 && step + 1 < count => {
                    let st = resp.status().as_u16();
                    let msg = read_bounded_error_body(resp);
                    last_err = Some(LakehouseError::Transport(format!(
                        "ClickHouse HTTP {st}: {msg}"
                    )));
                    continue;
                }
                Ok(resp) => {
                    let st = resp.status().as_u16();
                    let msg = read_bounded_error_body(resp);
                    return Err(LakehouseError::Transport(format!(
                        "ClickHouse HTTP {st}: {msg}"
                    )));
                }
                Err(e) if step + 1 < count => {
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            LakehouseError::Transport("all ClickHouse endpoints failed".into())
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    use arrow_array::{Int64Array, StringArray, StringViewArray};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::clickhouse::ClickHouseClientConfig;

    fn drain_post_req(s: &mut std::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut hdr_end = None;
        let mut buf = [0u8; 4096];
        while hdr_end.is_none() {
            let n = s.read(&mut buf).unwrap();
            raw.extend_from_slice(&buf[..n]);
            hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
        }
        let end = hdr_end.unwrap();
        let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
        let clen: usize = hdr
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse().ok())
            })
            .unwrap_or(0);
        while raw.len() < end + clen {
            let n = s.read(&mut buf).unwrap();
            raw.extend_from_slice(&buf[..n]);
        }
        String::from_utf8_lossy(&raw[end..end + clen]).into_owned()
    }

    #[test]
    fn streaming_arrow_reader_decodes_chunked_multi_batch_and_handles_empty_and_failover() {
        let bad = TcpListener::bind("127.0.0.1:0").unwrap();
        let bad_addr = bad.local_addr().unwrap();
        let good = TcpListener::bind("127.0.0.1:0").unwrap();
        let good_addr = good.local_addr().unwrap();

        let h_bad = thread::spawn(move || {
            let (mut s, _) = bad.accept().unwrap();
            let _ = drain_post_req(&mut s);
            s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy").unwrap();
        });

        let h_good = thread::spawn(move || {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ]));
            // Request 1: chunked HTTP/1.1 multi-batch ArrowStream
            {
                let (mut s, _) = good.accept().unwrap();
                let q = drain_post_req(&mut s);
                assert!(q.ends_with("FORMAT ArrowStream"));
                let b1 = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(StringArray::from(vec!["a", "b"]))],
                ).unwrap();
                let b2 = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![3])), Arc::new(StringArray::from(vec!["c"]))],
                ).unwrap();
                let mut ipc = Vec::new();
                let mut w = StreamWriter::try_new(&mut ipc, schema.as_ref()).unwrap();
                w.write(&b1).unwrap();
                w.write(&b2).unwrap();
                w.finish().unwrap();

                s.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").unwrap();
                for ch in ipc.chunks(37) {
                    write!(s, "{:x}\r\n", ch.len()).unwrap();
                    s.write_all(ch).unwrap();
                    s.write_all(b"\r\n").unwrap();
                }
                s.write_all(b"0\r\n\r\n").unwrap();
            }
            // Request 2: empty 0-byte 200 OK response
            {
                let (mut s, _) = good.accept().unwrap();
                let _ = drain_post_req(&mut s);
                s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            }
        });

        let mut cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(
            vec![format!("http://{bad_addr}"), format!("http://{good_addr}")],
            "default",
        )).unwrap();

        let batches: Vec<RecordBatch> = cli
            .query_arrow_stream_iter("SELECT id, name FROM t")
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].schema().field(1).data_type(), &DataType::Utf8View);
        let names0 = batches[0].column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!((names0.value(0), names0.value(1)), ("a", "b"));
        assert_eq!(cli.active_endpoint(), format!("http://{good_addr}"));

        let empty: Vec<RecordBatch> = cli
            .query_arrow_stream_iter("SELECT id, name FROM empty_t")
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(empty.is_empty());

        h_bad.join().unwrap();
        h_good.join().unwrap();
    }

    #[test]
    fn streaming_arrow_reader_omits_compression_setting_for_pre_23_3_and_falls_back_on_unknown_setting() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut req_lines = Vec::new();
            // 1: unprobed sends compression param -> 400 Unknown setting
            // 2: automatic fallback retries POST / -> 200 empty
            // 3: subsequent call skips compression param directly -> 200 empty
            for step in 0..3 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let req_line = hdr.lines().next().unwrap_or("").to_string();
                let clen: usize = hdr
                    .lines()
                    .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok()))
                    .unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                req_lines.push(req_line);
                if step == 0 {
                    let err = b"Code: 115. DB::Exception: Unknown setting output_format_arrow_compression_method. (UNKNOWN_SETTING)";
                    write!(s, "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", err.len()).unwrap();
                    s.write_all(err).unwrap();
                } else {
                    s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
            req_lines
        });

        let mut cli = ClickHouseHttpClient::new(
            ClickHouseClientConfig::new(vec![format!("http://{addr}")], "default"),
        ).unwrap();
        let r1: Vec<RecordBatch> = cli.query_arrow_stream_iter("SELECT 1").unwrap().collect::<Result<_, _>>().unwrap();
        assert!(r1.is_empty());
        let r2: Vec<RecordBatch> = cli.query_arrow_stream_iter("SELECT 2").unwrap().collect::<Result<_, _>>().unwrap();
        assert!(r2.is_empty());
        let lines = h.join().unwrap();
        assert!(lines[0].contains("output_format_arrow_compression_method=none"), "got {}", lines[0]);
        assert!(!lines[1].contains("output_format_arrow_compression_method"), "got {}", lines[1]);
        assert!(!lines[2].contains("output_format_arrow_compression_method"), "got {}", lines[2]);
        for line in &lines {
            assert!(line.contains("output_format_arrow_string_as_string=1"), "got {line}");
        }
    }
}
