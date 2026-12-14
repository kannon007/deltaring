//! HTTP/1.1 Wire Response & Chunked Transfer Decoder (`deltaring-connectors::http_sync_wire`).

use std::collections::BTreeMap;
use std::io::Read;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use crate::error::LakehouseError;
use crate::http_sync::HttpResponse;

const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;

pub(crate) fn read_http_response(
    stream: &mut TcpStream,
    is_head: bool,
    max_response_bytes: usize,
) -> Result<HttpResponse, LakehouseError> {
    read_http_response_with_deadline(stream, is_head, max_response_bytes, None)
}

pub(crate) fn read_http_response_with_deadline(
    stream: &mut TcpStream,
    is_head: bool,
    max_response_bytes: usize,
    deadline: Option<Instant>,
) -> Result<HttpResponse, LakehouseError> {
    read_http_response_from_reader(stream, is_head, max_response_bytes, |s| {
        if let Some(dl) = deadline {
            let now = Instant::now();
            if now >= dl {
                return Err(LakehouseError::Transport(
                    "HTTP response exceeded total deadline".into(),
                ));
            }
            let rem = dl.saturating_duration_since(now).max(Duration::from_millis(1));
            s.set_read_timeout(Some(rem))
                .map_err(|e| LakehouseError::Transport(format!("set HTTP read_timeout: {e}")))?;
        }
        Ok(())
    })
}

pub(crate) fn parse_http_response_slice(
    mut raw: &[u8],
    is_head: bool,
    max_response_bytes: usize,
) -> Result<HttpResponse, LakehouseError> {
    read_http_response_from_reader(&mut raw, is_head, max_response_bytes, |_| Ok(()))
}

fn read_http_response_from_reader<R: Read>(
    stream: &mut R,
    is_head: bool,
    max_response_bytes: usize,
    mut before_read: impl FnMut(&mut R) -> Result<(), LakehouseError>,
) -> Result<HttpResponse, LakehouseError> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let mut informational_count = 0u8;
    let (status, headers, mut body_raw) = loop {
        while buf.windows(4).position(|w| w == b"\r\n\r\n").is_none() {
            if buf.len() > MAX_HTTP_HEADER_BYTES {
                return Err(LakehouseError::Transport("HTTP response headers exceeded 64 KiB cap".into()));
            }
            before_read(stream)?;
            let n = stream.read(&mut tmp).map_err(|e| LakehouseError::Transport(e.to_string()))?;
            if n == 0 {
                return Err(LakehouseError::Transport("unexpected EOF reading HTTP headers".into()));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let pos = buf.windows(4).position(|w| w == b"\r\n\r\n").expect("checked");
        if pos > MAX_HTTP_HEADER_BYTES {
            return Err(LakehouseError::Transport("HTTP response headers exceeded 64 KiB cap".into()));
        }
        let head = String::from_utf8_lossy(&buf[..pos]);
        let mut lines = head.lines();
        let status = lines
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or_else(|| LakehouseError::Transport("malformed HTTP status line".into()))?;
        let mut headers = BTreeMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let remainder = buf[pos + 4..].to_vec();
        if status == 100 || (101..200).contains(&status) {
            informational_count += 1;
            if informational_count > 8 {
                return Err(LakehouseError::Transport("too many 1xx informational HTTP responses".into()));
            }
            buf = remainder;
            continue;
        }
        break (status, headers, remainder);
    };

    if is_head || status == 204 || status == 304 {
        return Ok(HttpResponse { status, headers, body: Vec::new() });
    }

    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let body = if is_chunked {
        loop {
            if let Some(decoded) = try_decode_chunked(&body_raw, max_response_bytes)? {
                break decoded;
            }
            before_read(stream)?;
            let n = stream.read(&mut tmp).map_err(|e| LakehouseError::Transport(e.to_string()))?;
            if n == 0 {
                return Err(LakehouseError::Transport("truncated chunked HTTP response".into()));
            }
            body_raw.extend_from_slice(&tmp[..n]);
            if body_raw.len() > max_response_bytes.saturating_add(65_536) {
                return Err(LakehouseError::Transport("chunked HTTP response exceeded cap".into()));
            }
        }
    } else if let Some(cl) = headers.get("content-length").and_then(|s| s.parse::<usize>().ok()) {
        if cl > max_response_bytes {
            return Err(LakehouseError::Transport(format!(
                "HTTP Content-Length {cl} exceeds cap {max_response_bytes}"
            )));
        }
        while body_raw.len() < cl {
            before_read(stream)?;
            let n = stream.read(&mut tmp).map_err(|e| LakehouseError::Transport(e.to_string()))?;
            if n == 0 {
                return Err(LakehouseError::Transport("truncated HTTP Content-Length body".into()));
            }
            body_raw.extend_from_slice(&tmp[..n]);
        }
        body_raw.truncate(cl);
        body_raw
    } else {
        loop {
            before_read(stream)?;
            let n = stream.read(&mut tmp).map_err(|e| LakehouseError::Transport(e.to_string()))?;
            if n == 0 {
                break;
            }
            body_raw.extend_from_slice(&tmp[..n]);
            if body_raw.len() > max_response_bytes {
                return Err(LakehouseError::Transport("HTTP response exceeded cap".into()));
            }
        }
        body_raw
    };
    Ok(HttpResponse { status, headers, body })
}

fn try_decode_chunked(buf: &[u8], max_bytes: usize) -> Result<Option<Vec<u8>>, LakehouseError> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let Some(rel) = buf[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let line = std::str::from_utf8(&buf[pos..pos + rel])
            .map_err(|_| LakehouseError::Transport("non-UTF8 HTTP chunk size".into()))?;
        let hex = line.split(';').next().unwrap_or("").trim();
        let sz = usize::from_str_radix(hex, 16)
            .map_err(|_| LakehouseError::Transport(format!("invalid HTTP chunk size '{hex}'")))?;
        pos += rel + 2;
        if sz == 0 {
            if buf.len() < pos + 2 {
                return Ok(None);
            }
            if &buf[pos..pos + 2] == b"\r\n" {
                return Ok(Some(out));
            }
            if buf[pos..].windows(4).any(|w| w == b"\r\n\r\n") {
                return Ok(Some(out));
            }
            return Ok(None);
        }
        if out.len().saturating_add(sz) > max_bytes {
            return Err(LakehouseError::Transport("decoded chunked HTTP body exceeded cap".into()));
        }
        if buf.len() < pos + sz + 2 {
            return Ok(None);
        }
        if &buf[pos + sz..pos + sz + 2] != b"\r\n" {
            return Err(LakehouseError::Transport("missing CRLF after HTTP chunk payload".into()));
        }
        out.extend_from_slice(&buf[pos..pos + sz]);
        pos += sz + 2;
    }
}
