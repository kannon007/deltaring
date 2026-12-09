//! Pure Safe-Rust PostgreSQL v3 Wire Protocol parser & encoder (zero `tokio`).

use std::fmt;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Schema};

pub const PG_SSL_REQUEST_CODE: i32 = 80_877_103;
pub const PG_PROTOCOL_V3: i32 = 196_608;
pub const PG_SERVER_VERSION: &str = "16.0-DeltaRing-v0.1.0";
pub const MAX_PG_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug)]
pub enum PgWireError {
    FrameTooLarge { len: usize, limit: usize },
    InvalidLength(i32),
    UnsupportedProtocol(i32),
    UnsupportedFormatCode(i16),
    UnknownMessageTag(u8),
    InvalidUtf8,
    MalformedPayload(&'static str),
}

impl fmt::Display for PgWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge { len, limit } => write!(f, "PG frame {len}B exceeds limit {limit}B"),
            Self::InvalidLength(len) => write!(f, "invalid PG frame length {len}"),
            Self::UnsupportedProtocol(v) => write!(f, "unsupported PG protocol version {v}"),
            Self::UnsupportedFormatCode(c) => write!(f, "unsupported PG format code {c} (only text=0 supported)"),
            Self::UnknownMessageTag(t) => write!(f, "unknown PG frontend message tag 0x{t:02x}"),
            Self::InvalidUtf8 => write!(f, "invalid UTF-8 in PG wire message"),
            Self::MalformedPayload(m) => write!(f, "malformed PG wire payload: {m}"),
        }
    }
}

impl std::error::Error for PgWireError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgStartupPacket {
    SslRequest,
    Startup { protocol_version: i32, params: Vec<(String, String)> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgFrontendMessage {
    Query(String),
    Parse { statement: String, query: String, param_types: Vec<i32> },
    Bind { portal: String, statement: String, params: Vec<Option<String>> },
    Describe { kind: u8, name: String },
    Execute { portal: String, max_rows: i32 },
    Close { kind: u8, name: String },
    Flush,
    Sync,
    Terminate,
}

fn read_i16(b: &[u8], off: &mut usize) -> Result<i16, PgWireError> {
    let end = off.checked_add(2).ok_or(PgWireError::MalformedPayload("i16 overflow"))?;
    if end > b.len() { return Err(PgWireError::MalformedPayload("truncated i16")); }
    let v = i16::from_be_bytes([b[*off], b[*off + 1]]);
    *off = end;
    Ok(v)
}

fn read_i32(b: &[u8], off: &mut usize) -> Result<i32, PgWireError> {
    let end = off.checked_add(4).ok_or(PgWireError::MalformedPayload("i32 overflow"))?;
    if end > b.len() { return Err(PgWireError::MalformedPayload("truncated i32")); }
    let v = i32::from_be_bytes([b[*off], b[*off + 1], b[*off + 2], b[*off + 3]]);
    *off = end;
    Ok(v)
}

fn read_cstr(b: &[u8], off: &mut usize) -> Result<String, PgWireError> {
    let rem = b.get(*off..).ok_or(PgWireError::MalformedPayload("cstr out of bounds"))?;
    let nul = rem.iter().position(|&c| c == 0).ok_or(PgWireError::MalformedPayload("unterminated cstr"))?;
    let s = std::str::from_utf8(&rem[..nul]).map_err(|_| PgWireError::InvalidUtf8)?;
    *off += nul + 1;
    Ok(s.to_owned())
}

pub fn decode_startup_or_ssl(buf: &[u8]) -> Result<Option<(PgStartupPacket, usize)>, PgWireError> {
    if buf.len() < 4 { return Ok(None); }
    let len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if len < 8 { return Err(PgWireError::InvalidLength(len)); }
    let total = len as usize;
    if total > MAX_PG_FRAME_BYTES {
        return Err(PgWireError::FrameTooLarge { len: total, limit: MAX_PG_FRAME_BYTES });
    }
    if buf.len() < total { return Ok(None); }
    let code = i32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if code == PG_SSL_REQUEST_CODE {
        if total != 8 { return Err(PgWireError::MalformedPayload("SSLRequest length must be 8")); }
        return Ok(Some((PgStartupPacket::SslRequest, 8)));
    }
    if code != PG_PROTOCOL_V3 { return Err(PgWireError::UnsupportedProtocol(code)); }
    let mut off = 8;
    let mut params = Vec::new();
    while off < total {
        if buf[off] == 0 {
            break;
        }
        if params.len() >= 128 {
            return Err(PgWireError::MalformedPayload("too many startup parameters"));
        }
        let k = read_cstr(&buf[..total], &mut off)?;
        let v = read_cstr(&buf[..total], &mut off)?;
        params.push((k, v));
    }
    Ok(Some((PgStartupPacket::Startup { protocol_version: code, params }, total)))
}

pub fn decode_frontend_message(buf: &[u8]) -> Result<Option<(PgFrontendMessage, usize)>, PgWireError> {
    if buf.len() < 5 { return Ok(None); }
    let tag = buf[0];
    let len = i32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
    if len < 4 { return Err(PgWireError::InvalidLength(len)); }
    let total = (len as usize)
        .checked_add(1)
        .ok_or(PgWireError::FrameTooLarge { len: usize::MAX, limit: MAX_PG_FRAME_BYTES })?;
    if total > MAX_PG_FRAME_BYTES {
        return Err(PgWireError::FrameTooLarge { len: total, limit: MAX_PG_FRAME_BYTES });
    }
    if buf.len() < total { return Ok(None); }
    let body = &buf[5..total];
    let mut off = 0;
    let msg = match tag {
        b'Q' => PgFrontendMessage::Query(read_cstr(body, &mut off)?),
        b'P' => {
            let statement = read_cstr(body, &mut off)?;
            let query = read_cstr(body, &mut off)?;
            let count = read_i16(body, &mut off)?;
            if count < 0 { return Err(PgWireError::MalformedPayload("negative Parse param count")); }
            let mut param_types = Vec::with_capacity(count as usize);
            for _ in 0..count { param_types.push(read_i32(body, &mut off)?); }
            PgFrontendMessage::Parse { statement, query, param_types }
        }
        b'B' => decode_bind(body, &mut off)?,
        b'D' | b'C' => {
            let kind = *body.first().ok_or(PgWireError::MalformedPayload("missing target kind"))?;
            if kind != b'S' && kind != b'P' {
                return Err(PgWireError::MalformedPayload("invalid Describe/Close kind"));
            }
            off = 1;
            let name = read_cstr(body, &mut off)?;
            if tag == b'D' { PgFrontendMessage::Describe { kind, name } }
            else { PgFrontendMessage::Close { kind, name } }
        }
        b'E' => {
            let portal = read_cstr(body, &mut off)?;
            let max_rows = read_i32(body, &mut off)?;
            PgFrontendMessage::Execute { portal, max_rows }
        }
        b'H' => PgFrontendMessage::Flush,
        b'S' => PgFrontendMessage::Sync,
        b'X' => PgFrontendMessage::Terminate,
        other => return Err(PgWireError::UnknownMessageTag(other)),
    };
    if off != body.len() {
        return Err(PgWireError::MalformedPayload("trailing bytes in PG frontend message"));
    }
    Ok(Some((msg, total)))
}

fn decode_bind(body: &[u8], off: &mut usize) -> Result<PgFrontendMessage, PgWireError> {
    let portal = read_cstr(body, off)?;
    let statement = read_cstr(body, off)?;
    let pfmt_n = read_i16(body, off)?;
    if pfmt_n < 0 { return Err(PgWireError::MalformedPayload("negative Bind param fmt count")); }
    for _ in 0..pfmt_n {
        let code = read_i16(body, off)?;
        if code != 0 { return Err(PgWireError::UnsupportedFormatCode(code)); }
    }
    let param_n = read_i16(body, off)?;
    if param_n < 0 { return Err(PgWireError::MalformedPayload("negative Bind param count")); }
    let mut params = Vec::with_capacity(param_n as usize);
    for _ in 0..param_n {
        let vlen = read_i32(body, off)?;
        if vlen == -1 {
            params.push(None);
        } else if vlen < -1 {
            return Err(PgWireError::MalformedPayload("invalid Bind param length"));
        } else {
            let end = off.checked_add(vlen as usize).ok_or(PgWireError::MalformedPayload("Bind param overflow"))?;
            if end > body.len() { return Err(PgWireError::MalformedPayload("truncated Bind param")); }
            let s = std::str::from_utf8(&body[*off..end]).map_err(|_| PgWireError::InvalidUtf8)?;
            *off = end;
            params.push(Some(s.to_owned()));
        }
    }
    let rfmt_n = read_i16(body, off)?;
    if rfmt_n < 0 { return Err(PgWireError::MalformedPayload("negative Bind result fmt count")); }
    for _ in 0..rfmt_n {
        let code = read_i16(body, off)?;
        if code != 0 { return Err(PgWireError::UnsupportedFormatCode(code)); }
    }
    if *off != body.len() {
        return Err(PgWireError::MalformedPayload("trailing bytes in Bind message"));
    }
    Ok(PgFrontendMessage::Bind { portal, statement, params })
}

fn push_frame(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    let frame_len = i32::try_from(payload.len().saturating_add(4)).unwrap_or(i32::MAX);
    out.push(tag);
    out.extend_from_slice(&frame_len.to_be_bytes());
    out.extend_from_slice(payload);
}

fn push_param_status(key: &str, val: &str, out: &mut Vec<u8>) {
    let mut p = Vec::with_capacity(key.len() + val.len() + 2);
    p.extend_from_slice(key.as_bytes());
    p.push(0);
    p.extend_from_slice(val.as_bytes());
    p.push(0);
    push_frame(b'S', &p, out);
}

pub fn encode_ssl_reject(out: &mut Vec<u8>) { out.push(b'N'); }

pub fn encode_startup_ok(out: &mut Vec<u8>) {
    push_frame(b'R', &0i32.to_be_bytes(), out);
    push_param_status("server_version", PG_SERVER_VERSION, out);
    push_param_status("client_encoding", "UTF8", out);
    push_param_status("standard_conforming_strings", "on", out);
    let mut key_data = [0u8; 8];
    key_data[0..4].copy_from_slice(&1i32.to_be_bytes());
    push_frame(b'K', &key_data, out);
    encode_ready_for_query(b'I', out);
}

fn arrow_to_pg_oid(dt: &DataType) -> i32 {
    match dt {
        DataType::Boolean => 16,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => 21,
        DataType::Int32 | DataType::UInt16 => 23,
        DataType::Int64 | DataType::UInt32 => 20,
        DataType::UInt64 => 1700,
        DataType::Float32 => 700,
        DataType::Float64 => 701,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => 17,
        _ => 25,
    }
}

pub fn encode_row_description(schema: &Schema, out: &mut Vec<u8>) {
    let count = i16::try_from(schema.fields().len()).unwrap_or(i16::MAX);
    let mut p = Vec::new();
    p.extend_from_slice(&count.to_be_bytes());
    for field in schema.fields().iter().take(count as usize) {
        p.extend_from_slice(field.name().as_bytes());
        p.push(0);
        p.extend_from_slice(&0i32.to_be_bytes());
        p.extend_from_slice(&0i16.to_be_bytes());
        p.extend_from_slice(&arrow_to_pg_oid(field.data_type()).to_be_bytes());
        p.extend_from_slice(&(-1i16).to_be_bytes());
        p.extend_from_slice(&(-1i32).to_be_bytes());
        p.extend_from_slice(&0i16.to_be_bytes());
    }
    push_frame(b'T', &p, out);
}

pub fn encode_data_rows(batch: &RecordBatch, out: &mut Vec<u8>) {
    encode_data_rows_slice(batch, 0, batch.num_rows(), out);
}

pub fn encode_data_rows_slice(batch: &RecordBatch, start_row: usize, row_count: usize, out: &mut Vec<u8>) {
    let end = start_row.saturating_add(row_count).min(batch.num_rows());
    let ncols_i16 = i16::try_from(batch.num_columns()).unwrap_or(i16::MAX);
    let ncols = ncols_i16 as usize;
    let mut p = Vec::new();
    for r in start_row..end {
        p.clear();
        p.extend_from_slice(&ncols_i16.to_be_bytes());
        for c in 0..ncols {
            let col = batch.column(c);
            if col.is_null(r) {
                p.extend_from_slice(&(-1i32).to_be_bytes());
            } else {
                let text = format_arrow_cell(col.as_ref(), r);
                let cell_len = i32::try_from(text.len()).unwrap_or(i32::MAX);
                p.extend_from_slice(&cell_len.to_be_bytes());
                p.extend_from_slice(&text.as_bytes()[..cell_len as usize]);
            }
        }
        push_frame(b'D', &p, out);
    }
}

fn format_arrow_cell(col: &dyn Array, r: usize) -> String {
    let a = col.as_any();
    if let Some(v) = a.downcast_ref::<StringViewArray>() { return v.value(r).to_owned(); }
    if let Some(v) = a.downcast_ref::<StringArray>() { return v.value(r).to_owned(); }
    if let Some(v) = a.downcast_ref::<LargeStringArray>() { return v.value(r).to_owned(); }
    if let Some(v) = a.downcast_ref::<BooleanArray>() { return if v.value(r) { "t".into() } else { "f".into() }; }
    if let Some(v) = a.downcast_ref::<Int8Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<Int16Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<Int32Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<Int64Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<UInt8Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<UInt16Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<UInt32Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<UInt64Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<Float32Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<Float64Array>() { return v.value(r).to_string(); }
    if let Some(v) = a.downcast_ref::<BinaryViewArray>() { return format_hex(v.value(r)); }
    if let Some(v) = a.downcast_ref::<BinaryArray>() { return format_hex(v.value(r)); }
    if let Some(v) = a.downcast_ref::<LargeBinaryArray>() { return format_hex(v.value(r)); }
    String::new()
}

fn format_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("\\x");
    for b in bytes { use std::fmt::Write; let _ = write!(s, "{b:02x}"); }
    s
}

pub fn encode_command_complete(tag: &str, out: &mut Vec<u8>) {
    let mut p = Vec::with_capacity(tag.len() + 1);
    p.extend_from_slice(tag.as_bytes());
    p.push(0);
    push_frame(b'C', &p, out);
}

pub fn encode_portal_suspended(out: &mut Vec<u8>) { push_frame(b's', &[], out); }
pub fn encode_empty_query(out: &mut Vec<u8>) { push_frame(b'I', &[], out); }
pub fn encode_ready_for_query(status: u8, out: &mut Vec<u8>) { push_frame(b'Z', &[status], out); }
pub fn encode_parse_complete(out: &mut Vec<u8>) { push_frame(b'1', &[], out); }
pub fn encode_bind_complete(out: &mut Vec<u8>) { push_frame(b'2', &[], out); }
pub fn encode_close_complete(out: &mut Vec<u8>) { push_frame(b'3', &[], out); }
pub fn encode_no_data(out: &mut Vec<u8>) { push_frame(b'n', &[], out); }

pub fn encode_parameter_description(param_types: &[i32], out: &mut Vec<u8>) {
    let count = i16::try_from(param_types.len()).unwrap_or(i16::MAX);
    let mut p = Vec::with_capacity(2 + (count as usize) * 4);
    p.extend_from_slice(&count.to_be_bytes());
    for &oid in param_types.iter().take(count as usize) { p.extend_from_slice(&oid.to_be_bytes()); }
    push_frame(b't', &p, out);
}

pub fn encode_error_response(sqlstate: &str, message: &str, out: &mut Vec<u8>) {
    let mut p = Vec::with_capacity(sqlstate.len() + message.len() + 16);
    p.push(b'S'); p.extend_from_slice(b"ERROR\0");
    p.push(b'C'); p.extend_from_slice(sqlstate.as_bytes()); p.push(0);
    p.push(b'M'); p.extend_from_slice(message.as_bytes()); p.push(0);
    p.push(0);
    push_frame(b'E', &p, out);
}
