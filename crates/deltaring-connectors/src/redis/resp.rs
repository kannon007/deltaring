//! Synchronous Pure Safe-Rust RESP2 / RESP3 Wire Protocol Codec (`redis::resp`).
//!
//! Streaming `BufRead` decoder and zero-alloc `Vec<u8>` pipelined command encoder supporting
//! SimpleString `+`, Error `-`, BlobError `!`, Integer `:`, BigNumber `(`, BulkString `$`,
//! Array `*`, Null `_`, Boolean `#`, Double `,`, Map `%`, Set `~`, VerbatimString `=`,
//! Attribute `|`, and Push `>`.

use std::io::{BufRead, ErrorKind, Read as _, Write};

use deltaring_connector::ConnectorError;

const MAX_RESP_DEPTH: usize = 32;
const MAX_RESP_LINE_BYTES: u64 = 65_537;
const MAX_RESP_BULK_LEN: usize = 64 * 1024 * 1024;
const MAX_RESP_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_RESP_ELEMENTS: usize = 4 * 1024 * 1024;
const INITIAL_BULK_CAP: usize = 64 * 1024;

struct FrameBudget {
    rem_bytes: usize,
    rem_elements: usize,
}

impl FrameBudget {
    fn new() -> Self { Self { rem_bytes: MAX_RESP_FRAME_BYTES, rem_elements: MAX_RESP_ELEMENTS } }
    fn charge_elem(&mut self, n: usize) -> Result<(), ConnectorError> {
        self.rem_elements = self.rem_elements.checked_sub(n).ok_or_else(|| ConnectorError::Protocol("RESP frame element budget exceeded".into()))?;
        Ok(())
    }
    fn charge_bytes(&mut self, n: usize) -> Result<(), ConnectorError> {
        self.rem_bytes = self.rem_bytes.checked_sub(n).ok_or_else(|| ConnectorError::Protocol("RESP frame byte budget exceeded".into()))?;
        Ok(())
    }
}

/// Decoded RESP2 / RESP3 protocol value.
#[derive(Clone, Debug, PartialEq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Vec<u8>),
    Array(Vec<RespValue>),
    Null,
    Boolean(bool),
    Double(f64),
    Map(Vec<(RespValue, RespValue)>),
    Set(Vec<RespValue>),
    VerbatimString { encoding: String, data: Vec<u8> },
    Push(Vec<RespValue>),
}

impl RespValue {
    #[inline] pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
    #[inline] pub fn as_error(&self) -> Option<&str> { match self { Self::Error(m) => Some(m), _ => None } }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::SimpleString(s) => Some(s.as_bytes()),
            Self::BulkString(b) | Self::VerbatimString { data: b, .. } => Some(b),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::SimpleString(s) => Some(s),
            Self::BulkString(b) | Self::VerbatimString { data: b, .. } => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self { Self::Integer(n) => Some(*n), _ => self.as_str()?.trim().parse().ok() }
    }

    pub fn as_array(&self) -> Option<&[RespValue]> {
        match self { Self::Array(v) | Self::Set(v) | Self::Push(v) => Some(v), _ => None }
    }

    pub fn into_array(self) -> Option<Vec<RespValue>> {
        match self { Self::Array(v) | Self::Set(v) | Self::Push(v) => Some(v), _ => None }
    }

    /// Converts a RESP3 `Map` or an even-length RESP2 flat `[k, v, ...]` `Array` into pairs.
    pub fn into_map_pairs(self) -> Option<Vec<(RespValue, RespValue)>> {
        match self {
            Self::Map(pairs) => Some(pairs),
            Self::Array(items) if items.len().is_multiple_of(2) => {
                let mut pairs = Vec::with_capacity(items.len() / 2);
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) { pairs.push((k, v)); }
                Some(pairs)
            }
            _ => None,
        }
    }
}

#[inline]
fn push_u64_ascii(buf: &mut Vec<u8>, mut n: u64) {
    if n == 0 {
        buf.push(b'0');
        return;
    }
    let mut tmp = [0u8; 20];
    let mut idx = tmp.len();
    while n > 0 {
        idx -= 1;
        tmp[idx] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    buf.extend_from_slice(&tmp[idx..]);
}

#[inline]
fn push_prefixed_len(buf: &mut Vec<u8>, prefix: u8, n: usize) {
    buf.push(prefix);
    push_u64_ascii(buf, n as u64);
    buf.extend_from_slice(b"\r\n");
}

/// Zero-alloc pipelined RESP command encoder writing directly into a reusable `Vec<u8>`.
#[inline]
pub fn encode_command(buf: &mut Vec<u8>, args: &[&[u8]]) {
    push_prefixed_len(buf, b'*', args.len());
    for arg in args {
        push_prefixed_len(buf, b'$', arg.len());
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
}

/// Zero-alloc pipelined RESP command encoder for `&str` slices.
#[inline]
pub fn encode_command_strs(buf: &mut Vec<u8>, args: &[&str]) {
    push_prefixed_len(buf, b'*', args.len());
    for arg in args {
        let bytes = arg.as_bytes();
        push_prefixed_len(buf, b'$', bytes.len());
        buf.extend_from_slice(bytes);
        buf.extend_from_slice(b"\r\n");
    }
}

/// Streams a RESP command directly to a `Write` sink.
pub fn write_command<W: Write>(w: &mut W, args: &[&[u8]]) -> Result<(), ConnectorError> {
    let mut buf = Vec::with_capacity(64 + args.iter().map(|a| a.len() + 12).sum::<usize>());
    encode_command(&mut buf, args);
    w.write_all(&buf)?;
    Ok(())
}

/// Appends any [`RespValue`] encoded in RESP2/RESP3 wire format into `buf`.
pub fn encode_resp_value(buf: &mut Vec<u8>, val: &RespValue) {
    match val {
        RespValue::SimpleString(s) => { buf.push(b'+'); buf.extend_from_slice(s.as_bytes()); buf.extend_from_slice(b"\r\n"); }
        RespValue::Error(s) => { buf.push(b'-'); buf.extend_from_slice(s.as_bytes()); buf.extend_from_slice(b"\r\n"); }
        RespValue::Integer(n) => {
            buf.push(b':');
            if *n < 0 { buf.push(b'-'); }
            push_u64_ascii(buf, n.unsigned_abs());
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::BulkString(b) => { push_prefixed_len(buf, b'$', b.len()); buf.extend_from_slice(b); buf.extend_from_slice(b"\r\n"); }
        RespValue::Array(items) => { push_prefixed_len(buf, b'*', items.len()); for item in items { encode_resp_value(buf, item); } }
        RespValue::Null => buf.extend_from_slice(b"_\r\n"),
        RespValue::Boolean(b) => buf.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        RespValue::Double(d) => {
            buf.push(b',');
            if d.is_nan() { buf.extend_from_slice(b"nan"); }
            else if *d == f64::INFINITY { buf.extend_from_slice(b"inf"); }
            else if *d == f64::NEG_INFINITY { buf.extend_from_slice(b"-inf"); }
            else { buf.extend_from_slice(d.to_string().as_bytes()); }
            buf.extend_from_slice(b"\r\n");
        }
        RespValue::Map(pairs) => { push_prefixed_len(buf, b'%', pairs.len()); for (k, v) in pairs { encode_resp_value(buf, k); encode_resp_value(buf, v); } }
        RespValue::Set(items) => { push_prefixed_len(buf, b'~', items.len()); for item in items { encode_resp_value(buf, item); } }
        RespValue::VerbatimString { encoding, data } => {
            let mut enc = [b' '; 3];
            for (dst, src) in enc.iter_mut().zip(encoding.as_bytes()) { *dst = *src; }
            push_prefixed_len(buf, b'=', 4 + data.len());
            buf.extend_from_slice(&enc); buf.push(b':'); buf.extend_from_slice(data); buf.extend_from_slice(b"\r\n");
        }
        RespValue::Push(items) => { push_prefixed_len(buf, b'>', items.len()); for item in items { encode_resp_value(buf, item); } }
    }
}

/// Writes a [`RespValue`] directly to a `Write` sink.
pub fn write_resp_value<W: Write>(w: &mut W, val: &RespValue) -> Result<(), ConnectorError> {
    let mut buf = Vec::with_capacity(64);
    encode_resp_value(&mut buf, val);
    w.write_all(&buf)?;
    Ok(())
}

/// Streaming RESP2 / RESP3 decoder over any `BufRead`.
pub fn read_resp_value<R: BufRead>(r: &mut R) -> Result<RespValue, ConnectorError> {
    let mut line = Vec::with_capacity(128);
    let mut budget = FrameBudget::new();
    read_resp_inner(r, &mut line, 0, &mut budget)
}

fn read_crlf_line<R: BufRead>(r: &mut R, line: &mut Vec<u8>) -> Result<(), ConnectorError> {
    line.clear();
    let n = r.take(MAX_RESP_LINE_BYTES).read_until(b'\n', line)?;
    if n == 0 {
        return Err(ConnectorError::Io(std::io::Error::new(
            ErrorKind::UnexpectedEof,
            "unexpected EOF while reading RESP frame",
        )));
    }
    if !line.ends_with(b"\n") {
        return Err(ConnectorError::Protocol("RESP header line exceeds 64 KiB limit".into()));
    }
    if line.len() < 2 || line[line.len() - 2] != b'\r' {
        return Err(ConnectorError::Protocol("RESP frame missing CRLF terminator".into()));
    }
    line.truncate(line.len() - 2);
    Ok(())
}

fn parse_len(raw: &[u8]) -> Result<isize, ConnectorError> {
    let s = std::str::from_utf8(raw)
        .map_err(|_| ConnectorError::Protocol("invalid UTF-8 in RESP length".into()))?;
    s.parse::<isize>()
        .map_err(|_| ConnectorError::Protocol(format!("invalid RESP length '{s}'")))
}

fn read_bulk_bytes<R: BufRead>(r: &mut R, len: usize, budget: &mut FrameBudget) -> Result<Vec<u8>, ConnectorError> {
    if len > MAX_RESP_BULK_LEN {
        return Err(ConnectorError::Protocol(format!("RESP bulk length {len} exceeds limit")));
    }
    budget.charge_bytes(len)?;
    let mut data = Vec::with_capacity(len.min(INITIAL_BULK_CAP));
    let mut rem = len;
    let mut chunk = [0u8; 8192];
    while rem > 0 {
        let want = rem.min(chunk.len());
        match r.read(&mut chunk[..want]) {
            Ok(0) => return Err(ConnectorError::Io(std::io::Error::new(ErrorKind::UnexpectedEof, "unexpected EOF in RESP bulk payload"))),
            Ok(n) => { data.extend_from_slice(&chunk[..n]); rem -= n; }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(ConnectorError::Io(e)),
        }
    }
    let mut crlf = [0u8; 2];
    r.read_exact(&mut crlf)?;
    if crlf != *b"\r\n" {
        return Err(ConnectorError::Protocol("RESP bulk payload missing CRLF".into()));
    }
    Ok(data)
}

fn read_seq<R: BufRead>(r: &mut R, line: &mut Vec<u8>, count: usize, depth: usize, budget: &mut FrameBudget) -> Result<Vec<RespValue>, ConnectorError> {
    if count > MAX_RESP_ELEMENTS || count > budget.rem_elements {
        return Err(ConnectorError::Protocol(format!("RESP collection length {count} exceeds limit")));
    }
    let mut out = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        out.push(read_resp_inner(r, line, depth + 1, budget)?);
    }
    Ok(out)
}

fn read_pairs<R: BufRead>(r: &mut R, line: &mut Vec<u8>, count: usize, depth: usize, budget: &mut FrameBudget) -> Result<Vec<(RespValue, RespValue)>, ConnectorError> {
    if count > MAX_RESP_ELEMENTS || count.saturating_mul(2) > budget.rem_elements {
        return Err(ConnectorError::Protocol(format!("RESP map length {count} exceeds limit")));
    }
    let mut pairs = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let k = read_resp_inner(r, line, depth + 1, budget)?;
        let v = read_resp_inner(r, line, depth + 1, budget)?;
        pairs.push((k, v));
    }
    Ok(pairs)
}

fn read_resp_inner<R: BufRead>(r: &mut R, line: &mut Vec<u8>, depth: usize, budget: &mut FrameBudget) -> Result<RespValue, ConnectorError> {
    if depth > MAX_RESP_DEPTH {
        return Err(ConnectorError::Protocol("RESP nesting depth exceeded".into()));
    }
    budget.charge_elem(1)?;
    read_crlf_line(r, line)?;
    budget.charge_bytes(line.len())?;
    let Some((&prefix, rest)) = line.split_first() else {
        return Err(ConnectorError::Protocol("empty RESP frame header".into()));
    };
    match prefix {
        b'+' | b'(' => Ok(RespValue::SimpleString(String::from_utf8_lossy(rest).into_owned())),
        b'-' => Ok(RespValue::Error(String::from_utf8_lossy(rest).into_owned())),
        b':' => {
            let s = std::str::from_utf8(rest).map_err(|_| ConnectorError::Protocol("invalid RESP int UTF-8".into()))?;
            let n = s.parse::<i64>().map_err(|_| ConnectorError::Protocol(format!("invalid RESP int '{s}'")))?;
            Ok(RespValue::Integer(n))
        }
        b'$' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Null),
            n => Ok(RespValue::BulkString(read_bulk_bytes(r, n as usize, budget)?)),
        },
        b'!' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Error(String::new())),
            n => Ok(RespValue::Error(String::from_utf8_lossy(&read_bulk_bytes(r, n as usize, budget)?).into_owned())),
        },
        b'*' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Null),
            n => Ok(RespValue::Array(read_seq(r, line, n as usize, depth, budget)?)),
        },
        b'_' if rest.is_empty() => Ok(RespValue::Null),
        b'#' => match rest {
            b"t" => Ok(RespValue::Boolean(true)),
            b"f" => Ok(RespValue::Boolean(false)),
            _ => Err(ConnectorError::Protocol("invalid RESP3 Boolean payload".into())),
        },
        b',' => {
            let s = std::str::from_utf8(rest).map_err(|_| ConnectorError::Protocol("invalid RESP3 double UTF-8".into()))?;
            let v = match s {
                "inf" | "+inf" => f64::INFINITY,
                "-inf" => f64::NEG_INFINITY,
                "nan" => f64::NAN,
                other => other.parse::<f64>().map_err(|_| ConnectorError::Protocol(format!("invalid RESP3 double '{s}'")))?,
            };
            Ok(RespValue::Double(v))
        }
        b'%' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Null),
            n => Ok(RespValue::Map(read_pairs(r, line, n as usize, depth, budget)?)),
        },
        b'~' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Null),
            n => Ok(RespValue::Set(read_seq(r, line, n as usize, depth, budget)?)),
        },
        b'=' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Null),
            n => {
                let raw = read_bulk_bytes(r, n as usize, budget)?;
                if raw.len() >= 4 && raw[3] == b':' {
                    Ok(RespValue::VerbatimString { encoding: String::from_utf8_lossy(&raw[..3]).into_owned(), data: raw[4..].to_vec() })
                } else {
                    Ok(RespValue::VerbatimString { encoding: String::new(), data: raw })
                }
            }
        },
        b'>' => match parse_len(rest)? {
            n if n < 0 => Ok(RespValue::Push(Vec::new())),
            n => Ok(RespValue::Push(read_seq(r, line, n as usize, depth, budget)?)),
        },
        b'|' => {
            let n = parse_len(rest)?;
            if n > 0 { let _ = read_pairs(r, line, n as usize, depth, budget)?; }
            read_resp_inner(r, line, depth + 1, budget)
        }
        other => Err(ConnectorError::Protocol(format!("unsupported RESP prefix 0x{other:02x}"))),
    }
}
