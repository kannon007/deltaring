//! Pure Safe-Rust BSON 1.1 Decoder & Raw Field Extractor (`mongodb::bson_codec`).
//!
//! Zero external BSON/MongoDB crates, `#![forbid(unsafe_code)]`, hard depth (`64`) and document
//! size (`16 MiB`) guards, fuzz-hardened against truncated/malformed inputs.

use deltaring_connector::ConnectorError;
use serde_json::{Map, Number, Value};

use crate::auth_crypto::{base64_encode, hex_lower};

use super::bson_decimal::decode_decimal128_bid;
pub use super::bson_encode::{encode_bson_ordered_doc, encode_extjson_doc};

pub const MAX_BSON_DEPTH: usize = 64;
pub const MAX_BSON_DOC_BYTES: usize = 16 * 1024 * 1024;

/// Ordered BSON command argument supporting both Extended JSON [`Value`] and raw pre-encoded BSON
/// documents/arrays (used for byte-exact MongoDB Change Stream `resumeAfter` tokens).
pub enum BsonArg<'a> {
    Json(&'a Value),
    RawDoc(&'a [u8]),
    RawArray(&'a [Vec<u8>]),
}

/// Decodes a BSON 1.1 document into a Canonical Extended JSON v2 [`Map<String, Value>`].
pub fn decode_bson_doc_extjson(bytes: &[u8]) -> Result<Map<String, Value>, ConnectorError> {
    let (map, consumed) = decode_doc_at(bytes, 0, 0)?;
    if consumed != bytes.len() {
        return Err(ConnectorError::Protocol("trailing bytes after BSON document".into()));
    }
    Ok(map)
}

/// Extracts raw BSON bytes of an embedded document field (e.g. `["cursor", "postBatchResumeToken"]`).
pub fn extract_raw_bson_doc_field(bytes: &[u8], path: &[&str]) -> Result<Option<Vec<u8>>, ConnectorError> {
    if path.is_empty() {
        validate_raw_bson_doc(bytes)?;
        return Ok(Some(bytes.to_vec()));
    }
    let mut cur = bytes;
    for (depth, &target_key) in path.iter().enumerate() {
        if depth >= MAX_BSON_DEPTH {
            return Err(ConnectorError::Protocol("BSON path exceeds MAX_BSON_DEPTH".into()));
        }
        match find_raw_field(cur, target_key)? {
            Some((0x03 | 0x04, slice)) => cur = slice,
            _ => return Ok(None),
        }
    }
    validate_raw_bson_doc(cur)?;
    Ok(Some(cur.to_vec()))
}

/// Extracts each element of a BSON array field (e.g. `["cursor", "firstBatch"]`) as raw BSON doc bytes.
pub fn extract_raw_bson_doc_array(bytes: &[u8], path: &[&str]) -> Result<Vec<Vec<u8>>, ConnectorError> {
    let Some(arr_bytes) = extract_raw_bson_doc_field(bytes, path)? else {
        return Ok(Vec::new());
    };
    let end = arr_bytes.len() - 1;
    let (mut pos, mut docs) = (4usize, Vec::new());
    while pos < end {
        let tag = arr_bytes[pos];
        pos += 1;
        let (_, next) = read_cstring(&arr_bytes, pos, end)?;
        pos = next;
        let (val_slice, next_pos) = skip_bson_value(tag, &arr_bytes, pos, end)?;
        if tag == 0x03 { docs.push(val_slice.to_vec()); }
        pos = next_pos;
    }
    Ok(docs)
}

/// Reads an integer from either a plain JSON number or `$numberInt`/`$numberLong`/`$numberDouble`.
pub fn extjson_as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().filter(|x| x.is_finite()).map(|x| x as i64)),
        Value::Object(m) if m.len() == 1 => {
            if let Some(s) = m.get("$numberInt").or_else(|| m.get("$numberLong")).and_then(Value::as_str) {
                s.parse::<i64>().ok()
            } else {
                m.get("$numberDouble").and_then(Value::as_str).and_then(|s| s.parse::<f64>().ok())
                    .filter(|x| x.is_finite()).map(|x| x as i64)
            }
        }
        _ => None,
    }
}

pub fn extjson_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::Object(m) if m.len() == 1 => m
            .get("$numberDouble").or_else(|| m.get("$numberInt")).or_else(|| m.get("$numberLong"))
            .and_then(Value::as_str).and_then(|s| s.parse::<f64>().ok()),
        _ => None,
    }
}

pub(crate) fn validate_raw_bson_doc(raw: &[u8]) -> Result<(), ConnectorError> {
    if raw.len() < 5 || raw.len() > MAX_BSON_DOC_BYTES {
        return Err(ConnectorError::Protocol(format!("invalid BSON document size {}", raw.len())));
    }
    let declared = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if declared < 5 || declared as usize != raw.len() || raw[raw.len() - 1] != 0 {
        return Err(ConnectorError::Protocol("malformed BSON document header/terminator".into()));
    }
    Ok(())
}

fn find_raw_field<'a>(doc: &'a [u8], target_key: &str) -> Result<Option<(u8, &'a [u8])>, ConnectorError> {
    validate_raw_bson_doc(doc)?;
    let (end, mut pos) = (doc.len() - 1, 4usize);
    while pos < end {
        let tag = doc[pos];
        pos += 1;
        let (k, next) = read_cstring(doc, pos, end)?;
        pos = next;
        let (val_slice, next_pos) = skip_bson_value(tag, doc, pos, end)?;
        if k == target_key { return Ok(Some((tag, val_slice))); }
        pos = next_pos;
    }
    Ok(None)
}

fn skip_bson_value(tag: u8, buf: &[u8], pos: usize, end: usize) -> Result<(&[u8], usize), ConnectorError> {
    let take = |n: usize| -> Result<(&[u8], usize), ConnectorError> {
        let next = pos.checked_add(n).ok_or_else(|| ConnectorError::Protocol("BSON offset overflow".into()))?;
        if next > end { return Err(ConnectorError::Protocol("truncated BSON element".into())); }
        Ok((&buf[pos..next], next))
    };
    match tag {
        0x01 | 0x09 | 0x11 | 0x12 => take(8),
        0x02 | 0x0D => {
            let (len_b, p) = take(4)?;
            let l = i32::from_le_bytes(len_b.try_into().expect("4B"));
            if l < 1 { return Err(ConnectorError::Protocol("invalid BSON string length".into())); }
            let next = p.checked_add(l as usize).ok_or_else(|| ConnectorError::Protocol("BSON string overflow".into()))?;
            if next > end || buf[next - 1] != 0 { return Err(ConnectorError::Protocol("truncated BSON string".into())); }
            Ok((&buf[pos..next], next))
        }
        0x03 | 0x04 | 0x0F => {
            let (len_b, _) = take(4)?;
            let l = i32::from_le_bytes(len_b.try_into().expect("4B"));
            if l < 5 { return Err(ConnectorError::Protocol("invalid nested BSON doc length".into())); }
            let next = pos.checked_add(l as usize).ok_or_else(|| ConnectorError::Protocol("BSON doc overflow".into()))?;
            if next > end { return Err(ConnectorError::Protocol("truncated nested BSON doc".into())); }
            Ok((&buf[pos..next], next))
        }
        0x05 => {
            let (len_b, p) = take(4)?;
            let l = i32::from_le_bytes(len_b.try_into().expect("4B"));
            if l < 0 { return Err(ConnectorError::Protocol("negative BSON binary length".into())); }
            let next = p.checked_add(1).and_then(|x| x.checked_add(l as usize))
                .ok_or_else(|| ConnectorError::Protocol("BSON binary overflow".into()))?;
            if next > end { return Err(ConnectorError::Protocol("truncated BSON binary".into())); }
            Ok((&buf[pos..next], next))
        }
        0x06 | 0x0A | 0x7F | 0xFF => Ok((&buf[pos..pos], pos)),
        0x07 => take(12),
        0x08 => take(1),
        0x0B => {
            let (_, p1) = read_cstring(buf, pos, end)?;
            let (_, p2) = read_cstring(buf, p1, end)?;
            Ok((&buf[pos..p2], p2))
        }
        0x10 => take(4),
        0x13 => take(16),
        other => Err(ConnectorError::Protocol(format!("unsupported BSON element tag {other:#04x}"))),
    }
}

fn read_cstring(buf: &[u8], start: usize, end: usize) -> Result<(&str, usize), ConnectorError> {
    let slice = buf.get(start..end).ok_or_else(|| ConnectorError::Protocol("truncated BSON cstring".into()))?;
    let nul = slice.iter().position(|&b| b == 0).ok_or_else(|| ConnectorError::Protocol("unterminated BSON cstring".into()))?;
    let s = std::str::from_utf8(&slice[..nul]).map_err(|_| ConnectorError::Protocol("invalid UTF-8 in BSON cstring".into()))?;
    Ok((s, start + nul + 1))
}

fn read_bson_string(buf: &[u8], pos: usize, end: usize) -> Result<(String, usize), ConnectorError> {
    if pos + 4 > end { return Err(ConnectorError::Protocol("truncated BSON string length".into())); }
    let len = i32::from_le_bytes(buf[pos..pos + 4].try_into().expect("4B"));
    if len < 1 { return Err(ConnectorError::Protocol("BSON string length < 1".into())); }
    let s_end = (pos + 4).checked_add(len as usize).ok_or_else(|| ConnectorError::Protocol("BSON string overflow".into()))?;
    if s_end > end || buf[s_end - 1] != 0 { return Err(ConnectorError::Protocol("truncated or unterminated BSON string".into())); }
    let s = std::str::from_utf8(&buf[pos + 4..s_end - 1]).map_err(|_| ConnectorError::Protocol("invalid UTF-8 in BSON string".into()))?;
    Ok((s.to_string(), s_end))
}

fn decode_doc_at(bytes: &[u8], start: usize, depth: usize) -> Result<(Map<String, Value>, usize), ConnectorError> {
    if depth > MAX_BSON_DEPTH {
        return Err(ConnectorError::Protocol(format!("BSON nesting exceeds MAX_BSON_DEPTH ({MAX_BSON_DEPTH})")));
    }
    if start + 5 > bytes.len() { return Err(ConnectorError::Protocol("truncated BSON document header".into())); }
    let len = i32::from_le_bytes(bytes[start..start + 4].try_into().expect("4B"));
    if len < 5 || (len as usize) > MAX_BSON_DOC_BYTES {
        return Err(ConnectorError::Protocol(format!("invalid BSON document length {len}")));
    }
    let doc_end = start.checked_add(len as usize).ok_or_else(|| ConnectorError::Protocol("BSON doc end overflow".into()))?;
    if doc_end > bytes.len() || bytes[doc_end - 1] != 0 {
        return Err(ConnectorError::Protocol("truncated BSON document or missing NUL terminator".into()));
    }
    let (body_end, mut pos, mut map) = (doc_end - 1, start + 4, Map::new());
    while pos < body_end {
        let tag = bytes[pos];
        pos += 1;
        let (key, next) = read_cstring(bytes, pos, body_end)?;
        let key_owned = key.to_string();
        let (val, next_pos) = decode_value(tag, bytes, next, body_end, depth)?;
        pos = next_pos;
        map.insert(key_owned, val);
    }
    Ok((map, len as usize))
}

fn decode_value(tag: u8, b: &[u8], pos: usize, end: usize, depth: usize) -> Result<(Value, usize), ConnectorError> {
    let wrap1 = |k: &str, v: Value| {
        let mut m = Map::with_capacity(1);
        m.insert(k.to_string(), v);
        Value::Object(m)
    };
    match tag {
        0x01 => {
            if pos + 8 > end { return Err(ConnectorError::Protocol("truncated BSON double".into())); }
            let f = f64::from_le_bytes(b[pos..pos + 8].try_into().expect("8B"));
            Ok((wrap1("$numberDouble", Value::String(format_double_extjson(f))), pos + 8))
        }
        0x02 => { let (s, next) = read_bson_string(b, pos, end)?; Ok((Value::String(s), next)) }
        0x03 => { let (m, c) = decode_doc_at(b, pos, depth + 1)?; Ok((Value::Object(m), pos + c)) }
        0x04 => {
            if depth + 1 > MAX_BSON_DEPTH { return Err(ConnectorError::Protocol("BSON array exceeds MAX_BSON_DEPTH".into())); }
            if pos + 5 > end { return Err(ConnectorError::Protocol("truncated BSON array".into())); }
            let len = i32::from_le_bytes(b[pos..pos + 4].try_into().expect("4B"));
            if len < 5 || pos + (len as usize) > end || b[pos + (len as usize) - 1] != 0 {
                return Err(ConnectorError::Protocol("malformed BSON array".into()));
            }
            let (a_end, mut p, mut arr) = (pos + (len as usize) - 1, pos + 4, Vec::new());
            while p < a_end {
                let etag = b[p];
                let (_, np) = read_cstring(b, p + 1, a_end)?;
                let (v, np2) = decode_value(etag, b, np, a_end, depth + 1)?;
                arr.push(v);
                p = np2;
            }
            Ok((Value::Array(arr), pos + len as usize))
        }
        0x05 => {
            if pos + 5 > end { return Err(ConnectorError::Protocol("truncated BSON binary".into())); }
            let len = i32::from_le_bytes(b[pos..pos + 4].try_into().expect("4B"));
            if len < 0 { return Err(ConnectorError::Protocol("negative BSON binary length".into())); }
            let subtype = b[pos + 4];
            let d_end = (pos + 5).checked_add(len as usize).ok_or_else(|| ConnectorError::Protocol("BSON binary overflow".into()))?;
            if d_end > end { return Err(ConnectorError::Protocol("truncated BSON binary payload".into())); }
            let mut inner = Map::with_capacity(2);
            inner.insert("base64".into(), Value::String(base64_encode(&b[pos + 5..d_end])));
            inner.insert("subType".into(), Value::String(format!("{subtype:02x}")));
            Ok((wrap1("$binary", Value::Object(inner)), d_end))
        }
        0x06 => Ok((wrap1("$undefined", Value::Bool(true)), pos)),
        0x07 => {
            if pos + 12 > end { return Err(ConnectorError::Protocol("truncated BSON ObjectId".into())); }
            Ok((wrap1("$oid", Value::String(hex_lower(&b[pos..pos + 12]))), pos + 12))
        }
        0x08 => {
            if pos >= end { return Err(ConnectorError::Protocol("truncated BSON bool".into())); }
            match b[pos] {
                0 => Ok((Value::Bool(false), pos + 1)),
                1 => Ok((Value::Bool(true), pos + 1)),
                other => Err(ConnectorError::Protocol(format!("invalid BSON bool byte {other}"))),
            }
        }
        0x09 => {
            if pos + 8 > end { return Err(ConnectorError::Protocol("truncated BSON datetime".into())); }
            let ms = i64::from_le_bytes(b[pos..pos + 8].try_into().expect("8B"));
            Ok((wrap1("$date", wrap1("$numberLong", Value::String(ms.to_string()))), pos + 8))
        }
        0x0A => Ok((Value::Null, pos)),
        0x0B => {
            let (pat, p1) = read_cstring(b, pos, end)?;
            let (opt, p2) = read_cstring(b, p1, end)?;
            let mut inner = Map::with_capacity(2);
            inner.insert("pattern".into(), Value::String(pat.to_string()));
            inner.insert("options".into(), Value::String(opt.to_string()));
            Ok((wrap1("$regularExpression", Value::Object(inner)), p2))
        }
        0x0D => { let (code, next) = read_bson_string(b, pos, end)?; Ok((wrap1("$code", Value::String(code)), next)) }
        0x0F => {
            if pos + 4 > end { return Err(ConnectorError::Protocol("truncated BSON code_w_scope".into())); }
            let total = i32::from_le_bytes(b[pos..pos + 4].try_into().expect("4B"));
            if total < 14 || pos + (total as usize) > end { return Err(ConnectorError::Protocol("invalid BSON code_w_scope length".into())); }
            let (code, p1) = read_bson_string(b, pos + 4, pos + total as usize)?;
            let (scope, consumed) = decode_doc_at(b, p1, depth + 1)?;
            if p1 + consumed != pos + total as usize { return Err(ConnectorError::Protocol("code_w_scope length mismatch".into())); }
            let mut m = Map::with_capacity(2);
            m.insert("$code".into(), Value::String(code));
            m.insert("$scope".into(), Value::Object(scope));
            Ok((Value::Object(m), pos + total as usize))
        }
        0x10 => {
            if pos + 4 > end { return Err(ConnectorError::Protocol("truncated BSON int32".into())); }
            let n = i32::from_le_bytes(b[pos..pos + 4].try_into().expect("4B"));
            Ok((wrap1("$numberInt", Value::String(n.to_string())), pos + 4))
        }
        0x11 => {
            if pos + 8 > end { return Err(ConnectorError::Protocol("truncated BSON timestamp".into())); }
            let inc = u32::from_le_bytes(b[pos..pos + 4].try_into().expect("4B"));
            let ts = u32::from_le_bytes(b[pos + 4..pos + 8].try_into().expect("4B"));
            let mut inner = Map::with_capacity(2);
            inner.insert("t".into(), Value::Number(Number::from(ts)));
            inner.insert("i".into(), Value::Number(Number::from(inc)));
            Ok((wrap1("$timestamp", Value::Object(inner)), pos + 8))
        }
        0x12 => {
            if pos + 8 > end { return Err(ConnectorError::Protocol("truncated BSON int64".into())); }
            let n = i64::from_le_bytes(b[pos..pos + 8].try_into().expect("8B"));
            Ok((wrap1("$numberLong", Value::String(n.to_string())), pos + 8))
        }
        0x13 => {
            if pos + 16 > end { return Err(ConnectorError::Protocol("truncated BSON decimal128".into())); }
            let raw: [u8; 16] = b[pos..pos + 16].try_into().expect("16B");
            Ok((wrap1("$numberDecimal", Value::String(decode_decimal128_bid(raw))), pos + 16))
        }
        0x7F => Ok((wrap1("$maxKey", Value::Number(Number::from(1))), pos)),
        0xFF => Ok((wrap1("$minKey", Value::Number(Number::from(1))), pos)),
        other => Err(ConnectorError::Protocol(format!("unsupported BSON element tag {other:#04x}"))),
    }
}

fn format_double_extjson(f: f64) -> String {
    if f.is_nan() { return "NaN".into(); }
    if f.is_infinite() { return if f.is_sign_negative() { "-Infinity" } else { "Infinity" }.into(); }
    if f == 0.0 { return if f.is_sign_negative() { "-0.0" } else { "0.0" }.into(); }
    let s = f.to_string();
    if !s.contains('.') && !s.contains('e') && !s.contains('E') { format!("{s}.0") } else { s }
}
