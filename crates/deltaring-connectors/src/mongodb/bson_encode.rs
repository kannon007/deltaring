//! Pure Safe-Rust BSON 1.1 Encoder (`mongodb::bson_encode`), paired with [`super::bson_codec`].
//!
//! Bijectively encodes Canonical Extended JSON v2 wrappers (`$oid`, `$numberInt`, `$numberLong`,
//! `$numberDouble`, `$numberDecimal`, `$date`, `$binary`, `$timestamp`, `$regularExpression`,
//! `$code`, `$scope`, `$undefined`, `$minKey`, `$maxKey`) and ordered `OP_MSG` command documents.

use deltaring_connector::ConnectorError;
use serde_json::{Map, Value};

use crate::auth_crypto::base64_decode;

use super::bson_codec::{validate_raw_bson_doc, BsonArg, MAX_BSON_DEPTH, MAX_BSON_DOC_BYTES};
use super::bson_decimal::encode_decimal128_bid;

/// Encodes a Canonical Extended JSON v2 [`Map<String, Value>`] into BSON 1.1 bytes.
pub fn encode_extjson_doc(doc: &Map<String, Value>) -> Result<Vec<u8>, ConnectorError> {
    let mut out = Vec::with_capacity(64);
    encode_map_into(doc, &mut out, 0)?;
    Ok(out)
}

/// Encodes ordered `(key, BsonArg)` pairs into a BSON 1.1 document (preserving command-name-first
/// field order required by MongoDB `OP_MSG` commands).
pub fn encode_bson_ordered_doc(entries: &[(&str, BsonArg<'_>)]) -> Result<Vec<u8>, ConnectorError> {
    let mut out = Vec::with_capacity(128);
    let start = out.len();
    out.extend_from_slice(&0i32.to_le_bytes());
    for (k, arg) in entries {
        match arg {
            BsonArg::Json(v) => encode_element(k, v, &mut out, 0)?,
            BsonArg::RawDoc(raw) => {
                validate_raw_bson_doc(raw)?;
                out.push(0x03);
                write_cstring(k, &mut out)?;
                out.extend_from_slice(raw);
            }
            BsonArg::RawArray(docs) => {
                out.push(0x04);
                write_cstring(k, &mut out)?;
                let a_start = out.len();
                out.extend_from_slice(&0i32.to_le_bytes());
                for (idx, raw) in docs.iter().enumerate() {
                    validate_raw_bson_doc(raw)?;
                    out.push(0x03);
                    write_cstring(&idx.to_string(), &mut out)?;
                    out.extend_from_slice(raw);
                }
                out.push(0x00);
                patch_doc_len(&mut out, a_start)?;
            }
        }
    }
    out.push(0x00);
    patch_doc_len(&mut out, start)?;
    Ok(out)
}

fn write_cstring(s: &str, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    if s.as_bytes().contains(&0) {
        return Err(ConnectorError::InvalidInput("BSON key/cstring must not contain NUL byte".into()));
    }
    out.extend_from_slice(s.as_bytes());
    out.push(0);
    Ok(())
}

fn write_bson_string(s: &str, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    let len = i32::try_from(s.len() + 1).map_err(|_| ConnectorError::Protocol("BSON string too large".into()))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    out.push(0);
    Ok(())
}

fn patch_doc_len(out: &mut [u8], start: usize) -> Result<(), ConnectorError> {
    let len = out.len() - start;
    if len > MAX_BSON_DOC_BYTES {
        return Err(ConnectorError::Protocol(format!("BSON document {len}B exceeds {MAX_BSON_DOC_BYTES}B limit")));
    }
    out[start..start + 4].copy_from_slice(&(len as i32).to_le_bytes());
    Ok(())
}

fn encode_map_into(doc: &Map<String, Value>, out: &mut Vec<u8>, depth: usize) -> Result<(), ConnectorError> {
    if depth > MAX_BSON_DEPTH {
        return Err(ConnectorError::Protocol(format!("BSON encode exceeds MAX_BSON_DEPTH ({MAX_BSON_DEPTH})")));
    }
    let start = out.len();
    out.extend_from_slice(&0i32.to_le_bytes());
    for (k, v) in doc {
        encode_element(k, v, out, depth)?;
    }
    out.push(0);
    patch_doc_len(out, start)
}

fn encode_element(key: &str, val: &Value, out: &mut Vec<u8>, depth: usize) -> Result<(), ConnectorError> {
    match val {
        Value::Null => { out.push(0x0A); write_cstring(key, out)?; }
        Value::Bool(b) => { out.push(0x08); write_cstring(key, out)?; out.push(u8::from(*b)); }
        Value::String(s) => { out.push(0x02); write_cstring(key, out)?; write_bson_string(s, out)?; }
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32v) = i32::try_from(i) {
                    out.push(0x10); write_cstring(key, out)?; out.extend_from_slice(&i32v.to_le_bytes());
                } else {
                    out.push(0x12); write_cstring(key, out)?; out.extend_from_slice(&i.to_le_bytes());
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(i) = i64::try_from(u) {
                    out.push(0x12); write_cstring(key, out)?; out.extend_from_slice(&i.to_le_bytes());
                } else {
                    out.push(0x01); write_cstring(key, out)?; out.extend_from_slice(&(u as f64).to_le_bytes());
                }
            } else if let Some(f) = n.as_f64() {
                out.push(0x01); write_cstring(key, out)?; out.extend_from_slice(&f.to_le_bytes());
            }
        }
        Value::Array(arr) => {
            if depth + 1 > MAX_BSON_DEPTH { return Err(ConnectorError::Protocol("BSON array exceeds MAX_BSON_DEPTH".into())); }
            out.push(0x04);
            write_cstring(key, out)?;
            let start = out.len();
            out.extend_from_slice(&0i32.to_le_bytes());
            for (idx, item) in arr.iter().enumerate() {
                encode_element(&idx.to_string(), item, out, depth + 1)?;
            }
            out.push(0);
            patch_doc_len(out, start)?;
        }
        Value::Object(m) => {
            if !try_encode_extjson_wrapper(key, m, out, depth)? {
                out.push(0x03);
                write_cstring(key, out)?;
                encode_map_into(m, out, depth + 1)?;
            }
        }
    }
    Ok(())
}

fn try_encode_extjson_wrapper(key: &str, m: &Map<String, Value>, out: &mut Vec<u8>, depth: usize) -> Result<bool, ConnectorError> {
    if m.len() == 2 && m.contains_key("$code") && m.contains_key("$scope") {
        let code = m.get("$code").and_then(Value::as_str).ok_or_else(|| ConnectorError::Protocol("$code must be string".into()))?;
        let Value::Object(scope) = m.get("$scope").expect("$scope") else {
            return Err(ConnectorError::Protocol("$scope must be object".into()));
        };
        out.push(0x0F);
        write_cstring(key, out)?;
        let start = out.len();
        out.extend_from_slice(&0i32.to_le_bytes());
        write_bson_string(code, out)?;
        encode_map_into(scope, out, depth + 1)?;
        patch_doc_len(out, start)?;
        return Ok(true);
    }
    if m.len() != 1 { return Ok(false); }
    let (wk, wv) = m.iter().next().expect("len == 1");
    match wk.as_str() {
        "$oid" => {
            let hex = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$oid must be 24-hex string".into()))?;
            let raw = decode_hex_12(hex)?;
            out.push(0x07); write_cstring(key, out)?; out.extend_from_slice(&raw);
        }
        "$numberInt" => {
            let s = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$numberInt must be string".into()))?;
            let n: i32 = s.parse().map_err(|_| ConnectorError::Protocol(format!("invalid $numberInt '{s}'")))?;
            out.push(0x10); write_cstring(key, out)?; out.extend_from_slice(&n.to_le_bytes());
        }
        "$numberLong" => {
            let s = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$numberLong must be string".into()))?;
            let n: i64 = s.parse().map_err(|_| ConnectorError::Protocol(format!("invalid $numberLong '{s}'")))?;
            out.push(0x12); write_cstring(key, out)?; out.extend_from_slice(&n.to_le_bytes());
        }
        "$numberDouble" => {
            let s = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$numberDouble must be string".into()))?;
            let f = match s {
                "NaN" => f64::NAN,
                "Infinity" => f64::INFINITY,
                "-Infinity" => f64::NEG_INFINITY,
                other => other.parse::<f64>().map_err(|_| ConnectorError::Protocol(format!("invalid $numberDouble '{s}'")))?,
            };
            out.push(0x01); write_cstring(key, out)?; out.extend_from_slice(&f.to_le_bytes());
        }
        "$numberDecimal" => {
            let s = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$numberDecimal must be string".into()))?;
            let bid = encode_decimal128_bid(s)?;
            out.push(0x13); write_cstring(key, out)?; out.extend_from_slice(&bid);
        }
        "$date" => {
            let ms = match wv {
                Value::Object(dm) if dm.len() == 1 => dm.get("$numberLong").and_then(Value::as_str)
                    .and_then(|s| s.parse::<i64>().ok())
                    .ok_or_else(|| ConnectorError::Protocol("invalid $date.$numberLong".into()))?,
                Value::String(iso) => parse_iso8601_millis(iso)?,
                Value::Number(n) => n.as_i64().ok_or_else(|| ConnectorError::Protocol("invalid numeric $date".into()))?,
                _ => return Err(ConnectorError::Protocol("invalid $date value".into())),
            };
            out.push(0x09); write_cstring(key, out)?; out.extend_from_slice(&ms.to_le_bytes());
        }
        "$binary" => {
            let Value::Object(bm) = wv else { return Err(ConnectorError::Protocol("$binary must be object".into())); };
            let b64 = bm.get("base64").and_then(Value::as_str).ok_or_else(|| ConnectorError::Protocol("$binary missing base64".into()))?;
            let st = bm.get("subType").and_then(Value::as_str).ok_or_else(|| ConnectorError::Protocol("$binary missing subType".into()))?;
            let subtype = u8::from_str_radix(st, 16).map_err(|_| ConnectorError::Protocol(format!("invalid $binary.subType '{st}'")))?;
            let bytes = base64_decode(b64).map_err(|e| ConnectorError::Protocol(format!("invalid $binary.base64: {e}")))?;
            let blen = i32::try_from(bytes.len()).map_err(|_| ConnectorError::Protocol("BSON binary too large".into()))?;
            out.push(0x05); write_cstring(key, out)?; out.extend_from_slice(&blen.to_le_bytes()); out.push(subtype); out.extend_from_slice(&bytes);
        }
        "$timestamp" => {
            let Value::Object(tm) = wv else { return Err(ConnectorError::Protocol("$timestamp must be object".into())); };
            let t = tm.get("t").and_then(Value::as_u64).and_then(|x| u32::try_from(x).ok()).ok_or_else(|| ConnectorError::Protocol("invalid $timestamp.t".into()))?;
            let i = tm.get("i").and_then(Value::as_u64).and_then(|x| u32::try_from(x).ok()).ok_or_else(|| ConnectorError::Protocol("invalid $timestamp.i".into()))?;
            out.push(0x11); write_cstring(key, out)?; out.extend_from_slice(&i.to_le_bytes()); out.extend_from_slice(&t.to_le_bytes());
        }
        "$regularExpression" => {
            let Value::Object(rm) = wv else { return Err(ConnectorError::Protocol("$regularExpression must be object".into())); };
            let pat = rm.get("pattern").and_then(Value::as_str).ok_or_else(|| ConnectorError::Protocol("missing regex pattern".into()))?;
            let opt = rm.get("options").and_then(Value::as_str).unwrap_or("");
            out.push(0x0B); write_cstring(key, out)?; write_cstring(pat, out)?; write_cstring(opt, out)?;
        }
        "$code" => {
            let code = wv.as_str().ok_or_else(|| ConnectorError::Protocol("$code must be string".into()))?;
            out.push(0x0D); write_cstring(key, out)?; write_bson_string(code, out)?;
        }
        "$undefined" => { out.push(0x06); write_cstring(key, out)?; }
        "$minKey" => { out.push(0xFF); write_cstring(key, out)?; }
        "$maxKey" => { out.push(0x7F); write_cstring(key, out)?; }
        _ => return Ok(false),
    }
    Ok(true)
}

fn decode_hex_12(hex: &str) -> Result<[u8; 12], ConnectorError> {
    if hex.len() != 24 { return Err(ConnectorError::Protocol(format!("invalid $oid length {}", hex.len()))); }
    let (mut out, b) = ([0u8; 12], hex.as_bytes());
    for i in 0..12 { out[i] = (hex_nibble(b[i * 2])? << 4) | hex_nibble(b[i * 2 + 1])?; }
    Ok(out)
}

fn hex_nibble(c: u8) -> Result<u8, ConnectorError> {
    match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        b'A'..=b'F' => Ok(c - b'A' + 10),
        _ => Err(ConnectorError::Protocol("invalid hex digit in $oid".into())),
    }
}

fn parse_ascii_uint(s: &str, label: &str) -> Result<u32, ConnectorError> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ConnectorError::Protocol(format!("invalid ISO {label}")));
    }
    s.parse::<u32>().map_err(|_| ConnectorError::Protocol(format!("invalid ISO {label}")))
}

fn parse_iso8601_millis(iso: &str) -> Result<i64, ConnectorError> {
    let s = iso.trim();
    let b = s.as_bytes();
    if !s.is_ascii() || b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') || b[13] != b':' || b[16] != b':' {
        return Err(ConnectorError::Protocol(format!("invalid ISO-8601 $date '{iso}'")));
    }
    let y = i64::from(parse_ascii_uint(&s[0..4], "year")?);
    let m = parse_ascii_uint(&s[5..7], "month")?;
    let d = parse_ascii_uint(&s[8..10], "day")?;
    let hh = i64::from(parse_ascii_uint(&s[11..13], "hour")?);
    let mm = i64::from(parse_ascii_uint(&s[14..16], "min")?);
    let ss = i64::from(parse_ascii_uint(&s[17..19], "sec")?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 59 {
        return Err(ConnectorError::Protocol(format!("out-of-range ISO-8601 $date '{iso}'")));
    }
    let (mut rem, mut millis) = (&s[19..], 0i64);
    if let Some(after_dot) = rem.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if frac_len == 0 {
            return Err(ConnectorError::Protocol(format!("invalid ISO-8601 fractional seconds '{iso}'")));
        }
        let mut digits = after_dot[..frac_len.min(3)].to_string();
        rem = &after_dot[frac_len..];
        while digits.len() < 3 { digits.push('0'); }
        millis = i64::from(parse_ascii_uint(&digits, "millis")?);
    }
    let tz_secs: i64 = if rem.is_empty() || rem.eq_ignore_ascii_case("z") {
        0
    } else if (rem.starts_with('+') || rem.starts_with('-')) && rem.len() == 6 && rem.as_bytes()[3] == b':' {
        let sign = if rem.starts_with('-') { -1 } else { 1 };
        let th = i64::from(parse_ascii_uint(&rem[1..3], "tz hour")?);
        let tm = i64::from(parse_ascii_uint(&rem[4..6], "tz min")?);
        if th > 23 || tm > 59 {
            return Err(ConnectorError::Protocol(format!("out-of-range ISO-8601 timezone '{rem}'")));
        }
        sign * (th * 3600 + tm * 60)
    } else {
        return Err(ConnectorError::Protocol(format!("unsupported ISO-8601 timezone '{rem}'")));
    };
    let y_adj = y - i64::from(m <= 2);
    let era = y_adj.div_euclid(400);
    let yoe = y_adj.rem_euclid(400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1;
    let days = era * 146_097 + ((yoe * 365 + yoe / 4 - yoe / 100 + doy) as i64) - 719_468;
    Ok((days * 86_400 + hh * 3600 + mm * 60 + ss - tz_secs) * 1000 + millis)
}
