//! Zero-DOM RFC 8259 Single-Pass JSON Object & CDC Envelope Byte Scanner (`formats::json_scan`).
//!
//! Validates full JSON syntax through EOF (`MAX_JSON_DEPTH = 64`), returning zero-copy
//! `Cow::Borrowed(&str)` for unescaped strings, numbers, bools, and nested JSON slices.

use std::borrow::Cow;

pub(crate) const MAX_JSON_DEPTH: usize = 64;

#[derive(Debug)]
pub(crate) enum JsonToken<'a> {
    Null,
    Bool(bool),
    Number(&'a str),
    String(Cow<'a, str>),
    RawJson(&'a str),
}

#[derive(Debug, Default)]
pub(crate) struct CdcEnvelopeSlices<'a> {
    pub(crate) op: Option<Cow<'a, str>>,
    pub(crate) before: Option<&'a str>,
    pub(crate) after: Option<&'a str>,
    pub(crate) ts_ms: Option<i64>,
}

/// Scans a single top-level JSON object and invokes `on_field(key, token)` for each member.
pub(crate) fn scan_flat_object<'a>(
    raw: &'a str,
    on_field: &mut dyn FnMut(&str, JsonToken<'a>),
) -> Result<(), ()> {
    let mut s = Scanner { bytes: raw.as_bytes(), src: raw, pos: 0 };
    s.skip_ws();
    if s.next_byte() != Some(b'{') {
        return Err(());
    }
    s.skip_ws();
    if s.peek() == Some(b'}') {
        s.pos += 1;
        s.skip_ws();
        return if s.pos == s.bytes.len() { Ok(()) } else { Err(()) };
    }
    loop {
        s.skip_ws();
        let key = s.parse_string()?;
        s.skip_ws();
        if s.next_byte() != Some(b':') {
            return Err(());
        }
        s.skip_ws();
        let tok = s.parse_token(1)?;
        on_field(key.as_ref(), tok);
        s.skip_ws();
        match s.next_byte() {
            Some(b',') => continue,
            Some(b'}') => break,
            _ => return Err(()),
        }
    }
    s.skip_ws();
    if s.pos == s.bytes.len() { Ok(()) } else { Err(()) }
}

/// Single-pass zero-DOM extractor for generic / Debezium CDC JSON envelopes.
/// Auto-unwraps optional `{"schema":..., "payload": { ... }}` wrapper if `op` is inside `payload`.
pub(crate) fn scan_cdc_envelope<'a>(
    raw: &'a str,
    op_field: &str,
    before_field: &str,
    after_field: &str,
    ts_field: &str,
) -> Result<CdcEnvelopeSlices<'a>, ()> {
    scan_cdc_envelope_inner(raw, op_field, before_field, after_field, ts_field, true)
}

fn scan_cdc_envelope_inner<'a>(
    raw: &'a str,
    op_field: &str,
    before_field: &str,
    after_field: &str,
    ts_field: &str,
    allow_unwrap_payload: bool,
) -> Result<CdcEnvelopeSlices<'a>, ()> {
    let mut out = CdcEnvelopeSlices::default();
    let mut payload_slice: Option<&'a str> = None;
    scan_flat_object(raw, &mut |k, tok| {
        if k == op_field {
            if let JsonToken::String(s) = tok { out.op = Some(s); }
        } else if k == before_field {
            if let JsonToken::RawJson(j) = tok {
                if j.starts_with('{') { out.before = Some(j); }
            }
        } else if k == after_field {
            if let JsonToken::RawJson(j) = tok {
                if j.starts_with('{') { out.after = Some(j); }
            }
        } else if k == ts_field {
            if let JsonToken::Number(n) = tok {
                out.ts_ms = n.parse::<i64>().ok();
            }
        } else if allow_unwrap_payload && k == "payload" {
            if let JsonToken::RawJson(j) = tok {
                if j.starts_with('{') { payload_slice = Some(j); }
            }
        }
    })?;
    if allow_unwrap_payload && out.op.is_none() {
        if let Some(inner) = payload_slice {
            return scan_cdc_envelope_inner(inner, op_field, before_field, after_field, ts_field, false);
        }
    }
    Ok(out)
}

struct Scanner<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
}

impl<'a> Scanner<'a> {
    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn next_byte(&mut self) -> Option<u8> {
        let b = self.peek()?;
        self.pos += 1;
        Some(b)
    }

    #[inline]
    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn parse_token(&mut self, depth: usize) -> Result<JsonToken<'a>, ()> {
        let start = self.pos;
        match self.peek() {
            Some(b'"') => Ok(JsonToken::String(self.parse_string()?)),
            Some(b'{') => {
                self.skip_container(depth + 1, b'{', b'}')?;
                Ok(JsonToken::RawJson(&self.src[start..self.pos]))
            }
            Some(b'[') => {
                self.skip_container(depth + 1, b'[', b']')?;
                Ok(JsonToken::RawJson(&self.src[start..self.pos]))
            }
            Some(b't') => {
                self.expect_lit(b"true")?;
                Ok(JsonToken::Bool(true))
            }
            Some(b'f') => {
                self.expect_lit(b"false")?;
                Ok(JsonToken::Bool(false))
            }
            Some(b'n') => {
                self.expect_lit(b"null")?;
                Ok(JsonToken::Null)
            }
            Some(b'-' | b'0'..=b'9') => {
                self.skip_number()?;
                Ok(JsonToken::Number(&self.src[start..self.pos]))
            }
            _ => Err(()),
        }
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.parse_string().map(|_| ()),
            Some(b'{') => self.skip_container(depth, b'{', b'}'),
            Some(b'[') => self.skip_container(depth, b'[', b']'),
            Some(b't') => self.expect_lit(b"true"),
            Some(b'f') => self.expect_lit(b"false"),
            Some(b'n') => self.expect_lit(b"null"),
            Some(b'-' | b'0'..=b'9') => self.skip_number(),
            _ => Err(()),
        }
    }

    fn skip_container(&mut self, depth: usize, open: u8, close: u8) -> Result<(), ()> {
        if depth > MAX_JSON_DEPTH || self.next_byte() != Some(open) {
            return Err(());
        }
        self.skip_ws();
        if self.peek() == Some(close) {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            if open == b'{' {
                let _ = self.parse_string()?;
                self.skip_ws();
                if self.next_byte() != Some(b':') {
                    return Err(());
                }
            }
            self.skip_value(depth + 1)?;
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b) if b == close => return Ok(()),
                _ => return Err(()),
            }
        }
    }

    fn expect_lit(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(())
        }
    }

    fn skip_number(&mut self) -> Result<(), ()> {
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.next_byte() {
            Some(b'0') => {}
            Some(b'1'..=b'9') => while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; },
            _ => return Err(()),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) { self.pos += 1; }
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; }
        }
        Ok(())
    }

    fn parse_string(&mut self) -> Result<Cow<'a, str>, ()> {
        if self.next_byte() != Some(b'"') {
            return Err(());
        }
        let start = self.pos;
        let mut owned: Option<String> = None;
        while let Some(b) = self.peek() {
            if b == b'"' {
                let end = self.pos;
                self.pos += 1;
                return Ok(match owned {
                    Some(s) => Cow::Owned(s),
                    None => Cow::Borrowed(&self.src[start..end]),
                });
            }
            if b < 0x20 {
                return Err(());
            }
            if b == b'\\' {
                let buf = owned.get_or_insert_with(|| self.src[start..self.pos].to_string());
                self.pos += 1;
                buf.push(self.parse_escape()?);
            } else {
                let ch = self.src[self.pos..].chars().next().ok_or(())?;
                if let Some(ref mut buf) = owned { buf.push(ch); }
                self.pos += ch.len_utf8();
            }
        }
        Err(())
    }

    fn parse_escape(&mut self) -> Result<char, ()> {
        match self.next_byte().ok_or(())? {
            b'"' => Ok('"'),
            b'\\' => Ok('\\'),
            b'/' => Ok('/'),
            b'b' => Ok('\u{0008}'),
            b'f' => Ok('\u{000C}'),
            b'n' => Ok('\n'),
            b'r' => Ok('\r'),
            b't' => Ok('\t'),
            b'u' => {
                let code = self.parse_hex4()?;
                if (0xD800..=0xDBFF).contains(&code) {
                    if self.next_byte() != Some(b'\\') || self.next_byte() != Some(b'u') {
                        return Err(());
                    }
                    let low = self.parse_hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&low) {
                        return Err(());
                    }
                    let combined = 0x10000 + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
                    char::from_u32(combined).ok_or(())
                } else if (0xDC00..=0xDFFF).contains(&code) {
                    Err(())
                } else {
                    char::from_u32(u32::from(code)).ok_or(())
                }
            }
            _ => Err(()),
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, ()> {
        let mut val = 0u16;
        for _ in 0..4 {
            let d = match self.next_byte().ok_or(())? {
                b @ b'0'..=b'9' => u16::from(b - b'0'),
                b @ b'a'..=b'f' => u16::from(b - b'a' + 10),
                b @ b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(()),
            };
            val = (val << 4) | d;
        }
        Ok(val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_sn_15_unwraps_at_most_one_debezium_payload_envelope() {
        let single = r#"{"schema":{},"payload":{"op":"c","after":{"id":1},"ts_ms":42}}"#;
        let out = scan_cdc_envelope(single, "op", "before", "after", "ts_ms").unwrap();
        assert_eq!(out.op.as_deref(), Some("c"));
        assert_eq!(out.after, Some(r#"{"id":1}"#));
        assert_eq!(out.ts_ms, Some(42));

        let mut deep = String::from(r#"{"op":"c","after":{"id":1}}"#);
        for _ in 0..60 {
            deep = format!(r#"{{"payload":{deep}}}"#);
        }
        let deep_out = scan_cdc_envelope(&deep, "op", "before", "after", "ts_ms").unwrap();
        assert!(deep_out.op.is_none(), "must not recursively unwrap >1 payload level");
    }
}
