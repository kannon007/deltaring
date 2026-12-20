//! Zero-DOM RFC 8259 JSON path byte-span masker for Commercial C2 (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, bounded recursion
//! (`MAX_JSON_DEPTH = 64`). Validates the entire JSON object through EOF, locates byte spans of
//! matched dot-paths, and splices masked replacements in ONE linear copy (`Ok(None)` = zero-copy).

#![forbid(unsafe_code)]

use std::borrow::Cow;

use crate::privacy_crypto::DomainHmacKey;
use crate::privacy_eval::apply_scalar_mask_str_with_hk;
use crate::privacy_mask::MaskRuleKind;
use crate::stdlib_sync::json_scanner::MAX_JSON_DEPTH;

struct MatchedSpan<'a> {
    start: usize,
    end: usize,
    is_string: bool,
    is_null: bool,
    decoded: Cow<'a, str>,
    rule_idx: usize,
}

/// Validates `raw` as an RFC 8259 JSON object and masks every matched dot-separated path in place.
pub(crate) fn mask_json_object_in_place(
    raw: &str,
    paths: &[Vec<&str>],
    kinds: &[&MaskRuleKind],
    hoisted_keys: &[Option<DomainHmacKey>],
    key: &[u8],
    default_domain: &str,
) -> Result<Option<String>, ()> {
    let mut sc = SpanScanner { bytes: raw.as_bytes(), src: raw, pos: 0 };
    let max_depth = paths.iter().map(Vec::len).max().unwrap_or(0);
    let mut stack: Vec<Cow<'_, str>> = Vec::with_capacity(max_depth);
    let mut spans: Vec<MatchedSpan<'_>> = Vec::new();

    sc.skip_ws();
    if sc.peek() != Some(b'{') { return Err(()); }
    sc.scan_object(1, paths, max_depth, &mut stack, &mut spans)?;
    sc.skip_ws();
    if sc.pos != sc.bytes.len() { return Err(()); }
    if spans.is_empty() { return Ok(None); }

    let mut out = String::with_capacity(raw.len() + 64);
    let mut cursor = 0usize;
    for sp in spans {
        if sp.start < cursor || sp.end > raw.len() { continue; }
        out.push_str(&raw[cursor..sp.start]);
        if sp.is_null {
            out.push_str("null");
        } else {
            let hk = hoisted_keys.get(sp.rule_idx).and_then(|o| o.as_ref());
            emit_masked_json_token(&mut out, &sp, kinds[sp.rule_idx], hk, key, default_domain);
        }
        cursor = sp.end;
    }
    out.push_str(&raw[cursor..]);
    Ok(Some(out))
}

fn emit_masked_json_token(
    out: &mut String,
    sp: &MatchedSpan<'_>,
    kind: &MaskRuleKind,
    hk: Option<&DomainHmacKey>,
    key: &[u8],
    default_domain: &str,
) {
    match kind {
        MaskRuleKind::RedactNull => out.push_str("null"),
        MaskRuleKind::NumericPerturb { max_pct, domain } if !sp.is_string => {
            let owned_hk;
            let key_ref = match hk {
                Some(h) => h,
                None => {
                    owned_hk = DomainHmacKey::new(key, domain.as_deref().unwrap_or(default_domain));
                    &owned_hk
                }
            };
            if let Ok(iv) = sp.decoded.parse::<i64>() {
                out.push_str(&key_ref.perturb_i64(iv, *max_pct).to_string());
            } else if let Some(p) = sp.decoded.parse::<f64>().ok().and_then(|fv| key_ref.perturb_f64(fv, *max_pct)) {
                out.push_str(&p.to_string());
            } else {
                out.push_str("null");
            }
        }
        _ => match apply_scalar_mask_str_with_hk(&sp.decoded, kind, hk, key, default_domain) {
            Some(s) => write_json_escaped_string(out, &s),
            None => out.push_str("null"),
        },
    }
}

fn write_json_escaped_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

struct SpanScanner<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
}

impl<'a> SpanScanner<'a> {
    #[inline] fn peek(&self) -> Option<u8> { self.bytes.get(self.pos).copied() }
    #[inline] fn next_byte(&mut self) -> Option<u8> { let b = self.peek()?; self.pos += 1; Some(b) }
    #[inline] fn skip_ws(&mut self) { while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) { self.pos += 1; } }

    fn push_span(
        &self,
        exact: Option<usize>,
        start: usize,
        is_string: bool,
        is_null: bool,
        decoded: Cow<'a, str>,
        spans: &mut Vec<MatchedSpan<'a>>,
    ) {
        if let Some(rule_idx) = exact {
            spans.push(MatchedSpan { start, end: self.pos, is_string, is_null, decoded, rule_idx });
        }
    }

    fn scan_object(
        &mut self,
        depth: usize,
        paths: &[Vec<&str>],
        max_depth: usize,
        stack: &mut Vec<Cow<'a, str>>,
        spans: &mut Vec<MatchedSpan<'a>>,
    ) -> Result<(), ()> {
        if depth > MAX_JSON_DEPTH || self.next_byte() != Some(b'{') { return Err(()); }
        self.skip_ws();
        if self.peek() == Some(b'}') { self.pos += 1; return Ok(()); }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.next_byte() != Some(b':') { return Err(()); }
            self.skip_ws();

            let track = depth <= max_depth;
            if track { stack.push(key); }
            let exact = if track { find_exact(paths, stack) } else { None };
            let recurse = track && exact.is_none() && has_prefix(paths, stack);
            let start = self.pos;

            match self.peek() {
                Some(b'"') => {
                    let dec = self.parse_string()?;
                    self.push_span(exact, start, true, false, dec, spans);
                }
                Some(b'{') => {
                    if recurse { self.scan_object(depth + 1, paths, max_depth, stack, spans)?; }
                    else { self.skip_container(depth + 1, b'{', b'}')?; }
                    self.push_span(exact, start, false, false, Cow::Borrowed(&self.src[start..self.pos]), spans);
                }
                Some(b'[') => {
                    self.skip_container(depth + 1, b'[', b']')?;
                    self.push_span(exact, start, false, false, Cow::Borrowed(&self.src[start..self.pos]), spans);
                }
                Some(b't') => { self.expect_lit(b"true")?; self.push_span(exact, start, false, false, Cow::Borrowed("true"), spans); }
                Some(b'f') => { self.expect_lit(b"false")?; self.push_span(exact, start, false, false, Cow::Borrowed("false"), spans); }
                Some(b'n') => { self.expect_lit(b"null")?; self.push_span(exact, start, false, true, Cow::Borrowed(""), spans); }
                Some(b'-' | b'0'..=b'9') => {
                    self.skip_number()?;
                    self.push_span(exact, start, false, false, Cow::Borrowed(&self.src[start..self.pos]), spans);
                }
                _ => return Err(()),
            }

            if track { stack.pop(); }
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b'}') => return Ok(()),
                _ => return Err(()),
            }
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
        if depth > MAX_JSON_DEPTH || self.next_byte() != Some(open) { return Err(()); }
        self.skip_ws();
        if self.peek() == Some(close) { self.pos += 1; return Ok(()); }
        loop {
            self.skip_ws();
            if open == b'{' {
                let _ = self.parse_string()?;
                self.skip_ws();
                if self.next_byte() != Some(b':') { return Err(()); }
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
        if self.peek() == Some(b'-') { self.pos += 1; }
        match self.next_byte() {
            Some(b'0') => {}
            Some(b'1'..=b'9') => while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; },
            _ => return Err(()),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) { return Err(()); }
            while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) { self.pos += 1; }
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) { return Err(()); }
            while matches!(self.peek(), Some(b'0'..=b'9')) { self.pos += 1; }
        }
        Ok(())
    }

    fn parse_string(&mut self) -> Result<Cow<'a, str>, ()> {
        if self.next_byte() != Some(b'"') { return Err(()); }
        let start = self.pos;
        let mut owned: Option<String> = None;
        while let Some(b) = self.peek() {
            if b == b'"' {
                let end = self.pos;
                self.pos += 1;
                return Ok(owned.map_or(Cow::Borrowed(&self.src[start..end]), Cow::Owned));
            }
            if b < 0x20 { return Err(()); }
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
            b'"' => Ok('"'), b'\\' => Ok('\\'), b'/' => Ok('/'),
            b'b' => Ok('\u{0008}'), b'f' => Ok('\u{000C}'),
            b'n' => Ok('\n'), b'r' => Ok('\r'), b't' => Ok('\t'),
            b'u' => {
                let code = self.parse_hex4()?;
                if (0xD800..=0xDBFF).contains(&code) {
                    if self.next_byte() != Some(b'\\') || self.next_byte() != Some(b'u') { return Err(()); }
                    let low = self.parse_hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&low) { return Err(()); }
                    char::from_u32(0x10000 + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00))).ok_or(())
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

fn find_exact(paths: &[Vec<&str>], stack: &[Cow<'_, str>]) -> Option<usize> {
    paths.iter().position(|p| p.len() == stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref()))
}

fn has_prefix(paths: &[Vec<&str>], stack: &[Cow<'_, str>]) -> bool {
    paths.iter().any(|p| p.len() > stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref()))
}
