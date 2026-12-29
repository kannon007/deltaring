//! Zero-DOM, `#![forbid(unsafe_code)]` RFC 8259 JSON object path scanner over `&str` slices.
//!
//! Validates the entire JSON document through EOF with a strict nesting cap (`MAX_JSON_DEPTH = 64`),
//! returning zero-copy `Cow::Borrowed(&str)` whenever possible and `Cow::Owned(String)` only when
//! JSON string escape decoding is required.

use std::borrow::Cow;

/// Hard recursion depth limit to prevent stack overflow on hostile/deeply nested JSON payloads.
pub(crate) const MAX_JSON_DEPTH: usize = 64;

/// Reusable per-batch scratch buffers eliminating per-row and per-key heap allocations.
pub(crate) struct JsonExtractScratch<'a> {
    pub(crate) results: Vec<Option<Cow<'a, str>>>,
    path_stack: Vec<Cow<'a, str>>,
    matched: Vec<usize>,
}

impl<'a> JsonExtractScratch<'a> {
    pub(crate) fn new(num_paths: usize, max_depth: usize) -> Self {
        Self {
            results: Vec::with_capacity(num_paths),
            path_stack: Vec::with_capacity(max_depth),
            matched: Vec::with_capacity(num_paths.saturating_mul(2)),
        }
    }
}

/// Scans a single JSON object string into reusable `scratch.results` with zero per-row allocs.
pub(crate) fn extract_json_object_paths_into<'a>(
    raw: &'a str,
    paths: &[Vec<&str>],
    max_target_depth: usize,
    scratch: &mut JsonExtractScratch<'a>,
) -> Result<(), ()> {
    scratch.results.clear();
    scratch.results.resize(paths.len(), None);
    let results = &mut scratch.results;
    scan_json_object_with(
        raw,
        paths,
        max_target_depth,
        &mut scratch.path_stack,
        &mut scratch.matched,
        &mut |matched, _start, _end, _is_string, is_null, val| {
            if is_null {
                for &idx in matched { results[idx] = None; }
            } else if let Some((&last, rest)) = matched.split_last() {
                for &idx in rest { results[idx] = Some(val.clone()); }
                results[last] = Some(val);
            }
        },
    )
}

/// Validates `raw` as an RFC 8259 JSON object through EOF and invokes `on_match` for each
/// value whose dot-path matches an entry in `paths`.
pub(crate) fn scan_json_object_with<'a, F>(
    raw: &'a str,
    paths: &[Vec<&str>],
    max_target_depth: usize,
    path_stack: &mut Vec<Cow<'a, str>>,
    matched: &mut Vec<usize>,
    on_match: &mut F,
) -> Result<(), ()>
where
    F: FnMut(&[usize], usize, usize, bool, bool, Cow<'a, str>),
{
    path_stack.clear();
    matched.clear();
    let mut scanner = JsonScanner { bytes: raw.as_bytes(), src: raw, pos: 0 };
    scanner.skip_ws();
    if scanner.peek() != Some(b'{') { return Err(()); }
    scanner.scan_object(1, paths, max_target_depth, path_stack, matched, on_match)?;
    scanner.skip_ws();
    if scanner.pos != scanner.bytes.len() { return Err(()); }
    Ok(())
}

struct JsonScanner<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
}

impl<'a> JsonScanner<'a> {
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

    fn scan_object<F>(
        &mut self,
        depth: usize,
        paths: &[Vec<&str>],
        max_target_depth: usize,
        path_stack: &mut Vec<Cow<'a, str>>,
        matched: &mut Vec<usize>,
        on_match: &mut F,
    ) -> Result<(), ()>
    where
        F: FnMut(&[usize], usize, usize, bool, bool, Cow<'a, str>),
    {
        if depth > MAX_JSON_DEPTH || self.next_byte() != Some(b'{') { return Err(()); }
        self.skip_ws();
        if self.peek() == Some(b'}') { self.pos += 1; return Ok(()); }

        loop {
            self.skip_ws();
            let track = depth <= max_target_depth;
            let match_base = matched.len();
            let need_recurse = if track {
                let key = self.parse_string()?;
                self.skip_ws();
                if self.next_byte() != Some(b':') { return Err(()); }
                self.skip_ws();
                path_stack.push(key);
                push_exact_path_matches(paths, path_stack, matched);
                has_prefix_match(paths, path_stack)
            } else {
                self.skip_string()?;
                self.skip_ws();
                if self.next_byte() != Some(b':') { return Err(()); }
                self.skip_ws();
                false
            };

            let has_match = matched.len() > match_base;
            let val_start = self.pos;

            match self.peek() {
                Some(b'"') => {
                    if has_match {
                        let s = self.parse_string()?;
                        on_match(&matched[match_base..], val_start, self.pos, true, false, s);
                    } else {
                        self.skip_string()?;
                    }
                }
                Some(b'{') => {
                    if need_recurse {
                        self.scan_object(depth + 1, paths, max_target_depth, path_stack, matched, on_match)?;
                    } else {
                        self.skip_container(depth + 1, b'{', b'}')?;
                    }
                    self.emit_borrowed(&matched[match_base..], val_start, on_match);
                }
                Some(b'[') => {
                    self.skip_container(depth + 1, b'[', b']')?;
                    self.emit_borrowed(&matched[match_base..], val_start, on_match);
                }
                Some(b't') => {
                    self.expect_literal(b"true")?;
                    self.emit_borrowed(&matched[match_base..], val_start, on_match);
                }
                Some(b'f') => {
                    self.expect_literal(b"false")?;
                    self.emit_borrowed(&matched[match_base..], val_start, on_match);
                }
                Some(b'n') => {
                    self.expect_literal(b"null")?;
                    if has_match {
                        on_match(&matched[match_base..], val_start, self.pos, false, true, Cow::Borrowed(""));
                    }
                }
                Some(b'-' | b'0'..=b'9') => {
                    self.skip_number()?;
                    self.emit_borrowed(&matched[match_base..], val_start, on_match);
                }
                _ => return Err(()),
            }

            matched.truncate(match_base);
            if track { path_stack.pop(); }
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b'}') => return Ok(()),
                _ => return Err(()),
            }
        }
    }

    #[inline]
    fn emit_borrowed<F>(&self, matched: &[usize], val_start: usize, on_match: &mut F)
    where
        F: FnMut(&[usize], usize, usize, bool, bool, Cow<'a, str>),
    {
        if !matched.is_empty() {
            on_match(matched, val_start, self.pos, false, false, Cow::Borrowed(&self.src[val_start..self.pos]));
        }
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.skip_string(),
            Some(b'{') => self.skip_container(depth, b'{', b'}'),
            Some(b'[') => self.skip_container(depth, b'[', b']'),
            Some(b't') => self.expect_literal(b"true"),
            Some(b'f') => self.expect_literal(b"false"),
            Some(b'n') => self.expect_literal(b"null"),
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
                self.skip_string()?;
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

    fn expect_literal(&mut self, lit: &[u8]) -> Result<(), ()> {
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

    /// Scans raw UTF-8 `&[u8]` until `b'"'` or `b'\\'`, rejecting ASCII control bytes `< 0x20`.
    /// 100% UTF-8 safe: bytes `< 0x80` never appear inside multi-byte UTF-8 sequences.
    #[inline]
    fn scan_raw_str_chunk(&mut self) -> Result<u8, ()> {
        let bytes = self.bytes;
        let len = bytes.len();
        while self.pos < len {
            let b = bytes[self.pos];
            if b == b'"' || b == b'\\' {
                return Ok(b);
            }
            if b < 0x20 {
                return Err(());
            }
            self.pos += 1;
        }
        Err(())
    }

    /// Zero-alloc RFC 8259 string validator over raw UTF-8 `&[u8]`.
    fn skip_string(&mut self) -> Result<(), ()> {
        if self.next_byte() != Some(b'"') { return Err(()); }
        loop {
            let stop = self.scan_raw_str_chunk()?;
            self.pos += 1;
            if stop == b'"' { return Ok(()); }
            let _ = self.parse_escape()?;
        }
    }

    /// Zero-copy string parser returning `Cow::Borrowed` when unescaped, `Cow::Owned` on escapes.
    fn parse_string(&mut self) -> Result<Cow<'a, str>, ()> {
        if self.next_byte() != Some(b'"') { return Err(()); }
        let start = self.pos;
        let stop = self.scan_raw_str_chunk()?;
        if stop == b'"' {
            let end = self.pos;
            self.pos += 1;
            return Ok(Cow::Borrowed(&self.src[start..end]));
        }
        let mut buf = String::with_capacity((self.pos - start) + 16);
        buf.push_str(&self.src[start..self.pos]);
        loop {
            self.pos += 1;
            buf.push(self.parse_escape()?);
            let chunk_start = self.pos;
            let next_stop = self.scan_raw_str_chunk()?;
            buf.push_str(&self.src[chunk_start..self.pos]);
            if next_stop == b'"' {
                self.pos += 1;
                return Ok(Cow::Owned(buf));
            }
        }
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
            let digit = match self.next_byte().ok_or(())? {
                b @ b'0'..=b'9' => u16::from(b - b'0'),
                b @ b'a'..=b'f' => u16::from(b - b'a' + 10),
                b @ b'A'..=b'F' => u16::from(b - b'A' + 10),
                _ => return Err(()),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }
}

fn push_exact_path_matches(paths: &[Vec<&str>], stack: &[Cow<'_, str>], out: &mut Vec<usize>) {
    for (i, p) in paths.iter().enumerate() {
        if p.len() == stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref()) {
            out.push(i);
        }
    }
}

fn has_prefix_match(paths: &[Vec<&str>], stack: &[Cow<'_, str>]) -> bool {
    paths.iter().any(|p| {
        p.len() > stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref())
    })
}

#[cfg(test)]
fn extract_json_object_paths<'a>(
    raw: &'a str,
    paths: &[Vec<&str>],
) -> Result<Vec<Option<Cow<'a, str>>>, ()> {
    let max_target_depth = paths.iter().map(Vec::len).max().unwrap_or(0);
    let mut scratch = JsonExtractScratch::new(paths.len(), max_target_depth);
    extract_json_object_paths_into(raw, paths, max_target_depth, &mut scratch)?;
    Ok(scratch.results)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_copy_borrow_for_unescaped_and_owned_for_escaped_strings() {
        let raw = r#"{"a":{"b":"plain_slice","c":"escaped\n\uD83D\uDE00"},"n":123.45,"f":false,"z":null}"#;
        let paths = vec![
            vec!["a", "b"],
            vec!["a", "c"],
            vec!["n"],
            vec!["f"],
            vec!["z"],
            vec!["missing"],
        ];
        let out = extract_json_object_paths(raw, &paths).expect("valid json");
        assert!(matches!(out[0], Some(Cow::Borrowed("plain_slice"))));
        assert_eq!(out[1].as_deref(), Some("escaped\n😀"));
        assert!(matches!(out[1], Some(Cow::Owned(_))));
        assert!(matches!(out[2], Some(Cow::Borrowed("123.45"))));
        assert!(matches!(out[3], Some(Cow::Borrowed("false"))));
        assert_eq!(out[4], None);
        assert_eq!(out[5], None);
    }

    #[test]
    fn rejects_trailing_garbage_invalid_numbers_and_depth_bombs() {
        let paths = vec![vec!["a"]];
        assert!(extract_json_object_paths(r#"{"a":1} extra"#, &paths).is_err());
        assert!(extract_json_object_paths(r#"{"a":01}"#, &paths).is_err());
        assert!(extract_json_object_paths(r#"{"a":1.}"#, &paths).is_err());
        assert!(extract_json_object_paths(r#"[1,2]"#, &paths).is_err());
        let deep = format!(
            "{}{}",
            "{\"x\":".repeat(MAX_JSON_DEPTH + 1),
            "1".to_string() + &"}".repeat(MAX_JSON_DEPTH + 1)
        );
        assert!(extract_json_object_paths(&deep, &paths).is_err());
    }
}
