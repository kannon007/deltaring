//! Zero-DOM, `#![forbid(unsafe_code)]` RFC 8259 JSON object path scanner over `&str` slices.
//!
//! Validates the entire JSON document through EOF with a strict nesting cap (`MAX_JSON_DEPTH = 64`),
//! returning zero-copy `Cow::Borrowed(&str)` whenever possible and `Cow::Owned(String)` only when
//! JSON string escape decoding is required.

use std::borrow::Cow;

/// Hard recursion depth limit to prevent stack overflow on hostile/deeply nested JSON payloads.
pub(crate) const MAX_JSON_DEPTH: usize = 64;

/// Scans a single JSON object string, validates full RFC 8259 syntax through EOF, and extracts
/// values for each requested dot-separated path.
pub(crate) fn extract_json_object_paths<'a>(
    raw: &'a str,
    paths: &[Vec<&str>],
) -> Result<Vec<Option<Cow<'a, str>>>, ()> {
    let mut scanner = JsonScanner {
        bytes: raw.as_bytes(),
        src: raw,
        pos: 0,
    };
    let max_target_depth = paths.iter().map(Vec::len).max().unwrap_or(0);
    let mut results: Vec<Option<Cow<'a, str>>> = vec![None; paths.len()];
    let mut path_stack: Vec<Cow<'a, str>> = Vec::with_capacity(max_target_depth);

    scanner.skip_ws();
    if scanner.peek() != Some(b'{') {
        return Err(());
    }
    scanner.scan_object(1, paths, max_target_depth, &mut path_stack, &mut results)?;
    scanner.skip_ws();
    if scanner.pos != scanner.bytes.len() {
        return Err(());
    }
    Ok(results)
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

    fn scan_object(
        &mut self,
        depth: usize,
        paths: &[Vec<&str>],
        max_target_depth: usize,
        path_stack: &mut Vec<Cow<'a, str>>,
        results: &mut [Option<Cow<'a, str>>],
    ) -> Result<(), ()> {
        if depth > MAX_JSON_DEPTH || self.next_byte() != Some(b'{') {
            return Err(());
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(());
        }

        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.next_byte() != Some(b':') {
                return Err(());
            }
            self.skip_ws();

            let track = depth <= max_target_depth;
            if track {
                path_stack.push(key);
            }
            let matched = if track {
                find_exact_path_matches(paths, path_stack)
            } else {
                Vec::new()
            };
            let need_recurse = track && has_prefix_match(paths, path_stack);
            let val_start = self.pos;

            match self.peek() {
                Some(b'"') => {
                    let s = self.parse_string()?;
                    for &idx in &matched {
                        results[idx] = Some(s.clone());
                    }
                }
                Some(b'{') => {
                    if need_recurse {
                        self.scan_object(depth + 1, paths, max_target_depth, path_stack, results)?;
                    } else {
                        self.skip_container(depth + 1, b'{', b'}')?;
                    }
                    self.assign_borrowed(&matched, val_start, results);
                }
                Some(b'[') => {
                    self.skip_container(depth + 1, b'[', b']')?;
                    self.assign_borrowed(&matched, val_start, results);
                }
                Some(b't') => {
                    self.expect_literal(b"true")?;
                    self.assign_borrowed(&matched, val_start, results);
                }
                Some(b'f') => {
                    self.expect_literal(b"false")?;
                    self.assign_borrowed(&matched, val_start, results);
                }
                Some(b'n') => {
                    self.expect_literal(b"null")?;
                    for &idx in &matched {
                        results[idx] = None;
                    }
                }
                Some(b'-' | b'0'..=b'9') => {
                    self.skip_number()?;
                    self.assign_borrowed(&matched, val_start, results);
                }
                _ => return Err(()),
            }

            if track {
                path_stack.pop();
            }
            self.skip_ws();
            match self.next_byte() {
                Some(b',') => continue,
                Some(b'}') => return Ok(()),
                _ => return Err(()),
            }
        }
    }

    #[inline]
    fn assign_borrowed(
        &self,
        matched: &[usize],
        val_start: usize,
        results: &mut [Option<Cow<'a, str>>],
    ) {
        if !matched.is_empty() {
            let slice = &self.src[val_start..self.pos];
            for &idx in matched {
                results[idx] = Some(Cow::Borrowed(slice));
            }
        }
    }

    fn skip_value(&mut self, depth: usize) -> Result<(), ()> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => self.parse_string().map(|_| ()),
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

    fn expect_literal(&mut self, lit: &[u8]) -> Result<(), ()> {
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
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(()),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.next_byte(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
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
                if let Some(ref mut buf) = owned {
                    buf.push(ch);
                }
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
                    let combined = 0x10000
                        + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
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

fn find_exact_path_matches(paths: &[Vec<&str>], stack: &[Cow<'_, str>]) -> Vec<usize> {
    paths
        .iter()
        .enumerate()
        .filter_map(|(i, p)| {
            (p.len() == stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref()))
                .then_some(i)
        })
        .collect()
}

fn has_prefix_match(paths: &[Vec<&str>], stack: &[Cow<'_, str>]) -> bool {
    paths.iter().any(|p| {
        p.len() > stack.len() && p.iter().zip(stack.iter()).all(|(a, b)| *a == b.as_ref())
    })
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
