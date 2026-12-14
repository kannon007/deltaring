//! Flow (`[...]` / `{...}`), quoted-string, and strict YAML 1.2 Core scalar parsing helpers
//! for [`crate::job::yaml_strict`].

use serde_json::{Map, Number, Value};

use crate::model::ConnectorError;

pub(crate) fn yaml_err(line: usize, msg: impl Into<String>) -> ConnectorError {
    ConnectorError::InvalidInput(format!("job YAML line {line}: {}", msg.into()))
}

pub(crate) fn reject_forbidden_prefix(s: &str, line: usize) -> Result<(), ConnectorError> {
    if s.starts_with('&') || s.starts_with('*') || s.starts_with('!') {
        return Err(yaml_err(line, format!("YAML anchors, aliases, and tags are unsupported: '{s}'")));
    }
    Ok(())
}

/// Splits `key: value` ONLY on a `:` outside quotes/brackets followed by whitespace or EOL.
pub(crate) fn split_key_value(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let (mut in_single, mut in_double, mut escaped) = (false, false, false);
    let (mut sq, mut br) = (0usize, 0usize);
    for (i, &b) in bytes.iter().enumerate() {
        if in_double {
            if escaped { escaped = false; } else if b == b'\\' { escaped = true; } else if b == b'"' { in_double = false; }
            continue;
        }
        if in_single {
            if b == b'\'' { in_single = false; }
            continue;
        }
        match b {
            b'"' => in_double = true,
            b'\'' => in_single = true,
            b'[' => sq += 1,
            b']' => sq = sq.saturating_sub(1),
            b'{' => br += 1,
            b'}' => br = br.saturating_sub(1),
            b':' if sq == 0 && br == 0 && bytes.get(i + 1).is_none_or(|&n| n == b' ' || n == b'\t') => {
                return Some((&s[..i], &s[i + 1..]));
            }
            _ => {}
        }
    }
    None
}

pub(crate) fn parse_key(raw: &str, line: usize) -> Result<String, ConnectorError> {
    let k = raw.trim();
    if k.is_empty() { return Err(yaml_err(line, "empty mapping key")); }
    reject_forbidden_prefix(k, line)?;
    if k.starts_with('"') { parse_double_quoted_str(k, line) }
    else if k.starts_with('\'') { parse_single_quoted_str(k, line) }
    else { Ok(k.to_string()) }
}

pub(crate) fn parse_inline_value(raw: &str, line: usize) -> Result<Value, ConnectorError> {
    let s = raw.trim();
    if s.is_empty() { return Ok(Value::Null); }
    reject_forbidden_prefix(s, line)?;
    if s.starts_with('[') || s.starts_with('{') {
        let mut fp = FlowParser::new(s, line);
        let v = fp.parse_value()?;
        fp.skip_ws();
        if !fp.is_eof() { return Err(yaml_err(line, format!("trailing characters in flow value '{s}'"))); }
        return Ok(v);
    }
    if s.starts_with('"') { return Ok(Value::String(parse_double_quoted_str(s, line)?)); }
    if s.starts_with('\'') { return Ok(Value::String(parse_single_quoted_str(s, line)?)); }
    Ok(parse_unquoted_scalar(s))
}

pub(crate) fn parse_double_quoted_str(s: &str, line: usize) -> Result<String, ConnectorError> {
    serde_json::from_str::<String>(s)
        .map_err(|e| yaml_err(line, format!("invalid double-quoted string: {e}")))
}

pub(crate) fn parse_single_quoted_str(s: &str, line: usize) -> Result<String, ConnectorError> {
    if s.len() < 2 || !s.starts_with('\'') || !s.ends_with('\'') {
        return Err(yaml_err(line, "unterminated single-quoted string"));
    }
    let inner = &s[1..s.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            if chars.peek() == Some(&'\'') { chars.next(); out.push('\''); }
            else { return Err(yaml_err(line, "unescaped single quote inside single-quoted string")); }
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

/// Strict YAML 1.2 Core scalar parser (never coerces `yes`/`no`/`on`/`off` or leading-zero octals).
pub(crate) fn parse_unquoted_scalar(s: &str) -> Value {
    match s {
        "null" | "Null" | "NULL" | "~" => return Value::Null,
        "true" | "True" | "TRUE" => return Value::Bool(true),
        "false" | "False" | "FALSE" => return Value::Bool(false),
        _ => {}
    }
    let body = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) && (body.len() == 1 || !body.starts_with('0')) {
        if let Ok(n) = s.parse::<i64>() { return Value::Number(Number::from(n)); }
        if !s.starts_with('-') {
            if let Ok(u) = s.parse::<u64>() { return Value::Number(Number::from(u)); }
        }
    }
    if (s.contains('.') || s.contains('e') || s.contains('E'))
        && s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
    {
        if let Ok(f) = s.parse::<f64>() {
            if f.is_finite() {
                if let Some(num) = Number::from_f64(f) { return Value::Number(num); }
            }
        }
    }
    Value::String(s.to_string())
}

pub(crate) struct FlowParser<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    pub(crate) line: usize,
}

impl<'a> FlowParser<'a> {
    pub(crate) fn new(src: &'a str, line: usize) -> Self { Self { bytes: src.as_bytes(), src, pos: 0, line } }
    pub(crate) fn is_eof(&self) -> bool { self.pos >= self.bytes.len() }
    fn peek(&self) -> Option<u8> { self.bytes.get(self.pos).copied() }
    pub(crate) fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if b == b'\n' { self.line += 1; self.pos += 1; }
            else if matches!(b, b' ' | b'\t' | b'\r') { self.pos += 1; }
            else { break; }
        }
    }

    pub(crate) fn parse_value(&mut self) -> Result<Value, ConnectorError> {
        self.skip_ws();
        match self.peek() {
            Some(b'[') => self.parse_array(),
            Some(b'{') => self.parse_object(),
            Some(b'"') => self.parse_dq().map(Value::String),
            Some(b'\'') => self.parse_sq().map(Value::String),
            Some(_) => {
                let start = self.pos;
                while let Some(b) = self.peek() {
                    if matches!(b, b',' | b']' | b'}' | b'\n' | b'\r') { break; }
                    self.pos += 1;
                }
                let raw = self.src[start..self.pos].trim();
                reject_forbidden_prefix(raw, self.line)?;
                Ok(parse_unquoted_scalar(raw))
            }
            None => Err(yaml_err(self.line, "unexpected end of flow value")),
        }
    }

    fn parse_array(&mut self) -> Result<Value, ConnectorError> {
        self.pos += 1;
        let mut out = Vec::new();
        loop {
            self.skip_ws();
            if self.peek() == Some(b']') { self.pos += 1; return Ok(Value::Array(out)); }
            out.push(self.parse_value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => { self.pos += 1; return Ok(Value::Array(out)); }
                _ => return Err(yaml_err(self.line, "expected ',' or ']' in flow sequence")),
            }
        }
    }

    fn parse_object(&mut self) -> Result<Value, ConnectorError> {
        self.pos += 1;
        let mut map = Map::new();
        loop {
            self.skip_ws();
            if self.peek() == Some(b'}') { self.pos += 1; return Ok(Value::Object(map)); }
            let key = match self.peek() {
                Some(b'"') => self.parse_dq()?,
                Some(b'\'') => self.parse_sq()?,
                _ => {
                    let start = self.pos;
                    while let Some(b) = self.peek() {
                        if matches!(b, b':' | b',' | b'}' | b'\n' | b'\r') { break; }
                        self.pos += 1;
                    }
                    let k = self.src[start..self.pos].trim();
                    if k.is_empty() { return Err(yaml_err(self.line, "empty key in flow mapping")); }
                    reject_forbidden_prefix(k, self.line)?;
                    k.to_string()
                }
            };
            self.skip_ws();
            if self.peek() != Some(b':') { return Err(yaml_err(self.line, "expected ':' in flow mapping")); }
            self.pos += 1;
            if map.contains_key(&key) { return Err(yaml_err(self.line, format!("duplicate mapping key '{key}'"))); }
            let val = self.parse_value()?;
            map.insert(key, val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => { self.pos += 1; return Ok(Value::Object(map)); }
                _ => return Err(yaml_err(self.line, "expected ',' or '}' in flow mapping")),
            }
        }
    }

    fn parse_dq(&mut self) -> Result<String, ConnectorError> {
        let start = self.pos;
        self.pos += 1;
        let mut esc = false;
        while let Some(b) = self.peek() {
            self.pos += 1;
            if esc { esc = false; } else if b == b'\\' { esc = true; } else if b == b'"' {
                return parse_double_quoted_str(&self.src[start..self.pos], self.line);
            }
        }
        Err(yaml_err(self.line, "unterminated double-quoted string"))
    }

    fn parse_sq(&mut self) -> Result<String, ConnectorError> {
        let start = self.pos;
        self.pos += 1;
        while let Some(b) = self.peek() {
            self.pos += 1;
            if b == b'\'' {
                if self.peek() == Some(b'\'') { self.pos += 1; continue; }
                return parse_single_quoted_str(&self.src[start..self.pos], self.line);
            }
        }
        Err(yaml_err(self.line, "unterminated single-quoted string"))
    }
}
