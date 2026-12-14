//! Strict YAML-1.2-subset & JSON parser powered by `yaml-rust2::parser::Parser` (`MarkedEventReceiver`).
//!
//! Enforces all 7 strict safety guards:
//! 1. Rejects tab indentation.
//! 2. Rejects duplicate mapping keys.
//! 3. Rejects YAML anchors (`&anchor`).
//! 4. Rejects YAML aliases (`*alias`).
//! 5. Rejects explicit YAML tags (`!tag`).
//! 6. Rejects multi-document / trailing documents.
//! 7. Rejects non-string mapping keys + enforces max nesting depth `64` + strict YAML 1.2 Core scalars
//!    (never coerces YAML 1.1 `yes`/`no`/`on`/`off` or leading-zero octals).

use serde_json::{Map, Number, Value};
use yaml_rust2::parser::{Event, MarkedEventReceiver, Parser};
use yaml_rust2::scanner::{Marker, TScalarStyle};

use crate::model::ConnectorError;

const MAX_YAML_DEPTH: usize = 64;

fn yaml_err(line: usize, msg: impl Into<String>) -> ConnectorError {
    ConnectorError::InvalidInput(format!("job YAML line {line}: {}", msg.into()))
}

enum ContainerFrame {
    Seq(Vec<Value>),
    Map {
        map: Map<String, Value>,
        pending_key: Option<(String, usize)>,
    },
}

struct StrictJsonBuilder {
    stack: Vec<ContainerFrame>,
    root: Option<Value>,
    doc_count: usize,
    err: Option<ConnectorError>,
}

impl StrictJsonBuilder {
    fn new() -> Self {
        Self { stack: Vec::new(), root: None, doc_count: 0, err: None }
    }

    fn fail(&mut self, line: usize, msg: impl Into<String>) {
        if self.err.is_none() {
            self.err = Some(yaml_err(line, msg));
        }
    }

    fn expecting_map_key(&self) -> bool {
        matches!(self.stack.last(), Some(ContainerFrame::Map { pending_key: None, .. }))
    }

    fn push_value(&mut self, val: Value, line: usize) {
        match self.stack.last_mut() {
            Some(ContainerFrame::Seq(items)) => items.push(val),
            Some(ContainerFrame::Map { map, pending_key }) => {
                let Some((key, key_line)) = pending_key.take() else {
                    self.fail(line, "unexpected mapping value without key");
                    return;
                };
                if map.contains_key(&key) {
                    self.fail(key_line, format!("duplicate mapping key '{key}'"));
                    return;
                }
                map.insert(key, val);
            }
            None => {
                if self.root.is_some() {
                    self.fail(line, "unexpected trailing YAML document/value");
                    return;
                }
                self.root = Some(val);
            }
        }
    }
}

impl MarkedEventReceiver for StrictJsonBuilder {
    fn on_event(&mut self, ev: Event, mark: Marker) {
        if self.err.is_some() {
            return;
        }
        let line = mark.line().max(1);
        match ev {
            Event::StreamStart | Event::StreamEnd | Event::DocumentEnd | Event::Nothing => {}
            Event::DocumentStart => {
                self.doc_count += 1;
                if self.doc_count > 1 {
                    self.fail(line, "multi-document YAML streams are forbidden in strict YAML");
                }
            }
            Event::Alias(_) => {
                self.fail(line, "YAML aliases are unsupported in strict YAML");
            }
            Event::SequenceStart(anchor, tag) => {
                if anchor != 0 {
                    self.fail(line, "YAML anchors are unsupported in strict YAML");
                } else if tag.is_some() {
                    self.fail(line, "YAML tags are unsupported in strict YAML");
                } else if self.expecting_map_key() {
                    self.fail(line, "non-string sequence mapping keys are forbidden in strict YAML");
                } else if self.stack.len() >= MAX_YAML_DEPTH {
                    self.fail(line, format!("YAML nesting depth exceeds maximum of {MAX_YAML_DEPTH}"));
                } else {
                    self.stack.push(ContainerFrame::Seq(Vec::new()));
                }
            }
            Event::MappingStart(anchor, tag) => {
                if anchor != 0 {
                    self.fail(line, "YAML anchors are unsupported in strict YAML");
                } else if tag.is_some() {
                    self.fail(line, "YAML tags are unsupported in strict YAML");
                } else if self.expecting_map_key() {
                    self.fail(line, "non-string mapping keys are forbidden in strict YAML");
                } else if self.stack.len() >= MAX_YAML_DEPTH {
                    self.fail(line, format!("YAML nesting depth exceeds maximum of {MAX_YAML_DEPTH}"));
                } else {
                    self.stack.push(ContainerFrame::Map { map: Map::new(), pending_key: None });
                }
            }
            Event::SequenceEnd => match self.stack.pop() {
                Some(ContainerFrame::Seq(items)) => self.push_value(Value::Array(items), line),
                _ => self.fail(line, "mismatched sequence end"),
            },
            Event::MappingEnd => match self.stack.pop() {
                Some(ContainerFrame::Map { map, pending_key: None }) => {
                    self.push_value(Value::Object(map), line);
                }
                _ => self.fail(line, "mismatched or incomplete mapping end"),
            },
            Event::Scalar(raw, style, anchor, tag) => {
                if anchor != 0 {
                    self.fail(line, "YAML anchors are unsupported in strict YAML");
                    return;
                }
                if tag.is_some() {
                    self.fail(line, "YAML tags are unsupported in strict YAML");
                    return;
                }
                if self.expecting_map_key() {
                    let key = match style {
                        TScalarStyle::Plain => match parse_unquoted_scalar(&raw) {
                            Value::String(k) if !k.is_empty() => k,
                            _ => {
                                self.fail(
                                    line,
                                    format!("non-string mapping key '{raw}' is forbidden in strict YAML"),
                                );
                                return;
                            }
                        },
                        _ => raw,
                    };
                    if let Some(ContainerFrame::Map { map, pending_key }) = self.stack.last_mut() {
                        if map.contains_key(&key) {
                            self.fail(line, format!("duplicate mapping key '{key}'"));
                            return;
                        }
                        *pending_key = Some((key, line));
                    }
                } else {
                    let val = match style {
                        TScalarStyle::Plain => parse_unquoted_scalar(&raw),
                        _ => Value::String(raw),
                    };
                    self.push_value(val, line);
                }
            }
        }
    }
}

/// Strict YAML 1.2 Core scalar parser (never coerces `yes`/`no`/`on`/`off` or leading-zero octals).
fn parse_unquoted_scalar(s: &str) -> Value {
    match s {
        "" | "null" | "Null" | "NULL" | "~" => return Value::Null,
        "true" | "True" | "TRUE" => return Value::Bool(true),
        "false" | "False" | "FALSE" => return Value::Bool(false),
        _ => {}
    }
    let body = s.strip_prefix('-').or_else(|| s.strip_prefix('+')).unwrap_or(s);
    if !body.is_empty()
        && body.bytes().all(|b| b.is_ascii_digit())
        && (body.len() == 1 || !body.starts_with('0'))
    {
        if let Ok(n) = s.parse::<i64>() {
            return Value::Number(Number::from(n));
        }
        if !s.starts_with('-') {
            if let Ok(u) = s.parse::<u64>() {
                return Value::Number(Number::from(u));
            }
        }
    }
    if (s.contains('.') || s.contains('e') || s.contains('E'))
        && s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
    {
        if let Ok(f) = s.parse::<f64>() {
            if f.is_finite() {
                if let Some(num) = Number::from_f64(f) {
                    return Value::Number(num);
                }
            }
        }
    }
    Value::String(s.to_string())
}

/// Parses strict YAML 1.2 subset (or JSON) into a `serde_json::Value`.
pub fn parse_yaml_or_json(input: &str) -> Result<Value, ConnectorError> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let mut has_content = false;
    for (idx, raw_line) in input.lines().enumerate() {
        let line_no = idx + 1;
        for b in raw_line.bytes() {
            match b {
                b' ' => {}
                b'\t' => return Err(yaml_err(line_no, "tab indentation is forbidden in strict YAML")),
                _ => break,
            }
        }
        let t = raw_line.trim();
        if !t.is_empty() && !t.starts_with('#') && t != "---" && t != "..." {
            has_content = true;
        }
    }
    if !has_content {
        return Err(yaml_err(1, "empty job specification"));
    }

    let mut parser = Parser::new_from_str(input);
    let mut builder = StrictJsonBuilder::new();
    loop {
        let (ev, mark) = parser.next_token().map_err(|e| {
            yaml_err(e.marker().line().max(1), e.info().to_string())
        })?;
        let is_end = ev == Event::StreamEnd;
        builder.on_event(ev, mark);
        if let Some(err) = builder.err.take() {
            return Err(err);
        }
        if is_end {
            break;
        }
    }
    if !builder.stack.is_empty() {
        return Err(yaml_err(1, "unterminated YAML container"));
    }
    builder.root.ok_or_else(|| yaml_err(1, "empty job specification"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_yaml_enforces_all_seven_guards_and_core_scalars() {
        // 1. Tab indentation rejected
        assert!(parse_yaml_or_json("a:\n\tb: 1\n").is_err());
        // 2. Duplicate mapping keys rejected
        assert!(parse_yaml_or_json("a: 1\na: 2\n").is_err());
        assert!(parse_yaml_or_json("{\"a\":1,\"a\":2}").is_err());
        // 3. Anchors rejected
        assert!(parse_yaml_or_json("a: &x 1\n").is_err());
        assert!(parse_yaml_or_json("a: &x\n  k: v\n").is_err());
        // 4. Aliases rejected
        assert!(parse_yaml_or_json("a: *x\n").is_err());
        // 5. Explicit tags rejected
        assert!(parse_yaml_or_json("a: !!str 123\n").is_err());
        assert!(parse_yaml_or_json("a: !custom foo\n").is_err());
        // 6. Multi-doc / empty rejected
        assert!(parse_yaml_or_json("a: 1\n---\nb: 2\n").is_err());
        assert!(parse_yaml_or_json("   \n# comment\n---\n").is_err());
        // 7. Non-string mapping keys rejected
        assert!(parse_yaml_or_json("123: foo\n").is_err());
        assert!(parse_yaml_or_json("true: foo\n").is_err());
        assert!(parse_yaml_or_json("[1, 2]: foo\n").is_err());
        // Depth > 64 rejected
        let deep = format!("{}{}", "[".repeat(65), "]".repeat(65));
        assert!(parse_yaml_or_json(&deep).is_err());

        // YAML 1.2 Core scalars: yes/no/on/off & leading-zero stay strings; compact JSON works
        let v = parse_yaml_or_json(
            "a: yes\nb: no\nc: on\nd: off\ne: 0755\nf: abc#123\ng: true\nh: null\ni: 42\nj: 3.5\n\"123\": ok\n",
        )
        .unwrap();
        assert_eq!(v["a"], Value::String("yes".into()));
        assert_eq!(v["b"], Value::String("no".into()));
        assert_eq!(v["c"], Value::String("on".into()));
        assert_eq!(v["d"], Value::String("off".into()));
        assert_eq!(v["e"], Value::String("0755".into()));
        assert_eq!(v["f"], Value::String("abc#123".into()));
        assert_eq!(v["g"], Value::Bool(true));
        assert_eq!(v["h"], Value::Null);
        assert_eq!(v["i"], serde_json::json!(42));
        assert_eq!(v["j"], serde_json::json!(3.5));
        assert_eq!(v["123"], Value::String("ok".into()));

        let j = parse_yaml_or_json("{\"a\":\"b\",\"n\":1,\"arr\":[true,null]}").unwrap();
        assert_eq!(j["a"], "b");
        assert_eq!(j["n"], 1);
    }
}
