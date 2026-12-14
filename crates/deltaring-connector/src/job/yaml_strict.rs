//! Zero-dependency `#![forbid(unsafe_code)]` strict YAML-1.2-subset & JSON block parser.
//!
//! Supports nested block maps/lists, multiline `|`/`|-`/`>`/`>-` scalars, flow `[...]`/`{...}`,
//! and inline `#` comments (requiring preceding ASCII whitespace outside quotes). Rejects
//! duplicate keys, tab indentation, anchors/aliases (`&`/`*`), and YAML tags (`!`).

use serde_json::{Map, Value};

use crate::job::yaml_flow::{
    parse_inline_value, parse_key, split_key_value, yaml_err, FlowParser,
};
use crate::model::ConnectorError;

#[derive(Clone, Debug)]
struct Line {
    num: usize,
    indent: usize,
    text: String,
    raw: String,
}

fn preprocess_lines(input: &str) -> Result<Vec<Line>, ConnectorError> {
    let mut out = Vec::new();
    for (idx, raw_line) in input.lines().enumerate() {
        let num = idx + 1;
        let raw = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let mut indent = 0usize;
        for b in raw.bytes() {
            match b {
                b' ' => indent += 1,
                b'\t' => return Err(yaml_err(num, "tab indentation is forbidden in strict YAML")),
                _ => break,
            }
        }
        let stripped = strip_inline_comment(&raw[indent..]);
        out.push(Line { num, indent, text: stripped.trim_end().to_string(), raw: raw.to_string() });
    }
    Ok(out)
}

/// Strips `# ...` ONLY at column 0 of trimmed content or when preceded by ASCII whitespace
/// outside single/double quotes (never truncates URLs or passwords containing `#`).
fn strip_inline_comment(s: &str) -> &str {
    let bytes = s.as_bytes();
    let (mut in_single, mut in_double, mut escaped) = (false, false, false);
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
            b'#' if i == 0 || bytes[i - 1] == b' ' || bytes[i - 1] == b'\t' => return &s[..i],
            _ => {}
        }
    }
    s
}

/// Parses strict YAML 1.2 subset (or JSON) into a `serde_json::Value`.
pub fn parse_yaml_or_json(input: &str) -> Result<Value, ConnectorError> {
    let input = input.strip_prefix('\u{feff}').unwrap_or(input);
    let lines = preprocess_lines(input)?;
    let mut pos = 0usize;
    skip_blank(&lines, &mut pos);
    if pos >= lines.len() {
        return Err(yaml_err(1, "empty job specification"));
    }
    if lines[pos].text.starts_with('{') || lines[pos].text.starts_with('[') {
        let joined = lines[pos..]
            .iter()
            .filter(|l| !l.text.is_empty())
            .map(|l| l.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let mut fp = FlowParser::new(&joined, lines[pos].num);
        let v = fp.parse_value()?;
        fp.skip_ws();
        if !fp.is_eof() {
            return Err(yaml_err(fp.line, "unexpected trailing content after JSON/flow root"));
        }
        Ok(v)
    } else {
        let min_indent = lines[pos].indent;
        let v = parse_block(&lines, &mut pos, min_indent)?;
        skip_blank(&lines, &mut pos);
        if pos < lines.len() {
            return Err(yaml_err(lines[pos].num, format!("unexpected trailing line '{}'", lines[pos].text)));
        }
        Ok(v)
    }
}

fn skip_blank(lines: &[Line], pos: &mut usize) {
    while *pos < lines.len() {
        let t = lines[*pos].text.as_str();
        if t.is_empty() || t == "---" || t == "..." { *pos += 1; } else { break; }
    }
}

fn is_seq_item(t: &str) -> bool { t == "-" || t.starts_with("- ") }
fn is_block_scalar_header(s: &str) -> bool { matches!(s, "|" | "|-" | "|+" | ">" | ">-" | ">+") }

fn parse_block(lines: &[Line], pos: &mut usize, expected_indent: usize) -> Result<Value, ConnectorError> {
    skip_blank(lines, pos);
    if *pos >= lines.len() || lines[*pos].indent < expected_indent { return Ok(Value::Null); }
    let line = &lines[*pos];
    if line.indent > expected_indent {
        return Err(yaml_err(line.num, format!("unexpected indentation {} (expected {expected_indent})", line.indent)));
    }
    if is_seq_item(&line.text) { parse_block_seq(lines, pos, expected_indent) }
    else if split_key_value(&line.text).is_some() { parse_block_map(lines, pos, expected_indent) }
    else {
        let (text, num) = (line.text.clone(), line.num);
        *pos += 1;
        parse_inline_value(&text, num)
    }
}

fn parse_block_seq(lines: &[Line], pos: &mut usize, base_indent: usize) -> Result<Value, ConnectorError> {
    let mut items = Vec::new();
    while *pos < lines.len() {
        skip_blank(lines, pos);
        if *pos >= lines.len() || lines[*pos].indent < base_indent { break; }
        if lines[*pos].indent > base_indent {
            return Err(yaml_err(lines[*pos].num, "unexpected indentation inside sequence"));
        }
        let line = &lines[*pos];
        if !is_seq_item(&line.text) { break; }
        let rest = line.text.strip_prefix('-').unwrap_or("").trim_start();
        let (line_num, item_col) = (line.num, line.indent + 2);
        *pos += 1;

        if rest.is_empty() {
            skip_blank(lines, pos);
            if *pos < lines.len() && lines[*pos].indent > base_indent {
                let ci = lines[*pos].indent;
                items.push(parse_block(lines, pos, ci)?);
            } else {
                items.push(Value::Null);
            }
        } else if let Some((k_raw, v_raw)) = split_key_value(rest) {
            let mut map = Map::new();
            let key = parse_key(k_raw, line_num)?;
            let first = parse_map_entry_value(lines, pos, v_raw, item_col, line_num)?;
            map.insert(key, first);
            parse_block_map_into(lines, pos, item_col, &mut map)?;
            items.push(Value::Object(map));
        } else if is_block_scalar_header(rest) {
            items.push(Value::String(parse_block_scalar(lines, pos, base_indent, rest)?));
        } else {
            items.push(parse_inline_value(rest, line_num)?);
        }
    }
    Ok(Value::Array(items))
}

fn parse_block_map(lines: &[Line], pos: &mut usize, base_indent: usize) -> Result<Value, ConnectorError> {
    let mut map = Map::new();
    parse_block_map_into(lines, pos, base_indent, &mut map)?;
    Ok(Value::Object(map))
}

fn parse_block_map_into(
    lines: &[Line],
    pos: &mut usize,
    base_indent: usize,
    map: &mut Map<String, Value>,
) -> Result<(), ConnectorError> {
    while *pos < lines.len() {
        skip_blank(lines, pos);
        if *pos >= lines.len() || lines[*pos].indent < base_indent { break; }
        if lines[*pos].indent > base_indent {
            return Err(yaml_err(lines[*pos].num, format!("unexpected indentation {} in mapping", lines[*pos].indent)));
        }
        let line = &lines[*pos];
        if is_seq_item(&line.text) { break; }
        let Some((k_raw, v_raw)) = split_key_value(&line.text) else {
            return Err(yaml_err(line.num, format!("expected 'key: value' mapping entry, got '{}'", line.text)));
        };
        let key = parse_key(k_raw, line.num)?;
        if map.contains_key(&key) {
            return Err(yaml_err(line.num, format!("duplicate mapping key '{key}'")));
        }
        let (line_num, v_owned) = (line.num, v_raw.to_string());
        *pos += 1;
        let val = parse_map_entry_value(lines, pos, &v_owned, base_indent, line_num)?;
        map.insert(key, val);
    }
    Ok(())
}

fn parse_map_entry_value(
    lines: &[Line],
    pos: &mut usize,
    v_raw: &str,
    parent_indent: usize,
    line_num: usize,
) -> Result<Value, ConnectorError> {
    let v_trim = v_raw.trim();
    if v_trim.is_empty() {
        skip_blank(lines, pos);
        if *pos < lines.len() && lines[*pos].indent > parent_indent {
            let ci = lines[*pos].indent;
            return parse_block(lines, pos, ci);
        }
        if *pos < lines.len() && lines[*pos].indent == parent_indent && is_seq_item(&lines[*pos].text) {
            return parse_block_seq(lines, pos, parent_indent);
        }
        return Ok(Value::Null);
    }
    if is_block_scalar_header(v_trim) {
        return Ok(Value::String(parse_block_scalar(lines, pos, parent_indent, v_trim)?));
    }
    parse_inline_value(v_trim, line_num)
}

fn parse_block_scalar(lines: &[Line], pos: &mut usize, parent_indent: usize, header: &str) -> Result<String, ConnectorError> {
    let (folded, strip, keep) = (header.starts_with('>'), header.ends_with('-'), header.ends_with('+'));
    let mut raw_block: Vec<(bool, &str)> = Vec::new();
    let mut base_indent: Option<usize> = None;
    while *pos < lines.len() {
        let l = &lines[*pos];
        if l.raw.trim().is_empty() { raw_block.push((true, "")); *pos += 1; continue; }
        if l.indent <= parent_indent { break; }
        let bi = *base_indent.get_or_insert(l.indent);
        if l.indent < bi { return Err(yaml_err(l.num, "inconsistent indentation inside block scalar")); }
        raw_block.push((false, &l.raw[bi..]));
        *pos += 1;
    }
    let mut trailing_blanks = 0usize;
    while raw_block.last().is_some_and(|(b, _)| *b) { raw_block.pop(); trailing_blanks += 1; }
    if raw_block.is_empty() { return Ok(String::new()); }
    let mut out = String::new();
    for (idx, (blank, text)) in raw_block.iter().enumerate() {
        if idx > 0 {
            if folded && !*blank && !raw_block[idx - 1].0 { out.push(' '); } else { out.push('\n'); }
        }
        out.push_str(text);
    }
    if keep { out.push('\n'); for _ in 0..trailing_blanks { out.push('\n'); } }
    else if !strip { out.push('\n'); }
    Ok(out)
}
