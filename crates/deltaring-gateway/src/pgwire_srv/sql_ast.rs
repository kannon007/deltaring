//! Pure deterministic SQL AST parser & Arrow schema builders for `ControlPlaneCatalog`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::catalog::CatalogError;
use super::codec::PG_SERVER_VERSION;

pub(crate) enum ParsedStmt {
    Empty, NoOp(&'static str),
    CreatePipeline { name: String, body: String },
    DropPipeline { name: String, if_exists: bool },
    HotswapPipeline { name: String },
    QueryPipelines, QueryIronLedgers, QueryBackpressure,
    SelectOne, SelectVersion, SelectCurrentSchema,
    ShowParam { col_name: &'static str, value: &'static str },
    ShowAll,
}

pub(crate) fn parse_statement(raw_sql: &str) -> Result<ParsedStmt, CatalogError> {
    let cleaned = strip_comments_and_validate(raw_sql)?;
    let trimmed = cleaned.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() { return Ok(ParsedStmt::Empty); }
    let norm = trimmed.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase();
    match norm.as_str() {
        "select 1" => return Ok(ParsedStmt::SelectOne),
        "select version()" => return Ok(ParsedStmt::SelectVersion),
        "select current_schema()" => return Ok(ParsedStmt::SelectCurrentSchema),
        "show all" => return Ok(ParsedStmt::ShowAll),
        "show server_version" => return Ok(ParsedStmt::ShowParam { col_name: "server_version", value: PG_SERVER_VERSION }),
        "show transaction_isolation" => return Ok(ParsedStmt::ShowParam { col_name: "transaction_isolation", value: "read committed" }),
        "show pipelines" | "select * from deltaring_sys.pipelines" => return Ok(ParsedStmt::QueryPipelines),
        "select * from deltaring_sys.iron_ledgers" => return Ok(ParsedStmt::QueryIronLedgers),
        "select * from deltaring_sys.backpressure" => return Ok(ParsedStmt::QueryBackpressure),
        _ => {}
    }
    if norm.starts_with("set ") { return Ok(ParsedStmt::NoOp("SET")); }
    if norm == "begin" || norm.starts_with("begin ") { return Ok(ParsedStmt::NoOp("BEGIN")); }
    if norm == "commit" || norm.starts_with("commit ") { return Ok(ParsedStmt::NoOp("COMMIT")); }
    if norm == "rollback" || norm.starts_with("rollback ") { return Ok(ParsedStmt::NoOp("ROLLBACK")); }
    if let Some(rest) = strip_kw_prefix_ci(trimmed, "create pipeline") {
        let (name, after_name) = parse_ident(rest)?;
        let body = strip_kw_prefix_ci(after_name.trim_start(), "as")
            .ok_or_else(|| CatalogError::InvalidStatement("expected CREATE PIPELINE <name> AS <body...>".into()))?
            .trim();
        validate_pipeline_body(body)?;
        return Ok(ParsedStmt::CreatePipeline { name, body: body.to_owned() });
    }
    if let Some(rest) = strip_kw_prefix_ci(trimmed, "drop pipeline") {
        let (if_exists, target) = match strip_kw_prefix_ci(rest.trim_start(), "if exists") {
            Some(r) => (true, r), None => (false, rest),
        };
        let (name, tail) = parse_ident(target)?;
        if !tail.trim().is_empty() { return Err(CatalogError::InvalidStatement("unexpected trailing tokens in DROP PIPELINE".into())); }
        return Ok(ParsedStmt::DropPipeline { name, if_exists });
    }
    if let Some(rest) = strip_kw_prefix_ci(trimmed, "hotswap pipeline") {
        let (name, tail) = parse_ident(rest)?;
        if !tail.trim().is_empty() { return Err(CatalogError::InvalidStatement("unexpected trailing tokens in HOTSWAP PIPELINE".into())); }
        return Ok(ParsedStmt::HotswapPipeline { name });
    }
    Err(CatalogError::UnsupportedQuery(trimmed.to_owned()))
}

fn scan_quoted(bytes: &[u8], start: usize) -> Result<usize, CatalogError> {
    let q = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == q {
            if i + 1 < bytes.len() && bytes[i + 1] == q { i += 2; continue; }
            return Ok(i + 1);
        }
        i += 1;
    }
    Err(CatalogError::InvalidStatement("unterminated quoted literal or identifier".into()))
}

fn scan_json_string(bytes: &[u8], start: usize) -> Result<usize, CatalogError> {
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                if i + 1 >= bytes.len() {
                    return Err(CatalogError::InvalidStatement("unterminated JSON string escape".into()));
                }
                i += 2;
            }
            b'"' => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err(CatalogError::InvalidStatement("unterminated JSON string literal".into()))
}

fn strip_comments_and_validate(raw: &str) -> Result<String, CatalogError> {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0usize;
    let mut brace_depth = 0usize;
    let mut seen_semicolon = false;
    while i < bytes.len() {
        match bytes[i] {
            b'-' if i + 1 < bytes.len() && bytes[i + 1] == b'-' => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' { i += 1; }
                out.push(' ');
            }
            b'/' if i + 1 < bytes.len() && bytes[i + 1] == b'*' => {
                i += 2;
                let mut closed = false;
                while i + 1 < bytes.len() {
                    if bytes[i] == b'*' && bytes[i + 1] == b'/' { i += 2; closed = true; break; }
                    i += 1;
                }
                if !closed { return Err(CatalogError::InvalidStatement("unterminated block comment".into())); }
                out.push(' ');
            }
            b if b.is_ascii_whitespace() => {
                out.push(b as char);
                i += 1;
            }
            b';' => {
                if seen_semicolon {
                    return Err(CatalogError::InvalidStatement("multi-statement queries are not supported".into()));
                }
                seen_semicolon = true;
                out.push(';');
                i += 1;
            }
            _ if seen_semicolon => {
                return Err(CatalogError::InvalidStatement("multi-statement queries are not supported".into()));
            }
            b'{' => {
                brace_depth += 1;
                out.push('{');
                i += 1;
            }
            b'}' => {
                brace_depth = brace_depth.saturating_sub(1);
                out.push('}');
                i += 1;
            }
            b'"' if brace_depth > 0 => {
                let end = scan_json_string(bytes, i)?;
                out.push_str(&raw[i..end]);
                i = end;
            }
            b'\'' | b'"' => {
                let end = scan_quoted(bytes, i)?;
                out.push_str(&raw[i..end]);
                i = end;
            }
            _ => {
                let ch = raw[i..].chars().next().expect("valid UTF-8");
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    Ok(out)
}

fn strip_kw_prefix_ci<'a>(input: &'a str, kw: &str) -> Option<&'a str> {
    let mut rem = input;
    for part in kw.split_whitespace() {
        rem = rem.trim_start();
        let (b, p) = (rem.as_bytes(), part.as_bytes());
        if b.len() < p.len() || !b[..p.len()].eq_ignore_ascii_case(p) { return None; }
        rem = &rem[p.len()..];
        if !rem.is_empty() && !rem.as_bytes()[0].is_ascii_whitespace() { return None; }
    }
    Some(rem)
}

fn parse_ident(input: &str) -> Result<(String, &str), CatalogError> {
    let s = input.trim_start();
    if s.starts_with('"') {
        let end = scan_quoted(s.as_bytes(), 0)?;
        let inner = &s[1..end - 1];
        let rest = &s[end..];
        if inner.is_empty() || (!rest.is_empty() && !rest.as_bytes()[0].is_ascii_whitespace()) {
            return Err(CatalogError::InvalidStatement("invalid quoted pipeline name".into()));
        }
        return Ok((inner.replace("\"\"", "\""), rest));
    }
    let bytes = s.as_bytes();
    if bytes.is_empty() || !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return Err(CatalogError::InvalidStatement("invalid pipeline identifier".into()));
    }
    let mut end = 1usize;
    while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') { end += 1; }
    let rest = &s[end..];
    if !rest.is_empty() && !rest.as_bytes()[0].is_ascii_whitespace() {
        return Err(CatalogError::InvalidStatement("invalid pipeline identifier character".into()));
    }
    Ok((s[..end].to_owned(), rest))
}

fn validate_pipeline_body(body: &str) -> Result<(), CatalogError> {
    if body.starts_with('{') {
        serde_json::from_str::<serde_json::Value>(body)
            .map_err(|e| CatalogError::InvalidStatement(format!("invalid JSON pipeline spec: {e}")))?;
        return Ok(());
    }
    let valid_start = strip_kw_prefix_ci(body, "select").is_some() || strip_kw_prefix_ci(body, "with").is_some();
    if body.is_empty() || !valid_start {
        return Err(CatalogError::InvalidStatement("pipeline body must start with SELECT, WITH, or JSON '{'".into()));
    }
    let bytes = body.as_bytes();
    let mut stack = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' => { i = scan_quoted(bytes, i)?; continue; }
            b'(' => stack.push(b')'),
            b'{' => stack.push(b'}'),
            b')' | b'}' if stack.pop() != Some(bytes[i]) => {
                return Err(CatalogError::InvalidStatement("unbalanced delimiter in pipeline body".into()));
            }
            _ => {}
        }
        i += 1;
    }
    if !stack.is_empty() { return Err(CatalogError::InvalidStatement("unclosed delimiter in pipeline body".into())); }
    Ok(())
}

fn fld(name: &str, dt: DataType) -> Field { Field::new(name, dt, false) }

pub fn pipelines_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        fld("pipeline_id", DataType::UInt32), fld("name", DataType::Utf8View), fld("sql_or_spec", DataType::Utf8View),
        fld("status", DataType::Utf8View), fld("active_vnodes", DataType::UInt32), fld("watermark_ts", DataType::Int64),
        fld("committed_epoch", DataType::UInt64), fld("wasm_generation", DataType::UInt64), fld("tainted", DataType::Boolean),
    ]))
}

pub fn iron_ledgers_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        fld("pipeline_id", DataType::UInt32), fld("pipeline_name", DataType::Utf8View), fld("epoch_id", DataType::UInt64),
        fld("source_rows", DataType::UInt64), fld("synthesized_rows", DataType::UInt64), fld("sink_committed_rows", DataType::UInt64),
        fld("filtered_rows", DataType::UInt64), fld("aux_dlq_rows", DataType::UInt64),
        fld("numeric_checksum", DataType::Utf8View), fld("balanced", DataType::Boolean),
    ]))
}

pub fn backpressure_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        fld("node_id", DataType::UInt16), fld("pipeline_id", DataType::UInt32), fld("poll_count", DataType::UInt64),
        fld("eviction_calls", DataType::UInt64), fld("evicted_bytes", DataType::UInt64),
        fld("freeze_transitions", DataType::UInt64), fld("last_action", DataType::Utf8View),
    ]))
}

pub(crate) fn select_one_schema() -> SchemaRef { Arc::new(Schema::new(vec![fld("?column?", DataType::Int32)])) }
pub(crate) fn version_schema() -> SchemaRef { Arc::new(Schema::new(vec![fld("version", DataType::Utf8View)])) }
pub(crate) fn current_schema_schema() -> SchemaRef { Arc::new(Schema::new(vec![fld("current_schema", DataType::Utf8View)])) }
pub(crate) fn show_param_schema(col_name: &str) -> SchemaRef { Arc::new(Schema::new(vec![fld(col_name, DataType::Utf8View)])) }
pub(crate) fn show_all_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![fld("name", DataType::Utf8View), fld("setting", DataType::Utf8View), fld("description", DataType::Utf8View)]))
}
