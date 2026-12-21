//! UTF-8-Safe Comment-Aware Binlog `QUERY_EVENT` Lexer & XA Identifier Normalizer
//! (`mysql::binlog_sql`).
//!
//! Operates strictly on byte boundaries outside multi-byte UTF-8 codepoints (preventing mid-codepoint
//! slice panics on CJK identifiers such as ``TRUNCATE `ab表` ``) and enforces delimiter checks after
//! SQL keywords (preventing `TRUNCATE table_orders` from matching `TABLE`).

use std::borrow::Cow;

use deltaring_connector::TableId;

pub(crate) enum BinlogSqlAction {
    Begin,
    Commit,
    Rollback,
    XaStart(String),
    XaEnd(String),
    XaPrepare(String),
    XaCommit(String),
    XaRollback(String),
    Truncate(TableId),
    AlterTable(TableId),
    RenameTables(Vec<(TableId, TableId)>),
    Ignore,
}

/// Configurable glob noise filter skipping transient online-DDL shadow tables
/// (e.g. `gh-ost` `_*_gho` / `_*_ghc` / `_*_del`, `pt-online-schema-change` `_*_new` / `_*_old`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShadowTableFilter {
    patterns: Vec<String>,
}

impl ShadowTableFilter {
    pub fn new(patterns: Vec<String>) -> Self {
        Self { patterns }
    }

    pub fn is_shadow_table(&self, table_name: &str) -> bool {
        let lower = table_name.to_ascii_lowercase();
        self.patterns.iter().any(|p| glob_ci(p, &lower))
    }
}

fn glob_ci(pattern: &str, text_lower: &str) -> bool {
    let p_str = pattern.to_ascii_lowercase();
    let (p, t) = (p_str.as_bytes(), text_lower.as_bytes());
    let (mut pi, mut ti, mut star, mut m) = (0usize, 0usize, None, 0usize);
    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star = Some(pi);
            pi += 1;
            m = ti;
        } else if let Some(sp) = star {
            pi = sp + 1;
            m += 1;
            ti = m;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Unwraps MySQL executable versioned comments (`/*!NNNNN inner */`) in place by locating each
/// comment's own closing `*/` while ignoring `/*!` inside quoted identifiers, string literals,
/// and regular comments. Zero-allocation fast path when `raw` contains no `/*!`.
fn unwrap_mysql_versioned_comments(raw: &str) -> Cow<'_, str> {
    if !raw.contains("/*!") {
        return Cow::Borrowed(raw);
    }
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len() + 8);
    let (mut i, mut seg_start) = (0usize, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            b'`' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'`' {
                        i += 1;
                        if bytes.get(i) == Some(&b'`') { i += 1; continue; }
                        break;
                    }
                    i += 1;
                }
            }
            b'\'' | b'"' => {
                let q = bytes[i];
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        i += 1 + raw[i + 1..].chars().next().map_or(0, char::len_utf8);
                        continue;
                    }
                    if bytes[i] == q {
                        i += 1;
                        if bytes.get(i) == Some(&q) { i += 1; continue; }
                        break;
                    }
                    i += 1;
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-')
                && bytes.get(i + 2).is_none_or(|b| b.is_ascii_whitespace()) =>
            {
                i = raw[i..].find('\n').map_or(bytes.len(), |nl| i + nl + 1);
            }
            b'#' => {
                i = raw[i..].find('\n').map_or(bytes.len(), |nl| i + nl + 1);
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                if bytes.get(i + 2) == Some(&b'!') {
                    out.push_str(&raw[seg_start..i]);
                    let bang_rest = &raw[i + 3..];
                    if let Some(close) = bang_rest.find("*/") {
                        let inner = &bang_rest[..close];
                        let digits_end = inner.find(|c: char| !c.is_ascii_digit()).unwrap_or(inner.len());
                        out.push(' ');
                        out.push_str(&inner[digits_end..]);
                        out.push(' ');
                        i = i + 3 + close + 2;
                        seg_start = i;
                    } else {
                        seg_start = bytes.len();
                        break;
                    }
                } else {
                    i = raw[i + 2..].find("*/").map_or(bytes.len(), |c| i + 2 + c + 2);
                }
            }
            _ => i += 1,
        }
    }
    out.push_str(&raw[seg_start..]);
    Cow::Owned(out)
}

fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(after_open) = s.strip_prefix("/*") {
            if let Some(end_idx) = after_open.find("*/") {
                s = &after_open[end_idx + 2..];
                continue;
            }
            return "";
        }
        if s.starts_with("--") && s.as_bytes().get(2).is_none_or(|b| b.is_ascii_whitespace()) {
            s = s.find('\n').map_or("", |i| &s[i + 1..]);
            continue;
        }
        if s.starts_with('#') {
            s = s.find('\n').map_or("", |i| &s[i + 1..]);
            continue;
        }
        return s;
    }
}

fn match_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let bytes = s.as_bytes();
    let klen = kw.len();
    if bytes.len() < klen || !bytes[..klen].eq_ignore_ascii_case(kw.as_bytes()) {
        return None;
    }
    match bytes.get(klen) {
        None => Some(""),
        Some(&b)
            if b.is_ascii_whitespace()
                || matches!(b, b';' | b'`' | b'"' | b'\'')
                || s[klen..].starts_with("/*") =>
        {
            Some(skip_ws_and_comments(&s[klen..]))
        }
        _ => None,
    }
}

fn parse_one_ident(s: &str) -> Option<(String, &str)> {
    let s = skip_ws_and_comments(s);
    if let Some(mut rest) = s.strip_prefix('`') {
        let mut out = String::new();
        loop {
            let idx = rest.find('`')?;
            out.push_str(&rest[..idx]);
            rest = &rest[idx + 1..];
            if let Some(escaped) = rest.strip_prefix('`') {
                out.push('`');
                rest = escaped;
            } else {
                return Some((out, rest));
            }
        }
    }
    let end = s
        .find(|c: char| c.is_whitespace() || matches!(c, '.' | ';' | '(' | ','))
        .unwrap_or(s.len());
    let end = end.min(s.find("/*").unwrap_or(end));
    if end == 0 {
        return None;
    }
    Some((s[..end].to_string(), &s[end..]))
}

pub(crate) fn parse_qualified_mysql_table_with_rest<'a>(
    s: &'a str,
    default_db: &str,
) -> Option<(TableId, &'a str)> {
    let (first, rest) = parse_one_ident(s)?;
    let rest_trim = skip_ws_and_comments(rest);
    if let Some(after_dot) = rest_trim.strip_prefix('.') {
        let (second, tail) = parse_one_ident(after_dot)?;
        Some((TableId::new(first, second), tail))
    } else {
        Some((TableId::new(default_db, first), rest))
    }
}

pub(crate) fn parse_qualified_mysql_table(s: &str, default_db: &str) -> Option<TableId> {
    parse_qualified_mysql_table_with_rest(s, default_db).map(|(tid, _)| tid)
}

fn parse_xa_part_hex(s: &str) -> (&str, String) {
    let s = skip_ws_and_comments(s);
    if (s.starts_with("X'") || s.starts_with("x'")) && s[2..].contains('\'') {
        let end = 2 + s[2..].find('\'').unwrap();
        return (&s[end + 1..], s[2..end].to_ascii_lowercase());
    }
    if let Some(hex_body) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        let end = hex_body.find(|c: char| !c.is_ascii_hexdigit()).unwrap_or(hex_body.len());
        return (&hex_body[end..], hex_body[..end].to_ascii_lowercase());
    }
    if let Some(after_q) = s.strip_prefix('\'') {
        let mut bytes = Vec::new();
        let mut chars = after_q.char_indices();
        let mut rest = "";
        while let Some((idx, ch)) = chars.next() {
            if ch == '\'' {
                if after_q[idx + 1..].starts_with('\'') {
                    let _ = chars.next();
                    bytes.push(b'\'');
                } else {
                    rest = &after_q[idx + 1..];
                    break;
                }
            } else if ch == '\\' {
                if let Some((_, esc)) = chars.next() {
                    let mut b = [0u8; 4];
                    bytes.extend_from_slice(esc.encode_utf8(&mut b).as_bytes());
                }
            } else {
                let mut b = [0u8; 4];
                bytes.extend_from_slice(ch.encode_utf8(&mut b).as_bytes());
            }
        }
        let mut hex = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use std::fmt::Write;
            let _ = write!(&mut hex, "{b:02x}");
        }
        return (rest, hex);
    }
    let end = s.find(|c: char| c == ',' || c == ';' || c.is_whitespace()).unwrap_or(s.len());
    (&s[end..], s[..end].to_ascii_lowercase())
}

/// Canonicalizes full MySQL XA XID `(gtrid [, bqual [, formatID]])` into `"{gtrid_hex}:{bqual_hex}:{fmt}"`.
fn normalize_xa_xid_arg(rest: &str) -> String {
    let clean = skip_ws_and_comments(rest).trim_end_matches(';');
    let (r1, gtrid) = parse_xa_part_hex(clean);
    let r1 = skip_ws_and_comments(r1);
    let (r2, bqual) = match r1.strip_prefix(',') {
        Some(after_c1) => parse_xa_part_hex(after_c1),
        None => (r1, String::new()),
    };
    let r2 = skip_ws_and_comments(r2);
    let fmt_id: u64 = match r2.strip_prefix(',') {
        Some(after_c2) => {
            let fs = skip_ws_and_comments(after_c2);
            if let Some(hx) = fs.strip_prefix("0x").or_else(|| fs.strip_prefix("0X")) {
                let end = hx.find(|c: char| !c.is_ascii_hexdigit()).unwrap_or(hx.len());
                u64::from_str_radix(&hx[..end], 16).unwrap_or(1)
            } else {
                let end = fs.find(|c: char| !c.is_ascii_digit()).unwrap_or(fs.len());
                fs[..end].parse::<u64>().unwrap_or(1)
            }
        }
        None => 1,
    };
    format!("{gtrid}:{bqual}:{fmt_id}")
}

pub(crate) fn classify_binlog_query_sql(raw_sql: &str, default_db: &str) -> BinlogSqlAction {
    let norm = unwrap_mysql_versioned_comments(raw_sql);
    let s = skip_ws_and_comments(&norm).trim_end_matches(';').trim_end();
    if s.is_empty() {
        return BinlogSqlAction::Ignore;
    }
    if match_kw(s, "BEGIN").is_some_and(str::is_empty) {
        return BinlogSqlAction::Begin;
    }
    if match_kw(s, "COMMIT").is_some_and(str::is_empty) {
        return BinlogSqlAction::Commit;
    }
    if match_kw(s, "ROLLBACK").is_some_and(str::is_empty) {
        return BinlogSqlAction::Rollback;
    }
    if let Some(xa_rest) = match_kw(s, "XA") {
        if let Some(r) = match_kw(xa_rest, "START").or_else(|| match_kw(xa_rest, "BEGIN")) {
            return BinlogSqlAction::XaStart(normalize_xa_xid_arg(r));
        }
        if let Some(r) = match_kw(xa_rest, "END") {
            return BinlogSqlAction::XaEnd(normalize_xa_xid_arg(r));
        }
        if let Some(r) = match_kw(xa_rest, "PREPARE") {
            return BinlogSqlAction::XaPrepare(normalize_xa_xid_arg(r));
        }
        if let Some(r) = match_kw(xa_rest, "COMMIT") {
            return BinlogSqlAction::XaCommit(normalize_xa_xid_arg(r));
        }
        if let Some(r) = match_kw(xa_rest, "ROLLBACK") {
            return BinlogSqlAction::XaRollback(normalize_xa_xid_arg(r));
        }
        return BinlogSqlAction::Ignore;
    }
    if let Some(after_trunc) = match_kw(s, "TRUNCATE") {
        let tbl_s = match_kw(after_trunc, "TABLE").unwrap_or(after_trunc);
        if let Some(tid) = parse_qualified_mysql_table(tbl_s, default_db) {
            return BinlogSqlAction::Truncate(tid);
        }
    }
    if let Some(after_alter) = match_kw(s, "ALTER") {
        if let Some(tbl_s) = match_kw(after_alter, "TABLE") {
            if let Some(tid) = parse_qualified_mysql_table(tbl_s, default_db) {
                return BinlogSqlAction::AlterTable(tid);
            }
        }
    }
    if let Some(after_rename) = match_kw(s, "RENAME") {
        if let Some(mut rest) = match_kw(after_rename, "TABLE") {
            let mut pairs = Vec::new();
            while let Some((src, r1)) = parse_qualified_mysql_table_with_rest(rest, default_db) {
                let Some(after_to) = match_kw(skip_ws_and_comments(r1), "TO") else { break };
                let Some((dst, r2)) = parse_qualified_mysql_table_with_rest(after_to, default_db) else {
                    break;
                };
                pairs.push((src, dst));
                let r2_trim = skip_ws_and_comments(r2);
                if let Some(next) = r2_trim.strip_prefix(',') {
                    rest = next;
                } else {
                    break;
                }
            }
            if !pairs.is_empty() {
                return BinlogSqlAction::RenameTables(pairs);
            }
        }
    }
    BinlogSqlAction::Ignore
}
