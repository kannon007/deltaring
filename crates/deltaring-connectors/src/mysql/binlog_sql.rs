//! UTF-8-Safe Comment-Aware Binlog `QUERY_EVENT` Lexer & XA Identifier Normalizer
//! (`mysql::binlog_sql`).
//!
//! Operates strictly on byte boundaries outside multi-byte UTF-8 codepoints (preventing mid-codepoint
//! slice panics on CJK identifiers such as ``TRUNCATE `ab表` ``) and enforces delimiter checks after
//! SQL keywords (preventing `TRUNCATE table_orders` from matching `TABLE`).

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
    Ignore,
}

fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(after_open) = s.strip_prefix("/*") {
            // Do not skip MySQL versioned executable comments `/*!80000 ... */` completely if they wrap DDL;
            // unwrap `/*!NNNNN inner */` or skip regular comments `/* ... */`.
            if let Some(bang_rest) = after_open.strip_prefix('!') {
                let digits_end = bang_rest
                    .find(|c: char| !c.is_ascii_digit())
                    .unwrap_or(0);
                s = bang_rest[digits_end..].trim_end_matches(';').trim_end();
                if let Some(unwrapped) = s.strip_suffix("*/") {
                    s = unwrapped;
                    continue;
                }
            }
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
        Some(&b) if b.is_ascii_whitespace() || matches!(b, b';' | b'`' | b'"' | b'\'') => {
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
    if end == 0 {
        return None;
    }
    Some((s[..end].to_string(), &s[end..]))
}

pub(crate) fn parse_qualified_mysql_table(s: &str, default_db: &str) -> Option<TableId> {
    let (first, rest) = parse_one_ident(s)?;
    let rest_trim = skip_ws_and_comments(rest);
    if let Some(after_dot) = rest_trim.strip_prefix('.') {
        let (second, _) = parse_one_ident(after_dot)?;
        Some(TableId::new(first, second))
    } else {
        Some(TableId::new(default_db, first))
    }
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
    let s = skip_ws_and_comments(raw_sql).trim_end_matches(';').trim_end();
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
    BinlogSqlAction::Ignore
}
