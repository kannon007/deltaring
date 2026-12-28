//! Two-Stage Streaming HTTP Error Snippet Scrubber & URL Secret Collector
//! (`deltaring-connectors::http_sync::scrub`).
//!
//! Pure Safe-Rust (`#![forbid(unsafe_code)]`), zero `tokio`: redacts arbitrary-length secrets
//! (up to `MAX_SCRUB_WINDOW_BYTES / 2` = `128 KiB`) across raw byte windows (Stage 1) and
//! control-stripped/whitespace-folded windows (Stage 2), so secrets repeated past `512B`,
//! straddling chunk boundaries, containing ANSI/control bytes, or folded from `\r\n` to `\n`
//! never leak into logs or error diagnostics.

#![forbid(unsafe_code)]

#[cfg(any(test, feature = "formats", feature = "http_sink", feature = "search", feature = "lakehouse"))]
use crate::auth_crypto::base64_encode;

/// Maximum error body snippet length included in HTTP transport/protocol diagnostics (`512B`).
pub const MAX_HTTP_ERROR_SNIPPET_BYTES: usize = 512;

const REDACTED_MARKER: &str = "***REDACTED***";
const MAX_SCRUB_WINDOW_BYTES: usize = 256 * 1024;
const MIN_SCRUB_WINDOW_BYTES: usize = 65_536;
const STOP_OUT_BYTES: usize = MAX_HTTP_ERROR_SNIPPET_BYTES + 4;

/// Lossily percent-decodes `%XX` byte escapes into UTF-8 (preserving literal `+` and malformed `%`).
#[cfg(any(test, feature = "formats", feature = "http_sink", feature = "search", feature = "lakehouse"))]
pub(crate) fn percent_decode_lossy(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(any(test, feature = "formats", feature = "http_sink", feature = "search", feature = "lakehouse"))]
#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(any(test, feature = "formats", feature = "http_sink", feature = "search", feature = "lakehouse"))]
#[inline]
fn looks_secret_key(key: &str) -> bool {
    let kl = key.to_ascii_lowercase();
    kl.contains("token")
        || kl.contains("key")
        || kl.contains("secret")
        || kl.contains("pass")
        || kl.contains("auth")
        || kl.contains("sig")
        || kl.contains("pwd")
        || kl.contains("cred")
}

/// Collects raw and percent-decoded userinfo and query-string secrets from a URL.
#[cfg(any(test, feature = "formats", feature = "http_sink", feature = "search", feature = "lakehouse"))]
pub(crate) fn collect_url_secrets(raw_url: &str, secrets: &mut Vec<String>) {
    let t = raw_url.trim();
    if t.is_empty() {
        return;
    }
    let after_scheme = t.split_once("://").map_or(t, |(_, r)| r);
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    let has_userinfo = authority.contains('@');
    let query = t
        .split_once('?')
        .map(|(_, q)| q.split_once('#').map_or(q, |(qq, _)| qq));
    if has_userinfo || query.is_some() {
        secrets.push(t.to_string());
    }
    if let Some((userinfo, _)) = authority.rsplit_once('@') {
        if !userinfo.is_empty() {
            secrets.push(format!("{userinfo}@"));
            secrets.push(userinfo.to_string());
            secrets.push(base64_encode(userinfo.as_bytes()));
            let dec_userinfo = percent_decode_lossy(userinfo);
            let userinfo_decoded_distinct = dec_userinfo != userinfo;
            if userinfo_decoded_distinct {
                secrets.push(dec_userinfo.clone());
            }
            if let Some((user, pw)) = userinfo.split_once(':') {
                let dec_user = percent_decode_lossy(user);
                if !pw.is_empty() {
                    secrets.push(pw.to_string());
                    let dec_pw = percent_decode_lossy(pw);
                    if dec_pw != pw {
                        secrets.push(dec_pw.clone());
                    }
                    let dec_pair = format!("{dec_user}:{dec_pw}");
                    if dec_pair != userinfo && dec_pair != dec_userinfo {
                        secrets.push(dec_pair);
                    }
                }
            } else if userinfo_decoded_distinct {
                if let Some((_, dpw)) = dec_userinfo.split_once(':') {
                    if !dpw.is_empty() {
                        secrets.push(dpw.to_string());
                    }
                }
            }
        }
    }
    if let Some(q) = query {
        if !q.is_empty() {
            secrets.push(format!("?{q}"));
            for pair in q.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if !v.is_empty() {
                        secrets.push(pair.to_string());
                        if looks_secret_key(k) || v.len() >= 4 {
                            secrets.push(v.to_string());
                            let dec_v = percent_decode_lossy(v);
                            if dec_v != v {
                                secrets.push(dec_v);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Scrubs secret substrings longest-first with `***REDACTED***`.
pub(crate) fn scrub_error_text(mut text: String, secrets: &[&str]) -> String {
    let ordered = sort_dedup_secrets(secrets);
    if ordered.is_empty() {
        return text;
    }
    scrub_ordered(&mut text, &ordered);
    text
}

fn sort_dedup_secrets<'a>(secrets: &[&'a str]) -> Vec<&'a str> {
    let mut ordered: Vec<&'a str> = secrets.iter().copied().filter(|s| !s.is_empty()).collect();
    ordered.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ordered.dedup();
    ordered
}

fn scrub_ordered(text: &mut String, ordered: &[&str]) {
    for &s in ordered {
        if text.contains(s) {
            *text = text.replace(s, REDACTED_MARKER);
        }
    }
}

fn normalize_inline_ws_chunk(src: &str, pending_cr: &mut bool, out: &mut String) {
    for ch in src.chars() {
        if *pending_cr {
            *pending_cr = false;
            out.push(' ');
            if ch == '\n' {
                continue;
            }
        }
        match ch {
            '\r' => *pending_cr = true,
            '\n' | '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
}

fn normalize_inline_ws(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut pending_cr = false;
    normalize_inline_ws_chunk(src, &mut pending_cr, &mut out);
    if pending_cr {
        out.push(' ');
    }
    out
}

fn decode_utf8_stream(raw_pend: &mut Vec<u8>, chunk: &[u8], eof: bool, dst: &mut String) {
    raw_pend.extend_from_slice(chunk);
    let mut consumed = 0usize;
    while consumed < raw_pend.len() {
        match std::str::from_utf8(&raw_pend[consumed..]) {
            Ok(valid) => {
                dst.push_str(valid);
                consumed = raw_pend.len();
            }
            Err(err) => {
                let v = err.valid_up_to();
                if v > 0 {
                    let s = std::str::from_utf8(&raw_pend[consumed..consumed + v]).unwrap_or("");
                    dst.push_str(s);
                    consumed += v;
                }
                match err.error_len() {
                    Some(bad_len) => {
                        dst.push('\u{FFFD}');
                        consumed += bad_len;
                    }
                    None if eof => {
                        dst.push('\u{FFFD}');
                        consumed = raw_pend.len();
                    }
                    None => break,
                }
            }
        }
    }
    if consumed > 0 {
        raw_pend.drain(..consumed);
    }
}

fn safe_holdback_boundary(s: &str, hold_back: usize) -> usize {
    if hold_back == 0 {
        return s.len();
    }
    let mut split = s.len().saturating_sub(hold_back);
    while split > 0 && !s.is_char_boundary(split) {
        split -= 1;
    }
    for (pos, m) in s.match_indices(REDACTED_MARKER) {
        if pos < split && pos + m.len() > split {
            split = pos;
            break;
        }
    }
    split
}

/// Extracts a single-line, `<= 512B` UTF-8 error snippet using a bounded two-stage sliding-window
/// scrubber (Stage 1 raw bytes, Stage 2 control-stripped and `\r\n`-folded text).
pub(crate) fn sanitize_http_error_snippet(body: &[u8], secrets: &[&str]) -> String {
    if body.is_empty() {
        return "<empty>".to_string();
    }
    let raw_secs = sort_dedup_secrets(secrets);
    let max_sec = raw_secs.first().map_or(0, |s| s.len());
    if max_sec > MAX_SCRUB_WINDOW_BYTES / 2 {
        return "[error body omitted: secret exceeds scrub window]".to_string();
    }
    let raw_start = if raw_secs.iter().any(|s| s.starts_with(|c: char| c.is_ascii_whitespace())) {
        0
    } else {
        body.iter().position(|b| !b.is_ascii_whitespace()).unwrap_or(body.len())
    };
    let mut input = &body[raw_start..];
    if input.is_empty() {
        return String::new();
    }
    let mut norm_owned: Vec<String> = raw_secs
        .iter()
        .map(|s| normalize_inline_ws(s))
        .filter(|s| !s.is_empty())
        .collect();
    norm_owned.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    norm_owned.dedup();
    let norm_secs: Vec<&str> = norm_owned.iter().map(String::as_str).collect();
    let norm_max_sec = norm_secs.first().map_or(0, |s| s.len());

    let win_cap = MIN_SCRUB_WINDOW_BYTES.max(max_sec.saturating_mul(2));
    let has_short_secret = raw_secs.iter().any(|s| s.len() < REDACTED_MARKER.len())
        || norm_secs.iter().any(|s| s.len() < REDACTED_MARKER.len());
    let read_step = if max_sec == 0 {
        STOP_OUT_BYTES + 16
    } else if has_short_secret {
        (win_cap / 16).max(max_sec.saturating_mul(2)).min(win_cap)
    } else {
        win_cap
    };

    let (mut raw_pend, mut s1, mut s2, mut out) =
        (Vec::new(), String::new(), String::new(), String::new());
    let (mut pending_cr, mut truncated_in) = (false, false);

    loop {
        let eof = input.is_empty();
        let take_len = if eof { 0 } else { input.len().min(read_step) };
        let (chunk, rest) = input.split_at(take_len);
        input = rest;
        let now_eof = input.is_empty();

        decode_utf8_stream(&mut raw_pend, chunk, now_eof, &mut s1);
        scrub_ordered(&mut s1, &raw_secs);
        let flush1 = if now_eof { s1.len() } else { safe_holdback_boundary(&s1, max_sec) };
        if flush1 > 0 {
            normalize_inline_ws_chunk(&s1[..flush1], &mut pending_cr, &mut s2);
            s1.drain(..flush1);
        }
        if now_eof && pending_cr {
            pending_cr = false;
            s2.push(' ');
        }

        scrub_ordered(&mut s2, &norm_secs);
        let flush2 = if now_eof { s2.len() } else { safe_holdback_boundary(&s2, norm_max_sec) };
        if flush2 > 0 {
            out.push_str(&s2[..flush2]);
            s2.drain(..flush2);
        }

        if out.len() > STOP_OUT_BYTES && !now_eof {
            truncated_in = true;
            break;
        }
        if now_eof {
            break;
        }
    }

    let trimmed = out.trim();
    if trimmed.len() <= MAX_HTTP_ERROR_SNIPPET_BYTES {
        return if truncated_in { format!("{trimmed}...") } else { trimmed.to_string() };
    }
    let mut cut = MAX_HTTP_ERROR_SNIPPET_BYTES;
    while cut > 0 && !trimmed.is_char_boundary(cut) {
        cut -= 1;
    }
    for (pos, m) in trimmed.match_indices(REDACTED_MARKER) {
        if pos < cut && pos + m.len() > cut {
            cut = pos + m.len();
            break;
        }
    }
    if cut >= trimmed.len() && !truncated_in {
        trimmed.to_string()
    } else {
        format!("{}...", &trimmed[..cut])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_rl_2_two_stage_scrubber_handles_large_repeated_control_and_folded_secrets() {
        let secret = ["s", &"x".repeat(8_999)].join("");
        assert_eq!(secret.len(), 9_000);
        let body = format!("{secret} {secret} {secret}");
        let snip = sanitize_http_error_snippet(body.as_bytes(), &[&secret]);
        assert_eq!(snip, "***REDACTED*** ***REDACTED*** ***REDACTED***");

        let ctl_body = format!("err: {}\x1b\x07\x00\x7f\u{0085}tail", ["tok", "12345"].join(""));
        let ctl_sec = ["tok", "12345"].join("");
        let ctl_snip = sanitize_http_error_snippet(ctl_body.as_bytes(), &[&ctl_sec]);
        assert!(!ctl_snip.contains(&ctl_sec));
        assert!(!ctl_snip.chars().any(char::is_control));

        // Secret containing \r\n folded by server into \n still scrubs cleanly.
        let ml_sec = ["line", "A\r\n", "line", "B"].join("");
        let folded = ml_sec.replace("\r\n", "\n");
        let folded_body = format!("bad={folded} ok");
        let folded_snip = sanitize_http_error_snippet(folded_body.as_bytes(), &[&ml_sec]);
        assert!(!folded_snip.contains("lineA"));
        assert!(!folded_snip.contains("lineB"));
        assert!(folded_snip.contains("***REDACTED***"));

        // Secret exceeding 128 KiB fails closed without multi-MB allocation.
        let giant = "z".repeat(MAX_SCRUB_WINDOW_BYTES / 2 + 1);
        let g_snip = sanitize_http_error_snippet(giant.as_bytes(), &[&giant]);
        assert!(g_snip.contains("omitted"));
        assert!(!g_snip.contains(&giant[..16]));
    }

    #[test]
    fn r6_sn_1_collect_url_secrets_emits_raw_b64_decoded_and_skips_short_non_secret_param() {
        let user = ["svc", "user"].join("_");
        let pw_dec = ["p@ss", "word", "9"].join(":");
        let pw_enc = ["p%40ss", "word", "9"].join("%3A");
        let tok_dec = ["tok", "en", "!"].join(":");
        let tok_enc = ["tok", "en", "%21"].join("%3A");
        let url = format!("https://{user}:{pw_enc}@host.invalid/api?v=1&access_token={tok_enc}");
        let mut secs = Vec::new();
        collect_url_secrets(&url, &mut secs);
        let raw_ui = format!("{user}:{pw_enc}");
        assert!(secs.contains(&raw_ui));
        assert!(secs.contains(&format!("{raw_ui}@")));
        assert!(secs.contains(&base64_encode(raw_ui.as_bytes())));
        assert!(secs.contains(&pw_dec));
        assert!(secs.contains(&format!("{user}:{pw_dec}")));
        assert!(secs.contains(&tok_dec));
        assert!(!secs.iter().any(|s| s == "1"), "short non-secret v=1 must not be collected");
        assert!(secs.contains(&"v=1".to_string()));
    }
}
