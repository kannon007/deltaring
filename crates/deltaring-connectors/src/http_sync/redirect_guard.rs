//! HTTP Redirect Resolution, SSRF Link-Local Guards & Host Allowlist Normalization
//! (`deltaring-connectors::http_sync::redirect_guard`).

#![forbid(unsafe_code)]

use std::net::{IpAddr, Ipv4Addr};

use crate::error::LakehouseError;
use crate::http_sync::{parse_http_url, HttpScheme, ParsedHttpUrl};

#[inline]
pub(crate) fn same_http_origin(a: &ParsedHttpUrl, b: &ParsedHttpUrl) -> bool {
    a.scheme == b.scheme && a.port == b.port && a.host.eq_ignore_ascii_case(&b.host)
}

pub(crate) fn resolve_redirect_url(base: &ParsedHttpUrl, loc: &str) -> Result<String, LakehouseError> {
    let t = loc.trim();
    if t.is_empty() || t.contains('\r') || t.contains('\n') || t.contains('\0') {
        return Err(LakehouseError::Transport("invalid HTTP redirect Location header".into()));
    }
    if t.as_bytes().get(..7).is_some_and(|b| b.eq_ignore_ascii_case(b"http://"))
        || t.as_bytes().get(..8).is_some_and(|b| b.eq_ignore_ascii_case(b"https://"))
    {
        Ok(t.to_string())
    } else if t.starts_with("//") {
        Ok(format!("{}:{t}", base.scheme.as_str()))
    } else if t.contains("://") {
        Err(LakehouseError::Transport("unsupported scheme in HTTP redirect Location".into()))
    } else if t.starts_with('/') {
        Ok(format!("{}://{}{t}", base.scheme.as_str(), base.host_header))
    } else {
        Ok(format!("{}://{}/{t}", base.scheme.as_str(), base.host_header))
    }
}

/// Normalizes a hostname or bracketed IPv6 literal by trimming whitespace, stripping outer `[...]`,
/// removing IPv6 zone IDs (`%...` / `%25...`), stripping trailing DNS root dots, and lowercasing.
fn normalize_host_str(host: &str) -> String {
    let mut s = host.trim().trim_end_matches('.');
    if let Some(inner) = s.strip_prefix('[').and_then(|r| r.strip_suffix(']')) {
        s = inner;
    }
    if let Some((before, _)) = s.split_once('%') {
        s = before;
    }
    s.trim_end_matches('.').to_ascii_lowercase()
}

fn parse_inet_aton_part(part: &str) -> Option<u32> {
    if part.is_empty() {
        return None;
    }
    if let Some(hex) = part.strip_prefix("0x").or_else(|| part.strip_prefix("0X")) {
        if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        return u32::from_str_radix(hex, 16).ok();
    }
    if part.starts_with('0') && part.len() > 1 {
        if !part.bytes().all(|b| matches!(b, b'0'..=b'7')) {
            return None;
        }
        return u32::from_str_radix(part, 8).ok();
    }
    if !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    part.parse::<u32>().ok()
}

/// Parses POSIX `inet_aton` non-canonical IPv4 literals (1..=4 dot-separated parts in decimal,
/// `0x` hex, or leading-`0` octal).
pub(crate) fn parse_non_canonical_ipv4(host: &str) -> Option<Ipv4Addr> {
    if host.is_empty() {
        return None;
    }
    let parts: Vec<&str> = host.split('.').collect();
    if parts.is_empty() || parts.len() > 4 {
        return None;
    }
    let mut vals = [0u32; 4];
    for (i, p) in parts.iter().enumerate() {
        vals[i] = parse_inet_aton_part(p)?;
    }
    let ip = match parts.len() {
        1 => vals[0],
        2 if vals[0] <= 0xff && vals[1] <= 0x00ff_ffff => (vals[0] << 24) | vals[1],
        3 if vals[0] <= 0xff && vals[1] <= 0xff && vals[2] <= 0xffff => {
            (vals[0] << 24) | (vals[1] << 16) | vals[2]
        }
        4 if vals[0] <= 0xff && vals[1] <= 0xff && vals[2] <= 0xff && vals[3] <= 0xff => {
            (vals[0] << 24) | (vals[1] << 16) | (vals[2] << 8) | vals[3]
        }
        _ => return None,
    };
    Some(Ipv4Addr::from(ip))
}

#[inline]
fn is_forbidden_ipv4(v4: Ipv4Addr) -> bool {
    v4.is_link_local() || v4.octets()[0] == 0
}

pub(crate) fn is_link_local_redirect_host(host: &str) -> bool {
    let bare = normalize_host_str(host);
    if bare.is_empty() {
        return false;
    }
    if matches!(bare.as_str(), "metadata.google.internal" | "metadata.goog" | "instance-data") {
        return true;
    }
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => is_forbidden_ipv4(v4),
            IpAddr::V6(v6) => {
                let s = v6.segments();
                let v4_compat = Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
                (s[0] & 0xffc0) == 0xfe80
                    || v6.is_unspecified()
                    || s == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
                    || v6.to_ipv4_mapped().is_some_and(is_forbidden_ipv4)
                    || (!v6.is_loopback() && s[..6] == [0; 6] && is_forbidden_ipv4(v4_compat))
            }
        };
    }
    if let Some(rest) = bare.strip_prefix("::ffff:") {
        if parse_non_canonical_ipv4(rest).is_some_and(is_forbidden_ipv4) {
            return true;
        }
    }
    parse_non_canonical_ipv4(&bare).is_some_and(is_forbidden_ipv4)
}

pub(crate) fn normalize_allowlist_entry(raw: &str) -> String {
    let t = raw.trim();
    let no_sch = t.split_once("://").map_or(t, |(_, rest)| rest);
    let authority = no_sch.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim();
    if host_port.is_empty() {
        return String::new();
    }
    if let Some(rest) = host_port.strip_prefix('[') {
        let Some((inner, after)) = rest.split_once(']') else {
            return String::new();
        };
        let bare = normalize_host_str(inner);
        if bare.is_empty() {
            return String::new();
        }
        return match after.strip_prefix(':') {
            Some(p) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => format!("[{bare}]:{p}"),
            None if after.is_empty() => format!("[{bare}]"),
            _ => String::new(),
        };
    }
    if host_port.matches(':').count() > 1 {
        return normalize_host_str(host_port);
    }
    if let Some((h, p)) = host_port.rsplit_once(':') {
        let bare = normalize_host_str(h);
        if bare.is_empty() || p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
            return String::new();
        }
        format!("{bare}:{p}")
    } else {
        normalize_host_str(host_port)
    }
}

pub(crate) fn host_in_allowlist(next: &ParsedHttpUrl, allowlist: &[String]) -> bool {
    let bare = normalize_host_str(&next.host);
    if bare.is_empty() {
        return false;
    }
    let bracketed = if bare.contains(':') { format!("[{bare}]") } else { bare.clone() };
    let host_port = format!("{bracketed}:{}", next.port);
    allowlist.iter().any(|e| e == &bare || e == &bracketed || e == &host_port)
}

pub(crate) fn validate_followup_url_policy(
    origin: &ParsedHttpUrl,
    prev: &ParsedHttpUrl,
    next_raw: &str,
    allow_cross_origin: bool,
    allowlist: Option<&[String]>,
    forbid_link_local: bool,
    ctx: &str,
) -> Result<ParsedHttpUrl, LakehouseError> {
    let next = validate_followup_url(origin, prev, next_raw, allow_cross_origin, ctx)?;
    if forbid_link_local && is_link_local_redirect_host(&next.host) {
        return Err(LakehouseError::InvalidInput(format!(
            "{ctx}: refusing redirect to link-local/metadata host '{}'",
            next.host_header
        )));
    }
    if let Some(allowed) = allowlist {
        if !same_http_origin(origin, &next) && !host_in_allowlist(&next, allowed) {
            return Err(LakehouseError::InvalidInput(format!(
                "{ctx}: refusing redirect to non-allowlisted host '{}'",
                next.host_header
            )));
        }
    }
    Ok(next)
}

pub(crate) fn validate_followup_url(
    origin: &ParsedHttpUrl,
    prev: &ParsedHttpUrl,
    next_raw: &str,
    allow_cross_origin: bool,
    ctx: &str,
) -> Result<ParsedHttpUrl, LakehouseError> {
    let next = parse_http_url(next_raw)?;
    if (origin.scheme == HttpScheme::Https || prev.scheme == HttpScheme::Https)
        && next.scheme == HttpScheme::Http
    {
        return Err(LakehouseError::Transport(format!(
            "{ctx}: refusing HTTPS -> HTTP downgrade redirect"
        )));
    }
    if !allow_cross_origin && !same_http_origin(origin, &next) {
        return Err(LakehouseError::Transport(format!(
            "{ctx}: refusing cross-origin redirect to {}://{}",
            next.scheme.as_str(),
            next.host_header
        )));
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r4_p1_1_ipv6_loopback_allowed_and_link_local_or_v4_compat_blocked() {
        for allowed in ["[::1]", "::1", "[::1%25lo]", "[0:0:0:0:0:0:0:1]", "[::ffff:127.0.0.1]", "[fd12::1]", "127.0.0.1"] {
            assert!(!is_link_local_redirect_host(allowed), "expected allowed for {allowed}");
        }
        for blocked in [
            "[::]", "::", "[::0.0.0.2]", "[::0.1.2.3]", "[::169.254.169.254]",
            "[::ffff:0.0.0.0]", "[::ffff:0.1.2.3]", "[::ffff:0.0]", "[::ffff:169.254.169.254]",
            "[fe80::1]", "[fe80::1%25eth0]", "[febf::1]", "[fd00:ec2::254]",
        ] {
            assert!(is_link_local_redirect_host(blocked), "expected blocked for {blocked}");
        }
        let origin = parse_http_url("http://[::1]:8030/api/transaction/load").unwrap();
        let allow_bracket = vec![normalize_allowlist_entry("[::1]:8040")];
        let allow_bare = vec![normalize_allowlist_entry("::1")];
        assert!(validate_followup_url_policy(&origin, &origin, "http://[::1]:8040/api/transaction/load", true, None, true, "t").is_ok());
        assert!(validate_followup_url_policy(&origin, &origin, "http://[::1]:8040/api/transaction/load", true, Some(&allow_bracket), true, "t").is_ok());
        assert!(validate_followup_url_policy(&origin, &origin, "http://[::1]:8040/api/transaction/load", true, Some(&allow_bare), true, "t").is_ok());
        assert!(validate_followup_url_policy(&origin, &origin, "http://[::]:8040/api/transaction/load", true, None, true, "t").is_err());
        assert!(validate_followup_url_policy(&origin, &origin, "http://[::ffff:0.1.2.3]:8040/api/transaction/load", true, None, true, "t").is_err());
    }
}
