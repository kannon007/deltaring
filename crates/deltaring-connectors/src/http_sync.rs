//! Shared Pooled Pure Safe-Rust Synchronous HTTP/HTTPS Client (`deltaring-connectors::http_sync`).
//!
//! Built atop [`deltaring_connector::build_ureq_agent`] (Keep-Alive connection pooling, native
//! `rustls` TLS with `ring` provider, zero `tokio`, zero automatic `gzip` decompression), with
//! bounded `max_response_bytes`, HTTPS-downgrade & cross-origin redirect guards, and opt-in
//! `307`/`308` redirect forwarding for StarRocks/Doris FE -> BE stream loads.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use deltaring_connector::{build_ureq_agent, TlsConfigSpec};
use ureq::Agent;

use crate::auth_crypto::base64_encode;
use crate::error::LakehouseError;

pub const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HttpScheme { Http, Https }

impl HttpScheme {
    pub fn as_str(self) -> &'static str { match self { Self::Http => "http", Self::Https => "https" } }
    pub fn default_port(self) -> u16 { match self { Self::Http => 80, Self::Https => 443 } }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HttpMethod { Get, Head, Post, Put, Delete }

impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self { Self::Get => "GET", Self::Head => "HEAD", Self::Post => "POST", Self::Put => "PUT", Self::Delete => "DELETE" }
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub enum HttpAuth {
    #[default]
    None,
    Basic { user: String, password: String },
    Bearer(String),
}

impl fmt::Debug for HttpAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("HttpAuth::None"),
            Self::Basic { user, .. } => f.debug_struct("HttpAuth::Basic").field("user", user).field("password", &"***REDACTED***").finish(),
            Self::Bearer(_) => f.write_str("HttpAuth::Bearer(***REDACTED***)"),
        }
    }
}

impl HttpAuth {
    pub fn to_header_value(&self) -> Option<String> {
        match self {
            Self::None => None,
            Self::Basic { user, password } => Some(format!("Basic {}", base64_encode(format!("{user}:{password}").as_bytes()))),
            Self::Bearer(tok) => Some(format!("Bearer {tok}")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpClientConfig {
    pub connect_timeout: Duration, pub io_timeout: Duration,
    pub max_response_bytes: usize, pub max_redirects: u8, pub tls: Option<TlsConfigSpec>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES, max_redirects: 4, tls: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpResponse { pub status: u16, pub headers: BTreeMap<String, String>, pub body: Vec<u8> }

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> { self.headers.get(&name.to_ascii_lowercase()).map(String::as_str) }
    pub fn body_lossy(&self) -> String { String::from_utf8_lossy(&self.body).into_owned() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedHttpUrl {
    pub scheme: HttpScheme, pub host: String, pub port: u16,
    pub host_header: String, pub path_and_query: String,
}

pub fn parse_http_url(raw: &str) -> Result<ParsedHttpUrl, LakehouseError> {
    let trimmed = raw.trim();
    if trimmed.contains('\r') || trimmed.contains('\n') || trimmed.contains('\0') {
        return Err(LakehouseError::InvalidInput("CR/LF/NUL forbidden in HTTP URL".into()));
    }
    let (scheme, rest) = if let Some(idx) = trimmed.find("://") {
        let (sch, after) = (&trimmed[..idx], &trimmed[idx + 3..]);
        if sch.eq_ignore_ascii_case("https") { (HttpScheme::Https, after) }
        else if sch.eq_ignore_ascii_case("http") { (HttpScheme::Http, after) }
        else { return Err(LakehouseError::InvalidInput(format!("unsupported URL scheme '{sch}'"))); }
    } else {
        (HttpScheme::Http, trimmed)
    };
    let rest = rest.split_once('#').map_or(rest, |(before, _)| before);
    if rest.is_empty() { return Err(LakehouseError::InvalidInput("empty HTTP URL".into())); }
    let (raw_authority, path_part) = match rest.find(['/', '?']) {
        Some(idx) if rest.as_bytes()[idx] == b'/' => (&rest[..idx], rest[idx..].to_string()),
        Some(idx) => (&rest[..idx], format!("/{}", &rest[idx..])),
        None => (rest, "/".to_string()),
    };
    // Strip any `user:pass@` userinfo before port parsing and never echo userinfo in errors.
    let authority = raw_authority.rsplit_once('@').map_or(raw_authority, |(_, hp)| hp);
    if authority.is_empty() { return Err(LakehouseError::InvalidInput("invalid or missing HTTP authority".into())); }
    let default_port = scheme.default_port();
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let (h, after) = stripped.split_once(']')
            .ok_or_else(|| LakehouseError::InvalidInput("unclosed IPv6 host in HTTP URL".into()))?;
        let p = match after.strip_prefix(':') {
            Some(ps) => ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput("invalid port in HTTP URL".into()))?,
            None if after.is_empty() => default_port,
            None => return Err(LakehouseError::InvalidInput("malformed IPv6 authority in HTTP URL".into())),
        };
        (format!("[{h}]"), p)
    } else if let Some((h, ps)) = authority.rsplit_once(':') {
        let p = ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput("invalid port in HTTP URL".into()))?;
        (h.to_string(), p)
    } else {
        (authority.to_string(), default_port)
    };
    if host.is_empty() { return Err(LakehouseError::InvalidInput("missing host in HTTP URL".into())); }
    let host_header = if port == default_port { host.clone() } else { format!("{host}:{port}") };
    Ok(ParsedHttpUrl { scheme, host, port, host_header, path_and_query: path_part })
}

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

pub(crate) fn is_link_local_redirect_host(host: &str) -> bool {
    let bare = host.trim().trim_start_matches('[').trim_end_matches(']').to_ascii_lowercase();
    if matches!(bare.as_str(), "metadata.google.internal" | "metadata.goog" | "instance-data") { return true; }
    let bad_v4 = |v4: Ipv4Addr| v4.is_link_local() || v4.is_unspecified();
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => bad_v4(v4),
            IpAddr::V6(v6) => {
                let s = v6.segments();
                (s[0] & 0xffc0) == 0xfe80 || v6.is_unspecified()
                    || s == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254]
                    || v6.to_ipv4_mapped().is_some_and(bad_v4)
                    || (s[..6] == [0; 6] && v6.to_ipv4().is_some_and(bad_v4))
            }
        };
    }
    bare.strip_prefix("0x").and_then(|h| u32::from_str_radix(h, 16).ok())
        .or_else(|| bare.parse::<u32>().ok()).is_some_and(|n| bad_v4(Ipv4Addr::from(n)))
}

fn normalize_allowlist_entry(raw: &str) -> String {
    let t = raw.trim();
    let no_sch = t.split_once("://").map_or(t, |(_, rest)| rest);
    let authority = no_sch.split(['/', '?', '#']).next().unwrap_or("");
    authority.rsplit_once('@').map_or(authority, |(_, h)| h).trim().to_ascii_lowercase()
}

fn host_in_allowlist(next: &ParsedHttpUrl, allowlist: &[String]) -> bool {
    let host_l = next.host.to_ascii_lowercase();
    let bare = host_l.trim_start_matches('[').trim_end_matches(']');
    let (host_port, hdr_l) = (format!("{host_l}:{}", next.port), next.host_header.to_ascii_lowercase());
    allowlist.iter().any(|e| e == bare || e == &host_l || e == &host_port || e == &hdr_l)
}

pub(crate) fn validate_followup_url_policy(
    origin: &ParsedHttpUrl, prev: &ParsedHttpUrl, next_raw: &str,
    allow_cross_origin: bool, allowlist: Option<&[String]>, forbid_link_local: bool, ctx: &str,
) -> Result<ParsedHttpUrl, LakehouseError> {
    let next = validate_followup_url(origin, prev, next_raw, allow_cross_origin, ctx)?;
    if forbid_link_local && is_link_local_redirect_host(&next.host) {
        return Err(LakehouseError::InvalidInput(format!("{ctx}: refusing redirect to link-local/metadata host '{}'", next.host_header)));
    }
    if let Some(allowed) = allowlist {
        if !same_http_origin(origin, &next) && !host_in_allowlist(&next, allowed) {
            return Err(LakehouseError::InvalidInput(format!("{ctx}: refusing redirect to non-allowlisted host '{}'", next.host_header)));
        }
    }
    Ok(next)
}

pub(crate) fn validate_followup_url(
    origin: &ParsedHttpUrl, prev: &ParsedHttpUrl, next_raw: &str, allow_cross_origin: bool, ctx: &str,
) -> Result<ParsedHttpUrl, LakehouseError> {
    let next = parse_http_url(next_raw)?;
    if (origin.scheme == HttpScheme::Https || prev.scheme == HttpScheme::Https) && next.scheme == HttpScheme::Http {
        return Err(LakehouseError::Transport(format!("{ctx}: refusing HTTPS -> HTTP downgrade redirect")));
    }
    if !allow_cross_origin && !same_http_origin(origin, &next) {
        return Err(LakehouseError::Transport(format!("{ctx}: refusing cross-origin redirect to {}://{}", next.scheme.as_str(), next.host_header)));
    }
    Ok(next)
}

/// Percent-encodes a single RFC 3986 query value or URI component.
pub fn uri_encode_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') { out.push(b as char); }
        else { out.push_str(&format!("%{b:02X}")); }
    }
    out
}

/// Percent-encodes an object/URI path segment-by-segment while preserving `/` separators.
pub fn uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len() + 8);
    for (i, seg) in path.split('/').enumerate() {
        if i > 0 { out.push('/'); }
        out.push_str(&uri_encode_component(seg));
    }
    out
}

#[derive(Clone, Debug)]
pub struct SyncHttpClient {
    cfg: HttpClientConfig,
    agent: Agent,
    allow_cross_origin_redirect_auth: bool,
    redirect_host_allowlist: Option<Vec<String>>,
    forbid_link_local_redirects: bool,
}

impl SyncHttpClient {
    pub fn new(cfg: HttpClientConfig) -> Result<Self, LakehouseError> {
        if cfg.connect_timeout.is_zero() || cfg.io_timeout.is_zero() {
            return Err(LakehouseError::InvalidInput("HTTP timeouts must be non-zero".into()));
        }
        if cfg.max_response_bytes < 1024 {
            return Err(LakehouseError::InvalidInput("max_response_bytes must be >= 1024".into()));
        }
        let agent = build_ureq_agent(cfg.tls.as_ref(), cfg.connect_timeout, cfg.io_timeout, None)
            .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        Ok(Self {
            cfg, agent, allow_cross_origin_redirect_auth: false,
            redirect_host_allowlist: None, forbid_link_local_redirects: false,
        })
    }

    /// Explicitly allows cross-origin redirect credential forwarding (used strictly for
    /// StarRocks/Doris FE -> BE `307` stream loads; `https -> http` downgrades remain forbidden).
    pub fn with_cross_origin_redirect_auth(mut self, allow: bool) -> Self {
        self.allow_cross_origin_redirect_auth = allow; self
    }

    /// Restricts cross-origin redirect targets to an explicit allowlist of hostnames or `host:port` entries.
    pub fn with_redirect_host_allowlist(mut self, allowlist: Vec<String>) -> Self {
        let norm: Vec<String> = allowlist.into_iter().map(|s| normalize_allowlist_entry(&s)).filter(|s| !s.is_empty()).collect();
        self.redirect_host_allowlist = (!norm.is_empty()).then_some(norm);
        self
    }

    /// Rejects redirects targeting link-local / cloud metadata addresses (`169.254.0.0/16`, `fe80::/10`, etc.).
    pub fn with_forbid_link_local_redirects(mut self, forbid: bool) -> Self {
        self.forbid_link_local_redirects = forbid; self
    }

    pub fn config(&self) -> &HttpClientConfig { &self.cfg }

    pub fn send(
        &self, method: HttpMethod, url: &str, auth: &HttpAuth, headers: &[(&str, &str)], body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        for (k, v) in headers {
            if k.contains('\r') || k.contains('\n') || v.contains('\r') || v.contains('\n') {
                return Err(LakehouseError::InvalidInput("CR/LF forbidden in HTTP header".into()));
            }
        }
        let origin = parse_http_url(url)?;
        let (mut parsed, mut cur_method, mut cur_body) = (origin.clone(), method, body);
        for hop in 0..=self.cfg.max_redirects {
            let normalized_url = format!("{}://{}{}", parsed.scheme.as_str(), parsed.host_header, parsed.path_and_query);
            if let Some(ref tls) = self.cfg.tls {
                tls.validate_for_http_url("http", &normalized_url).map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
            }
            let resp = self.send_once(cur_method, &normalized_url, auth, headers, cur_body)?;
            let follow_preserve = matches!(resp.status, 307 | 308);
            let follow_get = matches!(resp.status, 301..=303) && matches!(cur_method, HttpMethod::Get | HttpMethod::Head);
            if follow_preserve || follow_get {
                if hop >= self.cfg.max_redirects {
                    return Err(LakehouseError::Transport(format!(
                        "exceeded max HTTP redirects ({}) on HTTP {}", self.cfg.max_redirects, resp.status
                    )));
                }
                let loc = resp.header("location").ok_or_else(|| {
                    LakehouseError::Transport(format!("HTTP {} missing Location header", resp.status))
                })?;
                let next_raw = resolve_redirect_url(&parsed, loc)?;
                parsed = validate_followup_url_policy(
                    &origin, &parsed, &next_raw, self.allow_cross_origin_redirect_auth,
                    self.redirect_host_allowlist.as_deref(), self.forbid_link_local_redirects, "HTTP redirect",
                )?;
                if follow_get && resp.status == 303 && cur_method != HttpMethod::Head {
                    cur_method = HttpMethod::Get; cur_body = b"";
                }
                continue;
            }
            return Ok(resp);
        }
        Err(LakehouseError::Transport("exceeded max HTTP redirects".into()))
    }

    fn send_once(
        &self, method: HttpMethod, url: &str, auth: &HttpAuth, headers: &[(&str, &str)], body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        let has_auth = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
        let auth_hdr = if has_auth { None } else { auth.to_header_value() };
        let resp = match method {
            HttpMethod::Get | HttpMethod::Head | HttpMethod::Delete => {
                let mut req = match method {
                    HttpMethod::Get => self.agent.get(url),
                    HttpMethod::Head => self.agent.head(url),
                    HttpMethod::Delete => self.agent.delete(url),
                    _ => unreachable!(),
                };
                if let Some(ref av) = auth_hdr { req = req.header("Authorization", av.as_str()); }
                for &(k, v) in headers { req = req.header(k, v); }
                req.call().map_err(|e| LakehouseError::Transport(e.to_string()))?
            }
            HttpMethod::Post | HttpMethod::Put => {
                let mut req = if method == HttpMethod::Post { self.agent.post(url) } else { self.agent.put(url) };
                if let Some(ref av) = auth_hdr { req = req.header("Authorization", av.as_str()); }
                for &(k, v) in headers { req = req.header(k, v); }
                req.send(body).map_err(|e| LakehouseError::Transport(e.to_string()))?
            }
        };
        read_ureq_response(resp, method == HttpMethod::Head, self.cfg.max_response_bytes)
    }
}

pub(crate) fn read_ureq_response(
    resp: ureq::http::Response<ureq::Body>, head_only: bool, max_response_bytes: usize,
) -> Result<HttpResponse, LakehouseError> {
    let status = resp.status().as_u16();
    let mut headers = BTreeMap::new();
    for (k, v) in resp.headers() {
        if let Ok(vs) = v.to_str() { headers.insert(k.as_str().to_ascii_lowercase(), vs.trim().to_string()); }
    }
    if let Some(cl) = headers.get("content-length").and_then(|s| s.parse::<usize>().ok()) {
        if cl > max_response_bytes {
            return Err(LakehouseError::Transport(format!("HTTP response Content-Length {cl}B exceeds {max_response_bytes}B cap")));
        }
    }
    if head_only {
        drop(resp.into_body());
        return Ok(HttpResponse { status, headers, body: Vec::new() });
    }
    let mut reader = resp.into_body().into_reader().take((max_response_bytes + 1) as u64);
    let mut body = Vec::new();
    reader.read_to_end(&mut body).map_err(|e| LakehouseError::Transport(format!("HTTP read body failed: {e}")))?;
    if body.len() > max_response_bytes {
        return Err(LakehouseError::Transport(format!("HTTP response body exceeds {max_response_bytes}B cap")));
    }
    Ok(HttpResponse { status, headers, body })
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::thread;

    use super::*;

    fn drain_http_request_and_reply(s: &mut TcpStream, resp: &[u8]) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let mut req = Vec::with_capacity(512);
        let mut chunk = [0u8; 512];
        let mut hdr_end = None;
        let mut content_len = 0usize;
        while req.len() < 64 * 1024 {
            match s.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    req.extend_from_slice(&chunk[..n]);
                    if let (None, Some(pos)) =
                        (hdr_end, req.windows(4).position(|w| w == b"\r\n\r\n"))
                    {
                        hdr_end = Some(pos + 4);
                        let hdr_text = String::from_utf8_lossy(&req[..pos]);
                        content_len = hdr_text
                            .lines()
                            .filter_map(|l| l.split_once(':'))
                            .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
                            .and_then(|(_, v)| v.trim().parse().ok())
                            .unwrap_or(0);
                    }
                    if hdr_end.is_some_and(|end| req.len() >= end + content_len) {
                        break;
                    }
                }
            }
        }
        let _ = s.write_all(resp);
        let _ = s.flush();
        let _ = s.shutdown(Shutdown::Write);
        let _ = s.set_read_timeout(Some(Duration::from_millis(50)));
        while matches!(s.read(&mut chunk), Ok(n) if n > 0) {}
    }

    #[test]
    fn http_auth_debug_redacts_secrets_and_parse_url_strips_userinfo_without_leak() {
        let ephem_pw = ["super", "secret", "pw"].join("_");
        let basic = HttpAuth::Basic { user: "alice".into(), password: ephem_pw.clone() };
        let dbg_b = format!("{basic:?}");
        assert!(dbg_b.contains("alice") && !dbg_b.contains(&ephem_pw) && dbg_b.contains("REDACTED"));

        let ephem_tok = ["jwt", "secret", "tok"].join("_");
        let bearer = HttpAuth::Bearer(ephem_tok.clone());
        let dbg_t = format!("{bearer:?}");
        assert!(!dbg_t.contains(&ephem_tok) && dbg_t.contains("REDACTED"));

        let ephem_uri_pw = ["my", "secret", "pass"].join("_");
        let ok_url = format!("https://alice:{ephem_uri_pw}@api.example.com/v1?x=1");
        let p = parse_http_url(&ok_url).expect("strip userinfo");
        assert_eq!(p.scheme, HttpScheme::Https);
        assert_eq!(p.host, "api.example.com");
        assert_eq!(p.port, 443);

        let bad_url = format!("https://alice:{ephem_uri_pw}@api.example.com:badport/v1");
        let err = parse_http_url(&bad_url).unwrap_err();
        assert!(!err.to_string().contains(&ephem_uri_pw), "password must never echo in parse errors: {err}");
    }

    #[test]
    fn redirect_blocks_https_downgrade_and_cross_origin_exfiltration() {
        let origin = parse_http_url("https://api.example.com/v1").unwrap();
        assert!(validate_followup_url(&origin, &origin, "http://api.example.com/v1", true, "test").is_err());
        assert!(validate_followup_url(&origin, &origin, "https://evil.example.com/v1", false, "test").is_err());
        assert!(validate_followup_url(&origin, &origin, "https://api.example.com:8443/v1", false, "test").is_err());
        assert!(validate_followup_url(&origin, &origin, "https://api.example.com/v2", false, "test").is_ok());

        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let target_addr = target.local_addr().unwrap();
        let src = TcpListener::bind("127.0.0.1:0").unwrap();
        let src_addr = src.local_addr().unwrap();
        let h_src = thread::spawn(move || {
            for _ in 0..2 {
                if let Ok((mut s, _)) = src.accept() {
                    let resp = format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{target_addr}/be\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    drain_http_request_and_reply(&mut s, resp.as_bytes());
                }
            }
        });
        let h_tgt = thread::spawn(move || {
            if let Ok((mut s, _)) = target.accept() {
                drain_http_request_and_reply(
                    &mut s,
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
            }
        });

        let cli = SyncHttpClient::new(HttpClientConfig::default()).unwrap();
        let err = cli.send(HttpMethod::Put, &format!("http://{src_addr}/fe"), &HttpAuth::Bearer("sec".into()), &[("X-API-Key", "k")], b"hi").unwrap_err();
        assert!(err.to_string().contains("cross-origin"), "expected cross-origin reject: {err}");

        let cli_opt = cli.with_cross_origin_redirect_auth(true);
        let ok = cli_opt.send(HttpMethod::Put, &format!("http://{src_addr}/fe"), &HttpAuth::Basic { user: "u".into(), password: "p".into() }, &[], b"hi").unwrap();
        assert_eq!(ok.status, 200);
        let _ = h_src.join();
        let _ = h_tgt.join();
    }

    #[test]
    fn resolve_redirect_url_handles_multibyte_utf8_at_scheme_boundary_without_panic() {
        let origin = parse_http_url("https://api.example.com/v1").unwrap();
        // Byte index 7 & 8 fall inside multi-byte UTF-8 characters (`€` = 3 bytes)
        assert_eq!(
            resolve_redirect_url(&origin, "123456€").unwrap(),
            "https://api.example.com/123456€"
        );
        assert_eq!(
            resolve_redirect_url(&origin, "1234567€").unwrap(),
            "https://api.example.com/1234567€"
        );
        assert_eq!(
            resolve_redirect_url(&origin, "€€€").unwrap(),
            "https://api.example.com/€€€"
        );
        assert_eq!(
            resolve_redirect_url(&origin, "HTTPS://api.example.com/v2").unwrap(),
            "HTTPS://api.example.com/v2"
        );
        assert_eq!(
            resolve_redirect_url(&origin, "HTTP://api.example.com/v2").unwrap(),
            "HTTP://api.example.com/v2"
        );
    }
}
