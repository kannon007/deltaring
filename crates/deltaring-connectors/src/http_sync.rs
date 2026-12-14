//! Shared Pooled Pure Safe-Rust Synchronous HTTP/HTTPS Client (`deltaring-connectors::http_sync`).
//!
//! Built atop [`deltaring_connector::build_ureq_agent`] (Keep-Alive connection pooling, native
//! `rustls` TLS with `ring` provider, zero `tokio`, zero automatic `gzip` decompression), with
//! strict bounded `max_response_bytes` enforcement and explicit `307`/`308` redirect forwarding
//! for StarRocks/Doris FE -> BE stream loads.

use std::collections::BTreeMap;
use std::io::Read;
use std::time::Duration;

use deltaring_connector::{build_ureq_agent, TlsConfigSpec};
use ureq::Agent;

use crate::auth_crypto::base64_encode;
use crate::error::LakehouseError;

pub const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HttpScheme {
    Http,
    Https,
}

impl HttpScheme {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    pub fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Head,
    Post,
    Put,
    Delete,
}

impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum HttpAuth {
    #[default]
    None,
    Basic { user: String, password: String },
    Bearer(String),
}

impl HttpAuth {
    pub fn to_header_value(&self) -> Option<String> {
        match self {
            Self::None => None,
            Self::Basic { user, password } => {
                let creds = format!("{user}:{password}");
                Some(format!("Basic {}", base64_encode(creds.as_bytes())))
            }
            Self::Bearer(tok) => Some(format!("Bearer {tok}")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpClientConfig {
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_response_bytes: usize,
    pub max_redirects: u8,
    pub tls: Option<TlsConfigSpec>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES,
            max_redirects: 4,
            tls: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(&name.to_ascii_lowercase()).map(String::as_str)
    }

    pub fn body_lossy(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedHttpUrl {
    pub scheme: HttpScheme,
    pub host: String,
    pub port: u16,
    pub host_header: String,
    pub path_and_query: String,
}

pub fn parse_http_url(raw: &str) -> Result<ParsedHttpUrl, LakehouseError> {
    let trimmed = raw.trim();
    if trimmed.contains('\r') || trimmed.contains('\n') {
        return Err(LakehouseError::InvalidInput("CR/LF forbidden in HTTP URL".into()));
    }
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (HttpScheme::Https, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (HttpScheme::Http, r)
    } else if trimmed.contains("://") {
        return Err(LakehouseError::InvalidInput(format!("unsupported URL scheme in '{raw}'")));
    } else {
        (HttpScheme::Http, trimmed)
    };
    if rest.is_empty() {
        return Err(LakehouseError::InvalidInput("empty HTTP URL".into()));
    }
    let (authority, path_part) = match rest.find(['/', '?']) {
        Some(idx) if rest.as_bytes()[idx] == b'/' => (&rest[..idx], rest[idx..].to_string()),
        Some(idx) => (&rest[..idx], format!("/{}", &rest[idx..])),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() {
        return Err(LakehouseError::InvalidInput(format!("invalid HTTP authority '{authority}'")));
    }
    let default_port = scheme.default_port();
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let (h, after) = stripped
            .split_once(']')
            .ok_or_else(|| LakehouseError::InvalidInput(format!("unclosed IPv6 host '{authority}'")))?;
        let p = match after.strip_prefix(':') {
            Some(ps) => ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput(format!("bad port '{ps}'")))?,
            None if after.is_empty() => default_port,
            None => return Err(LakehouseError::InvalidInput(format!("bad IPv6 authority '{authority}'"))),
        };
        (format!("[{h}]"), p)
    } else if let Some((h, ps)) = authority.rsplit_once(':') {
        let p = ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput(format!("bad port '{ps}'")))?;
        (h.to_string(), p)
    } else {
        (authority.to_string(), default_port)
    };
    if host.is_empty() {
        return Err(LakehouseError::InvalidInput(format!("missing host in URL '{raw}'")));
    }
    let host_header = if port == default_port { host.clone() } else { format!("{host}:{port}") };
    Ok(ParsedHttpUrl { scheme, host, port, host_header, path_and_query: path_part })
}

/// Percent-encodes a single RFC 3986 query value or URI component.
pub fn uri_encode_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Percent-encodes an object/URI path segment-by-segment while preserving `/` separators.
pub fn uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len() + 8);
    for (i, seg) in path.split('/').enumerate() {
        if i > 0 {
            out.push('/');
        }
        out.push_str(&uri_encode_component(seg));
    }
    out
}

#[derive(Clone, Debug)]
pub struct SyncHttpClient {
    cfg: HttpClientConfig,
    agent: Agent,
}

impl SyncHttpClient {
    pub fn new(cfg: HttpClientConfig) -> Result<Self, LakehouseError> {
        if cfg.connect_timeout.is_zero() || cfg.io_timeout.is_zero() {
            return Err(LakehouseError::InvalidInput("HTTP timeouts must be non-zero".into()));
        }
        if cfg.max_response_bytes < 1024 {
            return Err(LakehouseError::InvalidInput("max_response_bytes must be >= 1024".into()));
        }
        let agent = build_ureq_agent(
            cfg.tls.as_ref(),
            cfg.connect_timeout,
            cfg.io_timeout,
            None,
        )
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        Ok(Self { cfg, agent })
    }

    pub fn config(&self) -> &HttpClientConfig {
        &self.cfg
    }

    pub fn send(
        &self,
        method: HttpMethod,
        url: &str,
        auth: &HttpAuth,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        for (k, v) in headers {
            if k.contains('\r') || k.contains('\n') || v.contains('\r') || v.contains('\n') {
                return Err(LakehouseError::InvalidInput("CR/LF forbidden in HTTP header".into()));
            }
        }
        let mut cur_url = url.to_string();
        let mut cur_method = method;
        let mut cur_body = body;

        for hop in 0..=self.cfg.max_redirects {
            let parsed = parse_http_url(&cur_url)?;
            if let Some(ref tls) = self.cfg.tls {
                let canonical = format!(
                    "{}://{}{}",
                    parsed.scheme.as_str(),
                    parsed.host_header,
                    parsed.path_and_query
                );
                tls.validate_for_http_url("http", &canonical)
                    .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
            }
            let normalized_url = format!(
                "{}://{}{}",
                parsed.scheme.as_str(),
                parsed.host_header,
                parsed.path_and_query
            );
            let resp = self.send_once(cur_method, &normalized_url, auth, headers, cur_body)?;
            let follow_preserve = matches!(resp.status, 307 | 308);
            let follow_get = matches!(resp.status, 301..=303)
                && matches!(cur_method, HttpMethod::Get | HttpMethod::Head);
            if (follow_preserve || follow_get) && hop < self.cfg.max_redirects {
                let loc = resp.header("location").ok_or_else(|| {
                    LakehouseError::Transport(format!("HTTP {} missing Location header", resp.status))
                })?;
                cur_url = if loc.starts_with("http://") || loc.starts_with("https://") {
                    loc.to_string()
                } else if loc.starts_with('/') {
                    format!("{}://{}{}", parsed.scheme.as_str(), parsed.host_header, loc)
                } else {
                    format!("{}://{}/{}", parsed.scheme.as_str(), parsed.host_header, loc)
                };
                if follow_get && resp.status == 303 && cur_method != HttpMethod::Head {
                    cur_method = HttpMethod::Get;
                    cur_body = b"";
                }
                continue;
            }
            return Ok(resp);
        }
        Err(LakehouseError::Transport("exceeded max HTTP redirects".into()))
    }

    fn send_once(
        &self,
        method: HttpMethod,
        url: &str,
        auth: &HttpAuth,
        headers: &[(&str, &str)],
        body: &[u8],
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
                if let Some(ref av) = auth_hdr {
                    req = req.header("Authorization", av.as_str());
                }
                for &(k, v) in headers {
                    req = req.header(k, v);
                }
                req.call().map_err(|e| LakehouseError::Transport(e.to_string()))?
            }
            HttpMethod::Post | HttpMethod::Put => {
                let mut req = match method {
                    HttpMethod::Post => self.agent.post(url),
                    HttpMethod::Put => self.agent.put(url),
                    _ => unreachable!(),
                };
                if let Some(ref av) = auth_hdr {
                    req = req.header("Authorization", av.as_str());
                }
                for &(k, v) in headers {
                    req = req.header(k, v);
                }
                req.send(body).map_err(|e| LakehouseError::Transport(e.to_string()))?
            }
        };

        read_ureq_response(resp, method == HttpMethod::Head, self.cfg.max_response_bytes)
    }
}

pub(crate) fn read_ureq_response(
    resp: ureq::http::Response<ureq::Body>,
    head_only: bool,
    max_response_bytes: usize,
) -> Result<HttpResponse, LakehouseError> {
    let status = resp.status().as_u16();
    let mut headers = BTreeMap::new();
    for (k, v) in resp.headers() {
        if let Ok(vs) = v.to_str() {
            headers.insert(k.as_str().to_ascii_lowercase(), vs.trim().to_string());
        }
    }
    if let Some(cl) = headers.get("content-length").and_then(|s| s.parse::<usize>().ok()) {
        if cl > max_response_bytes {
            return Err(LakehouseError::Transport(format!(
                "HTTP response Content-Length {cl}B exceeds {max_response_bytes}B cap"
            )));
        }
    }
    if head_only {
        drop(resp.into_body());
        return Ok(HttpResponse { status, headers, body: Vec::new() });
    }
    let mut reader = resp.into_body().into_reader().take((max_response_bytes + 1) as u64);
    let mut body = Vec::new();
    reader
        .read_to_end(&mut body)
        .map_err(|e| LakehouseError::Transport(format!("HTTP read body failed: {e}")))?;
    if body.len() > max_response_bytes {
        return Err(LakehouseError::Transport(format!(
            "HTTP response body exceeds {max_response_bytes}B cap"
        )));
    }
    Ok(HttpResponse { status, headers, body })
}
