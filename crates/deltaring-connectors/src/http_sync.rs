//! Shared Pure Safe-Rust Synchronous HTTP/1.1 Client (`deltaring-connectors::http_sync`).
//!
//! Zero `tokio`, zero `reqwest`/`hyper`, zero TLS bloat; hardened with [`configure_sync_tcp`]
//! (`TCP_NODELAY`, non-zero timeouts, OS keepalive), bounded response caps, `Content-Length` /
//! `Transfer-Encoding: chunked` / `Connection: close` decoding, Basic/Bearer auth, and redirects.
//! Reused across StarRocks/Doris HA, S3 SigV4 (`s3_sync`), Iceberg REST, and ClickHouse.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use crate::auth_crypto::base64_encode;
use crate::error::LakehouseError;
use crate::http_sync_wire::read_http_response;
use crate::tcp_util::{
    configure_sync_tcp, DEFAULT_TCP_KEEPALIVE_IDLE, DEFAULT_TCP_KEEPALIVE_INTERVAL,
};

pub const DEFAULT_HTTP_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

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
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES,
            max_redirects: 4,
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
    pub host: String,
    pub port: u16,
    pub host_header: String,
    pub path_and_query: String,
}

pub fn parse_http_url(raw: &str) -> Result<ParsedHttpUrl, LakehouseError> {
    let trimmed = raw.trim();
    if trimmed.starts_with("https://") {
        return Err(LakehouseError::InvalidInput(
            "https:// is unsupported in zero-TLS edge HTTP/1.1 builds (terminate TLS via local sidecar/proxy)".into(),
        ));
    }
    let rest = trimmed
        .strip_prefix("http://")
        .unwrap_or(trimmed);
    if rest.is_empty() {
        return Err(LakehouseError::InvalidInput("empty HTTP URL".into()));
    }
    let (authority, path_part) = match rest.find(['/', '?']) {
        Some(idx) if rest.as_bytes()[idx] == b'/' => (&rest[..idx], rest[idx..].to_string()),
        Some(idx) => (&rest[..idx], format!("/{}", &rest[idx..])),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() || authority.contains('\r') || authority.contains('\n') {
        return Err(LakehouseError::InvalidInput(format!("invalid HTTP authority '{authority}'")));
    }
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let (h, after) = stripped
            .split_once(']')
            .ok_or_else(|| LakehouseError::InvalidInput(format!("unclosed IPv6 host '{authority}'")))?;
        let p = match after.strip_prefix(':') {
            Some(ps) => ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput(format!("bad port '{ps}'")))?,
            None => 80,
        };
        (format!("[{h}]"), p)
    } else if let Some((h, ps)) = authority.rsplit_once(':') {
        let p = ps.parse::<u16>().map_err(|_| LakehouseError::InvalidInput(format!("bad port '{ps}'")))?;
        (h.to_string(), p)
    } else {
        (authority.to_string(), 80)
    };
    if host.is_empty() {
        return Err(LakehouseError::InvalidInput(format!("missing host in URL '{raw}'")));
    }
    let host_header = if port == 80 { host.clone() } else { format!("{host}:{port}") };
    Ok(ParsedHttpUrl { host, port, host_header, path_and_query: path_part })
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
}

impl SyncHttpClient {
    pub fn new(cfg: HttpClientConfig) -> Result<Self, LakehouseError> {
        if cfg.connect_timeout.is_zero() || cfg.io_timeout.is_zero() {
            return Err(LakehouseError::InvalidInput("HTTP timeouts must be non-zero".into()));
        }
        if cfg.max_response_bytes < 1024 {
            return Err(LakehouseError::InvalidInput("max_response_bytes must be >= 1024".into()));
        }
        Ok(Self { cfg })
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
        let mut cur_url = url.to_string();
        let mut cur_method = method;
        let mut cur_body = body;

        for hop in 0..=self.cfg.max_redirects {
            let parsed = parse_http_url(&cur_url)?;
            let resp = self.send_once(cur_method, &parsed, auth, headers, cur_body)?;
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
                    format!("http://{}:{}{}", parsed.host, parsed.port, loc)
                } else {
                    format!("http://{}:{}/{}", parsed.host, parsed.port, loc)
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
        url: &ParsedHttpUrl,
        auth: &HttpAuth,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, LakehouseError> {
        if url.path_and_query.contains('\r') || url.path_and_query.contains('\n') {
            return Err(LakehouseError::InvalidInput("CR/LF forbidden in HTTP path".into()));
        }
        let target_addr = format!("{}:{}", url.host, url.port);
        let addr = target_addr
            .to_socket_addrs()
            .map_err(|e| LakehouseError::Transport(format!("resolve '{target_addr}' failed: {e}")))?
            .next()
            .ok_or_else(|| LakehouseError::Transport(format!("no socket address for '{target_addr}'")))?;
        let mut stream = TcpStream::connect_timeout(&addr, self.cfg.connect_timeout)
            .map_err(|e| LakehouseError::Transport(format!("connect {addr}: {e}")))?;
        configure_sync_tcp(
            &stream,
            self.cfg.io_timeout,
            DEFAULT_TCP_KEEPALIVE_IDLE,
            DEFAULT_TCP_KEEPALIVE_INTERVAL,
        )
        .map_err(|e| LakehouseError::Transport(format!("configure TCP {addr}: {e}")))?;

        let has_host = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("host"));
        let has_auth = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
        let has_cl = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("content-length"));
        let has_conn = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("connection"));

        let mut head = String::with_capacity(256 + headers.len() * 48);
        head.push_str(method.as_str());
        head.push(' ');
        head.push_str(&url.path_and_query);
        head.push_str(" HTTP/1.1\r\n");
        if !has_host {
            head.push_str("Host: ");
            head.push_str(&url.host_header);
            head.push_str("\r\n");
        }
        if !has_auth {
            if let Some(av) = auth.to_header_value() {
                head.push_str("Authorization: ");
                head.push_str(&av);
                head.push_str("\r\n");
            }
        }
        if !has_cl && (!body.is_empty() || matches!(method, HttpMethod::Put | HttpMethod::Post)) {
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        if !has_conn {
            head.push_str("Connection: close\r\n");
        }
        for (k, v) in headers {
            if k.contains('\r') || k.contains('\n') || v.contains('\r') || v.contains('\n') {
                return Err(LakehouseError::InvalidInput("CR/LF forbidden in HTTP header".into()));
            }
            head.push_str(k);
            head.push_str(": ");
            head.push_str(v);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");

        stream.write_all(head.as_bytes()).map_err(|e| LakehouseError::Transport(e.to_string()))?;
        if !body.is_empty() {
            stream.write_all(body).map_err(|e| LakehouseError::Transport(e.to_string()))?;
        }
        stream.flush().map_err(|e| LakehouseError::Transport(e.to_string()))?;
        read_http_response(&mut stream, method == HttpMethod::Head, self.cfg.max_response_bytes)
    }
}
