//! Pure Safe-Rust Synchronous Core NATS Text Wire Transport (`nats::wire`).
//!
//! Built atop [`connect_sync_tcp`], [`SyncTransport`], and `BufReader<SyncTransport>` (attached
//! strictly post-STARTTLS upgrade) with zero `tokio` and zero extra crates.

#![forbid(unsafe_code)]

use std::fmt;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::time::{Duration, Instant};

use deltaring_connector::{
    ConnectorError, NatsAuthMode, NatsSinkConfig, NatsSourceConfig, RedactedString, TlsConfigSpec,
    TlsModeSpec,
};
use serde::{Deserialize, Serialize};

use crate::tcp_util::{connect_sync_tcp, split_host_port};
use crate::tls_transport::{SyncTransport, DEFAULT_READ_BUF_BYTES};

const DEFAULT_NATS_PORT: u16 = 4222;
const MAX_CONTROL_LINE_BYTES: usize = 64 * 1024;
const MAX_FRAME_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
const INITIAL_BODY_CAP: usize = 64 * 1024;

#[derive(Clone)]
pub struct NatsConnectOptions {
    pub servers: Vec<String>, pub auth_mode: NatsAuthMode, pub user: Option<String>,
    pub password: Option<String>, pub token: Option<String>,
    pub connect_timeout: Duration, pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>, pub client_name: String,
}

impl fmt::Debug for NatsConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsConnectOptions")
            .field("servers", &self.servers).field("auth_mode", &self.auth_mode)
            .field("user", &self.user).field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("connect_timeout", &self.connect_timeout).field("io_timeout", &self.io_timeout)
            .field("tls", &self.tls.is_some()).field("client_name", &self.client_name).finish()
    }
}

impl NatsConnectOptions {
    #[allow(clippy::too_many_arguments)]
    fn build(
        servers: &[String], auth_mode: NatsAuthMode, user: &Option<String>,
        password: &Option<RedactedString>, token: &Option<RedactedString>,
        conn_ms: u64, io_ms: u64, tls: &Option<TlsConfigSpec>, client_name: String,
    ) -> Self {
        Self {
            servers: servers.to_vec(), auth_mode, user: user.clone(),
            password: password.as_ref().map(|p| p.as_str().to_string()),
            token: token.as_ref().map(|t| t.as_str().to_string()),
            connect_timeout: Duration::from_millis(conn_ms.max(1)),
            io_timeout: Duration::from_millis(io_ms.max(1)), tls: tls.clone(), client_name,
        }
    }
    pub fn from_source(c: &NatsSourceConfig) -> Self {
        Self::build(&c.servers, c.auth_mode, &c.user, &c.password, &c.token, c.connect_timeout_ms, c.io_timeout_ms, &c.tls, format!("deltaring-src-{}", c.durable_consumer))
    }
    pub fn from_sink(c: &NatsSinkConfig) -> Self {
        Self::build(&c.servers, c.auth_mode, &c.user, &c.password, &c.token, c.connect_timeout_ms, c.io_timeout_ms, &c.tls, format!("deltaring-sink-{}", c.subject))
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct NatsServerInfo {
    #[serde(default)] pub server_id: String, #[serde(default)] pub server_name: String,
    #[serde(default)] pub version: String, #[serde(default)] pub proto: i32,
    #[serde(default)] pub max_payload: usize, #[serde(default)] pub headers: bool,
    #[serde(default)] pub jetstream: bool, #[serde(default)] pub tls_required: bool,
    #[serde(default)] pub tls_available: bool, #[serde(default)] pub auth_required: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NatsMessage {
    pub subject: String, pub sid: u64, pub reply_to: Option<String>,
    pub status: Option<u16>, pub status_description: Option<String>,
    pub headers: Vec<(String, String)>, pub payload: Vec<u8>,
}

#[derive(Debug)]
pub enum NatsFrame { Info(NatsServerInfo), Ping, Pong, Ok, Err(String), Msg(NatsMessage) }

#[derive(Serialize)]
struct ConnectPayload<'a> {
    verbose: bool, pedantic: bool, tls_required: bool, headers: bool, no_responders: bool,
    lang: &'static str, version: &'static str, name: &'a str, protocol: u8, echo: bool,
    #[serde(skip_serializing_if = "Option::is_none")] user: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")] pass: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")] auth_token: Option<&'a str>,
}

/// Parses `"host:port"`, `"nats://host:port"`, or `"tls://host:port"` into `(host, port, force_tls)`.
pub fn parse_nats_server_addr(raw: &str) -> Result<(String, u16, bool), ConnectorError> {
    let trimmed = raw.trim().trim_end_matches('/');
    let (rest, force_tls) = if let Some(s) = trimmed.strip_prefix("tls://") { (s, true) }
        else if let Some(s) = trimmed.strip_prefix("nats://") { (s, false) }
        else { (trimmed, false) };
    let (host, port) = split_host_port(rest, DEFAULT_NATS_PORT)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid NATS server '{raw}': {e}")))?;
    Ok((host, port, force_tls))
}

fn validate_tok(field: &str, val: &str) -> Result<(), ConnectorError> {
    if val.is_empty() || val.bytes().any(|b| b <= b' ' || b == b'\r' || b == b'\n') {
        return Err(ConnectorError::InvalidInput(format!("invalid NATS {field} '{val}'")));
    }
    Ok(())
}
pub fn append_sub_unsub(buf: &mut Vec<u8>, subject: &str, sid: u64, auto_unsub: Option<u64>) -> Result<(), ConnectorError> {
    validate_tok("subject", subject)?;
    let _ = write!(buf, "SUB {subject} {sid}\r\n");
    if let Some(max) = auto_unsub { let _ = write!(buf, "UNSUB {sid} {max}\r\n"); }
    Ok(())
}
pub fn append_pub_frame(buf: &mut Vec<u8>, subject: &str, reply_to: Option<&str>, payload: &[u8]) -> Result<(), ConnectorError> {
    validate_tok("subject", subject)?;
    if let Some(r) = reply_to { validate_tok("reply_to", r)?; let _ = write!(buf, "PUB {subject} {r} {}\r\n", payload.len()); }
    else { let _ = write!(buf, "PUB {subject} {}\r\n", payload.len()); }
    buf.extend_from_slice(payload); buf.extend_from_slice(b"\r\n"); Ok(())
}

/// Appends a pipelined `HPUB` frame with NATS/1.0 headers directly into reusable `buf`.
pub fn append_hpub_frame(
    buf: &mut Vec<u8>, subject: &str, reply_to: Option<&str>, headers: &[(&str, &str)], payload: &[u8],
) -> Result<(), ConnectorError> {
    validate_tok("subject", subject)?;
    let mut hdr_len = 12usize; // "NATS/1.0\r\n" + "\r\n"
    for &(k, v) in headers {
        if k.is_empty() || k.bytes().any(|b| matches!(b, b'\r' | b'\n' | b':')) || v.bytes().any(|b| matches!(b, b'\r' | b'\n')) {
            return Err(ConnectorError::InvalidInput(format!("invalid NATS header '{k}'")));
        }
        hdr_len = hdr_len.saturating_add(k.len() + 2 + v.len() + 2);
    }
    let total_len = hdr_len.saturating_add(payload.len());
    if let Some(r) = reply_to { validate_tok("reply_to", r)?; let _ = write!(buf, "HPUB {subject} {r} {hdr_len} {total_len}\r\n"); }
    else { let _ = write!(buf, "HPUB {subject} {hdr_len} {total_len}\r\n"); }
    buf.extend_from_slice(b"NATS/1.0\r\n");
    for &(k, v) in headers { buf.extend_from_slice(k.as_bytes()); buf.extend_from_slice(b": "); buf.extend_from_slice(v.as_bytes()); buf.extend_from_slice(b"\r\n"); }
    buf.extend_from_slice(b"\r\n"); buf.extend_from_slice(payload); buf.extend_from_slice(b"\r\n");
    Ok(())
}

pub struct NatsWireConn {
    io: BufReader<SyncTransport>, server_info: NatsServerInfo, io_timeout: Duration, line_buf: Vec<u8>,
}

impl NatsWireConn {
    pub fn connect(opts: &NatsConnectOptions) -> Result<Self, ConnectorError> {
        if opts.servers.is_empty() { return Err(ConnectorError::InvalidInput("NATS servers list is empty".into())); }
        let mut last_err = None;
        for raw_srv in &opts.servers {
            match Self::connect_single(raw_srv, opts) {
                Ok(conn) => return Ok(conn),
                Err(e @ (ConnectorError::InvalidInput(_) | ConnectorError::PreflightRejected(_))) => return Err(e),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("failed to connect to NATS".into())))
    }

    fn connect_single(raw_srv: &str, opts: &NatsConnectOptions) -> Result<Self, ConnectorError> {
        let (host, port, force_tls) = parse_nats_server_addr(raw_srv)?;
        let mut tcp = connect_sync_tcp(&host, port, opts.connect_timeout, opts.io_timeout)
            .map_err(|e| ConnectorError::Transport(format!("NATS TCP connect {host}:{port}: {e}")))?;
        let mut info_line = Vec::with_capacity(512);
        read_info_line_unbuffered(&mut tcp, &mut info_line)?;
        let info = parse_info_line(&info_line)?;
        let tls_spec = resolve_tls_spec(opts.tls.as_ref(), &info, force_tls)?;
        let use_tls = tls_spec.is_some();
        let transport = match tls_spec {
            Some(ref spec) => SyncTransport::plain(tcp).upgrade_tls(&host, spec)
                .map_err(|e| ConnectorError::Transport(format!("NATS STARTTLS {host}:{port}: {e}")))?,
            None => SyncTransport::plain(tcp),
        };
        let mut conn = Self { io: BufReader::with_capacity(DEFAULT_READ_BUF_BYTES, transport), server_info: info, io_timeout: opts.io_timeout, line_buf: Vec::with_capacity(512) };
        conn.send_connect_and_handshake(opts, use_tls)?;
        Ok(conn)
    }
    fn send_connect_and_handshake(&mut self, opts: &NatsConnectOptions, use_tls: bool) -> Result<(), ConnectorError> {
        fn req_opt<'a>(v: &'a Option<String>, msg: &str) -> Result<&'a str, ConnectorError> {
            v.as_deref().filter(|s| !s.is_empty()).ok_or_else(|| ConnectorError::InvalidInput(msg.into()))
        }
        let (user, pass, auth_token) = match opts.auth_mode {
            NatsAuthMode::None => (None, None, None),
            NatsAuthMode::UserPass => (Some(req_opt(&opts.user, "NATS user_pass requires user")?), Some(req_opt(&opts.password, "NATS user_pass requires password")?), None),
            NatsAuthMode::Token => (None, None, Some(req_opt(&opts.token, "NATS token auth requires token")?)),
        };
        let payload = ConnectPayload {
            verbose: false, pedantic: false, tls_required: use_tls, headers: true, no_responders: true,
            lang: "rust", version: "0.4.0", name: &opts.client_name, protocol: 1, echo: true, user, pass, auth_token,
        };
        let json = serde_json::to_string(&payload).map_err(|e| ConnectorError::Protocol(format!("serialize CONNECT: {e}")))?;
        let mut wire = Vec::with_capacity(json.len() + 18);
        wire.extend_from_slice(b"CONNECT "); wire.extend_from_slice(json.as_bytes()); wire.extend_from_slice(b"\r\nPING\r\n");
        self.write_raw_and_flush(&wire)?; self.wait_for_pong()
    }

    pub fn server_info(&self) -> &NatsServerInfo { &self.server_info }
    pub fn is_tls(&self) -> bool { self.io.get_ref().is_tls() }
    pub fn io_timeout(&self) -> Duration { self.io_timeout }

    pub fn write_raw_and_flush(&mut self, data: &[u8]) -> Result<(), ConnectorError> {
        self.io.get_mut().write_all(data).and_then(|()| self.io.get_mut().flush())
            .map_err(|e| ConnectorError::Transport(format!("NATS write failed: {e}")))
    }
    pub fn ping(&mut self) -> Result<(), ConnectorError> { self.write_raw_and_flush(b"PING\r\n")?; self.wait_for_pong() }
    pub fn sub(&mut self, subject: &str, sid: u64, auto_unsub: Option<u64>) -> Result<(), ConnectorError> {
        let mut buf = Vec::with_capacity(subject.len() + 48);
        append_sub_unsub(&mut buf, subject, sid, auto_unsub)?; self.write_raw_and_flush(&buf)
    }
    pub fn unsub(&mut self, sid: u64, max_msgs: Option<u64>) -> Result<(), ConnectorError> {
        let cmd = match max_msgs { Some(m) => format!("UNSUB {sid} {m}\r\n"), None => format!("UNSUB {sid}\r\n") };
        self.write_raw_and_flush(cmd.as_bytes())
    }
    pub fn pub_msg(&mut self, subject: &str, reply_to: Option<&str>, payload: &[u8]) -> Result<(), ConnectorError> {
        let mut buf = Vec::with_capacity(subject.len() + payload.len() + 64);
        append_pub_frame(&mut buf, subject, reply_to, payload)?; self.write_raw_and_flush(&buf)
    }
    pub fn hpub(&mut self, subject: &str, reply_to: Option<&str>, headers: &[(&str, &str)], payload: &[u8]) -> Result<(), ConnectorError> {
        let mut buf = Vec::with_capacity(subject.len() + payload.len() + 128);
        append_hpub_frame(&mut buf, subject, reply_to, headers, payload)?; self.write_raw_and_flush(&buf)
    }

    fn wait_for_pong(&mut self) -> Result<(), ConnectorError> {
        let deadline = Instant::now() + self.io_timeout;
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() { return Err(ConnectorError::Transport("NATS timed out waiting for PONG".into())); }
            match self.read_frame(Some(rem))? {
                Some(NatsFrame::Pong) => return Ok(()),
                Some(NatsFrame::Ping) => self.write_raw_and_flush(b"PONG\r\n")?,
                Some(NatsFrame::Info(info)) => self.server_info = info,
                Some(NatsFrame::Ok | NatsFrame::Msg(_)) => {}
                Some(NatsFrame::Err(e)) => return Err(ConnectorError::Protocol(format!("NATS server error: {e}"))),
                None => return Err(ConnectorError::Transport("NATS timed out waiting for PONG".into())),
            }
        }
    }

    pub fn next_msg_for_sid(&mut self, expected_sid: u64, idle_timeout: Option<Duration>) -> Result<Option<NatsMessage>, ConnectorError> {
        let deadline = idle_timeout.map(|d| Instant::now() + d);
        loop {
            let rem = match deadline {
                Some(dl) => { let left = dl.saturating_duration_since(Instant::now()); if left.is_zero() { return Ok(None); } Some(left) }
                None => None,
            };
            match self.read_frame(rem)? {
                None => return Ok(None),
                Some(NatsFrame::Ping) => self.write_raw_and_flush(b"PONG\r\n")?,
                Some(NatsFrame::Info(info)) => self.server_info = info,
                Some(NatsFrame::Pong | NatsFrame::Ok) => {}
                Some(NatsFrame::Err(e)) => return Err(ConnectorError::Protocol(format!("NATS server error: {e}"))),
                Some(NatsFrame::Msg(m)) if m.sid == expected_sid => return Ok(Some(m)),
                Some(NatsFrame::Msg(_)) => {}
            }
        }
    }

    pub fn read_frame(&mut self, idle_timeout: Option<Duration>) -> Result<Option<NatsFrame>, ConnectorError> {
        let custom_to = idle_timeout.is_some();
        if let Some(d) = idle_timeout { let _ = self.io.get_ref().set_read_timeout(Some(d.max(Duration::from_millis(1)))); }
        let got_line = read_line_crlf(&mut self.io, &mut self.line_buf, custom_to);
        if custom_to { let _ = self.io.get_ref().set_read_timeout(Some(self.io_timeout)); }
        if !got_line? { return Ok(None); }
        let line = std::str::from_utf8(&self.line_buf).map_err(|_| ConnectorError::Protocol("non-UTF8 NATS line".into()))?.trim_end();
        if line.eq_ignore_ascii_case("PING") { return Ok(Some(NatsFrame::Ping)); }
        if line.eq_ignore_ascii_case("PONG") { return Ok(Some(NatsFrame::Pong)); }
        if line.eq_ignore_ascii_case("+OK") { return Ok(Some(NatsFrame::Ok)); }
        if let Some(r) = strip_ci(line, "-ERR") { return Ok(Some(NatsFrame::Err(r.trim().trim_matches('\'').into()))); }
        if let Some(r) = strip_ci(line, "INFO") {
            let info = serde_json::from_str(r.trim()).map_err(|e| ConnectorError::Protocol(format!("invalid INFO: {e}")))?;
            return Ok(Some(NatsFrame::Info(info)));
        }
        if let Some(r) = strip_ci(line, "MSG ") { return Ok(Some(NatsFrame::Msg(self.read_msg_body(r.into(), false)?))); }
        if let Some(r) = strip_ci(line, "HMSG ") { return Ok(Some(NatsFrame::Msg(self.read_msg_body(r.into(), true)?))); }
        Err(ConnectorError::Protocol(format!("unexpected NATS frame '{line}'")))
    }

    fn read_msg_body(&mut self, args: String, has_headers: bool) -> Result<NatsMessage, ConnectorError> {
        let p: Vec<&str> = args.split_whitespace().collect();
        let (subj, sid_s, reply_to, hl, tl) = match (has_headers, p.as_slice()) {
            (true, [s, id, h, t]) => (*s, *id, None, parse_usize(h)?, parse_usize(t)?),
            (true, [s, id, rep, h, t]) => (*s, *id, Some((*rep).to_string()), parse_usize(h)?, parse_usize(t)?),
            (false, [s, id, t]) => (*s, *id, None, 0, parse_usize(t)?),
            (false, [s, id, rep, t]) => (*s, *id, Some((*rep).to_string()), 0, parse_usize(t)?),
            _ => return Err(ConnectorError::Protocol(format!("malformed NATS MSG/HMSG: '{args}'"))),
        };
        if hl > tl || tl > MAX_FRAME_PAYLOAD_BYTES {
            return Err(ConnectorError::Protocol(format!("invalid NATS frame length hdr={hl} total={tl}")));
        }
        let sid = sid_s.parse::<u64>().map_err(|_| ConnectorError::Protocol(format!("invalid sid '{sid_s}'")))?;
        let raw_hdr = if hl > 0 { read_exact_streaming(&mut self.io, hl, "hdr")? } else { Vec::new() };
        let payload = if tl > hl { read_exact_streaming(&mut self.io, tl - hl, "body")? } else { Vec::new() };
        let mut crlf = [0u8; 2];
        self.io.read_exact(&mut crlf).map_err(|e| ConnectorError::Transport(format!("read NATS CRLF: {e}")))?;
        if crlf != *b"\r\n" { return Err(ConnectorError::Protocol("missing CRLF after NATS payload".into())); }
        let (status, status_description, headers) = if has_headers && hl > 0 { parse_nats_headers(&raw_hdr)? } else { (None, None, Vec::new()) };
        Ok(NatsMessage { subject: subj.to_string(), sid, reply_to, status, status_description, headers, payload })
    }
}

fn resolve_tls_spec(cfg: Option<&TlsConfigSpec>, info: &NatsServerInfo, force: bool) -> Result<Option<TlsConfigSpec>, ConnectorError> {
    match cfg {
        Some(spec) => match spec.mode.normalized() {
            TlsModeSpec::Disable if info.tls_required || force => Err(ConnectorError::PreflightRejected("NATS requires TLS (tls_required=true) but tls.mode=disable".into())),
            TlsModeSpec::Disable => Ok(None),
            TlsModeSpec::Prefer => Ok((info.tls_required || info.tls_available || force).then(|| spec.clone())),
            _ => Ok(Some(spec.clone())),
        },
        None => Ok((info.tls_required || force).then(|| TlsConfigSpec { mode: TlsModeSpec::VerifyFull, ..Default::default() })),
    }
}

fn parse_info_line(raw: &[u8]) -> Result<NatsServerInfo, ConnectorError> {
    let line = std::str::from_utf8(raw).map_err(|_| ConnectorError::Protocol("non-UTF8 NATS INFO".into()))?;
    let rest = strip_ci(line.trim(), "INFO").ok_or_else(|| ConnectorError::Protocol(format!("expected INFO, got '{line}'")))?;
    serde_json::from_str(rest.trim()).map_err(|e| ConnectorError::Protocol(format!("invalid NATS INFO JSON: {e}")))
}

type ParsedNatsHeaders = (Option<u16>, Option<String>, Vec<(String, String)>);

fn parse_nats_headers(raw: &[u8]) -> Result<ParsedNatsHeaders, ConnectorError> {
    let text = std::str::from_utf8(raw).map_err(|_| ConnectorError::Protocol("non-UTF8 NATS headers".into()))?;
    let mut lines = text.split("\r\n");
    let first = lines.next().unwrap_or("");
    let rest = first.strip_prefix("NATS/1.0").ok_or_else(|| ConnectorError::Protocol(format!("bad NATS header '{first}'")))?.trim();
    let (mut status, mut desc, mut headers) = (None, None, Vec::new());
    if !rest.is_empty() {
        let mut sp = rest.splitn(2, char::is_whitespace);
        status = sp.next().and_then(|s| s.parse::<u16>().ok());
        desc = sp.next().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    }
    for line in lines.filter(|l| !l.is_empty()) {
        if let Some((k, v)) = line.split_once(':') {
            let (kt, vt) = (k.trim(), v.trim());
            if status.is_none() && kt.eq_ignore_ascii_case("Status") { status = vt.parse::<u16>().ok(); }
            else if desc.is_none() && kt.eq_ignore_ascii_case("Description") { desc = Some(vt.to_string()); }
            headers.push((kt.to_string(), vt.to_string()));
        }
    }
    Ok((status, desc, headers))
}
fn read_info_line_unbuffered<R: Read>(r: &mut R, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    // Strictly pre-STARTTLS so handshake bytes are never over-read by a BufReader.
    out.clear();
    let mut b = [0u8; 1];
    loop {
        match r.read(&mut b) {
            Ok(0) => return Err(ConnectorError::Transport("NATS server closed connection (EOF)".into())),
            Ok(_) if out.len() >= MAX_CONTROL_LINE_BYTES => return Err(ConnectorError::Protocol("NATS line > 64 KiB".into())),
            Ok(_) => { out.push(b[0]); if out.ends_with(b"\r\n") { out.truncate(out.len() - 2); return Ok(()); } }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(ConnectorError::Transport(format!("NATS read failed: {e}"))),
        }
    }
}
fn read_line_crlf<R: BufRead>(r: &mut R, out: &mut Vec<u8>, allow_idle_timeout: bool) -> Result<bool, ConnectorError> {
    out.clear();
    loop {
        let rem = (MAX_CONTROL_LINE_BYTES + 1).saturating_sub(out.len()) as u64;
        match r.by_ref().take(rem).read_until(b'\n', out) {
            Ok(0) => return Err(ConnectorError::Transport("NATS server closed connection (EOF)".into())),
            Ok(_) if out.len() > MAX_CONTROL_LINE_BYTES => return Err(ConnectorError::Protocol("NATS line > 64 KiB".into())),
            Ok(_) if out.ends_with(b"\r\n") => { out.truncate(out.len() - 2); return Ok(true); }
            Ok(_) if out.ends_with(b"\n") => continue,
            Ok(_) => return Err(ConnectorError::Transport("NATS server closed connection (EOF)".into())),
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) if allow_idle_timeout && out.is_empty() && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => return Ok(false),
            Err(e) => return Err(ConnectorError::Transport(format!("NATS read failed: {e}"))),
        }
    }
}

fn read_exact_streaming<R: Read>(r: &mut R, len: usize, label: &str) -> Result<Vec<u8>, ConnectorError> {
    let (mut out, mut rem, mut chunk) = (Vec::with_capacity(len.min(INITIAL_BODY_CAP)), len, [0u8; 8192]);
    while rem > 0 {
        let want = rem.min(chunk.len());
        match r.read(&mut chunk[..want]) {
            Ok(0) => return Err(ConnectorError::Transport(format!("read NATS {label}: unexpected EOF"))),
            Ok(n) => { out.extend_from_slice(&chunk[..n]); rem -= n; }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(ConnectorError::Transport(format!("read NATS {label}: {e}"))),
        }
    }
    Ok(out)
}

#[inline] fn strip_ci<'a>(s: &'a str, p: &str) -> Option<&'a str> { s.get(..p.len()).filter(|h| h.eq_ignore_ascii_case(p)).map(|_| &s[p.len()..]) }
#[inline] fn parse_usize(s: &str) -> Result<usize, ConnectorError> { s.parse().map_err(|_| ConnectorError::Protocol(format!("invalid NATS length '{s}'"))) }
