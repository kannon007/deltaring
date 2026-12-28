//! Shared Pure Safe-Rust PostgreSQL v3 Transport (`SSLRequest` TLS upgrade) & Startup
//! Authentication (`postgres::auth`).
//!
//! Implements `SSLRequest` (`0x04D2162F`) -> `rustls` upgrade + post-TLS 64 KiB `BufReader`
//! and `AuthenticationOk (0)`, `Cleartext (3)`, `MD5 (5)`, and `SASL / SCRAM-SHA-256 (10/11/12)`
//! shared by both [`crate::postgres::PgQueryClient`] and [`crate::postgres::PgReplicationClient`].

use std::io::{Read, Write};

use deltaring_connector::TlsModeSpec;

use crate::auth_crypto::{hex_lower, md5_digest};
use crate::pg_wal::client::PgReplicationClientConfig;
use crate::pg_wal::cloud_compat::PgServerCapabilities;
use crate::pg_wal::wire::PgWalError;
use crate::scram::ScramSha256Client;
use crate::tcp_util::connect_sync_tcp;
use crate::tls_transport::{BufferedTransport, SyncTransport};

const PG_PROTOCOL_V3: i32 = 196_608;
const MAX_AUTH_FRAME_BYTES: usize = 64 * 1024 * 1024;
const PG_SSL_REQUEST_CODE: i32 = 80_877_103; // 0x04D2_162F

/// Result of the PostgreSQL v3 startup handshake (`ReadyForQuery` + detected capabilities).
#[derive(Clone, Debug)]
pub(crate) struct PgStartupOutcome {
    pub tx_status: u8,
    pub capabilities: PgServerCapabilities,
}

/// Encodes a PostgreSQL v3 `StartupMessage` packet from `base_params` plus optional `"options"`
/// (e.g. Neon `endpoint=<ep-id>`), rejecting embedded NUL bytes.
pub(crate) fn build_pg_startup_packet(
    base_params: &[(&str, &str)],
    startup_options: Option<&str>,
) -> Result<Vec<u8>, PgWalError> {
    let mut body = Vec::with_capacity(192);
    body.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
    for &(k, v) in base_params {
        if k.as_bytes().contains(&0) || v.as_bytes().contains(&0) {
            return Err(PgWalError::Protocol(format!("PostgreSQL startup parameter '{k}' contains NUL byte")));
        }
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    if let Some(raw_opts) = startup_options {
        if raw_opts.as_bytes().contains(&0) {
            return Err(PgWalError::Protocol("PostgreSQL startup_options must not contain NUL bytes".into()));
        }
        let trimmed = raw_opts.trim();
        if !trimmed.is_empty() {
            body.extend_from_slice(b"options\0");
            body.extend_from_slice(trimmed.as_bytes());
            body.push(0);
        }
    }
    body.push(0);
    let total_len = i32::try_from(body.len() + 4)
        .map_err(|_| PgWalError::Protocol("startup packet too large".into()))?;
    let mut packet = Vec::with_capacity(total_len as usize);
    packet.extend_from_slice(&total_len.to_be_bytes());
    packet.extend_from_slice(&body);
    Ok(packet)
}

/// Connects TCP, performs optional `SSLRequest` -> `rustls` TLS upgrade strictly BEFORE attaching
/// the 64 KiB [`BufferedTransport`], and returns the ready buffered transport.
pub(crate) fn connect_pg_transport(cfg: &PgReplicationClientConfig) -> Result<BufferedTransport, PgWalError> {
    if let Some(ref tls) = cfg.tls {
        tls.validate_for_tcp("postgres", true)
            .map_err(|e| PgWalError::Protocol(e.to_string()))?;
    }
    let mut raw = connect_sync_tcp(&cfg.host, cfg.port, cfg.connect_timeout, cfg.io_timeout)
        .map_err(|e| PgWalError::Protocol(format!("TCP connect to {}:{} failed: {e}", cfg.host, cfg.port)))?;

    let transport = match cfg.tls.as_ref() {
        Some(tls) if tls.mode.is_enabled() => {
            let mut req = [0u8; 8];
            req[0..4].copy_from_slice(&8i32.to_be_bytes());
            req[4..8].copy_from_slice(&PG_SSL_REQUEST_CODE.to_be_bytes());
            raw.write_all(&req)
                .and_then(|()| raw.flush())
                .map_err(|e| PgWalError::Protocol(format!("PostgreSQL SSLRequest write failed: {e}")))?;
            let mut reply = [0u8; 1];
            raw.read_exact(&mut reply)
                .map_err(|e| PgWalError::Protocol(format!("PostgreSQL SSLRequest reply failed: {e}")))?;
            match reply[0] {
                b'S' => SyncTransport::plain(raw)
                    .upgrade_tls(&cfg.host, tls)
                    .map_err(|e| PgWalError::Protocol(format!("PostgreSQL TLS handshake failed: {e}")))?,
                b'N' if tls.mode == TlsModeSpec::Prefer => SyncTransport::plain(raw),
                b'N' => {
                    return Err(PgWalError::Protocol(
                        "PostgreSQL server refused SSLRequest ('N') while TLS is required".into(),
                    ))
                }
                other => {
                    return Err(PgWalError::Protocol(format!(
                        "unexpected PostgreSQL SSLRequest response byte 0x{other:02x}"
                    )))
                }
            }
        }
        _ => SyncTransport::plain(raw),
    };
    Ok(BufferedTransport::new(transport))
}

/// Computes PostgreSQL `md5` wire password response:
/// `"md5" || hex(md5(hex(md5(password || user)) || salt))`.
pub(crate) fn compute_pg_md5_password(user: &str, password: &str, salt: &[u8; 4]) -> String {
    let mut inner_in = Vec::with_capacity(password.len() + user.len());
    inner_in.extend_from_slice(password.as_bytes());
    inner_in.extend_from_slice(user.as_bytes());
    let inner_hex = hex_lower(&md5_digest(&inner_in));

    let mut outer_in = Vec::with_capacity(inner_hex.len() + 4);
    outer_in.extend_from_slice(inner_hex.as_bytes());
    outer_in.extend_from_slice(salt);
    let outer_hex = hex_lower(&md5_digest(&outer_in));
    format!("md5{outer_hex}")
}

/// Drives the PostgreSQL v3 startup handshake (`'R'`, `'S'`, `'K'`, `'N'`, `'E'`, `'Z'`) through
/// `ReadyForQuery` (`'Z'`) directly on `stream`, capturing `ParameterStatus` server capabilities.
pub(crate) fn run_pg_startup_auth<S: Read + Write>(
    stream: &mut S,
    cfg: &PgReplicationClientConfig,
) -> Result<PgStartupOutcome, PgWalError> {
    let user = cfg.user.as_str();
    let auth_credential = cfg.auth_credential.as_deref();
    let mut scram_client: Option<ScramSha256Client> = None;
    let mut auth_ok = false;
    let mut server_version: Option<String> = None;
    let mut server_version_num: Option<u32> = None;
    loop {
        let (tag, body) = read_startup_frame(stream)?;
        match tag {
            b'R' => {
                if body.len() < 4 {
                    return Err(PgWalError::Protocol("truncated Authentication frame".into()));
                }
                let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                match code {
                    0 => {
                        if let Some(ref sc) = scram_client {
                            if !sc.is_verified() {
                                return Err(PgWalError::Protocol(
                                    "PostgreSQL sent AuthenticationOk before SCRAM ServerFinal verification".into(),
                                ));
                            }
                        }
                        auth_ok = true;
                    }
                    3 => {
                        if scram_client.is_some() || auth_ok {
                            return Err(PgWalError::Protocol(
                                "PostgreSQL auth downgrade rejected: cleartext requested after SASL/AuthenticationOk".into(),
                            ));
                        }
                        let cred = auth_credential.ok_or_else(|| {
                            PgWalError::Protocol("server requested cleartext auth but none configured".into())
                        })?;
                        let mut payload = Vec::with_capacity(cred.len() + 1);
                        payload.extend_from_slice(cred.as_bytes());
                        payload.push(0);
                        send_startup_frame(stream, b'p', &payload)?;
                    }
                    5 => {
                        if scram_client.is_some() || auth_ok {
                            return Err(PgWalError::Protocol(
                                "PostgreSQL auth downgrade rejected: MD5 requested after SASL/AuthenticationOk".into(),
                            ));
                        }
                        if body.len() < 8 {
                            return Err(PgWalError::Protocol("truncated MD5 salt in AuthenticationMD5Password".into()));
                        }
                        let cred = auth_credential.ok_or_else(|| {
                            PgWalError::Protocol("server requested MD5 auth but no password configured".into())
                        })?;
                        let salt: [u8; 4] = [body[4], body[5], body[6], body[7]];
                        let md5_pw = compute_pg_md5_password(user, cred, &salt);
                        let mut payload = Vec::with_capacity(md5_pw.len() + 1);
                        payload.extend_from_slice(md5_pw.as_bytes());
                        payload.push(0);
                        send_startup_frame(stream, b'p', &payload)?;
                    }
                    10 => {
                        if scram_client.is_some() || auth_ok {
                            return Err(PgWalError::Protocol(
                                "PostgreSQL auth downgrade rejected: duplicate SASL init or after AuthenticationOk".into(),
                            ));
                        }
                        let mechs = parse_sasl_mechanisms(&body[4..]);
                        if !mechs.iter().any(|m| m == "SCRAM-SHA-256") {
                            return Err(PgWalError::Protocol(format!(
                                "PostgreSQL SASL offered {:?}, but only SCRAM-SHA-256 is supported",
                                mechs
                            )));
                        }
                        let cred = auth_credential.ok_or_else(|| {
                            PgWalError::Protocol("server requested SCRAM-SHA-256 auth but no password configured".into())
                        })?;
                        let client = ScramSha256Client::new(user, cred)
                            .map_err(|e| PgWalError::Protocol(format!("SCRAM-SHA-256 init failed: {e}")))?;
                        let initial = client.client_first_message();
                        let init_bytes = initial.as_bytes();
                        let mut payload = Vec::with_capacity("SCRAM-SHA-256".len() + 1 + 4 + init_bytes.len());
                        payload.extend_from_slice(b"SCRAM-SHA-256\0");
                        payload.extend_from_slice(&(init_bytes.len() as i32).to_be_bytes());
                        payload.extend_from_slice(init_bytes);
                        scram_client = Some(client);
                        send_startup_frame(stream, b'p', &payload)?;
                    }
                    11 => {
                        if auth_ok {
                            return Err(PgWalError::Protocol(
                                "unexpected AuthenticationSASLContinue after AuthenticationOk".into(),
                            ));
                        }
                        let srv_first = std::str::from_utf8(&body[4..])
                            .map_err(PgWalError::InvalidUtf8)?;
                        let client = scram_client.as_mut().ok_or_else(|| {
                            PgWalError::Protocol("unexpected AuthenticationSASLContinue without SASL init".into())
                        })?;
                        let client_final = client
                            .process_server_first(srv_first)
                            .map_err(|e| PgWalError::Protocol(format!("SCRAM-SHA-256 continue failed: {e}")))?;
                        send_startup_frame(stream, b'p', client_final.as_bytes())?;
                    }
                    12 => {
                        if auth_ok {
                            return Err(PgWalError::Protocol(
                                "unexpected AuthenticationSASLFinal after AuthenticationOk".into(),
                            ));
                        }
                        let srv_final = std::str::from_utf8(&body[4..])
                            .map_err(PgWalError::InvalidUtf8)?;
                        let client = scram_client.as_mut().ok_or_else(|| {
                            PgWalError::Protocol("unexpected AuthenticationSASLFinal without SASL init".into())
                        })?;
                        client
                            .verify_server_final(srv_final)
                            .map_err(|e| PgWalError::Protocol(format!("SCRAM-SHA-256 final verify failed: {e}")))?;
                    }
                    other => {
                        return Err(PgWalError::Protocol(format!(
                            "unsupported PostgreSQL auth method {other} (supports trust=0, cleartext=3, md5=5, scram-sha-256=10/11/12)"
                        )));
                    }
                }
            }
            b'S' => {
                if let Some((k, v)) = parse_parameter_status(&body) {
                    if k == "server_version" {
                        server_version = Some(v.to_string());
                    } else if k == "server_version_num" {
                        if let Ok(num) = v.trim().parse::<u32>() {
                            if num > 0 {
                                server_version_num = Some(num);
                            }
                        }
                    }
                }
            }
            b'K' | b'N' => {}
            b'E' => {
                return Err(PgWalError::Protocol(format!(
                    "PostgreSQL startup error: {}",
                    parse_pg_error_fields(&body)
                )));
            }
            b'Z' => {
                if !auth_ok || scram_client.as_ref().is_some_and(|sc| !sc.is_verified()) {
                    return Err(PgWalError::Protocol(
                        "PostgreSQL sent ReadyForQuery before completing authentication".into(),
                    ));
                }
                let tx_status = body.first().copied().unwrap_or(b'I');
                let capabilities = PgServerCapabilities::detect(
                    cfg.flavor,
                    &cfg.host,
                    server_version.as_deref(),
                    server_version_num,
                    cfg.startup_options.as_deref(),
                );
                return Ok(PgStartupOutcome { tx_status, capabilities });
            }
            other => {
                return Err(PgWalError::Protocol(format!(
                    "unexpected backend tag 0x{other:02x} during startup"
                )));
            }
        }
    }
}

fn read_startup_frame<S: Read>(stream: &mut S) -> Result<(u8, Vec<u8>), PgWalError> {
    let mut hdr = [0u8; 5];
    stream
        .read_exact(&mut hdr)
        .map_err(|e| PgWalError::Protocol(format!("TCP read startup header failed: {e}")))?;
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    if len < 4 {
        return Err(PgWalError::Protocol(format!("invalid PostgreSQL startup frame length {len}")));
    }
    let body_len = (len as usize) - 4;
    if body_len > MAX_AUTH_FRAME_BYTES {
        return Err(PgWalError::Protocol(format!("PostgreSQL startup frame {body_len}B exceeds limit")));
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        stream
            .read_exact(&mut body)
            .map_err(|e| PgWalError::Protocol(format!("TCP read startup body failed: {e}")))?;
    }
    Ok((hdr[0], body))
}

fn send_startup_frame<S: Write>(stream: &mut S, tag: u8, payload: &[u8]) -> Result<(), PgWalError> {
    let len = i32::try_from(payload.len() + 4)
        .map_err(|_| PgWalError::Protocol("frontend auth frame too large".into()))?;
    let mut frame = Vec::with_capacity(1 + len as usize);
    frame.push(tag);
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    stream
        .write_all(&frame)
        .and_then(|()| stream.flush())
        .map_err(|e| PgWalError::Protocol(format!("TCP write auth frame failed: {e}")))
}

fn parse_parameter_status(body: &[u8]) -> Option<(&str, &str)> {
    let nul1 = body.iter().position(|&b| b == 0)?;
    let name = std::str::from_utf8(&body[..nul1]).ok()?;
    let rest = &body[nul1 + 1..];
    let val_slice = rest.iter().position(|&b| b == 0).map_or(rest, |n| &rest[..n]);
    let val = std::str::from_utf8(val_slice).ok()?;
    Some((name, val))
}

fn parse_sasl_mechanisms(raw: &[u8]) -> Vec<String> {
    raw.split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect()
}

pub(crate) fn parse_pg_error_fields(body: &[u8]) -> String {
    let (mut parts, mut i) = (Vec::new(), 0usize);
    while i < body.len() {
        let code = body[i];
        i += 1;
        if code == 0 {
            break;
        }
        let start = i;
        while i < body.len() && body[i] != 0 {
            i += 1;
        }
        if matches!(code, b'S' | b'C' | b'M' | b'D') {
            parts.push(format!("{}={}", code as char, String::from_utf8_lossy(&body[start..i])));
        }
        if i < body.len() {
            i += 1;
        }
    }
    if parts.is_empty() { "unknown error".into() } else { parts.join(", ") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_md5_password_matches_postgresql_spec() {
        let inner = hex_lower(&md5_digest(b"secretpostgres"));
        assert_eq!(inner, "53f48b7c4b76a86ce72276c5755f217d");
        let got = compute_pg_md5_password("postgres", "secret", &[0x01, 0x02, 0x03, 0x04]);
        let mut expected_in = inner.into_bytes();
        expected_in.extend_from_slice(&[0x01, 0x02, 0x03, 0x04]);
        assert_eq!(got, format!("md5{}", hex_lower(&md5_digest(&expected_in))));
    }
}
