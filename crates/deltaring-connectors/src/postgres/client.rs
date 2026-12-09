//! Pure Safe Rust synchronous PostgreSQL v3 logical replication TCP client (zero `tokio`).
//!
//! Connects with `replication=database`, executes `IDENTIFY_SYSTEM` and
//! `START_REPLICATION SLOT ... LOGICAL ... (proto_version '1', publication_names '...', messages 'true')`,
//! yields raw CopyData (`'w'` / `'k'`) payloads directly for [`crate::pg_wal::PgWalDbLogBridge`] or
//! [`crate::pg_wal::MultiTableWalMultiplexer`], and writes back 34-byte `'r'` `StandbyStatusUpdate` frames.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

use crate::pg_wal::wire::PgWalError;

const PG_PROTOCOL_V3: i32 = 196_608;
const MAX_BACKEND_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Parses a PostgreSQL LSN string (`"X/Y"`, uppercase or lowercase hex) into a `u64`.
pub fn parse_pg_lsn(raw: &str) -> Result<u64, PgWalError> {
    let trimmed = raw.trim();
    let Some((hi_s, lo_s)) = trimmed.split_once('/') else {
        return Err(PgWalError::Protocol(format!("invalid PostgreSQL LSN '{trimmed}'")));
    };
    if hi_s.is_empty() || lo_s.is_empty() || lo_s.contains('/') {
        return Err(PgWalError::Protocol(format!("invalid PostgreSQL LSN '{trimmed}'")));
    }
    let hi = u32::from_str_radix(hi_s, 16)
        .map_err(|_| PgWalError::Protocol(format!("invalid LSN high part '{hi_s}'")))?;
    let lo = u32::from_str_radix(lo_s, 16)
        .map_err(|_| PgWalError::Protocol(format!("invalid LSN low part '{lo_s}'")))?;
    Ok((u64::from(hi) << 32) | u64::from(lo))
}

/// Formats a `u64` LSN into canonical PostgreSQL `"X/Y"` uppercase hexadecimal notation.
#[inline]
pub fn format_pg_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", (lsn >> 32) as u32, lsn as u32)
}

fn validate_pg_ident(ident: &str, label: &str) -> Result<(), PgWalError> {
    if ident.is_empty() || ident.len() > 63 {
        return Err(PgWalError::Protocol(format!("invalid {label} '{ident}': length must be 1..=63")));
    }
    let mut chars = ident.chars();
    let first = chars.next().unwrap_or('\0');
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(PgWalError::Protocol(format!(
            "invalid {label} '{ident}': only ASCII [A-Za-z0-9_] allowed"
        )));
    }
    Ok(())
}

/// Connection settings for [`PgReplicationClient`].
#[derive(Clone, Debug)]
pub struct PgReplicationClientConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub auth_credential: Option<String>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
}

impl PgReplicationClientConfig {
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>, database: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            database: database.into(),
            auth_credential: None,
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(10),
        }
    }
}

/// Metadata returned by `IDENTIFY_SYSTEM`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentifySystemInfo {
    pub system_id: String,
    pub timeline: u32,
    pub xlogpos: u64,
    pub xlogpos_str: String,
    pub db_name: Option<String>,
}

/// Pure Safe Rust TCP client for PostgreSQL logical replication (`CopyBoth` streaming).
pub struct PgReplicationClient {
    stream: TcpStream,
    io_timeout: Duration,
    in_copy_both: bool,
}

impl PgReplicationClient {
    /// Connects to PostgreSQL over TCP using `replication=database` startup parameters.
    pub fn connect(cfg: &PgReplicationClientConfig) -> Result<Self, PgWalError> {
        let addr = resolve_first_addr(&cfg.host, cfg.port)?;
        let stream = TcpStream::connect_timeout(&addr, cfg.connect_timeout)
            .map_err(|e| PgWalError::Protocol(format!("TCP connect to {addr} failed: {e}")))?;
        let _ = stream.set_nodelay(true);
        stream.set_read_timeout(Some(cfg.io_timeout))
            .map_err(|e| PgWalError::Protocol(format!("set_read_timeout failed: {e}")))?;
        stream.set_write_timeout(Some(cfg.io_timeout))
            .map_err(|e| PgWalError::Protocol(format!("set_write_timeout failed: {e}")))?;

        let mut client = Self { stream, io_timeout: cfg.io_timeout, in_copy_both: false };
        client.send_startup(cfg)?;
        client.finish_startup(cfg.auth_credential.as_deref())?;
        Ok(client)
    }

    fn send_startup(&mut self, cfg: &PgReplicationClientConfig) -> Result<(), PgWalError> {
        let mut body = Vec::with_capacity(128);
        body.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
        for (k, v) in [
            ("user", cfg.user.as_str()),
            ("database", cfg.database.as_str()),
            ("replication", "database"),
            ("client_encoding", "UTF8"),
        ] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);

        let total_len = i32::try_from(body.len() + 4)
            .map_err(|_| PgWalError::Protocol("startup packet too large".into()))?;
        let mut packet = Vec::with_capacity(total_len as usize);
        packet.extend_from_slice(&total_len.to_be_bytes());
        packet.extend_from_slice(&body);
        self.write_all_flushed(&packet)
    }

    fn finish_startup(&mut self, auth_credential: Option<&str>) -> Result<(), PgWalError> {
        loop {
            let (tag, body) = self.read_backend_frame_blocking()?;
            match tag {
                b'R' => {
                    if body.len() < 4 {
                        return Err(PgWalError::Protocol("truncated Authentication frame".into()));
                    }
                    let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                    match code {
                        0 => {} // AuthenticationOk
                        3 => {
                            let cred = auth_credential.ok_or_else(|| {
                                PgWalError::Protocol("server requested cleartext auth but none configured".into())
                            })?;
                            let mut payload = Vec::with_capacity(cred.len() + 1);
                            payload.extend_from_slice(cred.as_bytes());
                            payload.push(0);
                            self.send_frontend_frame(b'p', &payload)?;
                        }
                        other => {
                            return Err(PgWalError::Protocol(format!(
                                "unsupported PostgreSQL auth method {other} (supports trust=0, cleartext=3)"
                            )));
                        }
                    }
                }
                b'S' | b'K' | b'N' => {}
                b'E' => return Err(PgWalError::Protocol(format!("PostgreSQL startup error: {}", parse_error_fields(&body)))),
                b'Z' => return Ok(()),
                other => return Err(PgWalError::Protocol(format!("unexpected backend tag 0x{other:02x} during startup"))),
            }
        }
    }

    /// Executes `IDENTIFY_SYSTEM` on the replication connection.
    pub fn identify_system(&mut self) -> Result<IdentifySystemInfo, PgWalError> {
        self.ensure_not_copy_both("identify_system")?;
        self.send_simple_query("IDENTIFY_SYSTEM")?;
        let mut row: Option<Vec<Option<String>>> = None;
        loop {
            let (tag, body) = self.read_backend_frame_blocking()?;
            match tag {
                b'T' | b'C' | b'N' => {}
                b'D' => row = Some(parse_data_row(&body)?),
                b'E' => return Err(PgWalError::Protocol(format!("IDENTIFY_SYSTEM failed: {}", parse_error_fields(&body)))),
                b'Z' => break,
                other => return Err(PgWalError::Protocol(format!("unexpected backend tag 0x{other:02x} during IDENTIFY_SYSTEM"))),
            }
        }
        let cols = row.ok_or_else(|| PgWalError::Protocol("IDENTIFY_SYSTEM returned no rows".into()))?;
        if cols.len() < 3 {
            return Err(PgWalError::Protocol(format!("IDENTIFY_SYSTEM returned {} columns, expected >= 3", cols.len())));
        }
        let system_id = cols[0].clone().unwrap_or_default();
        let timeline = cols[1].as_deref().unwrap_or("0").parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid IDENTIFY_SYSTEM timeline".into()))?;
        let xlogpos_str = cols[2].clone().unwrap_or_default();
        let xlogpos = parse_pg_lsn(&xlogpos_str)?;
        Ok(IdentifySystemInfo { system_id, timeline, xlogpos, xlogpos_str, db_name: cols.get(3).cloned().flatten() })
    }

    /// Enters `CopyBoth` logical replication streaming via `pgoutput` v1 with `messages 'true'`.
    pub fn start_logical_replication(
        &mut self,
        slot_name: &str,
        start_lsn: u64,
        publication_names: &[&str],
    ) -> Result<(), PgWalError> {
        self.ensure_not_copy_both("start_logical_replication")?;
        validate_pg_ident(slot_name, "slot_name")?;
        if publication_names.is_empty() {
            return Err(PgWalError::Protocol("publication_names must be non-empty".into()));
        }
        for &pub_name in publication_names {
            validate_pg_ident(pub_name, "publication_name")?;
        }
        let pubs = publication_names.join(",");
        let cmd = format!(
            "START_REPLICATION SLOT \"{slot_name}\" LOGICAL {} (proto_version '1', publication_names '{pubs}', messages 'true')",
            format_pg_lsn(start_lsn)
        );
        self.send_simple_query(&cmd)?;
        loop {
            let (tag, body) = self.read_backend_frame_blocking()?;
            match tag {
                b'W' => { self.in_copy_both = true; return Ok(()); }
                b'N' => {}
                b'E' => return Err(PgWalError::Protocol(format!("START_REPLICATION failed: {}", parse_error_fields(&body)))),
                other => return Err(PgWalError::Protocol(format!("unexpected backend tag 0x{other:02x} awaiting CopyBothResponse"))),
            }
        }
    }

    /// Reads the next raw `CopyData` (`'w'` or `'k'`) payload, returning `Ok(None)` on read timeout or `CopyDone`.
    pub fn read_copy_data(&mut self, timeout: Duration) -> Result<Option<Vec<u8>>, PgWalError> {
        if !self.in_copy_both {
            return Err(PgWalError::Protocol("read_copy_data called before start_logical_replication".into()));
        }
        self.stream.set_read_timeout(Some(timeout))
            .map_err(|e| PgWalError::Protocol(format!("set_read_timeout failed: {e}")))?;
        loop {
            match self.read_backend_frame_maybe_timeout()? {
                None => return Ok(None),
                Some((b'd', payload)) => return Ok(Some(payload)),
                Some((b'c', _)) => { self.in_copy_both = false; return Ok(None); }
                Some((b'N', _)) => continue,
                Some((b'E', body)) => {
                    self.in_copy_both = false;
                    return Err(PgWalError::Protocol(format!("replication stream error: {}", parse_error_fields(&body))));
                }
                Some((other, _)) => return Err(PgWalError::Protocol(format!("unexpected backend tag 0x{other:02x} during CopyBoth"))),
            }
        }
    }

    /// Sends a 34-byte `StandbyStatusUpdate` (`'r'`) wrapped in a frontend `CopyData` (`'d'`) frame.
    pub fn send_standby_status_update(&mut self, status_frame: &[u8; 34]) -> Result<(), PgWalError> {
        if !self.in_copy_both {
            return Err(PgWalError::Protocol("send_standby_status_update called outside CopyBoth".into()));
        }
        if status_frame[0] != b'r' {
            return Err(PgWalError::UnexpectedTag { context: "StandbyStatusUpdate", tag: status_frame[0] });
        }
        self.send_frontend_frame(b'd', status_frame)
    }

    /// Gracefully terminates the replication session (`CopyDone` + `Terminate`).
    pub fn close(mut self) -> Result<(), PgWalError> {
        if self.in_copy_both {
            let _ = self.send_frontend_frame(b'c', &[]);
            self.in_copy_both = false;
        }
        let _ = self.send_frontend_frame(b'X', &[]);
        Ok(())
    }

    fn ensure_not_copy_both(&self, op: &str) -> Result<(), PgWalError> {
        if self.in_copy_both {
            return Err(PgWalError::Protocol(format!("{op} cannot run while CopyBoth is active")));
        }
        Ok(())
    }

    fn send_simple_query(&mut self, sql: &str) -> Result<(), PgWalError> {
        let mut payload = Vec::with_capacity(sql.len() + 1);
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        self.send_frontend_frame(b'Q', &payload)
    }

    fn send_frontend_frame(&mut self, tag: u8, payload: &[u8]) -> Result<(), PgWalError> {
        let len = i32::try_from(payload.len() + 4)
            .map_err(|_| PgWalError::Protocol("frontend frame too large".into()))?;
        let mut frame = Vec::with_capacity(1 + len as usize);
        frame.push(tag);
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(payload);
        self.write_all_flushed(&frame)
    }

    fn write_all_flushed(&mut self, bytes: &[u8]) -> Result<(), PgWalError> {
        self.stream.write_all(bytes).and_then(|()| self.stream.flush())
            .map_err(|e| PgWalError::Protocol(format!("TCP write failed: {e}")))
    }

    fn read_backend_frame_blocking(&mut self) -> Result<(u8, Vec<u8>), PgWalError> {
        self.stream.set_read_timeout(Some(self.io_timeout))
            .map_err(|e| PgWalError::Protocol(format!("set_read_timeout failed: {e}")))?;
        self.read_backend_frame_maybe_timeout()?
            .ok_or_else(|| PgWalError::Protocol("timed out waiting for PostgreSQL backend response".into()))
    }

    fn read_backend_frame_maybe_timeout(&mut self) -> Result<Option<(u8, Vec<u8>)>, PgWalError> {
        let mut tag_buf = [0u8; 1];
        match self.stream.read(&mut tag_buf) {
            Ok(0) => return Err(PgWalError::Protocol("PostgreSQL closed replication connection (EOF)".into())),
            Ok(1) => {}
            Ok(_) => unreachable!(),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => return Ok(None),
            Err(e) => return Err(PgWalError::Protocol(format!("TCP read tag failed: {e}"))),
        }
        // Once the tag byte is read, restore full io_timeout so partial frames never desync.
        let _ = self.stream.set_read_timeout(Some(self.io_timeout));
        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf)
            .map_err(|e| PgWalError::Protocol(format!("TCP read frame length failed: {e}")))?;
        let len = i32::from_be_bytes(len_buf);
        if len < 4 {
            return Err(PgWalError::Protocol(format!("invalid PostgreSQL frame length {len}")));
        }
        let body_len = (len as usize) - 4;
        if body_len > MAX_BACKEND_FRAME_BYTES {
            return Err(PgWalError::Protocol(format!(
                "PostgreSQL frame {body_len}B exceeds {MAX_BACKEND_FRAME_BYTES}B limit"
            )));
        }
        let mut body = vec![0u8; body_len];
        if body_len > 0 {
            self.stream.read_exact(&mut body)
                .map_err(|e| PgWalError::Protocol(format!("TCP read frame body ({body_len}B) failed: {e}")))?;
        }
        Ok(Some((tag_buf[0], body)))
    }
}

fn resolve_first_addr(host: &str, port: u16) -> Result<SocketAddr, PgWalError> {
    (host, port).to_socket_addrs()
        .map_err(|e| PgWalError::Protocol(format!("resolve {host}:{port} failed: {e}")))?
        .next()
        .ok_or_else(|| PgWalError::Protocol(format!("no socket addresses resolved for {host}:{port}")))
}

fn parse_error_fields(body: &[u8]) -> String {
    let mut parts = Vec::new();
    let mut i = 0usize;
    while i < body.len() {
        let code = body[i];
        i += 1;
        if code == 0 { break; }
        let start = i;
        while i < body.len() && body[i] != 0 { i += 1; }
        let val = String::from_utf8_lossy(&body[start..i]);
        if matches!(code, b'S' | b'C' | b'M' | b'D') { parts.push(format!("{}={}", code as char, val)); }
        if i < body.len() { i += 1; }
    }
    if parts.is_empty() { "unknown error".into() } else { parts.join(", ") }
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<String>>, PgWalError> {
    if body.len() < 2 { return Err(PgWalError::Protocol("truncated DataRow".into())); }
    let ncols = i16::from_be_bytes([body[0], body[1]]);
    if ncols < 0 { return Err(PgWalError::Protocol(format!("negative DataRow column count {ncols}"))); }
    let mut off = 2usize;
    let mut out = Vec::with_capacity(ncols as usize);
    for _ in 0..ncols {
        if off + 4 > body.len() { return Err(PgWalError::Protocol("truncated DataRow field length".into())); }
        let len = i32::from_be_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        if len < 0 {
            out.push(None);
        } else {
            let n = len as usize;
            if off + n > body.len() { return Err(PgWalError::Protocol("truncated DataRow field payload".into())); }
            let s = String::from_utf8(body[off..off + n].to_vec())
                .map_err(|e| PgWalError::InvalidUtf8(e.utf8_error()))?;
            off += n;
            out.push(Some(s));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_lsn_roundtrip_and_rejects_malformed() {
        assert_eq!(parse_pg_lsn("0/0").unwrap(), 0);
        assert_eq!(parse_pg_lsn("0/16B3748").unwrap(), 0x016B_3748);
        assert_eq!(parse_pg_lsn("1/a0b0c0d0").unwrap(), (1u64 << 32) | 0xA0B0_C0D0);
        assert_eq!(format_pg_lsn((1u64 << 32) | 0xA0B0_C0D0), "1/A0B0C0D0");
        assert!(parse_pg_lsn("16B3748").is_err());
        assert!(parse_pg_lsn("/123").is_err());
        assert!(parse_pg_lsn("0/1/2").is_err());
        assert!(parse_pg_lsn("0/GGGG").is_err());
    }

    #[test]
    fn ident_validator_blocks_injection() {
        assert!(validate_pg_ident("deltaring_slot_1", "slot").is_ok());
        assert!(validate_pg_ident("", "slot").is_err());
        assert!(validate_pg_ident("1bad", "slot").is_err());
        assert!(validate_pg_ident("slot\"; DROP TABLE x;--", "slot").is_err());
        assert!(validate_pg_ident("slot' OR '1'='1", "slot").is_err());
    }
}
