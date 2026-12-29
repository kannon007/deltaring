//! Pure Safe Rust synchronous PostgreSQL v3 logical replication TCP client (zero `tokio`).
//!
//! Connects with `replication=database`, executes `IDENTIFY_SYSTEM` and capability-gated
//! `START_REPLICATION SLOT ... LOGICAL ...` (PG 10–13 `pgoutput` v1 text; PG 14+ v2/binary/messages),
//! yields raw CopyData (`'w'` / `'k'`) payloads directly for [`crate::pg_wal::PgWalDbLogBridge`] or
//! [`crate::pg_wal::MultiTableWalMultiplexer`], and writes back 34-byte `'r'` `StandbyStatusUpdate` frames.

use std::fmt;
use std::io::{ErrorKind, Read, Write};
use std::time::Duration;

use deltaring_connector::{PgFlavorSpec, TlsConfigSpec};

use crate::pg_wal::auth::{
    build_pg_startup_packet, connect_pg_transport, parse_pg_error_fields, run_pg_startup_auth,
};
use crate::pg_wal::cloud_compat::PgServerCapabilities;
use crate::pg_wal::wire::{PgWalError, ReplicStream};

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

pub(crate) fn validate_pg_ident(ident: &str, label: &str) -> Result<(), PgWalError> {
    if ident.is_empty() || ident.len() > 63 {
        return Err(PgWalError::Protocol(format!("invalid {label} '{ident}': length must be 1..=63")));
    }
    let mut chars = ident.chars();
    let first = chars.next().unwrap_or('\0');
    if !(first.is_ascii_alphabetic() || first == '_') || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(PgWalError::Protocol(format!("invalid {label} '{ident}': only ASCII [A-Za-z0-9_] allowed")));
    }
    Ok(())
}

/// Connection settings for [`PgReplicationClient`].
#[derive(Clone)]
pub struct PgReplicationClientConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub database: String,
    pub auth_credential: Option<String>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub startup_options: Option<String>,
    pub flavor: PgFlavorSpec,
    pub tls: Option<TlsConfigSpec>,
}

impl fmt::Debug for PgReplicationClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgReplicationClientConfig")
            .field("host", &self.host).field("port", &self.port).field("user", &self.user)
            .field("database", &self.database).field("auth_credential", &self.auth_credential.as_ref().map(|_| "[REDACTED]"))
            .field("connect_timeout", &self.connect_timeout).field("io_timeout", &self.io_timeout)
            .field("startup_options", &self.startup_options).field("flavor", &self.flavor).field("tls", &self.tls).finish()
    }
}

impl PgReplicationClientConfig {
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>, database: impl Into<String>) -> Self {
        Self {
            host: host.into(), port, user: user.into(), database: database.into(), auth_credential: None,
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(10),
            startup_options: None, flavor: PgFlavorSpec::Auto, tls: None,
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

/// Pure Safe Rust TCP/TLS client for PostgreSQL logical replication (`CopyBoth` streaming).
pub struct PgReplicationClient {
    stream: ReplicStream,
    io_timeout: Duration,
    capabilities: PgServerCapabilities,
    in_copy_both: bool,
    binary_active: bool,
    closed: bool,
}

fn build_start_replication_cmds(
    slot_name: &str, start_lsn: u64, pubs: &str, streaming: bool, binary: bool, caps: &PgServerCapabilities,
) -> Vec<(String, bool)> {
    let base = format!("START_REPLICATION SLOT \"{slot_name}\" LOGICAL {}", format_pg_lsn(start_lsn));
    let (v2, bin, msg_ok) = (streaming && caps.supports_pgoutput_v2, binary && caps.supports_pgoutput_binary, caps.supports_pgoutput_messages);
    let msg = if msg_ok { ", messages 'true'" } else { "" };
    let mut cmds = Vec::with_capacity(4);
    if v2 {
        if bin { cmds.push((format!("{base} (proto_version '2', publication_names '{pubs}'{msg}, streaming 'on', binary 'true')"), true)); }
        cmds.push((format!("{base} (proto_version '2', publication_names '{pubs}'{msg}, streaming 'on')"), true));
    } else if bin {
        cmds.push((format!("{base} (proto_version '1', publication_names '{pubs}'{msg}, binary 'true')"), false));
    }
    if msg_ok { cmds.push((format!("{base} (proto_version '1', publication_names '{pubs}', messages 'true')"), false)); }
    cmds.push((format!("{base} (proto_version '1', publication_names '{pubs}')"), false));
    cmds
}

fn is_replication_option_fallback_err(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("binary") || lower.contains("streaming") || lower.contains("proto_version") || lower.contains("messages")
}

impl PgReplicationClient {
    /// Connects to PostgreSQL over TCP/TLS using `replication=database` startup parameters.
    pub fn connect(cfg: &PgReplicationClientConfig) -> Result<Self, PgWalError> {
        let mut client = Self {
            stream: ReplicStream::new(connect_pg_transport(cfg)?, cfg.io_timeout),
            io_timeout: cfg.io_timeout, capabilities: PgServerCapabilities::default(),
            in_copy_both: false, binary_active: false, closed: false,
        };
        client.send_startup(cfg)?;
        client.finish_startup(cfg)?;
        Ok(client)
    }

    #[inline] pub fn capabilities(&self) -> &PgServerCapabilities { &self.capabilities }
    #[inline] pub fn is_tls(&self) -> bool { self.stream.is_tls() }
    #[inline] pub fn is_closed(&self) -> bool { self.closed }
    #[inline] pub fn is_binary_active(&self) -> bool { self.binary_active }

    fn poison_err(&mut self, msg: impl Into<String>) -> PgWalError {
        self.closed = true; self.in_copy_both = false; self.binary_active = false;
        PgWalError::Protocol(msg.into())
    }

    fn send_startup(&mut self, cfg: &PgReplicationClientConfig) -> Result<(), PgWalError> {
        let packet = build_pg_startup_packet(
            &[("user", cfg.user.as_str()), ("database", cfg.database.as_str()), ("replication", "database"), ("client_encoding", "UTF8")],
            cfg.startup_options.as_deref(),
        )?;
        self.write_all_flushed(&packet)
    }

    fn finish_startup(&mut self, cfg: &PgReplicationClientConfig) -> Result<(), PgWalError> {
        let outcome = run_pg_startup_auth(&mut self.stream, cfg).inspect_err(|_| { self.closed = true; })?;
        self.capabilities = outcome.capabilities;
        Ok(())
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
                b'E' => return Err(PgWalError::Protocol(format!("IDENTIFY_SYSTEM failed: {}", parse_pg_error_fields(&body)))),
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

    pub fn start_logical_replication(&mut self, slot_name: &str, start_lsn: u64, publication_names: &[&str]) -> Result<(), PgWalError> {
        let _ = self.start_logical_replication_v2(slot_name, start_lsn, publication_names, false)?; Ok(())
    }
    pub fn start_logical_replication_v2(&mut self, slot_name: &str, start_lsn: u64, publication_names: &[&str], streaming: bool) -> Result<bool, PgWalError> {
        self.start_logical_replication_v2_with_binary(slot_name, start_lsn, publication_names, streaming, false)
    }
    pub fn start_logical_replication_v2_with_binary(
        &mut self, slot_name: &str, start_lsn: u64, publication_names: &[&str], streaming: bool, binary: bool,
    ) -> Result<bool, PgWalError> {
        self.ensure_not_copy_both("start_logical_replication")?;
        if !self.capabilities.supports_pgoutput_cdc() {
            return Err(PgWalError::Protocol(format!(
                "pgoutput logical replication requires PostgreSQL >= 10 (detected '{}' / {})",
                self.capabilities.server_version, self.capabilities.server_version_num
            )));
        }
        validate_pg_ident(slot_name, "slot_name")?;
        if publication_names.is_empty() {
            return Err(PgWalError::Protocol("publication_names must be non-empty".into()));
        }
        for &pub_name in publication_names { validate_pg_ident(pub_name, "publication_name")?; }
        let pubs = publication_names.join(",");
        let cmds = build_start_replication_cmds(slot_name, start_lsn, &pubs, streaming, binary, &self.capabilities);
        for (idx, (cmd, is_v2)) in cmds.iter().enumerate() {
            let has_fallback = idx + 1 < cmds.len();
            self.send_simple_query(cmd)?;
            let mut err_msg: Option<String> = None;
            loop {
                let (tag, body) = self.read_backend_frame_blocking()?;
                match tag {
                    b'W' => { self.in_copy_both = true; self.binary_active = cmd.contains("binary 'true'"); return Ok(*is_v2); }
                    b'N' => {}
                    b'E' => {
                        let msg = parse_pg_error_fields(&body);
                        if !has_fallback { return Err(PgWalError::Protocol(format!("START_REPLICATION failed: {msg}"))); }
                        err_msg = Some(msg);
                    }
                    b'Z' if has_fallback => {
                        let msg = err_msg.unwrap_or_else(|| "START_REPLICATION v2 rejected".into());
                        if is_replication_option_fallback_err(&msg) { break; }
                        return Err(PgWalError::Protocol(format!("START_REPLICATION v2 failed: {msg}")));
                    }
                    other => return Err(PgWalError::Protocol(format!("unexpected backend tag 0x{other:02x} awaiting CopyBothResponse"))),
                }
            }
        }
        unreachable!("build_start_replication_cmds always yields at least one command")
    }

    /// Reads the next CopyData (`'d'`) payload into `out` (reusing its allocation).
    /// Returns `Ok(true)` if a frame was populated in `out`, or `Ok(false)` on timeout / `CopyDone`.
    pub fn read_copy_data_into(&mut self, timeout: Duration, out: &mut Vec<u8>) -> Result<bool, PgWalError> {
        if self.closed { return Err(PgWalError::Protocol("PgReplicationClient is closed or poisoned".into())); }
        if timeout.is_zero() { return Err(PgWalError::Protocol("read_copy_data timeout must be non-zero".into())); }
        if !self.in_copy_both { return Err(PgWalError::Protocol("read_copy_data called before start_logical_replication".into())); }
        loop {
            if self.stream.buffer_len() == 0 {
                self.stream.ensure_read_timeout(timeout).map_err(|e| self.poison_err(format!("set_read_timeout failed: {e}")))?;
            }
            match self.read_backend_frame_maybe_timeout_into(out)? {
                None => return Ok(false),
                Some(b'd') => return Ok(true),
                Some(b'c') => { self.in_copy_both = false; self.binary_active = false; return Ok(false); }
                Some(b'N') => continue,
                Some(b'E') => {
                    self.in_copy_both = false; self.binary_active = false;
                    return Err(PgWalError::Protocol(format!("replication stream error: {}", parse_pg_error_fields(out))));
                }
                Some(other) => return Err(self.poison_err(format!("unexpected backend tag 0x{other:02x} during CopyBoth"))),
            }
        }
    }

    pub fn read_copy_data(&mut self, timeout: Duration) -> Result<Option<Vec<u8>>, PgWalError> {
        let mut buf = Vec::new();
        Ok(if self.read_copy_data_into(timeout, &mut buf)? { Some(buf) } else { None })
    }

    /// Sends a 34-byte `StandbyStatusUpdate` (`'r'`) wrapped in a frontend `CopyData` (`'d'`) frame.
    pub fn send_standby_status_update(&mut self, status_frame: &[u8; 34]) -> Result<(), PgWalError> {
        if self.closed { return Err(PgWalError::Protocol("PgReplicationClient is closed or poisoned".into())); }
        if !self.in_copy_both { return Err(PgWalError::Protocol("send_standby_status_update called outside CopyBoth".into())); }
        if status_frame[0] != b'r' {
            return Err(PgWalError::UnexpectedTag { context: "StandbyStatusUpdate", tag: status_frame[0] });
        }
        self.send_frontend_frame(b'd', status_frame)
    }

    /// Gracefully terminates the replication session (`CopyDone` + `Terminate`).
    pub fn close(mut self) -> Result<(), PgWalError> {
        if !self.closed {
            if self.in_copy_both { let _ = self.send_frontend_frame(b'c', &[]); self.in_copy_both = false; self.binary_active = false; }
            let _ = self.send_frontend_frame(b'X', &[]);
            self.closed = true;
        }
        Ok(())
    }

    fn ensure_not_copy_both(&self, op: &str) -> Result<(), PgWalError> {
        if self.closed { return Err(PgWalError::Protocol(format!("{op} cannot run on closed PgReplicationClient"))); }
        if self.in_copy_both { return Err(PgWalError::Protocol(format!("{op} cannot run while CopyBoth is active"))); }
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
            .map_err(|e| self.poison_err(format!("TCP write failed: {e}")))
    }

    fn read_backend_frame_blocking(&mut self) -> Result<(u8, Vec<u8>), PgWalError> {
        if self.stream.buffer_len() == 0 {
            self.stream.ensure_read_timeout(self.io_timeout)
                .map_err(|e| self.poison_err(format!("set_read_timeout failed: {e}")))?;
        }
        let mut body = Vec::new();
        match self.read_backend_frame_maybe_timeout_into(&mut body)? {
            Some(tag) => Ok((tag, body)),
            None => Err(self.poison_err("timed out waiting for PostgreSQL backend response")),
        }
    }

    fn read_backend_frame_maybe_timeout_into(&mut self, out: &mut Vec<u8>) -> Result<Option<u8>, PgWalError> {
        let mut tag_buf = [0u8; 1];
        loop {
            match self.stream.read(&mut tag_buf) {
                Ok(0) => return Err(self.poison_err("PostgreSQL closed replication connection (EOF)")),
                Ok(1) => break,
                Ok(_) => unreachable!(),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => return Ok(None),
                Err(e) => return Err(self.poison_err(format!("TCP read tag failed: {e}"))),
            }
        }
        let mut len_buf = [0u8; 4];
        self.read_exact_with_io_timeout(&mut len_buf, "frame length")?;
        let len = i32::from_be_bytes(len_buf);
        if len < 4 { return Err(self.poison_err(format!("invalid PostgreSQL frame length {len}"))); }
        let body_len = (len as usize) - 4;
        if body_len > MAX_BACKEND_FRAME_BYTES {
            return Err(self.poison_err(format!("PostgreSQL frame {body_len}B exceeds {MAX_BACKEND_FRAME_BYTES}B limit")));
        }
        out.clear();
        if out.capacity() > 4 * 1024 * 1024 && body_len < 64 * 1024 { out.shrink_to(64 * 1024); }
        out.resize(body_len, 0);
        if body_len > 0 { self.read_exact_with_io_timeout(out, "frame body")?; }
        Ok(Some(tag_buf[0]))
    }

    fn read_exact_with_io_timeout(&mut self, dst: &mut [u8], label: &str) -> Result<(), PgWalError> {
        if self.stream.buffer_len() < dst.len() {
            self.stream.ensure_read_timeout(self.io_timeout)
                .map_err(|e| self.poison_err(format!("restore set_read_timeout failed: {e}")))?;
        }
        self.stream.read_exact(dst).map_err(|e| self.poison_err(format!("TCP read {label} failed: {e}")))
    }
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<String>>, PgWalError> {
    if body.len() < 2 { return Err(PgWalError::Protocol("truncated DataRow".into())); }
    let ncols = i16::from_be_bytes([body[0], body[1]]);
    if ncols < 0 { return Err(PgWalError::Protocol(format!("negative DataRow column count {ncols}"))); }
    let (mut off, mut out) = (2usize, Vec::with_capacity(ncols as usize));
    for _ in 0..ncols {
        if off + 4 > body.len() { return Err(PgWalError::Protocol("truncated DataRow field length".into())); }
        let len = i32::from_be_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        if len < 0 { out.push(None); continue; }
        let n = len as usize;
        if off + n > body.len() { return Err(PgWalError::Protocol("truncated DataRow field payload".into())); }
        let s = String::from_utf8(body[off..off + n].to_vec()).map_err(|e| PgWalError::InvalidUtf8(e.utf8_error()))?;
        off += n;
        out.push(Some(s));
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

    #[test]
    fn start_replication_command_candidates_and_fallback_classifier() {
        let pg16 = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some("16.4"), None, None);
        let pg14 = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some("14.15"), None, None);
        let pg13 = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some("13.18"), None, None);
        let pg12 = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some("12.22"), None, None);

        // PG 16 streaming + binary: v2+bin -> v2+txt -> v1+msg -> bare v1 fallback
        let v2_bin_cmds = build_start_replication_cmds("dr_slot", 0x16B_3748, "pub_a,pub_b", true, true, &pg16);
        assert_eq!(v2_bin_cmds, vec![
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/16B3748 (proto_version '2', publication_names 'pub_a,pub_b', messages 'true', streaming 'on', binary 'true')".to_string(), true),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/16B3748 (proto_version '2', publication_names 'pub_a,pub_b', messages 'true', streaming 'on')".to_string(), true),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/16B3748 (proto_version '1', publication_names 'pub_a,pub_b', messages 'true')".to_string(), false),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/16B3748 (proto_version '1', publication_names 'pub_a,pub_b')".to_string(), false),
        ]);

        // PG 14 streaming text: v2+msg -> v1+msg -> bare v1
        let pg14_txt = build_start_replication_cmds("dr_slot", 0, "pub_a", true, false, &pg14);
        assert_eq!(pg14_txt, vec![
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '2', publication_names 'pub_a', messages 'true', streaming 'on')".to_string(), true),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '1', publication_names 'pub_a', messages 'true')".to_string(), false),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '1', publication_names 'pub_a')".to_string(), false),
        ]);

        // PG 16 v1-only: v1+msg -> bare v1
        let v1_cmds = build_start_replication_cmds("dr_slot", 0, "pub_a", false, false, &pg16);
        assert_eq!(v1_cmds, vec![
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '1', publication_names 'pub_a', messages 'true')".to_string(), false),
            ("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '1', publication_names 'pub_a')".to_string(), false),
        ]);

        // PG 12 & PG 13: single bare PG 10+ command (NO messages, NO streaming, NO binary!)
        let bare = vec![("START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/16B3748 (proto_version '1', publication_names 'pub_a')".to_string(), false)];
        assert_eq!(build_start_replication_cmds("dr_slot", 0x16B_3748, "pub_a", true, true, &pg12), bare);
        assert_eq!(build_start_replication_cmds("dr_slot", 0x16B_3748, "pub_a", true, true, &pg13), bare);
        assert_eq!(build_start_replication_cmds("dr_slot", 0x16B_3748, "pub_a", false, false, &pg12), bare);

        assert!(is_replication_option_fallback_err("ERROR: option \"binary\" is not recognized"));
        assert!(is_replication_option_fallback_err("ERROR: option \"streaming\" is invalid"));
        assert!(is_replication_option_fallback_err("ERROR: proto_version 2 not supported"));
        assert!(is_replication_option_fallback_err("ERROR: unrecognized pgoutput option: \"messages\""));
        assert!(!is_replication_option_fallback_err("ERROR: replication slot \"dr_slot\" does not exist"));
    }

    fn write_pg_frame(s: &mut std::net::TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
    }

    fn read_pg_query(s: &mut std::net::TcpStream) -> String {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        assert_eq!(hdr[0], b'Q');
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
        let mut buf = vec![0u8; len];
        s.read_exact(&mut buf).unwrap();
        if buf.last() == Some(&0) { buf.pop(); }
        String::from_utf8(buf).unwrap()
    }

    fn pg_error_body(msg: &str) -> Vec<u8> {
        let mut b = Vec::new();
        b.push(b'S'); b.extend_from_slice(b"ERROR\0");
        b.push(b'M'); b.extend_from_slice(msg.as_bytes()); b.push(0);
        b.push(0);
        b
    }

    fn run_mock_negotiation_with_ver(
        server_ver: Option<&'static str>, reject_msgs: Vec<&'static str>, binary: bool, expect_any_query: bool,
    ) -> (Result<bool, PgWalError>, Vec<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            sock.read_exact(&mut len_buf).unwrap();
            let startup_len = i32::from_be_bytes(len_buf) as usize - 4;
            let mut startup = vec![0u8; startup_len];
            sock.read_exact(&mut startup).unwrap();
            write_pg_frame(&mut sock, b'R', &0i32.to_be_bytes());
            if let Some(ver) = server_ver {
                let mut ps = b"server_version\0".to_vec();
                ps.extend_from_slice(ver.as_bytes());
                ps.push(0);
                write_pg_frame(&mut sock, b'S', &ps);
            }
            write_pg_frame(&mut sock, b'Z', b"I");
            let mut seen = Vec::new();
            if !expect_any_query {
                let mut hdr = [0u8; 5];
                if sock.read_exact(&mut hdr).is_ok() { assert_eq!(hdr[0], b'X'); }
                return seen;
            }
            for err in &reject_msgs {
                seen.push(read_pg_query(&mut sock));
                write_pg_frame(&mut sock, b'E', &pg_error_body(err));
                write_pg_frame(&mut sock, b'Z', b"I");
                if !is_replication_option_fallback_err(err) {
                    return seen;
                }
            }
            seen.push(read_pg_query(&mut sock));
            write_pg_frame(&mut sock, b'W', &[0, 0, 0]);
            seen
        });
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut client = PgReplicationClient::connect(&cfg).unwrap();
        let res = if binary {
            client.start_logical_replication_v2_with_binary("dr_slot", 0, &["dr_pub"], true, true)
        } else {
            client.start_logical_replication_v2("dr_slot", 0, &["dr_pub"], true)
        };
        let _ = client.close();
        let seen = server.join().unwrap();
        (res, seen)
    }

    fn run_mock_negotiation(reject_msgs: Vec<&'static str>, binary: bool) -> (Result<bool, PgWalError>, Vec<String>) {
        run_mock_negotiation_with_ver(None, reject_msgs, binary, true)
    }

    #[test]
    fn start_replication_v2_negotiates_binary_and_falls_back_gracefully() {
        // 0. Default start_logical_replication_v2 stays conservatively on text (no binary 'true')
        let (res, seen) = run_mock_negotiation(vec![], false);
        assert!(res.unwrap());
        assert_eq!(seen.len(), 1);
        assert!(seen[0].contains("streaming 'on'") && !seen[0].contains("binary 'true'"));

        // 1. PG 14+ with binary=true accepts binary 'true' immediately
        let (res, seen) = run_mock_negotiation(vec![], true);
        assert!(res.unwrap());
        assert_eq!(seen.len(), 1);
        assert!(seen[0].contains("binary 'true'"));

        // 2. Rejects binary 'true' -> falls back to v2 text
        let (res, seen) = run_mock_negotiation(vec!["option \"binary\" is not recognized"], true);
        assert!(res.unwrap());
        assert_eq!(seen.len(), 2);
        assert!(seen[0].contains("binary 'true'"));
        assert!(seen[1].contains("streaming 'on'") && !seen[1].contains("binary 'true'"));

        // 3. Spoofed PG 16 proxy rejects binary, streaming, AND messages -> falls back to bare PG 10+ v1!
        let (res, seen) = run_mock_negotiation(vec![
            "option \"binary\" is not recognized",
            "option \"streaming\" is not recognized",
            "unrecognized pgoutput option: \"messages\"",
        ], true);
        assert!(!res.unwrap());
        assert_eq!(seen.len(), 4);
        assert!(seen[3].contains("proto_version '1'") && !seen[3].contains("messages"));

        // 4. Genuine PG 12 / PG 13 handshake emits ONLY bare PG 10+ v1 immediately (0 wasted errors!)
        for ver in ["12.22", "13.18"] {
            let (res, seen) = run_mock_negotiation_with_ver(Some(ver), vec![], true, true);
            assert!(!res.unwrap());
            assert_eq!(seen.len(), 1, "PG {ver} must issue bare v1 on first try: {seen:?}");
            assert_eq!(seen[0], "START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/0 (proto_version '1', publication_names 'dr_pub')");
        }

        // 5. PG 9.6 fails closed BEFORE issuing any START_REPLICATION query!
        let (res, seen) = run_mock_negotiation_with_ver(Some("9.6.24"), vec![], true, false);
        let err = res.unwrap_err().to_string();
        assert!(err.contains("PostgreSQL >= 10"), "expected PG>=10 error, got: {err}");
        assert!(seen.is_empty());

        // 6. Non-option error fails fast without fallback
        let (res, seen) = run_mock_negotiation(vec!["replication slot \"dr_slot\" does not exist"], true);
        assert!(res.is_err());
        assert_eq!(seen.len(), 1);
    }

    #[test]
    fn debug_redacts_credential_and_buffered_copy_data_skips_redundant_setsockopt() {
        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", 5432, "u", "db");
        cfg.auth_credential = Some("super_secret_pg_pw_999".into());
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("[REDACTED]"), "Debug must redact auth_credential: {dbg}");
        assert!(!dbg.contains("super_secret_pg_pw_999"), "Debug leaked secret: {dbg}");

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            sock.read_exact(&mut len_buf).unwrap();
            let slen = i32::from_be_bytes(len_buf) as usize - 4;
            let mut startup = vec![0u8; slen];
            sock.read_exact(&mut startup).unwrap();
            write_pg_frame(&mut sock, b'R', &0i32.to_be_bytes());
            write_pg_frame(&mut sock, b'Z', b"I");
            let _ = read_pg_query(&mut sock);
            // Send CopyBothResponse + 5 CopyData frames coalesced in a single write
            let mut burst = Vec::new();
            let push_f = |out: &mut Vec<u8>, tag: u8, body: &[u8]| {
                out.push(tag);
                out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
                out.extend_from_slice(body);
            };
            push_f(&mut burst, b'W', &[0, 0, 0]);
            for i in 0u8..5 { push_f(&mut burst, b'd', &[b'w', i]); }
            sock.write_all(&burst).unwrap();
            sock.flush().unwrap();
            let _ = sock.read(&mut [0u8; 64]);
        });
        crate::pg_wal::wire::reset_timeout_syscalls();
        let ccfg = PgReplicationClientConfig::new("127.0.0.1", port, "u", "db");
        let mut client = PgReplicationClient::connect(&ccfg).unwrap();
        client.start_logical_replication("dr_slot", 0, &["dr_pub"]).unwrap();
        let poll = Duration::from_millis(25);
        for i in 0u8..5 {
            assert_eq!(client.read_copy_data(poll).unwrap(), Some(vec![b'w', i]));
        }
        let syscalls = crate::pg_wal::wire::timeout_syscalls();
        assert!(
            syscalls <= 1,
            "buffered WAL frames must skip setsockopt, saw {syscalls} calls"
        );
        let _ = client.close();
        srv.join().unwrap();
    }
}
