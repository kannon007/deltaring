//! PostgreSQL logical replication CopyData wire framing (`'w'`, `'k'`, `'r'`).
//! Strictly deterministic, zero-wall-clock, `#![forbid(unsafe_code)]`.

use std::fmt;
use std::io::{self, Read, Write};
use std::time::Duration;

use deltaring_core::CoreError;

use deltaring_connector::dblog::DbLogError;
use crate::tls_transport::BufferedTransport;

/// Microseconds between Unix epoch (`1970-01-01`) and PostgreSQL epoch (`2000-01-01`).
pub const PG_EPOCH_UNIX_OFFSET_US: i64 = 946_684_800_000_000;

#[inline]
pub const fn pg_ts_us_to_unix_us(pg_ts_us: i64) -> i64 {
    pg_ts_us.saturating_add(PG_EPOCH_UNIX_OFFSET_US)
}

#[inline]
pub const fn unix_us_to_pg_ts_us(unix_ts_us: i64) -> i64 {
    unix_ts_us.saturating_sub(PG_EPOCH_UNIX_OFFSET_US)
}

/// Unified error type for PostgreSQL logical replication wire framing, `pgoutput` decoding, and bridge.
#[derive(Debug)]
pub enum PgWalError {
    Truncated { needed: usize, remaining: usize },
    UnexpectedTag { context: &'static str, tag: u8 },
    InvalidUtf8(std::str::Utf8Error),
    InvalidBool(u8),
    UnsupportedOid(u32),
    UnknownRelation(u32),
    UnresolvedToastColumn { relation: String, column: String },
    Protocol(String),
    DbLog(DbLogError),
    Core(CoreError),
}

impl fmt::Display for PgWalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { needed, remaining } => write!(f, "truncated pg_wal: need {needed}B, have {remaining}B"),
            Self::UnexpectedTag { context, tag } => write!(f, "unexpected tag 0x{tag:02x} ({}) in {context}", *tag as char),
            Self::InvalidUtf8(e) => write!(f, "invalid UTF-8 in pgoutput: {e}"),
            Self::InvalidBool(v) => write!(f, "invalid bool flag byte {v}"),
            Self::UnsupportedOid(oid) => write!(f, "unsupported PostgreSQL type OID {oid}"),
            Self::UnknownRelation(id) => write!(f, "unknown PostgreSQL relation OID {id}"),
            Self::UnresolvedToastColumn { relation, column } => write!(
                f,
                "unchanged TOAST ('u') for {relation}.{column} without cached/old tuple"
            ),
            Self::Protocol(msg) => write!(f, "pg_wal protocol error: {msg}"),
            Self::DbLog(e) => write!(f, "dblog error: {e}"),
            Self::Core(e) => write!(f, "core error: {e}"),
        }
    }
}

impl std::error::Error for PgWalError {}
impl From<DbLogError> for PgWalError { fn from(v: DbLogError) -> Self { Self::DbLog(v) } }
impl From<CoreError> for PgWalError { fn from(v: CoreError) -> Self { Self::Core(v) } }
impl From<arrow_schema::ArrowError> for PgWalError { fn from(v: arrow_schema::ArrowError) -> Self { Self::Core(CoreError::Arrow(v)) } }

/// PostgreSQL `XLogData` CopyData payload (`b'w'`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct XLogData<'a> {
    pub wal_start: u64,
    pub wal_end: u64,
    pub server_ts_us: i64,
    pub payload: &'a [u8],
}

/// PostgreSQL `PrimaryKeepalive` CopyData payload (`b'k'`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PrimaryKeepalive {
    pub wal_end: u64,
    pub server_ts_us: i64,
    pub reply_requested: bool,
}

/// Decoded server-to-client logical replication CopyData frame.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CopyDataMessage<'a> {
    XLogData(XLogData<'a>),
    PrimaryKeepalive(PrimaryKeepalive),
}

/// Client-to-server `StandbyStatusUpdate` CopyData payload (`b'r'`, 34 bytes).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct StandbyStatusUpdate {
    pub write_lsn: u64,
    pub flush_lsn: u64,
    pub apply_lsn: u64,
    pub client_ts_us: i64,
    pub reply: bool,
}

#[inline]
fn read_u64_be(b: &[u8]) -> u64 {
    u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

#[inline]
fn read_i64_be(b: &[u8]) -> i64 {
    i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// Decodes a PostgreSQL CopyData payload (`b'w'` `XLogData` or `b'k'` `PrimaryKeepalive`).
pub fn decode_copy_data(buf: &[u8]) -> Result<CopyDataMessage<'_>, PgWalError> {
    let Some(&tag) = buf.first() else {
        return Err(PgWalError::Truncated { needed: 1, remaining: 0 });
    };
    match tag {
        b'w' => {
            if buf.len() < 25 { return Err(PgWalError::Truncated { needed: 25, remaining: buf.len() }); }
            Ok(CopyDataMessage::XLogData(XLogData {
                wal_start: read_u64_be(&buf[1..9]),
                wal_end: read_u64_be(&buf[9..17]),
                server_ts_us: read_i64_be(&buf[17..25]),
                payload: &buf[25..],
            }))
        }
        b'k' => {
            if buf.len() < 18 { return Err(PgWalError::Truncated { needed: 18, remaining: buf.len() }); }
            if buf.len() != 18 {
                return Err(PgWalError::Protocol(format!("trailing {} bytes in PrimaryKeepalive frame", buf.len() - 18)));
            }
            let reply_requested = match buf[17] {
                0 => false,
                1 => true,
                other => return Err(PgWalError::InvalidBool(other)),
            };
            Ok(CopyDataMessage::PrimaryKeepalive(PrimaryKeepalive {
                wal_end: read_u64_be(&buf[1..9]),
                server_ts_us: read_i64_be(&buf[9..17]),
                reply_requested,
            }))
        }
        other => Err(PgWalError::UnexpectedTag { context: "CopyData", tag: other }),
    }
}

/// Encodes a `StandbyStatusUpdate` (`b'r'`) into its exact 34-byte big-endian wire representation.
pub fn encode_standby_status_update(status: &StandbyStatusUpdate) -> [u8; 34] {
    let mut out = [0u8; 34];
    out[0] = b'r';
    out[1..9].copy_from_slice(&status.write_lsn.to_be_bytes());
    out[9..17].copy_from_slice(&status.flush_lsn.to_be_bytes());
    out[17..25].copy_from_slice(&status.apply_lsn.to_be_bytes());
    out[25..33].copy_from_slice(&status.client_ts_us.to_be_bytes());
    out[33] = u8::from(status.reply);
    out
}

/// Decodes a 34-byte `StandbyStatusUpdate` (`b'r'`) wire frame.
pub fn decode_standby_status_update(buf: &[u8]) -> Result<StandbyStatusUpdate, PgWalError> {
    if buf.len() < 34 { return Err(PgWalError::Truncated { needed: 34, remaining: buf.len() }); }
    if buf.len() != 34 {
        return Err(PgWalError::Protocol(format!("trailing {} bytes in StandbyStatusUpdate frame", buf.len() - 34)));
    }
    if buf[0] != b'r' { return Err(PgWalError::UnexpectedTag { context: "StandbyStatusUpdate", tag: buf[0] }); }
    let reply = match buf[33] { 0 => false, 1 => true, other => return Err(PgWalError::InvalidBool(other)) };
    Ok(StandbyStatusUpdate {
        write_lsn: read_u64_be(&buf[1..9]),
        flush_lsn: read_u64_be(&buf[9..17]),
        apply_lsn: read_u64_be(&buf[17..25]),
        client_ts_us: read_i64_be(&buf[25..33]),
        reply,
    })
}

/// Encodes an `XLogData` (`b'w'`) CopyData frame (deterministic WAL test helper).
pub fn encode_xlog_data(msg: &XLogData<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(25 + msg.payload.len());
    out.push(b'w');
    out.extend_from_slice(&msg.wal_start.to_be_bytes());
    out.extend_from_slice(&msg.wal_end.to_be_bytes());
    out.extend_from_slice(&msg.server_ts_us.to_be_bytes());
    out.extend_from_slice(msg.payload);
    out
}

/// Encodes a `PrimaryKeepalive` (`b'k'`) CopyData frame (deterministic WAL test helper).
pub fn encode_primary_keepalive(msg: &PrimaryKeepalive) -> [u8; 18] {
    let mut out = [0u8; 18];
    out[0] = b'k';
    out[1..9].copy_from_slice(&msg.wal_end.to_be_bytes());
    out[9..17].copy_from_slice(&msg.server_ts_us.to_be_bytes());
    out[17] = u8::from(msg.reply_requested);
    out
}

/// Single-buffered (`256 KiB` via [`BufferedTransport`]) replication stream tracking unread bytes
/// and current `SO_RCVTIMEO` so hot-path WAL reads skip redundant `setsockopt` syscalls.
pub(crate) struct ReplicStream {
    transport: BufferedTransport,
    cur_read_timeout: Option<Duration>,
}

impl ReplicStream {
    pub(crate) fn new(transport: BufferedTransport, initial_timeout: Duration) -> Self {
        Self { transport, cur_read_timeout: Some(initial_timeout) }
    }
    #[inline] pub(crate) fn is_tls(&self) -> bool { self.transport.is_tls() }
    #[inline] pub(crate) fn buffer_len(&self) -> usize { self.transport.buffer_len() }
    pub(crate) fn ensure_read_timeout(&mut self, dur: Duration) -> io::Result<()> {
        if self.cur_read_timeout == Some(dur) {
            return Ok(());
        }
        self.transport.set_read_timeout(Some(dur))?;
        self.cur_read_timeout = Some(dur);
        record_timeout_syscall();
        Ok(())
    }
}

impl Read for ReplicStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> { self.transport.read(buf) }
}

impl Write for ReplicStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> { self.transport.write(buf) }
    fn flush(&mut self) -> io::Result<()> { self.transport.flush() }
}

#[cfg(not(test))]
#[inline]
fn record_timeout_syscall() {}

#[cfg(test)]
std::thread_local! {
    static TIMEOUT_SYSCALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
fn record_timeout_syscall() { TIMEOUT_SYSCALLS.with(|c| c.set(c.get() + 1)); }
#[cfg(test)]
pub(crate) fn reset_timeout_syscalls() { TIMEOUT_SYSCALLS.with(|c| c.set(0)); }
#[cfg(test)]
pub(crate) fn timeout_syscalls() -> usize { TIMEOUT_SYSCALLS.with(std::cell::Cell::get) }
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_roundtrip_xlog_keepalive_and_standby_status() {
        assert_eq!(pg_ts_us_to_unix_us(0), PG_EPOCH_UNIX_OFFSET_US);
        assert_eq!(unix_us_to_pg_ts_us(PG_EPOCH_UNIX_OFFSET_US), 0);

        let xlog = XLogData { wal_start: 0x100, wal_end: 0x200, server_ts_us: 123_456, payload: b"pgoutput" };
        assert_eq!(decode_copy_data(&encode_xlog_data(&xlog)).unwrap(), CopyDataMessage::XLogData(xlog));

        let ka = PrimaryKeepalive { wal_end: 0x999, server_ts_us: 987_654, reply_requested: true };
        assert_eq!(decode_copy_data(&encode_primary_keepalive(&ka)).unwrap(), CopyDataMessage::PrimaryKeepalive(ka));

        let status = StandbyStatusUpdate { write_lsn: 0x500, flush_lsn: 0x400, apply_lsn: 0x400, client_ts_us: 111, reply: false };
        let wire_r = encode_standby_status_update(&status);
        assert_eq!(decode_standby_status_update(&wire_r).unwrap(), status);
    }
}
