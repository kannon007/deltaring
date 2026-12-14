//! Transient Error Classification & Deterministic Hash-Jittered Exponential Backoff (`B2.3`).

use std::io::ErrorKind;
use std::time::Duration;

use deltaring_core::deterministic_hash64;

use crate::job::JobControlSignals;
use crate::model::ConnectorError;

const NON_TRANSIENT_HINTS: &[&str] = &[
    "authentication failed",
    "password authentication",
    "access denied",
    "permission denied",
    "privilege",
    "does not exist",
    "not found",
    "binlog_purged",
    "purged binary logs",
    "has purged required binary logs",
    "iron ledger",
    "checksum mismatch",
    "corrupt",
    "invalid job",
    "pipeline_id mismatch",
    "unsupported",
    "schema conflict",
    "not a member of publication",
    "replica identity",
    "binlog_format must be",
    "binlog_row_image must be",
    "already running",
];

const TRANSIENT_HINTS: &[&str] = &[
    "connection reset",
    "connection refused",
    "connection aborted",
    "broken pipe",
    "timed out",
    "timeout",
    "unexpected eof",
    "eof",
    "server has gone away",
    "lost connection",
    "deadlock",
    "lock wait timeout",
    "serialization failure",
    "40001",
    "40p01",
    "57p01",
    "57p02",
    "57p03",
    "1205",
    "1213",
    "2006",
    "2013",
    "http 429",
    "http 502",
    "http 503",
    "http 504",
    "too_many_tasks",
    "service unavailable",
    "temporarily unavailable",
    "try again",
    "would block",
    "sidecar rpc timed out",
];

/// Classifies whether `err` is a transient network/overload/failover fault eligible for
/// in-process jittered backoff reconnect vs a permanent config/auth/data-integrity fault.
pub fn is_transient_error(err: &ConnectorError) -> bool {
    match err {
        ConnectorError::InvalidInput(_)
        | ConnectorError::PreflightRejected(_)
        | ConnectorError::Core(_)
        | ConnectorError::Arrow(_) => false,
        ConnectorError::Io(io_err) => matches!(
            io_err.kind(),
            ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionRefused
                | ErrorKind::BrokenPipe
                | ErrorKind::TimedOut
                | ErrorKind::WouldBlock
                | ErrorKind::Interrupted
                | ErrorKind::UnexpectedEof
                | ErrorKind::NotConnected
                | ErrorKind::AddrNotAvailable
        ),
        ConnectorError::Transport(msg) => {
            let lower = msg.to_ascii_lowercase();
            if NON_TRANSIENT_HINTS.iter().any(|h| lower.contains(h)) {
                return false;
            }
            true
        }
        ConnectorError::Protocol(msg) => {
            let lower = msg.to_ascii_lowercase();
            if NON_TRANSIENT_HINTS.iter().any(|h| lower.contains(h)) {
                return false;
            }
            TRANSIENT_HINTS.iter().any(|h| lower.contains(h))
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl RetryPolicy {
    pub fn new(max_attempts: u32, initial_backoff_ms: u64, max_backoff_ms: u64) -> Self {
        let init = initial_backoff_ms.max(1);
        Self { max_attempts, initial_backoff_ms: init, max_backoff_ms: max_backoff_ms.max(init) }
    }

    /// Computes equal-jittered exponential backoff in `[base/2, base]` without external RNG crates.
    pub fn backoff_for_attempt(&self, attempt_zero_based: u32, seed: u64) -> Duration {
        let shift = attempt_zero_based.min(16);
        let exp = self.initial_backoff_ms.saturating_mul(1u64 << shift);
        let base = exp.min(self.max_backoff_ms);
        let half = (base / 2).max(1);
        let mut buf = [0u8; 20];
        buf[0..8].copy_from_slice(&seed.to_le_bytes());
        buf[8..12].copy_from_slice(&attempt_zero_based.to_le_bytes());
        buf[12..20].copy_from_slice(&(std::process::id() as u64).to_le_bytes());
        let h = deterministic_hash64(&buf);
        let jitter = h % half;
        Duration::from_millis(half.saturating_add(jitter).min(self.max_backoff_ms))
    }
}

/// Sleeps for `dur` in `<= 50ms` slices, returning `Ok(true)` immediately if shutdown is requested.
pub fn sleep_interruptible(dur: Duration, signals: &JobControlSignals) -> Result<bool, ConnectorError> {
    let mut rem = dur;
    while !rem.is_zero() {
        if signals.poll_shutdown()? {
            return Ok(true);
        }
        let step = rem.min(Duration::from_millis(50));
        std::thread::sleep(step);
        rem = rem.saturating_sub(step);
    }
    Ok(false)
}
