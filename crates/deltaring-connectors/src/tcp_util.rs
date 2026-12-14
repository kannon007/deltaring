//! Shared synchronous `TcpStream` hardening helper (`TCP_NODELAY`, non-zero read/write
//! timeouts, and OS TCP keepalive) so dropped/blackholed cables never hang workers indefinitely.

use std::io::{self, ErrorKind};
use std::net::TcpStream;
use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};

/// Default TCP keepalive idle time before sending first probe (`30s`).
pub const DEFAULT_TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
/// Default TCP keepalive probe interval (`10s`).
pub const DEFAULT_TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// Applies `TCP_NODELAY`, strict non-zero `read_timeout`/`write_timeout`, and OS TCP keepalive
/// on a synchronous [`TcpStream`]. Rejects `Duration::ZERO` timeouts (which would block forever
/// or fail inconsistently across platforms).
pub fn configure_sync_tcp(
    stream: &TcpStream,
    io_timeout: Duration,
    keepalive_idle: Duration,
    keepalive_interval: Duration,
) -> io::Result<()> {
    if io_timeout.is_zero() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "sync TCP io_timeout must be non-zero",
        ));
    }
    if keepalive_idle.is_zero() || keepalive_interval.is_zero() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "sync TCP keepalive idle and interval must be non-zero",
        ));
    }
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(io_timeout))?;
    stream.set_write_timeout(Some(io_timeout))?;
    let keepalive = TcpKeepalive::new()
        .with_time(keepalive_idle)
        .with_interval(keepalive_interval);
    #[cfg(not(target_os = "windows"))]
    let keepalive = keepalive.with_retries(3);
    SockRef::from(stream).set_tcp_keepalive(&keepalive)?;
    Ok(())
}
