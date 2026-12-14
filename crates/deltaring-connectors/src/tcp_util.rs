//! Shared synchronous `TcpStream` dual-stack connect and hardening helpers (`TCP_NODELAY`,
//! non-zero read/write timeouts, and OS TCP keepalive) so dropped/blackholed cables never hang.

use std::io::{self, ErrorKind};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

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

/// Splits `"host:port"` or `"[::1]:port"` into `(unbracketed_host, port)`, using `default_port`
/// when no explicit port suffix is present.
pub fn split_host_port(addr: &str, default_port: u16) -> io::Result<(String, u16)> {
    let trimmed = addr.trim();
    if trimmed.is_empty() {
        return Err(io::Error::new(ErrorKind::InvalidInput, "empty TCP host:port address"));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidInput, format!("unclosed IPv6 address '{addr}'"))
        })?;
        let port = match after.strip_prefix(':') {
            Some(ps) => ps.parse::<u16>().map_err(|_| {
                io::Error::new(ErrorKind::InvalidInput, format!("invalid port '{ps}' in '{addr}'"))
            })?,
            None if after.is_empty() => default_port,
            None => {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    format!("invalid IPv6 suffix '{after}' in '{addr}'"),
                ))
            }
        };
        if host.is_empty() {
            return Err(io::Error::new(ErrorKind::InvalidInput, format!("empty host in '{addr}'")));
        }
        return Ok((host.to_string(), port));
    }
    if let Some((h, ps)) = trimmed.rsplit_once(':') {
        if !h.contains(':') {
            let port = ps.parse::<u16>().map_err(|_| {
                io::Error::new(ErrorKind::InvalidInput, format!("invalid port '{ps}' in '{addr}'"))
            })?;
            if h.is_empty() {
                return Err(io::Error::new(ErrorKind::InvalidInput, format!("empty host in '{addr}'")));
            }
            return Ok((h.to_string(), port));
        }
    }
    Ok((trimmed.to_string(), default_port))
}

/// Resolves `host:port` across all returned IPv4/IPv6 addresses (dual-stack fallback), connects
/// within `connect_timeout`, and hardens the socket via [`configure_sync_tcp`].
pub fn connect_sync_tcp(
    host: &str,
    port: u16,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> io::Result<TcpStream> {
    if connect_timeout.is_zero() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "sync TCP connect_timeout must be non-zero",
        ));
    }
    if io_timeout.is_zero() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "sync TCP io_timeout must be non-zero",
        ));
    }
    let clean_host = host.trim().trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<_> = (clean_host, port).to_socket_addrs()?.collect();
    if addrs.is_empty() {
        return Err(io::Error::new(
            ErrorKind::AddrNotAvailable,
            format!("no socket addresses resolved for {clean_host}:{port}"),
        ));
    }
    let deadline = Instant::now() + connect_timeout;
    let mut last_err: Option<io::Error> = None;
    for (idx, addr) in addrs.iter().enumerate() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(last_err.unwrap_or_else(|| {
                io::Error::new(
                    ErrorKind::TimedOut,
                    format!("TCP connect to {clean_host}:{port} timed out"),
                )
            }));
        }
        // Divide budget fairly across multiple resolved addresses if earlier ones hang.
        let left = (addrs.len() - idx) as u32;
        let attempt_timeout = (remaining / left).max(Duration::from_millis(50)).min(remaining);
        match TcpStream::connect_timeout(addr, attempt_timeout) {
            Ok(stream) => {
                configure_sync_tcp(
                    &stream,
                    io_timeout,
                    DEFAULT_TCP_KEEPALIVE_IDLE,
                    DEFAULT_TCP_KEEPALIVE_INTERVAL,
                )?;
                return Ok(stream);
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        io::Error::other(format!("TCP connect to {clean_host}:{port} failed"))
    }))
}
