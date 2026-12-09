//! Bounded async PostgreSQL v3 Wire TCP server (`#[cfg(feature = "flight")]`).

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;

use super::{
    decode_frontend_message, decode_startup_or_ssl, encode_error_response, encode_ssl_reject,
    encode_startup_ok, ControlPlaneCatalog, PgStartupPacket, PgWireSession, MAX_PG_FRAME_BYTES,
};

pub const DEFAULT_MAX_PG_CONNECTIONS: usize = 256;
pub const DEFAULT_PG_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
pub const DEFAULT_PG_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Copy, Clone, Debug)]
pub struct PgServerLimits {
    pub max_connections: usize,
    pub idle_timeout: Duration,
    pub write_timeout: Duration,
}

impl Default for PgServerLimits {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_MAX_PG_CONNECTIONS,
            idle_timeout: DEFAULT_PG_IDLE_TIMEOUT,
            write_timeout: DEFAULT_PG_WRITE_TIMEOUT,
        }
    }
}

async fn write_and_flush(stream: &mut TcpStream, data: &[u8], timeout: Duration) -> bool {
    if data.is_empty() {
        return true;
    }
    tokio::time::timeout(timeout, async {
        stream.write_all(data).await?;
        stream.flush().await
    })
    .await
    .is_ok_and(|res| res.is_ok())
}

async fn read_into_buf(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    tmp: &mut [u8],
    idle_timeout: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    let read_res = tokio::select! {
        changed = shutdown.changed() => {
            let _ = changed;
            return false;
        }
        res = tokio::time::timeout(idle_timeout, stream.read(tmp)) => res,
    };
    let Ok(Ok(n)) = read_res else {
        return false;
    };
    if n == 0 || buf.len().saturating_add(n) > MAX_PG_FRAME_BYTES.saturating_add(tmp.len()) {
        return false;
    }
    buf.extend_from_slice(&tmp[..n]);
    true
}

async fn handle_pg_connection(
    mut stream: TcpStream,
    catalog: ControlPlaneCatalog,
    limits: PgServerLimits,
    mut shutdown: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let mut buf = Vec::with_capacity(4096);
    let mut out = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let mut seen_ssl = false;

    loop {
        match decode_startup_or_ssl(&buf) {
            Ok(Some((PgStartupPacket::SslRequest, n))) => {
                buf.drain(..n);
                if seen_ssl {
                    return;
                }
                seen_ssl = true;
                out.clear();
                encode_ssl_reject(&mut out);
                if !write_and_flush(&mut stream, &out, limits.write_timeout).await {
                    return;
                }
            }
            Ok(Some((PgStartupPacket::Startup { .. }, n))) => {
                buf.drain(..n);
                out.clear();
                encode_startup_ok(&mut out);
                if !write_and_flush(&mut stream, &out, limits.write_timeout).await {
                    return;
                }
                break;
            }
            Ok(None) => {
                if !read_into_buf(&mut stream, &mut buf, &mut tmp, limits.idle_timeout, &mut shutdown).await {
                    return;
                }
            }
            Err(e) => {
                out.clear();
                encode_error_response("08P01", &e.to_string(), &mut out);
                let _ = write_and_flush(&mut stream, &out, limits.write_timeout).await;
                return;
            }
        }
    }

    let mut sess = PgWireSession::new();
    loop {
        loop {
            match decode_frontend_message(&buf) {
                Ok(Some((msg, n))) => {
                    buf.drain(..n);
                    out.clear();
                    let term = sess.handle_message(msg, &catalog, &mut out);
                    if !write_and_flush(&mut stream, &out, limits.write_timeout).await {
                        return;
                    }
                    if term {
                        return;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    out.clear();
                    encode_error_response("08P01", &e.to_string(), &mut out);
                    let _ = write_and_flush(&mut stream, &out, limits.write_timeout).await;
                    return;
                }
            }
        }
        if !read_into_buf(&mut stream, &mut buf, &mut tmp, limits.idle_timeout, &mut shutdown).await {
            return;
        }
    }
}

/// Serves PostgreSQL v3 Wire connections with bounded concurrency, timeouts, and graceful shutdown.
pub async fn serve_pg_wire_with_shutdown(
    listener: TcpListener,
    catalog: ControlPlaneCatalog,
    limits: PgServerLimits,
    mut shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let sem = Arc::new(Semaphore::new(limits.max_connections));
    let mut tasks = JoinSet::new();

    loop {
        while tasks.try_join_next().is_some() {}
        if *shutdown.borrow() {
            break;
        }
        let accept_res = tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            res = listener.accept() => res,
        };
        let (stream, _) = match accept_res {
            Ok(pair) => pair,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::Interrupted
                        | std::io::ErrorKind::WouldBlock
                ) =>
            {
                continue;
            }
            Err(err) => {
                let _ = tokio::time::timeout(limits.write_timeout, async {
                    while tasks.join_next().await.is_some() {}
                })
                .await;
                tasks.abort_all();
                return Err(err);
            }
        };

        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
            let _ = stream.set_nodelay(true);
            let mut err_buf = Vec::new();
            encode_error_response("53300", "too many connections", &mut err_buf);
            let _ = stream.try_write(&err_buf);
            drop(stream);
            continue;
        };

        let cat = catalog.clone();
        let conn_shutdown = shutdown.clone();
        tasks.spawn(async move {
            let _permit = permit;
            handle_pg_connection(stream, cat, limits, conn_shutdown).await;
        });
    }

    if tokio::time::timeout(limits.write_timeout, async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
    }
    Ok(())
}

/// Serves PostgreSQL v3 Wire connections with default limits until the listener errors.
pub async fn serve_pg_wire(
    listener: TcpListener,
    catalog: ControlPlaneCatalog,
) -> std::io::Result<()> {
    let (_tx, rx) = watch::channel(false);
    serve_pg_wire_with_shutdown(listener, catalog, PgServerLimits::default(), rx).await
}
