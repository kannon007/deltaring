//! Async Tokio PG Wire v3 TCP gateway and Arrow Flight Mesh control plane (`control-plane` feature).

use deltaring_gateway::flight_mesh::{serve_flight_mesh_with_shutdown, DeltaFlightNode};
use deltaring_gateway::pgwire_srv::server::{serve_pg_wire_with_shutdown, PgServerLimits};
use deltaring_gateway::pgwire_srv::ControlPlaneCatalog;
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

/// Runs PG Wire and/or Arrow Flight Mesh servers with coordinated graceful shutdown.
pub async fn run_control_plane_with_shutdown(
    pg_listener: Option<TcpListener>,
    flight_listener: Option<TcpListener>,
    catalog: ControlPlaneCatalog,
    shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    match (pg_listener, flight_listener) {
        (None, None) => Ok(()),
        (Some(pg), None) => serve_pg_wire_with_shutdown(
            pg,
            catalog,
            PgServerLimits::default(),
            shutdown,
        )
        .await
        .map_err(|e| e.to_string()),
        (None, Some(fl)) => serve_flight_mesh_with_shutdown(
            fl,
            DeltaFlightNode::new(0, catalog),
            wait_for_shutdown(shutdown),
        )
        .await
        .map_err(|e| e.to_string()),
        (Some(pg), Some(fl)) => {
            let pg_fut = serve_pg_wire_with_shutdown(
                pg,
                catalog.clone(),
                PgServerLimits::default(),
                shutdown.clone(),
            );
            let fl_fut = serve_flight_mesh_with_shutdown(
                fl,
                DeltaFlightNode::new(0, catalog),
                wait_for_shutdown(shutdown.clone()),
            );
            tokio::pin!(pg_fut);
            tokio::pin!(fl_fut);
            tokio::select! {
                res = &mut pg_fut => {
                    res.map_err(|e| e.to_string())?;
                    if *shutdown.borrow() || shutdown.has_changed().is_err() {
                        fl_fut.await.map_err(|e| e.to_string())?;
                        Ok(())
                    } else {
                        Err("control-plane server exited unexpectedly".into())
                    }
                }
                res = &mut fl_fut => {
                    res.map_err(|e| e.to_string())?;
                    if *shutdown.borrow() || shutdown.has_changed().is_err() {
                        pg_fut.await.map_err(|e| e.to_string())?;
                        Ok(())
                    } else {
                        Err("control-plane server exited unexpectedly".into())
                    }
                }
            }
        }
    }
}

async fn bind_listener(addr: Option<String>, label: &str) -> Result<Option<TcpListener>, String> {
    let Some(addr) = addr else {
        return Ok(None);
    };
    let listener = TcpListener::bind(&addr)
        .await
        .map_err(|e| format!("bind {label} {addr}: {e}"))?;
    let local = listener.local_addr().map_err(|e| e.to_string())?;
    println!("deltaringd {label} listening on {local}");
    Ok(Some(listener))
}

/// CLI entrypoint for `--serve-pg <addr>` and/or `--serve-flight <addr>`.
pub fn run_control_plane_cli(
    pg_addr: Option<String>,
    flight_addr: Option<String>,
) -> Result<(), String> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(async move {
        let catalog = ControlPlaneCatalog::new();
        let pg_listener = bind_listener(pg_addr, "PG Wire v3").await?;
        let flight_listener = bind_listener(flight_addr, "Arrow Flight Mesh").await?;
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(true);
        });
        run_control_plane_with_shutdown(pg_listener, flight_listener, catalog, rx).await
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;

    use deltaring_gateway::flight_mesh::{FlightShuffleClient, ACTION_CREATE_PIPELINE};
    use deltaring_gateway::pgwire_srv::{PG_PROTOCOL_V3, PG_SSL_REQUEST_CODE};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn encode_pg_ssl_request() -> [u8; 8] {
        let mut out = [0u8; 8];
        out[0..4].copy_from_slice(&8u32.to_be_bytes());
        out[4..8].copy_from_slice(&PG_SSL_REQUEST_CODE.to_be_bytes());
        out
    }

    fn encode_pg_startup() -> Vec<u8> {
        let body_tail = b"user\0deltaring\0\0";
        let len = (4 + 4 + body_tail.len()) as u32;
        let mut out = Vec::with_capacity(len as usize);
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
        out.extend_from_slice(body_tail);
        out
    }

    fn encode_pg_query(sql: &str) -> Vec<u8> {
        let len = (4 + sql.len() + 1) as u32;
        let mut out = Vec::with_capacity(1 + len as usize);
        out.push(b'Q');
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(sql.as_bytes());
        out.push(0);
        out
    }

    fn encode_pg_terminate() -> [u8; 5] {
        [b'X', 0, 0, 0, 4]
    }

    async fn read_until_ready(stream: &mut TcpStream) -> Vec<u8> {
        let mut acc = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut tmp))
                .await
                .expect("read_until_ready timed out")
                .expect("read_until_ready io error");
            assert!(n > 0, "unexpected EOF before ReadyForQuery (got {:?})", acc);
            acc.extend_from_slice(&tmp[..n]);
            if acc.windows(6).any(|w| w == [b'Z', 0, 0, 0, 5, b'I']) {
                return acc;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn control_plane_pg_and_flight_query_then_graceful_shutdown() {
        let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pg_addr = pg_listener.local_addr().unwrap();
        let fl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fl_addr = fl_listener.local_addr().unwrap();

        let catalog = ControlPlaneCatalog::new();
        let (tx, rx) = watch::channel(false);

        let srv = tokio::spawn(run_control_plane_with_shutdown(
            Some(pg_listener),
            Some(fl_listener),
            catalog.clone(),
            rx,
        ));

        // 1. Create a pipeline over live Arrow Flight Mesh action:
        let mut endpoints = BTreeMap::new();
        endpoints.insert(0, format!("http://{fl_addr}"));
        let mut flight_client = FlightShuffleClient::connect(endpoints).await.unwrap();
        let payload = br#"{"name":"p4_live_pipe","sql_or_spec":"SELECT 1"}"#.to_vec();
        let action_resp = flight_client
            .do_action(0, ACTION_CREATE_PIPELINE, payload)
            .await
            .unwrap();
        assert_eq!(action_resp.len(), 1);

        // 2. Query SHOW PIPELINES over live PG Wire v3 TCP gateway:
        let mut client = TcpStream::connect(pg_addr).await.unwrap();
        client.write_all(&encode_pg_startup()).await.unwrap();
        let startup_resp = read_until_ready(&mut client).await;
        assert_eq!(startup_resp[0], b'R');

        client.write_all(&encode_pg_query("SHOW PIPELINES")).await.unwrap();
        let query_resp = read_until_ready(&mut client).await;
        let body = String::from_utf8_lossy(&query_resp);
        assert!(body.contains("p4_live_pipe"), "expected pipeline in PG response, got {body:?}");

        client.write_all(&encode_pg_terminate()).await.unwrap();
        drop(client);
        drop(flight_client);

        // 3. Trigger graceful shutdown and confirm Ok(()):
        tx.send(true).unwrap();
        let res = tokio::time::timeout(Duration::from_secs(5), srv)
            .await
            .expect("control plane shutdown timed out")
            .unwrap();
        assert_eq!(res, Ok(()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pg_wire_idle_connection_times_out_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let catalog = ControlPlaneCatalog::new();
        let (tx, rx) = watch::channel(false);

        let limits = PgServerLimits {
            max_connections: 4,
            idle_timeout: Duration::from_millis(80),
            write_timeout: Duration::from_secs(2),
        };
        let srv = tokio::spawn(serve_pg_wire_with_shutdown(listener, catalog, limits, rx));

        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 64];
        let read_res = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
            .await
            .expect("idle client should be closed by server timeout");
        assert_eq!(read_res.unwrap(), 0, "expected clean EOF on idle timeout");

        tx.send(true).unwrap();
        let srv_res = tokio::time::timeout(Duration::from_secs(2), srv)
            .await
            .expect("pg server shutdown timed out")
            .unwrap();
        assert!(srv_res.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pg_wire_max_connections_rejects_53300_and_recovers_after_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let catalog = ControlPlaneCatalog::new();
        let (tx, rx) = watch::channel(false);

        let limits = PgServerLimits {
            max_connections: 1,
            idle_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(2),
        };
        let srv = tokio::spawn(serve_pg_wire_with_shutdown(listener, catalog, limits, rx));

        // 1. First client holds the sole connection permit.
        let mut c1 = TcpStream::connect(addr).await.unwrap();
        c1.write_all(&encode_pg_startup()).await.unwrap();
        let r1 = read_until_ready(&mut c1).await;
        assert_eq!(r1[0], b'R');

        // 2. Second client must be rejected immediately with SQLSTATE 53300.
        let mut c2 = TcpStream::connect(addr).await.unwrap();
        let mut err_bytes = Vec::new();
        let mut tmp = [0u8; 256];
        loop {
            let n = tokio::time::timeout(Duration::from_secs(2), c2.read(&mut tmp))
                .await
                .expect("c2 rejection read timed out")
                .expect("c2 read error");
            if n == 0 {
                break;
            }
            err_bytes.extend_from_slice(&tmp[..n]);
        }
        assert!(
            err_bytes.first() == Some(&b'E') && String::from_utf8_lossy(&err_bytes).contains("53300"),
            "expected 53300 ErrorResponse, got {:?}",
            String::from_utf8_lossy(&err_bytes)
        );

        // 3. Disconnect first client and confirm permit recovery for a third client.
        c1.write_all(&encode_pg_terminate()).await.unwrap();
        let mut eof_buf = [0u8; 16];
        let _ = tokio::time::timeout(Duration::from_secs(2), c1.read(&mut eof_buf)).await;
        drop(c1);

        let mut recovered = false;
        for _ in 0..20 {
            let mut c3 = TcpStream::connect(addr).await.unwrap();
            if c3.write_all(&encode_pg_startup()).await.is_ok() {
                let mut acc = Vec::new();
                let mut buf = [0u8; 256];
                while let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(500), c3.read(&mut buf)).await {
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&buf[..n]);
                    if acc.windows(6).any(|w| w == [b'Z', 0, 0, 0, 5, b'I']) {
                        assert_eq!(acc[0], b'R');
                        let _ = c3.write_all(&encode_pg_terminate()).await;
                        recovered = true;
                        break;
                    }
                }
            }
            if recovered {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(recovered, "semaphore permit did not recover after first client disconnected");

        tx.send(true).unwrap();
        let srv_res = tokio::time::timeout(Duration::from_secs(2), srv)
            .await
            .expect("pg server shutdown timed out")
            .unwrap();
        assert!(srv_res.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pg_wire_ssl_request_negotiates_n_then_startup_ready() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let catalog = ControlPlaneCatalog::new();
        let (tx, rx) = watch::channel(false);

        let srv = tokio::spawn(serve_pg_wire_with_shutdown(
            listener,
            catalog,
            PgServerLimits::default(),
            rx,
        ));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&encode_pg_ssl_request()).await.unwrap();
        let mut ssl_reply = [0u8; 1];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut ssl_reply))
            .await
            .expect("ssl reply timed out")
            .expect("ssl reply io error");
        assert_eq!(ssl_reply, [b'N']);

        client.write_all(&encode_pg_startup()).await.unwrap();
        let startup_resp = read_until_ready(&mut client).await;
        assert_eq!(startup_resp[0], b'R');

        client.write_all(&encode_pg_terminate()).await.unwrap();
        drop(client);

        tx.send(true).unwrap();
        let srv_res = tokio::time::timeout(Duration::from_secs(2), srv)
            .await
            .expect("pg server shutdown timed out")
            .unwrap();
        assert!(srv_res.is_ok());
    }
}
