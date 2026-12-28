//! Pure Safe-Rust Synchronous HTTP Server (`/metrics`, `/healthz`, `/readyz`) — Zero `tokio`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::job::status::{JobRunState, JobStatus};
use crate::model::ConnectorError;

const MAX_HTTP_REQ_BYTES: usize = 4096;
const MAX_ACTIVE_HTTP_CONNS: usize = 16;
const METRICS_WORKERS: usize = 4;
const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(1);
const RESP_503: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";

struct ConnGuard(Arc<AtomicUsize>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

fn send_503_nonblocking(mut s: TcpStream) {
    let _ = s.set_nonblocking(true);
    let _ = s.write_all(RESP_503);
}

/// Live handle to the dedicated sync HTTP `/metrics` + `/healthz` + `/readyz` server pool.
pub struct MetricsHttpServer {
    local_addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
}

impl MetricsHttpServer {
    pub fn start(
        bind_addr: &str,
        shared_status: Arc<RwLock<JobStatus>>,
    ) -> Result<Self, ConnectorError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            ConnectorError::Transport(format!("bind metrics HTTP listener '{bind_addr}': {e}"))
        })?;
        let local_addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::sync_channel::<(TcpStream, ConnGuard)>(MAX_ACTIVE_HTTP_CONNS);
        let active = Arc::new(AtomicUsize::new(0));
        let rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::with_capacity(METRICS_WORKERS);
        for _ in 0..METRICS_WORKERS {
            let rx_w = Arc::clone(&rx);
            let st_w = Arc::clone(&shared_status);
            workers.push(
                thread::Builder::new()
                    .name("deltaring-metrics-worker".into())
                    .spawn(move || worker_loop(rx_w, st_w))
                    .map_err(|e| ConnectorError::Transport(format!("spawn metrics worker: {e}")))?,
            );
        }
        let stop_bg = Arc::clone(&stop);
        let handle = match thread::Builder::new()
            .name("deltaring-metrics-http".into())
            .spawn(move || serve_loop(listener, tx, active, stop_bg))
        {
            Ok(h) => h,
            Err(e) => {
                drop(rx);
                for w in workers {
                    let _ = w.join();
                }
                return Err(ConnectorError::Transport(format!("spawn metrics thread: {e}")));
            }
        };
        Ok(Self { local_addr, stop, handle: Some(handle), workers })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

impl Drop for MetricsHttpServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn serve_loop(
    listener: TcpListener,
    tx: SyncSender<(TcpStream, ConnGuard)>,
    active: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
) {
    while !stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let prev = active.fetch_add(1, Ordering::AcqRel);
                let guard = ConnGuard(Arc::clone(&active));
                if prev >= MAX_ACTIVE_HTTP_CONNS {
                    drop(guard);
                    send_503_nonblocking(stream);
                    continue;
                }
                match tx.try_send((stream, guard)) {
                    Ok(()) => {}
                    Err(TrySendError::Full((s, g))) => {
                        drop(g);
                        send_503_nonblocking(s);
                    }
                    Err(TrySendError::Disconnected(_)) => break,
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => thread::sleep(Duration::from_millis(50)),
        }
    }
}

fn worker_loop(rx: Arc<Mutex<Receiver<(TcpStream, ConnGuard)>>>, status: Arc<RwLock<JobStatus>>) {
    loop {
        let (stream, _guard) = match rx.lock().unwrap_or_else(|e| e.into_inner()).recv() {
            Ok(pair) => pair,
            Err(_) => break,
        };
        handle_conn(stream, &status);
    }
}

fn handle_conn(mut stream: TcpStream, status: &Arc<RwLock<JobStatus>>) {
    let deadline = Instant::now() + HTTP_IO_TIMEOUT;
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_write_timeout(Some(HTTP_IO_TIMEOUT));

    let mut buf = [0u8; MAX_HTTP_REQ_BYTES];
    let mut filled = 0usize;
    while filled < buf.len() {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return;
        }
        let _ = stream.set_read_timeout(Some(rem));
        match stream.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => {
                filled += n;
                if buf[..filled].contains(&b'\n') {
                    break;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return,
        }
    }
    if filled == 0 {
        return;
    }
    let req_line = std::str::from_utf8(&buf[..filled])
        .unwrap_or("")
        .lines()
        .next()
        .unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");

    let (code, ctype, body) = if method != "GET" && method != "HEAD" {
        ("405 Method Not Allowed", "text/plain; charset=utf-8", "method not allowed\n".to_string())
    } else {
        let snap = status.read().map(|g| g.clone()).unwrap_or_else(|p| p.into_inner().clone());
        match path {
            "/metrics" => (
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                render_prometheus_metrics(&snap),
            ),
            "/healthz" => {
                let ok = snap.state != JobRunState::Failed;
                let st = if ok { "200 OK" } else { "503 Service Unavailable" };
                let j = format!(
                    "{{\"status\":\"{}\",\"job\":{},\"state\":\"{:?}\",\"committed_epoch\":{}}}\n",
                    if ok { "ok" } else { "unhealthy" },
                    serde_json::to_string(&snap.job_name).unwrap_or_else(|_| "\"\"".into()),
                    snap.state,
                    snap.committed_epoch
                );
                (st, "application/json", j)
            }
            "/readyz" => {
                let ready = matches!(
                    snap.state,
                    JobRunState::Streaming | JobRunState::Backfilling | JobRunState::Completed
                );
                let st = if ready { "200 OK" } else { "503 Service Unavailable" };
                let j = format!(
                    "{{\"ready\":{},\"state\":\"{:?}\",\"active_tables\":{},\"quarantined_tables\":{}}}\n",
                    ready, snap.state, snap.active_tables.len(), snap.quarantined_tables.len()
                );
                (st, "application/json", j)
            }
            _ => ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_string()),
        }
    };

    let body_bytes = body.as_bytes();
    let header = format!(
        "HTTP/1.1 {code}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body_bytes.len()
    );
    let _ = stream.write_all(header.as_bytes());
    if method != "HEAD" {
        let _ = stream.write_all(body_bytes);
    }
    let _ = stream.flush();
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

pub fn render_prometheus_metrics(s: &JobStatus) -> String {
    let job = escape_prom_label(&s.job_name);
    let mode = escape_prom_label(&s.read_mode);
    let up = u8::from(!matches!(s.state, JobRunState::Failed));
    let lag = s.last_event_lag_ms.unwrap_or(0);
    let t = &s.stage_timings.total;
    let cm = &s.checkpoint_mirror;
    let cm_lag = u8::from(cm.mirror_lagging);
    format!(
        "# TYPE deltaring_job_up gauge\n\
         deltaring_job_up{{job=\"{job}\",mode=\"{mode}\"}} {up}\n\
         # TYPE deltaring_committed_epoch counter\n\
         deltaring_committed_epoch{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_source_rows_total counter\n\
         deltaring_source_rows_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_synthesized_rows_total counter\n\
         deltaring_synthesized_rows_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_sink_committed_rows_total counter\n\
         deltaring_sink_committed_rows_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_filtered_rows_total counter\n\
         deltaring_filtered_rows_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_aux_dlq_rows_total counter\n\
         deltaring_aux_dlq_rows_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_active_tables gauge\n\
         deltaring_active_tables{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_quarantined_tables gauge\n\
         deltaring_quarantined_tables{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_backfilling_tables gauge\n\
         deltaring_backfilling_tables{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_reconnect_total counter\n\
         deltaring_reconnect_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_wasm_generation gauge\n\
         deltaring_wasm_generation{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_reload_generation counter\n\
         deltaring_reload_generation{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_event_lag_ms gauge\n\
         deltaring_event_lag_ms{{job=\"{job}\"}} {lag}\n\
         # TYPE deltaring_process_rss_bytes gauge\n\
         deltaring_process_rss_bytes{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_process_rss_limit_bytes gauge\n\
         deltaring_process_rss_limit_bytes{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_disk_free_bytes gauge\n\
         deltaring_disk_free_bytes{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_last_checkpoint_unix_ms gauge\n\
         deltaring_last_checkpoint_unix_ms{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_stage_duration_microseconds_total counter\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"source_decode\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"voq_dequeue\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"ring_compute\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"lowering\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"fingerprint\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"sink_prepare\"}} {}\n\
         deltaring_stage_duration_microseconds_total{{job=\"{job}\",stage=\"commit_ack\"}} {}\n\
         # TYPE deltaring_stage_epochs_timed_total counter\n\
         deltaring_stage_epochs_timed_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_checkpoint_repairs_total counter\n\
         deltaring_checkpoint_repairs_total{{job=\"{job}\"}} {}\n\
         # TYPE deltaring_checkpoint_mirror_lagging gauge\n\
         deltaring_checkpoint_mirror_lagging{{job=\"{job}\"}} {cm_lag}\n\
         # TYPE deltaring_checkpoint_mirror_write_errors_total counter\n\
         deltaring_checkpoint_mirror_write_errors_total{{job=\"{job}\"}} {}\n",
        s.committed_epoch,
        s.iron_ledger.source_rows,
        s.iron_ledger.synthesized_rows,
        s.iron_ledger.sink_committed_rows,
        s.iron_ledger.filtered_rows,
        s.iron_ledger.aux_dlq_rows,
        s.active_tables.len(),
        s.quarantined_tables.len(),
        s.backfilling_tables.len(),
        s.reconnect_count,
        s.wasm_generation,
        s.reload_generation,
        s.rss_bytes,
        s.rss_limit_bytes,
        s.disk_free_bytes.unwrap_or(0),
        s.updated_at_unix_ms,
        t.source_decode_us,
        t.voq_dequeue_us,
        t.ring_compute_us,
        t.lowering_us,
        t.fingerprint_us,
        t.sink_prepare_us,
        t.commit_ack_us,
        t.epochs_timed,
        cm.checkpoint_repairs_total,
        cm.mirror_write_errors_total,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_status() -> Arc<RwLock<JobStatus>> {
        Arc::new(RwLock::new(JobStatus::new(
            "r6-metrics".into(),
            1,
            "cdc_only",
            JobRunState::Streaming,
        )))
    }

    #[test]
    fn r6_pe_4_handles_split_request_line_and_joins_workers_on_shutdown() {
        let srv = MetricsHttpServer::start("127.0.0.1:0", test_status()).unwrap();
        let addr = srv.local_addr();
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(b"G").unwrap();
        s.flush().unwrap();
        thread::sleep(Duration::from_millis(30));
        s.write_all(b"ET /metrics HTTP/1.1\r\n\r\n").unwrap();
        s.flush().unwrap();
        let mut resp = String::new();
        s.read_to_string(&mut resp).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "unexpected resp: {resp}");
        assert!(resp.contains("deltaring_job_up{job=\"r6-metrics\""), "missing metric: {resp}");
        srv.shutdown();
    }

    #[test]
    fn r6_pe_4_returns_nonblocking_503_under_saturation() {
        let srv = MetricsHttpServer::start("127.0.0.1:0", test_status()).unwrap();
        let addr = srv.local_addr();
        // Occupy all MAX_ACTIVE_HTTP_CONNS slots (workers + bounded queue) with incomplete requests.
        let mut holders = Vec::new();
        for _ in 0..MAX_ACTIVE_HTTP_CONNS {
            let mut s = TcpStream::connect(addr).unwrap();
            let _ = s.write_all(b"GET");
            holders.push(s);
        }
        let mut got_503 = false;
        for _ in 0..8 {
            let mut probe = TcpStream::connect(addr).unwrap();
            probe.set_read_timeout(Some(Duration::from_millis(400))).unwrap();
            let mut buf = [0u8; 256];
            if let Ok(n) = probe.read(&mut buf) {
                if std::str::from_utf8(&buf[..n]).unwrap_or("").contains("503 Service Unavailable") {
                    got_503 = true;
                    break;
                }
            }
            holders.push(probe);
        }
        assert!(got_503, "expected non-blocking 503 under worker+queue saturation");
        drop(holders);
        srv.shutdown();
    }
}
