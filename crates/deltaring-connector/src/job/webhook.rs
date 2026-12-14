//! Non-Blocking Pure-Rust Sync HTTP/1.1 Anomaly Webhook Dispatcher (Zero `tokio`, Zero TLS).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::job::config_ext::ObservabilityConfig;
use crate::job::status::JobStatus;

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookEventKind {
    Quarantine,
    DlqSpike,
    LagExceeded,
    Backpressure,
}

#[derive(Clone, Debug, Serialize)]
struct WebhookPayload {
    event: WebhookEventKind,
    job: String,
    pipeline_id: u32,
    detail: String,
    committed_epoch: u64,
    aux_dlq_rows: u64,
    quarantined_tables: Vec<String>,
    ts_unix_ms: u64,
}

/// Bounded fire-and-forget webhook dispatcher with per-event cooldown so a dead alert
/// receiver never blocks or crashes the sync loop.
pub struct WebhookDispatcher {
    tx: Option<SyncSender<WebhookPayload>>,
    handle: Option<JoinHandle<()>>,
    cooldown: Duration,
    last_sent: BTreeMap<WebhookEventKind, Instant>,
    dlq_threshold: Option<u64>,
    lag_ms_threshold: Option<u64>,
    last_dlq_observed: u64,
}

impl WebhookDispatcher {
    pub fn from_config(cfg: &ObservabilityConfig) -> Self {
        let Some(ref raw_url) = cfg.webhook_url else {
            return Self::disabled();
        };
        let Ok((host_port, path)) = parse_http_url(raw_url) else {
            return Self::disabled();
        };
        let auth_header = cfg.webhook_auth_header.as_ref().map(|s| s.as_str().to_string());
        let timeout = Duration::from_millis(cfg.webhook_timeout_ms.max(100));
        let (tx, rx) = mpsc::sync_channel::<WebhookPayload>(8);
        let handle = thread::Builder::new()
            .name("deltaring-webhook".into())
            .spawn(move || {
                while let Ok(payload) = rx.recv() {
                    let _ = post_json_once(&host_port, &path, auth_header.as_deref(), &payload, timeout);
                }
            })
            .ok();
        Self {
            tx: handle.is_some().then_some(tx),
            handle,
            cooldown: Duration::from_millis(cfg.webhook_cooldown_ms),
            last_sent: BTreeMap::new(),
            dlq_threshold: cfg.webhook_dlq_threshold,
            lag_ms_threshold: cfg.webhook_lag_ms_threshold,
            last_dlq_observed: 0,
        }
    }

    pub fn disabled() -> Self {
        Self {
            tx: None,
            handle: None,
            cooldown: Duration::from_secs(60),
            last_sent: BTreeMap::new(),
            dlq_threshold: None,
            lag_ms_threshold: None,
            last_dlq_observed: 0,
        }
    }

    pub fn observe_status(&mut self, status: &JobStatus, newly_quarantined: &[String]) {
        if self.tx.is_none() {
            return;
        }
        if !newly_quarantined.is_empty() {
            self.emit(
                WebhookEventKind::Quarantine,
                status,
                format!("tables quarantined: {}", newly_quarantined.join(", ")),
            );
        }
        let cur_dlq = status.iron_ledger.aux_dlq_rows;
        let dlq_delta = cur_dlq.saturating_sub(self.last_dlq_observed);
        if let Some(thresh) = self.dlq_threshold {
            if dlq_delta >= thresh {
                self.last_dlq_observed = cur_dlq;
                self.emit(
                    WebhookEventKind::DlqSpike,
                    status,
                    format!("DLQ increased by {dlq_delta} rows (total={cur_dlq}, threshold={thresh})"),
                );
            }
        }
        if let (Some(thresh), Some(lag)) = (self.lag_ms_threshold, status.last_event_lag_ms) {
            if lag >= thresh {
                self.emit(
                    WebhookEventKind::LagExceeded,
                    status,
                    format!("event lag {lag}ms >= threshold {thresh}ms"),
                );
            }
        }
        if status.state == crate::job::status::JobRunState::PausedBackpressure {
            self.emit(
                WebhookEventKind::Backpressure,
                status,
                format!(
                    "ingestion paused by resource guard (rss={}B, limit={}B, disk_free={:?}B)",
                    status.rss_bytes, status.rss_limit_bytes, status.disk_free_bytes
                ),
            );
        }
    }

    fn emit(&mut self, kind: WebhookEventKind, status: &JobStatus, detail: String) {
        let now = Instant::now();
        if let Some(prev) = self.last_sent.get(&kind) {
            if !self.cooldown.is_zero() && now.duration_since(*prev) < self.cooldown {
                return;
            }
        }
        let payload = WebhookPayload {
            event: kind,
            job: status.job_name.clone(),
            pipeline_id: status.pipeline_id,
            detail,
            committed_epoch: status.committed_epoch,
            aux_dlq_rows: status.iron_ledger.aux_dlq_rows,
            quarantined_tables: status.quarantined_tables.clone(),
            ts_unix_ms: SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64),
        };
        if let Some(ref tx) = self.tx {
            if tx.try_send(payload).is_ok() {
                self.last_sent.insert(kind, now);
            }
        }
    }
}

impl Drop for WebhookDispatcher {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn parse_http_url(url: &str) -> Result<(String, String), ()> {
    let rest = url.trim().strip_prefix("http://").ok_or(())?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    if host_port.is_empty() {
        return Err(());
    }
    let hp = if host_port.contains(':') { host_port.to_string() } else { format!("{host_port}:80") };
    Ok((hp, path.to_string()))
}

fn post_json_once(
    host_port: &str,
    path: &str,
    auth_header: Option<&str>,
    payload: &WebhookPayload,
    timeout: Duration,
) -> Result<(), ()> {
    let body = serde_json::to_vec(payload).map_err(|_| ())?;
    let addr = host_port.to_socket_addrs().map_err(|_| ())?.next().ok_or(())?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout).map_err(|_| ())?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let auth_line = match auth_header {
        Some(h) if !h.trim().is_empty() => format!("Authorization: {}\r\n", h.trim()),
        _ => String::new(),
    };
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\n\
         {auth_line}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut wire = req.into_bytes();
    wire.extend_from_slice(&body);
    stream.write_all(&wire).map_err(|_| ())?;
    stream.flush().map_err(|_| ())?;
    let mut sink = [0u8; 512];
    let _ = stream.read(&mut sink);
    Ok(())
}
