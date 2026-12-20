//! Non-Blocking Pure-Rust Sync HTTP/HTTPS Keep-Alive Anomaly Webhook Dispatcher (Zero `tokio`).

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::mpsc::{self, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use ureq::Agent;

use crate::job::config_ext::ObservabilityConfig;
use crate::job::http_agent::build_ureq_agent;
use crate::job::status::JobStatus;
use crate::model::ConnectorError;

const MAX_DRAIN_RESPONSE_BYTES: u64 = 64 * 1024;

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

/// Bounded fire-and-forget webhook dispatcher with per-event cooldown and pooled HTTP/HTTPS
/// Keep-Alive connections so a dead alert receiver never blocks or crashes the sync loop.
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
    /// Builds a [`WebhookDispatcher`] from `ObservabilityConfig`, failing loudly on invalid URL
    /// scheme or TLS CA/mTLS PEM configuration instead of silently disabling alerting.
    pub fn try_from_config(cfg: &ObservabilityConfig) -> Result<Self, ConnectorError> {
        let Some(ref raw_url) = cfg.webhook_url else {
            return Ok(Self::disabled());
        };
        let url = raw_url.trim().to_string();
        let lower = url.to_ascii_lowercase();
        if !(lower.starts_with("http://") && url.len() > 7)
            && !(lower.starts_with("https://") && url.len() > 8)
        {
            return Err(ConnectorError::InvalidInput(
                "observability.webhook_url must start with http:// or https://".into(),
            ));
        }
        let timeout = Duration::from_millis(cfg.webhook_timeout_ms.max(100));
        let agent = build_ureq_agent(cfg.tls.as_ref(), timeout, timeout, Some(timeout)).map_err(|e| {
            ConnectorError::InvalidInput(format!("observability webhook TLS/HTTP config invalid: {e}"))
        })?;
        let auth_header = cfg.webhook_auth_header.as_ref().map(|s| s.as_str().to_string());
        let (tx, rx) = mpsc::sync_channel::<WebhookPayload>(8);
        let handle = thread::Builder::new()
            .name("deltaring-webhook".into())
            .spawn(move || {
                while let Ok(payload) = rx.recv() {
                    let _ = post_json_once(&agent, &url, auth_header.as_deref(), &payload);
                }
            })
            .ok();
        Ok(Self {
            tx: handle.is_some().then_some(tx),
            handle,
            cooldown: Duration::from_millis(cfg.webhook_cooldown_ms),
            last_sent: BTreeMap::new(),
            dlq_threshold: cfg.webhook_dlq_threshold,
            lag_ms_threshold: cfg.webhook_lag_ms_threshold,
            last_dlq_observed: 0,
        })
    }

    pub fn from_config(cfg: &ObservabilityConfig) -> Self {
        match Self::try_from_config(cfg) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("WARN: webhook dispatcher disabled due to configuration error: {e}");
                Self::disabled()
            }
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

fn post_json_once(
    agent: &Agent,
    url: &str,
    auth_header: Option<&str>,
    payload: &WebhookPayload,
) -> Result<(), ()> {
    let body = serde_json::to_vec(payload).map_err(|_| ())?;
    let mut req = agent.post(url).header("Content-Type", "application/json");
    if let Some(h) = auth_header {
        let trimmed = h.trim();
        if !trimmed.is_empty() {
            req = req.header("Authorization", trimmed);
        }
    }
    let resp = req.send(body.as_slice()).map_err(|_| ())?;
    // Drain up to 64 KiB so ureq returns the Keep-Alive socket to the connection pool.
    let mut reader = resp.into_body().into_reader().take(MAX_DRAIN_RESPONSE_BYTES);
    let mut sink = [0u8; 512];
    while reader.read(&mut sink).unwrap_or(0) > 0 {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;

    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

    use super::*;
    use crate::job::tls_config::{TlsConfigSpec, TlsModeSpec};

    #[test]
    fn webhook_agent_supports_real_https_with_custom_ca_and_rejects_untrusted() {
        let certified = rcgen::generate_simple_self_signed(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
        ])
        .unwrap();
        let cert_pem = certified.cert.pem();
        let cert_der = CertificateDer::from(certified.cert.der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            certified.signing_key.serialize_der(),
        ));

        let srv_cfg = Arc::new(
            rustls::ServerConfig::builder_with_provider(crate::job::http_agent::ring_crypto_provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert_der], key_der)
                .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let srv_handle = thread::spawn(move || {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                let _ = sock.set_write_timeout(Some(Duration::from_secs(2)));
                let mut conn = rustls::ServerConnection::new(Arc::clone(&srv_cfg)).unwrap();
                let req_ok = {
                    let mut tls_stream = rustls::Stream::new(&mut conn, &mut sock);
                    let mut raw = Vec::new();
                    let mut chunk = [0u8; 1024];
                    let mut header_end = None;
                    let mut content_len = 0usize;
                    let mut got_req = false;
                    while let Ok(n) = tls_stream.read(&mut chunk) {
                        if n == 0 {
                            break;
                        }
                        raw.extend_from_slice(&chunk[..n]);
                        if header_end.is_none() {
                            if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                let end = pos + 4;
                                header_end = Some(end);
                                let hdr = String::from_utf8_lossy(&raw[..pos]);
                                for line in hdr.lines() {
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.trim().eq_ignore_ascii_case("content-length") {
                                            content_len = v.trim().parse::<usize>().unwrap_or(0);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(end) = header_end {
                            if raw.len() >= end + content_len {
                                got_req = true;
                                break;
                            }
                        }
                    }
                    if got_req {
                        let _ = tls_stream.write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        );
                        let _ = tls_stream.flush();
                    }
                    got_req
                };
                if req_ok {
                    conn.send_close_notify();
                    let _ = conn.write_tls(&mut sock);
                    let _ = sock.flush();
                    let _ = sock.shutdown(std::net::Shutdown::Write);
                    let _ = sock.set_read_timeout(Some(Duration::from_millis(250)));
                    let mut drain = [0u8; 64];
                    while sock.read(&mut drain).unwrap_or(0) > 0 {}
                }
            }
        });

        // 1. Default agent without custom CA MUST reject self-signed server cert.
        let untrusted_agent =
            build_ureq_agent(None, Duration::from_secs(2), Duration::from_secs(2), Some(Duration::from_secs(2)))
                .unwrap();
        let url = format!("https://127.0.0.1:{port}/hook");
        assert!(untrusted_agent.post(&url).send(b"{}".as_slice()).is_err());

        // 2. Agent configured with custom CA MUST verify and succeed.
        let tmp_dir = std::env::temp_dir().join(format!("deltaring_wh_ca_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let ca_path = tmp_dir.join("ca.pem");
        std::fs::write(&ca_path, cert_pem.as_bytes()).unwrap();

        let tls = TlsConfigSpec {
            mode: TlsModeSpec::VerifyFull,
            ca_cert_path: Some(ca_path.clone()),
            ..Default::default()
        };
        let trusted_agent = build_ureq_agent(
            Some(&tls),
            Duration::from_secs(2),
            Duration::from_secs(2),
            Some(Duration::from_secs(2)),
        )
        .unwrap();
        let resp = trusted_agent.post(&url).send(b"{}".as_slice()).unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.into_body().read_to_string().unwrap(), "ok");

        let _ = srv_handle.join();
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
