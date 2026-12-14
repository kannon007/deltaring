//! Pure Safe-Rust Synchronous HTTP/1.1 StarRocks & Doris Multi-FE HA 2PC Stream-Load Transport
//! (`HttpStarRocksTransport`), built atop [`SyncHttpClient`].
//!
//! Supports automatic dead-FE -> live-FE rotation across `failover_fe_http_addrs` and preserves
//! `307`/`308` FE -> BE redirect handling on `begin`, `load`, `prepare`, `commit`, and `rollback`.

use std::time::Duration;

use arrow_array::RecordBatch;
use deltaring_connector::TlsConfigSpec;

use crate::error::LakehouseError;
use crate::http_sync::{HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
use crate::olap::http_json::record_batch_to_json_lines;
use crate::olap::starrocks::{BeginTxnResponse, StarRocksTransport};

const MAX_STARROCKS_HTTP_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct HttpStarRocksConfig {
    pub fe_http_addr: String,
    pub failover_fe_http_addrs: Vec<String>,
    pub database: String,
    pub table: String,
    pub user: String,
    pub password: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl HttpStarRocksConfig {
    pub fn new(
        fe_http_addr: impl Into<String>,
        database: impl Into<String>,
        table: impl Into<String>,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        Self {
            fe_http_addr: fe_http_addr.into(),
            failover_fe_http_addrs: Vec::new(),
            database: database.into(),
            table: table.into(),
            user: user.into(),
            password: password.into(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            tls: None,
        }
    }

    pub fn with_failover_fe_addrs(mut self, addrs: Vec<String>) -> Self {
        self.failover_fe_http_addrs = addrs;
        self
    }
}

#[derive(Debug)]
pub struct HttpStarRocksTransport {
    cfg: HttpStarRocksConfig,
    endpoints: Vec<String>,
    active_idx: usize,
    auth: HttpAuth,
    http: SyncHttpClient,
}

impl HttpStarRocksTransport {
    pub fn new(cfg: HttpStarRocksConfig) -> Result<Self, LakehouseError> {
        if cfg.fe_http_addr.trim().is_empty() {
            return Err(LakehouseError::InvalidInput("fe_http_addr must be non-empty".into()));
        }
        if cfg.connect_timeout.is_zero() || cfg.io_timeout.is_zero() {
            return Err(LakehouseError::InvalidInput("StarRocks timeouts must be non-zero".into()));
        }
        let mut endpoints = vec![normalize_http_base(&cfg.fe_http_addr)];
        for extra in &cfg.failover_fe_http_addrs {
            let norm = normalize_http_base(extra);
            if !norm.is_empty() && !endpoints.contains(&norm) {
                endpoints.push(norm);
            }
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout,
            io_timeout: cfg.io_timeout,
            max_response_bytes: MAX_STARROCKS_HTTP_RESPONSE_BYTES,
            max_redirects: 4,
            tls: cfg.tls.clone(),
        })?;
        let auth = HttpAuth::Basic { user: cfg.user.clone(), password: cfg.password.clone() };
        Ok(Self { cfg, endpoints, active_idx: 0, auth, http })
    }

    /// Returns the currently pinned healthy FE HTTP endpoint.
    pub fn active_fe_addr(&self) -> &str {
        &self.endpoints[self.active_idx]
    }

    fn put_follow_307(
        &mut self,
        path: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<serde_json::Value, LakehouseError> {
        let count = self.endpoints.len();
        let mut last_err: Option<LakehouseError> = None;

        for step in 0..count {
            let idx = (self.active_idx + step) % count;
            let url = format!("{}{path}", self.endpoints[idx]);
            match self.http.send(HttpMethod::Put, &url, &self.auth, extra_headers, body) {
                Ok(resp) if resp.status == 200 => {
                    self.active_idx = idx;
                    return serde_json::from_slice(&resp.body).map_err(|e| {
                        LakehouseError::Transport(format!("invalid StarRocks JSON response: {e}"))
                    });
                }
                Ok(resp) if resp.status >= 500 && step + 1 < count => {
                    last_err = Some(LakehouseError::Transport(format!(
                        "StarRocks HTTP {}: {}",
                        resp.status,
                        resp.body_lossy()
                    )));
                    continue;
                }
                Ok(resp) => {
                    return Err(LakehouseError::Transport(format!(
                        "StarRocks HTTP {}: {}",
                        resp.status,
                        resp.body_lossy()
                    )));
                }
                Err(e) if step + 1 < count => {
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| LakehouseError::Transport("all StarRocks FE endpoints failed".into())))
    }
}

impl StarRocksTransport for HttpStarRocksTransport {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let v = self.put_follow_307(
            "/api/transaction/begin",
            &[("db", &db), ("table", &tbl), ("label", label)],
            b"",
        )?;
        match v["Status"].as_str().unwrap_or("") {
            "OK" => {
                let txn_id = v["TxnId"].as_i64().ok_or_else(|| {
                    LakehouseError::Transport(format!("StarRocks begin OK missing TxnId: {v}"))
                })?;
                Ok(BeginTxnResponse::Started { txn_id })
            }
            "LABEL_ALREADY_EXISTS" => {
                if v["ExistingJobStatus"].as_str() == Some("VISIBLE") {
                    Ok(BeginTxnResponse::AlreadyCommitted)
                } else {
                    Ok(BeginTxnResponse::ExistingUncommitted { txn_id: v["TxnId"].as_i64().unwrap_or(0) })
                }
            }
            other => Err(LakehouseError::Transport(format!(
                "StarRocks begin failed ({other}): {}",
                v["Message"].as_str().unwrap_or("")
            ))),
        }
    }

    fn load(&mut self, label: &str, txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        let body = record_batch_to_json_lines(batch)?;
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let cols = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>()
            .join(",");
        let v = self.put_follow_307(
            "/api/transaction/load",
            &[
                ("db", &db),
                ("table", &tbl),
                ("label", label),
                ("txn_id", &txn_s),
                ("format", "json"),
                ("read_json_by_line", "true"),
                ("columns", &cols),
            ],
            &body,
        )?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("StarRocks load failed: {v}")));
        }
        Ok(v["NumberLoadedRows"].as_u64().unwrap_or(batch.num_rows() as u64))
    }

    fn pre_commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let v = self.put_follow_307(
            "/api/transaction/prepare",
            &[("db", &db), ("table", &tbl), ("label", label), ("txn_id", &txn_s)],
            b"",
        )?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("StarRocks prepare failed: {v}")));
        }
        Ok(())
    }

    fn commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let v = self.put_follow_307(
            "/api/transaction/commit",
            &[("db", &db), ("table", &tbl), ("label", label), ("txn_id", &txn_s)],
            b"",
        )?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("StarRocks commit failed: {v}")));
        }
        Ok(())
    }

    fn abort(&mut self, label: &str, txn_id: Option<i64>) -> Result<(), LakehouseError> {
        let txn_s = txn_id.map(|id| id.to_string());
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let mut hdrs = vec![("db", db.as_str()), ("table", tbl.as_str()), ("label", label)];
        if let Some(ref ts) = txn_s {
            hdrs.push(("txn_id", ts.as_str()));
        }
        let v = self.put_follow_307("/api/transaction/rollback", &hdrs, b"")?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("StarRocks rollback failed: {v}")));
        }
        Ok(())
    }
}

fn normalize_http_base(addr: &str) -> String {
    let trimmed = addr.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}
