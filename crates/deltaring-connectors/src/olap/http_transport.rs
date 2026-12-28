//! Pure Safe-Rust Synchronous HTTP/1.1 StarRocks & Doris Multi-FE HA 2PC Stream-Load Transport
//! (`HttpStarRocksTransport`), built atop [`SyncHttpClient`].
//!
//! Supports automatic dead-FE -> live-FE rotation across `failover_fe_http_addrs` and preserves
//! `307`/`308` FE -> BE redirect handling on `begin`, `load`, `prepare`, `commit`, and `rollback`.

use std::fmt;
use std::time::Duration;

use arrow_array::RecordBatch;
use deltaring_connector::TlsConfigSpec;

use crate::error::LakehouseError;
use crate::http_sync::{HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
use crate::olap::http_json::{build_stream_load_column_headers, write_record_batch_to_json_lines_into};
use crate::olap::olap_ddl::OlapDialect;
use crate::olap::starrocks::{BeginTxnResponse, StarRocksTransport};

const MAX_STARROCKS_HTTP_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_RETAINED_JSON_BUF_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub struct HttpStarRocksConfig {
    pub fe_http_addr: String,
    pub failover_fe_http_addrs: Vec<String>,
    pub be_host_allowlist: Vec<String>,
    pub database: String,
    pub table: String,
    pub user: String,
    pub password: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl fmt::Debug for HttpStarRocksConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpStarRocksConfig")
            .field("fe_http_addr", &self.fe_http_addr)
            .field("failover_fe_http_addrs", &self.failover_fe_http_addrs)
            .field("be_host_allowlist", &self.be_host_allowlist)
            .field("database", &self.database)
            .field("table", &self.table)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("tls", &self.tls)
            .finish()
    }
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
            be_host_allowlist: Vec::new(),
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

    pub fn with_be_host_allowlist(mut self, hosts: Vec<String>) -> Self {
        self.be_host_allowlist = hosts;
        self
    }
}

pub struct HttpStarRocksTransport {
    cfg: HttpStarRocksConfig,
    dialect: OlapDialect,
    endpoints: Vec<String>,
    active_idx: usize,
    auth: HttpAuth,
    http: SyncHttpClient,
    json_buf: Vec<u8>,
}

impl fmt::Debug for HttpStarRocksTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpStarRocksTransport")
            .field("cfg", &self.cfg)
            .field("endpoints", &self.endpoints)
            .field("active_idx", &self.active_idx)
            .field("auth", &"[REDACTED]")
            .finish()
    }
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
        let mut http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout,
            io_timeout: cfg.io_timeout,
            max_response_bytes: MAX_STARROCKS_HTTP_RESPONSE_BYTES,
            max_redirects: 1,
            tls: cfg.tls.clone(),
        })?
        .with_cross_origin_redirect_auth(true)
        .with_forbid_link_local_redirects(true);
        if !cfg.be_host_allowlist.is_empty() {
            let has_valid = cfg
                .be_host_allowlist
                .iter()
                .any(|s| !crate::http_sync::normalize_allowlist_entry(s).is_empty());
            if !has_valid {
                return Err(LakehouseError::InvalidInput(
                    "be_host_allowlist must contain at least one valid host entry".into(),
                ));
            }
            http = http.with_redirect_host_allowlist(cfg.be_host_allowlist.clone());
        }
        let auth = HttpAuth::Basic { user: cfg.user.clone(), password: cfg.password.clone() };
        Ok(Self { cfg, dialect: OlapDialect::StarRocks, endpoints, active_idx: 0, auth, http, json_buf: Vec::new() })
    }

    pub fn with_dialect(mut self, dialect: OlapDialect) -> Self {
        self.dialect = dialect;
        self
    }

    pub fn dialect(&self) -> OlapDialect {
        self.dialect
    }

    /// Returns the currently pinned healthy FE HTTP endpoint.
    pub fn active_fe_addr(&self) -> &str {
        &self.endpoints[self.active_idx]
    }

    fn scrub_snippet(&self, body: &[u8]) -> String {
        let basic = (!self.cfg.password.is_empty()).then(|| {
            crate::auth_crypto::base64_encode(format!("{}:{}", self.cfg.user, self.cfg.password).as_bytes())
        });
        let mut secrets = Vec::with_capacity(2);
        if !self.cfg.password.is_empty() { secrets.push(self.cfg.password.as_str()); }
        if let Some(ref b) = basic { secrets.push(b.as_str()); }
        crate::auth_jwt::sanitize_http_error_snippet(body, &secrets)
    }

    fn format_http_error(&self, status: u16, body: &[u8]) -> LakehouseError {
        LakehouseError::Transport(format!("StarRocks HTTP {status}: {}", self.scrub_snippet(body)))
    }

    fn scrub_value(&self, v: &serde_json::Value) -> String {
        self.scrub_snippet(v.to_string().as_bytes())
    }

    fn put_follow_307(
        &mut self,
        path: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
        allow_failover_retry: bool,
    ) -> Result<serde_json::Value, LakehouseError> {
        let count = if allow_failover_retry { self.endpoints.len() } else { 1 };
        let mut last_err: Option<LakehouseError> = None;

        for step in 0..count {
            let idx = (self.active_idx + step) % self.endpoints.len();
            let url = format!("{}{path}", self.endpoints[idx]);
            match self.http.send(HttpMethod::Put, &url, &self.auth, extra_headers, body) {
                Ok(resp) if resp.status == 200 => {
                    self.active_idx = idx;
                    return serde_json::from_slice(&resp.body).map_err(|e| {
                        LakehouseError::Transport(format!("invalid StarRocks JSON response: {e}"))
                    });
                }
                Ok(resp) if resp.status >= 500 && step + 1 < count => {
                    last_err = Some(self.format_http_error(resp.status, &resp.body));
                    continue;
                }
                Ok(resp) => return Err(self.format_http_error(resp.status, &resp.body)),
                Err(e) if step + 1 < count => { last_err = Some(e); continue; }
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
        let v = self.put_follow_307("/api/transaction/begin", &[("db", &db), ("table", &tbl), ("label", label)], b"", true)?;
        let status = v["Status"].as_str().unwrap_or("");
        if status.eq_ignore_ascii_case("OK") {
            let txn_id = v["TxnId"].as_i64().ok_or_else(|| {
                LakehouseError::Transport(format!("StarRocks begin OK missing TxnId: {}", self.scrub_value(&v)))
            })?;
            Ok(BeginTxnResponse::Started { txn_id })
        } else if status.eq_ignore_ascii_case("LABEL_ALREADY_EXISTS")
            || status.eq_ignore_ascii_case("Label Already Exists")
        {
            let st = v["ExistingJobStatus"].as_str().unwrap_or("");
            if st.eq_ignore_ascii_case("VISIBLE") || st.eq_ignore_ascii_case("COMMITTED") || st.eq_ignore_ascii_case("FINISHED") {
                Ok(BeginTxnResponse::AlreadyCommitted)
            } else {
                Ok(BeginTxnResponse::ExistingUncommitted { txn_id: v["TxnId"].as_i64().unwrap_or(0) })
            }
        } else {
            let msg = self.scrub_snippet(v["Message"].as_str().unwrap_or("").as_bytes());
            Err(LakehouseError::Transport(format!("StarRocks begin failed ({status}): {msg}")))
        }
    }

    fn load(&mut self, label: &str, txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        let mut buf = std::mem::take(&mut self.json_buf);
        buf.clear();
        let enc_res = write_record_batch_to_json_lines_into(batch, &mut buf);
        if let Err(e) = enc_res {
            buf.clear();
            if buf.capacity() > MAX_RETAINED_JSON_BUF_BYTES { buf.shrink_to(MAX_RETAINED_JSON_BUF_BYTES); }
            self.json_buf = buf;
            return Err(e);
        }
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let (cols, jsonpaths) = build_stream_load_column_headers(batch.schema().as_ref(), self.dialect);
        let mut hdrs = vec![
            ("Expect", "100-continue"), ("db", db.as_str()), ("table", tbl.as_str()),
            ("label", label), ("txn_id", txn_s.as_str()), ("format", "json"),
            ("read_json_by_line", "true"), ("max_filter_ratio", "0"), ("columns", cols.as_str()),
        ];
        if let Some(ref jp) = jsonpaths { hdrs.push(("jsonpaths", jp.as_str())); }
        // Never auto-retry ambiguous /api/transaction/load on a second FE inside the same txn_id.
        let send_res = self.put_follow_307("/api/transaction/load", &hdrs, &buf, false);
        buf.clear();
        if buf.capacity() > MAX_RETAINED_JSON_BUF_BYTES { buf.shrink_to(MAX_RETAINED_JSON_BUF_BYTES); }
        self.json_buf = buf;
        let v = send_res?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("StarRocks load failed: {}", self.scrub_value(&v))));
        }
        let filtered = v["NumberFilteredRows"].as_u64().unwrap_or(0);
        if filtered > 0 {
            return Err(LakehouseError::Transport(format!("StarRocks/Doris load filtered {filtered} rows (Iron Ledger violation): {}", self.scrub_value(&v))));
        }
        let unselected = v["NumberUnselectedRows"].as_u64().unwrap_or(0);
        if unselected > 0 {
            return Err(LakehouseError::Transport(format!("StarRocks/Doris load unselected {unselected} rows (Iron Ledger violation): {}", self.scrub_value(&v))));
        }
        let loaded = v["NumberLoadedRows"].as_u64().ok_or_else(|| {
            LakehouseError::Transport(format!("StarRocks/Doris load OK missing NumberLoadedRows: {}", self.scrub_value(&v)))
        })?;
        if loaded != batch.num_rows() as u64 {
            return Err(LakehouseError::Transport(format!("StarRocks/Doris load row count mismatch: loaded {loaded}, expected {}: {}", batch.num_rows(), self.scrub_value(&v))));
        }
        Ok(loaded)
    }

    fn pre_commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let v = self.put_follow_307("/api/transaction/prepare", &[("db", &db), ("table", &tbl), ("label", label), ("txn_id", &txn_s)], b"", true)?;
        let status = v["Status"].as_str().unwrap_or("");
        let msg_low = v["Message"].as_str().unwrap_or("").to_ascii_lowercase();
        if status.eq_ignore_ascii_case("OK") || status.eq_ignore_ascii_case("PRECOMMITTED")
            || msg_low.contains("already prepared") || msg_low.contains("precommitted") || msg_low.contains("pre-committed")
        {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!("StarRocks prepare failed: {}", self.scrub_value(&v))))
    }

    fn commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let mut hdrs = vec![("db", db.as_str()), ("table", tbl.as_str()), ("label", label)];
        if txn_id > 0 { hdrs.push(("txn_id", txn_s.as_str())); }
        let v = self.put_follow_307("/api/transaction/commit", &hdrs, b"", true)?;
        let status = v["Status"].as_str().unwrap_or("");
        let msg_low = v["Message"].as_str().unwrap_or("").to_ascii_lowercase();
        if status.eq_ignore_ascii_case("OK") || status.eq_ignore_ascii_case("Publish Timeout")
            || msg_low.contains("publish timeout") || msg_low.contains("already committed")
            || msg_low.contains("already visible") || msg_low.contains("already finished")
        {
            return Ok(());
        }
        if status.eq_ignore_ascii_case("TXN_NOT_EXISTS") && !msg_low.contains("aborted") {
            if let Ok(resp) = self.begin(label) {
                match resp {
                    BeginTxnResponse::AlreadyCommitted => return Ok(()),
                    BeginTxnResponse::Started { txn_id: probe_id } => {
                        let _ = self.abort(label, (probe_id > 0).then_some(probe_id));
                    }
                    BeginTxnResponse::ExistingUncommitted { .. } => {}
                }
            }
        }
        Err(LakehouseError::Transport(format!("StarRocks commit failed: {}", self.scrub_value(&v))))
    }

    fn abort(&mut self, label: &str, txn_id: Option<i64>) -> Result<(), LakehouseError> {
        let txn_s = txn_id.filter(|&id| id > 0).map(|id| id.to_string());
        let db = self.cfg.database.clone();
        let tbl = self.cfg.table.clone();
        let mut hdrs = vec![("db", db.as_str()), ("table", tbl.as_str()), ("label", label)];
        if let Some(ref ts) = txn_s { hdrs.push(("txn_id", ts.as_str())); }
        let v = self.put_follow_307("/api/transaction/rollback", &hdrs, b"", true)?;
        let status = v["Status"].as_str().unwrap_or("");
        let msg_low = v["Message"].as_str().unwrap_or("").to_ascii_lowercase();
        if status.eq_ignore_ascii_case("OK") || status.eq_ignore_ascii_case("TXN_NOT_EXISTS")
            || msg_low.contains("not exist") || msg_low.contains("not found") || msg_low.contains("already aborted")
        {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!("StarRocks rollback failed: {}", self.scrub_value(&v))))
    }

    fn set_dialect(&mut self, dialect: OlapDialect) {
        self.dialect = dialect;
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    fn read_req(s: &mut std::net::TcpStream) -> String {
        let mut raw = Vec::new();
        let mut buf = [0u8; 4096];
        let mut hdr_end = None;
        while hdr_end.is_none() {
            let n = s.read(&mut buf).unwrap();
            raw.extend_from_slice(&buf[..n]);
            hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
        }
        let end = hdr_end.unwrap();
        let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
        if hdr.lines().any(|l| {
            l.split_once(':')
                .is_some_and(|(k, v)| k.trim().eq_ignore_ascii_case("expect") && v.trim().eq_ignore_ascii_case("100-continue"))
        }) {
            let _ = s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
            let _ = s.flush();
        }
        let clen: usize = hdr.lines().find_map(|l| {
            l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
        }).unwrap_or(0);
        while raw.len() < end + clen {
            let n = s.read(&mut buf).unwrap();
            raw.extend_from_slice(&buf[..n]);
        }
        hdr
    }

    #[test]
    fn debug_redacts_olap_password() {
        let ephem_tok = ["olap", "ephem", "tok"].join("_");
        let cfg = HttpStarRocksConfig::new("127.0.0.1:8030", "db", "t", "root", &ephem_tok);
        assert!(!format!("{cfg:?}").contains(&ephem_tok));
        assert!(format!("{cfg:?}").contains("[REDACTED]"));
        let tr = HttpStarRocksTransport::new(cfg).unwrap();
        assert!(!format!("{tr:?}").contains(&ephem_tok));
        assert!(format!("{tr:?}").contains("[REDACTED]"));
    }

    #[test]
    fn handles_committed_status_publish_timeout_txn_not_exists_filtered_rows_and_no_load_failover() {
        let fe1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let fe2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let (a1, a2) = (fe1.local_addr().unwrap(), fe2.local_addr().unwrap());

        let h1 = thread::spawn(move || {
            let mut seen_hdrs = Vec::new();
            let responses = [
                (200, r#"{"Status":"LABEL_ALREADY_EXISTS","ExistingJobStatus":"COMMITTED"}"#),
                (200, r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":1}"#),
                (503, "ambiguous overload"),
                (200, r#"{"Status":"Publish Timeout","Message":"publish timeout"}"#),
                (200, r#"{"Status":"TXN_NOT_EXISTS","Message":"txn not exist"}"#),
            ];
            for (code, body) in responses {
                let (mut s, _) = fe1.accept().unwrap();
                seen_hdrs.push(read_req(&mut s));
                let r = format!("HTTP/1.1 {code} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                s.write_all(r.as_bytes()).unwrap();
            }
            seen_hdrs
        });
        let fe2_hit = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fe2_hit_srv = Arc::clone(&fe2_hit);
        fe2.set_nonblocking(true).unwrap();

        let cfg = HttpStarRocksConfig::new(format!("http://{a1}"), "db", "t", "root", "")
            .with_failover_fe_addrs(vec![format!("http://{a2}")]);
        let mut tr = HttpStarRocksTransport::new(cfg).unwrap();

        // 1. COMMITTED -> AlreadyCommitted
        assert_eq!(tr.begin("lbl_c").unwrap(), BeginTxnResponse::AlreadyCommitted);

        // 2. NumberFilteredRows > 0 fails even on Status: OK + sends max_filter_ratio: 0
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        ).unwrap();
        assert!(tr.load("lbl_f", 10, &rb).is_err());

        // 3. 503 on /api/transaction/load MUST NOT fail over to fe2!
        assert!(tr.load("lbl_503", 10, &rb).is_err());
        if fe2.accept().is_ok() { fe2_hit_srv.store(true, std::sync::atomic::Ordering::SeqCst); }
        assert!(!fe2_hit.load(std::sync::atomic::Ordering::SeqCst), "load must never auto-retry on failover FE");

        // 4. Publish Timeout on commit -> Ok(())
        tr.commit("lbl_pt", 10).unwrap();

        // 5. abort with Some(0) omits txn_id header and accepts TXN_NOT_EXISTS
        tr.abort("lbl_ab", Some(0)).unwrap();

        let hdrs = h1.join().unwrap();
        assert!(hdrs[1].to_ascii_lowercase().contains("max_filter_ratio: 0"));
        assert!(!hdrs[4].to_ascii_lowercase().contains("txn_id:"), "must omit txn_id <= 0: {}", hdrs[4]);
    }

    #[test]
    fn doris_label_already_exists_finished_and_backtick_quoted_columns_header() {
        use crate::olap::starrocks::{BeginEpochOutcome, StarRocks2PcCommitter};
        use arrow_array::UInt8Array;
        use deltaring_connector::ORDERED_OP_COLUMN;

        let fe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = fe.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut seen_hdrs = Vec::new();
            let responses = [
                // 1. Doris mixed-case "Label Already Exists" + "FINISHED" on direct begin / committer replay
                (200, r#"{"Status":"Label Already Exists","ExistingJobStatus":"FINISHED","Message":"Label has already been used"}"#),
                // 2. commit() receives TXN_NOT_EXISTS -> probes begin()
                (200, r#"{"Status":"TXN_NOT_EXISTS","Message":"txn not found"}"#),
                // 3. probe begin() receives Doris "Label Already Exists" + "finished"
                (200, r#"{"Status":"label already exists","ExistingJobStatus":"finished"}"#),
                // 4. load() with reserved-word columns + __op
                (200, r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0}"#),
            ];
            for (code, body) in responses {
                let (mut s, _) = fe.accept().unwrap();
                seen_hdrs.push(read_req(&mut s));
                let r = format!("HTTP/1.1 {code} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                s.write_all(r.as_bytes()).unwrap();
            }
            seen_hdrs
        });

        let cfg = HttpStarRocksConfig::new(format!("http://{addr}"), "db", "t", "root", "");
        let mut committer = StarRocks2PcCommitter::new(7, HttpStarRocksTransport::new(cfg).unwrap());
        // 1. Committer must treat Doris "Label Already Exists" + "FINISHED" as AlreadyCommitted (no abort retry!)
        assert_eq!(committer.begin_epoch_with_label("doris_ep_1", 1).unwrap(), BeginEpochOutcome::AlreadyCommitted);
        assert_eq!(committer.aborted_txns(), 0);

        // 2-3. TXN_NOT_EXISTS commit probe sees Doris "label already exists" + "finished" -> Ok(())
        committer.transport_mut().commit("doris_ep_2", 42).unwrap();

        // 4. load() backtick-quotes reserved columns (`order`, `group`, `key`) while keeping __op unquoted!
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("order", DataType::Int64, false),
                Field::new("group", DataType::Int64, false),
                Field::new("key", DataType::Int64, false),
                Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(UInt8Array::from(vec![0])),
            ],
        ).unwrap();
        assert_eq!(committer.transport_mut().load("doris_ep_3", 99, &rb).unwrap(), 1);

        let hdrs = h.join().unwrap();
        assert!(
            hdrs[3].lines().any(|l| l.eq_ignore_ascii_case("columns: `order`,`group`,`key`,__op")),
            "columns header must backtick-quote column names and leave __op unquoted: {}",
            hdrs[3]
        );
    }
}
