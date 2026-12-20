//! Snowflake SQL REST API v2 (`/api/v2/statements`) Key-Pair RS256 JWT Client (`snowflake::client`).
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`, zero `gzip`):
//! - Key-Pair RS256 JWT (`X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT`) with 55m cache,
//!   60s pre-expiry skew refresh, and automatic `401 Unauthorized` invalidation + single retry.
//! - Deterministic RFC 4122 UUID `requestId` derived from `deterministic_hash64(txn_label, stmt_idx)`.
//! - `Accept-Encoding: identity`, `202` async polling, and `partition=0..N` result streaming.

#![forbid(unsafe_code)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use deltaring_connector::{ConnectorError, SnowflakeSinkConfig, SnowflakeSourceConfig, TlsConfigSpec};
use deltaring_core::deterministic_hash64;
use serde_json::{json, Map, Value};

use crate::auth_jwt::{
    read_pem_from_path_or_inline, rsa_public_key_sha256_fp, sign_rs256_jwt, unix_epoch_secs,
    CachedBearerToken, DEFAULT_TOKEN_REFRESH_SKEW,
};
use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, HttpResponse, SyncHttpClient,
    DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};

const JWT_LIFETIME_SECS: u64 = 55 * 60;
const MAX_TRANSIENT_RETRIES: usize = 3;
const INITIAL_POLL_MS: u64 = 15;
const MAX_POLL_MS: u64 = 500;

/// Normalizes a Snowflake account identifier for Key-Pair JWT `iss`/`sub` claims:
/// strips any region/cloud suffix starting at the first `.` and converts to ASCII uppercase.
pub fn normalize_snowflake_account(account: &str) -> String {
    let trimmed = account.trim();
    trimmed.split('.').next().unwrap_or(trimmed).to_ascii_uppercase()
}

/// Computes a deterministic RFC 4122 v5-shaped UUID `requestId` for Snowflake `/api/v2/statements`
/// idempotent replay from `(txn_label, stmt_idx)` using `deterministic_hash64`.
pub fn deterministic_request_id(txn_label: &str, stmt_idx: u64) -> String {
    let hi = deterministic_hash64(format!("sf:req:hi:{txn_label}:{stmt_idx}").as_bytes());
    let lo = deterministic_hash64(format!("sf:req:lo:{txn_label}:{stmt_idx}").as_bytes());
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&hi.to_be_bytes());
    b[8..].copy_from_slice(&lo.to_be_bytes());
    b[6] = (b[6] & 0x0F) | 0x50;
    b[8] = (b[8] & 0x3F) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

#[derive(Clone, Debug)]
pub struct SnowflakeClientConfig {
    pub account: String,
    pub user: String,
    pub role: Option<String>,
    pub warehouse: Option<String>,
    pub database: String,
    pub schema: String,
    pub base_url: String,
    pub private_key_pem: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl SnowflakeClientConfig {
    #[allow(clippy::too_many_arguments)]
    fn build(
        ctx: &str, account: &str, user: &str, role: Option<&str>, warehouse: Option<&str>,
        database: &str, schema: &str, base_url: String, key_path: Option<&Path>,
        key_pem: Option<&str>, conn_ms: u64, io_ms: u64, tls: Option<TlsConfigSpec>,
    ) -> Result<Self, ConnectorError> {
        let private_key_pem = read_pem_from_path_or_inline(key_path, key_pem, ctx)?;
        let clean_opt = |o: Option<&str>| o.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
        Ok(Self {
            account: account.trim().to_string(),
            user: user.trim().to_string(),
            role: clean_opt(role),
            warehouse: clean_opt(warehouse),
            database: database.trim().to_string(),
            schema: schema.trim().to_string(),
            base_url,
            private_key_pem,
            connect_timeout: Duration::from_millis(conn_ms.max(100)),
            io_timeout: Duration::from_millis(io_ms.max(100)),
            tls,
        })
    }

    pub fn from_source_config(cfg: &SnowflakeSourceConfig) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        Self::build(
            "source.snowflake", &cfg.account, &cfg.user, cfg.role.as_deref(),
            cfg.warehouse.as_deref(), &cfg.database, &cfg.schema, cfg.resolved_base_url(),
            cfg.private_key_path.as_deref(), cfg.private_key_pem.as_ref().map(|s| s.as_str()),
            cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.clone(),
        )
    }

    pub fn from_sink_config(cfg: &SnowflakeSinkConfig) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        Self::build(
            "sink.snowflake", &cfg.account, &cfg.user, cfg.role.as_deref(),
            cfg.warehouse.as_deref(), &cfg.database, &cfg.schema, cfg.resolved_base_url(),
            cfg.private_key_path.as_deref(), cfg.private_key_pem.as_ref().map(|s| s.as_str()),
            cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.clone(),
        )
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnowflakeColumnMeta {
    pub name: String, pub sf_type: String, pub nullable: bool,
    pub precision: Option<u8>, pub scale: Option<i8>, pub length: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StatementStats {
    pub num_rows_inserted: u64, pub num_rows_updated: u64,
    pub num_rows_deleted: u64, pub num_duplicate_rows_updated: u64,
}

#[derive(Clone, Debug, Default)]
pub struct StatementResult {
    pub statement_handle: String, pub num_rows: u64, pub total_partitions: usize,
    pub partition_row_counts: Vec<u64>, pub columns: Vec<SnowflakeColumnMeta>,
    pub data: Vec<Vec<Option<String>>>, pub stats: StatementStats,
}

/// Pure Safe-Rust pooled HTTPS client for Snowflake SQL REST API v2.
#[derive(Clone, Debug)]
pub struct SnowflakeClient {
    cfg: Arc<SnowflakeClientConfig>,
    http: SyncHttpClient,
    token_cache: CachedBearerToken,
    norm_account: String,
    norm_user: String,
    public_key_fp: String,
}

impl SnowflakeClient {
    pub fn new(cfg: SnowflakeClientConfig) -> Result<Self, ConnectorError> {
        let public_key_fp = rsa_public_key_sha256_fp(&cfg.private_key_pem)?;
        let norm_account = normalize_snowflake_account(&cfg.account);
        let norm_user = cfg.user.trim().to_ascii_uppercase();
        if norm_account.is_empty() || norm_user.is_empty() {
            return Err(ConnectorError::InvalidInput("Snowflake account and user must be non-empty".into()));
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout, io_timeout: cfg.io_timeout,
            max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES, max_redirects: 4, tls: cfg.tls.clone(),
        })?;
        Ok(Self {
            cfg: Arc::new(cfg), http,
            token_cache: CachedBearerToken::with_skew(DEFAULT_TOKEN_REFRESH_SKEW),
            norm_account, norm_user, public_key_fp,
        })
    }

    pub fn from_source_config(cfg: &SnowflakeSourceConfig) -> Result<Self, ConnectorError> {
        Self::new(SnowflakeClientConfig::from_source_config(cfg)?)
    }

    pub fn from_sink_config(cfg: &SnowflakeSinkConfig) -> Result<Self, ConnectorError> {
        Self::new(SnowflakeClientConfig::from_sink_config(cfg)?)
    }

    pub fn normalized_account(&self) -> &str { &self.norm_account }
    pub fn normalized_user(&self) -> &str { &self.norm_user }
    pub fn public_key_fingerprint(&self) -> &str { &self.public_key_fp }
    pub fn database(&self) -> &str { &self.cfg.database }
    pub fn schema(&self) -> &str { &self.cfg.schema }
    pub fn base_url(&self) -> &str { &self.cfg.base_url }

    /// Returns a cached RS256 Key-Pair JWT (`55m` lifetime, `60s` refresh skew), minting on miss.
    pub fn mint_jwt(&self) -> Result<String, ConnectorError> {
        self.token_cache.get_or_refresh(|| {
            let iat = unix_epoch_secs();
            let exp = iat.saturating_add(JWT_LIFETIME_SECS);
            let sub = format!("{}.{}", self.norm_account, self.norm_user);
            let iss = format!("{sub}.{}", self.public_key_fp);
            let header = json!({ "alg": "RS256", "typ": "JWT" });
            let claims = json!({ "iss": iss, "sub": sub, "iat": iat, "exp": exp });
            let jwt = sign_rs256_jwt(&header.to_string(), &claims.to_string(), &self.cfg.private_key_pem)?;
            Ok((jwt, Duration::from_secs(JWT_LIFETIME_SECS)))
        })
    }

    /// Executes a SQL statement via `POST /api/v2/statements`, handling `401` JWT refresh retry,
    /// `429`/`503` transient backoff, and `202 Accepted` async statement polling until `200 OK`.
    pub fn execute_sql(&self, sql: &str, request_id: Option<&str>) -> Result<StatementResult, ConnectorError> {
        let mut payload = Map::from_iter([
            ("statement".into(), Value::String(sql.to_string())),
            ("timeout".into(), json!(self.cfg.io_timeout.as_secs().max(1))),
            ("database".into(), Value::String(self.cfg.database.clone())),
            ("schema".into(), Value::String(self.cfg.schema.clone())),
        ]);
        if let Some(ref wh) = self.cfg.warehouse { payload.insert("warehouse".into(), Value::String(wh.clone())); }
        if let Some(ref role) = self.cfg.role { payload.insert("role".into(), Value::String(role.clone())); }
        let body = serde_json::to_vec(&Value::Object(payload))
            .map_err(|e| ConnectorError::Protocol(format!("serialize Snowflake statement body: {e}")))?;

        let resp = self.send_statement_post(request_id, &body)?;
        match resp.status {
            200 => parse_statement_result(&resp.body),
            202 => {
                let (handle, status_url) = parse_async_handle(&resp.body)?;
                self.poll_statement(&handle, status_url.as_deref())
            }
            _ => Err(snowflake_http_error("POST /api/v2/statements", &resp)),
        }
    }

    /// Streams a specific result partition (`GET /api/v2/statements/{handle}?partition={idx}`).
    pub fn fetch_partition(&self, handle: &str, partition_idx: usize) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
        let url = format!("{}/api/v2/statements/{}?partition={partition_idx}", self.cfg.base_url, uri_encode_component(handle));
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut backoff_ms = INITIAL_POLL_MS;
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            let resp = self.send_authed(HttpMethod::Get, &url, b"")?;
            match resp.status {
                200 => return parse_partition_data(&resp.body),
                202 if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(MAX_POLL_MS);
                }
                429 | 503 if attempt < MAX_TRANSIENT_RETRIES => {
                    std::thread::sleep(Duration::from_millis(25u64 << attempt));
                }
                _ => return Err(snowflake_http_error("GET /api/v2/statements partition", &resp)),
            }
        }
        Err(ConnectorError::Transport(format!("Snowflake partition {partition_idx} fetch exhausted retries for '{handle}'")))
    }

    fn poll_statement(&self, handle: &str, status_url: Option<&str>) -> Result<StatementResult, ConnectorError> {
        let poll_url = match status_url {
            Some(u) if u.starts_with("http://") || u.starts_with("https://") => u.to_string(),
            Some(u) if u.starts_with('/') => format!("{}{u}", self.cfg.base_url),
            _ => format!("{}/api/v2/statements/{}", self.cfg.base_url, uri_encode_component(handle)),
        };
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut sleep_ms = INITIAL_POLL_MS;
        loop {
            let resp = self.send_authed(HttpMethod::Get, &poll_url, b"")?;
            match resp.status {
                200 => return parse_statement_result(&resp.body),
                202 | 429 | 503 if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(sleep_ms));
                    sleep_ms = (sleep_ms * 2).min(MAX_POLL_MS);
                }
                202 => return Err(ConnectorError::Transport(format!("Snowflake async statement '{handle}' timed out"))),
                _ => return Err(snowflake_http_error("GET /api/v2/statements poll", &resp)),
            }
        }
    }

    fn send_statement_post(&self, request_id: Option<&str>, body: &[u8]) -> Result<HttpResponse, ConnectorError> {
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            let url = match (request_id, attempt > 0) {
                (Some(rid), true) => format!("{}/api/v2/statements?requestId={}&retry=true", self.cfg.base_url, uri_encode_component(rid)),
                (Some(rid), false) => format!("{}/api/v2/statements?requestId={}", self.cfg.base_url, uri_encode_component(rid)),
                (None, _) => format!("{}/api/v2/statements", self.cfg.base_url),
            };
            let resp = self.send_authed(HttpMethod::Post, &url, body)?;
            if matches!(resp.status, 429 | 503) && attempt < MAX_TRANSIENT_RETRIES {
                std::thread::sleep(Duration::from_millis(25u64 << attempt));
                continue;
            }
            return Ok(resp);
        }
        Err(ConnectorError::Transport("Snowflake statement request exhausted retries".into()))
    }

    fn send_authed(&self, method: HttpMethod, url: &str, body: &[u8]) -> Result<HttpResponse, ConnectorError> {
        for attempt in 0..2 {
            let jwt = self.mint_jwt()?;
            let mut hdrs = vec![
                ("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT"),
                ("Accept", "application/json"),
                ("Accept-Encoding", "identity"),
                ("User-Agent", "DeltaRing/0.4"),
            ];
            if method == HttpMethod::Post { hdrs.push(("Content-Type", "application/json")); }
            let resp = self.http.send(method, url, &HttpAuth::Bearer(jwt), &hdrs, body)
                .map_err(|e| ConnectorError::Transport(format!("Snowflake HTTP error: {e}")))?;
            if resp.status == 401 && attempt == 0 {
                self.token_cache.invalidate();
                continue;
            }
            return Ok(resp);
        }
        Err(ConnectorError::Transport("Snowflake auth retry exhausted".into()))
    }
}

fn parse_async_handle(body: &[u8]) -> Result<(String, Option<String>), ConnectorError> {
    let v: Value = serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake 202 JSON: {e}")))?;
    let handle = v.get("statementHandle").and_then(Value::as_str).filter(|s| !s.is_empty())
        .ok_or_else(|| ConnectorError::Protocol("Snowflake 202 response missing statementHandle".into()))?.to_string();
    Ok((handle, v.get("statementStatusUrl").and_then(Value::as_str).map(String::from)))
}

fn parse_data_matrix(val: &Value) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
    let Some(rows_arr) = val.get("data").and_then(Value::as_array) else { return Ok(Vec::new()); };
    rows_arr.iter().map(|r| {
        let cells = r.as_array().ok_or_else(|| ConnectorError::Protocol("Snowflake data row is not a JSON array".into()))?;
        Ok(cells.iter().map(|c| match c {
            Value::Null => None, Value::String(s) => Some(s.clone()), other => Some(other.to_string()),
        }).collect())
    }).collect()
}

fn parse_partition_data(body: &[u8]) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
    let v: Value = serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake partition JSON: {e}")))?;
    parse_data_matrix(&v)
}

fn parse_statement_result(body: &[u8]) -> Result<StatementResult, ConnectorError> {
    let v: Value = serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("invalid Snowflake statement JSON: {e}")))?;
    let statement_handle = v.get("statementHandle").and_then(Value::as_str).unwrap_or_default().to_string();
    let data = parse_data_matrix(&v)?;
    let meta = v.get("resultSetMetaData");
    let num_rows = meta.and_then(|m| m.get("numRows")).and_then(Value::as_u64).unwrap_or(data.len() as u64);
    let partition_row_counts: Vec<u64> = meta.and_then(|m| m.get("partitionInfo")).and_then(Value::as_array)
        .map(|arr| arr.iter().map(|p| p.get("rowCount").and_then(Value::as_u64).unwrap_or(0)).collect())
        .unwrap_or_default();
    let total_partitions = if !partition_row_counts.is_empty() { partition_row_counts.len() } else if !data.is_empty() { 1 } else { 0 };
    let columns = meta.and_then(|m| m.get("rowType")).and_then(Value::as_array).map(|arr| {
        arr.iter().map(|c| SnowflakeColumnMeta {
            name: c.get("name").and_then(Value::as_str).unwrap_or_default().to_string(),
            sf_type: c.get("type").and_then(Value::as_str).unwrap_or("text").to_string(),
            nullable: c.get("nullable").and_then(Value::as_bool).unwrap_or(true),
            precision: c.get("precision").and_then(Value::as_u64).and_then(|x| u8::try_from(x).ok()),
            scale: c.get("scale").and_then(Value::as_i64).and_then(|x| i8::try_from(x).ok()),
            length: c.get("length").and_then(Value::as_u64).and_then(|x| u32::try_from(x).ok()),
        }).collect()
    }).unwrap_or_default();
    let sv = v.get("stats");
    let stat = |k| sv.and_then(|s| s.get(k)).and_then(Value::as_u64).unwrap_or(0);
    let stats = StatementStats {
        num_rows_inserted: stat("numRowsInserted"), num_rows_updated: stat("numRowsUpdated"),
        num_rows_deleted: stat("numRowsDeleted"), num_duplicate_rows_updated: stat("numDuplicateRowsUpdated"),
    };
    Ok(StatementResult { statement_handle, num_rows, total_partitions, partition_row_counts, columns, data, stats })
}

fn snowflake_http_error(ctx: &str, resp: &HttpResponse) -> ConnectorError {
    let detail = serde_json::from_slice::<Value>(&resp.body).ok().map(|v| format!(
        "code={} sqlState={} message={}",
        v.get("code").and_then(Value::as_str).unwrap_or(""),
        v.get("sqlState").and_then(Value::as_str).unwrap_or(""),
        v.get("message").and_then(Value::as_str).unwrap_or(""),
    )).unwrap_or_else(|| resp.body_lossy());
    if resp.status >= 500 || matches!(resp.status, 401 | 403 | 429) {
        ConnectorError::Transport(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    } else {
        ConnectorError::Protocol(format!("Snowflake {ctx} failed HTTP {}: {detail}", resp.status))
    }
}
