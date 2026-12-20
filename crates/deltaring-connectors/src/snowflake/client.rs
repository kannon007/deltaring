//! Snowflake SQL REST API v2 (`/api/v2/statements`) Key-Pair RS256 JWT Client (`snowflake::client`).
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`, bounded pure-Rust `gzip` decompression):
//! - Cached parsed RS256 `SigningKey` (`X-Snowflake-Authorization-Token-Type: KEYPAIR_JWT`),
//!   55m cache, 60s skew refresh, race-free `401` `invalidate_if_matches` retry.
//! - Deterministic RFC 4122 UUID `requestId` derived from `deterministic_hash64(txn_label, stmt_idx)`.
//! - Same-origin & HTTPS validation on `statementStatusUrl`, full `io_timeout` `202` partition polling.

#![forbid(unsafe_code)]

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use deltaring_connector::{ConnectorError, SnowflakeSinkConfig, SnowflakeSourceConfig, TlsConfigSpec};
use deltaring_core::deterministic_hash64;
use rsa::pkcs1v15::SigningKey;
use serde_json::{json, Map, Value};
use sha2::Sha256;

use crate::auth_jwt::{
    read_pem_from_path_or_inline, rsa_signing_key_and_sha256_fp, scrub_error_text,
    sign_rs256_jwt_with_key, unix_epoch_secs, CachedBearerToken, DEFAULT_TOKEN_REFRESH_SKEW,
};
use crate::http_sync::{
    parse_http_url, resolve_redirect_url, uri_encode_component, validate_followup_url, HttpAuth,
    HttpClientConfig, HttpMethod, HttpResponse, ParsedHttpUrl, SyncHttpClient,
    DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};
pub use crate::snowflake::client_wire::{SnowflakeColumnMeta, StatementResult, StatementStats};
use crate::snowflake::client_wire::{
    parse_async_handle, parse_partition_data, parse_statement_result, snowflake_http_error,
};
use crate::snowflake::gzip::{decompress_gzip_bounded, is_gzip_content_encoding};

const JWT_LIFETIME_SECS: u64 = 55 * 60;
const MAX_TRANSIENT_RETRIES: usize = 3;
const INITIAL_POLL_MS: u64 = 15;
const MAX_POLL_MS: u64 = 500;

fn is_region_or_cloud_segment(seg: &str) -> bool {
    seg.contains('-')
        || matches!(
            seg.to_ascii_lowercase().as_str(),
            "global" | "privatelink" | "aws" | "gcp" | "azure" | "gov"
        )
}

/// Normalizes a Snowflake account identifier for Key-Pair JWT `iss`/`sub` claims:
/// - `locator.region[.cloud]` (e.g. `xy12345.us-east-1.aws`) -> `XY12345`
/// - `orgname.account_name` (e.g. `myorg.my_acct`) -> `MYORG-MY_ACCT`
/// - `orgname-account_name` -> `ORGNAME-ACCOUNT_NAME`
pub fn normalize_snowflake_account(account: &str) -> String {
    let trimmed = account.trim();
    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() >= 3 {
        parts[0].to_ascii_uppercase()
    } else if parts.len() == 2 {
        if is_region_or_cloud_segment(parts[1]) {
            parts[0].to_ascii_uppercase()
        } else {
            format!("{}-{}", parts[0].to_ascii_uppercase(), parts[1].to_ascii_uppercase())
        }
    } else {
        trimmed.to_ascii_uppercase()
    }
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

#[derive(Clone)]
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

impl fmt::Debug for SnowflakeClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnowflakeClientConfig")
            .field("account", &self.account)
            .field("user", &self.user)
            .field("role", &self.role)
            .field("warehouse", &self.warehouse)
            .field("database", &self.database)
            .field("schema", &self.schema)
            .field("base_url", &self.base_url)
            .field("private_key_pem", &"***REDACTED***")
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .finish()
    }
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

/// Pure Safe-Rust pooled HTTPS client for Snowflake SQL REST API v2.
#[derive(Clone)]
pub struct SnowflakeClient {
    cfg: Arc<SnowflakeClientConfig>,
    origin: ParsedHttpUrl,
    http: SyncHttpClient,
    signing_key: Arc<SigningKey<Sha256>>,
    token_cache: CachedBearerToken,
    norm_account: String,
    norm_user: String,
    public_key_fp: String,
}

impl fmt::Debug for SnowflakeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnowflakeClient")
            .field("cfg", &self.cfg)
            .field("norm_account", &self.norm_account)
            .field("norm_user", &self.norm_user)
            .field("public_key_fp", &self.public_key_fp)
            .field("signing_key", &"***REDACTED***")
            .field("token_cache", &self.token_cache)
            .finish()
    }
}

impl SnowflakeClient {
    pub fn new(cfg: SnowflakeClientConfig) -> Result<Self, ConnectorError> {
        let origin = parse_http_url(&cfg.base_url).map_err(|e| ConnectorError::InvalidInput(e.to_string()))?;
        let (signing_key, public_key_fp) = rsa_signing_key_and_sha256_fp(&cfg.private_key_pem)?;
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
            cfg: Arc::new(cfg), origin, http, signing_key,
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

    /// Returns a cached RS256 Key-Pair JWT (`55m` lifetime, `60s` refresh skew), minting via cached SigningKey.
    pub fn mint_jwt(&self) -> Result<String, ConnectorError> {
        self.token_cache.get_or_refresh(|| {
            let iat = unix_epoch_secs();
            let exp = iat.saturating_add(JWT_LIFETIME_SECS);
            let sub = format!("{}.{}", self.norm_account, self.norm_user);
            let iss = format!("{sub}.{}", self.public_key_fp);
            let header = json!({ "alg": "RS256", "typ": "JWT" });
            let claims = json!({ "iss": iss, "sub": sub, "iat": iat, "exp": exp });
            let jwt = sign_rs256_jwt_with_key(&header.to_string(), &claims.to_string(), &self.signing_key);
            Ok((jwt, Duration::from_secs(JWT_LIFETIME_SECS)))
        })
    }

    pub fn execute_sql(&self, sql: &str, request_id: Option<&str>) -> Result<StatementResult, ConnectorError> {
        self.execute_sql_retryable(sql, request_id, false)
    }

    /// Executes a SQL statement via `POST /api/v2/statements`, passing `&retry=true` on replay.
    pub fn execute_sql_retryable(
        &self, sql: &str, request_id: Option<&str>, is_retry: bool,
    ) -> Result<StatementResult, ConnectorError> {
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

        let (resp, used_jwt) = self.send_statement_post(request_id, is_retry, &body)?;
        match resp.status {
            200 => parse_statement_result(&resp.body),
            202 => {
                let (handle, status_url) = parse_async_handle(&resp.body)?;
                self.poll_statement(&handle, status_url.as_deref())
            }
            _ => Err(snowflake_http_error("POST /api/v2/statements", &resp, &used_jwt)),
        }
    }

    /// Streams a specific result partition (`GET /api/v2/statements/{handle}?partition={idx}`),
    /// polling `202 Accepted` until `io_timeout` deadline.
    pub fn fetch_partition(&self, handle: &str, partition_idx: usize) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
        let url = format!("{}/api/v2/statements/{}?partition={partition_idx}", self.cfg.base_url, uri_encode_component(handle));
        let deadline = Instant::now() + self.cfg.io_timeout;
        let (mut backoff_ms, mut transient_attempts) = (INITIAL_POLL_MS, 0usize);
        loop {
            let (resp, used_jwt) = self.send_authed(HttpMethod::Get, &url, b"")?;
            match resp.status {
                200 => return parse_partition_data(&resp.body),
                202 if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(backoff_ms));
                    backoff_ms = (backoff_ms * 2).min(MAX_POLL_MS);
                }
                202 => return Err(ConnectorError::Transport(format!("Snowflake partition {partition_idx} timed out for '{handle}'"))),
                429 | 503 if transient_attempts < MAX_TRANSIENT_RETRIES && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(25u64 << transient_attempts));
                    transient_attempts += 1;
                }
                _ => return Err(snowflake_http_error("GET /api/v2/statements partition", &resp, &used_jwt)),
            }
        }
    }

    fn poll_statement(&self, handle: &str, status_url: Option<&str>) -> Result<StatementResult, ConnectorError> {
        let poll_url = match status_url.map(str::trim).filter(|s| !s.is_empty()) {
            Some(u) => {
                let resolved = resolve_redirect_url(&self.origin, u).map_err(|e| ConnectorError::Transport(e.to_string()))?;
                let parsed = validate_followup_url(&self.origin, &self.origin, &resolved, false, "Snowflake statementStatusUrl")
                    .map_err(|e| ConnectorError::Transport(e.to_string()))?;
                format!("{}://{}{}", parsed.scheme.as_str(), parsed.host_header, parsed.path_and_query)
            }
            None => format!("{}/api/v2/statements/{}", self.cfg.base_url, uri_encode_component(handle)),
        };
        let deadline = Instant::now() + self.cfg.io_timeout;
        let mut sleep_ms = INITIAL_POLL_MS;
        loop {
            let (resp, used_jwt) = self.send_authed(HttpMethod::Get, &poll_url, b"")?;
            match resp.status {
                200 => return parse_statement_result(&resp.body),
                202 | 429 | 503 if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(sleep_ms));
                    sleep_ms = (sleep_ms * 2).min(MAX_POLL_MS);
                }
                202 => return Err(ConnectorError::Transport(format!("Snowflake async statement '{handle}' timed out"))),
                _ => return Err(snowflake_http_error("GET /api/v2/statements poll", &resp, &used_jwt)),
            }
        }
    }

    fn send_statement_post(
        &self, request_id: Option<&str>, is_retry: bool, body: &[u8],
    ) -> Result<(HttpResponse, String), ConnectorError> {
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            let url = match (request_id, is_retry || attempt > 0) {
                (Some(rid), true) => format!("{}/api/v2/statements?requestId={}&retry=true", self.cfg.base_url, uri_encode_component(rid)),
                (Some(rid), false) => format!("{}/api/v2/statements?requestId={}", self.cfg.base_url, uri_encode_component(rid)),
                (None, _) => format!("{}/api/v2/statements", self.cfg.base_url),
            };
            let (resp, jwt) = self.send_authed(HttpMethod::Post, &url, body)?;
            if matches!(resp.status, 429 | 503) && attempt < MAX_TRANSIENT_RETRIES {
                std::thread::sleep(Duration::from_millis(25u64 << attempt));
                continue;
            }
            return Ok((resp, jwt));
        }
        Err(ConnectorError::Transport("Snowflake statement request exhausted retries".into()))
    }

    fn send_authed(&self, method: HttpMethod, url: &str, body: &[u8]) -> Result<(HttpResponse, String), ConnectorError> {
        for attempt in 0..2 {
            let jwt = self.mint_jwt()?;
            let mut hdrs = vec![
                ("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT"),
                ("Accept", "application/json"),
                ("Accept-Encoding", "identity"),
                ("User-Agent", "DeltaRing/0.4"),
            ];
            if method == HttpMethod::Post { hdrs.push(("Content-Type", "application/json")); }
            let mut resp = self.http.send(method, url, &HttpAuth::Bearer(jwt.clone()), &hdrs, body)
                .map_err(|e| ConnectorError::Transport(scrub_error_text(format!("Snowflake HTTP error: {e}"), &[&jwt])))?;
            if resp.status == 401 && attempt == 0 {
                self.token_cache.invalidate_if_matches(&jwt);
                continue;
            }
            if is_gzip_content_encoding(resp.header("content-encoding"))
                && (!resp.body.is_empty() || resp.status == 200)
            {
                let max_bytes = self.http.config().max_response_bytes;
                resp.body = decompress_gzip_bounded(&resp.body, max_bytes)
                    .map_err(|e| ConnectorError::Transport(scrub_error_text(e.to_string(), &[&jwt])))?;
                resp.headers.remove("content-encoding");
            }
            return Ok((resp, jwt));
        }
        Err(ConnectorError::Transport("Snowflake auth retry exhausted".into()))
    }
}
