//! Pure Safe-Rust Synchronous ClickHouse HTTP/1.1 Client (`clickhouse::http_client`).
//!
//! Separates idempotent read/DDL queries (`post_with_failover`) from `INSERT` mutations
//! (`post_single_endpoint`) so an ambiguous timeout or 5xx on node 1 can never duplicate writes
//! across non-replicated sibling endpoints.

#![forbid(unsafe_code)]

use std::fmt;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use deltaring_connector::{build_ureq_agent, TlsConfigSpec};
use ureq::Agent;

use crate::clickhouse::ddl::quote_ch_ident;
use crate::clickhouse::{
    cast_batch_for_clickhouse_arrow, ClickHouseArrowStreamIter, ClickHouseCapabilities,
};
use crate::error::LakehouseError;
use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient,
};

#[derive(Clone)]
pub struct ClickHouseClientConfig {
    pub endpoints: Vec<String>,
    pub database: String,
    pub user: String,
    pub password: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl fmt::Debug for ClickHouseClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseClientConfig")
            .field("endpoints", &self.endpoints)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ClickHouseClientConfig {
    pub fn new(endpoints: Vec<String>, database: impl Into<String>) -> Self {
        Self {
            endpoints,
            database: database.into(),
            user: "default".into(),
            password: String::new(),
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            tls: None,
        }
    }
}

/// Pure Safe-Rust synchronous ClickHouse HTTP/1.1 client with read/DDL failover, single-endpoint
/// `INSERT` safety, and `ArrowStream` transport.
#[derive(Clone)]
pub struct ClickHouseHttpClient {
    pub(crate) endpoints: Vec<String>,
    pub(crate) active_idx: usize,
    pub(crate) database: String,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) http: SyncHttpClient,
    pub(crate) stream_agent: Agent,
    pub(crate) cached_caps: Option<ClickHouseCapabilities>,
    pub(crate) arrow_compression_unsupported: bool,
}

impl fmt::Debug for ClickHouseHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseHttpClient")
            .field("endpoints", &self.endpoints)
            .field("active_idx", &self.active_idx)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

impl ClickHouseHttpClient {
    pub fn new(cfg: ClickHouseClientConfig) -> Result<Self, LakehouseError> {
        let endpoints: Vec<String> = cfg
            .endpoints
            .iter()
            .map(|e| {
                let t = e.trim().trim_end_matches('/');
                if t.starts_with("http://") || t.starts_with("https://") {
                    t.to_string()
                } else {
                    format!("http://{t}")
                }
            })
            .filter(|e| !e.is_empty())
            .collect();
        if endpoints.is_empty() {
            return Err(LakehouseError::InvalidInput(
                "ClickHouse requires at least one endpoint".into(),
            ));
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout,
            io_timeout: cfg.io_timeout,
            tls: cfg.tls.clone(),
            ..HttpClientConfig::default()
        })?;
        let stream_agent =
            build_ureq_agent(cfg.tls.as_ref(), cfg.connect_timeout, cfg.io_timeout, None)
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        Ok(Self {
            endpoints,
            active_idx: 0,
            database: cfg.database,
            user: cfg.user,
            password: cfg.password,
            http,
            stream_agent,
            cached_caps: None,
            arrow_compression_unsupported: false,
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn active_endpoint(&self) -> &str {
        &self.endpoints[self.active_idx]
    }

    fn build_query_suffix(query_params: &[(&str, &str)]) -> String {
        let qs = query_params
            .iter()
            .map(|(k, v)| format!("{}={}", uri_encode_component(k), uri_encode_component(v)))
            .collect::<Vec<_>>()
            .join("&");
        if qs.is_empty() {
            "/".to_string()
        } else {
            format!("/?{qs}")
        }
    }

    fn auth_headers<'a>(&'a self, content_type: &'a str) -> Vec<(&'a str, &'a str)> {
        let mut headers = vec![
            ("Content-Type", content_type),
            ("X-ClickHouse-User", self.user.as_str()),
            ("X-ClickHouse-Database", self.database.as_str()),
        ];
        if !self.password.is_empty() {
            headers.push(("X-ClickHouse-Key", self.password.as_str()));
        }
        headers
    }

    pub(crate) fn format_http_error(&self, status: u16, body: &[u8]) -> LakehouseError {
        let basic = (!self.password.is_empty()).then(|| {
            crate::auth_crypto::base64_encode(format!("{}:{}", self.user, self.password).as_bytes())
        });
        let mut secrets = Vec::with_capacity(2);
        if !self.password.is_empty() { secrets.push(self.password.as_str()); }
        if let Some(ref b) = basic { secrets.push(b.as_str()); }
        let snippet = crate::auth_jwt::sanitize_http_error_snippet(body, &secrets);
        LakehouseError::Transport(format!("ClickHouse HTTP {status}: {snippet}"))
    }

    /// Sends an HTTP POST with multi-node failover. Strictly for idempotent read, DDL, and
    /// metadata queries — NEVER for `INSERT` mutations!
    pub(crate) fn post_with_failover(
        &mut self,
        query_params: &[(&str, &str)],
        content_type: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, LakehouseError> {
        let suffix = Self::build_query_suffix(query_params);
        let headers = self.auth_headers(content_type);
        let count = self.endpoints.len();
        let mut last_err = None;
        for step in 0..count {
            let idx = (self.active_idx + step) % count;
            let url = format!("{}{suffix}", self.endpoints[idx]);
            match self.http.send(HttpMethod::Post, &url, &HttpAuth::None, &headers, body) {
                Ok(resp) if resp.status == 200 => { self.active_idx = idx; return Ok(resp.body); }
                Ok(resp) if resp.status >= 500 && step + 1 < count => {
                    last_err = Some(self.format_http_error(resp.status, &resp.body));
                    continue;
                }
                Ok(resp) => return Err(self.format_http_error(resp.status, &resp.body)),
                Err(e) if step + 1 < count => { last_err = Some(e); continue; }
                Err(e) => return Err(e),
            }
        }
        Err(last_err
            .unwrap_or_else(|| LakehouseError::Transport("all ClickHouse endpoints failed".into())))
    }

    /// Sends an HTTP POST strictly to `self.endpoints[self.active_idx]` with ZERO multi-node
    /// failover so `INSERT` requests cannot duplicate writes across non-replicated sibling nodes.
    pub(crate) fn post_single_endpoint(
        &self,
        query_params: &[(&str, &str)],
        content_type: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, LakehouseError> {
        let suffix = Self::build_query_suffix(query_params);
        let headers = self.auth_headers(content_type);
        let url = format!("{}{suffix}", self.endpoints[self.active_idx]);
        let resp = self.http.send(HttpMethod::Post, &url, &HttpAuth::None, &headers, body)?;
        if resp.status == 200 { return Ok(resp.body); }
        Err(self.format_http_error(resp.status, &resp.body))
    }

    pub fn execute_bytes(&mut self, sql: &str) -> Result<Vec<u8>, LakehouseError> {
        self.post_with_failover(&[], "text/plain; charset=utf-8", sql.as_bytes())
    }

    pub fn execute(&mut self, sql: &str) -> Result<String, LakehouseError> {
        let bytes = self.execute_bytes(sql)?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    pub fn query_tsv(&mut self, sql: &str) -> Result<Vec<Vec<String>>, LakehouseError> {
        let full = format!("{sql} FORMAT TabSeparated");
        let text = self.execute(&full)?;
        let mut rows = Vec::new();
        for line in text.lines() {
            rows.push(line.split('\t').map(unescape_tsv).collect());
        }
        Ok(rows)
    }

    /// Queries ClickHouse in `TabSeparated` format preserving SQL `NULL` (`\N`) as `None`
    /// while distinguishing an escaped literal `\\N` string as `Some("\\N")`.
    pub fn query_tsv_nullable(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, LakehouseError> {
        let full = format!("{sql} FORMAT TabSeparated");
        let text = self.execute(&full)?;
        let mut rows = Vec::new();
        for line in text.lines() {
            rows.push(
                line.split('\t')
                    .map(|cell| if cell == r"\N" { None } else { Some(unescape_tsv(cell)) })
                    .collect(),
            );
        }
        Ok(rows)
    }

    /// Queries ClickHouse in `TabSeparated` format returning raw unescaped bytes per cell
    /// (`None` for SQL `NULL` `\N`), preserving arbitrary binary and NUL bytes without UTF-8 loss.
    pub fn query_tsv_nullable_bytes(
        &mut self,
        sql: &str,
    ) -> Result<Vec<Vec<Option<Vec<u8>>>>, LakehouseError> {
        let full = format!("{sql} FORMAT TabSeparated");
        let raw = self.execute_bytes(&full)?;
        Ok(crate::clickhouse::source_sql::parse_tsv_nullable_bytes(&raw))
    }

    /// Coalesces multiple Arrow [`RecordBatch`]es into ONE multi-batch `FORMAT ArrowStream` IPC
    /// HTTP POST per schema group against the active endpoint (no write failover), returning total rows sent.
    pub fn insert_arrow_stream_batches(
        &mut self,
        database: &str,
        table: &str,
        batches: &[RecordBatch],
        dedup_token: Option<&str>,
    ) -> Result<u64, LakehouseError> {
        let (qdb, qtbl) = (quote_ch_ident(database)?, quote_ch_ident(table)?);
        let mut wire_batches = Vec::with_capacity(batches.len());
        let mut total_rows = 0u64;
        for b in batches {
            for f in b.schema().fields() {
                let _ = quote_ch_ident(f.name())?;
            }
            if b.num_rows() > 0 {
                total_rows += b.num_rows() as u64;
                wire_batches.push(cast_batch_for_clickhouse_arrow(b)?);
            }
        }
        if wire_batches.is_empty() {
            return Ok(0);
        }
        if dedup_token.is_some() && self.cached_caps.is_none() {
            let _ = self.server_capabilities()?;
        }
        let mut group_idx = 0usize;
        let mut start = 0usize;
        while start < wire_batches.len() {
            let schema = wire_batches[start].schema();
            let mut end = start + 1;
            while end < wire_batches.len() && wire_batches[end].schema() == schema {
                end += 1;
            }
            let cols_sql = schema
                .fields()
                .iter()
                .map(|f| quote_ch_ident(f.name()))
                .collect::<Result<Vec<_>, _>>()?
                .join(", ");
            let query = format!("INSERT INTO {qdb}.{qtbl} ({cols_sql}) FORMAT ArrowStream");
            let mut ipc_buf = Vec::new();
            {
                let mut writer = StreamWriter::try_new(&mut ipc_buf, schema.as_ref())
                    .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream encode init: {e}")))?;
                for wb in &wire_batches[start..end] {
                    writer
                        .write(wb)
                        .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream encode batch: {e}")))?;
                }
                writer
                    .finish()
                    .map_err(|e| LakehouseError::InvalidInput(format!("ArrowStream finish: {e}")))?;
            }
            let tok_owned = dedup_token.map(|t| {
                if group_idx == 0 { t.to_string() } else { format!("{t}_s{group_idx}") }
            });
            let mut params = vec![("query", query.as_str())];
            if let Some(ref tok) = tok_owned {
                params.push(("insert_deduplicate", "1"));
                if self.cached_caps.is_none_or(|c| c.supports_insert_dedup_token) {
                    params.push(("insert_deduplication_token", tok.as_str()));
                }
            }
            let _ = self.post_single_endpoint(&params, "application/octet-stream", &ipc_buf)?;
            start = end;
            group_idx += 1;
        }
        Ok(total_rows)
    }

    /// Queries ClickHouse with `FORMAT ArrowStream`, normalizing `Utf8 -> Utf8View` & `Binary -> BinaryView`.
    pub fn query_arrow_stream(&mut self, sql: &str) -> Result<Vec<RecordBatch>, LakehouseError> {
        self.query_arrow_stream_iter(sql)?.collect()
    }

    /// Executes `sql` with `SETTINGS max_block_size = <max_block_size>` and `FORMAT ArrowStream`,
    /// returning a true streaming iterator over normalized Arrow [`RecordBatch`]es.
    pub fn query_arrow_stream_iter_with_block_size(
        &mut self,
        sql: &str,
        max_block_size: usize,
    ) -> Result<ClickHouseArrowStreamIter, LakehouseError> {
        let bs = max_block_size.max(1);
        let trimmed = sql.trim().trim_end_matches(';').trim_end();
        let sql_with_settings = format!("{trimmed} SETTINGS max_block_size = {bs}");
        self.query_arrow_stream_iter(&sql_with_settings)
    }
}

fn unescape_tsv(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('0') => out.push('\0'),
                Some('b') => out.push('\x08'),
                Some('f') => out.push('\x0c'),
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'),
                Some('\'') => out.push('\''),
                Some(o) => {
                    out.push('\\');
                    out.push(o);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}
