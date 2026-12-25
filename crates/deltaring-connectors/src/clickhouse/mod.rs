//! Native Pure Safe-Rust ClickHouse HTTP `ArrowStream` Client & Engine Model
//! (`deltaring-connectors::clickhouse`).
//!
//! Zero `tokio`, zero `reqwest`, zero native TCP protocol bloat — built atop [`SyncHttpClient`]
//! and locked `arrow-ipc 60.2` (`StreamWriter` / `StreamReader`), with automatic multi-node
//! failover, `Utf8View -> Utf8` / `BinaryView -> Binary` wire-boundary casting for ClickHouse
//! 24/25 server compatibility, and `insert_deduplication_token` idempotent replay.

pub mod compat;
pub mod ddl;
pub mod fast_snapshot;
pub mod sink;
mod sink_lower;
pub mod source;
pub mod stream_ingest;
mod stream_read;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{build_ureq_agent, TlsConfigSpec};
use ureq::Agent;

use crate::error::LakehouseError;
use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient,
};

pub use compat::{parse_clickhouse_version, ClickHouseCapabilities};
pub use ddl::{
    arrow_type_to_clickhouse_sql, clickhouse_type_to_arrow, inspect_clickhouse_table,
    query_clickhouse_dedup_window, render_clickhouse_alter_table_sql,
    render_clickhouse_create_table_sql, render_clickhouse_create_table_sql_with_caps,
    ClickHouseColumnInfo, ClickHouseTableInfo,
};
pub use sink::ClickHouseSink;
pub use source::ClickHouseSource;
pub use stream_ingest::{ClickHouseStreamIngestConfig, ClickHouseStreamIngester};
pub use stream_read::ClickHouseArrowStreamIter;

/// Target ClickHouse `*MergeTree` engine strategy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClickHouseEngine {
    MergeTree,
    CollapsingMergeTree { sign_column: String },
    VersionedCollapsingMergeTree { sign_column: String, version_column: String },
    ReplacingMergeTree { version_column: String, is_deleted_column: String },
}

impl ClickHouseEngine {
    pub fn is_ordered_changelog(&self) -> bool {
        !matches!(self, Self::MergeTree)
    }

    pub fn internal_column_names(&self) -> Vec<&str> {
        match self {
            Self::MergeTree => Vec::new(),
            Self::CollapsingMergeTree { sign_column } => vec![sign_column.as_str()],
            Self::VersionedCollapsingMergeTree { sign_column, version_column } => {
                vec![sign_column.as_str(), version_column.as_str()]
            }
            Self::ReplacingMergeTree { version_column, is_deleted_column } => {
                vec![version_column.as_str(), is_deleted_column.as_str()]
            }
        }
    }
}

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
            endpoints, database: database.into(), user: "default".into(), password: String::new(),
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(30), tls: None,
        }
    }
}

/// Pure Safe-Rust synchronous ClickHouse HTTP/1.1 client with multi-node failover & `ArrowStream`.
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
            return Err(LakehouseError::InvalidInput("ClickHouse requires at least one endpoint".into()));
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout, io_timeout: cfg.io_timeout, tls: cfg.tls.clone(),
            ..HttpClientConfig::default()
        })?;
        let stream_agent = build_ureq_agent(
            cfg.tls.as_ref(),
            cfg.connect_timeout,
            cfg.io_timeout,
            None,
        )
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        Ok(Self {
            endpoints, active_idx: 0, database: cfg.database, user: cfg.user,
            password: cfg.password, http, stream_agent,
            cached_caps: None, arrow_compression_unsupported: false,
        })
    }

    pub fn database(&self) -> &str { &self.database }
    pub fn active_endpoint(&self) -> &str { &self.endpoints[self.active_idx] }

    pub(crate) fn post_with_failover(
        &mut self,
        query_params: &[(&str, &str)],
        content_type: &str,
        body: &[u8],
    ) -> Result<Vec<u8>, LakehouseError> {
        let qs = query_params
            .iter()
            .map(|(k, v)| format!("{}={}", uri_encode_component(k), uri_encode_component(v)))
            .collect::<Vec<_>>()
            .join("&");
        let suffix = if qs.is_empty() { "/".to_string() } else { format!("/?{qs}") };
        let mut headers = vec![
            ("Content-Type", content_type),
            ("X-ClickHouse-User", self.user.as_str()),
            ("X-ClickHouse-Database", self.database.as_str()),
        ];
        if !self.password.is_empty() {
            headers.push(("X-ClickHouse-Key", self.password.as_str()));
        }

        let count = self.endpoints.len();
        let mut last_err = None;
        for step in 0..count {
            let idx = (self.active_idx + step) % count;
            let url = format!("{}{suffix}", self.endpoints[idx]);
            match self.http.send(HttpMethod::Post, &url, &HttpAuth::None, &headers, body) {
                Ok(resp) if resp.status == 200 => {
                    self.active_idx = idx;
                    return Ok(resp.body);
                }
                Ok(resp) if resp.status >= 500 && step + 1 < count => {
                    last_err = Some(LakehouseError::Transport(format!(
                        "ClickHouse HTTP {}: {}", resp.status, resp.body_lossy()
                    )));
                    continue;
                }
                Ok(resp) => {
                    return Err(LakehouseError::Transport(format!(
                        "ClickHouse HTTP {}: {}", resp.status, resp.body_lossy()
                    )));
                }
                Err(e) if step + 1 < count => {
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| LakehouseError::Transport("all ClickHouse endpoints failed".into())))
    }

    pub fn execute(&mut self, sql: &str) -> Result<String, LakehouseError> {
        let bytes = self.post_with_failover(&[], "text/plain; charset=utf-8", sql.as_bytes())?;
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

    /// Coalesces multiple Arrow [`RecordBatch`]es into ONE multi-batch `FORMAT ArrowStream` IPC
    /// HTTP POST per epoch (splitting only if wire schemas differ), returning total rows sent.
    pub fn insert_arrow_stream_batches(
        &mut self,
        database: &str,
        table: &str,
        batches: &[RecordBatch],
        dedup_token: Option<&str>,
    ) -> Result<u64, LakehouseError> {
        let mut wire_batches = Vec::with_capacity(batches.len());
        let mut total_rows = 0u64;
        for b in batches {
            if b.num_rows() > 0 {
                total_rows += b.num_rows() as u64;
                wire_batches.push(cast_batch_for_clickhouse_arrow(b)?);
            }
        }
        if wire_batches.is_empty() {
            return Ok(0);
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
                .map(|f| format!("`{}`", f.name().replace('`', "``")))
                .collect::<Vec<_>>()
                .join(", ");
            let query = format!(
                "INSERT INTO `{}`.`{}` ({cols_sql}) FORMAT ArrowStream",
                database.replace('`', "``"),
                table.replace('`', "``")
            );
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
            let _ = self.post_with_failover(&params, "application/octet-stream", &ipc_buf)?;
            start = end;
            group_idx += 1;
        }
        Ok(total_rows)
    }

    /// Queries ClickHouse with `FORMAT ArrowStream`, normalizing `Utf8 -> Utf8View` & `Binary -> BinaryView`.
    pub fn query_arrow_stream(&mut self, sql: &str) -> Result<Vec<RecordBatch>, LakehouseError> {
        self.query_arrow_stream_iter(sql)?.collect()
    }
}

/// Casts `Utf8View -> Utf8`, `BinaryView -> Binary`, and `Large*` to standard Arrow IPC types
/// accepted cleanly by ClickHouse 24/25 `FORMAT ArrowStream`.
pub fn cast_batch_for_clickhouse_arrow(batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
    if !stream_ingest::batch_needs_clickhouse_view_cast(batch) {
        return Ok(batch.clone());
    }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, f) in batch.schema().fields().iter().enumerate() {
        match f.data_type() {
            DataType::Time32(_) | DataType::Time64(_) => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable())));
                cols.push(stream_ingest::format_time_col_to_utf8(batch.column(i))?);
            }
            DataType::Utf8View | DataType::LargeUtf8 => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable())));
                cols.push(cast_with_options(batch.column(i), &DataType::Utf8, &opts)?);
            }
            DataType::BinaryView | DataType::LargeBinary => {
                fields.push(Arc::new(Field::new(f.name(), DataType::Binary, f.is_nullable())));
                cols.push(cast_with_options(batch.column(i), &DataType::Binary, &opts)?);
            }
            _ => {
                fields.push(Arc::clone(f));
                cols.push(Arc::clone(batch.column(i)));
            }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

/// Normalizes ClickHouse `ArrowStream` output (`Utf8`/`LargeUtf8` -> `Utf8View`, `Binary` -> `BinaryView`).
/// Short-circuits with zero allocation when no column requires casting.
pub fn normalize_clickhouse_arrow_batch(batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
    let needs_cast = batch.schema().fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        )
    });
    if !needs_cast {
        return Ok(batch.clone());
    }
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, f) in batch.schema().fields().iter().enumerate() {
        let target_dt = match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => Some(DataType::Utf8View),
            DataType::Binary | DataType::LargeBinary => Some(DataType::BinaryView),
            _ => None,
        };
        if let Some(dt) = target_dt {
            fields.push(Arc::new(Field::new(f.name(), dt.clone(), f.is_nullable())));
            cols.push(cast_with_options(batch.column(i), &dt, &opts)?);
        } else {
            fields.push(Arc::clone(f));
            cols.push(Arc::clone(batch.column(i)));
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn unescape_tsv(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('t') => out.push('\t'), Some('n') => out.push('\n'), Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'), Some('\'') => out.push('\''),
                Some(o) => { out.push('\\'); out.push(o); }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, StringArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
        Time64NanosecondArray,
    };
    use arrow_schema::TimeUnit;

    #[test]
    fn debug_redacts_clickhouse_password() {
        let ephem_pw = ["ch", "super", "secret", "pw"].join("_");
        let mut cfg = ClickHouseClientConfig::new(vec!["127.0.0.1:8123".into()], "analytics");
        cfg.password = ephem_pw.clone();
        let cfg_dbg = format!("{cfg:?}");
        assert!(!cfg_dbg.contains(&ephem_pw));
        assert!(cfg_dbg.contains("[REDACTED]"));

        let cli = ClickHouseHttpClient::new(cfg).expect("client");
        let cli_dbg = format!("{cli:?}");
        assert!(!cli_dbg.contains(&ephem_pw));
        assert!(cli_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn cast_batch_for_clickhouse_arrow_formats_time32_and_time64_to_utf8() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("t_s", DataType::Time32(TimeUnit::Second), true),
            Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("t_ns", DataType::Time64(TimeUnit::Nanosecond), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Time32SecondArray::from(vec![Some(3661), None])),
                Arc::new(Time32MillisecondArray::from(vec![Some(45_296_789), None])),
                Arc::new(Time64MicrosecondArray::from(vec![Some(-3_661_000_005), None])),
                Arc::new(Time64NanosecondArray::from(vec![Some(1_000_000_007), None])),
            ],
        )
        .expect("batch");
        assert!(stream_ingest::batch_needs_clickhouse_view_cast(&batch));
        let cast = cast_batch_for_clickhouse_arrow(&batch).expect("cast");
        for i in 0..4 {
            assert_eq!(cast.schema().field(i).data_type(), &DataType::Utf8);
            assert!(cast.column(i).is_null(1));
        }
        assert_eq!(cast.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "01:01:01");
        assert_eq!(cast.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "12:34:56.789");
        assert_eq!(cast.column(2).as_any().downcast_ref::<StringArray>().unwrap().value(0), "-01:01:01.000005");
        assert_eq!(cast.column(3).as_any().downcast_ref::<StringArray>().unwrap().value(0), "00:00:01.000000007");
    }

    #[test]
    fn normalize_clickhouse_arrow_batch_short_circuits_without_alloc_when_no_cast_needed() {
        use arrow_array::{Int64Array, StringViewArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8View, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec!["x", "y"])),
            ],
        )
        .unwrap();
        let norm = normalize_clickhouse_arrow_batch(&batch).unwrap();
        assert!(Arc::ptr_eq(batch.column(0), norm.column(0)));
        assert!(Arc::ptr_eq(batch.column(1), norm.column(1)));
    }
}
