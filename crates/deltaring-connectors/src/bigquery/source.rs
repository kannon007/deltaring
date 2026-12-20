//! Google BigQuery Zero-Scan-Cost `tabledata.list` & Incremental Query Source (`bigquery::source`).
//!
//! - `FullSnapshot` (`watermark_column == None`): O(1) offset splits over `numRows` calling free
//!   `tabledata.list` (`GET .../tables/{t}/data?startIndex=...&maxResults=...`).
//! - `IncrementalBatch` (`watermark_column == Some(col)`): parameterized SQL query
//!   `WHERE watermark > @last ... ORDER BY watermark` streaming `pageToken` pages into typed Arrow
//!   builders with `OpaqueCursor` persistence and `1-bit dlq_mask` isolation.
//! - `from_sink_config` enables zero-scan `deltaring reconcile` readback.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    BigQuerySinkConfig, BigQuerySourceConfig, ConnectorError, NamespaceFilter, OpaqueCursor,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::bigquery::client::{BigQueryClient, BqQueryParam, BqTableMeta};
use crate::bigquery::sql::{
    esc_ident, fq_table, normalize_watermark_param, unique_bq_job_id,
};
use crate::bigquery::types::{
    arrow_type_to_bq_type, bq_schema_to_arrow_schema, canonicalize_bq_type,
    decode_bq_rows_to_delta_batch,
};

/// Watermark cursor serialized inside [`OpaqueCursor`] for BigQuery `IncrementalBatch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BqWatermarkCursor {
    pub value: String,
    pub bq_type: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum BqSplitPayload {
    TableDataOffset { start_index: u64, max_rows: u64 },
    QueryPage { job_id: String, page_token: Option<String> },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum BqSplitCursor {
    TableDataOffset { start_index: u64, total_rows: u64 },
    QueryPage { job_id: String, page_token: Option<String>, exhausted: bool },
}

/// Pure Safe-Rust Google BigQuery batch snapshot, incremental watermark, and reconcile source.
pub struct BigQuerySource {
    client: BigQueryClient,
    table_id: TableId,
    dataset: String,
    bq_table: String,
    watermark_column: Option<String>,
    pk_columns: Vec<String>,
    page_rows: usize,
    split_rows: usize,
    pipeline_id: u32,
    cached_meta: Option<BqTableMeta>,
    cached_schema: Option<SchemaRef>,
    incremental_since: Option<BqWatermarkCursor>,
    incremental_until: Option<BqWatermarkCursor>,
    incremental_empty: bool,
    query_seq: u64,
}

impl BigQuerySource {
    pub fn from_config(cfg: &BigQuerySourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        let client = BigQueryClient::from_source_config(cfg)?;
        let table_id = TableId::with_catalog(cfg.project_id.trim(), cfg.dataset.trim(), cfg.table.trim());
        Ok(Self {
            client, table_id, dataset: cfg.dataset.trim().to_string(), bq_table: cfg.table.trim().to_string(),
            watermark_column: cfg.watermark_column.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(String::from),
            pk_columns: cfg.pk_columns.clone(), page_rows: cfg.page_rows.max(1), split_rows: cfg.split_rows.max(1),
            pipeline_id, cached_meta: None, cached_schema: None, incremental_since: None,
            incremental_until: None, incremental_empty: false, query_seq: 0,
        })
    }

    pub fn from_sink_config(
        cfg: &BigQuerySinkConfig, target: &TableId, pk_columns: &[String], pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = BigQueryClient::from_sink_config(cfg)?;
        let bq_table = cfg.table_name.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target.name.clone());
        Ok(Self {
            client, table_id: target.clone(), dataset: cfg.dataset.trim().to_string(), bq_table,
            watermark_column: None, pk_columns: pk_columns.to_vec(), page_rows: 10_000, split_rows: 100_000,
            pipeline_id, cached_meta: None, cached_schema: None, incremental_since: None,
            incremental_until: None, incremental_empty: false, query_seq: 0,
        })
    }

    pub fn with_metadata_url(mut self, url: impl Into<String>) -> Self {
        self.client = self.client.with_metadata_url(url);
        self
    }

    pub fn client(&self) -> &BigQueryClient { &self.client }

    fn fetch_table_meta(&mut self, refresh: bool) -> Result<BqTableMeta, ConnectorError> {
        if !refresh { if let Some(ref meta) = self.cached_meta { return Ok(meta.clone()); } }
        let meta = self.client.get_table(&self.dataset, &self.bq_table)?.ok_or_else(|| {
            ConnectorError::InvalidInput(format!("BigQuery source table '{}.{}.{}' not found", self.client.project_id(), self.dataset, self.bq_table))
        })?;
        self.cached_schema = Some(bq_schema_to_arrow_schema(&meta.fields));
        self.cached_meta = Some(meta.clone());
        Ok(meta)
    }

    fn fq_table(&self) -> String {
        fq_table(self.client.project_id(), &self.dataset, &self.bq_table)
    }

    fn watermark_bq_type(&mut self, wm_col: &str) -> Result<String, ConnectorError> {
        let meta = self.fetch_table_meta(false)?;
        if let Some(f) = meta.fields.iter().find(|f| f.name.eq_ignore_ascii_case(wm_col)) {
            return Ok(canonicalize_bq_type(&f.field_type));
        }
        if let Some(ref sc) = self.cached_schema {
            if let Ok(idx) = sc.index_of(wm_col) { return Ok(arrow_type_to_bq_type(sc.field(idx).data_type()).to_string()); }
        }
        Err(ConnectorError::InvalidInput(format!("BigQuery watermark_column '{wm_col}' not found in '{}.{}'", self.dataset, self.bq_table)))
    }

    fn next_query_job_id(&mut self, tag: &str) -> String {
        self.query_seq = self.query_seq.saturating_add(1);
        unique_bq_job_id(&format!("{tag}_p{}", self.pipeline_id))
    }
}

impl SourceMetadata for BigQuerySource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: false, emits_full_before_image: false, emits_unchanged_large_cols: true }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        if filter.catalog.as_ref().is_some_and(|c| !c.eq_ignore_ascii_case(self.client.project_id())) { return Ok(Vec::new()); }
        if filter.namespaces.as_ref().is_some_and(|ns| !ns.iter().any(|n| n.eq_ignore_ascii_case(&self.dataset))) { return Ok(Vec::new()); }
        Ok(vec![self.table_id.clone()])
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.table_id && !table.name.eq_ignore_ascii_case(&self.bq_table) {
            return Err(ConnectorError::InvalidInput("BigQuerySource table mismatch".into()));
        }
        let meta = self.fetch_table_meta(true)?;
        let schema = self.cached_schema.clone().unwrap_or_else(|| bq_schema_to_arrow_schema(&meta.fields));
        let pks = if !self.pk_columns.is_empty() { self.pk_columns.clone() } else { meta.pk_columns };
        Ok(TableSpec::new(table.clone(), schema, pks))
    }
}

fn encode_wm_cursor(c: Option<&BqWatermarkCursor>) -> Result<Option<OpaqueCursor>, ConnectorError> {
    c.map(|v| serde_json::to_vec(v).map(OpaqueCursor::opaque_token).map_err(|e| ConnectorError::Protocol(e.to_string()))).transpose()
}

impl SplitEnumerator for BigQuerySource {
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        if self.watermark_column.is_none() {
            return Err(ConnectorError::PreflightRejected(
                "BigQuery IncrementalBatch requires a non-empty watermark_column".into(),
            ));
        }
        self.incremental_until = None;
        self.incremental_empty = false;
        self.incremental_since = since.map(|c| {
            let mut cur = serde_json::from_slice::<BqWatermarkCursor>(c.raw_bytes())
                .map_err(|e| ConnectorError::Protocol(format!("corrupt BigQuery incremental cursor: {e}")))?;
            cur.bq_type = canonicalize_bq_type(&cur.bq_type);
            Ok::<_, ConnectorError>(cur)
        }).transpose()?;
        Ok(())
    }

    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let Some(wm) = self.watermark_column.clone() else { return Ok(None); };
        let bq_type = self.watermark_bq_type(&wm)?;
        let mut params = Vec::new();
        let sql = match &self.incremental_since {
            Some(since) => {
                params.push(BqQueryParam { name: "last".into(), bq_type: since.bq_type.clone(), value: since.value.clone() });
                format!("SELECT MAX(`{0}`) FROM {1} WHERE `{0}` > @last", esc_ident(&wm), self.fq_table())
            }
            None => format!("SELECT MAX(`{}`) FROM {}", esc_ident(&wm), self.fq_table()),
        };
        let jid = self.next_query_job_id("hw");
        let out = self.client.run_query_job(&jid, &sql, &params)?;
        let page = self.client.get_query_results(&out.job_id, 1, None)?;
        let cell = page.rows.first().and_then(|r| r.get("f")).and_then(Value::as_array)
            .and_then(|f| f.first()).and_then(|c| c.get("v"));
        let max_val = match cell {
            Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
            _ => None,
        };
        match max_val {
            Some(v) => {
                let norm = normalize_watermark_param(&v, &bq_type);
                let hw = BqWatermarkCursor { value: norm, bq_type };
                self.incremental_until = Some(hw.clone());
                self.incremental_empty = false;
                encode_wm_cursor(Some(&hw))
            }
            None => {
                self.incremental_until = None;
                self.incremental_empty = true;
                encode_wm_cursor(self.incremental_since.as_ref())
            }
        }
    }

    fn extract_incremental_resume_cursor(&self, _cursor: &SplitCursor) -> Option<OpaqueCursor> {
        None
    }

    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if let Some(wm) = self.watermark_column.clone() {
            if self.incremental_empty { return Ok(None); }
            if let Some(c) = cursor {
                let st: BqSplitCursor = serde_json::from_slice(&c.0)
                    .map_err(|e| ConnectorError::Protocol(format!("corrupt BigQuery SplitCursor: {e}")))?;
                if matches!(st, BqSplitCursor::QueryPage { exhausted: true, .. }) { return Ok(None); }
            }
            let cols = spec.schema.fields().iter().map(|f| format!("`{}`", esc_ident(f.name()))).collect::<Vec<_>>().join(", ");
            let (mut params, mut preds) = (Vec::new(), Vec::new());
            if let Some(ref s) = self.incremental_since {
                preds.push(format!("`{}` > @last", esc_ident(&wm)));
                params.push(BqQueryParam { name: "last".into(), bq_type: s.bq_type.clone(), value: s.value.clone() });
            }
            if let Some(ref u) = self.incremental_until {
                preds.push(format!("`{}` <= @until", esc_ident(&wm)));
                params.push(BqQueryParam { name: "until".into(), bq_type: u.bq_type.clone(), value: u.value.clone() });
            }
            let where_sql = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
            let sql = format!("SELECT {cols} FROM {}{where_sql} ORDER BY `{}` ASC", self.fq_table(), esc_ident(&wm));
            let jid = self.next_query_job_id("inc");
            let out = self.client.run_query_job(&jid, &sql, &params)?;
            let payload = serde_json::to_vec(&BqSplitPayload::QueryPage { job_id: out.job_id.clone(), page_token: None })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&BqSplitCursor::QueryPage { job_id: out.job_id, page_token: None, exhausted: true })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            return Ok(Some((SplitDesc { split_id: self.query_seq, payload }, SplitCursor(next_cur))));
        }

        // Zero-scan-cost O(1) tabledata.list offset splits over numRows
        let (start_index, total_rows) = match cursor {
            None => (0u64, self.fetch_table_meta(false)?.num_rows),
            Some(c) => match serde_json::from_slice::<BqSplitCursor>(&c.0)
                .map_err(|e| ConnectorError::Protocol(format!("corrupt BigQuery SplitCursor: {e}")))?
            {
                BqSplitCursor::TableDataOffset { start_index, total_rows } => (start_index, total_rows),
                BqSplitCursor::QueryPage { .. } => return Ok(None),
            },
        };
        if start_index >= total_rows { return Ok(None); }
        let take = (total_rows - start_index).min((self.split_rows.min(target_rows.max(1))) as u64).max(1);
        let payload = serde_json::to_vec(&BqSplitPayload::TableDataOffset { start_index, max_rows: take })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let next_cur = serde_json::to_vec(&BqSplitCursor::TableDataOffset { start_index: start_index + take, total_rows })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: start_index, payload }, SplitCursor(next_cur))))
    }
}

struct BqTableDataIter {
    client: BigQueryClient,
    dataset: String,
    table: String,
    schema: SchemaRef,
    next_index: u64,
    remaining: u64,
    page_rows: usize,
    pipeline_id: u32,
    epoch_id: u64,
    done: bool,
}

impl Iterator for BqTableDataIter {
    type Item = Result<DeltaBatch, ConnectorError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done || self.remaining == 0 { return None; }
        let want = (self.remaining as usize).min(self.page_rows.max(1));
        match self.client.list_table_data(&self.dataset, &self.table, self.next_index, want) {
            Ok(page) => {
                if page.rows.is_empty() {
                    self.done = true;
                    return None;
                }
                let got = page.rows.len() as u64;
                self.next_index = self.next_index.saturating_add(got);
                self.remaining = self.remaining.saturating_sub(got);
                // BigQuery caps tabledata.list responses at ~10 MB even when `got < want`;
                // continue whenever `page_token` is present or `next_index < total_rows`.
                let at_table_eof = page.page_token.is_none()
                    && page.total_rows.is_none_or(|t| self.next_index >= t)
                    && (got as usize) < want;
                if self.remaining == 0 || at_table_eof {
                    self.done = true;
                }
                Some(decode_bq_rows_to_delta_batch(&page.rows, &self.schema, self.pipeline_id, self.epoch_id))
            }
            Err(e) => {
                self.done = true;
                Some(Err(e))
            }
        }
    }
}

struct BqQueryPageIter {
    client: BigQueryClient,
    job_id: String,
    schema: SchemaRef,
    page_rows: usize,
    page_token: Option<String>,
    pipeline_id: u32,
    epoch_id: u64,
    done: bool,
}

impl Iterator for BqQueryPageIter {
    type Item = Result<DeltaBatch, ConnectorError>;
    fn next(&mut self) -> Option<Self::Item> {
        while !self.done {
            let prev_token = self.page_token.clone();
            match self.client.get_query_results(&self.job_id, self.page_rows, prev_token.as_deref()) {
                Ok(page) => {
                    self.page_token = page.page_token;
                    if self.page_token.is_none() {
                        self.done = true;
                    }
                    if page.rows.is_empty() {
                        if self.page_token == prev_token {
                            self.done = true;
                            return None;
                        }
                        continue;
                    }
                    return Some(decode_bq_rows_to_delta_batch(&page.rows, &self.schema, self.pipeline_id, self.epoch_id));
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
        None
    }
}

impl SplitReader for BigQuerySource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        match serde_json::from_slice::<BqSplitPayload>(&split.payload)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt BigQuery SplitDesc: {e}")))?
        {
            BqSplitPayload::TableDataOffset { start_index, max_rows } => Ok(Box::new(BqTableDataIter {
                client: self.client.clone(), dataset: self.dataset.clone(), table: self.bq_table.clone(),
                schema: Arc::clone(&spec.schema), next_index: start_index, remaining: max_rows,
                page_rows: self.page_rows, pipeline_id: self.pipeline_id, epoch_id: split.split_id, done: false,
            })),
            BqSplitPayload::QueryPage { job_id, page_token } => Ok(Box::new(BqQueryPageIter {
                client: self.client.clone(), job_id, schema: Arc::clone(&spec.schema),
                page_rows: self.page_rows, page_token, pipeline_id: self.pipeline_id,
                epoch_id: split.split_id, done: false,
            })),
        }
    }
}
