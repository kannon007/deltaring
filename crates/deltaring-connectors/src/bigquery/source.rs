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

use crate::bigquery::client::{BigQueryClient, BqTableMeta};
pub use crate::bigquery::inc_cursor::BqWatermarkCursor;
use crate::bigquery::inc_cursor::{
    build_bq_incremental_select, encode_wm_cursor, run_bq_high_water,
};
use crate::bigquery::sql::{esc_ident, fq_table, unique_bq_job_id};
use crate::bigquery::types::{
    arrow_type_to_bq_type, bq_schema_to_arrow_schema, canonicalize_bq_type,
    decode_bq_rows_to_delta_batch,
};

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
    incremental_upper_excl: Option<BqWatermarkCursor>,
    active_snapshot_ts_ms: Option<i64>,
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
            incremental_until: None, incremental_upper_excl: None, active_snapshot_ts_ms: None,
            incremental_empty: false, query_seq: 0,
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
            incremental_until: None, incremental_upper_excl: None, active_snapshot_ts_ms: None,
            incremental_empty: false, query_seq: 0,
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

    fn effective_pk_columns(&mut self) -> Result<Vec<String>, ConnectorError> {
        if !self.pk_columns.is_empty() { return Ok(self.pk_columns.clone()); }
        Ok(self.fetch_table_meta(false)?.pk_columns)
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

impl SplitEnumerator for BigQuerySource {
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        if self.watermark_column.is_none() {
            return Err(ConnectorError::PreflightRejected(
                "BigQuery IncrementalBatch requires a non-empty watermark_column".into(),
            ));
        }
        self.incremental_until = None;
        self.incremental_upper_excl = None;
        self.active_snapshot_ts_ms = None;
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
        let pks = self.effective_pk_columns()?;
        let fq = self.fq_table();
        let (snap, until, upper_excl, empty) = run_bq_high_water(
            &self.client, self.pipeline_id, &fq, &wm, &bq_type, &pks, self.incremental_since.as_ref(),
        )?;
        self.active_snapshot_ts_ms = snap;
        self.incremental_until = until;
        self.incremental_upper_excl = upper_excl;
        self.incremental_empty = empty;
        if empty {
            encode_wm_cursor(self.incremental_since.as_ref())
        } else {
            encode_wm_cursor(self.incremental_until.as_ref())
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
            let pks = self.effective_pk_columns()?;
            let (sql, params) = build_bq_incremental_select(
                &spec.schema, &self.fq_table(), self.active_snapshot_ts_ms, &wm, &pks,
                self.incremental_since.as_ref(), self.incremental_until.as_ref(),
                self.incremental_upper_excl.as_ref(),
            );
            let jid = self.next_query_job_id("inc");
            let out = self.client.run_query_job(&jid, &sql, &params)?;
            let payload = serde_json::to_vec(&BqSplitPayload::QueryPage { job_id: out.job_id.clone(), page_token: None })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&BqSplitCursor::QueryPage { job_id: out.job_id, page_token: None, exhausted: true })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            return Ok(Some((SplitDesc { split_id: self.query_seq, payload }, SplitCursor(next_cur))));
        }

        // Refresh metadata on initial split; fall back to Standard SQL SELECT when streamingBuffer is active.
        let (start_index, total_rows) = match cursor {
            None => {
                let meta = self.fetch_table_meta(true)?;
                if meta.has_streaming_buffer {
                    let cols = spec.schema.fields().iter().map(|f| format!("`{}`", esc_ident(f.name()))).collect::<Vec<_>>().join(", ");
                    let sql = format!("SELECT {cols} FROM {}", self.fq_table());
                    let jid = self.next_query_job_id("sb");
                    let out = self.client.run_query_job(&jid, &sql, &[])?;
                    let payload = serde_json::to_vec(&BqSplitPayload::QueryPage { job_id: out.job_id.clone(), page_token: None })
                        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let next_cur = serde_json::to_vec(&BqSplitCursor::QueryPage { job_id: out.job_id, page_token: None, exhausted: true })
                        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    return Ok(Some((SplitDesc { split_id: self.query_seq, payload }, SplitCursor(next_cur))));
                }
                (0u64, meta.num_rows)
            }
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
    page_token: Option<String>,
    pipeline_id: u32,
    epoch_id: u64,
    done: bool,
}

impl Iterator for BqTableDataIter {
    type Item = Result<DeltaBatch, ConnectorError>;
    fn next(&mut self) -> Option<Self::Item> {
        while !self.done && self.remaining > 0 {
            let want = (self.remaining as usize).min(self.page_rows.max(1));
            let prev_tok = self.page_token.clone();
            match self.client.list_table_data_page(&self.dataset, &self.table, self.next_index, want, prev_tok.as_deref()) {
                Ok(page) => {
                    self.page_token = page.page_token;
                    if page.rows.is_empty() {
                        if self.page_token.is_none() || self.page_token == prev_tok {
                            self.done = true;
                            return None;
                        }
                        continue;
                    }
                    let got = page.rows.len() as u64;
                    self.next_index = self.next_index.saturating_add(got);
                    self.remaining = self.remaining.saturating_sub(got);
                    let at_table_eof = self.page_token.is_none()
                        && page.total_rows.is_none_or(|t| self.next_index >= t)
                        && (got as usize) < want;
                    if self.remaining == 0 || at_table_eof {
                        self.done = true;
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
                page_rows: self.page_rows, page_token: None, pipeline_id: self.pipeline_id,
                epoch_id: split.split_id, done: false,
            })),
            BqSplitPayload::QueryPage { job_id, page_token } => Ok(Box::new(BqQueryPageIter {
                client: self.client.clone(), job_id, schema: Arc::clone(&spec.schema),
                page_rows: self.page_rows, page_token, pipeline_id: self.pipeline_id,
                epoch_id: split.split_id, done: false,
            })),
        }
    }
}
