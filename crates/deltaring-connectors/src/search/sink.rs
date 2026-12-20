//! Elasticsearch / OpenSearch Zero-DOM Parallel `_bulk` Transactional Sink (`search::sink`).
//!
//! `prepare_epoch` pre-encodes Arrow rows straight into bounded NDJSON chunks (`<= max_bulk_docs`,
//! `<= max_bulk_bytes`) and drops staged `RecordBatch`es immediately. `commit_epoch` posts chunks in
//! parallel (`std::thread::scope`) over cloned pooled [`SearchHttpClient`], treating `404` delete as
//! idempotent success and retrying ONLY the `429`/`503` failed subset with exponential backoff.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{RecordBatch, UInt8Array};
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, PreparedToken,
    RowKind, SearchSinkConfig, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::http_sync::HttpMethod;
use crate::search::client::SearchHttpClient;
use crate::search::mapping::{
    arrow_create_index_body, es_mapping_response_to_arrow_schema, evolution_to_es_mapping_update,
    extract_doc_id, write_bulk_action_line, write_index_doc_line, write_partial_update_doc_line,
};

const MAX_BULK_RETRIES: usize = 5;
const BASE_BACKOFF_MS: u64 = 20;
const MAX_BACKOFF_MS: u64 = 2_000;

#[derive(Serialize, Deserialize)]
struct SearchPreparedPayload { txn_label: String, epoch_id: u64, overwrite_table: bool, noop: bool }

struct StagedBatch {
    batch: RecordBatch, signs: Option<Vec<i8>>, all_delete: bool, force_append_id: bool, col_mask: Option<Vec<bool>>,
}

struct PreparedBulkChunk { ndjson: Vec<u8>, item_spans: Vec<(usize, usize, bool)> }

/// Pure Safe-Rust parallel `_bulk` Elasticsearch / OpenSearch transactional sink.
pub struct ElasticsearchSink {
    client: SearchHttpClient, table_id: TableId, index: String, id_columns: Vec<String>,
    id_delimiter: String, partial_update: bool, refresh: String, max_bulk_docs: usize,
    max_bulk_bytes: usize, parallel_workers: usize, target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>, staged_ops: Vec<StagedBatch>,
    prepared_chunks: Option<(u64, Vec<PreparedBulkChunk>)>,
}

impl ElasticsearchSink {
    pub fn from_config(
        cfg: &SearchSinkConfig, target_table: &TableId, pk_columns: &[String], _pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = SearchHttpClient::from_sink_config(cfg)?;
        let index = cfg.index.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target_table.name.clone());
        let id_columns = if !cfg.id_columns.is_empty() { cfg.id_columns.clone() } else { pk_columns.to_vec() };
        Ok(Self {
            client, table_id: target_table.clone(), index, id_columns, id_delimiter: cfg.id_delimiter.clone(),
            partial_update: cfg.partial_update, refresh: cfg.refresh.clone(),
            max_bulk_docs: cfg.max_bulk_docs.max(1), max_bulk_bytes: cfg.max_bulk_bytes.max(1024),
            parallel_workers: cfg.parallel_workers.max(1), target_schema: None, active_epoch: None,
            staged_ops: Vec::new(), prepared_chunks: None,
        })
    }

    pub fn client(&self) -> &SearchHttpClient { &self.client }
    pub fn index_name(&self) -> &str { &self.index }

    fn sink_caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay, accepts_ordered_op_stream: false,
            supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
            supports_partial_column_update: self.partial_update, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }

    fn resolve_id_indices(&self, rb: &RecordBatch, force_append: bool) -> Result<Vec<usize>, ConnectorError> {
        if force_append || self.id_columns.is_empty() { return Ok(Vec::new()); }
        let sc = rb.schema();
        self.id_columns.iter().map(|c| {
            sc.index_of(c).map_err(|_| ConnectorError::InvalidInput(format!("Elasticsearch _id column '{c}' missing from batch")))
        }).collect()
    }

    fn encode_staged_chunks(&self, txn_label: &str, staged: Vec<StagedBatch>) -> Result<Vec<PreparedBulkChunk>, ConnectorError> {
        let mut chunks = Vec::new();
        let (mut cur_ndjson, mut cur_spans) = (Vec::with_capacity(self.max_bulk_bytes.min(65_536)), Vec::new());
        let (mut item_buf, mut id_buf, mut row_seq) = (Vec::with_capacity(512), String::with_capacity(64), 0u64);
        for st in staged {
            let id_cols = self.resolve_id_indices(&st.batch, st.force_append_id)?;
            if st.all_delete && id_cols.is_empty() {
                return Err(ConnectorError::InvalidInput("Elasticsearch DeleteByKey requires id_columns/pk_columns".into()));
            }
            let use_update = (self.partial_update && !st.force_append_id) || st.col_mask.is_some();
            for r in 0..st.batch.num_rows() {
                let sign = match &st.signs { Some(v) => v[r], None if st.all_delete => -1, None => 1 };
                if sign == 0 { continue; }
                let is_del = sign < 0;
                extract_doc_id(&st.batch, &id_cols, &self.id_delimiter, r, txn_label, row_seq, &mut id_buf)?;
                row_seq += 1;
                item_buf.clear();
                if is_del {
                    write_bulk_action_line(&mut item_buf, "delete", &self.index, &id_buf);
                } else if use_update {
                    write_bulk_action_line(&mut item_buf, "update", &self.index, &id_buf);
                    write_partial_update_doc_line(&mut item_buf, &st.batch, r, st.col_mask.as_deref())?;
                } else {
                    write_bulk_action_line(&mut item_buf, "index", &self.index, &id_buf);
                    write_index_doc_line(&mut item_buf, &st.batch, r)?;
                }
                if !cur_spans.is_empty()
                    && (cur_spans.len() >= self.max_bulk_docs || cur_ndjson.len().saturating_add(item_buf.len()) > self.max_bulk_bytes)
                {
                    chunks.push(PreparedBulkChunk { ndjson: std::mem::take(&mut cur_ndjson), item_spans: std::mem::take(&mut cur_spans) });
                }
                let start = cur_ndjson.len();
                cur_ndjson.extend_from_slice(&item_buf);
                cur_spans.push((start, cur_ndjson.len(), is_del));
            }
        }
        if !cur_spans.is_empty() { chunks.push(PreparedBulkChunk { ndjson: cur_ndjson, item_spans: cur_spans }); }
        Ok(chunks)
    }
}

fn extract_ordered_signs(cb: &ChangelogBatch) -> Result<Option<(RecordBatch, Vec<i8>, u64)>, ConnectorError> {
    let (src, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 { return Ok(None); }
    let op_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let (mut signs, mut count) = (Vec::with_capacity(nrows), 0u64);
    for r in 0..nrows {
        let s = if !cb.batch.is_row_valid(r) { 0 } else if let Some(ref zw) = cb.batch.z_weights {
            if zw[r] > 0 { 1 } else if zw[r] < 0 { -1 } else { 0 }
        } else if let Some(ref rk) = cb.row_kinds {
            match rk[r] {
                k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1,
                k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1,
                _ => 0,
            }
        } else if let Some(arr) = op_arr { if arr.value(r) == 1 { -1 } else { 1 } } else { 1 };
        signs.push(s);
        if s != 0 { count += 1; }
    }
    if count == 0 { return Ok(None); }
    let base = match op_idx {
        Some(di) => src.project(&(0..src.num_columns()).filter(|&i| i != di).collect::<Vec<_>>())?,
        None => src.clone(),
    };
    Ok(Some((base, signs, count)))
}

fn send_bulk_chunk_with_retry(client: &SearchHttpClient, bulk_path: &str, chunk: &PreparedBulkChunk) -> Result<u64, ConnectorError> {
    let (mut committed, mut owned_ndjson, mut owned_spans) = (0u64, None::<Vec<u8>>, None::<Vec<(usize, usize, bool)>>);
    for attempt in 0..=MAX_BULK_RETRIES {
        let cur_bytes = owned_ndjson.as_deref().unwrap_or(&chunk.ndjson);
        let cur_spans = owned_spans.as_deref().unwrap_or(&chunk.item_spans);
        if cur_spans.is_empty() { return Ok(committed); }
        let resp = client.request(HttpMethod::Post, bulk_path, Some("application/x-ndjson"), cur_bytes)?;
        if matches!(resp.status, 429 | 503) {
            if attempt == MAX_BULK_RETRIES {
                return Err(ConnectorError::Transport(format!("Elasticsearch _bulk HTTP {} persisted after {} retries: {}", resp.status, MAX_BULK_RETRIES, resp.body_lossy())));
            }
            sleep_backoff(attempt);
            continue;
        }
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(format!("Elasticsearch _bulk failed with HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        let val: Value = serde_json::from_slice(&resp.body).map_err(|e| ConnectorError::Protocol(format!("invalid _bulk response JSON: {e}")))?;
        if val.get("errors").and_then(Value::as_bool) == Some(false) {
            return Ok(committed + cur_spans.len() as u64);
        }
        let items = val.get("items").and_then(Value::as_array)
            .ok_or_else(|| ConnectorError::Protocol("Elasticsearch _bulk response missing 'items'".into()))?;
        if items.len() != cur_spans.len() {
            return Err(ConnectorError::Protocol(format!("Elasticsearch _bulk items length mismatch: expected {}, got {}", cur_spans.len(), items.len())));
        }
        let (mut retry_ndjson, mut retry_spans) = (Vec::new(), Vec::new());
        for (item, &(start, end, is_del)) in items.iter().zip(cur_spans) {
            let (action, obj) = item.as_object().and_then(|m| m.iter().next())
                .ok_or_else(|| ConnectorError::Protocol("malformed _bulk item object".into()))?;
            let status = obj.get("status").and_then(Value::as_u64).unwrap_or(500) as u16;
            if (200..300).contains(&status) || (status == 404 && (is_del || action == "delete")) {
                committed += 1;
            } else if matches!(status, 429 | 503) {
                let ns = retry_ndjson.len();
                retry_ndjson.extend_from_slice(&cur_bytes[start..end]);
                retry_spans.push((ns, retry_ndjson.len(), is_del));
            } else {
                let reason = obj.get("error").map(Value::to_string).unwrap_or_else(|| "unknown error".into());
                return Err(ConnectorError::Protocol(format!("Elasticsearch _bulk {action} item failed (HTTP {status}): {reason}")));
            }
        }
        if retry_spans.is_empty() { return Ok(committed); }
        if attempt == MAX_BULK_RETRIES {
            return Err(ConnectorError::Transport(format!("Elasticsearch _bulk {} item(s) still returning 429/503 after {} retries", retry_spans.len(), MAX_BULK_RETRIES)));
        }
        sleep_backoff(attempt);
        owned_ndjson = Some(retry_ndjson);
        owned_spans = Some(retry_spans);
    }
    Ok(committed)
}

fn sleep_backoff(attempt: usize) {
    let ms = BASE_BACKOFF_MS.saturating_mul(1u64 << (attempt as u32).min(10)).min(MAX_BACKOFF_MS);
    std::thread::sleep(Duration::from_millis(ms));
}

impl SinkSchemaAdmin for ElasticsearchSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let path = SearchHttpClient::index_path(&self.index, "/_mapping");
        let resp = self.client.request(HttpMethod::Get, &path, None, b"")?;
        if resp.status == 404 { return Ok(None); }
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(format!("Elasticsearch GET {path} failed with HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        let schema = es_mapping_response_to_arrow_schema(&resp.body, &self.index, false)?;
        if table == &self.table_id { self.target_schema = Some(Arc::clone(&schema)); }
        Ok(Some(TableSpec::new(table.clone(), schema, self.id_columns.clone())))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id { return Err(ConnectorError::InvalidInput("ElasticsearchSink table mismatch".into())); }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let body = serde_json::to_vec(&arrow_create_index_body(schema)).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                let path = SearchHttpClient::index_path(&self.index, "");
                let resp = self.client.request_json(HttpMethod::Put, &path, &body)?;
                let exists = resp.status == 400 && resp.body_lossy().contains("resource_already_exists");
                if !(200..300).contains(&resp.status) && !exists {
                    return Err(ConnectorError::Transport(format!("Elasticsearch PUT {path} failed with HTTP {}: {}", resp.status, resp.body_lossy())));
                }
                if self.id_columns.is_empty() && !pk_columns.is_empty() { self.id_columns = pk_columns.clone(); }
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                if let Some(val) = evolution_to_es_mapping_update(actions)? {
                    let body = serde_json::to_vec(&val).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    let path = SearchHttpClient::index_path(&self.index, "/_mapping");
                    let resp = self.client.request_json(HttpMethod::Put, &path, &body)?;
                    if !(200..300).contains(&resp.status) {
                        return Err(ConnectorError::Transport(format!("Elasticsearch PUT {path} failed with HTTP {}: {}", resp.status, resp.body_lossy())));
                    }
                }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for ElasticsearchSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.prepared_chunks = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() { return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into())); }
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedBatch { batch: b.clone(), signs: None, all_delete: false, force_append_id: self.id_columns.is_empty(), col_mask: None }); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                let col_mask = match changed_cols_mask {
                    Some(m) => {
                        if m.len() != batch.num_columns() { return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into())); }
                        let sc = batch.schema();
                        Some(m.iter().enumerate().map(|(i, &c)| c || self.id_columns.iter().any(|pk| pk == sc.field(i).name())).collect())
                    }
                    None => None,
                };
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedBatch { batch: batch.clone(), signs: None, all_delete: false, force_append_id: false, col_mask }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedBatch { batch: b.clone(), signs: None, all_delete: true, force_append_id: false, col_mask: None }); }
                Ok(n)
            }
            SinkWriteOp::OrderedChangelog(cb) => match extract_ordered_signs(cb)? {
                Some((base, signs, cnt)) => { self.staged_ops.push(StagedBatch { batch: base, signs: Some(signs), all_delete: false, force_append_id: false, col_mask: None }); Ok(cnt) }
                None => Ok(0),
            },
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for ElasticsearchSink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let chunks = self.encode_staged_chunks(txn_label, staged)?;
        let overwrite_table = mode == WriteMode::OverwriteTable;
        let noop = chunks.is_empty() && !overwrite_table;
        self.prepared_chunks = Some((epoch_id, chunks));
        let payload = SearchPreparedPayload { txn_label: txn_label.to_string(), epoch_id, overwrite_table, noop };
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: SearchPreparedPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        self.active_epoch = None;
        if p.noop {
            self.prepared_chunks = None;
            return Ok(SinkReceipt { sink_kind: "elasticsearch", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        if p.overwrite_table {
            let del_path = SearchHttpClient::index_path(&self.index, "/_delete_by_query?conflicts=proceed");
            let resp = self.client.request_json(HttpMethod::Post, &del_path, br#"{"query":{"match_all":{}}}"#)?;
            if !(200..300).contains(&resp.status) && resp.status != 404 {
                return Err(ConnectorError::Transport(format!("Elasticsearch _delete_by_query failed with HTTP {}: {}", resp.status, resp.body_lossy())));
            }
        }
        let (_, chunks) = self.prepared_chunks.take().filter(|(eid, _)| *eid == p.epoch_id)
            .ok_or_else(|| ConnectorError::Transport("Elasticsearch prepared chunks missing; replay epoch".into()))?;
        let bulk_path = if self.refresh == "false" { "/_bulk".to_string() } else { format!("/_bulk?refresh={}", self.refresh) };
        let total_rows = if chunks.len() <= 1 {
            chunks.first().map_or(Ok(0), |c| send_bulk_chunk_with_retry(&self.client, &bulk_path, c))?
        } else {
            let (next, workers) = (AtomicUsize::new(0), chunks.len().min(self.parallel_workers));
            std::thread::scope(|s| {
                let handles: Vec<_> = (0..workers).map(|_| {
                    let (cli, cs, nxt, bp) = (self.client.clone(), &chunks, &next, bulk_path.as_str());
                    s.spawn(move || -> Result<u64, ConnectorError> {
                        let mut rows = 0u64;
                        while let Some(c) = cs.get(nxt.fetch_add(1, Ordering::Relaxed)) {
                            rows += send_bulk_chunk_with_retry(&cli, bp, c)?;
                        }
                        Ok(rows)
                    })
                }).collect();
                handles.into_iter().try_fold(0u64, |acc, h| -> Result<u64, ConnectorError> {
                    Ok(acc + h.join().map_err(|_| ConnectorError::Transport("elasticsearch bulk worker panicked".into()))??)
                })
            })?
        };
        Ok(SinkReceipt { sink_kind: "elasticsearch", epoch_or_version: p.epoch_id, physical_rows_written: total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_ops.clear(); self.prepared_chunks = None; Ok(())
    }
}
