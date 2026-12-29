//! Elasticsearch / OpenSearch Zero-DOM Parallel `_bulk` Transactional Sink (`search::sink`).
//!
//! `prepare_epoch` pre-encodes Arrow rows straight into bounded NDJSON chunks (`<= max_bulk_docs`,
//! `<= max_bulk_bytes`) and drops staged `RecordBatch`es immediately. `commit_epoch` posts chunks in
//! parallel (`std::thread::scope`) over cloned pooled [`SearchHttpClient`], treating `404` delete as
//! idempotent success and retrying ONLY the `429`/`503` failed subset with exponential backoff.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, SearchSinkConfig,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TableSpec, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::common_util::extract_ordered_signs;
use crate::http_sync::HttpMethod;
use crate::search::bulk::{send_bulk_chunk_with_retry, LaneBuilder, PreparedBulkChunk};
use crate::search::client::SearchHttpClient;
use crate::search::mapping::{
    arrow_create_index_body, es_mapping_response_to_arrow_schema, evolution_to_es_mapping_update,
    extract_doc_id, resolve_partial_ordered_skips, write_bulk_action_line, write_index_doc_line,
    write_partial_update_doc_line,
};

#[derive(Serialize, Deserialize)]
struct SearchPreparedPayload { txn_label: String, epoch_id: u64, overwrite_table: bool, noop: bool }

struct StagedBatch {
    batch: RecordBatch, signs: Option<Vec<i8>>, row_kinds: Option<Vec<u8>>,
    all_delete: bool, force_append_id: bool, col_mask: Option<Vec<bool>>,
}

struct PreparedSearchEpoch {
    txn_label: String,
    epoch_id: u64,
    lanes: Vec<Vec<PreparedBulkChunk>>,
    overwrite_done: bool,
}

/// Pure Safe-Rust parallel `_bulk` Elasticsearch / OpenSearch transactional sink.
pub struct ElasticsearchSink {
    client: SearchHttpClient, table_id: TableId, index: String, id_columns: Vec<String>,
    id_delimiter: String, partial_update: bool, refresh: String, max_bulk_docs: usize,
    max_bulk_bytes: usize, parallel_workers: usize, target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>, staged_ops: Vec<StagedBatch>,
    prepared_lanes: Option<PreparedSearchEpoch>, last_committed: Option<(String, u64)>,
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
            staged_ops: Vec::new(), prepared_lanes: None, last_committed: None,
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

    fn encode_staged_lanes(&self, txn_label: &str, staged: Vec<StagedBatch>) -> Result<Vec<Vec<PreparedBulkChunk>>, ConnectorError> {
        let est_rows: usize = staged.iter().map(|s| s.batch.num_rows()).sum();
        let num_lanes = if est_rows <= self.max_bulk_docs || self.parallel_workers <= 1 {
            1
        } else {
            self.parallel_workers.min(est_rows.div_ceil(self.max_bulk_docs))
        };
        let mut lanes: Vec<LaneBuilder> = (0..num_lanes).map(|_| LaneBuilder::default()).collect();
        let (mut item_buf, mut id_buf, mut row_seq) = (Vec::with_capacity(512), String::with_capacity(64), 0u64);
        for st in staged {
            let id_cols = self.resolve_id_indices(&st.batch, st.force_append_id)?;
            if st.all_delete && id_cols.is_empty() {
                return Err(ConnectorError::InvalidInput("Elasticsearch DeleteByKey requires id_columns/pk_columns".into()));
            }
            let use_update = (self.partial_update && !st.force_append_id) || st.col_mask.is_some();
            let has_partial_mask = st.col_mask.as_deref().is_some_and(|m| m.iter().any(|&c| !c));
            let skip_rows = match st.signs.as_deref() {
                Some(signs) if has_partial_mask => Some(resolve_partial_ordered_skips(
                    &st.batch, signs, st.row_kinds.as_deref(), &id_cols, &self.id_delimiter, txn_label, row_seq,
                )?),
                _ => None,
            };
            for r in 0..st.batch.num_rows() {
                let sign = match &st.signs { Some(v) => v[r], None if st.all_delete => -1, None => 1 };
                if sign == 0 { continue; }
                if skip_rows.as_ref().is_some_and(|s| s[r]) { row_seq += 1; continue; }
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
                let lane_idx = if num_lanes == 1 { 0 } else { (deterministic_hash64(id_buf.as_bytes()) as usize) % num_lanes };
                let lane = &mut lanes[lane_idx];
                // Flush chunk boundary on duplicate doc_id OR size cap so 429 retries never reorder same-_id ops!
                if !lane.cur_spans.is_empty()
                    && (lane.cur_ids.contains(&id_buf)
                        || lane.cur_spans.len() >= self.max_bulk_docs
                        || lane.cur_ndjson.len().saturating_add(item_buf.len()) > self.max_bulk_bytes)
                {
                    lane.flush();
                }
                let start = lane.cur_ndjson.len();
                lane.cur_ndjson.extend_from_slice(&item_buf);
                lane.cur_spans.push((start, lane.cur_ndjson.len(), is_del));
                lane.cur_ids.insert(id_buf.clone());
            }
        }
        let mut out = Vec::with_capacity(num_lanes);
        for mut lane in lanes {
            lane.flush();
            if !lane.chunks.is_empty() { out.push(lane.chunks); }
        }
        Ok(out)
    }
}

impl SinkSchemaAdmin for ElasticsearchSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let path = SearchHttpClient::index_path(&self.index, "/_mapping");
        let resp = self.client.request(HttpMethod::Get, &path, None, b"")?;
        if resp.status == 404 { return Ok(None); }
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(self.client.format_http_error(&format!("Elasticsearch GET {path}"), &resp)));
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
                let exists = resp.status == 400
                    && String::from_utf8_lossy(&resp.body[..resp.body.len().min(65_536)])
                        .contains("resource_already_exists");
                if !(200..300).contains(&resp.status) && !exists {
                    return Err(ConnectorError::Transport(self.client.format_http_error(&format!("Elasticsearch PUT {path}"), &resp)));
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
                        return Err(ConnectorError::Transport(self.client.format_http_error(&format!("Elasticsearch PUT {path}"), &resp)));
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
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected("ElasticsearchSink does not support WriteMode::OverwritePartition".into()));
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.prepared_lanes = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() { return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into())); }
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedBatch { batch: b.clone(), signs: None, row_kinds: None, all_delete: false, force_append_id: self.id_columns.is_empty(), col_mask: None }); }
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
                if n > 0 { self.staged_ops.push(StagedBatch { batch: batch.clone(), signs: None, row_kinds: None, all_delete: false, force_append_id: false, col_mask }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedBatch { batch: b.clone(), signs: None, row_kinds: None, all_delete: true, force_append_id: false, col_mask: None }); }
                Ok(n)
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                let raw_sc = cb.batch.payload.schema();
                let op_idx = raw_sc.index_of(ORDERED_OP_COLUMN).ok();
                if let Some(m) = cb.changed_cols_mask.as_deref() {
                    if m.len() != raw_sc.fields().len() && !(op_idx.is_some() && m.len() + 1 == raw_sc.fields().len()) {
                        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                    }
                }
                match extract_ordered_signs(cb)? {
                    Some((base, signs, cnt)) => {
                        let col_mask = cb.changed_cols_mask.as_deref().map(|m| {
                            let sc = base.schema();
                            let excludes_op = op_idx.is_some() && m.len() + 1 == raw_sc.fields().len();
                            let pk = |bi: usize| self.id_columns.iter().any(|p| p == sc.field(bi).name());
                            if excludes_op {
                                m.iter().enumerate().map(|(bi, &c)| c || pk(bi)).collect()
                            } else {
                                m.iter().enumerate().filter(|&(i, _)| Some(i) != op_idx).enumerate()
                                    .map(|(bi, (_, &c))| c || pk(bi)).collect()
                            }
                        });
                        let row_kinds = cb.row_kinds.as_ref().map(|rk| rk.to_vec());
                        self.staged_ops.push(StagedBatch { batch: base, signs: Some(signs), row_kinds, all_delete: false, force_append_id: false, col_mask });
                        Ok(cnt)
                    }
                    None => Ok(0),
                }
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for ElasticsearchSink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let lanes = self.encode_staged_lanes(txn_label, staged)?;
        let overwrite_table = mode == WriteMode::OverwriteTable;
        let noop = lanes.is_empty() && !overwrite_table;
        self.prepared_lanes = Some(PreparedSearchEpoch {
            txn_label: txn_label.to_string(), epoch_id, lanes, overwrite_done: false,
        });
        let payload = SearchPreparedPayload { txn_label: txn_label.to_string(), epoch_id, overwrite_table, noop };
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: SearchPreparedPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if self.prepared_lanes.is_none()
            && self.last_committed.as_ref().is_some_and(|(lbl, eid)| *lbl == p.txn_label && *eid == p.epoch_id)
        {
            self.active_epoch = None;
            return Ok(SinkReceipt { sink_kind: "elasticsearch", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        let prep = self.prepared_lanes.as_mut()
            .filter(|pl| pl.epoch_id == p.epoch_id && pl.txn_label == p.txn_label)
            .ok_or_else(|| ConnectorError::Transport("Elasticsearch prepared chunks missing; replay epoch".into()))?;
        if p.noop {
            self.active_epoch = None;
            self.prepared_lanes = None;
            self.last_committed = Some((p.txn_label, p.epoch_id));
            return Ok(SinkReceipt { sink_kind: "elasticsearch", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        if p.overwrite_table && !prep.overwrite_done {
            let ref_path = SearchHttpClient::index_path(&self.index, "/_refresh");
            let ref_resp = self.client.request(HttpMethod::Post, &ref_path, None, b"")?;
            if !(200..300).contains(&ref_resp.status) && ref_resp.status != 404 {
                return Err(ConnectorError::Transport(self.client.format_http_error("Elasticsearch _refresh", &ref_resp)));
            }
            let del_path = SearchHttpClient::index_path(&self.index, "/_delete_by_query?conflicts=proceed");
            let resp = self.client.request_json(HttpMethod::Post, &del_path, br#"{"query":{"match_all":{}}}"#)?;
            if !(200..300).contains(&resp.status) && resp.status != 404 {
                return Err(ConnectorError::Transport(self.client.format_http_error("Elasticsearch _delete_by_query", &resp)));
            }
            if (200..300).contains(&resp.status) && !resp.body.is_empty() {
                let val: serde_json::Value = serde_json::from_slice(&resp.body)
                    .map_err(|e| ConnectorError::Protocol(format!("invalid Elasticsearch _delete_by_query response JSON: {e}")))?;
                let timed_out = val.get("timed_out").and_then(serde_json::Value::as_bool).unwrap_or(false);
                let version_conflicts = val.get("version_conflicts").and_then(serde_json::Value::as_u64).unwrap_or(0);
                let failures = val.get("failures").and_then(serde_json::Value::as_array).map_or(0, Vec::len);
                if timed_out || failures > 0 || version_conflicts > 0 {
                    return Err(ConnectorError::Transport(format!(
                        "Elasticsearch _delete_by_query incomplete (timed_out={timed_out}, failures={failures}, version_conflicts={version_conflicts}): {}",
                        self.client.sanitize_body(&resp.body)
                    )));
                }
            }
            prep.overwrite_done = true;
        }
        let bulk_path = if self.refresh == "false" { "/_bulk".to_string() } else { format!("/_bulk?refresh={}", self.refresh) };
        let aborted = AtomicBool::new(false);
        let lanes = &prep.lanes;
        let total_rows = if lanes.len() <= 1 {
            let mut rows = 0u64;
            if let Some(chunks) = lanes.first() {
                for c in chunks {
                    if c.delivered.load(Ordering::Acquire) {
                        rows += c.item_spans.len() as u64;
                        continue;
                    }
                    rows += send_bulk_chunk_with_retry(&self.client, &bulk_path, c, &aborted)?;
                    c.delivered.store(true, Ordering::Release);
                }
            }
            rows
        } else {
            std::thread::scope(|s| {
                let handles: Vec<_> = lanes.iter().map(|lane_chunks| {
                    let (cli, bp, ab) = (self.client.clone(), bulk_path.as_str(), &aborted);
                    s.spawn(move || -> Result<u64, ConnectorError> {
                        let mut rows = 0u64;
                        for c in lane_chunks {
                            if c.delivered.load(Ordering::Acquire) {
                                rows += c.item_spans.len() as u64;
                                continue;
                            }
                            match send_bulk_chunk_with_retry(&cli, bp, c, ab) {
                                Ok(n) => { c.delivered.store(true, Ordering::Release); rows += n; }
                                Err(e) => { ab.store(true, Ordering::Release); return Err(e); }
                            }
                        }
                        Ok(rows)
                    })
                }).collect();
                handles.into_iter().try_fold(0u64, |acc, h| -> Result<u64, ConnectorError> {
                    Ok(acc + h.join().map_err(|_| ConnectorError::Transport("elasticsearch bulk worker panicked".into()))??)
                })
            })?
        };
        self.prepared_lanes = None;
        self.active_epoch = None;
        self.last_committed = Some((p.txn_label, p.epoch_id));
        Ok(SinkReceipt { sink_kind: "elasticsearch", epoch_or_version: p.epoch_id, physical_rows_written: total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_ops.clear(); self.prepared_lanes = None; Ok(())
    }
}
