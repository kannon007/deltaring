//! Generic Parallel Pooled HTTP / Webhook Bulk Transactional Sink (`http_sink::sink`).
//!
//! `prepare_epoch` pre-encodes Arrow batches into bounded JSON / NDJSON / CDC chunks (with exact
//! row counts and optional pre-computed HMAC-SHA256 signatures) and drops staged `RecordBatch`es
//! immediately. `commit_epoch` delivers chunks in parallel (`std::thread::scope`) over Keep-Alive
//! [`SyncHttpClient`] with deterministic `Idempotency-Key`, bounded `Retry-After` backoff, and
//! fail-fast non-retryable `4xx` handling.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, HttpSinkBodyFormat,
    HttpSinkConfig, HttpSinkMethod, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};

use crate::http_sync::{HttpMethod, SyncHttpClient};

use super::codec::{
    body_format_content_type, count_ordered_changelog_events, EncodedHttpChunk, HttpChunkEncoder,
    StagedHttpOp,
};
pub use super::retry::{
    compute_retry_delay, parse_retry_after, BASE_RETRY_BACKOFF_MS, MAX_RETRY_AFTER_SECS,
    MAX_RETRY_BACKOFF_MS,
};
use super::retry::{send_chunk_with_retry, send_chunks_parallel, SendCtx};
use super::{build_sync_http_client, sanitize_url_for_log, ResolvedHttpMeta};

#[derive(Serialize, Deserialize)]
struct HttpPreparedTokenPayload {
    txn_label: String, epoch_id: u64, chunk_count: usize, total_rows: u64, noop: bool,
}

struct PreparedEpochChunks {
    txn_label: String,
    epoch_id: u64,
    chunks: Vec<EncodedHttpChunk>,
    delivered: Vec<AtomicBool>,
}

/// Pure Safe-Rust parallel bulk HTTP / Webhook transactional sink (`ManagedTableSink`).
pub struct HttpBulkSink {
    cfg: HttpSinkConfig, meta: ResolvedHttpMeta, client: SyncHttpClient,
    table_id: TableId, table_label: String, pk_columns: Vec<String>, safe_url: String,
    schema: Option<TableSpec>, active_epoch: Option<(String, u64, WriteMode)>,
    staged_ops: Vec<StagedHttpOp>, prepared: Option<PreparedEpochChunks>,
    last_committed: Option<(String, u64)>,
}

impl HttpBulkSink {
    pub fn from_config(
        cfg: &HttpSinkConfig, target_table: &TableId, pk_columns: &[String], _pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        let meta = ResolvedHttpMeta::from_config(cfg)?;
        let client = build_sync_http_client(cfg)?;
        let table_label = if target_table.namespace.is_empty() {
            target_table.name.clone()
        } else {
            target_table.qualified_name()
        };
        let safe_url = meta.scrub(sanitize_url_for_log(&cfg.url));
        Ok(Self {
            cfg: cfg.clone(), meta, client, table_id: target_table.clone(), table_label,
            pk_columns: pk_columns.to_vec(), safe_url, schema: None, active_epoch: None,
            staged_ops: Vec::new(), prepared: None, last_committed: None,
        })
    }

    pub fn staged_op_count(&self) -> usize { self.staged_ops.len() }
    pub fn prepared_chunk_count(&self) -> usize { self.prepared.as_ref().map_or(0, |p| p.chunks.len()) }

    fn sink_caps(&self) -> SinkCapabilities {
        let is_cdc = self.cfg.body_format == HttpSinkBodyFormat::CdcJson;
        let commit_guarantee = if self.meta.idempotency_header.is_some() {
            CommitGuarantee::IdempotentReplay
        } else {
            CommitGuarantee::AtLeastOnce
        };
        SinkCapabilities {
            commit_guarantee, accepts_ordered_op_stream: is_cdc, supports_upsert: is_cdc,
            supports_delete_by_key: is_cdc, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }

    fn http_method(&self) -> HttpMethod {
        match self.cfg.method { HttpSinkMethod::Post => HttpMethod::Post, HttpSinkMethod::Put => HttpMethod::Put }
    }
}

impl SinkSchemaAdmin for HttpBulkSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.schema.clone()) }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput("HttpBulkSink table mismatch".into()));
        }
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                if self.pk_columns.is_empty() && !pk_columns.is_empty() { self.pk_columns = pk_columns.clone(); }
                self.schema = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let evolved = apply_evolutions_to_schema(self.schema.as_ref().map(|s| s.schema.as_ref()), actions);
                let pks = self.schema.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_else(|| self.pk_columns.clone());
                self.schema = Some(TableSpec::new(table.clone(), evolved, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for HttpBulkSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::InvalidInput(
                "HTTP bulk sink does not support OverwriteTable/OverwritePartition (use append or upsert with body_format=cdc_json)".into(),
            ));
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.prepared = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        }
        let is_cdc = self.cfg.body_format == HttpSinkBodyFormat::CdcJson;
        match op {
            SinkWriteOp::Append(rb) => {
                let n = rb.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedHttpOp::Append(rb.clone())); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                if !is_cdc { return Err(ConnectorError::InvalidInput("HTTP sink Upsert requires body_format=cdc_json".into())); }
                validate_full_column_mask(batch, changed_cols_mask)?;
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedHttpOp::Upsert { batch: batch.clone(), col_mask: None }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(rb) => {
                if !is_cdc { return Err(ConnectorError::InvalidInput("HTTP sink DeleteByKey requires body_format=cdc_json".into())); }
                let n = rb.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedHttpOp::Delete(rb.clone())); }
                Ok(n)
            }
            SinkWriteOp::DeleteExactRows(_) => {
                Err(ConnectorError::InvalidInput(
                    "HTTP bulk sink does not support DeleteExactRows (supports_exact_keyless_delete = false)".into(),
                ))
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                if !is_cdc { return Err(ConnectorError::InvalidInput("HTTP sink OrderedChangelog requires body_format=cdc_json".into())); }
                validate_full_column_mask(&cb.batch.payload, cb.changed_cols_mask.as_deref())?;
                let n = count_ordered_changelog_events(cb)?;
                if n > 0 { self.staged_ops.push(StagedHttpOp::OrderedChangelog(cb.clone())); }
                Ok(n)
            }
            SinkWriteOp::OverwritePartition { .. } => {
                Err(ConnectorError::InvalidInput("HTTP sink does not support OverwritePartition".into()))
            }
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let staged = std::mem::take(&mut self.staged_ops);
        let encoder = HttpChunkEncoder::new(
            self.cfg.body_format, &self.table_label, self.cfg.max_batch_rows,
            self.cfg.max_batch_bytes, self.meta.hmac_secret.as_deref(),
        );
        let chunks = encoder.encode_staged_ops(staged)?;
        let total_rows: u64 = chunks.iter().map(|c| c.row_count).sum();
        let payload = HttpPreparedTokenPayload {
            txn_label: txn_label.to_string(), epoch_id,
            chunk_count: chunks.len(), total_rows, noop: chunks.is_empty(),
        };
        let delivered = (0..chunks.len()).map(|_| AtomicBool::new(false)).collect();
        self.prepared = Some(PreparedEpochChunks { txn_label: txn_label.to_string(), epoch_id, chunks, delivered });
        Ok(PreparedToken(serde_json::to_vec(&payload)
            .map_err(|e| ConnectorError::Protocol(format!("serialize HTTP prepared token: {e}")))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: HttpPreparedTokenPayload = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(format!("invalid HTTP prepared token: {e}")))?;
        if self.prepared.is_none()
            && self.last_committed.as_ref().is_some_and(|(lbl, eid)| *lbl == p.txn_label && *eid == p.epoch_id)
        {
            self.active_epoch = None;
            return Ok(SinkReceipt { sink_kind: "http", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if p.noop {
            let _ = self
                .prepared
                .as_ref()
                .filter(|pr| pr.epoch_id == p.epoch_id && pr.txn_label == p.txn_label)
                .ok_or_else(|| {
                    ConnectorError::Transport("HTTP sink prepared chunks mismatch; replay epoch".into())
                })?;
            self.active_epoch = None;
            self.prepared = None;
            self.last_committed = Some((p.txn_label, p.epoch_id));
            return Ok(SinkReceipt { sink_kind: "http", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let prep = self.prepared.as_ref()
            .filter(|pr| pr.epoch_id == p.epoch_id && pr.txn_label == p.txn_label)
            .ok_or_else(|| ConnectorError::Transport("HTTP sink prepared chunks missing; replay epoch".into()))?;
        let ctx = SendCtx {
            method: self.http_method(), url: self.cfg.url.as_str(), safe_url: self.safe_url.as_str(),
            default_content_type: (!self.meta.has_custom_content_type).then_some(body_format_content_type(self.cfg.body_format)),
            meta: &self.meta, retry_statuses: &self.cfg.retry_statuses,
            max_retries: self.cfg.max_retries, txn_label: &prep.txn_label,
        };
        let total_rows = if prep.chunks.len() <= 1 || self.cfg.parallel_workers <= 1 {
            let stop = AtomicBool::new(false);
            let mut acc = 0u64;
            for (idx, c) in prep.chunks.iter().enumerate() {
                if prep.delivered[idx].load(Ordering::Acquire) {
                    acc += c.row_count;
                    continue;
                }
                let n = send_chunk_with_retry(&self.client, &ctx, c, &stop)?;
                prep.delivered[idx].store(true, Ordering::Release);
                acc += n;
            }
            acc
        } else {
            send_chunks_parallel(&self.client, &ctx, &prep.chunks, &prep.delivered, self.cfg.parallel_workers)?
        };
        self.active_epoch = None;
        self.prepared = None;
        self.last_committed = Some((p.txn_label, p.epoch_id));
        Ok(SinkReceipt { sink_kind: "http", epoch_or_version: p.epoch_id, physical_rows_written: total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None;
        self.staged_ops.clear();
        self.prepared = None;
        Ok(())
    }
}

fn validate_full_column_mask(rb: &RecordBatch, mask: Option<&[bool]>) -> Result<(), ConnectorError> {
    let Some(m) = mask else { return Ok(()); };
    let ncols = rb.num_columns();
    let has_op = rb.schema().index_of(ORDERED_OP_COLUMN).is_ok();
    if m.len() != ncols && !(has_op && m.len() + 1 == ncols) {
        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
    }
    if m.iter().any(|&c| !c) {
        return Err(ConnectorError::InvalidInput(
            "HTTP bulk sink does not support partial-column masks (supports_partial_column_update = false)".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::FixedSizeBinaryArray;
    use arrow_schema::{DataType, Field, Schema};

    #[test]
    fn r6_sn_4_rejects_unprepared_noop_token_without_mutating_last_committed() {
        let cfg = HttpSinkConfig {
            url: "http://127.0.0.1:9/ingest".into(),
            health_url: None,
            method: HttpSinkMethod::Post,
            body_format: HttpSinkBodyFormat::JsonArray,
            auth_mode: deltaring_connector::HttpSinkAuthMode::None,
            user: None, password: None, token: None, api_key: None,
            api_key_header: "X-API-Key".into(), hmac_secret: None,
            hmac_header: "X-DeltaRing-Signature".into(),
            idempotency_header: Some("Idempotency-Key".into()),
            headers: std::collections::BTreeMap::new(),
            max_batch_rows: 100, max_batch_bytes: 65_536, parallel_workers: 1,
            retry_statuses: vec![503], max_retries: 0, drop_column_policy: Default::default(),
            require_exact_once: false, connect_timeout_ms: 1_000, io_timeout_ms: 1_000, tls: None,
        };
        let tid = TableId::new("public", "events");
        let mut sink = HttpBulkSink::from_config(&cfg, &tid, &[], 1).unwrap();
        let forged = PreparedToken(
            serde_json::to_vec(&serde_json::json!({
                "txn_label": "stale_lbl", "epoch_id": 7, "chunk_count": 0, "total_rows": 0, "noop": true
            }))
            .unwrap(),
        );
        assert!(matches!(sink.commit_epoch(&forged), Err(ConnectorError::Transport(_))));
        assert!(sink.last_committed.is_none());

        sink.begin_epoch("real_lbl", 1, WriteMode::Append).unwrap();
        let tok = sink.prepare_epoch("real_lbl", 1).unwrap();
        assert!(!sink.commit_epoch(&tok).unwrap().skipped_duplicate);
        assert!(sink.commit_epoch(&tok).unwrap().skipped_duplicate);
        assert!(matches!(sink.commit_epoch(&forged), Err(ConnectorError::Transport(_))));
        assert_eq!(sink.last_committed, Some(("real_lbl".into(), 1)));
    }

    #[test]
    fn r6_sn_13_fixed_size_binary_encodes_as_base64() {
        let schema = Arc::new(Schema::new(vec![Field::new("tag", DataType::FixedSizeBinary(2), true)]));
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![Some([0xdeu8, 0xad])].into_iter(), 2,
            ).unwrap())],
        ).unwrap();
        let mut enc = HttpChunkEncoder::new(deltaring_connector::HttpSinkBodyFormat::JsonArray, "t", 10, 4096, None);
        enc.encode_append(&rb).unwrap();
        let chunks = enc.finish();
        let v: serde_json::Value = serde_json::from_slice(&chunks[0].body).unwrap();
        assert_eq!(v[0]["tag"], "3q0=");
    }
}
