//! Generic Parallel Pooled HTTP / Webhook Bulk Transactional Sink (`http_sink::sink`).
//!
//! `prepare_epoch` pre-encodes Arrow batches into bounded JSON / NDJSON / CDC chunks (with exact
//! row counts and optional pre-computed HMAC-SHA256 signatures) and drops staged `RecordBatch`es
//! immediately. `commit_epoch` delivers chunks in parallel (`std::thread::scope`) over Keep-Alive
//! [`SyncHttpClient`] with deterministic `Idempotency-Key`, bounded `Retry-After` backoff, and
//! fail-fast non-retryable `4xx` handling.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, HttpSinkBodyFormat,
    HttpSinkConfig, HttpSinkMethod, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::http_sync::{HttpMethod, SyncHttpClient};

use super::codec::{
    body_format_content_type, count_ordered_changelog_events, EncodedHttpChunk, HttpChunkEncoder,
    StagedHttpOp,
};
use super::{build_sync_http_client, sanitize_url_for_log, ResolvedHttpMeta};

pub const BASE_RETRY_BACKOFF_MS: u64 = 25;
pub const MAX_RETRY_BACKOFF_MS: u64 = 5_000;
pub const MAX_RETRY_AFTER_SECS: u64 = 30;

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

/// Parses a numeric `Retry-After` header (integer seconds), capped at [`MAX_RETRY_AFTER_SECS`].
pub fn parse_retry_after(raw: &str) -> Option<Duration> {
    let t = raw.trim();
    if t.is_empty() || !t.bytes().all(|b| b.is_ascii_digit()) { return None; }
    Some(Duration::from_secs(t.parse::<u64>().ok()?.min(MAX_RETRY_AFTER_SECS)))
}

/// Computes bounded retry backoff, honoring numeric `Retry-After` when present and falling back to
/// exponential backoff (`25ms * 2^attempt`, capped at `5_000ms`).
pub fn compute_retry_delay(attempt: u32, retry_after: Option<&str>) -> Duration {
    if let Some(ra) = retry_after.and_then(parse_retry_after) { return ra; }
    let ms = BASE_RETRY_BACKOFF_MS.saturating_mul(1u64 << attempt.min(10)).min(MAX_RETRY_BACKOFF_MS);
    Duration::from_millis(ms)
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
            if let Some(ref prep) = self.prepared {
                if prep.epoch_id != p.epoch_id || prep.txn_label != p.txn_label {
                    return Err(ConnectorError::Transport("HTTP sink prepared chunks mismatch; replay epoch".into()));
                }
            }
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
            let mut acc = 0u64;
            for (idx, c) in prep.chunks.iter().enumerate() {
                if prep.delivered[idx].load(Ordering::Acquire) {
                    acc += c.row_count;
                    continue;
                }
                let n = send_chunk_with_retry(&self.client, &ctx, c)?;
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

struct SendCtx<'a> {
    method: HttpMethod, url: &'a str, safe_url: &'a str, default_content_type: Option<&'a str>,
    meta: &'a ResolvedHttpMeta, retry_statuses: &'a [u16], max_retries: u32, txn_label: &'a str,
}

fn send_chunks_parallel(
    client: &SyncHttpClient, ctx: &SendCtx<'_>, chunks: &[EncodedHttpChunk],
    delivered: &[AtomicBool], parallel_workers: usize,
) -> Result<u64, ConnectorError> {
    let (next, aborted) = (AtomicUsize::new(0), AtomicBool::new(false));
    let workers = chunks.len().min(parallel_workers.max(1));
    std::thread::scope(|s| {
        let handles: Vec<_> = (0..workers).map(|_| {
            let (cli, nxt, stop) = (client.clone(), &next, &aborted);
            s.spawn(move || -> Result<u64, ConnectorError> {
                let mut rows = 0u64;
                while !stop.load(Ordering::Acquire) {
                    let idx = nxt.fetch_add(1, Ordering::Relaxed);
                    let Some(chunk) = chunks.get(idx) else { break };
                    if delivered[idx].load(Ordering::Acquire) {
                        rows += chunk.row_count;
                        continue;
                    }
                    match send_chunk_with_retry(&cli, ctx, chunk) {
                        Ok(n) => { delivered[idx].store(true, Ordering::Release); rows += n; }
                        Err(e) => { stop.store(true, Ordering::Release); return Err(e); }
                    }
                }
                Ok(rows)
            })
        }).collect();
        let (mut total, mut first_err) = (0u64, None::<ConnectorError>);
        for h in handles {
            match h.join() {
                Ok(Ok(n)) => total += n,
                Ok(Err(e)) => { if first_err.is_none() { first_err = Some(e); } }
                Err(_) => { if first_err.is_none() { first_err = Some(ConnectorError::Transport("HTTP bulk sink worker panicked".into())); } }
            }
        }
        first_err.map_or(Ok(total), Err)
    })
}

fn send_chunk_with_retry(
    client: &SyncHttpClient, ctx: &SendCtx<'_>, chunk: &EncodedHttpChunk,
) -> Result<u64, ConnectorError> {
    let idemp_val = ctx.meta.idempotency_header.as_ref().map(|_| format!("{}:{}", ctx.txn_label, chunk.chunk_index));
    let mut hdrs: Vec<(&str, &str)> = Vec::with_capacity(ctx.meta.base_headers.len() + 3);
    if let Some(ct) = ctx.default_content_type { hdrs.push(("Content-Type", ct)); }
    for (k, v) in &ctx.meta.base_headers { hdrs.push((k.as_str(), v.as_str())); }
    if let (Some(ref h), Some(ref sig)) = (&ctx.meta.hmac_header, &chunk.hmac_signature) {
        hdrs.push((h.as_str(), sig.as_str()));
    }
    if let (Some(ref h), Some(ref val)) = (&ctx.meta.idempotency_header, &idemp_val) {
        hdrs.push((h.as_str(), val.as_str()));
    }
    for attempt in 0..=ctx.max_retries {
        match client.send(ctx.method, ctx.url, &ctx.meta.auth, &hdrs, &chunk.body) {
            Ok(resp) if (200..300).contains(&resp.status) => return Ok(chunk.row_count),
            Ok(resp) if ctx.retry_statuses.contains(&resp.status) => {
                if attempt == ctx.max_retries {
                    let msg = format!(
                        "HTTP {} {} chunk {} failed with retryable HTTP {} after {} retries: {}",
                        ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, resp.status,
                        ctx.max_retries, ctx.meta.body_snippet(&resp.body),
                    );
                    return Err(ConnectorError::Transport(ctx.meta.scrub(msg)));
                }
                let delay = compute_retry_delay(attempt, resp.header("retry-after"));
                if !delay.is_zero() { std::thread::sleep(delay); }
            }
            Ok(resp) => {
                let kind = match resp.status { 401 => "authentication failed", 403 => "access denied", _ => "rejected" };
                let msg = format!(
                    "HTTP {} {} chunk {} {} (HTTP {}): {}",
                    ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, kind, resp.status,
                    ctx.meta.body_snippet(&resp.body),
                );
                return Err(ConnectorError::Protocol(ctx.meta.scrub(msg)));
            }
            Err(LakehouseError::InvalidInput(m)) => return Err(ConnectorError::InvalidInput(ctx.meta.scrub(m))),
            Err(e) => {
                let raw = e.to_string();
                let non_retryable_tls = is_non_retryable_transport(&raw);
                if non_retryable_tls || attempt == ctx.max_retries {
                    let msg = format!(
                        "HTTP {} {} chunk {} transport failed: {}",
                        ctx.method.as_str(), ctx.safe_url, chunk.chunk_index, raw,
                    );
                    return Err(if non_retryable_tls {
                        ConnectorError::Protocol(ctx.meta.scrub(msg))
                    } else {
                        ConnectorError::Transport(ctx.meta.scrub(msg))
                    });
                }
                let delay = compute_retry_delay(attempt, None);
                if !delay.is_zero() { std::thread::sleep(delay); }
            }
        }
    }
    unreachable!("retry loop always returns")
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

fn is_non_retryable_transport(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("certificate") || lower.contains("unknown issuer")
        || lower.contains("not valid for name") || lower.contains("tls handshake")
        || lower.contains("invalid dns name")
}
