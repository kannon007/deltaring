//! Google BigQuery Free Parquet/NDJSON Load Job, Atomic `MERGE` & Streaming Sink (`bigquery::sink`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, BigQueryLoadFormat, BigQuerySinkConfig, BigQueryWriteStrategy,
    ColumnEvolution, CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::auth_jwt::unix_epoch_secs;
use crate::bigquery::client::BigQueryClient;
use crate::bigquery::encode::{
    build_staging_schema, encode_batches_to_ndjson, encode_batches_to_parquet,
    encode_streaming_chunks, BqStagedBatch,
};
use crate::common_util::{extract_ordered_signs, validate_full_column_mask};
use crate::bigquery::sql::{
    build_merge_sql, esc_ident, fq_table, merge_job_id_for_label, sanitize_bq_job_id,
    staging_table_for_label, truncate_job_id_for_label, unique_bq_job_id,
};
use crate::bigquery::types::{arrow_schema_to_bq_fields, bq_schema_to_arrow_schema, BqFieldSpec};

#[derive(Serialize, Deserialize)]
enum BqPreparedStrategy {
    NoOp,
    TruncateOnly { job_id: String },
    DirectLoad { load_job_id: String },
    StagingMerge {
        staging_table: String,
        merge_job_id: String,
        columns: Vec<String>,
        pk_columns: Vec<String>,
        #[serde(default)]
        overwrite_job_id: Option<String>,
    },
    StreamingInsert { overwrite_job_id: Option<String> },
}

#[derive(Serialize, Deserialize)]
struct BqPreparedPayload {
    txn_label: String,
    epoch_id: u64,
    physical_rows: u64,
    strategy: BqPreparedStrategy,
}

struct PreparedDirectLoad {
    txn_label: String,
    epoch_id: u64,
    load_job_id: String,
    src_fmt: &'static str,
    write_disposition: &'static str,
    fields: Vec<BqFieldSpec>,
    payload: Vec<u8>,
}

struct PreparedStreaming {
    txn_label: String,
    epoch_id: u64,
    chunks: Vec<Vec<u8>>,
    delivered: usize,
    overwrite_done: bool,
}

/// Pure Safe-Rust Google BigQuery transactional sink (`LoadJob` Parquet/NDJSON + `MERGE` / `insertAll`).
pub struct BigQuerySink {
    client: BigQueryClient,
    table_id: TableId,
    dataset: String,
    bq_table: String,
    pk_columns: Vec<String>,
    load_format: BigQueryLoadFormat,
    write_strategy: BigQueryWriteStrategy,
    staging_expiration_secs: u64,
    target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>,
    staged_ops: Vec<BqStagedBatch>,
    has_keyed_mutation: bool,
    prepared_direct_load: Option<PreparedDirectLoad>,
    prepared_streaming: Option<PreparedStreaming>,
}

impl BigQuerySink {
    pub fn from_config(
        cfg: &BigQuerySinkConfig, target_table: &TableId, pk_columns: &[String], _pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = BigQueryClient::from_sink_config(cfg)?;
        let bq_table = cfg.table_name.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target_table.name.clone());
        Ok(Self {
            client, table_id: target_table.clone(), dataset: cfg.dataset.trim().to_string(),
            bq_table, pk_columns: pk_columns.to_vec(), load_format: cfg.load_format,
            write_strategy: cfg.write_strategy, staging_expiration_secs: cfg.staging_expiration_secs,
            target_schema: None, active_epoch: None, staged_ops: Vec::new(),
            has_keyed_mutation: false, prepared_direct_load: None, prepared_streaming: None,
        })
    }

    pub fn with_metadata_url(mut self, url: impl Into<String>) -> Self { self.client = self.client.with_metadata_url(url); self }
    pub fn with_multipart_limit(mut self, bytes: usize) -> Self { self.client = self.client.with_multipart_limit(bytes); self }
    pub fn with_resumable_chunk_bytes(mut self, bytes: usize) -> Self { self.client = self.client.with_resumable_chunk_bytes(bytes); self }
    pub fn client(&self) -> &BigQueryClient { &self.client }
    pub fn bq_table_name(&self) -> &str { &self.bq_table }

    fn sink_caps(&self) -> SinkCapabilities {
        let is_streaming = self.write_strategy == BigQueryWriteStrategy::StreamingInsert;
        let has_pk = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: if is_streaming { CommitGuarantee::AtLeastOnce } else { CommitGuarantee::IdempotentReplay },
            accepts_ordered_op_stream: false,
            supports_upsert: has_pk && !is_streaming,
            supports_delete_by_key: has_pk && !is_streaming,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }

    fn resolve_target_schema(&mut self, staged: &[BqStagedBatch]) -> Result<SchemaRef, ConnectorError> {
        if let Some(ref s) = self.target_schema { return Ok(Arc::clone(s)); }
        if let Some(st) = staged.iter().find(|s| !s.is_delete) {
            let s = st.batch.schema();
            self.target_schema = Some(Arc::clone(&s));
            return Ok(s);
        }
        if let Some(meta) = self.client.get_table(&self.dataset, &self.bq_table)? {
            let s = bq_schema_to_arrow_schema(&meta.fields);
            self.target_schema = Some(Arc::clone(&s));
            return Ok(s);
        }
        staged.first().map(|s| s.batch.schema()).ok_or_else(|| {
            ConnectorError::InvalidInput("BigQuerySink cannot infer target schema for delete-only epoch".into())
        })
    }

    fn fq_table(&self, table: &str) -> String {
        fq_table(self.client.project_id(), &self.dataset, table)
    }
}

impl SinkSchemaAdmin for BigQuerySink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(meta) = self.client.get_table(&self.dataset, &self.bq_table)? else { return Ok(None); };
        let schema = bq_schema_to_arrow_schema(&meta.fields);
        if table == &self.table_id { self.target_schema = Some(Arc::clone(&schema)); }
        let pks = if !self.pk_columns.is_empty() { self.pk_columns.clone() } else { meta.pk_columns };
        Ok(Some(TableSpec::new(table.clone(), schema, pks)))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id { return Err(ConnectorError::InvalidInput("BigQuerySink table mismatch".into())); }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.client.create_table(&self.dataset, &self.bq_table, &arrow_schema_to_bq_fields(schema), pk_columns, None)?;
                if self.pk_columns.is_empty() && !pk_columns.is_empty() { self.pk_columns = pk_columns.clone(); }
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                if self.target_schema.is_none() { let _ = self.inspect_table(table)?; }
                let (fq, mut pending_patch) = (self.fq_table(&self.bq_table), Vec::new());
                let flush_patch = |cli: &BigQueryClient, ds: &str, tbl: &str, schema: &mut Option<SchemaRef>, batch: &mut Vec<ColumnEvolution>| -> Result<(), ConnectorError> {
                    if batch.is_empty() { return Ok(()); }
                    let evolved = apply_evolutions_to_schema(schema.as_deref(), batch);
                    cli.patch_table_schema(ds, tbl, &arrow_schema_to_bq_fields(&evolved))?;
                    *schema = Some(evolved);
                    batch.clear();
                    Ok(())
                };
                for act in actions {
                    match act {
                        ColumnEvolution::DropColumn { name } => {
                            flush_patch(&self.client, &self.dataset, &self.bq_table, &mut self.target_schema, &mut pending_patch)?;
                            let sql = format!("ALTER TABLE {fq} DROP COLUMN IF EXISTS `{}`", esc_ident(name));
                            self.client.run_query_job(&unique_bq_job_id("ddl_drop"), &sql, &[])?;
                            self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), std::slice::from_ref(act)));
                        }
                        ColumnEvolution::RenameColumn { from, to } => {
                            flush_patch(&self.client, &self.dataset, &self.bq_table, &mut self.target_schema, &mut pending_patch)?;
                            let sql = format!("ALTER TABLE {fq} RENAME COLUMN `{}` TO `{}`", esc_ident(from), esc_ident(to));
                            self.client.run_query_job(&unique_bq_job_id("ddl_ren"), &sql, &[])?;
                            self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), std::slice::from_ref(act)));
                        }
                        other => pending_patch.push(other.clone()),
                    }
                }
                flush_patch(&self.client, &self.dataset, &self.bq_table, &mut self.target_schema, &mut pending_patch)?;
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for BigQuerySink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected("BigQuerySink does not support WriteMode::OverwritePartition".into()));
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.has_keyed_mutation = false;
        self.prepared_direct_load = None;
        self.prepared_streaming = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() {
            return Err(ConnectorError::InvalidInput("BigQuerySink::write_op called before begin_epoch".into()));
        }
        match op {
            SinkWriteOp::Append(b) => { let n = b.num_rows() as u64; if n > 0 { self.staged_ops.push(BqStagedBatch { batch: b.clone(), signs: None, is_delete: false }); } Ok(n) }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                validate_full_column_mask(changed_cols_mask, batch.num_columns(), "BigQuerySink")?;
                let n = batch.num_rows() as u64;
                if n > 0 { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: batch.clone(), signs: None, is_delete: false }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(b) => { let n = b.num_rows() as u64; if n > 0 { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: b.clone(), signs: None, is_delete: true }); } Ok(n) }
            SinkWriteOp::OrderedChangelog(cb) => {
                validate_full_column_mask(cb.changed_cols_mask.as_deref(), cb.batch.payload.num_columns(), "BigQuerySink")?;
                match extract_ordered_signs(cb)? {
                    Some((base, signs, cnt)) => { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: base, signs: Some(signs), is_delete: false }); Ok(cnt) }
                    None => Ok(0),
                }
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for BigQuerySink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let has_mutation = std::mem::take(&mut self.has_keyed_mutation);
        if staged.iter().all(|s| s.batch.num_rows() == 0) {
            let st = if mode == WriteMode::OverwriteTable {
                BqPreparedStrategy::TruncateOnly { job_id: merge_job_id_for_label(txn_label) }
            } else {
                BqPreparedStrategy::NoOp
            };
            return encode_token(txn_label, epoch_id, 0, st);
        }
        let target_schema = self.resolve_target_schema(&staged)?;
        if self.write_strategy == BigQueryWriteStrategy::StreamingInsert {
            let has_delete = staged.iter().any(|s| s.is_delete || s.signs.as_ref().is_some_and(|sv| sv.iter().any(|&v| v < 0)));
            if has_delete {
                return Err(ConnectorError::InvalidInput("BigQuery write_strategy=streaming_insert does not support deletes; use load_job".into()));
            }
            if mode == WriteMode::Upsert || has_mutation {
                return Err(ConnectorError::InvalidInput("BigQuery write_strategy=streaming_insert does not support upserts; use load_job".into()));
            }
            let (chunks, rows) = encode_streaming_chunks(txn_label, &target_schema, &staged)?;
            drop(staged);
            self.prepared_streaming = Some(PreparedStreaming {
                txn_label: txn_label.to_string(), epoch_id, chunks, delivered: 0, overwrite_done: false,
            });
            let ow = (mode == WriteMode::OverwriteTable).then(|| merge_job_id_for_label(txn_label));
            return encode_token(txn_label, epoch_id, rows, BqPreparedStrategy::StreamingInsert { overwrite_job_id: ow });
        }
        let load_job_id = sanitize_bq_job_id(txn_label);
        let src_fmt = if self.load_format == BigQueryLoadFormat::Parquet { "PARQUET" } else { "NEWLINE_DELIMITED_JSON" };
        if mode != WriteMode::Upsert && !has_mutation {
            let (payload, rows) = match self.load_format {
                BigQueryLoadFormat::Parquet => encode_batches_to_parquet(&staged, &target_schema, false)?,
                BigQueryLoadFormat::Ndjson => encode_batches_to_ndjson(&staged, &target_schema, false)?,
            };
            drop(staged);
            let fields = arrow_schema_to_bq_fields(&target_schema);
            let write_disposition = if mode == WriteMode::OverwriteTable { "WRITE_TRUNCATE" } else { "WRITE_APPEND" };
            // Defer DirectLoad upload to commit_epoch so abort_by_label never leaves a mutated target table.
            self.prepared_direct_load = Some(PreparedDirectLoad {
                txn_label: txn_label.to_string(), epoch_id, load_job_id: load_job_id.clone(),
                src_fmt, write_disposition, fields, payload,
            });
            return encode_token(txn_label, epoch_id, rows, BqPreparedStrategy::DirectLoad { load_job_id });
        }
        if self.pk_columns.is_empty() {
            return Err(ConnectorError::InvalidInput("BigQuery Upsert/DeleteByKey requires non-empty pk_columns".into()));
        }
        let stg_table = staging_table_for_label(txn_label);
        let stg_schema = build_staging_schema(&target_schema, &self.pk_columns);
        let stg_fields = arrow_schema_to_bq_fields(&stg_schema);
        let exp_ms = unix_epoch_secs().saturating_add(self.staging_expiration_secs).saturating_mul(1_000);
        self.client.create_table(&self.dataset, &stg_table, &stg_fields, &[], Some(exp_ms))?;
        let (payload, rows) = match self.load_format {
            BigQueryLoadFormat::Parquet => encode_batches_to_parquet(&staged, &stg_schema, true)?,
            BigQueryLoadFormat::Ndjson => encode_batches_to_ndjson(&staged, &target_schema, true)?,
        };
        drop(staged);
        self.client.upload_load_job(&load_job_id, &self.dataset, &stg_table, src_fmt, "WRITE_TRUNCATE", Some(&stg_fields), &payload)?;
        let columns = target_schema.fields().iter().map(|f| f.name().clone()).collect();
        let overwrite_job_id = (mode == WriteMode::OverwriteTable).then(|| truncate_job_id_for_label(txn_label));
        encode_token(txn_label, epoch_id, rows, BqPreparedStrategy::StagingMerge {
            staging_table: stg_table, merge_job_id: merge_job_id_for_label(txn_label), columns,
            pk_columns: self.pk_columns.clone(), overwrite_job_id,
        })
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: BqPreparedPayload = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(format!("invalid BigQuery PreparedToken: {e}")))?;
        self.active_epoch = None;
        match p.strategy {
            BqPreparedStrategy::NoOp => Ok(receipt(p.epoch_id, 0, false)),
            BqPreparedStrategy::TruncateOnly { job_id } => {
                let out = self.client.run_query_job(&job_id, &format!("TRUNCATE TABLE {}", self.fq_table(&self.bq_table)), &[])?;
                Ok(receipt(p.epoch_id, 0, out.was_duplicate))
            }
            BqPreparedStrategy::DirectLoad { load_job_id } => {
                if let Some(ref dl) = self.prepared_direct_load {
                    if dl.epoch_id == p.epoch_id && dl.txn_label == p.txn_label {
                        let out = self.client.upload_load_job(
                            &dl.load_job_id, &self.dataset, &self.bq_table, dl.src_fmt,
                            dl.write_disposition, Some(&dl.fields), &dl.payload,
                        )?;
                        self.prepared_direct_load = None;
                        return Ok(receipt(p.epoch_id, p.physical_rows, out.was_duplicate));
                    }
                }
                if self.client.poll_job_if_exists(&load_job_id)?.is_some() {
                    return Ok(receipt(p.epoch_id, 0, true));
                }
                Err(ConnectorError::Transport("BigQuery direct load payload missing; replay epoch".into()))
            }
            BqPreparedStrategy::StagingMerge { staging_table, merge_job_id, columns, pk_columns, overwrite_job_id } => {
                let target_fq = self.fq_table(&self.bq_table);
                if let Some(ow_jid) = overwrite_job_id {
                    self.client.run_query_job(&ow_jid, &format!("TRUNCATE TABLE {target_fq}"), &[])?;
                }
                let sql = build_merge_sql(&target_fq, &self.fq_table(&staging_table), &columns, &pk_columns);
                let out = self.client.run_query_job(&merge_job_id, &sql, &[])?;
                let _ = self.client.delete_table(&self.dataset, &staging_table);
                Ok(receipt(p.epoch_id, p.physical_rows, out.was_duplicate))
            }
            BqPreparedStrategy::StreamingInsert { overwrite_job_id } => {
                let prep = self.prepared_streaming.as_mut()
                    .filter(|ps| ps.epoch_id == p.epoch_id && ps.txn_label == p.txn_label)
                    .ok_or_else(|| ConnectorError::Transport("BigQuery streaming chunks missing; replay epoch".into()))?;
                if let Some(jid) = overwrite_job_id {
                    if !prep.overwrite_done {
                        let fq = fq_table(self.client.project_id(), &self.dataset, &self.bq_table);
                        self.client.run_query_job(&jid, &format!("TRUNCATE TABLE {fq}"), &[])?;
                        prep.overwrite_done = true;
                    }
                }
                while prep.delivered < prep.chunks.len() {
                    self.client.streaming_insert_all(&self.dataset, &self.bq_table, &prep.chunks[prep.delivered])?;
                    prep.delivered += 1;
                }
                self.prepared_streaming = None;
                Ok(receipt(p.epoch_id, p.physical_rows, false))
            }
        }
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None;
        self.staged_ops.clear();
        self.has_keyed_mutation = false;
        self.prepared_direct_load = None;
        self.prepared_streaming = None;
        let stg = token.and_then(|t| serde_json::from_slice::<BqPreparedPayload>(&t.0).ok())
            .and_then(|p| match p.strategy { BqPreparedStrategy::StagingMerge { staging_table, .. } => Some(staging_table), _ => None })
            .unwrap_or_else(|| staging_table_for_label(txn_label));
        let _ = self.client.delete_table(&self.dataset, &stg);
        Ok(())
    }
}

fn receipt(epoch_id: u64, rows: u64, skipped_duplicate: bool) -> SinkReceipt {
    SinkReceipt {
        sink_kind: "bigquery",
        epoch_or_version: epoch_id,
        physical_rows_written: if skipped_duplicate { 0 } else { rows },
        skipped_duplicate,
    }
}

fn encode_token(txn_label: &str, epoch_id: u64, physical_rows: u64, strategy: BqPreparedStrategy) -> Result<PreparedToken, ConnectorError> {
    Ok(PreparedToken(
        serde_json::to_vec(&BqPreparedPayload { txn_label: txn_label.to_string(), epoch_id, physical_rows, strategy })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
    ))
}
