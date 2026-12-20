//! Google BigQuery Free Parquet/NDJSON Load Job, Atomic `MERGE` & Streaming Sink (`bigquery::sink`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt8Array};
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, BigQueryLoadFormat, BigQuerySinkConfig, BigQueryWriteStrategy,
    ChangelogBatch, ColumnEvolution, CommitGuarantee, ConnectorError, PreparedToken, RowKind,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TableSpec, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};

use crate::auth_jwt::unix_epoch_secs;
use crate::bigquery::client::BigQueryClient;
use crate::bigquery::types::{
    arrow_schema_to_bq_fields, bq_schema_to_arrow_schema, build_staging_schema,
    encode_batches_to_ndjson, encode_batches_to_parquet, write_bq_row_json_fields, BqStagedBatch,
    BQ_STAGING_OP_COLUMN,
};
use crate::lakehouse::files_writer::write_json_escaped_str;

const STREAMING_CHUNK_MAX_ROWS: usize = 500;
const STREAMING_CHUNK_MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
enum BqPreparedStrategy {
    NoOp,
    TruncateOnly { job_id: String },
    DirectLoad { load_job_id: String, was_duplicate: bool },
    StagingMerge { staging_table: String, merge_job_id: String, columns: Vec<String>, pk_columns: Vec<String> },
    StreamingInsert { overwrite_job_id: Option<String> },
}

#[derive(Serialize, Deserialize)]
struct BqPreparedPayload {
    txn_label: String, epoch_id: u64, physical_rows: u64, strategy: BqPreparedStrategy,
}

/// Pure Safe-Rust Google BigQuery transactional sink (`LoadJob` Parquet/NDJSON + `MERGE` / `insertAll`).
pub struct BigQuerySink {
    client: BigQueryClient, table_id: TableId, dataset: String, bq_table: String,
    pk_columns: Vec<String>, load_format: BigQueryLoadFormat, write_strategy: BigQueryWriteStrategy,
    staging_expiration_secs: u64, target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>, staged_ops: Vec<BqStagedBatch>,
    has_keyed_mutation: bool, prepared_streaming: Option<(u64, Vec<Vec<u8>>)>,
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
            has_keyed_mutation: false, prepared_streaming: None,
        })
    }

    pub fn with_metadata_url(mut self, url: impl Into<String>) -> Self { self.client = self.client.with_metadata_url(url); self }
    pub fn with_multipart_limit(mut self, bytes: usize) -> Self { self.client = self.client.with_multipart_limit(bytes); self }
    pub fn with_resumable_chunk_bytes(mut self, bytes: usize) -> Self { self.client = self.client.with_resumable_chunk_bytes(bytes); self }
    pub fn client(&self) -> &BigQueryClient { &self.client }
    pub fn bq_table_name(&self) -> &str { &self.bq_table }

    fn sink_caps(&self) -> SinkCapabilities {
        let has_pk = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay, accepts_ordered_op_stream: false,
            supports_upsert: has_pk, supports_delete_by_key: has_pk, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: false,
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
        format!("`{}.{}.{}`", esc_ident(self.client.project_id()), esc_ident(&self.dataset), esc_ident(table))
    }

    fn encode_streaming_chunks(
        &self, txn_label: &str, target_schema: &SchemaRef, staged: &[BqStagedBatch],
    ) -> Result<(Vec<Vec<u8>>, u64), ConnectorError> {
        let (mut chunks, mut total_rows, mut row_seq) = (Vec::new(), 0u64, 0u64);
        let (mut cur, mut cur_rows) = (Vec::new(), 0usize);
        let (mut item, mut id_buf) = (Vec::with_capacity(512), String::with_capacity(64));
        let start_chunk = |buf: &mut Vec<u8>| {
            buf.clear();
            buf.extend_from_slice(br#"{"kind":"bigquery#tableDataInsertAllRequest","skipInvalidRows":false,"ignoreUnknownValues":false,"rows":["#);
        };
        start_chunk(&mut cur);
        for st in staged {
            if st.is_delete || st.signs.as_ref().is_some_and(|sv| sv.iter().any(|&s| s < 0)) {
                return Err(ConnectorError::InvalidInput("BigQuery write_strategy=streaming_insert does not support deletes; use load_job".into()));
            }
            let col_map: Vec<Option<usize>> = target_schema.fields().iter()
                .map(|f| st.batch.schema().fields().iter().position(|sf| sf.name().eq_ignore_ascii_case(f.name()))).collect();
            for r in 0..st.batch.num_rows() {
                if st.signs.as_ref().is_some_and(|sv| sv[r] == 0) { continue; }
                item.clear(); id_buf.clear();
                let _ = write!(&mut id_buf, "{txn_label}:{row_seq}");
                row_seq += 1;
                item.extend_from_slice(br#"{"insertId":"#);
                write_json_escaped_str(&mut item, &id_buf);
                item.extend_from_slice(br#","json":{"#);
                write_bq_row_json_fields(&mut item, &st.batch, target_schema, &col_map, r)?;
                item.extend_from_slice(b"}}");
                if cur_rows > 0 && (cur_rows >= STREAMING_CHUNK_MAX_ROWS || cur.len() + item.len() + 4 > STREAMING_CHUNK_MAX_BYTES) {
                    cur.extend_from_slice(b"]}"); chunks.push(std::mem::take(&mut cur)); start_chunk(&mut cur); cur_rows = 0;
                }
                if cur_rows > 0 { cur.push(b','); }
                cur.extend_from_slice(&item);
                cur_rows += 1; total_rows += 1;
            }
        }
        if cur_rows > 0 { cur.extend_from_slice(b"]}"); chunks.push(cur); }
        Ok((chunks, total_rows))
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
                let (fq, mut needs_patch) = (self.fq_table(&self.bq_table), false);
                for (i, act) in actions.iter().enumerate() {
                    match act {
                        ColumnEvolution::DropColumn { name } => {
                            let sql = format!("ALTER TABLE {fq} DROP COLUMN IF EXISTS `{}`", esc_ident(name));
                            self.client.run_query_job(&format!("deltaring_ddl_drop_{}_{i}", unix_epoch_secs()), &sql, &[])?;
                        }
                        ColumnEvolution::RenameColumn { from, to } => {
                            let sql = format!("ALTER TABLE {fq} RENAME COLUMN `{}` TO `{}`", esc_ident(from), esc_ident(to));
                            self.client.run_query_job(&format!("deltaring_ddl_ren_{}_{i}", unix_epoch_secs()), &sql, &[])?;
                        }
                        _ => needs_patch = true,
                    }
                }
                let evolved = apply_evolutions_to_schema(self.target_schema.as_deref(), actions);
                if needs_patch {
                    self.client.patch_table_schema(&self.dataset, &self.bq_table, &arrow_schema_to_bq_fields(&evolved))?;
                }
                self.target_schema = Some(evolved);
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for BigQuerySink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear(); self.has_keyed_mutation = false; self.prepared_streaming = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() {
            return Err(ConnectorError::InvalidInput("BigQuerySink::write_op called before begin_epoch".into()));
        }
        match op {
            SinkWriteOp::Append(b) => { let n = b.num_rows() as u64; if n > 0 { self.staged_ops.push(BqStagedBatch { batch: b.clone(), signs: None, is_delete: false }); } Ok(n) }
            SinkWriteOp::Upsert { batch, .. } => { let n = batch.num_rows() as u64; if n > 0 { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: batch.clone(), signs: None, is_delete: false }); } Ok(n) }
            SinkWriteOp::DeleteByKey(b) => { let n = b.num_rows() as u64; if n > 0 { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: b.clone(), signs: None, is_delete: true }); } Ok(n) }
            SinkWriteOp::OrderedChangelog(cb) => match extract_ordered_signs(cb)? {
                Some((base, signs, cnt)) => { self.has_keyed_mutation = true; self.staged_ops.push(BqStagedBatch { batch: base, signs: Some(signs), is_delete: false }); Ok(cnt) }
                None => Ok(0),
            },
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for BigQuerySink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let has_mutation = std::mem::take(&mut self.has_keyed_mutation);
        if staged.iter().all(|s| s.batch.num_rows() == 0) {
            let st = if mode == WriteMode::OverwriteTable { BqPreparedStrategy::TruncateOnly { job_id: merge_job_id_for_label(txn_label) } } else { BqPreparedStrategy::NoOp };
            return encode_token(txn_label, epoch_id, 0, st);
        }
        let target_schema = self.resolve_target_schema(&staged)?;
        if self.write_strategy == BigQueryWriteStrategy::StreamingInsert {
            let (chunks, rows) = self.encode_streaming_chunks(txn_label, &target_schema, &staged)?;
            drop(staged);
            self.prepared_streaming = Some((epoch_id, chunks));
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
            let disp = if mode == WriteMode::OverwriteTable { "WRITE_TRUNCATE" } else { "WRITE_APPEND" };
            let out = self.client.upload_load_job(&load_job_id, &self.dataset, &self.bq_table, src_fmt, disp, Some(&fields), &payload)?;
            return encode_token(txn_label, epoch_id, rows, BqPreparedStrategy::DirectLoad { load_job_id: out.job_id, was_duplicate: out.was_duplicate });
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
        encode_token(txn_label, epoch_id, rows, BqPreparedStrategy::StagingMerge {
            staging_table: stg_table, merge_job_id: merge_job_id_for_label(txn_label), columns, pk_columns: self.pk_columns.clone(),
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
            BqPreparedStrategy::DirectLoad { was_duplicate, .. } => Ok(receipt(p.epoch_id, p.physical_rows, was_duplicate)),
            BqPreparedStrategy::StagingMerge { staging_table, merge_job_id, columns, pk_columns } => {
                let sql = build_merge_sql(&self.fq_table(&self.bq_table), &self.fq_table(&staging_table), &columns, &pk_columns);
                let out = self.client.run_query_job(&merge_job_id, &sql, &[])?;
                let _ = self.client.delete_table(&self.dataset, &staging_table);
                Ok(receipt(p.epoch_id, p.physical_rows, out.was_duplicate))
            }
            BqPreparedStrategy::StreamingInsert { overwrite_job_id } => {
                if let Some(jid) = overwrite_job_id {
                    self.client.run_query_job(&jid, &format!("TRUNCATE TABLE {}", self.fq_table(&self.bq_table)), &[])?;
                }
                let (_, chunks) = self.prepared_streaming.take().filter(|(eid, _)| *eid == p.epoch_id)
                    .ok_or_else(|| ConnectorError::Transport("BigQuery streaming chunks missing; replay epoch".into()))?;
                for chunk in &chunks { self.client.streaming_insert_all(&self.dataset, &self.bq_table, chunk)?; }
                Ok(receipt(p.epoch_id, p.physical_rows, false))
            }
        }
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_ops.clear(); self.has_keyed_mutation = false; self.prepared_streaming = None;
        let stg = token.and_then(|t| serde_json::from_slice::<BqPreparedPayload>(&t.0).ok())
            .and_then(|p| match p.strategy { BqPreparedStrategy::StagingMerge { staging_table, .. } => Some(staging_table), _ => None })
            .unwrap_or_else(|| staging_table_for_label(txn_label));
        let _ = self.client.delete_table(&self.dataset, &stg);
        Ok(())
    }
}

fn receipt(epoch_id: u64, rows: u64, skipped_duplicate: bool) -> SinkReceipt {
    SinkReceipt { sink_kind: "bigquery", epoch_or_version: epoch_id, physical_rows_written: rows, skipped_duplicate }
}
fn encode_token(txn_label: &str, epoch_id: u64, physical_rows: u64, strategy: BqPreparedStrategy) -> Result<PreparedToken, ConnectorError> {
    Ok(PreparedToken(serde_json::to_vec(&BqPreparedPayload { txn_label: txn_label.to_string(), epoch_id, physical_rows, strategy }).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
}
pub(crate) fn sanitize_bq_job_id(label: &str) -> String {
    let mut out: String = label.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect();
    if out.is_empty() { out.push_str("deltaring_job"); }
    out.truncate(1024);
    out
}
pub(crate) fn staging_table_for_label(txn_label: &str) -> String {
    let clean = sanitize_bq_job_id(txn_label).replace('-', "_");
    clean.strip_prefix("deltaring_").map_or_else(|| format!("_deltaring_stg_{clean}"), |r| format!("_deltaring_stg_{r}"))
}
pub(crate) fn merge_job_id_for_label(txn_label: &str) -> String {
    let clean = sanitize_bq_job_id(txn_label);
    clean.strip_prefix("deltaring_").map_or_else(|| format!("deltaring_m_{clean}"), |r| format!("deltaring_m_{r}"))
}
fn esc_ident(name: &str) -> String { name.replace('`', "\\`") }

fn build_merge_sql(target_fq: &str, staging_fq: &str, columns: &[String], pk_columns: &[String]) -> String {
    let on = pk_columns.iter().map(|pk| format!("T.`{0}` = S.`{0}`", esc_ident(pk))).collect::<Vec<_>>().join(" AND ");
    let non_pk: Vec<&String> = columns.iter().filter(|c| !pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(c))).collect();
    let upd = if non_pk.is_empty() { String::new() } else {
        format!(" WHEN MATCHED THEN UPDATE SET {}", non_pk.iter().map(|c| format!("T.`{0}` = S.`{0}`", esc_ident(c))).collect::<Vec<_>>().join(", "))
    };
    let ins_c = columns.iter().map(|c| format!("`{}`", esc_ident(c))).collect::<Vec<_>>().join(", ");
    let ins_v = columns.iter().map(|c| format!("S.`{}`", esc_ident(c))).collect::<Vec<_>>().join(", ");
    format!("MERGE INTO {target_fq} AS T USING {staging_fq} AS S ON {on} WHEN MATCHED AND S.`{BQ_STAGING_OP_COLUMN}` < 0 THEN DELETE{upd} WHEN NOT MATCHED AND S.`{BQ_STAGING_OP_COLUMN}` > 0 THEN INSERT ({ins_c}) VALUES ({ins_v})")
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
            match rk[r] { k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1, k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1, _ => 0 }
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
