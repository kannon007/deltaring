//! Snowflake `direct_sql` & `external_s3_stage` Zstd-Parquet `COPY INTO`/`MERGE` Sink (`snowflake::sink`).

#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{new_null_array, ArrayRef, Int8Array, RecordBatch, UInt32Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, PreparedToken,
    RowKind, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SnowflakeLoadMode,
    SnowflakeSinkConfig, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use parquet::arrow::{arrow_writer::ArrowWriterOptions, ArrowWriter};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use serde::{Deserialize, Serialize};

use crate::lakehouse::{S3SyncBackend, SyncObjectBackend};
use crate::snowflake::client::{deterministic_request_id, SnowflakeClient};
use crate::snowflake::sql::{
    build_inspect_columns_sql, format_arrow_sql_literal, parse_info_schema_columns, qualify_table,
    render_copy_into_parquet_sql, render_create_table_sql, render_delete_by_key_sql,
    render_direct_merge_sql, render_evolve_table_sql, render_insert_values_sql,
    render_stage_merge_sql, sanitize_stage_token,
};

const S3_UPLOAD_WORKERS: usize = 4;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StagedOpKind { Append, Upsert, Delete, Ordered }

struct StagedOp { batch: RecordBatch, kind: StagedOpKind, signs: Option<Vec<i8>> }

#[derive(Serialize, Deserialize)]
struct SfPreparedToken {
    txn_label: String, epoch_id: u64, overwrite_table: bool,
    stage_prefix: Option<String>, uploaded_keys: Vec<String>, total_rows: u64,
}

struct PreparedEpoch {
    epoch_id: u64, stmts: Vec<String>, stage_prefix: Option<String>, uploaded_keys: Vec<String>, total_rows: u64,
}

/// Pure Safe-Rust Snowflake transactional sink supporting `direct_sql` and `external_s3_stage`.
pub struct SnowflakeSink {
    client: SnowflakeClient, table_id: TableId, database: String, schema: String, sf_table: String,
    pk_columns: Vec<String>, load_mode: SnowflakeLoadMode, external_stage: Option<String>,
    s3: Option<Arc<S3SyncBackend>>, max_sql_rows: usize, target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>, staged_ops: Vec<StagedOp>, prepared: Option<PreparedEpoch>,
}

impl SnowflakeSink {
    pub fn from_config(
        cfg: &SnowflakeSinkConfig, target_table: &TableId, pk_columns: &[String], _pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = SnowflakeClient::from_sink_config(cfg)?;
        let sf_table = cfg.table_name.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target_table.name.clone());
        let s3 = match (&cfg.load_mode, &cfg.s3) {
            (SnowflakeLoadMode::ExternalS3Stage, Some(spec)) => Some(Arc::new(S3SyncBackend::from_endpoint_spec(spec)?)),
            _ => None,
        };
        Ok(Self {
            client, table_id: target_table.clone(), database: cfg.database.trim().to_string(),
            schema: cfg.schema.trim().to_string(), sf_table, pk_columns: pk_columns.to_vec(),
            load_mode: cfg.load_mode, external_stage: cfg.external_stage.clone(), s3,
            max_sql_rows: cfg.max_sql_rows_per_stmt.max(1), target_schema: None,
            active_epoch: None, staged_ops: Vec::new(), prepared: None,
        })
    }

    pub fn client(&self) -> &SnowflakeClient { &self.client }
    pub fn sf_table_name(&self) -> &str { &self.sf_table }

    fn sink_caps(&self) -> SinkCapabilities {
        let has_pk = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay, accepts_ordered_op_stream: false,
            supports_upsert: has_pk, supports_delete_by_key: has_pk, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: false,
        }
    }

    fn resolve_merge_schema(&self, staged: &[StagedOp]) -> Option<SchemaRef> {
        self.target_schema.clone().or_else(|| {
            staged.iter().find(|s| s.kind != StagedOpKind::Delete).or_else(|| staged.first()).map(|s| s.batch.schema())
        })
    }

    fn prepare_direct_sql(&self, epoch_id: u64, mode: &WriteMode, staged: Vec<StagedOp>) -> Result<PreparedEpoch, ConnectorError> {
        let mut stmts = Vec::new();
        if *mode == WriteMode::OverwriteTable { stmts.push(format!("TRUNCATE TABLE {}", qualify_table(&self.database, &self.schema, &self.sf_table))); }
        let (needs_merge, total_rows) = (*mode == WriteMode::Upsert || staged.iter().any(|s| s.kind != StagedOpKind::Append), count_staged_rows(&staged));
        let done = |stmts, total_rows| Ok(PreparedEpoch { epoch_id, stmts, stage_prefix: None, uploaded_keys: Vec::new(), total_rows });
        if total_rows == 0 { return done(stmts, 0); }
        if !needs_merge {
            for op in staged {
                let fields: Vec<Arc<Field>> = op.batch.schema().fields().iter().cloned().collect();
                let rows: Vec<Vec<String>> = (0..op.batch.num_rows())
                    .map(|r| (0..fields.len()).map(|c| format_arrow_sql_literal(op.batch.column(c).as_ref(), r, &fields[c], false)).collect())
                    .collect::<Result<_, _>>()?;
                for chunk in rows.chunks(self.max_sql_rows) { stmts.push(render_insert_values_sql(&self.database, &self.schema, &self.sf_table, &fields, chunk)); }
            }
            return done(stmts, total_rows);
        }
        if self.pk_columns.is_empty() { return Err(ConnectorError::InvalidInput("Snowflake upsert/delete requires non-empty pk_columns".into())); }
        if staged.iter().all(|s| s.kind == StagedOpKind::Delete) {
            let mut pk_rows = Vec::new();
            for op in staged {
                let (sc, pk_idx) = (op.batch.schema(), resolve_pk_indices(&op.batch.schema(), &self.pk_columns)?);
                for r in 0..op.batch.num_rows() {
                    pk_rows.push(pk_idx.iter().map(|&ci| format_arrow_sql_literal(op.batch.column(ci).as_ref(), r, sc.field(ci), false)).collect::<Result<Vec<_>, _>>()?);
                }
            }
            for chunk in pk_rows.chunks(self.max_sql_rows) { stmts.push(render_delete_by_key_sql(&self.database, &self.schema, &self.sf_table, &self.pk_columns, chunk)); }
            return done(stmts, total_rows);
        }
        let merge_sc = self.resolve_merge_schema(&staged).ok_or_else(|| ConnectorError::InvalidInput("Snowflake MERGE missing target schema".into()))?;
        let (fields, pk_pos): (Vec<Arc<Field>>, Vec<usize>) = (merge_sc.fields().iter().cloned().collect(), resolve_pk_indices(&merge_sc, &self.pk_columns)?);
        let mut dedup: Vec<(Vec<String>, i8)> = Vec::new();
        let mut slot_map: HashMap<String, usize> = HashMap::new();
        for op in staged {
            let col_map: Vec<Option<usize>> = fields.iter().map(|f| find_col_ci(&op.batch.schema(), f.name())).collect();
            for r in 0..op.batch.num_rows() {
                let dr_op = match op.kind {
                    StagedOpKind::Delete => 1i8,
                    StagedOpKind::Ordered => match op.signs.as_ref().map_or(1, |v| v[r]) { s if s < 0 => 1, 0 => continue, _ => 0 },
                    _ => 0i8,
                };
                let lits: Vec<String> = col_map.iter().enumerate().map(|(fi, &bi)| match bi {
                    Some(ci) => format_arrow_sql_literal(op.batch.column(ci).as_ref(), r, &fields[fi], false),
                    None => Ok("NULL".into()),
                }).collect::<Result<_, _>>()?;
                let pk_key = pk_pos.iter().map(|&i| lits[i].as_str()).collect::<Vec<_>>().join("\x1f");
                if let Some(&slot) = slot_map.get(&pk_key) { dedup[slot] = (lits, dr_op); }
                else { slot_map.insert(pk_key, dedup.len()); dedup.push((lits, dr_op)); }
            }
        }
        for chunk in dedup.chunks(self.max_sql_rows) { stmts.push(render_direct_merge_sql(&self.database, &self.schema, &self.sf_table, &fields, &self.pk_columns, chunk)); }
        done(stmts, total_rows)
    }

    fn prepare_s3_stage(&self, txn_label: &str, epoch_id: u64, mode: &WriteMode, staged: Vec<StagedOp>) -> Result<PreparedEpoch, ConnectorError> {
        let s3 = self.s3.as_ref().ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing S3 backend".into()))?;
        let (ext_stage, overwrite) = (self.external_stage.as_deref().unwrap_or(""), *mode == WriteMode::OverwriteTable);
        let needs_merge = *mode == WriteMode::Upsert || staged.iter().any(|s| s.kind != StagedOpKind::Append);
        if needs_merge && self.pk_columns.is_empty() { return Err(ConnectorError::InvalidInput("Snowflake external_s3_stage upsert/delete requires pk_columns".into())); }
        let (stage_prefix, total_rows) = (format!("_deltaring_stage/{}", sanitize_stage_token(txn_label)), count_staged_rows(&staged));
        let merge_schema = needs_merge.then(|| self.resolve_merge_schema(&staged)).flatten();
        let mut payloads = Vec::with_capacity(staged.len());
        for (idx, op) in staged.into_iter().enumerate() {
            let batch = if needs_merge {
                attach_dr_op_column(op, merge_schema.as_ref().ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing schema".into()))?)?
            } else { op.batch };
            if batch.num_rows() > 0 { payloads.push((format!("{stage_prefix}/part_{idx:04}.parquet"), encode_parquet_zstd(&batch)?)); }
        }
        let uploaded_keys = upload_parquet_parallel(s3, &payloads)?;
        let mut stmts = Vec::new();
        if overwrite { stmts.push(format!("TRUNCATE TABLE {}", qualify_table(&self.database, &self.schema, &self.sf_table))); }
        if !uploaded_keys.is_empty() && !needs_merge {
            stmts.push(render_copy_into_parquet_sql(&self.database, &self.schema, &self.sf_table, ext_stage, &stage_prefix));
        } else if !uploaded_keys.is_empty() {
            let (msc, stg_table) = (merge_schema.as_ref().expect("merge schema validated"), format!("_DELTARING_STG_{}", sanitize_stage_token(txn_label)));
            let data_fields: Vec<Arc<Field>> = msc.fields().iter().cloned().collect();
            let mut stg_fields = data_fields.clone();
            stg_fields.push(Arc::new(Field::new("_dr_op", DataType::Int8, false)));
            stmts.push(render_create_table_sql(&self.database, &self.schema, &stg_table, &Schema::new(stg_fields), &[], true));
            stmts.push(render_copy_into_parquet_sql(&self.database, &self.schema, &stg_table, ext_stage, &stage_prefix));
            stmts.push(render_stage_merge_sql(&self.database, &self.schema, &self.sf_table, &stg_table, &data_fields, &self.pk_columns));
            stmts.push(format!("DROP TABLE IF EXISTS {}", qualify_table(&self.database, &self.schema, &stg_table)));
        }
        Ok(PreparedEpoch { epoch_id, stmts, stage_prefix: Some(stage_prefix), uploaded_keys, total_rows })
    }
}

fn count_staged_rows(staged: &[StagedOp]) -> u64 {
    staged.iter().map(|s| s.signs.as_ref().map_or(s.batch.num_rows(), |v| v.iter().filter(|&&x| x != 0).count()) as u64).sum()
}

fn find_col_ci(schema: &Schema, name: &str) -> Option<usize> {
    schema.index_of(name).ok().or_else(|| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(name)))
}

fn resolve_pk_indices(schema: &Schema, pks: &[String]) -> Result<Vec<usize>, ConnectorError> {
    pks.iter().map(|k| find_col_ci(schema, k).ok_or_else(|| ConnectorError::InvalidInput(format!("Snowflake PK '{k}' missing")))).collect()
}

fn extract_ordered_signs(cb: &ChangelogBatch) -> Result<Option<(RecordBatch, Vec<i8>, u64)>, ConnectorError> {
    let (src, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 { return Ok(None); }
    let op_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let signs: Vec<i8> = (0..nrows).map(|r| {
        if !cb.batch.is_row_valid(r) { 0 }
        else if let Some(ref zw) = cb.batch.z_weights { zw[r].signum() as i8 }
        else if let Some(ref rk) = cb.row_kinds {
            if rk[r] == RowKind::Insert as u8 || rk[r] == RowKind::UpdateAfter as u8 { 1 }
            else if rk[r] == RowKind::UpdateBefore as u8 || rk[r] == RowKind::Delete as u8 { -1 } else { 0 }
        } else if let Some(arr) = op_arr { if arr.value(r) == 1 { -1 } else { 1 } } else { 1 }
    }).collect();
    let cnt = signs.iter().filter(|&&s| s != 0).count() as u64;
    if cnt == 0 { return Ok(None); }
    let base = match op_idx {
        Some(di) => src.project(&(0..src.num_columns()).filter(|&i| i != di).collect::<Vec<_>>())?,
        None => src.clone(),
    };
    Ok(Some((base, signs, cnt)))
}

fn attach_dr_op_column(op: StagedOp, target_schema: &SchemaRef) -> Result<RecordBatch, ConnectorError> {
    let n = op.batch.num_rows();
    let (batch, ops) = match op.kind {
        StagedOpKind::Delete => (op.batch, vec![1i8; n]),
        StagedOpKind::Ordered => {
            let signs = op.signs.unwrap_or_default();
            let keep: Vec<u32> = signs.iter().enumerate().filter(|&(_, &s)| s != 0).map(|(i, _)| i as u32).collect();
            let ops: Vec<i8> = keep.iter().map(|&i| if signs[i as usize] < 0 { 1 } else { 0 }).collect();
            (take_record_batch(&op.batch, &UInt32Array::from(keep))?, ops)
        }
        _ => (op.batch, vec![0i8; n]),
    };
    let (nrows, bsc) = (batch.num_rows(), batch.schema());
    let (mut fields, mut cols): (Vec<Arc<Field>>, Vec<ArrayRef>) = (Vec::with_capacity(target_schema.fields().len() + 1), Vec::with_capacity(target_schema.fields().len() + 1));
    for tf in target_schema.fields() {
        let (dt, col) = match find_col_ci(&bsc, tf.name()) {
            Some(ci) => { let c = batch.column(ci); (c.data_type().clone(), Arc::clone(c)) }
            None => (tf.data_type().clone(), new_null_array(tf.data_type(), nrows)),
        };
        fields.push(Arc::new(Field::new(tf.name(), dt, true).with_metadata(tf.metadata().clone())));
        cols.push(col);
    }
    fields.push(Arc::new(Field::new("_dr_op", DataType::Int8, false)));
    cols.push(Arc::new(Int8Array::from(ops)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn encode_parquet_zstd(batch: &RecordBatch) -> Result<Vec<u8>, ConnectorError> {
    let props = WriterProperties::builder().set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(ZstdLevel::default())).set_created_by("DeltaRing-v0.4-SnowflakeStage".into()).build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new_with_options(&mut buf, batch.schema(), ArrowWriterOptions::new().with_properties(props).with_skip_arrow_metadata(true))
        .map_err(|e| ConnectorError::Protocol(format!("Snowflake Parquet init: {e}")))?;
    w.write(batch).and_then(|()| w.close()).map_err(|e| ConnectorError::Protocol(format!("Snowflake Parquet write: {e}")))?;
    Ok(buf)
}

fn upload_parquet_parallel(s3: &Arc<S3SyncBackend>, payloads: &[(String, Vec<u8>)]) -> Result<Vec<String>, ConnectorError> {
    if payloads.is_empty() { return Ok(Vec::new()); }
    let (uploaded, next, workers) = (Mutex::new(Vec::with_capacity(payloads.len())), AtomicUsize::new(0), payloads.len().min(S3_UPLOAD_WORKERS));
    let res: Result<(), ConnectorError> = std::thread::scope(|scope| {
        let hs: Vec<_> = (0..workers).map(|_| scope.spawn(|| -> Result<(), ConnectorError> {
            while let Some((key, bytes)) = payloads.get(next.fetch_add(1, Ordering::Relaxed)) {
                s3.put(key, bytes)?;
                uploaded.lock().unwrap_or_else(|e| e.into_inner()).push(key.clone());
            }
            Ok(())
        })).collect();
        for h in hs { h.join().map_err(|_| ConnectorError::Transport("Snowflake S3 upload panicked".into()))??; }
        Ok(())
    });
    let mut keys = uploaded.into_inner().unwrap_or_else(|e| e.into_inner());
    if let Err(e) = res { for k in &keys { let _ = s3.delete(k); } return Err(e); }
    keys.sort();
    Ok(keys)
}

impl SinkSchemaAdmin for SnowflakeSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let res = self.client.execute_sql(&build_inspect_columns_sql(&self.database, &self.schema, &self.sf_table), None)?;
        let Some(sc) = parse_info_schema_columns(&res.data) else { return Ok(None); };
        if table == &self.table_id { self.target_schema = Some(Arc::clone(&sc)); }
        Ok(Some(TableSpec::new(table.clone(), sc, self.pk_columns.clone())))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id { return Err(ConnectorError::InvalidInput("SnowflakeSink table mismatch".into())); }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.client.execute_sql(&render_create_table_sql(&self.database, &self.schema, &self.sf_table, schema, pk_columns, false), None)?;
                if self.pk_columns.is_empty() && !pk_columns.is_empty() { self.pk_columns = pk_columns.clone(); }
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                for sql in render_evolve_table_sql(&self.database, &self.schema, &self.sf_table, actions) { self.client.execute_sql(&sql, None)?; }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for SnowflakeSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear(); self.prepared = None; Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() { return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into())); }
        let mut push = |b: &RecordBatch, kind: StagedOpKind| -> u64 {
            let n = b.num_rows() as u64;
            if n > 0 { self.staged_ops.push(StagedOp { batch: b.clone(), kind, signs: None }); }
            n
        };
        match op {
            SinkWriteOp::Append(b) => Ok(push(b, StagedOpKind::Append)),
            SinkWriteOp::Upsert { batch, .. } => Ok(push(batch, StagedOpKind::Upsert)),
            SinkWriteOp::DeleteByKey(b) => Ok(push(b, StagedOpKind::Delete)),
            SinkWriteOp::OrderedChangelog(cb) => Ok(match extract_ordered_signs(cb)? {
                Some((base, signs, cnt)) => { self.staged_ops.push(StagedOp { batch: base, kind: StagedOpKind::Ordered, signs: Some(signs) }); cnt }
                None => 0,
            }),
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for SnowflakeSink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let plan = match self.load_mode {
            SnowflakeLoadMode::DirectSql => self.prepare_direct_sql(epoch_id, &mode, staged)?,
            SnowflakeLoadMode::ExternalS3Stage => self.prepare_s3_stage(txn_label, epoch_id, &mode, staged)?,
        };
        let payload = SfPreparedToken {
            txn_label: txn_label.to_string(), epoch_id, overwrite_table: mode == WriteMode::OverwriteTable,
            stage_prefix: plan.stage_prefix.clone(), uploaded_keys: plan.uploaded_keys.clone(), total_rows: plan.total_rows,
        };
        self.prepared = Some(plan);
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: SfPreparedToken = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(format!("corrupt Snowflake PreparedToken: {e}")))?;
        self.active_epoch = None;
        if p.total_rows == 0 && !p.overwrite_table {
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "snowflake", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let plan = self.prepared.take().filter(|pl| pl.epoch_id == p.epoch_id)
            .ok_or_else(|| ConnectorError::Transport("Snowflake prepared epoch state missing; replay epoch".into()))?;
        for (idx, sql) in plan.stmts.iter().enumerate() {
            self.client.execute_sql(sql, Some(&deterministic_request_id(&p.txn_label, idx as u64)))?;
        }
        if let Some(ref s3) = self.s3 { for k in &plan.uploaded_keys { let _ = s3.delete(k); } }
        Ok(SinkReceipt { sink_kind: "snowflake", epoch_or_version: p.epoch_id, physical_rows_written: plan.total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_ops.clear();
        let (mut keys, mut prefixes) = (BTreeSet::new(), vec![format!("_deltaring_stage/{}", sanitize_stage_token(txn_label))]);
        if let Some(pl) = self.prepared.take() { prefixes.extend(pl.stage_prefix); keys.extend(pl.uploaded_keys); }
        if let Some(p) = token.and_then(|t| serde_json::from_slice::<SfPreparedToken>(&t.0).ok()) {
            prefixes.extend(p.stage_prefix); keys.extend(p.uploaded_keys);
        }
        if let Some(ref s3) = self.s3 {
            for pfx in &prefixes { if let Ok(items) = s3.list_prefix(pfx) { keys.extend(items.into_iter().map(|m| m.key)); } }
            for k in keys { s3.delete(&k)?; }
        }
        Ok(())
    }
}
