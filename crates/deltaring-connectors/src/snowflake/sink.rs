//! Snowflake `direct_sql` & `external_s3_stage` Zstd-Parquet `COPY INTO`/`MERGE` Sink (`snowflake::sink`).

#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SnowflakeLoadMode, SnowflakeSinkConfig, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::lakehouse::{S3SyncBackend, SyncObjectBackend};
use crate::snowflake::client::{deterministic_request_id, SnowflakeClient};
use crate::snowflake::sql::{
    build_inspect_columns_sql, format_arrow_sql_literal, parse_info_schema_columns,
    parse_info_schema_table_names, qualify_table, render_create_table_sql, render_delete_by_key_sql,
    render_direct_merge_sql, render_evolve_table_sql, render_insert_values_sql,
    render_stage_merge_sql, sanitize_stage_token, try_render_copy_into_parquet_sql,
};
use crate::snowflake::stage_upload::{
    attach_dr_op_seq_column, build_staging_fields, count_staged_rows, encode_parquet_zstd,
    extract_ordered_signs, find_col_ci, resolve_canonical_evolutions, resolve_pk_indices,
    staging_table_name, upload_parquet_parallel, validate_full_column_mask, StagedOp, StagedOpKind,
};

#[derive(Serialize, Deserialize)]
struct SfPreparedToken {
    txn_label: String,
    epoch_id: u64,
    overwrite_table: bool,
    #[serde(default)]
    stage_table: Option<String>,
    stage_prefix: Option<String>,
    uploaded_keys: Vec<String>,
    total_rows: u64,
}

struct PreparedEpoch {
    txn_label: String,
    epoch_id: u64,
    stmts: Vec<String>,
    next_stmt_idx: usize,
    stage_table: Option<String>,
    stage_prefix: Option<String>,
    uploaded_keys: Vec<String>,
    total_rows: u64,
}

/// Pure Safe-Rust Snowflake transactional sink supporting `direct_sql` and `external_s3_stage`.
pub struct SnowflakeSink {
    client: SnowflakeClient,
    table_id: TableId,
    database: String,
    schema: String,
    sf_table: String,
    pk_columns: Vec<String>,
    load_mode: SnowflakeLoadMode,
    external_stage: Option<String>,
    s3: Option<Arc<S3SyncBackend>>,
    max_sql_rows: usize,
    target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>,
    staged_ops: Vec<StagedOp>,
    prepared: Option<PreparedEpoch>,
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

    fn canonical_col_name(&self, name: &str) -> String {
        self.target_schema
            .as_ref()
            .and_then(|ts| find_col_ci(ts, name).map(|i| ts.field(i).name().clone()))
            .unwrap_or_else(|| name.to_string())
    }

    fn canonical_fields_for_batch(&self, batch_schema: &Schema) -> Vec<Arc<Field>> {
        batch_schema.fields().iter().map(|f| {
            let cname = self.canonical_col_name(f.name());
            if cname == *f.name() { Arc::clone(f) }
            else { Arc::new(Field::new(cname, f.data_type().clone(), f.is_nullable()).with_metadata(f.metadata().clone())) }
        }).collect()
    }

    fn prepare_direct_sql(&self, txn_label: &str, epoch_id: u64, mode: &WriteMode, staged: Vec<StagedOp>) -> Result<PreparedEpoch, ConnectorError> {
        let mut stmts = Vec::new();
        if *mode == WriteMode::OverwriteTable {
            stmts.push(format!("TRUNCATE TABLE {}", qualify_table(&self.database, &self.schema, &self.sf_table)));
        }
        let needs_merge = *mode == WriteMode::Upsert || staged.iter().any(|s| s.kind != StagedOpKind::Append);
        let total_rows = count_staged_rows(&staged);
        let done = |stmts, total_rows| Ok(PreparedEpoch {
            txn_label: txn_label.to_string(), epoch_id, stmts, next_stmt_idx: 0,
            stage_table: None, stage_prefix: None, uploaded_keys: Vec::new(), total_rows,
        });
        if total_rows == 0 { return done(stmts, 0); }
        if !needs_merge {
            for op in staged {
                let fields = self.canonical_fields_for_batch(&op.batch.schema());
                let rows: Vec<Vec<String>> = (0..op.batch.num_rows())
                    .map(|r| (0..fields.len()).map(|c| format_arrow_sql_literal(op.batch.column(c).as_ref(), r, &fields[c], false)).collect())
                    .collect::<Result<_, _>>()?;
                for chunk in rows.chunks(self.max_sql_rows) {
                    stmts.push(render_insert_values_sql(&self.database, &self.schema, &self.sf_table, &fields, chunk));
                }
            }
            return done(stmts, total_rows);
        }
        if self.pk_columns.is_empty() { return Err(ConnectorError::InvalidInput("Snowflake upsert/delete requires non-empty pk_columns".into())); }
        if staged.iter().all(|s| s.kind == StagedOpKind::Delete) {
            let mut pk_rows = Vec::new();
            let mut canonical_pks: Option<Vec<String>> = self.target_schema.as_ref()
                .and_then(|ts| resolve_pk_indices(ts, &self.pk_columns).ok().map(|pos| pos.into_iter().map(|i| ts.field(i).name().clone()).collect()));
            for op in staged {
                let sc = op.batch.schema();
                let pk_idx = resolve_pk_indices(&sc, &self.pk_columns)?;
                if canonical_pks.is_none() {
                    canonical_pks = Some(pk_idx.iter().map(|&i| sc.field(i).name().clone()).collect());
                }
                for r in 0..op.batch.num_rows() {
                    pk_rows.push(pk_idx.iter().map(|&ci| format_arrow_sql_literal(op.batch.column(ci).as_ref(), r, sc.field(ci), false)).collect::<Result<Vec<_>, _>>()?);
                }
            }
            let pks = canonical_pks.unwrap_or_else(|| self.pk_columns.clone());
            for chunk in pk_rows.chunks(self.max_sql_rows) {
                stmts.push(render_delete_by_key_sql(&self.database, &self.schema, &self.sf_table, &pks, chunk));
            }
            return done(stmts, total_rows);
        }
        let merge_sc = self.resolve_merge_schema(&staged).ok_or_else(|| ConnectorError::InvalidInput("Snowflake MERGE missing target schema".into()))?;
        let fields: Vec<Arc<Field>> = merge_sc.fields().iter().cloned().collect();
        let pk_pos = resolve_pk_indices(&merge_sc, &self.pk_columns)?;
        let canonical_pks: Vec<String> = pk_pos.iter().map(|&i| fields[i].name().clone()).collect();
        let mut dedup: Vec<(Vec<String>, i8)> = Vec::new();
        let mut slot_map: HashMap<Vec<String>, usize> = HashMap::new();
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
                let pk_key: Vec<String> = pk_pos.iter().map(|&i| lits[i].clone()).collect();
                if let Some(&slot) = slot_map.get(&pk_key) { dedup[slot] = (lits, dr_op); }
                else { slot_map.insert(pk_key, dedup.len()); dedup.push((lits, dr_op)); }
            }
        }
        for chunk in dedup.chunks(self.max_sql_rows) {
            stmts.push(render_direct_merge_sql(&self.database, &self.schema, &self.sf_table, &fields, &canonical_pks, chunk));
        }
        done(stmts, total_rows)
    }

    fn prepare_s3_stage(&self, txn_label: &str, epoch_id: u64, mode: &WriteMode, staged: Vec<StagedOp>) -> Result<PreparedEpoch, ConnectorError> {
        let s3 = self.s3.as_ref().ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing S3 backend".into()))?;
        let (ext_stage, overwrite) = (self.external_stage.as_deref().unwrap_or(""), *mode == WriteMode::OverwriteTable);
        let needs_merge = *mode == WriteMode::Upsert || staged.iter().any(|s| s.kind != StagedOpKind::Append);
        if needs_merge && self.pk_columns.is_empty() {
            return Err(ConnectorError::InvalidInput("Snowflake external_s3_stage upsert/delete requires pk_columns".into()));
        }
        let stage_prefix = format!("_deltaring_stage/{}", sanitize_stage_token(txn_label));
        let total_rows = count_staged_rows(&staged);
        let merge_schema = needs_merge.then(|| self.resolve_merge_schema(&staged)).flatten();
        let (mut payloads, mut seq_counter) = (Vec::with_capacity(staged.len()), 0i64);
        for (idx, op) in staged.into_iter().enumerate() {
            let batch = if needs_merge {
                let msc = merge_schema.as_ref().ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing schema".into()))?;
                attach_dr_op_seq_column(op, msc, &mut seq_counter)?
            } else { op.batch };
            if batch.num_rows() > 0 { payloads.push((format!("{stage_prefix}/part_{idx:04}.parquet"), encode_parquet_zstd(&batch)?)); }
        }
        let uploaded_keys = upload_parquet_parallel(s3, &stage_prefix, &payloads)?;
        let (mut stmts, mut stage_table) = (Vec::new(), None);
        if overwrite { stmts.push(format!("TRUNCATE TABLE {}", qualify_table(&self.database, &self.schema, &self.sf_table))); }
        if !uploaded_keys.is_empty() && !needs_merge {
            stmts.push(try_render_copy_into_parquet_sql(&self.database, &self.schema, &self.sf_table, ext_stage, &stage_prefix)?);
        } else if !uploaded_keys.is_empty() {
            let msc = merge_schema.as_ref().expect("merge schema validated");
            let stg_table = staging_table_name(txn_label);
            let data_fields: Vec<Arc<Field>> = msc.fields().iter().cloned().collect();
            let pk_pos = resolve_pk_indices(msc, &self.pk_columns)?;
            let canonical_pks: Vec<String> = pk_pos.iter().map(|&i| data_fields[i].name().clone()).collect();
            let stg_fields = build_staging_fields(&data_fields, &pk_pos);
            stmts.push(render_create_table_sql(&self.database, &self.schema, &stg_table, &Schema::new(stg_fields), &[], true));
            stmts.push(try_render_copy_into_parquet_sql(&self.database, &self.schema, &stg_table, ext_stage, &stage_prefix)?);
            stmts.push(render_stage_merge_sql(&self.database, &self.schema, &self.sf_table, &stg_table, &data_fields, &canonical_pks));
            stmts.push(format!("DROP TABLE IF EXISTS {}", qualify_table(&self.database, &self.schema, &stg_table)));
            stage_table = Some(stg_table);
        }
        Ok(PreparedEpoch {
            txn_label: txn_label.to_string(), epoch_id, stmts, next_stmt_idx: 0,
            stage_table, stage_prefix: Some(stage_prefix), uploaded_keys, total_rows,
        })
    }
}

impl SinkSchemaAdmin for SnowflakeSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let res = self.client.execute_sql(&build_inspect_columns_sql(&self.database, &self.schema, &self.sf_table), None)?;
        let Some(sc) = parse_info_schema_columns(&res.data) else { return Ok(None); };
        if let Some((canon_sch, canon_tbl)) = parse_info_schema_table_names(&res.data) {
            self.schema = canon_sch;
            self.sf_table = canon_tbl;
        }
        if table == &self.table_id {
            self.target_schema = Some(Arc::clone(&sc));
            for pk in &mut self.pk_columns {
                if let Some(i) = find_col_ci(&sc, pk) { *pk = sc.field(i).name().clone(); }
            }
        }
        Ok(Some(TableSpec::new(table.clone(), sc, self.pk_columns.clone())))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id { return Err(ConnectorError::InvalidInput("SnowflakeSink table mismatch".into())); }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let pks: Vec<String> = pk_columns.iter()
                    .map(|k| find_col_ci(schema, k).map_or_else(|| k.clone(), |i| schema.field(i).name().clone()))
                    .collect();
                self.client.execute_sql(&render_create_table_sql(&self.database, &self.schema, &self.sf_table, schema, &pks, false), None)?;
                if self.pk_columns.is_empty() && !pks.is_empty() { self.pk_columns = pks; }
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let resolved = resolve_canonical_evolutions(self.target_schema.as_ref(), actions);
                for sql in render_evolve_table_sql(&self.database, &self.schema, &self.sf_table, &resolved) {
                    self.client.execute_sql(&sql, None)?;
                }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), &resolved));
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for SnowflakeSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected("SnowflakeSink does not support WriteMode::OverwritePartition".into()));
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.prepared = None;
        Ok(())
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
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                validate_full_column_mask(changed_cols_mask, batch.num_columns(), "SnowflakeSink")?;
                Ok(push(batch, StagedOpKind::Upsert))
            }
            SinkWriteOp::DeleteByKey(b) => Ok(push(b, StagedOpKind::Delete)),
            SinkWriteOp::OrderedChangelog(cb) => {
                validate_full_column_mask(cb.changed_cols_mask.as_deref(), cb.batch.payload.num_columns(), "SnowflakeSink")?;
                Ok(match extract_ordered_signs(cb)? {
                    Some((base, signs, cnt)) => { self.staged_ops.push(StagedOp { batch: base, kind: StagedOpKind::Ordered, signs: Some(signs) }); cnt }
                    None => 0,
                })
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for SnowflakeSink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let staged = std::mem::take(&mut self.staged_ops);
        let plan = match self.load_mode {
            SnowflakeLoadMode::DirectSql => self.prepare_direct_sql(txn_label, epoch_id, &mode, staged)?,
            SnowflakeLoadMode::ExternalS3Stage => self.prepare_s3_stage(txn_label, epoch_id, &mode, staged)?,
        };
        let payload = SfPreparedToken {
            txn_label: txn_label.to_string(), epoch_id, overwrite_table: mode == WriteMode::OverwriteTable,
            stage_table: plan.stage_table.clone(), stage_prefix: plan.stage_prefix.clone(),
            uploaded_keys: plan.uploaded_keys.clone(), total_rows: plan.total_rows,
        };
        self.prepared = Some(plan);
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: SfPreparedToken = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt Snowflake PreparedToken: {e}")))?;
        self.active_epoch = None;
        if p.total_rows == 0 && !p.overwrite_table {
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "snowflake", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let plan = self.prepared.as_mut()
            .filter(|pl| pl.epoch_id == p.epoch_id && pl.txn_label == p.txn_label)
            .ok_or_else(|| ConnectorError::Transport("Snowflake prepared epoch state missing; replay epoch".into()))?;
        while plan.next_stmt_idx < plan.stmts.len() {
            let idx = plan.next_stmt_idx;
            let rid = deterministic_request_id(&p.txn_label, idx as u64);
            // Always send `&retry=true` with deterministic `requestId` so crash-recovery replays
            // deduplicate already-committed statements against Snowflake statement history.
            self.client.execute_sql_retryable(&plan.stmts[idx], Some(&rid), true)?;
            plan.next_stmt_idx += 1;
        }
        let finished = self.prepared.take().expect("prepared verified");
        if let Some(ref s3) = self.s3 {
            for k in &finished.uploaded_keys { let _ = s3.delete(k); }
        }
        Ok(SinkReceipt { sink_kind: "snowflake", epoch_or_version: p.epoch_id, physical_rows_written: finished.total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_ops.clear();
        let (mut keys, mut prefixes, mut stg_tables) = (
            BTreeSet::new(), vec![format!("_deltaring_stage/{}", sanitize_stage_token(txn_label))], BTreeSet::new(),
        );
        if self.load_mode == SnowflakeLoadMode::ExternalS3Stage { stg_tables.insert(staging_table_name(txn_label)); }
        if let Some(pl) = self.prepared.take() {
            prefixes.extend(pl.stage_prefix); keys.extend(pl.uploaded_keys); stg_tables.extend(pl.stage_table);
        }
        if let Some(p) = token.and_then(|t| serde_json::from_slice::<SfPreparedToken>(&t.0).ok()) {
            prefixes.extend(p.stage_prefix); keys.extend(p.uploaded_keys); stg_tables.extend(p.stage_table);
        }
        for stg in stg_tables {
            let _ = self.client.execute_sql(&format!("DROP TABLE IF EXISTS {}", qualify_table(&self.database, &self.schema, &stg)), None);
        }
        if let Some(ref s3) = self.s3 {
            for pfx in &prefixes {
                let trimmed = pfx.trim_matches('/');
                if trimmed.is_empty() { continue; }
                let scoped_pfx = format!("{trimmed}/");
                if let Ok(items) = s3.list_prefix(trimmed) {
                    keys.extend(items.into_iter().map(|m| m.key).filter(|k| k.starts_with(&scoped_pfx)));
                }
            }
            for k in keys { s3.delete(&k)?; }
        }
        Ok(())
    }
}
