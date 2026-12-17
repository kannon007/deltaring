//! Pure Safe Rust PostgreSQL Transactional Table Sink (`PgTransactionalSink`).
//! Supports `SingleTxnLedger`, `Prepared2Pc` (`PREPARE/COMMIT PREPARED`), and `COPY BINARY` staging.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use deltaring_connector::{
    apply_evolutions_to_schema, deterministic_txn_label, plan_sink_table_schema, CommitGuarantee,
    ConnectorError, DropColumnPolicy, LakehouseTableSink, PreparedToken, SinkCapabilities,
    SinkCommitReceipt, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::pg_wal::sink_copy::{plan_pg_copy_op, PgCopyExecutionPlan, PgStageContext};
pub use crate::pg_wal::sink_exec::{PgCommitMode, PgSqlExecutor};
use crate::pg_wal::sink_exec::cleanup_pg_orphan_staging_tables;
use crate::pg_wal::sink_sql::{
    normalize_created_pg_schema, quote_pg_ident, render_pg_alter_table_sql,
    render_pg_create_table_sql, render_pg_delete_by_key_chunks, render_pg_insert_or_upsert_chunks,
    validate_txn_label,
};
use crate::pg_wal::wire::PgWalError;

const LEDGER_TABLE: &str = "_deltaring_sink_commits";
const DEFAULT_DML_CHUNK_ROWS: usize = 500;
const DEFAULT_COPY_BINARY_THRESHOLD_ROWS: usize = 64;
static SINKS_CREATED: AtomicU64 = AtomicU64::new(1);

#[derive(Serialize, Deserialize)]
struct PgPreparedPayload {
    label: String, epoch_id: u64, rows_written: u64, already_committed: bool, prepared_2pc: bool,
}

fn pg_err(e: PgWalError) -> ConnectorError { ConnectorError::Transport(e.to_string()) }

pub struct PgTransactionalSink<E: PgSqlExecutor> {
    exec: E, sink_nonce: u64, pipeline_id: u32, table_ord: u32, table_id: TableId,
    pk_columns: Vec<String>, commit_mode: PgCommitMode, drop_policy: DropColumnPolicy,
    chunk_rows: usize, copy_binary_threshold: usize, target_schema: Option<SchemaRef>,
    ledger_ensured: bool, in_tx: bool, skip_duplicate_epoch: bool,
    epoch_rows: u64, stage_seq: u64, active_txn_label: String, last_delivered_label: Option<String>,
}

impl<E: PgSqlExecutor> PgTransactionalSink<E> {
    pub fn new(exec: E, table_id: TableId, pk_columns: Vec<String>) -> Self {
        let ord = ((deterministic_hash64(table_id.canonical_key().as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        let sink_nonce = SINKS_CREATED.fetch_add(1, Ordering::Relaxed);
        Self {
            exec, sink_nonce, pipeline_id: 1, table_ord: ord, table_id, pk_columns,
            commit_mode: PgCommitMode::SingleTxnLedger, drop_policy: DropColumnPolicy::KeepNullable,
            chunk_rows: DEFAULT_DML_CHUNK_ROWS, copy_binary_threshold: DEFAULT_COPY_BINARY_THRESHOLD_ROWS,
            target_schema: None, ledger_ensured: false, in_tx: false, skip_duplicate_epoch: false,
            epoch_rows: 0, stage_seq: 0, active_txn_label: String::new(), last_delivered_label: None,
        }
    }

    pub fn with_commit_mode(mut self, mode: PgCommitMode) -> Self { self.commit_mode = mode; self }
    pub fn with_pipeline_id(mut self, pipeline_id: u32) -> Self { self.pipeline_id = pipeline_id; self }
    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
    pub fn with_chunk_rows(mut self, chunk_rows: usize) -> Self { self.chunk_rows = chunk_rows.max(1); self }
    pub fn with_copy_binary_threshold(mut self, rows: usize) -> Self { self.copy_binary_threshold = rows.max(1); self }
    pub fn executor(&self) -> &E { &self.exec }
    pub fn executor_mut(&mut self) -> &mut E { &mut self.exec }

    fn sink_caps(&self) -> SinkCapabilities {
        let keyed = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: match (self.commit_mode, keyed) {
                (PgCommitMode::Prepared2Pc, _) => CommitGuarantee::TwoPhase,
                (PgCommitMode::SingleTxnLedger, true) => CommitGuarantee::IdempotentReplay,
                (PgCommitMode::SingleTxnLedger, false) => CommitGuarantee::AtLeastOnce,
            },
            accepts_ordered_op_stream: false,
            supports_upsert: keyed,
            supports_delete_by_key: keyed,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: keyed,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn abort_active_tx(&mut self) -> Result<(), ConnectorError> {
        if self.in_tx || self.exec.in_open_tx() {
            self.in_tx = false;
            self.exec.execute_sql("ROLLBACK").map_err(pg_err)?;
        }
        self.in_tx = false;
        Ok(())
    }

    fn chain_abort(&mut self, primary: ConnectorError) -> ConnectorError {
        match self.abort_active_tx() {
            Ok(()) => primary,
            Err(rb) => ConnectorError::Transport(format!("{primary}; ROLLBACK failed: {rb}")),
        }
    }

    fn ensure_ledger_table(&mut self) -> Result<(), ConnectorError> {
        if !self.ledger_ensured {
            if !self.exec.is_ledger_ensured(&self.table_id.namespace) {
                let qns = quote_pg_ident(&self.table_id.namespace).map_err(pg_err)?;
                let sql = format!(
                    "CREATE TABLE IF NOT EXISTS {qns}.\"{LEDGER_TABLE}\" \
                     (txn_label TEXT PRIMARY KEY, epoch_id BIGINT NOT NULL)"
                );
                self.exec.execute_sql(&sql).map_err(pg_err)?;
                self.exec.record_ledger_ensured(&self.table_id.namespace);
            }
            self.ledger_ensured = true;
        }
        Ok(())
    }

    fn is_label_committed(&mut self, label: &str) -> Result<bool, ConnectorError> {
        let clean = validate_txn_label(label).map_err(pg_err)?;
        let qns = quote_pg_ident(&self.table_id.namespace).map_err(pg_err)?;
        let sql = format!("SELECT 1 FROM {qns}.\"{LEDGER_TABLE}\" WHERE txn_label = '{clean}' LIMIT 1");
        self.exec.query_has_row(&sql).map_err(pg_err)
    }

    fn rollback_prepared_if_exists(&mut self, label: &str) -> Result<(), ConnectorError> {
        let clean = validate_txn_label(label).map_err(pg_err)?;
        let probe = format!("SELECT 1 FROM pg_catalog.pg_prepared_xacts WHERE gid = '{clean}' LIMIT 1");
        if self.exec.query_has_row(&probe).map_err(pg_err)? {
            self.exec.execute_sql(&format!("ROLLBACK PREPARED '{clean}'")).map_err(pg_err)?;
        }
        Ok(())
    }

    fn refresh_live_schema_if_needed(&mut self) -> Result<(), ConnectorError> {
        if self.target_schema.is_none() {
            if let Some(disc) = self.exec.inspect_pg_table(&self.table_id.namespace, &self.table_id.name).map_err(pg_err)? {
                if self.pk_columns.is_empty() && !disc.pk_columns.is_empty() {
                    self.pk_columns = disc.pk_columns.clone();
                }
                self.target_schema = Some(disc.to_sink_arrow_schema());
            }
        }
        Ok(())
    }

    fn apply_plan_internal(&mut self, plan: &TableSchemaPlan) -> Result<bool, ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(false),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let sql = render_pg_create_table_sql(
                    &self.table_id.namespace, &self.table_id.name, schema.as_ref(), pk_columns,
                ).map_err(pg_err)?;
                self.exec.execute_sql(&sql).map_err(pg_err)?;
                self.pk_columns = pk_columns.clone();
                self.target_schema = Some(normalize_created_pg_schema(schema.as_ref(), pk_columns));
                Ok(true)
            }
            TableSchemaPlan::Evolve(actions) => {
                let stmts = render_pg_alter_table_sql(&self.table_id.namespace, &self.table_id.name, actions).map_err(pg_err)?;
                for sql in &stmts { self.exec.execute_sql(sql).map_err(pg_err)?; }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(true)
            }
        }
    }

    fn exec_in_tx(&mut self, sql: &str) -> Result<(), ConnectorError> {
        self.exec.execute_sql(sql).map_err(|e| self.chain_abort(pg_err(e)))
    }

    fn copy_in_tx(&mut self, copy_sql: &str, chunks: &[Vec<u8>]) -> Result<(), ConnectorError> {
        self.exec.copy_in_binary(copy_sql, chunks).map_err(|e| self.chain_abort(pg_err(e)))?;
        Ok(())
    }

    fn write_op_inner(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.exec.supports_copy_binary() {
            let ctx = PgStageContext {
                namespace: &self.table_id.namespace,
                table: &self.table_id.name,
                pk_columns: &self.pk_columns,
                target_schema: self.target_schema.as_deref(),
                commit_mode: self.commit_mode,
                threshold_rows: self.copy_binary_threshold,
                sink_nonce: self.sink_nonce,
                pipeline_id: self.pipeline_id,
                table_ord: self.table_ord,
                txn_label: &self.active_txn_label,
            };
            if let Some(plan) = plan_pg_copy_op(&ctx, &mut self.stage_seq, &op)? {
                return match plan {
                    PgCopyExecutionPlan::DirectCopy { copy_sql, chunks, logical_rows } => {
                        self.copy_in_tx(&copy_sql, &chunks)?;
                        Ok(logical_rows)
                    }
                    PgCopyExecutionPlan::StagedMerge { create_sql, copy_sql, merge_sqls, drop_sql, chunks, logical_rows } => {
                        self.exec_in_tx(&create_sql)?;
                        self.copy_in_tx(&copy_sql, &chunks)?;
                        for m in &merge_sqls { self.exec_in_tx(m)?; }
                        self.exec_in_tx(&drop_sql)?;
                        Ok(logical_rows)
                    }
                };
            }
        }
        let ts = self.target_schema.as_deref();
        let (stmts, count) = match op {
            SinkWriteOp::Append(b) => (
                render_pg_insert_or_upsert_chunks(&self.table_id.namespace, &self.table_id.name, b, ts, &self.pk_columns, false, None, self.chunk_rows).map_err(pg_err)?,
                b.num_rows() as u64,
            ),
            SinkWriteOp::Upsert { batch, changed_cols_mask } => (
                render_pg_insert_or_upsert_chunks(&self.table_id.namespace, &self.table_id.name, batch, ts, &self.pk_columns, true, changed_cols_mask, self.chunk_rows).map_err(pg_err)?,
                batch.num_rows() as u64,
            ),
            SinkWriteOp::DeleteByKey(keys) => (
                render_pg_delete_by_key_chunks(&self.table_id.namespace, &self.table_id.name, keys, ts, &self.pk_columns, self.chunk_rows).map_err(pg_err)?,
                keys.num_rows() as u64,
            ),
            _ => return Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for PostgreSQL".into())),
        };
        for sql in &stmts { self.exec_in_tx(sql)?; }
        Ok(count)
    }
}

impl<E: PgSqlExecutor> SinkSchemaAdmin for PgTransactionalSink<E> {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(disc) = self.exec.inspect_pg_table(&table.namespace, &table.name).map_err(pg_err)? else { return Ok(None); };
        let schema = disc.to_sink_arrow_schema();
        if table == &self.table_id {
            if self.pk_columns.is_empty() && !disc.pk_columns.is_empty() { self.pk_columns = disc.pk_columns.clone(); }
            self.target_schema = Some(Arc::clone(&schema));
        }
        Ok(Some(TableSpec::new(table.clone(), schema, disc.pk_columns)))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!("PgTransactionalSink bound to '{}' cannot apply DDL to '{table}'", self.table_id)));
        }
        self.apply_plan_internal(plan)?;
        Ok(())
    }

    fn cleanup_orphan_staging_tables(&mut self, pipeline_id: u32) -> Result<usize, ConnectorError> {
        cleanup_pg_orphan_staging_tables(&mut self.exec, &self.table_id.namespace, pipeline_id)
    }
}

impl<E: PgSqlExecutor> TransactionalTableSink for PgTransactionalSink<E> {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        let clean = validate_txn_label(txn_label).map_err(pg_err)?.to_string();
        self.abort_active_tx()?;
        self.ensure_ledger_table()?;
        self.refresh_live_schema_if_needed()?;
        self.epoch_rows = 0;
        self.active_txn_label.clone_from(&clean);
        if self.is_label_committed(&clean)? {
            self.skip_duplicate_epoch = true;
            return Ok(());
        }
        self.skip_duplicate_epoch = false;
        if self.commit_mode == PgCommitMode::Prepared2Pc { self.rollback_prepared_if_exists(&clean)?; }
        self.exec.execute_sql("BEGIN").map_err(pg_err)?;
        self.in_tx = true;
        let qns = quote_pg_ident(&self.table_id.namespace).map_err(pg_err)?;
        self.exec_in_tx(&format!("INSERT INTO {qns}.\"{LEDGER_TABLE}\" (txn_label, epoch_id) VALUES ('{clean}', {epoch_id})"))?;
        if mode == WriteMode::OverwriteTable {
            let qtbl = quote_pg_ident(&self.table_id.name).map_err(pg_err)?;
            self.exec_in_tx(&format!("TRUNCATE TABLE {qns}.{qtbl}"))?;
        }
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.skip_duplicate_epoch { return Ok(0); }
        if !self.in_tx { return Err(ConnectorError::InvalidInput("write_op called outside active PG epoch".into())); }
        match self.write_op_inner(op) {
            Ok(n) => {
                self.epoch_rows = self.epoch_rows.saturating_add(n);
                Ok(n)
            }
            Err(e) => Err(self.chain_abort(e)),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let clean = validate_txn_label(txn_label).map_err(pg_err)?.to_string();
        let is_2pc = self.commit_mode == PgCommitMode::Prepared2Pc;
        if !self.skip_duplicate_epoch {
            if !self.in_tx {
                return Err(ConnectorError::InvalidInput("prepare_epoch called without active PG transaction".into()));
            }
            if is_2pc {
                self.exec_in_tx(&format!("PREPARE TRANSACTION '{clean}'"))?;
                self.in_tx = false;
            }
        }
        let payload = PgPreparedPayload {
            label: clean, epoch_id, rows_written: self.epoch_rows,
            already_committed: self.skip_duplicate_epoch, prepared_2pc: is_2pc,
        };
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: PgPreparedPayload =
            serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let clean = validate_txn_label(&p.label).map_err(pg_err)?;
        self.ensure_ledger_table()?;
        if p.already_committed || self.last_delivered_label.as_deref() == Some(clean) {
            return Ok(SinkReceipt { sink_kind: "postgres", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if p.prepared_2pc {
            if self.is_label_committed(clean)? {
                self.last_delivered_label = Some(clean.to_string());
                return Ok(SinkReceipt { sink_kind: "postgres", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
            }
            self.exec.execute_sql(&format!("COMMIT PREPARED '{clean}'")).map_err(pg_err)?;
        } else if self.in_tx {
            if let Err(e) = self.exec.execute_sql("COMMIT") {
                return Err(self.chain_abort(pg_err(e)));
            }
            self.in_tx = false;
        } else if !self.is_label_committed(clean)? {
            return Err(ConnectorError::Transport(format!(
                "PostgreSQL SingleTxnLedger transaction '{clean}' missing in '{LEDGER_TABLE}' after crash; replay epoch"
            )));
        }
        self.last_delivered_label = Some(clean.to_string());
        Ok(SinkReceipt { sink_kind: "postgres", epoch_or_version: p.epoch_id, physical_rows_written: p.rows_written, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.abort_active_tx()?;
        if self.commit_mode == PgCommitMode::Prepared2Pc { self.rollback_prepared_if_exists(txn_label)?; }
        Ok(())
    }
}

impl<E: PgSqlExecutor> LakehouseTableSink for PgTransactionalSink<E> {
    fn sink_kind(&self) -> &'static str { "postgres" }

    fn ensure_table_schema(&mut self, schema: &SchemaRef, pk_columns: &[String], _ts: i64) -> Result<bool, ConnectorError> {
        self.refresh_live_schema_if_needed()?;
        if !pk_columns.is_empty() && self.pk_columns != pk_columns {
            self.pk_columns = pk_columns.to_vec();
        }
        let plan = plan_sink_table_schema(self.target_schema.as_deref(), schema.as_ref(), &self.pk_columns, self.drop_policy, true)?;
        self.apply_plan_internal(&plan)
    }

    fn write_epoch(&mut self, epoch_id: u64, ts: i64, batches: &[RecordBatch], pk_columns: &[String]) -> Result<SinkCommitReceipt, ConnectorError> {
        let mut schema_changed = false;
        if let Some(first) = batches.first() {
            schema_changed = self.ensure_table_schema(&first.schema(), pk_columns, ts)?;
        }
        let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();
        let total_rows: usize = non_empty.iter().map(|b| b.num_rows()).sum();
        if total_rows == 0 {
            return Ok(SinkCommitReceipt { sink_kind: "postgres", version_or_epoch: epoch_id, rows_written: 0, schema_changed });
        }
        let use_upsert = !self.pk_columns.is_empty();
        let label = deterministic_txn_label(self.pipeline_id, self.table_ord, epoch_id);
        let mode = if use_upsert { WriteMode::Upsert } else { WriteMode::Append };
        TransactionalTableSink::begin_epoch(self, &label, epoch_id, mode)?;
        let write_res: Result<(), ConnectorError> = (|| {
            if non_empty.len() > 1 && total_rows >= self.copy_binary_threshold && self.exec.supports_copy_binary() {
                let owned: Vec<RecordBatch> = non_empty.iter().map(|&b| b.clone()).collect();
                let merged = concat_batches(&owned[0].schema(), &owned).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                let op = if use_upsert { SinkWriteOp::Upsert { batch: &merged, changed_cols_mask: None } } else { SinkWriteOp::Append(&merged) };
                self.write_op(op)?;
            } else {
                for b in non_empty {
                    let op = if use_upsert { SinkWriteOp::Upsert { batch: b, changed_cols_mask: None } } else { SinkWriteOp::Append(b) };
                    self.write_op(op)?;
                }
            }
            Ok(())
        })();
        if let Err(e) = write_res {
            return Err(self.chain_abort(e));
        }
        let tok = self.prepare_epoch(&label, epoch_id)?;
        let rec = self.commit_epoch(&tok)?;
        Ok(SinkCommitReceipt { sink_kind: "postgres", version_or_epoch: epoch_id, rows_written: rec.physical_rows_written, schema_changed })
    }
}
