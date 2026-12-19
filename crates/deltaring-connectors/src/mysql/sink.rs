//! Pure Safe Rust MySQL 8.0 Transactional Table Sink (`MysqlTransactionalSink`).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, deterministic_txn_label, normalize_schema_identifiers,
    plan_sink_table_schema, CasePolicy, CommitGuarantee, ConnectorError, DropColumnPolicy,
    LakehouseTableSink, PreparedToken, SinkCapabilities, SinkCommitReceipt, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use super::sink_sql::{
    render_mysql_alter_table_sql, render_mysql_create_table_sql, render_mysql_delete_by_key_chunks,
    render_mysql_insert_or_upsert_chunks, validate_mysql_txn_label, DEFAULT_MYSQL_MAX_CHUNK_BYTES,
};
use super::source::{escape_mysql_str, quote_mysql_ident, MysqlSqlExecutor};
use super::wire::MysqlError;

const MYSQL_LEDGER_TABLE: &str = "_deltaring_sink_commits";
const DEFAULT_MYSQL_CHUNK_ROWS: usize = 2048;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum MysqlCommitMode { #[default] SingleTxnLedger, Xa2Pc }

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ActiveMysqlTx { None, Local, XaActive, XaEnded }

#[derive(Serialize, Deserialize)]
struct MysqlPreparedPayload {
    label: String, epoch_id: u64, rows_written: u64, already_committed: bool, xa_2pc: bool,
}

fn my_err(e: MysqlError) -> ConnectorError { ConnectorError::Transport(e.to_string()) }

pub struct MysqlTransactionalSink<E: MysqlSqlExecutor> {
    exec: E, pipeline_id: u32, table_ord: u32, table_id: TableId, pk_columns: Vec<String>,
    commit_mode: MysqlCommitMode, drop_policy: DropColumnPolicy, chunk_rows: usize, max_chunk_bytes: usize,
    target_schema: Option<SchemaRef>, ledger_ensured: bool, tx_state: ActiveMysqlTx,
    active_label: String, skip_duplicate_epoch: bool, epoch_rows: u64, last_delivered_label: Option<String>,
}

impl<E: MysqlSqlExecutor> MysqlTransactionalSink<E> {
    pub fn new(exec: E, table_id: TableId, pk_columns: Vec<String>) -> Self {
        let ord = ((deterministic_hash64(table_id.canonical_key().as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        Self {
            exec, pipeline_id: 1, table_ord: ord, table_id, pk_columns,
            commit_mode: MysqlCommitMode::SingleTxnLedger, drop_policy: DropColumnPolicy::KeepNullable,
            chunk_rows: DEFAULT_MYSQL_CHUNK_ROWS, max_chunk_bytes: DEFAULT_MYSQL_MAX_CHUNK_BYTES, target_schema: None, ledger_ensured: false,
            tx_state: ActiveMysqlTx::None, active_label: String::new(), skip_duplicate_epoch: false,
            epoch_rows: 0, last_delivered_label: None,
        }
    }

    pub fn with_commit_mode(mut self, mode: MysqlCommitMode) -> Self { self.commit_mode = mode; self }
    pub fn with_pipeline_id(mut self, pipeline_id: u32) -> Self { self.pipeline_id = pipeline_id; self }
    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
    pub fn with_chunk_rows(mut self, chunk_rows: usize) -> Self { self.chunk_rows = chunk_rows.max(1); self }
    pub fn with_max_chunk_bytes(mut self, bytes: usize) -> Self { self.max_chunk_bytes = bytes.max(256); self }
    pub fn executor(&self) -> &E { &self.exec }

    fn ledger_key(&self, clean_label: &str) -> String {
        format!("{}::{}", self.table_id.name.to_ascii_lowercase(), clean_label)
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let keyed = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: match self.commit_mode {
                MysqlCommitMode::Xa2Pc => CommitGuarantee::TwoPhase,
                MysqlCommitMode::SingleTxnLedger if keyed => CommitGuarantee::IdempotentReplay,
                MysqlCommitMode::SingleTxnLedger => CommitGuarantee::AtLeastOnce,
            },
            accepts_ordered_op_stream: false,
            supports_upsert: keyed,
            supports_delete_by_key: keyed,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: keyed,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }

    fn abort_active_tx(&mut self) -> Result<(), ConnectorError> {
        let state = std::mem::replace(&mut self.tx_state, ActiveMysqlTx::None);
        match state {
            ActiveMysqlTx::None => Ok(()),
            ActiveMysqlTx::Local => self.exec.execute_mysql("ROLLBACK").map(|_| ()).map_err(my_err),
            ActiveMysqlTx::XaActive => {
                let end_res = self.exec.execute_mysql(&format!("XA END '{}'", self.active_label)).map_err(my_err);
                let rb_res = self.exec.execute_mysql(&format!("XA ROLLBACK '{}'", self.active_label)).map_err(my_err);
                match (end_res, rb_res) {
                    (Ok(_), Ok(_)) => Ok(()),
                    (Err(e1), Err(e2)) => Err(ConnectorError::Transport(format!("XA END failed: {e1}; XA ROLLBACK failed: {e2}"))),
                    (Err(e), Ok(_)) | (Ok(_), Err(e)) => Err(e),
                }
            }
            ActiveMysqlTx::XaEnded => {
                self.exec.execute_mysql(&format!("XA ROLLBACK '{}'", self.active_label)).map(|_| ()).map_err(my_err)
            }
        }
    }

    fn chain_abort(&mut self, primary: ConnectorError) -> ConnectorError {
        match self.abort_active_tx() {
            Ok(()) => primary,
            Err(rb) => ConnectorError::Transport(format!("{primary}; MySQL rollback failed: {rb}")),
        }
    }

    fn ensure_ledger_table(&mut self) -> Result<(), ConnectorError> {
        if !self.ledger_ensured {
            if !self.exec.is_ledger_ensured(&self.table_id.namespace) {
                let edb = escape_mysql_str(&self.table_id.namespace).map_err(my_err)?;
                let probe = format!(
                    "SELECT 1 FROM information_schema.TABLES \
                     WHERE TABLE_SCHEMA = {edb} AND TABLE_NAME = '{MYSQL_LEDGER_TABLE}' LIMIT 1"
                );
                let exists = !self.exec.query_mysql(&probe).map_err(my_err)?.rows.is_empty();
                if !exists {
                    let qdb = quote_mysql_ident(&self.table_id.namespace).map_err(my_err)?;
                    let sql = format!(
                        "CREATE TABLE IF NOT EXISTS {qdb}.`{MYSQL_LEDGER_TABLE}` \
                         (`txn_label` VARCHAR(191) NOT NULL PRIMARY KEY, `epoch_id` BIGINT NOT NULL) ENGINE=InnoDB"
                    );
                    self.exec.execute_mysql(&sql).map_err(my_err)?;
                }
                self.exec.record_ledger_ensured(&self.table_id.namespace);
            }
            self.ledger_ensured = true;
        }
        Ok(())
    }

    fn is_label_committed(&mut self, clean_label: &str) -> Result<bool, ConnectorError> {
        let qdb = quote_mysql_ident(&self.table_id.namespace).map_err(my_err)?;
        let ekey = escape_mysql_str(&self.ledger_key(clean_label)).map_err(my_err)?;
        let qr = self
            .exec
            .query_mysql(&format!("SELECT 1 FROM {qdb}.`{MYSQL_LEDGER_TABLE}` WHERE `txn_label` = {ekey} OR `txn_label` = '{clean_label}' LIMIT 1"))
            .map_err(my_err)?;
        Ok(!qr.rows.is_empty())
    }

    fn rollback_xa_prepared_if_exists(&mut self, clean_label: &str) -> Result<(), ConnectorError> {
        let qr = self.exec.query_mysql("XA RECOVER").map_err(my_err)?;
        let exp_len = clean_label.len().to_string();
        let exists = qr.rows.iter().any(|r| {
            let fmt_ok = r.first().and_then(Option::as_deref).is_none_or(|b| b == b"1");
            let glen_ok = r.get(1).and_then(Option::as_deref).is_none_or(|b| b == exp_len.as_bytes());
            let blen_ok = r.get(2).and_then(Option::as_deref).is_none_or(|b| b == b"0");
            let data_ok = r.get(3).and_then(Option::as_deref).is_some_and(|b| b == clean_label.as_bytes());
            fmt_ok && glen_ok && blen_ok && data_ok
        });
        if exists {
            self.exec.execute_mysql(&format!("XA ROLLBACK '{clean_label}'")).map_err(my_err)?;
        }
        Ok(())
    }

    fn refresh_live_schema_if_needed(&mut self) -> Result<(), ConnectorError> {
        if self.target_schema.is_none() {
            if let Some(disc) = self.exec.inspect_mysql_table(&self.table_id.namespace, &self.table_id.name).map_err(my_err)? {
                if self.pk_columns.is_empty() && !disc.pk_columns.is_empty() {
                    self.pk_columns.clone_from(&disc.pk_columns);
                }
                self.target_schema = Some(disc.to_sink_arrow_schema());
            }
        }
        Ok(())
    }

    fn apply_plan_internal(&mut self, plan: &TableSchemaPlan) -> Result<bool, ConnectorError> {
        if self.tx_state != ActiveMysqlTx::None {
            return Err(ConnectorError::InvalidInput("MySQL DDL must not execute inside active transaction".into()));
        }
        match plan {
            TableSchemaPlan::NoOp => Ok(false),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let sql = render_mysql_create_table_sql(&self.table_id.namespace, &self.table_id.name, schema.as_ref(), pk_columns).map_err(my_err)?;
                self.exec.execute_mysql(&sql).map_err(my_err)?;
                self.pk_columns.clone_from(pk_columns);
                self.target_schema = Some(Arc::clone(schema));
                Ok(true)
            }
            TableSchemaPlan::Evolve(actions) => {
                self.refresh_live_schema_if_needed()?;
                let stmts = render_mysql_alter_table_sql(
                    &self.table_id.namespace, &self.table_id.name, self.target_schema.as_deref(), &self.pk_columns, actions,
                ).map_err(my_err)?;
                for sql in &stmts { self.exec.execute_mysql(sql).map_err(my_err)?; }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(true)
            }
        }
    }

    fn exec_in_tx(&mut self, sql: &str) -> Result<(), ConnectorError> {
        self.exec.execute_mysql(sql).map(|_| ()).map_err(|e| self.chain_abort(my_err(e)))
    }

    fn write_op_inner(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let (stmts, count) = match op {
            SinkWriteOp::Append(b) => render_mysql_insert_or_upsert_chunks(
                &self.table_id.namespace, &self.table_id.name, b, &self.pk_columns, false, None, self.chunk_rows, self.max_chunk_bytes,
            ).map_err(my_err)?,
            SinkWriteOp::Upsert { batch, changed_cols_mask } => render_mysql_insert_or_upsert_chunks(
                &self.table_id.namespace, &self.table_id.name, batch, &self.pk_columns, true, changed_cols_mask, self.chunk_rows, self.max_chunk_bytes,
            ).map_err(my_err)?,
            SinkWriteOp::DeleteByKey(keys) => render_mysql_delete_by_key_chunks(
                &self.table_id.namespace, &self.table_id.name, keys, &self.pk_columns, self.chunk_rows, self.max_chunk_bytes,
            ).map_err(my_err)?,
            _ => return Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for MySQL".into())),
        };
        for sql in &stmts { self.exec_in_tx(sql)?; }
        Ok(count)
    }
}

impl<E: MysqlSqlExecutor> SinkSchemaAdmin for MysqlTransactionalSink<E> {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(disc) = self.exec.inspect_mysql_table(&table.namespace, &table.name).map_err(my_err)? else { return Ok(None); };
        let schema = disc.to_sink_arrow_schema();
        if table == &self.table_id {
            if self.pk_columns.is_empty() && !disc.pk_columns.is_empty() { self.pk_columns.clone_from(&disc.pk_columns); }
            self.target_schema = Some(Arc::clone(&schema));
        }
        Ok(Some(TableSpec::new(table.clone(), schema, disc.pk_columns)))
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput("MysqlTransactionalSink table mismatch".into()));
        }
        self.apply_plan_internal(plan)?;
        Ok(())
    }
}

impl<E: MysqlSqlExecutor> TransactionalTableSink for MysqlTransactionalSink<E> {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        let clean = validate_mysql_txn_label(txn_label).map_err(my_err)?.to_string();
        self.abort_active_tx()?;
        self.ensure_ledger_table()?;
        self.refresh_live_schema_if_needed()?;
        self.epoch_rows = 0;
        self.active_label.clone_from(&clean);
        if self.is_label_committed(&clean)? {
            self.skip_duplicate_epoch = true;
            return Ok(());
        }
        self.skip_duplicate_epoch = false;
        if self.commit_mode == MysqlCommitMode::Xa2Pc {
            self.rollback_xa_prepared_if_exists(&clean)?;
            self.exec.execute_mysql(&format!("XA START '{clean}'")).map_err(my_err)?;
            self.tx_state = ActiveMysqlTx::XaActive;
        } else {
            self.exec.execute_mysql("START TRANSACTION").map_err(my_err)?;
            self.tx_state = ActiveMysqlTx::Local;
        }
        let qdb = quote_mysql_ident(&self.table_id.namespace).map_err(my_err)?;
        let ekey = escape_mysql_str(&self.ledger_key(&clean)).map_err(my_err)?;
        self.exec_in_tx(&format!("INSERT INTO {qdb}.`{MYSQL_LEDGER_TABLE}` (`txn_label`, `epoch_id`) VALUES ({ekey}, {epoch_id})"))?;
        if mode == WriteMode::OverwriteTable {
            let qtbl = quote_mysql_ident(&self.table_id.name).map_err(my_err)?;
            self.exec_in_tx(&format!("DELETE FROM {qdb}.{qtbl}"))?;
        }
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.skip_duplicate_epoch { return Ok(0); }
        if self.tx_state == ActiveMysqlTx::None {
            return Err(ConnectorError::InvalidInput("write_op outside active MySQL epoch".into()));
        }
        match self.write_op_inner(op) {
            Ok(n) => { self.epoch_rows += n; Ok(n) }
            Err(e) => Err(self.chain_abort(e)),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let clean = validate_mysql_txn_label(txn_label).map_err(my_err)?.to_string();
        let is_xa = self.commit_mode == MysqlCommitMode::Xa2Pc;
        if !self.skip_duplicate_epoch {
            if self.tx_state == ActiveMysqlTx::None {
                return Err(ConnectorError::InvalidInput("prepare_epoch called without active MySQL transaction".into()));
            }
            if is_xa {
                self.exec_in_tx(&format!("XA END '{clean}'"))?;
                self.tx_state = ActiveMysqlTx::XaEnded;
                self.exec_in_tx(&format!("XA PREPARE '{clean}'"))?;
                self.tx_state = ActiveMysqlTx::None;
            }
            // Note (`A-01`): `SingleTxnLedger` leaves `ActiveMysqlTx::Local` OPEN until `commit_epoch`
            // so Window-1 crashes roll back cleanly without prematurely recording `epoch_id`!
        }
        let p = MysqlPreparedPayload {
            label: clean, epoch_id, rows_written: self.epoch_rows,
            already_committed: self.skip_duplicate_epoch, xa_2pc: is_xa,
        };
        Ok(PreparedToken(serde_json::to_vec(&p).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: MysqlPreparedPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let clean = validate_mysql_txn_label(&p.label).map_err(my_err)?;
        self.ensure_ledger_table()?;
        if p.already_committed || self.last_delivered_label.as_deref() == Some(clean) {
            return Ok(SinkReceipt { sink_kind: "mysql", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if p.xa_2pc {
            if self.is_label_committed(clean)? {
                self.last_delivered_label = Some(clean.to_string());
                return Ok(SinkReceipt { sink_kind: "mysql", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
            }
            self.exec.execute_mysql(&format!("XA COMMIT '{clean}'")).map_err(my_err)?;
        } else if self.tx_state == ActiveMysqlTx::Local {
            self.exec_in_tx("COMMIT")?;
            self.tx_state = ActiveMysqlTx::None;
        } else if !self.is_label_committed(clean)? {
            return Err(ConnectorError::Transport(format!(
                "MySQL SingleTxnLedger transaction '{clean}' missing in '{MYSQL_LEDGER_TABLE}' after crash; replay epoch"
            )));
        }
        self.last_delivered_label = Some(clean.to_string());
        Ok(SinkReceipt { sink_kind: "mysql", epoch_or_version: p.epoch_id, physical_rows_written: p.rows_written, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        let clean = validate_mysql_txn_label(txn_label).map_err(my_err)?;
        self.abort_active_tx()?;
        let token_is_xa = match token {
            Some(t) => serde_json::from_slice::<MysqlPreparedPayload>(&t.0)
                .map_err(|e| ConnectorError::Protocol(format!("corrupt MySQL PreparedToken: {e}")))?
                .xa_2pc,
            None => false,
        };
        if self.commit_mode == MysqlCommitMode::Xa2Pc || token_is_xa {
            self.rollback_xa_prepared_if_exists(clean)?;
        }
        Ok(())
    }
}

impl<E: MysqlSqlExecutor> LakehouseTableSink for MysqlTransactionalSink<E> {
    fn sink_kind(&self) -> &'static str { "mysql" }
    fn ensure_table_schema(&mut self, schema: &SchemaRef, pk_columns: &[String], _ts: i64) -> Result<bool, ConnectorError> {
        self.refresh_live_schema_if_needed()?;
        if !pk_columns.is_empty() && self.pk_columns != pk_columns {
            self.pk_columns = pk_columns.to_vec();
        }
        let ex_norm = self.target_schema.as_ref().map(|s| normalize_schema_identifiers(s, CasePolicy::Lowercase, false)).transpose()?;
        let in_norm = normalize_schema_identifiers(schema, CasePolicy::Lowercase, false)?;
        let pks_lc: Vec<String> = self.pk_columns.iter().map(|k| k.to_ascii_lowercase()).collect();
        let plan = plan_sink_table_schema(ex_norm.as_deref(), in_norm.as_ref(), &pks_lc, self.drop_policy, false)?;
        self.apply_plan_internal(&plan)
    }

    fn write_epoch(&mut self, epoch_id: u64, ts: i64, batches: &[RecordBatch], pk_columns: &[String]) -> Result<SinkCommitReceipt, ConnectorError> {
        let mut schema_changed = false;
        if let Some(first) = batches.first() {
            schema_changed = self.ensure_table_schema(&first.schema(), pk_columns, ts)?;
        }
        let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();
        if non_empty.is_empty() {
            return Ok(SinkCommitReceipt { sink_kind: "mysql", version_or_epoch: epoch_id, rows_written: 0, schema_changed });
        }
        let use_upsert = !self.pk_columns.is_empty();
        let label = deterministic_txn_label(self.pipeline_id, self.table_ord, epoch_id);
        let mode = if use_upsert { WriteMode::Upsert } else { WriteMode::Append };
        TransactionalTableSink::begin_epoch(self, &label, epoch_id, mode)?;
        let mut written = 0u64;
        for b in non_empty {
            let op = if use_upsert { SinkWriteOp::Upsert { batch: b, changed_cols_mask: None } } else { SinkWriteOp::Append(b) };
            written += self.write_op(op)?;
        }
        let tok = self.prepare_epoch(&label, epoch_id)?;
        let rec = self.commit_epoch(&tok)?;
        Ok(SinkCommitReceipt {
            sink_kind: rec.sink_kind,
            version_or_epoch: rec.epoch_or_version,
            rows_written: if rec.skipped_duplicate { 0 } else { written },
            schema_changed,
        })
    }
}
