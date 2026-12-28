//! Pure Safe Rust MySQL 8.0 Transactional Table Sink (`MysqlTransactionalSink`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, DropColumnPolicy, PreparedToken,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TableSpec, TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use super::sink_sql::{
    render_mysql_alter_table_sql_with_caps, render_mysql_create_table_sql_with_caps,
    render_mysql_delete_by_key_chunks, render_mysql_insert_or_upsert_chunks,
    validate_mysql_txn_label, DEFAULT_MYSQL_MAX_CHUNK_BYTES, MYSQL_COLLATION_META_KEY,
};
use super::source::{escape_mysql_str_mode, quote_mysql_ident, MysqlSqlExecutor};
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
    exec: E, pipeline_id: u32, table_id: TableId, pk_columns: Vec<String>,
    commit_mode: MysqlCommitMode, drop_policy: DropColumnPolicy, chunk_rows: usize, max_chunk_bytes: usize,
    target_schema: Option<SchemaRef>, ledger_ensured: bool, allow_legacy_unscoped_ledger: bool, tx_state: ActiveMysqlTx,
    active_label: String, skip_duplicate_epoch: bool, epoch_rows: u64, last_delivered_label: Option<String>,
}

fn attach_collations(schema: SchemaRef, collations: &HashMap<String, String>) -> SchemaRef {
    if collations.is_empty() { return schema; }
    let fields: Vec<Field> = schema.fields().iter().map(|f| {
        if let Some(coll) = collations.get(&f.name().to_ascii_lowercase()) {
            let mut m = f.metadata().clone();
            m.insert(MYSQL_COLLATION_META_KEY.to_string(), coll.clone());
            Field::new(f.name(), f.data_type().clone(), f.is_nullable()).with_metadata(m)
        } else {
            f.as_ref().clone()
        }
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

impl<E: MysqlSqlExecutor> MysqlTransactionalSink<E> {
    pub fn new(exec: E, table_id: TableId, pk_columns: Vec<String>) -> Self {
        Self {
            exec, pipeline_id: 1, table_id, pk_columns,
            commit_mode: MysqlCommitMode::SingleTxnLedger, drop_policy: DropColumnPolicy::KeepNullable,
            chunk_rows: DEFAULT_MYSQL_CHUNK_ROWS, max_chunk_bytes: DEFAULT_MYSQL_MAX_CHUNK_BYTES, target_schema: None, ledger_ensured: false, allow_legacy_unscoped_ledger: false,
            tx_state: ActiveMysqlTx::None, active_label: String::new(), skip_duplicate_epoch: false,
            epoch_rows: 0, last_delivered_label: None,
        }
    }

    pub fn with_commit_mode(mut self, mode: MysqlCommitMode) -> Self { self.commit_mode = mode; self }
    pub fn with_pipeline_id(mut self, pipeline_id: u32) -> Self { self.pipeline_id = pipeline_id; self }
    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
    pub fn pipeline_id(&self) -> u32 { self.pipeline_id }
    pub fn drop_policy(&self) -> DropColumnPolicy { self.drop_policy }
    pub fn with_chunk_rows(mut self, chunk_rows: usize) -> Self { self.chunk_rows = chunk_rows.max(1); self }
    pub fn with_max_chunk_bytes(mut self, bytes: usize) -> Self { self.max_chunk_bytes = bytes.max(256); self }
    pub fn with_legacy_unscoped_ledger(mut self, allow: bool) -> Self { self.allow_legacy_unscoped_ledger = allow; self }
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
                let edb = escape_mysql_str_mode(&self.table_id.namespace, self.exec.no_backslash_escapes()).map_err(my_err)?;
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
        let ekey = escape_mysql_str_mode(&self.ledger_key(clean_label), self.exec.no_backslash_escapes()).map_err(my_err)?;
        let sql = if self.allow_legacy_unscoped_ledger {
            format!("SELECT 1 FROM {qdb}.`{MYSQL_LEDGER_TABLE}` WHERE `txn_label` = {ekey} OR `txn_label` = '{clean_label}' LIMIT 1")
        } else {
            format!("SELECT 1 FROM {qdb}.`{MYSQL_LEDGER_TABLE}` WHERE `txn_label` = {ekey} LIMIT 1")
        };
        let qr = self.exec.query_mysql(&sql).map_err(my_err)?;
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
            if let Some((disc, colls)) = self
                .exec
                .inspect_mysql_table_with_collations(&self.table_id.namespace, &self.table_id.name)
                .map_err(my_err)?
            {
                if self.pk_columns.is_empty() && !disc.pk_columns.is_empty() {
                    self.pk_columns.clone_from(&disc.pk_columns);
                }
                self.target_schema = Some(attach_collations(disc.to_sink_arrow_schema(), &colls));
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
                let caps = self.exec.server_capabilities();
                let sql = render_mysql_create_table_sql_with_caps(&self.table_id.namespace, &self.table_id.name, schema.as_ref(), pk_columns, caps).map_err(my_err)?;
                self.exec.execute_mysql(&sql).map_err(my_err)?;
                self.pk_columns.clone_from(pk_columns);
                self.target_schema = None;
                self.refresh_live_schema_if_needed()?;
                if self.target_schema.is_none() {
                    self.target_schema = Some(Arc::clone(schema));
                }
                Ok(true)
            }
            TableSchemaPlan::Evolve(actions) => {
                self.refresh_live_schema_if_needed()?;
                let caps = self.exec.server_capabilities();
                let stmts = render_mysql_alter_table_sql_with_caps(
                    &self.table_id.namespace, &self.table_id.name, self.target_schema.as_deref(), &self.pk_columns, actions, caps,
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
        let (use_alias, nbe, tschema) = (self.exec.supports_insert_row_alias(), self.exec.no_backslash_escapes(), self.target_schema.as_deref());
        let (stmts, count) = match op {
            SinkWriteOp::Append(b) => render_mysql_insert_or_upsert_chunks(
                &self.table_id.namespace, &self.table_id.name, b, &self.pk_columns, false, None, self.chunk_rows, self.max_chunk_bytes, use_alias, tschema, nbe,
            ).map_err(my_err)?,
            SinkWriteOp::Upsert { batch, changed_cols_mask } => render_mysql_insert_or_upsert_chunks(
                &self.table_id.namespace, &self.table_id.name, batch, &self.pk_columns, true, changed_cols_mask, self.chunk_rows, self.max_chunk_bytes, use_alias, tschema, nbe,
            ).map_err(my_err)?,
            SinkWriteOp::DeleteByKey(keys) => render_mysql_delete_by_key_chunks(
                &self.table_id.namespace, &self.table_id.name, keys, &self.pk_columns, self.chunk_rows, self.max_chunk_bytes, tschema, nbe,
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
        let Some((disc, colls)) = self.exec.inspect_mysql_table_with_collations(&table.namespace, &table.name).map_err(my_err)? else { return Ok(None); };
        let schema = attach_collations(disc.to_sink_arrow_schema(), &colls);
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
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "MysqlTransactionalSink does not support WriteMode::OverwritePartition".into(),
            ));
        }
        if self.commit_mode == MysqlCommitMode::Xa2Pc {
            let caps = self.exec.server_capabilities();
            if !caps.supports_persistent_xa {
                return Err(ConnectorError::PreflightRejected(caps.xa_unsupported_reason()));
            }
        }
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
        let ekey = escape_mysql_str_mode(&self.ledger_key(&clean), self.exec.no_backslash_escapes()).map_err(my_err)?;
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
            let caps = self.exec.server_capabilities();
            if !caps.supports_persistent_xa {
                return Err(ConnectorError::PreflightRejected(caps.xa_unsupported_reason()));
            }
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
