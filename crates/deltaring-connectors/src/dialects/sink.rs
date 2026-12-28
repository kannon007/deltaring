//! Unified [`AdbcDialectSink`] Mounting [`EnterpriseRdbmsDialect`] Onto [`AdbcDialectExecutor`].
//!
//! Enforces intra-batch PK deduplication (preventing SQL Server `Msg 8672` & Oracle `ORA-30926`),
//! partial-column `changed_cols_mask` `MERGE`, deferred `commit_epoch` transaction commit (preventing
//! non-2PC Window-1 silent row drops), and guaranteed transaction `ROLLBACK` on failure.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, DmlKind, PreparedToken,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TableSpec, TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use super::adapter::AdbcDialectExecutor;
use super::enterprise::{validate_dialect_txn_label, EnterpriseRdbmsDialect};
use super::find_col_index_ci;

fn lower_utf8_col_for_ci_dedup(col: &arrow_array::ArrayRef) -> arrow_array::ArrayRef {
    use arrow_array::{Array, LargeStringArray, StringArray, StringViewArray};
    use arrow_schema::DataType;
    match col.data_type() {
        DataType::Utf8View => {
            let a = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        DataType::LargeUtf8 => {
            let a = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        _ => Arc::clone(col),
    }
}

fn dedup_batch_by_pk(
    batch: &RecordBatch,
    pk_columns: &[String],
    case_sensitive: bool,
) -> Result<RecordBatch, ConnectorError> {
    if batch.num_rows() <= 1 || pk_columns.is_empty() {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let mut sfs = Vec::with_capacity(pk_columns.len());
    let mut cols = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = find_col_index_ci(&schema, pk, case_sensitive)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("PK '{pk}' missing")))?;
        let norm_col = if !case_sensitive {
            lower_utf8_col_for_ci_dedup(batch.column(idx))
        } else {
            Arc::clone(batch.column(idx))
        };
        sfs.push(SortField::new(norm_col.data_type().clone()));
        cols.push(norm_col);
    }
    let rows = RowConverter::new(sfs)
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?
        .convert_columns(&cols)
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let mut map: HashMap<&[u8], u32> = HashMap::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        map.insert(rows.row(r).data(), r as u32);
    }
    if map.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let mut idx: Vec<u32> = map.into_values().collect();
    idx.sort_unstable();
    take_record_batch(batch, &UInt32Array::from(idx)).map_err(|e| ConnectorError::Protocol(e.to_string()))
}

fn reconcile_pk_casing(pks: &mut [String], schema: &Schema) {
    for pk in pks.iter_mut() {
        if schema.index_of(pk).is_err() {
            if let Some(f) = schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(pk)) {
                pk.clone_from(f.name());
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DialectPreparedPayload {
    label: String,
    epoch_id: u64,
    rows: u64,
    already_committed: bool,
}

pub struct AdbcDialectSink<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> {
    dialect: D,
    exec: E,
    table_id: TableId,
    pk_columns: Vec<String>,
    target_schema: Option<SchemaRef>,
    ledger_ensured: bool,
    in_tx: bool,
    skip_dup: bool,
    epoch_rows: u64,
    last_label: Option<String>,
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> AdbcDialectSink<D, E> {
    pub fn new(dialect: D, exec: E, table_id: TableId, pk_columns: Vec<String>) -> Self {
        Self {
            dialect,
            exec,
            table_id,
            pk_columns,
            target_schema: None,
            ledger_ensured: false,
            in_tx: false,
            skip_dup: false,
            epoch_rows: 0,
            last_label: None,
        }
    }

    pub fn executor(&self) -> &E { &self.exec }

    fn scoped_ledger_key(&self, clean_label: &str) -> Result<String, ConnectorError> {
        let mut prefix: String = self
            .table_id
            .name
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '$' | '#'))
            .take(48)
            .collect();
        if prefix.is_empty() {
            prefix.push_str("tbl");
        }
        let key = format!("{prefix}:{clean_label}");
        validate_dialect_txn_label(&key)?;
        Ok(key)
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let keyed = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: if keyed {
                CommitGuarantee::IdempotentReplay
            } else {
                CommitGuarantee::AtLeastOnce
            },
            accepts_ordered_op_stream: false,
            supports_upsert: keyed,
            supports_delete_by_key: keyed,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: keyed,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: self.dialect.case_sensitive_identifiers(),
        }
    }

    fn ensure_ledger(&mut self) -> Result<(), ConnectorError> {
        if !self.ledger_ensured {
            let sql = self.dialect.render_create_ledger_sql(&self.table_id.namespace)?;
            match self.exec.execute_sql(&sql) {
                Ok(()) => {}
                Err(ConnectorError::Transport(ref m))
                    if m.contains("ORA-00955") || m.contains("2714") || m.contains("already an object named") => {}
                Err(e) => return Err(e),
            }
            self.ledger_ensured = true;
        }
        Ok(())
    }

    fn is_committed(&mut self, scoped_key: &str) -> Result<bool, ConnectorError> {
        let sql = self.dialect.render_check_ledger_sql(&self.table_id.namespace, scoped_key)?;
        Ok(self.exec.query_batches(&sql, None)?.iter().any(|b| b.num_rows() > 0))
    }

    fn abort_tx(&mut self) {
        if self.in_tx {
            let _ = self.exec.rollback_tx();
            self.in_tx = false;
        }
    }

    fn write_op_inner(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let stage = self.dialect.stage_table_name();
        let cs = self.dialect.case_sensitive_identifiers();
        let is_pk = |name: &str, pks: &[String]| {
            pks.iter().any(|k| if cs { k == name } else { k.eq_ignore_ascii_case(name) })
        };
        match op {
            SinkWriteOp::Append(b) => {
                if b.num_rows() == 0 { return Ok(0); }
                self.exec.execute_sql(&self.dialect.render_create_stage_sql(b.schema().as_ref(), &self.pk_columns)?)?;
                self.exec.bulk_load_stage(stage, b)?;
                let spec = TableSpec::new(self.table_id.clone(), b.schema(), self.pk_columns.clone());
                self.exec.execute_sql(&self.dialect.build_dml_sql(&spec, DmlKind::InsertAppend)?)?;
                self.exec.execute_sql(self.dialect.render_drop_stage_sql())?;
                Ok(b.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                if batch.num_rows() == 0 { return Ok(0); }
                if let Some(m) = changed_cols_mask {
                    if m.len() != batch.num_columns() {
                        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                    }
                }
                let schema = batch.schema();
                let keep: Vec<usize> = (0..batch.num_columns())
                    .filter(|&i| is_pk(schema.field(i).name(), &self.pk_columns) || changed_cols_mask.is_none_or(|m| m[i]))
                    .collect();
                let is_partial = keep.len() < batch.num_columns();
                let proj = if is_partial { batch.project(&keep).map_err(|e| ConnectorError::Protocol(e.to_string()))? } else { batch.clone() };
                let dedup = dedup_batch_by_pk(&proj, &self.pk_columns, cs)?;
                self.exec.execute_sql(&self.dialect.render_create_stage_sql(dedup.schema().as_ref(), &self.pk_columns)?)?;
                self.exec.bulk_load_stage(stage, &dedup)?;
                let merge_sql = if is_partial {
                    self.dialect.render_partial_upsert_sql(&self.table_id, dedup.schema().as_ref(), &self.pk_columns)?
                } else {
                    let spec = TableSpec::new(self.table_id.clone(), dedup.schema(), self.pk_columns.clone());
                    self.dialect.build_dml_sql(&spec, DmlKind::UpsertByPk)?
                };
                self.exec.execute_sql(&merge_sql)?;
                self.exec.execute_sql(self.dialect.render_drop_stage_sql())?;
                Ok(dedup.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                if keys.num_rows() == 0 { return Ok(0); }
                let ks = keys.schema();
                let pk_idx: Vec<usize> = self
                    .pk_columns
                    .iter()
                    .map(|k| find_col_index_ci(&ks, k, cs).ok_or_else(|| ConnectorError::InvalidInput(format!("missing PK '{k}'"))))
                    .collect::<Result<_, _>>()?;
                let proj = keys.project(&pk_idx).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                let dedup = dedup_batch_by_pk(&proj, &self.pk_columns, cs)?;
                self.exec.execute_sql(&self.dialect.render_create_stage_sql(dedup.schema().as_ref(), &self.pk_columns)?)?;
                self.exec.bulk_load_stage(stage, &dedup)?;
                let spec = TableSpec::new(self.table_id.clone(), dedup.schema(), self.pk_columns.clone());
                self.exec.execute_sql(&self.dialect.build_dml_sql(&spec, DmlKind::DeleteByPk)?)?;
                self.exec.execute_sql(self.dialect.render_drop_stage_sql())?;
                Ok(dedup.num_rows() as u64)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for AdbcDialectSink".into())),
        }
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> SinkSchemaAdmin for AdbcDialectSink<D, E> {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let opt = self.exec.inspect_table(&self.dialect, table)?;
        if let Some(ref spec) = opt {
            if table == &self.table_id {
                if self.pk_columns.is_empty() && !spec.pk_columns.is_empty() {
                    self.pk_columns.clone_from(&spec.pk_columns);
                } else {
                    reconcile_pk_casing(&mut self.pk_columns, &spec.schema);
                }
                self.target_schema = Some(Arc::clone(&spec.schema));
            }
        }
        Ok(opt)
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput("AdbcDialectSink table mismatch".into()));
        }
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let spec = TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone());
                self.exec.execute_sql(&self.dialect.render_create_table_sql(&spec)?)?;
                self.pk_columns.clone_from(pk_columns);
                self.target_schema = Some(Arc::clone(schema));
            }
            TableSchemaPlan::Evolve(acts) => {
                if self.target_schema.is_none() {
                    let _ = self.inspect_table(table)?;
                }
                for sql in self.dialect.render_alter_table_sql(table, self.target_schema.as_deref(), acts)? {
                    self.exec.execute_sql(&sql)?;
                }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), acts));
            }
        }
        Ok(())
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> TransactionalTableSink for AdbcDialectSink<D, E> {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(format!(
                "AdbcDialectSink ({}) does not support WriteMode::OverwritePartition",
                self.dialect.dialect_name()
            )));
        }
        let overwrite_del_sql = if mode == WriteMode::OverwriteTable {
            let (ns, tbl) = (
                self.dialect.quote_ident(&self.table_id.namespace)?,
                self.dialect.quote_ident(&self.table_id.name)?,
            );
            Some(format!("DELETE FROM {ns}.{tbl}"))
        } else {
            None
        };
        let clean = validate_dialect_txn_label(txn_label)?.to_string();
        let scoped = self.scoped_ledger_key(&clean)?;
        self.abort_tx();
        self.ensure_ledger()?;
        self.epoch_rows = 0;
        if self.is_committed(&scoped)? {
            self.skip_dup = true;
            return Ok(());
        }
        self.skip_dup = false;
        let ledger_ins = self.dialect.render_insert_ledger_sql(&self.table_id.namespace, &scoped, epoch_id)?;
        self.exec.begin_tx()?;
        self.in_tx = true;
        if let Err(e) = self.exec.execute_sql(&ledger_ins) {
            self.abort_tx();
            return Err(e);
        }
        if let Some(del_sql) = overwrite_del_sql {
            if let Err(e) = self.exec.execute_sql(&del_sql) {
                self.abort_tx();
                return Err(e);
            }
        }
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.skip_dup { return Ok(0); }
        if !self.in_tx { return Err(ConnectorError::InvalidInput("write_op outside active ADBC epoch".into())); }
        match self.write_op_inner(op) {
            Ok(n) => { self.epoch_rows += n; Ok(n) }
            Err(e) => { self.abort_tx(); Err(e) }
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let clean = validate_dialect_txn_label(txn_label)?.to_string();
        if !self.skip_dup && !self.in_tx {
            return Err(ConnectorError::InvalidInput("prepare_epoch called without active ADBC transaction".into()));
        }
        // Keep transaction open until `commit_epoch` (after `InFlightEpochFence` is persisted, `A-01`).
        let p = DialectPreparedPayload { label: clean, epoch_id, rows: self.epoch_rows, already_committed: self.skip_dup };
        Ok(PreparedToken(serde_json::to_vec(&p).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: DialectPreparedPayload = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let clean = validate_dialect_txn_label(&p.label)?;
        let scoped = self.scoped_ledger_key(clean)?;
        self.ensure_ledger()?;
        if p.already_committed || self.last_label.as_deref() == Some(scoped.as_str()) {
            return Ok(SinkReceipt { sink_kind: self.dialect.dialect_name(), epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if self.in_tx {
            if let Err(e) = self.exec.commit_tx() {
                self.abort_tx();
                return Err(e);
            }
            self.in_tx = false;
        } else if !self.is_committed(&scoped)? {
            return Err(ConnectorError::Transport(format!("ADBC transaction '{scoped}' missing in ledger after crash; replay epoch")));
        }
        self.last_label = Some(scoped);
        Ok(SinkReceipt { sink_kind: self.dialect.dialect_name(), epoch_or_version: p.epoch_id, physical_rows_written: p.rows, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.abort_tx();
        Ok(())
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> Drop for AdbcDialectSink<D, E> {
    fn drop(&mut self) {
        self.abort_tx();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialects::SqlServerDialect;
    use deltaring_connector::{NamespaceFilter, RdbmsDialect};

    #[derive(Default)]
    struct BorrowedExec {
        in_tx: bool,
        rollbacks: usize,
        fail_commit: bool,
    }
    impl AdbcDialectExecutor for BorrowedExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, _: &str, _: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> { Ok(Vec::new()) }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, b: &RecordBatch) -> Result<u64, ConnectorError> { Ok(b.num_rows() as u64) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { self.in_tx = true; Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> {
            if self.fail_commit {
                return Err(ConnectorError::Transport("injected commit error".into()));
            }
            self.in_tx = false;
            Ok(())
        }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> {
            if self.in_tx {
                self.in_tx = false;
                self.rollbacks += 1;
            }
            Ok(())
        }
    }

    #[test]
    fn sink_drop_rolls_back_open_tx_on_borrowed_executor_and_commit_err_aborts() {
        let mut exec = BorrowedExec::default();
        {
            let mut sink = AdbcDialectSink::new(SqlServerDialect::new(), &mut exec, TableId::new("dbo", "t"), vec!["id".into()]);
            sink.begin_epoch("ep_drop", 1, WriteMode::Upsert).unwrap();
            assert!(sink.in_tx);
        }
        assert!(!exec.in_tx, "dropping AdbcDialectSink must roll back borrowed executor tx");
        assert_eq!(exec.rollbacks, 1);

        exec.fail_commit = true;
        {
            let mut sink = AdbcDialectSink::new(SqlServerDialect::new(), &mut exec, TableId::new("dbo", "t"), vec!["id".into()]);
            sink.begin_epoch("ep_fail", 2, WriteMode::Upsert).unwrap();
            let tok = sink.prepare_epoch("ep_fail", 2).unwrap();
            assert!(sink.commit_epoch(&tok).is_err());
            assert!(!sink.in_tx);
        }
        assert!(!exec.in_tx);
        assert_eq!(exec.rollbacks, 2, "failed commit_epoch must roll back once without double rollback on Drop");
    }
}
