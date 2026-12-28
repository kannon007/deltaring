//! Unified StarRocks / Apache Doris table sink (`OlapTableSink`) implementing:
//! - [`SinkSchemaAdmin`] (`DESCRIBE` live reflection + online `ALTER TABLE`)
//! - [`TransactionalTableSink`] (lazy 2PC begin on non-empty load, zero-HashMap `__op` `OrderedChangelog`,
//!   `NOT NULL`-safe `DeleteByKey`, and 2PC `PreparedToken` post-restart recovery).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, DropColumnPolicy,
    OlapDatePartitionSpec, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
pub use crate::olap::olap_ddl::{
    arrow_type_to_olap_sql, extract_batch_date_days, field_to_olap_sql, is_missing_partition_error,
    render_olap_add_date_partition_sql, render_olap_alter_table_sql,
    render_olap_alter_table_sql_with_keys, render_olap_create_table_sql,
    render_olap_create_table_sql_with_partition, OlapDdlExecutor, OlapDialect,
};
use crate::olap::olap_reflect::{
    align_record_batch, build_delete_by_key_op_batch, build_ordered_op_batch,
    parse_olap_describe_table_with_meta,
};
use crate::olap::starrocks::{
    BeginEpochOutcome, StarRocks2PcCommitter, StarRocksTransport, StarRocksTxnState,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct OlapPreparedPayload {
    label: String, txn_id: Option<i64>, epoch_id: u64, rows_loaded: u64, already_committed: bool,
    #[serde(default)] noop: bool,
    #[serde(default)] truncate_only: bool,
}

#[derive(Debug)]
pub struct OlapTableSink<T: StarRocksTransport, D: OlapDdlExecutor> {
    dialect: OlapDialect, table_id: TableId, drop_policy: DropColumnPolicy,
    target_schema: Option<SchemaRef>, pk_columns: Vec<String>, has_unique_key: bool,
    inspected_once: bool, pending_epoch: Option<(String, u64)>, pending_overwrite: bool,
    epoch_txn_started: bool, epoch_already_committed: bool, epoch_rows_written: u64,
    committer: StarRocks2PcCommitter<T>, ddl: D,
    date_partition: Option<OlapDatePartitionSpec>,
}

impl<T: StarRocksTransport, D: OlapDdlExecutor> OlapTableSink<T, D> {
    pub fn new(
        dialect: OlapDialect, database: impl Into<String>, table: impl Into<String>,
        mut committer: StarRocks2PcCommitter<T>, ddl: D,
    ) -> Self {
        let (db, tbl) = (database.into(), table.into());
        let tbl_ord = ((deterministic_hash64(format!("{db}.{tbl}").as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        committer.set_table_ord(tbl_ord);
        committer.transport_mut().set_dialect(dialect);
        Self {
            dialect, table_id: TableId::new(db, tbl), drop_policy: DropColumnPolicy::KeepNullable,
            target_schema: None, pk_columns: Vec::new(), has_unique_key: true, inspected_once: false,
            pending_epoch: None, pending_overwrite: false, epoch_txn_started: false,
            epoch_already_committed: false, epoch_rows_written: 0, committer, ddl, date_partition: None,
        }
    }

    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
    pub fn drop_policy(&self) -> DropColumnPolicy { self.drop_policy }
    pub fn with_date_partition(mut self, part: Option<OlapDatePartitionSpec>) -> Self { self.date_partition = part; self }

    pub fn target_schema(&self) -> Option<&SchemaRef> { self.target_schema.as_ref() }
    pub fn pk_columns(&self) -> &[String] { &self.pk_columns }
    pub fn committer(&self) -> &StarRocks2PcCommitter<T> { &self.committer }
    pub fn ddl(&self) -> &D { &self.ddl }

    fn sink_caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: self.has_unique_key,
            supports_upsert: self.has_unique_key,
            supports_delete_by_key: self.has_unique_key,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }

    fn refresh_live_schema_if_needed(&mut self) -> Result<(), LakehouseError> {
        if !self.inspected_once && self.target_schema.is_none() {
            self.inspected_once = true;
            if let Some((rows, key_model)) = self.ddl.describe_table_with_key_model(&self.table_id.namespace, &self.table_id.name)? {
                let spec = parse_olap_describe_table_with_meta(self.table_id.clone(), self.dialect, key_model, &rows)?;
                self.has_unique_key = !spec.pk_columns.is_empty();
                self.pk_columns = spec.pk_columns;
                self.target_schema = Some(spec.schema);
            } else if let Some(live) = self.ddl.inspect_existing_schema(&self.table_id.namespace, &self.table_id.name)? {
                self.target_schema = Some(live);
            }
        }
        Ok(())
    }

    fn apply_plan_internal(&mut self, plan: TableSchemaPlan) -> Result<bool, LakehouseError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(false),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let sql = render_olap_create_table_sql_with_partition(
                    self.dialect, &self.table_id.namespace, &self.table_id.name,
                    schema.as_ref(), &pk_columns, self.date_partition.as_ref(),
                )?;
                self.ddl.execute_ddl(&sql)?;
                self.has_unique_key = !pk_columns.is_empty();
                self.pk_columns = pk_columns;
                self.target_schema = Some(schema);
                Ok(true)
            }
            TableSchemaPlan::Evolve(actions) => {
                let fk: Vec<String> = if !self.pk_columns.is_empty() { Vec::new() } else {
                    self.target_schema.as_ref().and_then(|s| s.fields().iter().find(|f| crate::olap::olap_ddl::is_valid_olap_hash_or_key_field(f)).map(|f| f.name().clone())).into_iter().collect()
                };
                let keys = if self.pk_columns.is_empty() { &fk[..] } else { &self.pk_columns[..] };
                let stmts = render_olap_alter_table_sql_with_keys(self.dialect, &self.table_id.namespace, &self.table_id.name, self.target_schema.as_deref(), keys, &actions)?;
                for sql in &stmts { self.ddl.execute_ddl(sql)?; }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), &actions));
                Ok(true)
            }
        }
    }

    fn align_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, LakehouseError> {
        match &self.target_schema {
            Some(target) => align_record_batch(batch, target),
            None => Ok(batch.clone()),
        }
    }

    fn ensure_remote_txn_started(&mut self) -> Result<bool, ConnectorError> {
        if self.epoch_already_committed {
            return Ok(false);
        }
        if !self.epoch_txn_started {
            if self.pending_overwrite {
                return Err(ConnectorError::InvalidInput(format!(
                    "OlapTableSink '{}' 2PC cannot perform non-atomic OverwriteTable TRUNCATE with staged writes; use 0-row OverwriteTable for TRUNCATE or Upsert/Append",
                    self.table_id
                )));
            }
            let (label, epoch_id) = self
                .pending_epoch
                .clone()
                .ok_or_else(|| ConnectorError::InvalidInput("write_op called before begin_epoch".into()))?;
            self.epoch_already_committed = matches!(
                self.committer.begin_epoch_with_label(&label, epoch_id)?,
                BeginEpochOutcome::AlreadyCommitted
            );
            self.epoch_txn_started = true;
            if self.epoch_already_committed {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl<T: StarRocksTransport, D: OlapDdlExecutor> SinkSchemaAdmin for OlapTableSink<T, D> {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        if let Some((rows, key_model)) = self.ddl.describe_table_with_key_model(&table.namespace, &table.name)? {
            let spec = parse_olap_describe_table_with_meta(table.clone(), self.dialect, key_model, &rows)?;
            if table == &self.table_id {
                self.inspected_once = true;
                self.has_unique_key = !spec.pk_columns.is_empty();
                self.pk_columns = spec.pk_columns.clone();
                self.target_schema = Some(Arc::clone(&spec.schema));
            }
            return Ok(Some(spec));
        }
        if let Some(schema) = self.ddl.inspect_existing_schema(&table.namespace, &table.name)? {
            if table == &self.table_id {
                self.inspected_once = true;
                self.target_schema = Some(Arc::clone(&schema));
            }
            return Ok(Some(TableSpec::new(table.clone(), schema, self.pk_columns.clone())));
        }
        if table == &self.table_id {
            if let Some(ref schema) = self.target_schema {
                return Ok(Some(TableSpec::new(table.clone(), Arc::clone(schema), self.pk_columns.clone())));
            }
        }
        Ok(None)
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!(
                "OlapTableSink bound to '{}' cannot apply DDL to '{table}'",
                self.table_id
            )));
        }
        self.apply_plan_internal(plan.clone())?;
        Ok(())
    }
}

impl<T: StarRocksTransport, D: OlapDdlExecutor> TransactionalTableSink for OlapTableSink<T, D> {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(format!(
                "OlapTableSink '{}' does not support WriteMode::OverwritePartition",
                self.table_id
            )));
        }
        self.refresh_live_schema_if_needed()?;
        self.pending_epoch = Some((txn_label.to_string(), epoch_id));
        self.pending_overwrite = mode == WriteMode::OverwriteTable;
        self.epoch_txn_started = false;
        self.epoch_already_committed = false;
        self.epoch_rows_written = 0;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.pending_epoch.is_none() {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        }
        if self.epoch_already_committed {
            return Ok(0);
        }
        let check_mask = |mask: Option<&[bool]>, expected: usize| -> Result<(), ConnectorError> {
            if let Some(m) = mask {
                if m.len() != expected {
                    return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                }
                if m.iter().any(|&c| !c) {
                    return Err(ConnectorError::InvalidInput(format!(
                        "OlapTableSink '{}' does not support partial-column masks (supports_partial_column_update = false)",
                        self.table_id
                    )));
                }
            }
            Ok(())
        };
        let payload_batch: Option<RecordBatch> = match op {
            SinkWriteOp::OrderedChangelog(cb) => {
                if !self.has_unique_key {
                    return Err(ConnectorError::InvalidInput(format!(
                        "keyless DUPLICATE KEY OLAP table '{}' does not support __op OrderedChangelog",
                        self.table_id
                    )));
                }
                check_mask(cb.changed_cols_mask.as_deref(), cb.batch.payload.num_columns())?;
                build_ordered_op_batch(cb, self.target_schema.as_ref())?
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                if !self.has_unique_key {
                    return Err(ConnectorError::InvalidInput(format!(
                        "keyless DUPLICATE KEY OLAP table '{}' does not support Upsert",
                        self.table_id
                    )));
                }
                check_mask(changed_cols_mask, batch.num_columns())?;
                if batch.num_rows() == 0 { None } else { Some(self.align_batch(batch)?) }
            }
            SinkWriteOp::Append(batch) => {
                if batch.num_rows() == 0 { None } else { Some(self.align_batch(batch)?) }
            }
            SinkWriteOp::DeleteByKey(keys) => {
                if !self.has_unique_key {
                    return Err(ConnectorError::InvalidInput(format!(
                        "keyless DUPLICATE KEY OLAP table '{}' does not support DeleteByKey",
                        self.table_id
                    )));
                }
                if keys.num_rows() == 0 {
                    None
                } else {
                    Some(build_delete_by_key_op_batch(keys, self.target_schema.as_ref())?)
                }
            }
            SinkWriteOp::DeleteExactRows(_) | SinkWriteOp::OverwritePartition { .. } => {
                return Err(ConnectorError::InvalidInput(format!(
                    "OlapTableSink '{}' does not support exact keyless delete or partition overwrite",
                    self.table_id
                )));
            }
        };
        let Some(rb) = payload_batch else { return Ok(0); };
        if !self.ensure_remote_txn_started()? {
            return Ok(0);
        }
        let loaded = match self.committer.load_batch(&rb) {
            Ok(n) => n,
            Err(e) if self.date_partition.is_some() && is_missing_partition_error(&e.to_string()) => {
                let dp = self.date_partition.clone().expect("checked");
                for day in extract_batch_date_days(&rb, &dp.column)? {
                    let sql = render_olap_add_date_partition_sql(&self.table_id.namespace, &self.table_id.name, dp.granularity, day)?;
                    self.ddl.execute_ddl(&sql)?;
                }
                self.committer.load_batch(&rb)?
            }
            Err(e) => return Err(e.into()),
        };
        if loaded != rb.num_rows() as u64 {
            return Err(ConnectorError::Protocol(format!("OLAP load row count mismatch: loaded {loaded}, expected {}", rb.num_rows())));
        }
        self.epoch_rows_written = self.epoch_rows_written.saturating_add(loaded);
        Ok(loaded)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let payload = if self.epoch_already_committed {
            OlapPreparedPayload {
                label: txn_label.to_string(), txn_id: None, epoch_id,
                rows_loaded: 0, already_committed: true, noop: false, truncate_only: false,
            }
        } else if !self.epoch_txn_started {
            let trunc = std::mem::replace(&mut self.pending_overwrite, false);
            OlapPreparedPayload {
                label: txn_label.to_string(), txn_id: None, epoch_id,
                rows_loaded: 0, already_committed: false, noop: !trunc, truncate_only: trunc,
            }
        } else {
            if self.committer.state() == StarRocksTxnState::Prepared {
                if let Err(e) = self.committer.pre_commit() {
                    let combined = self.committer.abort_or_force_reset(e);
                    (self.epoch_txn_started, self.pending_epoch) = (false, None);
                    return Err(combined.into());
                }
            }
            OlapPreparedPayload {
                label: txn_label.to_string(), txn_id: self.committer.active_txn_id(), epoch_id,
                rows_loaded: self.epoch_rows_written, already_committed: false, noop: false, truncate_only: false,
            }
        };
        let bytes = serde_json::to_vec(&payload)
            .map_err(|e| ConnectorError::Protocol(format!("encode OlapPreparedPayload: {e}")))?;
        Ok(PreparedToken(bytes))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: OlapPreparedPayload = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(format!("decode OlapPreparedPayload: {e}")))?;
        self.pending_epoch = None;
        self.pending_overwrite = false;
        if p.already_committed {
            return Ok(SinkReceipt { sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if p.truncate_only {
            let sql = format!("TRUNCATE TABLE `{}`.`{}`", self.table_id.namespace.replace('`', "``"), self.table_id.name.replace('`', "``"));
            self.ddl.execute_ddl(&sql)?;
            return Ok(SinkReceipt { sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        if p.noop {
            return Ok(SinkReceipt { sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let txn_id = p.txn_id.ok_or_else(|| ConnectorError::Protocol("missing txn_id in OlapPreparedPayload".into()))?;
        self.committer.commit_prepared_label(&p.label, txn_id)?;
        Ok(SinkReceipt { sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id, physical_rows_written: p.rows_loaded, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.pending_epoch = None;
        self.pending_overwrite = false;
        self.epoch_txn_started = false;
        let txn_id = match token {
            Some(t) => serde_json::from_slice::<OlapPreparedPayload>(&t.0)
                .map_err(|e| ConnectorError::Protocol(format!("corrupt OlapPreparedPayload: {e}")))?
                .txn_id,
            None => None,
        };
        self.committer.abort_label(txn_label, txn_id)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::olap::starrocks::BeginTxnResponse;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};

    struct DummyTr;
    impl StarRocksTransport for DummyTr {
        fn begin(&mut self, _: &str) -> Result<BeginTxnResponse, LakehouseError> { Ok(BeginTxnResponse::Started { txn_id: 1 }) }
        fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> { Ok(b.num_rows() as u64) }
        fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    struct DummyDdl(Vec<String>);
    impl OlapDdlExecutor for DummyDdl {
        fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> { self.0.push(sql.to_string()); Ok(()) }
    }

    #[test]
    fn rejects_non_atomic_overwrite_table_and_partial_column_upsert_mask() {
        let mut sink = OlapTableSink::new(
            OlapDialect::StarRocks, "db", "t",
            StarRocks2PcCommitter::new(1, DummyTr), DummyDdl(Vec::new()),
        );
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, true),
            ])),
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![Some(2)]))],
        ).unwrap();
        assert!(!TransactionalTableSink::capabilities(&sink).supports_partial_column_update);
        sink.begin_epoch("lbl_ow", 1, WriteMode::OverwriteTable).unwrap();
        assert!(sink.write_op(SinkWriteOp::Append(&rb)).is_err(), "non-empty OverwriteTable must fail without truncating");
        assert!(sink.ddl().0.is_empty(), "must never run premature TRUNCATE in write_op");
        sink.abort_by_label("lbl_ow", None).unwrap();

        sink.begin_epoch("lbl_u", 2, WriteMode::Upsert).unwrap();
        assert!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err());
    }
}
