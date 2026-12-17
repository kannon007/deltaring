//! Unified StarRocks / Apache Doris table sink (`OlapTableSink`) implementing:
//! - [`SinkSchemaAdmin`] (`DESCRIBE` live reflection + online `ALTER TABLE`)
//! - [`TransactionalTableSink`] (lazy 2PC begin on non-empty load, zero-HashMap `__op` `OrderedChangelog`,
//!   `NOT NULL`-safe `DeleteByKey`, and 2PC `PreparedToken` post-restart recovery)
//! - [`LakehouseTableSink`] (ergonomic single-call epoch facade).

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, normalize_schema_identifiers, plan_sink_table_schema, CasePolicy,
    CommitGuarantee, ConnectorError, DropColumnPolicy, LakehouseTableSink, OlapDatePartitionSpec,
    PreparedToken, SinkCapabilities, SinkCommitReceipt, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
pub use crate::olap::olap_ddl::{
    arrow_type_to_olap_sql, extract_batch_date_days, field_to_olap_sql, is_missing_partition_error,
    render_olap_add_date_partition_sql, render_olap_alter_table_sql, render_olap_create_table_sql,
    render_olap_create_table_sql_with_partition, OlapDdlExecutor, OlapDialect,
};
use crate::olap::olap_reflect::{
    align_record_batch, build_delete_by_key_op_batch, build_ordered_op_batch,
    parse_olap_describe_table,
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
        Self {
            dialect, table_id: TableId::new(db, tbl), drop_policy: DropColumnPolicy::KeepNullable,
            target_schema: None, pk_columns: Vec::new(), has_unique_key: true, inspected_once: false,
            pending_epoch: None, pending_overwrite: false, epoch_txn_started: false,
            epoch_already_committed: false, epoch_rows_written: 0, committer, ddl, date_partition: None,
        }
    }

    pub fn with_drop_policy(mut self, policy: DropColumnPolicy) -> Self { self.drop_policy = policy; self }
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
            supports_partial_column_update: self.has_unique_key,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }

    fn refresh_live_schema_if_needed(&mut self) -> Result<(), LakehouseError> {
        if !self.inspected_once && self.target_schema.is_none() {
            self.inspected_once = true;
            if let Some(rows) = self.ddl.describe_table(&self.table_id.namespace, &self.table_id.name)? {
                let spec = parse_olap_describe_table(self.table_id.clone(), &rows)?;
                self.has_unique_key = !spec.pk_columns.is_empty();
                self.pk_columns = spec.pk_columns;
                self.target_schema = Some(spec.schema);
            } else if let Some(live) =
                self.ddl.inspect_existing_schema(&self.table_id.namespace, &self.table_id.name)?
            {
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
                let stmts = render_olap_alter_table_sql(
                    self.dialect, &self.table_id.namespace, &self.table_id.name,
                    self.target_schema.as_deref(), &actions,
                )?;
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
            if self.pending_overwrite {
                let sql = format!(
                    "TRUNCATE TABLE `{}`.`{}`",
                    self.table_id.namespace.replace('`', "``"),
                    self.table_id.name.replace('`', "``")
                );
                self.ddl.execute_ddl(&sql)?;
                self.pending_overwrite = false;
            }
        }
        Ok(true)
    }
}

impl<T: StarRocksTransport, D: OlapDdlExecutor> SinkSchemaAdmin for OlapTableSink<T, D> {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        if let Some(rows) = self.ddl.describe_table(&table.namespace, &table.name)? {
            let spec = parse_olap_describe_table(table.clone(), &rows)?;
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
        let payload_batch: Option<RecordBatch> = match op {
            SinkWriteOp::OrderedChangelog(cb) => {
                if !self.has_unique_key {
                    return Err(ConnectorError::InvalidInput(format!(
                        "keyless DUPLICATE KEY OLAP table '{}' does not support __op OrderedChangelog",
                        self.table_id
                    )));
                }
                build_ordered_op_batch(cb, self.target_schema.as_ref())?
            }
            SinkWriteOp::Upsert { batch, .. } => {
                if !self.has_unique_key {
                    return Err(ConnectorError::InvalidInput(format!(
                        "keyless DUPLICATE KEY OLAP table '{}' does not support Upsert",
                        self.table_id
                    )));
                }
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
                self.committer.pre_commit()?;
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
            return Ok(SinkReceipt {
                sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id,
                physical_rows_written: 0, skipped_duplicate: true,
            });
        }
        if p.truncate_only {
            let sql = format!(
                "TRUNCATE TABLE `{}`.`{}`",
                self.table_id.namespace.replace('`', "``"),
                self.table_id.name.replace('`', "``")
            );
            self.ddl.execute_ddl(&sql)?;
            return Ok(SinkReceipt {
                sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id,
                physical_rows_written: 0, skipped_duplicate: false,
            });
        }
        if p.noop {
            return Ok(SinkReceipt {
                sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id,
                physical_rows_written: 0, skipped_duplicate: false,
            });
        }
        let txn_id = p
            .txn_id
            .ok_or_else(|| ConnectorError::Protocol("missing txn_id in OlapPreparedPayload".into()))?;
        self.committer.commit_prepared_label(&p.label, txn_id)?;
        Ok(SinkReceipt {
            sink_kind: self.dialect.as_str(), epoch_or_version: p.epoch_id,
            physical_rows_written: p.rows_loaded, skipped_duplicate: false,
        })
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

impl<T: StarRocksTransport, D: OlapDdlExecutor> LakehouseTableSink for OlapTableSink<T, D> {
    fn sink_kind(&self) -> &'static str { self.dialect.as_str() }

    fn ensure_table_schema(&mut self, schema: &SchemaRef, pk_columns: &[String], _ts: i64) -> Result<bool, ConnectorError> {
        self.refresh_live_schema_if_needed()?;
        let ex_norm = self.target_schema.as_ref().map(|s| normalize_schema_identifiers(s, CasePolicy::Lowercase, false)).transpose()?;
        let in_norm = normalize_schema_identifiers(schema, CasePolicy::Lowercase, false)?;
        let pks_lc: Vec<String> = pk_columns.iter().map(|k| k.to_ascii_lowercase()).collect();
        let plan = plan_sink_table_schema(ex_norm.as_deref(), in_norm.as_ref(), &pks_lc, self.drop_policy, false)?;
        Ok(self.apply_plan_internal(plan)?)
    }

    fn write_epoch(&mut self, epoch_id: u64, ts: i64, batches: &[RecordBatch], pk_columns: &[String]) -> Result<SinkCommitReceipt, ConnectorError> {
        let mut schema_changed = false;
        if let Some(first) = batches.first() {
            schema_changed = self.ensure_table_schema(&first.schema(), pk_columns, ts)?;
        }
        if batches.iter().map(RecordBatch::num_rows).sum::<usize>() == 0 {
            return Ok(SinkCommitReceipt { sink_kind: self.sink_kind(), version_or_epoch: epoch_id, rows_written: 0, schema_changed });
        }
        let aligned: Vec<RecordBatch> = batches.iter().map(|b| self.align_batch(b)).collect::<Result<_, _>>()?;
        let receipt = self.committer.commit_epoch_batches(epoch_id, &aligned)?;
        Ok(SinkCommitReceipt {
            sink_kind: self.sink_kind(),
            version_or_epoch: receipt.epoch_id,
            rows_written: if receipt.skipped_duplicate { 0 } else { receipt.rows_loaded },
            schema_changed,
        })
    }
}
