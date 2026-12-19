//! Native Pure Safe-Rust ClickHouse Transactional Sink (`clickhouse::sink`).
//!
//! Implements [`SinkSchemaAdmin`] + [`TransactionalTableSink`] (`CommitGuarantee::IdempotentReplay`):
//! - Direct zero-HashMap DBSP Z-set `+1 / -1` -> `CollapsingMergeTree(sign)` &
//!   `VersionedCollapsingMergeTree(sign, version)` (`Int8` Sign column!)
//! - Versioned `ReplacingMergeTree(_version, _is_deleted)` writes
//! - `FORMAT ArrowStream` + `insert_deduplicate=1&insert_deduplication_token=<txn_label>`
//! - Online `CREATE TABLE` (`SETTINGS non_replicated_deduplication_window = 1000`) & `ALTER TABLE`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt32Array, UInt64Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, DropColumnPolicy,
    PreparedToken, RowKind, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};

use crate::clickhouse::ddl::{
    inspect_clickhouse_table, render_clickhouse_alter_table_sql,
    render_clickhouse_create_table_sql, table_info_to_spec,
};
use crate::clickhouse::{
    ClickHouseEngine, ClickHouseHttpClient, ClickHouseStreamIngestConfig, ClickHouseStreamIngester,
};
use crate::error::LakehouseError;

#[derive(Serialize, Deserialize)]
struct ClickHousePreparedPayload {
    txn_label: String,
    epoch_id: u64,
    noop: bool,
    truncate_before_insert: bool,
}

#[derive(Debug)]
pub struct ClickHouseSink {
    client: ClickHouseHttpClient,
    table_id: TableId,
    pk_columns: Vec<String>,
    engine: ClickHouseEngine,
    order_by: Vec<String>,
    non_replicated_dedup_window: u64,
    drop_policy: DropColumnPolicy,
    target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>,
    staged_batches: Vec<RecordBatch>,
    prepared_batches: Option<(u64, Vec<RecordBatch>)>,
    row_seq: u64,
    ingester: ClickHouseStreamIngester,
}

impl ClickHouseSink {
    pub fn new(client: ClickHouseHttpClient, table_id: TableId, pk_columns: Vec<String>, engine: ClickHouseEngine) -> Self {
        Self {
            client, table_id, pk_columns, engine, order_by: Vec::new(),
            non_replicated_dedup_window: 1_000, drop_policy: DropColumnPolicy::KeepNullable,
            target_schema: None, active_epoch: None, staged_batches: Vec::new(),
            prepared_batches: None, row_seq: 1,
            ingester: ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig::default()),
        }
    }

    pub fn with_order_by(mut self, cols: Vec<String>) -> Self { self.order_by = cols; self }
    pub fn with_non_replicated_dedup_window(mut self, w: u64) -> Self { self.non_replicated_dedup_window = w; self }
    pub fn with_drop_policy(mut self, p: DropColumnPolicy) -> Self { self.drop_policy = p; self }
    pub fn client_mut(&mut self) -> &mut ClickHouseHttpClient { &mut self.client }

    fn sink_caps(&self) -> SinkCapabilities {
        let ordered = self.engine.is_ordered_changelog();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: ordered,
            supports_upsert: ordered,
            supports_delete_by_key: ordered,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn next_version_slice(&mut self, epoch_id: u64, count: usize) -> Vec<u64> {
        let base = epoch_id.wrapping_shl(20);
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(base | (self.row_seq & 0xF_FFFF));
            self.row_seq = self.row_seq.saturating_add(1);
        }
        out
    }

    /// Direct Zero-HashMap DBSP Z-set `+1 / -1` -> ClickHouse `CollapsingMergeTree` /
    /// `VersionedCollapsingMergeTree` / `ReplacingMergeTree` columnar transform!
    fn lower_ordered_changelog(
        &mut self,
        cb: &ChangelogBatch,
        epoch_id: u64,
    ) -> Result<Option<RecordBatch>, LakehouseError> {
        let src = &cb.batch.payload;
        let nrows = src.num_rows();
        if nrows == 0 {
            return Ok(None);
        }

        let op_col_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
        let op_arr = op_col_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
        let mut keep_idx: Vec<u32> = Vec::with_capacity(nrows);
        let mut signs: Vec<i8> = Vec::with_capacity(nrows);
        let mut is_del_flags: Vec<u8> = Vec::with_capacity(nrows);

        for r in 0..nrows {
            if !cb.batch.is_row_valid(r) { continue; }
            let z_sign: i8 = if let Some(ref zw) = cb.batch.z_weights {
                if zw[r] > 0 { 1 } else if zw[r] < 0 { -1 } else { 0 }
            } else if let Some(ref kinds) = cb.row_kinds {
                match kinds[r] {
                    k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1,
                    k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1,
                    _ => 0,
                }
            } else if let Some(arr) = op_arr {
                if arr.value(r) == 1 { -1 } else { 1 }
            } else { 1 };
            if z_sign == 0 { continue; }
            match &self.engine {
                ClickHouseEngine::ReplacingMergeTree { .. } => {
                    let rk = cb.row_kinds.as_ref().map(|k| k[r]);
                    if rk == Some(RowKind::UpdateBefore as u8) { continue; }
                    keep_idx.push(r as u32);
                    signs.push(z_sign);
                    is_del_flags.push(if z_sign < 0 || rk == Some(RowKind::Delete as u8) { 1 } else { 0 });
                }
                _ => { keep_idx.push(r as u32); signs.push(z_sign); }
            }
        }
        if keep_idx.is_empty() { return Ok(None); }
        let base_src = match op_col_idx {
            Some(drop_i) => {
                let keep_cols: Vec<usize> = (0..src.num_columns()).filter(|&i| i != drop_i).collect();
                src.project(&keep_cols)?
            }
            None => src.clone(),
        };
        let filtered = if keep_idx.len() == nrows {
            base_src
        } else {
            take_record_batch(&base_src, &UInt32Array::from(keep_idx))?
        };
        let n = filtered.num_rows();
        match self.engine.clone() {
            ClickHouseEngine::MergeTree => Ok(Some(filtered)),
            ClickHouseEngine::CollapsingMergeTree { sign_column } => {
                append_columns(&filtered, vec![(sign_column, DataType::Int8, Arc::new(Int8Array::from(signs)))])
                    .map(Some)
            }
            ClickHouseEngine::VersionedCollapsingMergeTree { sign_column, version_column } => {
                self.apply_versioned_collapsing(&filtered, epoch_id, sign_column, version_column, signs)
            }
            ClickHouseEngine::ReplacingMergeTree { version_column, is_deleted_column } => {
                let vers = self.next_version_slice(epoch_id, n);
                append_columns(
                    &filtered,
                    vec![
                        (version_column, DataType::UInt64, Arc::new(UInt64Array::from(vers))),
                        (is_deleted_column, DataType::UInt8, Arc::new(UInt8Array::from(is_del_flags))),
                    ],
                )
                .map(Some)
            }
        }
    }

    fn wrap_positive_or_delete_batch(
        &mut self,
        batch: &RecordBatch,
        epoch_id: u64,
        is_delete: bool,
    ) -> Result<Option<RecordBatch>, LakehouseError> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let sign_val = if is_delete { -1i8 } else { 1i8 };
        match self.engine.clone() {
            ClickHouseEngine::MergeTree => Ok(Some(batch.clone())),
            ClickHouseEngine::CollapsingMergeTree { sign_column } => append_columns(
                batch,
                vec![(sign_column, DataType::Int8, Arc::new(Int8Array::from(vec![sign_val; n])))],
            )
            .map(Some),
            ClickHouseEngine::VersionedCollapsingMergeTree { sign_column, version_column } => {
                self.apply_versioned_collapsing(batch, epoch_id, sign_column, version_column, vec![sign_val; n])
            }
            ClickHouseEngine::ReplacingMergeTree { version_column, is_deleted_column } => {
                let vers = self.next_version_slice(epoch_id, n);
                let del_v = u8::from(is_delete);
                append_columns(
                    batch,
                    vec![
                        (version_column, DataType::UInt64, Arc::new(UInt64Array::from(vers))),
                        (is_deleted_column, DataType::UInt8, Arc::new(UInt8Array::from(vec![del_v; n]))),
                    ],
                )
                .map(Some)
            }
        }
    }

    fn apply_versioned_collapsing(
        &mut self,
        batch: &RecordBatch,
        epoch_id: u64,
        sign_column: String,
        version_column: String,
        signs: Vec<i8>,
    ) -> Result<Option<RecordBatch>, LakehouseError> {
        if batch.schema().index_of(&version_column).is_ok() {
            return append_columns(
                batch,
                vec![(sign_column, DataType::Int8, Arc::new(Int8Array::from(signs)))],
            )
            .map(Some);
        }
        if signs.iter().any(|&s| s < 0) {
            return Err(LakehouseError::InvalidInput(format!(
                "VersionedCollapsingMergeTree requires input version column '{version_column}' for -1 retractions so ClickHouse collapses matching (sorting_key, version) pairs (or use CollapsingMergeTree)"
            )));
        }
        let vers = self.next_version_slice(epoch_id, batch.num_rows());
        append_columns(
            batch,
            vec![
                (sign_column, DataType::Int8, Arc::new(Int8Array::from(signs))),
                (version_column, DataType::UInt64, Arc::new(UInt64Array::from(vers))),
            ],
        )
        .map(Some)
    }
}

fn append_columns(
    base: &RecordBatch,
    extras: Vec<(String, DataType, ArrayRef)>,
) -> Result<RecordBatch, LakehouseError> {
    let mut fields: Vec<Arc<Field>> = base.schema().fields().iter().cloned().collect();
    let mut cols: Vec<ArrayRef> = base.columns().to_vec();
    for (name, dt, arr) in extras {
        if let Ok(pos) = base.schema().index_of(&name) {
            cols[pos] = arr;
            fields[pos] = Arc::new(Field::new(&name, dt, false));
        } else {
            fields.push(Arc::new(Field::new(&name, dt, false)));
            cols.push(arr);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

impl SinkSchemaAdmin for ClickHouseSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let hidden = self.engine.internal_column_names();
        let Some(info) = inspect_clickhouse_table(&mut self.client, &table.namespace, &table.name, &hidden)? else {
            return Ok(None);
        };
        if table == &self.table_id {
            self.target_schema = Some(Arc::clone(&info.schema));
            if self.pk_columns.is_empty() {
                self.pk_columns = info.pk_columns.clone();
            }
        }
        Ok(Some(table_info_to_spec(&info)))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput("ClickHouseSink table mismatch".into()));
        }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let eff_pks = if pk_columns.is_empty() { self.pk_columns.clone() } else { pk_columns.clone() };
                let sql = render_clickhouse_create_table_sql(
                    &table.namespace, &table.name, schema.as_ref(), &eff_pks,
                    &self.engine, &self.order_by, self.non_replicated_dedup_window,
                )?;
                self.client.execute(&sql)?;
                self.pk_columns = eff_pks;
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let stmts = render_clickhouse_alter_table_sql(
                    &table.namespace, &table.name, self.target_schema.as_deref(), actions,
                )?;
                for sql in &stmts {
                    self.client.execute(sql)?;
                }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for ClickHouseSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_batches.clear();
        self.prepared_batches = None;
        self.row_seq = 1;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let Some((_, epoch_id, _)) = self.active_epoch.as_ref() else {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        };
        let eid = *epoch_id;
        let built = match op {
            SinkWriteOp::OrderedChangelog(cb) => self.lower_ordered_changelog(cb, eid)?,
            SinkWriteOp::Append(b) | SinkWriteOp::Upsert { batch: b, .. } => {
                self.wrap_positive_or_delete_batch(b, eid, false)?
            }
            SinkWriteOp::DeleteByKey(k) => self.wrap_positive_or_delete_batch(k, eid, true)?,
            _ => return Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for ClickHouse".into())),
        };
        let Some(rb) = built else { return Ok(0); };
        let rows = rb.num_rows() as u64;
        self.staged_batches.push(rb);
        Ok(rows)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let batches = std::mem::take(&mut self.staged_batches);
        let trunc = mode == WriteMode::OverwriteTable;
        let noop = batches.is_empty() && !trunc;
        self.prepared_batches = Some((epoch_id, batches));
        let payload = ClickHousePreparedPayload {
            txn_label: txn_label.to_string(),
            epoch_id,
            noop,
            truncate_before_insert: trunc,
        };
        Ok(PreparedToken(
            serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        ))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: ClickHousePreparedPayload = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        self.active_epoch = None;
        if p.noop {
            self.prepared_batches = None;
            return Ok(SinkReceipt {
                sink_kind: "clickhouse", epoch_or_version: p.epoch_id,
                physical_rows_written: 0, skipped_duplicate: false,
            });
        }
        if p.truncate_before_insert {
            let sql = format!(
                "TRUNCATE TABLE IF EXISTS `{}`.`{}`",
                self.table_id.namespace.replace('`', "``"),
                self.table_id.name.replace('`', "``")
            );
            self.client.execute(&sql)?;
        }
        let (_, batches) = self.prepared_batches.take().ok_or_else(|| {
            ConnectorError::Transport("ClickHouse staged batches missing; replay epoch".into())
        })?;
        let total_rows = self.ingester.ingest_batches(
            &mut self.client,
            &self.table_id.namespace,
            &self.table_id.name,
            &batches,
            Some(&p.txn_label),
        )?;
        Ok(SinkReceipt {
            sink_kind: "clickhouse",
            epoch_or_version: p.epoch_id,
            physical_rows_written: total_rows,
            skipped_duplicate: false,
        })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_batches.clear(); self.prepared_batches = None; Ok(())
    }
}
