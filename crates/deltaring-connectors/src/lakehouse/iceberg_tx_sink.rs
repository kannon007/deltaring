//! Table-Scoped Transactional Apache Iceberg v2 Sink (`IcebergTransactionalSink`).
//!
//! Implements [`SinkSchemaAdmin`] and [`TransactionalTableSink`] (`CommitGuarantee::AtomicCas`),
//! supporting idempotent `Append`, ordered intra-epoch folded Merge-on-Read `Upsert`, and `DeleteByKey`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_delete::{iceberg_schema_to_arrow, IcebergEqualityCommitRequest};
use crate::lakehouse::iceberg_meta::{align_batch_to_schema, unify_arrow_fields};
use crate::lakehouse::iceberg_model::IcebergCommitRequest;
use crate::lakehouse::iceberg_stats::normalize_batch_for_iceberg;
use crate::lakehouse::iceberg_v2::LocalIcebergV2Committer;

#[derive(Serialize, Deserialize)]
struct IcebergTokenPayload { label: String, epoch_id: u64, noop: bool }

#[derive(Clone, Debug)]
pub(crate) enum StagedIcebergOp { Append(RecordBatch), Upsert(RecordBatch), DeleteKeys(RecordBatch) }

enum KeyFoldState { LiveData(u32), DeletedKey(u32) }

/// Folds ordered intra-epoch `Append / Upsert / DeleteKeys` operations by `pk_columns` so that
/// within one Iceberg v2 snapshot (`sequence_number = S`), `DataFile(seq = S)` contains at most
/// one row per unique PK and never contains keys deleted later in the same epoch.
pub(crate) fn fold_ordered_keyed_ops(
    ops: &[StagedIcebergOp],
    pk_columns: &[String],
) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>), LakehouseError> {
    let mut norm_data = Vec::new();
    let mut norm_del = Vec::new();
    let mut timeline: Vec<(bool, usize)> = Vec::with_capacity(ops.len());

    for op in ops {
        match op {
            StagedIcebergOp::Append(b) | StagedIcebergOp::Upsert(b) if b.num_rows() > 0 => {
                let idx = norm_data.len();
                norm_data.push(normalize_batch_for_iceberg(b)?);
                timeline.push((true, idx));
            }
            StagedIcebergOp::DeleteKeys(k) if k.num_rows() > 0 => {
                let idx = norm_del.len();
                norm_del.push(normalize_batch_for_iceberg(k)?);
                timeline.push((false, idx));
            }
            _ => {}
        }
    }
    if norm_data.is_empty() {
        return Ok((Vec::new(), norm_del));
    }

    let unified = unify_arrow_fields(&norm_data)?;
    let data_schema = Arc::new(Schema::new(
        unified.into_iter().map(|(n, dt, null)| Field::new(n, dt, null)).collect::<Vec<_>>(),
    ));
    let mut pk_fields = Vec::with_capacity(pk_columns.len());
    let mut sort_fields = Vec::with_capacity(pk_columns.len());
    let mut data_pk_idx = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let i = data_schema
            .index_of(pk)
            .map_err(|_| LakehouseError::InvalidInput(format!("PK column '{pk}' missing in data")))?;
        let f = data_schema.field(i);
        pk_fields.push(f.clone());
        sort_fields.push(SortField::new(f.data_type().clone()));
        data_pk_idx.push(i);
    }
    let pk_schema = Arc::new(Schema::new(pk_fields));
    let conv = RowConverter::new(sort_fields)?;

    let aligned_data: Vec<RecordBatch> =
        norm_data.iter().map(|b| align_batch_to_schema(b, &data_schema)).collect::<Result<_, _>>()?;
    let combined_data = concat_batches(&data_schema, &aligned_data)?;

    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut aligned_del = Vec::with_capacity(norm_del.len());
    for db in &norm_del {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(pk_schema.fields().len());
        for pf in pk_schema.fields() {
            let idx = db.schema().index_of(pf.name()).map_err(|_| {
                LakehouseError::InvalidInput(format!("delete key '{}' missing", pf.name()))
            })?;
            let c = db.column(idx);
            cols.push(if c.data_type() == pf.data_type() {
                Arc::clone(c)
            } else {
                cast_with_options(c, pf.data_type(), &cast_opts)?
            });
        }
        aligned_del.push(RecordBatch::try_new(Arc::clone(&pk_schema), cols)?);
    }
    let combined_del = if aligned_del.is_empty() {
        None
    } else {
        Some(concat_batches(&pk_schema, &aligned_del)?)
    };

    let mut data_offsets = Vec::with_capacity(aligned_data.len());
    let mut acc = 0u32;
    for b in &aligned_data {
        data_offsets.push((acc, b.num_rows() as u32));
        acc += b.num_rows() as u32;
    }
    let mut del_offsets = Vec::with_capacity(aligned_del.len());
    let mut d_acc = 0u32;
    for b in &aligned_del {
        del_offsets.push((d_acc, b.num_rows() as u32));
        d_acc += b.num_rows() as u32;
    }

    let data_pk_cols: Vec<ArrayRef> =
        data_pk_idx.iter().map(|&i| Arc::clone(combined_data.column(i))).collect();
    let data_rows = conv.convert_columns(&data_pk_cols)?;
    let del_rows = combined_del
        .as_ref()
        .map(|cd| conv.convert_columns(cd.columns()))
        .transpose()?;

    let mut state: BTreeMap<Vec<u8>, KeyFoldState> = BTreeMap::new();
    for &(is_data, batch_idx) in &timeline {
        if is_data {
            let (off, len) = data_offsets[batch_idx];
            for r in off..off + len {
                state.insert(data_rows.row(r as usize).as_ref().to_vec(), KeyFoldState::LiveData(r));
            }
        } else if let Some(ref dr) = del_rows {
            let (off, len) = del_offsets[batch_idx];
            for r in off..off + len {
                state.insert(dr.row(r as usize).as_ref().to_vec(), KeyFoldState::DeletedKey(r));
            }
        }
    }

    let mut live_idx = Vec::new();
    let mut del_idx = Vec::new();
    for outcome in state.into_values() {
        match outcome {
            KeyFoldState::LiveData(r) => live_idx.push(r),
            KeyFoldState::DeletedKey(r) => del_idx.push(r),
        }
    }
    live_idx.sort_unstable();
    del_idx.sort_unstable();

    let out_data = if live_idx.is_empty() {
        Vec::new()
    } else {
        vec![take_record_batch(&combined_data, &UInt32Array::from(live_idx))?]
    };
    let out_del = match (combined_del, del_idx.is_empty()) {
        (Some(cd), false) => vec![take_record_batch(&cd, &UInt32Array::from(del_idx))?],
        _ => Vec::new(),
    };
    Ok((out_data, out_del))
}

#[derive(Debug)]
pub struct IcebergTransactionalSink {
    table_id: TableId, pk_columns: Vec<String>, committed_at_ms: i64,
    committer: LocalIcebergV2Committer, active_epoch: Option<u64>, active_mode: WriteMode,
    staged_ops: Vec<StagedIcebergOp>, prepared_epoch: Option<(u64, WriteMode, Vec<StagedIcebergOp>)>,
    last_noop_epoch: Option<u64>,
}

impl IcebergTransactionalSink {
    pub fn new(table_id: TableId, pk_columns: Vec<String>, committer: LocalIcebergV2Committer) -> Self {
        Self {
            table_id, pk_columns, committed_at_ms: 0, committer, active_epoch: None,
            active_mode: WriteMode::Append, staged_ops: Vec::new(), prepared_epoch: None, last_noop_epoch: None,
        }
    }

    pub fn set_commit_timestamp_ms(&mut self, ts_ms: i64) { self.committed_at_ms = ts_ms; }
    pub fn committer(&self) -> &LocalIcebergV2Committer { &self.committer }
    pub fn committer_mut(&mut self) -> &mut LocalIcebergV2Committer { &mut self.committer }

    fn check_table(&self, table: &TableId) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!(
                "IcebergTransactionalSink bound to '{}' cannot operate on '{table}'",
                self.table_id
            )));
        }
        Ok(())
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let keyed = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas,
            accepts_ordered_op_stream: false,
            supports_upsert: keyed,
            supports_delete_by_key: keyed,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for IcebergTransactionalSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        self.check_table(table)?;
        let Some(meta) = self.committer.current_metadata() else { return Ok(None); };
        let Some(active) = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id) else {
            return Ok(None);
        };
        Ok(Some(TableSpec::new(table.clone(), iceberg_schema_to_arrow(active)?, self.pk_columns.clone())))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        self.check_table(table)?;
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.pk_columns = pk_columns.clone();
                self.committer.ensure_schema(schema.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let cur = match self.committer.current_metadata() {
                    Some(m) => {
                        let act = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).ok_or_else(|| {
                            ConnectorError::Protocol(format!("Iceberg metadata missing current_schema_id {}", m.current_schema_id))
                        })?;
                        Some(iceberg_schema_to_arrow(act)?)
                    }
                    None => None,
                };
                let next = apply_evolutions_to_schema(cur.as_deref(), actions);
                self.committer.ensure_schema(next.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for IcebergTransactionalSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, _txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some(epoch_id);
        self.active_mode = mode;
        self.staged_ops.clear();
        self.prepared_epoch = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedIcebergOp::Append(b.clone())); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                if self.pk_columns.is_empty() {
                    return Err(ConnectorError::InvalidInput("keyless Iceberg table cannot Upsert".into()));
                }
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedIcebergOp::Upsert(batch.clone())); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                if self.pk_columns.is_empty() {
                    return Err(ConnectorError::InvalidInput("keyless Iceberg table cannot DeleteByKey".into()));
                }
                let n = keys.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedIcebergOp::DeleteKeys(keys.clone())); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for Iceberg v2".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let ops = std::mem::take(&mut self.staged_ops);
        let mode = self.active_mode.clone();
        let noop = ops.is_empty() && mode != WriteMode::OverwriteTable;
        self.prepared_epoch = Some((epoch_id, mode, ops));
        let payload = IcebergTokenPayload { label: txn_label.to_string(), epoch_id, noop };
        Ok(PreparedToken(
            serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        ))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: IcebergTokenPayload =
            serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        self.active_epoch = None;
        if self.committer.find_epoch_snapshot(p.epoch_id).is_some() {
            self.prepared_epoch = None;
            return Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: self.committer.current_version(),
                physical_rows_written: 0,
                skipped_duplicate: true,
            });
        }
        if p.noop {
            self.prepared_epoch = None;
            let dup = self.last_noop_epoch == Some(p.epoch_id);
            self.last_noop_epoch = Some(p.epoch_id);
            return Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: self.committer.current_version(),
                physical_rows_written: 0,
                skipped_duplicate: dup,
            });
        }
        let Some((staged_eid, mode, ops)) = self.prepared_epoch.take() else {
            return Err(ConnectorError::Transport(format!(
                "Iceberg staged epoch {} ('{}') missing after crash; replay epoch",
                p.epoch_id, p.label
            )));
        };
        if staged_eid != p.epoch_id {
            return Err(ConnectorError::InvalidInput("Iceberg commit_epoch ID mismatch".into()));
        }
        if mode == WriteMode::OverwriteTable {
            let batches = if !self.pk_columns.is_empty() && ops.iter().any(|o| !matches!(o, StagedIcebergOp::Append(_))) {
                fold_ordered_keyed_ops(&ops, &self.pk_columns)?.0
            } else {
                ops.into_iter().filter_map(|o| match o {
                    StagedIcebergOp::Append(b) | StagedIcebergOp::Upsert(b) => Some(b),
                    StagedIcebergOp::DeleteKeys(_) => None,
                }).collect()
            };
            let (ver, rows, dup) = self.committer.commit_overwrite_epoch(p.epoch_id, self.committed_at_ms, &batches)?;
            return Ok(SinkReceipt { sink_kind: "iceberg-v2", epoch_or_version: ver, physical_rows_written: rows, skipped_duplicate: dup });
        }
        let has_keyed = ops.iter().any(|o| matches!(o, StagedIcebergOp::Upsert(_) | StagedIcebergOp::DeleteKeys(_)));
        if has_keyed {
            let (folded_upserts, folded_deletes) = fold_ordered_keyed_ops(&ops, &self.pk_columns)?;
            let rec = self.committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
                epoch_id: p.epoch_id,
                committed_at_ms: self.committed_at_ms,
                upsert_batches: &folded_upserts,
                delete_key_batches: &folded_deletes,
                equality_columns: &self.pk_columns,
            })?;
            Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: rec.metadata_version,
                physical_rows_written: rec.added_data_records + rec.added_equality_deletes,
                skipped_duplicate: rec.skipped_duplicate,
            })
        } else {
            let appends: Vec<RecordBatch> = ops.into_iter().filter_map(|o| match o { StagedIcebergOp::Append(b) => Some(b), _ => None }).collect();
            let rec = self.committer.commit_epoch(&IcebergCommitRequest {
                epoch_id: p.epoch_id,
                committed_at_ms: self.committed_at_ms,
                batches: &appends,
            })?;
            Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: rec.metadata_version,
                physical_rows_written: rec.added_records,
                skipped_duplicate: false,
            })
        }
    }

    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None;
        self.staged_ops.clear();
        self.prepared_epoch = None;
        Ok(())
    }
}
