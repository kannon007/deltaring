//! Intra-Epoch Keyed Operation Folding & Overwrite/Convenience Helpers for
//! [`SyncIcebergV2Committer`] (`deltaring-connectors::lakehouse::iceberg_fold`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_ring::ParquetFloatEncoding;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::encode_manifest_list;
use crate::lakehouse::iceberg_backend::SyncIcebergV2Committer;
use crate::lakehouse::iceberg_backend_stage::{
    put_immutable_files_parallel, MonotonicPkUpdate, PreparedBackendOutcome,
    StagedIcebergBackendCommit,
};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, deterministic_uuid, hash_commit_artifact, prepare_iceberg_commit,
    unify_arrow_fields,
};
use crate::lakehouse::iceberg_model::{
    default_sort_orders, IcebergCommitReceipt, IcebergCommitRequest, IcebergMetadataLogEntry,
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, TableMetadataV2,
};
use crate::lakehouse::iceberg_stats::normalize_batch_for_iceberg;

#[derive(Clone, Debug)]
pub(crate) enum StagedIcebergOp {
    Append(RecordBatch),
    Upsert(RecordBatch),
    DeleteKeys(RecordBatch),
}

enum KeyFoldState {
    LiveData(u32),
    DeletedKey(u32),
}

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

    let aligned_data: Vec<RecordBatch> = norm_data
        .iter()
        .map(|b| align_batch_to_schema(b, &data_schema))
        .collect::<Result<_, _>>()?;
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

pub(crate) fn collect_overwrite_batches(
    ops: Vec<StagedIcebergOp>,
    pk_columns: &[String],
) -> Result<Vec<RecordBatch>, LakehouseError> {
    if !pk_columns.is_empty() && ops.iter().any(|o| !matches!(o, StagedIcebergOp::Append(_))) {
        Ok(fold_ordered_keyed_ops(&ops, pk_columns)?.0)
    } else {
        Ok(ops
            .into_iter()
            .filter_map(|o| match o {
                StagedIcebergOp::Append(b) | StagedIcebergOp::Upsert(b) => Some(b),
                StagedIcebergOp::DeleteKeys(_) => None,
            })
            .collect())
    }
}

impl SyncIcebergV2Committer {
    pub fn with_float_encoding(mut self, encoding: ParquetFloatEncoding) -> Self {
        self.float_encoding = encoding;
        self
    }

    pub fn float_encoding(&self) -> ParquetFloatEncoding {
        self.float_encoding
    }

    /// Convenience wrapper committing an [`IcebergCommitRequest`] atomically over `SyncObjectBackend`.
    pub fn commit_epoch(
        &mut self,
        req: &IcebergCommitRequest<'_>,
    ) -> Result<IcebergCommitReceipt, LakehouseError> {
        self.commit_append_batches(req.epoch_id, req.committed_at_ms, req.batches)
    }

    /// Stages a full-table Iceberg v2 `overwrite` snapshot replacing all active manifests
    /// (supports both non-empty replacement batches and 0-row `TRUNCATE` / empty `OverwriteTable`).
    pub(crate) fn prepare_overwrite_epoch(
        &self,
        epoch_id: u64,
        committed_at_ms: i64,
        batches: &[RecordBatch],
    ) -> Result<PreparedBackendOutcome, LakehouseError> {
        if self.find_epoch_snapshot(epoch_id).is_some() {
            return Ok(PreparedBackendOutcome::AlreadyCommitted { version: self.current_version() });
        }
        let non_empty: Vec<RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).cloned().collect();
        if !non_empty.is_empty() {
            let req = IcebergCommitRequest { epoch_id, committed_at_ms, batches: &non_empty };
            let mut prepared = prepare_iceberg_commit(
                &self.state.table_name, &self.state.location, self.state.current_version,
                self.state.current_metadata.as_ref(), &[], &req, self.float_encoding,
            )?;
            if let Some(snap) = prepared.metadata.snapshots.last_mut() {
                snap.summary.insert("operation".into(), "overwrite".into());
                snap.summary.insert("total-data-files".into(), "1".into());
                snap.summary.insert("total-delete-files".into(), "0".into());
                snap.summary.insert("total-records".into(), prepared.receipt.added_records.to_string());
                snap.summary.insert("total-equality-deletes".into(), "0".into());
                snap.summary.insert("total-files-size".into(), prepared.receipt.added_file_size_bytes.to_string());
            }
            prepared.metadata_json = serde_json::to_vec_pretty(&prepared.metadata)?;
            let uploads = [
                (prepared.data_rel_path.as_str(), prepared.parquet_bytes.as_slice()),
                (prepared.manifest_file_rel_path.as_str(), prepared.manifest_file_avro.as_slice()),
                (prepared.manifest_list_rel_path.as_str(), prepared.manifest_list_avro.as_slice()),
            ];
            put_immutable_files_parallel(self.backend.as_ref(), &uploads)?;
            let written_rels = vec![
                prepared.data_rel_path.clone(),
                prepared.manifest_file_rel_path.clone(),
                prepared.manifest_list_rel_path.clone(),
            ];
            return Ok(PreparedBackendOutcome::Staged(Box::new(StagedIcebergBackendCommit {
                next_version: prepared.next_version,
                snapshot_id: prepared.receipt.snapshot_id,
                sequence_number: prepared.receipt.sequence_number,
                metadata_rel_path: prepared.metadata_rel_path,
                metadata_json: prepared.metadata_json,
                metadata: prepared.metadata,
                active_manifests: prepared.active_manifests,
                added_records: prepared.receipt.added_records,
                added_bytes: prepared.receipt.added_file_size_bytes,
                first_data_rel: prepared.data_rel_path,
                manifest_file_rel: prepared.manifest_file_rel_path,
                manifest_list_rel: prepared.manifest_list_rel_path,
                written_rels,
                next_monotonic_pk: MonotonicPkUpdate::Disable,
            })));
        }

        let prev = self.state.current_metadata.as_ref();
        let next_v = self.state.current_version + 1;
        let seq = prev.map_or(1, |m| m.last_sequence_number + 1);
        let trimmed_loc = self.state.location.trim_end_matches('/').to_string();
        let table_uuid = prev.map_or_else(
            || deterministic_uuid(&self.state.table_name, &self.state.location),
            |m| m.table_uuid.clone(),
        );
        let parent_sid = prev.and_then(|m| m.current_snapshot_id);
        let mut snap_id = (hash_commit_artifact(b"ovw:", &table_uuid, seq, epoch_id as i64, &[]) & (i64::MAX as u64)) as i64;
        if snap_id == 0 || Some(snap_id) == parent_sid {
            snap_id = snap_id.saturating_add(1);
        }
        let ml_avro = encode_manifest_list(&[], snap_id, parent_sid, seq);
        let ml_hash = hash_commit_artifact(b"ml:", &table_uuid, seq, snap_id, &ml_avro);
        let ml_rel = format!("metadata/snap-{snap_id}-1-{ml_hash:016x}.avro");
        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        self.backend.put(&ml_rel, &ml_avro)?;

        let schemas = prev.map_or_else(
            || vec![IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: Vec::new() }],
            |m| m.schemas.clone(),
        );
        let cur_sid = prev.map_or(0, |m| m.current_schema_id);
        let summary = BTreeMap::from([
            ("operation".into(), "overwrite".into()),
            ("total-data-files".into(), "0".into()),
            ("total-delete-files".into(), "0".into()),
            ("total-records".into(), "0".into()),
            ("total-equality-deletes".into(), "0".into()),
            ("total-files-size".into(), "0".into()),
            ("deltaring.epoch_id".into(), epoch_id.to_string()),
        ]);
        let mut snapshots = prev.map_or_else(Vec::new, |m| m.snapshots.clone());
        snapshots.push(IcebergSnapshot {
            snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: seq,
            timestamp_ms: committed_at_ms, manifest_list: format!("{trimmed_loc}/{ml_rel}"),
            summary, schema_id: cur_sid,
        });
        let mut slog = prev.map_or_else(Vec::new, |m| m.snapshot_log.clone());
        slog.push(IcebergSnapshotLogEntry { timestamp_ms: committed_at_ms, snapshot_id: snap_id });
        let mut mlog = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
        if let Some(pm) = prev {
            mlog.push(IcebergMetadataLogEntry {
                timestamp_ms: pm.last_updated_ms,
                metadata_file: format!("{trimmed_loc}/metadata/v{}.metadata.json", self.state.current_version),
            });
        }
        let mut refs = prev.map_or_else(BTreeMap::new, |m| m.refs.clone());
        refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: snap_id, ref_type: "branch".into() });
        let metadata = TableMetadataV2 {
            format_version: 2, table_uuid, location: trimmed_loc,
            last_sequence_number: seq, last_updated_ms: committed_at_ms,
            last_column_id: prev.map_or(0, |m| m.last_column_id), current_schema_id: cur_sid,
            schemas,
            default_spec_id: prev.map_or(0, |m| m.default_spec_id),
            partition_specs: prev.map_or_else(
                || vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
                |m| m.partition_specs.clone(),
            ),
            last_partition_id: prev.map_or(999, |m| m.last_partition_id),
            default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
            sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
            properties: prev.map_or_else(BTreeMap::new, |m| m.properties.clone()),
            current_snapshot_id: Some(snap_id), refs, snapshots, snapshot_log: slog, metadata_log: mlog,
        };
        let meta_json = serde_json::to_vec_pretty(&metadata)?;
        Ok(PreparedBackendOutcome::Staged(Box::new(StagedIcebergBackendCommit {
            next_version: next_v, snapshot_id: snap_id, sequence_number: seq,
            metadata_rel_path: meta_rel, metadata_json: meta_json, metadata,
            active_manifests: Vec::new(), added_records: 0, added_bytes: 0,
            first_data_rel: String::new(), manifest_file_rel: String::new(),
            manifest_list_rel: ml_rel.clone(), written_rels: vec![ml_rel],
            next_monotonic_pk: MonotonicPkUpdate::Disable,
        })))
    }
}
