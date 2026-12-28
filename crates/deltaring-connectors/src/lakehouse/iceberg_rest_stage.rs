//! Iceberg REST Epoch Staging, Snapshot Builders & 409 Schema-Evolution Field-ID Reconciliation
//! (`deltaring-connectors::lakehouse::iceberg_rest_stage`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_backend::{
    write_partitioned_parquet_files, WrittenPartitionedData, DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, evolve_data_fields_from_specs, unify_arrow_fields,
};
use crate::lakehouse::iceberg_model::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, TableMetadataV2,
};
use crate::lakehouse::iceberg_partition::{
    parse_partition_fields_from_spec_with_schemas, IcebergPartitionField,
};
use crate::lakehouse::storage::SyncObjectBackend;
use deltaring_ring::ParquetFloatEncoding;

fn push_metadata_cas_requirements(reqs: &mut Vec<Value>, meta: &TableMetadataV2) {
    reqs.push(json!({ "type": "assert-current-schema-id", "current-schema-id": meta.current_schema_id }));
    reqs.push(json!({ "type": "assert-last-assigned-field-id", "last-assigned-field-id": meta.last_column_id }));
    reqs.push(json!({ "type": "assert-default-spec-id", "default-spec-id": meta.default_spec_id }));
}

pub(crate) fn build_schema_evolution_commit(meta: &TableMetadataV2, new_schema: &IcebergSchema, last_col_id: i32) -> (Vec<Value>, Vec<Value>) {
    let mut reqs = vec![json!({ "type": "assert-table-uuid", "uuid": meta.table_uuid })];
    push_metadata_cas_requirements(&mut reqs, meta);
    (reqs, vec![
        json!({ "action": "add-schema", "schema": new_schema, "last-column-id": last_col_id }),
        json!({ "action": "set-current-schema", "schema-id": new_schema.schema_id }),
    ])
}

pub(crate) fn build_snapshot_commit(
    meta: &TableMetadataV2, parent_sid: Option<i64>, schema_update: Option<(&IcebergSchema, i32)>, snap: &IcebergSnapshot,
) -> (Vec<Value>, Vec<Value>) {
    let mut reqs = vec![
        json!({ "type": "assert-table-uuid", "uuid": meta.table_uuid }),
        json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent_sid }),
    ];
    push_metadata_cas_requirements(&mut reqs, meta);
    let mut updates = Vec::with_capacity(4);
    if let Some((schema, last_col_id)) = schema_update {
        updates.push(json!({ "action": "add-schema", "schema": schema, "last-column-id": last_col_id }));
        updates.push(json!({ "action": "set-current-schema", "schema-id": schema.schema_id }));
    }
    updates.push(json!({ "action": "add-snapshot", "snapshot": snap }));
    updates.push(json!({ "action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snap.snapshot_id }));
    (reqs, updates)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_rest_snapshot(
    snap_id: i64,
    parent_sid: Option<i64>,
    seq: i64,
    ts_ms: i64,
    manifest_list: String,
    files: usize,
    rows: u64,
    bytes: u64,
    ep_s: String,
    schema_id: i32,
    overwrite: bool,
) -> IcebergSnapshot {
    let mut summary = BTreeMap::from([
        ("operation".into(), if overwrite { "overwrite" } else { "append" }.into()),
        ("deltaring.epoch_id".into(), ep_s),
    ]);
    if overwrite {
        if files > 0 {
            summary.insert("added-data-files".into(), files.to_string());
            summary.insert("added-records".into(), rows.to_string());
            summary.insert("added-files-size".into(), bytes.to_string());
        }
        summary.insert("total-data-files".into(), files.to_string());
        summary.insert("total-delete-files".into(), "0".into());
        summary.insert("total-records".into(), rows.to_string());
        summary.insert("total-equality-deletes".into(), "0".into());
        summary.insert("total-files-size".into(), bytes.to_string());
    } else {
        summary.insert("added-data-files".into(), files.to_string());
        summary.insert("added-records".into(), rows.to_string());
        summary.insert("added-files-size".into(), bytes.to_string());
    }
    IcebergSnapshot {
        snapshot_id: snap_id,
        parent_snapshot_id: parent_sid,
        sequence_number: seq,
        timestamp_ms: ts_ms,
        manifest_list,
        schema_id,
        summary,
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct RestTokenPayload {
    pub epoch_id: u64,
    pub noop: bool,
    #[serde(default)]
    pub staged_rels: Vec<String>,
    #[serde(default)]
    pub base_snapshot_id: Option<i64>,
    #[serde(default)]
    pub has_base_snapshot: bool,
}

pub(crate) struct StagedRestData {
    pub combined: RecordBatch,
    pub unified_specs: Vec<(String, DataType, bool)>,
    pub written_field_ids: Vec<i32>,
    pub written: WrittenPartitionedData,
    pub eff_schema: IcebergSchema,
    pub schema_changed: bool,
    pub last_col_id: i32,
    pub pspec_id: i32,
    pub part_fields: Vec<IcebergPartitionField>,
}

pub(crate) struct StagedRestEpoch {
    pub total_rows: u64,
    pub overwrite: bool,
    pub base_meta: TableMetadataV2,
    pub data: Option<StagedRestData>,
    pub extra_rels: Vec<String>,
}

impl StagedRestEpoch {
    pub(crate) fn written_rels(&self) -> Vec<String> {
        let mut out = self.data.as_ref().map_or_else(Vec::new, |d| d.written.written_rels.clone());
        for r in &self.extra_rels {
            if !out.contains(r) { out.push(r.clone()); }
        }
        out
    }

    pub(crate) fn extend_written_rels(&mut self, rels: Vec<String>) {
        for r in rels {
            if !self.extra_rels.contains(&r) { self.extra_rels.push(r); }
        }
    }

    pub(crate) fn take_written_rels(self) -> Vec<String> {
        let mut out = self.data.map_or_else(Vec::new, |d| d.written.written_rels);
        for r in self.extra_rels {
            if !out.contains(&r) { out.push(r); }
        }
        out
    }
}

/// Safely resolves deferred remote cleanup for an ambiguous or crash-recovered REST commit.
/// - In-process (`from_memory == true`): NEVER deletes while `current_snapshot_id == expected_parent`;
///   deletes on `Ok(None)` or when `!has_epoch_snapshot` and the ref moved past `expected_parent`.
/// - Cold restart (`from_memory == false`): deletes ONLY on `Ok(None)` (table vanished), because a
///   crashed process may have retried after `409` against a newer snapshot still referencing `token_rels`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn abort_remote_staged(
    client: &crate::lakehouse::iceberg_rest_client::IcebergRestClient,
    table_id: &deltaring_connector::TableId,
    ep: u64,
    expected_parent: Option<i64>,
    from_memory: bool,
    ambig_rels: Vec<String>,
    local_rels: &[String],
    token_rels: &[String],
    mut on_loaded: impl FnMut(&crate::lakehouse::iceberg_rest_client::RestLoadTableResponse),
    get_backend: impl Fn() -> Option<Arc<dyn SyncObjectBackend>>,
) -> Option<(u64, Option<i64>, Vec<String>)> {
    let mut del_rels = Vec::new();
    for r in ambig_rels.iter().chain(token_rels.iter()) {
        if !local_rels.contains(r) && !del_rels.contains(r) { del_rels.push(r.clone()); }
    }
    if del_rels.is_empty() { return None; }
    match client.load_table(&table_id.namespace, &table_id.name) {
        Ok(Some(loaded)) => {
            on_loaded(&loaded);
            if has_epoch_snapshot(&loaded.metadata, ep) { return None; }
            if from_memory && loaded.metadata.current_snapshot_id != expected_parent {
                if let Some(be) = get_backend() { delete_staged_rels(be.as_ref(), &del_rels); }
                None
            } else {
                from_memory.then_some((ep, expected_parent, ambig_rels))
            }
        }
        Ok(None) => {
            if let Some(be) = get_backend() { delete_staged_rels(be.as_ref(), &del_rels); }
            None
        }
        Err(_) => from_memory.then_some((ep, expected_parent, ambig_rels)),
    }
}

pub(crate) enum PreparedRestEpoch {
    AlreadyCommitted { version: u64 },
    Staged(Box<StagedRestEpoch>),
}

pub(crate) fn delete_staged_rels(backend: &dyn SyncObjectBackend, rels: &[String]) {
    for rel in rels { let _ = backend.delete(rel); }
}

pub(crate) fn effective_commit_ts_ms(configured_ms: i64) -> i64 {
    if configured_ms > 0 { configured_ms }
    else { (SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64).max(1) }
}

pub(crate) fn has_epoch_snapshot(meta: &TableMetadataV2, epoch_id: u64) -> bool {
    let ep_s = epoch_id.to_string();
    meta.snapshots.iter().any(|s| s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(ep_s.as_str()))
}

pub(crate) fn reconcile_schema_on_retry(
    meta: &TableMetadataV2,
    d: &mut StagedRestData,
    backend: &dyn SyncObjectBackend,
    epoch_id: u64,
    attempt: usize,
) -> Result<(i32, bool), LakehouseError> {
    let active = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id);
    // Preserve active schema fields in original order (widening absent required fields to optional)
    // and append genuinely new batch columns at the end with fresh field IDs above `last_column_id`.
    let (merged_arrow, merged_ice, merged_fids, refreshed_last_col_id) =
        evolve_data_fields_from_specs(Some(meta), d.unified_specs.clone())?;

    let mut refreshed_batch_fids = Vec::with_capacity(d.unified_specs.len());
    for (name, _, _) in &d.unified_specs {
        let idx = merged_arrow
            .index_of(name)
            .map_err(|_| LakehouseError::InvalidInput(format!("reconciled column '{name}' missing")))?;
        refreshed_batch_fids.push(merged_fids[idx]);
    }
    let pspec = meta
        .partition_specs
        .iter()
        .find(|s| s.spec_id == meta.default_spec_id)
        .cloned()
        .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
    let next_schema_id = match active {
        Some(cur) if cur.fields == merged_ice => cur.schema_id,
        _ => meta.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1,
    };
    let schema_changed = active.is_none_or(|cur| cur.fields != merged_ice);
    let next_eff_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: next_schema_id,
        fields: merged_ice,
    };
    let next_part_fields =
        parse_partition_fields_from_spec_with_schemas(&next_eff_schema, &meta.schemas, &pspec)?;

    if refreshed_batch_fids != d.written_field_ids || pspec.spec_id != d.pspec_id {
        let re_aligned = align_batch_to_schema(&d.combined, &merged_arrow)?;
        let rewritten = write_partitioned_parquet_files(
            backend,
            meta.location.trim_end_matches('/'),
            &re_aligned,
            &merged_fids,
            &next_part_fields,
            &format!("epoch_{epoch_id:020}_a{attempt}_r{}", refreshed_last_col_id),
            ParquetFloatEncoding::ByteStreamSplit,
            epoch_id ^ ((attempt as u64) << 32) ^ (refreshed_last_col_id as u64),
            DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
            0,
        )?;
        let old_rels = std::mem::replace(&mut d.written.written_rels, rewritten.written_rels.clone());
        delete_staged_rels(backend, &old_rels);
        d.written = rewritten;
        d.written_field_ids = refreshed_batch_fids;
    }

    d.eff_schema = next_eff_schema;
    d.schema_changed = schema_changed;
    d.last_col_id = refreshed_last_col_id;
    d.pspec_id = pspec.spec_id;
    d.part_fields = next_part_fields;
    Ok((next_schema_id, schema_changed))
}

pub(crate) fn stage_nonempty_rest_epoch(
    meta: TableMetadataV2,
    backend: &dyn SyncObjectBackend,
    epoch_id: u64,
    total_rows: u64,
    overwrite: bool,
    norm: &[RecordBatch],
) -> Result<(PreparedRestEpoch, RestTokenPayload), LakehouseError> {
    let unified_specs = unify_arrow_fields(norm)?;
    let batch_schema = Arc::new(Schema::new(
        unified_specs
            .iter()
            .map(|(n, dt, null)| Field::new(n, dt.clone(), *null))
            .collect::<Vec<_>>(),
    ));
    let batch_aligned: Vec<RecordBatch> = norm
        .iter()
        .map(|b| align_batch_to_schema(b, &batch_schema))
        .collect::<Result<_, _>>()?;
    let combined = concat_batches(&batch_schema, &batch_aligned)?;
    let (target_schema, ice_fields, field_ids, last_col_id) =
        evolve_data_fields_from_specs(Some(&meta), unified_specs.clone())?;
    let to_write = align_batch_to_schema(&combined, &target_schema)?;
    let written_field_ids: Vec<i32> = unified_specs
        .iter()
        .map(|(name, _, _)| {
            let idx = target_schema
                .index_of(name)
                .map_err(|_| LakehouseError::InvalidInput(format!("staged column '{name}' missing")))?;
            Ok(field_ids[idx])
        })
        .collect::<Result<_, LakehouseError>>()?;
    let active_ice = meta
        .schemas
        .iter()
        .find(|s| s.schema_id == meta.current_schema_id)
        .cloned()
        .unwrap_or(IcebergSchema {
            schema_type: "struct".into(),
            schema_id: 0,
            fields: ice_fields.clone(),
        });
    let schema_changed = active_ice.fields != ice_fields;
    let eff_schema = if schema_changed {
        IcebergSchema {
            schema_type: "struct".into(),
            schema_id: meta.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1,
            fields: ice_fields,
        }
    } else {
        active_ice
    };
    let pspec = meta
        .partition_specs
        .iter()
        .find(|s| s.spec_id == meta.default_spec_id)
        .cloned()
        .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
    let part_fields = parse_partition_fields_from_spec_with_schemas(&eff_schema, &meta.schemas, &pspec)?;
    let written = write_partitioned_parquet_files(
        backend,
        meta.location.trim_end_matches('/'),
        &to_write,
        &field_ids,
        &part_fields,
        &format!("epoch_{epoch_id:020}"),
        ParquetFloatEncoding::ByteStreamSplit,
        epoch_id,
        DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
        0,
    )?;
    let staged_rels = written.written_rels.clone();
    let base_snapshot_id = meta.current_snapshot_id;
    let prepared = PreparedRestEpoch::Staged(Box::new(StagedRestEpoch {
        total_rows,
        overwrite,
        base_meta: meta,
        data: Some(StagedRestData {
            combined,
            unified_specs,
            written_field_ids,
            written,
            eff_schema,
            schema_changed,
            last_col_id,
            pspec_id: pspec.spec_id,
            part_fields,
        }),
        extra_rels: Vec::new(),
    }));
    let tok = RestTokenPayload {
        epoch_id,
        noop: false,
        staged_rels,
        base_snapshot_id,
        has_base_snapshot: true,
    };
    Ok((prepared, tok))
}
