//! Iceberg REST Commit Retry, 409 Schema-Evolution Field-ID Reconciliation & Safe Error Recovery
//! (`deltaring-connectors::lakehouse::iceberg_rest_commit`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use deltaring_connector::TableId;
use deltaring_core::deterministic_hash64;
use deltaring_ring::ParquetFloatEncoding;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_list, encode_manifest_list, ManifestListEntry};
use crate::lakehouse::iceberg_backend::{
    write_partitioned_parquet_files, WrittenPartitionedData, DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, evolve_fields_from_specs, hash_commit_artifact,
};
use crate::lakehouse::iceberg_model::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergTableState, TableMetadataV2,
};
use crate::lakehouse::iceberg_parquet_scan::iceberg_type_to_arrow;
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, parse_partition_fields_from_spec_with_schemas,
    try_encode_partitioned_manifest_file, IcebergPartitionField,
};
use crate::lakehouse::iceberg_rest_client::{
    IcebergRestClient, RestCommitOutcome, RestLoadTableResponse,
};
use crate::lakehouse::storage::SyncObjectBackend;

pub(crate) fn build_schema_evolution_commit(
    table_uuid: &str,
    new_schema: &IcebergSchema,
    last_col_id: i32,
) -> (Vec<Value>, Vec<Value>) {
    (
        vec![json!({ "type": "assert-table-uuid", "uuid": table_uuid })],
        vec![
            json!({ "action": "add-schema", "schema": new_schema, "last-column-id": last_col_id }),
            json!({ "action": "set-current-schema", "schema-id": new_schema.schema_id }),
        ],
    )
}

fn build_snapshot_commit(
    table_uuid: &str,
    parent_sid: Option<i64>,
    schema_update: Option<(&IcebergSchema, i32)>,
    snap: &IcebergSnapshot,
) -> (Vec<Value>, Vec<Value>) {
    let reqs = vec![
        json!({ "type": "assert-table-uuid", "uuid": table_uuid }),
        json!({ "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": parent_sid }),
    ];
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
fn build_append_snapshot(
    snap_id: i64, parent_sid: Option<i64>, seq: i64, ts_ms: i64,
    manifest_list: String, files: usize, rows: u64, bytes: u64, ep_s: String, schema_id: i32,
) -> IcebergSnapshot {
    IcebergSnapshot {
        snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: seq,
        timestamp_ms: ts_ms, manifest_list, schema_id,
        summary: BTreeMap::from([
            ("operation".into(), "append".into()), ("added-data-files".into(), files.to_string()),
            ("added-records".into(), rows.to_string()), ("added-files-size".into(), bytes.to_string()),
            ("deltaring.epoch_id".into(), ep_s),
        ]),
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

pub(crate) struct StagedRestEpoch {
    pub total_rows: u64,
    pub base_meta: TableMetadataV2,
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

pub(crate) enum PreparedRestEpoch {
    AlreadyCommitted { version: u64 },
    Staged(Box<StagedRestEpoch>),
}

pub(crate) fn delete_staged_rels(backend: &dyn SyncObjectBackend, rels: &[String]) {
    for rel in rels {
        let _ = backend.delete(rel);
    }
}

pub(crate) fn effective_commit_ts_ms(configured_ms: i64) -> i64 {
    if configured_ms > 0 {
        configured_ms
    } else {
        (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64)
            .max(1)
    }
}

pub(crate) fn has_epoch_snapshot(meta: &TableMetadataV2, epoch_id: u64) -> bool {
    let ep_s = epoch_id.to_string();
    meta.snapshots
        .iter()
        .any(|s| s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(ep_s.as_str()))
}

fn reconcile_schema_on_retry(
    meta: &TableMetadataV2,
    st: &mut StagedRestEpoch,
    backend: &dyn SyncObjectBackend,
    epoch_id: u64,
    attempt: usize,
) -> Result<(i32, bool), LakehouseError> {
    let active = meta
        .schemas
        .iter()
        .find(|s| s.schema_id == meta.current_schema_id);
    // Merge concurrently added columns from refreshed `meta` with our epoch's columns so we never
    // drop a concurrent writer's column and always assign fresh field IDs above refreshed `last_column_id`.
    let mut merged_specs = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    if let Some(act) = active {
        let batch_names: HashSet<&str> = st.unified_specs.iter().map(|(n, _, _)| n.as_str()).collect();
        for f in &act.fields {
            if !batch_names.contains(f.name.as_str()) {
                merged_specs.push((f.name.clone(), iceberg_type_to_arrow(&f.field_type)?.0, !f.required));
                seen.insert(f.name.clone());
            }
        }
    }
    for (n, dt, null) in &st.unified_specs {
        if seen.insert(n.clone()) {
            merged_specs.push((n.clone(), dt.clone(), *null));
        }
    }
    let (merged_arrow, merged_ice, merged_fids, refreshed_last_col_id) =
        evolve_fields_from_specs(Some(meta), merged_specs)?;

    // Check whether field IDs for our batch columns changed (e.g. concurrent schema evolution took our old ID).
    let mut refreshed_batch_fids = Vec::with_capacity(st.unified_specs.len());
    for (name, _, _) in &st.unified_specs {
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
    let next_part_fields = parse_partition_fields_from_spec_with_schemas(&next_eff_schema, &meta.schemas, &pspec)?;

    if refreshed_batch_fids != st.written_field_ids || pspec.spec_id != st.pspec_id {
        let old_rels = std::mem::take(&mut st.written.written_rels);
        let re_aligned = align_batch_to_schema(&st.combined, &merged_arrow)?;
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
        delete_staged_rels(backend, &old_rels);
        st.written = rewritten;
        st.written_field_ids = refreshed_batch_fids;
    }

    st.eff_schema = next_eff_schema;
    st.schema_changed = schema_changed;
    st.last_col_id = refreshed_last_col_id;
    st.pspec_id = pspec.spec_id;
    st.part_fields = next_part_fields;
    Ok((next_schema_id, schema_changed))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_rest_staged_with_retry<F>(
    client: &IcebergRestClient,
    table_id: &TableId,
    configured_ts_ms: i64,
    epoch_id: u64,
    st: &mut StagedRestEpoch,
    last_conflict_retries: &mut usize,
    last_ambiguous_parent: &mut Option<Option<i64>>,
    mut refresh_or_get_backend: F,
) -> Result<(u64, u64, bool), LakehouseError>
where
    F: FnMut(Option<&RestLoadTableResponse>) -> Result<std::sync::Arc<dyn SyncObjectBackend>, LakehouseError>,
{
    *last_conflict_retries = 0;
    let ep_s = epoch_id.to_string();
    for attempt in 0..client.max_commit_retries() {
        let (meta, backend) = if attempt == 0 {
            (st.base_meta.clone(), refresh_or_get_backend(None)?)
        } else {
            let loaded = client
                .load_table(&table_id.namespace, &table_id.name)?
                .ok_or_else(|| LakehouseError::InvalidInput(format!("REST table '{table_id}' vanished")))?;
            let be = refresh_or_get_backend(Some(&loaded))?;
            (loaded.metadata, be)
        };
        if has_epoch_snapshot(&meta, epoch_id) {
            delete_staged_rels(backend.as_ref(), &st.written.written_rels);
            return Ok((meta.last_sequence_number.max(0) as u64, 0, true));
        }
        let (eff_sid, schema_changed) = if attempt == 0 {
            (st.eff_schema.schema_id, st.schema_changed)
        } else {
            reconcile_schema_on_retry(&meta, st, backend.as_ref(), epoch_id, attempt)?
        };
        let (seq, parent_sid, trimmed_loc) = (
            meta.last_sequence_number + 1,
            meta.current_snapshot_id,
            meta.location.trim_end_matches('/'),
        );
        let mut manifests = match parent_sid {
            Some(pid) => {
                let ps = meta
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id == pid)
                    .ok_or_else(|| LakehouseError::InvalidInput("missing parent snapshot".into()))?;
                decode_manifest_list(&backend.get(
                    &IcebergTableState::manifest_rel_path_from_uri(&meta.location, &ps.manifest_list)?,
                )?)?
            }
            None => Vec::new(),
        };
        let seed = [meta.table_uuid.as_bytes(), &seq.to_le_bytes(), &st.written.hash_mix.to_le_bytes()].concat();
        let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
        if snap_id == 0 || Some(snap_id) == parent_sid {
            snap_id = snap_id.saturating_add(1);
        }
        for (e, _) in &mut st.written.mf_entries {
            e.snapshot_id = Some(snap_id);
        }

        let mf_avro = try_encode_partitioned_manifest_file(
            &st.written.mf_entries,
            &serde_json::to_string(&st.eff_schema)?,
            eff_sid,
            st.pspec_id,
            &st.part_fields,
            b"data",
        )?;
        let mf_rel = format!("metadata/{:016x}-m0.avro", hash_commit_artifact(b"mf:", &meta.table_uuid, seq, snap_id, &mf_avro));
        backend.put(&mf_rel, &mf_avro)?;
        manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{mf_rel}"),
            manifest_length: mf_avro.len() as i64,
            partition_spec_id: st.pspec_id,
            content: 0,
            sequence_number: seq,
            min_sequence_number: seq,
            added_snapshot_id: snap_id,
            added_files_count: st.written.mf_entries.len() as i32,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: st.total_rows as i64,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            partitions: Some(compute_partition_summaries(&st.written.tuples, &st.part_fields)),
            key_metadata: None,
        });
        let ml_avro = encode_manifest_list(&manifests, snap_id, parent_sid, seq);
        let ml_rel = format!("metadata/snap-{snap_id}-1-{:016x}.avro", hash_commit_artifact(b"ml:", &meta.table_uuid, seq, snap_id, &ml_avro));
        if let Err(e) = backend.put(&ml_rel, &ml_avro) {
            let _ = backend.delete(&mf_rel);
            return Err(e);
        }

        let ml_uri = format!("{trimmed_loc}/{ml_rel}");
        let ts_ms = effective_commit_ts_ms(configured_ts_ms);
        let snap = build_append_snapshot(
            snap_id, parent_sid, seq, ts_ms, ml_uri.clone(),
            st.written.mf_entries.len(), st.total_rows, st.written.added_bytes, ep_s.clone(), eff_sid,
        );
        let (reqs, updates) = build_snapshot_commit(
            &meta.table_uuid, parent_sid, schema_changed.then_some((&st.eff_schema, st.last_col_id)), &snap,
        );
        match client.commit_table_classified(&table_id.namespace, &table_id.name, &reqs, &updates) {
            RestCommitOutcome::Committed(resp) => {
                let _ = refresh_or_get_backend(Some(resp.as_ref()))?;
                return Ok((resp.metadata.last_sequence_number.max(0) as u64, st.total_rows, false));
            }
            RestCommitOutcome::Conflict if attempt + 1 < client.max_commit_retries() => {
                let _ = backend.delete(&mf_rel);
                let _ = backend.delete(&ml_rel);
                *last_conflict_retries += 1;
            }
            RestCommitOutcome::Conflict => {
                delete_staged_rels(backend.as_ref(), &st.written.written_rels);
                let _ = backend.delete(&mf_rel);
                let _ = backend.delete(&ml_rel);
                return Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 });
            }
            RestCommitOutcome::Rejected4xx(e) => {
                delete_staged_rels(backend.as_ref(), &st.written.written_rels);
                let _ = backend.delete(&mf_rel);
                let _ = backend.delete(&ml_rel);
                return Err(e);
            }
            RestCommitOutcome::Ambiguous(e) => {
                // NEVER delete staged Parquet/manifests while our `assert-ref-snapshot-id: parent_sid`
                // commit may still be in flight on the server! Only delete when `load_table` proves
                // the ref moved past `parent_sid` (so our in-flight commit can never succeed).
                *last_ambiguous_parent = Some(parent_sid);
                if let Ok(Some(loaded)) = client.load_table(&table_id.namespace, &table_id.name) {
                    let _ = refresh_or_get_backend(Some(&loaded));
                    if let Some(found) = loaded.metadata.snapshots.iter().find(|s| {
                        s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(ep_s.as_str())
                    }) {
                        let ver = loaded.metadata.last_sequence_number.max(0) as u64;
                        if found.manifest_list == ml_uri {
                            *last_ambiguous_parent = None;
                            return Ok((ver, st.total_rows, false));
                        }
                        delete_staged_rels(backend.as_ref(), &st.written.written_rels);
                        let _ = backend.delete(&mf_rel);
                        let _ = backend.delete(&ml_rel);
                        *last_ambiguous_parent = None;
                        return Ok((ver, 0, true));
                    }
                    if loaded.metadata.current_snapshot_id != parent_sid {
                        delete_staged_rels(backend.as_ref(), &st.written.written_rels);
                        let _ = backend.delete(&mf_rel);
                        let _ = backend.delete(&ml_rel);
                        *last_ambiguous_parent = None;
                    }
                }
                return Err(e);
            }
        }
    }
    Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 })
}
