//! Iceberg REST Commit Retry, Overwrite Replacement & Safe Ambiguous-Commit Recovery
//! (`deltaring-connectors::lakehouse::iceberg_rest_commit`).

#![forbid(unsafe_code)]

use deltaring_connector::{IcebergPartitionFieldSpec, TableId};
use deltaring_core::deterministic_hash64;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_list, encode_manifest_list, ManifestListEntry};
use crate::lakehouse::iceberg_meta::hash_commit_artifact;
use crate::lakehouse::iceberg_model::{
    IcebergField, IcebergSchema, IcebergTableState, TableMetadataV2,
};
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, resolve_partition_fields, try_encode_partitioned_manifest_file,
};
use crate::lakehouse::iceberg_rest_client::{
    IcebergRestClient, RestCommitOutcome, RestLoadTableResponse,
};
pub(crate) use crate::lakehouse::iceberg_rest_stage::{
    build_rest_snapshot, build_schema_evolution_commit, build_snapshot_commit, delete_staged_rels,
    effective_commit_ts_ms, has_epoch_snapshot, reconcile_schema_on_retry, PreparedRestEpoch,
    RestTokenPayload, StagedRestEpoch,
};
use crate::lakehouse::storage::SyncObjectBackend;

/// Loads latest REST table metadata, computes evolved Iceberg schema fields, and commits the
/// DDL update with full schema/field-id/spec CAS assertions inside a bounded `409 Conflict`
/// reload + re-diff retry loop (or creates the table if it does not yet exist).
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_rest_schema_evolution_with_retry<C, R>(
    client: &IcebergRestClient,
    table_id: &TableId,
    partition_specs: &[IcebergPartitionFieldSpec],
    location_opt: Option<&str>,
    last_conflict_retries: &mut usize,
    mut compute_fields: C,
    mut on_loaded: R,
) -> Result<TableMetadataV2, LakehouseError>
where
    C: FnMut(Option<&TableMetadataV2>) -> Result<(Vec<IcebergField>, i32), LakehouseError>,
    R: FnMut(&RestLoadTableResponse) -> Result<(), LakehouseError>,
{
    *last_conflict_retries = 0;
    let max_retries = client.max_commit_retries();
    for attempt in 0..max_retries {
        let prev = match client.load_table(&table_id.namespace, &table_id.name)? {
            Some(loaded) => {
                on_loaded(&loaded)?;
                Some(loaded.metadata)
            }
            None => None,
        };
        let (ice_fields, last_col_id) = compute_fields(prev.as_ref())?;
        let Some(meta) = prev else {
            let ice_schema = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields };
            let (_, pspec, _) = resolve_partition_fields(&ice_schema, partition_specs)?;
            match client.create_table_classified(&table_id.namespace, &table_id.name, &ice_schema, Some(&pspec), location_opt)? {
                Some(resp) => {
                    on_loaded(&resp)?;
                    return Ok(resp.metadata);
                }
                None if attempt + 1 < max_retries => {
                    *last_conflict_retries += 1;
                    continue;
                }
                None => {
                    return Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 });
                }
            }
        };
        if meta
            .schemas
            .iter()
            .find(|s| s.schema_id == meta.current_schema_id)
            .is_some_and(|s| s.fields == ice_fields)
        {
            return Ok(meta);
        }
        let next_sid = meta.schemas.iter().map(|s| s.schema_id).max().map_or(0, |m| m + 1);
        let new_schema = IcebergSchema { schema_type: "struct".into(), schema_id: next_sid, fields: ice_fields };
        let (reqs, updates) = build_schema_evolution_commit(&meta, &new_schema, last_col_id);
        match client.commit_table_classified(&table_id.namespace, &table_id.name, &reqs, &updates) {
            RestCommitOutcome::Committed(updated) => {
                on_loaded(updated.as_ref())?;
                return Ok(updated.metadata);
            }
            RestCommitOutcome::Conflict if attempt + 1 < max_retries => {
                *last_conflict_retries += 1;
            }
            RestCommitOutcome::Conflict => {
                return Err(LakehouseError::OptimisticLockConflict {
                    expected_version: meta.current_schema_id.max(0) as u64,
                    next_version: next_sid.max(0) as u64,
                });
            }
            RestCommitOutcome::Rejected4xx(e) | RestCommitOutcome::Ambiguous(e) => return Err(e),
        }
    }
    Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 })
}

fn delete_attempt_manifests(
    backend: &dyn SyncObjectBackend,
    mf_rel: Option<&str>,
    ml_rel: &str,
) {
    if let Some(mf) = mf_rel {
        let _ = backend.delete(mf);
    }
    let _ = backend.delete(ml_rel);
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
    *last_ambiguous_parent = None;
    let ep_s = epoch_id.to_string();
    let mut last_backend: Option<std::sync::Arc<dyn SyncObjectBackend>> = None;
    let mut written_mf_rels: Vec<String> = Vec::new();
    let mut committed = false;

    let res = (|| -> Result<(u64, u64, bool), LakehouseError> {
        for attempt in 0..client.max_commit_retries() {
            let (meta, backend) = if attempt == 0 {
                let be = refresh_or_get_backend(None)?;
                last_backend = Some(std::sync::Arc::clone(&be));
                (st.base_meta.clone(), be)
            } else {
                let loaded = client
                    .load_table(&table_id.namespace, &table_id.name)?
                    .ok_or_else(|| LakehouseError::InvalidInput(format!("REST table '{table_id}' vanished")))?;
                let be = refresh_or_get_backend(Some(&loaded))?;
                last_backend = Some(std::sync::Arc::clone(&be));
                (loaded.metadata, be)
            };
            if has_epoch_snapshot(&meta, epoch_id) {
                delete_staged_rels(backend.as_ref(), &st.written_rels());
                delete_staged_rels(backend.as_ref(), &written_mf_rels);
                written_mf_rels.clear();
                committed = true;
                return Ok((meta.last_sequence_number.max(0) as u64, 0, true));
            }
            let (seq, parent_sid, trimmed_loc) = (
                meta.last_sequence_number + 1,
                meta.current_snapshot_id,
                meta.location.trim_end_matches('/'),
            );
            let (eff_sid, schema_changed, snap_id, mf_rel_opt, manifests, files, added_bytes) =
                if let Some(ref mut d) = st.data {
                    let (eff_sid, schema_changed) = if attempt == 0 {
                        (d.eff_schema.schema_id, d.schema_changed)
                    } else {
                        reconcile_schema_on_retry(&meta, d, backend.as_ref(), epoch_id, attempt)?
                    };
                    let mut manifests = if st.overwrite {
                        Vec::with_capacity(1)
                    } else {
                        match parent_sid {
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
                        }
                    };
                    let seed = [meta.table_uuid.as_bytes(), &seq.to_le_bytes(), &d.written.hash_mix.to_le_bytes()].concat();
                    let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
                    if snap_id == 0 || Some(snap_id) == parent_sid {
                        snap_id = snap_id.saturating_add(1);
                    }
                    for (e, _) in &mut d.written.mf_entries {
                        e.snapshot_id = Some(snap_id);
                    }
                    let mf_avro = try_encode_partitioned_manifest_file(
                        &d.written.mf_entries,
                        &serde_json::to_string(&d.eff_schema)?,
                        eff_sid,
                        d.pspec_id,
                        &d.part_fields,
                        b"data",
                    )?;
                    let mf_rel = format!(
                        "metadata/{:016x}-m0.avro",
                        hash_commit_artifact(b"mf:", &meta.table_uuid, seq, snap_id, &mf_avro)
                    );
                    backend.put(&mf_rel, &mf_avro)?;
                    written_mf_rels.push(mf_rel.clone());
                    manifests.push(ManifestListEntry {
                        manifest_path: format!("{trimmed_loc}/{mf_rel}"),
                        manifest_length: mf_avro.len() as i64,
                        partition_spec_id: d.pspec_id,
                        content: 0,
                        sequence_number: seq,
                        min_sequence_number: seq,
                        added_snapshot_id: snap_id,
                        added_files_count: d.written.mf_entries.len() as i32,
                        existing_files_count: 0,
                        deleted_files_count: 0,
                        added_rows_count: st.total_rows as i64,
                        existing_rows_count: 0,
                        deleted_rows_count: 0,
                        partitions: Some(compute_partition_summaries(&d.written.tuples, &d.part_fields)),
                        key_metadata: None,
                    });
                    let files = d.written.mf_entries.len();
                    let bytes = d.written.added_bytes;
                    (eff_sid, schema_changed, snap_id, Some(mf_rel), manifests, files, bytes)
                } else {
                    // Empty OverwriteTable (0-row TRUNCATE): commit an empty manifest-list snapshot.
                    let mut snap_id =
                        (hash_commit_artifact(b"ovw:", &meta.table_uuid, seq, epoch_id as i64, &[])
                            & (i64::MAX as u64)) as i64;
                    if snap_id == 0 || Some(snap_id) == parent_sid {
                        snap_id = snap_id.saturating_add(1);
                    }
                    (meta.current_schema_id, false, snap_id, None, Vec::new(), 0usize, 0u64)
                };

            let ml_avro = encode_manifest_list(&manifests, snap_id, parent_sid, seq);
            let ml_rel = format!(
                "metadata/snap-{snap_id}-1-{:016x}.avro",
                hash_commit_artifact(b"ml:", &meta.table_uuid, seq, snap_id, &ml_avro)
            );
            backend.put(&ml_rel, &ml_avro)?;
            written_mf_rels.push(ml_rel.clone());

            let ml_uri = format!("{trimmed_loc}/{ml_rel}");
            let ts_ms = effective_commit_ts_ms(configured_ts_ms);
            let snap = build_rest_snapshot(
                snap_id, parent_sid, seq, ts_ms, ml_uri.clone(), files, st.total_rows, added_bytes,
                ep_s.clone(), eff_sid, st.overwrite,
            );
            let schema_upd = if schema_changed {
                st.data.as_ref().map(|d| (&d.eff_schema, d.last_col_id))
            } else {
                None
            };
            let (reqs, updates) = build_snapshot_commit(&meta, parent_sid, schema_upd, &snap);
            match client.commit_table_classified(&table_id.namespace, &table_id.name, &reqs, &updates) {
                RestCommitOutcome::Committed(resp) => {
                    let _ = refresh_or_get_backend(Some(resp.as_ref()));
                    written_mf_rels.clear();
                    committed = true;
                    return Ok((resp.metadata.last_sequence_number.max(0) as u64, st.total_rows, false));
                }
                RestCommitOutcome::Conflict if attempt + 1 < client.max_commit_retries() => {
                    delete_attempt_manifests(backend.as_ref(), mf_rel_opt.as_deref(), &ml_rel);
                    written_mf_rels.retain(|r| Some(r.as_str()) != mf_rel_opt.as_deref() && r != &ml_rel);
                    *last_conflict_retries += 1;
                }
                RestCommitOutcome::Conflict => {
                    return Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 });
                }
                RestCommitOutcome::Rejected4xx(e) => return Err(e),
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
                                written_mf_rels.clear();
                                committed = true;
                                return Ok((ver, st.total_rows, false));
                            }
                            *last_ambiguous_parent = None;
                            delete_staged_rels(backend.as_ref(), &st.written_rels());
                            delete_staged_rels(backend.as_ref(), &written_mf_rels);
                            written_mf_rels.clear();
                            committed = true;
                            return Ok((ver, 0, true));
                        }
                        if loaded.metadata.current_snapshot_id != parent_sid {
                            *last_ambiguous_parent = None;
                        }
                    }
                    return Err(e);
                }
            }
        }
        Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 })
    })();

    if !committed && res.is_err() {
        if last_ambiguous_parent.is_some() {
            // Transfer uploaded manifests into `st` so `abort_by_label` owns them alongside Parquet.
            st.extend_written_rels(written_mf_rels);
        } else if let Some(ref be) = last_backend {
            delete_staged_rels(be.as_ref(), &st.written_rels());
            delete_staged_rels(be.as_ref(), &written_mf_rels);
        }
    }
    res
}
