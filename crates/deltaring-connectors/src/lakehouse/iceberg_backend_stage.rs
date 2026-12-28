//! Two-Phase Staged Prepare / Atomic CAS Commit for [`SyncIcebergV2Committer`]
//! (`deltaring-connectors::lakehouse::iceberg_backend_stage`).
//!
//! Moves Parquet/Avro encoding and immutable data/delete/manifest uploads into `prepare_epoch`
//! (parallelizable across tables in S1 `MultiTableVoqDriver`), leaving only the single atomic
//! `put_if_absent(v{N+1}.metadata.json)` CAS inside serial `commit_epoch`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_select::concat::concat_batches;
use deltaring_core::deterministic_hash64;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{encode_manifest_list, ManifestListEntry};
use crate::lakehouse::iceberg_backend::{write_partitioned_parquet_files, SyncIcebergV2Committer};
use crate::lakehouse::iceberg_delete::{prepare_iceberg_equality_commit, IcebergEqualityCommitRequest};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, deterministic_uuid, evolve_data_fields_from_specs, hash_commit_artifact,
    unify_arrow_fields,
};
use crate::lakehouse::iceberg_model::{
    default_sort_orders, IcebergCommitReceipt, IcebergMetadataLogEntry, IcebergPartitionSpec,
    IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef, TableMetadataV2,
};
pub(crate) use crate::lakehouse::iceberg_parallel_put::put_immutable_files_parallel;
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, parse_partition_fields_from_spec_with_schemas,
    resolve_partition_fields, try_encode_partitioned_manifest_file,
};
use crate::lakehouse::iceberg_stats::normalize_batch_for_iceberg;

/// Tracks strictly monotonic single-`Int64` primary keys on a fresh empty Iceberg table so
/// disjoint initial-snapshot splits avoid writing redundant Equality Delete files.
/// Conservatively disabled whenever opening a non-empty table (including after crash/restart)
/// or upon any non-monotonic key, delete, or direct append.
#[derive(Clone, Debug)]
pub(crate) enum MonotonicPkTracker {
    EmptyTable,
    Tracking { col: String, max_pk: i64 },
    Disabled,
}

#[derive(Clone, Debug)]
pub(crate) enum MonotonicPkUpdate {
    Disable,
    Advance { col: String, max_pk: i64 },
}

fn check_strictly_monotonic_int64(
    tracker: &MonotonicPkTracker,
    req: &IcebergEqualityCommitRequest<'_>,
) -> Option<(String, i64)> {
    if !req.delete_key_batches.is_empty() || req.equality_columns.len() != 1 {
        return None;
    }
    let pk_col = req.equality_columns[0].as_str();
    let mut last: Option<i64> = match tracker {
        MonotonicPkTracker::EmptyTable => None,
        MonotonicPkTracker::Tracking { col, max_pk } if col == pk_col => Some(*max_pk),
        _ => return None,
    };
    let mut saw_any = false;
    for b in req.upsert_batches {
        if b.num_rows() == 0 {
            continue;
        }
        let col = b.column_by_name(pk_col)?.as_any().downcast_ref::<Int64Array>()?;
        if col.null_count() > 0 {
            return None;
        }
        for &v in col.values() {
            if let Some(prev) = last {
                if v <= prev {
                    return None;
                }
            }
            last = Some(v);
            saw_any = true;
        }
    }
    saw_any.then(|| (pk_col.to_string(), last.expect("saw_any")))
}

#[derive(Debug)]
pub(crate) struct StagedIcebergBackendCommit {
    pub next_version: u64,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub metadata_rel_path: String,
    pub metadata_json: Vec<u8>,
    pub metadata: TableMetadataV2,
    pub active_manifests: Vec<ManifestListEntry>,
    pub added_records: u64,
    pub added_bytes: u64,
    pub first_data_rel: String,
    pub manifest_file_rel: String,
    pub manifest_list_rel: String,
    pub written_rels: Vec<String>,
    pub next_monotonic_pk: MonotonicPkUpdate,
}

#[derive(Debug)]
pub(crate) enum PreparedBackendOutcome {
    AlreadyCommitted { version: u64 },
    Noop { version: u64 },
    Staged(Box<StagedIcebergBackendCommit>),
}

impl SyncIcebergV2Committer {
    pub(crate) fn prepare_append_batches(
        &self,
        epoch_id: u64,
        committed_at_ms: i64,
        batches: &[RecordBatch],
    ) -> Result<PreparedBackendOutcome, LakehouseError> {
        self.prepare_append_or_overwrite_batches(epoch_id, committed_at_ms, batches, false)
    }

    pub(crate) fn prepare_append_or_overwrite_batches(
        &self,
        epoch_id: u64,
        committed_at_ms: i64,
        batches: &[RecordBatch],
        overwrite: bool,
    ) -> Result<PreparedBackendOutcome, LakehouseError> {
        if self.find_epoch_snapshot(epoch_id).is_some() {
            return Ok(PreparedBackendOutcome::AlreadyCommitted { version: self.current_version() });
        }
        let (mut norm, mut total_rows) = (Vec::with_capacity(batches.len()), 0u64);
        for b in batches {
            if b.num_rows() > 0 {
                total_rows += b.num_rows() as u64;
                norm.push(normalize_batch_for_iceberg(b)?);
            }
        }
        if total_rows == 0 {
            return Ok(PreparedBackendOutcome::Noop { version: self.current_version() });
        }
        let prev = self.state.current_metadata.as_ref();
        let (target_schema, ice_fields, field_ids, last_col_id) =
            evolve_data_fields_from_specs(prev, unify_arrow_fields(&norm)?)?;
        let aligned: Vec<RecordBatch> =
            norm.iter().map(|b| align_batch_to_schema(b, &target_schema)).collect::<Result<_, _>>()?;
        let combined = if aligned.len() == 1 {
            aligned.into_iter().next().expect("single aligned batch")
        } else {
            concat_batches(&target_schema, &aligned)?
        };
        let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
        let active_prev = prev.and_then(|m| m.schemas.iter().find(|s| s.schema_id == m.current_schema_id));
        let cur_sid = match active_prev {
            Some(cur) if cur.fields == ice_fields => cur.schema_id,
            _ => {
                let id = schemas.iter().map(|s| s.schema_id).max().map_or(0, |m| m + 1);
                schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: id, fields: ice_fields });
                id
            }
        };
        let active_ice = schemas.iter().find(|s| s.schema_id == cur_sid).expect("schema");
        let active_schema_json = serde_json::to_string(active_ice)?;
        let (part_fields, pspec_list, last_pid, def_spec_id) = if let Some(pm) = prev {
            let ps = pm.partition_specs.iter().find(|s| s.spec_id == pm.default_spec_id).cloned()
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            (parse_partition_fields_from_spec_with_schemas(active_ice, &schemas, &ps)?, pm.partition_specs.clone(), pm.last_partition_id, pm.default_spec_id)
        } else {
            let (pfs, ps, lp) = resolve_partition_fields(active_ice, &self.partition_specs)?;
            (pfs, vec![ps], lp, 0)
        };
        let next_v = self.state.current_version + 1;
        let seq = prev.map_or(1, |m| m.last_sequence_number + 1);
        let table_uuid = prev.map_or_else(
            || deterministic_uuid(&self.state.table_name, &self.state.location),
            |m| m.table_uuid.clone(),
        );
        let parent_sid = prev.and_then(|m| m.current_snapshot_id);
        let trimmed_loc = self.state.location.trim_end_matches('/');

        let mut written = write_partitioned_parquet_files(
            self.backend.as_ref(), trimmed_loc, &combined, &field_ids, &part_fields,
            &format!("epoch_{epoch_id:020}_v{next_v}"), self.float_encoding, epoch_id,
            self.parallel_encode_chunk_rows, self.parallel_encode_workers,
        )?;
        let mut seed = table_uuid.as_bytes().to_vec();
        seed.extend_from_slice(&seq.to_le_bytes());
        seed.extend_from_slice(&written.hash_mix.to_le_bytes());
        let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
        if snap_id == 0 || Some(snap_id) == parent_sid { snap_id = snap_id.saturating_add(1); }
        for (e, _) in &mut written.mf_entries { e.snapshot_id = Some(snap_id); }

        let mf_avro = try_encode_partitioned_manifest_file(
            &written.mf_entries, &active_schema_json, cur_sid, def_spec_id, &part_fields, b"data",
        )?;
        let mf_hash = hash_commit_artifact(b"mf:", &table_uuid, seq, snap_id, &mf_avro);
        let mf_rel = format!("metadata/{mf_hash:016x}-m0.avro");

        let mut active_manifests = if overwrite { Vec::with_capacity(1) } else { self.state.active_manifests.clone() };
        active_manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
            partition_spec_id: def_spec_id, content: 0, sequence_number: seq, min_sequence_number: seq,
            added_snapshot_id: snap_id, added_files_count: written.mf_entries.len() as i32,
            existing_files_count: 0, deleted_files_count: 0, added_rows_count: total_rows as i64,
            existing_rows_count: 0, deleted_rows_count: 0,
            partitions: Some(compute_partition_summaries(&written.tuples, &part_fields)), key_metadata: None,
        });
        let ml_avro = encode_manifest_list(&active_manifests, snap_id, parent_sid, seq);
        let ml_hash = hash_commit_artifact(b"ml:", &table_uuid, seq, snap_id, &ml_avro);
        let ml_rel = format!("metadata/snap-{snap_id}-1-{ml_hash:016x}.avro");
        if let Err(e) = put_immutable_files_parallel(self.backend.as_ref(), &[(&mf_rel, &mf_avro), (&ml_rel, &ml_avro)]) {
            for rel in &written.written_rels { let _ = self.backend.delete(rel); }
            return Err(e);
        }
        written.written_rels.push(mf_rel.clone());
        written.written_rels.push(ml_rel.clone());

        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        let parent_snap = prev.and_then(|m| parent_sid.and_then(|pid| m.snapshots.iter().find(|s| s.snapshot_id == pid)));
        let psum = |k: &str| parent_snap.and_then(|s| s.summary.get(k)).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        let added_files = written.mf_entries.len() as u64;
        let (op_name, tot_df, tot_del_f, tot_rows, tot_eq_del, tot_bytes) = if overwrite {
            ("overwrite", added_files, 0u64, total_rows, 0u64, written.added_bytes)
        } else {
            (
                "append",
                psum("total-data-files").saturating_add(added_files),
                psum("total-delete-files"),
                psum("total-records").saturating_add(total_rows),
                psum("total-equality-deletes"),
                psum("total-files-size").saturating_add(written.added_bytes),
            )
        };
        let summary = BTreeMap::from([
            ("operation".into(), op_name.into()), ("added-data-files".into(), added_files.to_string()),
            ("added-records".into(), total_rows.to_string()), ("added-files-size".into(), written.added_bytes.to_string()),
            ("total-data-files".into(), tot_df.to_string()),
            ("total-delete-files".into(), tot_del_f.to_string()),
            ("total-records".into(), tot_rows.to_string()),
            ("total-equality-deletes".into(), tot_eq_del.to_string()),
            ("total-files-size".into(), tot_bytes.to_string()),
            ("deltaring.epoch_id".into(), epoch_id.to_string()),
        ]);
        let mut snapshots = prev.map_or_else(Vec::new, |m| m.snapshots.clone());
        snapshots.push(IcebergSnapshot {
            snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: seq,
            timestamp_ms: committed_at_ms, manifest_list: format!("{trimmed_loc}/{ml_rel}"), summary, schema_id: cur_sid,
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
            format_version: 2, table_uuid, location: trimmed_loc.to_string(), last_sequence_number: seq,
            last_updated_ms: committed_at_ms, last_column_id: last_col_id, current_schema_id: cur_sid, schemas,
            default_spec_id: def_spec_id, partition_specs: pspec_list, last_partition_id: last_pid,
            default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
            sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
            properties: prev.map_or_else(BTreeMap::new, |m| m.properties.clone()),
            current_snapshot_id: Some(snap_id), refs, snapshots, snapshot_log: slog, metadata_log: mlog,
        };
        let meta_json = serde_json::to_vec_pretty(&metadata)?;
        Ok(PreparedBackendOutcome::Staged(Box::new(StagedIcebergBackendCommit {
            next_version: next_v, snapshot_id: snap_id, sequence_number: seq,
            metadata_rel_path: meta_rel, metadata_json: meta_json, metadata, active_manifests,
            added_records: total_rows, added_bytes: written.added_bytes,
            first_data_rel: written.first_data_rel, manifest_file_rel: mf_rel,
            manifest_list_rel: ml_rel, written_rels: written.written_rels,
            next_monotonic_pk: MonotonicPkUpdate::Disable,
        })))
    }

    pub(crate) fn prepare_equality_epoch(
        &self,
        req: &IcebergEqualityCommitRequest<'_>,
    ) -> Result<PreparedBackendOutcome, LakehouseError> {
        if self.find_epoch_snapshot(req.epoch_id).is_some() {
            return Ok(PreparedBackendOutcome::AlreadyCommitted { version: self.current_version() });
        }
        if let Some((col, max_pk)) = check_strictly_monotonic_int64(&self.monotonic_pk, req) {
            let mut out = self.prepare_append_batches(req.epoch_id, req.committed_at_ms, req.upsert_batches)?;
            if let PreparedBackendOutcome::Staged(ref mut s) = out {
                s.next_monotonic_pk = MonotonicPkUpdate::Advance { col, max_pk };
            }
            return Ok(out);
        }
        let Some(prep) = prepare_iceberg_equality_commit(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), &self.state.active_manifests,
            &self.partition_specs, req, self.float_encoding,
        )? else {
            return Ok(PreparedBackendOutcome::Noop { version: self.current_version() });
        };

        let mut uploads: Vec<(&str, &[u8])> = Vec::with_capacity(prep.data_files.len() + prep.delete_files.len() + 3);
        let mut written_rels: Vec<String> = Vec::with_capacity(prep.data_files.len() + prep.delete_files.len() + 3);
        for (r, b) in prep.data_files.iter().chain(prep.delete_files.iter()) {
            uploads.push((r.as_str(), b.as_slice()));
            written_rels.push(r.clone());
        }
        for (r, b) in [&prep.data_manifest, &prep.delete_manifest].into_iter().flatten() {
            uploads.push((r.as_str(), b.as_slice()));
            written_rels.push(r.clone());
        }
        uploads.push((prep.manifest_list_rel_path.as_str(), prep.manifest_list_avro.as_slice()));
        written_rels.push(prep.manifest_list_rel_path.clone());
        put_immutable_files_parallel(self.backend.as_ref(), &uploads)?;

        let added_bytes: u64 = prep.data_files.iter().map(|(_, b)| b.len() as u64).sum::<u64>()
            + prep.delete_files.iter().map(|(_, b)| b.len() as u64).sum::<u64>();
        let first_data_rel = prep.data_files.first().map_or_else(String::new, |(r, _)| r.clone());
        let mf_rel = prep.data_manifest.as_ref().map_or_else(String::new, |(r, _)| r.clone());
        Ok(PreparedBackendOutcome::Staged(Box::new(StagedIcebergBackendCommit {
            next_version: prep.next_version, snapshot_id: prep.receipt.snapshot_id,
            sequence_number: prep.receipt.sequence_number, metadata_rel_path: prep.metadata_rel_path,
            metadata_json: prep.metadata_json, metadata: prep.metadata,
            active_manifests: prep.active_manifests,
            added_records: prep.receipt.added_data_records + prep.receipt.added_equality_deletes,
            added_bytes, first_data_rel, manifest_file_rel: mf_rel,
            manifest_list_rel: prep.manifest_list_rel_path, written_rels,
            next_monotonic_pk: MonotonicPkUpdate::Disable,
        })))
    }

    pub(crate) fn commit_staged_backend(
        &mut self,
        staged: StagedIcebergBackendCommit,
    ) -> Result<IcebergCommitReceipt, LakehouseError> {
        self.backend.put_if_absent(
            &staged.metadata_rel_path, &staged.metadata_json, self.state.current_version, staged.next_version,
        )?;
        self.state.apply_commit(staged.next_version, staged.metadata, staged.active_manifests);
        self.monotonic_pk = match staged.next_monotonic_pk {
            MonotonicPkUpdate::Advance { col, max_pk } => MonotonicPkTracker::Tracking { col, max_pk },
            MonotonicPkUpdate::Disable => MonotonicPkTracker::Disabled,
        };
        if crate::lakehouse::iceberg_gc_guard::advance_version_hint_monotonic(
            self.backend.as_ref(), staged.next_version, false,
        ).is_err() {
            let _ = crate::lakehouse::iceberg_gc_guard::advance_version_hint_monotonic(
                self.backend.as_ref(), staged.next_version, false,
            );
        }
        Ok(IcebergCommitReceipt {
            metadata_version: staged.next_version, snapshot_id: staged.snapshot_id,
            sequence_number: staged.sequence_number, data_file_path: staged.first_data_rel,
            manifest_file_path: staged.manifest_file_rel, manifest_list_path: staged.manifest_list_rel,
            metadata_file_path: staged.metadata_rel_path, added_records: staged.added_records,
            added_file_size_bytes: staged.added_bytes,
        })
    }

    pub(crate) fn abort_staged_backend(&self, staged: StagedIcebergBackendCommit) {
        for rel in &staged.written_rels {
            let _ = self.backend.delete(rel);
        }
    }
}
