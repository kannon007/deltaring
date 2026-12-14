//! Backend-Agnostic Pure-Sync Iceberg v2 Committer & Transactional Sink (`iceberg_backend`).
//!
//! Operates identically over [`LocalFsBackend`] or [`S3SyncBackend`] (`Arc<dyn SyncObjectBackend>`)
//! with ZERO `tokio`, full hidden-partition support (`r102` + `PartitionFieldSummary`), Equality
//! Deletes (`content = 2`), and atomic CAS (`hard_link` / S3 `If-None-Match: *`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use deltaring_connector::IcebergPartitionFieldSpec;
use deltaring_core::deterministic_hash64;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{
    decode_manifest_list, encode_manifest_list, ManifestDataFile, ManifestEntryRecord,
    ManifestListEntry,
};
pub use crate::lakehouse::iceberg_backend_sink::SyncIcebergTransactionalSink;
use crate::lakehouse::iceberg_delete::{
    prepare_iceberg_equality_commit, IcebergEqualityCommitRequest,
};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, deterministic_uuid, evolve_fields_from_specs, hash_commit_artifact,
    prepare_iceberg_schema_only, unify_arrow_fields,
};
use crate::lakehouse::iceberg_model::{
    default_sort_orders, IcebergCommitReceipt, IcebergMetadataLogEntry, IcebergPartitionSpec,
    IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef, IcebergTableState,
    TableMetadataV2,
};
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, encode_partitioned_manifest_file, parse_partition_fields_from_spec,
    resolve_partition_fields, split_batch_by_partition, IcebergPartitionField, PartitionValue,
};
use crate::lakehouse::iceberg_stats::{extract_iceberg_file_stats, normalize_batch_for_iceberg};
use crate::lakehouse::storage::SyncObjectBackend;

pub fn load_latest_metadata_from_backend(
    backend: &dyn SyncObjectBackend,
) -> Result<Option<(u64, TableMetadataV2, Vec<ManifestListEntry>)>, LakehouseError> {
    let start_v: u64 = match backend.get_if_exists("metadata/version-hint.text")? {
        Some(raw) => std::str::from_utf8(&raw)
            .map_err(|_| LakehouseError::InvalidInput("non-UTF8 version-hint.text".into()))?
            .trim()
            .parse()
            .map_err(|_| LakehouseError::InvalidInput("corrupt version-hint.text".into()))?,
        None => 0,
    };
    let mut latest_v = start_v;
    let mut latest_bytes = if start_v > 0 {
        backend.get_if_exists(&format!("metadata/v{start_v}.metadata.json"))?
    } else {
        None
    };
    let mut probe_v = start_v.saturating_add(1);
    while let Some(bytes) = backend.get_if_exists(&format!("metadata/v{probe_v}.metadata.json"))? {
        latest_v = probe_v;
        latest_bytes = Some(bytes);
        probe_v = probe_v.saturating_add(1);
    }
    let Some(meta_bytes) = latest_bytes else { return Ok(None); };
    let meta: TableMetadataV2 = serde_json::from_slice(&meta_bytes)?;
    let manifests = match meta.current_snapshot_id {
        Some(sid) => {
            let snap = meta.snapshots.iter().find(|s| s.snapshot_id == sid)
                .ok_or_else(|| LakehouseError::InvalidInput(format!("missing snapshot {sid}")))?;
            let rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list)?;
            decode_manifest_list(&backend.get(&rel)?)?
        }
        None => Vec::new(),
    };
    Ok(Some((latest_v, meta, manifests)))
}

pub(crate) struct WrittenPartitionedData {
    pub mf_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)>,
    pub tuples: Vec<Vec<PartitionValue>>,
    pub added_bytes: u64,
    pub hash_mix: u64,
    pub first_data_rel: String,
    pub written_rels: Vec<String>,
}

#[allow(clippy::too_many_arguments)]
fn encode_and_put_partition(
    backend: &dyn SyncObjectBackend,
    trimmed_loc: &str,
    field_ids: &[i32],
    file_tag: &str,
    float_encoding: ParquetFloatEncoding,
    pi: usize,
    tuple: Vec<PartitionValue>,
    dir: String,
    sub: RecordBatch,
) -> Result<(ManifestEntryRecord, Vec<PartitionValue>, u64, u64, String), LakehouseError> {
    let slice = [sub];
    let (pbytes, pmeta) = export_batches_to_parquet_with_metadata(&slice, float_encoding, true)?
        .ok_or_else(|| LakehouseError::InvalidInput("empty parquet".into()))?;
    let ch = deterministic_hash64(&pbytes);
    let stats = extract_iceberg_file_stats(&slice, field_ids, &pmeta)?;
    let rel = if dir.is_empty() {
        format!("data/{file_tag}_{pi:04}_{ch:016x}.parquet")
    } else {
        format!("data/{dir}/{file_tag}_{pi:04}_{ch:016x}.parquet")
    };
    backend.put(&rel, &pbytes)?;
    let entry = ManifestEntryRecord {
        status: 1, snapshot_id: None, sequence_number: None, file_sequence_number: None,
        data_file: ManifestDataFile {
            content: 0, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
            record_count: slice[0].num_rows() as i64, file_size_in_bytes: pbytes.len() as i64,
            column_sizes: (!stats.column_sizes.is_empty()).then_some(stats.column_sizes),
            value_counts: (!stats.value_counts.is_empty()).then_some(stats.value_counts),
            null_value_counts: (!stats.null_value_counts.is_empty()).then_some(stats.null_value_counts),
            nan_value_counts: (!stats.nan_value_counts.is_empty()).then_some(stats.nan_value_counts),
            lower_bounds: (!stats.lower_bounds.is_empty()).then_some(stats.lower_bounds),
            upper_bounds: (!stats.upper_bounds.is_empty()).then_some(stats.upper_bounds),
            key_metadata: None, split_offsets: (!stats.split_offsets.is_empty()).then_some(stats.split_offsets),
            equality_ids: None, sort_order_id: Some(0),
        },
    };
    Ok((entry, tuple, pbytes.len() as u64, ch, rel))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_partitioned_parquet_files(
    backend: &dyn SyncObjectBackend,
    trimmed_loc: &str,
    combined: &RecordBatch,
    field_ids: &[i32],
    part_fields: &[IcebergPartitionField],
    file_tag: &str,
    float_encoding: ParquetFloatEncoding,
    seed_mix: u64,
) -> Result<WrittenPartitionedData, LakehouseError> {
    let parts = split_batch_by_partition(combined, part_fields)?;
    let n = parts.len();
    let ordered = if n <= 1 {
        parts
            .into_iter()
            .enumerate()
            .map(|(pi, (tuple, dir, sub))| {
                encode_and_put_partition(backend, trimmed_loc, field_ids, file_tag, float_encoding, pi, tuple, dir, sub)
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        type PartInput = (Vec<PartitionValue>, String, RecordBatch);
        type PartOutput = (ManifestEntryRecord, Vec<PartitionValue>, u64, u64, String);
        let tasks: Mutex<Vec<Option<PartInput>>> =
            Mutex::new(parts.into_iter().map(Some).collect());
        let results: Mutex<Vec<Option<Result<PartOutput, LakehouseError>>>> =
            Mutex::new((0..n).map(|_| None).collect());
        let cursor = AtomicUsize::new(0);
        let workers = n.min(8);
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    let pi = cursor.fetch_add(1, Ordering::Relaxed);
                    if pi >= n { break; }
                    let Some((tuple, dir, sub)) = tasks.lock().unwrap_or_else(|e| e.into_inner())[pi].take() else { continue };
                    let res = encode_and_put_partition(
                        backend, trimmed_loc, field_ids, file_tag, float_encoding, pi, tuple, dir, sub,
                    );
                    results.lock().unwrap_or_else(|e| e.into_inner())[pi] = Some(res);
                });
            }
        });
        results
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
            .into_iter()
            .map(|slot| slot.unwrap_or_else(|| Err(LakehouseError::Transport("missing partition upload result".into()))))
            .collect::<Result<Vec<_>, _>>()?
    };

    let (mut mf_entries, mut tuples, mut written_rels) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let (mut added_bytes, mut hash_mix) = (0u64, seed_mix);
    let mut first_data_rel = String::new();
    for (pi, (entry, tuple, len, ch, rel)) in ordered.into_iter().enumerate() {
        hash_mix ^= ch.rotate_left((pi as u32) % 31);
        if first_data_rel.is_empty() { first_data_rel = rel.clone(); }
        written_rels.push(rel);
        added_bytes += len;
        tuples.push(tuple.clone());
        mf_entries.push((entry, tuple));
    }
    Ok(WrittenPartitionedData { mf_entries, tuples, added_bytes, hash_mix, first_data_rel, written_rels })
}

/// Pure-sync backend-agnostic Iceberg v2 committer with hidden partitions & atomic CAS.
#[derive(Debug)]
pub struct SyncIcebergV2Committer {
    backend: Arc<dyn SyncObjectBackend>,
    partition_specs: Vec<IcebergPartitionFieldSpec>,
    float_encoding: ParquetFloatEncoding,
    state: IcebergTableState,
}

impl SyncIcebergV2Committer {
    pub fn open_or_create(
        backend: Arc<dyn SyncObjectBackend>,
        table_name: impl Into<String>,
        partition_specs: Vec<IcebergPartitionFieldSpec>,
    ) -> Result<Self, LakehouseError> {
        let mut state = IcebergTableState::new(table_name.into(), backend.root_uri().to_string());
        if let Some((v, meta, manifests)) = load_latest_metadata_from_backend(backend.as_ref())? {
            state.location = meta.location.clone();
            state.apply_commit(v, meta, manifests);
        }
        Ok(Self { backend, partition_specs, float_encoding: ParquetFloatEncoding::ByteStreamSplit, state })
    }

    pub fn backend(&self) -> &Arc<dyn SyncObjectBackend> { &self.backend }
    pub fn current_version(&self) -> u64 { self.state.current_version }
    pub fn current_metadata(&self) -> Option<&TableMetadataV2> { self.state.current_metadata.as_ref() }
    pub fn active_manifests(&self) -> &[ManifestListEntry] { &self.state.active_manifests }
    pub fn find_epoch_snapshot(&self, epoch_id: u64) -> Option<&IcebergSnapshot> {
        let t = epoch_id.to_string();
        self.state.current_metadata.as_ref()?.snapshots.iter().find(|s| {
            s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(t.as_str())
        })
    }

    pub fn ensure_schema(&mut self, schema: &Schema, committed_at_ms: i64) -> Result<(u64, bool), LakehouseError> {
        let Some(mut prepared) = prepare_iceberg_schema_only(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), schema, committed_at_ms,
        )? else { return Ok((self.state.current_version, false)); };
        if !self.partition_specs.is_empty() && self.state.current_metadata.is_none() {
            let active = prepared.metadata.schemas.last().expect("schema");
            let (_, pspec, last_pid) = resolve_partition_fields(active, &self.partition_specs)?;
            prepared.metadata.partition_specs = vec![pspec];
            prepared.metadata.last_partition_id = last_pid;
            prepared.metadata_json = serde_json::to_vec_pretty(&prepared.metadata)?;
        }
        self.backend.put_if_absent(&prepared.metadata_rel_path, &prepared.metadata_json, self.state.current_version, prepared.next_version)?;
        let active = self.state.active_manifests.clone();
        self.state.apply_commit(prepared.next_version, prepared.metadata, active);
        let _ = self.backend.put("metadata/version-hint.text", format!("{}\n", prepared.next_version).as_bytes());
        Ok((prepared.next_version, true))
    }

    pub fn commit_append_batches(&mut self, epoch_id: u64, committed_at_ms: i64, batches: &[RecordBatch]) -> Result<IcebergCommitReceipt, LakehouseError> {
        if let Some(ex) = self.find_epoch_snapshot(epoch_id) {
            return Ok(IcebergCommitReceipt {
                metadata_version: self.state.current_version, snapshot_id: ex.snapshot_id,
                sequence_number: ex.sequence_number, data_file_path: String::new(), manifest_file_path: String::new(),
                manifest_list_path: ex.manifest_list.clone(),
                metadata_file_path: format!("metadata/v{}.metadata.json", self.state.current_version),
                added_records: 0, added_file_size_bytes: 0,
            });
        }
        let (mut norm, mut total_rows) = (Vec::with_capacity(batches.len()), 0u64);
        for b in batches {
            if b.num_rows() > 0 { total_rows += b.num_rows() as u64; norm.push(normalize_batch_for_iceberg(b)?); }
        }
        if total_rows == 0 { return Err(LakehouseError::InvalidInput("cannot commit zero rows".into())); }
        let prev = self.state.current_metadata.as_ref();
        let (target_schema, ice_fields, field_ids, last_col_id) = evolve_fields_from_specs(prev, unify_arrow_fields(&norm)?)?;
        let aligned: Vec<RecordBatch> = norm.iter().map(|b| align_batch_to_schema(b, &target_schema)).collect::<Result<_, _>>()?;
        let combined = concat_batches(&target_schema, &aligned)?;
        let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
        let cur_sid = match schemas.last() {
            Some(l) if l.fields == ice_fields => l.schema_id,
            Some(l) => { let id = l.schema_id + 1; schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: id, fields: ice_fields }); id }
            None => { schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields }); 0 }
        };
        let active_ice = schemas.iter().find(|s| s.schema_id == cur_sid).expect("schema");
        let active_schema_json = serde_json::to_string(active_ice)?;
        let (part_fields, pspec_list, last_pid, def_spec_id) = if let Some(pm) = prev {
            let ps = pm.partition_specs.iter().find(|s| s.spec_id == pm.default_spec_id).cloned()
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            (parse_partition_fields_from_spec(active_ice, &ps)?, pm.partition_specs.clone(), pm.last_partition_id, pm.default_spec_id)
        } else {
            let (pfs, ps, lp) = resolve_partition_fields(active_ice, &self.partition_specs)?;
            (pfs, vec![ps], lp, 0)
        };
        let next_v = self.state.current_version + 1;
        let seq = prev.map_or(1, |m| m.last_sequence_number + 1);
        let table_uuid = prev.map_or_else(|| deterministic_uuid(&self.state.table_name, &self.state.location), |m| m.table_uuid.clone());
        let parent_sid = prev.and_then(|m| m.current_snapshot_id);
        let trimmed_loc = self.state.location.trim_end_matches('/');

        let mut written = write_partitioned_parquet_files(
            self.backend.as_ref(), trimmed_loc, &combined, &field_ids, &part_fields,
            &format!("epoch_{epoch_id:020}_v{next_v}"), self.float_encoding, epoch_id,
        )?;
        let mut seed = table_uuid.as_bytes().to_vec();
        seed.extend_from_slice(&seq.to_le_bytes());
        seed.extend_from_slice(&written.hash_mix.to_le_bytes());
        let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
        if snap_id == 0 || Some(snap_id) == parent_sid { snap_id = snap_id.saturating_add(1); }
        for (e, _) in &mut written.mf_entries { e.snapshot_id = Some(snap_id); }

        let mf_avro = encode_partitioned_manifest_file(
            &written.mf_entries, &active_schema_json, cur_sid, def_spec_id, &part_fields, b"data",
        );
        let mf_hash = hash_commit_artifact(b"mf:", &table_uuid, seq, snap_id, &mf_avro);
        let mf_rel = format!("metadata/{mf_hash:016x}-m0.avro");
        self.backend.put(&mf_rel, &mf_avro)?;

        let mut active_manifests = self.state.active_manifests.clone();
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
        self.backend.put(&ml_rel, &ml_avro)?;

        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        let parent_snap = prev.and_then(|m| parent_sid.and_then(|pid| m.snapshots.iter().find(|s| s.snapshot_id == pid)));
        let psum = |k: &str| parent_snap.and_then(|s| s.summary.get(k)).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        let added_files = written.mf_entries.len() as u64;
        let summary = BTreeMap::from([
            ("operation".into(), "append".into()), ("added-data-files".into(), added_files.to_string()),
            ("added-records".into(), total_rows.to_string()), ("added-files-size".into(), written.added_bytes.to_string()),
            ("total-data-files".into(), psum("total-data-files").saturating_add(added_files).to_string()),
            ("total-delete-files".into(), psum("total-delete-files").to_string()),
            ("total-records".into(), psum("total-records").saturating_add(total_rows).to_string()),
            ("total-equality-deletes".into(), psum("total-equality-deletes").to_string()),
            ("total-files-size".into(), psum("total-files-size").saturating_add(written.added_bytes).to_string()),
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
                timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{}.metadata.json", self.state.current_version),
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
        self.backend.put_if_absent(&meta_rel, &meta_json, self.state.current_version, next_v)?;
        self.state.apply_commit(next_v, metadata, active_manifests);
        let _ = self.backend.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes());
        Ok(IcebergCommitReceipt {
            metadata_version: next_v, snapshot_id: snap_id, sequence_number: seq,
            data_file_path: written.first_data_rel, manifest_file_path: mf_rel, manifest_list_path: ml_rel,
            metadata_file_path: meta_rel, added_records: total_rows, added_file_size_bytes: written.added_bytes,
        })
    }

    pub fn commit_equality_epoch(&mut self, req: &IcebergEqualityCommitRequest<'_>) -> Result<(u64, u64, bool), LakehouseError> {
        if self.find_epoch_snapshot(req.epoch_id).is_some() { return Ok((self.state.current_version, 0, true)); }
        let Some(prep) = prepare_iceberg_equality_commit(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), &self.state.active_manifests, req, self.float_encoding,
        )? else { return Ok((self.state.current_version, 0, false)); };
        if let Some((r, b)) = &prep.data_file { self.backend.put(r, b)?; }
        if let Some((r, b)) = &prep.delete_file { self.backend.put(r, b)?; }
        if let Some((r, b)) = &prep.data_manifest { self.backend.put(r, b)?; }
        if let Some((r, b)) = &prep.delete_manifest { self.backend.put(r, b)?; }
        self.backend.put(&prep.manifest_list_rel_path, &prep.manifest_list_avro)?;
        self.backend.put_if_absent(&prep.metadata_rel_path, &prep.metadata_json, self.state.current_version, prep.next_version)?;
        self.state.apply_commit(prep.next_version, prep.metadata, prep.active_manifests);
        let _ = self.backend.put("metadata/version-hint.text", format!("{}\n", prep.next_version).as_bytes());
        Ok((prep.next_version, prep.receipt.added_data_records + prep.receipt.added_equality_deletes, false))
    }
}
