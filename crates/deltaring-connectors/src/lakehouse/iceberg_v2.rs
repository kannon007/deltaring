//! Pure-sync Local Filesystem Iceberg v2 Optimistic-CAS Committer (`LocalIcebergV2Committer`).

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use deltaring_connector::{ConnectorError, LakehouseTableSink, SinkCommitReceipt};
use deltaring_core::deterministic_hash64;
use deltaring_ring::ParquetFloatEncoding;
use deltaring_state::{sync_parent_dir, write_file_atomic as state_write_file_atomic};

use crate::lakehouse::avro_ocf::{decode_manifest_list, encode_manifest_list};
use crate::lakehouse::iceberg_delete::{
    prepare_iceberg_equality_commit, IcebergEqualityCommitReceipt, IcebergEqualityCommitRequest,
};
use crate::lakehouse::iceberg_meta::{
    deterministic_uuid, hash_commit_artifact, prepare_iceberg_commit, prepare_iceberg_schema_only,
    IcebergCommitReceipt, IcebergCommitRequest, IcebergMetadataLogEntry, IcebergPartitionSpec,
    IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef, IcebergTableState,
    TableMetadataV2,
};
use crate::lakehouse::iceberg_model::default_sort_orders;
use crate::lakehouse::LakehouseError;

#[cfg(feature = "lakehouse-cloud")]
pub use crate::lakehouse::iceberg_cloud::CloudIcebergV2Committer;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn unique_tmp_path(target: &Path, bytes: &[u8]) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tag = deterministic_hash64(bytes) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let name = target.file_name().and_then(|s| s.to_str()).unwrap_or("deltaring");
    target.with_file_name(format!(".{name}.{}.{tag:016x}.tmp", std::process::id()))
}

fn write_tmp_synced(tmp_path: &Path, bytes: &[u8], create_new: bool) -> Result<(), LakehouseError> {
    let res = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true);
        if create_new { opts.create_new(true); } else { opts.create(true).truncate(true); }
        let mut f = opts.open(tmp_path)?;
        f.write_all(bytes)?;
        f.sync_all()
    })();
    if let Err(e) = res {
        let _ = fs::remove_file(tmp_path);
        return Err(LakehouseError::Io(e));
    }
    Ok(())
}

fn write_file_atomic(target: &Path, bytes: &[u8]) -> Result<(), LakehouseError> {
    state_write_file_atomic(target, bytes).map_err(LakehouseError::Io)
}

fn write_file_cas_hardlink(target: &Path, bytes: &[u8], expected_v: u64, next_v: u64) -> Result<(), LakehouseError> {
    if let Some(parent) = target.parent() { fs::create_dir_all(parent)?; }
    let tmp_path = unique_tmp_path(target, bytes);
    write_tmp_synced(&tmp_path, bytes, true)?;
    let conflict = || LakehouseError::OptimisticLockConflict { expected_version: expected_v, next_version: next_v };
    match fs::hard_link(&tmp_path, target) {
        Ok(()) => { let _ = fs::remove_file(&tmp_path); sync_parent_dir(target).map_err(LakehouseError::Io) }
        Err(e) if e.kind() == ErrorKind::AlreadyExists => { let _ = fs::remove_file(&tmp_path); Err(conflict()) }
        Err(e) if e.kind() == ErrorKind::Unsupported => {
            let claim_dir = target.parent().unwrap_or_else(|| Path::new(".")).join(format!(".cas_v{next_v}.claim"));
            if let Err(e2) = fs::create_dir(&claim_dir) {
                let _ = fs::remove_file(&tmp_path);
                return Err(if e2.kind() == ErrorKind::AlreadyExists { conflict() } else { LakehouseError::Io(e2) });
            }
            let res = if target.exists() {
                let _ = fs::remove_file(&tmp_path); Err(conflict())
            } else if let Err(e2) = fs::rename(&tmp_path, target) {
                let _ = fs::remove_file(&tmp_path); Err(LakehouseError::Io(e2))
            } else { sync_parent_dir(target).map_err(LakehouseError::Io) };
            let _ = fs::remove_dir(&claim_dir);
            res
        }
        Err(e) => { let _ = fs::remove_file(&tmp_path); Err(LakehouseError::Io(e)) }
    }
}

fn local_table_location_uri(table_root: &Path) -> Result<String, LakehouseError> {
    let abs = if table_root.is_absolute() { table_root.to_path_buf() } else { std::env::current_dir()?.join(table_root) };
    let canonical = fs::canonicalize(&abs).unwrap_or(abs);
    let raw = canonical.to_string_lossy();
    let stripped = if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        format!("//{unc}")
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw.into_owned()
    };
    let slashed = stripped.replace('\\', "/");
    Ok(format!("file:///{}", slashed.trim_start_matches('/').trim_end_matches('/')))
}

pub(crate) fn current_manifest_rel_path(meta: &TableMetadataV2) -> Result<Option<String>, LakehouseError> {
    let Some(snap_id) = meta.current_snapshot_id else { return Ok(None); };
    let snap = meta.snapshots.iter().find(|s| s.snapshot_id == snap_id)
        .ok_or_else(|| LakehouseError::InvalidInput(format!("missing current snapshot {snap_id}")))?;
    IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list).map(Some)
}

/// Pure-sync local filesystem Iceberg v2 committer with atomic hard-link CAS.
#[derive(Debug)]
pub struct LocalIcebergV2Committer {
    table_root: PathBuf,
    float_encoding: ParquetFloatEncoding,
    state: IcebergTableState,
}

impl LocalIcebergV2Committer {
    pub fn open_or_create(table_root: impl Into<PathBuf>, table_name: impl Into<String>) -> Result<Self, LakehouseError> {
        let (table_root, table_name) = (table_root.into(), table_name.into());
        fs::create_dir_all(table_root.join("data"))?;
        fs::create_dir_all(table_root.join("metadata"))?;
        let location = local_table_location_uri(&table_root)?;
        let mut state = IcebergTableState::new(table_name, location);
        let meta_dir = table_root.join("metadata");
        let start_v: u64 = match fs::read_to_string(meta_dir.join("version-hint.text")) {
            Ok(raw) => raw.trim().parse()
                .map_err(|_| LakehouseError::InvalidInput(format!("corrupt version-hint.text: '{raw}'")))?,
            Err(e) if e.kind() == ErrorKind::NotFound => 0,
            Err(e) => return Err(LakehouseError::Io(e)),
        };

        let mut latest_v = start_v;
        let mut latest_bytes = if start_v > 0 {
            Some(fs::read(meta_dir.join(format!("v{start_v}.metadata.json")))?)
        } else { None };
        let mut probe_v = start_v.saturating_add(1);
        loop {
            match fs::read(meta_dir.join(format!("v{probe_v}.metadata.json"))) {
                Ok(bytes) => { latest_v = probe_v; latest_bytes = Some(bytes); probe_v = probe_v.saturating_add(1); }
                Err(e) if e.kind() == ErrorKind::NotFound => break,
                Err(e) => return Err(LakehouseError::Io(e)),
            }
        }
        if let Some(meta_bytes) = latest_bytes {
            let metadata: TableMetadataV2 = serde_json::from_slice(&meta_bytes)?;
            let active_manifests = match current_manifest_rel_path(&metadata)? {
                Some(rel) => decode_manifest_list(&fs::read(table_root.join(rel))?)?,
                None => Vec::new(),
            };
            state.location = metadata.location.clone();
            state.apply_commit(latest_v, metadata, active_manifests);
        }
        Ok(Self { table_root, float_encoding: ParquetFloatEncoding::ByteStreamSplit, state })
    }

    pub fn with_float_encoding(mut self, encoding: ParquetFloatEncoding) -> Self { self.float_encoding = encoding; self }
    pub fn float_encoding(&self) -> ParquetFloatEncoding { self.float_encoding }
    pub fn table_root(&self) -> &Path { &self.table_root }
    pub fn current_version(&self) -> u64 { self.state.current_version }
    pub fn current_metadata(&self) -> Option<&TableMetadataV2> { self.state.current_metadata.as_ref() }

    pub fn find_epoch_snapshot(&self, epoch_id: u64) -> Option<&IcebergSnapshot> {
        let target = epoch_id.to_string();
        self.state.current_metadata.as_ref()?.snapshots.iter().find(|s| {
            s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(target.as_str())
        })
    }

    /// Auto-creates an empty Iceberg v2 table or commits a 0-row metadata schema evolution.
    pub fn ensure_schema(&mut self, schema: &Schema, committed_at_ms: i64) -> Result<(u64, bool), LakehouseError> {
        let Some(prepared) = prepare_iceberg_schema_only(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), schema, committed_at_ms,
        )? else {
            return Ok((self.state.current_version, false));
        };
        write_file_cas_hardlink(
            &self.table_root.join(&prepared.metadata_rel_path), &prepared.metadata_json,
            self.state.current_version, prepared.next_version,
        )?;
        let active = self.state.active_manifests.clone();
        self.state.apply_commit(prepared.next_version, prepared.metadata, active);
        let _ = write_file_atomic(&self.table_root.join("metadata/version-hint.text"), format!("{}\n", prepared.next_version).as_bytes());
        Ok((prepared.next_version, true))
    }

    pub fn commit_epoch(&mut self, req: &IcebergCommitRequest<'_>) -> Result<IcebergCommitReceipt, LakehouseError> {
        if let Some(existing) = self.find_epoch_snapshot(req.epoch_id) {
            let manifest_list_path = IcebergTableState::manifest_rel_path_from_uri(
                &self.state.location,
                &existing.manifest_list,
            )
            .unwrap_or_else(|_| existing.manifest_list.clone());
            return Ok(IcebergCommitReceipt {
                metadata_version: self.state.current_version,
                snapshot_id: existing.snapshot_id,
                sequence_number: existing.sequence_number,
                data_file_path: String::new(),
                manifest_file_path: String::new(),
                manifest_list_path,
                metadata_file_path: format!("metadata/v{}.metadata.json", self.state.current_version),
                added_records: 0,
                added_file_size_bytes: 0,
            });
        }
        let prepared = prepare_iceberg_commit(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), &self.state.active_manifests, req, self.float_encoding,
        )?;
        write_file_atomic(&self.table_root.join(&prepared.data_rel_path), &prepared.parquet_bytes)?;
        write_file_atomic(&self.table_root.join(&prepared.manifest_file_rel_path), &prepared.manifest_file_avro)?;
        write_file_atomic(&self.table_root.join(&prepared.manifest_list_rel_path), &prepared.manifest_list_avro)?;
        write_file_cas_hardlink(
            &self.table_root.join(&prepared.metadata_rel_path), &prepared.metadata_json,
            self.state.current_version, prepared.next_version,
        )?;
        self.state.apply_commit(prepared.next_version, prepared.metadata, prepared.active_manifests);
        let _ = write_file_atomic(&self.table_root.join("metadata/version-hint.text"), format!("{}\n", prepared.next_version).as_bytes());
        Ok(prepared.receipt)
    }

    /// Commits a full-table Iceberg v2 `overwrite` snapshot replacing all active manifests
    /// (supports both non-empty replacement batches and 0-row `TRUNCATE` / empty `OverwriteTable`).
    pub fn commit_overwrite_epoch(
        &mut self,
        epoch_id: u64,
        committed_at_ms: i64,
        batches: &[RecordBatch],
    ) -> Result<(u64, u64, bool), LakehouseError> {
        if self.find_epoch_snapshot(epoch_id).is_some() {
            return Ok((self.state.current_version, 0, true));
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
            write_file_atomic(&self.table_root.join(&prepared.data_rel_path), &prepared.parquet_bytes)?;
            write_file_atomic(&self.table_root.join(&prepared.manifest_file_rel_path), &prepared.manifest_file_avro)?;
            write_file_atomic(&self.table_root.join(&prepared.manifest_list_rel_path), &prepared.manifest_list_avro)?;
            write_file_cas_hardlink(
                &self.table_root.join(&prepared.metadata_rel_path), &prepared.metadata_json,
                self.state.current_version, prepared.next_version,
            )?;
            self.state.apply_commit(prepared.next_version, prepared.metadata, prepared.active_manifests);
            let _ = write_file_atomic(&self.table_root.join("metadata/version-hint.text"), format!("{}\n", prepared.next_version).as_bytes());
            return Ok((prepared.next_version, prepared.receipt.added_records, false));
        }

        let prev = self.state.current_metadata.as_ref();
        let next_version = self.state.current_version + 1;
        let sequence_number = prev.map_or(1, |m| m.last_sequence_number + 1);
        let trimmed_loc = self.state.location.trim_end_matches('/').to_string();
        let table_uuid = prev.map_or_else(|| deterministic_uuid(&self.state.table_name, &self.state.location), |m| m.table_uuid.clone());
        let parent_snapshot_id = prev.and_then(|m| m.current_snapshot_id);
        let mut snapshot_id = (hash_commit_artifact(b"ovw:", &table_uuid, sequence_number, epoch_id as i64, &[]) & (i64::MAX as u64)) as i64;
        if snapshot_id == 0 || Some(snapshot_id) == parent_snapshot_id { snapshot_id = snapshot_id.saturating_add(1); }

        let manifest_list_avro = encode_manifest_list(&[], snapshot_id, parent_snapshot_id, sequence_number);
        let ml_hash = hash_commit_artifact(b"ml:", &table_uuid, sequence_number, snapshot_id, &manifest_list_avro);
        let manifest_list_rel_path = format!("metadata/snap-{snapshot_id}-1-{ml_hash:016x}.avro");
        let metadata_rel_path = format!("metadata/v{next_version}.metadata.json");
        let schemas = prev.map_or_else(|| vec![IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: Vec::new() }], |m| m.schemas.clone());
        let current_schema_id = prev.map_or(0, |m| m.current_schema_id);
        let summary = std::collections::BTreeMap::from([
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
            snapshot_id, parent_snapshot_id, sequence_number, timestamp_ms: committed_at_ms,
            manifest_list: format!("{trimmed_loc}/{manifest_list_rel_path}"), summary, schema_id: current_schema_id,
        });
        let mut snapshot_log = prev.map_or_else(Vec::new, |m| m.snapshot_log.clone());
        snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: committed_at_ms, snapshot_id });
        let mut metadata_log = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
        if let Some(pm) = prev {
            metadata_log.push(IcebergMetadataLogEntry {
                timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{}.metadata.json", self.state.current_version),
            });
        }
        let mut refs = prev.map_or_else(std::collections::BTreeMap::new, |m| m.refs.clone());
        refs.insert("main".into(), IcebergSnapshotRef { snapshot_id, ref_type: "branch".into() });
        let metadata = TableMetadataV2 {
            format_version: 2, table_uuid, location: trimmed_loc,
            last_sequence_number: sequence_number, last_updated_ms: committed_at_ms,
            last_column_id: prev.map_or(0, |m| m.last_column_id), current_schema_id, schemas,
            default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
            last_partition_id: 999, default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
            sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
            properties: prev.map_or_else(std::collections::BTreeMap::new, |m| m.properties.clone()),
            current_snapshot_id: Some(snapshot_id), refs, snapshots, snapshot_log, metadata_log,
        };
        let metadata_json = serde_json::to_vec_pretty(&metadata)?;
        write_file_atomic(&self.table_root.join(&manifest_list_rel_path), &manifest_list_avro)?;
        write_file_cas_hardlink(&self.table_root.join(&metadata_rel_path), &metadata_json, self.state.current_version, next_version)?;
        self.state.apply_commit(next_version, metadata, Vec::new());
        let _ = write_file_atomic(&self.table_root.join("metadata/version-hint.text"), format!("{next_version}\n").as_bytes());
        Ok((next_version, 0, false))
    }

    /// Atomically commits an Iceberg v2 Equality Delete and/or Merge-on-Read Upsert snapshot,
    /// returning an idempotent `skipped_duplicate = true` receipt if `deltaring.epoch_id` is already present.
    pub fn commit_equality_epoch(
        &mut self,
        req: &IcebergEqualityCommitRequest<'_>,
    ) -> Result<IcebergEqualityCommitReceipt, LakehouseError> {
        if let Some(existing) = self.find_epoch_snapshot(req.epoch_id) {
            return Ok(IcebergEqualityCommitReceipt {
                metadata_version: self.state.current_version,
                snapshot_id: existing.snapshot_id,
                sequence_number: existing.sequence_number,
                added_data_records: 0,
                added_equality_deletes: 0,
                skipped_duplicate: true,
            });
        }
        let Some(prepared) = prepare_iceberg_equality_commit(
            &self.state.table_name, &self.state.location, self.state.current_version,
            self.state.current_metadata.as_ref(), &self.state.active_manifests, req, self.float_encoding,
        )? else {
            return Ok(IcebergEqualityCommitReceipt {
                metadata_version: self.state.current_version, snapshot_id: 0, sequence_number: 0,
                added_data_records: 0, added_equality_deletes: 0, skipped_duplicate: false,
            });
        };
        if let Some((rel, bytes)) = &prepared.data_file {
            write_file_atomic(&self.table_root.join(rel), bytes)?;
        }
        if let Some((rel, bytes)) = &prepared.delete_file {
            write_file_atomic(&self.table_root.join(rel), bytes)?;
        }
        if let Some((rel, bytes)) = &prepared.data_manifest {
            write_file_atomic(&self.table_root.join(rel), bytes)?;
        }
        if let Some((rel, bytes)) = &prepared.delete_manifest {
            write_file_atomic(&self.table_root.join(rel), bytes)?;
        }
        write_file_atomic(&self.table_root.join(&prepared.manifest_list_rel_path), &prepared.manifest_list_avro)?;
        write_file_cas_hardlink(
            &self.table_root.join(&prepared.metadata_rel_path), &prepared.metadata_json,
            self.state.current_version, prepared.next_version,
        )?;
        self.state.apply_commit(prepared.next_version, prepared.metadata, prepared.active_manifests);
        let _ = write_file_atomic(&self.table_root.join("metadata/version-hint.text"), format!("{}\n", prepared.next_version).as_bytes());
        Ok(prepared.receipt)
    }
}

impl LakehouseTableSink for LocalIcebergV2Committer {
    fn sink_kind(&self) -> &'static str { "iceberg-v2" }

    fn ensure_table_schema(&mut self, schema: &SchemaRef, _pk_columns: &[String], committed_at_ms: i64) -> Result<bool, ConnectorError> {
        Ok(self.ensure_schema(schema.as_ref(), committed_at_ms)?.1)
    }

    fn write_epoch(&mut self, epoch_id: u64, committed_at_ms: i64, batches: &[RecordBatch], _pk_columns: &[String]) -> Result<SinkCommitReceipt, ConnectorError> {
        let prev_schema_id = self.current_metadata().map(|m| m.current_schema_id);
        let prev_ver = self.current_version();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if total_rows == 0 {
            let changed = if let Some(first) = batches.first() {
                self.ensure_schema(first.schema().as_ref(), committed_at_ms)?.1
            } else { false };
            return Ok(SinkCommitReceipt {
                sink_kind: self.sink_kind(), version_or_epoch: self.current_version(),
                rows_written: 0, schema_changed: changed,
            });
        }
        let receipt = self.commit_epoch(&IcebergCommitRequest { epoch_id, committed_at_ms, batches })?;
        let new_schema_id = self.current_metadata().map(|m| m.current_schema_id);
        Ok(SinkCommitReceipt {
            sink_kind: self.sink_kind(),
            version_or_epoch: receipt.metadata_version,
            rows_written: receipt.added_records,
            schema_changed: prev_ver == 0 || prev_schema_id != new_schema_id,
        })
    }
}
