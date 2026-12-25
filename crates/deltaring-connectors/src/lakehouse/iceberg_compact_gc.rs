//! Commercial C4 — Iceberg Snapshot Expiration, Orphan File GC & Post-Commit Auto-Trigger
//! (`deltaring-connectors::lakehouse::iceberg_compact_gc`).

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_connector::{ConnectorError, JobSpec, SinkConfig, TableId};
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_list, ManifestDataFile, ManifestEntryRecord};
use crate::lakehouse::iceberg_backend::{
    load_latest_metadata_from_backend, parse_metadata_version_from_key,
};
use crate::lakehouse::iceberg_compact::{compact_iceberg_table, IcebergCompactionConfig};
use crate::lakehouse::iceberg_model::{IcebergMetadataLogEntry, IcebergTableState};
use crate::lakehouse::iceberg_partition::decode_partitioned_manifest_file;
use crate::lakehouse::iceberg_stats::extract_iceberg_file_stats;
use crate::lakehouse::iceberg_stats_fast::fast_content_hash64;
use crate::lakehouse::storage::{LocalFsBackend, SyncObjectBackend};

/// Sorts an Arrow [`RecordBatch`] by `sort_by` columns using locked `arrow_row::RowConverter` + `take_record_batch`.
pub fn sort_batch_with_row_converter(
    batch: &RecordBatch,
    sort_by: &[String],
) -> Result<RecordBatch, LakehouseError> {
    if sort_by.is_empty() || batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let mut sort_fields = Vec::with_capacity(sort_by.len());
    let mut sort_cols: Vec<ArrayRef> = Vec::with_capacity(sort_by.len());
    for col_name in sort_by {
        let idx = batch.schema().index_of(col_name).map_err(|_| {
            LakehouseError::InvalidInput(format!("compact --sort-by column '{col_name}' not found"))
        })?;
        sort_fields.push(SortField::new(batch.schema().field(idx).data_type().clone()));
        sort_cols.push(Arc::clone(batch.column(idx)));
    }
    let conv = RowConverter::new(sort_fields)?;
    let rows = conv.convert_columns(&sort_cols)?;
    let mut indices: Vec<u32> = (0..batch.num_rows() as u32).collect();
    indices.sort_by(|&a, &b| rows.row(a as usize).as_ref().cmp(rows.row(b as usize).as_ref()));
    Ok(take_record_batch(batch, &UInt32Array::from(indices))?)
}

/// Counts live small data files in the active snapshot (for `compact.auto_trigger_small_files`).
pub fn count_live_small_files(
    backend: &dyn SyncObjectBackend,
    small_file_threshold_bytes: u64,
) -> Result<usize, LakehouseError> {
    let Some((_, meta, manifests)) = load_latest_metadata_from_backend(backend)? else { return Ok(0); };
    let mut count = 0usize;
    for mle in &manifests {
        if mle.content != 0 { continue; }
        let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
        let (_, entries) = decode_partitioned_manifest_file(&backend.get(&mf_rel)?)?;
        for (e, _) in entries {
            if e.status != 2
                && e.data_file.content == 0
                && (e.data_file.file_size_in_bytes.max(0) as u64) < small_file_threshold_bytes
            {
                count += 1;
            }
        }
    }
    Ok(count)
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_compacted_chunk(
    backend: &dyn SyncObjectBackend,
    trimmed_loc: &str,
    pdir: &str,
    target_schema: &SchemaRef,
    field_ids: &[i32],
    sort_by: &[String],
    buffered: &mut Vec<RecordBatch>,
    next_v: u64,
    attempt_tag: u64,
    out_idx: u32,
) -> Result<(ManifestEntryRecord, String, u64, u64, u64), LakehouseError> {
    let merged = concat_batches(target_schema, buffered.as_slice())?;
    buffered.clear();
    let sorted = sort_batch_with_row_converter(&merged, sort_by)?;
    let nrows = sorted.num_rows() as u64;
    let slice = [sorted];
    let (pbytes, pmeta) =
        export_batches_to_parquet_with_metadata(&slice, ParquetFloatEncoding::ByteStreamSplit, true)?
            .ok_or_else(|| LakehouseError::InvalidInput("empty compacted parquet".into()))?;
    let ch = fast_content_hash64(&pbytes);
    let stats = extract_iceberg_file_stats(&slice, field_ids, &pmeta)?;
    let rel = if pdir.is_empty() {
        format!("data/compact_v{next_v}_{attempt_tag:016x}_{out_idx:04}_{ch:016x}.parquet")
    } else {
        format!("data/{pdir}/compact_v{next_v}_{attempt_tag:016x}_{out_idx:04}_{ch:016x}.parquet")
    };
    backend.put(&rel, &pbytes)?;
    let nbytes = pbytes.len() as u64;
    let entry = ManifestEntryRecord {
        status: 1, snapshot_id: None, sequence_number: None, file_sequence_number: None,
        data_file: ManifestDataFile {
            content: 0, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
            record_count: nrows as i64, file_size_in_bytes: nbytes as i64,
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
    Ok((entry, rel, nbytes, nrows, ch))
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IcebergGcReport {
    pub expired_snapshots: usize,
    pub deleted_orphan_files: usize,
}

/// Expires snapshots beyond `keep_snapshots` (preserving all `refs` and `current_snapshot_id`)
/// via atomic CAS and optionally deletes unreferenced orphan files under `data/` & `metadata/`
/// older than `orphan_min_age_ms`.
pub fn expire_snapshots_and_gc_orphans(
    backend: &Arc<dyn SyncObjectBackend>,
    keep_snapshots: usize,
    gc_orphans: bool,
    orphan_min_age_ms: u64,
    now_ms: i64,
    dry_run: bool,
    max_cas_retries: usize,
) -> Result<IcebergGcReport, LakehouseError> {
    let keep = keep_snapshots.max(1);
    let mut expired_snapshots = 0usize;

    let (mut cur_v, mut meta) = match load_latest_metadata_from_backend(backend.as_ref())? {
        Some((v, m, _)) => (v, m),
        None => return Ok(IcebergGcReport::default()),
    };

    // 1. Snapshot expiration via CAS
    for attempt in 0..=max_cas_retries {
        let mut pinned: HashSet<i64> = HashSet::new();
        if let Some(cid) = meta.current_snapshot_id {
            pinned.insert(cid);
        }
        for r in meta.refs.values() {
            pinned.insert(r.snapshot_id);
        }
        let mut ordered: Vec<(i64, i64)> = meta
            .snapshots
            .iter()
            .map(|s| (s.sequence_number, s.snapshot_id))
            .collect();
        ordered.sort_by(|a, b| b.cmp(a));
        for (_, sid) in ordered.into_iter().take(keep) {
            pinned.insert(sid);
        }

        let to_expire = meta.snapshots.iter().filter(|s| !pinned.contains(&s.snapshot_id)).count();
        if to_expire == 0 {
            break;
        }
        expired_snapshots = to_expire;
        if dry_run {
            break;
        }

        let next_v = cur_v + 1;
        let trimmed_loc = meta.location.trim_end_matches('/').to_string();
        let mut next_meta = meta.clone();
        next_meta.snapshots.retain(|s| pinned.contains(&s.snapshot_id));
        next_meta.snapshot_log.retain(|l| pinned.contains(&l.snapshot_id));
        next_meta.last_updated_ms = now_ms;
        next_meta.metadata_log.push(IcebergMetadataLogEntry {
            timestamp_ms: meta.last_updated_ms,
            metadata_file: format!("{trimmed_loc}/metadata/v{cur_v}.metadata.json"),
        });
        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        let meta_json = serde_json::to_vec_pretty(&next_meta)?;
        match backend.put_if_absent(&meta_rel, &meta_json, cur_v, next_v) {
            Ok(()) => {
                let _ = backend.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes());
                cur_v = next_v;
                meta = next_meta;
                break;
            }
            Err(LakehouseError::OptimisticLockConflict { .. }) if attempt < max_cas_retries => {
                if let Some((v, m, _)) = load_latest_metadata_from_backend(backend.as_ref())? {
                    cur_v = v;
                    meta = m;
                    continue;
                }
                break;
            }
            Err(e) => return Err(e),
        }
    }

    if !gc_orphans {
        return Ok(IcebergGcReport { expired_snapshots, deleted_orphan_files: 0 });
    }

    // 2. Build exact reachable relative-path set across ALL retained snapshots,
    // `metadata_log` entries, and `v{hint..=cur_v}` so a lagging `version-hint.text` can never brick the table.
    let prior_hint_v: Option<u64> = backend
        .get_if_exists("metadata/version-hint.text")?
        .and_then(|raw| std::str::from_utf8(&raw).ok().and_then(|s| s.trim().parse::<u64>().ok()))
        .filter(|&v| v > 0);
    if let Some(hv) = prior_hint_v {
        if hv > cur_v {
            return Err(LakehouseError::OptimisticLockConflict {
                expected_version: cur_v,
                next_version: hv,
            });
        }
    }
    let mut live_paths: HashSet<String> = HashSet::new();
    live_paths.insert("metadata/version-hint.text".into());
    live_paths.insert(format!("metadata/v{cur_v}.metadata.json"));
    for entry in &meta.metadata_log {
        if let Ok(rel) = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &entry.metadata_file) {
            live_paths.insert(rel);
        }
    }
    if let Some(hv) = prior_hint_v {
        if hv <= cur_v {
            for v in hv..=cur_v {
                live_paths.insert(format!("metadata/v{v}.metadata.json"));
            }
        }
    }

    let retained_snaps: Vec<_> = if dry_run && expired_snapshots > 0 {
        let mut pinned: HashSet<i64> = HashSet::new();
        if let Some(cid) = meta.current_snapshot_id { pinned.insert(cid); }
        for r in meta.refs.values() { pinned.insert(r.snapshot_id); }
        let mut ordered: Vec<(i64, i64)> = meta.snapshots.iter().map(|s| (s.sequence_number, s.snapshot_id)).collect();
        ordered.sort_by(|a, b| b.cmp(a));
        for (_, sid) in ordered.into_iter().take(keep) { pinned.insert(sid); }
        meta.snapshots.iter().filter(|s| pinned.contains(&s.snapshot_id)).cloned().collect()
    } else {
        meta.snapshots.clone()
    };

    // Fail-closed reachability graph: ANY missing/unreadable/corrupt manifest aborts GC
    // BEFORE step 3 deletes a single file, preventing catastrophic live-data loss!
    for snap in &retained_snaps {
        let ml_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list)?;
        live_paths.insert(ml_rel.clone());
        let ml_bytes = backend.get(&ml_rel)?;
        let ml_entries = decode_manifest_list(&ml_bytes)?;
        for mle in &ml_entries {
            let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
            live_paths.insert(mf_rel.clone());
            let mf_bytes = backend.get(&mf_rel)?;
            let (_, entries) = decode_partitioned_manifest_file(&mf_bytes)?;
            for (e, _) in entries {
                if e.status != 2 {
                    let f_rel = IcebergTableState::manifest_rel_path_from_uri(
                        &meta.location,
                        &e.data_file.file_path,
                    )?;
                    live_paths.insert(f_rel);
                }
            }
        }
    }

    // List `metadata/` BEFORE advancing `version-hint.text` or deleting anything so a concurrent
    // writer that already committed `v{n > cur_v}` aborts GC fail-closed instead of losing data.
    let meta_objects = backend.list_prefix("metadata/")?;
    if let Some(newer_v) = meta_objects
        .iter()
        .filter(|o| o.key.starts_with("metadata/"))
        .filter_map(|o| parse_metadata_version_from_key(&o.key))
        .find(|&v| v > cur_v)
    {
        return Err(LakehouseError::OptimisticLockConflict {
            expected_version: cur_v,
            next_version: newer_v,
        });
    }

    // Advance `version-hint.text` to `cur_v` BEFORE deleting any older metadata/orphan files so a
    // lagging hint can never point at a deleted version. Never regress `version-hint.text` backwards.
    if !dry_run && prior_hint_v.is_none_or(|hv| hv < cur_v) {
        backend.put("metadata/version-hint.text", format!("{cur_v}\n").as_bytes())?;
    }

    // 3. Scan `data/` and `metadata/` and delete unreferenced orphan files older than `orphan_min_age_ms`
    let data_objects = backend.list_prefix("data/")?;
    let mut deleted_orphan_files = 0usize;
    for (prefix, objects) in [("data/", data_objects), ("metadata/", meta_objects)] {
        for obj in objects {
            if !obj.key.starts_with(prefix) || live_paths.contains(&obj.key) {
                continue;
            }
            let age_ok = if orphan_min_age_ms == 0 {
                true
            } else {
                obj.last_modified_ms
                    .is_some_and(|mt| now_ms.saturating_sub(mt) >= orphan_min_age_ms as i64)
            };
            if !age_ok {
                continue;
            }
            if obj.key.ends_with(".tmp") && orphan_min_age_ms > 0 {
                continue;
            }
            if !dry_run {
                backend.delete(&obj.key)?;
            }
            deleted_orphan_files += 1;
        }
    }

    Ok(IcebergGcReport { expired_snapshots, deleted_orphan_files })
}

/// Optional low-priority post-commit compaction trigger called strictly between epochs inside `deltaring run`
/// when `compact.auto_trigger_small_files` is configured on an Iceberg sink job.
pub fn maybe_auto_compact_iceberg_sink(
    spec: &JobSpec,
    target_table: &TableId,
) -> Result<bool, ConnectorError> {
    let Some(ref compact_cfg) = spec.compact else { return Ok(false); };
    let Some(threshold) = compact_cfg.auto_trigger_small_files else { return Ok(false); };
    let backend = match &spec.sink {
        SinkConfig::Iceberg { path, s3, table_name, .. } => {
            if let Some(ref s) = s3 {
                let mut scoped = s.clone();
                if table_name.is_none() {
                    scoped.prefix = if scoped.prefix.is_empty() {
                        format!("{}/{}", target_table.namespace, target_table.name)
                    } else {
                        format!("{}/{}/{}", scoped.prefix.trim_end_matches('/'), target_table.namespace, target_table.name)
                    };
                }
                crate::factory_m2::build_s3_backend(&scoped)?
            } else {
                let root = if table_name.is_some() {
                    path.clone()
                } else {
                    path.join(&target_table.namespace).join(&target_table.name)
                };
                Arc::new(LocalFsBackend::open_or_create(root)?)
            }
        }
        _ => return Ok(false),
    };

    let small_bytes = compact_cfg.small_file_mb.saturating_mul(1024 * 1024);
    let live_small = count_live_small_files(backend.as_ref(), small_bytes)?;
    if live_small < threshold {
        return Ok(false);
    }
    let cfg = IcebergCompactionConfig {
        target_file_size_bytes: compact_cfg.target_file_mb.saturating_mul(1024 * 1024),
        small_file_threshold_bytes: small_bytes,
        min_input_files: compact_cfg.min_input_files.min(threshold).max(1),
        max_input_files_per_partition: Some(threshold.max(16)),
        sort_by: compact_cfg.sort_by.clone(),
        keep_snapshots: compact_cfg.keep_snapshots,
        gc_orphans: compact_cfg.gc_orphans,
        orphan_min_age_ms: compact_cfg.orphan_min_age_ms,
        ..IcebergCompactionConfig::default()
    };
    let report = compact_iceberg_table(&backend, &target_table.qualified_name(), &cfg)?;
    Ok(report.partitions_compacted > 0)
}
