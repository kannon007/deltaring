//! Commercial C4 — JVM-Free Single-Binary Apache Iceberg v2 Small-File Compactor
//! (`deltaring-connectors::lakehouse::iceberg_compact`).
//!
//! Pure-Arrow streaming merge + Equality Delete cancellation + `arrow_row` sorting (ZERO `arrow-ord`,
//! ZERO JVM, ZERO L0/L1 core rewrite!), operating identically over Local FS and S3 (`SyncObjectBackend`):
//! - Partition-aware planning (`size < small_file_threshold_bytes` OR applicable Equality Deletes)
//! - Safe Equality-Delete drop rule: preserves any delete file at `del_seq` needed by older
//!   uncompacted data files (`data_seq < del_seq`) during partial compaction!
//! - Atomic CAS `replace` commit (`hard_link` / S3 `If-None-Match: *`) with uncommitted-file cleanup
//!   and reload+retry on `OptimisticLockConflict`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_select::take::take_record_batch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::ManifestEntryRecord;
use crate::lakehouse::iceberg_backend::load_latest_metadata_from_backend;
use crate::lakehouse::iceberg_backend_source::load_backend_eq_delete_set;
use crate::lakehouse::iceberg_compact_commit::{
    write_compaction_manifests_and_metadata, CompactSnapshotInput,
};
use crate::lakehouse::iceberg_compact_gc::{
    expire_snapshots_and_gc_orphans, flush_compacted_chunk,
};
pub use crate::lakehouse::iceberg_compact_gc::{
    count_live_small_files, sort_batch_with_row_converter,
};
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergTableState};
use crate::lakehouse::iceberg_parquet_scan::{
    iceberg_schema_to_arrow, project_parquet_batch_by_field_id,
};
use crate::lakehouse::iceberg_partition::{
    decode_partitioned_manifest_file, format_partition_dir, parse_partition_fields_from_spec,
    PartitionValue,
};
use crate::lakehouse::iceberg_source::IcebergEqDeleteRef;
use crate::lakehouse::storage::SyncObjectBackend;

#[derive(Clone, Debug)]
pub struct IcebergCompactionConfig {
    pub target_file_size_bytes: u64,
    pub small_file_threshold_bytes: u64,
    pub min_input_files: usize,
    pub max_input_files_per_partition: Option<usize>,
    pub max_memory_bytes: u64,
    pub sort_by: Vec<String>,
    pub keep_snapshots: usize,
    pub gc_orphans: bool,
    pub orphan_min_age_ms: u64,
    pub dry_run: bool,
    pub max_cas_retries: usize,
    pub committed_at_ms: Option<i64>,
}

impl Default for IcebergCompactionConfig {
    fn default() -> Self {
        Self {
            target_file_size_bytes: 128 * 1024 * 1024,
            small_file_threshold_bytes: 64 * 1024 * 1024,
            min_input_files: 4,
            max_input_files_per_partition: None,
            max_memory_bytes: 256 * 1024 * 1024,
            sort_by: Vec::new(),
            keep_snapshots: 5,
            gc_orphans: false,
            orphan_min_age_ms: 86_400_000,
            dry_run: false,
            max_cas_retries: 3,
            committed_at_ms: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IcebergCompactionReport {
    pub table: String,
    pub dry_run: bool,
    pub partitions_planned: usize,
    pub partitions_compacted: usize,
    pub input_data_files: usize,
    pub input_delete_files_dropped: usize,
    pub input_delete_files_retained: usize,
    pub output_data_files: usize,
    pub input_rows: u64,
    pub output_rows: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub new_snapshot_id: Option<i64>,
    pub cas_retries: usize,
    pub expired_snapshots: usize,
    pub deleted_orphan_files: usize,
}

#[derive(Clone)]
pub(crate) struct LiveDataFile {
    pub rel_path: String,
    pub entry: ManifestEntryRecord,
    pub pvals: Vec<PartitionValue>,
    pub data_seq: i64,
    pub size_bytes: u64,
    pub record_count: u64,
}

#[derive(Clone)]
pub(crate) struct LiveDeleteFile {
    pub rel_path: String,
    pub entry: ManifestEntryRecord,
    pub pvals: Vec<PartitionValue>,
    pub del_seq: i64,
    pub equality_ids: Vec<i32>,
}

fn now_epoch_ms(override_ms: Option<i64>) -> i64 {
    override_ms.unwrap_or_else(|| {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
    })
}

fn delete_applies_to_partition(del_pvals: &[PartitionValue], data_pvals: &[PartitionValue]) -> bool {
    del_pvals.is_empty() || del_pvals == data_pvals
}

/// Executes partition-aware Iceberg v2 small-file compaction, Equality Delete cancellation,
/// optional `arrow_row` sorting, atomic CAS `replace` commit, and optional snapshot/orphan GC.
pub fn compact_iceberg_table(
    backend: &Arc<dyn SyncObjectBackend>,
    table_name: &str,
    cfg: &IcebergCompactionConfig,
) -> Result<IcebergCompactionReport, LakehouseError> {
    let ts_ms = now_epoch_ms(cfg.committed_at_ms);
    let mut cas_retries = 0usize;

    for attempt in 0..=cfg.max_cas_retries {
        let Some((cur_v, meta, active_manifests)) = load_latest_metadata_from_backend(backend.as_ref())? else {
            return Ok(IcebergCompactionReport { table: table_name.into(), dry_run: cfg.dry_run, ..Default::default() });
        };
        if meta.current_snapshot_id.is_none() {
            return Ok(IcebergCompactionReport { table: table_name.into(), dry_run: cfg.dry_run, ..Default::default() });
        }
        let active_ice = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id)
            .ok_or_else(|| LakehouseError::InvalidInput("missing active Iceberg schema".into()))?;
        let active_schema_json = serde_json::to_string(active_ice)?;
        let target_schema = iceberg_schema_to_arrow(active_ice)?;
        let field_ids: Vec<i32> = active_ice.fields.iter().map(|f| f.id).collect();
        let pspec = meta.partition_specs.iter().find(|s| s.spec_id == meta.default_spec_id).cloned()
            .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
        let part_fields = parse_partition_fields_from_spec(active_ice, &pspec)?;

        let (mut live_data, mut live_dels) = (Vec::new(), Vec::new());
        for mle in &active_manifests {
            let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
            let (_, entries) = decode_partitioned_manifest_file(&backend.get(&mf_rel)?)?;
            for (mut e, pvals) in entries {
                if e.status == 2 { continue; }
                let eff_seq = e.sequence_number.unwrap_or(mle.sequence_number);
                let eff_fseq = e.file_sequence_number.unwrap_or(eff_seq);
                let eff_snap = e.snapshot_id.unwrap_or(mle.added_snapshot_id);
                e.sequence_number = Some(eff_seq);
                e.file_sequence_number = Some(eff_fseq);
                e.snapshot_id = Some(eff_snap);
                let f_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &e.data_file.file_path)?;
                match e.data_file.content {
                    0 => live_data.push(LiveDataFile {
                        rel_path: f_rel, size_bytes: e.data_file.file_size_in_bytes.max(0) as u64,
                        record_count: e.data_file.record_count.max(0) as u64, data_seq: eff_seq, entry: e, pvals,
                    }),
                    2 => {
                        let ids = e.data_file.equality_ids.clone().unwrap_or_default();
                        if !ids.is_empty() {
                            live_dels.push(LiveDeleteFile { rel_path: f_rel, del_seq: eff_seq, equality_ids: ids, entry: e, pvals });
                        }
                    }
                    _ => {}
                }
            }
        }

        let mut by_part: BTreeMap<Vec<PartitionValue>, Vec<LiveDataFile>> = BTreeMap::new();
        for df in live_data { by_part.entry(df.pvals.clone()).or_default().push(df); }

        let mut planned_parts: Vec<(Vec<PartitionValue>, Vec<LiveDataFile>)> = Vec::new();
        let mut uncompacted_data: Vec<LiveDataFile> = Vec::new();
        let (mut input_files, mut input_rows, mut bytes_before) = (0usize, 0u64, 0u64);

        for (pvals, mut files) in by_part {
            files.sort_by(|a, b| a.data_seq.cmp(&b.data_seq).then(a.size_bytes.cmp(&b.size_bytes)).then(a.rel_path.cmp(&b.rel_path)));
            let mut cands = Vec::new();
            let mut rest = Vec::new();
            let mut any_has_del = false;
            for f in files {
                let has_del = live_dels.iter().any(|d| delete_applies_to_partition(&d.pvals, &pvals) && d.del_seq > f.data_seq);
                let eligible = f.size_bytes < cfg.small_file_threshold_bytes || has_del;
                let within_cap = cfg.max_input_files_per_partition.is_none_or(|cap| cands.len() < cap);
                if eligible && within_cap {
                    any_has_del |= has_del;
                    cands.push(f);
                } else {
                    rest.push(f);
                }
            }
            if cands.len() >= cfg.min_input_files || (any_has_del && !cands.is_empty()) {
                input_files += cands.len();
                for c in &cands { input_rows += c.record_count; bytes_before += c.size_bytes; }
                planned_parts.push((pvals, cands));
                uncompacted_data.extend(rest);
            } else {
                uncompacted_data.extend(cands);
                uncompacted_data.extend(rest);
            }
        }

        // Safe Equality-Delete drop rule: keep any delete at `del_seq` needed by ANY uncompacted data file with `data_seq < del_seq`!
        let (mut retained_dels, mut dropped_del_count) = (Vec::new(), 0usize);
        for d in &live_dels {
            let needed = uncompacted_data.iter().any(|u| {
                delete_applies_to_partition(&d.pvals, &u.pvals) && u.data_seq < d.del_seq
            });
            if needed { retained_dels.push(d.clone()); } else { dropped_del_count += 1; }
        }

        if cfg.dry_run {
            let gc = if cfg.gc_orphans || meta.snapshots.len() > cfg.keep_snapshots {
                expire_snapshots_and_gc_orphans(backend, cfg.keep_snapshots, cfg.gc_orphans, cfg.orphan_min_age_ms, ts_ms, true, cfg.max_cas_retries)?
            } else { Default::default() };
            return Ok(IcebergCompactionReport {
                table: table_name.into(), dry_run: true, partitions_planned: planned_parts.len(),
                partitions_compacted: 0, input_data_files: input_files,
                input_delete_files_dropped: dropped_del_count, input_delete_files_retained: retained_dels.len(),
                output_data_files: 0, input_rows, output_rows: 0, bytes_before, bytes_after: 0,
                new_snapshot_id: None, cas_retries, expired_snapshots: gc.expired_snapshots,
                deleted_orphan_files: gc.deleted_orphan_files,
            });
        }

        if planned_parts.is_empty() && dropped_del_count == 0 {
            let gc = if cfg.gc_orphans || meta.snapshots.len() > cfg.keep_snapshots {
                expire_snapshots_and_gc_orphans(backend, cfg.keep_snapshots, cfg.gc_orphans, cfg.orphan_min_age_ms, ts_ms, false, cfg.max_cas_retries)?
            } else { Default::default() };
            return Ok(IcebergCompactionReport {
                table: table_name.into(), dry_run: false, input_delete_files_retained: retained_dels.len(),
                cas_retries, expired_snapshots: gc.expired_snapshots, deleted_orphan_files: gc.deleted_orphan_files,
                ..Default::default()
            });
        }

        let next_v = cur_v + 1;
        let new_seq = meta.last_sequence_number + 1;
        let trimmed_loc = meta.location.trim_end_matches('/');
        let flush_budget = cfg.target_file_size_bytes.min(cfg.max_memory_bytes / 2).max(64 * 1024);
        let all_live_dels = &live_dels;

        let mut new_data_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)> = Vec::new();
        let mut uploaded_rels: Vec<String> = Vec::new();
        let (mut output_rows, mut bytes_after, mut hash_mix) = (0u64, 0u64, next_v ^ (attempt as u64));
        let mut out_idx = 0u32;

        type CachedDeleteKeys = (Vec<usize>, HashSet<Vec<u8>>);
        let mut del_file_cache: BTreeMap<String, CachedDeleteKeys> = BTreeMap::new();
        for (pvals, cands) in &planned_parts {
            let pdir = format_partition_dir(pvals, &part_fields);
            let mut buffered: Vec<RecordBatch> = Vec::new();
            let mut buf_bytes = 0u64;
            let mut part_dels: Vec<&LiveDeleteFile> = all_live_dels
                .iter()
                .filter(|d| delete_applies_to_partition(&d.pvals, pvals))
                .collect();
            part_dels.sort_by_key(|d| d.del_seq);
            let mut active_start = usize::MAX;
            let mut merged_dels: Vec<(Vec<usize>, RowConverter, HashSet<Vec<u8>>)> = Vec::new();

            for df in cands {
                let start = part_dels.partition_point(|d| d.del_seq <= df.data_seq);
                if start != active_start {
                    active_start = start;
                    merged_dels.clear();
                    let mut by_eq: BTreeMap<Vec<i32>, CachedDeleteKeys> = BTreeMap::new();
                    for d in &part_dels[start..] {
                        if !del_file_cache.contains_key(&d.rel_path) {
                            let dref = IcebergEqDeleteRef { rel_path: d.rel_path.clone(), equality_ids: d.equality_ids.clone() };
                            let (cidx, _, keys) = load_backend_eq_delete_set(backend.as_ref(), &dref, &target_schema)?;
                            del_file_cache.insert(d.rel_path.clone(), (cidx, keys));
                        }
                        let (cidx, keys) = del_file_cache.get(&d.rel_path).expect("cached");
                        match by_eq.get_mut(&d.equality_ids) {
                            Some((_, acc)) => acc.extend(keys.iter().cloned()),
                            None => { by_eq.insert(d.equality_ids.clone(), (cidx.clone(), keys.clone())); }
                        }
                    }
                    for (_, (cidx, keys)) in by_eq {
                        let sfs: Vec<SortField> = cidx.iter().map(|&i| SortField::new(target_schema.field(i).data_type().clone())).collect();
                        merged_dels.push((cidx, RowConverter::new(sfs)?, keys));
                    }
                }
                let raw = Bytes::from(backend.get(&df.rel_path)?);
                let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?.with_batch_size(4096).build()?;
                for rb in reader {
                    let mut b = project_parquet_batch_by_field_id(&rb?, &target_schema)?;
                    for (cidx, conv, dkeys) in &merged_dels {
                        if b.num_rows() == 0 || dkeys.is_empty() { continue; }
                        let kcols: Vec<ArrayRef> = cidx.iter().map(|&i| Arc::clone(b.column(i))).collect();
                        let rows = conv.convert_columns(&kcols)?;
                        let keep: Vec<u32> = (0..b.num_rows()).filter(|&r| !dkeys.contains(rows.row(r).as_ref())).map(|r| r as u32).collect();
                        if keep.len() < b.num_rows() { b = take_record_batch(&b, &UInt32Array::from(keep))?; }
                    }
                    if b.num_rows() > 0 {
                        buf_bytes += b.get_array_memory_size() as u64;
                        buffered.push(b);
                    }
                    if buf_bytes >= flush_budget {
                        let (ent, rel, nbytes, nrows, ch) = flush_compacted_chunk(
                            backend.as_ref(), trimmed_loc, &pdir, &target_schema, &field_ids,
                            &cfg.sort_by, &mut buffered, next_v, out_idx,
                        )?;
                        out_idx += 1; buf_bytes = 0; output_rows += nrows; bytes_after += nbytes;
                        hash_mix ^= ch.rotate_left(out_idx % 31);
                        uploaded_rels.push(rel);
                        new_data_entries.push((ent, pvals.clone()));
                    }
                }
            }
            if !buffered.is_empty() {
                let (ent, rel, nbytes, nrows, ch) = flush_compacted_chunk(
                    backend.as_ref(), trimmed_loc, &pdir, &target_schema, &field_ids,
                    &cfg.sort_by, &mut buffered, next_v, out_idx,
                )?;
                out_idx += 1; output_rows += nrows; bytes_after += nbytes;
                hash_mix ^= ch.rotate_left(out_idx % 31);
                uploaded_rels.push(rel);
                new_data_entries.push((ent, pvals.clone()));
            }
        }

        let built = write_compaction_manifests_and_metadata(
            backend.as_ref(),
            CompactSnapshotInput {
                cur_v, meta: &meta, active_schema_json: &active_schema_json, pspec: &pspec,
                part_fields: &part_fields, new_seq, ts_ms, hash_mix, input_files, output_rows,
                bytes_after, uncompacted_data, new_data_entries, retained_dels: &retained_dels,
            },
            &mut uploaded_rels,
        )?;
        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        match backend.put_if_absent(&meta_rel, &built.meta_json, cur_v, next_v) {
            Ok(()) => {
                let _ = backend.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes());
                let gc = if cfg.gc_orphans || built.next_meta.snapshots.len() > cfg.keep_snapshots {
                    expire_snapshots_and_gc_orphans(backend, cfg.keep_snapshots, cfg.gc_orphans, cfg.orphan_min_age_ms, ts_ms, false, cfg.max_cas_retries)?
                } else { Default::default() };
                return Ok(IcebergCompactionReport {
                    table: table_name.into(), dry_run: false, partitions_planned: planned_parts.len(),
                    partitions_compacted: planned_parts.len(), input_data_files: input_files,
                    input_delete_files_dropped: dropped_del_count, input_delete_files_retained: retained_dels.len(),
                    output_data_files: built.added_files_cnt, input_rows, output_rows, bytes_before, bytes_after,
                    new_snapshot_id: Some(built.snap_id), cas_retries,
                    expired_snapshots: gc.expired_snapshots, deleted_orphan_files: gc.deleted_orphan_files,
                });
            }
            Err(LakehouseError::OptimisticLockConflict { .. }) if attempt < cfg.max_cas_retries => {
                for rel in &uploaded_rels { let _ = backend.delete(rel); }
                cas_retries += 1;
                continue;
            }
            Err(e) => {
                for rel in &uploaded_rels { let _ = backend.delete(rel); }
                return Err(e);
            }
        }
    }
    Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 })
}
