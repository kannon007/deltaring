//! Commercial C4 — JVM-Free Single-Binary Apache Iceberg v2 Small-File Compactor
//! (`deltaring-connectors::lakehouse::iceberg_compact`).

#![forbid(unsafe_code)]

use std::collections::hash_map::RandomState;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::ManifestEntryRecord;
use crate::lakehouse::iceberg_backend::load_latest_metadata_from_backend;
use crate::lakehouse::iceberg_compact_commit::{
    delete_pruned_by_bounds, write_compaction_manifests_and_metadata, CompactSnapshotInput,
};
use crate::lakehouse::iceberg_compact_exec::{
    compact_partition_files, stream_delete_file_into_map, EqDeleteFilter, PartitionCompactCtx,
};
use crate::lakehouse::iceberg_compact_gc::expire_snapshots_and_gc_orphans;
pub use crate::lakehouse::iceberg_compact_gc::{count_live_small_files, sort_batch_with_row_converter};
use crate::lakehouse::iceberg_stats_fast::fast_content_hash64;
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergTableState};
use crate::lakehouse::iceberg_parquet_scan::iceberg_schema_to_arrow;
use crate::lakehouse::iceberg_partition::{
    decode_partitioned_manifest_file, format_partition_dir, normalize_partition_tuple,
    parse_partition_fields_from_spec_with_schemas, partition_tuples_equal, IcebergPartitionField,
    PartitionValue,
};
use crate::lakehouse::storage::SyncObjectBackend;

#[derive(Clone, Debug)]
pub struct IcebergCompactionConfig {
    pub target_file_size_bytes: u64, pub small_file_threshold_bytes: u64, pub min_input_files: usize,
    pub max_input_files_per_partition: Option<usize>, pub max_memory_bytes: u64, pub sort_by: Vec<String>,
    pub keep_snapshots: usize, pub gc_orphans: bool, pub orphan_min_age_ms: u64,
    pub dry_run: bool, pub max_cas_retries: usize, pub committed_at_ms: Option<i64>,
}

impl Default for IcebergCompactionConfig {
    fn default() -> Self {
        Self {
            target_file_size_bytes: 128 * 1024 * 1024, small_file_threshold_bytes: 64 * 1024 * 1024,
            min_input_files: 4, max_input_files_per_partition: None, max_memory_bytes: 256 * 1024 * 1024,
            sort_by: Vec::new(), keep_snapshots: 5, gc_orphans: false, orphan_min_age_ms: 86_400_000,
            dry_run: false, max_cas_retries: 3, committed_at_ms: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IcebergCompactionReport {
    pub table: String, pub dry_run: bool, pub partitions_planned: usize, pub partitions_compacted: usize,
    pub input_data_files: usize, pub input_delete_files_dropped: usize, pub input_delete_files_retained: usize,
    pub output_data_files: usize, pub input_rows: u64, pub output_rows: u64, pub bytes_before: u64,
    pub bytes_after: u64, pub new_snapshot_id: Option<i64>, pub cas_retries: usize,
    pub expired_snapshots: usize, pub deleted_orphan_files: usize,
}

#[derive(Clone)]
pub(crate) struct LiveDataFile {
    pub rel_path: String, pub entry: ManifestEntryRecord, pub spec_id: i32, pub pvals: Vec<PartitionValue>,
    pub data_seq: i64, pub size_bytes: u64, pub record_count: u64,
}

#[derive(Clone)]
pub(crate) struct LiveDeleteFile {
    pub rel_path: String, pub entry: ManifestEntryRecord, pub spec_id: i32, pub pvals: Vec<PartitionValue>,
    pub del_seq: i64, pub equality_ids: Vec<i32>,
}

static COMPACT_ATTEMPT_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_compact_attempt_tag(committed_at_ms: Option<i64>, cur_v: u64, attempt: usize) -> u64 {
    let seq = COMPACT_ATTEMPT_SEQ.fetch_add(1, Ordering::Relaxed);
    if committed_at_ms.is_none() {
        let mut h = RandomState::new().build_hasher();
        h.write_u64(seq);
        h.write_u64(cur_v);
        h.write_usize(attempt);
        h.write_u32(std::process::id());
        h.write_u128(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos());
        return h.finish();
    }
    let mut buf = [0u8; 32];
    buf[..8].copy_from_slice(&seq.to_le_bytes());
    buf[8..16].copy_from_slice(&(committed_at_ms.unwrap_or(0) as u64).to_le_bytes());
    buf[16..24].copy_from_slice(&cur_v.to_le_bytes());
    buf[24..32].copy_from_slice(&(attempt as u64).to_le_bytes());
    fast_content_hash64(&buf)
}

fn now_epoch_ms(override_ms: Option<i64>) -> i64 {
    override_ms.unwrap_or_else(|| SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64)
}

fn delete_applies_to_partition(
    del_spec_id: i32, del_pvals: &[PartitionValue], data_spec_id: i32, data_pvals: &[PartitionValue],
) -> bool {
    del_pvals.is_empty() || del_spec_id != data_spec_id || partition_tuples_equal(del_pvals, data_pvals)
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
        let part_fields = parse_partition_fields_from_spec_with_schemas(active_ice, &meta.schemas, &pspec)?;
        let mut spec_fields_map: BTreeMap<i32, Vec<IcebergPartitionField>> = BTreeMap::new();
        for ps in &meta.partition_specs {
            spec_fields_map.insert(ps.spec_id, parse_partition_fields_from_spec_with_schemas(active_ice, &meta.schemas, ps)?);
        }
        spec_fields_map.entry(pspec.spec_id).or_insert_with(|| part_fields.clone());

        let (mut live_data, mut live_dels) = (Vec::new(), Vec::new());
        for mle in &active_manifests {
            let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
            let (_, entries) = decode_partitioned_manifest_file(&backend.get(&mf_rel)?)?;
            let spec_id = mle.partition_spec_id;
            let spec_pfields = spec_fields_map.get(&spec_id).map(Vec::as_slice).unwrap_or(&[]);
            for (mut e, mut pvals) in entries {
                if e.status == 2 { continue; }
                normalize_partition_tuple(&mut pvals, spec_pfields);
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
                        record_count: e.data_file.record_count.max(0) as u64, data_seq: eff_seq,
                        entry: e, spec_id, pvals,
                    }),
                    1 => {
                        return Err(LakehouseError::InvalidInput(
                            "Iceberg v2 position-delete files (content=1) are not supported by compact_iceberg_table".into(),
                        ));
                    }
                    2 => {
                        let ids = e.data_file.equality_ids.clone().unwrap_or_default();
                        if !ids.is_empty() {
                            live_dels.push(LiveDeleteFile {
                                rel_path: f_rel, del_seq: eff_seq, equality_ids: ids, entry: e, spec_id, pvals,
                            });
                        }
                    }
                    _ => {}
                }
            }
        }

        let mut by_part: BTreeMap<(i32, Vec<PartitionValue>), Vec<LiveDataFile>> = BTreeMap::new();
        for df in live_data { by_part.entry((df.spec_id, df.pvals.clone())).or_default().push(df); }

        let mut planned_parts: Vec<(i32, Vec<PartitionValue>, Vec<LiveDataFile>)> = Vec::new();
        let mut uncompacted_data: Vec<LiveDataFile> = Vec::new();
        let (mut input_files, mut input_rows, mut bytes_before) = (0usize, 0u64, 0u64);

        for ((data_spec_id, pvals), mut files) in by_part {
            files.sort_by(|a, b| a.data_seq.cmp(&b.data_seq).then(a.size_bytes.cmp(&b.size_bytes)).then(a.rel_path.cmp(&b.rel_path)));
            let (mut cands, mut rest, mut any_has_del) = (Vec::new(), Vec::new(), false);
            for f in files {
                let has_del = live_dels.iter().any(|d| {
                    delete_applies_to_partition(d.spec_id, &d.pvals, data_spec_id, &pvals) && d.del_seq > f.data_seq
                });
                let eligible = f.size_bytes < cfg.small_file_threshold_bytes || has_del;
                if eligible && cfg.max_input_files_per_partition.is_none_or(|cap| cands.len() < cap) {
                    any_has_del |= has_del; cands.push(f);
                } else { rest.push(f); }
            }
            if cands.len() >= cfg.min_input_files || (any_has_del && !cands.is_empty()) {
                input_files += cands.len();
                for c in &cands { input_rows += c.record_count; bytes_before += c.size_bytes; }
                planned_parts.push((data_spec_id, pvals, cands)); uncompacted_data.extend(rest);
            } else { uncompacted_data.extend(cands); uncompacted_data.extend(rest); }
        }

        // Safe Equality-Delete drop rule: keep any delete at `del_seq` needed by ANY uncompacted data file with `data_seq < del_seq`!
        let (mut retained_dels, mut dropped_del_count) = (Vec::new(), 0usize);
        for d in &live_dels {
            if uncompacted_data.iter().any(|u| {
                delete_applies_to_partition(d.spec_id, &d.pvals, u.spec_id, &u.pvals) && u.data_seq < d.del_seq
            }) {
                retained_dels.push(d.clone());
            } else { dropped_del_count += 1; }
        }

        if cfg.dry_run {
            let gc = if cfg.gc_orphans || meta.snapshots.len() > cfg.keep_snapshots {
                expire_snapshots_and_gc_orphans(backend, cfg.keep_snapshots, cfg.gc_orphans, cfg.orphan_min_age_ms, ts_ms, true, cfg.max_cas_retries)?
            } else { Default::default() };
            return Ok(IcebergCompactionReport {
                table: table_name.into(), dry_run: true, partitions_planned: planned_parts.len(),
                input_data_files: input_files, input_delete_files_dropped: dropped_del_count,
                input_delete_files_retained: retained_dels.len(), input_rows, bytes_before, cas_retries,
                expired_snapshots: gc.expired_snapshots, deleted_orphan_files: gc.deleted_orphan_files, ..Default::default()
            });
        }
        if planned_parts.is_empty() && dropped_del_count == 0 {
            let gc = if cfg.gc_orphans || meta.snapshots.len() > cfg.keep_snapshots {
                expire_snapshots_and_gc_orphans(backend, cfg.keep_snapshots, cfg.gc_orphans, cfg.orphan_min_age_ms, ts_ms, false, cfg.max_cas_retries)?
            } else { Default::default() };
            return Ok(IcebergCompactionReport {
                table: table_name.into(), input_delete_files_retained: retained_dels.len(), cas_retries,
                expired_snapshots: gc.expired_snapshots, deleted_orphan_files: gc.deleted_orphan_files, ..Default::default()
            });
        }

        let next_v = cur_v + 1;
        let new_seq = meta.last_sequence_number + 1;
        let trimmed_loc = meta.location.trim_end_matches('/');
        let mem_budget = if cfg.max_memory_bytes == 0 { 256 * 1024 * 1024 } else { cfg.max_memory_bytes };
        let attempt_tag = next_compact_attempt_tag(cfg.committed_at_ms, cur_v, attempt);

        let mut new_data_entries: Vec<(i32, ManifestEntryRecord, Vec<PartitionValue>)> = Vec::new();
        let mut uploaded_rels: Vec<String> = Vec::new();
        let (mut output_rows, mut bytes_after, mut hash_mix, mut out_idx) = (0u64, 0u64, next_v ^ (attempt as u64) ^ attempt_tag, 0u32);

        let build_res = (|| -> Result<_, LakehouseError> {
            for (part_idx, (data_spec_id, pvals, cands)) in planned_parts.iter().enumerate() {
                let cur_pfields = spec_fields_map.get(data_spec_id).map(Vec::as_slice).unwrap_or(&part_fields);
                let pdir = format_partition_dir(pvals, cur_pfields);
                let mut del_mem_bytes = 0u64;
                let mut by_eq: BTreeMap<Vec<i32>, EqDeleteFilter> = BTreeMap::new();
                for d in live_dels.iter().filter(|d| {
                    delete_applies_to_partition(d.spec_id, &d.pvals, *data_spec_id, pvals)
                }) {
                    if delete_pruned_by_bounds(d, cands, &target_schema) { continue; }
                    stream_delete_file_into_map(backend.as_ref(), d, &target_schema, &mut by_eq, &mut del_mem_bytes, mem_budget)?;
                }
                let part_del_maps: Vec<EqDeleteFilter> = by_eq.into_values().collect();
                let (p_rows, p_bytes, p_hash) = compact_partition_files(
                    PartitionCompactCtx {
                        backend, trimmed_loc, data_spec_id: *data_spec_id, pvals, pdir: &pdir,
                        cands, part_del_maps: &part_del_maps, target_schema: &target_schema,
                        field_ids: &field_ids, sort_by: &cfg.sort_by,
                        target_file_size_bytes: cfg.target_file_size_bytes,
                        mem_budget, del_mem_bytes, next_v, part_idx, attempt_tag,
                    },
                    &mut out_idx,
                    &mut uploaded_rels,
                    &mut new_data_entries,
                )?;
                output_rows += p_rows;
                bytes_after += p_bytes;
                hash_mix ^= p_hash;
            }

            write_compaction_manifests_and_metadata(
                backend.as_ref(),
                CompactSnapshotInput {
                    cur_v, meta: &meta, active_schema_json: &active_schema_json, pspec: &pspec,
                    part_fields: &part_fields, spec_fields_map: &spec_fields_map, new_seq, ts_ms, hash_mix,
                    input_files, output_rows, bytes_after, uncompacted_data, new_data_entries,
                    retained_dels: &retained_dels,
                },
                &mut uploaded_rels,
            )
        })();
        let built = match build_res {
            Ok(b) => b,
            Err(e) => {
                for rel in &uploaded_rels { let _ = backend.delete(rel); }
                return Err(e);
            }
        };
        let meta_rel = format!("metadata/v{next_v}.metadata.json");
        match backend.put_if_absent(&meta_rel, &built.meta_json, cur_v, next_v) {
            Ok(()) => {
                let _ = crate::lakehouse::iceberg_gc_guard::advance_version_hint_monotonic(
                    backend.as_ref(),
                    next_v,
                    false,
                );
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{SourceMetadata, SplitEnumerator, SplitReader, TableId};

    use crate::lakehouse::iceberg_backend::SyncIcebergV2Committer;
    use crate::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
    use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
    use crate::lakehouse::iceberg_model::PARQUET_FIELD_ID_KEY;
    use crate::lakehouse::iceberg_partition::parse_partition_fields_from_spec;
    use crate::lakehouse::storage::{LocalFsBackend, ObjectMetaInfo};

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        p.push(format!("deltaring_compact_{tag}_{}_{nanos}", std::process::id()));
        std::fs::create_dir_all(&p).expect("create temp dir");
        p
    }

    struct SpyBackend {
        inner: LocalFsBackend,
        reads: Mutex<Vec<String>>,
    }

    impl SpyBackend {
        fn new(inner: LocalFsBackend) -> Self { Self { inner, reads: Mutex::new(Vec::new()) } }
        fn read_paths(&self) -> Vec<String> { self.reads.lock().unwrap().clone() }
    }

    impl std::fmt::Debug for SpyBackend {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "SpyBackend") }
    }

    impl SyncObjectBackend for SpyBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
        fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
            self.reads.lock().unwrap().push(rel.to_string());
            self.inner.get(rel)
        }
        fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
        fn put(&self, rel: &str, data: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, data) }
        fn put_if_absent(&self, rel: &str, data: &[u8], cur: u64, next: u64) -> Result<(), LakehouseError> {
            self.inner.put_if_absent(rel, data, cur, next)
        }
        fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
    }

    fn id_val_batch(ids: Vec<i64>) -> RecordBatch {
        let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(vals))]).unwrap()
    }

    fn key_only_batch(ids: Vec<i64>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).unwrap()
    }

    #[test]
    fn compaction_prunes_disjoint_delete_files_by_bounds_and_preserves_exact_rows() {
        let dir = temp_dir("prune");
        let fs_backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_backend), "events", Vec::new()).unwrap();

        // Snapshot 1: data ids 1..=50
        committer.commit_append_batches(1, 1_700_000_000_000, &[id_val_batch((1..=50).collect())]).unwrap();
        let before_e2: std::collections::HashSet<String> = fs_backend.list_prefix("data").unwrap()
            .into_iter().map(|m| m.key).collect();
        // Snapshot 2: disjoint equality delete ids 1000..=1010 (del_lo=1000 > data_hi=50)
        let disjoint_del = key_only_batch((1000..=1010).collect());
        let eq_cols = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2, committed_at_ms: 1_700_000_001_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[disjoint_del],
        }).unwrap();
        // Identify the disjoint delete file path written at epoch 2.
        let del_files_after_e2: Vec<String> = fs_backend.list_prefix("data").unwrap().into_iter()
            .map(|m| m.key).filter(|p| !before_e2.contains(p)).collect();
        assert_eq!(del_files_after_e2.len(), 1);
        let disjoint_del_rel = del_files_after_e2[0].clone();

        // Snapshot 3: overlapping equality delete ids [10, 20, 30]
        let overlap_del = key_only_batch(vec![10, 20, 30]);
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 3, committed_at_ms: 1_700_000_002_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[overlap_del],
        }).unwrap();

        let spy = Arc::new(SpyBackend::new(LocalFsBackend::open_or_create(&dir).unwrap()));
        let spy_dyn: Arc<dyn SyncObjectBackend> = spy.clone();
        let cfg = IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_003_000),
            ..Default::default()
        };
        let report = compact_iceberg_table(&spy_dyn, "events", &cfg).unwrap();
        assert_eq!(report.output_rows, 47);
        assert_eq!(report.input_delete_files_dropped, 2);

        // Verify the disjoint delete file was NEVER read from disk!
        let reads = spy.read_paths();
        assert!(
            !reads.iter().any(|p| p == &disjoint_del_rel),
            "disjoint delete file '{disjoint_del_rel}' should have been pruned by bounds, reads={reads:?}"
        );

        // Verify compacted table contents row-by-row.
        let tid = TableId::new("default", "events");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_backend), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cursor = None;
        let mut got_ids = Vec::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cursor.as_ref(), 100_000).unwrap() {
            for item in src.read_split(&spec, &split).unwrap() {
                let db = item.unwrap();
                let ids = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                got_ids.extend_from_slice(ids.values());
            }
            cursor = Some(next_cur);
        }
        got_ids.sort_unstable();
        let expected: Vec<i64> = (1..=50).filter(|i| ![10, 20, 30].contains(i)).collect();
        assert_eq!(got_ids, expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_enforces_hard_max_memory_bytes_budget_on_delete_map() {
        let dir = temp_dir("mem_budget");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "events", Vec::new()).unwrap();

        committer.commit_append_batches(1, 1_700_000_000_000, &[id_val_batch((1..=100).collect())]).unwrap();
        let dels = key_only_batch((1..=50).collect());
        let eq_cols = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2, committed_at_ms: 1_700_000_001_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[dels],
        }).unwrap();

        let cfg = IcebergCompactionConfig {
            min_input_files: 1,
            max_memory_bytes: 128,
            committed_at_ms: Some(1_700_000_002_000),
            ..Default::default()
        };
        let err = compact_iceberg_table(&backend, "events", &cfg).unwrap_err();
        assert!(
            matches!(err, LakehouseError::InvalidInput(ref msg) if msg.contains("memory budget exceeded")),
            "expected memory budget error, got {err:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_does_not_prune_delete_file_with_null_keys() {
        let dir = temp_dir("null_keys_no_prune");
        let fs_backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_backend), "events_null", Vec::new()).unwrap();

        let data_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("val", DataType::Int64, false),
        ]));
        let data_batch = RecordBatch::try_new(
            data_schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), Some(2), None])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        ).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[data_batch]).unwrap();

        let before_e2: std::collections::HashSet<String> = fs_backend.list_prefix("data").unwrap()
            .into_iter().map(|m| m.key).collect();
        // Non-null bound [1000, 1000] is disjoint from data [1, 2], but BOTH contain NULLs!
        let del_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let del_batch = RecordBatch::try_new(
            del_schema,
            vec![Arc::new(Int64Array::from(vec![Some(1000), None]))],
        ).unwrap();
        let eq_cols = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2, committed_at_ms: 1_700_000_001_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[del_batch],
        }).unwrap();
        let del_files: Vec<String> = fs_backend.list_prefix("data").unwrap().into_iter()
            .map(|m| m.key).filter(|p| !before_e2.contains(p)).collect();
        assert_eq!(del_files.len(), 1);
        let null_del_rel = del_files[0].clone();

        let spy = Arc::new(SpyBackend::new(LocalFsBackend::open_or_create(&dir).unwrap()));
        let spy_dyn: Arc<dyn SyncObjectBackend> = spy.clone();
        let cfg = IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_002_000),
            ..Default::default()
        };
        let report = compact_iceberg_table(&spy_dyn, "events_null", &cfg).unwrap();
        assert_eq!(report.output_rows, 2, "NULL row must be deleted and non-null rows 1, 2 preserved");
        assert!(
            spy.read_paths().iter().any(|p| p == &null_del_rel),
            "delete file containing NULLs must NOT be pruned by non-null bounds"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_prunes_disjoint_decimal128_delete_file_by_bounds() {
        use arrow_array::Decimal128Array;

        let dir = temp_dir("decimal_prune");
        let fs_backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_backend), "events_dec", Vec::new()).unwrap();

        let dt = DataType::Decimal128(18, 2);
        let data_schema = Arc::new(Schema::new(vec![
            Field::new("id", dt.clone(), false),
            Field::new("val", DataType::Int64, false),
        ]));
        let data_ids = Decimal128Array::from(vec![-500i128, -100, 0, 100, 500]).with_precision_and_scale(18, 2).unwrap();
        let data_batch = RecordBatch::try_new(
            data_schema,
            vec![Arc::new(data_ids), Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))],
        ).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[data_batch]).unwrap();

        let before_e2: std::collections::HashSet<String> = fs_backend.list_prefix("data").unwrap()
            .into_iter().map(|m| m.key).collect();
        let del_schema = Arc::new(Schema::new(vec![Field::new("id", dt.clone(), false)]));
        let disjoint_hi = RecordBatch::try_new(
            Arc::clone(&del_schema),
            vec![Arc::new(Decimal128Array::from(vec![1000i128, 2000]).with_precision_and_scale(18, 2).unwrap())],
        ).unwrap();
        let eq_cols = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2, committed_at_ms: 1_700_000_001_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[disjoint_hi],
        }).unwrap();
        let disjoint_del_rel = fs_backend.list_prefix("data").unwrap().into_iter()
            .map(|m| m.key).find(|p| !before_e2.contains(p)).unwrap();

        let overlap_del = RecordBatch::try_new(
            del_schema,
            vec![Arc::new(Decimal128Array::from(vec![100i128]).with_precision_and_scale(18, 2).unwrap())],
        ).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 3, committed_at_ms: 1_700_000_002_000, equality_columns: &eq_cols,
            upsert_batches: &[], delete_key_batches: &[overlap_del],
        }).unwrap();

        let spy = Arc::new(SpyBackend::new(LocalFsBackend::open_or_create(&dir).unwrap()));
        let spy_dyn: Arc<dyn SyncObjectBackend> = spy.clone();
        let cfg = IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_003_000),
            ..Default::default()
        };
        let report = compact_iceberg_table(&spy_dyn, "events_dec", &cfg).unwrap();
        assert_eq!(report.output_rows, 4);
        assert!(
            !spy.read_paths().iter().any(|p| p == &disjoint_del_rel),
            "disjoint Decimal128 delete file '{disjoint_del_rel}' must be pruned by bounds"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compactor_rejects_position_delete_files_content_1() {
        use crate::lakehouse::avro_ocf::{encode_manifest_list, ManifestDataFile, ManifestListEntry};
        use crate::lakehouse::iceberg_partition::encode_partitioned_manifest_file;

        let dir = temp_dir("reject_pos_del");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "pos_tbl", Vec::new()).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b]).unwrap();

        // Inject a content==1 position-delete manifest into metadata v2
        let mut meta = committer.current_metadata().unwrap().clone();
        let mut ml = committer.active_manifests().to_vec();
        let schema_json = serde_json::to_string(&meta.schemas[0]).unwrap();
        let pos_entry = ManifestEntryRecord {
            status: 1, snapshot_id: meta.current_snapshot_id, sequence_number: Some(2), file_sequence_number: Some(2),
            data_file: ManifestDataFile {
                content: 1, file_path: format!("{}/data/pos_del.parquet", meta.location),
                file_format: "PARQUET".into(), record_count: 1, file_size_in_bytes: 100,
                column_sizes: None, value_counts: None, null_value_counts: None, nan_value_counts: None,
                lower_bounds: None, upper_bounds: None, key_metadata: None, split_offsets: None,
                equality_ids: None, sort_order_id: None,
            },
        };
        let dmf = encode_partitioned_manifest_file(&[(pos_entry, Vec::new())], &schema_json, 0, 0, &[], b"deletes");
        backend.put("metadata/pos-dm0.avro", &dmf).unwrap();
        ml.push(ManifestListEntry {
            manifest_path: format!("{}/metadata/pos-dm0.avro", meta.location),
            manifest_length: dmf.len() as i64, partition_spec_id: 0, content: 1,
            sequence_number: 2, min_sequence_number: 2, added_snapshot_id: meta.current_snapshot_id.unwrap(),
            added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 1, existing_rows_count: 0, deleted_rows_count: 0,
            partitions: Some(Vec::new()), key_metadata: None,
        });
        let ml_bytes = encode_manifest_list(&ml, meta.current_snapshot_id.unwrap(), None, 2);
        backend.put("metadata/snap-pos.avro", &ml_bytes).unwrap();
        meta.snapshots[0].manifest_list = format!("{}/metadata/snap-pos.avro", meta.location);
        backend.put("metadata/v2.metadata.json", &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        backend.put("metadata/version-hint.text", b"2\n").unwrap();

        let err = compact_iceberg_table(&backend, "pos_tbl", &IcebergCompactionConfig { min_input_files: 1, ..Default::default() }).unwrap_err();
        assert!(
            matches!(err, LakehouseError::InvalidInput(ref m) if m.contains("position-delete")),
            "expected InvalidInput rejecting content=1 position deletes, got {err:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_applies_and_retains_evolved_spec_equality_deletes() {
        use arrow_array::{Date32Array, StringViewArray};
        use deltaring_connector::IcebergPartitionFieldSpec;
        use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
        use crate::lakehouse::avro_ocf::{encode_manifest_list, ManifestDataFile, ManifestListEntry};
        use crate::lakehouse::iceberg_model::{IcebergSnapshot, IcebergSnapshotLogEntry};
        use crate::lakehouse::iceberg_partition::encode_partitioned_manifest_file;

        let dir = temp_dir("evolved_spec_compact");
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let pspec0 = vec![IcebergPartitionFieldSpec {
            column: "region".into(), transform: "identity".into(), name: Some("region".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "evo_cmp", pspec0).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, false),
            Field::new("dt", DataType::Date32, false),
        ]));
        // Two spec-0 files per partition so max_input_files_per_partition=1 leaves one uncompacted!
        let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["us", "us"])),
            Arc::new(Date32Array::from(vec![20_000, 20_000])),
        ]).unwrap();
        let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(StringViewArray::from(vec!["us", "us"])),
            Arc::new(Date32Array::from(vec![20_000, 20_000])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b1]).unwrap();
        committer.commit_append_batches(2, 1_700_000_001_000, &[b2]).unwrap();

        // Evolve to spec 1 ([region, day(dt)]) and add spec-1 equality delete deleting id IN (1, 10)
        let (v_cur, mut meta, mut manifests) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        let act_schema = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).unwrap().clone();
        let spec1 = IcebergPartitionSpec {
            spec_id: 1,
            fields: vec![
                serde_json::json!({"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}),
                serde_json::json!({"source-id": 3, "field-id": 1001, "name": "dt_day", "transform": "day"}),
            ],
        };
        meta.partition_specs.push(spec1.clone());
        meta.default_spec_id = 1;
        meta.last_partition_id = 1001;
        let pfields1 = parse_partition_fields_from_spec(&act_schema, &spec1).unwrap();
        let trimmed_loc = meta.location.trim_end_matches('/').to_string();

        let del_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "1".into())])),
        ]));
        let del_rb = RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(vec![1, 10]))]).unwrap();
        let (del_bytes, _) = export_batches_to_parquet_with_metadata(&[del_rb], ParquetFloatEncoding::Plain, false).unwrap().unwrap();
        fs_be.put("data/region=us/dt_day=2024-10-05/eq_del_s1.parquet", &del_bytes).unwrap();
        let seq_del = meta.last_sequence_number + 1;
        let snap_del = meta.current_snapshot_id.unwrap() + 100;
        let del_entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(snap_del), sequence_number: Some(seq_del), file_sequence_number: Some(seq_del),
            data_file: ManifestDataFile {
                content: 2, file_path: format!("{trimmed_loc}/data/region=us/dt_day=2024-10-05/eq_del_s1.parquet"),
                file_format: "PARQUET".into(), record_count: 2, file_size_in_bytes: del_bytes.len() as i64,
                column_sizes: None, value_counts: None, null_value_counts: None, nan_value_counts: None,
                lower_bounds: None, upper_bounds: None, key_metadata: None, split_offsets: None,
                equality_ids: Some(vec![1]), sort_order_id: Some(0),
            },
        };
        let dmf = encode_partitioned_manifest_file(
            &[(del_entry, vec![PartitionValue::String("us".into()), PartitionValue::Int(20_001)])],
            &serde_json::to_string(&act_schema).unwrap(), act_schema.schema_id, 1, &pfields1, b"deletes",
        );
        fs_be.put("metadata/s1-del-m0.avro", &dmf).unwrap();
        manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/metadata/s1-del-m0.avro"), manifest_length: dmf.len() as i64,
            partition_spec_id: 1, content: 1, sequence_number: seq_del, min_sequence_number: seq_del,
            added_snapshot_id: snap_del, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 2, existing_rows_count: 0, deleted_rows_count: 0, partitions: None, key_metadata: None,
        });
        let ml_avro = encode_manifest_list(&manifests, snap_del, meta.current_snapshot_id, seq_del);
        let ml_rel = format!("metadata/snap-{snap_del}-ml.avro");
        fs_be.put(&ml_rel, &ml_avro).unwrap();
        meta.last_sequence_number = seq_del;
        meta.current_snapshot_id = Some(snap_del);
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: snap_del, parent_snapshot_id: meta.snapshots.last().map(|s| s.snapshot_id),
            sequence_number: seq_del, timestamp_ms: 1_700_000_002_000,
            manifest_list: format!("{trimmed_loc}/{ml_rel}"), schema_id: act_schema.schema_id,
            summary: BTreeMap::from([("operation".into(), "delete".into())]),
        });
        meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_002_000, snapshot_id: snap_del });
        let v_next = v_cur + 1;
        fs_be.put(&format!("metadata/v{v_next}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        fs_be.put("metadata/version-hint.text", format!("{v_next}\n").as_bytes()).unwrap();

        let read_all_ids = || -> Vec<i64> {
            let tid = TableId::new("default", "evo_cmp");
            let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
            let spec = src.table_spec(&tid).unwrap();
            let mut cur = None;
            let mut ids = Vec::new();
            while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
                for item in src.read_split(&spec, &sp).unwrap() {
                    let c = item.unwrap().payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
                    ids.extend_from_slice(c.values());
                }
                cur = Some(nc);
            }
            ids.sort_unstable();
            ids
        };

        // Pass 1: compact ONLY 1 of the 2 spec-0 files -> MUST apply spec-1 delete to compacted file
        // AND retain spec-1 delete for the remaining uncompacted spec-0 file!
        let r1 = compact_iceberg_table(&fs_be, "evo_cmp", &IcebergCompactionConfig {
            min_input_files: 1, max_input_files_per_partition: Some(1),
            committed_at_ms: Some(1_700_000_003_000), ..Default::default()
        }).unwrap();
        assert_eq!(r1.output_rows, 1, "id=1 in first spec-0 file must be deleted by spec-1 eq delete");
        assert_eq!(r1.input_delete_files_retained, 1, "spec-1 eq delete must be retained for uncompacted spec-0 file");
        assert_eq!(r1.input_delete_files_dropped, 0);
        assert_eq!(read_all_ids(), vec![2, 20], "uncompacted spec-0 row id=10 must remain deleted");

        // Pass 2: compact remaining spec-0 file -> applies spec-1 delete to id=10 and drops delete cleanly!
        let r2 = compact_iceberg_table(&fs_be, "evo_cmp", &IcebergCompactionConfig {
            min_input_files: 1, committed_at_ms: Some(1_700_000_004_000), ..Default::default()
        }).unwrap();
        assert_eq!(r2.input_delete_files_dropped, 1);
        assert_eq!(r2.input_delete_files_retained, 0);
        assert_eq!(read_all_ids(), vec![2, 20]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_preserves_dropped_column_historical_partition_spec_avro_and_reads_back() {
        use arrow_array::{Int32Array, StringViewArray};
        use deltaring_connector::IcebergPartitionFieldSpec;
        use crate::lakehouse::iceberg_model::{IcebergField, IcebergSchema};

        let dir = temp_dir("dropped_col_part_evo");
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let pspec0 = vec![IcebergPartitionFieldSpec {
            column: "tenant_id".into(), transform: "identity".into(), name: Some("tenant_id".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "drop_part", pspec0).unwrap();
        let schema0 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tenant_id", DataType::Int32, false),
            Field::new("region", DataType::Utf8View, false),
        ]));
        let b1 = RecordBatch::try_new(Arc::clone(&schema0), vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["us"])),
        ]).unwrap();
        let b2 = RecordBatch::try_new(Arc::clone(&schema0), vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["eu"])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b1]).unwrap();
        committer.commit_append_batches(2, 1_700_000_001_000, &[b2]).unwrap();

        // Evolve to Schema 1 (dropping tenant_id field_id=2) and Spec 1 (identity(region)).
        // Schema 0 remains in meta.schemas.
        let (v_cur, mut meta, _) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        meta.schemas.push(IcebergSchema {
            schema_type: "struct".into(),
            schema_id: 1,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 3, name: "region".into(), required: true, field_type: "string".into() },
            ],
        });
        meta.current_schema_id = 1;
        meta.partition_specs.push(IcebergPartitionSpec {
            spec_id: 1,
            fields: vec![serde_json::json!({"source-id": 3, "field-id": 1001, "name": "region", "transform": "identity"})],
        });
        meta.default_spec_id = 1;
        meta.last_partition_id = 1001;
        let v_next = v_cur + 1;
        fs_be.put(&format!("metadata/v{v_next}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        fs_be.put("metadata/version-hint.text", format!("{v_next}\n").as_bytes()).unwrap();

        let report = compact_iceberg_table(&fs_be, "drop_part", &IcebergCompactionConfig {
            min_input_files: 2, committed_at_ms: Some(1_700_000_002_000), ..Default::default()
        }).unwrap();
        assert_eq!(report.output_data_files, 1);
        assert_eq!(report.output_rows, 2);

        // Verify newly written spec-0 manifest encodes r102 tenant_id as Avro "int" and decodes Int(7)!
        let (_, post_meta, post_manifests) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        assert_eq!(post_manifests.len(), 1);
        let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&post_meta.location, &post_manifests[0].manifest_path).unwrap();
        let (hdr, entries) = decode_partitioned_manifest_file(&fs_be.get(&mf_rel).unwrap()).unwrap();
        let avro_schema = std::str::from_utf8(&hdr["avro.schema"]).unwrap();
        assert!(avro_schema.contains(r#"["null","int"]"#), "spec-0 r102 schema must stay int, got {avro_schema}");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, vec![PartitionValue::Int(7)]);

        // Read back compacted table via SyncIcebergV2Source to verify intact Avro & Parquet rows!
        let tid = TableId::new("default", "drop_part");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut rows = Vec::new();
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &sp).unwrap() {
                let db = item.unwrap();
                let ids = db.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let regs = db.payload.column_by_name("region").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..db.payload.num_rows() {
                    rows.push((ids.value(r), regs.value(r).to_string()));
                }
            }
            cur = Some(nc);
        }
        rows.sort();
        assert_eq!(rows, vec![(1, "us".to_string()), (2, "eu".to_string())]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_handles_iceberg_v2_void_partition_transform_on_dropped_column() {
        use arrow_array::{Int32Array, StringViewArray};
        use deltaring_connector::IcebergPartitionFieldSpec;
        use crate::lakehouse::iceberg_model::{IcebergField, IcebergSchema};

        let dir = temp_dir("void_transform_compact");
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let pspec0 = vec![IcebergPartitionFieldSpec {
            column: "tenant_id".into(), transform: "identity".into(), name: Some("tenant_id".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "void_part", pspec0).unwrap();
        let schema0 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tenant_id", DataType::Int32, false),
            Field::new("region", DataType::Utf8View, false),
        ]));
        let b1 = RecordBatch::try_new(Arc::clone(&schema0), vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["us"])),
        ]).unwrap();
        let b2 = RecordBatch::try_new(Arc::clone(&schema0), vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["us"])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b1]).unwrap();
        committer.commit_append_batches(2, 1_700_000_001_000, &[b2]).unwrap();

        // Standard Iceberg v2 partition evolution: drop tenant_id column and mark field-id 1000 as "void",
        // adding identity(region) as field-id 1001!
        let (v_cur, mut meta, _) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        meta.schemas.push(IcebergSchema {
            schema_type: "struct".into(),
            schema_id: 1,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 3, name: "region".into(), required: true, field_type: "string".into() },
            ],
        });
        meta.current_schema_id = 1;
        meta.partition_specs.push(IcebergPartitionSpec {
            spec_id: 1,
            fields: vec![
                serde_json::json!({"source-id": 2, "field-id": 1000, "name": "tenant_id", "transform": "void"}),
                serde_json::json!({"source-id": 3, "field-id": 1001, "name": "region", "transform": "identity"}),
            ],
        });
        meta.default_spec_id = 1;
        meta.last_partition_id = 1001;
        let v_next = v_cur + 1;
        fs_be.put(&format!("metadata/v{v_next}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        fs_be.put("metadata/version-hint.text", format!("{v_next}\n").as_bytes()).unwrap();

        // Write two new batches under the evolved Spec 1 containing "void" transform for dropped column!
        let mut committer2 = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "void_part", Vec::new()).unwrap();
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, false),
        ]));
        let b3 = RecordBatch::try_new(Arc::clone(&schema1), vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringViewArray::from(vec!["us"])),
        ]).unwrap();
        let b4 = RecordBatch::try_new(Arc::clone(&schema1), vec![
            Arc::new(Int64Array::from(vec![4])),
            Arc::new(StringViewArray::from(vec!["us"])),
        ]).unwrap();
        committer2.commit_append_batches(3, 1_700_000_002_000, &[b3]).unwrap();
        committer2.commit_append_batches(4, 1_700_000_003_000, &[b4]).unwrap();

        // Compaction must parse & compact BOTH Spec 0 (historical int) and Spec 1 (void + region)!
        let report = compact_iceberg_table(&fs_be, "void_part", &IcebergCompactionConfig {
            min_input_files: 2, committed_at_ms: Some(1_700_000_004_000), ..Default::default()
        }).unwrap();
        assert_eq!(report.partitions_compacted, 2);
        assert_eq!(report.output_data_files, 2);
        assert_eq!(report.output_rows, 4);

        // Verify Spec 1 manifest holds [PartitionValue::Null, PartitionValue::String("us")]!
        let (_, post_meta, post_manifests) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        let s1_mle = post_manifests.iter().find(|m| m.partition_spec_id == 1).expect("spec 1 manifest");
        let s1_rel = IcebergTableState::manifest_rel_path_from_uri(&post_meta.location, &s1_mle.manifest_path).unwrap();
        let (_, s1_entries) = decode_partitioned_manifest_file(&fs_be.get(&s1_rel).unwrap()).unwrap();
        assert_eq!(s1_entries.len(), 1);
        assert_eq!(s1_entries[0].1, vec![PartitionValue::Null, PartitionValue::String("us".into())]);

        // Read back full table with SyncIcebergV2Source -> all 4 rows intact!
        let tid = TableId::new("default", "void_part");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut ids = Vec::new();
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &sp).unwrap() {
                let db = item.unwrap();
                let c = db.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                ids.extend_from_slice(c.values());
            }
            cur = Some(nc);
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3, 4]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compaction_applies_retains_and_summarizes_widened_int_to_long_partition_deletes() {
        use arrow_array::Int32Array;
        use deltaring_connector::IcebergPartitionFieldSpec;

        let dir = temp_dir("widen_int_long_compact");
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let pspec0 = vec![IcebergPartitionFieldSpec {
            column: "tenant_id".into(), transform: "identity".into(), name: Some("tenant_id".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "widen_cmp", pspec0).unwrap();

        let s_i32 = Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int32, false),
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        // Epochs 1 & 2: two Int32-partitioned files in tenant_id=7 (r102 type "int" -> PartitionValue::Int(7))
        let b1 = RecordBatch::try_new(Arc::clone(&s_i32), vec![
            Arc::new(Int32Array::from(vec![7, 7])),
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ]).unwrap();
        let b2 = RecordBatch::try_new(s_i32, vec![
            Arc::new(Int32Array::from(vec![7, 7])),
            Arc::new(Int64Array::from(vec![3, 4])),
            Arc::new(Int64Array::from(vec![30, 40])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b1]).unwrap();
        committer.commit_append_batches(2, 1_700_000_001_000, &[b2]).unwrap();

        // Epoch 3: widen tenant_id Int32 -> Int64, delete (7,1) & (7,3) and upsert (7,5,50) & (1000,9,90)
        // under the same spec_id=0 (r102 type "long" -> PartitionValue::Long(7)).
        let s_i64 = Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let ups = RecordBatch::try_new(s_i64, vec![
            Arc::new(Int64Array::from(vec![7, 1000])),
            Arc::new(Int64Array::from(vec![5, 9])),
            Arc::new(Int64Array::from(vec![50, 90])),
        ]).unwrap();
        let del = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("tenant_id", DataType::Int64, false),
                Field::new("id", DataType::Int64, false),
            ])),
            vec![Arc::new(Int64Array::from(vec![7, 7])), Arc::new(Int64Array::from(vec![1, 3]))],
        ).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 3, committed_at_ms: 1_700_000_002_000,
            upsert_batches: &[ups], delete_key_batches: &[del],
            equality_columns: &["tenant_id".into(), "id".into()],
        }).unwrap();

        let read_rows = || -> Vec<(i64, i64, i64)> {
            let tid = TableId::new("default", "widen_cmp");
            let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
            let spec = src.table_spec(&tid).unwrap();
            let mut cur = None;
            let mut out = Vec::new();
            while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
                for item in src.read_split(&spec, &sp).unwrap() {
                    let rb = item.unwrap().payload;
                    let ts = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let ids = rb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    let vs = rb.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                    for r in 0..rb.num_rows() { out.push((ts.value(r), ids.value(r), vs.value(r))); }
                }
                cur = Some(nc);
            }
            out.sort_unstable();
            out
        };
        let expected = vec![(7, 2, 20), (7, 4, 40), (7, 5, 50), (1000, 9, 90)];
        assert_eq!(read_rows(), expected);

        // Pass 1: compact only 1 file in tenant_id=7 -> MUST apply widened Long(7) delete to F1
        // AND retain Long(7) delete for uncompacted Int(7) F2 (while dropping Long(1000) delete which has no seq<3 files),
        // emitting 8-byte PartitionFieldSummary bounds!
        let r1 = compact_iceberg_table(&fs_be, "widen_cmp", &IcebergCompactionConfig {
            min_input_files: 1, max_input_files_per_partition: Some(1),
            committed_at_ms: Some(1_700_000_003_000), ..Default::default()
        }).unwrap();
        assert_eq!(r1.input_delete_files_retained, 1, "widened Long(7) delete must be retained for uncompacted Int(7) file");
        assert_eq!(r1.input_delete_files_dropped, 1, "only Long(1000) upsert delete (no seq<3 data) may drop");
        assert_eq!(read_rows(), expected, "uncompacted Int(7) row (7,3) must stay deleted");

        let (_, _, ml1) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        let data_mle1 = ml1.iter().find(|m| m.content == 0).expect("data manifest");
        let psum1 = &data_mle1.partitions.as_ref().expect("summaries")[0];
        assert_eq!(psum1.lower_bound.as_deref(), Some(7i64.to_le_bytes().as_slice()));
        assert_eq!(psum1.upper_bound.as_deref(), Some(1000i64.to_le_bytes().as_slice()));

        // Pass 2: compact all remaining files in tenant_id=7 (grouping normalized F2 + F3 + F1') -> drops delete cleanly!
        let r2 = compact_iceberg_table(&fs_be, "widen_cmp", &IcebergCompactionConfig {
            min_input_files: 1, committed_at_ms: Some(1_700_000_004_000), ..Default::default()
        }).unwrap();
        assert_eq!(r2.input_delete_files_dropped, 1);
        assert_eq!(r2.input_delete_files_retained, 0);
        assert_eq!(read_rows(), expected);

        let (_, _, ml2) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        assert_eq!(ml2.len(), 1);
        let psum2 = &ml2[0].partitions.as_ref().expect("summaries")[0];
        assert_eq!(psum2.lower_bound.as_deref(), Some(7i64.to_le_bytes().as_slice()));
        assert_eq!(psum2.upper_bound.as_deref(), Some(1000i64.to_le_bytes().as_slice()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn parallel_streaming_compaction_handles_typed_int32_utf8view_deletes_in_deterministic_order() {
        use arrow_array::{Int32Array, StringViewArray};

        let dir = temp_dir("par_stream_typed");
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "typed_cmp", Vec::new()).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("code", DataType::Utf8View, true),
            Field::new("k32", DataType::Int32, true),
            Field::new("seq", DataType::Int64, false),
        ]));
        // 6 small input files -> exercises multi-wave parallel read + streaming IcebergStreamWriter!
        for f in 0..6i32 {
            let base = f * 10;
            let codes: Vec<Option<String>> = (0..10).map(|j| {
                if j == 9 && f == 0 { None } else { Some(format!("k_{:03}", base + j)) }
            }).collect();
            let k32s: Vec<Option<i32>> = (0..10).map(|j| {
                if j == 8 && f == 1 { None } else { Some(base + j) }
            }).collect();
            let seqs: Vec<i64> = (0..10).map(|j| i64::from(base + j)).collect();
            let b = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringViewArray::from(codes)),
                    Arc::new(Int32Array::from(k32s)),
                    Arc::new(Int64Array::from(seqs)),
                ],
            ).unwrap();
            committer.commit_append_batches((f + 1) as u64, 1_700_000_000_000 + i64::from(f) * 1000, &[b]).unwrap();
        }

        // Typed Utf8View equality delete (including NULL!)
        let del_str = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("code", DataType::Utf8View, true)])),
            vec![Arc::new(StringViewArray::from(vec![Some("k_005"), Some("k_025"), None]))],
        ).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 7, committed_at_ms: 1_700_000_010_000,
            upsert_batches: &[], delete_key_batches: &[del_str], equality_columns: &["code".into()],
        }).unwrap();

        // Typed Int32 equality delete (including NULL!)
        let del_i32 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k32", DataType::Int32, true)])),
            vec![Arc::new(Int32Array::from(vec![Some(12), Some(44), None]))],
        ).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 8, committed_at_ms: 1_700_000_011_000,
            upsert_batches: &[], delete_key_batches: &[del_i32], equality_columns: &["k32".into()],
        }).unwrap();

        let report = compact_iceberg_table(&fs_be, "typed_cmp", &IcebergCompactionConfig {
            min_input_files: 2,
            committed_at_ms: Some(1_700_000_012_000),
            ..Default::default()
        }).unwrap();
        // 60 input rows minus {k_005 (seq=5), k_025 (seq=25), NULL code (seq=9), k32=12 (seq=12), k32=44 (seq=44), NULL k32 (seq=18)} = 54
        assert_eq!(report.output_rows, 54);
        assert_eq!(report.input_data_files, 6);
        assert_eq!(report.input_delete_files_dropped, 2);

        // Verify strict deterministic row order preserved across parallel input waves!
        let tid = TableId::new("default", "typed_cmp");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut got_seqs = Vec::new();
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &sp).unwrap() {
                let rb = item.unwrap().payload;
                let s = rb.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                got_seqs.extend_from_slice(s.values());
            }
            cur = Some(nc);
        }
        let expected: Vec<i64> = (0..60).filter(|x| ![5, 9, 12, 18, 25, 44].contains(x)).collect();
        assert_eq!(got_seqs, expected, "parallel wave compaction must preserve exact deterministic file/row order");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
