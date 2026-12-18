//! Backend-Agnostic Pure-Sync Iceberg v2 Committer & Partition/Chunk-Parallel Encoder
//! (`iceberg_backend`).
//!
//! Operates identically over [`LocalFsBackend`] or [`S3SyncBackend`] (`Arc<dyn SyncObjectBackend>`)
//! with ZERO `tokio`, full hidden-partition support (`r102` + `PartitionFieldSummary`), Equality
//! Deletes (`content = 2`), parallel chunk/partition Parquet encoding, and atomic CAS.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::Schema;
use arrow_select::take::take_record_batch;
use deltaring_connector::IcebergPartitionFieldSpec;
use deltaring_core::deterministic_hash64;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{
    decode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry,
};
pub use crate::lakehouse::iceberg_backend_sink::SyncIcebergTransactionalSink;
use crate::lakehouse::iceberg_backend_stage::{MonotonicPkTracker, PreparedBackendOutcome};
use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
use crate::lakehouse::iceberg_meta::prepare_iceberg_schema_only;
use crate::lakehouse::iceberg_model::{
    IcebergCommitReceipt, IcebergSnapshot, IcebergTableState, TableMetadataV2,
};
use crate::lakehouse::iceberg_partition::{
    group_partition_indices, resolve_partition_fields, IcebergPartitionField, PartitionValue,
};
use crate::lakehouse::iceberg_stats::extract_iceberg_file_stats;
use crate::lakehouse::storage::SyncObjectBackend;

/// Default single-partition chunk threshold (`65,536` rows): batches at or above `2 * chunk`
/// automatically split into contiguous `32,768`-row slices encoded & uploaded in parallel (`T5.3`).
pub const DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS: usize = 32_768;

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
            let snap = meta
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == sid)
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
        status: 1,
        snapshot_id: None,
        sequence_number: None,
        file_sequence_number: None,
        data_file: ManifestDataFile {
            content: 0,
            file_path: format!("{trimmed_loc}/{rel}"),
            file_format: "PARQUET".into(),
            record_count: slice[0].num_rows() as i64,
            file_size_in_bytes: pbytes.len() as i64,
            column_sizes: (!stats.column_sizes.is_empty()).then_some(stats.column_sizes),
            value_counts: (!stats.value_counts.is_empty()).then_some(stats.value_counts),
            null_value_counts: (!stats.null_value_counts.is_empty()).then_some(stats.null_value_counts),
            nan_value_counts: (!stats.nan_value_counts.is_empty()).then_some(stats.nan_value_counts),
            lower_bounds: (!stats.lower_bounds.is_empty()).then_some(stats.lower_bounds),
            upper_bounds: (!stats.upper_bounds.is_empty()).then_some(stats.upper_bounds),
            key_metadata: None,
            split_offsets: (!stats.split_offsets.is_empty()).then_some(stats.split_offsets),
            equality_ids: None,
            sort_order_id: Some(0),
        },
    };
    Ok((entry, tuple, pbytes.len() as u64, ch, rel))
}

enum PartSlice { Range(usize, usize), Indices(Vec<u32>) }

fn build_partition_tasks(
    combined: &RecordBatch,
    part_fields: &[IcebergPartitionField],
    chunk_rows: usize,
) -> Result<Vec<(Vec<PartitionValue>, String, PartSlice)>, LakehouseError> {
    let min_split = chunk_rows.saturating_mul(2);
    let mut out = Vec::new();
    if part_fields.is_empty() {
        let total = combined.num_rows();
        if chunk_rows == 0 || total < min_split {
            out.push((Vec::new(), String::new(), PartSlice::Range(0, total)));
        } else {
            let mut off = 0usize;
            while off < total {
                let len = (total - off).min(chunk_rows);
                out.push((Vec::new(), String::new(), PartSlice::Range(off, len)));
                off += len;
            }
        }
        return Ok(out);
    }
    for (tuple, dir, idxs) in group_partition_indices(combined, part_fields)? {
        if chunk_rows == 0 || idxs.len() < min_split {
            out.push((tuple, dir, PartSlice::Indices(idxs)));
        } else {
            for ch in idxs.chunks(chunk_rows) {
                out.push((tuple.clone(), dir.clone(), PartSlice::Indices(ch.to_vec())));
            }
        }
    }
    Ok(out)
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
    parallel_chunk_rows: usize,
    max_workers: usize,
) -> Result<WrittenPartitionedData, LakehouseError> {
    let parts = build_partition_tasks(combined, part_fields, parallel_chunk_rows)?;
    let n = parts.len();
    let eff_workers = if max_workers == 0 {
        std::thread::available_parallelism().map_or(8, |p| p.get()).min(16)
    } else {
        max_workers
    };
    let run_one = |pi: usize, tuple: Vec<PartitionValue>, dir: String, slice: PartSlice| {
        let sub = match slice {
            PartSlice::Range(o, l) => combined.slice(o, l),
            PartSlice::Indices(idxs) => take_record_batch(combined, &UInt32Array::from(idxs))?,
        };
        encode_and_put_partition(backend, trimmed_loc, field_ids, file_tag, float_encoding, pi, tuple, dir, sub)
    };
    let ordered = if n <= 1 || eff_workers <= 1 {
        parts.into_iter().enumerate().map(|(pi, (t, d, s))| run_one(pi, t, d, s)).collect::<Result<Vec<_>, _>>()?
    } else {
        type PartInput = (Vec<PartitionValue>, String, PartSlice);
        type PartOutput = (ManifestEntryRecord, Vec<PartitionValue>, u64, u64, String);
        let tasks: Mutex<Vec<Option<PartInput>>> = Mutex::new(parts.into_iter().map(Some).collect());
        let results: Mutex<Vec<Option<Result<PartOutput, LakehouseError>>>> = Mutex::new((0..n).map(|_| None).collect());
        let cursor = AtomicUsize::new(0);
        let workers = n.min(eff_workers);
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    let pi = cursor.fetch_add(1, Ordering::Relaxed);
                    if pi >= n { break; }
                    let Some((t, d, sl)) = tasks.lock().unwrap_or_else(|e| e.into_inner())[pi].take() else { continue };
                    let res = run_one(pi, t, d, sl);
                    results.lock().unwrap_or_else(|e| e.into_inner())[pi] = Some(res);
                });
            }
        });
        results.into_inner().unwrap_or_else(|e| e.into_inner()).into_iter()
            .map(|slot| slot.unwrap_or_else(|| Err(LakehouseError::Transport("missing partition upload result".into()))))
            .collect::<Result<Vec<_>, _>>()?
    };

    let (mut mf_entries, mut tuples, mut written_rels) =
        (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let (mut added_bytes, mut hash_mix) = (0u64, seed_mix);
    let mut first_data_rel = String::new();
    for (pi, (entry, tuple, len, ch, rel)) in ordered.into_iter().enumerate() {
        hash_mix ^= ch.rotate_left((pi as u32) % 31);
        if first_data_rel.is_empty() {
            first_data_rel = rel.clone();
        }
        written_rels.push(rel);
        added_bytes += len;
        tuples.push(tuple.clone());
        mf_entries.push((entry, tuple));
    }
    Ok(WrittenPartitionedData {
        mf_entries,
        tuples,
        added_bytes,
        hash_mix,
        first_data_rel,
        written_rels,
    })
}

/// Pure-sync backend-agnostic Iceberg v2 committer with hidden partitions & atomic CAS.
#[derive(Debug)]
pub struct SyncIcebergV2Committer {
    pub(crate) backend: Arc<dyn SyncObjectBackend>,
    pub(crate) partition_specs: Vec<IcebergPartitionFieldSpec>,
    pub(crate) float_encoding: ParquetFloatEncoding,
    pub(crate) parallel_encode_chunk_rows: usize,
    pub(crate) parallel_encode_workers: usize,
    pub(crate) state: IcebergTableState,
    pub(crate) monotonic_pk: MonotonicPkTracker,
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
        let monotonic_pk = if state.active_manifests.is_empty() {
            MonotonicPkTracker::EmptyTable
        } else {
            MonotonicPkTracker::Disabled
        };
        Ok(Self {
            backend,
            partition_specs,
            float_encoding: ParquetFloatEncoding::ByteStreamSplit,
            parallel_encode_chunk_rows: DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS,
            parallel_encode_workers: 0,
            state,
            monotonic_pk,
        })
    }

    pub fn with_parallel_encode_chunk_rows(mut self, chunk_rows: usize) -> Self {
        self.parallel_encode_chunk_rows = chunk_rows;
        self
    }

    pub fn with_parallel_encode_workers(mut self, workers: usize) -> Self {
        self.parallel_encode_workers = workers;
        self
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
            &self.state.table_name,
            &self.state.location,
            self.state.current_version,
            self.state.current_metadata.as_ref(),
            schema,
            committed_at_ms,
        )?
        else {
            return Ok((self.state.current_version, false));
        };
        if !self.partition_specs.is_empty() && self.state.current_metadata.is_none() {
            let active = prepared.metadata.schemas.last().expect("schema");
            let (_, pspec, last_pid) = resolve_partition_fields(active, &self.partition_specs)?;
            prepared.metadata.partition_specs = vec![pspec];
            prepared.metadata.last_partition_id = last_pid;
            prepared.metadata_json = serde_json::to_vec_pretty(&prepared.metadata)?;
        }
        self.backend.put_if_absent(
            &prepared.metadata_rel_path,
            &prepared.metadata_json,
            self.state.current_version,
            prepared.next_version,
        )?;
        let active = self.state.active_manifests.clone();
        self.state.apply_commit(prepared.next_version, prepared.metadata, active);
        let _ = self
            .backend
            .put("metadata/version-hint.text", format!("{}\n", prepared.next_version).as_bytes());
        Ok((prepared.next_version, true))
    }

    pub fn commit_append_batches(
        &mut self,
        epoch_id: u64,
        committed_at_ms: i64,
        batches: &[RecordBatch],
    ) -> Result<IcebergCommitReceipt, LakehouseError> {
        match self.prepare_append_batches(epoch_id, committed_at_ms, batches)? {
            PreparedBackendOutcome::AlreadyCommitted { version } => {
                let ex = self.find_epoch_snapshot(epoch_id).expect("existing snapshot");
                Ok(IcebergCommitReceipt {
                    metadata_version: version,
                    snapshot_id: ex.snapshot_id,
                    sequence_number: ex.sequence_number,
                    data_file_path: String::new(),
                    manifest_file_path: String::new(),
                    manifest_list_path: ex.manifest_list.clone(),
                    metadata_file_path: format!("metadata/v{version}.metadata.json"),
                    added_records: 0,
                    added_file_size_bytes: 0,
                })
            }
            PreparedBackendOutcome::Noop { .. } => {
                Err(LakehouseError::InvalidInput("cannot commit zero rows".into()))
            }
            PreparedBackendOutcome::Staged(staged) => self.commit_staged_backend(*staged),
        }
    }

    pub fn commit_equality_epoch(
        &mut self,
        req: &IcebergEqualityCommitRequest<'_>,
    ) -> Result<(u64, u64, bool), LakehouseError> {
        match self.prepare_equality_epoch(req)? {
            PreparedBackendOutcome::AlreadyCommitted { version } => Ok((version, 0, true)),
            PreparedBackendOutcome::Noop { version } => Ok((version, 0, false)),
            PreparedBackendOutcome::Staged(staged) => {
                let rec = self.commit_staged_backend(*staged)?;
                Ok((rec.metadata_version, rec.added_records, false))
            }
        }
    }
}
