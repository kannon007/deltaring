//! Backend-Agnostic Pure-Sync Iceberg v2 Committer & Partition/Chunk-Parallel Encoder
//! (`iceberg_backend`).
//!
//! Operates identically over [`LocalFsBackend`] or [`S3SyncBackend`] (`Arc<dyn SyncObjectBackend>`)
//! with ZERO `tokio`, full hidden-partition support (`r102` + `PartitionFieldSummary`), Equality
//! Deletes (`content = 2`), parallel chunk/partition Parquet encoding, and atomic CAS.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use deltaring_connector::{ColumnEvolution, IcebergPartitionFieldSpec};
use deltaring_ring::ParquetFloatEncoding;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_list, ManifestListEntry};
pub use crate::lakehouse::iceberg_backend_sink::SyncIcebergTransactionalSink;
use crate::lakehouse::iceberg_backend_stage::{MonotonicPkTracker, PreparedBackendOutcome};
use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
use crate::lakehouse::iceberg_meta::{
    prepare_iceberg_evolutions_only, prepare_iceberg_schema_only, PreparedSchemaOnlyCommit,
};
use crate::lakehouse::iceberg_model::{
    IcebergCommitReceipt, IcebergSnapshot, IcebergTableState, TableMetadataV2,
};
pub(crate) use crate::lakehouse::iceberg_parallel_put::{
    write_partitioned_parquet_files, WrittenPartitionedData,
};
use crate::lakehouse::iceberg_partition::resolve_partition_fields;
use crate::lakehouse::storage::SyncObjectBackend;

/// Default single-partition chunk threshold (`65,536` rows): batches at or above `2 * chunk`
/// automatically split into contiguous `32,768`-row slices encoded & uploaded in parallel (`T5.3`).
pub const DEFAULT_PARALLEL_ENCODE_CHUNK_ROWS: usize = 32_768;

pub(crate) fn parse_metadata_version_from_key(key: &str) -> Option<u64> {
    let fname = key.strip_prefix("metadata/")?;
    let ver_str = fname.strip_prefix('v')?.strip_suffix(".metadata.json")?;
    ver_str.parse::<u64>().ok().filter(|&v| v > 0)
}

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
    if latest_bytes.is_none() {
        let max_listed = backend
            .list_prefix("metadata/")?
            .iter()
            .filter_map(|m| parse_metadata_version_from_key(&m.key))
            .max();
        if let Some(mv) = max_listed {
            if let Some(bytes) = backend.get_if_exists(&format!("metadata/v{mv}.metadata.json"))? {
                latest_v = mv;
                latest_bytes = Some(bytes);
                let mut next_probe = mv.saturating_add(1);
                while let Some(nb) = backend.get_if_exists(&format!("metadata/v{next_probe}.metadata.json"))? {
                    latest_v = next_probe;
                    latest_bytes = Some(nb);
                    next_probe = next_probe.saturating_add(1);
                }
            }
        }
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

    fn commit_prepared_schema_only(
        &mut self,
        mut prepared: PreparedSchemaOnlyCommit,
    ) -> Result<(u64, bool), LakehouseError> {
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
        let _ = crate::lakehouse::iceberg_gc_guard::advance_version_hint_monotonic(
            self.backend.as_ref(),
            prepared.next_version,
            false,
        );
        Ok((prepared.next_version, true))
    }

    pub fn ensure_schema(&mut self, schema: &Schema, committed_at_ms: i64) -> Result<(u64, bool), LakehouseError> {
        let Some(prepared) = prepare_iceberg_schema_only(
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
        self.commit_prepared_schema_only(prepared)
    }

    pub fn apply_schema_evolutions(
        &mut self,
        actions: &[ColumnEvolution],
        committed_at_ms: i64,
    ) -> Result<(u64, bool), LakehouseError> {
        let Some(prepared) = prepare_iceberg_evolutions_only(
            &self.state.table_name,
            &self.state.location,
            self.state.current_version,
            self.state.current_metadata.as_ref(),
            actions,
            committed_at_ms,
        )?
        else {
            return Ok((self.state.current_version, false));
        };
        self.commit_prepared_schema_only(prepared)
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
