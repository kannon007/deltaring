//! Backend-Agnostic Pure-Sync Iceberg v2 Source (`SyncIcebergV2Source`) over `SyncObjectBackend`.
//!
//! Reads local FS or S3 Iceberg v2 tables lazily with Equality Delete cancellation (`delete_seq > data_seq`),
//! `PARQUET:field_id` schema projection onto `Utf8View`/`BinaryView`, and incremental snapshot-chain scans.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrow_array::{ArrayRef, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use bytes::Bytes;
use deltaring_connector::{
    ConnectorError, NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::decode_manifest_list;
use crate::lakehouse::iceberg_backend::load_latest_metadata_from_backend;
use crate::lakehouse::iceberg_model::{
    IcebergDataFileTask, IcebergEqDeleteRef, IcebergSplitPayload, IcebergTableState,
    TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
use crate::lakehouse::iceberg_parquet_scan::{
    iceberg_schema_to_arrow, project_parquet_batch_by_field_id,
};
use crate::lakehouse::iceberg_partition::{
    decode_partitioned_manifest_file, partition_tuples_equal,
};
use crate::lakehouse::storage::SyncObjectBackend;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum IcebergScanRange {
    LatestOrPinned(Option<i64>),
    Incremental { from_excl: Option<i64>, to_incl: i64 },
}

/// Pure-sync backend-agnostic Iceberg v2 source (`LocalFsBackend` or `S3SyncBackend`).
pub struct SyncIcebergV2Source {
    backend: Arc<dyn SyncObjectBackend>,
    table_id: TableId,
    pk_columns: Vec<String>,
    metadata: TableMetadataV2,
    scan_range: IcebergScanRange,
    initial_from_snapshot: Option<i64>,
    batch_size: usize,
    planned: Option<Vec<IcebergDataFileTask>>,
}

impl SyncIcebergV2Source {
    pub fn open(backend: Arc<dyn SyncObjectBackend>, table_id: TableId) -> Result<Self, LakehouseError> {
        let (_, metadata, _) = load_latest_metadata_from_backend(backend.as_ref())?
            .ok_or_else(|| LakehouseError::InvalidInput(format!("no Iceberg metadata at '{}'", backend.root_uri())))?;
        Ok(Self::from_metadata(backend, table_id, metadata))
    }

    pub fn from_metadata(backend: Arc<dyn SyncObjectBackend>, table_id: TableId, metadata: TableMetadataV2) -> Self {
        Self {
            backend, table_id, pk_columns: Vec::new(), metadata,
            scan_range: IcebergScanRange::LatestOrPinned(None), initial_from_snapshot: None,
            batch_size: 4096, planned: None,
        }
    }

    pub fn with_pk_columns(mut self, pks: Vec<String>) -> Self { self.pk_columns = pks; self }
    pub fn with_batch_size(mut self, bs: usize) -> Self { self.batch_size = bs.max(1); self }
    pub fn with_initial_from_snapshot(mut self, sid: Option<i64>) -> Self { self.initial_from_snapshot = sid; self }
    pub fn at_snapshot(mut self, snapshot_id: i64) -> Self { self.scan_range = IcebergScanRange::LatestOrPinned(Some(snapshot_id)); self.planned = None; self }
    pub fn incremental_between(mut self, from_snapshot_excl: Option<i64>, to_snapshot_incl: i64) -> Self {
        self.scan_range = IcebergScanRange::Incremental { from_excl: from_snapshot_excl, to_incl: to_snapshot_incl }; self.planned = None; self
    }
    pub fn metadata(&self) -> &TableMetadataV2 { &self.metadata }
    fn ensure_planned(&mut self) -> Result<&[IcebergDataFileTask], LakehouseError> {
        if self.planned.is_none() { self.planned = Some(plan_backend_tasks(self.backend.as_ref(), &self.metadata, self.scan_range)?); }
        Ok(self.planned.as_deref().expect("planned"))
    }
}

fn plan_backend_tasks(
    backend: &dyn SyncObjectBackend,
    meta: &TableMetadataV2,
    range: IcebergScanRange,
) -> Result<Vec<IcebergDataFileTask>, LakehouseError> {
    let (target_sid, allowed): (i64, Option<HashSet<i64>>) = match range {
        IcebergScanRange::LatestOrPinned(pinned) => {
            let Some(sid) = pinned.or(meta.current_snapshot_id) else { return Ok(Vec::new()); };
            (sid, None)
        }
        IcebergScanRange::Incremental { from_excl, to_incl } => {
            if from_excl == Some(to_incl) { return Ok(Vec::new()); }
            let mut chain = HashSet::new();
            let mut non_append: Option<(i64, Option<&str>)> = None;
            let mut cur = Some(to_incl);
            let mut found = from_excl.is_none();
            while let Some(sid) = cur {
                if Some(sid) == from_excl { found = true; break; }
                if !chain.insert(sid) {
                    return Err(LakehouseError::InvalidInput(format!("cycle detected in snapshot parent chain at {sid}")));
                }
                let sn = meta.snapshots.iter().find(|s| s.snapshot_id == sid)
                    .ok_or_else(|| LakehouseError::InvalidInput(format!("missing snapshot {sid}")))?;
                if from_excl.is_some() && non_append.is_none() {
                    let op = sn.summary.get("operation").map(String::as_str);
                    if op != Some("append") { non_append = Some((sid, op)); }
                }
                cur = sn.parent_snapshot_id;
            }
            if !found { return Err(LakehouseError::InvalidInput(format!("snapshot {from_excl:?} not ancestor of {to_incl}"))); }
            if let Some((sid, op)) = non_append {
                return Err(LakehouseError::InvalidInput(format!(
                    "incremental append scan encountered non-append snapshot {sid} (operation={op:?})"
                )));
            }
            (to_incl, Some(chain))
        }
    };
    let snap = meta.snapshots.iter().find(|s| s.snapshot_id == target_sid)
        .ok_or_else(|| LakehouseError::InvalidInput(format!("target snapshot {target_sid} not found")))?;
    let ml_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list)?;
    let ml_entries = decode_manifest_list(&backend.get(&ml_rel)?)?;
    let (mut data_files, mut eq_dels) = (Vec::new(), Vec::new());
    for mle in &ml_entries {
        let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
        let (_, entries) = decode_partitioned_manifest_file(&backend.get(&mf_rel)?)?;
        let spec_id = mle.partition_spec_id;
        for (e, pvals) in entries {
            if e.status == 2 { continue; }
            let eff_seq = e.sequence_number.unwrap_or(mle.sequence_number);
            let eff_snap = e.snapshot_id.unwrap_or(mle.added_snapshot_id);
            let f_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &e.data_file.file_path)?;
            match e.data_file.content {
                0 => {
                    if allowed.as_ref().is_none_or(|a| a.contains(&eff_snap)) {
                        data_files.push((f_rel, eff_seq, e.data_file.record_count.max(0) as u64, spec_id, pvals));
                    }
                }
                2 => {
                    if allowed.as_ref().is_some_and(|a| a.contains(&eff_snap)) {
                        return Err(LakehouseError::InvalidInput(format!(
                            "incremental append scan encountered equality-delete manifest in snapshot {eff_snap}"
                        )));
                    }
                    let ids = e.data_file.equality_ids.unwrap_or_default();
                    if !ids.is_empty() { eq_dels.push((f_rel, eff_seq, ids, spec_id, pvals)); }
                }
                1 => {
                    return Err(LakehouseError::InvalidInput(
                        "Iceberg v2 position-delete files (content=1) are not supported by SyncIcebergV2Source".into(),
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(data_files.into_iter().map(|(rel, dseq, recs, data_spec_id, dpvals)| {
        let dels = eq_dels
            .iter()
            .filter(|(_, q, _, del_spec_id, del_pvals)| {
                *q > dseq
                    && (del_pvals.is_empty()
                        || *del_spec_id != data_spec_id
                        || partition_tuples_equal(del_pvals, &dpvals))
            })
            .map(|(r, _, ids, _, _)| IcebergEqDeleteRef { rel_path: r.clone(), equality_ids: ids.clone() })
            .collect();
        IcebergDataFileTask { data_rel_path: rel, record_count: recs, equality_deletes: dels }
    }).collect())
}

pub(crate) const DEFAULT_MAX_EQ_DELETE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) type LoadedEqDeleteSet = (Vec<usize>, RowConverter, HashSet<Vec<u8>>);

pub(crate) fn load_backend_eq_delete_set(
    backend: &dyn SyncObjectBackend,
    del_ref: &IcebergEqDeleteRef,
    table_schema: &SchemaRef,
) -> Result<LoadedEqDeleteSet, LakehouseError> {
    load_backend_eq_delete_set_bounded(backend, del_ref, table_schema, DEFAULT_MAX_EQ_DELETE_BYTES)
}

pub(crate) fn resolve_eq_delete_columns(
    eq_ids: &[i32],
    table_schema: &SchemaRef,
) -> Result<(Vec<usize>, Vec<arrow_schema::Field>), LakehouseError> {
    let (mut idxes, mut dfields) = (Vec::with_capacity(eq_ids.len()), Vec::with_capacity(eq_ids.len()));
    for &fid in eq_ids {
        let (idx, f) = table_schema.fields().iter().enumerate().find(|(_, f)| {
            f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) == Some(fid)
        }).ok_or_else(|| LakehouseError::InvalidInput(format!("eq field_id {fid} missing")))?;
        idxes.push(idx);
        dfields.push((**f).clone());
    }
    Ok((idxes, dfields))
}

pub(crate) fn load_backend_eq_delete_set_bounded(
    backend: &dyn SyncObjectBackend, del_ref: &IcebergEqDeleteRef, table_schema: &SchemaRef, max_bytes: u64,
) -> Result<LoadedEqDeleteSet, LakehouseError> {
    let (idxes, dfields) = resolve_eq_delete_columns(&del_ref.equality_ids, table_schema)?;
    let sfields = dfields.iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let del_target = Arc::new(Schema::new(dfields));
    let conv = RowConverter::new(sfields)?;
    let raw = Bytes::from(backend.get(&del_ref.rel_path)?);
    let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?.build()?;
    let (mut keys, mut mem_bytes) = (HashSet::<Vec<u8>>::new(), 0u64);
    for rb in reader {
        let proj = project_parquet_batch_by_field_id(&rb?, &del_target)?;
        let rows = conv.convert_columns(proj.columns())?;
        for r in 0..proj.num_rows() {
            let row = rows.row(r);
            let k = row.as_ref();
            if !keys.contains(k) {
                mem_bytes = mem_bytes.saturating_add(k.len() as u64 + 64);
                if mem_bytes > max_bytes {
                    return Err(LakehouseError::InvalidInput(format!(
                        "equality-delete memory budget exceeded ({mem_bytes} > {max_bytes} bytes)"
                    )));
                }
                keys.insert(k.to_vec());
            }
        }
    }
    Ok((idxes, conv, keys))
}

struct BackendSplitIter {
    backend: Arc<dyn SyncObjectBackend>,
    target: SchemaRef,
    batch_size: usize,
    split_id: u64,
    seq: u32,
    pending: VecDeque<IcebergDataFileTask>,
    eq_delete_cache: HashMap<(String, Vec<i32>), Arc<LoadedEqDeleteSet>>,
    active: Option<(ParquetRecordBatchReader, Vec<Arc<LoadedEqDeleteSet>>)>,
    done: bool,
}

impl Iterator for BackendSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done { return None; }
        loop {
            if self.active.is_none() {
                let Some(task) = self.pending.pop_front() else { self.done = true; return None; };
                let mut dels = Vec::with_capacity(task.equality_deletes.len());
                for d in &task.equality_deletes {
                    let cache_key = (d.rel_path.clone(), d.equality_ids.clone());
                    let loaded = if let Some(cached) = self.eq_delete_cache.get(&cache_key) {
                        Arc::clone(cached)
                    } else {
                        match load_backend_eq_delete_set(self.backend.as_ref(), d, &self.target) {
                            Ok(s) => {
                                let arc = Arc::new(s);
                                self.eq_delete_cache.insert(cache_key, Arc::clone(&arc));
                                arc
                            }
                            Err(e) => { self.done = true; return Some(Err(e.into())); }
                        }
                    };
                    dels.push(loaded);
                }
                let raw = match self.backend.get(&task.data_rel_path) {
                    Ok(b) => Bytes::from(b),
                    Err(e) => { self.done = true; return Some(Err(e.into())); }
                };
                let reader = match ParquetRecordBatchReaderBuilder::try_new(raw)
                    .and_then(|b| b.with_batch_size(self.batch_size).build())
                {
                    Ok(r) => r,
                    Err(e) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                };
                self.active = Some((reader, dels));
            }
            let (mut reader, dels) = self.active.take().expect("active");
            match reader.next() {
                Some(Ok(raw)) => {
                    let res = (|| -> Result<Option<DeltaBatch>, ConnectorError> {
                        let mut b = project_parquet_batch_by_field_id(&raw, &self.target)?;
                        for entry in &dels {
                            let (cidx, conv, dkeys) = entry.as_ref();
                            if b.num_rows() == 0 || dkeys.is_empty() { continue; }
                            let kcols: Vec<ArrayRef> = cidx.iter().map(|&i| Arc::clone(b.column(i))).collect();
                            let rows = conv.convert_columns(&kcols)?;
                            let keep: Vec<u32> = (0..b.num_rows())
                                .filter(|&r| !dkeys.contains(rows.row(r).as_ref()))
                                .map(|r| r as u32)
                                .collect();
                            if keep.len() < b.num_rows() {
                                b = take_record_batch(&b, &UInt32Array::from(keep))?;
                            }
                        }
                        if b.num_rows() == 0 { return Ok(None); }
                        let env = FrameEnvelope::new_data(1, 1, 0, self.split_id + 1, 0, self.seq, b.num_rows() as u32);
                        self.seq = self.seq.saturating_add(1);
                        Ok(Some(DeltaBatch::try_new(env, b, None, None)?))
                    })();
                    self.active = Some((reader, dels));
                    match res {
                        Ok(Some(q)) => return Some(Ok(q)),
                        Ok(None) => continue,
                        Err(e) => { self.done = true; return Some(Err(e)); }
                    }
                }
                Some(Err(e)) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                None => continue,
            }
        }
    }
}

impl SourceMetadata for SyncIcebergV2Source {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: true, emits_full_before_image: false, emits_unchanged_large_cols: true }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.table_id.clone()]) }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!(
                "SyncIcebergV2Source bound to '{}' queried for '{table}'",
                self.table_id
            )));
        }
        let (target_snap_id, target_schema_id) = match self.scan_range {
            IcebergScanRange::LatestOrPinned(None) => {
                (self.metadata.current_snapshot_id, self.metadata.current_schema_id)
            }
            IcebergScanRange::LatestOrPinned(Some(sid))
            | IcebergScanRange::Incremental { to_incl: sid, .. } => {
                let schema_id = self.metadata.snapshots.iter().find(|s| s.snapshot_id == sid)
                    .ok_or_else(|| ConnectorError::InvalidInput(format!("snapshot {sid} not found")))?
                    .schema_id;
                (Some(sid), schema_id)
            }
        };
        let active = self.metadata.schemas.iter().find(|s| s.schema_id == target_schema_id)
            .ok_or_else(|| ConnectorError::Protocol("missing active Iceberg schema".into()))?;
        let mut spec = TableSpec::new(self.table_id.clone(), iceberg_schema_to_arrow(active)?, self.pk_columns.clone());
        spec.properties.insert("deltaring.incremental_lineage".into(), "snapshot".into());
        if let Some(sid) = target_snap_id {
            spec.properties.insert("iceberg.snapshot_id".into(), sid.to_string());
        }
        Ok(spec)
    }
}

impl SplitEnumerator for SyncIcebergV2Source {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let start = cursor.map_or(Ok(0usize), |c| {
            c.0.as_slice().try_into().map(|a| u64::from_le_bytes(a) as usize).map_err(|_| ConnectorError::Protocol("bad cursor".into()))
        })?;
        let tasks = self.ensure_planned()?;
        if start >= tasks.len() { return Ok(None); }
        let mut end = start;
        let mut acc = 0u64;
        while end < tasks.len() {
            if end > start && acc + tasks[end].record_count > target_rows.max(1) as u64 { break; }
            acc += tasks[end].record_count;
            end += 1;
        }
        let payload = serde_json::to_vec(&IcebergSplitPayload { files: tasks[start..end].to_vec() })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: start as u64, payload }, SplitCursor((end as u64).to_le_bytes().to_vec()))))
    }
    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(self.metadata.current_snapshot_id.map(|id| OpaqueCursor::from_u64(id as u64)))
    }
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        let from_id = since.and_then(OpaqueCursor::to_u64).map(|v| v as i64).or(self.initial_from_snapshot);
        match (from_id, self.metadata.current_snapshot_id) {
            (Some(prev), Some(cur)) if prev == cur => {
                self.scan_range = IcebergScanRange::Incremental { from_excl: Some(prev), to_incl: cur };
                self.planned = Some(Vec::new());
            }
            (Some(prev), Some(cur)) => {
                self.scan_range = IcebergScanRange::Incremental { from_excl: Some(prev), to_incl: cur };
                self.planned = None;
            }
            _ => {}
        }
        Ok(())
    }
}

impl SplitReader for SyncIcebergV2Source {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: IcebergSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Box::new(BackendSplitIter {
            backend: Arc::clone(&self.backend), target: Arc::clone(&spec.schema),
            batch_size: self.batch_size, split_id: split.split_id, seq: 1,
            pending: VecDeque::from(p.files), eq_delete_cache: HashMap::new(), active: None, done: false,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::time::{SystemTime, UNIX_EPOCH};

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field};

    use crate::lakehouse::iceberg_backend::SyncIcebergV2Committer;
    use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
    use crate::lakehouse::storage::{LocalFsBackend, ObjectMetaInfo};

    #[derive(Debug)]
    struct CountingGetBackend {
        inner: LocalFsBackend,
        gets: Mutex<Vec<String>>,
    }

    impl SyncObjectBackend for CountingGetBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
            self.gets.lock().unwrap().push(rel.to_string());
            self.inner.get(rel)
        }
        fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
        fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
        fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
        fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
            self.inner.put_if_absent(rel, bytes, ev, nv)
        }
        fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
    }

    #[test]
    fn split_reader_caches_equality_delete_sets_across_multiple_data_files() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_eq_cache_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "cache_tbl", Vec::new()).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        for ep in 1..=3u64 {
            let start = (ep as i64 - 1) * 10 + 1;
            let b = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from((start..start + 5).collect::<Vec<_>>()))]).unwrap();
            committer.commit_append_batches(ep, 1_700_000_000_000 + ep as i64, &[b]).unwrap();
        }
        let del = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1, 11, 21]))]).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 4, committed_at_ms: 1_700_000_000_010,
            upsert_batches: &[], delete_key_batches: &[del], equality_columns: &["id".into()],
        }).unwrap();

        let spy = Arc::new(CountingGetBackend { inner: LocalFsBackend::open_or_create(&dir).unwrap(), gets: Mutex::new(Vec::new()) });
        let tid = TableId::new("default", "cache_tbl");
        let mut src = SyncIcebergV2Source::open(spy.clone(), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let (split, _) = src.next_split(&spec, None, 1000).unwrap().expect("single split with 3 data files");
        spy.gets.lock().unwrap().clear();

        let mut got = Vec::new();
        for item in src.read_split(&spec, &split).unwrap() {
            let rb = item.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            got.extend_from_slice(ids.values());
        }
        assert_eq!(got.len(), 12);
        let del_gets = spy.gets.lock().unwrap().iter().filter(|k| k.contains("eq_del_")).count();
        assert_eq!(del_gets, 1, "equality-delete Parquet must be fetched once across 3 data files, got {del_gets}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn partitioned_equality_delete_only_deletes_matching_partition() {
        use arrow_array::StringViewArray;
        use deltaring_connector::IcebergPartitionFieldSpec;
        use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
        use crate::lakehouse::avro_ocf::{
            encode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry,
        };
        use crate::lakehouse::iceberg_model::{IcebergSnapshot, IcebergSnapshotLogEntry};
        use crate::lakehouse::iceberg_partition::{
            encode_partitioned_manifest_file, parse_partition_fields_from_spec, PartitionValue,
        };

        let dir = std::env::temp_dir().join(format!(
            "deltaring_part_eq_del_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let part_specs = vec![IcebergPartitionFieldSpec {
            column: "region".into(),
            transform: "identity".into(),
            name: Some("region".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "part_eq_tbl", part_specs).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 1, 2])),
                Arc::new(StringViewArray::from(vec!["us", "us", "eu", "eu"])),
            ],
        ).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[batch]).unwrap();

        // Append a Spark/Flink-style partitioned equality delete in partition region="us"
        // whose equality_ids=[1] (id ONLY, excluding partition col region) deleting id=1!
        let (v1, mut meta, mut manifests) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
        let act_schema = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).unwrap().clone();
        let pspec = meta.partition_specs.iter().find(|s| s.spec_id == meta.default_spec_id).unwrap().clone();
        let pfields = parse_partition_fields_from_spec(&act_schema, &pspec).unwrap();
        let del_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "1".into())])),
        ]));
        let del_rb = RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let (del_bytes, _) = export_batches_to_parquet_with_metadata(&[del_rb], ParquetFloatEncoding::Plain, false)
            .unwrap().unwrap();
        let del_rel = "data/region=us/eq_del_us_only.parquet";
        fs_be.put(del_rel, &del_bytes).unwrap();

        let seq2 = meta.last_sequence_number + 1;
        let snap2_id = meta.current_snapshot_id.unwrap() + 100;
        let trimmed_loc = meta.location.trim_end_matches('/').to_string();
        let del_entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(snap2_id), sequence_number: Some(seq2), file_sequence_number: Some(seq2),
            data_file: ManifestDataFile {
                content: 2, file_path: format!("{trimmed_loc}/{del_rel}"), file_format: "PARQUET".into(),
                record_count: 1, file_size_in_bytes: del_bytes.len() as i64,
                column_sizes: None, value_counts: None, null_value_counts: None, nan_value_counts: None,
                lower_bounds: None, upper_bounds: None, key_metadata: None, split_offsets: None,
                equality_ids: Some(vec![1]), sort_order_id: Some(0),
            },
        };
        let dmf_avro = encode_partitioned_manifest_file(
            &[(del_entry, vec![PartitionValue::String("us".into())])],
            &serde_json::to_string(&act_schema).unwrap(), act_schema.schema_id, pspec.spec_id, &pfields, b"deletes",
        );
        let dmf_rel = "metadata/del-us-only-m0.avro";
        fs_be.put(dmf_rel, &dmf_avro).unwrap();
        manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{dmf_rel}"), manifest_length: dmf_avro.len() as i64,
            partition_spec_id: pspec.spec_id, content: 1, sequence_number: seq2, min_sequence_number: seq2,
            added_snapshot_id: snap2_id, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 1, existing_rows_count: 0, deleted_rows_count: 0, partitions: None, key_metadata: None,
        });
        let ml_avro = encode_manifest_list(&manifests, snap2_id, meta.current_snapshot_id, seq2);
        let ml_rel = format!("metadata/snap-{snap2_id}-ml.avro");
        fs_be.put(&ml_rel, &ml_avro).unwrap();
        meta.last_sequence_number = seq2;
        meta.current_snapshot_id = Some(snap2_id);
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: snap2_id, parent_snapshot_id: meta.snapshots.last().map(|s| s.snapshot_id),
            sequence_number: seq2, timestamp_ms: 1_700_000_000_500,
            manifest_list: format!("{trimmed_loc}/{ml_rel}"), schema_id: act_schema.schema_id,
            summary: std::collections::BTreeMap::from([("operation".into(), "delete".into())]),
        });
        meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_000_500, snapshot_id: snap2_id });
        let v2 = v1 + 1;
        fs_be.put(&format!("metadata/v{v2}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        fs_be.put("metadata/version-hint.text", format!("{v2}\n").as_bytes()).unwrap();

        let tid = TableId::new("default", "part_eq_tbl");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut got: Vec<(i64, String)> = Vec::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &split).unwrap() {
                let rb = item.unwrap().payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let regs = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..rb.num_rows() {
                    got.push((ids.value(r), regs.value(r).to_string()));
                }
            }
            cur = Some(next_cur);
        }
        got.sort();
        assert_eq!(
            got,
            vec![(1, "eu".into()), (2, "eu".into()), (2, "us".into())],
            "partitioned equality delete for region=us must NOT delete id=1 in region=eu!"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn evolved_partition_spec_equality_delete_applies_to_older_spec_data_files() {
        use arrow_array::{Date32Array, StringViewArray};
        use deltaring_connector::IcebergPartitionFieldSpec;
        use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
        use crate::lakehouse::avro_ocf::{
            encode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry,
        };
        use crate::lakehouse::iceberg_model::{
            IcebergPartitionSpec, IcebergSnapshot, IcebergSnapshotLogEntry,
        };
        use crate::lakehouse::iceberg_partition::{
            encode_partitioned_manifest_file, parse_partition_fields_from_spec, PartitionValue,
        };

        let dir = std::env::temp_dir().join(format!(
            "deltaring_evolved_spec_del_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let part_specs = vec![IcebergPartitionFieldSpec {
            column: "region".into(), transform: "identity".into(), name: Some("region".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "evo_tbl", part_specs).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, false),
            Field::new("dt", DataType::Date32, false),
        ]));
        // Spec 0 ([region]): id=1,2 in region="us" and id=1,2 in region="eu"
        let b0 = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![1, 2, 1, 2])),
            Arc::new(StringViewArray::from(vec!["us", "us", "eu", "eu"])),
            Arc::new(Date32Array::from(vec![20_000, 20_000, 20_000, 20_000])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b0]).unwrap();

        // Evolve partition spec -> spec 1 ([region, day(dt)]), add spec-1 data + spec-1 equality delete (region="us", day=20001)
        let (v1, mut meta, mut manifests) = load_latest_metadata_from_backend(fs_be.as_ref()).unwrap().unwrap();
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

        let data_arrow = iceberg_schema_to_arrow(&act_schema).unwrap();
        let make_pq = |ids: Vec<i64>, regs: Vec<&str>, dts: Vec<i32>| -> Vec<u8> {
            let rb = RecordBatch::try_new(Arc::clone(&data_arrow), vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringViewArray::from(regs)),
                Arc::new(Date32Array::from(dts)),
            ]).unwrap();
            export_batches_to_parquet_with_metadata(&[rb], ParquetFloatEncoding::Plain, false).unwrap().unwrap().0
        };
        let d_us = make_pq(vec![3], vec!["us"], vec![20_001]);
        let d_eu = make_pq(vec![3], vec!["eu"], vec![20_001]);
        fs_be.put("data/region=us/dt_day=2024-10-05/s1_us.parquet", &d_us).unwrap();
        fs_be.put("data/region=eu/dt_day=2024-10-05/s1_eu.parquet", &d_eu).unwrap();

        let seq2 = meta.last_sequence_number + 1;
        let snap2 = meta.current_snapshot_id.unwrap() + 100;
        let mk_entry = |rel: &str, bytes_len: usize, snap: i64, seq: i64| ManifestEntryRecord {
            status: 1, snapshot_id: Some(snap), sequence_number: Some(seq), file_sequence_number: Some(seq),
            data_file: ManifestDataFile {
                content: 0, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
                record_count: 1, file_size_in_bytes: bytes_len as i64,
                column_sizes: None, value_counts: None, null_value_counts: None, nan_value_counts: None,
                lower_bounds: None, upper_bounds: None, key_metadata: None, split_offsets: None,
                equality_ids: None, sort_order_id: Some(0),
            },
        };
        let mf2 = encode_partitioned_manifest_file(
            &[
                (mk_entry("data/region=us/dt_day=2024-10-05/s1_us.parquet", d_us.len(), snap2, seq2),
                 vec![PartitionValue::String("us".into()), PartitionValue::Int(20_001)]),
                (mk_entry("data/region=eu/dt_day=2024-10-05/s1_eu.parquet", d_eu.len(), snap2, seq2),
                 vec![PartitionValue::String("eu".into()), PartitionValue::Int(20_001)]),
            ],
            &serde_json::to_string(&act_schema).unwrap(), act_schema.schema_id, 1, &pfields1, b"data",
        );
        fs_be.put("metadata/s1-data-m0.avro", &mf2).unwrap();
        manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/metadata/s1-data-m0.avro"), manifest_length: mf2.len() as i64,
            partition_spec_id: 1, content: 0, sequence_number: seq2, min_sequence_number: seq2,
            added_snapshot_id: snap2, added_files_count: 2, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 2, existing_rows_count: 0, deleted_rows_count: 0, partitions: None, key_metadata: None,
        });

        // Spec-1 equality delete in partition ("us", 20001) deleting id IN (1, 3):
        // MUST apply to ALL spec-0 files (different spec_id -> deletes id=1 in both us & eu)
        // AND ONLY to matching spec-1 partition ("us", 20001) (deletes id=3 in us, preserves id=3 in eu)!
        let del_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "1".into())])),
        ]));
        let del_rb = RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(vec![1, 3]))]).unwrap();
        let (del_bytes, _) = export_batches_to_parquet_with_metadata(&[del_rb], ParquetFloatEncoding::Plain, false).unwrap().unwrap();
        fs_be.put("data/region=us/dt_day=2024-10-05/eq_del_s1.parquet", &del_bytes).unwrap();
        let seq3 = seq2 + 1;
        let snap3 = snap2 + 100;
        let del_entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(snap3), sequence_number: Some(seq3), file_sequence_number: Some(seq3),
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
            partition_spec_id: 1, content: 1, sequence_number: seq3, min_sequence_number: seq3,
            added_snapshot_id: snap3, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 2, existing_rows_count: 0, deleted_rows_count: 0, partitions: None, key_metadata: None,
        });
        let ml_avro = encode_manifest_list(&manifests, snap3, meta.current_snapshot_id, seq3);
        let ml_rel = format!("metadata/snap-{snap3}-ml.avro");
        fs_be.put(&ml_rel, &ml_avro).unwrap();
        meta.last_sequence_number = seq3;
        meta.current_snapshot_id = Some(snap3);
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: snap3, parent_snapshot_id: meta.snapshots.last().map(|s| s.snapshot_id),
            sequence_number: seq3, timestamp_ms: 1_700_000_000_900,
            manifest_list: format!("{trimmed_loc}/{ml_rel}"), schema_id: act_schema.schema_id,
            summary: std::collections::BTreeMap::from([("operation".into(), "delete".into())]),
        });
        meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_000_900, snapshot_id: snap3 });
        let v2 = v1 + 1;
        fs_be.put(&format!("metadata/v{v2}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        fs_be.put("metadata/version-hint.text", format!("{v2}\n").as_bytes()).unwrap();

        let tid = TableId::new("default", "evo_tbl");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut got: Vec<(i64, String)> = Vec::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &split).unwrap() {
                let rb = item.unwrap().payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let regs = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..rb.num_rows() { got.push((ids.value(r), regs.value(r).to_string())); }
            }
            cur = Some(next_cur);
        }
        got.sort();
        assert_eq!(
            got,
            vec![(2, "eu".into()), (2, "us".into()), (3, "eu".into())],
            "spec-1 equality delete must apply across spec-0 files AND narrow scope within spec-1"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn int_to_long_partition_widening_applies_equality_deletes_and_upserts() {
        use arrow_array::Int32Array;
        use deltaring_connector::IcebergPartitionFieldSpec;

        let dir = std::env::temp_dir().join(format!(
            "deltaring_widened_part_del_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fs_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let part_specs = vec![IcebergPartitionFieldSpec {
            column: "id".into(), transform: "identity".into(), name: Some("id".into()),
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&fs_be), "widen_tbl", part_specs).unwrap();

        // Epoch 1: id is Int32 -> spec_id=0 manifest writes PartitionValue::Int(7) & Int(8).
        let s_i32 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let b1 = RecordBatch::try_new(s_i32, vec![
            Arc::new(Int32Array::from(vec![7, 8])),
            Arc::new(Int64Array::from(vec![100, 200])),
        ]).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, &[b1]).unwrap();

        // Epoch 2: widen id Int32 -> Int64 and delete id=7i64 + upsert (8i64, 888) & (9i64, 999)
        // under the SAME spec_id=0 (delete manifest encodes PartitionValue::Long(7) & Long(8)).
        let s_i64 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let ups = RecordBatch::try_new(s_i64, vec![
            Arc::new(Int64Array::from(vec![8, 9])),
            Arc::new(Int64Array::from(vec![888, 999])),
        ]).unwrap();
        let del = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![7]))],
        ).unwrap();
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2, committed_at_ms: 1_700_000_001_000,
            upsert_batches: &[ups], delete_key_batches: &[del], equality_columns: &["id".into()],
        }).unwrap();

        let tid = TableId::new("default", "widen_tbl");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&fs_be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut got = Vec::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
            for item in src.read_split(&spec, &split).unwrap() {
                let rb = item.unwrap().payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = rb.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..rb.num_rows() { got.push((ids.value(r), vals.value(r))); }
            }
            cur = Some(next_cur);
        }
        got.sort_unstable();
        assert_eq!(
            got,
            vec![(8, 888), (9, 999)],
            "widened Long(7)/Long(8) equality delete must cancel historical Int(7)/Int(8) rows"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eq_delete_loader_enforces_memory_budget() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_eq_budget_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let be = LocalFsBackend::open_or_create(&dir).unwrap();
        let del_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false)
                .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "1".into())])),
        ]));
        let rb = RecordBatch::try_new(Arc::clone(&del_schema), vec![Arc::new(Int64Array::from((0..20i64).collect::<Vec<_>>()))]).unwrap();
        let (pq, _) = deltaring_ring::export_batches_to_parquet_with_metadata(&[rb], deltaring_ring::ParquetFloatEncoding::Plain, false).unwrap().unwrap();
        be.put("data/eq.parquet", &pq).unwrap();
        let err = load_backend_eq_delete_set_bounded(
            &be,
            &IcebergEqDeleteRef { rel_path: "data/eq.parquet".into(), equality_ids: vec![1] },
            &del_schema,
            128,
        ).unwrap_err().to_string();
        assert!(err.contains("memory budget exceeded"), "unexpected error: {err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
