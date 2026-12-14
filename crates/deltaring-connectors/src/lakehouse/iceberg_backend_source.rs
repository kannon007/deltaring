//! Backend-Agnostic Pure-Sync Iceberg v2 Source (`SyncIcebergV2Source`) over `SyncObjectBackend`.
//!
//! Reads local FS or S3 Iceberg v2 tables lazily with Equality Delete cancellation (`delete_seq > data_seq`),
//! `PARQUET:field_id` schema projection onto `Utf8View`/`BinaryView`, and incremental snapshot-chain scans.

use std::collections::{HashSet, VecDeque};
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
use crate::lakehouse::avro_ocf::{decode_manifest_file, decode_manifest_list};
use crate::lakehouse::iceberg_backend::load_latest_metadata_from_backend;
use crate::lakehouse::iceberg_model::{IcebergTableState, TableMetadataV2, PARQUET_FIELD_ID_KEY};
use crate::lakehouse::iceberg_parquet_scan::{
    iceberg_schema_to_arrow, project_parquet_batch_by_field_id,
};
use crate::lakehouse::iceberg_source::{IcebergDataFileTask, IcebergEqDeleteRef, IcebergSplitPayload};
use crate::lakehouse::storage::SyncObjectBackend;

/// Pure-sync backend-agnostic Iceberg v2 source (`LocalFsBackend` or `S3SyncBackend`).
pub struct SyncIcebergV2Source {
    backend: Arc<dyn SyncObjectBackend>,
    table_id: TableId,
    pk_columns: Vec<String>,
    metadata: TableMetadataV2,
    from_snapshot_excl: Option<i64>,
    batch_size: usize,
    planned: Option<Vec<IcebergDataFileTask>>,
}

impl SyncIcebergV2Source {
    pub fn open(backend: Arc<dyn SyncObjectBackend>, table_id: TableId) -> Result<Self, LakehouseError> {
        let (_, metadata, _) = load_latest_metadata_from_backend(backend.as_ref())?
            .ok_or_else(|| LakehouseError::InvalidInput(format!("no Iceberg metadata at '{}'", backend.root_uri())))?;
        Ok(Self { backend, table_id, pk_columns: Vec::new(), metadata, from_snapshot_excl: None, batch_size: 4096, planned: None })
    }

    pub fn from_metadata(backend: Arc<dyn SyncObjectBackend>, table_id: TableId, metadata: TableMetadataV2) -> Self {
        Self { backend, table_id, pk_columns: Vec::new(), metadata, from_snapshot_excl: None, batch_size: 4096, planned: None }
    }

    pub fn with_pk_columns(mut self, pks: Vec<String>) -> Self { self.pk_columns = pks; self }
    pub fn with_batch_size(mut self, bs: usize) -> Self { self.batch_size = bs.max(1); self }
    pub fn with_initial_from_snapshot(mut self, sid: Option<i64>) -> Self { self.from_snapshot_excl = sid; self }

    fn ensure_planned(&mut self) -> Result<&[IcebergDataFileTask], LakehouseError> {
        if self.planned.is_none() {
            self.planned = Some(plan_backend_tasks(self.backend.as_ref(), &self.metadata, self.from_snapshot_excl)?);
        }
        Ok(self.planned.as_deref().expect("planned"))
    }
}

pub(crate) fn plan_backend_tasks(
    backend: &dyn SyncObjectBackend,
    meta: &TableMetadataV2,
    from_excl: Option<i64>,
) -> Result<Vec<IcebergDataFileTask>, LakehouseError> {
    let Some(cur_sid) = meta.current_snapshot_id else { return Ok(Vec::new()); };
    if from_excl == Some(cur_sid) { return Ok(Vec::new()); }
    let allowed: Option<HashSet<i64>> = if let Some(fe) = from_excl {
        let mut chain = HashSet::new();
        let mut cur = Some(cur_sid);
        let mut found = false;
        while let Some(sid) = cur {
            if sid == fe { found = true; break; }
            let sn = meta.snapshots.iter().find(|s| s.snapshot_id == sid)
                .ok_or_else(|| LakehouseError::InvalidInput(format!("missing snapshot {sid}")))?;
            chain.insert(sid);
            cur = sn.parent_snapshot_id;
        }
        if !found { return Err(LakehouseError::InvalidInput(format!("snapshot {fe} not ancestor of {cur_sid}"))); }
        Some(chain)
    } else { None };
    let snap = meta.snapshots.iter().find(|s| s.snapshot_id == cur_sid)
        .ok_or_else(|| LakehouseError::InvalidInput("missing current snapshot".into()))?;
    let ml_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list)?;
    let ml_entries = decode_manifest_list(&backend.get(&ml_rel)?)?;
    let (mut data_files, mut eq_dels) = (Vec::new(), Vec::new());
    for mle in &ml_entries {
        let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
        let (_, entries) = decode_manifest_file(&backend.get(&mf_rel)?)?;
        for e in entries {
            if e.status == 2 { continue; }
            let eff_seq = e.sequence_number.unwrap_or(mle.sequence_number);
            let eff_snap = e.snapshot_id.unwrap_or(mle.added_snapshot_id);
            let f_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &e.data_file.file_path)?;
            match e.data_file.content {
                0 => {
                    if allowed.as_ref().is_none_or(|a| a.contains(&eff_snap)) {
                        data_files.push((f_rel, eff_seq, e.data_file.record_count.max(0) as u64));
                    }
                }
                2 => {
                    let ids = e.data_file.equality_ids.unwrap_or_default();
                    if !ids.is_empty() { eq_dels.push((f_rel, eff_seq, ids)); }
                }
                _ => {}
            }
        }
    }
    Ok(data_files.into_iter().map(|(rel, dseq, recs)| {
        let dels = eq_dels.iter().filter(|(_, q, _)| *q > dseq)
            .map(|(r, _, ids)| IcebergEqDeleteRef { rel_path: r.clone(), equality_ids: ids.clone() }).collect();
        IcebergDataFileTask { data_rel_path: rel, record_count: recs, equality_deletes: dels }
    }).collect())
}

pub(crate) type LoadedEqDeleteSet = (Vec<usize>, RowConverter, HashSet<Vec<u8>>);

pub(crate) fn load_backend_eq_delete_set(
    backend: &dyn SyncObjectBackend,
    del_ref: &IcebergEqDeleteRef,
    table_schema: &SchemaRef,
) -> Result<LoadedEqDeleteSet, LakehouseError> {
    let (mut idxes, mut dfields, mut sfields) = (Vec::new(), Vec::new(), Vec::new());
    for &fid in &del_ref.equality_ids {
        let (idx, f) = table_schema.fields().iter().enumerate().find(|(_, f)| {
            f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) == Some(fid)
        }).ok_or_else(|| LakehouseError::InvalidInput(format!("eq field_id {fid} missing")))?;
        idxes.push(idx); dfields.push((**f).clone()); sfields.push(SortField::new(f.data_type().clone()));
    }
    let del_target = Arc::new(Schema::new(dfields));
    let conv = RowConverter::new(sfields)?;
    let raw = Bytes::from(backend.get(&del_ref.rel_path)?);
    let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?.build()?;
    let mut keys = HashSet::new();
    for rb in reader {
        let proj = project_parquet_batch_by_field_id(&rb?, &del_target)?;
        let rows = conv.convert_columns(proj.columns())?;
        for r in 0..proj.num_rows() { keys.insert(rows.row(r).as_ref().to_vec()); }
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
    active: Option<(ParquetRecordBatchReader, Vec<LoadedEqDeleteSet>)>,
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
                    match load_backend_eq_delete_set(self.backend.as_ref(), d, &self.target) {
                        Ok(s) => dels.push(s),
                        Err(e) => { self.done = true; return Some(Err(e.into())); }
                    }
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
                        for (cidx, conv, dkeys) in &dels {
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
        if table != &self.table_id { return Err(ConnectorError::InvalidInput("table mismatch".into())); }
        let active = self.metadata.schemas.iter().find(|s| s.schema_id == self.metadata.current_schema_id)
            .ok_or_else(|| ConnectorError::Protocol("missing active Iceberg schema".into()))?;
        Ok(TableSpec::new(self.table_id.clone(), iceberg_schema_to_arrow(active)?, self.pk_columns.clone()))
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
        self.from_snapshot_excl = since.and_then(OpaqueCursor::to_u64).map(|v| v as i64).or(self.from_snapshot_excl);
        self.planned = None;
        Ok(())
    }
}

impl SplitReader for SyncIcebergV2Source {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: IcebergSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Box::new(BackendSplitIter {
            backend: Arc::clone(&self.backend), target: Arc::clone(&spec.schema),
            batch_size: self.batch_size, split_id: split.split_id, seq: 1,
            pending: VecDeque::from(p.files), active: None, done: false,
        }))
    }
}
