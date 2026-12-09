//! Apache Iceberg v2 Thin Source Plugin (`LocalIcebergV2Source`).
//!
//! Implements [`SourceMetadata`], [`SplitEnumerator`], and [`SplitReader`] with:
//! - Lazy manifest-indexed `SplitCursor` (zero upfront split explosion)
//! - Full snapshot read AND incremental snapshot-chain scan (`parent_snapshot_id` lineage verification)
//! - Schema evolution projection by `PARQUET:field_id` (falling back to column name) onto `Utf8View`/`BinaryView`
//! - Merge-on-Read Equality Delete (`content = 2`) filtering enforcing `delete_seq > data_seq`.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, UInt32Array};
use arrow_select::take::take_record_batch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltaring_connector::{
    ConnectorError, NamespaceFilter, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{decode_manifest_file, decode_manifest_list};
use crate::lakehouse::iceberg_model::{IcebergTableState, TableMetadataV2};
use crate::lakehouse::iceberg_parquet_scan::{
    iceberg_schema_to_arrow, load_eq_delete_set, project_parquet_batch_by_field_id,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergEqDeleteRef {
    pub rel_path: String,
    pub equality_ids: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergDataFileTask {
    pub data_rel_path: String,
    pub record_count: u64,
    pub equality_deletes: Vec<IcebergEqDeleteRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSplitPayload {
    pub files: Vec<IcebergDataFileTask>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum IcebergScanRange {
    LatestOrPinned(Option<i64>),
    Incremental { from_excl: Option<i64>, to_incl: i64 },
}

pub struct LocalIcebergV2Source {
    table_root: PathBuf,
    table_id: TableId,
    pk_columns: Vec<String>,
    metadata: TableMetadataV2,
    scan_range: IcebergScanRange,
    batch_size: usize,
    planned_tasks: Option<Vec<IcebergDataFileTask>>,
}

impl LocalIcebergV2Source {
    pub fn open(table_root: impl Into<PathBuf>, table_id: TableId) -> Result<Self, LakehouseError> {
        let root = table_root.into();
        let meta = read_latest_local_metadata(&root)?;
        Ok(Self {
            table_root: root,
            table_id,
            pk_columns: Vec::new(),
            metadata: meta,
            scan_range: IcebergScanRange::LatestOrPinned(None),
            batch_size: 4096,
            planned_tasks: None,
        })
    }

    pub fn with_pk_columns(mut self, pk_columns: Vec<String>) -> Self {
        self.pk_columns = pk_columns;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn at_snapshot(mut self, snapshot_id: i64) -> Self {
        self.scan_range = IcebergScanRange::LatestOrPinned(Some(snapshot_id));
        self.planned_tasks = None;
        self
    }

    pub fn incremental_between(mut self, from_snapshot_excl: Option<i64>, to_snapshot_incl: i64) -> Self {
        self.scan_range = IcebergScanRange::Incremental {
            from_excl: from_snapshot_excl,
            to_incl: to_snapshot_incl,
        };
        self.planned_tasks = None;
        self
    }

    pub fn metadata(&self) -> &TableMetadataV2 { &self.metadata }

    fn ensure_planned(&mut self) -> Result<&[IcebergDataFileTask], LakehouseError> {
        if self.planned_tasks.is_none() {
            self.planned_tasks = Some(plan_iceberg_tasks(&self.table_root, &self.metadata, self.scan_range)?);
        }
        Ok(self.planned_tasks.as_deref().expect("planned"))
    }
}

fn read_latest_local_metadata(table_root: &Path) -> Result<TableMetadataV2, LakehouseError> {
    let meta_dir = table_root.join("metadata");
    let start_v: u64 = match fs::read_to_string(meta_dir.join("version-hint.text")) {
        Ok(raw) => raw.trim().parse().map_err(|_| LakehouseError::InvalidInput("bad version-hint".into()))?,
        Err(e) if e.kind() == ErrorKind::NotFound => 0,
        Err(e) => return Err(LakehouseError::Io(e)),
    };
    let mut latest_bytes = if start_v > 0 {
        Some(fs::read(meta_dir.join(format!("v{start_v}.metadata.json")))?)
    } else {
        None
    };
    let mut probe_v = start_v.saturating_add(1);
    loop {
        match fs::read(meta_dir.join(format!("v{probe_v}.metadata.json"))) {
            Ok(bytes) => {
                latest_bytes = Some(bytes);
                probe_v = probe_v.saturating_add(1);
            }
            Err(e) if e.kind() == ErrorKind::NotFound => break,
            Err(e) => return Err(LakehouseError::Io(e)),
        }
    }
    let bytes = latest_bytes.ok_or_else(|| {
        LakehouseError::InvalidInput(format!("no Iceberg metadata found under '{}'", table_root.display()))
    })?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn plan_iceberg_tasks(
    table_root: &Path,
    meta: &TableMetadataV2,
    range: IcebergScanRange,
) -> Result<Vec<IcebergDataFileTask>, LakehouseError> {
    let (target_snap_id, allowed_added_snaps): (i64, Option<HashSet<i64>>) = match range {
        IcebergScanRange::LatestOrPinned(pinned) => {
            let Some(sid) = pinned.or(meta.current_snapshot_id) else {
                return Ok(Vec::new());
            };
            (sid, None)
        }
        IcebergScanRange::Incremental { from_excl, to_incl } => {
            if from_excl == Some(to_incl) {
                return Ok(Vec::new());
            }
            let mut chain = HashSet::new();
            let mut cur = Some(to_incl);
            let mut found_from = from_excl.is_none();
            while let Some(sid) = cur {
                if Some(sid) == from_excl {
                    found_from = true;
                    break;
                }
                let snap = meta.snapshots.iter().find(|s| s.snapshot_id == sid).ok_or_else(|| {
                    LakehouseError::InvalidInput(format!("snapshot {sid} missing from Iceberg metadata"))
                })?;
                chain.insert(sid);
                cur = snap.parent_snapshot_id;
            }
            if !found_from {
                return Err(LakehouseError::InvalidInput(format!(
                    "incremental start snapshot {from_excl:?} is not an ancestor of {to_incl}"
                )));
            }
            (to_incl, Some(chain))
        }
    };

    let snap = meta.snapshots.iter().find(|s| s.snapshot_id == target_snap_id).ok_or_else(|| {
        LakehouseError::InvalidInput(format!("target snapshot {target_snap_id} not found"))
    })?;
    let ml_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &snap.manifest_list)?;
    let ml_entries = decode_manifest_list(&fs::read(table_root.join(ml_rel))?)?;

    let mut data_files: Vec<(String, i64, u64)> = Vec::new();
    let mut eq_deletes: Vec<(String, i64, Vec<i32>)> = Vec::new();

    for mle in &ml_entries {
        let mf_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &mle.manifest_path)?;
        let (_, entries) = decode_manifest_file(&fs::read(table_root.join(mf_rel))?)?;
        for e in entries {
            if e.status == 2 {
                continue; // 2 = DELETED
            }
            let eff_seq = e.sequence_number.unwrap_or(mle.sequence_number);
            let eff_snap = e.snapshot_id.unwrap_or(mle.added_snapshot_id);
            let f_rel = IcebergTableState::manifest_rel_path_from_uri(&meta.location, &e.data_file.file_path)?;
            match e.data_file.content {
                0 => {
                    if let Some(ref allowed) = allowed_added_snaps {
                        if !allowed.contains(&eff_snap) {
                            continue;
                        }
                    }
                    data_files.push((f_rel, eff_seq, e.data_file.record_count.max(0) as u64));
                }
                2 => {
                    if let Some(ref allowed) = allowed_added_snaps {
                        if allowed.contains(&eff_snap) {
                            return Err(LakehouseError::InvalidInput(format!(
                                "incremental append scan encountered equality-delete manifest in snapshot {eff_snap}"
                            )));
                        }
                    }
                    let ids = e.data_file.equality_ids.unwrap_or_default();
                    if !ids.is_empty() {
                        eq_deletes.push((f_rel, eff_seq, ids));
                    }
                }
                1 => {
                    return Err(LakehouseError::InvalidInput(
                        "Iceberg v2 position-delete files (content=1) are not supported by LocalIcebergV2Source".into(),
                    ));
                }
                _ => {}
            }
        }
    }

    Ok(data_files
        .into_iter()
        .map(|(data_rel_path, data_seq, record_count)| {
            let applicable: Vec<IcebergEqDeleteRef> = eq_deletes
                .iter()
                .filter(|(_, del_seq, _)| *del_seq > data_seq)
                .map(|(rel, _, ids)| IcebergEqDeleteRef {
                    rel_path: rel.clone(),
                    equality_ids: ids.clone(),
                })
                .collect();
            IcebergDataFileTask { data_rel_path, record_count, equality_deletes: applicable }
        })
        .collect())
}

impl SourceMetadata for LocalIcebergV2Source {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: false,
            supports_exported_snapshot: true,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, _filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.table_id.clone()])
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!(
                "LocalIcebergV2Source bound to '{}' queried for '{table}'",
                self.table_id
            )));
        }
        let target_snap_id = match self.scan_range {
            IcebergScanRange::LatestOrPinned(pinned) => pinned.or(self.metadata.current_snapshot_id),
            IcebergScanRange::Incremental { to_incl, .. } => Some(to_incl),
        };
        let target_schema_id = match target_snap_id {
            Some(sid) => {
                let snap = self
                    .metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id == sid)
                    .ok_or_else(|| ConnectorError::InvalidInput(format!("snapshot {sid} not found")))?;
                snap.schema_id
            }
            None => self.metadata.current_schema_id,
        };
        let active = self
            .metadata
            .schemas
            .iter()
            .find(|s| s.schema_id == target_schema_id)
            .ok_or_else(|| ConnectorError::Protocol("missing active Iceberg schema".into()))?;
        let arrow_schema = iceberg_schema_to_arrow(active)?;
        let mut spec = TableSpec::new(self.table_id.clone(), arrow_schema, self.pk_columns.clone());
        if let Some(sid) = target_snap_id {
            spec.properties.insert("iceberg.snapshot_id".into(), sid.to_string());
        }
        Ok(spec)
    }
}

impl SplitEnumerator for LocalIcebergV2Source {
    fn next_split(
        &mut self,
        _spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let start_idx: usize = match cursor {
            None => 0,
            Some(c) if c.0.len() == 8 => u64::from_le_bytes(c.0.as_slice().try_into().expect("8B")) as usize,
            Some(_) => return Err(ConnectorError::Protocol("corrupt Iceberg SplitCursor".into())),
        };
        let tasks = self.ensure_planned()?;
        if start_idx >= tasks.len() {
            return Ok(None);
        }
        let budget = target_rows.max(1) as u64;
        let mut end_idx = start_idx;
        let mut acc_rows = 0u64;
        while end_idx < tasks.len() {
            let next_r = tasks[end_idx].record_count;
            if end_idx > start_idx && acc_rows.saturating_add(next_r) > budget {
                break;
            }
            acc_rows = acc_rows.saturating_add(next_r);
            end_idx += 1;
        }
        let payload = serde_json::to_vec(&IcebergSplitPayload {
            files: tasks[start_idx..end_idx].to_vec(),
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((
            SplitDesc { split_id: start_idx as u64, payload },
            SplitCursor((end_idx as u64).to_le_bytes().to_vec()),
        )))
    }
}

impl SplitReader for LocalIcebergV2Source {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let task_list: IcebergSplitPayload =
            serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mut out_batches: Vec<Result<DeltaBatch, ConnectorError>> = Vec::new();
        let mut seq = 1u32;

        for task in &task_list.files {
            let mut del_filters = Vec::with_capacity(task.equality_deletes.len());
            for d in &task.equality_deletes {
                del_filters.push(load_eq_delete_set(&self.table_root, d, &spec.schema)?);
            }
            let file = File::open(self.table_root.join(&task.data_rel_path))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(LakehouseError::from)?
                .with_batch_size(self.batch_size)
                .build()
                .map_err(LakehouseError::from)?;

            for rb_res in reader {
                let mut batch = project_parquet_batch_by_field_id(&rb_res.map_err(LakehouseError::from)?, &spec.schema)?;
                for (col_indices, conv, del_keys) in &del_filters {
                    if batch.num_rows() == 0 || del_keys.is_empty() {
                        continue;
                    }
                    let key_cols: Vec<ArrayRef> =
                        col_indices.iter().map(|&i| Arc::clone(batch.column(i))).collect();
                    let rows = conv.convert_columns(&key_cols)?;
                    let mut keep = Vec::with_capacity(batch.num_rows());
                    for r in 0..batch.num_rows() {
                        if !del_keys.contains(rows.row(r).as_ref()) {
                            keep.push(r as u32);
                        }
                    }
                    if keep.len() < batch.num_rows() {
                        batch = take_record_batch(&batch, &UInt32Array::from(keep))?;
                    }
                }
                if batch.num_rows() > 0 {
                    let env = FrameEnvelope::new_data(
                        1, 1, 0, split.split_id.saturating_add(1), 0, seq, batch.num_rows() as u32,
                    );
                    seq += 1;
                    out_batches.push(DeltaBatch::try_new(env, batch, None, None).map_err(ConnectorError::from));
                }
            }
        }
        Ok(Box::new(out_batches.into_iter()))
    }
}
