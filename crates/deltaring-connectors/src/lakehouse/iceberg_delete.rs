//! Apache Iceberg v2 Equality Delete (`content = 2`) & Merge-on-Read Upsert Preparation.
//!
//! Conforms to the Iceberg v2 Delete Spec:
//! - Equality Delete Parquet files carry `PARQUET:field_id` matching the active `IcebergSchema`,
//!   `ManifestDataFile.content = 2`, `equality_ids = Some(...)`, and Delete Manifest OCF header
//!   `"content" = "deletes"` (`ManifestListEntry.content = 1`).
//! - Within an Upsert snapshot at `sequence_number = S`, pre-existing keys from snapshots `< S`
//!   are emitted into the Equality Delete file at `seq = S` while new row images are written to
//!   the Data file at `seq = S`. Per Iceberg v2 (`delete_seq > data_seq`), the Equality Delete at
//!   `S` masks rows from `< S` without self-deleting the newly written rows at `S`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_core::deterministic_hash64;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{
    encode_delete_manifest_file, encode_manifest_file, encode_manifest_list, ManifestDataFile,
    ManifestEntryRecord, ManifestListEntry,
};
use crate::lakehouse::iceberg_meta::{
    align_batch_to_schema, deterministic_uuid, evolve_fields_from_specs, hash_commit_artifact,
    unify_arrow_fields, IcebergMetadataLogEntry, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef, TableMetadataV2,
};
use crate::lakehouse::iceberg_model::default_sort_orders;
pub use crate::lakehouse::iceberg_parquet_scan::{iceberg_schema_to_arrow, iceberg_type_to_arrow};
use crate::lakehouse::iceberg_parquet_scan::sanitize_upserts_against_deletes;
use crate::lakehouse::iceberg_stats::{
    extract_iceberg_file_stats, normalize_batch_for_iceberg, IcebergFileStats,
};

type EncodedEqPart = Result<Option<(String, Vec<u8>, IcebergFileStats, u64)>, LakehouseError>;

pub struct IcebergEqualityCommitRequest<'a> {
    pub epoch_id: u64,
    pub committed_at_ms: i64,
    pub upsert_batches: &'a [RecordBatch],
    pub delete_key_batches: &'a [RecordBatch],
    pub equality_columns: &'a [String],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergEqualityCommitReceipt {
    pub metadata_version: u64,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub added_data_records: u64,
    pub added_equality_deletes: u64,
    pub skipped_duplicate: bool,
}

pub(crate) struct PreparedEqualityCommit {
    pub next_version: u64,
    pub data_file: Option<(String, Vec<u8>)>,
    pub delete_file: Option<(String, Vec<u8>)>,
    pub data_manifest: Option<(String, Vec<u8>)>,
    pub delete_manifest: Option<(String, Vec<u8>)>,
    pub manifest_list_rel_path: String,
    pub manifest_list_avro: Vec<u8>,
    pub metadata_rel_path: String,
    pub metadata_json: Vec<u8>,
    pub metadata: TableMetadataV2,
    pub active_manifests: Vec<ManifestListEntry>,
    pub receipt: IcebergEqualityCommitReceipt,
}

fn project_and_dedup_eq_keys(
    sources: &[&RecordBatch],
    eq_schema: &SchemaRef,
) -> Result<Option<RecordBatch>, LakehouseError> {
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut projected = Vec::with_capacity(sources.len());
    for b in sources {
        if b.num_rows() == 0 {
            continue;
        }
        let norm = normalize_batch_for_iceberg(b)?;
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(eq_schema.fields().len());
        for ef in eq_schema.fields() {
            let idx = norm.schema().index_of(ef.name()).map_err(|_| {
                LakehouseError::InvalidInput(format!("equality key '{}' missing from batch", ef.name()))
            })?;
            let c = norm.column(idx);
            if c.data_type() == ef.data_type() {
                cols.push(Arc::clone(c));
            } else {
                cols.push(
                    cast_with_options(c, ef.data_type(), &cast_opts)
                        .map_err(|e| LakehouseError::InvalidInput(format!("cast eq key '{}': {e}", ef.name())))?,
                );
            }
        }
        projected.push(
            RecordBatch::try_new(Arc::clone(eq_schema), cols)
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?,
        );
    }
    if projected.is_empty() {
        return Ok(None);
    }
    let combined = concat_batches(eq_schema, &projected)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
    let sort_fields: Vec<SortField> =
        eq_schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let rows = RowConverter::new(sort_fields)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?
        .convert_columns(combined.columns())
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
    let mut seen = HashSet::with_capacity(combined.num_rows());
    let mut keep = Vec::with_capacity(combined.num_rows());
    for r in 0..combined.num_rows() {
        if seen.insert(rows.row(r).as_ref().to_vec()) {
            keep.push(r as u32);
        }
    }
    take_record_batch(&combined, &UInt32Array::from(keep))
        .map(Some)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))
}

pub(crate) fn prepare_iceberg_equality_commit(
    table_name: &str,
    location: &str,
    current_version: u64,
    prev: Option<&TableMetadataV2>,
    prior_manifests: &[ManifestListEntry],
    req: &IcebergEqualityCommitRequest<'_>,
    float_encoding: ParquetFloatEncoding,
) -> Result<Option<PreparedEqualityCommit>, LakehouseError> {
    if req.equality_columns.is_empty() {
        return Err(LakehouseError::InvalidInput("equality_columns must not be empty".into()));
    }
    let mut norm_upserts = Vec::with_capacity(req.upsert_batches.len());
    for b in req.upsert_batches {
        if b.num_rows() > 0 {
            norm_upserts.push(normalize_batch_for_iceberg(b)?);
        }
    }

    let (target_schema, iceberg_fields, field_ids, last_column_id) = if !norm_upserts.is_empty() {
        evolve_fields_from_specs(prev, unify_arrow_fields(&norm_upserts)?)?
    } else {
        let pm = prev.ok_or_else(|| {
            LakehouseError::InvalidInput("cannot apply equality delete to uninitialized Iceberg table".into())
        })?;
        let active = pm
            .schemas
            .iter()
            .find(|s| s.schema_id == pm.current_schema_id)
            .ok_or_else(|| LakehouseError::InvalidInput("missing active Iceberg schema".into()))?;
        let arrow_s = iceberg_schema_to_arrow(active)?;
        let ids: Vec<i32> = active.fields.iter().map(|f| f.id).collect();
        (arrow_s, active.fields.clone(), ids, pm.last_column_id)
    };

    let mut eq_fields = Vec::with_capacity(req.equality_columns.len());
    let mut eq_ids = Vec::with_capacity(req.equality_columns.len());
    for col in req.equality_columns {
        let idx = target_schema.index_of(col).map_err(|_| {
            LakehouseError::InvalidInput(format!("equality column '{col}' missing from Iceberg schema"))
        })?;
        eq_fields.push(target_schema.field(idx).clone());
        eq_ids.push(field_ids[idx]);
    }
    let eq_schema = Arc::new(Schema::new(eq_fields));

    let has_prior_data = prior_manifests.iter().any(|m| m.content == 0);
    let del_refs: Vec<&RecordBatch> = req.delete_key_batches.iter().collect();
    let explicit_del_batch = project_and_dedup_eq_keys(&del_refs, &eq_schema)?;

    let aligned_upserts: Vec<RecordBatch> = if norm_upserts.is_empty() {
        Vec::new()
    } else {
        let raw_aligned: Vec<RecordBatch> =
            norm_upserts.iter().map(|b| align_batch_to_schema(b, &target_schema)).collect::<Result<_, _>>()?;
        sanitize_upserts_against_deletes(&raw_aligned, explicit_del_batch.as_ref(), &eq_schema)?
    };
    let added_data_records: u64 = aligned_upserts.iter().map(|b| b.num_rows() as u64).sum();

    let mut key_sources: Vec<&RecordBatch> = Vec::new();
    if let Some(ref ed) = explicit_del_batch {
        key_sources.push(ed);
    }
    if has_prior_data {
        key_sources.extend(aligned_upserts.iter());
    }
    let dedup_eq_batch = project_and_dedup_eq_keys(&key_sources, &eq_schema)?;
    let added_eq_deletes = dedup_eq_batch.as_ref().map_or(0u64, |b| b.num_rows() as u64);
    if added_data_records == 0 && added_eq_deletes == 0 {
        return Ok(None);
    }

    let next_version = current_version + 1;
    let sequence_number = prev.map_or(1, |m| m.last_sequence_number + 1);
    let table_uuid = prev.map_or_else(|| deterministic_uuid(table_name, location), |m| m.table_uuid.clone());
    let parent_snapshot_id = prev.and_then(|m| m.current_snapshot_id);
    let trimmed_loc = location.trim_end_matches('/');

    let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
    let current_schema_id = match schemas.last() {
        Some(last) if last.fields == iceberg_fields => last.schema_id,
        Some(last) => {
            let id = last.schema_id + 1;
            schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: id, fields: iceberg_fields });
            id
        }
        None => {
            schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: iceberg_fields });
            0
        }
    };
    let current_schema_json =
        serde_json::to_string(schemas.iter().find(|s| s.schema_id == current_schema_id).expect("schema"))?;

    let encode_data = || -> EncodedEqPart {
        if aligned_upserts.is_empty() { return Ok(None); }
        let (p_bytes, p_meta) = export_batches_to_parquet_with_metadata(&aligned_upserts, float_encoding, true)?
            .ok_or_else(|| LakehouseError::InvalidInput("empty data parquet".into()))?;
        let ch = deterministic_hash64(&p_bytes);
        let stats = extract_iceberg_file_stats(&aligned_upserts, &field_ids, &p_meta)?;
        let rel = format!("data/epoch_{:020}_v{next_version}_{ch:016x}.parquet", req.epoch_id);
        Ok(Some((rel, p_bytes, stats, ch)))
    };
    let has_del = dedup_eq_batch.is_some();
    let encode_del = || -> EncodedEqPart {
        let Some(eq_rb) = dedup_eq_batch else { return Ok(None); };
        let eq_slice = [eq_rb];
        let (p_bytes, p_meta) = export_batches_to_parquet_with_metadata(&eq_slice, float_encoding, true)?
            .ok_or_else(|| LakehouseError::InvalidInput("empty equality-delete parquet".into()))?;
        let ch = deterministic_hash64(&p_bytes);
        let stats = extract_iceberg_file_stats(&eq_slice, &eq_ids, &p_meta)?;
        let rel = format!("data/eq_del_epoch_{:020}_v{next_version}_{ch:016x}.parquet", req.epoch_id);
        Ok(Some((rel, p_bytes, stats, ch)))
    };
    let (data_res, del_res) = if !aligned_upserts.is_empty() && has_del {
        std::thread::scope(|s| {
            let h_data = s.spawn(encode_data);
            let del_r = encode_del();
            let data_r = h_data.join().unwrap_or_else(|_| Err(LakehouseError::Transport("encode data panicked".into())));
            (data_r, del_r)
        })
    } else {
        (encode_data(), encode_del())
    };
    let mut hash_mix = req.epoch_id;
    let data_out = data_res?.map(|(rel, bytes, stats, ch)| { hash_mix ^= ch; (rel, bytes, stats) });
    let del_out = del_res?.map(|(rel, bytes, stats, ch)| { hash_mix ^= ch.rotate_left(17); (rel, bytes, stats) });

    let mut snap_seed = Vec::with_capacity(table_uuid.len() + 24);
    snap_seed.extend_from_slice(table_uuid.as_bytes());
    snap_seed.extend_from_slice(&sequence_number.to_le_bytes());
    snap_seed.extend_from_slice(&hash_mix.to_le_bytes());
    let mut snapshot_id = (deterministic_hash64(&snap_seed) & (i64::MAX as u64)) as i64;
    if snapshot_id == 0 || Some(snapshot_id) == parent_snapshot_id {
        snapshot_id = snapshot_id.saturating_add(1);
    }

    let mut active_manifests = prior_manifests.to_vec();
    let (mut data_file, mut data_manifest, mut added_data_bytes) = (None, None, 0u64);
    if let Some((rel, p_bytes, stats)) = data_out {
        added_data_bytes = p_bytes.len() as u64;
        let entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(snapshot_id), sequence_number: None, file_sequence_number: None,
            data_file: ManifestDataFile {
                content: 0, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
                record_count: added_data_records as i64, file_size_in_bytes: added_data_bytes as i64,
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
        let mf_avro = encode_manifest_file(&[entry], &current_schema_json, current_schema_id);
        let mf_hash = hash_commit_artifact(b"mf-d:", &table_uuid, sequence_number, snapshot_id, &mf_avro);
        let mf_rel = format!("metadata/{mf_hash:016x}-m0.avro");
        active_manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
            partition_spec_id: 0, content: 0, sequence_number, min_sequence_number: sequence_number,
            added_snapshot_id: snapshot_id, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: added_data_records as i64, existing_rows_count: 0, deleted_rows_count: 0,
            partitions: Some(Vec::new()), key_metadata: None,
        });
        data_file = Some((rel, p_bytes));
        data_manifest = Some((mf_rel, mf_avro));
    }

    let (mut delete_file, mut delete_manifest, mut added_del_bytes) = (None, None, 0u64);
    if let Some((rel, p_bytes, stats)) = del_out {
        added_del_bytes = p_bytes.len() as u64;
        let entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(snapshot_id), sequence_number: None, file_sequence_number: None,
            data_file: ManifestDataFile {
                content: 2, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
                record_count: added_eq_deletes as i64, file_size_in_bytes: added_del_bytes as i64,
                column_sizes: (!stats.column_sizes.is_empty()).then_some(stats.column_sizes),
                value_counts: (!stats.value_counts.is_empty()).then_some(stats.value_counts),
                null_value_counts: (!stats.null_value_counts.is_empty()).then_some(stats.null_value_counts),
                nan_value_counts: (!stats.nan_value_counts.is_empty()).then_some(stats.nan_value_counts),
                lower_bounds: (!stats.lower_bounds.is_empty()).then_some(stats.lower_bounds),
                upper_bounds: (!stats.upper_bounds.is_empty()).then_some(stats.upper_bounds),
                key_metadata: None, split_offsets: (!stats.split_offsets.is_empty()).then_some(stats.split_offsets),
                equality_ids: Some(eq_ids), sort_order_id: None,
            },
        };
        let mf_avro = encode_delete_manifest_file(&[entry], &current_schema_json, current_schema_id);
        let mf_hash = hash_commit_artifact(b"mf-eq:", &table_uuid, sequence_number, snapshot_id, &mf_avro);
        let mf_rel = format!("metadata/{mf_hash:016x}-dm0.avro");
        active_manifests.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
            partition_spec_id: 0, content: 1, sequence_number, min_sequence_number: sequence_number,
            added_snapshot_id: snapshot_id, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: added_eq_deletes as i64, existing_rows_count: 0, deleted_rows_count: 0,
            partitions: Some(Vec::new()), key_metadata: None,
        });
        delete_file = Some((rel, p_bytes));
        delete_manifest = Some((mf_rel, mf_avro));
    }

    let manifest_list_avro = encode_manifest_list(&active_manifests, snapshot_id, parent_snapshot_id, sequence_number);
    let ml_hash = hash_commit_artifact(b"ml:", &table_uuid, sequence_number, snapshot_id, &manifest_list_avro);
    let manifest_list_rel_path = format!("metadata/snap-{snapshot_id}-1-{ml_hash:016x}.avro");
    let metadata_rel_path = format!("metadata/v{next_version}.metadata.json");

    let op = match (added_data_records > 0, added_eq_deletes > 0) {
        (true, true) => "overwrite",
        (false, true) => "delete",
        _ => "append",
    };
    let parent_snap = prev.and_then(|m| parent_snapshot_id.and_then(|pid| m.snapshots.iter().find(|s| s.snapshot_id == pid)));
    let parse_sum = |k: &str| parent_snap.and_then(|s| s.summary.get(k)).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let add_df = u64::from(data_file.is_some());
    let add_del_f = u64::from(delete_file.is_some());
    let summary = BTreeMap::from([
        ("operation".into(), op.into()),
        ("added-data-files".into(), add_df.to_string()),
        ("added-records".into(), added_data_records.to_string()),
        ("added-delete-files".into(), add_del_f.to_string()),
        ("added-equality-delete-files".into(), add_del_f.to_string()),
        ("added-equality-deletes".into(), added_eq_deletes.to_string()),
        ("added-files-size".into(), (added_data_bytes + added_del_bytes).to_string()),
        ("total-data-files".into(), parse_sum("total-data-files").saturating_add(add_df).to_string()),
        ("total-delete-files".into(), parse_sum("total-delete-files").saturating_add(add_del_f).to_string()),
        ("total-records".into(), parse_sum("total-records").saturating_add(added_data_records).to_string()),
        ("total-equality-deletes".into(), parse_sum("total-equality-deletes").saturating_add(added_eq_deletes).to_string()),
        ("total-files-size".into(), parse_sum("total-files-size").saturating_add(added_data_bytes + added_del_bytes).to_string()),
        ("deltaring.epoch_id".into(), req.epoch_id.to_string()),
    ]);

    let mut snapshots = prev.map_or_else(Vec::new, |m| m.snapshots.clone());
    snapshots.push(IcebergSnapshot {
        snapshot_id, parent_snapshot_id, sequence_number, timestamp_ms: req.committed_at_ms,
        manifest_list: format!("{trimmed_loc}/{manifest_list_rel_path}"), summary, schema_id: current_schema_id,
    });
    let mut snapshot_log = prev.map_or_else(Vec::new, |m| m.snapshot_log.clone());
    snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: req.committed_at_ms, snapshot_id });
    let mut metadata_log = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
    if let Some(pm) = prev {
        metadata_log.push(IcebergMetadataLogEntry {
            timestamp_ms: pm.last_updated_ms,
            metadata_file: format!("{trimmed_loc}/metadata/v{current_version}.metadata.json"),
        });
    }
    let mut refs = prev.map_or_else(BTreeMap::new, |m| m.refs.clone());
    refs.insert("main".into(), IcebergSnapshotRef { snapshot_id, ref_type: "branch".into() });

    let metadata = TableMetadataV2 {
        format_version: 2, table_uuid, location: trimmed_loc.to_string(),
        last_sequence_number: sequence_number, last_updated_ms: req.committed_at_ms,
        last_column_id, current_schema_id, schemas, default_spec_id: 0,
        partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
        last_partition_id: 999,
        default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
        sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
        properties: prev.map_or_else(BTreeMap::new, |m| m.properties.clone()),
        current_snapshot_id: Some(snapshot_id), refs, snapshots, snapshot_log, metadata_log,
    };
    let metadata_json = serde_json::to_vec_pretty(&metadata)?;
    let receipt = IcebergEqualityCommitReceipt {
        metadata_version: next_version, snapshot_id, sequence_number,
        added_data_records, added_equality_deletes: added_eq_deletes, skipped_duplicate: false,
    };
    Ok(Some(PreparedEqualityCommit {
        next_version, data_file, delete_file, data_manifest, delete_manifest,
        manifest_list_rel_path, manifest_list_avro, metadata_rel_path, metadata_json,
        metadata, active_manifests, receipt,
    }))
}
