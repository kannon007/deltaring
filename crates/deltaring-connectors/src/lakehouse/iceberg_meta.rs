//! Deterministic Apache Iceberg v2 metadata, `PARQUET:field_id` schema evolution,
//! and 3-layer (Parquet -> Manifest File `.avro` -> Manifest List `.avro` -> Metadata JSON) preparation.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{deterministic_hash64, CoreError};
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{
    encode_manifest_file, encode_manifest_list, ManifestDataFile, ManifestEntryRecord,
    ManifestListEntry,
};
pub use crate::lakehouse::iceberg_model::{
    IcebergCommitReceipt, IcebergCommitRequest, IcebergField, IcebergMetadataLogEntry,
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, IcebergSortOrder, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
pub(crate) use crate::lakehouse::iceberg_model::{default_sort_orders, IcebergTableState};
use crate::lakehouse::iceberg_stats::{
    arrow_type_to_iceberg, extract_iceberg_file_stats, normalize_batch_for_iceberg,
    normalize_schema_for_iceberg,
};

pub(crate) struct PreparedIcebergCommit {
    pub next_version: u64,
    pub data_rel_path: String, pub manifest_file_rel_path: String,
    pub manifest_list_rel_path: String, pub metadata_rel_path: String,
    pub parquet_bytes: Vec<u8>, pub manifest_file_avro: Vec<u8>,
    pub manifest_list_avro: Vec<u8>, pub metadata_json: Vec<u8>,
    pub metadata: TableMetadataV2, pub active_manifests: Vec<ManifestListEntry>,
    pub receipt: IcebergCommitReceipt,
}

pub(crate) struct PreparedSchemaOnlyCommit {
    pub next_version: u64,
    pub metadata_rel_path: String,
    pub metadata_json: Vec<u8>,
    pub metadata: TableMetadataV2,
}

fn parse_decimal_type(s: &str) -> Option<(u8, u8)> {
    let (p, sc) = s.strip_prefix("decimal(")?.strip_suffix(')')?.split_once(',')?;
    Some((p.trim().parse().ok()?, sc.trim().parse().ok()?))
}

fn is_compatible_iceberg_type(prev: &str, next: &str) -> bool {
    if prev == next || matches!((prev, next), ("int", "long") | ("float", "double")) {
        return true;
    }
    matches!(
        (parse_decimal_type(prev), parse_decimal_type(next)),
        (Some((p1, s1)), Some((p2, s2))) if s1 == s2 && p2 >= p1 && p2 <= 38
    )
}

pub(crate) fn deterministic_uuid(table_name: &str, location: &str) -> String {
    let hi = deterministic_hash64(format!("deltaring-uuid-hi:{table_name}:{location}").as_bytes());
    let lo = deterministic_hash64(format!("deltaring-uuid-lo:{location}:{table_name}").as_bytes());
    let mut b = [0u8; 16];
    b[..8].copy_from_slice(&hi.to_be_bytes()); b[8..].copy_from_slice(&lo.to_be_bytes());
    b[6] = (b[6] & 0x0F) | 0x40; b[8] = (b[8] & 0x3F) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}

pub(crate) fn hash_commit_artifact(tag: &[u8], table_uuid: &str, seq: i64, snap: i64, payload: &[u8]) -> u64 {
    let mut seed = Vec::with_capacity(tag.len() + table_uuid.len() + 24);
    seed.extend_from_slice(tag); seed.extend_from_slice(table_uuid.as_bytes());
    seed.extend_from_slice(&seq.to_le_bytes()); seed.extend_from_slice(&snap.to_le_bytes());
    seed.extend_from_slice(&deterministic_hash64(payload).to_le_bytes());
    deterministic_hash64(&seed)
}

pub(crate) fn unify_arrow_fields(batches: &[RecordBatch]) -> Result<Vec<(String, DataType, bool)>, LakehouseError> {
    let mut order: Vec<String> = Vec::new();
    let mut specs: HashMap<String, (DataType, bool)> = HashMap::new();
    for b in batches {
        for f in b.schema().fields() {
            if let Some((dt, nullable)) = specs.get_mut(f.name()) {
                if dt != f.data_type() {
                    return Err(LakehouseError::Core(CoreError::SchemaConflict {
                        reason: format!("column '{}' type conflict: {dt:?} vs {:?}", f.name(), f.data_type()),
                    }));
                }
                *nullable |= f.is_nullable();
            } else {
                order.push(f.name().clone());
                specs.insert(f.name().clone(), (f.data_type().clone(), f.is_nullable()));
            }
        }
    }
    Ok(order
        .into_iter()
        .map(|name| {
            let (dt, mut nullable) = specs.remove(&name).expect("present");
            if !nullable && batches.iter().any(|b| b.schema().index_of(&name).is_err()) { nullable = true; }
            (name, dt, nullable)
        })
        .collect())
}

pub(crate) fn align_batch_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, CoreError> {
    let (rows, src) = (batch.num_rows(), batch.schema());
    let cols: Vec<ArrayRef> = target
        .fields()
        .iter()
        .map(|f| src.index_of(f.name()).map_or_else(|_| new_null_array(f.data_type(), rows), |i| Arc::clone(batch.column(i))))
        .collect();
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(Arc::clone(target), cols, &opts)?)
}

pub(crate) fn evolve_fields_from_specs(
    prev: Option<&TableMetadataV2>,
    unified: Vec<(String, DataType, bool)>,
) -> Result<(SchemaRef, Vec<IcebergField>, Vec<i32>, i32), LakehouseError> {
    let mut known: HashMap<String, (i32, String, bool)> = HashMap::new();
    let mut last_col_id = prev.map_or(0, |m| m.last_column_id);
    if let Some(m) = prev {
        for s in &m.schemas {
            for f in &s.fields { last_col_id = last_col_id.max(f.id); }
        }
        // Match column names ONLY against the active schema so DROP + re-ADD allocates a fresh field-id
        // and never resurrects deleted historical values or triggers false conflicts on re-typed columns.
        if let Some(active) = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id) {
            for f in &active.fields {
                known.insert(f.name.clone(), (f.id, f.field_type.clone(), f.required));
            }
        }
    }
    let (mut arrow_fields, mut ice_fields, mut ids) = (
        Vec::with_capacity(unified.len()), Vec::with_capacity(unified.len()), Vec::with_capacity(unified.len()),
    );
    for (name, dt, mut nullable) in unified {
        let field_type = arrow_type_to_iceberg(&dt)?;
        let field_id = if let Some((id, prev_ty, prev_req)) = known.get(&name) {
            if !is_compatible_iceberg_type(prev_ty, &field_type) {
                return Err(LakehouseError::Core(CoreError::SchemaConflict {
                    reason: format!("column '{name}' Iceberg type conflict: '{prev_ty}' vs '{field_type}'"),
                }));
            }
            if !prev_req { nullable = true; }
            *id
        } else {
            if prev.is_some() { nullable = true; }
            last_col_id += 1;
            last_col_id
        };
        let meta = HashMap::from([(PARQUET_FIELD_ID_KEY.to_string(), field_id.to_string())]);
        arrow_fields.push(Arc::new(Field::new(&name, dt, nullable).with_metadata(meta)));
        ice_fields.push(IcebergField { id: field_id, name, required: !nullable, field_type });
        ids.push(field_id);
    }
    Ok((Arc::new(Schema::new(arrow_fields)), ice_fields, ids, last_col_id))
}

pub(crate) fn prepare_iceberg_schema_only(
    table_name: &str,
    location: &str,
    current_version: u64,
    prev: Option<&TableMetadataV2>,
    schema: &Schema,
    committed_at_ms: i64,
) -> Result<Option<PreparedSchemaOnlyCommit>, LakehouseError> {
    if schema.fields().is_empty() {
        return Err(LakehouseError::InvalidInput("cannot create Iceberg table with zero columns".into()));
    }
    let norm = normalize_schema_for_iceberg(schema)?;
    let specs: Vec<_> = norm.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect();
    let (_, ice_fields, _, last_column_id) = evolve_fields_from_specs(prev, specs)?;
    if let Some(m) = prev {
        if m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).is_some_and(|s| s.fields == ice_fields) {
            return Ok(None);
        }
    }
    let next_version = current_version + 1;
    let trimmed_loc = location.trim_end_matches('/');
    let table_uuid = prev.map_or_else(|| deterministic_uuid(table_name, location), |m| m.table_uuid.clone());
    let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
    let current_schema_id = match schemas.last() {
        Some(last) => { let id = last.schema_id + 1; schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: id, fields: ice_fields }); id }
        None => { schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields }); 0 }
    };
    let mut metadata_log = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
    if let Some(pm) = prev {
        metadata_log.push(IcebergMetadataLogEntry {
            timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{current_version}.metadata.json"),
        });
    }
    let metadata = TableMetadataV2 {
        format_version: 2, table_uuid, location: trimmed_loc.to_string(),
        last_sequence_number: prev.map_or(0, |m| m.last_sequence_number), last_updated_ms: committed_at_ms,
        last_column_id, current_schema_id, schemas, default_spec_id: 0,
        partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
        last_partition_id: 999,
        default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
        sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
        properties: prev.map_or_else(BTreeMap::new, |m| m.properties.clone()),
        current_snapshot_id: prev.and_then(|m| m.current_snapshot_id),
        refs: prev.map_or_else(BTreeMap::new, |m| m.refs.clone()),
        snapshots: prev.map_or_else(Vec::new, |m| m.snapshots.clone()),
        snapshot_log: prev.map_or_else(Vec::new, |m| m.snapshot_log.clone()), metadata_log,
    };
    let metadata_json = serde_json::to_vec_pretty(&metadata)?;
    Ok(Some(PreparedSchemaOnlyCommit {
        next_version, metadata_rel_path: format!("metadata/v{next_version}.metadata.json"), metadata_json, metadata,
    }))
}

pub(crate) fn prepare_iceberg_commit(
    table_name: &str,
    location: &str,
    current_version: u64,
    prev: Option<&TableMetadataV2>,
    prior_manifests: &[ManifestListEntry],
    req: &IcebergCommitRequest<'_>,
    float_encoding: ParquetFloatEncoding,
) -> Result<PreparedIcebergCommit, LakehouseError> {
    if req.batches.is_empty() {
        return Err(LakehouseError::InvalidInput("cannot commit empty batch slice".into()));
    }
    let (mut normalized, mut added_records) = (Vec::with_capacity(req.batches.len()), 0u64);
    for b in req.batches {
        if b.num_rows() > 0 {
            added_records = added_records.saturating_add(b.num_rows() as u64);
            normalized.push(normalize_batch_for_iceberg(b)?);
        }
    }
    if added_records == 0 {
        return Err(LakehouseError::InvalidInput("cannot commit zero total rows".into()));
    }

    let (target_schema, iceberg_fields, field_ids, last_column_id) =
        evolve_fields_from_specs(prev, unify_arrow_fields(&normalized)?)?;
    let aligned: Vec<RecordBatch> = normalized.iter().map(|b| align_batch_to_schema(b, &target_schema)).collect::<Result<_, _>>()?;
    let (parquet_bytes, parquet_meta) = export_batches_to_parquet_with_metadata(&aligned, float_encoding, true)?
        .ok_or_else(|| LakehouseError::InvalidInput("parquet export produced empty output".into()))?;
    let added_file_size_bytes = parquet_bytes.len() as u64;
    let content_hash = deterministic_hash64(&parquet_bytes);
    let stats = extract_iceberg_file_stats(&aligned, &field_ids, &parquet_meta)?;

    let next_version = current_version + 1;
    let sequence_number = prev.map_or(1, |m| m.last_sequence_number + 1);
    let table_uuid = prev.map_or_else(|| deterministic_uuid(table_name, location), |m| m.table_uuid.clone());
    let parent_snapshot_id = prev.and_then(|m| m.current_snapshot_id);
    let mut snap_seed = Vec::with_capacity(table_uuid.len() + 24);
    snap_seed.extend_from_slice(table_uuid.as_bytes()); snap_seed.extend_from_slice(&sequence_number.to_le_bytes());
    snap_seed.extend_from_slice(&req.epoch_id.to_le_bytes()); snap_seed.extend_from_slice(&content_hash.to_le_bytes());
    let mut snapshot_id = (deterministic_hash64(&snap_seed) & (i64::MAX as u64)) as i64;
    if snapshot_id == 0 || Some(snapshot_id) == parent_snapshot_id { snapshot_id = snapshot_id.saturating_add(1); }

    let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
    let current_schema_id = match schemas.last() {
        Some(last) if last.fields == iceberg_fields => last.schema_id,
        Some(last) => { let id = last.schema_id + 1; schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: id, fields: iceberg_fields }); id }
        None => { schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: iceberg_fields }); 0 }
    };
    let current_schema_json = serde_json::to_string(schemas.iter().find(|s| s.schema_id == current_schema_id).expect("schema"))?;

    let trimmed_loc = location.trim_end_matches('/');
    let data_rel_path = format!("data/epoch_{:020}_v{next_version}_{content_hash:016x}.parquet", req.epoch_id);
    let manifest_entry = ManifestEntryRecord {
        status: 1, snapshot_id: Some(snapshot_id), sequence_number: None, file_sequence_number: None,
        data_file: ManifestDataFile {
            content: 0, file_path: format!("{trimmed_loc}/{data_rel_path}"), file_format: "PARQUET".into(),
            record_count: added_records as i64, file_size_in_bytes: added_file_size_bytes as i64,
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
    let manifest_file_avro = encode_manifest_file(&[manifest_entry], &current_schema_json, current_schema_id);
    let mf_hash = hash_commit_artifact(b"mf:", &table_uuid, sequence_number, snapshot_id, &manifest_file_avro);
    let manifest_file_rel_path = format!("metadata/{mf_hash:016x}-m0.avro");

    let mut active_manifests = Vec::with_capacity(prior_manifests.len() + 1);
    active_manifests.extend_from_slice(prior_manifests);
    active_manifests.push(ManifestListEntry {
        manifest_path: format!("{trimmed_loc}/{manifest_file_rel_path}"), manifest_length: manifest_file_avro.len() as i64,
        partition_spec_id: 0, content: 0, sequence_number, min_sequence_number: sequence_number,
        added_snapshot_id: snapshot_id, added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
        added_rows_count: added_records as i64, existing_rows_count: 0, deleted_rows_count: 0,
        partitions: Some(Vec::new()), key_metadata: None,
    });
    let manifest_list_avro = encode_manifest_list(&active_manifests, snapshot_id, parent_snapshot_id, sequence_number);
    let ml_hash = hash_commit_artifact(b"ml:", &table_uuid, sequence_number, snapshot_id, &manifest_list_avro);
    let manifest_list_rel_path = format!("metadata/snap-{snapshot_id}-1-{ml_hash:016x}.avro");
    let metadata_rel_path = format!("metadata/v{next_version}.metadata.json");

    let parent_snap = prev.and_then(|m| parent_snapshot_id.and_then(|pid| m.snapshots.iter().find(|s| s.snapshot_id == pid)));
    let parse_sum = |k: &str| parent_snap.and_then(|s| s.summary.get(k)).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let (prev_recs, prev_bytes, prev_files, prev_del_files, prev_eq_dels) = (
        parse_sum("total-records"), parse_sum("total-files-size"), parse_sum("total-data-files"),
        parse_sum("total-delete-files"), parse_sum("total-equality-deletes"),
    );
    let summary = BTreeMap::from([
        ("operation".into(), "append".into()), ("added-data-files".into(), "1".into()),
        ("added-records".into(), added_records.to_string()), ("added-files-size".into(), added_file_size_bytes.to_string()),
        ("total-data-files".into(), prev_files.saturating_add(1).to_string()),
        ("total-delete-files".into(), prev_del_files.to_string()),
        ("total-records".into(), prev_recs.saturating_add(added_records).to_string()),
        ("total-equality-deletes".into(), prev_eq_dels.to_string()),
        ("total-files-size".into(), prev_bytes.saturating_add(added_file_size_bytes).to_string()),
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
            timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{current_version}.metadata.json"),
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
    let receipt = IcebergCommitReceipt {
        metadata_version: next_version, snapshot_id, sequence_number,
        data_file_path: data_rel_path.clone(), manifest_file_path: manifest_file_rel_path.clone(),
        manifest_list_path: manifest_list_rel_path.clone(), metadata_file_path: metadata_rel_path.clone(),
        added_records, added_file_size_bytes,
    };
    Ok(PreparedIcebergCommit {
        next_version, data_rel_path, manifest_file_rel_path, manifest_list_rel_path, metadata_rel_path,
        parquet_bytes, manifest_file_avro, manifest_list_avro, metadata_json, metadata, active_manifests, receipt,
    })
}
