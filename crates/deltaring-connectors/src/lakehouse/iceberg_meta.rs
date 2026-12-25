//! Deterministic Apache Iceberg v2 metadata, `PARQUET:field_id` schema evolution,
//! and 3-layer (Parquet -> Manifest File `.avro` -> Manifest List `.avro` -> Metadata JSON) preparation.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{with_logical_type, ColumnEvolution};
use deltaring_core::{deterministic_hash64, CoreError};

use crate::error::LakehouseError;
pub use crate::lakehouse::iceberg_model::{
    IcebergCommitReceipt, IcebergCommitRequest, IcebergField, IcebergMetadataLogEntry,
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, IcebergSortOrder, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
pub(crate) use crate::lakehouse::iceberg_model::default_sort_orders;
use crate::lakehouse::iceberg_parquet_scan::iceberg_type_to_arrow;
use crate::lakehouse::iceberg_stats::{
    arrow_type_to_iceberg, normalize_schema_for_iceberg, normalized_iceberg_datatype,
};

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
    if Arc::ptr_eq(&src, target) || src.as_ref() == target.as_ref() {
        return Ok(batch.clone());
    }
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

/// Evolves Iceberg table fields for data-writing commits while preserving all existing active
/// schema fields in their original order (widening absent `required` fields to optional) and
/// appending genuinely new batch columns at the end. Explicit column drops remain handled via
/// schema-only DDL (`prepare_iceberg_schema_only` / `ensure_rest_schema`).
pub(crate) fn evolve_data_fields_from_specs(
    prev: Option<&TableMetadataV2>,
    batch_specs: Vec<(String, DataType, bool)>,
) -> Result<(SchemaRef, Vec<IcebergField>, Vec<i32>, i32), LakehouseError> {
    let Some(m) = prev else {
        return evolve_fields_from_specs(None, batch_specs);
    };
    let Some(active) = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id) else {
        return evolve_fields_from_specs(Some(m), batch_specs);
    };
    let mut last_col_id = m.last_column_id;
    for s in &m.schemas {
        for f in &s.fields {
            last_col_id = last_col_id.max(f.id);
        }
    }
    let mut batch_order = Vec::with_capacity(batch_specs.len());
    let mut batch_map: HashMap<String, (DataType, bool)> = HashMap::with_capacity(batch_specs.len());
    for (name, dt, nullable) in batch_specs {
        if let std::collections::hash_map::Entry::Vacant(e) = batch_map.entry(name.clone()) {
            batch_order.push(name);
            e.insert((dt, nullable));
        }
    }
    let cap = active.fields.len() + batch_map.len();
    let (mut arrow_fields, mut ice_fields, mut ids) =
        (Vec::with_capacity(cap), Vec::with_capacity(cap), Vec::with_capacity(cap));
    for af in &active.fields {
        if let Some((dt, mut nullable)) = batch_map.remove(&af.name) {
            let field_type = arrow_type_to_iceberg(&dt)?;
            if !is_compatible_iceberg_type(&af.field_type, &field_type) {
                return Err(LakehouseError::Core(CoreError::SchemaConflict {
                    reason: format!(
                        "column '{}' Iceberg type conflict: '{}' vs '{field_type}'",
                        af.name, af.field_type
                    ),
                }));
            }
            if !af.required {
                nullable = true;
            }
            let meta = HashMap::from([(PARQUET_FIELD_ID_KEY.to_string(), af.id.to_string())]);
            arrow_fields.push(Arc::new(Field::new(&af.name, dt, nullable).with_metadata(meta)));
            ice_fields.push(IcebergField { id: af.id, name: af.name.clone(), required: !nullable, field_type });
            ids.push(af.id);
        } else {
            let (dt, lt) = iceberg_type_to_arrow(&af.field_type)?;
            let mut f = Field::new(&af.name, dt, true);
            if let Some(l) = lt {
                f = with_logical_type(f, l);
            }
            let mut meta = f.metadata().clone();
            meta.insert(PARQUET_FIELD_ID_KEY.to_string(), af.id.to_string());
            f.set_metadata(meta);
            arrow_fields.push(Arc::new(f));
            ice_fields.push(IcebergField {
                id: af.id,
                name: af.name.clone(),
                required: false,
                field_type: af.field_type.clone(),
            });
            ids.push(af.id);
        }
    }
    for name in batch_order {
        if let Some((dt, _)) = batch_map.remove(&name) {
            let field_type = arrow_type_to_iceberg(&dt)?;
            last_col_id += 1;
            let field_id = last_col_id;
            let meta = HashMap::from([(PARQUET_FIELD_ID_KEY.to_string(), field_id.to_string())]);
            arrow_fields.push(Arc::new(Field::new(&name, dt, true).with_metadata(meta)));
            ice_fields.push(IcebergField { id: field_id, name, required: false, field_type });
            ids.push(field_id);
        }
    }
    Ok((Arc::new(Schema::new(arrow_fields)), ice_fields, ids, last_col_id))
}

fn schema_conflict(reason: String) -> LakehouseError {
    LakehouseError::Core(CoreError::SchemaConflict { reason })
}

/// Applies validated [`ColumnEvolution`] DDL actions onto Iceberg v2 fields while preserving
/// `PARQUET:field_id` identity across renames/widenings/nullability relaxations and always
/// allocating fresh monotonic `last_column_id` values for `AddColumn` (never trusting incoming
/// `PARQUET:field_id` metadata).
pub fn apply_iceberg_evolutions(
    prev: Option<&TableMetadataV2>,
    actions: &[ColumnEvolution],
) -> Result<(Vec<IcebergField>, i32), LakehouseError> {
    let mut last_col_id = prev.map_or(0, |m| m.last_column_id);
    let mut fields: Vec<IcebergField> = if let Some(m) = prev {
        for s in &m.schemas {
            for f in &s.fields { last_col_id = last_col_id.max(f.id); }
        }
        m.schemas.iter().find(|s| s.schema_id == m.current_schema_id)
            .map(|s| s.fields.clone()).unwrap_or_default()
    } else {
        Vec::new()
    };
    for act in actions {
        match act {
            ColumnEvolution::DropColumn { name } => fields.retain(|f| f.name != *name),
            ColumnEvolution::RenameColumn { from, to } => {
                if from == to { continue; }
                if fields.iter().any(|f| f.name == *to) {
                    return Err(schema_conflict(format!("cannot rename column '{from}' onto existing column '{to}'")));
                }
                let slot = fields.iter_mut().find(|f| f.name == *from)
                    .ok_or_else(|| schema_conflict(format!("cannot rename missing column '{from}' to '{to}'")))?;
                slot.name = to.clone();
            }
            ColumnEvolution::AddColumn { field } => {
                if fields.iter().any(|f| f.name == *field.name()) {
                    return Err(schema_conflict(format!("cannot add duplicate column '{}'", field.name())));
                }
                let field_type = arrow_type_to_iceberg(&normalized_iceberg_datatype(field.data_type())?)?;
                last_col_id += 1;
                fields.push(IcebergField { id: last_col_id, name: field.name().clone(), required: false, field_type });
            }
            ColumnEvolution::WidenType { name, to, .. } => {
                let next_ty = arrow_type_to_iceberg(&normalized_iceberg_datatype(to)?)?;
                let slot = fields.iter_mut().find(|f| f.name == *name)
                    .ok_or_else(|| schema_conflict(format!("cannot widen missing column '{name}'")))?;
                if !is_compatible_iceberg_type(&slot.field_type, &next_ty) {
                    return Err(schema_conflict(format!(
                        "column '{name}' Iceberg type conflict: '{}' vs '{next_ty}'", slot.field_type
                    )));
                }
                slot.field_type = next_ty;
            }
            ColumnEvolution::RelaxNullable { name } => {
                let slot = fields.iter_mut().find(|f| f.name == *name)
                    .ok_or_else(|| schema_conflict(format!("cannot relax nullability on missing column '{name}'")))?;
                slot.required = false;
            }
            ColumnEvolution::WidenLength { .. } => {}
        }
    }
    if fields.is_empty() {
        return Err(LakehouseError::InvalidInput("cannot create Iceberg table with zero columns".into()));
    }
    Ok((fields, last_col_id))
}

fn build_schema_only_commit(
    table_name: &str, location: &str, current_version: u64, prev: Option<&TableMetadataV2>,
    ice_fields: Vec<IcebergField>, last_column_id: i32, committed_at_ms: i64,
) -> Result<Option<PreparedSchemaOnlyCommit>, LakehouseError> {
    if ice_fields.is_empty() {
        return Err(LakehouseError::InvalidInput("cannot create Iceberg table with zero columns".into()));
    }
    if let Some(m) = prev {
        if m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).is_some_and(|s| s.fields == ice_fields) {
            return Ok(None);
        }
    }
    let next_version = current_version + 1;
    let trimmed_loc = location.trim_end_matches('/');
    let table_uuid = prev.map_or_else(|| deterministic_uuid(table_name, location), |m| m.table_uuid.clone());
    let mut schemas = prev.map_or_else(Vec::new, |m| m.schemas.clone());
    let current_schema_id = schemas.iter().map(|s| s.schema_id).max().map_or(0, |m| m + 1);
    schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: current_schema_id, fields: ice_fields });
    let mut metadata_log = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
    if let Some(pm) = prev {
        metadata_log.push(IcebergMetadataLogEntry {
            timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{current_version}.metadata.json"),
        });
    }
    let metadata = TableMetadataV2 {
        format_version: 2, table_uuid, location: trimmed_loc.to_string(),
        last_sequence_number: prev.map_or(0, |m| m.last_sequence_number), last_updated_ms: committed_at_ms,
        last_column_id, current_schema_id, schemas,
        default_spec_id: prev.map_or(0, |m| m.default_spec_id),
        partition_specs: prev.map_or_else(
            || vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
            |m| m.partition_specs.clone(),
        ),
        last_partition_id: prev.map_or(999, |m| m.last_partition_id),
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

pub(crate) fn prepare_iceberg_schema_only(
    table_name: &str, location: &str, current_version: u64,
    prev: Option<&TableMetadataV2>, schema: &Schema, committed_at_ms: i64,
) -> Result<Option<PreparedSchemaOnlyCommit>, LakehouseError> {
    if schema.fields().is_empty() {
        return Err(LakehouseError::InvalidInput("cannot create Iceberg table with zero columns".into()));
    }
    let norm = normalize_schema_for_iceberg(schema)?;
    let specs: Vec<_> = norm.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect();
    let (_, ice_fields, _, last_column_id) = evolve_fields_from_specs(prev, specs)?;
    build_schema_only_commit(table_name, location, current_version, prev, ice_fields, last_column_id, committed_at_ms)
}

pub(crate) fn prepare_iceberg_evolutions_only(
    table_name: &str, location: &str, current_version: u64,
    prev: Option<&TableMetadataV2>, actions: &[ColumnEvolution], committed_at_ms: i64,
) -> Result<Option<PreparedSchemaOnlyCommit>, LakehouseError> {
    let (ice_fields, last_column_id) = apply_iceberg_evolutions(prev, actions)?;
    build_schema_only_commit(table_name, location, current_version, prev, ice_fields, last_column_id, committed_at_ms)
}
