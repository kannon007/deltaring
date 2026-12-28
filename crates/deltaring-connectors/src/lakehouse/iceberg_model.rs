//! Apache Iceberg v2 Metadata DTOs and Table State (`deltaring-connectors::lakehouse::iceberg_model`).

use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::ManifestListEntry;

pub const PARQUET_FIELD_ID_KEY: &str = "PARQUET:field_id";

pub struct IcebergCommitRequest<'a> {
    pub epoch_id: u64,
    pub committed_at_ms: i64,
    pub batches: &'a [RecordBatch],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergCommitReceipt {
    pub metadata_version: u64,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub data_file_path: String,
    pub manifest_file_path: String,
    pub manifest_list_path: String,
    pub metadata_file_path: String,
    pub added_records: u64,
    pub added_file_size_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSchema {
    #[serde(rename = "type")]
    pub schema_type: String,
    #[serde(rename = "schema-id")]
    pub schema_id: i32,
    pub fields: Vec<IcebergField>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergPartitionSpec {
    #[serde(rename = "spec-id")]
    pub spec_id: i32,
    pub fields: Vec<serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSortOrder {
    #[serde(rename = "order-id")]
    pub order_id: i32,
    pub fields: Vec<serde_json::Value>,
}

pub(crate) fn default_sort_orders() -> Vec<IcebergSortOrder> {
    vec![IcebergSortOrder { order_id: 0, fields: Vec::new() }]
}

fn deserialize_opt_snapshot_id<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<i64>::deserialize(deserializer)?;
    Ok(opt.filter(|&id| id != -1))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSnapshot {
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    #[serde(
        rename = "parent-snapshot-id",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_snapshot_id"
    )]
    pub parent_snapshot_id: Option<i64>,
    #[serde(rename = "sequence-number")]
    pub sequence_number: i64,
    #[serde(rename = "timestamp-ms")]
    pub timestamp_ms: i64,
    #[serde(rename = "manifest-list")]
    pub manifest_list: String,
    pub summary: BTreeMap<String, String>,
    #[serde(rename = "schema-id")]
    pub schema_id: i32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSnapshotLogEntry {
    #[serde(rename = "timestamp-ms")]
    pub timestamp_ms: i64,
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergSnapshotRef {
    #[serde(rename = "snapshot-id")]
    pub snapshot_id: i64,
    #[serde(rename = "type")]
    pub ref_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergMetadataLogEntry {
    #[serde(rename = "timestamp-ms")]
    pub timestamp_ms: i64,
    #[serde(rename = "metadata-file")]
    pub metadata_file: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMetadataV2 {
    #[serde(rename = "format-version")]
    pub format_version: u8,
    #[serde(rename = "table-uuid")]
    pub table_uuid: String,
    pub location: String,
    #[serde(rename = "last-sequence-number")]
    pub last_sequence_number: i64,
    #[serde(rename = "last-updated-ms")]
    pub last_updated_ms: i64,
    #[serde(rename = "last-column-id")]
    pub last_column_id: i32,
    #[serde(rename = "current-schema-id")]
    pub current_schema_id: i32,
    pub schemas: Vec<IcebergSchema>,
    #[serde(rename = "default-spec-id")]
    pub default_spec_id: i32,
    #[serde(rename = "partition-specs")]
    pub partition_specs: Vec<IcebergPartitionSpec>,
    #[serde(rename = "last-partition-id")]
    pub last_partition_id: i32,
    #[serde(rename = "default-sort-order-id", default)]
    pub default_sort_order_id: i32,
    #[serde(rename = "sort-orders", default = "default_sort_orders")]
    pub sort_orders: Vec<IcebergSortOrder>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(
        rename = "current-snapshot-id",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_snapshot_id"
    )]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub refs: BTreeMap<String, IcebergSnapshotRef>,
    pub snapshots: Vec<IcebergSnapshot>,
    #[serde(rename = "snapshot-log")]
    pub snapshot_log: Vec<IcebergSnapshotLogEntry>,
    #[serde(rename = "metadata-log", default)]
    pub metadata_log: Vec<IcebergMetadataLogEntry>,
}

pub(crate) fn normalize_file_uri(s: &str) -> String {
    let trimmed = s.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("file://") {
        format!("file:///{}", rest.trim_start_matches('/'))
    } else {
        trimmed.to_string()
    }
}

#[derive(Debug)]
pub(crate) struct IcebergTableState {
    pub table_name: String,
    pub location: String,
    pub current_version: u64,
    pub current_metadata: Option<TableMetadataV2>,
    pub active_manifests: Vec<ManifestListEntry>,
}

impl IcebergTableState {
    pub(crate) fn new(table_name: String, location: String) -> Self {
        Self {
            table_name,
            location,
            current_version: 0,
            current_metadata: None,
            active_manifests: Vec::new(),
        }
    }

    pub(crate) fn manifest_rel_path_from_uri(
        location: &str,
        uri: &str,
    ) -> Result<String, LakehouseError> {
        if !uri.contains("://") {
            return crate::lakehouse::storage::normalize_rel_path(uri);
        }
        let (norm_loc, norm_uri) = (normalize_file_uri(location), normalize_file_uri(uri));
        let prefix = format!("{norm_loc}/");
        norm_uri.strip_prefix(&prefix).map(ToString::to_string).ok_or_else(|| {
            LakehouseError::InvalidInput(format!(
                "manifest_list URI '{uri}' mismatches location '{location}'"
            ))
        })
    }

    pub(crate) fn apply_commit(
        &mut self,
        next_v: u64,
        metadata: TableMetadataV2,
        manifests: Vec<ManifestListEntry>,
    ) {
        self.current_version = next_v;
        self.current_metadata = Some(metadata);
        self.active_manifests = manifests;
    }
}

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
