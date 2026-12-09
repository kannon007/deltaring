//! Pure Safe Rust Apache Iceberg v2 Lakehouse Plugin (`deltaring-connectors::lakehouse`).
//!
//! Strictly isolated from `olap`, `postgres`, `kafka`, and `dialects`.

pub mod avro_ocf;
#[cfg(feature = "lakehouse-cloud")]
pub mod iceberg_cloud;
pub mod iceberg_delete;
pub mod iceberg_meta;
pub mod iceberg_model;
mod iceberg_parquet_scan;
pub mod iceberg_source;
pub mod iceberg_stats;
pub mod iceberg_tx_sink;
pub mod iceberg_v2;

pub use crate::error::LakehouseError;
pub use avro_ocf::{
    decode_manifest_file, decode_manifest_list, encode_delete_manifest_file, encode_manifest_file,
    encode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry,
    PartitionFieldSummary, AVRO_OCF_MAGIC, MANIFEST_ENTRY_AVRO_SCHEMA, MANIFEST_LIST_AVRO_SCHEMA,
};
pub use iceberg_delete::{
    iceberg_schema_to_arrow, iceberg_type_to_arrow, IcebergEqualityCommitReceipt,
    IcebergEqualityCommitRequest,
};
pub use iceberg_model::{
    IcebergCommitReceipt, IcebergCommitRequest, IcebergField, IcebergMetadataLogEntry,
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, IcebergSortOrder, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
pub use iceberg_source::{
    IcebergDataFileTask, IcebergEqDeleteRef, IcebergSplitPayload, LocalIcebergV2Source,
};
pub use iceberg_stats::{
    encode_iceberg_decimal_unscaled, extract_iceberg_file_stats, normalize_batch_for_iceberg,
    normalize_schema_for_iceberg, IcebergFileStats,
};
pub use iceberg_tx_sink::IcebergTransactionalSink;
#[cfg(feature = "lakehouse-cloud")]
pub use iceberg_v2::CloudIcebergV2Committer;
pub use iceberg_v2::LocalIcebergV2Committer;
