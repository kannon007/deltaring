//! Pure Safe Rust Apache Iceberg v2 Lakehouse Plugin (`deltaring-connectors::lakehouse`).
//!
//! Strictly isolated from `olap`, `postgres`, `kafka`, and `dialects`.

pub mod avro_ocf;
pub mod files_sink;
pub mod files_source;
pub mod iceberg_backend;
pub mod iceberg_backend_sink;
pub mod iceberg_backend_source;
#[cfg(feature = "lakehouse-cloud")]
pub mod iceberg_cloud;
pub mod iceberg_compact;
mod iceberg_compact_commit;
pub mod iceberg_compact_gc;
pub mod iceberg_delete;
pub mod iceberg_meta;
pub mod iceberg_model;
mod iceberg_parquet_scan;
pub mod iceberg_partition;
pub mod iceberg_partition_avro;
pub mod iceberg_rest;
pub mod iceberg_rest_client;
pub mod iceberg_source;
pub mod iceberg_stats;
pub mod iceberg_tx_sink;
pub mod iceberg_v2;
pub mod s3_sigv4;
pub mod s3_sync;
pub mod storage;

pub use crate::error::LakehouseError;
pub use avro_ocf::{
    decode_manifest_file, decode_manifest_list, encode_delete_manifest_file, encode_manifest_file,
    encode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry,
    PartitionFieldSummary, AVRO_OCF_MAGIC, MANIFEST_ENTRY_AVRO_SCHEMA, MANIFEST_LIST_AVRO_SCHEMA,
};
pub use files_sink::{ObjectStoreFilesSink, ObjectStoreFilesSinkConfig};
pub use files_source::{ObjectStoreFilesSource, ObjectStoreFilesSourceConfig};
pub use iceberg_backend::{
    load_latest_metadata_from_backend, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
};
pub use iceberg_backend_source::SyncIcebergV2Source;
pub use iceberg_compact::{
    compact_iceberg_table, count_live_small_files, sort_batch_with_row_converter,
    IcebergCompactionConfig, IcebergCompactionReport,
};
pub use iceberg_compact_gc::{
    expire_snapshots_and_gc_orphans, maybe_auto_compact_iceberg_sink, IcebergGcReport,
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
pub use iceberg_partition::{
    compute_partition_summaries, decode_partitioned_manifest_file, encode_partitioned_manifest_file,
    eval_partition_value, format_partition_dir, iceberg_murmur3_32,
    parse_partition_fields_from_spec, resolve_partition_fields, split_batch_by_partition,
    IcebergPartitionField, PartitionTransform, PartitionValue,
};
pub use iceberg_rest::{
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink, IcebergRestSource,
    RestCatalogConfigResponse, RestLoadTableResponse,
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
pub use s3_sync::{sign_s3_v4, S3SyncBackend, S3SyncConfig, SigV4Headers};
pub use storage::{LocalFsBackend, ObjectMetaInfo, SyncObjectBackend};
