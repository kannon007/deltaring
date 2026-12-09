//! L2 Thin Source & Sink Connector Plugins (`deltaring-connectors`).
//!
//! Strictly `#![forbid(unsafe_code)]`, feature-isolated (`postgres`, `lakehouse`, `lakehouse-cloud`,
//! `olap`, `kafka`, `dialects`), and built atop [`deltaring_connector`] with zero lateral coupling
//! across database plugins.

#![forbid(unsafe_code)]

pub mod error;
#[cfg(feature = "dialects")]
pub mod dialects;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "lakehouse")]
pub mod lakehouse;
#[cfg(feature = "mongodb")]
pub mod mongodb;
#[cfg(feature = "mysql")]
pub mod mysql;
#[cfg(feature = "olap")]
pub mod olap;
#[cfg(feature = "postgres")]
pub mod postgres;

pub use error::LakehouseError;
pub use deltaring_connector::bridges::adbc_bridge as adbc_port;
pub use deltaring_connector::bridges::ipc_sidecar;
pub use deltaring_connector::dblog;
#[cfg(feature = "kafka")]
pub use kafka as kafka_port;
#[cfg(feature = "postgres")]
pub use postgres as pg_wal;

pub use deltaring_connector::{
    diff_table_schema, diff_table_schema_with_renames, AdbcBatchIngress, AdbcBatchSink,
    AdbcPortConfig, AdbcPortError, AdbcSqlBridge, ChunkPlanner, ChunkSpec, ColumnEvolution,
    ConnectorError, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics, DbLogWatermarkMachine,
    DropColumnPolicy, LakehouseTableSink, SidecarAck, SidecarError, SidecarFrame, SidecarFrameKind,
    SidecarFrameReader, SidecarFrameWriter, SinkCommitReceipt, TableSchemaPlan, WalMutation,
    WatermarkBound, DEFAULT_MAX_SIDECAR_FRAME_BYTES, DEFAULT_MAX_STAGED_OPS_PER_TXN, SIDECAR_MAGIC,
};

#[cfg(feature = "dialects")]
pub use dialects::{
    align_params_to_sql_placeholders, execute_adbc_statement_query, AdbcDialectExecutor,
    AdbcDialectSink, AdbcDialectSource, DialectSplitBounds, EnterpriseRdbmsDialect, OracleDialect,
    SqlServerDialect,
};

#[cfg(feature = "mongodb")]
pub use mongodb::{
    batch_to_mongo_bulk_ops, batch_to_mongo_bulk_ops_multi, canonical_id_to_json_value,
    decode_mongo_docs_to_batch, extract_canonical_id, infer_mongo_arrow_schema,
    mongo_sink_capabilities, mongo_source_capabilities, serve_mongo_sidecar_loop,
    validate_mongo_cdc_preflight, validate_mongo_cdc_preflight_for_target, InMemoryMongoBackend,
    MongoBulkOp, MongoChangeOp, MongoChangeRecord, MongoCollectionBackend, MongoSchemaMode,
    MongoSidecarConnector,
};

#[cfg(feature = "mysql")]
pub use mysql::{
    decode_mysql_text_rows, discover_single_mysql_table, field_to_mysql_sql,
    mysql_col_to_arrow_field, render_mysql_alter_table_sql, render_mysql_create_table_sql,
    DiscoveredMysqlColumn, DiscoveredMysqlTable, MysqlBinlogCursor, MysqlBinlogDecoder,
    MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig, MysqlCommitMode, MysqlError,
    MysqlPkToken, MysqlQueryColumn, MysqlQueryResult, MysqlSplitBound, MysqlSplitCursor,
    MysqlSqlExecutor, MysqlTableMapEntry, MysqlTransactionalSink, MysqlWireClient,
};

#[cfg(feature = "kafka")]
pub use kafka::{
    kafka_record_schema, KafkaPartitionCursor, KafkaPartitionIngestor, KafkaPortConfig,
    KafkaPortError, KafkaRecord,
};

#[cfg(feature = "lakehouse-cloud")]
pub use lakehouse::CloudIcebergV2Committer;

#[cfg(feature = "lakehouse")]
pub use lakehouse::{
    decode_manifest_file, decode_manifest_list, encode_delete_manifest_file, encode_manifest_file,
    encode_manifest_list, iceberg_schema_to_arrow, iceberg_type_to_arrow, IcebergCommitReceipt,
    IcebergCommitRequest, IcebergDataFileTask, IcebergEqDeleteRef, IcebergEqualityCommitReceipt,
    IcebergEqualityCommitRequest, IcebergField, IcebergFileStats, IcebergMetadataLogEntry,
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, IcebergSortOrder, IcebergSplitPayload, IcebergTransactionalSink,
    LocalIcebergV2Committer, LocalIcebergV2Source, ManifestDataFile, ManifestEntryRecord,
    ManifestListEntry, PartitionFieldSummary, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};

#[cfg(feature = "olap")]
pub use olap::{
    align_record_batch, arrow_type_to_olap_sql, build_ordered_op_batch, field_to_olap_sql,
    parse_olap_describe_table, parse_olap_sql_type, render_olap_alter_table_sql,
    render_olap_create_table_sql, starrocks_txn_label, BeginEpochOutcome, BeginTxnResponse,
    OlapDdlExecutor, OlapDescribeRow, OlapDialect, OlapTableSink, StarRocks2PcCommitter,
    StarRocksCommitReceipt, StarRocksTransport, StarRocksTxnState,
};

#[cfg(feature = "postgres")]
pub use postgres::{
    decode_numeric_typmod, decode_text_rows_to_deltaring_batch, discover_database_tables,
    encode_table_dblog_watermark, fetch_table_batches_offline, fetch_table_deltaring_batches_offline,
    format_pg_lsn, parse_dblog_watermark_scoped, parse_pg_lsn, pg_col_to_arrow_field,
    pg_col_to_arrow_type, pg_oid_to_arrow_type, query_to_record_batch,
    scatter_batch_by_key_columns, scatter_batch_by_vnode, AutoRegisterPolicy, CopyDataMessage,
    DiscoveredPgTable, IdentifySystemInfo, IngestOutcome, MultiTableWalMultiplexer, OldTuple,
    PgCatalogSplitAdapter, PgColumn, PgOutputMessage, PgQueryClient, PgQueryColumn, PgQueryResult,
    PgRelation, PgReplicationClient, PgReplicationClientConfig, PgSplitBound, PgSplitCursor,
    PgWalDbLogBridge, PgWalError, PgCommitMode, PgSqlExecutor, PgTransactionalSink,
    field_to_pg_sql, render_pg_alter_table_sql, render_pg_create_table_sql,
    PgWalStepOutput, PrimaryKeepalive, ScopedWatermark, StandbyStatusUpdate, TableRegistration,
    TupleField, XLogData, DBLOG_WATERMARK_PREFIX, DEFAULT_TOAST_CACHE_MAX_BYTES,
    PG_EPOCH_UNIX_OFFSET_US, PG_OID_META_KEY,
};
