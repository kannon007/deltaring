//! L2 Thin Source & Sink Connector Plugins (`deltaring-connectors`).
//!
//! Strictly `#![forbid(unsafe_code)]`, feature-isolated (`postgres`, `lakehouse`, `olap`, `mysql`, `mongodb`, `kafka`, `formats`, `dialects`, `search`, `redis`, `nats`, `cloud_dw`, `http_sink`),
//! and built atop [`deltaring_connector`] with zero lateral coupling across database plugins.

#![forbid(unsafe_code)]

pub mod auth_crypto;
pub mod auth_jwt;
#[cfg(feature = "cloud_dw")]
pub mod bigquery;
pub mod cdc_buffered;
pub mod common_util;
#[cfg(feature = "olap")]
pub mod clickhouse;
pub mod doctor;
mod doctor_db;
mod doctor_m3;
mod doctor_m4;
mod doctor_m5;
pub mod error;
pub mod factory;
pub mod factory_m2;
pub mod factory_m3;
pub mod factory_m4;
pub mod factory_m5;
pub mod factory_reconcile;
#[cfg(feature = "formats")]
pub mod formats;
pub mod http_callout;
#[cfg(feature = "http_sink")]
pub mod http_sink;
pub mod http_sync;
pub mod scram;
#[cfg(any(feature = "lakehouse", feature = "search"))]
pub(crate) mod sigv4;
#[cfg(feature = "cloud_dw")]
pub mod snowflake;
pub mod tcp_util;
pub mod tls_transport;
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
#[cfg(feature = "nats")]
pub mod nats;
#[cfg(feature = "olap")]
pub mod olap;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "redis")]
pub mod redis;
#[cfg(feature = "search")]
pub mod search;

pub use auth_jwt::{
    base64url_decode, base64url_encode, exchange_google_jwt_for_token, load_rsa_private_key_pem,
    read_pem_from_path_or_inline, rsa_public_key_sha256_fp, sign_rs256_jwt, unix_epoch_secs,
    CachedBearerToken, DEFAULT_TOKEN_REFRESH_SKEW,
};
pub use cdc_buffered::{BufferedCdcStream, DEFAULT_CDC_BUFFER_CAPACITY};
pub use doctor::run_doctor_checks;
pub use error::LakehouseError;
pub use factory::{open_batch_source, open_cdc_stream, open_table_sink, validate_cdc_table_add};
#[cfg(feature = "lakehouse")]
pub use factory_m2::build_s3_backend;
#[cfg(feature = "mongodb")]
pub use factory_m3::{append_mongo_tls_envs, build_mongo_sidecar_envs, resolve_mongo_sidecar_bin};
pub use factory_reconcile::open_sink_as_batch_source;
pub use http_callout::{
    parse_callout_json_response, CalloutValue, CalloutValueKind, HttpCalloutConfig,
    SyncHttpCalloutClient, DEFAULT_CALLOUT_BATCH_SIZE, DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
    MAX_CALLOUT_BATCH_SIZE,
};
pub use http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpClientConfig, HttpMethod,
    HttpResponse, HttpScheme, ParsedHttpUrl, SyncHttpClient, DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};
pub use tcp_util::{
    configure_sync_tcp, connect_sync_tcp, split_host_port, DEFAULT_TCP_KEEPALIVE_IDLE,
    DEFAULT_TCP_KEEPALIVE_INTERVAL,
};
pub use tls_transport::{BufferedTransport, SyncTransport, DEFAULT_READ_BUF_BYTES};
pub use deltaring_connector::bridges::adbc_bridge as adbc_port;
pub use deltaring_connector::bridges::ipc_sidecar;
pub use deltaring_connector::dblog;
#[cfg(feature = "kafka")]
pub use kafka as kafka_port;
#[cfg(feature = "postgres")]
pub use postgres as pg_wal;

pub use deltaring_connector::{
    diff_table_schema, diff_table_schema_with_renames, AdbcBatchIngress, AdbcBatchSink,
    AdbcPortConfig, AdbcPortError, ChunkPlanner, ChunkSpec, ColumnEvolution,
    ConnectorError, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics, DbLogWatermarkMachine,
    DropColumnPolicy, SidecarAck, SidecarError, SidecarFrame, SidecarFrameKind,
    SidecarFrameReader, SidecarFrameWriter, TableSchemaPlan, WalMutation,
    WatermarkBound, DEFAULT_MAX_SIDECAR_FRAME_BYTES, DEFAULT_MAX_STAGED_OPS_PER_TXN, SIDECAR_MAGIC,
};

#[cfg(feature = "dialects")]
pub use dialects::{
    align_params_to_sql_placeholders, apply_lob_size_guard, build_lob_chunk_sql,
    build_mssql_cdc_poll_sql, build_mssql_ct_poll_sql, build_session_prologue_sql,
    guard_delta_batch_lobs, map_adbc_driver_error,
    map_mssql_cdc_operation, map_oracle_logminer_op, serve_rdbms_cdc_sidecar_loop,
    AdbcDialectExecutor, AdbcDialectSink, AdbcDialectSource, AdbcSessionDialectKind,
    AdbcSessionExecutor, AdbcStmtCacheStats, DialectSplitBounds, EnterpriseRdbmsDialect,
    LobGuardedBatch, MssqlCdcCursor, MssqlCtCursor, OracleDialect, OracleLogMinerCursor,
    OracleLogMinerOpKind, RdbmsCdcFeed, SqlServerDialect, MSSQL_TYPE_META_KEY,
    ORACLE_TYPE_META_KEY,
};

#[cfg(feature = "mongodb")]
pub use mongodb::{
    batch_to_mongo_bulk_ops, batch_to_mongo_bulk_ops_multi, canonical_id_to_json_value,
    decode_mongo_docs_to_batch, extract_canonical_id, infer_mongo_arrow_schema,
    mongo_sink_capabilities, mongo_source_capabilities, serve_mongo_sidecar_loop,
    validate_mongo_cdc_preflight, validate_mongo_cdc_preflight_for_target,
    MongoBulkOp, MongoChangeOp, MongoChangeRecord, MongoCollectionBackend, MongoSchemaMode,
    MongoSidecarConnector, MONGO_LEDGER_COLLECTION,
};
#[cfg(all(feature = "mongodb", any(test, feature = "test-utils")))]
pub use mongodb::InMemoryMongoBackend;

#[cfg(feature = "mysql")]
pub use mysql::{
    decode_mariadb_gtid_event, decode_mariadb_gtid_list_event, decode_mysql_text_rows,
    detect_mysql_flavor, discover_single_mysql_table, field_to_mysql_sql, is_binlog_purged_error,
    mysql_col_to_arrow_field, render_mysql_alter_table_sql, render_mysql_create_table_sql,
    DiscoveredMysqlColumn, DiscoveredMysqlTable, MariaDbGtidEvent, MariaDbGtidSet,
    MysqlBinlogCursor, MysqlBinlogDecoder, MysqlBinlogStream, MysqlCatalogSplitAdapter,
    MysqlClientConfig, MysqlCommitMode, MysqlError, MysqlGtidSet, MysqlPkToken, MysqlQueryColumn,
    MysqlQueryResult, MysqlServerFlavor, MysqlSplitBound, MysqlSplitCursor, MysqlSqlExecutor,
    MysqlTableMapEntry, MysqlTransactionalSink, MysqlWireClient, ShadowTableFilter,
    StreamingPayloadEventReader,
};

#[cfg(feature = "formats")]
pub use formats::{
    build_stream_codec, ArrowIpcCodec, AvroWireCodec, CdcJsonCodec, CsvCodec, EncodedMessage,
    JsonlCodec, ProtobufCodec, RawBytesCodec, RegisteredSchema, SchemaRegistryClient,
    SchemaRegistryCodec, StreamFormatCodec,
};

#[cfg(feature = "search")]
pub use search::{ElasticsearchSink, ElasticsearchSource, SearchDistribution, SearchHttpClient};

#[cfg(feature = "redis")]
pub use redis::{RedisCdcStream, RedisSink, RedisSource, RespValue};

#[cfg(feature = "nats")]
pub use nats::{NatsJetStreamCdcStream, NatsJetStreamSink, NatsJetStreamSource};

#[cfg(feature = "cloud_dw")]
pub use bigquery::{BigQueryClient, BigQuerySink, BigQuerySource};

#[cfg(feature = "cloud_dw")]
pub use snowflake::{SnowflakeClient, SnowflakeSink, SnowflakeSource};

#[cfg(feature = "http_sink")]
pub use http_sink::HttpBulkSink;

#[cfg(feature = "kafka")]
pub use kafka::{
    decode_record_batches_v2, encode_record_batch_v2, is_retriable_kafka_error,
    kafka_record_schema, AbortedTxnRange, BrokerNode, ClusterMetadata, DecodedFetchPayload,
    KafkaBatchSource, KafkaBrokerConn, KafkaClusterClient, KafkaClusterConfig, KafkaCompression,
    KafkaMultiplexedCdcStream, KafkaPartitionCursor, KafkaPartitionIngestor, KafkaPortConfig,
    KafkaPortError, KafkaRecord, KafkaSinkRuntimeConfig, KafkaSourceRuntimeConfig,
    KafkaTransactionalSink, PartitionFetchResponse, PartitionMeta, PartitionProduceResult,
    ProduceItem, RecordBatchEncodeMeta, SaslAuthConfig, TopicMeta,
};

#[cfg(feature = "lakehouse")]
pub use lakehouse::{
    compact_iceberg_table, compute_partition_summaries, count_live_small_files,
    decode_manifest_file, decode_manifest_list, decode_partitioned_manifest_file,
    encode_delete_manifest_file, encode_manifest_file, encode_manifest_list,
    encode_partitioned_manifest_file, eval_partition_value, expire_snapshots_and_gc_orphans,
    format_partition_dir, iceberg_murmur3_32, iceberg_schema_to_arrow, iceberg_type_to_arrow,
    load_latest_metadata_from_backend, maybe_auto_compact_iceberg_sink,
    parse_partition_fields_from_spec, resolve_partition_fields, sign_s3_v4,
    sort_batch_with_row_converter, split_batch_by_partition, AwsCredentials, IcebergCommitReceipt,
    IcebergCommitRequest, IcebergCompactionConfig, IcebergCompactionReport, IcebergDataFileTask,
    IcebergEqDeleteRef, IcebergEqualityCommitReceipt, IcebergEqualityCommitRequest, IcebergField,
    IcebergFileStats, IcebergGcReport, IcebergMetadataLogEntry, IcebergPartitionField,
    IcebergPartitionSpec, IcebergRestClient, IcebergRestClientConfig, IcebergRestSink,
    IcebergRestSource, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef,
    IcebergSortOrder, IcebergSplitPayload, LocalFsBackend, ManifestDataFile, ManifestEntryRecord,
    ManifestListEntry, ObjectMetaInfo, ObjectStoreCheckpointFs, ObjectStoreFilesSink,
    ObjectStoreFilesSinkConfig,
    ObjectStoreFilesSource, ObjectStoreFilesSourceConfig, PartitionFieldSummary,
    PartitionTransform, PartitionValue, RestAuthProvider, RestCatalogConfigResponse,
    RestLoadTableResponse, S3CredProvider, S3SyncBackend, S3SyncConfig, SigV4Headers,
    SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source, SyncObjectBackend,
    TableMetadataV2, PARQUET_FIELD_ID_KEY,
};

#[cfg(feature = "olap")]
pub use clickhouse::{
    arrow_type_to_clickhouse_sql, cast_batch_for_clickhouse_arrow, clickhouse_type_to_arrow,
    inspect_clickhouse_table, normalize_clickhouse_arrow_batch, query_clickhouse_dedup_window,
    render_clickhouse_alter_table_sql, render_clickhouse_create_table_sql, ClickHouseClientConfig,
    ClickHouseColumnInfo, ClickHouseEngine, ClickHouseHttpClient, ClickHouseSink, ClickHouseSource,
    ClickHouseTableInfo,
};

#[cfg(feature = "olap")]
pub use olap::{
    align_record_batch, arrow_type_to_olap_sql, build_ordered_op_batch, extract_batch_date_days,
    field_to_olap_sql, is_missing_partition_error, parse_olap_describe_table, parse_olap_sql_type,
    record_batch_to_json_lines, render_olap_add_date_partition_sql, render_olap_alter_table_sql,
    render_olap_create_table_sql, render_olap_create_table_sql_with_partition, starrocks_txn_label,
    BeginEpochOutcome, BeginTxnResponse, HttpStarRocksConfig, HttpStarRocksTransport,
    NoopOlapDdlExecutor, OlapDdlExecutor, OlapDescribeRow, OlapDialect, OlapTableSink,
    StarRocks2PcCommitter, StarRocksCommitReceipt, StarRocksTransport, StarRocksTxnState,
};
#[cfg(all(feature = "olap", feature = "mysql"))]
pub use olap::{
    connect_fe_mysql_with_failover, connect_fe_mysql_with_failover_tls, MysqlOlapDdlExecutor,
    OlapParallelSource,
};

#[cfg(feature = "postgres")]
pub use postgres::{
    decode_numeric_typmod, decode_text_rows_to_deltaring_batch, discover_database_tables,
    encode_table_dblog_watermark, fetch_table_batches_offline, fetch_table_deltaring_batches_offline,
    format_pg_lsn, parse_dblog_watermark_scoped, parse_pg_lsn, pg_col_to_arrow_field,
    pg_col_to_arrow_type, pg_oid_to_arrow_type, query_to_record_batch,
    scatter_batch_by_key_columns, scatter_batch_by_vnode, AutoRegisterPolicy, CopyDataMessage,
    DiscoveredPgTable, IdentifySystemInfo, IngestOutcome, MultiTableWalMultiplexer, OldTuple,
    PgCatalogSplitAdapter, PgColumn, PgMultiplexedCdcStream, PgOutputMessage, PgQueryClient, PgQueryColumn, PgQueryResult,
    PgRelation, PgReplicationClient, PgReplicationClientConfig, PgSplitBound, PgSplitCursor,
    PgWalDbLogBridge, PgWalError, PgCommitMode, PgSqlExecutor, PgTransactionalSink,
    field_to_pg_sql, render_pg_alter_table_sql, render_pg_create_table_sql,
    PgWalStepOutput, PrimaryKeepalive, ScopedWatermark, StandbyStatusUpdate, TableRegistration,
    TupleField, XLogData, DBLOG_WATERMARK_PREFIX, DEFAULT_TOAST_CACHE_MAX_BYTES,
    PG_EPOCH_UNIX_OFFSET_US, PG_OID_META_KEY,
};
