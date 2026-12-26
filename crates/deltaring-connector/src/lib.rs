//! L2 Underlying Connector Engine (`deltaring-connector`).
//!
//! Strictly zero concrete database wire protocols and zero `tokio`:
//! - Neutral Canonical IR (`LogicalType`, `TableSpec`, `ChangelogBatch`, `OpaqueCursor`, `SplitCursor`)
//! - FLIP-27 lazy cursor `SplitEnumerator` + `SplitReader` + `MultiplexedCdcStream`
//! - `SinkSchemaAdmin` + `TransactionalTableSink`
//! - Switch-ASIC `VoqCoordinator` (non-blocking single-table async DDL backlog + giant-txn spill + bad-table quarantine)
//! - MLIR 3-path `lowering` (`ZeroComputeSplice`, `OrderedOpStream` zero-HashMap `__op`, `VNodeCompaction`)
//! - Invertible `u64` mod `2^64` `VNodeFingerprintTracker`
//! - Engine-wide `schema_planner` + pure-algorithm `dblog` + `bridges` (`adbc_bridge`, `ipc_sidecar`)

#![forbid(unsafe_code)]

pub mod bridges;
pub mod coordinator;
mod coordinator_codec;
mod coordinator_fence;
mod coordinator_ingest;
mod coordinator_spill;
mod coordinator_txn;
pub mod cursor;
pub mod dblog;
pub mod fingerprint;
mod fingerprint_canon;
mod fingerprint_checksum;
mod fingerprint_fast;
mod fingerprint_observe;
pub mod job;
pub mod lowering;
mod lowering_compact;
mod lowering_compact_variants;
pub mod model;
pub mod new_column_guard;
pub mod runner;
pub mod schema_planner;
mod schema_preflight;
pub mod sink_api;
pub mod source_api;

pub use bridges::{
    build_command_spawner, decode_batch_from_aux, default_sidecar_env_allowlist, encode_batch_aux,
    validate_adbc_isolation_level, validate_adbc_timezone, AdbcBatchIngress, AdbcBatchSink,
    AdbcIsolationMode, AdbcPortConfig, AdbcPortError, AdbcSessionConfig,
    ChildProcessSidecarTransport, DmlKind, EncodedBatchAux, IpcSidecarBridge, RdbmsDialect,
    SidecarAck, SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarDataTypeWire,
    SidecarError, SidecarEvolutionWire, SidecarFieldWire, SidecarFrame, SidecarFrameKind,
    SidecarFrameReader, SidecarFrameWriter, SidecarLimits, SidecarPlanWire, SidecarSpawner,
    SidecarTableSpecWire, SidecarTimeUnitWire, SidecarTransport, SidecarWriteKind,
    StreamSidecarTransport, DEFAULT_ADBC_LOB_CHUNK_BYTES, DEFAULT_ADBC_MAX_LOB_BYTES,
    DEFAULT_ADBC_STMT_CACHE_CAP, DEFAULT_ADBC_TIMEZONE, DEFAULT_MAX_SIDECAR_FRAME_BYTES,
    DEFAULT_SIDECAR_MAX_MEMORY_BYTES, DEFAULT_SIDECAR_MAX_RESPAWNS,
    DEFAULT_SIDECAR_MAX_STDERR_BYTES, DEFAULT_SIDECAR_RPC_TIMEOUT, SIDECAR_MAGIC,
};
pub use coordinator::{
    CappedPopOutcome, TableControlEvent, TableVoqSegment, TableVoqState, VoqConfig, VoqCoordinator,
};
pub use dblog::{
    ChunkPlanner, ChunkSpec, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics,
    DbLogWatermarkMachine, WalMutation, WatermarkBound, DEFAULT_MAX_STAGED_OPS_PER_TXN,
};
pub use fingerprint::{
    FingerprintMode, StagedKeyDelta, VNodeFingerprintTracker, FINGERPRINT_OPERATOR_ID,
    MAX_FINGERPRINT_BUCKETS,
};
pub use lowering::{
    lower_epoch_batches, lower_epoch_batches_with_kinds, select_lowering_path, LoweredEpochOutput,
    LoweringLedger, LoweringPath, ORDERED_OP_COLUMN,
};
pub use model::{
    deterministic_txn_label, deterministic_txn_label_attempt, extract_logical_type,
    with_logical_type, ChangelogBatch, CommitGuarantee, ConnectorCheckpointState, ConnectorError,
    InFlightEpochFence, LogicalType, OpaqueCursor, PendingSinkCommit, ReadMode, RowKind,
    SchemaVersionEntry, SinkCapabilities, SourceCapabilities, SplitCursor, SplitDesc, SyncPhase,
    TableId, TableSpec, TableSyncProgress, WriteMode, LOGICAL_TYPE_META_KEY,
};
pub use job::{
    build_ureq_agent, columns_to_arrow_schema, diff_job_specs, expand_env_in_value,
    extract_uri_password, parse_canonical_table_key, parse_column_data_type,
    parse_job_json_expanded, parse_job_yaml_expanded, parse_job_yaml_unexpanded,
    parse_yaml_or_json, percent_decode_uri_component, query_available_disk_bytes, redact_secrets,
    redact_uri_userinfo, render_prometheus_metrics, ring_crypto_provider,
    run_local_doctor_checks, validate_kafka_sink, validate_kafka_source, validate_stream_format,
    write_status_atomic, BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig,
    BigQuerySourceConfig, BigQueryWriteStrategy, CalloutDegradePolicySpec, CalloutOutputTypeSpec,
    CalloutTransformConfig, CheckpointMirrorConfig, ClickHouseEngineSpec, ClickHouseSinkConfig,
    ClickHouseSourceConfig, ColumnSpec, CompactJobConfig, DiffEntry, DiffImpact, DoctorCheck,
    DoctorReport, DoctorStatus, DropPolicySpec, FileFormat, FilesCompressionSpec, FilesFormatSpec,
    FilesSinkConfig, FilesSourceConfig, HttpSinkAuthMode, HttpSinkBodyFormat, HttpSinkConfig,
    HttpSinkMethod, IcebergPartitionFieldSpec, IcebergRestAuthMode, IcebergRestSinkConfig,
    IcebergRestSourceConfig, JobControlSignals, JobDiffReport, JobExitSummary, JobReadMode,
    JobRunState, JobSpec, JobStatus, JobWriteMode, JoinRouteConfig, KafkaCompressionSpec,
    KafkaSaslMechanism, KafkaSinkCommitMode, KafkaStartOffset, LimitsConfig, MetricsHttpServer,
    MongoSchemaModeSpec, MongoSinkConfig, MongoSourceConfig, MssqlSinkConfig, MssqlSourceConfig,
    MysqlSinkCommitMode, NatsAuthMode, NatsSinkConfig, NatsSourceConfig, ObservabilityConfig,
    OlapDateGranularitySpec, OlapDatePartitionSpec, OlapSourceConfig, OracleSinkConfig,
    OracleSourceConfig, PgFlavorSpec, PgSinkCommitMode, PrivacyJobConfig, ReconcileConfig,
    RedactedString, RedisSinkConfig, RedisSinkDataType, RedisSourceConfig, RedisSourceMode,
    ResourceGuardConfig, RingSnapshotCompat, S3AddressingStyle, S3AuthMode, S3CasHeaderMode,
    S3Config, S3EndpointSpec, SchemaRegistryAuthMode, SchemaRegistryConfig,
    SchemaRegistrySubjectStrategy, SchemaRegistryType, SearchAuthMode, SearchSinkConfig,
    SearchSourceConfig, SidecarLimitsConfig, SidecarSinkConfig, SidecarSourceConfig, SinkConfig,
    SnowflakeLoadMode, SnowflakeSinkConfig, SnowflakeSourceConfig, SourceConfig, StateConfig,
    StateRetentionConfig, StreamFormatConfig, StreamFormatSpec, TablesFilter, TlsConfigSpec,
    TlsModeSpec, TransformSpec,
    WasmTransformConfig, WasmV2ColumnConfig, WatermarkConfig, WebhookDispatcher, WebhookEventKind,
    EXIT_CODE_CONFIG, EXIT_CODE_FATAL, EXIT_CODE_INTERRUPTED, EXIT_CODE_OK,
};
pub use new_column_guard::{
    evaluate_new_columns, guard_rejection_error, lookup_table_config, NewColumnAction,
    NewColumnDecision, NewColumnGuardConfig, NewColumnPolicy,
};
pub use runner::{
    accumulate_batch_column_checksums, acquire_daemon_lock, align_batch_to_sink_spec,
    align_batch_to_sink_spec_with_meta, align_sink_table_schema, arrow_cell_to_json,
    canonical_dlq_schema, combine_ring_and_sink_ledgers, commit_changelog_epoch,
    commit_changelog_epoch_timed, commit_changelog_epoch_with_hooks,
    commit_changelog_epoch_with_stage, count_parquet_rows,
    decode_fingerprint_file, decode_key_delta, decode_key_delta_framed, dlq_error_code_name,
    dlq_parquet_filename, encode_fingerprint_file, encode_key_delta, encode_key_delta_framed,
    enforce_job_new_column_guard_on_ckpt,
    enforce_job_new_column_guard_readonly, enforce_job_new_column_guard_with_store,
    ensure_no_live_daemon_lock,
    evaluate_disk_hysteresis, export_dlq_records_to_parquet, fingerprint_delta_path,
    fingerprint_file_path, fingerprint_staged_path, invalidate_table_fingerprint_state,
    is_transient_error, json_payloads_to_replay_batch, json_payloads_to_typed_replay_batch,
    list_dlq_parquet_files,
    load_shadow_samples, plan_sink_table_schema, probe_daemon_lock_non_mutating,
    purge_table_fingerprint_keys, read_dlq_records, read_fingerprint_file_readonly,
    reconcile_split_with_dblog_window,
    reconcile_staged_fingerprint_file, record_batch_row_to_json, recover_quarantined_table,
    recover_table_crash_window, render_reconcile_csv, request_online_table_recovery,
    resolve_callout_cache_path, resolve_table_parallelism, run_job_dry_run, run_job_reconcile,
    run_parallel_split_pool,
    run_shadow_diff, run_table_snapshot_sync, run_table_snapshot_sync_with_options,
    sample_process_rss_and_limit,
    scan_table_vnode_fingerprints, sink_capabilities_for_config, sleep_interruptible,
    slice_delta_batch, wrap_plain_dlq_batch, write_structured_dlq_parquet,
    AdaptiveChunkController, AsyncCheckpointReaper, BackgroundBackfillManager, BackfillMsg,
    BatchTransformStage, ChangedKeySample, ColumnChecksumDiff, CompletedSplit, DlqOriginStage,
    DlqRecordRow,
    DlqReplayIndex, DryRunDlqPreview, DryRunOptions, DryRunReport, DryRunTableReport,
    FsSyncCheckpointStore, InlineTableExecutor, JobConnectorHost, JobRunner,
    LoadedFingerprintFile, ManagedTableSink,
    MemorySyncCheckpointStore, MultiTableVoqDriver, NumericColumnDrift, NumericColumnStats,
    NumericStatsValue, PersistedSyncCheckpoint, PipelineStageTimings, PreRingBatchEnricher,
    ReconcileMode, ReconcileOptions, ReconcileReport, RecoverTableReport, RepairSummary,
    ResourceGuard, ResourceSnapshot, RetryPolicy, RingTransformStage, SchemaProbeFn,
    ScopedThreadPoolExecutor, SeededOrderTableExecutor, ShadowDiffOptions, ShadowDiffReport, ShadowDiffSink, ShadowForkEnv, ShadowGuarantees,
    ShadowPerfComparison, ShadowSchemaDiff, SnapshotRunOptions, StageTimingMicros,
    StructuredDlqBatch, SyncCheckpointStore, SyncFaultHook,
    SyncIronLedger, SyncManifestRetention, SyncRunReport, SyncRunnerConfig, TableExecutorKind,
    TableFingerprintSession, TableReconcileReport, TableWorkExecutor, TokenBucketLimiter,
    TrackedKeyState,
    TransformedEpoch, VoqRoundReport, WasmReloadFn, DEFAULT_SHADOW_MAX_TRACKED_KEYS, FP_MAGIC,
    KD_MAGIC,
};
pub use schema_planner::{
    apply_evolutions_to_schema, cap_dynamic_document_columns, diff_table_schema,
    diff_table_schema_with_renames, is_safe_arrow_widening, normalize_schema_identifiers,
    normalize_table_spec, preflight_validate_pipeline, CasePolicy, ColumnEvolution,
    DropColumnPolicy, TableSchemaPlan, OVERFLOW_JSON_COLUMN,
};
pub use sink_api::{
    PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TransactionalTableSink,
};
pub use source_api::{
    CdcEvent, CursorFence, ManagedBatchSource, MultiplexedCdcStream, NamespaceFilter,
    SourceMetadata, SplitEnumerator, SplitReader,
};
