//! L2 Underlying Connector Engine (`deltaring-connector`).
//!
//! Strictly zero concrete database wire protocols and zero `tokio`:
//! - Neutral Canonical IR (`LogicalType`, `TableSpec`, `ChangelogBatch`, `OpaqueCursor`, `SplitCursor`)
//! - FLIP-27 lazy cursor `SplitEnumerator` + `SplitReader` + `MultiplexedCdcStream`
//! - `SinkSchemaAdmin` + `TransactionalTableSink` + `LakehouseTableSink`
//! - Switch-ASIC `VoqCoordinator` (non-blocking single-table async DDL backlog + giant-txn spill + bad-table quarantine)
//! - MLIR 3-path `lowering` (`ZeroComputeSplice`, `OrderedOpStream` zero-HashMap `__op`, `VNodeCompaction`)
//! - Invertible `u64` mod `2^64` `VNodeFingerprintTracker`
//! - Engine-wide `schema_planner` + pure-algorithm `dblog` + `bridges` (`adbc_bridge`, `ipc_sidecar`)

#![forbid(unsafe_code)]

pub mod bridges;
pub mod coordinator;
mod coordinator_codec;
mod coordinator_ingest;
pub mod cursor;
pub mod dblog;
pub mod fingerprint;
pub mod lowering;
pub mod model;
pub mod runner;
pub mod schema_planner;
pub mod sink_api;
pub mod source_api;

pub use bridges::{
    decode_batch_from_aux, encode_batch_aux, AdbcBatchIngress, AdbcBatchSink, AdbcPortConfig,
    AdbcPortError, AdbcSqlBridge, ChildProcessSidecarTransport, DmlKind, EncodedBatchAux,
    IpcSidecarBridge, RdbmsDialect, SidecarAck, SidecarCdcWire, SidecarControlReq,
    SidecarControlResp, SidecarDataTypeWire, SidecarError, SidecarEvolutionWire, SidecarFieldWire,
    SidecarFrame, SidecarFrameKind, SidecarFrameReader, SidecarFrameWriter, SidecarPlanWire,
    SidecarSpawner, SidecarTableSpecWire, SidecarTimeUnitWire, SidecarTransport, SidecarWriteKind,
    StreamSidecarTransport, DEFAULT_MAX_SIDECAR_FRAME_BYTES, SIDECAR_MAGIC,
};
pub use coordinator::{TableControlEvent, TableVoqSegment, TableVoqState, VoqConfig, VoqCoordinator};
pub use dblog::{
    ChunkPlanner, ChunkSpec, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics,
    DbLogWatermarkMachine, WalMutation, WatermarkBound, DEFAULT_MAX_STAGED_OPS_PER_TXN,
};
pub use fingerprint::{FingerprintMode, VNodeFingerprintTracker};
pub use lowering::{
    lower_epoch_batches, lower_epoch_batches_with_kinds, select_lowering_path, LoweredEpochOutput,
    LoweringLedger, LoweringPath, ORDERED_OP_COLUMN,
};
pub use model::{
    deterministic_txn_label, extract_logical_type, with_logical_type, ChangelogBatch,
    CommitGuarantee, ConnectorCheckpointState, ConnectorError, InFlightEpochFence, LogicalType,
    OpaqueCursor, PendingSinkCommit, ReadMode, RowKind, SchemaVersionEntry, SinkCapabilities,
    SourceCapabilities, SplitCursor, SplitDesc, SyncPhase, TableId, TableSpec, TableSyncProgress,
    WriteMode, LOGICAL_TYPE_META_KEY,
};
pub use runner::{
    align_batch_to_sink_spec, align_sink_table_schema, commit_changelog_epoch,
    reconcile_split_with_dblog_window, recover_table_crash_window, run_table_snapshot_sync,
    scan_table_vnode_fingerprints, FsSyncCheckpointStore, ManagedTableSink,
    MemorySyncCheckpointStore, MultiTableVoqDriver, PersistedSyncCheckpoint, SyncCheckpointStore,
    SyncFaultHook, SyncIronLedger, SyncRunReport, SyncRunnerConfig, VoqRoundReport,
};
pub use schema_planner::{
    apply_evolutions_to_schema, cap_dynamic_document_columns, diff_table_schema,
    diff_table_schema_with_renames, is_safe_arrow_widening, normalize_schema_identifiers,
    normalize_table_spec, preflight_validate_pipeline, CasePolicy, ColumnEvolution,
    DropColumnPolicy, TableSchemaPlan, OVERFLOW_JSON_COLUMN,
};
pub use sink_api::{
    LakehouseTableSink, PreparedToken, SinkCommitReceipt, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TransactionalTableSink,
};
pub use source_api::{
    CdcEvent, CursorFence, MultiplexedCdcStream, NamespaceFilter, SourceMetadata, SplitEnumerator,
    SplitReader,
};
