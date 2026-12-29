//! Bidirectional MongoDB Connector (`MongoSidecarConnector`) atop [`deltaring_connector::IpcSidecarBridge`].
//!
//! Combines:
//! - `_id` lazy cursor splitting (`FullSnapshot` / `IncrementalBatch`),
//! - Change Streams (`insert`, `update`, `replace`, `delete`, `drop`) with `updateLookup` preflight check,
//! - Controlled dynamic-key flattening (`max_expanded_columns = 128` + `_overflow_json`) or raw `_doc`,
//! - Schema-free idempotent `bulkWrite` (`ReplaceOne` / partial `$set`+`$unset` `UpdateOne` / `DeleteOne`).

pub mod backend;
pub mod bulk_write;
pub mod doc_normalizer;
pub(crate) mod ext_codec;
pub mod id_codec;
pub mod worker;
mod worker_cdc;

/// Default MongoDB collection used by `deltaring-mongo-sidecar` to record idempotent epoch commits.
pub const MONGO_LEDGER_COLLECTION: &str = "_deltaring_sink_commits";

#[cfg(any(test, feature = "test-utils"))]
pub use backend::InMemoryMongoBackend;
pub use backend::{MongoChangeOp, MongoChangeRecord, MongoCollectionBackend};
pub use bulk_write::{batch_to_mongo_bulk_ops, batch_to_mongo_bulk_ops_multi, MongoBulkOp};
pub use doc_normalizer::{
    canonical_id_to_json_value, decode_mongo_docs_to_batch, extract_canonical_id,
    infer_mongo_arrow_schema, MongoSchemaMode,
};
pub use ext_codec::{MONGO_EXT_OID, MONGO_EXT_TYPE_META_KEY};
use deltaring_connector::{
    preflight_validate_pipeline, CdcEvent, CommitGuarantee, ConnectorError, CursorFence,
    IpcSidecarBridge, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PreparedToken, ReadMode,
    SidecarLimits, SidecarSpawner, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::DeltaBatch;
pub use worker::serve_mongo_sidecar_loop;

pub fn mongo_source_capabilities(full_document_update_lookup: bool) -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: false,
        emits_unchanged_large_cols: full_document_update_lookup,
    }
}

pub fn mongo_sink_capabilities() -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::IdempotentReplay,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: true,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

/// Validates MongoDB Change Stream `updateLookup` and `schema_mode` against downstream `sink_caps`
/// (`CONNECTOR_ARCHITECTURE.md` §8.3: blocks `updateLookup == false` on relational/lakehouse sinks
/// that cannot merge document fields, while permitting MongoDB->MongoDB partial updates for both
/// `ControlledFlatten` and `RawDocument` modes).
pub fn validate_mongo_cdc_preflight_for_target(
    full_document_update_lookup: bool,
    schema_mode: MongoSchemaMode,
    read_mode: ReadMode,
    write_mode: &WriteMode,
    sink_caps: SinkCapabilities,
    sink_supports_document_field_merge: bool,
) -> Result<(), ConnectorError> {
    let has_cdc = matches!(read_mode, ReadMode::CdcOnly | ReadMode::SnapshotThenCdc);
    if has_cdc && !full_document_update_lookup && !sink_supports_document_field_merge {
        let msg = if schema_mode == MongoSchemaMode::RawDocument {
            "MongoDB RawDocument CDC without fullDocument=updateLookup requires a document-merging sink; enable updateLookup for SQL/OLAP/Lakehouse targets"
        } else {
            "MongoDB ControlledFlatten CDC without fullDocument=updateLookup requires a document-merging sink; enable updateLookup for SQL/OLAP/Lakehouse targets"
        };
        return Err(ConnectorError::PreflightRejected(msg.into()));
    }
    let spec = TableSpec::new(
        TableId::new("mongodb", "_collection"),
        infer_mongo_arrow_schema(&[], schema_mode),
        vec!["_id".to_string()],
    );
    preflight_validate_pipeline(
        mongo_source_capabilities(full_document_update_lookup),
        sink_caps,
        &spec,
        write_mode,
        has_cdc,
        false,
    )
}

/// Validates MongoDB Change Stream `updateLookup` mode against a relational/lakehouse `sink_caps`.
pub fn validate_mongo_cdc_preflight(
    full_document_update_lookup: bool,
    read_mode: ReadMode,
    write_mode: &WriteMode,
    sink_caps: SinkCapabilities,
) -> Result<(), ConnectorError> {
    validate_mongo_cdc_preflight_for_target(
        full_document_update_lookup,
        MongoSchemaMode::default(),
        read_mode,
        write_mode,
        sink_caps,
        false,
    )
}

pub struct MongoSidecarConnector {
    bridge: IpcSidecarBridge,
}

impl MongoSidecarConnector {
    pub fn new(spawner: SidecarSpawner, sink_collection: TableId, full_document_update_lookup: bool) -> Self {
        Self {
            bridge: IpcSidecarBridge::new(
                spawner,
                "mongodb",
                sink_collection,
                mongo_source_capabilities(full_document_update_lookup),
                mongo_sink_capabilities(),
            ),
        }
    }

    pub fn from_command(
        program: impl Into<String>,
        args: Vec<String>,
        envs: Vec<(String, String)>,
        sink_collection: TableId,
        full_document_update_lookup: bool,
    ) -> Self {
        Self {
            bridge: IpcSidecarBridge::from_command(
                program,
                args,
                envs,
                "mongodb",
                sink_collection,
                mongo_source_capabilities(full_document_update_lookup),
                mongo_sink_capabilities(),
            ),
        }
    }

    pub fn from_command_bounded(
        program: impl Into<String>,
        args: Vec<String>,
        limits: SidecarLimits,
        sink_collection: TableId,
        full_document_update_lookup: bool,
    ) -> Self {
        Self {
            bridge: IpcSidecarBridge::from_command_bounded(
                program,
                args,
                limits,
                "mongodb",
                sink_collection,
                mongo_source_capabilities(full_document_update_lookup),
                mongo_sink_capabilities(),
            ),
        }
    }

    pub fn with_initial_cdc_cursor(mut self, cur: Option<OpaqueCursor>) -> Self {
        self.bridge = self.bridge.with_initial_cdc_cursor(cur);
        self
    }

    pub fn respawn_count(&self) -> u64 {
        self.bridge.respawn_count()
    }
}

impl SourceMetadata for MongoSidecarConnector {
    fn capabilities(&self) -> SourceCapabilities { SourceMetadata::capabilities(&self.bridge) }
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { self.bridge.list_tables(filter) }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> { self.bridge.table_spec(table) }
}

impl SplitEnumerator for MongoSidecarConnector {
    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        self.bridge.next_split(spec, cursor, target_rows)
    }
}

impl SplitReader for MongoSidecarConnector {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        self.bridge.read_split(spec, split)
    }
}

impl MultiplexedCdcStream for MongoSidecarConnector {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> { self.bridge.fence_cursor() }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { self.bridge.next_event() }
    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> { self.bridge.ack_cursor(min_committed) }
}

impl SinkSchemaAdmin for MongoSidecarConnector {
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(&self.bridge) }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { self.bridge.inspect_table(table) }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> { self.bridge.apply_plan(table, plan) }
}

impl TransactionalTableSink for MongoSidecarConnector {
    fn table_id(&self) -> &TableId { self.bridge.table_id() }
    fn capabilities(&self) -> SinkCapabilities { TransactionalTableSink::capabilities(&self.bridge) }
    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> { self.bridge.begin_epoch(txn_label, epoch_id, mode) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> { self.bridge.write_op(op) }
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> { self.bridge.prepare_epoch(txn_label, epoch_id) }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> { self.bridge.commit_epoch(token) }
    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> { self.bridge.abort_by_label(txn_label, token) }
}
