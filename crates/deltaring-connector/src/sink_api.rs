//! Thin Sink Plugin Contracts (`SinkSchemaAdmin`, `TransactionalTableSink`).

use arrow_array::RecordBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, SinkCapabilities, TableId, TableSpec, WriteMode,
};
use crate::schema_planner::TableSchemaPlan;

/// Opaque 2PC / CAS prepared state persisted inside `ConnectorCheckpointState.pending_sink_tokens`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PreparedToken(pub Vec<u8>);

/// Physical write receipt returned by [`TransactionalTableSink::commit_epoch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkReceipt {
    pub sink_kind: &'static str,
    pub epoch_or_version: u64,
    pub physical_rows_written: u64,
    pub skipped_duplicate: bool,
}

/// Clean lowered physical write operation delivered to [`TransactionalTableSink::write_op`].
#[derive(Clone, Debug)]
pub enum SinkWriteOp<'a> {
    /// Zero-HashMap ordered changelog stream (`__op` column: `0=Upsert, 1=Delete`).
    OrderedChangelog(&'a ChangelogBatch),
    /// Keyed net upsert rows with optional partial-update column presence bitmap.
    Upsert {
        batch: &'a RecordBatch,
        changed_cols_mask: Option<&'a [bool]>,
    },
    /// Keyed net delete keys (`pk_columns` projection).
    DeleteByKey(&'a RecordBatch),
    /// Keyless multiset exact-row deletions (for sinks advertising `supports_exact_keyless_delete`).
    DeleteExactRows(&'a RecordBatch),
    /// Pure append batch (keyless logs, audit tables, or `WriteMode::Append`).
    Append(&'a RecordBatch),
    /// Partition-scoped atomic overwrite.
    OverwritePartition {
        partition: &'a str,
        batch: &'a RecordBatch,
    },
}

/// Sink Trait 1: declares sink capabilities, inspects live target schema (preventing restart amnesia),
/// and executes engine-planned DDL/metadata evolution.
pub trait SinkSchemaAdmin {
    fn capabilities(&self) -> SinkCapabilities;
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError>;
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError>;

    /// Drops orphaned unlogged staging tables (e.g. PG `_qst_p{pipeline_id}_*`) not locked by
    /// any active session in the sink's namespace. Invoked strictly ONCE at startup after all
    /// matched tables finish crash-window recovery.
    fn cleanup_orphan_staging_tables(&mut self, _pipeline_id: u32) -> Result<usize, ConnectorError> {
        Ok(0)
    }
}

/// Sink Trait 2: single-table scoped 2PC / CAS / idempotent writer aligned 1:1 with `(table_id, epoch_id)`.
pub trait TransactionalTableSink {
    fn table_id(&self) -> &TableId;
    fn capabilities(&self) -> SinkCapabilities;
    fn begin_epoch(
        &mut self,
        txn_label: &str,
        epoch_id: u64,
        mode: WriteMode,
    ) -> Result<(), ConnectorError>;
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError>;
    fn prepare_epoch(
        &mut self,
        txn_label: &str,
        epoch_id: u64,
    ) -> Result<PreparedToken, ConnectorError>;
    /// Must be idempotent: if `token` or its `txn_label` was already committed before a lost ACK, return `Ok`.
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError>;
    fn abort_by_label(
        &mut self,
        txn_label: &str,
        token: Option<&PreparedToken>,
    ) -> Result<(), ConnectorError>;

    /// Returns `true` when this sink's wire format prefers standard Arrow `Utf8`/`Binary`
    /// arrays over `Utf8View`/`BinaryView`, letting compatible sources avoid redundant casts.
    fn prefers_standard_arrow_wire(&self) -> bool {
        false
    }
}
