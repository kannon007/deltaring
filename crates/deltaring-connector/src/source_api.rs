//! Thin Source Plugin Contracts (`SourceMetadata`, `SplitEnumerator`, `SplitReader`, `MultiplexedCdcStream`).
//!
//! Every source plugin implements ONLY stateless metadata inspection, cursor-driven split
//! enumeration/reading, and (optionally) single-connection multiplexed CDC event decoding.

use deltaring_core::DeltaBatch;

use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, SourceCapabilities, SplitCursor, SplitDesc,
    TableId, TableSpec,
};

/// Filter controlling which namespaces/tables [`SourceMetadata::list_tables`] inspects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamespaceFilter {
    pub catalog: Option<String>,
    pub namespaces: Option<Vec<String>>,
}

/// MVCC-visibility-aligned watermark fence returned by [`MultiplexedCdcStream::fence_cursor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorFence {
    /// Source exported a repeatable transaction snapshot identifier exact-aligned with `cursor`.
    ExportedSnapshot { snapshot_id: String, cursor: OpaqueCursor },
    /// Active-transaction-drained low/high cursor fence compatible with read-only replicas.
    DrainedWatermark { cursor: OpaqueCursor },
}

impl CursorFence {
    pub fn cursor(&self) -> &OpaqueCursor {
        match self {
            Self::ExportedSnapshot { cursor, .. } | Self::DrainedWatermark { cursor } => cursor,
        }
    }
}

/// Multiplexed stream event emitted by a single database-wide [`MultiplexedCdcStream`].
#[derive(Clone, Debug)]
pub enum CdcEvent {
    Begin { xid: u64, cursor: OpaqueCursor, commit_ts_ms: i64 },
    Data { xid: Option<u64>, table: TableId, cursor: OpaqueCursor, batch: ChangelogBatch },
    Truncate { xid: Option<u64>, tables: Vec<TableId>, cursor: OpaqueCursor },
    SchemaChanged {
        xid: Option<u64>,
        table: TableId,
        new_spec: TableSpec,
        cursor: OpaqueCursor,
    },
    Commit { xid: u64, cursor: OpaqueCursor, commit_ts_ms: i64 },
    Abort { xid: u64 },
    /// PostgreSQL `pgoutput` v2 subtransaction context switch (`SAVEPOINT` / return to top-level `xid`).
    SubBegin { xid: u64, subxid: u64 },
    /// PostgreSQL `pgoutput` v2 subtransaction rollback (`ROLLBACK TO SAVEPOINT`).
    SubAbort { xid: u64, subxid: u64 },
}

/// Mandatory Source Trait 1: read-only catalog discovery & dialect-to-`LogicalType` translation.
pub trait SourceMetadata {
    fn capabilities(&self) -> SourceCapabilities;
    fn table_capabilities(&mut self, _table: &TableId) -> Result<SourceCapabilities, ConnectorError> {
        Ok(self.capabilities())
    }
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError>;
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError>;
}

/// Mandatory Source Trait 2a: FLIP-27-style lazy cursor split enumerator.
///
/// Advances one index jump at a time (`WHERE pk > $cursor ORDER BY pk LIMIT 1 OFFSET $target_rows`),
/// preventing upfront 200k-split manifest bloat and skew OOM on UUID/VARCHAR/skewed keys.
pub trait SplitEnumerator {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError>;

    /// Optional incremental high-water cursor (e.g. Iceberg latest snapshot ID) recorded on
    /// `IncrementalBatch` completion so subsequent runs read only newer deltas.
    fn incremental_high_water(
        &mut self,
        _table: &TableId,
    ) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(None)
    }

    /// Optional incremental lower-bound configuration (e.g. Iceberg `from_snapshot_excl`)
    /// applied before enumerating `IncrementalBatch` splits.
    fn configure_incremental_from(
        &mut self,
        _table: &TableId,
        _since: Option<&OpaqueCursor>,
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Optional extraction of the non-exhausted high-water `SplitCursor` (e.g. PG/MySQL last PK)
    /// to persist for RDBMS `IncrementalBatch` tail resumption.
    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        Some(OpaqueCursor::opaque_token(cursor.0.clone()))
    }
}

/// Object-safe supertrait for dynamically dispatched batch sources (`deltaring-connectors::factory`).
pub trait ManagedBatchSource: SourceMetadata + SplitEnumerator + SplitReader + Send {}
impl<T: SourceMetadata + SplitEnumerator + SplitReader + Send> ManagedBatchSource for T {}

/// Mandatory Source Trait 2b: stateless single-split batch reader shared by FullSnapshot,
/// IncrementalBatch, and SnapshotThenCdc initial backfill.
pub trait SplitReader {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError>;

    /// Pins this reader session to a database-exported MVCC snapshot ID (e.g. PG `SET TRANSACTION SNAPSHOT`).
    fn pin_exported_snapshot(&mut self, _snapshot_id: &str) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Optional fast indexed PK point-lookup used by C1 `--repair` (`Ok(None)` falls back to streaming bucket filter).
    fn read_rows_by_pks(
        &mut self,
        _spec: &TableSpec,
        _pk_batch: &arrow_array::RecordBatch,
    ) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        Ok(None)
    }

    /// Hints whether the downstream sink prefers standard Arrow `Utf8`/`Binary` wire arrays
    /// instead of `Utf8View`/`BinaryView` arrays (default no-op).
    fn set_prefer_standard_arrow_wire(&mut self, _prefer: bool) {}
}

/// Optional Source Trait 3: instance-wide single-connection multi-table CDC stream.
/// Analytical sources without row-level change logs (e.g. MPP) simply omit implementing this trait.
pub trait MultiplexedCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError>;
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError>;
    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError>;

    /// Dynamically registers a newly included table's schema on `SIGHUP` table-filter reload.
    fn register_table_schema(&mut self, _spec: &TableSpec) -> Result<(), ConnectorError> {
        Ok(())
    }
}
