use std::fmt;

use arrow_array::RecordBatch;
use deltaring_core::CoreError;
use serde::{Deserialize, Serialize};

/// Default per-transaction staged operation limit protecting `txn_buffer` from unbounded growth.
pub const DEFAULT_MAX_STAGED_OPS_PER_TXN: usize = 262_144;

/// Netflix DBLog watermark fence boundary injected into the source transaction log.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WatermarkBound {
    Low,
    High,
}

/// Logical WAL mutation stream fed into [`crate::dblog::DbLogWatermarkMachine`].
#[derive(Clone, Debug)]
pub enum WalMutation {
    Begin {
        xid: u64,
        lsn: u64,
        ts: i64,
    },
    Insert {
        xid: u64,
        row: RecordBatch,
    },
    Upsert {
        xid: u64,
        row: RecordBatch,
    },
    Update {
        xid: u64,
        old_row: RecordBatch,
        new_row: RecordBatch,
    },
    Delete {
        xid: u64,
        old_row: RecordBatch,
    },
    DeleteByKey {
        xid: u64,
        key_row: RecordBatch,
    },
    Watermark {
        xid: Option<u64>,
        lsn: u64,
        chunk_id: u64,
        bound: WatermarkBound,
    },
    Commit {
        xid: u64,
        lsn: u64,
        ts: i64,
    },
    Abort {
        xid: u64,
    },
}

/// Persistent, crash-recoverable DBLog backfill cursor (JSON-serializable at chunk boundaries).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbLogCursor {
    pub table_id: u32,
    pub completed_upper_pk: Option<Vec<u8>>,
    pub confirmed_lsn: u64,
    pub backfill_complete: bool,
    pub next_chunk_id: u64,
    pub adaptive_chunk_rows: usize,
}

impl DbLogCursor {
    /// Creates an initial cursor positioned before the first backfill chunk.
    pub fn initial(table_id: u32, initial_chunk_rows: usize) -> Self {
        Self {
            table_id,
            completed_upper_pk: None,
            confirmed_lsn: 0,
            backfill_complete: false,
            next_chunk_id: 0,
            adaptive_chunk_rows: initial_chunk_rows.max(1),
        }
    }
}

/// Static configuration for a single table's DBLog watermark state machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbLogConfig {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub vnode_id: u16,
    pub schema_ver: u32,
    pub epoch_id: u64,
    pub pk_columns: Vec<String>,
    pub min_chunk_rows: usize,
    pub max_chunk_rows: usize,
    pub initial_chunk_rows: usize,
    pub target_chunk_bytes: usize,
    pub target_chunk_delta_ts: i64,
}

impl DbLogConfig {
    /// Validates structural bounds before constructing a planner or state machine.
    pub fn validate(&self) -> Result<(), DbLogError> {
        if self.pk_columns.is_empty() {
            return Err(DbLogError::InvalidConfig(
                "pk_columns must contain at least one primary key column".to_string(),
            ));
        }
        if self.min_chunk_rows == 0 {
            return Err(DbLogError::InvalidConfig(
                "min_chunk_rows must be >= 1".to_string(),
            ));
        }
        if self.min_chunk_rows > self.max_chunk_rows {
            return Err(DbLogError::InvalidConfig(format!(
                "min_chunk_rows ({}) exceeds max_chunk_rows ({})",
                self.min_chunk_rows, self.max_chunk_rows
            )));
        }
        if self.initial_chunk_rows < self.min_chunk_rows
            || self.initial_chunk_rows > self.max_chunk_rows
        {
            return Err(DbLogError::InvalidConfig(format!(
                "initial_chunk_rows ({}) must lie within [min_chunk_rows={}, max_chunk_rows={}]",
                self.initial_chunk_rows, self.min_chunk_rows, self.max_chunk_rows
            )));
        }
        if self.target_chunk_bytes == 0 {
            return Err(DbLogError::InvalidConfig(
                "target_chunk_bytes must be >= 1".to_string(),
            ));
        }
        if self.target_chunk_delta_ts <= 0 {
            return Err(DbLogError::InvalidConfig(
                "target_chunk_delta_ts must be > 0".to_string(),
            ));
        }
        Ok(())
    }
}

/// Planned key-range chunk descriptor emitted by [`crate::dblog::ChunkPlanner`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkSpec {
    pub chunk_id: u64,
    pub lower_pk_exclusive: Option<Vec<u8>>,
    pub upper_pk_inclusive: Option<Vec<u8>>,
    pub is_final_chunk: bool,
    pub target_rows: usize,
}

/// Deterministic observability counters maintained by [`crate::dblog::DbLogWatermarkMachine`].
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub struct DbLogMetrics {
    pub committed_txns: u64,
    pub aborted_txns: u64,
    pub emitted_realtime_rows: u64,
    pub emitted_backfill_rows: u64,
    pub window_overrides_applied: u64,
    pub suppressed_future_pk_events: u64,
    pub dlq_null_pk_rows: u64,
    pub chunks_completed: u64,
    pub replayed_lsn_commits_skipped: u64,
}

/// Structural errors surfaced by the DBLog watermark state machine.
///
/// Note: Row-level NULL primary key anomalies never return `Err`; they are isolated
/// via the 1-bit `dlq_mask` (`DlqErrorCode::ConstraintViolation`).
#[derive(Debug)]
pub enum DbLogError {
    Core(CoreError),
    InvalidConfig(String),
    ChunkState(String),
    RowCountMismatch { old_rows: usize, new_rows: usize },
    CursorTableMismatch { expected: u32, actual: u32 },
    TxnBufferLimitExceeded { xid: u64, limit: usize },
}

impl fmt::Display for DbLogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Core(err) => write!(f, "core error: {err}"),
            Self::InvalidConfig(msg) => write!(f, "invalid DBLog config: {msg}"),
            Self::ChunkState(msg) => write!(f, "invalid DBLog chunk state: {msg}"),
            Self::RowCountMismatch { old_rows, new_rows } => write!(
                f,
                "Update batch row count mismatch: old_row has {old_rows} rows, new_row has {new_rows} rows"
            ),
            Self::CursorTableMismatch { expected, actual } => write!(
                f,
                "cursor table_id mismatch: expected {expected}, got {actual}"
            ),
            Self::TxnBufferLimitExceeded { xid, limit } => write!(
                f,
                "transaction {xid} exceeded max_staged_ops_per_txn limit ({limit})"
            ),
        }
    }
}

impl std::error::Error for DbLogError {}

impl From<CoreError> for DbLogError {
    fn from(value: CoreError) -> Self {
        Self::Core(value)
    }
}

impl From<arrow_schema::ArrowError> for DbLogError {
    fn from(value: arrow_schema::ArrowError) -> Self {
        Self::Core(CoreError::Arrow(value))
    }
}
