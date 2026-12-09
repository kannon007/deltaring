use std::fmt;

/// Core microkernel error type (`deltaring-core`).
///
/// Note: Row-level dirty data (overflow, malformed strings/JSON) must NEVER return `CoreError`;
/// row-level anomalies are isolated via the 1-bit `dlq_mask` (`Aux DLQ`). `CoreError` is reserved
/// strictly for structural contract violations (missing schema columns, corrupted control frames,
/// or Epoch Iron Ledger / per-operator conservation failures).
#[derive(Debug)]
pub enum CoreError {
    InvalidFrameKind(u8),
    InvalidEnvelope(String),
    ColumnNotFound(String),
    TypeMismatch {
        column: String,
        expected: &'static str,
        actual: String,
    },
    NonViewColumn {
        column: String,
        actual: String,
    },
    MaskLengthMismatch {
        expected: usize,
        actual: usize,
    },
    BatchTooLarge {
        rows: usize,
    },
    SchemaConflict {
        reason: String,
    },
    IronLedgerImbalance {
        epoch_id: u64,
        source_rows: u64,
        synthesized_rows: u64,
        accounted_rows: u64,
    },
    OperatorConservationViolated {
        operator: &'static str,
        rows_in: u64,
        synthesized_delta: u64,
        rows_out: u64,
        filtered_delta: u64,
        dirty_in: u64,
        dirty_out: u64,
    },
    StateStore(String),
    Arrow(arrow_schema::ArrowError),
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFrameKind(raw) => write!(f, "invalid FrameKind discriminant: {raw}"),
            Self::InvalidEnvelope(msg) => write!(f, "invalid frame envelope or aux wire: {msg}"),
            Self::ColumnNotFound(name) => write!(f, "column '{name}' not found in RecordBatch"),
            Self::TypeMismatch {
                column,
                expected,
                actual,
            } => write!(
                f,
                "column '{column}' type mismatch: expected {expected}, got {actual}"
            ),
            Self::NonViewColumn { column, actual } => write!(
                f,
                "column '{column}' violates StringView/BinaryView invariant (got {actual})"
            ),
            Self::MaskLengthMismatch { expected, actual } => write!(
                f,
                "vector length mismatch: expected {expected} rows, got {actual}"
            ),
            Self::BatchTooLarge { rows } => {
                write!(f, "micro-batch row count {rows} exceeds u32::MAX")
            }
            Self::SchemaConflict { reason } => write!(f, "schema conflict: {reason}"),
            Self::IronLedgerImbalance {
                epoch_id,
                source_rows,
                synthesized_rows,
                accounted_rows,
            } => write!(
                f,
                "Iron Ledger conservation violated at epoch {epoch_id}: source={source_rows} + synthesized={synthesized_rows} != accounted={accounted_rows}"
            ),
            Self::OperatorConservationViolated {
                operator,
                rows_in,
                synthesized_delta,
                rows_out,
                filtered_delta,
                dirty_in,
                dirty_out,
            } => write!(
                f,
                "operator '{operator}' conservation violated: rows_in={rows_in} + d_synth={synthesized_delta} vs rows_out={rows_out} + d_filt={filtered_delta} (dirty_in={dirty_in}, dirty_out={dirty_out})"
            ),
            Self::StateStore(msg) => write!(f, "mode-b state store error: {msg}"),
            Self::Arrow(err) => write!(f, "arrow kernel error: {err}"),
        }
    }
}

impl std::error::Error for CoreError {}

impl From<arrow_schema::ArrowError> for CoreError {
    fn from(value: arrow_schema::ArrowError) -> Self {
        Self::Arrow(value)
    }
}
