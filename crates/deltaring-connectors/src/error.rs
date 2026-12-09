//! Shared error type for Lakehouse & OLAP plugins (`LakehouseError`) with lossless
//! conversion into [`deltaring_connector::ConnectorError`] (zero lateral plugin coupling).

use std::fmt;

use deltaring_connector::ConnectorError;
use deltaring_core::CoreError;

#[derive(Debug)]
pub enum LakehouseError {
    Core(CoreError),
    Io(std::io::Error),
    Serde(serde_json::Error),
    InvalidInput(String),
    OptimisticLockConflict { expected_version: u64, next_version: u64 },
    InvalidTxnTransition { state: &'static str, action: &'static str },
    Transport(String),
    #[cfg(feature = "lakehouse-cloud")]
    ObjectStore(String),
}

impl fmt::Display for LakehouseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Core(e) => write!(f, "lakehouse core error: {e}"),
            Self::Io(e) => write!(f, "lakehouse I/O error: {e}"),
            Self::Serde(e) => write!(f, "lakehouse JSON error: {e}"),
            Self::InvalidInput(m) => write!(f, "invalid lakehouse input: {m}"),
            Self::OptimisticLockConflict { expected_version, next_version } => {
                write!(f, "optimistic lock conflict: expected v{expected_version}, v{next_version} already exists")
            }
            Self::InvalidTxnTransition { state, action } => {
                write!(f, "invalid 2PC transition '{action}' from state {state}")
            }
            Self::Transport(m) => write!(f, "lakehouse transport error: {m}"),
            #[cfg(feature = "lakehouse-cloud")]
            Self::ObjectStore(m) => write!(f, "object_store error: {m}"),
        }
    }
}

impl std::error::Error for LakehouseError {}

impl From<CoreError> for LakehouseError {
    fn from(e: CoreError) -> Self { Self::Core(e) }
}
impl From<std::io::Error> for LakehouseError {
    fn from(e: std::io::Error) -> Self { Self::Io(e) }
}
impl From<serde_json::Error> for LakehouseError {
    fn from(e: serde_json::Error) -> Self { Self::Serde(e) }
}
impl From<arrow_schema::ArrowError> for LakehouseError {
    fn from(e: arrow_schema::ArrowError) -> Self { Self::Core(CoreError::from(e)) }
}
impl From<parquet::errors::ParquetError> for LakehouseError {
    fn from(e: parquet::errors::ParquetError) -> Self { Self::InvalidInput(format!("parquet error: {e}")) }
}
impl From<ConnectorError> for LakehouseError {
    fn from(e: ConnectorError) -> Self {
        match e {
            ConnectorError::Core(c) => Self::Core(c),
            ConnectorError::Io(io) => Self::Io(io),
            ConnectorError::InvalidInput(m) | ConnectorError::PreflightRejected(m) => Self::InvalidInput(m),
            ConnectorError::Protocol(m) | ConnectorError::Transport(m) => Self::Transport(m),
            ConnectorError::Arrow(a) => Self::Core(CoreError::from(a)),
        }
    }
}
impl From<LakehouseError> for ConnectorError {
    fn from(e: LakehouseError) -> Self {
        match e {
            LakehouseError::Core(c) => Self::Core(c),
            LakehouseError::Io(io) => Self::Io(io),
            LakehouseError::InvalidInput(m) => Self::InvalidInput(m),
            other => Self::Transport(other.to_string()),
        }
    }
}
