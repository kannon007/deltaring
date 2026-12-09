use std::fmt;

use deltaring_core::CoreError;

/// Errors returned while decoding, validating, or assembling a `PipelineTopology`.
#[derive(Debug)]
pub enum PlanError {
    ProtoDecode(prost::DecodeError),
    EmptyTopology,
    DuplicateNodeId(u32),
    UnknownNodeRef {
        edge_index: usize,
        node_id: u32,
    },
    InvalidPartitionStrategy {
        edge_index: usize,
        raw_value: i32,
    },
    CycleDetected {
        unresolved_nodes: usize,
    },
    NonLinearTopology {
        reason: String,
    },
    UnknownOperatorKind {
        node_id: u32,
        kind: String,
    },
    InvalidConfig {
        node_id: u32,
        kind: String,
        reason: String,
    },
    WasmNotEnabled {
        node_id: u32,
    },
    ContractMismatch {
        node_id: u32,
        reason: String,
    },
    ExprEval(String),
    SqlCompile(String),
    Core(CoreError),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProtoDecode(err) => write!(f, "protobuf topology decode error: {err}"),
            Self::EmptyTopology => write!(f, "pipeline topology must contain at least one node"),
            Self::DuplicateNodeId(id) => write!(f, "duplicate operator node_id: {id}"),
            Self::UnknownNodeRef {
                edge_index,
                node_id,
            } => write!(
                f,
                "edge[{edge_index}] references unknown operator node_id {node_id}"
            ),
            Self::InvalidPartitionStrategy {
                edge_index,
                raw_value,
            } => write!(
                f,
                "edge[{edge_index}] has invalid PartitionStrategy discriminant {raw_value}"
            ),
            Self::CycleDetected { unresolved_nodes } => write!(
                f,
                "cycle detected in pipeline DAG ({unresolved_nodes} unresolved node(s))"
            ),
            Self::NonLinearTopology { reason } => {
                write!(f, "non-linear pipeline topology rejected: {reason}")
            }
            Self::UnknownOperatorKind { node_id, kind } => {
                write!(f, "node {node_id} references unregistered operator kind '{kind}'")
            }
            Self::InvalidConfig {
                node_id,
                kind,
                reason,
            } => write!(
                f,
                "node {node_id} ('{kind}') has invalid config payload: {reason}"
            ),
            Self::WasmNotEnabled { node_id } => write!(
                f,
                "node {node_id} carries a wasm_module, but deltaring-wasm execution is not enabled yet"
            ),
            Self::ContractMismatch { node_id, reason } => {
                write!(f, "node {node_id} contract mismatch: {reason}")
            }
            Self::ExprEval(reason) => write!(f, "expression evaluation error: {reason}"),
            Self::SqlCompile(reason) => write!(f, "sql/spec compilation error: {reason}"),
            Self::Core(err) => write!(f, "core error: {err}"),
        }
    }
}

impl std::error::Error for PlanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ProtoDecode(err) => Some(err),
            Self::Core(err) => Some(err),
            _ => None,
        }
    }
}

impl From<prost::DecodeError> for PlanError {
    fn from(err: prost::DecodeError) -> Self {
        Self::ProtoDecode(err)
    }
}

impl From<CoreError> for PlanError {
    fn from(err: CoreError) -> Self {
        Self::Core(err)
    }
}
