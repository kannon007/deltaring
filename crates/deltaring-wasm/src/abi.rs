//! Columnar Wasm Guest ABI definitions, sandbox configuration, and error types.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, and zero system wall-clock reads.

#![forbid(unsafe_code)]

use std::fmt;

use arrow_schema::{ArrowError, DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE};
use serde::{Deserialize, Serialize};

use crate::abi_v2::{WasmArrowType, WasmColumnSpec};

/// Current DeltaRing columnar Wasm guest ABI version.
pub const DELTARING_WASM_ABI_VERSION: i32 = 1;

/// Minimum linear memory limit per Wasm sandbox instance (`64 KiB` = 1 Wasm page).
pub const MIN_WASM_MEMORY_BYTES: usize = 64 * 1024;

/// Deterministic fuel granted for module instantiation and `deltaring_abi_version()` probing.
pub const ABI_PROBE_FUEL: u64 = 50_000;

/// Deterministic fuel granted for one-time canonical `deltaring_alloc` slab allocation.
pub const ALLOC_FUEL: u64 = 50_000;

/// Canonical L1d-resident Wasm execution tile size (`64` rows -> `1,408` bytes guest slab).
pub const CANONICAL_WASM_TILE_ROWS: usize = 64;

/// Default maximum linear memory per Wasm sandbox instance (`64 MiB`).
pub const DEFAULT_MAX_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// Default base deterministic fuel granted per micro-batch invocation.
pub const DEFAULT_BASE_FUEL: u64 = 100_000;

/// Default incremental deterministic fuel granted per input row.
pub const DEFAULT_FUEL_PER_ROW: u64 = 1_000;

/// Required exported Wasm32 linear memory symbol.
pub const EXPORT_MEMORY: &str = "memory";

/// Required ABI version query export: `() -> i32`.
pub const EXPORT_ABI_VERSION: &str = "deltaring_abi_version";

/// Required guest slab allocator export: `(len: i32) -> i32`.
pub const EXPORT_ALLOC: &str = "deltaring_alloc";

/// Required columnar f64 processor export:
/// `(in_ptr: i32, z_ptr: i32, valid_ptr: i32, out_ptr: i32, dlq_out_ptr: i32, len: i32) -> i32`.
pub const EXPORT_PROCESS_F64: &str = "deltaring_process_f64";

/// Policy applied when a Wasm guest traps, exhausts fuel, or violates ABI/memory bounds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TrapPolicy {
    /// Marks all currently valid rows with `DlqErrorCode::WasmTrap` and emits a null output column.
    #[default]
    BypassToDlq,
    /// Preserves existing batch validity (`dlq_mask`) and emits a null output column.
    PassThrough,
}

fn default_max_memory_bytes() -> usize {
    DEFAULT_MAX_MEMORY_BYTES
}

fn default_base_fuel() -> u64 {
    DEFAULT_BASE_FUEL
}

fn default_fuel_per_row() -> u64 {
    DEFAULT_FUEL_PER_ROW
}

fn default_input_column() -> String {
    "price".to_string()
}

fn default_output_column() -> String {
    "wasm_out".to_string()
}

/// Configuration for `HotSwappableWasmCartridge`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WasmSandboxConfig {
    #[serde(default = "default_max_memory_bytes")]
    pub max_memory_bytes: usize,
    #[serde(default = "default_base_fuel")]
    pub base_fuel: u64,
    #[serde(default = "default_fuel_per_row")]
    pub fuel_per_row: u64,
    #[serde(default)]
    pub trap_policy: TrapPolicy,
    #[serde(default = "default_input_column")]
    pub input_column: String,
    #[serde(default = "default_output_column")]
    pub output_column: String,
    /// ABI v2 multi-column input names (when non-empty, enables Wasm ABI v2 mode).
    #[serde(default)]
    pub input_columns: Vec<String>,
    /// ABI v2 multi-column output specifications (name + Arrow type).
    #[serde(default)]
    pub output_columns: Vec<WasmColumnSpec>,
}

impl Default for WasmSandboxConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
            base_fuel: DEFAULT_BASE_FUEL,
            fuel_per_row: DEFAULT_FUEL_PER_ROW,
            trap_policy: TrapPolicy::BypassToDlq,
            input_column: default_input_column(),
            output_column: default_output_column(),
            input_columns: Vec::new(),
            output_columns: Vec::new(),
        }
    }
}

impl WasmSandboxConfig {
    /// Returns `true` when configured for multi-column Arrow C ABI v2 execution.
    pub fn is_v2(&self) -> bool {
        !self.input_columns.is_empty() || !self.output_columns.is_empty()
    }

    /// Validates sandbox limits and column names before instantiation.
    pub fn validate(&self) -> Result<(), WasmError> {
        if self.max_memory_bytes < MIN_WASM_MEMORY_BYTES {
            return Err(WasmError::InvalidConfig(format!(
                "max_memory_bytes must be at least {MIN_WASM_MEMORY_BYTES} (1 Wasm page)"
            )));
        }
        if self.base_fuel == 0 && self.fuel_per_row == 0 {
            return Err(WasmError::InvalidConfig(
                "base_fuel and fuel_per_row cannot both be 0".to_string(),
            ));
        }
        if self.is_v2() {
            if self.input_columns.is_empty() || self.output_columns.is_empty() {
                return Err(WasmError::InvalidConfig(
                    "ABI v2 requires both non-empty input_columns and output_columns".to_string(),
                ));
            }
            for col in &self.input_columns {
                if col.trim().is_empty() {
                    return Err(WasmError::InvalidConfig(
                        "ABI v2 input_columns entries must be non-empty".to_string(),
                    ));
                }
            }
            let mut seen = std::collections::BTreeSet::new();
            for spec in &self.output_columns {
                if spec.name.trim().is_empty() {
                    return Err(WasmError::InvalidConfig(
                        "ABI v2 output_columns name must be non-empty".to_string(),
                    ));
                }
                if !seen.insert(spec.name.as_str()) {
                    return Err(WasmError::InvalidConfig(format!(
                        "duplicate ABI v2 output column '{}'",
                        spec.name
                    )));
                }
                if let WasmArrowType::Decimal128 { precision, scale } = spec.data_type {
                    if precision == 0
                        || precision > DECIMAL128_MAX_PRECISION
                        || scale > precision as i8
                        || scale < -DECIMAL128_MAX_SCALE
                    {
                        return Err(WasmError::InvalidConfig(format!(
                            "ABI v2 output column '{}' has invalid Decimal128(precision={precision}, scale={scale})",
                            spec.name
                        )));
                    }
                }
            }
            return Ok(());
        }
        if self.input_column.trim().is_empty() {
            return Err(WasmError::InvalidConfig(
                "input_column must be non-empty".to_string(),
            ));
        }
        if self.output_column.trim().is_empty() {
            return Err(WasmError::InvalidConfig(
                "output_column must be non-empty".to_string(),
            ));
        }
        Ok(())
    }
}

/// Errors produced by Wasm compilation, ABI validation, memory guard, or trap handling.
#[derive(Debug)]
pub enum WasmError {
    EngineInit(String),
    Compile(String),
    AbiViolation(String),
    InvalidConfig(String),
    MemoryBounds {
        offset: u32,
        len: usize,
        memory_size: usize,
    },
    MemoryAlignment {
        offset: u32,
        align: usize,
    },
    GuestAllocFailed {
        requested: usize,
        returned: i32,
    },
    GuestTrap(String),
    ArrowFfi(ArrowError),
}

impl fmt::Display for WasmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EngineInit(msg) => write!(f, "wasm engine initialization failed: {msg}"),
            Self::Compile(msg) => write!(f, "wasm module compilation failed: {msg}"),
            Self::AbiViolation(msg) => write!(f, "deltaring wasm ABI violation: {msg}"),
            Self::InvalidConfig(msg) => write!(f, "invalid wasm sandbox config: {msg}"),
            Self::MemoryBounds {
                offset,
                len,
                memory_size,
            } => write!(
                f,
                "guest memory out of bounds: offset={offset}, len={len}, memory_size={memory_size}"
            ),
            Self::MemoryAlignment { offset, align } => {
                write!(
                    f,
                    "guest memory alignment violation: offset={offset} not aligned to {align}"
                )
            }
            Self::GuestAllocFailed {
                requested,
                returned,
            } => write!(
                f,
                "guest deltaring_alloc({requested}) failed with return value {returned}"
            ),
            Self::GuestTrap(msg) => write!(f, "guest wasm trap: {msg}"),
            Self::ArrowFfi(err) => write!(f, "arrow C ABI error: {err}"),
        }
    }
}

impl std::error::Error for WasmError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ArrowFfi(err) => Some(err),
            _ => None,
        }
    }
}

impl From<ArrowError> for WasmError {
    fn from(err: ArrowError) -> Self {
        Self::ArrowFfi(err)
    }
}
