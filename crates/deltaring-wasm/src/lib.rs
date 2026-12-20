//! L2 5ms Wasmtime Cartridge Host & Guarded Arrow C Data Interface (`deltaring-wasm`).
//!
//! Safety & Determinism Invariants:
//! - Sole `unsafe` boundary is isolated inside `ffi_guard.rs` (`<= 150` total lines).
//! - All sibling modules (`abi`, `abi_v2`, `engine`, `cartridge`, `tile_exec`, `tile_exec_v2`,
//!   `tile_readback_v2`) enforce `#![forbid(unsafe_code)]`.
//! - Zero `.await`, zero system wall-clock reads, deterministic fuel metering, and RAII
//!   `MemoryGrowLock` preventing guest `memory.grow` during host slice borrows.

#![deny(unsafe_code)]

pub mod abi;
pub mod abi_v2;
pub mod cartridge;
pub mod engine;
pub mod ffi_guard;
mod tile_exec;
mod tile_exec_v2;
mod tile_readback_v2;

pub use abi::{
    TrapPolicy, WasmError, WasmSandboxConfig, ABI_PROBE_FUEL, ALLOC_FUEL, CANONICAL_WASM_TILE_ROWS,
    DEFAULT_BASE_FUEL, DEFAULT_FUEL_PER_ROW, DEFAULT_MAX_MEMORY_BYTES, DELTARING_WASM_ABI_VERSION,
    EXPORT_ABI_VERSION, EXPORT_ALLOC, EXPORT_MEMORY, EXPORT_PROCESS_F64, MIN_WASM_MEMORY_BYTES,
};
pub use abi_v2::{
    WasmArrowType, WasmBatchDescV2, WasmColumnDescV2, WasmColumnSpec, BATCH_DESC_V2_BYTES,
    COL_DESC_V2_BYTES, DEFAULT_OUT_VAR_BUF_CAP, DELTARING_WASM_ABI_VERSION_V2,
    EXPORT_PROCESS_BATCH_V2, EXPORT_RESET_ARENA,
};
pub use cartridge::{HotSwappableWasmCartridge, WasmHotSwapHandle};
pub use engine::{
    GuestBatchSlab, HostState, PreparedWasmPlugin, WasmAbiSummary, WasmEntrypoint,
    WasmInstanceHandle, WasmRuntimeEngine,
};
pub use ffi_guard::{
    export_array_to_c_abi, import_array_from_c_abi, with_locked_guest_bytes,
    write_locked_guest_bytes, ExportedArrowCArray, GuestBorrowGuard, MemoryGrowLock,
};
