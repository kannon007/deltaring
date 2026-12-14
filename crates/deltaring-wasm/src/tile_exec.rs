//! Canonical 64-row L1d-resident Wasm tile slab allocation, fuel metering, and zero-alloc readback.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, and zero system wall-clock reads.

#![forbid(unsafe_code)]

use arrow_array::{Array, Float64Array};
use deltaring_core::{DlqErrorCode, LazyDlqBuilder, DeltaBatch};

use crate::abi::{WasmError, WasmSandboxConfig, ALLOC_FUEL, CANONICAL_WASM_TILE_ROWS};
use crate::engine::{GuestBatchSlab, WasmEntrypoint, WasmInstanceHandle};
use crate::ffi_guard::{with_locked_guest_bytes, write_locked_guest_bytes};

/// Canonical guest slab size for `CANONICAL_WASM_TILE_ROWS` (`64 * 22 = 1,408` bytes, 8B-aligned).
pub(crate) const CANONICAL_SLAB_BYTES: usize = CANONICAL_WASM_TILE_ROWS * 22;

/// Computes deterministic per-tile fuel for `tile_rows` (`<= CANONICAL_WASM_TILE_ROWS`).
#[inline]
pub(crate) fn compute_tile_fuel(config: &WasmSandboxConfig, tile_rows: usize) -> u64 {
    config
        .base_fuel
        .saturating_add(config.fuel_per_row.saturating_mul(tile_rows as u64))
}

/// Allocates the canonical `1,408`-byte guest slab once per instance using `ALLOC_FUEL`.
pub(crate) fn ensure_canonical_slab(
    handle: &mut WasmInstanceHandle,
    min_rows: usize,
) -> Result<u32, WasmError> {
    if let Some(slab) = handle.slab {
        if slab.capacity >= min_rows {
            return Ok(slab.base_ptr);
        }
    }

    handle
        .store
        .set_fuel(ALLOC_FUEL)
        .map_err(|e| WasmError::EngineInit(format!("set_fuel failed: {e}")))?;

    let raw_ptr = handle
        .alloc_fn
        .call(&mut handle.store, CANONICAL_SLAB_BYTES as i32)
        .map_err(|e| WasmError::GuestTrap(format!("deltaring_alloc trapped: {e}")))?;

    if raw_ptr <= 0 || raw_ptr % 8 != 0 {
        return Err(WasmError::GuestAllocFailed {
            requested: CANONICAL_SLAB_BYTES,
            returned: raw_ptr,
        });
    }

    let ptr = raw_ptr as u32;
    let mem_size = handle.memory.data_size(&handle.store);
    let end = (ptr as usize)
        .checked_add(CANONICAL_SLAB_BYTES)
        .ok_or(WasmError::MemoryBounds {
            offset: ptr,
            len: CANONICAL_SLAB_BYTES,
            memory_size: mem_size,
        })?;
    if end > mem_size {
        return Err(WasmError::MemoryBounds {
            offset: ptr,
            len: CANONICAL_SLAB_BYTES,
            memory_size: mem_size,
        });
    }

    handle.slab = Some(GuestBatchSlab {
        base_ptr: ptr,
        capacity: CANONICAL_WASM_TILE_ROWS,
    });
    Ok(ptr)
}

/// Executes a single `<= 64`-row tile in the guest and appends results directly into `out_vals`
/// and `dlq` in one atomic locked pass (zero per-tile heap allocations).
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_tile_in_guest(
    handle: &mut WasmInstanceHandle,
    config: &WasmSandboxConfig,
    staging: &mut Vec<u8>,
    input: &Float64Array,
    batch: &DeltaBatch,
    tile_start: usize,
    tile_rows: usize,
    out_vals: &mut Vec<Option<f64>>,
    dlq: &mut LazyDlqBuilder,
) -> Result<(), WasmError> {
    debug_assert!(tile_rows > 0 && tile_rows <= CANONICAL_WASM_TILE_ROWS);

    let base_ptr = ensure_canonical_slab(handle, tile_rows)?;

    // Contiguous 8-byte-aligned tile slab: [in(8*n) | out(8*n) | z(4*n) | valid(n) | dlq_out(n)]
    let tile_bytes = (tile_rows * 22 + 7) & !7;
    staging.clear();
    staging.resize(tile_bytes, 0u8);

    let in_off = 0usize;
    let out_off = tile_rows * 8;
    let z_off = out_off + tile_rows * 8;
    let valid_off = z_off + tile_rows * 4;
    let dlq_off = valid_off + tile_rows;

    for r in 0..tile_rows {
        let global_r = tile_start + r;
        let val = if input.is_null(global_r) {
            0.0
        } else {
            input.value(global_r)
        };
        staging[in_off + r * 8..in_off + (r + 1) * 8].copy_from_slice(&val.to_le_bytes());
        let zw = batch.z_weight(global_r);
        staging[z_off + r * 4..z_off + (r + 1) * 4].copy_from_slice(&zw.to_le_bytes());
        staging[valid_off + r] = u8::from(batch.is_row_valid(global_r));
    }

    write_locked_guest_bytes(
        &mut handle.store,
        &handle.memory,
        &handle.lock,
        base_ptr,
        8,
        staging,
    )?;

    let tile_fuel = compute_tile_fuel(config, tile_rows);
    handle
        .store
        .set_fuel(tile_fuel)
        .map_err(|e| WasmError::EngineInit(format!("set_fuel failed: {e}")))?;

    let in_ptr = base_ptr as i32;
    let out_ptr = (base_ptr + out_off as u32) as i32;
    let z_ptr = (base_ptr + z_off as u32) as i32;
    let valid_ptr = (base_ptr + valid_off as u32) as i32;
    let dlq_ptr = (base_ptr + dlq_off as u32) as i32;

    let WasmEntrypoint::V1 { process_f64_fn } = &handle.entrypoint else {
        return Err(WasmError::AbiViolation(
            "expected ABI v1 entrypoint for deltaring_process_f64".to_string(),
        ));
    };
    let process_f64_fn = process_f64_fn.clone();

    let rc = process_f64_fn
        .call(
            &mut handle.store,
            (in_ptr, z_ptr, valid_ptr, out_ptr, dlq_ptr, tile_rows as i32),
        )
        .map_err(|e| WasmError::GuestTrap(format!("deltaring_process_f64 trapped: {e}")))?;
    if rc != 0 {
        return Err(WasmError::GuestTrap(format!(
            "deltaring_process_f64 returned non-zero status {rc}"
        )));
    }

    let read_start = base_ptr + out_off as u32;
    let read_len = tile_rows * 14; // out(8*n) + z(4*n) + valid(n) + dlq_out(n)
    with_locked_guest_bytes(
        &handle.store,
        &handle.memory,
        &handle.lock,
        read_start,
        read_len,
        8,
        |bytes| {
            let dlq_rel = tile_rows * 13;
            for r in 0..tile_rows {
                let global_r = tile_start + r;
                let mut buf = [0u8; 8];
                buf.copy_from_slice(&bytes[r * 8..(r + 1) * 8]);
                let val = f64::from_le_bytes(buf);
                let flag = bytes[dlq_rel + r];
                if !batch.is_row_valid(global_r) {
                    out_vals.push(None);
                } else if flag != 0 {
                    dlq.mark_dirty(global_r, DlqErrorCode::WasmTrap);
                    out_vals.push(None);
                } else if !val.is_finite() {
                    dlq.mark_dirty(global_r, DlqErrorCode::NonFiniteFloat);
                    out_vals.push(None);
                } else {
                    out_vals.push(Some(val));
                }
            }
        },
    )
}
