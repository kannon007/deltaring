//! Multi-column Arrow C ABI v2 canonical `<= 64`-row tile slab packing & guest invocation.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Calls mandatory `deltaring_reset_arena()` per tile, packs inputs directly into ONE reused
//! 8B-aligned slab, checks `base.checked_add(total_slab_bytes)` right after `deltaring_alloc`,
//! and commits per-tile DLQ / accumulators transactionally only after ALL output columns pass.

#![forbid(unsafe_code)]

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array,
    Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray,
};
use deltaring_core::{DeltaBatch, DlqErrorCode, LazyDlqBuilder};

use crate::abi::{WasmError, WasmSandboxConfig, ALLOC_FUEL, CANONICAL_WASM_TILE_ROWS};
use crate::abi_v2::{
    WasmArrowType, WasmBatchDescV2, WasmColumnDescV2, WasmColumnSpec, BATCH_DESC_V2_BYTES,
    COL_DESC_V2_BYTES, DEFAULT_OUT_VAR_BUF_CAP,
};
use crate::engine::{WasmEntrypoint, WasmInstanceHandle};
use crate::ffi_guard::{with_locked_guest_bytes, write_locked_guest_bytes};
use crate::tile_exec::compute_tile_fuel;
use crate::tile_readback_v2::{readback_column_into_accum, OutColAccum, OutColMark};

#[inline]
fn align8(n: usize) -> usize {
    (n + 7) & !7
}

/// Reusable scratch allocations shared across tiles & batches to eliminate per-tile heap churn.
#[derive(Default)]
pub(crate) struct TileScratchV2 {
    in_buf_offs: Vec<(usize, usize, usize, usize, usize)>,
    out_buf_offs: Vec<(usize, usize, usize, usize, usize)>,
    out_col_descs: Vec<WasmColumnDescV2>,
    tile_dlq: Vec<(usize, DlqErrorCode)>,
    saved_marks: Vec<OutColMark>,
    pub(crate) batch_readback_bytes: usize,
}

impl TileScratchV2 {
    pub(crate) fn reset_batch_readback(&mut self) {
        self.batch_readback_bytes = 0;
    }
}

/// Verifies `base + total_slab_bytes` neither overflows `u32` nor exceeds `max_memory_bytes`.
pub(crate) fn checked_slab_end(
    base: u32,
    total_slab_bytes: usize,
    max_memory_bytes: usize,
) -> Result<u32, WasmError> {
    let bounds_err = || WasmError::MemoryBounds { offset: base, len: total_slab_bytes, memory_size: max_memory_bytes };
    let slab_u32 = u32::try_from(total_slab_bytes).map_err(|_| bounds_err())?;
    let end = base.checked_add(slab_u32).ok_or_else(bounds_err)?;
    if (end as usize) > max_memory_bytes { return Err(bounds_err()); }
    Ok(end)
}

fn measure_var_data_bytes(arr: &ArrayRef, start: usize, len: usize) -> Result<usize, WasmError> {
    let mut total = 0usize;
    for r in 0..len {
        if arr.is_null(start + r) { continue; }
        let b = extract_var_bytes(arr, start + r)?;
        if b.len() > 12 {
            total = total.checked_add(b.len()).ok_or_else(|| WasmError::AbiViolation("ABI v2 varlen input data_buf overflow".into()))?;
        }
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
fn pack_input_column_into_slab(
    arr: &ArrayRef,
    ty: WasmArrowType,
    start: usize,
    len: usize,
    null_bm: &mut [u8],
    values: &mut [u8],
    data_buf: &mut [u8],
) -> Result<(), WasmError> {
    for r in 0..len {
        if arr.is_valid(start + r) {
            null_bm[r >> 3] |= 1u8 << (r & 7);
        }
    }
    match ty {
        WasmArrowType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().expect("i64");
            for r in 0..len {
                let v = if a.is_valid(start + r) { a.value(start + r) } else { 0 };
                values[r * 8..(r + 1) * 8].copy_from_slice(&v.to_le_bytes());
            }
        }
        WasmArrowType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().expect("f64");
            for r in 0..len {
                let v = if a.is_valid(start + r) { a.value(start + r) } else { 0.0 };
                values[r * 8..(r + 1) * 8].copy_from_slice(&v.to_le_bytes());
            }
        }
        WasmArrowType::Decimal128 { .. } => {
            let a = arr.as_any().downcast_ref::<Decimal128Array>().expect("dec");
            for r in 0..len {
                let v = if a.is_valid(start + r) { a.value(start + r) } else { 0 };
                values[r * 16..(r + 1) * 16].copy_from_slice(&v.to_le_bytes());
            }
        }
        WasmArrowType::TimestampMicros => {
            let a = arr.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts");
            for r in 0..len {
                let v = if a.is_valid(start + r) { a.value(start + r) } else { 0 };
                values[r * 8..(r + 1) * 8].copy_from_slice(&v.to_le_bytes());
            }
        }
        WasmArrowType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().expect("bool");
            for r in 0..len {
                if a.is_valid(start + r) && a.value(start + r) {
                    values[r >> 3] |= 1u8 << (r & 7);
                }
            }
        }
        WasmArrowType::Utf8View | WasmArrowType::BinaryView => {
            let mut db_pos = 0usize;
            for r in 0..len {
                let bytes: &[u8] = if arr.is_null(start + r) { &[] } else { extract_var_bytes(arr, start + r)? };
                let view = pack_byte_view_into_slice(bytes, data_buf, &mut db_pos)?;
                values[r * 16..(r + 1) * 16].copy_from_slice(&view.to_le_bytes());
            }
        }
    }
    Ok(())
}

fn extract_var_bytes(arr: &ArrayRef, r: usize) -> Result<&[u8], WasmError> {
    if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() { return Ok(a.value(r).as_bytes()); }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() { return Ok(a.value(r).as_bytes()); }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() { return Ok(a.value(r).as_bytes()); }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() { return Ok(a.value(r)); }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() { return Ok(a.value(r)); }
    if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() { return Ok(a.value(r)); }
    Err(WasmError::AbiViolation(format!("unexpected varlen column type {:?}", arr.data_type())))
}

fn pack_byte_view_into_slice(
    bytes: &[u8],
    data_buf: &mut [u8],
    db_pos: &mut usize,
) -> Result<u128, WasmError> {
    let len = u32::try_from(bytes.len()).map_err(|_| WasmError::AbiViolation("ByteView exceeds u32".into()))?;
    let mut raw = [0u8; 16];
    raw[0..4].copy_from_slice(&len.to_le_bytes());
    if bytes.len() <= 12 {
        raw[4..4 + bytes.len()].copy_from_slice(bytes);
    } else {
        let off = u32::try_from(*db_pos).map_err(|_| WasmError::AbiViolation("data_buf exceeds u32".into()))?;
        raw[4..8].copy_from_slice(&bytes[0..4]);
        raw[8..12].copy_from_slice(&0u32.to_le_bytes());
        raw[12..16].copy_from_slice(&off.to_le_bytes());
        data_buf[*db_pos..*db_pos + bytes.len()].copy_from_slice(bytes);
        *db_pos += bytes.len();
    }
    Ok(u128::from_le_bytes(raw))
}

fn dlq_code_from_u8(code: u8) -> DlqErrorCode {
    match code {
        1 => DlqErrorCode::ParseError,
        2 => DlqErrorCode::CastOrNumericOverflow,
        3 => DlqErrorCode::NonFiniteFloat,
        4 => DlqErrorCode::ConstraintViolation,
        5 => DlqErrorCode::MalformedPayload,
        _ => DlqErrorCode::WasmTrap,
    }
}

/// Executes ONE canonical `<= 64`-row multi-column tile in Wasm ABI v2, committing output columns
/// and per-row DLQ flags transactionally ONLY after every output column passes safe readback.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_tile_v2(
    handle: &mut WasmInstanceHandle,
    config: &WasmSandboxConfig,
    staging: &mut Vec<u8>,
    scratch: &mut TileScratchV2,
    in_cols: &[(ArrayRef, WasmArrowType)],
    out_specs: &[WasmColumnSpec],
    batch: &DeltaBatch,
    tile_start: usize,
    tile_rows: usize,
    accums: &mut [OutColAccum],
    dlq: &mut LazyDlqBuilder,
) -> Result<(), WasmError> {
    debug_assert!(tile_rows > 0 && tile_rows <= CANONICAL_WASM_TILE_ROWS);
    let WasmEntrypoint::V2 { reset_arena_fn, process_batch_v2_fn } = &handle.entrypoint else {
        return Err(WasmError::AbiViolation("expected ABI v2 entrypoint".into()));
    };
    let (reset_arena_fn, process_batch_v2_fn) = (reset_arena_fn.clone(), process_batch_v2_fn.clone());

    // 1. Mandatory per-tile arena reset (zero OOM across unbounded streaming tiles).
    handle.store.set_fuel(ALLOC_FUEL).map_err(|e| WasmError::EngineInit(format!("set_fuel: {e}")))?;
    reset_arena_fn.call(&mut handle.store, ()).map_err(|e| WasmError::GuestTrap(format!("deltaring_reset_arena trapped: {e}")))?;

    // 2. Measure exact slab layout (zero per-column heap Vec allocs) and allocate ONE contiguous slab.
    let bm_len = tile_rows.div_ceil(8);
    let mut off = 0usize;
    let alloc_seg = |off: &mut usize, sz: usize| -> usize { let p = align8(*off); *off = align8(p + sz); p };

    let in_desc_off = alloc_seg(&mut off, BATCH_DESC_V2_BYTES);
    let in_cols_off = alloc_seg(&mut off, in_cols.len() * COL_DESC_V2_BYTES);
    scratch.in_buf_offs.clear();
    for (arr, ty) in in_cols {
        let nb = alloc_seg(&mut off, bm_len);
        let vlen = ty.values_bytes_for_rows(tile_rows);
        let vl = alloc_seg(&mut off, vlen);
        let dlen = if ty.is_var_view() { measure_var_data_bytes(arr, tile_start, tile_rows)? } else { 0 };
        let db = if dlen > 0 { alloc_seg(&mut off, dlen) } else { 0 };
        scratch.in_buf_offs.push((nb, vl, vlen, db, dlen));
    }

    let out_desc_off = alloc_seg(&mut off, BATCH_DESC_V2_BYTES);
    let out_cols_off = alloc_seg(&mut off, out_specs.len() * COL_DESC_V2_BYTES);
    scratch.out_buf_offs.clear();
    for spec in out_specs {
        let nb = alloc_seg(&mut off, bm_len);
        let vlen = spec.data_type.values_bytes_for_rows(tile_rows);
        let vl = alloc_seg(&mut off, vlen);
        let db_cap = if spec.data_type.is_var_view() { DEFAULT_OUT_VAR_BUF_CAP } else { 0 };
        let db = if db_cap > 0 { alloc_seg(&mut off, db_cap) } else { 0 };
        scratch.out_buf_offs.push((nb, vl, vlen, db, db_cap));
    }

    let z_off = alloc_seg(&mut off, tile_rows * 4);
    let valid_bm_off = alloc_seg(&mut off, bm_len);
    let dlq_bm_off = alloc_seg(&mut off, bm_len);
    let dlq_codes_off = alloc_seg(&mut off, tile_rows);
    let total_slab_bytes = align8(off);
    let req_i32 = i32::try_from(total_slab_bytes)
        .ok()
        .filter(|_| total_slab_bytes <= config.max_memory_bytes)
        .ok_or(WasmError::GuestAllocFailed { requested: total_slab_bytes, returned: 0 })?;

    // 3. Allocate ONE contiguous slab via `deltaring_alloc` and validate `base + total_slab_bytes`.
    handle.store.set_fuel(ALLOC_FUEL).map_err(|e| WasmError::EngineInit(format!("set_fuel: {e}")))?;
    let raw_ptr = handle.alloc_fn.call(&mut handle.store, req_i32)
        .map_err(|e| WasmError::GuestTrap(format!("deltaring_alloc trapped: {e}")))?;
    if raw_ptr <= 0 || raw_ptr % 8 != 0 {
        return Err(WasmError::GuestAllocFailed { requested: total_slab_bytes, returned: raw_ptr });
    }
    let base = raw_ptr as u32;
    let _slab_end = checked_slab_end(base, total_slab_bytes, config.max_memory_bytes)?;

    staging.clear();
    staging.resize(total_slab_bytes, 0u8);
    WasmBatchDescV2 {
        num_rows: tile_rows as u32, num_cols: in_cols.len() as u32,
        cols_ptr: base + in_cols_off as u32, z_weights_ptr: base + z_off as u32,
        in_valid_bitmap_ptr: base + valid_bm_off as u32, out_dlq_bitmap_ptr: base + dlq_bm_off as u32,
        out_dlq_codes_ptr: base + dlq_codes_off as u32, flags: 0,
    }.encode_le(&mut staging[in_desc_off..in_desc_off + BATCH_DESC_V2_BYTES]);

    for (i, ((arr, ty), &(nb, vl, vlen, db, dlen))) in in_cols.iter().zip(&scratch.in_buf_offs).enumerate() {
        let (tag, p0, p1) = ty.wire_tag_params();
        let d_off = in_cols_off + i * COL_DESC_V2_BYTES;
        WasmColumnDescV2 {
            type_tag: tag, param0: p0, param1: p1, _pad: 0,
            null_bitmap_ptr: base + nb as u32, values_ptr: base + vl as u32, values_len: vlen as u32,
            data_buf_ptr: if dlen == 0 { 0 } else { base + db as u32 },
            data_buf_len: dlen as u32, data_buf_cap: dlen as u32, _reserved: 0,
        }.encode_le(&mut staging[d_off..d_off + COL_DESC_V2_BYTES]);
        // Non-overlapping slab segments laid out sequentially: nb < vl <= db.
        let (left, right) = staging.split_at_mut(vl);
        let null_slice = &mut left[nb..nb + bm_len];
        if dlen == 0 {
            pack_input_column_into_slab(arr, *ty, tile_start, tile_rows, null_slice, &mut right[..vlen], &mut [])?;
        } else {
            let (val_part, db_part) = right.split_at_mut(db - vl);
            pack_input_column_into_slab(arr, *ty, tile_start, tile_rows, null_slice, &mut val_part[..vlen], &mut db_part[..dlen])?;
        }
    }

    WasmBatchDescV2 {
        num_rows: tile_rows as u32, num_cols: out_specs.len() as u32,
        cols_ptr: base + out_cols_off as u32, z_weights_ptr: base + z_off as u32,
        in_valid_bitmap_ptr: base + valid_bm_off as u32, out_dlq_bitmap_ptr: base + dlq_bm_off as u32,
        out_dlq_codes_ptr: base + dlq_codes_off as u32, flags: 0,
    }.encode_le(&mut staging[out_desc_off..out_desc_off + BATCH_DESC_V2_BYTES]);

    for (i, (spec, &(nb, vl, vlen, db, db_cap))) in out_specs.iter().zip(&scratch.out_buf_offs).enumerate() {
        let (tag, p0, p1) = spec.data_type.wire_tag_params();
        let d_off = out_cols_off + i * COL_DESC_V2_BYTES;
        WasmColumnDescV2 {
            type_tag: tag, param0: p0, param1: p1, _pad: 0,
            null_bitmap_ptr: base + nb as u32, values_ptr: base + vl as u32, values_len: vlen as u32,
            data_buf_ptr: if db_cap > 0 { base + db as u32 } else { 0 },
            data_buf_len: 0, data_buf_cap: db_cap as u32, _reserved: 0,
        }.encode_le(&mut staging[d_off..d_off + COL_DESC_V2_BYTES]);
        for r in 0..tile_rows { staging[nb + (r >> 3)] |= 1u8 << (r & 7); }
    }

    for r in 0..tile_rows {
        let gr = tile_start + r;
        staging[z_off + r * 4..z_off + (r + 1) * 4].copy_from_slice(&batch.z_weight(gr).to_le_bytes());
        if batch.is_row_valid(gr) { staging[valid_bm_off + (r >> 3)] |= 1u8 << (r & 7); }
    }

    write_locked_guest_bytes(&mut handle.store, &handle.memory, &handle.lock, base, 8, staging)?;

    // 4. Execute guest under deterministic fuel.
    handle.store.set_fuel(compute_tile_fuel(config, tile_rows)).map_err(|e| WasmError::EngineInit(format!("set_fuel: {e}")))?;
    let rc = process_batch_v2_fn
        .call(&mut handle.store, ((base + in_desc_off as u32) as i32, (base + out_desc_off as u32) as i32))
        .map_err(|e| WasmError::GuestTrap(format!("deltaring_process_batch_v2 trapped: {e}")))?;
    if rc != 0 {
        return Err(WasmError::GuestTrap(format!("deltaring_process_batch_v2 returned non-zero status {rc}")));
    }

    // 5. Transactional locked readback (stage DLQ & snapshot accum marks before committing).
    let out_desc = with_locked_guest_bytes(
        &handle.store, &handle.memory, &handle.lock, base + out_desc_off as u32, BATCH_DESC_V2_BYTES, 8,
        WasmBatchDescV2::decode_le,
    )??;
    if out_desc.num_rows != tile_rows as u32 || out_desc.num_cols != out_specs.len() as u32 {
        return Err(WasmError::AbiViolation(format!(
            "ABI v2 output shape mismatch: got ({}, {}), expected ({}, {})",
            out_desc.num_rows, out_desc.num_cols, tile_rows, out_specs.len()
        )));
    }
    let mut dlq_bm = [0u8; 8];
    with_locked_guest_bytes(&handle.store, &handle.memory, &handle.lock, out_desc.out_dlq_bitmap_ptr, bm_len, 1, |s| dlq_bm[..bm_len].copy_from_slice(s))?;
    let mut dlq_codes = [0u8; CANONICAL_WASM_TILE_ROWS];
    if out_desc.out_dlq_codes_ptr != 0 {
        with_locked_guest_bytes(&handle.store, &handle.memory, &handle.lock, out_desc.out_dlq_codes_ptr, tile_rows, 1, |s| dlq_codes[..tile_rows].copy_from_slice(s))?;
    }

    scratch.tile_dlq.clear();
    let mut row_is_dlq = [false; CANONICAL_WASM_TILE_ROWS];
    for r in 0..tile_rows {
        let gr = tile_start + r;
        if !batch.is_row_valid(gr) {
            row_is_dlq[r] = true;
        } else if (dlq_bm[r >> 3] & (1u8 << (r & 7))) != 0 {
            row_is_dlq[r] = true;
            scratch.tile_dlq.push((gr, dlq_code_from_u8(dlq_codes[r])));
        }
    }

    scratch.out_col_descs.clear();
    with_locked_guest_bytes(
        &handle.store, &handle.memory, &handle.lock, out_desc.cols_ptr,
        out_specs.len() * COL_DESC_V2_BYTES, 4,
        |bytes| -> Result<(), WasmError> {
            for i in 0..out_specs.len() {
                scratch.out_col_descs.push(WasmColumnDescV2::decode_le(
                    &bytes[i * COL_DESC_V2_BYTES..(i + 1) * COL_DESC_V2_BYTES],
                )?);
            }
            Ok(())
        },
    )??;

    let saved_readback_bytes = scratch.batch_readback_bytes;
    scratch.saved_marks.clear();
    scratch.saved_marks.extend(accums.iter().map(OutColAccum::mark));
    for ((spec, col_d), acc) in out_specs.iter().zip(&scratch.out_col_descs).zip(accums.iter_mut()) {
        if let Err(err) = readback_column_into_accum(
            handle, config, spec, col_d, tile_start, tile_rows, &row_is_dlq[..tile_rows], batch,
            &mut scratch.tile_dlq, &mut scratch.batch_readback_bytes, acc,
        ) {
            for (a, &mark) in accums.iter_mut().zip(&scratch.saved_marks) {
                a.rollback_to(mark);
            }
            scratch.batch_readback_bytes = saved_readback_bytes;
            scratch.tile_dlq.clear();
            return Err(err);
        }
    }
    for &(gr, code) in &scratch.tile_dlq {
        dlq.mark_dirty(gr, code);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_slab_end_rejects_u32_overflow_and_max_memory_exceed() {
        assert!(matches!(
            checked_slab_end(u32::MAX - 16, 64, usize::MAX),
            Err(WasmError::MemoryBounds { .. })
        ));
        assert!(matches!(
            checked_slab_end(1024, 2048, 2048),
            Err(WasmError::MemoryBounds { .. })
        ));
        assert_eq!(checked_slab_end(1024, 512, 4096).unwrap(), 1536);
    }
}
