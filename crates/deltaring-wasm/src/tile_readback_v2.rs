//! Safe `#![forbid(unsafe_code)]` Arrow C ABI v2 output column accumulators & locked guest readback.
//!
//! Validates every guest output descriptor (`values_len`, `data_buf_len`, `buf_idx == 0`, bounds,
//! per-row UTF-8 for `Utf8View`) under `MemoryGrowLock` and builds final Arrow columns via safe
//! `StringViewArray::try_new` / `BinaryViewArray::try_new` across multi-tile batches.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::types::{Decimal128Type, DecimalType};
use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_buffer::{Buffer, NullBuffer, ScalarBuffer};
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::abi::{WasmError, WasmSandboxConfig, CANONICAL_WASM_TILE_ROWS};
use crate::abi_v2::{WasmArrowType, WasmColumnDescV2, WasmColumnSpec};
use crate::engine::WasmInstanceHandle;
use crate::ffi_guard::with_locked_guest_bytes;

const MAX_VAR_VIEW_BUF_BYTES: usize = 64 * 1024 * 1024;

/// Transactional checkpoint into an [`OutColAccum`] so partial tile readback failures roll back cleanly.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OutColMark {
    rows: usize,
    buffers: usize,
    active_bytes: usize,
}

/// Multi-tile typed output column accumulator (zero `arrow-select` concat needed).
pub(crate) enum OutColAccum {
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Decimal128 { precision: u8, scale: i8, vals: Vec<Option<i128>> },
    TimestampMicros(Vec<Option<i64>>),
    Boolean(Vec<Option<bool>>),
    VarView {
        is_utf8: bool,
        views: Vec<u128>,
        valids: Vec<bool>,
        buffers: Vec<Buffer>,
        active_buf: Vec<u8>,
    },
}

impl OutColAccum {
    pub(crate) fn new(ty: WasmArrowType, cap: usize) -> Self {
        match ty {
            WasmArrowType::Int64 => Self::Int64(Vec::with_capacity(cap)),
            WasmArrowType::Float64 => Self::Float64(Vec::with_capacity(cap)),
            WasmArrowType::Decimal128 { precision, scale } => {
                Self::Decimal128 { precision, scale, vals: Vec::with_capacity(cap) }
            }
            WasmArrowType::TimestampMicros => Self::TimestampMicros(Vec::with_capacity(cap)),
            WasmArrowType::Boolean => Self::Boolean(Vec::with_capacity(cap)),
            WasmArrowType::Utf8View => Self::VarView {
                is_utf8: true,
                views: Vec::with_capacity(cap),
                valids: Vec::with_capacity(cap),
                buffers: Vec::new(),
                active_buf: Vec::new(),
            },
            WasmArrowType::BinaryView => Self::VarView {
                is_utf8: false,
                views: Vec::with_capacity(cap),
                valids: Vec::with_capacity(cap),
                buffers: Vec::new(),
                active_buf: Vec::new(),
            },
        }
    }

    pub(crate) fn mark(&self) -> OutColMark {
        match self {
            Self::Int64(v) | Self::TimestampMicros(v) => OutColMark { rows: v.len(), buffers: 0, active_bytes: 0 },
            Self::Float64(v) => OutColMark { rows: v.len(), buffers: 0, active_bytes: 0 },
            Self::Decimal128 { vals, .. } => OutColMark { rows: vals.len(), buffers: 0, active_bytes: 0 },
            Self::Boolean(v) => OutColMark { rows: v.len(), buffers: 0, active_bytes: 0 },
            Self::VarView { views, buffers, active_buf, .. } => OutColMark {
                rows: views.len(),
                buffers: buffers.len(),
                active_bytes: active_buf.len(),
            },
        }
    }

    pub(crate) fn rollback_to(&mut self, mark: OutColMark) {
        match self {
            Self::Int64(v) | Self::TimestampMicros(v) => v.truncate(mark.rows),
            Self::Float64(v) => v.truncate(mark.rows),
            Self::Decimal128 { vals, .. } => vals.truncate(mark.rows),
            Self::Boolean(v) => v.truncate(mark.rows),
            Self::VarView { views, valids, buffers, active_buf, .. } => {
                views.truncate(mark.rows);
                valids.truncate(mark.rows);
                if buffers.len() > mark.buffers {
                    // Prior active_buf was spilled into `buffers[mark.buffers]` during the rolled-back tile.
                    active_buf.clear();
                    active_buf.extend_from_slice(&buffers[mark.buffers].as_slice()[..mark.active_bytes]);
                    buffers.truncate(mark.buffers);
                } else {
                    active_buf.truncate(mark.active_bytes);
                }
            }
        }
    }

    pub(crate) fn push_nulls(&mut self, n: usize) {
        match self {
            Self::Int64(v) | Self::TimestampMicros(v) => v.extend(std::iter::repeat_n(None, n)),
            Self::Float64(v) => v.extend(std::iter::repeat_n(None, n)),
            Self::Decimal128 { vals, .. } => vals.extend(std::iter::repeat_n(None, n)),
            Self::Boolean(v) => v.extend(std::iter::repeat_n(None, n)),
            Self::VarView { views, valids, .. } => {
                views.extend(std::iter::repeat_n(0u128, n));
                valids.extend(std::iter::repeat_n(false, n));
            }
        }
    }

    pub(crate) fn truncate_to(&mut self, len: usize) {
        match self {
            Self::Int64(v) | Self::TimestampMicros(v) => v.truncate(len),
            Self::Float64(v) => v.truncate(len),
            Self::Decimal128 { vals, .. } => vals.truncate(len),
            Self::Boolean(v) => v.truncate(len),
            Self::VarView { views, valids, .. } => {
                views.truncate(len);
                valids.truncate(len);
            }
        }
    }

    pub(crate) fn finish(self) -> Result<ArrayRef, WasmError> {
        Ok(match self {
            Self::Int64(v) => Arc::new(Int64Array::from(v)),
            Self::Float64(v) => Arc::new(Float64Array::from(v)),
            Self::Decimal128 { precision, scale, vals } => Arc::new(
                Decimal128Array::from(vals)
                    .with_precision_and_scale(precision, scale)
                    .map_err(WasmError::ArrowFfi)?,
            ),
            Self::TimestampMicros(v) => Arc::new(TimestampMicrosecondArray::from(v)),
            Self::Boolean(v) => Arc::new(BooleanArray::from(v)),
            Self::VarView { is_utf8, views, valids, mut buffers, active_buf } => {
                if !active_buf.is_empty() {
                    buffers.push(Buffer::from_vec(active_buf));
                }
                let nulls = Some(NullBuffer::from(valids));
                if is_utf8 {
                    Arc::new(StringViewArray::try_new(ScalarBuffer::from(views), buffers, nulls)?)
                } else {
                    Arc::new(BinaryViewArray::try_new(ScalarBuffer::from(views), buffers, nulls)?)
                }
            }
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn readback_var_view_slice(
    guest_data: &[u8],
    val_bytes: &[u8],
    null_bm: &[u8; 8],
    tile_start: usize,
    tile_rows: usize,
    row_is_dlq: &[bool],
    batch: &DeltaBatch,
    is_utf8: bool,
    max_buf_bytes: usize,
    batch_readback_bytes: &mut usize,
    max_readback_bytes: usize,
    views: &mut Vec<u128>,
    valids: &mut Vec<bool>,
    buffers: &mut Vec<Buffer>,
    active_buf: &mut Vec<u8>,
    tile_dlq: &mut Vec<(usize, DlqErrorCode)>,
) -> Result<(), WasmError> {
    let mut tile_views = [0u128; CANONICAL_WASM_TILE_ROWS];
    let mut tile_valids = [false; CANONICAL_WASM_TILE_ROWS];
    let mut staged_bytes = *batch_readback_bytes;

    for r in 0..tile_rows {
        let is_valid = !row_is_dlq[r] && ((null_bm[r >> 3] & (1u8 << (r & 7))) != 0);
        if !is_valid {
            continue;
        }
        let mut raw: [u8; 16] = val_bytes[r * 16..(r + 1) * 16].try_into().expect("16B");
        let slen = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
        if slen <= 12 {
            if raw[4 + slen..16].iter().any(|&b| b != 0) {
                return Err(WasmError::AbiViolation(
                    "ABI v2 inline ByteView has non-zero trailing padding".into(),
                ));
            }
            if is_utf8 && std::str::from_utf8(&raw[4..4 + slen]).is_err() {
                if batch.is_row_valid(tile_start + r) {
                    tile_dlq.push((tile_start + r, DlqErrorCode::ParseError));
                }
            } else {
                tile_views[r] = u128::from_le_bytes(raw);
                tile_valids[r] = true;
            }
            continue;
        }
        let buf_idx = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
        let off = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
        if buf_idx != 0 || off.checked_add(slen).is_none_or(|end| end > guest_data.len()) {
            return Err(WasmError::MemoryBounds {
                offset: off as u32, len: slen, memory_size: guest_data.len(),
            });
        }
        let slice = &guest_data[off..off + slen];
        if raw[4..8] != slice[0..4] {
            return Err(WasmError::AbiViolation(
                "ABI v2 ByteView prefix mismatch against data_buf".into(),
            ));
        }
        if is_utf8 && std::str::from_utf8(slice).is_err() {
            if batch.is_row_valid(tile_start + r) {
                tile_dlq.push((tile_start + r, DlqErrorCode::ParseError));
            }
            continue;
        }
        staged_bytes = staged_bytes
            .checked_add(slen)
            .filter(|&n| n <= max_readback_bytes)
            .ok_or(WasmError::MemoryBounds {
                offset: off as u32, len: slen, memory_size: max_readback_bytes,
            })?;
        if !active_buf.is_empty() && active_buf.len().saturating_add(slen) > max_buf_bytes {
            buffers.push(Buffer::from_vec(std::mem::take(active_buf)));
        }
        let target_buf_idx = u32::try_from(buffers.len())
            .map_err(|_| WasmError::AbiViolation("too many tile data buffers".into()))?;
        let new_off = u32::try_from(active_buf.len())
            .map_err(|_| WasmError::AbiViolation("var view buffer offset exceeds u32".into()))?;
        active_buf.extend_from_slice(slice);
        raw[8..12].copy_from_slice(&target_buf_idx.to_le_bytes());
        raw[12..16].copy_from_slice(&new_off.to_le_bytes());
        tile_views[r] = u128::from_le_bytes(raw);
        tile_valids[r] = true;
    }
    *batch_readback_bytes = staged_bytes;
    views.extend_from_slice(&tile_views[..tile_rows]);
    valids.extend_from_slice(&tile_valids[..tile_rows]);
    Ok(())
}

/// Validates and appends one ABI v2 output column for a tile into `acc`, staging per-row DLQ marks
/// into `tile_dlq` so callers commit atomically only after ALL output columns succeed.
#[allow(clippy::too_many_arguments)]
pub(crate) fn readback_column_into_accum(
    handle: &WasmInstanceHandle,
    config: &WasmSandboxConfig,
    spec: &WasmColumnSpec,
    desc: &WasmColumnDescV2,
    tile_start: usize,
    tile_rows: usize,
    row_is_dlq: &[bool],
    batch: &DeltaBatch,
    tile_dlq: &mut Vec<(usize, DlqErrorCode)>,
    batch_readback_bytes: &mut usize,
    acc: &mut OutColAccum,
) -> Result<(), WasmError> {
    let expected_sig = spec.data_type.wire_tag_params();
    let actual_sig = (desc.type_tag, desc.param0, desc.param1);
    if actual_sig != expected_sig {
        return Err(WasmError::AbiViolation(format!(
            "output column '{}' type descriptor mismatch: expected {:?}, got {:?}",
            spec.name, expected_sig, actual_sig
        )));
    }
    let vlen = desc.values_len as usize;
    let dlen = desc.data_buf_len as usize;
    if vlen > config.max_memory_bytes || dlen > config.max_memory_bytes {
        return Err(WasmError::MemoryBounds {
            offset: desc.values_ptr,
            len: vlen.max(dlen),
            memory_size: config.max_memory_bytes,
        });
    }
    let expected_vlen = spec.data_type.values_bytes_for_rows(tile_rows);
    if vlen < expected_vlen {
        return Err(WasmError::AbiViolation(format!(
            "output column '{}' values_len {} < expected {}", spec.name, vlen, expected_vlen
        )));
    }
    let bm_len = tile_rows.div_ceil(8);
    let mut null_bm = [0xFFu8; 8];
    if desc.null_bitmap_ptr != 0 {
        with_locked_guest_bytes(
            &handle.store, &handle.memory, &handle.lock, desc.null_bitmap_ptr, bm_len, 1,
            |s| null_bm[..bm_len].copy_from_slice(s),
        )?;
    }
    let mut val_buf = [0u8; CANONICAL_WASM_TILE_ROWS * 16];
    let val_bytes = &mut val_buf[..expected_vlen];
    with_locked_guest_bytes(
        &handle.store, &handle.memory, &handle.lock, desc.values_ptr, expected_vlen, 1,
        |s| val_bytes.copy_from_slice(s),
    )?;

    let valid_at = |r: usize| !row_is_dlq[r] && ((null_bm[r >> 3] & (1u8 << (r & 7))) != 0);

    match acc {
        OutColAccum::Int64(out) | OutColAccum::TimestampMicros(out) => {
            for r in 0..tile_rows {
                out.push(valid_at(r).then(|| {
                    i64::from_le_bytes(val_bytes[r * 8..(r + 1) * 8].try_into().expect("8B"))
                }));
            }
        }
        OutColAccum::Float64(out) => {
            for r in 0..tile_rows {
                if !valid_at(r) {
                    out.push(None);
                    continue;
                }
                let v = f64::from_le_bytes(val_bytes[r * 8..(r + 1) * 8].try_into().expect("8B"));
                if !v.is_finite() {
                    if batch.is_row_valid(tile_start + r) {
                        tile_dlq.push((tile_start + r, DlqErrorCode::NonFiniteFloat));
                    }
                    out.push(None);
                } else {
                    out.push(Some(v));
                }
            }
        }
        OutColAccum::Decimal128 { precision, scale, vals } => {
            for r in 0..tile_rows {
                if !valid_at(r) {
                    vals.push(None);
                    continue;
                }
                let v = i128::from_le_bytes(val_bytes[r * 16..(r + 1) * 16].try_into().expect("16B"));
                if Decimal128Type::validate_decimal_precision(v, *precision, *scale).is_err() {
                    if batch.is_row_valid(tile_start + r) {
                        tile_dlq.push((tile_start + r, DlqErrorCode::CastOrNumericOverflow));
                    }
                    vals.push(None);
                } else {
                    vals.push(Some(v));
                }
            }
        }
        OutColAccum::Boolean(out) => {
            for r in 0..tile_rows {
                out.push(valid_at(r).then(|| (val_bytes[r >> 3] & (1u8 << (r & 7))) != 0));
            }
        }
        OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } => {
            if dlen > 0 {
                with_locked_guest_bytes(
                    &handle.store, &handle.memory, &handle.lock, desc.data_buf_ptr, dlen, 1,
                    |guest_data| {
                        readback_var_view_slice(
                            guest_data, val_bytes, &null_bm, tile_start, tile_rows, row_is_dlq,
                            batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, batch_readback_bytes,
                            config.max_memory_bytes, views, valids, buffers, active_buf, tile_dlq,
                        )
                    },
                )??;
            } else {
                readback_var_view_slice(
                    &[], val_bytes, &null_bm, tile_start, tile_rows, row_is_dlq,
                    batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, batch_readback_bytes,
                    config.max_memory_bytes, views, valids, buffers, active_buf, tile_dlq,
                )?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::FrameEnvelope;

    fn mk_dummy_batch(rows: usize) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![0i64; rows]))]).unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rows as u32), rb, None, None).unwrap()
    }

    fn encode_long_view(payload: &[u8], offset: u32) -> [u8; 16] {
        assert!(payload.len() > 12);
        let mut raw = [0u8; 16];
        raw[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        raw[4..8].copy_from_slice(&payload[0..4]);
        raw[8..12].copy_from_slice(&0u32.to_le_bytes());
        raw[12..16].copy_from_slice(&offset.to_le_bytes());
        raw
    }

    #[test]
    fn var_view_rollback_restores_spilled_active_buffer_without_corruption() {
        let batch = mk_dummy_batch(4);
        let mut acc = OutColAccum::new(WasmArrowType::Utf8View, 4);
        let mut tile_dlq = Vec::new();
        let null_bm = [0xFFu8; 8];
        let row_is_dlq = [false; 1];

        let s0 = b"tile_zero_prior_payload_0001";
        let s1 = b"tile_one_spilling_payload_99";
        let s2 = b"tile_two_after_rollback_0002";
        // Small cap so tile 0 (28B) fits, tile 1 (28B) forces spill (28+28 > 40).
        let cap = 40usize;
        let mut batch_bytes = 0usize;
        let max_batch_bytes = 1024usize;

        // Tile 0 succeeds, writing s0 into active_buf (buffer index 0).
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                s0, &encode_long_view(s0, 0), &null_bm, 0, 1, &row_is_dlq, &batch,
                *is_utf8, cap, &mut batch_bytes, max_batch_bytes, views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(buffers.len(), 0);
            assert_eq!(active_buf.as_slice(), s0);
            assert_eq!(batch_bytes, s0.len());
        }

        // Snapshot mark before tile 1, then tile 1 spills active_buf into buffers[0] and writes s1.
        let mark = acc.mark();
        let saved_bytes = batch_bytes;
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                s1, &encode_long_view(s1, 0), &null_bm, 1, 1, &row_is_dlq, &batch,
                *is_utf8, cap, &mut batch_bytes, max_batch_bytes, views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(buffers.len(), 1, "tile 1 must have spilled tile 0's active_buf");
            assert_eq!(active_buf.as_slice(), s1);
        }

        // Simulate sibling column readback failure -> rollback_to(mark) + restore counter + isolate trapped tile with null.
        acc.rollback_to(mark);
        batch_bytes = saved_bytes;
        acc.push_nulls(1);

        // Tile 2 writes s2; because active_buf was restored to s0 (28B), tile 2 (28B) spills s0 cleanly to buffers[0]!
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            assert_eq!(buffers.len(), 0);
            assert_eq!(active_buf.as_slice(), s0, "rollback_to must restore spilled active_buf bytes");
            readback_var_view_slice(
                s2, &encode_long_view(s2, 0), &null_bm, 2, 1, &row_is_dlq, &batch,
                *is_utf8, cap, &mut batch_bytes, max_batch_bytes, views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
        }

        // Also verify rollback when buffers already has a frozen buffer before the rolled-back spill.
        let mark2 = acc.mark();
        let saved_bytes2 = batch_bytes;
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                s1, &encode_long_view(s1, 0), &null_bm, 3, 1, &row_is_dlq, &batch,
                *is_utf8, cap, &mut batch_bytes, max_batch_bytes, views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(buffers.len(), 2);
        }
        acc.rollback_to(mark2);
        batch_bytes = saved_bytes2;
        acc.push_nulls(1);
        assert_eq!(batch_bytes, s0.len() + s2.len());

        let arr = acc.finish().expect("StringViewArray::try_new must pass with intact buffers");
        let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(sv.len(), 4);
        assert_eq!(sv.value(0), std::str::from_utf8(s0).unwrap());
        assert!(sv.is_null(1));
        assert_eq!(sv.value(2), std::str::from_utf8(s2).unwrap());
        assert!(sv.is_null(3));
    }

    #[test]
    fn var_view_compacts_sparse_guest_buffer_and_enforces_cumulative_readback_cap() {
        let batch = mk_dummy_batch(4);
        let mut acc = OutColAccum::new(WasmArrowType::Utf8View, 4);
        let mut tile_dlq = Vec::new();
        let null_bm = [0xFFu8; 8];
        let row_is_dlq = [false; 1];

        // 32 KiB sparse guest buffer where only 20 bytes at offset 16,384 are referenced.
        let mut sparse_guest = vec![b'X'; 32 * 1024];
        let needle = b"compact_view_payload";
        sparse_guest[16_384..16_384 + needle.len()].copy_from_slice(needle);

        let mut batch_bytes = 0usize;
        let max_batch_bytes = 35usize; // allows 1x 20B copy, rejects 2nd 20B copy (40 > 35)

        // Tile 0: compacts ONLY the 20B slice (NOT 32 KiB!).
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                &sparse_guest, &encode_long_view(needle, 16_384), &null_bm, 0, 1, &row_is_dlq,
                &batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, &mut batch_bytes, max_batch_bytes,
                views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(active_buf.len(), needle.len());
            assert_eq!(batch_bytes, needle.len());
        }

        // Tile 1: invalid UTF-8 out-of-line slice routes to tile_dlq without copying or charging bytes.
        let bad_utf8 = b"\xFF\xFEinvalid_utf8_long";
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                bad_utf8, &encode_long_view(bad_utf8, 0), &null_bm, 1, 1, &row_is_dlq,
                &batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, &mut batch_bytes, max_batch_bytes,
                views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(active_buf.len(), needle.len());
            assert_eq!(batch_bytes, needle.len());
            assert_eq!(tile_dlq, vec![(1, DlqErrorCode::ParseError)]);
        }

        // Tile 2: second 20B referenced copy exceeds 35B cumulative cap -> WasmError::MemoryBounds!
        let mark = acc.mark();
        let err = {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                &sparse_guest, &encode_long_view(needle, 16_384), &null_bm, 2, 1, &row_is_dlq,
                &batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, &mut batch_bytes, max_batch_bytes,
                views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap_err()
        };
        assert!(matches!(err, WasmError::MemoryBounds { len: 20, memory_size: 35, .. }));
        assert_eq!(batch_bytes, needle.len(), "failed tile must not commit batch_readback_bytes");
        acc.rollback_to(mark);
        acc.push_nulls(1);

        // Tile 3: 15B slice fits within remaining 15B budget (20 + 15 == 35) -> succeeds!
        let tail = b"fits_exact_15_b";
        assert_eq!(tail.len(), 15);
        {
            let OutColAccum::VarView { is_utf8, views, valids, buffers, active_buf } = &mut acc else {
                unreachable!();
            };
            readback_var_view_slice(
                tail, &encode_long_view(tail, 0), &null_bm, 3, 1, &row_is_dlq,
                &batch, *is_utf8, MAX_VAR_VIEW_BUF_BYTES, &mut batch_bytes, max_batch_bytes,
                views, valids, buffers, active_buf, &mut tile_dlq,
            )
            .unwrap();
            assert_eq!(batch_bytes, 35);
            assert_eq!(active_buf.len(), 35);
        }

        let arr = acc.finish().unwrap();
        let sv = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(sv.value(0), "compact_view_payload");
        assert!(sv.is_null(1));
        assert!(sv.is_null(2));
        assert_eq!(sv.value(3), "fits_exact_15_b");
    }
}
