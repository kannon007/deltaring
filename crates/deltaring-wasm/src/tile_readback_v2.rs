//! Safe `#![forbid(unsafe_code)]` Arrow C ABI v2 output column accumulators & locked guest readback.
//!
//! Validates every guest output descriptor (`values_len`, `data_buf_len`, `buf_idx == 0`, bounds,
//! per-row UTF-8 for `Utf8View`) under `MemoryGrowLock` and builds final Arrow columns via safe
//! `StringViewArray::try_new` / `BinaryViewArray::try_new` across multi-tile batches.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_buffer::{Buffer, NullBuffer, ScalarBuffer};
use deltaring_core::{DeltaBatch, DlqErrorCode, LazyDlqBuilder};

use crate::abi::{WasmError, WasmSandboxConfig};
use crate::abi_v2::{WasmArrowType, WasmColumnDescV2, WasmColumnSpec};
use crate::engine::WasmInstanceHandle;
use crate::ffi_guard::with_locked_guest_bytes;

/// Multi-tile typed output column accumulator (zero `arrow-select` concat needed).
pub(crate) enum OutColAccum {
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Decimal128 { precision: u8, scale: i8, vals: Vec<Option<i128>> },
    TimestampMicros(Vec<Option<i64>>),
    Boolean(Vec<Option<bool>>),
    VarView { is_utf8: bool, views: Vec<u128>, valids: Vec<bool>, buffers: Vec<Buffer> },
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
                is_utf8: true, views: Vec::with_capacity(cap), valids: Vec::with_capacity(cap), buffers: Vec::new(),
            },
            WasmArrowType::BinaryView => Self::VarView {
                is_utf8: false, views: Vec::with_capacity(cap), valids: Vec::with_capacity(cap), buffers: Vec::new(),
            },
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
            Self::VarView { is_utf8, views, valids, buffers } => {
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

/// Validates and appends one ABI v2 output column for a tile into `acc`.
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
    dlq: &mut LazyDlqBuilder,
    acc: &mut OutColAccum,
) -> Result<(), WasmError> {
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
    let null_bm = if desc.null_bitmap_ptr != 0 {
        with_locked_guest_bytes(&handle.store, &handle.memory, &handle.lock, desc.null_bitmap_ptr, bm_len, 1, <[u8]>::to_vec)?
    } else {
        vec![0xFFu8; bm_len]
    };
    let val_bytes = with_locked_guest_bytes(
        &handle.store, &handle.memory, &handle.lock, desc.values_ptr, expected_vlen, 1, <[u8]>::to_vec,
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
                        dlq.mark_dirty(tile_start + r, DlqErrorCode::NonFiniteFloat);
                    }
                    out.push(None);
                } else {
                    out.push(Some(v));
                }
            }
        }
        OutColAccum::Decimal128 { vals, .. } => {
            for r in 0..tile_rows {
                vals.push(valid_at(r).then(|| {
                    i128::from_le_bytes(val_bytes[r * 16..(r + 1) * 16].try_into().expect("16B"))
                }));
            }
        }
        OutColAccum::Boolean(out) => {
            for r in 0..tile_rows {
                out.push(valid_at(r).then(|| (val_bytes[r >> 3] & (1u8 << (r & 7))) != 0));
            }
        }
        OutColAccum::VarView { is_utf8, views, valids, buffers } => {
            let data_buf = if dlen > 0 {
                with_locked_guest_bytes(&handle.store, &handle.memory, &handle.lock, desc.data_buf_ptr, dlen, 1, <[u8]>::to_vec)?
            } else {
                Vec::new()
            };
            let target_buf_idx = u32::try_from(buffers.len())
                .map_err(|_| WasmError::AbiViolation("too many tile data buffers".into()))?;
            let mut tile_views = Vec::with_capacity(tile_rows);
            let mut tile_valids = Vec::with_capacity(tile_rows);
            let mut used_data_buf = false;

            for r in 0..tile_rows {
                if !valid_at(r) {
                    tile_views.push(0u128);
                    tile_valids.push(false);
                    continue;
                }
                let mut raw: [u8; 16] = val_bytes[r * 16..(r + 1) * 16].try_into().expect("16B");
                let slen = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
                let slice: &[u8] = if slen <= 12 {
                    if raw[4 + slen..16].iter().any(|&b| b != 0) {
                        return Err(WasmError::AbiViolation(
                            "ABI v2 inline ByteView has non-zero trailing padding".into(),
                        ));
                    }
                    &raw[4..4 + slen]
                } else {
                    let buf_idx = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
                    let off = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
                    if buf_idx != 0 || off.checked_add(slen).is_none_or(|end| end > data_buf.len()) {
                        return Err(WasmError::MemoryBounds {
                            offset: off as u32, len: slen, memory_size: data_buf.len(),
                        });
                    }
                    if raw[4..8] != data_buf[off..off + 4] {
                        return Err(WasmError::AbiViolation(
                            "ABI v2 ByteView prefix mismatch against data_buf".into(),
                        ));
                    }
                    // Rebase buf_idx from tile-local 0 -> batch buffer index for multi-tile assembly.
                    raw[8..12].copy_from_slice(&target_buf_idx.to_le_bytes());
                    used_data_buf = true;
                    &data_buf[off..off + slen]
                };
                if *is_utf8 && std::str::from_utf8(slice).is_err() {
                    if batch.is_row_valid(tile_start + r) {
                        dlq.mark_dirty(tile_start + r, DlqErrorCode::ParseError);
                    }
                    tile_views.push(0u128);
                    tile_valids.push(false);
                } else {
                    tile_views.push(u128::from_le_bytes(raw));
                    tile_valids.push(true);
                }
            }
            if used_data_buf {
                buffers.push(Buffer::from_vec(data_buf));
            }
            views.extend(tile_views);
            valids.extend(tile_valids);
        }
    }
    Ok(())
}
