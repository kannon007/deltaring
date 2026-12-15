//! Pure in-memory auxiliary wire encoding for [`DeltaBatch`] (`z_weights`, `dlq_mask`, `dlq_entries`).
//!
//! Shared between out-of-process IPC frames and Arrow Flight Shuffle metadata with zero I/O.

use arrow_array::RecordBatch;
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};

use crate::batch::DeltaBatch;
use crate::dlq::{DlqEntry, DlqErrorCode};
use crate::envelope::{frame_flags, FrameEnvelope, FrameKind};
use crate::error::CoreError;

const FLAG_HAS_DLQ_ENTRIES: u8 = 1 << 4;

/// Encoded auxiliary side-buffers of a [`DeltaBatch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedBatchAux {
    pub flags_u8: u8,
    pub z_bytes: Vec<u8>,
    pub mask_bytes: Vec<u8>,
    pub entry_bytes: Vec<u8>,
}

fn decode_dlq_code(raw: u8) -> Result<DlqErrorCode, CoreError> {
    match raw {
        1 => Ok(DlqErrorCode::CastOrNumericOverflow),
        2 => Ok(DlqErrorCode::NonFiniteFloat),
        3 => Ok(DlqErrorCode::MalformedPayload),
        4 => Ok(DlqErrorCode::ConstraintViolation),
        5 => Ok(DlqErrorCode::ParseError),
        6 => Ok(DlqErrorCode::WasmTrap),
        7 => Ok(DlqErrorCode::ExternalCalloutDegraded),
        other => Err(CoreError::InvalidEnvelope(format!("invalid DLQ error code: {other}"))),
    }
}

/// Encodes `z_weights`, `dlq_mask`, and `dlq_entries` of `batch` into deterministic little-endian byte slices.
pub fn encode_batch_aux(batch: &DeltaBatch) -> EncodedBatchAux {
    let rows = batch.num_rows();
    let mut z_bytes = Vec::new();
    if let Some(ref w) = batch.z_weights {
        z_bytes.reserve(w.len().saturating_mul(4));
        for &val in w.iter() {
            z_bytes.extend_from_slice(&val.to_le_bytes());
        }
    }
    let mut mask_bytes = Vec::new();
    if let Some(ref mask) = batch.dlq_mask {
        mask_bytes.resize(rows.div_ceil(8), 0u8);
        for row in 0..rows {
            if mask.value(row) {
                mask_bytes[row / 8] |= 1u8 << (row % 8);
            }
        }
    }
    let mut entry_bytes = Vec::with_capacity(batch.dlq_entries.len().saturating_mul(5));
    for e in &batch.dlq_entries {
        entry_bytes.extend_from_slice(&e.row_offset.to_le_bytes());
        entry_bytes.push(e.code as u8);
    }
    let flags_u8 = (batch.envelope.flags & 0x0F)
        | if !batch.dlq_entries.is_empty() { FLAG_HAS_DLQ_ENTRIES } else { 0 };
    EncodedBatchAux { flags_u8, z_bytes, mask_bytes, entry_bytes }
}

/// Reconstructs and validates a [`DeltaBatch`] from its [`FrameEnvelope`], auxiliary byte slices, and `RecordBatch`.
pub fn decode_batch_from_aux(
    env: FrameEnvelope,
    flags_u8: u8,
    z_s: &[u8],
    m_s: &[u8],
    e_s: &[u8],
    payload: RecordBatch,
) -> Result<DeltaBatch, CoreError> {
    if (flags_u8 & 0x0F) != (env.flags & 0x0F) {
        return Err(CoreError::InvalidEnvelope("flags_u8 mismatches envelope.flags".into()));
    }
    let rows = env.row_count as usize;
    let has_z = (env.flags & frame_flags::HAS_Z_WEIGHTS) != 0;
    let has_dlq = (env.flags & frame_flags::HAS_DLQ_MASK) != 0;
    if ((flags_u8 & FLAG_HAS_DLQ_ENTRIES) != 0) != !e_s.is_empty() {
        return Err(CoreError::InvalidEnvelope("FLAG_HAS_DLQ_ENTRIES mismatch".into()));
    }
    if env.kind != FrameKind::Data {
        if rows != 0 || has_z || has_dlq || !e_s.is_empty() {
            return Err(CoreError::InvalidEnvelope("control frame must carry zero rows/aux".into()));
        }
        if payload.num_rows() != 0 {
            return Err(CoreError::InvalidEnvelope("control frame IPC payload must be empty".into()));
        }
        return Ok(DeltaBatch::new_control(env, payload.schema()));
    }
    let z_weights = if has_z {
        let exp = rows
            .checked_mul(4)
            .ok_or_else(|| CoreError::InvalidEnvelope("z_weights overflow".into()))?;
        if z_s.len() != exp {
            return Err(CoreError::InvalidEnvelope("z_weights length mismatch".into()));
        }
        Some(ScalarBuffer::from(
            z_s.as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_le_bytes(*c))
                .collect::<Vec<_>>(),
        ))
    } else if !z_s.is_empty() {
        return Err(CoreError::InvalidEnvelope("unexpected z_weights without flag".into()));
    } else {
        None
    };
    let dlq_mask = if has_dlq {
        if rows == 0 || m_s.len() != rows.div_ceil(8) {
            return Err(CoreError::InvalidEnvelope("dlq_mask length mismatch".into()));
        }
        let mut b = BooleanBufferBuilder::new(rows);
        for r in 0..rows {
            b.append((m_s[r / 8] & (1u8 << (r % 8))) != 0);
        }
        let mask = b.finish();
        if mask.count_set_bits() == 0 {
            return Err(CoreError::InvalidEnvelope("HAS_DLQ_MASK set with zero dirty bits".into()));
        }
        Some(mask)
    } else if !m_s.is_empty() {
        return Err(CoreError::InvalidEnvelope("unexpected dlq_mask without flag".into()));
    } else {
        None
    };
    if !e_s.len().is_multiple_of(5) {
        return Err(CoreError::InvalidEnvelope("dlq_entries byte length not multiple of 5".into()));
    }
    let mut dlq_entries = Vec::with_capacity(e_s.len() / 5);
    if !e_s.is_empty() {
        let mask = dlq_mask
            .as_ref()
            .ok_or_else(|| CoreError::InvalidEnvelope("dlq_entries without dlq_mask".into()))?;
        for c in e_s.as_chunks::<5>().0 {
            let row_offset = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
            let code = decode_dlq_code(c[4])?;
            if (row_offset as usize) >= rows || !mask.value(row_offset as usize) {
                return Err(CoreError::InvalidEnvelope("dlq_entry offset invalid or clean".into()));
            }
            dlq_entries.push(DlqEntry { row_offset, code });
        }
    }
    if payload.num_rows() != rows {
        return Err(CoreError::InvalidEnvelope("IPC row_count mismatches envelope".into()));
    }
    let mut batch = DeltaBatch::try_new(env, payload, dlq_mask, z_weights)?;
    batch.dlq_entries = dlq_entries;
    Ok(batch)
}
