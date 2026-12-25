//! Zero-copy micro-batch slicing and concatenation helpers for [`crate::skew_combiner::AutoSkewCombiner`].

use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_select::concat::concat_batches;
use deltaring_core::{CoreError, DeltaBatch, DlqEntry, FrameEnvelope};

pub(crate) fn slice_deltaring_batch(
    frame: &DeltaBatch,
    offset: usize,
    len: usize,
) -> Result<DeltaBatch, CoreError> {
    let payload = frame.payload.slice(offset, len);
    let z_weights = frame.z_weights.as_ref().map(|w| w.slice(offset, len));
    let dlq_mask = frame
        .dlq_mask
        .as_ref()
        .map(|m| m.slice(offset, len))
        .filter(|m| m.count_set_bits() > 0);
    let mut chunk = DeltaBatch::try_new(frame.envelope, payload, dlq_mask, z_weights)?;
    if chunk.dlq_mask.is_some() && !frame.dlq_entries.is_empty() {
        let (start, end) = (offset as u32, (offset + len) as u32);
        chunk.dlq_entries = frame
            .dlq_entries
            .iter()
            .filter(|e| e.row_offset >= start && e.row_offset < end)
            .map(|e| DlqEntry {
                row_offset: e.row_offset - start,
                code: e.code,
            })
            .collect();
    }
    Ok(chunk)
}

pub(crate) fn concat_deltaring_batches(
    envelope: FrameEnvelope,
    parts: &[DeltaBatch],
) -> Result<DeltaBatch, CoreError> {
    let schema = parts[0].payload.schema();
    let payload = concat_batches(&schema, parts.iter().map(|p| &p.payload))?;
    let total_rows = payload.num_rows();
    let z_weights = if parts.iter().any(|p| p.z_weights.is_some()) {
        let mut ws = Vec::with_capacity(total_rows);
        for p in parts {
            if let Some(ref w) = p.z_weights {
                ws.extend_from_slice(w.as_ref());
            } else {
                ws.resize(ws.len() + p.num_rows(), 1);
            }
        }
        Some(ScalarBuffer::from(ws))
    } else {
        None
    };
    let mut dlq_entries = Vec::new();
    let dlq_mask = if parts.iter().any(|p| p.dlq_mask.is_some()) {
        let mut builder = BooleanBufferBuilder::new(total_rows);
        let mut row_base = 0u32;
        for p in parts {
            if let Some(ref m) = p.dlq_mask {
                builder.append_buffer(m);
            } else {
                builder.append_n(p.num_rows(), false);
            }
            for e in &p.dlq_entries {
                dlq_entries.push(DlqEntry {
                    row_offset: row_base + e.row_offset,
                    code: e.code,
                });
            }
            row_base += p.num_rows() as u32;
        }
        Some(builder.finish())
    } else {
        None
    };
    let mut out = DeltaBatch::try_new(envelope, payload, dlq_mask, z_weights)?;
    out.dlq_entries = dlq_entries;
    Ok(out)
}
