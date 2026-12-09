use arrow_array::RecordBatch;
use arrow_buffer::ScalarBuffer;
use deltaring_core::{CoreError, FrameEnvelope, DeltaBatch};
use rtrb::{Consumer, Producer, PushError, RingBuffer};

pub const MIN_STREAM_BATCH_ROWS: usize = 64;
pub const FASTLANES_VECTOR_STRIDE: usize = 1024;
pub const MAX_BATCH_ROWS: usize = FASTLANES_VECTOR_STRIDE * 16;

/// Wait-Free SPSC ring buffer transferring `DeltaBatch` envelopes from Tokio I/O ingress
/// to a pinned synchronous compute core with zero lock contention and zero per-push heap allocs.
pub fn create_spsc_ring(capacity_frames: usize) -> (RingProducer, RingConsumer) {
    let cap = capacity_frames.max(2);
    let (tx, rx) = RingBuffer::new(cap);
    (RingProducer { inner: tx }, RingConsumer { inner: rx })
}

pub struct RingProducer {
    inner: Producer<DeltaBatch>,
}

impl RingProducer {
    /// Pushes `batch` onto the wait-free SPSC ring, returning ownership by value without
    /// heap-boxing on backpressure so the hot ring path performs zero heap allocations.
    #[inline]
    #[allow(clippy::result_large_err)]
    pub fn try_push(&mut self, batch: DeltaBatch) -> Result<(), DeltaBatch> {
        self.inner.push(batch).map_err(|PushError::Full(b)| b)
    }

    #[inline]
    pub fn free_slots(&self) -> usize {
        self.inner.slots()
    }

    #[inline]
    pub fn is_abandoned(&self) -> bool {
        self.inner.is_abandoned()
    }
}

pub struct RingConsumer {
    inner: Consumer<DeltaBatch>,
}

impl RingConsumer {
    #[inline]
    pub fn try_pop(&mut self) -> Option<DeltaBatch> {
        self.inner.pop().ok()
    }

    #[inline]
    pub fn queued_frames(&self) -> usize {
        self.inner.slots()
    }
}

/// Computes the target micro-batch row count from ring queue utilization (`0.0..=1.0`),
/// scaling smoothly from `64` rows (low-latency stream) to `16,384` (`1024 * 16` FastLanes batch).
#[inline]
pub fn adaptive_target_batch_rows(queued_frames: usize, ring_capacity: usize) -> usize {
    if ring_capacity == 0 || queued_frames <= 1 {
        return MIN_STREAM_BATCH_ROWS;
    }
    let ratio_num = queued_frames.min(ring_capacity) as u128;
    let cap = ring_capacity as u128;
    if ratio_num * 8 < cap {
        return MIN_STREAM_BATCH_ROWS;
    }
    let raw = (((MAX_BATCH_ROWS as u128) * ratio_num) / cap) as usize;
    let aligned = (raw / FASTLANES_VECTOR_STRIDE) * FASTLANES_VECTOR_STRIDE;
    aligned.clamp(FASTLANES_VECTOR_STRIDE, MAX_BATCH_ROWS)
}

/// Slices a large `RecordBatch` (and optional `z_weights`) into deterministic `DeltaBatch` frames
/// of at most `chunk_rows` rows using zero-copy Arrow buffer slicing (`RecordBatch::slice`).
pub fn slice_into_deltaring_frames(
    base_envelope: FrameEnvelope,
    payload: &RecordBatch,
    z_weights: Option<&[i32]>,
    chunk_rows: usize,
) -> Result<Vec<DeltaBatch>, CoreError> {
    let chunk_rows = chunk_rows.max(1);
    let total = payload.num_rows();
    if let Some(w) = z_weights {
        if w.len() != total {
            return Err(CoreError::MaskLengthMismatch {
                expected: total,
                actual: w.len(),
            });
        }
    }
    if total == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(total.div_ceil(chunk_rows));
    let mut offset = 0;
    while offset < total {
        let len = (total - offset).min(chunk_rows);
        let sub_batch = payload.slice(offset, len);
        let sub_weights = z_weights.map(|w| ScalarBuffer::from(w[offset..offset + len].to_vec()));
        let mut env = base_envelope;
        env.row_count = len as u32;
        if offset + len < total {
            env.flags |= deltaring_core::frame_flags::PARTIAL_SLICE;
        } else {
            env.flags &= !deltaring_core::frame_flags::PARTIAL_SLICE;
        }
        out.push(DeltaBatch::try_new(env, sub_batch, None, sub_weights)?);
        offset += len;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Float64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{frame_flags, FrameEnvelope};

    use super::slice_into_deltaring_frames;

    #[test]
    fn slice_sets_partial_slice_on_intermediate_and_clears_on_final_frame() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0]))],
        )
        .expect("batch");
        let base = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 5);
        let frames = slice_into_deltaring_frames(base, &batch, None, 2).expect("sliced");
        assert_eq!(frames.len(), 3);
        assert_ne!(frames[0].envelope.flags & frame_flags::PARTIAL_SLICE, 0);
        assert_ne!(frames[1].envelope.flags & frame_flags::PARTIAL_SLICE, 0);
        assert_eq!(frames[2].envelope.flags & frame_flags::PARTIAL_SLICE, 0);
    }
}
