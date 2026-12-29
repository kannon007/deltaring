//! Automatic associative intra-batch DBSP Z-set pre-aggregator (`deltaring-ring`).
//!
//! Strictly synchronous, `#![forbid(unsafe_code)]`, zero `.await`, and zero wall-clock reads:
//! window evaluation is driven exclusively by row count (`window_rows`).

use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_select::concat::concat_batches;
use deltaring_core::{consolidate_z_batch, CoreError, DeltaBatch, DlqEntry, FrameEnvelope};

use crate::checkpoint_manifest::SkewCombinerSnapshot;
pub use crate::skew_detector::{
    HeavyHitterDetector, DEFAULT_ACTIVATE_RATIO, DEFAULT_DEACTIVATE_RATIO,
    DEFAULT_MISRA_GRIES_SLOTS, DEFAULT_WINDOW_ROWS,
};

fn slice_deltaring_batch(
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

fn concat_deltaring_batches(
    envelope: FrameEnvelope,
    parts: &[DeltaBatch],
) -> Result<DeltaBatch, CoreError> {
    let schema = parts[0].payload.schema();
    let payload = concat_batches(&schema, parts.iter().map(|p| &p.payload))?;
    let total_rows = payload.num_rows();
    let z_weights = parts.iter().any(|p| p.z_weights.is_some()).then(|| {
        let mut ws = Vec::with_capacity(total_rows);
        for p in parts {
            if let Some(ref w) = p.z_weights {
                ws.extend_from_slice(w.as_ref());
            } else {
                ws.resize(ws.len() + p.num_rows(), 1);
            }
        }
        ScalarBuffer::from(ws)
    });
    let mut dlq_entries = Vec::new();
    let dlq_mask = parts.iter().any(|p| p.dlq_mask.is_some()).then(|| {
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
        builder.finish()
    });
    let mut out = DeltaBatch::try_new(envelope, payload, dlq_mask, z_weights)?;
    out.dlq_entries = dlq_entries;
    Ok(out)
}

/// Configuration for [`AutoSkewCombiner`] and its embedded [`HeavyHitterDetector`].
#[derive(Clone, Debug)]
pub struct SkewCombinerConfig {
    pub key_columns: Vec<String>,
    pub max_slots: usize,
    pub activate_ratio: f64,
    pub deactivate_ratio: f64,
    pub window_rows: u64,
}

impl SkewCombinerConfig {
    pub fn for_key_column(column: impl Into<String>) -> Self {
        Self::for_key_columns(vec![column.into()])
    }

    pub fn for_key_columns(key_columns: Vec<String>) -> Self {
        Self {
            key_columns,
            max_slots: DEFAULT_MISRA_GRIES_SLOTS,
            activate_ratio: DEFAULT_ACTIVATE_RATIO,
            deactivate_ratio: DEFAULT_DEACTIVATE_RATIO,
            window_rows: DEFAULT_WINDOW_ROWS,
        }
    }
}

/// Automatic heavy-hitter local pre-aggregator wired into [`crate::DeterministicRingRuntime`].
///
/// Consolidates associative DBSP Z-set batches (`consolidate_z_batch`) ONLY when:
/// 1. Skew detector is active (`active == true`),
/// 2. Every downstream operator declares `contract().is_associative == true`, and
/// 3. The incoming frame carries `z_weights`.
#[derive(Clone, Debug)]
pub struct AutoSkewCombiner {
    detector: HeavyHitterDetector,
    key_columns: Vec<String>,
    parts_scratch: Vec<DeltaBatch>,
    pub active: bool,
    pub activations: u64,
    pub bypasses: u64,
    pub combined_batches: u64,
    pub rows_eliminated: u64,
}

impl AutoSkewCombiner {
    pub fn try_new(config: SkewCombinerConfig) -> Result<Self, CoreError> {
        if config.key_columns.is_empty() {
            return Err(CoreError::SchemaConflict {
                reason: "AutoSkewCombiner requires at least one key column".into(),
            });
        }
        let detector = HeavyHitterDetector::new(
            config.max_slots,
            config.activate_ratio,
            config.deactivate_ratio,
            config.window_rows,
        )?;
        Ok(Self {
            detector,
            key_columns: config.key_columns,
            parts_scratch: Vec::new(),
            active: false,
            activations: 0,
            bypasses: 0,
            combined_batches: 0,
            rows_eliminated: 0,
        })
    }

    pub fn for_key_column(column: impl Into<String>) -> Self {
        Self {
            detector: HeavyHitterDetector::with_defaults(),
            key_columns: vec![column.into()],
            parts_scratch: Vec::new(),
            active: false,
            activations: 0,
            bypasses: 0,
            combined_batches: 0,
            rows_eliminated: 0,
        }
    }

    #[inline]
    pub fn detector(&self) -> &HeavyHitterDetector {
        &self.detector
    }

    fn observe_sync(&mut self, batch: &DeltaBatch) -> Result<(), CoreError> {
        self.detector.observe_batch(batch, &self.key_columns)?;
        self.active = self.detector.is_active();
        self.activations = self.detector.activations();
        Ok(())
    }

    pub fn snapshot(&self) -> SkewCombinerSnapshot {
        self.detector.snapshot_state()
    }

    pub fn restore(&mut self, snap: &SkewCombinerSnapshot) {
        self.detector.restore_state(snap);
        self.active = snap.active;
    }

    pub fn reset(&mut self) {
        self.detector.reset_state();
        self.parts_scratch.clear();
        (
            self.active,
            self.activations,
            self.bypasses,
            self.combined_batches,
            self.rows_eliminated,
        ) = (false, 0, 0, 0, 0);
    }

    /// Advances the skew detector over the entire `frame` without slicing into micro-chunks.
    pub fn observe_only(&mut self, frame: &DeltaBatch) -> Result<(), CoreError> {
        self.observe_sync(frame)
    }

    /// Observes `frame`'s key distribution in canonical micro-windows and, when active and
    /// algebraically sound, performs associative intra-batch DBSP Z-set consolidation.
    /// Zero chunk slicing or `parts` allocation occurs when inactive, non-associative, or unweighted.
    pub fn maybe_combine(
        &mut self,
        frame: DeltaBatch,
        all_associative: bool,
    ) -> Result<(DeltaBatch, u64, bool), CoreError> {
        let num_rows = frame.num_rows();
        let stride = (self
            .detector
            .window_rows()
            .min(crate::spsc::MIN_STREAM_BATCH_ROWS as u64) as usize)
            .max(1);
        if !all_associative || frame.z_weights.is_none() || num_rows <= stride {
            self.observe_sync(&frame)?;
            if self.active && all_associative && frame.z_weights.is_some() {
                let (consolidated, eliminated) = consolidate_z_batch(&frame)?;
                self.combined_batches += 1;
                self.rows_eliminated += eliminated;
                return Ok((consolidated, eliminated, true));
            }
            self.bypasses += 1;
            return Ok((frame, 0, false));
        }

        self.parts_scratch.clear();
        let keys = self.detector.resolve_batch_keys(&frame, &self.key_columns)?;
        let (mut pending_start, mut total_eliminated) = (0usize, 0u64);
        for offset in (0..num_rows).step_by(stride) {
            let end = (offset + stride).min(num_rows);
            self.detector.observe_keys_range(&keys, offset, end);
            self.active = self.detector.is_active();
            self.activations = self.detector.activations();
            if self.active {
                if offset > pending_start {
                    self.parts_scratch.push(slice_deltaring_batch(
                        &frame,
                        pending_start,
                        offset - pending_start,
                    )?);
                }
                let chunk = slice_deltaring_batch(&frame, offset, end - offset)?;
                let (consolidated, elim) = consolidate_z_batch(&chunk)?;
                total_eliminated += elim;
                self.parts_scratch.push(consolidated);
                pending_start = end;
            }
        }
        if self.parts_scratch.is_empty() {
            self.bypasses += 1;
            return Ok((frame, 0, false));
        }
        if pending_start < num_rows {
            self.parts_scratch.push(slice_deltaring_batch(
                &frame,
                pending_start,
                num_rows - pending_start,
            )?);
        }
        let merged_res = concat_deltaring_batches(frame.envelope, &self.parts_scratch);
        self.parts_scratch.clear();
        let merged = merged_res?;
        self.combined_batches += 1;
        self.rows_eliminated += total_eliminated;
        Ok((merged, total_eliminated, true))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, RecordBatch};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::FrameEnvelope;

    use super::*;

    fn make_i64_batch(keys: Vec<i64>, weights: Option<Vec<i32>>) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let len = keys.len() as u32;
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(keys))]).unwrap();
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, len);
        DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
    }

    #[test]
    fn clean_inactive_batch_passes_through_without_slicing_and_reuses_row_converter() {
        let cfg = SkewCombinerConfig {
            key_columns: vec!["k".into()],
            max_slots: 16,
            activate_ratio: 0.50,
            deactivate_ratio: 0.20,
            window_rows: 256,
        };
        let mut combiner = AutoSkewCombiner::try_new(cfg).unwrap();

        let keys: Vec<i64> = (0..1024).map(|i| i % 100).collect();
        let batch = make_i64_batch(keys, Some(vec![1; 1024]));
        let orig_ptr = batch.payload.column(0).to_data().buffers()[0].as_ptr();

        let (out, elim, combined) = combiner.maybe_combine(batch, true).unwrap();
        assert!(!combined);
        assert_eq!(elim, 0);
        assert_eq!(combiner.bypasses, 1);
        assert_eq!(
            out.payload.column(0).to_data().buffers()[0].as_ptr(),
            orig_ptr,
            "clean inactive batch must pass through with zero slicing or buffer reallocation"
        );
        let conv_ptr1 = Arc::as_ptr(&combiner.detector.cached_converter.as_ref().unwrap().1);

        let batch2 = make_i64_batch((0..1024).map(|i| i % 100).collect(), None);
        combiner.observe_only(&batch2).unwrap();
        let conv_ptr2 = Arc::as_ptr(&combiner.detector.cached_converter.as_ref().unwrap().1);
        assert_eq!(
            conv_ptr1, conv_ptr2,
            "RowConverter must be cached and reused for identical schema"
        );

        let skewed: Vec<i64> = (0..512)
            .map(|i| if i % 5 != 0 { 7 } else { i as i64 })
            .collect();
        let (comb_out, comb_elim, was_combined) = combiner
            .maybe_combine(make_i64_batch(skewed, Some(vec![1; 512])), true)
            .unwrap();
        assert!(was_combined);
        assert!(combiner.active);
        assert!(comb_elim > 0);
        assert!(comb_out.num_rows() < 512);
        assert!(
            combiner.parts_scratch.is_empty(),
            "scratch must not pin batches after combine"
        );
    }
}
