//! Deterministic Misra-Gries heavy-hitter skew detector and automatic associative
//! intra-batch DBSP Z-set pre-aggregator (`deltaring-ring`).
//!
//! Strictly synchronous, `#![forbid(unsafe_code)]`, zero `.await`, and zero wall-clock reads:
//! window evaluation is driven exclusively by row count (`window_rows`).

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryViewArray, StringViewArray};
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use deltaring_core::{consolidate_z_batch, CoreError, DlqEntry, FrameEnvelope, DeltaBatch};

use crate::checkpoint_manifest::SkewCombinerSnapshot;

pub const DEFAULT_MISRA_GRIES_SLOTS: usize = 16;
pub const DEFAULT_ACTIVATE_RATIO: f64 = 0.30;
pub const DEFAULT_DEACTIVATE_RATIO: f64 = 0.15;
pub const DEFAULT_WINDOW_ROWS: u64 = 1024;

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

#[derive(Clone, Debug)]
struct FrequencySlot {
    /// `None` represents SQL `NULL`; `Some(bytes)` represents a non-null key (including `""`).
    key: Option<Vec<u8>>,
    count: u64,
}

/// Deterministic row-windowed Misra-Gries (`k` slots) heavy-hitter frequency tracker
/// with hysteresis (`activate_ratio` / `deactivate_ratio`).
#[derive(Clone, Debug)]
pub struct HeavyHitterDetector {
    max_slots: usize,
    activate_ratio: f64,
    deactivate_ratio: f64,
    window_rows: u64,
    slots: Vec<FrequencySlot>,
    window_observed: u64,
    active: bool,
    activations: u64,
    last_hot_ratio: f64,
    last_hot_key: Option<Vec<u8>>,
    cached_converter: Option<(Vec<DataType>, Arc<RowConverter>)>,
}

enum BatchKeys<'a> {
    StrView(&'a StringViewArray),
    BinView(&'a BinaryViewArray),
    Encoded { rows: Rows, single_nulls: Option<ArrayRef> },
}

impl HeavyHitterDetector {
    /// Constructs a validated deterministic Misra-Gries detector.
    pub fn new(max_slots: usize, activate_ratio: f64, deactivate_ratio: f64, window_rows: u64) -> Result<Self, CoreError> {
        if max_slots == 0 || window_rows == 0 {
            return Err(CoreError::SchemaConflict { reason: "HeavyHitterDetector requires max_slots >= 1 and window_rows >= 1".into() });
        }
        if !activate_ratio.is_finite() || !deactivate_ratio.is_finite() || deactivate_ratio <= 0.0 || deactivate_ratio > activate_ratio || activate_ratio > 1.0 {
            return Err(CoreError::SchemaConflict {
                reason: format!("invalid ratios deactivate={deactivate_ratio}, activate={activate_ratio} (need 0 < deactivate <= activate <= 1)"),
            });
        }
        Ok(Self {
            max_slots, activate_ratio, deactivate_ratio, window_rows,
            slots: Vec::with_capacity(max_slots), window_observed: 0, active: false, activations: 0,
            last_hot_ratio: 0.0, last_hot_key: None, cached_converter: None,
        })
    }

    pub fn with_defaults() -> Self {
        Self {
            max_slots: DEFAULT_MISRA_GRIES_SLOTS, activate_ratio: DEFAULT_ACTIVATE_RATIO,
            deactivate_ratio: DEFAULT_DEACTIVATE_RATIO, window_rows: DEFAULT_WINDOW_ROWS,
            slots: Vec::with_capacity(DEFAULT_MISRA_GRIES_SLOTS), window_observed: 0, active: false,
            activations: 0, last_hot_ratio: 0.0, last_hot_key: None, cached_converter: None,
        }
    }

    /// Observes a single canonical key (`None` = SQL `NULL`, `Some(bytes)` = non-null bytes).
    /// Evaluates hysteresis at every exact `window_rows` boundary and returns `self.active`.
    pub fn observe_key(&mut self, key: Option<&[u8]>) -> bool {
        if let Some(slot) = self.slots.iter_mut().find(|s| s.key.as_deref() == key) {
            slot.count += 1;
        } else if self.slots.len() < self.max_slots {
            self.slots.push(FrequencySlot { key: key.map(|b| b.to_vec()), count: 1 });
        } else {
            for slot in &mut self.slots { slot.count -= 1; }
            self.slots.retain(|s| s.count > 0);
        }
        self.window_observed += 1;
        if self.window_observed >= self.window_rows {
            self.evaluate_window();
        }
        self.active
    }

    fn evaluate_window(&mut self) {
        let best = self
            .slots
            .iter()
            .max_by(|a, b| a.count.cmp(&b.count).then_with(|| b.key.cmp(&a.key)));
        let max_count = best.map_or(0, |s| s.count);
        let ratio = (max_count as f64) / (self.window_observed as f64);
        self.last_hot_ratio = ratio;
        self.last_hot_key = best.and_then(|s| s.key.clone());
        if !self.active && ratio >= self.activate_ratio {
            self.active = true;
            self.activations += 1;
        } else if self.active && ratio < self.deactivate_ratio {
            self.active = false;
        }
        self.slots.clear();
        self.window_observed = 0;
    }

    fn resolve_batch_keys<'a>(&mut self, batch: &'a DeltaBatch, key_columns: &[String]) -> Result<BatchKeys<'a>, CoreError> {
        if key_columns.is_empty() {
            return Err(CoreError::SchemaConflict { reason: "HeavyHitterDetector requires at least one key column".into() });
        }
        if key_columns.len() == 1 {
            let col = batch.payload.column_by_name(&key_columns[0])
                .ok_or_else(|| CoreError::ColumnNotFound(key_columns[0].clone()))?;
            if let Some(sv) = col.as_any().downcast_ref::<StringViewArray>() { return Ok(BatchKeys::StrView(sv)); }
            if let Some(bv) = col.as_any().downcast_ref::<BinaryViewArray>() { return Ok(BatchKeys::BinView(bv)); }
        }
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(key_columns.len());
        let mut dtypes: Vec<DataType> = Vec::with_capacity(key_columns.len());
        for name in key_columns {
            let col = batch.payload.column_by_name(name).ok_or_else(|| CoreError::ColumnNotFound(name.clone()))?;
            dtypes.push(col.data_type().clone());
            cols.push(col.clone());
        }
        let converter = match self.cached_converter {
            Some((ref cached_dt, ref conv)) if *cached_dt == dtypes => Arc::clone(conv),
            _ => {
                let sort_fields = dtypes.iter().map(|dt| SortField::new(dt.clone())).collect();
                let conv = Arc::new(RowConverter::new(sort_fields)?);
                self.cached_converter = Some((dtypes, Arc::clone(&conv)));
                conv
            }
        };
        let rows = converter.convert_columns(&cols)?;
        let single_nulls = (cols.len() == 1).then(|| cols.swap_remove(0));
        Ok(BatchKeys::Encoded { rows, single_nulls })
    }

    fn observe_keys_range(&mut self, keys: &BatchKeys<'_>, start: usize, end: usize) -> bool {
        match keys {
            BatchKeys::StrView(sv) => { for r in start..end { self.observe_key(sv.is_valid(r).then(|| sv.value(r).as_bytes())); } }
            BatchKeys::BinView(bv) => { for r in start..end { self.observe_key(bv.is_valid(r).then(|| bv.value(r))); } }
            BatchKeys::Encoded { rows, single_nulls } => {
                for r in start..end {
                    if single_nulls.as_ref().is_some_and(|c| !c.is_valid(r)) { self.observe_key(None); }
                    else { self.observe_key(Some(rows.row(r).as_ref())); }
                }
            }
        }
        self.active
    }

    /// Observes every row's key in `batch` over `key_columns`, using a zero-copy fast path
    /// for single `StringViewArray` / `BinaryViewArray` columns and a cached `arrow-row` converter otherwise.
    pub fn observe_batch(&mut self, batch: &DeltaBatch, key_columns: &[String]) -> Result<bool, CoreError> {
        if key_columns.is_empty() {
            return Err(CoreError::SchemaConflict { reason: "HeavyHitterDetector requires at least one key column".into() });
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 { return Ok(self.active); }
        let keys = self.resolve_batch_keys(batch, key_columns)?;
        Ok(self.observe_keys_range(&keys, 0, num_rows))
    }

    #[inline] pub fn is_active(&self) -> bool { self.active }
    #[inline] pub fn activations(&self) -> u64 { self.activations }
    #[inline] pub fn last_hot_ratio(&self) -> f64 { self.last_hot_ratio }
    #[inline] pub fn last_hot_key(&self) -> Option<&[u8]> { self.last_hot_key.as_deref() }
    #[inline] pub fn window_observed(&self) -> u64 { self.window_observed }
    #[inline] pub fn window_rows(&self) -> u64 { self.window_rows }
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
            detector, key_columns: config.key_columns,
            active: false, activations: 0, bypasses: 0, combined_batches: 0, rows_eliminated: 0,
        })
    }

    pub fn for_key_column(column: impl Into<String>) -> Self {
        Self {
            detector: HeavyHitterDetector::with_defaults(), key_columns: vec![column.into()],
            active: false, activations: 0, bypasses: 0, combined_batches: 0, rows_eliminated: 0,
        }
    }

    #[inline] pub fn detector(&self) -> &HeavyHitterDetector { &self.detector }

    fn observe_sync(&mut self, batch: &DeltaBatch) -> Result<(), CoreError> {
        self.detector.observe_batch(batch, &self.key_columns)?;
        self.active = self.detector.is_active();
        self.activations = self.detector.activations();
        Ok(())
    }

    pub fn snapshot(&self) -> SkewCombinerSnapshot {
        SkewCombinerSnapshot {
            slots: self.detector.slots.iter().map(|s| (s.key.clone(), s.count)).collect(),
            window_observed: self.detector.window_observed,
            active: self.detector.active,
        }
    }

    pub fn restore(&mut self, snap: &SkewCombinerSnapshot) {
        self.detector.slots = snap.slots.iter().take(self.detector.max_slots)
            .map(|(k, c)| FrequencySlot { key: k.clone(), count: *c }).collect();
        self.detector.window_observed = snap.window_observed;
        (self.detector.active, self.active) = (snap.active, snap.active);
        (self.detector.last_hot_ratio, self.detector.last_hot_key) = (0.0, None);
    }

    pub fn reset(&mut self) {
        self.detector.slots.clear();
        (self.detector.window_observed, self.detector.active, self.detector.activations) = (0, false, 0);
        (self.detector.last_hot_ratio, self.detector.last_hot_key) = (0.0, None);
        (self.active, self.activations, self.bypasses, self.combined_batches, self.rows_eliminated) = (false, 0, 0, 0, 0);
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
        let stride = (self.detector.window_rows().min(crate::spsc::MIN_STREAM_BATCH_ROWS as u64) as usize).max(1);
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

        let keys = self.detector.resolve_batch_keys(&frame, &self.key_columns)?;
        let mut parts: Option<Vec<DeltaBatch>> = None;
        let (mut pending_start, mut total_eliminated) = (0usize, 0u64);
        for offset in (0..num_rows).step_by(stride) {
            let end = (offset + stride).min(num_rows);
            self.detector.observe_keys_range(&keys, offset, end);
            self.active = self.detector.is_active();
            self.activations = self.detector.activations();
            if self.active {
                let p = parts.get_or_insert_with(Vec::new);
                if offset > pending_start {
                    p.push(slice_deltaring_batch(&frame, pending_start, offset - pending_start)?);
                }
                let chunk = slice_deltaring_batch(&frame, offset, end - offset)?;
                let (consolidated, elim) = consolidate_z_batch(&chunk)?;
                total_eliminated += elim;
                p.push(consolidated);
                pending_start = end;
            }
        }
        let Some(mut parts) = parts else {
            self.bypasses += 1;
            return Ok((frame, 0, false));
        };
        if pending_start < num_rows {
            parts.push(slice_deltaring_batch(&frame, pending_start, num_rows - pending_start)?);
        }
        let merged = concat_deltaring_batches(frame.envelope, &parts)?;
        self.combined_batches += 1;
        self.rows_eliminated += total_eliminated;
        Ok((merged, total_eliminated, true))
    }
}

fn slice_deltaring_batch(frame: &DeltaBatch, offset: usize, len: usize) -> Result<DeltaBatch, CoreError> {
    let payload = frame.payload.slice(offset, len);
    let z_weights = frame.z_weights.as_ref().map(|w| w.slice(offset, len));
    let dlq_mask = frame.dlq_mask.as_ref().map(|m| m.slice(offset, len)).filter(|m| m.count_set_bits() > 0);
    let mut chunk = DeltaBatch::try_new(frame.envelope, payload, dlq_mask, z_weights)?;
    if chunk.dlq_mask.is_some() && !frame.dlq_entries.is_empty() {
        let (start, end) = (offset as u32, (offset + len) as u32);
        chunk.dlq_entries = frame.dlq_entries.iter()
            .filter(|e| e.row_offset >= start && e.row_offset < end)
            .map(|e| DlqEntry { row_offset: e.row_offset - start, code: e.code })
            .collect();
    }
    Ok(chunk)
}

fn concat_deltaring_batches(envelope: FrameEnvelope, parts: &[DeltaBatch]) -> Result<DeltaBatch, CoreError> {
    let schema = parts[0].payload.schema();
    let payload = concat_batches(&schema, parts.iter().map(|p| &p.payload))?;
    let total_rows = payload.num_rows();
    let z_weights = if parts.iter().any(|p| p.z_weights.is_some()) {
        let mut ws = Vec::with_capacity(total_rows);
        for p in parts {
            if let Some(ref w) = p.z_weights { ws.extend_from_slice(w.as_ref()); }
            else { ws.resize(ws.len() + p.num_rows(), 1); }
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
            if let Some(ref m) = p.dlq_mask { builder.append_buffer(m); }
            else { builder.append_n(p.num_rows(), false); }
            for e in &p.dlq_entries {
                dlq_entries.push(DlqEntry { row_offset: row_base + e.row_offset, code: e.code });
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

#[cfg(test)]
mod tests {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{Field, Schema};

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

        // 1,024-row uniform batch (100 distinct keys -> max 1% << 50% activate_ratio).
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

        // observe_only on a second 1,024-row batch must reuse the exact same cached RowConverter.
        let batch2 = make_i64_batch((0..1024).map(|i| i % 100).collect(), None);
        combiner.observe_only(&batch2).unwrap();
        let conv_ptr2 = Arc::as_ptr(&combiner.detector.cached_converter.as_ref().unwrap().1);
        assert_eq!(conv_ptr1, conv_ptr2, "RowConverter must be cached and reused for identical schema");

        // Now feed a heavily skewed 512-row batch (80% key 7) -> activates mid-batch and combines!
        let skewed: Vec<i64> = (0..512).map(|i| if i % 5 != 0 { 7 } else { i as i64 }).collect();
        let (comb_out, comb_elim, was_combined) =
            combiner.maybe_combine(make_i64_batch(skewed, Some(vec![1; 512])), true).unwrap();
        assert!(was_combined);
        assert!(combiner.active);
        assert!(comb_elim > 0);
        assert!(comb_out.num_rows() < 512);
    }
}
