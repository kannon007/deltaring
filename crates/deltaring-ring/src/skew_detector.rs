//! Deterministic row-windowed Misra-Gries (`k` fixed reusable slots) heavy-hitter frequency tracker.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryViewArray, StringViewArray};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::DataType;
use deltaring_core::{CoreError, DeltaBatch};

use crate::checkpoint_manifest::SkewCombinerSnapshot;

pub const DEFAULT_MISRA_GRIES_SLOTS: usize = 16;
pub const DEFAULT_ACTIVATE_RATIO: f64 = 0.30;
pub const DEFAULT_DEACTIVATE_RATIO: f64 = 0.15;
pub const DEFAULT_WINDOW_ROWS: u64 = 1024;
const INLINE_KEY_CAP: usize = 24;

/// Fixed reusable Misra-Gries slot avoiding per-eviction heap allocation/free churn.
#[derive(Clone, Debug)]
struct FrequencySlot {
    count: u64,
    is_null: bool,
    inline_len: u8,
    inline_buf: [u8; INLINE_KEY_CAP],
    overflow: Vec<u8>,
}

impl FrequencySlot {
    fn empty() -> Self {
        Self {
            count: 0,
            is_null: false,
            inline_len: 0,
            inline_buf: [0u8; INLINE_KEY_CAP],
            overflow: Vec::new(),
        }
    }

    #[inline(always)]
    fn key_opt(&self) -> Option<&[u8]> {
        if self.is_null {
            None
        } else if self.inline_len == u8::MAX {
            Some(self.overflow.as_slice())
        } else {
            Some(&self.inline_buf[..self.inline_len as usize])
        }
    }

    #[inline(always)]
    fn matches(&self, key: Option<&[u8]>) -> bool {
        match key {
            None => self.is_null,
            Some(bytes) => {
                if self.is_null {
                    return false;
                }
                if self.inline_len == u8::MAX {
                    self.overflow.as_slice() == bytes
                } else {
                    &self.inline_buf[..self.inline_len as usize] == bytes
                }
            }
        }
    }

    #[inline(always)]
    fn assign(&mut self, key: Option<&[u8]>, count: u64) {
        self.count = count;
        match key {
            None => {
                self.is_null = true;
                self.inline_len = 0;
            }
            Some(bytes) if bytes.len() <= INLINE_KEY_CAP => {
                self.is_null = false;
                self.inline_len = bytes.len() as u8;
                self.inline_buf[..bytes.len()].copy_from_slice(bytes);
            }
            Some(bytes) => {
                self.is_null = false;
                self.inline_len = u8::MAX;
                self.overflow.clear();
                self.overflow.extend_from_slice(bytes);
            }
        }
    }
}

pub(crate) enum BatchKeys<'a> {
    StrView(&'a StringViewArray),
    BinView(&'a BinaryViewArray),
    Encoded { rows: Rows, single_nulls: Option<ArrayRef> },
}

/// Deterministic row-windowed Misra-Gries (`k` fixed reusable slots) heavy-hitter frequency tracker
/// with hysteresis (`activate_ratio` / `deactivate_ratio`).
#[derive(Clone, Debug)]
pub struct HeavyHitterDetector {
    activate_ratio: f64,
    deactivate_ratio: f64,
    window_rows: u64,
    slots: Vec<FrequencySlot>,
    window_observed: u64,
    active: bool,
    activations: u64,
    last_hot_ratio: f64,
    last_hot_key: Option<Vec<u8>>,
    pub(crate) cached_converter: Option<(Vec<DataType>, Arc<RowConverter>)>,
    cols_scratch: Vec<ArrayRef>,
    dtypes_scratch: Vec<DataType>,
}

impl HeavyHitterDetector {
    /// Constructs a validated deterministic Misra-Gries detector.
    pub fn new(
        max_slots: usize,
        activate_ratio: f64,
        deactivate_ratio: f64,
        window_rows: u64,
    ) -> Result<Self, CoreError> {
        if max_slots == 0 || window_rows == 0 {
            return Err(CoreError::SchemaConflict {
                reason: "HeavyHitterDetector requires max_slots >= 1 and window_rows >= 1".into(),
            });
        }
        if !activate_ratio.is_finite()
            || !deactivate_ratio.is_finite()
            || deactivate_ratio <= 0.0
            || deactivate_ratio > activate_ratio
            || activate_ratio > 1.0
        {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "invalid ratios deactivate={deactivate_ratio}, activate={activate_ratio} (need 0 < deactivate <= activate <= 1)"
                ),
            });
        }
        Ok(Self {
            activate_ratio,
            deactivate_ratio,
            window_rows,
            slots: vec![FrequencySlot::empty(); max_slots],
            window_observed: 0,
            active: false,
            activations: 0,
            last_hot_ratio: 0.0,
            last_hot_key: None,
            cached_converter: None,
            cols_scratch: Vec::new(),
            dtypes_scratch: Vec::new(),
        })
    }

    pub fn with_defaults() -> Self {
        Self {
            activate_ratio: DEFAULT_ACTIVATE_RATIO,
            deactivate_ratio: DEFAULT_DEACTIVATE_RATIO,
            window_rows: DEFAULT_WINDOW_ROWS,
            slots: vec![FrequencySlot::empty(); DEFAULT_MISRA_GRIES_SLOTS],
            window_observed: 0,
            active: false,
            activations: 0,
            last_hot_ratio: 0.0,
            last_hot_key: None,
            cached_converter: None,
            cols_scratch: Vec::new(),
            dtypes_scratch: Vec::new(),
        }
    }

    /// Observes a single canonical key (`None` = SQL `NULL`, `Some(bytes)` = non-null bytes).
    /// Evaluates hysteresis at every exact `window_rows` boundary and returns `self.active`.
    #[inline]
    pub fn observe_key(&mut self, key: Option<&[u8]>) -> bool {
        let mut first_free: Option<usize> = None;
        let mut hit_idx: Option<usize> = None;
        for (i, slot) in self.slots.iter().enumerate() {
            if slot.count == 0 {
                if first_free.is_none() {
                    first_free = Some(i);
                }
            } else if slot.matches(key) {
                hit_idx = Some(i);
                break;
            }
        }
        if let Some(i) = hit_idx {
            self.slots[i].count += 1;
        } else if let Some(free_idx) = first_free {
            self.slots[free_idx].assign(key, 1);
        } else {
            for slot in &mut self.slots {
                slot.count -= 1;
            }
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
            .filter(|s| s.count > 0)
            .max_by(|a, b| a.count.cmp(&b.count).then_with(|| b.key_opt().cmp(&a.key_opt())));
        let max_count = best.map_or(0, |s| s.count);
        let ratio = (max_count as f64) / (self.window_observed as f64);
        self.last_hot_ratio = ratio;
        self.last_hot_key = best.and_then(|s| s.key_opt().map(|b| b.to_vec()));
        if !self.active && ratio >= self.activate_ratio {
            self.active = true;
            self.activations += 1;
        } else if self.active && ratio < self.deactivate_ratio {
            self.active = false;
        }
        for slot in &mut self.slots {
            slot.count = 0;
        }
        self.window_observed = 0;
    }

    pub(crate) fn resolve_batch_keys<'a>(
        &mut self,
        batch: &'a DeltaBatch,
        key_columns: &[String],
    ) -> Result<BatchKeys<'a>, CoreError> {
        if key_columns.is_empty() {
            return Err(CoreError::SchemaConflict {
                reason: "HeavyHitterDetector requires at least one key column".into(),
            });
        }
        if key_columns.len() == 1 {
            let col = batch
                .payload
                .column_by_name(&key_columns[0])
                .ok_or_else(|| CoreError::ColumnNotFound(key_columns[0].clone()))?;
            if let Some(sv) = col.as_any().downcast_ref::<StringViewArray>() {
                return Ok(BatchKeys::StrView(sv));
            }
            if let Some(bv) = col.as_any().downcast_ref::<BinaryViewArray>() {
                return Ok(BatchKeys::BinView(bv));
            }
        }
        self.cols_scratch.clear();
        self.dtypes_scratch.clear();
        for name in key_columns {
            let col = batch
                .payload
                .column_by_name(name)
                .ok_or_else(|| CoreError::ColumnNotFound(name.clone()))?;
            self.dtypes_scratch.push(col.data_type().clone());
            self.cols_scratch.push(col.clone());
        }
        let converter = match self.cached_converter {
            Some((ref cached_dt, ref conv)) if *cached_dt == self.dtypes_scratch => Arc::clone(conv),
            _ => {
                let sort_fields = self
                    .dtypes_scratch
                    .iter()
                    .map(|dt| SortField::new(dt.clone()))
                    .collect();
                let conv = Arc::new(RowConverter::new(sort_fields)?);
                self.cached_converter = Some((self.dtypes_scratch.clone(), Arc::clone(&conv)));
                conv
            }
        };
        let rows = converter.convert_columns(&self.cols_scratch)?;
        let single_nulls = (self.cols_scratch.len() == 1).then(|| self.cols_scratch.swap_remove(0));
        self.cols_scratch.clear();
        Ok(BatchKeys::Encoded { rows, single_nulls })
    }

    pub(crate) fn observe_keys_range(&mut self, keys: &BatchKeys<'_>, start: usize, end: usize) -> bool {
        match keys {
            BatchKeys::StrView(sv) => {
                if sv.null_count() == 0 {
                    for r in start..end {
                        self.observe_key(Some(sv.value(r).as_bytes()));
                    }
                } else {
                    for r in start..end {
                        self.observe_key(sv.is_valid(r).then(|| sv.value(r).as_bytes()));
                    }
                }
            }
            BatchKeys::BinView(bv) => {
                if bv.null_count() == 0 {
                    for r in start..end {
                        self.observe_key(Some(bv.value(r)));
                    }
                } else {
                    for r in start..end {
                        self.observe_key(bv.is_valid(r).then(|| bv.value(r)));
                    }
                }
            }
            BatchKeys::Encoded { rows, single_nulls } => {
                for r in start..end {
                    if single_nulls.as_ref().is_some_and(|c| !c.is_valid(r)) {
                        self.observe_key(None);
                    } else {
                        self.observe_key(Some(rows.row(r).as_ref()));
                    }
                }
            }
        }
        self.active
    }

    /// Observes every row's key in `batch` over `key_columns`, using a zero-copy fast path
    /// for single `StringViewArray` / `BinaryViewArray` columns and a cached `arrow-row` converter otherwise.
    pub fn observe_batch(&mut self, batch: &DeltaBatch, key_columns: &[String]) -> Result<bool, CoreError> {
        if key_columns.is_empty() {
            return Err(CoreError::SchemaConflict {
                reason: "HeavyHitterDetector requires at least one key column".into(),
            });
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(self.active);
        }
        let keys = self.resolve_batch_keys(batch, key_columns)?;
        Ok(self.observe_keys_range(&keys, 0, num_rows))
    }

    pub(crate) fn snapshot_state(&self) -> SkewCombinerSnapshot {
        let mut slots: Vec<(Option<Vec<u8>>, u64)> = self
            .slots
            .iter()
            .filter(|s| s.count > 0)
            .map(|s| (s.key_opt().map(|b| b.to_vec()), s.count))
            .collect();
        slots.sort_by(|a, b| a.0.cmp(&b.0));
        SkewCombinerSnapshot {
            slots,
            window_observed: self.window_observed,
            active: self.active,
        }
    }

    pub(crate) fn restore_state(&mut self, snap: &SkewCombinerSnapshot) {
        for slot in &mut self.slots {
            slot.count = 0;
        }
        for (dst, (k, c)) in self.slots.iter_mut().zip(snap.slots.iter()) {
            dst.assign(k.as_deref(), *c);
        }
        self.window_observed = snap.window_observed;
        self.active = snap.active;
        self.last_hot_ratio = 0.0;
        self.last_hot_key = None;
    }

    pub(crate) fn reset_state(&mut self) {
        for slot in &mut self.slots {
            slot.count = 0;
        }
        self.window_observed = 0;
        self.active = false;
        self.activations = 0;
        self.last_hot_ratio = 0.0;
        self.last_hot_key = None;
    }

    #[inline] pub fn is_active(&self) -> bool { self.active }
    #[inline] pub fn activations(&self) -> u64 { self.activations }
    #[inline] pub fn last_hot_ratio(&self) -> f64 { self.last_hot_ratio }
    #[inline] pub fn last_hot_key(&self) -> Option<&[u8]> { self.last_hot_key.as_deref() }
    #[inline] pub fn window_observed(&self) -> u64 { self.window_observed }
    #[inline] pub fn window_rows(&self) -> u64 { self.window_rows }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heavy_hitter_detector_fixed_slots_zero_churn_and_exact_misra_gries_parity() {
        let max_slots = 4usize;
        let window_rows = 40u64;
        let mut det = HeavyHitterDetector::new(max_slots, 0.35, 0.15, window_rows).unwrap();
        let mut ref_map: std::collections::BTreeMap<Option<Vec<u8>>, u64> =
            std::collections::BTreeMap::new();
        let mut ref_obs = 0u64;
        let mut ref_active = false;

        let long_a = b"long_key_exceeding_24_bytes_inline_cap_alpha_0001".to_vec();
        let long_b = b"long_key_exceeding_24_bytes_inline_cap_bravo_0002".to_vec();
        let slots_ptr = det.slots.as_ptr();
        let mut trace_keys: Vec<Option<Vec<u8>>> = Vec::new();
        for i in 0..200u32 {
            let k = match i % 10 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(long_a.clone()),
                3 => Some(long_b.clone()),
                _ => Some(format!("uniform_k_{i:04}").into_bytes()),
            };
            trace_keys.push(k);
        }
        for i in 0..80u32 {
            trace_keys.push(if i % 5 < 3 {
                Some(long_a.clone())
            } else {
                Some(format!("s_{i}").into_bytes())
            });
        }
        for i in 0..80u32 {
            trace_keys.push(Some(format!("deact_{i:04}").into_bytes()));
        }

        for k in &trace_keys {
            let got_active = det.observe_key(k.as_deref());
            if let Some(c) = ref_map.get_mut(k) {
                *c += 1;
            } else if ref_map.len() < max_slots {
                ref_map.insert(k.clone(), 1);
            } else {
                for c in ref_map.values_mut() {
                    *c -= 1;
                }
                ref_map.retain(|_, c| *c > 0);
            }
            ref_obs += 1;
            if ref_obs >= window_rows {
                let best = ref_map
                    .iter()
                    .max_by(|a, b| a.1.cmp(b.1).then_with(|| b.0.cmp(a.0)));
                let ratio = best.map_or(0, |(_, &c)| c) as f64 / (ref_obs as f64);
                if !ref_active && ratio >= 0.35 {
                    ref_active = true;
                } else if ref_active && ratio < 0.15 {
                    ref_active = false;
                }
                assert_eq!(det.last_hot_key(), best.and_then(|(bk, _)| bk.as_deref()));
                ref_map.clear();
                ref_obs = 0;
            }
            assert_eq!(got_active, ref_active);
        }
        assert_eq!(det.slots.len(), max_slots);
        assert_eq!(det.slots.as_ptr(), slots_ptr, "fixed slot table must never reallocate");
    }
}
