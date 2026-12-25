//! Pure-SoA `O(1)` append-only `Min`/`Max` scalar fast path with bounded-chunk append log
//! and exact signed Z-set retraction folding for [`EventTimeWindowCartridge`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeMap;

use deltaring_state::{VNodeBlobColumn, VNodePagedColumn, VNodeState};

pub(crate) const COL_W_START: &str = "__win_start";
pub(crate) const COL_W_END: &str = "__win_end";
pub(crate) const COL_COUNT: &str = "__win_count";
pub(crate) const COL_SUM: &str = "__win_sum";
pub(crate) const COL_KEY_ROW: &str = "__win_key_row";
pub(crate) const COL_MIN: &str = "__win_min";
pub(crate) const COL_MAX: &str = "__win_max";
pub(crate) const COL_EXT_FLAGS: &str = "__win_ext_flags";
pub(crate) const COL_EXTREMES: &str = "__win_extremes";
pub(crate) const COL_EXT_BLK: &str = "__win_ext_blk";

/// Grouped SoA columns taken once per batch/watermark for `EventTimeWindowCartridge`.
pub(crate) struct WindowCols {
    pub(crate) w_start_col: VNodePagedColumn<i64>,
    pub(crate) w_end_col: VNodePagedColumn<i64>,
    pub(crate) count_col: VNodePagedColumn<i64>,
    pub(crate) sum_col: VNodePagedColumn<f64>,
    pub(crate) key_row_col: VNodeBlobColumn,
    pub(crate) ext_cols: Option<ExtremesCols>,
}

impl WindowCols {
    pub(crate) fn take(state: &mut VNodeState, needs_extremes: bool) -> Self {
        Self {
            w_start_col: state.take_i64_col(COL_W_START),
            w_end_col: state.take_i64_col(COL_W_END),
            count_col: state.take_i64_col(COL_COUNT),
            sum_col: state.take_f64_col(COL_SUM),
            key_row_col: state.take_blob_col(COL_KEY_ROW),
            ext_cols: needs_extremes.then(|| ExtremesCols::take(state)),
        }
    }

    pub(crate) fn put(self, state: &mut VNodeState) {
        state.put_i64_col(COL_W_START, self.w_start_col);
        state.put_i64_col(COL_W_END, self.w_end_col);
        state.put_i64_col(COL_COUNT, self.count_col);
        state.put_f64_col(COL_SUM, self.sum_col);
        state.put_blob_col(COL_KEY_ROW, self.key_row_col);
        if let Some(ec) = self.ext_cols {
            ec.put(state);
        }
    }

    #[inline]
    pub(crate) fn reset_and_retire(&mut self, state: &mut VNodeState, eid: u32) {
        self.w_start_col.reset_slot(eid);
        self.w_end_col.reset_slot(eid);
        self.count_col.reset_slot(eid);
        self.sum_col.reset_slot(eid);
        self.key_row_col.reset_slot(eid);
        if let Some(ref mut ec) = self.ext_cols {
            ec.retire_window(state, eid);
        }
        state.index.retire_entity(eid);
    }
}

const EXT_BLK_KEY_TAG: u8 = 0x04;
const SCALAR_EXT_SEQ: &str = "__win_ext_seq";
const EXT_EMPTY: i64 = 0;
pub(crate) const EXT_APPEND_ONLY: i64 = 1;
pub(crate) const EXT_RETRACTED: i64 = 2;

const EXTREME_ENTRY_BYTES: usize = 16;
const TAIL_CHUNK_SOFT_CAP_ENTRIES: usize = 256;
const MAX_NEW_CHUNK_ENTRIES: usize = 4096;

/// Grouped SoA columns backing `EventTimeWindowCartridge` `Min`/`Max` tracking.
pub(crate) struct ExtremesCols {
    pub(crate) min_col: VNodePagedColumn<f64>,
    pub(crate) max_col: VNodePagedColumn<f64>,
    pub(crate) flags_col: VNodePagedColumn<i64>,
    pub(crate) dir_col: VNodeBlobColumn,
    pub(crate) blk_col: VNodeBlobColumn,
}

impl ExtremesCols {
    pub(crate) fn take(state: &mut VNodeState) -> Self {
        Self {
            min_col: state.take_f64_col(COL_MIN),
            max_col: state.take_f64_col(COL_MAX),
            flags_col: state.take_i64_col(COL_EXT_FLAGS),
            dir_col: state.take_blob_col(COL_EXTREMES),
            blk_col: state.take_blob_col(COL_EXT_BLK),
        }
    }

    pub(crate) fn put(self, state: &mut VNodeState) {
        state.put_f64_col(COL_MIN, self.min_col);
        state.put_f64_col(COL_MAX, self.max_col);
        state.put_i64_col(COL_EXT_FLAGS, self.flags_col);
        state.put_blob_col(COL_EXTREMES, self.dir_col);
        state.put_blob_col(COL_EXT_BLK, self.blk_col);
    }

    /// Updates scalar `min`/`max` in `O(1)` for append-only rows and buffers `(ord, w)` for
    /// single-shot per-batch chunk persistence (zero per-row `VNodeBlobColumn` writes).
    #[inline]
    pub(crate) fn record_row(
        &mut self,
        eid: u32,
        val: f64,
        w64: i64,
        batch_ext: &mut BTreeMap<u32, Vec<(u64, i64)>>,
    ) {
        if w64 > 0 {
            let norm = normalize_zero(val);
            match self.flags_col.get(eid) {
                EXT_EMPTY => {
                    self.min_col.write(eid, norm);
                    self.max_col.write(eid, norm);
                    self.flags_col.write(eid, EXT_APPEND_ONLY);
                }
                EXT_APPEND_ONLY => {
                    if norm < self.min_col.get(eid) {
                        self.min_col.write(eid, norm);
                    }
                    if norm > self.max_col.get(eid) {
                        self.max_col.write(eid, norm);
                    }
                }
                _ => {}
            }
        } else {
            self.flags_col.write(eid, EXT_RETRACTED);
        }
        batch_ext
            .entry(eid)
            .or_default()
            .push((f64_to_ordered_u64(val), w64));
    }

    /// Flushes all buffered per-window extreme entries into bounded chunks (<= 4 KB tail rewrite).
    pub(crate) fn flush_batch(
        &mut self,
        state: &mut VNodeState,
        batch_ext: BTreeMap<u32, Vec<(u64, i64)>>,
        buf: &mut Vec<u8>,
    ) {
        for (eid, entries) in batch_ext {
            if entries.is_empty() {
                continue;
            }
            let mut idx = 0usize;
            if let Some(dir) = self.dir_col.get_bytes(eid) {
                if dir.len() >= 4 {
                    let off = dir.len() - 4;
                    let tail_eid = u32::from_le_bytes([dir[off], dir[off + 1], dir[off + 2], dir[off + 3]]);
                    let tail_bytes = self.blk_col.get_bytes(tail_eid).unwrap_or(&[]);
                    let tail_n = tail_bytes.len() / EXTREME_ENTRY_BYTES;
                    if tail_n < TAIL_CHUNK_SOFT_CAP_ENTRIES {
                        let take = (TAIL_CHUNK_SOFT_CAP_ENTRIES - tail_n).min(entries.len());
                        buf.clear();
                        buf.reserve(tail_bytes.len() + take * EXTREME_ENTRY_BYTES);
                        buf.extend_from_slice(tail_bytes);
                        encode_entries(&entries[..take], buf);
                        self.blk_col.write_bytes(tail_eid, buf);
                        idx = take;
                    }
                }
            }
            if idx < entries.len() {
                let mut dir = self.dir_col.get_bytes(eid).map_or_else(Vec::new, |b| b.to_vec());
                while idx < entries.len() {
                    let take = (entries.len() - idx).min(MAX_NEW_CHUNK_ENTRIES);
                    buf.clear();
                    buf.reserve(take * EXTREME_ENTRY_BYTES);
                    encode_entries(&entries[idx..idx + take], buf);
                    let blk_eid = alloc_ext_chunk(state, &mut self.blk_col, buf);
                    dir.extend_from_slice(&blk_eid.to_le_bytes());
                    idx += take;
                }
                self.dir_col.write_bytes(eid, &dir);
            }
        }
    }

    /// Returns `true` iff every distinct value in `eid` (persisted + `pending`) cancels to weight `0`.
    pub(crate) fn is_window_empty(&self, eid: u32, pending: Option<&[(u64, i64)]>) -> bool {
        let mut weights = self.fold_weights_map(eid);
        if let Some(items) = pending {
            for &(ord, w) in items {
                let e = weights.entry(ord).or_insert(0);
                *e = e.saturating_add(w);
            }
        }
        weights.values().all(|&w| w == 0)
    }

    /// Computes `(min, max)` for closing window `eid`: `O(1)` scalar read for append-only windows,
    /// exact deterministic `BTreeMap` fold across bounded chunks when retractions occurred.
    pub(crate) fn compute_min_max(&self, eid: u32) -> (f64, f64) {
        if self.flags_col.get(eid) == EXT_APPEND_ONLY {
            return (self.min_col.get(eid), self.max_col.get(eid));
        }
        let weights = self.fold_weights_map(eid);
        let min_val = weights
            .iter()
            .find(|&(_, &w)| w > 0)
            .map_or(0.0, |(&ord, _)| ordered_u64_to_f64(ord));
        let max_val = weights
            .iter()
            .rev()
            .find(|&(_, &w)| w > 0)
            .map_or(0.0, |(&ord, _)| ordered_u64_to_f64(ord));
        (min_val, max_val)
    }

    /// Retires all chunk entities belonging to `eid` and resets all extremes slots for `eid`.
    pub(crate) fn retire_window(&mut self, state: &mut VNodeState, eid: u32) {
        let chunk_eids: Vec<u32> = self.dir_col.get_bytes(eid).map_or_else(Vec::new, |dir| {
            dir.as_chunks::<4>()
                .0
                .iter()
                .map(|c| u32::from_le_bytes(*c))
                .collect()
        });
        for blk_eid in chunk_eids {
            self.blk_col.reset_slot(blk_eid);
            state.index.retire_entity(blk_eid);
        }
        self.dir_col.reset_slot(eid);
        self.min_col.reset_slot(eid);
        self.max_col.reset_slot(eid);
        self.flags_col.reset_slot(eid);
    }

    fn fold_weights_map(&self, eid: u32) -> BTreeMap<u64, i64> {
        let mut weights = BTreeMap::new();
        let Some(dir) = self.dir_col.get_bytes(eid) else {
            return weights;
        };
        for c in dir.as_chunks::<4>().0 {
            let blk_eid = u32::from_le_bytes(*c);
            if let Some(blk) = self.blk_col.get_bytes(blk_eid) {
                for rec in blk.as_chunks::<EXTREME_ENTRY_BYTES>().0 {
                    let ord = u64::from_le_bytes(rec[..8].try_into().expect("8B"));
                    let w = i64::from_le_bytes(rec[8..16].try_into().expect("8B"));
                    let entry = weights.entry(ord).or_insert(0i64);
                    *entry = entry.saturating_add(w);
                }
            }
        }
        weights
    }
}

fn alloc_ext_chunk(state: &mut VNodeState, blk_col: &mut VNodeBlobColumn, bytes: &[u8]) -> u32 {
    let seq = state.get_scalar_i64(SCALAR_EXT_SEQ).unwrap_or(0) as u64;
    state.set_scalar_i64(SCALAR_EXT_SEQ, seq.wrapping_add(1) as i64);
    let mut key = [0u8; 9];
    key[0] = EXT_BLK_KEY_TAG;
    key[1..9].copy_from_slice(&seq.to_le_bytes());
    let eid = state.index.resolve_bytes(&key);
    blk_col.write_bytes(eid, bytes);
    eid
}

#[inline]
fn encode_entries(entries: &[(u64, i64)], out: &mut Vec<u8>) {
    for &(ord, w) in entries {
        out.extend_from_slice(&ord.to_le_bytes());
        out.extend_from_slice(&w.to_le_bytes());
    }
}

#[inline]
fn normalize_zero(v: f64) -> f64 {
    if v == 0.0 { 0.0 } else { v }
}

#[inline]
pub(crate) fn f64_to_ordered_u64(v: f64) -> u64 {
    let bits = if v == 0.0 { 0.0f64.to_bits() } else { v.to_bits() };
    if (bits >> 63) != 0 { !bits } else { bits ^ (1u64 << 63) }
}

#[inline]
pub(crate) fn ordered_u64_to_f64(ord: u64) -> f64 {
    let bits = if (ord >> 63) != 0 { ord ^ (1u64 << 63) } else { !ord };
    f64::from_bits(bits)
}
