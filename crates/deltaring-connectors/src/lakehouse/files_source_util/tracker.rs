//! In-place emission ledger backing `v: 2` incremental `SplitCursor`s with `O(1)` amortized
//! incremental JSON append (Option A: zero `BTreeMap` clones and zero per-split `serde_json`
//! re-serialization within a single active bucket). Note: because `SplitEnumerator` returns an
//! owned `OpaqueCursor(Vec<u8>)` persisted into `sync_manifest.json` per split, total copied and
//! written cursor bytes across `M` files in one 60s window remain `Theta(M^2)` without a separate
//! append-only cursor-delta sidecar (Option B).

use std::collections::HashMap;
use std::io::Write;
use std::sync::Mutex;

use deltaring_connector::OpaqueCursor;

use super::{
    key_hash128_hex, FilesIncrementalCursor, FilesSplitCursor, MAX_TRACKED_KEYS_PER_WINDOW,
    MTIME_SKEW_WINDOW_MS,
};

struct CachedCursorState {
    seq: u64,
    inc: FilesIncrementalCursor,
    json_buf: Vec<u8>,
    json_dirty: bool,
}

/// Append-only emission ledger backing `O(1)` `v: 2` incremental `SplitCursor`s with lossless
/// warm mid-poll resume extraction (never reconstructing seen keys from `discovered_objects`).
#[derive(Default)]
pub(crate) struct FilesEmitTracker {
    emitted_log: Vec<(String, String, Option<i64>)>,
    key_to_seq: HashMap<String, u64>,
    cached_inc: Mutex<Option<CachedCursorState>>,
}

impl FilesEmitTracker {
    pub(crate) fn clear(&mut self) {
        self.emitted_log.clear();
        self.key_to_seq.clear();
        *self.cached_inc.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(crate) fn record_emitted(&mut self, key: &str, mtime_ms: Option<i64>) -> u64 {
        if let Some(&seq) = self.key_to_seq.get(key) {
            let idx = (seq - 1) as usize;
            if self.emitted_log.get(idx).is_some_and(|(_, _, mt)| *mt == mtime_ms) {
                return seq;
            }
        }
        let seq = self.emitted_log.len() as u64 + 1;
        self.emitted_log.push((key.to_string(), key_hash128_hex(key), mtime_ms));
        self.key_to_seq.insert(key.to_string(), seq);
        seq
    }

    pub(crate) fn match_emit_seq(&self, sc: &FilesSplitCursor) -> Option<u64> {
        let seq = sc.emit_seq?;
        let idx = usize::try_from(seq.checked_sub(1)?).ok()?;
        let (k, _, mt) = self.emitted_log.get(idx)?;
        (k == &sc.last_key && *mt == sc.last_mtime_ms).then_some(seq)
    }

    fn apply_entry(
        state: &mut CachedCursorState,
        key: &str,
        h: &str,
        mtime_ms: Option<i64>,
    ) -> Result<(), deltaring_connector::ConnectorError> {
        match mtime_ms {
            Some(ts) => {
                if let Some(hw) = state.inc.high_water_mtime_ms {
                    if ts <= hw {
                        if ts < hw.saturating_sub(MTIME_SKEW_WINDOW_MS) {
                            if state.inc.v != 3 {
                                state.inc.v = 3;
                                state.json_dirty = true;
                            }
                            return Ok(());
                        }
                        if let Some(&old_ts) = state.inc.seen_in_window.get(h) {
                            if old_ts == ts && state.inc.v == 3 {
                                return Ok(());
                            }
                            state.inc.v = 3;
                            state.inc.seen_in_window.insert(h.to_string(), ts);
                            state.json_dirty = true;
                            return Ok(());
                        }
                        if state.inc.seen_in_window.len() >= MAX_TRACKED_KEYS_PER_WINDOW {
                            return state.inc.record_object_with_hash(key, h, Some(ts));
                        }
                        let can_append = !state.json_dirty
                            && state.inc.v == 3
                            && !state.inc.seen_in_window.is_empty()
                            && state.inc.seen_hashes.is_empty()
                            && state.json_buf.ends_with(b"}}")
                            && h.bytes().all(|b| b.is_ascii_hexdigit());
                        state.inc.seen_in_window.insert(h.to_string(), ts);
                        if can_append {
                            let new_len = state.json_buf.len() - 2;
                            state.json_buf.truncate(new_len);
                            let _ = write!(&mut state.json_buf, ",\"{h}\":{ts}}}}}");
                        } else {
                            state.json_dirty = true;
                        }
                        return Ok(());
                    }
                }
                state.inc.record_object_with_hash(key, h, Some(ts))?;
                state.json_dirty = true;
                Ok(())
            }
            None => {
                if state.inc.seen_hashes.contains(h) {
                    if state.inc.v != 3 {
                        state.inc.v = 3;
                        state.json_dirty = true;
                    }
                    return Ok(());
                }
                if state.inc.seen_hashes.len() >= MAX_TRACKED_KEYS_PER_WINDOW {
                    return state.inc.record_object_with_hash(key, h, None);
                }
                let can_append = !state.json_dirty
                    && state.inc.v == 3
                    && state.inc.seen_in_window.is_empty()
                    && !state.inc.seen_hashes.is_empty()
                    && state.json_buf.ends_with(b"]}")
                    && h.bytes().all(|b| b.is_ascii_hexdigit());
                state.inc.record_object_with_hash(key, h, None)?;
                if can_append {
                    let new_len = state.json_buf.len() - 2;
                    state.json_buf.truncate(new_len);
                    let _ = write!(&mut state.json_buf, ",\"{h}\"]}}");
                } else {
                    state.json_dirty = true;
                }
                Ok(())
            }
        }
    }

    fn build_resume_cursor(
        &self,
        seq: u64,
        base_inc: Option<&FilesIncrementalCursor>,
    ) -> Option<OpaqueCursor> {
        let seq_usize = usize::try_from(seq).ok()?;
        if seq_usize > self.emitted_log.len() {
            return None;
        }
        let mut guard = self.cached_inc.lock().unwrap_or_else(|e| e.into_inner());
        let needs_reset = guard.as_ref().is_none_or(|c| c.seq > seq);
        if needs_reset {
            *guard = Some(CachedCursorState {
                seq: 0,
                inc: base_inc.cloned().unwrap_or_else(FilesIncrementalCursor::new_v3),
                json_buf: Vec::new(),
                json_dirty: true,
            });
        }
        let state = guard.as_mut()?;
        let start = usize::try_from(state.seq).ok()?;
        for (k, h, mt) in &self.emitted_log[start..seq_usize] {
            if Self::apply_entry(state, k, h, *mt).is_err() {
                *guard = None;
                return None;
            }
            state.seq += 1;
        }
        if state.json_dirty {
            match serde_json::to_vec(&state.inc) {
                Ok(buf) => {
                    state.json_buf = buf;
                    state.json_dirty = false;
                }
                Err(_) => return None,
            }
        }
        Some(OpaqueCursor::opaque_token(state.json_buf.clone()))
    }
}

pub(crate) fn extract_files_resume_cursor(
    cursor_bytes: &[u8],
    base_inc: Option<&FilesIncrementalCursor>,
    tracker: &FilesEmitTracker,
) -> Option<OpaqueCursor> {
    let parsed: FilesSplitCursor = serde_json::from_slice(cursor_bytes).ok()?;
    if parsed.v == 1 {
        return parsed.incremental.and_then(|inc| inc.to_opaque().ok());
    }
    if parsed.v != 2 || !parsed.is_incremental {
        return None;
    }
    let seq = tracker.match_emit_seq(&parsed)?;
    tracker.build_resume_cursor(seq, base_inc)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_val(cur: &OpaqueCursor) -> (FilesIncrementalCursor, serde_json::Value) {
        let inc = FilesIncrementalCursor::from_opaque(cur).unwrap();
        let val: serde_json::Value = serde_json::from_slice(cur.raw_bytes()).unwrap();
        (inc, val)
    }

    #[test]
    fn r7_rl_4_incremental_json_append_matches_serde_json_value_and_rebuilds_cleanly() {
        // 1) Sequential emit of 2,050 keys starting from high_water_mtime_ms=Some(1000) with empty seen_in_window.
        let mut base = FilesIncrementalCursor::new_v3();
        base.high_water_mtime_ms = Some(1000);
        let mut tracker = FilesEmitTracker::default();
        let mut ref_inc = base.clone();
        for i in 0..2_050usize {
            let key = format!("part/file_{i:05}.parquet");
            let ts = 1000 - (i as i64 % 500);
            let seq = tracker.record_emitted(&key, Some(ts));
            ref_inc.record_object(&key, Some(ts)).unwrap();
            if i == 0 || i == 1 || i == 2_049 {
                let got = tracker.build_resume_cursor(seq, Some(&base)).unwrap();
                let (got_inc, got_val) = decode_val(&got);
                let ref_bytes = serde_json::to_vec(&ref_inc).unwrap();
                let ref_val: serde_json::Value = serde_json::from_slice(&ref_bytes).unwrap();
                assert_eq!(got_inc.high_water_mtime_ms, ref_inc.high_water_mtime_ms);
                assert_eq!(got_inc.seen_in_window, ref_inc.seen_in_window);
                assert_eq!(got_inc.seen_hashes, ref_inc.seen_hashes);
                assert_eq!(got_val, ref_val);
            } else {
                let _ = tracker.build_resume_cursor(seq, Some(&base)).unwrap();
            }
        }

        // Out-of-window mtime_ms is a strict no-op.
        let old_seq = tracker.record_emitted("part/ancient.parquet", Some(1000 - MTIME_SKEW_WINDOW_MS - 1));
        let got_old = tracker.build_resume_cursor(old_seq, Some(&base)).unwrap();
        let (got_old_inc, got_old_val) = decode_val(&got_old);
        assert_eq!(got_old_inc.seen_in_window, ref_inc.seen_in_window);
        assert_eq!(got_old_val, serde_json::from_slice::<serde_json::Value>(&serde_json::to_vec(&ref_inc).unwrap()).unwrap());

        // 2) Full-rebuild paths must match serde_json::to_vec(&ref_inc) byte-for-byte.
        // (a) Backward seek
        let bw = tracker.build_resume_cursor(5, Some(&base)).unwrap();
        let mut bw_ref = base.clone();
        for i in 0..5usize {
            bw_ref.record_object(&format!("part/file_{i:05}.parquet"), Some(1000 - (i as i64 % 500))).unwrap();
        }
        assert_eq!(bw.raw_bytes(), serde_json::to_vec(&bw_ref).unwrap().as_slice());

        // (b) mtime advance + prune
        let adv_seq = tracker.record_emitted("part/new.parquet", Some(1000 + MTIME_SKEW_WINDOW_MS + 10));
        let adv = tracker.build_resume_cursor(adv_seq, Some(&base)).unwrap();
        let mut adv_ref = ref_inc.clone();
        adv_ref.record_object("part/new.parquet", Some(1000 + MTIME_SKEW_WINDOW_MS + 10)).unwrap();
        assert_eq!(adv.raw_bytes(), serde_json::to_vec(&adv_ref).unwrap().as_slice());

        // (c) Duplicate key mtime update (same key, newer mtime within window)
        let dup_seq = tracker.record_emitted("part/new.parquet", Some(1000 + MTIME_SKEW_WINDOW_MS + 5));
        let dup = tracker.build_resume_cursor(dup_seq, Some(&base)).unwrap();
        adv_ref.record_object("part/new.parquet", Some(1000 + MTIME_SKEW_WINDOW_MS + 5)).unwrap();
        assert_eq!(dup.raw_bytes(), serde_json::to_vec(&adv_ref).unwrap().as_slice());

        // (d) Mixed seen_in_window + seen_hashes rebuilds byte-for-byte
        let mix_seq = tracker.record_emitted("part/no_mtime.parquet", None);
        let mix = tracker.build_resume_cursor(mix_seq, Some(&base)).unwrap();
        adv_ref.record_object("part/no_mtime.parquet", None).unwrap();
        assert_eq!(mix.raw_bytes(), serde_json::to_vec(&adv_ref).unwrap().as_slice());

        // (e) seen_hashes-only sequential append matches serde_json::Value
        let mut h_tracker = FilesEmitTracker::default();
        let mut h_ref = FilesIncrementalCursor::new_v3();
        for i in 0..32usize {
            let k = format!("no_ts/{i:03}.jsonl");
            let s = h_tracker.record_emitted(&k, None);
            h_ref.record_object(&k, None).unwrap();
            let got = h_tracker.build_resume_cursor(s, None).unwrap();
            let (gi, mut gv) = decode_val(&got);
            assert_eq!(gi.seen_hashes, h_ref.seen_hashes);
            let mut rv: serde_json::Value = serde_json::from_slice(&serde_json::to_vec(&h_ref).unwrap()).unwrap();
            if let Some(arr) = gv.get_mut("seen_hashes").and_then(serde_json::Value::as_array_mut) {
                arr.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            }
            if let Some(arr) = rv.get_mut("seen_hashes").and_then(serde_json::Value::as_array_mut) {
                arr.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            }
            assert_eq!(gv, rv);
        }
    }
}
