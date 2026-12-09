//! Pure-SoA block-directory right-table history storage for `CausalAsOfJoinCartridge`.
//!
//! Symbol entity `[0x01, key_bytes]` -> `COL_DIR` stores sorted `12B` `(first_ts: i64, blk_eid: u32)`.
//! Leaf block `[0x02, seq: u64 LE]` -> `COL_BLK` stores `1..=64` sorted `(ts, net_w, vals)`.
//! Non-empty invariant guarantees `partition_point(|b| b.first_ts <= t_left) - 1` needs zero backtrack.

use deltaring_state::{VNodeBlobColumn, VNodeState};

pub(crate) const SYM_KEY_TAG: u8 = 0x01;
const BLK_KEY_TAG: u8 = 0x02;
const SCALAR_BLK_SEQ: &str = "__blk_seq";
pub(crate) const COL_DIR: &str = "__asof_dir";
pub(crate) const COL_BLK: &str = "__asof_blk";

const DIR_ENTRY_BYTES: usize = 12;
const MAX_RECS_PER_BLOCK: usize = 64;
const SPLIT_LEFT_RECS: usize = 32;

#[inline]
fn rec_ts(blk: &[u8], idx: usize, stride: usize) -> i64 {
    let off = idx * stride;
    i64::from_le_bytes(blk[off..off + 8].try_into().expect("8B"))
}

#[inline]
fn rec_weight(blk: &[u8], idx: usize, stride: usize) -> i64 {
    let off = idx * stride + 8;
    i64::from_le_bytes(blk[off..off + 8].try_into().expect("8B"))
}

#[inline]
fn rec_vals(blk: &[u8], idx: usize, stride: usize) -> &[u8] {
    let off = idx * stride + 16;
    &blk[off..off + stride - 16]
}

fn blk_pp(blk: &[u8], stride: usize, pred: impl Fn(i64) -> bool) -> usize {
    let (mut lo, mut hi) = (0usize, blk.len() / stride);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(rec_ts(blk, mid, stride)) { lo = mid + 1; } else { hi = mid; }
    }
    lo
}

#[inline]
fn dir_entry(dir: &[u8], idx: usize) -> (i64, u32) {
    let off = idx * DIR_ENTRY_BYTES;
    (
        i64::from_le_bytes(dir[off..off + 8].try_into().expect("8B")),
        u32::from_le_bytes(dir[off + 8..off + 12].try_into().expect("4B")),
    )
}

fn dir_pp(dir: &[u8], pred: impl Fn(i64) -> bool) -> usize {
    let (mut lo, mut hi) = (0usize, dir.len() / DIR_ENTRY_BYTES);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(dir_entry(dir, mid).0) { lo = mid + 1; } else { hi = mid; }
    }
    lo
}

fn decode_dir(raw: Option<&[u8]>) -> Vec<(i64, u32)> {
    let Some(b) = raw else { return Vec::new() };
    (0..b.len() / DIR_ENTRY_BYTES).map(|i| dir_entry(b, i)).collect()
}

fn write_dir(state: &mut VNodeState, dir_col: &mut VNodeBlobColumn, sym_eid: u32, dir: &[(i64, u32)], buf: &mut Vec<u8>) {
    if dir.is_empty() {
        dir_col.reset_slot(sym_eid);
        state.index.retire_entity(sym_eid);
        return;
    }
    buf.clear();
    buf.reserve(dir.len() * DIR_ENTRY_BYTES);
    for &(ts, eid) in dir {
        buf.extend_from_slice(&ts.to_le_bytes());
        buf.extend_from_slice(&eid.to_le_bytes());
    }
    dir_col.write_bytes(sym_eid, buf);
}

fn alloc_block(state: &mut VNodeState, blk_col: &mut VNodeBlobColumn, bytes: &[u8]) -> u32 {
    let seq = state.get_scalar_i64(SCALAR_BLK_SEQ).unwrap_or(0) as u64;
    state.set_scalar_i64(SCALAR_BLK_SEQ, seq.wrapping_add(1) as i64);
    let mut key = [0u8; 9];
    key[0] = BLK_KEY_TAG;
    key[1..9].copy_from_slice(&seq.to_le_bytes());
    let eid = state.index.resolve_bytes(&key);
    blk_col.write_bytes(eid, bytes);
    eid
}

#[inline]
fn retire_block(state: &mut VNodeState, blk_col: &mut VNodeBlobColumn, blk_eid: u32) {
    blk_col.reset_slot(blk_eid);
    state.index.retire_entity(blk_eid);
}

#[inline]
fn encode_rec(ts: i64, weight: i64, vals: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&ts.to_le_bytes());
    out.extend_from_slice(&weight.to_le_bytes());
    out.extend_from_slice(vals);
}

/// Zero-backtracking causal lookup (`t_right <= t_left`) writing matched values into `out_vals`.
pub(crate) fn lookup_causal(
    dir_col: &VNodeBlobColumn,
    blk_col: &VNodeBlobColumn,
    sym_eid: u32,
    t_left: i64,
    num_vals: usize,
    max_lookback: Option<i64>,
    out_vals: &mut Vec<f64>,
) -> Option<i64> {
    let dir_bytes = dir_col.get_bytes(sym_eid)?;
    let pp = dir_pp(dir_bytes, |fts| fts <= t_left);
    if pp == 0 {
        return None;
    }
    let blk = blk_col.get_bytes(dir_entry(dir_bytes, pp - 1).1)?;
    let stride = 16 + num_vals * 8;
    let rec_pp = blk_pp(blk, stride, |rts| rts <= t_left);
    if rec_pp == 0 {
        return None;
    }
    let rec_idx = rec_pp - 1;
    let t_right = rec_ts(blk, rec_idx, stride);
    if max_lookback.is_some_and(|lb| i128::from(t_left) - i128::from(t_right) > i128::from(lb)) {
        return None;
    }
    let vb = rec_vals(blk, rec_idx, stride);
    out_vals.clear();
    for j in 0..num_vals {
        out_vals.push(f64::from_le_bytes(vb[j * 8..j * 8 + 8].try_into().expect("8B")));
    }
    Some(t_right)
}

/// Inserts, updates, or retracts a right-side quote `(ts, w, vals_bytes)` in `VNodeState`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_right_event(
    state: &mut VNodeState,
    dir_col: &mut VNodeBlobColumn,
    blk_col: &mut VNodeBlobColumn,
    sym_eid: u32,
    ts: i64,
    w: i64,
    vals_bytes: &[u8],
    max_history: usize,
    blk_buf: &mut Vec<u8>,
    dir_buf: &mut Vec<u8>,
) {
    if w == 0 {
        return;
    }
    let stride = 16 + vals_bytes.len();
    let mut dir = decode_dir(dir_col.get_bytes(sym_eid));

    // Fast path: monotonic append updates ONLY the tail leaf block unless splitting at > 64.
    if w > 0 && !dir.is_empty() {
        let last_eid = dir[dir.len() - 1].1;
        if let Some(tail) = blk_col.get_bytes(last_eid) {
            let n = tail.len() / stride;
            if n > 0 && rec_ts(tail, n - 1, stride) < ts {
                blk_buf.clear();
                blk_buf.extend_from_slice(tail);
                encode_rec(ts, w, vals_bytes, blk_buf);
                if n < MAX_RECS_PER_BLOCK {
                    blk_col.write_bytes(last_eid, blk_buf);
                } else {
                    let split = SPLIT_LEFT_RECS * stride;
                    blk_col.write_bytes(last_eid, &blk_buf[..split]);
                    let new_eid = alloc_block(state, blk_col, &blk_buf[split..]);
                    dir.push((rec_ts(&blk_buf[split..], 0, stride), new_eid));
                    write_dir(state, dir_col, sym_eid, &dir, dir_buf);
                }
                enforce_max_history(state, dir_col, blk_col, sym_eid, &mut dir, stride, max_history, dir_buf);
                return;
            }
        }
    }

    if dir.is_empty() {
        if w > 0 {
            blk_buf.clear();
            encode_rec(ts, w, vals_bytes, blk_buf);
            let eid = alloc_block(state, blk_col, blk_buf);
            dir.push((ts, eid));
            write_dir(state, dir_col, sym_eid, &dir, dir_buf);
        }
        return;
    }

    let end_blk = dir.partition_point(|&(fts, _)| fts <= ts);
    if w < 0 {
        let mut rem_w = w;
        for b in (0..end_blk).rev() {
            if rem_w == 0 { break; }
            let blk_eid = dir[b].1;
            let Some(blk) = blk_col.get_bytes(blk_eid) else { continue };
            let n = blk.len() / stride;
            if n == 0 || rec_ts(blk, n - 1, stride) < ts { break; }
            let first_eq = blk_pp(blk, stride, |rts| rts < ts);
            let end_eq = blk_pp(blk, stride, |rts| rts <= ts);
            if !(first_eq..end_eq).rev().any(|i| rec_vals(blk, i, stride) == vals_bytes) { continue; }
            blk_buf.clear();
            blk_buf.extend_from_slice(blk);
            for idx in (first_eq..end_eq).rev() {
                if rem_w == 0 { break; }
                if rec_vals(blk_buf, idx, stride) != vals_bytes { continue; }
                let off = idx * stride;
                let next_w = rec_weight(blk_buf, idx, stride) + rem_w;
                if next_w > 0 {
                    blk_buf[off + 8..off + 16].copy_from_slice(&next_w.to_le_bytes());
                    rem_w = 0;
                } else {
                    blk_buf.drain(off..off + stride);
                    rem_w = next_w;
                }
            }
            if blk_buf.is_empty() {
                dir.remove(b);
                retire_block(state, blk_col, blk_eid);
                write_dir(state, dir_col, sym_eid, &dir, dir_buf);
            } else {
                blk_col.write_bytes(blk_eid, blk_buf);
                let new_first = rec_ts(blk_buf, 0, stride);
                if dir[b].0 != new_first {
                    dir[b].0 = new_first;
                    write_dir(state, dir_col, sym_eid, &dir, dir_buf);
                }
            }
        }
        return;
    }

    if end_blk > 0 {
        let blk_eid = dir[end_blk - 1].1;
        if let Some(blk) = blk_col.get_bytes(blk_eid) {
            let end_eq = blk_pp(blk, stride, |rts| rts <= ts);
            if end_eq > 0 {
                let idx = end_eq - 1;
                if rec_ts(blk, idx, stride) == ts && rec_vals(blk, idx, stride) == vals_bytes {
                    blk_buf.clear();
                    blk_buf.extend_from_slice(blk);
                    let off = idx * stride;
                    let next_w = rec_weight(blk_buf, idx, stride) + w;
                    blk_buf[off + 8..off + 16].copy_from_slice(&next_w.to_le_bytes());
                    blk_col.write_bytes(blk_eid, blk_buf);
                    return;
                }
            }
        }
    }
    let target_b = end_blk.saturating_sub(1);
    let blk_eid = dir[target_b].1;
    blk_buf.clear();
    if let Some(blk) = blk_col.get_bytes(blk_eid) {
        blk_buf.extend_from_slice(blk);
    }
    let ins_idx = blk_pp(blk_buf, stride, |rts| rts <= ts);
    let mut rec = Vec::with_capacity(stride);
    encode_rec(ts, w, vals_bytes, &mut rec);
    blk_buf.splice(ins_idx * stride..ins_idx * stride, rec);

    if blk_buf.len() / stride <= MAX_RECS_PER_BLOCK {
        blk_col.write_bytes(blk_eid, blk_buf);
        if ins_idx == 0 && dir[target_b].0 != ts {
            dir[target_b].0 = ts;
            write_dir(state, dir_col, sym_eid, &dir, dir_buf);
        }
    } else {
        let split = SPLIT_LEFT_RECS * stride;
        blk_col.write_bytes(blk_eid, &blk_buf[..split]);
        let new_eid = alloc_block(state, blk_col, &blk_buf[split..]);
        dir[target_b].0 = rec_ts(blk_buf, 0, stride);
        dir.insert(target_b + 1, (rec_ts(&blk_buf[split..], 0, stride), new_eid));
        write_dir(state, dir_col, sym_eid, &dir, dir_buf);
    }
    enforce_max_history(state, dir_col, blk_col, sym_eid, &mut dir, stride, max_history, dir_buf);
}

#[allow(clippy::too_many_arguments)]
fn enforce_max_history(
    state: &mut VNodeState,
    dir_col: &mut VNodeBlobColumn,
    blk_col: &mut VNodeBlobColumn,
    sym_eid: u32,
    dir: &mut Vec<(i64, u32)>,
    stride: usize,
    max_history: usize,
    dir_buf: &mut Vec<u8>,
) {
    if dir.len().saturating_mul(MAX_RECS_PER_BLOCK) <= max_history {
        return;
    }
    let total: usize = dir.iter().map(|&(_, e)| blk_col.get_bytes(e).map_or(0, |b| b.len() / stride)).sum();
    if total <= max_history {
        return;
    }
    let mut to_drop = total - max_history;
    while to_drop > 0 && !dir.is_empty() {
        let blk_eid = dir[0].1;
        let Some(blk) = blk_col.get_bytes(blk_eid) else { dir.remove(0); continue };
        let n = blk.len() / stride;
        if n <= to_drop {
            dir.remove(0);
            retire_block(state, blk_col, blk_eid);
            to_drop -= n;
        } else {
            let trimmed = blk[to_drop * stride..].to_vec();
            dir[0].0 = rec_ts(&trimmed, 0, stride);
            blk_col.write_bytes(blk_eid, &trimmed);
            to_drop = 0;
        }
    }
    write_dir(state, dir_col, sym_eid, dir, dir_buf);
}

/// Prunes all right-table records/blocks with `ts < cutoff_ts` across all symbols in `state`.
pub(crate) fn prune_before_cutoff(state: &mut VNodeState, cutoff_ts: i64, num_vals: usize) {
    if state.index.active_entities() == 0 {
        return;
    }
    let stride = 16 + num_vals * 8;
    let mut dir_col = state.take_blob_col(COL_DIR);
    let mut blk_col = state.take_blob_col(COL_BLK);
    let mut dir_buf = Vec::new();
    for sym_eid in 0..state.index.high_water_mark() {
        if !state.index.is_occupied(sym_eid)
            || state.index.key_bytes(sym_eid).and_then(|b| b.first()) != Some(&SYM_KEY_TAG)
        {
            continue;
        }
        let Some(raw_dir) = dir_col.get_bytes(sym_eid) else { continue };
        if raw_dir.len() < DIR_ENTRY_BYTES || dir_entry(raw_dir, 0).0 >= cutoff_ts {
            continue;
        }
        let mut dir = decode_dir(Some(raw_dir));
        let mut changed = false;
        while !dir.is_empty() {
            let blk_eid = dir[0].1;
            let Some(blk) = blk_col.get_bytes(blk_eid) else { dir.remove(0); changed = true; continue };
            let n = blk.len() / stride;
            if n == 0 || rec_ts(blk, n - 1, stride) < cutoff_ts {
                dir.remove(0);
                retire_block(state, &mut blk_col, blk_eid);
                changed = true;
            } else {
                let keep = blk_pp(blk, stride, |rts| rts < cutoff_ts);
                if keep > 0 {
                    let trimmed = blk[keep * stride..].to_vec();
                    dir[0].0 = rec_ts(&trimmed, 0, stride);
                    blk_col.write_bytes(blk_eid, &trimmed);
                    changed = true;
                }
                break;
            }
        }
        if changed {
            write_dir(state, &mut dir_col, sym_eid, &dir, &mut dir_buf);
        }
    }
    state.put_blob_col(COL_DIR, dir_col);
    state.put_blob_col(COL_BLK, blk_col);
}
