//! $O(1)$-indexed, strictly byte-bounded per-transaction staged TOAST mutation table
//! with order-independent per-key savepoint (`subxid`) stacks and revertible savepoint `ClearAll`.

use crate::pg_wal::pgoutput::PgRelation;
use super::{entry_bytes, BoundedToastCache, CachedRow, FastHashMap, DEFAULT_TOAST_CACHE_MAX_BYTES};

/// Byte budget for per-table / per-transaction staged TOAST state (`4 MiB`).
pub(crate) const MAX_STAGED_TOAST_BYTES: usize = DEFAULT_TOAST_CACHE_MAX_BYTES;
/// Per-txn ceiling on distinct savepoint `ClearAll` barriers (`24 KiB`) before escalating to `cleared_all`.
pub(crate) const MAX_CLEAR_BARRIERS: usize = 1024;
const STAGED_ENTRY_OVERHEAD: usize = 32;
const STACK_KEY_OVERHEAD: usize = 24;
const STACK_FRAME_OVERHEAD: usize = 24;
const SUBXID_KEY_OVERHEAD: usize = 24;
const CLEAR_ENTRY_OVERHEAD: usize = 24;

/// Lookup result against an in-flight transaction's staged TOAST mutations.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum StagedToastLookup<'a> {
    Hit(&'a CachedRow),
    Evicted,
    NotStaged,
}

#[inline]
pub(crate) fn staged_upsert_bytes(pk: &[u8], row: &CachedRow) -> usize {
    entry_bytes(pk, row).saturating_add(STAGED_ENTRY_OVERHEAD)
}

#[inline]
fn stack_key_mem(pk_len: usize) -> usize { pk_len.saturating_add(STACK_KEY_OVERHEAD) }

#[inline]
fn stack_entry_mem(val: &Option<CachedRow>) -> usize {
    val.as_ref().map_or(0, CachedRow::heap_bytes).saturating_add(STACK_FRAME_OVERHEAD)
}

#[inline]
fn subxid_key_mem(pk_len: usize) -> usize { pk_len.saturating_add(SUBXID_KEY_OVERHEAD) }

type StagedStackEntry = (Option<u64>, u64, Option<CachedRow>);

/// $O(1)$-indexed, strictly byte-bounded per-transaction staged TOAST mutation table
/// with order-independent per-key savepoint (`subxid`) stacks and revertible savepoint `ClearAll`.
#[derive(Default)]
pub(crate) struct TxnStagedToast {
    pub(super) cleared_all: bool,
    pub(super) clear_seq_by_subxid: Vec<(Option<u64>, u64)>,
    max_clear_seq: Option<u64>,
    next_op_seq: u64,
    pub(super) staged_stacks: FastHashMap<Vec<u8>, Vec<StagedStackEntry>>,
    pub(super) subxid_keys: FastHashMap<u64, Vec<Vec<u8>>>,
    approx_bytes: usize,
}

impl TxnStagedToast {
    #[inline] pub(crate) fn approx_bytes(&self) -> usize { self.approx_bytes }
    #[inline] pub(crate) fn is_empty(&self) -> bool {
        !self.cleared_all
            && self.clear_seq_by_subxid.is_empty()
            && self.staged_stacks.is_empty()
            && self.subxid_keys.is_empty()
    }

    #[inline]
    fn alloc_op_seq(&mut self) -> u64 {
        let s = self.next_op_seq;
        self.next_op_seq = s.wrapping_add(1);
        s
    }

    #[inline]
    fn active_clear_seq(&self) -> Option<u64> { self.max_clear_seq }

    fn recompute_max_clear_seq(&mut self) {
        self.max_clear_seq = self.clear_seq_by_subxid.iter().map(|&(_, seq)| seq).max();
    }

    fn record_clear_seq(&mut self, subxid: Option<u64>, seq: u64) {
        if let Some(entry) = self.clear_seq_by_subxid.iter_mut().find(|(s, _)| *s == subxid) {
            let old = entry.1;
            entry.1 = seq;
            if self.max_clear_seq.is_none_or(|m| seq >= m) {
                self.max_clear_seq = Some(seq);
            } else if self.max_clear_seq == Some(old) {
                self.recompute_max_clear_seq();
            }
        } else {
            self.clear_seq_by_subxid.push((subxid, seq));
            self.approx_bytes = self.approx_bytes.saturating_add(CLEAR_ENTRY_OVERHEAD);
            self.max_clear_seq = Some(self.max_clear_seq.map_or(seq, |m| m.max(seq)));
        }
    }

    fn remove_subxid_keys(&mut self, subxid: u64) {
        let Some(keys) = self.subxid_keys.remove(&subxid) else { return; };
        for pk in keys {
            let pk_len = pk.len();
            self.approx_bytes = self.approx_bytes.saturating_sub(subxid_key_mem(pk_len));
            let remove_empty = if let Some(stack) = self.staged_stacks.get_mut(&pk) {
                let mut removed = 0usize;
                stack.retain(|(entry_sx, _, val)| {
                    if *entry_sx == Some(subxid) {
                        removed = removed.saturating_add(stack_entry_mem(val));
                        false
                    } else {
                        true
                    }
                });
                self.approx_bytes = self.approx_bytes.saturating_sub(removed);
                stack.is_empty()
            } else {
                false
            };
            if remove_empty {
                self.staged_stacks.remove(&pk);
                self.approx_bytes = self.approx_bytes.saturating_sub(stack_key_mem(pk_len));
            }
        }
    }

    /// Evicts `subxid`'s staged entries into a revertible savepoint barrier so outer-txn
    /// and committed cache state remain recoverable if `abort_subxid(subxid)` runs.
    pub(crate) fn collapse_subxid_to_clear(&mut self, subxid: u64) {
        self.remove_subxid_keys(subxid);
        let seq = self.alloc_op_seq();
        self.record_clear_seq(Some(subxid), seq);
    }

    /// Converts outer-txn (`None`) `Some(row)` payloads into `None` tombstones (never deleting keys,
    /// so committed `toast_cache` cannot serve stale reads) until `approx_bytes <= target_bytes`.
    fn shed_outer_payloads_to_target(&mut self, target_bytes: usize) {
        if self.approx_bytes <= target_bytes { return; }
        for stack in self.staged_stacks.values_mut() {
            for (entry_sx, _, val) in stack.iter_mut() {
                if self.approx_bytes <= target_bytes { return; }
                if entry_sx.is_none() {
                    if let Some(row) = val.take() {
                        self.approx_bytes = self.approx_bytes.saturating_sub(row.heap_bytes());
                    }
                }
            }
        }
    }

    /// Collapses savepoints in descending `subxid` order until `approx_bytes <= target_bytes`
    /// or `clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS` (escalating to `cleared_all`).
    /// Returns `true` if escalated to irreversible `collapse_to_clear_all()`.
    fn collapse_subxids_to_target(&mut self, target_bytes: usize) -> bool {
        if self.clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS {
            self.collapse_to_clear_all();
            return true;
        }
        if self.approx_bytes <= target_bytes || self.subxid_keys.is_empty() {
            return false;
        }
        if target_bytes == 0 && self.subxid_keys.len() > MAX_CLEAR_BARRIERS {
            self.collapse_to_clear_all();
            return true;
        }
        let mut subxids: Vec<u64> = self.subxid_keys.keys().copied().collect();
        let total_cap = MAX_CLEAR_BARRIERS.saturating_add(1);
        if subxids.len() > total_cap {
            subxids.select_nth_unstable_by(total_cap - 1, |a, b| b.cmp(a));
            subxids.truncate(total_cap);
        }
        subxids.sort_unstable();
        while self.approx_bytes > target_bytes {
            let Some(sx) = subxids.pop() else { return false; };
            self.collapse_subxid_to_clear(sx);
            if self.clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS {
                self.collapse_to_clear_all();
                return true;
            }
        }
        false
    }

    /// Brings `approx_bytes <= target_bytes`, collapsing `prefer_subxid` and then highest
    /// remaining savepoints into revertible barriers before shedding outer payloads to tombstones.
    /// Escalates to irreversible `collapse_to_clear_all` only for outer overflow or barrier spam.
    pub(crate) fn evict_to_target(&mut self, prefer_subxid: Option<u64>, target_bytes: usize) {
        if self.approx_bytes <= target_bytes { return; }
        if let Some(sx) = prefer_subxid {
            self.collapse_subxid_to_clear(sx);
            if self.clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS {
                self.collapse_to_clear_all();
                return;
            }
        }
        if self.collapse_subxids_to_target(target_bytes) {
            return;
        }
        if self.approx_bytes > target_bytes {
            if prefer_subxid.is_some() && self.clear_seq_by_subxid.len() <= MAX_CLEAR_BARRIERS {
                if !self.staged_stacks.is_empty() {
                    self.shed_outer_payloads_to_target(target_bytes);
                }
                return;
            }
            self.collapse_to_clear_all();
        }
    }

    #[inline]
    pub(crate) fn lookup(&self, pk: &[u8]) -> StagedToastLookup<'_> {
        let clear_seq = self.active_clear_seq();
        match self.staged_stacks.get(pk).and_then(|s| s.last()) {
            Some((_, seq, _)) if clear_seq.is_some_and(|cs| *seq < cs) => StagedToastLookup::Evicted,
            Some((_, _, Some(row))) => StagedToastLookup::Hit(row),
            Some((_, _, None)) => StagedToastLookup::Evicted,
            None if self.cleared_all || clear_seq.is_some() => StagedToastLookup::Evicted,
            None => StagedToastLookup::NotStaged,
        }
    }

    /// Irreversibly collapses all staged entries to `cleared_all = true` (outer `TRUNCATE` or budget cap).
    pub(crate) fn collapse_to_clear_all(&mut self) {
        self.staged_stacks.clear();
        self.subxid_keys.clear();
        self.clear_seq_by_subxid.clear();
        self.max_clear_seq = None;
        self.cleared_all = true;
        self.approx_bytes = 0;
    }

    /// Stages a `ClearAll` barrier scoped to `subxid`: outer (`None`) collapses immediately,
    /// while savepoint (`Some(sx)`) records a monotonic barrier reverted if `abort_subxid(sx)` runs.
    pub(crate) fn stage_clear_all(&mut self, subxid: Option<u64>) {
        if subxid.is_none() {
            self.collapse_to_clear_all();
            return;
        }
        let seq = self.alloc_op_seq();
        self.record_clear_seq(subxid, seq);
        if self.clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS {
            self.collapse_to_clear_all();
        } else if self.approx_bytes > MAX_STAGED_TOAST_BYTES {
            self.evict_to_target(subxid, MAX_STAGED_TOAST_BYTES);
        }
    }

    fn set_entry(&mut self, subxid: Option<u64>, pk: Vec<u8>, val: Option<CachedRow>) {
        let pk_len = pk.len();
        let seq = self.alloc_op_seq();
        let new_entry_sz = stack_entry_mem(&val);

        if let Some(stack) = self.staged_stacks.get_mut(&pk) {
            let mut need_index_subxid: Option<u64> = None;
            if let Some(last) = stack.last_mut().filter(|(s, _, _)| *s == subxid) {
                let old_sz = stack_entry_mem(&last.2);
                last.1 = seq;
                last.2 = val;
                self.approx_bytes = self.approx_bytes.saturating_sub(old_sz).saturating_add(new_entry_sz);
            } else {
                if let Some(sx) = subxid {
                    if !stack.iter().any(|(s, _, _)| *s == Some(sx)) {
                        need_index_subxid = Some(sx);
                    }
                }
                stack.push((subxid, seq, val));
                self.approx_bytes = self.approx_bytes.saturating_add(new_entry_sz);
            }
            if let Some(sx) = need_index_subxid {
                self.subxid_keys.entry(sx).or_default().push(pk);
                self.approx_bytes = self.approx_bytes.saturating_add(subxid_key_mem(pk_len));
            }
        } else {
            let key_for_idx = subxid.map(|_| pk.clone());
            self.staged_stacks.insert(pk, vec![(subxid, seq, val)]);
            self.approx_bytes = self
                .approx_bytes
                .saturating_add(stack_key_mem(pk_len))
                .saturating_add(new_entry_sz);
            if let (Some(sx), Some(k)) = (subxid, key_for_idx) {
                self.subxid_keys.entry(sx).or_default().push(k);
                self.approx_bytes = self.approx_bytes.saturating_add(subxid_key_mem(pk_len));
            }
        }
        if self.clear_seq_by_subxid.len() > MAX_CLEAR_BARRIERS {
            self.collapse_to_clear_all();
        } else if self.approx_bytes > MAX_STAGED_TOAST_BYTES {
            self.evict_to_target(subxid, MAX_STAGED_TOAST_BYTES);
        }
    }

    pub(crate) fn stage_upsert(&mut self, subxid: Option<u64>, pk: Vec<u8>, row: CachedRow) {
        self.set_entry(subxid, pk, Some(row));
    }

    pub(crate) fn stage_evict(&mut self, subxid: Option<u64>, pk: Vec<u8>) {
        self.set_entry(subxid, pk, None);
    }

    pub(crate) fn abort_subxid(&mut self, subxid: u64) {
        let before_clears = self.clear_seq_by_subxid.len();
        let mut removed_max = false;
        self.clear_seq_by_subxid.retain(|&(s, seq)| {
            if s == Some(subxid) {
                if self.max_clear_seq == Some(seq) { removed_max = true; }
                false
            } else {
                true
            }
        });
        let removed_clears = before_clears.saturating_sub(self.clear_seq_by_subxid.len());
        self.approx_bytes = self
            .approx_bytes
            .saturating_sub(removed_clears.saturating_mul(CLEAR_ENTRY_OVERHEAD));
        if removed_max { self.recompute_max_clear_seq(); }
        self.remove_subxid_keys(subxid);
    }

    pub(crate) fn apply_to_cache(self, cache: &mut BoundedToastCache) {
        let clear_seq = self.active_clear_seq();
        let cleared = self.cleared_all || clear_seq.is_some();
        if cleared {
            cache.clear();
        }
        for (pk, mut stack) in self.staged_stacks {
            let Some((_, seq, top)) = stack.pop() else { continue; };
            if clear_seq.is_some_and(|cs| seq < cs) {
                continue;
            }
            match top {
                Some(row) => cache.insert(pk, row),
                None if !cleared => { let _ = cache.remove(&pk); }
                None => {}
            }
        }
    }

    pub(crate) fn remap(&mut self, old_rel: &PgRelation, new_rel: &PgRelation) {
        let mut total = self.clear_seq_by_subxid.len().saturating_mul(CLEAR_ENTRY_OVERHEAD);
        for (pk, stack) in self.staged_stacks.iter_mut() {
            total = total.saturating_add(stack_key_mem(pk.len()));
            for (_, _, val) in stack.iter_mut() {
                if let Some(row) = val {
                    *row = row.remap(old_rel, new_rel);
                }
                total = total.saturating_add(stack_entry_mem(val));
            }
        }
        for keys in self.subxid_keys.values() {
            for pk in keys {
                total = total.saturating_add(subxid_key_mem(pk.len()));
            }
        }
        self.approx_bytes = total;
        if self.approx_bytes > MAX_STAGED_TOAST_BYTES {
            self.evict_to_target(None, MAX_STAGED_TOAST_BYTES);
        }
    }
}

/// Sheds bytes from transactions other than `keep_xid` until `excess` is recovered or none remain.
/// Collapses savepoints to barriers, then tombstones outer payloads without setting `cleared_all`,
/// escalating to `collapse_to_clear_all` (retaining the map entry) only if non-payload bytes remain.
pub(crate) fn shed_other_txns_for_budget(
    staged: &mut FastHashMap<u64, TxnStagedToast>,
    keep_xid: u64,
    mut excess: usize,
) -> usize {
    let mut total_freed = 0usize;
    while excess > 0 {
        let Some(victim_xid) = staged
            .iter()
            .filter(|(&x, t)| x != keep_xid && t.approx_bytes() > 0)
            .max_by_key(|(_, t)| t.approx_bytes())
            .map(|(&x, _)| x)
        else {
            break;
        };
        let Some(other) = staged.get_mut(&victim_xid) else { break; };
        let before = other.approx_bytes();
        let target = before.saturating_sub(excess);
        if !other.collapse_subxids_to_target(target) {
            if other.approx_bytes() > target && !other.staged_stacks.is_empty() {
                other.shed_outer_payloads_to_target(target);
            }
            if other.approx_bytes() > target {
                other.collapse_to_clear_all();
            }
        }
        let freed = before.saturating_sub(other.approx_bytes());
        if freed == 0 { break; }
        excess = excess.saturating_sub(freed);
        total_freed = total_freed.saturating_add(freed);
    }
    total_freed
}
