//! $O(1)$-indexed, strictly byte-bounded per-transaction staged TOAST mutation table
//! with order-independent per-key savepoint (`subxid`) stacks and revertible savepoint `ClearAll`.

use crate::pg_wal::pgoutput::PgRelation;
use super::{entry_bytes, BoundedToastCache, CachedRow, FastHashMap, DEFAULT_TOAST_CACHE_MAX_BYTES};

/// Byte budget for per-table / per-transaction staged TOAST state (`4 MiB`).
pub(crate) const MAX_STAGED_TOAST_BYTES: usize = DEFAULT_TOAST_CACHE_MAX_BYTES;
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
    fn active_clear_seq(&self) -> Option<u64> {
        self.clear_seq_by_subxid.iter().map(|&(_, seq)| seq).max()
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
        if let Some(entry) = self.clear_seq_by_subxid.iter_mut().find(|(s, _)| *s == subxid) {
            entry.1 = seq;
        } else {
            self.clear_seq_by_subxid.push((subxid, seq));
            self.approx_bytes = self.approx_bytes.saturating_add(CLEAR_ENTRY_OVERHEAD);
        }
        if self.approx_bytes > MAX_STAGED_TOAST_BYTES {
            self.collapse_to_clear_all();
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
        if self.approx_bytes > MAX_STAGED_TOAST_BYTES {
            self.collapse_to_clear_all();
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
        self.clear_seq_by_subxid.retain(|(s, _)| *s != Some(subxid));
        let removed_clears = before_clears.saturating_sub(self.clear_seq_by_subxid.len());
        self.approx_bytes = self
            .approx_bytes
            .saturating_sub(removed_clears.saturating_mul(CLEAR_ENTRY_OVERHEAD));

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
            self.collapse_to_clear_all();
        }
    }
}
