//! Strictly byte-bounded FIFO cache for PostgreSQL unchanged-TOAST (`'u'`) resolution.
//!
//! Stores ONLY PostgreSQL varlena (TOAST-eligible) columns via compact single-allocation
//! [`CachedRow`] entries backed by `HashMap` with a fast deterministic word-level hasher for
//! $O(1)$ PK and XID lookups.

#![forbid(unsafe_code)]

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

use crate::pg_wal::pgoutput::PgRelation;
pub(crate) use crate::pg_wal::toast_row::{CachedCol, CachedColRef, CachedRow};

/// Default byte budget for [`BoundedToastCache`] (`4 MiB`).
pub const DEFAULT_TOAST_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Fast deterministic Fx-style 64-bit word hasher for internal PK & XID maps (zero `unsafe`).
#[derive(Default)]
pub(crate) struct FastHasher {
    state: u64,
}

impl FastHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    #[inline]
    fn add_word(&mut self, w: u64) {
        self.state = (self.state.rotate_left(5) ^ w).wrapping_mul(Self::K);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut h = self.state;
        h ^= h >> 30;
        h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h ^ (h >> 27)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &c in chunks {
            self.add_word(u64::from_le_bytes(c));
        }
        if !rem.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rem.len()].copy_from_slice(rem);
            self.add_word(u64::from_le_bytes(tail));
        }
        self.add_word(bytes.len() as u64);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add_word(i);
    }
}

pub(crate) type FastBuildHasher = BuildHasherDefault<FastHasher>;
pub(crate) type FastHashMap<K, V> = HashMap<K, V, FastBuildHasher>;

/// Transactionally staged TOAST cache mutation applied atomically on `Commit` and discarded on `Abort`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StagedToastOp {
    Upsert(Vec<u8>, CachedRow),
    Evict(Vec<u8>),
    ClearAll,
}

pub(crate) type StagedToastOps = Vec<StagedToastOp>;

#[inline]
fn entry_bytes(pk: &[u8], row: &CachedRow) -> usize {
    pk.len().saturating_add(row.heap_bytes())
}

/// Strictly byte-bounded TOAST row cache with deterministic amortized-$O(1)$ FIFO eviction.
pub(crate) struct BoundedToastCache {
    max_bytes: usize,
    used_bytes: usize,
    next_seq: u64,
    evictions: u64,
    entries: FastHashMap<Vec<u8>, (u64, usize, CachedRow)>,
    order: VecDeque<(u64, Vec<u8>)>,
}

impl BoundedToastCache {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            next_seq: 0,
            evictions: 0,
            entries: FastHashMap::default(),
            order: VecDeque::new(),
        }
    }

    #[inline] pub(crate) fn used_bytes(&self) -> usize { self.used_bytes }
    #[inline] pub(crate) fn evictions(&self) -> u64 { self.evictions }

    #[inline]
    pub(crate) fn get(&self, pk: &[u8]) -> Option<&CachedRow> {
        self.entries.get(pk).map(|(_, _, row)| row)
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.used_bytes = 0;
    }

    pub(crate) fn remove(&mut self, pk: &[u8]) -> bool {
        if let Some((_, bytes, _)) = self.entries.remove(pk) {
            self.used_bytes = self.used_bytes.saturating_sub(bytes);
            true
        } else {
            false
        }
    }

    pub(crate) fn insert(&mut self, pk: Vec<u8>, row: CachedRow) {
        self.remove(&pk);
        let bytes = entry_bytes(&pk, &row);
        if bytes > self.max_bytes {
            self.evictions += 1;
            return;
        }
        while self.used_bytes.saturating_add(bytes) > self.max_bytes {
            if !self.evict_oldest_fifo() {
                break;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.entries.insert(pk.clone(), (seq, bytes, row));
        self.order.push_back((seq, pk));
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        if self.order.len() > self.entries.len().saturating_mul(2).saturating_add(64) {
            self.compact_order();
        }
    }

    /// Remaps all committed entries by column name after an online DDL `'R'` frame,
    /// recomputing byte accounting and enforcing `used_bytes <= max_bytes`.
    pub(crate) fn remap(&mut self, old_rel: &PgRelation, new_rel: &PgRelation) {
        let mut oversized: Vec<Vec<u8>> = Vec::new();
        let mut total = 0usize;
        for (pk, (_, bytes, row)) in self.entries.iter_mut() {
            *row = row.remap(old_rel, new_rel);
            let new_bytes = entry_bytes(pk, row);
            if new_bytes > self.max_bytes {
                oversized.push(pk.clone());
            } else {
                *bytes = new_bytes;
                total = total.saturating_add(new_bytes);
            }
        }
        for pk in oversized {
            self.entries.remove(&pk);
            self.evictions += 1;
        }
        self.used_bytes = total;
        while self.used_bytes > self.max_bytes {
            if !self.evict_oldest_fifo() {
                break;
            }
        }
        self.compact_order();
    }

    fn evict_oldest_fifo(&mut self) -> bool {
        while let Some((seq, pk)) = self.order.pop_front() {
            let is_live = self.entries.get(&pk).is_some_and(|(cur_seq, _, _)| *cur_seq == seq);
            if is_live {
                if let Some((_, bytes, _)) = self.entries.remove(&pk) {
                    self.used_bytes = self.used_bytes.saturating_sub(bytes);
                    self.evictions += 1;
                    return true;
                }
            }
        }
        false
    }

    fn compact_order(&mut self) {
        self.order.retain(|(seq, pk)| {
            self.entries.get(pk).is_some_and(|(cur_seq, _, _)| *cur_seq == *seq)
        });
    }
}

/// Byte budget for per-table / per-transaction staged TOAST state (`4 MiB`).
pub(crate) const MAX_STAGED_TOAST_BYTES: usize = DEFAULT_TOAST_CACHE_MAX_BYTES;
const STAGED_ENTRY_OVERHEAD: usize = 32;
const STACK_KEY_OVERHEAD: usize = 24;
const STACK_FRAME_OVERHEAD: usize = 16;
const SUBXID_KEY_OVERHEAD: usize = 24;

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
fn stack_key_mem(pk_len: usize) -> usize {
    pk_len.saturating_add(STACK_KEY_OVERHEAD)
}

#[inline]
fn stack_entry_mem(val: &Option<CachedRow>) -> usize {
    val.as_ref().map_or(0, CachedRow::heap_bytes).saturating_add(STACK_FRAME_OVERHEAD)
}

#[inline]
fn subxid_key_mem(pk_len: usize) -> usize {
    pk_len.saturating_add(SUBXID_KEY_OVERHEAD)
}

type StagedStackEntry = (Option<u64>, Option<CachedRow>);

/// $O(1)$-indexed, strictly byte-bounded per-transaction staged TOAST mutation table
/// with order-independent per-key savepoint (`subxid`) stacks.
#[derive(Default)]
pub(crate) struct TxnStagedToast {
    cleared_all: bool,
    staged_stacks: FastHashMap<Vec<u8>, Vec<StagedStackEntry>>,
    subxid_keys: FastHashMap<u64, Vec<Vec<u8>>>,
    approx_bytes: usize,
}

impl TxnStagedToast {
    #[inline] pub(crate) fn approx_bytes(&self) -> usize { self.approx_bytes }
    #[inline] pub(crate) fn is_empty(&self) -> bool { !self.cleared_all && self.staged_stacks.is_empty() && self.subxid_keys.is_empty() }

    #[inline]
    pub(crate) fn lookup(&self, pk: &[u8]) -> StagedToastLookup<'_> {
        match self.staged_stacks.get(pk).and_then(|s| s.last()) {
            Some((_, Some(row))) => StagedToastLookup::Hit(row),
            Some((_, None)) => StagedToastLookup::Evicted,
            None if self.cleared_all => StagedToastLookup::Evicted,
            None => StagedToastLookup::NotStaged,
        }
    }

    pub(crate) fn collapse_to_clear_all(&mut self) {
        self.staged_stacks.clear();
        self.subxid_keys.clear();
        self.cleared_all = true;
        self.approx_bytes = 0;
    }

    fn set_entry(&mut self, subxid: Option<u64>, pk: Vec<u8>, val: Option<CachedRow>) {
        let pk_len = pk.len();
        let new_entry_sz = stack_entry_mem(&val);

        if let Some(stack) = self.staged_stacks.get_mut(&pk) {
            let mut need_index_subxid: Option<u64> = None;
            if let Some(last) = stack.last_mut().filter(|(s, _)| *s == subxid) {
                let old_sz = stack_entry_mem(&last.1);
                last.1 = val;
                self.approx_bytes = self.approx_bytes.saturating_sub(old_sz).saturating_add(new_entry_sz);
            } else {
                if let Some(sx) = subxid {
                    if !stack.iter().any(|(s, _)| *s == Some(sx)) {
                        need_index_subxid = Some(sx);
                    }
                }
                stack.push((subxid, val));
                self.approx_bytes = self.approx_bytes.saturating_add(new_entry_sz);
            }
            if let Some(sx) = need_index_subxid {
                self.subxid_keys.entry(sx).or_default().push(pk);
                self.approx_bytes = self.approx_bytes.saturating_add(subxid_key_mem(pk_len));
            }
        } else {
            let key_for_idx = subxid.map(|_| pk.clone());
            self.staged_stacks.insert(pk, vec![(subxid, val)]);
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
        let Some(keys) = self.subxid_keys.remove(&subxid) else { return; };
        for pk in keys {
            let pk_len = pk.len();
            self.approx_bytes = self.approx_bytes.saturating_sub(subxid_key_mem(pk_len));
            let remove_empty = if let Some(stack) = self.staged_stacks.get_mut(&pk) {
                let mut removed = 0usize;
                stack.retain(|(entry_sx, val)| {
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
        if self.cleared_all {
            cache.clear();
        }
        for (pk, mut stack) in self.staged_stacks {
            let Some((_, top)) = stack.pop() else { continue; };
            match top {
                Some(row) => cache.insert(pk, row),
                None if !self.cleared_all => { let _ = cache.remove(&pk); }
                None => {}
            }
        }
    }

    pub(crate) fn remap(&mut self, old_rel: &PgRelation, new_rel: &PgRelation) {
        let mut total = 0usize;
        for (pk, stack) in self.staged_stacks.iter_mut() {
            total = total.saturating_add(stack_key_mem(pk.len()));
            for (_, val) in stack.iter_mut() {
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

/// Remaps in-flight staged TOAST entries by column name after an online DDL `'R'` frame.
pub(crate) fn remap_staged_toast(
    staged_toast: &mut FastHashMap<u64, StagedToastOps>,
    old_rel: &PgRelation,
    new_rel: &PgRelation,
) {
    for ops in staged_toast.values_mut() {
        for op in ops.iter_mut() {
            if let StagedToastOp::Upsert(_, row) = op {
                *row = row.remap(old_rel, new_rel);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_wal::pgoutput::{PgColumn, TupleField};

    #[test]
    fn cached_row_stores_only_varlena_columns_in_single_compact_buffer() {
        let rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "ts".into(), type_oid: 1184, atttypmod: -1 },
                PgColumn { flags: 0, name: "u".into(), type_oid: 2950, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "jb".into(), type_oid: 3802, atttypmod: -1 },
                PgColumn { flags: 0, name: "null_txt".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let fields = [
            TupleField::Text(b"999999"),
            TupleField::Text(b"2026-01-01 00:00:00+00"),
            TupleField::Text(b"550e8400-e29b-41d4-a716-446655440000"),
            TupleField::Text(b"hello_varlena"),
            TupleField::Binary(b"\x01{\"k\":1}"),
            TupleField::Null,
        ];
        let row = CachedRow::from_tuple_varlena(&fields, Some(&rel), None);
        assert_eq!(row.len(), 6);
        assert_eq!(row.get(0), Some(CachedColRef::Unknown));
        assert_eq!(row.get(1), Some(CachedColRef::Unknown));
        assert_eq!(row.get(2), Some(CachedColRef::Unknown));
        assert_eq!(row.get(3), Some(CachedColRef::Text(b"hello_varlena")));
        assert_eq!(row.get(4), Some(CachedColRef::Binary(b"\x01{\"k\":1}")));
        assert_eq!(row.get(5), Some(CachedColRef::Null));
        assert_eq!(row.payload_bytes(), b"hello_varlena".len() + b"\x01{\"k\":1}".len());
    }

    #[test]
    fn r2c_2_nested_3_level_savepoint_stacks_survive_arbitrary_abort_order_remap_and_budget() {
        let old_rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let new_rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "tag".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mk = |rel: &PgRelation, s: &[u8]| {
            CachedRow::from_tuple_varlena(&[TupleField::Text(b"1"), TupleField::Text(s)], Some(rel), None)
        };
        let pk = b"pk1".to_vec();

        // 1) Ascending PG DecodeAbort order (sp2=12 aborted BEFORE sp3=13) + repeated writes inside sp1(11)
        let mut txn = TxnStagedToast::default();
        txn.stage_upsert(None, pk.clone(), mk(&old_rel, b"V0"));
        txn.stage_upsert(Some(11), pk.clone(), mk(&old_rel, b"V1_first"));
        txn.stage_upsert(Some(11), pk.clone(), mk(&old_rel, b"V1_overwrite"));
        txn.stage_upsert(Some(12), pk.clone(), mk(&old_rel, b"V2_aborted"));
        txn.stage_upsert(Some(13), pk.clone(), mk(&old_rel, b"V3_aborted"));
        assert_eq!(txn.staged_stacks[&pk].len(), 4, "repeated write in sp1 must overwrite in-place");
        assert_eq!(txn.subxid_keys[&11].len(), 1, "subxid_keys must not duplicate pk on in-place overwrite");

        // DDL remap across ALL entries in per-key savepoint stacks!
        txn.remap(&old_rel, &new_rel);
        txn.abort_subxid(12); // ascending order: 12 BEFORE 13
        txn.abort_subxid(13);
        match txn.lookup(&pk) {
            StagedToastLookup::Hit(row) => {
                assert_eq!(row.len(), 3, "remapped savepoint entry must match new_rel");
                assert_eq!(row.get(2), Some(CachedColRef::Text(b"V1_overwrite")));
            }
            other => panic!("expected Hit(V1_overwrite) after ascending abort(12,13), got {other:?}"),
        }

        // Abort sp1(11) too -> restores remapped V0 from main txn!
        txn.abort_subxid(11);
        match txn.lookup(&pk) {
            StagedToastLookup::Hit(row) => assert_eq!(row.get(2), Some(CachedColRef::Text(b"V0"))),
            other => panic!("expected Hit(V0) after abort(11), got {other:?}"),
        }

        // 2) Reverse abort order (13 then 12) + Evict inside sp2
        let mut txn2 = TxnStagedToast::default();
        txn2.stage_upsert(None, pk.clone(), mk(&old_rel, b"M0"));
        txn2.stage_evict(Some(12), pk.clone());
        txn2.stage_upsert(Some(13), pk.clone(), mk(&old_rel, b"M3"));
        txn2.abort_subxid(13);
        assert_eq!(txn2.lookup(&pk), StagedToastLookup::Evicted);
        txn2.abort_subxid(12);
        match txn2.lookup(&pk) {
            StagedToastLookup::Hit(row) => assert_eq!(row.get(1), Some(CachedColRef::Text(b"M0"))),
            other => panic!("expected Hit(M0), got {other:?}"),
        }

        // 3) Budget accounting collapses cleanly to cleared_all when stacks exceed MAX_STAGED_TOAST_BYTES
        let mut big = TxnStagedToast::default();
        let chunk = vec![b'X'; 64 * 1024];
        for i in 0..80u64 {
            big.stage_upsert(Some(i + 1), format!("k{i}").into_bytes(), mk(&old_rel, &chunk));
        }
        assert!(big.cleared_all, "staged stacks exceeding MAX_STAGED_TOAST_BYTES must collapse to ClearAll");
        assert!(big.approx_bytes() <= MAX_STAGED_TOAST_BYTES);
    }
}
