//! Strictly byte-bounded FIFO cache for PostgreSQL unchanged-TOAST (`'u'`) resolution.
//!
//! Stores ONLY PostgreSQL varlena (TOAST-eligible) columns via compact single-allocation
//! [`CachedRow`] entries backed by `HashMap` with a fast deterministic word-level hasher for
//! $O(1)$ PK and XID lookups.

#![forbid(unsafe_code)]

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

mod staged;
pub(crate) use staged::{
    shed_other_txns_for_budget, staged_upsert_bytes, StagedToastLookup, TxnStagedToast,
    MAX_STAGED_TOAST_BYTES,
};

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

        // 3) Budget accounting evicts overflowing savepoints to revertible barriers (never irreversible cleared_all)
        let mut big = TxnStagedToast::default();
        let chunk = vec![b'X'; 64 * 1024];
        for i in 0..80u64 {
            big.stage_upsert(Some(i + 1), format!("k{i}").into_bytes(), mk(&old_rel, &chunk));
        }
        assert!(!big.cleared_all, "savepoint overflow must record revertible barrier, not cleared_all");
        assert!(!big.clear_seq_by_subxid.is_empty());
        assert!(big.approx_bytes() <= MAX_STAGED_TOAST_BYTES);
    }

    #[test]
    fn r5_u5_savepoint_clear_all_reverts_on_abort_and_outer_clear_persists() {
        let rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mk = |s: &[u8]| {
            CachedRow::from_tuple_varlena(&[TupleField::Text(b"1"), TupleField::Text(s)], Some(&rel), None)
        };
        let mut cache = BoundedToastCache::new(DEFAULT_TOAST_CACHE_MAX_BYTES);
        cache.insert(b"k1".to_vec(), mk(b"committed_v1"));

        // Savepoint ClearAll + same-subxid write + overwrite -> abort restores outer k2 and committed k1
        let mut txn = TxnStagedToast::default();
        txn.stage_upsert(None, b"k2".to_vec(), mk(b"outer_v2"));
        txn.stage_upsert(Some(11), b"k3".to_vec(), mk(b"sp11_pre_trunc"));
        txn.stage_clear_all(Some(11));
        assert_eq!(txn.lookup(b"k1"), StagedToastLookup::Evicted);
        assert_eq!(txn.lookup(b"k2"), StagedToastLookup::Evicted);
        assert_eq!(txn.lookup(b"k3"), StagedToastLookup::Evicted);
        // Same-subxid overwrite after ClearAll must advance op_seq so lookup hits!
        txn.stage_upsert(Some(11), b"k3".to_vec(), mk(b"sp11_post_trunc"));
        assert!(matches!(txn.lookup(b"k3"), StagedToastLookup::Hit(r) if r.get(1) == Some(CachedColRef::Text(b"sp11_post_trunc"))));
        txn.stage_clear_all(Some(12));
        txn.stage_upsert(Some(12), b"k4".to_vec(), mk(b"sp12_val"));
        txn.abort_subxid(12);
        assert_eq!(txn.lookup(b"k2"), StagedToastLookup::Evicted);
        assert!(matches!(txn.lookup(b"k3"), StagedToastLookup::Hit(r) if r.get(1) == Some(CachedColRef::Text(b"sp11_post_trunc"))));
        txn.abort_subxid(11);
        assert_eq!(txn.lookup(b"k1"), StagedToastLookup::NotStaged);
        assert!(matches!(txn.lookup(b"k2"), StagedToastLookup::Hit(r) if r.get(1) == Some(CachedColRef::Text(b"outer_v2"))));
        assert_eq!(txn.lookup(b"k3"), StagedToastLookup::NotStaged);
        assert_eq!(txn.lookup(b"k4"), StagedToastLookup::NotStaged);
        txn.apply_to_cache(&mut cache);
        assert_eq!(cache.get(b"k1").unwrap().get(1), Some(CachedColRef::Text(b"committed_v1")));
        assert_eq!(cache.get(b"k2").unwrap().get(1), Some(CachedColRef::Text(b"outer_v2")));

        // Outer None ClearAll clears committed cache even with subsequent savepoint insert
        let mut txn2 = TxnStagedToast::default();
        txn2.stage_upsert(Some(21), b"k5".to_vec(), mk(b"before_outer_clear"));
        txn2.stage_clear_all(None);
        txn2.stage_upsert(Some(22), b"k6".to_vec(), mk(b"after_outer_clear"));
        txn2.abort_subxid(22);
        txn2.apply_to_cache(&mut cache);
        assert!(cache.get(b"k1").is_none());
        assert!(cache.get(b"k2").is_none());
        assert!(cache.get(b"k5").is_none());
        assert!(cache.get(b"k6").is_none());

        // Non-aborted savepoint ClearAll applied on commit wipes prior entries and retains post-clear writes
        cache.insert(b"k7".to_vec(), mk(b"old_k7"));
        let mut txn3 = TxnStagedToast::default();
        txn3.stage_upsert(None, b"k8".to_vec(), mk(b"pre_sp_clear"));
        txn3.stage_clear_all(Some(31));
        txn3.stage_upsert(Some(31), b"k9".to_vec(), mk(b"post_sp_clear"));
        txn3.apply_to_cache(&mut cache);
        assert!(cache.get(b"k7").is_none());
        assert!(cache.get(b"k8").is_none());
        assert_eq!(cache.get(b"k9").unwrap().get(1), Some(CachedColRef::Text(b"post_sp_clear")));
    }

    #[test]
    fn r6_rl_10_savepoint_overflow_reverts_on_abort_and_preserves_outer_toast_and_max_seq() {
        let rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mk = |s: &[u8]| {
            CachedRow::from_tuple_varlena(&[TupleField::Text(b"1"), TupleField::Text(s)], Some(&rel), None)
        };
        let mut cache = BoundedToastCache::new(DEFAULT_TOAST_CACHE_MAX_BYTES);
        cache.insert(b"committed".to_vec(), mk(b"keep_me"));

        // Savepoint 42 overflows 4 MiB while outer txn holds k_outer -> abort(42) restores k_outer & committed.
        let mut txn = TxnStagedToast::default();
        txn.stage_upsert(None, b"k_outer".to_vec(), mk(b"outer_val"));
        let big = vec![b'Z'; MAX_STAGED_TOAST_BYTES + 1024];
        txn.stage_upsert(Some(42), b"k_sp".to_vec(), mk(&big));
        assert!(!txn.cleared_all, "savepoint overflow must be revertible");
        assert!(txn.approx_bytes() <= MAX_STAGED_TOAST_BYTES);
        assert_eq!(txn.lookup(b"k_outer"), StagedToastLookup::Evicted);
        txn.abort_subxid(42);
        assert!(matches!(txn.lookup(b"k_outer"), StagedToastLookup::Hit(r) if r.get(1) == Some(CachedColRef::Text(b"outer_val"))));
        assert_eq!(txn.lookup(b"committed"), StagedToastLookup::NotStaged);
        txn.apply_to_cache(&mut cache);
        assert_eq!(cache.get(b"committed").unwrap().get(1), Some(CachedColRef::Text(b"keep_me")));
        assert_eq!(cache.get(b"k_outer").unwrap().get(1), Some(CachedColRef::Text(b"outer_val")));

        // Outer None overflow still collapses irreversibly to cleared_all = true.
        let mut outer_ov = TxnStagedToast::default();
        outer_ov.stage_upsert(None, b"k_big".to_vec(), mk(&big));
        assert!(outer_ov.cleared_all);
        assert_eq!(outer_ov.approx_bytes(), 0);
    }

    #[test]
    fn r7_rl_3_savepoint_barrier_sheds_outer_payloads_and_bounds_cross_txn_spam() {
        let rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mk = |s: &[u8]| {
            CachedRow::from_tuple_varlena(&[TupleField::Text(b"1"), TupleField::Text(s)], Some(&rel), None)
        };
        let mut cache = BoundedToastCache::new(DEFAULT_TOAST_CACHE_MAX_BYTES);
        cache.insert(b"committed".to_vec(), mk(b"keep_me"));
        cache.insert(b"k_outer".to_vec(), mk(b"stale_committed_outer"));

        // (a) Cross-txn pressure (target=0) on subxid=42 retains !cleared_all and restores on abort.
        let mut txn_a = TxnStagedToast::default();
        txn_a.stage_clear_all(Some(42));
        txn_a.evict_to_target(Some(42), 0);
        assert!(!txn_a.cleared_all);
        txn_a.abort_subxid(42);
        assert_eq!(txn_a.approx_bytes(), 0);
        assert_eq!(txn_a.lookup(b"committed"), StagedToastLookup::NotStaged);

        // (b) Outer ~4 MiB + stage_clear_all(Some(42)) keeps !cleared_all, tombstones outer (no stale read), preserves committed.
        let base_overhead = mk(b"").heap_bytes() + b"k_outer".len() + 24 + 24;
        let big_outer = vec![b'O'; MAX_STAGED_TOAST_BYTES - base_overhead - 16];
        let mut txn_b = TxnStagedToast::default();
        txn_b.stage_upsert(None, b"k_outer".to_vec(), mk(&big_outer));
        assert!(!txn_b.cleared_all, "outer payload sized just under 4 MiB must fit");
        assert!(txn_b.approx_bytes() <= MAX_STAGED_TOAST_BYTES);
        txn_b.stage_clear_all(Some(42));
        assert!(!txn_b.cleared_all, "savepoint ClearAll over 4 MiB outer must stay revertible");
        assert!(txn_b.approx_bytes() <= MAX_STAGED_TOAST_BYTES);
        assert_eq!(txn_b.lookup(b"k_outer"), StagedToastLookup::Evicted);
        txn_b.abort_subxid(42);
        assert_eq!(txn_b.lookup(b"committed"), StagedToastLookup::NotStaged);
        assert_eq!(txn_b.lookup(b"k_outer"), StagedToastLookup::Evicted, "tombstone prevents stale committed read");
        txn_b.apply_to_cache(&mut cache);
        assert_eq!(cache.get(b"committed").unwrap().get(1), Some(CachedColRef::Text(b"keep_me")));
        assert!(cache.get(b"k_outer").is_none());

        // (c) Exceeding MAX_CLEAR_BARRIERS escalates cleanly to cleared_all = true.
        let mut spam = TxnStagedToast::default();
        for sx in 0..=staged::MAX_CLEAR_BARRIERS as u64 {
            spam.stage_clear_all(Some(sx));
        }
        assert!(spam.cleared_all);
        assert_eq!(spam.approx_bytes(), 0);

        // (d) Concurrent B_1..B_N savepoint barriers while Txn A holds ~4 MiB stay strictly <= budget via shed_other_txns_for_budget.
        let mut map = FastHashMap::default();
        let mut hold = TxnStagedToast::default();
        hold.stage_upsert(None, b"a_big".to_vec(), mk(&big_outer));
        let mut total = hold.approx_bytes();
        map.insert(1u64, hold);
        for bx in 2..=20u64 {
            let t = map.entry(bx).or_default();
            let before = t.approx_bytes();
            t.stage_clear_all(Some(42));
            let mut cur = total.saturating_sub(before).saturating_add(t.approx_bytes());
            if cur > MAX_STAGED_TOAST_BYTES {
                let freed = shed_other_txns_for_budget(&mut map, bx, cur - MAX_STAGED_TOAST_BYTES);
                cur = cur.saturating_sub(freed);
            }
            total = cur;
            assert!(total <= MAX_STAGED_TOAST_BYTES);
        }
        assert!(!map[&1].cleared_all, "outer payload tombstoning must preserve !cleared_all");
        assert_eq!(map[&1].lookup(b"a_big"), StagedToastLookup::Evicted);

        // Barrier-only fallback escalates victim to collapse_to_clear_all() while keeping its map entry.
        let mut barrier_map = FastHashMap::default();
        let mut v = TxnStagedToast::default();
        v.stage_clear_all(Some(7));
        barrier_map.insert(1u64, v);
        let freed = shed_other_txns_for_budget(&mut barrier_map, 2, 100);
        assert!(freed > 0);
        assert!(barrier_map.contains_key(&1));
        assert!(barrier_map[&1].cleared_all);
        assert_eq!(barrier_map[&1].approx_bytes(), 0);
    }

    #[test]
    fn r8_rl_1_subxid_collapse_enforces_max_clear_barriers_in_linear_time() {
        let rel = PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mk = |s: &[u8]| {
            CachedRow::from_tuple_varlena(&[TupleField::Text(b"1"), TupleField::Text(s)], Some(&rel), None)
        };
        let seed_tiny_savepoints = |txn: &mut TxnStagedToast, count: u64| {
            for sx in 1..=count {
                txn.stage_evict(Some(sx), (sx as u16).to_le_bytes().to_vec());
            }
        };

        // 1) shed_other_txns_for_budget (target = 0) with K = 50,000 distinct 2-byte PK savepoints (< 4 MiB).
        let k = 50_000u64;
        let mut victim = TxnStagedToast::default();
        seed_tiny_savepoints(&mut victim, k);
        assert!(!victim.cleared_all);
        assert!(victim.clear_seq_by_subxid.is_empty());
        assert_eq!(victim.subxid_keys.len(), k as usize);
        let before = victim.approx_bytes();
        assert_eq!(before, 50_000 * 76);
        assert!(before < MAX_STAGED_TOAST_BYTES);
        let mut map = FastHashMap::default();
        map.insert(1u64, victim);
        map.insert(2u64, TxnStagedToast::default());
        let freed = shed_other_txns_for_budget(&mut map, 2, MAX_STAGED_TOAST_BYTES);
        assert_eq!(freed, before);
        assert!(map[&1].cleared_all);
        assert!(map[&1].clear_seq_by_subxid.is_empty());
        assert!(map[&1].subxid_keys.is_empty());
        assert_eq!(map[&1].approx_bytes(), 0);

        // 2) evict_to_target (target > 0) escalates cleanly once barriers exceed MAX_CLEAR_BARRIERS.
        let mut ev = TxnStagedToast::default();
        seed_tiny_savepoints(&mut ev, k);
        ev.evict_to_target(None, 1_000_000);
        assert!(ev.cleared_all);
        assert!(ev.clear_seq_by_subxid.is_empty());
        assert!(ev.subxid_keys.is_empty());
        assert_eq!(ev.approx_bytes(), 0);

        // 3) Partial collapse stops immediately once approx_bytes <= target_bytes (no clear_all).
        let mut partial = TxnStagedToast::default();
        seed_tiny_savepoints(&mut partial, 2_000);
        partial.stage_upsert(Some(2_001), b"big".to_vec(), mk(&vec![b'B'; 100 * 1024]));
        let target = partial.approx_bytes() - 50_000;
        partial.evict_to_target(None, target);
        assert!(!partial.cleared_all);
        assert_eq!(partial.clear_seq_by_subxid.len(), 1);
        assert_eq!(partial.subxid_keys.len(), 2_000);
        assert!(partial.approx_bytes() <= target);

        // 4) Full overlap between 1024 pre-existing barriers and top subxids still escalates without stalling.
        let mut overlap = TxnStagedToast::default();
        for sx in 1..=staged::MAX_CLEAR_BARRIERS as u64 {
            overlap.stage_clear_all(Some(sx));
        }
        seed_tiny_savepoints(&mut overlap, 2_000);
        assert!(!overlap.cleared_all);
        assert_eq!(overlap.clear_seq_by_subxid.len(), staged::MAX_CLEAR_BARRIERS);
        overlap.evict_to_target(None, 1);
        assert!(overlap.cleared_all);
        assert!(overlap.clear_seq_by_subxid.is_empty());
        assert_eq!(overlap.approx_bytes(), 0);

        // 5) Exact boundary in-place refresh at len == MAX_CLEAR_BARRIERS stays revertible (!cleared_all).
        let mut exact = TxnStagedToast::default();
        for sx in 1..=staged::MAX_CLEAR_BARRIERS as u64 {
            exact.stage_clear_all(Some(sx));
        }
        let boundary_sx = staged::MAX_CLEAR_BARRIERS as u64;
        exact.stage_evict(Some(boundary_sx), b"refresh".to_vec());
        exact.evict_to_target(Some(boundary_sx), 0);
        assert!(!exact.cleared_all);
        assert_eq!(exact.clear_seq_by_subxid.len(), staged::MAX_CLEAR_BARRIERS);
    }
}
