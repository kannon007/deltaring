use std::sync::Arc;

use arrow_array::{Array, BooleanArray, StringViewArray};
use deltaring_core::{fast_hash64, fast_hash_u128, CoreError};

use crate::blob_column::{ArenaSnapshotHandles, ByteArena};
use crate::entity_table::{FlatKeyTable, MIN_TABLE_CAP};
use crate::free_list::{FreeListBitmap, OCCUPIED_WORDS_PER_PAGE};
use crate::key_entry::{
    decode_key_entry, inline_arrow_view_to_key_u128, EntityKeyRef, KeyEntry, MAX_INLINE_KEY_LEN,
    TAG_INLINE_BASE,
};
use crate::paged_column::{VNodePagedColumn, VNODE_PAGE_LEN};

const NULL_KEY_HASH: u64 = 0x9e37_79b9_7f4a_7c15;
const PIPE_RING_LEN: usize = 64;
const PIPE_RING_MASK: usize = PIPE_RING_LEN - 1;
const BUCKET_PREFETCH_DIST: usize = 40;

#[inline(always)]
fn hash_arena_key(raw: &[u8]) -> u64 {
    debug_assert!(raw.len() > MAX_INLINE_KEY_LEN);
    fast_hash64(raw)
}

/// Per-`VNode` flat power-of-2 open-addressed index mapping single or composite keys to dense
/// arrival-ordered `EntityId`s (`0, 1, 2, ...`).
///
/// Key descriptors live in `VNodePagedColumn<KeyEntry>` (`16B` `Copy` inline + `64 KB` CoW Arena)
/// alongside CoW `FreeListBitmap` occupancy pages so `freeze_vnode()` is strictly `O(num_pages)`
/// with zero per-entity iteration and bit-identical `0..high_water_mark` serialization.
#[derive(Clone, Debug, Default)]
pub struct VNodeEntityIndex {
    table: FlatKeyTable,
    free_list: FreeListBitmap,
    key_col: VNodePagedColumn<KeyEntry>,
    arena: ByteArena,
    mutation_gen: u64,
}

impl VNodeEntityIndex {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn mutation_gen(&self) -> u64 {
        self.mutation_gen
    }

    #[inline]
    pub fn active_entities(&self) -> u32 {
        self.free_list.active_count()
    }

    #[inline]
    pub fn high_water_mark(&self) -> u32 {
        self.free_list.high_water_mark()
    }

    #[inline]
    pub fn is_occupied(&self, eid: u32) -> bool {
        self.free_list.is_occupied(eid)
    }

    #[inline]
    pub fn entity_key(&self, eid: u32) -> Option<EntityKeyRef<'_>> {
        if !self.free_list.is_occupied(eid) {
            return None;
        }
        let entry = self.key_col.get_ref(eid)?;
        self.arena.decode(entry)
    }

    #[inline]
    pub fn key_bytes(&self, eid: u32) -> Option<&[u8]> {
        match self.entity_key(eid) {
            Some(EntityKeyRef::Bytes(b)) => Some(b),
            _ => None,
        }
    }

    #[inline]
    fn allocate_and_insert(&mut self, hash: u64, entry: KeyEntry) -> u32 {
        let eid = self.free_list.allocate();
        self.key_col.write(eid, entry);
        self.table.insert_raw(hash, entry.to_u128(), eid);
        self.mutation_gen = self.mutation_gen.wrapping_add(1);
        eid
    }

    #[inline]
    fn resolve_direct_u128(&mut self, hash: u64, key_u128: u128) -> u32 {
        if let Some(eid) = self.table.find_direct_u128(hash, key_u128) {
            return eid;
        }
        self.allocate_and_insert(hash, KeyEntry::from_u128(key_u128))
    }

    #[inline]
    fn resolve_arena_hashed(&mut self, hash: u64, raw_key: &[u8]) -> u32 {
        if let Some(eid) = self.table.find_arena(hash, raw_key, &self.arena) {
            return eid;
        }
        let entry = self.arena.alloc_arena_entry(raw_key);
        self.allocate_and_insert(hash, entry)
    }

    /// Resolves or allocates the dedicated SQL `NULL` key (strictly distinct from `b""`).
    #[inline]
    pub fn resolve_null(&mut self) -> u32 {
        self.resolve_direct_u128(NULL_KEY_HASH, KeyEntry::null_key().to_u128())
    }

    /// Read-only lookup for a raw byte key without allocating a new `EntityId`.
    #[inline]
    pub fn lookup_bytes(&self, raw_key: &[u8]) -> Option<u32> {
        if raw_key.len() <= MAX_INLINE_KEY_LEN {
            let key_u128 = KeyEntry::inline(raw_key).to_u128();
            self.table.find_direct_u128(fast_hash_u128(key_u128), key_u128)
        } else {
            self.table
                .find_arena(hash_arena_key(raw_key), raw_key, &self.arena)
        }
    }

    /// Resolves or allocates a single raw byte key into its dense `EntityId`.
    #[inline]
    pub fn resolve_bytes(&mut self, raw_key: &[u8]) -> u32 {
        if raw_key.len() <= MAX_INLINE_KEY_LEN {
            let key_u128 = KeyEntry::inline(raw_key).to_u128();
            self.resolve_direct_u128(fast_hash_u128(key_u128), key_u128)
        } else {
            self.resolve_arena_hashed(hash_arena_key(raw_key), raw_key)
        }
    }

    #[cold]
    fn compact_arena(&mut self) {
        let (old_pages, old_blobs) = self.arena.take_for_compaction();
        let hwm = self.free_list.high_water_mark();
        for eid in 0..hwm {
            if !self.free_list.is_occupied(eid) {
                continue;
            }
            let Some(&entry) = self.key_col.get_ref(eid) else {
                continue;
            };
            if !entry.is_arena() {
                continue;
            }
            if let Some(EntityKeyRef::Bytes(old_bytes)) =
                decode_key_entry(&entry, &old_pages, &old_blobs)
            {
                let h = hash_arena_key(old_bytes);
                let new_entry = self.arena.alloc_arena_entry(old_bytes);
                self.key_col.write(eid, new_entry);
                self.table.update_key_for_eid(h, eid, new_entry.to_u128());
            }
        }
    }

    /// Retires an expired `EntityId`, freeing both its hash slot and `KeyEntry` in-place.
    pub fn retire_entity(&mut self, eid: u32) -> bool {
        if !self.free_list.release(eid) {
            return false;
        }
        self.mutation_gen = self.mutation_gen.wrapping_add(1);
        if let Some(&entry) = self.key_col.get_ref(eid) {
            let hash = if entry.is_null_key() {
                Some(NULL_KEY_HASH)
            } else if (entry.bytes[0] & TAG_INLINE_BASE) != 0 {
                Some(fast_hash_u128(entry.to_u128()))
            } else if let Some(EntityKeyRef::Bytes(raw)) = self.arena.decode(&entry) {
                Some(hash_arena_key(raw))
            } else {
                None
            };
            if let Some(h) = hash {
                self.table.remove_by_eid(h, eid);
            }
            self.arena.record_dead(&entry);
        }
        self.key_col.reset_slot(eid);

        if self.arena.should_compact() {
            self.compact_arena();
        }
        true
    }

    #[inline(always)]
    fn stage_str_view_row(
        col: &StringViewArray,
        views: &[u128],
        has_nulls: bool,
        row: usize,
    ) -> (u64, u128) {
        if has_nulls && col.is_null(row) {
            return (NULL_KEY_HASH, KeyEntry::null_key().to_u128());
        }
        let view = views[row];
        let vlen = (view as u32) as usize;
        if vlen <= 12 {
            let k = inline_arrow_view_to_key_u128(view);
            (fast_hash_u128(k), k)
        } else if vlen <= MAX_INLINE_KEY_LEN {
            let k = KeyEntry::inline(col.value(row).as_bytes()).to_u128();
            (fast_hash_u128(k), k)
        } else {
            (hash_arena_key(col.value(row).as_bytes()), 0)
        }
    }

    /// Fast ROF pipelined batch resolver for zero-copy `StringViewArray` keys.
    ///
    /// Hashes inline `<= 12B` keys directly from `StringViewArray::views()` (`u128`), prefetches
    /// flat hash buckets `40` rows ahead into L1, and resolves hits with a single `u128` compare.
    pub fn resolve_str_views(&mut self, col: &StringViewArray, out: &mut Vec<u32>) {
        self.resolve_valid_str_views(col, None, out);
    }

    /// DLQ-aware variant of [`Self::resolve_str_views`]: writes `u32::MAX` for dirty rows
    /// (`dlq_mask == true`) without allocating `EntityId`, `KeyEntry`, or `ByteArena` storage.
    pub fn resolve_valid_str_views(
        &mut self,
        col: &StringViewArray,
        dlq_mask: Option<&BooleanArray>,
        out: &mut Vec<u32>,
    ) {
        let len = col.len();
        out.clear();
        if len == 0 {
            return;
        }
        if let Some(m) = dlq_mask {
            assert_eq!(m.len(), len, "dlq_mask length mismatch");
            if m.true_count() == len {
                out.resize(len, u32::MAX);
                return;
            }
        }
        let is_dirty = |r: usize| dlq_mask.is_some_and(|m| m.is_valid(r) && m.value(r));
        out.reserve(len);
        if self.table.is_empty_backing() {
            self.table.grow(MIN_TABLE_CAP);
        }

        let views = col.views().as_ref();
        let has_nulls = col.null_count() > 0;
        let mut pipe_hash = [0u64; PIPE_RING_LEN];
        let mut pipe_key = [0u128; PIPE_RING_LEN];

        let prime = BUCKET_PREFETCH_DIST.min(len);
        let init_mask = self.table.mask();
        for row in 0..prime {
            if is_dirty(row) {
                continue;
            }
            let (h, k) = Self::stage_str_view_row(col, views, has_nulls, row);
            pipe_hash[row] = h;
            pipe_key[row] = k;
            self.table.prefetch_bucket(h, init_mask);
        }

        for row in 0..len {
            let ahead = row + BUCKET_PREFETCH_DIST;
            if ahead < len && !is_dirty(ahead) {
                let (ah, ak) = Self::stage_str_view_row(col, views, has_nulls, ahead);
                let slot_idx = ahead & PIPE_RING_MASK;
                pipe_hash[slot_idx] = ah;
                pipe_key[slot_idx] = ak;
                self.table.prefetch_bucket(ah, self.table.mask());
            }
            if is_dirty(row) {
                out.push(u32::MAX);
                continue;
            }
            let cur_idx = row & PIPE_RING_MASK;
            let h = pipe_hash[cur_idx];
            let k = pipe_key[cur_idx];
            let eid = if k != 0 {
                self.resolve_direct_u128(h, k)
            } else {
                self.resolve_arena_hashed(h, col.value(row).as_bytes())
            };
            out.push(eid);
        }
    }

    #[inline]
    pub fn occupied_snapshot_handles(&self) -> Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>> {
        self.free_list.snapshot_handles()
    }

    #[inline]
    pub fn key_snapshot_handles(&self) -> Vec<Arc<[KeyEntry; VNODE_PAGE_LEN]>> {
        self.key_col.snapshot_handles()
    }

    #[inline]
    pub fn arena_snapshot_handles(&self) -> ArenaSnapshotHandles {
        self.arena.snapshot_handles()
    }

    /// Reconstructs a [`VNodeEntityIndex`] losslessly from frozen CoW handles.
    pub(crate) fn from_frozen(
        high_water_mark: u32,
        occupied_pages: Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>>,
        key_pages: Vec<Arc<[KeyEntry; VNODE_PAGE_LEN]>>,
        arena_pages: Vec<Arc<[u8; crate::key_entry::ARENA_PAGE_BYTES]>>,
        oversized_blobs: Vec<Arc<[u8]>>,
    ) -> Result<Self, CoreError> {
        let free_list = FreeListBitmap::from_occupied_pages(occupied_pages, high_water_mark)?;
        let arena = ByteArena::from_frozen(arena_pages, oversized_blobs);
        let key_col = VNodePagedColumn::from_pages(key_pages);
        let table = FlatKeyTable::with_capacity_for_active(free_list.active_count() as usize);
        let mut idx = Self { table, free_list, key_col, arena, mutation_gen: 0 };

        for eid in 0..high_water_mark {
            if !idx.free_list.is_occupied(eid) {
                continue;
            }
            let entry = *idx.key_col.get_ref(eid).ok_or_else(|| {
                CoreError::StateStore(format!("missing key page for occupied eid {eid}"))
            })?;
            let decoded = idx.arena.decode(&entry).ok_or_else(|| {
                CoreError::StateStore(format!("undecodable key entry for occupied eid {eid}"))
            })?;
            match decoded {
                EntityKeyRef::Null => {
                    let k = KeyEntry::null_key().to_u128();
                    if idx.table.find_direct_u128(NULL_KEY_HASH, k).is_some() {
                        return Err(CoreError::StateStore(format!(
                            "duplicate SQL NULL entity key at eid {eid}"
                        )));
                    }
                    idx.table.insert_raw(NULL_KEY_HASH, k, eid);
                }
                EntityKeyRef::Bytes(raw_key) => {
                    if raw_key.len() <= MAX_INLINE_KEY_LEN {
                        let k = KeyEntry::inline(raw_key).to_u128();
                        let h = fast_hash_u128(k);
                        if idx.table.find_direct_u128(h, k).is_some() {
                            return Err(CoreError::StateStore(format!(
                                "duplicate entity key at eid {eid}"
                            )));
                        }
                        idx.table.insert_raw(h, k, eid);
                    } else {
                        let h = hash_arena_key(raw_key);
                        if idx.table.find_arena(h, raw_key, &idx.arena).is_some() {
                            return Err(CoreError::StateStore(format!(
                                "duplicate entity key at eid {eid}"
                            )));
                        }
                        idx.table.insert_raw(h, entry.to_u128(), eid);
                    }
                }
            }
        }
        Ok(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrow_inline_view_conversion_matches_key_entry_inline_for_all_lengths() {
        let samples: Vec<String> = (0..=12)
            .map(|len| (0..len).map(|i| (b'a' + (i as u8)) as char).collect())
            .collect();
        let sv = StringViewArray::from(samples.iter().map(String::as_str).collect::<Vec<_>>());
        for (i, s) in samples.iter().enumerate() {
            assert_eq!(
                inline_arrow_view_to_key_u128(sv.views()[i]),
                KeyEntry::inline(s.as_bytes()).to_u128(),
                "mismatch at len={}",
                s.len()
            );
        }
    }

    #[test]
    fn flat_table_handles_mixed_lengths_null_retire_backward_shift_and_arena_compaction() {
        let mut idx = VNodeEntityIndex::new();
        let k13 = "thirteen_byte";
        let k15 = "fifteen_byte_15";
        let k_long = "arena_backed_long_entity_key_exceeding_15_bytes_0001";
        let sv = StringViewArray::from(vec![
            None,
            Some(""),
            Some("AAPL"),
            Some("SYM_0000123"),
            Some(k13),
            Some(k15),
            Some(k_long),
            Some("AAPL"),
            None,
        ]);
        let mut eids = Vec::new();
        idx.resolve_str_views(&sv, &mut eids);
        assert_eq!(eids, vec![0, 1, 2, 3, 4, 5, 6, 2, 0]);
        assert_eq!(idx.lookup_bytes(b""), Some(1));
        assert_eq!(idx.lookup_bytes(b"AAPL"), Some(2));
        assert_eq!(idx.lookup_bytes(b"SYM_0000123"), Some(3));
        assert_eq!(idx.lookup_bytes(k13.as_bytes()), Some(4));
        assert_eq!(idx.lookup_bytes(k15.as_bytes()), Some(5));
        assert_eq!(idx.lookup_bytes(k_long.as_bytes()), Some(6));

        let mut expected = std::collections::BTreeMap::new();
        for i in 0..500u32 {
            let k = if i % 4 == 0 {
                format!("long_arena_stress_key_{i:08}_padding_xyz")
            } else {
                format!("K_{i:05}")
            };
            let eid = idx.resolve_bytes(k.as_bytes());
            expected.insert(k, eid);
        }
        let keys: Vec<(String, u32)> = expected.iter().map(|(k, &e)| (k.clone(), e)).collect();
        for (n, (k, eid)) in keys.iter().enumerate() {
            if n % 2 == 1 {
                assert!(idx.retire_entity(*eid));
                assert_eq!(idx.lookup_bytes(k.as_bytes()), None);
                expected.remove(k);
            }
        }
        for (k, &eid) in &expected {
            assert_eq!(idx.lookup_bytes(k.as_bytes()), Some(eid));
            assert_eq!(idx.resolve_bytes(k.as_bytes()), eid);
        }
        let mut big_eids = Vec::new();
        for i in 0..200u32 {
            let mut big = vec![b'X'; 8192];
            big[0..4].copy_from_slice(&i.to_le_bytes());
            big_eids.push((idx.resolve_bytes(&big), big));
        }
        for (eid, _) in big_eids.iter().take(160) {
            assert!(idx.retire_entity(*eid));
        }
        for (eid, bytes) in big_eids.iter().skip(160) {
            assert_eq!(idx.lookup_bytes(bytes), Some(*eid));
        }
        assert_eq!(idx.lookup_bytes(k_long.as_bytes()), Some(6));
    }

    #[test]
    fn resolve_valid_str_views_skips_dirty_rows_without_allocating() {
        let mut idx = VNodeEntityIndex::new();
        let sv = StringViewArray::from(vec![
            Some("DIRTY_SHORT"),
            Some("dirty_long_arena_key_exceeding_15_bytes_001"),
            Some("VALID_A"),
            Some("DIRTY_2"),
            Some("VALID_B"),
        ]);
        let dlq = BooleanArray::from(vec![true, true, false, true, false]);
        let mut eids = Vec::new();
        idx.resolve_valid_str_views(&sv, Some(&dlq), &mut eids);
        assert_eq!(eids, vec![u32::MAX, u32::MAX, 0, u32::MAX, 1]);
        assert_eq!(idx.active_entities(), 2);
        assert_eq!(idx.high_water_mark(), 2);
        assert!(idx.arena_snapshot_handles().0.is_empty());
        assert!(idx.arena_snapshot_handles().1.is_empty());

        let all_dirty_sv = StringViewArray::from(vec!["ONLY_DIRTY_1", "only_dirty_arena_key_long_0002"]);
        let all_dirty = BooleanArray::from(vec![true, true]);
        idx.resolve_valid_str_views(&all_dirty_sv, Some(&all_dirty), &mut eids);
        assert_eq!(eids, vec![u32::MAX, u32::MAX]);
        assert_eq!(idx.active_entities(), 2);
        assert_eq!(idx.high_water_mark(), 2);
    }
}
