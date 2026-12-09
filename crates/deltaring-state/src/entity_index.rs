use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StringViewArray};
use arrow_row::{RowConverter, SortField};
use hashbrown::HashTable;
use deltaring_core::{deterministic_hash64, CoreError};

use crate::blob_column::{ArenaSnapshotHandles, ByteArena};
use crate::free_list::{FreeListBitmap, OCCUPIED_WORDS_PER_PAGE};
use crate::key_entry::{
    decode_key_entry, EntityKeyRef, KeyEntry, TAG_ARENA, TAG_INLINE_BASE,
};
use crate::paged_column::{VNodePagedColumn, VNODE_PAGE_LEN};
use crate::prefetch::prefetch_slice_slot;

const NULL_KEY_HASH: u64 = 0x9e37_79b9_7f4a_7c15;

/// Per-`VNode` SwissTable (`HashTable<u32>`) mapping single or composite keys to dense `EntityId`s.
///
/// Key descriptors live in `VNodePagedColumn<KeyEntry>` (`16B` `Copy` inline + `64 KB` CoW Arena)
/// alongside CoW `FreeListBitmap` occupancy pages so `freeze_vnode()` is strictly `O(num_pages)`
/// with zero per-entity iteration and zero atomic reference-count storms on CoW page splits.
#[derive(Clone, Debug, Default)]
pub struct VNodeEntityIndex {
    table: HashTable<u32>,
    free_list: FreeListBitmap,
    key_col: VNodePagedColumn<KeyEntry>,
    hashes_by_eid: Vec<u64>,
    arena: ByteArena,
    hashes_scratch: Vec<u64>,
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
    fn key_matches_bytes(&self, eid: u32, raw_key: &[u8]) -> bool {
        let Some(entry) = self.key_col.get_ref(eid) else {
            return false;
        };
        let tag = entry.bytes[0];
        if (tag & TAG_INLINE_BASE) != 0 {
            let len = (tag & 0x0F) as usize;
            return len == raw_key.len() && &entry.bytes[1..1 + len] == raw_key;
        }
        if tag == TAG_ARENA {
            if entry.arena_len() != raw_key.len() || entry.bytes[1..4] != raw_key[..3] {
                return false;
            }
            matches!(self.arena.decode(entry), Some(EntityKeyRef::Bytes(b)) if b == raw_key)
        } else {
            false
        }
    }

    fn insert_entry(&mut self, hash: u64, entry: KeyEntry) -> u32 {
        let eid = self.free_list.allocate();
        let idx = eid as usize;
        if idx >= self.hashes_by_eid.len() {
            self.hashes_by_eid.resize(idx + 1, 0);
        }
        self.hashes_by_eid[idx] = hash;
        self.key_col.write(eid, entry);
        let hashes = &self.hashes_by_eid;
        self.table
            .insert_unique(hash, eid, |&existing| hashes[existing as usize]);
        self.mutation_gen = self.mutation_gen.wrapping_add(1);
        eid
    }

    /// Resolves or allocates the dedicated SQL `NULL` key (strictly distinct from `b""`).
    #[inline]
    pub fn resolve_null(&mut self) -> u32 {
        if let Some(&eid) = self.table.find(NULL_KEY_HASH, |&id| {
            self.key_col.get_ref(id).is_some_and(KeyEntry::is_null_key)
        }) {
            return eid;
        }
        self.insert_entry(NULL_KEY_HASH, KeyEntry::null_key())
    }

    /// Read-only lookup for a raw byte key without allocating a new `EntityId`.
    #[inline]
    pub fn lookup_bytes(&self, raw_key: &[u8]) -> Option<u32> {
        let h = deterministic_hash64(raw_key);
        self.table
            .find(h, |&id| self.key_matches_bytes(id, raw_key))
            .copied()
    }

    /// Resolves or allocates a single raw byte key into its dense `EntityId`.
    #[inline]
    pub fn resolve_bytes(&mut self, raw_key: &[u8]) -> u32 {
        let h = deterministic_hash64(raw_key);
        self.resolve_hashed(h, raw_key)
    }

    #[inline]
    fn resolve_hashed(&mut self, hash: u64, raw_key: &[u8]) -> u32 {
        if let Some(&eid) = self
            .table
            .find(hash, |&id| self.key_matches_bytes(id, raw_key))
        {
            return eid;
        }
        let entry = self.arena.alloc_entry(raw_key);
        self.insert_entry(hash, entry)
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
                let new_entry = self.arena.alloc_arena_entry(old_bytes);
                self.key_col.write(eid, new_entry);
            }
        }
    }

    /// Retires an expired `EntityId`, freeing both its SwissTable entry and `KeyEntry` in-place.
    pub fn retire_entity(&mut self, eid: u32) -> bool {
        if !self.free_list.release(eid) {
            return false;
        }
        self.mutation_gen = self.mutation_gen.wrapping_add(1);
        let idx = eid as usize;
        let hash = self.hashes_by_eid[idx];
        if let Ok(entry) = self.table.find_entry(hash, |&id| id == eid) {
            entry.remove();
        }
        if let Some(entry) = self.key_col.get_ref(eid) {
            self.arena.record_dead(entry);
        }
        self.key_col.reset_slot(eid);
        self.hashes_by_eid[idx] = 0;

        if self.arena.should_compact() {
            self.compact_arena();
        }
        true
    }

    /// Fast two-stage ROF batch resolver for zero-copy `StringViewArray` keys.
    ///
    /// Distinguishes SQL `NULL` entries (`resolve_null`) from empty string `""` keys.
    pub fn resolve_str_views(&mut self, col: &StringViewArray, out: &mut Vec<u32>) {
        let len = col.len();
        out.clear();
        out.reserve(len);

        self.hashes_scratch.clear();
        self.hashes_scratch.reserve(len);
        for row in 0..len {
            if row + 16 < len && !col.is_null(row + 16) {
                prefetch_slice_slot(col.value(row + 16).as_bytes(), 0);
            }
            if col.is_null(row) {
                self.hashes_scratch.push(NULL_KEY_HASH);
            } else {
                self.hashes_scratch
                    .push(deterministic_hash64(col.value(row).as_bytes()));
            }
        }

        for row in 0..len {
            let eid = if col.is_null(row) {
                self.resolve_null()
            } else {
                let h = self.hashes_scratch[row];
                self.resolve_hashed(h, col.value(row).as_bytes())
            };
            out.push(eid);
        }
    }

    /// Composite multi-column key batch resolver backed by `arrow-row` deterministic encoding.
    pub fn resolve_composite_columns(
        &mut self,
        key_cols: &[ArrayRef],
        out: &mut Vec<u32>,
    ) -> Result<(), CoreError> {
        let Some(first) = key_cols.first() else {
            out.clear();
            return Ok(());
        };
        let len = first.len();
        let fields: Vec<SortField> = key_cols
            .iter()
            .map(|c| SortField::new(c.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields)?;
        let rows = converter.convert_columns(key_cols)?;

        out.clear();
        out.reserve(len);
        self.hashes_scratch.clear();
        self.hashes_scratch.reserve(len);
        for r in 0..len {
            self.hashes_scratch
                .push(deterministic_hash64(rows.row(r).as_ref()));
        }
        for r in 0..len {
            let h = self.hashes_scratch[r];
            let eid = self.resolve_hashed(h, rows.row(r).as_ref());
            out.push(eid);
        }
        Ok(())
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
    ///
    /// Fails fast with `CoreError::StateStore` if any occupied `eid` is out of bounds,
    /// has an undecodable key, or duplicates another occupied `eid`'s key.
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
        let mut hashes_by_eid = vec![0u64; high_water_mark as usize];
        let mut table = HashTable::with_capacity(free_list.active_count() as usize);

        for eid in 0..high_water_mark {
            if !free_list.is_occupied(eid) {
                continue;
            }
            let entry = key_col.get_ref(eid).ok_or_else(|| {
                CoreError::StateStore(format!("missing key page for occupied eid {eid}"))
            })?;
            let decoded = arena.decode(entry).ok_or_else(|| {
                CoreError::StateStore(format!("undecodable key entry for occupied eid {eid}"))
            })?;

            match decoded {
                EntityKeyRef::Null => {
                    if table
                        .find(NULL_KEY_HASH, |&id| {
                            key_col.get_ref(id).is_some_and(KeyEntry::is_null_key)
                        })
                        .is_some()
                    {
                        return Err(CoreError::StateStore(format!(
                            "duplicate SQL NULL entity key at eid {eid}"
                        )));
                    }
                    hashes_by_eid[eid as usize] = NULL_KEY_HASH;
                    table.insert_unique(NULL_KEY_HASH, eid, |&existing| {
                        hashes_by_eid[existing as usize]
                    });
                }
                EntityKeyRef::Bytes(raw_key) => {
                    let h = deterministic_hash64(raw_key);
                    if table
                        .find(h, |&id| {
                            key_col
                                .get_ref(id)
                                .and_then(|e| arena.decode(e))
                                == Some(EntityKeyRef::Bytes(raw_key))
                        })
                        .is_some()
                    {
                        return Err(CoreError::StateStore(format!(
                            "duplicate entity key at eid {eid}"
                        )));
                    }
                    hashes_by_eid[eid as usize] = h;
                    table.insert_unique(h, eid, |&existing| hashes_by_eid[existing as usize]);
                }
            }
        }

        Ok(Self {
            table,
            free_list,
            key_col,
            hashes_by_eid,
            arena,
            hashes_scratch: Vec::new(),
            mutation_gen: 0,
        })
    }
}
