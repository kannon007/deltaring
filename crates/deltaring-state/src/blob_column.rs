use std::sync::Arc;

use crate::key_entry::{
    decode_key_entry, EntityKeyRef, KeyEntry, ARENA_PAGE_BYTES, MAX_INLINE_KEY_LEN,
    OVERSIZED_CHUNK_FLAG,
};
use crate::paged_column::{alloc_zeroed_arc_page, VNodePagedColumn, VNODE_PAGE_LEN};

const COMPACT_DEAD_BYTES_MIN: usize = 1_048_576;

/// Frozen zero-copy handles to `64 KB` CoW arena pages and oversized blobs.
pub type ArenaSnapshotHandles = (Vec<Arc<[u8; ARENA_PAGE_BYTES]>>, Vec<Arc<[u8]>>);

/// Shared `64 KB` Copy-on-Write paged byte arena for variable-length keys and blob columns.
///
/// Short slices (`<= 15` bytes) are stored inline inside [`KeyEntry`]; medium slices (`16..=65536`
/// bytes) are bump-allocated into CoW `64 KB` pages; oversized slices (`> 65536` bytes) are
/// stored in dedicated immutable `Arc<[u8]>` handles.
#[derive(Clone, Debug, Default)]
pub struct ByteArena {
    arena_pages: Vec<Arc<[u8; ARENA_PAGE_BYTES]>>,
    oversized_blobs: Vec<Arc<[u8]>>,
    tail_offset: usize,
    total_bytes: usize,
    dead_bytes: usize,
}

impl ByteArena {
    pub const fn new() -> Self {
        Self {
            arena_pages: Vec::new(),
            oversized_blobs: Vec::new(),
            tail_offset: 0,
            total_bytes: 0,
            dead_bytes: 0,
        }
    }

    /// Reconstructs a `ByteArena` from frozen pages; sets `tail_offset = ARENA_PAGE_BYTES` when
    /// pages exist so subsequent writes open a fresh page instead of overwriting restored bytes.
    pub(crate) fn from_frozen(
        arena_pages: Vec<Arc<[u8; ARENA_PAGE_BYTES]>>,
        oversized_blobs: Vec<Arc<[u8]>>,
    ) -> Self {
        let tail_offset = if arena_pages.is_empty() {
            0
        } else {
            ARENA_PAGE_BYTES
        };
        let oversized_bytes: usize = oversized_blobs.iter().map(|b| b.len()).sum();
        let total_bytes = arena_pages
            .len()
            .saturating_mul(ARENA_PAGE_BYTES)
            .saturating_add(oversized_bytes);
        Self {
            arena_pages,
            oversized_blobs,
            tail_offset,
            total_bytes,
            dead_bytes: 0,
        }
    }

    #[inline]
    pub fn arena_pages(&self) -> &[Arc<[u8; ARENA_PAGE_BYTES]>] {
        &self.arena_pages
    }

    #[inline]
    pub fn oversized_blobs(&self) -> &[Arc<[u8]>] {
        &self.oversized_blobs
    }

    /// Encodes `raw` into a `16B` [`KeyEntry`], storing inline if `<= 15` bytes or allocating
    /// in the CoW arena otherwise.
    #[inline]
    pub fn alloc_entry(&mut self, raw: &[u8]) -> KeyEntry {
        if raw.len() <= MAX_INLINE_KEY_LEN {
            KeyEntry::inline(raw)
        } else {
            self.alloc_arena_entry(raw)
        }
    }

    /// Allocates a slice of length `> MAX_INLINE_KEY_LEN` in the `64 KB` CoW arena or
    /// `oversized_blobs`.
    pub fn alloc_arena_entry(&mut self, raw: &[u8]) -> KeyEntry {
        let len = raw.len();
        debug_assert!(len > MAX_INLINE_KEY_LEN);
        let prefix = [raw[0], raw[1], raw[2]];
        self.total_bytes += len;

        if len > ARENA_PAGE_BYTES {
            let blob_idx = self.oversized_blobs.len() as u32;
            self.oversized_blobs.push(Arc::<[u8]>::from(raw));
            return KeyEntry::arena_ref(prefix, blob_idx | OVERSIZED_CHUNK_FLAG, 0, len as u32);
        }

        let need_new_page =
            self.arena_pages.is_empty() || self.tail_offset + len > ARENA_PAGE_BYTES;
        if need_new_page {
            self.arena_pages
                .push(alloc_zeroed_arc_page::<u8, ARENA_PAGE_BYTES>());
            self.tail_offset = 0;
        }
        let chunk_idx = (self.arena_pages.len() - 1) as u32;
        let offset = self.tail_offset;
        let page = Arc::make_mut(self.arena_pages.last_mut().expect("non-empty arena"));
        page[offset..offset + len].copy_from_slice(raw);
        self.tail_offset += len;
        KeyEntry::arena_ref(prefix, chunk_idx, offset as u32, len as u32)
    }

    #[inline]
    pub fn decode<'a>(&'a self, entry: &'a KeyEntry) -> Option<EntityKeyRef<'a>> {
        decode_key_entry(entry, &self.arena_pages, &self.oversized_blobs)
    }

    #[inline]
    pub fn record_dead(&mut self, entry: &KeyEntry) {
        if entry.is_arena() {
            self.dead_bytes += entry.arena_len();
        }
    }

    #[inline]
    pub fn should_compact(&self) -> bool {
        self.dead_bytes > COMPACT_DEAD_BYTES_MIN
            && self.dead_bytes.saturating_mul(2) > self.total_bytes
    }

    /// Swaps out current arena buffers and resets counters for cold compaction.
    pub fn take_for_compaction(&mut self) -> ArenaSnapshotHandles {
        let old_pages = std::mem::take(&mut self.arena_pages);
        let old_blobs = std::mem::take(&mut self.oversized_blobs);
        self.tail_offset = 0;
        self.total_bytes = 0;
        self.dead_bytes = 0;
        (old_pages, old_blobs)
    }

    #[inline]
    pub fn snapshot_handles(&self) -> ArenaSnapshotHandles {
        (self.arena_pages.clone(), self.oversized_blobs.clone())
    }
}

/// Immutable zero-copy CoW snapshot of a [`VNodeBlobColumn`].
#[derive(Clone, Debug, Default)]
pub struct FrozenBlobColumn {
    pub entry_pages: Vec<Arc<[KeyEntry; VNODE_PAGE_LEN]>>,
    pub arena_pages: Vec<Arc<[u8; ARENA_PAGE_BYTES]>>,
    pub oversized_blobs: Vec<Arc<[u8]>>,
}

impl FrozenBlobColumn {
    #[inline]
    pub fn get_bytes(&self, page_idx: usize, slot_idx: usize) -> Option<&[u8]> {
        let entry = &self.entry_pages.get(page_idx)?[slot_idx];
        match decode_key_entry(entry, &self.arena_pages, &self.oversized_blobs) {
            Some(EntityKeyRef::Bytes(b)) => Some(b),
            _ => None,
        }
    }
}

/// Pure-SoA CoW variable-length binary/string state column backed by `VNodePagedColumn<KeyEntry>`
/// and [`ByteArena`].
#[derive(Clone, Debug, Default)]
pub struct VNodeBlobColumn {
    entries: VNodePagedColumn<KeyEntry>,
    arena: ByteArena,
}

impl VNodeBlobColumn {
    pub const fn new() -> Self {
        Self {
            entries: VNodePagedColumn::new(),
            arena: ByteArena::new(),
        }
    }

    /// Reconstructs a `VNodeBlobColumn` losslessly from a [`FrozenBlobColumn`].
    pub fn from_frozen(frozen: &FrozenBlobColumn) -> Self {
        Self {
            entries: VNodePagedColumn::from_pages(frozen.entry_pages.clone()),
            arena: ByteArena::from_frozen(
                frozen.arena_pages.clone(),
                frozen.oversized_blobs.clone(),
            ),
        }
    }

    #[inline]
    pub fn num_pages(&self) -> usize {
        self.entries.num_pages()
    }

    #[inline]
    pub fn ensure_capacity(&mut self, max_eid: u32) {
        self.entries.ensure_capacity(max_eid);
    }

    #[inline]
    pub fn get_bytes(&self, eid: u32) -> Option<&[u8]> {
        let entry = self.entries.get_ref(eid)?;
        match self.arena.decode(entry) {
            Some(EntityKeyRef::Bytes(b)) => Some(b),
            _ => None,
        }
    }

    /// Writes `raw` bytes for `eid`, recording overwritten arena bytes as dead and triggering
    /// cold compaction when dead bytes exceed `1 MB` and `50%` of total allocated bytes.
    pub fn write_bytes(&mut self, eid: u32, raw: &[u8]) {
        if let Some(old) = self.entries.get_ref(eid) {
            self.arena.record_dead(old);
        }
        let entry = self.arena.alloc_entry(raw);
        self.entries.write(eid, entry);
        if self.arena.should_compact() {
            self.compact_arena();
        }
    }

    /// Clears `eid`'s blob slot back to empty (`None`) and accounts for reclaimed arena bytes.
    pub fn reset_slot(&mut self, eid: u32) {
        if let Some(old) = self.entries.get_ref(eid) {
            self.arena.record_dead(old);
        }
        self.entries.reset_slot(eid);
        if self.arena.should_compact() {
            self.compact_arena();
        }
    }

    #[inline]
    pub fn snapshot_handles(&self) -> FrozenBlobColumn {
        let (arena_pages, oversized_blobs) = self.arena.snapshot_handles();
        FrozenBlobColumn {
            entry_pages: self.entries.snapshot_handles(),
            arena_pages,
            oversized_blobs,
        }
    }

    #[cold]
    fn compact_arena(&mut self) {
        let total_slots = self.entries.capacity_slots() as u32;
        compact_key_arena(
            &mut self.arena,
            &mut self.entries,
            total_slots,
            |_| true,
            |_, _, _| {},
        );
    }
}

/// Shared cold compaction skeleton relocating all live arena-backed `KeyEntry` slots.
pub(crate) fn compact_key_arena(
    arena: &mut ByteArena,
    entries: &mut VNodePagedColumn<KeyEntry>,
    slot_count: u32,
    mut is_live: impl FnMut(u32) -> bool,
    mut on_relocated: impl FnMut(&[u8], u32, KeyEntry),
) {
    let (old_pages, old_blobs) = arena.take_for_compaction();
    for eid in 0..slot_count {
        if !is_live(eid) {
            continue;
        }
        let Some(&entry) = entries.get_ref(eid) else {
            continue;
        };
        if !entry.is_arena() {
            continue;
        }
        if let Some(EntityKeyRef::Bytes(old_bytes)) =
            decode_key_entry(&entry, &old_pages, &old_blobs)
        {
            let new_entry = arena.alloc_arena_entry(old_bytes);
            entries.write(eid, new_entry);
            on_relocated(old_bytes, eid, new_entry);
        }
    }
}
