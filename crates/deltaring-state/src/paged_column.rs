use std::sync::Arc;

use crate::prefetch::prefetch_paged_slot;

pub const VNODE_PAGE_LEN: usize = 4096;

/// Single-allocation heap Copy-on-Write columnar state page per `VNode` (`4096` slots/page).
///
/// Foreground `write()` mutates via `Arc::make_mut` page-level CoW directly rather than
/// diverting into an unread `delta_stash`, guaranteeing strict `Read-Your-Writes` determinism
/// even while background staggered snapshots hold frozen `Arc` handles.
#[derive(Clone, Debug)]
pub struct VNodePagedColumn<T: Copy + Default> {
    pages: Vec<Arc<[T; VNODE_PAGE_LEN]>>,
}

impl<T: Copy + Default> Default for VNodePagedColumn<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Copy + Default> VNodePagedColumn<T> {
    pub const fn new() -> Self {
        Self { pages: Vec::new() }
    }

    /// Reconstructs a `VNodePagedColumn` directly from frozen CoW pages.
    #[inline]
    pub fn from_pages(pages: Vec<Arc<[T; VNODE_PAGE_LEN]>>) -> Self {
        Self { pages }
    }

    #[inline]
    pub fn num_pages(&self) -> usize {
        self.pages.len()
    }

    #[inline]
    pub fn capacity_slots(&self) -> usize {
        self.pages.len() * VNODE_PAGE_LEN
    }

    pub fn ensure_capacity(&mut self, max_entity_id: u32) {
        let needed_pages = ((max_entity_id >> 12) as usize) + 1;
        while self.pages.len() < needed_pages {
            let arc_slice: Arc<[T]> = vec![T::default(); VNODE_PAGE_LEN].into();
            let page: Arc<[T; VNODE_PAGE_LEN]> = arc_slice
                .try_into()
                .unwrap_or_else(|_| unreachable!("exact VNODE_PAGE_LEN allocated"));
            self.pages.push(page);
        }
    }

    #[cold]
    #[inline(never)]
    fn grow_for_entity(&mut self, entity_id: u32) {
        self.ensure_capacity(entity_id);
    }

    /// Issues an L1 hardware prefetch hint for `entity_id`'s state slot (ROF Stage-1).
    #[inline(always)]
    pub fn prefetch(&self, entity_id: u32) {
        let page_idx = (entity_id >> 12) as usize;
        let slot_idx = (entity_id & 4095) as usize;
        prefetch_paged_slot(&self.pages, page_idx, slot_idx);
    }

    /// Zero-copy borrow of `entity_id`'s slot (returns `None` if `entity_id` is beyond allocated pages).
    #[inline(always)]
    pub fn get_ref(&self, entity_id: u32) -> Option<&T> {
        let page_idx = (entity_id >> 12) as usize;
        let slot_idx = (entity_id & 4095) as usize;
        self.pages.get(page_idx).map(|p| &p[slot_idx])
    }

    /// Out-of-bounds-safe slot read returning `T::default()` if `entity_id` has not been allocated.
    #[inline(always)]
    pub fn get(&self, entity_id: u32) -> T {
        let page_idx = (entity_id >> 12) as usize;
        let slot_idx = (entity_id & 4095) as usize;
        self.pages
            .get(page_idx)
            .map_or_else(T::default, |p| p[slot_idx])
    }

    /// CoW slot write that automatically grows page capacity on 4096-slot boundaries (never panics).
    #[inline(always)]
    pub fn write(&mut self, entity_id: u32, val: T) {
        let page_idx = (entity_id >> 12) as usize;
        if page_idx >= self.pages.len() {
            self.grow_for_entity(entity_id);
        }
        let slot_idx = (entity_id & 4095) as usize;
        Arc::make_mut(&mut self.pages[page_idx])[slot_idx] = val;
    }

    /// Resets a retired slot back to `T::default()` when its `EntityId` is recycled.
    #[inline]
    pub fn reset_slot(&mut self, entity_id: u32) {
        let page_idx = (entity_id >> 12) as usize;
        if page_idx < self.pages.len() {
            let slot_idx = (entity_id & 4095) as usize;
            Arc::make_mut(&mut self.pages[page_idx])[slot_idx] = T::default();
        }
    }

    /// Freezes a zero-copy CoW view of all `4096`-element pages in `O(num_pages)` `Arc` clones.
    #[inline]
    pub fn snapshot_handles(&self) -> Vec<Arc<[T; VNODE_PAGE_LEN]>> {
        self.pages.clone()
    }
}
