use std::sync::Arc;

use crate::prefetch::prefetch_paged_slot;

pub const VNODE_PAGE_LEN: usize = 4096;

/// Allocates a single zeroed/defaulted fixed-size CoW page wrapped in `Arc<[T; N]>`.
#[inline]
pub(crate) fn alloc_zeroed_arc_page<T: Copy + Default, const N: usize>() -> Arc<[T; N]> {
    let arc_slice: Arc<[T]> = vec![T::default(); N].into();
    arc_slice
        .try_into()
        .unwrap_or_else(|_| unreachable!("exact page length allocated"))
}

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
            self.pages.push(alloc_zeroed_arc_page::<T, VNODE_PAGE_LEN>());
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

    /// Reads and mutates `entity_id`'s slot in place via a single page lookup and CoW check.
    #[inline(always)]
    pub fn update_slot<R>(&mut self, entity_id: u32, f: impl FnOnce(&mut T) -> R) -> R {
        let page_idx = (entity_id >> 12) as usize;
        if page_idx >= self.pages.len() {
            self.grow_for_entity(entity_id);
        }
        let slot_idx = (entity_id & 4095) as usize;
        f(&mut Arc::make_mut(&mut self.pages[page_idx])[slot_idx])
    }

    /// Batch mutable page borrow hoisting `Arc` uniqueness checks outside row loops.
    ///
    /// When EVERY allocated page has `Arc::strong_count == 1 && Arc::weak_count == 0` (true for
    /// 97-100% of VNodes during staggered 32-group snapshots), borrows `&mut [&mut [T; 4096]]`
    /// directly so inner row loops pay zero atomic refcount loads. If ANY page is shared with an
    /// active snapshot, cleanly invokes `cow_fallback(self)` so untouched pages stay zero-copy
    /// (`< 3%` CoW overhead) while preserving strict Read-Your-Writes coherence.
    #[inline]
    pub fn with_unique_pages<R>(
        &mut self,
        fast: impl FnOnce(&mut [&mut [T; VNODE_PAGE_LEN]]) -> R,
        cow_fallback: impl FnOnce(&mut Self) -> R,
    ) -> R {
        match self.pages.len() {
            0 => fast(&mut []),
            1 => {
                if let Some(p0) = Arc::get_mut(&mut self.pages[0]) {
                    fast(&mut [p0])
                } else {
                    cow_fallback(self)
                }
            }
            n => {
                if self
                    .pages
                    .iter()
                    .all(|p| Arc::strong_count(p) == 1 && Arc::weak_count(p) == 0)
                {
                    let mut raw_pages: Vec<&mut [T; VNODE_PAGE_LEN]> = Vec::with_capacity(n);
                    for p in &mut self.pages {
                        raw_pages.push(Arc::get_mut(p).expect("unique page verified under &mut self"));
                    }
                    fast(&mut raw_pages)
                } else {
                    cow_fallback(self)
                }
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn with_unique_pages_uses_fast_path_when_unique_and_falls_back_preserving_cow_when_frozen() {
        let mut col = VNodePagedColumn::<f64>::new();
        col.ensure_capacity((VNODE_PAGE_LEN * 3 - 1) as u32);
        col.write(5, 10.0);
        col.write((VNODE_PAGE_LEN + 7) as u32, 20.0);
        col.write((VNODE_PAGE_LEN * 2 + 9) as u32, 30.0);

        // 1. Uniquely owned -> fast path executes directly over `&mut [&mut [f64; 4096]]`:
        let took_fast = col.with_unique_pages(
            |pages| {
                pages[0][5] += 2.5;
                true
            },
            |_| false,
        );
        assert!(took_fast, "uniquely owned column must take fast path");
        assert_eq!(col.get(5), 12.5);

        // 2. Freeze snapshot handles -> strong_count == 2 -> MUST fall back and only CoW touched page 0!
        let frozen = col.snapshot_handles();
        let took_fast_frozen = col.with_unique_pages(
            |_| true,
            |cow| {
                cow.update_slot(5, |v| *v += 7.5);
                false
            },
        );
        assert!(!took_fast_frozen, "frozen column must fall back to per-write CoW");
        assert_eq!(col.get(5), 20.0, "Read-Your-Writes must observe foreground update");
        assert_eq!(frozen[0][5], 12.5, "frozen page 0 must retain pre-mutation value");

        let live_after = col.snapshot_handles();
        assert!(!Arc::ptr_eq(&live_after[0], &frozen[0]), "touched page 0 must CoW");
        assert!(Arc::ptr_eq(&live_after[1], &frozen[1]), "untouched page 1 must stay shared");
        assert!(Arc::ptr_eq(&live_after[2], &frozen[2]), "untouched page 2 must stay shared");
        drop(live_after);

        // 3. Drop frozen snapshot -> all pages return to strong_count == 1 -> fast path resumes!
        drop(frozen);
        let resumed_fast = col.with_unique_pages(
            |pages| {
                pages[2][9] += 1.0;
                true
            },
            |_| false,
        );
        assert!(resumed_fast, "fast path must resume once frozen snapshot drops");
        assert_eq!(col.get((VNODE_PAGE_LEN * 2 + 9) as u32), 31.0);
    }
}
