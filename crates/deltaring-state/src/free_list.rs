use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use deltaring_core::CoreError;

/// Number of `u64` occupancy words per `4096`-entity CoW page (`64 * 64 = 4096` bits).
pub const OCCUPIED_WORDS_PER_PAGE: usize = 64;

/// Dense recycled `EntityId` allocator eliminating TTL tombstone holes in `VNodePagedColumn`,
/// backed by 4096-bit Copy-on-Write occupancy pages for `O(num_pages)` snapshots.
///
/// Uses a min-heap (`BinaryHeap<Reverse<u32>>`) so both live execution and snapshot-restored
/// execution deterministically recycle the lowest unoccupied `eid < high_water_mark`.
#[derive(Clone, Debug, Default)]
pub struct FreeListBitmap {
    occupied_pages: Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>>,
    free_slots: BinaryHeap<Reverse<u32>>,
    active_count: u32,
    high_water_mark: u32,
}

impl FreeListBitmap {
    pub const fn new() -> Self {
        Self {
            occupied_pages: Vec::new(),
            free_slots: BinaryHeap::new(),
            active_count: 0,
            high_water_mark: 0,
        }
    }

    /// Reconstructs a `FreeListBitmap` losslessly from frozen occupancy pages and `high_water_mark`.
    ///
    /// Rejects any snapshot containing set occupancy bits at `eid >= high_water_mark`.
    pub(crate) fn from_occupied_pages(
        mut occupied_pages: Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>>,
        high_water_mark: u32,
    ) -> Result<Self, CoreError> {
        let needed_pages = if high_water_mark == 0 {
            0
        } else {
            (((high_water_mark - 1) >> 12) as usize) + 1
        };

        for (p_idx, page) in occupied_pages.iter().enumerate().skip(needed_pages) {
            if page.iter().any(|&w| w != 0) {
                return Err(CoreError::StateStore(format!(
                    "occupied bit found in page {p_idx} beyond high_water_mark {high_water_mark}"
                )));
            }
        }
        occupied_pages.truncate(needed_pages);

        while occupied_pages.len() < needed_pages {
            let arc_slice: Arc<[u64]> = vec![0u64; OCCUPIED_WORDS_PER_PAGE].into();
            let page: Arc<[u64; OCCUPIED_WORDS_PER_PAGE]> = arc_slice
                .try_into()
                .unwrap_or_else(|_| unreachable!("exact OCCUPIED_WORDS_PER_PAGE allocated"));
            occupied_pages.push(page);
        }

        if high_water_mark > 0 {
            let rem = (high_water_mark & 4095) as usize;
            if rem != 0 {
                let last_page = &occupied_pages[needed_pages - 1];
                let first_tail_word = rem >> 6;
                let bit_offset = rem & 63;
                if bit_offset != 0 {
                    let tail_mask = !((1u64 << bit_offset) - 1);
                    if (last_page[first_tail_word] & tail_mask) != 0 {
                        return Err(CoreError::StateStore(format!(
                            "occupied bit >= high_water_mark {high_water_mark} in trailing word {first_tail_word}"
                        )));
                    }
                    if last_page[first_tail_word + 1..].iter().any(|&w| w != 0) {
                        return Err(CoreError::StateStore(format!(
                            "occupied bit >= high_water_mark {high_water_mark} in trailing words"
                        )));
                    }
                } else if last_page[first_tail_word..].iter().any(|&w| w != 0) {
                    return Err(CoreError::StateStore(format!(
                        "occupied bit >= high_water_mark {high_water_mark} in trailing words"
                    )));
                }
            }
        }

        let mut active_count = 0u32;
        let mut free_slots = BinaryHeap::new();
        for eid in 0..high_water_mark {
            let page_idx = (eid >> 12) as usize;
            let word_idx = ((eid >> 6) & 63) as usize;
            let bit_mask = 1u64 << (eid & 63);
            if (occupied_pages[page_idx][word_idx] & bit_mask) != 0 {
                active_count += 1;
            } else {
                free_slots.push(Reverse(eid));
            }
        }

        Ok(Self {
            occupied_pages,
            free_slots,
            active_count,
            high_water_mark,
        })
    }

    #[inline]
    pub fn active_count(&self) -> u32 {
        self.active_count
    }

    #[inline]
    pub fn high_water_mark(&self) -> u32 {
        self.high_water_mark
    }

    #[cold]
    #[inline(never)]
    fn grow_pages_to(&mut self, needed_pages: usize) {
        while self.occupied_pages.len() < needed_pages {
            let arc_slice: Arc<[u64]> = vec![0u64; OCCUPIED_WORDS_PER_PAGE].into();
            let page: Arc<[u64; OCCUPIED_WORDS_PER_PAGE]> = arc_slice
                .try_into()
                .unwrap_or_else(|_| unreachable!("exact OCCUPIED_WORDS_PER_PAGE allocated"));
            self.occupied_pages.push(page);
        }
    }

    /// Allocates a dense `EntityId`, reusing any previously retired TTL slot in `O(1)`.
    #[inline]
    pub fn allocate(&mut self) -> u32 {
        let eid = if let Some(Reverse(reused)) = self.free_slots.pop() {
            reused
        } else {
            let next = self.high_water_mark;
            self.high_water_mark = self
                .high_water_mark
                .checked_add(1)
                .expect("EntityId u32 capacity exceeded");
            next
        };
        let page_idx = (eid >> 12) as usize;
        let word_idx = ((eid >> 6) & 63) as usize;
        let bit_mask = 1u64 << (eid & 63);
        if page_idx >= self.occupied_pages.len() {
            self.grow_pages_to(page_idx + 1);
        }
        let word = &mut Arc::make_mut(&mut self.occupied_pages[page_idx])[word_idx];
        debug_assert_eq!(*word & bit_mask, 0);
        *word |= bit_mask;
        self.active_count += 1;
        eid
    }

    /// Retires an expired `EntityId` back into the free pool (`true` if it was active).
    #[inline]
    pub fn release(&mut self, eid: u32) -> bool {
        let page_idx = (eid >> 12) as usize;
        let word_idx = ((eid >> 6) & 63) as usize;
        let bit_mask = 1u64 << (eid & 63);
        let Some(page) = self.occupied_pages.get(page_idx) else {
            return false;
        };
        if (page[word_idx] & bit_mask) == 0 {
            return false;
        }
        Arc::make_mut(&mut self.occupied_pages[page_idx])[word_idx] &= !bit_mask;
        self.free_slots.push(Reverse(eid));
        self.active_count -= 1;
        true
    }

    #[inline]
    pub fn is_occupied(&self, eid: u32) -> bool {
        let page_idx = (eid >> 12) as usize;
        let word_idx = ((eid >> 6) & 63) as usize;
        let bit_mask = 1u64 << (eid & 63);
        self.occupied_pages
            .get(page_idx)
            .is_some_and(|p| (p[word_idx] & bit_mask) != 0)
    }

    /// Freezes a zero-copy CoW view of occupancy bitmaps in `O(num_pages)` `Arc` clones.
    #[inline]
    pub fn snapshot_handles(&self) -> Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>> {
        self.occupied_pages.clone()
    }
}
