//! Safe-Rust flat power-of-2 open-addressed key table backing [`crate::VNodeEntityIndex`].
//!
//! Stores 16B `KeyEntry` (`u128`), `hash: u64`, and `eid: u32` inline in 32-byte aligned slots
//! (2 slots per 64-byte cache line, zero cache-line splits) with backward-shift deletion so
//! steady-state probes hit L1 in a single memory touch with zero tombstones.

use crate::blob_column::ByteArena;
use crate::key_entry::{EntityKeyRef, KeyEntry, TAG_ARENA};
use crate::prefetch::prefetch_slice_slot;

pub(crate) const MIN_TABLE_CAP: usize = 16;

#[derive(Copy, Clone, Debug)]
struct IndexSlot {
    key_u128: u128,
    hash: u64,
    eid: u32,
}

impl IndexSlot {
    const EMPTY: Self = Self { key_u128: 0, hash: 0, eid: 0 };

    #[inline(always)]
    const fn is_empty(self) -> bool {
        self.key_u128 == 0
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FlatKeyTable {
    slots: Vec<IndexSlot>,
    len: usize,
}

impl FlatKeyTable {
    #[inline]
    pub(crate) fn with_capacity_for_active(active: usize) -> Self {
        if active == 0 {
            return Self::default();
        }
        let cap = ((active * 10) / 7 + 1).next_power_of_two().max(MIN_TABLE_CAP);
        Self { slots: vec![IndexSlot::EMPTY; cap], len: 0 }
    }

    #[inline(always)]
    pub(crate) fn is_empty_backing(&self) -> bool {
        self.slots.is_empty()
    }

    #[inline(always)]
    pub(crate) fn mask(&self) -> usize {
        self.slots.len().saturating_sub(1)
    }

    #[inline(always)]
    pub(crate) fn prefetch_bucket(&self, hash: u64, mask: usize) {
        prefetch_slice_slot(&self.slots, (hash as usize) & mask);
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn grow(&mut self, min_cap: usize) {
        let new_cap = (self.slots.len().saturating_mul(2))
            .max(min_cap.next_power_of_two())
            .max(MIN_TABLE_CAP);
        let mut new_slots = vec![IndexSlot::EMPTY; new_cap];
        let mask = new_cap - 1;
        for slot in &self.slots {
            if slot.is_empty() {
                continue;
            }
            let mut pos = (slot.hash as usize) & mask;
            while !new_slots[pos].is_empty() {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = *slot;
        }
        self.slots = new_slots;
    }

    #[inline]
    pub(crate) fn insert_raw(&mut self, hash: u64, key_u128: u128, eid: u32) {
        if (self.len + 1) * 10 > self.slots.len() * 7 {
            self.grow(MIN_TABLE_CAP);
        }
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        while !self.slots[pos].is_empty() {
            pos = (pos + 1) & mask;
        }
        self.slots[pos] = IndexSlot { key_u128, hash, eid };
        self.len += 1;
    }

    #[inline(always)]
    pub(crate) fn find_direct_u128(&self, hash: u64, key_u128: u128) -> Option<u32> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let slot = self.slots[pos];
            if slot.key_u128 == key_u128 {
                return Some(slot.eid);
            }
            if slot.is_empty() {
                return None;
            }
            pos = (pos + 1) & mask;
        }
    }

    #[inline]
    pub(crate) fn find_arena(&self, hash: u64, raw_key: &[u8], arena: &ByteArena) -> Option<u32> {
        let cap = self.slots.len();
        if cap == 0 {
            return None;
        }
        let mask = cap - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let slot = self.slots[pos];
            if slot.is_empty() {
                return None;
            }
            if slot.hash == hash {
                let entry = KeyEntry::from_u128(slot.key_u128);
                if entry.bytes[0] == TAG_ARENA
                    && entry.arena_len() == raw_key.len()
                    && entry.bytes[1..4] == raw_key[..3]
                    && matches!(arena.decode(&entry), Some(EntityKeyRef::Bytes(b)) if b == raw_key)
                {
                    return Some(slot.eid);
                }
            }
            pos = (pos + 1) & mask;
        }
    }

    #[inline]
    pub(crate) fn update_key_for_eid(&mut self, hash: u64, eid: u32, new_key_u128: u128) {
        let cap = self.slots.len();
        if cap == 0 {
            return;
        }
        let mask = cap - 1;
        let mut pos = (hash as usize) & mask;
        while !self.slots[pos].is_empty() {
            if self.slots[pos].eid == eid {
                self.slots[pos].key_u128 = new_key_u128;
                return;
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Removes `eid` using Knuth Algorithm R backward-shift deletion (zero tombstones).
    pub(crate) fn remove_by_eid(&mut self, hash: u64, eid: u32) {
        let cap = self.slots.len();
        if cap == 0 {
            return;
        }
        let mask = cap - 1;
        let mut pos = (hash as usize) & mask;
        loop {
            let slot = self.slots[pos];
            if slot.is_empty() {
                return;
            }
            if slot.eid == eid {
                break;
            }
            pos = (pos + 1) & mask;
        }
        let mut hole = pos;
        let mut cur = (pos + 1) & mask;
        loop {
            let s = self.slots[cur];
            if s.is_empty() {
                self.slots[hole] = IndexSlot::EMPTY;
                break;
            }
            let home = (s.hash as usize) & mask;
            if (hole.wrapping_sub(home) & mask) < (cur.wrapping_sub(home) & mask) {
                self.slots[hole] = s;
                hole = cur;
            }
            cur = (cur + 1) & mask;
        }
        self.len -= 1;
    }
}
