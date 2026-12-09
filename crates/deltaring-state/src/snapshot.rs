use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use deltaring_core::CoreError;

use crate::blob_column::VNodeBlobColumn;
use crate::entity_index::VNodeEntityIndex;
use crate::mode_b::{MemStateStore, StateStore};
use crate::paged_column::VNodePagedColumn;
pub use crate::snapshot_parquet::{FrozenGroupSnapshot, FrozenVNodeSnapshot};

pub const TOTAL_VNODES: usize = 65_536;
pub const SNAPSHOT_GROUPS: usize = 32;
const _: () = assert!(SNAPSHOT_GROUPS == 32);

/// Maps any `vnode_id` (`0..65536`) deterministically into one of the `32` staggered snapshot groups.
#[inline]
pub const fn snapshot_group_of(vnode_id: u16) -> usize {
    (vnode_id as usize) & (SNAPSHOT_GROUPS - 1)
}

static NEXT_VNODE_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
pub(crate) fn next_vnode_instance_id() -> u64 {
    NEXT_VNODE_INSTANCE_ID.fetch_add(1, Ordering::Relaxed)
}

/// Per-`VNode` SoA columnar hot state container (`Mode A`) with optional `Mode B` persistent store.
///
/// Adding a new metric column online requires zero migration of historical columns:
/// simply mount a new named `VNodePagedColumn` or `VNodeBlobColumn` via `ensure_*_col`.
pub struct VNodeState {
    pub vnode_id: u16,
    pub slot_id: u16,
    pub index: VNodeEntityIndex,
    pub(crate) f64_cols: BTreeMap<String, VNodePagedColumn<f64>>,
    pub(crate) i64_cols: BTreeMap<String, VNodePagedColumn<i64>>,
    pub(crate) blob_cols: BTreeMap<String, VNodeBlobColumn>,
    pub(crate) scalars_i64: BTreeMap<String, i64>,
    pub(crate) meta_blobs: BTreeMap<String, Arc<[u8]>>,
    pub(crate) extra_slots: Vec<VNodeState>,
    pub(crate) mode_b: Option<Arc<dyn StateStore>>,
    pub(crate) mutation_gen: u64,
    pub(crate) instance_id: u64,
}

impl Default for VNodeState {
    fn default() -> Self { Self::new_with_slot(0, 0, None) }
}

impl Clone for VNodeState {
    fn clone(&self) -> Self {
        Self {
            vnode_id: self.vnode_id, slot_id: self.slot_id, index: self.index.clone(),
            f64_cols: self.f64_cols.clone(), i64_cols: self.i64_cols.clone(), blob_cols: self.blob_cols.clone(),
            scalars_i64: self.scalars_i64.clone(), meta_blobs: self.meta_blobs.clone(),
            extra_slots: self.extra_slots.clone(), mode_b: self.mode_b.clone(),
            mutation_gen: self.mutation_gen, instance_id: next_vnode_instance_id(),
        }
    }
}

impl fmt::Debug for VNodeState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VNodeState")
            .field("vnode_id", &self.vnode_id)
            .field("slot_id", &self.slot_id)
            .field("active_entities", &self.index.active_entities())
            .field("extra_slots", &self.extra_slots.len())
            .field("has_mode_b", &self.mode_b.is_some())
            .finish()
    }
}

impl VNodeState {
    pub fn new(vnode_id: u16) -> Self {
        Self::new_with_slot(vnode_id, 0, None)
    }

    fn new_with_slot(vnode_id: u16, slot_id: u16, mode_b: Option<Arc<dyn StateStore>>) -> Self {
        Self {
            vnode_id,
            slot_id,
            index: VNodeEntityIndex::new(),
            f64_cols: BTreeMap::new(),
            i64_cols: BTreeMap::new(),
            blob_cols: BTreeMap::new(),
            scalars_i64: BTreeMap::new(),
            meta_blobs: BTreeMap::new(),
            extra_slots: Vec::new(),
            mode_b,
            mutation_gen: 0,
            instance_id: next_vnode_instance_id(),
        }
    }

    #[inline] pub fn instance_id(&self) -> u64 { self.instance_id }
    #[inline] pub fn state_tag(&self) -> (u64, u64) { (self.instance_id, self.total_mutation_gen()) }
    #[inline] fn bump_mutation_gen(&mut self) { self.mutation_gen = self.mutation_gen.wrapping_add(1); }
    #[inline] pub fn total_mutation_gen(&self) -> u64 {
        self.extra_slots.iter().fold(self.mutation_gen.wrapping_add(self.index.mutation_gen()), |acc, c| acc.wrapping_add(c.total_mutation_gen()))
    }

    /// Attaches a `Mode B` persistent `StateStore` to this `VNodeState` and all child slots.
    pub fn with_mode_b(mut self, store: Arc<dyn StateStore>) -> Self {
        self.set_mode_b(store);
        self
    }

    /// Installs or replaces the `Mode B` `StateStore` on this `VNodeState` and all child slots.
    pub fn set_mode_b(&mut self, store: Arc<dyn StateStore>) {
        self.mode_b = Some(Arc::clone(&store));
        for child in &mut self.extra_slots {
            child.set_mode_b(Arc::clone(&store));
        }
    }

    /// Returns the attached `Mode B` `StateStore`, if configured.
    #[inline]
    pub fn mode_b(&self) -> Option<&Arc<dyn StateStore>> {
        self.mode_b.as_ref()
    }

    /// Returns the attached `Mode B` `StateStore`, lazily initializing an in-memory
    /// [`MemStateStore`] if none was attached yet.
    pub fn ensure_mode_b(&mut self) -> Arc<dyn StateStore> {
        if let Some(ref store) = self.mode_b {
            return Arc::clone(store);
        }
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        self.mode_b = Some(Arc::clone(&store));
        store
    }

    /// Returns a mutable reference to operator state slot `slot` (`0` is `self`; `>= 1` grows
    /// `extra_slots` on demand with isolated `VNodeState` instances for multi-operator pipelines).
    pub fn slot_mut(&mut self, slot: usize) -> &mut VNodeState {
        if slot == 0 {
            return self;
        }
        let extra_idx = slot - 1;
        let vid = self.vnode_id;
        let mode_b = self.mode_b.clone();
        while self.extra_slots.len() <= extra_idx {
            let child_slot_id = (self.extra_slots.len() + 1) as u16;
            self.extra_slots
                .push(VNodeState::new_with_slot(vid, child_slot_id, mode_b.clone()));
        }
        let child = &mut self.extra_slots[extra_idx];
        if child.mode_b.is_none() {
            if let Some(store) = mode_b {
                child.set_mode_b(store);
            }
        }
        child
    }

    /// Returns an immutable reference to operator state slot `slot` if initialized.
    pub fn slot(&self, slot: usize) -> Option<&VNodeState> {
        if slot == 0 {
            Some(self)
        } else {
            self.extra_slots.get(slot - 1)
        }
    }

    #[inline] pub fn slot_count(&self) -> usize { 1 + self.extra_slots.len() }

    pub fn sync_column_capacities(&mut self) {
        let hwm = self.index.high_water_mark();
        if hwm == 0 { return; }
        let max_eid = hwm - 1;
        for col in self.f64_cols.values_mut() { col.ensure_capacity(max_eid); }
        for col in self.i64_cols.values_mut() { col.ensure_capacity(max_eid); }
        for col in self.blob_cols.values_mut() { col.ensure_capacity(max_eid); }
    }

    pub fn ensure_f64_col(&mut self, name: &str) -> &mut VNodePagedColumn<f64> {
        self.bump_mutation_gen();
        let hwm = self.index.high_water_mark();
        let col = self.f64_cols.entry(name.to_string()).or_default();
        if hwm > 0 { col.ensure_capacity(hwm - 1); }
        col
    }

    pub fn ensure_i64_col(&mut self, name: &str) -> &mut VNodePagedColumn<i64> {
        self.bump_mutation_gen();
        let hwm = self.index.high_water_mark();
        let col = self.i64_cols.entry(name.to_string()).or_default();
        if hwm > 0 { col.ensure_capacity(hwm - 1); }
        col
    }

    pub fn ensure_blob_col(&mut self, name: &str) -> &mut VNodeBlobColumn {
        self.bump_mutation_gen();
        let hwm = self.index.high_water_mark();
        let col = self.blob_cols.entry(name.to_string()).or_default();
        if hwm > 0 { col.ensure_capacity(hwm - 1); }
        col
    }

    pub fn get_f64_col(&self, name: &str) -> Option<&VNodePagedColumn<f64>> { self.f64_cols.get(name) }
    pub fn get_i64_col(&self, name: &str) -> Option<&VNodePagedColumn<i64>> { self.i64_cols.get(name) }
    pub fn get_blob_col(&self, name: &str) -> Option<&VNodeBlobColumn> { self.blob_cols.get(name) }
    #[inline]
    pub fn get_scalar_i64(&self, name: &str) -> Option<i64> { self.scalars_i64.get(name).copied() }
    #[inline]
    pub fn set_scalar_i64(&mut self, name: &str, val: i64) { self.bump_mutation_gen(); self.scalars_i64.insert(name.to_string(), val); }
    #[inline]
    pub fn get_meta_blob(&self, name: &str) -> Option<&[u8]> { self.meta_blobs.get(name).map(|b| b.as_ref()) }
    #[inline]
    pub fn get_meta_blob_arc(&self, name: &str) -> Option<&Arc<[u8]>> { self.meta_blobs.get(name) }
    #[inline]
    pub fn set_meta_blob(&mut self, name: &str, val: Arc<[u8]>) { self.bump_mutation_gen(); self.meta_blobs.insert(name.to_string(), val); }

    pub fn retire_entity(&mut self, eid: u32) -> bool {
        if !self.index.retire_entity(eid) { return false; }
        self.bump_mutation_gen();
        for col in self.f64_cols.values_mut() { col.reset_slot(eid); }
        for col in self.i64_cols.values_mut() { col.reset_slot(eid); }
        for col in self.blob_cols.values_mut() { col.reset_slot(eid); }
        true
    }

    /// Takes an instant `O(num_pages)` Copy-on-Write frozen snapshot of this `VNode`
    /// with zero per-entity scanning and zero key byte copying on the foreground compute thread.
    pub fn freeze_vnode(&self) -> FrozenVNodeSnapshot {
        let (arena_pages, oversized_blobs) = self.index.arena_snapshot_handles();
        FrozenVNodeSnapshot {
            vnode_id: self.vnode_id,
            high_water_mark: self.index.high_water_mark(),
            active_entities: self.index.active_entities(),
            occupied_pages: self.index.occupied_snapshot_handles(),
            key_pages: self.index.key_snapshot_handles(),
            arena_pages,
            oversized_blobs,
            f64_pages: self.f64_cols.iter().map(|(k, c)| (k.clone(), c.snapshot_handles())).collect(),
            i64_pages: self.i64_cols.iter().map(|(k, c)| (k.clone(), c.snapshot_handles())).collect(),
            blob_pages: self.blob_cols.iter().map(|(k, c)| (k.clone(), c.snapshot_handles())).collect(),
            scalars_i64: self.scalars_i64.clone(),
            meta_blobs: self.meta_blobs.clone(),
            extra_slots: self.extra_slots.iter().map(VNodeState::freeze_vnode).collect(),
        }
    }

    #[inline]
    pub fn take_f64_col(&mut self, name: &str) -> VNodePagedColumn<f64> {
        self.bump_mutation_gen();
        let mut col = self.f64_cols.remove(name).unwrap_or_default();
        if self.index.high_water_mark() > 0 { col.ensure_capacity(self.index.high_water_mark() - 1); }
        col
    }
    #[inline]
    pub fn put_f64_col(&mut self, name: &str, col: VNodePagedColumn<f64>) { self.bump_mutation_gen(); self.f64_cols.insert(name.to_string(), col); }
    #[inline]
    pub fn take_i64_col(&mut self, name: &str) -> VNodePagedColumn<i64> {
        self.bump_mutation_gen();
        let mut col = self.i64_cols.remove(name).unwrap_or_default();
        if self.index.high_water_mark() > 0 { col.ensure_capacity(self.index.high_water_mark() - 1); }
        col
    }
    #[inline]
    pub fn put_i64_col(&mut self, name: &str, col: VNodePagedColumn<i64>) { self.bump_mutation_gen(); self.i64_cols.insert(name.to_string(), col); }
    #[inline]
    pub fn take_blob_col(&mut self, name: &str) -> VNodeBlobColumn {
        self.bump_mutation_gen();
        let mut col = self.blob_cols.remove(name).unwrap_or_default();
        if self.index.high_water_mark() > 0 { col.ensure_capacity(self.index.high_water_mark() - 1); }
        col
    }
    #[inline]
    pub fn put_blob_col(&mut self, name: &str, col: VNodeBlobColumn) { self.bump_mutation_gen(); self.blob_cols.insert(name.to_string(), col); }
}

/// Coordinator managing `VNodeState` shards and rolling `32`-group staggered snapshots.
#[derive(Default)]
pub struct StaggeredStateShardMap {
    pub(crate) shards: BTreeMap<u16, VNodeState>,
    next_group: usize,
    pub(crate) dirty_groups: u32,
    pub(crate) mode_b: Option<Arc<dyn StateStore>>,
}

impl StaggeredStateShardMap {
    pub fn new() -> Self { Self::default() }

    pub fn with_mode_b(store: Arc<dyn StateStore>) -> Self {
        Self { shards: BTreeMap::new(), next_group: 0, dirty_groups: 0, mode_b: Some(store) }
    }

    pub fn set_mode_b(&mut self, store: Arc<dyn StateStore>) {
        self.mode_b = Some(Arc::clone(&store));
        for shard in self.shards.values_mut() { shard.set_mode_b(Arc::clone(&store)); }
    }

    #[inline] pub fn mode_b(&self) -> Option<&Arc<dyn StateStore>> { self.mode_b.as_ref() }
    #[inline] pub fn dirty_groups(&self) -> u32 { self.dirty_groups }
    #[inline] pub fn set_dirty_groups(&mut self, mask: u32) { self.dirty_groups = mask; }
    #[inline] pub fn mark_group_dirty(&mut self, vnode_id: u16) { self.dirty_groups |= 1u32 << snapshot_group_of(vnode_id); }
    #[inline] pub fn has_unsealed_dirty_groups(&self) -> bool { self.dirty_groups != 0 }

    pub fn shard_mut(&mut self, vnode_id: u16) -> &mut VNodeState {
        let mode_b = self.mode_b.clone();
        self.shards.entry(vnode_id).or_insert_with(|| VNodeState::new_with_slot(vnode_id, 0, mode_b))
    }

    pub fn shard(&self, vnode_id: u16) -> Option<&VNodeState> { self.shards.get(&vnode_id) }
    pub fn num_active_shards(&self) -> usize { self.shards.len() }
    pub fn active_vnode_ids(&self) -> Vec<u16> { self.shards.keys().copied().collect() }

    /// Freezes ONLY the next `1/32` snapshot group and advances the rolling cursor (`0..32`).
    pub fn freeze_next_staggered_group(&mut self, epoch_id: u64) -> FrozenGroupSnapshot {
        let group_idx = self.next_group;
        self.next_group = (self.next_group + 1) & (SNAPSHOT_GROUPS - 1);
        self.freeze_group(group_idx, epoch_id)
    }

    /// Freezes the next rolling staggered group plus any migration-dirty groups for `epoch_id`.
    pub fn freeze_epoch_groups(&mut self, epoch_id: u64, out: &mut Vec<FrozenGroupSnapshot>) {
        let rotated = self.freeze_next_staggered_group(epoch_id);
        let rot_idx = rotated.group_idx;
        out.push(rotated);
        let mut pending = self.dirty_groups & !(1u32 << rot_idx);
        self.dirty_groups = 0;
        while pending != 0 {
            let g = pending.trailing_zeros() as usize;
            pending &= pending - 1;
            out.push(self.freeze_group(g, epoch_id));
        }
    }

    pub fn clear(&mut self) {
        self.shards.clear();
        self.next_group = 0;
        self.dirty_groups = 0;
    }

    pub fn restore_group(&mut self, group: &FrozenGroupSnapshot) -> Result<(), CoreError> {
        if group.group_idx >= SNAPSHOT_GROUPS {
            return Err(CoreError::StateStore(format!("invalid snapshot group_idx {}", group.group_idx)));
        }
        self.shards.retain(|&vid, _| snapshot_group_of(vid) != group.group_idx);
        for vsnap in &group.vnodes {
            if snapshot_group_of(vsnap.vnode_id) != group.group_idx {
                return Err(CoreError::StateStore(format!("vnode {} not in group {}", vsnap.vnode_id, group.group_idx)));
            }
            let mut state = VNodeState::from_frozen(vsnap)?;
            if let Some(ref store) = self.mode_b { state.set_mode_b(Arc::clone(store)); }
            self.shards.insert(vsnap.vnode_id, state);
        }
        self.dirty_groups &= !(1u32 << group.group_idx);
        Ok(())
    }

    #[inline] pub fn set_next_group(&mut self, next: usize) { self.next_group = next & (SNAPSHOT_GROUPS - 1); }
    #[inline] pub fn next_group(&self) -> usize { self.next_group }

    pub fn freeze_group(&self, group_idx: usize, epoch_id: u64) -> FrozenGroupSnapshot {
        let vnodes = self.shards.iter()
            .filter(|(&vid, _)| snapshot_group_of(vid) == group_idx)
            .map(|(_, state)| state.freeze_vnode())
            .collect();
        FrozenGroupSnapshot { group_idx, epoch_id, vnodes }
    }
}
