//! Coordinator managing `VNodeState` shards, rolling 32-group staggered snapshots,
//! and per-group mutation tracking across `Data` and `WatermarkHeartbeat` frames.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use deltaring_core::CoreError;

use crate::mode_b::StateStore;
use crate::snapshot::{snapshot_group_of, VNodeState, SNAPSHOT_GROUPS};
use crate::snapshot_parquet::FrozenGroupSnapshot;

/// Coordinator managing `VNodeState` shards and rolling `32`-group staggered snapshots.
#[derive(Default)]
pub struct StaggeredStateShardMap {
    pub(crate) shards: BTreeMap<u16, VNodeState>,
    next_group: usize,
    pub(crate) dirty_groups: u32,
    pub(crate) mutated_groups: u32,
    pub(crate) persisted_gen: [u64; SNAPSHOT_GROUPS],
    pub(crate) mode_b: Option<Arc<dyn StateStore>>,
}

impl StaggeredStateShardMap {
    pub fn new() -> Self { Self::default() }

    pub fn with_mode_b(store: Arc<dyn StateStore>) -> Self {
        Self { mode_b: Some(store), ..Self::default() }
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
    #[inline] pub fn mark_group_mutated(&mut self, vnode_id: u16) { self.mutated_groups |= 1u32 << snapshot_group_of(vnode_id); }

    /// Deterministic per-group mutation signature mixing active non-empty shards and `total_mutation_gen`.
    pub fn group_mutation_gen(&self, group_idx: usize) -> u64 {
        let mut acc = 0u64;
        for (&vid, shard) in &self.shards {
            if snapshot_group_of(vid) == group_idx {
                let gen = shard.total_mutation_gen();
                if gen != 0 || !shard.is_empty_state() {
                    let h = u64::from(vid).wrapping_mul(0x9E37_79B9_7F4A_7C15)
                        ^ shard.instance_id().wrapping_mul(0xBF58_476D_1CE4_E5B9)
                        ^ gen.wrapping_mul(0x94D0_49BB_1331_11EB);
                    acc = acc.wrapping_add(h | 1);
                }
            }
        }
        acc
    }

    /// Returns `true` if `group_idx` holds Mode-A mutations not yet confirmed as persisted.
    #[inline]
    pub fn is_group_unpersisted(&self, group_idx: usize) -> bool {
        let g = group_idx & (SNAPSHOT_GROUPS - 1);
        (self.mutated_groups & (1u32 << g)) != 0 || self.group_mutation_gen(g) != self.persisted_gen[g]
    }

    /// Returns `true` if `group_idx` currently contains any non-empty Mode-A VNode shard.
    pub fn group_has_nonempty_shards(&self, group_idx: usize) -> bool {
        self.shards.iter().any(|(&vid, s)| snapshot_group_of(vid) == group_idx && !s.is_empty_state())
    }

    /// Confirms that `group_idx` was durably persisted at `expected_gen`; clears its unpersisted flag
    /// only if no further mutation occurred since `expected_gen`.
    pub fn confirm_group_persisted(&mut self, group_idx: usize, expected_gen: u64) {
        let g = group_idx & (SNAPSHOT_GROUPS - 1);
        if self.group_mutation_gen(g) == expected_gen {
            self.persisted_gen[g] = expected_gen;
            self.mutated_groups &= !(1u32 << g);
        }
    }

    pub fn shard_mut(&mut self, vnode_id: u16) -> &mut VNodeState {
        let mode_b = &self.mode_b;
        self.shards
            .entry(vnode_id)
            .or_insert_with(|| VNodeState::new_with_slot(vnode_id, 0, mode_b.clone()))
    }

    /// Returns `(shard_mut, existed_before)` in a single `BTreeMap` lookup without cloning
    /// `mode_b` on existing shards.
    #[inline]
    pub fn shard_mut_with_existed(&mut self, vnode_id: u16) -> (&mut VNodeState, bool) {
        let mode_b = &self.mode_b;
        match self.shards.entry(vnode_id) {
            std::collections::btree_map::Entry::Occupied(e) => (e.into_mut(), true),
            std::collections::btree_map::Entry::Vacant(e) => (
                e.insert(VNodeState::new_with_slot(vnode_id, 0, mode_b.clone())),
                false,
            ),
        }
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
        self.mutated_groups = 0;
        self.persisted_gen = [0; SNAPSHOT_GROUPS];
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
        self.mutated_groups &= !(1u32 << group.group_idx);
        self.persisted_gen[group.group_idx] = self.group_mutation_gen(group.group_idx);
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

    /// Removes and returns the `Mode A` [`VNodeState`] shard without marking its group dirty (rollback-safe).
    pub fn remove_shard(&mut self, vnode_id: u16) -> Option<VNodeState> { self.shards.remove(&vnode_id) }
}
