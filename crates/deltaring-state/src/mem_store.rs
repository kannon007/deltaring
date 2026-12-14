//! Deterministic in-memory `StateStore` (`MemStateStore`) backed by `EpochOverlayStore<MemBackend>`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use deltaring_core::CoreError;

use crate::mode_b::{
    next_prefix_bound, KeyPage, KvBackend, KvPairs, ScanPage, StateStore, DEFAULT_MAX_UNDO_EPOCHS,
};
use crate::overlay_state::prefix_page_bounds;
use crate::overlay_store::EpochOverlayStore;
use crate::snapshot::SNAPSHOT_GROUPS;

#[derive(Default)]
struct MemData {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    meta: BTreeMap<Vec<u8>, Vec<u8>>,
    scratch: BTreeMap<Vec<u8>, Vec<u8>>,
}

#[derive(Default)]
struct MemBackend {
    inner: RwLock<MemData>,
}

impl MemBackend {
    fn read_lock(&self) -> Result<RwLockReadGuard<'_, MemData>, CoreError> {
        self.inner
            .read()
            .map_err(|_| CoreError::StateStore("MemBackend read lock poisoned".into()))
    }

    fn write_lock(&self) -> Result<RwLockWriteGuard<'_, MemData>, CoreError> {
        self.inner
            .write()
            .map_err(|_| CoreError::StateStore("MemBackend write lock poisoned".into()))
    }
}

fn scan_btree_prefix(map: &BTreeMap<Vec<u8>, Vec<u8>>, prefix: &[u8]) -> KvPairs {
    let bounds = (
        Bound::Included(prefix.to_vec()),
        next_prefix_bound(prefix).map_or(Bound::Unbounded, Bound::Excluded),
    );
    map.range(bounds).map(|(k, v)| (k.clone(), v.clone())).collect()
}

impl KvBackend for MemBackend {
    fn backend_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(self.read_lock()?.data.get(phys_key).cloned())
    }

    fn backend_scan_prefix(&self, phys_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        Ok(scan_btree_prefix(&self.read_lock()?.data, phys_prefix))
    }

    fn backend_scan_prefix_page(
        &self,
        phys_prefix: &[u8],
        start_after_phys: Option<&[u8]>,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<(KvPairs, bool), CoreError> {
        let Some(bounds) = prefix_page_bounds(phys_prefix, start_after_phys) else {
            return Ok((Vec::new(), false));
        };
        let guard = self.read_lock()?;
        let (cap_items, cap_bytes) = (max_items.max(1), max_bytes.max(1));
        let (mut out, mut bytes, mut has_more) = (Vec::new(), 0usize, false);
        for (k, v) in guard.data.range(bounds) {
            let entry_bytes = k.len().saturating_add(v.len());
            if out.len() >= cap_items
                || (!out.is_empty() && bytes.saturating_add(entry_bytes) > cap_bytes)
            {
                has_more = true;
                break;
            }
            bytes = bytes.saturating_add(entry_bytes);
            out.push((k.clone(), v.clone()));
        }
        Ok((out, has_more))
    }

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError> {
        let mut guard = self.write_lock()?;
        for &(k, v_opt) in meta_ops {
            match v_opt {
                Some(v) => {
                    guard.meta.insert(k.to_vec(), v.to_vec());
                }
                None => {
                    guard.meta.remove(k);
                }
            }
        }
        for &(k, v_opt) in data_ops {
            match v_opt {
                Some(v) => {
                    guard.data.insert(k.to_vec(), v.to_vec());
                }
                None => {
                    guard.data.remove(k);
                }
            }
        }
        Ok(())
    }

    fn backend_get_meta(&self, meta_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(self.read_lock()?.meta.get(meta_key).cloned())
    }

    fn backend_scan_meta_prefix(&self, meta_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        Ok(scan_btree_prefix(&self.read_lock()?.meta, meta_prefix))
    }

    fn backend_scan_meta_keys(&self, meta_prefix: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> {
        let Some(bounds) = prefix_page_bounds(meta_prefix, None) else {
            return Ok(Vec::new());
        };
        Ok(self.read_lock()?.meta.range(bounds).map(|(k, _)| k.clone()).collect())
    }

    fn backend_scratch_put(&self, phys_key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        self.write_lock()?.scratch.insert(phys_key.to_vec(), val.to_vec());
        Ok(())
    }

    fn backend_scratch_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        Ok(self.read_lock()?.scratch.get(phys_key).cloned())
    }

    fn backend_scratch_delete_batch(&self, phys_keys: &[&[u8]]) -> Result<(), CoreError> {
        let mut g = self.write_lock()?;
        for &k in phys_keys {
            g.scratch.remove(k);
        }
        Ok(())
    }

    fn backend_scratch_scan_keys_page(
        &self,
        phys_prefix: &[u8],
        start_after_phys: Option<&[u8]>,
        max_items: usize,
    ) -> Result<(Vec<Vec<u8>>, bool), CoreError> {
        let Some(bounds) = prefix_page_bounds(phys_prefix, start_after_phys) else {
            return Ok((Vec::new(), false));
        };
        let guard = self.read_lock()?;
        let cap = max_items.max(1);
        let (mut keys, mut has_more) = (Vec::new(), false);
        for (k, _) in guard.scratch.range(bounds) {
            if keys.len() >= cap {
                has_more = true;
                break;
            }
            keys.push(k.clone());
        }
        Ok((keys, has_more))
    }

    fn backend_evict_cache(&self) -> Result<u64, CoreError> {
        Ok(0)
    }
}

/// Deterministic in-memory `StateStore` backed by `EpochOverlayStore<MemBackend>`.
pub struct MemStateStore(EpochOverlayStore<MemBackend>);

impl Default for MemStateStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemStateStore {
    pub fn new() -> Self {
        Self::with_max_undo_epochs(DEFAULT_MAX_UNDO_EPOCHS)
    }

    pub fn with_max_undo_epochs(max_undo_epochs: usize) -> Self {
        Self(EpochOverlayStore::new(MemBackend::default(), max_undo_epochs))
    }
}

impl StateStore for MemStateStore {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.0.get(vnode, slot, key)
    }
    fn multi_get(&self, vnode: u16, slot: u16, keys: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        self.0.multi_get(vnode, slot, keys, out)
    }
    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError> {
        self.0.prefix_scan(vnode, slot, prefix)
    }
    fn scan_prefix_page(
        &self,
        vnode: u16,
        slot: u16,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<ScanPage, CoreError> {
        self.0.scan_prefix_page(vnode, slot, prefix, start_after, max_items, max_bytes)
    }
    fn scratch_put(&self, ns: u16, key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        self.0.scratch_put(ns, key, val)
    }
    fn scratch_get(&self, ns: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.0.scratch_get(ns, key)
    }
    fn scratch_delete_batch(&self, ns: u16, keys: &[&[u8]]) -> Result<(), CoreError> {
        self.0.scratch_delete_batch(ns, keys)
    }
    fn scratch_scan_keys_page(
        &self,
        ns: u16,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        max_items: usize,
    ) -> Result<KeyPage, CoreError> {
        self.0.scratch_scan_keys_page(ns, prefix, start_after, max_items)
    }
    fn write_batch(&self, vnode: u16, slot: u16, mutations: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        self.0.write_batch(vnode, slot, mutations)
    }
    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError> {
        self.0.commit_epoch(epoch_id)
    }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.0.rollback_uncommitted()
    }
    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError> {
        self.0.recover_to_epoch(target_epoch)
    }
    fn committed_epoch(&self) -> Result<u64, CoreError> {
        self.0.committed_epoch()
    }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.0.evict_cold_cache()
    }
    fn prepare_staggered_catchup(&self, target_epoch: u64, group_epochs: &[Option<u64>; SNAPSHOT_GROUPS]) -> Result<(), CoreError> {
        self.0.prepare_staggered_catchup(target_epoch, group_epochs)
    }
    fn finish_staggered_catchup(&self) -> Result<(), CoreError> {
        self.0.finish_staggered_catchup()
    }
    fn begin_savepoint(&self) -> Result<(), CoreError> {
        self.0.begin_savepoint()
    }
    fn commit_savepoint(&self) -> Result<(), CoreError> {
        self.0.commit_savepoint()
    }
    fn rollback_savepoint(&self) -> Result<(), CoreError> {
        self.0.rollback_savepoint()
    }
    fn flush_durable(&self) -> Result<(), CoreError> {
        self.0.flush_durable()
    }
}
