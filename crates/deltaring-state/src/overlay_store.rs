//! Unified Mode-B epoch overlay, atomic undo-log commit, and 32-group staggered catch-up engine.
//!
//! Lock hierarchy (strictly deadlock-free): `commit_lock -> overlay (RwLock) -> backend (B)`.
//! All reads (`get`, `multi_get`, `prefix_scan`) hold `overlay.read()` across backend I/O so
//! concurrent `commit_epoch` calls cannot cause torn reads.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use deltaring_core::CoreError;

use crate::mode_b::{
    encode_mode_b_key, encode_mode_b_prefix, encode_scratch_key, next_prefix_bound,
    strip_mode_b_prefix, strip_scratch_prefix, KeyPage, KvBackend, KvPairs, ScanPage, StateStore,
};
use crate::overlay_state::{
    decode_u64_be, decode_undo_key, scan_merged_prefix_page, OverlayState, StackKeyBuf, UndoRecord,
    META_COMMITTED_EPOCH, META_UNDO_BASE_EPOCH, META_UNDO_PREFIX,
};
use crate::overlay_undo::{
    build_staggered_catchup_overlay, decode_undo_log, write_epoch_with_undo,
};
use crate::snapshot::SNAPSHOT_GROUPS;

/// Generic Mode-B epoch overlay & undo recovery store wrapping any [`KvBackend`].
pub(crate) struct EpochOverlayStore<B: KvBackend> {
    backend: B,
    overlay: RwLock<OverlayState>,
    commit_lock: Mutex<()>,
    max_undo_epochs: usize,
}

impl<B: KvBackend> EpochOverlayStore<B> {
    pub(crate) fn new(backend: B, max_undo_epochs: usize) -> Self {
        Self {
            backend,
            overlay: RwLock::new(OverlayState::default()),
            commit_lock: Mutex::new(()),
            max_undo_epochs: max_undo_epochs.max(1),
        }
    }

    #[cfg(any(test, feature = "cloud-slatedb"))]
    #[inline]
    pub(crate) fn backend(&self) -> &B { &self.backend }

    fn overlay_read(&self) -> Result<RwLockReadGuard<'_, OverlayState>, CoreError> {
        self.overlay.read().map_err(|_| CoreError::StateStore("overlay read lock poisoned".into()))
    }

    fn overlay_write(&self) -> Result<RwLockWriteGuard<'_, OverlayState>, CoreError> {
        self.overlay.write().map_err(|_| CoreError::StateStore("overlay write lock poisoned".into()))
    }

    fn commit_guard(&self) -> Result<std::sync::MutexGuard<'_, ()>, CoreError> {
        self.commit_lock.lock().map_err(|_| CoreError::StateStore("commit lock poisoned".into()))
    }

    fn sync_if_pending(&self, overlay: &mut OverlayState) -> Result<(), CoreError> {
        if overlay.pending_sync_epoch.is_some() {
            self.backend.backend_sync()?;
            overlay.pending_sync_epoch = None;
        }
        Ok(())
    }

    fn read_meta_u64(&self, key: &[u8], label: &str) -> Result<u64, CoreError> {
        match self.backend.backend_get_meta(key)? {
            Some(raw) => decode_u64_be(label, &raw),
            None => Ok(0),
        }
    }

    fn scan_undo_range_desc(&self, min_exclusive: u64, max_inclusive: u64) -> Result<Vec<UndoRecord>, CoreError> {
        let mut undos = Vec::new();
        for (k, v) in self.backend.backend_scan_meta_prefix(META_UNDO_PREFIX)? {
            let ep = decode_undo_key(&k)?;
            if ep > min_exclusive && ep <= max_inclusive {
                undos.push((ep, k, v));
            }
        }
        undos.sort_by_key(|a| std::cmp::Reverse(a.0));
        Ok(undos)
    }

    fn recover_to_epoch_locked(&self, target_epoch: u64, overlay: &mut OverlayState) -> Result<(), CoreError> {
        overlay.clear_all();
        let cur_epoch = self.read_meta_u64(META_COMMITTED_EPOCH, "__committed_epoch")?;
        let undo_base = self.read_meta_u64(META_UNDO_BASE_EPOCH, "__undo_base_epoch")?;
        if target_epoch > cur_epoch || target_epoch < undo_base {
            return Err(CoreError::StateStore(format!(
                "recover_to_epoch {target_epoch} out of valid range [{undo_base}..={cur_epoch}]"
            )));
        }
        if target_epoch == cur_epoch {
            self.sync_if_pending(overlay)?;
            return Ok(());
        }

        let undos = self.scan_undo_range_desc(target_epoch, cur_epoch)?;
        if undos.first().map(|(ep, ..)| *ep) != Some(cur_epoch) {
            return Err(CoreError::StateStore(format!("missing undo log for committed_epoch {cur_epoch}")));
        }

        let mut restored: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        let mut deleted_undo_keys: Vec<Vec<u8>> = Vec::with_capacity(undos.len());
        for (_, raw_k, raw_v) in undos {
            for (data_k, prior) in decode_undo_log(&raw_v)? {
                restored.insert(data_k, prior);
            }
            deleted_undo_keys.push(raw_k);
        }

        let epoch_bytes = target_epoch.to_be_bytes();
        let data_ops: Vec<(&[u8], Option<&[u8]>)> =
            restored.iter().map(|(k, v)| (k.as_slice(), v.as_deref())).collect();
        let mut meta_ops: Vec<(&[u8], Option<&[u8]>)> = Vec::with_capacity(deleted_undo_keys.len() + 1);
        for raw_k in &deleted_undo_keys {
            meta_ops.push((raw_k.as_slice(), None));
        }
        meta_ops.push((META_COMMITTED_EPOCH, Some(&epoch_bytes)));
        self.backend.backend_write_atomic(&data_ops, &meta_ops)?;
        overlay.pending_sync_epoch = Some(target_epoch);
        self.sync_if_pending(overlay)
    }
}

impl<B: KvBackend> StateStore for EpochOverlayStore<B> {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let phys = StackKeyBuf::encode_mode_b(vnode, slot, key);
        let phys_slice = phys.as_slice();
        let overlay = self.overlay_read()?;
        if let Some(v_opt) = overlay.lookup(phys_slice) {
            return Ok(v_opt.clone());
        }
        self.backend.backend_get(phys_slice)
    }

    fn multi_get(&self, vnode: u16, slot: u16, keys: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        out.clear();
        out.resize(keys.len(), None);
        let overlay = self.overlay_read()?;
        let mut misses: Vec<(usize, Vec<u8>)> = Vec::new();
        for (idx, &key) in keys.iter().enumerate() {
            let phys = StackKeyBuf::encode_mode_b(vnode, slot, key);
            if let Some(v_opt) = overlay.lookup(phys.as_slice()) {
                out[idx] = v_opt.clone();
            } else {
                misses.push((idx, phys.into_vec()));
            }
        }
        if !misses.is_empty() {
            let miss_refs: Vec<&[u8]> = misses.iter().map(|(_, k)| k.as_slice()).collect();
            let fetched = self.backend.backend_multi_get(&miss_refs)?;
            if fetched.len() != misses.len() {
                return Err(CoreError::StateStore(format!(
                    "backend_multi_get length mismatch: expected {}, got {}",
                    misses.len(),
                    fetched.len()
                )));
            }
            for ((idx, _), val) in misses.into_iter().zip(fetched) {
                out[idx] = val;
            }
        }
        Ok(())
    }

    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError> {
        let phys_prefix = encode_mode_b_prefix(vnode, slot, prefix);
        let bounds = (
            Bound::Included(phys_prefix.clone()),
            next_prefix_bound(&phys_prefix).map_or(Bound::Unbounded, Bound::Excluded),
        );
        let overlay = self.overlay_read()?;
        let mut merged: BTreeMap<Vec<u8>, Vec<u8>> =
            self.backend.backend_scan_prefix(&phys_prefix)?.into_iter().collect();
        overlay.apply_range_to_merged(bounds, &mut merged);
        merged.into_iter().map(|(pk, v)| Ok((strip_mode_b_prefix(&pk)?.to_vec(), v))).collect()
    }

    fn scan_prefix_page(
        &self, vnode: u16, slot: u16, prefix: &[u8], start_after: Option<&[u8]>, max_items: usize, max_bytes: usize,
    ) -> Result<ScanPage, CoreError> {
        let phys_prefix = encode_mode_b_prefix(vnode, slot, prefix);
        let after_phys = start_after.map(|k| encode_mode_b_key(vnode, slot, k));
        let overlay = self.overlay_read()?;
        if let Some(merged_ov) = overlay.merged_prefix_overlay(&phys_prefix) {
            return scan_merged_prefix_page(&self.backend, &merged_ov, &phys_prefix, after_phys.as_deref(), max_items, max_bytes);
        }
        scan_merged_prefix_page(&self.backend, &overlay.map, &phys_prefix, after_phys.as_deref(), max_items, max_bytes)
    }
    fn scratch_put(&self, ns: u16, key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        let phys = StackKeyBuf::encode_scratch(ns, key);
        self.backend.backend_scratch_put(phys.as_slice(), val)
    }
    fn scratch_get(&self, ns: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let phys = StackKeyBuf::encode_scratch(ns, key);
        self.backend.backend_scratch_get(phys.as_slice())
    }
    fn scratch_delete_batch(&self, ns: u16, keys: &[&[u8]]) -> Result<(), CoreError> {
        if keys.is_empty() { return Ok(()); }
        let encoded: Vec<Vec<u8>> = keys.iter().map(|k| encode_scratch_key(ns, k)).collect();
        let refs: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
        self.backend.backend_scratch_delete_batch(&refs)
    }
    fn scratch_scan_keys_page(
        &self, ns: u16, prefix: &[u8], start_after: Option<&[u8]>, max_items: usize,
    ) -> Result<KeyPage, CoreError> {
        let phys_prefix = encode_scratch_key(ns, prefix);
        let after_phys = start_after.map(|k| encode_scratch_key(ns, k));
        let (raw_keys, has_more) = self.backend.backend_scratch_scan_keys_page(&phys_prefix, after_phys.as_deref(), max_items.max(1))?;
        let keys: Vec<Vec<u8>> = raw_keys.into_iter().map(|pk| Ok(strip_scratch_prefix(&pk)?.to_vec())).collect::<Result<_, CoreError>>()?;
        let next_cursor = has_more.then(|| keys.last().cloned()).flatten();
        Ok(KeyPage { keys, next_cursor })
    }

    fn write_batch(&self, vnode: u16, slot: u16, mutations: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        if mutations.is_empty() {
            return Ok(());
        }
        let mut overlay = self.overlay_write()?;
        for &(key, val) in mutations {
            overlay.insert_with_undo(encode_mode_b_key(vnode, slot, key), val.map(|v| v.to_vec()));
        }
        Ok(())
    }

    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        // Snapshot-swap uncommitted overlay into immutable `flushing` layer, then release the
        // RwLock BEFORE backend multi-get / write / sync I/O so readers/writers never stall!
        let (snap, need_pre_sync) = { self.overlay_write()?.begin_flush()? };

        let write_res: Result<bool, CoreError> = (|| {
            let cur_epoch = self.read_meta_u64(META_COMMITTED_EPOCH, "__committed_epoch")?;
            if epoch_id < cur_epoch {
                return Err(CoreError::StateStore(format!(
                    "non-monotonic commit_epoch {epoch_id} < committed_epoch {cur_epoch}"
                )));
            }
            if epoch_id == cur_epoch {
                if snap.is_empty() {
                    if need_pre_sync { self.backend.backend_sync()?; }
                    return Ok(false);
                }
                return Err(CoreError::StateStore(format!(
                    "duplicate commit_epoch {epoch_id} with {} uncommitted mutations",
                    snap.len()
                )));
            }
            if need_pre_sync { self.backend.backend_sync()?; }

            let undo_base = self.read_meta_u64(META_UNDO_BASE_EPOCH, "__undo_base_epoch")?;
            write_epoch_with_undo(&self.backend, epoch_id, undo_base, self.max_undo_epochs, &snap)?;
            Ok(true)
        })();

        match write_res {
            Err(err) => {
                self.overlay_write()?.rollback_flush(snap);
                Err(err)
            }
            Ok(false) => {
                let mut ov = self.overlay_write()?;
                ov.flushing = None;
                ov.pending_sync_epoch = None;
                Ok(())
            }
            Ok(true) => {
                {
                    let mut ov = self.overlay_write()?;
                    ov.flushing = None;
                    ov.pending_sync_epoch = Some(epoch_id);
                }
                self.backend.backend_sync()?;
                let mut ov = self.overlay_write()?;
                if ov.pending_sync_epoch == Some(epoch_id) {
                    ov.pending_sync_epoch = None;
                }
                Ok(())
            }
        }
    }

    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        self.overlay_write()?.clear_all();
        Ok(())
    }
    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        let mut overlay = self.overlay_write()?;
        self.recover_to_epoch_locked(target_epoch, &mut overlay)
    }
    fn committed_epoch(&self) -> Result<u64, CoreError> { self.read_meta_u64(META_COMMITTED_EPOCH, "__committed_epoch") }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.backend.backend_evict_cache() }

    fn prepare_staggered_catchup(
        &self,
        target_epoch: u64,
        group_epochs: &[Option<u64>; SNAPSHOT_GROUPS],
    ) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        let mut overlay = self.overlay_write()?;

        for (g, ge_opt) in group_epochs.iter().enumerate() {
            if let Some(ge) = *ge_opt {
                if ge > target_epoch {
                    return Err(CoreError::StateStore(format!(
                        "staggered catchup group {g} epoch {ge} > target_epoch {target_epoch}"
                    )));
                }
            }
        }

        let cur_epoch = self.read_meta_u64(META_COMMITTED_EPOCH, "__committed_epoch")?;
        if cur_epoch > target_epoch {
            self.recover_to_epoch_locked(target_epoch, &mut overlay)?;
        } else if cur_epoch < target_epoch {
            return Err(CoreError::StateStore(format!(
                "prepare_staggered_catchup target_epoch {target_epoch} > committed_epoch {cur_epoch}"
            )));
        } else {
            overlay.clear_all();
            self.sync_if_pending(&mut overlay)?;
        }

        let min_ep = group_epochs.iter().map(|e| e.unwrap_or(0)).min().unwrap_or(0);
        if min_ep >= target_epoch {
            return Ok(());
        }

        let undo_base = self.read_meta_u64(META_UNDO_BASE_EPOCH, "__undo_base_epoch")?;
        if min_ep < undo_base {
            return Err(CoreError::StateStore(format!(
                "prepare_staggered_catchup min group epoch {min_ep} < pruned undo_base_epoch {undo_base}"
            )));
        }

        let undos = self.scan_undo_range_desc(min_ep, target_epoch)?;
        if undos.first().map(|(ep, ..)| *ep) != Some(target_epoch) {
            return Err(CoreError::StateStore(format!("missing undo log for target_epoch {target_epoch}")));
        }
        overlay.map = build_staggered_catchup_overlay(undos, group_epochs)?;
        overlay.clear_savepoint();
        Ok(())
    }

    fn finish_staggered_catchup(&self) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        let mut overlay = self.overlay_write()?;
        for (phys_key, ov_opt) in overlay.map.iter() {
            if self.backend.backend_get(phys_key)? != *ov_opt {
                return Err(CoreError::StateStore(format!(
                    "finish_staggered_catchup divergence on key {:?}",
                    phys_key
                )));
            }
        }
        overlay.clear_all();
        Ok(())
    }

    fn begin_savepoint(&self) -> Result<(), CoreError> { self.overlay_write()?.begin_savepoint() }
    fn commit_savepoint(&self) -> Result<(), CoreError> { self.overlay_write()?.commit_savepoint() }
    fn rollback_savepoint(&self) -> Result<(), CoreError> { self.overlay_write()?.rollback_savepoint() }
    fn flush_durable(&self) -> Result<(), CoreError> {
        let _cg = self.commit_guard()?;
        let pending = self.overlay_read()?.pending_sync_epoch;
        if pending.is_some() {
            self.backend.backend_sync()?;
            let mut ov = self.overlay_write()?;
            if ov.pending_sync_epoch == pending { ov.pending_sync_epoch = None; }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mode_b::MemStateStore;
    use crate::overlay_state::encode_undo_key;

    #[test]
    fn staggered_catchup_heals_torn_commit_rewinds_per_group_and_is_idempotent() {
        let store = MemStateStore::with_max_undo_epochs(8);
        store.write_batch(0, 0, &[(b"k", Some(b"g0_e1"))]).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"g1_e1"))]).unwrap();
        store.write_batch(2, 0, &[(b"k", Some(b"g2_e1"))]).unwrap();
        store.commit_epoch(1).unwrap();

        store.write_batch(0, 0, &[(b"k", Some(b"g0_e2"))]).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"g1_e2"))]).unwrap();
        store.write_batch(2, 0, &[(b"k", Some(b"g2_e2"))]).unwrap();
        store.commit_epoch(2).unwrap();

        store.write_batch(0, 0, &[(b"k", Some(b"g0_e3"))]).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"g1_e3"))]).unwrap();
        store.write_batch(2, 0, &[(b"k", Some(b"g2_e3"))]).unwrap();
        store.commit_epoch(3).unwrap();

        // Torn disk commit at epoch 4 (ahead of manifest target_epoch = 3)
        store.write_batch(0, 0, &[(b"k", Some(b"g0_e4_torn"))]).unwrap();
        store.commit_epoch(4).unwrap();

        let mut group_epochs = [Some(3u64); SNAPSHOT_GROUPS];
        group_epochs[0] = Some(1);
        group_epochs[1] = Some(2);
        group_epochs[2] = Some(3);

        store.prepare_staggered_catchup(3, &group_epochs).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 3);
        assert_eq!(store.get(0, 0, b"k").unwrap(), Some(b"g0_e1".to_vec()));
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"g1_e2".to_vec()));
        assert_eq!(store.get(2, 0, b"k").unwrap(), Some(b"g2_e3".to_vec()));

        // Simulated mid-recovery kill -9: repeat prepare_staggered_catchup is 100% idempotent
        store.prepare_staggered_catchup(3, &group_epochs).unwrap();
        assert_eq!(store.get(0, 0, b"k").unwrap(), Some(b"g0_e1".to_vec()));
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"g1_e2".to_vec()));

        // Premature finish_staggered_catchup must reject divergence without clearing overlay
        assert!(matches!(store.finish_staggered_catchup(), Err(CoreError::StateStore(_))));
        assert_eq!(store.get(0, 0, b"k").unwrap(), Some(b"g0_e1".to_vec()));

        // Replay catches group 0 and group 1 back up to epoch 3
        store.write_batch(0, 0, &[(b"k", Some(b"g0_e3"))]).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"g1_e3"))]).unwrap();
        store.finish_staggered_catchup().unwrap();
        assert_eq!(store.get(0, 0, b"k").unwrap(), Some(b"g0_e3".to_vec()));
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"g1_e3".to_vec()));
    }

    #[test]
    fn staggered_catchup_rejects_ahead_group_pruned_undo_base_and_missing_target_undo() {
        let store = MemStateStore::with_max_undo_epochs(2);
        for ep in 1..=3 {
            store.write_batch(0, 0, &[(b"k", Some(format!("v{ep}").as_bytes()))]).unwrap();
            store.commit_epoch(ep).unwrap();
        }
        let mut ahead = [Some(3u64); SNAPSHOT_GROUPS];
        ahead[5] = Some(4);
        assert!(matches!(store.prepare_staggered_catchup(3, &ahead), Err(CoreError::StateStore(_))));

        let mut mixed = [Some(3u64); SNAPSHOT_GROUPS];
        mixed[0] = None;
        assert!(matches!(store.prepare_staggered_catchup(3, &mixed), Err(CoreError::StateStore(_))));

        struct MissingUndoBackend;
        impl KvBackend for MissingUndoBackend {
            fn backend_get(&self, _k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { Ok(None) }
            fn backend_scan_prefix(&self, _p: &[u8]) -> Result<KvPairs, CoreError> { Ok(Vec::new()) }
            fn backend_scan_prefix_page(&self, _: &[u8], _: Option<&[u8]>, _: usize, _: usize) -> Result<(KvPairs, bool), CoreError> { Ok((Vec::new(), false)) }
            fn backend_write_atomic(&self, _: &[(&[u8], Option<&[u8]>)], _: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> { Ok(()) }
            fn backend_get_meta(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                if k == META_COMMITTED_EPOCH { Ok(Some(2u64.to_be_bytes().to_vec())) } else { Ok(None) }
            }
            fn backend_scan_meta_prefix(&self, _p: &[u8]) -> Result<KvPairs, CoreError> { Ok(Vec::new()) }
            fn backend_scan_meta_keys(&self, _p: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> { Ok(Vec::new()) }
            fn backend_scratch_put(&self, _: &[u8], _: &[u8]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { Ok(None) }
            fn backend_scratch_delete_batch(&self, _: &[&[u8]]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_scan_keys_page(&self, _: &[u8], _: Option<&[u8]>, _: usize) -> Result<(Vec<Vec<u8>>, bool), CoreError> { Ok((Vec::new(), false)) }
            fn backend_evict_cache(&self) -> Result<u64, CoreError> { Ok(0) }
        }
        let broken = EpochOverlayStore::new(MissingUndoBackend, 4);
        let groups = [Some(1u64); SNAPSHOT_GROUPS];
        assert!(matches!(broken.prepare_staggered_catchup(2, &groups), Err(CoreError::StateStore(_))));
    }

    #[test]
    fn split_write_and_sync_allows_flush_durable_retry_and_atomic_prepare_catchup() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::RwLock as StdRwLock;

        struct FlakySyncBackend {
            data: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            meta: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            fail_sync_once: AtomicBool,
            sync_calls: AtomicUsize,
        }
        impl FlakySyncBackend {
            fn new() -> Self {
                Self {
                    data: StdRwLock::new(BTreeMap::new()),
                    meta: StdRwLock::new(BTreeMap::new()),
                    fail_sync_once: AtomicBool::new(false),
                    sync_calls: AtomicUsize::new(0),
                }
            }
        }
        impl KvBackend for FlakySyncBackend {
            fn backend_get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.data.read().unwrap().get(k).cloned())
            }
            fn backend_scan_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.data.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_prefix_page(&self, p: &[u8], a: Option<&[u8]>, _: usize, _: usize) -> Result<(KvPairs, bool), CoreError> {
                let g = self.data.read().unwrap();
                let items = g.iter().filter(|(k, _)| k.starts_with(p) && a.is_none_or(|x| k.as_slice() > x)).map(|(k, v)| (k.clone(), v.clone())).collect();
                Ok((items, false))
            }
            fn backend_write_atomic(&self, data_ops: &[(&[u8], Option<&[u8]>)], meta_ops: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
                let mut m = self.meta.write().unwrap();
                for &(k, v) in meta_ops { match v { Some(val) => { m.insert(k.to_vec(), val.to_vec()); } None => { m.remove(k); } } }
                let mut d = self.data.write().unwrap();
                for &(k, v) in data_ops { match v { Some(val) => { d.insert(k.to_vec(), val.to_vec()); } None => { d.remove(k); } } }
                Ok(())
            }
            fn backend_get_meta(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.meta.read().unwrap().get(k).cloned())
            }
            fn backend_scan_meta_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_meta_keys(&self, p: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.keys().filter(|k| k.starts_with(p)).cloned().collect())
            }
            fn backend_scratch_put(&self, _: &[u8], _: &[u8]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { Ok(None) }
            fn backend_scratch_delete_batch(&self, _: &[&[u8]]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_scan_keys_page(&self, _: &[u8], _: Option<&[u8]>, _: usize) -> Result<(Vec<Vec<u8>>, bool), CoreError> { Ok((Vec::new(), false)) }
            fn backend_evict_cache(&self) -> Result<u64, CoreError> { Ok(0) }
            fn backend_sync(&self) -> Result<(), CoreError> {
                self.sync_calls.fetch_add(1, Ordering::SeqCst);
                if self.fail_sync_once.swap(false, Ordering::SeqCst) {
                    return Err(CoreError::StateStore("transient sync failure".into()));
                }
                Ok(())
            }
        }

        let store = EpochOverlayStore::new(FlakySyncBackend::new(), 8);
        store.write_batch(0, 0, &[(b"k1", Some(b"v1"))]).unwrap();
        store.backend().fail_sync_once.store(true, Ordering::SeqCst);

        // First commit writes to backend (advancing META_COMMITTED_EPOCH = 1) then fails sync.
        assert!(store.commit_epoch(1).is_err());
        assert_eq!(store.committed_epoch().unwrap(), 1);
        // Overlay must already be cleared so retry via commit_epoch(1) or flush_durable() succeeds!
        store.flush_durable().unwrap();
        assert_eq!(store.backend().sync_calls.load(Ordering::SeqCst), 2);
        // Idempotent commit_epoch(1) also succeeds cleanly.
        store.commit_epoch(1).unwrap();

        // Test savepoint isolation: key A persists while key B rolls back.
        store.write_batch(0, 0, &[(b"kA", Some(b"valA"))]).unwrap();
        store.begin_savepoint().unwrap();
        store.write_batch(0, 0, &[(b"kB", Some(b"valB")), (b"kA", Some(b"overwriteA"))]).unwrap();
        store.rollback_savepoint().unwrap();
        assert_eq!(store.get(0, 0, b"kA").unwrap(), Some(b"valA".to_vec()));
        assert_eq!(store.get(0, 0, b"kB").unwrap(), None);
        store.commit_epoch(2).unwrap();

        // Corrupt epoch 1's undo log (while epoch 2's undo log is valid) -> prepare_staggered_catchup
        // must fail atomically leaving overlay completely empty (not partially populated by epoch 2!).
        store.backend().meta.write().unwrap().insert(encode_undo_key(1), vec![0xFF, 0x00]);
        let groups = [None; SNAPSHOT_GROUPS];
        assert!(store.prepare_staggered_catchup(2, &groups).is_err());
        assert_eq!(store.get(0, 0, b"kA").unwrap(), Some(b"valA".to_vec()));
        assert_eq!(store.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));
    }

    #[test]
    fn commit_epoch_releases_overlay_lock_during_io_and_restores_atomically_on_error() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{mpsc, Arc, RwLock as StdRwLock};

        struct BlockingIoBackend {
            data: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            meta: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            enter_tx: Mutex<Option<mpsc::SyncSender<()>>>,
            resume_rx: Mutex<Option<mpsc::Receiver<()>>>,
            fail_write: AtomicBool,
        }
        impl KvBackend for BlockingIoBackend {
            fn backend_get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.data.read().unwrap().get(k).cloned())
            }
            fn backend_multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, CoreError> {
                if let Some(tx) = self.enter_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.resume_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
                let g = self.data.read().unwrap();
                Ok(keys.iter().map(|k| g.get(*k).cloned()).collect())
            }
            fn backend_scan_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.data.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_prefix_page(&self, p: &[u8], a: Option<&[u8]>, _: usize, _: usize) -> Result<(KvPairs, bool), CoreError> {
                let g = self.data.read().unwrap();
                let items = g.iter().filter(|(k, _)| k.starts_with(p) && a.is_none_or(|x| k.as_slice() > x)).map(|(k, v)| (k.clone(), v.clone())).collect();
                Ok((items, false))
            }
            fn backend_write_atomic(&self, data_ops: &[(&[u8], Option<&[u8]>)], meta_ops: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
                if self.fail_write.load(Ordering::Acquire) {
                    return Err(CoreError::StateStore("injected write failure".into()));
                }
                let mut m = self.meta.write().unwrap();
                for &(k, v) in meta_ops { match v { Some(val) => { m.insert(k.to_vec(), val.to_vec()); } None => { m.remove(k); } } }
                let mut d = self.data.write().unwrap();
                for &(k, v) in data_ops { match v { Some(val) => { d.insert(k.to_vec(), val.to_vec()); } None => { d.remove(k); } } }
                Ok(())
            }
            fn backend_get_meta(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.meta.read().unwrap().get(k).cloned())
            }
            fn backend_scan_meta_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_meta_keys(&self, p: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.keys().filter(|k| k.starts_with(p)).cloned().collect())
            }
            fn backend_scratch_put(&self, _: &[u8], _: &[u8]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { Ok(None) }
            fn backend_scratch_delete_batch(&self, _: &[&[u8]]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_scan_keys_page(&self, _: &[u8], _: Option<&[u8]>, _: usize) -> Result<(Vec<Vec<u8>>, bool), CoreError> { Ok((Vec::new(), false)) }
            fn backend_evict_cache(&self) -> Result<u64, CoreError> { Ok(0) }
        }

        let (enter_tx, enter_rx) = mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = mpsc::sync_channel(1);
        let store = Arc::new(EpochOverlayStore::new(
            BlockingIoBackend {
                data: StdRwLock::new(BTreeMap::new()),
                meta: StdRwLock::new(BTreeMap::new()),
                enter_tx: Mutex::new(Some(enter_tx)),
                resume_rx: Mutex::new(Some(resume_rx)),
                fail_write: AtomicBool::new(false),
            },
            4,
        ));
        store.write_batch(0, 0, &[(b"k1", Some(b"v1"))]).unwrap();

        let store_bg = Arc::clone(&store);
        let h = std::thread::spawn(move || store_bg.commit_epoch(1));

        // Wait until commit_epoch is blocked inside backend_multi_get I/O.
        enter_rx.recv().unwrap();
        // Concurrent read MUST NOT stall and MUST still see "v1" from the flushing layer!
        assert_eq!(store.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.prefix_scan(0, 0, b"k").unwrap(), vec![(b"k1".to_vec(), b"v1".to_vec())]);
        // Concurrent write for next epoch also succeeds without blocking!
        store.write_batch(0, 0, &[(b"k2", Some(b"v2"))]).unwrap();
        assert_eq!(store.get(0, 0, b"k2").unwrap(), Some(b"v2".to_vec()));

        resume_tx.send(()).unwrap();
        h.join().unwrap().unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get(0, 0, b"k2").unwrap(), Some(b"v2".to_vec()));

        // Now inject write failure on epoch 2 -> k2 MUST be restored into overlay cleanly!
        store.backend().fail_write.store(true, Ordering::Release);
        assert!(store.commit_epoch(2).is_err());
        assert_eq!(store.get(0, 0, b"k2").unwrap(), Some(b"v2".to_vec()));
        store.backend().fail_write.store(false, Ordering::Release);
        store.commit_epoch(2).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 2);
        assert_eq!(store.get(0, 0, b"k2").unwrap(), Some(b"v2".to_vec()));
    }

    #[test]
    fn commit_epoch_rejects_open_savepoint_and_rollback_flush_preserves_concurrent_savepoint_undo() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{mpsc, Arc, RwLock as StdRwLock};

        struct FailMidCommitBackend {
            data: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            meta: StdRwLock<BTreeMap<Vec<u8>, Vec<u8>>>,
            enter_tx: Mutex<Option<mpsc::SyncSender<()>>>,
            resume_rx: Mutex<Option<mpsc::Receiver<()>>>,
            fail_write: AtomicBool,
        }
        impl KvBackend for FailMidCommitBackend {
            fn backend_get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.data.read().unwrap().get(k).cloned())
            }
            fn backend_multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, CoreError> {
                if let Some(tx) = self.enter_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.resume_rx.lock().unwrap().take() {
                    let _ = rx.recv();
                }
                let g = self.data.read().unwrap();
                Ok(keys.iter().map(|k| g.get(*k).cloned()).collect())
            }
            fn backend_scan_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.data.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_prefix_page(&self, p: &[u8], a: Option<&[u8]>, _: usize, _: usize) -> Result<(KvPairs, bool), CoreError> {
                let g = self.data.read().unwrap();
                let items = g.iter().filter(|(k, _)| k.starts_with(p) && a.is_none_or(|x| k.as_slice() > x)).map(|(k, v)| (k.clone(), v.clone())).collect();
                Ok((items, false))
            }
            fn backend_write_atomic(&self, data_ops: &[(&[u8], Option<&[u8]>)], meta_ops: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
                if self.fail_write.load(Ordering::Acquire) {
                    return Err(CoreError::StateStore("injected mid-commit failure".into()));
                }
                let mut m = self.meta.write().unwrap();
                for &(k, v) in meta_ops { match v { Some(val) => { m.insert(k.to_vec(), val.to_vec()); } None => { m.remove(k); } } }
                let mut d = self.data.write().unwrap();
                for &(k, v) in data_ops { match v { Some(val) => { d.insert(k.to_vec(), val.to_vec()); } None => { d.remove(k); } } }
                Ok(())
            }
            fn backend_get_meta(&self, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
                Ok(self.meta.read().unwrap().get(k).cloned())
            }
            fn backend_scan_meta_prefix(&self, p: &[u8]) -> Result<KvPairs, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.iter().filter(|(k, _)| k.starts_with(p)).map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            fn backend_scan_meta_keys(&self, p: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> {
                let g = self.meta.read().unwrap();
                Ok(g.keys().filter(|k| k.starts_with(p)).cloned().collect())
            }
            fn backend_scratch_put(&self, _: &[u8], _: &[u8]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { Ok(None) }
            fn backend_scratch_delete_batch(&self, _: &[&[u8]]) -> Result<(), CoreError> { Ok(()) }
            fn backend_scratch_scan_keys_page(&self, _: &[u8], _: Option<&[u8]>, _: usize) -> Result<(Vec<Vec<u8>>, bool), CoreError> { Ok((Vec::new(), false)) }
            fn backend_evict_cache(&self) -> Result<u64, CoreError> { Ok(0) }
        }

        // 1. begin_flush must reject commit_epoch during an open savepoint without losing state.
        let simple = MemStateStore::with_max_undo_epochs(4);
        simple.write_batch(0, 0, &[(b"k1", Some(b"v1"))]).unwrap();
        simple.begin_savepoint().unwrap();
        simple.write_batch(0, 0, &[(b"k1", Some(b"v2"))]).unwrap();
        assert!(simple.commit_epoch(1).is_err(), "commit_epoch during active savepoint must fail");
        simple.rollback_savepoint().unwrap();
        assert_eq!(simple.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));

        // 2. Trigger A: T1 starts commit_epoch(1) with k1->v1, T2 opens savepoint & overwrites k1->v2,
        //    T1 write fails -> rollback_flush rebases T2's undo log so rollback_savepoint restores k1->v1!
        let (enter_tx, enter_rx) = mpsc::sync_channel(1);
        let (resume_tx, resume_rx) = mpsc::sync_channel(1);
        let store = Arc::new(EpochOverlayStore::new(
            FailMidCommitBackend {
                data: StdRwLock::new(BTreeMap::new()),
                meta: StdRwLock::new(BTreeMap::new()),
                enter_tx: Mutex::new(Some(enter_tx)),
                resume_rx: Mutex::new(Some(resume_rx)),
                fail_write: AtomicBool::new(true),
            },
            4,
        ));
        store.write_batch(0, 0, &[(b"k1", Some(b"v1")), (b"k_only_e1", Some(b"e1"))]).unwrap();
        let store_t1 = Arc::clone(&store);
        let h1 = std::thread::spawn(move || store_t1.commit_epoch(1));
        enter_rx.recv().unwrap();

        // T2 concurrently begins savepoint and writes k1->v2 and k_new->vn.
        store.begin_savepoint().unwrap();
        store.write_batch(0, 0, &[(b"k1", Some(b"v2")), (b"k_new", Some(b"vn"))]).unwrap();

        // Resume T1; backend_write_atomic fails and rollback_flush executes while T2's savepoint is open.
        resume_tx.send(()).unwrap();
        assert!(h1.join().unwrap().is_err());

        // T2 now rolls back its savepoint -> k1 MUST revert to v1 (NOT None!) and k_new reverts to None.
        store.rollback_savepoint().unwrap();
        assert_eq!(store.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get(0, 0, b"k_only_e1").unwrap(), Some(b"e1".to_vec()));
        assert_eq!(store.get(0, 0, b"k_new").unwrap(), None);

        // 3. Trigger A (empty map variant): T2 holds empty open savepoint during T1 rollback_flush;
        //    savepoint must remain active (NOT clobbered) so subsequent T2 write still rolls back to v1!
        let (enter_tx2, enter_rx2) = mpsc::sync_channel(1);
        let (resume_tx2, resume_rx2) = mpsc::sync_channel(1);
        *store.backend().enter_tx.lock().unwrap() = Some(enter_tx2);
        *store.backend().resume_rx.lock().unwrap() = Some(resume_rx2);
        let store_t1b = Arc::clone(&store);
        let h1b = std::thread::spawn(move || store_t1b.commit_epoch(1));
        enter_rx2.recv().unwrap();

        store.begin_savepoint().unwrap(); // map is empty while savepoint is open!
        resume_tx2.send(()).unwrap();
        assert!(h1b.join().unwrap().is_err());

        store.write_batch(0, 0, &[(b"k1", Some(b"v3"))]).unwrap();
        store.rollback_savepoint().unwrap();
        assert_eq!(store.get(0, 0, b"k1").unwrap(), Some(b"v1".to_vec()));

        // 4. Trigger B: rollback_uncommitted acquires commit_guard, serializing after in-flight commit_epoch.
        let (enter_tx3, enter_rx3) = mpsc::sync_channel(1);
        let (resume_tx3, resume_rx3) = mpsc::sync_channel(1);
        *store.backend().enter_tx.lock().unwrap() = Some(enter_tx3);
        *store.backend().resume_rx.lock().unwrap() = Some(resume_rx3);
        store.backend().fail_write.store(true, Ordering::Release);
        let store_t1c = Arc::clone(&store);
        let h1c = std::thread::spawn(move || store_t1c.commit_epoch(1));
        enter_rx3.recv().unwrap();

        let (rb_done_tx, rb_done_rx) = mpsc::sync_channel(1);
        let store_rb = Arc::clone(&store);
        let h_rb = std::thread::spawn(move || {
            store_rb.rollback_uncommitted().unwrap();
            let _ = rb_done_tx.send(());
        });
        // rollback_uncommitted MUST block on commit_guard while commit_epoch is in flight!
        assert!(rb_done_rx.recv_timeout(std::time::Duration::from_millis(40)).is_err());

        // Release commit_epoch (fails & restores snap into map), then rollback_uncommitted runs and clears it.
        resume_tx3.send(()).unwrap();
        assert!(h1c.join().unwrap().is_err());
        h_rb.join().unwrap();
        assert_eq!(store.get(0, 0, b"k1").unwrap(), None, "rollback_uncommitted must not let failed commit resurrect k1");
    }
}
