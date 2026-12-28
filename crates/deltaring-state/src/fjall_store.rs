//! Persistent local LSM `StateStore` backed by `fjall 2.11.2` (`#[cfg(feature = "mode-b-fjall")]`).
//!
//! Thin `KvBackend` adapter over [`EpochOverlayStore`]: `backend_write_atomic` commits data and
//! metadata in ONE atomic `fjall::Batch` with `PersistMode::SyncAll`, and `backend_evict_cache`
//! rotates `data`, `meta`, and `scratch` memtables to reclaim write-buffer memory.

use std::path::Path;

use fjall::{Config, Keyspace, PartitionCreateOptions, PartitionHandle, PersistMode};
use deltaring_core::CoreError;

use crate::mode_b::{KeyPage, KvBackend, KvPairs, ScanPage, StateStore, DEFAULT_MAX_UNDO_EPOCHS};
use crate::overlay_state::prefix_page_bounds;
use crate::overlay_store::EpochOverlayStore;
use crate::snapshot::SNAPSHOT_GROUPS;

const PART_DATA: &str = "data";
const PART_META: &str = "meta";
const PART_SCRATCH: &str = "scratch";

fn map_fjall_err(ctx: &str, err: fjall::Error) -> CoreError {
    CoreError::StateStore(format!("fjall {ctx}: {err}"))
}

struct FjallBackend {
    keyspace: Keyspace,
    data: PartitionHandle,
    meta: PartitionHandle,
    scratch: PartitionHandle,
}

impl KvBackend for FjallBackend {
    fn backend_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let disk = self
            .data
            .get(phys_key)
            .map_err(|e| map_fjall_err("data.get", e))?;
        Ok(disk.map(|s| s.as_ref().to_vec()))
    }

    fn backend_scan_prefix(&self, phys_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        let mut out = Vec::new();
        for item in self.data.prefix(phys_prefix) {
            let (k, v) = item.map_err(|e| map_fjall_err("data.prefix", e))?;
            out.push((k.as_ref().to_vec(), v.as_ref().to_vec()));
        }
        Ok(out)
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
        let (cap_items, cap_bytes) = (max_items.max(1), max_bytes.max(1));
        let (mut out, mut bytes, mut has_more) = (Vec::new(), 0usize, false);
        for item in self.data.range(bounds) {
            let (k, v) = item.map_err(|e| map_fjall_err("data.range", e))?;
            let entry_bytes = k.len().saturating_add(v.len());
            if out.len() >= cap_items
                || (!out.is_empty() && bytes.saturating_add(entry_bytes) > cap_bytes)
            {
                has_more = true;
                break;
            }
            bytes = bytes.saturating_add(entry_bytes);
            out.push((k.as_ref().to_vec(), v.as_ref().to_vec()));
        }
        Ok((out, has_more))
    }

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError> {
        let mut batch = self.keyspace.batch();
        for &(k, v_opt) in meta_ops {
            match v_opt {
                Some(v) => batch.insert(&self.meta, k, v),
                None => batch.remove(&self.meta, k),
            }
        }
        for &(k, v_opt) in data_ops {
            match v_opt {
                Some(v) => batch.insert(&self.data, k, v),
                None => batch.remove(&self.data, k),
            }
        }
        batch.commit().map_err(|e| map_fjall_err("batch.commit", e))
    }

    fn backend_sync(&self) -> Result<(), CoreError> {
        self.keyspace
            .persist(PersistMode::SyncAll)
            .map_err(|e| map_fjall_err("persist SyncAll", e))
    }

    fn backend_get_meta(&self, meta_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let raw = self
            .meta
            .get(meta_key)
            .map_err(|e| map_fjall_err("meta.get", e))?;
        Ok(raw.map(|s| s.as_ref().to_vec()))
    }

    fn backend_scan_meta_prefix(&self, meta_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        let mut out = Vec::new();
        for item in self.meta.prefix(meta_prefix) {
            let (k, v) = item.map_err(|e| map_fjall_err("meta.prefix", e))?;
            out.push((k.as_ref().to_vec(), v.as_ref().to_vec()));
        }
        Ok(out)
    }

    fn backend_scan_meta_keys(&self, meta_prefix: &[u8]) -> Result<Vec<Vec<u8>>, CoreError> {
        let mut out = Vec::new();
        for item in self.meta.prefix(meta_prefix) {
            let (k, _) = item.map_err(|e| map_fjall_err("meta.prefix", e))?;
            out.push(k.as_ref().to_vec());
        }
        Ok(out)
    }

    fn backend_scratch_put(&self, phys_key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        self.scratch
            .insert(phys_key, val)
            .map_err(|e| map_fjall_err("scratch.insert", e))
    }

    fn backend_scratch_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let raw = self
            .scratch
            .get(phys_key)
            .map_err(|e| map_fjall_err("scratch.get", e))?;
        Ok(raw.map(|s| s.as_ref().to_vec()))
    }

    fn backend_scratch_delete_batch(&self, phys_keys: &[&[u8]]) -> Result<(), CoreError> {
        if phys_keys.is_empty() {
            return Ok(());
        }
        let mut batch = self.keyspace.batch();
        for &k in phys_keys {
            batch.remove(&self.scratch, k);
        }
        batch.commit().map_err(|e| map_fjall_err("scratch.delete_batch", e))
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
        let cap = max_items.max(1);
        let (mut keys, mut has_more) = (Vec::new(), false);
        for item in self.scratch.range(bounds) {
            let (k, _) = item.map_err(|e| map_fjall_err("scratch.range", e))?;
            if keys.len() >= cap {
                has_more = true;
                break;
            }
            keys.push(k.as_ref().to_vec());
        }
        Ok((keys, has_more))
    }

    fn backend_evict_cache(&self) -> Result<u64, CoreError> {
        let before = self.keyspace.write_buffer_size();
        self.data
            .rotate_memtable_and_wait()
            .map_err(|e| map_fjall_err("data.rotate_memtable_and_wait", e))?;
        self.meta
            .rotate_memtable_and_wait()
            .map_err(|e| map_fjall_err("meta.rotate_memtable_and_wait", e))?;
        self.scratch
            .rotate_memtable_and_wait()
            .map_err(|e| map_fjall_err("scratch.rotate_memtable_and_wait", e))?;
        let after = self.keyspace.write_buffer_size();
        Ok(before.saturating_sub(after))
    }
}

/// Persistent local LSM `StateStore` powered by `fjall` (`data` + `meta` partitions).
pub struct FjallStateStore {
    inner: EpochOverlayStore<FjallBackend>,
}

impl FjallStateStore {
    /// Opens or creates a `FjallStateStore` at `path` with `cache_bytes` block cache budget.
    pub fn open(path: impl AsRef<Path>, cache_bytes: u64) -> Result<Self, CoreError> {
        Self::open_with_max_undo(path, cache_bytes, DEFAULT_MAX_UNDO_EPOCHS)
    }

    /// Opens or creates a `FjallStateStore` with a custom retained undo epoch window.
    pub fn open_with_max_undo(
        path: impl AsRef<Path>,
        cache_bytes: u64,
        max_undo_epochs: usize,
    ) -> Result<Self, CoreError> {
        let keyspace = Config::new(path.as_ref())
            .cache_size(cache_bytes)
            .open()
            .map_err(|e| map_fjall_err("open keyspace", e))?;
        let data = keyspace
            .open_partition(PART_DATA, PartitionCreateOptions::default())
            .map_err(|e| map_fjall_err("open data partition", e))?;
        let meta = keyspace
            .open_partition(PART_META, PartitionCreateOptions::default())
            .map_err(|e| map_fjall_err("open meta partition", e))?;
        let scratch = keyspace
            .open_partition(PART_SCRATCH, PartitionCreateOptions::default())
            .map_err(|e| map_fjall_err("open scratch partition", e))?;
        Ok(Self {
            inner: EpochOverlayStore::new(FjallBackend { keyspace, data, meta, scratch }, max_undo_epochs),
        })
    }
}

impl StateStore for FjallStateStore {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.inner.get(vnode, slot, key)
    }
    fn multi_get(&self, vnode: u16, slot: u16, keys: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        self.inner.multi_get(vnode, slot, keys, out)
    }
    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError> {
        self.inner.prefix_scan(vnode, slot, prefix)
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
        self.inner.scan_prefix_page(vnode, slot, prefix, start_after, max_items, max_bytes)
    }
    fn scratch_put(&self, ns: u16, key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        self.inner.scratch_put(ns, key, val)
    }
    fn scratch_get(&self, ns: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.inner.scratch_get(ns, key)
    }
    fn scratch_delete_batch(&self, ns: u16, keys: &[&[u8]]) -> Result<(), CoreError> {
        self.inner.scratch_delete_batch(ns, keys)
    }
    fn scratch_scan_keys_page(
        &self,
        ns: u16,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        max_items: usize,
    ) -> Result<KeyPage, CoreError> {
        self.inner.scratch_scan_keys_page(ns, prefix, start_after, max_items)
    }
    fn write_batch(&self, vnode: u16, slot: u16, mutations: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        self.inner.write_batch(vnode, slot, mutations)
    }
    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError> {
        self.inner.commit_epoch(epoch_id)
    }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.inner.rollback_uncommitted()
    }
    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError> {
        self.inner.recover_to_epoch(target_epoch)
    }
    fn committed_epoch(&self) -> Result<u64, CoreError> {
        self.inner.committed_epoch()
    }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.inner.evict_cold_cache()
    }
    fn prepare_staggered_catchup(&self, target_epoch: u64, group_epochs: &[Option<u64>; SNAPSHOT_GROUPS]) -> Result<(), CoreError> {
        self.inner.prepare_staggered_catchup(target_epoch, group_epochs)
    }
    fn finish_staggered_catchup(&self) -> Result<(), CoreError> {
        self.inner.finish_staggered_catchup()
    }
    fn begin_savepoint(&self) -> Result<(), CoreError> {
        self.inner.begin_savepoint()
    }
    fn commit_savepoint(&self) -> Result<(), CoreError> {
        self.inner.commit_savepoint()
    }
    fn rollback_savepoint(&self) -> Result<(), CoreError> {
        self.inner.rollback_savepoint()
    }
    fn flush_durable(&self) -> Result<(), CoreError> {
        self.inner.flush_durable()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScopedTempDir;

    #[test]
    fn fjall_atomic_commit_reopen_and_undo_recovery() {
        let dir = ScopedTempDir::new("fjall_commit_recover");
        {
            let store = FjallStateStore::open_with_max_undo(&dir, 4 * 1024 * 1024, 2).unwrap();
            store.write_batch(3, 0, &[(b"a:1", Some(b"v1")), (b"a:2", Some(b"v2"))]).unwrap();
            assert_eq!(store.get(3, 0, b"a:1").unwrap(), Some(b"v1".to_vec()));
            assert_eq!(store.prefix_scan(3, 0, b"a:").unwrap().len(), 2);
            store.commit_epoch(1).unwrap();

            store.write_batch(3, 0, &[(b"a:1", Some(b"dirty"))]).unwrap();
            assert_eq!(store.get(3, 0, b"a:1").unwrap(), Some(b"dirty".to_vec()));
        }

        let store = FjallStateStore::open_with_max_undo(&dir, 4 * 1024 * 1024, 2).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(3, 0, b"a:1").unwrap(), Some(b"v1".to_vec()));

        store.write_batch(3, 0, &[(b"a:1", Some(b"v1_e2")), (b"a:2", None)]).unwrap();
        store.commit_epoch(2).unwrap();
        store.write_batch(3, 0, &[(b"a:1", Some(b"v1_e3"))]).unwrap();
        store.commit_epoch(3).unwrap();

        assert!(matches!(store.recover_to_epoch(0), Err(CoreError::StateStore(_))));
        store.recover_to_epoch(1).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(3, 0, b"a:1").unwrap(), Some(b"v1".to_vec()));
        assert_eq!(store.get(3, 0, b"a:2").unwrap(), Some(b"v2".to_vec()));
    }

    #[test]
    fn fjall_prefix_scan_isolates_0xff_suffixes_and_adjacent_slot_in_overlay_and_disk() {
        let dir = ScopedTempDir::new("fjall_prefix_0xff");
        let store = FjallStateStore::open(&dir, 4 * 1024 * 1024).unwrap();
        store
            .write_batch(
                1,
                0,
                &[
                    (b"\x01\xff", Some(b"disk_match")),
                    (b"\x02", Some(b"disk_sibling")),
                    (b"\xff\x00", Some(b"disk_ff")),
                ],
            )
            .unwrap();
        store.write_batch(1, 1, &[(b"", Some(b"disk_slot1_empty"))]).unwrap();
        store.commit_epoch(1).unwrap();

        store
            .write_batch(
                1,
                0,
                &[
                    (b"\x01\xff\xaa", Some(b"ov_match")),
                    (b"\x02", Some(b"ov_sibling")),
                ],
            )
            .unwrap();
        store.write_batch(1, 1, &[(b"", Some(b"ov_slot1_empty"))]).unwrap();

        let scan_01ff = store.prefix_scan(1, 0, b"\x01\xff").unwrap();
        let keys_01ff: Vec<&[u8]> = scan_01ff.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys_01ff, vec![&b"\x01\xff"[..], &b"\x01\xff\xaa"[..]]);

        let scan_ff = store.prefix_scan(1, 0, b"\xff").unwrap();
        let keys_ff: Vec<&[u8]> = scan_ff.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys_ff, vec![&b"\xff\x00"[..]]);
    }

    #[test]
    fn fjall_evict_cold_cache_flushes_non_zero_memtable_bytes() {
        let dir = ScopedTempDir::new("fjall_evict_memtable");
        let store = FjallStateStore::open(&dir, 4 * 1024 * 1024).unwrap();
        let payload = vec![0x5Au8; 4096];
        store
            .write_batch(7, 0, &[(b"k1", Some(payload.as_slice())), (b"k2", Some(payload.as_slice()))])
            .unwrap();
        store.commit_epoch(1).unwrap();

        let reclaimed = store.evict_cold_cache().unwrap();
        assert!(reclaimed > 0, "evict_cold_cache must flush non-zero memtable bytes");
        assert_eq!(store.get(7, 0, b"k1").unwrap(), Some(payload));
    }

    #[test]
    fn fjall_evict_cold_cache_flushes_scratch_memtable() {
        let dir = ScopedTempDir::new("fjall_evict_scratch");
        let store = FjallStateStore::open(&dir, 4 * 1024 * 1024).unwrap();
        let payload = vec![0xA5u8; 8192];
        store.scratch_put(1, b"spill_0", payload.as_slice()).unwrap();
        store.scratch_put(1, b"spill_1", payload.as_slice()).unwrap();

        let reclaimed = store.evict_cold_cache().unwrap();
        assert!(reclaimed > 0, "evict_cold_cache must flush scratch memtable bytes");
        assert_eq!(store.scratch_get(1, b"spill_0").unwrap(), Some(payload));
    }
}
