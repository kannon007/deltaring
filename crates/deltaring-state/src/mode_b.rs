//! Slot-isolated `Mode B` persistent wide-table state trait, codecs, `KvBackend` abstraction,
//! and deterministic in-memory reference store (`MemStateStore`).
//!
//! Physical key layout: `[vnode_be16 | slot_be16 | user_key]`.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use deltaring_core::CoreError;

use crate::overlay_store::EpochOverlayStore;
use crate::snapshot::SNAPSHOT_GROUPS;

pub const MODE_B_HEADER_BYTES: usize = 4;
pub const DEFAULT_MAX_UNDO_EPOCHS: usize = 64;
pub(crate) type UndoEntry = (Vec<u8>, Option<Vec<u8>>);
pub(crate) type KvPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Fallible, `(vnode, slot)`-isolated `Mode B` persistent wide-table state interface.
pub trait StateStore: Send + Sync + 'static {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError>;
    fn multi_get(
        &self,
        vnode: u16,
        slot: u16,
        keys: &[&[u8]],
        out: &mut Vec<Option<Vec<u8>>>,
    ) -> Result<(), CoreError>;
    #[allow(clippy::type_complexity)]
    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError>;
    fn write_batch(
        &self,
        vnode: u16,
        slot: u16,
        mutations: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError>;
    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError>;
    fn rollback_uncommitted(&self) -> Result<(), CoreError>;
    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError>;
    fn committed_epoch(&self) -> Result<u64, CoreError>;
    fn evict_cold_cache(&self) -> Result<u64, CoreError>;

    /// Prepares per-group Mode-B state for staggered 32-group catch-up replay up to `target_epoch`.
    fn prepare_staggered_catchup(
        &self,
        target_epoch: u64,
        _group_epochs: &[Option<u64>; SNAPSHOT_GROUPS],
    ) -> Result<(), CoreError> {
        self.recover_to_epoch(target_epoch)
    }

    /// Verifies that catch-up replay converged byte-for-byte with committed Mode-B state and clears overlay.
    fn finish_staggered_catchup(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Begins a per-frame savepoint over uncommitted Mode-B overlay mutations.
    fn begin_savepoint(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Commits the active per-frame savepoint into the current epoch's uncommitted overlay.
    fn commit_savepoint(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Rolls back uncommitted overlay mutations recorded since the active savepoint.
    fn rollback_savepoint(&self) -> Result<(), CoreError> {
        Ok(())
    }

    /// Flushes any pending backend durability sync (`fsync` / object-store flush).
    fn flush_durable(&self) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Internal key-value backend trait shared by all [`EpochOverlayStore`] implementations.
pub(crate) trait KvBackend: Send + Sync + 'static {
    fn backend_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError>;

    fn backend_multi_get(&self, phys_keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, CoreError> {
        let mut out = Vec::with_capacity(phys_keys.len());
        for &key in phys_keys {
            out.push(self.backend_get(key)?);
        }
        Ok(out)
    }

    fn backend_scan_prefix(&self, phys_prefix: &[u8]) -> Result<KvPairs, CoreError>;

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError>;

    fn backend_get_meta(&self, meta_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError>;
    fn backend_scan_meta_prefix(&self, meta_prefix: &[u8]) -> Result<KvPairs, CoreError>;
    fn backend_evict_cache(&self) -> Result<u64, CoreError>;
    fn backend_sync(&self) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Encodes a physical Mode-B key: `[vnode_be16 | slot_be16 | user_key]`.
#[inline]
pub fn encode_mode_b_key(vnode: u16, slot: u16, user_key: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(MODE_B_HEADER_BYTES + user_key.len());
    buf.extend_from_slice(&vnode.to_be_bytes());
    buf.extend_from_slice(&slot.to_be_bytes());
    buf.extend_from_slice(user_key);
    buf
}

/// Encodes a physical Mode-B scan prefix: `[vnode_be16 | slot_be16 | prefix]`.
#[inline]
pub fn encode_mode_b_prefix(vnode: u16, slot: u16, prefix: &[u8]) -> Vec<u8> {
    encode_mode_b_key(vnode, slot, prefix)
}

/// Strips the 4-byte `[vnode_be16 | slot_be16]` prefix from a physical key.
#[inline]
pub fn strip_mode_b_prefix(physical_key: &[u8]) -> Result<&[u8], CoreError> {
    if physical_key.len() < MODE_B_HEADER_BYTES {
        return Err(CoreError::StateStore(format!(
            "physical mode-b key shorter than 4-byte header: {} bytes",
            physical_key.len()
        )));
    }
    Ok(&physical_key[MODE_B_HEADER_BYTES..])
}

/// Computes the exclusive lexicographical upper bound for a prefix range scan.
pub fn next_prefix_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let pos = prefix.iter().rposition(|&b| b < u8::MAX)?;
    let mut upper = prefix[..=pos].to_vec();
    upper[pos] += 1;
    Some(upper)
}

/// Encodes undo entries as `[count_u32_le | (key_len_u32_le, key, has_prior_u8, [val_len, val])*]`.
pub(crate) fn encode_undo_log(entries: &[UndoEntry]) -> Vec<u8> {
    let count = u32::try_from(entries.len()).expect("undo entry count fits in u32");
    let mut out = Vec::with_capacity(4 + entries.len() * 24);
    out.extend_from_slice(&count.to_le_bytes());
    for (key, prior) in entries {
        let klen = u32::try_from(key.len()).expect("undo key length fits in u32");
        out.extend_from_slice(&klen.to_le_bytes());
        out.extend_from_slice(key);
        match prior {
            Some(val) => {
                out.push(1);
                let vlen = u32::try_from(val.len()).expect("undo value length fits in u32");
                out.extend_from_slice(&vlen.to_le_bytes());
                out.extend_from_slice(val);
            }
            None => out.push(0),
        }
    }
    out
}

/// Decodes an undo log produced by [`encode_undo_log`].
pub(crate) fn decode_undo_log(bytes: &[u8]) -> Result<Vec<UndoEntry>, CoreError> {
    let read_u32 = |pos: &mut usize| -> Result<usize, CoreError> {
        let end = pos
            .checked_add(4)
            .ok_or_else(|| CoreError::StateStore("undo offset overflow".into()))?;
        let s = bytes
            .get(*pos..end)
            .ok_or_else(|| CoreError::StateStore("truncated undo header".into()))?;
        *pos = end;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]) as usize)
    };
    let read_slice = |pos: &mut usize, len: usize| -> Result<Vec<u8>, CoreError> {
        let end = pos
            .checked_add(len)
            .ok_or_else(|| CoreError::StateStore("undo slice overflow".into()))?;
        let s = bytes
            .get(*pos..end)
            .ok_or_else(|| CoreError::StateStore("truncated undo payload".into()))?;
        *pos = end;
        Ok(s.to_vec())
    };
    let mut pos = 0usize;
    let count = read_u32(&mut pos)?;
    let mut out = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let klen = read_u32(&mut pos)?;
        let key = read_slice(&mut pos, klen)?;
        let tag = *bytes
            .get(pos)
            .ok_or_else(|| CoreError::StateStore("truncated undo tag".into()))?;
        pos += 1;
        let prior = match tag {
            0 => None,
            1 => {
                let vlen = read_u32(&mut pos)?;
                Some(read_slice(&mut pos, vlen)?)
            }
            other => return Err(CoreError::StateStore(format!("invalid undo tag: {other}"))),
        };
        out.push((key, prior));
    }
    if pos != bytes.len() {
        return Err(CoreError::StateStore(format!(
            "trailing undo bytes: {pos}/{}",
            bytes.len()
        )));
    }
    Ok(out)
}

#[derive(Default)]
struct MemData {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    meta: BTreeMap<Vec<u8>, Vec<u8>>,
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

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError> {
        let mut guard = self.write_lock()?;
        for &(k, v_opt) in meta_ops {
            match v_opt {
                Some(v) => { guard.meta.insert(k.to_vec(), v.to_vec()); }
                None => { guard.meta.remove(k); }
            }
        }
        for &(k, v_opt) in data_ops {
            match v_opt {
                Some(v) => { guard.data.insert(k.to_vec(), v.to_vec()); }
                None => { guard.data.remove(k); }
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

    fn backend_evict_cache(&self) -> Result<u64, CoreError> {
        Ok(0)
    }
}

/// Deterministic in-memory `StateStore` backed by `EpochOverlayStore<MemBackend>`.
pub struct MemStateStore(EpochOverlayStore<MemBackend>);

impl Default for MemStateStore {
    fn default() -> Self { Self::new() }
}

impl MemStateStore {
    pub fn new() -> Self { Self::with_max_undo_epochs(DEFAULT_MAX_UNDO_EPOCHS) }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolates_vnode_and_slot_and_enforces_epoch_and_undo_floor() {
        let store = MemStateStore::with_max_undo_epochs(2);
        store.write_batch(1, 0, &[(b"k", Some(b"v1_s0"))]).unwrap();
        store.write_batch(1, 1, &[(b"k", Some(b"v1_s1"))]).unwrap();
        store.write_batch(2, 0, &[(b"k", Some(b"v2_s0"))]).unwrap();
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"v1_s0".to_vec()));
        assert_eq!(store.get(1, 1, b"k").unwrap(), Some(b"v1_s1".to_vec()));
        assert_eq!(store.get(2, 0, b"k").unwrap(), Some(b"v2_s0".to_vec()));
        store.commit_epoch(1).unwrap();

        store.commit_epoch(1).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"dup"))]).unwrap();
        assert!(matches!(store.commit_epoch(1), Err(CoreError::StateStore(_))));
        store.rollback_uncommitted().unwrap();
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"v1_s0".to_vec()));

        store.write_batch(1, 0, &[(b"k", Some(b"e2"))]).unwrap();
        store.commit_epoch(2).unwrap();
        store.write_batch(1, 0, &[(b"k", Some(b"e3"))]).unwrap();
        store.commit_epoch(3).unwrap();

        assert!(matches!(store.recover_to_epoch(0), Err(CoreError::StateStore(_))));
        store.recover_to_epoch(1).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(1, 0, b"k").unwrap(), Some(b"v1_s0".to_vec()));
    }

    #[test]
    fn next_prefix_bound_and_prefix_scan_isolate_0xff_suffixes_and_slots() {
        assert_eq!(next_prefix_bound(b""), None);
        assert_eq!(next_prefix_bound(b"\xff\xff"), None);
        assert_eq!(next_prefix_bound(b"\x01\xff"), Some(vec![0x02]));
        assert_eq!(next_prefix_bound(b"\x00\x01\x00\x00\xff"), Some(vec![0x00, 0x01, 0x00, 0x01]));

        let store = MemStateStore::new();
        store
            .write_batch(
                1,
                0,
                &[
                    (b"\x01\xff", Some(b"match_exact")),
                    (b"\x01\xff\x00", Some(b"match_child")),
                    (b"\x02", Some(b"shorter_sibling")),
                    (b"\xff", Some(b"ff_exact")),
                    (b"\xff\x01", Some(b"ff_child")),
                ],
            )
            .unwrap();
        store
            .write_batch(1, 1, &[(b"", Some(b"slot1_empty")), (b"\x00", Some(b"slot1_zero"))])
            .unwrap();
        store.commit_epoch(1).unwrap();

        store
            .write_batch(
                1,
                0,
                &[
                    (b"\x01\xff\x02", Some(b"overlay_match")),
                    (b"\x02", Some(b"overlay_sibling")),
                ],
            )
            .unwrap();
        store.write_batch(1, 1, &[(b"", Some(b"overlay_slot1_empty"))]).unwrap();

        let scan_01ff = store.prefix_scan(1, 0, b"\x01\xff").unwrap();
        let keys_01ff: Vec<&[u8]> = scan_01ff.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys_01ff, vec![&b"\x01\xff"[..], &b"\x01\xff\x00"[..], &b"\x01\xff\x02"[..]]);

        let scan_ff = store.prefix_scan(1, 0, b"\xff").unwrap();
        let keys_ff: Vec<&[u8]> = scan_ff.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys_ff, vec![&b"\xff"[..], &b"\xff\x01"[..]]);
    }
}
