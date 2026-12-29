//! Slot-isolated `Mode B` persistent wide-table state trait, codecs, `KvBackend` abstraction,
//! and deterministic in-memory reference store (`MemStateStore`).
//!
//! Physical key layout: `[vnode_be16 | slot_be16 | user_key]`.

use deltaring_core::CoreError;

pub use crate::mem_store::MemStateStore;
use crate::snapshot::SNAPSHOT_GROUPS;

pub const MODE_B_HEADER_BYTES: usize = 4;
pub const SCRATCH_HEADER_BYTES: usize = 2;
pub const DEFAULT_MAX_UNDO_EPOCHS: usize = 64;
pub(crate) type UndoEntry = (Vec<u8>, Option<Vec<u8>>);
pub type KvPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Returns `true` when adding an item of `entry_bytes` should terminate a bounded scan page.
/// Always permits at least 1 item (`cur_items > 0`) so single large values make forward progress.
#[inline]
pub(crate) fn should_stop_page(
    cur_items: usize,
    cur_bytes: usize,
    entry_bytes: usize,
    cap_items: usize,
    cap_bytes: usize,
) -> bool {
    cur_items >= cap_items
        || (cur_items > 0 && cur_bytes.saturating_add(entry_bytes) > cap_bytes)
}

/// Forwards every `StateStore` method on `$ty` to its inner `EpochOverlayStore` field `$field`.
macro_rules! delegate_state_store {
    ($ty:ty, $field:tt) => {
        impl $crate::mode_b::StateStore for $ty {
            fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, deltaring_core::CoreError> {
                self.$field.get(vnode, slot, key)
            }
            fn multi_get(&self, vnode: u16, slot: u16, keys: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), deltaring_core::CoreError> {
                self.$field.multi_get(vnode, slot, keys, out)
            }
            fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<$crate::mode_b::KvPairs, deltaring_core::CoreError> {
                self.$field.prefix_scan(vnode, slot, prefix)
            }
            fn scan_prefix_page(
                &self, vnode: u16, slot: u16, prefix: &[u8],
                start_after: Option<&[u8]>, max_items: usize, max_bytes: usize,
            ) -> Result<$crate::mode_b::ScanPage, deltaring_core::CoreError> {
                self.$field.scan_prefix_page(vnode, slot, prefix, start_after, max_items, max_bytes)
            }
            fn scratch_put(&self, ns: u16, key: &[u8], val: &[u8]) -> Result<(), deltaring_core::CoreError> {
                self.$field.scratch_put(ns, key, val)
            }
            fn scratch_get(&self, ns: u16, key: &[u8]) -> Result<Option<Vec<u8>>, deltaring_core::CoreError> {
                self.$field.scratch_get(ns, key)
            }
            fn scratch_delete_batch(&self, ns: u16, keys: &[&[u8]]) -> Result<(), deltaring_core::CoreError> {
                self.$field.scratch_delete_batch(ns, keys)
            }
            fn scratch_scan_keys_page(
                &self, ns: u16, prefix: &[u8], start_after: Option<&[u8]>, max_items: usize,
            ) -> Result<$crate::mode_b::KeyPage, deltaring_core::CoreError> {
                self.$field.scratch_scan_keys_page(ns, prefix, start_after, max_items)
            }
            fn write_batch(&self, vnode: u16, slot: u16, mutations: &[(&[u8], Option<&[u8]>)]) -> Result<(), deltaring_core::CoreError> {
                self.$field.write_batch(vnode, slot, mutations)
            }
            fn commit_epoch(&self, epoch_id: u64) -> Result<(), deltaring_core::CoreError> {
                self.$field.commit_epoch(epoch_id)
            }
            fn rollback_uncommitted(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.rollback_uncommitted()
            }
            fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), deltaring_core::CoreError> {
                self.$field.recover_to_epoch(target_epoch)
            }
            fn committed_epoch(&self) -> Result<u64, deltaring_core::CoreError> {
                self.$field.committed_epoch()
            }
            fn evict_cold_cache(&self) -> Result<u64, deltaring_core::CoreError> {
                self.$field.evict_cold_cache()
            }
            fn prepare_staggered_catchup(&self, target_epoch: u64, group_epochs: &[Option<u64>; $crate::snapshot::SNAPSHOT_GROUPS]) -> Result<(), deltaring_core::CoreError> {
                self.$field.prepare_staggered_catchup(target_epoch, group_epochs)
            }
            fn finish_staggered_catchup(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.finish_staggered_catchup()
            }
            fn begin_savepoint(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.begin_savepoint()
            }
            fn commit_savepoint(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.commit_savepoint()
            }
            fn rollback_savepoint(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.rollback_savepoint()
            }
            fn flush_durable(&self) -> Result<(), deltaring_core::CoreError> {
                self.$field.flush_durable()
            }
        }
    };
}
pub(crate) use delegate_state_store;

/// Bounded page returned by [`StateStore::scan_prefix_page`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanPage {
    pub items: KvPairs,
    pub next_cursor: Option<Vec<u8>>,
}

/// Bounded key-only page returned by [`StateStore::scratch_scan_keys_page`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyPage {
    pub keys: Vec<Vec<u8>>,
    pub next_cursor: Option<Vec<u8>>,
}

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
    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError>;

    /// Paginated prefix scan bounded by both `max_items` and `max_bytes` (returns at least 1
    /// matching item when available so single large values always make forward progress).
    fn scan_prefix_page(
        &self,
        vnode: u16,
        slot: u16,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<ScanPage, CoreError> {
        let cap_items = max_items.max(1);
        let cap_bytes = max_bytes.max(1);
        let mut items = Vec::new();
        let mut bytes = 0usize;
        let mut has_more = false;
        for (k, v) in self.prefix_scan(vnode, slot, prefix)? {
            if start_after.is_some_and(|a| k.as_slice() <= a) {
                continue;
            }
            let entry_bytes = k.len().saturating_add(v.len());
            if should_stop_page(items.len(), bytes, entry_bytes, cap_items, cap_bytes) {
                has_more = true;
                break;
            }
            bytes = bytes.saturating_add(entry_bytes);
            items.push((k, v));
        }
        let next_cursor = has_more.then(|| items.last().map(|(k, _)| k.clone())).flatten();
        Ok(ScanPage { items, next_cursor })
    }

    /// Writes a crash-discarded scratch entry bypassing epoch overlay and undo logs.
    fn scratch_put(&self, ns: u16, key: &[u8], val: &[u8]) -> Result<(), CoreError> {
        self.write_batch(0, ns, &[(key, Some(val))])
    }

    /// Reads a scratch entry written via [`Self::scratch_put`].
    fn scratch_get(&self, ns: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.get(0, ns, key)
    }

    /// Deletes a batch of scratch keys bypassing epoch overlay and undo logs.
    fn scratch_delete_batch(&self, ns: u16, keys: &[&[u8]]) -> Result<(), CoreError> {
        let ops: Vec<(&[u8], Option<&[u8]>)> = keys.iter().map(|&k| (k, None)).collect();
        self.write_batch(0, ns, &ops)
    }

    /// Key-only paginated scan over scratch namespace `ns` (never materializes large values).
    fn scratch_scan_keys_page(
        &self,
        ns: u16,
        prefix: &[u8],
        start_after: Option<&[u8]>,
        max_items: usize,
    ) -> Result<KeyPage, CoreError> {
        let page = self.scan_prefix_page(0, ns, prefix, start_after, max_items.max(1), usize::MAX)?;
        Ok(KeyPage {
            keys: page.items.into_iter().map(|(k, _)| k).collect(),
            next_cursor: page.next_cursor,
        })
    }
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

    fn backend_scan_prefix_page(
        &self,
        phys_prefix: &[u8],
        start_after_phys: Option<&[u8]>,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<(KvPairs, bool), CoreError>;

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError>;

    fn backend_get_meta(&self, meta_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError>;
    fn backend_scan_meta_prefix(&self, meta_prefix: &[u8]) -> Result<KvPairs, CoreError>;
    fn backend_scan_meta_keys(&self, meta_prefix: &[u8]) -> Result<Vec<Vec<u8>>, CoreError>;
    fn backend_scratch_put(&self, phys_key: &[u8], val: &[u8]) -> Result<(), CoreError>;
    fn backend_scratch_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError>;
    fn backend_scratch_delete_batch(&self, phys_keys: &[&[u8]]) -> Result<(), CoreError>;
    fn backend_scratch_scan_keys_page(
        &self,
        phys_prefix: &[u8],
        start_after_phys: Option<&[u8]>,
        max_items: usize,
    ) -> Result<(Vec<Vec<u8>>, bool), CoreError>;
    fn backend_evict_cache(&self) -> Result<u64, CoreError>;
    fn backend_sync(&self) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Encodes a physical scratch key: `[ns_be16 | user_key]`.
#[inline]
pub fn encode_scratch_key(ns: u16, user_key: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(SCRATCH_HEADER_BYTES + user_key.len());
    buf.extend_from_slice(&ns.to_be_bytes());
    buf.extend_from_slice(user_key);
    buf
}

/// Strips the 2-byte `[ns_be16]` prefix from a physical scratch key.
#[inline]
pub fn strip_scratch_prefix(physical_key: &[u8]) -> Result<&[u8], CoreError> {
    if physical_key.len() < SCRATCH_HEADER_BYTES {
        return Err(CoreError::StateStore(format!(
            "physical scratch key shorter than 2-byte header: {} bytes",
            physical_key.len()
        )));
    }
    Ok(&physical_key[SCRATCH_HEADER_BYTES..])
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
