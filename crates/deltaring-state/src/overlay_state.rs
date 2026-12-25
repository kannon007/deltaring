//! Internal overlay state, per-frame savepoint undo log, and metadata key/value codecs
//! shared by [`crate::overlay_store::EpochOverlayStore`].

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use deltaring_core::CoreError;

use crate::mode_b::{
    encode_mode_b_key, encode_scratch_key, next_prefix_bound, strip_mode_b_prefix, KvBackend,
    ScanPage, MODE_B_HEADER_BYTES, SCRATCH_HEADER_BYTES,
};

const STACK_KEY_CAP: usize = 256;

/// Stack-backed physical Mode-B / scratch key avoiding heap allocation for keys `<= 252B`.
pub(crate) struct StackKeyBuf {
    stack: [u8; STACK_KEY_CAP],
    len: usize,
    heap: Vec<u8>,
}

impl StackKeyBuf {
    #[inline]
    pub(crate) fn encode_mode_b(vnode: u16, slot: u16, user_key: &[u8]) -> Self {
        let total = MODE_B_HEADER_BYTES + user_key.len();
        if total <= STACK_KEY_CAP {
            let mut stack = [0u8; STACK_KEY_CAP];
            stack[0..2].copy_from_slice(&vnode.to_be_bytes());
            stack[2..4].copy_from_slice(&slot.to_be_bytes());
            stack[4..total].copy_from_slice(user_key);
            Self { stack, len: total, heap: Vec::new() }
        } else {
            Self { stack: [0u8; STACK_KEY_CAP], len: 0, heap: encode_mode_b_key(vnode, slot, user_key) }
        }
    }

    #[inline]
    pub(crate) fn encode_scratch(ns: u16, user_key: &[u8]) -> Self {
        let total = SCRATCH_HEADER_BYTES + user_key.len();
        if total <= STACK_KEY_CAP {
            let mut stack = [0u8; STACK_KEY_CAP];
            stack[0..2].copy_from_slice(&ns.to_be_bytes());
            stack[2..total].copy_from_slice(user_key);
            Self { stack, len: total, heap: Vec::new() }
        } else {
            Self { stack: [0u8; STACK_KEY_CAP], len: 0, heap: encode_scratch_key(ns, user_key) }
        }
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        if self.heap.is_empty() { &self.stack[..self.len] } else { self.heap.as_slice() }
    }

    #[inline]
    pub(crate) fn into_vec(self) -> Vec<u8> {
        if self.heap.is_empty() { self.stack[..self.len].to_vec() } else { self.heap }
    }
}

pub(crate) const META_COMMITTED_EPOCH: &[u8] = b"__committed_epoch";
pub(crate) const META_UNDO_BASE_EPOCH: &[u8] = b"__undo_base_epoch";
pub(crate) const META_UNDO_PREFIX: &[u8] = b"undo_epoch:";

pub(crate) type OverlayMap = BTreeMap<Vec<u8>, Option<Vec<u8>>>;
pub(crate) type UndoRecord = (u64, Vec<u8>, Vec<u8>);
type SavepointEntry = (Vec<u8>, Option<Option<Vec<u8>>>);

pub(crate) fn encode_undo_key(epoch_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(META_UNDO_PREFIX.len() + 8);
    k.extend_from_slice(META_UNDO_PREFIX);
    k.extend_from_slice(&epoch_id.to_be_bytes());
    k
}

pub(crate) fn decode_undo_key(key: &[u8]) -> Result<u64, CoreError> {
    let suffix = key
        .strip_prefix(META_UNDO_PREFIX)
        .ok_or_else(|| CoreError::StateStore("invalid undo_epoch key prefix".into()))?;
    let bytes: [u8; 8] = suffix.try_into().map_err(|_| {
        CoreError::StateStore(format!(
            "invalid undo_epoch key suffix length: {}",
            suffix.len()
        ))
    })?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn decode_u64_be(label: &str, raw: &[u8]) -> Result<u64, CoreError> {
    let bytes: [u8; 8] = raw.try_into().map_err(|_| {
        CoreError::StateStore(format!(
            "corrupted {label} length: expected 8, got {}",
            raw.len()
        ))
    })?;
    Ok(u64::from_be_bytes(bytes))
}

/// Uncommitted Mode-B overlay map paired with an optional immutable in-flight commit snapshot,
/// per-frame savepoint undo log, and pending durability-sync epoch marker.
#[derive(Default)]
pub(crate) struct OverlayState {
    pub(crate) map: OverlayMap,
    pub(crate) flushing: Option<Arc<OverlayMap>>,
    savepoint_undo: Option<Vec<SavepointEntry>>,
    pub(crate) pending_sync_epoch: Option<u64>,
}

impl OverlayState {
    /// Looks up `key` across active uncommitted mutations first, then any in-flight flush snapshot.
    #[inline]
    pub(crate) fn lookup(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        if let Some(v) = self.map.get(key) {
            return Some(v);
        }
        self.flushing.as_ref().and_then(|fl| fl.get(key))
    }

    /// Snapshots `self.map` into `self.flushing` so `commit_epoch` can release `overlay` write lock
    /// during backend I/O while preserving atomic read visibility.
    pub(crate) fn begin_flush(&mut self) -> Result<(Arc<OverlayMap>, bool), CoreError> {
        if self.savepoint_undo.is_some() {
            return Err(CoreError::StateStore(
                "cannot commit_epoch while a Mode-B savepoint is active".into(),
            ));
        }
        let snap = Arc::new(std::mem::take(&mut self.map));
        self.flushing = Some(Arc::clone(&snap));
        let need_pre_sync = self.pending_sync_epoch.is_some();
        Ok((snap, need_pre_sync))
    }

    /// Restores a failed `begin_flush` snapshot underneath any newer mutations in `self.map`,
    /// preserving any active savepoint and rebasing its first `None` prior entry per restored key.
    pub(crate) fn rollback_flush(&mut self, snap: Arc<OverlayMap>) {
        self.flushing = None;
        if let Some(ref mut log) = self.savepoint_undo {
            let mut seen: BTreeSet<Vec<u8>> = BTreeSet::new();
            for (k, prior) in log.iter_mut() {
                if seen.insert(k.clone()) && prior.is_none() {
                    if let Some(snap_val) = snap.get(k) {
                        *prior = Some(snap_val.clone());
                    }
                }
            }
        }
        if self.map.is_empty() {
            self.map = Arc::try_unwrap(snap).unwrap_or_else(|a| (*a).clone());
        } else {
            for (k, v) in snap.iter() {
                self.map.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    /// Applies `flushing` then active `map` range entries onto a backend prefix scan result.
    pub(crate) fn apply_range_to_merged(
        &self,
        bounds: (Bound<Vec<u8>>, Bound<Vec<u8>>),
        merged: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    ) {
        let apply = |src: &OverlayMap, dst: &mut BTreeMap<Vec<u8>, Vec<u8>>| {
            for (k, v_opt) in src.range(bounds.clone()) {
                match v_opt {
                    Some(v) => { dst.insert(k.clone(), v.clone()); }
                    None => { dst.remove(k); }
                }
            }
        };
        if let Some(ref fl) = self.flushing {
            apply(fl, merged);
        }
        apply(&self.map, merged);
    }

    /// Builds a prefix-scoped merged overlay only when an in-flight flush snapshot is active.
    pub(crate) fn merged_prefix_overlay(&self, phys_prefix: &[u8]) -> Option<OverlayMap> {
        let fl = self.flushing.as_ref()?;
        let bounds = prefix_page_bounds(phys_prefix, None)?;
        let mut out = OverlayMap::new();
        for (k, v) in fl.range(bounds.clone()) {
            out.insert(k.clone(), v.clone());
        }
        for (k, v) in self.map.range(bounds) {
            out.insert(k.clone(), v.clone());
        }
        Some(out)
    }
    /// Inserts a mutation into the overlay, recording its prior entry if a savepoint is active.
    pub(crate) fn insert_with_undo(&mut self, key: Vec<u8>, val: Option<Vec<u8>>) {
        if let Some(ref mut log) = self.savepoint_undo {
            let prev = self.map.insert(key.clone(), val);
            log.push((key, prev));
        } else {
            self.map.insert(key, val);
        }
    }

    /// Starts a per-frame savepoint over the uncommitted overlay.
    pub(crate) fn begin_savepoint(&mut self) -> Result<(), CoreError> {
        if self.savepoint_undo.is_some() {
            return Err(CoreError::StateStore(
                "nested Mode-B savepoint is not supported".into(),
            ));
        }
        self.savepoint_undo = Some(Vec::new());
        Ok(())
    }

    /// Commits the active savepoint, keeping its mutations in the epoch overlay.
    pub(crate) fn commit_savepoint(&mut self) -> Result<(), CoreError> {
        if self.savepoint_undo.take().is_none() {
            return Err(CoreError::StateStore(
                "commit_savepoint called without an active savepoint".into(),
            ));
        }
        Ok(())
    }

    /// Reverts only the mutations recorded since `begin_savepoint` in reverse order.
    pub(crate) fn rollback_savepoint(&mut self) -> Result<(), CoreError> {
        if let Some(log) = self.savepoint_undo.take() {
            for (k, prev) in log.into_iter().rev() {
                match prev {
                    Some(v) => {
                        self.map.insert(k, v);
                    }
                    None => {
                        self.map.remove(&k);
                    }
                }
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn clear_savepoint(&mut self) {
        self.savepoint_undo = None;
    }

    #[inline]
    pub(crate) fn clear_all(&mut self) {
        self.map.clear();
        self.flushing = None;
        self.savepoint_undo = None;
    }
}

pub(crate) type KeyRangeBounds = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// Computes lexicographic `(lower, upper)` bounds for a paginated prefix range scan.
/// Returns `None` when `start_after` is already `>=` the exclusive prefix upper bound.
pub(crate) fn prefix_page_bounds(
    phys_prefix: &[u8],
    start_after_phys: Option<&[u8]>,
) -> Option<KeyRangeBounds> {
    let upper = next_prefix_bound(phys_prefix);
    let lower = match start_after_phys {
        Some(after) if after >= phys_prefix => {
            if upper.as_deref().is_some_and(|u| after >= u) {
                return None;
            }
            Bound::Excluded(after.to_vec())
        }
        _ => Bound::Included(phys_prefix.to_vec()),
    };
    Some((lower, upper.map_or(Bound::Unbounded, Bound::Excluded)))
}

/// Merges paginated backend range reads with uncommitted overlay writes/tombstones in one pass.
pub(crate) fn scan_merged_prefix_page<B: KvBackend>(
    backend: &B,
    overlay_map: &OverlayMap,
    phys_prefix: &[u8],
    start_after_phys: Option<&[u8]>,
    max_items: usize,
    max_bytes: usize,
) -> Result<ScanPage, CoreError> {
    let cap_items = max_items.max(1);
    let cap_bytes = max_bytes.max(1);
    let Some((_, upper_bound)) = prefix_page_bounds(phys_prefix, start_after_phys) else {
        return Ok(ScanPage::default());
    };
    let mut cursor_phys: Option<Vec<u8>> = match start_after_phys {
        Some(a) if a >= phys_prefix => Some(a.to_vec()),
        _ => None,
    };
    let mut out = Vec::new();
    let mut used_bytes = 0usize;
    let mut has_more = false;

    loop {
        let lower_bound = match cursor_phys {
            Some(ref c) => Bound::Excluded(c.clone()),
            None => Bound::Included(phys_prefix.to_vec()),
        };
        let want_items = cap_items.saturating_sub(out.len()).max(1);
        let want_bytes = cap_bytes.saturating_sub(used_bytes).max(1);
        let (disk_batch, disk_has_more) = backend.backend_scan_prefix_page(
            phys_prefix,
            cursor_phys.as_deref(),
            want_items,
            want_bytes,
        )?;
        let disk_end_key = disk_has_more.then(|| disk_batch.last().map(|(k, _)| k.clone())).flatten();
        let mut disk_it = disk_batch.into_iter().peekable();
        let mut ov_it = overlay_map.range((lower_bound, upper_bound.clone())).peekable();
        let mut advanced_any = false;

        loop {
            let take_ov = match (disk_it.peek(), ov_it.peek()) {
                (None, None) => break,
                (Some(_), None) => false,
                (None, Some((ok, _))) => {
                    if disk_end_key.as_deref().is_some_and(|de| ok.as_slice() > de) {
                        break;
                    }
                    true
                }
                (Some((dk, _)), Some((ok, _))) => ok.as_slice() <= dk.as_slice(),
            };
            if take_ov {
                let (ok, ov_val) = ov_it.peek().expect("peeked");
                if let Some(v) = ov_val {
                    let eb = ok.len().saturating_sub(4).saturating_add(v.len());
                    if out.len() >= cap_items
                        || (!out.is_empty() && used_bytes.saturating_add(eb) > cap_bytes)
                    {
                        has_more = true;
                        break;
                    }
                }
                let (ok, ov_val) = ov_it.next().expect("ov");
                if disk_it.peek().is_some_and(|(dk, _)| dk == ok) {
                    let _ = disk_it.next();
                }
                cursor_phys = Some(ok.clone());
                advanced_any = true;
                if let Some(v) = ov_val {
                    let user_k = strip_mode_b_prefix(ok)?.to_vec();
                    used_bytes = used_bytes.saturating_add(user_k.len().saturating_add(v.len()));
                    out.push((user_k, v.clone()));
                }
            } else {
                let (dk, dv) = disk_it.peek().expect("peeked");
                let eb = dk.len().saturating_sub(4).saturating_add(dv.len());
                if out.len() >= cap_items
                    || (!out.is_empty() && used_bytes.saturating_add(eb) > cap_bytes)
                {
                    has_more = true;
                    break;
                }
                let (dk, dv) = disk_it.next().expect("disk");
                cursor_phys = Some(dk.clone());
                advanced_any = true;
                let user_k = strip_mode_b_prefix(&dk)?.to_vec();
                used_bytes = used_bytes.saturating_add(user_k.len().saturating_add(dv.len()));
                out.push((user_k, dv));
            }
        }

        if has_more || !disk_has_more || !advanced_any {
            break;
        }
        if out.len() >= cap_items || used_bytes >= cap_bytes {
            has_more = true;
            break;
        }
    }
    let next_cursor = has_more.then(|| out.last().map(|(k, _)| k.clone())).flatten();
    Ok(ScanPage { items: out, next_cursor })
}
