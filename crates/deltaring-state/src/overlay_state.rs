//! Internal overlay state, per-frame savepoint undo log, and metadata key/value codecs
//! shared by [`crate::overlay_store::EpochOverlayStore`].

use std::collections::BTreeMap;
use std::ops::Bound;

use deltaring_core::CoreError;

use crate::mode_b::{next_prefix_bound, strip_mode_b_prefix, KvBackend, ScanPage, UndoEntry};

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

/// Uncommitted Mode-B overlay map paired with an optional per-frame savepoint undo log
/// and a pending durability-sync epoch marker.
#[derive(Default)]
pub(crate) struct OverlayState {
    pub(crate) map: OverlayMap,
    savepoint_undo: Option<Vec<SavepointEntry>>,
    pub(crate) pending_sync_epoch: Option<u64>,
}

impl OverlayState {
    /// Inserts a mutation into the overlay, recording its prior entry if a savepoint is active.
    pub(crate) fn insert_with_undo(&mut self, key: Vec<u8>, val: Option<Vec<u8>>) {
        let prev = self.map.insert(key.clone(), val);
        if let Some(ref mut log) = self.savepoint_undo {
            log.push((key, prev));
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

/// Encodes undo entries as `[count_u32_le | (key_len_u32_le, key, has_prior_u8, [val_len, val])*]`.
pub(crate) fn encode_undo_log(entries: &[UndoEntry]) -> Result<Vec<u8>, CoreError> {
    let count = u32::try_from(entries.len())
        .map_err(|_| CoreError::StateStore("undo entry count exceeds u32".into()))?;
    let mut out = Vec::with_capacity(4 + entries.len() * 24);
    out.extend_from_slice(&count.to_le_bytes());
    for (key, prior) in entries {
        let klen = u32::try_from(key.len())
            .map_err(|_| CoreError::StateStore("undo key length exceeds u32".into()))?;
        out.extend_from_slice(&klen.to_le_bytes());
        out.extend_from_slice(key);
        match prior {
            Some(val) => {
                out.push(1);
                let vlen = u32::try_from(val.len())
                    .map_err(|_| CoreError::StateStore("undo value length exceeds u32".into()))?;
                out.extend_from_slice(&vlen.to_le_bytes());
                out.extend_from_slice(val);
            }
            None => out.push(0),
        }
    }
    Ok(out)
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
