//! Internal overlay state, per-frame savepoint undo log, and metadata key/value codecs
//! shared by [`crate::overlay_store::EpochOverlayStore`].

use std::collections::BTreeMap;

use deltaring_core::CoreError;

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
