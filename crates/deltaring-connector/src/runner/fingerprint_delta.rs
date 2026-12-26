//! Epoch-Atomic Sparse Bucket-Delta Persistence (`DRFD`) & Reconcile/Readonly Replay
//! for `TableFingerprintSession`.
//!
//! Binary layout (36B header + `12B * entry_count` sorted `(vnode_idx: u32 LE, new_val: u64 LE)`):
//! `[magic b"DRFD"(4) | base_epoch: u64 LE(8) | table_epoch: u64 LE(8) | vnode_count: u32 LE(4) | entry_count: u32 LE(4) | payload_hash64: u64 LE(8) | entries]`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use deltaring_core::DeterministicHasher64;
use deltaring_state::{sync_parent_dir, StateStore};

use crate::fingerprint::{
    encode_tracked_key, with_store_commit_lock_result, StagedKeyDelta, FINGERPRINT_OPERATOR_ID,
    MAX_FINGERPRINT_BUCKETS,
};
use crate::model::ConnectorError;
use crate::runner::fingerprint_check::{
    decode_fingerprint_file, decode_key_delta_framed, LoadedFingerprintFile,
};
use crate::runner::fingerprint_io::{
    fingerprint_delta_path, fingerprint_file_path, fingerprint_staged_path,
};
use crate::runner::reconcile_fp_sync::purge_table_fingerprint_keys;

pub const FP_DELTA_MAGIC: [u8; 4] = *b"DRFD";
const FP_DELTA_HEADER_LEN: usize = 36;

/// Minimum vnode count for sparse `DRFD` delta persistence (tiny <= 64-bucket tables stay full `DRFP`).
pub(crate) const SPARSE_MIN_VNODE_COUNT: u32 = 256;
/// Compact accumulated sparse `DRFD` deltas back into full `t{ord}.bin` every N epochs.
pub(crate) const SPARSE_COMPACT_EPOCHS: u32 = 64;
/// Hard ceiling on sparse delta entries before triggering full `DRFP` compaction.
pub(crate) const SPARSE_MAX_DIRTY_BUCKETS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedBucketDelta {
    pub base_epoch: u64,
    pub table_epoch: u64,
    pub vnode_count: u32,
    pub entries: BTreeMap<u32, u64>,
}

pub(crate) struct ReconciledFingerprintState {
    pub(crate) loaded: Option<LoadedFingerprintFile>,
    pub(crate) base_epoch: u64,
    pub(crate) accumulated_dirty: BTreeMap<u32, u64>,
    pub(crate) pending_delta_epochs: u32,
}

pub fn fingerprint_bucket_delta_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.delta.bin"))
}

pub fn is_bucket_delta_bytes(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[0..4] == FP_DELTA_MAGIC
}

pub fn encode_bucket_delta(
    base_epoch: u64,
    table_epoch: u64,
    vnode_count: u32,
    entries: &BTreeMap<u32, u64>,
) -> Result<Vec<u8>, ConnectorError> {
    if vnode_count == 0 || vnode_count > MAX_FINGERPRINT_BUCKETS {
        return Err(ConnectorError::InvalidInput(format!("invalid DRFD vnode_count {vnode_count}")));
    }
    let count = u32::try_from(entries.len())
        .map_err(|_| ConnectorError::InvalidInput("DRFD entry_count exceeds u32".into()))?;
    let mut out = Vec::with_capacity(FP_DELTA_HEADER_LEN + entries.len() * 12);
    out.extend_from_slice(&FP_DELTA_MAGIC);
    out.extend_from_slice(&base_epoch.to_le_bytes());
    out.extend_from_slice(&table_epoch.to_le_bytes());
    out.extend_from_slice(&vnode_count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes());
    for (&vnode_idx, &new_val) in entries {
        if vnode_idx >= vnode_count {
            return Err(ConnectorError::InvalidInput(format!(
                "DRFD vnode_idx {vnode_idx} >= vnode_count {vnode_count}"
            )));
        }
        out.extend_from_slice(&vnode_idx.to_le_bytes());
        out.extend_from_slice(&new_val.to_le_bytes());
    }
    let mut h = DeterministicHasher64::new();
    h.update(&out[0..28]);
    h.update(&out[FP_DELTA_HEADER_LEN..]);
    out[28..36].copy_from_slice(&h.finish().to_le_bytes());
    Ok(out)
}

pub fn decode_bucket_delta(bytes: &[u8]) -> Result<LoadedBucketDelta, ConnectorError> {
    if bytes.len() < FP_DELTA_HEADER_LEN || bytes[0..4] != FP_DELTA_MAGIC {
        return Err(ConnectorError::Protocol("invalid DRFD bucket delta header".into()));
    }
    let base_epoch = u64::from_le_bytes(bytes[4..12].try_into().expect("8B"));
    let table_epoch = u64::from_le_bytes(bytes[12..20].try_into().expect("8B"));
    let vnode_count = u32::from_le_bytes(bytes[20..24].try_into().expect("4B"));
    let entry_count = u32::from_le_bytes(bytes[24..28].try_into().expect("4B")) as usize;
    let expected_hash = u64::from_le_bytes(bytes[28..36].try_into().expect("8B"));
    if vnode_count == 0 || vnode_count > MAX_FINGERPRINT_BUCKETS {
        return Err(ConnectorError::Protocol(format!("corrupt DRFD vnode_count {vnode_count}")));
    }
    let expected_len = FP_DELTA_HEADER_LEN
        .checked_add(entry_count.checked_mul(12).ok_or_else(|| ConnectorError::Protocol("DRFD size overflow".into()))?)
        .ok_or_else(|| ConnectorError::Protocol("DRFD size overflow".into()))?;
    if bytes.len() != expected_len {
        return Err(ConnectorError::Protocol(format!(
            "DRFD length {} != expected {expected_len}", bytes.len()
        )));
    }
    let mut h = DeterministicHasher64::new();
    h.update(&bytes[0..28]);
    h.update(&bytes[FP_DELTA_HEADER_LEN..]);
    let actual_hash = h.finish();
    if actual_hash != expected_hash {
        return Err(ConnectorError::Protocol(format!(
            "DRFD checksum mismatch: expected {expected_hash:#018x}, got {actual_hash:#018x}"
        )));
    }
    let mut entries = BTreeMap::new();
    let mut pos = FP_DELTA_HEADER_LEN;
    for _ in 0..entry_count {
        let vnode_idx = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B"));
        let new_val = u64::from_le_bytes(bytes[pos + 4..pos + 12].try_into().expect("8B"));
        pos += 12;
        if vnode_idx >= vnode_count {
            return Err(ConnectorError::Protocol(format!(
                "corrupt DRFD vnode_idx {vnode_idx} >= vnode_count {vnode_count}"
            )));
        }
        entries.insert(vnode_idx, new_val);
    }
    Ok(LoadedBucketDelta { base_epoch, table_epoch, vnode_count, entries })
}

pub(crate) fn apply_bucket_delta(
    base: &LoadedFingerprintFile,
    delta: &LoadedBucketDelta,
) -> Option<LoadedFingerprintFile> {
    if delta.base_epoch != base.table_epoch
        || delta.vnode_count != base.vnode_count
        || delta.table_epoch < base.table_epoch
    {
        return None;
    }
    let mut buckets = base.buckets.clone();
    for (&idx, &val) in &delta.entries {
        *buckets.get_mut(idx as usize)? = val;
    }
    Some(LoadedFingerprintFile {
        table_epoch: delta.table_epoch,
        vnode_count: base.vnode_count,
        buckets,
    })
}

fn read_base_optional(live_p: &Path) -> Result<Option<LoadedFingerprintFile>, ConnectorError> {
    match fs::read(live_p) {
        Ok(bytes) => Ok(Some(decode_fingerprint_file(&bytes)?)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ConnectorError::Io(e)),
    }
}

/// Read-only fingerprint loader for non-repair `reconcile`: NEVER renames, unlinks, or opens Fjall,
/// deterministically replaying either full `DRFP` or sparse `DRFD` (staged or live delta).
pub fn read_fingerprint_file_readonly(
    ckpt_dir: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
) -> Result<Option<LoadedFingerprintFile>, ConnectorError> {
    let base_opt = read_base_optional(&fingerprint_file_path(ckpt_dir, table_ord))?;
    if let Ok(raw) = fs::read(fingerprint_staged_path(ckpt_dir, table_ord)) {
        if is_bucket_delta_bytes(&raw) {
            if let (Some(ref base), Ok(delta)) = (&base_opt, decode_bucket_delta(&raw)) {
                if delta.table_epoch == expected_table_epoch {
                    if let Some(applied) = apply_bucket_delta(base, &delta) {
                        return Ok(Some(applied));
                    }
                }
            }
        } else if let Ok(staged) = decode_fingerprint_file(&raw) {
            if staged.table_epoch == expected_table_epoch {
                return Ok(Some(staged));
            }
        }
    }
    if let Some(ref base) = base_opt {
        if let Ok(raw_delta) = fs::read(fingerprint_bucket_delta_path(ckpt_dir, table_ord)) {
            if let Ok(delta) = decode_bucket_delta(&raw_delta) {
                if delta.base_epoch == base.table_epoch && delta.table_epoch > base.table_epoch {
                    if let Some(applied) = apply_bucket_delta(base, &delta) {
                        return Ok(Some(applied));
                    }
                }
            }
        }
    }
    Ok(base_opt)
}

fn replay_key_delta_if_present(
    delta_p: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
    vnode_count: u32,
    key_store: Option<&dyn StateStore>,
) -> Result<(), ConnectorError> {
    if !delta_p.exists() {
        return Ok(());
    }
    let Some(store) = key_store else {
        return Err(ConnectorError::PreflightRejected(format!(
            "cannot promote staged key-tracked fingerprint t{table_ord} at epoch {expected_table_epoch} without open Fjall key_store"
        )));
    };
    let dbytes = fs::read(delta_p)?;
    let (overwrite, delta) = decode_key_delta_framed(&dbytes)?;
    if overwrite {
        let _ = purge_table_fingerprint_keys(store, table_ord, vnode_count)?;
    }
    apply_delta_to_store(store, table_ord, &delta)?;
    let _ = fs::remove_file(delta_p);
    Ok(())
}

/// Reconciles any crash-interrupted `.staged.bin` (`DRFP` or `DRFD`) / `.staged.delta` (`DRKD`)
/// against `expected_table_epoch` from `sync_manifest.json` and returns the full reloaded state.
pub(crate) fn reconcile_staged_fingerprint_state(
    ckpt_dir: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
    key_store: Option<&dyn StateStore>,
) -> Result<ReconciledFingerprintState, ConnectorError> {
    let staged_p = fingerprint_staged_path(ckpt_dir, table_ord);
    let kd_p = fingerprint_delta_path(ckpt_dir, table_ord);
    let live_p = fingerprint_file_path(ckpt_dir, table_ord);
    let bdelta_p = fingerprint_bucket_delta_path(ckpt_dir, table_ord);

    if staged_p.exists() {
        let raw = fs::read(&staged_p)?;
        if is_bucket_delta_bytes(&raw) {
            let base_opt = read_base_optional(&live_p)?;
            match (base_opt, decode_bucket_delta(&raw)) {
                (Some(ref base), Ok(delta))
                    if delta.table_epoch == expected_table_epoch
                        && delta.base_epoch == base.table_epoch
                        && delta.vnode_count == base.vnode_count =>
                {
                    replay_key_delta_if_present(&kd_p, table_ord, expected_table_epoch, delta.vnode_count, key_store)?;
                    fs::rename(&staged_p, &bdelta_p)?;
                    sync_parent_dir(&bdelta_p)?;
                }
                _ => {
                    let _ = fs::remove_file(&staged_p);
                    let _ = fs::remove_file(&kd_p);
                }
            }
        } else {
            match decode_fingerprint_file(&raw) {
                Ok(staged) if staged.table_epoch == expected_table_epoch => {
                    replay_key_delta_if_present(&kd_p, table_ord, expected_table_epoch, staged.vnode_count, key_store)?;
                    fs::rename(&staged_p, &live_p)?;
                    sync_parent_dir(&live_p)?;
                    let _ = fs::remove_file(&bdelta_p);
                }
                _ => {
                    let _ = fs::remove_file(&staged_p);
                    let _ = fs::remove_file(&kd_p);
                }
            }
        }
    } else if kd_p.exists() {
        let _ = fs::remove_file(&kd_p);
    }

    let Some(base) = read_base_optional(&live_p)? else {
        if bdelta_p.exists() { let _ = fs::remove_file(&bdelta_p); }
        return Ok(ReconciledFingerprintState {
            loaded: None, base_epoch: 0, accumulated_dirty: BTreeMap::new(), pending_delta_epochs: 0,
        });
    };
    if bdelta_p.exists() {
        let raw_d = fs::read(&bdelta_p)?;
        match decode_bucket_delta(&raw_d) {
            Ok(delta) if delta.base_epoch == base.table_epoch && delta.vnode_count == base.vnode_count && delta.table_epoch > base.table_epoch => {
                if let Some(applied) = apply_bucket_delta(&base, &delta) {
                    let ep_diff = delta.table_epoch.saturating_sub(base.table_epoch).min(u64::from(u32::MAX)) as u32;
                    return Ok(ReconciledFingerprintState {
                        loaded: Some(applied),
                        base_epoch: base.table_epoch,
                        accumulated_dirty: delta.entries,
                        pending_delta_epochs: ep_diff,
                    });
                }
            }
            _ => {
                let _ = fs::remove_file(&bdelta_p);
            }
        }
    }
    let base_ep = base.table_epoch;
    Ok(ReconciledFingerprintState {
        loaded: Some(base), base_epoch: base_ep, accumulated_dirty: BTreeMap::new(), pending_delta_epochs: 0,
    })
}

pub fn reconcile_staged_fingerprint_file(
    ckpt_dir: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
    key_store: Option<&dyn StateStore>,
) -> Result<Option<LoadedFingerprintFile>, ConnectorError> {
    Ok(reconcile_staged_fingerprint_state(ckpt_dir, table_ord, expected_table_epoch, key_store)?.loaded)
}

fn apply_delta_to_store(
    store: &dyn StateStore,
    table_ord: u32,
    delta: &StagedKeyDelta,
) -> Result<(), ConnectorError> {
    if delta.is_empty() { return Ok(()); }
    with_store_commit_lock_result(store, || -> Result<(), ConnectorError> {
        for (vnode, pk, val_opt) in delta {
            let phys = encode_tracked_key(Some(table_ord), pk);
            match val_opt {
                Some(h) => store.write_batch(*vnode, FINGERPRINT_OPERATOR_ID, &[(&phys, Some(&h.to_le_bytes()))])?,
                None => store.write_batch(*vnode, FINGERPRINT_OPERATOR_ID, &[(&phys, None)])?,
            }
        }
        let next_ep = store.committed_epoch()?.saturating_add(1);
        store.commit_epoch(next_ep)?;
        store.flush_durable()?;
        Ok(())
    })
}
