//! Mode-B undo-log binary codec and staggered catch-up overlay builder shared by `overlay_store`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use deltaring_core::CoreError;

use crate::mode_b::{KvBackend, UndoEntry, MODE_B_HEADER_BYTES};
use crate::overlay_state::{
    decode_undo_key, encode_undo_key, OverlayMap, UndoRecord, META_COMMITTED_EPOCH,
    META_UNDO_BASE_EPOCH, META_UNDO_PREFIX,
};
use crate::snapshot::{snapshot_group_of, SNAPSHOT_GROUPS};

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

/// Persists `snap` + its undo log + pruned older undo logs atomically into `backend`.
pub(crate) fn write_epoch_with_undo<B: KvBackend>(
    backend: &B,
    epoch_id: u64,
    undo_base: u64,
    max_undo_epochs: usize,
    snap: &OverlayMap,
) -> Result<(), CoreError> {
    let key_refs: Vec<&[u8]> = snap.keys().map(|k| k.as_slice()).collect();
    let priors = backend.backend_multi_get(&key_refs)?;
    if priors.len() != key_refs.len() {
        return Err(CoreError::StateStore("backend_multi_get prior count mismatch".into()));
    }
    let undo_entries: Vec<UndoEntry> = snap.keys().cloned().zip(priors).collect();

    let mut existing: Vec<(u64, Vec<u8>)> = backend
        .backend_scan_meta_keys(META_UNDO_PREFIX)?
        .into_iter()
        .map(|k| Ok((decode_undo_key(&k)?, k)))
        .collect::<Result<_, CoreError>>()?;
    existing.sort_by_key(|(ep, _)| *ep);

    let prune_count = (existing.len() + 1).saturating_sub(max_undo_epochs);
    let mut new_undo_base = undo_base;
    let mut pruned_keys: Vec<Vec<u8>> = Vec::with_capacity(prune_count);
    for (ep, raw_k) in existing.into_iter().take(prune_count) {
        new_undo_base = new_undo_base.max(ep);
        pruned_keys.push(raw_k);
    }

    let undo_key = encode_undo_key(epoch_id);
    let undo_val = encode_undo_log(&undo_entries)?;
    let epoch_bytes = epoch_id.to_be_bytes();
    let undo_base_bytes = new_undo_base.to_be_bytes();
    let mut meta_ops: Vec<(&[u8], Option<&[u8]>)> = Vec::with_capacity(pruned_keys.len() + 3);
    for raw_k in &pruned_keys {
        meta_ops.push((raw_k.as_slice(), None));
    }
    meta_ops.push((undo_key.as_slice(), Some(undo_val.as_slice())));
    meta_ops.push((META_COMMITTED_EPOCH, Some(&epoch_bytes)));
    if new_undo_base != undo_base {
        meta_ops.push((META_UNDO_BASE_EPOCH, Some(&undo_base_bytes)));
    }
    let data_ops: Vec<(&[u8], Option<&[u8]>)> =
        snap.iter().map(|(k, v)| (k.as_slice(), v.as_deref())).collect();
    backend.backend_write_atomic(&data_ops, &meta_ops)
}

/// Decodes descending undo logs into a per-group rewound overlay for staggered crash recovery.
pub(crate) fn build_staggered_catchup_overlay(
    undos: Vec<UndoRecord>,
    group_epochs: &[Option<u64>; SNAPSHOT_GROUPS],
) -> Result<OverlayMap, CoreError> {
    let mut staged: OverlayMap = BTreeMap::new();
    for (ep, _, raw_val) in undos {
        for (phys_key, prior_opt) in decode_undo_log(&raw_val)? {
            if phys_key.len() < MODE_B_HEADER_BYTES {
                return Err(CoreError::StateStore(format!(
                    "corrupted undo physical key length: {}",
                    phys_key.len()
                )));
            }
            let vnode = u16::from_be_bytes([phys_key[0], phys_key[1]]);
            let g = snapshot_group_of(vnode);
            if ep > group_epochs[g].unwrap_or(0) {
                staged.insert(phys_key, prior_opt);
            }
        }
    }
    Ok(staged)
}
