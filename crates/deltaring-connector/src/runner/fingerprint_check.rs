//! Framed Key-Delta Codec (`DRKD`) & Epoch Exactness Guards for `TableFingerprintSession`.
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::Read;

use arrow_array::{Array, ArrayRef};
use arrow_row::{RowConverter, SortField};
use deltaring_core::{
    deterministic_hash64, frame_flags, split_valid_and_dlq_with_weights, DeltaBatch,
};

use crate::fingerprint::{StagedKeyDelta, VNodeFingerprintTracker, MAX_FINGERPRINT_BUCKETS};
use crate::fingerprint_canon::{canonical_fingerprint_type, canonicalize_hash_column};
use crate::model::{ConnectorError, RowKind, TableSpec};

pub const FP_MAGIC: [u8; 4] = *b"DRFP";
const FP_HEADER_LEN: usize = 24;
pub const KD_MAGIC: [u8; 4] = *b"DRKD";
pub(crate) const KD_FLAG_OVERWRITE: u8 = 0x01;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedFingerprintFile {
    pub table_epoch: u64,
    pub vnode_count: u32,
    pub buckets: Vec<u64>,
}

pub fn encode_fingerprint_file(
    table_epoch: u64,
    buckets: &[u64],
) -> Result<Vec<u8>, ConnectorError> {
    let count = u32::try_from(buckets.len())
        .map_err(|_| ConnectorError::InvalidInput("vnode_count exceeds u32".into()))?;
    if count == 0 || count > MAX_FINGERPRINT_BUCKETS {
        return Err(ConnectorError::InvalidInput(format!("invalid vnode_count {count}")));
    }
    let mut raw = Vec::with_capacity(buckets.len() * 8);
    for &b in buckets {
        raw.extend_from_slice(&b.to_le_bytes());
    }
    let payload_hash = deterministic_hash64(&raw);
    let compressed = zstd::bulk::compress(&raw, 1)
        .map_err(|e| ConnectorError::Protocol(format!("zstd compress fingerprint: {e}")))?;
    let mut out = Vec::with_capacity(FP_HEADER_LEN + compressed.len());
    out.extend_from_slice(&FP_MAGIC);
    out.extend_from_slice(&table_epoch.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&payload_hash.to_le_bytes());
    out.extend_from_slice(&compressed);
    Ok(out)
}

pub fn decode_fingerprint_file(bytes: &[u8]) -> Result<LoadedFingerprintFile, ConnectorError> {
    if bytes.len() < FP_HEADER_LEN || bytes[0..4] != FP_MAGIC {
        return Err(ConnectorError::Protocol("invalid DRFP fingerprint header".into()));
    }
    let table_epoch = u64::from_le_bytes(bytes[4..12].try_into().expect("8B"));
    let vnode_count = u32::from_le_bytes(bytes[12..16].try_into().expect("4B"));
    let expected_hash = u64::from_le_bytes(bytes[16..24].try_into().expect("8B"));
    if vnode_count == 0 || vnode_count > MAX_FINGERPRINT_BUCKETS {
        return Err(ConnectorError::Protocol(format!("corrupt DRFP vnode_count {vnode_count}")));
    }
    let expected_raw_len = (vnode_count as usize) * 8;
    let mut dec = zstd::stream::read::Decoder::new(&bytes[FP_HEADER_LEN..])
        .map_err(|e| ConnectorError::Protocol(format!("zstd init fingerprint decoder: {e}")))?;
    let mut raw = Vec::with_capacity(expected_raw_len);
    dec.by_ref()
        .take((expected_raw_len as u64) + 1)
        .read_to_end(&mut raw)
        .map_err(|e| ConnectorError::Protocol(format!("zstd decode fingerprint: {e}")))?;
    if raw.len() != expected_raw_len {
        return Err(ConnectorError::Protocol(format!(
            "DRFP raw length {} != expected {expected_raw_len}",
            raw.len()
        )));
    }
    let actual_hash = deterministic_hash64(&raw);
    if actual_hash != expected_hash {
        return Err(ConnectorError::Protocol(format!(
            "DRFP checksum mismatch: expected {expected_hash:#018x}, got {actual_hash:#018x}"
        )));
    }
    let buckets = raw.as_chunks::<8>().0.iter().map(|c| u64::from_le_bytes(*c)).collect();
    Ok(LoadedFingerprintFile { table_epoch, vnode_count, buckets })
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StageEpochOutcome {
    pub(crate) invalidate_checksums: bool,
    pub(crate) invalidate_session: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum KeyedFingerprintDispatch {
    StatelessFallback,
    CompactedOps,
    OrderedOpStream,
}

/// Returns `true` iff every non-empty batch either carries explicit per-row `row_kinds`
/// (causal CDC ordering) or contains solely unit-positive (`+1`) valid rows.
pub(crate) fn is_zset_causally_ordered(
    proj_zsets: &[DeltaBatch],
    row_kinds: &[Option<&[u8]>],
) -> bool {
    for (bi, qb) in proj_zsets.iter().enumerate() {
        if qb.num_rows() <= qb.dlq_count() {
            continue;
        }
        if row_kinds.get(bi).copied().flatten().is_some_and(|ks| ks.len() >= qb.num_rows()) {
            continue;
        }
        let Some(ref ws) = qb.z_weights else { continue; };
        if (0..qb.num_rows()).any(|r| qb.is_row_valid(r) && ws[r] != 1) {
            return false;
        }
    }
    true
}

/// Replays a causally ordered canon-projected [`DeltaBatch`] through a `KeyTracked`
/// [`VNodeFingerprintTracker`], slicing contiguous `w > 0` runs to `observe_keyed_upsert` and
/// contiguous `w < 0` runs to `observe_keyed_delete` (skipping `w == 0`).
pub(crate) fn observe_keyed_zset_ordered(
    tracker: &mut VNodeFingerprintTracker,
    qb: &DeltaBatch,
) -> Result<(), ConnectorError> {
    let (clean, valid_weights, _dlq) =
        split_valid_and_dlq_with_weights(&qb.payload, qb.dlq_mask.as_ref(), qb.z_weights.as_ref())?;
    let rows = clean.num_rows();
    if rows == 0 {
        return Ok(());
    }
    let Some(ws) = valid_weights else {
        return tracker.observe_keyed_upsert(&clean);
    };
    let mut i = 0usize;
    while i < rows {
        let w = ws[i];
        if w == 0 {
            i += 1;
            continue;
        }
        let is_pos = w > 0;
        let start = i;
        i += 1;
        while i < rows && ws[i] != 0 && (ws[i] > 0) == is_pos {
            i += 1;
        }
        let slice = clean.slice(start, i - start);
        if is_pos {
            tracker.observe_keyed_upsert(&slice)?;
        } else {
            tracker.observe_keyed_delete(&slice)?;
        }
    }
    Ok(())
}

fn encode_key_delta_body(delta: &StagedKeyDelta, out: &mut Vec<u8>) {
    out.extend_from_slice(&(delta.len() as u32).to_le_bytes());
    for (vnode, pk, val_opt) in delta {
        out.extend_from_slice(&vnode.to_le_bytes());
        out.extend_from_slice(&(pk.len() as u32).to_le_bytes());
        out.extend_from_slice(pk);
        match val_opt {
            Some(h) => {
                out.push(1);
                out.extend_from_slice(&h.to_le_bytes());
            }
            None => out.push(0),
        }
    }
}

fn decode_key_delta_body(bytes: &[u8]) -> Result<StagedKeyDelta, ConnectorError> {
    if bytes.len() < 4 {
        return Err(ConnectorError::Protocol("truncated staged.delta".into()));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().expect("4B")) as usize;
    let (mut pos, mut out) = (4usize, Vec::with_capacity(count.min(65_536)));
    for _ in 0..count {
        if pos + 6 > bytes.len() {
            return Err(ConnectorError::Protocol("truncated staged.delta entry".into()));
        }
        let vnode = u16::from_le_bytes(bytes[pos..pos + 2].try_into().expect("2B"));
        let klen = u32::from_le_bytes(bytes[pos + 2..pos + 6].try_into().expect("4B")) as usize;
        pos += 6;
        if pos + klen + 1 > bytes.len() {
            return Err(ConnectorError::Protocol("truncated staged.delta key".into()));
        }
        let pk = bytes[pos..pos + klen].to_vec();
        let tag = bytes[pos + klen];
        pos += klen + 1;
        let val = match tag {
            0 => None,
            1 if pos + 8 <= bytes.len() => {
                let h = u64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8B"));
                pos += 8;
                Some(h)
            }
            1 => return Err(ConnectorError::Protocol("truncated staged.delta hash".into())),
            _ => return Err(ConnectorError::Protocol("invalid staged.delta tag".into())),
        };
        out.push((vnode, pk, val));
    }
    Ok(out)
}

/// Encodes `delta` with a `DRKD` framing header (`magic(4) | flags(1) | payload`), setting
/// `flags & 0x01` when this epoch replaces the table (`WriteMode::OverwriteTable`).
pub fn encode_key_delta_framed(delta: &StagedKeyDelta, overwrite: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(9 + delta.len() * 16);
    out.extend_from_slice(&KD_MAGIC);
    out.push(if overwrite { KD_FLAG_OVERWRITE } else { 0 });
    encode_key_delta_body(delta, &mut out);
    out
}

/// Decodes either a `DRKD`-framed delta (`(overwrite, delta)`) or a legacy raw delta file
/// (backward-compatibly returning `(false, delta)`).
pub fn decode_key_delta_framed(bytes: &[u8]) -> Result<(bool, StagedKeyDelta), ConnectorError> {
    if bytes.len() >= 4 && bytes[0..4] == KD_MAGIC {
        if bytes.len() < 9 {
            return Err(ConnectorError::Protocol("truncated DRKD staged.delta".into()));
        }
        let flags = bytes[4];
        if (flags & !KD_FLAG_OVERWRITE) != 0 {
            return Err(ConnectorError::Protocol(format!(
                "unsupported DRKD staged.delta flags {flags:#04x}"
            )));
        }
        let overwrite = (flags & KD_FLAG_OVERWRITE) != 0;
        let delta = decode_key_delta_body(&bytes[5..])?;
        Ok((overwrite, delta))
    } else {
        Ok((false, decode_key_delta_body(bytes)?))
    }
}

pub fn encode_key_delta(delta: &StagedKeyDelta) -> Vec<u8> {
    encode_key_delta_framed(delta, false)
}

pub fn decode_key_delta(bytes: &[u8]) -> Result<StagedKeyDelta, ConnectorError> {
    decode_key_delta_framed(bytes).map(|(_, d)| d)
}

/// Returns `true` when a `StatelessFullImage` (`!key_tracked`) fingerprint session cannot
/// faithfully track this epoch without silent bucket/checksum corruption.
pub(crate) fn stateless_epoch_requires_invalidation(
    proj_zsets: &[DeltaBatch],
    row_kinds: &[Option<&[u8]>],
    canon_spec: &TableSpec,
    emits_full_before_image: bool,
    force_invalidate: bool,
) -> bool {
    if force_invalidate {
        return true;
    }
    let pk_indices: Vec<usize> = canon_spec
        .pk_columns
        .iter()
        .filter_map(|pk| canon_spec.schema.index_of(pk).ok())
        .collect();
    let non_pk_non_null_indices: Vec<usize> = canon_spec
        .schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(i, f)| !pk_indices.contains(i) && !f.is_nullable())
        .map(|(i, _)| i)
        .collect();
    let pk_converter = if !pk_indices.is_empty() {
        let pk_fields: Vec<SortField> = pk_indices
            .iter()
            .map(|&i| SortField::new(canonical_fingerprint_type(canon_spec.schema.field(i))))
            .collect();
        match RowConverter::new(pk_fields) {
            Ok(c) => Some(c),
            Err(_) => return true,
        }
    } else {
        None
    };

    let mut pk_present: HashMap<Vec<u8>, bool> = HashMap::new();
    let mut update_before_rows = 0usize;
    let mut update_after_rows = 0usize;
    for (bi, qb) in proj_zsets.iter().enumerate() {
        let kinds = row_kinds.get(bi).copied().flatten();
        let key_only_flag = (qb.envelope.flags & frame_flags::KEY_ONLY_DELETES) != 0;
        let pk_info = if let Some(ref conv) = pk_converter {
            if qb.num_rows() > 0 {
                let pk_cols: Vec<ArrayRef> = pk_indices
                    .iter()
                    .map(|&i| canonicalize_hash_column(qb.payload.column(i), canon_spec.schema.field(i)))
                    .collect();
                let has_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
                match conv.convert_columns(&pk_cols) {
                    Ok(rows) => Some((pk_cols, has_nulls, rows)),
                    Err(_) => return true,
                }
            } else {
                None
            }
        } else {
            None
        };

        for r in 0..qb.num_rows() {
            if !qb.is_row_valid(r) {
                continue;
            }
            let w = qb.z_weight(r);
            if w == 0 {
                continue;
            }
            let rk = kinds.and_then(|ks| ks.get(r).copied());
            if rk == Some(RowKind::UpdateAfter as u8) {
                update_after_rows += 1;
            }
            if w < 0 {
                if rk == Some(RowKind::UpdateBefore as u8) {
                    update_before_rows += 1;
                }
                if key_only_flag
                    || !emits_full_before_image
                    || (w < -1 && !pk_indices.is_empty())
                    || non_pk_non_null_indices
                        .iter()
                        .any(|&ci| qb.payload.column(ci).is_null(r))
                {
                    return true;
                }
                if let Some((ref pk_cols, has_nulls, ref pk_rows)) = pk_info {
                    if has_nulls && pk_cols.iter().any(|c| c.is_null(r)) {
                        return true;
                    }
                    let pk_key = pk_rows.row(r);
                    if pk_present.get(pk_key.as_ref()) == Some(&false) {
                        return true;
                    }
                    pk_present.insert(pk_key.as_ref().to_vec(), false);
                }
            } else {
                if w > 1
                    || (!emits_full_before_image
                        && matches!(
                            rk,
                            Some(k)
                                if k == RowKind::UpdateBefore as u8
                                    || k == RowKind::UpdateAfter as u8
                                    || k == RowKind::Delete as u8
                        ))
                {
                    return true;
                }
                if let Some((ref pk_cols, has_nulls, ref pk_rows)) = pk_info {
                    if has_nulls && pk_cols.iter().any(|c| c.is_null(r)) {
                        return true;
                    }
                    let pk_key = pk_rows.row(r);
                    if pk_present.get(pk_key.as_ref()) == Some(&true) {
                        return true;
                    }
                    pk_present.insert(pk_key.as_ref().to_vec(), true);
                }
            }
        }
    }
    update_after_rows > update_before_rows
}
