//! Crash-Atomic 2-Step Staged `65,536`-Bucket Zstd Fingerprint Persistence (`fingerprints/t{ord}.bin`)
//! & Exact `1e6` Fixed-Point Numeric / `Decimal128` Column Checksums (`C1`).
//!
//! Binary layout (24B header + Zstd compressed `[u64 LE; vnode_count]`):
//! `[magic b"DRFP"(4) | table_epoch: u64 LE(8) | vnode_count: u32 LE(4) | payload_hash64: u64 LE(8) | zstd]`

use std::collections::BTreeMap;
use std::fs;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::{deterministic_hash64, DeltaBatch};
use deltaring_state::{sync_parent_dir, write_file_atomic, StateStore};

use crate::fingerprint::{
    encode_tracked_key, with_store_commit_lock, FingerprintMode, StagedKeyDelta,
    VNodeFingerprintTracker, FINGERPRINT_OPERATOR_ID, MAX_FINGERPRINT_BUCKETS,
};
pub use crate::fingerprint_canon::accumulate_batch_column_checksums;
use crate::fingerprint_canon::{
    canonical_reconcile_spec, project_batch_to_canon_schema, project_delta_batch_to_canon_schema,
};
use crate::model::{ConnectorError, TableSpec};
use crate::runner::reconcile_fp_sync::{
    invalidate_table_fingerprint_state, purge_table_fingerprint_keys,
};
use crate::runner::recover::clear_table_fingerprint_files;

pub const FP_MAGIC: [u8; 4] = *b"DRFP";
const FP_HEADER_LEN: usize = 24;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedFingerprintFile {
    pub table_epoch: u64,
    pub vnode_count: u32,
    pub buckets: Vec<u64>,
}

pub fn fingerprint_file_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.bin"))
}

pub fn fingerprint_staged_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.staged.bin"))
}

pub fn fingerprint_delta_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.staged.delta"))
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
        return Err(ConnectorError::Protocol(format!("DRFP raw length {} != expected {expected_raw_len}", raw.len())));
    }
    let actual_hash = deterministic_hash64(&raw);
    if actual_hash != expected_hash {
        return Err(ConnectorError::Protocol(format!("DRFP checksum mismatch: expected {expected_hash:#018x}, got {actual_hash:#018x}")));
    }
    let buckets = raw.as_chunks::<8>().0.iter().map(|c| u64::from_le_bytes(*c)).collect();
    Ok(LoadedFingerprintFile { table_epoch, vnode_count, buckets })
}

pub fn encode_key_delta(delta: &StagedKeyDelta) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(delta.len() as u32).to_le_bytes());
    for (vnode, pk, val_opt) in delta {
        out.extend_from_slice(&vnode.to_le_bytes());
        out.extend_from_slice(&(pk.len() as u32).to_le_bytes());
        out.extend_from_slice(pk);
        match val_opt {
            Some(h) => { out.push(1); out.extend_from_slice(&h.to_le_bytes()); }
            None => out.push(0),
        }
    }
    out
}

pub fn decode_key_delta(bytes: &[u8]) -> Result<StagedKeyDelta, ConnectorError> {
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

/// Read-only fingerprint loader for non-repair `reconcile`: NEVER renames, unlinks, or opens Fjall.
pub fn read_fingerprint_file_readonly(
    ckpt_dir: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
) -> Result<Option<LoadedFingerprintFile>, ConnectorError> {
    if let Ok(raw) = fs::read(fingerprint_staged_path(ckpt_dir, table_ord)) {
        if let Ok(staged) = decode_fingerprint_file(&raw) {
            if staged.table_epoch == expected_table_epoch {
                return Ok(Some(staged));
            }
        }
    }
    match fs::read(fingerprint_file_path(ckpt_dir, table_ord)) {
        Ok(bytes) => Ok(Some(decode_fingerprint_file(&bytes)?)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ConnectorError::Io(e)),
    }
}

/// Reconciles any crash-interrupted `.staged.bin` / `.staged.delta` against `expected_table_epoch`
/// from `sync_manifest.json` (Window-1 deletes stale staged; Window-2 replays delta & promotes).
pub fn reconcile_staged_fingerprint_file(
    ckpt_dir: &Path,
    table_ord: u32,
    expected_table_epoch: u64,
    key_store: Option<&dyn StateStore>,
) -> Result<Option<LoadedFingerprintFile>, ConnectorError> {
    let staged_p = fingerprint_staged_path(ckpt_dir, table_ord);
    let delta_p = fingerprint_delta_path(ckpt_dir, table_ord);
    let live_p = fingerprint_file_path(ckpt_dir, table_ord);

    if staged_p.exists() {
        let raw = fs::read(&staged_p)?;
        match decode_fingerprint_file(&raw) {
            Ok(staged) if staged.table_epoch == expected_table_epoch => {
                if delta_p.exists() {
                    let Some(store) = key_store else {
                        return Err(ConnectorError::PreflightRejected(format!(
                            "cannot promote staged key-tracked fingerprint t{table_ord} at epoch {expected_table_epoch} without open Fjall key_store"
                        )));
                    };
                    let dbytes = fs::read(&delta_p)?;
                    let delta = decode_key_delta(&dbytes)?;
                    apply_delta_to_store(store, table_ord, &delta)?;
                    let _ = fs::remove_file(&delta_p);
                }
                fs::rename(&staged_p, &live_p)?;
                sync_parent_dir(&live_p)?;
            }
            _ => {
                let _ = fs::remove_file(&staged_p);
                let _ = fs::remove_file(&delta_p);
            }
        }
    } else if delta_p.exists() {
        let _ = fs::remove_file(&delta_p);
    }

    if !live_p.exists() {
        return Ok(None);
    }
    Ok(Some(decode_fingerprint_file(&fs::read(&live_p)?)?))
}

fn apply_delta_to_store(
    store: &dyn StateStore,
    table_ord: u32,
    delta: &StagedKeyDelta,
) -> Result<(), ConnectorError> {
    if delta.is_empty() { return Ok(()); }
    with_store_commit_lock(store, || -> Result<(), ConnectorError> {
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

/// Per-table 2-step crash-safe fingerprint & numeric checksum session plugged into `commit_changelog_epoch`.
pub struct TableFingerprintSession {
    pub(crate) ckpt_dir: PathBuf,
    pub(crate) table_ord: u32,
    canon_spec: TableSpec,
    pub(crate) tracker: VNodeFingerprintTracker,
    key_tracked: bool,
    checksum_columns: Vec<String>,
    has_pending_staged: bool,
    enabled: bool,
}

impl TableFingerprintSession {
    pub fn is_enabled(&self) -> bool { self.enabled }

    pub fn open_or_init(
        ckpt_dir: &Path, table_ord: u32, expected_table_epoch: u64, spec: &TableSpec,
        vnode_count: u32, key_store: Option<Arc<dyn StateStore>>, checksum_columns: Vec<String>,
    ) -> Result<Self, ConnectorError> {
        let canon_spec = canonical_reconcile_spec(spec);
        let key_tracked = key_store.is_some() && !canon_spec.pk_columns.is_empty();
        let loaded = reconcile_staged_fingerprint_file(ckpt_dir, table_ord, expected_table_epoch, key_store.as_deref())?;
        let exact = loaded.as_ref().filter(|f| f.table_epoch == expected_table_epoch && f.vnode_count == vnode_count);
        let enabled = expected_table_epoch == 0 || exact.is_some();
        if !enabled {
            let purge_vn = loaded.as_ref().map_or(vnode_count, |f| f.vnode_count.max(vnode_count));
            clear_table_fingerprint_files(ckpt_dir, table_ord);
            if let Some(ref store) = key_store {
                let _ = purge_table_fingerprint_keys(store.as_ref(), table_ord, purge_vn)?;
            }
        }
        let mode = match (enabled && key_tracked, key_store) {
            (true, Some(store)) => FingerprintMode::key_tracked_for_table(store, table_ord),
            _ => FingerprintMode::StatelessFullImage,
        };
        let mut tracker = VNodeFingerprintTracker::with_bucket_count(&canon_spec.schema, &canon_spec.pk_columns, vnode_count, mode)?;
        if let Some(f) = exact { tracker.restore_buckets(&f.buckets)?; }
        Ok(Self { ckpt_dir: ckpt_dir.to_path_buf(), table_ord, canon_spec, tracker, key_tracked, checksum_columns, has_pending_staged: false, enabled })
    }

    /// Purges any prior fingerprint files & Fjall keys for `table_ord` and opens a fresh zeroed
    /// session (used for fresh `FullSnapshot` re-runs so Run 2 never accumulates onto Run 1).
    pub fn open_fresh(
        ckpt_dir: &Path, table_ord: u32, spec: &TableSpec,
        vnode_count: u32, key_store: Option<Arc<dyn StateStore>>, checksum_columns: Vec<String>,
    ) -> Result<Self, ConnectorError> {
        invalidate_table_fingerprint_state(ckpt_dir, table_ord, vnode_count, key_store.as_deref())?;
        let canon_spec = canonical_reconcile_spec(spec);
        let key_tracked = key_store.is_some() && !canon_spec.pk_columns.is_empty();
        let mode = match (key_tracked, key_store) {
            (true, Some(store)) => FingerprintMode::key_tracked_for_table(store, table_ord),
            _ => FingerprintMode::StatelessFullImage,
        };
        let tracker = VNodeFingerprintTracker::with_bucket_count(&canon_spec.schema, &canon_spec.pk_columns, vnode_count, mode)?;
        Ok(Self { ckpt_dir: ckpt_dir.to_path_buf(), table_ord, canon_spec, tracker, key_tracked, checksum_columns, has_pending_staged: false, enabled: true })
    }

    pub(crate) fn reset_for_fresh_snapshot(&mut self) -> Result<(), ConnectorError> {
        self.has_pending_staged = false;
        let store = self.tracker.tracked_store().map(Arc::as_ref);
        invalidate_table_fingerprint_state(&self.ckpt_dir, self.table_ord, self.tracker.vnode_count(), store)?;
        self.tracker.reset_buckets_and_staged();
        Ok(())
    }

    pub(crate) fn begin_overwrite_epoch(&mut self) {
        if self.enabled {
            self.tracker.begin_overwrite_epoch();
        }
    }

    pub fn invalidate_and_disable(&mut self) -> Result<(), ConnectorError> {
        self.has_pending_staged = false;
        self.enabled = false;
        self.tracker.abort_epoch();
        let store = self.tracker.tracked_store().map(Arc::as_ref);
        invalidate_table_fingerprint_state(&self.ckpt_dir, self.table_ord, self.tracker.vnode_count(), store)
    }

    pub fn stage_epoch_upsert_delete(
        &mut self, epoch_id: u64, upserts: &[&RecordBatch], deletes: &[&RecordBatch],
        zset_fallback: &[&DeltaBatch], running_checksums: &mut BTreeMap<String, i128>,
    ) -> Result<(), ConnectorError> {
        if !self.enabled { return Ok(()); }
        let mut proj_zsets = Vec::with_capacity(zset_fallback.len());
        for qb in zset_fallback {
            proj_zsets.push(project_delta_batch_to_canon_schema(qb, &self.canon_spec.schema)?);
        }
        if self.key_tracked && (!upserts.is_empty() || !deletes.is_empty()) {
            for b in deletes { self.tracker.observe_keyed_delete(b)?; }
            for b in upserts {
                let proj = project_batch_to_canon_schema(b, &self.canon_spec.schema)?;
                self.tracker.observe_keyed_upsert(&proj)?;
            }
        } else {
            for qb in &proj_zsets { self.tracker.observe_zset_batch(qb)?; }
        }
        for qb in &proj_zsets { accumulate_batch_column_checksums(running_checksums, &self.checksum_columns, qb); }
        let encoded = encode_fingerprint_file(epoch_id, self.tracker.buckets())?;
        write_file_atomic(&fingerprint_staged_path(&self.ckpt_dir, self.table_ord), &encoded)?;
        if self.key_tracked {
            let delta_bytes = encode_key_delta(&self.tracker.staged_delta());
            write_file_atomic(&fingerprint_delta_path(&self.ckpt_dir, self.table_ord), &delta_bytes)?;
        }
        self.has_pending_staged = true;
        Ok(())
    }

    pub fn publish_staged(&mut self) -> Result<(), ConnectorError> {
        if !self.enabled { return Ok(()); }
        let _ = self.tracker.commit_epoch()?;
        let staged_p = fingerprint_staged_path(&self.ckpt_dir, self.table_ord);
        let live_p = fingerprint_file_path(&self.ckpt_dir, self.table_ord);
        if staged_p.exists() {
            fs::rename(&staged_p, &live_p)?;
            sync_parent_dir(&live_p)?;
        }
        let delta_p = fingerprint_delta_path(&self.ckpt_dir, self.table_ord);
        match fs::remove_file(&delta_p) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(ConnectorError::Io(e)),
        }
        self.has_pending_staged = false;
        Ok(())
    }

    pub fn publish_staged_if_pending(&mut self) -> Result<(), ConnectorError> {
        if self.has_pending_staged { self.publish_staged()?; }
        Ok(())
    }

    pub fn abort_staged(&mut self) {
        self.has_pending_staged = false;
        self.tracker.abort_epoch();
        let _ = fs::remove_file(fingerprint_staged_path(&self.ckpt_dir, self.table_ord));
        let _ = fs::remove_file(fingerprint_delta_path(&self.ckpt_dir, self.table_ord));
    }
}
