//! Crash-Atomic 2-Step Staged `65,536`-Bucket Zstd Fingerprint Persistence (`fingerprints/t{ord}.bin`)
//! & Exact `1e6` Fixed-Point Numeric / `Decimal128` Column Checksums (`C1`).
//!
//! Binary layout (24B header + Zstd compressed `[u64 LE; vnode_count]`):
//! `[magic b"DRFP"(4) | table_epoch: u64 LE(8) | vnode_count: u32 LE(4) | payload_hash64: u64 LE(8) | zstd]`

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::DeltaBatch;
use deltaring_state::{sync_parent_dir, write_file_atomic, StateStore};

use crate::fingerprint::{
    encode_tracked_key, with_store_commit_lock, FingerprintMode, StagedKeyDelta,
    VNodeFingerprintTracker, FINGERPRINT_OPERATOR_ID,
};
pub use crate::fingerprint_canon::accumulate_batch_column_checksums;
use crate::fingerprint_canon::{
    canonical_reconcile_spec, project_batch_to_canon_schema, project_delta_batch_to_canon_schema,
};
use crate::model::{ConnectorError, TableSpec};
pub use crate::runner::fingerprint_check::{
    decode_fingerprint_file, decode_key_delta, decode_key_delta_framed, encode_fingerprint_file,
    encode_key_delta, encode_key_delta_framed, LoadedFingerprintFile, FP_MAGIC, KD_MAGIC,
};
use crate::runner::fingerprint_check::{
    observe_keyed_zset_ordered, stateless_epoch_requires_invalidation, KeyedFingerprintDispatch,
    StageEpochOutcome,
};
use crate::runner::reconcile_fp_sync::{
    invalidate_table_fingerprint_state, purge_table_fingerprint_keys,
};
use crate::runner::recover::clear_table_fingerprint_files;

pub fn fingerprint_file_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.bin"))
}

pub fn fingerprint_staged_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.staged.bin"))
}

pub fn fingerprint_delta_path(ckpt_dir: &Path, table_ord: u32) -> PathBuf {
    ckpt_dir.join("fingerprints").join(format!("t{table_ord}.staged.delta"))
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
                    let (overwrite, delta) = decode_key_delta_framed(&dbytes)?;
                    if overwrite {
                        let _ = purge_table_fingerprint_keys(store, table_ord, staged.vnode_count)?;
                    }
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
    emits_full_before_image: bool,
    committed_checksums_invalidated: bool,
    staged_checksums_invalidated: bool,
    checksum_columns: Vec<String>,
    has_pending_staged: bool,
    enabled: bool,
}

impl TableFingerprintSession {
    pub fn is_enabled(&self) -> bool { self.enabled }
    pub(crate) fn is_key_tracked(&self) -> bool { self.key_tracked }
    pub(crate) fn emits_full_before_image(&self) -> bool { self.emits_full_before_image }
    pub(crate) fn has_prior_rows(&self) -> bool {
        !self.tracker.is_pending_overwrite() && self.tracker.buckets().iter().any(|&b| b != 0)
    }
    pub fn with_emits_full_before_image(mut self, enabled: bool) -> Self {
        self.emits_full_before_image = enabled;
        self
    }
    pub(crate) fn set_emits_full_before_image(&mut self, enabled: bool) {
        self.emits_full_before_image = enabled;
    }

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
        Ok(Self {
            ckpt_dir: ckpt_dir.to_path_buf(), table_ord, canon_spec, tracker, key_tracked,
            emits_full_before_image: false, committed_checksums_invalidated: false,
            staged_checksums_invalidated: false, checksum_columns, has_pending_staged: false, enabled,
        })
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
        Ok(Self {
            ckpt_dir: ckpt_dir.to_path_buf(), table_ord, canon_spec, tracker, key_tracked,
            emits_full_before_image: false, committed_checksums_invalidated: false,
            staged_checksums_invalidated: false, checksum_columns, has_pending_staged: false, enabled: true,
        })
    }

    pub(crate) fn reset_for_fresh_snapshot(&mut self) -> Result<(), ConnectorError> {
        self.has_pending_staged = false;
        self.committed_checksums_invalidated = false;
        self.staged_checksums_invalidated = false;
        let store = self.tracker.tracked_store().map(Arc::as_ref);
        invalidate_table_fingerprint_state(&self.ckpt_dir, self.table_ord, self.tracker.vnode_count(), store)?;
        self.tracker.reset_buckets_and_staged();
        Ok(())
    }

    pub(crate) fn begin_overwrite_epoch(&mut self) {
        if self.enabled {
            self.staged_checksums_invalidated = false;
            self.tracker.begin_overwrite_epoch();
        }
    }

    pub fn invalidate_and_disable(&mut self) -> Result<(), ConnectorError> {
        self.has_pending_staged = false;
        self.enabled = false;
        self.committed_checksums_invalidated = true;
        self.staged_checksums_invalidated = true;
        self.tracker.abort_epoch();
        let store = self.tracker.tracked_store().map(Arc::as_ref);
        invalidate_table_fingerprint_state(&self.ckpt_dir, self.table_ord, self.tracker.vnode_count(), store)
    }

    pub fn stage_epoch_upsert_delete(
        &mut self, epoch_id: u64, upserts: &[&RecordBatch], deletes: &[&RecordBatch],
        zset_fallback: &[&DeltaBatch], running_checksums: &mut BTreeMap<String, i128>,
    ) -> Result<(), ConnectorError> {
        let dispatch = if self.key_tracked {
            if !upserts.is_empty() || !deletes.is_empty() {
                KeyedFingerprintDispatch::CompactedOps
            } else {
                KeyedFingerprintDispatch::OrderedOpStream
            }
        } else {
            KeyedFingerprintDispatch::StatelessFallback
        };
        let outcome = self.stage_epoch_upsert_delete_checked(
            epoch_id, upserts, deletes, zset_fallback, &[], running_checksums, false, dispatch,
        )?;
        if outcome.invalidate_session {
            self.invalidate_and_disable()?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage_epoch_upsert_delete_checked(
        &mut self,
        epoch_id: u64,
        upserts: &[&RecordBatch],
        deletes: &[&RecordBatch],
        zset_fallback: &[&DeltaBatch],
        row_kinds: &[Option<&[u8]>],
        running_checksums: &mut BTreeMap<String, i128>,
        force_stateless_invalidate: bool,
        dispatch: KeyedFingerprintDispatch,
    ) -> Result<StageEpochOutcome, ConnectorError> {
        if !self.enabled { return Ok(StageEpochOutcome::default()); }
        let mut proj_zsets = Vec::with_capacity(zset_fallback.len());
        for qb in zset_fallback {
            proj_zsets.push(project_delta_batch_to_canon_schema(qb, &self.canon_spec.schema)?);
        }
        let is_overwrite = self.tracker.is_pending_overwrite();
        let had_prior_buckets = self.has_prior_rows();
        let prior_checksums_missing = (!is_overwrite && self.committed_checksums_invalidated)
            || (had_prior_buckets && running_checksums.is_empty());

        let mut invalidate_checksums = prior_checksums_missing;
        match dispatch {
            KeyedFingerprintDispatch::CompactedOps if self.key_tracked => {
                let has_keyed_ops = !upserts.is_empty() || !deletes.is_empty();
                let exact = self.tracker.check_keyed_zsets_exact(&proj_zsets, has_keyed_ops)?;
                if !exact { invalidate_checksums = true; }
                for b in deletes { self.tracker.observe_keyed_delete(b)?; }
                for b in upserts {
                    let proj = project_batch_to_canon_schema(b, &self.canon_spec.schema)?;
                    self.tracker.observe_keyed_upsert(&proj)?;
                }
            }
            KeyedFingerprintDispatch::OrderedOpStream if self.key_tracked => {
                let has_valid_rows = proj_zsets.iter().any(|qb| qb.num_rows() > qb.dlq_count());
                let exact = self.tracker.check_keyed_zsets_exact(&proj_zsets, has_valid_rows)?;
                if !exact { invalidate_checksums = true; }
                for qb in &proj_zsets {
                    observe_keyed_zset_ordered(&mut self.tracker, qb)?;
                }
            }
            _ => {
                let has_valid_rows = proj_zsets.iter().any(|qb| qb.num_rows() > qb.dlq_count());
                if has_valid_rows
                    && stateless_epoch_requires_invalidation(
                        &proj_zsets, row_kinds, &self.canon_spec,
                        self.emits_full_before_image, force_stateless_invalidate,
                    )
                {
                    running_checksums.clear();
                    return Ok(StageEpochOutcome { invalidate_checksums: true, invalidate_session: true });
                }
                for qb in &proj_zsets { self.tracker.observe_zset_batch(qb)?; }
            }
        }
        if invalidate_checksums {
            running_checksums.clear();
            self.staged_checksums_invalidated = true;
        } else {
            self.staged_checksums_invalidated = false;
            for qb in &proj_zsets {
                accumulate_batch_column_checksums(running_checksums, &self.checksum_columns, qb);
            }
        }
        let encoded = encode_fingerprint_file(epoch_id, self.tracker.buckets())?;
        write_file_atomic(&fingerprint_staged_path(&self.ckpt_dir, self.table_ord), &encoded)?;
        if self.key_tracked {
            let delta_bytes = encode_key_delta_framed(&self.tracker.staged_delta(), is_overwrite);
            write_file_atomic(&fingerprint_delta_path(&self.ckpt_dir, self.table_ord), &delta_bytes)?;
        }
        self.has_pending_staged = true;
        Ok(StageEpochOutcome { invalidate_checksums, invalidate_session: false })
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
        self.committed_checksums_invalidated = self.staged_checksums_invalidated;
        self.has_pending_staged = false;
        Ok(())
    }

    pub fn publish_staged_if_pending(&mut self) -> Result<(), ConnectorError> {
        if self.has_pending_staged { self.publish_staged()?; }
        Ok(())
    }

    pub fn abort_staged(&mut self) {
        self.has_pending_staged = false;
        self.staged_checksums_invalidated = self.committed_checksums_invalidated;
        self.tracker.abort_epoch();
        let _ = fs::remove_file(fingerprint_staged_path(&self.ckpt_dir, self.table_ord));
        let _ = fs::remove_file(fingerprint_delta_path(&self.ckpt_dir, self.table_ord));
    }
}
