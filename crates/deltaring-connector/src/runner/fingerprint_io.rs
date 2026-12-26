//! Crash-Atomic 2-Step Staged `65,536`-Bucket Zstd Fingerprint Persistence (`fingerprints/t{ord}.bin`),
//! Epoch-Atomic Sparse Bucket Deltas (`fingerprints/t{ord}.delta.bin`, `DRFD`), and Exact `1e6`
//! Fixed-Point Numeric / `Decimal128` Column Checksums (`C1`).
//!
//! Full snapshot layout (`DRFP`, 24B header + Zstd compressed `[u64 LE; vnode_count]`):
//! `[magic b"DRFP"(4) | table_epoch: u64 LE(8) | vnode_count: u32 LE(4) | payload_hash64: u64 LE(8) | zstd]`

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::DeltaBatch;
use deltaring_state::{sync_parent_dir, write_file_atomic, StateStore};

use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker};
pub use crate::fingerprint_canon::accumulate_batch_column_checksums;
use crate::fingerprint_canon::{
    canonical_reconcile_spec, project_batch_to_canon_schema, project_delta_batch_to_canon_schema,
};
use crate::lowering::lower_epoch_batches_with_kinds;
use crate::model::{CommitGuarantee, ConnectorError, SinkCapabilities, TableSpec, WriteMode};
pub use crate::runner::fingerprint_check::{
    decode_fingerprint_file, decode_key_delta, decode_key_delta_framed, encode_fingerprint_file,
    encode_key_delta, encode_key_delta_framed, LoadedFingerprintFile, FP_MAGIC, KD_MAGIC,
};
use crate::runner::fingerprint_check::{
    is_zset_causally_ordered, observe_keyed_zset_ordered, stateless_epoch_requires_invalidation,
    KeyedFingerprintDispatch, StageEpochOutcome,
};
pub use crate::runner::fingerprint_delta::{
    read_fingerprint_file_readonly, reconcile_staged_fingerprint_file,
};
use crate::runner::fingerprint_delta::{
    encode_bucket_delta, fingerprint_bucket_delta_path, reconcile_staged_fingerprint_state,
    SPARSE_COMPACT_EPOCHS, SPARSE_MAX_DIRTY_BUCKETS, SPARSE_MIN_VNODE_COUNT,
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
    base_epoch: u64,
    pending_delta_epochs: u32,
    accumulated_dirty: BTreeMap<u32, u64>,
    staged_sparse_dirty: Option<BTreeMap<u32, u64>>,
    staged_epoch_id: u64,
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
        let rec = reconcile_staged_fingerprint_state(ckpt_dir, table_ord, expected_table_epoch, key_store.as_deref())?;
        let exact = rec.loaded.as_ref().filter(|f| f.table_epoch == expected_table_epoch && f.vnode_count == vnode_count);
        let enabled = expected_table_epoch == 0 || exact.is_some();
        if !enabled {
            let purge_vn = rec.loaded.as_ref().map_or(vnode_count, |f| f.vnode_count.max(vnode_count));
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
        let (base_epoch, accumulated_dirty, pending_delta_epochs) = if let Some(f) = exact {
            tracker.restore_buckets(&f.buckets)?;
            (rec.base_epoch, rec.accumulated_dirty, rec.pending_delta_epochs)
        } else {
            (0, BTreeMap::new(), 0)
        };
        Ok(Self {
            ckpt_dir: ckpt_dir.to_path_buf(), table_ord, canon_spec, tracker, key_tracked,
            emits_full_before_image: false, committed_checksums_invalidated: false,
            staged_checksums_invalidated: false, checksum_columns, has_pending_staged: false, enabled,
            base_epoch, pending_delta_epochs, accumulated_dirty, staged_sparse_dirty: None, staged_epoch_id: 0,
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
            base_epoch: 0, pending_delta_epochs: 0, accumulated_dirty: BTreeMap::new(),
            staged_sparse_dirty: None, staged_epoch_id: 0,
        })
    }

    pub(crate) fn reset_for_fresh_snapshot(&mut self) -> Result<(), ConnectorError> {
        self.has_pending_staged = false;
        self.committed_checksums_invalidated = false;
        self.staged_checksums_invalidated = false;
        self.base_epoch = 0;
        self.pending_delta_epochs = 0;
        self.accumulated_dirty.clear();
        self.staged_sparse_dirty = None;
        self.staged_epoch_id = 0;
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
        self.base_epoch = 0;
        self.pending_delta_epochs = 0;
        self.accumulated_dirty.clear();
        self.staged_sparse_dirty = None;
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
                if is_zset_causally_ordered(&proj_zsets, row_kinds) {
                    for qb in &proj_zsets {
                        observe_keyed_zset_ordered(&mut self.tracker, qb)?;
                    }
                } else {
                    let pairs: Vec<(&DeltaBatch, Option<&[u8]>)> = proj_zsets
                        .iter()
                        .enumerate()
                        .map(|(i, qb)| (qb, row_kinds.get(i).copied().flatten()))
                        .collect();
                    let caps = SinkCapabilities {
                        commit_guarantee: CommitGuarantee::AtomicCas,
                        accepts_ordered_op_stream: false,
                        supports_upsert: true,
                        supports_delete_by_key: true,
                        supports_exact_keyless_delete: false,
                        supports_partial_column_update: false,
                        supports_partition_overwrite: false,
                        supports_online_ddl: true,
                        case_sensitive_identifiers: true,
                    };
                    let low = lower_epoch_batches_with_kinds(&pairs, &self.canon_spec.pk_columns, &WriteMode::Upsert, caps)?;
                    if let Some(ref d) = low.delete_key_batch { self.tracker.observe_keyed_delete(d)?; }
                    if let Some(ref u) = low.upsert_batch { self.tracker.observe_keyed_upsert(u)?; }
                    for b in &low.append_batches { self.tracker.observe_keyed_upsert(b)?; }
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

        let vnodes = self.tracker.vnode_count();
        let max_sparse = ((vnodes as usize) / 16).clamp(1, SPARSE_MAX_DIRTY_BUCKETS);
        let sparse_candidate = (!is_overwrite
            && self.base_epoch > 0
            && epoch_id > self.base_epoch
            && vnodes >= SPARSE_MIN_VNODE_COUNT
            && self.pending_delta_epochs < SPARSE_COMPACT_EPOCHS)
            .then(|| self.tracker.collect_modified_buckets())
            .flatten()
            .and_then(|mods| {
                let mut merged = self.accumulated_dirty.clone();
                for (v, val) in mods { merged.insert(v, val); }
                (merged.len() <= max_sparse).then_some(merged)
            });

        let encoded = if let Some(merged) = sparse_candidate {
            let bytes = encode_bucket_delta(self.base_epoch, epoch_id, vnodes, &merged)?;
            self.staged_sparse_dirty = Some(merged);
            bytes
        } else {
            self.staged_sparse_dirty = None;
            encode_fingerprint_file(epoch_id, self.tracker.buckets())?
        };
        write_file_atomic(&fingerprint_staged_path(&self.ckpt_dir, self.table_ord), &encoded)?;
        if self.key_tracked {
            let delta_bytes = encode_key_delta_framed(&self.tracker.staged_delta(), is_overwrite);
            write_file_atomic(&fingerprint_delta_path(&self.ckpt_dir, self.table_ord), &delta_bytes)?;
        }
        self.staged_epoch_id = epoch_id;
        self.has_pending_staged = true;
        Ok(StageEpochOutcome { invalidate_checksums, invalidate_session: false })
    }

    pub fn publish_staged(&mut self) -> Result<(), ConnectorError> {
        if !self.enabled { return Ok(()); }
        let _ = self.tracker.commit_epoch()?;
        let staged_p = fingerprint_staged_path(&self.ckpt_dir, self.table_ord);
        let live_p = fingerprint_file_path(&self.ckpt_dir, self.table_ord);
        let bdelta_p = fingerprint_bucket_delta_path(&self.ckpt_dir, self.table_ord);
        if let Some(new_dirty) = self.staged_sparse_dirty.take() {
            if staged_p.exists() {
                fs::rename(&staged_p, &bdelta_p)?;
                sync_parent_dir(&bdelta_p)?;
            }
            self.accumulated_dirty = new_dirty;
            self.pending_delta_epochs = self.pending_delta_epochs.saturating_add(1);
        } else {
            if staged_p.exists() {
                fs::rename(&staged_p, &live_p)?;
                sync_parent_dir(&live_p)?;
            }
            let _ = fs::remove_file(&bdelta_p);
            self.base_epoch = self.staged_epoch_id;
            self.accumulated_dirty.clear();
            self.pending_delta_epochs = 0;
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
        self.staged_sparse_dirty = None;
        self.staged_checksums_invalidated = self.committed_checksums_invalidated;
        self.tracker.abort_epoch();
        let _ = fs::remove_file(fingerprint_staged_path(&self.ckpt_dir, self.table_ord));
        let _ = fs::remove_file(fingerprint_delta_path(&self.ckpt_dir, self.table_ord));
    }
}
