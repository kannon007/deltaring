//! Bounded checkpoint retention, stray `.tmp` sweep, lagging-mirror catchup, and startup
//! snapshot upgrade preflight — routed through [`CheckpointFs`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero background threads.

use std::collections::BTreeSet;
use std::path::PathBuf;

use deltaring_core::CoreError;
use deltaring_state::CheckpointFs;

use crate::checkpoint::CheckpointCoordinator;
pub use crate::checkpoint_compat::{
    validate_manifest_upgrade_compat, validate_operator_fingerprints,
};
use crate::checkpoint_io::{read_verified_manifest, sync_manifest_to_mirror, write_file_atomic};
use crate::checkpoint_manifest::CheckpointManifest;
use crate::executor::DeterministicRingRuntime;

const HISTORY_DIR: &str = "history";
const HISTORY_PREFIX: &str = "manifest_e";
const HISTORY_SUFFIX: &str = ".json";
const STAGED_PREFIX: &str = "manifest_staged_e";
const STAGED_SUFFIX: &str = ".json";

/// Default upper bound on per-epoch committed/DLQ Parquet entries retained in `manifest.json`.
pub const DEFAULT_MAX_RETAINED_EPOCH_FILES: usize = 256;

/// Bounds `committed_epoch_files` and `dlq_epoch_files` in `manifest` to at most `max_files`
/// newest entries so manifest size, disk files, and startup checksum scans stay strictly O(1).
pub(crate) fn trim_epoch_files(manifest: &mut CheckpointManifest, max_files: usize) {
    if manifest.committed_epoch_files.len() > max_files {
        let excess = manifest.committed_epoch_files.len() - max_files;
        manifest.committed_epoch_files.drain(..excess);
    }
    if manifest.dlq_epoch_files.len() > max_files {
        let excess = manifest.dlq_epoch_files.len() - max_files;
        manifest.dlq_epoch_files.drain(..excess);
    }
}

/// Archives `prev_manifest` into `history/manifest_e{ep:08}.json` when `retain_checkpoints > 1`.
pub(crate) fn archive_previous_manifest(
    fs: &dyn CheckpointFs,
    prev: &CheckpointManifest,
    retain_checkpoints: usize,
) -> Result<(), CoreError> {
    if retain_checkpoints <= 1 || prev.committed_epoch == 0 {
        return Ok(());
    }
    let rel = format!("{HISTORY_DIR}/{HISTORY_PREFIX}{:08}{HISTORY_SUFFIX}", prev.committed_epoch);
    let bytes = serde_json::to_vec_pretty(prev)
        .map_err(|e| CoreError::StateStore(format!("serialize archived manifest: {e}")))?;
    write_file_atomic(fs, &rel, &bytes)
}

fn list_history_manifests(fs: &dyn CheckpointFs) -> Result<Vec<(u64, String)>, CoreError> {
    let names = fs
        .list_dir(HISTORY_DIR)
        .map_err(|e| CoreError::StateStore(format!("list {HISTORY_DIR}: {e}")))?;
    let mut out = Vec::new();
    for s in names {
        if let Some(mid) = s.strip_prefix(HISTORY_PREFIX).and_then(|r| r.strip_suffix(HISTORY_SUFFIX)) {
            if let Ok(ep) = mid.parse::<u64>() {
                out.push((ep, format!("{HISTORY_DIR}/{s}")));
            }
        }
    }
    out.sort_by_key(|(ep, _)| *ep);
    Ok(out)
}

pub(crate) fn pin_manifest_files(manifest: &CheckpointManifest, pinned: &mut BTreeSet<String>) {
    for meta in manifest.groups.iter().flatten() {
        if !meta.parquet_file.is_empty() {
            pinned.insert(meta.parquet_file.clone());
        }
    }
    for meta in &manifest.committed_epoch_files {
        if !meta.parquet_file.is_empty() {
            pinned.insert(meta.parquet_file.clone());
        }
    }
    for meta in &manifest.dlq_epoch_files {
        if !meta.parquet_file.is_empty() {
            pinned.insert(meta.parquet_file.clone());
        }
    }
}

fn is_staged_manifest_name(name: &str) -> bool {
    name.starts_with(STAGED_PREFIX) && name.ends_with(STAGED_SUFFIX)
}

fn staged_manifest_epoch(name: &str) -> Option<u64> {
    name.strip_prefix(STAGED_PREFIX)
        .and_then(|rest| rest.strip_suffix(STAGED_SUFFIX))
        .and_then(|num| num.parse::<u64>().ok())
}

fn scan_unpinned_subdir(
    fs: &dyn CheckpointFs,
    subdir: &str,
    pinned: &BTreeSet<String>,
    out: &mut Vec<String>,
) -> Result<(), CoreError> {
    let names = fs
        .list_dir(subdir)
        .map_err(|e| CoreError::StateStore(format!("list {subdir}: {e}")))?;
    for name in names {
        let rel = format!("{subdir}/{name}");
        if name.ends_with(".tmp") || !pinned.contains(&rel) {
            out.push(rel);
        }
    }
    Ok(())
}

impl CheckpointCoordinator {
    pub fn with_retain_checkpoints(mut self, retain: usize) -> Self {
        self.retain_checkpoints = retain.clamp(1, 64);
        self
    }

    /// Sets the maximum retained `committed_epoch_files` and `dlq_epoch_files` entries in `manifest.json`.
    pub fn with_max_retained_epoch_files(mut self, max: usize) -> Self {
        self.max_retained_epoch_files = max;
        self
    }

    pub fn max_retained_epoch_files(&self) -> usize {
        self.max_retained_epoch_files
    }

    pub fn with_deferred_gc(mut self, enabled: bool) -> Self {
        self.deferred_gc = enabled;
        self
    }

    pub fn retain_checkpoints(&self) -> usize {
        self.retain_checkpoints
    }

    pub fn take_pending_gc_paths(&mut self) -> Vec<PathBuf> {
        std::mem::take(&mut self.pending_gc_paths)
    }

    pub fn preflight_upgrade_compat(
        &self,
        runtime: &DeterministicRingRuntime,
    ) -> Result<(), CoreError> {
        let Some(manifest) = self.load_verified_manifest()? else {
            return Ok(());
        };
        validate_manifest_upgrade_compat(&manifest, runtime)
    }

    /// Collects all relative paths safe to unlink under `retain_checkpoints`.
    pub(crate) fn collect_gc_rel_candidates(&self) -> Result<Vec<String>, CoreError> {
        let mut pinned = BTreeSet::new();
        pin_manifest_files(&self.manifest, &mut pinned);

        let history = list_history_manifests(self.fs.as_ref())?;
        let keep_hist = self.retain_checkpoints.saturating_sub(1);
        let split_at = history.len().saturating_sub(keep_hist);
        let mut candidates = Vec::new();

        for (_, obsolete_rel) in &history[..split_at] {
            candidates.push(obsolete_rel.clone());
        }
        for (_, retained_rel) in &history[split_at..] {
            let m = read_verified_manifest(self.fs.as_ref(), retained_rel)?;
            pin_manifest_files(&m, &mut pinned);
        }

        scan_unpinned_subdir(self.fs.as_ref(), "groups", &pinned, &mut candidates)?;
        scan_unpinned_subdir(self.fs.as_ref(), "committed", &pinned, &mut candidates)?;
        scan_unpinned_subdir(self.fs.as_ref(), "dlq", &pinned, &mut candidates)?;

        for dir in ["", HISTORY_DIR] {
            let names = match self.fs.list_dir(dir) {
                Ok(names) => names,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => {
                    let label = if dir.is_empty() { "." } else { dir };
                    return Err(CoreError::StateStore(format!("list {label}: {e}")));
                }
            };
            for name in names {
                if name == "manifest.json" {
                    continue;
                }
                if is_staged_manifest_name(&name) {
                    if dir.is_empty()
                        && self.fs.is_mirrored()
                        && staged_manifest_epoch(&name)
                            .is_some_and(|ep| ep <= self.manifest.committed_epoch)
                    {
                        candidates.push(name);
                    }
                    continue;
                }
                if name.ends_with(".tmp") {
                    let rel = if dir.is_empty() { name } else { format!("{dir}/{name}") };
                    candidates.push(rel);
                }
            }
        }

        candidates.sort();
        candidates.dedup();
        Ok(candidates)
    }

    pub fn collect_gc_candidates(&self) -> Result<Vec<PathBuf>, CoreError> {
        Ok(self
            .collect_gc_rel_candidates()?
            .into_iter()
            .map(|r| self.checkpoint_dir.join(r))
            .collect())
    }

    /// Syncs all referenced data files (and optional staged/committed manifests) to a lagging mirror
    /// BEFORE `manifest.json` or `manifest_staged_e*.json` is written/renamed, verifying every file
    /// against its expected checksum/manifest metadata first.
    /// When `force_verify` is true on a mirrored FS, verifies and repairs missing/mismatched
    /// mirror files even if `mirror_lagging` is currently false (e.g. after restart).
    pub(crate) fn try_pre_publish_mirror_catchup(
        &mut self,
        next_manifest: &CheckpointManifest,
        staged_rel: Option<&str>,
        mirror_errs_before: u64,
        force_verify: bool,
        include_committed_manifest: bool,
    ) {
        let st = self.fs.mirror_stats();
        if st.mirror_write_errors_total > mirror_errs_before {
            return;
        }
        if !st.mirror_lagging && !(force_verify && self.fs.is_mirrored()) {
            return;
        }
        let extra = include_committed_manifest.then_some(&self.manifest);
        if let Err(e) = sync_manifest_to_mirror(
            self.fs.as_ref(),
            next_manifest,
            staged_rel,
            extra,
            st.mirror_lagging,
        ) {
            self.last_gc_error = Some(format!("pre-publish mirror catchup: {e}"));
        }
    }

    /// Re-syncs all live referenced files + `manifest.json` from primary to mirror when lagging
    /// and the current publish succeeded without a fresh mirror error.
    pub(crate) fn maybe_catchup_lagging_mirror(&mut self, mirror_errs_before: u64) {
        let st = self.fs.mirror_stats();
        if !st.mirror_lagging || st.mirror_write_errors_total > mirror_errs_before {
            return;
        }
        if let Err(e) = sync_manifest_to_mirror(
            self.fs.as_ref(),
            &self.manifest,
            Some("manifest.json"),
            None,
            true,
        ) {
            self.last_gc_error = Some(format!("mirror catchup: {e}"));
        }
    }

    pub(crate) fn finalize_post_publish_gc(&mut self) {
        self.fs.begin_mirror_gc_sweep();
        let mut clean = true;
        match self.collect_gc_rel_candidates() {
            Ok(rels) => {
                if self.deferred_gc && !self.fs.is_mirrored() {
                    self.pending_gc_paths
                        .extend(rels.into_iter().map(|r| self.checkpoint_dir.join(r)));
                } else {
                    for rel in rels {
                        if let Err(e) = self.fs.remove(&rel) {
                            self.last_gc_error = Some(format!("gc remove {rel}: {e}"));
                            clean = false;
                        }
                    }
                }
            }
            Err(e) => {
                self.last_gc_error = Some(format!("collect_gc_candidates: {e}"));
                clean = false;
            }
        }
        let not_lagging = !self.fs.mirror_stats().mirror_lagging;
        self.fs.finish_mirror_gc_sweep(clean && not_lagging);
    }
}
