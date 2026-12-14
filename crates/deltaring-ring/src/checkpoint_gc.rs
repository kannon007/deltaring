//! Bounded checkpoint retention, stray `.tmp` sweep, and startup snapshot upgrade preflight.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero background
//! threads (reaper threading lives in L2 `deltaring-connector`).

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use deltaring_core::CoreError;

use crate::checkpoint::CheckpointCoordinator;
use crate::checkpoint_io::write_file_atomic;
use crate::checkpoint_manifest::{CheckpointManifest, OperatorStateSchema};
use crate::executor::DeterministicRingRuntime;
use crate::export::import_schema_from_parquet;

const HISTORY_DIR: &str = "history";
const HISTORY_PREFIX: &str = "manifest_e";
const HISTORY_SUFFIX: &str = ".json";
const STAGED_PREFIX: &str = "manifest_staged_e";
const STAGED_SUFFIX: &str = ".json";

/// Archives `prev_manifest` into `history/manifest_e{ep:08}.json` when `retain_checkpoints > 1`.
pub(crate) fn archive_previous_manifest(
    checkpoint_dir: &Path,
    prev: &CheckpointManifest,
    retain_checkpoints: usize,
) -> Result<(), CoreError> {
    if retain_checkpoints <= 1 || prev.committed_epoch == 0 {
        return Ok(());
    }
    let rel = format!("{HISTORY_DIR}/{HISTORY_PREFIX}{:08}{HISTORY_SUFFIX}", prev.committed_epoch);
    let bytes = serde_json::to_vec_pretty(prev)
        .map_err(|e| CoreError::StateStore(format!("serialize archived manifest: {e}")))?;
    write_file_atomic(&checkpoint_dir.join(&rel), &bytes)
}

fn list_history_manifests(checkpoint_dir: &Path) -> Result<Vec<(u64, PathBuf)>, CoreError> {
    let dir = checkpoint_dir.join(HISTORY_DIR);
    let entries = match fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(CoreError::StateStore(format!("read_dir {}: {e}", dir.display()))),
    };
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| CoreError::StateStore(format!("read_dir entry: {e}")))?;
        let fname = entry.file_name();
        let Some(s) = fname.to_str() else { continue };
        if let Some(mid) = s.strip_prefix(HISTORY_PREFIX).and_then(|r| r.strip_suffix(HISTORY_SUFFIX)) {
            if let Ok(ep) = mid.parse::<u64>() {
                out.push((ep, entry.path()));
            }
        }
    }
    out.sort_by_key(|(ep, _)| *ep);
    Ok(out)
}

fn pin_manifest_files(manifest: &CheckpointManifest, pinned: &mut BTreeSet<String>) {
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

fn scan_unpinned_subdir(
    checkpoint_dir: &Path,
    subdir: &str,
    pinned: &BTreeSet<String>,
    out: &mut Vec<PathBuf>,
) -> Result<(), CoreError> {
    let dir = checkpoint_dir.join(subdir);
    let entries = match fs::read_dir(&dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(CoreError::StateStore(format!("read_dir {}: {e}", dir.display()))),
    };
    for entry in entries {
        let entry = entry.map_err(|e| CoreError::StateStore(format!("read_dir entry: {e}")))?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else { continue };
        let rel = format!("{subdir}/{name}");
        if name.ends_with(".tmp") || !pinned.contains(&rel) {
            out.push(path);
        }
    }
    Ok(())
}

/// Validates that `runtime`'s stateful operator topology and optional initial schema are
/// upgrade-compatible with a persisted `manifest` before restoring state.
pub fn validate_manifest_upgrade_compat(
    manifest: &CheckpointManifest,
    runtime: &DeterministicRingRuntime,
) -> Result<(), CoreError> {
    if !manifest.operator_state_fingerprints.is_empty() {
        let new_fps = runtime.collect_state_schema_fingerprints();
        validate_operator_fingerprints(&manifest.operator_state_fingerprints, &new_fps)?;
    }
    if let (Some(last_schema), Some((init_schema, init_ver))) =
        (manifest.schema_history.last(), runtime.initial_schema())
    {
        // Only treat `init_schema` as a candidate upgraded schema when its version is >= the
        // persisted latest version; during crash recovery after online DDL evolution, the fresh
        // runtime starts at its bootstrap schema_ver (< active_schema_ver) before `schema_history`
        // is restored.
        let ref_entry = if *init_ver >= last_schema.schema_ver {
            Some(last_schema)
        } else {
            manifest.schema_history.iter().find(|e| e.schema_ver == *init_ver)
        };
        if let Some(target_entry) = ref_entry {
            let persisted = import_schema_from_parquet(&target_entry.schema_parquet_bytes)?;
            for old_field in persisted.fields() {
                let Some(new_field) =
                    init_schema.fields().iter().find(|f| f.name() == old_field.name())
                else {
                    return Err(CoreError::SchemaConflict {
                        reason: format!(
                            "upgrade preflight rejected: persisted schema column '{}' missing in new runtime",
                            old_field.name()
                        ),
                    });
                };
                if new_field.data_type() != old_field.data_type() {
                    return Err(CoreError::SchemaConflict {
                        reason: format!(
                            "upgrade preflight rejected: column '{}' type changed {:?} -> {:?}",
                            old_field.name(),
                            old_field.data_type(),
                            new_field.data_type()
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

/// Pure structural compatibility check between persisted and candidate stateful operator schemas.
pub fn validate_operator_fingerprints(
    persisted: &[OperatorStateSchema],
    candidate: &[OperatorStateSchema],
) -> Result<(), CoreError> {
    if persisted.len() != candidate.len() {
        return Err(CoreError::SchemaConflict {
            reason: format!(
                "upgrade preflight rejected: stateful operator count changed {} -> {}",
                persisted.len(),
                candidate.len()
            ),
        });
    }
    for (idx, (old, new)) in persisted.iter().zip(candidate.iter()).enumerate() {
        if old.operator_kind != new.operator_kind {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: stateful slot {idx} kind changed '{}' -> '{}'",
                    old.operator_kind, new.operator_kind
                ),
            });
        }
        if old.key_columns != new.key_columns {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: '{}' key_columns changed {:?} -> {:?}",
                    old.operator_kind, old.key_columns, new.key_columns
                ),
            });
        }
        if old.config_compat_hash != new.config_compat_hash {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: '{}' structural config hash changed {:#018x} -> {:#018x}",
                    old.operator_kind, old.config_compat_hash, new.config_compat_hash
                ),
            });
        }
        let new_cols: BTreeSet<&str> = new.state_columns.iter().map(String::as_str).collect();
        for old_col in &old.state_columns {
            if !new_cols.contains(old_col.as_str()) {
                return Err(CoreError::SchemaConflict {
                    reason: format!(
                        "upgrade preflight rejected: '{}' state column '{}' removed or type changed",
                        old.operator_kind, old_col
                    ),
                });
            }
        }
    }
    Ok(())
}

impl CheckpointCoordinator {
    /// Configures bounded checkpoint retention (`1..=64` manifests including head `manifest.json`).
    pub fn with_retain_checkpoints(mut self, retain: usize) -> Self {
        self.retain_checkpoints = retain.clamp(1, 64);
        self
    }

    /// When enabled, `commit_epoch` / `publish_staged_epoch` records obsolete file paths in
    /// `take_pending_gc_paths()` strictly after atomic `manifest.json` durability so an L2
    /// async reaper thread can unlink them off the hot path.
    pub fn with_deferred_gc(mut self, enabled: bool) -> Self {
        self.deferred_gc = enabled;
        self
    }

    pub fn retain_checkpoints(&self) -> usize {
        self.retain_checkpoints
    }

    /// Drains obsolete paths queued strictly after the last durable `manifest.json` publish.
    pub fn take_pending_gc_paths(&mut self) -> Vec<PathBuf> {
        std::mem::take(&mut self.pending_gc_paths)
    }

    /// Loads `manifest.json` (if present) and validates startup upgrade compatibility against
    /// `runtime` without mutating any runtime or Mode-B state.
    pub fn preflight_upgrade_compat(
        &self,
        runtime: &DeterministicRingRuntime,
    ) -> Result<(), CoreError> {
        let path = self.manifest_path();
        if !path.exists() {
            return Ok(());
        }
        let raw = fs::read(&path)
            .map_err(|e| CoreError::StateStore(format!("read manifest.json: {e}")))?;
        let manifest: CheckpointManifest = serde_json::from_slice(&raw)
            .map_err(|e| CoreError::StateStore(format!("parse manifest.json: {e}")))?;
        manifest.verify_checksum()?;
        validate_manifest_upgrade_compat(&manifest, runtime)
    }

    /// Computes all obsolete group/epoch/history files and stray `*.tmp` files safe to unlink
    /// under `retain_checkpoints`, strictly excluding `manifest.json` and `manifest_staged_e*.json`.
    pub fn collect_gc_candidates(&self) -> Result<Vec<PathBuf>, CoreError> {
        let mut pinned = BTreeSet::new();
        pin_manifest_files(&self.manifest, &mut pinned);

        let history = list_history_manifests(&self.checkpoint_dir)?;
        let keep_hist = self.retain_checkpoints.saturating_sub(1);
        let split_at = history.len().saturating_sub(keep_hist);
        let mut candidates = Vec::new();

        for (_, obsolete_path) in &history[..split_at] {
            candidates.push(obsolete_path.clone());
        }
        for (_, retained_path) in &history[split_at..] {
            if let Ok(raw) = fs::read(retained_path) {
                if let Ok(m) = serde_json::from_slice::<CheckpointManifest>(&raw) {
                    if m.verify_checksum().is_ok() {
                        pin_manifest_files(&m, &mut pinned);
                    }
                }
            }
        }

        scan_unpinned_subdir(&self.checkpoint_dir, "groups", &pinned, &mut candidates)?;
        scan_unpinned_subdir(&self.checkpoint_dir, "committed", &pinned, &mut candidates)?;
        scan_unpinned_subdir(&self.checkpoint_dir, "dlq", &pinned, &mut candidates)?;

        // Stray *.tmp files at checkpoint root or history/ (strictly excluding manifest_staged_e*.json).
        for dir in [self.checkpoint_dir.clone(), self.checkpoint_dir.join(HISTORY_DIR)] {
            if let Ok(rd) = fs::read_dir(&dir) {
                for entry in rd.flatten() {
                    let path = entry.path();
                    if !path.is_file() {
                        continue;
                    }
                    let fname = entry.file_name();
                    let Some(name) = fname.to_str() else { continue };
                    if name == "manifest.json" || is_staged_manifest_name(name) {
                        continue;
                    }
                    if name.ends_with(".tmp") {
                        candidates.push(path);
                    }
                }
            }
        }

        candidates.sort();
        candidates.dedup();
        Ok(candidates)
    }

    /// Synchronously unlinks all safe GC candidates (for startup sweep or direct sync GC).
    pub fn sweep_gc_sync(&mut self) -> Result<usize, CoreError> {
        let paths = self.collect_gc_candidates()?;
        let mut removed = 0usize;
        for p in paths {
            match fs::remove_file(&p) {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    self.last_gc_error = Some(format!("gc remove {}: {e}", p.display()));
                }
            }
        }
        Ok(removed)
    }

    /// Executes post-publish GC strictly after `manifest.json` is atomically durable.
    pub(crate) fn finalize_post_publish_gc(&mut self) {
        match self.collect_gc_candidates() {
            Ok(paths) => {
                if self.deferred_gc {
                    self.pending_gc_paths.extend(paths);
                } else {
                    for p in paths {
                        if let Err(e) = fs::remove_file(&p) {
                            if e.kind() != ErrorKind::NotFound {
                                self.last_gc_error = Some(format!("gc remove {}: {e}", p.display()));
                            }
                        }
                    }
                }
            }
            Err(e) => {
                self.last_gc_error = Some(format!("collect_gc_candidates: {e}"));
            }
        }
    }
}
