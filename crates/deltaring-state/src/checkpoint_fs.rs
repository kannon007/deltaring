//! Pluggable Crash-Atomic Checkpoint Filesystem Contract (`deltaring-state::checkpoint_fs`).
//!
//! Decouples `deltaring-ring::CheckpointCoordinator` and `deltaring-connector::FsSyncCheckpointStore`
//! from raw `std::fs` calls so the same code runs identically over:
//! - [`LocalCheckpointFs`]: standard atomic write + `sync_all` + `rename` + Unix parent-dir `fsync`.
//! - [`MirroredCheckpointFs`](crate::MirroredCheckpointFs): parallel primary + mirror writes with
//!   checksum-verified read-repair and lagging-mirror catchup.
//! - L2 object-store mirrors (`ObjectStoreCheckpointFs`) and S3 DST virtual fault-injecting disks.

#![forbid(unsafe_code)]

use std::fmt;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::fs_atomic::{sync_parent_dir, write_file_atomic};

/// Policy when a secondary checkpoint mirror fails during write or rename.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MirrorErrorPolicy {
    /// Log/count the error, mark `mirror_lagging = true`, and allow primary commit to proceed.
    #[default]
    Warn,
    /// Treat mirror write/rename failure as fatal for the epoch (fail closed).
    FailClosed,
}

/// Live observability counters exported to `status.json` and `/metrics`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointMirrorStats {
    #[serde(default)]
    pub checkpoint_repairs_total: u64,
    #[serde(default)]
    pub mirror_lagging: bool,
    #[serde(default)]
    pub mirror_write_errors_total: u64,
}

#[inline]
fn has_ascii_drive_prefix(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':'
}

/// Normalizes a relative checkpoint path (`\` -> `/`, strips leading `/`), rejecting NUL bytes,
/// `..` traversal, ASCII drive prefixes, and OS path prefixes (`Component::Prefix`).
pub fn normalize_checkpoint_rel_path(rel: &str) -> io::Result<String> {
    if rel.as_bytes().contains(&0) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("NUL byte forbidden in checkpoint path '{rel}'"),
        ));
    }
    let clean = rel.replace('\\', "/");
    if has_ascii_drive_prefix(rel)
        || has_ascii_drive_prefix(&clean)
        || Path::new(rel)
            .components()
            .any(|c| matches!(c, Component::Prefix(_)))
        || Path::new(&clean)
            .components()
            .any(|c| matches!(c, Component::Prefix(_)))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("drive or path prefix forbidden in checkpoint path '{rel}'"),
        ));
    }
    let trimmed = clean.trim_start_matches('/');
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("path traversal '..' forbidden in checkpoint path '{rel}'"),
            ));
        }
        if has_ascii_drive_prefix(seg) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                format!("drive prefix segment '{seg}' forbidden in checkpoint path '{rel}'"),
            ));
        }
        parts.push(seg);
    }
    Ok(parts.join("/"))
}

/// Normalizes a relative checkpoint file path, additionally rejecting empty paths.
pub fn normalize_checkpoint_file_rel_path(rel: &str) -> io::Result<String> {
    let norm = normalize_checkpoint_rel_path(rel)?;
    if norm.is_empty() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "empty checkpoint file path",
        ));
    }
    Ok(norm)
}

/// Integrity verifier callback `(rel_path, bytes) -> Result<(), String>` for verified mirror syncs.
pub type CheckpointFileVerifier<'a> = dyn Fn(&str, &[u8]) -> Result<(), String> + 'a;

/// Pluggable relative-path filesystem abstraction for ring & sync checkpoints (`S2` / `S3` DST).
pub trait CheckpointFs: Send + Sync + fmt::Debug {
    fn exists(&self, rel_path: &str) -> io::Result<bool>;
    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>>;
    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()>;
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()>;
    fn remove(&self, rel_path: &str) -> io::Result<()>;

    /// Lists immediate file names (NOT full paths) directly inside `rel_dir` (`""` = root), sorted.
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>>;

    /// Reads `rel_path` and validates its bytes via `verify`.
    ///
    /// Mirrored implementations override this to automatically fall back to the mirror replica,
    /// verify it, and atomically repair the primary replica on corruption or local-disk loss.
    fn read_verified(
        &self,
        rel_path: &str,
        verify: &dyn Fn(&[u8]) -> Result<(), String>,
    ) -> io::Result<Vec<u8>> {
        let bytes = self.read(rel_path)?;
        verify(&bytes).map_err(|msg| io::Error::new(ErrorKind::InvalidData, msg))?;
        Ok(bytes)
    }

    /// Reads `rel_path`, verifies integrity, and checks a monotonic freshness rank (e.g. epoch).
    ///
    /// Mirrored backends compare primary vs mirror ranks so a lost rename / stale manifest on
    /// primary is repaired from the newer valid mirror, while a lagging mirror is flagged.
    fn read_latest_verified(
        &self,
        rel_path: &str,
        verify_rank: &dyn Fn(&[u8]) -> Result<u64, String>,
    ) -> io::Result<Vec<u8>> {
        let bytes = self.read(rel_path)?;
        let _ = verify_rank(&bytes).map_err(|msg| io::Error::new(ErrorKind::InvalidData, msg))?;
        Ok(bytes)
    }

    /// Returns whether this backend wraps an active secondary mirror.
    fn is_mirrored(&self) -> bool {
        false
    }

    /// Returns live mirror repair / lag / error counters (`status.json` & `/metrics`).
    fn mirror_stats(&self) -> CheckpointMirrorStats {
        CheckpointMirrorStats::default()
    }

    /// Re-syncs all `pinned_rel_paths` from primary to mirror when `mirror_lagging` is set.
    /// Returns the number of files successfully synced.
    fn catchup_mirror(&self, _pinned_rel_paths: &[String]) -> io::Result<usize> {
        Ok(0)
    }

    /// Re-syncs all `pinned_rel_paths` from primary to mirror when `mirror_lagging` is set,
    /// validating every file via `verify(rel_path, bytes)` before writing to the mirror.
    /// Returns the number of files successfully synced.
    fn catchup_mirror_verified(
        &self,
        pinned_rel_paths: &[String],
        _verify: &CheckpointFileVerifier<'_>,
    ) -> io::Result<usize> {
        self.catchup_mirror(pinned_rel_paths)
    }

    /// Ensures every primary file in `pinned_rel_paths` exists identically on the mirror replica
    /// (syncing missing or mismatched files even when `mirror_lagging` is currently `false`).
    /// Returns the number of files written to the mirror.
    fn ensure_mirror_has(&self, _pinned_rel_paths: &[String]) -> io::Result<usize> {
        Ok(0)
    }

    /// Ensures every file in `pinned_rel_paths` exists identically on the mirror replica,
    /// validating every file via `verify(rel_path, bytes)` before writing to the mirror.
    /// Returns the number of files written to the mirror.
    fn ensure_mirror_has_verified(
        &self,
        pinned_rel_paths: &[String],
        _verify: &CheckpointFileVerifier<'_>,
    ) -> io::Result<usize> {
        self.ensure_mirror_has(pinned_rel_paths)
    }

    /// Signals the start of a full post-publish GC sweep so mirrored backends can verify listing completeness.
    fn begin_mirror_gc_sweep(&self) {}

    /// Clears deferred mirror GC scan state when a full post-publish GC sweep completes cleanly.
    fn finish_mirror_gc_sweep(&self, _clean: bool) {}

    /// Optional local directory root (present for local-disk primaries).
    fn local_root(&self) -> Option<&Path> {
        None
    }
}

/// Crash-atomic local filesystem implementation preserving exact legacy `fs_atomic` behavior.
#[derive(Clone, Debug)]
pub struct LocalCheckpointFs {
    root: PathBuf,
}

impl LocalCheckpointFs {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn resolve_file(&self, rel_path: &str) -> io::Result<PathBuf> {
        let norm = normalize_checkpoint_file_rel_path(rel_path)?;
        Ok(self.root.join(norm))
    }

    fn resolve_dir(&self, rel_dir: &str) -> io::Result<PathBuf> {
        let norm = normalize_checkpoint_rel_path(rel_dir)?;
        Ok(if norm.is_empty() { self.root.clone() } else { self.root.join(norm) })
    }
}

impl CheckpointFs for LocalCheckpointFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        Ok(self.resolve_file(rel_path)?.is_file())
    }

    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        fs::read(self.resolve_file(rel_path)?)
    }

    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        write_file_atomic(&self.resolve_file(rel_path)?, bytes)
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        let src = self.resolve_file(from_rel)?;
        let dst = self.resolve_file(to_rel)?;
        if let Some(parent) = dst.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::rename(&src, &dst)?;
        sync_parent_dir(&dst)
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        let path = self.resolve_file(rel_path)?;
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let dir = self.resolve_dir(rel_dir)?;
        let entries = match fs::read_dir(&dir) {
            Ok(rd) => rd,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        let mut names = Vec::new();
        for ent in entries {
            let ent = ent?;
            if ent.path().is_file() {
                if let Some(name) = ent.file_name().to_str() {
                    names.push(name.to_string());
                }
            }
        }
        names.sort();
        Ok(names)
    }

    fn local_root(&self) -> Option<&Path> {
        Some(&self.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScopedTempDir;

    #[test]
    fn local_checkpoint_fs_roundtrips_and_blocks_traversal() {
        let dir = ScopedTempDir::new("ckpt_fs_local");
        let fs = LocalCheckpointFs::new(dir.path());
        assert!(!fs.exists("manifest.json").unwrap());
        fs.write_atomic("groups/g0.parquet", b"payload").unwrap();
        assert!(fs.exists("groups/g0.parquet").unwrap());
        assert_eq!(fs.read("groups/g0.parquet").unwrap(), b"payload");
        assert_eq!(fs.list_dir("groups").unwrap(), vec!["g0.parquet".to_string()]);
        fs.rename("groups/g0.parquet", "groups/g1.parquet").unwrap();
        assert!(!fs.exists("groups/g0.parquet").unwrap());
        assert_eq!(fs.read("groups/g1.parquet").unwrap(), b"payload");
        fs.remove("groups/g1.parquet").unwrap();
        assert!(!fs.exists("groups/g1.parquet").unwrap());

        assert!(fs.write_atomic("../escape.json", b"bad").is_err());
    }
}
