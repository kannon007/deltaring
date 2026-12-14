//! Crash-atomic filesystem helpers (`deltaring-state::fs_atomic`).
//!
//! Guarantees write -> `sync_all` -> atomic `rename` -> Unix parent-directory `fsync`
//! with zero swallowed I/O errors.

#![forbid(unsafe_code)]

#[cfg(unix)]
use std::fs::File;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn unique_tmp_path(target: &Path) -> PathBuf {
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let name = target.file_name().and_then(|s| s.to_str()).unwrap_or("deltaring");
    target.with_file_name(format!(".{name}.{pid}.{seq}.tmp"))
}

/// Fsyncs the parent directory of `path` on Unix so `rename`/`hard_link` entries survive power loss.
///
/// Maps empty relative `parent()` (`""`) to `"."` so relative filenames never fail with `ENOENT`.
/// On Windows, NTFS metadata updates on `MoveFileEx`/`rename` are journaled by the filesystem.
pub fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let dir = File::open(parent)?;
        dir.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// Writes `bytes` to a unique sibling temp file, calls `sync_all`, atomically renames onto
/// `target`, and fsyncs the parent directory on Unix. Cleans up temp files on failure.
pub fn write_file_atomic(target: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(parent) = target.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let tmp = unique_tmp_path(target);
    let write_res = (|| -> io::Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp, target) {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    sync_parent_dir(target)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScopedTempDir;

    #[test]
    fn write_file_atomic_and_sync_parent_dir_work_on_nested_and_relative_paths() {
        let dir = ScopedTempDir::new("fs_atomic_basic");
        let target = dir.path().join("nested").join("manifest.json");
        write_file_atomic(&target, b"{\"v\":1}").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"v\":1}");
        write_file_atomic(&target, b"{\"v\":2}").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"v\":2}");
        sync_parent_dir(Path::new("relative_only.json")).unwrap();
    }
}
