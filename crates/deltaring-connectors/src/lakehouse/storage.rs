//! Synchronous Object Storage Abstraction (`SyncObjectBackend`), `LocalFsBackend`,
//! and Optional `object_store` Bridge (`deltaring-connectors::lakehouse::storage`).
//!
//! Zero `tokio` required for Local FS or pure-sync S3 (`S3SyncBackend`).

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_core::deterministic_hash64;
use deltaring_state::{normalize_checkpoint_rel_path, sync_parent_dir, write_file_atomic};

use crate::error::LakehouseError;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);
const STALE_CAS_CLAIM_AGE: Duration = Duration::from_secs(60);

/// Lightweight object metadata returned by [`SyncObjectBackend::head`] and [`SyncObjectBackend::list_prefix`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMetaInfo {
    /// Relative key under the backend's root (always forward-slash normalized, no leading `/`).
    pub key: String,
    pub size: u64,
    pub last_modified_ms: Option<i64>,
}

/// Pure-sync object storage contract shared by Iceberg v2, Iceberg REST data I/O,
/// Object-Store Parquet/CSV Files Source/Sink, and Commercial C4 Compactor/Orphan GC.
pub trait SyncObjectBackend: Send + Sync + std::fmt::Debug {
    /// Canonical URI prefix of this backend root (e.g. `file:///...` or `s3://bucket/prefix`).
    fn root_uri(&self) -> &str;
    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError>;
    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError>;
    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError>;
    fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), LakehouseError>;
    /// Atomic create-if-absent CAS upload, mapping existing-target races to
    /// [`LakehouseError::OptimisticLockConflict`].
    fn put_if_absent(
        &self,
        rel_path: &str,
        bytes: &[u8],
        expected_version: u64,
        next_version: u64,
    ) -> Result<(), LakehouseError>;
    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError>;
    /// Lists all objects under `prefix` sorted lexicographically by relative key.
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError>;
}

pub(crate) fn normalize_rel_path(rel: &str) -> Result<String, LakehouseError> {
    normalize_checkpoint_rel_path(rel)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))
}

pub(crate) fn normalize_list_prefix(prefix: &str) -> Result<String, LakehouseError> {
    let trailing_slash = prefix.ends_with('/') || prefix.ends_with('\\');
    let norm = normalize_rel_path(prefix)?;
    if trailing_slash && !norm.is_empty() {
        Ok(format!("{norm}/"))
    } else {
        Ok(norm)
    }
}

pub(crate) fn local_root_uri(root: &Path) -> Result<String, LakehouseError> {
    let abs = if root.is_absolute() { root.to_path_buf() } else { std::env::current_dir()?.join(root) };
    let canonical = fs::canonicalize(&abs).unwrap_or(abs);
    let raw = canonical.to_string_lossy();
    let stripped = if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        format!("//{unc}")
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw.into_owned()
    };
    let slashed = stripped.replace('\\', "/");
    Ok(format!("file:///{}", slashed.trim_start_matches('/').trim_end_matches('/')))
}

/// Pure-sync local filesystem backend using atomic temp+rename and hard-link CAS.
#[derive(Clone, Debug)]
pub struct LocalFsBackend {
    root: PathBuf,
    uri: String,
}

impl LocalFsBackend {
    pub fn open_or_create(root: impl Into<PathBuf>) -> Result<Self, LakehouseError> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        let uri = local_root_uri(&root)?;
        Ok(Self { root, uri })
    }

    pub fn open_existing(root: impl Into<PathBuf>) -> Result<Self, LakehouseError> {
        let root = root.into();
        let uri = local_root_uri(&root)?;
        Ok(Self { root, uri })
    }

    pub fn root_path(&self) -> &Path {
        &self.root
    }

    fn resolve(&self, rel_path: &str) -> Result<PathBuf, LakehouseError> {
        let norm = normalize_rel_path(rel_path)?;
        if norm.is_empty() {
            return Err(LakehouseError::InvalidInput("empty relative object key".into()));
        }
        Ok(self.root.join(norm))
    }
}

fn write_cas_hardlink(
    target: &Path,
    bytes: &[u8],
    expected_v: u64,
    next_v: u64,
) -> Result<(), LakehouseError> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tag = deterministic_hash64(bytes) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let name = target.file_name().and_then(|s| s.to_str()).unwrap_or("deltaring");
    let tmp = target.with_file_name(format!(".{name}.{}.{tag:016x}.tmp", std::process::id()));

    let write_res = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(LakehouseError::Io(e));
    }

    let conflict = || LakehouseError::OptimisticLockConflict {
        expected_version: expected_v,
        next_version: next_v,
    };
    match fs::hard_link(&tmp, target) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp);
            sync_parent_dir(target).map_err(LakehouseError::Io)
        }
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp);
            Err(conflict())
        }
        Err(e) if e.kind() == ErrorKind::Unsupported => {
            write_cas_dir_claim(target, &tmp, expected_v, next_v)
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp);
            Err(LakehouseError::Io(e))
        }
    }
}

pub(crate) fn cas_claim_dir_path(target: &Path) -> PathBuf {
    let name = target.file_name().and_then(|s| s.to_str()).unwrap_or("deltaring");
    target
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".cas_{name}.claim"))
}

fn try_reclaim_stale_cas_claim(claim: &Path, stale_age: Duration) -> bool {
    let Ok(meta) = fs::metadata(claim) else {
        return true;
    };
    let Ok(mtime) = meta.modified() else {
        return false;
    };
    let Ok(age) = SystemTime::now().duration_since(mtime) else {
        return false;
    };
    if age < stale_age {
        return false;
    }
    match fs::remove_dir(claim) {
        Ok(()) => true,
        Err(e) => e.kind() == ErrorKind::NotFound,
    }
}

/// Fallback CAS claim directory used only when `hard_link` returns `ErrorKind::Unsupported`.
/// Reclaims `.cas_<name>.claim` dirs older than `STALE_CAS_CLAIM_AGE` (60s) to recover from
/// crashes; trade-off: a writer stalled >60s between `create_dir` and `rename` could race reclaim,
/// which is strictly rarer than permanent deadlock on hard-link-less filesystems.
pub(crate) fn write_cas_dir_claim(
    target: &Path,
    tmp: &Path,
    expected_v: u64,
    next_v: u64,
) -> Result<(), LakehouseError> {
    write_cas_dir_claim_with_stale_age(target, tmp, expected_v, next_v, STALE_CAS_CLAIM_AGE)
}

pub(crate) fn write_cas_dir_claim_with_stale_age(
    target: &Path,
    tmp: &Path,
    expected_v: u64,
    next_v: u64,
    stale_age: Duration,
) -> Result<(), LakehouseError> {
    let conflict = || LakehouseError::OptimisticLockConflict {
        expected_version: expected_v,
        next_version: next_v,
    };
    let claim = cas_claim_dir_path(target);
    let mut claimed = false;
    for attempt in 0..2 {
        match fs::create_dir(&claim) {
            Ok(()) => {
                claimed = true;
                break;
            }
            Err(e2) if e2.kind() == ErrorKind::AlreadyExists => {
                if attempt == 0 && try_reclaim_stale_cas_claim(&claim, stale_age) {
                    continue;
                }
                let _ = fs::remove_file(tmp);
                return Err(conflict());
            }
            Err(e2) => {
                let _ = fs::remove_file(tmp);
                return Err(LakehouseError::Io(e2));
            }
        }
    }
    if !claimed {
        let _ = fs::remove_file(tmp);
        return Err(conflict());
    }
    let res = if target.exists() {
        let _ = fs::remove_file(tmp);
        Err(conflict())
    } else if let Err(e2) = fs::rename(tmp, target) {
        let _ = fs::remove_file(tmp);
        Err(LakehouseError::Io(e2))
    } else {
        sync_parent_dir(target).map_err(LakehouseError::Io)
    };
    let _ = fs::remove_dir(&claim);
    res
}

fn walk_local_dir(
    root: &Path,
    dir: &Path,
    prefix: &str,
    out: &mut Vec<ObjectMetaInfo>,
) -> Result<(), LakehouseError> {
    let rd = match fs::read_dir(dir) {
        Ok(r) => r,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(LakehouseError::Io(e)),
    };
    for ent in rd {
        let ent = match ent {
            Ok(e) => e,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(LakehouseError::Io(e)),
        };
        let path = ent.path();
        let meta = match ent.metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(LakehouseError::Io(e)),
        };
        if meta.is_dir() {
            if !prefix.is_empty() {
                let rel_dir = path
                    .strip_prefix(root)
                    .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?
                    .to_string_lossy()
                    .replace('\\', "/");
                let dir_slash = format!("{rel_dir}/");
                if !dir_slash.starts_with(prefix) && !prefix.starts_with(&dir_slash) {
                    continue;
                }
            }
            walk_local_dir(root, &path, prefix, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");
            if prefix.is_empty() || rel.starts_with(prefix) {
                let mtime_ms = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as i64);
                out.push(ObjectMetaInfo { key: rel, size: meta.len(), last_modified_ms: mtime_ms });
            }
        }
    }
    Ok(())
}

impl SyncObjectBackend for LocalFsBackend {
    fn root_uri(&self) -> &str {
        &self.uri
    }

    fn get(&self, rel_path: &str) -> Result<Vec<u8>, LakehouseError> {
        Ok(fs::read(self.resolve(rel_path)?)?)
    }

    fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        match fs::read(self.resolve(rel_path)?) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(LakehouseError::Io(e)),
        }
    }

    fn head(&self, rel_path: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        let norm = normalize_rel_path(rel_path)?;
        let path = self.resolve(&norm)?;
        match fs::metadata(&path) {
            Ok(m) if m.is_file() => {
                let mtime_ms = m
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_millis() as i64);
                Ok(Some(ObjectMetaInfo { key: norm, size: m.len(), last_modified_ms: mtime_ms }))
            }
            Ok(_) => Ok(None),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(LakehouseError::Io(e)),
        }
    }

    fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        let path = self.resolve(rel_path)?;
        write_file_atomic(&path, bytes).map_err(LakehouseError::Io)
    }

    fn put_if_absent(
        &self,
        rel_path: &str,
        bytes: &[u8],
        expected_version: u64,
        next_version: u64,
    ) -> Result<(), LakehouseError> {
        let path = self.resolve(rel_path)?;
        write_cas_hardlink(&path, bytes, expected_version, next_version)
    }

    fn delete(&self, rel_path: &str) -> Result<(), LakehouseError> {
        let path = self.resolve(rel_path)?;
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(LakehouseError::Io(e)),
        }
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let norm_prefix = normalize_list_prefix(prefix)?;
        let start_dir = if norm_prefix.is_empty() {
            self.root.clone()
        } else if let Some(dir_rel) = norm_prefix.strip_suffix('/') {
            let p = self.root.join(dir_rel);
            if p.is_dir() { p } else { return Ok(Vec::new()); }
        } else {
            let p = self.root.join(&norm_prefix);
            p.parent().unwrap_or(&self.root).to_path_buf()
        };
        let mut out = Vec::new();
        walk_local_dir(&self.root, &start_dir, &norm_prefix, &mut out)?;
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    #[test]
    fn cas_dir_claim_is_target_keyed_and_mutually_exclusive() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_cas_claim_{}_{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let target = dir.join("v1.metadata.json");
        assert_eq!(cas_claim_dir_path(&target), dir.join(".cas_v1.metadata.json.claim"));

        let workers = 8usize;
        let barrier = Arc::new(Barrier::new(workers));
        let results: Vec<Result<(), LakehouseError>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..workers)
                .map(|i| {
                    let b = Arc::clone(&barrier);
                    let t = target.clone();
                    let d = dir.clone();
                    s.spawn(move || {
                        let tmp = d.join(format!(".tmp_{i}"));
                        fs::write(&tmp, format!("writer-{i}").as_bytes()).unwrap();
                        b.wait();
                        write_cas_dir_claim(&t, &tmp, 0, 1)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let winners = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| matches!(r, Err(LakehouseError::OptimisticLockConflict { .. })))
            .count();
        assert_eq!(winners, 1, "exactly one concurrent CAS writer may win: {results:?}");
        assert_eq!(conflicts, workers - 1, "all losing writers must observe OptimisticLockConflict");
        assert!(!cas_claim_dir_path(&target).exists(), "claim dir must be cleaned up");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_prefix_preserves_trailing_slash_boundary() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_list_pfx_{}_{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let be = LocalFsBackend::open_or_create(&dir).unwrap();
        be.put("data_backup/keep.parquet", b"sib").unwrap();
        be.put("metadata_bak/keep.json", b"sib").unwrap();

        // Trailing '/' when 'data/' does not exist MUST NOT return 'data_backup/keep.parquet'!
        assert!(be.list_prefix("data/").unwrap().is_empty());
        assert!(be.list_prefix("metadata/").unwrap().is_empty());

        be.put("data/live.parquet", b"live").unwrap();
        let listed: Vec<String> = be.list_prefix("data/").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(listed, vec!["data/live.parquet"]);

        // Non-slash file-name prefix still matches files starting with that prefix.
        be.put("data/part_01.parquet", b"p1").unwrap();
        let parts: Vec<String> = be.list_prefix("data/part_").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(parts, vec!["data/part_01.parquet"]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn list_prefix_without_trailing_slash_matches_s3_semantics_when_dir_exists() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_list_pfx_sib_{}_{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let be = LocalFsBackend::open_or_create(&dir).unwrap();
        be.put("orders/a.parquet", b"a").unwrap();
        be.put("orders_2026.parquet", b"s1").unwrap();
        be.put("orders_archive/b.parquet", b"s2").unwrap();
        be.put("other/c.parquet", b"other").unwrap();
        be.put("sub/orders/x.parquet", b"x").unwrap();
        be.put("sub/orders_2.parquet", b"x2").unwrap();
        be.put("sub/orders_old/y.parquet", b"y").unwrap();
        be.put("sub/other/z.parquet", b"z").unwrap();

        let no_slash: Vec<String> = be.list_prefix("orders").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(no_slash, vec!["orders/a.parquet", "orders_2026.parquet", "orders_archive/b.parquet"]);

        let with_slash: Vec<String> = be.list_prefix("orders/").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(with_slash, vec!["orders/a.parquet"]);

        let nested_no_slash: Vec<String> = be.list_prefix("sub/orders").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(nested_no_slash, vec!["sub/orders/x.parquet", "sub/orders_2.parquet", "sub/orders_old/y.parquet"]);

        let nested_slash: Vec<String> = be.list_prefix("sub/orders/").unwrap().into_iter().map(|m| m.key).collect();
        assert_eq!(nested_slash, vec!["sub/orders/x.parquet"]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_cas_claim_recovers_after_crash() {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_stale_cas_{}_{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let target = dir.join("v2.metadata.json");
        let claim = cas_claim_dir_path(&target);
        fs::create_dir(&claim).unwrap();
        let tmp = dir.join(".tmp_recover");
        fs::write(&tmp, b"recovered").unwrap();
        // Fresh claim with 60s threshold must conflict.
        assert!(matches!(
            write_cas_dir_claim_with_stale_age(&target, &tmp, 1, 2, Duration::from_secs(60)),
            Err(LakehouseError::OptimisticLockConflict { .. })
        ));
        assert!(claim.exists());
        // With zero stale age, orphaned claim is reclaimed and write succeeds.
        fs::write(&tmp, b"recovered").unwrap();
        write_cas_dir_claim_with_stale_age(&target, &tmp, 1, 2, Duration::ZERO).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"recovered");
        assert!(!claim.exists());
        let _ = fs::remove_dir_all(&dir);
    }
}
