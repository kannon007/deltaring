//! Mirrored Crash-Atomic Checkpoint Filesystem with Checksum-Verified Read-Repair
//! (`deltaring-state::checkpoint_mirror`).
//!
//! - Parallel primary + mirror `write_atomic` and `rename` via `std::thread::scope` (zero `tokio`).
//! - On mirror write error: `Warn` (default) increments `mirror_write_errors_total`, sets
//!   `mirror_lagging = true`, pauses mirror GC deletions, and catches up on the next healthy publish;
//!   `FailClosed` aborts the write immediately.
//! - On `read_verified`: if primary is missing (e.g. local disk wipe) or fails checksum validation,
//!   reads and verifies mirror; if valid, atomically repairs primary and increments
//!   `checkpoint_repairs_total`. If BOTH fail, returns `Err` (never proceeds with corrupt state).

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use crate::checkpoint_fs::{CheckpointFs, CheckpointMirrorStats, MirrorErrorPolicy};

/// Dual-replica [`CheckpointFs`] pairing a local primary with a secondary disk or object-store mirror.
#[derive(Debug)]
pub struct MirroredCheckpointFs {
    primary: Arc<dyn CheckpointFs>,
    mirror: Arc<dyn CheckpointFs>,
    policy: MirrorErrorPolicy,
    repairs_total: AtomicU64,
    write_errors_total: AtomicU64,
    mirror_lagging: AtomicBool,
}

impl MirroredCheckpointFs {
    pub fn new(
        primary: Arc<dyn CheckpointFs>,
        mirror: Arc<dyn CheckpointFs>,
        policy: MirrorErrorPolicy,
    ) -> Self {
        Self {
            primary,
            mirror,
            policy,
            repairs_total: AtomicU64::new(0),
            write_errors_total: AtomicU64::new(0),
            mirror_lagging: AtomicBool::new(false),
        }
    }

    pub fn primary(&self) -> &Arc<dyn CheckpointFs> {
        &self.primary
    }

    pub fn mirror(&self) -> &Arc<dyn CheckpointFs> {
        &self.mirror
    }

    pub fn policy(&self) -> MirrorErrorPolicy {
        self.policy
    }

    fn handle_mirror_write_err(&self, err: io::Error) -> io::Result<()> {
        self.write_errors_total.fetch_add(1, Ordering::Relaxed);
        self.mirror_lagging.store(true, Ordering::Release);
        match self.policy {
            MirrorErrorPolicy::Warn => Ok(()),
            MirrorErrorPolicy::FailClosed => Err(io::Error::new(
                err.kind(),
                format!("checkpoint mirror write failed (fail_closed): {err}"),
            )),
        }
    }
}

impl CheckpointFs for MirroredCheckpointFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        if self.primary.exists(rel_path)? {
            return Ok(true);
        }
        Ok(self.mirror.exists(rel_path).unwrap_or(false))
    }

    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        match self.primary.read(rel_path) {
            Ok(bytes) => Ok(bytes),
            Err(primary_err) => match self.mirror.read(rel_path) {
                Ok(mirror_bytes) => {
                    if self.primary.write_atomic(rel_path, &mirror_bytes).is_ok() {
                        self.repairs_total.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(mirror_bytes)
                }
                Err(mirror_err) => Err(io::Error::new(
                    primary_err.kind(),
                    format!("checkpoint read '{rel_path}' failed on primary ({primary_err}) and mirror ({mirror_err})"),
                )),
            },
        }
    }

    fn read_verified(
        &self,
        rel_path: &str,
        verify: &dyn Fn(&[u8]) -> Result<(), String>,
    ) -> io::Result<Vec<u8>> {
        let primary_err = match self.primary.read(rel_path) {
            Ok(bytes) => match verify(&bytes) {
                Ok(()) => return Ok(bytes),
                Err(msg) => msg,
            },
            Err(e) => e.to_string(),
        };

        match self.mirror.read(rel_path) {
            Ok(mirror_bytes) => match verify(&mirror_bytes) {
                Ok(()) => {
                    let _ = self.primary.write_atomic(rel_path, &mirror_bytes);
                    self.repairs_total.fetch_add(1, Ordering::Relaxed);
                    Ok(mirror_bytes)
                }
                Err(mirror_msg) => Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "checkpoint '{rel_path}' corrupt on BOTH primary ({primary_err}) and mirror ({mirror_msg})"
                    ),
                )),
            },
            Err(mirror_io) => Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "checkpoint '{rel_path}' unreadable/corrupt on primary ({primary_err}) and mirror ({mirror_io})"
                ),
            )),
        }
    }

    fn read_latest_verified(
        &self,
        rel_path: &str,
        verify_rank: &dyn Fn(&[u8]) -> Result<u64, String>,
    ) -> io::Result<Vec<u8>> {
        let p_res = self
            .primary
            .read(rel_path)
            .map_err(|e| e.to_string())
            .and_then(|b| verify_rank(&b).map(|rank| (b, rank)));
        let m_res = self
            .mirror
            .read(rel_path)
            .map_err(|e| e.to_string())
            .and_then(|b| verify_rank(&b).map(|rank| (b, rank)));
        match (p_res, m_res) {
            (Ok((p_bytes, p_rank)), Ok((m_bytes, m_rank))) => {
                if m_rank > p_rank {
                    let _ = self.primary.write_atomic(rel_path, &m_bytes);
                    self.repairs_total.fetch_add(1, Ordering::Relaxed);
                    Ok(m_bytes)
                } else {
                    if p_rank > m_rank {
                        self.mirror_lagging.store(true, Ordering::Release);
                    }
                    Ok(p_bytes)
                }
            }
            (Ok((p_bytes, _)), Err(_)) => {
                self.mirror_lagging.store(true, Ordering::Release);
                Ok(p_bytes)
            }
            (Err(_), Ok((m_bytes, _))) => {
                let _ = self.primary.write_atomic(rel_path, &m_bytes);
                self.repairs_total.fetch_add(1, Ordering::Relaxed);
                Ok(m_bytes)
            }
            (Err(p_err), Err(m_err)) => Err(io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "checkpoint '{rel_path}' corrupt/unreadable on BOTH primary ({p_err}) and mirror ({m_err})"
                ),
            )),
        }
    }

    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        let (p_res, m_res) = std::thread::scope(|s| {
            let h_mirror = s.spawn(|| self.mirror.write_atomic(rel_path, bytes));
            let p_r = self.primary.write_atomic(rel_path, bytes);
            let m_r = h_mirror.join().unwrap_or_else(|_| {
                Err(io::Error::other("mirror write thread panicked"))
            });
            (p_r, m_r)
        });
        p_res?;
        if let Err(m_err) = m_res {
            self.handle_mirror_write_err(m_err)?;
        }
        Ok(())
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        let (p_res, m_res) = std::thread::scope(|s| {
            let h_mirror = s.spawn(|| self.mirror.rename(from_rel, to_rel));
            let p_r = self.primary.rename(from_rel, to_rel);
            let m_r = h_mirror.join().unwrap_or_else(|_| {
                Err(io::Error::other("mirror rename thread panicked"))
            });
            (p_r, m_r)
        });
        p_res?;
        let m_final = match m_res {
            Ok(()) => Ok(()),
            Err(m_err)
                if m_err.kind() == ErrorKind::NotFound
                    && self.mirror_lagging.load(Ordering::Acquire) =>
            {
                match self.primary.read(to_rel) {
                    Ok(bytes) => self.mirror.write_atomic(to_rel, &bytes),
                    Err(_) => Err(m_err),
                }
            }
            Err(m_err) => Err(m_err),
        };
        if let Err(m_err) = m_final {
            self.handle_mirror_write_err(m_err)?;
        }
        Ok(())
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        self.primary.remove(rel_path)?;
        // Pause mirror GC deletions while lagging so older mirror manifests keep their referenced files.
        if !self.mirror_lagging.load(Ordering::Acquire) {
            if let Err(m_err) = self.mirror.remove(rel_path) {
                self.handle_mirror_write_err(m_err)?;
            }
        }
        Ok(())
    }

    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let p_list = self.primary.list_dir(rel_dir)?;
        // Avoid redundant remote list_prefix RPCs on healthy non-empty primary directories;
        // still fall back to mirror when primary is empty (wipe recovery) or lagging.
        if !p_list.is_empty() && !self.mirror_lagging.load(Ordering::Acquire) {
            return Ok(p_list);
        }
        let mut set: BTreeSet<String> = p_list.into_iter().collect();
        if let Ok(m_list) = self.mirror.list_dir(rel_dir) {
            set.extend(m_list);
        }
        Ok(set.into_iter().collect())
    }

    fn is_mirrored(&self) -> bool {
        true
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        CheckpointMirrorStats {
            checkpoint_repairs_total: self.repairs_total.load(Ordering::Relaxed),
            mirror_lagging: self.mirror_lagging.load(Ordering::Acquire),
            mirror_write_errors_total: self.write_errors_total.load(Ordering::Relaxed),
        }
    }

    fn catchup_mirror(&self, pinned_rel_paths: &[String]) -> io::Result<usize> {
        if !self.mirror_lagging.load(Ordering::Acquire) {
            return Ok(0);
        }
        let mut synced = 0usize;
        for rel in pinned_rel_paths {
            if !self.primary.exists(rel)? {
                continue;
            }
            let bytes = self.primary.read(rel)?;
            if let Err(e) = self.mirror.write_atomic(rel, &bytes) {
                self.write_errors_total.fetch_add(1, Ordering::Relaxed);
                return Err(e);
            }
            synced += 1;
        }
        self.mirror_lagging.store(false, Ordering::Release);
        Ok(synced)
    }

    fn local_root(&self) -> Option<&Path> {
        self.primary.local_root()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LocalCheckpointFs, ScopedTempDir};
    use std::sync::Mutex;

    #[derive(Debug, Default)]
    struct ToggleFailFs {
        inner: Mutex<std::collections::BTreeMap<String, Vec<u8>>>,
        fail_writes: AtomicBool,
    }

    impl CheckpointFs for ToggleFailFs {
        fn exists(&self, rel_path: &str) -> io::Result<bool> {
            Ok(self.inner.lock().unwrap().contains_key(rel_path))
        }
        fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
            self.inner
                .lock()
                .unwrap()
                .get(rel_path)
                .cloned()
                .ok_or_else(|| io::Error::new(ErrorKind::NotFound, rel_path))
        }
        fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
            if self.fail_writes.load(Ordering::Acquire) {
                return Err(io::Error::other("injected mirror write error"));
            }
            self.inner.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
            Ok(())
        }
        fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
            if self.fail_writes.load(Ordering::Acquire) {
                return Err(io::Error::other("injected mirror rename error"));
            }
            let mut g = self.inner.lock().unwrap();
            let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
            g.insert(to_rel.to_string(), v);
            Ok(())
        }
        fn remove(&self, rel_path: &str) -> io::Result<()> {
            if self.fail_writes.load(Ordering::Acquire) {
                return Err(io::Error::other("injected mirror remove error"));
            }
            self.inner.lock().unwrap().remove(rel_path);
            Ok(())
        }
        fn list_dir(&self, _rel_dir: &str) -> io::Result<Vec<String>> {
            Ok(self.inner.lock().unwrap().keys().cloned().collect())
        }
    }

    #[test]
    fn mirrored_fs_read_repair_stale_rank_and_lag_catchup() {
        let p_dir = ScopedTempDir::new("mirrored_p");
        let primary = Arc::new(LocalCheckpointFs::new(p_dir.path()));
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );

        // 1. Healthy dual write + primary bit-flip -> repaired from mirror.
        fs.write_atomic("f.bin", b"GOOD_V1").unwrap();
        primary.write_atomic("f.bin", b"CORRUPT").unwrap();
        let repaired = fs
            .read_verified("f.bin", &|b| if b == b"GOOD_V1" { Ok(()) } else { Err("bad".into()) })
            .unwrap();
        assert_eq!(repaired, b"GOOD_V1");
        assert_eq!(primary.read("f.bin").unwrap(), b"GOOD_V1");
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 1);

        // 2. Primary stale rank (lost rename) vs newer mirror -> mirror wins & repairs primary.
        primary.write_atomic("m.txt", b"4").unwrap();
        mirror.write_atomic("m.txt", b"5").unwrap();
        let latest = fs
            .read_latest_verified("m.txt", &|b| {
                std::str::from_utf8(b).map_err(|e| e.to_string())?.parse::<u64>().map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(latest, b"5");
        assert_eq!(primary.read("m.txt").unwrap(), b"5");
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 2);

        // 3. Mirror write outage pauses mirror remove, then catchup restores parity.
        mirror.fail_writes.store(true, Ordering::Release);
        fs.write_atomic("ep2.bin", b"E2").unwrap();
        assert!(fs.mirror_stats().mirror_lagging);
        assert_eq!(fs.mirror_stats().mirror_write_errors_total, 1);
        fs.remove("f.bin").unwrap();
        assert!(!primary.exists("f.bin").unwrap());
        assert!(mirror.exists("f.bin").unwrap(), "mirror GC must pause while lagging");

        mirror.fail_writes.store(false, Ordering::Release);
        assert_eq!(fs.catchup_mirror(&["ep2.bin".to_string()]).unwrap(), 1);
        assert!(!fs.mirror_stats().mirror_lagging);
        assert_eq!(mirror.read("ep2.bin").unwrap(), b"E2");

        // 4. Both corrupt -> explicit error.
        primary.write_atomic("ep2.bin", b"BAD1").unwrap();
        mirror.write_atomic("ep2.bin", b"BAD2").unwrap();
        assert!(fs.read_verified("ep2.bin", &|b| if b == b"E2" { Ok(()) } else { Err("bad".into()) }).is_err());
    }

    #[test]
    fn mirrored_fs_fail_closed_aborts_on_mirror_error() {
        let p_dir = ScopedTempDir::new("mirrored_fc");
        let primary = Arc::new(LocalCheckpointFs::new(p_dir.path()));
        let mirror = Arc::new(ToggleFailFs::default());
        mirror.fail_writes.store(true, Ordering::Release);
        let fs = MirroredCheckpointFs::new(primary, mirror, MirrorErrorPolicy::FailClosed);
        assert!(fs.write_atomic("manifest.json", b"{}").is_err());
        assert!(fs.mirror_stats().mirror_lagging);
        assert_eq!(fs.mirror_stats().mirror_write_errors_total, 1);
    }
}
