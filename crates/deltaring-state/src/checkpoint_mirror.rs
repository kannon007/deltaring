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

use crate::checkpoint_fs::{
    CheckpointFileVerifier, CheckpointFs, CheckpointMirrorStats, MirrorErrorPolicy,
};

pub(crate) fn is_commit_manifest(rel_path: &str) -> bool {
    let norm = rel_path.replace('\\', "/");
    let trimmed = norm.trim_start_matches('/');
    trimmed == "manifest.json" || trimmed == "sync_manifest.json"
}

pub(crate) fn is_staged_manifest(rel_path: &str) -> bool {
    let norm = rel_path.replace('\\', "/");
    let trimmed = norm.trim_start_matches('/');
    !trimmed.contains('/') && trimmed.starts_with("manifest_staged_e") && trimmed.ends_with(".json")
}

fn read_existing_opt(fs: &dyn CheckpointFs, rel_path: &str) -> io::Result<Option<Vec<u8>>> {
    match fs.read(rel_path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Dual-replica [`CheckpointFs`] pairing a local primary with a secondary disk or object-store mirror.
#[derive(Debug)]
pub struct MirroredCheckpointFs {
    pub(crate) primary: Arc<dyn CheckpointFs>,
    pub(crate) mirror: Arc<dyn CheckpointFs>,
    policy: MirrorErrorPolicy,
    pub(crate) repairs_total: AtomicU64,
    pub(crate) write_errors_total: AtomicU64,
    pub(crate) mirror_lagging: AtomicBool,
    pub(crate) mirror_gc_pending: AtomicBool,
    mirror_gc_list_err: AtomicBool,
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
            mirror_gc_pending: AtomicBool::new(true),
            mirror_gc_list_err: AtomicBool::new(false),
        }
    }

    pub fn primary(&self) -> &Arc<dyn CheckpointFs> { &self.primary }
    pub fn mirror(&self) -> &Arc<dyn CheckpointFs> { &self.mirror }
    pub fn policy(&self) -> MirrorErrorPolicy { self.policy }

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

    fn repair_primary(&self, rel_path: &str, bytes: &[u8]) {
        if self.primary.write_atomic(rel_path, bytes).is_ok() {
            self.repairs_total.fetch_add(1, Ordering::Relaxed);
        }
        self.mirror_gc_pending.store(true, Ordering::Release);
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
                    self.repair_primary(rel_path, &mirror_bytes);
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
                    self.repair_primary(rel_path, &mirror_bytes);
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
                    self.repair_primary(rel_path, &m_bytes);
                    Ok(m_bytes)
                } else {
                    if p_rank > m_rank {
                        self.mirror_lagging.store(true, Ordering::Release);
                        self.mirror_gc_pending.store(true, Ordering::Release);
                    }
                    Ok(p_bytes)
                }
            }
            (Ok((p_bytes, _)), Err(_)) => {
                self.mirror_lagging.store(true, Ordering::Release);
                self.mirror_gc_pending.store(true, Ordering::Release);
                Ok(p_bytes)
            }
            (Err(_), Ok((m_bytes, _))) => {
                self.repair_primary(rel_path, &m_bytes);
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
        let is_manifest = is_commit_manifest(rel_path) || is_staged_manifest(rel_path);
        match self.policy {
            MirrorErrorPolicy::FailClosed => {
                if is_manifest && self.mirror_lagging.load(Ordering::Acquire) {
                    return Err(io::Error::other(format!(
                        "checkpoint mirror is lagging; catchup_mirror required before fail_closed commit of '{rel_path}'"
                    )));
                }
                let prev_primary = read_existing_opt(self.primary.as_ref(), rel_path)?;
                self.primary.write_atomic(rel_path, bytes)?;
                if let Err(m_err) = self.mirror.write_atomic(rel_path, bytes) {
                    match prev_primary {
                        Some(old) => { let _ = self.primary.write_atomic(rel_path, &old); }
                        None => { let _ = self.primary.remove(rel_path); }
                    }
                    return self.handle_mirror_write_err(m_err);
                }
                Ok(())
            }
            MirrorErrorPolicy::Warn if is_manifest => {
                self.primary.write_atomic(rel_path, bytes)?;
                // Withhold mirror commit/staged manifest writes while lagging until catchup syncs data files first.
                if !self.mirror_lagging.load(Ordering::Acquire) {
                    if let Err(m_err) = self.mirror.write_atomic(rel_path, bytes) {
                        self.mirror_gc_pending.store(true, Ordering::Release);
                        self.handle_mirror_write_err(m_err)?;
                    }
                } else {
                    self.mirror_gc_pending.store(true, Ordering::Release);
                }
                Ok(())
            }
            MirrorErrorPolicy::Warn => {
                let (p_res, m_res) = std::thread::scope(|s| {
                    let h_mirror = s.spawn(|| self.mirror.write_atomic(rel_path, bytes));
                    let p_r = self.primary.write_atomic(rel_path, bytes);
                    let m_r = h_mirror.join().unwrap_or_else(|_| {
                        Err(io::Error::other("mirror write thread panicked"))
                    });
                    (p_r, m_r)
                });
                if let Err(p_err) = p_res {
                    if m_res.is_ok() {
                        match read_existing_opt(self.primary.as_ref(), rel_path) {
                            Ok(Some(old)) => { let _ = self.mirror.write_atomic(rel_path, &old); }
                            Ok(None) => { let _ = self.mirror.remove(rel_path); }
                            Err(_) => { self.mirror_lagging.store(true, Ordering::Release); }
                        }
                        self.mirror_gc_pending.store(true, Ordering::Release);
                    }
                    return Err(p_err);
                }
                if let Err(m_err) = m_res {
                    self.handle_mirror_write_err(m_err)?;
                }
                Ok(())
            }
        }
    }

    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        let is_manifest = is_commit_manifest(to_rel);
        match self.policy {
            MirrorErrorPolicy::FailClosed => {
                if is_manifest && self.mirror_lagging.load(Ordering::Acquire) {
                    return Err(io::Error::other(format!(
                        "checkpoint mirror is lagging; catchup_mirror required before fail_closed rename to '{to_rel}'"
                    )));
                }
                let prev_primary = read_existing_opt(self.primary.as_ref(), to_rel)?;
                self.primary.rename(from_rel, to_rel)?;
                if let Err(m_err) = self.mirror.rename(from_rel, to_rel) {
                    if let Ok(moved) = self.primary.read(to_rel) {
                        let _ = self.primary.write_atomic(from_rel, &moved);
                    }
                    match prev_primary {
                        Some(old) => { let _ = self.primary.write_atomic(to_rel, &old); }
                        None => { let _ = self.primary.remove(to_rel); }
                    }
                    return self.handle_mirror_write_err(m_err);
                }
                Ok(())
            }
            MirrorErrorPolicy::Warn => {
                self.primary.rename(from_rel, to_rel)?;
                // Withhold mirror manifest publish while lagging until catchup_mirror syncs missing data files.
                if is_manifest && self.mirror_lagging.load(Ordering::Acquire) {
                    self.mirror_gc_pending.store(true, Ordering::Release);
                    return Ok(());
                }
                if let Err(m_err) = self.mirror.rename(from_rel, to_rel) {
                    self.mirror_gc_pending.store(true, Ordering::Release);
                    self.handle_mirror_write_err(m_err)?;
                }
                Ok(())
            }
        }
    }

    fn remove(&self, rel_path: &str) -> io::Result<()> {
        self.primary.remove(rel_path)?;
        // Pause mirror GC deletions while lagging so older mirror manifests keep their referenced files.
        if !self.mirror_lagging.load(Ordering::Acquire) {
            if let Err(m_err) = self.mirror.remove(rel_path) {
                self.mirror_gc_pending.store(true, Ordering::Release);
                self.handle_mirror_write_err(m_err)?;
            }
        } else {
            self.mirror_gc_pending.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let p_list = self.primary.list_dir(rel_dir)?;
        let gc_pending = self.mirror_gc_pending.load(Ordering::Acquire);
        // Avoid redundant remote list_prefix RPCs on healthy non-empty primary directories;
        // still merge mirror entries when primary is empty (wipe recovery), lagging, or mirror GC is pending.
        if !p_list.is_empty() && !self.mirror_lagging.load(Ordering::Acquire) && !gc_pending {
            return Ok(p_list);
        }
        let mut set: BTreeSet<String> = p_list.into_iter().collect();
        match self.mirror.list_dir(rel_dir) {
            Ok(m_list) => set.extend(m_list),
            Err(_) if gc_pending => {
                self.mirror_gc_list_err.store(true, Ordering::Release);
            }
            Err(_) => {}
        }
        Ok(set.into_iter().collect())
    }

    fn is_mirrored(&self) -> bool { true }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        CheckpointMirrorStats {
            checkpoint_repairs_total: self.repairs_total.load(Ordering::Relaxed),
            mirror_lagging: self.mirror_lagging.load(Ordering::Acquire),
            mirror_write_errors_total: self.write_errors_total.load(Ordering::Relaxed),
        }
    }

    fn catchup_mirror(&self, pinned_rel_paths: &[String]) -> io::Result<usize> {
        if !self.mirror_lagging.load(Ordering::Acquire) { return Ok(0); }
        self.sync_pinned_to_mirror(pinned_rel_paths, false, None)
    }

    fn catchup_mirror_verified(
        &self,
        pinned_rel_paths: &[String],
        verify: &CheckpointFileVerifier<'_>,
    ) -> io::Result<usize> {
        if !self.mirror_lagging.load(Ordering::Acquire) { return Ok(0); }
        self.sync_pinned_to_mirror(pinned_rel_paths, false, Some(verify))
    }

    fn ensure_mirror_has(&self, pinned_rel_paths: &[String]) -> io::Result<usize> {
        self.sync_pinned_to_mirror(pinned_rel_paths, !self.mirror_lagging.load(Ordering::Acquire), None)
    }

    fn ensure_mirror_has_verified(
        &self,
        pinned_rel_paths: &[String],
        verify: &CheckpointFileVerifier<'_>,
    ) -> io::Result<usize> {
        self.sync_pinned_to_mirror(
            pinned_rel_paths,
            !self.mirror_lagging.load(Ordering::Acquire),
            Some(verify),
        )
    }

    fn begin_mirror_gc_sweep(&self) { self.mirror_gc_list_err.store(false, Ordering::Release); }

    fn finish_mirror_gc_sweep(&self, clean: bool) {
        if clean && !self.mirror_lagging.load(Ordering::Acquire) && !self.mirror_gc_list_err.load(Ordering::Acquire) {
            self.mirror_gc_pending.store(false, Ordering::Release);
        }
    }

    fn local_root(&self) -> Option<&Path> { self.primary.local_root() }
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
        let fs = MirroredCheckpointFs::new(Arc::clone(&primary) as Arc<dyn CheckpointFs>, mirror, MirrorErrorPolicy::FailClosed);
        assert!(fs.write_atomic("manifest.json", b"{}").is_err());
        assert!(!primary.exists("manifest.json").unwrap(), "FailClosed must roll back primary on mirror error");
        assert!(fs.mirror_stats().mirror_lagging);
        assert_eq!(fs.mirror_stats().mirror_write_errors_total, 1);
    }

    #[test]
    fn fail_closed_no_split_brain_on_primary_or_mirror_failure() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::FailClosed,
        );
        let parse_rank = |b: &[u8]| {
            std::str::from_utf8(b).map_err(|e| e.to_string())?.parse::<u64>().map_err(|e| e.to_string())
        };

        // Commit epoch 1 cleanly on both replicas.
        fs.write_atomic("manifest.json", b"1").unwrap();

        // 1. Primary ENOSPC on epoch 2 write_atomic -> mirror MUST remain at epoch 1 (no split-brain!).
        primary.fail_writes.store(true, Ordering::Release);
        assert!(fs.write_atomic("manifest.json", b"2").is_err());
        assert_eq!(mirror.read("manifest.json").unwrap(), b"1");
        primary.fail_writes.store(false, Ordering::Release);
        assert_eq!(fs.read_latest_verified("manifest.json", &parse_rank).unwrap(), b"1");

        // 2. Mirror failure on epoch 2 rename -> primary MUST roll back to epoch 1 (no split-brain!).
        fs.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        mirror.fail_writes.store(true, Ordering::Release);
        assert!(fs.rename("manifest_staged_e2.json", "manifest.json").is_err());
        assert_eq!(primary.read("manifest.json").unwrap(), b"1");
        assert_eq!(mirror.read("manifest.json").unwrap(), b"1");
        assert_eq!(fs.read_latest_verified("manifest.json", &parse_rank).unwrap(), b"1");
    }

    #[test]
    fn mirror_lagging_withholds_manifest_until_catchup_syncs_data_first() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );

        // Epoch 1 clean on both replicas.
        fs.write_atomic("groups/g0_e1.parquet", b"G0_E1").unwrap();
        fs.write_atomic("manifest.json", b"E1").unwrap();

        // Epoch 2 data write fails on mirror -> mirror_lagging = true.
        mirror.fail_writes.store(true, Ordering::Release);
        fs.write_atomic("groups/g0_e2.parquet", b"G0_E2").unwrap();
        assert!(fs.mirror_stats().mirror_lagging);

        // Mirror recovers, but manifest.json write/rename MUST be withheld until catchup syncs data!
        mirror.fail_writes.store(false, Ordering::Release);
        fs.write_atomic("manifest_staged_e2.json", b"E2").unwrap();
        fs.rename("manifest_staged_e2.json", "manifest.json").unwrap();
        assert_eq!(primary.read("manifest.json").unwrap(), b"E2");
        assert_eq!(
            mirror.read("manifest.json").unwrap(),
            b"E1",
            "lagging mirror must NOT publish manifest.json before missing parquet files are caught up"
        );
        assert!(!mirror.exists("groups/g0_e2.parquet").unwrap());

        // Even if manifest.json is passed first in pinned_rel_paths, catchup syncs data files before manifest.json.
        let synced = fs
            .catchup_mirror(&["manifest.json".to_string(), "groups/g0_e2.parquet".to_string()])
            .unwrap();
        assert_eq!(synced, 2);
        assert!(!fs.mirror_stats().mirror_lagging);
        assert_eq!(mirror.read("groups/g0_e2.parquet").unwrap(), b"G0_E2");
        assert_eq!(mirror.read("manifest.json").unwrap(), b"E2");
    }

    #[test]
    fn failed_primary_repair_does_not_increment_repairs_counter() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );

        fs.write_atomic("f.bin", b"GOOD").unwrap();
        fs.write_atomic("m.txt", b"2").unwrap();
        primary.write_atomic("f.bin", b"CORRUPT").unwrap();
        primary.write_atomic("m.txt", b"1").unwrap();

        // Simulate read-only / ENOSPC primary during read-repair.
        primary.fail_writes.store(true, Ordering::Release);
        let bytes = fs
            .read_verified("f.bin", &|b| if b == b"GOOD" { Ok(()) } else { Err("bad".into()) })
            .unwrap();
        assert_eq!(bytes, b"GOOD");
        assert_eq!(
            fs.mirror_stats().checkpoint_repairs_total,
            0,
            "failed primary write_atomic must NOT increment checkpoint_repairs_total"
        );

        let latest = fs
            .read_latest_verified("m.txt", &|b| {
                std::str::from_utf8(b).map_err(|e| e.to_string())?.parse::<u64>().map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(latest, b"2");
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 0);

        // Once primary is writable again, repair succeeds and counter increments.
        primary.fail_writes.store(false, Ordering::Release);
        let _ = fs
            .read_verified("f.bin", &|b| if b == b"GOOD" { Ok(()) } else { Err("bad".into()) })
            .unwrap();
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 1);
    }

    #[test]
    fn mirror_gc_pending_exposes_primary_deleted_mirror_orphans_after_catchup_until_clean_sweep() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );

        fs.write_atomic("groups/g0_e1.parquet", b"E1").unwrap();
        fs.write_atomic("manifest.json", b"1").unwrap();

        // Transient mirror outage during epoch 2 write + primary GC removal of epoch 1.
        mirror.fail_writes.store(true, Ordering::Release);
        fs.write_atomic("groups/g0_e2.parquet", b"E2").unwrap();
        assert!(fs.mirror_stats().mirror_lagging);
        fs.remove("groups/g0_e1.parquet").unwrap();
        assert!(!primary.exists("groups/g0_e1.parquet").unwrap());
        assert!(mirror.exists("groups/g0_e1.parquet").unwrap());

        // Mirror recovers and catchup clears mirror_lagging, while mirror_gc_pending MUST stay set!
        mirror.fail_writes.store(false, Ordering::Release);
        fs.catchup_mirror(&["groups/g0_e2.parquet".to_string(), "manifest.json".to_string()]).unwrap();
        assert!(!fs.mirror_stats().mirror_lagging);

        // Even though primary is non-empty and mirror_lagging == false, list_dir MUST still include mirror orphan!
        fs.begin_mirror_gc_sweep();
        let listed = fs.list_dir("groups").unwrap();
        assert!(listed.iter().any(|k| k == "groups/g0_e1.parquet"), "orphan missing from list_dir: {listed:?}");

        // Remove orphan and mark sweep clean -> mirror_gc_pending clears and short-circuit resumes.
        fs.remove("groups/g0_e1.parquet").unwrap();
        assert!(!mirror.exists("groups/g0_e1.parquet").unwrap());
        fs.finish_mirror_gc_sweep(true);

        // Plant a mirror-only probe key: now that mirror_gc_pending == false and primary is non-empty,
        // list_dir short-circuits on primary without listing mirror.
        mirror.write_atomic("groups/mirror_only_probe.parquet", b"X").unwrap();
        let fast_listed = fs.list_dir("groups").unwrap();
        assert!(!fast_listed.iter().any(|k| k == "groups/mirror_only_probe.parquet"));
    }

    #[test]
    fn r2_p0_1_staged_manifest_withheld_while_lagging_primary_err_cleanup_and_repair_gc_pending() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );

        // 1. Lagging mirror MUST withhold manifest_staged_e2.json even after mirror recovers.
        fs.write_atomic("groups/g0_e1.parquet", b"G1").unwrap();
        fs.write_atomic("manifest.json", b"1").unwrap();
        mirror.fail_writes.store(true, Ordering::Release);
        fs.write_atomic("groups/g0_e2.parquet", b"G2").unwrap();
        assert!(fs.mirror_stats().mirror_lagging);
        mirror.fail_writes.store(false, Ordering::Release);
        fs.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        assert!(primary.exists("manifest_staged_e2.json").unwrap());
        assert!(
            !mirror.exists("manifest_staged_e2.json").unwrap(),
            "lagging mirror must withhold manifest_staged_e*.json until catchup syncs data files"
        );
        // Catchup syncs data first and clears lagging.
        assert_eq!(
            fs.catchup_mirror(&["manifest_staged_e2.json".into(), "groups/g0_e2.parquet".into()]).unwrap(),
            2
        );
        assert!(mirror.exists("groups/g0_e2.parquet").unwrap());
        assert!(mirror.exists("manifest_staged_e2.json").unwrap());
        fs.begin_mirror_gc_sweep();
        fs.finish_mirror_gc_sweep(true);

        // 2. Primary write error in Warn arm cleans up mirror orphan and sets mirror_gc_pending.
        primary.fail_writes.store(true, Ordering::Release);
        assert!(fs.write_atomic("groups/g0_e3.parquet", b"G3").is_err());
        assert!(
            !mirror.exists("groups/g0_e3.parquet").unwrap(),
            "failed primary write_atomic must clean up mirror orphan"
        );
        primary.fail_writes.store(false, Ordering::Release);
        // mirror_gc_pending must be set so list_dir merges mirror-only entries even on non-empty primary.
        mirror.write_atomic("groups/stray.parquet", b"S").unwrap();
        assert!(fs.list_dir("groups").unwrap().iter().any(|k| k == "groups/stray.parquet"));
        mirror.remove("groups/stray.parquet").unwrap();
        fs.begin_mirror_gc_sweep();
        fs.finish_mirror_gc_sweep(true);

        // 3. Full primary wipe + read_latest_verified repair MUST set mirror_gc_pending = true.
        let primary2 = Arc::new(ToggleFailFs::default());
        let mirror2 = Arc::new(ToggleFailFs::default());
        mirror2.write_atomic("manifest.json", b"1").unwrap();
        mirror2.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        let fs2 = MirroredCheckpointFs::new(
            Arc::clone(&primary2) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror2) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );
        let parse_rank = |b: &[u8]| {
            std::str::from_utf8(b).map_err(|e| e.to_string())?.parse::<u64>().map_err(|e| e.to_string())
        };
        assert_eq!(fs2.read_latest_verified("manifest.json", &parse_rank).unwrap(), b"1");
        assert!(primary2.exists("manifest.json").unwrap(), "primary repaired");
        let root_list = fs2.list_dir("").unwrap();
        assert!(
            root_list.iter().any(|k| k == "manifest_staged_e2.json"),
            "root list_dir after primary repair must still discover mirror-only staged manifests: {root_list:?}"
        );

        // 4. ensure_mirror_has syncs missing/corrupt mirror files even when mirror_lagging == false.
        let p3 = Arc::new(ToggleFailFs::default());
        let m3 = Arc::new(ToggleFailFs::default());
        p3.write_atomic("groups/g0_e2.parquet", b"GOOD_G2").unwrap();
        p3.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        m3.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        let fs3 = MirroredCheckpointFs::new(
            Arc::clone(&p3) as Arc<dyn CheckpointFs>,
            Arc::clone(&m3) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );
        assert!(!fs3.mirror_stats().mirror_lagging);
        let synced = fs3
            .ensure_mirror_has(&["manifest_staged_e2.json".into(), "groups/g0_e2.parquet".into()])
            .unwrap();
        assert_eq!(synced, 1, "only missing parquet file should be written to mirror");
        assert_eq!(m3.read("groups/g0_e2.parquet").unwrap(), b"GOOD_G2");
    }

    #[test]
    fn r3_p0_1_verified_mirror_sync_refuses_corrupt_primary_and_preserves_healthy_mirror() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );
        let verify = |rel: &str, bytes: &[u8]| -> Result<(), String> {
            match rel {
                "groups/g0_e1.parquet" if bytes == b"GOOD_G0" => Ok(()),
                "groups/g1_e2.parquet" if bytes == b"GOOD_G1" => Ok(()),
                "manifest.json" if bytes == b"M2" => Ok(()),
                _ => Err(format!("checksum mismatch for {rel}")),
            }
        };

        // Seed healthy g0 on both replicas, then inject bit-rot on primary + make primary read-only.
        fs.write_atomic("groups/g0_e1.parquet", b"GOOD_G0").unwrap();
        primary.write_atomic("groups/g0_e1.parquet", b"BITROT_G0").unwrap();
        primary.fail_writes.store(true, Ordering::Release);

        // (a) ensure_mirror_has_verified on unwritable corrupt primary MUST fail and keep healthy mirror!
        assert!(
            fs.ensure_mirror_has_verified(&["groups/g0_e1.parquet".into()], &verify).is_err(),
            "unwritable corrupt primary must return Err instead of overwriting healthy mirror"
        );
        assert!(fs.mirror_stats().mirror_lagging, "failed verified sync must set mirror_lagging=true");
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 0);
        assert_eq!(mirror.read("groups/g0_e1.parquet").unwrap(), b"GOOD_G0");

        // catchup_mirror_verified must likewise refuse unwritable corrupt primary.
        assert!(fs.catchup_mirror_verified(&["groups/g0_e1.parquet".into()], &verify).is_err());
        assert!(fs.mirror_stats().mirror_lagging);
        assert_eq!(mirror.read("groups/g0_e1.parquet").unwrap(), b"GOOD_G0");

        // (b) Writable corrupt primary with healthy mirror repairs primary without overwriting mirror,
        // and syncs remaining valid files to clear mirror_lagging.
        primary.fail_writes.store(false, Ordering::Release);
        primary.write_atomic("groups/g1_e2.parquet", b"GOOD_G1").unwrap();
        primary.write_atomic("manifest.json", b"M2").unwrap();
        let synced = fs
            .catchup_mirror_verified(
                &["manifest.json".into(), "groups/g0_e1.parquet".into(), "groups/g1_e2.parquet".into()],
                &verify,
            )
            .unwrap();
        assert_eq!(synced, 2, "only g1_e2 and manifest.json should be written to mirror; g0 repaired primary");
        assert!(!fs.mirror_stats().mirror_lagging);
        assert_eq!(fs.mirror_stats().checkpoint_repairs_total, 1);
        assert_eq!(primary.read("groups/g0_e1.parquet").unwrap(), b"GOOD_G0");
        assert_eq!(mirror.read("groups/g0_e1.parquet").unwrap(), b"GOOD_G0");
        assert_eq!(mirror.read("groups/g1_e2.parquet").unwrap(), b"GOOD_G1");
        assert_eq!(mirror.read("manifest.json").unwrap(), b"M2");

        // (c) Corrupt primary with missing mirror file MUST refuse to copy corrupt bytes to mirror!
        primary.write_atomic("groups/g1_e2.parquet", b"CORRUPT_G1").unwrap();
        mirror.remove("groups/g1_e2.parquet").unwrap();
        assert!(fs.ensure_mirror_has_verified(&["groups/g1_e2.parquet".into()], &verify).is_err());
        assert!(fs.mirror_stats().mirror_lagging);
        assert!(!mirror.exists("groups/g1_e2.parquet").unwrap(), "corrupt primary must never populate mirror");
    }

    #[test]
    fn r4_p1_2_fresh_mirrored_fs_merges_mirror_listings_until_first_clean_gc_sweep() {
        let primary = Arc::new(ToggleFailFs::default());
        let mirror = Arc::new(ToggleFailFs::default());

        // Seed identical manifest.json on both replicas + mirror-only aborted staged manifest & orphan.
        primary.write_atomic("manifest.json", b"1").unwrap();
        mirror.write_atomic("manifest.json", b"1").unwrap();
        mirror.write_atomic("manifest_staged_e2.json", b"2").unwrap();
        primary.write_atomic("groups/g0_e1.parquet", b"G1").unwrap();
        mirror.write_atomic("groups/g0_e1.parquet", b"G1").unwrap();
        mirror.write_atomic("groups/g0_e0_orphan.parquet", b"ORPHAN").unwrap();

        // Fresh MirroredCheckpointFs (simulating process restart) sees equal rank (mirror_lagging=false)
        // yet MUST initialize mirror_gc_pending=true so list_dir merges mirror-only entries on non-empty primary!
        let fs = MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        );
        let parse_rank = |b: &[u8]| {
            std::str::from_utf8(b).map_err(|e| e.to_string())?.parse::<u64>().map_err(|e| e.to_string())
        };
        assert_eq!(fs.read_latest_verified("manifest.json", &parse_rank).unwrap(), b"1");
        assert!(!fs.mirror_stats().mirror_lagging);

        let root_listed = fs.list_dir("").unwrap();
        assert!(
            root_listed.iter().any(|k| k == "manifest_staged_e2.json"),
            "fresh MirroredCheckpointFs must discover mirror-only staged manifest on equal-epoch restart: {root_listed:?}"
        );
        let groups_listed = fs.list_dir("groups").unwrap();
        assert!(
            groups_listed.iter().any(|k| k == "groups/g0_e0_orphan.parquet"),
            "fresh MirroredCheckpointFs must discover mirror-only orphan before first clean sweep: {groups_listed:?}"
        );

        // Clean sweep removes orphans and clears mirror_gc_pending to restore steady-state short-circuit.
        fs.begin_mirror_gc_sweep();
        fs.remove("manifest_staged_e2.json").unwrap();
        fs.remove("groups/g0_e0_orphan.parquet").unwrap();
        fs.finish_mirror_gc_sweep(true);
        assert!(!mirror.exists("manifest_staged_e2.json").unwrap());
        assert!(!mirror.exists("groups/g0_e0_orphan.parquet").unwrap());

        mirror.write_atomic("groups/steady_state_probe.parquet", b"P").unwrap();
        let fast_listed = fs.list_dir("groups").unwrap();
        assert!(
            !fast_listed.iter().any(|k| k == "groups/steady_state_probe.parquet"),
            "after first clean sweep, steady-state list_dir must short-circuit on non-empty primary"
        );
    }
}
