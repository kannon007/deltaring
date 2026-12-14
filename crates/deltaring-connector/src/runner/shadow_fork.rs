//! Read-Only Isolated Snapshot Fork (`ShadowForkEnv`) & Non-Mutating `daemon.lock` Probe (`C3`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use deltaring_ring::CheckpointManifest;
use deltaring_state::ScopedTempDir;

use crate::model::ConnectorError;
use crate::runner::checkpoint_store::{FsSyncCheckpointStore, SyncCheckpointStore};

/// Non-blocking, non-mutating probe on `<snapshot_dir>/daemon.lock`:
/// if absent, returns `Ok(())` without creating any file; if present and locked by a live daemon,
/// fails fast with [`ConnectorError::PreflightRejected`].
pub fn probe_daemon_lock_non_mutating(snapshot_dir: &Path) -> Result<(), ConnectorError> {
    let lock_path = snapshot_dir.join("daemon.lock");
    if !lock_path.exists() {
        return Ok(());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        match OpenOptions::new().read(true).write(true).share_mode(0).open(&lock_path) {
            Ok(_f) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(ConnectorError::PreflightRejected(format!(
                "snapshot_dir '{}' is locked by an active deltaring daemon (daemon.lock held: {e}); stop daemon or pass --allow-live-snapshot-copy",
                snapshot_dir.display()
            ))),
        }
    }
    #[cfg(not(windows))]
    {
        let file = match OpenOptions::new().read(true).write(true).open(&lock_path) {
            Ok(f) => f,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(ConnectorError::PreflightRejected(format!(
                    "snapshot_dir '{}' daemon.lock probe failed ({e}); pass --allow-live-snapshot-copy to override",
                    snapshot_dir.display()
                )));
            }
        };
        #[allow(clippy::incompatible_msrv)]
        file.try_lock().map_err(|e| {
            ConnectorError::PreflightRejected(format!(
                "snapshot_dir '{}' is locked by an active deltaring daemon (daemon.lock held: {e}); stop daemon or pass --allow-live-snapshot-copy",
                snapshot_dir.display()
            ))
        })?;
        Ok(())
    }
}

/// Two isolated ephemeral copies of production checkpoint artifacts (`baseline` & `candidate`)
/// guaranteeing zero production mutation and zero Fjall lock contention.
pub struct ShadowForkEnv {
    pub baseline_dir: ScopedTempDir,
    pub candidate_dir: ScopedTempDir,
    pub base_committed_epoch: u64,
    pub table_epochs: BTreeMap<String, u64>,
    pub table_ordinals: BTreeMap<String, u32>,
    pub base_watermark_ts: i64,
}

impl ShadowForkEnv {
    pub fn create(
        snapshot_dir: Option<&Path>,
        allow_live_snapshot_copy: bool,
    ) -> Result<Self, ConnectorError> {
        let baseline_dir = ScopedTempDir::new("shadow_diff_baseline");
        let candidate_dir = ScopedTempDir::new("shadow_diff_candidate");
        let mut base_committed_epoch = 0u64;
        let mut table_epochs = BTreeMap::new();
        let mut table_ordinals = BTreeMap::new();
        let mut base_watermark_ts = i64::MIN;

        if let Some(src) = snapshot_dir {
            if !src.is_dir() {
                return Err(ConnectorError::InvalidInput(format!(
                    "snapshot_dir '{}' does not exist or is not a directory",
                    src.display()
                )));
            }
            if !allow_live_snapshot_copy {
                probe_daemon_lock_non_mutating(src)?;
            }
            copy_checkpoint_artifacts(src, baseline_dir.path())?;
            copy_checkpoint_artifacts(src, candidate_dir.path())?;

            if baseline_dir.join("sync_manifest.json").is_file() {
                let store = FsSyncCheckpointStore::new(baseline_dir.path())?;
                if let Some(ckpt) = store.load()? {
                    base_committed_epoch = ckpt.committed_epoch;
                    table_epochs = ckpt.table_epochs;
                    table_ordinals = ckpt.state.table_ordinals;
                }
            }
            let ring_root = baseline_dir.join("ring");
            if ring_root.is_dir() {
                for ent in fs::read_dir(&ring_root)?.flatten() {
                    let mp = ent.path().join("manifest.json");
                    if mp.is_file() {
                        let raw = fs::read(&mp)?;
                        let m: CheckpointManifest = serde_json::from_slice(&raw)
                            .map_err(|e| ConnectorError::Protocol(format!("parse ring manifest: {e}")))?;
                        m.verify_checksum()?;
                        base_committed_epoch = base_committed_epoch.max(m.committed_epoch);
                        for g in m.groups.iter().flatten() {
                            base_watermark_ts = base_watermark_ts.max(g.watermark_ts);
                        }
                    }
                }
            }
        }

        Ok(Self {
            baseline_dir,
            candidate_dir,
            base_committed_epoch,
            table_epochs,
            table_ordinals,
            base_watermark_ts,
        })
    }
}

fn copy_checkpoint_artifacts(src: &Path, dst: &Path) -> Result<(), ConnectorError> {
    let manifest = src.join("sync_manifest.json");
    if manifest.is_file() {
        fs::copy(&manifest, dst.join("sync_manifest.json"))?;
    }
    for sub in ["ring", "fjall"] {
        let s = src.join(sub);
        if s.is_dir() {
            copy_dir_recursive_no_lock(&s, &dst.join(sub))?;
        }
    }
    Ok(())
}

fn copy_dir_recursive_no_lock(src: &Path, dst: &Path) -> Result<(), ConnectorError> {
    fs::create_dir_all(dst)?;
    for ent in fs::read_dir(src)? {
        let ent = ent?;
        let fname = ent.file_name();
        let name = fname.to_string_lossy();
        if name == "daemon.lock" || name.ends_with(".tmp") {
            continue;
        }
        let sp = ent.path();
        let dp = dst.join(&fname);
        if sp.is_dir() {
            copy_dir_recursive_no_lock(&sp, &dp)?;
        } else if sp.is_file() {
            fs::copy(&sp, &dp)?;
        }
    }
    Ok(())
}

/// Auto-resolves callout replay cache path (`--callout-cache` -> `<snapshot_dir>/callout_l0.bin`
/// -> `<baseline.checkpoint_dir>/callout_l0.bin`).
pub fn resolve_callout_cache_path(
    explicit: Option<&Path>,
    snapshot_dir: Option<&Path>,
    baseline_ckpt_dir: &Path,
) -> Result<Option<PathBuf>, ConnectorError> {
    if let Some(p) = explicit {
        if !p.is_file() {
            return Err(ConnectorError::InvalidInput(format!(
                "callout cache file '{}' not found",
                p.display()
            )));
        }
        return Ok(Some(p.to_path_buf()));
    }
    if let Some(sd) = snapshot_dir {
        let p = sd.join("callout_l0.bin");
        if p.is_file() {
            return Ok(Some(p));
        }
    }
    let fallback = baseline_ckpt_dir.join("callout_l0.bin");
    if fallback.is_file() {
        return Ok(Some(fallback));
    }
    Ok(None)
}
