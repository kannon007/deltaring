//! Asynchronous Checkpoint Reaper & `sync_manifest.json` Bounded Retention (`B5.1`).
//!
//! Strictly `#![forbid(unsafe_code)]`. Enqueues unpinned filesystem paths strictly AFTER
//! `manifest.json` atomic rename + parent directory `fsync`, never touches `manifest_staged_e*.json`,
//! and guarantees clean reaper thread shutdown via `Drop::join()`.

#![forbid(unsafe_code)]

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};

use deltaring_state::CheckpointFs;

use crate::model::ConnectorError;

const REAPER_QUEUE_CAP: usize = 16;

/// Single-thread background filesystem reaper with bounded channel and deterministic `Drop::join()`.
pub struct AsyncCheckpointReaper {
    tx: Option<SyncSender<Vec<PathBuf>>>,
    handle: Option<JoinHandle<()>>,
}

impl AsyncCheckpointReaper {
    pub fn spawn() -> Self {
        let (tx, rx) = mpsc::sync_channel::<Vec<PathBuf>>(REAPER_QUEUE_CAP);
        let handle = thread::Builder::new()
            .name("deltaring-ckpt-reaper".into())
            .spawn(move || {
                while let Ok(paths) = rx.recv() {
                    remove_paths_best_effort(&paths);
                }
            })
            .ok();
        Self {
            tx: handle.is_some().then_some(tx),
            handle,
        }
    }

    /// Enqueues obsolete paths for background deletion, falling back synchronously if saturated
    /// so disk headroom can never leak unboundedly.
    pub fn enqueue(&self, paths: Vec<PathBuf>) {
        if paths.is_empty() {
            return;
        }
        let safe_paths: Vec<PathBuf> = paths.into_iter().filter(|p| is_safe_gc_path(p)).collect();
        if safe_paths.is_empty() {
            return;
        }
        if let Some(ref tx) = self.tx {
            match tx.try_send(safe_paths) {
                Ok(()) => {}
                Err(TrySendError::Full(p)) | Err(TrySendError::Disconnected(p)) => {
                    remove_paths_best_effort(&p);
                }
            }
        } else {
            remove_paths_best_effort(&safe_paths);
        }
    }

    /// Flushes all queued deletions and joins the background reaper thread cleanly.
    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.tx.take();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for AsyncCheckpointReaper {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

/// Strictly refuses to delete `manifest.json`, `sync_manifest.json`, or `manifest_staged_e*.json`.
fn is_safe_gc_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    !(name == "manifest.json"
        || name == "sync_manifest.json"
        || (name.starts_with("manifest_staged_e") && name.ends_with(".json")))
}

fn remove_paths_best_effort(paths: &[PathBuf]) {
    for p in paths {
        if !is_safe_gc_path(p) {
            continue;
        }
        match fs::remove_file(p) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(_) => {
                if p.is_dir() {
                    let _ = fs::remove_dir_all(p);
                }
            }
        }
    }
}

fn parse_history_epoch(name: &str) -> Option<u64> {
    name.strip_prefix("sync_manifest_e")?
        .strip_suffix(".json")?
        .parse::<u64>()
        .ok()
}

/// Archives prior `sync_manifest.json` snapshots into `<ckpt_dir>/history/sync_manifest_e{ep:08}.json`
/// and prunes excess historical manifests + stray `*.tmp` files while keeping `retain_checkpoints`.
pub struct SyncManifestRetention;

impl SyncManifestRetention {
    /// Copies the current `sync_manifest.json` into `history/` before overwriting it.
    pub fn archive_current_before_save(
        ckpt_dir: &Path,
        prev_committed_epoch: u64,
        retain_checkpoints: usize,
    ) -> Result<(), ConnectorError> {
        if retain_checkpoints <= 1 {
            return Ok(());
        }
        let manifest = ckpt_dir.join("sync_manifest.json");
        if !manifest.is_file() {
            return Ok(());
        }
        let hist_dir = ckpt_dir.join("history");
        fs::create_dir_all(&hist_dir)?;
        let dst = hist_dir.join(format!("sync_manifest_e{prev_committed_epoch:08}.json"));
        if !dst.exists() && fs::hard_link(&manifest, &dst).is_err() {
            let _ = fs::copy(&manifest, &dst);
        }
        Ok(())
    }

    /// Collects obsolete historical `sync_manifest_e*.json` files beyond `retain_checkpoints - 1`
    /// and deletes them via `reaper` (or synchronously if `reaper` is `None`).
    pub fn prune_after_save(
        ckpt_dir: &Path,
        retain_checkpoints: usize,
        reaper: Option<&AsyncCheckpointReaper>,
    ) {
        let hist_dir = ckpt_dir.join("history");
        let Ok(entries) = fs::read_dir(&hist_dir) else {
            return;
        };
        let mut files: Vec<(u64, PathBuf)> = entries
            .filter_map(Result::ok)
            .filter_map(|e| {
                let p = e.path();
                let ep = p.file_name().and_then(|s| s.to_str()).and_then(parse_history_epoch)?;
                Some((ep, p))
            })
            .collect();
        files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let keep = retain_checkpoints.saturating_sub(1);
        if files.len() <= keep {
            return;
        }
        let excess: Vec<PathBuf> = files.drain(..files.len() - keep).map(|(_, p)| p).collect();
        match reaper {
            Some(r) => r.enqueue(excess),
            None => remove_paths_best_effort(&excess),
        }
    }

    /// Prunes excess `history/sync_manifest_e*.json` entries through [`CheckpointFs`] (local + mirror).
    pub fn prune_via_fs(fs_impl: &dyn CheckpointFs, retain_checkpoints: usize) {
        let Ok(names) = fs_impl.list_dir("history") else {
            return;
        };
        let mut hist: Vec<(u64, String)> = names
            .into_iter()
            .filter_map(|n| parse_history_epoch(&n).map(|ep| (ep, n)))
            .collect();
        hist.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let keep = retain_checkpoints.saturating_sub(1);
        if hist.len() <= keep {
            return;
        }
        for (_, name) in hist.drain(..hist.len() - keep) {
            let _ = fs_impl.remove(&format!("history/{name}"));
        }
    }

    /// Removes stray `*.tmp` files directly under `ckpt_dir` on startup (never touches staged manifests).
    pub fn sweep_stray_tmp_files(ckpt_dir: &Path) -> usize {
        let Ok(entries) = fs::read_dir(ckpt_dir) else {
            return 0;
        };
        let mut removed = 0usize;
        for entry in entries.filter_map(Result::ok) {
            let p = entry.path();
            let is_tmp = p
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.ends_with(".tmp"));
            if is_tmp && is_safe_gc_path(&p) && fs::remove_file(&p).is_ok() {
                removed += 1;
            }
        }
        removed
    }
}
