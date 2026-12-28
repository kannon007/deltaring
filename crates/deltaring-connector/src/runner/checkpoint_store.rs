//! Atomic Sync Checkpoint Persistence, Durable DLQ Archive & 5-Item Iron Ledger
//! (`deltaring-connector::runner::checkpoint_store`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::DlqErrorCode;
use deltaring_state::{CheckpointFs, CheckpointMirrorStats, LocalCheckpointFs};

use crate::model::{ConnectorError, TableId};
use crate::runner::checkpoint_gc::{AsyncCheckpointReaper, SyncManifestRetention};
use crate::runner::dlq_codec::wrap_plain_dlq_batch;
use crate::runner::dlq_store::{
    write_structured_dlq_parquet, write_structured_dlq_parquet_staged, StructuredDlqBatch,
};
pub use crate::runner::iron_ledger::{PersistedSyncCheckpoint, SyncIronLedger};

pub trait SyncCheckpointStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError>;
    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError>;

    /// Durably persists DLQ batches keyed idempotently by `(pipeline_id, table_ord, epoch_id)`
    /// BEFORE entering Window-2 checkpoint commit so dirty rows are never lost on Window-2 crash.
    fn persist_dlq_batches(
        &mut self,
        _pipeline_id: u32,
        _table_ord: u32,
        _epoch_id: u64,
        _batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn persist_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        let plain: Vec<RecordBatch> = batches.iter().map(|b| b.rows.clone()).collect();
        self.persist_dlq_batches(pipeline_id, table_ord, epoch_id, &plain)?;
        Ok(0)
    }

    fn stage_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<(u64, Vec<PathBuf>), ConnectorError> {
        let rows = self.persist_structured_dlq(pipeline_id, table_ord, epoch_id, batches)?;
        Ok((rows, Vec::new()))
    }

    fn commit_dlq_rotations(&mut self, paths: &[PathBuf]) {
        for p in paths { let _ = fs::remove_file(p); }
    }

    fn abort_dlq_rotations(&mut self, _paths: &[PathBuf]) {}

    fn mirror_stats(&self) -> CheckpointMirrorStats { CheckpointMirrorStats::default() }

    fn checkpoint_dir(&self) -> Option<&Path> { None }
}

/// Crash-atomic filesystem checkpoint store (`.tmp` write -> `sync_all` -> `rename` -> dir `fsync`).
pub struct FsSyncCheckpointStore {
    dir: PathBuf,
    fs: Arc<dyn CheckpointFs>,
    dlq_dir: PathBuf,
    manifest_path: PathBuf,
    max_dlq_bytes: u64,
    secrets: Vec<String>,
    retain_checkpoints: usize,
    reaper: Option<Arc<AsyncCheckpointReaper>>,
    last_saved_epoch: Option<u64>,
    staged_dlq_unlinks: BTreeSet<PathBuf>,
}

impl FsSyncCheckpointStore {
    pub fn new(dir: impl AsRef<Path>) -> Result<Self, ConnectorError> {
        let dir_path = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir_path)?;
        let fs_impl: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(&dir_path));
        Ok(Self {
            manifest_path: dir_path.join("sync_manifest.json"),
            dlq_dir: dir_path.join("dlq"),
            dir: dir_path,
            fs: fs_impl,
            max_dlq_bytes: 256 * 1024 * 1024,
            secrets: Vec::new(),
            retain_checkpoints: 1,
            reaper: None,
            last_saved_epoch: None,
            staged_dlq_unlinks: BTreeSet::new(),
        })
    }

    pub fn with_checkpoint_fs(mut self, fs_impl: Arc<dyn CheckpointFs>) -> Self { self.fs = fs_impl; self }
    pub fn checkpoint_fs(&self) -> &Arc<dyn CheckpointFs> { &self.fs }
    pub fn mirror_stats(&self) -> CheckpointMirrorStats { self.fs.mirror_stats() }
    pub fn with_retain_checkpoints(mut self, r: usize) -> Self { self.retain_checkpoints = r.clamp(1, 64); self }
    pub fn with_reaper(mut self, reaper: Arc<AsyncCheckpointReaper>) -> Self { self.reaper = Some(reaper); self }
    pub fn with_dlq_dir(mut self, dlq_dir: impl Into<PathBuf>) -> Self { self.dlq_dir = dlq_dir.into(); self }
    pub fn with_max_dlq_bytes(mut self, bytes: u64) -> Self { self.max_dlq_bytes = bytes.max(4096); self }
    pub fn with_secrets(mut self, secrets: Vec<String>) -> Self { self.secrets = secrets; self }
    pub fn dir(&self) -> &Path { &self.dir }
    pub fn dlq_dir(&self) -> &Path { &self.dlq_dir }
    pub fn manifest_path(&self) -> &Path { &self.manifest_path }
}

impl SyncCheckpointStore for FsSyncCheckpointStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        if !self.fs.exists("sync_manifest.json")? { return Ok(None); }
        let bytes = self.fs.read_latest_verified("sync_manifest.json", &|raw| {
            let ckpt: PersistedSyncCheckpoint = serde_json::from_slice(raw)
                .map_err(|e| format!("corrupt sync_manifest.json: {e}"))?;
            ckpt.verify_checksum().map_err(|e| e.to_string())?;
            Ok(ckpt.committed_epoch)
        }).map_err(|e| ConnectorError::Protocol(format!("load sync_manifest.json: {e}")))?;
        let ckpt: PersistedSyncCheckpoint = serde_json::from_slice(&bytes)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt sync_manifest.json: {e}")))?;
        ckpt.verify_checksum()?;
        Ok(Some(ckpt))
    }

    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        let mut epoch_advanced = false;
        if self.retain_checkpoints > 1 {
            let (prev_ep, cached_bytes) = match self.last_saved_epoch {
                Some(ep) => (Some(ep), None),
                None if self.fs.exists("sync_manifest.json")? => {
                    let raw = self.fs.read("sync_manifest.json").ok();
                    let ep = raw.as_deref()
                        .and_then(|b| serde_json::from_slice::<PersistedSyncCheckpoint>(b).ok())
                        .map(|c| c.committed_epoch);
                    (ep, raw)
                }
                None => (None, None),
            };
            if let Some(prev) = prev_ep {
                if ckpt.committed_epoch > prev {
                    epoch_advanced = true;
                    if !self.fs.is_mirrored() {
                        SyncManifestRetention::archive_current_before_save(&self.dir, prev, self.retain_checkpoints)?;
                    } else if let Some(prev_bytes) = cached_bytes.or_else(|| self.fs.read("sync_manifest.json").ok()) {
                        let hist_rel = format!("history/sync_manifest_e{prev:08}.json");
                        if matches!(self.fs.exists(&hist_rel), Ok(false)) {
                            let _ = self.fs.write_atomic(&hist_rel, &prev_bytes);
                        }
                    }
                }
            }
        }
        let mut sealed = ckpt.clone();
        sealed.seal_checksum()?;
        let bytes = serde_json::to_vec_pretty(&sealed).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mirror_errs_before = self.fs.mirror_stats().mirror_write_errors_total;
        self.fs.write_atomic("sync_manifest.json", &bytes)?;
        self.last_saved_epoch = Some(sealed.committed_epoch);
        let st = self.fs.mirror_stats();
        if st.mirror_lagging && st.mirror_write_errors_total == mirror_errs_before {
            let _ = self.fs.catchup_mirror(&["sync_manifest.json".to_string()]);
        }
        if self.retain_checkpoints > 1 && epoch_advanced {
            if !self.fs.is_mirrored() {
                SyncManifestRetention::prune_after_save(&self.dir, self.retain_checkpoints, self.reaper.as_deref());
            } else {
                SyncManifestRetention::prune_via_fs(self.fs.as_ref(), self.retain_checkpoints);
            }
        }
        Ok(())
    }

    fn persist_dlq_batches(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        let tid = TableId::new("default", format!("t{table_ord}"));
        let structured: Vec<StructuredDlqBatch> = batches.iter().filter(|b| b.num_rows() > 0)
            .map(|b| wrap_plain_dlq_batch(&tid, None, 0, b.clone(), DlqErrorCode::ParseError, None)).collect();
        let _ = self.persist_structured_dlq(pipeline_id, table_ord, epoch_id, &structured)?;
        Ok(())
    }

    fn persist_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        let secret_refs: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
        write_structured_dlq_parquet(
            &self.dlq_dir, pipeline_id, table_ord, epoch_id, batches, self.max_dlq_bytes, &secret_refs,
        )
    }

    fn stage_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<(u64, Vec<PathBuf>), ConnectorError> {
        let secret_refs: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
        let (rows, paths) = write_structured_dlq_parquet_staged(
            &self.dlq_dir, pipeline_id, table_ord, epoch_id, batches, self.max_dlq_bytes, &secret_refs, &self.staged_dlq_unlinks,
        )?;
        for p in &paths { self.staged_dlq_unlinks.insert(p.clone()); }
        Ok((rows, paths))
    }

    fn commit_dlq_rotations(&mut self, paths: &[PathBuf]) {
        for p in paths {
            self.staged_dlq_unlinks.remove(p);
            let _ = fs::remove_file(p);
        }
    }

    fn abort_dlq_rotations(&mut self, paths: &[PathBuf]) {
        for p in paths { self.staged_dlq_unlinks.remove(p); }
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats { self.fs.mirror_stats() }

    fn checkpoint_dir(&self) -> Option<&Path> { Some(&self.dir) }
}

fn parse_verified_checkpoint(bytes: &[u8]) -> Result<PersistedSyncCheckpoint, String> {
    let ckpt: PersistedSyncCheckpoint = serde_json::from_slice(bytes)
        .map_err(|e| format!("corrupt sync_manifest.json: {e}"))?;
    ckpt.verify_checksum().map_err(|e| e.to_string())?;
    Ok(ckpt)
}

/// Strictly read-only `sync_manifest.json` loader (never creates `dir`, never invokes
/// `MirroredCheckpointFs::repair_primary`, and never writes to primary or mirror).
pub fn load_checkpoint_readonly(
    dir: &Path,
    mirror_fs: Option<&dyn CheckpointFs>,
) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
    let primary_res = match fs::read(dir.join("sync_manifest.json")) {
        Ok(bytes) => Some(parse_verified_checkpoint(&bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => Some(Err(e.to_string())),
    };
    let mirror_res = match mirror_fs {
        Some(mfs) => match mfs.read("sync_manifest.json") {
            Ok(bytes) => Some(parse_verified_checkpoint(&bytes)),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => Some(Err(e.to_string())),
        },
        None => None,
    };
    match (primary_res, mirror_res) {
        (Some(Ok(p)), Some(Ok(m))) => {
            Ok(Some(if m.committed_epoch > p.committed_epoch { m } else { p }))
        }
        (Some(Ok(p)), _) => Ok(Some(p)),
        (_, Some(Ok(m))) => Ok(Some(m)),
        (None, None) => Ok(None),
        (Some(Err(pe)), Some(Err(me))) => Err(ConnectorError::Protocol(format!(
            "load sync_manifest.json failed on primary ({pe}) and mirror ({me})"
        ))),
        (Some(Err(e)), None) | (None, Some(Err(e))) => Err(ConnectorError::Protocol(format!(
            "load sync_manifest.json: {e}"
        ))),
    }
}

/// Deterministic in-memory checkpoint store with durable DLQ archive for fault-injection tests.
#[derive(Clone, Debug, Default)]
pub struct MemorySyncCheckpointStore {
    current: Option<PersistedSyncCheckpoint>,
    dlq_archive: BTreeMap<(u32, u32, u64), Vec<RecordBatch>>,
}

impl MemorySyncCheckpointStore {
    pub fn archived_dlq_rows(&self) -> usize {
        self.dlq_archive.values().flat_map(|bs| bs.iter()).map(RecordBatch::num_rows).sum()
    }
}

impl SyncCheckpointStore for MemorySyncCheckpointStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        if let Some(ref c) = self.current {
            c.verify_checksum()?;
        }
        Ok(self.current.clone())
    }

    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        let mut sealed = ckpt.clone();
        sealed.seal_checksum()?;
        self.current = Some(sealed);
        Ok(())
    }

    fn persist_dlq_batches(
        &mut self,
        pipeline_id: u32,
        table_ord: u32,
        epoch_id: u64,
        batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        if !batches.is_empty() {
            self.dlq_archive.insert((pipeline_id, table_ord, epoch_id), batches.to_vec());
        }
        Ok(())
    }
}
