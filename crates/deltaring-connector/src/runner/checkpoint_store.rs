//! Atomic Sync Checkpoint Persistence, Durable DLQ Archive & 5-Item Iron Ledger
//! (`deltaring-connector::runner::checkpoint_store`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::{deterministic_hash64, DlqErrorCode};
use deltaring_state::{CheckpointFs, CheckpointMirrorStats, LocalCheckpointFs};
use serde::{Deserialize, Serialize};

use crate::lowering::LoweringLedger;
use crate::model::{ConnectorCheckpointState, ConnectorError, InFlightEpochFence, TableId};
use crate::runner::checkpoint_gc::{AsyncCheckpointReaper, SyncManifestRetention};
use crate::runner::dlq_codec::wrap_plain_dlq_batch;
use crate::runner::dlq_store::{write_structured_dlq_parquet, StructuredDlqBatch};

/// Five-item epoch & cumulative conservation ledger (`AGENTS.md` §2.3):
/// `source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncIronLedger {
    pub source_rows: u64,
    pub synthesized_rows: u64,
    pub sink_committed_rows: u64,
    pub filtered_rows: u64,
    pub aux_dlq_rows: u64,
}

fn checked_u64_add(a: u64, b: u64, label: &str) -> Result<u64, ConnectorError> {
    a.checked_add(b)
        .ok_or_else(|| ConnectorError::Protocol(format!("Iron Ledger '{label}' u64 overflow")))
}

impl SyncIronLedger {
    pub fn verify_conservation(&self) -> Result<(), ConnectorError> {
        let lhs = u128::from(self.source_rows) + u128::from(self.synthesized_rows);
        let rhs = u128::from(self.sink_committed_rows)
            + u128::from(self.filtered_rows)
            + u128::from(self.aux_dlq_rows);
        if lhs != rhs {
            return Err(ConnectorError::Protocol(format!(
                "5-item Iron Ledger violation: source({}) + synthesized({}) != sink({}) + filtered({}) + dlq({})",
                self.source_rows,
                self.synthesized_rows,
                self.sink_committed_rows,
                self.filtered_rows,
                self.aux_dlq_rows
            )));
        }
        Ok(())
    }

    pub fn absorb_lowering(
        &mut self,
        raw_input_rows: u64,
        lowering: &LoweringLedger,
    ) -> Result<(), ConnectorError> {
        if !lowering.is_balanced() {
            return Err(ConnectorError::Protocol(format!(
                "unbalanced LoweringLedger: {lowering:?}"
            )));
        }
        let clean_rows = raw_input_rows
            .checked_sub(lowering.dlq_bypassed_rows)
            .ok_or_else(|| ConnectorError::Protocol("dlq_bypassed_rows exceeds raw_input_rows".into()))?;
        let clean_nonzero = clean_rows
            .checked_sub(lowering.zero_weight_dropped_rows)
            .ok_or_else(|| ConnectorError::Protocol("zero_weight_dropped_rows exceeds clean_rows".into()))?;
        let synth_delta = lowering
            .logical_in_rows
            .checked_sub(clean_nonzero)
            .ok_or_else(|| ConnectorError::Protocol("logical_in_rows smaller than clean_nonzero".into()))?;
        let sink_delta = checked_u64_add(lowering.ordered_stream_rows, lowering.physical_upsert_rows, "sink")
            .and_then(|v| checked_u64_add(v, lowering.physical_delete_rows, "sink"))
            .and_then(|v| checked_u64_add(v, lowering.physical_append_rows, "sink"))?;
        let filtered_delta =
            checked_u64_add(lowering.cancelled_rows, lowering.zero_weight_dropped_rows, "filtered")?;

        let next = Self {
            source_rows: checked_u64_add(self.source_rows, raw_input_rows, "source_rows")?,
            synthesized_rows: checked_u64_add(self.synthesized_rows, synth_delta, "synthesized_rows")?,
            sink_committed_rows: checked_u64_add(self.sink_committed_rows, sink_delta, "sink_committed_rows")?,
            filtered_rows: checked_u64_add(self.filtered_rows, filtered_delta, "filtered_rows")?,
            aux_dlq_rows: checked_u64_add(self.aux_dlq_rows, lowering.dlq_bypassed_rows, "aux_dlq_rows")?,
        };
        next.verify_conservation()?;
        *self = next;
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), ConnectorError> {
        let next = Self {
            source_rows: checked_u64_add(self.source_rows, other.source_rows, "source_rows")?,
            synthesized_rows: checked_u64_add(self.synthesized_rows, other.synthesized_rows, "synthesized_rows")?,
            sink_committed_rows: checked_u64_add(self.sink_committed_rows, other.sink_committed_rows, "sink_committed_rows")?,
            filtered_rows: checked_u64_add(self.filtered_rows, other.filtered_rows, "filtered_rows")?,
            aux_dlq_rows: checked_u64_add(self.aux_dlq_rows, other.aux_dlq_rows, "aux_dlq_rows")?,
        };
        next.verify_conservation()?;
        *self = next;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedSyncCheckpoint {
    pub pipeline_id: u32,
    pub committed_epoch: u64,
    #[serde(default)]
    pub table_epochs: BTreeMap<String, u64>,
    pub iron_ledger: SyncIronLedger,
    #[serde(default)]
    pub rotated_dlq_rows: u64,
    #[serde(default)]
    pub table_numeric_checksums: BTreeMap<String, BTreeMap<String, i128>>,
    /// Commercial C2 durable per-table baseline column allowlists (fail-closed across restarts).
    #[serde(default)]
    pub baseline_declared_columns: BTreeMap<String, Vec<String>>,
    pub state: ConnectorCheckpointState,
    pub checksum_u64: u64,
}

impl PersistedSyncCheckpoint {
    pub fn next_table_epoch(&self, table_canonical_key: &str) -> u64 {
        self.table_epochs
            .get(table_canonical_key)
            .copied()
            .unwrap_or(0)
            .saturating_add(1)
    }

    /// Returns a stable persisted ordinal for `table_canonical_key` across restarts & table-set changes.
    pub fn allocate_table_ordinal(&mut self, table_canonical_key: &str) -> u32 {
        if let Some(&ord) = self.state.table_ordinals.get(table_canonical_key) {
            return ord;
        }
        let next = self
            .state
            .table_ordinals
            .values()
            .copied()
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        self.state.table_ordinals.insert(table_canonical_key.to_string(), next);
        next
    }

    pub fn has_pending_token_for(&self, table: &TableId) -> bool {
        self.state.pending_sink_tokens.iter().any(|p| &p.table == table)
    }

    pub fn inflight_fence_for(&self, table: &TableId) -> Option<&InFlightEpochFence> {
        self.state.inflight_epoch_fences.get(&table.canonical_key())
    }

    pub fn compute_checksum(&self) -> Result<u64, ConnectorError> {
        let mut copy = self.clone();
        copy.checksum_u64 = 0;
        let bytes = serde_json::to_vec(&copy).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(deterministic_hash64(&bytes))
    }

    pub fn seal_checksum(&mut self) -> Result<(), ConnectorError> {
        self.checksum_u64 = self.compute_checksum()?;
        Ok(())
    }

    pub fn verify_checksum(&self) -> Result<(), ConnectorError> {
        let expected = self.compute_checksum()?;
        if self.checksum_u64 != expected {
            return Err(ConnectorError::Protocol(format!(
                "sync checkpoint checksum mismatch: expected 0x{expected:016x}, got 0x{:016x}",
                self.checksum_u64
            )));
        }
        Ok(())
    }
}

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

    /// Durably persists structured Parquet DLQ rows with error codes/columns/redaction and
    /// disk-quota rotation, returning the count of historical DLQ rows rotated out.
    fn persist_structured_dlq(
        &mut self,
        pipeline_id: u32,
        table_ord: u32,
        epoch_id: u64,
        batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        let plain: Vec<RecordBatch> = batches.iter().map(|b| b.rows.clone()).collect();
        self.persist_dlq_batches(pipeline_id, table_ord, epoch_id, &plain)?;
        Ok(0)
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        CheckpointMirrorStats::default()
    }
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
        if self.retain_checkpoints > 1 && self.fs.exists("sync_manifest.json")? {
            if let Ok(prev_bytes) = self.fs.read("sync_manifest.json") {
                let prev_ep = self.last_saved_epoch.unwrap_or_else(|| {
                    serde_json::from_slice::<PersistedSyncCheckpoint>(&prev_bytes).ok().map_or(0, |c| c.committed_epoch)
                });
                if !self.fs.is_mirrored() {
                    SyncManifestRetention::archive_current_before_save(&self.dir, prev_ep, self.retain_checkpoints)?;
                } else {
                    let hist_rel = format!("history/sync_manifest_e{prev_ep:08}.json");
                    if !self.fs.exists(&hist_rel).unwrap_or(false) { let _ = self.fs.write_atomic(&hist_rel, &prev_bytes); }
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
        if self.retain_checkpoints > 1 && !self.fs.is_mirrored() {
            SyncManifestRetention::prune_after_save(&self.dir, self.retain_checkpoints, self.reaper.as_deref());
        }
        Ok(())
    }

    fn persist_dlq_batches(
        &mut self,
        pipeline_id: u32,
        table_ord: u32,
        epoch_id: u64,
        batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        let tid = TableId::new("default", format!("t{table_ord}"));
        let structured: Vec<StructuredDlqBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| wrap_plain_dlq_batch(&tid, None, 0, b.clone(), DlqErrorCode::ParseError, None))
            .collect();
        let _ = self.persist_structured_dlq(pipeline_id, table_ord, epoch_id, &structured)?;
        Ok(())
    }

    fn persist_structured_dlq(
        &mut self,
        pipeline_id: u32,
        table_ord: u32,
        epoch_id: u64,
        batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        let secret_refs: Vec<&str> = self.secrets.iter().map(String::as_str).collect();
        write_structured_dlq_parquet(
            &self.dlq_dir,
            pipeline_id,
            table_ord,
            epoch_id,
            batches,
            self.max_dlq_bytes,
            &secret_refs,
        )
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        self.fs.mirror_stats()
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
