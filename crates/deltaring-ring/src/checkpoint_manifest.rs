//! Serializable checkpoint manifest and per-group / per-epoch metadata structures.

use deltaring_core::{deterministic_hash64, CoreError, EpochIronLedger};
use deltaring_state::SNAPSHOT_GROUPS;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupCheckpointMeta {
    pub epoch_id: u64,
    pub watermark_ts: i64,
    pub parquet_file: String,
    pub checksum_u64: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochFileMeta {
    pub epoch_id: u64,
    pub parquet_file: String,
    pub checksum_u64: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaHistoryEntry {
    pub epoch_id: u64,
    pub schema_ver: u32,
    pub schema_parquet_bytes: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkewCombinerSnapshot {
    pub slots: Vec<(Option<Vec<u8>>, u64)>,
    pub window_observed: u64,
    pub active: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkewHistoryEntry {
    pub epoch_id: u64,
    pub snapshot: SkewCombinerSnapshot,
}

/// Persisted structural fingerprint for one stateful operator slot, validated on startup
/// upgrade preflight before restoring any VNode / Mode-B state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorStateSchema {
    pub slot_id: u16,
    pub operator_kind: String,
    pub key_columns: Vec<String>,
    pub state_columns: Vec<String>,
    pub config_compat_hash: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SerializableLedger {
    pub epoch_id: u64,
    pub source_rows: u64,
    pub synthesized_rows: u64,
    pub sink_committed_rows: u64,
    pub filtered_rows: u64,
    pub aux_dlq_rows: u64,
    pub numeric_checksum: i128,
}

impl From<&EpochIronLedger> for SerializableLedger {
    fn from(l: &EpochIronLedger) -> Self {
        Self {
            epoch_id: l.epoch_id,
            source_rows: l.source_rows,
            synthesized_rows: l.synthesized_rows,
            sink_committed_rows: l.sink_committed_rows,
            filtered_rows: l.filtered_rows,
            aux_dlq_rows: l.aux_dlq_rows,
            numeric_checksum: l.numeric_checksum,
        }
    }
}

impl From<&SerializableLedger> for EpochIronLedger {
    fn from(l: &SerializableLedger) -> Self {
        Self {
            epoch_id: l.epoch_id,
            source_rows: l.source_rows,
            synthesized_rows: l.synthesized_rows,
            sink_committed_rows: l.sink_committed_rows,
            filtered_rows: l.filtered_rows,
            aux_dlq_rows: l.aux_dlq_rows,
            numeric_checksum: l.numeric_checksum,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointManifest {
    pub pipeline_id: u32,
    pub committed_epoch: u64,
    pub watermark_ts: i64,
    pub source_cursor_bytes: Vec<u8>,
    pub active_schema_ver: u32,
    pub schema_history: Vec<SchemaHistoryEntry>,
    #[serde(default)]
    pub skew_history: Vec<SkewHistoryEntry>,
    #[serde(default)]
    pub operator_state_fingerprints: Vec<OperatorStateSchema>,
    pub groups: [Option<GroupCheckpointMeta>; SNAPSHOT_GROUPS],
    pub committed_epoch_files: Vec<EpochFileMeta>,
    pub dlq_epoch_files: Vec<EpochFileMeta>,
    pub sealed_ledgers: Vec<SerializableLedger>,
    #[serde(default)]
    pub cumulative_ledger: SerializableLedger,
    pub mode_b_epoch: u64,
    pub next_snapshot_group: usize,
    pub checksum_u64: u64,
}

impl CheckpointManifest {
    pub fn empty(pipeline_id: u32) -> Self {
        Self {
            pipeline_id,
            committed_epoch: 0,
            watermark_ts: i64::MIN,
            source_cursor_bytes: Vec::new(),
            active_schema_ver: 0,
            schema_history: Vec::new(),
            skew_history: Vec::new(),
            operator_state_fingerprints: Vec::new(),
            groups: std::array::from_fn(|_| None),
            committed_epoch_files: Vec::new(),
            dlq_epoch_files: Vec::new(),
            sealed_ledgers: Vec::new(),
            cumulative_ledger: SerializableLedger::default(),
            mode_b_epoch: 0,
            next_snapshot_group: 0,
            checksum_u64: 0,
        }
    }

    pub fn compute_checksum(&self) -> Result<u64, CoreError> {
        let mut copy = self.clone();
        copy.checksum_u64 = 0;
        let canonical = serde_json::to_vec(&copy)
            .map_err(|e| CoreError::StateStore(format!("serialize manifest: {e}")))?;
        Ok(deterministic_hash64(&canonical))
    }

    pub fn verify_checksum(&self) -> Result<(), CoreError> {
        let expected = self.compute_checksum()?;
        if self.checksum_u64 != expected {
            return Err(CoreError::StateStore(format!(
                "manifest checksum mismatch: stored={:#018x}, computed={:#018x}",
                self.checksum_u64, expected
            )));
        }
        Ok(())
    }

    pub fn min_group_epoch(&self) -> u64 {
        self.groups
            .iter()
            .map(|g| g.as_ref().map_or(0, |m| m.epoch_id))
            .min()
            .unwrap_or(0)
    }

    pub fn group_epochs(&self) -> [Option<u64>; SNAPSHOT_GROUPS] {
        std::array::from_fn(|i| self.groups[i].as_ref().map(|m| m.epoch_id))
    }

    pub fn watermark_at_min_group_epoch(&self) -> i64 {
        let min_ep = self.min_group_epoch();
        if min_ep == 0 {
            return i64::MIN;
        }
        self.groups
            .iter()
            .flatten()
            .filter(|m| m.epoch_id == min_ep)
            .map(|m| m.watermark_ts)
            .max()
            .unwrap_or(i64::MIN)
    }
}
