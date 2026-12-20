//! Five-Term Sync Iron Ledger Conservation & `PersistedSyncCheckpoint` Model
//! (`deltaring-connector::runner::iron_ledger`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::lowering::LoweringLedger;
use crate::model::{ConnectorCheckpointState, ConnectorError, InFlightEpochFence, TableId};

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

    pub fn inflight_fence_owner(&self, table: &TableId) -> Option<&TableId> {
        let key = table.canonical_key();
        self.state
            .inflight_epoch_fences
            .contains_key(&key)
            .then(|| self.state.inflight_fence_owners.get(&key))
            .flatten()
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
