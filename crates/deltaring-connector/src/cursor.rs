//! Monotonic Log Cursors, Lazy Split Cursors, and Atomic Checkpoint Progress State
//! (`deltaring-connector::cursor`).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::model::{ConnectorError, TableId};

/// Source log cursor with explicit monotonic ordering semantics (prevents raw little-endian / GTID
/// lexicographic byte-order bugs across `256`-byte boundaries).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OpaqueCursor {
    monotonic: bool,
    order_key_be: Vec<u8>,
    sub_seq: u32,
    #[serde(default)]
    meta_bytes: Vec<u8>,
}

impl OpaqueCursor {
    /// Creates a monotonically comparable 64-bit log cursor (e.g. PG LSN, Iceberg snapshot_id, Oracle SCN)
    /// stored in big-endian byte order so numerical order is preserved across all byte boundaries.
    pub fn from_u64(position: u64) -> Self {
        Self { monotonic: true, order_key_be: position.to_be_bytes().to_vec(), sub_seq: 0, meta_bytes: Vec::new() }
    }

    /// Attaches an intra-transaction sub-sequence `(position, sub_seq)` so multi-batch commits
    /// sharing one commit LSN never falsely deduplicate subsequent batches within the same transaction.
    pub fn with_sub_seq(&self, sub_seq: u32) -> Self {
        Self {
            monotonic: self.monotonic,
            order_key_be: self.order_key_be.clone(),
            sub_seq,
            meta_bytes: self.meta_bytes.clone(),
        }
    }

    /// Returns the base source cursor with any synthetic intra-transaction `sub_seq` stripped (`0`).
    pub fn without_sub_seq(&self) -> Self {
        Self {
            monotonic: self.monotonic,
            order_key_be: self.order_key_be.clone(),
            sub_seq: 0,
            meta_bytes: self.meta_bytes.clone(),
        }
    }

    /// Creates a fixed-width monotonically ordered cursor carrying auxiliary metadata (e.g. MySQL `(file_seq, pos)` + GTID JSON).
    pub fn from_big_endian_with_meta(be_bytes: Vec<u8>, meta_bytes: Vec<u8>) -> Self {
        Self { monotonic: true, order_key_be: be_bytes, sub_seq: 0, meta_bytes }
    }

    /// Creates an opaque non-ordered token (e.g. MySQL GTID set or MongoDB BSON resumeToken)
    /// that refuses naive byte-lexicographic `<=` comparison.
    pub fn opaque_token(raw: Vec<u8>) -> Self {
        Self { monotonic: false, order_key_be: raw, sub_seq: 0, meta_bytes: Vec::new() }
    }

    pub fn is_monotonic(&self) -> bool {
        self.monotonic
    }

    pub fn raw_bytes(&self) -> &[u8] {
        &self.order_key_be
    }

    pub fn meta_bytes(&self) -> &[u8] {
        &self.meta_bytes
    }

    pub fn sub_seq(&self) -> u32 {
        self.sub_seq
    }

    pub fn to_u64(&self) -> Option<u64> {
        if self.monotonic && self.order_key_be.len() == 8 {
            Some(u64::from_be_bytes(self.order_key_be.as_slice().try_into().ok()?))
        } else {
            None
        }
    }

    /// Compares two monotonic cursors of matching width; returns `None` for non-ordered tokens (GTID/BSON).
    pub fn compare_monotonic(&self, other: &Self) -> Option<Ordering> {
        if !self.monotonic || !other.monotonic || self.order_key_be.len() != other.order_key_be.len() {
            return None;
        }
        Some(
            self.order_key_be
                .cmp(&other.order_key_be)
                .then_with(|| self.sub_seq.cmp(&other.sub_seq)),
        )
    }

    pub fn encode_wire(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(9 + self.order_key_be.len() + self.meta_bytes.len());
        out.push(if self.meta_bytes.is_empty() { u8::from(self.monotonic) } else { u8::from(self.monotonic) | 0x80 });
        out.extend_from_slice(&self.sub_seq.to_be_bytes());
        if !self.meta_bytes.is_empty() {
            out.extend_from_slice(&(self.order_key_be.len() as u32).to_be_bytes());
        }
        out.extend_from_slice(&self.order_key_be);
        out.extend_from_slice(&self.meta_bytes);
        out
    }

    pub fn decode_wire(bytes: &[u8]) -> Result<Self, ConnectorError> {
        if bytes.len() < 5 {
            return Err(ConnectorError::Protocol("truncated OpaqueCursor wire bytes".into()));
        }
        let has_meta = (bytes[0] & 0x80) != 0;
        let monotonic = match bytes[0] & 0x7F {
            0 => false,
            1 => true,
            other => return Err(ConnectorError::Protocol(format!("invalid cursor flag {other}"))),
        };
        let sub_seq = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
        if !has_meta {
            return Ok(Self { monotonic, order_key_be: bytes[5..].to_vec(), sub_seq, meta_bytes: Vec::new() });
        }
        if bytes.len() < 9 {
            return Err(ConnectorError::Protocol("truncated OpaqueCursor meta header".into()));
        }
        let klen = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]) as usize;
        if 9 + klen > bytes.len() {
            return Err(ConnectorError::Protocol("truncated OpaqueCursor key".into()));
        }
        Ok(Self {
            monotonic,
            order_key_be: bytes[9..9 + klen].to_vec(),
            sub_seq,
            meta_bytes: bytes[9 + klen..].to_vec(),
        })
    }
}

/// Lazy split-enumeration cursor persisted in [`TableSyncProgress`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitCursor(pub Vec<u8>);

/// Single bounded snapshot or incremental split assigned to a [`crate::source_api::SplitReader`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitDesc {
    pub split_id: u64,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncPhase {
    EnumeratingSplits,
    ReconcilingSplit,
    CatchingUpToFence,
    LiveStreaming,
    Quarantined { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSyncProgress {
    pub phase: SyncPhase,
    pub split_cursor: Option<SplitCursor>,
    pub inflight_splits: Vec<SplitDesc>,
    pub high_fence: Option<OpaqueCursor>,
    pub committed_cursor: Option<OpaqueCursor>,
}

/// Serializable schema registry entry stored per table inside [`ConnectorCheckpointState`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaVersionEntry {
    pub schema_ver: u32,
    pub column_names: Vec<String>,
    pub pk_columns: Vec<String>,
    pub rename_map: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSinkCommit {
    pub table: TableId,
    pub epoch_id: u64,
    pub txn_label: String,
    pub token_bytes: Vec<u8>,
}

/// Pre-commit batch/split boundary fence persisted before `commit_epoch` on non-2PC sinks
/// (`AtomicCas`, `IdempotentReplay`, `AtLeastOnce`) so post-crash replay never merges new upstream
/// rows into an already-committed `epoch_id`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InFlightEpochFence {
    pub table: TableId,
    pub epoch_id: u64,
    pub txn_label: String,
    #[serde(default)]
    pub attempt: u32,
    pub payload_hash: u64,
    pub upper_cursor: Option<OpaqueCursor>,
    #[serde(default)]
    pub split_desc: Option<SplitDesc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_descs: Vec<SplitDesc>,
    pub split_cursor: Option<SplitCursor>,
}

impl InFlightEpochFence {
    /// Returns the ordered splits fenced by this epoch, falling back to legacy `split_desc`.
    pub fn fenced_splits(&self) -> Vec<SplitDesc> {
        if !self.split_descs.is_empty() {
            self.split_descs.clone()
        } else {
            self.split_desc.iter().cloned().collect()
        }
    }
}

/// Unified connector checkpoint state embedded alongside `CheckpointManifest`
/// (keys use [`TableId::canonical_key`] for collision-free JSON persistence).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectorCheckpointState {
    pub global_min_cursor: Option<OpaqueCursor>,
    #[serde(default)]
    pub table_ordinals: BTreeMap<String, u32>,
    pub table_progress: BTreeMap<String, TableSyncProgress>,
    pub vnode_fingerprints: BTreeMap<String, Vec<u64>>,
    pub schema_registry: BTreeMap<String, SchemaVersionEntry>,
    pub pending_sink_tokens: Vec<PendingSinkCommit>,
    #[serde(default)]
    pub inflight_epoch_fences: BTreeMap<String, InFlightEpochFence>,
    /// Optional owning source [`TableId`] per `inflight_epoch_fences` sink key (populated for
    /// routed 2-table joins so sibling legs cannot steal or clear a crashed leg's fence).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inflight_fence_owners: BTreeMap<String, TableId>,
    /// Sink table keys whose split 0 MUST execute `WriteMode::OverwriteTable` even under
    /// `WriteMode::Append` (persisted by offline/`--online` `recover-table`, cleared once split 0 commits).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub overwrite_first_split_tables: BTreeSet<String>,
}
