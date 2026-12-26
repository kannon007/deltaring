//! Pure Safe-Rust Synchronous NATS JetStream Source & Sink (`deltaring-connectors::nats`).

#![forbid(unsafe_code)]

pub mod cdc_stream;
pub mod connector;
pub mod doctor;
pub mod jetstream;
pub mod jetstream_consumer;
mod sink;
pub mod wire;

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, OpaqueCursor, RowKind, SinkWriteOp, ORDERED_OP_COLUMN,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use serde::{Deserialize, Serialize};

pub use cdc_stream::NatsJetStreamCdcStream;
pub use connector::{NatsJetStreamSink, NatsJetStreamSource};
pub use jetstream::{
    parse_js_ack_reply, ConsumerInfo, JetStreamClient, JsAckMeta, JsApiError, JsMessage, PubAck,
    PublishBatchReport, StreamInfo,
};
pub use jetstream_consumer::{clamp_pull_expires, validate_existing_pull_consumer};
pub use wire::{
    append_hpub_frame, append_pub_frame, append_sub_unsub, parse_nats_server_addr,
    NatsConnectOptions, NatsFrame, NatsMessage, NatsServerInfo, NatsWireConn,
};

fn is_zero_u32(v: &u32) -> bool { *v == 0 }

/// Checkpoint cursor persisted in [`OpaqueCursor`] with gap-safe VOQ ordering and resume floor:
/// - 12-byte big-endian `order_key_be = [effective_resume_seq: u64 BE | same_wm_sub_seq: u32 BE]`
///   so `-NAK` gaps never prematurely close `DrainedWatermark` fences while `VoqCoordinator`
///   redeliveries remain strictly monotonic across same-watermark batches
/// - `safe_resume_seq`: contiguous gap-safe resume floor for consumer recreation
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NatsJetStreamCursor {
    pub stream: String,
    pub last_stream_seq: u64,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub same_wm_sub_seq: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub safe_resume_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_xid: Option<u64>,
}

impl NatsJetStreamCursor {
    pub fn new(stream: impl Into<String>, last_stream_seq: u64) -> Self {
        Self {
            stream: stream.into(),
            last_stream_seq,
            same_wm_sub_seq: 0,
            safe_resume_seq: None,
            commit_xid: None,
        }
    }

    pub fn with_same_wm_sub_seq(mut self, same_wm_sub_seq: u32) -> Self {
        self.same_wm_sub_seq = same_wm_sub_seq;
        self
    }

    pub fn with_safe_resume_seq(mut self, safe_resume_seq: u64) -> Self {
        self.safe_resume_seq = Some(safe_resume_seq);
        self
    }

    pub fn with_commit_xid(mut self, commit_xid: u64) -> Self {
        self.commit_xid = Some(commit_xid);
        self
    }

    /// Returns the gap-safe resume floor (`safe_resume_seq`), falling back to `last_stream_seq`
    /// for legacy cursors that did not persist `safe_resume_seq`.
    pub fn effective_resume_seq(&self) -> u64 {
        self.safe_resume_seq.unwrap_or(self.last_stream_seq)
    }

    pub fn to_opaque(&self) -> Result<OpaqueCursor, ConnectorError> {
        let meta = serde_json::to_vec(self).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mut order_key = Vec::with_capacity(12);
        order_key.extend_from_slice(&self.effective_resume_seq().to_be_bytes());
        order_key.extend_from_slice(&self.same_wm_sub_seq.to_be_bytes());
        Ok(OpaqueCursor::from_big_endian_with_meta(order_key, meta))
    }

    pub fn from_opaque(cur: &OpaqueCursor, default_stream: &str) -> Result<Self, ConnectorError> {
        if !cur.meta_bytes().is_empty() {
            return serde_json::from_slice(cur.meta_bytes()).map_err(|e| {
                ConnectorError::InvalidInput(format!("invalid NatsJetStreamCursor meta: {e}"))
            });
        }
        if cur.is_monotonic() && cur.raw_bytes().len() == 12 {
            let seq = u64::from_be_bytes(cur.raw_bytes()[..8].try_into().expect("8B"));
            let sub = u32::from_be_bytes(cur.raw_bytes()[8..12].try_into().expect("4B"));
            return Ok(Self::new(default_stream, seq).with_same_wm_sub_seq(sub));
        }
        if let Some(seq) = cur.to_u64() {
            return Ok(Self::new(default_stream, seq));
        }
        if !cur.raw_bytes().is_empty() {
            return serde_json::from_slice(cur.raw_bytes()).map_err(|e| {
                ConnectorError::InvalidInput(format!("invalid NatsJetStreamCursor raw: {e}"))
            });
        }
        Ok(Self::new(default_stream, 0))
    }
}

pub(crate) fn sink_op_to_changelog(
    op: SinkWriteOp<'_>,
    pid: u32,
    ep: u64,
    accepts_ordered: bool,
) -> Result<ChangelogBatch, ConnectorError> {
    match op {
        SinkWriteOp::Append(rb) => {
            let n = rb.num_rows();
            let env = FrameEnvelope::new_data(pid, 1, 0, ep, 0, 1, n as u32);
            let db = DeltaBatch::try_new(env, rb.clone(), None, None)?;
            Ok(ChangelogBatch::from_deltaring(db)
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; n])))
        }
        SinkWriteOp::OrderedChangelog(cb) => {
            if !accepts_ordered {
                return Err(ConnectorError::InvalidInput(
                    "NatsJetStreamSink requires CdcJson format for OrderedChangelog (accepts_ordered_op_stream = false)".into(),
                ));
            }
            if let Some(m) = cb.changed_cols_mask.as_deref() {
                let ncols = cb.batch.payload.num_columns();
                let has_op = cb.batch.payload.schema().index_of(ORDERED_OP_COLUMN).is_ok();
                if m.len() != ncols && !(has_op && m.len() + 1 == ncols) {
                    return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                }
                if m.iter().any(|&c| !c) {
                    return Err(ConnectorError::InvalidInput(
                        "NatsJetStreamSink does not support partial-column masks (supports_partial_column_update = false)".into(),
                    ));
                }
            }
            strip_ordered_op(cb, pid, ep)
        }
        SinkWriteOp::Upsert { .. } => Err(ConnectorError::InvalidInput(
            "NatsJetStreamSink does not support SinkWriteOp::Upsert (supports_upsert = false)".into(),
        )),
        SinkWriteOp::DeleteByKey(_) => Err(ConnectorError::InvalidInput(
            "NatsJetStreamSink does not support SinkWriteOp::DeleteByKey (supports_delete_by_key = false)".into(),
        )),
        SinkWriteOp::DeleteExactRows(_) => Err(ConnectorError::InvalidInput(
            "NatsJetStreamSink does not support SinkWriteOp::DeleteExactRows (supports_exact_keyless_delete = false)".into(),
        )),
        SinkWriteOp::OverwritePartition { .. } => Err(ConnectorError::InvalidInput(
            "NatsJetStreamSink does not support SinkWriteOp::OverwritePartition (supports_partition_overwrite = false)".into(),
        )),
    }
}

fn strip_ordered_op(cb: &ChangelogBatch, pid: u32, ep: u64) -> Result<ChangelogBatch, ConnectorError> {
    let rb = &cb.batch.payload;
    let Ok(op_idx) = rb.schema().index_of(ORDERED_OP_COLUMN) else { return Ok(cb.clone()); };
    let op_arr = rb.column(op_idx).as_any().downcast_ref::<UInt8Array>()
        .ok_or_else(|| ConnectorError::Protocol("OrderedChangelog __op must be UInt8".into()))?;
    let (mut kinds, mut weights) = (Vec::with_capacity(rb.num_rows()), Vec::with_capacity(rb.num_rows()));
    for r in 0..rb.num_rows() {
        let is_del = !op_arr.is_null(r) && op_arr.value(r) == 1;
        kinds.push(if is_del { RowKind::Delete } else { RowKind::Insert } as u8);
        weights.push(if is_del { -1 } else { 1 });
    }
    let fields: Vec<Arc<Field>> = rb.schema().fields().iter().enumerate().filter(|&(i, _)| i != op_idx).map(|(_, f)| Arc::clone(f)).collect();
    let cols: Vec<_> = rb.columns().iter().enumerate().filter(|&(i, _)| i != op_idx).map(|(_, c)| Arc::clone(c)).collect();
    let stripped = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
    let env = FrameEnvelope::new_data(pid, 1, 0, ep, cb.batch.envelope.watermark_ts, 1, stripped.num_rows() as u32);
    let db = DeltaBatch::try_new(env, stripped, cb.batch.dlq_mask.clone(), Some(ScalarBuffer::from(weights)))?;
    Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(kinds)))
}
