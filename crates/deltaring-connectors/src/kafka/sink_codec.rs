//! `SinkWriteOp` -> `ChangelogBatch` Normalization Helpers for Kafka Sink (`kafka::sink_codec`).

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, RowKind, SinkWriteOp, ORDERED_OP_COLUMN,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::formats::EncodedMessage;

/// Target cap (`900 KiB`) per Kafka `RecordBatch v2` to stay safely under default `1 MiB` `max.message.bytes`.
pub(super) const MAX_KAFKA_RECORD_BATCH_BYTES: usize = 900 * 1024;

/// Splits a partition's encoded messages into chunks of `<= MAX_KAFKA_RECORD_BATCH_BYTES`.
pub(super) fn chunk_partition_messages(msgs: Vec<EncodedMessage>) -> VecDeque<Vec<EncodedMessage>> {
    let mut chunks = VecDeque::new();
    let mut cur = Vec::new();
    let mut cur_bytes = 61usize; // RecordBatch v2 header
    for m in msgs {
        let est = 32 + m.key.as_ref().map_or(0, Vec::len) + m.value.as_ref().map_or(0, Vec::len);
        if !cur.is_empty() && cur_bytes.saturating_add(est) > MAX_KAFKA_RECORD_BATCH_BYTES {
            chunks.push_back(std::mem::take(&mut cur));
            cur_bytes = 61;
        }
        cur_bytes = cur_bytes.saturating_add(est);
        cur.push(m);
    }
    if !cur.is_empty() {
        chunks.push_back(cur);
    }
    chunks
}

pub(super) fn sink_op_to_changelog(
    op: SinkWriteOp<'_>,
    pipeline_id: u32,
    epoch_id: u64,
) -> Result<ChangelogBatch, ConnectorError> {
    let wrap = |rb: &RecordBatch, kind: RowKind, z: i32| -> Result<ChangelogBatch, ConnectorError> {
        let n = rb.num_rows();
        let env = FrameEnvelope::new_data(pipeline_id, 1, 0, epoch_id, 0, 1, n as u32);
        let z_opt = (z != 1).then(|| ScalarBuffer::from(vec![z; n]));
        let db = DeltaBatch::try_new(env, rb.clone(), None, z_opt)?;
        Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(vec![kind as u8; n])))
    };
    match op {
        SinkWriteOp::OrderedChangelog(cb) => strip_ordered_op_column(cb, pipeline_id, epoch_id),
        SinkWriteOp::Append(rb)
        | SinkWriteOp::Upsert { batch: rb, .. }
        | SinkWriteOp::OverwritePartition { batch: rb, .. } => wrap(rb, RowKind::Insert, 1),
        SinkWriteOp::DeleteByKey(rb) | SinkWriteOp::DeleteExactRows(rb) => {
            wrap(rb, RowKind::Delete, -1)
        }
    }
}

fn strip_ordered_op_column(
    cb: &ChangelogBatch,
    pipeline_id: u32,
    epoch_id: u64,
) -> Result<ChangelogBatch, ConnectorError> {
    let rb = &cb.batch.payload;
    let Ok(op_idx) = rb.schema().index_of(ORDERED_OP_COLUMN) else {
        return Ok(cb.clone());
    };
    let op_arr = rb
        .column(op_idx)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(|| ConnectorError::Protocol("OrderedChangelog __op must be UInt8".into()))?;
    let mut kinds = Vec::with_capacity(rb.num_rows());
    let mut weights = Vec::with_capacity(rb.num_rows());
    for r in 0..rb.num_rows() {
        if !op_arr.is_null(r) && op_arr.value(r) == 1 {
            kinds.push(RowKind::Delete as u8);
            weights.push(-1);
        } else {
            kinds.push(RowKind::Insert as u8);
            weights.push(1);
        }
    }
    let fields: Vec<Arc<Field>> = rb
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != op_idx)
        .map(|(_, f)| Arc::clone(f))
        .collect();
    let cols: Vec<_> = rb
        .columns()
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != op_idx)
        .map(|(_, c)| Arc::clone(c))
        .collect();
    let stripped = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
    let env = FrameEnvelope::new_data(
        pipeline_id, 1, 0, epoch_id, cb.batch.envelope.watermark_ts, 1, stripped.num_rows() as u32,
    );
    let db = DeltaBatch::try_new(env, stripped, cb.batch.dlq_mask.clone(), Some(ScalarBuffer::from(weights)))?;
    Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(kinds)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_partition_messages_respects_900kib_cap() {
        // 5 messages x 300 KiB = 1.5 MiB -> must split into chunks <= 900 KiB
        let msgs: Vec<EncodedMessage> = (0..5)
            .map(|i| EncodedMessage {
                key: Some(format!("k{i}").into_bytes()),
                value: Some(vec![b'x'; 300 * 1024]),
                timestamp_ms: Some(1000),
            })
            .collect();
        let chunks = chunk_partition_messages(msgs);
        assert_eq!(chunks.len(), 3, "2 + 2 + 1 = 3 chunks <= 900 KiB each");
        assert_eq!(chunks[0].len(), 2);
        assert_eq!(chunks[1].len(), 2);
        assert_eq!(chunks[2].len(), 1);
    }
}
