//! `SinkWriteOp` -> `ChangelogBatch` Normalization Helpers for Kafka Sink (`kafka::sink_codec`).

use std::collections::VecDeque;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use arrow_array::{Array, RecordBatch, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, KafkaSinkCommitMode, RowKind, SinkWriteOp, ORDERED_OP_COLUMN,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::formats::EncodedMessage;

use super::cluster::KafkaClusterClient;
use super::sink::KafkaSinkRuntimeConfig;
use super::wire_txn::is_retriable_kafka_error;

/// KIP-98 non-negative 31-bit Kafka idempotent/transactional sequence wrap (`0..=i32::MAX`).
#[inline]
pub(super) fn advance_kafka_seq(seq: i32, cnt: i32) -> i32 {
    ((seq as u32).wrapping_add(cnt as u32) & 0x7FFF_FFFF) as i32
}

pub(super) fn init_producer(
    cluster: &mut KafkaClusterClient,
    cfg: &KafkaSinkRuntimeConfig,
) -> Result<(i64, i16), ConnectorError> {
    match cfg.commit_mode {
        KafkaSinkCommitMode::Idempotent => cluster.init_idempotent_producer(),
        KafkaSinkCommitMode::Transactional => {
            let txn_timeout_ms = i32::try_from(cfg.transaction_timeout_ms)
                .map_err(|_| ConnectorError::InvalidInput("Kafka transaction_timeout_ms exceeds i32::MAX".into()))?;
            let txn_id = cfg.transactional_id.as_deref().ok_or_else(|| {
                ConnectorError::InvalidInput("transactional Kafka sink requires transactional_id".into())
            })?;
            for attempt in 0..10 {
                let (err, pid, epoch) = match cluster
                    .txn_coordinator_conn(txn_id)
                    .and_then(|c| c.init_producer_id_v0(Some(txn_id), txn_timeout_ms))
                {
                    Ok(v) => v,
                    Err(e) => { cluster.invalidate_txn_coordinator(txn_id); return Err(e); }
                };
                if err == 0 { return Ok((pid, epoch)); }
                if matches!(err, 15 | 16) { cluster.invalidate_txn_coordinator(txn_id); }
                if is_retriable_kafka_error(err) && attempt < 9 {
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
                return Err(ConnectorError::Protocol(format!("Kafka InitProducerId('{txn_id}') error_code={err}")));
            }
            Err(ConnectorError::Transport("Kafka transactional InitProducerId retries exhausted".into()))
        }
    }
}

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

fn validate_full_column_mask(rb: &RecordBatch, mask: Option<&[bool]>) -> Result<(), ConnectorError> {
    let Some(m) = mask else { return Ok(()); };
    let ncols = rb.num_columns();
    let has_op = rb.schema().index_of(ORDERED_OP_COLUMN).is_ok();
    if m.len() != ncols && !(has_op && m.len() + 1 == ncols) {
        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
    }
    if m.iter().any(|&c| !c) {
        return Err(ConnectorError::InvalidInput(
            "KafkaTransactionalSink does not support partial-column masks (supports_partial_column_update = false)".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_kafka_write_op(
    op: &SinkWriteOp<'_>,
    supports_cdc: bool,
    codec_name: &str,
) -> Result<(), ConnectorError> {
    match op {
        SinkWriteOp::Append(_) => Ok(()),
        SinkWriteOp::OverwritePartition { .. } => Err(ConnectorError::InvalidInput(
            "KafkaTransactionalSink does not support SinkWriteOp::OverwritePartition".into(),
        )),
        SinkWriteOp::Upsert { batch, changed_cols_mask } => {
            if !supports_cdc {
                return Err(ConnectorError::InvalidInput(format!(
                    "KafkaTransactionalSink codec '{codec_name}' does not support Upsert (supports_cdc_ops = false)"
                )));
            }
            validate_full_column_mask(batch, *changed_cols_mask)
        }
        SinkWriteOp::DeleteByKey(_) | SinkWriteOp::DeleteExactRows(_) => {
            if !supports_cdc {
                return Err(ConnectorError::InvalidInput(format!(
                    "KafkaTransactionalSink codec '{codec_name}' does not support Delete ops (supports_cdc_ops = false)"
                )));
            }
            Ok(())
        }
        SinkWriteOp::OrderedChangelog(cb) => {
            if !supports_cdc {
                return Err(ConnectorError::InvalidInput(format!(
                    "KafkaTransactionalSink codec '{codec_name}' does not support OrderedChangelog (supports_cdc_ops = false)"
                )));
            }
            validate_full_column_mask(&cb.batch.payload, cb.changed_cols_mask.as_deref())
        }
    }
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
        SinkWriteOp::Append(rb) | SinkWriteOp::Upsert { batch: rb, .. } => {
            wrap(rb, RowKind::Insert, 1)
        }
        SinkWriteOp::DeleteByKey(rb) | SinkWriteOp::DeleteExactRows(rb) => {
            wrap(rb, RowKind::Delete, -1)
        }
        SinkWriteOp::OverwritePartition { .. } => Err(ConnectorError::InvalidInput(
            "KafkaTransactionalSink does not support SinkWriteOp::OverwritePartition".into(),
        )),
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

    #[test]
    fn init_producer_rejects_transaction_timeout_ms_over_i32_max() {
        let mut cluster = KafkaClusterClient::new(super::super::cluster::KafkaClusterConfig {
            brokers: vec!["127.0.0.1:1".into()], client_id: "t".into(), sasl: None,
            connect_timeout: Duration::from_millis(50), io_timeout: Duration::from_millis(50), tls: None,
        });
        let cfg = KafkaSinkRuntimeConfig {
            cluster: cluster.cfg.clone(), topic: "orders".into(),
            compression: super::super::record_batch::KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Transactional,
            transactional_id: Some("tx1".into()), transaction_timeout_ms: u32::MAX,
            key_columns: vec![], pipeline_id: 1,
        };
        assert!(matches!(init_producer(&mut cluster, &cfg), Err(ConnectorError::InvalidInput(_))));
    }
}
