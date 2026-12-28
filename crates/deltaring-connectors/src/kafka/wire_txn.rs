//! Kafka Producer & Transaction Coordinator Wire RPCs (`kafka::wire_txn`).
//!
//! Implements `Produce v3`, `FindCoordinator v1`, `InitProducerId v0`, `AddPartitionsToTxn v0`,
//! and `EndTxn v0` on [`KafkaBrokerConn`], plus Kafka error code classification.

use deltaring_connector::ConnectorError;

use super::wire_proto::{
    bounded_wire_count, read_i16, read_i32, read_i64, read_kstr, read_nullable_kstr,
    try_push_kbytes, try_push_kstr, try_push_nullable_kstr, BrokerNode, KafkaBrokerConn,
};

/// Returns `true` if a Kafka wire error code indicates a transient leader / coordinator move.
pub fn is_retriable_kafka_error(code: i16) -> bool {
    matches!(code, 3 | 5 | 6 | 7 | 14 | 15 | 16 | 19 | 20 | 51 | 56)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionProduceResult {
    pub partition: i32,
    pub error_code: i16,
    pub base_offset: i64,
}

impl KafkaBrokerConn {
    /// `Produce v7` (api_key = 0, version = 7) supporting idempotent, transactional & Zstd batches.
    pub fn produce_v7(
        &mut self,
        transactional_id: Option<&str>,
        acks: i16,
        timeout_ms: i32,
        topic: &str,
        partition_batches: &[(i32, &[u8])],
    ) -> Result<Vec<PartitionProduceResult>, ConnectorError> {
        let mut req = Vec::with_capacity(64 + partition_batches.iter().map(|(_, b)| b.len() + 12).sum::<usize>());
        try_push_nullable_kstr(&mut req, transactional_id)?;
        req.extend_from_slice(&acks.to_be_bytes());
        req.extend_from_slice(&timeout_ms.to_be_bytes());
        req.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&(partition_batches.len() as i32).to_be_bytes());
        for &(partition, batch_bytes) in partition_batches {
            req.extend_from_slice(&partition.to_be_bytes());
            try_push_kbytes(&mut req, batch_bytes)?;
        }
        let resp = self.send_and_recv(0, 7, &req)?;
        let mut off = 0usize;
        let tcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
        let mut out = Vec::with_capacity(partition_batches.len());
        for _ in 0..tcnt {
            let _tname = read_kstr(&resp, &mut off)?;
            let pcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 30)?;
            for _ in 0..pcnt {
                let partition = read_i32(&resp, &mut off)?;
                let error_code = read_i16(&resp, &mut off)?;
                let base_offset = read_i64(&resp, &mut off)?;
                let _log_append_time = read_i64(&resp, &mut off)?;
                let _log_start_offset = read_i64(&resp, &mut off)?;
                out.push(PartitionProduceResult { partition, error_code, base_offset });
            }
        }
        let _throttle = read_i32(&resp, &mut off)?;
        Ok(out)
    }

    /// `FindCoordinator v1` (api_key = 10, version = 1). `key_type = 0` (GROUP), `1` (TRANSACTION).
    pub fn find_coordinator_v1(
        &mut self,
        key: &str,
        key_type: i8,
    ) -> Result<(i16, Option<BrokerNode>), ConnectorError> {
        let mut req = Vec::with_capacity(8 + key.len());
        try_push_kstr(&mut req, key)?;
        req.push(key_type as u8);
        let resp = self.send_and_recv(10, 1, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let error_code = read_i16(&resp, &mut off)?;
        let _error_msg = read_nullable_kstr(&resp, &mut off)?;
        let node_id = read_i32(&resp, &mut off)?;
        let host = read_kstr(&resp, &mut off)?;
        let port = read_i32(&resp, &mut off)?;
        if error_code != 0 {
            return Ok((error_code, None));
        }
        Ok((0, Some(BrokerNode { node_id, host, port })))
    }

    /// `InitProducerId v0` (api_key = 22, version = 0).
    pub fn init_producer_id_v0(
        &mut self,
        transactional_id: Option<&str>,
        transaction_timeout_ms: i32,
    ) -> Result<(i16, i64, i16), ConnectorError> {
        let mut req = Vec::with_capacity(16 + transactional_id.map_or(0, str::len));
        try_push_nullable_kstr(&mut req, transactional_id)?;
        req.extend_from_slice(&transaction_timeout_ms.to_be_bytes());
        let resp = self.send_and_recv(22, 0, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let error_code = read_i16(&resp, &mut off)?;
        let producer_id = read_i64(&resp, &mut off)?;
        let producer_epoch = read_i16(&resp, &mut off)?;
        Ok((error_code, producer_id, producer_epoch))
    }

    /// `AddPartitionsToTxn v0` (api_key = 24, version = 0).
    pub fn add_partitions_to_txn_v0(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        topic: &str,
        partitions: &[i32],
    ) -> Result<Vec<(i32, i16)>, ConnectorError> {
        let mut req = Vec::with_capacity(32 + transactional_id.len() + topic.len() + partitions.len() * 4);
        try_push_kstr(&mut req, transactional_id)?;
        req.extend_from_slice(&producer_id.to_be_bytes());
        req.extend_from_slice(&producer_epoch.to_be_bytes());
        req.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&(partitions.len() as i32).to_be_bytes());
        for &p in partitions {
            req.extend_from_slice(&p.to_be_bytes());
        }
        let resp = self.send_and_recv(24, 0, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let tcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
        let mut out = Vec::new();
        for _ in 0..tcnt {
            let _tname = read_kstr(&resp, &mut off)?;
            let pcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
            for _ in 0..pcnt {
                let p = read_i32(&resp, &mut off)?;
                let err = read_i16(&resp, &mut off)?;
                out.push((p, err));
            }
        }
        Ok(out)
    }

    /// `EndTxn v0` (api_key = 26, version = 0). `commit = true` commits; `false` aborts.
    pub fn end_txn_v0(
        &mut self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        commit: bool,
    ) -> Result<i16, ConnectorError> {
        let mut req = Vec::with_capacity(16 + transactional_id.len());
        try_push_kstr(&mut req, transactional_id)?;
        req.extend_from_slice(&producer_id.to_be_bytes());
        req.extend_from_slice(&producer_epoch.to_be_bytes());
        req.push(u8::from(commit));
        let resp = self.send_and_recv(26, 0, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        read_i16(&resp, &mut off)
    }
}
