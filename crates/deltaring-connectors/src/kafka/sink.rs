//! Production Pure Safe-Rust Kafka Idempotent & Transactional Sink (`kafka::sink`).
//!
//! Implements `SinkSchemaAdmin + TransactionalTableSink` (`ManagedTableSink` via blanket impl):
//! - Idempotent producer (`InitProducerId(None)` + monotonic per-partition sequence numbers)
//! - Transactional producer (`FindCoordinator(1)` + `InitProducerId(Some(txn_id))` +
//!   `AddPartitionsToTxn` + `Produce v3` + `EndTxn(commit/abort)`)
//! - Kafka Murmur2 key partitioning + `None/Snappy/LZ4/Zstd` compression + pluggable codecs.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, KafkaSinkCommitMode,
    PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};

use crate::auth_crypto::kafka_murmur2;
use crate::formats::{EncodedMessage, StreamFormatCodec};

use super::cluster::{KafkaClusterClient, KafkaClusterConfig};
use super::record_batch::{
    encode_record_batch_v2, KafkaCompression, ProduceItem, RecordBatchEncodeMeta,
};
use super::sink_codec::{
    advance_kafka_seq, chunk_partition_messages, init_producer, sink_op_to_changelog,
    validate_kafka_write_op,
};
use super::wire_txn::is_retriable_kafka_error;

#[derive(Clone, Debug)]
pub struct KafkaSinkRuntimeConfig {
    pub cluster: KafkaClusterConfig, pub topic: String, pub compression: KafkaCompression,
    pub commit_mode: KafkaSinkCommitMode, pub transactional_id: Option<String>,
    pub transaction_timeout_ms: u32, pub key_columns: Vec<String>, pub pipeline_id: u32,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum TxnState { Idle, Active, Uncertain }

pub struct KafkaTransactionalSink {
    cfg: KafkaSinkRuntimeConfig, table_id: TableId, cluster: KafkaClusterClient,
    codec: Arc<dyn StreamFormatCodec>, schema: Option<TableSpec>, partitions: Vec<i32>,
    producer_id: i64, producer_epoch: i16, next_seq: HashMap<i32, i32>, rr_part: usize,
    active_epoch: Option<u64>, staged_rows: u64, txn_partitions: BTreeSet<i32>,
    txn_state: TxnState, needs_producer_reinit: bool, produce_uncertain: bool,
    prepared_token: Option<(String, u64)>, last_committed: Option<(String, u64)>,
}

impl KafkaTransactionalSink {
    pub fn connect(cfg: KafkaSinkRuntimeConfig, codec: Arc<dyn StreamFormatCodec>) -> Result<Self, ConnectorError> {
        let mut cluster = KafkaClusterClient::new(cfg.cluster.clone());
        let ts = [cfg.topic.clone()];
        let _ = cluster.refresh_metadata(Some(&ts))?;
        let partitions = cluster.topic_partitions(&cfg.topic);
        if partitions.is_empty() {
            return Err(ConnectorError::PreflightRejected(format!(
                "Kafka sink topic '{}' has 0 partitions or does not exist", cfg.topic
            )));
        }
        let (producer_id, producer_epoch) = init_producer(&mut cluster, &cfg)?;
        let table_id = TableId::new("kafka", cfg.topic.clone());
        Ok(Self {
            cfg, table_id, cluster, codec, schema: None, partitions, producer_id, producer_epoch,
            next_seq: HashMap::new(), rr_part: 0, active_epoch: None, staged_rows: 0,
            txn_partitions: BTreeSet::new(), txn_state: TxnState::Idle,
            needs_producer_reinit: false, produce_uncertain: false,
            prepared_token: None, last_committed: None,
        })
    }

    pub fn producer_id(&self) -> i64 { self.producer_id }
    pub fn producer_epoch(&self) -> i16 { self.producer_epoch }
    pub fn needs_producer_reinit(&self) -> bool { self.needs_producer_reinit }

    fn reinit_producer(&mut self) -> Result<(), ConnectorError> {
        if let Some(ref txn_id) = self.cfg.transactional_id { self.cluster.invalidate_txn_coordinator(txn_id); }
        let (pid, epoch) = init_producer(&mut self.cluster, &self.cfg)?;
        self.producer_id = pid; self.producer_epoch = epoch;
        self.next_seq.clear(); self.txn_partitions.clear();
        self.txn_state = TxnState::Idle; self.needs_producer_reinit = false; self.produce_uncertain = false;
        Ok(())
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let cdc = self.codec.supports_cdc_ops();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay, accepts_ordered_op_stream: cdc,
            supports_upsert: cdc, supports_delete_by_key: cdc, supports_exact_keyless_delete: cdc,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }

    fn choose_partition(&mut self, key: Option<&[u8]>) -> i32 {
        let n = self.partitions.len();
        if let Some(k) = key {
            let h = (kafka_murmur2(k) & 0x7FFF_FFFF) as usize;
            self.partitions[h % n]
        } else {
            let p = self.partitions[self.rr_part % n];
            self.rr_part = self.rr_part.wrapping_add(1);
            p
        }
    }

    fn add_partitions_to_txn(&mut self, new_parts: &[i32]) -> Result<(), ConnectorError> {
        if new_parts.is_empty() { return Ok(()); }
        let Some(txn_id) = self.cfg.transactional_id.clone() else { return Ok(()); };
        for attempt in 0..6 {
            let res = match self.cluster.txn_coordinator_conn(&txn_id).and_then(|c| {
                c.add_partitions_to_txn_v0(&txn_id, self.producer_id, self.producer_epoch, &self.cfg.topic, new_parts)
            }) {
                Ok(r) => r,
                Err(e) => { self.cluster.invalidate_txn_coordinator(&txn_id); return Err(e); }
            };
            let (mut retriable, mut need_inv) = (false, false);
            for (p, err) in res {
                if err == 0 {
                    self.txn_partitions.insert(p);
                } else {
                    if matches!(err, 15 | 16) { need_inv = true; }
                    if is_retriable_kafka_error(err) && attempt < 5 {
                        retriable = true;
                    } else {
                        if need_inv { self.cluster.invalidate_txn_coordinator(&txn_id); }
                        return Err(ConnectorError::Protocol(format!("Kafka AddPartitionsToTxn {}[{p}] error_code={err}", self.cfg.topic)));
                    }
                }
            }
            if !retriable { return Ok(()); }
            if need_inv { self.cluster.invalidate_txn_coordinator(&txn_id); }
            thread::sleep(Duration::from_millis(150));
        }
        Err(ConnectorError::Transport("Kafka AddPartitionsToTxn retries exhausted".into()))
    }

    fn finish_txn(&mut self, commit: bool) -> Result<(), ConnectorError> {
        if self.cfg.commit_mode != KafkaSinkCommitMode::Transactional || self.txn_partitions.is_empty() {
            self.txn_partitions.clear();
            return Ok(());
        }
        let Some(txn_id) = self.cfg.transactional_id.clone() else { return Ok(()); };
        for attempt in 0..8 {
            let err = match self.cluster.txn_coordinator_conn(&txn_id).and_then(|c| {
                c.end_txn_v0(&txn_id, self.producer_id, self.producer_epoch, commit)
            }) {
                Ok(code) => code,
                Err(e) => { self.cluster.invalidate_txn_coordinator(&txn_id); return Err(e); }
            };
            if err == 0 { self.txn_partitions.clear(); return Ok(()); }
            if matches!(err, 15 | 16) { self.cluster.invalidate_txn_coordinator(&txn_id); }
            if is_retriable_kafka_error(err) && attempt < 7 {
                thread::sleep(Duration::from_millis(150));
                continue;
            }
            self.cluster.invalidate_txn_coordinator(&txn_id);
            return Err(ConnectorError::Protocol(format!("Kafka EndTxn(commit={commit}) failed error_code={err}")));
        }
        Err(ConnectorError::Transport("Kafka EndTxn retries exhausted".into()))
    }

    fn produce_encoded(&mut self, encoded: Vec<EncodedMessage>, logical_rows: u64) -> Result<u64, ConnectorError> {
        if encoded.is_empty() { return Ok(0); }
        if self.cfg.commit_mode == KafkaSinkCommitMode::Idempotent && self.needs_producer_reinit {
            self.reinit_producer()?;
            self.txn_state = TxnState::Active;
        } else if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional
            && (self.produce_uncertain || self.txn_state == TxnState::Uncertain)
        {
            return Err(ConnectorError::Protocol(
                "cannot produce into uncertain Kafka transaction; call begin_epoch or abort_by_label".into(),
            ));
        }
        let mut by_part: BTreeMap<i32, Vec<EncodedMessage>> = BTreeMap::new();
        for msg in encoded {
            let p = self.choose_partition(msg.key.as_deref());
            by_part.entry(p).or_default().push(msg);
        }
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional {
            let new_parts: Vec<i32> = by_part.keys().copied().filter(|p| !self.txn_partitions.contains(p)).collect();
            if let Err(e) = self.add_partitions_to_txn(&new_parts) {
                self.txn_state = TxnState::Uncertain;
                self.needs_producer_reinit = true;
                self.produce_uncertain = true;
                return Err(e);
            }
        }
        let mut queues: BTreeMap<i32, VecDeque<Vec<EncodedMessage>>> = by_part
            .into_iter()
            .map(|(p, msgs)| (p, chunk_partition_messages(msgs)))
            .collect();
        let txn_ref = (self.cfg.commit_mode == KafkaSinkCommitMode::Transactional)
            .then_some(self.cfg.transactional_id.as_deref())
            .flatten();
        while !queues.is_empty() {
            let mut wire_batches: Vec<(i32, Vec<u8>)> = Vec::with_capacity(queues.len());
            let mut chunk_counts: HashMap<i32, i32> = HashMap::with_capacity(queues.len());
            let parts: Vec<i32> = queues.keys().copied().collect();
            for p in parts {
                let chunk = queues.get_mut(&p).and_then(VecDeque::pop_front).unwrap_or_default();
                if queues.get(&p).is_some_and(VecDeque::is_empty) { queues.remove(&p); }
                if chunk.is_empty() { continue; }
                let base_seq = self.next_seq.get(&p).copied().unwrap_or(0);
                let base_ts = chunk.first().and_then(|m| m.timestamp_ms).unwrap_or(0);
                let items: Vec<ProduceItem<'_>> = chunk
                    .iter()
                    .map(|m| (m.key.as_deref(), m.value.as_deref(), m.timestamp_ms.unwrap_or(base_ts)))
                    .collect();
                let meta = RecordBatchEncodeMeta {
                    producer_id: self.producer_id,
                    producer_epoch: self.producer_epoch,
                    base_sequence: base_seq,
                    is_transactional: self.cfg.commit_mode == KafkaSinkCommitMode::Transactional,
                    compression: self.cfg.compression,
                };
                let raw = encode_record_batch_v2(base_ts, &items, &meta)?;
                chunk_counts.insert(p, chunk.len() as i32);
                wire_batches.push((p, raw));
            }
            let out = self.cluster.produce_to_leaders_detailed(txn_ref, &self.cfg.topic, &wire_batches);
            for r in &out.succeeded {
                if let Some(&cnt) = chunk_counts.get(&r.partition) {
                    let entry = self.next_seq.entry(r.partition).or_insert(0);
                    *entry = advance_kafka_seq(*entry, cnt);
                }
            }
            if !out.uncertain_partitions.is_empty() {
                self.needs_producer_reinit = true;
                self.produce_uncertain = true;
                if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional {
                    self.txn_state = TxnState::Uncertain;
                }
            }
            out.result?;
        }
        self.staged_rows = self.staged_rows.saturating_add(logical_rows);
        Ok(logical_rows)
    }
}

impl SinkSchemaAdmin for KafkaTransactionalSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.schema.clone()) }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.schema = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let evolved = apply_evolutions_to_schema(self.schema.as_ref().map(|s| s.schema.as_ref()), actions);
                let pks = self.schema.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_else(|| self.cfg.key_columns.clone());
                self.schema = Some(TableSpec::new(table.clone(), evolved, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for KafkaTransactionalSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, _txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "KafkaTransactionalSink does not support WriteMode::OverwriteTable/OverwritePartition (append-only stream sink)".into(),
            ));
        }
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional {
            if self.txn_state == TxnState::Uncertain || self.needs_producer_reinit {
                if !self.txn_partitions.is_empty() { let _ = self.finish_txn(false); }
                self.reinit_producer()?;
            } else if !self.txn_partitions.is_empty() {
                if let Err(e) = self.finish_txn(false) {
                    self.txn_state = TxnState::Uncertain;
                    self.needs_producer_reinit = true;
                    return Err(e);
                }
            }
        } else if self.needs_producer_reinit {
            self.reinit_producer()?;
        }
        self.active_epoch = Some(epoch_id);
        self.staged_rows = 0;
        self.prepared_token = None;
        self.txn_partitions.clear();
        self.txn_state = TxnState::Active;
        self.produce_uncertain = false;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let Some(ep) = self.active_epoch else {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        };
        validate_kafka_write_op(&op, self.codec.supports_cdc_ops(), self.codec.name())?;
        let cb = sink_op_to_changelog(op, self.cfg.pipeline_id, ep)?;
        let valid_rows = cb.batch.num_rows().saturating_sub(cb.batch.dlq_count()) as u64;
        let encoded = self.codec.encode_batch(&cb, &self.cfg.key_columns)?;
        self.produce_encoded(encoded, valid_rows)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional && self.txn_state == TxnState::Uncertain {
            return Err(ConnectorError::Protocol(
                "cannot prepare uncertain Kafka transaction; call begin_epoch or abort_by_label".into(),
            ));
        }
        let label = format!("{txn_label}:{epoch_id}");
        self.prepared_token = Some((label.clone(), epoch_id));
        Ok(PreparedToken(label.into_bytes()))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let label = String::from_utf8_lossy(&token.0).into_owned();
        if self.prepared_token.is_none() && self.active_epoch.is_none() {
            if let Some((_, committed_ep)) = self.last_committed.as_ref().filter(|(l, _)| l == &label) {
                return Ok(SinkReceipt {
                    sink_kind: "kafka",
                    epoch_or_version: *committed_ep,
                    physical_rows_written: 0,
                    skipped_duplicate: true,
                });
            }
        }
        let prepared_ep = match self.prepared_token.as_ref() {
            Some((l, ep)) if l == &label => *ep,
            _ => {
                return Err(ConnectorError::Protocol(format!(
                    "Kafka commit_epoch token '{label}' does not match prepared epoch"
                )));
            }
        };
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional && self.produce_uncertain {
            return Err(ConnectorError::Protocol(
                "cannot commit Kafka transaction after ambiguous produce failure".into(),
            ));
        }
        if let Err(e) = self.finish_txn(true) {
            self.txn_state = TxnState::Uncertain;
            self.needs_producer_reinit = true;
            return Err(e);
        }
        self.txn_state = TxnState::Idle;
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional { self.needs_producer_reinit = false; }
        self.prepared_token = None;
        let ep = self.active_epoch.take().unwrap_or(prepared_ep);
        let rows = self.staged_rows;
        self.staged_rows = 0;
        self.last_committed = Some((label, ep));
        Ok(SinkReceipt { sink_kind: "kafka", epoch_or_version: ep, physical_rows_written: rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None;
        self.prepared_token = None;
        self.staged_rows = 0;
        if let Err(e) = self.finish_txn(false) {
            self.txn_state = TxnState::Uncertain;
            self.needs_producer_reinit = true;
            return Err(e);
        }
        self.txn_state = TxnState::Idle;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicI16, Ordering};
    use std::thread;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_buffer::{BooleanBuffer, ScalarBuffer};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{ChangelogBatch, RowKind};
    use deltaring_core::{DeltaBatch, FrameEnvelope};

    use super::*;
    use crate::formats::{ArrowIpcCodec, JsonlCodec};
    use crate::kafka::wire_proto::push_kstr;

    fn spawn_mock_broker(
        node_id: i32,
        peers: Arc<std::sync::Mutex<Vec<(i32, i32)>>>,
    ) -> (TcpListener, i32) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port() as i32;
        peers.lock().unwrap().push((node_id, port));
        (listener, port)
    }

    fn run_mock_broker(
        listener: TcpListener,
        owned_part: i32,
        peers: Arc<std::sync::Mutex<Vec<(i32, i32)>>>,
        produce_err: Arc<AtomicI16>,
        stop: Arc<AtomicBool>,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let rlen = i32::from_be_bytes(lb) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let mut body = Vec::new();
                    match api_key {
                        3 => {
                            let brokers = peers.lock().unwrap().clone();
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&(brokers.len() as i32).to_be_bytes());
                            for (nid, p) in &brokers {
                                body.extend_from_slice(&nid.to_be_bytes());
                                push_kstr(&mut body, "127.0.0.1");
                                body.extend_from_slice(&p.to_be_bytes());
                                body.extend_from_slice(&(-1i16).to_be_bytes());
                            }
                            body.extend_from_slice(&(-1i16).to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
                            body.extend_from_slice(&0i16.to_be_bytes());
                            push_kstr(&mut body, "events");
                            body.push(0);
                            body.extend_from_slice(&(brokers.len() as i32).to_be_bytes());
                            for (idx, (nid, _)) in brokers.iter().enumerate() {
                                body.extend_from_slice(&0i16.to_be_bytes());
                                body.extend_from_slice(&(idx as i32).to_be_bytes());
                                body.extend_from_slice(&nid.to_be_bytes());
                                body.extend_from_slice(&0i32.to_be_bytes());
                                body.extend_from_slice(&0i32.to_be_bytes());
                            }
                        }
                        22 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&99i64.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                        }
                        0 => {
                            let err = produce_err.load(Ordering::Relaxed);
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "events");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&owned_part.to_be_bytes());
                            body.extend_from_slice(&err.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&(-1i64).to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        _ => break,
                    }
                    let mut frame = Vec::with_capacity(8 + body.len());
                    frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
                    frame.extend_from_slice(&corr_id.to_be_bytes());
                    frame.extend_from_slice(&body);
                    if s.write_all(&frame).is_err() { break; }
                    let _ = s.flush();
                }
            }
        })
    }

    #[test]
    fn sink_reports_logical_valid_rows_for_arrow_ipc_and_advances_seq_on_partial_leader_failure() {
        let stop = Arc::new(AtomicBool::new(false));
        let peers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let err0 = Arc::new(AtomicI16::new(0));
        let err1 = Arc::new(AtomicI16::new(0));
        let (l0, p0) = spawn_mock_broker(1, Arc::clone(&peers));
        let (l1, p1) = spawn_mock_broker(2, Arc::clone(&peers));
        let h0 = run_mock_broker(l0, 0, Arc::clone(&peers), Arc::clone(&err0), Arc::clone(&stop));
        let h1 = run_mock_broker(l1, 1, Arc::clone(&peers), Arc::clone(&err1), Arc::clone(&stop));

        // 1) ArrowIpcCodec: 4 rows (1 masked by dlq_mask) -> 1 wire record, receipt == 3 logical valid rows.
        let cfg_ipc = KafkaSinkRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![format!("127.0.0.1:{p0}"), format!("127.0.0.1:{p1}")],
                client_id: "test-sink".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topic: "events".into(), compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Idempotent, transactional_id: None,
            transaction_timeout_ms: 5000, key_columns: vec![], pipeline_id: 1,
        };
        let mut sink_ipc = KafkaTransactionalSink::connect(cfg_ipc.clone(), Arc::new(ArrowIpcCodec)).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))]).unwrap();
        let dlq = BooleanBuffer::from(vec![false, true, false, false]);
        let db = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 4), rb, Some(dlq), None).unwrap();
        let cb = ChangelogBatch::from_deltaring(db)
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; 4]));
        sink_ipc.begin_epoch("tx1", 1, WriteMode::Append).unwrap();
        let written = sink_ipc.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
        assert_eq!(written, 3);
        let tok = sink_ipc.prepare_epoch("tx1", 1).unwrap();
        let receipt = sink_ipc.commit_epoch(&tok).unwrap();
        assert_eq!(receipt.physical_rows_written, 3, "ArrowIpc receipt must count logical valid rows, not wire frames");

        // 2) Partial multi-leader failure: Leader 1 (part 0) succeeds, Leader 2 (part 1) fails (code 10).
        // next_seq[0] MUST advance to 1 while next_seq[1] remains absent/0.
        assert!(matches!(
            sink_ipc.begin_epoch("ow_tbl", 9, WriteMode::OverwriteTable),
            Err(ConnectorError::PreflightRejected(_))
        ));
        assert!(matches!(
            sink_ipc.begin_epoch("ow_part", 10, WriteMode::OverwritePartition("dt=2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        err1.store(10, Ordering::Relaxed);
        let mut sink_json = KafkaTransactionalSink::connect(cfg_ipc, Arc::new(JsonlCodec)).unwrap();
        let rb2 = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20]))]).unwrap();
        sink_json.begin_epoch("tx2", 2, WriteMode::Append).unwrap();
        let err = sink_json.write_op(SinkWriteOp::Append(&rb2)).unwrap_err();
        assert!(format!("{err}").contains("error_code=10"));
        assert_eq!(sink_json.next_seq.get(&0).copied(), Some(1), "succeeded leader partition must advance next_seq");
        assert_eq!(sink_json.next_seq.get(&1).copied(), None, "failed leader partition must not advance next_seq");

        stop.store(true, Ordering::Relaxed);
        drop(sink_ipc);
        drop(sink_json);
        let _ = h0.join();
        let _ = h1.join();
    }

    #[test]
    fn single_broker_partial_produce_error_advances_sibling_partition_seq_and_evicts_dead_conn() {
        use std::sync::atomic::AtomicUsize;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port() as i32;
        let stop = Arc::new(AtomicBool::new(false));
        let drop_conns_left = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::new(AtomicUsize::new(0));
        let (stop_bg, drop_bg, acc_bg) = (Arc::clone(&stop), Arc::clone(&drop_conns_left), Arc::clone(&accepted));

        let srv = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                acc_bg.fetch_add(1, Ordering::Relaxed);
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let rlen = i32::from_be_bytes(lb) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let mut body = Vec::new();
                    match api_key {
                        3 => {
                            // 1 broker leading BOTH partition 0 and partition 1
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "127.0.0.1");
                            body.extend_from_slice(&port.to_be_bytes());
                            body.extend_from_slice(&(-1i16).to_be_bytes());
                            body.extend_from_slice(&(-1i16).to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            push_kstr(&mut body, "events");
                            body.push(0);
                            body.extend_from_slice(&2i32.to_be_bytes());
                            for pid in [0i32, 1i32] {
                                body.extend_from_slice(&0i16.to_be_bytes());
                                body.extend_from_slice(&pid.to_be_bytes());
                                body.extend_from_slice(&1i32.to_be_bytes());
                                body.extend_from_slice(&0i32.to_be_bytes());
                                body.extend_from_slice(&0i32.to_be_bytes());
                            }
                        }
                        22 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&77i64.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                        }
                        0 => {
                            if drop_bg.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)).is_ok() {
                                break; // drop TCP conn mid-produce!
                            }
                            // Return [p0: error_code=10 (MESSAGE_TOO_LARGE), p1: error_code=0 (OK)] in same response!
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "events");
                            body.extend_from_slice(&2i32.to_be_bytes());
                            for (pid, err) in [(0i32, 10i16), (1i32, 0i16)] {
                                body.extend_from_slice(&pid.to_be_bytes());
                                body.extend_from_slice(&err.to_be_bytes());
                                body.extend_from_slice(&0i64.to_be_bytes());
                                body.extend_from_slice(&(-1i64).to_be_bytes());
                                body.extend_from_slice(&0i64.to_be_bytes());
                            }
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        _ => break,
                    }
                    let mut frame = Vec::with_capacity(8 + body.len());
                    frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
                    frame.extend_from_slice(&corr_id.to_be_bytes());
                    frame.extend_from_slice(&body);
                    if s.write_all(&frame).is_err() { break; }
                    let _ = s.flush();
                }
            }
        });

        let cfg = KafkaSinkRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![format!("127.0.0.1:{port}")], client_id: "test-sib".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topic: "events".into(), compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Idempotent, transactional_id: None,
            transaction_timeout_ms: 5000, key_columns: vec![], pipeline_id: 1,
        };
        let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        let err = sink.write_op(SinkWriteOp::Append(&rb)).unwrap_err();
        assert!(format!("{err}").contains("error_code=10"));
        // Even though p0 failed BEFORE p1 in the same broker response, p1 succeeded -> next_seq[1] MUST advance!
        assert_eq!(sink.next_seq.get(&0).copied(), None);
        assert_eq!(sink.next_seq.get(&1).copied(), Some(1), "sibling succeeded partition on same broker MUST advance next_seq");

        // All 4 attempts drop TCP -> attempt==3 MUST evict broken conn so a subsequent call reconnects cleanly!
        drop_conns_left.store(4, Ordering::Release);
        let err2 = sink.write_op(SinkWriteOp::Append(&rb)).unwrap_err();
        assert!(matches!(err2, ConnectorError::Transport(_) | ConnectorError::Io(_)));
        let conns_before = accepted.load(Ordering::Relaxed);
        // Next call must open a fresh TCP connection (not reuse the evicted dead socket)
        let _ = sink.write_op(SinkWriteOp::Append(&rb));
        assert!(accepted.load(Ordering::Relaxed) > conns_before, "broken conn from attempt==3 must be evicted");

        stop.store(true, Ordering::Relaxed);
        drop(sink);
        let _ = srv.join();
    }

    #[test]
    fn transactional_sink_invalidates_coordinator_on_15_16_and_transport_drop() {
        use std::sync::atomic::AtomicI32;

        let stop = Arc::new(AtomicBool::new(false));
        let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let p1 = l1.local_addr().unwrap().port() as i32;
        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let p2 = l2.local_addr().unwrap().port() as i32;

        let active_coord_port = Arc::new(AtomicI32::new(p1));
        let init_err_b1 = Arc::new(AtomicI16::new(16)); // NOT_COORDINATOR on b1 -> forces failover to b2
        let add_err_b2 = Arc::new(AtomicI16::new(15));  // COORDINATOR_NOT_AVAILABLE on b2 -> forces failover to b1
        let drop_end_b1 = Arc::new(AtomicBool::new(true)); // TCP drop on EndTxn at b1 -> evicts dead socket!

        let spawn_coord = |listener: TcpListener, my_node: i32, my_port: i32,
                           active_port: Arc<AtomicI32>, init_err: Arc<AtomicI16>,
                           add_err: Arc<AtomicI16>, drop_end: Arc<AtomicBool>,
                           stop_f: Arc<AtomicBool>| {
            thread::spawn(move || {
                listener.set_nonblocking(true).unwrap();
                let mut workers = Vec::new();
                while !stop_f.load(Ordering::Relaxed) {
                    let Ok((mut s, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    };
                    let (ap, ie, ae, de) = (
                        Arc::clone(&active_port), Arc::clone(&init_err),
                        Arc::clone(&add_err), Arc::clone(&drop_end),
                    );
                    workers.push(thread::spawn(move || {
                        s.set_nonblocking(false).unwrap();
                        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                        loop {
                            let mut lb = [0u8; 4];
                            if s.read_exact(&mut lb).is_err() { break; }
                            let rlen = i32::from_be_bytes(lb) as usize;
                            let mut req = vec![0u8; rlen];
                            if s.read_exact(&mut req).is_err() { break; }
                            let api_key = i16::from_be_bytes([req[0], req[1]]);
                            let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                            let mut body = Vec::new();
                            match api_key {
                                3 => {
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&2i32.to_be_bytes());
                                    for (nid, pt) in [(1i32, p1), (2i32, p2)] {
                                        body.extend_from_slice(&nid.to_be_bytes());
                                        push_kstr(&mut body, "127.0.0.1");
                                        body.extend_from_slice(&pt.to_be_bytes());
                                        body.extend_from_slice(&(-1i16).to_be_bytes());
                                    }
                                    body.extend_from_slice(&(-1i16).to_be_bytes());
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&0i16.to_be_bytes());
                                    push_kstr(&mut body, "tx_events");
                                    body.push(0);
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&0i16.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                }
                                10 => {
                                    let cp = ap.load(Ordering::Acquire);
                                    let cid = if cp == p1 { 1i32 } else { 2i32 };
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&0i16.to_be_bytes());
                                    body.extend_from_slice(&(-1i16).to_be_bytes());
                                    body.extend_from_slice(&cid.to_be_bytes());
                                    push_kstr(&mut body, "127.0.0.1");
                                    body.extend_from_slice(&cp.to_be_bytes());
                                }
                                22 => {
                                    let code = ie.swap(0, Ordering::AcqRel);
                                    if code == 16 && my_node == 1 { ap.store(p2, Ordering::Release); }
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&code.to_be_bytes());
                                    body.extend_from_slice(&42i64.to_be_bytes());
                                    body.extend_from_slice(&1i16.to_be_bytes());
                                }
                                24 => {
                                    let code = ae.swap(0, Ordering::AcqRel);
                                    if code == 15 && my_node == 2 { ap.store(p1, Ordering::Release); }
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    push_kstr(&mut body, "tx_events");
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&code.to_be_bytes());
                                }
                                0 => {
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    push_kstr(&mut body, "tx_events");
                                    body.extend_from_slice(&1i32.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&0i16.to_be_bytes());
                                    body.extend_from_slice(&0i64.to_be_bytes());
                                    body.extend_from_slice(&(-1i64).to_be_bytes());
                                    body.extend_from_slice(&0i64.to_be_bytes());
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                }
                                26 => {
                                    if de.swap(false, Ordering::AcqRel) && my_port == p1 {
                                        ap.store(p2, Ordering::Release);
                                        break;
                                    }
                                    body.extend_from_slice(&0i32.to_be_bytes());
                                    body.extend_from_slice(&0i16.to_be_bytes());
                                }
                                _ => break,
                            }
                            let mut frame = Vec::with_capacity(8 + body.len());
                            frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
                            frame.extend_from_slice(&corr_id.to_be_bytes());
                            frame.extend_from_slice(&body);
                            if s.write_all(&frame).is_err() { break; }
                            let _ = s.flush();
                        }
                    }));
                }
                for w in workers { let _ = w.join(); }
            })
        };

        let h1 = spawn_coord(
            l1, 1, p1, Arc::clone(&active_coord_port), Arc::clone(&init_err_b1),
            Arc::new(AtomicI16::new(0)), Arc::clone(&drop_end_b1), Arc::clone(&stop),
        );
        let h2 = spawn_coord(
            l2, 2, p2, Arc::clone(&active_coord_port), Arc::new(AtomicI16::new(0)),
            Arc::clone(&add_err_b2), Arc::new(AtomicBool::new(false)), Arc::clone(&stop),
        );

        let cfg = KafkaSinkRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![format!("127.0.0.1:{p1}"), format!("127.0.0.1:{p2}")],
                client_id: "test-txn".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topic: "tx_events".into(), compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Transactional, transactional_id: Some("txn-failover-1".into()),
            transaction_timeout_ms: 5000, key_columns: vec![], pipeline_id: 1,
        };
        // 1) InitProducerId hits code=16 on b1 -> invalidates b1 -> discovers b2 -> succeeds!
        let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).expect("init_producer failover on code 16");
        assert_eq!(sink.producer_id(), 42);

        // 2) AddPartitionsToTxn hits code=15 on b2 -> invalidates b2 -> discovers b1 -> succeeds!
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![100]))]).unwrap();
        sink.begin_epoch("tx1", 1, WriteMode::Append).unwrap();
        assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).expect("add_partitions failover on code 15"), 1);
        let tok = sink.prepare_epoch("tx1", 1).unwrap();

        // 3) First commit_epoch hits TCP drop on b1 -> returns Err AND invalidates dead b1 socket!
        assert!(sink.commit_epoch(&tok).is_err(), "first EndTxn must fail on TCP drop");
        // Retry commit_epoch rediscovers b2 and commits cleanly!
        let rep = sink.commit_epoch(&tok).expect("retry EndTxn after coordinator invalidation must succeed");
        assert_eq!(rep.physical_rows_written, 1);

        stop.store(true, Ordering::Relaxed);
        drop(sink);
        let _ = h1.join();
        let _ = h2.join();
    }

    #[test]
    fn kip98_sequence_wraps_to_zero_without_hitting_negative_i32_min() {
        assert_eq!(advance_kafka_seq(0, 5), 5);
        assert_eq!(advance_kafka_seq(i32::MAX, 1), 0);
        assert_eq!(advance_kafka_seq(i32::MAX - 1, 5), 3);

        // End-to-end check on KafkaTransactionalSink with next_seq near i32::MAX
        let stop = Arc::new(AtomicBool::new(false));
        let peers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let err0 = Arc::new(AtomicI16::new(0));
        let (l0, p0) = spawn_mock_broker(1, Arc::clone(&peers));
        let h0 = run_mock_broker(l0, 0, Arc::clone(&peers), Arc::clone(&err0), Arc::clone(&stop));

        let cfg = KafkaSinkRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![format!("127.0.0.1:{p0}")],
                client_id: "test-seq-wrap".into(),
                sasl: None,
                connect_timeout: Duration::from_secs(2),
                io_timeout: Duration::from_secs(2),
                tls: None,
            },
            topic: "events".into(),
            compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Idempotent,
            transactional_id: None,
            transaction_timeout_ms: 5000,
            key_columns: vec![],
            pipeline_id: 1,
        };
        let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
        sink.next_seq.insert(0, i32::MAX - 1);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
        sink.begin_epoch("wrap", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
        assert_eq!(sink.next_seq.get(&0).copied(), Some(1), "KIP-98 31-bit wrap must land at 1, not negative");

        stop.store(true, Ordering::Relaxed);
        drop(sink);
        let _ = h0.join();
    }

    #[test]
    fn r7_sn_2_commit_epoch_validates_prepared_token_and_returns_committed_epoch_on_dup() {
        let stop = Arc::new(AtomicBool::new(false));
        let peers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let err0 = Arc::new(AtomicI16::new(0));
        let (l0, p0) = spawn_mock_broker(1, Arc::clone(&peers));
        let h0 = run_mock_broker(l0, 0, Arc::clone(&peers), Arc::clone(&err0), Arc::clone(&stop));

        let cfg = KafkaSinkRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![format!("127.0.0.1:{p0}")], client_id: "test-tok".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topic: "events".into(), compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Idempotent, transactional_id: None,
            transaction_timeout_ms: 5000, key_columns: vec![], pipeline_id: 1,
        };
        let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();

        // Forged token when idle fails closed.
        let forged = PreparedToken(b"forged:99".to_vec());
        assert!(matches!(sink.commit_epoch(&forged), Err(ConnectorError::Protocol(_))));

        // Commit ep1:1, then legitimate dup replay when idle returns committed epoch 1.
        sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
        let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
        let r1 = sink.commit_epoch(&tok1).unwrap();
        assert_eq!((r1.epoch_or_version, r1.skipped_duplicate), (1, false));
        let dup = sink.commit_epoch(&tok1).unwrap();
        assert_eq!((dup.epoch_or_version, dup.physical_rows_written, dup.skipped_duplicate), (1, 0, true));

        // Open + prepare ep2:2; replaying ep1:1 or forged token fails closed without touching ep2.
        sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
        let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
        assert!(matches!(sink.commit_epoch(&tok1), Err(ConnectorError::Protocol(_))));
        assert!(matches!(sink.commit_epoch(&forged), Err(ConnectorError::Protocol(_))));
        let r2 = sink.commit_epoch(&tok2).unwrap();
        assert_eq!((r2.epoch_or_version, r2.physical_rows_written, r2.skipped_duplicate), (2, 1, false));

        stop.store(true, Ordering::Relaxed);
        drop(sink);
        let _ = h0.join();
    }
}
