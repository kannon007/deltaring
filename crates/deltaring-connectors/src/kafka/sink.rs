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
use super::sink_codec::{chunk_partition_messages, sink_op_to_changelog};
use super::wire_txn::is_retriable_kafka_error;

#[derive(Clone, Debug)]
pub struct KafkaSinkRuntimeConfig {
    pub cluster: KafkaClusterConfig,
    pub topic: String,
    pub compression: KafkaCompression,
    pub commit_mode: KafkaSinkCommitMode,
    pub transactional_id: Option<String>,
    pub transaction_timeout_ms: u32,
    pub key_columns: Vec<String>,
    pub pipeline_id: u32,
}

pub struct KafkaTransactionalSink {
    cfg: KafkaSinkRuntimeConfig,
    table_id: TableId,
    cluster: KafkaClusterClient,
    codec: Arc<dyn StreamFormatCodec>,
    schema: Option<TableSpec>,
    partitions: Vec<i32>,
    producer_id: i64,
    producer_epoch: i16,
    next_seq: HashMap<i32, i32>,
    rr_part: usize,
    active_epoch: Option<u64>,
    staged_rows: u64,
    txn_partitions: BTreeSet<i32>,
    last_committed_label: Option<String>,
}

impl KafkaTransactionalSink {
    pub fn connect(
        cfg: KafkaSinkRuntimeConfig,
        codec: Arc<dyn StreamFormatCodec>,
    ) -> Result<Self, ConnectorError> {
        let mut cluster = KafkaClusterClient::new(cfg.cluster.clone());
        let ts = [cfg.topic.clone()];
        let _ = cluster.refresh_metadata(Some(&ts))?;
        let partitions = cluster.topic_partitions(&cfg.topic);
        if partitions.is_empty() {
            return Err(ConnectorError::PreflightRejected(format!(
                "Kafka sink topic '{}' has 0 partitions or does not exist",
                cfg.topic
            )));
        }
        let (producer_id, producer_epoch) = init_producer(&mut cluster, &cfg)?;
        let table_id = TableId::new("kafka", cfg.topic.clone());
        Ok(Self {
            cfg,
            table_id,
            cluster,
            codec,
            schema: None,
            partitions,
            producer_id,
            producer_epoch,
            next_seq: HashMap::new(),
            rr_part: 0,
            active_epoch: None,
            staged_rows: 0,
            txn_partitions: BTreeSet::new(),
            last_committed_label: None,
        })
    }

    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    pub fn producer_epoch(&self) -> i16 {
        self.producer_epoch
    }

    fn sink_caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: true,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: true,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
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
        if new_parts.is_empty() {
            return Ok(());
        }
        let Some(ref txn_id) = self.cfg.transactional_id else {
            return Ok(());
        };
        for attempt in 0..6 {
            let res = self
                .cluster
                .txn_coordinator_conn(txn_id)?
                .add_partitions_to_txn_v0(
                    txn_id,
                    self.producer_id,
                    self.producer_epoch,
                    &self.cfg.topic,
                    new_parts,
                )?;
            let mut retriable = false;
            for (p, err) in res {
                if err == 0 {
                    self.txn_partitions.insert(p);
                } else if is_retriable_kafka_error(err) && attempt < 5 {
                    retriable = true;
                } else {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka AddPartitionsToTxn {}[{p}] error_code={err}",
                        self.cfg.topic
                    )));
                }
            }
            if !retriable {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(150));
        }
        Err(ConnectorError::Transport("Kafka AddPartitionsToTxn retries exhausted".into()))
    }

    fn finish_txn(&mut self, commit: bool) -> Result<(), ConnectorError> {
        if self.cfg.commit_mode != KafkaSinkCommitMode::Transactional || self.txn_partitions.is_empty() {
            self.txn_partitions.clear();
            return Ok(());
        }
        let Some(txn_id) = self.cfg.transactional_id.clone() else {
            return Ok(());
        };
        for attempt in 0..8 {
            let err = self
                .cluster
                .txn_coordinator_conn(&txn_id)?
                .end_txn_v0(&txn_id, self.producer_id, self.producer_epoch, commit)?;
            if err == 0 {
                self.txn_partitions.clear();
                return Ok(());
            }
            if is_retriable_kafka_error(err) && attempt < 7 {
                thread::sleep(Duration::from_millis(150));
                continue;
            }
            self.cluster.invalidate_txn_coordinator(&txn_id);
            return Err(ConnectorError::Protocol(format!(
                "Kafka EndTxn(commit={commit}) failed error_code={err}"
            )));
        }
        Err(ConnectorError::Transport("Kafka EndTxn retries exhausted".into()))
    }

    fn produce_encoded(&mut self, encoded: Vec<EncodedMessage>, logical_rows: u64) -> Result<u64, ConnectorError> {
        if encoded.is_empty() {
            return Ok(0);
        }
        let mut by_part: BTreeMap<i32, Vec<EncodedMessage>> = BTreeMap::new();
        for msg in encoded {
            let p = self.choose_partition(msg.key.as_deref());
            by_part.entry(p).or_default().push(msg);
        }
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional {
            let new_parts: Vec<i32> = by_part.keys().copied().filter(|p| !self.txn_partitions.contains(p)).collect();
            self.add_partitions_to_txn(&new_parts)?;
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
                if queues.get(&p).is_some_and(VecDeque::is_empty) {
                    queues.remove(&p);
                }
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
            let (succeeded, res) = self.cluster.produce_to_leaders_partial(txn_ref, &self.cfg.topic, &wire_batches);
            for r in &succeeded {
                if let Some(&cnt) = chunk_counts.get(&r.partition) {
                    let entry = self.next_seq.entry(r.partition).or_insert(0);
                    *entry = entry.wrapping_add(cnt);
                }
            }
            res?;
        }
        self.staged_rows = self.staged_rows.saturating_add(logical_rows);
        Ok(logical_rows)
    }
}

fn init_producer(
    cluster: &mut KafkaClusterClient,
    cfg: &KafkaSinkRuntimeConfig,
) -> Result<(i64, i16), ConnectorError> {
    match cfg.commit_mode {
        KafkaSinkCommitMode::Idempotent => cluster.init_idempotent_producer(),
        KafkaSinkCommitMode::Transactional => {
            let txn_id = cfg.transactional_id.as_deref().ok_or_else(|| {
                ConnectorError::InvalidInput("transactional Kafka sink requires transactional_id".into())
            })?;
            for attempt in 0..10 {
                let (err, pid, epoch) = cluster
                    .txn_coordinator_conn(txn_id)?
                    .init_producer_id_v0(Some(txn_id), cfg.transaction_timeout_ms as i32)?;
                if err == 0 {
                    return Ok((pid, epoch));
                }
                if is_retriable_kafka_error(err) && attempt < 9 {
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
                return Err(ConnectorError::Protocol(format!(
                    "Kafka InitProducerId('{txn_id}') error_code={err}"
                )));
            }
            Err(ConnectorError::Transport("Kafka transactional InitProducerId retries exhausted".into()))
        }
    }
}

impl SinkSchemaAdmin for KafkaTransactionalSink {
    fn capabilities(&self) -> SinkCapabilities {
        self.sink_caps()
    }

    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.schema.clone())
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.schema = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let existing = self.schema.as_ref().map(|s| s.schema.as_ref());
                let evolved = apply_evolutions_to_schema(existing, actions);
                let pks = self
                    .schema
                    .as_ref()
                    .map(|s| s.pk_columns.clone())
                    .unwrap_or_else(|| self.cfg.key_columns.clone());
                self.schema = Some(TableSpec::new(table.clone(), evolved, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for KafkaTransactionalSink {
    fn table_id(&self) -> &TableId {
        &self.table_id
    }

    fn capabilities(&self) -> SinkCapabilities {
        self.sink_caps()
    }

    fn begin_epoch(
        &mut self,
        _txn_label: &str,
        epoch_id: u64,
        _mode: WriteMode,
    ) -> Result<(), ConnectorError> {
        self.active_epoch = Some(epoch_id);
        self.staged_rows = 0;
        self.txn_partitions.clear();
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let ep = self.active_epoch.unwrap_or(1);
        let cb = sink_op_to_changelog(op, self.cfg.pipeline_id, ep)?;
        let valid_rows = cb.batch.num_rows().saturating_sub(cb.batch.dlq_count()) as u64;
        let encoded = self.codec.encode_batch(&cb, &self.cfg.key_columns)?;
        self.produce_encoded(encoded, valid_rows)
    }

    fn prepare_epoch(
        &mut self,
        txn_label: &str,
        epoch_id: u64,
    ) -> Result<PreparedToken, ConnectorError> {
        let tok = format!("{txn_label}:{epoch_id}");
        Ok(PreparedToken(tok.into_bytes()))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let label = String::from_utf8_lossy(&token.0).into_owned();
        if self.last_committed_label.as_deref() == Some(label.as_str()) {
            return Ok(SinkReceipt {
                sink_kind: "kafka",
                epoch_or_version: self.active_epoch.unwrap_or(0),
                physical_rows_written: 0,
                skipped_duplicate: true,
            });
        }
        self.finish_txn(true)?;
        let ep = self.active_epoch.take().unwrap_or(0);
        let rows = self.staged_rows;
        self.staged_rows = 0;
        self.last_committed_label = Some(label);
        Ok(SinkReceipt {
            sink_kind: "kafka",
            epoch_or_version: ep,
            physical_rows_written: rows,
            skipped_duplicate: false,
        })
    }

    fn abort_by_label(
        &mut self,
        _txn_label: &str,
        _token: Option<&PreparedToken>,
    ) -> Result<(), ConnectorError> {
        self.finish_txn(false)?;
        self.active_epoch = None;
        self.staged_rows = 0;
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
}
