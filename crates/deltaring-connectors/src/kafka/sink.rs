//! Production Pure Safe-Rust Kafka Idempotent & Transactional Sink (`kafka::sink`).
//!
//! Implements `SinkSchemaAdmin + TransactionalTableSink` (`ManagedTableSink` via blanket impl):
//! - Idempotent producer (`InitProducerId(None)` + monotonic per-partition sequence numbers)
//! - Transactional producer (`FindCoordinator(1)` + `InitProducerId(Some(txn_id))` +
//!   `AddPartitionsToTxn` + `Produce v3` + `EndTxn(commit/abort)`)
//! - Kafka Murmur2 key partitioning + `None/Snappy/LZ4/Zstd` compression + pluggable codecs.

use std::collections::{BTreeMap, BTreeSet, HashMap};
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
use super::sink_codec::sink_op_to_changelog;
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

    fn produce_encoded(&mut self, encoded: Vec<EncodedMessage>) -> Result<u64, ConnectorError> {
        if encoded.is_empty() {
            return Ok(0);
        }
        let mut by_part: BTreeMap<i32, Vec<EncodedMessage>> = BTreeMap::new();
        for msg in encoded {
            let p = self.choose_partition(msg.key.as_deref());
            by_part.entry(p).or_default().push(msg);
        }
        if self.cfg.commit_mode == KafkaSinkCommitMode::Transactional {
            let new_parts: Vec<i32> = by_part
                .keys()
                .copied()
                .filter(|p| !self.txn_partitions.contains(p))
                .collect();
            self.add_partitions_to_txn(&new_parts)?;
        }
        let mut wire_batches: Vec<(i32, Vec<u8>)> = Vec::with_capacity(by_part.len());
        let mut rows = 0u64;
        for (p, msgs) in &by_part {
            let base_seq = self.next_seq.get(p).copied().unwrap_or(0);
            let base_ts = msgs.first().and_then(|m| m.timestamp_ms).unwrap_or(0);
            let items: Vec<ProduceItem<'_>> = msgs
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
            rows += msgs.len() as u64;
            wire_batches.push((*p, raw));
        }
        let txn_ref = (self.cfg.commit_mode == KafkaSinkCommitMode::Transactional)
            .then_some(self.cfg.transactional_id.as_deref())
            .flatten();
        let _ = self.cluster.produce_to_leaders(txn_ref, &self.cfg.topic, &wire_batches)?;
        for (p, msgs) in &by_part {
            let entry = self.next_seq.entry(*p).or_insert(0);
            *entry = entry.wrapping_add(msgs.len() as i32);
        }
        self.staged_rows += rows;
        Ok(rows)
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
        let encoded = self.codec.encode_batch(&cb, &self.cfg.key_columns)?;
        self.produce_encoded(encoded)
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
