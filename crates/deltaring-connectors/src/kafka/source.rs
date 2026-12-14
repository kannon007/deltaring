//! Production Pure Safe-Rust Kafka Batch Source & Multiplexed CDC Stream (`kafka::source`).
//!
//! Implements `SourceMetadata + SplitEnumerator + SplitReader` (`KafkaBatchSource`) and
//! `MultiplexedCdcStream` (`KafkaMultiplexedCdcStream`) with:
//! - Multi-broker leader routing + dynamic partition expansion (new partitions start at offset `0`)
//! - Strict 1-batch-at-a-time `emitted_cursor` advancement (SIGKILL-safe, zero offset lookahead)
//! - `READ_COMMITTED` aborted-txn filtering & pluggable `StreamFormatCodec` decoding.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, KafkaStartOffset, MultiplexedCdcStream,
    OpaqueCursor, TableId, TableSpec,
};

use crate::formats::StreamFormatCodec;

pub use super::batch_source::KafkaBatchSource;
use super::cluster::{KafkaClusterClient, KafkaClusterConfig};
use super::ingestor::KafkaPartitionCursor;

#[derive(Clone, Debug)]
pub struct KafkaSourceRuntimeConfig {
    pub cluster: KafkaClusterConfig,
    pub topics: Vec<String>,
    pub start_offset: KafkaStartOffset,
    pub read_committed: bool,
    pub pk_columns: Vec<String>,
    pub fetch_max_bytes: u32,
    pub fetch_max_wait_ms: u32,
    pub metadata_refresh_interval: Duration,
    pub pipeline_id: u32,
}

struct PendingKafkaBatch {
    table: TableId,
    topic: String,
    partition: i32,
    max_offset: i64,
    max_ts_ms: i64,
    batch: ChangelogBatch,
}

/// Pure Safe-Rust Kafka live streaming source (`MultiplexedCdcStream`) with dynamic partition
/// expansion detection and strict 1-batch-at-a-time SIGKILL-safe cursor advancement.
pub struct KafkaMultiplexedCdcStream {
    cfg: KafkaSourceRuntimeConfig,
    cluster: KafkaClusterClient,
    codec: Arc<dyn StreamFormatCodec>,
    schema: SchemaRef,
    table_schemas: BTreeMap<TableId, SchemaRef>,
    known_partitions: BTreeMap<String, BTreeSet<i32>>,
    next_fetch_offsets: BTreeMap<(String, i32), i64>,
    emitted_cursor: KafkaPartitionCursor,
    pending_batches: VecDeque<PendingKafkaBatch>,
    pending_events: VecDeque<CdcEvent>,
    rr_cursor: usize,
    last_meta_refresh: Instant,
    next_xid: u64,
    next_epoch: u64,
}

impl KafkaMultiplexedCdcStream {
    pub fn connect(
        cfg: KafkaSourceRuntimeConfig,
        codec: Arc<dyn StreamFormatCodec>,
        schema: SchemaRef,
        resume_cursor: Option<&OpaqueCursor>,
    ) -> Result<Self, ConnectorError> {
        let mut cluster = KafkaClusterClient::new(cfg.cluster.clone());
        let _ = cluster.refresh_metadata(Some(&cfg.topics))?;
        let is_resuming = resume_cursor.is_some_and(|c| !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty());
        let emitted_cursor = match resume_cursor {
            Some(c) => KafkaPartitionCursor::from_opaque(c)?,
            None => KafkaPartitionCursor::default(),
        };

        let mut known_partitions: BTreeMap<String, BTreeSet<i32>> = BTreeMap::new();
        let mut next_fetch_offsets: BTreeMap<(String, i32), i64> = BTreeMap::new();
        for topic in &cfg.topics {
            let parts = cluster.topic_partitions(topic);
            let mut set = BTreeSet::new();
            let mut need_list = Vec::new();
            for p in parts {
                set.insert(p);
                if let Some(conf) = emitted_cursor.confirmed_offset(topic, p) {
                    next_fetch_offsets.insert((topic.clone(), p), conf + 1);
                } else {
                    need_list.push(p);
                }
            }
            if !need_list.is_empty() {
                // Resumed job seeing a newly expanded partition MUST start at Earliest (0).
                let ts = if is_resuming || cfg.start_offset == KafkaStartOffset::Earliest { -2 } else { -1 };
                let offs = cluster.list_offsets_all(topic, &need_list, ts, cfg.read_committed)?;
                for (p, off) in offs {
                    next_fetch_offsets.insert((topic.clone(), p), off);
                }
            }
            known_partitions.insert(topic.clone(), set);
        }

        Ok(Self {
            cfg,
            cluster,
            codec,
            schema,
            table_schemas: BTreeMap::new(),
            known_partitions,
            next_fetch_offsets,
            emitted_cursor,
            pending_batches: VecDeque::new(),
            pending_events: VecDeque::new(),
            rr_cursor: 0,
            last_meta_refresh: Instant::now(),
            next_xid: 1,
            next_epoch: 1,
        })
    }

    pub fn emitted_cursor(&self) -> &KafkaPartitionCursor {
        &self.emitted_cursor
    }

    /// Forces a metadata refresh and registers newly expanded partitions at offset `0` (Earliest),
    /// omitting them from `emitted_cursor` until their first emitted batch.
    pub fn refresh_partitions(&mut self) -> Result<usize, ConnectorError> {
        let _ = self.cluster.refresh_metadata(Some(&self.cfg.topics))?;
        self.last_meta_refresh = Instant::now();
        let mut added = 0usize;
        for topic in &self.cfg.topics {
            let live_parts = self.cluster.topic_partitions(topic);
            let known = self.known_partitions.entry(topic.clone()).or_default();
            let mut new_parts = Vec::new();
            for p in live_parts {
                if known.insert(p) {
                    new_parts.push(p);
                }
            }
            if !new_parts.is_empty() {
                let offs = self.cluster.list_offsets_all(topic, &new_parts, -2, self.cfg.read_committed)?;
                for p in new_parts {
                    let start = offs.get(&p).copied().unwrap_or(0);
                    self.next_fetch_offsets.insert((topic.clone(), p), start);
                    added += 1;
                }
            }
        }
        Ok(added)
    }

    fn fetch_round(&mut self) -> Result<(), ConnectorError> {
        let targets: Vec<(String, i32)> = self.next_fetch_offsets.keys().cloned().collect();
        if targets.is_empty() {
            return Ok(());
        }
        let per_part_wait = if targets.len() > 1 {
            self.cfg.fetch_max_wait_ms.min(40) as i32
        } else {
            self.cfg.fetch_max_wait_ms as i32
        };
        let n = targets.len();
        for step in 0..n {
            let idx = (self.rr_cursor + step) % n;
            let (topic, partition) = &targets[idx];
            let fetch_off = self.next_fetch_offsets.get(&(topic.clone(), *partition)).copied().unwrap_or(0);
            let (_resp, dec) = self.cluster.fetch_partition_decoded(
                topic,
                *partition,
                fetch_off,
                self.cfg.fetch_max_bytes as i32,
                per_part_wait,
                self.cfg.read_committed,
            )?;
            if let Some(adv) = dec.next_fetch_offset {
                if adv > fetch_off {
                    self.next_fetch_offsets.insert((topic.clone(), *partition), adv);
                }
            }
            if dec.records.is_empty() {
                continue;
            }
            let max_offset = dec.records.iter().map(|r| r.offset).max().unwrap_or(fetch_off);
            let max_ts_ms = dec.records.iter().map(|r| r.timestamp_ms).max().unwrap_or(0);
            let slices: Vec<(&[u8], i64)> = dec
                .records
                .iter()
                .filter_map(|r| r.value.as_deref().map(|v| (v, r.timestamp_ms)))
                .collect();
            if slices.is_empty() {
                continue;
            }
            let table = TableId::new("kafka", topic.clone());
            let target_schema = self
                .table_schemas
                .get(&table)
                .cloned()
                .unwrap_or_else(|| Arc::clone(&self.schema));
            let ep = self.next_epoch;
            self.next_epoch = self.next_epoch.saturating_add(1);
            let batch = self.codec.decode_batch(&slices, &target_schema, self.cfg.pipeline_id, 1, ep)?;
            self.pending_batches.push_back(PendingKafkaBatch {
                table,
                topic: topic.clone(),
                partition: *partition,
                max_offset,
                max_ts_ms,
                batch,
            });
        }
        self.rr_cursor = (self.rr_cursor + 1) % n;
        Ok(())
    }
}

impl MultiplexedCdcStream for KafkaMultiplexedCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: self.emitted_cursor.to_opaque()? })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Ok(Some(ev));
        }
        if self.last_meta_refresh.elapsed() >= self.cfg.metadata_refresh_interval {
            let _ = self.refresh_partitions();
        }
        if self.pending_batches.is_empty() {
            self.fetch_round()?;
        }
        // Strictly materialize ONE batch at a time into `emitted_cursor` for SIGKILL safety.
        let Some(pb) = self.pending_batches.pop_front() else {
            return Ok(None);
        };
        let xid = self.next_xid;
        self.next_xid = self.next_xid.saturating_add(1);
        self.emitted_cursor
            .confirmed_offsets
            .entry((pb.topic, pb.partition))
            .and_modify(|cur| *cur = (*cur).max(pb.max_offset))
            .or_insert(pb.max_offset);
        let cursor = self.emitted_cursor.to_opaque()?;
        self.pending_events.push_back(CdcEvent::Data {
            xid: Some(xid),
            table: pb.table,
            cursor: cursor.clone(),
            batch: pb.batch,
        });
        self.pending_events.push_back(CdcEvent::Commit {
            xid,
            cursor: cursor.clone(),
            commit_ts_ms: pb.max_ts_ms,
        });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: pb.max_ts_ms }))
    }

    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = KafkaPartitionCursor::from_opaque(cursor)?;
        for (k, v) in parsed.confirmed_offsets {
            self.emitted_cursor
                .confirmed_offsets
                .entry(k)
                .and_modify(|cur| *cur = (*cur).max(v))
                .or_insert(v);
        }
        Ok(())
    }

    fn register_table_schema(&mut self, table: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(table.id.clone(), Arc::clone(&table.schema));
        Ok(())
    }
}
