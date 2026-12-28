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
use super::fetch_multi::decode_tombstone_run;
use super::ingestor::{KafkaPartitionCursor, KafkaRecord};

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
        let _ = i32::try_from(cfg.fetch_max_bytes)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_bytes exceeds i32::MAX".into()))?;
        let _ = i32::try_from(cfg.fetch_max_wait_ms)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_wait_ms exceeds i32::MAX".into()))?;
        let mut cluster = KafkaClusterClient::new(cfg.cluster.clone());
        let _ = cluster.refresh_metadata(Some(&cfg.topics))?;
        let is_resuming = resume_cursor.is_some_and(|c| !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty());
        let mut emitted_cursor = match resume_cursor {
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
                    next_fetch_offsets.insert((topic.clone(), p), conf.saturating_add(1).max(0));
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
                    if !is_resuming && cfg.start_offset == KafkaStartOffset::Latest {
                        emitted_cursor
                            .confirmed_offsets
                            .insert((topic.clone(), p), off.saturating_sub(1).max(-1));
                    }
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
        let keys: Vec<(String, i32)> = self.next_fetch_offsets.keys().cloned().collect();
        let n = keys.len();
        if n == 0 {
            return Ok(());
        }
        let mut rotated = Vec::with_capacity(n);
        for step in 0..n {
            let (topic, partition) = &keys[(self.rr_cursor + step) % n];
            let fetch_off = self
                .next_fetch_offsets
                .get(&(topic.clone(), *partition))
                .copied()
                .unwrap_or(0);
            rotated.push((topic.clone(), *partition, fetch_off));
        }
        let fetch_max_bytes = i32::try_from(self.cfg.fetch_max_bytes)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_bytes exceeds i32::MAX".into()))?;
        let fetch_max_wait_ms = i32::try_from(self.cfg.fetch_max_wait_ms)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_wait_ms exceeds i32::MAX".into()))?;
        let fetched = self.cluster.fetch_partitions_decoded(
            &rotated,
            fetch_max_bytes,
            fetch_max_wait_ms,
            self.cfg.read_committed,
        )?;
        for (topic, partition, _resp, dec) in fetched {
            let fetch_off = self
                .next_fetch_offsets
                .get(&(topic.clone(), partition))
                .copied()
                .unwrap_or(0);
            let adv_off = dec.next_fetch_offset.filter(|&adv| adv > fetch_off);
            let fresh: Vec<&KafkaRecord> =
                dec.records.iter().filter(|r| r.offset >= fetch_off).collect();
            if fresh.is_empty() {
                if let Some(adv) = adv_off {
                    self.next_fetch_offsets.insert((topic, partition), adv);
                }
                continue;
            }
            let table = TableId::new("kafka", topic.clone());
            let target_schema = self
                .table_schemas
                .get(&table)
                .cloned()
                .unwrap_or_else(|| Arc::clone(&self.schema));
            let mut part_batches = Vec::new();
            let mut ep = self.next_epoch;
            let mut i = 0usize;
            while i < fresh.len() {
                let is_tombstone = fresh[i].value.is_none();
                let start = i;
                while i < fresh.len() && fresh[i].value.is_none() == is_tombstone {
                    i += 1;
                }
                let run = &fresh[start..i];
                let max_offset = run.iter().map(|r| r.offset).max().unwrap_or(fetch_off);
                let max_ts_ms = run.iter().map(|r| r.timestamp_ms).max().unwrap_or(0);
                let batch = if is_tombstone {
                    decode_tombstone_run(run, &target_schema, &self.cfg.pk_columns, self.cfg.pipeline_id, 1, ep)?
                } else {
                    let slices: Vec<(&[u8], i64)> = run
                        .iter()
                        .filter_map(|r| r.value.as_deref().map(|v| (v, r.timestamp_ms)))
                        .collect();
                    self.codec.decode_batch(&slices, &target_schema, self.cfg.pipeline_id, 1, ep)?
                };
                ep = ep.saturating_add(1);
                part_batches.push(PendingKafkaBatch {
                    table: table.clone(),
                    topic: topic.clone(),
                    partition,
                    max_offset,
                    max_ts_ms,
                    batch,
                });
            }
            self.next_epoch = ep;
            if let Some(adv) = adv_off {
                self.next_fetch_offsets.insert((topic, partition), adv);
            }
            self.pending_batches.extend(part_batches);
        }
        self.rr_cursor = (self.rr_cursor + 1) % n;
        Ok(())
    }
}

impl MultiplexedCdcStream for KafkaMultiplexedCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let mut fence = self.emitted_cursor.clone();
        for topic in &self.cfg.topics {
            let parts: Vec<i32> = self
                .known_partitions
                .get(topic)
                .map(|s| s.iter().copied().collect())
                .filter(|v: &Vec<i32>| !v.is_empty())
                .unwrap_or_else(|| self.cluster.topic_partitions(topic));
            if parts.is_empty() {
                continue;
            }
            let end_offs = self
                .cluster
                .list_offsets_all(topic, &parts, -1, self.cfg.read_committed)?;
            for (p, end_off) in end_offs {
                let hwm_confirmed = end_off.saturating_sub(1).max(-1);
                fence
                    .confirmed_offsets
                    .entry((topic.clone(), p))
                    .and_modify(|cur| *cur = (*cur).max(hwm_confirmed))
                    .or_insert(hwm_confirmed);
            }
        }
        Ok(CursorFence::DrainedWatermark { cursor: fence.to_opaque()? })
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

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::formats::JsonlCodec;
    use crate::kafka::record_batch::{encode_record_batch_v2, KafkaCompression, RecordBatchEncodeMeta};
    use crate::kafka::wire_proto::{push_kbytes, push_kstr};

    fn write_kafka_resp(stream: &mut std::net::TcpStream, corr_id: i32, body: &[u8]) {
        let mut frame = Vec::with_capacity(8 + body.len());
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&corr_id.to_be_bytes());
        frame.extend_from_slice(body);
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
    }

    #[test]
    fn cdc_fetch_round_filters_mid_batch_offsets_below_fetch_off() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port() as i32;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        // Build a 5-record RecordBatch v2 spanning offsets 10..=14.
        let payloads: Vec<Vec<u8>> = (10i64..=14).map(|id| format!("{{\"id\":{id}}}").into_bytes()).collect();
        let items: Vec<_> =
            payloads.iter().enumerate().map(|(i, p)| (None, Some(p.as_slice()), 1000 + i as i64)).collect();
        let mut raw_batch = encode_record_batch_v2(
            1000,
            &items,
            &RecordBatchEncodeMeta {
                producer_id: -1, producer_epoch: -1, base_sequence: -1,
                is_transactional: false, compression: KafkaCompression::None,
            },
        ).unwrap();
        raw_batch[0..8].copy_from_slice(&10i64.to_be_bytes());

        let srv = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                let mut sent_batch = false;
                loop {
                    let mut len_buf = [0u8; 4];
                    if s.read_exact(&mut len_buf).is_err() { break; }
                    let rlen = i32::from_be_bytes(len_buf) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let mut body = Vec::new();
                    match api_key {
                        3 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes()); // 1 broker
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "127.0.0.1");
                            body.extend_from_slice(&port.to_be_bytes());
                            body.extend_from_slice(&(-1i16).to_be_bytes()); // rack
                            body.extend_from_slice(&(-1i16).to_be_bytes()); // cluster_id
                            body.extend_from_slice(&1i32.to_be_bytes()); // controller_id
                            body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
                            body.extend_from_slice(&0i16.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.push(0); // is_internal
                            body.extend_from_slice(&1i32.to_be_bytes()); // 1 partition
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes()); // pid=0
                            body.extend_from_slice(&1i32.to_be_bytes()); // leader=1
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        1 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&15i64.to_be_bytes()); // hwm
                            body.extend_from_slice(&15i64.to_be_bytes()); // lso
                            body.extend_from_slice(&0i64.to_be_bytes()); // log_start
                            body.extend_from_slice(&0i32.to_be_bytes()); // aborted
                            if !sent_batch {
                                sent_batch = true;
                                push_kbytes(&mut body, &raw_batch);
                            } else {
                                push_kbytes(&mut body, &[]);
                            }
                        }
                        _ => break,
                    }
                    write_kafka_resp(&mut s, corr_id, &body);
                }
            }
        });

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut resume = KafkaPartitionCursor::default();
        resume.confirmed_offsets.insert(("orders".into(), 0), 11); // fetch_off = 12
        let resume_opaque = resume.to_opaque().unwrap();
        let cfg = KafkaSourceRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![addr.to_string()], client_id: "test-cdc".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topics: vec!["orders".into()], start_offset: KafkaStartOffset::Earliest,
            read_committed: false, pk_columns: vec!["id".into()], fetch_max_bytes: 1_048_576,
            fetch_max_wait_ms: 20, metadata_refresh_interval: Duration::from_secs(60), pipeline_id: 1,
        };
        let mut cdc = KafkaMultiplexedCdcStream::connect(
            cfg, Arc::new(JsonlCodec), schema, Some(&resume_opaque),
        ).unwrap();
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch, .. }) = cdc.next_event().unwrap() else {
            panic!("expected CdcEvent::Data");
        };
        let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let got: Vec<i64> = (0..ids.len()).map(|i| ids.value(i)).collect();
        assert_eq!(got, vec![12, 13, 14], "records with offset < fetch_off (10, 11) must be filtered out");
        assert_eq!(cdc.emitted_cursor().confirmed_offset("orders", 0), Some(14));
        stop.store(true, Ordering::Relaxed);
        drop(cdc);
        let _ = srv.join();
    }

    struct FailOnceKafkaCodec {
        failed_once: AtomicBool,
        inner: JsonlCodec,
    }

    impl StreamFormatCodec for FailOnceKafkaCodec {
        fn name(&self) -> &'static str { "fail_once_kafka" }
        fn decode_batch(
            &self, records: &[(&[u8], i64)], target_schema: &SchemaRef, pid: u32, tid: u32, eid: u64,
        ) -> Result<ChangelogBatch, ConnectorError> {
            if !self.failed_once.swap(true, Ordering::AcqRel) {
                return Err(ConnectorError::Transport("transient SR 503".into()));
            }
            self.inner.decode_batch(records, target_schema, pid, tid, eid)
        }
        fn encode_batch(&self, batch: &ChangelogBatch, pks: &[String]) -> Result<Vec<crate::formats::EncodedMessage>, ConnectorError> {
            self.inner.encode_batch(batch, pks)
        }
    }

    #[test]
    fn cdc_fetch_round_does_not_advance_next_fetch_offsets_on_decode_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port() as i32;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        let payloads: Vec<Vec<u8>> = (0i64..=2).map(|id| format!("{{\"id\":{id}}}").into_bytes()).collect();
        let items: Vec<_> =
            payloads.iter().enumerate().map(|(i, p)| (None, Some(p.as_slice()), 1000 + i as i64)).collect();
        let raw_batch = encode_record_batch_v2(
            1000,
            &items,
            &RecordBatchEncodeMeta {
                producer_id: -1, producer_epoch: -1, base_sequence: -1,
                is_transactional: false, compression: KafkaCompression::None,
            },
        ).unwrap();

        let srv = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut len_buf = [0u8; 4];
                    if s.read_exact(&mut len_buf).is_err() { break; }
                    let rlen = i32::from_be_bytes(len_buf) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let mut body = Vec::new();
                    match api_key {
                        3 => {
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
                            push_kstr(&mut body, "orders");
                            body.push(0);
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        2 => {
                            // ListOffsets v2 -> earliest = 0
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&(-1i64).to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                        }
                        1 => {
                            // Parse fetch_offset from Fetch v10 request to serve batch only when fetch_off == 0
                            let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                            let mut off = 10 + cid_len + 29; // replica_id(4)+max_wait(4)+min_bytes(4)+max_bytes(4)+iso(1)+sess_id(4)+sess_ep(4)+tcnt(4)
                            let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                            off += 2 + tlen + 4 + 4 + 4; // pcnt(4) + pid(4) + current_leader_epoch(4)
                            let req_fetch_off = i64::from_be_bytes(req[off..off + 8].try_into().unwrap());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&3i64.to_be_bytes());
                            body.extend_from_slice(&3i64.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            if req_fetch_off == 0 {
                                push_kbytes(&mut body, &raw_batch);
                            } else {
                                push_kbytes(&mut body, &[]);
                            }
                        }
                        _ => break,
                    }
                    write_kafka_resp(&mut s, corr_id, &body);
                }
            }
        });

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let cfg = KafkaSourceRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![addr.to_string()], client_id: "test-retry".into(), sasl: None,
                connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
            },
            topics: vec!["orders".into()], start_offset: KafkaStartOffset::Earliest,
            read_committed: false, pk_columns: vec!["id".into()], fetch_max_bytes: 1_048_576,
            fetch_max_wait_ms: 20, metadata_refresh_interval: Duration::from_secs(60), pipeline_id: 1,
        };
        let codec = Arc::new(FailOnceKafkaCodec { failed_once: AtomicBool::new(false), inner: JsonlCodec });
        let mut cdc = KafkaMultiplexedCdcStream::connect(cfg, codec, schema, None).unwrap();

        // First call fails in decode_batch -> next_fetch_offsets MUST remain at 0!
        assert!(matches!(cdc.next_event(), Err(ConnectorError::Transport(_))));
        assert_eq!(cdc.next_fetch_offsets.get(&("orders".into(), 0)).copied(), Some(0));

        // Second call re-fetches from 0 and emits all 3 records (0, 1, 2) without skipping!
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch, .. }) = cdc.next_event().unwrap() else {
            panic!("expected CdcEvent::Data on retry");
        };
        let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let got: Vec<i64> = (0..ids.len()).map(|i| ids.value(i)).collect();
        assert_eq!(got, vec![0, 1, 2]);
        assert_eq!(cdc.next_fetch_offsets.get(&("orders".into(), 0)).copied(), Some(3));

        stop.store(true, Ordering::Relaxed);
        drop(cdc);
        let _ = srv.join();
    }

    #[test]
    fn cdc_connect_rejects_u32_fetch_param_overflow() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let cfg = KafkaSourceRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec!["127.0.0.1:1".into()], client_id: "t".into(), sasl: None,
                connect_timeout: Duration::from_millis(50), io_timeout: Duration::from_millis(50), tls: None,
            },
            topics: vec!["orders".into()], start_offset: KafkaStartOffset::Earliest,
            read_committed: false, pk_columns: vec!["id".into()], fetch_max_bytes: u32::MAX,
            fetch_max_wait_ms: 10, metadata_refresh_interval: Duration::from_secs(60), pipeline_id: 1,
        };
        assert!(matches!(
            KafkaMultiplexedCdcStream::connect(cfg.clone(), Arc::new(JsonlCodec), Arc::clone(&schema), None),
            Err(ConnectorError::InvalidInput(_))
        ));
        let mut bad_wait = cfg;
        bad_wait.fetch_max_bytes = 4096;
        bad_wait.fetch_max_wait_ms = u32::MAX;
        assert!(matches!(
            KafkaMultiplexedCdcStream::connect(bad_wait, Arc::new(JsonlCodec), schema, None),
            Err(ConnectorError::InvalidInput(_))
        ));
    }
}
