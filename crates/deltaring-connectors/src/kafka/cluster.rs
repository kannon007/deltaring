//! Multi-Broker Kafka Cluster Routing & Retry Manager (`kafka::cluster`).
//!
//! Caches broker connections (`configure_sync_tcp` + automatic SASL auth), routes partition
//! `Fetch`/`ListOffsets`/`Produce` calls directly to partition leaders, refreshes `Metadata v4`
//! on `NOT_LEADER_OR_FOLLOWER` / I/O drops, and discovers transaction coordinators (`FindCoordinator v1`).

use std::collections::{BTreeMap, HashMap};
use std::thread;
use std::time::Duration;

use deltaring_connector::{ConnectorError, TlsConfigSpec};

use super::record_batch::{decode_record_batches_v2, DecodedFetchPayload};
use super::wire_proto::{
    BrokerNode, ClusterMetadata, KafkaBrokerConn, PartitionFetchResponse, SaslAuthConfig,
};
use super::wire_txn::{is_retriable_kafka_error, PartitionProduceResult};

const MAX_ADAPTIVE_FETCH_BYTES: i32 = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct KafkaClusterConfig {
    pub brokers: Vec<String>,
    pub client_id: String,
    pub sasl: Option<SaslAuthConfig>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

pub struct KafkaClusterClient {
    cfg: KafkaClusterConfig,
    conns: HashMap<i32, KafkaBrokerConn>,
    brokers: HashMap<i32, BrokerNode>,
    /// `(topic, partition_id) -> leader_node_id`
    leaders: HashMap<String, BTreeMap<i32, i32>>,
    coordinator_conns: HashMap<String, KafkaBrokerConn>,
}

impl KafkaClusterClient {
    pub fn new(cfg: KafkaClusterConfig) -> Self {
        Self { cfg, conns: HashMap::new(), brokers: HashMap::new(), leaders: HashMap::new(), coordinator_conns: HashMap::new() }
    }

    pub fn topic_partitions(&self, topic: &str) -> Vec<i32> {
        self.leaders.get(topic).map(|m| m.keys().copied().collect()).unwrap_or_default()
    }

    pub fn refresh_metadata(
        &mut self,
        topics: Option<&[String]>,
    ) -> Result<ClusterMetadata, ConnectorError> {
        let mut last_err: Option<ConnectorError> = None;
        // 1) Try already connected brokers first.
        let cached_ids: Vec<i32> = self.conns.keys().copied().collect();
        for id in cached_ids {
            if let Some(conn) = self.conns.get_mut(&id) {
                match conn.metadata_v4(topics) {
                    Ok(meta) => {
                        self.apply_metadata(&meta);
                        return Ok(meta);
                    }
                    Err(e) => {
                        self.conns.remove(&id);
                        last_err = Some(e);
                    }
                }
            }
        }
        // 2) Fall back to known broker addresses + seed brokers.
        let mut addrs: Vec<String> = self.brokers.values().map(BrokerNode::addr).collect();
        for seed in &self.cfg.brokers {
            if !addrs.contains(seed) {
                addrs.push(seed.clone());
            }
        }
        for addr in addrs {
            match KafkaBrokerConn::connect_with_tls(
                &addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.io_timeout,
                self.cfg.sasl.as_ref(),
                self.cfg.tls.as_ref(),
            ) {
                Ok(mut conn) => match conn.metadata_v4(topics) {
                    Ok(meta) => {
                        self.apply_metadata(&meta);
                        if let Some(node) = meta.brokers.iter().find(|b| b.addr() == addr) {
                            self.conns.insert(node.node_id, conn);
                        } else if let Some(first) = meta.brokers.first() {
                            self.conns.entry(first.node_id).or_insert(conn);
                        }
                        return Ok(meta);
                    }
                    Err(e) => last_err = Some(e),
                },
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("no reachable Kafka brokers".into())))
    }

    fn apply_metadata(&mut self, meta: &ClusterMetadata) {
        for b in &meta.brokers {
            self.brokers.insert(b.node_id, b.clone());
        }
        for t in &meta.topics {
            if t.error_code != 0 {
                continue;
            }
            let entry = self.leaders.entry(t.name.clone()).or_default();
            for p in &t.partitions {
                if p.error_code == 0 && p.leader_id >= 0 {
                    entry.insert(p.partition_id, p.leader_id);
                }
            }
        }
    }

    fn ensure_broker_conn(&mut self, node_id: i32) -> Result<&mut KafkaBrokerConn, ConnectorError> {
        if !self.conns.contains_key(&node_id) {
            let addr = self.brokers.get(&node_id).map(BrokerNode::addr)
                .ok_or_else(|| ConnectorError::Transport(format!("unknown Kafka broker node_id={node_id}")))?;
            let conn = KafkaBrokerConn::connect_with_tls(
                &addr, &self.cfg.client_id, self.cfg.connect_timeout, self.cfg.io_timeout,
                self.cfg.sasl.as_ref(), self.cfg.tls.as_ref(),
            )?;
            self.conns.insert(node_id, conn);
        }
        self.conns.get_mut(&node_id)
            .ok_or_else(|| ConnectorError::Transport(format!("missing Kafka conn node_id={node_id}")))
    }

    fn any_live_broker_id(&mut self) -> Result<i32, ConnectorError> {
        if let Some(&id) = self.conns.keys().next() { return Ok(id); }
        let meta = self.refresh_metadata(None)?;
        meta.brokers.first().map(|b| b.node_id)
            .ok_or_else(|| ConnectorError::Transport("Kafka cluster reported 0 brokers".into()))
    }

    fn leader_id_for(&mut self, topic: &str, partition: i32) -> Result<i32, ConnectorError> {
        if let Some(&lid) = self.leaders.get(topic).and_then(|m| m.get(&partition)) {
            return Ok(lid);
        }
        let ts = [topic.to_string()];
        let _ = self.refresh_metadata(Some(&ts))?;
        self.leaders.get(topic).and_then(|m| m.get(&partition)).copied()
            .ok_or_else(|| ConnectorError::Transport(format!("no leader for Kafka {topic}[{partition}]")))
    }

    /// Fetches and decodes `RecordBatch v2` from `topic[partition]` starting at `fetch_offset`,
    /// retrying on leader move / I/O drop and adaptively bumping `max_bytes` on oversized batches.
    pub fn fetch_partition_decoded(
        &mut self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        initial_max_bytes: i32,
        max_wait_ms: i32,
        read_committed: bool,
    ) -> Result<(PartitionFetchResponse, DecodedFetchPayload), ConnectorError> {
        let mut max_bytes = initial_max_bytes.max(1024);
        for attempt in 0..4 {
            let leader = self.leader_id_for(topic, partition)?;
            let res = match self.ensure_broker_conn(leader) {
                Ok(conn) => conn.fetch_v10(topic, partition, fetch_offset, max_bytes, max_wait_ms, read_committed),
                Err(e) => Err(e),
            };
            match res {
                Ok(resp) if resp.error_code == 0 => {
                    let dec = decode_record_batches_v2(topic, partition, &resp.record_bytes, read_committed, &resp.aborted_txns)?;
                    if let Some(needed) = dec.batch_too_large_bytes {
                        let bumped = (needed.saturating_add(64 * 1024) as i32)
                            .max(max_bytes.saturating_mul(2))
                            .min(MAX_ADAPTIVE_FETCH_BYTES);
                        if bumped > max_bytes && attempt < 3 {
                            max_bytes = bumped;
                            continue;
                        }
                        return Err(ConnectorError::Protocol(format!(
                            "Kafka batch at {topic}[{partition}]@{fetch_offset} ({needed} B) exceeds max fetch cap"
                        )));
                    }
                    return Ok((resp, dec));
                }
                Ok(resp) if is_retriable_kafka_error(resp.error_code) && attempt < 3 => {
                    self.conns.remove(&leader);
                    let ts = [topic.to_string()];
                    let _ = self.refresh_metadata(Some(&ts));
                    thread::sleep(Duration::from_millis(100 * (attempt as u64 + 1)));
                }
                Ok(resp) => {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka Fetch {topic}[{partition}]@{fetch_offset} error_code={}",
                        resp.error_code
                    )));
                }
                Err(e) if attempt < 3 => {
                    self.conns.remove(&leader);
                    let ts = [topic.to_string()];
                    let _ = self.refresh_metadata(Some(&ts));
                    if attempt == 2 {
                        return Err(e);
                    }
                    thread::sleep(Duration::from_millis(100 * (attempt as u64 + 1)));
                }
                Err(e) => { self.conns.remove(&leader); return Err(e); }
            }
        }
        Err(ConnectorError::Transport(format!("Kafka Fetch retries exhausted for {topic}[{partition}]")))
    }

    /// Queries `ListOffsets v2` (`timestamp = -2` earliest or `-1` latest) across all leaders for `topic`.
    pub fn list_offsets_all(
        &mut self,
        topic: &str,
        partitions: &[i32],
        timestamp: i64,
        read_committed: bool,
    ) -> Result<BTreeMap<i32, i64>, ConnectorError> {
        let mut by_leader: HashMap<i32, Vec<(i32, i64)>> = HashMap::new();
        for &p in partitions {
            let lid = self.leader_id_for(topic, p)?;
            by_leader.entry(lid).or_default().push((p, timestamp));
        }
        let mut out = BTreeMap::new();
        for (lid, items) in by_leader {
            let res = self.ensure_broker_conn(lid)?.list_offsets_v2(topic, &items, read_committed)?;
            for (p, err, off) in res {
                if err != 0 {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka ListOffsets {topic}[{p}] failed error_code={err}"
                    )));
                }
                out.insert(p, off);
            }
        }
        Ok(out)
    }

    /// Produces `RecordBatch v2` payloads grouped by partition leader with leader-move retry.
    pub fn produce_to_leaders(
        &mut self, transactional_id: Option<&str>, topic: &str, partition_batches: &[(i32, Vec<u8>)],
    ) -> Result<Vec<PartitionProduceResult>, ConnectorError> {
        let (results, res) = self.produce_to_leaders_partial(transactional_id, topic, partition_batches);
        res.map(|()| results)
    }

    /// Produces `RecordBatch v2` payloads grouped by leader, returning all succeeded partitions even on partial error.
    pub fn produce_to_leaders_partial(
        &mut self, transactional_id: Option<&str>, topic: &str, partition_batches: &[(i32, Vec<u8>)],
    ) -> (Vec<PartitionProduceResult>, Result<(), ConnectorError>) {
        let mut results = Vec::with_capacity(partition_batches.len());
        let mut pending: Vec<(i32, &[u8])> = partition_batches.iter().map(|(p, b)| (*p, b.as_slice())).collect();
        for attempt in 0..4 {
            let mut by_leader: BTreeMap<i32, Vec<(i32, &[u8])>> = BTreeMap::new();
            for &(p, b) in &pending {
                let lid = match self.leader_id_for(topic, p) {
                    Ok(l) => l,
                    Err(e) => return (results, Err(e)),
                };
                by_leader.entry(lid).or_default().push((p, b));
            }
            let mut retry_parts = Vec::new();
            for (lid, items) in by_leader {
                let call = self.ensure_broker_conn(lid).and_then(|c| c.produce_v7(transactional_id, -1, 10_000, topic, &items));
                match call {
                    Ok(res_list) => {
                        let mut first_err: Option<ConnectorError> = None;
                        for r in res_list {
                            if r.error_code == 0 {
                                results.push(r);
                            } else if is_retriable_kafka_error(r.error_code) && attempt < 3 {
                                if let Some(&orig) = items.iter().find(|&&(p, _)| p == r.partition) { retry_parts.push(orig); }
                            } else if first_err.is_none() {
                                first_err = Some(ConnectorError::Protocol(format!("Kafka Produce {topic}[{}] error_code={}", r.partition, r.error_code)));
                            }
                        }
                        if let Some(err) = first_err { return (results, Err(err)); }
                    }
                    Err(e) => {
                        self.conns.remove(&lid);
                        if attempt < 3 { retry_parts.extend(items); } else { return (results, Err(e)); }
                    }
                }
            }
            if retry_parts.is_empty() { return (results, Ok(())); }
            let ts = [topic.to_string()];
            let _ = self.refresh_metadata(Some(&ts));
            thread::sleep(Duration::from_millis(150 * (attempt as u64 + 1)));
            pending = retry_parts;
        }
        (results, Err(ConnectorError::Transport(format!("Kafka Produce retries exhausted for '{topic}'"))))
    }

    /// Calls `InitProducerId v0` on any live broker (idempotent non-transactional mode) with retry
    /// for transient coordinator initialization codes (e.g. `14 = COORDINATOR_LOAD_IN_PROGRESS`).
    pub fn init_idempotent_producer(&mut self) -> Result<(i64, i16), ConnectorError> {
        for attempt in 0..12 {
            let bid = self.any_live_broker_id()?;
            let (err, pid, epoch) = self.ensure_broker_conn(bid)?.init_producer_id_v0(None, 60_000)?;
            if err == 0 { return Ok((pid, epoch)); }
            if is_retriable_kafka_error(err) && attempt < 11 {
                thread::sleep(Duration::from_millis(250));
                continue;
            }
            return Err(ConnectorError::Protocol(format!("Kafka InitProducerId error_code={err}")));
        }
        Err(ConnectorError::Transport("Kafka InitProducerId retries exhausted".into()))
    }

    /// Discovers & caches a dedicated connection to the transaction coordinator (`key_type = 1`).
    pub fn txn_coordinator_conn(
        &mut self,
        transactional_id: &str,
    ) -> Result<&mut KafkaBrokerConn, ConnectorError> {
        if !self.coordinator_conns.contains_key(transactional_id) {
            let mut found: Option<BrokerNode> = None;
            for attempt in 0..10 {
                let bid = self.any_live_broker_id()?;
                let (err, node_opt) = match self.ensure_broker_conn(bid).and_then(|c| c.find_coordinator_v1(transactional_id, 1)) {
                    Ok(v) => v,
                    Err(e) => {
                        self.conns.remove(&bid);
                        if attempt < 9 { thread::sleep(Duration::from_millis(200)); continue; }
                        return Err(e);
                    }
                };
                if err == 0 {
                    if let Some(node) = node_opt {
                        found = Some(node);
                        break;
                    }
                } else if is_retriable_kafka_error(err) && attempt < 9 {
                    thread::sleep(Duration::from_millis(200));
                    continue;
                } else {
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka FindCoordinator('{transactional_id}') error_code={err}"
                    )));
                }
            }
            let node = found.ok_or_else(|| {
                ConnectorError::Transport(format!("Kafka txn coordinator unavailable for '{transactional_id}'"))
            })?;
            let conn = KafkaBrokerConn::connect_with_tls(
                &node.addr(), &self.cfg.client_id, self.cfg.connect_timeout, self.cfg.io_timeout,
                self.cfg.sasl.as_ref(), self.cfg.tls.as_ref(),
            )?;
            self.coordinator_conns.insert(transactional_id.to_string(), conn);
        }
        self.coordinator_conns.get_mut(transactional_id)
            .ok_or_else(|| ConnectorError::Transport("missing Kafka txn coordinator conn".into()))
    }

    pub fn invalidate_txn_coordinator(&mut self, transactional_id: &str) {
        self.coordinator_conns.remove(transactional_id);
    }

    /// Admin helper: creates a topic via `CreateTopics v0` (ignores `TOPIC_ALREADY_EXISTS = 36`).
    pub fn create_topic(&mut self, topic: &str, num_partitions: i32, replication_factor: i16) -> Result<(), ConnectorError> {
        let bid = self.any_live_broker_id()?;
        let err = self.ensure_broker_conn(bid)?.create_topic_v0(topic, num_partitions, replication_factor, 10_000)?;
        if err != 0 && err != 36 {
            return Err(ConnectorError::Protocol(format!("CreateTopics('{topic}') error_code={err}")));
        }
        let ts = [topic.to_string()];
        let _ = self.refresh_metadata(Some(&ts))?;
        Ok(())
    }

    /// Admin helper: expands topic partition count via `CreatePartitions v0`.
    pub fn create_partitions(&mut self, topic: &str, new_total_count: i32) -> Result<(), ConnectorError> {
        let bid = self.any_live_broker_id()?;
        let err = self.ensure_broker_conn(bid)?.create_partitions_v0(topic, new_total_count, 10_000)?;
        if err != 0 {
            return Err(ConnectorError::Protocol(format!("CreatePartitions('{topic}', {new_total_count}) error_code={err}")));
        }
        let ts = [topic.to_string()];
        let _ = self.refresh_metadata(Some(&ts))?;
        Ok(())
    }
}
