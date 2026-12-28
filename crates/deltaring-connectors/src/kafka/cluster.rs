//! Multi-Broker Kafka Cluster Routing & Retry Manager (`kafka::cluster`).
//!
//! Caches broker connections (`configure_sync_tcp` + automatic SASL auth), routes partition
//! `Fetch`/`ListOffsets`/`Produce` calls directly to partition leaders, refreshes `Metadata v4`
//! on `NOT_LEADER_OR_FOLLOWER` / I/O drops, and discovers transaction coordinators (`FindCoordinator v1`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::thread;
use std::time::Duration;

use deltaring_connector::{ConnectorError, TlsConfigSpec};

use super::record_batch::{decode_record_batches_v2, DecodedFetchPayload};
use super::wire_proto::{
    BrokerNode, ClusterMetadata, KafkaBrokerConn, PartitionFetchResponse, SaslAuthConfig,
};
use super::wire_txn::{is_retriable_kafka_error, PartitionProduceResult};

const MAX_ADAPTIVE_FETCH_BYTES: i32 = 64 * 1024 * 1024;
const KAFKA_ERR_DUPLICATE_SEQUENCE: i16 = 46;

#[derive(Debug)]
pub struct ProducePartialOutcome {
    pub succeeded: Vec<PartitionProduceResult>,
    pub uncertain_partitions: BTreeSet<i32>,
    pub result: Result<(), ConnectorError>,
}

#[derive(Clone, Debug)]
pub struct KafkaClusterConfig {
    pub brokers: Vec<String>, pub client_id: String, pub sasl: Option<SaslAuthConfig>,
    pub connect_timeout: Duration, pub io_timeout: Duration, pub tls: Option<TlsConfigSpec>,
}

pub struct KafkaClusterClient {
    pub(super) cfg: KafkaClusterConfig,
    pub(super) conns: HashMap<i32, KafkaBrokerConn>,
    brokers: HashMap<i32, BrokerNode>,
    /// `(topic, partition_id) -> leader_node_id`
    leaders: HashMap<String, BTreeMap<i32, i32>>,
    pub(super) coordinator_conns: HashMap<String, KafkaBrokerConn>,
}

impl KafkaClusterClient {
    pub fn new(cfg: KafkaClusterConfig) -> Self {
        Self { cfg, conns: HashMap::new(), brokers: HashMap::new(), leaders: HashMap::new(), coordinator_conns: HashMap::new() }
    }

    pub fn topic_partitions(&self, topic: &str) -> Vec<i32> {
        self.leaders.get(topic).map(|m| m.keys().copied().collect()).unwrap_or_default()
    }

    pub fn refresh_metadata(&mut self, topics: Option<&[String]>) -> Result<ClusterMetadata, ConnectorError> {
        let mut last_err: Option<ConnectorError> = None;
        let cached_ids: Vec<i32> = self.conns.keys().copied().collect();
        for id in cached_ids {
            if let Some(conn) = self.conns.get_mut(&id) {
                match conn.metadata_v4(topics) {
                    Ok(meta) => { self.apply_metadata(&meta); return Ok(meta); }
                    Err(e) => { self.conns.remove(&id); last_err = Some(e); }
                }
            }
        }
        let mut addrs: Vec<String> = self.brokers.values().map(BrokerNode::addr).collect();
        for seed in &self.cfg.brokers {
            if !addrs.contains(seed) { addrs.push(seed.clone()); }
        }
        for addr in addrs {
            match KafkaBrokerConn::connect_with_tls(
                &addr, &self.cfg.client_id, self.cfg.connect_timeout, self.cfg.io_timeout,
                self.cfg.sasl.as_ref(), self.cfg.tls.as_ref(),
            ) {
                Ok(mut conn) => match conn.metadata_v4(topics) {
                    Ok(meta) => {
                        self.apply_metadata(&meta);
                        if let Some(node) = meta.brokers.iter().find(|b| b.addr() == addr) {
                            self.conns.insert(node.node_id, conn);
                        } else if meta.brokers.len() == 1 {
                            self.conns.entry(meta.brokers[0].node_id).or_insert(conn);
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
            if let Some(prev) = self.brokers.insert(b.node_id, b.clone()) {
                if prev.host != b.host || prev.port != b.port { self.conns.remove(&b.node_id); }
            }
        }
        for t in &meta.topics {
            if t.error_code != 0 { continue; }
            let entry = self.leaders.entry(t.name.clone()).or_default();
            for p in &t.partitions {
                if p.error_code == 0 && p.leader_id >= 0 { entry.insert(p.partition_id, p.leader_id); }
            }
        }
    }

    pub(super) fn ensure_broker_conn(&mut self, node_id: i32) -> Result<&mut KafkaBrokerConn, ConnectorError> {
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

    pub(super) fn any_live_broker_id(&mut self) -> Result<i32, ConnectorError> {
        if let Some(&id) = self.conns.keys().next() { return Ok(id); }
        let meta = self.refresh_metadata(None)?;
        meta.brokers.first().map(|b| b.node_id)
            .ok_or_else(|| ConnectorError::Transport("Kafka cluster reported 0 brokers".into()))
    }

    pub(super) fn leader_id_for(&mut self, topic: &str, partition: i32) -> Result<i32, ConnectorError> {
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
                    if is_retriable_kafka_error(resp.error_code) {
                        self.conns.remove(&leader);
                    }
                    return Err(ConnectorError::Protocol(format!(
                        "Kafka Fetch {topic}[{partition}]@{fetch_offset} error_code={}",
                        resp.error_code
                    )));
                }
                Err(_) if attempt < 3 => {
                    self.conns.remove(&leader);
                    let ts = [topic.to_string()];
                    let _ = self.refresh_metadata(Some(&ts));
                    thread::sleep(Duration::from_millis(100 * (attempt as u64 + 1)));
                }
                Err(e) => { self.conns.remove(&leader); return Err(e); }
            }
        }
        Err(ConnectorError::Transport(format!("Kafka Fetch retries exhausted for {topic}[{partition}]")))
    }

    /// Fetches and decodes `RecordBatch v2` across multiple `(topic, partition, fetch_offset)`
    /// targets in ONE `Fetch v10` RPC per leader broker.
    pub fn fetch_partitions_decoded(
        &mut self,
        targets: &[(String, i32, i64)],
        per_part_max_bytes: i32,
        max_wait_ms: i32,
        read_committed: bool,
    ) -> Result<Vec<(String, i32, PartitionFetchResponse, DecodedFetchPayload)>, ConnectorError> {
        super::fetch_multi::fetch_partitions_multi_decoded(
            self,
            targets,
            per_part_max_bytes,
            max_wait_ms,
            read_committed,
        )
    }

    /// Queries `ListOffsets v2` (`timestamp = -2` earliest or `-1` latest) across all leaders for
    /// `topic`, evicting dead broker sockets and retrying transient leader/transport errors.
    pub fn list_offsets_all(
        &mut self, topic: &str, partitions: &[i32], timestamp: i64, read_committed: bool,
    ) -> Result<BTreeMap<i32, i64>, ConnectorError> {
        let mut out = BTreeMap::new();
        let mut pending: Vec<i32> = partitions.to_vec();
        if pending.is_empty() { return Ok(out); }
        for attempt in 0..4 {
            let mut by_leader: BTreeMap<i32, Vec<(i32, i64)>> = BTreeMap::new();
            for &p in &pending {
                by_leader.entry(self.leader_id_for(topic, p)?).or_default().push((p, timestamp));
            }
            let mut retry_parts = Vec::new();
            for (lid, items) in by_leader {
                match self.ensure_broker_conn(lid).and_then(|c| c.list_offsets_v2(topic, &items, read_committed)) {
                    Ok(res) => {
                        for (p, err, off) in res {
                            if err == 0 {
                                out.insert(p, off);
                            } else if is_retriable_kafka_error(err) && attempt < 3 {
                                self.conns.remove(&lid);
                                retry_parts.push(p);
                            } else {
                                if is_retriable_kafka_error(err) { self.conns.remove(&lid); }
                                return Err(ConnectorError::Protocol(format!("Kafka ListOffsets {topic}[{p}] failed error_code={err}")));
                            }
                        }
                    }
                    Err(e) => {
                        self.conns.remove(&lid);
                        if attempt < 3 { retry_parts.extend(items.into_iter().map(|(p, _)| p)); } else { return Err(e); }
                    }
                }
            }
            if retry_parts.is_empty() { return Ok(out); }
            let ts = [topic.to_string()];
            let _ = self.refresh_metadata(Some(&ts));
            thread::sleep(Duration::from_millis(100 * (attempt as u64 + 1)));
            pending = retry_parts;
        }
        Err(ConnectorError::Transport(format!("Kafka ListOffsets retries exhausted for '{topic}'")))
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
        let out = self.produce_to_leaders_detailed(transactional_id, topic, partition_batches);
        (out.succeeded, out.result)
    }

    /// Produces `RecordBatch v2` payloads grouped by leader with scoped ambiguity tracking:
    /// accepts `DUPLICATE_SEQUENCE (46)` ONLY on `attempt > 0` for a partition that experienced an
    /// ambiguous in-flight error, and returns unresolved `uncertain_partitions` so callers can reinit.
    pub fn produce_to_leaders_detailed(
        &mut self, transactional_id: Option<&str>, topic: &str, partition_batches: &[(i32, Vec<u8>)],
    ) -> ProducePartialOutcome {
        let mut results = Vec::with_capacity(partition_batches.len());
        let mut ambiguous_retry_parts: BTreeSet<i32> = BTreeSet::new();
        let mut pending: Vec<(i32, &[u8])> = partition_batches.iter().map(|(p, b)| (*p, b.as_slice())).collect();
        for attempt in 0..4 {
            let mut by_leader: BTreeMap<i32, Vec<(i32, &[u8])>> = BTreeMap::new();
            for &(p, b) in &pending {
                let lid = match self.leader_id_for(topic, p) {
                    Ok(l) => l,
                    Err(e) => return ProducePartialOutcome { succeeded: results, uncertain_partitions: ambiguous_retry_parts, result: Err(e) },
                };
                by_leader.entry(lid).or_default().push((p, b));
            }
            let mut retry_parts = Vec::new();
            for (lid, items) in by_leader {
                let conn = match self.ensure_broker_conn(lid) {
                    Ok(c) => c,
                    Err(e) => {
                        self.conns.remove(&lid);
                        if attempt < 3 { retry_parts.extend(items); continue; }
                        return ProducePartialOutcome { succeeded: results, uncertain_partitions: ambiguous_retry_parts, result: Err(e) };
                    }
                };
                match conn.produce_v7(transactional_id, -1, 10_000, topic, &items) {
                    Ok(res_list) => {
                        let mut first_err: Option<ConnectorError> = None;
                        for r in res_list {
                            if r.error_code == 0
                                || (r.error_code == KAFKA_ERR_DUPLICATE_SEQUENCE
                                    && attempt > 0
                                    && ambiguous_retry_parts.contains(&r.partition))
                            {
                                ambiguous_retry_parts.remove(&r.partition);
                                results.push(r);
                            } else if r.error_code == KAFKA_ERR_DUPLICATE_SEQUENCE {
                                ambiguous_retry_parts.insert(r.partition);
                                if first_err.is_none() {
                                    first_err = Some(ConnectorError::Protocol(format!(
                                        "Kafka Produce {topic}[{}] unexpected DUPLICATE_SEQUENCE (46) without prior ambiguous retry",
                                        r.partition
                                    )));
                                }
                            } else if is_retriable_kafka_error(r.error_code) {
                                self.conns.remove(&lid);
                                if matches!(r.error_code, 7 | 20 | 56) {
                                    ambiguous_retry_parts.insert(r.partition);
                                }
                                if attempt < 3 {
                                    if let Some(&orig) = items.iter().find(|&&(p, _)| p == r.partition) { retry_parts.push(orig); }
                                } else if first_err.is_none() {
                                    first_err = Some(ConnectorError::Protocol(format!("Kafka Produce {topic}[{}] error_code={}", r.partition, r.error_code)));
                                }
                            } else {
                                if matches!(r.error_code, 45 | 47 | 59 | 90) {
                                    ambiguous_retry_parts.insert(r.partition);
                                }
                                if first_err.is_none() {
                                    first_err = Some(ConnectorError::Protocol(format!("Kafka Produce {topic}[{}] error_code={}", r.partition, r.error_code)));
                                }
                            }
                        }
                        if let Some(err) = first_err {
                            return ProducePartialOutcome { succeeded: results, uncertain_partitions: ambiguous_retry_parts, result: Err(err) };
                        }
                    }
                    Err(e) => {
                        self.conns.remove(&lid);
                        for &(p, _) in &items { ambiguous_retry_parts.insert(p); }
                        if attempt < 3 { retry_parts.extend(items); } else {
                            return ProducePartialOutcome { succeeded: results, uncertain_partitions: ambiguous_retry_parts, result: Err(e) };
                        }
                    }
                }
            }
            if retry_parts.is_empty() {
                return ProducePartialOutcome { succeeded: results, uncertain_partitions: ambiguous_retry_parts, result: Ok(()) };
            }
            let ts = [topic.to_string()];
            let _ = self.refresh_metadata(Some(&ts));
            thread::sleep(Duration::from_millis(150 * (attempt as u64 + 1)));
            pending = retry_parts;
        }
        ProducePartialOutcome {
            succeeded: results,
            uncertain_partitions: ambiguous_retry_parts,
            result: Err(ConnectorError::Transport(format!("Kafka Produce retries exhausted for '{topic}'"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use super::*;
    use super::super::wire_proto::push_kstr;

    fn write_resp(s: &mut std::net::TcpStream, corr_id: i32, body: &[u8]) {
        let mut f = Vec::with_capacity(8 + body.len());
        f.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        f.extend_from_slice(&corr_id.to_be_bytes());
        f.extend_from_slice(body);
        s.write_all(&f).unwrap();
        s.flush().unwrap();
    }

    #[test]
    fn produce_error_56_followed_by_duplicate_46_succeeds_and_fetch_uses_4_attempts() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port() as i32;
        let stop = Arc::new(AtomicBool::new(false));
        let prod_calls = Arc::new(AtomicUsize::new(0));
        let fetch_calls = Arc::new(AtomicUsize::new(0));
        let (stop_bg, prod_bg, fetch_bg) = (Arc::clone(&stop), Arc::clone(&prod_calls), Arc::clone(&fetch_calls));
        let srv = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else { thread::sleep(Duration::from_millis(5)); continue; };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let mut req = vec![0u8; i32::from_be_bytes(lb) as usize];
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
                            push_kstr(&mut body, "t");
                            body.push(0);
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        0 => {
                            let n = prod_bg.fetch_add(1, Ordering::Relaxed);
                            let err: i16 = if n == 0 { 56 } else { 46 };
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "t");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&err.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&(-1i64).to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        1 => {
                            let n = fetch_bg.fetch_add(1, Ordering::Relaxed);
                            if n < 3 { break; } // drop socket on attempts 0, 1, 2
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "t");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes()); // empty record bytes
                        }
                        _ => break,
                    }
                    write_resp(&mut s, corr_id, &body);
                }
            }
        });
        let mut cli = KafkaClusterClient::new(KafkaClusterConfig {
            brokers: vec![addr.to_string()], client_id: "t".into(), sasl: None,
            connect_timeout: Duration::from_secs(1), io_timeout: Duration::from_secs(1), tls: None,
        });
        let outcome = cli.produce_to_leaders_detailed(None, "t", &[(0, vec![])]);
        assert!(outcome.result.is_ok(), "56 -> 46 must succeed: {:?}", outcome.result);
        assert!(outcome.uncertain_partitions.is_empty());
        assert_eq!(prod_calls.load(Ordering::Relaxed), 2);
        let (_, dec) = cli.fetch_partition_decoded("t", 0, 0, 4096, 10, false).expect("4th attempt succeeds");
        assert!(dec.records.is_empty());
        assert_eq!(fetch_calls.load(Ordering::Relaxed), 4);
        stop.store(true, Ordering::Relaxed);
        let _ = srv.join();
    }
}
