//! Kafka Producer Init, Transaction Coordinator & Admin RPCs (`kafka::cluster_txn`).

use std::thread;
use std::time::Duration;

use deltaring_connector::ConnectorError;

use super::cluster::KafkaClusterClient;
use super::wire_proto::{BrokerNode, KafkaBrokerConn};
use super::wire_txn::is_retriable_kafka_error;

impl KafkaClusterClient {
    /// Calls `InitProducerId v0` on any live broker (idempotent non-transactional mode) with
    /// dead-socket eviction and retry for transient transport/coordinator errors.
    pub fn init_idempotent_producer(&mut self) -> Result<(i64, i16), ConnectorError> {
        for attempt in 0..12 {
            let bid = self.any_live_broker_id()?;
            let call = self
                .ensure_broker_conn(bid)
                .and_then(|c| c.init_producer_id_v0(None, 60_000));
            let (err, pid, epoch) = match call {
                Ok(v) => v,
                Err(e) => {
                    self.conns.remove(&bid);
                    if attempt < 11 {
                        let _ = self.refresh_metadata(None);
                        thread::sleep(Duration::from_millis(150));
                        continue;
                    }
                    return Err(e);
                }
            };
            if err == 0 {
                return Ok((pid, epoch));
            }
            if is_retriable_kafka_error(err) && attempt < 11 {
                if matches!(err, 15 | 16) {
                    self.conns.remove(&bid);
                }
                let _ = self.refresh_metadata(None);
                thread::sleep(Duration::from_millis(200));
                continue;
            }
            return Err(ConnectorError::Protocol(format!(
                "Kafka InitProducerId error_code={err}"
            )));
        }
        Err(ConnectorError::Transport(
            "Kafka InitProducerId retries exhausted".into(),
        ))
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
                let (err, node_opt) = match self
                    .ensure_broker_conn(bid)
                    .and_then(|c| c.find_coordinator_v1(transactional_id, 1))
                {
                    Ok(v) => v,
                    Err(e) => {
                        self.conns.remove(&bid);
                        if attempt < 9 {
                            thread::sleep(Duration::from_millis(200));
                            continue;
                        }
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
                ConnectorError::Transport(format!(
                    "Kafka txn coordinator unavailable for '{transactional_id}'"
                ))
            })?;
            let conn = KafkaBrokerConn::connect_with_tls(
                &node.addr(),
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.io_timeout,
                self.cfg.sasl.as_ref(),
                self.cfg.tls.as_ref(),
            )?;
            self.coordinator_conns
                .insert(transactional_id.to_string(), conn);
        }
        self.coordinator_conns
            .get_mut(transactional_id)
            .ok_or_else(|| ConnectorError::Transport("missing Kafka txn coordinator conn".into()))
    }

    pub fn invalidate_txn_coordinator(&mut self, transactional_id: &str) {
        self.coordinator_conns.remove(transactional_id);
    }

    /// Admin helper: creates a topic via `CreateTopics v2` (Kafka 1.0..4.x+ / Redpanda; ignores `TOPIC_ALREADY_EXISTS = 36`).
    pub fn create_topic(
        &mut self,
        topic: &str,
        num_partitions: i32,
        replication_factor: i16,
    ) -> Result<(), ConnectorError> {
        let bid = self.any_live_broker_id()?;
        let (err, msg) = match self
            .ensure_broker_conn(bid)
            .and_then(|c| c.create_topic_v2(topic, num_partitions, replication_factor, 10_000))
        {
            Ok(v) => v,
            Err(e) => {
                self.conns.remove(&bid);
                return Err(e);
            }
        };
        if err != 0 && err != 36 {
            let detail = msg
                .as_deref()
                .filter(|m| !m.is_empty())
                .map(|m| format!(": {m}"))
                .unwrap_or_default();
            return Err(ConnectorError::Protocol(format!(
                "CreateTopics('{topic}') error_code={err}{detail}"
            )));
        }
        let ts = [topic.to_string()];
        let _ = self.refresh_metadata(Some(&ts))?;
        Ok(())
    }

    /// Admin helper: expands topic partition count via `CreatePartitions v0`.
    pub fn create_partitions(
        &mut self,
        topic: &str,
        new_total_count: i32,
    ) -> Result<(), ConnectorError> {
        let bid = self.any_live_broker_id()?;
        let err = match self
            .ensure_broker_conn(bid)
            .and_then(|c| c.create_partitions_v0(topic, new_total_count, 10_000))
        {
            Ok(code) => code,
            Err(e) => {
                self.conns.remove(&bid);
                return Err(e);
            }
        };
        if err != 0 {
            return Err(ConnectorError::Protocol(format!(
                "CreatePartitions('{topic}', {new_total_count}) error_code={err}"
            )));
        }
        let ts = [topic.to_string()];
        let _ = self.refresh_metadata(Some(&ts))?;
        Ok(())
    }
}
