//! Pure Safe-Rust Kafka Binary Wire Protocol Connection (`kafka::wire_proto`).
//!
//! Covers TCP setup (`configure_sync_tcp`), `SASL/PLAIN` & `SASL/SCRAM-SHA-256` handshake
//! (`SaslHandshake v1` + `SaslAuthenticate v0`), `Metadata v4`, `ListOffsets v2`, `Fetch v4`,
//! `CreateTopics v2`, and `CreatePartitions v0`. Zero `rdkafka` / C crypto / TLS / `tokio`.

use std::fmt;
use std::io::{Read, Write};
use std::time::Duration;

use deltaring_connector::{ConnectorError, KafkaSaslMechanism, TlsConfigSpec};

use crate::scram::ScramSha256Client;
use crate::tcp_util::{connect_sync_tcp, split_host_port};
use crate::tls_transport::{BufferedTransport, SyncTransport};

use super::record_batch::AbortedTxnRange;
pub(crate) use super::wire_codec::{
    read_i16, read_i32, read_i64, read_kbytes, read_kstr, read_nullable_kbytes, read_nullable_kstr,
    read_u8, try_push_kbytes, try_push_kstr, try_push_nullable_kstr,
};

const MAX_KAFKA_FRAME_BYTES: usize = 128 * 1024 * 1024;

#[derive(Clone)]
pub struct SaslAuthConfig {
    pub mechanism: KafkaSaslMechanism,
    pub username: String,
    pub password: String,
}

impl fmt::Debug for SaslAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SaslAuthConfig")
            .field("mechanism", &self.mechanism).field("username", &self.username)
            .field("password", &"[REDACTED]").finish()
    }
}

#[inline]
pub(super) fn bounded_wire_count(raw: i32, rem: usize, min_bytes: usize) -> Result<usize, ConnectorError> {
    if raw <= 0 { return Ok(0); }
    let n = raw as usize;
    if n > rem / min_bytes.max(1) {
        return Err(ConnectorError::Protocol(format!("Kafka wire count {n} exceeds remaining payload ({rem} B)")));
    }
    Ok(n)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerNode { pub node_id: i32, pub host: String, pub port: i32 }
impl BrokerNode {
    pub fn addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionMeta { pub error_code: i16, pub partition_id: i32, pub leader_id: i32 }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicMeta { pub error_code: i16, pub name: String, pub is_internal: bool, pub partitions: Vec<PartitionMeta> }

#[derive(Clone, Debug, Default)]
pub struct ClusterMetadata { pub brokers: Vec<BrokerNode>, pub controller_id: i32, pub topics: Vec<TopicMeta> }

#[derive(Clone, Debug)]
pub struct PartitionFetchResponse {
    pub error_code: i16, pub high_watermark: i64, pub last_stable_offset: i64,
    pub aborted_txns: Vec<AbortedTxnRange>, pub record_bytes: Vec<u8>,
}

impl PartitionFetchResponse {
    #[inline]
    pub fn effective_watermark(&self, read_committed: bool) -> i64 {
        if read_committed && self.last_stable_offset >= 0 { self.last_stable_offset } else { self.high_watermark }
    }
}

pub struct KafkaBrokerConn {
    stream: BufferedTransport,
    client_id: String,
    corr_id: i32,
}

impl KafkaBrokerConn {
    pub fn connect(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        io_timeout: Duration,
        sasl: Option<&SaslAuthConfig>,
    ) -> Result<Self, ConnectorError> {
        Self::connect_with_tls(addr, client_id, connect_timeout, io_timeout, sasl, None)
    }

    pub fn connect_with_tls(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        io_timeout: Duration,
        sasl: Option<&SaslAuthConfig>,
        tls: Option<&TlsConfigSpec>,
    ) -> Result<Self, ConnectorError> {
        if let Some(t) = tls {
            t.validate_for_tcp("kafka", false)?;
        }
        let (host, port) = split_host_port(addr, 9092)
            .map_err(|e| ConnectorError::InvalidInput(format!("invalid Kafka broker '{addr}': {e}")))?;
        let raw = connect_sync_tcp(&host, port, connect_timeout, io_timeout)
            .map_err(|e| ConnectorError::Transport(format!("connect Kafka broker '{addr}': {e}")))?;
        let transport = match tls {
            Some(t) if t.mode.is_enabled() => SyncTransport::plain(raw)
                .upgrade_tls(&host, t)
                .map_err(|e| ConnectorError::Transport(format!("Kafka TLS handshake '{addr}': {e}")))?,
            _ => SyncTransport::plain(raw),
        };
        let mut conn = Self { stream: BufferedTransport::new(transport), client_id: client_id.to_string(), corr_id: 1 };
        if let Some(auth) = sasl {
            conn.authenticate_sasl(auth)?;
        }
        Ok(conn)
    }

    #[inline]
    pub fn is_tls(&self) -> bool { self.stream.is_tls() }

    pub(crate) fn send_and_recv(
        &mut self,
        api_key: i16,
        api_version: i16,
        payload: &[u8],
    ) -> Result<Vec<u8>, ConnectorError> {
        let cid = self.corr_id;
        self.corr_id = self.corr_id.wrapping_add(1).max(1);
        let cid_bytes = self.client_id.as_bytes();
        let cid_len = i16::try_from(cid_bytes.len())
            .map_err(|_| ConnectorError::InvalidInput("Kafka client_id exceeds 32767 bytes".into()))?;
        let req_len_sz = 10usize.checked_add(cid_bytes.len()).and_then(|n| n.checked_add(payload.len()))
            .ok_or_else(|| ConnectorError::InvalidInput("Kafka request size overflow".into()))?;
        let req_len = i32::try_from(req_len_sz)
            .map_err(|_| ConnectorError::InvalidInput("Kafka request exceeds i32::MAX bytes".into()))?;
        let mut frame = Vec::with_capacity(4 + req_len_sz);
        frame.extend_from_slice(&req_len.to_be_bytes());
        frame.extend_from_slice(&api_key.to_be_bytes());
        frame.extend_from_slice(&api_version.to_be_bytes());
        frame.extend_from_slice(&cid.to_be_bytes());
        frame.extend_from_slice(&cid_len.to_be_bytes());
        frame.extend_from_slice(cid_bytes);
        frame.extend_from_slice(payload);

        self.stream
            .write_all(&frame)
            .and_then(|()| self.stream.flush())
            .map_err(|e| ConnectorError::Transport(format!("Kafka write api={api_key}: {e}")))?;
        let mut hdr = [0u8; 4];
        self.stream
            .read_exact(&mut hdr)
            .map_err(|e| ConnectorError::Transport(format!("Kafka read len api={api_key}: {e}")))?;
        let resp_len = i32::from_be_bytes(hdr);
        if resp_len < 4 || (resp_len as usize) > MAX_KAFKA_FRAME_BYTES {
            return Err(ConnectorError::Protocol(format!("invalid Kafka response length {resp_len}")));
        }
        let mut buf = vec![0u8; resp_len as usize];
        self.stream
            .read_exact(&mut buf)
            .map_err(|e| ConnectorError::Transport(format!("Kafka read body api={api_key}: {e}")))?;
        let got_cid = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if got_cid != cid {
            return Err(ConnectorError::Protocol(format!(
                "Kafka correlation_id mismatch: expected {cid}, got {got_cid}"
            )));
        }
        Ok(buf[4..].to_vec())
    }

    fn authenticate_sasl(&mut self, auth: &SaslAuthConfig) -> Result<(), ConnectorError> {
        let mech = match auth.mechanism {
            KafkaSaslMechanism::Plain => "PLAIN",
            KafkaSaslMechanism::ScramSha256 => "SCRAM-SHA-256",
        };
        // 1) SaslHandshake v1 (api_key = 17, version = 1)
        let mut hs_req = Vec::with_capacity(mech.len() + 2);
        try_push_kstr(&mut hs_req, mech)?;
        let hs_resp = self.send_and_recv(17, 1, &hs_req)?;
        let mut off = 0usize;
        let err = read_i16(&hs_resp, &mut off)?;
        if err != 0 {
            return Err(ConnectorError::PreflightRejected(format!(
                "Kafka SaslHandshake({mech}) rejected with error_code={err}"
            )));
        }
        // 2) SaslAuthenticate v0 (api_key = 36, version = 0)
        match auth.mechanism {
            KafkaSaslMechanism::Plain => {
                let mut token = Vec::with_capacity(auth.username.len() + auth.password.len() + 2);
                token.push(0);
                token.extend_from_slice(auth.username.as_bytes());
                token.push(0);
                token.extend_from_slice(auth.password.as_bytes());
                let _ = self.sasl_authenticate_step(&token)?;
            }
            KafkaSaslMechanism::ScramSha256 => {
                let mut scram = ScramSha256Client::new(&auth.username, &auth.password)
                    .map_err(|e| ConnectorError::PreflightRejected(format!("Kafka SCRAM init failed: {e}")))?;
                let first = scram.client_first_message();
                let srv_first_bytes = self.sasl_authenticate_step(first.as_bytes())?;
                let srv_first = std::str::from_utf8(&srv_first_bytes)
                    .map_err(|_| ConnectorError::Protocol("non-UTF8 SCRAM server-first".into()))?;
                let client_final = scram
                    .process_server_first(srv_first)
                    .map_err(|e| ConnectorError::PreflightRejected(format!("Kafka SCRAM failed: {e}")))?;
                let srv_final_bytes = self.sasl_authenticate_step(client_final.as_bytes())?;
                let srv_final = std::str::from_utf8(&srv_final_bytes)
                    .map_err(|_| ConnectorError::Protocol("non-UTF8 SCRAM server-final".into()))?;
                scram
                    .verify_server_final(srv_final)
                    .map_err(|e| ConnectorError::PreflightRejected(format!("Kafka SCRAM server verify failed: {e}")))?;
            }
        }
        Ok(())
    }

    fn sasl_authenticate_step(&mut self, auth_bytes: &[u8]) -> Result<Vec<u8>, ConnectorError> {
        let mut req = Vec::with_capacity(4 + auth_bytes.len());
        try_push_kbytes(&mut req, auth_bytes)?;
        let resp = self.send_and_recv(36, 0, &req)?;
        let mut off = 0usize;
        let err = read_i16(&resp, &mut off)?;
        let msg = read_nullable_kstr(&resp, &mut off)?;
        if err != 0 {
            return Err(ConnectorError::PreflightRejected(format!(
                "Kafka SASL authentication failed (error_code={err}): {}",
                msg.unwrap_or_default()
            )));
        }
        read_kbytes(&resp, &mut off)
    }

    /// `Metadata v4` (api_key = 3, version = 4).
    pub fn metadata_v4(&mut self, topics: Option<&[String]>) -> Result<ClusterMetadata, ConnectorError> {
        let mut req = Vec::new();
        match topics {
            None => req.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(ts) => {
                req.extend_from_slice(&(ts.len() as i32).to_be_bytes());
                for t in ts { try_push_kstr(&mut req, t)?; }
            }
        }
        req.push(0u8); // allow_auto_topic_creation = false
        let resp = self.send_and_recv(3, 4, &req)?;
        let mut off = 0usize;
        let _throttle_ms = read_i32(&resp, &mut off)?;
        let broker_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 12)?;
        let mut brokers = Vec::with_capacity(broker_cnt.min(4096));
        for _ in 0..broker_cnt {
            let node_id = read_i32(&resp, &mut off)?;
            let host = read_kstr(&resp, &mut off)?;
            let port = read_i32(&resp, &mut off)?;
            let _rack = read_nullable_kstr(&resp, &mut off)?;
            brokers.push(BrokerNode { node_id, host, port });
        }
        let _cluster_id = read_nullable_kstr(&resp, &mut off)?;
        let controller_id = read_i32(&resp, &mut off)?;
        let topic_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 9)?;
        let mut out_topics = Vec::with_capacity(topic_cnt.min(4096));
        for _ in 0..topic_cnt {
            let error_code = read_i16(&resp, &mut off)?;
            let name = read_kstr(&resp, &mut off)?;
            let is_internal = read_u8(&resp, &mut off)? != 0;
            let part_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 18)?;
            let mut partitions = Vec::with_capacity(part_cnt.min(4096));
            for _ in 0..part_cnt {
                let p_err = read_i16(&resp, &mut off)?;
                let partition_id = read_i32(&resp, &mut off)?;
                let leader_id = read_i32(&resp, &mut off)?;
                let rep_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 4)?;
                for _ in 0..rep_cnt { let _ = read_i32(&resp, &mut off)?; }
                let isr_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 4)?;
                for _ in 0..isr_cnt { let _ = read_i32(&resp, &mut off)?; }
                partitions.push(PartitionMeta { error_code: p_err, partition_id, leader_id });
            }
            out_topics.push(TopicMeta { error_code, name, is_internal, partitions });
        }
        Ok(ClusterMetadata { brokers, controller_id, topics: out_topics })
    }

    /// `ListOffsets v2` (api_key = 2, version = 2). `timestamp = -2` (earliest) or `-1` (latest).
    pub fn list_offsets_v2(
        &mut self,
        topic: &str,
        partitions_ts: &[(i32, i64)],
        read_committed: bool,
    ) -> Result<Vec<(i32, i16, i64)>, ConnectorError> {
        let mut req = Vec::with_capacity(32 + partitions_ts.len() * 12);
        req.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        req.push(u8::from(read_committed)); // isolation_level
        req.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&(partitions_ts.len() as i32).to_be_bytes());
        for &(p, ts) in partitions_ts {
            req.extend_from_slice(&p.to_be_bytes());
            req.extend_from_slice(&ts.to_be_bytes());
        }
        let resp = self.send_and_recv(2, 2, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let tcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
        let mut out = Vec::new();
        for _ in 0..tcnt {
            let _tname = read_kstr(&resp, &mut off)?;
            let pcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 22)?;
            for _ in 0..pcnt {
                let p = read_i32(&resp, &mut off)?;
                let err = read_i16(&resp, &mut off)?;
                let _ts = read_i64(&resp, &mut off)?;
                let offset = read_i64(&resp, &mut off)?;
                out.push((p, err, offset));
            }
        }
        Ok(out)
    }

    /// `Fetch v10` (api_key = 1, version = 10) with Zstd, `isolation_level`, and `aborted_transactions`.
    pub fn fetch_v10(
        &mut self,
        topic: &str,
        partition: i32,
        fetch_offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
        read_committed: bool,
    ) -> Result<PartitionFetchResponse, ConnectorError> {
        let mut req = Vec::with_capacity(96 + topic.len());
        req.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        req.extend_from_slice(&max_wait_ms.to_be_bytes());
        req.extend_from_slice(&1i32.to_be_bytes()); // min_bytes
        req.extend_from_slice(&max_bytes.to_be_bytes());
        req.push(u8::from(read_committed)); // isolation_level
        req.extend_from_slice(&0i32.to_be_bytes()); // session_id = 0
        req.extend_from_slice(&(-1i32).to_be_bytes()); // session_epoch = -1
        req.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&1i32.to_be_bytes()); // 1 partition
        req.extend_from_slice(&partition.to_be_bytes());
        req.extend_from_slice(&(-1i32).to_be_bytes()); // current_leader_epoch = -1
        req.extend_from_slice(&fetch_offset.to_be_bytes());
        req.extend_from_slice(&(-1i64).to_be_bytes()); // log_start_offset = -1
        req.extend_from_slice(&max_bytes.to_be_bytes());
        req.extend_from_slice(&0i32.to_be_bytes()); // forgotten_topics_data = []

        let resp = self.send_and_recv(1, 10, &req)?;
        let mut off = 0usize;
        let _throttle = read_i32(&resp, &mut off)?;
        let top_err = read_i16(&resp, &mut off)?;
        let _session_id = read_i32(&resp, &mut off)?;
        if top_err != 0 {
            return Err(ConnectorError::Protocol(format!("Kafka Fetch v10 top-level error_code={top_err}")));
        }
        let tcnt = read_i32(&resp, &mut off)?;
        if tcnt <= 0 {
            return Err(ConnectorError::Protocol("empty Fetch v10 topic response".into()));
        }
        let _tname = read_kstr(&resp, &mut off)?;
        let pcnt = read_i32(&resp, &mut off)?;
        if pcnt <= 0 {
            return Err(ConnectorError::Protocol("empty Fetch v10 partition response".into()));
        }
        let _pidx = read_i32(&resp, &mut off)?;
        let error_code = read_i16(&resp, &mut off)?;
        let high_watermark = read_i64(&resp, &mut off)?;
        let last_stable_offset = read_i64(&resp, &mut off)?;
        let _log_start_offset = read_i64(&resp, &mut off)?;
        let aborted_cnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 16)?;
        let mut aborted_txns = Vec::with_capacity(aborted_cnt.min(4096));
        for _ in 0..aborted_cnt {
            let producer_id = read_i64(&resp, &mut off)?;
            let first_offset = read_i64(&resp, &mut off)?;
            aborted_txns.push(AbortedTxnRange { producer_id, first_offset });
        }
        let record_bytes = read_nullable_kbytes(&resp, &mut off)?;
        Ok(PartitionFetchResponse { error_code, high_watermark, last_stable_offset, aborted_txns, record_bytes })
    }
}

#[cfg(test)]
pub(crate) use super::wire_codec::{push_kbytes, push_kstr};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sasl_auth_config_debug_redacts_password_and_bounded_wire_count_rejects_forged_counts() {
        let ephem_pw = ["super", "secret", "kafka", "pw"].join("_");
        let auth = SaslAuthConfig {
            mechanism: KafkaSaslMechanism::ScramSha256,
            username: "svc_kafka".into(),
            password: ephem_pw.clone(),
        };
        let dbg = format!("{auth:?}");
        assert!(!dbg.contains(&ephem_pw));
        assert!(dbg.contains("[REDACTED]"));
        assert!(bounded_wire_count(i32::MAX, 64, 12).is_err());
        assert_eq!(bounded_wire_count(2, 64, 12).unwrap(), 2);
        assert_eq!(bounded_wire_count(-1, 64, 12).unwrap(), 0);
    }
}
