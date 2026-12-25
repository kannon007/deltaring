//! Real Apache Kafka 3.9.0 (KRaft Single-Node) Docker Integration Tests for `kafka_port`.
//!
//! Uses a self-contained pure Safe Rust Kafka Wire Protocol client (`Metadata v0`, `CreateTopics v2`,
//! `Produce v3`, `Fetch v4` with RecordBatch v2 + CRC32C) — ZERO `rdkafka` / C++ FFI!
//! Every Kafka container runs purely in memory (`--tmpfs /tmp/kraft-combined-logs:rw,size=256m,mode=1777`,
//! `--rm`, `--label deltaring.ephemeral=true`, `-Xmx256m`) and is forcefully destroyed
//! (`docker rm -f -v`) in RAII `Drop`.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_kafka_broker_port -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use deltaring_connectors::{
    KafkaPartitionCursor, KafkaPartitionIngestor, KafkaPortConfig, KafkaRecord,
};
use deltaring_core::{assert_view_invariant, frame_flags};
use deltaring_ring::DeterministicRingRuntime;

const KAFKA_IMAGE: &str = "apache/kafka:3.9.0";

// ================================================================================================
// Ephemeral In-Memory Apache Kafka 3.9.0 (KRaft) Broker Guard
// ================================================================================================

struct EphemeralKafkaBroker {
    container_id: String,
    host_port: u16,
}

impl EphemeralKafkaBroker {
    fn start() -> Self {
        // Reserve a free ephemeral loopback port so Kafka advertises the exact external port.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let host_port = listener.local_addr().unwrap().port();
        drop(listener);

        let port_map = format!("127.0.0.1:{host_port}:9092");
        let advertised = format!("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:{host_port}");

        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "--tmpfs",
                "/tmp/kraft-combined-logs:rw,size=256m,mode=1777",
                "-p",
                &port_map,
                "-e",
                "CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk",
                "-e",
                "KAFKA_NODE_ID=1",
                "-e",
                "KAFKA_PROCESS_ROLES=broker,controller",
                "-e",
                "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
                "-e",
                &advertised,
                "-e",
                "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e",
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                "-e",
                "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "-e",
                "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e",
                "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "-e",
                "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "-e",
                "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
                "-e",
                "KAFKA_LOG_DIRS=/tmp/kraft-combined-logs",
                "-e",
                "KAFKA_HEAP_OPTS=-Xmx256m -Xms128m",
                KAFKA_IMAGE,
            ])
            .output()
            .expect("docker run apache/kafka");
        assert!(
            out.status.success(),
            "docker run apache/kafka failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty());

        let guard = Self { container_id, host_port };
        guard.wait_ready(Duration::from_secs(45));
        guard
    }

    fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(mut client) = KafkaWireClient::connect(self.host_port) {
                if client.metadata_probe().is_ok() {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(400));
        }
        let logs = Command::new("docker")
            .args(["logs", "--tail", "40", &self.container_id])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).to_string() + &String::from_utf8_lossy(&o.stderr))
            .unwrap_or_default();
        panic!(
            "ephemeral Apache Kafka {} did not become ready on port {}:\n{logs}",
            self.container_id, self.host_port
        );
    }
}

impl Drop for EphemeralKafkaBroker {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.container_id])
            .output();
    }
}

// ================================================================================================
// Pure Safe Rust Kafka Wire Protocol Client (Metadata v0, CreateTopics v2, Produce v3, Fetch v4)
// ================================================================================================

fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
        }
    }
    !crc
}

fn push_varint_signed(out: &mut Vec<u8>, v: i64) {
    let mut zz = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let mut b = (zz & 0x7F) as u8;
        zz >>= 7;
        if zz != 0 {
            b |= 0x80;
            out.push(b);
        } else {
            out.push(b);
            break;
        }
    }
}

fn read_varint_signed(buf: &[u8], off: &mut usize) -> Result<i64, String> {
    let mut zz = 0u64;
    let mut shift = 0u32;
    loop {
        if *off >= buf.len() {
            return Err("truncated varint".into());
        }
        let b = buf[*off];
        *off += 1;
        zz |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err("varint overflow".into());
        }
    }
    Ok(((zz >> 1) as i64) ^ -((zz & 1) as i64))
}

fn push_kstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_i16(b: &[u8], off: &mut usize) -> i16 {
    let v = i16::from_be_bytes([b[*off], b[*off + 1]]);
    *off += 2;
    v
}
fn read_i32(b: &[u8], off: &mut usize) -> i32 {
    let v = i32::from_be_bytes([b[*off], b[*off + 1], b[*off + 2], b[*off + 3]]);
    *off += 4;
    v
}
fn read_i64(b: &[u8], off: &mut usize) -> i64 {
    let v = i64::from_be_bytes([
        b[*off], b[*off + 1], b[*off + 2], b[*off + 3], b[*off + 4], b[*off + 5], b[*off + 6], b[*off + 7],
    ]);
    *off += 8;
    v
}
fn read_kstr(b: &[u8], off: &mut usize) -> String {
    let len = read_i16(b, off);
    if len <= 0 {
        return String::new();
    }
    let s = String::from_utf8_lossy(&b[*off..*off + len as usize]).to_string();
    *off += len as usize;
    s
}

type ProduceItem<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, i64);

fn encode_record_batch_v2(base_ts: i64, items: &[ProduceItem<'_>]) -> Vec<u8> {
    let mut records_buf = Vec::new();
    let mut max_ts = base_ts;
    for (idx, (key, val, ts)) in items.iter().enumerate() {
        max_ts = max_ts.max(*ts);
        let mut rec = Vec::new();
        rec.push(0u8); // attributes
        push_varint_signed(&mut rec, ts - base_ts);
        push_varint_signed(&mut rec, idx as i64);
        match key {
            Some(k) => {
                push_varint_signed(&mut rec, k.len() as i64);
                rec.extend_from_slice(k);
            }
            None => push_varint_signed(&mut rec, -1),
        }
        match val {
            Some(v) => {
                push_varint_signed(&mut rec, v.len() as i64);
                rec.extend_from_slice(v);
            }
            None => push_varint_signed(&mut rec, -1),
        }
        push_varint_signed(&mut rec, 0); // headersCount
        push_varint_signed(&mut records_buf, rec.len() as i64);
        records_buf.extend_from_slice(&rec);
    }

    let mut crc_body = Vec::new();
    crc_body.extend_from_slice(&0i16.to_be_bytes()); // attributes (uncompressed, CreateTime)
    crc_body.extend_from_slice(&((items.len() - 1) as i32).to_be_bytes()); // lastOffsetDelta
    crc_body.extend_from_slice(&base_ts.to_be_bytes());
    crc_body.extend_from_slice(&max_ts.to_be_bytes());
    crc_body.extend_from_slice(&(-1i64).to_be_bytes()); // producerId
    crc_body.extend_from_slice(&(-1i16).to_be_bytes()); // producerEpoch
    crc_body.extend_from_slice(&(-1i32).to_be_bytes()); // baseSequence
    crc_body.extend_from_slice(&(items.len() as i32).to_be_bytes());
    crc_body.extend_from_slice(&records_buf);

    let checksum = crc32c(&crc_body);
    let batch_len = (4 + 1 + 4 + crc_body.len()) as i32;

    let mut out = Vec::with_capacity(12 + batch_len as usize);
    out.extend_from_slice(&0i64.to_be_bytes()); // baseOffset
    out.extend_from_slice(&batch_len.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes()); // partitionLeaderEpoch
    out.push(2u8); // magic = 2
    out.extend_from_slice(&checksum.to_be_bytes());
    out.extend_from_slice(&crc_body);
    out
}

fn decode_record_batches_v2(topic: &str, partition: i32, raw: &[u8]) -> Result<Vec<KafkaRecord>, String> {
    let mut out = Vec::new();
    let mut off = 0usize;
    while off + 12 <= raw.len() {
        let base_offset = read_i64(raw, &mut off);
        let batch_len = read_i32(raw, &mut off) as usize;
        if off + batch_len > raw.len() {
            break;
        }
        let batch_end = off + batch_len;
        let _leader_epoch = read_i32(raw, &mut off);
        let magic = raw[off];
        off += 1;
        if magic != 2 {
            return Err(format!("expected RecordBatch magic=2, got {magic}"));
        }
        let _crc = read_i32(raw, &mut off);
        let _attrs = read_i16(raw, &mut off);
        let _last_offset_delta = read_i32(raw, &mut off);
        let base_ts = read_i64(raw, &mut off);
        let _max_ts = read_i64(raw, &mut off);
        let _prod_id = read_i64(raw, &mut off);
        let _prod_epoch = read_i16(raw, &mut off);
        let _base_seq = read_i32(raw, &mut off);
        let rec_count = read_i32(raw, &mut off);

        for _ in 0..rec_count {
            let rec_len = read_varint_signed(raw, &mut off)? as usize;
            let rec_end = off + rec_len;
            let _rec_attrs = raw[off];
            off += 1;
            let ts_delta = read_varint_signed(raw, &mut off)?;
            let off_delta = read_varint_signed(raw, &mut off)?;
            let key_len = read_varint_signed(raw, &mut off)?;
            let key = if key_len < 0 {
                None
            } else {
                let k = raw[off..off + key_len as usize].to_vec();
                off += key_len as usize;
                Some(k)
            };
            let val_len = read_varint_signed(raw, &mut off)?;
            let value = if val_len < 0 {
                None
            } else {
                Some(raw[off..off + val_len as usize].to_vec())
            };
            off = rec_end;
            out.push(KafkaRecord {
                topic: topic.to_string(),
                partition,
                offset: base_offset + off_delta,
                timestamp_ms: base_ts + ts_delta,
                key,
                value,
            });
        }
        off = batch_end;
    }
    Ok(out)
}

struct KafkaWireClient {
    stream: TcpStream,
    corr_id: i32,
}

impl KafkaWireClient {
    fn connect(port: u16) -> Result<Self, String> {
        let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
            .map_err(|e| format!("connect: {e}"))?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
        Ok(Self { stream, corr_id: 1 })
    }

    fn send_and_recv(&mut self, api_key: i16, api_version: i16, payload: &[u8]) -> Result<Vec<u8>, String> {
        let cid = self.corr_id;
        self.corr_id += 1;
        let mut req = Vec::with_capacity(16 + payload.len());
        req.extend_from_slice(&api_key.to_be_bytes());
        req.extend_from_slice(&api_version.to_be_bytes());
        req.extend_from_slice(&cid.to_be_bytes());
        push_kstr(&mut req, "deltaring-real-test");
        req.extend_from_slice(payload);

        let mut framed = Vec::with_capacity(4 + req.len());
        framed.extend_from_slice(&(req.len() as i32).to_be_bytes());
        framed.extend_from_slice(&req);
        self.stream.write_all(&framed).and_then(|()| self.stream.flush()).map_err(|e| e.to_string())?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).map_err(|e| e.to_string())?;
        let resp_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp = vec![0u8; resp_len];
        self.stream.read_exact(&mut resp).map_err(|e| e.to_string())?;
        let got_cid = i32::from_be_bytes([resp[0], resp[1], resp[2], resp[3]]);
        if got_cid != cid {
            return Err(format!("correlation id mismatch: expected {cid}, got {got_cid}"));
        }
        Ok(resp[4..].to_vec())
    }

    fn metadata_probe(&mut self) -> Result<(), String> {
        let mut body = Vec::new();
        body.extend_from_slice(&0i32.to_be_bytes());
        let resp = self.send_and_recv(3, 0, &body)?;
        let mut off = 0;
        let brokers = read_i32(&resp, &mut off);
        if brokers >= 1 {
            Ok(())
        } else {
            Err("no brokers yet".into())
        }
    }

    fn create_topic(&mut self, name: &str, partitions: i32) -> Result<(), String> {
        let mut body = Vec::new();
        body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        push_kstr(&mut body, name);
        body.extend_from_slice(&partitions.to_be_bytes());
        body.extend_from_slice(&1i16.to_be_bytes()); // replication_factor = 1
        body.extend_from_slice(&0i32.to_be_bytes()); // replica_assignment = []
        body.extend_from_slice(&0i32.to_be_bytes()); // configs = []
        body.extend_from_slice(&5_000i32.to_be_bytes()); // timeout_ms
        body.push(0u8); // validate_only = false (CreateTopics v2)
        let resp = self.send_and_recv(19, 2, &body)?;
        let mut off = 0;
        let _throttle_ms = read_i32(&resp, &mut off);
        let n = read_i32(&resp, &mut off);
        assert_eq!(n, 1);
        let _t = read_kstr(&resp, &mut off);
        let err_code = read_i16(&resp, &mut off);
        let msg_len = read_i16(&resp, &mut off);
        if msg_len > 0 {
            off += msg_len as usize;
        }
        let _ = off;
        if err_code == 0 || err_code == 36 {
            Ok(())
        } else {
            Err(format!("CreateTopics err={err_code}"))
        }
    }

    fn produce(
        &mut self,
        topic: &str,
        partition: i32,
        base_ts: i64,
        items: &[ProduceItem<'_>],
    ) -> Result<i64, String> {
        let batch_bytes = encode_record_batch_v2(base_ts, items);
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i16).to_be_bytes()); // transactional_id = NULL
        body.extend_from_slice(&(-1i16).to_be_bytes()); // acks = all
        body.extend_from_slice(&5_000i32.to_be_bytes()); // timeout_ms
        body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        push_kstr(&mut body, topic);
        body.extend_from_slice(&1i32.to_be_bytes()); // 1 partition
        body.extend_from_slice(&partition.to_be_bytes());
        body.extend_from_slice(&(batch_bytes.len() as i32).to_be_bytes());
        body.extend_from_slice(&batch_bytes);

        let resp = self.send_and_recv(0, 3, &body)?;
        let mut off = 0;
        let _t_cnt = read_i32(&resp, &mut off);
        let _t_name = read_kstr(&resp, &mut off);
        let _p_cnt = read_i32(&resp, &mut off);
        let _p_idx = read_i32(&resp, &mut off);
        let err_code = read_i16(&resp, &mut off);
        let base_offset = read_i64(&resp, &mut off);
        if err_code != 0 {
            return Err(format!("Produce error_code={err_code}"));
        }
        Ok(base_offset)
    }

    fn fetch(&mut self, topic: &str, partition: i32, fetch_offset: i64) -> Result<Vec<KafkaRecord>, String> {
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
        body.extend_from_slice(&500i32.to_be_bytes()); // max_wait_ms
        body.extend_from_slice(&1i32.to_be_bytes()); // min_bytes
        body.extend_from_slice(&1_048_576i32.to_be_bytes()); // max_bytes
        body.push(0u8); // isolation_level = READ_UNCOMMITTED
        body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
        push_kstr(&mut body, topic);
        body.extend_from_slice(&1i32.to_be_bytes()); // 1 partition
        body.extend_from_slice(&partition.to_be_bytes());
        body.extend_from_slice(&fetch_offset.to_be_bytes());
        body.extend_from_slice(&1_048_576i32.to_be_bytes()); // partition_max_bytes

        let resp = self.send_and_recv(1, 4, &body)?;
        let mut off = 0;
        let _throttle = read_i32(&resp, &mut off);
        let _t_cnt = read_i32(&resp, &mut off);
        let _t_name = read_kstr(&resp, &mut off);
        let _p_cnt = read_i32(&resp, &mut off);
        let _p_idx = read_i32(&resp, &mut off);
        let err_code = read_i16(&resp, &mut off);
        if err_code != 0 {
            return Err(format!("Fetch error_code={err_code}"));
        }
        let _hwm = read_i64(&resp, &mut off);
        let _lso = read_i64(&resp, &mut off);
        let aborted_cnt = read_i32(&resp, &mut off);
        if aborted_cnt > 0 {
            off += (aborted_cnt as usize) * 16;
        }
        let rec_len = read_i32(&resp, &mut off);
        if rec_len <= 0 {
            return Ok(Vec::new());
        }
        let raw_batches = &resp[off..off + rec_len as usize];
        decode_record_batches_v2(topic, partition, raw_batches)
    }
}

// ================================================================================================
// Real Apache Kafka 3.9.0 -> KafkaPartitionIngestor -> DeterministicRingRuntime E2E Test
// ================================================================================================

#[test]
#[ignore = "requires local Docker daemon with apache/kafka:3.9.0"]
fn real_apache_kafka_broker_produce_fetch_dlq_iron_ledger_and_crash_replay() {
    let broker = EphemeralKafkaBroker::start();
    let mut wire = KafkaWireClient::connect(broker.host_port).expect("connect apache kafka");

    // 1. Create a real 2-partition Kafka topic on live Apache Kafka 3.9.0 KRaft broker.
    wire.create_topic("deltaring_orders", 2).expect("create_topic");
    let mut base_p0 = None;
    for _ in 0..25 {
        match wire.produce(
            "deltaring_orders",
            0,
            1_700_000_001_000,
            &[
                (Some(b"ord-0".as_slice()), Some(b"{\"px\":100.5}".as_slice()), 1_700_000_001_000),
                (None, Some(b"{\"px\":0.0,\"bad\":\"null_key\"}".as_slice()), 1_700_000_001_100),
            ],
        ) {
            Ok(off) => {
                base_p0 = Some(off);
                break;
            }
            Err(_) => thread::sleep(Duration::from_millis(250)),
        }
    }
    assert_eq!(base_p0, Some(0), "first message on fresh partition 0 must land at real offset 0");

    let base_p1 = wire
        .produce(
            "deltaring_orders",
            1,
            1_700_000_001_200,
            &[(Some(b"ord-1".as_slice()), Some(b"{\"px\":250.25}".as_slice()), 1_700_000_001_200)],
        )
        .expect("produce p1");
    assert_eq!(base_p1, 0);

    // 2. Fetch real RecordBatch v2 frames from both partitions and feed into KafkaPartitionIngestor.
    let p0_recs = wire.fetch("deltaring_orders", 0, 0).expect("fetch p0");
    let p1_recs = wire.fetch("deltaring_orders", 1, 0).expect("fetch p1");
    assert_eq!(p0_recs.len(), 2);
    assert_eq!(p0_recs[0].offset, 0);
    assert_eq!(p0_recs[1].offset, 1);
    assert_eq!(p0_recs[1].key, None);
    assert_eq!(p1_recs.len(), 1);

    let cfg = KafkaPortConfig {
        pipeline_id: 88,
        table_id: 7,
        schema_ver: 1,
        vnode_count: 8,
        require_non_null_key: true,
        initial_epoch_id: 1,
    };
    let mut ing = KafkaPartitionIngestor::new(cfg.clone(), KafkaPartitionCursor::default()).expect("ing");
    let mut rt = DeterministicRingRuntime::new(None, vec![], None);

    let mut all_recs = Vec::new();
    all_recs.extend(p0_recs);
    all_recs.extend(p1_recs);
    let frames = ing.ingest_records(&all_recs).expect("ingest epoch 1");
    for f in frames {
        assert_view_invariant(&f.payload).expect("Utf8View/BinaryView invariant");
        rt.step_frame(f).expect("ring step");
    }
    let barrier = ing.emit_epoch_barrier(None);
    assert_eq!(barrier.envelope.flags, frame_flags::BROADCAST_VNODE);
    rt.step_frame(barrier).expect("barrier");

    // Verify Four Iron Ledgers balanced: 3 source = 2 valid + 1 NULL-key DLQ!
    let ledger = rt.sealed_ledgers()[0];
    ledger.verify().expect("iron ledger must balance");
    assert_eq!(ledger.source_rows, 3);
    assert_eq!(ledger.sink_committed_rows, 2);
    assert_eq!(ledger.aux_dlq_rows, 1);

    assert_eq!(ing.confirm_epoch_durable(), Some(1));
    assert_eq!(ing.cursor().confirmed_offset("deltaring_orders", 0), Some(1));
    assert_eq!(ing.cursor().confirmed_offset("deltaring_orders", 1), Some(0));

    // 3. Produce new live records to partition 0 while consumer is "crashed", then restart from
    //    persisted JSON cursor and re-fetch from offset 0 -> proves exact dedup + zero loss!
    let next_off = wire
        .produce(
            "deltaring_orders",
            0,
            1_700_000_002_000,
            &[(Some(b"ord-2".as_slice()), Some(b"{\"px\":310.75}".as_slice()), 1_700_000_002_000)],
        )
        .expect("produce post-crash");
    assert_eq!(next_off, 2);

    let cursor_json = serde_json::to_string(ing.cursor()).expect("serialize cursor");
    let restored: KafkaPartitionCursor = serde_json::from_str(&cursor_json).expect("deserialize cursor");
    let mut restarted = KafkaPartitionIngestor::new(cfg, restored).expect("restarted ing");

    let replay_p0 = wire.fetch("deltaring_orders", 0, 0).expect("replay fetch p0");
    assert_eq!(replay_p0.len(), 3, "broker holds offsets 0, 1, 2");
    let post_frames = restarted.ingest_records(&replay_p0).expect("post-crash ingest");
    assert_eq!(restarted.skipped_replay_records(), 2, "must skip already-confirmed offsets 0 and 1");
    assert_eq!(restarted.ingested_records(), 1, "must ingest only new offset 2");
    assert_eq!(post_frames.iter().map(|f| f.num_rows()).sum::<usize>(), 1);
}
