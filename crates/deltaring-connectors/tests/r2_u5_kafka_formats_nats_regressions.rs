//! Round-2 Unit `R2-U5-kafka-formats-nats` Regression & Invariant Test Suite.
//!
//! Covers all 6 findings in `R2-U5`:
//! - `R2C-5`: NATS gap-safe `order_key_be = [effective_resume_seq | same_wm_sub_seq]`,
//!   crash/restart out-of-order ACK progress via server `ack_floor_consumer_seq`, and
//!   filtered-subject `consumer_seq` contiguity.
//! - `C-P1-6b`: Kafka fresh `start_offset = Latest` seeds idle partitions into `emitted_cursor`
//!   so restart never rewinds idle partitions to `Earliest (0)`.
//! - `C-P1-7`: Kafka `read_split` bounded empty-Fetch retry + fail-closed `Transport`, and
//!   leader-grouped multi-partition `fetch_v10_multi` (1 RPC per broker per round).
//! - `C-P1-8`: Proto3 implicit scalar defaults vs explicit presence (`proto2`/`proto3_optional`/
//!   `oneof`/`Message`), `repeated` consistent `Utf8View` JSON array + DLQ on bad target,
//!   lexically scoped nested enums, derived identifier sanitization, and Avro narrow/unsigned ints.
//! - `C-P1-9`: JSONL trailing `\n` / pretty JSON / multi-line partial DLQ / all-blank DLQ,
//!   CSV blank DLQ, Kafka tombstones (`KEY_ONLY_DELETES` vs `MalformedPayload` DLQ), and
//!   bounded SR cache (`1_024`) + bad-ID (`0` / `> i32::MAX`) 0-HTTP fast-reject + `32`/batch cap.
//! - `C-P1-10a`: NATS Sink epoch-scoped `Nats-Msg-Id`, multi-chunk retry `physical_rows_written`,
//!   and `JetStreamClient` transparent dead-socket `reconnect()`.

#![cfg(all(feature = "kafka", feature = "formats", feature = "nats"))]
#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    Array, BooleanArray, Int16Array, Int64Array, Int8Array, RecordBatch, StringViewArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, ColumnSpec, ConnectorError, KafkaStartOffset, MultiplexedCdcStream, NatsAuthMode,
    NatsSinkConfig, NatsSourceConfig, OpaqueCursor, RowKind, SchemaRegistryAuthMode,
    SchemaRegistryConfig, SchemaRegistrySubjectStrategy, SchemaRegistryType, SinkWriteOp,
    SplitReader, StreamFormatConfig, TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::formats::proto_text::{
    compile_proto_text_to_codec, compile_proto_text_to_descriptor, derive_proto_schema_from_arrow,
};
use deltaring_connectors::formats::sr_codec::write_wire_header;
use deltaring_connectors::formats::{
    AvroWireCodec, CsvCodec, JsonlCodec, ProtobufCodec, SchemaRegistryClient, SchemaRegistryCodec,
    StreamFormatCodec,
};
use deltaring_connectors::kafka::{
    encode_record_batch_v2, KafkaBatchSource, KafkaClusterConfig, KafkaCompression,
    KafkaMultiplexedCdcStream, KafkaSourceRuntimeConfig, ProduceItem, RecordBatchEncodeMeta,
};
use deltaring_connectors::nats::{
    parse_js_ack_reply, JetStreamClient, NatsConnectOptions, NatsJetStreamCursor,
    NatsJetStreamSink, NatsJetStreamSource,
};
use deltaring_core::{frame_flags, DlqErrorCode};
use prost::Message as _;
use prost_types::FileDescriptorSet;
use serde_json::json;

// ===========================================================================
// Helpers: Minimal Kafka & NATS Mock Wire Servers
// ===========================================================================

fn push_kstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn push_kbytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
    out.extend_from_slice(b);
}

fn write_kafka_frame(s: &mut TcpStream, corr_id: i32, body: &[u8]) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(body);
    s.write_all(&frame)?;
    s.flush()
}

fn encode_meta(port: i32, topic: &str, parts: &[i32]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    push_kstr(&mut b, "127.0.0.1");
    b.extend_from_slice(&port.to_be_bytes());
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i16.to_be_bytes());
    push_kstr(&mut b, topic);
    b.push(0);
    b.extend_from_slice(&(parts.len() as i32).to_be_bytes());
    for &p in parts {
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&p.to_be_bytes());
        b.extend_from_slice(&1i32.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
    }
    b
}

fn build_rb_v2(base_off: i64, items: &[ProduceItem<'_>]) -> Vec<u8> {
    let mut raw = encode_record_batch_v2(
        1000,
        items,
        &RecordBatchEncodeMeta {
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            is_transactional: false,
            compression: KafkaCompression::None,
        },
    )
    .unwrap();
    raw[0..8].copy_from_slice(&base_off.to_be_bytes());
    raw
}

// ===========================================================================
// R2C-5: NATS Gap-Safe order_key_be, Crash-Safe consumer_seq & Filtered Gaps
// ===========================================================================

#[derive(Default)]
struct R2NatsState {
    stream_last_seq: u64,
    delivered_sseq: u64,
    delivered_cseq: u64,
    ack_floor_sseq: u64,
    ack_floor_cseq: u64,
    pending_cseqs: BTreeSet<u64>,
    acked_pairs: HashMap<u64, u64>, // cseq -> sseq
    pulls: VecDeque<Vec<(u64, u64, Vec<u8>)>>, // (sseq, cseq, payload)
    acks: Vec<String>,
    published_ids: Vec<String>,
    pub_dedup: HashMap<String, u64>,
    pub_seq: u64,
    fail_pub_chunk_at_msg_idx: Option<usize>,
    pub_seen_msgs: usize,
    drop_next_stream_info: bool,
    drop_next_consumer_info: bool,
    drop_next_pull: bool,
    drop_next_pub: bool,
    connects: usize,
}

impl R2NatsState {
    fn recompute_ack_floor(&mut self) {
        match self.pending_cseqs.first().copied() {
            Some(min_p) => {
                if let Some((&c, &s)) = self
                    .acked_pairs
                    .iter()
                    .filter(|(&c, _)| c < min_p)
                    .max_by_key(|(&c, _)| c)
                {
                    self.ack_floor_cseq = self.ack_floor_cseq.max(c).min(min_p.saturating_sub(1));
                    self.ack_floor_sseq = self.ack_floor_sseq.max(s);
                }
            }
            None => {
                if let Some((&c, &s)) = self.acked_pairs.iter().max_by_key(|(&c, _)| c) {
                    self.ack_floor_cseq = self.ack_floor_cseq.max(c);
                    self.ack_floor_sseq = self.ack_floor_sseq.max(s);
                }
            }
        }
    }
}

struct R2NatsServer {
    addr: String,
    state: Arc<Mutex<R2NatsState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for R2NatsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(&self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn start_r2_nats_server(state: R2NatsState) -> R2NatsServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();
    let state = Arc::new(Mutex::new(state));
    let stop = Arc::new(AtomicBool::new(false));
    let (st_c, stop_c) = (Arc::clone(&state), Arc::clone(&stop));
    let handle = thread::spawn(move || {
        let mut workers = Vec::new();
        while !stop_c.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let st = Arc::clone(&st_c);
                    workers.push(thread::spawn(move || {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = s.write_all(b"INFO {\"server_id\":\"R2\",\"version\":\"2.10.20\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":true}\r\n");
                        let _ = s.flush();
                        st.lock().unwrap().connects += 1;
                        let mut subs = HashMap::<u64, String>::new();
                        loop {
                            let mut buf = Vec::new();
                            let mut b = [0u8; 1];
                            let mut ok = true;
                            while !buf.ends_with(b"\r\n") {
                                if s.read(&mut b).unwrap_or(0) == 0 {
                                    ok = false;
                                    break;
                                }
                                buf.push(b[0]);
                            }
                            if !ok {
                                break;
                            }
                            buf.truncate(buf.len() - 2);
                            let line = String::from_utf8_lossy(&buf).trim().to_string();
                            if line.eq_ignore_ascii_case("PING") {
                                let _ = s.write_all(b"PONG\r\n");
                                let _ = s.flush();
                                continue;
                            }
                            if let Some(rest) = line.strip_prefix("SUB ") {
                                let p: Vec<&str> = rest.split_whitespace().collect();
                                if let [subj, sid] = p.as_slice() {
                                    if let Ok(id) = sid.parse::<u64>() {
                                        subs.insert(id, (*subj).into());
                                    }
                                }
                                continue;
                            }
                            if let Some(rest) = line.strip_prefix("HPUB ") {
                                let p: Vec<&str> = rest.split_whitespace().collect();
                                let (_subj, rep, hl, tl) = match p.as_slice() {
                                    [su, h, t] => (*su, None, h.parse::<usize>().unwrap_or(0), t.parse::<usize>().unwrap_or(0)),
                                    [su, r, h, t] => (*su, Some(*r), h.parse::<usize>().unwrap_or(0), t.parse::<usize>().unwrap_or(0)),
                                    _ => break,
                                };
                                let mut body = vec![0u8; tl + 2];
                                if s.read_exact(&mut body).is_err() {
                                    break;
                                }
                                let hdr_str = String::from_utf8_lossy(&body[..hl]).into_owned();
                                let msg_id = hdr_str.lines().find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.trim().eq_ignore_ascii_case("Nats-Msg-Id").then(|| v.trim().to_string())
                                });
                                let mut g = st.lock().unwrap();
                                if g.drop_next_pub {
                                    g.drop_next_pub = false;
                                    break;
                                }
                                let idx = g.pub_seen_msgs;
                                g.pub_seen_msgs += 1;
                                if g.fail_pub_chunk_at_msg_idx == Some(idx) {
                                    g.fail_pub_chunk_at_msg_idx = None;
                                    // Fail chunk 1 cleanly without storing the remaining pipelined HPUBs in this chunk.
                                    if let Some(rep_s) = rep {
                                        if let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep_s).then_some(k)) {
                                            let err_resp = r#"{"error":{"code":500,"err_code":10001,"description":"injected chunk error"}}"#;
                                            let _ = s.write_all(format!("MSG {rep_s} {sid} {}\r\n{err_resp}\r\n", err_resp.len()).as_bytes());
                                            let _ = s.flush();
                                        }
                                    }
                                    break;
                                }
                                if let Some(ref mid) = msg_id {
                                    g.published_ids.push(mid.clone());
                                }
                                let (seq, dup) = if let Some(ref mid) = msg_id {
                                    if let Some(&orig) = g.pub_dedup.get(mid) {
                                        (orig, true)
                                    } else {
                                        g.pub_seq += 1;
                                        let ns = g.pub_seq;
                                        g.pub_dedup.insert(mid.clone(), ns);
                                        (ns, false)
                                    }
                                } else {
                                    g.pub_seq += 1;
                                    (g.pub_seq, false)
                                };
                                if let Some(rep_s) = rep {
                                    if let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep_s).then_some(k)) {
                                        let ack = json!({"stream":"S","seq":seq,"duplicate":dup}).to_string();
                                        let _ = s.write_all(format!("MSG {rep_s} {sid} {}\r\n{ack}\r\n", ack.len()).as_bytes());
                                        let _ = s.flush();
                                    }
                                }
                                continue;
                            }
                            if let Some(rest) = line.strip_prefix("PUB ") {
                                let p: Vec<&str> = rest.split_whitespace().collect();
                                let (subj, rep, len) = match p.as_slice() {
                                    [su, l] => (*su, None, l.parse::<usize>().unwrap_or(0)),
                                    [su, r, l] => (*su, Some(*r), l.parse::<usize>().unwrap_or(0)),
                                    _ => break,
                                };
                                let mut body = vec![0u8; len + 2];
                                if s.read_exact(&mut body).is_err() {
                                    break;
                                }
                                let pl = &body[..len];
                                if subj.starts_with("$JS.ACK.") {
                                    let mut g = st.lock().unwrap();
                                    if pl == b"+ACK" {
                                        g.acks.push(subj.to_string());
                                        if let Some(m) = parse_js_ack_reply(subj) {
                                            g.pending_cseqs.remove(&m.consumer_seq);
                                            g.acked_pairs.insert(m.consumer_seq, m.stream_seq);
                                            g.recompute_ack_floor();
                                        }
                                    }
                                    continue;
                                }
                                let Some(rep_subj) = rep else { continue };
                                let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep_subj).then_some(k)) else { continue };
                                if subj.starts_with("$JS.API.STREAM.INFO.") {
                                    let mut g = st.lock().unwrap();
                                    if g.drop_next_stream_info {
                                        g.drop_next_stream_info = false;
                                        break;
                                    }
                                    let last = g.stream_last_seq;
                                    let resp = json!({
                                        "config": { "name": "S", "subjects": ["s.>"] },
                                        "state": { "messages": last, "first_seq": 1, "last_seq": last }
                                    })
                                    .to_string();
                                    let _ = s.write_all(format!("MSG {rep_subj} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                                } else if subj.starts_with("$JS.API.CONSUMER.INFO.") {
                                    let mut g = st.lock().unwrap();
                                    if g.drop_next_consumer_info {
                                        g.drop_next_consumer_info = false;
                                        break;
                                    }
                                    let resp = json!({
                                        "stream_name": "S", "name": "C",
                                        "config": { "durable_name": "C", "ack_policy": "explicit", "filter_subject": "s.v1" },
                                        "delivered": { "stream_seq": g.delivered_sseq, "consumer_seq": g.delivered_cseq },
                                        "ack_floor": { "stream_seq": g.ack_floor_sseq, "consumer_seq": g.ack_floor_cseq },
                                        "num_pending": 0
                                    })
                                    .to_string();
                                    let _ = s.write_all(format!("MSG {rep_subj} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                                } else if subj.starts_with("$JS.API.CONSUMER.MSG.NEXT.") {
                                    let batch_opt = {
                                        let mut g = st.lock().unwrap();
                                        if g.drop_next_pull {
                                            g.drop_next_pull = false;
                                            break;
                                        }
                                        let b = g.pulls.pop_front();
                                        if let Some(ref items) = b {
                                            for &(sseq, cseq, _) in items {
                                                g.delivered_sseq = g.delivered_sseq.max(sseq);
                                                g.delivered_cseq = g.delivered_cseq.max(cseq);
                                                if !g.acked_pairs.contains_key(&cseq) {
                                                    g.pending_cseqs.insert(cseq);
                                                }
                                            }
                                        }
                                        b
                                    };
                                    if let Some(items) = batch_opt {
                                        for (sseq, cseq, payload) in items {
                                            let ack = format!("$JS.ACK.S.C.1.{sseq}.{cseq}.1700000000000000000.0");
                                            let head = format!("MSG s.v1 {sid} {ack} {}\r\n", payload.len());
                                            let _ = s.write_all(head.as_bytes());
                                            let _ = s.write_all(&payload);
                                            let _ = s.write_all(b"\r\n");
                                        }
                                    }
                                    let hdr = "NATS/1.0 408 Request Timeout\r\n\r\n";
                                    let _ = s.write_all(format!("HMSG {rep_subj} {sid} {} {}\r\n{hdr}\r\n", hdr.len(), hdr.len()).as_bytes());
                                }
                                let _ = s.flush();
                            }
                        }
                    }));
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
        for w in workers {
            let _ = w.join();
        }
    });
    R2NatsServer { addr, state, stop, handle: Some(handle) }
}

fn nats_src_cfg(addr: &str) -> NatsSourceConfig {
    NatsSourceConfig {
        servers: vec![addr.to_string()],
        stream: "S".into(),
        subject: "s.v1".into(),
        durable_consumer: "C".into(),
        auth_mode: NatsAuthMode::None,
        user: None,
        password: None,
        token: None,
        namespace: "nats".into(),
        table: Some("S".into()),
        pk_columns: vec!["id".into()],
        format: StreamFormatConfig::Jsonl { columns: vec![ColumnSpec::new("id", "i64", false)] },
        batch_size: 10,
        ack_wait_ms: 5_000,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    }
}

fn drain_commit(cdc: &mut deltaring_connectors::nats::NatsJetStreamCdcStream) -> OpaqueCursor {
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Data { .. })));
    match cdc.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit, got {other:?}"),
    }
}

#[test]
fn r2c_5_nats_gap_safe_fence_crash_restart_ack_floor_and_filtered_subject_cseq() {
    // (a) -NAK [51,52] + Pull [53,54]: order_key [50,1] < fence [54,0],
    //     then redeliver [51,52] -> [54,0] >= fence [54,0]!
    let mut st = R2NatsState {
        stream_last_seq: 54,
        delivered_sseq: 50,
        delivered_cseq: 50,
        ack_floor_sseq: 50,
        ack_floor_cseq: 50,
        ..Default::default()
    };
    st.acked_pairs.insert(50, 50);
    st.pulls.push_back(vec![
        (53, 53, br#"{"id":53}"#.to_vec()),
        (54, 54, br#"{"id":54}"#.to_vec()),
    ]);
    st.pulls.push_back(vec![
        (51, 51, br#"{"id":51}"#.to_vec()),
        (52, 52, br#"{"id":52}"#.to_vec()),
    ]);
    let srv = start_r2_nats_server(st);
    let resume50 = NatsJetStreamCursor::new("S", 50).to_opaque().unwrap();
    let cfg = nats_src_cfg(&srv.addr);
    let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], Some(&resume50), Duration::from_millis(50)).unwrap();

    let fence = cdc.fence_cursor().unwrap().cursor().clone();
    let cur_53_54 = drain_commit(&mut cdc);
    assert_eq!(
        cur_53_54.compare_monotonic(&fence),
        Some(std::cmp::Ordering::Less),
        "gapped [53,54] order_key [50,1] MUST remain strictly < fence [54,0]!"
    );

    let cur_51_52 = drain_commit(&mut cdc);
    assert!(
        matches!(
            cur_51_52.compare_monotonic(&fence),
            Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Greater)
        ),
        "once [51,52] fills the gap, [54,0] MUST satisfy fence [54,0]!"
    );

    // (b) Crash/restart AFTER [53,54] was ACKed on server -> post-restart redelivery & ACK of [51,52]
    //     MUST jump committed_watermark & committed_consumer_seq to 54 via server ack_floor!
    let mut st_b = R2NatsState {
        stream_last_seq: 54,
        delivered_sseq: 54,
        delivered_cseq: 54,
        ack_floor_sseq: 50,
        ack_floor_cseq: 50,
        ..Default::default()
    };
    st_b.acked_pairs.insert(50, 50);
    st_b.acked_pairs.insert(53, 53);
    st_b.acked_pairs.insert(54, 54);
    st_b.pending_cseqs.insert(51);
    st_b.pending_cseqs.insert(52);
    st_b.pulls.push_back(vec![
        (51, 51, br#"{"id":51}"#.to_vec()),
        (52, 52, br#"{"id":52}"#.to_vec()),
    ]);
    let srv_b = start_r2_nats_server(st_b);
    let cfg_b = nats_src_cfg(&srv_b.addr);
    let mut cdc_b = NatsJetStreamSource::open_cdc_stream(&cfg_b, 1, &[], Some(&cur_53_54), Duration::from_millis(50)).unwrap();
    assert_eq!(cdc_b.acked_seq(), 50);
    assert_eq!(cdc_b.acked_consumer_seq(), 50);
    let cur_post_crash = drain_commit(&mut cdc_b);
    cdc_b.ack_cursor(&cur_post_crash).unwrap();
    assert_eq!(cdc_b.acked_seq(), 54, "post-crash ACK of [51,52] must jump committed_watermark to server ack_floor 54");
    assert_eq!(cdc_b.acked_consumer_seq(), 54, "post-crash ACK of [51,52] must jump committed_consumer_seq to 54");
    assert_eq!(cdc_b.seen_committed_len(), 0);

    // (c) Filtered subject: stream seqs 1 and 3 map to contiguous consumer_seqs 1 and 2!
    let mut st_f = R2NatsState { stream_last_seq: 3, ..Default::default() };
    st_f.pulls.push_back(vec![
        (1, 1, br#"{"id":1}"#.to_vec()),
        (3, 2, br#"{"id":3}"#.to_vec()),
    ]);
    let srv_f = start_r2_nats_server(st_f);
    let cfg_f = nats_src_cfg(&srv_f.addr);
    let mut cdc_f = NatsJetStreamSource::open_cdc_stream(&cfg_f, 1, &[], None, Duration::from_millis(50)).unwrap();
    let cur_f = drain_commit(&mut cdc_f);
    let parsed_f = NatsJetStreamCursor::from_opaque(&cur_f, "S").unwrap();
    assert_eq!(parsed_f.safe_resume_seq, Some(3), "filtered-subject contiguous cseq (1,2) must advance directly to sseq=3");
    assert_eq!(parsed_f.same_wm_sub_seq, 0);
}

// ===========================================================================
// C-P1-6b & C-P1-7: Kafka Idle Latest Seed, Empty Fetch Retry & Multi-Fetch
// ===========================================================================

#[test]
fn c_p1_6b_kafka_latest_seeds_idle_partitions_and_c_p1_7_multi_fetch_and_empty_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let fetch_rpc_count = Arc::new(AtomicUsize::new(0));
    let fetched_part_counts: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let requested_offsets: Arc<Mutex<Vec<(i32, i64)>>> = Arc::new(Mutex::new(Vec::new()));
    let empty_fetches_remaining = Arc::new(AtomicUsize::new(2)); // 2 transient empty fetches, then real batch!
    let permanent_empty = Arc::new(AtomicBool::new(false));

    let p0_batch = build_rb_v2(100, &[(Some(b"100"), Some(br#"{"id":100}"#), 1000)]);
    let p2_batch = build_rb_v2(0, &[(Some(b"200"), Some(br#"{"id":200}"#), 1001)]);
    let split_batch = build_rb_v2(0, &[
        (Some(b"1"), Some(br#"{"id":1}"#), 1000),
        (Some(b"2"), Some(br#"{"id":2}"#), 1001),
    ]);

    let (stop_bg, rpc_bg, fpc_bg, req_bg, emp_bg, perm_bg) = (
        Arc::clone(&stop),
        Arc::clone(&fetch_rpc_count),
        Arc::clone(&fetched_part_counts),
        Arc::clone(&requested_offsets),
        Arc::clone(&empty_fetches_remaining),
        Arc::clone(&permanent_empty),
    );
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
                let mut lb = [0u8; 4];
                if s.read_exact(&mut lb).is_err() { break; }
                let mut req = vec![0u8; i32::from_be_bytes(lb) as usize];
                if s.read_exact(&mut req).is_err() { break; }
                let api_key = i16::from_be_bytes([req[0], req[1]]);
                let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                let body = match api_key {
                    3 => encode_meta(port, "t_multi", &[0, 1, 2, 3]),
                    2 => {
                        let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                        let mut off = 10 + cid_len + 9;
                        let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                        off += 2 + tlen;
                        let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
                        off += 4;
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "t_multi");
                        b.extend_from_slice(&(pcnt as i32).to_be_bytes());
                        for _ in 0..pcnt {
                            let pid = i32::from_be_bytes(req[off..off + 4].try_into().unwrap());
                            let ts = i64::from_be_bytes(req[off + 4..off + 12].try_into().unwrap());
                            off += 12;
                            let ret_off: i64 = if ts == -1 {
                                match pid { 0 => 100, 1 => 50, 2 => 2, _ => 0 }
                            } else {
                                0
                            };
                            b.extend_from_slice(&pid.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&(-1i64).to_be_bytes());
                            b.extend_from_slice(&ret_off.to_be_bytes());
                        }
                        b
                    }
                    1 => {
                        rpc_bg.fetch_add(1, Ordering::AcqRel);
                        let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                        let mut off = 10 + cid_len + 29;
                        let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                        off += 2 + tlen;
                        let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
                        off += 4;
                        fpc_bg.lock().unwrap().push(pcnt);
                        let mut parts = Vec::with_capacity(pcnt);
                        for _ in 0..pcnt {
                            let pid = i32::from_be_bytes(req[off..off + 4].try_into().unwrap());
                            off += 8;
                            let foff = i64::from_be_bytes(req[off..off + 8].try_into().unwrap());
                            off += 20;
                            req_bg.lock().unwrap().push((pid, foff));
                            parts.push((pid, foff));
                        }
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "t_multi");
                        b.extend_from_slice(&(parts.len() as i32).to_be_bytes());
                        for (pid, foff) in parts {
                            b.extend_from_slice(&pid.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            let hwm: i64 = match pid { 0 => 101, 1 => 50, 2 => 2, _ => 0 };
                            b.extend_from_slice(&hwm.to_be_bytes());
                            b.extend_from_slice(&hwm.to_be_bytes());
                            b.extend_from_slice(&0i64.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            if pcnt == 1 && pid == 2 {
                                // KafkaBatchSource::read_split test path
                                let send_empty = perm_bg.load(Ordering::Acquire)
                                    || emp_bg.try_update(Ordering::AcqRel, Ordering::Acquire, |v| v.checked_sub(1)).is_ok();
                                if !send_empty && foff == 0 {
                                    push_kbytes(&mut b, &split_batch);
                                } else {
                                    push_kbytes(&mut b, &[]);
                                }
                            } else if pid == 0 && foff == 100 {
                                push_kbytes(&mut b, &p0_batch);
                            } else if pid == 2 && foff == 0 {
                                push_kbytes(&mut b, &p2_batch);
                            } else {
                                push_kbytes(&mut b, &[]);
                            }
                        }
                        b
                    }
                    _ => break,
                };
                if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
            }
        }
    });

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let cfg = KafkaSourceRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "r2-u5-kafka".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topics: vec!["t_multi".into()],
        start_offset: KafkaStartOffset::Latest,
        read_committed: true,
        pk_columns: vec!["id".into()],
        fetch_max_bytes: 1_048_576,
        fetch_max_wait_ms: 20,
        metadata_refresh_interval: Duration::from_secs(60),
        pipeline_id: 1,
    };

    // 1) C-P1-6b + C-P1-7 (multi-partition 1 RPC): fresh Latest seeds idle p1=49, p2=1, p3=-1!
    let mut cdc = KafkaMultiplexedCdcStream::connect(cfg.clone(), Arc::new(JsonlCodec), Arc::clone(&schema), None).unwrap();
    assert_eq!(cdc.emitted_cursor().confirmed_offset("t_multi", 0), Some(99));
    assert_eq!(cdc.emitted_cursor().confirmed_offset("t_multi", 1), Some(49));
    assert_eq!(cdc.emitted_cursor().confirmed_offset("t_multi", 2), Some(1));
    assert_eq!(cdc.emitted_cursor().confirmed_offset("t_multi", 3), Some(-1));

    // Poll once -> MUST issue EXACTLY ONE Fetch v10 RPC covering all 4 partitions!
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let _ = cdc.next_event().unwrap();
    let cur_after_p0 = match cdc.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit, got {other:?}"),
    };
    assert_eq!(fetch_rpc_count.load(Ordering::Acquire), 1, "all 4 partitions on 1 leader must batch into 1 Fetch RPC");
    assert_eq!(fetched_part_counts.lock().unwrap().as_slice(), &[4]);

    // Restart from cur_after_p0: idle p1 MUST resume at offset 50 (NEVER rewound to 0)!
    requested_offsets.lock().unwrap().clear();
    let mut resumed = KafkaMultiplexedCdcStream::connect(cfg.clone(), Arc::new(JsonlCodec), Arc::clone(&schema), Some(&cur_after_p0)).unwrap();
    let _ = resumed.next_event().unwrap();
    let reqs = requested_offsets.lock().unwrap().clone();
    assert!(reqs.contains(&(0, 101)), "p0 must resume at 101: {reqs:?}");
    assert!(reqs.contains(&(1, 50)), "idle p1 must resume at 50 (not 0!): {reqs:?}");
    assert!(reqs.contains(&(2, 2)), "idle p2 must resume at 2: {reqs:?}");

    // 2) C-P1-7: KafkaBatchSource::read_split transient empty Fetch retries & succeeds;
    //    permanent empty Fetch fails closed with ConnectorError::Transport!
    let mut bsrc = KafkaBatchSource::connect(cfg, Arc::new(JsonlCodec), Arc::clone(&schema)).unwrap();
    let tspec = deltaring_connector::TableSpec::new(TableId::new("kafka", "t_multi"), schema, vec!["id".into()]);
    let split_payload = serde_json::to_vec(&json!({
        "topic": "t_multi", "partition": 2, "start_offset": 0, "end_offset_excl": 2
    }))
    .unwrap();
    let split = deltaring_connector::SplitDesc { split_id: 1, payload: split_payload };
    let batches: Vec<_> = bsrc.read_split(&tspec, &split).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 2, "transient empty fetches must retry until end_offset_excl");

    permanent_empty.store(true, Ordering::Release);
    let err = bsrc.read_split(&tspec, &split).err().expect("persistent empty Fetch must fail closed");
    assert!(matches!(err, ConnectorError::Transport(_)), "expected Transport, got {err:?}");

    stop.store(true, Ordering::Relaxed);
    drop((cdc, resumed, bsrc));
    let _ = srv.join();
}

// ===========================================================================
// C-P1-8: Proto3 Defaults, Repeated JSON, Scoped Enums, Sanitize, Avro Ints
// ===========================================================================

#[test]
fn c_p1_8_proto3_defaults_repeated_scoped_enums_sanitize_and_avro_narrow_ints() {
    // 1) Proto3 implicit scalar defaults vs explicit proto3 optional / oneof / Message / proto2
    let proto3 = r#"
        syntax = "proto3";
        message Sub { int64 x = 1; }
        message P3 {
            int64 cnt = 1;
            bool ok = 2;
            string label = 3;
            optional int64 opt_cnt = 4;
            oneof choice { string opt_str = 5; }
            Sub sub = 6;
            repeated string tags = 7;
        }
    "#;
    let (p3_codec, p3_schema, _) = compile_proto_text_to_codec(proto3, Some("P3")).unwrap();
    // Empty message bytes -> implicit scalars get 0/false/"", explicit get NULL, repeated gets "[]"
    let dec = p3_codec.decode_batch(&[(&[][..], 1)], &p3_schema, 1, 1, 1).unwrap();
    assert_eq!(dec.batch.dlq_count(), 0);
    let p = &dec.batch.payload;
    assert!(!p.column(0).is_null(0) && p.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0) == 0);
    assert!(!p.column(1).is_null(0) && !p.column(1).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
    assert!(!p.column(2).is_null(0) && p.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).is_empty());
    assert!(p.column(3).is_null(0), "proto3 optional must decode omitted as NULL");
    assert!(p.column(4).is_null(0), "proto3 oneof must decode omitted as NULL");
    assert!(p.column(5).is_null(0), "proto3 Message must decode omitted as NULL");
    assert_eq!(p.column(6).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "[]");

    // Single-element repeated string encodes as JSON array ["only"] (consistent, never unwrapped!)
    let one_tag: Vec<u8> = vec![(7u8 << 3) | 2, 4, b'o', b'n', b'l', b'y'];
    let dec_one = p3_codec.decode_batch(&[(one_tag.as_slice(), 2)], &p3_schema, 1, 1, 2).unwrap();
    assert_eq!(dec_one.batch.dlq_count(), 0);
    assert_eq!(dec_one.batch.payload.column(6).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), r#"["only"]"#);

    // Proto2 omitted optional scalar stays NULL
    let proto2 = r#"syntax = "proto2"; message P2 { optional int64 cnt = 1; }"#;
    let (p2_codec, p2_schema, _) = compile_proto_text_to_codec(proto2, Some("P2")).unwrap();
    let dec2 = p2_codec.decode_batch(&[(&[][..], 1)], &p2_schema, 1, 1, 3).unwrap();
    assert_eq!(dec2.batch.dlq_count(), 0);
    assert!(dec2.batch.payload.column(0).is_null(0), "proto2 optional must decode omitted as NULL");

    // 2) Lexically scoped nested enum resolution: B.Status (Message) must NOT collide with A.Status (Enum)!
    let scoped_proto = r#"
        syntax = "proto3";
        package acme;
        message A {
            enum Status { OK = 0; ERR = 1; }
            Status s = 1;
        }
        message B {
            message Status { int64 code = 1; }
            Status msg_status = 1;
            A.Status enum_status = 2;
        }
    "#;
    let desc_bytes = compile_proto_text_to_descriptor(scoped_proto, "scoped.proto").unwrap();
    let fds = FileDescriptorSet::decode(desc_bytes.as_slice()).unwrap();
    let pb_a = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, "acme.A").unwrap();
    let pb_b = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, "acme.B").unwrap();
    assert_eq!(fds.file[0].message_type.len(), 2);
    assert_eq!(pb_a.default_schema().field(0).data_type(), &DataType::Int32, "A.s resolves to nested Enum");
    assert_eq!(pb_b.default_schema().field(0).data_type(), &DataType::BinaryView, "B.msg_status MUST stay Message (no global collision!)");
    assert_eq!(pb_b.default_schema().field(1).data_type(), &DataType::Int32, "B.enum_status explicitly references A.Status Enum");

    // 3) Derived identifier sanitization (hyphens, leading digits, duplicate collision dedup)
    let dirty_schema = Arc::new(Schema::new(vec![
        Field::new("order-id", DataType::Int64, false),
        Field::new("2fa_code", DataType::Utf8View, true),
        Field::new("a-b", DataType::Int32, true),
        Field::new("a b", DataType::Int32, true),
    ]));
    let derived_proto = derive_proto_schema_from_arrow(&dirty_schema, "my-org.123-event");
    assert!(compile_proto_text_to_descriptor(&derived_proto, "derived.proto").is_ok(), "sanitized proto must compile: {derived_proto}");
    assert!(derived_proto.contains("order_id") && derived_proto.contains("f_2fa_code") && derived_proto.contains("a_b_2"));

    // 4) Avro append_atom narrow & unsigned integer targets + out-of-range DLQ
    let avro_schema = r#"{"type":"record","name":"Ints","fields":[
        {"name":"i8c","type":"int"},{"name":"i16c","type":"int"},
        {"name":"u8c","type":"int"},{"name":"u16c","type":"int"},
        {"name":"u32c","type":"long"},{"name":"u64c","type":"long"}
    ]}"#;
    let avro = AvroWireCodec::from_schema_json(avro_schema).unwrap();
    let target = Arc::new(Schema::new(vec![
        Field::new("i8c", DataType::Int8, true),
        Field::new("i16c", DataType::Int16, true),
        Field::new("u8c", DataType::UInt8, true),
        Field::new("u16c", DataType::UInt16, true),
        Field::new("u32c", DataType::UInt32, true),
        Field::new("u64c", DataType::UInt64, true),
    ]));
    let zz = |v: i64, out: &mut Vec<u8>| {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        while u >= 0x80 { out.push(((u as u8) & 0x7F) | 0x80); u >>= 7; }
        out.push(u as u8);
    };
    let mut ok_wire = Vec::new();
    for v in [-12i64, -1234, 200, 50_000, 3_000_000_000, 9_000_000_000] { zz(v, &mut ok_wire); }
    let mut bad_wire = Vec::new();
    for v in [0i64, 0, -1, 0, 0, 0] { zz(v, &mut bad_wire); } // -1 into UInt8 -> DLQ!

    let dec_ints = avro.decode_batch(&[(ok_wire.as_slice(), 1), (bad_wire.as_slice(), 2)], &target, 1, 1, 1).unwrap();
    assert_eq!(dec_ints.batch.num_rows(), 2);
    assert_eq!(dec_ints.batch.dlq_count(), 1);
    assert!(dec_ints.batch.is_row_valid(0) && !dec_ints.batch.is_row_valid(1));
    assert_eq!(dec_ints.batch.payload.column(0).as_any().downcast_ref::<Int8Array>().unwrap().value(0), -12);
    assert_eq!(dec_ints.batch.payload.column(1).as_any().downcast_ref::<Int16Array>().unwrap().value(0), -1234);
    assert_eq!(dec_ints.batch.payload.column(2).as_any().downcast_ref::<UInt8Array>().unwrap().value(0), 200);
    assert_eq!(dec_ints.batch.payload.column(3).as_any().downcast_ref::<UInt16Array>().unwrap().value(0), 50_000);
    assert_eq!(dec_ints.batch.payload.column(4).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 3_000_000_000);
    assert_eq!(dec_ints.batch.payload.column(5).as_any().downcast_ref::<UInt64Array>().unwrap().value(0), 9_000_000_000);
}

// ===========================================================================
// C-P1-9: JSONL/CSV Blank & Multi-Line, Kafka Tombstones, Bounded SR Cache
// ===========================================================================

#[test]
fn c_p1_9_jsonl_csv_blank_multiline_kafka_tombstones_and_sr_dos_guards() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));

    // 1) JSONL: trailing \n (0 fake DLQ), pretty JSON (1 valid), 5-line NDJSON w/ 1 bad line (4+1), all-blank (1 DLQ)
    let j_in: Vec<(&[u8], i64)> = vec![
        (b"{\"id\":1,\"name\":\"trail\"}\n", 1),
        (b"{\n  \"id\": 2,\n  \"name\": \"pretty\"\n}\n", 2),
        (b"{\"id\":3,\"name\":\"a\"}\nNOT_JSON\n{\"id\":4,\"name\":\"b\"}\n{\"id\":5,\"name\":\"c\"}\n{\"id\":6,\"name\":\"d\"}\n", 3),
        (b"   \r\n", 4),
    ];
    let j_dec = JsonlCodec.decode_batch(&j_in, &schema, 1, 1, 1).unwrap();
    assert_eq!(j_dec.batch.num_rows(), 8, "1 + 1 + 5 + 1 = 8 total rows");
    assert_eq!(j_dec.batch.dlq_count(), 2, "only NOT_JSON and all-blank record route to DLQ");
    assert!(j_dec.batch.is_row_valid(0));
    assert!(j_dec.batch.is_row_valid(1));
    assert!(j_dec.batch.is_row_valid(2));
    assert!(!j_dec.batch.is_row_valid(3));
    assert!(j_dec.batch.is_row_valid(4) && j_dec.batch.is_row_valid(5) && j_dec.batch.is_row_valid(6));
    assert!(!j_dec.batch.is_row_valid(7));

    // 2) CSV: blank records -> 1-bit DLQ; valid record w/ trailing \n -> 0 fake DLQ
    let csv = CsvCodec::default();
    let c_dec = csv.decode_batch(&[(b"10,ok\n", 1), (b"", 2), (b"   \r\n", 3)], &schema, 1, 1, 2).unwrap();
    assert_eq!(c_dec.batch.num_rows(), 3);
    assert_eq!(c_dec.batch.dlq_count(), 2);
    assert!(c_dec.batch.is_row_valid(0) && !c_dec.batch.is_row_valid(1) && !c_dec.batch.is_row_valid(2));

    // 3) Kafka tombstones (value == None) -> KEY_ONLY_DELETES (z=-1, Delete) or MalformedPayload DLQ
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let raw_tomb = build_rb_v2(0, &[
        (Some(b"10"), Some(br#"{"id":10,"name":"alice"}"#), 100),
        (Some(b"10"), None, 101), // valid tombstone PK=10 -> KEY_ONLY_DELETES!
        (None, None, 102),        // null-key tombstone -> MalformedPayload DLQ!
        (Some(b"not_int"), None, 103), // unparseable PK tombstone -> MalformedPayload DLQ!
    ]);
    let ksrv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else { thread::sleep(Duration::from_millis(5)); continue; };
            s.set_nonblocking(false).unwrap();
            s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
            let mut sent = false;
            loop {
                let mut lb = [0u8; 4];
                if s.read_exact(&mut lb).is_err() { break; }
                let mut req = vec![0u8; i32::from_be_bytes(lb) as usize];
                if s.read_exact(&mut req).is_err() { break; }
                let api = i16::from_be_bytes([req[0], req[1]]);
                let cid = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                let body = match api {
                    3 => encode_meta(port, "tomb", &[0]),
                    2 => {
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "tomb");
                        b.extend_from_slice(&1i32.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&(-1i64).to_be_bytes());
                        b.extend_from_slice(&0i64.to_be_bytes());
                        b
                    }
                    1 => {
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "tomb");
                        b.extend_from_slice(&1i32.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&4i64.to_be_bytes());
                        b.extend_from_slice(&4i64.to_be_bytes());
                        b.extend_from_slice(&0i64.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        if !sent { sent = true; push_kbytes(&mut b, &raw_tomb); } else { push_kbytes(&mut b, &[]); }
                        b
                    }
                    _ => break,
                };
                if write_kafka_frame(&mut s, cid, &body).is_err() { break; }
            }
        }
    });
    let kcfg = KafkaSourceRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "r2-tomb".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topics: vec!["tomb".into()],
        start_offset: KafkaStartOffset::Earliest,
        read_committed: false,
        pk_columns: vec!["id".into()],
        fetch_max_bytes: 1_048_576,
        fetch_max_wait_ms: 20,
        metadata_refresh_interval: Duration::from_secs(60),
        pipeline_id: 1,
    };
    let mut kcdc = KafkaMultiplexedCdcStream::connect(kcfg, Arc::new(JsonlCodec), Arc::clone(&schema), None).unwrap();
    // Run 1: normal insert (id=10)
    assert!(matches!(kcdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let Some(CdcEvent::Data { batch: b_ins, .. }) = kcdc.next_event().unwrap() else { panic!("expected insert Data") };
    assert_eq!(b_ins.batch.num_rows(), 1);
    assert_eq!(b_ins.batch.envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
    assert!(matches!(kcdc.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    // Run 2: 3 tombstones (1 valid Delete KEY_ONLY_DELETES + 2 MalformedPayload DLQ)
    assert!(matches!(kcdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let Some(CdcEvent::Data { batch: b_tomb, .. }) = kcdc.next_event().unwrap() else { panic!("expected tombstone Data") };
    assert_eq!(b_tomb.batch.num_rows(), 3);
    assert_ne!(b_tomb.batch.envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
    assert!(b_tomb.batch.is_row_valid(0));
    assert!(!b_tomb.batch.is_row_valid(1) && !b_tomb.batch.is_row_valid(2));
    assert_eq!(b_tomb.batch.z_weights.as_ref().unwrap()[0], -1);
    assert_eq!(b_tomb.row_kinds.as_ref().unwrap()[0], RowKind::Delete as u8);
    assert_eq!(b_tomb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
    assert!(b_tomb.batch.dlq_entries.iter().all(|e| e.code == DlqErrorCode::MalformedPayload));
    stop.store(true, Ordering::Relaxed);
    drop(kcdc);
    let _ = ksrv.join();

    // 4) SR Bounded Cache (<= 1_024), 0/overflow ID fast-reject (0 HTTP calls), and 32/batch uncached cap
    let sr_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let sr_url = format!("http://{}", sr_l.local_addr().unwrap());
    let sr_stop = Arc::new(AtomicBool::new(false));
    let sr_hits = Arc::new(AtomicUsize::new(0));
    let (sr_stop_bg, sr_hits_bg) = (Arc::clone(&sr_stop), Arc::clone(&sr_hits));
    let sr_srv = thread::spawn(move || {
        sr_l.set_nonblocking(true).unwrap();
        let avro = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
        while !sr_stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = sr_l.accept() else { thread::sleep(Duration::from_millis(2)); continue; };
            s.set_nonblocking(false).unwrap();
            let mut raw = [0u8; 4096];
            let n = s.read(&mut raw).unwrap_or(0);
            let req_line = String::from_utf8_lossy(&raw[..n]).lines().next().unwrap_or("").to_string();
            let path = req_line.split_whitespace().nth(1).unwrap_or("/");
            let (code, body) = if path.ends_with("/versions/latest") {
                (200, json!({"id": 1, "version": 1, "subject": "t-value", "schemaType": "AVRO", "schema": avro}).to_string())
            } else if let Some(id_s) = path.strip_prefix("/schemas/ids/") {
                sr_hits_bg.fetch_add(1, Ordering::AcqRel);
                let id: u32 = id_s.parse().unwrap_or(0);
                if id <= 1_100 {
                    (200, json!({"schemaType": "AVRO", "schema": avro}).to_string())
                } else {
                    (404, r#"{"error_code":40403}"#.into())
                }
            } else {
                (404, "{}".into())
            };
            let resp = format!("HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let sr_cfg = SchemaRegistryConfig {
        urls: vec![sr_url.clone()],
        auth_mode: SchemaRegistryAuthMode::None,
        user: None,
        password: None,
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
        auto_register: false,
        record_name: None,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };
    let cli = SchemaRegistryClient::from_config(&sr_cfg).unwrap();
    // 0 and > i32::MAX fail immediately with 0 HTTP calls!
    assert!(cli.get_by_id(0).is_err());
    assert!(cli.get_by_id(u32::MAX).is_err());
    assert_eq!(sr_hits.load(Ordering::Acquire), 0);

    // Fetch 1_050 valid IDs -> cache stays strictly bounded <= 1_024!
    for id in 1..=1_050u32 {
        assert_eq!(cli.get_by_id(id).unwrap().id, id);
    }
    assert!(cli.cached_schema_count() <= 1_024, "SR by_id cache must stay <= 1024, got {}", cli.cached_schema_count());

    // Forged-ID DoS batch: id=0, id=u32::MAX, 50 distinct unknown IDs (50_000..50_050), plus valid cached id=1
    let (sr_codec, sr_schema) = SchemaRegistryCodec::from_config(&sr_cfg, SchemaRegistryType::Avro, "t-value", None).unwrap();
    sr_hits.store(0, Ordering::Release);
    let mut payloads: Vec<Vec<u8>> = Vec::new();
    for bad_id in [0u32, u32::MAX] {
        let mut m = Vec::new(); write_wire_header(&mut m, bad_id); m.push(0x02); payloads.push(m);
    }
    for forged in 50_000..50_050u32 {
        let mut m = Vec::new(); write_wire_header(&mut m, forged); m.push(0x02); payloads.push(m);
    }
    let mut ok_msg = Vec::new(); write_wire_header(&mut ok_msg, 1); ok_msg.push(0x02); payloads.push(ok_msg);
    let slices: Vec<(&[u8], i64)> = payloads.iter().enumerate().map(|(i, b)| (b.as_slice(), i as i64)).collect();
    let out = sr_codec.decode_batch(&slices, &sr_schema, 1, 1, 1).unwrap();
    assert_eq!(out.batch.num_rows(), 53);
    assert_eq!(out.batch.dlq_count(), 52);
    assert!(out.batch.is_row_valid(52), "cached valid ID 1 must still decode cleanly amidst forged-ID flood");
    assert_eq!(sr_hits.load(Ordering::Acquire), 32, "uncached SR HTTP lookups must be strictly capped at 32/batch");

    sr_stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(sr_url.trim_start_matches("http://"));
    let _ = sr_srv.join();
}

// ===========================================================================
// C-P1-10a: NATS Epoch-Scoped Nats-Msg-Id, Multi-Chunk Retry & Reconnect
// ===========================================================================

#[test]
fn c_p1_10a_nats_sink_epoch_msg_id_multichunk_retry_and_client_reconnect() {
    // 1) Multi-chunk (300 rows = 256 + 44) retry preserves full physical_rows_written=300
    //    without re-publishing chunk 0, and includes epoch_id in Nats-Msg-Id!
    let st = R2NatsState {
        stream_last_seq: 10,
        fail_pub_chunk_at_msg_idx: Some(256), // chunk 0 (0..256) succeeds; chunk 1 msg #0 fails!
        ..Default::default()
    };
    let srv = start_r2_nats_server(st);
    let cfg = NatsSinkConfig {
        servers: vec![srv.addr.clone()],
        stream: Some("S".into()),
        subject: "s.out".into(),
        auth_mode: NatsAuthMode::None,
        user: None,
        password: None,
        token: None,
        format: StreamFormatConfig::Jsonl { columns: vec![ColumnSpec::new("id", "i64", false)] },
        key_columns: vec!["id".into()],
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };
    let tid = TableId::new("nats", "s.out");
    let mut sink = NatsJetStreamSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb300 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from((1..=300i64).collect::<Vec<_>>()))]).unwrap();

    sink.begin_epoch("shared_lbl", 7, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb300)).unwrap();
    let tok7 = sink.prepare_epoch("shared_lbl", 7).unwrap();
    assert!(sink.commit_epoch(&tok7).is_err(), "chunk 1 error surfaces on attempt 1");
    let rep7 = sink.commit_epoch(&tok7).expect("chunk 1 retry succeeds");
    assert_eq!(rep7.physical_rows_written, 300, "multi-chunk retry must count ALL 300 rows (256 from chunk 0 + 44 from chunk 1)");
    assert!(!rep7.skipped_duplicate);
    {
        let g = srv.state.lock().unwrap();
        assert_eq!(g.published_ids.len(), 300, "chunk 0 must NOT be re-published on retry");
        assert!(g.published_ids.contains(&"shared_lbl:7:0".to_string()));
        assert!(g.published_ids.contains(&"shared_lbl:7:299".to_string()));
    }

    // Re-using same txn_label with a DIFFERENT epoch_id (8) MUST NOT collide with epoch 7!
    let rb2 = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![901, 902]))]).unwrap();
    sink.begin_epoch("shared_lbl", 8, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb2)).unwrap();
    let tok8 = sink.prepare_epoch("shared_lbl", 8).unwrap();
    let rep8 = sink.commit_epoch(&tok8).unwrap();
    assert_eq!(rep8.physical_rows_written, 2);
    assert!(!rep8.skipped_duplicate);
    assert!(srv.state.lock().unwrap().published_ids.contains(&"shared_lbl:8:0".to_string()));

    // 2) JetStreamClient transparent reconnect on dead-socket drop for stream_info, consumer_info,
    //    pull_batch, and publish_preframed_chunk!
    let mut st2 = R2NatsState {
        stream_last_seq: 5,
        drop_next_stream_info: true,
        drop_next_consumer_info: true,
        drop_next_pull: true,
        drop_next_pub: true,
        ..Default::default()
    };
    st2.pulls.push_back(vec![(1, 1, br#"{"id":1}"#.to_vec())]);
    let srv2 = start_r2_nats_server(st2);
    let opts = NatsConnectOptions {
        servers: vec![srv2.addr.clone()],
        auth_mode: NatsAuthMode::None,
        user: None,
        password: None,
        token: None,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: None,
        client_name: "r2-reconnect".into(),
    };
    let mut js = JetStreamClient::connect(&opts).unwrap();
    assert_eq!(js.stream_info("S").unwrap().last_seq, 5, "stream_info reconnects transparently");
    assert!(js.consumer_info("S", "C").unwrap().is_some(), "consumer_info reconnects transparently");
    assert_eq!(js.pull_batch("S", "C", 5, Duration::from_millis(100), false).unwrap().len(), 1, "pull_batch reconnects transparently");
    let pub_rep = js.publish_batch("s.out", &[("reconn:1:0", br#"{"id":1}"#)]).unwrap();
    assert_eq!(pub_rep.total_acked, 1, "publish_preframed_chunk reconnects transparently");
    assert_eq!(srv2.state.lock().unwrap().connects, 5, "1 initial + 4 transparent reconnects");
}
