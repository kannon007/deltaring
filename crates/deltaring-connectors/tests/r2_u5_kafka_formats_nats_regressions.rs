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
    Array, BinaryViewArray, BooleanArray, Int16Array, Int32Array, Int64Array, Int8Array,
    RecordBatch, StringViewArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ColumnSpec, ConnectorError, KafkaStartOffset, MultiplexedCdcStream,
    NatsAuthMode, NatsSinkConfig, NatsSourceConfig, OpaqueCursor, RowKind, SchemaRegistryAuthMode,
    SchemaRegistryConfig, SchemaRegistrySubjectStrategy, SchemaRegistryType, SinkWriteOp,
    SourceMetadata, SplitReader, StreamFormatConfig, TableId, TransactionalTableSink, WriteMode,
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
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, FrameEnvelope};
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet, MessageOptions,
};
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

// ===========================================================================
// R3C-P0-6 + R3C-P1-11: NATS Fresh Inbox Re-Framing on Reconnect + Lineage
// ===========================================================================

#[test]
fn r3c_p0_6_nats_fresh_inbox_on_reconnect_prevents_stale_puback_collision_and_exposes_lineage() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let inboxes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let stored_ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (inb_srv, ids_srv) = (Arc::clone(&inboxes), Arc::clone(&stored_ids));

    let srv = thread::spawn(move || {
        let mut dedup: HashMap<String, u64> = HashMap::new();
        let mut seq = 0u64;
        let mut first_inbox = String::new();
        let read_line = |s: &mut TcpStream| -> Option<String> {
            let mut buf = Vec::new();
            let mut b = [0u8; 1];
            while !buf.ends_with(b"\r\n") {
                if s.read(&mut b).unwrap_or(0) == 0 { return None; }
                buf.push(b[0]);
            }
            buf.truncate(buf.len() - 2);
            Some(String::from_utf8_lossy(&buf).trim().to_string())
        };

        for conn_idx in 0..4usize {
            let Ok((mut s, _)) = listener.accept() else { break };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = s.write_all(b"INFO {\"server_id\":\"R3\",\"version\":\"2.10.20\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":true}\r\n");
            let _ = s.flush();
            let mut subs = HashMap::<u64, String>::new();
            let mut hpub_in_conn = 0usize;
            while let Some(line) = read_line(&mut s) {
                if line.eq_ignore_ascii_case("PING") {
                    let _ = s.write_all(b"PONG\r\n");
                    let _ = s.flush();
                } else if let Some(rest) = line.strip_prefix("SUB ") {
                    let p: Vec<&str> = rest.split_whitespace().collect();
                    if let [subj, sid] = p.as_slice() {
                        if let Ok(id) = sid.parse::<u64>() {
                            subs.insert(id, (*subj).into());
                            if subj.contains(".pub.") {
                                inb_srv.lock().unwrap().push((*subj).into());
                                if conn_idx == 0 {
                                    first_inbox = (*subj).into();
                                } else if conn_idx == 1 && *subj == first_inbox {
                                    // If Conn 2 illegally reused inbox0, replay stale PubAck to poison it!
                                    let stale = json!({"stream":"S","seq":1,"duplicate":false}).to_string();
                                    let _ = s.write_all(format!("MSG {subj} {id} {}\r\n{stale}\r\n", stale.len()).as_bytes());
                                    let _ = s.flush();
                                }
                            }
                        }
                    }
                } else if let Some(rest) = line.strip_prefix("HPUB ") {
                    let p: Vec<&str> = rest.split_whitespace().collect();
                    let (_su, rep, hl, tl) = match p.as_slice() {
                        [su, r, h, t] => (*su, Some(*r), h.parse::<usize>().unwrap(), t.parse::<usize>().unwrap()),
                        _ => break,
                    };
                    let mut body = vec![0u8; tl + 2];
                    if s.read_exact(&mut body).is_err() { break; }
                    let hdr_str = String::from_utf8_lossy(&body[..hl]).into_owned();
                    let msg_id = hdr_str
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim().eq_ignore_ascii_case("Nats-Msg-Id").then(|| v.trim().to_string())
                        })
                        .unwrap();
                    let rep_s = rep.unwrap();
                    let &sid = subs.iter().find_map(|(k, v)| (v == rep_s).then_some(k)).expect("HPUB reply inbox must match subscribed inbox");
                    hpub_in_conn += 1;
                    // On Conn 0 & Conn 2, drain HPUB #3 cleanly and drop without storing/acking so
                    // Windows loopback sends clean FIN (no RST) after acking msgs 0 & 1!
                    if (conn_idx == 0 || conn_idx == 2) && hpub_in_conn == 3 {
                        break;
                    }
                    let (cur_seq, dup) = if let Some(&orig) = dedup.get(&msg_id) {
                        (orig, true)
                    } else {
                        seq += 1;
                        dedup.insert(msg_id.clone(), seq);
                        ids_srv.lock().unwrap().push(msg_id);
                        (seq, false)
                    };
                    let ack = json!({"stream":"S","seq":cur_seq,"duplicate":dup}).to_string();
                    let _ = s.write_all(format!("MSG {rep_s} {sid} {}\r\n{ack}\r\n", ack.len()).as_bytes());
                    let _ = s.flush();
                } else if let Some(rest) = line.strip_prefix("PUB ") {
                    let p: Vec<&str> = rest.split_whitespace().collect();
                    let (su, rep, len) = match p.as_slice() {
                        [su, r, l] => (*su, Some(*r), l.parse::<usize>().unwrap()),
                        _ => break,
                    };
                    let mut body = vec![0u8; len + 2];
                    if s.read_exact(&mut body).is_err() { break; }
                    if su.starts_with("$JS.API.STREAM.INFO.") {
                        if let Some(rep_s) = rep {
                            if let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep_s).then_some(k)) {
                                let resp = json!({"config":{"name":"S","subjects":["s.>"]},"state":{"messages":0,"first_seq":1,"last_seq":0}}).to_string();
                                let _ = s.write_all(format!("MSG {rep_s} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                                let _ = s.flush();
                            }
                        }
                    }
                }
            }
        }
    });

    // 1) NatsJetStreamSink::commit_epoch reconnects mid-chunk with FRESH inbox1 != inbox0
    let sink_cfg = NatsSinkConfig {
        servers: vec![addr.clone()],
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
    let mut sink = NatsJetStreamSink::from_config(&sink_cfg, &tid, &["id".into()], 1).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb3 = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
    sink.begin_epoch("p06", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb3)).unwrap();
    let tok = sink.prepare_epoch("p06", 1).unwrap();
    let receipt = sink.commit_epoch(&tok).expect("commit_epoch must reconnect & re-frame with fresh inbox");
    // Conn 0 committed 2/3 before drop; Conn 1 saw [dup, dup, fresh] -> 1 new physical row, zero tail loss!
    assert_eq!(receipt.physical_rows_written, 1);
    assert!(!receipt.skipped_duplicate);
    drop(sink);

    // 2) JetStreamClient::publish_batch also allocates fresh inbox on dead-socket retry
    let opts = NatsConnectOptions {
        servers: vec![addr.clone()],
        auth_mode: NatsAuthMode::None,
        user: None,
        password: None,
        token: None,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: None,
        client_name: "r3-p06".into(),
    };
    let mut js = JetStreamClient::connect(&opts).unwrap();
    let rep = js
        .publish_batch("s.out", &[("pb:0", b"{\"id\":10}"), ("pb:1", b"{\"id\":11}"), ("pb:2", b"{\"id\":12}")])
        .unwrap();
    assert_eq!(rep.total_acked, 3);
    assert_eq!(rep.duplicate_count, 2);
    assert_eq!(rep.dup_flags, vec![true, true, false]);
    drop(js);

    srv.join().unwrap();
    let seen_inboxes = inboxes.lock().unwrap().clone();
    assert_eq!(seen_inboxes.len(), 4, "2 attempts for sink + 2 attempts for publish_batch");
    assert_ne!(seen_inboxes[0], seen_inboxes[1], "sink retry MUST allocate fresh reply_inbox != inbox0");
    assert_ne!(seen_inboxes[2], seen_inboxes[3], "publish_batch retry MUST allocate fresh reply_inbox");
    let ids = stored_ids.lock().unwrap().clone();
    assert_eq!(ids, vec!["p06:1:0", "p06:1:1", "p06:1:2", "pb:0", "pb:1", "pb:2"]);

    // 3) R3C-P1-11: NatsJetStreamSource::table_spec exposes deltaring.incremental_lineage = "stream"
    let srv_src = start_r2_nats_server(R2NatsState { stream_last_seq: 1, ..Default::default() });
    let mut src_cfg = nats_src_cfg(&srv_src.addr);
    src_cfg.pk_columns.clear();
    let mut src = NatsJetStreamSource::from_config(&src_cfg, 1).unwrap();
    let spec = src.table_spec(&TableId::new("nats", "S")).unwrap();
    assert_eq!(
        spec.properties.get("deltaring.incremental_lineage").map(String::as_str),
        Some("stream"),
        "NatsJetStreamSource::table_spec must advertise deltaring.incremental_lineage=stream"
    );
}

// ===========================================================================
// R3C-P1-5: Protobuf map<K, V> Lossless Decoding (Populated & Empty, Utf8/Bin)
// ===========================================================================

#[test]
fn r3c_p1_5_protobuf_map_populated_and_empty_utf8view_and_binaryview_zero_dlq() {
    let write_varint = |out: &mut Vec<u8>, mut v: u64| {
        while v >= 0x80 {
            out.push(((v as u8) & 0x7F) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    };
    let encode_map_entry = |k: &str, v: i64| -> Vec<u8> {
        let mut e = Vec::new();
        e.push((1u8 << 3) | 2);
        write_varint(&mut e, k.len() as u64);
        e.extend_from_slice(k.as_bytes());
        e.push(2u8 << 3);
        write_varint(&mut e, v as u64);
        e
    };

    // Build BOTH proto_text AND protoc-style binary FileDescriptorSet with options.map_entry = true
    let proto_src = r#"
        syntax = "proto3";
        package acme;
        message Order {
            int64 id = 1;
            map<string, int64> attrs = 2;
        }
    "#;
    let (text_codec, _, _) = compile_proto_text_to_codec(proto_src, Some("acme.Order")).unwrap();

    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("order.proto".into()),
            package: Some("acme".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("Order".into()),
                field: vec![
                    FieldDescriptorProto {
                        name: Some("id".into()),
                        number: Some(1),
                        label: Some(Label::Optional as i32),
                        r#type: Some(PbType::Int64 as i32),
                        ..Default::default()
                    },
                    FieldDescriptorProto {
                        name: Some("attrs".into()),
                        number: Some(2),
                        label: Some(Label::Repeated as i32),
                        r#type: Some(PbType::Message as i32),
                        type_name: Some(".acme.Order.AttrsEntry".into()),
                        ..Default::default()
                    },
                ],
                nested_type: vec![DescriptorProto {
                    name: Some("AttrsEntry".into()),
                    field: vec![
                        FieldDescriptorProto {
                            name: Some("key".into()),
                            number: Some(1),
                            label: Some(Label::Optional as i32),
                            r#type: Some(PbType::String as i32),
                            ..Default::default()
                        },
                        FieldDescriptorProto {
                            name: Some("value".into()),
                            number: Some(2),
                            label: Some(Label::Optional as i32),
                            r#type: Some(PbType::Int64 as i32),
                            ..Default::default()
                        },
                    ],
                    options: Some(MessageOptions { map_entry: Some(true), ..Default::default() }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let bin_codec = ProtobufCodec::from_descriptor_set_bytes(&fds.encode_to_vec(), "acme.Order").unwrap();

    let e1 = encode_map_entry("a", 10);
    let e2 = encode_map_entry("b", 20);
    let mut msg_populated = Vec::new();
    msg_populated.push(1u8 << 3);
    write_varint(&mut msg_populated, 42);
    for entry in [&e1, &e2] {
        msg_populated.push((2u8 << 3) | 2);
        write_varint(&mut msg_populated, entry.len() as u64);
        msg_populated.extend_from_slice(entry);
    }
    let mut msg_empty_map = Vec::new();
    msg_empty_map.push(1u8 << 3);
    write_varint(&mut msg_empty_map, 43);

    let mut expected_bin_framed = Vec::new();
    for entry in [&e1, &e2] {
        write_varint(&mut expected_bin_framed, entry.len() as u64);
        expected_bin_framed.extend_from_slice(entry);
    }

    let utf8_nonnull = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("attrs", DataType::Utf8View, false),
    ]));
    let bin_nonnull = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("attrs", DataType::BinaryView, false),
    ]));
    let bad_target = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("attrs", DataType::Int64, false),
    ]));

    for (label, codec) in [("proto_text", &text_codec), ("protoc_fds", &bin_codec)] {
        assert!(codec.is_map_field("attrs"), "{label}: attrs must be detected as map_entry");
        assert!(!codec.is_map_field("id"), "{label}: id is not a map");
        assert_eq!(codec.default_schema().field(1).data_type(), &DataType::BinaryView, "{label}: map default type");

        let recs = [(msg_populated.as_slice(), 1), (msg_empty_map.as_slice(), 2)];
        // 0) Default schema (BinaryView): 0% DLQ, lossless 2-entry framing + empty bytes
        let dec_def = codec.decode_batch(&recs, &codec.default_schema(), 1, 1, 0).unwrap();
        assert_eq!(dec_def.batch.dlq_count(), 0, "{label}: default_schema map decode must have 0 DLQ");
        let attrs_d = dec_def.batch.payload.column(1).as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert_eq!(attrs_d.value(0), expected_bin_framed.as_slice(), "{label}: default_schema length-delimited map entries");
        assert_eq!(attrs_d.value(1), &[] as &[u8], "{label}: default_schema empty map");
        // 1) Non-nullable Utf8View target: 0% DLQ, lossless 2-entry JSON array + "[]" for empty map
        let dec_str = codec.decode_batch(&recs, &utf8_nonnull, 1, 1, 1).unwrap();
        assert_eq!(dec_str.batch.dlq_count(), 0, "{label}: Utf8View map decode must have 0 DLQ");
        let attrs_s = dec_str.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let parsed_arr: Vec<String> = serde_json::from_str(attrs_s.value(0)).unwrap();
        assert_eq!(parsed_arr.len(), 2, "{label}: both map entries must survive without overwrite");
        assert_ne!(parsed_arr[0], parsed_arr[1]);
        assert_eq!(attrs_s.value(1), "[]", "{label}: empty map on non-nullable Utf8View must decode as []");

        // 2) Non-nullable BinaryView target: 0% DLQ, length-delimited entry framing + empty bytes
        let dec_bin = codec.decode_batch(&recs, &bin_nonnull, 1, 1, 2).unwrap();
        assert_eq!(dec_bin.batch.dlq_count(), 0, "{label}: BinaryView map decode must have 0 DLQ");
        let attrs_b = dec_bin.batch.payload.column(1).as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert_eq!(attrs_b.value(0), expected_bin_framed.as_slice(), "{label}: length-delimited map entries");
        assert_eq!(attrs_b.value(1), &[] as &[u8], "{label}: empty map on non-nullable BinaryView");

        // 3) Incompatible Int64 target still routes both rows to DLQ fail-closed
        let dec_bad = codec.decode_batch(&recs, &bad_target, 1, 1, 3).unwrap();
        assert_eq!(dec_bad.batch.dlq_count(), 2, "{label}: incompatible target must isolate to DLQ");
    }
}

// ===========================================================================
// R3C-P1-6: SR Bijective Sanitized Column Round-Trip (Avro & Protobuf)
// ===========================================================================

#[test]
fn r3c_p1_6_sr_bijective_sanitized_columns_roundtrip_avro_and_protobuf() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let sr_url = format!("http://{}", listener.local_addr().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);

    let sr_srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut by_subject: HashMap<String, (u32, String, String)> = HashMap::new();
        let mut by_id: HashMap<u32, (String, String)> = HashMap::new();
        let mut next_id = 1u32;
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(2));
                continue;
            };
            s.set_nonblocking(false).unwrap();
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut hdr_end = None;
            let mut content_len = 0usize;
            loop {
                let n = s.read(&mut tmp).unwrap_or(0);
                if n == 0 { break; }
                raw.extend_from_slice(&tmp[..n]);
                if hdr_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        hdr_end = Some(pos + 4);
                        let hdr_txt = String::from_utf8_lossy(&raw[..pos]);
                        for l in hdr_txt.lines() {
                            if let Some((k, v)) = l.split_once(':') {
                                if k.trim().eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(he) = hdr_end {
                    if raw.len() >= he + content_len { break; }
                }
            }
            let Some(he) = hdr_end else { continue };
            let req_line = String::from_utf8_lossy(&raw[..he]).lines().next().unwrap_or("").to_string();
            let mut parts = req_line.split_whitespace();
            let method = parts.next().unwrap_or("GET");
            let path = parts.next().unwrap_or("/");
            let req_body = &raw[he..raw.len().min(he + content_len)];

            let (code, body) = if method == "POST" && path.starts_with("/subjects/") && path.ends_with("/versions") {
                let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions").to_string();
                let v: serde_json::Value = serde_json::from_slice(req_body).unwrap();
                let stype = v.get("schemaType").and_then(|x| x.as_str()).unwrap_or("AVRO").to_string();
                let schema = v.get("schema").and_then(|x| x.as_str()).unwrap().to_string();
                let id = next_id;
                next_id += 1;
                by_subject.insert(subj, (id, stype.clone(), schema.clone()));
                by_id.insert(id, (stype, schema));
                (200, json!({"id": id}).to_string())
            } else if method == "GET" && path.starts_with("/subjects/") && path.ends_with("/versions/latest") {
                let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions/latest");
                if let Some((id, stype, schema)) = by_subject.get(subj) {
                    (200, json!({"id": id, "version": 1, "subject": subj, "schemaType": stype, "schema": schema}).to_string())
                } else {
                    (404, r#"{"error_code":40401}"#.into())
                }
            } else if method == "GET" && path.starts_with("/schemas/ids/") {
                let id: u32 = path.trim_start_matches("/schemas/ids/").parse().unwrap_or(0);
                if let Some((stype, schema)) = by_id.get(&id) {
                    (200, json!({"schemaType": stype, "schema": schema}).to_string())
                } else {
                    (404, r#"{"error_code":40403}"#.into())
                }
            } else {
                (404, "{}".into())
            };
            let resp = format!(
                "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("order-id", DataType::Int64, false),
        Field::new("2fa", DataType::Utf8View, false),
        Field::new("a-b", DataType::Int32, false),
        Field::new("a_b", DataType::Int32, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(Int64Array::from(vec![101, 102])),
            Arc::new(StringViewArray::from(vec!["999888", "777666"])),
            Arc::new(Int32Array::from(vec![11, 33])),
            Arc::new(Int32Array::from(vec![22, 44])),
        ],
    )
    .unwrap();
    let cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 2), rb, None, None).unwrap(),
    );

    let sr_cfg = SchemaRegistryConfig {
        urls: vec![sr_url.clone()],
        auth_mode: SchemaRegistryAuthMode::None,
        user: None,
        password: None,
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
        auto_register: true,
        record_name: None,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };

    for (label, sr_ty, subj) in [
        ("avro", SchemaRegistryType::Avro, "orders-avro-value"),
        ("protobuf", SchemaRegistryType::Protobuf, "orders-proto-value"),
    ] {
        let (codec, _) =
            SchemaRegistryCodec::from_config(&sr_cfg, sr_ty, subj, Some(Arc::clone(&arrow_schema))).unwrap();
        let encoded = codec.encode_batch(&cb, &["order-id".into()]).unwrap();
        assert_eq!(encoded.len(), 2, "{label}: must encode 2 rows");
        let slices: Vec<(&[u8], i64)> = encoded
            .iter()
            .enumerate()
            .map(|(i, m)| (m.value.as_deref().unwrap(), i as i64))
            .collect();
        let decoded = codec.decode_batch(&slices, &arrow_schema, 1, 1, 2).unwrap();
        assert_eq!(decoded.batch.dlq_count(), 0, "{label}: bijective decode must have 0 DLQ");
        let out = &decoded.batch.payload;
        let oid = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let tfa = out.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let ab_dash = out.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
        let ab_under = out.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!((oid.value(0), oid.value(1)), (101, 102), "{label}: order-id");
        assert_eq!((tfa.value(0), tfa.value(1)), ("999888", "777666"), "{label}: 2fa");
        assert_eq!((ab_dash.value(0), ab_dash.value(1)), (11, 33), "{label}: a-b must not collide with a_b");
        assert_eq!((ab_under.value(0), ab_under.value(1)), (22, 44), "{label}: a_b must not collide with a-b");
    }

    stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(sr_url.trim_start_matches("http://"));
    let _ = sr_srv.join();
}

// ===========================================================================
// R3C-P1-7: NATS CDC seen_in_flight_cseqs Cleanup & Committed Redelivery Bridge
// ===========================================================================

#[test]
fn r3c_p1_7_nats_cdc_redelivery_cleans_in_flight_cseqs_and_bridges_committed_cseqs() {
    // (a) In-flight redelivery: seq=10 at cseq=1 & cseq=2, seq=11 at cseq=3 ->
    //     ack(10) cleans BOTH cseq 1 & 2 and advances cwm=2; ack(11) advances cwm=3 with 0 leaked entries!
    let mut st_a = R2NatsState { stream_last_seq: 11, ..Default::default() };
    st_a.pulls.push_back(vec![(10, 1, br#"{"id":10}"#.to_vec())]);
    st_a.pulls.push_back(vec![
        (10, 2, br#"{"id":10}"#.to_vec()), // redelivery of in-flight seq=10 at new cseq=2
        (11, 3, br#"{"id":11}"#.to_vec()),
    ]);
    let srv_a = start_r2_nats_server(st_a);
    let cfg_a = nats_src_cfg(&srv_a.addr);
    let mut cdc_a = NatsJetStreamSource::open_cdc_stream(&cfg_a, 1, &[], None, Duration::from_millis(50)).unwrap();

    let cur10 = drain_commit(&mut cdc_a);
    let cur11 = drain_commit(&mut cdc_a);
    assert_eq!(cdc_a.seen_in_flight_cseqs_len(), 3, "cseqs 1, 2, 3 all tracked in-flight");

    cdc_a.ack_cursor(&cur10).unwrap();
    assert_eq!(cdc_a.seen_in_flight_cseqs_len(), 1, "BOTH cseq=1 and redelivered cseq=2 must be purged on ack(10)");
    assert_eq!(cdc_a.acked_consumer_seq(), 2, "migrated cseq=1,2 advance committed_consumer_seq to 2");

    cdc_a.ack_cursor(&cur11).unwrap();
    assert_eq!(cdc_a.seen_in_flight_cseqs_len(), 0, "zero leaked seen_in_flight_cseqs entries");
    assert_eq!(cdc_a.seen_committed_cseqs_len(), 0);
    assert_eq!(cdc_a.acked_consumer_seq(), 3);
    assert_eq!(cdc_a.acked_seq(), 11);

    // (b) Already-committed redelivery (s=10 <= wm=10) at cseq=13 while cseq=11 is still gapped:
    //     ack(12) MUST NOT evict (13 -> 10), so once cseq=11 commits, cwm bridges 11->12->13->14!
    let mut st_b = R2NatsState {
        stream_last_seq: 14,
        delivered_sseq: 10,
        delivered_cseq: 10,
        ack_floor_sseq: 10,
        ack_floor_cseq: 10,
        ..Default::default()
    };
    st_b.acked_pairs.insert(10, 10);
    st_b.pending_cseqs.insert(11);
    st_b.pulls.push_back(vec![(12, 12, br#"{"id":12}"#.to_vec())]);
    st_b.pulls.push_back(vec![
        (10, 13, br#"{"id":10}"#.to_vec()), // already-committed redelivery (s <= wm) at cseq=13!
        (13, 14, br#"{"id":13}"#.to_vec()),
    ]);
    st_b.pulls.push_back(vec![(11, 11, br#"{"id":11}"#.to_vec())]);
    st_b.pulls.push_back(vec![(10, 15, br#"{"id":10}"#.to_vec())]); // standalone redelivery after gap heals
    let srv_b = start_r2_nats_server(st_b);
    let cfg_b = nats_src_cfg(&srv_b.addr);
    let resume10 = NatsJetStreamCursor::new("S", 10).to_opaque().unwrap();
    let mut cdc_b =
        NatsJetStreamSource::open_cdc_stream(&cfg_b, 1, &[], Some(&resume10), Duration::from_millis(50)).unwrap();

    let cur12 = drain_commit(&mut cdc_b);
    let cur13 = drain_commit(&mut cdc_b);
    // Ack batch 1 (sseq=12, cseq=12) while cseq=11 is still missing -> (13 -> 10) MUST survive retain()!
    cdc_b.ack_cursor(&cur12).unwrap();
    assert_eq!(cdc_b.acked_consumer_seq(), 10);
    assert_eq!(cdc_b.seen_committed_cseqs_len(), 2, "cseq=12 AND already-committed redelivery cseq=13 must both survive retain");
    // Ack batch 2 (sseq=13, cseq=14)
    cdc_b.ack_cursor(&cur13).unwrap();
    assert_eq!(cdc_b.seen_committed_cseqs_len(), 3);
    // Now cseq=11 arrives & commits -> bridges contiguously through 11 -> 12 -> 13 -> 14!
    let cur11_gap = drain_commit(&mut cdc_b);
    cdc_b.ack_cursor(&cur11_gap).unwrap();
    assert_eq!(cdc_b.acked_consumer_seq(), 14, "cwm must bridge through already-committed redelivery cseq=13 to 14");
    assert_eq!(cdc_b.acked_seq(), 13);
    assert_eq!(cdc_b.seen_committed_cseqs_len(), 0);
    assert_eq!(cdc_b.seen_in_flight_cseqs_len(), 0);

    // Standalone already-committed redelivery at cseq=15 immediately advances cwm to 15 in next_event()
    assert!(cdc_b.next_event().unwrap().is_none());
    assert_eq!(cdc_b.acked_consumer_seq(), 15);
    assert_eq!(cdc_b.seen_committed_cseqs_len(), 0);
}

#[test]
fn r4_p1_2_protobuf_map_entry_roundtrip_and_corrupt_framing_fail_closed() {
    use arrow_array::BinaryArray;

    let build_entry = |k: &str, v: u64| -> Vec<u8> {
        let mut e = Vec::new();
        e.push((1u8 << 3) | 2);
        e.push(k.len() as u8);
        e.extend_from_slice(k.as_bytes());
        e.push(2u8 << 3);
        e.push(v as u8);
        e
    };
    let e_a = build_entry("a", 10);
    let e_b = build_entry("b", 20);
    let mut wire_two = Vec::new();
    for e in [&e_a, &e_b] {
        wire_two.push((1u8 << 3) | 2);
        wire_two.push(e.len() as u8);
        wire_two.extend_from_slice(e);
    }
    let wire_empty: Vec<u8> = Vec::new();
    let wire_default_entry: Vec<u8> = vec![(1u8 << 3) | 2, 0];

    let proto_src = r#"
        syntax = "proto3";
        message MapHolder {
            map<string, int64> kv = 1;
        }
    "#;
    let (pt_codec, pt_schema, _) = compile_proto_text_to_codec(proto_src, Some("MapHolder")).unwrap();

    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("m.proto".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("MapHolder".into()),
                field: vec![FieldDescriptorProto {
                    name: Some("kv".into()),
                    number: Some(1),
                    label: Some(Label::Repeated as i32),
                    r#type: Some(PbType::Message as i32),
                    type_name: Some(".MapHolder.KvEntry".into()),
                    ..Default::default()
                }],
                nested_type: vec![DescriptorProto {
                    name: Some("KvEntry".into()),
                    options: Some(MessageOptions { map_entry: Some(true), ..Default::default() }),
                    field: vec![
                        FieldDescriptorProto {
                            name: Some("key".into()),
                            number: Some(1),
                            label: Some(Label::Optional as i32),
                            r#type: Some(PbType::String as i32),
                            ..Default::default()
                        },
                        FieldDescriptorProto {
                            name: Some("value".into()),
                            number: Some(2),
                            label: Some(Label::Optional as i32),
                            r#type: Some(PbType::Int64 as i32),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let fds_codec = ProtobufCodec::from_descriptor_set_bytes(&fds.encode_to_vec(), "MapHolder").unwrap();

    for (label, codec) in [("proto_text", &pt_codec), ("protoc_fds", &fds_codec)] {
        assert!(codec.is_map_field("kv"), "{label}: kv must be map_entry");
        let records = [
            (wire_two.as_slice(), 10i64),
            (wire_empty.as_slice(), 11i64),
            (wire_default_entry.as_slice(), 12i64),
        ];
        // BinaryView roundtrip
        let decoded = codec.decode_batch(&records, &pt_schema, 1, 1, 1).unwrap();
        assert_eq!(decoded.batch.dlq_count(), 0, "{label} BinaryView decode dlq");
        let bv = decoded.batch.payload.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap();
        assert!(bv.value(1).is_empty(), "{label} empty map must decode to b\"\"");
        assert_eq!(bv.value(2), &[0x00], "{label} 1 zero-byte entry must decode to b\"\\x00\"");
        let encoded = codec.encode_batch(&decoded, &[]).unwrap();
        assert_eq!(encoded[0].value.as_deref(), Some(wire_two.as_slice()), "{label} 2-entry wire roundtrip");
        assert_eq!(encoded[1].value.as_deref(), Some(wire_empty.as_slice()), "{label} empty map must emit 0 fields");
        assert_eq!(encoded[2].value.as_deref(), Some(wire_default_entry.as_slice()), "{label} default entry wire roundtrip");

        // Binary (non-View) roundtrip
        let bin_schema = Arc::new(Schema::new(vec![Field::new("kv", DataType::Binary, true)]));
        let bin_rb = RecordBatch::try_new(
            bin_schema,
            vec![Arc::new(BinaryArray::from_iter_values([bv.value(0), bv.value(1), bv.value(2)]))],
        )
        .unwrap();
        let bin_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 3), bin_rb, None, None).unwrap(),
        );
        let bin_enc = codec.encode_batch(&bin_cb, &[]).unwrap();
        assert_eq!(bin_enc[0].value.as_deref(), Some(wire_two.as_slice()), "{label} Binary 2-entry roundtrip");
        assert_eq!(bin_enc[1].value.as_deref(), Some(wire_empty.as_slice()), "{label} Binary empty roundtrip");
        assert_eq!(bin_enc[2].value.as_deref(), Some(wire_default_entry.as_slice()), "{label} Binary default roundtrip");

        // Utf8View roundtrip
        let str_schema = Arc::new(Schema::new(vec![Field::new("kv", DataType::Utf8View, true)]));
        let str_dec = codec.decode_batch(&records, &str_schema, 1, 1, 2).unwrap();
        assert_eq!(str_dec.batch.dlq_count(), 0, "{label} Utf8View decode dlq");
        let sv = str_dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(sv.value(1), "[]");
        assert_eq!(sv.value(2), "[\"0x\"]");
        let str_enc = codec.encode_batch(&str_dec, &[]).unwrap();
        assert_eq!(str_enc[0].value.as_deref(), Some(wire_two.as_slice()), "{label} Utf8View 2-entry roundtrip");
        assert_eq!(str_enc[1].value.as_deref(), Some(wire_empty.as_slice()), "{label} Utf8View empty roundtrip");
        assert_eq!(str_enc[2].value.as_deref(), Some(wire_default_entry.as_slice()), "{label} Utf8View default roundtrip");

        // Re-decode encoded bytes verifies idempotence
        let re_recs: Vec<(&[u8], i64)> = encoded.iter().enumerate().map(|(i, m)| (m.value.as_deref().unwrap(), i as i64)).collect();
        let re_dec = codec.decode_batch(&re_recs, &pt_schema, 1, 1, 3).unwrap();
        assert_eq!(re_dec.batch.dlq_count(), 0);
        let bv2 = re_dec.batch.payload.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for r in 0..3 {
            assert_eq!(bv2.value(r), bv.value(r));
        }

        // NULL BinaryView emits 0 wire fields cleanly
        let null_rb = RecordBatch::try_new(
            Arc::clone(&pt_schema),
            vec![Arc::new(BinaryViewArray::from(vec![None::<&[u8]>]))],
        )
        .unwrap();
        let null_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), null_rb, None, None).unwrap(),
        );
        assert_eq!(codec.encode_batch(&null_cb, &[]).unwrap()[0].value.as_deref(), Some(&[][..]));

        // Corrupt BinaryView framing -> fail closed Err(InvalidInput)
        for bad in [
            vec![0x80u8],
            vec![0x05, 0x01, 0x02],
            vec![0x01, 0xAA, 0x04, 0xBB],
            vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02],
        ] {
            let bad_rb = RecordBatch::try_new(
                Arc::clone(&pt_schema),
                vec![Arc::new(BinaryViewArray::from(vec![Some(bad.as_slice())]))],
            )
            .unwrap();
            let bad_cb = ChangelogBatch::from_deltaring(
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), bad_rb, None, None).unwrap(),
            );
            let err = codec.encode_batch(&bad_cb, &[]).unwrap_err();
            assert!(matches!(err, ConnectorError::InvalidInput(_)), "{label} bad bin {bad:?} got {err:?}");
        }

        // Corrupt Utf8View JSON/hex -> fail closed Err(InvalidInput)
        for bad in ["not_json", "{}", "[123]", "[\"0xZZ\"]", "[\"0x123\"]"] {
            let bad_rb = RecordBatch::try_new(
                Arc::clone(&str_schema),
                vec![Arc::new(StringViewArray::from(vec![Some(bad)]))],
            )
            .unwrap();
            let bad_cb = ChangelogBatch::from_deltaring(
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), bad_rb, None, None).unwrap(),
            );
            let err = codec.encode_batch(&bad_cb, &[]).unwrap_err();
            assert!(matches!(err, ConnectorError::InvalidInput(_)), "{label} bad str {bad:?} got {err:?}");
        }

        // Incompatible Arrow column type -> fail closed Err(InvalidInput)
        let int_schema = Arc::new(Schema::new(vec![Field::new("kv", DataType::Int64, true)]));
        let int_rb = RecordBatch::try_new(int_schema, vec![Arc::new(Int64Array::from(vec![42]))]).unwrap();
        let int_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), int_rb, None, None).unwrap(),
        );
        assert!(matches!(codec.encode_batch(&int_cb, &[]), Err(ConnectorError::InvalidInput(_))));
    }
}

#[test]
fn r4_p1_3_avro_and_protobuf_superset_sanitized_schema_no_column_swap_or_drop() {
    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("a-b", DataType::Int64, true),
        Field::new("a_b", DataType::Int64, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![Arc::new(Int64Array::from(vec![111])), Arc::new(Int64Array::from(vec![222]))],
    )
    .unwrap();
    let cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1), rb, None, None).unwrap(),
    );

    // Avro superset wire schema ["a_b", "a_b_2", "extra"]
    let avro_schema = r#"{
        "type":"record","name":"Sup",
        "fields":[
            {"name":"a_b","type":["null","long"],"default":null},
            {"name":"a_b_2","type":["null","long"],"default":null},
            {"name":"extra","type":["null","long"],"default":null}
        ]
    }"#;
    let avro = AvroWireCodec::from_schema_json(avro_schema).unwrap();
    let avro_enc = avro.encode_batch(&cb, &[]).unwrap();
    let avro_raw = avro_enc[0].value.as_deref().unwrap();
    let avro_dec = avro.decode_batch(&[(avro_raw, 1)], &arrow_schema, 1, 1, 2).unwrap();
    assert_eq!(avro_dec.batch.dlq_count(), 0);
    assert_eq!(avro_dec.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 111);
    assert_eq!(avro_dec.batch.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 222);

    // Protobuf superset wire schema ["a_b", "a_b_2", "extra"]
    let proto_src = r#"
        syntax = "proto3";
        message Sup {
            int64 a_b = 1;
            int64 a_b_2 = 2;
            int64 extra = 3;
        }
    "#;
    let (pb, _, _) = compile_proto_text_to_codec(proto_src, Some("Sup")).unwrap();
    let pb_enc = pb.encode_batch(&cb, &[]).unwrap();
    let pb_raw = pb_enc[0].value.as_deref().unwrap();
    let pb_dec = pb.decode_batch(&[(pb_raw, 1)], &arrow_schema, 1, 1, 2).unwrap();
    assert_eq!(pb_dec.batch.dlq_count(), 0);
    assert_eq!(pb_dec.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 111);
    assert_eq!(pb_dec.batch.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 222);
}
