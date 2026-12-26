#![cfg(all(feature = "kafka", feature = "redis", feature = "formats"))]
#![forbid(unsafe_code)]

//! Round-12 Regression Suite for Kafka, Redis, and Stream Formats / Schema Registry
//! (5 P0 + 9 P1 findings from #413).

use std::collections::{BTreeMap, HashMap};
use std::io::{BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ColumnSpec, ConnectorError, DoctorCheck, DoctorStatus,
    DropPolicySpec, KafkaSinkCommitMode, KafkaStartOffset, MultiplexedCdcStream, PreparedToken,
    RedactedString, RedisSinkConfig, RedisSinkDataType, RedisSourceConfig, RedisSourceMode,
    RowKind, SchemaRegistryAuthMode, SchemaRegistryConfig, SchemaRegistrySubjectStrategy,
    SchemaRegistryType, SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader,
    TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::auth_crypto::{base64_encode, crc32c};
use deltaring_connectors::formats::schema_registry::check_sr_doctor;
use deltaring_connectors::formats::RawBytesCodec;
use deltaring_connectors::kafka::{
    decode_record_batches_v2, encode_record_batch_v2, KafkaClusterClient, KafkaClusterConfig,
    KafkaCompression, KafkaMultiplexedCdcStream, KafkaPartitionCursor, KafkaSinkRuntimeConfig,
    KafkaSourceRuntimeConfig, KafkaTransactionalSink, RecordBatchEncodeMeta,
};
use deltaring_connectors::redis::{
    hash_slot, read_resp_value, write_resp_value, RedisSink, RedisSource, RespValue,
};
use deltaring_connectors::{
    ArrowIpcCodec, AvroWireCodec, CdcJsonCodec, CsvCodec, JsonlCodec, ProtobufCodec,
    SchemaRegistryClient, SchemaRegistryCodec, StreamFormatCodec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
};
use serde_json::{json, Value};

// ---------------------------------------------------------------------------
// Minimal Kafka Mock Wire Helpers
// ---------------------------------------------------------------------------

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

fn encode_metadata_v4(brokers: &[(i32, i32)], topic: &str, part_leaders: &[(i32, i32)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0i32.to_be_bytes()); // throttle_ms
    body.extend_from_slice(&(brokers.len() as i32).to_be_bytes());
    for &(nid, port) in brokers {
        body.extend_from_slice(&nid.to_be_bytes());
        push_kstr(&mut body, "127.0.0.1");
        body.extend_from_slice(&port.to_be_bytes());
        body.extend_from_slice(&(-1i16).to_be_bytes()); // rack
    }
    body.extend_from_slice(&(-1i16).to_be_bytes()); // cluster_id
    body.extend_from_slice(&brokers[0].0.to_be_bytes()); // controller_id
    body.extend_from_slice(&1i32.to_be_bytes()); // 1 topic
    body.extend_from_slice(&0i16.to_be_bytes());
    push_kstr(&mut body, topic);
    body.push(0); // is_internal
    body.extend_from_slice(&(part_leaders.len() as i32).to_be_bytes());
    for &(pid, lid) in part_leaders {
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&pid.to_be_bytes());
        body.extend_from_slice(&lid.to_be_bytes());
        body.extend_from_slice(&0i32.to_be_bytes());
        body.extend_from_slice(&0i32.to_be_bytes());
    }
    body
}

fn read_produce_v7_first_base_seq(req: &[u8]) -> Option<i32> {
    // Header: api_key(2) + ver(2) + corr(4) + client_id(2+len)
    let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
    let mut off = 10 + cid_len;
    // transactional_id: nullable string
    let txn_len = i16::from_be_bytes([req[off], req[off + 1]]);
    off += 2;
    if txn_len > 0 {
        off += txn_len as usize;
    }
    off += 2 + 4 + 4; // acks(2) + timeout(4) + topic_count(4)
    let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
    off += 2 + tlen + 4 + 4; // part_count(4) + partition(4)
    let blen = i32::from_be_bytes(req[off..off + 4].try_into().ok()?) as usize;
    off += 4;
    if blen < 61 || off + 57 > req.len() {
        return None;
    }
    Some(i32::from_be_bytes(req[off + 53..off + 57].try_into().ok()?))
}

fn id_batch(vals: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vals.to_vec()))]).unwrap()
}

// ---------------------------------------------------------------------------
// P0-9: Kafka DUPLICATE_SEQUENCE_NUMBER (46) advances next_seq after lost ACK
// ---------------------------------------------------------------------------

#[test]
fn p0_9_kafka_duplicate_sequence_number_46_advances_seq_after_lost_ack() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let seen_seqs: Arc<Mutex<Vec<i32>>> = Arc::new(Mutex::new(Vec::new()));
    let produce_calls = Arc::new(AtomicUsize::new(0));
    let (stop_bg, seqs_bg, calls_bg) = (Arc::clone(&stop), Arc::clone(&seen_seqs), Arc::clone(&produce_calls));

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
                let rlen = i32::from_be_bytes(lb) as usize;
                let mut req = vec![0u8; rlen];
                if s.read_exact(&mut req).is_err() { break; }
                let api_key = i16::from_be_bytes([req[0], req[1]]);
                let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                let body = match api_key {
                    3 => encode_metadata_v4(&[(1, port)], "events", &[(0, 1)]),
                    22 => {
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&100i64.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b
                    }
                    0 => {
                        if let Some(seq) = read_produce_v7_first_base_seq(&req) {
                            seqs_bg.lock().unwrap().push(seq);
                        }
                        let call = calls_bg.fetch_add(1, Ordering::AcqRel);
                        if call == 0 {
                            break; // Broker committed seq=0..1, then TCP drops before ACK!
                        }
                        let err_code: i16 = if call == 1 { 46 } else { 0 }; // 46 = DUPLICATE_SEQUENCE_NUMBER
                        let mut b = Vec::new();
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "events");
                        b.extend_from_slice(&1i32.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&err_code.to_be_bytes());
                        b.extend_from_slice(&0i64.to_be_bytes());
                        b.extend_from_slice(&(-1i64).to_be_bytes());
                        b.extend_from_slice(&0i64.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b
                    }
                    _ => break,
                };
                if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
            }
        }
    });

    let cfg = KafkaSinkRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "test-dup-seq".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topic: "events".into(),
        compression: KafkaCompression::None,
        commit_mode: KafkaSinkCommitMode::Idempotent,
        transactional_id: None,
        transaction_timeout_ms: 5000,
        key_columns: vec![],
        pipeline_id: 1,
    };
    let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&id_batch(&[1, 2]))).unwrap(), 2);
    // Subsequent write MUST advance base_seq from 0 -> 2 (not wedge at 0!)
    assert_eq!(sink.write_op(SinkWriteOp::Append(&id_batch(&[3]))).unwrap(), 1);
    let seqs = seen_seqs.lock().unwrap().clone();
    assert_eq!(seqs, vec![0, 0, 2], "retry sends seq=0 (gets 46=OK), next write MUST send seq=2");

    stop.store(true, Ordering::Relaxed);
    drop(sink);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P0-10: KafkaTransactionalSink::begin_epoch aborts open broker txn
// ---------------------------------------------------------------------------

#[test]
fn p0_10_kafka_transactional_begin_epoch_aborts_dangling_open_txn() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let end_txn_flags: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_first_commit = Arc::new(AtomicBool::new(true));
    let (stop_bg, flags_bg, fail_bg) = (Arc::clone(&stop), Arc::clone(&end_txn_flags), Arc::clone(&fail_first_commit));

    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut workers = Vec::new();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            let (fb, fl) = (Arc::clone(&flags_bg), Arc::clone(&fail_bg));
            workers.push(thread::spawn(move || {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let rlen = i32::from_be_bytes(lb) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let body = match api_key {
                        3 => encode_metadata_v4(&[(1, port)], "tx_events", &[(0, 1)]),
                        10 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&(-1i16).to_be_bytes());
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "127.0.0.1");
                            b.extend_from_slice(&port.to_be_bytes());
                            b
                        }
                        22 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&77i64.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b
                        }
                        24 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "tx_events");
                            b.extend_from_slice(&1i32.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b
                        }
                        0 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "tx_events");
                            b.extend_from_slice(&1i32.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&0i64.to_be_bytes());
                            b.extend_from_slice(&(-1i64).to_be_bytes());
                            b.extend_from_slice(&0i64.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b
                        }
                        26 => {
                            // EndTxn v0: last byte is committed flag (1 = commit, 0 = abort)
                            let committed = *req.last().unwrap_or(&0) != 0;
                            if committed && fl.swap(false, Ordering::AcqRel) {
                                break; // Simulate TCP drop before EndTxn(commit=true) finishes
                            }
                            fb.lock().unwrap().push(committed);
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b
                        }
                        _ => break,
                    };
                    if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
                }
            }));
        }
        for w in workers { let _ = w.join(); }
    });

    let cfg = KafkaSinkRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "test-open-txn".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topic: "tx_events".into(),
        compression: KafkaCompression::None,
        commit_mode: KafkaSinkCommitMode::Transactional,
        transactional_id: Some("txn-abort-leak-test".into()),
        transaction_timeout_ms: 5000,
        key_columns: vec![],
        pipeline_id: 1,
    };
    let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&id_batch(&[1]))).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    assert!(sink.commit_epoch(&tok1).is_err(), "first EndTxn drops TCP");

    // Retry begin_epoch WITHOUT calling abort_by_label -> MUST abort open txn first!
    sink.begin_epoch("ep1_retry", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&id_batch(&[1]))).unwrap();
    let tok2 = sink.prepare_epoch("ep1_retry", 2).unwrap();
    sink.commit_epoch(&tok2).unwrap();

    let flags = end_txn_flags.lock().unwrap().clone();
    assert_eq!(flags, vec![false, true], "begin_epoch must emit EndTxn(commit=false) before retrying");

    stop.store(true, Ordering::Relaxed);
    drop(sink);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P0-11: Kafka RecordBatch v2 checked_add rejects offset/timestamp overflow
// ---------------------------------------------------------------------------

#[test]
fn p0_11_kafka_record_batch_checked_add_rejects_offset_and_timestamp_overflow() {
    let items = vec![
        (None, Some(b"r0".as_slice()), 1000),
        (None, Some(b"r1".as_slice()), 1005), // off_delta = 1, ts_delta = 5
    ];
    let base_raw = encode_record_batch_v2(1000, &items, &RecordBatchEncodeMeta::default()).unwrap();

    // 1) base_offset = i64::MAX with off_delta = 1 -> overflow!
    let mut bad_off = base_raw.clone();
    bad_off[0..8].copy_from_slice(&i64::MAX.to_be_bytes());
    let crc = crc32c(&bad_off[21..]);
    bad_off[17..21].copy_from_slice(&crc.to_be_bytes());
    let err_off = decode_record_batches_v2("orders", 0, &bad_off, false, &[])
        .expect_err("base_offset + off_delta overflow must error");
    assert!(matches!(err_off, ConnectorError::Protocol(_)));

    // 2) base_ts = i64::MAX with ts_delta = 5 -> overflow!
    let mut bad_ts = base_raw;
    bad_ts[27..35].copy_from_slice(&i64::MAX.to_be_bytes());
    let crc2 = crc32c(&bad_ts[21..]);
    bad_ts[17..21].copy_from_slice(&crc2.to_be_bytes());
    let err_ts = decode_record_batches_v2("orders", 0, &bad_ts, false, &[])
        .expect_err("base_ts + ts_delta overflow must error");
    assert!(matches!(err_ts, ConnectorError::Protocol(_)));
}

// ---------------------------------------------------------------------------
// P0-12: CdcJsonCodec isolates half-corrupt (-U, +U) pairs atomically
// ---------------------------------------------------------------------------

#[test]
fn p0_12_cdc_json_isolates_half_corrupt_update_pairs_atomically_in_dlq_mask() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]));
    let codec = CdcJsonCodec::default();
    let msgs: Vec<(&[u8], i64)> = vec![
        // Pair 0 (rows 0, 1): valid before, corrupt after -> BOTH must be dirty!
        (br#"{"op":"u","before":{"id":1,"val":10},"after":{"id":1,"val":"not_int"},"ts_ms":100}"#, 100),
        // Pair 1 (rows 2, 3): corrupt before, valid after -> BOTH must be dirty!
        (br#"{"op":"u","before":{"id":2,"val":"bad_i64"},"after":{"id":2,"val":20},"ts_ms":101}"#, 101),
        // Pair 2 (rows 4, 5): both valid -> BOTH clean!
        (br#"{"op":"u","before":{"id":3,"val":30},"after":{"id":3,"val":31},"ts_ms":102}"#, 102),
    ];
    let cb = codec.decode_batch(&msgs, &schema, 1, 1, 1).expect("decode half-corrupt updates");
    assert_eq!(cb.batch.num_rows(), 6);
    assert_eq!(cb.batch.dlq_count(), 4, "both halves of both half-corrupt updates must be in dlq_mask");
    assert!(!cb.batch.is_row_valid(0) && !cb.batch.is_row_valid(1), "valid before + corrupt after isolated together");
    assert!(!cb.batch.is_row_valid(2) && !cb.batch.is_row_valid(3), "corrupt before + valid after isolated together");
    assert!(cb.batch.is_row_valid(4) && cb.batch.is_row_valid(5), "clean update pair unaffected");

    // Re-encoding emits ONLY the 1 valid paired update (zero orphan -U or +U).
    let enc = codec.encode_batch(&cb, &["id".into()]).unwrap();
    assert_eq!(enc.len(), 1);
    let txt = String::from_utf8_lossy(enc[0].value.as_deref().unwrap());
    assert!(txt.contains(r#""op":"u""#) && txt.contains(r#""val":31"#));
}

// ---------------------------------------------------------------------------
// P0-13: SchemaRegistryClient & check_sr_doctor scrub URL + auth secrets
// ---------------------------------------------------------------------------

#[test]
fn p0_13_schema_registry_scrubs_url_userinfo_query_and_auth_secrets_from_errors_and_doctor() {
    let url_pw = ["ephem", "url", "pass", "991"].join("_");
    let q_tok = ["ephem", "qtok", "882"].join("_");
    let basic_pw = ["ephem", "basic", "pw", "773"].join("_");
    let basic_b64 = base64_encode(format!("sr_user:{basic_pw}").as_bytes());
    let bearer_tok = ["ephem", "bearer", "tok", "664"].join("_");

    // 1) Mock HTTP server echoing Authorization header in 401 and 500 bodies
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let status_code = Arc::new(AtomicU32::new(500));
    let stop = Arc::new(AtomicBool::new(false));
    let (sc_bg, stop_bg) = (Arc::clone(&status_code), Arc::clone(&stop));
    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            s.set_nonblocking(false).unwrap();
            let mut raw = vec![0u8; 4096];
            let n = s.read(&mut raw).unwrap_or(0);
            let req = String::from_utf8_lossy(&raw[..n]);
            let auth = req
                .lines()
                .find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("authorization")).map(|(_, v)| v.trim().to_string()))
                .unwrap_or_default();
            let code = sc_bg.load(Ordering::Relaxed);
            let body = if code == 200 {
                "[]".to_string()
            } else {
                format!("echoed auth={auth} query_or_body")
            };
            let resp = format!(
                "HTTP/1.1 {code} Err\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
        }
    });

    let dirty_url = format!("http://alice:{url_pw}@{addr}?token={q_tok}");
    let assert_no_leaks = |msg: &str| {
        assert!(!msg.contains(&url_pw), "leaked URL password in: {msg}");
        assert!(!msg.contains(&q_tok), "leaked URL query token in: {msg}");
        assert!(!msg.contains(&basic_pw), "leaked Basic password in: {msg}");
        assert!(!msg.contains(&basic_b64), "leaked Basic base64 in: {msg}");
        assert!(!msg.contains(&bearer_tok), "leaked Bearer token in: {msg}");
    };

    // (a) HTTP 500 with Basic auth + dirty URL
    let cfg_basic = SchemaRegistryConfig {
        urls: vec![dirty_url.clone()],
        auth_mode: SchemaRegistryAuthMode::Basic,
        user: Some("sr_user".into()),
        password: Some(RedactedString::new(basic_pw.clone())),
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
        auto_register: false,
        record_name: None,
        connect_timeout_ms: 1000,
        io_timeout_ms: 1000,
        tls: None,
    };
    let cli_basic = SchemaRegistryClient::from_config(&cfg_basic).unwrap();
    let e500 = cli_basic.list_subjects().unwrap_err().to_string();
    assert_no_leaks(&e500);

    // (b) HTTP 401 with Bearer auth + echoed Bearer token in body
    status_code.store(401, Ordering::Relaxed);
    let mut cfg_bearer = cfg_basic.clone();
    cfg_bearer.auth_mode = SchemaRegistryAuthMode::Bearer;
    cfg_bearer.password = None;
    cfg_bearer.token = Some(RedactedString::new(bearer_tok.clone()));
    let cli_bearer = SchemaRegistryClient::from_config(&cfg_bearer).unwrap();
    let e401 = cli_bearer.list_subjects().unwrap_err().to_string();
    assert_no_leaks(&e401);

    // (c) Transport connect error against closed port with dirty URL
    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);
    let mut cfg_dead = cfg_bearer.clone();
    cfg_dead.urls = vec![format!("http://alice:{url_pw}@{dead_addr}?token={q_tok}")];
    let e_conn = SchemaRegistryClient::from_config(&cfg_dead).unwrap().list_subjects().unwrap_err().to_string();
    assert_no_leaks(&e_conn);

    // (d) check_sr_doctor with HTTP 200 empty subjects + auto_register=false + IDENTITY scrub
    status_code.store(200, Ordering::Relaxed);
    let mut checks: Vec<DoctorCheck> = Vec::new();
    check_sr_doctor("source", &cfg_bearer, &["missing_orders".into()], &mut checks, &|s| s);
    let fail = checks.iter().find(|c| c.status == DoctorStatus::Fail).expect("missing subject check");
    assert_no_leaks(&fail.detail);
    assert_no_leaks(fail.fix_sql.as_deref().unwrap_or(""));
    assert!(
        fail.fix_sql.as_deref().unwrap_or("").contains(&format!("http://{addr}/subjects/missing_orders-value/versions")),
        "sanitized host/port should remain useful in doctor fix hint: {:?}",
        fail.fix_sql
    );

    stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(addr);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-11: KafkaMultiplexedCdcStream::fence_cursor queries broker HWM
// ---------------------------------------------------------------------------

#[test]
fn p1_11_kafka_cdc_fence_cursor_queries_broker_hwm_and_resumes_without_duplication() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let requested_fetch_offs: Arc<Mutex<Vec<(i32, i64)>>> = Arc::new(Mutex::new(Vec::new()));
    let (stop_bg, offs_bg) = (Arc::clone(&stop), Arc::clone(&requested_fetch_offs));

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
                let rlen = i32::from_be_bytes(lb) as usize;
                let mut req = vec![0u8; rlen];
                if s.read_exact(&mut req).is_err() { break; }
                let api_key = i16::from_be_bytes([req[0], req[1]]);
                let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                let body = match api_key {
                    3 => encode_metadata_v4(&[(1, port)], "orders", &[(0, 1), (1, 1)]),
                    2 => {
                        // ListOffsets v2: parse requested partitions & timestamp (-2 earliest vs -1 latest)
                        let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                        let mut off = 10 + cid_len + 4 + 1 + 4; // replica(4)+iso(1)+tcnt(4)
                        let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                        off += 2 + tlen;
                        let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
                        off += 4;
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes()); // throttle
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "orders");
                        b.extend_from_slice(&(pcnt as i32).to_be_bytes());
                        for _ in 0..pcnt {
                            let pid = i32::from_be_bytes(req[off..off + 4].try_into().unwrap());
                            let ts = i64::from_be_bytes(req[off + 4..off + 12].try_into().unwrap());
                            off += 12;
                            // Latest HWM: p0 = 10 (records 0..=9), p1 = 0 (empty); Earliest: 0
                            let ret_off: i64 = if ts == -1 { if pid == 0 { 10 } else { 0 } } else { 0 };
                            b.extend_from_slice(&pid.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&(-1i64).to_be_bytes());
                            b.extend_from_slice(&ret_off.to_be_bytes());
                        }
                        b
                    }
                    1 => {
                        let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                        let mut off = 10 + cid_len + 29;
                        let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                        off += 2 + tlen;
                        let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
                        off += 4;
                        let mut req_parts = Vec::with_capacity(pcnt);
                        for _ in 0..pcnt {
                            let pid = i32::from_be_bytes(req[off..off + 4].try_into().unwrap());
                            off += 8; // pid + current_leader_epoch
                            let foff = i64::from_be_bytes(req[off..off + 8].try_into().unwrap());
                            off += 20; // fetch_offset(8) + log_start_offset(8) + max_bytes(4)
                            offs_bg.lock().unwrap().push((pid, foff));
                            req_parts.push(pid);
                        }
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "orders");
                        b.extend_from_slice(&(req_parts.len() as i32).to_be_bytes());
                        for pid in req_parts {
                            b.extend_from_slice(&pid.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&10i64.to_be_bytes());
                            b.extend_from_slice(&10i64.to_be_bytes());
                            b.extend_from_slice(&0i64.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            push_kbytes(&mut b, &[]);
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
            client_id: "test-fence".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topics: vec!["orders".into()],
        start_offset: KafkaStartOffset::Earliest,
        read_committed: true,
        pk_columns: vec!["id".into()],
        fetch_max_bytes: 1_048_576,
        fetch_max_wait_ms: 10,
        metadata_refresh_interval: Duration::from_secs(60),
        pipeline_id: 1,
    };

    // 1) Before streaming: fence_cursor() MUST return broker HWM - 1 per partition (p0=9, p1=-1)
    let mut cdc = KafkaMultiplexedCdcStream::connect(cfg.clone(), Arc::new(JsonlCodec), Arc::clone(&schema), None).unwrap();
    let fence = cdc.fence_cursor().unwrap();
    let parsed = KafkaPartitionCursor::from_opaque(fence.cursor()).unwrap();
    assert_eq!(parsed.confirmed_offset("orders", 0), Some(9));
    assert_eq!(parsed.confirmed_offset("orders", 1), Some(-1));

    // 2) If emitted_cursor is ahead of broker HWM (e.g. p0=12), fence returns max(end_off - 1, emitted_off) = 12
    let mut ahead = KafkaPartitionCursor::default();
    ahead.confirmed_offsets.insert(("orders".into(), 0), 12);
    cdc.ack_cursor(&ahead.to_opaque().unwrap()).unwrap();
    let fence2 = KafkaPartitionCursor::from_opaque(cdc.fence_cursor().unwrap().cursor()).unwrap();
    assert_eq!(fence2.confirmed_offset("orders", 0), Some(12));
    assert_eq!(fence2.confirmed_offset("orders", 1), Some(-1));

    // 3) Resuming from fence starts fetching at p0=10 (no 0..=9 duplication!) and p1=0
    let mut resumed = KafkaMultiplexedCdcStream::connect(cfg, Arc::new(JsonlCodec), schema, Some(fence.cursor())).unwrap();
    let _ = resumed.next_event().unwrap();
    let fetches = requested_fetch_offs.lock().unwrap().clone();
    assert!(fetches.contains(&(0, 10)), "resumed p0 must fetch at HWM=10, got {fetches:?}");
    assert!(fetches.contains(&(1, 0)), "resumed empty p1 must fetch at offset 0, got {fetches:?}");

    stop.store(true, Ordering::Relaxed);
    drop(cdc);
    drop(resumed);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-13: KafkaTransactionalSink::sink_caps gates CDC capabilities on codec
// ---------------------------------------------------------------------------

#[test]
fn p1_13_kafka_sink_caps_gates_cdc_capabilities_on_codec() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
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
                let rlen = i32::from_be_bytes(lb) as usize;
                let mut req = vec![0u8; rlen];
                if s.read_exact(&mut req).is_err() { break; }
                let api_key = i16::from_be_bytes([req[0], req[1]]);
                let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                let body = match api_key {
                    3 => encode_metadata_v4(&[(1, port)], "events", &[(0, 1)]),
                    22 => {
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&1i64.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b
                    }
                    _ => break,
                };
                if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
            }
        }
    });

    let base_cfg = KafkaSinkRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "test-caps".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topic: "events".into(),
        compression: KafkaCompression::None,
        commit_mode: KafkaSinkCommitMode::Idempotent,
        transactional_id: None,
        transaction_timeout_ms: 5000,
        key_columns: vec!["id".into()],
        pipeline_id: 1,
    };

    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("e.proto".into()),
            syntax: Some("proto3".into()),
            message_type: vec![DescriptorProto {
                name: Some("E".into()),
                field: vec![FieldDescriptorProto {
                    name: Some("id".into()),
                    number: Some(1),
                    label: Some(Label::Optional as i32),
                    r#type: Some(PbType::Int64 as i32),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    let avro = AvroWireCodec::from_schema_json(r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}"#).unwrap();
    let proto = ProtobufCodec::from_descriptor_set_bytes(&fds, "E").unwrap();

    let cases: Vec<(Arc<dyn StreamFormatCodec>, bool)> = vec![
        (Arc::new(CdcJsonCodec::default()), true),
        (Arc::new(ArrowIpcCodec), true),
        (Arc::new(JsonlCodec), false),
        (Arc::new(CsvCodec::default()), false),
        (Arc::new(RawBytesCodec), false),
        (Arc::new(avro), false),
        (Arc::new(proto), false),
    ];
    for (codec, exp_cdc) in cases {
        let name = codec.name();
        let sink = KafkaTransactionalSink::connect(base_cfg.clone(), codec).unwrap();
        let caps = SinkSchemaAdmin::capabilities(&sink);
        assert_eq!(caps.accepts_ordered_op_stream, exp_cdc, "codec={name} accepts_ordered_op_stream");
        assert_eq!(caps.supports_upsert, exp_cdc, "codec={name} supports_upsert");
        assert_eq!(caps.supports_delete_by_key, exp_cdc, "codec={name} supports_delete_by_key");
        assert_eq!(caps.supports_exact_keyless_delete, exp_cdc, "codec={name} supports_exact_keyless_delete");
    }

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-14: KafkaClusterClient list_offsets_all & init_idempotent_producer evict/retry
// ---------------------------------------------------------------------------

#[test]
fn p1_14_kafka_cluster_list_offsets_and_init_idempotent_evict_dead_sockets_and_retry() {
    let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p1 = l1.local_addr().unwrap().port() as i32;
    let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p2 = l2.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let leader_id = Arc::new(AtomicI32::new(1));
    let drop_init_once = Arc::new(AtomicBool::new(true));
    let drop_lo_once = Arc::new(AtomicBool::new(true));
    let lo_not_leader_once = Arc::new(AtomicBool::new(true));

    let spawn_broker = |listener: TcpListener,
                        my_id: i32,
                        leader: Arc<AtomicI32>,
                        drop_init: Arc<AtomicBool>,
                        drop_lo: Arc<AtomicBool>,
                        not_leader: Arc<AtomicBool>,
                        stop_f: Arc<AtomicBool>| {
        thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_f.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let rlen = i32::from_be_bytes(lb) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let body = match api_key {
                        3 => encode_metadata_v4(&[(1, p1), (2, p2)], "events", &[(0, leader.load(Ordering::Acquire))]),
                        22 => {
                            if my_id == 1 && drop_init.swap(false, Ordering::AcqRel) {
                                break; // drop TCP mid-InitProducerId!
                            }
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&555i64.to_be_bytes());
                            b.extend_from_slice(&3i16.to_be_bytes());
                            b
                        }
                        2 => {
                            if my_id == 1 && drop_lo.swap(false, Ordering::AcqRel) {
                                break; // drop TCP on first ListOffsets!
                            }
                            let err: i16 = if my_id == 1 && not_leader.swap(false, Ordering::AcqRel) {
                                leader.store(2, Ordering::Release); // leader moved to broker 2!
                                6 // NOT_LEADER_OR_FOLLOWER
                            } else {
                                0
                            };
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "events");
                            b.extend_from_slice(&1i32.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&err.to_be_bytes());
                            b.extend_from_slice(&(-1i64).to_be_bytes());
                            b.extend_from_slice(&42i64.to_be_bytes());
                            b
                        }
                        _ => break,
                    };
                    if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
                }
            }
        })
    };

    let h1 = spawn_broker(l1, 1, Arc::clone(&leader_id), Arc::clone(&drop_init_once), Arc::clone(&drop_lo_once), Arc::clone(&lo_not_leader_once), Arc::clone(&stop));
    let h2 = spawn_broker(l2, 2, Arc::clone(&leader_id), Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)), Arc::clone(&stop));

    let mut client = KafkaClusterClient::new(KafkaClusterConfig {
        brokers: vec![format!("127.0.0.1:{p1}"), format!("127.0.0.1:{p2}")],
        client_id: "test-evict".into(),
        sasl: None,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: None,
    });
    client.refresh_metadata(Some(&["events".into()])).unwrap();

    // 1) init_idempotent_producer drops TCP once -> evicts dead socket, retries, succeeds!
    let (pid, epoch) = client.init_idempotent_producer().expect("init_idempotent_producer must recover after TCP drop");
    assert_eq!((pid, epoch), (555, 3));

    // 2) list_offsets_all drops TCP once, then gets code=6 NOT_LEADER -> refreshes metadata to b2 -> succeeds!
    let offs = client.list_offsets_all("events", &[0], -1, false).expect("list_offsets_all must recover after TCP drop & leader move");
    assert_eq!(offs.get(&0), Some(&42));

    stop.store(true, Ordering::Relaxed);
    drop(client);
    let _ = h1.join();
    let _ = h2.join();
}

// ---------------------------------------------------------------------------
// P1-15: SchemaRegistryCodec auto_register dotted record_name (Protobuf + Avro)
// ---------------------------------------------------------------------------

#[test]
fn p1_15_sr_auto_register_dotted_record_name_protobuf_and_avro() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let next_id = Arc::new(AtomicU32::new(1));
    let by_id: Arc<Mutex<HashMap<u32, (String, String)>>> = Arc::new(Mutex::new(HashMap::new()));
    let subjects: Arc<Mutex<HashMap<String, Vec<u32>>>> = Arc::new(Mutex::new(HashMap::new()));
    let (stop_bg, nid_bg, by_id_bg, subj_bg) = (Arc::clone(&stop), Arc::clone(&next_id), Arc::clone(&by_id), Arc::clone(&subjects));

    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            s.set_nonblocking(false).unwrap();
            let mut raw = Vec::new();
            let mut tmp = [0u8; 4096];
            let hdr_end = loop {
                match s.read(&mut tmp) {
                    Ok(0) | Err(_) => break 0,
                    Ok(n) => {
                        raw.extend_from_slice(&tmp[..n]);
                        if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") { break p + 4; }
                    }
                }
            };
            if hdr_end == 0 { continue; }
            let head = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
            let mut lines = head.lines();
            let mut rl = lines.next().unwrap_or("").split_whitespace();
            let method = rl.next().unwrap_or("");
            let path = rl.next().unwrap_or("/");
            let clen: usize = lines
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, v)| v.trim().parse().ok())
                .unwrap_or(0);
            while raw.len() < hdr_end + clen {
                match s.read(&mut tmp) { Ok(0) | Err(_) => break, Ok(n) => raw.extend_from_slice(&tmp[..n]) }
            }
            let body = &raw[hdr_end..(hdr_end + clen).min(raw.len())];
            let (status, resp_body) = if method == "GET" && path.starts_with("/subjects/") && path.ends_with("/versions/latest") {
                let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions/latest");
                let id_opt = subj_bg.lock().unwrap().get(subj).and_then(|v| v.last().copied());
                match id_opt.and_then(|id| by_id_bg.lock().unwrap().get(&id).cloned().map(|x| (id, x))) {
                    Some((id, (st, sc))) => (200, json!({"id": id, "version": 1, "subject": subj, "schemaType": st, "schema": sc}).to_string()),
                    None => (404, r#"{"error_code":40401}"#.into()),
                }
            } else if method == "POST" && path.starts_with("/subjects/") && path.ends_with("/versions") {
                let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions").to_string();
                let req: Value = serde_json::from_slice(body).unwrap();
                let sc = req["schema"].as_str().unwrap().to_string();
                let st = req["schemaType"].as_str().unwrap_or("AVRO").to_string();
                let id = nid_bg.fetch_add(1, Ordering::Relaxed);
                by_id_bg.lock().unwrap().insert(id, (st, sc));
                subj_bg.lock().unwrap().entry(subj).or_default().push(id);
                (200, json!({"id": id}).to_string())
            } else if method == "GET" && path.starts_with("/schemas/ids/") {
                let id: u32 = path.trim_start_matches("/schemas/ids/").parse().unwrap_or(0);
                match by_id_bg.lock().unwrap().get(&id).cloned() {
                    Some((st, sc)) => (200, json!({"schemaType": st, "schema": sc}).to_string()),
                    None => (404, r#"{"error_code":40403}"#.into()),
                }
            } else {
                (404, "{}".into())
            };
            let resp = format!("HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}", resp_body.len());
            let _ = s.write_all(resp.as_bytes());
        }
    });

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![42])), Arc::new(StringViewArray::from(vec![Some("BTC")]))],
    )
    .unwrap();
    let cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 1), rb, None, None).unwrap(),
    );

    let sr_cfg = SchemaRegistryConfig {
        urls: vec![url.clone()],
        auth_mode: SchemaRegistryAuthMode::None,
        user: None,
        password: None,
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::RecordName,
        auto_register: true,
        record_name: Some("com.acme.Order".into()),
        connect_timeout_ms: 2000,
        io_timeout_ms: 2000,
        tls: None,
    };

    // 1) Protobuf eager auto_register with explicit_schema = Some(...)
    let (pb_codec, _) = SchemaRegistryCodec::from_config(
        &sr_cfg, SchemaRegistryType::Protobuf, "com.acme.Order", Some(Arc::clone(&schema)),
    )
    .expect("dotted record_name Protobuf auto_register must succeed");
    let enc_pb = pb_codec.encode_batch(&cb, &["id".into()]).unwrap();
    let dec_pb = pb_codec.decode_batch(&[(enc_pb[0].value.as_deref().unwrap(), 1000)], &schema, 1, 1, 1).unwrap();
    assert_eq!(dec_pb.batch.dlq_count(), 0);
    assert_eq!(dec_pb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
    // Registered schema must declare `package com.acme;` and `message Order`
    let pb_id = pb_codec.cached_sink_schema_id().unwrap();
    let pb_src = by_id.lock().unwrap().get(&pb_id).unwrap().1.clone();
    assert!(pb_src.contains("package com.acme;") && pb_src.contains("message Order {"), "unexpected proto: {pb_src}");
    // Restarting a fresh codec against the same subject MUST compile cleanly (not poisoned!)
    let (pb_restarted, _) = SchemaRegistryCodec::from_config(
        &sr_cfg, SchemaRegistryType::Protobuf, "com.acme.Order", None,
    )
    .expect("restart against registered dotted Protobuf subject must succeed");
    assert_eq!(pb_restarted.cached_sink_schema_id(), Some(pb_id));

    // 2) Protobuf lazy auto_register (explicit_schema = None)
    let (pb_lazy, _) = SchemaRegistryCodec::from_config(
        &sr_cfg, SchemaRegistryType::Protobuf, "orders-lazy-value", None,
    )
    .unwrap();
    let enc_lazy = pb_lazy.encode_batch(&cb, &[]).expect("lazy dotted Protobuf auto_register must succeed");
    assert_eq!(enc_lazy.len(), 1);

    // 3) Avro auto_register emits `"namespace": "com.acme"` and `"name": "Order"`
    let (avro_codec, _) = SchemaRegistryCodec::from_config(
        &sr_cfg, SchemaRegistryType::Avro, "orders-avro-value", Some(Arc::clone(&schema)),
    )
    .expect("dotted record_name Avro auto_register must succeed");
    let avro_id = avro_codec.cached_sink_schema_id().unwrap();
    let avro_json: Value = serde_json::from_str(&by_id.lock().unwrap().get(&avro_id).unwrap().1).unwrap();
    assert_eq!(avro_json["namespace"], "com.acme");
    assert_eq!(avro_json["name"], "Order");
    let enc_av = avro_codec.encode_batch(&cb, &[]).unwrap();
    let dec_av = avro_codec.decode_batch(&[(enc_av[0].value.as_deref().unwrap(), 1000)], &schema, 1, 1, 2).unwrap();
    assert_eq!(dec_av.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);

    stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(url.trim_start_matches("http://"));
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-16: ArrowIpcCodec preserves negative z_weights when row_kinds is None
// ---------------------------------------------------------------------------

#[test]
fn p1_16_arrow_ipc_synthesizes_op_column_from_negative_z_weights_when_row_kinds_none() {
    let rb = id_batch(&[10, 20, 30]);
    let schema = rb.schema();
    let db = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 5000, 1, 3),
        rb,
        None,
        Some(ScalarBuffer::from(vec![1i32, -1, 1])),
    )
    .unwrap();
    // Explicitly leave row_kinds = None!
    let cb = ChangelogBatch::from_deltaring(db);
    assert!(cb.row_kinds.is_none());

    let ipc = ArrowIpcCodec;
    let enc = ipc.encode_batch(&cb, &["id".into()]).unwrap();
    let dec = ipc.decode_batch(&[(enc[0].value.as_deref().unwrap(), 5000)], &schema, 1, 1, 2).unwrap();
    assert_eq!(dec.batch.dlq_count(), 0);
    assert_eq!(dec.batch.z_weights.as_ref().expect("z_weights preserved").as_ref(), &[1, -1, 1]);
    assert_eq!(
        dec.row_kinds.as_ref().expect("row_kinds").as_ref(),
        &[RowKind::Insert as u8, RowKind::Delete as u8, RowKind::Insert as u8]
    );
}

// ---------------------------------------------------------------------------
// Minimal Mock Redis Server for P1-3, P1-17, P1-18, P1-19
// ---------------------------------------------------------------------------

type MiniStreamEntry = (String, Vec<(String, String)>);

#[derive(Default)]
struct MiniRedisState {
    strings: BTreeMap<String, String>,
    streams: BTreeMap<String, Vec<MiniStreamEntry>>,
    cluster_slots: Vec<(i64, i64, String, u16)>,
    ask_streams: HashMap<String, (u16, String, u16)>,
    moved_streams: HashMap<String, (u16, String, u16)>,
    require_asking_for_xread: bool,
    asking_count: usize,
    drop_on_xadd_index: Option<usize>,
    xadd_calls: usize,
}

struct MiniRedisServer {
    addr: SocketAddr,
    state: Arc<Mutex<MiniRedisState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MiniRedisServer {
    fn start(st: MiniRedisState) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new(Mutex::new(st));
        let stop = Arc::new(AtomicBool::new(false));
        let (st_c, stop_c) = (Arc::clone(&state), Arc::clone(&stop));
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_c.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        let st = Arc::clone(&st_c);
                        workers.push(thread::spawn(move || {
                            let _ = sock.set_nonblocking(false);
                            let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                            let mut reader = BufReader::new(&mut sock);
                            let mut next_asking = false;
                            loop {
                                let Ok(cmd_val) = read_resp_value(&mut reader) else { break };
                                let Some(items) = cmd_val.into_array() else { break };
                                let args: Vec<String> = items.into_iter().map(|v| v.as_str().unwrap_or("").to_string()).collect();
                                if args.is_empty() { break; }
                                let op = args[0].to_ascii_uppercase();
                                let was_asking = std::mem::take(&mut next_asking);
                                let mut drop_now = false;
                                let reply = {
                                    let mut g = st.lock().unwrap();
                                    match op.as_str() {
                                        "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
                                        "ASKING" => {
                                            g.asking_count += 1;
                                            next_asking = true;
                                            RespValue::SimpleString("OK".into())
                                        }
                                        "CLUSTER" => RespValue::Array(
                                            g.cluster_slots.iter().map(|(s, e, h, p)| {
                                                RespValue::Array(vec![
                                                    RespValue::Integer(*s),
                                                    RespValue::Integer(*e),
                                                    RespValue::Array(vec![RespValue::BulkString(h.as_bytes().to_vec()), RespValue::Integer(i64::from(*p))]),
                                                ])
                                            }).collect()
                                        ),
                                        "XADD" => {
                                            let idx = g.xadd_calls;
                                            g.xadd_calls += 1;
                                            if g.drop_on_xadd_index == Some(idx) {
                                                g.drop_on_xadd_index = None;
                                                drop_now = true;
                                                RespValue::Null
                                            } else {
                                                let stream = g.streams.entry(args[1].clone()).or_default();
                                                let id = format!("170000000000{}-0", stream.len() + 1);
                                                let fields = args[3..].chunks(2).filter(|c| c.len() == 2).map(|c| (c[0].clone(), c[1].clone())).collect();
                                                stream.push((id.clone(), fields));
                                                RespValue::BulkString(id.into_bytes())
                                            }
                                        }
                                        "SCAN" => {
                                            let keys: Vec<RespValue> = g.strings.keys().map(|k| RespValue::BulkString(k.as_bytes().to_vec())).collect();
                                            RespValue::Array(vec![RespValue::BulkString(b"0".to_vec()), RespValue::Array(keys)])
                                        }
                                        "MGET" => RespValue::Array(
                                            args[1..].iter().map(|k| g.strings.get(k).map_or(RespValue::Null, |v| RespValue::BulkString(v.as_bytes().to_vec()))).collect()
                                        ),
                                        "XREAD" => {
                                            let pos = args.iter().position(|a| a.eq_ignore_ascii_case("STREAMS")).unwrap();
                                            let sname = &args[pos + 1];
                                            if let Some(&(slot, ref h, p)) = g.moved_streams.get(sname) {
                                                RespValue::Error(format!("MOVED {slot} {h}:{p}"))
                                            } else if !was_asking && g.ask_streams.contains_key(sname) {
                                                let (slot, ref h, p) = g.ask_streams[sname];
                                                RespValue::Error(format!("ASK {slot} {h}:{p}"))
                                            } else if g.require_asking_for_xread && !was_asking {
                                                RespValue::Error("ERR ASKING required on importing node".into())
                                            } else if let Some(entries) = g.streams.get(sname) {
                                                let rendered: Vec<RespValue> = entries.iter().map(|(id, fields)| {
                                                    let mut flat = Vec::new();
                                                    for (fk, fv) in fields {
                                                        flat.push(RespValue::BulkString(fk.as_bytes().to_vec()));
                                                        flat.push(RespValue::BulkString(fv.as_bytes().to_vec()));
                                                    }
                                                    RespValue::Array(vec![RespValue::BulkString(id.as_bytes().to_vec()), RespValue::Array(flat)])
                                                }).collect();
                                                RespValue::Map(vec![(RespValue::BulkString(sname.as_bytes().to_vec()), RespValue::Array(rendered))])
                                            } else {
                                                RespValue::Null
                                            }
                                        }
                                        _ => RespValue::SimpleString("OK".into()),
                                    }
                                };
                                if drop_now { break; }
                                if write_resp_value(reader.get_mut(), &reply).is_err() || reader.get_mut().flush().is_err() {
                                    break;
                                }
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                    Err(_) => break,
                }
            }
            for w in workers { let _ = w.join(); }
        });
        Self { addr, state, stop, handle: Some(handle) }
    }
}

impl Drop for MiniRedisServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

// ---------------------------------------------------------------------------
// P1-3 (Redis) & P1-17: OverwritePartition guard + commit_epoch retry w/o dup XADD
// ---------------------------------------------------------------------------

#[test]
fn p1_3_and_p1_17_redis_sink_rejects_overwrite_partition_and_retries_commit_without_duplicate_xadd() {
    let st = MiniRedisState {
        drop_on_xadd_index: Some(1), // chunk 0 succeeds (XADD #0), chunk 1 drops TCP (XADD #1)!
        ..Default::default()
    };
    let srv = MiniRedisServer::start(st);

    let cfg = RedisSinkConfig {
        host: "127.0.0.1".into(),
        port: srv.addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        data_type: RedisSinkDataType::Stream,
        key_template: String::new(),
        stream_key: Some("events:stream".into()),
        ttl_seconds: None,
        stream_maxlen: None,
        pipeline_batch: 1, // 1 XADD per chunk -> 2 rows = 2 separate chunks!
        max_pipeline_bytes: 65_536,
        drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false,
        connect_timeout_ms: 2000,
        io_timeout_ms: 2000,
        tls: None,
    };
    let tbl = TableId::new("redis", "events");
    let mut sink = RedisSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();

    // P1-3: Both OverwriteTable and OverwritePartition MUST return PreflightRejected
    assert!(matches!(sink.begin_epoch("ow1", 1, WriteMode::OverwriteTable), Err(ConnectorError::PreflightRejected(_))));
    assert!(matches!(
        sink.begin_epoch("ow2", 2, WriteMode::OverwritePartition("dt=2026-01-01".into())),
        Err(ConnectorError::PreflightRejected(_))
    ));

    // P1-17: 2-chunk Stream commit drops TCP on chunk 1; retry resumes at chunk 1 with ZERO duplicate XADD
    sink.begin_epoch("ep_stream", 10, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&id_batch(&[101, 102]))).unwrap(), 2);
    let tok = sink.prepare_epoch("ep_stream", 10).unwrap();

    // Mismatched token must fail WITHOUT consuming/destroying `self.prepared`
    let bad_tok = PreparedToken(br#"{"txn_label":"other","epoch_id":999,"rows":1,"noop":false}"#.to_vec());
    assert!(sink.commit_epoch(&bad_tok).is_err());

    // First real commit succeeds on chunk 0, then hits TCP reset on chunk 1
    assert!(sink.commit_epoch(&tok).is_err(), "chunk 1 TCP reset must surface error");
    assert_eq!(srv.state.lock().unwrap().streams["events:stream"].len(), 1, "chunk 0 already written");

    // Retry commit_epoch(&tok) MUST reconnect, skip chunk 0, and write ONLY chunk 1!
    let receipt = sink.commit_epoch(&tok).expect("retry commit_epoch must succeed using preserved prepared state");
    assert_eq!(receipt.physical_rows_written, 2);
    assert!(!receipt.skipped_duplicate);
    let entries = srv.state.lock().unwrap().streams["events:stream"].clone();
    assert_eq!(entries.len(), 2, "must have exact 2 stream entries (ZERO duplicate XADD for chunk 0!)");
}

// ---------------------------------------------------------------------------
// P1-18: RedisSource ScanJson strict 1:1 per-key decode preserves sibling _key
// ---------------------------------------------------------------------------

#[test]
fn p1_18_redis_scan_json_decodes_strict_1_to_1_preserving_sibling_keys_on_multiline_jsonl() {
    let mut st = MiniRedisState::default();
    st.strings.insert("j:1".into(), r#"{"id":1,"name":"alice"}"#.into());
    st.strings.insert("j:2".into(), "{\"id\":2,\"name\":\"b1\"}\n{\"id\":3,\"name\":\"b2\"}".into());
    st.strings.insert("j:3".into(), r#"{"id":4,"name":"charlie"}"#.into());
    st.strings.insert("j:4".into(), "{\n  \"id\": 5,\n  \"name\": \"pretty\"\n}".into());
    let srv = MiniRedisServer::start(st);

    let cfg = RedisSourceConfig {
        host: "127.0.0.1".into(),
        port: srv.addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        mode: RedisSourceMode::ScanJson,
        key_pattern: "j:*".into(),
        streams: Vec::new(),
        op_field: "_op".into(),
        scan_count: 100,
        pipeline_batch: 16,
        xread_block_ms: 50,
        namespace: "redis".into(),
        table: "items".into(),
        schema: vec![
            ColumnSpec::new("_key", "string", false),
            ColumnSpec::new("id", "i64", false),
            ColumnSpec::new("name", "string", true),
        ],
        pk_columns: vec!["_key".into()],
        connect_timeout_ms: 2000,
        io_timeout_ms: 2000,
        tls: None,
    };
    let mut src = RedisSource::from_config(&cfg, 1).unwrap();
    let spec = src.table_spec(&TableId::new("redis", "items")).unwrap();
    let (split, _) = src.next_split(&spec, None, 16).unwrap().expect("split");
    let db = src.read_split(&spec, &split).unwrap().next().unwrap().unwrap();

    assert_eq!(db.num_rows(), 4, "strict 1:1 row per Redis key");
    assert_eq!(db.dlq_count(), 1, "only multi-line JSONL key j:2 must be marked in dlq_mask");
    assert!(db.is_row_valid(0) && !db.is_row_valid(1) && db.is_row_valid(2) && db.is_row_valid(3));

    let keys = db.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    let ids = db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(keys.null_count(), 0, "_key must never be NULL for sibling keys");
    assert_eq!((keys.value(0), keys.value(1), keys.value(2), keys.value(3)), ("j:1", "j:2", "j:3", "j:4"));
    assert_eq!((ids.value(0), ids.value(2), ids.value(3)), (1, 4, 5));
}

// ---------------------------------------------------------------------------
// P1-19: RedisCdcStream::poll_xread handles Cluster -ASK (ASKING + XREAD) & -MOVED
// ---------------------------------------------------------------------------

#[test]
fn p1_19_redis_cdc_xread_handles_cluster_ask_with_asking_and_moved_with_slot_refresh() {
    let ask_stream = (1..200).map(|i| format!("mig_ask:{i}")).find(|s| hash_slot(s.as_bytes()) < 8192).unwrap();
    let moved_stream = (1..200).map(|i| format!("mig_mov:{i}")).find(|s| hash_slot(s.as_bytes()) < 8192).unwrap();

    // Node B holds BOTH migrated streams; enforces ASKING for ask_stream test first
    let mut st_b = MiniRedisState { require_asking_for_xread: true, ..Default::default() };
    st_b.streams.insert(
        ask_stream.clone(),
        vec![("1700000005000-0".into(), vec![("id".into(), "77".into())])],
    );
    st_b.streams.insert(
        moved_stream.clone(),
        vec![("1700000006000-0".into(), vec![("id".into(), "88".into())])],
    );
    let srv_b = MiniRedisServer::start(st_b);

    // Node A owns slots 0..8191 in CLUSTER SLOTS, returning -ASK for ask_stream and -MOVED for moved_stream
    let mut st_a = MiniRedisState::default();
    st_a.ask_streams.insert(
        ask_stream.clone(),
        (hash_slot(ask_stream.as_bytes()), "127.0.0.1".into(), srv_b.addr.port()),
    );
    st_a.moved_streams.insert(
        moved_stream.clone(),
        (hash_slot(moved_stream.as_bytes()), "127.0.0.1".into(), srv_b.addr.port()),
    );
    let srv_a = MiniRedisServer::start(st_a);

    let slots = vec![
        (0, 8191, "127.0.0.1".into(), srv_a.addr.port()),
        (8192, 16383, "127.0.0.1".into(), srv_b.addr.port()),
    ];
    srv_a.state.lock().unwrap().cluster_slots = slots.clone();
    srv_b.state.lock().unwrap().cluster_slots = slots;

    // 1) -ASK redirect: must send ASKING + XREAD to Node B without stalling!
    let mut cfg = RedisSourceConfig {
        host: "127.0.0.1".into(),
        port: srv_a.addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: true,
        mode: RedisSourceMode::StreamCdc,
        key_pattern: "*".into(),
        streams: vec![ask_stream],
        op_field: "_op".into(),
        scan_count: 100,
        pipeline_batch: 16,
        xread_block_ms: 0,
        namespace: "redis".into(),
        table: "cdc".into(),
        schema: vec![ColumnSpec::new("id", "i64", false)],
        pk_columns: vec!["id".into()],
        connect_timeout_ms: 2000,
        io_timeout_ms: 2000,
        tls: None,
    };
    let mut cdc_ask = RedisSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(100)).unwrap();
    assert!(matches!(cdc_ask.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    match cdc_ask.next_event().unwrap() {
        Some(CdcEvent::Data { batch, .. }) => {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(ids.value(0), 77, "-ASK must deliver migrated stream entry from Node B");
        }
        other => panic!("expected CdcEvent::Data after -ASK redirect, got {other:?}"),
    }
    assert!(srv_b.state.lock().unwrap().asking_count >= 1, "Node B MUST receive ASKING before XREAD");

    // 2) -MOVED redirect: must refresh slots and deliver stream entry from Node B
    srv_b.state.lock().unwrap().require_asking_for_xread = false;
    cfg.streams = vec![moved_stream];
    let mut cdc_mov = RedisSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(100)).unwrap();
    assert!(matches!(cdc_mov.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    match cdc_mov.next_event().unwrap() {
        Some(CdcEvent::Data { batch, .. }) => {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(ids.value(0), 88, "-MOVED must deliver relocated stream entry from Node B");
        }
        other => panic!("expected CdcEvent::Data after -MOVED redirect, got {other:?}"),
    }
}
