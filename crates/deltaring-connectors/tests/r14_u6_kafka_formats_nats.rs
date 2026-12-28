//! Round-1 Unit `U6-kafka-formats-nats` Regression & Invariant Test Suite.
//!
//! Covers every P0 & pulled-in P1 invariant from `U6-kafka-formats-nats`:
//! - `C-P0-8` + `C-P1-6(a)`: Kafka scoped `DUPLICATE_SEQUENCE (46)` ambiguity gating,
//!   `TxnState::Uncertain` + `needs_producer_reinit` recovery across BOTH `Transactional`
//!   (`EndTxn` failure / `INVALID_TXN_STATE` -> `InitProducerId` epoch bump + `next_seq.clear()`)
//!   AND `Idempotent` (`transactional_id == None`, intra-epoch `write_op` retry + `begin_epoch`).
//! - `C-P0-9`: Avro `Arc<AvroType>` + memoized `MAX_AVRO_EXPANDED_NODES` 28-level Billion-Laughs
//!   DAG bomb rejection, huge `fixed` decimal rejection, Arrow IPC Zstd bomb prevalidation
//!   (honest 80 MiB / 1 GiB, lying small `uncompressed_length`, multi-batch cumulative cap), and
//!   per-row `DlqErrorCode::CastOrNumericOverflow` isolation preserving genuine `NULL`s.
//! - `C-P0-10` + `C-P1-10(b)`: NATS fail-closed existing consumer validation (push / `ack_policy` /
//!   `filter_subject`), orthogonal 12-byte BE `order_key_be = [last_stream_seq | same_wm_sub_seq]`
//!   and contiguous `safe_resume_seq`, real `VoqCoordinator` redelivery delivery without silent drop,
//!   `legacy_extra` bulk-ACK elimination, consumer recreation gap replay, and pull `expires_ns`
//!   clamping within `io_timeout - 500ms`.

#![cfg(all(feature = "kafka", feature = "formats", feature = "nats"))]
#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch};
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{CompressionType, MetadataVersion};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, ColumnSpec, ConnectorError, KafkaSinkCommitMode, MultiplexedCdcStream, NatsAuthMode,
    NatsSourceConfig, OpaqueCursor, SinkWriteOp, StreamFormatConfig, TableId,
    TransactionalTableSink, VoqConfig, VoqCoordinator, WriteMode,
};
use deltaring_connectors::formats::arrow_ipc_guard::{
    prevalidate_ipc_stream_multi_bounds, MAX_IPC_UNCOMPRESSED_BYTES,
};
use deltaring_connectors::formats::{ArrowIpcCodec, AvroWireCodec, JsonlCodec, StreamFormatCodec};
use deltaring_connectors::kafka::{
    KafkaClusterConfig, KafkaCompression, KafkaSinkRuntimeConfig, KafkaTransactionalSink,
};
use deltaring_connectors::nats::{
    clamp_pull_expires, parse_js_ack_reply, validate_existing_pull_consumer, ConsumerInfo,
    NatsJetStreamCursor, NatsJetStreamSource,
};
use deltaring_core::{DlqEntry, DlqErrorCode};
use deltaring_state::{FjallStateStore, ScopedTempDir};

// ===========================================================================
// Helpers: Minimal Kafka Wire Framing
// ===========================================================================

fn push_kstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn write_kafka_frame(s: &mut TcpStream, corr_id: i32, body: &[u8]) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    frame.extend_from_slice(&corr_id.to_be_bytes());
    frame.extend_from_slice(body);
    s.write_all(&frame)?;
    s.flush()
}

fn encode_meta(port: i32, topic: &str) -> Vec<u8> {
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
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i16.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b
}

fn encode_produce_resp(topic: &str, err_code: i16) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&1i32.to_be_bytes());
    push_kstr(&mut b, topic);
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&err_code.to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(&(-1i64).to_be_bytes());
    b.extend_from_slice(&0i64.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b
}

fn read_produce_v7_pid_epoch_seq(req: &[u8]) -> Option<(i64, i16, i32)> {
    let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
    let mut off = 10 + cid_len;
    let txn_len = i16::from_be_bytes([req[off], req[off + 1]]);
    off += 2 + if txn_len > 0 { txn_len as usize } else { 0 };
    off += 2 + 4 + 4; // acks + timeout + topic_count
    let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
    off += 2 + tlen + 4 + 4; // topic + part_cnt + part_id
    let blen = i32::from_be_bytes(req[off..off + 4].try_into().ok()?) as usize;
    off += 4;
    if blen < 57 || off + 57 > req.len() {
        return None;
    }
    let pid = i64::from_be_bytes(req[off + 43..off + 51].try_into().ok()?);
    let epoch = i16::from_be_bytes(req[off + 51..off + 53].try_into().ok()?);
    let seq = i32::from_be_bytes(req[off + 53..off + 57].try_into().ok()?);
    Some((pid, epoch, seq))
}

fn id_batch(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

// ===========================================================================
// C-P0-8 + C-P1-6(a): Kafka DUPLICATE_SEQUENCE Scoping & Producer Reinit
// ===========================================================================

#[test]
fn c_p0_8_rejects_unambiguous_duplicate_sequence_and_accepts_post_drop_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let script: Arc<Mutex<VecDeque<i16>>> = Arc::new(Mutex::new(VecDeque::from([
        46,  // Scenario 1: attempt==0 returns DUPLICATE_SEQUENCE -> MUST FAIL!
        6,   // Scenario 2: attempt==0 returns NOT_LEADER_OR_FOLLOWER (non-ambiguous)
        46,  // Scenario 2: attempt==1 returns DUPLICATE_SEQUENCE after non-ambiguous 6 -> MUST FAIL!
        -1,  // Scenario 3: attempt==0 drops TCP mid-flight (ambiguous!)
        46,  // Scenario 3: attempt==1 returns DUPLICATE_SEQUENCE after TCP drop -> ACCEPTED!
        0,   // Scenario 3: follow-up write sends seq=1 -> OK!
    ])));
    let init_calls = Arc::new(AtomicUsize::new(0));
    let seen_records: Arc<Mutex<Vec<(i64, i16, i32)>>> = Arc::new(Mutex::new(Vec::new()));
    let next_pid = Arc::new(AtomicI64::new(100));

    let (stop_bg, script_bg, init_bg, seen_bg, pid_bg) = (
        Arc::clone(&stop),
        Arc::clone(&script),
        Arc::clone(&init_calls),
        Arc::clone(&seen_records),
        Arc::clone(&next_pid),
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
                    3 => encode_meta(port, "orders"),
                    22 => {
                        init_bg.fetch_add(1, Ordering::AcqRel);
                        let pid = pid_bg.fetch_add(1, Ordering::AcqRel);
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&pid.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b
                    }
                    0 => {
                        if let Some(t) = read_produce_v7_pid_epoch_seq(&req) {
                            seen_bg.lock().unwrap().push(t);
                        }
                        let action = script_bg.lock().unwrap().pop_front().unwrap_or(0);
                        if action == -1 { break; } // drop TCP mid-flight!
                        encode_produce_resp("orders", action)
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
            client_id: "u6-dup46".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topic: "orders".into(),
        compression: KafkaCompression::None,
        commit_mode: KafkaSinkCommitMode::Idempotent,
        transactional_id: None,
        transaction_timeout_ms: 5000,
        key_columns: vec![],
        pipeline_id: 1,
    };
    let mut sink = KafkaTransactionalSink::connect(cfg, Arc::new(JsonlCodec)).unwrap();
    assert_eq!(sink.producer_id(), 100);
    assert!(!sink.needs_producer_reinit());

    // Scenario 1: attempt==0 DUPLICATE_SEQUENCE (46) MUST return Protocol error and arm reinit!
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    let err1 = sink.write_op(SinkWriteOp::Append(&id_batch(&[1]))).unwrap_err();
    assert!(matches!(err1, ConnectorError::Protocol(_)), "unexpected 46 must fail closed: {err1}");
    assert!(sink.needs_producer_reinit(), "unexpected 46 must flag needs_producer_reinit");

    // Scenario 2: intra-epoch retry triggers reinit (pid 100 -> 101, seq reset to 0),
    // hits non-ambiguous code=6 then code=46 -> STILL rejected (6 is not ambiguous)!
    let err2 = sink.write_op(SinkWriteOp::Append(&id_batch(&[2]))).unwrap_err();
    assert!(matches!(err2, ConnectorError::Protocol(_)), "46 after non-ambiguous 6 must fail closed: {err2}");
    assert_eq!(sink.producer_id(), 101, "Idempotent intra-epoch write_op retry must reinit producer");
    assert!(sink.needs_producer_reinit());

    // Scenario 3: next write reinits to pid=102, drops TCP on attempt 0, gets 46 on attempt 1 -> ACCEPTED!
    assert_eq!(sink.write_op(SinkWriteOp::Append(&id_batch(&[3]))).unwrap(), 1);
    assert_eq!(sink.producer_id(), 102);
    assert!(!sink.needs_producer_reinit());
    // Follow-up write advances seq 0 -> 1 cleanly.
    assert_eq!(sink.write_op(SinkWriteOp::Append(&id_batch(&[4]))).unwrap(), 1);
    assert_eq!(init_calls.load(Ordering::Acquire), 3);
    let seen = seen_records.lock().unwrap().clone();
    assert_eq!(seen.last(), Some(&(102, 0, 1)), "seq must advance to 1 after accepted post-drop 46: {seen:?}");

    stop.store(true, Ordering::Relaxed);
    drop(sink);
    let _ = srv.join();
}

#[test]
fn c_p1_6a_transactional_and_idempotent_uncertain_recovery_reinit_and_epoch_bump() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let next_epoch = Arc::new(AtomicI16::new(1));
    let next_pid = Arc::new(AtomicI64::new(500));
    let drop_produce_count = Arc::new(AtomicUsize::new(0));
    let end_txn_script: Arc<Mutex<VecDeque<i16>>> = Arc::new(Mutex::new(VecDeque::from([
        -1, // Commit 1: TCP drop during EndTxn(commit=true) (broker actually committed!)
        48, // begin_epoch abort probe: broker returns INVALID_TXN_STATE (48)
        0,  // Commit 2 after InitProducerId epoch bump -> OK!
    ])));
    let seen: Arc<Mutex<Vec<(i64, i16, i32)>>> = Arc::new(Mutex::new(Vec::new()));

    let (stop_bg, ep_bg, pid_bg, drop_bg, end_bg, seen_bg) = (
        Arc::clone(&stop),
        Arc::clone(&next_epoch),
        Arc::clone(&next_pid),
        Arc::clone(&drop_produce_count),
        Arc::clone(&end_txn_script),
        Arc::clone(&seen),
    );
    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut workers = Vec::new();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            let (ep_w, pid_w, drop_w, end_w, seen_w) = (
                Arc::clone(&ep_bg),
                Arc::clone(&pid_bg),
                Arc::clone(&drop_bg),
                Arc::clone(&end_bg),
                Arc::clone(&seen_bg),
            );
            workers.push(thread::spawn(move || {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let mut req = vec![0u8; i32::from_be_bytes(lb) as usize];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let body = match api_key {
                        3 => encode_meta(port, "tx_topic"),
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
                            let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                            let txn_len = i16::from_be_bytes([req[10 + cid_len], req[11 + cid_len]]);
                            let (pid, epoch) = if txn_len > 0 {
                                (500i64, ep_w.fetch_add(1, Ordering::AcqRel))
                            } else {
                                (pid_w.fetch_add(1, Ordering::AcqRel), 0i16)
                            };
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&pid.to_be_bytes());
                            b.extend_from_slice(&epoch.to_be_bytes());
                            b
                        }
                        24 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "tx_topic");
                            b.extend_from_slice(&1i32.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b
                        }
                        0 => {
                            if let Some(t) = read_produce_v7_pid_epoch_seq(&req) {
                                seen_w.lock().unwrap().push(t);
                            }
                            if drop_w.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)).is_ok() {
                                break;
                            }
                            encode_produce_resp("tx_topic", 0)
                        }
                        26 => {
                            let code = end_w.lock().unwrap().pop_front().unwrap_or(0);
                            if code == -1 { break; }
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&code.to_be_bytes());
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

    // 1) Transactional mode: EndTxn TCP drop -> INVALID_TXN_STATE (48) on abort -> InitProducerId bumps epoch!
    let tx_cfg = KafkaSinkRuntimeConfig {
        cluster: KafkaClusterConfig {
            brokers: vec![format!("127.0.0.1:{port}")],
            client_id: "u6-tx".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        },
        topic: "tx_topic".into(),
        compression: KafkaCompression::None,
        commit_mode: KafkaSinkCommitMode::Transactional,
        transactional_id: Some("u6-txn-id".into()),
        transaction_timeout_ms: 5000,
        key_columns: vec![],
        pipeline_id: 1,
    };
    let mut tx_sink = KafkaTransactionalSink::connect(tx_cfg.clone(), Arc::new(JsonlCodec)).unwrap();
    assert_eq!((tx_sink.producer_id(), tx_sink.producer_epoch()), (500, 1));
    tx_sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    tx_sink.write_op(SinkWriteOp::Append(&id_batch(&[10, 20]))).unwrap();
    let tok1 = tx_sink.prepare_epoch("e1", 1).unwrap();
    assert!(tx_sink.commit_epoch(&tok1).is_err(), "EndTxn drop must return Err");
    assert!(tx_sink.needs_producer_reinit());

    // begin_epoch must recover past INVALID_TXN_STATE (48) by reinitializing & bumping epoch 1 -> 2 + clearing seq!
    tx_sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    assert_eq!(tx_sink.producer_epoch(), 2, "transactional recovery must bump producer_epoch");
    assert!(!tx_sink.needs_producer_reinit());
    tx_sink.write_op(SinkWriteOp::Append(&id_batch(&[30]))).unwrap();
    let tok2 = tx_sink.prepare_epoch("e2", 2).unwrap();
    tx_sink.commit_epoch(&tok2).unwrap();

    // Verify produce seq reset to 0 under bumped epoch=2!
    let tx_seen = seen.lock().unwrap().clone();
    assert_eq!(tx_seen, vec![(500, 1, 0), (500, 2, 0)]);

    // Also verify Transactional ambiguous produce refusal on prepare_epoch + clean begin_epoch recovery
    drop_produce_count.store(4, Ordering::Release);
    tx_sink.begin_epoch("e3", 3, WriteMode::Append).unwrap();
    assert!(tx_sink.write_op(SinkWriteOp::Append(&id_batch(&[40]))).is_err());
    assert!(tx_sink.prepare_epoch("e3", 3).is_err(), "prepare_epoch must fail closed on uncertain produce");
    tx_sink.begin_epoch("e4", 4, WriteMode::Append).unwrap();
    assert_eq!(tx_sink.producer_epoch(), 3);

    // 2) Idempotent mode (transactional_id=None): exhausted TCP drops -> intra-epoch retry reinits pid & resets seq!
    seen.lock().unwrap().clear();
    let idem_cfg = KafkaSinkRuntimeConfig {
        commit_mode: KafkaSinkCommitMode::Idempotent,
        transactional_id: None,
        ..tx_cfg
    };
    let mut idem_sink = KafkaTransactionalSink::connect(idem_cfg, Arc::new(JsonlCodec)).unwrap();
    let pid0 = idem_sink.producer_id();
    idem_sink.begin_epoch("i1", 1, WriteMode::Append).unwrap();
    idem_sink.write_op(SinkWriteOp::Append(&id_batch(&[1, 2]))).unwrap();
    drop_produce_count.store(4, Ordering::Release);
    assert!(idem_sink.write_op(SinkWriteOp::Append(&id_batch(&[3]))).is_err());
    assert!(idem_sink.needs_producer_reinit());
    // Intra-epoch write_op retry MUST reinit producer_id and send seq=0!
    assert_eq!(idem_sink.write_op(SinkWriteOp::Append(&id_batch(&[3]))).unwrap(), 1);
    let pid1 = idem_sink.producer_id();
    assert_ne!(pid1, pid0, "Idempotent intra-epoch retry must obtain fresh producer_id");
    assert!(!idem_sink.needs_producer_reinit());
    assert_eq!(seen.lock().unwrap().last(), Some(&(pid1, 0, 0)), "reinit must reset base_seq to 0");

    stop.store(true, Ordering::Relaxed);
    drop((tx_sink, idem_sink));
    let _ = srv.join();
}

// ===========================================================================
// C-P0-9: Avro DAG Bomb, Fixed Cap, Arrow IPC Zstd Bomb & Typed Cast DLQ
// ===========================================================================

#[test]
fn c_p0_9_avro_billion_laughs_dag_bomb_and_huge_fixed_decimal_rejected_fast() {
    // 1) 28-level Billion-Laughs Avro DAG: depth 28 < 64, ~56 unique named types, 2^28 leaves!
    let mut fields_json = Vec::new();
    fields_json.push(
        r#"{"name":"f0","type":{"type":"record","name":"L0","fields":[{"name":"x","type":"int"},{"name":"y","type":"int"}]}}"#
            .to_string(),
    );
    for k in 1..=28 {
        let prev = format!("L{}", k - 1);
        fields_json.push(format!(
            r#"{{"name":"f{k}","type":{{"type":"record","name":"L{k}","fields":[{{"name":"a","type":"{prev}"}},{{"name":"b","type":"{prev}"}}]}}}}"#
        ));
    }
    let bomb_schema = format!(
        r#"{{"type":"record","name":"RootBomb","fields":[{}]}}"#,
        fields_json.join(",")
    );
    let t0 = Instant::now();
    let err = AvroWireCodec::from_schema_json(&bomb_schema).expect_err("28-level DAG bomb must be rejected");
    assert!(t0.elapsed() < Duration::from_secs(1), "DAG bomb check must be O(N), took {:?}", t0.elapsed());
    assert!(
        format!("{err}").contains("expanded node count"),
        "expected expanded node cap error, got: {err}"
    );

    // 2) Legitimate shared named type DAG well under cap still compiles & decodes cleanly
    let ok_shared = r#"{
        "type":"record","name":"Order","fields":[
            {"name":"bill","type":{"type":"record","name":"Addr","fields":[{"name":"zip","type":"int"}]}},
            {"name":"ship","type":"Addr"}
        ]
    }"#;
    let ok_codec = AvroWireCodec::from_schema_json(ok_shared).expect("valid shared named record");
    let wire = vec![0x02u8, 0x04]; // bill.zip=1, ship.zip=2
    let dec = ok_codec.decode_batch(&[(wire.as_slice(), 1)], &ok_codec.arrow_schema(), 1, 1, 1).unwrap();
    assert_eq!(dec.batch.dlq_count(), 0);

    // 3) Huge fixed(size = 1_000_000_000) decimal and plain fixed must fail closed
    let huge_dec = r#"{"type":"record","name":"HugeDec","fields":[{"name":"d","type":{"type":"fixed","name":"F","size":1000000000,"logicalType":"decimal","precision":10,"scale":2}}]}"#;
    assert!(AvroWireCodec::from_schema_json(huge_dec).is_err());
    let huge_fix = r#"{"type":"record","name":"HugeFix","fields":[{"name":"f","type":{"type":"fixed","name":"F","size":1000000000}}]}"#;
    assert!(AvroWireCodec::from_schema_json(huge_fix).is_err());
}

fn encode_zstd_ipc(batches: &[RecordBatch]) -> Vec<u8> {
    let opts = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)
        .unwrap()
        .try_with_compression(Some(CompressionType::ZSTD))
        .unwrap();
    let mut buf = Vec::new();
    let mut w = StreamWriter::try_new_with_options(&mut buf, batches[0].schema().as_ref(), opts).unwrap();
    for b in batches {
        w.write(b).unwrap();
    }
    w.finish().unwrap();
    buf
}

fn patch_first_compressed_buffer_declared_len(ipc_bytes: &mut [u8], new_declared_len: i64) -> bool {
    // Walk encapsulated IPC messages to find the first RecordBatch body's first non-empty compressed buffer.
    let mut pos = 0usize;
    while pos + 8 <= ipc_bytes.len() {
        let prefix = u32::from_le_bytes(ipc_bytes[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let meta_len = if prefix == 0xFFFF_FFFF {
            let l = u32::from_le_bytes(ipc_bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            l
        } else {
            prefix as usize
        };
        if meta_len == 0 { break; }
        let msg = arrow_ipc::root_as_message(&ipc_bytes[pos..pos + meta_len]).unwrap();
        let body_len = msg.bodyLength() as usize;
        let body_start = pos + meta_len;
        if let Some(rb) = msg.header_as_record_batch() {
            if let Some(bufs) = rb.buffers() {
                for b in bufs {
                    if b.length() >= 8 {
                        let off = body_start + b.offset() as usize;
                        ipc_bytes[off..off + 8].copy_from_slice(&new_declared_len.to_le_bytes());
                        return true;
                    }
                }
            }
        }
        pos = body_start + body_len;
    }
    false
}

#[test]
fn c_p0_9_arrow_ipc_zstd_bombs_rejected_and_cast_overflow_preserves_nulls() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));

    // 1) Legitimate small Zstd IPC stream passes prevalidation and decodes cleanly
    let ok_rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))]).unwrap();
    let ok_zstd = encode_zstd_ipc(&[ok_rb]);
    prevalidate_ipc_stream_multi_bounds(&ok_zstd, MAX_IPC_UNCOMPRESSED_BYTES).expect("valid zstd stream passes");
    let dec_ok = ArrowIpcCodec.decode_batch(&[(ok_zstd.as_slice(), 1)], &schema, 1, 1, 1).unwrap();
    assert_eq!(dec_ok.batch.dlq_count(), 0);
    assert_eq!(dec_ok.batch.num_rows(), 3);

    // 2) Authentic ~3 KiB Zstd bomb expanding to 80 MiB (> 64 MiB cap):
    //    (a) honest 80 MiB header, (b) patched 1 GiB header, (c) lying small header (16 B hiding 80 MiB Zstd)!
    let big_zero_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![0i64; 10_000_000]))], // 80 MiB uncompressed!
    ).unwrap();
    let bomb_80m = encode_zstd_ipc(&[big_zero_rb]);
    assert!(bomb_80m.len() < 64 * 1024, "80 MiB zero Zstd IPC must compress tiny: {} B", bomb_80m.len());
    assert!(prevalidate_ipc_stream_multi_bounds(&bomb_80m, MAX_IPC_UNCOMPRESSED_BYTES).is_err());

    let mut bomb_1g = bomb_80m.clone();
    assert!(patch_first_compressed_buffer_declared_len(&mut bomb_1g, 1_073_741_824));
    assert!(prevalidate_ipc_stream_multi_bounds(&bomb_1g, MAX_IPC_UNCOMPRESSED_BYTES).is_err());

    let mut bomb_lying = bomb_80m.clone();
    assert!(patch_first_compressed_buffer_declared_len(&mut bomb_lying, 16));
    let t0 = Instant::now();
    assert!(prevalidate_ipc_stream_multi_bounds(&bomb_lying, MAX_IPC_UNCOMPRESSED_BYTES).is_err());
    assert!(t0.elapsed() < Duration::from_secs(1), "lying-header bomb must fail fast, took {:?}", t0.elapsed());

    // Multi-batch cumulative overflow (5 batches x 16 MiB = 80 MiB > 64 MiB cap)
    let chunk_16m = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![0i64; 2_000_000]))],
    ).unwrap();
    let multi_bomb = encode_zstd_ipc(&[
        chunk_16m.clone(),
        chunk_16m.clone(),
        chunk_16m.clone(),
        chunk_16m.clone(),
        chunk_16m,
    ]);
    assert!(prevalidate_ipc_stream_multi_bounds(&multi_bomb, MAX_IPC_UNCOMPRESSED_BYTES).is_err());

    // ArrowIpcCodec::decode_batch isolates Zstd bomb via 1-bit dlq_mask without OOM!
    let dec_bomb = ArrowIpcCodec
        .decode_batch(&[(bomb_lying.as_slice(), 1), (ok_zstd.as_slice(), 2)], &schema, 1, 1, 2)
        .unwrap();
    assert_eq!(dec_bomb.batch.num_rows(), 4);
    assert_eq!(dec_bomb.batch.dlq_count(), 1);
    assert!(!dec_bomb.batch.is_row_valid(0));
    assert_eq!(dec_bomb.batch.dlq_entries, vec![DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError }]);
    assert!(dec_bomb.batch.is_row_valid(1) && dec_bomb.batch.is_row_valid(2) && dec_bomb.batch.is_row_valid(3));

    // 3) Per-row typed CastOrNumericOverflow preserving genuine NULLs!
    //    Source Int64([Some(i64::MAX), None, Some(42)]) -> Target Int32:
    //    row 0 => DLQ CastOrNumericOverflow; row 1 => VALID NULL; row 2 => VALID 42!
    let src_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![Some(i64::MAX), None, Some(42)]))],
    ).unwrap();
    let mut raw_cast = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut raw_cast, schema.as_ref()).unwrap();
        w.write(&src_rb).unwrap();
        w.finish().unwrap();
    }
    let target_i32 = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)]));
    let dec_cast = ArrowIpcCodec.decode_batch(&[(raw_cast.as_slice(), 10)], &target_i32, 1, 1, 3).unwrap();
    assert_eq!(dec_cast.batch.num_rows(), 3);
    assert_eq!(dec_cast.batch.dlq_count(), 1, "only row 0 overflowed; genuine NULL at row 1 MUST stay clean");
    assert!(!dec_cast.batch.is_row_valid(0));
    assert!(dec_cast.batch.is_row_valid(1));
    assert!(dec_cast.batch.is_row_valid(2));
    assert_eq!(
        dec_cast.batch.dlq_entries,
        vec![DlqEntry { row_offset: 0, code: DlqErrorCode::CastOrNumericOverflow }]
    );
    let col = dec_cast.batch.payload.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
    assert!(col.is_null(1), "genuine source NULL at row 1 must be preserved as NULL");
    assert_eq!(col.value(2), 42);
}

// ===========================================================================
// C-P0-10 + C-P1-10(b): NATS Consumer Validation, Orthogonal Cursor & VOQ
// ===========================================================================

#[derive(Clone)]
struct U6Consumer {
    stream: String,
    durable: String,
    ack_policy: String,
    deliver_subject: Option<String>,
    filter_subject: Option<String>,
    opt_start_seq: u64,
    delivered_max: u64,
    ack_floor: u64,
    ack_pending: BTreeSet<u64>,
    acked: BTreeSet<u64>,
}

#[derive(Default)]
struct U6NatsState {
    consumers: HashMap<(String, String), U6Consumer>,
    pull_batches: VecDeque<Vec<(u64, Vec<u8>)>>,
    acks: Vec<String>,
    pull_expires_ns: Vec<u64>,
}

struct U6NatsServer {
    addr: String,
    state: Arc<Mutex<U6NatsState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for U6NatsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(&self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn start_u6_nats_server(state: U6NatsState) -> U6NatsServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();
    let state = Arc::new(Mutex::new(state));
    let stop = Arc::new(AtomicBool::new(false));
    let (st_c, stop_c) = (Arc::clone(&state), Arc::clone(&stop));
    let handle = thread::spawn(move || {
        let mut workers = Vec::new();
        while !stop_c.load(Ordering::Acquire) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            let st = Arc::clone(&st_c);
            workers.push(thread::spawn(move || {
                let _ = s.set_nonblocking(false);
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let _ = s.write_all(b"INFO {\"server_id\":\"U6\",\"version\":\"2.10.20\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":true}\r\n");
                let _ = s.flush();
                let mut subs = HashMap::<u64, String>::new();
                loop {
                    let mut buf = Vec::new();
                    let mut b = [0u8; 1];
                    let mut ok = true;
                    while !buf.ends_with(b"\r\n") {
                        if s.read(&mut b).unwrap_or(0) == 0 { ok = false; break; }
                        buf.push(b[0]);
                    }
                    if !ok { break; }
                    buf.truncate(buf.len() - 2);
                    let line = String::from_utf8_lossy(&buf).trim().to_string();
                    if line.eq_ignore_ascii_case("PING") {
                        let _ = s.write_all(b"PONG\r\n"); let _ = s.flush(); continue;
                    }
                    if let Some(rest) = line.strip_prefix("SUB ") {
                        let p: Vec<&str> = rest.split_whitespace().collect();
                        if let [subj, sid] = p.as_slice() {
                            if let Ok(id) = sid.parse::<u64>() { subs.insert(id, (*subj).into()); }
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
                        if s.read_exact(&mut body).is_err() { break; }
                        let pl = &body[..len];
                        if subj.starts_with("$JS.ACK.") {
                            let mut g = st.lock().unwrap();
                            if pl == b"+ACK" {
                                g.acks.push(subj.to_string());
                                if let Some(m) = parse_js_ack_reply(subj) {
                                    let ps: Vec<&str> = subj.split('.').collect();
                                    if ps.len() >= 4 {
                                        if let Some(c) = g.consumers.get_mut(&(ps[2].into(), ps[3].into())) {
                                            c.ack_pending.remove(&m.stream_seq);
                                            c.acked.insert(m.stream_seq);
                                            c.ack_floor = match c.ack_pending.first().copied() {
                                                Some(mp) => c.acked.range(..mp).next_back().copied().unwrap_or(0).max(c.ack_floor).min(mp.saturating_sub(1)),
                                                None => c.acked.last().copied().unwrap_or(0).max(c.ack_floor),
                                            };
                                        }
                                    }
                                }
                            }
                            continue;
                        }
                        let Some(rep_subj) = rep else { continue };
                        let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep_subj).then_some(k)) else { continue };
                        if subj.starts_with("$JS.API.STREAM.INFO.") {
                            let resp = r#"{"config":{"name":"S","subjects":["s.>"]},"state":{"messages":60,"first_seq":1,"last_seq":60}}"#;
                            let _ = s.write_all(format!("MSG {rep_subj} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                        } else if let Some(rest_c) = subj.strip_prefix("$JS.API.CONSUMER.INFO.") {
                            let (sn, dn) = rest_c.split_once('.').unwrap();
                            let g = st.lock().unwrap();
                            let resp = match g.consumers.get(&(sn.into(), dn.into())) {
                                Some(c) => serde_json::json!({
                                    "stream_name": c.stream, "name": c.durable,
                                    "config": {
                                        "durable_name": c.durable, "ack_policy": c.ack_policy,
                                        "deliver_subject": c.deliver_subject, "filter_subject": c.filter_subject,
                                    },
                                    "delivered": { "stream_seq": c.delivered_max },
                                    "ack_floor": { "stream_seq": c.ack_floor },
                                    "num_pending": 0
                                }).to_string(),
                                None => r#"{"error":{"code":404,"err_code":10014,"description":"consumer not found"}}"#.into(),
                            };
                            let _ = s.write_all(format!("MSG {rep_subj} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                        } else if let Some(rest_c) = subj.strip_prefix("$JS.API.CONSUMER.CREATE.") {
                            let (sn, dn) = rest_c.split_once('.').unwrap();
                            let req: serde_json::Value = serde_json::from_slice(pl).unwrap_or_default();
                            let opt_start = req.pointer("/config/opt_start_seq").and_then(|v| v.as_u64()).unwrap_or(0);
                            let filt = req.pointer("/config/filter_subject").and_then(|v| v.as_str()).map(str::to_string);
                            let mut g = st.lock().unwrap();
                            g.consumers.insert((sn.into(), dn.into()), U6Consumer {
                                stream: sn.into(), durable: dn.into(), ack_policy: "explicit".into(),
                                deliver_subject: None, filter_subject: filt.clone(), opt_start_seq: opt_start,
                                delivered_max: 0, ack_floor: opt_start.saturating_sub(1),
                                ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
                            });
                            let resp = serde_json::json!({
                                "stream_name": sn, "name": dn,
                                "config": { "durable_name": dn, "ack_policy": "explicit", "filter_subject": filt },
                                "delivered": { "stream_seq": 0 }, "ack_floor": { "stream_seq": opt_start.saturating_sub(1) },
                                "num_pending": 0
                            }).to_string();
                            let _ = s.write_all(format!("MSG {rep_subj} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                        } else if let Some(rest_c) = subj.strip_prefix("$JS.API.CONSUMER.MSG.NEXT.") {
                            let (sn, dn) = rest_c.split_once('.').unwrap();
                            let req: serde_json::Value = serde_json::from_slice(pl).unwrap_or_default();
                            if let Some(exp) = req.get("expires").and_then(|v| v.as_u64()) {
                                st.lock().unwrap().pull_expires_ns.push(exp);
                            }
                            let batch_opt = st.lock().unwrap().pull_batches.pop_front();
                            if let Some(items) = batch_opt {
                                {
                                    let mut g = st.lock().unwrap();
                                    if let Some(c) = g.consumers.get_mut(&(sn.into(), dn.into())) {
                                        for &(seq, _) in &items {
                                            c.delivered_max = c.delivered_max.max(seq);
                                            if !c.acked.contains(&seq) { c.ack_pending.insert(seq); }
                                        }
                                    }
                                }
                                for (seq, payload) in items {
                                    let ack = format!("$JS.ACK.{sn}.{dn}.1.{seq}.{seq}.1700000000000000000.0");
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
        for w in workers { let _ = w.join(); }
    });
    U6NatsServer { addr, state, stop, handle: Some(handle) }
}

fn nats_cfg(addr: &str, durable: &str, subject: &str, io_timeout_ms: u64) -> NatsSourceConfig {
    NatsSourceConfig {
        servers: vec![addr.to_string()],
        stream: "S".into(),
        subject: subject.into(),
        durable_consumer: durable.into(),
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
        io_timeout_ms,
        tls: None,
    }
}

#[test]
fn c_p0_10_consumer_validation_rejects_push_non_explicit_and_wrong_filter() {
    // Direct unit check on validate_existing_pull_consumer
    let base = ConsumerInfo {
        stream_name: "S".into(),
        name: "C".into(),
        durable_name: "C".into(),
        ack_policy: "explicit".into(),
        ack_wait_ns: 5_000_000_000,
        deliver_subject: None,
        filter_subject: Some("s.v1".into()),
        filter_subjects: Vec::new(),
        delivered_stream_seq: 0,
        ack_floor_stream_seq: 0,
        ack_floor_consumer_seq: 0,
        num_pending: 0,
    };
    validate_existing_pull_consumer(&base, "s.v1").expect("valid pull consumer");

    // Wire-level checks via open_cdc_stream
    let mut st = U6NatsState::default();
    st.consumers.insert(("S".into(), "c_push".into()), U6Consumer {
        stream: "S".into(), durable: "c_push".into(), ack_policy: "explicit".into(),
        deliver_subject: Some("push.inbox".into()), filter_subject: Some("s.v1".into()),
        opt_start_seq: 0, delivered_max: 0, ack_floor: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    st.consumers.insert(("S".into(), "c_ack_none".into()), U6Consumer {
        stream: "S".into(), durable: "c_ack_none".into(), ack_policy: "none".into(),
        deliver_subject: None, filter_subject: Some("s.v1".into()),
        opt_start_seq: 0, delivered_max: 0, ack_floor: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    st.consumers.insert(("S".into(), "c_wrong_filter".into()), U6Consumer {
        stream: "S".into(), durable: "c_wrong_filter".into(), ack_policy: "explicit".into(),
        deliver_subject: None, filter_subject: Some("other.v2".into()),
        opt_start_seq: 0, delivered_max: 0, ack_floor: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    st.consumers.insert(("S".into(), "c_no_filter".into()), U6Consumer {
        stream: "S".into(), durable: "c_no_filter".into(), ack_policy: "explicit".into(),
        deliver_subject: None, filter_subject: None,
        opt_start_seq: 0, delivered_max: 0, ack_floor: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    let srv = start_u6_nats_server(st);

    for bad_consumer in ["c_push", "c_ack_none", "c_wrong_filter", "c_no_filter"] {
        let cfg = nats_cfg(&srv.addr, bad_consumer, "s.v1", 2_000);
        let err = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(50))
            .err()
            .unwrap_or_else(|| panic!("expected PreflightRejected for {bad_consumer}"));
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "expected PreflightRejected for {bad_consumer}, got {err}"
        );
    }
}

#[test]
fn c_p0_10_orthogonal_cursor_voq_redelivery_gap_resume_and_pull_expires_clamp() {
    // 1) Pure pull_expires clamp check (C-P1-10b)
    assert_eq!(
        clamp_pull_expires(Duration::from_secs(5), Duration::from_secs(2)),
        Duration::from_millis(1_500)
    );
    assert_eq!(
        clamp_pull_expires(Duration::from_secs(5), Duration::from_millis(400)),
        Duration::from_millis(100)
    );

    // 2) Full wire + real VoqCoordinator integration:
    //    - Contiguous Pull 1 [1,2,3] -> last_stream_seq=3, safe_resume_seq=Some(3) (zero 1-batch lag!)
    //    - Gap scenario from resume_seq=50: Pull 2 [53,54] ([51,52] NAKed), Pull 3 redelivered [51,52]
    //      ingested through REAL VoqCoordinator -> BOTH delivered cleanly (no sub_seq clobber drop!),
    //      legacy commit_xid=None cursor NEVER bulk-ACKs [51,52], and consumer recreation after Pull 2
    //      sets opt_start_seq=51 while preserving emitted_watermark=54!
    let mut st = U6NatsState::default();
    st.pull_batches.push_back(vec![
        (1, br#"{"id":1}"#.to_vec()),
        (2, br#"{"id":2}"#.to_vec()),
        (3, br#"{"id":3}"#.to_vec()),
    ]);
    st.pull_batches.push_back(vec![
        (53, br#"{"id":53}"#.to_vec()),
        (54, br#"{"id":54}"#.to_vec()),
    ]);
    st.pull_batches.push_back(vec![
        (51, br#"{"id":51}"#.to_vec()),
        (52, br#"{"id":52}"#.to_vec()),
    ]);
    // For consumer recreation replay test:
    st.pull_batches.push_back(vec![
        (51, br#"{"id":51}"#.to_vec()),
        (52, br#"{"id":52}"#.to_vec()),
    ]);
    let srv = start_u6_nats_server(st);

    // (a) Contiguous Pull 1 [1,2,3] + pull expires clamp wire verification (poll=5000ms > io_timeout=2000ms)
    let cfg_contig = nats_cfg(&srv.addr, "c_contig", "s.v1", 2_000);
    let mut cdc_c = NatsJetStreamSource::open_cdc_stream(
        &cfg_contig, 1, &[], None, Duration::from_secs(5),
    ).unwrap();
    assert!(matches!(cdc_c.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let _ = cdc_c.next_event().unwrap();
    let cur123 = match cdc_c.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit, got {other:?}"),
    };
    assert_eq!(cur123.raw_bytes().len(), 12, "order_key_be must be 12-byte [u64 BE | u32 BE]");
    let parsed123 = NatsJetStreamCursor::from_opaque(&cur123, "S").unwrap();
    assert_eq!(parsed123.last_stream_seq, 3);
    assert_eq!(parsed123.safe_resume_seq, Some(3), "contiguous Pull 1 must have zero 1-batch lag");
    assert_eq!(parsed123.same_wm_sub_seq, 0);
    {
        let g = srv.state.lock().unwrap();
        assert_eq!(g.pull_expires_ns.len(), 1);
        assert!(
            g.pull_expires_ns[0] <= 1_500_000_000,
            "wire pull expires_ns must be clamped <= io_timeout - 500ms, got {}",
            g.pull_expires_ns[0]
        );
    }

    // (b) Gap + out-of-order redelivery ingested through REAL VoqCoordinator!
    let dir = ScopedTempDir::new("u6_nats_voq");
    let store = Arc::new(FjallStateStore::open(dir.join("state"), 16 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(VoqConfig::default(), store).unwrap();
    let tid = TableId::new("nats", "S");
    let resume50 = NatsJetStreamCursor::new("S", 50).to_opaque().unwrap();
    voq.register_table(tid.clone(), Some(resume50.clone()));
    voq.set_initial_safe_cursor(Some(resume50.clone()));

    let cfg_gap = nats_cfg(&srv.addr, "c_gap", "s.v1", 2_000);
    let mut cdc_g = NatsJetStreamSource::open_cdc_stream(
        &cfg_gap, 1, &[], Some(&resume50), Duration::from_millis(50),
    ).unwrap();

    // Feed Pull 2 [53, 54] (Begin, Data, Commit) into VoqCoordinator
    let mut cur_53_54: Option<OpaqueCursor> = None;
    for _ in 0..3 {
        let ev = cdc_g.next_event().unwrap().expect("Pull 2 event");
        if let CdcEvent::Commit { ref cursor, .. } = ev {
            cur_53_54 = Some(cursor.clone());
        }
        voq.ingest_event(ev).unwrap();
    }
    let cur_53_54 = cur_53_54.unwrap();
    let p_53_54 = NatsJetStreamCursor::from_opaque(&cur_53_54, "S").unwrap();
    assert_eq!((p_53_54.last_stream_seq, p_53_54.same_wm_sub_seq, p_53_54.safe_resume_seq), (54, 1, Some(50)));

    let ready1 = voq.drain_ready_batches(&tid);
    assert_eq!(ready1.len(), 1, "Pull 2 [53,54] must appear in VOQ");
    let ids1: Vec<i64> = {
        let col = ready1[0].1.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..col.len()).map(|i| col.value(i)).collect()
    };
    assert_eq!(ids1, vec![53, 54]);
    // Note: VoqCoordinator overwrote OpaqueCursor.sub_seq = 1 on Commit!
    assert_eq!(ready1[0].0.sub_seq(), 1);
    voq.mark_table_committed(&tid, ready1[0].0.clone());

    // Now feed Pull 3 redelivered [51, 52] into the SAME VoqCoordinator BEFORE acking!
    let mut cur_51_52: Option<OpaqueCursor> = None;
    for _ in 0..3 {
        let ev = cdc_g.next_event().unwrap().expect("Pull 3 event");
        if let CdcEvent::Commit { ref cursor, .. } = ev {
            cur_51_52 = Some(cursor.clone());
        }
        voq.ingest_event(ev).unwrap();
    }
    let cur_51_52 = cur_51_52.unwrap();
    let p_51_52 = NatsJetStreamCursor::from_opaque(&cur_51_52, "S").unwrap();
    assert_eq!((p_51_52.last_stream_seq, p_51_52.same_wm_sub_seq, p_51_52.safe_resume_seq), (54, 0, Some(54)));

    // CRITICAL C-P0-10 PROOF: VoqCoordinator MUST deliver [51, 52] instead of dropping it via sub_seq collision!
    let ready2 = voq.drain_ready_batches(&tid);
    assert_eq!(ready2.len(), 1, "redelivered [51,52] MUST NOT be dropped by VoqCoordinator sub_seq overwrite!");
    let ids2: Vec<i64> = {
        let col = ready2[0].1.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..col.len()).map(|i| col.value(i)).collect()
    };
    assert_eq!(ids2, vec![51, 52]);
    assert_eq!(ready1[0].0.compare_monotonic(&ready2[0].0), Some(std::cmp::Ordering::Less));

    // Legacy ack_cursor (commit_xid == None, order_key=[50, 1]) MUST ONLY ack [53,54],
    // NEVER bulk-ACK [51,52] at [54, 0]!
    let legacy_50_1 = NatsJetStreamCursor::new("S", 50).with_same_wm_sub_seq(1).to_opaque().unwrap();
    cdc_g.ack_cursor(&legacy_50_1).unwrap();
    thread::sleep(Duration::from_millis(20));
    {
        let g = srv.state.lock().unwrap();
        assert_eq!(g.acks.len(), 2, "only [53,54] may be ACKed: {:?}", g.acks);
        assert!(g.acks.iter().all(|a| !a.contains(".51.") && !a.contains(".52.")));
    }

    // (c) Consumer recreation from persisted cur_53_54 (last_stream_seq=54, safe_resume_seq=Some(50)):
    //     MUST set opt_start_seq=51 (replaying gap [51,52]) while preserving emitted_watermark=54
    //     so replayed [51,52] emits order_key [54, 1] > [54, 0]!
    let cfg_recreate = nats_cfg(&srv.addr, "c_recreated", "s.v1", 2_000);
    let mut cdc_r = NatsJetStreamSource::open_cdc_stream(
        &cfg_recreate, 1, &[], Some(&cur_53_54), Duration::from_millis(50),
    ).unwrap();
    assert_eq!(
        srv.state.lock().unwrap().consumers[&("S".into(), "c_recreated".into())].opt_start_seq,
        51,
        "consumer recreation must start at safe_resume_seq + 1 = 51 (not last_stream_seq + 1 = 55!)"
    );
    assert!(matches!(cdc_r.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let _ = cdc_r.next_event().unwrap();
    let cur_replayed = match cdc_r.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit on recreated consumer, got {other:?}"),
    };
    let p_rep = NatsJetStreamCursor::from_opaque(&cur_replayed, "S").unwrap();
    assert_eq!((p_rep.last_stream_seq, p_rep.same_wm_sub_seq, p_rep.safe_resume_seq), (54, 0, Some(52)));
    assert_eq!(
        cur_53_54.compare_monotonic(&cur_replayed),
        Some(std::cmp::Ordering::Less),
        "recreated consumer replay cursor must strictly exceed persisted cur_53_54 for VoqCoordinator"
    );
}
