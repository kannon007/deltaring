#![cfg(all(
    feature = "kafka",
    feature = "nats",
    feature = "redis",
    feature = "formats",
    feature = "olap",
    feature = "mongodb"
))]
#![forbid(unsafe_code)]

//! Round-13 Regression Suite for Stream, Format, Redis, Kafka, NATS & Doctor (`#434` + `#436` P0-5).
//!
//! Covers:
//! - P0-1: `doctor_db::check_clickhouse_sink` sanitizes endpoint userinfo/query/fragment + scrubs
//! - P0-5: `doctor_m3` MongoDB source/sink sanitizes URI `c.host` + scrubs pass/fail diagnostics
//! - P1-1: `RedisSink` Stream caps, mask-length/partial-mask validation, and `_empty` sentinel fix
//! - P1-2: `KafkaTransactionalSink` active-epoch, codec-cap, OverwritePartition & mask guards
//! - P1-3: `NatsJetStreamSink` active-epoch, cap, OverwritePartition & mask guards
//! - P1-4: `SchemaRegistryCodec` Protobuf sanitized `record_name` restart & consumer decode
//! - P1-5: `ArrowIpcCodec` `__op`-only frame with empty `target_schema` isolation (no fabrication)
//! - P1-6: `CsvCodec` + `build_stream_codec` reject non-ASCII delimiter/quote/escape (no UTF-8 panic)
//! - P1-7: `BrokerNode::addr()` brackets IPv6 hosts for `split_host_port` compatibility

use std::collections::{BTreeMap, HashMap};
use std::io::{BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_expanded, ChangelogBatch, ColumnSpec, ConnectorError, DoctorStatus,
    DropPolicySpec, KafkaSinkCommitMode, NatsAuthMode, NatsSinkConfig, RedisSinkConfig,
    RedisSinkDataType, RowKind, SchemaRegistryAuthMode, SchemaRegistryConfig,
    SchemaRegistrySubjectStrategy, SchemaRegistryType, SinkWriteOp, StreamFormatConfig, TableId,
    TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::formats::RawBytesCodec;
use deltaring_connectors::kafka::{
    BrokerNode, KafkaClusterClient, KafkaClusterConfig, KafkaCompression, KafkaSinkRuntimeConfig,
    KafkaTransactionalSink,
};
use deltaring_connectors::nats::NatsJetStreamSink;
use deltaring_connectors::redis::{read_resp_value, write_resp_value, RedisSink, RespValue};
use deltaring_connectors::{
    build_stream_codec, run_doctor_checks, split_host_port, ArrowIpcCodec, CdcJsonCodec, CsvCodec,
    JsonlCodec, SchemaRegistryCodec, StreamFormatCodec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;
use serde_json::{json, Value};

fn two_col_batch(rows: &[(i64, Option<&str>)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bio", DataType::Utf8View, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

fn make_cb(rb: RecordBatch, mask: Option<Vec<bool>>) -> ChangelogBatch {
    let n = rb.num_rows();
    let db = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, n as u32),
        rb,
        None,
        None,
    )
    .unwrap();
    let mut cb = ChangelogBatch::from_deltaring(db)
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; n]));
    if let Some(m) = mask {
        cb = cb.with_changed_cols(m);
    }
    cb
}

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

fn encode_metadata_v4(host: &str, brokers: &[(i32, i32)], topic: &str) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&(brokers.len() as i32).to_be_bytes());
    for &(nid, port) in brokers {
        b.extend_from_slice(&nid.to_be_bytes());
        push_kstr(&mut b, host);
        b.extend_from_slice(&port.to_be_bytes());
        b.extend_from_slice(&(-1i16).to_be_bytes());
    }
    b.extend_from_slice(&(-1i16).to_be_bytes());
    b.extend_from_slice(&brokers[0].0.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i16.to_be_bytes());
    push_kstr(&mut b, topic);
    b.push(0);
    b.extend_from_slice(&1i32.to_be_bytes());
    b.extend_from_slice(&0i16.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&brokers[0].0.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&0i32.to_be_bytes());
    b
}

// ---------------------------------------------------------------------------
// P0-1: ClickHouse doctor sanitizes active_endpoint userinfo, query & fragment
// ---------------------------------------------------------------------------

#[test]
fn p0_1_doctor_clickhouse_sanitizes_endpoint_userinfo_query_and_fragment() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let status = Arc::new(AtomicU32::new(200));
    let stop = Arc::new(AtomicBool::new(false));
    let (st_bg, stop_bg) = (Arc::clone(&status), Arc::clone(&stop));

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
            let req = String::from_utf8_lossy(&raw[..n]).into_owned();
            let first_line = req.lines().next().unwrap_or("");
            let code = st_bg.load(Ordering::Relaxed);
            let body = if code == 200 {
                "1\n".to_string()
            } else {
                format!("CH error on request: {first_line}")
            };
            let resp = format!(
                "HTTP/1.1 {code} Status\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
        }
    });

    let dir = ScopedTempDir::new("r13_p0_1_ch_doc");
    let ckpt = dir.join("ckpt").to_string_lossy().replace('\\', "/");
    let user_tok = ["ch", "svc", "user"].join("_");
    let url_pw = ["ephem", "ch", "urlpw", "101"].join("_");
    let q_pw = ["ephem", "ch", "qpw", "202"].join("_");
    let frag_tok = ["ephem", "ch", "frag", "303"].join("_");
    let dirty_ep = format!("http://{user_tok}:{url_pw}@{addr}?password={q_pw}#{frag_tok}");

    let yaml = format!(
        r#"version: 1
name: r13_ch_doc
read_mode: full_snapshot
write_mode: append
source:
  kind: sidecar
  program: dummy_bin
sink:
  kind: clickhouse
  endpoints: ["{dirty_ep}"]
  database: analytics
  connect_timeout_ms: 1500
  io_timeout_ms: 1500
state:
  checkpoint_dir: "{ckpt}"
"#
    );
    let spec = parse_job_yaml_expanded(&yaml).expect("parse clickhouse doctor yaml");

    // 1) PASS path: active_endpoint must be sanitized to scheme://host:port with zero credentials/query/fragment
    let rep_ok = run_doctor_checks(&spec);
    let ch_pass = rep_ok
        .checks
        .iter()
        .find(|c| c.name == "sink.clickhouse.connect")
        .expect("sink.clickhouse.connect present");
    assert_eq!(ch_pass.status, DoctorStatus::Pass, "expected PASS: {:?}", ch_pass);
    assert!(
        ch_pass.detail.contains(&format!("http://{addr}")),
        "expected sanitized endpoint http://{addr}, got: {}",
        ch_pass.detail
    );
    for secret in [&user_tok, &url_pw, &q_pw, &frag_tok] {
        assert!(
            !ch_pass.detail.contains(secret),
            "leaked secret '{secret}' in PASS detail: {}",
            ch_pass.detail
        );
    }

    // 2) FAIL path: server echoes query string in error body -> must be scrubbed too
    status.store(500, Ordering::Relaxed);
    let rep_err = run_doctor_checks(&spec);
    let ch_fail = rep_err
        .checks
        .iter()
        .find(|c| c.name == "sink.clickhouse.connect")
        .expect("sink.clickhouse.connect fail present");
    assert_eq!(ch_fail.status, DoctorStatus::Fail);
    for secret in [&url_pw, &q_pw, &frag_tok] {
        assert!(
            !ch_fail.detail.contains(secret),
            "leaked secret '{secret}' in FAIL detail: {}",
            ch_fail.detail
        );
    }

    stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(addr);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P0-5 (doctor_m3.rs slice): MongoDB URI host sanitization & scrubbing
// ---------------------------------------------------------------------------

fn write_mock_mongo_sidecar(dir: &ScopedTempDir, name: &str, ok_mode: bool) -> String {
    #[cfg(windows)]
    {
        let p = dir.join(format!("{name}.cmd"));
        let body = if ok_mode {
            "@echo off\r\necho {\"ok\":true,\"replica_set\":\"rs0\",\"writable_primary\":true}\r\n"
        } else {
            "@echo off\r\necho {\"ok\":false,\"error\":\"connect failed to %DELTARING_MONGO_HOST%\"}\r\n"
        };
        std::fs::write(&p, body).unwrap();
        p.to_string_lossy().replace('\\', "/")
    }
    #[cfg(not(windows))]
    {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(format!("{name}.sh"));
        let body = if ok_mode {
            "#!/bin/sh\necho '{\"ok\":true,\"replica_set\":\"rs0\",\"writable_primary\":true}'\n"
        } else {
            "#!/bin/sh\nprintf '{\"ok\":false,\"error\":\"connect failed to %s\"}\\n' \"$DELTARING_MONGO_HOST\"\n"
        };
        std::fs::write(&p, body).unwrap();
        let mut perms = std::fs::metadata(&p).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&p, perms).unwrap();
        p.to_string_lossy().into_owned()
    }
}

#[test]
fn p0_5_doctor_m3_mongodb_sanitizes_uri_host_credentials_on_pass_and_fail() {
    let dir = ScopedTempDir::new("r13_p0_5_mongo_doc");
    let ckpt = dir.join("ckpt").to_string_lossy().replace('\\', "/");
    let ok_bin = write_mock_mongo_sidecar(&dir, "mongo_ok", true);
    let fail_bin = write_mock_mongo_sidecar(&dir, "mongo_fail", false);

    let user_tok = ["mongo", "app", "usr"].join("_");
    let pw_prefix = ["ephem", "mgpw"].join("_");
    let pw_suffix = ["991"].join("");
    let pw_enc = format!("{pw_prefix}%40{pw_suffix}");
    let pw_dec = format!("{pw_prefix}@{pw_suffix}");
    let q_tok = ["ephem", "mgtok", "442"].join("_");
    let frag_tok = ["ephem", "mgfrag", "553"].join("_");
    let dirty_uri = format!(
        "mongodb+srv://{user_tok}:{pw_enc}@cluster0.example.net/app_db?retryWrites=true&authToken={q_tok}#{frag_tok}"
    );

    let build_spec = |bin: &str| {
        let yaml = format!(
            r#"version: 1
name: r13_mongo_doc
read_mode: full_snapshot
write_mode: append
source:
  kind: mongodb
  host: "{dirty_uri}"
  database: app_db
  sidecar_bin: "{bin}"
sink:
  kind: mongodb
  host: "{dirty_uri}"
  database: app_db
  sidecar_bin: "{bin}"
state:
  checkpoint_dir: "{ckpt}"
"#
        );
        parse_job_yaml_expanded(&yaml).expect("parse mongo doctor yaml")
    };

    // 1) PASS path for both source & sink
    let rep_ok = run_doctor_checks(&build_spec(&ok_bin));
    for check_name in ["source.mongodb.connect", "sink.mongodb.connect"] {
        let chk = rep_ok
            .checks
            .iter()
            .find(|c| c.name == check_name)
            .unwrap_or_else(|| panic!("missing {check_name} in {:?}", rep_ok.checks));
        assert_eq!(chk.status, DoctorStatus::Pass, "{check_name}: {:?}", chk);
        assert!(
            chk.detail.contains("mongodb+srv://cluster0.example.net/app_db"),
            "expected sanitized URI in {check_name}: {}",
            chk.detail
        );
        for leak in [&user_tok, &pw_enc, &pw_dec, &q_tok, &frag_tok] {
            assert!(
                !chk.detail.contains(leak),
                "leaked '{leak}' in {check_name} PASS: {}",
                chk.detail
            );
        }
    }

    // 2) FAIL path where sidecar echoes raw DELTARING_MONGO_HOST in error message
    let rep_fail = run_doctor_checks(&build_spec(&fail_bin));
    for check_name in ["source.mongodb.connect", "sink.mongodb.connect"] {
        let chk = rep_fail
            .checks
            .iter()
            .find(|c| c.name == check_name)
            .unwrap_or_else(|| panic!("missing {check_name} in {:?}", rep_fail.checks));
        assert_eq!(chk.status, DoctorStatus::Fail, "{check_name}: {:?}", chk);
        for leak in [&pw_enc, &pw_dec, &q_tok, &frag_tok] {
            assert!(
                !chk.detail.contains(leak),
                "leaked '{leak}' in {check_name} FAIL: {}",
                chk.detail
            );
        }
    }
}

// ---------------------------------------------------------------------------
// P1-1: RedisSink Stream caps, mask validation & `_empty` sentinel fix
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MiniRedis {
    hashes: BTreeMap<String, BTreeMap<String, String>>,
    strings: BTreeMap<String, String>,
    streams: BTreeMap<String, Vec<Vec<(String, String)>>>,
    commands: Vec<Vec<String>>,
}

struct MockRedis {
    addr: SocketAddr,
    state: Arc<Mutex<MiniRedis>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockRedis {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new(Mutex::new(MiniRedis::default()));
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
                            loop {
                                let Ok(cmd) = read_resp_value(&mut reader) else { break };
                                let Some(items) = cmd.into_array() else { break };
                                let args: Vec<String> = items
                                    .into_iter()
                                    .map(|v| v.as_str().unwrap_or("").to_string())
                                    .collect();
                                if args.is_empty() { break; }
                                let op = args[0].to_ascii_uppercase();
                                let reply = {
                                    let mut g = st.lock().unwrap();
                                    g.commands.push(args.clone());
                                    match op.as_str() {
                                        "HELLO" => RespValue::Map(vec![(
                                            RespValue::BulkString(b"proto".to_vec()),
                                            RespValue::Integer(3),
                                        )]),
                                        "HSET" => {
                                            let h = g.hashes.entry(args[1].clone()).or_default();
                                            for p in args[2..].chunks(2) {
                                                if p.len() == 2 {
                                                    h.insert(p[0].clone(), p[1].clone());
                                                }
                                            }
                                            RespValue::Integer(1)
                                        }
                                        "HDEL" => {
                                            if let Some(h) = g.hashes.get_mut(&args[1]) {
                                                for f in &args[2..] { h.remove(f); }
                                            }
                                            RespValue::Integer(1)
                                        }
                                        "SET" => {
                                            g.strings.insert(args[1].clone(), args[2].clone());
                                            RespValue::SimpleString("OK".into())
                                        }
                                        "DEL" => {
                                            g.hashes.remove(&args[1]);
                                            g.strings.remove(&args[1]);
                                            RespValue::Integer(1)
                                        }
                                        "XADD" => {
                                            let s = g.streams.entry(args[1].clone()).or_default();
                                            let pairs = args[3..]
                                                .chunks(2)
                                                .filter(|c| c.len() == 2)
                                                .map(|c| (c[0].clone(), c[1].clone()))
                                                .collect();
                                            s.push(pairs);
                                            RespValue::BulkString(b"1700000000001-0".to_vec())
                                        }
                                        _ => RespValue::SimpleString("OK".into()),
                                    }
                                };
                                if write_resp_value(reader.get_mut(), &reply).is_err()
                                    || reader.get_mut().flush().is_err()
                                {
                                    break;
                                }
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            for w in workers { let _ = w.join(); }
        });
        Self { addr, state, stop, handle: Some(handle) }
    }
}

impl Drop for MockRedis {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn redis_cfg(addr: SocketAddr, data_type: RedisSinkDataType) -> RedisSinkConfig {
    RedisSinkConfig {
        host: "127.0.0.1".into(),
        port: addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        data_type,
        key_template: "orders:{id}".into(),
        stream_key: (data_type == RedisSinkDataType::Stream).then(|| "orders:stream".into()),
        ttl_seconds: None,
        stream_maxlen: None,
        pipeline_batch: 16,
        max_pipeline_bytes: 65_536,
        drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    }
}

#[test]
fn p1_1_redis_sink_guards_stream_caps_partial_masks_and_empty_sentinel() {
    let srv = MockRedis::start();
    let tbl = TableId::new("redis", "orders");

    // 1) Hash sink: seed orders:1 {id=1, bio=keep_me}
    let mut hsink = RedisSink::from_config(&redis_cfg(srv.addr, RedisSinkDataType::Hash), &tbl, &["id".into()], 1).unwrap();
    let seed = two_col_batch(&[(1, Some("keep_me"))]);
    hsink.begin_epoch("h1", 1, WriteMode::Upsert).unwrap();
    hsink.write_op(SinkWriteOp::Upsert { batch: &seed, changed_cols_mask: None }).unwrap();
    let t1 = hsink.prepare_epoch("h1", 1).unwrap();
    hsink.commit_epoch(&t1).unwrap();

    // Truncated / oversized masks MUST fail with InvalidInput (never HDEL trailing NULLs!)
    let null_bio = two_col_batch(&[(1, None)]);
    hsink.begin_epoch("h2", 2, WriteMode::Upsert).unwrap();
    assert!(matches!(
        hsink.write_op(SinkWriteOp::Upsert { batch: &null_bio, changed_cols_mask: Some(&[true]) }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(
        hsink.write_op(SinkWriteOp::Upsert { batch: &null_bio, changed_cols_mask: Some(&[true, true, true]) }),
        Err(ConnectorError::InvalidInput(_))
    ));
    // All-false partial mask MUST succeed AND MUST NOT emit bogus `_empty` field
    hsink.write_op(SinkWriteOp::Upsert { batch: &null_bio, changed_cols_mask: Some(&[false, false]) }).unwrap();
    let t2 = hsink.prepare_epoch("h2", 2).unwrap();
    hsink.commit_epoch(&t2).unwrap();
    {
        let g = srv.state.lock().unwrap();
        let h = &g.hashes["orders:1"];
        assert_eq!(h.get("bio").map(String::as_str), Some("keep_me"));
        assert!(!h.contains_key("_empty"), "all-false partial mask must NOT inject _empty field: {h:?}");
        assert!(
            !g.commands.iter().any(|c| c.iter().any(|a| a == "_empty")),
            "HSET _empty must NOT be emitted when changed_cols is Some"
        );
    }

    // OrderedChangelog with __op at index 0 + mask excluding __op (len 2) and including __op (len 3)
    let op_schema = Arc::new(Schema::new(vec![
        Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("bio", DataType::Utf8View, true),
    ]));
    let op_rb = RecordBatch::try_new(
        op_schema,
        vec![
            Arc::new(UInt8Array::from(vec![0u8])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("updated_bio")])),
        ],
    )
    .unwrap();
    hsink.begin_epoch("h3", 3, WriteMode::Upsert).unwrap();
    // Truncated mask (len 1 on 2 data cols) rejected
    let bad_cb = make_cb(op_rb.clone(), Some(vec![true]));
    assert!(matches!(hsink.write_op(SinkWriteOp::OrderedChangelog(&bad_cb)), Err(ConnectorError::InvalidInput(_))));
    // Mask excluding __op (len 2: id=false, bio=true) updates ONLY bio
    let cb_excl = make_cb(op_rb.clone(), Some(vec![false, true]));
    hsink.write_op(SinkWriteOp::OrderedChangelog(&cb_excl)).unwrap();
    let t3 = hsink.prepare_epoch("h3", 3).unwrap();
    hsink.commit_epoch(&t3).unwrap();
    assert_eq!(srv.state.lock().unwrap().hashes["orders:1"]["bio"], "updated_bio");

    // 2) JsonString sink: rejects any false mask bit on Upsert and OrderedChangelog
    let mut jsink = RedisSink::from_config(&redis_cfg(srv.addr, RedisSinkDataType::JsonString), &tbl, &["id".into()], 1).unwrap();
    jsink.begin_epoch("j1", 1, WriteMode::Upsert).unwrap();
    assert!(matches!(
        jsink.write_op(SinkWriteOp::Upsert { batch: &null_bio, changed_cols_mask: Some(&[true, false]) }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(
        jsink.write_op(SinkWriteOp::Upsert { batch: &null_bio, changed_cols_mask: Some(&[true]) }),
        Err(ConnectorError::InvalidInput(_))
    ));
    let partial_cb = make_cb(null_bio.clone(), Some(vec![true, false]));
    assert!(matches!(
        jsink.write_op(SinkWriteOp::OrderedChangelog(&partial_cb)),
        Err(ConnectorError::InvalidInput(_))
    ));
    // All-true full mask succeeds on JsonString
    assert_eq!(
        jsink.write_op(SinkWriteOp::Upsert { batch: &seed, changed_cols_mask: Some(&[true, true]) }).unwrap(),
        1
    );

    // 3) Stream sink: rejects Upsert, DeleteByKey, and partial OrderedChangelog mask; allows Append & full OrderedChangelog
    let mut ssink = RedisSink::from_config(&redis_cfg(srv.addr, RedisSinkDataType::Stream), &tbl, &["id".into()], 1).unwrap();
    ssink.begin_epoch("s1", 1, WriteMode::Append).unwrap();
    assert!(matches!(
        ssink.write_op(SinkWriteOp::Upsert { batch: &seed, changed_cols_mask: None }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(
        ssink.write_op(SinkWriteOp::DeleteByKey(&seed)),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(
        ssink.write_op(SinkWriteOp::OrderedChangelog(&partial_cb)),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert_eq!(ssink.write_op(SinkWriteOp::Append(&seed)).unwrap(), 1);
    let full_cb = make_cb(seed, Some(vec![true, true]));
    assert_eq!(ssink.write_op(SinkWriteOp::OrderedChangelog(&full_cb)).unwrap(), 1);
}

// ---------------------------------------------------------------------------
// P1-2: KafkaTransactionalSink write_op active_epoch, codec-cap & mask guards
// ---------------------------------------------------------------------------

#[test]
fn p1_2_kafka_sink_guards_active_epoch_codec_caps_overwrite_and_masks() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port() as i32;
    let stop = Arc::new(AtomicBool::new(false));
    let produce_calls = Arc::new(AtomicUsize::new(0));
    let (stop_bg, prod_bg) = (Arc::clone(&stop), Arc::clone(&produce_calls));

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
                    3 => encode_metadata_v4("127.0.0.1", &[(1, port)], "events"),
                    22 => {
                        let mut b = Vec::new();
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b.extend_from_slice(&7i64.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
                        b
                    }
                    0 => {
                        prod_bg.fetch_add(1, Ordering::AcqRel);
                        let mut b = Vec::new();
                        b.extend_from_slice(&1i32.to_be_bytes());
                        push_kstr(&mut b, "events");
                        b.extend_from_slice(&1i32.to_be_bytes());
                        b.extend_from_slice(&0i32.to_be_bytes());
                        b.extend_from_slice(&0i16.to_be_bytes());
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
            client_id: "r13-kafka-guards".into(),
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

    let rb = two_col_batch(&[(1, Some("a"))]);
    let cb_plain = make_cb(rb.clone(), None);
    let cb_partial = make_cb(rb.clone(), Some(vec![true, false]));
    let cb_short = make_cb(rb.clone(), Some(vec![true]));
    let cb_full = make_cb(rb.clone(), Some(vec![true, true]));

    // 1) Non-CDC codecs (Jsonl, Csv, RawBytes)
    for codec in [
        Arc::new(JsonlCodec) as Arc<dyn StreamFormatCodec>,
        Arc::new(CsvCodec::default()),
        Arc::new(RawBytesCodec),
    ] {
        let mut sink = KafkaTransactionalSink::connect(cfg.clone(), codec).unwrap();
        // Before begin_epoch -> InvalidInput
        assert!(matches!(sink.write_op(SinkWriteOp::Append(&rb)), Err(ConnectorError::InvalidInput(_))));
        sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        assert!(matches!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(sink.write_op(SinkWriteOp::DeleteByKey(&rb)), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(sink.write_op(SinkWriteOp::DeleteExactRows(&rb)), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_plain)), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(
            sink.write_op(SinkWriteOp::OverwritePartition { partition: "p=1", batch: &rb }),
            Err(ConnectorError::InvalidInput(_))
        ));
    }
    assert_eq!(produce_calls.load(Ordering::Acquire), 0, "rejected ops must NEVER publish to broker");

    // 2) CDC codecs (CdcJson, ArrowIpc): require active_epoch, reject OverwritePartition & partial/mismatched masks
    for codec in [
        Arc::new(CdcJsonCodec::default()) as Arc<dyn StreamFormatCodec>,
        Arc::new(ArrowIpcCodec),
    ] {
        let mut sink = KafkaTransactionalSink::connect(cfg.clone(), codec).unwrap();
        assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_plain)), Err(ConnectorError::InvalidInput(_))));
        sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
        assert!(matches!(
            sink.write_op(SinkWriteOp::OverwritePartition { partition: "p=1", batch: &rb }),
            Err(ConnectorError::InvalidInput(_))
        ));
        assert!(matches!(
            sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }),
            Err(ConnectorError::InvalidInput(_))
        ));
        assert!(matches!(
            sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }),
            Err(ConnectorError::InvalidInput(_))
        ));
        assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_partial)), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_short)), Err(ConnectorError::InvalidInput(_))));
        // Valid ops succeed
        assert_eq!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(), 1);
        assert_eq!(sink.write_op(SinkWriteOp::DeleteByKey(&rb)).unwrap(), 1);
        assert_eq!(sink.write_op(SinkWriteOp::DeleteExactRows(&rb)).unwrap(), 1);
        assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_full)).unwrap(), 1);
    }

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-3: NatsJetStreamSink write_op active_epoch, cap, OverwritePartition & mask guards
// ---------------------------------------------------------------------------

#[test]
fn p1_3_nats_sink_guards_active_epoch_caps_overwrite_and_masks() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);

    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut workers = Vec::new();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            workers.push(thread::spawn(move || {
                let _ = s.set_nonblocking(false);
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let info = "INFO {\"server_id\":\"M\",\"version\":\"2.10\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":true}\r\n";
                if s.write_all(info.as_bytes()).is_err() || s.flush().is_err() { return; }
                let mut buf = [0u8; 1024];
                while let Ok(n) = s.read(&mut buf) {
                    if n == 0 { break; }
                    let txt = String::from_utf8_lossy(&buf[..n]);
                    if txt.contains("PING") {
                        let _ = s.write_all(b"PONG\r\n");
                        let _ = s.flush();
                    }
                }
            }));
        }
        for w in workers { let _ = w.join(); }
    });

    let cols = vec![ColumnSpec::new("id", "i64", false), ColumnSpec::new("bio", "utf8", true)];
    let make_cfg = |format: StreamFormatConfig| NatsSinkConfig {
        servers: vec![addr.clone()],
        stream: Some("ORDERS".into()),
        subject: "orders.v1".into(),
        auth_mode: NatsAuthMode::None,
        user: None,
        password: None,
        token: None,
        format,
        key_columns: vec!["id".into()],
        drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };

    let tid = TableId::new("nats", "orders");
    let rb = two_col_batch(&[(1, Some("a"))]);
    let cb_plain = make_cb(rb.clone(), None);
    let cb_partial = make_cb(rb.clone(), Some(vec![true, false]));
    let cb_short = make_cb(rb.clone(), Some(vec![true]));
    let cb_full = make_cb(rb.clone(), Some(vec![true, true]));

    // 1) Non-CDC (Jsonl): rejects before begin_epoch AND rejects Upsert/Delete/OverwritePartition/OrderedChangelog
    let mut json_sink = NatsJetStreamSink::from_config(
        &make_cfg(StreamFormatConfig::Jsonl { columns: cols.clone() }),
        &tid,
        &["id".into()],
        1,
    )
    .unwrap();
    assert!(matches!(json_sink.write_op(SinkWriteOp::Append(&rb)), Err(ConnectorError::InvalidInput(_))));
    json_sink.begin_epoch("n1", 1, WriteMode::Append).unwrap();
    assert!(matches!(json_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(json_sink.write_op(SinkWriteOp::DeleteByKey(&rb)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(json_sink.write_op(SinkWriteOp::DeleteExactRows(&rb)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(
        json_sink.write_op(SinkWriteOp::OverwritePartition { partition: "p=1", batch: &rb }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(json_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_plain)), Err(ConnectorError::InvalidInput(_))));
    assert_eq!(json_sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 1);

    // 2) CDC (CdcJson): accepts OrderedChangelog (full/None mask only), still rejects Upsert/Delete/OverwritePartition/partial mask
    let mut cdc_sink = NatsJetStreamSink::from_config(
        &make_cfg(StreamFormatConfig::CdcJson {
            op_field: "op".into(),
            before_field: "before".into(),
            after_field: "after".into(),
            ts_field: "ts_ms".into(),
            columns: cols,
        }),
        &tid,
        &["id".into()],
        1,
    )
    .unwrap();
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_plain)), Err(ConnectorError::InvalidInput(_))));
    cdc_sink.begin_epoch("n2", 2, WriteMode::Append).unwrap();
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::DeleteByKey(&rb)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::DeleteExactRows(&rb)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(
        cdc_sink.write_op(SinkWriteOp::OverwritePartition { partition: "p=1", batch: &rb }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_partial)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_short)), Err(ConnectorError::InvalidInput(_))));
    assert_eq!(cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_full)).unwrap(), 1);
    assert_eq!(cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_plain)).unwrap(), 1);

    stop.store(true, Ordering::Relaxed);
    drop(json_sink);
    drop(cdc_sink);
    let _ = TcpStream::connect(&addr);
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-4: SchemaRegistryCodec Protobuf sanitized record_names across restart & consumer
// ---------------------------------------------------------------------------

#[test]
fn p1_4_sr_protobuf_sanitized_record_names_survive_restart_and_consumer_decode() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let next_id = Arc::new(AtomicU32::new(1));
    let by_id: Arc<Mutex<HashMap<u32, (String, String)>>> = Arc::new(Mutex::new(HashMap::new()));
    let subjects: Arc<Mutex<HashMap<String, Vec<u32>>>> = Arc::new(Mutex::new(HashMap::new()));
    let (stop_bg, nid_bg, by_id_bg, subj_bg) = (
        Arc::clone(&stop),
        Arc::clone(&next_id),
        Arc::clone(&by_id),
        Arc::clone(&subjects),
    );

    let srv = thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        while !stop_bg.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(5));
                continue;
            };
            s.set_nonblocking(false).unwrap();
            let (mut raw, mut tmp) = (Vec::new(), [0u8; 4096]);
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
            let (method, path) = (rl.next().unwrap_or(""), rl.next().unwrap_or("/"));
            let clen: usize = lines
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, v)| v.trim().parse().ok())
                .unwrap_or(0);
            while raw.len() < hdr_end + clen {
                match s.read(&mut tmp) { Ok(0) | Err(_) => break, Ok(n) => raw.extend_from_slice(&tmp[..n]) }
            }
            let body = &raw[hdr_end..(hdr_end + clen).min(raw.len())];
            let (status, resp_body) = if method == "GET" && path.ends_with("/versions/latest") {
                let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions/latest");
                let id_opt = subj_bg.lock().unwrap().get(subj).and_then(|v| v.last().copied());
                match id_opt.and_then(|id| by_id_bg.lock().unwrap().get(&id).cloned().map(|x| (id, x))) {
                    Some((id, (st, sc))) => (200, json!({"id": id, "version": 1, "subject": subj, "schemaType": st, "schema": sc}).to_string()),
                    None => (404, r#"{"error_code":40401}"#.into()),
                }
            } else if method == "POST" && path.ends_with("/versions") {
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

    let rb = two_col_batch(&[(77, Some("hello"))]);
    let schema = rb.schema();
    let cb = make_cb(rb, None);

    for (idx, rec_name) in ["com.my-org.order-v1", "order-v1", "123Order"].iter().enumerate() {
        let subject = format!("subj-{idx}-value");
        let cfg = SchemaRegistryConfig {
            urls: vec![url.clone()],
            auth_mode: SchemaRegistryAuthMode::None,
            user: None,
            password: None,
            token: None,
            subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
            auto_register: true,
            record_name: Some((*rec_name).into()),
            connect_timeout_ms: 2_000,
            io_timeout_ms: 2_000,
            tls: None,
        };
        let (prod, _) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Protobuf, &subject, Some(Arc::clone(&schema)))
            .unwrap_or_else(|e| panic!("initial auto_register for '{rec_name}' failed: {e}"));
        let enc = prod.encode_batch(&cb, &["id".into()]).unwrap();
        assert_eq!(enc.len(), 1);

        // Restart producer against already-registered subject with raw unsanitized record_name
        let (restarted, _) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Protobuf, &subject, None)
            .unwrap_or_else(|e| panic!("restart for '{rec_name}' failed: {e}"));
        assert_eq!(restarted.cached_sink_schema_id(), prod.cached_sink_schema_id());

        // Fresh consumer with cold cache (hitting resolve_compiled via /schemas/ids/{id})
        let mut cons_cfg = cfg.clone();
        cons_cfg.auto_register = false;
        let (consumer, _) = SchemaRegistryCodec::from_config(
            &cons_cfg,
            SchemaRegistryType::Protobuf,
            "unrelated-missing-subject",
            Some(Arc::clone(&schema)),
        )
        .unwrap();
        let dec = consumer
            .decode_batch(&[(enc[0].value.as_deref().unwrap(), 1000)], &schema, 1, 1, 1)
            .unwrap();
        assert_eq!(dec.batch.dlq_count(), 0, "consumer must NOT DLQ sanitized record_name '{rec_name}'");
        assert_eq!(dec.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 77);
    }

    // Genuinely missing record_name must still return InvalidInput
    let bad_cfg = SchemaRegistryConfig {
        urls: vec![url.clone()],
        auth_mode: SchemaRegistryAuthMode::None,
        user: None,
        password: None,
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
        auto_register: false,
        record_name: Some("DoesNotExist".into()),
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };
    assert!(matches!(
        SchemaRegistryCodec::from_config(&bad_cfg, SchemaRegistryType::Protobuf, "subj-0-value", None),
        Err(ConnectorError::InvalidInput(_))
    ));

    stop.store(true, Ordering::Relaxed);
    let _ = TcpStream::connect(url.trim_start_matches("http://"));
    let _ = srv.join();
}

// ---------------------------------------------------------------------------
// P1-5: ArrowIpcCodec __op-only frame with empty target_schema isolates to DLQ
// ---------------------------------------------------------------------------

fn encode_ipc_raw(rb: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = StreamWriter::try_new(&mut buf, rb.schema().as_ref()).unwrap();
    w.write(rb).unwrap();
    w.finish().unwrap();
    buf
}

#[test]
fn p1_5_arrow_ipc_op_only_frame_with_empty_schema_isolates_without_fabrication() {
    let op_only_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false)])),
        vec![Arc::new(UInt8Array::from(vec![0u8, 1u8]))],
    )
    .unwrap();
    let op_only_frame = encode_ipc_raw(&op_only_rb);

    let valid_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("status", DataType::UInt8, false),
            Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
        ])),
        vec![Arc::new(UInt8Array::from(vec![42u8])), Arc::new(UInt8Array::from(vec![0u8]))],
    )
    .unwrap();
    let valid_frame = encode_ipc_raw(&valid_rb);

    let ipc = ArrowIpcCodec;
    let empty_schema = Arc::new(Schema::empty());

    // (a) Only __op-only frame with empty target_schema -> ConnectorError::Protocol (not Arrow InvalidArgumentError!)
    let err = ipc
        .decode_batch(&[(op_only_frame.as_slice(), 100)], &empty_schema, 1, 1, 1)
        .expect_err("unschematized __op-only batch must return Protocol error");
    assert!(matches!(err, ConnectorError::Protocol(_)), "expected Protocol, got {err:?}");

    // (b) __op-only frame followed by valid [status, __op] frame -> frame 0 is DLQ null row, ZERO column fabrication!
    let dec = ipc
        .decode_batch(
            &[(op_only_frame.as_slice(), 100), (valid_frame.as_slice(), 101)],
            &empty_schema,
            1,
            1,
            2,
        )
        .expect("decode __op-only + valid");
    assert_eq!(dec.batch.num_rows(), 2, "1 DLQ null row + 1 clean row");
    assert_eq!(dec.batch.dlq_count(), 1);
    assert!(!dec.batch.is_row_valid(0), "leading __op-only frame must be dirty in dlq_mask");
    assert!(dec.batch.is_row_valid(1));
    let status = dec.batch.payload.column(0).as_any().downcast_ref::<UInt8Array>().unwrap();
    assert!(status.is_null(0));
    assert_eq!(status.value(1), 42);

    // (c) Valid frame followed by __op-only frame -> trailing frame isolated in dlq_mask
    let dec2 = ipc
        .decode_batch(
            &[(valid_frame.as_slice(), 100), (op_only_frame.as_slice(), 101)],
            &empty_schema,
            1,
            1,
            3,
        )
        .expect("decode valid + __op-only");
    assert_eq!(dec2.batch.num_rows(), 2);
    assert_eq!(dec2.batch.dlq_count(), 1);
    assert!(dec2.batch.is_row_valid(0) && !dec2.batch.is_row_valid(1));
}

// ---------------------------------------------------------------------------
// P1-6: CsvCodec & build_stream_codec reject non-ASCII delimiter/quote/escape
// ---------------------------------------------------------------------------

#[test]
fn p1_6_csv_codec_rejects_non_ascii_delimiter_quote_and_escape_without_panicking() {
    let cols = vec![ColumnSpec::new("name", "utf8", true)];
    let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8View, true)]));
    let utf8_e = "é".as_bytes(); // [0xC3, 0xA9]
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringViewArray::from(vec![Some("é")]))],
    )
    .unwrap();
    let cb = make_cb(rb, None);

    // build_stream_codec rejects non-ASCII delimiter and quote
    assert!(matches!(
        build_stream_codec(&StreamFormatConfig::Csv { delimiter: 0xA9, has_header: false, quote: b'"', columns: cols.clone() }),
        Err(ConnectorError::InvalidInput(_))
    ));
    assert!(matches!(
        build_stream_codec(&StreamFormatConfig::Csv { delimiter: b',', has_header: false, quote: 0xC3, columns: cols }),
        Err(ConnectorError::InvalidInput(_))
    ));

    // Direct CsvCodec decode_batch & encode_batch reject non-ASCII delimiter, quote, escape without UTF-8 panic
    let bad_codecs = [
        CsvCodec { delimiter: 0xA9, ..CsvCodec::default() },
        CsvCodec { quote: 0xC3, ..CsvCodec::default() },
        CsvCodec { escape: Some(0xC3), ..CsvCodec::default() },
    ];
    for c in &bad_codecs {
        assert!(matches!(c.decode_batch(&[(utf8_e, 1000)], &schema, 1, 1, 1), Err(ConnectorError::InvalidInput(_))));
        assert!(matches!(c.encode_batch(&cb, &[]), Err(ConnectorError::InvalidInput(_))));
    }

    // Valid ASCII CsvCodec decodes multi-byte UTF-8 cleanly
    let ok = CsvCodec { delimiter: b',', quote: b'"', escape: Some(b'\\'), has_header: false, null_literal: None };
    let dec = ok.decode_batch(&[(utf8_e, 1000)], &schema, 1, 1, 1).unwrap();
    assert_eq!(dec.batch.dlq_count(), 0);
    assert_eq!(dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "é");
}

// ---------------------------------------------------------------------------
// P1-7: BrokerNode::addr() brackets IPv6 hosts
// ---------------------------------------------------------------------------

#[test]
fn p1_7_kafka_broker_node_addr_brackets_ipv6_hosts() {
    let v6_loopback = BrokerNode { node_id: 1, host: "::1".into(), port: 9092 };
    assert_eq!(v6_loopback.addr(), "[::1]:9092");
    assert_eq!(split_host_port(&v6_loopback.addr(), 9092).unwrap(), ("::1".into(), 9092));

    let v6_full = BrokerNode { node_id: 2, host: "2001:db8::1".into(), port: 9093 };
    assert_eq!(v6_full.addr(), "[2001:db8::1]:9093");
    assert_eq!(split_host_port(&v6_full.addr(), 9092).unwrap(), ("2001:db8::1".into(), 9093));

    let v6_already = BrokerNode { node_id: 3, host: "[::1]".into(), port: 9092 };
    assert_eq!(v6_already.addr(), "[::1]:9092");

    let v4 = BrokerNode { node_id: 4, host: "127.0.0.1".into(), port: 9092 };
    assert_eq!(v4.addr(), "127.0.0.1:9092");

    let dns = BrokerNode { node_id: 5, host: "broker-0.kafka.local".into(), port: 9092 };
    assert_eq!(dns.addr(), "broker-0.kafka.local:9092");

    // End-to-end IPv6 loopback check when host supports [::1]
    if let Ok(listener) = TcpListener::bind("[::1]:0") {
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
                        3 => encode_metadata_v4("::1", &[(1, port)], "v6_events"),
                        2 => {
                            let mut b = Vec::new();
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut b, "v6_events");
                            b.extend_from_slice(&1i32.to_be_bytes());
                            b.extend_from_slice(&0i32.to_be_bytes());
                            b.extend_from_slice(&0i16.to_be_bytes());
                            b.extend_from_slice(&(-1i64).to_be_bytes());
                            b.extend_from_slice(&12i64.to_be_bytes());
                            b
                        }
                        _ => break,
                    };
                    if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
                }
            }
        });

        let mut cli = KafkaClusterClient::new(KafkaClusterConfig {
            brokers: vec![format!("[::1]:{port}")],
            client_id: "r13-v6".into(),
            sasl: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(2),
            tls: None,
        });
        cli.refresh_metadata(Some(&["v6_events".into()])).expect("IPv6 Metadata v4");
        let offs = cli.list_offsets_all("v6_events", &[0], -1, false).expect("IPv6 broker connection via BrokerNode::addr()");
        assert_eq!(offs.get(&0), Some(&12));

        stop.store(true, Ordering::Relaxed);
        drop(cli);
        let _ = srv.join();
    }
}
