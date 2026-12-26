//! Round-2 Unit `R2-U6-search-redis-dw-http` (`C-P1-11..17`) Architectural Regression Suite.
//!
//! Verifies every Round-2 invariant across Search, Redis, BigQuery, Snowflake, and HTTP Sink:
//! - `C-P1-11`: Search & Redis partial `changed_cols_mask` + paired `(-U, +U)` coalescing,
//!   unpaired `-U` fail-closed, Redis non-Hash partial mask guard, `_delete_by_query` checks.
//! - `C-P1-12`: Reference-counted `PitGuard` out-of-order slice drop + rotated PIT close,
//!   `Date32` `strict_date||epoch_millis` round-trip, `"_doc"` non-PIT sort, scrubbed/512B errors.
//! - `C-P1-13`: Dead-master `CLUSTER SLOTS` failover refresh + retry (`exec_prepared_batch` &
//!   `XREAD` CDC), empty `CLUSTER SLOTS` non-clobber, `WRONGTYPE`-only DLQ, `SCAN` dedup,
//!   `-NOAUTH` fail-fast with `ConnectorError::Protocol`.
//! - `C-P1-14`: BigQuery Parquet `UInt64 -> Decimal128(38,0)` & `Timestamp(ns -> us)`,
//!   `Time32/64` JSON, `streamingBuffer` fallback, `pageToken`, ordered `Evolve` DDL.
//! - `C-P1-15`: Snapshot-pinned `FOR SYSTEM_TIME AS OF` / `AT(TIMESTAMP => ...)` with fallback,
//!   keyed `tie_count_at_wm` + `wm >= prev_wm AND wm <= hi_wm` concurrent-tie recovery
//!   (late `(wm=10, pk=100)` after Poll 1 `(10, 500)` IS captured!), keyless `wm < hi_wm`,
//!   and expanded lexicographic disjunctions (zero tuple inequalities).
//! - `C-P1-16`: Snowflake validate-before-upload (zero leaked S3 PUTs), `PARSE_JSON($1:"col"::VARCHAR)`
//!   & typed Parquet casts, `16_384` `IN` clamp, deterministic `requestId` on `Evolve` DDL.
//! - `C-P1-17`: HTTP Sink `< 300ms` cancellable retry backoff & trimmed `Bearer`/`ApiKey` scrubbing.

#![cfg(all(feature = "search", feature = "redis", feature = "cloud_dw", feature = "http_sink"))]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt64Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use deltaring_connector::{
    with_logical_type, BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig,
    BigQuerySourceConfig, BigQueryWriteStrategy, ChangelogBatch, ColumnEvolution, ConnectorError,
    DropPolicySpec, HttpSinkAuthMode, HttpSinkBodyFormat, HttpSinkConfig, HttpSinkMethod,
    LogicalType, MultiplexedCdcStream, RedactedString, RedisSinkConfig, RedisSinkDataType,
    RedisSourceConfig, RedisSourceMode, RowKind, S3AddressingStyle, S3AuthMode, S3CasHeaderMode,
    S3EndpointSpec, SearchAuthMode, SearchSinkConfig, SearchSourceConfig, SinkSchemaAdmin,
    SinkWriteOp, SnowflakeLoadMode, SnowflakeSinkConfig, SnowflakeSourceConfig, SourceMetadata,
    SplitEnumerator, SplitReader, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_connectors::bigquery::{
    render_lex_gt_disjunction, BigQuerySink, BigQuerySource, BqWatermarkCursor,
};
use deltaring_connectors::http_sync::HttpMethod;
use deltaring_connectors::redis::resp::{read_resp_value, write_resp_value, RespValue};
use deltaring_connectors::redis::{
    hash_slot, RedisCdcStream, RedisClient, RedisClientConfig, RedisClusterClient, RedisSink,
    RedisSource,
};
use deltaring_connectors::search::mapping::{
    arrow_field_to_es_property, es_mapping_response_to_arrow_schema,
};
use deltaring_connectors::snowflake::{
    deterministic_request_id, SnowflakeSink, SnowflakeSource, SnowflakeWatermarkCursor,
};
use deltaring_connectors::{
    ElasticsearchSink, ElasticsearchSource, HttpBulkSink, SearchHttpClient,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rand_core::OsRng;
use rsa::pkcs8::EncodePrivateKey;
use rsa::RsaPrivateKey;
use serde_json::{json, Value};

// ============================================================================
// Shared Minimal Local Mock HTTP & RESP Helpers
// ============================================================================

#[derive(Clone, Debug)]
struct MockReq {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct MockResp {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockResp {
    fn json(status: u16, val: &Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: serde_json::to_vec(val).expect("json"),
        }
    }

    fn text(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "text/plain".into())],
            body: body.into().into_bytes(),
        }
    }

    fn empty(status: u16) -> Self {
        Self { status, headers: Vec::new(), body: Vec::new() }
    }

    fn with_header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_string(), v.to_string()));
        self
    }
}

struct MockHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(MockReq) -> MockResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock http");
        let addr = listener.local_addr().expect("addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let h_fn = Arc::new(handler);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let cb = Arc::clone(&h_fn);
                        workers.push(thread::spawn(move || handle_http_conn(stream, &*cb)));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers { let _ = w.join(); }
        });
        Self { addr, stop, handle: Some(handle) }
    }

    fn url(&self) -> String { format!("http://{}", self.addr) }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn handle_http_conn<F: Fn(MockReq) -> MockResp>(mut stream: TcpStream, handler: &F) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                raw.extend_from_slice(&tmp[..n]);
                if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") { break pos + 4; }
            }
        }
    };
    let head = String::from_utf8_lossy(&raw[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = BTreeMap::new();
    let mut content_len = 0usize;
    let mut chunked = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vt = v.trim().to_string();
            if kl == "content-length" { content_len = vt.parse().unwrap_or(0); }
            if kl == "transfer-encoding" && vt.to_ascii_lowercase().contains("chunked") { chunked = true; }
            headers.insert(kl, vt);
        }
    }
    let mut body = raw[header_end..].to_vec();
    if chunked {
        while !body.windows(5).any(|w| w == b"0\r\n\r\n") {
            match stream.read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => body.extend_from_slice(&tmp[..n]),
            }
        }
        let mut decoded = Vec::new();
        let mut i = 0;
        while i < body.len() {
            let Some(rel) = body[i..].windows(2).position(|w| w == b"\r\n") else { break };
            let sz_s = std::str::from_utf8(&body[i..i + rel]).unwrap_or("0").split(';').next().unwrap_or("0").trim();
            let sz = usize::from_str_radix(sz_s, 16).unwrap_or(0);
            i += rel + 2;
            if sz == 0 { break; }
            if i + sz <= body.len() { decoded.extend_from_slice(&body[i..i + sz]); }
            i += sz + 2;
        }
        body = decoded;
    } else {
        while body.len() < content_len {
            match stream.read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => body.extend_from_slice(&tmp[..n]),
            }
        }
        body.truncate(content_len);
    }
    let resp = handler(MockReq { method, path, headers, body });
    let mut out = format!("HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n", resp.status, resp.body.len());
    for (k, v) in &resp.headers { out.push_str(&format!("{k}: {v}\r\n")); }
    out.push_str("\r\n");
    let _ = stream.write_all(out.as_bytes());
    let _ = stream.write_all(&resp.body);
    let _ = stream.flush();
}

struct MockRespServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockRespServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&[String]) -> RespValue + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock resp");
        let addr = listener.local_addr().expect("addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let h_fn = Arc::new(handler);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let cb = Arc::clone(&h_fn);
                        let st = Arc::clone(&stop_bg);
                        workers.push(thread::spawn(move || {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
                            let mut w = stream.try_clone().unwrap();
                            let mut r = BufReader::new(stream);
                            while !st.load(Ordering::Acquire) {
                                match read_resp_value(&mut r) {
                                    Ok(RespValue::Array(items)) => {
                                        let args: Vec<String> = items.into_iter().map(|v| v.as_str().unwrap_or("").to_string()).collect();
                                        let rep = cb(&args);
                                        if write_resp_value(&mut w, &rep).is_err() { break; }
                                        let _ = w.flush();
                                    }
                                    Ok(_) => break,
                                    Err(ConnectorError::Io(e)) if matches!(e.kind(), std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock) => continue,
                                    Err(_) => break,
                                }
                            }
                        }));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(2)),
                    Err(_) => break,
                }
            }
            for w in workers { let _ = w.join(); }
        });
        Self { addr, stop, handle: Some(handle) }
    }

    fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

impl Drop for MockRespServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn gen_ephemeral_rsa_pem() -> String {
    let key = RsaPrivateKey::new(&mut OsRng, 1024).expect("rsa keygen");
    key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).expect("pem").to_string()
}

fn extract_multipart_payload(body: &[u8], boundary: &str) -> Vec<u8> {
    let delim = format!("--{boundary}").into_bytes();
    let pos: Vec<usize> = body.windows(delim.len()).enumerate().filter_map(|(i, w)| (w == delim.as_slice()).then_some(i)).collect();
    let p2 = &body[pos[1] + delim.len()..pos[2]];
    let idx = p2.windows(4).position(|w| w == b"\r\n\r\n").expect("sep");
    let raw = &p2[idx + 4..];
    raw.strip_suffix(b"\r\n").unwrap_or(raw).to_vec()
}

// ============================================================================
// C-P1-11: Search & Redis Partial OrderedChangelog + Search _delete_by_query
// ============================================================================

#[test]
fn c_p1_11_search_partial_ordered_changelog_and_delete_by_query_guard() {
    let docs: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::from([
        ("1".into(), json!({ "id": 1, "bio": "KEEP_ME", "amount": 10.0 })),
        ("2".into(), json!({ "id": 2, "bio": "DEL_ME", "amount": 20.0 })),
    ])));
    let bulk_actions: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let dbq_mode = Arc::new(AtomicUsize::new(0));
    let (docs_bg, act_bg, dbq_bg) = (Arc::clone(&docs), Arc::clone(&bulk_actions), Arc::clone(&dbq_mode));

    let srv = MockHttpServer::start(move |req| {
        if req.path.contains("_refresh") { return MockResp::json(200, &json!({})); }
        if req.path.contains("_delete_by_query") {
            return match dbq_bg.load(Ordering::SeqCst) {
                1 => MockResp::json(200, &json!({ "timed_out": true, "deleted": 0, "failures": [], "version_conflicts": 0 })),
                2 => MockResp::json(200, &json!({ "timed_out": false, "deleted": 0, "failures": [{ "status": 429 }], "version_conflicts": 0 })),
                3 => MockResp::json(200, &json!({ "timed_out": false, "deleted": 0, "failures": [], "version_conflicts": 2 })),
                _ => MockResp::json(200, &json!({ "timed_out": false, "deleted": 1, "failures": [], "version_conflicts": 0 })),
            };
        }
        let body_str = String::from_utf8_lossy(&req.body);
        let lines: Vec<&str> = body_str.lines().filter(|l| !l.is_empty()).collect();
        let mut items = Vec::new();
        let mut i = 0;
        let mut st = docs_bg.lock().unwrap();
        while i < lines.len() {
            let meta: Value = serde_json::from_str(lines[i]).unwrap();
            i += 1;
            if let Some(d) = meta.get("delete") {
                let id = d["_id"].as_str().unwrap().to_string();
                act_bg.lock().unwrap().push(("delete".into(), id.clone()));
                st.remove(&id);
                items.push(json!({ "delete": { "_id": id, "status": 200 } }));
            } else if let Some(u) = meta.get("update") {
                let id = u["_id"].as_str().unwrap().to_string();
                let doc_wrap: Value = serde_json::from_str(lines[i]).unwrap();
                i += 1;
                act_bg.lock().unwrap().push(("update".into(), id.clone()));
                let entry = st.entry(id.clone()).or_insert_with(|| json!({}));
                for (k, v) in doc_wrap["doc"].as_object().unwrap() {
                    entry.as_object_mut().unwrap().insert(k.clone(), v.clone());
                }
                items.push(json!({ "update": { "_id": id, "status": 200 } }));
            } else {
                let id = meta["index"]["_id"].as_str().unwrap().to_string();
                let doc: Value = serde_json::from_str(lines[i]).unwrap();
                i += 1;
                act_bg.lock().unwrap().push(("index".into(), id.clone()));
                st.insert(id.clone(), doc);
                items.push(json!({ "index": { "_id": id, "status": 201 } }));
            }
        }
        MockResp::json(200, &json!({ "errors": false, "items": items }))
    });

    let cfg = SearchSinkConfig {
        endpoints: vec![srv.url()], index: Some("orders".into()), auth_mode: SearchAuthMode::None,
        user: None, password: None, api_key: None, token: None, sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(), aws_access_key_id: None, aws_secret_access_key: None,
        aws_session_token: None, id_columns: vec!["id".into()], id_delimiter: "_".into(),
        partial_update: true, refresh: "false".into(), max_bulk_docs: 100, max_bulk_bytes: 1024 * 1024,
        parallel_workers: 1, drop_column_policy: Default::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("elasticsearch", "orders");
    let mut sink = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();

    // Paired (-U(1), +U(1)) + standalone Delete(2) under partial mask [true, false, true]
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bio", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
    ]));
    let rb = RecordBatch::try_new(Arc::clone(&sc), vec![
        Arc::new(Int64Array::from(vec![1, 1, 2])),
        Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>, None::<&str>])),
        Arc::new(Float64Array::from(vec![10.0, 99.5, 20.0])),
    ]).unwrap();
    let db = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), rb, None,
        Some(ScalarBuffer::from(vec![-1i32, 1, -1])),
    ).unwrap();
    let cb = ChangelogBatch::from_deltaring(db)
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8, RowKind::Delete as u8]))
        .with_changed_cols(vec![true, false, true]);

    sink.begin_epoch("es_partial_1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
    let tok = sink.prepare_epoch("es_partial_1", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();

    assert_eq!(docs.lock().unwrap()["1"]["bio"], json!("KEEP_ME"), "paired -U must NOT wipe unchanged field");
    assert_eq!(docs.lock().unwrap()["1"]["amount"], json!(99.5));
    assert!(!docs.lock().unwrap().contains_key("2"), "standalone Delete must delete doc 2");
    let acts = bulk_actions.lock().unwrap().clone();
    assert!(!acts.contains(&("delete".into(), "1".into())), "must never emit delete for paired -U: {acts:?}");

    // Unpaired UpdateBefore fails closed!
    let rb_unp = RecordBatch::try_new(Arc::clone(&sc), vec![
        Arc::new(Int64Array::from(vec![3])),
        Arc::new(StringViewArray::from(vec![None::<&str>])),
        Arc::new(Float64Array::from(vec![1.0])),
    ]).unwrap();
    let cb_unp = ChangelogBatch::from_deltaring(DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 1), rb_unp, None, Some(ScalarBuffer::from(vec![-1i32])),
    ).unwrap())
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8]))
        .with_changed_cols(vec![true, false, true]);
    sink.begin_epoch("es_unp", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::OrderedChangelog(&cb_unp)).unwrap();
    assert!(matches!(sink.prepare_epoch("es_unp", 2), Err(ConnectorError::InvalidInput(_))));

    // _delete_by_query HTTP 200 with timed_out / failures / version_conflicts MUST fail closed!
    let rb_one = RecordBatch::try_new(sc, vec![
        Arc::new(Int64Array::from(vec![9])),
        Arc::new(StringViewArray::from(vec![Some("a")])),
        Arc::new(Float64Array::from(vec![1.0])),
    ]).unwrap();
    for mode in [1usize, 2, 3] {
        dbq_mode.store(mode, Ordering::SeqCst);
        sink.begin_epoch(&format!("ow_{mode}"), 10 + mode as u64, WriteMode::OverwriteTable).unwrap();
        sink.write_op(SinkWriteOp::Append(&rb_one)).unwrap();
        let t = sink.prepare_epoch(&format!("ow_{mode}"), 10 + mode as u64).unwrap();
        let err = sink.commit_epoch(&t).unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)), "mode {mode} must fail closed: {err}");
    }
}

#[test]
fn c_p1_11_redis_partial_ordered_changelog_and_non_hash_guard() {
    let hashes: Arc<Mutex<HashMap<String, HashMap<String, String>>>> = Arc::new(Mutex::new(HashMap::from([
        ("orders:1".into(), HashMap::from([("id".into(), "1".into()), ("bio".into(), "KEEP_REDIS".into()), ("amount".into(), "10".into())])),
        ("orders:2".into(), HashMap::from([("id".into(), "2".into()), ("bio".into(), "DEL_ME".into()), ("amount".into(), "20".into())])),
    ])));
    let cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let (h_bg, c_bg) = (Arc::clone(&hashes), Arc::clone(&cmds));
    let srv = MockRespServer::start(move |args| {
        let op = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
        c_bg.lock().unwrap().push(args.to_vec());
        match op.as_str() {
            "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
            "HSET" => {
                let mut g = h_bg.lock().unwrap();
                let entry = g.entry(args[1].clone()).or_default();
                let mut i = 2;
                while i + 1 < args.len() { entry.insert(args[i].clone(), args[i + 1].clone()); i += 2; }
                RespValue::Integer(1)
            }
            "DEL" => { h_bg.lock().unwrap().remove(&args[1]); RespValue::Integer(1) }
            _ => RespValue::SimpleString("OK".into()),
        }
    });

    let make_cfg = |dt| RedisSinkConfig {
        host: "127.0.0.1".into(), port: srv.addr.port(), username: None, password: None, db: 0,
        cluster_mode: false, data_type: dt, key_template: "orders:{id}".into(), stream_key: None,
        ttl_seconds: None, stream_maxlen: None, pipeline_batch: 16, max_pipeline_bytes: 65_536,
        drop_column_policy: DropPolicySpec::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let tbl = TableId::new("redis", "orders");
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bio", DataType::Utf8View, true),
        Field::new("amount", DataType::Int64, true),
    ]));
    let rb = RecordBatch::try_new(Arc::clone(&sc), vec![
        Arc::new(Int64Array::from(vec![1, 1, 2])),
        Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>, None::<&str>])),
        Arc::new(Int64Array::from(vec![10, 99, 20])),
    ]).unwrap();
    let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), rb.clone(), None, Some(ScalarBuffer::from(vec![-1i32, 1, -1])),
    ).unwrap())
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8, RowKind::Delete as u8]))
        .with_changed_cols(vec![true, false, true]);

    let mut hsink = RedisSink::from_config(&make_cfg(RedisSinkDataType::Hash), &tbl, &["id".into()], 1).unwrap();
    hsink.begin_epoch("r_part_1", 1, WriteMode::Upsert).unwrap();
    hsink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
    let tok = hsink.prepare_epoch("r_part_1", 1).unwrap();
    hsink.commit_epoch(&tok).unwrap();

    assert_eq!(hashes.lock().unwrap()["orders:1"]["bio"], "KEEP_REDIS");
    assert_eq!(hashes.lock().unwrap()["orders:1"]["amount"], "99");
    assert!(!hashes.lock().unwrap().contains_key("orders:2"));
    assert!(!cmds.lock().unwrap().iter().any(|c| c == &vec!["DEL".to_string(), "orders:1".to_string()]));

    // Unpaired -U fails closed on Hash
    let cb_unp = ChangelogBatch::from_deltaring(DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 1), rb.slice(0, 1), None, Some(ScalarBuffer::from(vec![-1i32])),
    ).unwrap())
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateBefore as u8]))
        .with_changed_cols(vec![true, false, true]);
    hsink.begin_epoch("r_unp", 2, WriteMode::Upsert).unwrap();
    hsink.write_op(SinkWriteOp::OrderedChangelog(&cb_unp)).unwrap();
    assert!(matches!(hsink.prepare_epoch("r_unp", 2), Err(ConnectorError::InvalidInput(_))));

    // Non-Hash (JsonString & Stream) reject partial mask!
    for dt in [RedisSinkDataType::JsonString, RedisSinkDataType::Stream] {
        let mut s = RedisSink::from_config(&make_cfg(dt), &tbl, &["id".into()], 1).unwrap();
        s.begin_epoch("r_nh", 3, WriteMode::Append).unwrap();
        assert!(matches!(s.write_op(SinkWriteOp::OrderedChangelog(&cb)), Err(ConnectorError::InvalidInput(_))));
    }
}

// ============================================================================
// C-P1-12: Search PitGuard Out-of-Order + Rotation, _doc Sort, Date32, Scrub
// ============================================================================

#[test]
fn c_p1_12_search_pit_guard_out_of_order_rotation_doc_sort_date32_and_scrubbed_errors() {
    // 1. Date32 / Date64 mapping emits strict_date||epoch_millis and round-trips to Date32
    let prop = arrow_field_to_es_property(&Field::new("d", DataType::Date32, true));
    assert_eq!(prop, json!({ "type": "date", "format": "strict_date||epoch_millis" }));
    let raw_map = serde_json::to_vec(&json!({ "idx": { "mappings": { "properties": { "d": prop } } } })).unwrap();
    let parsed_sc = es_mapping_response_to_arrow_schema(&raw_map, "idx", false).unwrap();
    assert_eq!(parsed_sc.field_with_name("d").unwrap().data_type(), &DataType::Date32);

    // 2. Out-of-order slice drop (slice 1 dropped BEFORE slice 0) + independent PIT rotations
    let closed_pits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let cp_bg = Arc::clone(&closed_pits);
    let pit_srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es", "version": { "number": "8.17.0" } })),
        ("GET", "/idx/_mapping") => MockResp::json(200, &json!({ "idx": { "mappings": { "properties": { "id": { "type": "long" } } } } })),
        ("POST", p) if p.starts_with("/idx/_pit") => MockResp::json(200, &json!({ "id": "pit_init" })),
        ("DELETE", "/_pit") => {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            cp_bg.lock().unwrap().push(v["id"].as_str().unwrap().to_string());
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        ("POST", "/_search") => {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let sid = v.pointer("/slice/id").and_then(Value::as_u64).unwrap_or(0);
            let rot = format!("pit_rot_{sid}");
            if v.get("search_after").is_some() {
                MockResp::json(200, &json!({ "pit_id": rot, "hits": { "hits": [] } }))
            } else {
                MockResp::json(200, &json!({ "pit_id": rot, "hits": { "hits": [{ "_id": format!("d{sid}"), "_source": { "id": sid }, "sort": [sid] }] } }))
            }
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg = SearchSourceConfig {
        endpoints: vec![pit_srv.url()], index: "idx".into(), auth_mode: SearchAuthMode::None,
        user: None, password: None, api_key: None, token: None, sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(), aws_access_key_id: None, aws_secret_access_key: None,
        aws_session_token: None, watermark_field: None, pit_keep_alive: "5m".into(), slices: 2,
        page_size: 2, schema: Vec::new(), pk_columns: vec!["_id".into()],
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let tid = TableId::new("elasticsearch", "idx");
    let spec = src.table_spec(&tid).unwrap();
    let (sp0, c0) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let (sp1, _) = src.next_split(&spec, Some(&c0), 100).unwrap().unwrap();
    // Read and DROP slice 1 FIRST (out-of-order!)
    let n1: usize = src.read_split(&spec, &sp1).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(n1, 1);
    assert!(closed_pits.lock().unwrap().is_empty(), "PIT must NOT close before slice 0 finishes");
    // Now read and drop slice 0 -> BOTH rotated PITs closed once!
    let n0: usize = src.read_split(&spec, &sp0).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(n0, 1);
    let closed_set: BTreeSet<String> = closed_pits.lock().unwrap().iter().cloned().collect();
    assert_eq!(closed_set, BTreeSet::from(["pit_rot_0".to_string(), "pit_rot_1".to_string()]));
    assert_eq!(closed_pits.lock().unwrap().len(), 2);

    // 3. Non-PIT fallback uses _scroll + "_doc" sort (NEVER "_id" or search_after on _doc)
    let seen_sorts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ss_bg = Arc::clone(&seen_sorts);
    let nopit_srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es", "version": { "number": "8.17.0" } })),
        ("GET", "/idx/_mapping") => MockResp::json(200, &json!({ "idx": { "mappings": { "properties": { "id": { "type": "long" } } } } })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({})),
        ("POST", p) if p.starts_with("/idx/_search?scroll=") => {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            assert!(v.get("search_after").is_none(), "non-PIT scroll must not use search_after");
            ss_bg.lock().unwrap().push(v["sort"].to_string());
            MockResp::json(200, &json!({ "hits": { "hits": [] } }))
        }
        _ => MockResp::json(404, &json!({})),
    });
    cfg.endpoints = vec![nopit_srv.url()];
    let mut np_src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let np_spec = np_src.table_spec(&tid).unwrap();
    let (sp_np, _) = np_src.next_split(&np_spec, None, 100).unwrap().unwrap();
    let _: Vec<_> = np_src.read_split(&np_spec, &sp_np).unwrap().collect();
    let sorts = seen_sorts.lock().unwrap().clone();
    assert!(sorts.iter().any(|s| s.contains("\"_doc\"")) && !sorts.iter().any(|s| s.contains("\"_id\"")), "sorts={sorts:?}");

    // 4. Scrubbed & <= 512B bounded error snippets (including delete_agent)
    let ephem_tok = ["ephem", "es", "secret", "tok", "777"].join("_");
    let tok_srv = ephem_tok.clone();
    let err_srv = MockHttpServer::start(move |_| {
        MockResp::text(500, format!("leak={tok_srv} {}", "Z".repeat(8_000)))
    });
    cfg.endpoints = vec![err_srv.url()];
    cfg.auth_mode = SearchAuthMode::Bearer;
    cfg.token = Some(RedactedString::new(ephem_tok.clone()));
    let cli = SearchHttpClient::from_source_config(&cfg).unwrap();
    let e = cli.probe_root().unwrap_err().to_string();
    assert!(!e.contains(&ephem_tok) && e.contains("***REDACTED***"), "leaked secret: {e}");
    assert!(e.len() < 700, "error must be capped <= 512B snippet: len={}", e.len());
    // delete_agent transport error with URL query secret must also scrub the secret!
    let url_secret = ["ephem", "url", "del", "secret", "444"].join("_");
    cfg.endpoints = vec![format!("http://127.0.0.1:1/?token={url_secret}")];
    let del_cli = SearchHttpClient::from_source_config(&cfg).unwrap();
    let de = del_cli.request_json(HttpMethod::Delete, "/_pit", br#"{"id":"p"}"#).unwrap_err().to_string();
    assert!(!de.contains(&url_secret), "delete_agent leaked URL secret: {de}");
}

// ============================================================================
// C-P1-13: Redis Cluster Failover, Empty SLOTS, WRONGTYPE-only DLQ, SCAN Dedup, -NOAUTH
// ============================================================================

#[test]
fn c_p1_13_redis_cluster_failover_empty_slots_wrongtype_scan_dedup_and_noauth() {
    // 1. Dead-master failover refresh + retry AND empty CLUSTER SLOTS preserves self.slots!
    let store_b: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let sb_bg = Arc::clone(&store_b);
    let slots_mode_b = Arc::new(AtomicUsize::new(0)); // 0=split A/B, 1=B owns all, 2=empty slots
    let sm_bg = Arc::clone(&slots_mode_b);
    let port_a_cell = Arc::new(AtomicUsize::new(0));
    let pa_bg = Arc::clone(&port_a_cell);
    let port_b_cell = Arc::new(AtomicUsize::new(0));
    let pb_bg = Arc::clone(&port_b_cell);

    let srv_b = MockRespServer::start(move |args| {
        let op = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
        match op.as_str() {
            "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
            "CLUSTER" => {
                let pa = pa_bg.load(Ordering::SeqCst) as i64;
                let pb = pb_bg.load(Ordering::SeqCst) as i64;
                match sm_bg.load(Ordering::SeqCst) {
                    0 => RespValue::Array(vec![
                        RespValue::Array(vec![RespValue::Integer(0), RespValue::Integer(8191), RespValue::Array(vec![RespValue::BulkString(b"127.0.0.1".to_vec()), RespValue::Integer(pa)])]),
                        RespValue::Array(vec![RespValue::Integer(8192), RespValue::Integer(16383), RespValue::Array(vec![RespValue::BulkString(b"127.0.0.1".to_vec()), RespValue::Integer(pb)])]),
                    ]),
                    1 => RespValue::Array(vec![
                        RespValue::Array(vec![RespValue::Integer(0), RespValue::Integer(16383), RespValue::Array(vec![RespValue::BulkString(b"127.0.0.1".to_vec()), RespValue::Integer(pb)])]),
                    ]),
                    _ => RespValue::Array(vec![]),
                }
            }
            "SET" => { sb_bg.lock().unwrap().insert(args[1].clone(), args[2].clone()); RespValue::SimpleString("OK".into()) }
            "XREAD" => RespValue::Array(vec![RespValue::Array(vec![
                RespValue::BulkString(args[args.len() - 2].as_bytes().to_vec()),
                RespValue::Array(vec![RespValue::Array(vec![
                    RespValue::BulkString(b"1700000000000-0".to_vec()),
                    RespValue::Array(vec![RespValue::BulkString(b"val".to_vec()), RespValue::BulkString(b"after_failover".to_vec())]),
                ])]),
            ])]),
            _ => RespValue::SimpleString("OK".into()),
        }
    });
    port_b_cell.store(srv_b.addr.port() as usize, Ordering::SeqCst);

    let pb_for_a = srv_b.addr.port() as i64;
    let pa_for_a = Arc::clone(&port_a_cell);
    let srv_a = MockRespServer::start(move |args| {
        let op = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
        match op.as_str() {
            "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
            "CLUSTER" => {
                let pa = pa_for_a.load(Ordering::SeqCst) as i64;
                RespValue::Array(vec![
                    RespValue::Array(vec![RespValue::Integer(0), RespValue::Integer(8191), RespValue::Array(vec![RespValue::BulkString(b"127.0.0.1".to_vec()), RespValue::Integer(pa)])]),
                    RespValue::Array(vec![RespValue::Integer(8192), RespValue::Integer(16383), RespValue::Array(vec![RespValue::BulkString(b"127.0.0.1".to_vec()), RespValue::Integer(pb_for_a)])]),
                ])
            }
            _ => RespValue::SimpleString("OK".into()),
        }
    });
    port_a_cell.store(srv_a.addr.port() as usize, Ordering::SeqCst);

    // Find a key that hashes into Node A's slot range [0..=8191]
    let key_in_a = (0..1000).map(|i| format!("k{i}")).find(|k| hash_slot(k.as_bytes()) <= 8191).unwrap();
    let seed_cfg = RedisClientConfig {
        host: "127.0.0.1".into(), port: srv_b.addr.port(), username: None, password: None, db: 0,
        cluster_mode: true, connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
    };
    let mut cl = RedisClusterClient::connect(seed_cfg.clone()).unwrap();
    assert_eq!(cl.slot_ranges().len(), 2);

    // Also open a cluster RedisCdcStream targeting `key_in_a` BEFORE Node A dies!
    let cdc_cfg = RedisSourceConfig {
        host: "127.0.0.1".into(), port: srv_b.addr.port(), username: None, password: None, db: 0,
        cluster_mode: true, mode: RedisSourceMode::StreamCdc, key_pattern: "*".into(),
        streams: vec![key_in_a.clone()], op_field: "_op".into(), scan_count: 100, pipeline_batch: 4,
        xread_block_ms: 10, namespace: "redis".into(), table: key_in_a.clone(), schema: Vec::new(),
        pk_columns: vec!["_id".into()], connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let mut cdc = RedisCdcStream::connect(&cdc_cfg, 1, &[], None, Duration::from_millis(50)).unwrap();

    // Kill Node A and promote Node B to own all slots 0..=16383!
    srv_a.shutdown();
    slots_mode_b.store(1, Ordering::SeqCst);

    // exec_keyed_cmd against dead Node A's slot refreshes CLUSTER SLOTS and succeeds on Node B!
    let rep = cl.exec_keyed_cmd(key_in_a.as_bytes(), &[b"SET", key_in_a.as_bytes(), b"ok_failover"]).unwrap();
    assert!(matches!(rep, RespValue::SimpleString(_)));
    assert_eq!(store_b.lock().unwrap().get(&key_in_a).map(String::as_str), Some("ok_failover"));

    // RedisCdcStream XREAD against dead Node A's slot ALSO refreshes CLUSTER SLOTS and succeeds on Node B!
    let ev = cdc.next_event().unwrap();
    assert!(ev.is_some(), "XREAD CDC must fail over from dead master to promoted master");

    // Empty CLUSTER SLOTS returns Err AND preserves existing non-empty self.slots!
    slots_mode_b.store(2, Ordering::SeqCst);
    assert!(cl.refresh_slots().is_err());
    assert!(!cl.slot_ranges().is_empty(), "empty CLUSTER SLOTS must never clobber existing slot map");

    // 2. SCAN dedup + WRONGTYPE-only DLQ + fatal -NOPERM fail-fast
    let fatal_mode = Arc::new(AtomicBool::new(false));
    let fm_bg = Arc::clone(&fatal_mode);
    let scan_srv = MockRespServer::start(move |args| {
        let op = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
        match op.as_str() {
            "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
            "SCAN" => {
                if args.get(1).map(String::as_str) == Some("0") {
                    RespValue::Array(vec![
                        RespValue::BulkString(b"1".to_vec()),
                        RespValue::Array(vec![RespValue::BulkString(b"k1".to_vec()), RespValue::BulkString(b"k2".to_vec())]),
                    ])
                } else {
                    // Duplicate k2 across SCAN pages!
                    RespValue::Array(vec![
                        RespValue::BulkString(b"0".to_vec()),
                        RespValue::Array(vec![RespValue::BulkString(b"k2".to_vec()), RespValue::BulkString(b"k3".to_vec())]),
                    ])
                }
            }
            "HGETALL" => match args.get(1).map(String::as_str) {
                Some("k2") => {
                    if fm_bg.load(Ordering::SeqCst) {
                        RespValue::Error("NOPERM this user has no permissions".into())
                    } else {
                        RespValue::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
                    }
                }
                Some(k) => RespValue::Array(vec![RespValue::BulkString(b"v".to_vec()), RespValue::BulkString(k.as_bytes().to_vec())]),
                None => RespValue::Null,
            },
            _ => RespValue::SimpleString("OK".into()),
        }
    });

    let src_cfg = RedisSourceConfig {
        host: "127.0.0.1".into(), port: scan_srv.addr.port(), username: None, password: None, db: 0,
        cluster_mode: false, mode: RedisSourceMode::ScanHash, key_pattern: "k*".into(),
        streams: Vec::new(), op_field: "_op".into(), scan_count: 2, pipeline_batch: 8,
        xread_block_ms: 50, namespace: "redis".into(), table: "t".into(), schema: Vec::new(),
        pk_columns: vec!["_key".into()], connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let mut rsrc = RedisSource::from_config(&src_cfg, 1).unwrap();
    let tid = TableId::new("redis", "t");
    let spec = TableSpec::new(
        tid.clone(),
        Arc::new(Schema::new(vec![Field::new("_key", DataType::Utf8View, false), Field::new("v", DataType::Utf8View, true)])),
        vec!["_key".into()],
    );
    let (mut cur, mut keys_out, mut dlq_total) = (None, Vec::new(), 0usize);
    while let Some((sd, nc)) = rsrc.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        for b in rsrc.read_split(&spec, &sd).unwrap() {
            let db = b.unwrap();
            dlq_total += db.dlq_count();
            let kc = db.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..db.num_rows() { if db.is_row_valid(r) { keys_out.push(kc.value(r).to_string()); } }
        }
    }
    assert_eq!(keys_out, vec!["k1".to_string(), "k3".to_string()], "SCAN duplicate k2 deduped; k2 WRONGTYPE -> DLQ");
    assert_eq!(dlq_total, 1, "WRONGTYPE isolated to 1-bit dlq_mask");

    // Fatal -NOPERM must fail fast (NOT divert to DLQ!)
    fatal_mode.store(true, Ordering::SeqCst);
    let (sd_f, _) = rsrc.next_split(&spec, None, 10).unwrap().unwrap();
    assert!(matches!(rsrc.read_split(&spec, &sd_f), Err(ConnectorError::Protocol(ref m)) if m.contains("NOPERM")));

    // 3. HELLO 3 returning -NOAUTH with password=None fails fast with ConnectorError::Protocol!
    let noauth_srv = MockRespServer::start(|_| RespValue::Error("NOAUTH Authentication required.".into()));
    let noauth_cfg = RedisClientConfig {
        host: "127.0.0.1".into(), port: noauth_srv.addr.port(), username: None, password: None, db: 0,
        cluster_mode: false, connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
    };
    let err = RedisClient::connect(noauth_cfg).err().expect("NOAUTH must fail handshake");
    assert!(matches!(err, ConnectorError::Protocol(ref m) if m.contains("NOAUTH")), "got {err:?}");
}

// ============================================================================
// C-P1-14: BigQuery Parquet Norm, Time* JSON, streamingBuffer, pageToken, Ordered Evolve
// ============================================================================

#[test]
fn c_p1_14_bigquery_parquet_norm_time_json_streaming_buffer_pagetoken_and_ordered_evolve() {
    let uploaded_pq: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let uploaded_nd: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ddl_ops: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let data_urls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sb_active = Arc::new(AtomicBool::new(false));
    let (pq_bg, nd_bg, ddl_bg, du_bg, sb_bg) = (
        Arc::clone(&uploaded_pq), Arc::clone(&uploaded_nd), Arc::clone(&ddl_ops),
        Arc::clone(&data_urls), Arc::clone(&sb_active),
    );

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path.contains("uploadType=multipart") {
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            let boundary = ct.split("boundary=").nth(1).unwrap();
            let payload = extract_multipart_payload(&req.body, boundary);
            if payload.starts_with(b"PAR1") { pq_bg.lock().unwrap().push(payload); }
            else { nd_bg.lock().unwrap().push(String::from_utf8(payload).unwrap()); }
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "j_load" }, "status": { "state": "DONE" } }));
        }
        if req.method == "PATCH" && req.path.ends_with("/tables/orders") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let names: Vec<String> = v.pointer("/schema/fields").unwrap().as_array().unwrap()
                .iter().map(|f| f["name"].as_str().unwrap().to_string()).collect();
            ddl_bg.lock().unwrap().push(format!("PATCH:{}", names.join(",")));
            return MockResp::json(200, &json!({}));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let sql = v.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            let jid = v.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            if sql.starts_with("ALTER TABLE") { ddl_bg.lock().unwrap().push(sql); }
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.ends_with("/tables/orders") {
            let mut body = json!({
                "numRows": "2",
                "schema": { "fields": [{ "name": "id", "type": "INT64", "mode": "REQUIRED" }] }
            });
            if sb_bg.load(Ordering::SeqCst) {
                body["streamingBuffer"] = json!({ "estimatedRows": "2", "estimatedBytes": "128" });
            }
            return MockResp::json(200, &body);
        }
        if req.method == "GET" && req.path.contains("/tables/orders/data?") {
            du_bg.lock().unwrap().push(req.path.clone());
            if req.path.contains("pageToken=pt_2") {
                return MockResp::json(200, &json!({ "totalRows": "2", "rows": [{ "f": [{ "v": "2" }] }] }));
            }
            return MockResp::json(200, &json!({ "totalRows": "2", "pageToken": "pt_2", "rows": [{ "f": [{ "v": "1" }] }] }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            return MockResp::json(200, &json!({
                "jobComplete": true,
                "rows": [{ "f": [{ "v": "10" }] }, { "f": [{ "v": "20" }] }]
            }));
        }
        MockResp::json(200, &json!({}))
    });

    let mut sink_cfg = BigQuerySinkConfig {
        project_id: "proj".into(), dataset: "ds".into(), table_name: Some("orders".into()),
        location: "US".into(), auth_mode: BigQueryAuthMode::BearerToken, credentials_path: None,
        credentials_json: None, bearer_token: Some(RedactedString::new("tok")),
        load_format: BigQueryLoadFormat::Parquet, write_strategy: BigQueryWriteStrategy::LoadJob,
        staging_expiration_secs: 3600, drop_column_policy: Default::default(),
        require_exact_once: false, endpoint_override: Some(srv.url()),
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::with_catalog("proj", "ds", "orders");
    let mut sink = BigQuerySink::from_config(&sink_cfg, &tid, &["id".into()], 1).unwrap();

    // 1. Parquet normalization: UInt64 -> Decimal128(38, 0), Timestamp(ns, UTC) -> Timestamp(us, UTC)
    let pq_sc = Arc::new(Schema::new(vec![
        Field::new("u", DataType::UInt64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), false),
    ]));
    let pq_rb = RecordBatch::try_new(pq_sc, vec![
        Arc::new(UInt64Array::from(vec![u64::MAX])),
        Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789i64]).with_timezone("UTC")),
    ]).unwrap();
    sink.begin_epoch("bq_pq_1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&pq_rb)).unwrap();
    let tok = sink.prepare_epoch("bq_pq_1", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();
    let bytes = uploaded_pq.lock().unwrap()[0].clone();
    let rdr = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap().build().unwrap();
    let b = rdr.into_iter().next().unwrap().unwrap();
    assert_eq!(b.schema().field(0).data_type(), &DataType::Decimal128(38, 0));
    assert_eq!(b.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), i128::from(u64::MAX));
    assert_eq!(b.schema().field(1).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    assert_eq!(b.column(1).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), 1_700_000_000_123_456);

    // 2. Time32 / Time64 JSON formatting in NDJSON
    sink_cfg.load_format = BigQueryLoadFormat::Ndjson;
    let mut nd_sink = BigQuerySink::from_config(&sink_cfg, &tid, &[], 1).unwrap();
    let t_sc = Arc::new(Schema::new(vec![
        Field::new("t_s", DataType::Time32(TimeUnit::Second), false),
        Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), false),
        Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), false),
        Field::new("t_ns", DataType::Time64(TimeUnit::Nanosecond), false),
    ]));
    let t_rb = RecordBatch::try_new(t_sc, vec![
        Arc::new(Time32SecondArray::from(vec![3661])),
        Arc::new(Time32MillisecondArray::from(vec![3_661_250])),
        Arc::new(Time64MicrosecondArray::from(vec![3_661_000_005])),
        Arc::new(Time64NanosecondArray::from(vec![3_661_000_009_999])),
    ]).unwrap();
    nd_sink.begin_epoch("bq_t_1", 2, WriteMode::Append).unwrap();
    nd_sink.write_op(SinkWriteOp::Append(&t_rb)).unwrap();
    let ttok = nd_sink.prepare_epoch("bq_t_1", 2).unwrap();
    nd_sink.commit_epoch(&ttok).unwrap();
    let nd = uploaded_nd.lock().unwrap()[0].clone();
    assert!(nd.contains("\"t_s\":\"01:01:01\"") && nd.contains("\"t_ms\":\"01:01:01.250000\"")
        && nd.contains("\"t_us\":\"01:01:01.000005\"") && nd.contains("\"t_ns\":\"01:01:01.000009\""), "nd={nd}");

    // 3. Ordered Evolve: AddColumn(a) -> Rename(a->b) -> Drop(c) -> AddColumn(d)
    let mut ev_sink = BigQuerySink::from_config(&sink_cfg, &tid, &["id".into()], 1).unwrap();
    let base_sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("c", DataType::Int64, true)]));
    ev_sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: base_sc, pk_columns: vec!["id".into()] }).unwrap();
    ev_sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![
        ColumnEvolution::AddColumn { field: Field::new("a", DataType::Utf8View, true) },
        ColumnEvolution::RenameColumn { from: "a".into(), to: "b".into() },
        ColumnEvolution::DropColumn { name: "c".into() },
        ColumnEvolution::AddColumn { field: Field::new("d", DataType::Int64, true) },
    ])).unwrap();
    let ops = ddl_ops.lock().unwrap().clone();
    assert_eq!(ops.len(), 4, "expected PATCH -> RENAME -> DROP -> PATCH: {ops:?}");
    assert!(ops[0].starts_with("PATCH:id,c,a") && ops[1].contains("RENAME COLUMN `a` TO `b`")
        && ops[2].contains("DROP COLUMN IF EXISTS `c`") && ops[3].starts_with("PATCH:id,b,d"), "ops={ops:?}");

    // 4. tabledata.list pageToken pagination + streamingBuffer fallback to Standard SQL SELECT
    let src_cfg = BigQuerySourceConfig {
        project_id: "proj".into(), dataset: "ds".into(), table: "orders".into(), location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken, credentials_path: None, credentials_json: None,
        bearer_token: Some(RedactedString::new("tok")), watermark_column: None, pk_columns: vec!["id".into()],
        page_rows: 1, split_rows: 10, endpoint_override: Some(srv.url()),
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut src = BigQuerySource::from_config(&src_cfg, 1).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let (sp_td, _) = src.next_split(&spec, None, 10).unwrap().unwrap();
    let rows_td: usize = src.read_split(&spec, &sp_td).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(rows_td, 2);
    assert!(data_urls.lock().unwrap().iter().any(|u| u.contains("pageToken=pt_2") && !u.contains("startIndex=")));

    // Enable streamingBuffer -> next_split refreshes meta & falls back to Standard SQL SELECT!
    sb_active.store(true, Ordering::SeqCst);
    let (sp_sb, _) = src.next_split(&spec, None, 10).unwrap().unwrap();
    let sb_ids: Vec<i64> = src.read_split(&spec, &sp_sb).unwrap()
        .flat_map(|r| {
            let db = r.unwrap();
            let arr = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
        }).collect();
    assert_eq!(sb_ids, vec![10, 20], "streamingBuffer must trigger SQL SELECT fallback");
}

// ============================================================================
// C-P1-15: BigQuery & Snowflake Snapshot-Pinned Concurrent-Tie & Keyless Cursors
// ============================================================================

#[test]
fn c_p1_15_bigquery_and_snowflake_snapshot_pinned_concurrent_tie_and_keyless_cursors() {
    // 1. Expanded lexicographic disjunctions — ZERO tuple inequalities!
    let d1 = render_lex_gt_disjunction(&["`a`".into()], &["@p0".into()]).unwrap();
    assert_eq!(d1, "`a` > @p0");
    let d2 = render_lex_gt_disjunction(&["`a`".into(), "`b`".into()], &["@p0".into(), "@p1".into()]).unwrap();
    assert_eq!(d2, "(`a` > @p0 OR (`a` = @p0 AND `b` > @p1))");
    let d3 = render_lex_gt_disjunction(&["\"a\"".into(), "\"b\"".into(), "\"c\"".into()], &["1".into(), "2".into(), "3".into()]).unwrap();
    assert_eq!(d3, "(\"a\" > 1 OR (\"a\" = 1 AND \"b\" > 2) OR (\"a\" = 1 AND \"b\" = 2 AND \"c\" > 3))");
    assert!(!d3.contains("(\"a\", \"b\")"));

    // 2. BigQuery keyed concurrent-tie recovery: late (wm=10, pk=100) committed AFTER Poll 1 (10, 500)!
    let bq_rows: Arc<Mutex<Vec<(i64, i64)>>> = Arc::new(Mutex::new(vec![(500, 10)]));
    let bq_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bq_jobs: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::new()));
    let (br_bg, bs_bg, bj_bg) = (Arc::clone(&bq_rows), Arc::clone(&bq_sqls), Arc::clone(&bq_jobs));

    let bq_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.ends_with("/tables/t") {
            return MockResp::json(200, &json!({
                "numRows": "2",
                "schema": { "fields": [{ "name": "id", "type": "INT64", "mode": "REQUIRED" }, { "name": "wm", "type": "INT64", "mode": "REQUIRED" }] }
            }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = v.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let sql = v.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            bs_bg.lock().unwrap().push(sql);
            bj_bg.lock().unwrap().insert(jid.clone(), v);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            let job = bj_bg.lock().unwrap().get(jid).cloned().unwrap();
            let sql = job.pointer("/configuration/query/query").unwrap().as_str().unwrap();
            let p_i64 = |name: &str| -> Option<i64> {
                job.pointer("/configuration/query/queryParameters")?.as_array()?
                    .iter().find(|p| p["name"] == name)?
                    .pointer("/parameterValue/value")?.as_str()?.parse().ok()
            };
            let rows = br_bg.lock().unwrap().clone();
            if sql.contains("SELECT MAX(") {
                let lo = p_i64("last");
                let hi_lt = p_i64("cur_max");
                let m = rows.iter().map(|&(_, w)| w)
                    .filter(|&w| lo.is_none_or(|l| if sql.contains(">=") { w >= l } else { w > l }))
                    .filter(|&w| hi_lt.is_none_or(|h| w < h))
                    .max();
                let cell = m.map(|v| json!({"v": v.to_string()})).unwrap_or(json!({"v": null}));
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [cell]}] }));
            }
            if sql.contains("_dr_tie_cnt") {
                let hi = p_i64("hi_wm").unwrap();
                let mut ties: Vec<i64> = rows.iter().filter(|&&(_, w)| w == hi).map(|&(id, _)| id).collect();
                ties.sort_unstable();
                let max_pk = ties.last().copied().unwrap_or(0);
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": ties.len().to_string()}, {"v": max_pk.to_string()}]}] }));
            }
            let (lo, hi, hi_ex) = (p_i64("last"), p_i64("until"), p_i64("upper_excl"));
            let mut matched: Vec<(i64, i64)> = rows.into_iter().filter(|&(_, w)| {
                lo.is_none_or(|l| if sql.contains(">=") { w >= l } else { w > l })
                    && hi.is_none_or(|h| w <= h)
                    && hi_ex.is_none_or(|h| w < h)
            }).collect();
            matched.sort_by_key(|&(id, w)| (w, id));
            let jrows: Vec<Value> = matched.into_iter().map(|(id, w)| json!({"f": [{"v": id.to_string()}, {"v": w.to_string()}]})).collect();
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": jrows }));
        }
        MockResp::json(404, &json!({}))
    });

    let tid = TableId::with_catalog("proj", "ds", "t");
    let mut bq_cfg = BigQuerySourceConfig {
        project_id: "proj".into(), dataset: "ds".into(), table: "t".into(), location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken, credentials_path: None, credentials_json: None,
        bearer_token: Some(RedactedString::new("tok")), watermark_column: Some("wm".into()),
        pk_columns: vec!["id".into()], page_rows: 100, split_rows: 100,
        endpoint_override: Some(bq_srv.url()), connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut bq_src = BigQuerySource::from_config(&bq_cfg, 1).unwrap();
    let spec = bq_src.table_spec(&tid).unwrap();

    // Poll 1: sees (id=500, wm=10)
    bq_src.configure_incremental_from(&tid, None).unwrap();
    let hw1 = bq_src.incremental_high_water(&tid).unwrap().unwrap();
    let c1: BqWatermarkCursor = serde_json::from_slice(hw1.raw_bytes()).unwrap();
    assert_eq!((c1.value.as_str(), c1.tie_count_at_wm, c1.tie_pk_values.as_deref()), ("10", Some(1), Some(&["500".to_string()][..])));
    assert!(c1.snapshot_ts_ms.is_some());
    let (sp1, _) = bq_src.next_split(&spec, None, 100).unwrap().unwrap();
    let _: Vec<_> = bq_src.read_split(&spec, &sp1).unwrap().collect();
    assert!(bq_sqls.lock().unwrap().iter().all(|s| s.contains("FOR SYSTEM_TIME AS OF TIMESTAMP_MILLIS(")));

    // Concurrent writer commits (id=100, wm=10) where pk=100 < prev_pk=500 at SAME wm=10!
    bq_rows.lock().unwrap().push((100, 10));
    bq_src.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let hw2 = bq_src.incremental_high_water(&tid).unwrap().unwrap();
    let c2: BqWatermarkCursor = serde_json::from_slice(hw2.raw_bytes()).unwrap();
    assert_eq!(c2.tie_count_at_wm, Some(2));
    let (sp2, _) = bq_src.next_split(&spec, None, 100).unwrap().expect("must NOT short-circuit when tie_count increased");
    let mut poll2_ids = Vec::new();
    for r in bq_src.read_split(&spec, &sp2).unwrap() {
        let db = r.unwrap();
        let arr = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        poll2_ids.extend((0..arr.len()).map(|i| arr.value(i)));
    }
    assert!(poll2_ids.contains(&100), "late concurrent (wm=10, pk=100) MUST be captured! got {poll2_ids:?}");

    // Poll 3 with no new rows -> short-circuits!
    bq_src.configure_incremental_from(&tid, Some(&hw2)).unwrap();
    let hw3 = bq_src.incremental_high_water(&tid).unwrap().unwrap();
    assert_eq!(hw3, hw2);
    assert!(bq_src.next_split(&spec, None, 100).unwrap().is_none());

    // 3. BigQuery keyless table: strict exclusive upper bound wm < hi_wm!
    *bq_rows.lock().unwrap() = vec![(1, 10), (2, 10), (3, 20)];
    bq_cfg.pk_columns.clear();
    let mut kl_src = BigQuerySource::from_config(&bq_cfg, 2).unwrap();
    kl_src.configure_incremental_from(&tid, None).unwrap();
    let kl_hw1 = kl_src.incremental_high_water(&tid).unwrap().unwrap();
    let kl_c1: BqWatermarkCursor = serde_json::from_slice(kl_hw1.raw_bytes()).unwrap();
    assert_eq!(kl_c1.value, "10", "keyless cursor must advance only to completed wm < 20");
    let (kl_sp1, _) = kl_src.next_split(&spec, None, 100).unwrap().unwrap();
    let kl_n1: usize = kl_src.read_split(&spec, &kl_sp1).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(kl_n1, 2, "keyless Poll 1 reads only completed wm=10 rows");

    // Concurrent late wm=20 tie + new wm=30 arrive -> Poll 2 reads BOTH wm=20 rows!
    bq_rows.lock().unwrap().extend([(4, 20), (5, 30)]);
    kl_src.configure_incremental_from(&tid, Some(&kl_hw1)).unwrap();
    let kl_hw2 = kl_src.incremental_high_water(&tid).unwrap().unwrap();
    let kl_c2: BqWatermarkCursor = serde_json::from_slice(kl_hw2.raw_bytes()).unwrap();
    assert_eq!(kl_c2.value, "20");
    let (kl_sp2, _) = kl_src.next_split(&spec, None, 100).unwrap().unwrap();
    let kl_n2: usize = kl_src.read_split(&spec, &kl_sp2).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(kl_n2, 2, "keyless Poll 2 reads both wm=20 rows with zero dupes and zero drops");

    // 4. Snowflake keyed concurrent-tie recovery + AT(TIMESTAMP => ...) fallback!
    let pem = gen_ephemeral_rsa_pem();
    let sf_rows: Arc<Mutex<Vec<(i64, i64)>>> = Arc::new(Mutex::new(vec![(500, 10)]));
    let reject_tt = Arc::new(AtomicBool::new(false));
    let (sfr_bg, rtt_bg) = (Arc::clone(&sf_rows), Arc::clone(&reject_tt));
    let sf_srv = MockHttpServer::start(move |req| {
        let sql = serde_json::from_slice::<Value>(&req.body).ok()
            .and_then(|v| v.get("statement").and_then(Value::as_str).map(String::from)).unwrap_or_default();
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(200, &json!({ "statementHandle": "hm", "data": [
                ["id", "NUMBER", "NO", "38", "0"], ["wm", "NUMBER", "NO", "38", "0"]
            ]}));
        }
        if rtt_bg.load(Ordering::SeqCst) && sql.contains("AT(TIMESTAMP =>") {
            return MockResp::json(422, &json!({ "code": "001003", "message": "Time travel AT(TIMESTAMP) unsupported for view" }));
        }
        let rows = sfr_bg.lock().unwrap().clone();
        if sql.contains("SELECT MAX(") {
            let m = rows.iter().map(|&(_, w)| w).max();
            return MockResp::json(200, &json!({ "statementHandle": "hmax", "data": [[m.map(|v| v.to_string())]] }));
        }
        if sql.contains("_dr_tie_cnt") {
            let mut ties: Vec<i64> = rows.iter().filter(|&&(_, w)| w == 10).map(|&(id, _)| id).collect();
            ties.sort_unstable();
            return MockResp::json(200, &json!({ "statementHandle": "htie", "data": [[ties.len().to_string(), ties.last().unwrap().to_string()]] }));
        }
        let data: Vec<Value> = rows.into_iter().map(|(id, w)| json!([id.to_string(), w.to_string()])).collect();
        MockResp::json(200, &json!({
            "statementHandle": "hsel",
            "resultSetMetaData": { "partitionInfo": [{ "rowCount": data.len() }] },
            "data": data
        }))
    });
    let sf_cfg = SnowflakeSourceConfig {
        account: "acct.us-east-1.aws".into(), user: "u".into(), role: None, warehouse: None,
        database: "DB".into(), schema: "PUB".into(), table: Some("T".into()),
        private_key_path: None, private_key_pem: Some(RedactedString::new(pem)),
        watermark_column: Some("wm".into()), pk_columns: vec!["id".into()], split_rows: 1000,
        endpoint_override: Some(sf_srv.url()), connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let sf_tid = TableId::with_catalog("DB", "PUB", "T");
    let mut sf_src = SnowflakeSource::from_config(&sf_cfg, 1).unwrap();
    let sf_spec = sf_src.table_spec(&sf_tid).unwrap();
    sf_src.configure_incremental_from(&sf_tid, None).unwrap();
    let shw1 = sf_src.incremental_high_water(&sf_tid).unwrap().unwrap();
    let sc1: SnowflakeWatermarkCursor = serde_json::from_slice(shw1.raw_bytes()).unwrap();
    assert_eq!(sc1.tie_count_at_wm, Some(1));
    assert!(sc1.snapshot_ts_ms.is_some());

    // Late concurrent (id=100, wm=10) + time-travel unsupported fallback!
    sf_rows.lock().unwrap().push((100, 10));
    reject_tt.store(true, Ordering::SeqCst);
    sf_src.configure_incremental_from(&sf_tid, Some(&shw1)).unwrap();
    let shw2 = sf_src.incremental_high_water(&sf_tid).unwrap().unwrap();
    let sc2: SnowflakeWatermarkCursor = serde_json::from_slice(shw2.raw_bytes()).unwrap();
    assert_eq!(sc2.tie_count_at_wm, Some(2));
    assert!(sc2.snapshot_ts_ms.is_none(), "unsupported time-travel must fall back cleanly");
    let (ssp2, _) = sf_src.next_split(&sf_spec, None, 100).unwrap().expect("must capture late concurrent tie");
    let sb2 = sf_src.read_split(&sf_spec, &ssp2).unwrap().next().unwrap().unwrap();
    let sf_ids: Vec<i64> = (0..sb2.num_rows()).map(|i| sb2.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(i)).collect();
    assert!(sf_ids.contains(&100), "Snowflake must capture late concurrent (wm=10, pk=100): {sf_ids:?}");
}

// ============================================================================
// C-P1-16: Snowflake Validate-Before-Upload, VARIANT PARSE_JSON, 16_384 IN Clamp, DDL requestId
// ============================================================================

#[test]
fn c_p1_16_snowflake_validate_before_upload_variant_parse_json_in_clamp_and_ddl_request_id() {
    let pem = gen_ephemeral_rsa_pem();
    let s3_puts = Arc::new(AtomicUsize::new(0));
    let sp_bg = Arc::clone(&s3_puts);
    let s3_srv = MockHttpServer::start(move |req| {
        if req.method == "PUT" { sp_bg.fetch_add(1, Ordering::SeqCst); return MockResp::empty(200); }
        MockResp::empty(204)
    });
    let sf_reqs: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let sr_bg = Arc::clone(&sf_reqs);
    let sf_srv = MockHttpServer::start(move |req| {
        let sql = serde_json::from_slice::<Value>(&req.body).ok()
            .and_then(|v| v.get("statement").and_then(Value::as_str).map(String::from)).unwrap_or_default();
        sr_bg.lock().unwrap().push((req.path.clone(), sql));
        MockResp::json(200, &json!({ "statementHandle": "h", "data": [] }))
    });
    let s3_spec = S3EndpointSpec {
        endpoint: s3_srv.url(), bucket: "b".into(), prefix: "p".into(), region: "us-east-1".into(),
        addressing_style: S3AddressingStyle::Path, auth_mode: S3AuthMode::Static,
        cas_header_mode: S3CasHeaderMode::Auto, access_key: Some("AK".into()),
        secret_key: Some(RedactedString::new("SK")), session_token: None, role_arn: None,
        web_identity_token_file: None, profile: None, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let make_sink_cfg = |mode, ext_stage: Option<&str>, max_rows| SnowflakeSinkConfig {
        account: "acct.us-east-1.aws".into(), user: "u".into(), role: None, warehouse: None,
        database: "DB".into(), schema: "PUB".into(), table_name: Some("ORDERS".into()),
        private_key_path: None, private_key_pem: Some(RedactedString::new(pem.clone())),
        load_mode: mode, external_stage: ext_stage.map(String::from),
        s3: (mode == SnowflakeLoadMode::ExternalS3Stage).then(|| s3_spec.clone()),
        max_sql_rows_per_stmt: max_rows, drop_column_policy: DropPolicySpec::KeepNullable,
        require_exact_once: false, endpoint_override: Some(sf_srv.url()),
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::with_catalog("DB", "PUB", "ORDERS");

    // 1. Bad external_stage AND missing PK column fail BEFORE uploading ANY Parquet to S3!
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        with_logical_type(Field::new("meta", DataType::Utf8View, true), LogicalType::Variant),
    ]));
    let rb = RecordBatch::try_new(Arc::clone(&sc), vec![
        Arc::new(Int64Array::from(vec![1])),
        Arc::new(StringViewArray::from(vec![Some("{\"k\":1}")])),
    ]).unwrap();

    // 1. Bad external_stage rejected at config & missing PK column fails in prepare_epoch BEFORE uploading ANY Parquet to S3!
    assert!(SnowflakeSink::from_config(&make_sink_cfg(SnowflakeLoadMode::ExternalS3Stage, Some("BAD;DROP"), 100), &tid, &["id".into()], 1).is_err());
    assert_eq!(s3_puts.load(Ordering::SeqCst), 0, "invalid stage must upload 0 S3 objects");

    let mut bad_pk_sink = SnowflakeSink::from_config(&make_sink_cfg(SnowflakeLoadMode::ExternalS3Stage, Some("MY_STAGE"), 100), &tid, &["missing_pk".into()], 1).unwrap();
    bad_pk_sink.begin_epoch("bad_pk_1", 2, WriteMode::Upsert).unwrap();
    bad_pk_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    assert!(bad_pk_sink.prepare_epoch("bad_pk_1", 2).is_err());
    assert_eq!(s3_puts.load(Ordering::SeqCst), 0, "missing PK must upload 0 S3 objects");

    let mut keyless_ups_sink = SnowflakeSink::from_config(&make_sink_cfg(SnowflakeLoadMode::ExternalS3Stage, Some("MY_STAGE"), 100), &tid, &[], 1).unwrap();
    keyless_ups_sink.begin_epoch("bad_pk_2", 2, WriteMode::Upsert).unwrap();
    keyless_ups_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    assert!(keyless_ups_sink.prepare_epoch("bad_pk_2", 2).is_err());
    assert_eq!(s3_puts.load(Ordering::SeqCst), 0, "keyless upsert must upload 0 S3 objects");

    // 2. Valid ExternalS3Stage with VARIANT emits PARSE_JSON($1:"meta"::VARCHAR) & explicit casts!
    let mut ok_s3 = SnowflakeSink::from_config(&make_sink_cfg(SnowflakeLoadMode::ExternalS3Stage, Some("MY_STAGE"), 100), &tid, &["id".into()], 1).unwrap();
    ok_s3.begin_epoch("ok_var_1", 3, WriteMode::Upsert).unwrap();
    ok_s3.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    let tok_v = ok_s3.prepare_epoch("ok_var_1", 3).unwrap();
    ok_s3.commit_epoch(&tok_v).unwrap();
    assert!(sf_reqs.lock().unwrap().iter().any(|(_, s)| s.contains("PARSE_JSON($1:\"meta\"::VARCHAR)") && s.contains("$1:\"id\"::NUMBER(38,0)")));
    assert!(sf_reqs.lock().unwrap().iter().any(|(_, s)| s.contains("MERGE INTO") && s.contains("\"meta\"::VARIANT AS \"meta\"")));

    // 3. DirectSql DELETE ... IN clamps chunk size to 16_384 even when max_sql_rows_per_stmt = 20_000!
    sf_reqs.lock().unwrap().clear();
    let mut dir_sink = SnowflakeSink::from_config(&make_sink_cfg(SnowflakeLoadMode::DirectSql, None, 20_000), &tid, &["id".into()], 1).unwrap();
    let ids: Vec<i64> = (0..16_385).collect();
    let del_rb = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(ids))]).unwrap();
    dir_sink.begin_epoch("del_clamp", 4, WriteMode::Upsert).unwrap();
    dir_sink.write_op(SinkWriteOp::DeleteByKey(&del_rb)).unwrap();
    let tok_d = dir_sink.prepare_epoch("del_clamp", 4).unwrap();
    dir_sink.commit_epoch(&tok_d).unwrap();
    let del_stmts: Vec<String> = sf_reqs.lock().unwrap().iter().filter(|(_, s)| s.starts_with("DELETE FROM")).map(|(_, s)| s.clone()).collect();
    assert_eq!(del_stmts.len(), 2, "16_385 PKs must split into 2 DELETE IN statements (16_384 + 1)");

    // 4. Evolve DDL attaches deterministic requestId & retry=true!
    sf_reqs.lock().unwrap().clear();
    dir_sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![
        ColumnEvolution::AddColumn { field: Field::new("extra", DataType::Int64, true) },
    ])).unwrap();
    let ev_reqs = sf_reqs.lock().unwrap().clone();
    assert_eq!(ev_reqs.len(), 1);
    let expected_sql = "ALTER TABLE \"DB\".\"PUB\".\"ORDERS\" ADD COLUMN \"extra\" NUMBER(38,0)";
    let expected_rid = deterministic_request_id(&format!("ddl_evolve:DB:PUB:ORDERS:{expected_sql}"), 0);
    assert!(ev_reqs[0].0.contains(&format!("requestId={expected_rid}&retry=true")), "path={}", ev_reqs[0].0);
}

// ============================================================================
// C-P1-17: HTTP Sink Cancellable Backoff & Trimmed Bearer/ApiKey Scrubbing
// ============================================================================

#[test]
fn c_p1_17_http_sink_cancellable_backoff_and_trimmed_secret_scrubbing() {
    // 1. Parallel fail-fast cancels sibling worker's Retry-After: 30 sleep in < 300ms!
    let hit = Arc::new(AtomicUsize::new(0));
    let hit_bg = Arc::clone(&hit);
    let cancel_srv = MockHttpServer::start(move |_| {
        let n = hit_bg.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            MockResp::text(429, "rate limited").with_header("Retry-After", "30")
        } else {
            thread::sleep(Duration::from_millis(20));
            MockResp::text(400, "fatal bad request")
        }
    });
    let mut cfg = HttpSinkConfig {
        url: format!("{}/ingest", cancel_srv.url()), health_url: None, method: HttpSinkMethod::Post,
        body_format: HttpSinkBodyFormat::JsonArray, auth_mode: HttpSinkAuthMode::None,
        user: None, password: None, token: None, api_key: None, api_key_header: "X-API-Key".into(),
        hmac_secret: None, hmac_header: "X-Sig".into(), idempotency_header: Some("Idempotency-Key".into()),
        headers: BTreeMap::new(), max_batch_rows: 1, max_batch_bytes: 65_536, parallel_workers: 2,
        retry_statuses: vec![429, 503], max_retries: 3, drop_column_policy: Default::default(),
        require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("http", "events");
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    ).unwrap();
    let mut sink = HttpBulkSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    sink.begin_epoch("http_cancel_1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("http_cancel_1", 1).unwrap();
    let t0 = Instant::now();
    let err = sink.commit_epoch(&tok).unwrap_err();
    assert!(t0.elapsed() < Duration::from_millis(400), "sibling Retry-After:30 must abort promptly; elapsed={:?}", t0.elapsed());
    assert!(err.to_string().contains("400"), "root cause error must be preserved: {err}");

    // 2. Trimmed Bearer & ApiKey secrets are scrubbed from HTTP error responses!
    let trimmed_bearer = ["ephem", "bearer", "trim", "secret", "99"].join("_");
    let trimmed_apikey = ["ephem", "apikey", "trim", "secret", "88"].join("_");
    let tb_bg = trimmed_bearer.clone();
    let tk_bg = trimmed_apikey.clone();
    let sec_srv = MockHttpServer::start(move |req| {
        if req.path.ends_with("/bearer") {
            MockResp::text(401, format!("rejected bearer {tb_bg}"))
        } else {
            MockResp::text(401, format!("rejected key {tk_bg}"))
        }
    });

    cfg.url = format!("{}/bearer", sec_srv.url());
    cfg.auth_mode = HttpSinkAuthMode::Bearer;
    cfg.token = Some(RedactedString::new(format!("  {trimmed_bearer}  ")));
    cfg.parallel_workers = 1;
    let mut b_sink = HttpBulkSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    b_sink.begin_epoch("b1", 1, WriteMode::Append).unwrap();
    b_sink.write_op(SinkWriteOp::Append(&rb.slice(0, 1))).unwrap();
    let bt = b_sink.prepare_epoch("b1", 1).unwrap();
    let berr = b_sink.commit_epoch(&bt).unwrap_err().to_string();
    assert!(!berr.contains(&trimmed_bearer) && berr.contains("***REDACTED***"), "trimmed bearer leaked: {berr}");

    cfg.url = format!("{}/apikey", sec_srv.url());
    cfg.auth_mode = HttpSinkAuthMode::ApiKey;
    cfg.token = None;
    cfg.api_key = Some(RedactedString::new(format!("  {trimmed_apikey}  ")));
    let mut k_sink = HttpBulkSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    k_sink.begin_epoch("k1", 1, WriteMode::Append).unwrap();
    k_sink.write_op(SinkWriteOp::Append(&rb.slice(0, 1))).unwrap();
    let kt = k_sink.prepare_epoch("k1", 1).unwrap();
    let kerr = k_sink.commit_epoch(&kt).unwrap_err().to_string();
    assert!(!kerr.contains(&trimmed_apikey) && kerr.contains("***REDACTED***"), "trimmed apikey leaked: {kerr}");
}

// ============================================================================
// Round-3 Unit R3-U4-search-redis-dw (`R3C-P0-7`, `R3C-P1-8..12`) Regressions
// ============================================================================

#[test]
fn r3c_p0_7_search_non_pit_multishard_scroll_short_page_guard_and_fail_closed() {
    // 1) Multi-shard index (2 shards, both with _doc=0 and _doc=1, page_size=2, PIT 404).
    //    Page 1 returns an intermediate SHORT page of 1 hit WITH _scroll_id -> MUST NOT stop early!
    //    Pages 2..3 deliver remaining 3 hits (rotating _scroll_id), Page 4 returns hits: [],
    //    and ScrollGuard closes the rotated scroll via DELETE /_search/scroll!
    let scroll_step = Arc::new(AtomicUsize::new(0));
    let closed_scrolls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (st_bg, cl_bg) = (Arc::clone(&scroll_step), Arc::clone(&closed_scrolls));
    let ms_srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es7", "version": { "number": "7.10.2" } })),
        ("GET", "/ms_idx/_mapping") => MockResp::json(200, &json!({
            "ms_idx": { "mappings": { "properties": { "id": { "type": "long" }, "shard": { "type": "long" } } } }
        })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({ "error": "pit unsupported" })),
        ("POST", p) if p.starts_with("/ms_idx/_search?scroll=") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert!(b.get("search_after").is_none(), "scroll start must never send search_after");
            assert_eq!(b["sort"], json!([{ "_doc": "asc" }]));
            st_bg.store(1, Ordering::SeqCst);
            // Intermediate short page (1 hit < page_size=2) with _scroll_id!
            MockResp::json(200, &json!({
                "_scroll_id": "ms_scroll_v1",
                "hits": { "hits": [
                    { "_id": "s0_d0", "_source": { "id": 1, "shard": 0, "_scroll_id": "nested_ignored" }, "sort": [0] }
                ] }
            }))
        }
        ("POST", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let step = st_bg.fetch_add(1, Ordering::SeqCst);
            match step {
                1 => {
                    assert_eq!(b["scroll_id"], json!("ms_scroll_v1"));
                    // Rotate _scroll_id and emit shard1 _doc=0 + shard0 _doc=1
                    MockResp::json(200, &json!({
                        "_scroll_id": "ms_scroll_v2",
                        "hits": { "hits": [
                            { "_id": "s1_d0", "_source": { "id": 2, "shard": 1 }, "sort": [0] },
                            { "_id": "s0_d1", "_source": { "id": 3, "shard": 0 }, "sort": [1] }
                        ] }
                    }))
                }
                2 => {
                    assert_eq!(b["scroll_id"], json!("ms_scroll_v2"));
                    MockResp::json(200, &json!({
                        "_scroll_id": "ms_scroll_v2",
                        "hits": { "hits": [
                            { "_id": "s1_d1", "_source": { "id": 4, "shard": 1 }, "sort": [1] }
                        ] }
                    }))
                }
                _ => {
                    assert_eq!(b["scroll_id"], json!("ms_scroll_v2"));
                    MockResp::json(200, &json!({ "_scroll_id": "ms_scroll_v2", "hits": { "hits": [] } }))
                }
            }
        }
        ("DELETE", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            for s in b["scroll_id"].as_array().unwrap() {
                cl_bg.lock().unwrap().push(s.as_str().unwrap().to_string());
            }
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let make_cfg = |url: String, idx: &str| SearchSourceConfig {
        endpoints: vec![url], index: idx.into(), auth_mode: SearchAuthMode::None,
        user: None, password: None, api_key: None, token: None, sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(), aws_access_key_id: None, aws_secret_access_key: None,
        aws_session_token: None, watermark_field: None, pit_keep_alive: "5m".into(), slices: 1,
        page_size: 2, schema: Vec::new(), pk_columns: vec!["_id".into()],
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("elasticsearch", "ms_idx");
    let mut src = ElasticsearchSource::from_config(&make_cfg(ms_srv.url(), "ms_idx"), 1).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let (sp, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let mut got_ids = Vec::new();
    for b in src.read_split(&spec, &sp).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        got_ids.extend_from_slice(col.values());
    }
    assert_eq!(got_ids, vec![1, 2, 3, 4], "multi-shard _scroll must deliver 100% of docs across intermediate short pages");
    assert_eq!(*closed_scrolls.lock().unwrap(), vec!["ms_scroll_v2".to_string()], "ScrollGuard must close latest rotated scroll_id");

    // Early-drop cleanup: consuming only page 1 and dropping iterator MUST still DELETE /_search/scroll!
    closed_scrolls.lock().unwrap().clear();
    let (sp_early, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    {
        let mut iter = src.read_split(&spec, &sp_early).unwrap();
        let first = iter.next().unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
    }
    assert_eq!(*closed_scrolls.lock().unwrap(), vec!["ms_scroll_v1".to_string()], "ScrollGuard Drop must close scroll on early break");

    // 2) Fail-closed when PIT returns 404 AND Scroll endpoint rejects (HTTP 400) -> PreflightRejected!
    let reject_mode = Arc::new(AtomicUsize::new(0)); // 0=400, 1=200 w/o _scroll_id full page, 2=200 w/o _scroll_id short single page
    let rm_bg = Arc::clone(&reject_mode);
    let fc_srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es", "version": { "number": "8.17.0" } })),
        ("GET", "/fc_idx/_mapping") => MockResp::json(200, &json!({
            "fc_idx": { "mappings": { "properties": { "id": { "type": "long" } } } }
        })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({ "error": "pit disabled" })),
        ("POST", p) if p.starts_with("/fc_idx/_search?scroll=") => match rm_bg.load(Ordering::SeqCst) {
            0 => MockResp::json(400, &json!({ "error": "scroll disabled" })),
            1 => MockResp::json(200, &json!({
                "hits": { "hits": [
                    { "_id": "a", "_source": { "id": 1 }, "sort": [0] },
                    { "_id": "b", "_source": { "id": 2 }, "sort": [1] }
                ] }
            })),
            _ => MockResp::json(200, &json!({
                "hits": { "hits": [{ "_id": "only", "_source": { "id": 99 }, "sort": [0] }] }
            })),
        },
        _ => MockResp::json(404, &json!({})),
    });
    let fc_tid = TableId::new("elasticsearch", "fc_idx");
    let mut fc_src = ElasticsearchSource::from_config(&make_cfg(fc_srv.url(), "fc_idx"), 1).unwrap();
    let fc_spec = fc_src.table_spec(&fc_tid).unwrap();

    // Case A: scroll HTTP 400 -> PreflightRejected
    let (sp_a, _) = fc_src.next_split(&fc_spec, None, 100).unwrap().unwrap();
    let err_a = fc_src.read_split(&fc_spec, &sp_a).unwrap().next().unwrap().unwrap_err();
    assert!(matches!(err_a, ConnectorError::PreflightRejected(_)), "expected PreflightRejected on HTTP 400 scroll, got {err_a:?}");

    // Case B: missing _scroll_id with hits.len() >= page_size -> PreflightRejected (never falls back to _doc search_after!)
    reject_mode.store(1, Ordering::SeqCst);
    let (sp_b, _) = fc_src.next_split(&fc_spec, None, 100).unwrap().unwrap();
    let err_b = fc_src.read_split(&fc_spec, &sp_b).unwrap().next().unwrap().unwrap_err();
    assert!(matches!(err_b, ConnectorError::PreflightRejected(_)), "expected PreflightRejected when _scroll_id omitted on full page, got {err_b:?}");

    // Case C: missing _scroll_id with hits.len() < page_size -> complete single-page result succeeds cleanly
    reject_mode.store(2, Ordering::SeqCst);
    let (sp_c, _) = fc_src.next_split(&fc_spec, None, 100).unwrap().unwrap();
    let rows_c: usize = fc_src.read_split(&fc_spec, &sp_c).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(rows_c, 1);
}

#[test]
fn r3c_p1_8_search_bulk_errors_are_scrubbed_and_bounded() {
    let ephem_secret = ["ephem", "bulk", "tok", "secret", "8877"].join("_");
    let mode = Arc::new(AtomicUsize::new(0)); // 0=401, 1=503 persistent, 2=200 per-item error
    let (sec_bg, mode_bg) = (ephem_secret.clone(), Arc::clone(&mode));
    let pad = "E".repeat(10_240);
    let srv = MockHttpServer::start(move |_| match mode_bg.load(Ordering::SeqCst) {
        0 => MockResp::text(401, format!("unauthorized bearer={sec_bg} {pad}")),
        1 => MockResp::text(503, format!("overloaded bearer={sec_bg} {pad}")),
        _ => MockResp::json(200, &json!({
            "errors": true,
            "items": [{
                "index": {
                    "_id": "1",
                    "status": 400,
                    "error": { "type": "mapper_parsing_exception", "reason": format!("bad token={sec_bg} {pad}") }
                }
            }]
        })),
    });

    let cfg = SearchSinkConfig {
        endpoints: vec![srv.url()], index: Some("sec_idx".into()), auth_mode: SearchAuthMode::Bearer,
        user: None, password: None, api_key: None, token: Some(RedactedString::new(ephem_secret.clone())),
        sigv4_service: "es".into(), sigv4_region: "us-east-1".into(), aws_access_key_id: None,
        aws_secret_access_key: None, aws_session_token: None, id_columns: vec!["id".into()],
        id_delimiter: "_".into(), partial_update: false, refresh: "false".into(), max_bulk_docs: 10,
        max_bulk_bytes: 1024 * 1024, parallel_workers: 1, drop_column_policy: Default::default(),
        require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("elasticsearch", "sec_idx");
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    let mut sink = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();

    for (m, expect_proto) in [(0usize, false), (1, false), (2, true)] {
        mode.store(m, Ordering::SeqCst);
        sink.begin_epoch(&format!("ep_sec_{m}"), m as u64 + 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
        let tok = sink.prepare_epoch(&format!("ep_sec_{m}"), m as u64 + 1).unwrap();
        let err = sink.commit_epoch(&tok).unwrap_err();
        if expect_proto {
            assert!(matches!(err, ConnectorError::Protocol(_)), "mode {m}: {err:?}");
        } else {
            assert!(matches!(err, ConnectorError::Transport(_)), "mode {m}: {err:?}");
        }
        let msg = err.to_string();
        assert!(!msg.contains(&ephem_secret), "mode {m} leaked secret: {msg}");
        assert!(msg.contains("***REDACTED***"), "mode {m} missing redaction marker: {msg}");
        assert!(msg.len() < 750, "mode {m} error must be bounded <= 512B snippet, len={}", msg.len());
    }
}

#[test]
fn r3c_p1_9_bigquery_http_400_classification_and_clock_skew_time_travel_fallback() {
    let err_mode = Arc::new(AtomicUsize::new(0)); // 0=400 system_time, 1=400 future skew, 2=422 invalid snapshot time
    let em_bg = Arc::clone(&err_mode);
    let srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.ends_with("/tables/skew_t") {
            return MockResp::json(200, &json!({
                "numRows": "1",
                "schema": { "fields": [{ "name": "id", "type": "INT64" }, { "name": "wm", "type": "INT64" }] }
            }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let sql = v.pointer("/configuration/query/query").unwrap().as_str().unwrap();
            if sql.contains("BAD_SYNTAX") {
                return MockResp::json(400, &json!({ "error": { "code": 400, "message": "Syntax error: unexpected token" } }));
            }
            if sql.contains("FOR SYSTEM_TIME AS OF") {
                return match em_bg.load(Ordering::SeqCst) {
                    0 => MockResp::json(400, &json!({ "error": { "code": 400, "message": "FOR SYSTEM_TIME AS OF is not supported" } })),
                    1 => MockResp::json(400, &json!({ "error": { "code": 400, "message": "Cannot read table at timestamp 9999999999999 in the future" } })),
                    _ => MockResp::json(422, &json!({ "error": { "code": 422, "message": "Invalid snapshot time beyond the current time" } })),
                };
            }
            let jid = v.pointer("/jobReference/jobId").unwrap().as_str().unwrap();
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            if req.path.contains("tie_") {
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": "1"}, {"v": "42"}]}] }));
            }
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": "100"}]}] }));
        }
        MockResp::json(404, &json!({}))
    });

    let tid = TableId::with_catalog("proj", "ds", "skew_t");
    let cfg = BigQuerySourceConfig {
        project_id: "proj".into(), dataset: "ds".into(), table: "skew_t".into(), location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken, credentials_path: None, credentials_json: None,
        bearer_token: Some(RedactedString::new("tok")), watermark_column: Some("wm".into()),
        pk_columns: vec!["id".into()], page_rows: 100, split_rows: 100,
        endpoint_override: Some(srv.url()), connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut src = BigQuerySource::from_config(&cfg, 1).unwrap();

    // Non-time-travel HTTP 400 must be classified as ConnectorError::Protocol (not Transport!)
    let bad_err = src.client().run_query_job("j_bad", "SELECT BAD_SYNTAX", &[]).unwrap_err();
    assert!(matches!(bad_err, ConnectorError::Protocol(_)), "HTTP 400 must map to Protocol, got {bad_err:?}");

    // All 3 synchronous HTTP 400/422 time-travel / clock-skew failures must fall back cleanly to snap = None!
    for mode in [0usize, 1, 2] {
        err_mode.store(mode, Ordering::SeqCst);
        src.configure_incremental_from(&tid, None).unwrap();
        let hw = src.incremental_high_water(&tid).unwrap().expect("fallback hw");
        let cur: BqWatermarkCursor = serde_json::from_slice(hw.raw_bytes()).unwrap();
        assert_eq!(cur.value, "100");
        assert!(cur.snapshot_ts_ms.is_none(), "mode {mode}: time-travel HTTP 400/422 must fall back to snap=None");
    }
}

#[test]
fn r3c_p1_10_and_p1_11_keyless_dw_until_bound_and_incremental_lineage_property() {
    // 1) BigQuery keyless incremental with snap=None (time-travel unsupported) + out-of-order row in (until, cur_max):
    //    Poll 1 computes until=10 (cur_max=20). Before Poll 1 SELECT runs, row (99, wm=15) arrives.
    //    Query MUST use `<= @until` (NOT `< @upper_excl`) so Poll 1 does NOT read wm=15, and Poll 2 reads wm=15 ONCE!
    let bq_rows: Arc<Mutex<Vec<(i64, i64)>>> = Arc::new(Mutex::new(vec![(1, 10), (2, 20)]));
    let bq_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let bq_jobs: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::new()));
    let (br_bg, bs_bg, bj_bg) = (Arc::clone(&bq_rows), Arc::clone(&bq_sqls), Arc::clone(&bq_jobs));

    let bq_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.ends_with("/tables/kl_t") {
            return MockResp::json(200, &json!({
                "numRows": "2",
                "schema": { "fields": [{ "name": "id", "type": "INT64" }, { "name": "wm", "type": "INT64" }] }
            }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let sql = v.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            if sql.contains("FOR SYSTEM_TIME AS OF") {
                return MockResp::json(400, &json!({ "error": { "code": 400, "message": "FOR SYSTEM_TIME AS OF unsupported" } }));
            }
            let jid = v.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            bs_bg.lock().unwrap().push(sql);
            bj_bg.lock().unwrap().insert(jid.clone(), v);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            let job = bj_bg.lock().unwrap().get(jid).cloned().unwrap();
            let sql = job.pointer("/configuration/query/query").unwrap().as_str().unwrap();
            let p_i64 = |name: &str| -> Option<i64> {
                job.pointer("/configuration/query/queryParameters")?.as_array()?
                    .iter().find(|p| p["name"] == name)?
                    .pointer("/parameterValue/value")?.as_str()?.parse().ok()
            };
            let rows = br_bg.lock().unwrap().clone();
            if sql.contains("SELECT MAX(") {
                let lo = p_i64("last");
                let hi_lt = p_i64("cur_max");
                let m = rows.iter().map(|&(_, w)| w)
                    .filter(|&w| lo.is_none_or(|l| w > l))
                    .filter(|&w| hi_lt.is_none_or(|h| w < h))
                    .max();
                let cell = m.map(|v| json!({"v": v.to_string()})).unwrap_or(json!({"v": null}));
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [cell]}] }));
            }
            assert!(!sql.contains("upper_excl"), "keyless BigQuery SELECT must NOT use upper_excl: {sql}");
            let (lo, hi) = (p_i64("last"), p_i64("until"));
            let matched: Vec<Value> = rows.into_iter()
                .filter(|&(_, w)| lo.is_none_or(|l| w > l) && hi.is_none_or(|h| w <= h))
                .map(|(id, w)| json!({"f": [{"v": id.to_string()}, {"v": w.to_string()}]}))
                .collect();
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": matched }));
        }
        MockResp::json(404, &json!({}))
    });

    let bq_tid = TableId::with_catalog("proj", "ds", "kl_t");
    let mut bq_cfg = BigQuerySourceConfig {
        project_id: "proj".into(), dataset: "ds".into(), table: "kl_t".into(), location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken, credentials_path: None, credentials_json: None,
        bearer_token: Some(RedactedString::new("tok")), watermark_column: None, pk_columns: Vec::new(),
        page_rows: 100, split_rows: 100, endpoint_override: Some(bq_srv.url()),
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut bq_no_wm = BigQuerySource::from_config(&bq_cfg, 1).unwrap();
    assert!(!bq_no_wm.table_spec(&bq_tid).unwrap().properties.contains_key("deltaring.incremental_lineage"));

    bq_cfg.watermark_column = Some("wm".into());
    let mut bq_src = BigQuerySource::from_config(&bq_cfg, 1).unwrap();
    let bq_spec = bq_src.table_spec(&bq_tid).unwrap();
    assert_eq!(bq_spec.properties.get("deltaring.incremental_lineage").map(String::as_str), Some("watermark"));

    bq_src.configure_incremental_from(&bq_tid, None).unwrap();
    let bq_hw1 = bq_src.incremental_high_water(&bq_tid).unwrap().unwrap();
    // Out-of-order row (99, wm=15) lands in (until=10, cur_max=20) BEFORE Poll 1 SELECT runs!
    bq_rows.lock().unwrap().push((99, 15));
    let (bq_sp1, _) = bq_src.next_split(&bq_spec, None, 100).unwrap().unwrap();
    let p1_ids: Vec<i64> = bq_src.read_split(&bq_spec, &bq_sp1).unwrap().flat_map(|r| {
        let db = r.unwrap();
        let a = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
    }).collect();
    assert_eq!(p1_ids, vec![1], "Poll 1 must read ONLY wm <= 10 (NOT out-of-order wm=15)");

    bq_rows.lock().unwrap().push((3, 30));
    bq_src.configure_incremental_from(&bq_tid, Some(&bq_hw1)).unwrap();
    let _bq_hw2 = bq_src.incremental_high_water(&bq_tid).unwrap().unwrap();
    let (bq_sp2, _) = bq_src.next_split(&bq_spec, None, 100).unwrap().unwrap();
    let mut p2_ids: Vec<i64> = bq_src.read_split(&bq_spec, &bq_sp2).unwrap().flat_map(|r| {
        let db = r.unwrap();
        let a = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
    }).collect();
    p2_ids.sort_unstable();
    assert_eq!(p2_ids, vec![2, 99], "Poll 2 must read out-of-order wm=15 and wm=20 exactly once");
    assert!(bq_sqls.lock().unwrap().iter().any(|s| s.contains("`wm` <= @until")));

    // 2) Snowflake keyless incremental with AT(TIMESTAMP) unsupported + out-of-order row in (until, cur_max) + lineage property!
    let pem = gen_ephemeral_rsa_pem();
    let sf_rows: Arc<Mutex<Vec<(i64, i64)>>> = Arc::new(Mutex::new(vec![(1, 10), (2, 20)]));
    let sf_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let (sfr_bg, sfs_bg) = (Arc::clone(&sf_rows), Arc::clone(&sf_sqls));
    let sf_srv = MockHttpServer::start(move |req| {
        let sql = serde_json::from_slice::<Value>(&req.body).ok()
            .and_then(|v| v.get("statement").and_then(Value::as_str).map(String::from)).unwrap_or_default();
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(200, &json!({ "statementHandle": "hm", "data": [
                ["id", "NUMBER", "NO", "38", "0"], ["wm", "NUMBER", "NO", "38", "0"]
            ]}));
        }
        if sql.contains("AT(TIMESTAMP =>") {
            return MockResp::json(422, &json!({ "code": "001003", "message": "Time travel unsupported" }));
        }
        sfs_bg.lock().unwrap().push(sql.clone());
        let rows = sfr_bg.lock().unwrap().clone();
        let parse_bound = |pat: &str| -> Option<i64> {
            sql.split(pat).nth(1)?.split_whitespace().next()?.parse::<i64>().ok()
        };
        if sql.contains("SELECT MAX(") {
            let lo = parse_bound("\"wm\" > ");
            let hi_lt = parse_bound("\"wm\" < ");
            let m = rows.iter().map(|&(_, w)| w)
                .filter(|&w| lo.is_none_or(|l| w > l))
                .filter(|&w| hi_lt.is_none_or(|h| w < h))
                .max();
            return MockResp::json(200, &json!({ "statementHandle": "hmax", "data": [[m.map(|v| v.to_string())]] }));
        }
        let lo = parse_bound("\"wm\" > ");
        let hi_le = parse_bound("\"wm\" <= ");
        let data: Vec<Value> = rows.into_iter()
            .filter(|&(_, w)| lo.is_none_or(|l| w > l) && hi_le.is_none_or(|h| w <= h))
            .map(|(id, w)| json!([id.to_string(), w.to_string()]))
            .collect();
        MockResp::json(200, &json!({
            "statementHandle": "hsel",
            "resultSetMetaData": { "partitionInfo": [{ "rowCount": data.len() }] },
            "data": data
        }))
    });
    let sf_tid = TableId::with_catalog("DB", "PUB", "KL");
    let mut sf_cfg = SnowflakeSourceConfig {
        account: "acct.us-east-1.aws".into(), user: "u".into(), role: None, warehouse: None,
        database: "DB".into(), schema: "PUB".into(), table: Some("KL".into()),
        private_key_path: None, private_key_pem: Some(RedactedString::new(pem)),
        watermark_column: None, pk_columns: Vec::new(), split_rows: 1000,
        endpoint_override: Some(sf_srv.url()), connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut sf_no_wm = SnowflakeSource::from_config(&sf_cfg, 1).unwrap();
    assert!(!sf_no_wm.table_spec(&sf_tid).unwrap().properties.contains_key("deltaring.incremental_lineage"));

    sf_cfg.watermark_column = Some("wm".into());
    let mut sf_src = SnowflakeSource::from_config(&sf_cfg, 1).unwrap();
    let sf_spec = sf_src.table_spec(&sf_tid).unwrap();
    assert_eq!(sf_spec.properties.get("deltaring.incremental_lineage").map(String::as_str), Some("watermark"));
    // Verify cached table_spec path ALSO preserves deltaring.incremental_lineage!
    let sf_spec_cached = sf_src.table_spec(&sf_tid).unwrap();
    assert_eq!(sf_spec_cached.properties.get("deltaring.incremental_lineage").map(String::as_str), Some("watermark"));

    sf_src.configure_incremental_from(&sf_tid, None).unwrap();
    let sf_hw1 = sf_src.incremental_high_water(&sf_tid).unwrap().unwrap();
    sf_rows.lock().unwrap().push((99, 15));
    let (sf_sp1, _) = sf_src.next_split(&sf_spec, None, 100).unwrap().unwrap();
    let sf_p1: Vec<i64> = sf_src.read_split(&sf_spec, &sf_sp1).unwrap().flat_map(|r| {
        let db = r.unwrap();
        let a = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
    }).collect();
    assert_eq!(sf_p1, vec![1], "Snowflake Poll 1 must read ONLY wm <= 10");

    sf_rows.lock().unwrap().push((3, 30));
    sf_src.configure_incremental_from(&sf_tid, Some(&sf_hw1)).unwrap();
    let _sf_hw2 = sf_src.incremental_high_water(&sf_tid).unwrap().unwrap();
    let (sf_sp2, _) = sf_src.next_split(&sf_spec, None, 100).unwrap().unwrap();
    let mut sf_p2: Vec<i64> = sf_src.read_split(&sf_spec, &sf_sp2).unwrap().flat_map(|r| {
        let db = r.unwrap();
        let a = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
    }).collect();
    sf_p2.sort_unstable();
    assert_eq!(sf_p2, vec![2, 99], "Snowflake Poll 2 must read out-of-order wm=15 and wm=20 once");
    assert!(sf_sqls.lock().unwrap().iter().any(|s| s.contains("\"wm\" <= 10")));
    assert!(!sf_sqls.lock().unwrap().iter().any(|s| s.starts_with("SELECT \"id\"") && s.contains("\"wm\" < 20")));

    // 3) ElasticsearchSource exposes deltaring.incremental_lineage == "watermark" iff watermark_field.is_some()
    let es_srv = MockHttpServer::start(|req| match req.path.as_str() {
        "/es_lin/_mapping" => MockResp::json(200, &json!({
            "es_lin": { "mappings": { "properties": { "wm": { "type": "long" } } } }
        })),
        _ => MockResp::json(404, &json!({})),
    });
    let es_tid = TableId::new("elasticsearch", "es_lin");
    let mut es_cfg = SearchSourceConfig {
        endpoints: vec![es_srv.url()], index: "es_lin".into(), auth_mode: SearchAuthMode::None,
        user: None, password: None, api_key: None, token: None, sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(), aws_access_key_id: None, aws_secret_access_key: None,
        aws_session_token: None, watermark_field: None, pit_keep_alive: "5m".into(), slices: 1,
        page_size: 10, schema: Vec::new(), pk_columns: Vec::new(),
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut es_no_wm = ElasticsearchSource::from_config(&es_cfg, 1).unwrap();
    assert!(!es_no_wm.table_spec(&es_tid).unwrap().properties.contains_key("deltaring.incremental_lineage"));
    es_cfg.watermark_field = Some("wm".into());
    let mut es_wm = ElasticsearchSource::from_config(&es_cfg, 1).unwrap();
    assert_eq!(
        es_wm.table_spec(&es_tid).unwrap().properties.get("deltaring.incremental_lineage").map(String::as_str),
        Some("watermark")
    );
}

#[test]
fn r3c_p1_12_redis_missing_pk_and_keyless_upsert_delete_fail_closed() {
    let hashes: Arc<Mutex<HashMap<String, HashMap<String, String>>>> = Arc::new(Mutex::new(HashMap::new()));
    let h_bg = Arc::clone(&hashes);
    let srv = MockRespServer::start(move |args| {
        let op = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
        match op.as_str() {
            "HELLO" => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
            "HSET" => {
                let mut g = h_bg.lock().unwrap();
                let entry = g.entry(args[1].clone()).or_default();
                let mut i = 2;
                while i + 1 < args.len() { entry.insert(args[i].clone(), args[i + 1].clone()); i += 2; }
                RespValue::Integer(1)
            }
            "SET" => RespValue::SimpleString("OK".into()),
            "DEL" => RespValue::Integer(1),
            _ => RespValue::SimpleString("OK".into()),
        }
    });

    let make_cfg = |dt| RedisSinkConfig {
        host: "127.0.0.1".into(), port: srv.addr.port(), username: None, password: None, db: 0,
        cluster_mode: false, data_type: dt, key_template: String::new(), stream_key: None,
        ttl_seconds: None, stream_maxlen: None, pipeline_batch: 16, max_pipeline_bytes: 65_536,
        drop_column_policy: DropPolicySpec::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let tid = TableId::new("redis", "orders");

    // 1) Composite pk_columns=["tenant_id", "order_id"] missing "order_id" or case-mismatched fails closed!
    let mut comp_sink = RedisSink::from_config(
        &make_cfg(RedisSinkDataType::Hash), &tid, &["tenant_id".into(), "order_id".into()], 1,
    ).unwrap();
    assert!(TransactionalTableSink::capabilities(&comp_sink).supports_upsert);
    assert!(TransactionalTableSink::capabilities(&comp_sink).supports_delete_by_key);

    let rb_missing = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("tenant_id", DataType::Utf8View, false)])),
        vec![Arc::new(StringViewArray::from(vec!["t1"]))],
    ).unwrap();
    comp_sink.begin_epoch("ep_miss", 1, WriteMode::Upsert).unwrap();
    comp_sink.write_op(SinkWriteOp::Upsert { batch: &rb_missing, changed_cols_mask: None }).unwrap();
    assert!(
        matches!(comp_sink.prepare_epoch("ep_miss", 1), Err(ConnectorError::InvalidInput(_))),
        "missing second composite PK column must fail closed"
    );

    let rb_case = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8View, false),
            Field::new("ORDER_ID", DataType::Int64, false),
        ])),
        vec![Arc::new(StringViewArray::from(vec!["t1"])), Arc::new(Int64Array::from(vec![42]))],
    ).unwrap();
    comp_sink.begin_epoch("ep_case", 2, WriteMode::Upsert).unwrap();
    comp_sink.write_op(SinkWriteOp::Upsert { batch: &rb_case, changed_cols_mask: None }).unwrap();
    assert!(
        matches!(comp_sink.prepare_epoch("ep_case", 2), Err(ConnectorError::InvalidInput(_))),
        "case-mismatched PK column must fail closed"
    );

    // Complete composite PK succeeds cleanly
    let rb_ok = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8View, false),
            Field::new("order_id", DataType::Int64, false),
        ])),
        vec![Arc::new(StringViewArray::from(vec!["t1"])), Arc::new(Int64Array::from(vec![42]))],
    ).unwrap();
    comp_sink.begin_epoch("ep_ok", 3, WriteMode::Upsert).unwrap();
    comp_sink.write_op(SinkWriteOp::Upsert { batch: &rb_ok, changed_cols_mask: None }).unwrap();
    let tok_ok = comp_sink.prepare_epoch("ep_ok", 3).unwrap();
    comp_sink.commit_epoch(&tok_ok).unwrap();
    assert!(hashes.lock().unwrap().contains_key("orders:t1:42"));

    // 2) Keyless RedisSink (pk_columns=[], key_template="") for both Hash and JsonString:
    for dt in [RedisSinkDataType::Hash, RedisSinkDataType::JsonString] {
        let mut kl_sink = RedisSink::from_config(&make_cfg(dt), &tid, &[], 1).unwrap();
        let caps = TransactionalTableSink::capabilities(&kl_sink);
        assert!(!caps.supports_upsert, "{dt:?} keyless sink must advertise supports_upsert == false");
        assert!(!caps.supports_delete_by_key, "{dt:?} keyless sink must advertise supports_delete_by_key == false");

        kl_sink.begin_epoch("kl_ops", 10, WriteMode::Append).unwrap();
        assert!(matches!(
            kl_sink.write_op(SinkWriteOp::Upsert { batch: &rb_ok, changed_cols_mask: None }),
            Err(ConnectorError::InvalidInput(_))
        ));
        assert!(matches!(
            kl_sink.write_op(SinkWriteOp::DeleteByKey(&rb_ok)),
            Err(ConnectorError::InvalidInput(_))
        ));

        // OrderedChangelog delete row fails closed on keyless sink!
        let cb_del = ChangelogBatch::from_deltaring(DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 10, 0, 1, 1), rb_ok.clone(), None, Some(ScalarBuffer::from(vec![-1i32])),
        ).unwrap()).with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8]));
        kl_sink.begin_epoch("kl_del", 11, WriteMode::Append).unwrap();
        kl_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_del)).unwrap();
        assert!(
            matches!(kl_sink.prepare_epoch("kl_del", 11), Err(ConnectorError::InvalidInput(_))),
            "{dt:?} keyless OrderedChangelog delete must fail closed"
        );

        // Partial-mask OrderedChangelog delete on keyless Hash also fails closed!
        if dt == RedisSinkDataType::Hash {
            let cb_part_del = cb_del.clone().with_changed_cols(vec![true, false]);
            kl_sink.begin_epoch("kl_pdel", 12, WriteMode::Append).unwrap();
            kl_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_part_del)).unwrap();
            assert!(matches!(kl_sink.prepare_epoch("kl_pdel", 12), Err(ConnectorError::InvalidInput(_))));
        }

        // Keyless Append STILL works cleanly using synthetic key orders:{txn}:{seq}!
        kl_sink.begin_epoch("kl_app", 13, WriteMode::Append).unwrap();
        assert_eq!(kl_sink.write_op(SinkWriteOp::Append(&rb_ok)).unwrap(), 1);
        let tok_app = kl_sink.prepare_epoch("kl_app", 13).unwrap();
        assert_eq!(kl_sink.commit_epoch(&tok_app).unwrap().physical_rows_written, 1);
    }
    assert!(hashes.lock().unwrap().contains_key("orders:kl_app:1"));
}
