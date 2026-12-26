#![cfg(feature = "http_sink")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt8Array,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    commit_changelog_epoch, is_transient_error, ring_crypto_provider, sink_capabilities_for_config,
    ChangelogBatch, ColumnEvolution, CommitGuarantee, ConnectorError, DoctorStatus,
    HttpSinkAuthMode, HttpSinkBodyFormat, HttpSinkConfig, HttpSinkMethod,
    MemorySyncCheckpointStore, PersistedSyncCheckpoint, RedactedString, RowKind, SinkConfig,
    SinkSchemaAdmin, SinkWriteOp, SyncPhase, SyncRunnerConfig, TableId, TableSchemaPlan,
    TableSpec, TableSyncProgress, TlsConfigSpec, TlsModeSpec, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use deltaring_connectors::auth_crypto::{hex_lower, hmac_sha256};
use deltaring_connectors::http_sink::codec::{
    body_format_content_type, sign_hmac_sha256_header, HttpChunkEncoder,
};
use deltaring_connectors::http_sink::doctor::check_http_sink;
use deltaring_connectors::http_sink::sink::{
    compute_retry_delay, parse_retry_after, MAX_RETRY_AFTER_SECS,
};
use deltaring_connectors::{
    open_sink_as_batch_source, open_table_sink, HttpBulkSink,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;
use serde_json::Value;

// ---------------------------------------------------------------------------
// Deterministic Offline Mock HTTP & Real-rustls HTTPS Test Harness
// ---------------------------------------------------------------------------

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
    drop_conn: bool,
}

impl MockResp {
    fn ok(body: impl Into<Vec<u8>>) -> Self {
        Self { status: 200, headers: Vec::new(), body: body.into(), drop_conn: false }
    }
    fn status(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self { status, headers: Vec::new(), body: body.into(), drop_conn: false }
    }
    fn with_header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_string(), v.to_string()));
        self
    }
    fn reset_connection() -> Self {
        Self { status: 0, headers: Vec::new(), body: Vec::new(), drop_conn: true }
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
                        workers.push(thread::spawn(move || serve_plain_conn(stream, &*cb)));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{}", self.addr, path)
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_req<R: Read>(r: &mut R) -> Option<MockReq> {
    let mut raw = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    while !raw.ends_with(b"\r\n\r\n") {
        match r.read(&mut byte) {
            Ok(0) | Err(_) => return None,
            Ok(_) => raw.push(byte[0]),
        }
        if raw.len() > 64 * 1024 {
            return None;
        }
    }
    let head = String::from_utf8_lossy(&raw[..raw.len() - 4]);
    let mut lines = head.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let clen: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    let mut body = vec![0u8; clen];
    if clen > 0 && r.read_exact(&mut body).is_err() {
        return None;
    }
    Some(MockReq { method, path, headers, body })
}

fn write_http_resp<W: Write>(w: &mut W, req_method: &str, resp: &MockResp, keep_alive: bool) -> bool {
    let reason = match resp.status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    };
    let conn_hdr = if keep_alive { "keep-alive" } else { "close" };
    let mut out = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n",
        resp.status,
        resp.body.len(),
    );
    for (k, v) in &resp.headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    if w.write_all(out.as_bytes()).is_err() {
        return false;
    }
    if req_method != "HEAD" && !resp.body.is_empty() && w.write_all(&resp.body).is_err() {
        return false;
    }
    w.flush().is_ok()
}

fn serve_plain_conn(mut stream: TcpStream, handler: &(dyn Fn(MockReq) -> MockResp + Send + Sync)) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let Some(req) = read_http_req(&mut stream) else { return };
    let method = req.method.clone();
    let resp = handler(req);
    if resp.drop_conn {
        return;
    }
    let _ = write_http_resp(&mut stream, &method, &resp, false);
}

struct SelfSignedBundle {
    server_cfg: Arc<ServerConfig>,
    ca_path: PathBuf,
}

fn make_self_signed(dir: &ScopedTempDir, name: &str, sans: &[&str]) -> SelfSignedBundle {
    let cert = rcgen::generate_simple_self_signed(sans.iter().map(|s| (*s).to_string()).collect::<Vec<_>>())
        .expect("generate self-signed cert");
    let ca_path = dir.join(format!("{name}.pem"));
    std::fs::write(&ca_path, cert.cert.pem().as_bytes()).expect("write ca pem");
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
    let server_cfg = Arc::new(
        ServerConfig::builder_with_provider(ring_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .unwrap(),
    );
    SelfSignedBundle { server_cfg, ca_path }
}

struct MockHttpsServer {
    port: u16,
    stop: Arc<AtomicBool>,
    accepted_conns: Arc<AtomicUsize>,
    handled_reqs: Arc<AtomicUsize>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpsServer {
    fn start<F>(server_cfg: Arc<ServerConfig>, handler: F) -> Self
    where
        F: Fn(MockReq) -> MockResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock https");
        let port = listener.local_addr().expect("addr").port();
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let accepted_conns = Arc::new(AtomicUsize::new(0));
        let handled_reqs = Arc::new(AtomicUsize::new(0));
        let (stop_bg, acc_bg, han_bg, h_fn) = (
            Arc::clone(&stop),
            Arc::clone(&accepted_conns),
            Arc::clone(&handled_reqs),
            Arc::new(handler),
        );
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        let (cfg, acc, han, cb) = (
                            Arc::clone(&server_cfg),
                            Arc::clone(&acc_bg),
                            Arc::clone(&han_bg),
                            Arc::clone(&h_fn),
                        );
                        workers.push(thread::spawn(move || {
                            let _ = sock.set_nonblocking(false);
                            let _ = sock.set_read_timeout(Some(Duration::from_millis(150)));
                            let _ = sock.set_write_timeout(Some(Duration::from_secs(2)));
                            let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                            let mut tls = rustls::Stream::new(&mut conn, &mut sock);
                            let Some(first) = read_http_req(&mut tls) else { return };
                            acc.fetch_add(1, Ordering::SeqCst);
                            let mut next = Some(first);
                            while let Some(req) = next.take() {
                                han.fetch_add(1, Ordering::SeqCst);
                                let method = req.method.clone();
                                let resp = cb(req);
                                if resp.drop_conn || !write_http_resp(&mut tls, &method, &resp, true) {
                                    break;
                                }
                                next = read_http_req(&mut tls);
                            }
                        }));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self { port, stop, accepted_conns, handled_reqs, handle: Some(handle) }
    }

    fn url(&self, path: &str) -> String {
        format!("https://localhost:{}{}", self.port, path)
    }
}

impl Drop for MockHttpsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn ephemeral_secret(tag: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("ephem_{tag}_{}_{}", std::process::id(), ns)
}

fn base_http_cfg(url: String) -> HttpSinkConfig {
    HttpSinkConfig {
        url,
        health_url: None,
        method: HttpSinkMethod::Post,
        body_format: HttpSinkBodyFormat::JsonArray,
        auth_mode: HttpSinkAuthMode::None,
        user: None,
        password: None,
        token: None,
        api_key: None,
        api_key_header: "X-API-Key".into(),
        hmac_secret: None,
        hmac_header: "X-DeltaRing-Signature".into(),
        idempotency_header: Some("Idempotency-Key".into()),
        headers: BTreeMap::new(),
        max_batch_rows: 1_000,
        max_batch_bytes: 2 * 1024 * 1024,
        parallel_workers: 4,
        retry_statuses: vec![429, 500, 502, 503, 504],
        max_retries: 5,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn sample_batch(ids: &[i64], names: &[Option<&str>], amounts: &[f64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(names.to_vec())),
            Arc::new(Float64Array::from(amounts.to_vec())),
        ],
    )
    .expect("sample batch")
}

// ---------------------------------------------------------------------------
// 1. Zero-DOM Codec, Multi-Type Formatting, Chunk Splitting & Capabilities
// ---------------------------------------------------------------------------

#[test]
fn codec_encodes_json_array_ndjson_cdc_json_types_and_exact_chunk_bounds() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
        Field::new("price", DataType::Decimal128(10, 2), true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
        Field::new("note", DataType::Utf8View, true),
        Field::new("score", DataType::Float64, true),
        Field::new("tag", DataType::FixedSizeBinary(2), true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Arc::new(
                Decimal128Array::from(vec![Some(12345), Some(-50), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(Date32Array::from(vec![Some(0), Some(19782), None])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_000_000), None, Some(0)])
                    .with_timezone("UTC"),
            ),
            Arc::new(StringViewArray::from(vec![
                Some("hi \"quote\" \\\n\t\x01"),
                Some("utf8_测试"),
                None,
            ])),
            Arc::new(Float64Array::from(vec![Some(1.5), Some(f64::NAN), Some(f64::INFINITY)])),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    vec![Some([0xdeu8, 0xad]), None, Some([0x01, 0x02])].into_iter(),
                    2,
                )
                .unwrap(),
            ),
        ],
    )
    .expect("rich batch");

    // (a) json_array chunking by max_batch_rows = 2
    let mut enc = HttpChunkEncoder::new(HttpSinkBodyFormat::JsonArray, "public.orders", 2, 4096, None);
    enc.encode_append(&rb).unwrap();
    let chunks = enc.finish();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].row_count, 2);
    assert_eq!(chunks[1].row_count, 1);
    assert_eq!(body_format_content_type(HttpSinkBodyFormat::JsonArray), "application/json");
    let arr0: Vec<Value> = serde_json::from_slice(&chunks[0].body).expect("valid json array 0");
    let arr1: Vec<Value> = serde_json::from_slice(&chunks[1].body).expect("valid json array 1");
    assert_eq!(arr0.len(), 2);
    assert_eq!(arr1.len(), 1);
    assert_eq!(arr0[0]["id"], 1);
    assert_eq!(arr0[0]["flag"], true);
    assert_eq!(arr0[0]["price"], "123.45");
    assert_eq!(arr0[0]["dt"], "1970-01-01");
    assert_eq!(arr0[0]["ts"], "1970-01-01T00:00:01.000000Z");
    assert_eq!(arr0[0]["note"], "hi \"quote\" \\\n\t\x01");
    assert_eq!(arr0[0]["tag"], "0xdead");
    assert_eq!(arr0[1]["price"], "-0.50");
    assert_eq!(arr0[1]["dt"], "2024-02-29");
    assert_eq!(arr0[1]["note"], "utf8_测试");
    assert!(arr0[1]["score"].is_null(), "NaN must serialize as JSON null");
    assert!(arr1[0]["score"].is_null(), "Infinity must serialize as JSON null");

    // (b) ndjson byte-bounded splitting (max_batch_bytes = 256)
    let big = sample_batch(
        &[1, 2, 3, 4, 5, 6],
        &[
            Some("payload_aaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            Some("payload_bbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
            Some("payload_cccccccccccccccccccccccccccc"),
            Some("payload_dddddddddddddddddddddddddddd"),
            Some("payload_eeeeeeeeeeeeeeeeeeeeeeeeeeee"),
            Some("payload_ffffffffffffffffffffffffffff"),
        ],
        &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
    );
    let mut enc_nd = HttpChunkEncoder::new(HttpSinkBodyFormat::Ndjson, "public.orders", 100, 256, None);
    enc_nd.encode_append(&big).unwrap();
    let nd_chunks = enc_nd.finish();
    assert!(nd_chunks.len() >= 2, "must split into multiple chunks under 256B cap");
    assert_eq!(nd_chunks.iter().map(|c| c.row_count).sum::<u64>(), 6);
    for (idx, c) in nd_chunks.iter().enumerate() {
        assert_eq!(c.chunk_index, idx);
        assert!(c.body.len() <= 256, "chunk {} exceeded 256B: {}", idx, c.body.len());
        assert!(c.body.ends_with(b"\n"));
        let lines: Vec<&str> = std::str::from_utf8(&c.body).unwrap().lines().collect();
        assert_eq!(lines.len() as u64, c.row_count);
        for l in lines {
            let _: Value = serde_json::from_str(l).expect("valid ndjson line");
        }
    }

    // (c) cdc_json supporting Append(c), Upsert(u), Delete(d), and OrderedChangelog (paired -U/+U & __op)
    let sec = ephemeral_secret("hmac_codec");
    let mut enc_cdc = HttpChunkEncoder::new(
        HttpSinkBodyFormat::CdcJson,
        "public.orders",
        10,
        4096,
        Some(sec.as_bytes()),
    );
    let b_cdc = sample_batch(&[10, 20, 20, 30], &[Some("ins"), Some("old"), Some("new"), Some("del")], &[1.0, 2.0, 2.5, 3.0]);
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 4);
    let db = DeltaBatch::try_new(env, b_cdc, None, Some(ScalarBuffer::from(vec![1, -1, 1, -1]))).unwrap();
    let cb = ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(vec![
        RowKind::Insert as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
        RowKind::Delete as u8,
    ]));
    enc_cdc.encode_ordered_changelog(&cb).unwrap();
    let cdc_chunks = enc_cdc.finish();
    assert_eq!(cdc_chunks.len(), 1);
    assert_eq!(cdc_chunks[0].row_count, 3, "paired (-U, +U) collapses into one canonical op=u event");
    let expected_sig = format!("sha256={}", hex_lower(&hmac_sha256(sec.as_bytes(), &cdc_chunks[0].body)));
    assert_eq!(cdc_chunks[0].hmac_signature.as_deref(), Some(expected_sig.as_str()));
    assert_eq!(sign_hmac_sha256_header(sec.as_bytes(), &cdc_chunks[0].body), expected_sig);

    let vals: Vec<Value> = std::str::from_utf8(&cdc_chunks[0].body)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(vals.len(), 3);
    assert_eq!(vals[0]["op"], "c");
    assert_eq!(vals[0]["table"], "public.orders");
    assert!(vals[0]["before"].is_null());
    assert_eq!(vals[0]["after"]["id"], 10);

    assert_eq!(vals[1]["op"], "u");
    assert_eq!(vals[1]["before"]["name"], "old");
    assert_eq!(vals[1]["after"]["name"], "new");

    assert_eq!(vals[2]["op"], "d");
    assert_eq!(vals[2]["before"]["id"], 30);
    assert!(vals[2]["after"].is_null());
}

#[test]
fn capabilities_parity_factory_and_reconcile_rejection() {
    let srv = MockHttpServer::start(|_| MockResp::ok("ok"));
    let tbl = TableId::new("public", "events");

    for (fmt, idemp, exp_guarantee, exp_cdc) in [
        (HttpSinkBodyFormat::JsonArray, Some("Idempotency-Key"), CommitGuarantee::IdempotentReplay, false),
        (HttpSinkBodyFormat::Ndjson, None, CommitGuarantee::AtLeastOnce, false),
        (HttpSinkBodyFormat::CdcJson, Some("X-Idem"), CommitGuarantee::IdempotentReplay, true),
        (HttpSinkBodyFormat::CdcJson, Some("   "), CommitGuarantee::AtLeastOnce, true),
    ] {
        let mut cfg = base_http_cfg(srv.url("/ingest"));
        cfg.body_format = fmt;
        cfg.idempotency_header = idemp.map(String::from);
        let sink_cfg = SinkConfig::Http(cfg.clone());
        let expected = sink_capabilities_for_config(&sink_cfg, true);
        let sink = open_table_sink(&sink_cfg, &tbl, &["id".into()], 7).expect("open via factory");
        let actual = SinkSchemaAdmin::capabilities(&*sink);
        assert_eq!(actual, expected);
        assert_eq!(actual.commit_guarantee, exp_guarantee);
        assert_eq!(actual.accepts_ordered_op_stream, exp_cdc);
        assert_eq!(actual.supports_upsert, exp_cdc);
        assert_eq!(actual.supports_delete_by_key, exp_cdc);
    }

    let cfg = base_http_cfg(srv.url("/ingest"));
    let err = open_sink_as_batch_source(&SinkConfig::Http(cfg), &tbl, &["id".into()], 1)
        .err()
        .expect("http sink must reject reconcile readback");
    assert!(matches!(err, ConnectorError::PreflightRejected(_)));
}

// ---------------------------------------------------------------------------
// 2. All 5 Auth Modes + POST & PUT + Custom Headers + Cryptographic HMAC Check
// ---------------------------------------------------------------------------

#[test]
fn sink_delivers_all_five_auth_modes_post_and_put_with_verified_hmac() {
    let captured: Arc<Mutex<Vec<MockReq>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_srv = Arc::clone(&captured);
    let srv = MockHttpServer::start(move |req| {
        cap_srv.lock().unwrap().push(req);
        MockResp::status(202, r#"{"accepted":true}"#)
    });

    let tbl = TableId::new("analytics", "orders");
    let batch = sample_batch(&[1, 2], &[Some("alice"), Some("bob")], &[10.5, 20.25]);

    // 1. None + POST + JsonArray
    let mut cfg = base_http_cfg(srv.url("/v1/none"));
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("lbl_none", 1, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&batch)).unwrap(), 2);
    assert_eq!(sink.staged_op_count(), 1);
    let tok = sink.prepare_epoch("lbl_none", 1).unwrap();
    assert_eq!(sink.staged_op_count(), 0, "prepare_epoch must drop staged RecordBatches");
    assert_eq!(sink.prepared_chunk_count(), 1);
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 2);
    assert_eq!(rec.sink_kind, "http");
    assert_eq!(sink.prepared_chunk_count(), 0);
    // Replaying identical token after commit is idempotent no-op
    let dup = sink.commit_epoch(&tok).unwrap();
    assert!(dup.skipped_duplicate);
    assert_eq!(dup.physical_rows_written, 0);

    // 2. Basic + PUT + Ndjson
    let pass = ephemeral_secret("basic_pw");
    cfg = base_http_cfg(srv.url("/v1/basic"));
    cfg.method = HttpSinkMethod::Put;
    cfg.body_format = HttpSinkBodyFormat::Ndjson;
    cfg.auth_mode = HttpSinkAuthMode::Basic;
    cfg.user = Some("svc_ingest".into());
    cfg.password = Some(RedactedString::new(pass.clone()));
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("lbl_basic", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("lbl_basic", 2).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);

    // 3. Bearer + custom header
    let bearer_tok = ephemeral_secret("bearer_tok");
    let custom_val = ephemeral_secret("tenant_hdr");
    cfg = base_http_cfg(srv.url("/v1/bearer"));
    cfg.auth_mode = HttpSinkAuthMode::Bearer;
    cfg.token = Some(RedactedString::new(bearer_tok.clone()));
    cfg.headers.insert("X-Tenant-Secret".into(), RedactedString::new(custom_val.clone()));
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("lbl_bearer", 3, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("lbl_bearer", 3).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);

    // 4. ApiKey (custom header)
    let api_key = ephemeral_secret("api_key");
    cfg = base_http_cfg(srv.url("/v1/apikey"));
    cfg.auth_mode = HttpSinkAuthMode::ApiKey;
    cfg.api_key = Some(RedactedString::new(api_key.clone()));
    cfg.api_key_header = "X-Partner-Key".into();
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("lbl_apikey", 4, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("lbl_apikey", 4).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);

    // 5. HmacSha256 + CdcJson (Upsert + DeleteByKey)
    let hmac_sec = ephemeral_secret("webhook_hmac");
    cfg = base_http_cfg(srv.url("/v1/hmac"));
    cfg.body_format = HttpSinkBodyFormat::CdcJson;
    cfg.auth_mode = HttpSinkAuthMode::HmacSha256;
    cfg.hmac_secret = Some(RedactedString::new(hmac_sec.clone()));
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("lbl_hmac", 5, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
    let del_batch = sample_batch(&[99], &[Some("gone")], &[0.0]);
    sink.write_op(SinkWriteOp::DeleteByKey(&del_batch)).unwrap();
    let tok = sink.prepare_epoch("lbl_hmac", 5).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 3);

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 5);

    assert_eq!(reqs[0].method, "POST");
    assert_eq!(reqs[0].headers.get("content-type").map(String::as_str), Some("application/json"));
    assert_eq!(reqs[0].headers.get("idempotency-key").map(String::as_str), Some("lbl_none:0"));
    assert!(!reqs[0].headers.contains_key("authorization"));

    assert_eq!(reqs[1].method, "PUT");
    assert_eq!(reqs[1].headers.get("content-type").map(String::as_str), Some("application/x-ndjson"));
    let expected_basic = format!(
        "Basic {}",
        deltaring_connectors::auth_crypto::base64_encode(format!("svc_ingest:{pass}").as_bytes())
    );
    assert_eq!(reqs[1].headers.get("authorization").map(String::as_str), Some(expected_basic.as_str()));

    assert_eq!(reqs[2].headers.get("authorization").map(String::as_str), Some(format!("Bearer {bearer_tok}").as_str()));
    assert_eq!(reqs[2].headers.get("x-tenant-secret").map(String::as_str), Some(custom_val.as_str()));

    assert_eq!(reqs[3].headers.get("x-partner-key").map(String::as_str), Some(api_key.as_str()));

    assert_eq!(reqs[4].headers.get("content-type").map(String::as_str), Some("application/x-ndjson"));
    let expected_sig = format!("sha256={}", hex_lower(&hmac_sha256(hmac_sec.as_bytes(), &reqs[4].body)));
    assert_eq!(reqs[4].headers.get("x-deltaring-signature").map(String::as_str), Some(expected_sig.as_str()));
    let cdc_lines: Vec<Value> = std::str::from_utf8(&reqs[4].body)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(cdc_lines.len(), 3);
    assert_eq!(cdc_lines[0]["op"], "u");
    assert_eq!(cdc_lines[1]["op"], "u");
    assert_eq!(cdc_lines[2]["op"], "d");
    assert_eq!(cdc_lines[2]["before"]["id"], 99);
    assert!(cdc_lines[2]["after"].is_null());
}

// ---------------------------------------------------------------------------
// 3. Parallel Workers + Deterministic Idempotency-Key + Abort-By-Label
// ---------------------------------------------------------------------------

#[test]
fn parallel_workers_concurrent_delivery_idempotency_keys_and_abort() {
    let inflight = Arc::new(AtomicUsize::new(0));
    let max_inflight = Arc::new(AtomicUsize::new(0));
    let seen_keys: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));

    let (inf_s, max_s, keys_s) = (Arc::clone(&inflight), Arc::clone(&max_inflight), Arc::clone(&seen_keys));
    let srv = MockHttpServer::start(move |req| {
        let cur = inf_s.fetch_add(1, Ordering::SeqCst) + 1;
        max_s.fetch_max(cur, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(25));
        let key = req.headers.get("idempotency-key").cloned().unwrap_or_default();
        let rows: Vec<Value> = serde_json::from_slice(&req.body).expect("valid json array");
        keys_s.lock().unwrap().push((key, rows.len()));
        inf_s.fetch_sub(1, Ordering::SeqCst);
        MockResp::ok("ok")
    });

    let mut cfg = base_http_cfg(srv.url("/bulk"));
    cfg.max_batch_rows = 2;
    cfg.parallel_workers = 4;
    let tbl = TableId::new("public", "metrics");
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 3).unwrap();

    // First verify abort_by_label sends ZERO HTTP requests and drops prepared state
    let batch_abort = sample_batch(&[1, 2, 3, 4], &[Some("a"), Some("b"), Some("c"), Some("d")], &[1.0; 4]);
    sink.begin_epoch("deltaring_p3_t1_e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch_abort)).unwrap();
    let tok_abort = sink.prepare_epoch("deltaring_p3_t1_e1", 1).unwrap();
    assert_eq!(sink.prepared_chunk_count(), 2);
    sink.abort_by_label("deltaring_p3_t1_e1", Some(&tok_abort)).unwrap();
    assert_eq!(sink.prepared_chunk_count(), 0);
    assert_eq!(sink.staged_op_count(), 0);
    assert!(seen_keys.lock().unwrap().is_empty(), "aborted epoch must not POST");

    // Now deliver 16 rows -> 8 chunks across 4 parallel workers
    let ids: Vec<i64> = (1..=16).collect();
    let names: Vec<Option<&str>> = vec![Some("row"); 16];
    let amounts: Vec<f64> = (1..=16).map(|v| v as f64).collect();
    let batch = sample_batch(&ids, &names, &amounts);

    sink.begin_epoch("deltaring_p3_t1_e2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("deltaring_p3_t1_e2", 2).unwrap();
    assert_eq!(sink.prepared_chunk_count(), 8);
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 16);
    assert!(max_inflight.load(Ordering::SeqCst) >= 2, "parallel_workers=4 must overlap chunk POSTs");

    let recorded = seen_keys.lock().unwrap();
    assert_eq!(recorded.len(), 8);
    let keys: HashSet<String> = recorded.iter().map(|(k, _)| k.clone()).collect();
    for i in 0..8 {
        assert!(keys.contains(&format!("deltaring_p3_t1_e2:{i}")));
    }
    assert_eq!(recorded.iter().map(|(_, n)| *n).sum::<usize>(), 16);
}

// ---------------------------------------------------------------------------
// 4. Retry-After Backoff Retry (429 + Transient Reset) vs Fail-Fast 400 + Scrubbing
// ---------------------------------------------------------------------------

#[test]
fn retry_after_backoff_vs_fail_fast_4xx_and_secret_scrubbing() {
    // Unit-verify bounded Retry-After & exponential backoff math
    assert_eq!(parse_retry_after("0"), Some(Duration::from_secs(0)));
    assert_eq!(parse_retry_after("2"), Some(Duration::from_secs(2)));
    assert_eq!(parse_retry_after("999999"), Some(Duration::from_secs(MAX_RETRY_AFTER_SECS)));
    assert_eq!(parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT"), None);
    assert_eq!(compute_retry_delay(0, Some("1")), Duration::from_secs(1));
    assert_eq!(compute_retry_delay(0, None), Duration::from_millis(25));
    assert_eq!(compute_retry_delay(1, None), Duration::from_millis(50));
    assert_eq!(compute_retry_delay(2, None), Duration::from_millis(100));

    // (a) 429 with numeric Retry-After: 1 + transient TCP reset -> eventually succeeds
    let attempts = Arc::new(AtomicUsize::new(0));
    let att_s = Arc::clone(&attempts);
    let srv_retry = MockHttpServer::start(move |_| {
        match att_s.fetch_add(1, Ordering::SeqCst) {
            0 => MockResp::status(429, "rate limited").with_header("Retry-After", "1"),
            1 => MockResp::reset_connection(),
            _ => MockResp::ok("accepted"),
        }
    });
    let mut cfg = base_http_cfg(srv_retry.url("/retry"));
    cfg.max_retries = 4;
    let tbl = TableId::new("public", "events");
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &[], 1).unwrap();
    let batch = sample_batch(&[1, 2], &[Some("a"), Some("b")], &[1.0, 2.0]);
    sink.begin_epoch("lbl_retry", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("lbl_retry", 1).unwrap();
    let t0 = Instant::now();
    let rec = sink.commit_epoch(&tok).unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(rec.physical_rows_written, 2);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert!(elapsed >= Duration::from_millis(850), "must honor Retry-After: 1 (elapsed={elapsed:?})");

    // (b) 400 Bad Request -> fail fast (exact 1 attempt, zero retries) + scrub echoed secrets!
    let secret_tok = ephemeral_secret("fail_fast_bearer");
    let custom_sec = ephemeral_secret("fail_fast_custom");
    let bad_hits = Arc::new(AtomicUsize::new(0));
    let bh_s = Arc::clone(&bad_hits);
    let (st_echo, cs_echo) = (secret_tok.clone(), custom_sec.clone());
    let srv_400 = MockHttpServer::start(move |_| {
        bh_s.fetch_add(1, Ordering::SeqCst);
        MockResp::status(400, format!("bad schema token={st_echo} hdr={cs_echo}"))
    });
    let mut cfg400 = base_http_cfg(srv_400.url("/bad"));
    cfg400.auth_mode = HttpSinkAuthMode::Bearer;
    cfg400.token = Some(RedactedString::new(secret_tok.clone()));
    cfg400.headers.insert("X-Secret".into(), RedactedString::new(custom_sec.clone()));
    cfg400.max_retries = 5;
    let mut sink400 = HttpBulkSink::from_config(&cfg400, &tbl, &[], 1).unwrap();
    sink400.begin_epoch("lbl_400", 1, WriteMode::Append).unwrap();
    sink400.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok400 = sink400.prepare_epoch("lbl_400", 1).unwrap();
    let err = sink400.commit_epoch(&tok400).unwrap_err();
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1, "HTTP 400 must fail fast with zero retries");
    assert!(!is_transient_error(&err), "HTTP 400 must be classified non-transient");
    let msg = err.to_string();
    assert!(msg.contains("HTTP 400"));
    assert!(!msg.contains(&secret_tok), "bearer token leaked in error: {msg}");
    assert!(!msg.contains(&custom_sec), "custom header secret leaked in error: {msg}");
    assert!(msg.contains("***"), "expected redacted marker in error: {msg}");
}

// ---------------------------------------------------------------------------
// 5. Full 5-Term Iron Ledger Conservation via `commit_changelog_epoch`
// ---------------------------------------------------------------------------

#[test]
fn full_five_term_iron_ledger_conservation_append_and_cdc_ordered_stream() {
    let delivered_lines: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let del_s = Arc::clone(&delivered_lines);
    let srv = MockHttpServer::start(move |req| {
        let txt = std::str::from_utf8(&req.body).expect("utf8");
        let mut guard = del_s.lock().unwrap();
        if txt.starts_with('[') {
            let arr: Vec<Value> = serde_json::from_str(txt).expect("json array");
            guard.extend(arr);
        } else {
            for line in txt.lines() {
                guard.push(serde_json::from_str(line).expect("cdc json line"));
            }
        }
        MockResp::ok("ok")
    });

    let tbl = TableId::new("public", "ledger_orders");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
    ]));
    let spec = TableSpec::new(tbl.clone(), Arc::clone(&schema), vec!["id".into()]);

    // Scenario A: CDC JSON with dirty DLQ rows (2), zero-weight (1), weight=+2 synthesis (+1), +1 upserts (3), -1 deletes (2)
    // source_rows = 8, synthesized_rows = 1 -> LHS = 9
    // sink_committed_rows = 2 + 3 + 2 = 7, filtered_rows = 1, aux_dlq_rows = 2 -> WAIT:
    // Let's make 9 input rows: 2 DLQ, 1 zero-weight, 1 w=+2 (2 out, +1 synth), 3 w=+1 (3 out), 2 w=-1 (2 out) => 9 + 1 == 7 + 1 + 2!
    let mut cfg = base_http_cfg(srv.url("/cdc"));
    cfg.body_format = HttpSinkBodyFormat::CdcJson;
    cfg.max_batch_rows = 3;
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &["id".into()], 9).unwrap();
    sink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();
    sink.apply_plan(&tbl, &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
        field: Field::new("extra", DataType::Utf8View, true),
    }])).unwrap();
    assert!(sink.inspect_table(&tbl).unwrap().is_some());

    let rb = sample_batch(
        &[1, 2, 3, 4, 5, 6, 7, 8, 9],
        &[Some("d1"), Some("d2"), Some("z0"), Some("w2"), Some("u1"), Some("u2"), Some("u3"), Some("del1"), Some("del2")],
        &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0],
    );
    // dlq_mask: 1=dirty for rows 0, 1; 0=clean for rows 2..9
    let dlq_mask = BooleanBuffer::from(vec![true, true, false, false, false, false, false, false, false]);
    let weights = ScalarBuffer::from(vec![1i32, 1, 0, 2, 1, 1, 1, -1, -1]);
    let row_kinds = ScalarBuffer::from(vec![
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
        RowKind::Delete as u8,
        RowKind::Delete as u8,
    ]);
    let env = FrameEnvelope::new_data(9, 1, 0, 1, 12345, 1, 9);
    let db = DeltaBatch::try_new(env, rb, Some(dlq_mask), Some(weights)).unwrap();
    let cb = ChangelogBatch::from_deltaring(db).with_row_kinds(row_kinds);

    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 9, ..Default::default() };
    let mut store = MemorySyncCheckpointStore::default();
    let runner_cfg = SyncRunnerConfig {
        pipeline_id: 9,
        table_ord: 1,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };

    let (ledger, dlq_batches) = commit_changelog_epoch(
        &[cb],
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
        &runner_cfg,
    )
    .expect("commit cdc epoch");

    ledger.verify_conservation().expect("5-term iron ledger conservation");
    assert_eq!(ledger.source_rows, 9);
    assert_eq!(ledger.synthesized_rows, 1);
    assert_eq!(ledger.sink_committed_rows, 7);
    assert_eq!(ledger.filtered_rows, 1);
    assert_eq!(ledger.aux_dlq_rows, 2);
    assert_eq!(dlq_batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

    let delivered = delivered_lines.lock().unwrap();
    assert_eq!(delivered.len() as u64, ledger.sink_committed_rows);
    let upserts = delivered.iter().filter(|v| v["op"] == "u").count();
    let deletes = delivered.iter().filter(|v| v["op"] == "d").count();
    assert_eq!(upserts, 5);
    assert_eq!(deletes, 2);
    for ev in delivered.iter() {
        // Verify internal lowering column `__op` is NEVER leaked into JSON payload
        if let Some(obj) = ev["after"].as_object().or_else(|| ev["before"].as_object()) {
            assert!(!obj.contains_key(ORDERED_OP_COLUMN));
        }
    }
}

// ---------------------------------------------------------------------------
// 6. Real `rustls` HTTPS + Keep-Alive + Live Doctor (`HEAD` -> `405` `OPTIONS` + Scrubbing)
// ---------------------------------------------------------------------------

#[test]
fn real_rustls_tls_delivery_and_live_doctor_head_options_fallback_and_scrubbing() {
    let dir = ScopedTempDir::new("wave_c_http_sink_tls");
    let cert_ok = make_self_signed(&dir, "ca_ok", &["localhost"]);
    let cert_wrong = make_self_signed(&dir, "ca_wrong", &["other.example"]);

    let api_key = ephemeral_secret("tls_api_key");
    let custom_tok = ephemeral_secret("tls_custom_hdr");
    let hmac_sec = ephemeral_secret("tls_hmac");
    let expected_hmac_empty = sign_hmac_sha256_header(hmac_sec.as_bytes(), b"");

    let seen_methods: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let (sm_s, ak_s, ct_s, hm_s) = (
        Arc::clone(&seen_methods),
        api_key.clone(),
        custom_tok.clone(),
        expected_hmac_empty.clone(),
    );

    let https = MockHttpsServer::start(Arc::clone(&cert_ok.server_cfg), move |req| {
        sm_s.lock().unwrap().push((req.method.clone(), req.path.clone()));
        match (req.method.as_str(), req.path.as_str()) {
            ("POST", "/ingest") => {
                assert_eq!(req.headers.get("x-api-key").map(String::as_str), Some(ak_s.as_str()));
                assert_eq!(req.headers.get("x-custom-secret").map(String::as_str), Some(ct_s.as_str()));
                MockResp::ok("ok")
            }
            ("HEAD", "/health-head-ok") => {
                assert_eq!(req.headers.get("x-api-key").map(String::as_str), Some(ak_s.as_str()));
                MockResp::status(204, "")
            }
            ("HEAD", "/health-405-fallback") => MockResp::status(405, "method not allowed"),
            ("OPTIONS", "/health-405-fallback") => {
                assert_eq!(req.headers.get("x-deltaring-signature").map(String::as_str), Some(hm_s.as_str()));
                assert_eq!(req.headers.get("x-custom-secret").map(String::as_str), Some(ct_s.as_str()));
                MockResp::status(200, "Allow: POST, OPTIONS")
            }
            ("HEAD", "/health-unauth") => MockResp::status(405, ""),
            ("OPTIONS", "/health-unauth") => {
                MockResp::status(401, format!("rejected key={ak_s} custom={ct_s}"))
            }
            ("HEAD", "/health-post-only") | ("OPTIONS", "/health-post-only") => {
                MockResp::status(405, "POST only")
            }
            _ => MockResp::status(404, "not found"),
        }
    });

    // (a) Real HTTPS bulk delivery across 4 chunks with VerifyFull custom CA + Keep-Alive reuse
    let mut cfg = base_http_cfg(https.url("/ingest"));
    cfg.auth_mode = HttpSinkAuthMode::ApiKey;
    cfg.api_key = Some(RedactedString::new(api_key.clone()));
    cfg.headers.insert("X-Custom-Secret".into(), RedactedString::new(custom_tok.clone()));
    cfg.max_batch_rows = 1;
    cfg.parallel_workers = 1; // sequential to assert Keep-Alive connection reuse over single TLS conn
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path.clone()),
        ..Default::default()
    });
    let tbl = TableId::new("public", "tls_events");
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &[], 1).unwrap();
    let batch = sample_batch(&[1, 2, 3, 4], &[Some("a"), Some("b"), Some("c"), Some("d")], &[1.0; 4]);
    sink.begin_epoch("tls_ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("tls_ep1", 1).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 4);
    assert_eq!(https.handled_reqs.load(Ordering::SeqCst), 4);
    assert_eq!(https.accepted_conns.load(Ordering::SeqCst), 1, "pooled ureq Keep-Alive must reuse TLS socket");

    // (b) Live Doctor: HEAD 204 PASS over HTTPS custom CA
    cfg.health_url = Some(https.url("/health-head-ok"));
    let mut checks = Vec::new();
    check_http_sink(&cfg, &mut checks, &|s| s);
    assert!(checks.iter().all(|c| c.status == DoctorStatus::Pass), "expected all pass: {checks:?}");

    // (c) Live Doctor: HEAD 405 -> OPTIONS 200 fallback with HMAC-SHA256 + custom header verified
    let mut cfg_405 = base_http_cfg(https.url("/ingest"));
    cfg_405.health_url = Some(https.url("/health-405-fallback"));
    cfg_405.auth_mode = HttpSinkAuthMode::HmacSha256;
    cfg_405.hmac_secret = Some(RedactedString::new(hmac_sec.clone()));
    cfg_405.headers.insert("X-Custom-Secret".into(), RedactedString::new(custom_tok.clone()));
    cfg_405.tls = cfg.tls.clone();
    let mut checks_405 = Vec::new();
    check_http_sink(&cfg_405, &mut checks_405, &|s| s);
    let ep_chk = checks_405.iter().find(|c| c.name == "sink.http.endpoint").unwrap();
    assert_eq!(ep_chk.status, DoctorStatus::Pass, "405 HEAD->OPTIONS must pass: {ep_chk:?}");
    assert!(ep_chk.detail.contains("OPTIONS"));
    for c in &checks_405 {
        assert!(!c.detail.contains(&hmac_sec));
        assert!(!c.detail.contains(&custom_tok));
    }

    // (d) Live Doctor: 401 unauthorized MUST fail AND scrub echoed secrets even with identity caller scrubber
    let mut cfg_unauth = cfg.clone();
    cfg_unauth.health_url = Some(https.url("/health-unauth"));
    let mut checks_unauth = Vec::new();
    check_http_sink(&cfg_unauth, &mut checks_unauth, &|s| s);
    let unauth_chk = checks_unauth.iter().find(|c| c.name == "sink.http.endpoint").unwrap();
    assert_eq!(unauth_chk.status, DoctorStatus::Fail);
    assert!(!unauth_chk.detail.contains(&api_key), "api_key leaked in doctor: {}", unauth_chk.detail);
    assert!(!unauth_chk.detail.contains(&custom_tok), "custom header leaked in doctor: {}", unauth_chk.detail);
    assert!(unauth_chk.detail.contains("***"), "expected redacted marker in doctor: {}", unauth_chk.detail);

    // (d2) Live Doctor: POST-only webhook returning 405 on both HEAD & OPTIONS produces Warn (TLS succeeded)
    let mut cfg_post_only = cfg.clone();
    cfg_post_only.health_url = Some(https.url("/health-post-only"));
    cfg_post_only.idempotency_header = None;
    cfg_post_only.require_exact_once = true;
    let mut checks_po = Vec::new();
    check_http_sink(&cfg_post_only, &mut checks_po, &|s| s);
    let po_ep = checks_po.iter().find(|c| c.name == "sink.http.endpoint").unwrap();
    assert_eq!(po_ep.status, DoctorStatus::Warn);
    let po_id = checks_po.iter().find(|c| c.name == "sink.http.idempotency").unwrap();
    assert_eq!(po_id.status, DoctorStatus::Fail);

    // (e) Untrusted CA MUST fail closed in both live doctor and sink commit (fast, no retry storm)
    let mut cfg_bad_ca = cfg.clone();
    cfg_bad_ca.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_wrong.ca_path.clone()),
        ..Default::default()
    });
    let mut checks_bad_ca = Vec::new();
    check_http_sink(&cfg_bad_ca, &mut checks_bad_ca, &|s| s);
    let ca_chk = checks_bad_ca.iter().find(|c| c.name == "sink.http.endpoint").unwrap();
    assert_eq!(ca_chk.status, DoctorStatus::Fail);

    let mut bad_sink = HttpBulkSink::from_config(&cfg_bad_ca, &tbl, &[], 1).unwrap();
    bad_sink.begin_epoch("tls_bad_ca", 1, WriteMode::Append).unwrap();
    bad_sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let bad_tok = bad_sink.prepare_epoch("tls_bad_ca", 1).unwrap();
    let t_bad = Instant::now();
    let bad_err = bad_sink.commit_epoch(&bad_tok).unwrap_err();
    assert!(t_bad.elapsed() < Duration::from_secs(2), "TLS cert rejection should fail fast");
    assert!(!bad_err.to_string().contains(&api_key));

    // Verify HEAD -> OPTIONS sequence was genuinely observed on the TLS server
    let methods = seen_methods.lock().unwrap();
    assert!(methods.contains(&("HEAD".into(), "/health-405-fallback".into())));
    assert!(methods.contains(&("OPTIONS".into(), "/health-405-fallback".into())));
}

#[test]
fn ordered_changelog_with_op_column_and_non_cdc_rejection() {
    let srv = MockHttpServer::start(|_| MockResp::ok("ok"));
    let tbl = TableId::new("public", "items");
    let batch = sample_batch(&[1, 2], &[Some("x"), Some("y")], &[1.0, 2.0]);

    // Non-CDC sink rejects Upsert / DeleteByKey / OrderedChangelog cleanly
    let cfg_arr = base_http_cfg(srv.url("/arr"));
    let mut sink = HttpBulkSink::from_config(&cfg_arr, &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    assert!(sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).is_err());
    assert!(sink.write_op(SinkWriteOp::DeleteByKey(&batch)).is_err());

    // Direct OrderedChangelog with __op column (0=upsert, 1=delete) omits __op from output JSON
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![101, 102])),
            Arc::new(UInt8Array::from(vec![0u8, 1u8])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2);
    let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap());
    let mut enc = HttpChunkEncoder::new(HttpSinkBodyFormat::CdcJson, "public.items", 10, 4096, None);
    enc.encode_ordered_changelog(&cb).unwrap();
    let chunks = enc.finish();
    assert_eq!(chunks.len(), 1);
    let lines: Vec<Value> = std::str::from_utf8(&chunks[0].body)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["op"], "u");
    assert_eq!(lines[0]["after"]["id"], 101);
    assert!(lines[0]["after"].get(ORDERED_OP_COLUMN).is_none());
    assert_eq!(lines[1]["op"], "d");
    assert_eq!(lines[1]["before"]["id"], 102);
    assert!(lines[1]["before"].get(ORDERED_OP_COLUMN).is_none());
}

#[test]
fn basic_auth_base64_scrubbed_and_retry_exhaustion_is_transient() {
    let pw = ephemeral_secret("basic_echo_pw");
    let b64 = deltaring_connectors::auth_crypto::base64_encode(format!("admin:{pw}").as_bytes());
    let b64_s = b64.clone();
    let pw_s = pw.clone();
    let hits_401 = Arc::new(AtomicUsize::new(0));
    let h401 = Arc::clone(&hits_401);
    let srv_401 = MockHttpServer::start(move |_| {
        h401.fetch_add(1, Ordering::SeqCst);
        MockResp::status(401, format!("invalid Authorization: Basic {b64_s} raw={pw_s}"))
    });

    let tbl = TableId::new("public", "sec");
    let batch = sample_batch(&[1], &[Some("x")], &[1.0]);
    let mut cfg = base_http_cfg(srv_401.url("/auth"));
    cfg.auth_mode = HttpSinkAuthMode::Basic;
    cfg.user = Some("admin".into());
    cfg.password = Some(RedactedString::new(pw.clone()));
    let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &[], 1).unwrap();
    sink.begin_epoch("e_401", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("e_401", 1).unwrap();
    let err = sink.commit_epoch(&tok).unwrap_err();
    assert_eq!(hits_401.load(Ordering::SeqCst), 1, "HTTP 401 must fail fast with zero retries");
    assert!(!is_transient_error(&err));
    let msg = err.to_string();
    assert!(!msg.contains(&pw), "raw Basic password leaked: {msg}");
    assert!(!msg.contains(&b64), "base64 Basic credential leaked: {msg}");

    // Persistent 503 retries max_retries times and returns a transient Transport error
    let hits_503 = Arc::new(AtomicUsize::new(0));
    let h503 = Arc::clone(&hits_503);
    let srv_503 = MockHttpServer::start(move |_| {
        h503.fetch_add(1, Ordering::SeqCst);
        MockResp::status(503, "overloaded").with_header("Retry-After", "0")
    });
    let mut cfg503 = base_http_cfg(srv_503.url("/busy"));
    cfg503.max_retries = 2;
    let mut sink503 = HttpBulkSink::from_config(&cfg503, &tbl, &[], 1).unwrap();
    sink503.begin_epoch("e_503", 1, WriteMode::Append).unwrap();
    sink503.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok503 = sink503.prepare_epoch("e_503", 1).unwrap();
    let err503 = sink503.commit_epoch(&tok503).unwrap_err();
    assert_eq!(hits_503.load(Ordering::SeqCst), 3, "1 initial + 2 retries = 3 attempts");
    assert!(matches!(err503, ConnectorError::Transport(_)));
    assert!(is_transient_error(&err503), "exhausted 503 must classify as transient");
}


#[test]
fn p1_http_sink_partial_chunk_retry_skips_delivered_chunks_and_rejects_overwrite_and_zero_weight() {
    // 1. Partial-chunk retry (both sequential & parallel) skips already-2xx chunks!
    let seen_chunks = Arc::new(Mutex::new(Vec::<String>::new()));
    let sc = Arc::clone(&seen_chunks);
    let fail_chunk1_once = Arc::new(AtomicBool::new(true));
    let fc1 = Arc::clone(&fail_chunk1_once);
    let srv = MockHttpServer::start(move |req| {
        let key = req.headers.get("idempotency-key").cloned().unwrap_or_default();
        sc.lock().unwrap().push(key.clone());
        if key.ends_with(":1") && fc1.swap(false, Ordering::SeqCst) {
            return MockResp::status(503, "transient chunk 1 fail").with_header("Retry-After", "0");
        }
        MockResp::ok("ok")
    });

    let tbl = TableId::new("public", "events");
    let batch = sample_batch(&[1, 2, 3], &[Some("a"), Some("b"), Some("c")], &[1.0, 2.0, 3.0]);
    for workers in [1usize, 2usize] {
        seen_chunks.lock().unwrap().clear();
        fail_chunk1_once.store(true, Ordering::SeqCst);
        let mut cfg = base_http_cfg(srv.url("/ingest"));
        cfg.max_batch_rows = 1;
        cfg.parallel_workers = workers;
        cfg.max_retries = 0; // force commit_epoch to return Err on chunk 1 so we exercise retry!
        let mut sink = HttpBulkSink::from_config(&cfg, &tbl, &[], 1).unwrap();
        let lbl = format!("ep_w{workers}");
        sink.begin_epoch(&lbl, 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
        let tok = sink.prepare_epoch(&lbl, 1).unwrap();
        assert!(sink.commit_epoch(&tok).is_err(), "first commit fails on chunk 1");
        let rec = sink.commit_epoch(&tok).unwrap();
        assert_eq!(rec.physical_rows_written, 3);
        let log = seen_chunks.lock().unwrap().clone();
        assert_eq!(
            log.iter().filter(|k| k.ends_with(":0")).count(),
            1,
            "chunk 0 already succeeded and must NOT be re-sent on retry (workers={workers}): {log:?}"
        );
        assert_eq!(
            log.iter().filter(|k| k.ends_with(":2")).count(),
            1,
            "chunk 2 must be sent exactly once (workers={workers}): {log:?}"
        );
    }

    // 2. WriteMode::OverwriteTable is explicitly rejected
    let cfg_ow = base_http_cfg(srv.url("/ingest"));
    let mut sink_ow = HttpBulkSink::from_config(&cfg_ow, &tbl, &[], 1).unwrap();
    assert!(sink_ow.begin_epoch("e_ow", 1, WriteMode::OverwriteTable).is_err());

    // 3. OrderedChangelog __op arm skips rows with z_weight == 0
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(UInt8Array::from(vec![0u8, 1u8, 0u8])),
        ],
    )
    .unwrap();
    let zw = ScalarBuffer::from(vec![1i32, 0, -1]);
    let db = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), rb, None, Some(zw)).unwrap();
    let cb = ChangelogBatch::from_deltaring(db);
    let mut enc = HttpChunkEncoder::new(HttpSinkBodyFormat::CdcJson, "public.t", 10, 4096, None);
    enc.encode_ordered_changelog(&cb).unwrap();
    let chunks = enc.finish();
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].row_count, 2, "z_weight == 0 row must be skipped in __op arm");

    // 4. URL query token & userinfo credentials scrubbed from transport error messages
    let dead_port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let query_tok = ephemeral_secret("qtok");
    let mut cfg_url = base_http_cfg(format!("http://127.0.0.1:{dead_port}/ingest?token={query_tok}"));
    cfg_url.max_retries = 0;
    cfg_url.connect_timeout_ms = 200;
    cfg_url.io_timeout_ms = 200;
    let mut sink_url = HttpBulkSink::from_config(&cfg_url, &tbl, &[], 1).unwrap();
    sink_url.begin_epoch("e_url", 1, WriteMode::Append).unwrap();
    sink_url.write_op(SinkWriteOp::Append(&batch.slice(0, 1))).unwrap();
    let tok_u = sink_url.prepare_epoch("e_url", 1).unwrap();
    let err_u = sink_url.commit_epoch(&tok_u).unwrap_err().to_string();
    assert!(!err_u.contains(&query_tok), "URL query token leaked in transport error: {err_u}");
}

#[test]
fn r1_wavec_http_sink_p1_secret_scrubbing_before_truncation() {
    // 1. >600B Bearer token (e.g. RS256 JWT) echoed at byte 0 + 40B API key straddling byte 512
    let long_bearer = format!("{}.{}", ephemeral_secret("jwt_hdr"), "S".repeat(580));
    assert!(long_bearer.len() > 600);
    let straddle_key = format!("{}_{}", ephemeral_secret("api_key"), "Z9Y8X7W6V5U4T3");
    let lb_bg = long_bearer.clone();
    let sk_bg = straddle_key.clone();

    let srv = MockHttpServer::start(move |req| {
        if req.path == "/long-bearer" {
            return MockResp::status(401, format!("unauthorized\ntoken={lb_bg}\nextra"));
        }
        if req.path == "/straddle-key" {
            let pad = "A".repeat(502);
            return MockResp::status(500, format!("{pad} key={sk_bg} trailing"));
        }
        MockResp::ok("ok")
    });

    let tbl = TableId::new("public", "events");
    let batch = sample_batch(&[1], &[Some("a")], &[1.0]);

    // Case A: >600B Bearer token in commit_epoch (401) AND check_http_sink doctor
    let mut cfg_b = base_http_cfg(srv.url("/long-bearer"));
    cfg_b.auth_mode = HttpSinkAuthMode::Bearer;
    cfg_b.token = Some(RedactedString::new(long_bearer.clone()));
    cfg_b.max_retries = 0;
    let mut sink_b = HttpBulkSink::from_config(&cfg_b, &tbl, &[], 1).unwrap();
    sink_b.begin_epoch("ep_lb", 1, WriteMode::Append).unwrap();
    sink_b.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_b = sink_b.prepare_epoch("ep_lb", 1).unwrap();
    let err_b = sink_b.commit_epoch(&tok_b).unwrap_err().to_string();
    assert!(err_b.contains("***REDACTED***"), "long bearer must be redacted: {err_b}");
    assert!(!err_b.contains(&long_bearer[..20]), "long bearer prefix leaked: {err_b}");
    assert!(!err_b.contains(&long_bearer[long_bearer.len() - 20..]), "long bearer suffix leaked: {err_b}");

    // Doctor on 401/500 with OPTIONS fallback (HEAD has no body, so return 405 on HEAD? No, doctor uses HEAD, wait:
    // test doctor with 405 on HEAD -> OPTIONS returning 401/500 body echoing both secrets!)
    let lb_bg2 = long_bearer.clone();
    let sk_bg2 = straddle_key.clone();
    let doc_srv = MockHttpServer::start(move |req| {
        if req.method == "HEAD" {
            return MockResp::status(405, "");
        }
        if req.path == "/doc-bearer" {
            return MockResp::status(401, format!("denied\n{lb_bg2}\nend"));
        }
        let pad = "B".repeat(502);
        MockResp::status(500, format!("{pad} {sk_bg2} after"))
    });
    let mut cfg_db = base_http_cfg(doc_srv.url("/doc-bearer"));
    cfg_db.auth_mode = HttpSinkAuthMode::Bearer;
    cfg_db.token = Some(RedactedString::new(long_bearer.clone()));
    let mut checks = Vec::new();
    check_http_sink(&cfg_db, &mut checks, &|s| s);
    let ep_chk = checks.iter().find(|c| c.name == "sink.http.endpoint").expect("endpoint check");
    assert_eq!(ep_chk.status, DoctorStatus::Fail);
    assert!(ep_chk.detail.contains("***REDACTED***"), "doctor must redact >600B bearer: {}", ep_chk.detail);
    assert!(!ep_chk.detail.contains(&long_bearer[..20]), "doctor leaked >600B bearer prefix: {}", ep_chk.detail);

    // Case B: API key straddling byte 512 in commit_epoch (500) AND check_http_sink doctor
    let mut cfg_k = base_http_cfg(srv.url("/straddle-key"));
    cfg_k.auth_mode = HttpSinkAuthMode::ApiKey;
    cfg_k.api_key_header = "X-Api-Key".into();
    cfg_k.api_key = Some(RedactedString::new(straddle_key.clone()));
    cfg_k.max_retries = 0;
    let mut sink_k = HttpBulkSink::from_config(&cfg_k, &tbl, &[], 1).unwrap();
    sink_k.begin_epoch("ep_sk", 1, WriteMode::Append).unwrap();
    sink_k.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_k = sink_k.prepare_epoch("ep_sk", 1).unwrap();
    let err_k = sink_k.commit_epoch(&tok_k).unwrap_err().to_string();
    assert!(err_k.contains("***REDACTED***"), "straddling key must be redacted: {err_k}");
    assert!(!err_k.contains(&straddle_key[..10]), "straddling key prefix leaked: {err_k}");
    assert!(!err_k.contains(&straddle_key[straddle_key.len() - 10..]), "straddling key suffix leaked: {err_k}");

    let mut cfg_dk = base_http_cfg(doc_srv.url("/doc-key"));
    cfg_dk.auth_mode = HttpSinkAuthMode::ApiKey;
    cfg_dk.api_key_header = "X-Api-Key".into();
    cfg_dk.api_key = Some(RedactedString::new(straddle_key.clone()));
    let mut checks_k = Vec::new();
    check_http_sink(&cfg_dk, &mut checks_k, &|s| s);
    let ep_chk_k = checks_k.iter().find(|c| c.name == "sink.http.endpoint").expect("endpoint check");
    assert_eq!(ep_chk_k.status, DoctorStatus::Fail);
    assert!(ep_chk_k.detail.contains("***REDACTED***"), "doctor must redact straddling key: {}", ep_chk_k.detail);
    assert!(!ep_chk_k.detail.contains(&straddle_key[..10]), "doctor leaked straddling key prefix: {}", ep_chk_k.detail);
}
