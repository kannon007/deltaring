#![cfg(feature = "cloud_dw")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    Int8Array, RecordBatch, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use deltaring_connector::{
    with_logical_type, BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig,
    BigQuerySourceConfig, BigQueryWriteStrategy, ChangelogBatch, ColumnEvolution, CommitGuarantee,
    DoctorStatus, LogicalType, MemorySyncCheckpointStore, NamespaceFilter, ReadMode,
    RedactedString, RowKind, SinkConfig, SinkSchemaAdmin, SinkWriteOp, SourceMetadata,
    SplitEnumerator, SplitReader, SyncRunnerConfig, TableId, TableSchemaPlan,
    TransactionalTableSink, WriteMode, run_table_snapshot_sync,
};
use deltaring_connectors::auth_jwt::base64url_decode;
use deltaring_connectors::bigquery::{
    arrow_schema_to_bq_fields, arrow_type_to_bq_type, bq_schema_to_arrow_schema,
    check_bigquery_sink, check_bigquery_source, decode_bq_rows_to_delta_batch, parse_bq_timestamp,
    probe_bigquery_client, BigQueryClient, BigQuerySink, BigQuerySource, BqFieldSpec,
    BQ_STAGING_OP_COLUMN,
};
use deltaring_connectors::open_sink_as_batch_source;
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rand_core::OsRng;
use rsa::pkcs1v15::{Signature, VerifyingKey};
use rsa::pkcs8::EncodePrivateKey;
use rsa::signature::Verifier;
use rsa::{RsaPrivateKey, RsaPublicKey};
use serde_json::{json, Value};
use sha2::Sha256;

#[derive(Clone, Debug)]
struct RecordedReq {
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
        Self { status, headers: vec![("Content-Type".into(), "application/json".into())], body: serde_json::to_vec(val).unwrap() }
    }
    fn with_header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.into(), v.into()));
        self
    }
}

struct MockHttpServer {
    base_url: String,
    reqs: Arc<Mutex<Vec<RecordedReq>>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&RecordedReq) -> MockResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock http");
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let reqs = Arc::new(Mutex::new(Vec::new()));
        let reqs_bg = Arc::clone(&reqs);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handler = Arc::new(handler);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_http_request(&mut stream) {
                            let resp = handler(&req);
                            reqs_bg.lock().unwrap().push(req);
                            write_http_response(&mut stream, &resp);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self { base_url: format!("http://{addr}"), reqs, stop, handle: Some(handle) }
    }

    fn requests(&self) -> Vec<RecordedReq> {
        self.reqs.lock().unwrap().clone()
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.base_url.trim_start_matches("http://"));
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_request(stream: &mut TcpStream) -> Option<RecordedReq> {
    let mut reader = BufReader::new(stream);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).ok()? == 0 {
        return None;
    }
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    let mut content_len = 0usize;
    let mut chunked = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if kl == "content-length" {
                content_len = val.parse().unwrap_or(0);
            } else if kl == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
                chunked = true;
            }
            headers.insert(kl, val);
        }
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            let mut sz_line = String::new();
            reader.read_line(&mut sz_line).ok()?;
            let sz = usize::from_str_radix(sz_line.trim(), 16).ok()?;
            if sz == 0 {
                let mut trail = String::new();
                let _ = reader.read_line(&mut trail);
                break;
            }
            let start = body.len();
            body.resize(start + sz, 0);
            reader.read_exact(&mut body[start..]).ok()?;
            let mut crlf = [0u8; 2];
            let _ = reader.read_exact(&mut crlf);
        }
    } else if content_len > 0 {
        body.resize(content_len, 0);
        reader.read_exact(&mut body).ok()?;
    }
    Some(RecordedReq { method, path, headers, body })
}

fn write_http_response(stream: &mut TcpStream, resp: &MockResp) {
    let reason = match resp.status {
        200 => "OK", 201 => "Created", 204 => "No Content", 308 => "Resume Incomplete",
        401 => "Unauthorized", 403 => "Forbidden", 404 => "Not Found", 409 => "Conflict",
        _ => "Error",
    };
    let mut hdr = format!("HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n", resp.status, resp.body.len());
    for (k, v) in &resp.headers {
        hdr.push_str(&format!("{k}: {v}\r\n"));
    }
    hdr.push_str("\r\n");
    let _ = stream.write_all(hdr.as_bytes());
    let _ = stream.write_all(&resp.body);
    let _ = stream.flush();
}

fn form_decode_value(body: &[u8], key: &str) -> Option<String> {
    let s = std::str::from_utf8(body).ok()?;
    for pair in s.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == key {
                return Some(percent_decode(v));
            }
        }
    }
    None
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(hex) = std::str::from_utf8(&b[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn extract_multipart_parts(body: &[u8], boundary: &str) -> (Value, Vec<u8>) {
    let delim = format!("--{boundary}").into_bytes();
    let mut pos = Vec::new();
    for i in 0..=body.len().saturating_sub(delim.len()) {
        if &body[i..i + delim.len()] == delim.as_slice() {
            pos.push(i);
        }
    }
    assert!(pos.len() >= 3, "multipart must contain 2 parts + closing boundary");
    let p1 = &body[pos[0] + delim.len()..pos[1]];
    let p2 = &body[pos[1] + delim.len()..pos[2]];
    let split_hdr = |part: &[u8]| -> Vec<u8> {
        let idx = part.windows(4).position(|w| w == b"\r\n\r\n").expect("part header separator");
        let raw = &part[idx + 4..];
        raw.strip_suffix(b"\r\n").unwrap_or(raw).to_vec()
    };
    let meta: Value = serde_json::from_slice(&split_hdr(p1)).expect("part1 JSON metadata");
    let payload = split_hdr(p2);
    (meta, payload)
}

fn read_parquet_batches(bytes: &[u8]) -> Vec<RecordBatch> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
        .expect("valid parquet bytes")
        .build()
        .expect("build parquet reader");
    reader.map(|b| b.expect("parquet batch")).collect()
}

fn make_bq_sink_cfg(base_url: &str) -> BigQuerySinkConfig {
    BigQuerySinkConfig {
        project_id: "proj-test".into(),
        dataset: "analytics".into(),
        table_name: Some("orders".into()),
        location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken,
        credentials_path: None,
        credentials_json: None,
        bearer_token: Some(RedactedString::new("ephem_bq_tok_1")),
        load_format: BigQueryLoadFormat::Parquet,
        write_strategy: BigQueryWriteStrategy::LoadJob,
        staging_expiration_secs: 3600,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        endpoint_override: Some(base_url.into()),
        connect_timeout_ms: 3000,
        io_timeout_ms: 5000,
        tls: None,
    }
}

fn make_bq_source_cfg(base_url: &str, table: &str) -> BigQuerySourceConfig {
    BigQuerySourceConfig {
        project_id: "proj-test".into(),
        dataset: "analytics".into(),
        table: table.into(),
        location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken,
        credentials_path: None,
        credentials_json: None,
        bearer_token: Some(RedactedString::new("ephem_bq_tok_1")),
        watermark_column: None,
        pk_columns: vec!["id".into()],
        page_rows: 2,
        split_rows: 3,
        endpoint_override: Some(base_url.into()),
        connect_timeout_ms: 3000,
        io_timeout_ms: 5000,
        tls: None,
    }
}

fn sample_orders_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
    ]))
}

fn sample_orders_batch(ids: &[i64], names: &[&str], amounts: &[f64]) -> RecordBatch {
    RecordBatch::try_new(
        sample_orders_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(names.to_vec())),
            Arc::new(Float64Array::from(amounts.to_vec())),
        ],
    )
    .unwrap()
}

#[test]
fn sa_rs256_jwt_exchange_401_refresh_and_gce_metadata_auth() {
    let priv_key = RsaPrivateKey::new(&mut OsRng, 1024).expect("ephemeral RSA keygen");
    let pub_key = RsaPublicKey::from(&priv_key);
    let pem = priv_key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap().to_string();

    let token_calls = Arc::new(AtomicUsize::new(0));
    let dataset_calls = Arc::new(AtomicUsize::new(0));
    let tc = Arc::clone(&token_calls);
    let dc = Arc::clone(&dataset_calls);
    let pk_verify = pub_key.clone();

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path == "/oauth2/token" {
            let grant = form_decode_value(&req.body, "grant_type").unwrap_or_default();
            assert_eq!(grant, "urn:ietf:params:oauth:grant-type:jwt-bearer");
            let jwt = form_decode_value(&req.body, "assertion").expect("jwt assertion");
            let parts: Vec<&str> = jwt.split('.').collect();
            assert_eq!(parts.len(), 3);
            let hdr: Value = serde_json::from_slice(&base64url_decode(parts[0]).unwrap()).unwrap();
            let claims: Value = serde_json::from_slice(&base64url_decode(parts[1]).unwrap()).unwrap();
            assert_eq!(hdr["alg"], "RS256");
            assert_eq!(hdr["kid"], "ephem-kid-7");
            assert_eq!(claims["iss"], "svc@proj-test.iam.gserviceaccount.com");
            assert_eq!(claims["scope"], "https://www.googleapis.com/auth/bigquery");
            let sig_bytes = base64url_decode(parts[2]).unwrap();
            let sig = Signature::try_from(sig_bytes.as_slice()).unwrap();
            VerifyingKey::<Sha256>::new(pk_verify.clone())
                .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &sig)
                .expect("RS256 signature must verify");
            let n = tc.fetch_add(1, Ordering::SeqCst) + 1;
            return MockResp::json(200, &json!({ "access_token": format!("sa-tok-{n}"), "expires_in": 3600 }));
        }
        if req.method == "GET" && req.path == "/gce/token" {
            assert_eq!(req.headers.get("metadata-flavor").map(String::as_str), Some("Google"));
            return MockResp::json(200, &json!({ "access_token": "gce-tok-1", "expires_in": 1800 }));
        }
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics" {
            let auth = req.headers.get("authorization").map(String::as_str).unwrap_or("");
            if auth == "Bearer gce-tok-1" {
                return MockResp::json(200, &json!({ "location": "EU" }));
            }
            let call = dc.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                assert_eq!(auth, "Bearer sa-tok-1");
                return MockResp::json(401, &json!({ "error": { "code": 401, "message": "expired" } }));
            }
            assert_eq!(auth, "Bearer sa-tok-2");
            return MockResp::json(200, &json!({ "location": "US" }));
        }
        MockResp::json(404, &json!({ "error": "unexpected" }))
    });

    let sa_json = json!({
        "client_email": "svc@proj-test.iam.gserviceaccount.com",
        "private_key": pem,
        "private_key_id": "ephem-kid-7",
        "token_uri": format!("{}/oauth2/token", srv.base_url),
    });
    let mut cfg = make_bq_sink_cfg(&srv.base_url);
    cfg.auth_mode = BigQueryAuthMode::ServiceAccount;
    cfg.credentials_json = Some(RedactedString::new(sa_json.to_string()));
    cfg.bearer_token = None;

    let client = BigQueryClient::from_sink_config(&cfg).expect("SA client");
    // First dataset call gets 401 on sa-tok-1, invalidates cache, refreshes sa-tok-2, and succeeds!
    let ds = client.get_dataset("analytics").expect("get_dataset after 401 refresh").unwrap();
    assert_eq!(ds.location.as_deref(), Some("US"));
    assert_eq!(token_calls.load(Ordering::SeqCst), 2, "must exchange initial + refreshed token");
    // Subsequent call uses cached sa-tok-2 without re-minting JWT
    let _ = client.get_dataset("analytics").expect("cached token call");
    assert_eq!(token_calls.load(Ordering::SeqCst), 2, "token must be served from 60s skew cache");

    // GCE metadata auth mode with injectable metadata URL override
    let mut gce_cfg = make_bq_sink_cfg(&srv.base_url);
    gce_cfg.auth_mode = BigQueryAuthMode::GceMetadata;
    gce_cfg.bearer_token = None;
    let gce_client = BigQueryClient::from_sink_config(&gce_cfg)
        .expect("GCE client")
        .with_metadata_url(format!("{}/gce/token", srv.base_url));
    let ds2 = gce_client.get_dataset("analytics").expect("gce get_dataset").unwrap();
    assert_eq!(ds2.location.as_deref(), Some("EU"));
}

#[test]
fn types_bidirectional_mapping_and_dlq_row_isolation() {
    assert_eq!(arrow_type_to_bq_type(&DataType::Int64), "INT64");
    assert_eq!(arrow_type_to_bq_type(&DataType::UInt64), "BIGNUMERIC");
    assert_eq!(arrow_type_to_bq_type(&DataType::Float64), "FLOAT64");
    assert_eq!(arrow_type_to_bq_type(&DataType::Boolean), "BOOL");
    assert_eq!(arrow_type_to_bq_type(&DataType::Utf8View), "STRING");
    assert_eq!(arrow_type_to_bq_type(&DataType::BinaryView), "BYTES");
    assert_eq!(arrow_type_to_bq_type(&DataType::Decimal128(38, 9)), "NUMERIC");
    assert_eq!(arrow_type_to_bq_type(&DataType::Decimal128(38, 12)), "BIGNUMERIC");
    assert_eq!(arrow_type_to_bq_type(&DataType::Date32), "DATE");
    assert_eq!(arrow_type_to_bq_type(&DataType::Time64(TimeUnit::Microsecond)), "TIME");
    assert_eq!(arrow_type_to_bq_type(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))), "TIMESTAMP");
    assert_eq!(arrow_type_to_bq_type(&DataType::Timestamp(TimeUnit::Microsecond, None)), "DATETIME");

    assert_eq!(parse_bq_timestamp("1.700000000123456E9", TimeUnit::Microsecond), Some(1_700_000_000_123_456));
    assert_eq!(parse_bq_timestamp("1700000000.5", TimeUnit::Microsecond), Some(1_700_000_000_500_000));

    let bq_fields = vec![
        BqFieldSpec { name: "i".into(), field_type: "INT64".into(), mode: Some("REQUIRED".into()), precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "f".into(), field_type: "FLOAT64".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "b".into(), field_type: "BOOL".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "s".into(), field_type: "STRING".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "bin".into(), field_type: "BYTES".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "num".into(), field_type: "NUMERIC".into(), mode: None, precision: Some("10".into()), scale: Some("2".into()), fields: vec![] },
        BqFieldSpec { name: "bignum".into(), field_type: "BIGNUMERIC".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "d".into(), field_type: "DATE".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "t".into(), field_type: "TIME".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "ts".into(), field_type: "TIMESTAMP".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "dt".into(), field_type: "DATETIME".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "js".into(), field_type: "JSON".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "st".into(), field_type: "STRUCT".into(), mode: None, precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "arr".into(), field_type: "STRING".into(), mode: Some("REPEATED".into()), precision: None, scale: None, fields: vec![] },
    ];
    let schema = bq_schema_to_arrow_schema(&bq_fields);
    assert_eq!(schema.field(5).data_type(), &DataType::Decimal128(10, 2));
    assert_eq!(schema.field(6).data_type(), &DataType::Utf8View);
    assert_eq!(schema.field(12).data_type(), &DataType::Utf8View);
    assert_eq!(schema.field(13).data_type(), &DataType::Utf8View);

    // Roundtrip Arrow -> BQ preserves JSON/BIGNUMERIC logical types
    let back = arrow_schema_to_bq_fields(&schema);
    assert_eq!(back[6].field_type, "BIGNUMERIC");
    assert_eq!(back[11].field_type, "JSON");

    // Row 0 valid across all 14 types; Row 1 has malformed INT64 -> isolated in 1-bit dlq_mask!
    let rows = vec![
        json!({ "f": [
            {"v": "42"}, {"v": "3.25"}, {"v": "true"}, {"v": "hello"}, {"v": "aGVsbG8="},
            {"v": "123.45"}, {"v": "9999999999999999999999999999999999999999.12"},
            {"v": "2026-01-15"}, {"v": "12:34:56.123456"}, {"v": "1.700000000123456E9"},
            {"v": "2026-01-15T12:34:56"}, {"v": "{\"k\":1}"},
            {"v": {"f": [{"v": "nested"}]}}, {"v": [{"v": "a"}, {"v": "b"}]}
        ]}),
        json!({ "f": [
            {"v": "NOT_AN_INT"}, {"v": "1.0"}, {"v": "false"}, {"v": "bad"}, {"v": "aGVsbG8="},
            {"v": "1.00"}, {"v": "1"}, {"v": "2026-01-15"}, {"v": "00:00:00"},
            {"v": "2026-01-15T00:00:00Z"}, {"v": "2026-01-15T00:00:00"}, {"v": "{}"},
            {"v": null}, {"v": null}
        ]}),
    ];
    let db = decode_bq_rows_to_delta_batch(&rows, &schema, 1, 7).expect("decode bq rows");
    assert_eq!(db.payload.num_rows(), 2);
    assert!(db.is_row_valid(0));
    assert!(!db.is_row_valid(1), "malformed row 1 must be isolated via 1-bit dlq_mask");
    assert_eq!(db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
    assert!(db.payload.column(2).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
    assert_eq!(db.payload.column(4).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), b"hello");
    assert_eq!(db.payload.column(5).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 12345);
    assert_eq!(db.payload.column(7).as_any().downcast_ref::<Date32Array>().unwrap().value(0), 20468);
    assert_eq!(db.payload.column(8).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), (12 * 3600 + 34 * 60 + 56) * 1_000_000 + 123_456);
    assert_eq!(db.payload.column(9).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), 1_700_000_000_123_456);
    assert_eq!(db.payload.column(12).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), r#"{"f":[{"v":"nested"}]}"#);
    assert_eq!(db.payload.column(13).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), r#"[{"v":"a"},{"v":"b"}]"#);
}

#[test]
fn sink_parquet_multipart_resumable_and_409_duplicate_poll_idempotency() {
    let uploaded_multipart = Arc::new(Mutex::new(Vec::<(Value, Vec<u8>)>::new()));
    let resumable_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
    let resumable_chunks = Arc::new(AtomicUsize::new(0));
    let seen_jobs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
    let poll_count = Arc::new(AtomicUsize::new(0));

    let um = Arc::clone(&uploaded_multipart);
    let rb = Arc::clone(&resumable_buf);
    let rc = Arc::clone(&resumable_chunks);
    let sj = Arc::clone(&seen_jobs);
    let pc = Arc::clone(&poll_count);

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path == "/upload/bigquery/v2/projects/proj-test/jobs?uploadType=multipart" {
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            let boundary = ct.split("boundary=").nth(1).expect("multipart boundary");
            let (meta, payload) = extract_multipart_parts(&req.body, boundary);
            let jid = meta.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let mut jobs = sj.lock().unwrap();
            if jobs.contains_key(&jid) {
                return MockResp::json(409, &json!({ "error": { "code": 409, "errors": [{"reason": "duplicate"}] } }));
            }
            um.lock().unwrap().push((meta.clone(), payload));
            let done = json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } });
            jobs.insert(jid.clone(), done.clone());
            // Return RUNNING first to also exercise poll_job_done!
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "RUNNING" } }));
        }
        if req.method == "POST" && req.path == "/upload/bigquery/v2/projects/proj-test/jobs?uploadType=resumable" {
            let meta: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = meta.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            rb.lock().unwrap().clear();
            let loc = format!("/upload/session/{jid}");
            return MockResp::json(200, &json!({})).with_header("Location", &loc);
        }
        if req.method == "PUT" && req.path.starts_with("/upload/session/") {
            let jid = req.path.trim_start_matches("/upload/session/").to_string();
            let range = req.headers.get("content-range").cloned().unwrap_or_default();
            rb.lock().unwrap().extend_from_slice(&req.body);
            rc.fetch_add(1, Ordering::SeqCst);
            // Parse "bytes start-end/total"
            let after = range.strip_prefix("bytes ").unwrap();
            let (span, tot_s) = after.split_once('/').unwrap();
            let (_, end_s) = span.split_once('-').unwrap();
            let end: usize = end_s.parse().unwrap();
            let tot: usize = tot_s.parse().unwrap();
            if end + 1 < tot {
                return MockResp::json(308, &json!({})).with_header("Range", &format!("bytes=0-{end}"));
            }
            let done = json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } });
            sj.lock().unwrap().insert(jid.clone(), done.clone());
            return MockResp::json(200, &done);
        }
        if req.method == "GET" && req.path.starts_with("/bigquery/v2/projects/proj-test/jobs/") {
            pc.fetch_add(1, Ordering::SeqCst);
            let jid = req.path.trim_start_matches("/bigquery/v2/projects/proj-test/jobs/").split('?').next().unwrap();
            if let Some(job) = sj.lock().unwrap().get(jid) {
                return MockResp::json(200, job);
            }
            return MockResp::json(404, &json!({}));
        }
        MockResp::json(404, &json!({ "unexpected": req.path }))
    });

    let cfg = make_bq_sink_cfg(&srv.base_url);
    let tid = TableId::with_catalog("proj-test", "analytics", "orders");
    let mut sink = BigQuerySink::from_config(&cfg, &tid, &[], 1).unwrap();
    let caps = TransactionalTableSink::capabilities(&sink);
    assert_eq!(caps.commit_guarantee, CommitGuarantee::IdempotentReplay);
    assert!(!caps.supports_upsert, "keyless sink must not advertise upsert");
    assert!(caps.supports_online_ddl);

    // 1. Multipart Parquet Load Job (WriteMode::Append)
    let b1 = sample_orders_batch(&[1, 2], &["alpha", "beta"], &[10.5, 20.25]);
    sink.begin_epoch("deltaring_p1_t0_e1", 1, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&b1)).unwrap(), 2);
    let tok1 = sink.prepare_epoch("deltaring_p1_t0_e1", 1).unwrap();
    let rec1 = sink.commit_epoch(&tok1).unwrap();
    assert_eq!(rec1.physical_rows_written, 2);
    assert!(!rec1.skipped_duplicate);
    assert!(poll_count.load(Ordering::SeqCst) >= 1, "RUNNING load job must be polled until DONE");

    // Verify uploaded Parquet bytes decode cleanly to exact rows
    let uploads = uploaded_multipart.lock().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].0.pointer("/configuration/load/writeDisposition").unwrap(), "WRITE_APPEND");
    assert_eq!(uploads[0].0.pointer("/configuration/load/sourceFormat").unwrap(), "PARQUET");
    let pq_batches = read_parquet_batches(&uploads[0].1);
    assert_eq!(pq_batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    drop(uploads);

    // 2. Duplicate 409 jobId replay -> idempotently polls GET /jobs/{jobId} and marks skipped_duplicate
    sink.begin_epoch("deltaring_p1_t0_e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok_dup = sink.prepare_epoch("deltaring_p1_t0_e1", 1).unwrap();
    let rec_dup = sink.commit_epoch(&tok_dup).unwrap();
    assert!(rec_dup.skipped_duplicate, "409 duplicate jobId must succeed idempotently with skipped_duplicate=true");
    assert_eq!(rec_dup.physical_rows_written, 0, "skipped duplicate must report 0 physical rows written");

    // 3. Multi-chunk Resumable Upload (308 Resume Incomplete -> 200 OK) with OverwriteTable (WRITE_TRUNCATE)
    // Build a >256 KiB incompressible Parquet payload (64-symbol base64-like alphabet -> ~6 bits/byte)
    // to exercise real 256 KiB chunk multiples!
    const ALPHA: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let big_ids: Vec<i64> = (0..220).collect();
    let big_names: Vec<String> = (0..220)
        .map(|i| {
            let mut s = String::with_capacity(2048);
            let mut x: u64 = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xfeed_face_cafe_beef;
            for _ in 0..2048 {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                s.push(ALPHA[((x >> 58) & 63) as usize] as char);
            }
            s
        })
        .collect();
    let big_amts: Vec<f64> = (0..220).map(|i| i as f64 * 1.5).collect();
    let big_batch = RecordBatch::try_new(
        sample_orders_schema(),
        vec![
            Arc::new(Int64Array::from(big_ids)),
            Arc::new(StringViewArray::from(big_names.iter().map(String::as_str).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(big_amts)),
        ],
    )
    .unwrap();
    let mut res_sink = BigQuerySink::from_config(&cfg, &tid, &[], 1)
        .unwrap()
        .with_multipart_limit(64)
        .with_resumable_chunk_bytes(256 * 1024);
    res_sink.begin_epoch("deltaring_p1_t0_e2", 2, WriteMode::OverwriteTable).unwrap();
    res_sink.write_op(SinkWriteOp::Append(&big_batch)).unwrap();
    let tok2 = res_sink.prepare_epoch("deltaring_p1_t0_e2", 2).unwrap();
    let rec2 = res_sink.commit_epoch(&tok2).unwrap();
    assert_eq!(rec2.physical_rows_written, 220);
    assert!(resumable_chunks.load(Ordering::SeqCst) >= 2, "resumable upload must exercise 308 multi-chunk PUT");
    let res_pq = read_parquet_batches(&resumable_buf.lock().unwrap());
    assert_eq!(res_pq.iter().map(RecordBatch::num_rows).sum::<usize>(), 220);
    let init_req = srv.requests().into_iter().find(|r| r.path.contains("uploadType=resumable")).unwrap();
    let init_meta: Value = serde_json::from_slice(&init_req.body).unwrap();
    assert_eq!(init_meta.pointer("/configuration/load/writeDisposition").unwrap(), "WRITE_TRUNCATE");
}

#[test]
fn sink_upsert_delete_staging_merge_ndjson_abort_and_online_ddl() {
    let created_tables = Arc::new(Mutex::new(Vec::<Value>::new()));
    let patched_tables = Arc::new(Mutex::new(Vec::<Value>::new()));
    let deleted_tables = Arc::new(Mutex::new(Vec::<String>::new()));
    let query_jobs = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let loaded_staging_parquet = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let loaded_staging_ndjson = Arc::new(Mutex::new(Vec::<String>::new()));

    let ct_bg = Arc::clone(&created_tables);
    let pt_bg = Arc::clone(&patched_tables);
    let dt_bg = Arc::clone(&deleted_tables);
    let qj_bg = Arc::clone(&query_jobs);
    let lp_bg = Arc::clone(&loaded_staging_parquet);
    let ln_bg = Arc::clone(&loaded_staging_ndjson);

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            ct_bg.lock().unwrap().push(body);
            return MockResp::json(200, &json!({}));
        }
        if req.method == "PATCH" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/orders" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            pt_bg.lock().unwrap().push(body);
            return MockResp::json(200, &json!({}));
        }
        if req.method == "DELETE" && req.path.starts_with("/bigquery/v2/projects/proj-test/datasets/analytics/tables/") {
            let tbl = req.path.rsplit('/').next().unwrap().to_string();
            dt_bg.lock().unwrap().push(tbl);
            return MockResp::json(204, &json!({}));
        }
        if req.method == "POST" && req.path.contains("uploadType=multipart") {
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            let boundary = ct.split("boundary=").nth(1).unwrap();
            let (meta, payload) = extract_multipart_parts(&req.body, boundary);
            let fmt = meta.pointer("/configuration/load/sourceFormat").unwrap().as_str().unwrap();
            let jid = meta.pointer("/jobReference/jobId").unwrap().as_str().unwrap();
            if fmt == "PARQUET" {
                lp_bg.lock().unwrap().push(payload);
            } else {
                ln_bg.lock().unwrap().push(String::from_utf8(payload).unwrap());
            }
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/jobs" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let sql = body.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            qj_bg.lock().unwrap().push((jid.clone(), sql));
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        MockResp::json(404, &json!({}))
    });

    let cfg = make_bq_sink_cfg(&srv.base_url);
    let tid = TableId::with_catalog("proj-test", "analytics", "orders");
    let mut sink = BigQuerySink::from_config(&cfg, &tid, &["id".into()], 7).unwrap();
    let caps = TransactionalTableSink::capabilities(&sink);
    assert!(caps.supports_upsert && caps.supports_delete_by_key);

    // 1. Online DDL: CREATE + PATCH (AddColumn)
    let base_schema = sample_orders_schema();
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&base_schema), pk_columns: vec!["id".into()] }).unwrap();
    sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
        field: with_logical_type(Field::new("meta", DataType::Utf8View, true), LogicalType::Json),
    }])).unwrap();
    assert_eq!(patched_tables.lock().unwrap().len(), 1);
    let patched_fields = patched_tables.lock().unwrap()[0].pointer("/schema/fields").unwrap().as_array().unwrap().clone();
    assert_eq!(patched_fields.len(), 4);
    assert_eq!(patched_fields[3]["name"], "meta");
    assert_eq!(patched_fields[3]["type"], "JSON");

    // 2. Upsert + DeleteByKey -> creates expiring staging table, loads Parquet with _dr_op, runs MERGE INTO, drops staging!
    let mut sink2 = BigQuerySink::from_config(&cfg, &tid, &["id".into()], 7).unwrap();
    let ups = sample_orders_batch(&[10, 20], &["alice", "bob"], &[99.0, 42.5]);
    let del_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let dels = RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(vec![30]))]).unwrap();
    sink2.begin_epoch("deltaring_p7_t2_e5", 5, WriteMode::Upsert).unwrap();
    assert_eq!(sink2.write_op(SinkWriteOp::Upsert { batch: &ups, changed_cols_mask: None }).unwrap(), 2);
    assert_eq!(sink2.write_op(SinkWriteOp::DeleteByKey(&dels)).unwrap(), 1);
    let tok = sink2.prepare_epoch("deltaring_p7_t2_e5", 5).unwrap();
    let rec = sink2.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 3);

    // Verify staging table creation with expirationTime and Parquet _dr_op values (+1, +1, -1)
    let stg_create = created_tables.lock().unwrap().iter()
        .find(|t| t.pointer("/tableReference/tableId").and_then(Value::as_str) == Some("_deltaring_stg_p7_t2_e5"))
        .cloned().expect("staging table created");
    assert!(stg_create.get("expirationTime").and_then(Value::as_str).is_some(), "staging table must set expirationTime");
    let pq_batches = read_parquet_batches(&loaded_staging_parquet.lock().unwrap()[0]);
    let mut ops = Vec::new();
    for b in &pq_batches {
        let idx = b.schema().index_of(BQ_STAGING_OP_COLUMN).unwrap();
        let arr = b.column(idx).as_any().downcast_ref::<Int8Array>().unwrap();
        for i in 0..arr.len() { ops.push(arr.value(i)); }
    }
    assert_eq!(ops, vec![1, 1, -1]);

    // Verify atomic MERGE INTO SQL (separate quoting + QUALIFY ROW_NUMBER dedup + IS NOT DISTINCT FROM)
    let (m_jid, m_sql) = query_jobs.lock().unwrap()[0].clone();
    assert_eq!(m_jid, "deltaring_m_p7_t2_e5");
    assert!(
        m_sql.contains("MERGE INTO `proj-test`.`analytics`.`orders` AS T USING (SELECT * FROM `proj-test`.`analytics`.`_deltaring_stg_p7_t2_e5` QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_dr_seq` DESC) = 1) AS S ON T.`id` IS NOT DISTINCT FROM S.`id`"),
        "unexpected MERGE SQL: {m_sql}"
    );
    assert!(m_sql.contains("WHEN MATCHED AND S.`_dr_op` < 0 THEN DELETE"));
    assert!(m_sql.contains("WHEN MATCHED THEN UPDATE SET"));
    assert!(m_sql.contains("WHEN NOT MATCHED AND S.`_dr_op` > 0 THEN INSERT"));
    assert!(deleted_tables.lock().unwrap().contains(&"_deltaring_stg_p7_t2_e5".to_string()));

    // 3. abort_by_label drops uncommitted staging table
    sink2.begin_epoch("deltaring_p7_t2_e6", 6, WriteMode::Upsert).unwrap();
    sink2.write_op(SinkWriteOp::Upsert { batch: &ups, changed_cols_mask: None }).unwrap();
    let tok_abort = sink2.prepare_epoch("deltaring_p7_t2_e6", 6).unwrap();
    sink2.abort_by_label("deltaring_p7_t2_e6", Some(&tok_abort)).unwrap();
    assert!(deleted_tables.lock().unwrap().contains(&"_deltaring_stg_p7_t2_e6".to_string()));

    // 4. NDJSON load_format with Base64 BYTES + OrderedChangelog (_dr_op)
    let mut nd_cfg = cfg.clone();
    nd_cfg.load_format = BigQueryLoadFormat::Ndjson;
    let mut nd_sink = BigQuerySink::from_config(&nd_cfg, &tid, &["id".into()], 7).unwrap();
    let bin_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("raw", DataType::BinaryView, true),
    ]));
    let bin_rb = RecordBatch::try_new(bin_schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(BinaryViewArray::from(vec![Some(b"hi".as_slice()), Some(b"ok".as_slice())])),
    ]).unwrap();
    let env = FrameEnvelope::new_data(7, 0, 0, 9, 0, 1, 2);
    let db = DeltaBatch::try_new(env, bin_rb, None, None).unwrap();
    let cb = ChangelogBatch::from_deltaring(db)
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Delete as u8]));
    nd_sink.begin_epoch("deltaring_p7_t2_e9", 9, WriteMode::Upsert).unwrap();
    nd_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
    let tok_nd = nd_sink.prepare_epoch("deltaring_p7_t2_e9", 9).unwrap();
    nd_sink.commit_epoch(&tok_nd).unwrap();
    let nd = loaded_staging_ndjson.lock().unwrap()[0].clone();
    assert!(nd.contains("\"raw\":\"aGk=\"") && nd.contains("\"_dr_op\":1"), "NDJSON must Base64-encode BYTES and emit _dr_op: {nd}");
    assert!(nd.contains("\"_dr_op\":-1"), "NDJSON delete row must emit _dr_op:-1: {nd}");
}

#[test]
fn sink_streaming_insert_deterministic_insert_id() {
    let bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
    let b_bg = Arc::clone(&bodies);
    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/orders/insertAll" {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            b_bg.lock().unwrap().push(v);
            return MockResp::json(200, &json!({ "kind": "bigquery#tableDataInsertAllResponse" }));
        }
        MockResp::json(404, &json!({}))
    });

    let mut cfg = make_bq_sink_cfg(&srv.base_url);
    cfg.write_strategy = BigQueryWriteStrategy::StreamingInsert;
    let tid = TableId::with_catalog("proj-test", "analytics", "orders");
    let mut sink = BigQuerySink::from_config(&cfg, &tid, &["id".into()], 3).unwrap();
    let b = sample_orders_batch(&[101, 102, 103], &["x", "y", "z"], &[1.0, 2.0, 3.0]);
    sink.begin_epoch("deltaring_p3_t0_e11", 11, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b)).unwrap();
    let tok = sink.prepare_epoch("deltaring_p3_t0_e11", 11).unwrap();
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 3);
    let posted = bodies.lock().unwrap();
    assert_eq!(posted.len(), 1);
    let rows = posted[0]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["insertId"], "deltaring_p3_t0_e11:0");
    assert_eq!(rows[1]["insertId"], "deltaring_p3_t0_e11:1");
    assert_eq!(rows[2]["insertId"], "deltaring_p3_t0_e11:2");
    assert_eq!(rows[1]["json"]["name"], "y");
}

#[test]
fn source_tabledata_list_multi_split_incremental_query_dlq_and_reconcile_readback() {
    let all_rows = vec![
        json!({"f": [{"v": "1"}, {"v": "r1"}, {"v": "100"}]}),
        json!({"f": [{"v": "2"}, {"v": "r2"}, {"v": "200"}]}),
        json!({"f": [{"v": "BAD"}, {"v": "r3"}, {"v": "300"}]}), // dirty INT64 -> 1-bit dlq_mask
        json!({"f": [{"v": "4"}, {"v": "r4"}, {"v": "400"}]}),
        json!({"f": [{"v": "5"}, {"v": "r5"}, {"v": "500"}]}),
    ];
    let query_jobs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
    let qj_bg = Arc::clone(&query_jobs);
    let rows_bg = all_rows.clone();

    let srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/events" {
            return MockResp::json(200, &json!({
                "numRows": "5",
                "schema": { "fields": [
                    { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                    { "name": "tag", "type": "STRING", "mode": "NULLABLE" },
                    { "name": "wm", "type": "INT64", "mode": "REQUIRED" }
                ]},
                "tableConstraints": { "primaryKey": { "columns": ["id"] } }
            }));
        }
        if req.method == "GET" && req.path.starts_with("/bigquery/v2/projects/proj-test/datasets/analytics/tables/events/data?") {
            let qs = req.path.split('?').nth(1).unwrap_or("");
            let mut start = 0usize;
            let mut max_r = 10usize;
            for kv in qs.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    if k == "startIndex" { start = v.parse().unwrap_or(0); }
                    if k == "maxResults" { max_r = v.parse().unwrap_or(10); }
                }
            }
            let slice = if start >= rows_bg.len() { Vec::new() } else {
                rows_bg[start..(start + max_r).min(rows_bg.len())].to_vec()
            };
            return MockResp::json(200, &json!({ "totalRows": "5", "rows": slice }));
        }
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/jobs" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            qj_bg.lock().unwrap().insert(jid.clone(), body);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.starts_with("/bigquery/v2/projects/proj-test/queries/") {
            let (p, qs) = req.path.split_once('?').unwrap_or((&req.path, ""));
            let jid = p.rsplit('/').next().unwrap();
            let req_body = qj_bg.lock().unwrap().get(jid).cloned().unwrap_or(Value::Null);
            let sql = req_body.pointer("/configuration/query/query").and_then(Value::as_str).unwrap_or("");
            let params_arr = req_body.pointer("/configuration/query/queryParameters").and_then(Value::as_array);
            let param_i64 = |name: &str| -> Option<i64> {
                params_arr?
                    .iter()
                    .find(|p| p["name"] == name)
                    .and_then(|p| p.pointer("/parameterValue/value").and_then(Value::as_str))
                    .and_then(|s| s.parse().ok())
            };
            let last_wm = param_i64("last");
            if sql.contains("SELECT MAX(") {
                let max_wm = [100i64, 200, 300, 400, 500]
                    .into_iter()
                    .filter(|&w| last_wm.is_none_or(|lo| if sql.contains(">=") { w >= lo } else { w > lo }))
                    .max();
                let cell = max_wm.map(|m| json!({"v": m.to_string()})).unwrap_or(json!({"v": null}));
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [cell]}] }));
            }
            if sql.contains("_dr_tie_cnt") {
                let hi_wm = param_i64("hi_wm").unwrap_or(0);
                let ties: Vec<&Value> = rows_bg.iter().filter(|r| {
                    r["f"][2]["v"].as_str().and_then(|s| s.parse::<i64>().ok()) == Some(hi_wm)
                }).collect();
                let max_id = ties.iter().filter_map(|r| r["f"][0]["v"].as_str()).max().unwrap_or("");
                return MockResp::json(200, &json!({
                    "jobComplete": true,
                    "rows": [{"f": [{"v": ties.len().to_string()}, {"v": max_id}]}]
                }));
            }
            let page_tok = qs.split('&').find_map(|kv| kv.strip_prefix("pageToken="));
            let matching: Vec<Value> = rows_bg.iter().filter(|r| {
                let w: i64 = r["f"][2]["v"].as_str().unwrap().parse().unwrap();
                last_wm.is_none_or(|lo| if sql.contains(">=") { w >= lo } else { w > lo })
            }).cloned().collect();
            let offset: usize = page_tok.and_then(|t| t.strip_prefix("off_")).and_then(|s| s.parse().ok()).unwrap_or(0);
            let end = (offset + 2).min(matching.len());
            let next_tok = (end < matching.len()).then(|| format!("off_{end}"));
            let mut resp = json!({ "jobComplete": true, "totalRows": matching.len().to_string(), "rows": matching[offset..end] });
            if let Some(nt) = next_tok { resp["pageToken"] = Value::String(nt); }
            return MockResp::json(200, &resp);
        }
        MockResp::json(404, &json!({}))
    });

    // 1. FullSnapshot zero-scan-cost tabledata.list multi-split + 1-bit dlq_mask
    let src_cfg = make_bq_source_cfg(&srv.base_url, "events");
    let mut src = BigQuerySource::from_config(&src_cfg, 1).unwrap();
    let tables = src.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tables.len(), 1);
    let spec = src.table_spec(&tables[0]).unwrap();
    let (mut splits, mut cur) = (Vec::new(), None);
    while let Some((sd, nc)) = src.next_split(&spec, cur.as_ref(), 100_000).unwrap() {
        splits.push(sd);
        cur = Some(nc);
    }
    assert_eq!(splits.len(), 2, "5 rows / split_rows=3 must produce 2 O(1) offset splits");
    let (mut valid_rows, mut dirty_rows) = (0usize, 0usize);
    for sp in &splits {
        for batch_res in src.read_split(&spec, sp).unwrap() {
            let db = batch_res.unwrap();
            for r in 0..db.payload.num_rows() {
                if db.is_row_valid(r) { valid_rows += 1; } else { dirty_rows += 1; }
            }
        }
    }
    assert_eq!(valid_rows, 4);
    assert_eq!(dirty_rows, 1, "row with id='BAD' must be isolated via 1-bit dlq_mask");

    // 2. IncrementalBatch with watermark_column + parameterized WHERE wm > @last + pageToken pagination
    let mut inc_cfg = src_cfg.clone();
    inc_cfg.watermark_column = Some("wm".into());
    inc_cfg.page_rows = 2;
    let mut inc_src = BigQuerySource::from_config(&inc_cfg, 2).unwrap();
    let inc_spec = inc_src.table_spec(&tables[0]).unwrap();
    inc_src.configure_incremental_from(&tables[0], None).unwrap();
    let hw1 = inc_src.incremental_high_water(&tables[0]).unwrap().expect("initial high water");
    let (sp1, cur1) = inc_src.next_split(&inc_spec, None, 100).unwrap().expect("first inc split");
    assert!(inc_src.next_split(&inc_spec, Some(&cur1), 100).unwrap().is_none());
    let mut inc_pages = 0usize;
    let mut inc_total_rows = 0usize;
    for b in inc_src.read_split(&inc_spec, &sp1).unwrap() {
        inc_pages += 1;
        inc_total_rows += b.unwrap().payload.num_rows();
    }
    assert_eq!(inc_pages, 3, "5 rows at page_rows=2 must stream 3 pageToken pages");
    assert_eq!(inc_total_rows, 5);

    // Re-running incremental from committed hw1 (500) returns 0 splits!
    inc_src.configure_incremental_from(&tables[0], Some(&hw1)).unwrap();
    let hw2 = inc_src.incremental_high_water(&tables[0]).unwrap().expect("unchanged hw");
    assert_eq!(hw2, hw1);
    assert!(inc_src.next_split(&inc_spec, None, 100).unwrap().is_none());

    // 3. from_sink_config reconcile readback via factory_reconcile::open_sink_as_batch_source
    let mut sink_cfg = make_bq_sink_cfg(&srv.base_url);
    sink_cfg.table_name = Some("events".into());
    let mut rec_src = open_sink_as_batch_source(&SinkConfig::BigQuery(sink_cfg), &tables[0], &["id".into()], 9).unwrap();
    let rec_spec = rec_src.table_spec(&tables[0]).unwrap();
    let (rec_sp, _) = rec_src.next_split(&rec_spec, None, 100).unwrap().unwrap();
    let rec_rows: usize = rec_src.read_split(&rec_spec, &rec_sp).unwrap().map(|r| r.unwrap().payload.num_rows()).sum();
    assert_eq!(rec_rows, 5);

    // 4. End-to-end runner test (`run_table_snapshot_sync` verifying 5-term Iron Ledger balance!)
    let sink_srv = MockHttpServer::start(|req| {
        if req.method == "GET" && req.path.ends_with("/tables/events") {
            return MockResp::json(404, &json!({}));
        }
        if req.method == "POST" && req.path.ends_with("/tables") {
            return MockResp::json(200, &json!({}));
        }
        if req.method == "POST" && req.path.contains("uploadType=multipart") {
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "deltaring_p1_t0_e1" }, "status": { "state": "DONE" } }));
        }
        MockResp::json(200, &json!({ "jobReference": { "jobId": "j" }, "status": { "state": "DONE" } }))
    });
    let mut dest_cfg = make_bq_sink_cfg(&sink_srv.base_url);
    dest_cfg.table_name = Some("events".into());
    let mut dest_sink = BigQuerySink::from_config(&dest_cfg, &tables[0], &["id".into()], 1).unwrap();
    let mut ckpt = MemorySyncCheckpointStore::default();
    let run_cfg = SyncRunnerConfig {
        pipeline_id: 1,
        table_ord: 0,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Append,
        ..Default::default()
    };
    let report = run_table_snapshot_sync(&mut src, &tables[0], &mut dest_sink, &mut ckpt, None, &run_cfg).unwrap();
    assert_eq!(report.iron_ledger.source_rows, 5);
    assert_eq!(report.iron_ledger.sink_committed_rows, 4);
    assert_eq!(report.iron_ledger.aux_dlq_rows, 1);
    report.iron_ledger.verify_conservation().expect("5-term Iron Ledger must balance identically");
}

#[test]
fn doctor_probes_auth_dataset_table_and_scrubs_secrets() {
    let secret = ["ephem", "bq", "secret", "999"].join("_");
    let secret_srv = secret.clone();
    let srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics" {
            return MockResp::json(200, &json!({ "location": "US" }));
        }
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/orders" {
            return MockResp::json(200, &json!({ "numRows": "10", "schema": { "fields": [{ "name": "id", "type": "INT64" }] } }));
        }
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/new_sink_tbl" {
            return MockResp::json(404, &json!({}));
        }
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/forbidden_ds" {
            return MockResp::json(403, &json!({ "error": format!("denied for token {secret_srv}") }));
        }
        MockResp::json(404, &json!({}))
    });

    let scrub = |s: String| s.replace(&secret, "***REDACTED***");

    // 1. Healthy source doctor (auth + dataset + existing table)
    let mut src_cfg = make_bq_source_cfg(&srv.base_url, "orders");
    src_cfg.bearer_token = Some(RedactedString::new(secret.clone()));
    let mut src_checks = Vec::new();
    check_bigquery_source(&src_cfg, &mut src_checks, &scrub);
    assert_eq!(src_checks.len(), 3);
    assert!(src_checks.iter().all(|c| c.status == DoctorStatus::Pass));
    assert!(src_checks.iter().all(|c| !c.detail.contains(&secret)), "raw bearer token must never leak");

    // 2. Healthy sink doctor with absent target table (passes: auto-created on first sync)
    let mut sink_cfg = make_bq_sink_cfg(&srv.base_url);
    sink_cfg.table_name = Some("new_sink_tbl".into());
    sink_cfg.bearer_token = Some(RedactedString::new(secret.clone()));
    let mut sink_checks = Vec::new();
    check_bigquery_sink(&sink_cfg, &mut sink_checks, &scrub);
    assert_eq!(sink_checks.len(), 3);
    assert!(sink_checks.iter().all(|c| c.status == DoctorStatus::Pass));
    assert!(sink_checks[2].detail.contains("auto-created"));

    // 3. Forbidden dataset fails with IAM hint and scrubbed error message (zero secret leakage)
    let mut bad_cfg = make_bq_source_cfg(&srv.base_url, "orders");
    bad_cfg.dataset = "forbidden_ds".into();
    bad_cfg.bearer_token = Some(RedactedString::new(secret.clone()));
    let mut bad_checks = Vec::new();
    let bad_client = BigQueryClient::from_source_config(&bad_cfg).unwrap();
    probe_bigquery_client("source.bigquery", &bad_client, "forbidden_ds", Some("orders"), false, &mut bad_checks, &scrub);
    assert_eq!(bad_checks.len(), 2);
    assert_eq!(bad_checks[0].status, DoctorStatus::Pass);
    assert_eq!(bad_checks[1].status, DoctorStatus::Fail);
    assert!(!bad_checks[1].detail.contains(&secret), "error body must be secret-scrubbed");
    assert!(bad_checks[1].detail.contains("***REDACTED***"));
    assert!(bad_checks[1].fix_sql.as_deref().unwrap_or("").contains("bigquery.dataViewer"));
}

#[test]
fn incremental_batch_runner_timestamp_watermark_and_two_run_resume() {
    let phase = Arc::new(AtomicUsize::new(1));
    let seen_last_params = Arc::new(Mutex::new(Vec::<String>::new()));
    let query_jobs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));

    let ph_bg = Arc::clone(&phase);
    let lp_bg = Arc::clone(&seen_last_params);
    let qj_bg = Arc::clone(&query_jobs);

    let src_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables/ts_events" {
            return MockResp::json(200, &json!({
                "numRows": "3",
                "schema": { "fields": [
                    { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                    { "name": "updated_at", "type": "TIMESTAMP", "mode": "REQUIRED" }
                ]},
                "tableConstraints": { "primaryKey": { "columns": ["id"] } }
            }));
        }
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/jobs" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            if let Some(last_v) = body.pointer("/configuration/query/queryParameters")
                .and_then(Value::as_array)
                .and_then(|a| a.iter().find(|p| p["name"] == "last"))
                .and_then(|p| p.pointer("/parameterValue/value").and_then(Value::as_str))
            {
                lp_bg.lock().unwrap().push(last_v.to_string());
            }
            qj_bg.lock().unwrap().insert(jid.clone(), body);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.starts_with("/bigquery/v2/projects/proj-test/queries/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            let req_body = qj_bg.lock().unwrap().get(jid).cloned().unwrap_or(Value::Null);
            let sql = req_body.pointer("/configuration/query/query").and_then(Value::as_str).unwrap_or("");
            let cur_phase = ph_bg.load(Ordering::SeqCst);
            if sql.contains("SELECT MAX(") {
                let cell = match cur_phase {
                    1 => json!({"v": "1.700000000123456E9"}), // 2023-11-14T22:13:20.123456Z
                    2 => json!({"v": "1.700000005000000E9"}), // 2023-11-14T22:13:25Z
                    _ => json!({"v": null}),
                };
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [cell]}] }));
            }
            if sql.contains("_dr_tie_cnt") {
                let tie_row = match cur_phase {
                    1 => json!({"f": [{"v": "1"}, {"v": "2"}]}),
                    2 => json!({"f": [{"v": "1"}, {"v": "3"}]}),
                    _ => json!({"f": [{"v": "1"}, {"v": "3"}]}),
                };
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [tie_row] }));
            }
            let rows = match cur_phase {
                1 => vec![
                    json!({"f": [{"v": "1"}, {"v": "1.700000000000000E9"}]}),
                    json!({"f": [{"v": "2"}, {"v": "1.700000000123456E9"}]}),
                ],
                2 => vec![
                    json!({"f": [{"v": "3"}, {"v": "1.700000005000000E9"}]}),
                ],
                _ => vec![],
            };
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": rows }));
        }
        MockResp::json(404, &json!({}))
    });

    let sink_srv = MockHttpServer::start(|req| {
        if req.method == "GET" && req.path.ends_with("/tables/ts_events") {
            return MockResp::json(404, &json!({}));
        }
        MockResp::json(200, &json!({ "jobReference": { "jobId": "j" }, "status": { "state": "DONE" } }))
    });

    let mut src_cfg = make_bq_source_cfg(&src_srv.base_url, "ts_events");
    src_cfg.watermark_column = Some("updated_at".into());
    let mut src = BigQuerySource::from_config(&src_cfg, 5).unwrap();
    let tid = TableId::with_catalog("proj-test", "analytics", "ts_events");
    let mut dst_cfg = make_bq_sink_cfg(&sink_srv.base_url);
    dst_cfg.table_name = Some("ts_events".into());
    let mut dst = BigQuerySink::from_config(&dst_cfg, &tid, &["id".into()], 5).unwrap();
    let mut ckpt = MemorySyncCheckpointStore::default();
    let run_cfg = SyncRunnerConfig {
        pipeline_id: 5,
        table_ord: 0,
        read_mode: ReadMode::IncrementalBatch,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };

    // Run 1: initial 2 rows, persists RFC-3339 normalized TIMESTAMP cursor
    let r1 = run_table_snapshot_sync(&mut src, &tid, &mut dst, &mut ckpt, None, &run_cfg).unwrap();
    assert_eq!(r1.iron_ledger.source_rows, 2);
    assert_eq!(r1.iron_ledger.sink_committed_rows, 2);
    r1.iron_ledger.verify_conservation().unwrap();

    // Run 2: new row arrives; @last must be RFC-3339 "2023-11-14T22:13:20.123456Z"
    phase.store(2, Ordering::SeqCst);
    let r2 = run_table_snapshot_sync(&mut src, &tid, &mut dst, &mut ckpt, None, &run_cfg).unwrap();
    assert_eq!(r2.iron_ledger.source_rows, 3);
    assert_eq!(r2.iron_ledger.sink_committed_rows, 3);
    let params = seen_last_params.lock().unwrap().clone();
    assert!(params.iter().any(|p| p == "2023-11-14T22:13:20.123456Z"), "TIMESTAMP @last must be RFC-3339 normalized: {params:?}");

    // Run 3: no new rows -> 0 extra rows synced
    phase.store(3, Ordering::SeqCst);
    let r3 = run_table_snapshot_sync(&mut src, &tid, &mut dst, &mut ckpt, None, &run_cfg).unwrap();
    assert_eq!(r3.iron_ledger.source_rows, 3);
    assert_eq!(r3.iron_ledger.sink_committed_rows, 3);
}

#[test]
fn sink_edge_cases_merge_409_replay_all_pk_table_empty_overwrite_and_errors() {
    let seen_queries = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let seen_jobs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
    let sq_bg = Arc::clone(&seen_queries);
    let sj_bg = Arc::clone(&seen_jobs);

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics/tables" {
            return MockResp::json(200, &json!({}));
        }
        if req.method == "DELETE" && req.path.contains("/tables/") {
            return MockResp::json(404, &json!({})); // idempotent 404 delete
        }
        if req.method == "POST" && req.path.contains("uploadType=multipart") {
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "load_j" }, "status": { "state": "DONE" } }));
        }
        if req.method == "POST" && req.path == "/bigquery/v2/projects/proj-test/jobs" {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let sql = body.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            sq_bg.lock().unwrap().push((jid.clone(), sql));
            if jid == "fail_job" {
                return MockResp::json(200, &json!({
                    "jobReference": { "jobId": jid },
                    "status": { "state": "DONE", "errorResult": { "reason": "invalidQuery", "message": "boom" } }
                }));
            }
            let mut jobs = sj_bg.lock().unwrap();
            if jobs.contains_key(&jid) {
                return MockResp::json(409, &json!({ "error": { "code": 409 } }));
            }
            let done = json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } });
            jobs.insert(jid, done.clone());
            return MockResp::json(200, &done);
        }
        if req.method == "GET" && req.path.contains("/jobs/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            if let Some(job) = sj_bg.lock().unwrap().get(jid) {
                return MockResp::json(200, job);
            }
            return MockResp::json(404, &json!({}));
        }
        if req.method == "POST" && req.path.ends_with("/insertAll") {
            return MockResp::json(200, &json!({ "insertErrors": [{ "index": 0, "errors": [{ "reason": "invalid" }] }] }));
        }
        MockResp::json(404, &json!({}))
    });

    // 1. All-PK table (no non-PK cols) MERGE omits UPDATE SET + 409 commit_epoch replay is idempotent!
    let cfg = make_bq_sink_cfg(&srv.base_url);
    let tid = TableId::with_catalog("proj-test", "analytics", "edge_links");
    let mut cfg_links = cfg.clone();
    cfg_links.table_name = Some("edge_links".into());
    let mut sink = BigQuerySink::from_config(&cfg_links, &tid, &["u".into(), "r".into()], 1).unwrap();
    let pk_only_schema = Arc::new(Schema::new(vec![
        Field::new("u", DataType::Int64, false),
        Field::new("r", DataType::Int64, false),
    ]));
    let rb = RecordBatch::try_new(pk_only_schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(Int64Array::from(vec![10, 20])),
    ]).unwrap();
    sink.begin_epoch("deltaring_p1_t0_e1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    let tok = sink.prepare_epoch("deltaring_p1_t0_e1", 1).unwrap();
    let r_first = sink.commit_epoch(&tok).unwrap();
    assert!(!r_first.skipped_duplicate);
    // Replay commit_epoch with same token -> hits 409 -> polls job -> skipped_duplicate = true!
    let r_replay = sink.commit_epoch(&tok).unwrap();
    assert!(r_replay.skipped_duplicate);
    assert_eq!(r_replay.physical_rows_written, 0);
    let merge_sql = seen_queries.lock().unwrap()[0].1.clone();
    assert!(!merge_sql.contains("UPDATE SET"), "all-PK MERGE must omit empty UPDATE SET: {merge_sql}");
    assert!(merge_sql.contains("T.`u` IS NOT DISTINCT FROM S.`u` AND T.`r` IS NOT DISTINCT FROM S.`r`"));

    // 2. Empty OverwriteTable runs TRUNCATE TABLE
    sink.begin_epoch("deltaring_p1_t0_e2", 2, WriteMode::OverwriteTable).unwrap();
    let tok_trunc = sink.prepare_epoch("deltaring_p1_t0_e2", 2).unwrap();
    let r_trunc = sink.commit_epoch(&tok_trunc).unwrap();
    assert_eq!(r_trunc.physical_rows_written, 0);
    assert!(seen_queries.lock().unwrap().iter().any(|(_, s)| s.starts_with("TRUNCATE TABLE")));

    // 3. Query errorResult & insertAll insertErrors & streaming delete rejection
    let err_q = sink.client().run_query_job("fail_job", "SELECT 1", &[]).unwrap_err();
    assert!(err_q.to_string().contains("invalidQuery"));

    let mut strm_cfg = cfg.clone();
    strm_cfg.write_strategy = BigQueryWriteStrategy::StreamingInsert;
    let mut strm_sink = BigQuerySink::from_config(&strm_cfg, &tid, &["id".into()], 1).unwrap();
    let b = sample_orders_batch(&[1], &["a"], &[1.0]);
    strm_sink.begin_epoch("deltaring_p1_t0_e3", 3, WriteMode::Append).unwrap();
    strm_sink.write_op(SinkWriteOp::Append(&b)).unwrap();
    let tok_s = strm_sink.prepare_epoch("deltaring_p1_t0_e3", 3).unwrap();
    let err_ins = strm_sink.commit_epoch(&tok_s).unwrap_err();
    assert!(err_ins.to_string().contains("insertAll rejected"));

    let del_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    strm_sink.begin_epoch("deltaring_p1_t0_e4", 4, WriteMode::Upsert).unwrap();
    strm_sink.write_op(SinkWriteOp::DeleteByKey(&del_rb)).unwrap();
    let err_del = strm_sink.prepare_epoch("deltaring_p1_t0_e4", 4).unwrap_err();
    assert!(err_del.to_string().contains("does not support deletes"));
}

#[test]
fn doctor_gce_metadata_and_missing_source_table() {
    let srv = MockHttpServer::start(|req| {
        if req.method == "GET" && req.path == "/gce/token" {
            assert_eq!(req.headers.get("metadata-flavor").map(String::as_str), Some("Google"));
            return MockResp::json(200, &json!({ "access_token": "gce-doc-tok", "expires_in": 900 }));
        }
        if req.method == "GET" && req.path == "/bigquery/v2/projects/proj-test/datasets/analytics" {
            return MockResp::json(200, &json!({ "location": "US" }));
        }
        MockResp::json(404, &json!({}))
    });

    let mut cfg = make_bq_source_cfg(&srv.base_url, "missing_tbl");
    cfg.auth_mode = BigQueryAuthMode::GceMetadata;
    cfg.bearer_token = None;
    let client = BigQueryClient::from_source_config(&cfg)
        .unwrap()
        .with_metadata_url(format!("{}/gce/token", srv.base_url));
    let mut checks = Vec::new();
    probe_bigquery_client("source.bigquery", &client, "analytics", Some("missing_tbl"), false, &mut checks, &|s| s);
    assert_eq!(checks.len(), 3);
    assert_eq!(checks[0].status, DoctorStatus::Pass);
    assert!(checks[0].detail.contains("gce_metadata"));
    assert_eq!(checks[1].status, DoctorStatus::Pass);
    assert_eq!(checks[2].status, DoctorStatus::Fail, "missing source table must fail doctor");
}


#[test]
fn p0_p1_bigquery_security_resumable_range_and_bytes_base64_regressions() {
    // 1. Cross-origin resumable Location is rejected without sending payload/token to third party
    let evil_hits = Arc::new(AtomicUsize::new(0));
    let eh = Arc::clone(&evil_hits);
    let evil_srv = MockHttpServer::start(move |_| {
        eh.fetch_add(1, Ordering::SeqCst);
        MockResp::json(200, &json!({ "status": { "state": "DONE" } }))
    });
    let evil_loc = format!("{}/steal", evil_srv.base_url);
    let bq_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path.contains("uploadType=resumable") {
            return MockResp::json(200, &json!({})).with_header("Location", &evil_loc);
        }
        MockResp::json(404, &json!({}))
    });
    let cfg_evil = make_bq_sink_cfg(&bq_srv.base_url);
    let cli_evil = BigQueryClient::from_sink_config(&cfg_evil).unwrap().with_multipart_limit(1);
    let err = cli_evil
        .upload_load_job("j_sec", "analytics", "orders", "PARQUET", "WRITE_APPEND", None, b"0123456789")
        .unwrap_err();
    assert!(err.to_string().contains("cross-origin"), "must reject cross-origin resumable Location: {err}");
    assert_eq!(evil_hits.load(Ordering::SeqCst), 0, "evil server must receive zero requests");

    // 2. ServiceAccount http:// token_uri rejected against HTTPS BigQuery endpoint
    let priv_key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
    let pem = priv_key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap().to_string();
    let mut sa_cfg = make_bq_sink_cfg("https://bigquery.googleapis.com");
    sa_cfg.endpoint_override = None;
    sa_cfg.auth_mode = BigQueryAuthMode::ServiceAccount;
    sa_cfg.bearer_token = None;
    sa_cfg.credentials_json = Some(RedactedString::new(
        json!({
            "client_email": "svc@proj.iam.gserviceaccount.com",
            "private_key": pem,
            "token_uri": "http://evil.example.com/token"
        })
        .to_string(),
    ));
    let sa_err = BigQueryClient::from_sink_config(&sa_cfg).unwrap_err();
    assert!(sa_err.to_string().contains("https://"), "http token_uri must fail closed: {sa_err}");

    // 3. Redacted Debug & bounded error snippet (<= 512B) + randomized multipart boundary
    let boundaries = Arc::new(Mutex::new(Vec::<String>::new()));
    let bs = Arc::clone(&boundaries);
    let tok_secret = "ephem_bq_dbg_secret_42";
    let tok_srv = tok_secret.to_string();
    let mp_srv = MockHttpServer::start(move |req| {
        if req.path.contains("uploadType=multipart") {
            let ct = req.headers.get("content-type").cloned().unwrap_or_default();
            bs.lock().unwrap().push(ct.split("boundary=").nth(1).unwrap().to_string());
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "j" }, "status": { "state": "DONE" } }));
        }
        MockResp::json(500, &json!({ "error": format!("tok={tok_srv} {}", "X".repeat(2000)) }))
    });
    let mut cfg_mp = make_bq_sink_cfg(&mp_srv.base_url);
    cfg_mp.bearer_token = Some(RedactedString::new(tok_secret));
    let cli_mp = BigQueryClient::from_sink_config(&cfg_mp).unwrap();
    assert!(!format!("{cli_mp:?}").contains(tok_secret), "BigQueryClient Debug leaked token");
    cli_mp.upload_load_job("j1", "analytics", "orders", "PARQUET", "WRITE_APPEND", None, b"abc").unwrap();
    cli_mp.upload_load_job("j2", "analytics", "orders", "PARQUET", "WRITE_APPEND", None, b"abc").unwrap();
    let seen_b = boundaries.lock().unwrap().clone();
    assert_eq!(seen_b.len(), 2);
    assert_ne!(seen_b[0], seen_b[1], "multipart boundaries must be randomized per upload");
    let big_err = cli_mp.get_dataset("analytics").unwrap_err().to_string();
    assert!(!big_err.contains(tok_secret), "error snippet leaked bearer token: {big_err}");
    assert!(big_err.len() < 700, "error body must be bounded <= 512B: len={}", big_err.len());

    // 4. Resumable upload honors partial 308 Range header without corrupting reassembled payload
    let payload: Vec<u8> = (0..(300 * 1024)).map(|i| ((i * 31) & 0xff) as u8).collect();
    let assembled = Arc::new(Mutex::new(Vec::<u8>::new()));
    let asm_bg = Arc::clone(&assembled);
    let partial_once = Arc::new(AtomicBool::new(true));
    let po_bg = Arc::clone(&partial_once);
    let res_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path.contains("uploadType=resumable") {
            return MockResp::json(200, &json!({})).with_header("Location", "/upload/part_range");
        }
        if req.method == "PUT" && req.path == "/upload/part_range" {
            let range = req.headers.get("content-range").cloned().unwrap_or_default();
            let after = range.strip_prefix("bytes ").unwrap();
            let (span, tot_s) = after.split_once('/').unwrap();
            let (start_s, end_s) = span.split_once('-').unwrap();
            let start: usize = start_s.parse().unwrap();
            let end: usize = end_s.parse().unwrap();
            let tot: usize = tot_s.parse().unwrap();
            let mut buf = asm_bg.lock().unwrap();
            assert_eq!(buf.len(), start, "resumable offset must match server Range");
            if po_bg.swap(false, Ordering::SeqCst) {
                // Only accept half of the first 256 KiB chunk and advertise Range: bytes=0-131071
                let accept = 128 * 1024;
                buf.extend_from_slice(&req.body[..accept]);
                return MockResp::json(308, &json!({})).with_header("Range", &format!("bytes=0-{}", accept - 1));
            }
            buf.extend_from_slice(&req.body);
            if end + 1 < tot {
                return MockResp::json(308, &json!({})).with_header("Range", &format!("bytes=0-{end}"));
            }
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "j_rng" }, "status": { "state": "DONE" } }));
        }
        MockResp::json(404, &json!({}))
    });
    let cli_rng = BigQueryClient::from_sink_config(&make_bq_sink_cfg(&res_srv.base_url))
        .unwrap()
        .with_multipart_limit(1)
        .with_resumable_chunk_bytes(256 * 1024);
    cli_rng.upload_load_job("j_rng", "analytics", "orders", "PARQUET", "WRITE_APPEND", None, &payload).unwrap();
    assert_eq!(*assembled.lock().unwrap(), payload, "partial 308 Range resume must reconstruct exact bytes");

    // 5. BigQuery BYTES strictly Base64-decodes "0x00" -> [0xD3, 0x1D, 0x34] (never hex [0x00])
    let bin_schema = bq_schema_to_arrow_schema(&[BqFieldSpec {
        name: "b".into(), field_type: "BYTES".into(), mode: None, precision: None, scale: None, fields: vec![],
    }]);
    let db = decode_bq_rows_to_delta_batch(&[json!({"f": [{"v": "0x00"}]})], &bin_schema, 1, 1).unwrap();
    assert!(db.is_row_valid(0));
    assert_eq!(db.payload.column(0).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), &[0xD3, 0x1D, 0x34]);

    // 6. parse_bq_timestamp handles extreme exponents & negative timestamps safely without i32 overflow
    assert_eq!(parse_bq_timestamp("1E2147483647", TimeUnit::Microsecond), None);
    assert_eq!(parse_bq_timestamp("1E-2147483648", TimeUnit::Microsecond), Some(0));
    assert_eq!(parse_bq_timestamp("-12345.5", TimeUnit::Microsecond), Some(-12_345_500_000));
    assert_eq!(parse_bq_timestamp("5.0E-3", TimeUnit::Microsecond), Some(5_000));
}

#[test]
fn p0_p1_bigquery_source_and_sink_correctness_regressions() {
    // 1. Source: unique jobIds across restarts, 10MB short tabledata page + empty query pageToken + reject incremental w/o wm
    let query_job_ids = Arc::new(Mutex::new(Vec::<String>::new()));
    let qids = Arc::clone(&query_job_ids);
    let job_sqls = Arc::new(Mutex::new(HashMap::<String, String>::new()));
    let jsql_bg = Arc::clone(&job_sqls);
    let q_page_calls = Arc::new(AtomicUsize::new(0));
    let qpc = Arc::clone(&q_page_calls);
    let srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.ends_with("/tables/events") {
            return MockResp::json(200, &json!({
                "numRows": "3",
                "schema": { "fields": [
                    { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                    { "name": "wm", "type": "TIMESTAMP", "mode": "REQUIRED" }
                ]}
            }));
        }
        if req.method == "GET" && req.path.contains("/tables/events/data?") {
            // Simulate 10MB cap returning only 1 row per call even when maxResults=3, with pageToken!
            let qs = req.path.split('?').nth(1).unwrap_or("");
            let start: usize = qs.split('&').find_map(|kv| {
                kv.strip_prefix("pageToken=tok_").or_else(|| kv.strip_prefix("startIndex="))
            }).and_then(|s| s.parse().ok()).unwrap_or(0);
            if start >= 3 {
                return MockResp::json(200, &json!({ "totalRows": "3", "rows": [] }));
            }
            let mut resp = json!({ "totalRows": "3", "rows": [{"f": [{"v": (start + 1).to_string()}, {"v": "-12345.5"}]}] });
            if start + 1 < 3 { resp["pageToken"] = Value::String(format!("tok_{}", start + 1)); }
            return MockResp::json(200, &resp);
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let sql = body.pointer("/configuration/query/query").and_then(Value::as_str).unwrap_or("").to_string();
            jsql_bg.lock().unwrap().insert(jid.clone(), sql);
            qids.lock().unwrap().push(jid.clone());
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            let sql = jsql_bg.lock().unwrap().get(jid).cloned().unwrap_or_default();
            if sql.contains("SELECT MAX(") {
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": "-12345.5"}]}] }));
            }
            if sql.contains("_dr_tie_cnt") {
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": "1"}, {"v": "9"}]}] }));
            }
            let n = qpc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // First data page has empty rows WITH pageToken -> must NOT stop early!
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [], "pageToken": "page2" }));
            }
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{"f": [{"v": "9"}, {"v": "-12345.5"}]}] }));
        }
        MockResp::json(404, &json!({}))
    });

    let tid = TableId::with_catalog("proj-test", "analytics", "events");
    let src_cfg_no_wm = make_bq_source_cfg(&srv.base_url, "events");
    let mut src_no_wm = BigQuerySource::from_config(&src_cfg_no_wm, 1).unwrap();
    // Reject IncrementalBatch without watermark_column
    assert!(src_no_wm.configure_incremental_from(&tid, None).is_err());
    // 10MB short page cap: must read ALL 3 rows (not truncate after 1st row!)
    let spec = src_no_wm.table_spec(&tid).unwrap();
    let (sp, _) = src_no_wm.next_split(&spec, None, 100).unwrap().unwrap();
    let total_td_rows: usize = src_no_wm.read_split(&spec, &sp).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(total_td_rows, 3, "short 10MB tabledata page with pageToken must not truncate split");

    // Two fresh BigQuerySource instances (restart) produce distinct query jobIds & handle negative TIMESTAMP + empty pageToken page
    let mut wm_cfg = src_cfg_no_wm.clone();
    wm_cfg.watermark_column = Some("wm".into());
    let mut s1 = BigQuerySource::from_config(&wm_cfg, 1).unwrap();
    let mut s2 = BigQuerySource::from_config(&wm_cfg, 1).unwrap();
    s1.configure_incremental_from(&tid, None).unwrap();
    let hw1 = s1.incremental_high_water(&tid).unwrap().unwrap();
    let hw_json: Value = serde_json::from_slice(hw1.raw_bytes()).unwrap();
    assert!(hw_json["value"].as_str().unwrap().starts_with("1969-12-31T20:34:14.500000Z"), "negative epoch must normalize to RFC-3339: {hw_json}");
    s2.configure_incremental_from(&tid, None).unwrap();
    let _ = s2.incremental_high_water(&tid).unwrap().unwrap();
    let (qsp, _) = s2.next_split(&spec, None, 100).unwrap().unwrap();
    let q_rows: usize = s2.read_split(&spec, &qsp).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(q_rows, 1, "empty rows page with pageToken must advance to page 2");
    let ids = query_job_ids.lock().unwrap().clone();
    assert!(ids.len() >= 3 && ids[0] != ids[1], "restarted source must not emit colliding jobId: {ids:?}");

    // 2. Sink: DirectLoad defers upload to commit_epoch (abort_by_label does 0 target uploads!)
    let uploads = Arc::new(AtomicUsize::new(0));
    let up_bg = Arc::clone(&uploads);
    let insert_calls = Arc::new(AtomicUsize::new(0));
    let ic_bg = Arc::clone(&insert_calls);
    let fail_second_chunk = Arc::new(AtomicBool::new(true));
    let fsc = Arc::clone(&fail_second_chunk);
    let sink_srv = MockHttpServer::start(move |req| {
        if req.path.contains("uploadType=") {
            up_bg.fetch_add(1, Ordering::SeqCst);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "dl_j" }, "status": { "state": "DONE" } }));
        }
        if req.path.ends_with("/insertAll") {
            let n = ic_bg.fetch_add(1, Ordering::SeqCst);
            if n == 1 && fsc.swap(false, Ordering::SeqCst) {
                return MockResp::json(503, &json!({ "error": "transient chunk 1 fail" }));
            }
            return MockResp::json(200, &json!({}));
        }
        MockResp::json(200, &json!({}))
    });
    let mut dl_sink = BigQuerySink::from_config(&make_bq_sink_cfg(&sink_srv.base_url), &tid, &[], 1).unwrap();
    let b = sample_orders_batch(&[1, 2], &["a", "b"], &[1.0, 2.0]);
    dl_sink.begin_epoch("dl_abort_e1", 1, WriteMode::OverwriteTable).unwrap();
    dl_sink.write_op(SinkWriteOp::Append(&b)).unwrap();
    let tok_ab = dl_sink.prepare_epoch("dl_abort_e1", 1).unwrap();
    assert_eq!(uploads.load(Ordering::SeqCst), 0, "DirectLoad must NOT mutate target during prepare_epoch");
    dl_sink.abort_by_label("dl_abort_e1", Some(&tok_ab)).unwrap();
    assert_eq!(uploads.load(Ordering::SeqCst), 0, "aborted DirectLoad must perform zero target loads");

    // 3. StreamingInsert caps + rejects Upsert + retains delivered cursor across partial-chunk retry!
    let mut strm_cfg = make_bq_sink_cfg(&sink_srv.base_url);
    strm_cfg.write_strategy = BigQueryWriteStrategy::StreamingInsert;
    let mut strm_sink = BigQuerySink::from_config(&strm_cfg, &tid, &["id".into()], 1).unwrap();
    let scaps = TransactionalTableSink::capabilities(&strm_sink);
    assert!(!scaps.supports_upsert && !scaps.supports_delete_by_key);
    assert_eq!(scaps.commit_guarantee, CommitGuarantee::AtLeastOnce);

    strm_sink.begin_epoch("strm_ups_reject", 1, WriteMode::Upsert).unwrap();
    strm_sink.write_op(SinkWriteOp::Upsert { batch: &b, changed_cols_mask: None }).unwrap();
    assert!(strm_sink.prepare_epoch("strm_ups_reject", 1).is_err(), "StreamingInsert must reject Upsert");

    // 501 rows -> 2 streaming chunks (500 + 1); chunk 1 fails once -> retry sends ONLY chunk 1!
    let ids501: Vec<i64> = (0..501).collect();
    let names501: Vec<&str> = vec!["n"; 501];
    let amts501: Vec<f64> = vec![1.0; 501];
    let b501 = sample_orders_batch(&ids501, &names501, &amts501);
    strm_sink.begin_epoch("strm_retry_e2", 2, WriteMode::Append).unwrap();
    strm_sink.write_op(SinkWriteOp::Append(&b501)).unwrap();
    let tok_st = strm_sink.prepare_epoch("strm_retry_e2", 2).unwrap();
    assert!(strm_sink.commit_epoch(&tok_st).is_err(), "chunk 1 transient 503 fails first commit");
    assert_eq!(insert_calls.load(Ordering::SeqCst), 2, "chunk 0 succeeded, chunk 1 failed");
    let rec_ok = strm_sink.commit_epoch(&tok_st).unwrap();
    assert_eq!(rec_ok.physical_rows_written, 501);
    assert_eq!(insert_calls.load(Ordering::SeqCst), 3, "retry must send ONLY chunk 1, skipping already-delivered chunk 0");
}

#[test]
fn r1_wavec_bigquery_p0_p1_regressions() {
    use deltaring_connector::OpaqueCursor;
    use deltaring_connectors::bigquery::BqWatermarkCursor;

    // --- P1 #9: Parameterized NUMERIC(P) with omitted scale defaults to 0 (not 9), zero DLQ ---
    let num_fields = vec![
        BqFieldSpec { name: "unparam".into(), field_type: "NUMERIC".into(), mode: Some("NULLABLE".into()), precision: None, scale: None, fields: vec![] },
        BqFieldSpec { name: "num_p10".into(), field_type: "NUMERIC".into(), mode: Some("NULLABLE".into()), precision: Some("10".into()), scale: None, fields: vec![] },
        BqFieldSpec { name: "num_p5".into(), field_type: "NUMERIC".into(), mode: Some("NULLABLE".into()), precision: Some("5".into()), scale: None, fields: vec![] },
        BqFieldSpec { name: "num_p10_s2".into(), field_type: "NUMERIC".into(), mode: Some("NULLABLE".into()), precision: Some("10".into()), scale: Some("2".into()), fields: vec![] },
    ];
    let arrow_sc = bq_schema_to_arrow_schema(&num_fields);
    assert_eq!(arrow_sc.field(0).data_type(), &DataType::Decimal128(38, 9));
    assert_eq!(arrow_sc.field(1).data_type(), &DataType::Decimal128(10, 0));
    assert_eq!(arrow_sc.field(2).data_type(), &DataType::Decimal128(5, 0));
    assert_eq!(arrow_sc.field(3).data_type(), &DataType::Decimal128(10, 2));
    let decoded = decode_bq_rows_to_delta_batch(
        &[json!({ "f": [{ "v": "123.456789000" }, { "v": "9876543210" }, { "v": "12345" }, { "v": "42.50" }] })],
        &arrow_sc,
        1,
        1,
    )
    .unwrap();
    assert!(decoded.dlq_mask.is_none(), "valid NUMERIC(P) integers must not be diverted to DLQ");
    let p5_col = decoded.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(p5_col.value(0), 12345);

    // --- P0 #4: Legacy INTEGER/FLOAT/BOOLEAN watermark columns canonicalized to INT64/FLOAT64/BOOL ---
    let recorded_param_types = Arc::new(Mutex::new(Vec::<String>::new()));
    let rpt = Arc::clone(&recorded_param_types);
    let leg_sqls = Arc::new(Mutex::new(HashMap::<String, String>::new()));
    let leg_sqls_bg = Arc::clone(&leg_sqls);
    let bq_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.contains("/tables/legacy_wm_int") {
            return MockResp::json(200, &json!({
                "tableReference": { "tableId": "legacy_wm_int" },
                "numRows": "2",
                "schema": { "fields": [
                    { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                    { "name": "wm_i", "type": "INTEGER", "mode": "REQUIRED" },
                    { "name": "wm_f", "type": "FLOAT", "mode": "NULLABLE" },
                    { "name": "wm_b", "type": "BOOLEAN", "mode": "NULLABLE" }
                ]}
            }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            if let Some(params) = v.pointer("/configuration/query/queryParameters").and_then(Value::as_array) {
                for p in params {
                    if let Some(ty) = p.pointer("/parameterType/type").and_then(Value::as_str) {
                        rpt.lock().unwrap().push(ty.to_string());
                    }
                }
            }
            let jid = v.pointer("/jobReference/jobId").and_then(Value::as_str).unwrap_or("j").to_string();
            let sql = v.pointer("/configuration/query/query").and_then(Value::as_str).unwrap_or("").to_string();
            leg_sqls_bg.lock().unwrap().insert(jid.clone(), sql);
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            let sql = leg_sqls_bg.lock().unwrap().get(jid).cloned().unwrap_or_default();
            if sql.contains("_dr_tie_cnt") {
                return MockResp::json(200, &json!({
                    "jobComplete": true,
                    "rows": [{ "f": [{ "v": "1" }, { "v": "1" }] }]
                }));
            }
            return MockResp::json(200, &json!({
                "jobComplete": true,
                "rows": [{ "f": [{ "v": "100" }] }]
            }));
        }
        MockResp::json(200, &json!({}))
    });

    for (wm_col, legacy_cursor_ty, expected_std_ty) in [
        ("wm_i", "INTEGER", "INT64"),
        ("wm_f", "FLOAT", "FLOAT64"),
        ("wm_b", "BOOLEAN", "BOOL"),
    ] {
        recorded_param_types.lock().unwrap().clear();
        let mut cfg = make_bq_source_cfg(&bq_srv.base_url, "legacy_wm_int");
        cfg.watermark_column = Some(wm_col.into());
        let mut src = BigQuerySource::from_config(&cfg, 1).unwrap();
        let tid = TableId::with_catalog("demo-proj", "analytics", "legacy_wm_int");
        let spec = src.table_spec(&tid).unwrap();
        // Feed a legacy persisted cursor (`"INTEGER"` / `"FLOAT"` / `"BOOLEAN"`) to verify defensive canonicalization
        let legacy_cur = OpaqueCursor::opaque_token(
            serde_json::to_vec(&BqWatermarkCursor::new("10", legacy_cursor_ty)).unwrap(),
        );
        src.configure_incremental_from(&tid, Some(&legacy_cur)).unwrap();
        let hw = src.incremental_high_water(&tid).unwrap().expect("hw");
        let hw_cur: BqWatermarkCursor = serde_json::from_slice(hw.raw_bytes()).unwrap();
        assert_eq!(hw_cur.bq_type, expected_std_ty, "new cursor must persist Standard SQL type");
        let _ = src.next_split(&spec, None, 100).unwrap();
        let sent = recorded_param_types.lock().unwrap().clone();
        assert!(!sent.is_empty() && sent.iter().all(|t| t == expected_std_ty),
            "wire queryParameters must use {expected_std_ty}, never {legacy_cursor_ty}: {sent:?}");
    }

    // --- P1 #6: 2048-bit RS256 SA assertion & dynamic OAuth2/GCE bearer tokens scrubbed before 512B truncation ---
    let rsa_2048 = RsaPrivateKey::new(&mut OsRng, 2048).expect("ephemeral 2048-bit RSA");
    let pem_2048 = rsa_2048.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap().to_string();
    let dyn_sa_tok = ["ya29", "ephem", "sa", "bearer", "secret", "998877665544332211"].join("_");
    let dyn_gce_tok = ["ya29", "ephem", "gce", "bearer", "secret", "112233445566778899"].join("_");
    let fail_oauth_once = Arc::new(AtomicBool::new(true));
    let fo = Arc::clone(&fail_oauth_once);
    let sa_tok_bg = dyn_sa_tok.clone();
    let gce_tok_bg = dyn_gce_tok.clone();

    let sec_srv = MockHttpServer::start(move |req| {
        if req.path == "/token" {
            let assertion = form_decode_value(&req.body, "assertion").unwrap_or_default();
            if fo.swap(false, Ordering::SeqCst) {
                // Echo full >650B RS256 JWT assertion at byte 0 in HTTP 400 body!
                return MockResp::json(400, &json!({ "error": format!("invalid_grant assertion={assertion}") }));
            }
            return MockResp::json(200, &json!({ "access_token": sa_tok_bg, "expires_in": 3600 }));
        }
        if req.path == "/metadata/token" {
            return MockResp::json(200, &json!({ "access_token": gce_tok_bg, "expires_in": 3600 }));
        }
        // Echo dynamic Bearer token straddling byte 512 in HTTP 403 error body!
        let auth_hdr = req.headers.get("authorization").cloned().unwrap_or_default();
        let tok = auth_hdr.strip_prefix("Bearer ").unwrap_or("");
        let pad = "P".repeat(502);
        MockResp {
            status: 403,
            headers: vec![("Content-Type".into(), "text/plain".into())],
            body: format!("{pad} leaked={tok} tail").into_bytes(),
        }
    });

    let sa_json = json!({
        "client_email": "svc@demo-proj.iam.gserviceaccount.com",
        "private_key": pem_2048,
        "token_uri": format!("{}/token", sec_srv.base_url),
        "private_key_id": "kid2048"
    });
    let mut sa_cfg = make_bq_sink_cfg(&sec_srv.base_url);
    sa_cfg.auth_mode = BigQueryAuthMode::ServiceAccount;
    sa_cfg.bearer_token = None;
    sa_cfg.credentials_json = Some(RedactedString::new(sa_json.to_string()));
    let sa_cli = BigQueryClient::from_sink_config(&sa_cfg).unwrap();

    // First call hits 400 on /token with echoed >650B 2048-bit JWT assertion -> must be completely scrubbed!
    let err_jwt = sa_cli.get_dataset("analytics").unwrap_err().to_string();
    assert!(err_jwt.contains("***REDACTED***"), "expected redacted JWT marker: {err_jwt}");
    assert!(!err_jwt.contains("eyJ"), "2048-bit RS256 JWT header/claims leaked: {err_jwt}");

    // Second call acquires dynamic OAuth2 bearer token, then hits 403 echoing it straddling byte 512 -> scrubbed!
    let err_dyn_sa = sa_cli.get_dataset("analytics").unwrap_err().to_string();
    assert!(!err_dyn_sa.contains(&dyn_sa_tok[..12]), "dynamic SA OAuth2 bearer token leaked: {err_dyn_sa}");
    assert!(err_dyn_sa.contains("***REDACTED***"), "dynamic SA bearer must be redacted: {err_dyn_sa}");

    // GCE metadata dynamic bearer token echoed on 403 -> scrubbed!
    let mut gce_cfg = make_bq_sink_cfg(&sec_srv.base_url);
    gce_cfg.auth_mode = BigQueryAuthMode::GceMetadata;
    gce_cfg.bearer_token = None;
    let gce_cli = BigQueryClient::from_sink_config(&gce_cfg)
        .unwrap()
        .with_metadata_url(format!("{}/metadata/token", sec_srv.base_url));
    let err_dyn_gce = gce_cli.get_dataset("analytics").unwrap_err().to_string();
    assert!(!err_dyn_gce.contains(&dyn_gce_tok[..12]), "dynamic GCE bearer token leaked: {err_dyn_gce}");
    assert!(err_dyn_gce.contains("***REDACTED***"), "dynamic GCE bearer must be redacted: {err_dyn_gce}");
}

#[test]
fn p1_bigquery_overwrite_table_with_keyed_mutations_truncates_idempotently_before_merge() {
    let seen_queries: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_jobs: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::new()));
    let deleted_tables: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fail_merge_once = Arc::new(AtomicBool::new(true));
    let (sq_bg, sj_bg, dt_bg, fm_bg) = (
        Arc::clone(&seen_queries),
        Arc::clone(&seen_jobs),
        Arc::clone(&deleted_tables),
        Arc::clone(&fail_merge_once),
    );
    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path.ends_with("/tables") {
            return MockResp::json(200, &json!({}));
        }
        if req.method == "POST" && req.path.contains("uploadType=") {
            return MockResp::json(200, &json!({ "jobReference": { "jobId": "load_stg" }, "status": { "state": "DONE" } }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let body: Value = serde_json::from_slice(&req.body).unwrap();
            let jid = body.pointer("/jobReference/jobId").unwrap().as_str().unwrap().to_string();
            let sql = body.pointer("/configuration/query/query").unwrap().as_str().unwrap().to_string();
            sq_bg.lock().unwrap().push((jid.clone(), sql.clone()));
            let mut jobs = sj_bg.lock().unwrap();
            if jobs.contains_key(&jid) {
                return MockResp::json(409, &json!({ "error": { "code": 409 } }));
            }
            if sql.starts_with("MERGE INTO") && fm_bg.swap(false, Ordering::SeqCst) {
                return MockResp::json(503, &json!({ "error": "transient merge failure" }));
            }
            let done = json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } });
            jobs.insert(jid, done.clone());
            return MockResp::json(200, &done);
        }
        if req.method == "GET" && req.path.contains("/jobs/") {
            let jid = req.path.split('?').next().unwrap().rsplit('/').next().unwrap();
            if let Some(job) = sj_bg.lock().unwrap().get(jid) {
                return MockResp::json(200, job);
            }
            return MockResp::json(404, &json!({}));
        }
        if req.method == "DELETE" && req.path.contains("/tables/") {
            let tbl = req.path.rsplit('/').next().unwrap().to_string();
            dt_bg.lock().unwrap().push(tbl);
            return MockResp::json(204, &json!({}));
        }
        MockResp::json(404, &json!({}))
    });

    let cfg = make_bq_sink_cfg(&srv.base_url);
    let tid = TableId::with_catalog("proj-test", "analytics", "orders");
    let mut sink = BigQuerySink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    let b_ups = sample_orders_batch(&[1, 2], &["a", "b"], &[10.0, 20.0]);
    let b_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![2]))],
    ).unwrap();

    sink.begin_epoch("deltaring_p1_t0_e9", 9, WriteMode::OverwriteTable).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b_ups, changed_cols_mask: None }).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&b_del)).unwrap();
    let tok = sink.prepare_epoch("deltaring_p1_t0_e9", 9).unwrap();

    // Attempt 1: TRUNCATE succeeds, MERGE hits transient 503; staging table MUST NOT be deleted yet.
    assert!(sink.commit_epoch(&tok).is_err(), "transient MERGE 503 must fail attempt 1");
    assert!(deleted_tables.lock().unwrap().is_empty(), "staging table must remain until MERGE succeeds");

    // Attempt 2: TRUNCATE jobId hits 409 (polled DONE, NOT re-executed), MERGE succeeds, staging deleted.
    let rec = sink.commit_epoch(&tok).unwrap();
    assert!(!rec.skipped_duplicate);
    assert_eq!(rec.physical_rows_written, 3);
    assert_eq!(deleted_tables.lock().unwrap().len(), 1, "staging table must be deleted after MERGE");

    // Attempt 3: Replay of same token -> both jobIds return 409 -> skipped_duplicate = true!
    let replay = sink.commit_epoch(&tok).unwrap();
    assert!(replay.skipped_duplicate);
    assert_eq!(replay.physical_rows_written, 0);

    let qs = seen_queries.lock().unwrap();
    assert_eq!(qs[0].0, "deltaring_t_p1_t0_e9");
    assert!(qs[0].1.starts_with("TRUNCATE TABLE `proj-test`.`analytics`.`orders`"), "expected TRUNCATE first: {:?}", qs[0]);
    assert_eq!(qs[1].0, "deltaring_m_p1_t0_e9");
    assert!(qs[1].1.starts_with("MERGE INTO `proj-test`.`analytics`.`orders`"), "expected MERGE second: {:?}", qs[1]);
    assert_ne!(qs[0].0, qs[1].0, "TRUNCATE and MERGE must use distinct deterministic jobIds");
}

#[test]
fn r3_bigquery_http_400_protocol_clock_skew_fallback_and_lineage() {
    let srv = MockHttpServer::start(|req| {
        if req.method == "GET" && req.path.ends_with("/tables/clock_t") {
            return MockResp::json(200, &json!({
                "numRows": "2",
                "schema": { "fields": [{ "name": "id", "type": "INT64" }, { "name": "wm", "type": "INT64" }] }
            }));
        }
        if req.method == "POST" && req.path.ends_with("/jobs") {
            let v: Value = serde_json::from_slice(&req.body).unwrap();
            let sql = v.pointer("/configuration/query/query").unwrap().as_str().unwrap();
            if sql.contains("FOR SYSTEM_TIME AS OF") {
                return MockResp::json(400, &json!({
                    "error": { "code": 400, "message": "Invalid snapshot time: future timestamp" }
                }));
            }
            if sql.contains("INVALID_COL") {
                return MockResp::json(400, &json!({ "error": { "code": 400, "message": "Unrecognized name: INVALID_COL" } }));
            }
            let jid = v.pointer("/jobReference/jobId").unwrap().as_str().unwrap();
            return MockResp::json(200, &json!({ "jobReference": { "jobId": jid }, "status": { "state": "DONE" } }));
        }
        if req.method == "GET" && req.path.contains("/queries/") {
            if req.path.contains("tie_") {
                return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{ "f": [{ "v": "1" }, { "v": "7" }] }] }));
            }
            return MockResp::json(200, &json!({ "jobComplete": true, "rows": [{ "f": [{ "v": "55" }] }] }));
        }
        MockResp::json(404, &json!({}))
    });

    let mut cfg = make_bq_source_cfg(&srv.base_url, "clock_t");
    cfg.watermark_column = Some("wm".into());
    let mut src = BigQuerySource::from_config(&cfg, 1).unwrap();
    let tid = TableId::with_catalog("proj-test", "analytics", "clock_t");
    let spec = src.table_spec(&tid).unwrap();
    assert_eq!(spec.properties.get("deltaring.incremental_lineage").map(String::as_str), Some("watermark"));

    let err = src.client().run_query_job("j_bad_col", "SELECT INVALID_COL", &[]).unwrap_err();
    assert!(matches!(err, deltaring_connector::ConnectorError::Protocol(_)));

    src.configure_incremental_from(&tid, None).unwrap();
    let hw = src.incremental_high_water(&tid).unwrap().expect("clock-skew fallback hw");
    let cur: deltaring_connectors::bigquery::BqWatermarkCursor = serde_json::from_slice(hw.raw_bytes()).unwrap();
    assert_eq!(cur.value, "55");
    assert!(cur.snapshot_ts_ms.is_none());
}
