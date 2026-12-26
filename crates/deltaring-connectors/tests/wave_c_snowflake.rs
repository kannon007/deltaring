#![cfg(feature = "cloud_dw")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Int64Array, Int8Array,
    RecordBatch, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use deltaring_connector::{
    run_table_snapshot_sync, with_logical_type, ChangelogBatch, ColumnEvolution, CommitGuarantee,
    DoctorStatus, DropPolicySpec, LogicalType, MemorySyncCheckpointStore, NamespaceFilter,
    ReadMode, RedactedString, S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec,
    SinkSchemaAdmin, SinkWriteOp, SnowflakeLoadMode, SnowflakeSinkConfig, SnowflakeSourceConfig,
    SourceMetadata, SplitEnumerator, SplitReader, SyncRunnerConfig, TableId, TableSchemaPlan,
    TransactionalTableSink, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_connectors::auth_jwt::{base64url_decode, rsa_public_key_sha256_fp};
use deltaring_connectors::snowflake::doctor::{check_snowflake_sink, check_snowflake_source};
use deltaring_connectors::snowflake::{
    deterministic_request_id, normalize_snowflake_account, quote_snowflake_ident, SnowflakeClient,
    SnowflakeSink, SnowflakeSource, StatementPartition,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rand_core::OsRng;
use rsa::pkcs1::EncodeRsaPrivateKey;
use rsa::pkcs1v15::{Signature, VerifyingKey};
use rsa::pkcs8::EncodePrivateKey;
use rsa::signature::Verifier;
use rsa::{RsaPrivateKey, RsaPublicKey};
use serde_json::{json, Value};
use sha2::Sha256;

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

    fn xml(status: u16, body: String) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "application/xml".into())],
            body: body.into_bytes(),
        }
    }

    fn empty(status: u16) -> Self {
        Self { status, headers: Vec::new(), body: Vec::new() }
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
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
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
                        workers.push(thread::spawn(move || handle_conn(stream, &*cb)));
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

    fn url(&self) -> String {
        format!("http://{}", self.addr)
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

fn handle_conn(mut stream: TcpStream, handler: &(dyn Fn(MockReq) -> MockResp + Send + Sync)) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let hdr_end = loop {
        match stream.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break p + 4;
                }
            }
            Err(_) => return,
        }
    };
    let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
    let mut lines = hdr_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let clen: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    while raw.len() < hdr_end + clen {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let body = raw[hdr_end..raw.len().min(hdr_end + clen)].to_vec();
    let resp = handler(MockReq { method, path, headers, body });
    let reason = match resp.status {
        200 => "OK",
        202 => "Accepted",
        204 => "No Content",
        401 => "Unauthorized",
        404 => "Not Found",
        422 => "Unprocessable Entity",
        _ => "Status",
    };
    let mut out = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.body.len()
    );
    for (k, v) in &resp.headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    let _ = stream.write_all(out.as_bytes());
    let _ = stream.write_all(&resp.body);
    let _ = stream.flush();
}

fn gen_ephemeral_rsa() -> (RsaPrivateKey, String) {
    let key = RsaPrivateKey::new(&mut OsRng, 1024).expect("ephemeral RSA keygen");
    let pem = key
        .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
        .expect("encode pkcs8")
        .to_string();
    (key, pem)
}

fn base_source_cfg(url: &str, pem: &str, table: Option<&str>) -> SnowflakeSourceConfig {
    SnowflakeSourceConfig {
        account: "xy12345.us-east-1.aws".into(),
        user: "svc_deltaring".into(),
        role: Some("ETL_ROLE".into()),
        warehouse: Some("COMPUTE_WH".into()),
        database: "ANALYTICS".into(),
        schema: "PUBLIC".into(),
        table: table.map(String::from),
        private_key_path: None,
        private_key_pem: Some(RedactedString::new(pem)),
        watermark_column: None,
        pk_columns: vec!["id".into()],
        split_rows: 100_000,
        endpoint_override: Some(url.into()),
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn base_sink_cfg(url: &str, pem: &str, load_mode: SnowflakeLoadMode, s3: Option<S3EndpointSpec>) -> SnowflakeSinkConfig {
    SnowflakeSinkConfig {
        account: "xy12345.us-east-1.aws".into(),
        user: "svc_deltaring".into(),
        role: Some("ETL_ROLE".into()),
        warehouse: Some("COMPUTE_WH".into()),
        database: "ANALYTICS".into(),
        schema: "PUBLIC".into(),
        table_name: Some("ORDERS".into()),
        private_key_path: None,
        private_key_pem: Some(RedactedString::new(pem)),
        load_mode,
        external_stage: (load_mode == SnowflakeLoadMode::ExternalS3Stage).then(|| "MY_S3_STAGE".into()),
        s3,
        max_sql_rows_per_stmt: 2,
        drop_column_policy: DropPolicySpec::KeepNullable,
        require_exact_once: false,
        endpoint_override: Some(url.into()),
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn base_s3_spec(s3_url: &str) -> S3EndpointSpec {
    S3EndpointSpec {
        endpoint: s3_url.into(),
        bucket: "sf-stage-bucket".into(),
        prefix: "warehouse/sf".into(),
        region: "us-east-1".into(),
        addressing_style: S3AddressingStyle::Path,
        auth_mode: S3AuthMode::Static,
        cas_header_mode: S3CasHeaderMode::Auto,
        access_key: Some("AKIA_TEST_KEY".into()),
        secret_key: Some(RedactedString::new("SECRET_TEST_VAL")),
        session_token: None,
        role_arn: None,
        web_identity_token_file: None,
        profile: None,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn extract_sql(req: &MockReq) -> String {
    serde_json::from_slice::<Value>(&req.body)
        .ok()
        .and_then(|v| v.get("statement").and_then(Value::as_str).map(String::from))
        .unwrap_or_default()
}

#[derive(Default)]
struct MockS3Store {
    live: HashMap<String, Vec<u8>>,
    put_history: Vec<(String, Vec<u8>)>,
    deleted: Vec<String>,
}

fn start_mock_s3() -> (MockHttpServer, Arc<Mutex<MockS3Store>>) {
    let store = Arc::new(Mutex::new(MockS3Store::default()));
    let st = Arc::clone(&store);
    let srv = MockHttpServer::start(move |req| {
        let (path_only, query) = req.path.split_once('?').unwrap_or((&req.path, ""));
        let mut guard = st.lock().unwrap();
        if req.method == "HEAD" && (path_only == "/sf-stage-bucket" || path_only == "/sf-stage-bucket/") {
            return MockResp::empty(200);
        }
        if req.method == "GET" && query.contains("list-type=2") {
            let pfx = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("prefix="))
                .map(|v| v.replace("%2F", "/").replace("%2f", "/"))
                .unwrap_or_default();
            let mut items = String::new();
            let mut keys: Vec<_> = guard.live.keys().filter(|k| k.starts_with(&pfx)).cloned().collect();
            keys.sort();
            for k in keys {
                let sz = guard.live[&k].len();
                items.push_str(&format!("<Contents><Key>{k}</Key><Size>{sz}</Size></Contents>"));
            }
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>{items}</ListBucketResult>"
            );
            return MockResp::xml(200, xml);
        }
        let key = path_only.trim_start_matches("/sf-stage-bucket/").to_string();
        match req.method.as_str() {
            "PUT" => {
                guard.put_history.push((key.clone(), req.body.clone()));
                guard.live.insert(key, req.body);
                MockResp::empty(200)
            }
            "DELETE" => {
                guard.live.remove(&key);
                guard.deleted.push(key);
                MockResp::empty(204)
            }
            "GET" => match guard.live.get(&key) {
                Some(b) => MockResp { status: 200, headers: Vec::new(), body: b.clone() },
                None => MockResp::empty(404),
            },
            _ => MockResp::empty(404),
        }
    });
    (srv, store)
}

#[test]
fn keypair_rs256_jwt_claims_fingerprint_identity_encoding_and_401_retry() {
    let (priv_key, pem) = gen_ephemeral_rsa();
    let expected_fp = rsa_public_key_sha256_fp(&pem).expect("fp");
    assert_eq!(normalize_snowflake_account("xy12345.us-east-1.aws"), "XY12345");
    assert_eq!(normalize_snowflake_account("myorg-myacct"), "MYORG-MYACCT");
    assert_eq!(quote_snowflake_ident(r#"a"b"#), r#""a""b""#);

    let hits = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::<MockReq>::new()));
    let (h2, s2) = (Arc::clone(&hits), Arc::clone(&seen));
    let srv = MockHttpServer::start(move |req| {
        s2.lock().unwrap().push(req);
        let n = h2.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            return MockResp::json(401, &json!({ "code": "390144", "message": "JWT token invalid" }));
        }
        MockResp::json(200, &json!({
            "statementHandle": "h-auth-1",
            "resultSetMetaData": { "numRows": 1, "partitionInfo": [{ "rowCount": 1 }] },
            "data": [["1"]]
        }))
    });

    let cfg = base_source_cfg(&srv.url(), &pem, Some("ORDERS"));
    let client = SnowflakeClient::from_source_config(&cfg).expect("client");
    assert_eq!(client.normalized_account(), "XY12345");
    assert_eq!(client.normalized_user(), "SVC_DELTARING");
    assert_eq!(client.public_key_fingerprint(), expected_fp);

    let rid = deterministic_request_id("deltaring_p1_t0_e9", 0);
    assert_eq!(rid, deterministic_request_id("deltaring_p1_t0_e9", 0));
    assert_ne!(rid, deterministic_request_id("deltaring_p1_t0_e9", 1));
    assert_eq!(rid.len(), 36);

    let res = client.execute_sql("SELECT 1", Some(&rid)).expect("retry after 401 succeeds");
    assert_eq!(res.data, vec![vec![Some("1".to_string())]]);
    assert_eq!(hits.load(Ordering::SeqCst), 2, "must retry once after 401");

    let reqs = seen.lock().unwrap();
    assert!(reqs[0].path.contains(&format!("requestId={rid}")));
    for r in reqs.iter() {
        assert_eq!(r.headers.get("x-snowflake-authorization-token-type").map(String::as_str), Some("KEYPAIR_JWT"));
        assert_eq!(r.headers.get("accept-encoding").map(String::as_str), Some("identity"));
        let auth = r.headers.get("authorization").expect("auth header");
        let jwt = auth.strip_prefix("Bearer ").expect("Bearer prefix");
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3);
        let hdr: Value = serde_json::from_slice(&base64url_decode(parts[0]).unwrap()).unwrap();
        let claims: Value = serde_json::from_slice(&base64url_decode(parts[1]).unwrap()).unwrap();
        assert_eq!(hdr["alg"], "RS256");
        assert_eq!(hdr["typ"], "JWT");
        assert_eq!(claims["sub"], "XY12345.SVC_DELTARING");
        assert_eq!(claims["iss"], format!("XY12345.SVC_DELTARING.{expected_fp}"));
        assert_eq!(claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(), 3300);

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let sig_bytes = base64url_decode(parts[2]).unwrap();
        let sig = Signature::try_from(sig_bytes.as_slice()).unwrap();
        let vk = VerifyingKey::<Sha256>::new(RsaPublicKey::from(&priv_key));
        vk.verify(signing_input.as_bytes(), &sig).expect("RS256 signature must verify");
    }
}

#[test]
fn source_async_202_polling_multi_partition_streaming_and_1bit_dlq_mask() {
    let (_, pem) = gen_ephemeral_rsa();
    let select_posts = Arc::new(AtomicUsize::new(0));
    let poll_count = Arc::new(AtomicUsize::new(0));
    let part0_fetches = Arc::new(AtomicUsize::new(0));
    let (sp, pc, p0) = (Arc::clone(&select_posts), Arc::clone(&poll_count), Arc::clone(&part0_fetches));

    let srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.path.starts_with("/api/v2/statements") {
            let sql = extract_sql(&req);
            if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
                return MockResp::json(200, &json!({
                    "statementHandle": "h-meta",
                    "resultSetMetaData": { "numRows": 9, "partitionInfo": [{ "rowCount": 9 }] },
                    "data": [
                        ["id", "NUMBER", "NO", "38", "0"],
                        ["price", "NUMBER", "YES", "12", "2"],
                        ["created_ntz", "TIMESTAMP_NTZ", "YES", null, null],
                        ["updated_tz", "TIMESTAMP_TZ", "YES", null, null],
                        ["raw_bin", "BINARY", "YES", null, null],
                        ["day", "DATE", "YES", null, null],
                        ["clock", "TIME", "YES", null, null],
                        ["meta", "VARIANT", "YES", null, null],
                        ["flag", "BOOLEAN", "YES", null, null]
                    ]
                }));
            }
            sp.fetch_add(1, Ordering::SeqCst);
            return MockResp::json(202, &json!({
                "code": "333334",
                "statementHandle": "handle-mp-001",
                "statementStatusUrl": "/api/v2/statements/handle-mp-001"
            }));
        }
        if req.method == "GET" && req.path == "/api/v2/statements/handle-mp-001" {
            let n = pc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return MockResp::json(202, &json!({
                    "code": "333334",
                    "statementHandle": "handle-mp-001"
                }));
            }
            return MockResp::json(200, &json!({
                "statementHandle": "handle-mp-001",
                "resultSetMetaData": {
                    "numRows": 6,
                    "partitionInfo": [{ "rowCount": 2 }, { "rowCount": 2 }, { "rowCount": 2 }]
                },
                "data": [
                    ["1", "123.45", "1704067200.123456000", "1704067200.500000000 1440", "deadbeef", "19723", "45296.500000000", "{\"a\":1}", "true"],
                    ["2", "-0.50", "1704067201.000000000", "1704067201.000000000 1440", "00ff", "19724", "0.000000000", null, "false"]
                ]
            }));
        }
        if req.method == "GET" && req.path == "/api/v2/statements/handle-mp-001?partition=0" {
            p0.fetch_add(1, Ordering::SeqCst);
            return MockResp::json(200, &json!({ "data": [] }));
        }
        if req.method == "GET" && req.path == "/api/v2/statements/handle-mp-001?partition=1" {
            return MockResp::json(200, &json!({
                "data": [
                    ["3", "10.00", "1704067202.000000000", "1704067202.000000000 1440", "aa", "19725", "10.0", "{}", "true"],
                    ["NOT_AN_INT", "10.00", "1704067202.000000000", "1704067202.000000000 1440", "aa", "19725", "10.0", "{}", "true"]
                ]
            }));
        }
        if req.method == "GET" && req.path == "/api/v2/statements/handle-mp-001?partition=2" {
            return MockResp::json(200, &json!({
                "data": [
                    ["5", "99.99", "1704067203.000000000", "1704067203.000000000 1440", "ZZZ_BAD_HEX", "19726", "20.0", "{}", "false"],
                    ["6", "50.00", "1704067204.000000000", "1704067204.000000000 1440", "cafe", "19727", "30.0", "[]", "true"]
                ]
            }));
        }
        MockResp::empty(404)
    });

    let cfg = base_source_cfg(&srv.url(), &pem, Some("ORDERS"));
    let mut src = SnowflakeSource::from_config(&cfg, 7).expect("source");
    let tables = src.list_tables(&NamespaceFilter::default()).expect("list_tables");
    assert_eq!(tables.len(), 1);
    let spec = src.table_spec(&tables[0]).expect("table_spec");
    assert_eq!(spec.schema.fields().len(), 9);
    assert_eq!(spec.schema.field(0).data_type(), &DataType::Int64);
    assert_eq!(spec.schema.field(1).data_type(), &DataType::Decimal128(12, 2));
    assert_eq!(spec.schema.field(2).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, None));
    assert_eq!(spec.schema.field(3).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    assert_eq!(spec.schema.field(4).data_type(), &DataType::BinaryView);

    let mut cur = None;
    let mut splits = Vec::new();
    while let Some((desc, next_cur)) = src.next_split(&spec, cur.as_ref(), 1000).expect("next_split") {
        let p: StatementPartition = serde_json::from_slice(&desc.payload).unwrap();
        assert_eq!(p.total_partitions, 3);
        assert_eq!(p.partition_idx, splits.len());
        splits.push(desc);
        cur = Some(next_cur);
    }
    assert_eq!(splits.len(), 3);
    assert_eq!(select_posts.load(Ordering::SeqCst), 1, "zero double-scanning: single SELECT");
    assert_eq!(poll_count.load(Ordering::SeqCst), 2, "must poll 202 -> 200");

    let mut total_rows = 0usize;
    let mut total_dlq = 0usize;
    for (idx, desc) in splits.iter().enumerate() {
        let batches: Vec<_> = src.read_split(&spec, desc).expect("read_split").collect::<Result<_, _>>().expect("collect");
        assert_eq!(batches.len(), 1);
        let db = &batches[0];
        total_rows += db.num_rows();
        total_dlq += db.dlq_count();
        if idx == 0 {
            assert!(db.dlq_mask.is_none());
            let rb = &db.payload;
            assert_eq!(rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);
            assert_eq!(rb.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 12345);
            assert_eq!(rb.column(2).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), 1_704_067_200_123_456);
            assert_eq!(rb.column(3).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), 1_704_067_200_500_000);
            assert_eq!(rb.column(4).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
            assert_eq!(rb.column(5).as_any().downcast_ref::<Date32Array>().unwrap().value(0), 19723);
            assert_eq!(rb.column(6).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), 45_296_500_000);
            assert_eq!(rb.column(7).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "{\"a\":1}");
            assert!(rb.column(8).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
        } else if idx == 1 {
            assert_eq!(db.dlq_count(), 1);
            assert!(db.is_row_valid(0));
            assert!(!db.is_row_valid(1));
        } else {
            assert_eq!(db.dlq_count(), 1);
            assert!(!db.is_row_valid(0));
            assert!(db.is_row_valid(1));
        }
    }
    assert_eq!(total_rows, 6);
    assert_eq!(total_dlq, 2);
    assert_eq!(part0_fetches.load(Ordering::SeqCst), 0, "partition 0 served directly from initial 200");
}

#[test]
fn source_incremental_batch_watermark_cursor_advances_cleanly() {
    let (_, pem) = gen_ephemeral_rsa();
    let seen_sql = Arc::new(Mutex::new(Vec::<String>::new()));
    let ss = Arc::clone(&seen_sql);
    let phase = Arc::new(AtomicUsize::new(0));
    let ph = Arc::clone(&phase);

    let srv = MockHttpServer::start(move |req| {
        let sql = extract_sql(&req);
        ss.lock().unwrap().push(sql.clone());
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-wm-meta",
                "data": [
                    ["id", "NUMBER", "NO", "38", "0"],
                    ["updated_at", "TIMESTAMP_NTZ", "NO", null, null]
                ]
            }));
        }
        let cur_phase = ph.load(Ordering::SeqCst);
        if sql.contains("SELECT MAX(") {
            let max_val = match cur_phase {
                0 => json!([["1704067260.000000000"]]),
                1 => json!([["1704067320.000000000"]]),
                _ => json!([[null]]),
            };
            return MockResp::json(200, &json!({ "statementHandle": "h-max", "data": max_val }));
        }
        if sql.contains("_dr_tie_cnt") {
            let tie = match cur_phase {
                0 => json!([["1", "2"]]),
                _ => json!([["1", "3"]]),
            };
            return MockResp::json(200, &json!({ "statementHandle": "h-tie", "data": tie }));
        }
        let rows = if cur_phase == 0 {
            json!([["1", "1704067200.000000000"], ["2", "1704067260.000000000"]])
        } else {
            json!([["3", "1704067320.000000000"]])
        };
        MockResp::json(200, &json!({
            "statementHandle": format!("h-inc-{cur_phase}"),
            "resultSetMetaData": { "partitionInfo": [{ "rowCount": rows.as_array().unwrap().len() }] },
            "data": rows
        }))
    });

    let mut cfg = base_source_cfg(&srv.url(), &pem, Some("EVENTS"));
    cfg.watermark_column = Some("updated_at".into());
    let mut src = SnowflakeSource::from_config(&cfg, 1).expect("source");
    let tbl = TableId::with_catalog("ANALYTICS", "PUBLIC", "EVENTS");
    let spec = src.table_spec(&tbl).expect("spec");

    // Run 1: initial incremental load
    src.configure_incremental_from(&tbl, None).unwrap();
    let hw1 = src.incremental_high_water(&tbl).unwrap().expect("hw1");
    let (sp1, cur1) = src.next_split(&spec, None, 1000).unwrap().expect("split 1");
    assert!(src.extract_incremental_resume_cursor(&cur1).is_none());
    let b1: Vec<_> = src.read_split(&spec, &sp1).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b1[0].num_rows(), 2);
    assert!(src.next_split(&spec, Some(&cur1), 1000).unwrap().is_none());

    // Run 2: delta after hw1
    phase.store(1, Ordering::SeqCst);
    src.configure_incremental_from(&tbl, Some(&hw1)).unwrap();
    let hw2 = src.incremental_high_water(&tbl).unwrap().expect("hw2");
    assert_ne!(hw1, hw2);
    let (sp2, _) = src.next_split(&spec, None, 1000).unwrap().expect("split 2");
    let b2: Vec<_> = src.read_split(&spec, &sp2).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b2[0].num_rows(), 1);
    assert_eq!(b2[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);

    // Run 3: no new rows -> next_split short-circuits without SELECT
    phase.store(2, Ordering::SeqCst);
    src.configure_incremental_from(&tbl, Some(&hw2)).unwrap();
    let hw3 = src.incremental_high_water(&tbl).unwrap().expect("hw3");
    assert_eq!(hw3, hw2);
    assert!(src.next_split(&spec, None, 1000).unwrap().is_none());

    let log = seen_sql.lock().unwrap();
    assert!(log.iter().any(|s| s.contains("WHERE \"updated_at\" >= TO_TIMESTAMP_NTZ('2024-01-01T00:01:00')")
        && s.contains("AND \"updated_at\" <= TO_TIMESTAMP_NTZ('2024-01-01T00:02:00')")
        && s.contains("ORDER BY \"updated_at\" ASC, \"id\" ASC")));
}

#[test]
fn sink_direct_sql_ddl_append_overwrite_upsert_delete_and_deterministic_request_id() {
    let (_, pem) = gen_ephemeral_rsa();
    let log = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let created = Arc::new(AtomicBool::new(false));
    let (lg, cr) = (Arc::clone(&log), Arc::clone(&created));

    let srv = MockHttpServer::start(move |req| {
        let sql = extract_sql(&req);
        lg.lock().unwrap().push((req.path.clone(), sql.clone()));
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            let data = if cr.load(Ordering::SeqCst) {
                json!([["id", "NUMBER", "NO", "38", "0"], ["name", "VARCHAR", "YES", null, null]])
            } else {
                json!([])
            };
            return MockResp::json(200, &json!({ "statementHandle": "h-meta", "data": data }));
        }
        if sql.starts_with("CREATE TABLE") {
            cr.store(true, Ordering::SeqCst);
        }
        MockResp::json(200, &json!({ "statementHandle": "h-ok", "data": [] }))
    });

    let cfg = base_sink_cfg(&srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "ORDERS");
    let mut sink = SnowflakeSink::from_config(&cfg, &tid, &["id".into()], 3).expect("sink");
    let caps = TransactionalTableSink::capabilities(&sink);
    assert_eq!(caps.commit_guarantee, CommitGuarantee::IdempotentReplay);
    assert!(caps.supports_upsert && caps.supports_delete_by_key && caps.supports_online_ddl);

    let keyless_sink = SnowflakeSink::from_config(&cfg, &tid, &[], 3).expect("keyless");
    assert!(!TransactionalTableSink::capabilities(&keyless_sink).supports_upsert);

    // Online DDL: inspect(None) -> CreateTable -> inspect(Some) -> Evolve
    assert!(sink.inspect_table(&tid).unwrap().is_none());
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        with_logical_type(Field::new("payload", DataType::Utf8View, true), LogicalType::Variant),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&sc), pk_columns: vec!["id".into()] }).unwrap();
    assert!(sink.inspect_table(&tid).unwrap().is_some());
    sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![
        ColumnEvolution::AddColumn { field: Field::new("score", DataType::Float64, true) },
        ColumnEvolution::RelaxNullable { name: "name".into() },
    ])).unwrap();

    // Append with max_sql_rows_per_stmt = 2 (3 rows -> 2 INSERT statements with PARSE_JSON)
    let rb_app = RecordBatch::try_new(
        Arc::clone(&sc),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec![Some("a'b"), Some("c\\d"), None])),
            Arc::new(StringViewArray::from(vec![Some("{\"k\":1}"), Some("{\"k\":2}"), Some("{\"k\":3}")])),
        ],
    ).unwrap();
    sink.begin_epoch("txn_app_1", 1, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&rb_app)).unwrap(), 3);
    let tok1 = sink.prepare_epoch("txn_app_1", 1).unwrap();
    let rc1 = sink.commit_epoch(&tok1).unwrap();
    assert_eq!(rc1.physical_rows_written, 3);

    // OverwriteTable -> TRUNCATE + INSERT
    sink.begin_epoch("txn_ovw_2", 2, WriteMode::OverwriteTable).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb_app.slice(0, 1))).unwrap();
    let tok2 = sink.prepare_epoch("txn_ovw_2", 2).unwrap();
    assert_eq!(sink.commit_epoch(&tok2).unwrap().physical_rows_written, 1);

    // Mixed Upsert (with duplicate PK 1 -> last-write-wins) + DeleteByKey(pk=2) -> atomic MERGE INTO
    let sc_simple = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let rb_up = RecordBatch::try_new(
        Arc::clone(&sc_simple),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 4])),
            Arc::new(StringViewArray::from(vec!["old", "new", "four"])),
        ],
    ).unwrap();
    let rb_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![2]))],
    ).unwrap();
    sink.begin_epoch("txn_mrg_3", 3, WriteMode::Upsert).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Upsert { batch: &rb_up, changed_cols_mask: None }).unwrap(), 3);
    assert_eq!(sink.write_op(SinkWriteOp::DeleteByKey(&rb_del)).unwrap(), 1);
    let tok3 = sink.prepare_epoch("txn_mrg_3", 3).unwrap();
    assert_eq!(sink.commit_epoch(&tok3).unwrap().physical_rows_written, 4);

    // Pure DeleteByKey -> DELETE FROM ... WHERE "id" IN (9)
    let rb_del2 = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![9]))],
    ).unwrap();
    sink.begin_epoch("txn_del_4", 4, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&rb_del2)).unwrap();
    let tok4 = sink.prepare_epoch("txn_del_4", 4).unwrap();
    assert_eq!(sink.commit_epoch(&tok4).unwrap().physical_rows_written, 1);

    let entries = log.lock().unwrap();
    assert!(entries.iter().any(|(_, s)| s.contains("CREATE TABLE IF NOT EXISTS \"ANALYTICS\".\"PUBLIC\".\"ORDERS\"")));
    assert!(entries.iter().any(|(_, s)| s.contains("ALTER TABLE \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" ADD COLUMN \"score\" FLOAT")));
    assert!(entries.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_app_1", 0))
        && s.contains("PARSE_JSON($3)") && s.contains("'a''b'") && s.contains("'c\\\\d'")));
    assert!(entries.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_app_1", 1))
        && s.starts_with("INSERT INTO")));
    assert!(entries.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_ovw_2", 0))
        && s.starts_with("TRUNCATE TABLE")));
    assert!(entries.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_mrg_3", 0))
        && s.contains("MERGE INTO \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" AS t")
        && s.contains("WHEN MATCHED AND s.\"_dr_op\" = 1 THEN DELETE")
        && !s.contains("'old'") && s.contains("'new'")));
    assert!(entries.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_del_4", 0))
        && s.contains("DELETE FROM \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" WHERE \"id\" IN (9)")));
}

#[test]
fn sink_external_s3_stage_parquet_copy_merge_and_abort_cleanup() {
    let (_, pem) = gen_ephemeral_rsa();
    let (s3_srv, s3_store) = start_mock_s3();
    let sf_sqls = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let sf_log = Arc::clone(&sf_sqls);
    let sf_srv = MockHttpServer::start(move |req| {
        sf_log.lock().unwrap().push((req.path.clone(), extract_sql(&req)));
        MockResp::json(200, &json!({ "statementHandle": "h-stg", "data": [] }))
    });

    let cfg = base_sink_cfg(
        &sf_srv.url(),
        &pem,
        SnowflakeLoadMode::ExternalS3Stage,
        Some(base_s3_spec(&s3_srv.url())),
    );
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "ORDERS");
    let mut sink = SnowflakeSink::from_config(&cfg, &tid, &["id".into()], 9).expect("s3 stage sink");
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let rb1 = RecordBatch::try_new(Arc::clone(&sc), vec![Arc::new(Int64Array::from(vec![10, 11])), Arc::new(StringViewArray::from(vec!["a", "b"]))]).unwrap();
    let rb2 = RecordBatch::try_new(Arc::clone(&sc), vec![Arc::new(Int64Array::from(vec![12])), Arc::new(StringViewArray::from(vec!["c"]))]).unwrap();

    // 1. Append -> parallel Parquet upload + direct COPY INTO
    sink.begin_epoch("txn_s3_app", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb1)).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb2)).unwrap();
    let tok_app = sink.prepare_epoch("txn_s3_app", 1).unwrap();
    assert_eq!(s3_store.lock().unwrap().live.len(), 2, "2 parquet parts staged in S3");
    let rc_app = sink.commit_epoch(&tok_app).unwrap();
    assert_eq!(rc_app.physical_rows_written, 3);

    // 2. Upsert + Delete -> Zstd Parquet with _dr_op: i8 -> transient stg -> COPY -> MERGE -> DROP
    let rb_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![11]))],
    ).unwrap();
    sink.begin_epoch("txn_s3_mrg", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb1, changed_cols_mask: None }).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&rb_del)).unwrap();
    let tok_mrg = sink.prepare_epoch("txn_s3_mrg", 2).unwrap();

    // Decode uploaded Parquet bytes directly from mock S3 and verify _dr_op values!
    {
        let st = s3_store.lock().unwrap();
        let mut ops_seen = Vec::new();
        for (k, bytes) in &st.live {
            assert!(k.contains("_deltaring_stage/txn_s3_mrg/part_"));
            let rdr = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes.clone())).unwrap().build().unwrap();
            for b in rdr {
                let b = b.unwrap();
                let op_col = b.column_by_name("_dr_op").unwrap().as_any().downcast_ref::<Int8Array>().unwrap();
                ops_seen.extend((0..op_col.len()).map(|i| op_col.value(i)));
            }
        }
        ops_seen.sort();
        assert_eq!(ops_seen, vec![0, 0, 1], "expected 2 upserts (0) + 1 delete (1) in Parquet");
    }
    assert_eq!(sink.commit_epoch(&tok_mrg).unwrap().physical_rows_written, 3);

    // 3. abort_by_label deletes uncommitted staged S3 objects (both with token and tokenless list_prefix)
    sink.begin_epoch("txn_s3_abort", 3, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb1)).unwrap();
    let tok_ab = sink.prepare_epoch("txn_s3_abort", 3).unwrap();
    assert_eq!(s3_store.lock().unwrap().live.len(), 1);
    sink.abort_by_label("txn_s3_abort", Some(&tok_ab)).unwrap();
    assert!(s3_store.lock().unwrap().live.is_empty(), "abort_by_label must delete uncommitted S3 objects");

    // Tokenless abort recovery via S3 list_prefix
    sink.begin_epoch("txn_s3_crash", 4, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb2)).unwrap();
    let _ = sink.prepare_epoch("txn_s3_crash", 4).unwrap();
    assert_eq!(s3_store.lock().unwrap().live.len(), 1);
    sink.abort_by_label("txn_s3_crash", None).unwrap();
    assert!(s3_store.lock().unwrap().live.is_empty());

    let sqls = sf_sqls.lock().unwrap();
    assert!(sqls.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_s3_app", 0))
        && s.contains("COPY INTO \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" (\"id\", \"name\") FROM (SELECT $1:\"id\"::NUMBER(38,0), $1:\"name\"::VARCHAR FROM @MY_S3_STAGE/_deltaring_stage/txn_s3_app/) FILE_FORMAT = (TYPE = PARQUET)")));
    assert!(sqls.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_s3_mrg", 0))
        && s.contains("CREATE TRANSIENT TABLE IF NOT EXISTS \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_s3_mrg\"")));
    assert!(sqls.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_s3_mrg", 1))
        && s.contains("COPY INTO \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_s3_mrg\"")));
    assert!(sqls.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_s3_mrg", 2))
        && s.contains("MERGE INTO \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" AS t USING (SELECT \"id\"::NUMBER(38,0) AS \"id\", \"name\"::VARCHAR AS \"name\", \"_dr_op\" FROM \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_s3_mrg\" QUALIFY ROW_NUMBER() OVER (PARTITION BY \"id\" ORDER BY \"_dr_seq\" DESC) = 1) AS s ON EQUAL_NULL(t.\"id\", s.\"id\")")));
    assert!(sqls.iter().any(|(p, s)| p.contains(&deterministic_request_id("txn_s3_mrg", 3))
        && s.contains("DROP TABLE IF EXISTS \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_s3_mrg\"")));
}

#[test]
fn reconcile_from_sink_config_and_live_doctor_with_secret_scrubbing() {
    let (_, pem) = gen_ephemeral_rsa();
    let (s3_srv, _) = start_mock_s3();
    let sf_srv = MockHttpServer::start(move |req| {
        let sql = extract_sql(&req);
        if sql.contains("CURRENT_WAREHOUSE()") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-ctx",
                "data": [["COMPUTE_WH", "ETL_ROLE", "ANALYTICS", "PUBLIC"]]
            }));
        }
        if sql.starts_with("LIST @MY_S3_STAGE") {
            return MockResp::json(200, &json!({ "statementHandle": "h-list", "data": [["s3://bucket/a.parquet"]] }));
        }
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-cols",
                "data": [["id", "NUMBER", "NO", "38", "0"], ["name", "VARCHAR", "YES", null, null]]
            }));
        }
        if sql.contains("WHERE \"id\" IN (42)") {
            return MockResp::json(200, &json!({ "statementHandle": "h-pk", "data": [["42", "reconciled"]] }));
        }
        MockResp::json(200, &json!({
            "statementHandle": "h-rec",
            "resultSetMetaData": { "partitionInfo": [{ "rowCount": 1 }] },
            "data": [["42", "reconciled"]]
        }))
    });

    // 1. Reconcile readback via from_sink_config + read_rows_by_pks
    let sink_cfg = base_sink_cfg(
        &sf_srv.url(),
        &pem,
        SnowflakeLoadMode::ExternalS3Stage,
        Some(base_s3_spec(&s3_srv.url())),
    );
    let target = TableId::new("public", "orders");
    let mut rec_src = SnowflakeSource::from_sink_config(&sink_cfg, &target, &["id".into()], 5).expect("reconcile src");
    assert_eq!(rec_src.list_tables(&NamespaceFilter::default()).unwrap(), vec![target.clone()]);
    let spec = rec_src.table_spec(&target).expect("spec");
    let (sp, _) = rec_src.next_split(&spec, None, 100).unwrap().expect("split");
    let batches: Vec<_> = rec_src.read_split(&spec, &sp).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(batches[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "reconciled");

    let pk_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![42]))],
    ).unwrap();
    let by_pk = rec_src.read_rows_by_pks(&spec, &pk_rb).unwrap().expect("by_pk");
    assert_eq!(by_pk[0].num_rows(), 1);

    // 2. Live Doctor (source + sink external_s3_stage)
    let scrub = |s: String| s.replace("SECRET_TEST_VAL", "***").replace("BEGIN PRIVATE KEY", "***");
    let src_cfg = base_source_cfg(&sf_srv.url(), &pem, Some("ORDERS"));
    let mut src_checks = Vec::new();
    check_snowflake_source(&src_cfg, &mut src_checks, &scrub);
    assert_eq!(src_checks.len(), 3);
    assert!(src_checks.iter().all(|c| c.status == DoctorStatus::Pass), "src_checks: {src_checks:?}");

    let mut sink_checks = Vec::new();
    check_snowflake_sink(&sink_cfg, &mut sink_checks, &scrub);
    assert_eq!(sink_checks.len(), 5);
    assert!(sink_checks.iter().all(|c| c.status == DoctorStatus::Pass), "sink_checks: {sink_checks:?}");
    for c in &sink_checks {
        assert!(!c.detail.contains("BEGIN PRIVATE KEY") && !c.detail.contains("SECRET_TEST_VAL"));
    }

    // 3. Doctor secret scrubbing on failure
    let mut bad_cfg = src_cfg.clone();
    bad_cfg.private_key_pem = Some(RedactedString::new(concat!(
        "-----BEGIN ",
        "PRIVATE KEY-----BAD_SECRET_TEST_VAL"
    )));
    let mut bad_checks = Vec::new();
    check_snowflake_source(&bad_cfg, &mut bad_checks, &scrub);
    assert_eq!(bad_checks.len(), 1);
    assert_eq!(bad_checks[0].status, DoctorStatus::Fail);
    assert!(!bad_checks[0].detail.contains("SECRET_TEST_VAL"));
}

#[test]
fn end_to_end_runner_snowflake_source_to_sink_iron_ledger_conservation() {
    let (_, pem) = gen_ephemeral_rsa();
    let sink_created = Arc::new(AtomicBool::new(false));
    let sc_flag = Arc::clone(&sink_created);
    let srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path == "/api/v2/statements/h-e2e?partition=1" {
            return MockResp::json(200, &json!({
                "data": [["3", "charlie"], ["BAD_ID", "dirty_row"]]
            }));
        }
        let sql = extract_sql(&req);
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            if sql.contains("DST_ORDERS") && !sc_flag.load(Ordering::SeqCst) {
                return MockResp::json(200, &json!({ "statementHandle": "h-m0", "data": [] }));
            }
            return MockResp::json(200, &json!({
                "statementHandle": "h-m1",
                "data": [["id", "NUMBER", "NO", "38", "0"], ["name", "VARCHAR", "YES", null, null]]
            }));
        }
        if sql.starts_with("CREATE TABLE") {
            sc_flag.store(true, Ordering::SeqCst);
            return MockResp::json(200, &json!({ "statementHandle": "h-ddl", "data": [] }));
        }
        if sql.starts_with("SELECT ") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-e2e",
                "resultSetMetaData": { "numRows": 4, "partitionInfo": [{ "rowCount": 2 }, { "rowCount": 2 }] },
                "data": [["1", "alice"], ["2", "bob"]]
            }));
        }
        MockResp::json(200, &json!({ "statementHandle": "h-dml", "data": [] }))
    });

    let src_cfg = base_source_cfg(&srv.url(), &pem, Some("SRC_ORDERS"));
    let mut sink_cfg = base_sink_cfg(&srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    sink_cfg.table_name = Some("DST_ORDERS".into());

    let src_tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "SRC_ORDERS");
    let dst_tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "DST_ORDERS");
    let mut src = SnowflakeSource::from_config(&src_cfg, 11).unwrap();
    let mut sink = SnowflakeSink::from_config(&sink_cfg, &dst_tid, &["id".into()], 11).unwrap();
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let runner_cfg = SyncRunnerConfig {
        pipeline_id: 11,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        ..SyncRunnerConfig::default()
    };

    let report = run_table_snapshot_sync(&mut src, &src_tid, &mut sink, &mut ckpt_store, None, &runner_cfg)
        .expect("e2e sync");
    assert_eq!(report.splits_committed, 2);
    assert_eq!(report.iron_ledger.source_rows, 4);
    assert_eq!(report.iron_ledger.sink_committed_rows, 3);
    assert_eq!(report.iron_ledger.aux_dlq_rows, 1);
    assert_eq!(
        report.iron_ledger.source_rows + report.iron_ledger.synthesized_rows,
        report.iron_ledger.sink_committed_rows + report.iron_ledger.filtered_rows + report.iron_ledger.aux_dlq_rows,
        "5-term Iron Ledger conservation must hold"
    );
}

#[test]
fn ordered_changelog_composite_pk_and_s3_overwrite_table() {
    let (_, pem) = gen_ephemeral_rsa();
    let (s3_srv, _) = start_mock_s3();
    let sqls = Arc::new(Mutex::new(Vec::<String>::new()));
    let s_log = Arc::clone(&sqls);
    let srv = MockHttpServer::start(move |req| {
        let sql = extract_sql(&req);
        s_log.lock().unwrap().push(sql.clone());
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-c",
                "data": [
                    ["tenant_id", "NUMBER", "NO", "38", "0"],
                    ["order_id", "NUMBER", "NO", "38", "0"],
                    ["status", "VARCHAR", "YES", null, null]
                ]
            }));
        }
        MockResp::json(200, &json!({ "statementHandle": "h-ok", "data": [["1", "10", "paid"]] }))
    });

    let sc = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Int64, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("status", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&sc),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 2])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringViewArray::from(vec!["paid", "void", "skip_dlq"])),
        ],
    ).unwrap();
    let weights = arrow_buffer::ScalarBuffer::from(vec![1i32, -1, 1]);
    let dlq = arrow_buffer::BooleanBuffer::from(vec![false, false, true]);
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3);
    let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb.clone(), Some(dlq), Some(weights)).unwrap());

    let pks = vec!["tenant_id".into(), "order_id".into()];
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "ORDERS");
    let cfg_dir = base_sink_cfg(&srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    let mut dir_sink = SnowflakeSink::from_config(&cfg_dir, &tid, &pks, 1).unwrap();
    dir_sink.begin_epoch("txn_ord_dir", 1, WriteMode::Upsert).unwrap();
    assert_eq!(dir_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap(), 2);
    let tok = dir_sink.prepare_epoch("txn_ord_dir", 1).unwrap();
    assert_eq!(dir_sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);

    // external_s3_stage OverwriteTable with Upsert -> must emit TRUNCATE TABLE BEFORE staging MERGE!
    let cfg_s3 = base_sink_cfg(&srv.url(), &pem, SnowflakeLoadMode::ExternalS3Stage, Some(base_s3_spec(&s3_srv.url())));
    let mut s3_sink = SnowflakeSink::from_config(&cfg_s3, &tid, &pks, 1).unwrap();
    s3_sink.begin_epoch("txn_s3_ovw", 2, WriteMode::OverwriteTable).unwrap();
    s3_sink.write_op(SinkWriteOp::Upsert { batch: &rb.slice(0, 1), changed_cols_mask: None }).unwrap();
    let tok2 = s3_sink.prepare_epoch("txn_s3_ovw", 2).unwrap();
    assert_eq!(s3_sink.commit_epoch(&tok2).unwrap().physical_rows_written, 1);

    // Composite PK read_rows_by_pks
    let mut src = SnowflakeSource::from_sink_config(&cfg_dir, &tid, &pks, 1).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let pk_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
        ])),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![10]))],
    ).unwrap();
    let res = src.read_rows_by_pks(&spec, &pk_rb).unwrap().unwrap();
    assert_eq!(res[0].num_rows(), 1);

    let log = sqls.lock().unwrap();
    assert!(log.iter().any(|s| s.contains("ON EQUAL_NULL(t.\"tenant_id\", s.\"tenant_id\") AND EQUAL_NULL(t.\"order_id\", s.\"order_id\")")
        && !s.contains("skip_dlq")));
    let trunc_pos = log.iter().position(|s| s.starts_with("TRUNCATE TABLE")).expect("truncate emitted");
    let stg_pos = log.iter().position(|s| s.contains("_DELTARING_STG_txn_s3_ovw")).expect("staging emitted");
    assert!(trunc_pos < stg_pos, "TRUNCATE must precede staging MERGE on OverwriteTable");
    assert!(log.iter().any(|s| s.contains("WHERE (\"tenant_id\", \"order_id\") IN ((1, 10))")));
}

#[test]
fn sql_error_422_table_discovery_and_pkcs1_pem_support() {
    let (key, _) = gen_ephemeral_rsa();
    let pkcs1_pem = key.to_pkcs1_pem(rsa::pkcs8::LineEnding::LF).unwrap().to_string();
    let srv = MockHttpServer::start(move |req| {
        let sql = extract_sql(&req);
        if sql.contains("INFORMATION_SCHEMA.TABLES") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-tbls",
                "data": [["PUBLIC", "ORDERS"], ["PUBLIC", "USERS"]]
            }));
        }
        MockResp::json(422, &json!({
            "code": "001003",
            "sqlState": "42000",
            "message": "SQL compilation error: syntax error"
        }))
    });

    let cfg = base_source_cfg(&srv.url(), &pkcs1_pem, None);
    let mut src = SnowflakeSource::from_config(&cfg, 1).expect("PKCS#1 PEM works");
    let tbls = src.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tbls.len(), 2);
    assert_eq!(tbls[0].name, "ORDERS");
    assert_eq!(tbls[1].name, "USERS");

    let err = src.client().execute_sql("BAD SQL", None).unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("422") && msg.contains("001003") && msg.contains("42000"), "err: {msg}");
}



#[test]
fn p0_p1_snowflake_security_account_url_status_url_and_202_partition_poll() {
    let (_, pem) = gen_ephemeral_rsa();

    // 1. Account normalization & TLS hostname mapping + injection rejection
    assert_eq!(normalize_snowflake_account("myorg.my_acct"), "MYORG-MY_ACCT");
    assert_eq!(normalize_snowflake_account("xy12345.us-east-1"), "XY12345");
    let mut cfg_org = base_source_cfg("", &pem, Some("T"));
    cfg_org.endpoint_override = None;
    cfg_org.account = "my_org.my_acct".into();
    assert_eq!(cfg_org.resolved_base_url(), "https://my-org-my-acct.snowflakecomputing.com");
    cfg_org.account = "evil.com@attacker".into();
    assert!(cfg_org.validate(false).is_err());

    // Malicious external_stage rejected by config validation & doctor
    let mut bad_stage_cfg = base_sink_cfg("https://acct.snowflakecomputing.com", &pem, SnowflakeLoadMode::ExternalS3Stage, None);
    bad_stage_cfg.external_stage = Some("MY_STAGE; DROP TABLE x".into());
    assert!(bad_stage_cfg.validate().is_err());

    // 2. Cross-origin statementStatusUrl rejected without sending JWT to third-party server
    let evil_hits = Arc::new(AtomicUsize::new(0));
    let eh = Arc::clone(&evil_hits);
    let evil_srv = MockHttpServer::start(move |_| {
        eh.fetch_add(1, Ordering::SeqCst);
        MockResp::json(200, &json!({ "statementHandle": "h", "data": [] }))
    });
    let evil_url = format!("{}/steal", evil_srv.url());
    let part_202_count = Arc::new(AtomicUsize::new(0));
    let p202 = Arc::clone(&part_202_count);
    let sf_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" {
            let sql = extract_sql(&req);
            if sql == "SELECT EVIL_STATUS" {
                return MockResp::json(202, &json!({
                    "statementHandle": "h-evil",
                    "statementStatusUrl": evil_url
                }));
            }
            if sql == "SELECT HUGE_ERR" {
                return MockResp::json(500, &json!({ "code": "500", "message": "Z".repeat(2000) }));
            }
            return MockResp::json(200, &json!({ "statementHandle": "h-ok", "data": [] }));
        }
        if req.method == "GET" && req.path.contains("partition=1") {
            let n = p202.fetch_add(1, Ordering::SeqCst);
            if n < 6 {
                // 6 consecutive 202 responses (exceeds old 4-iteration bug!)
                return MockResp::json(202, &json!({ "code": "333334" }));
            }
            return MockResp::json(200, &json!({ "data": [["42"]] }));
        }
        MockResp::empty(404)
    });

    let cfg = base_source_cfg(&sf_srv.url(), &pem, Some("T"));
    let client = SnowflakeClient::from_source_config(&cfg).unwrap();
    // Redacted Debug never leaks private_key_pem or JWT
    let _ = client.mint_jwt().unwrap();
    let dbg = format!("{client:?}");
    assert!(!dbg.contains("BEGIN PRIVATE KEY"), "SnowflakeClient Debug leaked PEM: {dbg}");
    assert!(dbg.contains("REDACTED"));

    let err_ss = client.execute_sql("SELECT EVIL_STATUS", None).unwrap_err();
    assert!(err_ss.to_string().contains("cross-origin"), "must reject cross-origin statementStatusUrl: {err_ss}");
    assert_eq!(evil_hits.load(Ordering::SeqCst), 0);

    let err_big = client.execute_sql("SELECT HUGE_ERR", None).unwrap_err().to_string();
    assert!(err_big.len() < 700, "Snowflake error snippet must be capped <= 512B: len={}", err_big.len());

    let part_rows = client.fetch_partition("h-part", 1).expect("6 x 202 partition polling must succeed");
    assert_eq!(part_rows, vec![vec![Some("42".to_string())]]);
    assert_eq!(part_202_count.load(Ordering::SeqCst), 7);
}

#[test]
fn p0_p1_snowflake_uppercase_casing_retry_abort_watermark_and_multipartition_regressions() {
    let (_, pem) = gen_ephemeral_rsa();
    let (s3_srv, s3_store) = start_mock_s3();
    let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let seen_bg = Arc::clone(&seen);
    let fail_stmt1_once = Arc::new(AtomicBool::new(true));
    let fs1 = Arc::clone(&fail_stmt1_once);

    let sf_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.contains("/statements/h-list?partition=1") {
            return MockResp::json(200, &json!({ "data": [["PUBLIC", "TBL_B"]] }));
        }
        if req.method == "GET" && req.path.contains("/statements/h-pk?partition=1") {
            return MockResp::json(200, &json!({ "data": [["2", "beta", "1704067260.123456789"]] }));
        }
        let sql = extract_sql(&req);
        seen_bg.lock().unwrap().push((req.path.clone(), sql.clone()));
        if sql.contains("INFORMATION_SCHEMA.TABLES") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-list",
                "resultSetMetaData": { "partitionInfo": [{ "rowCount": 1 }, { "rowCount": 1 }] },
                "data": [["PUBLIC", "TBL_A"]]
            }));
        }
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            // Standard UPPERCASE Snowflake columns + TABLE_SCHEMA/TABLE_NAME
            return MockResp::json(200, &json!({
                "statementHandle": "h-meta",
                "data": [
                    ["ID", "NUMBER", "NO", "38", "0", "PUBLIC", "ORDERS"],
                    ["NAME", "VARCHAR", "YES", null, null, "PUBLIC", "ORDERS"],
                    ["UPDATED_AT", "TIMESTAMP_NTZ", "YES", null, null, "PUBLIC", "ORDERS"]
                ]
            }));
        }
        if sql.contains("SELECT MAX(") {
            // Empty table returns NULL max
            return MockResp::json(200, &json!({ "statementHandle": "h-max", "data": [[null]] }));
        }
        if sql.contains("WHERE \"ID\" IN") {
            return MockResp::json(200, &json!({
                "statementHandle": "h-pk",
                "resultSetMetaData": { "partitionInfo": [{ "rowCount": 1 }, { "rowCount": 1 }] },
                "data": [["1", "alpha", "1704067260.000000000"]]
            }));
        }
        // Fail 2nd INSERT chunk once with 422 (non-auto-retried by client) to test commit_epoch resume + retry=true
        if sql.starts_with("INSERT INTO") && req.path.contains(&deterministic_request_id("txn_retry_sf", 1))
            && fs1.swap(false, Ordering::SeqCst)
        {
            return MockResp::json(422, &json!({ "code": "000604", "message": "temporary fail" }));
        }
        MockResp::json(200, &json!({ "statementHandle": "h-ok", "data": [] }))
    });

    // 1. UPPERCASE Snowflake columns matched cleanly from lowercase Arrow input + commit_epoch retry resumes at stmt 1 with &retry=true
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "orders");
    let mut sink_cfg = base_sink_cfg(&sf_srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    sink_cfg.table_name = Some("orders".into());
    sink_cfg.max_sql_rows_per_stmt = 1;
    let mut sink = SnowflakeSink::from_config(&sink_cfg, &tid, &["id".into()], 1).unwrap();
    let _ = sink.inspect_table(&tid).unwrap().expect("inspect uppercase table");

    let lower_sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&lower_sc),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(StringViewArray::from(vec!["a", "b"]))],
    ).unwrap();
    sink.begin_epoch("txn_retry_sf", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("txn_retry_sf", 1).unwrap();
    assert!(sink.commit_epoch(&tok).is_err(), "stmt 1 fails once");
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2, "retry resumes at stmt 1");

    // Upsert with lowercase input against UPPERCASE Snowflake target emits "ID", "NAME", EQUAL_NULL(t."ID", s."ID")
    sink.begin_epoch("txn_upper_mrg", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    let tok_m = sink.prepare_epoch("txn_upper_mrg", 2).unwrap();
    sink.commit_epoch(&tok_m).unwrap();

    // 2. ExternalS3Stage abort_by_label drops leaked _DELTARING_STG_<label>
    let s3_cfg = base_sink_cfg(&sf_srv.url(), &pem, SnowflakeLoadMode::ExternalS3Stage, Some(base_s3_spec(&s3_srv.url())));
    let mut s3_sink = SnowflakeSink::from_config(&s3_cfg, &tid, &["id".into()], 1).unwrap();
    s3_sink.begin_epoch("txn_drop_stg", 3, WriteMode::Upsert).unwrap();
    s3_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    let tok_ab = s3_sink.prepare_epoch("txn_drop_stg", 3).unwrap();
    s3_sink.abort_by_label("txn_drop_stg", Some(&tok_ab)).unwrap();
    assert!(s3_store.lock().unwrap().live.is_empty());

    // 3. Source: multi-partition list_tables & read_rows_by_pks, reject IncrementalBatch w/o wm, empty-table incremental_empty, nanosecond watermark & SQLi rejection
    let src_no_wm_cfg = base_source_cfg(&sf_srv.url(), &pem, None);
    let mut src_no_wm = SnowflakeSource::from_config(&src_no_wm_cfg, 1).unwrap();
    assert!(src_no_wm.configure_incremental_from(&tid, None).is_err());
    let tbls = src_no_wm.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tbls.len(), 2, "list_tables must iterate partition 1..N");

    let spec = src_no_wm.table_spec(&tid).unwrap();
    let pk_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    ).unwrap();
    let by_pk = src_no_wm.read_rows_by_pks(&spec, &pk_rb).unwrap().unwrap();
    assert_eq!(by_pk[0].num_rows(), 2, "read_rows_by_pks must iterate all partitions");

    // Empty table Run 1 sets incremental_empty=true -> next_split returns None without scanning!
    let mut wm_cfg = base_source_cfg(&sf_srv.url(), &pem, Some("ORDERS"));
    wm_cfg.watermark_column = Some("updated_at".into());
    let mut wm_src = SnowflakeSource::from_config(&wm_cfg, 1).unwrap();
    wm_src.configure_incremental_from(&tid, None).unwrap();
    assert!(wm_src.incremental_high_water(&tid).unwrap().is_none());
    assert!(wm_src.next_split(&spec, None, 100).unwrap().is_none(), "empty table must short-circuit next_split");

    // Watermark literal validation & nanosecond precision
    assert!(deltaring_connectors::snowflake::sql::try_format_watermark_sql_literal("1 OR 1=1", &DataType::Int64).is_err());
    let ns_lit = deltaring_connectors::snowflake::sql::try_format_watermark_sql_literal(
        "1704067260.123456789",
        &DataType::Timestamp(TimeUnit::Microsecond, None),
    ).unwrap();
    assert_eq!(ns_lit, "TO_TIMESTAMP_NTZ('2024-01-01T00:01:00.123456789')");

    let log = seen.lock().unwrap();
    let rid0 = deterministic_request_id("txn_retry_sf", 0);
    let rid1 = deterministic_request_id("txn_retry_sf", 1);
    assert_eq!(log.iter().filter(|(p, _)| p.contains(&rid0)).count(), 1, "stmt 0 must NOT re-execute on commit_epoch retry");
    assert!(log.iter().any(|(p, _)| p.contains(&rid1) && p.contains("retry=true")), "retried stmt 1 must send &retry=true");
    assert!(log.iter().any(|(_, s)| s.contains("INSERT INTO \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" (\"ID\", \"NAME\")")), "Append must use canonical UPPERCASE Snowflake identifiers");
    assert!(log.iter().any(|(_, s)| s.contains("ON EQUAL_NULL(t.\"ID\", s.\"ID\")")), "MERGE must use canonical UPPERCASE PK with EQUAL_NULL");
    assert!(log.iter().any(|(_, s)| s.contains("DROP TABLE IF EXISTS \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_drop_stg\"")), "abort_by_label must drop transient staging table");
}


#[test]
fn p1_snowflake_s3_stage_parallel_upload_rollback_cancels_and_cleans_prefix() {
    let (_, pem) = gen_ephemeral_rsa();
    let put_count = Arc::new(AtomicUsize::new(0));
    let pc = Arc::clone(&put_count);
    let live = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let live_bg = Arc::clone(&live);

    // Mock S3 where PUT #2 fails with 500 AFTER PUT #1 succeeded (and simulates partial server persistence)
    let s3_srv = MockHttpServer::start(move |req| {
        let (path_only, query) = req.path.split_once('?').unwrap_or((&req.path, ""));
        let mut g = live_bg.lock().unwrap();
        if req.method == "GET" && query.contains("list-type=2") {
            let pfx = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("prefix="))
                .map(|v| v.replace("%2F", "/").replace("%2f", "/"))
                .unwrap_or_default();
            let mut items = String::new();
            for (k, v) in g.iter().filter(|(k, _)| k.starts_with(&pfx)) {
                items.push_str(&format!("<Contents><Key>{k}</Key><Size>{}</Size></Contents>", v.len()));
            }
            return MockResp::xml(
                200,
                format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>{items}</ListBucketResult>"),
            );
        }
        let key = path_only.trim_start_matches("/sf-stage-bucket/").to_string();
        match req.method.as_str() {
            "PUT" => {
                let n = pc.fetch_add(1, Ordering::SeqCst);
                // Persist even on the failing PUT to simulate timeout-after-server-persistence!
                g.insert(key, req.body);
                if n == 1 {
                    return MockResp::empty(500);
                }
                MockResp::empty(200)
            }
            "DELETE" => {
                g.remove(&key);
                MockResp::empty(204)
            }
            _ => MockResp::empty(404),
        }
    });
    let sf_srv = MockHttpServer::start(|_| MockResp::json(200, &json!({ "statementHandle": "h", "data": [] })));

    let cfg = base_sink_cfg(
        &sf_srv.url(),
        &pem,
        SnowflakeLoadMode::ExternalS3Stage,
        Some(base_s3_spec(&s3_srv.url())),
    );
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "ORDERS");
    let mut sink = SnowflakeSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    sink.begin_epoch("txn_s3_rb", 1, WriteMode::Append).unwrap();
    for _ in 0..4 {
        sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    }
    assert!(sink.prepare_epoch("txn_s3_rb", 1).is_err(), "partial S3 failure must fail prepare_epoch");
    assert!(
        live.lock().unwrap().is_empty(),
        "upload_parquet_parallel rollback must delete both confirmed & server-persisted timed-out objects"
    );
}

#[test]
fn r1_wavec_snowflake_p0_p1_regressions() {
    use deltaring_connectors::snowflake::sql::{
        render_copy_into_parquet_sql, try_render_copy_into_parquet_sql,
    };

    // --- P0 #1: Trailing `/` delimiter in COPY INTO + strict sibling-safe prefix filtering ---
    let sql_try = try_render_copy_into_parquet_sql(
        "ANALYTICS",
        "PUBLIC",
        "ORDERS",
        "@MY_STAGE",
        "_deltaring_stage/deltaring_p1_t0_e1",
    )
    .unwrap();
    assert!(
        sql_try.contains("FROM @MY_STAGE/_deltaring_stage/deltaring_p1_t0_e1/ FILE_FORMAT"),
        "COPY INTO must append trailing '/' when stage_prefix is non-empty: {sql_try}"
    );
    let sql_fallback = render_copy_into_parquet_sql(
        "ANALYTICS",
        "PUBLIC",
        "ORDERS",
        "MY STAGE",
        "_deltaring_stage/deltaring_p1_t0_e1",
    );
    assert!(
        sql_fallback.contains("/_deltaring_stage/deltaring_p1_t0_e1/ FILE_FORMAT"),
        "fallback render_copy_into_parquet_sql must also append trailing '/': {sql_fallback}"
    );

    // Pre-populate S3 with prefix-overlapping siblings `_e1_r1/` and `_e10/`
    let (_, pem) = gen_ephemeral_rsa();
    let put_count = Arc::new(AtomicUsize::new(0));
    let pc = Arc::clone(&put_count);
    let fail_second_put = Arc::new(AtomicBool::new(true));
    let f2p = Arc::clone(&fail_second_put);
    let live = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    {
        let mut g = live.lock().unwrap();
        g.insert("_deltaring_stage/deltaring_p1_t0_e1_r1/part_0000.parquet".into(), b"sib-r1".to_vec());
        g.insert("_deltaring_stage/deltaring_p1_t0_e10/part_0000.parquet".into(), b"sib-e10".to_vec());
    }
    let live_bg = Arc::clone(&live);
    let s3_srv = MockHttpServer::start(move |req| {
        let (path_only, query) = req.path.split_once('?').unwrap_or((&req.path, ""));
        let mut g = live_bg.lock().unwrap();
        if req.method == "GET" && query.contains("list-type=2") {
            let pfx = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("prefix="))
                .map(|v| v.replace("%2F", "/").replace("%2f", "/"))
                .unwrap_or_default();
            let mut items = String::new();
            for (k, v) in g.iter().filter(|(k, _)| k.starts_with(&pfx)) {
                items.push_str(&format!("<Contents><Key>{k}</Key><Size>{}</Size></Contents>", v.len()));
            }
            return MockResp::xml(
                200,
                format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>{items}</ListBucketResult>"),
            );
        }
        let key = path_only.trim_start_matches("/sf-stage-bucket/").to_string();
        match req.method.as_str() {
            "PUT" => {
                let n = pc.fetch_add(1, Ordering::SeqCst);
                g.insert(key, req.body);
                if n == 1 && f2p.swap(false, Ordering::SeqCst) {
                    return MockResp::empty(500);
                }
                MockResp::empty(200)
            }
            "DELETE" => {
                g.remove(&key);
                MockResp::empty(204)
            }
            _ => MockResp::empty(404),
        }
    });

    // Real dynamic-Huffman gzip payload for P0 #2 (partition=1) + 65 MiB gzip bomb (partition=2)
    let dyn_gz_part1 = hex::decode(
        "1F8B08000000000004004D8CC97283301044FF65CE88021C92C02DFBBEC7CE82380C4260052111219B60\
         97FF3DB22FC9A55F4DD7EB5943891621CD320883103C402918770C233F0E1CD7141A0A298525850DE4DE\
         D68B5C5FE8C26592F849FCDF1AFEAC89EB191A2D1D037FF7DC6916EBDE991905A4E0512876C928E46E97\
         7BA0B4E59042392A6C0523F34555B5A848AFF450496C38E9D058618556A45E898E185E1BDEF7DBBBC351\
         6A2C49104693BD78FFE0302158B09257F55C7C35B255BAFB36BD5D2C879F71458E8E4F4ECFCE2F2EAFAE\
         6F6EEFEE1F1E9F9E5F5EA7B3B7F78F4FD8FC025E2B4EE216010000",
    )
    .unwrap();
    // Build a genuine 65 MiB fixed-Huffman RLE gzip bomb (~430 KiB compressed)
    let bomb_gz = {
        fn pb(out: &mut Vec<u8>, buf: &mut u64, bits: &mut u8, val: u32, n: u8) {
            *buf |= u64::from(val) << *bits;
            *bits += n;
            while *bits >= 8 {
                out.push((*buf & 0xFF) as u8);
                *buf >>= 8;
                *bits -= 8;
            }
        }
        let target = 65 * 1024 * 1024usize;
        let (mut def, mut buf, mut bits) = (Vec::new(), 0u64, 0u8);
        pb(&mut def, &mut buf, &mut bits, 1, 1);
        pb(&mut def, &mut buf, &mut bits, 1, 2);
        let lit_a = ((0x30u16 + u16::from(b'A')).reverse_bits() >> 8) as u32;
        let sym285 = (0b1100_0101u16.reverse_bits() >> 8) as u32;
        pb(&mut def, &mut buf, &mut bits, lit_a, 8);
        let mut rem = target - 1;
        while rem >= 258 {
            pb(&mut def, &mut buf, &mut bits, sym285, 8);
            pb(&mut def, &mut buf, &mut bits, 0, 5);
            rem -= 258;
        }
        while rem > 0 {
            pb(&mut def, &mut buf, &mut bits, lit_a, 8);
            rem -= 1;
        }
        pb(&mut def, &mut buf, &mut bits, 0, 7);
        if bits > 0 {
            def.push((buf & 0xFF) as u8);
        }
        let mut gz = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255];
        gz.extend_from_slice(&def);
        gz.extend_from_slice(&[0u8; 8]); // bomb guard fires long before trailer
        gz
    };

    let sf_log = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let sf_log_bg = Arc::clone(&sf_log);
    let dyn_gz_bg = dyn_gz_part1.clone();
    let bomb_gz_bg = bomb_gz.clone();
    let sf_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.path.contains("/statements/h-gz?partition=1") {
            return MockResp {
                status: 200,
                headers: vec![
                    ("Content-Type".into(), "application/json".into()),
                    ("Content-Encoding".into(), "gzip".into()),
                ],
                body: dyn_gz_bg.clone(),
            };
        }
        if req.method == "GET" && req.path.contains("/statements/h-gz?partition=2") {
            return MockResp {
                status: 200,
                headers: vec![
                    ("Content-Type".into(), "application/json".into()),
                    ("Content-Encoding".into(), "gzip".into()),
                ],
                body: bomb_gz_bg.clone(),
            };
        }
        let sql = extract_sql(&req);
        sf_log_bg.lock().unwrap().push((req.path.clone(), sql.clone()));
        if sql == "SELECT UTF8_STATUS_URL" {
            return MockResp::json(
                202,
                &json!({ "statementHandle": "h-utf8", "statementStatusUrl": "123456€" }),
            );
        }
        if req.method == "GET" && req.path.contains("123456") {
            return MockResp::json(200, &json!({ "statementHandle": "h-utf8", "data": [["ok"]] }));
        }
        if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            return MockResp::json(
                200,
                &json!({
                    "statementHandle": "h-meta",
                    "data": [
                        ["ID", "NUMBER", "NO", "38", "0", "PUBLIC", "ORDERS"],
                        ["NAME", "VARCHAR", "NO", null, null, "PUBLIC", "ORDERS"],
                        ["PRICE", "NUMBER", "YES", "10", "2", "PUBLIC", "ORDERS"],
                        ["META", "VARIANT", "YES", null, null, "PUBLIC", "ORDERS"]
                    ]
                }),
            );
        }
        if sql.starts_with("SELECT MAX(") {
            return MockResp::json(200, &json!({ "statementHandle": "h-max", "data": [["103"]] }));
        }
        if sql.contains("_dr_tie_cnt") {
            return MockResp::json(200, &json!({ "statementHandle": "h-tie", "data": [["1", "103"]] }));
        }
        if sql.starts_with("SELECT ") && sql.contains("FROM \"ANALYTICS\".\"PUBLIC\".\"ORDERS\"") {
            return MockResp::json(
                200,
                &json!({
                    "statementHandle": "h-gz",
                    "resultSetMetaData": { "partitionInfo": [{ "rowCount": 1 }, { "rowCount": 3 }] },
                    "data": [["100", "zero", "1.00", "{\"k\":\"0\"}"]]
                }),
            );
        }
        MockResp::json(200, &json!({ "statementHandle": "h-ok", "data": [] }))
    });

    // P0 #1b: upload_parquet_parallel rollback & abort_by_label MUST NOT delete sibling prefixes!
    let s3_cfg = base_sink_cfg(
        &sf_srv.url(),
        &pem,
        SnowflakeLoadMode::ExternalS3Stage,
        Some(base_s3_spec(&s3_srv.url())),
    );
    let tid = TableId::with_catalog("ANALYTICS", "PUBLIC", "ORDERS");
    let mut s3_sink = SnowflakeSink::from_config(&s3_cfg, &tid, &["id".into()], 1).unwrap();
    let sc_nn = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("required_col", DataType::Utf8View, false),
    ]));
    let rb_nn = RecordBatch::try_new(
        Arc::clone(&sc_nn),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["x"]))],
    )
    .unwrap();
    s3_sink.begin_epoch("deltaring_p1_t0_e1", 1, WriteMode::Append).unwrap();
    s3_sink.write_op(SinkWriteOp::Append(&rb_nn)).unwrap();
    s3_sink.write_op(SinkWriteOp::Append(&rb_nn)).unwrap();
    assert!(s3_sink.prepare_epoch("deltaring_p1_t0_e1", 1).is_err(), "PUT #2 failed -> rollback");
    {
        let g = live.lock().unwrap();
        assert!(g.contains_key("_deltaring_stage/deltaring_p1_t0_e1_r1/part_0000.parquet"), "sibling _e1_r1 deleted by rollback!");
        assert!(g.contains_key("_deltaring_stage/deltaring_p1_t0_e10/part_0000.parquet"), "sibling _e10 deleted by rollback!");
        assert!(!g.keys().any(|k| k.starts_with("_deltaring_stage/deltaring_p1_t0_e1/")));
    }
    // Now prepare succeeds and abort_by_label must ALSO spare siblings `_e1_r1/` and `_e10/`!
    s3_sink.begin_epoch("deltaring_p1_t0_e1", 1, WriteMode::Append).unwrap();
    s3_sink.write_op(SinkWriteOp::Append(&rb_nn)).unwrap();
    let tok_e1 = s3_sink.prepare_epoch("deltaring_p1_t0_e1", 1).unwrap();
    s3_sink.abort_by_label("deltaring_p1_t0_e1", Some(&tok_e1)).unwrap();
    {
        let g = live.lock().unwrap();
        assert!(g.contains_key("_deltaring_stage/deltaring_p1_t0_e1_r1/part_0000.parquet"), "sibling _e1_r1 deleted by abort_by_label!");
        assert!(g.contains_key("_deltaring_stage/deltaring_p1_t0_e10/part_0000.parquet"), "sibling _e10 deleted by abort_by_label!");
        assert!(!g.keys().any(|k| k.starts_with("_deltaring_stage/deltaring_p1_t0_e1/")));
    }

    // --- P1 #7: ExternalS3Stage DeleteByKey with NOT NULL non-PK target columns relaxes staging table ---
    s3_sink
        .apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&sc_nn), pk_columns: vec!["id".into()] })
        .unwrap();
    let pk_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    s3_sink.begin_epoch("txn_del_nn", 2, WriteMode::Upsert).unwrap();
    s3_sink.write_op(SinkWriteOp::DeleteByKey(&pk_del)).unwrap();
    let tok_del = s3_sink.prepare_epoch("txn_del_nn", 2).unwrap();
    s3_sink.commit_epoch(&tok_del).unwrap();

    // --- P0 #3: Crash-recovery replay on fresh SnowflakeSink sends `&retry=true` on deterministic requestId ---
    let dir_cfg = base_sink_cfg(&sf_srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    let mut sink1 = SnowflakeSink::from_config(&dir_cfg, &tid, &["id".into()], 1).unwrap();
    sink1.begin_epoch("deltaring_p1_t0_e7", 7, WriteMode::Append).unwrap();
    sink1.write_op(SinkWriteOp::Append(&rb_nn)).unwrap();
    let tok_c1 = sink1.prepare_epoch("deltaring_p1_t0_e7", 7).unwrap();
    sink1.commit_epoch(&tok_c1).unwrap();

    // Brand-new SnowflakeSink simulating post-crash replay before manifest update
    let mut sink2 = SnowflakeSink::from_config(&dir_cfg, &tid, &["id".into()], 1).unwrap();
    sink2.begin_epoch("deltaring_p1_t0_e7", 7, WriteMode::Append).unwrap();
    sink2.write_op(SinkWriteOp::Append(&rb_nn)).unwrap();
    let tok_c2 = sink2.prepare_epoch("deltaring_p1_t0_e7", 7).unwrap();
    sink2.commit_epoch(&tok_c2).unwrap();

    // --- P0 #2 + P1 #8: Lowercase config & reconcile cache canonical PUBLIC.ORDERS + decode gzip partition 1 + reject 65 MiB gzip bomb ---
    let mut low_src_cfg = base_source_cfg(&sf_srv.url(), &pem, Some("orders"));
    low_src_cfg.schema = "public".into();
    low_src_cfg.watermark_column = Some("id".into());
    let mut low_src = SnowflakeSource::from_config(&low_src_cfg, 1).unwrap();
    let low_tid = TableId::with_catalog("ANALYTICS", "public", "orders");
    low_src.configure_incremental_from(&low_tid, None).unwrap();
    let hw = low_src.incremental_high_water(&low_tid).unwrap().expect("watermark");
    assert!(String::from_utf8_lossy(hw.raw_bytes()).contains("103"));
    let spec = low_src.table_spec(&low_tid).unwrap();
    let (sp0, cur0) = low_src.next_split(&spec, None, 100).unwrap().expect("part 0");
    let (sp1, _) = low_src.next_split(&spec, Some(&cur0), 100).unwrap().expect("part 1");
    let b0: Vec<_> = low_src.read_split(&spec, &sp0).unwrap().map(Result::unwrap).collect();
    let b1: Vec<_> = low_src.read_split(&spec, &sp1).unwrap().map(Result::unwrap).collect();
    assert_eq!(b0[0].num_rows(), 1);
    assert_eq!(b1[0].num_rows(), 3, "real dynamic-Huffman gzip partition 1 must decode all 3 rows");

    // Reconcile from_sink_config with lowercase Postgres table -> canonical PUBLIC.ORDERS in read_rows_by_pks
    let mut low_sink_cfg = base_sink_cfg(&sf_srv.url(), &pem, SnowflakeLoadMode::DirectSql, None);
    low_sink_cfg.schema = "public".into();
    low_sink_cfg.table_name = None;
    let pg_tid = TableId::new("public", "orders");
    let mut rec_src = SnowflakeSource::from_sink_config(&low_sink_cfg, &pg_tid, &["id".into()], 1).unwrap();
    let rec_spec = rec_src.table_spec(&pg_tid).unwrap();
    let rec_batches = rec_src.read_rows_by_pks(&rec_spec, &pk_del).unwrap().unwrap();
    assert_eq!(rec_batches[0].num_rows(), 4, "read_rows_by_pks must collect part0 + gzip part1");

    // 65 MiB gzip bomb rejected before OOM
    let bomb_err = low_src.client().fetch_partition("h-gz", 2).unwrap_err().to_string();
    assert!(bomb_err.contains("exceeds"), "gzip bomb must hit max_response_bytes cap: {bomb_err}");

    // --- P1 #5: Multi-byte UTF-8 in statementStatusUrl does not panic ---
    let utf8_res = low_src.client().execute_sql("SELECT UTF8_STATUS_URL", None).unwrap();
    assert_eq!(utf8_res.data, vec![vec![Some("ok".to_string())]]);

    // Verify all recorded wire SQL & query parameters
    let log = sf_log.lock().unwrap();
    let rid_e7 = deterministic_request_id("deltaring_p1_t0_e7", 0);
    let e7_reqs: Vec<&String> = log.iter().filter(|(p, _)| p.contains(&rid_e7)).map(|(p, _)| p).collect();
    assert_eq!(e7_reqs.len(), 2, "expected initial + crash-recovery replay request");
    assert!(
        e7_reqs.iter().all(|p| p.contains("retry=true")),
        "every deterministic commit_epoch request must carry &retry=true: {e7_reqs:?}"
    );
    let stg_ddl = log
        .iter()
        .find(|(_, s)| s.contains("CREATE TRANSIENT TABLE IF NOT EXISTS \"ANALYTICS\".\"PUBLIC\".\"_DELTARING_STG_txn_del_nn\""))
        .map(|(_, s)| s.as_str())
        .expect("transient staging table DDL");
    assert!(stg_ddl.contains("\"id\" NUMBER(38,0) NOT NULL"), "PK nullability preserved: {stg_ddl}");
    assert!(
        stg_ddl.contains("\"required_col\" VARCHAR,") && !stg_ddl.contains("\"required_col\" VARCHAR NOT NULL"),
        "non-PK staging column must be relaxed nullable for DeleteByKey: {stg_ddl}"
    );
    assert!(
        log.iter().any(|(_, s)| s.contains("SELECT MAX(\"ID\") FROM \"ANALYTICS\".\"PUBLIC\".\"ORDERS\"")),
        "incremental_high_water must use canonical PUBLIC.ORDERS"
    );
    assert!(
        log.iter().any(|(_, s)| s.contains("FROM \"ANALYTICS\".\"PUBLIC\".\"ORDERS\" WHERE \"ID\" IN (1)")),
        "reconcile read_rows_by_pks must use canonical PUBLIC.ORDERS"
    );
    assert!(
        !log.iter().any(|(_, s)| s.contains("\"public\".\"orders\"")),
        "uncanonicalized lowercase quoted table name must never be queried: {log:?}"
    );
}
