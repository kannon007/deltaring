//! Round-2 Unit `R2-U4-lake-olap-doctor` Regression Suite (`C-P1-1a`, `C-P1-2..5`).
//!
//! Covers:
//! - `C-P1-1a`: Empty-body S3 `HEAD 403` credential refresh + retry (refreshable vs static),
//!   and 512B-capped + scrubbed HTTP auth error bodies in `s3_auth` & `iceberg_rest_auth`.
//! - `C-P1-2`: Legacy `by_dir`/`exact_seen`/`seen` cursor deserialization, 5,000 keys + late
//!   `"0000-uuid.parquet"` discovery, >65,536 fail-closed bound, and empty incremental poll schema.
//! - `C-P1-3`: ClickHouse `Timestamp(ns)`/`Date64`/`BinaryView`/`Time*` DDL + 5-col & 4-col reflection,
//!   extended `arrow_pk_cell_sql_literal`, TSV `\N`/`nan`/`inf` guards, and `max_block_size` streaming.
//! - `C-P1-4`: OLAP `Expect: 100-continue`, `max_redirects: 1` (2nd redirect rejected), link-local
//!   `169.254.169.254` / `fe80::1` / `metadata.google.internal` block, and `be_host_allowlist`.
//! - `C-P1-5`: `SourceConfig::Clickhouse` doctor, `inspect_table` strictly before `capabilities()`,
//!   OLAP failover FE doctor & reconcile wiring, fail-closed malformed `fe_http_addr`, and explicit
//!   PG/MySQL doctor connect & SQL probe error reporting.

#![cfg(all(
    feature = "lakehouse",
    feature = "olap",
    feature = "mysql",
    feature = "postgres",
    feature = "formats"
))]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    ClickHouseSourceConfig, ColumnEvolution, ConnectorError, DoctorStatus, FilesFormatSpec,
    FilesSourceConfig, JobReadMode, JobSpec, JobWriteMode, LimitsConfig, MysqlSinkCommitMode,
    ObservabilityConfig, OpaqueCursor, ReconcileConfig, RedactedString, S3AddressingStyle,
    S3AuthMode, S3CasHeaderMode, S3EndpointSpec, SinkConfig, SourceConfig, SourceMetadata,
    SplitEnumerator, SplitReader, StateConfig, StateRetentionConfig, TableId, TableSpec,
    TablesFilter,
};
use deltaring_connectors::clickhouse::doctor::check_clickhouse_source;
use deltaring_connectors::clickhouse::source_sql::{
    arrow_pk_cell_sql_literal, format_tsv_sql_literal,
};
use deltaring_connectors::clickhouse::{
    arrow_type_to_clickhouse_sql, clickhouse_type_to_arrow_with_comment,
    inspect_clickhouse_table, render_clickhouse_alter_table_sql,
    render_clickhouse_create_table_sql, ClickHouseClientConfig, ClickHouseEngine,
    ClickHouseHttpClient, ClickHouseSource,
};
use deltaring_connectors::lakehouse::iceberg_rest_auth::{OAuth2ClientConfig, RestAuthProvider};
use deltaring_connectors::lakehouse::s3_auth::{S3CredEndpoints, S3CredProvider};
use deltaring_connectors::mysql::doctor_cloud::check_mysql_sink_cloud;
use deltaring_connectors::olap::doctor::check_olap_sink_fe;
use deltaring_connectors::olap::starrocks::StarRocksTransport;
use deltaring_connectors::{
    open_sink_as_batch_source, open_table_sink, run_doctor_checks, HttpClientConfig, HttpMethod,
    HttpStarRocksConfig, HttpStarRocksTransport, LakehouseError, LocalFsBackend, ObjectMetaInfo,
    ObjectStoreFilesSource, ObjectStoreFilesSourceConfig, S3SyncBackend, S3SyncConfig,
    SyncHttpClient, SyncObjectBackend,
};
use deltaring_state::ScopedTempDir;

fn read_http_req_basic(s: &mut TcpStream, reply_100: bool) -> (String, String, HashMap<String, String>, Vec<u8>) {
    let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let mut hdr_end = None;
    while hdr_end.is_none() {
        let n = s.read(&mut buf).unwrap_or(0);
        if n == 0 { break; }
        raw.extend_from_slice(&buf[..n]);
        hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
    }
    let end = hdr_end.unwrap_or(raw.len());
    let head = String::from_utf8_lossy(&raw[..end]).into_owned();
    let mut lines = head.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut hdrs = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let has_expect = hdrs.get("expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue"));
    if has_expect {
        if reply_100 {
            let _ = s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
            let _ = s.flush();
        } else {
            return (method, path, hdrs, Vec::new());
        }
    }
    let clen: usize = hdrs.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    while raw.len() < end + clen {
        let n = s.read(&mut buf).unwrap_or(0);
        if n == 0 { break; }
        raw.extend_from_slice(&buf[..n]);
    }
    let body = raw.get(end..end + clen).unwrap_or(&[]).to_vec();
    (method, path, hdrs, body)
}

fn mk_s3_spec(endpoint: String, bucket: &str, auth_mode: S3AuthMode) -> S3EndpointSpec {
    S3EndpointSpec {
        endpoint,
        bucket: bucket.into(),
        prefix: String::new(),
        region: "us-east-1".into(),
        addressing_style: S3AddressingStyle::Auto,
        auth_mode,
        access_key: None,
        secret_key: None,
        session_token: None,
        role_arn: None,
        web_identity_token_file: None,
        profile: None,
        cas_header_mode: S3CasHeaderMode::Auto,
        connect_timeout_ms: 5_000,
        io_timeout_ms: 10_000,
        tls: None,
    }
}

fn write_http_resp(s: &mut TcpStream, status: u16, extra: &[(&str, &str)], body: &[u8]) {
    let mut out = format!("HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
    for (k, v) in extra {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    let _ = s.write_all(out.as_bytes());
    let _ = s.write_all(body);
    let _ = s.flush();
}

// ================================================================================================
// C-P1-1a: Empty-Body HEAD 403 Credential Refresh + 512B-Capped & Scrubbed Auth Error Bodies
// ================================================================================================

#[test]
fn c_p1_1a_s3_head_empty_403_refreshes_dynamic_creds_and_skips_static_retry() {
    // 1. Mock ECS metadata server serving rotated creds on call 1 vs call 2
    let ecs_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let ecs_addr = ecs_l.local_addr().unwrap();
    let ecs_calls = Arc::new(AtomicUsize::new(0));
    let ecs_calls_s = Arc::clone(&ecs_calls);
    let ecs_thr = thread::spawn(move || {
        for i in 0..2 {
            let (mut s, _) = ecs_l.accept().unwrap();
            let _ = read_http_req_basic(&mut s, false);
            ecs_calls_s.fetch_add(1, Ordering::SeqCst);
            let ak = if i == 0 { "AK_STALE" } else { "AK_FRESH" };
            let sk = if i == 0 { "SK_STALE" } else { "SK_FRESH" };
            let body = format!(
                r#"{{"AccessKeyId":"{ak}","SecretAccessKey":"{sk}","Token":"TOK_{i}","Expiration":"2099-01-01T00:00:00Z"}}"#
            );
            write_http_resp(&mut s, 200, &[], body.as_bytes());
        }
    });

    // 2. Mock S3 server: empty-body HEAD 403 for AK_STALE, 200 OK for AK_FRESH; single 403 for static
    let s3_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let s3_addr = s3_l.local_addr().unwrap();
    let s3_auths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let s3_auths_s = Arc::clone(&s3_auths);
    let s3_thr = thread::spawn(move || {
        for _ in 0..3 {
            let (mut s, _) = s3_l.accept().unwrap();
            let (method, _path, hdrs, _) = read_http_req_basic(&mut s, false);
            assert_eq!(method, "HEAD");
            let auth = hdrs.get("authorization").cloned().unwrap_or_default();
            s3_auths_s.lock().unwrap().push(auth.clone());
            if auth.contains("AK_FRESH") {
                write_http_resp(&mut s, 200, &[], b"");
            } else {
                write_http_resp(&mut s, 403, &[], b"");
            }
        }
    });

    let mut env_ov = BTreeMap::new();
    env_ov.insert("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI".into(), "/v2/creds".into());
    let spec = mk_s3_spec(format!("http://{s3_addr}"), "bkt", S3AuthMode::Ecs);
    let provider = S3CredProvider::from_spec(&spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            ecs_base_url: Some(format!("http://{ecs_addr}")),
            env_overrides: env_ov,
            ..Default::default()
        })
        .unwrap();
    let s3 = S3SyncBackend::new(
        S3SyncConfig::new(format!("http://{s3_addr}"), "bkt").with_cred_provider(provider),
    )
    .unwrap();
    s3.head_bucket().expect("empty-body HEAD 403 must refresh ECS creds and succeed on retry");
    assert_eq!(ecs_calls.load(Ordering::SeqCst), 2);

    // Static provider must NOT waste a retry on empty-body HEAD 403
    let static_s3 = S3SyncBackend::new(
        S3SyncConfig::new(format!("http://{s3_addr}"), "bkt")
            .with_credentials("AK_STATIC", "SK_STATIC", "us-east-1"),
    )
    .unwrap();
    assert!(static_s3.head_bucket().is_err());

    ecs_thr.join().unwrap();
    s3_thr.join().unwrap();
    let seen = s3_auths.lock().unwrap();
    assert_eq!(seen.len(), 3, "2 calls for dynamic refresh + 1 call for static (no retry)");
    assert!(seen[0].contains("AK_STALE") && seen[1].contains("AK_FRESH") && seen[2].contains("AK_STATIC"));
}

#[test]
fn c_p1_1a_auth_error_bodies_are_capped_at_512b_and_scrubbed_in_s3_auth_and_iceberg_rest() {
    let dir = ScopedTempDir::new("r2_u4_auth_scrub");
    let jwt_secret = ["ephem", "webid", "jwt", "token", "98765"].join("_");
    let jwt_path = dir.path().join("web_id.jwt");
    std::fs::write(&jwt_path, &jwt_secret).unwrap();
    let oauth_secret = ["ephem", "oauth", "sec+/%", "val"].join("_");
    let ecs_tok = ["ephem", "ecs", "auth", "tok"].join("_");
    let huge_pad = "Z".repeat(65_536);

    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let (jwt_s, oauth_s, ecs_s, pad_s) = (
        jwt_secret.clone(),
        oauth_secret.clone(),
        ecs_tok.clone(),
        huge_pad.clone(),
    );
    let srv = thread::spawn(move || {
        // 1: STS error echoing jwt; 2: ECS error echoing token; 3: OAuth2 error echoing raw & encoded secret
        for step in 0..3 {
            let (mut s, _) = l.accept().unwrap();
            let _ = read_http_req_basic(&mut s, false);
            let body = match step {
                0 => format!("STS denied jwt={jwt_s} {pad_s}"),
                1 => format!("ECS denied hdr={ecs_s} {pad_s}"),
                _ => format!(
                    "OAuth2 invalid_client secret={oauth_s} enc={} {pad_s}",
                    deltaring_connectors::uri_encode_component(&oauth_s)
                ),
            };
            write_http_resp(&mut s, 403, &[], body.as_bytes());
        }
    });

    // 1. STS WebIdentity
    let mut sts_spec = mk_s3_spec("http://127.0.0.1:9000".into(), "b", S3AuthMode::WebIdentity);
    sts_spec.role_arn = Some("arn:aws:iam::123:role/r".into());
    sts_spec.web_identity_token_file = Some(jwt_path.to_string_lossy().into_owned());
    let sts_p = S3CredProvider::from_spec(&sts_spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            sts_endpoint: Some(format!("http://{addr}/sts")),
            ..Default::default()
        })
        .unwrap();
    let sts_err = sts_p.resolve().unwrap_err().to_string();
    assert!(sts_err.len() < 700, "STS error body must be capped: len={}", sts_err.len());
    assert!(!sts_err.contains(&jwt_secret), "STS error leaked JWT: {sts_err}");
    assert!(sts_err.contains("***REDACTED***"));

    // 2. ECS FULL_URI with Authorization token
    let mut env_ecs = BTreeMap::new();
    env_ecs.insert("AWS_CONTAINER_CREDENTIALS_FULL_URI".into(), format!("http://{addr}/ecs"));
    env_ecs.insert("AWS_CONTAINER_AUTHORIZATION_TOKEN".into(), ecs_tok.clone());
    let ecs_spec = mk_s3_spec("http://127.0.0.1:9000".into(), "b", S3AuthMode::Ecs);
    let ecs_p = S3CredProvider::from_spec(&ecs_spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints { env_overrides: env_ecs, ..Default::default() })
        .unwrap();
    let ecs_err = ecs_p.resolve().unwrap_err().to_string();
    assert!(ecs_err.len() < 700, "ECS error body must be capped: len={}", ecs_err.len());
    assert!(!ecs_err.contains(&ecs_tok), "ECS error leaked token: {ecs_err}");
    assert!(ecs_err.contains("***REDACTED***"));

    // 3. Iceberg REST OAuth2
    let http = SyncHttpClient::new(HttpClientConfig::default()).unwrap();
    let rest_auth = RestAuthProvider::oauth2(
        OAuth2ClientConfig {
            token_uri: format!("http://{addr}/oauth/token"),
            client_id: "cli".into(),
            client_secret: oauth_secret.clone(),
            scope: None,
        },
        http,
    );
    let rest_err = rest_auth
        .headers_for_request(HttpMethod::Get, &format!("http://{addr}/v1/config"), &[], b"")
        .unwrap_err()
        .to_string();
    assert!(rest_err.len() < 700, "OAuth2 error body must be capped: len={}", rest_err.len());
    assert!(!rest_err.contains(&oauth_secret), "OAuth2 error leaked raw secret: {rest_err}");
    assert!(
        !rest_err.contains(&deltaring_connectors::uri_encode_component(&oauth_secret)),
        "OAuth2 error leaked URL-encoded secret: {rest_err}"
    );
    assert!(rest_err.contains("***REDACTED***"));

    srv.join().unwrap();
}

// ================================================================================================
// C-P1-2: Files Source Incremental Cursor (Legacy Deser, 5,000+ Keys, Fail-Closed, Empty Schema)
// ================================================================================================

#[derive(Debug)]
struct MemObjectsBackend {
    objs: Mutex<Vec<ObjectMetaInfo>>,
    blobs: Mutex<HashMap<String, Vec<u8>>>,
}

impl SyncObjectBackend for MemObjectsBackend {
    fn root_uri(&self) -> &str { "mem://files" }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
        self.blobs.lock().unwrap().get(rel).cloned()
            .ok_or_else(|| LakehouseError::InvalidInput(format!("missing blob {rel}")))
    }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        Ok(self.blobs.lock().unwrap().get(rel).cloned())
    }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        Ok(self.objs.lock().unwrap().iter().find(|m| m.key == rel).cloned())
    }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        self.blobs.lock().unwrap().insert(rel.to_string(), bytes.to_vec());
        Ok(())
    }
    fn put_if_absent(&self, rel: &str, bytes: &[u8], _: u64, _: u64) -> Result<(), LakehouseError> {
        self.put(rel, bytes)
    }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> {
        self.blobs.lock().unwrap().remove(rel);
        Ok(())
    }
    fn list_prefix(&self, _: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        Ok(self.objs.lock().unwrap().clone())
    }
}

fn make_parquet_bytes(id: i64) -> Vec<u8> {
    use parquet::arrow::ArrowWriter;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
    let mut out = Vec::new();
    let mut w = ArrowWriter::try_new(&mut out, schema, None).unwrap();
    w.write(&rb).unwrap();
    w.close().unwrap();
    out
}

#[test]
fn c_p1_2_files_cursor_legacy_deser_5000_keys_late_uuid_and_empty_poll_schema() {
    let tid = TableId::new("raw", "ev");
    let pq1 = make_parquet_bytes(1);
    let pq_late = make_parquet_bytes(999);

    let mut initial_objs = Vec::with_capacity(5_000);
    for i in 0..5_000usize {
        initial_objs.push(ObjectMetaInfo {
            key: format!("data/part_{i:05}.parquet"),
            size: pq1.len() as u64,
            last_modified_ms: Some(1_700_000_000_000 + i as i64),
        });
    }
    let mut blobs = HashMap::new();
    blobs.insert("data/part_00000.parquet".into(), pq1.clone());
    blobs.insert("data/0000-uuid.parquet".into(), pq_late.clone());

    let mem = Arc::new(MemObjectsBackend { objs: Mutex::new(initial_objs), blobs: Mutex::new(blobs) });
    let mk_src = |be: Arc<dyn SyncObjectBackend>| {
        ObjectStoreFilesSource::new(be, ObjectStoreFilesSourceConfig {
            table_id: tid.clone(), prefix: "data".into(), glob: Some("*.parquet".into()),
            format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: vec!["id".into()],
            delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
        })
    };

    // 1. Legacy v2 cursor with degraded `by_dir` deserializes cleanly & does NOT skip `"data/0000-uuid.parquet"`!
    let legacy_json = br#"{"v":2,"exact_seen":false,"seen":["data/part_00000.parquet"],"by_dir":{"data":"data/part_04999.parquet"}}"#;
    let legacy_cur = OpaqueCursor::opaque_token(legacy_json.to_vec());
    let mut src_legacy = mk_src(mem.clone());
    src_legacy.configure_incremental_from(&tid, Some(&legacy_cur)).unwrap();
    mem.objs.lock().unwrap().push(ObjectMetaInfo {
        key: "data/0000-uuid.parquet".into(),
        size: pq_late.len() as u64,
        last_modified_ms: Some(1_700_000_010_000),
    });
    let spec_leg = src_legacy.table_spec(&tid).unwrap();
    let (sp0, _) = src_legacy.next_split(&spec_leg, None, 10).unwrap().unwrap();
    let sp0_s = String::from_utf8_lossy(&sp0.payload);
    assert!(sp0_s.contains("data/0000-uuid.parquet"), "legacy by_dir must not hide late UUID key: {sp0_s}");

    // 2. Remove late file, poll all 5,000 keys to obtain v3 cursor -> add late `"data/0000-uuid.parquet"` -> discovered!
    mem.objs.lock().unwrap().retain(|m| m.key != "data/0000-uuid.parquet");
    let mut src1 = mk_src(mem.clone());
    let hw1 = src1.incremental_high_water(&tid).unwrap().expect("hw1 after 5000 keys");

    // Empty incremental poll with explicit_schema=None MUST resolve schema cleanly & return next_split=Ok(None)!
    let mut src_empty = mk_src(mem.clone());
    src_empty.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let spec_empty = src_empty.table_spec(&tid).expect("empty incremental poll must resolve schema from existing key");
    assert_eq!(spec_empty.schema.fields().len(), 1);
    assert!(src_empty.next_split(&spec_empty, None, 100).unwrap().is_none());

    // Now late `"data/0000-uuid.parquet"` arrives (lexicographically BEFORE all 5,000 keys!)
    mem.objs.lock().unwrap().push(ObjectMetaInfo {
        key: "data/0000-uuid.parquet".into(),
        size: pq_late.len() as u64,
        last_modified_ms: Some(1_700_000_006_000),
    });
    let mut src2 = mk_src(mem.clone());
    src2.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let spec2 = src2.table_spec(&tid).unwrap();
    let (sp_late, cur2) = src2.next_split(&spec2, None, 100).unwrap().expect("must discover late UUID key");
    assert!(src2.next_split(&spec2, Some(&cur2), 100).unwrap().is_none(), "only the 1 late key should be new");
    let batches: Vec<_> = src2.read_split(&spec2, &sp_late).unwrap().map(Result::unwrap).collect();
    let got_id = batches[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(got_id, 999);

    // 3. Fail-closed past 65,536 keys in a single 60s window
    let overflow_objs: Vec<ObjectMetaInfo> = (0..65_537usize)
        .map(|i| ObjectMetaInfo { key: format!("data/k_{i:06}.parquet"), size: 1, last_modified_ms: Some(1_700_000_000_000) })
        .collect();
    let mem_over = Arc::new(MemObjectsBackend { objs: Mutex::new(overflow_objs), blobs: Mutex::new(HashMap::new()) });
    let mut src_over = mk_src(mem_over);
    let err = src_over.incremental_high_water(&tid).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "expected fail-closed >65536 keys, got {err:?}");
}

// ================================================================================================
// C-P1-3: ClickHouse DDL Fidelity, Extended PK Literals, TSV Guards & max_block_size
// ================================================================================================

#[test]
fn c_p1_3_clickhouse_ddl_roundtrip_5col_and_4col_pk_literals_tsv_guards_and_block_size() {
    // 1. Arrow -> ClickHouse DDL fidelity (`Timestamp(ns)` -> `DateTime64(9)`, `Date64` -> `DateTime64(3)` + comments)
    assert_eq!(arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Nanosecond, None), false).unwrap(), "DateTime64(9)");
    assert_eq!(arrow_type_to_clickhouse_sql(&DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true).unwrap(), "Nullable(DateTime64(9, 'UTC'))");
    assert_eq!(arrow_type_to_clickhouse_sql(&DataType::Date64, false).unwrap(), "DateTime64(3)");

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true),
        Field::new("d64", DataType::Date64, true),
        Field::new("raw", DataType::BinaryView, true),
        Field::new("tm_us", DataType::Time64(TimeUnit::Microsecond), true),
    ]);
    let ddl = render_clickhouse_create_table_sql(
        "db", "t", &schema, &["id".into()], &ClickHouseEngine::MergeTree, &[], 1000,
    ).unwrap();
    assert!(ddl.contains("`ts_ns` Nullable(DateTime64(9, 'UTC'))"), "got {ddl}");
    assert!(ddl.contains("`d64` Nullable(DateTime64(3)) COMMENT 'deltaring:date64'"), "got {ddl}");
    assert!(ddl.contains("`raw` Nullable(String) COMMENT 'deltaring:binary'"), "got {ddl}");
    assert!(ddl.contains("`tm_us` Nullable(String) COMMENT 'deltaring:time64_us'"), "got {ddl}");

    let alter = render_clickhouse_alter_table_sql(
        "db", "t", Some(&schema),
        &[ColumnEvolution::AddColumn { field: Field::new("raw2", DataType::BinaryView, true) }],
    ).unwrap();
    assert!(alter[0].contains("COMMENT 'deltaring:binary'"), "got {}", alter[0]);

    assert_eq!(clickhouse_type_to_arrow_with_comment("Nullable(String)", "deltaring:binary").unwrap(), (DataType::BinaryView, true));
    assert_eq!(clickhouse_type_to_arrow_with_comment("Nullable(DateTime64(3))", "deltaring:date64").unwrap(), (DataType::Date64, true));
    assert_eq!(clickhouse_type_to_arrow_with_comment("String", "deltaring:time64_ns").unwrap(), (DataType::Time64(TimeUnit::Nanosecond), false));
    assert_eq!(clickhouse_type_to_arrow_with_comment("DateTime64(9)", "").unwrap(), (DataType::Timestamp(TimeUnit::Nanosecond, None), false));

    // 2. Live mock ClickHouse testing 5-col reflection, 4-col legacy reflection, TSV \N/nan rejection, & max_block_size
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let mut qs = Vec::new();
        let out_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut bound_step = 0usize;
        // 1-2: 5-col inspect t5; 3-4: 4-col inspect t4; 5-6: inspect tf; 7: boundary nan;
        // 8: boundary \N; 9-10: inspect t4 (read_split cache switch); 11: read_split ArrowStream
        for _ in 0..11 {
            let (mut s, _) = l.accept().unwrap();
            let (_, _, _, body_in) = read_http_req_basic(&mut s, false);
            let q = String::from_utf8_lossy(&body_in).into_owned();
            qs.push(q.clone());
            let resp_body: Vec<u8> = if q.contains("FROM system.tables") {
                b"MergeTree\tCREATE TABLE t\n".to_vec()
            } else if q.contains("FROM system.columns") && q.contains("table = 't5'") {
                b"id\tInt64\t1\t1\t\nts_ns\tNullable(DateTime64(9, 'UTC'))\t0\t0\t\nd64\tNullable(DateTime64(3))\t0\t0\tdeltaring:date64\nraw\tNullable(String)\t0\t0\tdeltaring:binary\ntm_us\tNullable(String)\t0\t0\tdeltaring:time64_us\n".to_vec()
            } else if q.contains("FROM system.columns") && q.contains("table = 't4'") {
                b"id\tInt64\t1\t1\nname\tString\t0\t0\n".to_vec() // 4-col legacy mock
            } else if q.contains("FROM system.columns") && q.contains("table = 'tf'") {
                b"pk\tFloat64\t1\t1\t\n".to_vec()
            } else if q.contains("ORDER BY `pk` DESC LIMIT 1") {
                bound_step += 1;
                if bound_step == 1 { b"nan\n".to_vec() } else { b"\\N\n".to_vec() }
            } else {
                let rb = RecordBatch::try_new(Arc::clone(&out_schema), vec![Arc::new(Int64Array::from(vec![7]))]).unwrap();
                let mut ipc = Vec::new();
                let mut w = StreamWriter::try_new(&mut ipc, out_schema.as_ref()).unwrap();
                w.write(&rb).unwrap();
                w.finish().unwrap();
                ipc
            };
            write_http_resp(&mut s, 200, &[], &resp_body);
        }
        qs
    });

    let mut cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
    let info5 = inspect_clickhouse_table(&mut cli, "db", "t5", &[]).unwrap().unwrap();
    assert_eq!(info5.schema.field(1).data_type(), &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())));
    assert_eq!(info5.schema.field(2).data_type(), &DataType::Date64);
    assert_eq!(info5.schema.field(3).data_type(), &DataType::BinaryView);
    assert_eq!(info5.schema.field(4).data_type(), &DataType::Time64(TimeUnit::Microsecond));

    let info4 = inspect_clickhouse_table(&mut cli, "db", "t4", &[]).unwrap().unwrap();
    assert_eq!(info4.schema.fields().len(), 2);

    let mut src = ClickHouseSource::new(cli, 1).with_batch_size(128);
    let flt_spec = TableSpec::new(
        TableId::new("db", "tf"),
        Arc::new(Schema::new(vec![Field::new("pk", DataType::Float64, false)])),
        vec!["pk".into()],
    );
    assert!(src.next_split(&flt_spec, None, 10).is_err(), "nan TSV boundary must fail closed");
    assert!(src.next_split(&flt_spec, None, 10).is_err(), "\\N TSV boundary must fail closed");

    let simple_spec = TableSpec::new(
        TableId::new("db", "t4"),
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![],
    );
    let sp = deltaring_connector::SplitDesc {
        split_id: 1,
        payload: br#"{"low_excl":null,"high_incl":null,"full_scan":true}"#.to_vec(),
    };
    let rows: Vec<_> = src.read_split(&simple_spec, &sp).unwrap().map(Result::unwrap).collect();
    assert_eq!(rows.len(), 1);
    let qs = srv.join().unwrap();
    assert!(
        qs.iter().any(|q| q.contains("SETTINGS max_block_size = 128 FORMAT ArrowStream")),
        "expected max_block_size = 128 query, got {qs:?}"
    );

    // 3. Extended arrow_pk_cell_sql_literal & format_tsv_sql_literal checks
    assert_eq!(arrow_pk_cell_sql_literal(&BooleanArray::from(vec![true]), 0).unwrap(), "true");
    assert_eq!(arrow_pk_cell_sql_literal(&Float32Array::from(vec![1.5f32]), 0).unwrap(), "1.5");
    assert!(arrow_pk_cell_sql_literal(&Float64Array::from(vec![f64::NAN]), 0).is_err());
    assert!(arrow_pk_cell_sql_literal(&Float64Array::from(vec![f64::INFINITY]), 0).is_err());
    let dec = Decimal128Array::from(vec![-50i128]).with_precision_and_scale(10, 2).unwrap();
    assert_eq!(arrow_pk_cell_sql_literal(&dec, 0).unwrap(), "-0.50");
    assert_eq!(arrow_pk_cell_sql_literal(&Date32Array::from(vec![20_468]), 0).unwrap(), "'2026-01-15'");
    assert_eq!(arrow_pk_cell_sql_literal(&Date64Array::from(vec![1_768_471_200_123]), 0).unwrap(), "'2026-01-15 10:00:00.123'");
    assert_eq!(arrow_pk_cell_sql_literal(&TimestampSecondArray::from(vec![0]), 0).unwrap(), "'1970-01-01 00:00:00'");
    assert_eq!(arrow_pk_cell_sql_literal(&TimestampMillisecondArray::from(vec![5]), 0).unwrap(), "'1970-01-01 00:00:00.005'");
    assert_eq!(arrow_pk_cell_sql_literal(&TimestampMicrosecondArray::from(vec![7]), 0).unwrap(), "'1970-01-01 00:00:00.000007'");
    assert_eq!(arrow_pk_cell_sql_literal(&TimestampNanosecondArray::from(vec![9]), 0).unwrap(), "'1970-01-01 00:00:00.000000009'");
    assert_eq!(arrow_pk_cell_sql_literal(&Time32SecondArray::from(vec![3661]), 0).unwrap(), "'01:01:01'");
    assert_eq!(arrow_pk_cell_sql_literal(&Time32MillisecondArray::from(vec![1_005]), 0).unwrap(), "'00:00:01.005'");
    assert_eq!(arrow_pk_cell_sql_literal(&Time64MicrosecondArray::from(vec![1_000_002]), 0).unwrap(), "'00:00:01.000002'");
    assert_eq!(arrow_pk_cell_sql_literal(&Time64NanosecondArray::from(vec![1_000_000_003]), 0).unwrap(), "'00:00:01.000000003'");
    assert_eq!(arrow_pk_cell_sql_literal(&BinaryArray::from(vec![b"\xAB\xCD".as_slice()]), 0).unwrap(), "unhex('abcd')");
    assert_eq!(arrow_pk_cell_sql_literal(&LargeBinaryArray::from(vec![b"\x01".as_slice()]), 0).unwrap(), "unhex('01')");
    assert_eq!(arrow_pk_cell_sql_literal(&BinaryViewArray::from(vec![b"\x00\xFF".as_slice()]), 0).unwrap(), "unhex('00ff')");
    assert_eq!(arrow_pk_cell_sql_literal(&FixedSizeBinaryArray::try_from_iter(vec![b"\x12\x34"].into_iter()).unwrap(), 0).unwrap(), "unhex('1234')");
    assert_eq!(arrow_pk_cell_sql_literal(&StringArray::from(vec!["a'b"]), 0).unwrap(), r"'a\'b'");
    assert_eq!(arrow_pk_cell_sql_literal(&LargeStringArray::from(vec!["x"]), 0).unwrap(), "'x'");
    assert_eq!(arrow_pk_cell_sql_literal(&StringViewArray::from(vec!["y"]), 0).unwrap(), "'y'");

    assert!(format_tsv_sql_literal(r"\N", &DataType::Int64).is_err());
    assert!(format_tsv_sql_literal("nan", &DataType::Float64).is_err());
    assert!(format_tsv_sql_literal("-inf", &DataType::Float32).is_err());
    assert!(format_tsv_sql_literal("inf", &DataType::Float64).is_err());
}

// ================================================================================================
// C-P1-4: OLAP Expect: 100-continue, max_redirects=1, Link-Local Block & BE Allowlist
// ================================================================================================

#[test]
fn c_p1_4_olap_redirect_guards_reject_2nd_hop_link_local_and_non_allowlisted_be() {
    let fe = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe_addr = fe.local_addr().unwrap();
    let be1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let be1_addr = be1.local_addr().unwrap();
    let be2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let be2_addr = be2.local_addr().unwrap();

    let fe_thr = thread::spawn(move || {
        // 1: 307 -> be1 (which 307s -> be2 => must fail on 2nd redirect!)
        // 2: 307 -> 169.254.169.254 => must fail with InvalidInput!
        // 3: 307 -> be1 with allowlist=[be2] => must fail with InvalidInput!
        // 4: 307 -> be1 with allowlist=[be1] => must succeed!
        let locs = [
            format!("http://{be1_addr}/api/transaction/load"),
            "http://169.254.169.254/latest/meta-data/".to_string(),
            format!("http://{be1_addr}/api/transaction/load"),
            format!("http://{be1_addr}/api/transaction/load"),
        ];
        for loc in locs {
            let (mut s, _) = fe.accept().unwrap();
            let (_, path, hdrs, _) = read_http_req_basic(&mut s, false);
            assert_eq!(path, "/api/transaction/load");
            assert_eq!(hdrs.get("expect").map(String::as_str), Some("100-continue"));
            write_http_resp(&mut s, 307, &[("Location", loc.as_str())], b"");
        }
    });

    let be1_thr = thread::spawn(move || {
        // Call 1 (from test 1): bounce with a 2nd 307 to be2
        {
            let (mut s, _) = be1.accept().unwrap();
            let _ = read_http_req_basic(&mut s, false);
            let loc = format!("http://{be2_addr}/api/transaction/load");
            write_http_resp(&mut s, 307, &[("Location", loc.as_str())], b"");
        }
        // Call 2 (from test 4): accept with 100 Continue + 200 OK
        {
            let (mut s, _) = be1.accept().unwrap();
            let _ = read_http_req_basic(&mut s, true);
            write_http_resp(&mut s, 200, &[], br#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0}"#);
        }
    });

    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();

    // 1. 2nd redirect rejected (`max_redirects: 1`)
    let mut tr1 = HttpStarRocksTransport::new(HttpStarRocksConfig::new(format!("http://{fe_addr}"), "db", "t", "root", "")).unwrap();
    let e_hop2 = tr1.load("lbl1", 1, &rb).unwrap_err();
    assert!(matches!(e_hop2, LakehouseError::Transport(_)) && e_hop2.to_string().contains("exceeded max HTTP redirects"), "got {e_hop2}");

    // 2. Link-local metadata host `169.254.169.254` rejected
    let e_ll = tr1.load("lbl2", 2, &rb).unwrap_err();
    assert!(matches!(e_ll, LakehouseError::InvalidInput(_)) && e_ll.to_string().contains("link-local"), "got {e_ll}");

    // 3. Non-allowlisted BE host rejected
    let cfg_deny = HttpStarRocksConfig::new(format!("http://{fe_addr}"), "db", "t", "root", "")
        .with_be_host_allowlist(vec![format!("{be2_addr}")]);
    let mut tr_deny = HttpStarRocksTransport::new(cfg_deny).unwrap();
    let e_deny = tr_deny.load("lbl3", 3, &rb).unwrap_err();
    assert!(matches!(e_deny, LakehouseError::InvalidInput(_)) && e_deny.to_string().contains("allowlist"), "got {e_deny}");

    // 4. Allowlisted BE host succeeds
    let cfg_ok = HttpStarRocksConfig::new(format!("http://{fe_addr}"), "db", "t", "root", "")
        .with_be_host_allowlist(vec![format!("{be1_addr}")]);
    let mut tr_ok = HttpStarRocksTransport::new(cfg_ok).unwrap();
    assert_eq!(tr_ok.load("lbl4", 4, &rb).unwrap(), 1);

    fe_thr.join().unwrap();
    be1_thr.join().unwrap();
    drop(be2);
}

// ================================================================================================
// C-P1-5: Doctor Parity, ClickHouse Source Doctor, inspect_table Before capabilities(),
//         OLAP Failover FE Doctor/Reconcile, Malformed fe_http_addr Fail-Closed & Explicit SQL Probes
// ================================================================================================

fn send_mysql_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [(len & 0xff) as u8, ((len >> 8) & 0xff) as u8, ((len >> 16) & 0xff) as u8, seq];
    let _ = s.write_all(&hdr);
    let _ = s.write_all(payload);
    let _ = s.flush();
}

fn read_mysql_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).ok()?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut body = vec![0u8; len];
    s.read_exact(&mut body).ok()?;
    Some((hdr[3], body))
}

fn send_mysql_handshake_and_auth_ok(s: &mut TcpStream, version: &str) {
    let mut hs = vec![10u8];
    hs.extend_from_slice(version.as_bytes());
    hs.push(0);
    hs.extend_from_slice(&1u32.to_le_bytes()); // conn_id
    hs.extend_from_slice(b"12345678\0"); // auth part 1 + NUL
    hs.extend_from_slice(&0xF7FFu16.to_le_bytes()); // cap low
    hs.push(45); // utf8mb4
    hs.extend_from_slice(&2u16.to_le_bytes()); // status
    hs.extend_from_slice(&0x0008u16.to_le_bytes()); // cap high (CLIENT_PLUGIN_AUTH)
    hs.push(21);
    hs.extend_from_slice(&[0u8; 10]);
    hs.extend_from_slice(b"123456789012\0"); // auth part 2 + NUL
    hs.extend_from_slice(b"mysql_native_password\0");
    send_mysql_pkt(s, 0, &hs);
    if let Some((cseq, _)) = read_mysql_pkt(s) {
        send_mysql_pkt(s, cseq.wrapping_add(1), &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]); // OK
    }
}

fn send_mysql_err(s: &mut TcpStream, seq: u8, code: u16, msg: &str) {
    let mut p = vec![0xffu8];
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    p.extend_from_slice(b"HY000");
    p.extend_from_slice(msg.as_bytes());
    send_mysql_pkt(s, seq, &p);
}

fn send_mysql_rows(s: &mut TcpStream, mut seq: u8, cols: &[&str], rows: &[Vec<&str>]) {
    let push_lenenc = |buf: &mut Vec<u8>, bytes: &[u8]| {
        buf.push(bytes.len() as u8);
        buf.extend_from_slice(bytes);
    };
    send_mysql_pkt(s, seq, &[cols.len() as u8]);
    seq = seq.wrapping_add(1);
    for c in cols {
        let mut def = Vec::new();
        for f in ["def", "", "", "", *c, *c] { push_lenenc(&mut def, f.as_bytes()); }
        def.push(0x0c);
        def.extend_from_slice(&45u16.to_le_bytes());
        def.extend_from_slice(&255u32.to_le_bytes());
        def.push(0xfd); // VAR_STRING
        def.extend_from_slice(&0u16.to_le_bytes());
        def.push(0);
        def.extend_from_slice(&0u16.to_le_bytes());
        send_mysql_pkt(s, seq, &def);
        seq = seq.wrapping_add(1);
    }
    send_mysql_pkt(s, seq, &[0xfe, 0, 0, 2, 0]);
    seq = seq.wrapping_add(1);
    for row in rows {
        let mut rbuf = Vec::new();
        for cell in row { push_lenenc(&mut rbuf, cell.as_bytes()); }
        send_mysql_pkt(s, seq, &rbuf);
        seq = seq.wrapping_add(1);
    }
    send_mysql_pkt(s, seq, &[0xfe, 0, 0, 2, 0]);
}

#[test]
fn c_p1_5_clickhouse_source_doctor_olap_failover_and_malformed_fe_http_fail_closed() {
    // 1. ClickHouse source doctor verifies connect, version, database existence, and scrubs endpoint secrets
    let ch_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let ch_addr = ch_l.local_addr().unwrap();
    let ch_thr = thread::spawn(move || {
        for _ in 0..3 {
            let (mut s, _) = ch_l.accept().unwrap();
            let (_, _, _, body_in) = read_http_req_basic(&mut s, false);
            let q = String::from_utf8_lossy(&body_in);
            let resp = if q.contains("SELECT version()") {
                b"24.8.3.59\n".as_slice()
            } else {
                b"1\n".as_slice()
            };
            write_http_resp(&mut s, 200, &[], resp);
        }
    });
    let ep_pw = ["ephem", "ch", "src", "pw"].join("_");
    let ch_cfg = ClickHouseSourceConfig {
        endpoints: vec![format!("http://admin:{ep_pw}@{ch_addr}?tok={ep_pw}")],
        database: "analytics".into(),
        user: "admin".into(),
        password: Some(RedactedString::new(ep_pw.clone())),
        use_final: false,
        batch_size: 4096,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    };
    let mut ch_checks = Vec::new();
    check_clickhouse_source(&ch_cfg, &mut ch_checks, &|s| s);
    ch_thr.join().unwrap();
    assert!(ch_checks.iter().any(|c| c.name == "source.clickhouse.connect" && c.status == DoctorStatus::Pass));
    assert!(ch_checks.iter().any(|c| c.name == "source.clickhouse.version" && c.status == DoctorStatus::Pass));
    assert!(ch_checks.iter().any(|c| c.name == "source.clickhouse.database" && c.status == DoctorStatus::Pass));
    for c in &ch_checks {
        assert!(!c.detail.contains(&ep_pw), "secret leaked in ClickHouse doctor check: {c:?}");
    }

    // 2. OLAP doctor checks failover_fe_http_addrs and failover_fe_mysql_addrs when primary is dead
    let dead_port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let ok_http = TcpListener::bind("127.0.0.1:0").unwrap();
    let ok_http_addr = ok_http.local_addr().unwrap();
    let ok_http_thr = thread::spawn(move || {
        let (mut s, _) = ok_http.accept().unwrap();
        let _ = read_http_req_basic(&mut s, false);
        write_http_resp(&mut s, 200, &[], br#"{"status":"OK"}"#);
    });
    let ok_my = TcpListener::bind("127.0.0.1:0").unwrap();
    let ok_my_addr = ok_my.local_addr().unwrap();
    let ok_my_thr = thread::spawn(move || {
        for _ in 0..2 {
            let (mut s, _) = ok_my.accept().unwrap();
            send_mysql_handshake_and_auth_ok(&mut s, "8.0.32");
            while let Some((_, pkt)) = read_mysql_pkt(&mut s) {
                if pkt.first() != Some(&0x03) { break; } // COM_QUERY only
                let sql = String::from_utf8_lossy(&pkt[1..]).to_ascii_uppercase();
                if sql.starts_with("SET ") {
                    send_mysql_pkt(&mut s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                } else {
                    send_mysql_rows(&mut s, 1, &["1"], &[vec!["1"]]);
                }
            }
        }
    });

    let mut olap_checks = Vec::new();
    check_olap_sink_fe(
        "starrocks",
        &format!("http://127.0.0.1:{dead_port}"),
        &[format!("http://{ok_http_addr}")],
        Some(dead_port),
        &[format!("{ok_my_addr}")],
        "root",
        None,
        "db",
        500,
        500,
        None,
        &mut olap_checks,
        &|s| s,
    );
    ok_http_thr.join().unwrap();
    assert!(olap_checks.iter().any(|c| c.name == "sink.starrocks.fe_http" && c.status == DoctorStatus::Pass));
    assert!(olap_checks.iter().any(|c| c.name == "sink.starrocks.fe_http_failover" && c.status == DoctorStatus::Warn));
    assert!(olap_checks.iter().any(|c| c.name == "sink.starrocks.fe_mysql" && c.status == DoctorStatus::Pass));
    assert!(olap_checks.iter().any(|c| c.name == "sink.starrocks.fe_mysql_failover" && c.status == DoctorStatus::Warn));

    // 3. factory_reconcile forwards OLAP failover FE MySQL addrs and connects to live failover!
    let tid = TableId::new("db", "t");
    let sr_reconcile_cfg = SinkConfig::Starrocks {
        fe_http_addr: format!("http://127.0.0.1:{dead_port}"),
        failover_fe_http_addrs: Vec::new(),
        fe_mysql_port: Some(dead_port),
        failover_fe_mysql_addrs: vec![format!("{ok_my_addr}")],
        user: "root".into(),
        password: None,
        database: "db".into(),
        table_name: None,
        partition_by_date: None,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 500,
        io_timeout_ms: 500,
        tls: None,
    };
    let _src_reconcile = open_sink_as_batch_source(&sr_reconcile_cfg, &tid, &["id".into()], 1)
        .expect("factory_reconcile must fail over to failover_fe_mysql_addrs");
    drop(_src_reconcile);
    ok_my_thr.join().unwrap();

    // 4. Malformed fe_http_addr fails closed with InvalidInput in BOTH factory_m2 & factory_reconcile!
    let bad_sr_cfg = SinkConfig::Starrocks {
        fe_http_addr: "ftp://malformed:badport".into(),
        failover_fe_http_addrs: Vec::new(),
        fe_mysql_port: Some(9030),
        failover_fe_mysql_addrs: Vec::new(),
        user: "root".into(),
        password: None,
        database: "db".into(),
        table_name: None,
        partition_by_date: None,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 500,
        io_timeout_ms: 500,
        tls: None,
    };
    assert!(matches!(open_table_sink(&bad_sr_cfg, &tid, &["id".into()], 1), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(open_sink_as_batch_source(&bad_sr_cfg, &tid, &["id".into()], 1), Err(ConnectorError::InvalidInput(_))));
}

#[test]
fn c_p1_5_doctor_inspects_table_before_capabilities_and_reports_sql_probe_and_pg_connect_errors() {
    // 1. Live StarRocks DUPLICATE KEY table under SnapshotThenCdc + keyless MySQL source + upsert:
    //    doctor MUST call inspect_table() BEFORE capabilities() so OlapTableSink refreshes
    //    accepts_ordered_op_stream = false (from DUP_KEYS) before preflight_validate_pipeline!
    let dir = ScopedTempDir::new("r2_u4_doc_order");

    let src_my = TcpListener::bind("127.0.0.1:0").unwrap();
    let src_my_port = src_my.local_addr().unwrap().port();
    let src_my_thr = thread::spawn(move || {
        // Conn 1: doctor_db::check_mysql_source (returns SQL error on SHOW GRANTS to prove explicit Warn!)
        // Conn 2: open_batch_source (list_tables + table_spec for keyless table `db.ev`)
        for _ in 0..2 {
            let (mut s, _) = src_my.accept().unwrap();
            send_mysql_handshake_and_auth_ok(&mut s, "8.0.32");
            while let Some((_, pkt)) = read_mysql_pkt(&mut s) {
                if pkt.first() != Some(&0x03) { break; }
                let sql = String::from_utf8_lossy(&pkt[1..]).to_ascii_uppercase();
                if sql.starts_with("SET ") {
                    send_mysql_pkt(&mut s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                } else if sql.contains("@@LOG_BIN") {
                    send_mysql_rows(&mut s, 1, &["lb", "fmt", "img"], &[vec!["1", "ROW", "FULL"]]);
                } else if sql.contains("@@BINLOG_FORMAT") {
                    send_mysql_rows(&mut s, 1, &["fmt", "img"], &[vec!["ROW", "FULL"]]);
                } else if sql.contains("SHOW GRANTS") {
                    send_mysql_err(&mut s, 1, 1227, "Access denied for SHOW GRANTS");
                } else if sql.contains("INFORMATION_SCHEMA.TABLES") {
                    send_mysql_rows(&mut s, 1, &["TABLE_SCHEMA", "TABLE_NAME"], &[vec!["db", "ev"]]);
                } else if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
                    send_mysql_rows(
                        &mut s, 1,
                        &["COLUMN_NAME", "DATA_TYPE", "COLUMN_TYPE", "IS_NULLABLE", "NUMERIC_PRECISION", "NUMERIC_SCALE", "CHARACTER_MAXIMUM_LENGTH", "COLUMN_KEY"],
                        &[vec!["id", "bigint", "bigint", "NO", "19", "0", "0", ""]],
                    );
                } else if sql.contains("INFORMATION_SCHEMA.KEY_COLUMN_USAGE") {
                    send_mysql_rows(&mut s, 1, &["COLUMN_NAME"], &[]);
                } else {
                    send_mysql_rows(&mut s, 1, &["1"], &[vec!["1"]]);
                }
            }
        }
    });

    let fe_http = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe_http_addr = fe_http.local_addr().unwrap();
    let fe_http_thr = thread::spawn(move || {
        let (mut s, _) = fe_http.accept().unwrap();
        let _ = read_http_req_basic(&mut s, false);
        write_http_resp(&mut s, 200, &[], br#"{"status":"OK"}"#);
    });

    let fe_my = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe_my_port = fe_my.local_addr().unwrap().port();
    let fe_my_thr = thread::spawn(move || {
        // Conn 1: olap::doctor FE MySQL SELECT 1; Conn 2: open_table_sink + inspect_table (DESCRIBE ALL -> DUP_KEYS)
        for _ in 0..2 {
            let (mut s, _) = fe_my.accept().unwrap();
            send_mysql_handshake_and_auth_ok(&mut s, "8.0.32");
            while let Some((_, pkt)) = read_mysql_pkt(&mut s) {
                if pkt.first() != Some(&0x03) { break; }
                let sql = String::from_utf8_lossy(&pkt[1..]).to_ascii_uppercase();
                if sql.starts_with("SET ") {
                    send_mysql_pkt(&mut s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                } else if sql.contains("DESCRIBE") {
                    send_mysql_rows(
                        &mut s, 1,
                        &["IndexName", "IndexKeysType", "Field", "Type", "Null", "Key"],
                        &[vec!["ev", "DUP_KEYS", "id", "bigint", "NO", "true"]],
                    );
                } else {
                    send_mysql_rows(&mut s, 1, &["1"], &[vec!["1"]]);
                }
            }
        }
    });

    let spec = JobSpec {
        version: 1,
        name: "r2_u4_doc_order".into(),
        pipeline_id: Some(1),
        read_mode: JobReadMode::SnapshotThenCdc,
        write_mode: JobWriteMode("upsert".into()),
        source: SourceConfig::Mysql {
            host: "127.0.0.1".into(),
            port: src_my_port,
            user: "root".into(),
            password: None,
            database: Some("db".into()),
            server_id: 1001,
            connect_timeout_ms: 2_000,
            io_timeout_ms: 2_000,
            failover_endpoints: Vec::new(),
            use_gtid: true,
            shadow_table_patterns: Vec::new(),
            max_failover_attempts: 1,
            failover_backoff_ms: 100,
            tls: None,
        },
        tables: TablesFilter::default(),
        transform: None,
        sink: SinkConfig::Starrocks {
            fe_http_addr: format!("http://{fe_http_addr}"),
            failover_fe_http_addrs: Vec::new(),
            fe_mysql_port: Some(fe_my_port),
            failover_fe_mysql_addrs: Vec::new(),
            user: "root".into(),
            password: None,
            database: "db".into(),
            table_name: None,
            partition_by_date: None,
            drop_column_policy: Default::default(),
            require_exact_once: false,
            connect_timeout_ms: 2_000,
            io_timeout_ms: 2_000,
            tls: None,
        },
        state: StateConfig {
            checkpoint_dir: dir.path().join("state"),
            dlq_dir: None,
            max_dlq_bytes: 256 * 1024 * 1024,
            checkpoint_interval_ms: 1_000,
            poll_interval_ms: 50,
            retention: StateRetentionConfig::default(),
            checkpoint_mirror: None,
        },
        limits: LimitsConfig::default(),
        observability: ObservabilityConfig::default(),
        reconcile: ReconcileConfig::default(),
        compact: None,
    };

    let report = run_doctor_checks(&spec);
    src_my_thr.join().unwrap();
    fe_http_thr.join().unwrap();
    fe_my_thr.join().unwrap();
    let preflight = report.checks.iter().find(|c| c.name == "sink.preflight.db.ev").expect("preflight check");
    assert_eq!(preflight.status, DoctorStatus::Fail);
    assert!(
        preflight.detail.contains("use a sink supporting ordered changelog"),
        "inspect_table must refresh DUP_KEYS (accepts_ordered_op_stream=false) BEFORE capabilities(): {}",
        preflight.detail
    );
    assert!(
        report.checks.iter().any(|c| c.name == "source.mysql.grants" && c.status == DoctorStatus::Warn),
        "SQL error on SHOW GRANTS must emit explicit Warn instead of being swallowed: {:#?}",
        report.checks
    );

    // 2. Unreachable PG sink MUST emit explicit `sink.pg.connect` Fail (not silently swallowed!)
    let dead_pg_port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let local_be = LocalFsBackend::open_or_create(dir.path()).unwrap();
    local_be.put("in/data.parquet", &make_parquet_bytes(1)).unwrap();
    let pg_spec = JobSpec {
        read_mode: JobReadMode::FullSnapshot,
        source: SourceConfig::Files(FilesSourceConfig {
            path: Some(dir.path().to_path_buf()),
            s3: None,
            prefix: "in".into(),
            glob: Some("*.parquet".into()),
            format: FilesFormatSpec::Parquet,
            namespace: "db".into(),
            table: "ev".into(),
            schema: Vec::new(),
            pk_columns: vec!["id".into()],
            delimiter: None,
            has_header: true,
            null_literal: None,
            infer_hive_partitions: false,
            batch_size: 1024,
        }),
        sink: SinkConfig::Postgres {
            host: "127.0.0.1".into(),
            port: dead_pg_port,
            user: "postgres".into(),
            password: None,
            database: "db".into(),
            target_namespace: None,
            table_name: None,
            commit_mode: Default::default(),
            drop_column_policy: Default::default(),
            require_exact_once: false,
            connect_timeout_ms: 200,
            io_timeout_ms: 200,
            startup_options: None,
            flavor: Default::default(),
            tls: None,
        },
        ..spec
    };
    let pg_report = run_doctor_checks(&pg_spec);
    assert!(
        pg_report.checks.iter().any(|c| c.name == "sink.pg.connect" && c.status == DoctorStatus::Fail),
        "unreachable PG sink must emit sink.pg.connect Fail: {:#?}",
        pg_report.checks
    );

    // 3. MySQL sink cloud doctor emits explicit Warn on SQL error for @@read_only / @@super_read_only (non-1193)
    let my_err_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let my_err_port = my_err_l.local_addr().unwrap().port();
    let my_err_thr = thread::spawn(move || {
        let (mut s, _) = my_err_l.accept().unwrap();
        send_mysql_handshake_and_auth_ok(&mut s, "8.0.32");
        while let Some((_, pkt)) = read_mysql_pkt(&mut s) {
            if pkt.first() != Some(&0x03) { break; }
            let sql = String::from_utf8_lossy(&pkt[1..]).to_ascii_uppercase();
            if sql.starts_with("SET ") {
                send_mysql_pkt(&mut s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
            } else {
                send_mysql_err(&mut s, 1, 1227, "Access denied for SQL probe");
            }
        }
    });
    let mut my_checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", my_err_port, "u", None, Some("db"),
        MysqlSinkCommitMode::SingleTxnLedger, 1_000, 1_000, None, &mut my_checks, &|s| s,
    );
    my_err_thr.join().unwrap();
    assert!(
        my_checks.iter().any(|c| c.name == "sink.mysql.read_only" && c.status == DoctorStatus::Warn),
        "SQL error on @@read_only must emit Warn instead of being swallowed: {my_checks:#?}"
    );
    assert!(
        my_checks.iter().any(|c| c.name == "sink.mysql.super_read_only" && c.status == DoctorStatus::Warn),
        "non-1193 SQL error on @@super_read_only must emit Warn instead of being swallowed: {my_checks:#?}"
    );
}
