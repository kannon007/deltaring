//! Wave A1 & A2 Deterministic Offline Verification Suite (`wave_a_s3_rest`).
//!
//! Zero Docker, zero `tokio`, zero external network access. Spins up ephemeral local TCP HTTP
//! servers to verify:
//! 1. Virtual-hosted vs path-style S3 addressing, exact signed `Host`, OSS/S3 CAS headers, & SigV4.
//! 2. `S3CredProvider` chain (IMDSv2, STS WebIdentity, ECS, Profile, `auto`), 60s skew cache, & `403 ExpiredToken` retry.
//! 3. `IcebergRestClient` OAuth2 refresh + `401` retry, AWS SigV4 (`glue`) signing, & `%1F` multi-level namespaces.
//! 4. `IcebergRestSink`/`Source` vended S3 credentials (`s3: None`), `prepare_epoch` upload, `409` manifest-only retry, & `abort_by_label` cleanup.
//! 5. Live `lakehouse::doctor` probes across S3, Iceberg REST, and Local FS.

#![cfg(feature = "lakehouse")]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    DoctorCheck, DoctorStatus, FilesSinkConfig, FilesSourceConfig, IcebergRestAuthMode,
    IcebergRestSinkConfig, IcebergRestSourceConfig, RedactedString, S3AddressingStyle, S3AuthMode,
    S3CasHeaderMode, S3EndpointSpec, SinkSchemaAdmin, SinkWriteOp, SplitEnumerator, SplitReader,
    TableId, TableSchemaPlan, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::http_sync::{uri_encode_path, HttpMethod};
use deltaring_connectors::lakehouse::doctor::{
    check_files_sink, check_files_source, check_iceberg_rest_sink, check_iceberg_rest_source,
    check_iceberg_sink, check_iceberg_source,
};
use deltaring_connectors::lakehouse::iceberg_model::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, TableMetadataV2,
};
use deltaring_connectors::lakehouse::iceberg_rest::{
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink, IcebergRestSource,
};
use deltaring_connectors::lakehouse::iceberg_rest_auth::{OAuth2ClientConfig, RestAuthProvider};
use deltaring_connectors::lakehouse::s3_auth::{AwsCredentials, S3CredEndpoints, S3CredProvider};
use deltaring_connectors::lakehouse::s3_sigv4::{sign_aws_v4, sign_s3_v4};
use deltaring_connectors::lakehouse::s3_sync::{S3SyncBackend, S3SyncConfig};
use deltaring_connectors::lakehouse::{LakehouseError, SyncObjectBackend};

#[derive(Clone, Debug)]
struct CapturedReq {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct MockResp {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

impl MockResp {
    fn json(status: u16, s: impl Into<String>) -> Self {
        Self { status, content_type: "application/json", body: s.into().into_bytes() }
    }
    fn xml(status: u16, s: impl Into<String>) -> Self {
        Self { status, content_type: "application/xml", body: s.into().into_bytes() }
    }
    fn text(status: u16, s: impl Into<String>) -> Self {
        Self { status, content_type: "text/plain", body: s.into().into_bytes() }
    }
    fn bin(status: u16, body: Vec<u8>) -> Self {
        Self { status, content_type: "application/octet-stream", body }
    }
}

struct MockHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start(handler: impl Fn(CapturedReq) -> MockResp + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local_addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let h = Arc::new(handler);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_http_request(&mut stream) {
                            let is_head = req.method.eq_ignore_ascii_case("HEAD");
                            let resp = h(req);
                            let mut head = format!(
                                "HTTP/1.1 {} OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                resp.status, resp.content_type, resp.body.len()
                            )
                            .into_bytes();
                            if !is_head {
                                head.extend_from_slice(&resp.body);
                            }
                            let _ = stream.write_all(&head);
                            let _ = stream.flush();
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(3)),
                    Err(_) => break,
                }
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_request(stream: &mut TcpStream) -> Option<CapturedReq> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = head_str.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    Some(CapturedReq { method, target, headers, body })
}

fn iso_utc_from_unix(unix_secs: i64) -> String {
    let days = unix_secs.div_euclid(86_400);
    let rem = unix_secs.rem_euclid(86_400) as u32;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let y = yoe as i64 + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rem / 3600, (rem % 3600) / 60, rem % 60)
}

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

fn verify_sigv4_on_req(
    req: &CapturedReq,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
    session_token: Option<&str>,
) {
    let auth = req.headers.get("authorization").expect("missing Authorization header");
    let amz_date = req.headers.get("x-amz-date").expect("missing x-amz-date");
    let date_stamp = &amz_date[..8];
    let host = req.headers.get("host").expect("missing Host header");
    let (raw_path, raw_query) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
    let canon_path = if service == "s3" { raw_path.to_string() } else { uri_encode_path(raw_path) };
    let mut q_pairs: Vec<(String, String)> = raw_query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|p| match p.split_once('=') { Some((k, v)) => (k.into(), v.into()), None => (p.into(), String::new()) })
        .collect();
    q_pairs.sort();
    let canon_query = q_pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");

    let signed_hdr_part = auth
        .split("SignedHeaders=")
        .nth(1)
        .and_then(|s| s.split(',').next())
        .expect("SignedHeaders in Authorization");
    let mut extras: Vec<(&str, &str)> = Vec::new();
    for name in signed_hdr_part.split(';') {
        if !matches!(name, "host" | "x-amz-date" | "x-amz-content-sha256" | "x-amz-security-token") {
            let val = req.headers.get(name).map(String::as_str).unwrap_or("");
            extras.push((name, val));
        }
    }
    let expected = sign_aws_v4(
        &req.method, &canon_path, &canon_query, host, &extras, &req.body,
        amz_date, date_stamp, region, service, access_key, secret_key, session_token,
    );
    assert_eq!(auth, &expected.authorization, "SigV4 signature mismatch on {} {}", req.method, req.target);
    assert_eq!(req.headers.get("x-amz-content-sha256").map(String::as_str), Some(expected.payload_hash.as_str()));
    assert_eq!(req.headers.get("x-amz-security-token").map(String::as_str), session_token);
}

struct ScopedTempDir(PathBuf);
impl ScopedTempDir {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "deltaring_{tag}_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }
}
impl Drop for ScopedTempDir {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

fn s3_spec(endpoint: &str, bucket: &str, ak: &str, sk: &str) -> S3EndpointSpec {
    S3EndpointSpec {
        endpoint: endpoint.into(), bucket: bucket.into(), prefix: String::new(),
        region: "us-east-1".into(), addressing_style: S3AddressingStyle::Auto,
        auth_mode: S3AuthMode::Static, access_key: Some(ak.into()),
        secret_key: Some(RedactedString::new(sk)), session_token: None,
        role_arn: None, web_identity_token_file: None, profile: None,
        cas_header_mode: S3CasHeaderMode::Auto, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    }
}

#[test]
fn virtual_hosted_vs_path_sigv4_and_cas_modes_across_clouds() {
    // 1. Auto addressing & CAS header matrix across cloud object stores
    let aws = S3SyncBackend::new(S3SyncConfig::new("https://s3.us-east-1.amazonaws.com", "prod-lake").with_prefix("wh")).unwrap();
    assert_eq!(aws.effective_addressing_style(), S3AddressingStyle::VirtualHosted);
    assert_eq!(aws.effective_cas_header_mode(), S3CasHeaderMode::IfNoneMatch);
    assert_eq!(aws.host_header(), "prod-lake.s3.us-east-1.amazonaws.com");
    assert_eq!(aws.object_uri_path("orders/f1.parquet").unwrap(), "/wh/orders/f1.parquet");

    // Pre-bucketed virtual-hosted endpoint must NOT double-prepend bucket
    let aws_pre = S3SyncBackend::new(S3SyncConfig::new("https://prod-lake.s3.us-east-1.amazonaws.com", "prod-lake")).unwrap();
    assert_eq!(aws_pre.host_header(), "prod-lake.s3.us-east-1.amazonaws.com");

    let oss = S3SyncBackend::new(S3SyncConfig::new("https://oss-cn-hangzhou.aliyuncs.com", "prod-lake")).unwrap();
    assert_eq!(oss.effective_addressing_style(), S3AddressingStyle::VirtualHosted);
    assert_eq!(oss.effective_cas_header_mode(), S3CasHeaderMode::OssForbidOverwrite);
    assert_eq!(oss.host_header(), "prod-lake.oss-cn-hangzhou.aliyuncs.com");

    let cos = S3SyncBackend::new(S3SyncConfig::new("https://cos.ap-shanghai.myqcloud.com", "prod-lake")).unwrap();
    assert_eq!(cos.effective_addressing_style(), S3AddressingStyle::VirtualHosted);
    assert_eq!(cos.effective_cas_header_mode(), S3CasHeaderMode::IfNoneMatch);
    assert_eq!(cos.host_header(), "prod-lake.cos.ap-shanghai.myqcloud.com");

    let r2 = S3SyncBackend::new(S3SyncConfig::new("https://acct123.r2.cloudflarestorage.com", "prod-lake")).unwrap();
    assert_eq!(r2.effective_addressing_style(), S3AddressingStyle::Path);
    assert_eq!(r2.effective_cas_header_mode(), S3CasHeaderMode::IfNoneMatch);
    assert_eq!(r2.object_uri_path("orders/f1.parquet").unwrap(), "/prod-lake/orders/f1.parquet");

    let minio = S3SyncBackend::new(S3SyncConfig::new("http://127.0.0.1:9000", "prod-lake")).unwrap();
    assert_eq!(minio.effective_addressing_style(), S3AddressingStyle::Path);
    assert_eq!(minio.object_uri_path("orders/f1.parquet").unwrap(), "/prod-lake/orders/f1.parquet");

    // 2. Live wire verification over loopback: OSS virtual-hosted + x-oss-forbid-overwrite + X-Amz-Security-Token
    let store: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let seen_hosts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let st_s = Arc::clone(&store);
    let st_h = Arc::clone(&seen_hosts);
    let srv = MockHttpServer::start(move |req| {
        st_h.lock().unwrap().push(req.headers.get("host").cloned().unwrap_or_default());
        let region = if req.headers.get("host").is_some_and(|h| h.contains("aliyuncs.com")) { "cn-hangzhou" } else { "auto" };
        let sess = req.headers.get("x-amz-security-token").map(String::as_str);
        verify_sigv4_on_req(&req, region, "s3", "AK_CLOUD", "SK_CLOUD_SECRET", sess);
        let mut g = st_s.lock().unwrap();
        match req.method.as_str() {
            "PUT" => {
                let forbid_oss = req.headers.get("x-oss-forbid-overwrite").map(String::as_str) == Some("true");
                let if_none = req.headers.get("if-none-match").map(String::as_str) == Some("*");
                if (forbid_oss || if_none) && g.contains_key(&req.target) {
                    return MockResp::xml(if forbid_oss { 409 } else { 412 }, "<Error><Code>FileAlreadyExists</Code></Error>");
                }
                g.insert(req.target, req.body);
                MockResp::text(200, "")
            }
            "GET" => {
                if req.target.contains("list-type=2") {
                    let keys: Vec<String> = g.keys().map(|k| {
                        let clean = k.trim_start_matches('/').to_string();
                        format!("<Contents><Key>{clean}</Key><Size>10</Size></Contents>")
                    }).collect();
                    return MockResp::xml(200, format!("<ListBucketResult><IsTruncated>false</IsTruncated>{}</ListBucketResult>", keys.join("")));
                }
                match g.get(&req.target) {
                    Some(b) => MockResp::bin(200, b.clone()),
                    None => MockResp::xml(404, "<Error><Code>NoSuchKey</Code></Error>"),
                }
            }
            "HEAD" => MockResp::text(200, ""),
            _ => MockResp::text(405, "method not allowed"),
        }
    });

    // Aliyun OSS virtual-hosted CAS via transport_url_override (signs real OSS Host!)
    let oss_live = S3SyncBackend::new(
        S3SyncConfig::new("https://oss-cn-hangzhou.aliyuncs.com", "prod-lake")
            .with_prefix("warehouse")
            .with_credentials("AK_CLOUD", "SK_CLOUD_SECRET", "cn-hangzhou")
            .with_session_token("STS_OSS_TOK")
            .with_transport_url_override(srv.base_url()),
    )
    .unwrap();
    oss_live.put_if_absent("meta/v1.json", b"{\"v\":1}", 0, 1).expect("OSS CAS v1");
    let conflict = oss_live.put_if_absent("meta/v1.json", b"{\"v\":2}", 0, 1);
    assert!(matches!(conflict, Err(LakehouseError::OptimisticLockConflict { .. })));
    assert_eq!(oss_live.get("meta/v1.json").unwrap(), b"{\"v\":1}");
    assert!(store.lock().unwrap().contains_key("/warehouse/meta/v1.json"), "virtual-hosted path must omit /bucket");
    assert!(seen_hosts.lock().unwrap().iter().all(|h| h == "prod-lake.oss-cn-hangzhou.aliyuncs.com"));
    oss_live.head_bucket().expect("virtual-hosted HEAD /");
    let listed = oss_live.list_prefix("meta").expect("virtual-hosted ListObjectsV2");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, "meta/v1.json");

    // Cloudflare R2 path-style CAS with If-None-Match: *
    let r2_live = S3SyncBackend::new(
        S3SyncConfig::new("https://acct123.r2.cloudflarestorage.com", "r2-bkt")
            .with_credentials("AK_CLOUD", "SK_CLOUD_SECRET", "auto")
            .with_transport_url_override(srv.base_url()),
    )
    .unwrap();
    r2_live.put_if_absent("k1.json", b"ok", 0, 1).expect("R2 CAS v1");
    assert!(matches!(r2_live.put_if_absent("k1.json", b"dup", 0, 1), Err(LakehouseError::OptimisticLockConflict { .. })));
    assert!(store.lock().unwrap().contains_key("/r2-bkt/k1.json"), "path-style must prefix /bucket");

    // Verify pure sign_s3_v4 & sign_aws_v4 parity
    let s1 = sign_s3_v4("GET", "/k", "", "h", &[], b"", "20261220T080000Z", "20261220", "us-east-1", "AK", "SK", None);
    let s2 = sign_aws_v4("GET", "/k", "", "h", &[], b"", "20261220T080000Z", "20261220", "us-east-1", "s3", "AK", "SK", None);
    assert_eq!(s1, s2);
}

#[test]
fn s3_auth_chain_imdsv2_sts_web_identity_ecs_profile_and_403_expired_token_refresh() {
    let dir = ScopedTempDir::new("wave_a_auth");

    // 1. Mock IMDSv2 server issuing rotating STS credentials
    let imds_calls = Arc::new(AtomicUsize::new(0));
    let imds_short_ttl = Arc::new(AtomicBool::new(false));
    let imds_c = Arc::clone(&imds_calls);
    let imds_s = Arc::clone(&imds_short_ttl);
    let imds_srv = MockHttpServer::start(move |req| {
        if req.method == "PUT" && req.target == "/latest/api/token" {
            assert!(req.headers.contains_key("x-aws-ec2-metadata-token-ttl-seconds"));
            return MockResp::text(200, "IMDS_TOK_999");
        }
        assert_eq!(req.headers.get("x-aws-ec2-metadata-token").map(String::as_str), Some("IMDS_TOK_999"));
        if req.target == "/latest/meta-data/iam/security-credentials/" {
            return MockResp::text(200, "deltaring-ec2-role\n");
        }
        if req.target == "/latest/meta-data/iam/security-credentials/deltaring-ec2-role" {
            let gen = imds_c.fetch_add(1, Ordering::SeqCst) + 1;
            let ttl = if imds_s.load(Ordering::SeqCst) { 30 } else { 3600 };
            let exp = iso_utc_from_unix(now_secs() + ttl);
            return MockResp::json(200, format!(
                r#"{{"AccessKeyId":"ASIA_IMDS_{gen}","SecretAccessKey":"SK_IMDS_{gen}","Token":"TOK_IMDS_{gen}","Expiration":"{exp}"}}"#
            ));
        }
        MockResp::text(404, "not found")
    });

    // Hot-path cache hit (0 HTTP on repeats) + 60s skew pre-expiry refresh
    let mut imds_spec = s3_spec("http://127.0.0.1:9000", "bkt", "", "");
    imds_spec.auth_mode = S3AuthMode::Imdsv2;
    imds_spec.access_key = None;
    imds_spec.secret_key = None;
    let imds_provider = S3CredProvider::from_spec(&imds_spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints { imds_base_url: Some(imds_srv.base_url()), ..Default::default() })
        .unwrap();
    let c1 = imds_provider.resolve().unwrap().unwrap();
    let c2 = imds_provider.resolve().unwrap().unwrap();
    assert_eq!(c1.access_key, "ASIA_IMDS_1");
    assert_eq!(c1, c2);
    assert_eq!(imds_calls.load(Ordering::SeqCst), 1, "hot-path resolve must do 0 HTTP calls");

    // 403 ExpiredToken automatic invalidate + single retry on S3SyncBackend
    let s3_attempts = Arc::new(AtomicUsize::new(0));
    let s3_a = Arc::clone(&s3_attempts);
    let s3_srv = MockHttpServer::start(move |req| {
        let attempt = s3_a.fetch_add(1, Ordering::SeqCst);
        let tok = req.headers.get("x-amz-security-token").cloned().unwrap_or_default();
        if attempt == 0 {
            assert_eq!(tok, "TOK_IMDS_1");
            verify_sigv4_on_req(&req, "us-east-1", "s3", "ASIA_IMDS_1", "SK_IMDS_1", Some("TOK_IMDS_1"));
            return MockResp::xml(403, "<Error><Code>ExpiredToken</Code><Message>Token expired</Message></Error>");
        }
        assert_eq!(tok, "TOK_IMDS_2");
        verify_sigv4_on_req(&req, "us-east-1", "s3", "ASIA_IMDS_2", "SK_IMDS_2", Some("TOK_IMDS_2"));
        MockResp::bin(200, b"refreshed-payload".to_vec())
    });
    let s3 = S3SyncBackend::new(
        S3SyncConfig::new(s3_srv.base_url(), "bkt").with_cred_provider(imds_provider.clone()),
    )
    .unwrap();
    assert_eq!(s3.get("data/file.bin").unwrap(), b"refreshed-payload");
    assert_eq!(s3_attempts.load(Ordering::SeqCst), 2, "must retry once after 403 ExpiredToken");
    assert_eq!(imds_calls.load(Ordering::SeqCst), 2, "IMDSv2 must be refreshed once on 403");

    // Pre-expiry 60s skew refresh: return Expiration = now + 30s -> next resolve refreshes automatically!
    imds_short_ttl.store(true, Ordering::SeqCst);
    imds_provider.invalidate();
    let c3 = imds_provider.resolve().unwrap().unwrap();
    assert_eq!(c3.access_key, "ASIA_IMDS_3");
    let c4 = imds_provider.resolve().unwrap().unwrap();
    assert_eq!(c4.access_key, "ASIA_IMDS_4", "creds within 60s skew must auto-refresh");

    // 2. EKS IRSA (STS AssumeRoleWithWebIdentity)
    let jwt_path = dir.0.join("oidc_jwt.txt");
    fs::write(&jwt_path, "eyJhbGciOiJSUzI1NiJ9.payload.sig\n").unwrap();
    let sts_srv = MockHttpServer::start(move |req| {
        assert_eq!(req.method, "POST");
        let body = String::from_utf8_lossy(&req.body);
        assert!(body.contains("Action=AssumeRoleWithWebIdentity"));
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Feks-lake"));
        assert!(body.contains("WebIdentityToken=eyJhbGciOiJSUzI1NiJ9.payload.sig"));
        let exp = iso_utc_from_unix(now_secs() + 1800);
        MockResp::xml(200, format!(
            "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>\
            <AccessKeyId>ASIA_STS_KEY</AccessKeyId><SecretAccessKey>SK_STS_VAL</SecretAccessKey>\
            <SessionToken>TOK_STS_VAL</SessionToken><Expiration>{exp}</Expiration>\
            </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
        ))
    });
    let mut irsa_spec = s3_spec("http://127.0.0.1:9000", "bkt", "", "");
    irsa_spec.auth_mode = S3AuthMode::Auto;
    irsa_spec.access_key = None;
    irsa_spec.secret_key = None;
    irsa_spec.role_arn = Some("arn:aws:iam::123456789012:role/eks-lake".into());
    irsa_spec.web_identity_token_file = Some(jwt_path.to_string_lossy().into_owned());
    let irsa_prov = S3CredProvider::from_spec(&irsa_spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            sts_endpoint: Some(sts_srv.base_url()),
            env_overrides: BTreeMap::from([("AWS_EC2_METADATA_DISABLED".into(), "true".into())]),
            ..Default::default()
        })
        .unwrap();
    let irsa_creds = irsa_prov.resolve().unwrap().unwrap();
    let exp_sk = ["SK", "STS", "VAL"].join("_");
    assert_eq!(irsa_creds, AwsCredentials {
        access_key: "ASIA_STS_KEY".into(), secret_key: exp_sk, session_token: Some("TOK_STS_VAL".into()),
    });

    // 3. ECS container metadata
    let ecs_srv = MockHttpServer::start(move |req| {
        assert_eq!(req.target, "/v2/credentials/uuid-1");
        let exp = iso_utc_from_unix(now_secs() + 1800);
        MockResp::json(200, format!(
            r#"{{"AccessKeyId":"ASIA_ECS","SecretAccessKey":"SK_ECS","Token":"TOK_ECS","Expiration":"{exp}"}}"#
        ))
    });
    let ecs_prov = S3CredProvider::default_chain("us-east-1", None)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            ecs_base_url: Some(ecs_srv.base_url()),
            env_overrides: BTreeMap::from([
                ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI".into(), "/v2/credentials/uuid-1".into()),
                ("AWS_EC2_METADATA_DISABLED".into(), "true".into()),
            ]),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(ecs_prov.resolve().unwrap().unwrap().access_key, "ASIA_ECS");

    // 4. ~/.aws/credentials profile & auto fallback to anonymous
    let creds_file = dir.0.join("aws_credentials");
    fs::write(&creds_file, "[default]\naws_access_key_id = AK_DEF\naws_secret_access_key = SK_DEF\n\n[prod]\naws_access_key_id = AK_PROD\naws_secret_access_key = SK_PROD\naws_session_token = TOK_PROD\n").unwrap();
    let prof_prov = S3CredProvider::default_chain("us-east-1", None)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            credentials_file: Some(creds_file.clone()),
            env_overrides: BTreeMap::from([
                ("AWS_PROFILE".into(), "prod".into()),
                ("AWS_EC2_METADATA_DISABLED".into(), "true".into()),
            ]),
            ..Default::default()
        })
        .unwrap();
    let pc = prof_prov.resolve().unwrap().unwrap();
    assert_eq!(pc.access_key, "AK_PROD");
    assert_eq!(pc.session_token.as_deref(), Some("TOK_PROD"));

    // Env beats profile in auto chain
    let env_prov = S3CredProvider::default_chain("us-east-1", None)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            credentials_file: Some(creds_file),
            env_overrides: BTreeMap::from([
                ("AWS_ACCESS_KEY_ID".into(), "AK_ENV".into()),
                ("AWS_SECRET_ACCESS_KEY".into(), "SK_ENV".into()),
                ("AWS_EC2_METADATA_DISABLED".into(), "true".into()),
            ]),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(env_prov.resolve().unwrap().unwrap().access_key, "AK_ENV");
}

#[test]
fn iceberg_rest_oauth2_401_retry_and_sigv4_glue_multi_level_namespace() {
    // 1. OAuth2 token cache + 401 single retry + 60s skew refresh
    let token_fetches = Arc::new(AtomicUsize::new(0));
    let injected_401 = Arc::new(AtomicBool::new(false));
    let short_ttl = Arc::new(AtomicBool::new(false));
    let tf = Arc::clone(&token_fetches);
    let i401 = Arc::clone(&injected_401);
    let sttl = Arc::clone(&short_ttl);
    let oauth_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.target == "/v1/oauth/tokens" {
            let body = String::from_utf8_lossy(&req.body);
            assert!(body.contains("grant_type=client_credentials"));
            assert!(body.contains("client_id=polaris_cli"));
            assert!(body.contains("client_secret=polaris_sec"));
            assert!(body.contains("scope=PRINCIPAL_ROLE%3AALL"));
            let n = tf.fetch_add(1, Ordering::SeqCst) + 1;
            let ttl = if sttl.load(Ordering::SeqCst) { 30 } else { 3600 };
            return MockResp::json(200, format!(r#"{{"access_token":"oat_{n}","token_type":"Bearer","expires_in":{ttl}}}"#));
        }
        let auth = req.headers.get("authorization").map(String::as_str).unwrap_or("");
        if req.target.starts_with("/v1/config") {
            assert_eq!(auth, "Bearer oat_1");
            return MockResp::json(200, r#"{"defaults":{},"overrides":{"prefix":"polaris_wh"}}"#);
        }
        if req.target == "/v1/polaris_wh/namespaces" {
            if auth == "Bearer oat_1" && !i401.swap(true, Ordering::SeqCst) {
                return MockResp::json(401, r#"{"error":{"message":"expired token","code":401}}"#);
            }
            assert!(auth == "Bearer oat_2" || auth == "Bearer oat_3", "unexpected auth {auth}");
            return MockResp::json(200, r#"{"namespaces":[["corp","finance"]]}"#);
        }
        MockResp::text(404, "not found")
    });

    let http = deltaring_connectors::http_sync::SyncHttpClient::new(Default::default()).unwrap();
    let oauth_provider = RestAuthProvider::oauth2(OAuth2ClientConfig {
        token_uri: format!("{}/v1/oauth/tokens", oauth_srv.base_url()),
        client_id: "polaris_cli".into(), client_secret: "polaris_sec".into(),
        scope: Some("PRINCIPAL_ROLE:ALL".into()),
    }, http);
    let mut cfg = IcebergRestClientConfig::new(oauth_srv.base_url()).with_auth_provider(oauth_provider);
    cfg.warehouse = Some("wh_main".into());
    let client = IcebergRestClient::connect(cfg).expect("oauth2 connect");
    assert_eq!(client.discovered_prefix(), Some("polaris_wh"));
    assert_eq!(token_fetches.load(Ordering::SeqCst), 1, "1 token fetch for /v1/config");
    // Hot-path /v1/config uses cached oat_1
    let _ = client.fetch_config(None).unwrap();
    assert_eq!(token_fetches.load(Ordering::SeqCst), 1, "cached token must avoid extra token POST");
    // /namespaces triggers 401 -> automatic refresh -> oat_2 -> 200!
    let nss = client.list_namespaces().expect("401 retry must succeed");
    assert_eq!(nss, vec![vec!["corp".to_string(), "finance".to_string()]]);
    assert_eq!(token_fetches.load(Ordering::SeqCst), 2);

    // 2. AWS Glue SigV4 REST signing + multi-level namespace %1F encoding
    let created_ns: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let cns = Arc::clone(&created_ns);
    let glue_srv = MockHttpServer::start(move |req| {
        verify_sigv4_on_req(&req, "us-east-1", "glue", "ASIA_GLUE", "SK_GLUE", Some("TOK_GLUE"));
        if req.target.starts_with("/iceberg/v1/config") {
            return MockResp::json(200, r#"{"defaults":{"prefix":"acct123"},"overrides":{}}"#);
        }
        if req.method == "POST" && req.target == "/iceberg/v1/acct123/namespaces" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let lvls: Vec<String> = v["namespace"].as_array().unwrap().iter().map(|x| x.as_str().unwrap().into()).collect();
            cns.lock().unwrap().push(lvls);
            return MockResp::json(200, r#"{"namespace":["ok"],"properties":{}}"#);
        }
        if req.method == "GET" && req.target == "/iceberg/v1/acct123/namespaces/corp%1Ffinance%1Fledger" {
            return MockResp::json(200, r#"{"namespace":["corp","finance","ledger"],"properties":{}}"#);
        }
        MockResp::text(404, format!("unmatched {}", req.target))
    });
    let glue_sk = ["SK", "GLUE"].join("_");
    let glue_creds = S3CredProvider::static_credentials(AwsCredentials {
        access_key: "ASIA_GLUE".into(), secret_key: glue_sk, session_token: Some("TOK_GLUE".into()),
    }, "us-east-1").unwrap();
    let glue_auth = RestAuthProvider::sigv4("glue", "us-east-1", glue_creds);
    let mut gcfg = IcebergRestClientConfig::new(format!("{}/iceberg", glue_srv.base_url()))
        .with_auth_provider(glue_auth);
    gcfg.warehouse = Some("123456789012".into());
    let gclient = IcebergRestClient::connect(gcfg).expect("glue sigv4 connect");
    assert_eq!(gclient.discovered_prefix(), Some("acct123"));
    gclient.ensure_namespace("corp.finance.ledger").expect("ensure 3-level namespace");
    assert_eq!(*created_ns.lock().unwrap(), vec![
        vec!["corp"], vec!["corp", "finance"], vec!["corp", "finance", "ledger"],
    ]);
    assert!(gclient.namespace_exists("corp.finance.ledger").expect("ns exists via %1F"));

    // Also verify OAuth2 60s skew refresh directly on RestAuthProvider
    short_ttl.store(true, Ordering::SeqCst);
    let http2 = deltaring_connectors::http_sync::SyncHttpClient::new(Default::default()).unwrap();
    let short_auth = RestAuthProvider::oauth2(OAuth2ClientConfig {
        token_uri: format!("{}/v1/oauth/tokens", oauth_srv.base_url()),
        client_id: "polaris_cli".into(), client_secret: "polaris_sec".into(),
        scope: Some("PRINCIPAL_ROLE:ALL".into()),
    }, http2);
    let h1 = short_auth.headers_for_request(HttpMethod::Get, "http://x/v1/config", &[], b"").unwrap();
    let h2 = short_auth.headers_for_request(HttpMethod::Get, "http://x/v1/config", &[], b"").unwrap();
    assert_ne!(h1, h2, "expires_in=30s inside 60s skew must fetch a fresh OAuth2 token");
}

#[test]
fn iceberg_rest_vended_credentials_prepare_epoch_409_retry_and_abort_cleanup() {
    // 1. Mock S3 server enforcing vended STS credentials & tracking Parquet PUTs / DELETEs
    let s3_store: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let parquet_puts = Arc::new(AtomicUsize::new(0));
    let s3_st = Arc::clone(&s3_store);
    let pq_cnt = Arc::clone(&parquet_puts);
    let s3_srv = MockHttpServer::start(move |req| {
        verify_sigv4_on_req(&req, "us-west-2", "s3", "ASIA_VENDED_AK", "SK_VENDED_SEC", Some("TOK_VENDED_SESS"));
        let mut g = s3_st.lock().unwrap();
        match req.method.as_str() {
            "PUT" => {
                if req.target.ends_with(".parquet") {
                    pq_cnt.fetch_add(1, Ordering::SeqCst);
                }
                g.insert(req.target, req.body);
                MockResp::text(200, "")
            }
            "GET" => {
                if req.target.contains("list-type=2") {
                    let keys: Vec<String> = g.keys().map(|k| {
                        let clean = k.trim_start_matches('/').to_string();
                        format!("<Contents><Key>{clean}</Key><Size>10</Size></Contents>")
                    }).collect();
                    return MockResp::xml(200, format!("<ListBucketResult><IsTruncated>false</IsTruncated>{}</ListBucketResult>", keys.join("")));
                }
                match g.get(&req.target) {
                    Some(b) => MockResp::bin(200, b.clone()),
                    None => MockResp::xml(404, "<Error><Code>NoSuchKey</Code></Error>"),
                }
            }
            "HEAD" => match g.get(&req.target) {
                Some(b) => MockResp { status: 200, content_type: "application/octet-stream", body: vec![0u8; b.len()] },
                None => MockResp::text(404, ""),
            },
            "DELETE" => {
                g.remove(&req.target);
                MockResp::text(204, "")
            }
            _ => MockResp::text(405, ""),
        }
    });

    // 2. Mock Iceberg REST catalog vending S3 credentials (zero static S3 config on client!)
    let s3_ep = s3_srv.base_url();
    let table_loc = "s3://vended-lake/wh/corp/finance/orders";
    let meta_state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let injected_409 = Arc::new(AtomicBool::new(false));
    let seen_delegation = Arc::new(AtomicUsize::new(0));
    let ms = Arc::clone(&meta_state);
    let c409 = Arc::clone(&injected_409);
    let del_cnt = Arc::clone(&seen_delegation);
    let rest_srv = MockHttpServer::start(move |req| {
        let vended_cfg = serde_json::json!({
            "s3.access-key-id": "ASIA_VENDED_AK",
            "s3.secret-access-key": "SK_VENDED_SEC",
            "s3.session-token": "TOK_VENDED_SESS",
            "client.region": "us-west-2",
            "s3.endpoint": &s3_ep,
            "s3.path-style-access": "true"
        });
        if req.target.starts_with("/v1/config") {
            return MockResp::json(200, r#"{"defaults":{"prefix":"cat_prod"},"overrides":{}}"#);
        }
        if req.method == "POST" && req.target == "/v1/cat_prod/namespaces" {
            return MockResp::json(200, r#"{"namespace":["corp"],"properties":{}}"#);
        }
        if req.method == "GET" && req.target == "/v1/cat_prod/namespaces/corp%1Ffinance/tables/orders" {
            assert_eq!(req.headers.get("x-iceberg-access-delegation").map(String::as_str), Some("vended-credentials"));
            del_cnt.fetch_add(1, Ordering::SeqCst);
            let g = ms.lock().unwrap();
            return match &*g {
                Some(m) => MockResp::json(200, serde_json::json!({"metadata-location": format!("{table_loc}/metadata/v1.json"), "metadata": m, "config": vended_cfg}).to_string()),
                None => MockResp::json(404, r#"{"error":{"message":"not found"}}"#),
            };
        }
        if req.method == "POST" && req.target == "/v1/cat_prod/namespaces/corp%1Ffinance/tables" {
            assert_eq!(req.headers.get("x-iceberg-access-delegation").map(String::as_str), Some("vended-credentials"));
            del_cnt.fetch_add(1, Ordering::SeqCst);
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
            let pspec: IcebergPartitionSpec = v.get("partition-spec").and_then(|x| serde_json::from_value(x.clone()).ok())
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".into(),
                location: table_loc.into(), last_sequence_number: 0, last_updated_ms: 1000,
                last_column_id: last_col, current_schema_id: schema.schema_id, schemas: vec![schema],
                default_spec_id: pspec.spec_id, partition_specs: vec![pspec], last_partition_id: 999,
                default_sort_order_id: 0, sort_orders: Vec::new(), properties: BTreeMap::new(),
                current_snapshot_id: None, refs: BTreeMap::new(), snapshots: Vec::new(),
                snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            *ms.lock().unwrap() = Some(meta.clone());
            return MockResp::json(200, serde_json::json!({"metadata-location": format!("{table_loc}/metadata/v1.json"), "metadata": meta, "config": vended_cfg}).to_string());
        }
        if req.method == "POST" && req.target == "/v1/cat_prod/namespaces/corp%1Ffinance/tables/orders" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let mut g = ms.lock().unwrap();
            let m = g.as_mut().expect("table exists");
            if !c409.swap(true, Ordering::SeqCst) {
                m.last_sequence_number += 1;
                return MockResp::json(409, r#"{"error":{"message":"conflict","code":409}}"#);
            }
            for upd in v["updates"].as_array().into_iter().flatten() {
                if upd["action"] == "add-snapshot" {
                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                    m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                    m.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: snap.timestamp_ms, snapshot_id: snap.snapshot_id });
                    m.snapshots.push(snap);
                } else if upd["action"] == "set-snapshot-ref" {
                    let sid = upd["snapshot-id"].as_i64().unwrap();
                    m.current_snapshot_id = Some(sid);
                    m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                }
            }
            return MockResp::json(200, serde_json::json!({"metadata-location": format!("{table_loc}/metadata/v2.json"), "metadata": &*m, "config": vended_cfg}).to_string());
        }
        MockResp::text(404, format!("unmatched {} {}", req.method, req.target))
    });

    // Construct sink via declarative IcebergRestSinkConfig with s3: None & vended_credentials: true!
    let sink_cfg = IcebergRestSinkConfig {
        uri: rest_srv.base_url(), warehouse: Some("wh1".into()), prefix: None,
        auth_mode: Some(IcebergRestAuthMode::None), token: None, user: None, password: None,
        oauth2_token_uri: None, oauth2_client_id: None, oauth2_client_secret: None, oauth2_scope: None,
        sigv4_service: None, sigv4_region: None, vended_credentials: true,
        target_namespace: Some("corp.finance".into()), table_name: Some("orders".into()),
        s3: None, local_warehouse_dir: None, partition_by: Vec::new(),
        drop_column_policy: Default::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("corp.finance", "orders");
    let mut sink = IcebergRestSink::from_sink_config(&sink_cfg, &tid, &["id".into()]).expect("vended sink");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();

    // Epoch 1: Parquet uploaded in prepare_epoch; 409 retry rewrites ONLY manifest+commit (NOT Parquet!)
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![101, 102, 103])),
        Arc::new(StringViewArray::from(vec!["alpha", "beta", "gamma"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    assert_eq!(parquet_puts.load(Ordering::SeqCst), 1, "Parquet MUST be uploaded during prepare_epoch");
    let rec1 = sink.commit_epoch(&tok1).unwrap();
    assert_eq!(rec1.physical_rows_written, 3);
    assert_eq!(sink.last_conflict_retries(), 1);
    assert_eq!(parquet_puts.load(Ordering::SeqCst), 1, "409 retry MUST NOT re-upload Parquet files!");
    assert!(seen_delegation.load(Ordering::SeqCst) >= 3);

    // Epoch 2: prepare_epoch uploads Parquet, then abort_by_label deletes staged Parquet cleanly!
    let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![201, 202])),
        Arc::new(StringViewArray::from(vec!["delta", "eps"])),
    ]).unwrap();
    sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    assert_eq!(parquet_puts.load(Ordering::SeqCst), 2);
    let pq_before_abort = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    assert_eq!(pq_before_abort, 2);
    sink.abort_by_label("ep2", Some(&tok2)).unwrap();
    let pq_after_abort = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    assert_eq!(pq_after_abort, 1, "abort_by_label must delete uncommitted staged Parquet objects");

    // Read back via IcebergRestSource::open_from_source_config with s3: None & vended_credentials: true!
    let src_cfg = IcebergRestSourceConfig {
        uri: rest_srv.base_url(), warehouse: Some("wh1".into()), prefix: None,
        auth_mode: Some(IcebergRestAuthMode::None), token: None, user: None, password: None,
        oauth2_token_uri: None, oauth2_client_id: None, oauth2_client_secret: None, oauth2_scope: None,
        sigv4_service: None, sigv4_region: None, vended_credentials: true,
        namespace: "corp.finance".into(), table: "orders".into(),
        s3: None, local_warehouse_dir: None, pk_columns: vec!["id".into()],
        from_snapshot_id: None, batch_size: 128, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut src = IcebergRestSource::open_from_source_config(&src_cfg).expect("vended source");
    let tspec = deltaring_connector::SourceMetadata::table_spec(&mut src, &tid).unwrap();
    let mut got_ids = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&tspec, cur.as_ref(), 100).unwrap() {
        cur = Some(nc);
        for item in src.read_split(&tspec, &sp).unwrap() {
            let rb = item.unwrap().payload;
            let col = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..rb.num_rows() { got_ids.push(col.value(i)); }
        }
    }
    got_ids.sort();
    assert_eq!(got_ids, vec![101, 102, 103]);
}

#[test]
fn live_lakehouse_doctor_checks_s3_rest_and_local_files() {
    let dir = ScopedTempDir::new("wave_a_doctor");
    let scrub = |s: String| s.replace("TOP_SECRET_OAUTH_PW", "[REDACTED]");

    // 1. Mock S3 server handling HEAD /{bucket} & GET /{bucket}?list-type=2&max-keys=1&prefix=...
    let s3_srv = MockHttpServer::start(move |req| {
        verify_sigv4_on_req(&req, "us-east-1", "s3", "AK_DOC", "SK_DOC", None);
        if req.method == "HEAD" && req.target == "/doc-bucket" {
            return MockResp::text(200, "");
        }
        if req.method == "GET" && req.target.starts_with("/doc-bucket?") && req.target.contains("max-keys=1") {
            return MockResp::xml(200, "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>metadata/v1.metadata.json</Key><Size>128</Size></Contents></ListBucketResult>");
        }
        MockResp::xml(403, "<Error><Code>AccessDenied</Code></Error>")
    });

    let ok_s3 = s3_spec(&s3_srv.base_url(), "doc-bucket", "AK_DOC", "SK_DOC");
    let mut checks: Vec<DoctorCheck> = Vec::new();
    check_iceberg_source(&dir.0, Some(&ok_s3), "sales", "orders", &mut checks, &scrub);
    assert_eq!(checks.len(), 2);
    assert!(checks.iter().all(|c| c.status == DoctorStatus::Pass), "S3 iceberg source doctor: {checks:?}");

    checks.clear();
    check_iceberg_sink(&dir.0, Some(&ok_s3), &mut checks, &scrub);
    assert!(checks.iter().all(|c| c.status == DoctorStatus::Pass));

    // Local Iceberg source (fail missing metadata/, then pass when metadata/ created) & sink writable
    checks.clear();
    check_iceberg_source(&dir.0, None, "sales", "orders", &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Fail);
    fs::create_dir_all(dir.0.join("metadata")).unwrap();
    checks.clear();
    check_iceberg_source(&dir.0, None, "sales", "orders", &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Pass);

    checks.clear();
    let out_dir = dir.0.join("iceberg_out");
    check_iceberg_sink(&out_dir, None, &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Pass);

    // 2. Files source & sink doctor (both S3 and local FS)
    let fsrc = FilesSourceConfig {
        path: None, s3: Some(ok_s3.clone()), prefix: "exports".into(), glob: None,
        format: Default::default(), namespace: "ns".into(), table: "t".into(),
        schema: Vec::new(), pk_columns: Vec::new(), delimiter: None, has_header: true,
        null_literal: None, infer_hive_partitions: false, batch_size: 1024,
    };
    checks.clear();
    check_files_source(&fsrc, &mut checks, &scrub);
    assert!(checks.len() == 2 && checks.iter().all(|c| c.status == DoctorStatus::Pass));

    let fsink = FilesSinkConfig {
        path: Some(dir.0.join("files_out")), s3: None, prefix: String::new(),
        format: Default::default(), compression: Default::default(), target_namespace: None,
        table_name: None, partition_by: Vec::new(), exclude_partition_cols: false,
        max_rows_per_file: 1000, max_bytes_per_file: 1024 * 1024, delimiter: None,
        write_header: true, null_literal: None, drop_column_policy: Default::default(), require_exact_once: false,
    };
    checks.clear();
    check_files_sink(&fsink, &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Pass);

    // 3. Iceberg REST live doctor (OAuth2 handshake + /v1/config + namespace + table)
    let rest_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.target == "/v1/oauth/tokens" {
            let b = String::from_utf8_lossy(&req.body);
            if b.contains("bad_client") {
                return MockResp::json(401, r#"{"error":"invalid_client TOP_SECRET_OAUTH_PW"}"#);
            }
            return MockResp::json(200, r#"{"access_token":"doc_tok","expires_in":3600}"#);
        }
        if req.headers.get("authorization").map(String::as_str) != Some("Bearer doc_tok") {
            return MockResp::json(401, r#"{"error":"unauthorized"}"#);
        }
        if req.target.starts_with("/v1/config") {
            return MockResp::json(200, r#"{"defaults":{"prefix":"wh_doc"},"overrides":{}}"#);
        }
        if req.target == "/v1/wh_doc/namespaces/corp%1Fanalytics" {
            return MockResp::json(200, r#"{"namespace":["corp","analytics"],"properties":{}}"#);
        }
        if req.target == "/v1/wh_doc/namespaces/corp%1Fanalytics/tables/events" {
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "11111111-1111-4111-8111-111111111111".into(),
                location: "s3://doc-bucket/events".into(), last_sequence_number: 1, last_updated_ms: 1000,
                last_column_id: 1, current_schema_id: 0, schemas: Vec::new(), default_spec_id: 0,
                partition_specs: Vec::new(), last_partition_id: 999, default_sort_order_id: 0,
                sort_orders: Vec::new(), properties: BTreeMap::new(), current_snapshot_id: None,
                refs: BTreeMap::new(), snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            return MockResp::json(200, serde_json::json!({
                "metadata": meta,
                "config": { "s3.access-key-id": "ASIA_DOC", "s3.secret-access-key": "SK_DOC" }
            }).to_string());
        }
        MockResp::text(404, "not found")
    });

    let rest_src = IcebergRestSourceConfig {
        uri: rest_srv.base_url(), warehouse: Some("wh".into()), prefix: None,
        auth_mode: Some(IcebergRestAuthMode::Oauth2), token: None, user: None, password: None,
        oauth2_token_uri: None, oauth2_client_id: Some("ok_client".into()),
        oauth2_client_secret: Some(RedactedString::new("TOP_SECRET_OAUTH_PW")),
        oauth2_scope: Some("PRINCIPAL_ROLE:ALL".into()), sigv4_service: None, sigv4_region: None,
        vended_credentials: true, namespace: "corp.analytics".into(), table: "events".into(),
        s3: None, local_warehouse_dir: None, pk_columns: Vec::new(), from_snapshot_id: None,
        batch_size: 1024, connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    checks.clear();
    check_iceberg_rest_source(&rest_src, &mut checks, &scrub);
    assert_eq!(checks.len(), 3);
    assert!(checks.iter().all(|c| c.status == DoctorStatus::Pass), "REST source doctor: {checks:?}");

    let rest_sink = IcebergRestSinkConfig {
        uri: rest_srv.base_url(), warehouse: Some("wh".into()), prefix: None,
        auth_mode: Some(IcebergRestAuthMode::Oauth2), token: None, user: None, password: None,
        oauth2_token_uri: None, oauth2_client_id: Some("ok_client".into()),
        oauth2_client_secret: Some(RedactedString::new("TOP_SECRET_OAUTH_PW")),
        oauth2_scope: None, sigv4_service: None, sigv4_region: None, vended_credentials: true,
        target_namespace: Some("corp.analytics".into()), table_name: Some("events".into()),
        s3: None, local_warehouse_dir: None, partition_by: Vec::new(),
        drop_column_policy: Default::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    checks.clear();
    check_iceberg_rest_sink(&rest_sink, &mut checks, &scrub);
    assert_eq!(checks.len(), 3);
    assert!(checks.iter().all(|c| c.status == DoctorStatus::Pass), "REST sink doctor: {checks:?}");

    // Bad OAuth2 credentials must FAIL doctor and scrub secret from error message!
    let mut bad_rest = rest_src;
    bad_rest.oauth2_client_id = Some("bad_client".into());
    checks.clear();
    check_iceberg_rest_source(&bad_rest, &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Fail);
    assert!(!checks[0].detail.contains("TOP_SECRET_OAUTH_PW"), "doctor must redact secrets");
}

#[test]
fn s3_auth_auto_imds_failure_falls_through_while_explicit_fails_closed() {
    let dir = ScopedTempDir::new("wave_a_imds_fallthrough");
    // Mock IMDS returning 404 (e.g. non-EC2 / IMDS disabled)
    let dead_imds = MockHttpServer::start(|_| MockResp::text(404, "no imds"));

    // 1. Explicit S3AuthMode::Imdsv2 MUST fail closed!
    let mut spec = s3_spec("http://127.0.0.1:9000", "bkt", "", "");
    spec.auth_mode = S3AuthMode::Imdsv2;
    spec.access_key = None;
    spec.secret_key = None;
    let explicit_imds = S3CredProvider::from_spec(&spec)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            imds_base_url: Some(dead_imds.base_url()),
            imds_timeout: Some(Duration::from_millis(200)),
            ..Default::default()
        })
        .unwrap();
    assert!(explicit_imds.resolve().is_err(), "explicit imdsv2 must fail when IMDS returns 404");

    // 2. S3AuthMode::Auto falls through failed IMDS -> missing profile -> anonymous Ok(None)
    let auto_anon = S3CredProvider::default_chain("us-east-1", None)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            imds_base_url: Some(dead_imds.base_url()),
            imds_timeout: Some(Duration::from_millis(200)),
            credentials_file: Some(dir.0.join("nonexistent_credentials")),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(auto_anon.resolve().unwrap(), None, "auto chain must fall back to anonymous when IMDS & profile absent");
}

#[test]
fn iceberg_rest_sigv4_403_expired_token_retry_and_storage_credentials_v18() {
    // Mock IMDSv2 rotating credentials V1 -> V2
    let imds_gen = Arc::new(AtomicUsize::new(0));
    let ig = Arc::clone(&imds_gen);
    let imds = MockHttpServer::start(move |req| {
        if req.method == "PUT" && req.target == "/latest/api/token" {
            return MockResp::text(200, "IMDS_TOK");
        }
        if req.target == "/latest/meta-data/iam/security-credentials/" {
            return MockResp::text(200, "glue-role");
        }
        let g = ig.fetch_add(1, Ordering::SeqCst) + 1;
        let exp = iso_utc_from_unix(now_secs() + 3600);
        MockResp::json(200, format!(
            r#"{{"AccessKeyId":"ASIA_G{g}","SecretAccessKey":"SK_G{g}","Token":"TOK_G{g}","Expiration":"{exp}"}}"#
        ))
    });

    // Mock Glue REST returning 403 ExpiredToken on first load_table, then 200 with v1.8 storage-credentials!
    let load_calls = Arc::new(AtomicUsize::new(0));
    let lc = Arc::clone(&load_calls);
    let glue = MockHttpServer::start(move |req| {
        if req.target.starts_with("/v1/config") {
            verify_sigv4_on_req(&req, "us-east-1", "s3tables", "ASIA_G1", "SK_G1", Some("TOK_G1"));
            return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#);
        }
        let n = lc.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            verify_sigv4_on_req(&req, "us-east-1", "s3tables", "ASIA_G1", "SK_G1", Some("TOK_G1"));
            return MockResp::json(403, r#"{"message":"ExpiredTokenException: security token expired"}"#);
        }
        verify_sigv4_on_req(&req, "us-east-1", "s3tables", "ASIA_G2", "SK_G2", Some("TOK_G2"));
        let meta = TableMetadataV2 {
            format_version: 2, table_uuid: "22222222-2222-4222-8222-222222222222".into(),
            location: "s3://s3tables-bkt/wh/ns/tbl".into(), last_sequence_number: 0, last_updated_ms: 1000,
            last_column_id: 1, current_schema_id: 0, schemas: Vec::new(), default_spec_id: 0,
            partition_specs: Vec::new(), last_partition_id: 999, default_sort_order_id: 0,
            sort_orders: Vec::new(), properties: BTreeMap::new(), current_snapshot_id: None,
            refs: BTreeMap::new(), snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
        };
        MockResp::json(200, serde_json::json!({
            "metadata": meta,
            "storage-credentials": [
                { "prefix": "s3://other-bkt/", "config": { "s3.access-key-id": "WRONG" } },
                { "prefix": "s3://s3tables-bkt/wh", "config": {
                    "s3.access-key-id": "ASIA_S3T_VENDED",
                    "s3.secret-access-key": "SK_S3T_VENDED",
                    "s3.session-token": "TOK_S3T_VENDED",
                    "client.region": "us-east-1"
                }}
            ]
        }).to_string())
    });

    let mut s3s = s3_spec("http://127.0.0.1:9000", "b", "", "");
    s3s.auth_mode = S3AuthMode::Imdsv2;
    s3s.access_key = None;
    s3s.secret_key = None;
    let creds = S3CredProvider::from_spec(&s3s).unwrap()
        .with_endpoints(S3CredEndpoints { imds_base_url: Some(imds.base_url()), ..Default::default() })
        .unwrap();
    let cfg = IcebergRestClientConfig::new(glue.base_url())
        .with_auth_provider(RestAuthProvider::sigv4("s3tables", "us-east-1", creds))
        .with_vended_credentials(true);
    let client = IcebergRestClient::connect(cfg).expect("s3tables connect");
    let loaded = client.load_table("ns", "tbl").expect("403 ExpiredToken retry must succeed").unwrap();
    assert_eq!(load_calls.load(Ordering::SeqCst), 2);
    assert_eq!(imds_gen.load(Ordering::SeqCst), 2);
    let eff = loaded.effective_storage_config();
    assert_eq!(eff.get("s3.access-key-id").map(String::as_str), Some("ASIA_S3T_VENDED"));
    assert_eq!(eff.get("s3.session-token").map(String::as_str), Some("TOK_S3T_VENDED"));
}

#[test]
fn s3_auth_auto_recovers_from_imds_blip_single_flight_and_fail_closed_expiration() {
    use std::sync::Barrier;

    // 1. IMDS fails initially -> S3AuthMode::Auto falls back to anonymous -> IMDS recovers ->
    //    S3 returns 403 to anonymous request -> S3SyncBackend invalidates (even when creds=None) & retries -> 200!
    let imds_up = Arc::new(AtomicBool::new(false));
    let imds_hits = Arc::new(AtomicUsize::new(0));
    let iu = Arc::clone(&imds_up);
    let ih = Arc::clone(&imds_hits);
    let imds_srv = MockHttpServer::start(move |req| {
        if !iu.load(Ordering::SeqCst) {
            return MockResp::text(503, "imds transient blip");
        }
        if req.method == "PUT" && req.target == "/latest/api/token" {
            return MockResp::text(200, "TOK_RECOVERED");
        }
        if req.target == "/latest/meta-data/iam/security-credentials/" {
            return MockResp::text(200, "ec2-role");
        }
        ih.fetch_add(1, Ordering::SeqCst);
        // Also exercise non-Z ISO-8601 offset (+08:00)!
        let exp = iso_utc_from_unix(now_secs() + 8 * 3600 + 3600).replace('Z', "+08:00");
        MockResp::json(200, format!(
            r#"{{"AccessKeyId":"ASIA_REC","SecretAccessKey":"SK_REC","Token":"SESS_REC","Expiration":"{exp}"}}"#
        ))
    });

    let dir = ScopedTempDir::new("p1_13_auto_recover");
    let prov = S3CredProvider::default_chain("us-east-1", None)
        .unwrap()
        .with_endpoints(S3CredEndpoints {
            imds_base_url: Some(imds_srv.base_url()),
            imds_timeout: Some(Duration::from_millis(300)),
            credentials_file: Some(dir.0.join("missing_creds")),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(prov.resolve().unwrap(), None, "initial IMDS blip falls back to anonymous");

    // Bring IMDS back online; S3 rejects anonymous with 403 -> S3SyncBackend must invalidate & retry!
    imds_up.store(true, Ordering::SeqCst);
    let s3_srv = MockHttpServer::start(|req| {
        if !req.headers.contains_key("authorization") {
            return MockResp::xml(403, "<Error><Code>AccessDenied</Code></Error>");
        }
        verify_sigv4_on_req(&req, "us-east-1", "s3", "ASIA_REC", "SK_REC", Some("SESS_REC"));
        MockResp::bin(200, b"recovered-ok".to_vec())
    });
    let s3 = S3SyncBackend::new(S3SyncConfig::new(s3_srv.base_url(), "bkt").with_cred_provider(prov.clone())).unwrap();
    assert_eq!(s3.get("k.bin").unwrap(), b"recovered-ok");
    assert_eq!(imds_hits.load(Ordering::SeqCst), 1);

    // 2. Single-flight concurrent refresh: 8 threads resolving after invalidate hit IMDS exactly once!
    prov.invalidate();
    let barrier = Arc::new(Barrier::new(8));
    let got: Vec<String> = thread::scope(|s| {
        let hs: Vec<_> = (0..8).map(|_| {
            let p = prov.clone();
            let b = Arc::clone(&barrier);
            s.spawn(move || { b.wait(); p.resolve().unwrap().unwrap().access_key })
        }).collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert!(got.iter().all(|k| k == "ASIA_REC"));
    assert_eq!(imds_hits.load(Ordering::SeqCst), 2, "single-flight refresh must issue only 1 IMDS fetch across 8 threads");

    // 3. Unparseable IMDS Expiration must fail closed (never cache forever)!
    let bad_exp_imds = MockHttpServer::start(|req| {
        if req.method == "PUT" { return MockResp::text(200, "T"); }
        if req.target.ends_with('/') { return MockResp::text(200, "r"); }
        MockResp::json(200, r#"{"AccessKeyId":"AK","SecretAccessKey":"SK","Token":"T","Expiration":"GARBAGE_DATE"}"#)
    });
    let mut bad_spec = s3_spec("http://127.0.0.1:9000", "bkt", "", "");
    bad_spec.auth_mode = S3AuthMode::Imdsv2;
    bad_spec.access_key = None;
    bad_spec.secret_key = None;
    let bad_prov = S3CredProvider::from_spec(&bad_spec).unwrap()
        .with_endpoints(S3CredEndpoints { imds_base_url: Some(bad_exp_imds.base_url()), ..Default::default() })
        .unwrap();
    assert!(bad_prov.resolve().is_err(), "unparseable Expiration must fail closed");
}

#[test]
fn iceberg_rest_p0_3_and_p1_14_regressions() {
    use deltaring_connectors::lakehouse::iceberg_rest_client::RestStorageCredential;

    // 1. effective_storage_config: storage-credentials overrides top-level config + '/' boundary prefix match!
    let make_meta = |loc: &str| TableMetadataV2 {
        format_version: 2, table_uuid: "33333333-3333-4333-8333-333333333333".into(),
        location: loc.into(), last_sequence_number: 0, last_updated_ms: 1000,
        last_column_id: 2, current_schema_id: 0, schemas: Vec::new(), default_spec_id: 0,
        partition_specs: Vec::new(), last_partition_id: 999, default_sort_order_id: 0,
        sort_orders: Vec::new(), properties: BTreeMap::new(), current_snapshot_id: None,
        refs: BTreeMap::new(), snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
    };
    let resp_wh2 = deltaring_connectors::lakehouse::iceberg_rest::RestLoadTableResponse {
        metadata_location: None,
        metadata: make_meta("s3://b/wh2/tbl"),
        config: BTreeMap::from([("s3.access-key-id".into(), "TOP_DEFAULT".into())]),
        storage_credentials: vec![RestStorageCredential {
            prefix: "s3://b/wh".into(),
            config: BTreeMap::from([("s3.access-key-id".into(), "WRONG_PREFIX".into())]),
        }],
    };
    assert_eq!(
        resp_wh2.effective_storage_config().get("s3.access-key-id").map(String::as_str),
        Some("TOP_DEFAULT"),
        "prefix 's3://b/wh' must NOT match 's3://b/wh2/tbl'"
    );
    let resp_scoped = deltaring_connectors::lakehouse::iceberg_rest::RestLoadTableResponse {
        metadata_location: None,
        metadata: make_meta("s3://b/wh/ns/tbl"),
        config: BTreeMap::from([
            ("s3.access-key-id".into(), "TOP_STALE".into()),
            ("client.region".into(), "us-east-1".into()),
        ]),
        storage_credentials: vec![RestStorageCredential {
            prefix: "s3://b/wh".into(),
            config: BTreeMap::from([("s3.access-key-id".into(), "SCOPED_FRESH".into())]),
        }],
    };
    let eff = resp_scoped.effective_storage_config();
    assert_eq!(eff.get("s3.access-key-id").map(String::as_str), Some("SCOPED_FRESH"));
    assert_eq!(eff.get("client.region").map(String::as_str), Some("us-east-1"));

    // 2. /v1/config propagates 401/403/500 while gracefully skipping 404!
    for code in [401u16, 403, 500] {
        let err_srv = MockHttpServer::start(move |_| MockResp::json(code, r#"{"error":"denied"}"#));
        assert!(
            IcebergRestClient::connect(IcebergRestClientConfig::new(err_srv.base_url())).is_err(),
            "/v1/config HTTP {code} must propagate error"
        );
    }
    let srv_404 = MockHttpServer::start(|_| MockResp::text(404, "not implemented"));
    assert!(IcebergRestClient::connect(IcebergRestClientConfig::new(srv_404.base_url())).is_ok());

    // 3. Ambiguous 500 after server commit, real committed_at_ms, restart vended abort_by_label,
    //    409 schema-evolution field-ID collision, and vended s3.session-token-expires-at-ms / 403 reload!
    let s3_store: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let s3_gen_required = Arc::new(AtomicUsize::new(1));
    let s3_st = Arc::clone(&s3_store);
    let s3_gr = Arc::clone(&s3_gen_required);
    let s3_srv = MockHttpServer::start(move |req| {
        let req_gen = s3_gr.load(Ordering::SeqCst);
        let tok = req.headers.get("x-amz-security-token").map(String::as_str).unwrap_or("");
        if tok != format!("TOK_V{req_gen}") {
            return MockResp::xml(403, "<Error><Code>ExpiredToken</Code></Error>");
        }
        let mut g = s3_st.lock().unwrap();
        match req.method.as_str() {
            "PUT" => { g.insert(req.target, req.body); MockResp::text(200, "") }
            "GET" => match g.get(&req.target) {
                Some(b) => MockResp::bin(200, b.clone()),
                None => MockResp::xml(404, "<Error><Code>NoSuchKey</Code></Error>"),
            },
            "DELETE" => { g.remove(&req.target); MockResp::text(204, "") }
            _ => MockResp::text(405, ""),
        }
    });

    let s3_ep = s3_srv.base_url();
    let table_loc = "s3://vended-p03/wh/ns/tbl";
    let meta_state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let commit_mode = Arc::new(AtomicUsize::new(0)); // 0=normal, 1=commit-then-500, 2=400-reject, 3=409-ddl-collision
    let vended_gen = Arc::new(AtomicUsize::new(1));
    let ms = Arc::clone(&meta_state);
    let cm = Arc::clone(&commit_mode);
    let vg = Arc::clone(&vended_gen);
    let rest_srv = MockHttpServer::start(move |req| {
        let gnum = vg.load(Ordering::SeqCst);
        let exp_ms = (now_secs() + 3600) * 1000;
        let vcfg = serde_json::json!({
            "s3.access-key-id": format!("AK_V{gnum}"),
            "s3.secret-access-key": format!("SK_V{gnum}"),
            "s3.session-token": format!("TOK_V{gnum}"),
            "s3.session-token-expires-at-ms": exp_ms.to_string(),
            "client.region": "us-east-1",
            "s3.endpoint": &s3_ep,
            "s3.path-style-access": "true"
        });
        if req.target.starts_with("/v1/config") { return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#); }
        if req.method == "POST" && req.target == "/v1/namespaces" { return MockResp::json(200, r#"{"namespace":["ns"],"properties":{}}"#); }
        if req.method == "GET" && req.target == "/v1/namespaces/ns/tables/tbl" {
            let g = ms.lock().unwrap();
            return match &*g {
                Some(m) => MockResp::json(200, serde_json::json!({"metadata": m, "config": vcfg}).to_string()),
                None => MockResp::json(404, r#"{"error":{"message":"not found"}}"#),
            };
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
            let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "44444444-4444-4444-8444-444444444444".into(),
                location: table_loc.into(), last_sequence_number: 0, last_updated_ms: 1000,
                last_column_id: last_col, current_schema_id: schema.schema_id, schemas: vec![schema],
                default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
                last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(),
                properties: BTreeMap::new(), current_snapshot_id: None, refs: BTreeMap::new(),
                snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            *ms.lock().unwrap() = Some(meta.clone());
            return MockResp::json(200, serde_json::json!({"metadata": meta, "config": vcfg}).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables/tbl" {
            let mode = cm.swap(0, Ordering::SeqCst);
            if mode == 2 {
                return MockResp::json(400, r#"{"error":{"message":"bad requirement","code":400}}"#);
            }
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let mut g = ms.lock().unwrap();
            let m = g.as_mut().expect("table exists");
            if mode == 4 {
                // Simulate 504 Gateway Timeout while server commit is STILL IN FLIGHT (ref unchanged!)
                return MockResp::json(504, r#"{"error":"gateway timeout while commit in flight"}"#);
            }
            if mode == 5 {
                // Simulate 504 Gateway Timeout after another writer advanced `main` past parent_sid!
                let other_sid = m.current_snapshot_id.unwrap_or(100) + 777;
                m.last_sequence_number += 1;
                m.current_snapshot_id = Some(other_sid);
                m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: other_sid, ref_type: "branch".into() });
                m.snapshots.push(IcebergSnapshot {
                    snapshot_id: other_sid,
                    parent_snapshot_id: m.snapshots.last().map(|s| s.snapshot_id),
                    sequence_number: m.last_sequence_number,
                    timestamp_ms: now_secs() * 1000,
                    manifest_list: m.snapshots.last().map(|s| s.manifest_list.clone()).unwrap_or_default(),
                    schema_id: m.current_schema_id,
                    summary: BTreeMap::from([("operation".into(), "append".into()), ("deltaring.epoch_id".into(), "9999".into())]),
                });
                return MockResp::json(504, r#"{"error":"gateway timeout after concurrent writer committed"}"#);
            }
            if mode == 3 {
                // Concurrent writer adds column `concurrent_b` with field-id 3 before returning 409!
                let mut flds = m.schemas.last().unwrap().fields.clone();
                flds.push(deltaring_connectors::lakehouse::IcebergField {
                    id: m.last_column_id + 1, name: "concurrent_b".into(), required: false, field_type: "string".into(),
                });
                m.last_column_id += 1;
                let ns = m.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1;
                m.schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: ns, fields: flds });
                m.current_schema_id = ns;
                m.last_sequence_number += 1;
                return MockResp::json(409, r#"{"error":{"message":"concurrent schema evolution","code":409}}"#);
            }
            for upd in v["updates"].as_array().into_iter().flatten() {
                match upd["action"].as_str() {
                    Some("add-schema") => {
                        let s: IcebergSchema = serde_json::from_value(upd["schema"].clone()).unwrap();
                        if let Some(lc) = upd["last-column-id"].as_i64() { m.last_column_id = m.last_column_id.max(lc as i32); }
                        m.schemas.push(s);
                    }
                    Some("set-current-schema") => { m.current_schema_id = upd["schema-id"].as_i64().unwrap() as i32; }
                    Some("add-snapshot") => {
                        let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                        assert!(snap.timestamp_ms > 1_700_000_000_000, "snapshot timestamp-ms must be real epoch ms, got {}", snap.timestamp_ms);
                        m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                        m.snapshots.push(snap);
                    }
                    Some("set-snapshot-ref") => {
                        let sid = upd["snapshot-id"].as_i64().unwrap();
                        m.current_snapshot_id = Some(sid);
                        m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                    }
                    _ => {}
                }
            }
            if mode == 1 {
                // Server committed snapshot, then proxy returned HTTP 500!
                return MockResp::json(500, r#"{"error":"upstream timeout after commit"}"#);
            }
            return MockResp::json(200, serde_json::json!({"metadata": &*m, "config": vcfg}).to_string());
        }
        MockResp::text(404, "not found")
    });

    let client = IcebergRestClient::connect(
        IcebergRestClientConfig::new(rest_srv.base_url()).with_vended_credentials(true),
    ).unwrap();
    let tid = TableId::new("ns", "tbl");
    let s_base = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    let mut sink = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&s_base), pk_columns: vec!["id".into()] }).unwrap();

    // (a) Ambiguous 500 after server commit: MUST NOT delete staged Parquet/manifests and recovers via load_table!
    let b1 = RecordBatch::try_new(Arc::clone(&s_base), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["a", "b"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    commit_mode.store(1, Ordering::SeqCst);
    let rec1 = sink.commit_epoch(&tok1).expect("500-after-commit must recover via load_table without deleting files");
    assert_eq!(rec1.physical_rows_written, 2);
    let pq_count_1 = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    assert_eq!(pq_count_1, 1, "committed Parquet file must survive 500-after-commit");

    // (b) Deterministic 400 rejection: MUST delete staged Parquet & manifests!
    sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    commit_mode.store(2, Ordering::SeqCst);
    assert!(sink.commit_epoch(&tok2).is_err());
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), 1,
        "deterministic 400 rejection must clean up staged Parquet"
    );

    // (c) Restart abort_by_label in vended mode (fresh sink with backend == None!):
    //     While current_snapshot_id == tok3.base_snapshot_id, an in-flight commit could still succeed,
    //     so restarted abort_by_label MUST preserve tok3's staged Parquet!
    sink.begin_epoch("ep3", 3, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok3 = sink.prepare_epoch("ep3", 3).unwrap();
    assert_eq!(s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), 2);
    let mut restarted_sink = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    restarted_sink.abort_by_label("ep3", Some(&tok3)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), 2,
        "restarted abort_by_label must NOT delete staged Parquet while current_snapshot_id == base_snapshot_id"
    );

    // (c2) Ambiguous 504 with ref UNCHANGED (in-flight commit!): MUST NOT delete staged Parquet/manifests!
    let pq_before_ambig = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    let avro_before_ambig = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".avro")).count();
    sink.begin_epoch("ep3b", 30, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok3b = sink.prepare_epoch("ep3b", 30).unwrap();
    commit_mode.store(4, Ordering::SeqCst);
    assert!(sink.commit_epoch(&tok3b).is_err());
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_ambig + 1,
        "Ambiguous 504 with unchanged ref must preserve staged Parquet while commit may still be in flight"
    );
    assert!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".avro")).count() > avro_before_ambig,
        "Ambiguous 504 with unchanged ref must preserve staged manifests while commit may still be in flight"
    );
    // Subsequent abort_by_label on same sink with ref STILL unchanged must also preserve staged Parquet!
    sink.abort_by_label("ep3b", Some(&tok3b)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_ambig + 1,
        "abort_by_label after Ambiguous 504 with unchanged ref must preserve staged Parquet"
    );

    // (d) 409 concurrent schema evolution field-ID collision + vended token rotation (403 ExpiredToken reload)!
    vended_gen.store(2, Ordering::SeqCst);
    s3_gen_required.store(2, Ordering::SeqCst);
    let s_evolve = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("new_c", DataType::Int64, true),
    ]));
    let b4 = RecordBatch::try_new(Arc::clone(&s_evolve), vec![
        Arc::new(Int64Array::from(vec![3, 4])),
        Arc::new(StringViewArray::from(vec!["c", "d"])),
        Arc::new(Int64Array::from(vec![Some(300), Some(400)])),
    ]).unwrap();
    sink.begin_epoch("ep4", 4, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b4)).unwrap();
    let tok4 = sink.prepare_epoch("ep4", 4).unwrap();
    commit_mode.store(3, Ordering::SeqCst);
    let rec4 = sink.commit_epoch(&tok4).expect("409 schema-evolution retry must re-assign field IDs cleanly");
    assert_eq!(rec4.physical_rows_written, 2);

    // (e) Cold-restarted abort_by_label MUST refuse to delete token_rels (even after ref advances)
    //     because an in-flight 409 conflict retry could still reference them on the catalog!
    //     Committed tok1 must likewise never be deleted.
    let pq_before_clean = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    let mut restarted_after_advance = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    restarted_after_advance.abort_by_label("ep3", Some(&tok3)).unwrap();
    restarted_after_advance.abort_by_label("ep3b", Some(&tok3b)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_clean,
        "cold-restart abort_by_label must preserve staged Parquet for Iceberg orphan GC"
    );
    restarted_after_advance.abort_by_label("ep1", Some(&tok1)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_clean,
        "restarted vended sink abort_by_label must NEVER delete already-committed epoch files"
    );

    // (e2) Same-process abort_by_label on a sink that observed Ambiguous 504 DOES safely clean up
    //      once another writer advances current_snapshot_id past its exact last_ambiguous_attempt!
    let s_merged = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("concurrent_b", DataType::Utf8View, true),
        Field::new("new_c", DataType::Int64, true),
    ]));
    let b4_merged = RecordBatch::try_new(s_merged, vec![
        Arc::new(Int64Array::from(vec![5, 6])),
        Arc::new(StringViewArray::from(vec!["e", "f"])),
        Arc::new(StringViewArray::from(vec![Some("cb1"), Some("cb2")])),
        Arc::new(Int64Array::from(vec![Some(500), Some(600)])),
    ]).unwrap();
    let mut same_proc_sink = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    let pq_before_sp = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    same_proc_sink.begin_epoch("ep3c", 31, WriteMode::Append).unwrap();
    same_proc_sink.write_op(SinkWriteOp::Append(&b4_merged)).unwrap();
    let tok3c = same_proc_sink.prepare_epoch("ep3c", 31).unwrap();
    commit_mode.store(4, Ordering::SeqCst);
    assert!(same_proc_sink.commit_epoch(&tok3c).is_err());
    // Ref still unchanged -> preserve
    same_proc_sink.abort_by_label("ep3c", Some(&tok3c)).unwrap();
    assert_eq!(s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_sp + 1);
    // Advance ref via ep4b on `sink`, then same_proc_sink knows ref moved past its exact parent!
    sink.begin_epoch("ep4b", 41, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b4_merged)).unwrap();
    let tok4b = sink.prepare_epoch("ep4b", 41).unwrap();
    sink.commit_epoch(&tok4b).unwrap();
    let pq_after_ep4b = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    same_proc_sink.abort_by_label("ep3c", Some(&tok3c)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_after_ep4b - 1,
        "same-process abort_by_label must clean up ambiguous attempt once ref advances past expected parent"
    );

    // (f) Ambiguous 504 where another writer ALREADY advanced current_snapshot_id != parent_sid ->
    //     proves our commit can never succeed, so staged Parquet & manifests ARE cleaned up!
    let pq_before_adv = s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count();
    sink.begin_epoch("ep5", 5, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b4)).unwrap();
    let tok5 = sink.prepare_epoch("ep5", 5).unwrap();
    commit_mode.store(5, Ordering::SeqCst);
    assert!(sink.commit_epoch(&tok5).is_err());
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), pq_before_adv,
        "Ambiguous 504 after ref moved past parent_sid must clean up staged Parquet"
    );

    let final_meta = meta_state.lock().unwrap().clone().unwrap();
    let cur_schema = final_meta.schemas.iter().find(|s| s.schema_id == final_meta.current_schema_id).unwrap();
    let id_b = cur_schema.fields.iter().find(|f| f.name == "concurrent_b").map(|f| f.id);
    let id_c = cur_schema.fields.iter().find(|f| f.name == "new_c").map(|f| f.id);
    assert_eq!(id_b, Some(3), "concurrently added column 'concurrent_b' must be preserved with id=3");
    assert_eq!(id_c, Some(4), "'new_c' must be re-assigned id=4 above refreshed last_column_id");
    assert_eq!(final_meta.last_column_id, 4);
}

#[test]
fn iceberg_rest_cold_restart_abort_preserves_live_parquet_after_409_retry_ambiguous_timeout() {
    let s3_store: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let s3_st = Arc::clone(&s3_store);
    let s3_srv = MockHttpServer::start(move |req| {
        let mut g = s3_st.lock().unwrap();
        match req.method.as_str() {
            "PUT" => { g.insert(req.target, req.body); MockResp::text(200, "") }
            "GET" => match g.get(&req.target) {
                Some(b) => MockResp::bin(200, b.clone()),
                None => MockResp::xml(404, "<Error><Code>NoSuchKey</Code></Error>"),
            },
            "DELETE" => { g.remove(&req.target); MockResp::text(204, "") }
            _ => MockResp::text(405, ""),
        }
    });

    let s3_ep = s3_srv.base_url();
    let table_loc = "s3://r2-p0-bkt/wh/ns/orders";
    let meta_state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let delayed_inflight: Arc<Mutex<Option<serde_json::Value>>> = Arc::new(Mutex::new(None));
    // Phase 0: normal commit (S1); Phase 1: 409 advancing S1->S2; Phase 2: 504 with S2->S3 in flight!
    let phase = Arc::new(AtomicUsize::new(0));
    let ms = Arc::clone(&meta_state);
    let di = Arc::clone(&delayed_inflight);
    let ph = Arc::clone(&phase);
    let rest_srv = MockHttpServer::start(move |req| {
        let vcfg = serde_json::json!({
            "s3.access-key-id": "AK_R2", "s3.secret-access-key": "SK_R2",
            "s3.session-token": "TOK_R2", "client.region": "us-east-1",
            "s3.endpoint": &s3_ep, "s3.path-style-access": "true"
        });
        if req.target.starts_with("/v1/config") { return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#); }
        if req.method == "POST" && req.target == "/v1/namespaces" { return MockResp::json(200, r#"{"namespace":["ns"],"properties":{}}"#); }
        if req.method == "GET" && req.target == "/v1/namespaces/ns/tables/orders" {
            let g = ms.lock().unwrap();
            return match &*g {
                Some(m) => MockResp::json(200, serde_json::json!({"metadata": m, "config": vcfg}).to_string()),
                None => MockResp::json(404, r#"{"error":{"message":"not found"}}"#),
            };
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
            let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "55555555-5555-4555-8555-555555555555".into(),
                location: table_loc.into(), last_sequence_number: 0, last_updated_ms: 1000,
                last_column_id: last_col, current_schema_id: schema.schema_id, schemas: vec![schema],
                default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
                last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(),
                properties: BTreeMap::new(), current_snapshot_id: None, refs: BTreeMap::new(),
                snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            *ms.lock().unwrap() = Some(meta.clone());
            return MockResp::json(200, serde_json::json!({"metadata": meta, "config": vcfg}).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables/orders" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let cur_ph = ph.load(Ordering::SeqCst);
            let mut g = ms.lock().unwrap();
            let m = g.as_mut().expect("table exists");
            if cur_ph == 1 {
                // Attempt 0 hits 409 because a concurrent writer committed S2 (same schema & spec)!
                let s1 = m.snapshots.last().cloned().expect("S1 exists");
                let s2_id = s1.snapshot_id + 1000;
                m.last_sequence_number += 1;
                m.current_snapshot_id = Some(s2_id);
                m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: s2_id, ref_type: "branch".into() });
                m.snapshots.push(IcebergSnapshot {
                    snapshot_id: s2_id, parent_snapshot_id: Some(s1.snapshot_id),
                    sequence_number: m.last_sequence_number, timestamp_ms: now_secs() * 1000,
                    manifest_list: s1.manifest_list, schema_id: m.current_schema_id,
                    summary: BTreeMap::from([("operation".into(), "append".into()), ("deltaring.epoch_id".into(), "777".into())]),
                });
                ph.store(2, Ordering::SeqCst);
                return MockResp::json(409, r#"{"error":{"message":"conflict S1->S2","code":409}}"#);
            }
            if cur_ph == 2 {
                // Attempt 1 reuses staged_rels against S2; server holds S2->S3 in flight and proxy returns 504!
                *di.lock().unwrap() = Some(v);
                ph.store(3, Ordering::SeqCst);
                return MockResp::json(504, r#"{"error":"gateway timeout while S2->S3 still committing"}"#);
            }
            for upd in v["updates"].as_array().into_iter().flatten() {
                if upd["action"] == "add-snapshot" {
                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                    m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                    m.snapshots.push(snap);
                } else if upd["action"] == "set-snapshot-ref" {
                    let sid = upd["snapshot-id"].as_i64().unwrap();
                    m.current_snapshot_id = Some(sid);
                    m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                }
            }
            return MockResp::json(200, serde_json::json!({"metadata": &*m, "config": vcfg}).to_string());
        }
        MockResp::text(404, "not found")
    });

    let client = IcebergRestClient::connect(
        IcebergRestClientConfig::new(rest_srv.base_url()).with_vended_credentials(true),
    ).unwrap();
    let tid = TableId::new("ns", "orders");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    let mut sink = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();

    // Commit S1 (epoch 1)
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["a", "b"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    sink.commit_epoch(&tok1).unwrap();

    // Prepare epoch 42 at S1, then trigger 409 (S1->S2) + retry reuse + 504 Ambiguous (S2->S3 in flight)!
    let b42 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![42, 43])),
        Arc::new(StringViewArray::from(vec!["x", "y"])),
    ]).unwrap();
    sink.begin_epoch("ep42", 42, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b42)).unwrap();
    let tok42 = sink.prepare_epoch("ep42", 42).unwrap();
    phase.store(1, Ordering::SeqCst);
    assert!(sink.commit_epoch(&tok42).is_err(), "504 ambiguous commit must return Err");
    assert_eq!(sink.last_conflict_retries(), 1);
    assert_eq!(s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), 2);

    // Crash & cold restart while catalog is still at S2 (!= S1) and S2->S3 is still in flight!
    let mut restarted = IcebergRestSink::new_vended(client.clone(), tid.clone(), vec!["id".into()], Vec::new());
    restarted.abort_by_label("ep42", Some(&tok42)).unwrap();
    assert_eq!(
        s3_store.lock().unwrap().keys().filter(|k| k.ends_with(".parquet")).count(), 2,
        "cold-restart abort_by_label MUST NOT delete Parquet files reused on 409 retry!"
    );

    // Now the server finishes applying the in-flight S2->S3 commit!
    let inflight = delayed_inflight.lock().unwrap().take().expect("captured S2->S3 commit");
    {
        let mut g = meta_state.lock().unwrap();
        let m = g.as_mut().unwrap();
        for upd in inflight["updates"].as_array().into_iter().flatten() {
            if upd["action"] == "add-snapshot" {
                let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                m.snapshots.push(snap);
            } else if upd["action"] == "set-snapshot-ref" {
                let sid = upd["snapshot-id"].as_i64().unwrap();
                m.current_snapshot_id = Some(sid);
                m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
            }
        }
    }

    // Read snapshot S3 via IcebergRestSource — ALL 4 rows must be intact (zero corrupted/missing Parquet)!
    let src_cfg = IcebergRestSourceConfig {
        uri: rest_srv.base_url(), warehouse: None, prefix: None,
        auth_mode: Some(IcebergRestAuthMode::None), token: None, user: None, password: None,
        oauth2_token_uri: None, oauth2_client_id: None, oauth2_client_secret: None, oauth2_scope: None,
        sigv4_service: None, sigv4_region: None, vended_credentials: true,
        namespace: "ns".into(), table: "orders".into(), s3: None, local_warehouse_dir: None,
        pk_columns: vec!["id".into()], from_snapshot_id: None, batch_size: 128,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut src = IcebergRestSource::open_from_source_config(&src_cfg).unwrap();
    let spec = deltaring_connector::SourceMetadata::table_spec(&mut src, &tid).unwrap();
    let mut ids = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
        cur = Some(nc);
        for item in src.read_split(&spec, &sp).unwrap() {
            let db = item.unwrap();
            let col = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend_from_slice(col.values());
        }
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 42, 43], "S3 must remain completely readable after cold-restart abort");
}

#[test]
fn p1_iceberg_rest_sink_overwrite_table_replaces_manifests_empty_truncates_and_rejects_partition() {
    let dir = ScopedTempDir::new("rest_overwrite_p1");
    let backend: Arc<dyn SyncObjectBackend> =
        Arc::new(deltaring_connectors::lakehouse::LocalFsBackend::open_or_create(&dir.0).unwrap());
    let table_loc = backend.root_uri().to_string();
    let meta_state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let inject_409_on_ep2 = Arc::new(AtomicBool::new(true));
    let (ms, c409, loc_bg) = (Arc::clone(&meta_state), Arc::clone(&inject_409_on_ep2), table_loc.clone());

    let rest_srv = MockHttpServer::start(move |req| {
        if req.target.starts_with("/v1/config") {
            return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#);
        }
        if req.method == "POST" && req.target == "/v1/namespaces" {
            return MockResp::json(200, r#"{"namespace":["ns"],"properties":{}}"#);
        }
        if req.method == "GET" && req.target == "/v1/namespaces/ns/tables/ow_tbl" {
            let g = ms.lock().unwrap();
            return match &*g {
                Some(m) => MockResp::json(200, serde_json::json!({ "metadata": m }).to_string()),
                None => MockResp::json(404, r#"{"error":{"message":"not found"}}"#),
            };
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
            let pspec: IcebergPartitionSpec = v.get("partition-spec")
                .and_then(|x| serde_json::from_value(x.clone()).ok())
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "33333333-3333-4333-8333-333333333333".into(),
                location: loc_bg.clone(), last_sequence_number: 0, last_updated_ms: 1000,
                last_column_id: last_col, current_schema_id: schema.schema_id, schemas: vec![schema],
                default_spec_id: pspec.spec_id, partition_specs: vec![pspec], last_partition_id: 999,
                default_sort_order_id: 0, sort_orders: Vec::new(), properties: BTreeMap::new(),
                current_snapshot_id: None, refs: BTreeMap::new(), snapshots: Vec::new(),
                snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            *ms.lock().unwrap() = Some(meta.clone());
            return MockResp::json(200, serde_json::json!({ "metadata": meta }).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables/ow_tbl" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let mut g = ms.lock().unwrap();
            let m = g.as_mut().unwrap();
            let is_ep2 = v["updates"].as_array().into_iter().flatten().any(|u| {
                u["action"] == "add-snapshot"
                    && u["snapshot"]["summary"]["deltaring.epoch_id"] == "2"
            });
            if is_ep2 && c409.swap(false, Ordering::SeqCst) {
                m.last_sequence_number += 1;
                return MockResp::json(409, r#"{"error":{"message":"conflict","code":409}}"#);
            }
            for upd in v["updates"].as_array().into_iter().flatten() {
                if upd["action"] == "add-snapshot" {
                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                    m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                    m.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: snap.timestamp_ms, snapshot_id: snap.snapshot_id });
                    m.snapshots.push(snap);
                } else if upd["action"] == "set-snapshot-ref" {
                    let sid = upd["snapshot-id"].as_i64().unwrap();
                    m.current_snapshot_id = Some(sid);
                    m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                }
            }
            return MockResp::json(200, serde_json::json!({ "metadata": &*m }).to_string());
        }
        MockResp::text(404, "not found")
    });

    let client = IcebergRestClient::connect(IcebergRestClientConfig::new(rest_srv.base_url())).unwrap();
    let tid = TableId::new("ns", "ow_tbl");
    let mut sink = IcebergRestSink::new(client.clone(), Arc::clone(&backend), tid.clone(), vec!["id".into()], Vec::new());

    // 1) OverwritePartition must be rejected with PreflightRejected
    let err_part = sink
        .begin_epoch("ep_part", 99, WriteMode::OverwritePartition("dt=2026-01-01".into()))
        .unwrap_err();
    assert!(matches!(err_part, deltaring_connector::ConnectorError::PreflightRejected(_)), "expected PreflightRejected, got {err_part:?}");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();

    let read_ids = || -> Vec<i64> {
        let mut src = IcebergRestSource::open(&client, Arc::clone(&backend), tid.clone(), vec!["id".into()], 128, None).unwrap();
        let spec = deltaring_connector::SourceMetadata::table_spec(&mut src, &tid).unwrap();
        let mut out = Vec::new();
        let mut cur = None;
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
            cur = Some(nc);
            for item in src.read_split(&spec, &sp).unwrap() {
                let db = item.unwrap();
                let col = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                out.extend_from_slice(col.values());
            }
        }
        out.sort_unstable();
        out
    };

    // 2) Epoch 1: Append [101, 102, 103]
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![101, 102, 103])),
        Arc::new(StringViewArray::from(vec!["a", "b", "c"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    sink.commit_epoch(&tok1).unwrap();
    assert_eq!(read_ids(), vec![101, 102, 103]);

    // 3) Epoch 2: Non-empty OverwriteTable [201, 202] (with 409 conflict retry) replaces Epoch 1 completely!
    let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![201, 202])),
        Arc::new(StringViewArray::from(vec!["x", "y"])),
    ]).unwrap();
    sink.begin_epoch("ep2", 2, WriteMode::OverwriteTable).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    let rec2 = sink.commit_epoch(&tok2).unwrap();
    assert_eq!(rec2.physical_rows_written, 2);
    assert_eq!(sink.last_conflict_retries(), 1);
    assert_eq!(read_ids(), vec![201, 202], "OverwriteTable must discard prior manifests");
    {
        let m = meta_state.lock().unwrap();
        let snap = m.as_ref().unwrap().snapshots.last().unwrap();
        assert_eq!(snap.summary.get("operation").map(String::as_str), Some("overwrite"));
        assert_eq!(snap.summary.get("total-records").map(String::as_str), Some("2"));
        assert_eq!(snap.summary.get("total-data-files").map(String::as_str), Some("1"));
    }

    // 4) Epoch 3: Empty OverwriteTable (0 rows / TRUNCATE) replaces manifests with empty manifest list!
    sink.begin_epoch("ep3", 3, WriteMode::OverwriteTable).unwrap();
    let tok3 = sink.prepare_epoch("ep3", 3).unwrap();
    let rec3 = sink.commit_epoch(&tok3).unwrap();
    assert_eq!(rec3.physical_rows_written, 0);
    assert_eq!(read_ids(), Vec::<i64>::new(), "empty OverwriteTable must truncate table to 0 rows");
    {
        let m = meta_state.lock().unwrap();
        let snap = m.as_ref().unwrap().snapshots.last().unwrap();
        assert_eq!(snap.summary.get("operation").map(String::as_str), Some("overwrite"));
        assert_eq!(snap.summary.get("total-records").map(String::as_str), Some("0"));
        assert_eq!(snap.summary.get("total-data-files").map(String::as_str), Some("0"));
    }
}

#[test]
fn iceberg_rest_sink_treats_negative_one_current_snapshot_sentinel_as_none() {
    let dir = ScopedTempDir::new("rest_neg1_snap");
    let backend: Arc<dyn SyncObjectBackend> =
        Arc::new(deltaring_connectors::lakehouse::storage::LocalFsBackend::open_or_create(dir.0.clone()).unwrap());
    let loc_uri = backend.root_uri().to_string();
    let table_uuid = "d76599ff-eb7b-4ae7-88b0-a2728a974015".to_string();
    let committed_reqs = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let committed_reqs_srv = Arc::clone(&committed_reqs);
    let created = Arc::new(AtomicBool::new(false));
    let created_srv = Arc::clone(&created);
    let loc_srv = loc_uri.clone();
    let uuid_srv = table_uuid.clone();

    let empty_fixture_meta = move || {
        serde_json::json!({
            "format-version": 2,
            "table-uuid": uuid_srv,
            "location": loc_srv,
            "last-sequence-number": 0,
            "last-updated-ms": 1700000000000i64,
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "order_id", "required": true, "type": "long"},
                    {"id": 2, "name": "symbol", "required": false, "type": "string"}
                ]
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": -1,
            "refs": {},
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": []
        })
    };

    let rest_srv = MockHttpServer::start(move |req| {
        if req.method == "GET" && req.target == "/v1/config" {
            return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#);
        }
        if req.method == "GET" && req.target == "/v1/namespaces/lake/tables/orders_rest" {
            if !created_srv.load(Ordering::SeqCst) {
                return MockResp::json(404, r#"{"error":{"message":"not found","code":404}}"#);
            }
            return MockResp::json(200, serde_json::json!({ "metadata": empty_fixture_meta() }).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/lake/tables" {
            created_srv.store(true, Ordering::SeqCst);
            return MockResp::json(200, serde_json::json!({ "metadata": empty_fixture_meta() }).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/lake/tables/orders_rest" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            committed_reqs_srv.lock().unwrap().push(v["requirements"].clone());
            let mut m: TableMetadataV2 = serde_json::from_value(empty_fixture_meta()).unwrap();
            assert_eq!(m.current_snapshot_id, None, "-1 sentinel must deserialize as None");
            for upd in v["updates"].as_array().into_iter().flatten() {
                if upd["action"] == "add-snapshot" {
                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                    assert_eq!(snap.parent_snapshot_id, None);
                    m.last_sequence_number = snap.sequence_number;
                    m.snapshots.push(snap);
                } else if upd["action"] == "set-snapshot-ref" {
                    let sid = upd["snapshot-id"].as_i64().unwrap();
                    m.current_snapshot_id = Some(sid);
                    m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                }
            }
            return MockResp::json(200, serde_json::json!({ "metadata": m }).to_string());
        }
        MockResp::text(404, "not found")
    });

    let client = IcebergRestClient::connect(IcebergRestClientConfig::new(rest_srv.base_url())).unwrap();
    let tid = TableId::new("lake", "orders_rest");
    let mut sink = IcebergRestSink::new(client, backend, tid.clone(), Vec::new(), Vec::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, true),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: Vec::new() }).unwrap();
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["BTC", "ETH"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("ep1", 1).unwrap();
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 2);
    let reqs = committed_reqs.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0],
        serde_json::json!([
            { "type": "assert-table-uuid", "uuid": table_uuid },
            { "type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null },
            { "type": "assert-current-schema-id", "current-schema-id": 0 },
            { "type": "assert-last-assigned-field-id", "last-assigned-field-id": 2 },
            { "type": "assert-default-spec-id", "default-spec-id": 0 }
        ])
    );
}



