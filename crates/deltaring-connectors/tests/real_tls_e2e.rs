//! Real Self-Signed `rcgen` + `rustls` TLS Integration Tests (`real_tls_e2e`).
//!
//! 100% REAL TCP + `rustls::ServerConnection` listeners (zero mocks, ephemeral runtime tokens):
//! (a) HTTPS S3 / Iceberg REST / Callout pooled Keep-Alive reuse + custom CA PASS + wrong CA FAIL
//!     + `VerifyCa` fail-closed on HTTPS + `server_name` fail-closed on HTTPS;
//! (b) PostgreSQL `SSLRequest` TLS upgrade PASS (`VerifyFull`, `VerifyCa`, SNI `server_name`)
//!     + untrusted CA rejection + `Prefer` fallback;
//! (c) MySQL `CLIENT_SSL` TLS upgrade PASS + untrusted CA rejection;
//! (d) Kafka direct TLS broker connect + `Metadata v4` PASS + untrusted CA rejection;
//! (e) Raw `.gz` object byte preservation over HTTPS `ureq` (zero silent decompression).

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{ring_crypto_provider, TlsConfigSpec, TlsModeSpec};
use deltaring_connectors::{
    CalloutValue, CalloutValueKind, HttpAuth, HttpCalloutConfig, HttpClientConfig, HttpMethod,
    IcebergRestClient, IcebergRestClientConfig, KafkaBrokerConn, MysqlClientConfig,
    MysqlWireClient, PgQueryClient, PgReplicationClient, PgReplicationClientConfig, S3SyncBackend,
    S3SyncConfig, SyncHttpCalloutClient, SyncHttpClient, SyncObjectBackend,
};
use deltaring_state::ScopedTempDir;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;

struct SelfSignedBundle {
    server_cfg: Arc<ServerConfig>,
    ca_path: PathBuf,
}

fn make_self_signed(dir: &ScopedTempDir, name: &str, sans: &[&str]) -> SelfSignedBundle {
    let certified =
        rcgen::generate_simple_self_signed(sans.iter().map(|s| (*s).to_string()).collect::<Vec<_>>())
            .expect("generate self-signed cert");
    let ca_path = dir.join(format!("{name}.pem"));
    std::fs::write(&ca_path, certified.cert.pem().as_bytes()).expect("write CA pem");
    let cert_der = CertificateDer::from(certified.cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified.signing_key.serialize_der(),
    ));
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

fn ephemeral_token() -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("ephem_tls_{}_{}", std::process::id(), ns)
}

type ParsedReq = (String, String, Vec<(String, String)>, Vec<u8>);

fn read_http_request<R: Read>(r: &mut R) -> Option<ParsedReq> {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while !buf.ends_with(b"\r\n\r\n") {
        match r.read(&mut byte) {
            Ok(0) | Err(_) => return None,
            Ok(_) => buf.push(byte[0]),
        }
        if buf.len() > 64 * 1024 {
            return None;
        }
    }
    let head = String::from_utf8_lossy(&buf[..buf.len() - 4]);
    let mut lines = head.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = Vec::new();
    let mut cl = 0usize;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vv = v.trim().to_string();
            if kl == "content-length" {
                cl = vv.parse().unwrap_or(0);
            }
            headers.push((kl, vv));
        }
    }
    let mut body = vec![0u8; cl];
    if cl > 0 && r.read_exact(&mut body).is_err() {
        return None;
    }
    Some((method, path, headers, body))
}

#[test]
fn real_https_s3_rest_callout_keepalive_custom_ca_and_fail_closed() {
    let dir = ScopedTempDir::new("real_tls_https");
    let cert_ok = make_self_signed(&dir, "ca_ok", &["localhost"]);
    let cert_wrong = make_self_signed(&dir, "ca_wrong", &["wrong-host.example"]);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(AtomicUsize::new(0));
    let handled = Arc::new(AtomicUsize::new(0));
    let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));

    let stop_s = Arc::clone(&stop);
    let acc_s = Arc::clone(&accepted);
    let han_s = Arc::clone(&handled);
    let store_s = Arc::clone(&store);
    let srv_cfg = Arc::clone(&cert_ok.server_cfg);
    listener.set_nonblocking(true).unwrap();

    let srv = thread::spawn(move || {
        let mut workers = Vec::new();
        while !stop_s.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut sock, _)) => {
                    let cfg = Arc::clone(&srv_cfg);
                    let acc = Arc::clone(&acc_s);
                    let han = Arc::clone(&han_s);
                    let st = Arc::clone(&store_s);
                    workers.push(thread::spawn(move || {
                        let _ = sock.set_nonblocking(false);
                        let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = sock.set_write_timeout(Some(Duration::from_secs(2)));
                        let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                        let mut tls = rustls::Stream::new(&mut conn, &mut sock);
                        // Drive handshake; untrusted clients abort here without incrementing handled.
                        let Some(first) = read_http_request(&mut tls) else { return };
                        acc.fetch_add(1, Ordering::SeqCst);
                        let mut next_req = Some(first);
                        while let Some((method, path, hdrs, body)) = next_req.take() {
                            han.fetch_add(1, Ordering::SeqCst);
                            let (status, ctype, resp_body): (&str, &str, Vec<u8>) =
                                if path.starts_with("/v1/config") {
                                    ("200 OK", "application/json", br#"{"defaults":{"prefix":"wh"},"overrides":{}}"#.to_vec())
                                } else if path == "/score" && method == "POST" {
                                    ("200 OK", "application/json", br#"{"values":[1.25,2.5]}"#.to_vec())
                                } else if method == "PUT" {
                                    let has_sig = hdrs.iter().any(|(k, v)| k == "authorization" && v.starts_with("AWS4-HMAC-SHA256"));
                                    assert!(has_sig, "S3 PUT over HTTPS must carry SigV4 Authorization");
                                    st.lock().unwrap().insert(path, body);
                                    ("200 OK", "text/plain", Vec::new())
                                } else if method == "GET" {
                                    match st.lock().unwrap().get(&path).cloned() {
                                        Some(data) => ("200 OK", "application/octet-stream", data),
                                        None => ("404 Not Found", "text/plain", b"missing".to_vec()),
                                    }
                                } else {
                                    ("400 Bad Request", "text/plain", b"bad".to_vec())
                                };
                            let head = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                                resp_body.len()
                            );
                            if tls.write_all(head.as_bytes()).is_err()
                                || tls.write_all(&resp_body).is_err()
                                || tls.flush().is_err()
                            {
                                break;
                            }
                            next_req = read_http_request(&mut tls);
                        }
                    }));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
        for w in workers {
            let _ = w.join();
        }
    });

    let tls_ok = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path.clone()),
        ..Default::default()
    };
    let tls_wrong = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_wrong.ca_path.clone()),
        ..Default::default()
    };

    // 1. S3 over HTTPS with custom CA + pooled Keep-Alive reuse (4 requests over 1 TLS connection!).
    let tok = ephemeral_token();
    let s3_cfg = S3SyncConfig::new(format!("https://localhost:{port}"), "tls-bucket")
        .with_credentials("ak_ephem", &tok, "us-east-1")
        .with_tls(Some(tls_ok.clone()));
    let s3 = S3SyncBackend::new(s3_cfg).unwrap();
    s3.put("a.bin", b"alpha").unwrap();
    assert_eq!(s3.get("a.bin").unwrap(), b"alpha");
    s3.put("b.bin", b"beta").unwrap();
    assert_eq!(s3.get("b.bin").unwrap(), b"beta");
    assert_eq!(handled.load(Ordering::SeqCst), 4);
    assert_eq!(accepted.load(Ordering::SeqCst), 1, "4 S3 HTTPS calls must reuse 1 pooled TLS socket");

    // 2. Iceberg REST over HTTPS with custom CA PASS
    let mut rest_cfg = IcebergRestClientConfig::new(format!("https://localhost:{port}"));
    rest_cfg.tls = Some(tls_ok.clone());
    let rest = IcebergRestClient::connect(rest_cfg).unwrap();
    let cat = rest.fetch_config(None).unwrap();
    assert_eq!(cat.defaults.get("prefix").map(String::as_str), Some("wh"));

    // 3. HTTP Callout over HTTPS with custom CA PASS
    let mut callout_cfg = HttpCalloutConfig::new(format!("https://localhost:{port}/score"));
    callout_cfg.tls = Some(tls_ok.clone());
    let callout = SyncHttpCalloutClient::new(callout_cfg).unwrap();
    let items = vec![serde_json::Map::new(), serde_json::Map::new()];
    let out = callout.call_json_batch(&[], &items, CalloutValueKind::Float64).unwrap();
    assert_eq!(out, vec![Some(CalloutValue::Float64(1.25)), Some(CalloutValue::Float64(2.5))]);

    // 4. Wrong CA FAIL on S3 & Callout
    let s3_bad = S3SyncBackend::new(
        S3SyncConfig::new(format!("https://localhost:{port}"), "tls-bucket")
            .with_tls(Some(tls_wrong.clone())),
    )
    .unwrap();
    assert!(s3_bad.get("a.bin").is_err(), "wrong CA must fail HTTPS verification");

    let mut bad_callout_cfg = HttpCalloutConfig::new(format!("https://localhost:{port}/score"));
    bad_callout_cfg.tls = Some(tls_wrong);
    let bad_callout = SyncHttpCalloutClient::new(bad_callout_cfg).unwrap();
    assert!(bad_callout.call_json_batch(&[], &items, CalloutValueKind::Float64).is_err());

    // 5. VerifyCa & server_name MUST fail closed on HTTPS clients!
    let verify_ca_tls = TlsConfigSpec {
        mode: TlsModeSpec::VerifyCa,
        ca_cert_path: Some(cert_ok.ca_path.clone()),
        ..Default::default()
    };
    assert!(SyncHttpClient::new(HttpClientConfig { tls: Some(verify_ca_tls.clone()), ..Default::default() }).is_err());
    let mut vc_callout = HttpCalloutConfig::new(format!("https://localhost:{port}/score"));
    vc_callout.tls = Some(verify_ca_tls);
    assert!(SyncHttpCalloutClient::new(vc_callout).is_err());

    let sni_tls = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path.clone()),
        server_name: Some("override.internal".into()),
        ..Default::default()
    };
    assert!(SyncHttpClient::new(HttpClientConfig { tls: Some(sni_tls.clone()), ..Default::default() }).is_err());
    let mut sni_callout = HttpCalloutConfig::new(format!("https://localhost:{port}/score"));
    sni_callout.tls = Some(sni_tls);
    assert!(SyncHttpCalloutClient::new(sni_callout).is_err());

    stop.store(true, Ordering::Release);
    let _ = srv.join();
}

fn write_pg_frame<W: Write>(w: &mut W, tag: u8, body: &[u8]) {
    let len = (body.len() + 4) as i32;
    w.write_all(&[tag]).unwrap();
    w.write_all(&len.to_be_bytes()).unwrap();
    w.write_all(body).unwrap();
    w.flush().unwrap();
}

fn read_pg_frontend_frame<R: Read>(r: &mut R) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    r.read_exact(&mut hdr).ok()?;
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() {
        r.read_exact(&mut body).ok()?;
    }
    Some((hdr[0], body))
}

fn serve_pg_session<S: Read + Write>(mut s: S, expected_cred: &str) {
    let mut len_buf = [0u8; 4];
    if s.read_exact(&mut len_buf).is_err() {
        return;
    }
    let slen = i32::from_be_bytes(len_buf) as usize;
    let mut sbody = vec![0u8; slen.saturating_sub(4)];
    if s.read_exact(&mut sbody).is_err() {
        return;
    }
    // Require cleartext password matching ephemeral token over encrypted channel
    write_pg_frame(&mut s, b'R', &3i32.to_be_bytes());
    let Some((b'p', pw)) = read_pg_frontend_frame(&mut s) else { return };
    if pw != format!("{expected_cred}\0").into_bytes() {
        write_pg_frame(&mut s, b'E', b"SFATAL\0Mbad credential\0\0");
        return;
    }
    write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
    write_pg_frame(&mut s, b'Z', b"I");

    while let Some((tag, body)) = read_pg_frontend_frame(&mut s) {
        if tag == b'X' {
            break;
        }
        if tag == b'Q' {
            let sql = String::from_utf8_lossy(&body);
            if sql.starts_with("IDENTIFY_SYSTEM") {
                let mut d = Vec::new();
                d.extend_from_slice(&4i16.to_be_bytes());
                for val in [b"12345".as_slice(), b"1", b"0/16B3748", b"testdb"] {
                    d.extend_from_slice(&(val.len() as i32).to_be_bytes());
                    d.extend_from_slice(val);
                }
                write_pg_frame(&mut s, b'D', &d);
                write_pg_frame(&mut s, b'C', b"IDENTIFY_SYSTEM\0");
                write_pg_frame(&mut s, b'Z', b"I");
            } else {
                let mut rd = Vec::new();
                rd.extend_from_slice(&1i16.to_be_bytes());
                rd.extend_from_slice(b"v\0");
                rd.extend_from_slice(&0u32.to_be_bytes());
                rd.extend_from_slice(&0i16.to_be_bytes());
                rd.extend_from_slice(&23u32.to_be_bytes());
                rd.extend_from_slice(&4i16.to_be_bytes());
                rd.extend_from_slice(&(-1i32).to_be_bytes());
                rd.extend_from_slice(&0i16.to_be_bytes());
                write_pg_frame(&mut s, b'T', &rd);
                let mut dr = Vec::new();
                dr.extend_from_slice(&1i16.to_be_bytes());
                dr.extend_from_slice(&1i32.to_be_bytes());
                dr.extend_from_slice(b"7");
                write_pg_frame(&mut s, b'D', &dr);
                write_pg_frame(&mut s, b'C', b"SELECT 1\0");
                write_pg_frame(&mut s, b'Z', b"I");
            }
        }
    }
}

fn spawn_pg_tls_server(srv_cfg: Option<Arc<ServerConfig>>, conns: usize, cred: String) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for _ in 0..conns {
            let (mut sock, _) = listener.accept().unwrap();
            let cfg = srv_cfg.clone();
            let c = cred.clone();
            thread::spawn(move || {
                let mut ssl_req = [0u8; 8];
                if sock.read_exact(&mut ssl_req).is_err() {
                    return;
                }
                assert_eq!(&ssl_req, &[0, 0, 0, 8, 0x04, 0xD2, 0x16, 0x2F]);
                match cfg {
                    Some(tls_cfg) => {
                        let _ = sock.write_all(b"S");
                        let _ = sock.flush();
                        let mut conn = rustls::ServerConnection::new(tls_cfg).unwrap();
                        let tls = rustls::Stream::new(&mut conn, &mut sock);
                        serve_pg_session(tls, &c);
                    }
                    None => {
                        let _ = sock.write_all(b"N");
                        let _ = sock.flush();
                        serve_pg_session(sock, &c);
                    }
                }
            });
        }
    });
    (port, handle)
}

#[test]
fn real_pg_sslrequest_tls_upgrade_verify_full_verify_ca_and_reject_untrusted() {
    let dir = ScopedTempDir::new("real_tls_pg");
    let cert_local = make_self_signed(&dir, "pg_local", &["localhost"]);
    let cert_other = make_self_signed(&dir, "pg_other", &["db-internal.example"]);
    let cred = ephemeral_token();

    // Server 1: localhost cert (4 connections: query ok, repl ok, wrong-CA VerifyFull fail, wrong-CA VerifyCa fail)
    let (p1, h1) = spawn_pg_tls_server(Some(Arc::clone(&cert_local.server_cfg)), 4, cred.clone());
    let mut cfg = PgReplicationClientConfig::new("localhost", p1, "pguser", "testdb");
    cfg.auth_credential = Some(cred.clone());
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_local.ca_path.clone()),
        ..Default::default()
    });
    let mut q = PgQueryClient::connect(&cfg).unwrap();
    assert!(q.is_tls());
    let qr = q.query_rows("SELECT 7").unwrap();
    assert_eq!(qr.rows[0][0].as_deref(), Some(b"7".as_slice()));
    q.close().unwrap();

    let mut r = PgReplicationClient::connect(&cfg).unwrap();
    assert!(r.is_tls());
    let id = r.identify_system().unwrap();
    assert_eq!(id.system_id, "12345");
    r.close().unwrap();

    // Untrusted CA must fail under BOTH VerifyFull and VerifyCa
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_other.ca_path.clone()),
        ..Default::default()
    });
    assert!(PgQueryClient::connect(&cfg).is_err());

    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyCa,
        ca_cert_path: Some(cert_other.ca_path.clone()),
        ..Default::default()
    });
    assert!(PgQueryClient::connect(&cfg).is_err(), "VerifyCa must still reject untrusted CA");
    h1.join().unwrap();

    // Server 2: SAN = db-internal.example, connected via localhost (VerifyFull fails; VerifyCa & SNI override pass!)
    let (p2, h2) = spawn_pg_tls_server(Some(Arc::clone(&cert_other.server_cfg)), 3, cred.clone());
    let mut cfg2 = PgReplicationClientConfig::new("localhost", p2, "pguser", "testdb");
    cfg2.auth_credential = Some(cred.clone());
    cfg2.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_other.ca_path.clone()),
        ..Default::default()
    });
    assert!(PgQueryClient::connect(&cfg2).is_err(), "VerifyFull must reject SAN hostname mismatch");

    cfg2.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyCa,
        ca_cert_path: Some(cert_other.ca_path.clone()),
        ..Default::default()
    });
    let mut q_vca = PgQueryClient::connect(&cfg2).unwrap();
    assert!(q_vca.is_tls());
    assert_eq!(q_vca.query_rows("SELECT 7").unwrap().rows[0][0].as_deref(), Some(b"7".as_slice()));
    q_vca.close().unwrap();

    cfg2.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_other.ca_path.clone()),
        server_name: Some("db-internal.example".into()),
        ..Default::default()
    });
    let q_sni = PgQueryClient::connect(&cfg2).unwrap();
    assert!(q_sni.is_tls());
    q_sni.close().unwrap();
    h2.join().unwrap();

    // Server 3: refuses SSL ('N') -> Require fails, Prefer falls back to plaintext
    let (p3, h3) = spawn_pg_tls_server(None, 2, cred.clone());
    let mut cfg3 = PgReplicationClientConfig::new("localhost", p3, "pguser", "testdb");
    cfg3.auth_credential = Some(cred);
    cfg3.tls = Some(TlsConfigSpec { mode: TlsModeSpec::Require, ..Default::default() });
    assert!(PgQueryClient::connect(&cfg3).is_err());
    cfg3.tls = Some(TlsConfigSpec { mode: TlsModeSpec::Prefer, ..Default::default() });
    let q_plain = PgQueryClient::connect(&cfg3).unwrap();
    assert!(!q_plain.is_tls());
    q_plain.close().unwrap();
    h3.join().unwrap();
}

fn write_mysql_pkt<W: Write>(w: &mut W, seq: u8, payload: &[u8]) {
    let len = payload.len();
    let hdr = [(len & 0xFF) as u8, ((len >> 8) & 0xFF) as u8, ((len >> 16) & 0xFF) as u8, seq];
    w.write_all(&hdr).unwrap();
    w.write_all(payload).unwrap();
    w.flush().unwrap();
}

fn read_mysql_pkt<R: Read>(r: &mut R) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    r.read_exact(&mut hdr).ok()?;
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut body = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut body).ok()?;
    }
    Some((hdr[3], body))
}

#[test]
fn real_mysql_client_ssl_tls_upgrade_and_reject_untrusted() {
    let dir = ScopedTempDir::new("real_tls_mysql");
    let cert_ok = make_self_signed(&dir, "my_ok", &["localhost"]);
    let cert_bad = make_self_signed(&dir, "my_bad", &["other.example"]);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv_cfg = Arc::clone(&cert_ok.server_cfg);

    let srv = thread::spawn(move || {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().unwrap();
            let cfg = Arc::clone(&srv_cfg);
            thread::spawn(move || {
                // Build minimal HandshakeV10 advertising CLIENT_SSL (0x0800) + SECURE_CONN + PLUGIN_AUTH
                let mut hs = Vec::new();
                hs.push(10u8); // protocol v10
                hs.extend_from_slice(b"8.0.36-tls-test\0");
                hs.extend_from_slice(&1u32.to_le_bytes()); // conn_id
                hs.extend_from_slice(b"12345678"); // auth part 1
                hs.push(0);
                let caps: u32 = 0x0000_0200 | 0x0000_0800 | 0x0000_8000 | 0x0008_0000;
                hs.extend_from_slice(&((caps & 0xFFFF) as u16).to_le_bytes());
                hs.push(45u8); // utf8mb4
                hs.extend_from_slice(&0u16.to_le_bytes()); // status
                hs.extend_from_slice(&(((caps >> 16) & 0xFFFF) as u16).to_le_bytes());
                hs.push(21u8); // auth_plugin_data_len
                hs.extend_from_slice(&[0u8; 10]); // reserved
                hs.extend_from_slice(b"901234567890\0"); // auth part 2 (13 bytes)
                hs.extend_from_slice(b"mysql_native_password\0");
                write_mysql_pkt(&mut sock, 0, &hs);

                // Expect SSLRequest packet (seq=1, 32 bytes with CLIENT_SSL bit set)
                let Some((seq1, ssl_req)) = read_mysql_pkt(&mut sock) else { return };
                assert_eq!(seq1, 1);
                assert_eq!(ssl_req.len(), 32);
                let cflags = u32::from_le_bytes([ssl_req[0], ssl_req[1], ssl_req[2], ssl_req[3]]);
                assert_ne!(cflags & 0x0000_0800, 0, "CLIENT_SSL flag must be set");

                // Upgrade to TLS!
                let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                let mut tls = rustls::Stream::new(&mut conn, &mut sock);
                let Some((seq2, _resp41)) = read_mysql_pkt(&mut tls) else { return };
                assert_eq!(seq2, 2);
                write_mysql_pkt(&mut tls, 3, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]); // OK

                // Answer SET NAMES ... (OK)
                let Some((_, q1)) = read_mysql_pkt(&mut tls) else { return };
                assert_eq!(q1[0], 0x03);
                write_mysql_pkt(&mut tls, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);

                // Answer SELECT @@sql_mode probe
                let Some((_, q_mode)) = read_mysql_pkt(&mut tls) else { return };
                assert_eq!(q_mode[0], 0x03);
                assert_eq!(&q_mode[1..], b"SELECT @@sql_mode");
                write_mysql_pkt(&mut tls, 1, &[1u8]);
                let mut mcol = Vec::new();
                for part in ["def", "", "", "", "@@sql_mode", "@@sql_mode"] {
                    mcol.push(part.len() as u8);
                    mcol.extend_from_slice(part.as_bytes());
                }
                mcol.push(12);
                mcol.extend_from_slice(&45u16.to_le_bytes());
                mcol.extend_from_slice(&64u32.to_le_bytes());
                mcol.push(0xFD); // VAR_STRING
                mcol.extend_from_slice(&0u16.to_le_bytes());
                mcol.extend_from_slice(&[0, 0, 0]);
                write_mysql_pkt(&mut tls, 2, &mcol);
                write_mysql_pkt(&mut tls, 3, &[0xFE, 0, 0, 2, 0]);
                write_mysql_pkt(&mut tls, 4, &[0]); // empty sql_mode
                write_mysql_pkt(&mut tls, 5, &[0xFE, 0, 0, 2, 0]);

                // Answer SELECT 42
                let Some((_, q2)) = read_mysql_pkt(&mut tls) else { return };
                assert_eq!(q2[0], 0x03);
                write_mysql_pkt(&mut tls, 1, &[1u8]); // 1 column
                let mut col = Vec::new();
                for part in ["def", "", "", "", "v", "v"] {
                    col.push(part.len() as u8);
                    col.extend_from_slice(part.as_bytes());
                }
                col.push(12); // fixed len
                col.extend_from_slice(&45u16.to_le_bytes());
                col.extend_from_slice(&10u32.to_le_bytes());
                col.push(0x03); // LONG
                col.extend_from_slice(&0u16.to_le_bytes());
                col.extend_from_slice(&[0, 0, 0]);
                write_mysql_pkt(&mut tls, 2, &col);
                write_mysql_pkt(&mut tls, 3, &[0xFE, 0, 0, 2, 0]); // EOF
                write_mysql_pkt(&mut tls, 4, &[2, b'4', b'2']); // row: "42"
                write_mysql_pkt(&mut tls, 5, &[0xFE, 0, 0, 2, 0]); // EOF
            });
        }
    });

    let mut cfg = MysqlClientConfig::new("localhost", port, "root", None);
    cfg.auth_credential = Some(ephemeral_token());
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path.clone()),
        ..Default::default()
    });
    let mut client = MysqlWireClient::connect(&cfg).unwrap();
    assert!(client.is_tls());
    let res = client.query("SELECT 42").unwrap();
    assert_eq!(res.rows[0][0].as_deref(), Some(b"42".as_slice()));

    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_bad.ca_path),
        ..Default::default()
    });
    assert!(MysqlWireClient::connect(&cfg).is_err(), "wrong CA must reject MySQL TLS");
    srv.join().unwrap();
}

#[test]
fn real_kafka_tls_connect_and_reject_untrusted() {
    let dir = ScopedTempDir::new("real_tls_kafka");
    let cert_ok = make_self_signed(&dir, "kf_ok", &["localhost"]);
    let cert_bad = make_self_signed(&dir, "kf_bad", &["other.example"]);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv_cfg = Arc::clone(&cert_ok.server_cfg);

    let srv = thread::spawn(move || {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().unwrap();
            let cfg = Arc::clone(&srv_cfg);
            thread::spawn(move || {
                let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                let mut tls = rustls::Stream::new(&mut conn, &mut sock);
                let mut len_buf = [0u8; 4];
                if tls.read_exact(&mut len_buf).is_err() {
                    return;
                }
                let rlen = i32::from_be_bytes(len_buf) as usize;
                let mut req = vec![0u8; rlen];
                if tls.read_exact(&mut req).is_err() {
                    return;
                }
                let api_key = i16::from_be_bytes([req[0], req[1]]);
                let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                assert_eq!(api_key, 3, "expected Metadata v4");

                // Encode minimal Metadata v4 response (1 broker, 0 topics)
                let mut resp = Vec::new();
                resp.extend_from_slice(&corr_id.to_be_bytes());
                resp.extend_from_slice(&0i32.to_be_bytes()); // throttle_ms
                resp.extend_from_slice(&1i32.to_be_bytes()); // 1 broker
                resp.extend_from_slice(&1i32.to_be_bytes()); // node_id=1
                resp.extend_from_slice(&9i16.to_be_bytes());
                resp.extend_from_slice(b"localhost");
                resp.extend_from_slice(&i32::from(port).to_be_bytes());
                resp.extend_from_slice(&(-1i16).to_be_bytes()); // rack=null
                resp.extend_from_slice(&(-1i16).to_be_bytes()); // cluster_id=null
                resp.extend_from_slice(&1i32.to_be_bytes()); // controller_id=1
                resp.extend_from_slice(&0i32.to_be_bytes()); // 0 topics
                let _ = tls.write_all(&(resp.len() as i32).to_be_bytes());
                let _ = tls.write_all(&resp);
                let _ = tls.flush();
            });
        }
    });

    let tls_ok = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path),
        ..Default::default()
    };
    let mut conn = KafkaBrokerConn::connect_with_tls(
        &format!("localhost:{port}"),
        "deltaring-tls-test",
        Duration::from_secs(2),
        Duration::from_secs(2),
        None,
        Some(&tls_ok),
    )
    .unwrap();
    assert!(conn.is_tls());
    let meta = conn.metadata_v4(None).unwrap();
    assert_eq!(meta.brokers.len(), 1);
    assert_eq!(meta.controller_id, 1);

    let tls_bad = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_bad.ca_path),
        ..Default::default()
    };
    assert!(
        KafkaBrokerConn::connect_with_tls(
            &format!("localhost:{port}"),
            "deltaring-tls-test",
            Duration::from_secs(2),
            Duration::from_secs(2),
            None,
            Some(&tls_bad),
        )
        .is_err(),
        "wrong CA must reject Kafka TLS"
    );
    srv.join().unwrap();
}

#[test]
fn real_https_raw_gzip_bytes_preserved_without_silent_decompression() {
    let dir = ScopedTempDir::new("real_tls_gz");
    let cert_ok = make_self_signed(&dir, "gz_ok", &["localhost"]);

    // Authentic minimal RFC 1952 gzip payload (compressing "hello-deltaring-gz")
    let raw_gz: Vec<u8> = vec![
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xcb, 0x48, 0xcd, 0xc9, 0xc9,
        0xd7, 0x4d, 0x49, 0xcd, 0x29, 0x49, 0x2c, 0xca, 0xcc, 0x4b, 0xd7, 0x4d, 0xaf, 0x02, 0x00,
        0x21, 0x65, 0x73, 0x8c, 0x12, 0x00, 0x00, 0x00,
    ];
    let expected = raw_gz.clone();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv_cfg = Arc::clone(&cert_ok.server_cfg);
    let srv = thread::spawn(move || {
        for _ in 0..2 {
            let (mut sock, _) = listener.accept().unwrap();
            let mut conn = rustls::ServerConnection::new(Arc::clone(&srv_cfg)).unwrap();
            let mut tls = rustls::Stream::new(&mut conn, &mut sock);
            if read_http_request(&mut tls).is_none() {
                continue;
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/gzip\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                raw_gz.len()
            );
            tls.write_all(head.as_bytes()).unwrap();
            tls.write_all(&raw_gz).unwrap();
            tls.flush().unwrap();
        }
    });

    let tls_ok = TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(cert_ok.ca_path),
        ..Default::default()
    };
    let http = SyncHttpClient::new(HttpClientConfig { tls: Some(tls_ok.clone()), ..Default::default() }).unwrap();
    let resp = http
        .send(HttpMethod::Get, &format!("https://localhost:{port}/b/raw.parquet.gz"), &HttpAuth::None, &[], b"")
        .unwrap();
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, expected, "ureq must preserve raw .gz bytes verbatim without auto-decompression");
    assert_eq!(&resp.body[..2], &[0x1f, 0x8b]);

    let s3 = S3SyncBackend::new(
        S3SyncConfig::new(format!("https://localhost:{port}"), "b").with_tls(Some(tls_ok)),
    )
    .unwrap();
    let s3_bytes = s3.get("raw.parquet.gz").unwrap();
    assert_eq!(s3_bytes, expected, "S3SyncBackend must preserve raw .gz object bytes verbatim");
    srv.join().unwrap();
}
