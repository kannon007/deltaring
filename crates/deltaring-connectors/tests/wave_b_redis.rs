#![cfg(feature = "redis")]
#![forbid(unsafe_code)]

//! Comprehensive Deterministic Offline Mock-TCP + Real-`rustls`-TLS Test Suite for Wave B2
//! (`redis` / `valkey`: RESP2/RESP3 wire codec, `HELLO 3` + `AUTH` fallback, `rustls` TLS,
//! pipelined Hash/JsonString/Stream Sink, Cluster CRC16 `{hash_tag}` + `-MOVED`/`-ASK`,
//! `SCAN` snapshot + reconcile `from_sink_config`, `XREAD` CDC + resume + `1-bit dlq_mask`,
//! and live `redis::doctor`).

use std::collections::{BTreeMap, HashMap};
use std::io::{BufReader, Cursor, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_expanded, ring_crypto_provider, CdcEvent, ColumnSpec, CommitGuarantee,
    DoctorStatus, DropPolicySpec, MultiplexedCdcStream, NamespaceFilter, RedactedString,
    RedisSinkConfig, RedisSinkDataType, RedisSourceConfig, RedisSourceMode, RowKind, SinkConfig,
    SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId,
    TableSchemaPlan, TlsConfigSpec, TlsModeSpec, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::redis::doctor::{check_redis_sink, check_redis_source};
use deltaring_connectors::redis::{
    encode_command, encode_resp_value, hash_slot, parse_cluster_redirect, read_resp_value,
    write_resp_value, ClusterRedirect, RedisCdcStream, RedisClient, RedisClientConfig, RedisSink,
    RedisSource, RedisStreamCursor, RespValue,
};
use deltaring_connectors::{open_sink_as_batch_source, run_doctor_checks};
use deltaring_state::ScopedTempDir;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;

fn ephemeral_secret(tag: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("ephem_{tag}_{}_{}", std::process::id(), ns)
}

type StreamEntry = (String, Vec<(String, String)>);

#[derive(Default)]
struct MockRedisState {
    hashes: BTreeMap<String, BTreeMap<String, String>>,
    strings: BTreeMap<String, String>,
    ttls: HashMap<String, u64>,
    streams: BTreeMap<String, Vec<StreamEntry>>,
    commands_seen: Vec<Vec<String>>,
    resp3_enabled: bool,
    reject_hello: bool,
    required_password: Option<String>,
    selected_db: u8,
    push_before_next_reply: Option<RespValue>,
    info_server: String,
    info_memory: String,
    info_replication: String,
    cluster_slots: Vec<(i64, i64, String, u16)>,
    moved_keys: HashMap<String, (u16, String, u16)>,
    ask_keys: HashMap<String, (u16, String, u16)>,
    asking_count: usize,
    scan_page_size: usize,
    xread_resp3_map: bool,
    delay_next_ping_ms: u64,
    reject_crossslot_xread: bool,
    raw_non_utf8_stream_entry: bool,
}

impl MockRedisState {
    fn new() -> Self {
        Self {
            resp3_enabled: true,
            info_server: "# Server\r\nvalkey_version:8.0.1\r\nredis_version:7.2.4\r\n".into(),
            info_memory: "# Memory\r\nused_memory:400\r\nmaxmemory:1000\r\n".into(),
            info_replication: "# Replication\r\nrole:master\r\n".into(),
            scan_page_size: 2,
            ..Self::default()
        }
    }
}

struct MockRedisServer {
    addr: SocketAddr,
    state: Arc<Mutex<MockRedisState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockRedisServer {
    fn start(state: MockRedisState, tls_cfg: Option<Arc<ServerConfig>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock redis");
        let addr = listener.local_addr().expect("local addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let state = Arc::new(Mutex::new(state));
        let stop = Arc::new(AtomicBool::new(false));
        let st_c = Arc::clone(&state);
        let stop_c = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_c.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut sock, _)) => {
                        let st = Arc::clone(&st_c);
                        let tls = tls_cfg.clone();
                        workers.push(thread::spawn(move || {
                            let _ = sock.set_nonblocking(false);
                            let _ = sock.set_read_timeout(Some(Duration::from_secs(3)));
                            let _ = sock.set_write_timeout(Some(Duration::from_secs(3)));
                            if let Some(cfg) = tls {
                                let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                                let mut stream = rustls::Stream::new(&mut conn, &mut sock);
                                serve_conn(&mut stream, &st);
                            } else {
                                serve_conn(&mut sock, &st);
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
        Self { addr, state, stop, handle: Some(handle) }
    }
}

impl Drop for MockRedisServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = std::net::TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn serve_conn<S: Read + Write>(stream: &mut S, state: &Arc<Mutex<MockRedisState>>) {
    let mut reader = BufReader::new(stream);
    let mut authed = { state.lock().unwrap().required_password.is_none() };
    let mut next_asking = false;
    loop {
        let cmd_val = match read_resp_value(&mut reader) {
            Ok(v) => v,
            Err(_) => break,
        };
        let Some(items) = cmd_val.into_array() else { break };
        let args: Vec<String> = items
            .into_iter()
            .map(|v| v.as_str().unwrap_or("").to_string())
            .collect();
        if args.is_empty() {
            break;
        }
        let op = args[0].to_ascii_uppercase();
        let (push_frame, delay_ms, reply) = {
            let mut st = state.lock().unwrap();
            st.commands_seen.push(args.clone());
            let push = if op != "HELLO" && op != "AUTH" && op != "SELECT" {
                st.push_before_next_reply.take()
            } else {
                None
            };
            let delay = if op == "PING" && st.delay_next_ping_ms > 0 {
                std::mem::take(&mut st.delay_next_ping_ms)
            } else {
                0
            };
            let rep = handle_cmd(&mut st, &op, &args, &mut authed, &mut next_asking);
            (push, delay, rep)
        };
        if delay_ms > 0 {
            thread::sleep(Duration::from_millis(delay_ms));
        }
        if let Some(p) = push_frame {
            if write_resp_value(reader.get_mut(), &p).is_err() {
                break;
            }
        }
        if write_resp_value(reader.get_mut(), &reply).is_err() {
            break;
        }
        if reader.get_mut().flush().is_err() {
            break;
        }
    }
}

fn handle_cmd(
    st: &mut MockRedisState,
    op: &str,
    args: &[String],
    authed: &mut bool,
    next_asking: &mut bool,
) -> RespValue {
    let was_asking = std::mem::take(next_asking);
    match op {
        "HELLO" => {
            if st.reject_hello {
                return RespValue::Error("ERR unknown command 'HELLO'".into());
            }
            if let Some(ref expected) = st.required_password {
                if args.len() >= 5 && args[2].eq_ignore_ascii_case("AUTH") && &args[4] == expected {
                    *authed = true;
                } else {
                    return RespValue::Error("WRONGPASS invalid username-password pair".into());
                }
            }
            RespValue::Map(vec![
                (RespValue::BulkString(b"server".to_vec()), RespValue::BulkString(b"valkey".to_vec())),
                (RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3)),
            ])
        }
        "AUTH" => {
            let supplied = args.last().map(String::as_str).unwrap_or("");
            if st.required_password.as_deref() == Some(supplied) {
                *authed = true;
                RespValue::SimpleString("OK".into())
            } else {
                RespValue::Error("WRONGPASS invalid password".into())
            }
        }
        "SELECT" => {
            if !*authed {
                return RespValue::Error("NOAUTH Authentication required".into());
            }
            st.selected_db = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
            RespValue::SimpleString("OK".into())
        }
        "ASKING" => {
            st.asking_count += 1;
            *next_asking = true;
            RespValue::SimpleString("OK".into())
        }
        "PING" => {
            if !*authed {
                return RespValue::Error("NOAUTH Authentication required".into());
            }
            if let Some(msg) = args.get(1) {
                RespValue::BulkString(msg.as_bytes().to_vec())
            } else {
                RespValue::SimpleString("PONG".into())
            }
        }
        "INFO" => {
            let sec = args.get(1).map(|s| s.to_ascii_lowercase()).unwrap_or_default();
            let txt = match sec.as_str() {
                "server" => st.info_server.clone(),
                "memory" => st.info_memory.clone(),
                "replication" => st.info_replication.clone(),
                _ => format!("{}{}{}", st.info_server, st.info_memory, st.info_replication),
            };
            RespValue::BulkString(txt.into_bytes())
        }
        "ACL" if args.get(1).is_some_and(|s| s.eq_ignore_ascii_case("WHOAMI")) => {
            RespValue::BulkString(b"deltaring_svc".to_vec())
        }
        "CLUSTER" => match args.get(1).map(|s| s.to_ascii_uppercase()).as_deref() {
            Some("SLOTS") => RespValue::Array(
                st.cluster_slots
                    .iter()
                    .map(|(s, e, h, p)| {
                        RespValue::Array(vec![
                            RespValue::Integer(*s),
                            RespValue::Integer(*e),
                            RespValue::Array(vec![
                                RespValue::BulkString(h.as_bytes().to_vec()),
                                RespValue::Integer(i64::from(*p)),
                            ]),
                        ])
                    })
                    .collect(),
            ),
            Some("INFO") => RespValue::BulkString(b"cluster_state:ok\r\ncluster_slots_assigned:16384\r\n".to_vec()),
            _ => RespValue::Error("ERR unsupported CLUSTER subcmd".into()),
        },
        "HSET" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            let entry = st.hashes.entry(key.clone()).or_default();
            let mut added = 0i64;
            for pair in args[2..].chunks(2) {
                if pair.len() == 2 && entry.insert(pair[0].clone(), pair[1].clone()).is_none() {
                    added += 1;
                }
            }
            RespValue::Integer(added)
        }
        "HDEL" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            let mut removed = 0i64;
            if let Some(entry) = st.hashes.get_mut(key) {
                for f in &args[2..] {
                    if entry.remove(f).is_some() { removed += 1; }
                }
            }
            RespValue::Integer(removed)
        }
        "EXPIRE" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            let ttl: u64 = args[2].parse().unwrap_or(0);
            st.ttls.insert(key.clone(), ttl);
            RespValue::Integer(1)
        }
        "SET" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            st.strings.insert(key.clone(), args[2].clone());
            if args.len() >= 5 && args[3].eq_ignore_ascii_case("EX") {
                if let Ok(ttl) = args[4].parse::<u64>() {
                    st.ttls.insert(key.clone(), ttl);
                }
            }
            RespValue::SimpleString("OK".into())
        }
        "DEL" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            let mut removed = 0i64;
            if st.hashes.remove(key).is_some() { removed += 1; }
            if st.strings.remove(key).is_some() { removed += 1; }
            st.ttls.remove(key);
            RespValue::Integer(removed)
        }
        "XADD" => {
            let key = args[1].clone();
            let mut idx = 2;
            if args.get(idx).is_some_and(|s| s.eq_ignore_ascii_case("MAXLEN")) {
                idx += 1;
                if args.get(idx).is_some_and(|s| s == "~") {
                    idx += 1;
                }
                idx += 1;
            }
            let _id_arg = &args[idx];
            idx += 1;
            let mut fields = Vec::new();
            for pair in args[idx..].chunks(2) {
                if pair.len() == 2 {
                    fields.push((pair[0].clone(), pair[1].clone()));
                }
            }
            let stream = st.streams.entry(key).or_default();
            let entry_id = format!("1700000000{:03}-0", stream.len() + 1);
            stream.push((entry_id.clone(), fields));
            RespValue::BulkString(entry_id.into_bytes())
        }
        "SCAN" => {
            let cursor: usize = args.get(1).and_then(|s| s.parse().ok()).unwrap_or(0);
            let pattern = args
                .windows(2)
                .find(|w| w[0].eq_ignore_ascii_case("MATCH"))
                .map(|w| w[1].as_str())
                .unwrap_or("*");
            let mut all_keys: Vec<String> = st
                .hashes
                .keys()
                .chain(st.strings.keys())
                .filter(|k| glob_match(pattern, k))
                .cloned()
                .collect();
            all_keys.sort();
            all_keys.dedup();
            let page = st.scan_page_size.max(1);
            let slice = if cursor < all_keys.len() {
                let end = (cursor + page).min(all_keys.len());
                (&all_keys[cursor..end], if end < all_keys.len() { end } else { 0 })
            } else {
                (&[][..], 0)
            };
            RespValue::Array(vec![
                RespValue::BulkString(slice.1.to_string().into_bytes()),
                RespValue::Array(slice.0.iter().map(|k| RespValue::BulkString(k.as_bytes().to_vec())).collect()),
            ])
        }
        "HGETALL" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            match st.hashes.get(key) {
                Some(map) if st.resp3_enabled => RespValue::Map(
                    map.iter()
                        .map(|(k, v)| (RespValue::BulkString(k.as_bytes().to_vec()), RespValue::BulkString(v.as_bytes().to_vec())))
                        .collect(),
                ),
                Some(map) => {
                    let mut arr = Vec::with_capacity(map.len() * 2);
                    for (k, v) in map {
                        arr.push(RespValue::BulkString(k.as_bytes().to_vec()));
                        arr.push(RespValue::BulkString(v.as_bytes().to_vec()));
                    }
                    RespValue::Array(arr)
                }
                None => RespValue::Array(Vec::new()),
            }
        }
        "MGET" => RespValue::Array(
            args[1..]
                .iter()
                .map(|k| match st.strings.get(k) {
                    Some(v) => RespValue::BulkString(v.as_bytes().to_vec()),
                    None => RespValue::Null,
                })
                .collect(),
        ),
        "GET" => {
            let key = &args[1];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            if !was_asking {
                if let Some(&(slot, ref h, p)) = st.ask_keys.get(key) {
                    return RespValue::Error(format!("ASK {slot} {h}:{p}"));
                }
            }
            match st.strings.get(key) {
                Some(v) => RespValue::BulkString(v.as_bytes().to_vec()),
                None => RespValue::Null,
            }
        }
        "XINFO" if args.get(1).is_some_and(|s| s.eq_ignore_ascii_case("STREAM")) => {
            let key = &args[2];
            if let Some(&(slot, ref h, p)) = st.moved_keys.get(key) {
                return RespValue::Error(format!("MOVED {slot} {h}:{p}"));
            }
            match st.streams.get(key) {
                Some(entries) => {
                    let last = entries.last().map(|(id, _)| id.as_str()).unwrap_or("0-0");
                    RespValue::Map(vec![
                        (RespValue::BulkString(b"length".to_vec()), RespValue::Integer(entries.len() as i64)),
                        (RespValue::BulkString(b"last-generated-id".to_vec()), RespValue::BulkString(last.as_bytes().to_vec())),
                    ])
                }
                None => RespValue::Error("ERR no such key".into()),
            }
        }
        "XREAD" => {
            let Some(pos) = args.iter().position(|a| a.eq_ignore_ascii_case("STREAMS")) else {
                return RespValue::Error("ERR syntax error".into());
            };
            let rest = &args[pos + 1..];
            let half = rest.len() / 2;
            let (streams, ids) = (&rest[..half], &rest[half..]);
            if st.reject_crossslot_xread && streams.len() > 1 {
                let first_slot = hash_slot(streams[0].as_bytes());
                if streams.iter().any(|s| hash_slot(s.as_bytes()) != first_slot) {
                    return RespValue::Error("CROSSSLOT Keys in request don't hash to the same slot".into());
                }
            }
            let mut blocks = Vec::new();
            for (sname, since_s) in streams.iter().zip(ids.iter()) {
                let since = parse_id(since_s);
                if let Some(entries) = st.streams.get(sname) {
                    let matched: Vec<RespValue> = entries
                        .iter()
                        .filter(|(id, _)| parse_id(id) > since)
                        .map(|(id, fields)| {
                            let mut flat = Vec::with_capacity(fields.len() * 2 + 2);
                            if st.raw_non_utf8_stream_entry {
                                flat.push(RespValue::BulkString(vec![0xFF, 0xFE]));
                                flat.push(RespValue::BulkString(b"bad".to_vec()));
                            }
                            for (k, v) in fields {
                                flat.push(RespValue::BulkString(k.as_bytes().to_vec()));
                                flat.push(RespValue::BulkString(v.as_bytes().to_vec()));
                            }
                            RespValue::Array(vec![
                                RespValue::BulkString(id.as_bytes().to_vec()),
                                RespValue::Array(flat),
                            ])
                        })
                        .collect();
                    if !matched.is_empty() {
                        blocks.push((sname.clone(), matched));
                    }
                }
            }
            if blocks.is_empty() {
                RespValue::Null
            } else if st.xread_resp3_map {
                RespValue::Map(
                    blocks
                        .into_iter()
                        .map(|(n, e)| (RespValue::BulkString(n.into_bytes()), RespValue::Array(e)))
                        .collect(),
                )
            } else {
                RespValue::Array(
                    blocks
                        .into_iter()
                        .map(|(n, e)| RespValue::Array(vec![RespValue::BulkString(n.into_bytes()), RespValue::Array(e)]))
                        .collect(),
                )
            }
        }
        _ => RespValue::Error(format!("ERR unknown command '{op}'")),
    }
}

fn parse_id(s: &str) -> (u64, u64) {
    s.split_once('-')
        .and_then(|(a, b)| Some((a.parse().ok()?, b.parse().ok()?)))
        .unwrap_or((0, 0))
}

fn glob_match(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let mut pos = 0usize;
    for (idx, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if idx == 0 {
            if !text.starts_with(part) {
                return false;
            }
            pos = part.len();
        } else if idx + 1 == parts.len() {
            if !text[pos..].ends_with(part) {
                return false;
            }
            pos = text.len();
        } else if let Some(found) = text[pos..].find(part) {
            pos += found + part.len();
        } else {
            return false;
        }
    }
    true
}

fn make_self_signed(dir: &ScopedTempDir, name: &str, sans: &[&str]) -> (Arc<ServerConfig>, std::path::PathBuf) {
    let cert = rcgen::generate_simple_self_signed(sans.iter().map(|s| (*s).to_string()).collect::<Vec<_>>())
        .expect("rcgen");
    let ca_path = dir.join(format!("{name}.pem"));
    std::fs::write(&ca_path, cert.cert.pem().as_bytes()).expect("write pem");
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
    let cfg = Arc::new(
        ServerConfig::builder_with_provider(ring_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .unwrap(),
    );
    (cfg, ca_path)
}

fn make_orders_batch(rows: &[(i64, &str, f64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringViewArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .expect("orders batch")
}

fn base_sink_cfg(addr: SocketAddr, data_type: RedisSinkDataType) -> RedisSinkConfig {
    RedisSinkConfig {
        host: "127.0.0.1".into(),
        port: addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        data_type,
        key_template: "orders:{id}".into(),
        stream_key: None,
        ttl_seconds: None,
        stream_maxlen: None,
        pipeline_batch: 2,
        max_pipeline_bytes: 1_048_576,
        drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    }
}

fn base_source_cfg(addr: SocketAddr, mode: RedisSourceMode) -> RedisSourceConfig {
    RedisSourceConfig {
        host: "127.0.0.1".into(),
        port: addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        mode,
        key_pattern: "orders:*".into(),
        streams: Vec::new(),
        op_field: "_op".into(),
        scan_count: 100,
        pipeline_batch: 4,
        xread_block_ms: 50,
        namespace: "redis".into(),
        table: "orders".into(),
        schema: Vec::new(),
        pk_columns: vec!["_key".into()],
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    }
}

#[test]
fn resp_wire_codec_roundtrip_all_resp2_and_resp3_types() {
    let cases = vec![
        RespValue::SimpleString("PONG".into()),
        RespValue::Error("ERR sample".into()),
        RespValue::Integer(-42),
        RespValue::BulkString(b"hello\r\nworld".to_vec()),
        RespValue::BulkString(Vec::new()),
        RespValue::Null,
        RespValue::Boolean(true),
        RespValue::Boolean(false),
        RespValue::Double(3.25),
        RespValue::Double(f64::INFINITY),
        RespValue::Double(f64::NEG_INFINITY),
        RespValue::VerbatimString { encoding: "txt".into(), data: b"verbatim body".to_vec() },
        RespValue::Set(vec![RespValue::Integer(1), RespValue::SimpleString("a".into())]),
        RespValue::Map(vec![
            (RespValue::BulkString(b"k1".to_vec()), RespValue::Integer(10)),
            (RespValue::BulkString(b"k2".to_vec()), RespValue::Boolean(true)),
        ]),
        RespValue::Array(vec![RespValue::Null, RespValue::Integer(7)]),
        RespValue::Push(vec![RespValue::SimpleString("invalidate".into())]),
    ];

    let mut wire = Vec::new();
    for v in &cases {
        encode_resp_value(&mut wire, v);
    }
    // Also test RESP2 null bulk `$-1`, null array `*-1`, BlobError `!`, Attribute `|`, Double `nan`.
    wire.extend_from_slice(b"$-1\r\n*-1\r\n!9\r\nERR blob!\r\n|1\r\n+meta\r\n:1\r\n+after_attr\r\n,nan\r\n");

    let mut cur = BufReader::new(Cursor::new(wire));
    for expected in &cases {
        let got = read_resp_value(&mut cur).expect("decode resp");
        assert_eq!(&got, expected);
    }
    assert_eq!(read_resp_value(&mut cur).unwrap(), RespValue::Null);
    assert_eq!(read_resp_value(&mut cur).unwrap(), RespValue::Null);
    assert_eq!(read_resp_value(&mut cur).unwrap(), RespValue::Error("ERR blob!".into()));
    assert_eq!(read_resp_value(&mut cur).unwrap(), RespValue::SimpleString("after_attr".into()));
    match read_resp_value(&mut cur).unwrap() {
        RespValue::Double(d) => assert!(d.is_nan()),
        other => panic!("expected NaN Double, got {other:?}"),
    }

    // Zero-alloc pipelined command encoder.
    let mut cmd_buf = Vec::new();
    encode_command(&mut cmd_buf, &[b"SET", b"k", b"v"]);
    encode_command(&mut cmd_buf, &[b"DEL", b"k"]);
    assert_eq!(cmd_buf, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n");
}

#[test]
fn client_hello3_auth_fallback_select_and_real_rustls_tls() {
    let pw = ephemeral_secret("redis_pw");

    // 1) RESP3 HELLO 3 + AUTH + SELECT db + Push frame skip inside exec_pipeline.
    let mut st3 = MockRedisState::new();
    st3.required_password = Some(pw.clone());
    st3.push_before_next_reply = Some(RespValue::Push(vec![RespValue::SimpleString("pubsub".into())]));
    let srv3 = MockRedisServer::start(st3, None);
    let mut cli3 = RedisClient::connect(RedisClientConfig {
        host: "127.0.0.1".into(),
        port: srv3.addr.port(),
        username: Some("alice".into()),
        password: Some(pw.clone()),
        db: 2,
        cluster_mode: false,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: None,
    })
    .expect("connect RESP3");
    assert!(cli3.is_resp3());
    assert!(!cli3.is_tls());
    assert_eq!(srv3.state.lock().unwrap().selected_db, 2);
    let mut pbuf = Vec::new();
    encode_command(&mut pbuf, &[b"PING"]);
    encode_command(&mut pbuf, &[b"PING"]);
    let reps = cli3.exec_pipeline(&pbuf, 2).expect("pipeline");
    assert_eq!(reps, vec![RespValue::SimpleString("PONG".into()), RespValue::SimpleString("PONG".into())]);

    // 2) Legacy RESP2 server rejecting HELLO 3 -> clean fallback to AUTH + SELECT db.
    let mut st2 = MockRedisState::new();
    st2.reject_hello = true;
    st2.required_password = Some(pw.clone());
    let srv2 = MockRedisServer::start(st2, None);
    let mut cli2 = RedisClient::connect(RedisClientConfig {
        host: "127.0.0.1".into(),
        port: srv2.addr.port(),
        username: None,
        password: Some(pw.clone()),
        db: 3,
        cluster_mode: false,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: None,
    })
    .expect("connect RESP2 fallback");
    assert!(!cli2.is_resp3());
    assert_eq!(srv2.state.lock().unwrap().selected_db, 3);
    assert_eq!(cli2.exec_str_cmd(&["PING"]).unwrap(), RespValue::SimpleString("PONG".into()));

    // 3) Real rustls TLS handshake with custom CA PASS + wrong CA fail-closed.
    let dir = ScopedTempDir::new("wave_b_redis_tls");
    let (srv_tls_cfg, ca_ok) = make_self_signed(&dir, "ca_ok", &["localhost"]);
    let (_wrong_cfg, ca_wrong) = make_self_signed(&dir, "ca_wrong", &["other.local"]);
    let srv_tls = MockRedisServer::start(MockRedisState::new(), Some(srv_tls_cfg));

    let mut tls_cli = RedisClient::connect(RedisClientConfig {
        host: "localhost".into(),
        port: srv_tls.addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: Some(TlsConfigSpec {
            mode: TlsModeSpec::VerifyFull,
            ca_cert_path: Some(ca_ok),
            client_cert_path: None,
            client_key_path: None,
            server_name: Some("localhost".into()),
        }),
    })
    .expect("connect real rustls TLS");
    assert!(tls_cli.is_tls());
    assert_eq!(tls_cli.exec_str_cmd(&["PING"]).unwrap(), RespValue::SimpleString("PONG".into()));

    let bad_tls = RedisClient::connect(RedisClientConfig {
        host: "localhost".into(),
        port: srv_tls.addr.port(),
        username: None,
        password: None,
        db: 0,
        cluster_mode: false,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_secs(2),
        tls: Some(TlsConfigSpec {
            mode: TlsModeSpec::VerifyFull,
            ca_cert_path: Some(ca_wrong),
            client_cert_path: None,
            client_key_path: None,
            server_name: Some("localhost".into()),
        }),
    });
    assert!(bad_tls.is_err(), "untrusted CA must fail closed");
}

#[test]
fn sink_pipelined_hash_json_stream_prepare_drops_batches_and_idempotency() {
    let srv = MockRedisServer::start(MockRedisState::new(), None);
    let tbl = TableId::new("redis", "orders");

    // 1) Hash sink with TTL + partial update + -1 DEL + prepare drops batches + duplicate commit skip.
    let mut hcfg = base_sink_cfg(srv.addr, RedisSinkDataType::Hash);
    hcfg.ttl_seconds = Some(120);
    let mut hsink = RedisSink::from_config(&hcfg, &tbl, &["id".into()], 7).expect("hash sink");
    let hcaps = SinkSchemaAdmin::capabilities(&hsink);
    assert_eq!(hcaps.commit_guarantee, CommitGuarantee::IdempotentReplay);
    assert!(hcaps.supports_upsert && hcaps.supports_delete_by_key && hcaps.supports_partial_column_update);

    let batch = make_orders_batch(&[(1, "acme", 10.5), (2, "beta", 20.0), (3, "acme", 30.25)]);
    hsink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: batch.schema(), pk_columns: vec!["id".into()] }).unwrap();
    hsink.begin_epoch("ep_hash_1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(hsink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap(), 3);
    let del_batch = make_orders_batch(&[(2, "beta", 20.0)]);
    assert_eq!(hsink.write_op(SinkWriteOp::DeleteByKey(&del_batch)).unwrap(), 1);
    assert_eq!(hsink.staged_op_count(), 2);

    let tok = hsink.prepare_epoch("ep_hash_1", 1).unwrap();
    assert_eq!(hsink.staged_op_count(), 0, "prepare_epoch must drop staged RecordBatches immediately");
    let r1 = hsink.commit_epoch(&tok).unwrap();
    assert_eq!(r1.physical_rows_written, 4);
    assert!(!r1.skipped_duplicate);
    // Duplicate replay is idempotent no-op.
    let r_dup = hsink.commit_epoch(&tok).unwrap();
    assert!(r_dup.skipped_duplicate);
    assert_eq!(r_dup.physical_rows_written, 0);

    // Partial update: only touch `amount` on id=1, leaving `tenant="acme"` intact.
    let upd = make_orders_batch(&[(1, "IGNORED", 99.75)]);
    hsink.begin_epoch("ep_hash_2", 2, WriteMode::Upsert).unwrap();
    hsink.write_op(SinkWriteOp::Upsert { batch: &upd, changed_cols_mask: Some(&[false, false, true]) }).unwrap();
    let tok2 = hsink.prepare_epoch("ep_hash_2", 2).unwrap();
    assert_eq!(hsink.commit_epoch(&tok2).unwrap().physical_rows_written, 1);

    {
        let st = srv.state.lock().unwrap();
        assert!(!st.hashes.contains_key("orders:2"), "id=2 must be DELeted");
        let h1 = st.hashes.get("orders:1").expect("orders:1 exists");
        assert_eq!(h1.get("tenant").map(String::as_str), Some("acme"));
        assert_eq!(h1.get("amount").map(String::as_str), Some("99.75"));
        assert_eq!(st.ttls.get("orders:1"), Some(&120));
        assert_eq!(st.ttls.get("orders:3"), Some(&120));
    }

    // 2) JsonString sink with composite key_template `{tenant}:{id}` + EX TTL + zero-DOM JSON.
    let mut jcfg = base_sink_cfg(srv.addr, RedisSinkDataType::JsonString);
    jcfg.key_template = "{tenant}:{id}".into();
    jcfg.ttl_seconds = Some(60);
    let mut jsink = RedisSink::from_config(&jcfg, &tbl, &["id".into()], 7).expect("json sink");
    assert!(!SinkSchemaAdmin::capabilities(&jsink).supports_partial_column_update);
    let jbatch = make_orders_batch(&[(10, "t1", 42.5), (11, "t2", 7.0)]);
    jsink.begin_epoch("ep_json_1", 1, WriteMode::Upsert).unwrap();
    jsink.write_op(SinkWriteOp::Upsert { batch: &jbatch, changed_cols_mask: None }).unwrap();
    let jtok = jsink.prepare_epoch("ep_json_1", 1).unwrap();
    assert_eq!(jsink.commit_epoch(&jtok).unwrap().physical_rows_written, 2);
    {
        let st = srv.state.lock().unwrap();
        let raw = st.strings.get("t1:10").expect("t1:10 JSON");
        let v: serde_json::Value = serde_json::from_str(raw).expect("valid JSON");
        assert_eq!(v["id"], 10);
        assert_eq!(v["tenant"], "t1");
        assert_eq!(v["amount"], 42.5);
        assert_eq!(st.ttls.get("t1:10"), Some(&60));
    }

    // 3) Stream sink with MAXLEN ~ 500 + AtLeastOnce capabilities.
    let mut scfg = base_sink_cfg(srv.addr, RedisSinkDataType::Stream);
    scfg.stream_key = Some("orders:events".into());
    scfg.stream_maxlen = Some(500);
    let mut ssink = RedisSink::from_config(&scfg, &tbl, &["id".into()], 7).expect("stream sink");
    let scaps = SinkSchemaAdmin::capabilities(&ssink);
    assert_eq!(scaps.commit_guarantee, CommitGuarantee::AtLeastOnce);
    assert!(!scaps.supports_upsert && !scaps.supports_delete_by_key);
    ssink.begin_epoch("ep_stream_1", 1, WriteMode::Append).unwrap();
    ssink.write_op(SinkWriteOp::Append(&jbatch)).unwrap();
    let stok = ssink.prepare_epoch("ep_stream_1", 1).unwrap();
    assert_eq!(ssink.commit_epoch(&stok).unwrap().physical_rows_written, 2);
    {
        let st = srv.state.lock().unwrap();
        let entries = st.streams.get("orders:events").expect("stream entries");
        assert_eq!(entries.len(), 2);
        assert!(st.commands_seen.iter().any(|c| c[0] == "XADD" && c.iter().any(|a| a == "MAXLEN") && c.iter().any(|a| a == "500")));
    }
}

#[test]
fn cluster_crc16_hashtag_routing_moved_and_ask_redirects() {
    // Official Redis Cluster CRC16-XMODEM & {hash_tag} vectors.
    assert_eq!(hash_slot(b"123456789"), 12739);
    assert_eq!(hash_slot(b"{user1000}.following"), hash_slot(b"user1000"));
    assert_eq!(hash_slot(b"{user1000}.followers"), hash_slot(b"user1000"));
    assert_ne!(hash_slot(b"foo{}{bar}"), hash_slot(b"bar"));
    assert_eq!(hash_slot(b"foo{{bar}}zap"), hash_slot(b"{bar"));
    assert_eq!(hash_slot(b"foo{bar}{zap}"), hash_slot(b"bar"));
    assert_eq!(
        parse_cluster_redirect("MOVED 3999 127.0.0.1:7002"),
        Some(ClusterRedirect::Moved { slot: 3999, host: "127.0.0.1".into(), port: 7002 })
    );
    assert_eq!(
        parse_cluster_redirect("ASK 4000 [::1]:7003"),
        Some(ClusterRedirect::Ask { slot: 4000, host: "::1".into(), port: 7003 })
    );

    // Find keys in slot < 8192 (Node A) and slot >= 8192 (Node B), plus moved & ask keys on Node A.
    let mut keys_a = Vec::new();
    let mut keys_b = Vec::new();
    for id in 1i64..200 {
        let k = format!("k:{id}");
        if hash_slot(k.as_bytes()) < 8192 {
            if keys_a.len() < 3 { keys_a.push((id, k)); }
        } else if keys_b.len() < 2 {
            keys_b.push((id, k));
        }
    }
    let srv_b = MockRedisServer::start(MockRedisState::new(), None);
    let mut st_a = MockRedisState::new();
    let moved_key = keys_a[1].1.clone();
    let ask_key = keys_a[2].1.clone();
    st_a.moved_keys.insert(moved_key.clone(), (hash_slot(moved_key.as_bytes()), "127.0.0.1".into(), srv_b.addr.port()));
    st_a.ask_keys.insert(ask_key.clone(), (hash_slot(ask_key.as_bytes()), "127.0.0.1".into(), srv_b.addr.port()));
    let srv_a = MockRedisServer::start(st_a, None);

    // Wire CLUSTER SLOTS on both nodes (Node A: 0..8191, Node B: 8192..16383).
    let slots = vec![
        (0, 8191, "127.0.0.1".into(), srv_a.addr.port()),
        (8192, 16383, "127.0.0.1".into(), srv_b.addr.port()),
    ];
    srv_a.state.lock().unwrap().cluster_slots = slots.clone();
    srv_b.state.lock().unwrap().cluster_slots = slots;

    let mut cfg = base_sink_cfg(srv_a.addr, RedisSinkDataType::JsonString);
    cfg.cluster_mode = true;
    cfg.key_template = "k:{id}".into();
    let tbl = TableId::new("redis", "clustered");
    let mut sink = RedisSink::from_config(&cfg, &tbl, &["id".into()], 9).expect("cluster sink");

    let rows = vec![
        (keys_a[0].0, "stay_a", 1.0),
        (keys_a[1].0, "moved_to_b", 2.0),
        (keys_a[2].0, "ask_to_b", 3.0),
        (keys_b[0].0, "direct_b", 4.0),
    ];
    let batch = make_orders_batch(&rows);
    sink.begin_epoch("ep_cluster_1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
    let tok = sink.prepare_epoch("ep_cluster_1", 1).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 4);

    assert!(srv_a.state.lock().unwrap().strings.contains_key(&keys_a[0].1));
    let sb = srv_b.state.lock().unwrap();
    assert!(sb.strings.contains_key(&moved_key), "-MOVED key must land on Node B");
    assert!(sb.strings.contains_key(&ask_key), "-ASK key must land on Node B");
    assert!(sb.strings.contains_key(&keys_b[0].1), "direct slot key must land on Node B");
    assert!(sb.asking_count >= 1, "Node B must receive ASKING before -ASK retried command");
}

#[test]
fn source_scan_hash_json_dlq_isolation_and_reconcile_from_sink_config() {
    let srv = MockRedisServer::start(MockRedisState::new(), None);
    {
        let mut st = srv.state.lock().unwrap();
        st.scan_page_size = 2; // forces multi-page SCAN cursor pagination
        st.hashes.insert("orders:1".into(), BTreeMap::from([("id".into(), "1".into()), ("amount".into(), "12.5".into())]));
        st.hashes.insert("orders:2".into(), BTreeMap::from([("id".into(), "2".into()), ("amount".into(), "bad_f64".into())]));
        st.hashes.insert("orders:3".into(), BTreeMap::from([("id".into(), "3".into()), ("amount".into(), "33.0".into())]));
        st.strings.insert("j:1".into(), r#"{"id":10,"amount":5.5}"#.into());
        st.strings.insert("j:2".into(), r#"{"id":"not_int","amount":1.0}"#.into());
        st.strings.insert("j:3".into(), r#"{malformed_json"#.into());
    }

    // 1) ScanHash with explicit schema + 1-bit dlq_mask on corrupt f64 row.
    let mut h_src_cfg = base_source_cfg(srv.addr, RedisSourceMode::ScanHash);
    h_src_cfg.schema = vec![
        ColumnSpec::new("_key", "string", false),
        ColumnSpec::new("id", "i64", false),
        ColumnSpec::new("amount", "f64", true),
    ];
    let mut h_src = RedisSource::from_config(&h_src_cfg, 1).expect("hash source");
    let tables = h_src.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tables, vec![TableId::new("redis", "orders")]);
    let spec = h_src.table_spec(&tables[0]).unwrap();
    let (mut cur, mut total_rows, mut total_dlq, mut valid_ids) = (None, 0usize, 0usize, Vec::new());
    while let Some((split, next_cur)) = h_src.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(next_cur);
        for res in h_src.read_split(&spec, &split).unwrap() {
            let db = res.unwrap();
            total_rows += db.num_rows();
            total_dlq += db.dlq_count();
            let ids = db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..db.num_rows() {
                if db.is_row_valid(r) { valid_ids.push(ids.value(r)); }
            }
        }
    }
    assert_eq!(total_rows, 3);
    assert_eq!(total_dlq, 1, "corrupt hash row must isolate via 1-bit dlq_mask");
    valid_ids.sort();
    assert_eq!(valid_ids, vec![1, 3]);

    // 2) ScanJson with 1-bit dlq_mask on both bad-type JSON and malformed JSON.
    let mut j_src_cfg = base_source_cfg(srv.addr, RedisSourceMode::ScanJson);
    j_src_cfg.key_pattern = "j:*".into();
    j_src_cfg.schema = h_src_cfg.schema.clone();
    let mut j_src = RedisSource::from_config(&j_src_cfg, 1).expect("json source");
    let jspec = j_src.table_spec(&TableId::new("redis", "orders")).unwrap();
    let (mut jcur, mut jrows, mut jdlq) = (None, 0usize, 0usize);
    while let Some((split, next_cur)) = j_src.next_split(&jspec, jcur.as_ref(), 10).unwrap() {
        jcur = Some(next_cur);
        for res in j_src.read_split(&jspec, &split).unwrap() {
            let db = res.unwrap();
            jrows += db.num_rows();
            jdlq += db.dlq_count();
        }
    }
    assert_eq!(jrows, 3);
    assert_eq!(jdlq, 2, "both bad-type and malformed JSON rows must set 1-bit dlq_mask");

    // 3) Reconcile readback via open_sink_as_batch_source (RedisSource::from_sink_config).
    let hash_sink_cfg = SinkConfig::Redis(base_sink_cfg(srv.addr, RedisSinkDataType::Hash));
    let mut recon = open_sink_as_batch_source(&hash_sink_cfg, &TableId::new("redis", "orders"), &["id".into()], 1)
        .expect("reconcile hash readback");
    let rspec = recon.table_spec(&TableId::new("redis", "orders")).unwrap();
    assert!(rspec.schema.index_of("id").is_ok() && rspec.schema.index_of("amount").is_ok());
    let mut recon_rows = 0usize;
    let mut rcur = None;
    while let Some((split, next)) = recon.next_split(&rspec, rcur.as_ref(), 10).unwrap() {
        rcur = Some(next);
        for res in recon.read_split(&rspec, &split).unwrap() {
            recon_rows += res.unwrap().num_rows();
        }
    }
    assert_eq!(recon_rows, 3);

    // Stream sink must be rejected for reconcile readback.
    let stream_sink_cfg = SinkConfig::Redis(base_sink_cfg(srv.addr, RedisSinkDataType::Stream));
    assert!(open_sink_as_batch_source(&stream_sink_cfg, &TableId::new("redis", "orders"), &["id".into()], 1).is_err());
}

#[test]
fn source_xread_cdc_stream_fence_resume_op_weights_and_dlq() {
    let mut st = MockRedisState::new();
    st.xread_resp3_map = true;
    st.streams.insert(
        "orders:cdc".into(),
        vec![
            ("1700000001000-0".into(), vec![("id".into(), "1".into()), ("amount".into(), "10.0".into()), ("_op".into(), "insert".into())]),
            ("1700000001001-0".into(), vec![("id".into(), "2".into()), ("amount".into(), "20.0".into()), ("_op".into(), "delete".into())]),
            ("1700000001002-0".into(), vec![("id".into(), "3".into()), ("amount".into(), "not_f64".into()), ("_op".into(), "-1".into())]),
        ],
    );
    let srv = MockRedisServer::start(st, None);

    let mut cfg = base_source_cfg(srv.addr, RedisSourceMode::StreamCdc);
    cfg.streams = vec!["orders:cdc".into()];
    cfg.schema = vec![
        ColumnSpec::new("id", "i64", false),
        ColumnSpec::new("amount", "f64", true),
    ];

    let mut cdc = RedisSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(200)).expect("open cdc");
    let fence = cdc.fence_cursor().expect("fence");
    let fcur = RedisStreamCursor::from_opaque(fence.cursor()).unwrap();
    assert_eq!(fcur.streams.get("orders:cdc"), Some(&(1700000001002, 0)));

    // Drain Begin -> Data -> Commit.
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let (data_cursor, batch) = match cdc.next_event().unwrap() {
        Some(CdcEvent::Data { cursor, batch, .. }) => (cursor, batch),
        other => panic!("expected CdcEvent::Data, got {other:?}"),
    };
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    assert_eq!(batch.batch.num_rows(), 3);
    assert_eq!(batch.batch.dlq_count(), 1, "row 2 corrupt f64 must set 1-bit dlq_mask");
    assert!(batch.batch.is_row_valid(0) && batch.batch.is_row_valid(1) && !batch.batch.is_row_valid(2));
    let zw = batch.batch.z_weights.as_ref().expect("z_weights");
    assert_eq!(zw.as_ref(), &[1, -1, -1]);
    let rk = batch.row_kinds.as_ref().expect("row_kinds");
    assert_eq!(rk.as_ref(), &[RowKind::Insert as u8, RowKind::Delete as u8, RowKind::Delete as u8]);
    cdc.ack_cursor(&data_cursor).unwrap();

    // Append a new entry and verify a resumed RedisCdcStream starts strictly AFTER data_cursor.
    srv.state.lock().unwrap().streams.get_mut("orders:cdc").unwrap().push((
        "1700000002000-0".into(),
        vec![("id".into(), "4".into()), ("amount".into(), "44.5".into())],
    ));
    let mut resumed: RedisCdcStream =
        RedisSource::open_cdc_stream(&cfg, 1, &[], Some(&data_cursor), Duration::from_millis(200)).expect("resume cdc");
    assert!(matches!(resumed.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let resumed_batch = match resumed.next_event().unwrap() {
        Some(CdcEvent::Data { batch, .. }) => batch,
        other => panic!("expected resumed Data, got {other:?}"),
    };
    assert_eq!(resumed_batch.batch.num_rows(), 1, "resumed stream must not replay checkpointed entries");
    let ids = resumed_batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ids.value(0), 4);
}

#[test]
fn doctor_probes_ping_info_memory_warning_cluster_acl_stream_and_secret_scrubbing() {
    let pw = ephemeral_secret("doc_pw");
    let mut st = MockRedisState::new();
    st.required_password = Some(pw.clone());
    st.info_memory = "# Memory\r\nused_memory:900\r\nmaxmemory:1000\r\n".into(); // 90% > 85% warn
    st.info_replication = "# Replication\r\nrole:slave\r\n".into(); // triggers sink role warn
    st.streams.insert("orders:cdc".into(), vec![("1700000000001-0".into(), vec![("id".into(), "1".into())])]);
    let srv = MockRedisServer::start(st, None);
    srv.state.lock().unwrap().cluster_slots = vec![(0, 16383, "127.0.0.1".into(), srv.addr.port())];

    let mut src_cfg = base_source_cfg(srv.addr, RedisSourceMode::StreamCdc);
    src_cfg.password = Some(RedactedString::new(pw.clone()));
    src_cfg.cluster_mode = true;
    src_cfg.streams = vec!["orders:cdc".into(), "missing:stream".into()];

    let mut sink_cfg = base_sink_cfg(srv.addr, RedisSinkDataType::Hash);
    sink_cfg.password = Some(RedactedString::new(pw.clone()));
    sink_cfg.cluster_mode = true;

    let ckpt_dir = ScopedTempDir::new("wave_b_redis_doctor");
    let ckpt_str = ckpt_dir.path().to_string_lossy().replace('\\', "/");
    let port = srv.addr.port();
    let yaml = format!(
        r#"version: 1
name: redis_doc_test
read_mode: cdc_only
write_mode: upsert
source:
  kind: redis
  host: 127.0.0.1
  port: {port}
  password: {pw}
  cluster_mode: true
  mode: stream_cdc
  streams: ["orders:cdc"]
sink:
  kind: redis
  host: 127.0.0.1
  port: {port}
  password: {pw}
  cluster_mode: true
  data_type: hash
  key_template: "orders:{{id}}"
state:
  checkpoint_dir: "{ckpt_str}"
"#
    );
    let parsed_spec = parse_job_yaml_expanded(&yaml).expect("parse redis doctor yaml");
    let report = run_doctor_checks(&parsed_spec);
    assert!(report.healthy, "full run_doctor_checks should be healthy (warnings ok): {:?}", report.checks);
    assert!(report.checks.iter().any(|c| c.name == "source.redis.ping" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| c.name == "sink.redis.ping" && c.status == DoctorStatus::Pass));

    let scrub = |s: String| s.replace(&pw, "***");
    let mut src_checks = Vec::new();
    check_redis_source(&parsed_spec, &src_cfg, &mut src_checks, &scrub);
    assert!(src_checks.iter().any(|c| c.name == "source.redis.ping" && c.status == DoctorStatus::Pass));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.server" && c.detail.contains("Valkey 8.0.1")));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.memory" && c.status == DoctorStatus::Warn));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.cluster" && c.status == DoctorStatus::Pass));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.acl" && c.status == DoctorStatus::Pass));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.stream.orders:cdc" && c.status == DoctorStatus::Pass));
    assert!(src_checks.iter().any(|c| c.name == "source.redis.stream.missing:stream" && c.status == DoctorStatus::Warn));

    let mut sink_checks = Vec::new();
    check_redis_sink(&sink_cfg, &mut sink_checks, &scrub);
    assert!(sink_checks.iter().any(|c| c.name == "sink.redis.ping" && c.status == DoctorStatus::Pass));
    assert!(sink_checks.iter().any(|c| c.name == "sink.redis.memory" && c.status == DoctorStatus::Warn));
    assert!(sink_checks.iter().any(|c| c.name == "sink.redis.role" && c.status == DoctorStatus::Warn));

    // Secret scrubbing check on auth failure.
    let bad_pw = ephemeral_secret("wrong_secret_tok");
    let mut bad_cfg = sink_cfg.clone();
    bad_cfg.password = Some(RedactedString::new(bad_pw.clone()));
    let mut bad_checks = Vec::new();
    let scrub_bad = |s: String| s.replace(&bad_pw, "***");
    check_redis_sink(&bad_cfg, &mut bad_checks, &scrub_bad);
    assert!(bad_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    for c in &bad_checks {
        assert!(!c.detail.contains(&bad_pw), "secret leaked in doctor detail: {}", c.detail);
    }

    // Silence unused atomic helper import check if needed.
    let _ = AtomicUsize::new(0).load(Ordering::Relaxed);
}

#[test]
fn cluster_multi_master_scan_and_resp2_xread_and_sink_abort_pk_fallback() {
    // Two cluster masters each holding distinct JSON keys in their real owned slot ranges; verify RedisSource scans both masters.
    let key_a = (1..200).map(|i| format!("item:{i}")).find(|k| hash_slot(k.as_bytes()) < 8192).unwrap();
    let key_b = (1..200).map(|i| format!("item:{i}")).find(|k| hash_slot(k.as_bytes()) >= 8192).unwrap();
    let mut st_a = MockRedisState::new();
    st_a.strings.insert(key_a, r#"{"id":1,"tenant":"a","amount":1.5}"#.into());
    let mut st_b = MockRedisState::new();
    st_b.strings.insert(key_b, r#"{"id":2,"tenant":"b","amount":2.5}"#.into());
    st_b.xread_resp3_map = false; // exercise RESP2 Array XREAD decoding
    st_b.streams.insert(
        "s_resp2".into(),
        vec![("1700000010000-0".into(), vec![("id".into(), "99".into()), ("amount".into(), "7.25".into())])],
    );
    let srv_a = MockRedisServer::start(st_a, None);
    let srv_b = MockRedisServer::start(st_b, None);
    let slots = vec![
        (0, 8191, "127.0.0.1".into(), srv_a.addr.port()),
        (8192, 16383, "127.0.0.1".into(), srv_b.addr.port()),
    ];
    srv_a.state.lock().unwrap().cluster_slots = slots.clone();
    srv_b.state.lock().unwrap().cluster_slots = slots;

    let mut scan_cfg = base_source_cfg(srv_a.addr, RedisSourceMode::ScanJson);
    scan_cfg.cluster_mode = true;
    scan_cfg.key_pattern = "item:*".into();
    scan_cfg.schema = vec![
        ColumnSpec::new("_key", "string", false),
        ColumnSpec::new("id", "i64", false),
        ColumnSpec::new("tenant", "string", true),
        ColumnSpec::new("amount", "f64", true),
    ];
    let mut src = RedisSource::from_config(&scan_cfg, 1).expect("cluster scan source");
    let spec = src.table_spec(&TableId::new("redis", "items")).unwrap();
    let (mut cur, mut ids) = (None, Vec::new());
    while let Some((split, next)) = src.next_split(&spec, cur.as_ref(), 10).unwrap() {
        cur = Some(next);
        for res in src.read_split(&spec, &split).unwrap() {
            let db = res.unwrap();
            let col = db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..db.num_rows() {
                ids.push(col.value(r));
            }
        }
    }
    ids.sort();
    assert_eq!(ids, vec![1, 2], "cluster SCAN must traverse all master nodes");

    // RESP2 Array XREAD check on srv_b.
    let mut cdc_cfg = base_source_cfg(srv_b.addr, RedisSourceMode::StreamCdc);
    cdc_cfg.streams = vec!["s_resp2".into()];
    cdc_cfg.schema = vec![ColumnSpec::new("id", "i64", false), ColumnSpec::new("amount", "f64", true)];
    let mut cdc = RedisSource::open_cdc_stream(&cdc_cfg, 1, &[], None, Duration::from_millis(100)).unwrap();
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    match cdc.next_event().unwrap() {
        Some(CdcEvent::Data { batch, .. }) => {
            assert_eq!(batch.batch.num_rows(), 1);
            let id_col = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(id_col.value(0), 99);
        }
        other => panic!("expected RESP2 XREAD Data, got {other:?}"),
    }

    // Sink PK fallback (empty key_template) + abort_by_label clears prepared state cleanly.
    let mut sink_cfg = base_sink_cfg(srv_a.addr, RedisSinkDataType::Hash);
    sink_cfg.key_template.clear();
    let mut sink = RedisSink::from_config(&sink_cfg, &TableId::new("redis", "items"), &["id".into()], 1).unwrap();
    let b = make_orders_batch(&[(77, "z", 9.0)]);
    sink.begin_epoch("ep_abort", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b, changed_cols_mask: None }).unwrap();
    let tok = sink.prepare_epoch("ep_abort", 1).unwrap();
    sink.abort_by_label("ep_abort", Some(&tok)).unwrap();
    assert!(!srv_a.state.lock().unwrap().hashes.contains_key("items:77"));

    sink.begin_epoch("ep_pk", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b, changed_cols_mask: None }).unwrap();
    let tok2 = sink.prepare_epoch("ep_pk", 2).unwrap();
    assert_eq!(sink.commit_epoch(&tok2).unwrap().physical_rows_written, 1);
    assert!(srv_a.state.lock().unwrap().hashes.contains_key("items:77"));
}

#[test]
fn resp_dos_bounds_client_poison_reconnect_and_redacted_debug() {
    // 1) Overlong RESP header line (> 64 KiB) rejected cleanly without OOM
    let mut overlong = vec![b'+'];
    overlong.resize(70_000, b'A');
    overlong.extend_from_slice(b"\r\n");
    let mut cur = BufReader::new(Cursor::new(overlong));
    assert!(matches!(read_resp_value(&mut cur), Err(deltaring_connector::ConnectorError::Protocol(_))));

    // 2) Huge bulk length followed by immediate EOF fails cleanly without blind 64 MiB alloc
    let mut eof_bulk = BufReader::new(Cursor::new(b"$67108864\r\n".as_slice()));
    assert!(read_resp_value(&mut eof_bulk).is_err());

    // 3) Client timeout poisons socket and auto-reconnects cleanly on next command (zero desync!)
    let mut st = MockRedisState::new();
    st.delay_next_ping_ms = 900;
    let srv = MockRedisServer::start(st, None);
    let cli_cfg = RedisClientConfig {
        host: "127.0.0.1".into(),
        port: srv.addr.port(),
        username: Some("u".into()),
        password: Some("super_secret_redis_pw".into()),
        db: 0,
        cluster_mode: false,
        connect_timeout: Duration::from_secs(2),
        io_timeout: Duration::from_millis(300),
        tls: None,
    };
    let dbg = format!("{cli_cfg:?}");
    assert!(!dbg.contains("super_secret_redis_pw"), "RedisClientConfig Debug must redact password");

    let mut cli = RedisClient::connect(RedisClientConfig { password: None, ..cli_cfg }).unwrap();
    let timeout_res = cli.exec_str_cmd(&["PING"]);
    assert!(timeout_res.is_err(), "delayed PING must time out");
    assert!(cli.is_poisoned(), "client must be poisoned after read timeout");
    // Subsequent PING with distinct payload transparently reconnects (proves zero stale PONG desync!)
    assert_eq!(
        cli.exec_str_cmd(&["PING", "after-reconnect"]).unwrap(),
        RespValue::BulkString(b"after-reconnect".to_vec())
    );
    assert!(!cli.is_poisoned());
}

#[test]
fn cluster_xread_slot_grouping_read_split_moved_doctor_session_and_sink_correctness() {
    use arrow_buffer::ScalarBuffer;
    use deltaring_connector::{ChangelogBatch, ConnectorError};
    use deltaring_core::{DeltaBatch, FrameEnvelope};

    // 1) Multi-stream Cluster XREAD groups by hash_slot (zero -CROSSSLOT) + doctor uses RedisSession + non-UTF8 field 0 JSON no leading comma
    let mut s_same_master = Vec::new();
    for i in 1..200 {
        let name = format!("stream_{i}");
        let sl = hash_slot(name.as_bytes());
        if sl < 8192 && s_same_master.iter().all(|(_, psl)| *psl != sl) {
            s_same_master.push((name, sl));
            if s_same_master.len() == 2 { break; }
        }
    }
    let s_other_master = (1..200).map(|i| format!("stream_{i}")).find(|s| hash_slot(s.as_bytes()) >= 8192).unwrap();
    let moved_hash_key = (1..200).map(|i| format!("mh:{i}")).find(|k| hash_slot(k.as_bytes()) < 8192).unwrap();

    let mut st_b = MockRedisState::new();
    st_b.streams.insert(s_other_master.clone(), vec![("1700000000001-0".into(), vec![("id".into(), "7".into())])]);
    st_b.hashes.insert(moved_hash_key.clone(), BTreeMap::from([("id".into(), "42".into())]));
    let srv_b = MockRedisServer::start(st_b, None);

    let mut st_a = MockRedisState::new();
    st_a.reject_crossslot_xread = true;
    st_a.raw_non_utf8_stream_entry = true;
    st_a.streams.insert(s_same_master[0].0.clone(), vec![("1700000000001-0".into(), vec![("id".into(), "1".into())])]);
    st_a.streams.insert(s_same_master[1].0.clone(), vec![("1700000000002-0".into(), vec![("id".into(), "2".into())])]);
    // Key returned by SCAN on srv_a but -MOVED to srv_b!
    st_a.hashes.insert(moved_hash_key.clone(), BTreeMap::new());
    st_a.moved_keys.insert(moved_hash_key.clone(), (hash_slot(moved_hash_key.as_bytes()), "127.0.0.1".into(), srv_b.addr.port()));
    let srv_a = MockRedisServer::start(st_a, None);

    let slots = vec![
        (0, 8191, "127.0.0.1".into(), srv_a.addr.port()),
        (8192, 16383, "127.0.0.1".into(), srv_b.addr.port()),
    ];
    srv_a.state.lock().unwrap().cluster_slots = slots.clone();
    srv_b.state.lock().unwrap().cluster_slots = slots;

    // XREAD across 2 different-slot streams on srv_a must NOT trigger -CROSSSLOT, and _payload JSON has no leading comma
    let mut cdc_cfg = base_source_cfg(srv_a.addr, RedisSourceMode::StreamCdc);
    cdc_cfg.cluster_mode = true;
    cdc_cfg.streams = vec![s_same_master[0].0.clone(), s_same_master[1].0.clone()];
    let mut cdc = RedisSource::open_cdc_stream(&cdc_cfg, 1, &[], None, Duration::from_millis(100)).unwrap();
    let mut batches_seen = 0usize;
    for _ in 0..6 {
        if let Some(CdcEvent::Data { batch, .. }) = cdc.next_event().unwrap() {
            batches_seen += 1;
            let pj = batch.batch.payload.column_by_name("_payload").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            assert!(!pj.value(0).starts_with("{,"), "leading comma bug when field 0 non-UTF8: {}", pj.value(0));
        }
    }
    assert_eq!(batches_seen, 2, "both different-slot streams read without -CROSSSLOT");

    // Cluster ScanHash read_split transparently follows -MOVED via PreparedClusterBatch (0 DLQ!)
    let mut sh_cfg = base_source_cfg(srv_a.addr, RedisSourceMode::ScanHash);
    sh_cfg.cluster_mode = true;
    sh_cfg.key_pattern = "mh:*".into();
    sh_cfg.schema = vec![ColumnSpec::new("_key", "string", false), ColumnSpec::new("id", "i64", false)];
    let mut src = RedisSource::from_config(&sh_cfg, 1).unwrap();
    let spec = src.table_spec(&TableId::new("redis", "mh")).unwrap();
    let (split, _) = src.next_split(&spec, None, 10).unwrap().expect("split");
    let db = src.read_split(&spec, &split).unwrap().next().unwrap().unwrap();
    assert_eq!(db.dlq_count(), 0, "-MOVED in read_split must redirect instead of DLQ");
    assert_eq!(db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);

    // Doctor uses RedisSession so XINFO STREAM routes to non-seed master srv_b cleanly
    let mut doc_cfg = base_source_cfg(srv_a.addr, RedisSourceMode::StreamCdc);
    doc_cfg.cluster_mode = true;
    doc_cfg.streams = vec![s_other_master.clone()];
    let mut doc_checks = Vec::new();
    let dummy_yaml = format!(
        "version: 1\nname: d\nread_mode: cdc_only\nwrite_mode: append\nsource:\n  kind: redis\n  host: 127.0.0.1\n  port: {}\n  mode: stream_cdc\n  streams: [\"{}\"]\nsink:\n  kind: redis\n  host: 127.0.0.1\n  port: {}\n  data_type: hash\n  key_template: \"k:{{id}}\"\nstate:\n  checkpoint_dir: \"./tmp_ckpt\"\n",
        srv_a.addr.port(), s_other_master, srv_a.addr.port()
    );
    let dummy_spec = parse_job_yaml_expanded(&dummy_yaml).unwrap();
    check_redis_source(&dummy_spec, &doc_cfg, &mut doc_checks, &|s| s);
    assert!(doc_checks.iter().any(|c| c.name == format!("source.redis.stream.{s_other_master}") && c.status == DoctorStatus::Pass));

    // 2) Sink correctness: skip z_weight==0, HDEL null cols on Hash upsert, reject null PK/template, reject OverwriteTable
    let srv_s = MockRedisServer::start(MockRedisState::new(), None);
    let sink_cfg = base_sink_cfg(srv_s.addr, RedisSinkDataType::Hash);
    let tid = TableId::new("redis", "orders");
    let mut sink = RedisSink::from_config(&sink_cfg, &tid, &["id".into()], 1).unwrap();

    // Reject OverwriteTable explicitly
    assert!(matches!(
        sink.begin_epoch("ep_ow", 1, WriteMode::OverwriteTable),
        Err(ConnectorError::PreflightRejected(_))
    ));

    // Seed row 1 with note="old", then full-row upsert with note=NULL -> HDEL removes stale "note"
    let nullable_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let rb1 = RecordBatch::try_new(
        Arc::clone(&nullable_schema),
        vec![Arc::new(Int64Array::from(vec![Some(1)])), Arc::new(StringViewArray::from(vec![Some("old")]))],
    ).unwrap();
    sink.begin_epoch("ep_h1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb1, changed_cols_mask: None }).unwrap();
    let t1 = sink.prepare_epoch("ep_h1", 1).unwrap();
    sink.commit_epoch(&t1).unwrap();
    assert_eq!(srv_s.state.lock().unwrap().hashes["orders:1"].get("note").map(String::as_str), Some("old"));

    let rb_null_note = RecordBatch::try_new(
        Arc::clone(&nullable_schema),
        vec![Arc::new(Int64Array::from(vec![Some(1)])), Arc::new(StringViewArray::from(vec![None::<&str>]))],
    ).unwrap();
    sink.begin_epoch("ep_h2", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb_null_note, changed_cols_mask: None }).unwrap();
    let t2 = sink.prepare_epoch("ep_h2", 2).unwrap();
    sink.commit_epoch(&t2).unwrap();
    assert!(!srv_s.state.lock().unwrap().hashes["orders:1"].contains_key("note"), "NULL col must emit HDEL");

    // Skip z_weight == 0 in OrderedChangelog
    let rb_z = RecordBatch::try_new(
        Arc::clone(&nullable_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(10), Some(11), Some(12)])),
            Arc::new(StringViewArray::from(vec![Some("a"), Some("zero_skip"), Some("c")])),
        ],
    ).unwrap();
    let db_z = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 3, 0, 1, 3),
        rb_z,
        None,
        Some(ScalarBuffer::from(vec![1i32, 0, 1])),
    ).unwrap();
    let cb_z = ChangelogBatch::from_deltaring(db_z);
    sink.begin_epoch("ep_z", 3, WriteMode::Upsert).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb_z)).unwrap(), 2);
    let tz = sink.prepare_epoch("ep_z", 3).unwrap();
    assert_eq!(sink.commit_epoch(&tz).unwrap().physical_rows_written, 2);
    assert!(!srv_s.state.lock().unwrap().hashes.contains_key("orders:11"), "z_weight==0 row must be skipped");

    // NULL template/PK cell errors cleanly instead of colliding on "orders:"
    let rb_null_pk = RecordBatch::try_new(
        nullable_schema,
        vec![Arc::new(Int64Array::from(vec![None::<i64>])), Arc::new(StringViewArray::from(vec![Some("x")]))],
    ).unwrap();
    sink.begin_epoch("ep_npk", 4, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb_null_pk, changed_cols_mask: None }).unwrap();
    assert!(sink.prepare_epoch("ep_npk", 4).is_err(), "NULL key_template cell must fail");
}

#[test]
fn cdc_xread_uses_clamped_block_ms_and_omits_block_when_zero() {
    // 1) cfg.xread_block_ms (60_000) > poll_timeout (35ms): XREAD MUST send BLOCK 35 (not 60000!)
    //    with zero socket timeouts or reconnect storms.
    let srv1 = MockRedisServer::start(MockRedisState::new(), None);
    let mut cfg1 = base_source_cfg(srv1.addr, RedisSourceMode::StreamCdc);
    cfg1.streams = vec!["idle_stream".into()];
    cfg1.xread_block_ms = 60_000;
    cfg1.io_timeout_ms = 200;
    let mut cdc1 = RedisSource::open_cdc_stream(&cfg1, 1, &[], None, Duration::from_millis(35)).unwrap();
    assert!(cdc1.next_event().unwrap().is_none());
    assert!(cdc1.next_event().unwrap().is_none());
    {
        let st = srv1.state.lock().unwrap();
        let xreads: Vec<&Vec<String>> = st.commands_seen.iter().filter(|c| c[0].eq_ignore_ascii_case("XREAD")).collect();
        assert_eq!(xreads.len(), 2);
        for cmd in &xreads {
            let b_pos = cmd.iter().position(|a| a.eq_ignore_ascii_case("BLOCK")).expect("BLOCK present");
            assert_eq!(cmd[b_pos + 1], "35", "XREAD must pass clamped block_ms (35), got {cmd:?}");
        }
        let hellos = st.commands_seen.iter().filter(|c| c[0].eq_ignore_ascii_case("HELLO")).count();
        assert_eq!(hellos, 1, "no reconnect storm on idle polls");
    }

    // 2) cfg.xread_block_ms == 0: MUST omit BLOCK clause completely (never send BLOCK 0 infinite block!)
    let srv2 = MockRedisServer::start(MockRedisState::new(), None);
    let mut cfg2 = base_source_cfg(srv2.addr, RedisSourceMode::StreamCdc);
    cfg2.streams = vec!["nonblock_stream".into()];
    cfg2.xread_block_ms = 0;
    let mut cdc2 = RedisSource::open_cdc_stream(&cfg2, 1, &[], None, Duration::from_millis(50)).unwrap();
    assert!(cdc2.next_event().unwrap().is_none());
    assert!(cdc2.next_event().unwrap().is_none());
    {
        let st = srv2.state.lock().unwrap();
        let xreads: Vec<&Vec<String>> = st.commands_seen.iter().filter(|c| c[0].eq_ignore_ascii_case("XREAD")).collect();
        assert_eq!(xreads.len(), 2);
        for cmd in &xreads {
            assert!(!cmd.iter().any(|a| a.eq_ignore_ascii_case("BLOCK")),
                "xread_block_ms == 0 must omit BLOCK clause (never BLOCK 0), got {cmd:?}");
        }
        let hellos = st.commands_seen.iter().filter(|c| c[0].eq_ignore_ascii_case("HELLO")).count();
        assert_eq!(hellos, 1, "no reconnect storm when xread_block_ms == 0");
    }
}
