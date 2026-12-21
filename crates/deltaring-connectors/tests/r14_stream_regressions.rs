#![cfg(all(feature = "kafka", feature = "http_sink", feature = "redis"))]
#![forbid(unsafe_code)]

//! Round-14 Regression Suite for KafkaClusterClient, HttpBulkSink & RedisSink (`#466`).
//!
//! Covers:
//! - P1-1: Kafka multi-broker VIP/alias bootstrap, single-broker NAT alias, `apply_metadata`
//!   host/port change eviction, and `ListOffsets`/`Produce` retriable-error socket eviction.
//! - P1-2: HttpBulkSink `changed_cols_mask` validation, `DeleteExactRows` rejection,
//!   `precompute_active_columns` `__op` `data_idx` alignment, and `commit_epoch` noop guards.
//! - P1-3: RedisSink Stream NULL `_op` column preserving `_op -1` delete marker & valid XADD.

use std::collections::BTreeMap;
use std::io::{BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringViewArray, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, DropPolicySpec, HttpSinkAuthMode, HttpSinkBodyFormat,
    HttpSinkConfig, HttpSinkMethod, PreparedToken, RedisSinkConfig, RedisSinkDataType, RowKind,
    SinkWriteOp, TableId, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::http_sink::codec::HttpChunkEncoder;
use deltaring_connectors::kafka::{
    encode_record_batch_v2, KafkaClusterClient, KafkaClusterConfig, RecordBatchEncodeMeta,
};
use deltaring_connectors::redis::{read_resp_value, write_resp_value, RedisSink, RespValue};
use deltaring_connectors::HttpBulkSink;
use deltaring_core::{DeltaBatch, FrameEnvelope};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Minimal Kafka Wire Helpers
// ---------------------------------------------------------------------------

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

fn encode_meta(brokers: &[(i32, &str, i32)], topic: &str, parts: &[(i32, i32)]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&(brokers.len() as i32).to_be_bytes());
    for &(nid, host, port) in brokers {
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
    b.extend_from_slice(&(parts.len() as i32).to_be_bytes());
    for &(pid, lid) in parts {
        b.extend_from_slice(&0i16.to_be_bytes());
        b.extend_from_slice(&pid.to_be_bytes());
        b.extend_from_slice(&lid.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
        b.extend_from_slice(&0i32.to_be_bytes());
    }
    b
}

fn parse_list_offsets_pids(req: &[u8]) -> Vec<i32> {
    let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
    let mut off = 10 + cid_len + 4 + 1 + 4;
    let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
    off += 2 + tlen;
    let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
    off += 4;
    let mut pids = Vec::with_capacity(pcnt);
    for _ in 0..pcnt {
        pids.push(i32::from_be_bytes(req[off..off + 4].try_into().unwrap()));
        off += 12;
    }
    pids
}

fn parse_produce_pids(req: &[u8]) -> Vec<i32> {
    let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
    let mut off = 10 + cid_len;
    let txn_len = i16::from_be_bytes([req[off], req[off + 1]]);
    off += 2 + if txn_len > 0 { txn_len as usize } else { 0 };
    off += 2 + 4 + 4;
    let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
    off += 2 + tlen;
    let pcnt = i32::from_be_bytes(req[off..off + 4].try_into().unwrap()) as usize;
    off += 4;
    let mut pids = Vec::with_capacity(pcnt);
    for _ in 0..pcnt {
        pids.push(i32::from_be_bytes(req[off..off + 4].try_into().unwrap()));
        let blen = i32::from_be_bytes(req[off + 4..off + 8].try_into().unwrap()) as usize;
        off += 8 + blen;
    }
    pids
}

fn encode_lo_resp(topic: &str, items: &[(i32, i16, i64)]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&0i32.to_be_bytes());
    b.extend_from_slice(&1i32.to_be_bytes());
    push_kstr(&mut b, topic);
    b.extend_from_slice(&(items.len() as i32).to_be_bytes());
    for &(pid, err, off) in items {
        b.extend_from_slice(&pid.to_be_bytes());
        b.extend_from_slice(&err.to_be_bytes());
        b.extend_from_slice(&(-1i64).to_be_bytes());
        b.extend_from_slice(&off.to_be_bytes());
    }
    b
}

fn encode_prod_resp(topic: &str, items: &[(i32, i16, i64)]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&1i32.to_be_bytes());
    push_kstr(&mut b, topic);
    b.extend_from_slice(&(items.len() as i32).to_be_bytes());
    for &(pid, err, base) in items {
        b.extend_from_slice(&pid.to_be_bytes());
        b.extend_from_slice(&err.to_be_bytes());
        b.extend_from_slice(&base.to_be_bytes());
        b.extend_from_slice(&(-1i64).to_be_bytes());
        b.extend_from_slice(&0i64.to_be_bytes());
    }
    b.extend_from_slice(&0i32.to_be_bytes());
    b
}

fn spawn_kafka_broker<F>(listener: TcpListener, stop: Arc<AtomicBool>, accepts: Arc<AtomicUsize>, handler: F) -> thread::JoinHandle<()>
where
    F: Fn(i16, &[u8]) -> Vec<u8> + Send + Sync + 'static,
{
    let cb = Arc::new(handler);
    thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut workers = Vec::new();
        while !stop.load(Ordering::Relaxed) {
            let Ok((mut s, _)) = listener.accept() else { thread::sleep(Duration::from_millis(5)); continue; };
            accepts.fetch_add(1, Ordering::AcqRel);
            let h = Arc::clone(&cb);
            workers.push(thread::spawn(move || {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut lb = [0u8; 4];
                    if s.read_exact(&mut lb).is_err() { break; }
                    let mut req = vec![0u8; i32::from_be_bytes(lb) as usize];
                    if s.read_exact(&mut req).is_err() { break; }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let body = h(api_key, &req);
                    if write_kafka_frame(&mut s, corr_id, &body).is_err() { break; }
                }
            }));
        }
        for w in workers { let _ = w.join(); }
    })
}

// ---------------------------------------------------------------------------
// P1-1: KafkaClusterClient multi-broker alias, NAT alias & socket eviction
// ---------------------------------------------------------------------------

#[test]
fn p1_1_kafka_multi_broker_alias_bootstrap_and_single_broker_nat_preserved() {
    // 1) Multi-broker cluster seeded via alias `localhost:<p2>` (lands on Broker 2, non-matching addr)
    let (l1, l2) = (TcpListener::bind("127.0.0.1:0").unwrap(), TcpListener::bind("127.0.0.1:0").unwrap());
    let (p1, p2) = (l1.local_addr().unwrap().port() as i32, l2.local_addr().unwrap().port() as i32);
    let stop = Arc::new(AtomicBool::new(false));
    let mk_handler = move |my_pid: i32, my_off: i64| move |api: i16, req: &[u8]| match api {
        3 => encode_meta(&[(1, "127.0.0.1", p1), (2, "127.0.0.1", p2)], "orders", &[(0, 1), (1, 2)]),
        2 => encode_lo_resp("orders", &parse_list_offsets_pids(req).into_iter().map(|p| if p == my_pid { (p, 0, my_off) } else { (p, 6, -1) }).collect::<Vec<_>>()),
        0 => encode_prod_resp("orders", &parse_produce_pids(req).into_iter().map(|p| if p == my_pid { (p, 0, my_off) } else { (p, 6, -1) }).collect::<Vec<_>>()),
        _ => Vec::new(),
    };
    let h1 = spawn_kafka_broker(l1, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), mk_handler(0, 100));
    let h2 = spawn_kafka_broker(l2, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), mk_handler(1, 200));

    let mut cli = KafkaClusterClient::new(KafkaClusterConfig {
        brokers: vec![format!("localhost:{p2}")], client_id: "r14-vip".into(), sasl: None,
        connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
    });
    cli.refresh_metadata(Some(&["orders".into()])).unwrap();
    let offs = cli.list_offsets_all("orders", &[0, 1], -1, false).expect("multi-broker VIP ListOffsets");
    assert_eq!(offs.get(&0), Some(&100));
    assert_eq!(offs.get(&1), Some(&200));
    let raw = encode_record_batch_v2(0, &[(None, Some(b"ok".as_slice()), 1)], &RecordBatchEncodeMeta::default()).unwrap();
    let (res, status) = cli.produce_to_leaders_partial(None, "orders", &[(0, raw.clone()), (1, raw)]);
    assert!(status.is_ok(), "multi-broker VIP Produce must succeed: {status:?}");
    assert_eq!(res.len(), 2);

    // 2) Single-broker NAT alias (`127.0.0.1:p_nat` -> advertises unreachable host) MUST stay cached
    let ln = TcpListener::bind("127.0.0.1:0").unwrap();
    let pn = ln.local_addr().unwrap().port();
    let hn = spawn_kafka_broker(ln, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), |api, req| match api {
        3 => encode_meta(&[(1, "unresolvable-nat-only.invalid", 9092)], "nat_t", &[(0, 1)]),
        2 => encode_lo_resp("nat_t", &parse_list_offsets_pids(req).into_iter().map(|p| (p, 0, 55)).collect::<Vec<_>>()),
        _ => Vec::new(),
    });
    let mut nat_cli = KafkaClusterClient::new(KafkaClusterConfig {
        brokers: vec![format!("127.0.0.1:{pn}")], client_id: "r14-nat".into(), sasl: None,
        connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
    });
    nat_cli.refresh_metadata(Some(&["nat_t".into()])).unwrap();
    assert_eq!(nat_cli.list_offsets_all("nat_t", &[0], -1, false).unwrap().get(&0), Some(&55));

    stop.store(true, Ordering::Relaxed);
    drop((cli, nat_cli));
    let _ = (h1.join(), h2.join(), hn.join());
}

#[test]
fn p1_1_kafka_apply_metadata_relocation_and_retriable_error_socket_eviction() {
    let (l1_old, l1_new, l2_old, l2_new) = (
        TcpListener::bind("127.0.0.1:0").unwrap(), TcpListener::bind("127.0.0.1:0").unwrap(),
        TcpListener::bind("127.0.0.1:0").unwrap(), TcpListener::bind("127.0.0.1:0").unwrap(),
    );
    let (p1_old, p1_new) = (l1_old.local_addr().unwrap().port() as i32, l1_new.local_addr().unwrap().port() as i32);
    let (p2_old, p2_new) = (l2_old.local_addr().unwrap().port() as i32, l2_new.local_addr().unwrap().port() as i32);
    let b1_port = Arc::new(AtomicI32::new(p1_old));
    let b2_port = Arc::new(AtomicI32::new(p2_old));
    let b1_old_err = Arc::new(AtomicBool::new(false));
    let b1_new_fail_prod_once = Arc::new(AtomicBool::new(true));
    let b1_new_accepts = Arc::new(AtomicUsize::new(0));
    let b2_old_prods = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let meta_for = |bp1: &Arc<AtomicI32>, bp2: &Arc<AtomicI32>| {
        encode_meta(&[(1, "127.0.0.1", bp1.load(Ordering::Acquire)), (2, "127.0.0.1", bp2.load(Ordering::Acquire))], "ev", &[(0, 1), (1, 2)])
    };
    let (m1, m2, e1) = (Arc::clone(&b1_port), Arc::clone(&b2_port), Arc::clone(&b1_old_err));
    let h1o = spawn_kafka_broker(l1_old, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), move |api, req| match api {
        3 => meta_for(&m1, &m2),
        2 => encode_lo_resp("ev", &parse_list_offsets_pids(req).into_iter().map(|p| if e1.load(Ordering::Acquire) { (p, 6, -1) } else { (p, 0, 10) }).collect::<Vec<_>>()),
        _ => Vec::new(),
    });
    let (m1, m2, fp) = (Arc::clone(&b1_port), Arc::clone(&b2_port), Arc::clone(&b1_new_fail_prod_once));
    let h1n = spawn_kafka_broker(l1_new, Arc::clone(&stop), Arc::clone(&b1_new_accepts), move |api, req| match api {
        3 => meta_for(&m1, &m2),
        2 => encode_lo_resp("ev", &parse_list_offsets_pids(req).into_iter().map(|p| (p, 0, 77)).collect::<Vec<_>>()),
        0 => {
            let err = if fp.swap(false, Ordering::AcqRel) { 6 } else { 0 };
            encode_prod_resp("ev", &parse_produce_pids(req).into_iter().map(|p| (p, err, 78)).collect::<Vec<_>>())
        }
        _ => Vec::new(),
    });
    let (m1, m2, b2p) = (Arc::clone(&b1_port), Arc::clone(&b2_port), Arc::clone(&b2_old_prods));
    let h2o = spawn_kafka_broker(l2_old, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), move |api, req| match api {
        3 => meta_for(&m1, &m2),
        2 => encode_lo_resp("ev", &parse_list_offsets_pids(req).into_iter().map(|p| (p, 0, 20)).collect::<Vec<_>>()),
        0 => { b2p.fetch_add(1, Ordering::AcqRel); encode_prod_resp("ev", &[(1, 6, -1)]) }
        _ => Vec::new(),
    });
    let (m1, m2) = (Arc::clone(&b1_port), Arc::clone(&b2_port));
    let h2n = spawn_kafka_broker(l2_new, Arc::clone(&stop), Arc::new(AtomicUsize::new(0)), move |api, req| match api {
        3 => meta_for(&m1, &m2),
        0 => encode_prod_resp("ev", &parse_produce_pids(req).into_iter().map(|p| (p, 0, 99)).collect::<Vec<_>>()),
        _ => Vec::new(),
    });

    let mut cli = KafkaClusterClient::new(KafkaClusterConfig {
        brokers: vec![format!("127.0.0.1:{p1_old}"), format!("127.0.0.1:{p2_old}")],
        client_id: "r14-evict".into(), sasl: None,
        connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2), tls: None,
    });
    assert_eq!(cli.list_offsets_all("ev", &[0, 1], -1, false).unwrap(), BTreeMap::from([(0, 10), (1, 20)]));

    // Relocate node 1 to p1_new; old socket returns code=6 -> ListOffsets MUST evict & dial p1_new
    b1_port.store(p1_new, Ordering::Release);
    b1_old_err.store(true, Ordering::Release);
    assert_eq!(cli.list_offsets_all("ev", &[0], -1, false).unwrap().get(&0), Some(&77));

    // Produce to p0: p1_new returns retriable code=6 on open socket -> MUST evict & open new TCP conn
    let before_accepts = b1_new_accepts.load(Ordering::Acquire);
    let raw = encode_record_batch_v2(0, &[(None, Some(b"p".as_slice()), 1)], &RecordBatchEncodeMeta::default()).unwrap();
    let (res0, st0) = cli.produce_to_leaders_partial(None, "ev", &[(0, raw.clone())]);
    assert!(st0.is_ok() && res0.len() == 1);
    assert!(b1_new_accepts.load(Ordering::Acquire) > before_accepts, "Produce retriable error must evict socket");

    // Relocate node 2 to p2_new -> refresh_metadata's apply_metadata MUST evict cached p2_old socket
    b2_port.store(p2_new, Ordering::Release);
    cli.refresh_metadata(Some(&["ev".into()])).unwrap();
    let (res1, st1) = cli.produce_to_leaders_partial(None, "ev", &[(1, raw)]);
    assert!(st1.is_ok() && res1[0].base_offset == 99);
    assert_eq!(b2_old_prods.load(Ordering::Acquire), 0, "apply_metadata must evict relocated broker conn");

    stop.store(true, Ordering::Relaxed);
    drop(cli);
    let _ = (h1o.join(), h1n.join(), h2o.join(), h2n.join());
}

// ---------------------------------------------------------------------------
// P1-2: HttpBulkSink mask/DeleteExactRows/precompute_active_columns/noop guards
// ---------------------------------------------------------------------------

struct OkHttpServer {
    addr: SocketAddr,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Drop for OkHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn start_ok_http_server() -> OkHttpServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let bodies: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let (b_bg, s_bg) = (Arc::clone(&bodies), Arc::clone(&stop));
    let handle = thread::spawn(move || {
        while !s_bg.load(Ordering::Acquire) {
            let Ok((mut s, _)) = listener.accept() else { thread::sleep(Duration::from_millis(3)); continue; };
            let _ = s.set_nonblocking(false);
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut b = [0u8; 1];
            while !raw.ends_with(b"\r\n\r\n") && s.read(&mut b).unwrap_or(0) == 1 { raw.push(b[0]); }
            let clen = String::from_utf8_lossy(&raw).lines()
                .find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.trim().parse::<usize>().ok()))
                .unwrap_or(0);
            let mut body = vec![0u8; clen];
            if clen > 0 { let _ = s.read_exact(&mut body); }
            b_bg.lock().unwrap().push(body);
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
        }
    });
    OkHttpServer { addr, bodies, stop, handle: Some(handle) }
}

fn cdc_http_cfg(addr: SocketAddr) -> HttpSinkConfig {
    HttpSinkConfig {
        url: format!("http://{addr}/cdc"), health_url: None, method: HttpSinkMethod::Post,
        body_format: HttpSinkBodyFormat::CdcJson, auth_mode: HttpSinkAuthMode::None,
        user: None, password: None, token: None, api_key: None, api_key_header: "X-API-Key".into(),
        hmac_secret: None, hmac_header: "X-Sig".into(), idempotency_header: Some("Idempotency-Key".into()),
        headers: BTreeMap::new(), max_batch_rows: 100, max_batch_bytes: 65_536, parallel_workers: 1,
        retry_statuses: vec![503], max_retries: 0, drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    }
}

fn op_4col_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("bio", DataType::Utf8View, true),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(UInt8Array::from(vec![0u8])), Arc::new(Int64Array::from(vec![10])),
        Arc::new(StringViewArray::from(vec![Some("unchanged")])), Arc::new(StringViewArray::from(vec![Some("kept")])),
    ]).unwrap()
}

fn data_3col_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("bio", DataType::Utf8View, true),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![10])),
        Arc::new(StringViewArray::from(vec![Some("alice")])),
        Arc::new(StringViewArray::from(vec![Some("bio")])),
    ]).unwrap()
}

fn wrap_cb(rb: RecordBatch, mask: Option<Vec<bool>>) -> ChangelogBatch {
    let db = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1, 1, rb.num_rows() as u32), rb, None, None).unwrap();
    let mut cb = ChangelogBatch::from_deltaring(db);
    if let Some(m) = mask { cb = cb.with_changed_cols(m); }
    cb
}

#[test]
fn p1_2_http_sink_mask_validation_delete_exact_rejection_encoder_data_idx_and_noop_commit() {
    // (a) Direct HttpChunkEncoder::encode_ordered_changelog aligns data_idx across __op & rejects truncated masks
    let rb4 = op_4col_batch();
    for mask in [vec![true, false, true], vec![true, true, false, true]] {
        let mut enc = HttpChunkEncoder::new(HttpSinkBodyFormat::CdcJson, "t", 10, 4096, None);
        enc.encode_ordered_changelog(&wrap_cb(rb4.clone(), Some(mask))).unwrap();
        let line: Value = serde_json::from_str(std::str::from_utf8(&enc.finish()[0].body).unwrap().trim()).unwrap();
        let obj = line["after"].as_object().unwrap();
        assert_eq!(obj.len(), 2, "must emit exactly id & bio: {obj:?}");
        assert_eq!(obj["id"], 10);
        assert_eq!(obj["bio"], "kept");
        assert!(!obj.contains_key("name") && !obj.contains_key(ORDERED_OP_COLUMN));
    }
    for bad in [vec![true, false], vec![true; 5]] {
        let mut enc = HttpChunkEncoder::new(HttpSinkBodyFormat::CdcJson, "t", 10, 4096, None);
        assert!(matches!(enc.encode_ordered_changelog(&wrap_cb(rb4.clone(), Some(bad))), Err(ConnectorError::InvalidInput(_))));
    }
    let rb3 = data_3col_batch();
    let mut enc_no_op = HttpChunkEncoder::new(HttpSinkBodyFormat::CdcJson, "t", 10, 4096, None);
    assert!(matches!(enc_no_op.encode_ordered_changelog(&wrap_cb(rb3.clone(), Some(vec![true, false]))), Err(ConnectorError::InvalidInput(_))));

    // (b) HttpBulkSink::write_op rejects DeleteExactRows, partial masks & length mismatches
    let srv = start_ok_http_server();
    let tbl = TableId::new("public", "orders");
    let mut sink = HttpBulkSink::from_config(&cdc_http_cfg(srv.addr), &tbl, &["id".into()], 1).unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Upsert).unwrap();
    assert!(matches!(sink.write_op(SinkWriteOp::DeleteExactRows(&rb3)), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(sink.write_op(SinkWriteOp::Upsert { batch: &rb3, changed_cols_mask: Some(&[true, false, true]) }), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(sink.write_op(SinkWriteOp::Upsert { batch: &rb3, changed_cols_mask: Some(&[true, true]) }), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&wrap_cb(rb4.clone(), Some(vec![true, false, true])))), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&wrap_cb(rb4.clone(), Some(vec![true, true, false, true])))), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(sink.write_op(SinkWriteOp::OrderedChangelog(&wrap_cb(rb4.clone(), Some(vec![true, true])))), Err(ConnectorError::InvalidInput(_))));
    // Full all-true masks (both ncols and ncols-1 with __op) succeed
    assert_eq!(sink.write_op(SinkWriteOp::Upsert { batch: &rb3, changed_cols_mask: Some(&[true, true, true]) }).unwrap(), 1);
    assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&wrap_cb(rb4.clone(), Some(vec![true, true, true])))).unwrap(), 1);
    assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&wrap_cb(rb4, Some(vec![true, true, true, true])))).unwrap(), 1);
    let tok1 = sink.prepare_epoch("e1", 1).unwrap();
    assert_eq!(sink.commit_epoch(&tok1).unwrap().physical_rows_written, 3);

    // (c) commit_epoch checks last_committed before noop & rejects mismatched noop over live prepared epoch
    sink.begin_epoch("noop_ep", 2, WriteMode::Upsert).unwrap();
    let noop_tok = sink.prepare_epoch("noop_ep", 2).unwrap();
    let r_first = sink.commit_epoch(&noop_tok).unwrap();
    assert!(!r_first.skipped_duplicate && r_first.physical_rows_written == 0);
    let r_dup = sink.commit_epoch(&noop_tok).unwrap();
    assert!(r_dup.skipped_duplicate && r_dup.physical_rows_written == 0, "replayed noop must be skipped_duplicate");

    sink.begin_epoch("live_ep", 3, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb3, changed_cols_mask: None }).unwrap();
    let live_tok = sink.prepare_epoch("live_ep", 3).unwrap();
    assert_eq!(sink.prepared_chunk_count(), 1);
    // Committed noop token & unrelated stale noop token MUST fail & preserve self.prepared!
    assert!(matches!(sink.commit_epoch(&noop_tok), Err(ConnectorError::Transport(_))));
    let stale_noop = PreparedToken(br#"{"txn_label":"stale","epoch_id":99,"chunk_count":0,"total_rows":0,"noop":true}"#.to_vec());
    assert!(matches!(sink.commit_epoch(&stale_noop), Err(ConnectorError::Transport(_))));
    assert_eq!(sink.prepared_chunk_count(), 1, "rejected noop must NOT clear prepared chunks");
    let r_live = sink.commit_epoch(&live_tok).unwrap();
    assert_eq!(r_live.physical_rows_written, 1);
    assert_eq!(srv.bodies.lock().unwrap().len(), 2);
}

// ---------------------------------------------------------------------------
// P1-3: RedisSink Stream NULL `_op` preserves `_op -1` & avoids 0-field XADD
// ---------------------------------------------------------------------------

#[test]
fn p1_3_redis_stream_null_op_preserves_delete_marker_and_rejects_zero_field_xadd() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let xadd_cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let (xc_bg, st_bg) = (Arc::clone(&xadd_cmds), Arc::clone(&stop));
    let srv = thread::spawn(move || {
        let mut workers = Vec::new();
        while !st_bg.load(Ordering::Acquire) {
            let Ok((mut sock, _)) = listener.accept() else { thread::sleep(Duration::from_millis(5)); continue; };
            let xc = Arc::clone(&xc_bg);
            workers.push(thread::spawn(move || {
                let _ = sock.set_nonblocking(false);
                let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
                let mut reader = BufReader::new(&mut sock);
                while let Ok(cmd) = read_resp_value(&mut reader) {
                    let Some(items) = cmd.into_array() else { break };
                    let args: Vec<String> = items.into_iter().map(|v| v.as_str().unwrap_or("").to_string()).collect();
                    let reply = match args.first().map(|s| s.to_ascii_uppercase()).as_deref() {
                        Some("HELLO") => RespValue::Map(vec![(RespValue::BulkString(b"proto".to_vec()), RespValue::Integer(3))]),
                        Some("XADD") => {
                            // Real Redis rejects 0-field XADD (len < 5) or odd field/value count!
                            if args.len() < 5 || !(args.len() - 3).is_multiple_of(2) {
                                RespValue::Error("ERR wrong number of arguments for 'xadd' command".into())
                            } else {
                                xc.lock().unwrap().push(args);
                                RespValue::BulkString(b"1700000000001-0".to_vec())
                            }
                        }
                        _ => RespValue::SimpleString("OK".into()),
                    };
                    if write_resp_value(reader.get_mut(), &reply).is_err() || reader.get_mut().flush().is_err() { break; }
                }
            }));
        }
        for w in workers { let _ = w.join(); }
    });

    let cfg = RedisSinkConfig {
        host: "127.0.0.1".into(), port: addr.port(), username: None, password: None, db: 0,
        cluster_mode: false, data_type: RedisSinkDataType::Stream, key_template: "s:{id}".into(),
        stream_key: Some("orders:stream".into()), ttl_seconds: None, stream_maxlen: None,
        pipeline_batch: 16, max_pipeline_bytes: 65_536, drop_column_policy: DropPolicySpec::default(),
        require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let mut sink = RedisSink::from_config(&cfg, &TableId::new("redis", "orders"), &["id".into()], 1).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();

    // Case A & C: delete row (id=42, _op=NULL) -> must emit _op -1; delete row (id=99, _op="-D") -> keep _op -D
    let rb_ac = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("_op", DataType::Utf8View, true)])),
        vec![Arc::new(Int64Array::from(vec![42, 99])), Arc::new(StringViewArray::from(vec![None, Some("-D")]))],
    ).unwrap();
    let db_ac = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1, 1, 2), rb_ac, None, Some(ScalarBuffer::from(vec![-1, -1]))).unwrap();
    let cb_ac = ChangelogBatch::from_deltaring(db_ac).with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8; 2]));
    sink.write_op(SinkWriteOp::OrderedChangelog(&cb_ac)).unwrap();

    // Case B & D: all data columns NULL (_op=NULL) with __op=1 (delete -> `_op -1`) and __op=0 (insert -> `_row 1`)
    let rb_bd = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false), Field::new("_op", DataType::Utf8View, true)])),
        vec![Arc::new(UInt8Array::from(vec![1u8, 0u8])), Arc::new(StringViewArray::from(vec![None::<&str>, None]))],
    ).unwrap();
    let db_bd = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1, 2, 2), rb_bd, None, None).unwrap();
    sink.write_op(SinkWriteOp::OrderedChangelog(&ChangelogBatch::from_deltaring(db_bd))).unwrap();

    let tok = sink.prepare_epoch("ep1", 1).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 4);

    let cmds = xadd_cmds.lock().unwrap().clone();
    assert_eq!(cmds.len(), 4);
    assert_eq!(cmds[0], vec!["XADD", "orders:stream", "*", "_op", "-1", "id", "42"]);
    assert_eq!(cmds[1], vec!["XADD", "orders:stream", "*", "id", "99", "_op", "-D"]);
    assert_eq!(cmds[2], vec!["XADD", "orders:stream", "*", "_op", "-1"]);
    assert_eq!(cmds[3], vec!["XADD", "orders:stream", "*", "_row", "1"]);

    stop.store(true, Ordering::Release);
    let _ = TcpStream::connect(addr);
    drop(sink);
    let _ = srv.join();
}
