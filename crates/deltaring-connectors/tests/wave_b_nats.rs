//! Offline Deterministic Mock-NATS TCP & STARTTLS Integration Tests (`wave_b_nats`).
//!
//! Zero Docker, zero external binaries, zero `tokio`, ephemeral runtime tokens only:
//! 1. Core NATS wire handshake (`INFO`/`CONNECT`/`PING`/`PONG`), auth (`none`/`user_pass`/`token`),
//!    server-initiated `PING` auto-response, and multi-server failover.
//! 2. Real `rcgen` + `rustls::ServerConnection` STARTTLS upgrade (`VerifyFull`, untrusted CA fail,
//!    `tls.mode=disable` fail-closed against `tls_required=true`).
//! 3. Pipelined `NatsJetStreamSink` (`prepare_epoch` pre-framing, `Nats-Msg-Id` dedup &
//!    `duplicate: true` idempotent replay, multi-chunk >256 rows, `CdcJson` `__op`, `abort_by_label`).
//! 4. `NatsJetStreamSource` bounded snapshot & `IncrementalBatch` pull (`SplitEnumerator`/`SplitReader`,
//!    `OpaqueCursor`, `+ACK`, and `1-bit dlq_mask` corrupt payload isolation).
//! 5. `NatsJetStreamCdcStream` continuous pull (`fence_cursor`, deferred `+ACK` strictly on `ack_cursor`,
//!    `408 Request Timeout` idle poll, `OpaqueCursor` resume with `opt_start_seq`, `1-bit dlq_mask`).
//! 6. Live `nats::doctor` & `run_doctor_checks` (healthy source/sink, missing/push consumer,
//!    `jetstream=false`, and secret scrubbing).

#![cfg(feature = "nats")]
#![forbid(unsafe_code)]

use std::collections::{BTreeSet, HashMap};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray, UInt8Array};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ring_crypto_provider, run_table_snapshot_sync, CdcEvent, ChangelogBatch, ColumnSpec,
    CommitGuarantee, ConnectorError, DoctorStatus, JobReadMode, JobSpec, JobWriteMode,
    MemorySyncCheckpointStore, MultiplexedCdcStream, NamespaceFilter, NatsAuthMode, NatsSinkConfig,
    NatsSourceConfig, OpaqueCursor, ReadMode, RedactedString, SinkConfig, SinkSchemaAdmin,
    SinkWriteOp, SourceConfig, SourceMetadata, SplitEnumerator, SplitReader, StateConfig,
    StreamFormatConfig, SyncRunnerConfig, TableId, TableSchemaPlan, TlsConfigSpec, TlsModeSpec,
    TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::nats::doctor::{check_nats_sink, check_nats_source};
use deltaring_connectors::nats::{
    parse_js_ack_reply, parse_nats_server_addr, JetStreamClient, NatsConnectOptions,
    NatsJetStreamCursor, NatsJetStreamSink, NatsJetStreamSource, NatsWireConn,
};
use deltaring_connectors::run_doctor_checks;
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;

// ---------------------------------------------------------------------------
// Reusable Deterministic Mock NATS + JetStream TCP / STARTTLS Server
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct StoredMsg {
    seq: u64,
    subject: String,
    payload: Vec<u8>,
    ts_ns: i64,
}

#[derive(Clone)]
struct MockConsumer {
    stream: String,
    durable: String,
    ack_policy: String,
    deliver_subject: Option<String>,
    filter_subject: String,
    opt_start_seq: u64,
    next_seq: u64,
    ack_floor: u64,
    delivered_max: u64,
    ack_pending: BTreeSet<u64>,
    acked: BTreeSet<u64>,
}

impl MockConsumer {
    fn compute_ack_floor(&self) -> u64 {
        match self.ack_pending.first().copied() {
            Some(min_pending) => {
                let hi_below = self.acked.range(..min_pending).next_back().copied().unwrap_or(0);
                hi_below.max(self.ack_floor).min(min_pending.saturating_sub(1))
            }
            None => self.acked.last().copied().unwrap_or(0).max(self.ack_floor),
        }
    }
}

type MockStreamEntry = (Vec<String>, Vec<StoredMsg>, HashMap<String, u64>);

#[derive(Default)]
struct MockNatsState {
    jetstream: bool,
    auth_user_pass: Option<(String, String)>,
    auth_token: Option<String>,
    echo_secret_on_auth_err: bool,
    inject_server_ping: bool,
    streams: HashMap<String, MockStreamEntry>,
    consumers: HashMap<(String, String), MockConsumer>,
    connects: Vec<serde_json::Value>,
    pongs_received: usize,
    published_msg_ids: Vec<String>,
    acks_received: Vec<String>,
    naks_received: Vec<String>,
    ephemeral_consumers_created: usize,
    deleted_consumers: Vec<String>,
    custom_pull_batches: Vec<Vec<(u64, Vec<u8>)>>,
    fail_first_pub_timeout: bool,
    pub_reply_inboxes: Vec<String>,
}

impl MockNatsState {
    fn new_js() -> Self { Self { jetstream: true, ..Default::default() } }

    fn add_stream(&mut self, name: &str, subjects: &[&str]) {
        self.streams.insert(
            name.to_string(),
            (subjects.iter().map(|s| (*s).to_string()).collect(), Vec::new(), HashMap::new()),
        );
    }

    fn seed_msg(&mut self, stream: &str, subject: &str, payload: &[u8]) -> u64 {
        let (_, msgs, _) = self.streams.get_mut(stream).expect("stream exists");
        let seq = (msgs.len() as u64) + 1;
        msgs.push(StoredMsg {
            seq,
            subject: subject.to_string(),
            payload: payload.to_vec(),
            ts_ns: 1_700_000_000_000_000_000 + (seq as i64) * 1_000_000_000,
        });
        seq
    }
}

struct MockNatsServer {
    addr: String,
    state: Arc<Mutex<MockNatsState>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockNatsServer {
    fn start(state: MockNatsState, tls_cfg: Option<Arc<ServerConfig>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock NATS");
        let addr = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let state = Arc::new(Mutex::new(state));
        let stop = Arc::new(AtomicBool::new(false));
        let st_c = Arc::clone(&state);
        let stop_c = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_c.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((sock, _)) => {
                        let st = Arc::clone(&st_c);
                        let tls = tls_cfg.clone();
                        workers.push(thread::spawn(move || serve_nats_conn(sock, st, tls)));
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                    Err(_) => break,
                }
            }
            for w in workers { let _ = w.join(); }
        });
        Self { addr, state, stop, handle: Some(handle) }
    }
}

impl Drop for MockNatsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(&self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn read_line_srv<R: Read>(r: &mut R) -> Option<String> {
    let mut buf = Vec::new();
    let mut b = [0u8; 1];
    while !buf.ends_with(b"\r\n") {
        match r.read(&mut b) {
            Ok(0) | Err(_) => return None,
            Ok(_) => buf.push(b[0]),
        }
        if buf.len() > 64 * 1024 { return None; }
    }
    buf.truncate(buf.len() - 2);
    String::from_utf8(buf).ok()
}

fn serve_nats_conn(mut sock: TcpStream, state: Arc<Mutex<MockNatsState>>, tls_cfg: Option<Arc<ServerConfig>>) {
    let _ = sock.set_nonblocking(false);
    let _ = sock.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = sock.set_write_timeout(Some(Duration::from_secs(3)));
    let (js_on, auth_req) = {
        let g = state.lock().unwrap();
        (g.jetstream, g.auth_user_pass.is_some() || g.auth_token.is_some())
    };
    let tls_on = tls_cfg.is_some();
    let info_json = format!(
        "INFO {{\"server_id\":\"MOCK1\",\"server_name\":\"mock-nats\",\"version\":\"2.10.20\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":{js_on},\"tls_required\":{tls_on},\"tls_available\":{tls_on},\"auth_required\":{auth_req}}}\r\n"
    );
    if sock.write_all(info_json.as_bytes()).is_err() || sock.flush().is_err() { return; }
    if let Some(cfg) = tls_cfg {
        let mut conn = rustls::ServerConnection::new(cfg).unwrap();
        let mut tls = rustls::Stream::new(&mut conn, &mut sock);
        drive_nats_loop(&mut tls, &state);
    } else {
        drive_nats_loop(&mut sock, &state);
    }
}

fn drive_nats_loop<S: Read + Write>(io: &mut S, state: &Arc<Mutex<MockNatsState>>) {
    let mut subs: HashMap<u64, String> = HashMap::new();
    let mut ping_sent = false;
    while let Some(line) = read_line_srv(io) {
        let trimmed = line.trim();
        if trimmed.eq_ignore_ascii_case("PING") {
            if io.write_all(b"PONG\r\n").is_err() || io.flush().is_err() { return; }
            continue;
        }
        if trimmed.eq_ignore_ascii_case("PONG") {
            state.lock().unwrap().pongs_received += 1;
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("CONNECT ") {
            let v: serde_json::Value = serde_json::from_str(rest).unwrap_or_default();
            let mut g = state.lock().unwrap();
            g.connects.push(v.clone());
            if let Some((ref eu, ref ep)) = g.auth_user_pass {
                let u = v.get("user").and_then(|x| x.as_str()).unwrap_or("");
                let p = v.get("pass").and_then(|x| x.as_str()).unwrap_or("");
                if u != eu || p != ep {
                    let msg = if g.echo_secret_on_auth_err {
                        format!("-ERR 'Authorization Violation for pass={p}'\r\n")
                    } else {
                        "-ERR 'Authorization Violation'\r\n".into()
                    };
                    let _ = io.write_all(msg.as_bytes()); let _ = io.flush(); return;
                }
            }
            if let Some(ref et) = g.auth_token {
                let t = v.get("auth_token").and_then(|x| x.as_str()).unwrap_or("");
                if t != et {
                    let msg = if g.echo_secret_on_auth_err {
                        format!("-ERR 'Authorization Violation token={t}'\r\n")
                    } else {
                        "-ERR 'Authorization Violation'\r\n".into()
                    };
                    let _ = io.write_all(msg.as_bytes()); let _ = io.flush(); return;
                }
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("SUB ") {
            let p: Vec<&str> = rest.split_whitespace().collect();
            if let [subj, sid_s] = p.as_slice() {
                if let Ok(sid) = sid_s.parse::<u64>() { subs.insert(sid, (*subj).to_string()); }
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("UNSUB ") {
            let p: Vec<&str> = rest.split_whitespace().collect();
            if p.len() == 1 {
                if let Ok(sid) = p[0].parse::<u64>() { subs.remove(&sid); }
            }
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("PUB ") {
            let p: Vec<&str> = rest.split_whitespace().collect();
            let (subj, reply, len) = match p.as_slice() {
                [s, l] => (*s, None, l.parse::<usize>().unwrap_or(0)),
                [s, r, l] => (*s, Some(*r), l.parse::<usize>().unwrap_or(0)),
                _ => return,
            };
            let mut body = vec![0u8; len + 2];
            if io.read_exact(&mut body).is_err() { return; }
            let payload = &body[..len];
            if !ping_sent && state.lock().unwrap().inject_server_ping && subj.starts_with("$JS.API.") {
                ping_sent = true;
                let _ = io.write_all(b"PING\r\n"); let _ = io.flush();
            }
            handle_mock_pub(io, state, &subs, subj, reply, None, payload);
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("HPUB ") {
            let p: Vec<&str> = rest.split_whitespace().collect();
            let (subj, reply, hl, tl) = match p.as_slice() {
                [s, h, t] => (*s, None, h.parse::<usize>().unwrap_or(0), t.parse::<usize>().unwrap_or(0)),
                [s, r, h, t] => (*s, Some(*r), h.parse::<usize>().unwrap_or(0), t.parse::<usize>().unwrap_or(0)),
                _ => return,
            };
            let mut body = vec![0u8; tl + 2];
            if io.read_exact(&mut body).is_err() { return; }
            let hdr_str = String::from_utf8_lossy(&body[..hl]).into_owned();
            let payload = &body[hl..tl];
            let msg_id = hdr_str.lines().find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim().eq_ignore_ascii_case("Nats-Msg-Id").then(|| v.trim().to_string())
            });
            handle_mock_pub(io, state, &subs, subj, reply, msg_id.as_deref(), payload);
        }
    }
}

fn find_sid(subs: &HashMap<u64, String>, target: &str) -> Option<u64> {
    subs.iter().find_map(|(&sid, s)| (s == target).then_some(sid))
}

fn send_msg<W: Write>(io: &mut W, subj: &str, sid: u64, reply: Option<&str>, payload: &[u8]) {
    let head = match reply {
        Some(r) => format!("MSG {subj} {sid} {r} {}\r\n", payload.len()),
        None => format!("MSG {subj} {sid} {}\r\n", payload.len()),
    };
    let _ = io.write_all(head.as_bytes());
    let _ = io.write_all(payload);
    let _ = io.write_all(b"\r\n");
    let _ = io.flush();
}

fn send_status_hmsg<W: Write>(io: &mut W, subj: &str, sid: u64, code: u16, desc: &str) {
    let hdr = format!("NATS/1.0 {code} {desc}\r\n\r\n");
    let line = format!("HMSG {subj} {sid} {} {}\r\n{hdr}\r\n", hdr.len(), hdr.len());
    let _ = io.write_all(line.as_bytes());
    let _ = io.flush();
}

fn handle_mock_pub<W: Write>(
    io: &mut W, state: &Arc<Mutex<MockNatsState>>, subs: &HashMap<u64, String>,
    subj: &str, reply: Option<&str>, msg_id: Option<&str>, payload: &[u8],
) {
    if subj.starts_with("$JS.ACK.") {
        let mut g = state.lock().unwrap();
        if payload == b"+ACK" {
            g.acks_received.push(subj.to_string());
            if let Some(meta) = parse_js_ack_reply(subj) {
                let parts: Vec<&str> = subj.split('.').collect();
                if parts.len() >= 4 {
                    if let Some(c) = g.consumers.get_mut(&(parts[2].to_string(), parts[3].to_string())) {
                        c.ack_pending.remove(&meta.stream_seq);
                        c.acked.insert(meta.stream_seq);
                        c.ack_floor = c.compute_ack_floor();
                    }
                }
            }
        } else if payload == b"-NAK" {
            g.naks_received.push(subj.to_string());
            if let Some(meta) = parse_js_ack_reply(subj) {
                let parts: Vec<&str> = subj.split('.').collect();
                if parts.len() >= 4 {
                    if let Some(c) = g.consumers.get_mut(&(parts[2].to_string(), parts[3].to_string())) {
                        c.next_seq = c.next_seq.min(meta.stream_seq);
                    }
                }
            }
        }
        return;
    }

    let Some(rep_subj) = reply else { return };
    let Some(sid) = find_sid(subs, rep_subj) else { return };

    if let Some(stream) = subj.strip_prefix("$JS.API.STREAM.INFO.") {
        let g = state.lock().unwrap();
        let body = match g.streams.get(stream) {
            Some((subjs, msgs, _)) => {
                let first = msgs.first().map_or(0, |m| m.seq);
                let last = msgs.last().map_or(0, |m| m.seq);
                serde_json::json!({
                    "config": { "name": stream, "subjects": subjs },
                    "state": { "messages": msgs.len(), "bytes": 0, "first_seq": first, "last_seq": last, "consumer_count": g.consumers.len() }
                })
            }
            None => serde_json::json!({ "error": { "code": 404, "err_code": 10059, "description": "stream not found" } }),
        };
        send_msg(io, rep_subj, sid, None, body.to_string().as_bytes());
        return;
    }

    if let Some(rest) = subj.strip_prefix("$JS.API.CONSUMER.INFO.") {
        let Some((stream, durable)) = rest.split_once('.') else { return };
        let g = state.lock().unwrap();
        let body = match g.consumers.get(&(stream.to_string(), durable.to_string())) {
            Some(c) => serde_json::json!({
                "stream_name": c.stream, "name": c.durable,
                "config": {
                    "durable_name": c.durable, "ack_policy": c.ack_policy,
                    "deliver_subject": c.deliver_subject, "filter_subject": c.filter_subject,
                },
                "delivered": { "stream_seq": c.delivered_max },
                "ack_floor": { "stream_seq": c.compute_ack_floor() },
                "num_pending": 0
            }),
            None => serde_json::json!({ "error": { "code": 404, "err_code": 10014, "description": "consumer not found" } }),
        };
        send_msg(io, rep_subj, sid, None, body.to_string().as_bytes());
        return;
    }

    if let Some(rest) = subj.strip_prefix("$JS.API.CONSUMER.DELETE.") {
        if let Some((stream, cname)) = rest.split_once('.') {
            let mut g = state.lock().unwrap();
            g.consumers.remove(&(stream.to_string(), cname.to_string()));
            g.deleted_consumers.push(cname.to_string());
        }
        send_msg(io, rep_subj, sid, None, br#"{"success":true}"#);
        return;
    }

    if let Some(rest) = subj.strip_prefix("$JS.API.CONSUMER.CREATE.") {
        let req: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
        let opt_start = req.pointer("/config/opt_start_seq").and_then(|v| v.as_u64()).unwrap_or(0);
        let filter = req.pointer("/config/filter_subject").and_then(|v| v.as_str()).unwrap_or(">").to_string();
        let ack_policy = req.pointer("/config/ack_policy").and_then(|v| v.as_str()).unwrap_or("explicit").to_string();
        let mut g = state.lock().unwrap();
        let (stream, cname, durable) = match rest.split_once('.') {
            Some((s, d)) => (s.to_string(), d.to_string(), d.to_string()),
            None => {
                g.ephemeral_consumers_created += 1;
                let en = format!("ephem_{}", g.ephemeral_consumers_created);
                (rest.to_string(), en, String::new())
            }
        };
        let start = opt_start.max(1);
        g.consumers.insert((stream.clone(), cname.clone()), MockConsumer {
            stream: stream.clone(), durable: durable.clone(), ack_policy: ack_policy.clone(),
            deliver_subject: None, filter_subject: filter.clone(), opt_start_seq: opt_start,
            next_seq: start, ack_floor: start.saturating_sub(1),
            delivered_max: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
        });
        let body = serde_json::json!({
            "stream_name": stream, "name": cname,
            "config": { "durable_name": durable, "ack_policy": ack_policy, "filter_subject": filter },
            "delivered": { "stream_seq": 0 }, "ack_floor": { "stream_seq": 0 }, "num_pending": 0
        });
        send_msg(io, rep_subj, sid, None, body.to_string().as_bytes());
        return;
    }

    if let Some(rest) = subj.strip_prefix("$JS.API.CONSUMER.MSG.NEXT.") {
        let Some((stream, durable)) = rest.split_once('.') else { return };
        let req: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
        let batch = req.get("batch").and_then(|v| v.as_u64()).unwrap_or(1) as usize;
        let no_wait = req.get("no_wait").and_then(|v| v.as_bool()).unwrap_or(false);
        let custom_opt = {
            let mut g = state.lock().unwrap();
            if !g.custom_pull_batches.is_empty() { Some(g.custom_pull_batches.remove(0)) } else { None }
        };
        if let Some(custom_items) = custom_opt {
            {
                let mut g = state.lock().unwrap();
                if let Some(c) = g.consumers.get_mut(&(stream.to_string(), durable.to_string())) {
                    if c.ack_policy == "explicit" {
                        for &(seq, _) in &custom_items {
                            c.delivered_max = c.delivered_max.max(seq);
                            if !c.acked.contains(&seq) { c.ack_pending.insert(seq); }
                        }
                    }
                }
            }
            let n = custom_items.len();
            for (seq, pl) in custom_items {
                let ts_ns = 1_700_000_000_000_000_000i64 + (seq as i64) * 1_000_000_000;
                let ack_rep = format!("$JS.ACK.{stream}.{durable}.1.{seq}.{seq}.{ts_ns}.0");
                send_msg(io, rep_subj, sid, Some(&ack_rep), &pl);
            }
            if n < batch {
                if no_wait { send_status_hmsg(io, rep_subj, sid, 404, "No Messages"); }
                else { send_status_hmsg(io, rep_subj, sid, 408, "Request Timeout"); }
            }
            return;
        }
        let to_send: Vec<(StoredMsg, u64)> = {
            let mut g = state.lock().unwrap();
            let msgs_clone = g.streams.get(stream).map(|(_, m, _)| m.clone()).unwrap_or_default();
            let Some(c) = g.consumers.get_mut(&(stream.to_string(), durable.to_string())) else {
                send_status_hmsg(io, rep_subj, sid, 404, "Consumer Not Found");
                return;
            };
            let mut batch_out = Vec::new();
            for m in msgs_clone {
                if m.seq >= c.next_seq && batch_out.len() < batch {
                    c.next_seq = m.seq + 1;
                    if c.ack_policy == "explicit" {
                        c.delivered_max = c.delivered_max.max(m.seq);
                        if !c.acked.contains(&m.seq) { c.ack_pending.insert(m.seq); }
                    }
                    batch_out.push((m, 0));
                }
            }
            batch_out
        };
        let n = to_send.len();
        for (m, pending) in to_send {
            let ack_rep = format!("$JS.ACK.{stream}.{durable}.1.{}.{}.{}.{pending}", m.seq, m.seq, m.ts_ns);
            send_msg(io, rep_subj, sid, Some(&ack_rep), &m.payload);
        }
        if n < batch {
            if no_wait { send_status_hmsg(io, rep_subj, sid, 404, "No Messages"); }
            else { send_status_hmsg(io, rep_subj, sid, 408, "Request Timeout"); }
        }
        return;
    }

    // Stream publish -> JetStream PubAck with Nats-Msg-Id dedup
    let mut g = state.lock().unwrap();
    g.pub_reply_inboxes.push(rep_subj.to_string());
    if g.fail_first_pub_timeout {
        g.fail_first_pub_timeout = false;
        return; // simulate lost PubAck -> client timeout
    }
    if let Some(mid) = msg_id { g.published_msg_ids.push(mid.to_string()); }
    let matched_stream = g.streams.iter().find_map(|(name, (subjs, _, _))| {
        subjs.iter().any(|pat| pat == subj || pat == ">" || pat.strip_suffix(".>").is_some_and(|p| subj.starts_with(p)))
            .then(|| name.clone())
    });
    let Some(sname) = matched_stream else {
        send_status_hmsg(io, rep_subj, sid, 503, "No Responders");
        return;
    };
    let (_, msgs, dedup) = g.streams.get_mut(&sname).unwrap();
    if let Some(mid) = msg_id {
        if let Some(&orig_seq) = dedup.get(mid) {
            let ack = serde_json::json!({ "stream": sname, "seq": orig_seq, "duplicate": true });
            send_msg(io, rep_subj, sid, None, ack.to_string().as_bytes());
            return;
        }
    }
    let seq = (msgs.len() as u64) + 1;
    msgs.push(StoredMsg {
        seq, subject: subj.to_string(), payload: payload.to_vec(),
        ts_ns: 1_700_000_000_000_000_000 + (seq as i64) * 1_000_000_000,
    });
    if let Some(mid) = msg_id { dedup.insert(mid.to_string(), seq); }
    let ack = serde_json::json!({ "stream": sname, "seq": seq, "duplicate": false });
    send_msg(io, rep_subj, sid, None, ack.to_string().as_bytes());
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if pred() { return true; }
        thread::sleep(Duration::from_millis(2));
    }
    pred()
}

fn ephem_secret(tag: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("ephem_{tag}_{}_{}", std::process::id(), ns)
}

fn make_self_signed(dir: &ScopedTempDir, name: &str, sans: &[&str]) -> (Arc<ServerConfig>, PathBuf) {
    let cert = rcgen::generate_simple_self_signed(sans.iter().map(|s| (*s).to_string()).collect::<Vec<_>>()).unwrap();
    let ca_path = dir.join(format!("{name}.pem"));
    std::fs::write(&ca_path, cert.cert.pem().as_bytes()).unwrap();
    let cfg = Arc::new(
        ServerConfig::builder_with_provider(ring_crypto_provider())
            .with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(cert.cert.der().to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der())),
            ).unwrap(),
    );
    (cfg, ca_path)
}

fn order_columns() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec { name: "id".into(), data_type: "i64".into(), nullable: false },
        ColumnSpec { name: "item".into(), data_type: "utf8".into(), nullable: true },
    ]
}

fn order_batch(ids: &[i64], items: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("item", DataType::Utf8View, true),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringViewArray::from(items.to_vec())),
    ]).unwrap()
}

fn src_cfg(addr: &str, stream: &str, subj: &str, durable: &str) -> NatsSourceConfig {
    NatsSourceConfig {
        servers: vec![addr.to_string()], stream: stream.into(), subject: subj.into(),
        durable_consumer: durable.into(), auth_mode: NatsAuthMode::None,
        user: None, password: None, token: None,
        format: StreamFormatConfig::Jsonl { columns: order_columns() },
        namespace: "nats".into(), table: None, pk_columns: vec!["id".into()],
        batch_size: 16, ack_wait_ms: 30_000, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    }
}

fn sink_cfg(addr: &str, stream: Option<&str>, subj: &str) -> NatsSinkConfig {
    NatsSinkConfig {
        servers: vec![addr.to_string()], stream: stream.map(str::to_string), subject: subj.into(),
        auth_mode: NatsAuthMode::None, user: None, password: None, token: None,
        format: StreamFormatConfig::Jsonl { columns: order_columns() },
        key_columns: vec!["id".into()], drop_column_policy: Default::default(),
        require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn wire_handshake_auth_ping_pong_and_multi_server_failover() {
    let (h, p, tls) = parse_nats_server_addr("tls://[::1]:4333/").unwrap();
    assert_eq!((h.as_str(), p, tls), ("::1", 4333, true));
    assert_eq!(parse_nats_server_addr("nats://broker.local").unwrap(), ("broker.local".into(), 4222, false));

    // ACK reply parsing: v1 9-token, v2 12-token domain, and minimal 6-token
    let m1 = parse_js_ack_reply("$JS.ACK.ORDERS.c1.1.42.40.1700000001000000000.5").unwrap();
    assert_eq!((m1.stream_seq, m1.consumer_seq, m1.timestamp_ms, m1.num_pending), (42, 40, 1_700_000_001_000, 5));
    let m2 = parse_js_ack_reply("$JS.ACK.prod.acc123.ORDERS.c1.2.99.98.1700000002000000000.0.tok").unwrap();
    assert_eq!((m2.delivered, m2.stream_seq, m2.timestamp_ms), (2, 99, 1_700_000_002_000));
    let m3 = parse_js_ack_reply("$JS.ACK.ORDERS.c1.1.7").unwrap();
    assert_eq!(m3.stream_seq, 7);

    // Dead server first + live server second + user_pass auth + server-initiated PING
    let dead_l = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_l.local_addr().unwrap().to_string();
    drop(dead_l);

    let pass = ephem_secret("pw");
    let mut st = MockNatsState::new_js();
    st.auth_user_pass = Some(("svc_dr".into(), pass.clone()));
    st.inject_server_ping = true;
    st.add_stream("ORDERS", &["orders.>"]);
    let srv = MockNatsServer::start(st, None);

    let opts = NatsConnectOptions {
        servers: vec![dead_addr, format!("nats://{}", srv.addr)],
        auth_mode: NatsAuthMode::UserPass, user: Some("svc_dr".into()), password: Some(pass.clone()),
        token: None, connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2),
        tls: None, client_name: "test-failover".into(),
    };
    let mut js = JetStreamClient::connect(&opts).expect("failover + user_pass connect");
    js.ping().expect("explicit PING/PONG");
    let si = js.stream_info("ORDERS").expect("stream_info across server PING");
    assert_eq!(si.name, "ORDERS");

    assert!(
        wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().pongs_received >= 1),
        "client must auto-reply PONG to server PING"
    );
    let g = srv.state.lock().unwrap();
    let c0 = g.connects.first().expect("CONNECT captured");
    assert_eq!(c0["headers"], true);
    assert_eq!(c0["no_responders"], true);
    assert_eq!(c0["verbose"], false);
    assert_eq!(c0["user"], "svc_dr");
    assert_eq!(c0["pass"], pass);

    // Wrong token must fail with Protocol error
    let tok_ok = ephem_secret("tok");
    let mut st2 = MockNatsState::new_js();
    st2.auth_token = Some(tok_ok.clone());
    let srv2 = MockNatsServer::start(st2, None);
    let mut bad_opts = NatsConnectOptions {
        servers: vec![srv2.addr.clone()], auth_mode: NatsAuthMode::Token,
        user: None, password: None, token: Some("wrong_tok".into()),
        connect_timeout: Duration::from_secs(2), io_timeout: Duration::from_secs(2),
        tls: None, client_name: "bad-tok".into(),
    };
    let err = NatsWireConn::connect(&bad_opts).err().expect("wrong token rejected");
    assert!(matches!(err, ConnectorError::Protocol(_)));
    bad_opts.token = Some(tok_ok);
    NatsWireConn::connect(&bad_opts).expect("valid token accepted");
}

#[test]
fn starttls_upgrade_custom_ca_pass_untrusted_fail_and_disable_reject() {
    let dir = ScopedTempDir::new("wave_b_nats_tls");
    let (srv_cfg, ca_ok) = make_self_signed(&dir, "ca_ok", &["localhost"]);
    let (_wrong_cfg, ca_wrong) = make_self_signed(&dir, "ca_wrong", &["other.local"]);

    let mut st = MockNatsState::new_js();
    st.add_stream("TLS_ORDERS", &["tls.>"]);
    let srv = MockNatsServer::start(st, Some(srv_cfg));
    let port = srv.addr.rsplit_once(':').unwrap().1;
    let localhost_addr = format!("127.0.0.1:{port}");

    // 1. Valid custom CA + SNI VerifyFull STARTTLS upgrade succeeds + JetStream publish works
    let mut cfg = sink_cfg(&localhost_addr, Some("TLS_ORDERS"), "tls.events");
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull, ca_cert_path: Some(ca_ok),
        client_cert_path: None, client_key_path: None, server_name: Some("localhost".into()),
    });
    let mut js = JetStreamClient::connect(&NatsConnectOptions::from_sink(&cfg)).expect("STARTTLS VerifyFull");
    assert!(js.is_tls());
    let rep = js.publish_batch("tls.events", &[("tls-1:0", br#"{"id":1,"item":"enc"}"#)]).expect("TLS HPUB");
    assert_eq!((rep.total_acked, rep.duplicate_count, rep.max_seq), (1, 0, 1));

    // 2. Wrong CA fails closed
    cfg.tls.as_mut().unwrap().ca_cert_path = Some(ca_wrong);
    assert!(JetStreamClient::connect(&NatsConnectOptions::from_sink(&cfg)).is_err());

    // 3. tls.mode = disable fails closed against server tls_required=true
    cfg.tls = Some(TlsConfigSpec { mode: TlsModeSpec::Disable, ..Default::default() });
    let err = JetStreamClient::connect(&NatsConnectOptions::from_sink(&cfg)).err().expect("disable rejected");
    assert!(matches!(err, ConnectorError::PreflightRejected(_)));
}

#[test]
fn sink_pipelined_hpub_nats_msg_id_dedup_multichunk_and_cdc_ordered_op() {
    let mut st = MockNatsState::new_js();
    st.add_stream("ORDERS", &["orders.>"]);
    let srv = MockNatsServer::start(st, None);

    let cfg = sink_cfg(&srv.addr, Some("ORDERS"), "orders.v1");
    let tid = TableId::new("nats", "orders.v1");
    let mut sink = NatsJetStreamSink::from_config(&cfg, &tid, &["id".into()], 1).expect("open sink");
    assert_eq!(SinkSchemaAdmin::capabilities(&sink).commit_guarantee, CommitGuarantee::IdempotentReplay);

    let b = order_batch(&[10, 20, 30], &["a", "b", "c"]);
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: b.schema(), pk_columns: vec!["id".into()] }).unwrap();
    assert!(sink.inspect_table(&tid).unwrap().is_some());

    // First commit: 3 fresh rows
    sink.begin_epoch("deltaring_p1_t1_e7", 7, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&b)).unwrap(), 3);
    let tok = sink.prepare_epoch("deltaring_p1_t1_e7", 7).unwrap();
    let r1 = sink.commit_epoch(&tok).unwrap();
    assert_eq!(r1.sink_kind, "nats");
    assert_eq!(r1.epoch_or_version, 7);
    assert_eq!(r1.physical_rows_written, 3);
    assert!(!r1.skipped_duplicate);

    // Replay same txn_label on a FRESH sink -> JetStream returns duplicate: true -> idempotent OK!
    let mut sink2 = NatsJetStreamSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    sink2.begin_epoch("deltaring_p1_t1_e7", 7, WriteMode::Append).unwrap();
    sink2.write_op(SinkWriteOp::Append(&b)).unwrap();
    let tok2 = sink2.prepare_epoch("deltaring_p1_t1_e7", 7).unwrap();
    let r2 = sink2.commit_epoch(&tok2).unwrap();
    assert!(r2.skipped_duplicate);
    assert_eq!(r2.physical_rows_written, 0);

    // Abort must discard prepared frames without publishing
    sink2.begin_epoch("deltaring_p1_t1_e8", 8, WriteMode::Append).unwrap();
    sink2.write_op(SinkWriteOp::Append(&b)).unwrap();
    let tok_ab = sink2.prepare_epoch("deltaring_p1_t1_e8", 8).unwrap();
    sink2.abort_by_label("deltaring_p1_t1_e8", Some(&tok_ab)).unwrap();

    // Multi-chunk pipelined batch (> 256 rows -> 300 rows across 2 pipelined chunks)
    let ids: Vec<i64> = (100..400).collect();
    let items: Vec<&str> = (0..300).map(|_| "bulk").collect();
    let big = order_batch(&ids, &items);
    sink.begin_epoch("deltaring_p1_t1_e9", 9, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&big)).unwrap(), 300);
    let tok_big = sink.prepare_epoch("deltaring_p1_t1_e9", 9).unwrap();
    let r_big = sink.commit_epoch(&tok_big).unwrap();
    assert_eq!(r_big.physical_rows_written, 300);
    assert!(!r_big.skipped_duplicate);

    {
        let g = srv.state.lock().unwrap();
        assert_eq!(g.streams["ORDERS"].1.len(), 303, "3 + 0 (dedup) + 0 (abort) + 300");
        assert_eq!(g.streams["ORDERS"].1[0].subject, "orders.v1");
        assert!(g.published_msg_ids.contains(&"deltaring_p1_t1_e7:7:0".to_string()));
        assert!(g.published_msg_ids.contains(&"deltaring_p1_t1_e7:7:2".to_string()));
        assert!(g.published_msg_ids.contains(&"deltaring_p1_t1_e9:9:299".to_string()));
    }

    // OrderedChangelog (__op) with CdcJson sink
    let mut cdc_sink_cfg = sink_cfg(&srv.addr, Some("ORDERS"), "orders.cdc");
    cdc_sink_cfg.format = StreamFormatConfig::CdcJson {
        op_field: "op".into(), before_field: "before".into(), after_field: "after".into(),
        ts_field: "ts_ms".into(), columns: order_columns(),
    };
    let mut cdc_sink = NatsJetStreamSink::from_config(&cdc_sink_cfg, &tid, &["id".into()], 1).unwrap();
    assert!(SinkSchemaAdmin::capabilities(&cdc_sink).accepts_ordered_op_stream);
    let op_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("item", DataType::Utf8View, true),
        Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
    ]));
    let op_rb = RecordBatch::try_new(op_schema, vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["ins", "del"])),
        Arc::new(UInt8Array::from(vec![0u8, 1u8])),
    ]).unwrap();
    let cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 2), op_rb, None, None).unwrap(),
    );
    cdc_sink.begin_epoch("cdc_e1", 1, WriteMode::Append).unwrap();
    cdc_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
    let tok_c = cdc_sink.prepare_epoch("cdc_e1", 1).unwrap();
    let rc = cdc_sink.commit_epoch(&tok_c).unwrap();
    assert_eq!(rc.physical_rows_written, 2);
    let g = srv.state.lock().unwrap();
    let tail = &g.streams["ORDERS"].1[303..];
    assert!(std::str::from_utf8(&tail[0].payload).unwrap().contains("\"op\":\"c\""));
    assert!(std::str::from_utf8(&tail[1].payload).unwrap().contains("\"op\":\"d\""));
}

#[test]
fn source_snapshot_incremental_pull_dlq_isolation_and_ack() {
    let mut st = MockNatsState::new_js();
    st.add_stream("ORDERS", &["orders.>"]);
    st.seed_msg("ORDERS", "orders.v1", br#"{"id":1,"item":"one"}"#);
    st.seed_msg("ORDERS", "orders.v1", br#"{"id":2,"item":"two"}"#);
    st.seed_msg("ORDERS", "orders.v1", b"{corrupt_json_row!!!"); // seq 3 -> 1-bit dlq_mask
    st.seed_msg("ORDERS", "orders.v1", br#"{"id":4,"item":"four"}"#);
    st.seed_msg("ORDERS", "orders.v1", br#"{"id":5,"item":"five"}"#);
    let srv = MockNatsServer::start(st, None);

    let cfg = src_cfg(&srv.addr, "ORDERS", "orders.v1", "snap_c1");
    let mut src = NatsJetStreamSource::from_config(&cfg, 1).expect("open source");
    let tables = src.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tables, vec![TableId::new("nats", "ORDERS")]);
    let spec = src.table_spec(&tables[0]).unwrap();

    // Enumerate 2 bounded splits (target_rows=3 -> [1..=3], [4..=5])
    let (sp1, cur1) = src.next_split(&spec, None, 3).unwrap().expect("split 1");
    let (sp2, cur2) = src.next_split(&spec, Some(&cur1), 3).unwrap().expect("split 2");
    assert!(src.next_split(&spec, Some(&cur2), 3).unwrap().is_none());

    let b1: Vec<DeltaBatch> = src.read_split(&spec, &sp1).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b1.len(), 1);
    assert_eq!(b1[0].num_rows(), 3);
    assert_eq!(b1[0].dlq_count(), 1, "corrupt seq 3 isolated via 1-bit dlq_mask");
    assert!(b1[0].is_row_valid(0) && b1[0].is_row_valid(1) && !b1[0].is_row_valid(2));
    assert_eq!(b1[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(1), 2);

    let b2: Vec<DeltaBatch> = src.read_split(&spec, &sp2).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b2[0].num_rows(), 2);
    assert_eq!(b2[0].dlq_count(), 0);
    // SplitReader uses ephemeral ack_policy="none" consumers (zero premature +ACK before sink commit!)
    // and re-reading sp1 replays the exact same 3 rows without data loss!
    let b1_replay: Vec<DeltaBatch> = src.read_split(&spec, &sp1).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b1_replay[0].num_rows(), 3);
    assert_eq!(b1_replay[0].dlq_count(), 1);
    {
        let g = srv.state.lock().unwrap();
        assert_eq!(g.acks_received.len(), 0, "SplitReader must NEVER prematurely +ACK durable consumer");
        assert_eq!(g.ephemeral_consumers_created, 3);
        assert_eq!(g.deleted_consumers.len(), 3);
    }

    // Incremental pull: seed seq 6, 7 and resume strictly after seq 5
    let hw_prev = NatsJetStreamCursor::new("ORDERS", 5).to_opaque().unwrap();
    {
        let mut g = srv.state.lock().unwrap();
        g.seed_msg("ORDERS", "orders.v1", br#"{"id":6,"item":"six"}"#);
        g.seed_msg("ORDERS", "orders.v1", br#"{"id":7,"item":"seven"}"#);
    }
    src.configure_incremental_from(&spec.id, Some(&hw_prev)).unwrap();
    let hw_now = src.incremental_high_water(&spec.id).unwrap().expect("high water");
    assert_eq!(NatsJetStreamCursor::from_opaque(&hw_now, "ORDERS").unwrap().last_stream_seq, 7);
    let (sp3, cur3) = src.next_split(&spec, None, 10).unwrap().expect("incremental split");
    assert!(src.next_split(&spec, Some(&cur3), 10).unwrap().is_none());
    let b3: Vec<DeltaBatch> = src.read_split(&spec, &sp3).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(b3[0].num_rows(), 2);
    let ids = b3[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ids.value(0), ids.value(1)), (6, 7));
}

#[test]
fn cdc_stream_deferred_ack_408_idle_dlq_and_cursor_resume() {
    let mut st = MockNatsState::new_js();
    st.add_stream("EVENTS", &["events.>"]);
    st.seed_msg("EVENTS", "events.live", br#"{"id":101,"item":"ok1"}"#);
    st.seed_msg("EVENTS", "events.live", br#"{"id":"not_an_int","item":"bad"}"#); // seq 2 -> DLQ
    st.seed_msg("EVENTS", "events.live", br#"{"id":103,"item":"ok3"}"#);
    let srv = MockNatsServer::start(st, None);

    let cfg = src_cfg(&srv.addr, "EVENTS", "events.live", "cdc_c1");
    let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(50)).unwrap();

    // Fence cursor reports live stream last_seq=3
    let fence = cdc.fence_cursor().unwrap();
    assert_eq!(NatsJetStreamCursor::from_opaque(fence.cursor(), "EVENTS").unwrap().last_stream_seq, 3);

    // Drain Begin -> Data -> Commit for first batch (seq 1..=3)
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let data_ev = cdc.next_event().unwrap().expect("Data event");
    let commit_ev = cdc.next_event().unwrap().expect("Commit event");
    let commit_cursor: OpaqueCursor = match commit_ev {
        CdcEvent::Commit { cursor, .. } => cursor,
        other => panic!("expected Commit, got {other:?}"),
    };
    match data_ev {
        CdcEvent::Data { batch, .. } => {
            assert_eq!(batch.batch.num_rows(), 3);
            assert_eq!(batch.batch.dlq_count(), 1, "bad int row isolated via 1-bit dlq_mask");
            assert!(batch.batch.is_row_valid(0) && !batch.batch.is_row_valid(1) && batch.batch.is_row_valid(2));
        }
        other => panic!("expected Data, got {other:?}"),
    }
    let parsed_cur = NatsJetStreamCursor::from_opaque(&commit_cursor, "EVENTS").unwrap();
    assert_eq!(
        parsed_cur,
        NatsJetStreamCursor::new("EVENTS", 3).with_safe_resume_seq(3).with_commit_xid(1)
    );

    // Strictly ZERO +ACKs before ack_cursor!
    assert_eq!(srv.state.lock().unwrap().acks_received.len(), 0);
    cdc.ack_cursor(&commit_cursor).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 3),
        "expected 3 +ACKs after ack_cursor"
    );

    // Idle poll receives HMSG 408 Request Timeout -> Ok(None) cleanly
    assert!(cdc.next_event().unwrap().is_none());

    // Resume on a brand-new durable consumer using OpaqueCursor(seq=3) -> opt_start_seq=4
    {
        let mut g = srv.state.lock().unwrap();
        g.seed_msg("EVENTS", "events.live", br#"{"id":104,"item":"ok4"}"#);
        g.seed_msg("EVENTS", "events.live", br#"{"id":105,"item":"ok5"}"#);
    }
    let mut cfg_resume = src_cfg(&srv.addr, "EVENTS", "events.live", "cdc_c2_resumed");
    cfg_resume.batch_size = 10;
    let mut cdc2 = NatsJetStreamSource::open_cdc_stream(
        &cfg_resume, 1, &[], Some(&commit_cursor), Duration::from_millis(50),
    ).unwrap();
    assert_eq!(srv.state.lock().unwrap().consumers[&("EVENTS".into(), "cdc_c2_resumed".into())].opt_start_seq, 4);
    assert!(matches!(cdc2.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    match cdc2.next_event().unwrap() {
        Some(CdcEvent::Data { batch, cursor, .. }) => {
            assert_eq!(batch.batch.num_rows(), 2);
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!((ids.value(0), ids.value(1)), (104, 105));
            assert_eq!(NatsJetStreamCursor::from_opaque(&cursor, "EVENTS").unwrap().last_stream_seq, 5);
        }
        other => panic!("expected resumed Data, got {other:?}"),
    }
}

#[test]
fn doctor_live_checks_pass_fail_modes_and_secret_scrubbing() {
    let dir = ScopedTempDir::new("wave_b_nats_doc");
    let tok = ephem_secret("nats_doc_tok");

    let mut st = MockNatsState::new_js();
    st.auth_token = Some(tok.clone());
    st.echo_secret_on_auth_err = true;
    st.add_stream("ORDERS", &["orders.>"]);
    st.consumers.insert(("ORDERS".into(), "pull_ok".into()), MockConsumer {
        stream: "ORDERS".into(), durable: "pull_ok".into(), ack_policy: "explicit".into(),
        deliver_subject: None, filter_subject: "orders.v1".into(), opt_start_seq: 0, next_seq: 1, ack_floor: 0,
        delivered_max: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    st.consumers.insert(("ORDERS".into(), "push_bad".into()), MockConsumer {
        stream: "ORDERS".into(), durable: "push_bad".into(), ack_policy: "explicit".into(),
        deliver_subject: Some("push.inbox".into()), filter_subject: "orders.v1".into(), opt_start_seq: 0, next_seq: 1, ack_floor: 0,
        delivered_max: 0, ack_pending: BTreeSet::new(), acked: BTreeSet::new(),
    });
    let srv = MockNatsServer::start(st, None);

    // 1. Full end-to-end run_doctor_checks on JobSpec (source.nats -> sink.nats)
    let mut s_cfg = src_cfg(&srv.addr, "ORDERS", "orders.v1", "pull_ok");
    s_cfg.auth_mode = NatsAuthMode::Token;
    s_cfg.token = Some(RedactedString::new(tok.clone()));
    let mut k_cfg = sink_cfg(&srv.addr, Some("ORDERS"), "orders.out");
    k_cfg.auth_mode = NatsAuthMode::Token;
    k_cfg.token = Some(RedactedString::new(tok.clone()));

    let spec = JobSpec {
        version: 1, name: "nats_doc_e2e".into(), pipeline_id: Some(7),
        read_mode: JobReadMode::FullSnapshot, write_mode: JobWriteMode("append".into()),
        source: SourceConfig::Nats(s_cfg.clone()), sink: SinkConfig::Nats(k_cfg.clone()),
        tables: Default::default(), transform: None,
        state: StateConfig {
            checkpoint_dir: dir.join("ckpt"),
            dlq_dir: None,
            max_dlq_bytes: 16 * 1024 * 1024,
            checkpoint_interval_ms: 1_000,
            poll_interval_ms: 100,
            retention: Default::default(),
            checkpoint_mirror: None,
        },
        limits: Default::default(), observability: Default::default(),
        reconcile: Default::default(), compact: None,
    };
    let report = run_doctor_checks(&spec);
    assert!(report.healthy, "expected healthy NATS doctor report, got: {:?}", report.checks);
    assert!(report.checks.iter().any(|c| c.name == "source.nats.connect" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| c.name == "source.nats.stream" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| c.name == "source.nats.consumer" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| c.name == "sink.nats.connect" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| c.name == "sink.nats.stream" && c.status == DoctorStatus::Pass));

    // 2. Push consumer fails doctor with actionable fix; missing consumer warns
    let scrub_noop = |m: String| m;
    let mut push_cfg = s_cfg.clone();
    push_cfg.durable_consumer = "push_bad".into();
    let mut push_checks = Vec::new();
    check_nats_source(&push_cfg, &mut push_checks, &scrub_noop);
    assert!(push_checks.iter().any(|c| c.name == "source.nats.consumer" && c.status == DoctorStatus::Fail));

    let mut miss_cfg = s_cfg.clone();
    miss_cfg.durable_consumer = "not_created_yet".into();
    let mut miss_checks = Vec::new();
    check_nats_source(&miss_cfg, &mut miss_checks, &scrub_noop);
    assert!(miss_checks.iter().any(|c| c.name == "source.nats.consumer" && c.status == DoctorStatus::Warn));

    // 3. Auth error secret scrubbing: echoed token MUST NOT appear in doctor message
    let bad_tok = ephem_secret("leaked_tok");
    let mut bad_cfg = k_cfg.clone();
    bad_cfg.token = Some(RedactedString::new(bad_tok.clone()));
    let mut err_checks = Vec::new();
    let scrub = |m: String| m.replace(&bad_tok, "***");
    check_nats_sink(&bad_cfg, &mut err_checks, &scrub);
    let conn_chk = err_checks.iter().find(|c| c.name == "sink.nats.connect").expect("connect fail");
    assert_eq!(conn_chk.status, DoctorStatus::Fail);
    assert!(!conn_chk.detail.contains(&bad_tok), "secret leaked in doctor detail: {}", conn_chk.detail);

    // 4. JetStream disabled fails doctor cleanly
    let nojs = MockNatsState { jetstream: false, ..Default::default() };
    let srv_nojs = MockNatsServer::start(nojs, None);
    let nojs_cfg = sink_cfg(&srv_nojs.addr, None, "orders.out");
    let mut nojs_checks = Vec::new();
    check_nats_sink(&nojs_cfg, &mut nojs_checks, &scrub_noop);
    assert!(nojs_checks.iter().any(|c| c.name == "sink.nats.jetstream" && c.status == DoctorStatus::Fail));
}

#[test]
fn e2e_nats_source_to_nats_sink_iron_ledger_and_dlq_conservation() {
    let mut st = MockNatsState::new_js();
    st.add_stream("SRC_ORDERS", &["src.orders.>"]);
    st.add_stream("DST_ORDERS", &["dst.orders.>"]);
    st.seed_msg("SRC_ORDERS", "src.orders.v1", br#"{"id":1,"item":"alpha"}"#);
    st.seed_msg("SRC_ORDERS", "src.orders.v1", b"not-valid-json");
    st.seed_msg("SRC_ORDERS", "src.orders.v1", br#"{"id":3,"item":"gamma"}"#);
    st.seed_msg("SRC_ORDERS", "src.orders.v1", br#"{"id":4,"item":"delta"}"#);
    let srv = MockNatsServer::start(st, None);

    let sc = src_cfg(&srv.addr, "SRC_ORDERS", "src.orders.v1", "e2e_c1");
    let kc = sink_cfg(&srv.addr, Some("DST_ORDERS"), "dst.orders.v1");
    let mut source = NatsJetStreamSource::from_config(&sc, 42).unwrap();
    let src_tid = TableId::new("nats", "SRC_ORDERS");
    let dst_tid = TableId::new("nats", "dst.orders.v1");
    let mut sink = NatsJetStreamSink::from_config(&kc, &dst_tid, &["id".into()], 42).unwrap();
    let mut ckpt = MemorySyncCheckpointStore::default();
    let runner_cfg = SyncRunnerConfig {
        pipeline_id: 42,
        table_ord: 1,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Append,
        split_target_rows: 10,
        ..Default::default()
    };
    let report = run_table_snapshot_sync(&mut source, &src_tid, &mut sink, &mut ckpt, None, &runner_cfg)
        .expect("e2e NATS snapshot sync");
    report.iron_ledger.verify_conservation().expect("5-term iron ledger");
    assert_eq!(report.iron_ledger.source_rows, 4);
    assert_eq!(report.iron_ledger.sink_committed_rows, 3);
    assert_eq!(report.iron_ledger.aux_dlq_rows, 1);
    let g = srv.state.lock().unwrap();
    assert_eq!(g.acks_received.len(), 0, "snapshot SplitReader uses ephemeral ack_policy=none");
    assert_eq!(g.streams["DST_ORDERS"].1.len(), 3);
    assert_eq!(g.streams["DST_ORDERS"].1[0].subject, "dst.orders.v1");
}

#[test]
fn cdc_out_of_order_redelivery_preserves_uncommitted_gap_and_sink_iron_ledger_hardening() {
    // 1) CDC out-of-order in-flight batches: resume_seq=50, JetStream delivers [53, 54] (xid=1)
    //    and [51, 52] (xid=2) both before ack_cursor(cur1) -> ack_cursor(cur1) MUST ONLY +ACK 53&54
    //    (never prematurely +ACK 51&52!) and keep committed_watermark at min(seen_in_flight)-1 = 50.
    let mut st = MockNatsState::new_js();
    st.add_stream("OOO", &["ooo.>"]);
    st.custom_pull_batches = vec![
        vec![
            (53, br#"{"id":53,"item":"m53"}"#.to_vec()),
            (54, br#"{"id":54,"item":"m54"}"#.to_vec()),
        ],
        vec![
            (51, br#"{"id":51,"item":"m51"}"#.to_vec()),
            (52, br#"{"id":52,"item":"m52"}"#.to_vec()),
        ],
    ];
    let srv = MockNatsServer::start(st, None);
    let resume_cur = NatsJetStreamCursor::new("OOO", 50).to_opaque().unwrap();
    let cfg = src_cfg(&srv.addr, "OOO", "ooo.v1", "cdc_ooo");
    let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], Some(&resume_cur), Duration::from_millis(50)).unwrap();

    // Pull Batch 1: [53, 54] (xid=1)
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    let _ = cdc.next_event().unwrap();
    let cur1 = match cdc.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit, got {other:?}"),
    };
    assert_eq!(
        NatsJetStreamCursor::from_opaque(&cur1, "OOO").unwrap(),
        NatsJetStreamCursor::new("OOO", 54)
            .with_same_wm_sub_seq(1)
            .with_safe_resume_seq(50)
            .with_commit_xid(1)
    );

    // Pull Batch 2: [51, 52] (xid=2) while Batch 1 is still unacked
    assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    match cdc.next_event().unwrap() {
        Some(CdcEvent::Data { batch, .. }) => {
            assert_eq!(batch.batch.num_rows(), 2);
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!((ids.value(0), ids.value(1)), (51, 52));
        }
        other => panic!("expected Data for redelivered 51..52, got {other:?}"),
    }
    let cur2 = match cdc.next_event().unwrap() {
        Some(CdcEvent::Commit { cursor, .. }) => cursor,
        other => panic!("expected Commit, got {other:?}"),
    };
    assert_eq!(cur1.compare_monotonic(&cur2), Some(std::cmp::Ordering::Less), "xid=2 cursor must strictly follow xid=1");
    assert_eq!(
        NatsJetStreamCursor::from_opaque(&cur2, "OOO").unwrap(),
        NatsJetStreamCursor::new("OOO", 54)
            .with_safe_resume_seq(54)
            .with_commit_xid(2)
    );

    // Acking Batch 1 (xid=1) MUST ONLY +ACK 53&54 and hold committed_watermark at min({51,52})-1 = 50!
    cdc.ack_cursor(&cur1).unwrap();
    assert_eq!(cdc.acked_seq(), 50);
    assert_eq!(cdc.seen_committed_len(), 2);
    assert!(wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 2));
    {
        let g = srv.state.lock().unwrap();
        assert!(g.acks_received.iter().all(|a| !a.contains(".51.") && !a.contains(".52.")),
            "uncommitted xid=2 batch [51,52] must NEVER be prematurely +ACKed: {:?}", g.acks_received);
    }

    // Acking Batch 2 (xid=2) +ACKs 51&52, advances committed_watermark to 54, and prunes seen_committed!
    cdc.ack_cursor(&cur2).unwrap();
    assert_eq!(cdc.acked_seq(), 54);
    assert_eq!(cdc.seen_committed_len(), 0, "seen_committed must be pruned once committed_watermark advances");
    assert!(wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 4));

    // 2) Sink Iron Ledger logical rows for ArrowIpcCodec + empty-chunk token verify + fresh inbox retry + max_payload + redacted Debug
    let mut sst = MockNatsState::new_js();
    sst.add_stream("IPC_S", &["ipc.>"]);
    sst.fail_first_pub_timeout = true;
    let ssrv = MockNatsServer::start(sst, None);

    let mut ipc_cfg = sink_cfg(&ssrv.addr, Some("IPC_S"), "ipc.v1");
    ipc_cfg.io_timeout_ms = 120;
    ipc_cfg.format = StreamFormatConfig::ArrowIpc { columns: order_columns() };
    let tid = TableId::new("nats", "ipc.v1");
    let mut sink = NatsJetStreamSink::from_config(&ipc_cfg, &tid, &["id".into()], 1).unwrap();

    // Empty prepared_chunks still verifies PreparedToken
    sink.begin_epoch("ep_empty", 1, WriteMode::Append).unwrap();
    let _empty_tok = sink.prepare_epoch("ep_empty", 1).unwrap();
    let bad_tok = deltaring_connector::PreparedToken(b"wrong_token:999".to_vec());
    assert!(sink.commit_epoch(&bad_tok).is_err(), "mismatched token must fail even on empty chunks");

    // 5-row ArrowIpc batch encodes as 1 NATS msg; timeout retry allocates fresh reply_inbox; receipt reports 5 logical rows!
    let b5 = order_batch(&[1, 2, 3, 4, 5], &["a", "b", "c", "d", "e"]);
    sink.begin_epoch("ep_ipc", 2, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&b5)).unwrap(), 5);
    let tok5 = sink.prepare_epoch("ep_ipc", 2).unwrap();
    assert!(sink.commit_epoch(&tok5).is_err(), "first attempt times out");
    let rep = sink.commit_epoch(&tok5).expect("retry with fresh inbox succeeds");
    assert_eq!(rep.physical_rows_written, 5, "Iron Ledger must count 5 logical rows, not 1 IPC frame");
    {
        let g = ssrv.state.lock().unwrap();
        assert_eq!(g.pub_reply_inboxes.len(), 2);
        assert_ne!(g.pub_reply_inboxes[0], g.pub_reply_inboxes[1], "retry must regenerate fresh reply_inbox");
    }

    // max_payload check (> 1 MiB mock max_payload fails cleanly in prepare_epoch)
    let huge = "x".repeat(1_200_000);
    let big_b = order_batch(&[1], &[&huge]);
    sink.begin_epoch("ep_big", 3, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&big_b)).unwrap();
    assert!(sink.prepare_epoch("ep_big", 3).is_err(), "payload > max_payload must be rejected");

    // Redacted Debug on NatsConnectOptions
    let opts = NatsConnectOptions {
        servers: vec![ssrv.addr.clone()],
        auth_mode: NatsAuthMode::UserPass,
        user: Some("u1".into()),
        password: Some("super_secret_nats_pw".into()),
        token: Some("super_secret_nats_tok".into()),
        connect_timeout: Duration::from_secs(1),
        io_timeout: Duration::from_secs(1),
        tls: None,
        client_name: "dbg".into(),
    };
    let dbg = format!("{opts:?}");
    assert!(!dbg.contains("super_secret_nats_pw") && !dbg.contains("super_secret_nats_tok"));
}

#[test]
fn cdc_filtered_subject_gaps_commit_xid_prevents_premature_ack_and_bounds_seen_committed() {
    // Stream with permanent filter_subject / retention gaps: seqs 10, 20, 30 (1..9, 11..19, 21..29 absent).
    let mut st = MockNatsState::new_js();
    st.add_stream("MULTI", &["multi.>"]);
    st.custom_pull_batches = vec![
        vec![(10, br#"{"id":10,"item":"a"}"#.to_vec())],
        vec![(20, br#"{"id":20,"item":"b"}"#.to_vec())],
        vec![(30, br#"{"id":30,"item":"c"}"#.to_vec())],
    ];
    let srv = MockNatsServer::start(st, None);
    let cfg = src_cfg(&srv.addr, "MULTI", "multi.a", "cdc_gap");
    let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(50)).unwrap();

    let drain_batch = |c: &mut deltaring_connectors::nats::NatsJetStreamCdcStream| -> OpaqueCursor {
        assert!(matches!(c.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        assert!(matches!(c.next_event().unwrap(), Some(CdcEvent::Data { .. })));
        match c.next_event().unwrap() {
            Some(CdcEvent::Commit { cursor, .. }) => cursor,
            other => panic!("expected Commit, got {other:?}"),
        }
    };
    let cur1 = drain_batch(&mut cdc);
    let cur2 = drain_batch(&mut cdc);
    let cur3 = drain_batch(&mut cdc);
    assert_eq!(NatsJetStreamCursor::from_opaque(&cur1, "MULTI").unwrap().last_stream_seq, 10);
    assert_eq!(NatsJetStreamCursor::from_opaque(&cur2, "MULTI").unwrap().last_stream_seq, 20);
    assert_eq!(NatsJetStreamCursor::from_opaque(&cur3, "MULTI").unwrap().last_stream_seq, 30);
    assert_eq!(srv.state.lock().unwrap().acks_received.len(), 0);

    // Acking batch 1 MUST ONLY +ACK seq 10 (NEVER 20 or 30!), advance committed_watermark to 10,
    // and prune seen_committed to 0.
    cdc.ack_cursor(&cur1).unwrap();
    assert_eq!(cdc.acked_seq(), 10);
    assert_eq!(cdc.seen_committed_len(), 0);
    assert!(wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 1));
    assert!(srv.state.lock().unwrap().acks_received[0].contains(".10."));

    cdc.ack_cursor(&cur2).unwrap();
    assert_eq!(cdc.acked_seq(), 20);
    assert_eq!(cdc.seen_committed_len(), 0);
    assert!(wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 2));

    cdc.ack_cursor(&cur3).unwrap();
    assert_eq!(cdc.acked_seq(), 30);
    assert_eq!(cdc.seen_committed_len(), 0);
    assert!(wait_until(Duration::from_secs(2), || srv.state.lock().unwrap().acks_received.len() == 3));
}

#[test]
fn cdc_fast_crash_restart_clamps_watermark_with_ack_floor_and_preserves_pending_redeliveries() {
    // Repro for Trigger (B): Run 1 commits [1, 2], pulls [3, 4] (unacked on NATS, ack_wait pending),
    // and crashes. Run 2 restarts fast on the SAME durable consumer, pulls & commits [5, 6] while
    // [3, 4] are still server-side ack_pending.
    //  - In Run 2: ack_cursor([5, 6]) MUST query CONSUMER.INFO, see ack_floor=2, and keep
    //    committed_watermark at 2 (NEVER jump to 6!).
    //  - In Run 3 (restarted with persisted cursor=6 while [3, 4] are still pending): open_cdc_stream
    //    MUST inspect ConsumerInfo (delivered=6, ack_floor=2), clamp committed_watermark to 2, and
    //    emit redelivered [3, 4] cleanly with strictly monotonic cursor > cur_56!
    let mut st = MockNatsState::new_js();
    st.add_stream("CRASH", &["crash.>"]);
    for i in 1..=8 {
        st.seed_msg("CRASH", "crash.v1", format!(r#"{{"id":{i},"item":"m{i}"}}"#).as_bytes());
    }
    let srv = MockNatsServer::start(st, None);
    let mut cfg = src_cfg(&srv.addr, "CRASH", "crash.v1", "cdc_crash");
    cfg.batch_size = 2;

    let drain_ids_and_cur = |c: &mut deltaring_connectors::nats::NatsJetStreamCdcStream| -> (Vec<i64>, OpaqueCursor) {
        assert!(matches!(c.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let ids = match c.next_event().unwrap() {
            Some(CdcEvent::Data { batch, .. }) => {
                let col = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
            }
            other => panic!("expected Data, got {other:?}"),
        };
        let cur = match c.next_event().unwrap() {
            Some(CdcEvent::Commit { cursor, .. }) => cursor,
            other => panic!("expected Commit, got {other:?}"),
        };
        (ids, cur)
    };

    // Run 1: commits [1, 2], pulls [3, 4] without acking, then crashes.
    let mut cdc1 = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(50)).unwrap();
    let (ids12, cur12) = drain_ids_and_cur(&mut cdc1);
    assert_eq!(ids12, vec![1, 2]);
    cdc1.ack_cursor(&cur12).unwrap();
    assert_eq!(cdc1.acked_seq(), 2);
    let (ids34_unacked, _) = drain_ids_and_cur(&mut cdc1);
    assert_eq!(ids34_unacked, vec![3, 4]);
    drop(cdc1); // SIGKILL before ack_cursor([3, 4])!

    // Run 2: fast restart with cur12; pulls & commits [5, 6] while [3, 4] remain server-side ack_pending.
    let mut cdc2 = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], Some(&cur12), Duration::from_millis(50)).unwrap();
    assert_eq!(cdc2.acked_seq(), 2);
    let (ids56, cur56) = drain_ids_and_cur(&mut cdc2);
    assert_eq!(ids56, vec![5, 6]);
    assert_eq!(NatsJetStreamCursor::from_opaque(&cur56, "CRASH").unwrap().last_stream_seq, 6);
    cdc2.ack_cursor(&cur56).unwrap();
    assert_eq!(cdc2.acked_seq(), 2, "Run 2 MUST NOT jump committed_watermark to 6 while [3,4] are server-pending");
    assert_eq!(cdc2.seen_committed_len(), 2, "[5,6] retained in seen_committed until [3,4] finish");

    // Verify in-process Run 2 also does NOT drop/false-ack if [3, 4] redeliver right now,
    // first test Run 3 crash-recovery with persisted cur56 (seq=6) while [3, 4] are still pending!
    drop(cdc2);
    let mut cdc3 = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], Some(&cur56), Duration::from_millis(50)).unwrap();
    assert_eq!(cdc3.acked_seq(), 2, "open_cdc_stream MUST clamp resume_seq=6 down to ConsumerInfo ack_floor=2");

    // Simulate ack_wait expiry redelivering [3, 4] to Run 3:
    {
        let mut g = srv.state.lock().unwrap();
        g.custom_pull_batches.push(vec![
            (3, br#"{"id":3,"item":"m3"}"#.to_vec()),
            (4, br#"{"id":4,"item":"m4"}"#.to_vec()),
        ]);
    }
    let (ids34, cur34) = drain_ids_and_cur(&mut cdc3);
    assert_eq!(ids34, vec![3, 4], "redelivered [3,4] MUST be emitted (never silently dropped or falsely +ACKed!)");
    assert_eq!(
        cur56.compare_monotonic(&cur34),
        Some(std::cmp::Ordering::Less),
        "Run 3 redelivery cursor must stay strictly monotonic > persisted cur56 so VOQ driver still calls ack_cursor"
    );
    cdc3.ack_cursor(&cur34).unwrap();
    assert_eq!(cdc3.acked_seq(), 6, "server ack_floor advances to 6 once [3,4] commit after pre-crash [5,6]");

    // Next batch [7, 8] commits & acks: server ack_floor jumps to 8 (since 1..=6 are all acked), pruning seen_committed!
    let (ids78, cur78) = drain_ids_and_cur(&mut cdc3);
    assert_eq!(ids78, vec![7, 8]);
    cdc3.ack_cursor(&cur78).unwrap();
    assert_eq!(cdc3.acked_seq(), 8);
    assert_eq!(cdc3.seen_committed_len(), 0);
    assert!(wait_until(Duration::from_secs(2), || {
        let g = srv.state.lock().unwrap();
        let c = &g.consumers[&("CRASH".into(), "cdc_crash".into())];
        c.ack_pending.is_empty() && c.acked.len() == 8 && c.compute_ack_floor() == 8
    }));
}

#[test]
fn p1_nats_sink_rejects_overwrite_table_and_overwrite_partition() {
    use deltaring_connector::ConnectorError;

    let mut st = MockNatsState::new_js();
    st.add_stream("ORDERS", &["orders.>"]);
    let srv = MockNatsServer::start(st, None);
    let cfg = sink_cfg(&srv.addr, Some("ORDERS"), "orders.v1");
    let tid = TableId::new("nats", "ORDERS");
    let mut sink = NatsJetStreamSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    assert!(matches!(
        sink.begin_epoch("ow1", 1, WriteMode::OverwriteTable),
        Err(ConnectorError::PreflightRejected(_))
    ));
    assert!(matches!(
        sink.begin_epoch("ow2", 2, WriteMode::OverwritePartition("dt=2026-01-01".into())),
        Err(ConnectorError::PreflightRejected(_))
    ));
}
