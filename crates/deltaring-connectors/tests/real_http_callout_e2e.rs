//! Tier-1 Real Loopback HTTP/1.1 Micro-Batch Callout E2E Test (`P4`).
//!
//! Strictly `#![forbid(unsafe_code)]`, 100% real `TcpListener` HTTP/1.1 scoring server (zero mocks):
//! 1. 64-row coalescing + intra-batch dedup + pure retraction 0-HTTP-call invariance;
//! 2. Bounded concurrency (`max_in_flight_batches = 2`, proving `peak_in_flight == 2`);
//! 3. `SessionBudgetGuard` hard cap (0 over-spend, excess degraded to `ExternalCalloutDegraded`);
//! 4. Real timeout (incl. slow-drip total-deadline), `503`, `429`, TCP reset, malformed JSON,
//!    `> 8 MiB` response cap & per-item type mismatch -> Parquet DLQ (`ExternalCalloutDegraded`)
//!    with secret `auth_header` redaction & balanced 5-term Iron Ledgers;
//! 5. Atomic `<checkpoint_dir>/callout_l0.bin` persistence + offline replay proving **0 HTTP calls**,
//!    **`[(K, -1), (K, +1)]` live-vs-replay bit-exactness**, and **`batch=64 == 16,384` Parquet parity**!

#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    commit_changelog_epoch_with_stage, read_dlq_records, ChangelogBatch, CommitGuarantee,
    ConnectorError, FsSyncCheckpointStore, PersistedSyncCheckpoint, PreRingBatchEnricher,
    RedactedString, RingTransformStage, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, SyncPhase, SyncRunnerConfig, TableId, TableSchemaPlan, TableSpec,
    TableSyncProgress, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    CalloutValue, CalloutValueKind, HttpCalloutConfig, SyncHttpCalloutClient,
    DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
};
use deltaring_core::{deterministic_hash64, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
use deltaring_gateway::{
    AsyncBatchConfig, CachedResponse, DegradePolicy, DeterministicCacheEnrichCartridge,
    L0DeterministicCache, OutputColumnType, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
};
use deltaring_ring::{
    slice_into_deltaring_frames, DeterministicRingRuntime, OperatorCartridge, MAX_BATCH_ROWS,
    MIN_STREAM_BATCH_ROWS,
};
use deltaring_state::ScopedTempDir;
use serde_json::{Map, Value};

#[derive(Clone, Debug)]
enum ServerMode {
    Score { delay_ms: u64, expected_auth: Option<String> },
    PerItemBadFloat,
    Status(u16),
    SlowDrip { chunk_delay_ms: u64, chunks: usize },
    TcpReset,
    MalformedJson,
    OversizedContentLength,
}

struct ServerState {
    mode: Mutex<ServerMode>,
    requests: AtomicUsize,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    batch_sizes: Mutex<Vec<usize>>,
    auth_mismatch: AtomicUsize,
    stop: AtomicBool,
}

impl ServerState {
    fn new(mode: ServerMode) -> Arc<Self> {
        Arc::new(Self {
            mode: Mutex::new(mode),
            requests: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            batch_sizes: Mutex::new(Vec::new()),
            auth_mismatch: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
        })
    }

    fn set_mode(&self, m: ServerMode) {
        *self.mode.lock().unwrap() = m;
    }

    fn reset_stats(&self) {
        self.requests.store(0, Ordering::SeqCst);
        self.peak_in_flight.store(0, Ordering::SeqCst);
        self.batch_sizes.lock().unwrap().clear();
        self.auth_mismatch.store(0, Ordering::SeqCst);
    }
}

struct LoopbackScoringServer {
    addr: SocketAddr,
    state: Arc<ServerState>,
    handle: Option<JoinHandle<()>>,
}

impl LoopbackScoringServer {
    fn start(mode: ServerMode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let state = ServerState::new(mode);
        let st = Arc::clone(&state);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !st.stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let wst = Arc::clone(&st);
                        workers.push(thread::spawn(move || handle_conn(stream, wst)));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self { addr, state, handle: Some(handle) }
    }

    fn url(&self) -> String {
        format!("http://{}/score", self.addr)
    }
}

impl Drop for LoopbackScoringServer {
    fn drop(&mut self) {
        self.state.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_conn(mut stream: TcpStream, st: Arc<ServerState>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let cl: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim().eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
        })
        .unwrap_or(0);
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < cl {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => body.extend_from_slice(&tmp[..n]),
        }
    }
    body.truncate(cl);

    st.requests.fetch_add(1, Ordering::SeqCst);
    let cur = st.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    st.peak_in_flight.fetch_max(cur, Ordering::SeqCst);
    let mode = st.mode.lock().unwrap().clone();

    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let items = parsed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
    st.batch_sizes.lock().unwrap().push(items.len());

    match mode {
        ServerMode::Score { delay_ms, expected_auth } => {
            if let Some(exp) = expected_auth {
                let got_ok = head.lines().any(|l| {
                    l.split_once(':').is_some_and(|(k, v)| {
                        k.trim().eq_ignore_ascii_case("authorization") && v.trim() == exp
                    })
                });
                if !got_ok {
                    st.auth_mismatch.fetch_add(1, Ordering::SeqCst);
                }
            }
            if delay_ms > 0 {
                thread::sleep(Duration::from_millis(delay_ms));
            }
            let vals: Vec<f64> = items
                .iter()
                .map(|it| {
                    let sym = it.get("sym").and_then(Value::as_str).unwrap_or("");
                    let px = it.get("price").and_then(Value::as_f64).unwrap_or(0.0);
                    let h = (deterministic_hash64(sym.as_bytes()) % 100) as f64;
                    h * 0.25 + px * 0.1
                })
                .collect();
            let resp_body = serde_json::to_vec(&serde_json::json!({ "values": vals })).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&resp_body);
        }
        ServerMode::PerItemBadFloat => {
            let vals: Vec<Value> = items
                .iter()
                .map(|it| match it.get("sym").and_then(Value::as_str) {
                    Some("BAD_ITEM") => Value::String("not_a_float".into()),
                    Some("NULL_ITEM") => Value::Null,
                    _ => Value::from(42.5),
                })
                .collect();
            let resp_body = serde_json::to_vec(&serde_json::json!({ "values": vals })).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.write_all(&resp_body);
        }
        ServerMode::Status(code) => {
            let resp = format!("HTTP/1.1 {code} ERR\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail");
            let _ = stream.write_all(resp.as_bytes());
        }
        ServerMode::SlowDrip { chunk_delay_ms, chunks } => {
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                chunks + 20
            );
            let _ = stream.write_all(hdr.as_bytes());
            let _ = stream.flush();
            for _ in 0..chunks {
                thread::sleep(Duration::from_millis(chunk_delay_ms));
                if stream.write_all(b" ").is_err() {
                    break;
                }
                let _ = stream.flush();
            }
        }
        ServerMode::TcpReset => {}
        ServerMode::MalformedJson => {
            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{corrupt!!";
            let _ = stream.write_all(resp.as_bytes());
        }
        ServerMode::OversizedContentLength => {
            let big = DEFAULT_CALLOUT_MAX_RESPONSE_BYTES + 1024 * 1024;
            let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {big}\r\nConnection: close\r\n\r\n");
            let _ = stream.write_all(resp.as_bytes());
        }
    }
    st.in_flight.fetch_sub(1, Ordering::SeqCst);
}

struct HttpProvider(SyncHttpCalloutClient);

impl SyncBatchCalloutProvider for HttpProvider {
    fn call_json_batch(
        &self,
        columns: &[String],
        items: &[Map<String, Value>],
        output_type: OutputColumnType,
    ) -> Result<Vec<Option<CachedResponse>>, String> {
        let kind = match output_type {
            OutputColumnType::Float64 => CalloutValueKind::Float64,
            OutputColumnType::Int64 => CalloutValueKind::Int64,
            OutputColumnType::Utf8View => CalloutValueKind::Utf8View,
            OutputColumnType::BinaryView => CalloutValueKind::BinaryView,
        };
        self.0
            .call_json_batch(columns, items, kind)
            .map_err(|e| e.to_string())
            .map(|vs| {
                vs.into_iter()
                    .map(|o| {
                        o.map(|v| match v {
                            CalloutValue::Float64(f) => CachedResponse::Float64(f),
                            CalloutValue::Int64(i) => CachedResponse::Int64(i),
                            CalloutValue::Utf8(s) => CachedResponse::Utf8(s),
                            CalloutValue::Binary(b) => CachedResponse::Binary(b),
                            CalloutValue::Null => CachedResponse::Null,
                        })
                    })
                    .collect()
            })
    }
}

struct EnricherWrap {
    exec: Arc<SyncBatchCalloutExecutor<HttpProvider>>,
    cache_path: std::path::PathBuf,
}

impl PreRingBatchEnricher for EnricherWrap {
    fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
        Ok(self.exec.enrich_batch(batch)?)
    }
    fn flush_cache(&mut self) -> Result<bool, ConnectorError> {
        Ok(self.exec.flush_cache_to_path(&self.cache_path)?)
    }
    fn output_column_name(&self) -> Option<&str> {
        Some("risk_score")
    }
}

struct CapturingSink {
    tid: TableId,
    rows: u64,
}

impl SinkSchemaAdmin for CapturingSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
    fn inspect_table(&mut self, _t: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
    fn apply_plan(&mut self, _t: &TableId, _p: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for CapturingSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let n = match op {
            SinkWriteOp::Append(b) | SinkWriteOp::Upsert { batch: b, .. } => b.num_rows() as u64,
            _ => 0,
        };
        self.rows += n;
        Ok(n)
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<deltaring_connector::PreparedToken, ConnectorError> {
        Ok(deltaring_connector::PreparedToken(lbl.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &deltaring_connector::PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: 1, physical_rows_written: self.rows, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&deltaring_connector::PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

fn make_batch(ids: &[i64], syms: &[&str], prices: &[f64], weights: Option<&[i32]>) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(syms.to_vec())),
            Arc::new(Float64Array::from(prices.to_vec())),
        ],
    )
    .unwrap();
    let z = weights.map(|w| ScalarBuffer::from(w.to_vec()));
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, rb.num_rows() as u32), rb, None, z).unwrap()
}

fn make_exec(
    url: &str,
    auth: Option<&str>,
    max_in_flight: usize,
    timeout_ms: u64,
    max_calls: u64,
    max_items: u64,
    cache: Arc<L0DeterministicCache>,
) -> Arc<SyncBatchCalloutExecutor<HttpProvider>> {
    let cfg = AsyncBatchConfig {
        input_columns: vec!["sym".into(), "price".into()],
        output_column: "risk_score".into(),
        output_type: OutputColumnType::Float64,
        max_in_flight_batches: max_in_flight,
        batch_timeout_ms: timeout_ms,
        max_session_calls: max_calls,
        max_session_items: max_items,
        degrade_policy: DegradePolicy::MarkDlq,
    };
    let dur = Duration::from_millis(timeout_ms);
    let hcfg = HttpCalloutConfig {
        url: url.into(),
        response_field: "values".into(),
        auth_header: auth.map(RedactedString::new),
        connect_timeout: dur.min(Duration::from_secs(2)),
        io_timeout: dur,
        total_timeout: dur,
        max_response_bytes: DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
        batch_size: 64,
        max_in_flight_batches: max_in_flight,
        tls: None,
    };
    let client = SyncHttpCalloutClient::new(hcfg).unwrap();
    Arc::new(SyncBatchCalloutExecutor::try_new(cfg, 64, Arc::new(HttpProvider(client)), cache).unwrap())
}

#[test]
fn real_http_callout_coalescing_concurrency_budget_dlq_and_replay_parity() {
    let dir = ScopedTempDir::new("real_http_callout_e2e");
    let secret = "Bearer super-secret-p4-token-999";
    let srv = LoopbackScoringServer::start(ServerMode::Score {
        delay_ms: 0,
        expected_auth: Some(secret.into()),
    });

    // 1. 64-row coalescing + dedup + pure retraction 0-HTTP-call invariance
    // Also verify dual-stack `http://localhost:<port>/score` resolves & connects cleanly to IPv4 loopback!
    let localhost_url = format!("http://localhost:{}/score", srv.addr.port());
    let lh_cache = Arc::new(L0DeterministicCache::new(64, 1024 * 1024));
    let lh_exec = make_exec(&localhost_url, Some(secret), 1, 5_000, 10, 100, lh_cache);
    let lh_out = lh_exec.enrich_batch(make_batch(&[1], &["LH_SYM"], &[10.0], None)).unwrap();
    assert_eq!(lh_out.dlq_count(), 0, "dual-stack localhost callout must succeed against IPv4 listener");
    assert_eq!(srv.state.requests.load(Ordering::SeqCst), 1);
    srv.state.reset_stats();

    let cache = Arc::new(L0DeterministicCache::new(65_536, 32 * 1024 * 1024));
    let exec = make_exec(&srv.url(), Some(secret), 2, 3_000, 100, 10_000, Arc::clone(&cache));

    let mut ids = Vec::new();
    let mut syms_owned = Vec::new();
    let mut prices = Vec::new();
    let mut weights = Vec::new();
    // 160 unique +1 keys + 40 duplicate +1 keys + 20 retractions
    for i in 0..160 {
        ids.push(i as i64);
        syms_owned.push(format!("SYM_{i:03}"));
        prices.push(100.0 + (i as f64));
        weights.push(1i32);
    }
    for i in 0..40 {
        ids.push(1000 + i as i64);
        syms_owned.push(format!("SYM_{i:03}"));
        prices.push(100.0 + (i as f64));
        weights.push(1i32);
    }
    for i in 0..20 {
        ids.push(2000 + i as i64);
        syms_owned.push(format!("SYM_{i:03}"));
        prices.push(100.0 + (i as f64));
        weights.push(-1i32);
    }
    let sym_refs: Vec<&str> = syms_owned.iter().map(String::as_str).collect();
    let out = exec.enrich_batch(make_batch(&ids, &sym_refs, &prices, Some(&weights))).unwrap();
    assert_eq!(out.dlq_count(), 0);
    assert_eq!(srv.state.requests.load(Ordering::SeqCst), 3, "160 unique misses -> 64+64+32 = 3 HTTP calls");
    let mut sizes = srv.state.batch_sizes.lock().unwrap().clone();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![32, 64, 64]);
    assert_eq!(srv.state.auth_mismatch.load(Ordering::SeqCst), 0);

    // Pure retraction batch (including uncached key) -> strictly 0 HTTP calls!
    srv.state.reset_stats();
    let retr = exec
        .enrich_batch(make_batch(&[1, 2], &["SYM_000", "NEVER_SEEN"], &[100.0, 50.0], Some(&[-1, -1])))
        .unwrap();
    assert_eq!(srv.state.requests.load(Ordering::SeqCst), 0, "pure retraction batch MUST make 0 HTTP calls");
    assert_eq!(retr.dlq_count(), 1, "uncached retraction degrades cleanly to DLQ");
    assert_eq!(retr.dlq_entries[0].code, DlqErrorCode::ExternalCalloutDegraded);

    // 2. Bounded concurrency (`max_in_flight_batches = 2`, 4 chunks = 256 unique keys)
    srv.state.reset_stats();
    srv.state.set_mode(ServerMode::Score { delay_ms: 80, expected_auth: Some(secret.into()) });
    let cache2 = Arc::new(L0DeterministicCache::new(65_536, 32 * 1024 * 1024));
    let exec2 = make_exec(&srv.url(), Some(secret), 2, 5_000, 100, 10_000, Arc::clone(&cache2));
    let syms2: Vec<String> = (0..256).map(|i| format!("CONC_{i:03}")).collect();
    let s2_refs: Vec<&str> = syms2.iter().map(String::as_str).collect();
    let ids2: Vec<i64> = (0..256).collect();
    let px2: Vec<f64> = (0..256).map(|i| 10.0 + i as f64).collect();
    let out2 = exec2.enrich_batch(make_batch(&ids2, &s2_refs, &px2, None)).unwrap();
    assert_eq!(out2.dlq_count(), 0);
    assert_eq!(srv.state.requests.load(Ordering::SeqCst), 4);
    let peak = srv.state.peak_in_flight.load(Ordering::SeqCst);
    assert_eq!(peak, 2, "expected bounded peak_in_flight == 2, got {peak}");

    // 3. SessionBudgetGuard hard cap (`max_session_calls = 2` on 3 chunks -> 3rd chunk degraded)
    srv.state.reset_stats();
    srv.state.set_mode(ServerMode::Score { delay_ms: 0, expected_auth: None });
    let cache3 = Arc::new(L0DeterministicCache::new(65_536, 32 * 1024 * 1024));
    let exec3 = make_exec(&srv.url(), None, 2, 3_000, 2, 10_000, Arc::clone(&cache3));
    let syms3: Vec<String> = (0..192).map(|i| format!("BUD_{i:03}")).collect();
    let s3_refs: Vec<&str> = syms3.iter().map(String::as_str).collect();
    let ids3: Vec<i64> = (0..192).collect();
    let px3: Vec<f64> = vec![1.0; 192];
    let out3 = exec3.enrich_batch(make_batch(&ids3, &s3_refs, &px3, None)).unwrap();
    assert_eq!(srv.state.requests.load(Ordering::SeqCst), 2, "budget hard cap must block 3rd call");
    assert_eq!(out3.dlq_count(), 64, "64 rows in denied 3rd chunk must degrade to DLQ");
    assert_eq!(exec3.budget().snapshot().used_calls, 2);
    assert_eq!(exec3.metrics().quota_denied_batches, 1);

    // 4. Fault matrix (slow-drip total deadline, 503, 429, TCP reset, malformed JSON, >8MiB, per-item bad)
    //    routed through real RingTransformStage + commit_changelog_epoch_with_stage -> Parquet DLQ!
    let ckpt_dir = dir.join("ckpt");
    let dlq_dir = ckpt_dir.join("dlq");
    let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir)
        .unwrap()
        .with_dlq_dir(&dlq_dir)
        .with_secrets(vec![secret.into()]);
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 7, ..Default::default() };
    let tid = TableId::new("pub", "scored");
    let sink_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("risk_score", DataType::Float64, true),
    ]));
    let sink_spec = TableSpec::new(tid.clone(), sink_schema, vec!["id".into()]);
    let mut sink = CapturingSink { tid: tid.clone(), rows: 0 };
    let cfg = SyncRunnerConfig { pipeline_id: 7, table_ord: 1, write_mode: WriteMode::Upsert, ..Default::default() };

    let fault_modes = [
        ("slow_drip", ServerMode::SlowDrip { chunk_delay_ms: 40, chunks: 12 }),
        ("http_503", ServerMode::Status(503)),
        ("http_429", ServerMode::Status(429)),
        ("tcp_reset", ServerMode::TcpReset),
        ("malformed_json", ServerMode::MalformedJson),
        ("oversized_8mib", ServerMode::OversizedContentLength),
    ];
    for (idx, (tag, mode)) in fault_modes.into_iter().enumerate() {
        srv.state.set_mode(mode);
        let fcache = Arc::new(L0DeterministicCache::new(1024, 1024 * 1024));
        let fexec = make_exec(&srv.url(), Some(secret), 1, 150, 10, 1000, fcache);
        let mut stage = RingTransformStage::new(7, 1, false, DeterministicRingRuntime::new(None, vec![], None), None)
            .with_pre_enricher(Box::new(EnricherWrap { exec: fexec, cache_path: ckpt_dir.join("callout_l0.bin") }));
        let cb = ChangelogBatch::from_deltaring(make_batch(&[idx as i64 + 1], &[tag], &[99.0], None));
        let (ledger, _) = commit_changelog_epoch_with_stage(
            &[cb], &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None },
            &cfg, Some(&mut stage),
        )
        .unwrap();
        assert_eq!(ledger.aux_dlq_rows, 1, "fault {tag} must isolate 1 row to DLQ");
        assert!(ledger.verify_conservation().is_ok());
    }

    // Per-item bad float + null + ok in same batch
    srv.state.set_mode(ServerMode::PerItemBadFloat);
    let pcache = Arc::new(L0DeterministicCache::new(1024, 1024 * 1024));
    let pexec = make_exec(&srv.url(), Some(secret), 1, 2_000, 10, 1000, pcache);
    let mut stage = RingTransformStage::new(7, 1, false, DeterministicRingRuntime::new(None, vec![], None), None)
        .with_pre_enricher(Box::new(EnricherWrap { exec: pexec, cache_path: ckpt_dir.join("callout_l0.bin") }));
    let cb_mix = ChangelogBatch::from_deltaring(make_batch(
        &[10, 11, 12],
        &["GOOD_ITEM", "BAD_ITEM", "NULL_ITEM"],
        &[1.0, 2.0, 3.0],
        None,
    ));
    let (mix_ledger, _) = commit_changelog_epoch_with_stage(
        &[cb_mix], &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
        TableSyncProgress { phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(), high_fence: None, committed_cursor: None },
        &cfg, Some(&mut stage),
    )
    .unwrap();
    assert_eq!(mix_ledger.sink_committed_rows, 2, "GOOD_ITEM and NULL_ITEM commit");
    assert_eq!(mix_ledger.aux_dlq_rows, 1, "ONLY BAD_ITEM degrades to DLQ");
    assert!(ckpt_dir.join("callout_l0.bin").is_file(), "atomic callout_l0.bin must persist post-commit");

    let dlq_recs = read_dlq_records(&dlq_dir, None, None, None, None).unwrap();
    assert_eq!(dlq_recs.len(), 7, "6 fault epochs + 1 per-item bad row = 7 DLQ rows");
    for rec in &dlq_recs {
        assert_eq!(rec.error_code, "ExternalCalloutDegraded");
        assert_eq!(rec.error_column.as_deref(), Some("risk_score"));
        assert!(!rec.raw_payload.contains(secret), "secret auth_header must never leak into DLQ");
    }

    // 5. 3-Pass Intra-Batch `[(K, -1), (K, +1)]` live-vs-replay parity AND `batch=64 == 16,384`!
    srv.state.reset_stats();
    srv.state.set_mode(ServerMode::Score { delay_ms: 0, expected_auth: None });
    let live_cache = Arc::new(L0DeterministicCache::new(65_536, 32 * 1024 * 1024));
    let live_exec = make_exec(&srv.url(), None, 2, 3_000, 100, 10_000, Arc::clone(&live_cache));

    // Uncached key "REV_KEY" appears as -1 FIRST, then +1 SECOND in the exact same batch!
    let mut r_ids = vec![1i64, 2];
    let mut r_syms = vec!["REV_KEY".to_string(), "REV_KEY".to_string()];
    let mut r_px = vec![50.0, 50.0];
    let mut r_w = vec![-1i32, 1];
    for i in 0..254 {
        r_ids.push(10 + i as i64);
        r_syms.push(format!("PAR_{:02}", i % 40));
        r_px.push(20.0 + (i % 10) as f64);
        r_w.push(if i % 9 == 0 { -1 } else { 1 });
    }
    let r_sym_refs: Vec<&str> = r_syms.iter().map(String::as_str).collect();
    let input_batch = make_batch(&r_ids, &r_sym_refs, &r_px, Some(&r_w));
    let live_enriched = live_exec.enrich_batch(input_batch.clone()).unwrap();
    assert_eq!(live_enriched.dlq_count(), 0, "Pass 3 must resolve (-1) before (+1) identically to replay");
    let scores_live = live_enriched.payload.column_by_name("risk_score").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(scores_live.value(0), scores_live.value(1), "(-1) and (+1) for REV_KEY must get identical score");

    let l0_path = dir.join("replay_l0.bin");
    assert!(live_exec.flush_cache_to_path(&l0_path).unwrap());

    // Stop HTTP server completely before offline replay -> guarantees ZERO HTTP calls!
    drop(srv);
    let loaded = Arc::new(L0DeterministicCache::from_bytes(&std::fs::read(&l0_path).unwrap()).unwrap());
    let async_cfg = live_exec.config().clone();

    let run_replay = |chunk: usize| -> (Vec<u8>, deltaring_core::EpochIronLedger) {
        let cart = DeterministicCacheEnrichCartridge::try_new(async_cfg.clone(), Arc::clone(&loaded)).unwrap();
        let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(cart)];
        let mut rt = DeterministicRingRuntime::new(None, ops, Some("risk_score".into()));
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 0);
        for f in slice_into_deltaring_frames(env, &input_batch.payload, Some(&r_w), chunk).unwrap() {
            rt.step_frame(f).unwrap();
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2_000, 1),
            input_batch.payload.schema(),
        ))
        .unwrap();
        (rt.export_committed_parquet().unwrap(), rt.sealed_ledgers()[0])
    };

    let (pq64, l64) = run_replay(MIN_STREAM_BATCH_ROWS);
    let (pq16k, l16k) = run_replay(MAX_BATCH_ROWS);
    assert_eq!(pq64, pq16k, "offline replay MUST be 100% bit-exact at batch=64 vs batch=16,384");
    assert_eq!(l64, l16k);
    assert!(l64.is_balanced());

    // Compare live Parquet output vs offline replay Parquet output bit-for-bit!
    let mut live_rt = DeterministicRingRuntime::new(None, vec![], Some("risk_score".into()));
    live_rt.step_frame(live_enriched).unwrap();
    live_rt
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2_000, 1),
            input_batch.payload.schema(),
        ))
        .unwrap();
    let live_pq = live_rt.export_committed_parquet().unwrap();
    assert_eq!(live_pq, pq64, "live 3-pass output MUST match offline replay 100% bit-for-bit!");
}
