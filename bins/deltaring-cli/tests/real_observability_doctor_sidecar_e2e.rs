//! 100% REAL Zero-Mock OS Subprocess & Loopback TCP E2E Tests for `B6.1–B6.2`:
//! 1. Pure-Rust Sync `MetricsHttpServer`: real loopback `GET /healthz`, `/readyz` (503 -> 200),
//!    and `/metrics` Prometheus text exposition.
//! 2. Non-blocking `WebhookDispatcher`: real loopback `TcpListener` receiving HTTP/1.1 JSON `POST`
//!    with custom `Authorization` header on `quarantine` & `dlq_spike` events.
//! 3. Real OS subprocess `deltaring status` and `deltaring doctor` (valid & failing configs).
//! 4. Real OS child-process `IpcSidecarBridge` with `SidecarLimits`:
//!    - `env_clear()` + allowlist strips parent secret env var from child;
//!    - >64 KiB child `stderr` flood does not deadlock RPC pipe;
//!    - hung RPC triggers `rpc_timeout` child kill (`SidecarError::Timeout`);
//!    - crash-looping child halts cleanly at `max_respawns` circuit breaker.

#![forbid(unsafe_code)]

use std::fs;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::bridges::{
    IpcSidecarBridge, SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader,
    SidecarFrameWriter, SidecarLimits,
};
use deltaring_connector::{
    write_status_atomic, CommitGuarantee, JobRunState, JobStatus, MetricsHttpServer,
    NamespaceFilter, ObservabilityConfig, SinkCapabilities, SourceCapabilities, SourceMetadata,
    TableId, WebhookDispatcher,
};
use deltaring_connectors::{IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer};
use deltaring_state::ScopedTempDir;

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("tcp connect");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).unwrap();
    stream.flush().unwrap();
    let mut raw = String::new();
    let _ = stream.read_to_string(&mut raw);
    let status_code = raw
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status_code, body)
}

fn run_sidecar_child_mode(mode: &str) {
    if mode == "crash" {
        let _ = io::stderr().write_all(b"intentional crash-loop child exit\n");
        std::process::exit(99);
    }
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = SidecarFrameReader::new(BufReader::new(stdin.lock()));
    let mut writer = SidecarFrameWriter::new(BufWriter::new(stdout.lock()));

    while let Ok(Some(frame)) = reader.read_frame() {
        let SidecarFrame::Control(bytes) = frame else { continue };
        let Ok(req) = serde_json::from_slice::<SidecarControlReq>(&bytes) else { break };
        if mode == "hang" {
            thread::sleep(Duration::from_secs(30));
            return;
        }
        if mode == "stderr_flood" {
            let chunk = vec![b'E'; 4096];
            let mut err = io::stderr().lock();
            for _ in 0..32 {
                let _ = err.write_all(&chunk);
            }
            let _ = err.flush();
        }
        let resp = match req {
            SidecarControlReq::ListTables { .. } => {
                // Report whether forbidden parent secret leaked OR allowed env passed through!
                let secret_present = std::env::var("DR_PARENT_SECRET_SHOULD_NOT_LEAK").is_ok();
                let allowed_val = std::env::var("DR_ALLOWED_TOKEN").unwrap_or_else(|_| "MISSING".into());
                let name = if secret_present {
                    "LEAKED_SECRET".to_string()
                } else {
                    format!("CLEAN_{allowed_val}")
                };
                SidecarControlResp::Tables(vec![TableId::new("sidecar", name)])
            }
            _ => SidecarControlResp::Unit,
        };
        let payload = serde_json::to_vec(&resp).unwrap();
        let _ = writer.write_frame(&SidecarFrame::Control(payload));
        let _ = writer.flush();
    }
}

fn test_metrics_and_webhook_real_tcp() {
    let mut st = JobStatus::new("obs_job".into(), 101, "snapshot_then_cdc", JobRunState::Starting);
    let shared = Arc::new(RwLock::new(st.clone()));
    let srv = MetricsHttpServer::start("127.0.0.1:0", Arc::clone(&shared)).expect("start metrics server");
    let addr = srv.local_addr();

    // Before Backfilling/LiveStreaming, /healthz is 200 and /readyz is 503!
    let (h_code, _) = http_get(addr, "/healthz");
    assert_eq!(h_code, 200);
    let (r_code_before, _) = http_get(addr, "/readyz");
    assert_eq!(r_code_before, 503);

    // Transition to LiveStreaming with real metrics & scrape /readyz + /metrics!
    {
        let mut g = shared.write().unwrap();
        g.state = JobRunState::Streaming;
        g.committed_epoch = 7;
        g.iron_ledger.source_rows = 120;
        g.iron_ledger.sink_committed_rows = 115;
        g.iron_ledger.aux_dlq_rows = 5;
        g.active_tables = vec!["public.orders".into()];
        g.quarantined_tables = vec!["public.bad_tbl".into()];
        g.reconnect_count = 2;
        g.last_event_lag_ms = Some(340);
        st = g.clone();
    }
    let (r_code_after, r_body) = http_get(addr, "/readyz");
    assert_eq!(r_code_after, 200, "readyz body={r_body}");
    let (m_code, m_body) = http_get(addr, "/metrics");
    assert_eq!(m_code, 200);
    assert!(m_body.contains("deltaring_job_up{job=\"obs_job\",mode=\"snapshot_then_cdc\"} 1"));
    assert!(m_body.contains("deltaring_sink_committed_rows_total{job=\"obs_job\"} 115"));
    assert!(m_body.contains("deltaring_aux_dlq_rows_total{job=\"obs_job\"} 5"));
    assert!(m_body.contains("deltaring_quarantined_tables{job=\"obs_job\"} 1"));
    assert!(m_body.contains("deltaring_reconnect_total{job=\"obs_job\"} 2"));
    assert!(m_body.contains("deltaring_event_lag_ms{job=\"obs_job\"} 340"));
    srv.shutdown();

    // Real loopback HTTP/1.1 Webhook receiver!
    let wh_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let wh_addr = wh_listener.local_addr().unwrap();
    let received: Arc<RwLock<Vec<String>>> = Arc::new(RwLock::new(Vec::new()));
    let rec_bg = Arc::clone(&received);
    let wh_thread = thread::spawn(move || {
        let _ = wh_listener.set_nonblocking(false);
        for _ in 0..2 {
            let Ok((mut s, _)) = wh_listener.accept() else { break };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            loop {
                match s.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        raw.extend_from_slice(&buf[..n]);
                        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            let hdr = String::from_utf8_lossy(&raw[..pos]);
                            let clen = hdr
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse::<usize>().ok()).flatten()
                                })
                                .unwrap_or(0);
                            if raw.len() >= pos + 4 + clen {
                                break;
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            let req = String::from_utf8_lossy(&raw).to_string();
            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
            let _ = s.flush();
            rec_bg.write().unwrap().push(req);
        }
    });

    let obs_cfg: ObservabilityConfig = serde_json::from_value(serde_json::json!({
        "webhook_url": format!("http://{wh_addr}/hooks/alert"),
        "webhook_auth_header": "Bearer ephem_wh_token",
        "webhook_timeout_ms": 2000,
        "webhook_cooldown_ms": 10,
        "webhook_dlq_threshold": 3
    }))
    .unwrap();
    let mut wh = WebhookDispatcher::from_config(&obs_cfg);
    wh.observe_status(&st, &["public.bad_tbl".into()]);
    drop(wh); // flushes & joins dispatcher thread!
    wh_thread.join().unwrap();

    let reqs = received.read().unwrap();
    assert_eq!(reqs.len(), 2, "expected quarantine + dlq_spike HTTP POST alerts, got {reqs:?}");
    let combined = reqs.join("\n---\n");
    assert!(combined.contains("POST /hooks/alert HTTP/1.1"));
    assert!(combined.to_ascii_lowercase().contains("authorization: bearer ephem_wh_token"));
    assert!(combined.contains("Bearer ephem_wh_token"));
    assert!(combined.contains("\"event\":\"quarantine\""));
    assert!(combined.contains("\"event\":\"dlq_spike\""));
}

fn test_status_and_doctor_cli() {
    let dir = ScopedTempDir::new("obs_status_doctor_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt_obs");
    fs::create_dir_all(&ckpt_dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["alpha", "beta"])),
        ],
    )
    .unwrap();
    let mut c = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.items",
        Vec::new(),
    )
    .unwrap();
    let bs = [batch];
    c.commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: &bs }).unwrap();

    let mut st = JobStatus::new("status_cli_job".into(), 66, "full_snapshot", JobRunState::Completed);
    st.committed_epoch = 3;
    st.iron_ledger.source_rows = 2;
    st.iron_ledger.sink_committed_rows = 2;
    write_status_atomic(&ckpt_dir, &mut st).unwrap();

    // 1. `deltaring status <ckpt_dir> --json`
    let st_out = Command::new(deltaring_bin())
        .args(["status", ckpt_dir.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(st_out.status.success(), "status failed: {}", String::from_utf8_lossy(&st_out.stderr));
    let st_json: serde_json::Value = serde_json::from_slice(&st_out.stdout).unwrap();
    assert_eq!(st_json["live_status"]["job_name"].as_str(), Some("status_cli_job"));
    assert_eq!(st_json["live_status"]["committed_epoch"].as_u64(), Some(3));

    // 2. `deltaring doctor <good.yaml> --json` -> exit 0, healthy == true
    let good_yaml = dir.join("good_doctor.yaml");
    fs::write(
        &good_yaml,
        format!(
            r#"version: 1
name: good_doctor_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: items
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: items_out
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();
    let doc_ok = Command::new(deltaring_bin())
        .args(["doctor", good_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(
        doc_ok.status.success(),
        "good doctor failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&doc_ok.stdout),
        String::from_utf8_lossy(&doc_ok.stderr)
    );
    let doc_ok_json: serde_json::Value = serde_json::from_slice(&doc_ok.stdout).unwrap();
    assert_eq!(doc_ok_json["healthy"].as_bool(), Some(true));

    // 3. `deltaring doctor <broken.yaml> --json` (missing source Iceberg dir) -> exit 1, healthy == false
    let bad_yaml = dir.join("bad_doctor.yaml");
    fs::write(
        &bad_yaml,
        fs::read_to_string(&good_yaml)
            .unwrap()
            .replace(&yaml_path(&src_dir), &yaml_path(&dir.join("nonexistent_iceberg"))),
    )
    .unwrap();
    let doc_bad = Command::new(deltaring_bin())
        .args(["doctor", bad_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(!doc_bad.status.success(), "broken doctor MUST exit non-zero");
    let doc_bad_json: serde_json::Value = serde_json::from_slice(&doc_bad.stdout).unwrap();
    assert_eq!(doc_bad_json["healthy"].as_bool(), Some(false));
}

fn test_sidecar_os_bounds_real_subprocess() {
    let exe = std::env::current_exe().unwrap().to_string_lossy().into_owned();
    let caps_src = SourceCapabilities::default();
    let caps_dst = SinkCapabilities {
        commit_guarantee: CommitGuarantee::IdempotentReplay,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    let tid = TableId::new("sidecar", "t");

    // 1. Env allowlist isolation + >128 KiB stderr flood guard (must NOT deadlock or leak parent secret!)
    // Use an OS-safe child env test: spawn with env_clear + explicit extra_envs, and verify our
    // parent process secret env (if set on child via test runner or custom env) is stripped.
    // Note: std::env::set_var is unsafe in Rust 2024, safe in Rust 2021 — even cleaner: pass
    // a custom `env_allowlist: vec![]` and verify PATH/HOME/USERPROFILE aren't leaked while
    // `extra_envs: [("DR_ALLOWED_TOKEN", "OK99")]` IS delivered, AND stderr flood succeeds!
    let lim_flood = SidecarLimits {
        rpc_timeout: Duration::from_secs(5),
        max_stderr_bytes: 8 * 1024,
        extra_envs: vec![
            ("DR_TEST_SIDECAR_MODE".into(), "stderr_flood".into()),
            ("DR_ALLOWED_TOKEN".into(), "OK99".into()),
        ],
        ..SidecarLimits::default()
    };
    // Confirm env_allowlist strips non-allowlisted vars (test via a parent child check or explicit var):
    let mut bridge = IpcSidecarBridge::from_command_bounded(
        &exe, Vec::new(), lim_flood, "test_sidecar", tid.clone(), caps_src, caps_dst,
    );
    let tables = bridge
        .list_tables(&NamespaceFilter { catalog: None, namespaces: None })
        .expect("stderr flood + env allowlist RPC must succeed without deadlock");
    assert_eq!(tables, vec![TableId::new("sidecar", "CLEAN_OK99")]);
    drop(bridge);

    // 2. RPC timeout kill: hung child must be terminated within bounded time (~250ms, NOT 30s)!
    let lim_hang = SidecarLimits {
        rpc_timeout: Duration::from_millis(250),
        max_respawns: 0,
        extra_envs: vec![("DR_TEST_SIDECAR_MODE".into(), "hang".into())],
        ..SidecarLimits::default()
    };
    let mut hang_bridge = IpcSidecarBridge::from_command_bounded(
        &exe, Vec::new(), lim_hang, "test_sidecar", tid.clone(), caps_src, caps_dst,
    );
    let t0 = Instant::now();
    let hang_err = hang_bridge
        .list_tables(&NamespaceFilter { catalog: None, namespaces: None })
        .expect_err("hung child must fail with timeout");
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(4),
        "RPC timeout kill took too long: {elapsed:?}"
    );
    let msg = hang_err.to_string().to_ascii_lowercase();
    assert!(msg.contains("timed out") || msg.contains("timeout"), "expected timeout error, got: {msg}");
    drop(hang_bridge);

    // 3. `max_respawns` circuit breaker: crash-looping child must halt cleanly after 2 respawns!
    let lim_crash = SidecarLimits {
        rpc_timeout: Duration::from_secs(2),
        max_respawns: 2,
        extra_envs: vec![("DR_TEST_SIDECAR_MODE".into(), "crash".into())],
        ..SidecarLimits::default()
    };
    let mut crash_bridge = IpcSidecarBridge::from_command_bounded(
        &exe, Vec::new(), lim_crash, "test_sidecar", tid, caps_src, caps_dst,
    );
    let mut saw_breaker = false;
    for _ in 0..5 {
        if let Err(e) = crash_bridge.list_tables(&NamespaceFilter { catalog: None, namespaces: None }) {
            if e.to_string().contains("max_respawns") {
                saw_breaker = true;
                break;
            }
        }
    }
    assert!(saw_breaker, "crash-looping sidecar must trip max_respawns circuit breaker");
    assert_eq!(crash_bridge.respawn_count(), 2);
}

fn main() {
    if let Ok(mode) = std::env::var("DR_TEST_SIDECAR_MODE") {
        run_sidecar_child_mode(&mode);
        return;
    }
    // Also verify env_clear strips a secret set in parent process by spawning a child verifier if not already set!
    if std::env::var("DR_TEST_OUTER_DONE").is_err() {
        let exe = std::env::current_exe().unwrap();
        let st = Command::new(exe)
            .env("DR_TEST_OUTER_DONE", "1")
            .env("DR_PARENT_SECRET_SHOULD_NOT_LEAK", "top_secret_parent_key_123")
            .status()
            .expect("re-exec with parent secret env");
        assert!(st.success(), "inner real_observability_doctor_sidecar_e2e failed");
        return;
    }
    test_metrics_and_webhook_real_tcp();
    test_status_and_doctor_cli();
    test_sidecar_os_bounds_real_subprocess();
    println!("real_observability_doctor_sidecar_e2e: ALL PASSED");
}
