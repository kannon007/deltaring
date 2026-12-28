//! Regression tests for `R5-PE-2` (`metrics_http`) and `R5-PE-4` (`sidecar_bridge`).

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use deltaring_connector::{
    render_prometheus_metrics, CdcEvent, CommitGuarantee, ConnectorError, IpcSidecarBridge,
    JobRunState, JobStatus, MetricsHttpServer, MultiplexedCdcStream, OpaqueCursor, SidecarCdcWire,
    SidecarControlResp, SidecarError, SidecarFrame, SidecarTransport, SinkCapabilities,
    SourceCapabilities, TableId,
};

fn test_sink_caps() -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: false,
        case_sensitive_identifiers: false,
    }
}

fn http_get(addr: std::net::SocketAddr, path: &str) -> (String, Duration) {
    let start = Instant::now();
    let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).expect("connect");
    s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
    s.set_write_timeout(Some(Duration::from_millis(500))).unwrap();
    write!(s, "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    (out, start.elapsed())
}

#[test]
fn metrics_http_isolates_slowloris_caps_at_16_and_releases_guards() {
    let status = Arc::new(RwLock::new(JobStatus::new(
        "job_a".into(),
        1,
        "cdc",
        JobRunState::Streaming,
    )));
    let srv = MetricsHttpServer::start("127.0.0.1:0", status).expect("start server");
    let addr = srv.local_addr();

    // 1. Two idle slowloris sockets must NOT stall /healthz beyond 200ms.
    let _idle1 = TcpStream::connect(addr).unwrap();
    let _idle2 = TcpStream::connect(addr).unwrap();
    let (resp, elapsed) = http_get(addr, "/healthz");
    assert!(resp.starts_with("HTTP/1.1 200 OK"), "got {resp}");
    assert!(elapsed < Duration::from_millis(200), "slowloris stalled healthz for {elapsed:?}");

    // 2. Saturate all 16 slots; 17th connection must receive 503 quickly.
    drop(_idle1);
    drop(_idle2);
    let mut idle_pool = Vec::new();
    for _ in 0..16 {
        idle_pool.push(TcpStream::connect(addr).unwrap());
    }
    // Wait briefly for accept thread to dispatch all 16 idle sockets.
    std::thread::sleep(Duration::from_millis(80));
    let (sat_resp, sat_elapsed) = http_get(addr, "/healthz");
    assert!(sat_resp.starts_with("HTTP/1.1 503 Service Unavailable"), "expected 503, got {sat_resp}");
    assert!(sat_elapsed < Duration::from_millis(200), "503 took {sat_elapsed:?}");

    // 3. Drop idle sockets -> ConnGuard releases all slots -> /healthz returns 200 OK.
    drop(idle_pool);
    std::thread::sleep(Duration::from_millis(120));
    let (ok_resp, _) = http_get(addr, "/healthz");
    assert!(ok_resp.starts_with("HTTP/1.1 200 OK"), "expected 200 after release, got {ok_resp}");
    srv.shutdown();
}

#[test]
fn prometheus_label_escapes_carriage_return() {
    let status = JobStatus::new(
        "job\rwith\n\"quote\"\\".into(),
        7,
        "cdc\rmode",
        JobRunState::Streaming,
    );
    let body = render_prometheus_metrics(&status);
    assert!(body.contains(r#"job="job\rwith\n\"quote\"\\""#), "got {body}");
    assert!(body.contains(r#"mode="cdc\rmode""#), "got {body}");
    assert!(!body.contains("job\rwith"), "raw CR leaked: {body}");
}

struct ScriptedTransport {
    replies: VecDeque<Result<Option<SidecarFrame>, SidecarError>>,
    terminated: Arc<Mutex<usize>>,
}

impl SidecarTransport for ScriptedTransport {
    fn write_frame(&mut self, _: &SidecarFrame) -> Result<(), SidecarError> { Ok(()) }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.replies.pop_front().unwrap_or(Ok(None))
    }
    fn terminate(&mut self) {
        *self.terminated.lock().unwrap() += 1;
    }
}

fn ctrl_frame(resp: SidecarControlResp) -> SidecarFrame {
    SidecarFrame::Control(serde_json::to_vec(&resp).unwrap())
}

#[test]
fn sidecar_bridge_drains_open_cdc_xids_on_rss_kill_and_app_err() {
    // Case 1: MemoryLimitExceeded (is_crash == false) terminates active transport and drains xid 42.
    let term1 = Arc::new(Mutex::new(0usize));
    let term1_c = Arc::clone(&term1);
    let mut bridge1 = IpcSidecarBridge::new(
        Box::new(move || {
            Ok(Box::new(ScriptedTransport {
                replies: VecDeque::from([
                    Ok(Some(ctrl_frame(SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                        xid: 42,
                        cursor: OpaqueCursor::from_u64(1),
                        ts_ms: 100,
                    })))),
                    Err(SidecarError::MemoryLimitExceeded { rss_bytes: 99, limit_bytes: 50 }),
                ]),
                terminated: Arc::clone(&term1_c),
            }))
        }),
        "mock",
        TableId::new("db", "t"),
        SourceCapabilities::default(),
        test_sink_caps(),
    );
    assert!(matches!(bridge1.next_event().unwrap(), Some(CdcEvent::Begin { xid: 42, .. })));
    let err = bridge1.next_event().unwrap_err();
    assert!(matches!(err, ConnectorError::Transport(_)), "got {err:?}");
    assert_eq!(bridge1.respawn_count(), 0, "MemoryLimitExceeded must not auto-retry");
    assert_eq!(*term1.lock().unwrap(), 1);
    assert!(matches!(bridge1.next_event().unwrap(), Some(CdcEvent::Abort { xid: 42 })));

    // Case 2: Err(Ok(app_err)) (unexpected Batch frame instead of Control) drains open xids 7 and 9.
    let term2 = Arc::new(Mutex::new(0usize));
    let term2_c = Arc::clone(&term2);
    let mut bridge2 = IpcSidecarBridge::new(
        Box::new(move || {
            Ok(Box::new(ScriptedTransport {
                replies: VecDeque::from([
                    Ok(Some(ctrl_frame(SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                        xid: 7,
                        cursor: OpaqueCursor::from_u64(1),
                        ts_ms: 100,
                    })))),
                    Ok(Some(ctrl_frame(SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                        xid: 9,
                        cursor: OpaqueCursor::from_u64(2),
                        ts_ms: 101,
                    })))),
                    Ok(Some(SidecarFrame::Ack(deltaring_connector::SidecarAck {
                        epoch_id: 1,
                        cursor_bytes: vec![],
                    }))),
                ]),
                terminated: Arc::clone(&term2_c),
            }))
        }),
        "mock",
        TableId::new("db", "t"),
        SourceCapabilities::default(),
        test_sink_caps(),
    );
    assert!(matches!(bridge2.next_event().unwrap(), Some(CdcEvent::Begin { xid: 7, .. })));
    assert!(matches!(bridge2.next_event().unwrap(), Some(CdcEvent::Begin { xid: 9, .. })));
    let app_err = bridge2.next_event().unwrap_err();
    assert!(matches!(app_err, ConnectorError::Protocol(_)), "got {app_err:?}");
    assert_eq!(*term2.lock().unwrap(), 1);
    assert!(matches!(bridge2.next_event().unwrap(), Some(CdcEvent::Abort { xid: 7 })));
    assert!(matches!(bridge2.next_event().unwrap(), Some(CdcEvent::Abort { xid: 9 })));
}
