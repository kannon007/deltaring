//! Tier-1 T4 Sustained Memory/RSS, FD/Handle & Checkpoint-GC Endurance Stress Suite.
//!
//! Strictly `#![forbid(unsafe_code)]`, 100% real Fjall + 200-table VOQ spill/FIFO + stateful
//! `DeterministicRingRuntime` + `CheckpointCoordinator` (`retain_checkpoints=3` B5.1 GC) +
//! `IpcSidecarBridge` + `SyncBatchCalloutExecutor` against real loopback HTTP `TcpListener`.
//!
//! Runs an explicit steady-state warmup (`max(2s, 20% of duration)`) BEFORE capturing
//! `(rss_warmup, fd_warmup, ckpt_bytes_warmup)` baseline, then asserts bounded RSS, FD,
//! checkpoint disk growth, and 0 Iron Ledger conservation errors across sustained cycles.
//! Configure duration via `DELTARING_ENDURANCE_SECS` (default `5s`; `30s` in release gate; `86400s` soak).

#![forbid(unsafe_code)]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    sample_process_rss_and_limit, CdcEvent, ChangelogBatch, OpaqueCursor, ResourceGuard,
    ResourceGuardConfig, SidecarFrame, SidecarFrameReader, SidecarFrameWriter, TableId, VoqConfig,
    VoqCoordinator,
};
use deltaring_connectors::{
    CalloutValue, CalloutValueKind, HttpCalloutConfig, SyncHttpCalloutClient,
};
use deltaring_core::{DeltaBatch, FrameEnvelope, FrameKind};
use deltaring_gateway::{
    AsyncBatchConfig, CachedResponse, DegradePolicy, L0DeterministicCache, OutputColumnType,
    SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, OperatorCartridge,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};
use serde_json::{Map, Value};

struct FastHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl FastHttpServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let st = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            while !st.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let pos = loop {
                            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break p; }
                            match s.read(&mut tmp) {
                                Ok(0) | Err(_) => break usize::MAX,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        if pos == usize::MAX { continue; }
                        let head = String::from_utf8_lossy(&buf[..pos]);
                        let cl: usize = head.lines().find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim().eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
                        }).unwrap_or(0);
                        let mut body = buf[pos + 4..].to_vec();
                        while body.len() < cl {
                            match s.read(&mut tmp) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => body.extend_from_slice(&tmp[..n]),
                            }
                        }
                        body.truncate(cl);
                        let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                        let n = v.get("items").and_then(Value::as_array).map_or(0, Vec::len);
                        let vals = vec![1.25f64; n];
                        let rb = serde_json::to_vec(&serde_json::json!({ "values": vals })).unwrap();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            rb.len()
                        );
                        let _ = s.write_all(resp.as_bytes());
                        let _ = s.write_all(&rb);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(1)),
                    Err(_) => break,
                }
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }
    fn url(&self) -> String { format!("http://{}/score", self.addr) }
}

impl Drop for FastHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

struct EnduranceHttpProvider(SyncHttpCalloutClient);

impl SyncBatchCalloutProvider for EnduranceHttpProvider {
    fn call_json_batch(
        &self,
        columns: &[String],
        items: &[Map<String, Value>],
        _: OutputColumnType,
    ) -> Result<Vec<Option<CachedResponse>>, String> {
        self.0
            .call_json_batch(columns, items, CalloutValueKind::Float64)
            .map_err(|e| e.to_string())
            .map(|vs| {
                vs.into_iter()
                    .map(|o| {
                        o.map(|v| match v {
                            CalloutValue::Float64(f) => CachedResponse::Float64(f),
                            _ => CachedResponse::Null,
                        })
                    })
                    .collect()
            })
    }
}

fn sample_open_fd_count() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        fs::read_dir("/proc/self/fd").ok().map(|rd| rd.count() as u64)
    }
    #[cfg(windows)]
    {
        let pid = std::process::id();
        let out = std::process::Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", &format!("(Get-Process -Id {pid}).HandleCount")])
            .output()
            .ok()?;
        if !out.status.success() { return None; }
        String::from_utf8_lossy(&out.stdout).trim().parse::<u64>().ok()
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        None
    }
}

fn dir_size_bytes(dir: &Path) -> u64 {
    let Ok(rd) = fs::read_dir(dir) else { return 0; };
    let mut total = 0u64;
    for ent in rd.flatten() {
        let p = ent.path();
        if p.is_dir() {
            total = total.saturating_add(dir_size_bytes(&p));
        } else if let Ok(m) = ent.metadata() {
            total = total.saturating_add(m.len());
        }
    }
    total
}

#[test]
fn real_t4_endurance_stress_bounded_rss_fd_ckpt_and_ledger() {
    let total_secs: u64 = std::env::var("DELTARING_ENDURANCE_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5)
        .max(3);
    let warmup_secs = (total_secs / 5).max(2);
    let total_dur = Duration::from_secs(total_secs);
    let warmup_dur = Duration::from_secs(warmup_secs);

    let dir = ScopedTempDir::new("real_t4_endurance_stress");
    let srv = FastHttpServer::start();

    // 1. Fjall + 200-table VOQ Coordinator (with low spill threshold to exercise disk spill & FIFO replay!)
    let voq_store = Arc::new(FjallStateStore::open(dir.join("voq_fjall"), 8 * 1024 * 1024).unwrap());
    let voq_cfg = VoqConfig { max_txn_mem_bytes: 16 * 1024, ..Default::default() };
    let mut voq = VoqCoordinator::new(voq_cfg, Arc::clone(&voq_store) as Arc<dyn StateStore>).unwrap();
    let tables: Vec<TableId> = (0..200).map(|i| TableId::new("prod", format!("tbl_{i:03}"))).collect();
    for t in &tables {
        voq.register_table(t.clone(), None);
    }

    // 2. Stateful DeterministicRingRuntime + CheckpointCoordinator (retain_checkpoints=3 GC) + ResourceGuard
    let ring_dir = dir.join("ring_ckpt");
    let ring_fjall = Arc::new(FjallStateStore::open_with_max_undo(ring_dir.join("fjall"), 8 * 1024 * 1024, 4).unwrap());
    let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
    let mut rt = DeterministicRingRuntime::new(None, ops, Some("vwap_factor".into()))
        .with_mode_b(Arc::clone(&ring_fjall) as Arc<dyn StateStore>);
    let mut coord = CheckpointCoordinator::new(&ring_dir, 99).with_retain_checkpoints(3);
    let mut guard = ResourceGuard::start(
        ResourceGuardConfig { max_rss_bytes: Some(4 * 1024 * 1024 * 1024), min_free_disk_bytes: 1024 * 1024, sample_interval_ms: 250 },
        &ring_dir,
        Some(Arc::clone(&ring_fjall) as Arc<dyn StateStore>),
        64,
    );

    // 3. Bounded SyncBatchCalloutExecutor (rolling cache capped at 256 entries, atomic callout_l0.bin)
    let callout_cache = Arc::new(L0DeterministicCache::new(256, 256 * 1024));
    let callout_cfg = AsyncBatchConfig {
        input_columns: vec!["symbol".into()],
        output_column: "score".into(),
        output_type: OutputColumnType::Float64,
        max_in_flight_batches: 2,
        batch_timeout_ms: 2_000,
        max_session_calls: 1_000_000,
        max_session_items: 10_000_000,
        degrade_policy: DegradePolicy::MarkDlq,
    };
    let hclient = SyncHttpCalloutClient::new(HttpCalloutConfig::new(srv.url())).unwrap();
    let callout_exec = SyncBatchCalloutExecutor::try_new(
        callout_cfg, 64, Arc::new(EnduranceHttpProvider(hclient)), callout_cache,
    )
    .unwrap();
    let l0_path = ring_dir.join("callout_l0.bin");

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));

    let mut epoch = 0u64;
    let mut lsn = 1u64;
    let mut warmup_captured = false;
    let mut rss_warmup: Option<u64> = None;
    let mut fd_warmup: Option<u64> = None;
    let mut ckpt_warmup: u64 = 0;
    let mut rss_mid: Option<u64> = None;
    let mut sidecar_wire = Vec::with_capacity(65_536);

    let t_start = Instant::now();
    while t_start.elapsed() < total_dur || epoch < 12 {
        epoch += 1;
        // Build 64-row frame
        let syms: Vec<String> = (0..64).map(|i| format!("S{:03}", (epoch as usize + i) % 128)).collect();
        let srefs: Vec<&str> = syms.iter().map(String::as_str).collect();
        let prices: Vec<f64> = (0..64).map(|i| 100.0 + (i as f64) * 0.25).collect();
        let vols: Vec<f64> = (0..64).map(|i| 10.0 + (i % 16) as f64).collect();
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(srefs)),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(vols)),
            ],
        )
        .unwrap();
        let frame = DeltaBatch::try_new(
            FrameEnvelope::new_data(99, 1, 0, epoch, (epoch as i64) * 100, 1, 64),
            rb, None, None,
        )
        .unwrap();

        // Subsystem A: Sidecar binary DIPC Zstd Arrow IPC roundtrip
        sidecar_wire.clear();
        SidecarFrameWriter::new(&mut sidecar_wire).write_batch(&frame).unwrap();
        let Some(SidecarFrame::Batch(decoded)) = SidecarFrameReader::new(sidecar_wire.as_slice()).read_frame().unwrap() else {
            panic!("sidecar roundtrip failed");
        };

        // Subsystem B: 200-table VOQ ingest + periodic multi-batch txn spill & drain
        let tid = &tables[(epoch as usize) % tables.len()];
        lsn += 1;
        voq.ingest_event(CdcEvent::Begin { xid: epoch, cursor: OpaqueCursor::from_u64(lsn), commit_ts_ms: (epoch as i64) * 100 }).unwrap();
        for _ in 0..4 {
            lsn += 1;
            voq.ingest_event(CdcEvent::Data {
                xid: Some(epoch),
                table: tid.clone(),
                cursor: OpaqueCursor::from_u64(lsn),
                batch: ChangelogBatch::from_deltaring(decoded.clone()),
            })
            .unwrap();
        }
        lsn += 1;
        voq.ingest_event(CdcEvent::Commit { xid: epoch, cursor: OpaqueCursor::from_u64(lsn), commit_ts_ms: (epoch as i64) * 100 }).unwrap();
        while voq.has_pending_spilled_commits() {
            let _ = voq.pump_spilled_commits(64 * 1024).unwrap();
            let _ = voq.drain_ready_batches(tid);
        }
        let _ = voq.drain_ready_batches(tid);

        // Subsystem C: Live HTTP Micro-Batch Callout + atomic callout_l0.bin flush
        let enriched = callout_exec.enrich_batch(decoded).unwrap();
        let _ = callout_exec.flush_cache_to_path(&l0_path).unwrap();

        // Subsystem D: Stateful Ring + EpochBarrier + CheckpointCoordinator (B5.1 retention GC)
        rt.state_shards.mark_group_dirty(0);
        rt.step_frame(enriched).unwrap();
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 99, 1, 0, epoch, (epoch as i64) * 100, 1),
            Arc::clone(&schema),
        ))
        .unwrap();
        let sealed = *rt.sealed_ledgers().last().unwrap();
        sealed.verify().expect("5-term Iron Ledger conservation MUST hold on every epoch");
        coord.commit_epoch(&mut rt, epoch, epoch.to_le_bytes().to_vec()).unwrap();
        let _ = guard.poll().unwrap();

        let elapsed = t_start.elapsed();
        if !warmup_captured && elapsed >= warmup_dur {
            warmup_captured = true;
            rss_warmup = sample_process_rss_and_limit().0;
            fd_warmup = sample_open_fd_count();
            ckpt_warmup = dir_size_bytes(&ring_dir);
        } else if warmup_captured && rss_mid.is_none() && elapsed >= Duration::from_secs_f64(total_secs as f64 * 0.6) {
            rss_mid = sample_process_rss_and_limit().0;
        }
    }

    let rss_end = sample_process_rss_and_limit().0;
    let fd_end = sample_open_fd_count();
    let ckpt_end = dir_size_bytes(&ring_dir);

    println!(
        "T4_ENDURANCE: secs={} epochs={} rss_warmup={:?} rss_mid={:?} rss_end={:?} fd_warmup={:?} fd_end={:?} ckpt_warmup={}B ckpt_end={}B",
        total_secs, epoch, rss_warmup, rss_mid, rss_end, fd_warmup, fd_end, ckpt_warmup, ckpt_end
    );

    if let (Some(rw), Some(re)) = (rss_warmup, rss_end) {
        let ceiling = ((rw as f64) * 1.25) as u64 + 16 * 1024 * 1024;
        assert!(re <= ceiling, "RSS leak detected: end={re} > ceiling={ceiling} (warmup={rw})");
    }
    if let (Some(fw), Some(fe)) = (fd_warmup, fd_end) {
        let ceiling = fw + 32;
        assert!(fe <= ceiling, "FD/handle leak detected: end={fe} > ceiling={ceiling} (warmup={fw})");
    }
    let ckpt_ceiling = ((ckpt_warmup as f64) * 1.5) as u64 + 8 * 1024 * 1024;
    assert!(
        ckpt_end <= ckpt_ceiling,
        "checkpoint GC growth detected: end={ckpt_end} > ceiling={ckpt_ceiling} (warmup={ckpt_warmup})"
    );
}
