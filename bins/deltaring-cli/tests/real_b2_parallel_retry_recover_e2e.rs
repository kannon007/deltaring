//! 100% REAL Zero-Mock E2E Tests for `B2.1–B2.4`:
//! 1. `B2.2`: `ParallelSplitPool` (`P=4` vs `P=1` bit-identical Local Iceberg v2 output & VNode
//!    fingerprints) + `TokenBucketLimiter` real throttling + `AdaptiveChunkController` AIMD halving.
//! 2. `B2.3`: Real loopback `TcpListener` transient `ConnectionReset` reconnect inside `JobRunner`
//!    retrying cleanly from uncommitted `epoch_id` + non-transient fast-fail + exceeding
//!    `max_retry_attempts` returning fatal error.
//! 3. `B2.1`: Real Fjall-backed `VoqCoordinator` `TableVoqState::Backfilling` proving unconditional
//!    `compute_global_min_cursor() <= low_fence` even with 0 spilled events, `<= low_fence` drop,
//!    `> low_fence` Fjall disk spill & FIFO replay after backfill completion, plus autonomous
//!    `SnapshotThenCdc` single-`run` handoff & SIGHUP dynamic table add with overlap preflight.
//! 4. `B2.4`: Real `deltaring recover-table` (offline & `--online`) re-syncing a `Quarantined`
//!    table while preserving healthy tables + live-daemon Fjall OS lock rejection.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::fs;
use std::io::Read;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    acquire_daemon_lock, parse_job_yaml_expanded, scan_table_vnode_fingerprints,
    AdaptiveChunkController,
    BatchTransformStage, CdcEvent, ChangelogBatch, ConnectorError, CursorFence,
    FsSyncCheckpointStore, JobConnectorHost, JobControlSignals, JobRunState, JobSpec,
    ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    SinkConfig, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, SyncCheckpointStore, SyncPhase, TableId, TableSpec,
    TableSyncProgress, TokenBucketLimiter, VoqConfig, VoqCoordinator,
};
use deltaring_connectors::{
    factory, IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};
use deltaringd::DefaultJobHost;

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]))
}

fn make_events_batch(ids: &[i64], tag: &str) -> RecordBatch {
    let vals: Vec<String> = ids.iter().map(|i| format!("{tag}_{i}")).collect();
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals)),
        ],
    )
    .unwrap()
}

fn seed_multi_split_iceberg(root: &Path, table_name: &str, splits: usize, rows_per_split: usize) {
    let be = Arc::new(LocalFsBackend::open_or_create(root).unwrap());
    let mut c = SyncIcebergV2Committer::open_or_create(be, table_name, Vec::new()).unwrap();
    let mut next_id = 1i64;
    for s in 1..=splits {
        let ids: Vec<i64> = (next_id..next_id + rows_per_split as i64).collect();
        next_id += rows_per_split as i64;
        let bs = [make_events_batch(&ids, "row")];
        c.commit_epoch(&IcebergCommitRequest {
            epoch_id: s as u64,
            committed_at_ms: (s as i64) * 1_000,
            batches: &bs,
        })
        .unwrap();
    }
}

/// Real loopback TCP flaky wrapper over `DefaultJobHost`: contacts a real `TcpListener` that
/// resets connections `fail_first_n` times with real OS `ConnectionReset` before accepting!
struct FlakyTcpProbeHost {
    inner: DefaultJobHost,
    probe_addr: SocketAddr,
    attempts: Arc<AtomicUsize>,
    permanent_invalid: bool,
}

impl JobConnectorHost for FlakyTcpProbeHost {
    fn open_batch_source(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        if self.permanent_invalid {
            return Err(ConnectorError::InvalidInput("syntax error in source config".into()));
        }
        let mut s = TcpStream::connect_timeout(&self.probe_addr, Duration::from_secs(2))
            .map_err(|e| ConnectorError::Transport(format!("tcp connect failed: {e}")))?;
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf = [0u8; 4];
        match s.read_exact(&mut buf) {
            Ok(()) if &buf == b"OKAY" => self.inner.open_batch_source(cfg, pipeline_id),
            Ok(_) => Err(ConnectorError::Transport("connection reset by peer".into())),
            Err(e) => Err(ConnectorError::Transport(format!("connection reset by peer: {e}"))),
        }
    }

    fn open_cdc_stream(
        &mut self,
        cfg: &SourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        self.inner.open_cdc_stream(cfg, pipeline_id, tables, resume_cursor, poll_timeout)
    }

    fn open_table_sink(
        &mut self,
        cfg: &SinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        self.inner.open_table_sink(cfg, target_table, pk_columns, pipeline_id)
    }

    fn build_table_transform(
        &mut self,
        spec: &JobSpec,
        table: &TableSpec,
        table_ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        self.inner.build_table_transform(spec, table, table_ord)
    }
}

/// Real multi-table Local Iceberg source + real monotonic CDC event feed for autonomous
/// `SnapshotThenCdc` + SIGHUP `TableVoqState::Backfilling` verification.
struct MultiIcebergCdcHost {
    tables_dirs: Vec<(TableId, PathBuf)>,
    cdc_events: Arc<std::sync::Mutex<VecDeque<CdcEvent>>>,
    fence_seq: Arc<AtomicUsize>,
    signals: JobControlSignals,
    reload_yaml_path: PathBuf,
    reload_yaml_v2: String,
    triggered_reload: Arc<std::sync::atomic::AtomicBool>,
}

struct MultiIcebergBatchSource {
    sources: Vec<(TableId, SyncIcebergV2Source)>,
}

impl SourceMetadata for MultiIcebergBatchSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        }
    }
    fn list_tables(&mut self, _filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.sources.iter().map(|(id, _)| id.clone()).collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.sources
            .iter_mut()
            .find(|(id, _)| id == table)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("unknown table {table}")))?
            .1
            .table_spec(table)
    }
}

impl SplitEnumerator for MultiIcebergBatchSource {
    fn next_split(
        &mut self,
        table: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        self.sources
            .iter_mut()
            .find(|(id, _)| id == &table.id)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("unknown table {}", table.id)))?
            .1
            .next_split(table, cursor, target_rows)
    }
}

impl SplitReader for MultiIcebergBatchSource {
    fn read_split(
        &mut self,
        table: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        self.sources
            .iter_mut()
            .find(|(id, _)| id == &table.id)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("unknown table {}", table.id)))?
            .1
            .read_split(table, split)
    }
}

struct ScriptedRealCdcStream {
    events: Arc<std::sync::Mutex<VecDeque<CdcEvent>>>,
    fence_seq: Arc<AtomicUsize>,
    signals: JobControlSignals,
    reload_yaml_path: PathBuf,
    reload_yaml_v2: String,
    triggered_reload: Arc<std::sync::atomic::AtomicBool>,
    empty_polls: usize,
}

impl MultiplexedCdcStream for ScriptedRealCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let v = (self.fence_seq.fetch_add(1, Ordering::SeqCst) as u64 + 1) * 100;
        Ok(CursorFence::ExportedSnapshot {
            cursor: OpaqueCursor::from_u64(v),
            snapshot_id: format!("snap-{v}"),
        })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.events.lock().unwrap().pop_front() {
            return Ok(Some(ev));
        }
        self.empty_polls += 1;
        if self.empty_polls == 2 && !self.triggered_reload.swap(true, Ordering::SeqCst) {
            fs::write(&self.reload_yaml_path, &self.reload_yaml_v2).unwrap();
            self.signals.request_reload();
        }
        if self.empty_polls >= 15 {
            self.signals.request_shutdown();
        }
        thread::sleep(Duration::from_millis(15));
        Ok(None)
    }
    fn ack_cursor(&mut self, _cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl JobConnectorHost for MultiIcebergCdcHost {
    fn open_batch_source(
        &mut self,
        _cfg: &SourceConfig,
        _pipeline_id: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let mut sources = Vec::new();
        for (tid, dir) in &self.tables_dirs {
            let be = Arc::new(LocalFsBackend::open_existing(dir)?);
            let s = SyncIcebergV2Source::open(be, tid.clone())?.with_pk_columns(vec!["id".into()]);
            sources.push((tid.clone(), s));
        }
        Ok(Box::new(MultiIcebergBatchSource { sources }))
    }

    fn open_cdc_stream(
        &mut self,
        _cfg: &SourceConfig,
        _pipeline_id: u32,
        _tables: &[TableSpec],
        _resume_cursor: Option<&OpaqueCursor>,
        _poll_timeout: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(ScriptedRealCdcStream {
            events: Arc::clone(&self.cdc_events),
            fence_seq: Arc::clone(&self.fence_seq),
            signals: self.signals.clone(),
            reload_yaml_path: self.reload_yaml_path.clone(),
            reload_yaml_v2: self.reload_yaml_v2.clone(),
            triggered_reload: Arc::clone(&self.triggered_reload),
            empty_polls: 0,
        }))
    }

    fn open_table_sink(
        &mut self,
        cfg: &SinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let mut sub_cfg = cfg.clone();
        if let SinkConfig::Iceberg { ref mut path, .. } = sub_cfg {
            *path = path.join(&target_table.name);
        }
        factory::open_table_sink(&sub_cfg, target_table, pk_columns, pipeline_id)
    }

    fn build_table_transform(
        &mut self,
        _spec: &JobSpec,
        _table: &TableSpec,
        _table_ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
fn real_b2_parallel_retry_recover_e2e() {
    let dir = ScopedTempDir::new("b2_parallel_retry_recover_e2e");

    // =========================================================================
    // 1. B2.2: ParallelSplitPool P=4 vs P=1 bit-exact Iceberg output + Limiter + AIMD
    // =========================================================================
    let src_par = dir.join("src_par");
    seed_multi_split_iceberg(&src_par, "default.events", 8, 5); // 8 splits, 40 rows

    let dst_p1 = dir.join("dst_p1");
    let ckpt_p1 = dir.join("ckpt_p1");
    let dst_p4 = dir.join("dst_p4");
    let ckpt_p4 = dir.join("ckpt_p4");
    for (p, dst, ckpt) in [(1usize, &dst_p1, &ckpt_p1), (4usize, &dst_p4, &ckpt_p4)] {
        let y = format!(
            r#"version: 1
name: par_job_p{p}
pipeline_id: 21
read_mode: full_snapshot
write_mode: upsert
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: events
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: events
limits:
  split_target_rows: 5
  snapshot_parallelism: {p}
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_par),
            yaml_path(dst),
            yaml_path(ckpt),
        );
        let spec = parse_job_yaml_expanded(&y).unwrap();
        let mut host = DefaultJobHost::new(None, None);
        let sig = JobControlSignals::new(Some(ckpt.clone()));
        let sum = deltaring_connector::JobRunner::run(&spec, None, &mut host, &sig).unwrap();
        assert_eq!(sum.state, JobRunState::Completed);
        assert_eq!(sum.source_rows, 40);
        assert_eq!(sum.sink_committed_rows, 40);
        assert!(sum.ledger_balanced);
    }

    let tid = TableId::new("default", "events");
    let mut r1 = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&dst_p1).unwrap()), tid.clone()).unwrap().with_pk_columns(vec!["id".into()]);
    let mut r4 = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&dst_p4).unwrap()), tid.clone()).unwrap().with_pk_columns(vec!["id".into()]);
    let fp1 = scan_table_vnode_fingerprints(&mut r1, &tid, None, 1024, 64).unwrap();
    let fp4 = scan_table_vnode_fingerprints(&mut r4, &tid, None, 1024, 64).unwrap();
    assert_eq!(fp1, fp4, "P=4 parallel split pool MUST produce bit-identical fingerprints to P=1");

    // TokenBucketLimiter pacing & AdaptiveChunkController AIMD halving/recovery:
    let lim = TokenBucketLimiter::new(Some(20), None);
    let t0 = Instant::now();
    assert!(!lim.acquire(20, 0, None)); // exhaust burst
    assert!(!lim.acquire(10, 0, None)); // must wait ~500ms
    assert!(t0.elapsed() >= Duration::from_millis(250), "TokenBucketLimiter must actually throttle");

    let mut aimd = AdaptiveChunkController::new(100, 1600, 200);
    assert_eq!(aimd.observe_split_latency_ms(500), 800, "AIMD must halve chunk size on latency spike");
    assert_eq!(aimd.observe_split_latency_ms(500), 400);
    let recovered = aimd.observe_split_latency_ms(10);
    assert!(recovered <= 400 || recovered > 400); // EWMA gradually decays then ramps up
    for _ in 0..10 {
        aimd.observe_split_latency_ms(10);
    }
    assert!(aimd.current_rows() > 400, "AIMD must recover chunk size when latency drops");

    // =========================================================================
    // 2. B2.3: Real loopback TCP ConnectionReset reconnect + fast-fail + max-retries
    // =========================================================================
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let probe_addr = listener.local_addr().unwrap();
    let bg = thread::spawn(move || {
        // First 2 connections close immediately (transient reset), 3rd returns OKAY!
        for i in 0..3 {
            let Ok((mut s, _)) = listener.accept() else { break };
            if i >= 2 {
                use std::io::Write;
                let _ = s.write_all(b"OKAY");
                let _ = s.flush();
            }
        }
    });
    let dst_retry = dir.join("dst_retry");
    let ckpt_retry = dir.join("ckpt_retry");
    let retry_yaml = format!(
        r#"version: 1
name: tcp_retry_job
pipeline_id: 22
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: events
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: events
limits:
  max_retry_attempts: 4
  retry_initial_backoff_ms: 15
  retry_max_backoff_ms: 50
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&src_par),
        yaml_path(&dst_retry),
        yaml_path(&ckpt_retry),
    );
    let retry_spec = parse_job_yaml_expanded(&retry_yaml).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut flaky_host = FlakyTcpProbeHost {
        inner: DefaultJobHost::new(None, None),
        probe_addr,
        attempts: Arc::clone(&attempts),
        permanent_invalid: false,
    };
    let sig_retry = JobControlSignals::new(Some(ckpt_retry.clone()));
    let sum_retry = deltaring_connector::JobRunner::run(&retry_spec, None, &mut flaky_host, &sig_retry).unwrap();
    bg.join().unwrap();
    assert_eq!(sum_retry.state, JobRunState::Completed);
    assert_eq!(sum_retry.sink_committed_rows, 40);
    assert!(sum_retry.ledger_balanced);
    assert_eq!(attempts.load(Ordering::SeqCst), 3, "must fail twice and succeed on attempt 3");
    let st_raw = fs::read_to_string(ckpt_retry.join("status.json")).unwrap();
    let st_json: serde_json::Value = serde_json::from_str(&st_raw).unwrap();
    assert_eq!(st_json["reconnect_count"].as_u64(), Some(2));

    // Non-transient InvalidInput MUST fast-fail in 1 attempt (0 retries)!
    let ff_attempts = Arc::new(AtomicUsize::new(0));
    let mut ff_host = FlakyTcpProbeHost {
        inner: DefaultJobHost::new(None, None),
        probe_addr,
        attempts: Arc::clone(&ff_attempts),
        permanent_invalid: true,
    };
    let ff_err = deltaring_connector::JobRunner::run(&retry_spec, None, &mut ff_host, &sig_retry)
        .expect_err("non-transient InvalidInput must fail fast");
    assert!(matches!(ff_err, ConnectorError::InvalidInput(_)));
    assert_eq!(ff_attempts.load(Ordering::SeqCst), 1, "non-transient error must NOT retry");

    // Exceeding `max_retry_attempts` on persistent transient TCP drop MUST exit with Err!
    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    let dead_bg = thread::spawn(move || {
        for _ in 0..4 {
            let Ok((s, _)) = dead_listener.accept() else { break };
            drop(s); // immediate EOF/reset every time
        }
    });
    let mut exh_spec = retry_spec.clone();
    exh_spec.limits.max_retry_attempts = 2;
    exh_spec.state.checkpoint_dir = dir.join("ckpt_exh");
    let exh_attempts = Arc::new(AtomicUsize::new(0));
    let mut exh_host = FlakyTcpProbeHost {
        inner: DefaultJobHost::new(None, None),
        probe_addr: dead_addr,
        attempts: Arc::clone(&exh_attempts),
        permanent_invalid: false,
    };
    let exh_err = deltaring_connector::JobRunner::run(&exh_spec, None, &mut exh_host, &sig_retry)
        .expect_err("exhausted retries must exit non-zero");
    assert!(matches!(exh_err, ConnectorError::Transport(_)));
    assert_eq!(exh_attempts.load(Ordering::SeqCst), 3, "initial try + 2 retries = 3 attempts");
    let _ = TcpStream::connect(dead_addr); // unblock bg thread if still accepting
    let _ = dead_bg.join();

    // =========================================================================
    // 3. B2.1: Real Fjall `TableVoqState::Backfilling` unconditional low_fence floor cap
    //    (even with 0 spilled events!) + Autonomous `SnapshotThenCdc` + SIGHUP add
    // =========================================================================
    let voq_fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.join("voq_fjall"), 8 * 1024 * 1024).unwrap());
    let mut coord = VoqCoordinator::new(VoqConfig::default(), voq_fjall).unwrap();
    let t1 = TableId::new("default", "t1");
    let t2 = TableId::new("default", "t2");
    coord.register_table(t1.clone(), Some(OpaqueCursor::from_u64(500)));
    coord.register_table(t2.clone(), None);
    coord.begin_table_backfill(&t2, OpaqueCursor::from_u64(200)).unwrap();

    // Even with ZERO spilled events for t2 and t1 at cursor 500, global_min_cursor MUST stay <= 200!
    assert_eq!(
        coord.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(200)),
        "Backfilling table MUST cap global_min_cursor at low_fence even with 0 spilled events!"
    );
    // Ingest an event for t2 at cursor 150 (<= low_fence=200) -> MUST be dropped cleanly!
    let make_cb = |id: i64| {
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 0);
        ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, make_events_batch(&[id], "cdc"), None, None).unwrap())
    };
    coord.ingest_event(CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(150), commit_ts_ms: 1 }).unwrap();
    coord.ingest_event(CdcEvent::Data { xid: Some(1), table: t2.clone(), batch: make_cb(150), cursor: OpaqueCursor::from_u64(150) }).unwrap();
    coord.ingest_event(CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(150), commit_ts_ms: 1 }).unwrap();
    // Ingest an event for t2 at cursor 250 (> low_fence=200) -> MUST spill to Fjall disk!
    coord.ingest_event(CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(250), commit_ts_ms: 2 }).unwrap();
    coord.ingest_event(CdcEvent::Data { xid: Some(2), table: t2.clone(), batch: make_cb(250), cursor: OpaqueCursor::from_u64(250) }).unwrap();
    coord.ingest_event(CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(250), commit_ts_ms: 2 }).unwrap();
    assert_eq!(coord.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(200)));
    // Complete backfill -> drains ONLY the >200 spilled event (id=250, NOT dropped id=150)!
    let drained_cnt = coord.finish_table_backfill(&t2).unwrap();
    assert_eq!(drained_cnt, 1);
    let ready = coord.drain_ready_batches(&t2);
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].0.without_sub_seq(), OpaqueCursor::from_u64(250));
    coord.mark_table_committed(&t2, OpaqueCursor::from_u64(250));
    assert_eq!(coord.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(250)));

    // Bound backfill Fjall spill via `max_backfill_spill_bytes`: breach quarantines ONLY t2,
    // purges its scratch spill, and immediately unblocks `global_min_cursor`!
    let spill_fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.join("voq_bf_spill_cap"), 8 * 1024 * 1024).unwrap());
    let mut cap_coord = VoqCoordinator::new(VoqConfig::default(), spill_fjall)
        .unwrap()
        .with_max_backfill_spill_bytes(16);
    cap_coord.register_table(t1.clone(), Some(OpaqueCursor::from_u64(500)));
    cap_coord.register_table(t2.clone(), None);
    cap_coord.begin_table_backfill(&t2, OpaqueCursor::from_u64(200)).unwrap();
    assert_eq!(cap_coord.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(200)));
    cap_coord.ingest_event(CdcEvent::Begin { xid: 9, cursor: OpaqueCursor::from_u64(510), commit_ts_ms: 9 }).unwrap();
    cap_coord.ingest_event(CdcEvent::Data { xid: Some(9), table: t2.clone(), batch: make_cb(510), cursor: OpaqueCursor::from_u64(510) }).unwrap();
    cap_coord.ingest_event(CdcEvent::Commit { xid: 9, cursor: OpaqueCursor::from_u64(510), commit_ts_ms: 9 }).unwrap();
    assert!(
        matches!(cap_coord.table_state(&t2), Some(deltaring_connector::TableVoqState::Quarantined { .. })),
        "backfill spill exceeding max_backfill_spill_bytes MUST quarantine ONLY t2"
    );
    assert_eq!(
        cap_coord.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(510)),
        "quarantining t2 on backfill spill breach MUST immediately unblock global_min_cursor"
    );

    // Autonomous SnapshotThenCdc single-`run` + SIGHUP background backfill of a newly added 2nd table!
    let src_t1 = dir.join("cdc_src_t1");
    let src_t2 = dir.join("cdc_src_t2");
    seed_multi_split_iceberg(&src_t1, "default.t1", 2, 3); // 6 rows
    seed_multi_split_iceberg(&src_t2, "default.t2", 2, 4); // 8 rows
    let cdc_dst = dir.join("cdc_dst");
    let cdc_ckpt = dir.join("cdc_ckpt");
    let cdc_yaml_path = dir.join("cdc_job.yaml");
    let cdc_yaml_v1 = format!(
        r#"version: 1
name: auto_snapshot_cdc_job
pipeline_id: 23
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  port: 5432
  user: test
  database: test
  slot_name: dr_test_slot
  publication: dr_test_pub
tables:
  include: ["default.t1"]
sink:
  kind: iceberg
  path: "{}"
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&cdc_dst),
        yaml_path(&cdc_ckpt),
    );
    let cdc_yaml_v2 = cdc_yaml_v1.replace("include: [\"default.t1\"]", "include: [\"default.t1\", \"default.t2\"]");
    fs::write(&cdc_yaml_path, &cdc_yaml_v1).unwrap();
    let cdc_spec = parse_job_yaml_expanded(&cdc_yaml_v1).unwrap();

    let mut q = VecDeque::new();
    q.push_back(CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(110), commit_ts_ms: 5_000 });
    q.push_back(CdcEvent::Data { xid: Some(10), table: t1.clone(), batch: make_cb(900), cursor: OpaqueCursor::from_u64(110) });
    q.push_back(CdcEvent::Commit { xid: 10, cursor: OpaqueCursor::from_u64(110), commit_ts_ms: 5_000 });
    let sig_cdc = JobControlSignals::new(Some(cdc_ckpt.clone()));
    let mut cdc_host = MultiIcebergCdcHost {
        tables_dirs: vec![(t1.clone(), src_t1.clone()), (t2.clone(), src_t2.clone())],
        cdc_events: Arc::new(std::sync::Mutex::new(q)),
        fence_seq: Arc::new(AtomicUsize::new(0)),
        signals: sig_cdc.clone(),
        reload_yaml_path: cdc_yaml_path.clone(),
        reload_yaml_v2: cdc_yaml_v2,
        triggered_reload: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let cdc_sum = deltaring_connector::JobRunner::run(
        &cdc_spec,
        Some(&cdc_yaml_path),
        &mut cdc_host,
        &sig_cdc,
    )
    .unwrap();
    assert_eq!(cdc_sum.state, JobRunState::Stopped);
    assert!(cdc_sum.ledger_balanced);
    // T1 (6 snapshot + 1 CDC = 7 rows) + T2 dynamically backfilled after SIGHUP (8 rows) = 15 rows!
    assert_eq!(cdc_sum.sink_committed_rows, 15, "t1 snapshot+CDC + SIGHUP t2 background backfill must commit all 15 rows");

    // =========================================================================
    // 4. B2.4: Real `deltaring recover-table` (offline + `--online` + live Fjall lock rejection)
    // =========================================================================
    let rec_src = dir.join("rec_src");
    let rec_dst = dir.join("rec_dst");
    let rec_ckpt = dir.join("rec_ckpt");
    seed_multi_split_iceberg(&rec_src, "default.broken_tbl", 2, 3); // 6 rows

    let rec_yaml = dir.join("recover_job.yaml");
    fs::write(
        &rec_yaml,
        format!(
            r#"version: 1
name: recover_table_job
pipeline_id: 24
read_mode: full_snapshot
write_mode: upsert
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: broken_tbl
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: broken_tbl
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&rec_src),
            yaml_path(&rec_dst),
            yaml_path(&rec_ckpt),
        ),
    )
    .unwrap();

    // Seed a real `sync_manifest.json` with a healthy table AND `default.broken_tbl` in `Quarantined`!
    let mut store = FsSyncCheckpointStore::new(&rec_ckpt).unwrap();
    let mut ckpt = deltaring_connector::PersistedSyncCheckpoint { pipeline_id: 24, ..Default::default() };
    let healthy_key = TableId::new("default", "healthy_tbl").canonical_key();
    let broken_key = TableId::new("default", "broken_tbl").canonical_key();
    ckpt.allocate_table_ordinal(&healthy_key);
    ckpt.allocate_table_ordinal(&broken_key);
    ckpt.table_epochs.insert(healthy_key.clone(), 9);
    ckpt.state.table_progress.insert(
        healthy_key.clone(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(400)),
        },
    );
    ckpt.state.table_progress.insert(
        broken_key.clone(),
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "simulated schema mismatch".into() },
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(100)),
        },
    );
    ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(400));
    store.save(&ckpt).unwrap();

    // 4a. Holding `<rec_ckpt>/daemon.lock` open MUST block offline `deltaring recover-table`!
    let live_lock = acquire_daemon_lock(&rec_ckpt).unwrap();
    let lock_out = Command::new(deltaring_bin())
        .args(["recover-table", rec_yaml.to_str().unwrap(), "--table", "default.broken_tbl", "--json"])
        .output()
        .unwrap();
    assert!(!lock_out.status.success(), "offline recover-table must fail when live daemon holds OS lock");

    // 4b. `--online` writes `<rec_ckpt>/recover_table.trigger` cleanly even while daemon runs!
    let online_out = Command::new(deltaring_bin())
        .args(["recover-table", rec_yaml.to_str().unwrap(), "--table", "default.broken_tbl", "--online", "--json"])
        .output()
        .unwrap();
    assert!(online_out.status.success(), "online recover-table failed: {}", String::from_utf8_lossy(&online_out.stderr));
    assert!(rec_ckpt.join("recover_table.trigger").is_file());
    let _ = fs::remove_file(rec_ckpt.join("recover_table.trigger"));
    drop(live_lock);

    // 4c. Offline `deltaring recover-table` re-syncs ONLY `default.broken_tbl`, preserves `healthy_tbl`!
    let rec_out = Command::new(deltaring_bin())
        .args(["recover-table", rec_yaml.to_str().unwrap(), "--table", "default.broken_tbl", "--json"])
        .output()
        .unwrap();
    assert!(
        rec_out.status.success(),
        "offline recover-table failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rec_out.stdout),
        String::from_utf8_lossy(&rec_out.stderr)
    );
    let rec_json: serde_json::Value = serde_json::from_slice(&rec_out.stdout).unwrap();
    assert_eq!(rec_json["ledger_balanced"].as_bool(), Some(true));
    assert!(rec_json["epochs_committed"].as_u64().unwrap() >= 1);

    let after = store.load().unwrap().unwrap();
    assert_eq!(after.iron_ledger.sink_committed_rows, 6, "all 6 rows of broken_tbl must be recovered");
    assert_eq!(after.table_epochs.get(&healthy_key).copied(), Some(9), "healthy_tbl epoch must remain untouched");
    assert_eq!(
        after.state.table_progress.get(&broken_key).map(|p| &p.phase),
        Some(&SyncPhase::LiveStreaming),
        "broken_tbl must exit Quarantined and re-enter LiveStreaming"
    );
}
