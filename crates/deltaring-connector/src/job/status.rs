//! Single-Job Signal Control, Atomic `status.json` Persistence & Concise Exit Summary.

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use deltaring_state::CheckpointMirrorStats;
use serde::{Deserialize, Serialize};

static STATUS_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

use crate::model::ConnectorError;
use crate::runner::{PipelineStageTimings, SyncIronLedger};

pub const EXIT_CODE_OK: u8 = 0;
pub const EXIT_CODE_FATAL: u8 = 1;
pub const EXIT_CODE_CONFIG: u8 = 2;
pub const EXIT_CODE_INTERRUPTED: u8 = 130;

/// Cooperative OS signal + consume-once file-trigger bridge for single-job execution.
///
/// L3 (`bins/deltaringd`) binds real OS signals (`SIGTERM`/`SIGINT`/`SIGHUP` on Unix;
/// `CTRL_C`/`CTRL_BREAK`/`CTRL_CLOSE` on Windows) directly to `shutdown` and `reload`.
/// Optional `<checkpoint_dir>/stop.trigger` & `<checkpoint_dir>/reload.trigger` files provide
/// exact cross-platform hot-reload and headless-service control on Windows and containers.
#[derive(Clone, Debug)]
pub struct JobControlSignals {
    shutdown: Arc<AtomicBool>,
    reload: Arc<AtomicBool>,
    trigger_dir: Option<PathBuf>,
}

impl Default for JobControlSignals {
    fn default() -> Self { Self::new(None) }
}

impl JobControlSignals {
    pub fn new(trigger_dir: Option<PathBuf>) -> Self {
        Self {
            shutdown: Arc::new(AtomicBool::new(false)),
            reload: Arc::new(AtomicBool::new(false)),
            trigger_dir,
        }
    }

    pub fn shutdown_flag(&self) -> Arc<AtomicBool> { Arc::clone(&self.shutdown) }
    pub fn reload_flag(&self) -> Arc<AtomicBool> { Arc::clone(&self.reload) }
    pub fn request_shutdown(&self) { self.shutdown.store(true, Ordering::Release); }
    pub fn request_reload(&self) { self.reload.store(true, Ordering::Release); }

    pub fn stop_trigger_path(&self) -> Option<PathBuf> {
        self.trigger_dir.as_ref().map(|d| d.join("stop.trigger"))
    }
    pub fn reload_trigger_path(&self) -> Option<PathBuf> {
        self.trigger_dir.as_ref().map(|d| d.join("reload.trigger"))
    }
    pub fn recover_table_trigger_path(&self) -> Option<PathBuf> {
        self.trigger_dir.as_ref().map(|d| d.join("recover_table.trigger"))
    }

    /// Returns `true` if shutdown was signaled via OS signal or consume-once `stop.trigger`.
    pub fn poll_shutdown(&self) -> Result<bool, ConnectorError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Ok(true);
        }
        if let Some(path) = self.stop_trigger_path() {
            if consume_trigger(&path)? {
                self.shutdown.store(true, Ordering::Release);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Consumes and returns `true` if reload was signaled via `SIGHUP` or `reload.trigger`.
    pub fn take_reload(&self) -> Result<bool, ConnectorError> {
        let mut triggered = self.reload.swap(false, Ordering::AcqRel);
        if let Some(path) = self.reload_trigger_path() {
            if consume_trigger(&path)? {
                triggered = true;
            }
        }
        Ok(triggered)
    }
    /// Consumes and returns any queued table names from `<checkpoint_dir>/recover_table.trigger`.
    pub fn take_recover_table_requests(&self) -> Result<Vec<String>, ConnectorError> {
        let Some(path) = self.recover_table_trigger_path() else {
            return Ok(Vec::new());
        };
        let raw = match fs::read_to_string(&path) {
            Ok(s) => s,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(ConnectorError::Io(e)),
        };
        let _ = consume_trigger(&path)?;
        Ok(raw
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect())
    }
}
/// Atomically consumes a trigger file by removing it BEFORE acting, ignoring ONLY `NotFound`.
fn consume_trigger(path: &Path) -> Result<bool, ConnectorError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(ConnectorError::Io(e)),
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobRunState {
    Starting,
    Backfilling,
    Streaming,
    PausedBackpressure,
    Reconnecting,
    Completed,
    Stopped,
    Interrupted,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobStatus {
    pub version: u32,
    pub pid: u32,
    pub job_name: String,
    pub pipeline_id: u32,
    pub read_mode: String,
    pub state: JobRunState,
    pub committed_epoch: u64,
    pub global_min_cursor: Option<String>,
    pub active_tables: Vec<String>,
    pub quarantined_tables: Vec<String>,
    #[serde(default)]
    pub backfilling_tables: Vec<String>,
    pub iron_ledger: SyncIronLedger,
    #[serde(default)]
    pub reconnect_count: u64,
    pub wasm_generation: u64,
    pub reload_generation: u64,
    pub last_reload_latency_us: Option<u64>,
    pub last_reload_error: Option<String>,
    #[serde(default)]
    pub last_event_lag_ms: Option<u64>,
    #[serde(default)]
    pub rss_bytes: u64,
    #[serde(default)]
    pub rss_limit_bytes: u64,
    #[serde(default)]
    pub disk_free_bytes: Option<u64>,
    #[serde(default)]
    pub stage_timings: PipelineStageTimings,
    #[serde(default)]
    pub checkpoint_mirror: CheckpointMirrorStats,
    pub last_error: Option<String>,
    pub updated_at_unix_ms: u64,
}

impl JobStatus {
    pub fn new(job_name: String, pipeline_id: u32, read_mode: &str, state: JobRunState) -> Self {
        Self {
            version: 1,
            pid: std::process::id(),
            job_name,
            pipeline_id,
            read_mode: read_mode.to_string(),
            state,
            committed_epoch: 0,
            global_min_cursor: None,
            active_tables: Vec::new(),
            quarantined_tables: Vec::new(),
            backfilling_tables: Vec::new(),
            iron_ledger: SyncIronLedger::default(),
            reconnect_count: 0,
            wasm_generation: 0,
            reload_generation: 0,
            last_reload_latency_us: None,
            last_reload_error: None,
            last_event_lag_ms: None,
            rss_bytes: 0,
            rss_limit_bytes: 0,
            disk_free_bytes: None,
            stage_timings: PipelineStageTimings::default(),
            checkpoint_mirror: CheckpointMirrorStats::default(),
            last_error: None,
            updated_at_unix_ms: unix_now_ms(),
        }
    }

    pub fn touch_timestamp(&mut self) {
        self.updated_at_unix_ms = unix_now_ms();
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Atomically writes `<checkpoint_dir>/status.json` via unique temp-file + atomic rename without
/// blocking `sync_all` fsync (pure observability telemetry; durable state lives in `sync_manifest.json`).
pub fn write_status_atomic(checkpoint_dir: &Path, status: &mut JobStatus) -> Result<(), ConnectorError> {
    status.touch_timestamp();
    let bytes = serde_json::to_vec_pretty(status)
        .map_err(|e| ConnectorError::Protocol(format!("serialize status.json: {e}")))?;
    fs::create_dir_all(checkpoint_dir)?;
    let dst = checkpoint_dir.join("status.json");
    let seq = STATUS_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = checkpoint_dir.join(format!(".status.json.{}.{seq}.tmp", std::process::id()));
    let write_res = (|| -> std::io::Result<()> {
        let mut f = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(&bytes)
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(ConnectorError::Io(e));
    }
    if let Err(e) = fs::rename(&tmp, &dst) {
        let _ = fs::remove_file(&tmp);
        return Err(ConnectorError::Io(e));
    }
    Ok(())
}

/// Concise single-line JSON exit summary emitted to stdout on job completion/stop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobExitSummary {
    pub job: String,
    pub mode: String,
    pub state: JobRunState,
    pub exit_code: u8,
    pub tables_completed: usize,
    pub epochs_committed: u64,
    pub splits_committed: usize,
    pub source_rows: u64,
    pub synthesized_rows: u64,
    pub sink_committed_rows: u64,
    pub filtered_rows: u64,
    pub aux_dlq_rows: u64,
    pub ledger_balanced: bool,
    pub elapsed_ms: u64,
}

impl JobExitSummary {
    #[allow(clippy::too_many_arguments)]
    pub fn from_ledger(
        job: String,
        mode: &str,
        state: JobRunState,
        exit_code: u8,
        tables_completed: usize,
        epochs_committed: u64,
        splits_committed: usize,
        ledger: &SyncIronLedger,
        elapsed_ms: u64,
    ) -> Self {
        Self {
            job,
            mode: mode.to_string(),
            state,
            exit_code,
            tables_completed,
            epochs_committed,
            splits_committed,
            source_rows: ledger.source_rows,
            synthesized_rows: ledger.synthesized_rows,
            sink_committed_rows: ledger.sink_committed_rows,
            filtered_rows: ledger.filtered_rows,
            aux_dlq_rows: ledger.aux_dlq_rows,
            ledger_balanced: ledger.verify_conservation().is_ok(),
            elapsed_ms,
        }
    }
}
