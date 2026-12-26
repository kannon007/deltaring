//! Bounded Sidecar Transport Abstractions (`SidecarLimits`, `ChildProcessSidecarTransport`,
//! `StreamSidecarTransport`) — `#![forbid(unsafe_code)]`, env-allowlist, stderr flood guard,
//! `50ms`-sliced RPC timeout kill, and Linux `/proc/<pid>/status` RSS enforcement.

use std::collections::VecDeque;
use std::io::{BufReader, BufWriter, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::bridges::ipc_sidecar::{
    SidecarError, SidecarFrame, SidecarFrameReader, SidecarFrameWriter,
    DEFAULT_MAX_SIDECAR_FRAME_BYTES,
};
use crate::bridges::sidecar_rpc::{SidecarControlReq, SidecarWriteKind};
use crate::model::{ConnectorError, TableId};
use crate::sink_api::SinkWriteOp;

pub const DEFAULT_SIDECAR_RPC_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_SIDECAR_MAX_RESPAWNS: u64 = 5;
pub const DEFAULT_SIDECAR_MAX_STDERR_BYTES: usize = 64 * 1024;
pub const DEFAULT_SIDECAR_MAX_MEMORY_BYTES: u64 = 512 * 1024 * 1024;
const RSS_CHECK_INTERVAL: Duration = Duration::from_millis(250);
const TERMINATE_JOIN_TIMEOUT: Duration = Duration::from_millis(250);

struct SignalOnDrop(SyncSender<()>);
impl Drop for SignalOnDrop { fn drop(&mut self) { let _ = self.0.try_send(()); } }

fn join_thread_bounded(handle: Option<JoinHandle<()>>, done: Option<Receiver<()>>, deadline: Instant) {
    let Some(h) = handle else { return };
    if done.is_none_or(|rx| rx.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_ok()) {
        let _ = h.join();
    }
}

/// Encodes a [`SinkWriteOp`] into its sidecar control request + Arrow IPC [`DeltaBatch`].
pub(crate) fn encode_write_op_request(
    table: &TableId,
    op: SinkWriteOp<'_>,
) -> Result<(SidecarControlReq, DeltaBatch), ConnectorError> {
    let wrap_rb = |rb: &arrow_array::RecordBatch| -> Result<DeltaBatch, ConnectorError> {
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rb.num_rows() as u32), rb.clone(), None, None)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))
    };
    let (kind, qb, row_kinds, changed_cols_mask, partition) = match op {
        SinkWriteOp::OrderedChangelog(cb) => (
            SidecarWriteKind::OrderedChangelog, cb.batch.clone(),
            cb.row_kinds.as_ref().map(|s| s.to_vec()), cb.changed_cols_mask.clone(), None,
        ),
        SinkWriteOp::Upsert { batch, changed_cols_mask } => {
            (SidecarWriteKind::Upsert, wrap_rb(batch)?, None, changed_cols_mask.map(|m| m.to_vec()), None)
        }
        SinkWriteOp::DeleteByKey(b) => (SidecarWriteKind::DeleteByKey, wrap_rb(b)?, None, None, None),
        SinkWriteOp::DeleteExactRows(b) => (SidecarWriteKind::DeleteExactRows, wrap_rb(b)?, None, None, None),
        SinkWriteOp::Append(b) => (SidecarWriteKind::Append, wrap_rb(b)?, None, None, None),
        SinkWriteOp::OverwritePartition { partition, batch } => {
            (SidecarWriteKind::OverwritePartition, wrap_rb(batch)?, None, None, Some(partition.to_string()))
        }
    };
    Ok((SidecarControlReq::WriteOp { table: table.clone(), kind, row_kinds, changed_cols_mask, partition }, qb))
}

pub fn default_sidecar_env_allowlist() -> Vec<String> {
    ["PATH", "LANG", "LC_ALL", "TZ", "TMPDIR", "TMP", "TEMP", "SYSTEMROOT", "COMSPEC"]
        .into_iter().map(str::to_string).collect()
}

/// OS-level resource, timeout, stderr, respawn, and env-allowlist bounds for sidecar workers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SidecarLimits {
    pub rpc_timeout: Duration,
    pub max_frame_bytes: usize,
    pub max_memory_bytes: Option<u64>,
    pub max_respawns: u64,
    pub max_stderr_bytes: usize,
    pub env_allowlist: Vec<String>,
    pub extra_envs: Vec<(String, String)>,
}

impl Default for SidecarLimits {
    fn default() -> Self {
        Self {
            rpc_timeout: DEFAULT_SIDECAR_RPC_TIMEOUT,
            max_frame_bytes: DEFAULT_MAX_SIDECAR_FRAME_BYTES,
            max_memory_bytes: Some(DEFAULT_SIDECAR_MAX_MEMORY_BYTES),
            max_respawns: DEFAULT_SIDECAR_MAX_RESPAWNS,
            max_stderr_bytes: DEFAULT_SIDECAR_MAX_STDERR_BYTES,
            env_allowlist: default_sidecar_env_allowlist(),
            extra_envs: Vec::new(),
        }
    }
}

pub trait SidecarTransport: Send {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError>;
    fn flush(&mut self) -> Result<(), SidecarError>;
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError>;
    fn terminate(&mut self);
}

pub struct ChildProcessSidecarTransport {
    child: Child,
    rx: Option<Receiver<Result<Option<SidecarFrame>, SidecarError>>>,
    reader_thread: Option<JoinHandle<()>>,
    reader_done: Option<Receiver<()>>,
    stderr_thread: Option<JoinHandle<()>>,
    stderr_done: Option<Receiver<()>>,
    stderr_tail: Arc<Mutex<VecDeque<u8>>>,
    writer: Option<SidecarFrameWriter<BufWriter<ChildStdin>>>,
    rpc_timeout: Duration,
    max_memory_bytes: Option<u64>,
    last_rss_check: Option<Instant>,
    terminated: bool,
}

impl ChildProcessSidecarTransport {
    pub fn spawn(cmd: &mut Command) -> Result<Self, ConnectorError> {
        Self::spawn_with_limits(cmd, &SidecarLimits::default(), false)
    }

    pub fn spawn_bounded(cmd: &mut Command, limits: &SidecarLimits) -> Result<Self, ConnectorError> {
        Self::spawn_with_limits(cmd, limits, true)
    }

    fn spawn_with_limits(
        cmd: &mut Command,
        limits: &SidecarLimits,
        apply_env_isolation: bool,
    ) -> Result<Self, ConnectorError> {
        if apply_env_isolation {
            cmd.env_clear();
            for key in &limits.env_allowlist {
                if let Ok(val) = std::env::var(key) {
                    cmd.env(key, val);
                }
            }
            for (k, v) in &limits.extra_envs {
                cmd.env(k, v);
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0000_0200);
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| ConnectorError::Transport(format!("spawn sidecar failed: {e}")))?;
        let stdin = child.stdin.take().ok_or_else(|| ConnectorError::Transport("missing sidecar stdin".into()))?;
        let stdout = child.stdout.take().ok_or_else(|| ConnectorError::Transport("missing sidecar stdout".into()))?;
        let stderr = child.stderr.take();

        let (tx, rx) = mpsc::sync_channel::<Result<Option<SidecarFrame>, SidecarError>>(4);
        let (r_done_tx, r_done_rx) = mpsc::sync_channel::<()>(1);
        let max_frame = limits.max_frame_bytes.max(1024);
        let reader_thread = thread::Builder::new()
            .name("deltaring-sidecar-stdout".into())
            .spawn(move || {
                let _done = SignalOnDrop(r_done_tx);
                let mut rdr = SidecarFrameReader::with_max_frame_bytes(BufReader::new(stdout), max_frame);
                loop {
                    let res = rdr.read_frame();
                    let stop = matches!(res, Ok(None) | Err(_));
                    if tx.send(res).is_err() || stop {
                        break;
                    }
                }
            })
            .map_err(|e| ConnectorError::Transport(format!("spawn sidecar stdout reader: {e}")))?;

        let stderr_tail = Arc::new(Mutex::new(VecDeque::new()));
        let stderr_cap = limits.max_stderr_bytes;
        let (mut stderr_thread, mut stderr_done) = (None, None);
        if let Some(mut err_pipe) = stderr {
            let tail = Arc::clone(&stderr_tail);
            let (e_done_tx, e_done_rx) = mpsc::sync_channel::<()>(1);
            if let Ok(h) = thread::Builder::new()
                .name("deltaring-sidecar-stderr".into())
                .spawn(move || {
                    let _done = SignalOnDrop(e_done_tx);
                    let mut buf = [0u8; 2048];
                    while let Ok(n) = err_pipe.read(&mut buf) {
                        if n == 0 {
                            break;
                        }
                        if stderr_cap > 0 {
                            let mut guard = tail.lock().unwrap_or_else(|p| p.into_inner());
                            for &b in &buf[..n] {
                                if guard.len() >= stderr_cap {
                                    guard.pop_front();
                                }
                                guard.push_back(b);
                            }
                        }
                    }
                })
            {
                stderr_thread = Some(h);
                stderr_done = Some(e_done_rx);
            }
        }

        Ok(Self {
            child,
            rx: Some(rx),
            reader_thread: Some(reader_thread),
            reader_done: Some(r_done_rx),
            stderr_thread,
            stderr_done,
            stderr_tail,
            writer: Some(SidecarFrameWriter::with_max_frame_bytes(BufWriter::new(stdin), max_frame)),
            rpc_timeout: limits.rpc_timeout.max(Duration::from_millis(10)),
            max_memory_bytes: limits.max_memory_bytes,
            last_rss_check: None,
            terminated: false,
        })
    }

    pub fn captured_stderr(&self) -> String {
        let g = self.stderr_tail.lock().unwrap_or_else(|p| p.into_inner());
        let bytes: Vec<u8> = g.iter().copied().collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn check_rss_limit(&mut self) -> Result<(), SidecarError> {
        let Some(limit) = self.max_memory_bytes else { return Ok(()); };
        let now = Instant::now();
        if self.last_rss_check.is_some_and(|prev| now.duration_since(prev) < RSS_CHECK_INTERVAL) {
            return Ok(());
        }
        self.last_rss_check = Some(now);
        if let Some(rss) = read_child_rss_bytes(self.child.id()) {
            if rss > limit {
                self.terminate();
                return Err(SidecarError::MemoryLimitExceeded { rss_bytes: rss, limit_bytes: limit });
            }
        }
        Ok(())
    }
}

impl SidecarTransport for ChildProcessSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        self.check_rss_limit()?;
        let Some(w) = self.writer.as_mut() else {
            return Err(SidecarError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "sidecar transport terminated",
            )));
        };
        w.write_frame(frame)
    }
    fn flush(&mut self) -> Result<(), SidecarError> {
        let Some(w) = self.writer.as_mut() else {
            return Err(SidecarError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "sidecar transport terminated",
            )));
        };
        w.flush()
    }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        let deadline = Instant::now() + self.rpc_timeout;
        loop {
            self.check_rss_limit()?;
            let now = Instant::now();
            if now >= deadline {
                self.terminate();
                return Err(SidecarError::Timeout(self.rpc_timeout));
            }
            let slice = (deadline - now).min(Duration::from_millis(50));
            let Some(rx) = self.rx.as_ref() else {
                return Ok(None);
            };
            match rx.recv_timeout(slice) {
                Ok(res) => return res,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return Ok(None),
            }
        }
    }
    fn terminate(&mut self) {
        if !self.terminated {
            self.terminated = true;
            let _ = self.writer.take();
            let _ = self.rx.take();
            let _ = self.child.kill();
            let _ = self.child.wait();
            let deadline = Instant::now() + TERMINATE_JOIN_TIMEOUT;
            join_thread_bounded(self.reader_thread.take(), self.reader_done.take(), deadline);
            join_thread_bounded(self.stderr_thread.take(), self.stderr_done.take(), deadline);
        }
    }
}

impl Drop for ChildProcessSidecarTransport {
    fn drop(&mut self) {
        self.terminate();
    }
}

#[cfg(target_os = "linux")]
fn read_child_rss_bytes(pid: u32) -> Option<u64> {
    let raw = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb.saturating_mul(1024));
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn read_child_rss_bytes(_pid: u32) -> Option<u64> {
    None
}

/// Builds a bounded subprocess [`SidecarSpawner`] applying `env_clear()`, env allowlist,
/// stderr flood cap, RPC timeout kill, and RSS enforcement.
pub fn build_command_spawner(
    program: String,
    args: Vec<String>,
    limits: SidecarLimits,
) -> SidecarSpawner {
    Box::new(move || {
        let mut cmd = Command::new(&program);
        cmd.args(&args);
        Ok(Box::new(ChildProcessSidecarTransport::spawn_bounded(&mut cmd, &limits)?))
    })
}

pub struct StreamSidecarTransport<R: Read + Send, W: Write + Send> {
    reader: SidecarFrameReader<R>,
    writer: SidecarFrameWriter<W>,
}

impl<R: Read + Send, W: Write + Send> StreamSidecarTransport<R, W> {
    pub fn new(reader: R, writer: W) -> Self {
        Self {
            reader: SidecarFrameReader::new(reader),
            writer: SidecarFrameWriter::new(writer),
        }
    }
}

impl<R: Read + Send, W: Write + Send> SidecarTransport for StreamSidecarTransport<R, W> {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        self.writer.write_frame(frame)
    }
    fn flush(&mut self) -> Result<(), SidecarError> {
        self.writer.flush()
    }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.reader.read_frame()
    }
    fn terminate(&mut self) {}
}

pub type SidecarSpawner = Box<dyn FnMut() -> Result<Box<dyn SidecarTransport>, ConnectorError> + Send>;
