//! Bounded Subprocess Stdin Writer & Drop-Kill Guard for [`super::ChildProcessSidecarTransport`].

use std::io::{self, BufWriter};
use std::process::{Child, ChildStdin};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::bridges::ipc_sidecar::{SidecarError, SidecarFrame, SidecarFrameWriter};
use crate::model::ConnectorError;

pub(crate) struct SignalOnDrop(pub(crate) SyncSender<()>);

impl Drop for SignalOnDrop {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

pub(crate) fn join_thread_bounded(
    handle: Option<JoinHandle<()>>,
    done: Option<Receiver<()>>,
    deadline: Instant,
) {
    let Some(h) = handle else { return };
    if done.is_none_or(|rx| rx.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_ok())
    {
        let _ = h.join();
    }
}

pub(crate) fn broken_pipe_err(msg: &'static str) -> SidecarError {
    SidecarError::Io(io::Error::new(io::ErrorKind::BrokenPipe, msg))
}

/// Ensures a freshly spawned child process is killed and reaped if setup returns `Err`.
pub(crate) struct KillChildOnDrop(Option<Child>);

impl KillChildOnDrop {
    pub(crate) fn new(child: Child) -> Self {
        Self(Some(child))
    }

    pub(crate) fn as_mut(&mut self) -> Option<&mut Child> {
        self.0.as_mut()
    }

    pub(crate) fn disarm(mut self) -> Child {
        self.0.take().expect("KillChildOnDrop already disarmed")
    }
}

impl Drop for KillChildOnDrop {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

enum StdinCmd {
    Write(SidecarFrame, SyncSender<Result<(), SidecarError>>),
    Flush(SyncSender<Result<(), SidecarError>>),
}

/// Dedicated bounded stdin writer thread so a stalled child never blocks host RPC timeouts.
pub(crate) struct ChildStdinWriter {
    tx: Option<SyncSender<StdinCmd>>,
    thread: Option<JoinHandle<()>>,
    done: Option<Receiver<()>>,
}

impl ChildStdinWriter {
    pub(crate) fn spawn(stdin: ChildStdin, max_frame_bytes: usize) -> Result<Self, ConnectorError> {
        let (tx, rx) = mpsc::sync_channel::<StdinCmd>(1);
        let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);
        let thread = thread::Builder::new()
            .name("deltaring-sidecar-stdin".into())
            .spawn(move || {
                let _done = SignalOnDrop(done_tx);
                let mut writer =
                    SidecarFrameWriter::with_max_frame_bytes(BufWriter::new(stdin), max_frame_bytes);
                while let Ok(cmd) = rx.recv() {
                    let (res, reply) = match cmd {
                        StdinCmd::Write(frame, r) => (writer.write_frame(&frame), r),
                        StdinCmd::Flush(r) => (writer.flush(), r),
                    };
                    let failed = res.is_err();
                    let _ = reply.try_send(res);
                    if failed {
                        break;
                    }
                }
            })
            .map_err(|e| ConnectorError::Transport(format!("spawn sidecar stdin writer: {e}")))?;
        Ok(Self { tx: Some(tx), thread: Some(thread), done: Some(done_rx) })
    }

    pub(crate) fn write_frame(
        &mut self,
        frame: &SidecarFrame,
        timeout: Duration,
        check_rss: &mut impl FnMut() -> Result<(), SidecarError>,
    ) -> Result<(), SidecarError> {
        self.send_and_wait(|rtx| StdinCmd::Write(frame.clone(), rtx), timeout, check_rss)
    }

    pub(crate) fn flush(
        &mut self,
        timeout: Duration,
        check_rss: &mut impl FnMut() -> Result<(), SidecarError>,
    ) -> Result<(), SidecarError> {
        self.send_and_wait(StdinCmd::Flush, timeout, check_rss)
    }

    fn send_and_wait(
        &mut self,
        make_cmd: impl FnOnce(SyncSender<Result<(), SidecarError>>) -> StdinCmd,
        timeout: Duration,
        check_rss: &mut impl FnMut() -> Result<(), SidecarError>,
    ) -> Result<(), SidecarError> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(broken_pipe_err("sidecar stdin writer closed"));
        };
        let (rtx, rrx) = mpsc::sync_channel::<Result<(), SidecarError>>(1);
        match tx.try_send(make_cmd(rtx)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return Err(SidecarError::Timeout(timeout)),
            Err(TrySendError::Disconnected(_)) => {
                return Err(broken_pipe_err("sidecar stdin thread exited"));
            }
        }
        let deadline = Instant::now() + timeout;
        loop {
            check_rss()?;
            let now = Instant::now();
            if now >= deadline {
                return Err(SidecarError::Timeout(timeout));
            }
            let slice = (deadline - now).min(Duration::from_millis(50));
            match rrx.recv_timeout(slice) {
                Ok(res) => return res,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(broken_pipe_err("sidecar stdin thread exited"));
                }
            }
        }
    }

    pub(crate) fn close_channel(&mut self) {
        let _ = self.tx.take();
    }

    pub(crate) fn join_bounded(&mut self, deadline: Instant) {
        self.close_channel();
        join_thread_bounded(self.thread.take(), self.done.take(), deadline);
    }
}

impl Drop for ChildStdinWriter {
    fn drop(&mut self) {
        self.close_channel();
    }
}
