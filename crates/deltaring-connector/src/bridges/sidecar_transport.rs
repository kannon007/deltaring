//! Sidecar Transport Abstractions (`ChildProcessSidecarTransport` & `StreamSidecarTransport`).

use std::io::{BufReader, BufWriter, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use crate::bridges::ipc_sidecar::{SidecarError, SidecarFrame, SidecarFrameReader, SidecarFrameWriter};
use crate::model::ConnectorError;

pub trait SidecarTransport: Send {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError>;
    fn flush(&mut self) -> Result<(), SidecarError>;
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError>;
    fn terminate(&mut self);
}

pub struct ChildProcessSidecarTransport {
    child: Child,
    reader: SidecarFrameReader<BufReader<ChildStdout>>,
    writer: SidecarFrameWriter<BufWriter<ChildStdin>>,
    terminated: bool,
}

impl ChildProcessSidecarTransport {
    pub fn spawn(cmd: &mut Command) -> Result<Self, ConnectorError> {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| ConnectorError::Transport(format!("spawn sidecar failed: {e}")))?;
        let stdin = child.stdin.take().ok_or_else(|| ConnectorError::Transport("missing sidecar stdin".into()))?;
        let stdout = child.stdout.take().ok_or_else(|| ConnectorError::Transport("missing sidecar stdout".into()))?;
        Ok(Self {
            child,
            reader: SidecarFrameReader::new(BufReader::new(stdout)),
            writer: SidecarFrameWriter::new(BufWriter::new(stdin)),
            terminated: false,
        })
    }
}

impl SidecarTransport for ChildProcessSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        self.writer.write_frame(frame)
    }
    fn flush(&mut self) -> Result<(), SidecarError> {
        self.writer.flush()
    }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.reader.read_frame()
    }
    fn terminate(&mut self) {
        if !self.terminated {
            self.terminated = true;
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Drop for ChildProcessSidecarTransport {
    fn drop(&mut self) {
        self.terminate();
    }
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
