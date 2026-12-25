//! Dual-Thread Bounded-Queue Wrapper for Multiplexed CDC Streams (`BufferedCdcStream`).
//!
//! Decouples source WAL reading/decoding from downstream sink execution using pure `std::thread`
//! and `std::sync::{Mutex, Condvar}` (zero `tokio`, `#![forbid(unsafe_code)]`), providing immediate
//! sub-microsecond backpressure wakeup and deadlock-free `CtrlCmd` / `ack_cursor` handling.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor, TableSpec,
};

/// Default bounded channel capacity for decoupled CDC prefetching.
pub const DEFAULT_CDC_BUFFER_CAPACITY: usize = 64;
/// Minimum bounded channel capacity to ensure meaningful read/write overlap.
pub const MIN_CDC_BUFFER_CAPACITY: usize = 4;

const IDLE_CTRL_WAIT_INTERVAL: Duration = Duration::from_millis(1);

enum CtrlCmd {
    RegisterTable { spec: TableSpec, reply: mpsc::SyncSender<Result<(), ConnectorError>> },
    FenceCursor { reply: mpsc::SyncSender<Result<CursorFence, ConnectorError>> },
}

struct SharedState {
    queue: VecDeque<Result<CdcEvent, ConnectorError>>,
    ctrl: VecDeque<CtrlCmd>,
    pending_ack: Option<OpaqueCursor>,
    terminal_err: Option<ConnectorError>,
    consumer_dropped: bool,
    reader_exited: bool,
    reader_waiting: bool,
    consumer_waiting: bool,
}

struct SharedChannel {
    capacity: usize,
    mu: Mutex<SharedState>,
    wake_consumer: Condvar,
    wake_reader: Condvar,
}

impl SharedChannel {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            mu: Mutex::new(SharedState {
                queue: VecDeque::with_capacity(capacity),
                ctrl: VecDeque::new(),
                pending_ack: None,
                terminal_err: None,
                consumer_dropped: false,
                reader_exited: false,
                reader_waiting: false,
                consumer_waiting: false,
            }),
            wake_consumer: Condvar::new(),
            wake_reader: Condvar::new(),
        }
    }

    #[inline] fn notify_reader(&self, st: &mut SharedState) { if st.reader_waiting { st.reader_waiting = false; self.wake_reader.notify_one(); } }
    #[inline] fn notify_consumer(&self, st: &mut SharedState) { if st.consumer_waiting { st.consumer_waiting = false; self.wake_consumer.notify_one(); } }
}

struct ReaderExitGuard { shared: Arc<SharedChannel> }

impl Drop for ReaderExitGuard {
    fn drop(&mut self) {
        let mut st = self.shared.mu.lock().unwrap_or_else(|e| e.into_inner());
        st.reader_exited = true;
        st.ctrl.clear();
        self.shared.wake_consumer.notify_all();
    }
}

/// Generic dual-thread bounded-queue wrapper for any [`MultiplexedCdcStream`].
///
/// Lazily spawns the background reader thread on the first `next_event()` call, caps buffered
/// events to `capacity.max(4)`, coalesces `ack_cursor`, wakes the reader immediately on slot
/// release, and handles synchronous control commands without deadlocking under backpressure.
pub struct BufferedCdcStream<S: MultiplexedCdcStream + Send + 'static> {
    inner: Option<S>,
    capacity: usize,
    poll_timeout: Duration,
    shared: Option<Arc<SharedChannel>>,
    delivered_terminal_err: bool,
    handle: Option<JoinHandle<()>>,
}

impl<S: MultiplexedCdcStream + Send + 'static> BufferedCdcStream<S> {
    /// Wraps `inner` with a bounded prefetch queue of size `capacity.max(4)`.
    pub fn new(inner: S, capacity: usize, poll_timeout: Duration) -> Self {
        Self {
            inner: Some(inner),
            capacity: capacity.max(MIN_CDC_BUFFER_CAPACITY),
            poll_timeout,
            shared: None,
            delivered_terminal_err: false,
            handle: None,
        }
    }

    /// Returns `true` once the background reader thread has been lazily spawned.
    pub fn is_started(&self) -> bool { self.handle.is_some() }

    fn ensure_started(&mut self) -> Result<(), ConnectorError> {
        if self.handle.is_some() { return Ok(()); }
        let inner = self.inner.take().ok_or_else(|| {
            ConnectorError::Transport("buffered cdc stream already closed or failed to start".into())
        })?;
        let shared = Arc::new(SharedChannel::new(self.capacity));
        let worker_shared = Arc::clone(&shared);
        let handle = thread::Builder::new()
            .name("dr-cdc-reader".into())
            .spawn(move || reader_loop(inner, worker_shared))
            .map_err(|e| ConnectorError::Transport(format!("spawn dr-cdc-reader: {e}")))?;
        self.shared = Some(shared);
        self.handle = Some(handle);
        Ok(())
    }

    fn handle_reader_exited(&mut self, terminal: Option<ConnectorError>) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(err) = terminal {
            self.delivered_terminal_err = true;
            return Err(err);
        }
        if self.delivered_terminal_err {
            return Ok(None);
        }
        self.delivered_terminal_err = true;
        if let Some(h) = self.handle.take() {
            if h.join().is_err() {
                return Err(ConnectorError::Transport("cdc reader thread panicked".into()));
            }
        }
        if let Some(shared) = self.shared.as_ref() {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(err) = st.terminal_err.take() {
                return Err(err);
            }
        }
        Err(ConnectorError::Transport("cdc reader thread exited unexpectedly".into()))
    }

    fn call_ctrl<T>(&self, op: &str, build: impl FnOnce(mpsc::SyncSender<Result<T, ConnectorError>>) -> CtrlCmd) -> Result<T, ConnectorError> {
        let shared = self.shared.as_ref().ok_or_else(|| ConnectorError::Transport("cdc reader control channel unavailable".into()))?;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            if st.reader_exited {
                return Err(ConnectorError::Transport("cdc reader thread exited".into()));
            }
            st.ctrl.push_back(build(reply_tx));
            shared.notify_reader(&mut st);
        }
        reply_rx.recv().map_err(|_| ConnectorError::Transport(format!("cdc reader dropped {op} reply")))?
    }
}

impl<S: MultiplexedCdcStream + Send + 'static> MultiplexedCdcStream for BufferedCdcStream<S> {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        if let Some(inner) = self.inner.as_mut() { return inner.fence_cursor(); }
        self.call_ctrl("fence_cursor", |reply| CtrlCmd::FenceCursor { reply })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if self.delivered_terminal_err && self.shared.is_some() && self.handle.is_none() {
            return Ok(None);
        }
        self.ensure_started()?;
        let Some(shared) = self.shared.clone() else { return Ok(None); };
        let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
        let mut deadline: Option<Instant> = None;
        loop {
            if let Some(item) = st.queue.pop_front() {
                shared.notify_reader(&mut st);
                drop(st);
                return match item {
                    Ok(ev) => Ok(Some(ev)),
                    Err(e) => {
                        self.delivered_terminal_err = true;
                        Err(e)
                    }
                };
            }
            if st.reader_exited {
                let err = st.terminal_err.take();
                drop(st);
                return self.handle_reader_exited(err);
            }
            let dl = *deadline.get_or_insert_with(|| Instant::now() + self.poll_timeout);
            let Some(rem) = dl.checked_duration_since(Instant::now()) else {
                return Ok(None);
            };
            if rem.is_zero() {
                return Ok(None);
            }
            st.consumer_waiting = true;
            let (guard, timeout_res) = shared.wake_consumer.wait_timeout(st, rem).unwrap_or_else(|e| e.into_inner());
            st = guard;
            st.consumer_waiting = false;
            if timeout_res.timed_out() && st.queue.is_empty() && !st.reader_exited {
                return Ok(None);
            }
        }
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(inner) = self.inner.as_mut() { return inner.ack_cursor(min_committed); }
        if let Some(shared) = self.shared.as_ref() {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_ack = Some(min_committed.clone());
            shared.notify_reader(&mut st);
        }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        if let Some(inner) = self.inner.as_mut() { return inner.register_table_schema(spec); }
        self.call_ctrl("register_table_schema", |reply| CtrlCmd::RegisterTable { spec: spec.clone(), reply })
    }
}

impl<S: MultiplexedCdcStream + Send + 'static> Drop for BufferedCdcStream<S> {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            st.consumer_dropped = true;
            st.queue.clear();
            st.reader_waiting = false;
            shared.wake_reader.notify_all();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn record_terminal_err(st: &mut SharedState, err: ConnectorError) {
    if st.terminal_err.is_none() { st.terminal_err = Some(err); }
}

fn handle_ctrl_cmd<S: MultiplexedCdcStream>(inner: &mut S, cmd: CtrlCmd) {
    match cmd {
        CtrlCmd::RegisterTable { spec, reply } => { let _ = reply.send(inner.register_table_schema(&spec)); }
        CtrlCmd::FenceCursor { reply } => { let _ = reply.send(inner.fence_cursor()); }
    }
}

/// Drains pending `ack_cursor` and `CtrlCmd` while holding no lock during `inner` I/O.
/// Returns `false` if the consumer dropped or `ack_cursor` returned a fatal error.
fn flush_ack_and_ctrl<S: MultiplexedCdcStream>(inner: &mut S, shared: &SharedChannel) -> bool {
    loop {
        let (ack, cmd, dropped) = {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            (st.pending_ack.take(), st.ctrl.pop_front(), st.consumer_dropped)
        };
        if dropped {
            return false;
        }
        if let Some(cur) = ack {
            if let Err(err) = inner.ack_cursor(&cur) {
                let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
                record_terminal_err(&mut st, err);
                shared.notify_consumer(&mut st);
                return false;
            }
        }
        if let Some(cmd) = cmd {
            handle_ctrl_cmd(inner, cmd);
            continue;
        }
        return true;
    }
}

fn reader_loop<S: MultiplexedCdcStream>(mut inner: S, shared: Arc<SharedChannel>) {
    let _exit_guard = ReaderExitGuard { shared: Arc::clone(&shared) };
    loop {
        if !flush_ack_and_ctrl(&mut inner, &shared) {
            break;
        }
        match inner.next_event() {
            Ok(Some(ev)) => {
                if !push_with_backpressure(&mut inner, &shared, Ok(ev)) {
                    break;
                }
            }
            Ok(None) => {
                if !flush_ack_and_ctrl(&mut inner, &shared) {
                    break;
                }
                let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
                if st.consumer_dropped {
                    break;
                }
                if st.ctrl.is_empty() && st.pending_ack.is_none() {
                    st.reader_waiting = true;
                    let (mut guard, _) = shared
                        .wake_reader
                        .wait_timeout(st, IDLE_CTRL_WAIT_INTERVAL)
                        .unwrap_or_else(|e| e.into_inner());
                    guard.reader_waiting = false;
                }
            }
            Err(err) => {
                let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
                if !st.consumer_dropped {
                    if st.queue.len() < shared.capacity {
                        st.queue.push_back(Err(err));
                    } else {
                        record_terminal_err(&mut st, err);
                    }
                    shared.notify_consumer(&mut st);
                }
                break;
            }
        }
    }
    let last_ack = {
        let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
        if st.consumer_dropped { None } else { st.pending_ack.take() }
    };
    if let Some(cur) = last_ack {
        if let Err(err) = inner.ack_cursor(&cur) {
            let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            if !st.consumer_dropped {
                record_terminal_err(&mut st, err);
                shared.notify_consumer(&mut st);
            }
        }
    }
}

fn push_with_backpressure<S: MultiplexedCdcStream>(
    inner: &mut S,
    shared: &SharedChannel,
    item: Result<CdcEvent, ConnectorError>,
) -> bool {
    let mut item = Some(item);
    let mut st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        if st.consumer_dropped {
            if let Some(Err(e)) = item.take() {
                record_terminal_err(&mut st, e);
            }
            return false;
        }
        if let Some(cur) = st.pending_ack.take() {
            drop(st);
            if let Err(err) = inner.ack_cursor(&cur) {
                let mut g = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
                record_terminal_err(&mut g, err);
                shared.notify_consumer(&mut g);
                return false;
            }
            st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            continue;
        }
        if let Some(cmd) = st.ctrl.pop_front() {
            drop(st);
            handle_ctrl_cmd(inner, cmd);
            st = shared.mu.lock().unwrap_or_else(|e| e.into_inner());
            continue;
        }
        if st.queue.len() < shared.capacity {
            st.queue.push_back(item.take().expect("pending item"));
            shared.notify_consumer(&mut st);
            return true;
        }
        // Channel full: sleep on Condvar and wake immediately when consumer pops, acks, sends CtrlCmd, or drops.
        st.reader_waiting = true;
        st = shared.wake_reader.wait(st).unwrap_or_else(|e| e.into_inner());
        st.reader_waiting = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Instant;

    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::TableId;

    #[derive(Default)]
    struct MockState {
        fence_calls: AtomicUsize,
        produced_events: AtomicUsize,
        acks: Mutex<Vec<OpaqueCursor>>,
        registered: Mutex<Vec<TableId>>,
        dropped: AtomicBool,
    }

    struct MockCdcStream {
        events: VecDeque<Result<Option<CdcEvent>, ConnectorError>>,
        per_event_delay: Duration,
        state: Arc<MockState>,
    }

    impl MockCdcStream {
        fn with_commits(count: usize, per_event_delay: Duration) -> (Self, Arc<MockState>) {
            let events = (1..=count as u64)
                .map(|i| {
                    Ok(Some(CdcEvent::Commit {
                        xid: i,
                        cursor: OpaqueCursor::from_u64(i),
                        commit_ts_ms: i as i64 * 10,
                    }))
                })
                .collect();
            let state = Arc::new(MockState::default());
            (Self { events, per_event_delay, state: Arc::clone(&state) }, state)
        }
    }

    impl Drop for MockCdcStream {
        fn drop(&mut self) {
            self.state.dropped.store(true, Ordering::Release);
        }
    }

    impl MultiplexedCdcStream for MockCdcStream {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            self.state.fence_calls.fetch_add(1, Ordering::AcqRel);
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(42) })
        }

        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
            if !self.per_event_delay.is_zero() {
                thread::sleep(self.per_event_delay);
            }
            match self.events.pop_front() {
                Some(Ok(Some(ev))) => {
                    self.state.produced_events.fetch_add(1, Ordering::AcqRel);
                    Ok(Some(ev))
                }
                Some(other) => other,
                None => Ok(None),
            }
        }

        fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
            self.state.acks.lock().unwrap().push(min_committed.clone());
            Ok(())
        }

        fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
            self.state.registered.lock().unwrap().push(spec.id.clone());
            Ok(())
        }
    }

    fn dummy_table_spec(name: &str) -> TableSpec {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        TableSpec::new(TableId::new("public", name), schema, vec!["id".into()])
    }

    #[test]
    fn lazy_start_and_sync_fence_cursor() {
        let (mock, state) = MockCdcStream::with_commits(3, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 8, Duration::from_millis(20));

        assert!(!buf.is_started());
        let fence = buf.fence_cursor().unwrap();
        assert_eq!(fence.cursor().to_u64(), Some(42));
        assert_eq!(state.fence_calls.load(Ordering::Acquire), 1);
        assert!(!buf.is_started(), "fence_cursor must not spawn background reader");
        assert_eq!(state.produced_events.load(Ordering::Acquire), 0);

        let ev = buf.next_event().unwrap().expect("first commit");
        assert!(buf.is_started());
        assert!(matches!(ev, CdcEvent::Commit { xid: 1, .. }));
    }

    #[test]
    fn bounded_backpressure_caps_prefetched_events() {
        let (mock, state) = MockCdcStream::with_commits(100, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(20));

        let first = buf.next_event().unwrap().expect("event 1");
        assert!(matches!(first, CdcEvent::Commit { xid: 1, .. }));
        thread::sleep(Duration::from_millis(30));

        // 1 consumed + up to 4 in bounded channel + 1 held by reader in backpressure retry.
        let produced = state.produced_events.load(Ordering::Acquire);
        assert!(produced <= 6, "expected bounded prefetch <= 6, got {produced}");
        assert!(produced >= 5, "expected reader to fill bounded channel, got {produced}");
    }

    #[test]
    fn reader_and_consumer_overlap_concurrently() {
        let (mock, _state) = MockCdcStream::with_commits(8, Duration::from_millis(12));
        let mut buf = BufferedCdcStream::new(mock, 8, Duration::from_millis(50));

        let start = Instant::now();
        let mut seen = 0usize;
        while seen < 8 {
            if buf.next_event().unwrap().is_some() {
                seen += 1;
                thread::sleep(Duration::from_millis(12));
            }
        }
        let elapsed = start.elapsed();
        // Serial execution would take >= 8 * 24ms = 192ms; overlapped should be much faster.
        assert!(
            elapsed < Duration::from_millis(185),
            "expected read/consume overlap (<185ms), took {elapsed:?}"
        );
    }

    #[test]
    fn ack_cursor_passthrough_before_and_after_start() {
        let (mock, state) = MockCdcStream::with_commits(4, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(20));

        buf.ack_cursor(&OpaqueCursor::from_u64(10)).unwrap();
        assert_eq!(state.acks.lock().unwrap().last().and_then(OpaqueCursor::to_u64), Some(10));

        assert!(buf.next_event().unwrap().is_some());
        buf.ack_cursor(&OpaqueCursor::from_u64(20)).unwrap();
        buf.ack_cursor(&OpaqueCursor::from_u64(30)).unwrap();

        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            if state.acks.lock().unwrap().last().and_then(OpaqueCursor::to_u64) == Some(30) {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(state.acks.lock().unwrap().last().and_then(OpaqueCursor::to_u64), Some(30));
    }

    #[test]
    fn dynamic_register_table_schema_works_even_under_backpressure() {
        let (mock, state) = MockCdcStream::with_commits(50, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(20));

        // Pre-start registration goes synchronously to inner.
        buf.register_table_schema(&dummy_table_spec("t_pre")).unwrap();
        assert!(!buf.is_started());

        // Start and let the bounded channel fill completely.
        assert!(buf.next_event().unwrap().is_some());
        thread::sleep(Duration::from_millis(25));

        // Dynamic registration while reader is backpressured must not deadlock.
        buf.register_table_schema(&dummy_table_spec("t_live")).unwrap();

        let registered = state.registered.lock().unwrap().clone();
        assert_eq!(
            registered,
            vec![TableId::new("public", "t_pre"), TableId::new("public", "t_live")]
        );
    }

    #[test]
    fn propagates_reader_errors_in_order() {
        let state = Arc::new(MockState::default());
        let mut events = VecDeque::new();
        events.push_back(Ok(Some(CdcEvent::Commit {
            xid: 1,
            cursor: OpaqueCursor::from_u64(1),
            commit_ts_ms: 100,
        })));
        events.push_back(Err(ConnectorError::Transport("wal socket closed".into())));
        let mock = MockCdcStream { events, per_event_delay: Duration::ZERO, state };
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(20));

        assert!(matches!(buf.next_event().unwrap(), Some(CdcEvent::Commit { xid: 1, .. })));
        let err = buf.next_event().unwrap_err();
        assert!(err.to_string().contains("wal socket closed"), "unexpected err: {err}");
        // Subsequent poll after reader exits returns Ok(None) cleanly.
        assert!(buf.next_event().unwrap().is_none());
    }

    #[test]
    fn drop_gracefully_joins_backpressured_reader_thread() {
        let (mock, state) = MockCdcStream::with_commits(500, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(20));

        assert!(buf.next_event().unwrap().is_some());
        thread::sleep(Duration::from_millis(25));
        assert!(!state.dropped.load(Ordering::Acquire));

        drop(buf);
        assert!(
            state.dropped.load(Ordering::Acquire),
            "inner stream must be dropped when reader thread joins on Drop"
        );
    }

    struct FailingAckCdcStream {
        remaining: u64,
        fail_ack: bool,
        panic_on_next: bool,
    }

    impl MultiplexedCdcStream for FailingAckCdcStream {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(1) })
        }

        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
            if self.panic_on_next {
                panic!("simulated reader crash");
            }
            if self.remaining == 0 {
                return Ok(None);
            }
            let x = 100 - self.remaining + 1;
            self.remaining -= 1;
            Ok(Some(CdcEvent::Commit {
                xid: x,
                cursor: OpaqueCursor::from_u64(x),
                commit_ts_ms: x as i64,
            }))
        }

        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> {
            if self.fail_ack {
                Err(ConnectorError::Transport("ack_cursor replication slot broken".into()))
            } else {
                Ok(())
            }
        }

        fn register_table_schema(&mut self, _: &TableSpec) -> Result<(), ConnectorError> {
            Ok(())
        }
    }

    #[test]
    fn ack_cursor_error_under_full_channel_surfaces_instead_of_silent_none() {
        let stream = FailingAckCdcStream { remaining: 50, fail_ack: true, panic_on_next: false };
        let mut buf = BufferedCdcStream::new(stream, 4, Duration::from_millis(20));

        // Start and let the bounded channel fill completely before triggering ack failure.
        assert!(buf.next_event().unwrap().is_some());
        thread::sleep(Duration::from_millis(30));
        buf.ack_cursor(&OpaqueCursor::from_u64(1)).unwrap();
        thread::sleep(Duration::from_millis(30));

        let mut saw_err = None;
        for _ in 0..16 {
            match buf.next_event() {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("must not silently turn ack_cursor failure into Ok(None)"),
                Err(e) => {
                    saw_err = Some(e);
                    break;
                }
            }
        }
        let err = saw_err.expect("expected ack_cursor error to surface");
        assert!(err.to_string().contains("ack_cursor replication slot broken"), "unexpected: {err}");
    }

    #[test]
    fn reader_thread_panic_surfaces_as_error_not_silent_none() {
        let stream = FailingAckCdcStream { remaining: 1, fail_ack: false, panic_on_next: true };
        let mut buf = BufferedCdcStream::new(stream, 4, Duration::from_millis(50));

        let err = buf.next_event().unwrap_err();
        assert!(err.to_string().contains("panicked"), "unexpected err: {err}");
    }

    #[test]
    fn backpressure_immediate_wakeup_has_no_polling_sleep_penalty() {
        let (mock, _state) = MockCdcStream::with_commits(400, Duration::ZERO);
        let mut buf = BufferedCdcStream::new(mock, 4, Duration::from_millis(50));

        let start = Instant::now();
        let mut seen = 0usize;
        while seen < 400 {
            if buf.next_event().unwrap().is_some() {
                seen += 1;
            }
        }
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(200),
            "immediate condvar wakeup should drain 400 backpressured events quickly, took {elapsed:?}"
        );
    }
}
