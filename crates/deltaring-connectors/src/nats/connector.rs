//! NATS JetStream Batch/CDC Source & Deduplicated Transactional Sink (`nats::connector`).
//!
//! - [`NatsJetStreamSource`]: `SourceMetadata + SplitEnumerator + SplitReader` using ephemeral
//!   ordered pull consumers (`ack_policy: "none"`, `opt_start_seq = start_seq`) for zero premature `+ACK`.
//! - [`NatsJetStreamCdcStream`]: `MultiplexedCdcStream` continuous pull with 1-bit `dlq_mask`,
//!   `BTreeMap<u64, String>` unacked tracking, monotonic `commit_xid`-keyed deferred `+ACK`, and
//!   gap-safe `committed_watermark` + bounded `seen_committed` so filtered-subject gaps and
//!   out-of-order redeliveries never drop data, leak memory, or prematurely `+ACK` uncommitted batches.
//! - [`NatsJetStreamSink`]: re-exported from `nats::sink`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, NamespaceFilter, NatsSourceConfig,
    OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::formats::{build_stream_codec, StreamFormatCodec};

use super::jetstream::JetStreamClient;
pub use super::sink::NatsJetStreamSink;
use super::wire::NatsConnectOptions;
pub use super::NatsJetStreamCursor;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NatsSplitEnumState { next_seq: u64, end_seq_incl: u64, next_split_id: u64 }

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NatsSplitPayload { stream: String, durable_consumer: String, start_seq: u64, end_seq_incl: u64, max_msgs: usize }

pub struct NatsJetStreamSource {
    cfg: NatsSourceConfig, pipeline_id: u32, table_id: TableId,
    js: JetStreamClient, codec: Arc<dyn StreamFormatCodec>, schema: SchemaRef,
    incremental_from_seq: Option<u64>, last_stream_seq: u64, epoch_counter: u64,
}

impl NatsJetStreamSource {
    pub fn from_config(cfg: &NatsSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let (codec, schema) = build_stream_codec(&cfg.format)?;
        let mut js = JetStreamClient::connect(&NatsConnectOptions::from_source(cfg))?;
        let _ = js.stream_info(&cfg.stream)?;
        let tbl = cfg.table.clone().unwrap_or_else(|| cfg.stream.clone());
        Ok(Self {
            cfg: cfg.clone(), pipeline_id, table_id: TableId::new(cfg.namespace.clone(), tbl),
            js, codec, schema, incremental_from_seq: None, last_stream_seq: 0, epoch_counter: 1,
        })
    }

    pub fn open_cdc_stream(
        cfg: &NatsSourceConfig, pipeline_id: u32, tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>, poll_timeout: Duration,
    ) -> Result<NatsJetStreamCdcStream, ConnectorError> {
        cfg.validate()?;
        let (codec, default_schema) = build_stream_codec(&cfg.format)?;
        let (resume_safe_seq, resume_emitted_seq, resume_sub_seq) = match resume_cursor {
            Some(c) if !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty() => {
                let parsed = NatsJetStreamCursor::from_opaque(c, &cfg.stream)?;
                let sub = if parsed.same_wm_sub_seq > 0 {
                    parsed.same_wm_sub_seq
                } else if c.raw_bytes().len() == 8 {
                    c.sub_seq()
                } else {
                    0
                };
                (parsed.effective_resume_seq(), parsed.last_stream_seq, sub)
            }
            _ => (0, 0, 0),
        };
        let start_seq = (resume_safe_seq > 0).then(|| resume_safe_seq.saturating_add(1));
        let mut js = JetStreamClient::connect(&NatsConnectOptions::from_source(cfg))?;
        let cinfo = js.ensure_pull_consumer(&cfg.stream, &cfg.durable_consumer, &cfg.subject, cfg.ack_wait_ms, start_seq)?;
        let mut init_wm = if resume_safe_seq > 0 {
            resume_safe_seq
        } else {
            js.stream_info(&cfg.stream).ok().map_or(0, |si| si.first_seq.saturating_sub(1))
        };
        if cinfo.delivered_stream_seq > 0 {
            init_wm = init_wm.min(cinfo.ack_floor_stream_seq);
        }
        let init_emitted_wm = resume_emitted_seq.max(init_wm);
        let init_sub_seq = if resume_emitted_seq > 0 { resume_sub_seq } else { 0 };
        let default_tid = TableId::new(cfg.namespace.clone(), cfg.table.clone().unwrap_or_else(|| cfg.stream.clone()));
        let table_id = tables.first().map(|t| t.id.clone()).unwrap_or(default_tid);
        let table_schemas = tables.iter().map(|t| (t.id.clone(), Arc::clone(&t.schema))).collect();
        Ok(NatsJetStreamCdcStream {
            cfg: cfg.clone(), pipeline_id, table_id, js, codec, default_schema, table_schemas,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            emitted_watermark: init_emitted_wm, committed_watermark: init_wm, max_committed_seq: init_wm,
            same_wm_sub_seq: init_sub_seq, seen_in_flight: BTreeSet::new(), seen_committed: BTreeSet::new(),
            unacked: BTreeMap::new(), pending_commit_seqs: VecDeque::new(),
            pending_events: VecDeque::new(), next_xid: 1, next_epoch: 1,
        })
    }
}

impl SourceMetadata for NatsJetStreamSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true, supports_exported_snapshot: false,
            emits_full_before_image: false, emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let _ = self.js.stream_info(&self.cfg.stream)?;
        if let Some(ref nss) = filter.namespaces {
            if !nss.iter().any(|n| n == &self.table_id.namespace) { return Ok(Vec::new()); }
        }
        Ok(vec![self.table_id.clone()])
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(table.clone(), Arc::clone(&self.schema), self.cfg.pk_columns.clone()))
    }
}

impl SplitEnumerator for NatsJetStreamSource {
    fn next_split(&mut self, _spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let mut state: NatsSplitEnumState = match cursor {
            Some(c) if !c.0.is_empty() => serde_json::from_slice(&c.0).map_err(|e| ConnectorError::InvalidInput(format!("bad NATS split cursor: {e}")))?,
            _ => {
                let info = self.js.stream_info(&self.cfg.stream)?;
                let first = info.first_seq.max(1);
                let start = self.incremental_from_seq.map_or(first, |s| s.saturating_add(1).max(first));
                if info.messages == 0 || info.last_seq == 0 || start > info.last_seq { return Ok(None); }
                NatsSplitEnumState { next_seq: start, end_seq_incl: info.last_seq, next_split_id: 1 }
            }
        };
        if state.next_seq > state.end_seq_incl { return Ok(None); }
        let chunk_end = state.next_seq.saturating_add((target_rows.max(1) as u64).saturating_sub(1)).min(state.end_seq_incl);
        let payload = serde_json::to_vec(&NatsSplitPayload {
            stream: self.cfg.stream.clone(), durable_consumer: self.cfg.durable_consumer.clone(),
            start_seq: state.next_seq, end_seq_incl: chunk_end, max_msgs: (chunk_end - state.next_seq + 1) as usize,
        }).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let split_id = state.next_split_id.max(1);
        state.next_seq = chunk_end.saturating_add(1);
        state.next_split_id = split_id.saturating_add(1);
        let next_cur = SplitCursor(serde_json::to_vec(&state).map_err(|e| ConnectorError::Protocol(e.to_string()))?);
        Ok(Some((SplitDesc { split_id, payload }, next_cur)))
    }

    fn incremental_high_water(&mut self, _table: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let info = self.js.stream_info(&self.cfg.stream)?;
        Ok(Some(NatsJetStreamCursor::new(&self.cfg.stream, info.last_seq).to_opaque()?))
    }

    fn configure_incremental_from(&mut self, _table: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        self.incremental_from_seq = match since {
            Some(c) if !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty() => Some(NatsJetStreamCursor::from_opaque(c, &self.cfg.stream)?.last_stream_seq),
            _ => None,
        };
        Ok(())
    }

    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        let st: NatsSplitEnumState = serde_json::from_slice(&cursor.0).ok()?;
        NatsJetStreamCursor::new(&self.cfg.stream, st.next_seq.saturating_sub(1)).to_opaque().ok()
    }
}

impl SplitReader for NatsJetStreamSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let info: NatsSplitPayload = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::InvalidInput(format!("bad NATS split payload: {e}")))?;
        // Use an ephemeral ordered pull consumer (ack_policy: "none", opt_start_seq = start_seq)
        // so read_split NEVER prematurely +ACKs messages on a durable consumer before sink commit.
        let ephem_consumer = self.js.create_ephemeral_pull_consumer(&info.stream, &self.cfg.subject, info.start_seq)?;
        let (mut collected, mut max_seq) = (Vec::new(), 0u64);
        let pull_res = (|| -> Result<(), ConnectorError> {
            while collected.len() < info.max_msgs {
                let want = (info.max_msgs - collected.len()).min(self.cfg.batch_size.max(1));
                let pulled = self.js.pull_batch(&info.stream, &ephem_consumer, want, Duration::from_millis(250), true)?;
                if pulled.is_empty() { break; }
                let mut hit_bound = false;
                for m in pulled {
                    if m.stream_seq > 0 && m.stream_seq > info.end_seq_incl {
                        hit_bound = true;
                    } else if m.stream_seq == 0 || m.stream_seq >= info.start_seq {
                        max_seq = max_seq.max(m.stream_seq);
                        collected.push(m);
                    }
                }
                if hit_bound || max_seq >= info.end_seq_incl { break; }
            }
            Ok(())
        })();
        let _ = self.js.delete_consumer(&info.stream, &ephem_consumer);
        pull_res?;
        if collected.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let slices: Vec<(&[u8], i64)> = collected.iter().map(|m| (m.payload.as_slice(), m.timestamp_ms)).collect();
        let ep = self.epoch_counter;
        self.epoch_counter = self.epoch_counter.saturating_add(1);
        let cb = self.codec.decode_batch(&slices, &spec.schema, self.pipeline_id, 1, ep)?;
        self.last_stream_seq = self.last_stream_seq.max(max_seq);
        Ok(Box::new(std::iter::once(Ok(cb.batch))))
    }
}

pub struct NatsJetStreamCdcStream {
    cfg: NatsSourceConfig, pipeline_id: u32, table_id: TableId,
    js: JetStreamClient, codec: Arc<dyn StreamFormatCodec>,
    default_schema: SchemaRef, table_schemas: BTreeMap<TableId, SchemaRef>,
    poll_timeout: Duration, emitted_watermark: u64, committed_watermark: u64, max_committed_seq: u64,
    same_wm_sub_seq: u32, seen_in_flight: BTreeSet<u64>, seen_committed: BTreeSet<u64>,
    unacked: BTreeMap<u64, String>, pending_commit_seqs: VecDeque<(u64, u64, u32, u64, Vec<u64>)>,
    pending_events: VecDeque<CdcEvent>, next_xid: u64, next_epoch: u64,
}

impl NatsJetStreamCdcStream {
    pub fn emitted_seq(&self) -> u64 { self.emitted_watermark }
    pub fn acked_seq(&self) -> u64 { self.committed_watermark }
    pub fn seen_committed_len(&self) -> usize { self.seen_committed.len() }

    fn compute_safe_resume_seq(&self) -> u64 {
        let mut w = self.committed_watermark;
        while self.seen_committed.contains(&(w.saturating_add(1)))
            || self.seen_in_flight.contains(&(w.saturating_add(1)))
        {
            w = w.saturating_add(1);
        }
        w
    }
}

impl MultiplexedCdcStream for NatsJetStreamCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let info = self.js.stream_info(&self.cfg.stream)?;
        let cur = NatsJetStreamCursor::new(&self.cfg.stream, info.last_seq.max(self.emitted_watermark)).to_opaque()?;
        Ok(CursorFence::DrainedWatermark { cursor: cur })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.pending_events.pop_front() { return Ok(Some(ev)); }
        let pulled = self.js.pull_batch(&self.cfg.stream, &self.cfg.durable_consumer, self.cfg.batch_size, self.poll_timeout, false)?;
        if pulled.is_empty() { return Ok(None); }
        let (mut fresh, mut redelivered_acks) = (Vec::with_capacity(pulled.len()), Vec::new());
        for m in pulled {
            let seq = m.stream_seq;
            if seq > 0 && (seq <= self.committed_watermark || self.seen_committed.contains(&seq)) {
                if let Some(r) = m.ack_reply { redelivered_acks.push(r); }
            } else if seq > 0 && self.seen_in_flight.contains(&seq) {
                if let Some(r) = m.ack_reply { self.unacked.insert(seq, r); }
            } else {
                fresh.push(m);
            }
        }
        if !redelivered_acks.is_empty() { let _ = self.js.ack_batch(&redelivered_acks); }
        if fresh.is_empty() { return Ok(None); }

        let slices: Vec<(&[u8], i64)> = fresh.iter().map(|m| (m.payload.as_slice(), m.timestamp_ms)).collect();
        let schema = self.table_schemas.get(&self.table_id).cloned().unwrap_or_else(|| Arc::clone(&self.default_schema));
        let ep = self.next_epoch;
        let batch = match self.codec.decode_batch(&slices, &schema, self.pipeline_id, 1, ep) {
            Ok(b) => b,
            Err(e) => {
                let nak_replies: Vec<String> = fresh.iter().filter_map(|m| m.ack_reply.clone()).collect();
                if !nak_replies.is_empty() { let _ = self.js.nak_batch(&nak_replies); }
                return Err(e);
            }
        };

        let (mut max_ts, mut batch_max_seq, mut batch_seqs) = (0i64, 0u64, Vec::with_capacity(fresh.len()));
        for m in &fresh {
            max_ts = max_ts.max(m.timestamp_ms);
            if m.stream_seq > 0 {
                batch_max_seq = batch_max_seq.max(m.stream_seq);
                batch_seqs.push(m.stream_seq);
            }
        }
        let xid = self.next_xid;
        let next_emitted_wm = self.emitted_watermark.max(batch_max_seq);
        let next_sub_seq = if next_emitted_wm > self.emitted_watermark { 0 } else { self.same_wm_sub_seq.saturating_add(1) };

        for m in &fresh {
            if m.stream_seq > 0 {
                self.seen_in_flight.insert(m.stream_seq);
                if let Some(ref r) = m.ack_reply {
                    self.unacked.insert(m.stream_seq, r.clone());
                }
            }
        }
        let safe_resume_seq = self.compute_safe_resume_seq();
        let cursor = NatsJetStreamCursor::new(&self.cfg.stream, next_emitted_wm)
            .with_same_wm_sub_seq(next_sub_seq)
            .with_safe_resume_seq(safe_resume_seq)
            .with_commit_xid(xid)
            .to_opaque()?;

        self.next_epoch = ep.saturating_add(1);
        self.emitted_watermark = next_emitted_wm;
        self.same_wm_sub_seq = next_sub_seq;
        self.next_xid = xid.saturating_add(1);
        self.pending_commit_seqs.push_back((xid, next_emitted_wm, next_sub_seq, batch_max_seq, batch_seqs));
        self.pending_events.push_back(CdcEvent::Data { xid: Some(xid), table: self.table_id.clone(), cursor: cursor.clone(), batch });
        self.pending_events.push_back(CdcEvent::Commit { xid, cursor: cursor.clone(), commit_ts_ms: max_ts });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: max_ts }))
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = NatsJetStreamCursor::from_opaque(min_committed, &self.cfg.stream)?;
        let pop_count = if let Some(acked_xid) = parsed.commit_xid {
            self.pending_commit_seqs.iter().take_while(|(xid, ..)| *xid <= acked_xid).count()
        } else {
            self.pending_commit_seqs
                .iter()
                .take_while(|(_, em_wm, em_sub, max_s, _)| {
                    *max_s <= parsed.last_stream_seq
                        && (*em_wm, *em_sub) <= (parsed.last_stream_seq, parsed.same_wm_sub_seq)
                })
                .count()
        };
        let mut to_ack = Vec::new();
        let mut ack_seqs = BTreeSet::new();
        for (_, _, _, _, seqs) in self.pending_commit_seqs.iter().take(pop_count) {
            for &seq in seqs {
                if ack_seqs.insert(seq) {
                    if let Some(reply) = self.unacked.get(&seq) { to_ack.push(reply.clone()); }
                }
            }
        }
        if !to_ack.is_empty() { self.js.ack_batch(&to_ack)?; }
        for _ in 0..pop_count { let _ = self.pending_commit_seqs.pop_front(); }
        for seq in ack_seqs {
            self.seen_in_flight.remove(&seq);
            self.unacked.remove(&seq);
            self.max_committed_seq = self.max_committed_seq.max(seq);
            if seq > self.committed_watermark { self.seen_committed.insert(seq); }
        }
        while self.seen_committed.remove(&(self.committed_watermark.saturating_add(1))) {
            self.committed_watermark = self.committed_watermark.saturating_add(1);
        }
        let mut new_wm = match self.seen_in_flight.first().copied() {
            Some(min_inf) => self.max_committed_seq.min(min_inf.saturating_sub(1)),
            None => self.max_committed_seq,
        };
        if new_wm > self.committed_watermark {
            new_wm = match self.js.consumer_info(&self.cfg.stream, &self.cfg.durable_consumer) {
                Ok(Some(info)) => new_wm.min(info.ack_floor_stream_seq),
                _ => self.committed_watermark,
            };
        }
        if new_wm > self.committed_watermark {
            self.committed_watermark = new_wm;
            while self.seen_committed.remove(&(self.committed_watermark.saturating_add(1))) {
                self.committed_watermark = self.committed_watermark.saturating_add(1);
            }
        }
        let wm = self.committed_watermark;
        self.seen_committed.retain(|&s| s > wm);
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(spec.id.clone(), Arc::clone(&spec.schema));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    use arrow_array::Int64Array;
    use deltaring_connector::{ChangelogBatch, ColumnSpec, NatsAuthMode, StreamFormatConfig};

    use super::*;
    use crate::formats::{EncodedMessage, JsonlCodec};

    struct FailOnceCodec {
        failed_once: AtomicBool,
        inner: JsonlCodec,
    }

    impl StreamFormatCodec for FailOnceCodec {
        fn name(&self) -> &'static str { "fail_once" }
        fn decode_batch(
            &self, records: &[(&[u8], i64)], target_schema: &SchemaRef, pid: u32, tid: u32, eid: u64,
        ) -> Result<ChangelogBatch, ConnectorError> {
            if !self.failed_once.swap(true, Ordering::AcqRel) {
                return Err(ConnectorError::Transport("transient SR 503".into()));
            }
            self.inner.decode_batch(records, target_schema, pid, tid, eid)
        }
        fn encode_batch(&self, batch: &ChangelogBatch, pks: &[String]) -> Result<Vec<EncodedMessage>, ConnectorError> {
            self.inner.encode_batch(batch, pks)
        }
    }

    #[test]
    fn cdc_decode_batch_error_sends_nak_and_pending_gap_never_drops_redelivery() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let acks = Arc::new(AtomicUsize::new(0));
        let naks = Arc::new(AtomicUsize::new(0));
        let (stop_bg, acks_bg, naks_bg) = (Arc::clone(&stop), Arc::clone(&acks), Arc::clone(&naks));

        let srv = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            let mut s = loop {
                if stop_bg.load(Ordering::Relaxed) { return; }
                if let Ok((sock, _)) = listener.accept() { break sock; }
                thread::sleep(Duration::from_millis(5));
            };
            s.set_nonblocking(false).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let _ = s.write_all(b"INFO {\"server_id\":\"M\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true,\"jetstream\":true}\r\n");
            let _ = s.flush();
            let mut subs = std::collections::HashMap::<u64, String>::new();
            let mut pending = BTreeSet::<u64>::new();
            let mut acked = BTreeSet::<u64>::new();
            let mut delivered_max = 0u64;
            // Pull 1 delivers [1, 2] (fails decode_batch -> client MUST send -NAK);
            // Pull 2 delivers [3, 4] BEFORE [1, 2] redeliver (simulates ack_wait race);
            // Pull 3 redelivers [1, 2] (MUST NOT be dropped or falsely +ACKed!).
            let mut pulls: VecDeque<Vec<(u64, &[u8])>> = VecDeque::from(vec![
                vec![(1, br#"{"id":1}"#.as_slice()), (2, br#"{"id":2}"#.as_slice())],
                vec![(3, br#"{"id":3}"#.as_slice()), (4, br#"{"id":4}"#.as_slice())],
                vec![(1, br#"{"id":1}"#.as_slice()), (2, br#"{"id":2}"#.as_slice())],
            ]);
            let read_line = |io: &mut std::net::TcpStream| -> Option<String> {
                let mut buf = Vec::new();
                let mut b = [0u8; 1];
                while !buf.ends_with(b"\r\n") {
                    if io.read(&mut b).ok()? == 0 { return None; }
                    buf.push(b[0]);
                }
                buf.truncate(buf.len() - 2);
                String::from_utf8(buf).ok()
            };
            while !stop_bg.load(Ordering::Relaxed) {
                let Some(line) = read_line(&mut s) else { break };
                let t = line.trim();
                if t.eq_ignore_ascii_case("PING") { let _ = s.write_all(b"PONG\r\n"); let _ = s.flush(); continue; }
                if let Some(r) = t.strip_prefix("SUB ") {
                    let p: Vec<&str> = r.split_whitespace().collect();
                    if let [subj, sid] = p.as_slice() { if let Ok(id) = sid.parse::<u64>() { subs.insert(id, (*subj).into()); } }
                    continue;
                }
                if let Some(r) = t.strip_prefix("PUB ") {
                    let p: Vec<&str> = r.split_whitespace().collect();
                    let (subj, reply, len) = match p.as_slice() {
                        [su, l] => (*su, None, l.parse::<usize>().unwrap_or(0)),
                        [su, re, l] => (*su, Some(*re), l.parse::<usize>().unwrap_or(0)),
                        _ => break,
                    };
                    let mut body = vec![0u8; len + 2];
                    if s.read_exact(&mut body).is_err() { break; }
                    let pl_bytes = &body[..len];
                    if subj.starts_with("$JS.ACK.") {
                        if pl_bytes == b"+ACK" {
                            acks_bg.fetch_add(1, Ordering::Relaxed);
                            if let Some(meta) = super::super::jetstream::parse_js_ack_reply(subj) {
                                pending.remove(&meta.stream_seq);
                                acked.insert(meta.stream_seq);
                            }
                        } else if pl_bytes == b"-NAK" {
                            naks_bg.fetch_add(1, Ordering::Relaxed);
                        }
                        continue;
                    }
                    let Some(rep) = reply else { continue };
                    let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep).then_some(k)) else { continue };
                    if subj.starts_with("$JS.API.CONSUMER.MSG.NEXT.") {
                        if let Some(batch_msgs) = pulls.pop_front() {
                            for (seq, pl) in batch_msgs {
                                delivered_max = delivered_max.max(seq);
                                if !acked.contains(&seq) { pending.insert(seq); }
                                let ack = format!("$JS.ACK.S.C.1.{seq}.{seq}.1700000000000000000.0");
                                let head = format!("MSG s.v1 {sid} {ack} {}\r\n", pl.len());
                                let _ = s.write_all(head.as_bytes()); let _ = s.write_all(pl); let _ = s.write_all(b"\r\n");
                            }
                        }
                        let hdr = "NATS/1.0 408 Request Timeout\r\n\r\n";
                        let _ = s.write_all(format!("HMSG {rep} {sid} {} {}\r\n{hdr}\r\n", hdr.len(), hdr.len()).as_bytes());
                    } else {
                        let ack_floor = match pending.first().copied() {
                            Some(min_p) => acked.range(..min_p).next_back().copied().unwrap_or(0),
                            None => acked.last().copied().unwrap_or(0),
                        };
                        let resp = if subj.starts_with("$JS.API.STREAM.INFO.") {
                            r#"{"config":{"name":"S","subjects":["s.>"]},"state":{"messages":4,"first_seq":1,"last_seq":4}}"#.to_string()
                        } else {
                            format!(
                                "{{\"stream_name\":\"S\",\"name\":\"C\",\"config\":{{\"durable_name\":\"C\",\"ack_policy\":\"explicit\",\"filter_subject\":\"s.v1\"}},\"delivered\":{{\"stream_seq\":{delivered_max}}},\"ack_floor\":{{\"stream_seq\":{ack_floor}}}}}"
                            )
                        };
                        let _ = s.write_all(format!("MSG {rep} {sid} {}\r\n{resp}\r\n", resp.len()).as_bytes());
                    }
                    let _ = s.flush();
                }
            }
        });

        let cfg = NatsSourceConfig {
            servers: vec![addr], stream: "S".into(), subject: "s.v1".into(), durable_consumer: "C".into(),
            auth_mode: NatsAuthMode::None, user: None, password: None, token: None,
            namespace: "nats".into(), table: Some("S".into()), pk_columns: vec!["id".into()],
            format: StreamFormatConfig::Jsonl { columns: vec![ColumnSpec::new("id", "i64", false)] },
            batch_size: 10, ack_wait_ms: 5_000, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
        };
        let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(50)).unwrap();
        cdc.codec = Arc::new(FailOnceCodec { failed_once: AtomicBool::new(false), inner: JsonlCodec });

        // Pull 1 ([1, 2]) fails in decode_batch (SR 503): tracking maps untouched AND immediate -NAK sent!
        assert!(matches!(cdc.next_event(), Err(ConnectorError::Transport(_))));
        assert!(cdc.seen_in_flight.is_empty(), "decode_batch Err must NOT insert into seen_in_flight");
        assert!(cdc.unacked.is_empty(), "decode_batch Err must NOT insert into unacked");
        assert_eq!(acks.load(Ordering::Relaxed), 0);

        // Pull 2 delivers [3, 4] while [1, 2] are still server-side ack_pending; committing [3, 4] MUST NOT
        // jump committed_watermark to 4 (server ack_floor is still 0)!
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch: b34, .. }) = cdc.next_event().unwrap() else { panic!("expected Data 3,4") };
        let ids34 = b34.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids34.value(0), ids34.value(1)), (3, 4));
        let Some(CdcEvent::Commit { cursor: cur34, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit 3,4") };
        cdc.ack_cursor(&cur34).unwrap();
        assert_eq!(naks.load(Ordering::Relaxed), 2, "decode_batch error MUST immediately -NAK both messages");
        assert_eq!(acks.load(Ordering::Relaxed), 2, "only seqs 3 & 4 should be +ACKed");
        assert_eq!(cdc.acked_seq(), 0, "committed_watermark MUST stay bounded by server ack_floor=0 while [1,2] are pending");
        assert_eq!(cdc.seen_committed_len(), 2);

        // Pull 3 redelivers [1, 2]: MUST be decoded & emitted (NEVER dropped or falsely +ACKed!).
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch: b12, .. }) = cdc.next_event().unwrap() else { panic!("expected Data 1,2") };
        let ids12 = b12.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids12.value(0), ids12.value(1)), (1, 2));
        let Some(CdcEvent::Commit { cursor: cur12, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit 1,2") };
        cdc.ack_cursor(&cur12).unwrap();
        assert_eq!(cdc.acked_seq(), 4, "committed_watermark advances contiguously to 4 once [1,2] commit");
        assert_eq!(cdc.seen_committed_len(), 0, "seen_committed pruned cleanly");
        cdc.js.ping().unwrap();
        assert_eq!(acks.load(Ordering::Relaxed), 4);

        stop.store(true, Ordering::Relaxed);
        drop(cdc);
        let _ = srv.join();
    }
}
