//! NATS JetStream Continuous Pull CDC Stream (`nats::cdc_stream`).
//!
//! Implements [`MultiplexedCdcStream`] with:
//! - 1-bit `dlq_mask` row isolation on malformed payloads and immediate `-NAK` on batch decode errors
//! - Gap-safe `order_key_be = [effective_resume_seq | same_wm_sub_seq]` so `-NAK` gaps never
//!   prematurely close `DrainedWatermark` fences while keeping `VoqCoordinator` redeliveries monotonic
//! - Sound `consumer_seq` + `stream_seq` contiguity tracking reconciled with server `ack_floor`
//!   (both `stream_seq` and `consumer_seq`) so neither filtered-subject gaps nor crash/restart
//!   out-of-order ACKs stall progress.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, NatsSourceConfig, OpaqueCursor,
    TableId, TableSpec,
};

use crate::formats::{build_stream_codec, StreamFormatCodec};

use super::jetstream::JetStreamClient;
use super::wire::NatsConnectOptions;
use super::NatsJetStreamCursor;

const MAX_NATS_GAP_TRACKED: usize = 65_536;

struct PendingCommitEntry {
    xid: u64,
    order_seq: u64,
    order_sub: u32,
    seqs: Vec<(u64, u64)>,
}

pub struct NatsJetStreamCdcStream {
    cfg: NatsSourceConfig, pipeline_id: u32, table_id: TableId,
    js: JetStreamClient, codec: Arc<dyn StreamFormatCodec>,
    default_schema: SchemaRef, table_schemas: BTreeMap<TableId, SchemaRef>,
    poll_timeout: Duration, emitted_watermark: u64, committed_watermark: u64,
    committed_consumer_seq: u64, last_order_seq: u64, same_wm_sub_seq: u32,
    seen_in_flight: BTreeSet<u64>, seen_committed: BTreeSet<u64>,
    seen_in_flight_cseqs: BTreeMap<u64, u64>, seen_committed_cseqs: BTreeMap<u64, u64>,
    unacked: BTreeMap<u64, String>, pending_commit_seqs: VecDeque<PendingCommitEntry>,
    pending_events: VecDeque<CdcEvent>, next_xid: u64, next_epoch: u64,
}

impl NatsJetStreamCdcStream {
    pub(super) fn open(
        cfg: &NatsSourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Self, ConnectorError> {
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
        if cinfo.delivered_stream_seq > 0 { init_wm = init_wm.min(cinfo.ack_floor_stream_seq); }
        let init_cseq = cinfo.ack_floor_consumer_seq;
        let init_emitted_wm = resume_emitted_seq.max(init_wm);
        let init_order_seq = resume_safe_seq.max(init_wm);
        let init_sub_seq = if resume_safe_seq > 0 || resume_emitted_seq > 0 { resume_sub_seq } else { 0 };
        let default_tid = TableId::new(cfg.namespace.clone(), cfg.table.clone().unwrap_or_else(|| cfg.stream.clone()));
        let table_id = tables.first().map(|t| t.id.clone()).unwrap_or(default_tid);
        let table_schemas = tables.iter().map(|t| (t.id.clone(), Arc::clone(&t.schema))).collect();
        Ok(Self {
            cfg: cfg.clone(), pipeline_id, table_id, js, codec, default_schema, table_schemas,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            emitted_watermark: init_emitted_wm, committed_watermark: init_wm,
            committed_consumer_seq: init_cseq, last_order_seq: init_order_seq,
            same_wm_sub_seq: init_sub_seq, seen_in_flight: BTreeSet::new(),
            seen_committed: BTreeSet::new(), seen_in_flight_cseqs: BTreeMap::new(),
            seen_committed_cseqs: BTreeMap::new(), unacked: BTreeMap::new(),
            pending_commit_seqs: VecDeque::new(), pending_events: VecDeque::new(),
            next_xid: 1, next_epoch: 1,
        })
    }

    pub fn emitted_seq(&self) -> u64 { self.emitted_watermark }
    pub fn acked_seq(&self) -> u64 { self.committed_watermark }
    pub fn acked_consumer_seq(&self) -> u64 { self.committed_consumer_seq }
    pub fn seen_committed_len(&self) -> usize { self.seen_committed.len() }
    pub fn seen_in_flight_cseqs_len(&self) -> usize { self.seen_in_flight_cseqs.len() }
    pub fn seen_committed_cseqs_len(&self) -> usize { self.seen_committed_cseqs.len() }

    fn compute_safe_resume_seq(&self) -> u64 {
        // Sound bound 1: consumer_seq contiguity (never stalls on filtered-subject gaps;
        // stops strictly at true -NAK gaps where a matching consumer_seq is absent).
        let mut c = self.committed_consumer_seq;
        let mut by_cseq = self.committed_watermark;
        loop {
            let next_c = c.saturating_add(1);
            let next_s = self
                .seen_committed_cseqs
                .get(&next_c)
                .or_else(|| self.seen_in_flight_cseqs.get(&next_c))
                .copied();
            let Some(sseq) = next_s else { break };
            c = next_c;
            by_cseq = by_cseq.max(sseq);
        }
        // Sound bound 2: stream_seq contiguity (handles consumer_seq == 0 or mocks
        // that mirror stream_seq without consumer_seq ack_floor).
        let mut by_sseq = self.committed_watermark;
        while self.seen_committed.contains(&(by_sseq.saturating_add(1)))
            || self.seen_in_flight.contains(&(by_sseq.saturating_add(1)))
        {
            by_sseq = by_sseq.saturating_add(1);
        }
        by_cseq.max(by_sseq)
    }
}

impl MultiplexedCdcStream for NatsJetStreamCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let info = self.js.stream_info(&self.cfg.stream)?;
        let target = info.last_seq.max(self.emitted_watermark).max(self.last_order_seq);
        let mut cur = NatsJetStreamCursor::new(&self.cfg.stream, target);
        if target == self.last_order_seq && self.same_wm_sub_seq > 0 {
            cur = cur.with_same_wm_sub_seq(self.same_wm_sub_seq);
        }
        Ok(CursorFence::DrainedWatermark { cursor: cur.to_opaque()? })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Ok(Some(ev));
        }
        let at_gap_cap = self.seen_committed.len().saturating_add(self.seen_in_flight.len()) >= MAX_NATS_GAP_TRACKED
            || self.seen_committed_cseqs.len().saturating_add(self.seen_in_flight_cseqs.len()) >= MAX_NATS_GAP_TRACKED;
        let batch_sz = if at_gap_cap { 1 } else { self.cfg.batch_size };
        let pulled = self.js.pull_batch(&self.cfg.stream, &self.cfg.durable_consumer, batch_sz, self.poll_timeout, false)?;
        if pulled.is_empty() { return Ok(None); }
        let max_s = self.seen_committed.last().copied().max(self.seen_in_flight.last().copied());
        let max_c = self.seen_committed_cseqs.last_key_value().map(|(&k, _)| k)
            .max(self.seen_in_flight_cseqs.last_key_value().map(|(&k, _)| k));
        let (mut fresh, mut redelivered_acks, mut cap_naks) = (Vec::with_capacity(pulled.len()), Vec::new(), Vec::new());
        let mut recorded_redelivered_cseq = false;
        for m in pulled {
            let seq = m.stream_seq;
            if seq > 0 && (seq <= self.committed_watermark || self.seen_committed.contains(&seq)) {
                if let Some(r) = m.ack_reply { redelivered_acks.push(r); }
                if m.consumer_seq > 0 && m.consumer_seq > self.committed_consumer_seq
                    && (!at_gap_cap || max_c.is_some_and(|mc| m.consumer_seq < mc))
                {
                    self.seen_committed_cseqs.insert(m.consumer_seq, seq);
                    recorded_redelivered_cseq = true;
                }
            } else if seq > 0 && self.seen_in_flight.contains(&seq) {
                if let Some(r) = m.ack_reply { self.unacked.insert(seq, r); }
                if m.consumer_seq > 0 && (!at_gap_cap || max_c.is_some_and(|mc| m.consumer_seq < mc)) {
                    self.seen_in_flight_cseqs.insert(m.consumer_seq, seq);
                }
            } else if at_gap_cap {
                let fills_s = seq > 0 && seq > self.committed_watermark && max_s.is_some_and(|ms| seq < ms);
                let fills_c = m.consumer_seq > 0 && m.consumer_seq > self.committed_consumer_seq
                    && max_c.is_some_and(|mc| m.consumer_seq < mc);
                if fills_s || fills_c { fresh.push(m); } else if let Some(r) = m.ack_reply { cap_naks.push(r); }
            } else {
                fresh.push(m);
            }
        }
        if !redelivered_acks.is_empty() { let _ = self.js.ack_batch(&redelivered_acks); }
        if !cap_naks.is_empty() { let _ = self.js.nak_batch(&cap_naks); }
        if recorded_redelivered_cseq { self.advance_contiguous_floors(); }
        if fresh.is_empty() {
            if !cap_naks.is_empty() { std::thread::sleep(self.poll_timeout.min(Duration::from_millis(50))); }
            return Ok(None);
        }

        let slices: Vec<(&[u8], i64)> = fresh
            .iter()
            .map(|m| (m.payload.as_slice(), m.timestamp_ms))
            .collect();
        let schema = self
            .table_schemas
            .get(&self.table_id)
            .cloned()
            .unwrap_or_else(|| Arc::clone(&self.default_schema));
        let ep = self.next_epoch;
        let batch = match self.codec.decode_batch(&slices, &schema, self.pipeline_id, 1, ep) {
            Ok(b) => b,
            Err(e) => {
                let nak_replies: Vec<String> = fresh.iter().filter_map(|m| m.ack_reply.clone()).collect();
                if !nak_replies.is_empty() {
                    let _ = self.js.nak_batch(&nak_replies);
                }
                return Err(e);
            }
        };

        let (mut max_ts, mut batch_max_seq, mut batch_seqs) =
            (0i64, 0u64, Vec::with_capacity(fresh.len()));
        for m in &fresh {
            max_ts = max_ts.max(m.timestamp_ms);
            if m.stream_seq > 0 {
                batch_max_seq = batch_max_seq.max(m.stream_seq);
                batch_seqs.push((m.stream_seq, m.consumer_seq));
                self.seen_in_flight.insert(m.stream_seq);
                if m.consumer_seq > 0 {
                    self.seen_in_flight_cseqs.insert(m.consumer_seq, m.stream_seq);
                }
                if let Some(ref r) = m.ack_reply {
                    self.unacked.insert(m.stream_seq, r.clone());
                }
            }
        }
        let xid = self.next_xid;
        let next_emitted_wm = self.emitted_watermark.max(batch_max_seq);
        let safe_resume_seq = self.compute_safe_resume_seq();
        let order_seq = self.last_order_seq.max(safe_resume_seq);
        let next_sub_seq = if order_seq > self.last_order_seq {
            0
        } else {
            self.same_wm_sub_seq.saturating_add(1)
        };
        let cursor = NatsJetStreamCursor::new(&self.cfg.stream, next_emitted_wm)
            .with_same_wm_sub_seq(next_sub_seq)
            .with_safe_resume_seq(order_seq)
            .with_commit_xid(xid)
            .to_opaque()?;

        self.next_epoch = ep.saturating_add(1);
        self.emitted_watermark = next_emitted_wm;
        self.last_order_seq = order_seq;
        self.same_wm_sub_seq = next_sub_seq;
        self.next_xid = xid.saturating_add(1);
        self.pending_commit_seqs.push_back(PendingCommitEntry {
            xid,
            order_seq,
            order_sub: next_sub_seq,
            seqs: batch_seqs,
        });
        self.pending_events.push_back(CdcEvent::Data {
            xid: Some(xid),
            table: self.table_id.clone(),
            cursor: cursor.clone(),
            batch,
        });
        self.pending_events.push_back(CdcEvent::Commit {
            xid,
            cursor: cursor.clone(),
            commit_ts_ms: max_ts,
        });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: max_ts }))
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = NatsJetStreamCursor::from_opaque(min_committed, &self.cfg.stream)?;
        let pop_count = if let Some(acked_xid) = parsed.commit_xid {
            self.pending_commit_seqs
                .iter()
                .take_while(|e| e.xid <= acked_xid)
                .count()
        } else {
            let target_order = (parsed.effective_resume_seq(), parsed.same_wm_sub_seq);
            self.pending_commit_seqs
                .iter()
                .take_while(|e| (e.order_seq, e.order_sub) <= target_order)
                .count()
        };
        let mut to_ack = Vec::new();
        let mut ack_seqs = BTreeMap::<u64, u64>::new();
        for entry in self.pending_commit_seqs.iter().take(pop_count) {
            for &(seq, cseq) in &entry.seqs {
                if let std::collections::btree_map::Entry::Vacant(e) = ack_seqs.entry(seq) {
                    e.insert(cseq);
                    if let Some(reply) = self.unacked.get(&seq) {
                        to_ack.push(reply.clone());
                    }
                }
            }
        }
        if !to_ack.is_empty() {
            self.js.ack_batch(&to_ack)?;
        }
        for _ in 0..pop_count {
            let _ = self.pending_commit_seqs.pop_front();
        }
        for (&seq, &cseq) in &ack_seqs {
            self.seen_in_flight.remove(&seq);
            self.unacked.remove(&seq);
            if seq > self.committed_watermark {
                self.seen_committed.insert(seq);
            }
            if cseq > 0 && cseq > self.committed_consumer_seq {
                self.seen_committed_cseqs.insert(cseq, seq);
            }
        }
        let committed_cseq = self.committed_consumer_seq;
        let seen_committed_cseqs = &mut self.seen_committed_cseqs;
        self.seen_in_flight_cseqs.retain(|&c, &mut s| {
            if ack_seqs.contains_key(&s) {
                if c > committed_cseq {
                    seen_committed_cseqs.insert(c, s);
                }
                false
            } else {
                true
            }
        });
        self.advance_contiguous_floors();
        if !ack_seqs.is_empty() {
            if let Ok(Some(info)) = self.js.consumer_info(&self.cfg.stream, &self.cfg.durable_consumer) {
                let s_cap = self
                    .seen_in_flight
                    .first()
                    .copied()
                    .map_or(u64::MAX, |min_inf| min_inf.saturating_sub(1));
                self.committed_watermark =
                    self.committed_watermark.max(info.ack_floor_stream_seq.min(s_cap));
                let c_cap = self
                    .seen_in_flight_cseqs
                    .keys()
                    .next()
                    .copied()
                    .map_or(u64::MAX, |min_c| min_c.saturating_sub(1));
                self.committed_consumer_seq =
                    self.committed_consumer_seq.max(info.ack_floor_consumer_seq.min(c_cap));
            }
        }
        self.advance_contiguous_floors();
        let (wm, cwm) = (self.committed_watermark, self.committed_consumer_seq);
        self.seen_committed.retain(|&s| s > wm);
        self.seen_committed_cseqs.retain(|&c, _| c > cwm);
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(spec.id.clone(), Arc::clone(&spec.schema));
        Ok(())
    }
}

impl NatsJetStreamCdcStream {
    fn advance_contiguous_floors(&mut self) {
        while self
            .seen_committed
            .remove(&(self.committed_watermark.saturating_add(1)))
        {
            self.committed_watermark = self.committed_watermark.saturating_add(1);
        }
        while let Some(sseq) = self
            .seen_committed_cseqs
            .remove(&(self.committed_consumer_seq.saturating_add(1)))
        {
            self.committed_consumer_seq = self.committed_consumer_seq.saturating_add(1);
            self.committed_watermark = self.committed_watermark.max(sseq);
        }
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
    use crate::nats::NatsJetStreamSource;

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
                                "{{\"stream_name\":\"S\",\"name\":\"C\",\"config\":{{\"durable_name\":\"C\",\"ack_policy\":\"explicit\",\"filter_subject\":\"s.v1\"}},\"delivered\":{{\"stream_seq\":{delivered_max},\"consumer_seq\":{delivered_max}}},\"ack_floor\":{{\"stream_seq\":{ack_floor},\"consumer_seq\":{ack_floor}}}}}"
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

        assert!(matches!(cdc.next_event(), Err(ConnectorError::Transport(_))));
        assert!(cdc.seen_in_flight.is_empty());
        assert!(cdc.unacked.is_empty());
        assert_eq!(acks.load(Ordering::Relaxed), 0);

        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch: b34, .. }) = cdc.next_event().unwrap() else { panic!("expected Data 3,4") };
        let ids34 = b34.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids34.value(0), ids34.value(1)), (3, 4));
        let Some(CdcEvent::Commit { cursor: cur34, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit 3,4") };
        cdc.ack_cursor(&cur34).unwrap();
        assert_eq!(naks.load(Ordering::Relaxed), 2);
        assert_eq!(acks.load(Ordering::Relaxed), 2);
        assert_eq!(cdc.acked_seq(), 0);
        assert_eq!(cdc.seen_committed_len(), 2);

        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        let Some(CdcEvent::Data { batch: b12, .. }) = cdc.next_event().unwrap() else { panic!("expected Data 1,2") };
        let ids12 = b12.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids12.value(0), ids12.value(1)), (1, 2));
        let Some(CdcEvent::Commit { cursor: cur12, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit 1,2") };
        cdc.ack_cursor(&cur12).unwrap();
        assert_eq!(cdc.acked_seq(), 4);
        assert_eq!(cdc.seen_committed_len(), 0);
        cdc.js.ping().unwrap();
        assert_eq!(acks.load(Ordering::Relaxed), 4);

        stop.store(true, Ordering::Relaxed);
        drop(cdc);
        let _ = srv.join();
    }

    #[test]
    fn cdc_gap_tracking_cap_pulls_single_gap_fillers_and_naks_beyond_frontier() {
        use std::sync::Mutex;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let pull_bodies = Arc::new(Mutex::new(Vec::<String>::new()));
        let naks = Arc::new(AtomicUsize::new(0));
        let acks = Arc::new(AtomicUsize::new(0));
        type PullBatch = Vec<(u64, u64, &'static [u8])>;
        let pulls: Arc<Mutex<VecDeque<PullBatch>>> = Arc::new(Mutex::new(VecDeque::from(vec![
            vec![(65_538, 65_538, br#"{"id":65538}"#.as_slice())],
            vec![(1, 1, br#"{"id":1}"#.as_slice())],
            vec![(65_538, 65_538, br#"{"id":65538}"#.as_slice())],
            vec![(1, 1, br#"{"id":1}"#.as_slice())],
            vec![(65_538, 65_538, br#"{"id":65538}"#.as_slice())],
            vec![(1, 1, br#"{"id":1}"#.as_slice())],
            vec![(65_538, 65_538, br#"{"id":65538}"#.as_slice())],
            vec![],
        ])));
        let (stop_bg, pb_bg, naks_bg, acks_bg, pulls_bg) = (
            Arc::clone(&stop), Arc::clone(&pull_bodies), Arc::clone(&naks), Arc::clone(&acks), Arc::clone(&pulls),
        );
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
            let read_line = |io: &mut std::net::TcpStream| -> Option<String> {
                let mut buf = Vec::new(); let mut b = [0u8; 1];
                while !buf.ends_with(b"\r\n") { if io.read(&mut b).ok()? == 0 { return None; } buf.push(b[0]); }
                buf.truncate(buf.len() - 2); String::from_utf8(buf).ok()
            };
            while !stop_bg.load(Ordering::Relaxed) {
                let Some(line) = read_line(&mut s) else { break };
                let t = line.trim();
                if t.eq_ignore_ascii_case("PING") { let _ = s.write_all(b"PONG\r\n"); let _ = s.flush(); continue; }
                if let Some(r) = t.strip_prefix("SUB ") {
                    let p: Vec<&str> = r.split_whitespace().collect();
                    if let [subj, sid] = p.as_slice() { if let Ok(id) = sid.parse::<u64>() { subs.insert(id, (*subj).into()); } }
                } else if let Some(r) = t.strip_prefix("PUB ") {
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
                        if pl_bytes == b"-NAK" { naks_bg.fetch_add(1, Ordering::Relaxed); }
                        else if pl_bytes == b"+ACK" { acks_bg.fetch_add(1, Ordering::Relaxed); }
                        continue;
                    }
                    let Some(rep) = reply else { continue };
                    let Some(&sid) = subs.iter().find_map(|(k, v)| (v == rep).then_some(k)) else { continue };
                    if subj.starts_with("$JS.API.CONSUMER.MSG.NEXT.") {
                        pb_bg.lock().unwrap().push(String::from_utf8_lossy(pl_bytes).into_owned());
                        if let Some(batch_msgs) = pulls_bg.lock().unwrap().pop_front() {
                            for (sseq, cseq, pl) in batch_msgs {
                                let ack = format!("$JS.ACK.S.C.1.{sseq}.{cseq}.1700000000000000000.0");
                                let head = format!("MSG s.v1 {sid} {ack} {}\r\n", pl.len());
                                let _ = s.write_all(head.as_bytes()); let _ = s.write_all(pl); let _ = s.write_all(b"\r\n");
                            }
                        }
                        let hdr = "NATS/1.0 408 Request Timeout\r\n\r\n";
                        let _ = s.write_all(format!("HMSG {rep} {sid} {} {}\r\n{hdr}\r\n", hdr.len(), hdr.len()).as_bytes());
                    } else {
                        let resp = if subj.starts_with("$JS.API.STREAM.INFO.") {
                            r#"{"config":{"name":"S","subjects":["s.>"]},"state":{"messages":0,"first_seq":1,"last_seq":0}}"#
                        } else {
                            r#"{"stream_name":"S","name":"C","config":{"durable_name":"C","ack_policy":"explicit","filter_subject":"s.v1"}}"#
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
        let mut cdc = NatsJetStreamSource::open_cdc_stream(&cfg, 1, &[], None, Duration::from_millis(200)).unwrap();

        // 1) seen_committed at cap: pull batch=1, NAK 65538 without growth, admit 1 & drain to 0.
        for seq in 2..(2 + MAX_NATS_GAP_TRACKED as u64) { cdc.seen_committed.insert(seq); }
        assert!(cdc.next_event().unwrap().is_none());
        assert_eq!(naks.load(Ordering::Relaxed), 1);
        assert_eq!(cdc.seen_committed_len(), MAX_NATS_GAP_TRACKED);
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Data { .. })));
        let Some(CdcEvent::Commit { cursor, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit") };
        cdc.ack_cursor(&cursor).unwrap();
        assert_eq!(cdc.acked_seq(), 65_537);
        assert_eq!(cdc.seen_committed_len(), 0);
        assert_eq!(acks.load(Ordering::Relaxed), 1);

        // 2) seen_in_flight at cap (empty seen_committed): max_s still tracks in-flight frontier.
        cdc.committed_watermark = 0; cdc.committed_consumer_seq = 0;
        for seq in 2..(2 + MAX_NATS_GAP_TRACKED as u64) { cdc.seen_in_flight.insert(seq); }
        assert!(cdc.next_event().unwrap().is_none());
        assert_eq!(naks.load(Ordering::Relaxed), 2);
        assert_eq!(cdc.seen_in_flight.len(), MAX_NATS_GAP_TRACKED);
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Data { .. })));
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
        cdc.seen_in_flight.clear(); cdc.seen_in_flight_cseqs.clear(); cdc.pending_commit_seqs.clear(); cdc.unacked.clear();

        // 3) seen_committed_cseqs at cap: NAK 65538, admit 1 & drain cseq map to 0.
        cdc.committed_watermark = 0; cdc.committed_consumer_seq = 0;
        for cseq in 2..(2 + MAX_NATS_GAP_TRACKED as u64) { cdc.seen_committed_cseqs.insert(cseq, cseq); }
        assert!(cdc.next_event().unwrap().is_none());
        assert_eq!(naks.load(Ordering::Relaxed), 3);
        assert_eq!(cdc.seen_committed_cseqs_len(), MAX_NATS_GAP_TRACKED);
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        assert!(matches!(cdc.next_event().unwrap(), Some(CdcEvent::Data { .. })));
        let Some(CdcEvent::Commit { cursor: c2, .. }) = cdc.next_event().unwrap() else { panic!("expected Commit") };
        cdc.ack_cursor(&c2).unwrap();
        assert_eq!(cdc.acked_consumer_seq(), 65_537);
        assert_eq!(cdc.acked_seq(), 65_537);
        assert_eq!(cdc.seen_committed_cseqs_len(), 0);

        // 4) seen_in_flight_cseqs at cap (empty seen_committed_cseqs): NAK 65538, empty 408 does NOT sleep 50ms.
        cdc.committed_watermark = 0; cdc.committed_consumer_seq = 0;
        for cseq in 2..(2 + MAX_NATS_GAP_TRACKED as u64) { cdc.seen_in_flight_cseqs.insert(cseq, cseq); }
        assert!(cdc.next_event().unwrap().is_none());
        assert_eq!(naks.load(Ordering::Relaxed), 4);
        let t0 = std::time::Instant::now();
        assert!(cdc.next_event().unwrap().is_none());
        assert!(t0.elapsed() < Duration::from_millis(45), "empty 408 at cap must not sleep 50ms: {:?}", t0.elapsed());

        let bodies = pull_bodies.lock().unwrap();
        assert_eq!(bodies.len(), 8);
        assert!(bodies.iter().all(|b| b.contains("\"batch\":1")), "all cap pulls must request batch=1: {bodies:?}");
        stop.store(true, Ordering::Relaxed);
        drop(cdc);
        let _ = srv.join();
    }
}
