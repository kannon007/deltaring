//! NATS JetStream Batch/CDC Source & Deduplicated Transactional Sink (`nats::connector`).
//!
//! - [`NatsJetStreamSource`]: `SourceMetadata + SplitEnumerator + SplitReader` using ephemeral
//!   ordered pull consumers (`ack_policy: "none"`, `opt_start_seq = start_seq`) for zero premature `+ACK`.
//! - [`NatsJetStreamCdcStream`]: `MultiplexedCdcStream` continuous pull with 1-bit `dlq_mask`,
//!   `BTreeMap<u64, String>` unacked tracking, and contiguous `committed_watermark` + seen-sets so
//!   out-of-order redeliveries never get dropped or prematurely ACKed.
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
        let resume_seq = match resume_cursor {
            Some(c) if !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty() => {
                NatsJetStreamCursor::from_opaque(c, &cfg.stream)?.last_stream_seq
            }
            _ => 0,
        };
        let start_seq = (resume_seq > 0).then(|| resume_seq.saturating_add(1));
        let mut js = JetStreamClient::connect(&NatsConnectOptions::from_source(cfg))?;
        let _ = js.ensure_pull_consumer(&cfg.stream, &cfg.durable_consumer, &cfg.subject, cfg.ack_wait_ms, start_seq)?;
        let init_wm = if resume_seq > 0 {
            resume_seq
        } else {
            js.stream_info(&cfg.stream).ok().map_or(0, |si| si.first_seq.saturating_sub(1))
        };
        let default_tid = TableId::new(cfg.namespace.clone(), cfg.table.clone().unwrap_or_else(|| cfg.stream.clone()));
        let table_id = tables.first().map(|t| t.id.clone()).unwrap_or(default_tid);
        let table_schemas = tables.iter().map(|t| (t.id.clone(), Arc::clone(&t.schema))).collect();
        Ok(NatsJetStreamCdcStream {
            cfg: cfg.clone(), pipeline_id, table_id, js, codec, default_schema, table_schemas,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            emitted_watermark: init_wm, committed_watermark: init_wm,
            seen_emitted: BTreeSet::new(), seen_in_flight: BTreeSet::new(), seen_committed: BTreeSet::new(),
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
    poll_timeout: Duration, emitted_watermark: u64, committed_watermark: u64,
    seen_emitted: BTreeSet<u64>, seen_in_flight: BTreeSet<u64>, seen_committed: BTreeSet<u64>,
    unacked: BTreeMap<u64, String>, pending_commit_seqs: VecDeque<(u64, Vec<u64>)>,
    pending_events: VecDeque<CdcEvent>, next_xid: u64, next_epoch: u64,
}

impl NatsJetStreamCdcStream {
    pub fn emitted_seq(&self) -> u64 { self.emitted_watermark }
    pub fn acked_seq(&self) -> u64 { self.committed_watermark }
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

        let (mut max_ts, mut batch_seqs) = (0i64, Vec::with_capacity(fresh.len()));
        for m in &fresh {
            max_ts = max_ts.max(m.timestamp_ms);
            if m.stream_seq > 0 {
                batch_seqs.push(m.stream_seq);
                self.seen_in_flight.insert(m.stream_seq);
                if m.stream_seq > self.emitted_watermark {
                    self.seen_emitted.insert(m.stream_seq);
                }
                if let Some(ref r) = m.ack_reply {
                    self.unacked.insert(m.stream_seq, r.clone());
                }
            }
        }
        let slices: Vec<(&[u8], i64)> = fresh.iter().map(|m| (m.payload.as_slice(), m.timestamp_ms)).collect();
        let schema = self.table_schemas.get(&self.table_id).cloned().unwrap_or_else(|| Arc::clone(&self.default_schema));
        let ep = self.next_epoch;
        self.next_epoch = self.next_epoch.saturating_add(1);
        let batch = self.codec.decode_batch(&slices, &schema, self.pipeline_id, 1, ep)?;

        while self.seen_emitted.remove(&(self.emitted_watermark.saturating_add(1))) {
            self.emitted_watermark = self.emitted_watermark.saturating_add(1);
        }
        let xid = self.next_xid;
        self.next_xid = self.next_xid.saturating_add(1);
        let cursor_seq = self.emitted_watermark;
        self.pending_commit_seqs.push_back((cursor_seq, batch_seqs));
        let cursor = NatsJetStreamCursor::new(&self.cfg.stream, cursor_seq).to_opaque()?;
        self.pending_events.push_back(CdcEvent::Data { xid: Some(xid), table: self.table_id.clone(), cursor: cursor.clone(), batch });
        self.pending_events.push_back(CdcEvent::Commit { xid, cursor: cursor.clone(), commit_ts_ms: max_ts });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: max_ts }))
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = NatsJetStreamCursor::from_opaque(min_committed, &self.cfg.stream)?;
        let mut to_ack = Vec::new();
        while let Some((cur_seq, _)) = self.pending_commit_seqs.front() {
            if *cur_seq <= parsed.last_stream_seq {
                let (_, seqs) = self.pending_commit_seqs.pop_front().unwrap();
                for seq in seqs {
                    self.seen_in_flight.remove(&seq);
                    if let Some(reply) = self.unacked.remove(&seq) { to_ack.push(reply); }
                    if seq > self.committed_watermark { self.seen_committed.insert(seq); }
                }
            } else {
                break;
            }
        }
        let keys: Vec<u64> = self.unacked.range(..=parsed.last_stream_seq).map(|(&k, _)| k).collect();
        for seq in keys {
            self.seen_in_flight.remove(&seq);
            if let Some(reply) = self.unacked.remove(&seq) { to_ack.push(reply); }
            if seq > self.committed_watermark { self.seen_committed.insert(seq); }
        }
        while self.seen_committed.remove(&(self.committed_watermark.saturating_add(1))) {
            self.committed_watermark = self.committed_watermark.saturating_add(1);
        }
        if !to_ack.is_empty() { self.js.ack_batch(&to_ack)?; }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(spec.id.clone(), Arc::clone(&spec.schema));
        Ok(())
    }
}
