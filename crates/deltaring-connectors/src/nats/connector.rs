//! NATS JetStream Batch/CDC Source & Deduplicated Transactional Sink (`nats::connector`).
//!
//! - [`NatsJetStreamSource`]: `SourceMetadata + SplitEnumerator + SplitReader` (snapshot & incremental).
//! - [`NatsJetStreamCdcStream`]: `MultiplexedCdcStream` continuous pull with 1-bit `dlq_mask` & post-commit `+ACK`.
//! - [`NatsJetStreamSink`]: `SinkSchemaAdmin + TransactionalTableSink` (`prepare_epoch` pre-framing + `commit_epoch` pipelining).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError,
    CursorFence, MultiplexedCdcStream, NamespaceFilter, NatsSinkConfig, NatsSourceConfig,
    OpaqueCursor, PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    StreamFormatConfig, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::formats::{build_stream_codec, StreamFormatCodec};

use super::jetstream::JetStreamClient;
use super::wire::{append_hpub_frame, NatsConnectOptions};
pub use super::NatsJetStreamCursor;
use super::sink_op_to_changelog;

const MAX_PIPELINE_MSGS: usize = 256;
const MAX_PIPELINE_BYTES: usize = 512 * 1024;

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
        let default_tid = TableId::new(cfg.namespace.clone(), cfg.table.clone().unwrap_or_else(|| cfg.stream.clone()));
        let table_id = tables.first().map(|t| t.id.clone()).unwrap_or(default_tid);
        let table_schemas = tables.iter().map(|t| (t.id.clone(), Arc::clone(&t.schema))).collect();
        Ok(NatsJetStreamCdcStream {
            cfg: cfg.clone(), pipeline_id, table_id, js, codec, default_schema, table_schemas,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            emitted_seq: resume_seq, acked_seq: resume_seq,
            unacked: VecDeque::new(), pending_events: VecDeque::new(), next_xid: 1, next_epoch: 1,
        })
    }
}

impl SourceMetadata for NatsJetStreamSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: true, supports_exported_snapshot: false, emits_full_before_image: false, emits_unchanged_large_cols: true }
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
        let info: NatsSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::InvalidInput(format!("bad NATS split payload: {e}")))?;
        let _ = self.js.ensure_pull_consumer(&info.stream, &info.durable_consumer, &self.cfg.subject, self.cfg.ack_wait_ms, Some(info.start_seq))?;
        let (mut collected, mut acks, mut naks, mut max_seq) = (Vec::new(), Vec::new(), Vec::new(), 0u64);
        while collected.len() < info.max_msgs {
            let want = (info.max_msgs - collected.len()).min(self.cfg.batch_size.max(1));
            let pulled = self.js.pull_batch(&info.stream, &info.durable_consumer, want, Duration::from_millis(250), true)?;
            if pulled.is_empty() { break; }
            let mut hit_bound = false;
            for m in pulled {
                if m.stream_seq > 0 && m.stream_seq > info.end_seq_incl {
                    if let Some(r) = m.ack_reply { naks.push(r); }
                    hit_bound = true;
                } else if m.stream_seq > 0 && m.stream_seq < info.start_seq {
                    if let Some(r) = m.ack_reply { acks.push(r); }
                } else {
                    max_seq = max_seq.max(m.stream_seq);
                    if let Some(ref r) = m.ack_reply { acks.push(r.clone()); }
                    collected.push(m);
                }
            }
            if hit_bound || max_seq >= info.end_seq_incl { break; }
        }
        if !naks.is_empty() { let _ = self.js.nak_batch(&naks); }
        if collected.is_empty() {
            if !acks.is_empty() { self.js.ack_batch(&acks)?; }
            return Ok(Box::new(std::iter::empty()));
        }
        let slices: Vec<(&[u8], i64)> = collected.iter().map(|m| (m.payload.as_slice(), m.timestamp_ms)).collect();
        let ep = self.epoch_counter;
        self.epoch_counter = self.epoch_counter.saturating_add(1);
        let cb = self.codec.decode_batch(&slices, &spec.schema, self.pipeline_id, 1, ep)?;
        self.js.ack_batch(&acks)?;
        self.last_stream_seq = self.last_stream_seq.max(max_seq);
        Ok(Box::new(std::iter::once(Ok(cb.batch))))
    }
}

pub struct NatsJetStreamCdcStream {
    cfg: NatsSourceConfig, pipeline_id: u32, table_id: TableId,
    js: JetStreamClient, codec: Arc<dyn StreamFormatCodec>,
    default_schema: SchemaRef, table_schemas: BTreeMap<TableId, SchemaRef>,
    poll_timeout: Duration, emitted_seq: u64, acked_seq: u64,
    unacked: VecDeque<(u64, String)>, pending_events: VecDeque<CdcEvent>,
    next_xid: u64, next_epoch: u64,
}

impl NatsJetStreamCdcStream {
    pub fn emitted_seq(&self) -> u64 { self.emitted_seq }
    pub fn acked_seq(&self) -> u64 { self.acked_seq }
}

impl MultiplexedCdcStream for NatsJetStreamCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let info = self.js.stream_info(&self.cfg.stream)?;
        let cur = NatsJetStreamCursor::new(&self.cfg.stream, info.last_seq.max(self.emitted_seq)).to_opaque()?;
        Ok(CursorFence::DrainedWatermark { cursor: cur })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.pending_events.pop_front() { return Ok(Some(ev)); }
        let pulled = self.js.pull_batch(&self.cfg.stream, &self.cfg.durable_consumer, self.cfg.batch_size, self.poll_timeout, false)?;
        if pulled.is_empty() { return Ok(None); }
        let (mut fresh, mut redelivered_acks) = (Vec::with_capacity(pulled.len()), Vec::new());
        for m in pulled {
            if m.stream_seq > 0 && m.stream_seq <= self.emitted_seq {
                if m.stream_seq <= self.acked_seq { if let Some(r) = m.ack_reply { redelivered_acks.push(r); } }
            } else { fresh.push(m); }
        }
        if !redelivered_acks.is_empty() { let _ = self.js.ack_batch(&redelivered_acks); }
        if fresh.is_empty() { return Ok(None); }

        let (mut max_seq, mut max_ts) = (self.emitted_seq, 0i64);
        for m in &fresh {
            max_seq = max_seq.max(m.stream_seq);
            max_ts = max_ts.max(m.timestamp_ms);
            if let Some(ref r) = m.ack_reply { self.unacked.push_back((m.stream_seq, r.clone())); }
        }
        let slices: Vec<(&[u8], i64)> = fresh.iter().map(|m| (m.payload.as_slice(), m.timestamp_ms)).collect();
        let schema = self.table_schemas.get(&self.table_id).cloned().unwrap_or_else(|| Arc::clone(&self.default_schema));
        let ep = self.next_epoch;
        self.next_epoch = self.next_epoch.saturating_add(1);
        let batch = self.codec.decode_batch(&slices, &schema, self.pipeline_id, 1, ep)?;

        self.emitted_seq = max_seq;
        let xid = self.next_xid;
        self.next_xid = self.next_xid.saturating_add(1);
        let cursor = NatsJetStreamCursor::new(&self.cfg.stream, self.emitted_seq).to_opaque()?;
        self.pending_events.push_back(CdcEvent::Data { xid: Some(xid), table: self.table_id.clone(), cursor: cursor.clone(), batch });
        self.pending_events.push_back(CdcEvent::Commit { xid, cursor: cursor.clone(), commit_ts_ms: max_ts });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: max_ts }))
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = NatsJetStreamCursor::from_opaque(min_committed, &self.cfg.stream)?;
        self.acked_seq = self.acked_seq.max(parsed.last_stream_seq);
        let mut to_ack = Vec::new();
        while let Some(&(seq, _)) = self.unacked.front() {
            if seq <= self.acked_seq { if let Some((_, r)) = self.unacked.pop_front() { to_ack.push(r); } } else { break; }
        }
        if !to_ack.is_empty() { self.js.ack_batch(&to_ack)?; }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(spec.id.clone(), Arc::clone(&spec.schema));
        Ok(())
    }
}

struct PreparedChunk { reply_inbox: String, msg_count: usize, start: usize, end: usize }

pub struct NatsJetStreamSink {
    table_id: TableId, subject: String, key_columns: Vec<String>, accepts_ordered: bool, pipeline_id: u32,
    js: JetStreamClient, codec: Arc<dyn StreamFormatCodec>, schema: Option<TableSpec>,
    active_epoch: Option<u64>, staged_batches: Vec<ChangelogBatch>,
    prepared_wire_buf: Vec<u8>, prepared_chunks: Vec<PreparedChunk>,
    prepared_epoch: u64, last_committed_token: Option<String>,
}

impl NatsJetStreamSink {
    pub fn from_config(cfg: &NatsSinkConfig, target_table: &TableId, pk_columns: &[String], pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let (codec, _) = build_stream_codec(&cfg.format)?;
        let js = JetStreamClient::connect(&NatsConnectOptions::from_sink(cfg))?;
        let keys = if cfg.key_columns.is_empty() { pk_columns.to_vec() } else { cfg.key_columns.clone() };
        Ok(Self {
            table_id: target_table.clone(), subject: cfg.subject.clone(), key_columns: keys,
            accepts_ordered: matches!(cfg.format, StreamFormatConfig::CdcJson { .. }),
            pipeline_id, js, codec, schema: None, active_epoch: None,
            staged_batches: Vec::new(), prepared_wire_buf: Vec::with_capacity(32 * 1024),
            prepared_chunks: Vec::new(), prepared_epoch: 0, last_committed_token: None,
        })
    }

    fn sink_caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay, accepts_ordered_op_stream: self.accepts_ordered,
            supports_upsert: false, supports_delete_by_key: false, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for NatsJetStreamSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.schema.clone()) }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.schema = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let evolved = apply_evolutions_to_schema(self.schema.as_ref().map(|s| s.schema.as_ref()), actions);
                let pks = self.schema.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_else(|| self.key_columns.clone());
                self.schema = Some(TableSpec::new(table.clone(), evolved, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for NatsJetStreamSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, _txn_label: &str, epoch_id: u64, _mode: WriteMode) -> Result<(), ConnectorError> {
        self.active_epoch = Some(epoch_id); self.staged_batches.clear();
        self.prepared_wire_buf.clear(); self.prepared_chunks.clear(); Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let cb = sink_op_to_changelog(op, self.pipeline_id, self.active_epoch.unwrap_or(1))?;
        let rows = cb.batch.num_rows().saturating_sub(cb.batch.dlq_count()) as u64;
        self.staged_batches.push(cb); Ok(rows)
    }
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        self.prepared_wire_buf.clear(); self.prepared_chunks.clear(); self.prepared_epoch = epoch_id;
        let staged = std::mem::take(&mut self.staged_batches);
        let (mut row_idx, mut cur_inbox, mut cur_start, mut cur_count) = (0u64, String::new(), 0usize, 0usize);
        for cb in &staged {
            for msg in self.codec.encode_batch(cb, &self.key_columns)? {
                if cur_count == 0 { cur_inbox = self.js.alloc_reply_inbox("pub"); cur_start = self.prepared_wire_buf.len(); }
                let msg_id = format!("{txn_label}:{row_idx}");
                row_idx = row_idx.saturating_add(1);
                append_hpub_frame(&mut self.prepared_wire_buf, &self.subject, Some(&cur_inbox), &[("Nats-Msg-Id", &msg_id)], msg.value.as_deref().unwrap_or(&[]))?;
                cur_count += 1;
                let end = self.prepared_wire_buf.len();
                if cur_count >= MAX_PIPELINE_MSGS || (end - cur_start) >= MAX_PIPELINE_BYTES {
                    self.prepared_chunks.push(PreparedChunk { reply_inbox: std::mem::take(&mut cur_inbox), msg_count: cur_count, start: cur_start, end });
                    cur_count = 0;
                }
            }
        }
        if cur_count > 0 {
            let end = self.prepared_wire_buf.len();
            self.prepared_chunks.push(PreparedChunk { reply_inbox: cur_inbox, msg_count: cur_count, start: cur_start, end });
        }
        Ok(PreparedToken(format!("{txn_label}:{epoch_id}").into_bytes()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let label = String::from_utf8_lossy(&token.0).into_owned();
        if self.last_committed_token.as_deref() == Some(label.as_str()) && self.prepared_chunks.is_empty() {
            return Ok(SinkReceipt { sink_kind: "nats", epoch_or_version: self.prepared_epoch, physical_rows_written: 0, skipped_duplicate: true });
        }
        let (mut total_acked, mut dup_count) = (0u64, 0u64);
        for c in &self.prepared_chunks {
            let rep = self.js.publish_preframed_chunk(&c.reply_inbox, c.msg_count, &self.prepared_wire_buf[c.start..c.end])?;
            total_acked = total_acked.saturating_add(rep.total_acked);
            dup_count = dup_count.saturating_add(rep.duplicate_count);
        }
        let ep = self.active_epoch.take().unwrap_or(self.prepared_epoch);
        self.prepared_chunks.clear(); self.prepared_wire_buf.clear(); self.last_committed_token = Some(label);
        Ok(SinkReceipt {
            sink_kind: "nats", epoch_or_version: ep,
            physical_rows_written: total_acked.saturating_sub(dup_count),
            skipped_duplicate: total_acked > 0 && dup_count == total_acked,
        })
    }
    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_batches.clear(); self.prepared_chunks.clear(); self.prepared_wire_buf.clear(); self.active_epoch = None; Ok(())
    }
}
