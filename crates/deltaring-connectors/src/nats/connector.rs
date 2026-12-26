//! NATS JetStream Batch/CDC Source & Deduplicated Transactional Sink (`nats::connector`).
//!
//! - [`NatsJetStreamSource`]: `SourceMetadata + SplitEnumerator + SplitReader` using ephemeral
//!   ordered pull consumers (`ack_policy: "none"`, `opt_start_seq = start_seq`) for zero premature `+ACK`.
//! - [`NatsJetStreamCdcStream`]: re-exported from `nats::cdc_stream`.
//! - [`NatsJetStreamSink`]: re-exported from `nats::sink`.

#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    ConnectorError, NamespaceFilter, NatsSourceConfig, OpaqueCursor, SourceCapabilities,
    SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::formats::{build_stream_codec, StreamFormatCodec};

pub use super::cdc_stream::NatsJetStreamCdcStream;
use super::jetstream::JetStreamClient;
pub use super::sink::NatsJetStreamSink;
use super::wire::NatsConnectOptions;
pub use super::NatsJetStreamCursor;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NatsSplitEnumState {
    next_seq: u64,
    end_seq_incl: u64,
    next_split_id: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct NatsSplitPayload {
    stream: String,
    durable_consumer: String,
    start_seq: u64,
    end_seq_incl: u64,
    max_msgs: usize,
}

pub struct NatsJetStreamSource {
    cfg: NatsSourceConfig,
    pipeline_id: u32,
    table_id: TableId,
    js: JetStreamClient,
    codec: Arc<dyn StreamFormatCodec>,
    schema: SchemaRef,
    incremental_from_seq: Option<u64>,
    last_stream_seq: u64,
    epoch_counter: u64,
}

impl NatsJetStreamSource {
    pub fn from_config(cfg: &NatsSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let (codec, schema) = build_stream_codec(&cfg.format)?;
        let mut js = JetStreamClient::connect(&NatsConnectOptions::from_source(cfg))?;
        let _ = js.stream_info(&cfg.stream)?;
        let tbl = cfg.table.clone().unwrap_or_else(|| cfg.stream.clone());
        Ok(Self {
            cfg: cfg.clone(),
            pipeline_id,
            table_id: TableId::new(cfg.namespace.clone(), tbl),
            js,
            codec,
            schema,
            incremental_from_seq: None,
            last_stream_seq: 0,
            epoch_counter: 1,
        })
    }

    pub fn open_cdc_stream(
        cfg: &NatsSourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<NatsJetStreamCdcStream, ConnectorError> {
        NatsJetStreamCdcStream::open(cfg, pipeline_id, tables, resume_cursor, poll_timeout)
    }
}

impl SourceMetadata for NatsJetStreamSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: false,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let _ = self.js.stream_info(&self.cfg.stream)?;
        if let Some(ref nss) = filter.namespaces {
            if !nss.iter().any(|n| n == &self.table_id.namespace) {
                return Ok(Vec::new());
            }
        }
        Ok(vec![self.table_id.clone()])
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        let mut spec = TableSpec::new(table.clone(), Arc::clone(&self.schema), self.cfg.pk_columns.clone());
        spec.properties.insert("deltaring.incremental_lineage".into(), "stream".into());
        Ok(spec)
    }
}

impl SplitEnumerator for NatsJetStreamSource {
    fn next_split(
        &mut self,
        _spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let mut state: NatsSplitEnumState = match cursor {
            Some(c) if !c.0.is_empty() => serde_json::from_slice(&c.0)
                .map_err(|e| ConnectorError::InvalidInput(format!("bad NATS split cursor: {e}")))?,
            _ => {
                let info = self.js.stream_info(&self.cfg.stream)?;
                let first = info.first_seq.max(1);
                let start = self
                    .incremental_from_seq
                    .map_or(first, |s| s.saturating_add(1).max(first));
                if info.messages == 0 || info.last_seq == 0 || start > info.last_seq {
                    return Ok(None);
                }
                NatsSplitEnumState { next_seq: start, end_seq_incl: info.last_seq, next_split_id: 1 }
            }
        };
        if state.next_seq > state.end_seq_incl {
            return Ok(None);
        }
        let chunk_end = state
            .next_seq
            .saturating_add((target_rows.max(1) as u64).saturating_sub(1))
            .min(state.end_seq_incl);
        let payload = serde_json::to_vec(&NatsSplitPayload {
            stream: self.cfg.stream.clone(),
            durable_consumer: self.cfg.durable_consumer.clone(),
            start_seq: state.next_seq,
            end_seq_incl: chunk_end,
            max_msgs: (chunk_end - state.next_seq + 1) as usize,
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let split_id = state.next_split_id.max(1);
        state.next_seq = chunk_end.saturating_add(1);
        state.next_split_id = split_id.saturating_add(1);
        let next_cur = SplitCursor(
            serde_json::to_vec(&state).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        );
        Ok(Some((SplitDesc { split_id, payload }, next_cur)))
    }

    fn incremental_high_water(&mut self, _table: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let info = self.js.stream_info(&self.cfg.stream)?;
        Ok(Some(NatsJetStreamCursor::new(&self.cfg.stream, info.last_seq).to_opaque()?))
    }

    fn configure_incremental_from(
        &mut self,
        _table: &TableId,
        since: Option<&OpaqueCursor>,
    ) -> Result<(), ConnectorError> {
        self.incremental_from_seq = match since {
            Some(c) if !c.raw_bytes().is_empty() || !c.meta_bytes().is_empty() => {
                Some(NatsJetStreamCursor::from_opaque(c, &self.cfg.stream)?.last_stream_seq)
            }
            _ => None,
        };
        Ok(())
    }

    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        let st: NatsSplitEnumState = serde_json::from_slice(&cursor.0).ok()?;
        NatsJetStreamCursor::new(&self.cfg.stream, st.next_seq.saturating_sub(1))
            .to_opaque()
            .ok()
    }
}

impl SplitReader for NatsJetStreamSource {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let info: NatsSplitPayload = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::InvalidInput(format!("bad NATS split payload: {e}")))?;
        // Use an ephemeral ordered pull consumer (ack_policy: "none", opt_start_seq = start_seq)
        // so read_split NEVER prematurely +ACKs messages on a durable consumer before sink commit.
        let ephem_consumer =
            self.js.create_ephemeral_pull_consumer(&info.stream, &self.cfg.subject, info.start_seq)?;
        let (mut collected, mut max_seq) = (Vec::new(), 0u64);
        let pull_res = (|| -> Result<(), ConnectorError> {
            while collected.len() < info.max_msgs {
                let want = (info.max_msgs - collected.len()).min(self.cfg.batch_size.max(1));
                let pulled = self.js.pull_batch(
                    &info.stream,
                    &ephem_consumer,
                    want,
                    Duration::from_millis(250),
                    true,
                )?;
                if pulled.is_empty() {
                    break;
                }
                let mut hit_bound = false;
                for m in pulled {
                    if m.stream_seq > 0 && m.stream_seq > info.end_seq_incl {
                        hit_bound = true;
                    } else if m.stream_seq == 0 || m.stream_seq >= info.start_seq {
                        max_seq = max_seq.max(m.stream_seq);
                        collected.push(m);
                    }
                }
                if hit_bound || max_seq >= info.end_seq_incl {
                    break;
                }
            }
            Ok(())
        })();
        let _ = self.js.delete_consumer(&info.stream, &ephem_consumer);
        pull_res?;
        if collected.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        let slices: Vec<(&[u8], i64)> = collected
            .iter()
            .map(|m| (m.payload.as_slice(), m.timestamp_ms))
            .collect();
        let ep = self.epoch_counter;
        self.epoch_counter = self.epoch_counter.saturating_add(1);
        let cb = self.codec.decode_batch(&slices, &spec.schema, self.pipeline_id, 1, ep)?;
        self.last_stream_seq = self.last_stream_seq.max(max_seq);
        Ok(Box::new(std::iter::once(Ok(cb.batch))))
    }
}
