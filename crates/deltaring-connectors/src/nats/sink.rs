//! NATS JetStream Deduplicated Transactional Sink (`nats::sink`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, NatsSinkConfig,
    PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, StreamFormatConfig,
    TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};

use crate::formats::{build_stream_codec, StreamFormatCodec};

use super::jetstream::JetStreamClient;
use super::sink_op_to_changelog;
use super::wire::{append_hpub_frame, NatsConnectOptions};

const MAX_PIPELINE_MSGS: usize = 256;
const MAX_PIPELINE_BYTES: usize = 512 * 1024;

struct PreparedMsg {
    msg_id: String,
    payload_start: usize,
    payload_end: usize,
    logical_rows: u64,
}

struct PreparedChunk {
    msgs: Vec<PreparedMsg>,
    delivered: bool,
    delivered_rows: u64,
    delivered_acked: u64,
    delivered_dups: u64,
}

pub struct NatsJetStreamSink {
    table_id: TableId,
    subject: String,
    key_columns: Vec<String>,
    accepts_ordered: bool,
    pipeline_id: u32,
    js: JetStreamClient,
    codec: Arc<dyn StreamFormatCodec>,
    schema: Option<TableSpec>,
    active_epoch: Option<u64>,
    staged_batches: Vec<ChangelogBatch>,
    prepared_payload_buf: Vec<u8>,
    prepared_wire_buf: Vec<u8>,
    prepared_chunks: Vec<PreparedChunk>,
    prepared_epoch: u64,
    prepared_token: Option<String>,
    last_committed_token: Option<String>,
}

impl NatsJetStreamSink {
    pub fn from_config(
        cfg: &NatsSinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let (codec, _) = build_stream_codec(&cfg.format)?;
        let js = JetStreamClient::connect(&NatsConnectOptions::from_sink(cfg))?;
        let keys = if cfg.key_columns.is_empty() { pk_columns.to_vec() } else { cfg.key_columns.clone() };
        Ok(Self {
            table_id: target_table.clone(),
            subject: cfg.subject.clone(),
            key_columns: keys,
            accepts_ordered: matches!(cfg.format, StreamFormatConfig::CdcJson { .. }),
            pipeline_id,
            js,
            codec,
            schema: None,
            active_epoch: None,
            staged_batches: Vec::new(),
            prepared_payload_buf: Vec::with_capacity(32 * 1024),
            prepared_wire_buf: Vec::with_capacity(32 * 1024),
            prepared_chunks: Vec::new(),
            prepared_epoch: 0,
            prepared_token: None,
            last_committed_token: None,
        })
    }

    fn sink_caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: self.accepts_ordered,
            supports_upsert: false,
            supports_delete_by_key: false,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for NatsJetStreamSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.schema.clone())
    }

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

    fn begin_epoch(&mut self, _txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "NatsJetStreamSink does not support WriteMode::OverwriteTable/OverwritePartition (append-only stream sink)".into(),
            ));
        }
        self.active_epoch = Some(epoch_id);
        self.staged_batches.clear();
        self.prepared_payload_buf.clear();
        self.prepared_wire_buf.clear();
        self.prepared_chunks.clear();
        self.prepared_token = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let Some(ep) = self.active_epoch else {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        };
        let cb = sink_op_to_changelog(op, self.pipeline_id, ep, self.accepts_ordered)?;
        let rows = cb.batch.num_rows().saturating_sub(cb.batch.dlq_count()) as u64;
        self.staged_batches.push(cb);
        Ok(rows)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        self.prepared_payload_buf.clear();
        self.prepared_wire_buf.clear();
        self.prepared_chunks.clear();
        self.prepared_epoch = epoch_id;
        let staged = std::mem::take(&mut self.staged_batches);
        let (mut row_idx, mut cur_msgs, mut cur_bytes) = (0u64, Vec::new(), 0usize);

        for cb in &staged {
            let valid_rows = cb.batch.num_rows().saturating_sub(cb.batch.dlq_count()) as u64;
            let msgs = self.codec.encode_batch(cb, &self.key_columns)?;
            let msg_len = msgs.len() as u64;
            if msg_len == 0 {
                continue;
            }
            let base_rows = valid_rows / msg_len;
            let rem_rows = valid_rows % msg_len;
            for (mi, msg) in msgs.into_iter().enumerate() {
                let logical_rows = base_rows + u64::from((mi as u64) < rem_rows);
                let msg_id = format!("{txn_label}:{epoch_id}:{row_idx}");
                row_idx = row_idx.saturating_add(1);
                let pl = msg.value.as_deref().unwrap_or(&[]);
                let hdr_len = 12 + "Nats-Msg-Id".len() + 2 + msg_id.len() + 2;
                self.js.check_max_payload(hdr_len.saturating_add(pl.len()))?;
                let payload_start = self.prepared_payload_buf.len();
                self.prepared_payload_buf.extend_from_slice(pl);
                let payload_end = self.prepared_payload_buf.len();
                cur_bytes = cur_bytes.saturating_add(hdr_len + pl.len() + 64);
                cur_msgs.push(PreparedMsg { msg_id, payload_start, payload_end, logical_rows });
                if cur_msgs.len() >= MAX_PIPELINE_MSGS || cur_bytes >= MAX_PIPELINE_BYTES {
                    self.prepared_chunks.push(PreparedChunk {
                        msgs: std::mem::take(&mut cur_msgs),
                        delivered: false,
                        delivered_rows: 0,
                        delivered_acked: 0,
                        delivered_dups: 0,
                    });
                    cur_bytes = 0;
                }
            }
        }
        if !cur_msgs.is_empty() {
            self.prepared_chunks.push(PreparedChunk {
                msgs: cur_msgs,
                delivered: false,
                delivered_rows: 0,
                delivered_acked: 0,
                delivered_dups: 0,
            });
        }
        let token_str = format!("{txn_label}:{epoch_id}");
        self.prepared_token = Some(token_str.clone());
        Ok(PreparedToken(token_str.into_bytes()))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let label = String::from_utf8_lossy(&token.0).into_owned();
        if self.prepared_token.is_none() && self.last_committed_token.as_deref() == Some(label.as_str()) {
            return Ok(SinkReceipt {
                sink_kind: "nats",
                epoch_or_version: self.prepared_epoch,
                physical_rows_written: 0,
                skipped_duplicate: true,
            });
        }
        if self.prepared_token.as_deref() != Some(label.as_str()) {
            return Err(ConnectorError::Protocol(format!(
                "NATS commit_epoch token mismatch: got '{label}', expected {:?}",
                self.prepared_token
            )));
        }
        let (mut total_acked, mut dup_count, mut logical_written) = (0u64, 0u64, 0u64);
        for chunk in &mut self.prepared_chunks {
            if chunk.delivered {
                total_acked = total_acked.saturating_add(chunk.delivered_acked);
                dup_count = dup_count.saturating_add(chunk.delivered_dups);
                logical_written = logical_written.saturating_add(chunk.delivered_rows);
                continue;
            }
            // Allocate a fresh reply inbox & re-frame on every attempt (incl. post-reconnect retry).
            let (subject, payload_buf) = (&self.subject, &self.prepared_payload_buf);
            let msgs = &chunk.msgs;
            let rep = self.js.publish_framed_with_retry(
                msgs.len(),
                &mut self.prepared_wire_buf,
                |inbox, wire_buf| {
                    for m in msgs {
                        let pl = &payload_buf[m.payload_start..m.payload_end];
                        append_hpub_frame(wire_buf, subject, Some(inbox), &[("Nats-Msg-Id", &m.msg_id)], pl)?;
                    }
                    Ok(())
                },
            )?;
            let mut chunk_written = 0u64;
            for (m, is_dup) in chunk.msgs.iter().zip(rep.dup_flags.iter().copied()) {
                if !is_dup {
                    chunk_written = chunk_written.saturating_add(m.logical_rows);
                }
            }
            chunk.delivered = true;
            chunk.delivered_rows = chunk_written;
            chunk.delivered_acked = rep.total_acked;
            chunk.delivered_dups = rep.duplicate_count;
            total_acked = total_acked.saturating_add(rep.total_acked);
            dup_count = dup_count.saturating_add(rep.duplicate_count);
            logical_written = logical_written.saturating_add(chunk_written);
        }
        let ep = self.active_epoch.take().unwrap_or(self.prepared_epoch);
        self.prepared_chunks.clear();
        self.prepared_payload_buf.clear();
        self.prepared_wire_buf.clear();
        self.prepared_token = None;
        self.last_committed_token = Some(label);
        Ok(SinkReceipt {
            sink_kind: "nats",
            epoch_or_version: ep,
            physical_rows_written: logical_written,
            skipped_duplicate: total_acked > 0 && dup_count == total_acked,
        })
    }

    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_batches.clear();
        self.prepared_chunks.clear();
        self.prepared_payload_buf.clear();
        self.prepared_wire_buf.clear();
        self.prepared_token = None;
        self.active_epoch = None;
        Ok(())
    }
}
