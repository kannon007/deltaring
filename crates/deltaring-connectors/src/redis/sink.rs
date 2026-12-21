//! Redis / Valkey Pipelined & Cluster-Aware Transactional Sink (`redis::sink`).
//!
//! `prepare_epoch` pre-encodes pipelined RESP command chunks (`<= pipeline_batch` cmds /
//! `<= max_pipeline_bytes`) into reusable `Vec<u8>` buffers (or slot-tagged cluster batches) and
//! drops staged `RecordBatch`es immediately. `commit_epoch` flushes chunks in 1 RTT per chunk.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt8Array};
use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, PreparedToken,
    RedisSinkConfig, RedisSinkDataType, SinkCapabilities, SinkReceipt, SinkSchemaAdmin,
    SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use serde::{Deserialize, Serialize};

use crate::formats::columnar::write_arrow_cell_text;

use super::client::{RedisClient, RedisClientConfig};
use super::cluster::{hash_slot, RedisSession};
use super::codec::{
    compile_key_template, extract_non_null_fields, render_key_template, row_is_delete,
    row_is_zero_weight, validate_redis_write_op, write_row_json_zero_dom, KeySegment,
    PipelineEncoder, PreparedCommands, PreparedRedisEpoch,
};

enum StagedOp {
    Upsert { batch: RecordBatch, changed_cols: Option<Vec<bool>> },
    DeleteByKey(RecordBatch),
    OrderedChangelog(ChangelogBatch),
}

#[derive(Serialize, Deserialize)]
struct RedisPreparedToken {
    txn_label: String,
    epoch_id: u64,
    rows: u64,
    noop: bool,
}

/// Pure Safe-Rust pipelined & Cluster-aware Redis / Valkey Sink (`ManagedTableSink`).
pub struct RedisSink {
    cfg: RedisSinkConfig,
    table_id: TableId,
    pk_columns: Vec<String>,
    key_segments: Vec<KeySegment>,
    session: RedisSession,
    schema: Option<TableSpec>,
    active_epoch: Option<(String, u64, WriteMode)>,
    staged_ops: Vec<StagedOp>,
    prepared: Option<PreparedRedisEpoch>,
    last_committed_label: Option<String>,
}

impl RedisSink {
    pub fn from_config(
        cfg: &RedisSinkConfig,
        target_table: &TableId,
        pk_columns: &[String],
        _pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let key_segments = compile_key_template(&cfg.key_template)?;
        let session = RedisSession::connect(RedisClientConfig::from_sink_config(cfg))?;
        Ok(Self {
            cfg: cfg.clone(),
            table_id: target_table.clone(),
            pk_columns: pk_columns.to_vec(),
            key_segments,
            session,
            schema: None,
            active_epoch: None,
            staged_ops: Vec::new(),
            prepared: None,
            last_committed_label: None,
        })
    }

    pub fn staged_op_count(&self) -> usize {
        self.staged_ops.len()
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let is_stream = self.cfg.data_type == RedisSinkDataType::Stream;
        SinkCapabilities {
            commit_guarantee: if is_stream { CommitGuarantee::AtLeastOnce } else { CommitGuarantee::IdempotentReplay },
            accepts_ordered_op_stream: false,
            supports_upsert: !is_stream,
            supports_delete_by_key: !is_stream,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: self.cfg.data_type == RedisSinkDataType::Hash,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn encode_staged_ops(&self, txn_label: &str, ops: &[StagedOp]) -> Result<(PreparedCommands, u64), ConnectorError> {
        let mut enc = PipelineEncoder::new(
            self.session.is_cluster(),
            self.cfg.pipeline_batch.max(1),
            self.cfg.max_pipeline_bytes.max(1024),
        );
        let ttl_str = self.cfg.ttl_seconds.map(|t| t.to_string());
        let maxlen_str = self.cfg.stream_maxlen.map(|m| m.to_string());
        let (mut key_buf, mut val_buf, mut json_buf) = (String::with_capacity(64), String::with_capacity(128), Vec::with_capacity(256));
        let (mut row_seq, mut total_rows) = (0u64, 0u64);

        for op in ops {
            match op {
                StagedOp::Upsert { batch, changed_cols } => {
                    for r in 0..batch.num_rows() {
                        row_seq += 1;
                        self.encode_row(&mut enc, batch, r, false, changed_cols.as_deref(), txn_label, row_seq, ttl_str.as_deref(), maxlen_str.as_deref(), &mut key_buf, &mut val_buf, &mut json_buf)?;
                        total_rows += 1;
                    }
                }
                StagedOp::DeleteByKey(batch) => {
                    for r in 0..batch.num_rows() {
                        row_seq += 1;
                        self.encode_row(&mut enc, batch, r, true, None, txn_label, row_seq, ttl_str.as_deref(), maxlen_str.as_deref(), &mut key_buf, &mut val_buf, &mut json_buf)?;
                        total_rows += 1;
                    }
                }
                StagedOp::OrderedChangelog(cb) => {
                    let rb = &cb.batch.payload;
                    let op_arr = rb.schema().index_of(ORDERED_OP_COLUMN).ok()
                        .and_then(|i| rb.column(i).as_any().downcast_ref::<UInt8Array>());
                    for r in 0..rb.num_rows() {
                        if !cb.batch.is_row_valid(r) || row_is_zero_weight(cb, r) { continue; }
                        row_seq += 1;
                        let is_del = row_is_delete(cb, op_arr, r);
                        self.encode_row(&mut enc, rb, r, is_del, cb.changed_cols_mask.as_deref(), txn_label, row_seq, ttl_str.as_deref(), maxlen_str.as_deref(), &mut key_buf, &mut val_buf, &mut json_buf)?;
                        total_rows += 1;
                    }
                }
            }
        }
        Ok((enc.finish(), total_rows))
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_row(
        &self, enc: &mut PipelineEncoder, rb: &RecordBatch, row: usize, is_delete: bool,
        changed_cols: Option<&[bool]>, txn_label: &str, row_seq: u64,
        ttl_str: Option<&str>, maxlen_str: Option<&str>,
        key_buf: &mut String, val_buf: &mut String, json_buf: &mut Vec<u8>,
    ) -> Result<(), ConnectorError> {
        self.resolve_row_key(rb, row, txn_label, row_seq, key_buf)?;
        let key_bytes = key_buf.as_bytes();
        let slot = hash_slot(key_bytes);

        match self.cfg.data_type {
            RedisSinkDataType::Hash => {
                if is_delete {
                    enc.push(slot, &[b"DEL", key_bytes]);
                    return Ok(());
                }
                let ef = extract_non_null_fields(rb, row, changed_cols, val_buf)?;
                if !ef.names.is_empty() || (changed_cols.is_none() && ef.null_names.is_empty()) {
                    let mut args: Vec<&[u8]> = Vec::with_capacity(2 + ef.names.len() * 2);
                    args.extend_from_slice(&[b"HSET", key_bytes]);
                    if ef.names.is_empty() {
                        args.extend_from_slice(&[b"_empty", b""]);
                    } else {
                        for (f, v) in ef.names.iter().zip(ef.vals.iter()) {
                            args.push(f);
                            args.push(v.as_bytes());
                        }
                    }
                    enc.push(slot, &args);
                }
                if !ef.null_names.is_empty() {
                    let mut hdel_args: Vec<&[u8]> = Vec::with_capacity(2 + ef.null_names.len());
                    hdel_args.extend_from_slice(&[b"HDEL", key_bytes]);
                    hdel_args.extend(ef.null_names.iter().copied());
                    enc.push(slot, &hdel_args);
                }
                if let Some(ttl) = ttl_str {
                    enc.push(slot, &[b"EXPIRE", key_bytes, ttl.as_bytes()]);
                }
            }
            RedisSinkDataType::JsonString => {
                if is_delete {
                    enc.push(slot, &[b"DEL", key_bytes]);
                    return Ok(());
                }
                write_row_json_zero_dom(json_buf, rb, row)?;
                if let Some(ttl) = ttl_str {
                    enc.push(slot, &[b"SET", key_bytes, json_buf.as_slice(), b"EX", ttl.as_bytes()]);
                } else {
                    enc.push(slot, &[b"SET", key_bytes, json_buf.as_slice()]);
                }
            }
            RedisSinkDataType::Stream => {
                let ef = extract_non_null_fields(rb, row, None, val_buf)?;
                let mut args: Vec<&[u8]> = Vec::with_capacity(8 + ef.names.len() * 2);
                args.extend_from_slice(&[b"XADD", key_bytes]);
                if let Some(ml) = maxlen_str {
                    args.extend_from_slice(&[b"MAXLEN", b"~", ml.as_bytes()]);
                }
                args.push(b"*");
                if is_delete && !ef.has_op {
                    args.extend_from_slice(&[b"_op", b"-1"]);
                }
                if ef.names.is_empty() && !is_delete {
                    args.extend_from_slice(&[b"_row", b"1"]);
                } else {
                    for (f, v) in ef.names.iter().zip(ef.vals.iter()) {
                        args.push(f);
                        args.push(v.as_bytes());
                    }
                }
                enc.push(slot, &args);
            }
        }
        Ok(())
    }

    fn resolve_row_key(&self, rb: &RecordBatch, row: usize, txn_label: &str, row_seq: u64, out: &mut String) -> Result<(), ConnectorError> {
        out.clear();
        if self.cfg.data_type == RedisSinkDataType::Stream {
            if let Some(sk) = self.cfg.stream_key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                out.push_str(sk);
                return Ok(());
            }
            if !self.key_segments.is_empty() {
                return render_key_template(&self.key_segments, rb, row, out);
            }
            out.push_str(&self.table_id.name);
            return Ok(());
        }
        if !self.key_segments.is_empty() {
            return render_key_template(&self.key_segments, rb, row, out);
        }
        let schema = rb.schema();
        let pk_idx: Vec<usize> = self.pk_columns.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        if pk_idx.len() == 1 && self.pk_columns[0] == "_key" {
            if !write_arrow_cell_text(out, rb.column(pk_idx[0]).as_ref(), row)? {
                return Err(ConnectorError::InvalidInput(format!("NULL value in Redis '_key' column at row {row}")));
            }
        } else if !pk_idx.is_empty() {
            out.push_str(&self.table_id.name);
            for ci in pk_idx {
                out.push(':');
                if !write_arrow_cell_text(out, rb.column(ci).as_ref(), row)? {
                    return Err(ConnectorError::InvalidInput(format!(
                        "NULL value in Redis PK column '{}' at row {row}",
                        schema.field(ci).name()
                    )));
                }
            }
        } else {
            let _ = write!(out, "{}:{txn_label}:{row_seq}", self.table_id.name);
        }
        Ok(())
    }
}

impl SinkSchemaAdmin for RedisSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(self.schema.clone()) }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                if self.pk_columns.is_empty() { self.pk_columns = pk_columns.clone(); }
                self.schema = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
            }
            TableSchemaPlan::Evolve(actions) => {
                let evolved = apply_evolutions_to_schema(self.schema.as_ref().map(|s| s.schema.as_ref()), actions);
                let pks = self.schema.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_else(|| self.pk_columns.clone());
                self.schema = Some(TableSpec::new(table.clone(), evolved, pks));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for RedisSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "Redis sink does not support WriteMode::OverwriteTable/OverwritePartition (use Append or Upsert)".into(),
            ));
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_ops.clear();
        self.prepared = None;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if self.active_epoch.is_none() {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        }
        validate_redis_write_op(&op, self.cfg.data_type)?;
        match op {
            SinkWriteOp::Append(rb) => {
                let n = rb.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::Upsert { batch: rb.clone(), changed_cols: None }); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::Upsert { batch: batch.clone(), changed_cols: changed_cols_mask.map(|m| m.to_vec()) }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(rb) => {
                let n = rb.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::DeleteByKey(rb.clone())); }
                Ok(n)
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                let n = (0..cb.batch.num_rows())
                    .filter(|&r| cb.batch.is_row_valid(r) && !row_is_zero_weight(cb, r))
                    .count() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::OrderedChangelog(cb.clone())); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for Redis sink".into())),
        }
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let ops = std::mem::take(&mut self.staged_ops);
        let (commands, rows) = self.encode_staged_ops(txn_label, &ops)?;
        drop(ops);
        self.prepared = Some(PreparedRedisEpoch {
            txn_label: txn_label.to_string(),
            epoch_id,
            commands,
            standalone_next_chunk: 0,
        });
        let tok = RedisPreparedToken { txn_label: txn_label.to_string(), epoch_id, rows, noop: rows == 0 };
        Ok(PreparedToken(serde_json::to_vec(&tok).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let tok: RedisPreparedToken = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if self.last_committed_label.as_deref() == Some(tok.txn_label.as_str()) {
            self.active_epoch = None;
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "redis", epoch_or_version: tok.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if tok.noop {
            if let Some(ref prep) = self.prepared {
                if prep.epoch_id != tok.epoch_id || prep.txn_label != tok.txn_label {
                    return Err(ConnectorError::Transport("Redis prepared pipeline mismatch; replay epoch".into()));
                }
            }
            self.active_epoch = None;
            self.prepared = None;
            self.last_committed_label = Some(tok.txn_label);
            return Ok(SinkReceipt { sink_kind: "redis", epoch_or_version: tok.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let prep = self
            .prepared
            .as_mut()
            .filter(|p| p.epoch_id == tok.epoch_id && p.txn_label == tok.txn_label)
            .ok_or_else(|| ConnectorError::Transport("Redis prepared pipeline missing; replay epoch".into()))?;
        match (&mut self.session, &prep.commands) {
            (RedisSession::Standalone(cli), PreparedCommands::Standalone(chunks)) => {
                while prep.standalone_next_chunk < chunks.len() {
                    let (buf, cnt) = &chunks[prep.standalone_next_chunk];
                    for rep in &cli.exec_pipeline(buf, *cnt)? {
                        RedisClient::check_reply_ok(rep, "sink pipeline")?;
                    }
                    prep.standalone_next_chunk += 1;
                }
            }
            (RedisSession::Cluster(cl), PreparedCommands::Cluster(batch)) => {
                for rep in &cl.exec_prepared_batch(batch, self.cfg.pipeline_batch.max(1), self.cfg.max_pipeline_bytes.max(1024))? {
                    RedisClient::check_reply_ok(rep, "cluster sink pipeline")?;
                }
            }
            _ => return Err(ConnectorError::Protocol("Redis sink session/pipeline mode mismatch".into())),
        }
        self.prepared = None;
        self.active_epoch = None;
        self.last_committed_label = Some(tok.txn_label);
        Ok(SinkReceipt { sink_kind: "redis", epoch_or_version: tok.epoch_id, physical_rows_written: tok.rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None;
        self.staged_ops.clear();
        self.prepared = None;
        Ok(())
    }
}
