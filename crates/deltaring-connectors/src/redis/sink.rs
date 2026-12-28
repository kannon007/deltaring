//! Redis / Valkey Pipelined & Cluster-Aware Transactional Sink (`redis::sink`).
//!
//! `prepare_epoch` pre-encodes pipelined RESP command chunks (`<= pipeline_batch` cmds /
//! `<= max_pipeline_bytes`) into reusable `Vec<u8>` buffers (or slot-tagged cluster batches) and
//! drops staged `RecordBatch`es immediately. `commit_epoch` flushes chunks in 1 RTT per chunk.

#![forbid(unsafe_code)]

use std::sync::Arc;

use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, RedisSinkConfig,
    RedisSinkDataType, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use super::client::{RedisClient, RedisClientConfig};
use super::cluster::RedisSession;
use super::codec::{
    compile_key_template, row_is_zero_weight, validate_redis_write_op, KeySegment,
    PreparedCommands, PreparedRedisEpoch,
};
use super::sink_encode::{encode_staged_ops, RedisEncodeCtx, StagedOp};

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

    fn has_key(&self) -> bool {
        !self.key_segments.is_empty() || !self.pk_columns.is_empty()
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let is_stream = self.cfg.data_type == RedisSinkDataType::Stream;
        let has_key = self.has_key();
        SinkCapabilities {
            commit_guarantee: if is_stream { CommitGuarantee::AtLeastOnce } else { CommitGuarantee::IdempotentReplay },
            accepts_ordered_op_stream: false,
            supports_upsert: !is_stream && has_key,
            supports_delete_by_key: !is_stream && has_key,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: self.cfg.data_type == RedisSinkDataType::Hash,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn encode_staged_ops(&self, txn_label: &str, ops: &[StagedOp]) -> Result<(PreparedCommands, u64), ConnectorError> {
        let ctx = RedisEncodeCtx {
            cfg: &self.cfg,
            table_id: &self.table_id,
            pk_columns: &self.pk_columns,
            key_segments: &self.key_segments,
            is_cluster: self.session.is_cluster(),
        };
        encode_staged_ops(&ctx, txn_label, ops)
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
        let is_stream = self.cfg.data_type == RedisSinkDataType::Stream;
        match op {
            SinkWriteOp::Append(rb) => {
                let n = rb.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::Upsert { batch: rb.clone(), changed_cols: None }); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                if !is_stream && !self.has_key() {
                    return Err(ConnectorError::InvalidInput(
                        "Redis sink Upsert requires pk_columns or key_template (supports_upsert = false)".into(),
                    ));
                }
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged_ops.push(StagedOp::Upsert { batch: batch.clone(), changed_cols: changed_cols_mask.map(|m| m.to_vec()) }); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(rb) => {
                if !is_stream && !self.has_key() {
                    return Err(ConnectorError::InvalidInput(
                        "Redis sink DeleteByKey requires pk_columns or key_template (supports_delete_by_key = false)".into(),
                    ));
                }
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
        if self.prepared.is_none() && self.last_committed_label.as_deref() == Some(tok.txn_label.as_str()) {
            self.active_epoch = None;
            return Ok(SinkReceipt { sink_kind: "redis", epoch_or_version: tok.epoch_id, physical_rows_written: 0, skipped_duplicate: true });
        }
        if tok.noop {
            let _ = self
                .prepared
                .as_ref()
                .filter(|p| p.epoch_id == tok.epoch_id && p.txn_label == tok.txn_label)
                .ok_or_else(|| ConnectorError::Transport("Redis prepared pipeline mismatch; replay epoch".into()))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn commit_epoch_rejects_stale_noop_and_dup_when_prepared_present() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let Ok((mut s, _)) = listener.accept() else { return };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 1024];
            while let Ok(n) = s.read(&mut buf) {
                if n == 0 { break; }
                let resp: &[u8] = if buf[..n].windows(5).any(|w| w.eq_ignore_ascii_case(b"HELLO")) {
                    b"-ERR unknown command\r\n"
                } else {
                    b"+OK\r\n"
                };
                if s.write_all(resp).is_err() { break; }
                let _ = s.flush();
            }
        });
        let cfg = RedisSinkConfig {
            host: addr.ip().to_string(), port: addr.port(), username: None, password: None, db: 0,
            cluster_mode: false, data_type: RedisSinkDataType::Hash, key_template: "t:{id}".into(),
            stream_key: None, stream_maxlen: None, ttl_seconds: None, pipeline_batch: 64,
            max_pipeline_bytes: 65_536, drop_column_policy: Default::default(),
            require_exact_once: false, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
        };
        let mut sink = RedisSink::from_config(&cfg, &TableId::new("redis", "t"), &["id".into()], 1).unwrap();
        sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
        let r1 = sink.commit_epoch(&tok1).unwrap();
        assert!(!r1.skipped_duplicate);
        assert_eq!(sink.last_committed_label.as_deref(), Some("ep1"));

        let stale_noop = PreparedToken(serde_json::to_vec(&RedisPreparedToken {
            txn_label: "ep2".into(), epoch_id: 2, rows: 0, noop: true,
        }).unwrap());
        assert!(matches!(sink.commit_epoch(&stale_noop), Err(ConnectorError::Transport(_))));
        assert_eq!(sink.last_committed_label.as_deref(), Some("ep1"));

        // Prepared ep3 present: replaying committed ep1 must NOT clobber prepared ep3.
        sink.begin_epoch("ep3", 3, WriteMode::Append).unwrap();
        let tok3 = sink.prepare_epoch("ep3", 3).unwrap();
        assert!(matches!(sink.commit_epoch(&tok1), Err(ConnectorError::Transport(_))));
        assert!(sink.prepared.is_some());
        let r3 = sink.commit_epoch(&tok3).unwrap();
        assert!(!r3.skipped_duplicate);
        assert_eq!(sink.last_committed_label.as_deref(), Some("ep3"));
        drop(sink);
        let _ = h.join();
    }
}
