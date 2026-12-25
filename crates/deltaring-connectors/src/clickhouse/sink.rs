//! Native Pure Safe-Rust ClickHouse Transactional Sink (`clickhouse::sink`).
//!
//! Two-phase `ArrowStream` pipeline: `prepare_epoch` encodes staged Arrow batches into
//! reusable-buffer IPC chunks and drops raw `RecordBatch` memory; `commit_epoch` only sends HTTP.

use std::collections::VecDeque;
use std::sync::{atomic::{AtomicBool, AtomicUsize, Ordering}, Arc};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, ChangelogBatch, CommitGuarantee, ConnectorError, DropColumnPolicy,
    PreparedToken, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::clickhouse::ddl::{
    inspect_clickhouse_table, render_clickhouse_alter_table_sql,
    render_clickhouse_create_table_sql_with_caps, table_info_to_spec,
};
use crate::clickhouse::sink_lower::{
    attach_engine_columns, lower_ordered_changelog_batch, next_version_slice_from,
};
use crate::clickhouse::stream_ingest::{build_insert_arrow_stream_sql, same_wire_schema};
use crate::clickhouse::{
    ClickHouseCapabilities, ClickHouseEngine, ClickHouseHttpClient, ClickHouseStreamIngestConfig,
    ClickHouseStreamIngester,
};
use crate::error::LakehouseError;

#[derive(Serialize, Deserialize)]
struct ClickHousePreparedPayload {
    txn_label: String, epoch_id: u64, noop: bool, truncate_before_insert: bool,
}

#[derive(Debug)]
struct PreparedChunk {
    query: String,
    rows: u64,
    body: Option<Vec<u8>>, // None => zero-copy in ingester.ipc_buf()
    delivered: AtomicBool,
}

#[derive(Debug)]
pub struct ClickHouseSink {
    client: ClickHouseHttpClient,
    table_id: TableId,
    pk_columns: Vec<String>,
    engine: ClickHouseEngine,
    order_by: Vec<String>,
    non_replicated_dedup_window: u64,
    drop_policy: DropColumnPolicy,
    target_schema: Option<SchemaRef>,
    active_epoch: Option<(String, u64, WriteMode)>,
    staged_batches: Vec<RecordBatch>,
    prepared_chunks: Option<(u64, Vec<PreparedChunk>)>,
    prepared_truncated: bool,
    row_seq: u64,
    ingester: ClickHouseStreamIngester,
    server_caps: Option<ClickHouseCapabilities>,
}

impl ClickHouseSink {
    pub fn new(client: ClickHouseHttpClient, table_id: TableId, pk_columns: Vec<String>, engine: ClickHouseEngine) -> Self {
        let server_caps = client.cached_capabilities();
        Self {
            client, table_id, pk_columns, engine, order_by: Vec::new(),
            non_replicated_dedup_window: 1_000, drop_policy: DropColumnPolicy::KeepNullable,
            target_schema: None, active_epoch: None, staged_batches: Vec::new(),
            prepared_chunks: None, prepared_truncated: false, row_seq: 1,
            ingester: ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig::default()),
            server_caps,
        }
    }

    pub fn with_order_by(mut self, cols: Vec<String>) -> Self { self.order_by = cols; self }
    pub fn with_non_replicated_dedup_window(mut self, w: u64) -> Self { self.non_replicated_dedup_window = w; self }
    pub fn with_drop_policy(mut self, p: DropColumnPolicy) -> Self { self.drop_policy = p; self }
    pub fn with_server_capabilities(mut self, caps: ClickHouseCapabilities) -> Self {
        self.client.set_cached_capabilities(caps); self.server_caps = Some(caps); self
    }
    pub fn client_mut(&mut self) -> &mut ClickHouseHttpClient { &mut self.client }

    fn detect_server_caps(&mut self) -> Result<ClickHouseCapabilities, LakehouseError> {
        if let Some(caps) = self.server_caps { return Ok(caps); }
        let caps = self.client.server_capabilities()?;
        self.server_caps = Some(caps);
        Ok(caps)
    }

    fn check_engine_caps(&self, caps: ClickHouseCapabilities) -> Result<(), ConnectorError> {
        if !caps.supports_replacing_is_deleted && matches!(self.engine, ClickHouseEngine::ReplacingMergeTree { .. }) {
            return Err(ConnectorError::PreflightRejected(format!(
                "ClickHouse {} does not support ReplacingMergeTree with is_deleted column (requires >= 23.2); upgrade ClickHouse or use CollapsingMergeTree",
                caps.version_display()
            )));
        }
        Ok(())
    }

    fn sink_caps(&self) -> SinkCapabilities {
        let ordered = self.engine.is_ordered_changelog();
        let commit_guarantee = if self.server_caps.is_some_and(|c| !c.supports_insert_dedup_token) {
            CommitGuarantee::AtLeastOnce
        } else {
            CommitGuarantee::IdempotentReplay
        };
        SinkCapabilities {
            commit_guarantee, accepts_ordered_op_stream: ordered,
            supports_upsert: ordered, supports_delete_by_key: ordered, supports_exact_keyless_delete: false,
            supports_partial_column_update: false, supports_partition_overwrite: false,
            supports_online_ddl: true, case_sensitive_identifiers: true,
        }
    }

    fn lower_ordered_changelog(&mut self, cb: &ChangelogBatch, epoch_id: u64) -> Result<Option<RecordBatch>, LakehouseError> {
        let dedup_keys = if !self.order_by.is_empty() { &self.order_by } else { &self.pk_columns };
        lower_ordered_changelog_batch(&self.engine, dedup_keys, cb, epoch_id, &mut |eid, cnt| {
            next_version_slice_from(&mut self.row_seq, eid, cnt)
        })
    }

    fn wrap_positive_or_delete_batch(&mut self, batch: &RecordBatch, epoch_id: u64, is_delete: bool) -> Result<Option<RecordBatch>, LakehouseError> {
        let n = batch.num_rows();
        if n == 0 { return Ok(None); }
        let sign_val = if is_delete { -1i8 } else { 1i8 };
        attach_engine_columns(
            &self.engine, batch, epoch_id, vec![sign_val; n], Some(vec![u8::from(is_delete); n]),
            &mut |eid, cnt| next_version_slice_from(&mut self.row_seq, eid, cnt),
        )
    }

    fn prepare_chunks(&mut self, batches: Vec<RecordBatch>) -> Result<Vec<PreparedChunk>, LakehouseError> {
        let cfg = self.ingester.config().clone();
        let (max_rows, max_bytes) = (cfg.target_batch_rows.max(1), cfg.target_batch_bytes.max(1));
        let mut q = VecDeque::from(batches);
        let mut chunks = Vec::new();
        while let Some(front) = q.front() {
            if front.num_rows() == 0 { q.pop_front(); continue; }
            let anchor = front.schema();
            let (mut rows, mut bytes, mut take_n) = (front.num_rows(), front.get_array_memory_size(), 1usize);
            while take_n < q.len() {
                let next = &q[take_n];
                if next.num_rows() == 0 { take_n += 1; continue; }
                if !same_wire_schema(anchor.as_ref(), next.schema().as_ref()) { break; }
                let (nr, nb) = (next.num_rows(), next.get_array_memory_size());
                if rows.saturating_add(nr) > max_rows || bytes.saturating_add(nb) > max_bytes { break; }
                rows += nr;
                bytes += nb;
                take_n += 1;
            }
            let group: Vec<RecordBatch> = q.drain(..take_n).collect();
            let (wire_schema, encoded_rows) = match self.ingester.encode_batches_into_buf(&group) {
                Ok(v) => v,
                Err(e) => { self.ingester.reset_buf(); return Err(e); }
            };
            drop(group);
            let has_more = q.iter().any(|b| b.num_rows() > 0);
            if encoded_rows > 0 {
                let query = build_insert_arrow_stream_sql(&self.table_id.namespace, &self.table_id.name, wire_schema.as_ref());
                let body = if has_more { Some(self.ingester.ipc_buf().to_vec()) } else { None };
                if has_more { self.ingester.reset_buf(); }
                chunks.push(PreparedChunk { query, rows: encoded_rows as u64, body, delivered: AtomicBool::new(false) });
            } else {
                self.ingester.reset_buf();
            }
        }
        Ok(chunks)
    }
}

fn send_chunk(
    cli: &mut ClickHouseHttpClient, lbl: &str, idx: usize, c: &PreparedChunk, ipc: &[u8], supports_dedup_token: bool,
) -> Result<u64, LakehouseError> {
    let suf = (idx > 0).then(|| format!("{lbl}_s{idx}"));
    let mut params = vec![("query", c.query.as_str()), ("insert_deduplicate", "1")];
    if supports_dedup_token {
        params.push(("insert_deduplication_token", suf.as_deref().unwrap_or(lbl)));
    }
    cli.post_with_failover(&params, "application/octet-stream", c.body.as_deref().unwrap_or(ipc))?;
    Ok(c.rows)
}

impl SinkSchemaAdmin for ClickHouseSink {
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let _ = self.detect_server_caps()?;
        let hidden = self.engine.internal_column_names();
        let Some(info) = inspect_clickhouse_table(&mut self.client, &table.namespace, &table.name, &hidden)? else {
            return Ok(None);
        };
        if table == &self.table_id {
            self.target_schema = Some(Arc::clone(&info.schema));
            if self.pk_columns.is_empty() { self.pk_columns = info.pk_columns.clone(); }
        }
        Ok(Some(table_info_to_spec(&info)))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput("ClickHouseSink table mismatch".into()));
        }
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                let caps = self.detect_server_caps()?;
                let eff_pks = if pk_columns.is_empty() { self.pk_columns.clone() } else { pk_columns.clone() };
                let sql = render_clickhouse_create_table_sql_with_caps(
                    &table.namespace, &table.name, schema.as_ref(), &eff_pks,
                    &self.engine, &self.order_by, self.non_replicated_dedup_window, caps,
                )?;
                self.client.execute(&sql)?;
                self.pk_columns = eff_pks;
                self.target_schema = Some(Arc::clone(schema));
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let stmts = render_clickhouse_alter_table_sql(
                    &table.namespace, &table.name, self.target_schema.as_deref(), actions,
                )?;
                for sql in &stmts { self.client.execute(sql)?; }
                self.target_schema = Some(apply_evolutions_to_schema(self.target_schema.as_deref(), actions));
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for ClickHouseSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.sink_caps() }

    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected("ClickHouseSink does not support WriteMode::OverwritePartition".into()));
        }
        if let Ok(caps) = self.detect_server_caps() {
            self.check_engine_caps(caps)?;
        }
        self.active_epoch = Some((txn_label.to_string(), epoch_id, mode));
        self.staged_batches.clear(); self.prepared_chunks = None;
        self.prepared_truncated = false; self.ingester.reset_buf(); self.row_seq = 1;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let Some((_, epoch_id, _)) = self.active_epoch.as_ref() else {
            return Err(ConnectorError::InvalidInput("write_op called before begin_epoch".into()));
        };
        let eid = *epoch_id;
        let built = match op {
            SinkWriteOp::OrderedChangelog(cb) => {
                if !self.engine.is_ordered_changelog() {
                    return Err(ConnectorError::InvalidInput(format!(
                        "ClickHouse MergeTree table '{}' does not support OrderedChangelog",
                        self.table_id
                    )));
                }
                if let Some(m) = cb.changed_cols_mask.as_deref() {
                    if m.len() != cb.batch.payload.num_columns() {
                        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                    }
                    if m.iter().any(|&c| !c) {
                        return Err(ConnectorError::InvalidInput(format!(
                            "ClickHouseSink '{}' does not support partial-column masks (supports_partial_column_update = false)",
                            self.table_id
                        )));
                    }
                }
                self.lower_ordered_changelog(cb, eid)?
            }
            SinkWriteOp::Append(b) => self.wrap_positive_or_delete_batch(b, eid, false)?,
            SinkWriteOp::Upsert { batch: b, changed_cols_mask } => {
                if !self.engine.is_ordered_changelog() {
                    return Err(ConnectorError::InvalidInput(format!(
                        "ClickHouse MergeTree table '{}' does not support Upsert (supports_upsert = false)",
                        self.table_id
                    )));
                }
                if let Some(m) = changed_cols_mask {
                    if m.len() != b.num_columns() {
                        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                    }
                    if m.iter().any(|&c| !c) {
                        return Err(ConnectorError::InvalidInput(format!(
                            "ClickHouseSink '{}' does not support partial-column Upsert masks (supports_partial_column_update = false)",
                            self.table_id
                        )));
                    }
                }
                self.wrap_positive_or_delete_batch(b, eid, false)?
            }
            SinkWriteOp::DeleteByKey(k) => {
                if !self.engine.is_ordered_changelog() {
                    return Err(ConnectorError::InvalidInput(format!(
                        "ClickHouse MergeTree table '{}' does not support DeleteByKey (supports_delete_by_key = false)",
                        self.table_id
                    )));
                }
                self.wrap_positive_or_delete_batch(k, eid, true)?
            }
            _ => return Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for ClickHouse".into())),
        };
        let Some(rb) = built else { return Ok(0); };
        let rows = rb.num_rows() as u64;
        self.staged_batches.push(rb);
        Ok(rows)
    }

    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let mode = self.active_epoch.as_ref().map(|(_, _, m)| m.clone()).unwrap_or(WriteMode::Append);
        let batches = std::mem::take(&mut self.staged_batches);
        let trunc = mode == WriteMode::OverwriteTable;
        let chunks = if batches.is_empty() {
            self.ingester.reset_buf();
            Vec::new()
        } else {
            self.prepare_chunks(batches)?
        };
        let noop = chunks.is_empty() && !trunc;
        self.prepared_chunks = Some((epoch_id, chunks));
        self.prepared_truncated = false;
        let payload = ClickHousePreparedPayload {
            txn_label: txn_label.to_string(), epoch_id, noop, truncate_before_insert: trunc,
        };
        Ok(PreparedToken(serde_json::to_vec(&payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let p: ClickHousePreparedPayload = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if p.noop {
            self.active_epoch = None; self.prepared_chunks = None; self.prepared_truncated = false; self.ingester.reset_buf();
            return Ok(SinkReceipt { sink_kind: "clickhouse", epoch_or_version: p.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        if !self.prepared_chunks.as_ref().is_some_and(|(eid, _)| *eid == p.epoch_id) {
            return Err(ConnectorError::Transport("ClickHouse prepared chunks missing; replay epoch".into()));
        }
        let caps = self.detect_server_caps()?;
        self.check_engine_caps(caps)?;
        let supports_dedup_token = caps.supports_insert_dedup_token;
        if p.truncate_before_insert && !self.prepared_truncated {
            let sql = format!("TRUNCATE TABLE IF EXISTS `{}`.`{}`", self.table_id.namespace.replace('`', "``"), self.table_id.name.replace('`', "``"));
            self.client.execute(&sql)?;
            self.prepared_truncated = true;
        }
        let ipc_buf = self.ingester.ipc_buf();
        let (_, chunks) = self.prepared_chunks.as_ref().expect("checked");
        let sequential = chunks.len() <= 1
            || matches!(self.engine, ClickHouseEngine::CollapsingMergeTree { .. });
        let res: Result<(), LakehouseError> = if sequential {
            for (i, c) in chunks.iter().enumerate() {
                if c.delivered.load(Ordering::Acquire) { continue; }
                send_chunk(&mut self.client, &p.txn_label, i, c, ipc_buf, supports_dedup_token)?;
                c.delivered.store(true, Ordering::Release);
            }
            Ok(())
        } else {
            let (next, cancel) = (AtomicUsize::new(0), AtomicBool::new(false));
            std::thread::scope(|s| {
                let hs: Vec<_> = (0..chunks.len().min(4)).map(|_| {
                    let (mut cli, cs, nxt, cnl, lbl) = (self.client.clone(), chunks.as_slice(), &next, &cancel, p.txn_label.as_str());
                    s.spawn(move || -> Result<(), LakehouseError> {
                        while !cnl.load(Ordering::Acquire) {
                            let i = nxt.fetch_add(1, Ordering::Relaxed);
                            let Some(c) = cs.get(i) else { return Ok(()); };
                            if c.delivered.load(Ordering::Acquire) { continue; }
                            match send_chunk(&mut cli, lbl, i, c, ipc_buf, supports_dedup_token) {
                                Ok(_) => c.delivered.store(true, Ordering::Release),
                                Err(e) => { cnl.store(true, Ordering::Release); return Err(e); }
                            }
                        }
                        Ok(())
                    })
                }).collect();
                let mut first_err: Option<LakehouseError> = None;
                for h in hs {
                    let r = h.join().unwrap_or_else(|_| Err(LakehouseError::Transport("clickhouse chunk thread panicked".into())));
                    if let Err(e) = r { first_err.get_or_insert(e); }
                }
                first_err.map_or(Ok(()), Err)
            })
        };
        res?;
        let total_rows: u64 = self.prepared_chunks.take().map_or(0, |(_, cs)| cs.iter().map(|c| c.rows).sum());
        self.active_epoch = None; self.prepared_truncated = false; self.ingester.reset_buf();
        Ok(SinkReceipt { sink_kind: "clickhouse", epoch_or_version: p.epoch_id, physical_rows_written: total_rows, skipped_duplicate: false })
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.active_epoch = None; self.staged_batches.clear(); self.prepared_chunks = None;
        self.prepared_truncated = false; self.ingester.reset_buf(); Ok(())
    }

    fn prefers_standard_arrow_wire(&self) -> bool { true }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{SinkWriteOp, TableId, TransactionalTableSink, WriteMode};

    use super::*;
    use crate::clickhouse::ClickHouseClientConfig;

    fn make_batch(start_id: i64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i64> = (start_id..start_id + rows as i64).collect();
        let names: Vec<String> = (0..rows).map(|i| format!("v_{}", start_id + i as i64)).collect();
        RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ]).expect("batch")
    }

    fn spawn_mock_ch(expected_reqs: usize) -> (String, thread::JoinHandle<Vec<(String, usize)>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = thread::spawn(move || {
            let mut seen = Vec::with_capacity(expected_reqs);
            for _ in 0..expected_reqs {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = stream.read(&mut buf).expect("read hdr");
                    assert!(n > 0);
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.expect("hdr end");
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let req_line = hdr.lines().next().unwrap_or("").to_string();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = stream.read(&mut buf).expect("read body");
                    assert!(n > 0);
                    raw.extend_from_slice(&buf[..n]);
                }
                let body = &raw[end..end + clen];
                let rows: usize = StreamReader::try_new(Cursor::new(body), None)
                    .expect("arrow ipc")
                    .map(|r| r.expect("batch").num_rows())
                    .sum();
                seen.push((req_line, rows));
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").expect("resp");
            }
            seen
        });
        (format!("http://{addr}"), handle)
    }

    fn make_sink(endpoint: String) -> ClickHouseSink {
        let client = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![endpoint], "default")).expect("client");
        ClickHouseSink::new(client, TableId::new("analytics", "events"), vec!["id".into()], ClickHouseEngine::MergeTree)
            .with_server_capabilities(ClickHouseCapabilities::default())
    }

    #[test]
    fn prepare_encodes_and_frees_staged_batches_with_zero_copy_single_chunk() {
        let (ep, server) = spawn_mock_ch(2);
        let mut sink = make_sink(ep);
        sink.ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 1024,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 4096,
            max_retained_ipc_buf_bytes: 8192,
        });

        // Epoch 1: single chunk stays zero-copy in ingester.ipc_buf() and releases staged_batches.
        sink.begin_epoch("ep_1", 1, WriteMode::Append).expect("begin1");
        sink.write_op(SinkWriteOp::Append(&make_batch(1, 5))).expect("write1");
        assert_eq!(sink.staged_batches.len(), 1);
        assert!(sink.ingester.ipc_buf().is_empty());

        let tok1 = sink.prepare_epoch("ep_1", 1).expect("prepare1");
        assert!(sink.staged_batches.is_empty(), "staged RecordBatch memory must be freed in prepare_epoch");
        assert!(!sink.ingester.ipc_buf().is_empty(), "ArrowStream must be encoded during prepare_epoch");
        let ptr1 = sink.ingester.ipc_buf().as_ptr();
        let cap1 = sink.ingester.ipc_buf_capacity();
        let (_, chunks1) = sink.prepared_chunks.as_ref().expect("prepared1");
        assert_eq!(chunks1.len(), 1);
        assert!(chunks1[0].body.is_none(), "single chunk must stay zero-copy in ipc_buf");

        let r1 = sink.commit_epoch(&tok1).expect("commit1");
        assert_eq!(r1.physical_rows_written, 5);
        assert!(sink.prepared_chunks.is_none());
        assert!(sink.ingester.ipc_buf().is_empty());

        // Epoch 2: verify ipc_buf allocation is reused across epochs.
        sink.begin_epoch("ep_2", 2, WriteMode::Append).expect("begin2");
        sink.write_op(SinkWriteOp::Append(&make_batch(10, 4))).expect("write2");
        let tok2 = sink.prepare_epoch("ep_2", 2).expect("prepare2");
        assert_eq!(sink.ingester.ipc_buf().as_ptr(), ptr1, "ipc_buf must be reused without reallocation");
        assert_eq!(sink.ingester.ipc_buf_capacity(), cap1);
        let r2 = sink.commit_epoch(&tok2).expect("commit2");
        assert_eq!(r2.physical_rows_written, 4);

        let seen = server.join().expect("server");
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].1, 5);
        assert!(seen[0].0.contains("insert_deduplicate=1"));
        assert!(seen[0].0.contains("insert_deduplication_token=ep_1"));
        assert_eq!(seen[1].1, 4);
        assert!(seen[1].0.contains("insert_deduplication_token=ep_2"));
    }

    #[test]
    fn prepare_multi_chunk_splits_budget_and_preserves_dedup_tokens() {
        let (ep, server) = spawn_mock_ch(2);
        let mut sink = make_sink(ep);
        sink.ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 4,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 2048,
            max_retained_ipc_buf_bytes: 4096,
        });

        sink.begin_epoch("multi_7", 7, WriteMode::Append).expect("begin");
        sink.write_op(SinkWriteOp::Append(&make_batch(1, 3))).expect("w1");
        sink.write_op(SinkWriteOp::Append(&make_batch(4, 1))).expect("w2");
        sink.write_op(SinkWriteOp::Append(&make_batch(5, 3))).expect("w3");

        let tok = sink.prepare_epoch("multi_7", 7).expect("prepare");
        assert!(sink.staged_batches.is_empty());
        let (_, chunks) = sink.prepared_chunks.as_ref().expect("prepared");
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].body.is_some());
        assert!(chunks[1].body.is_none());

        let receipt = sink.commit_epoch(&tok).expect("commit");
        assert_eq!(receipt.physical_rows_written, 7);
        assert!(sink.ingester.ipc_buf().is_empty());

        let seen = server.join().expect("server");
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().any(|(req, rows)| *rows == 4 && req.contains("insert_deduplication_token=multi_7&") || (*rows == 4 && req.contains("insert_deduplication_token=multi_7 "))));
        assert!(seen.iter().any(|(req, rows)| *rows == 3 && req.contains("insert_deduplication_token=multi_7_s1")));
    }

    #[test]
    fn commit_six_chunks_concurrently_with_four_worker_cap() {
        let (ep, server) = spawn_mock_ch(6);
        let mut sink = make_sink(ep);
        sink.ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 2,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 2048,
            max_retained_ipc_buf_bytes: 4096,
        });

        sink.begin_epoch("par_6", 6, WriteMode::Append).expect("begin");
        for i in 0..6 {
            sink.write_op(SinkWriteOp::Append(&make_batch(i * 2 + 1, 2))).expect("write");
        }
        let tok = sink.prepare_epoch("par_6", 6).expect("prepare");
        let (_, chunks) = sink.prepared_chunks.as_ref().expect("prepared");
        assert_eq!(chunks.len(), 6);
        assert!(chunks[5].body.is_none());

        let receipt = sink.commit_epoch(&tok).expect("commit");
        assert_eq!(receipt.physical_rows_written, 12);
        assert!(sink.ingester.ipc_buf().is_empty());

        let seen = server.join().expect("server");
        assert_eq!(seen.len(), 6);
        assert_eq!(seen.iter().map(|(_, r)| *r).sum::<usize>(), 12);
        assert!(seen.iter().any(|(req, _)| req.contains("insert_deduplication_token=par_6 ") || req.contains("insert_deduplication_token=par_6&")));
        for idx in 1..6 {
            let expected = format!("insert_deduplication_token=par_6_s{idx}");
            assert!(seen.iter().any(|(req, _)| req.contains(&expected)), "missing token {expected}");
        }
    }

    #[test]
    fn abort_by_label_clears_prepared_chunks_and_resets_buf() {
        let mut sink = make_sink("http://127.0.0.1:1".into());
        sink.begin_epoch("abort_9", 9, WriteMode::Append).expect("begin");
        sink.write_op(SinkWriteOp::Append(&make_batch(1, 3))).expect("write");
        let tok = sink.prepare_epoch("abort_9", 9).expect("prepare");
        assert!(sink.prepared_chunks.is_some());
        assert!(!sink.ingester.ipc_buf().is_empty());

        sink.abort_by_label("abort_9", Some(&tok)).expect("abort");
        assert!(sink.active_epoch.is_none());
        assert!(sink.staged_batches.is_empty());
        assert!(sink.prepared_chunks.is_none());
        assert!(sink.ingester.ipc_buf().is_empty());
    }

    #[test]
    fn version_slice_uses_32bit_packing_and_rejects_u32_overflow() {
        let mut sink = make_sink("http://127.0.0.1:1".into());
        sink.row_seq = 1_048_575;
        let vers = next_version_slice_from(&mut sink.row_seq, 7, 3).expect("must not wrap at 2^20");
        assert_eq!(vers, vec![(7u64 << 32) | 1_048_575, (7u64 << 32) | 1_048_576, (7u64 << 32) | 1_048_577]);
        assert!(vers[1] > vers[0] && vers[2] > vers[1]);

        sink.row_seq = u64::from(u32::MAX);
        assert_eq!(next_version_slice_from(&mut sink.row_seq, 7, 1).expect("exact max"), vec![(7u64 << 32) | u64::from(u32::MAX)]);
        assert!(next_version_slice_from(&mut sink.row_seq, 7, 1).is_err(), "overflow past u32::MAX must fail");
    }

    #[test]
    fn commit_retains_prepared_chunks_on_partial_failure_and_retries_only_undelivered() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = thread::spawn(move || {
            let mut seen = Vec::new();
            let mut failed_s1_once = false;
            // Expect: chunk 0 OK, chunk 1 fails (400), retry sends ONLY chunk 1 OK.
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = stream.read(&mut buf).expect("read");
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let req_line = hdr.lines().next().unwrap_or("").to_string();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = stream.read(&mut buf).expect("body");
                    raw.extend_from_slice(&buf[..n]);
                }
                let is_s1 = req_line.contains("insert_deduplication_token=retry_ep_s1");
                seen.push(req_line);
                if is_s1 && !failed_s1_once {
                    failed_s1_once = true;
                    stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail").unwrap();
                } else {
                    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
            seen
        });

        let mut sink = make_sink(format!("http://{addr}"));
        sink.ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 2,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 2048,
            max_retained_ipc_buf_bytes: 4096,
        });
        sink.begin_epoch("retry_ep", 3, WriteMode::Append).expect("begin");
        sink.write_op(SinkWriteOp::Append(&make_batch(1, 2))).expect("w1");
        sink.write_op(SinkWriteOp::Append(&make_batch(3, 2))).expect("w2");
        let tok = sink.prepare_epoch("retry_ep", 3).expect("prepare");

        // Attempt 1 fails on chunk 1; prepared_chunks & ipc_buf must stay intact!
        assert!(sink.commit_epoch(&tok).is_err());
        assert!(sink.prepared_chunks.is_some());
        assert!(!sink.ingester.ipc_buf().is_empty());

        // Attempt 2 retries ONLY undelivered chunk 1 and succeeds.
        let receipt = sink.commit_epoch(&tok).expect("retry commit");
        assert_eq!(receipt.physical_rows_written, 4);
        assert!(sink.prepared_chunks.is_none());

        let seen = handle.join().expect("srv");
        assert_eq!(seen.len(), 3, "chunk 0 must not be resent on retry: {seen:?}");
        assert_eq!(seen.iter().filter(|r| !r.contains("_s1")).count(), 1);
        assert_eq!(seen.iter().filter(|r| r.contains("_s1")).count(), 2);
    }

    #[test]
    fn replacing_mergetree_pk_update_emits_deleted_update_before_and_elides_same_pk() {
        use arrow_array::{StringViewArray, UInt64Array, UInt8Array};
        use arrow_buffer::ScalarBuffer;
        use deltaring_connector::RowKind;
        use deltaring_core::{DeltaBatch, FrameEnvelope};

        let client = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec!["http://127.0.0.1:1".into()], "default")).unwrap();
        let mut sink = ClickHouseSink::new(
            client,
            TableId::new("analytics", "users"),
            vec!["id".into()],
            ClickHouseEngine::ReplacingMergeTree {
                version_column: "_version".into(),
                is_deleted_column: "_is_deleted".into(),
            },
        )
        .with_server_capabilities(ClickHouseCapabilities::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, false),
        ]));
        // Rows:
        // 0-1: PK-changing UPDATE id=1 -> id=2 (must emit id=1 with _is_deleted=1 AND id=2 with _is_deleted=0)
        // 2-3: Same-PK UPDATE id=10 -> id=10 (must elide UpdateBefore, emit only id=10 new with _is_deleted=0)
        // 4:   Standalone UpdateBefore id=20 (must emit id=20 with _is_deleted=1)
        let rb = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![1, 2, 10, 10, 20])),
            Arc::new(StringViewArray::from(vec!["old_1", "new_2", "old_10", "new_10", "orphan_20"])),
        ]).unwrap();
        let cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 5, 0, 1, 5), rb, None, Some(ScalarBuffer::from(vec![-1, 1, -1, 1, -1]))).unwrap(),
        ).with_row_kinds(ScalarBuffer::from(vec![
            RowKind::UpdateBefore as u8,
            RowKind::UpdateAfter as u8,
            RowKind::UpdateBefore as u8,
            RowKind::UpdateAfter as u8,
            RowKind::UpdateBefore as u8,
        ]));

        sink.begin_epoch("pk_upd_5", 5, WriteMode::Upsert).unwrap();
        let staged_rows = sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
        assert_eq!(staged_rows, 4, "must keep PK-change UB+UA, same-PK UA, and standalone UB");
        let out = &sink.staged_batches[0];
        let ids = out.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let names = out.column_by_name("name").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let vers = out.column_by_name("_version").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let dels = out.column_by_name("_is_deleted").unwrap().as_any().downcast_ref::<UInt8Array>().unwrap();
        assert_eq!(ids.values().as_ref(), &[1, 2, 10, 20]);
        assert_eq!((names.value(0), names.value(1), names.value(2), names.value(3)), ("old_1", "new_2", "new_10", "orphan_20"));
        assert_eq!(dels.values().as_ref(), &[1, 0, 0, 1]);
        assert!(vers.value(0) < vers.value(1) && vers.value(1) < vers.value(2) && vers.value(2) < vers.value(3));
    }

    #[test]
    fn write_op_rejects_partial_upsert_mask_and_mergetree_mutations() {
        let mut mt_sink = make_sink("http://127.0.0.1:1".into());
        let rb = make_batch(1, 2);
        mt_sink.begin_epoch("mt_guard", 1, WriteMode::Append).unwrap();
        assert!(mt_sink.write_op(SinkWriteOp::DeleteByKey(&rb)).is_err(), "MergeTree must reject DeleteByKey");
        assert!(mt_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).is_err(), "MergeTree must reject Upsert");
        let cb = ChangelogBatch::from_deltaring(
            deltaring_core::DeltaBatch::try_new(
                deltaring_core::FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), rb.clone(), None, None,
            ).unwrap(),
        );
        assert!(mt_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).is_err(), "MergeTree must reject OrderedChangelog");
        assert_eq!(mt_sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 2, "MergeTree must still accept Append");

        let client = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec!["http://127.0.0.1:1".into()], "default")).unwrap();
        let mut rep_sink = ClickHouseSink::new(
            client,
            TableId::new("analytics", "events"),
            vec!["id".into()],
            ClickHouseEngine::ReplacingMergeTree {
                version_column: "_version".into(),
                is_deleted_column: "_is_deleted".into(),
            },
        )
        .with_server_capabilities(ClickHouseCapabilities::default());
        rep_sink.begin_epoch("rep_mask", 2, WriteMode::Upsert).unwrap();
        assert!(
            rep_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err(),
            "ReplacingMergeTree must reject partial changed_cols_mask"
        );
        assert!(
            rep_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }).is_err(),
            "ReplacingMergeTree must reject mismatched mask length"
        );
        assert_eq!(
            rep_sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(),
            2,
            "all-true mask is a full-row upsert and must succeed"
        );
    }

    #[test]
    fn collapsing_mergetree_commits_multi_chunk_epochs_strictly_sequentially() {
        use std::sync::Mutex;
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let order: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let (inf_s, max_s, ord_s) = (Arc::clone(&in_flight), Arc::clone(&max_in_flight), Arc::clone(&order));

        // Server accepts 3 concurrent connections via handler threads; chunk 0 sleeps 60ms before 200 OK.
        // Parallel dispatch would overlap chunks (max_in_flight >= 2) and reorder responses;
        // sequential CollapsingMergeTree dispatch MUST keep max_in_flight == 1 and strict index order!
        let srv = thread::spawn(move || {
            let mut handles = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().expect("accept");
                let (inf, maxf, ord) = (Arc::clone(&inf_s), Arc::clone(&max_s), Arc::clone(&ord_s));
                handles.push(thread::spawn(move || {
                    let cur = inf.fetch_add(1, Ordering::SeqCst) + 1;
                    maxf.fetch_max(cur, Ordering::SeqCst);
                    let mut raw = Vec::new();
                    let mut hdr_end = None;
                    let mut buf = [0u8; 4096];
                    while hdr_end.is_none() {
                        let n = stream.read(&mut buf).expect("read");
                        raw.extend_from_slice(&buf[..n]);
                        hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                    }
                    let end = hdr_end.unwrap();
                    let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                    let req_line = hdr.lines().next().unwrap_or("").to_string();
                    let clen: usize = hdr.lines().find_map(|l| {
                        l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                    }).unwrap_or(0);
                    while raw.len() < end + clen {
                        let n = stream.read(&mut buf).expect("body");
                        raw.extend_from_slice(&buf[..n]);
                    }
                    let tok = req_line
                        .split("insert_deduplication_token=")
                        .nth(1)
                        .and_then(|s| s.split(['&', ' ']).next())
                        .unwrap_or("")
                        .to_string();
                    if tok == "cmt_ep" {
                        thread::sleep(Duration::from_millis(60));
                    } else if tok == "cmt_ep_s1" {
                        thread::sleep(Duration::from_millis(30));
                    }
                    ord.lock().unwrap().push(tok);
                    inf.fetch_sub(1, Ordering::SeqCst);
                    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }));
            }
            for h in handles { h.join().unwrap(); }
        });

        let client = ClickHouseHttpClient::new(
            ClickHouseClientConfig::new(vec![format!("http://{addr}")], "default"),
        ).unwrap();
        let mut sink = ClickHouseSink::new(
            client,
            TableId::new("analytics", "orders_collapse"),
            vec!["id".into()],
            ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() },
        )
        .with_server_capabilities(ClickHouseCapabilities::default());
        sink.ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
            target_batch_rows: 2,
            target_batch_bytes: 1024 * 1024,
            initial_ipc_buf_bytes: 2048,
            max_retained_ipc_buf_bytes: 4096,
        });
        sink.begin_epoch("cmt_ep", 11, WriteMode::Upsert).unwrap();
        for i in 0..3 {
            let rb = make_batch(i * 2 + 1, 2);
            sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
        }
        let tok = sink.prepare_epoch("cmt_ep", 11).unwrap();
        assert_eq!(sink.prepared_chunks.as_ref().unwrap().1.len(), 3);

        let receipt = sink.commit_epoch(&tok).unwrap();
        assert_eq!(receipt.physical_rows_written, 6);
        srv.join().unwrap();
        assert_eq!(
            max_in_flight.load(Ordering::SeqCst), 1,
            "CollapsingMergeTree multi-chunk commit MUST NOT upload chunks concurrently"
        );
        assert_eq!(
            *order.lock().unwrap(),
            vec!["cmt_ep".to_string(), "cmt_ep_s1".to_string(), "cmt_ep_s2".to_string()],
            "CollapsingMergeTree chunks must be committed strictly in index order"
        );
    }

    #[test]
    fn clickhouse22_sink_omits_dedup_token_downgrades_guarantee_and_rejects_replacing() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        // Expect 4 requests total:
        // 1: Collapsing sink apply_plan -> SELECT version() -> 22.8.21.38
        // 2: Collapsing sink apply_plan -> CREATE TABLE (no SETTINGS non_replicated_deduplication_window)
        // 3: Collapsing sink commit_epoch -> ArrowStream POST (insert_deduplicate=1, NO insert_deduplication_token)
        // 4: Fresh Replacing sink begin_epoch -> SELECT version() -> 22.8.21.38 (fails closed before any write!)
        let srv = thread::spawn(move || {
            let mut reqs = Vec::new();
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = stream.read(&mut buf).expect("read");
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let req_line = hdr.lines().next().unwrap_or("").to_string();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = stream.read(&mut buf).expect("body");
                    raw.extend_from_slice(&buf[..n]);
                }
                let body = raw[end..end + clen].to_vec();
                let body_str = String::from_utf8_lossy(&body).into_owned();
                reqs.push((req_line, body_str.clone()));
                if body_str.starts_with("SELECT version()") {
                    let resp = b"22.8.21.38\n";
                    write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", resp.len()).unwrap();
                    stream.write_all(resp).unwrap();
                } else {
                    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
                }
            }
            reqs
        });

        let ep = format!("http://{addr}");
        let tid = TableId::new("testdb", "events_22");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let mut col_sink = ClickHouseSink::new(
            ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![ep.clone()], "testdb")).unwrap(),
            tid.clone(),
            vec!["id".into()],
            ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() },
        );
        col_sink.apply_plan(&tid, &TableSchemaPlan::CreateTable {
            schema: Arc::clone(&schema),
            pk_columns: vec!["id".into()],
        }).expect("22.8 collapsing create");
        assert_eq!(
            TransactionalTableSink::capabilities(&col_sink).commit_guarantee,
            CommitGuarantee::AtLeastOnce,
            "ClickHouse < 22.12 must report AtLeastOnce"
        );
        col_sink.begin_epoch("ep22_1", 1, WriteMode::Append).unwrap();
        col_sink.write_op(SinkWriteOp::Append(&make_batch(1, 2))).unwrap();
        let tok = col_sink.prepare_epoch("ep22_1", 1).unwrap();
        let receipt = col_sink.commit_epoch(&tok).unwrap();
        assert_eq!(receipt.physical_rows_written, 2);

        // Fresh ReplacingMergeTree sink must fail closed on begin_epoch AND apply_plan!
        let mut rep_sink = ClickHouseSink::new(
            ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![ep], "testdb")).unwrap(),
            TableId::new("testdb", "rep_22"),
            vec!["id".into()],
            ClickHouseEngine::ReplacingMergeTree {
                version_column: "_version".into(),
                is_deleted_column: "_is_deleted".into(),
            },
        );
        let begin_err = rep_sink.begin_epoch("rep_ep", 1, WriteMode::Upsert).unwrap_err();
        assert!(matches!(begin_err, ConnectorError::PreflightRejected(_)), "got {begin_err:?}");
        let ddl_err = rep_sink.apply_plan(
            &TableId::new("testdb", "rep_22"),
            &TableSchemaPlan::CreateTable { schema, pk_columns: vec!["id".into()] },
        ).unwrap_err();
        assert!(matches!(ddl_err, ConnectorError::InvalidInput(_)), "got {ddl_err:?}");

        let reqs = srv.join().unwrap();
        assert_eq!(reqs.len(), 4);
        assert!(reqs[0].1.starts_with("SELECT version()"));
        assert!(!reqs[1].1.contains("non_replicated_deduplication_window"), "22.8 DDL: {}", reqs[1].1);
        assert!(reqs[2].0.contains("insert_deduplicate=1"), "22.8 insert: {}", reqs[2].0);
        assert!(!reqs[2].0.contains("insert_deduplication_token"), "22.8 insert must omit token: {}", reqs[2].0);
        assert!(reqs[3].1.starts_with("SELECT version()"));
    }

    #[test]
    fn factory_clickhouse22_sink_fails_closed_align_when_require_exact_once_is_true() {
        use deltaring_connector::{
            align_sink_table_schema, ClickHouseEngineSpec, ClickHouseSinkConfig, DropPolicySpec,
            SinkConfig, SourceCapabilities, SyncRunnerConfig,
        };

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        let srv = thread::spawn(move || {
            // Only ONE request (SELECT version() during open_table_sink); align_sink_table_schema
            // must reject BEFORE inspect_table / apply_plan!
            let (mut stream, _) = listener.accept().expect("accept");
            let mut raw = Vec::new();
            let mut hdr_end = None;
            let mut buf = [0u8; 2048];
            while hdr_end.is_none() {
                let n = stream.read(&mut buf).expect("read");
                raw.extend_from_slice(&buf[..n]);
                hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
            }
            let end = hdr_end.unwrap();
            let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
            let clen: usize = hdr
                .lines()
                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok()))
                .unwrap_or(0);
            while raw.len() < end + clen {
                let n = stream.read(&mut buf).expect("body");
                raw.extend_from_slice(&buf[..n]);
            }
            let body = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
            assert_eq!(body, "SELECT version() FORMAT TabSeparated");
            let resp = b"22.8.21.38\n";
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", resp.len()).unwrap();
            stream.write_all(resp).unwrap();
        });

        let tid = TableId::new("testdb", "eo_22");
        let sink_cfg = SinkConfig::Clickhouse(ClickHouseSinkConfig {
            endpoints: vec![format!("http://{addr}")],
            database: "testdb".into(),
            table_name: Some("eo_22".into()),
            user: "default".into(),
            password: None,
            engine: ClickHouseEngineSpec::CollapsingMergeTree,
            sign_column: "sign".into(),
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
            order_by: vec!["id".into()],
            non_replicated_deduplication_window: 1000,
            drop_column_policy: DropPolicySpec::KeepNullable,
            require_exact_once: true,
            connect_timeout_ms: 2000,
            io_timeout_ms: 2000,
            tls: None,
        });
        let mut sink = crate::factory::open_table_sink(&sink_cfg, &tid, &["id".into()], 1)
            .expect("open_table_sink against live 22.8");
        assert_eq!(
            SinkSchemaAdmin::capabilities(&*sink).commit_guarantee,
            CommitGuarantee::AtLeastOnce,
            "probed ClickHouse 22.8 sink must advertise AtLeastOnce before align_sink_table_schema"
        );

        let src_spec = TableSpec::new(
            tid,
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ])),
            vec!["id".into()],
        );
        let err = align_sink_table_schema(
            SourceCapabilities::default(),
            &src_spec,
            sink.as_mut(),
            &SyncRunnerConfig {
                require_exact_once: true,
                write_mode: WriteMode::Upsert,
                ..Default::default()
            },
        )
        .expect_err("align_sink_table_schema MUST reject require_exact_once=true on ClickHouse 22.8");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err:?}");
        srv.join().unwrap();

        // Also verify unreachable endpoint with require_exact_once=true fails closed in open_table_sink.
        let dead_listener = TcpListener::bind("127.0.0.1:0").expect("bind dead");
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);
        let dead_cfg = SinkConfig::Clickhouse(ClickHouseSinkConfig {
            endpoints: vec![format!("http://{dead_addr}")],
            database: "testdb".into(),
            table_name: Some("eo_dead".into()),
            user: "default".into(),
            password: None,
            engine: ClickHouseEngineSpec::CollapsingMergeTree,
            sign_column: "sign".into(),
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
            order_by: vec!["id".into()],
            non_replicated_deduplication_window: 1000,
            drop_column_policy: DropPolicySpec::KeepNullable,
            require_exact_once: true,
            connect_timeout_ms: 500,
            io_timeout_ms: 500,
            tls: None,
        });
        assert!(
            crate::factory::open_table_sink(&dead_cfg, &TableId::new("testdb", "eo_dead"), &["id".into()], 1).is_err(),
            "open_table_sink with require_exact_once=true must fail closed if version probe fails"
        );
    }
}
