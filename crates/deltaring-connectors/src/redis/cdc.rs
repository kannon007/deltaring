//! Redis / Valkey Streams `XREAD` Multiplexed CDC Source (`redis::cdc`).
//!
//! Reads one or more Redis Streams via `XREAD COUNT <batch> BLOCK <ms> STREAMS ...`, checkpoints
//! monotonic `BTreeMap<stream, (ms, seq)>` in [`OpaqueCursor`], supports `XINFO STREAM`
//! `fence_cursor`, maps `op_field` (`"delete"` / `"-1"` -> `-1` z-weight, else `+1`), and isolates
//! corrupt entries or per-column parse errors via 1-bit `dlq_mask`.

use std::collections::{BTreeMap, VecDeque};
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    columns_to_arrow_schema, CdcEvent, ChangelogBatch, ConnectorError, CursorFence,
    MultiplexedCdcStream, OpaqueCursor, RedisSourceConfig, RowKind, TableId, TableSpec,
};
use deltaring_core::DlqErrorCode;
use serde::{Deserialize, Serialize};

use crate::formats::columnar::RowBatchBuilder;

use super::client::{RedisClient, RedisClientConfig};
use super::cluster::{parse_cluster_redirect, ClusterRedirect, RedisSession};
use super::codec::{
    append_resp_cell, default_stream_schema, parse_stream_op, parse_xread_stream_blocks,
    schema_col_map, write_json_escaped,
};
use super::resp::{encode_command_strs, RespValue};

const MAX_XREAD_REDIRECTS: usize = 5;

/// Monotonic per-stream `(ms, seq)` Redis Streams CDC checkpoint cursor.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedisStreamCursor {
    pub streams: BTreeMap<String, (u64, u64)>,
}

impl RedisStreamCursor {
    pub fn to_opaque(&self) -> Result<OpaqueCursor, ConnectorError> {
        let bytes = serde_json::to_vec(self).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(OpaqueCursor::opaque_token(bytes))
    }

    pub fn from_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        if cur.raw_bytes().is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_slice(cur.raw_bytes())
            .map_err(|e| ConnectorError::InvalidInput(format!("invalid Redis stream cursor: {e}")))
    }
}

struct PendingStreamBatch {
    stream: String,
    table: TableId,
    max_id: (u64, u64),
    batch: ChangelogBatch,
}

/// Pure Safe-Rust Redis Streams `XREAD` Multiplexed CDC Source (`MultiplexedCdcStream`).
pub struct RedisCdcStream {
    cfg: RedisSourceConfig,
    session: RedisSession,
    xread_block_ms: u64,
    pipeline_id: u32,
    default_schema: SchemaRef,
    table_schemas: BTreeMap<TableId, SchemaRef>,
    next_read_ids: BTreeMap<String, (u64, u64)>,
    emitted_cursor: RedisStreamCursor,
    pending_batches: VecDeque<PendingStreamBatch>,
    pending_events: VecDeque<CdcEvent>,
    next_xid: u64,
    next_epoch: u64,
}

impl RedisCdcStream {
    pub fn connect(
        cfg: &RedisSourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Self, ConnectorError> {
        cfg.validate(true)?;
        let mut cli_cfg = RedisClientConfig::from_source_config(cfg);
        let poll_ms = (poll_timeout.as_millis().min(u128::from(u64::MAX)) as u64).max(1);
        let block_ms = if cfg.xread_block_ms == 0 { 0 } else { cfg.xread_block_ms.min(poll_ms).max(1) };
        let read_to = Duration::from_millis(cfg.io_timeout_ms.max(block_ms.saturating_add(1_000)));
        cli_cfg.io_timeout = read_to;
        let mut session = RedisSession::connect(cli_cfg)?;
        session.set_read_timeout_all(Some(read_to))?;

        let emitted_cursor = match resume_cursor {
            Some(c) => RedisStreamCursor::from_opaque(c)?,
            None => RedisStreamCursor::default(),
        };
        let mut next_read_ids = BTreeMap::new();
        for s in &cfg.streams {
            let start = emitted_cursor.streams.get(s).copied().unwrap_or((0, 0));
            next_read_ids.insert(s.clone(), start);
        }
        let mut table_schemas = BTreeMap::new();
        for t in tables {
            table_schemas.insert(t.id.clone(), Arc::clone(&t.schema));
        }
        let default_schema = if !cfg.schema.is_empty() {
            columns_to_arrow_schema(&cfg.schema)?
        } else if let Some(first) = tables.first() {
            Arc::clone(&first.schema)
        } else {
            default_stream_schema()
        };
        Ok(Self {
            cfg: cfg.clone(),
            session,
            xread_block_ms: block_ms,
            pipeline_id,
            default_schema,
            table_schemas,
            next_read_ids,
            emitted_cursor,
            pending_batches: VecDeque::new(),
            pending_events: VecDeque::new(),
            next_xid: 1,
            next_epoch: 1,
        })
    }

    pub fn emitted_cursor(&self) -> &RedisStreamCursor {
        &self.emitted_cursor
    }

    fn poll_xread(&mut self) -> Result<(), ConnectorError> {
        // Group Cluster XREAD strictly by hash_slot so multi-stream XREAD never hits -CROSSSLOT.
        let groups = self.session.group_keys_by_slot(&self.cfg.streams);
        let per_group_block = if self.xread_block_ms == 0 {
            0
        } else if groups.len() > 1 {
            self.xread_block_ms.clamp(1, 50)
        } else {
            self.xread_block_ms
        };
        let count_s = self.cfg.pipeline_batch.max(1).to_string();
        let block_s = per_group_block.to_string();

        for ((host, port), streams) in groups {
            let ids: Vec<String> = streams
                .iter()
                .map(|s| {
                    let (ms, seq) = self.next_read_ids.get(s).copied().unwrap_or((0, 0));
                    format!("{ms}-{seq}")
                })
                .collect();
            let mut args: Vec<&str> = Vec::with_capacity(6 + streams.len() * 2);
            args.extend_from_slice(&["XREAD", "COUNT", &count_s]);
            if per_group_block > 0 {
                args.extend_from_slice(&["BLOCK", &block_s]);
            }
            args.push("STREAMS");
            args.extend(streams.iter().map(String::as_str));
            args.extend(ids.iter().map(String::as_str));

            let Some(reply) = self.exec_xread_with_redirects(&host, port, &args)? else {
                continue;
            };
            for (stream_name, entries) in parse_xread_stream_blocks(reply)? {
                if !entries.is_empty() {
                    self.decode_stream_entries(&stream_name, entries)?;
                }
            }
        }
        Ok(())
    }

    fn exec_xread_with_redirects(
        &mut self,
        init_host: &str,
        init_port: u16,
        args: &[&str],
    ) -> Result<Option<RespValue>, ConnectorError> {
        let (mut cur_host, mut cur_port, mut ask) = (init_host.to_string(), init_port, false);
        for attempt in 0..=MAX_XREAD_REDIRECTS {
            let res = if ask {
                let mut wire = Vec::with_capacity(128);
                encode_command_strs(&mut wire, &["ASKING"]);
                encode_command_strs(&mut wire, args);
                self.session
                    .conn_for(&cur_host, cur_port)
                    .and_then(|c| c.exec_pipeline(&wire, 2))
                    .and_then(|reps| {
                        if let Some(ask_rep) = reps.first() {
                            RedisClient::check_reply_ok(ask_rep, "ASKING")?;
                        }
                        Ok(reps.into_iter().nth(1).unwrap_or(RespValue::Null))
                    })
            } else {
                self.session
                    .conn_for(&cur_host, cur_port)
                    .and_then(|c| c.exec_str_cmd(args))
            };
            let reply = match res {
                Ok(v) => v,
                Err(ConnectorError::Io(e))
                    if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) =>
                {
                    // Client is already poisoned on read timeout; evict/reconnect to prevent RESP desync!
                    self.session.evict_conn(&cur_host, cur_port);
                    if let RedisSession::Standalone(ref mut c) = self.session {
                        let _ = c.reconnect();
                    }
                    return Ok(None);
                }
                Err(e) => {
                    self.session.evict_conn(&cur_host, cur_port);
                    return Err(e);
                }
            };
            if reply.is_null() {
                return Ok(None);
            }
            if let RespValue::Error(ref msg) = reply {
                if let Some(redir) = parse_cluster_redirect(msg) {
                    if let RedisSession::Cluster(ref mut cl) = self.session {
                        if attempt == MAX_XREAD_REDIRECTS {
                            return Err(ConnectorError::Protocol(
                                "Redis XREAD cluster redirect limit exceeded".into(),
                            ));
                        }
                        match redir {
                            ClusterRedirect::Ask { host, port, .. } => {
                                cur_host = host;
                                cur_port = port;
                                ask = true;
                            }
                            ClusterRedirect::Moved { host, port, .. } => {
                                let _ = cl.refresh_slots();
                                cur_host = host;
                                cur_port = port;
                                ask = false;
                            }
                        }
                        continue;
                    }
                }
                return Err(ConnectorError::Protocol(format!("Redis XREAD failed: {msg}")));
            }
            return Ok(Some(reply));
        }
        Ok(None)
    }

    fn decode_stream_entries(&mut self, stream_name: &str, entries: Vec<RespValue>) -> Result<(), ConnectorError> {
        let table = TableId::new(&self.cfg.namespace, stream_name);
        let schema = self.table_schemas.get(&table).cloned().unwrap_or_else(|| Arc::clone(&self.default_schema));
        let col_map = schema_col_map(&schema);
        let mut builder = RowBatchBuilder::new(&schema, entries.len())?;
        let mut z_weights = Vec::with_capacity(entries.len());
        let mut row_kinds = Vec::with_capacity(entries.len());
        let mut max_id = self.next_read_ids.get(stream_name).copied().unwrap_or((0, 0));

        for entry in entries {
            let Some(mut pair) = entry.into_array().filter(|a| a.len() == 2) else {
                push_corrupt_row(&mut builder, &mut z_weights, &mut row_kinds);
                continue;
            };
            let fields_val = pair.pop().unwrap();
            let id_str = pair[0].as_str().unwrap_or("");
            let Some(parsed_id) = parse_stream_id(id_str) else {
                push_corrupt_row(&mut builder, &mut z_weights, &mut row_kinds);
                continue;
            };
            max_id = max_id.max(parsed_id);
            let Some(kv_pairs) = fields_val.into_map_pairs() else {
                push_corrupt_row(&mut builder, &mut z_weights, &mut row_kinds);
                continue;
            };
            let (mut z_w, mut rk, expected, mut dirty) = (1i32, RowKind::Insert as u8, builder.rows + 1, false);
            let mut payload_json = col_map.contains_key("_payload").then(|| vec![b'{']);
            let mut pj_emitted = 0usize;
            for (fk, fv) in &kv_pairs {
                let Some(fname) = fk.as_str() else { dirty = true; continue; };
                if let Some(ref mut pj) = payload_json {
                    if pj_emitted > 0 { pj.push(b','); }
                    pj_emitted += 1;
                    write_json_escaped(pj, fname);
                    pj.push(b':');
                    write_json_escaped(pj, fv.as_str().unwrap_or(""));
                }
                if fname == self.cfg.op_field {
                    let (w, k) = parse_stream_op(fv.as_str().unwrap_or(""));
                    z_w = w;
                    rk = k;
                }
                if let Some(&ci) = col_map.get(fname) {
                    if builder.cols[ci].len() < expected && !append_resp_cell(&mut builder.cols[ci], fv) {
                        dirty = true;
                    }
                }
            }
            if let Some(&ci) = col_map.get("_id") {
                if builder.cols[ci].len() < expected { let _ = builder.cols[ci].append_str(id_str); }
            }
            if let Some(&ci) = col_map.get("_stream") {
                if builder.cols[ci].len() < expected { let _ = builder.cols[ci].append_str(stream_name); }
            }
            if let Some(mut pj) = payload_json {
                pj.push(b'}');
                if let Some(&ci) = col_map.get("_payload") {
                    if builder.cols[ci].len() < expected { let _ = builder.cols[ci].append_str(&String::from_utf8_lossy(&pj)); }
                }
            }
            builder.pad_current_row(dirty);
            z_weights.push(z_w);
            row_kinds.push(rk);
        }

        self.next_read_ids.insert(stream_name.to_string(), max_id);
        let ep = self.next_epoch;
        self.next_epoch = self.next_epoch.saturating_add(1);
        let batch = builder.finish(self.pipeline_id, 1, ep, max_id.0 as i64, Some(z_weights), Some(row_kinds))?;
        self.pending_batches.push_back(PendingStreamBatch { stream: stream_name.to_string(), table, max_id, batch });
        Ok(())
    }
}

impl MultiplexedCdcStream for RedisCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let mut fence = RedisStreamCursor::default();
        for s in &self.cfg.streams {
            let reply = self.session.exec_keyed_cmd(s.as_bytes(), &[b"XINFO", b"STREAM", s.as_bytes()])?;
            let id = match reply {
                RespValue::Error(ref e) if e.to_ascii_lowercase().contains("no such key") => (0, 0),
                RespValue::Error(e) => return Err(ConnectorError::Protocol(format!("Redis XINFO STREAM '{s}' failed: {e}"))),
                other => other
                    .into_map_pairs()
                    .and_then(|pairs| {
                        pairs.into_iter().find_map(|(k, v)| {
                            k.as_str()
                                .filter(|n| n.eq_ignore_ascii_case("last-generated-id"))
                                .and_then(|_| v.as_str().and_then(parse_stream_id))
                        })
                    })
                    .unwrap_or((0, 0)),
            };
            fence.streams.insert(s.clone(), id);
        }
        Ok(CursorFence::DrainedWatermark { cursor: fence.to_opaque()? })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Ok(Some(ev));
        }
        if self.pending_batches.is_empty() {
            self.poll_xread()?;
        }
        let Some(pb) = self.pending_batches.pop_front() else {
            return Ok(None);
        };
        let xid = self.next_xid;
        self.next_xid = self.next_xid.saturating_add(1);
        self.emitted_cursor
            .streams
            .entry(pb.stream)
            .and_modify(|cur| *cur = (*cur).max(pb.max_id))
            .or_insert(pb.max_id);
        let cursor = self.emitted_cursor.to_opaque()?;
        let commit_ts = pb.max_id.0 as i64;
        self.pending_events.push_back(CdcEvent::Data { xid: Some(xid), table: pb.table, cursor: cursor.clone(), batch: pb.batch });
        self.pending_events.push_back(CdcEvent::Commit { xid, cursor: cursor.clone(), commit_ts_ms: commit_ts });
        Ok(Some(CdcEvent::Begin { xid, cursor, commit_ts_ms: commit_ts }))
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        let parsed = RedisStreamCursor::from_opaque(min_committed)?;
        for (s, id) in parsed.streams {
            self.emitted_cursor.streams.entry(s).and_modify(|cur| *cur = (*cur).max(id)).or_insert(id);
        }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        self.table_schemas.insert(spec.id.clone(), Arc::clone(&spec.schema));
        Ok(())
    }
}

fn push_corrupt_row(builder: &mut RowBatchBuilder, z_weights: &mut Vec<i32>, row_kinds: &mut Vec<u8>) {
    builder.push_null_row(Some(DlqErrorCode::ParseError));
    z_weights.push(1);
    row_kinds.push(RowKind::Insert as u8);
}

pub(crate) fn parse_stream_id(raw: &str) -> Option<(u64, u64)> {
    let (ms_s, seq_s) = raw.trim().split_once('-')?;
    Some((ms_s.parse::<u64>().ok()?, seq_s.parse::<u64>().ok()?))
}
