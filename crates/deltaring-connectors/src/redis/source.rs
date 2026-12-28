//! Redis / Valkey `SCAN` Batch Source & Reconcile Readback (`redis::source`).
//!
//! Supports `scan_hash` (`SCAN` + pipelined `HGETALL`) and `scan_json` (`SCAN` + `MGET` / cluster
//! pipelined `GET`) into Arrow builders with 1-bit `dlq_mask` row isolation, plus `from_sink_config`
//! readback for `deltaring reconcile`. Re-exports [`RedisCdcStream`] from `redis::cdc`.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    columns_to_arrow_schema, ConnectorError, NamespaceFilter, OpaqueCursor, RedisSinkConfig,
    RedisSinkDataType, RedisSourceConfig, RedisSourceMode, SourceCapabilities, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, DlqErrorCode};
use serde::{Deserialize, Serialize};

use crate::formats::columnar::RowBatchBuilder;
use crate::formats::jsonl::scan_json_object_into_row;

pub use super::cdc::{RedisCdcStream, RedisStreamCursor};
use super::client::RedisClientConfig;
use super::cluster::{hash_slot, PreparedClusterBatch, RedisSession};
use super::codec::{
    append_resp_cell, default_stream_schema, fallback_scan_schema, key_template_to_glob,
    schema_col_map,
};
use super::resp::{encode_command, encode_command_strs, RespValue};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RedisScanCursor {
    nodes: Vec<(String, u16)>,
    node_idx: usize,
    scan_cursor: String,
    next_split_id: u64,
    done: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RedisScanSplit {
    node_host: String,
    node_port: u16,
    keys: Vec<String>,
}

const MAX_REDIS_SCAN_DEDUP_KEYS: usize = 262_144;

/// Pure Safe-Rust Redis / Valkey `SCAN` snapshot & reconcile readback source (`ManagedBatchSource`).
pub struct RedisSource {
    cfg: RedisSourceConfig, session: RedisSession, pipeline_id: u32,
    reconcile_mode: bool, resolved_schema: Option<SchemaRef>,
    epoch_seq: u64, seen_scan_keys: HashSet<String>,
}

impl RedisSource {
    pub fn from_config(cfg: &RedisSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        let session = RedisSession::connect(RedisClientConfig::from_source_config(cfg))?;
        let resolved_schema = (!cfg.schema.is_empty()).then(|| columns_to_arrow_schema(&cfg.schema)).transpose()?;
        Ok(Self {
            cfg: cfg.clone(), session, pipeline_id, reconcile_mode: false, resolved_schema,
            epoch_seq: 1, seen_scan_keys: HashSet::new(),
        })
    }

    /// Opens a read-only `SCAN` source from a [`RedisSinkConfig`] for `deltaring reconcile`.
    pub fn from_sink_config(
        cfg: &RedisSinkConfig,
        target: &TableId,
        pk_columns: &[String],
        pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let mode = match cfg.data_type {
            RedisSinkDataType::Hash => RedisSourceMode::ScanHash,
            RedisSinkDataType::JsonString => RedisSourceMode::ScanJson,
            RedisSinkDataType::Stream => {
                return Err(ConnectorError::PreflightRejected(
                    "Redis stream sink is append-only and does not support reconcile readback".into(),
                ));
            }
        };
        let src_cfg = RedisSourceConfig {
            host: cfg.host.clone(), port: cfg.port, username: cfg.username.clone(), password: cfg.password.clone(),
            db: cfg.db, cluster_mode: cfg.cluster_mode, mode,
            key_pattern: key_template_to_glob(&cfg.key_template, &target.name, pk_columns),
            streams: Vec::new(), op_field: "_op".into(), scan_count: cfg.pipeline_batch.max(256),
            pipeline_batch: cfg.pipeline_batch, xread_block_ms: 250, namespace: target.namespace.clone(),
            table: target.name.clone(), schema: Vec::new(), pk_columns: pk_columns.to_vec(),
            connect_timeout_ms: cfg.connect_timeout_ms, io_timeout_ms: cfg.io_timeout_ms, tls: cfg.tls.clone(),
        };
        let mut src = Self::from_config(&src_cfg, pipeline_id)?;
        src.reconcile_mode = true;
        Ok(src)
    }

    pub fn open_cdc_stream(
        cfg: &RedisSourceConfig,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<RedisCdcStream, ConnectorError> {
        RedisCdcStream::connect(cfg, pipeline_id, tables, resume_cursor, poll_timeout)
    }

    fn scan_page(&mut self, host: &str, port: u16, cursor: &str, count: usize) -> Result<(String, Vec<String>), ConnectorError> {
        let count_s = count.max(1).to_string();
        let reply = self.session.conn_for(host, port)?.exec_str_cmd(&["SCAN", cursor, "MATCH", &self.cfg.key_pattern, "COUNT", &count_s])?;
        if let RespValue::Error(e) = reply {
            return Err(ConnectorError::Protocol(format!("Redis SCAN failed: {e}")));
        }
        let mut arr = reply.into_array().filter(|a| a.len() == 2)
            .ok_or_else(|| ConnectorError::Protocol("Redis SCAN returned malformed reply".into()))?;
        let keys_val = arr.pop().unwrap();
        let next_cur = arr[0].as_str().ok_or_else(|| ConnectorError::Protocol("Redis SCAN cursor not UTF-8".into()))?.to_string();
        let raw_keys = keys_val.into_array().ok_or_else(|| ConnectorError::Protocol("Redis SCAN keys not array".into()))?;
        let keys = raw_keys.into_iter().map(|v| v.as_str().map(str::to_string).ok_or_else(|| ConnectorError::Protocol("Redis SCAN key not UTF-8".into()))).collect::<Result<Vec<_>, _>>()?;
        Ok((next_cur, keys))
    }

    fn infer_schema_from_sample(&mut self) -> Result<SchemaRef, ConnectorError> {
        if self.cfg.mode == RedisSourceMode::StreamCdc {
            return Ok(default_stream_schema());
        }
        let (mut sample_keys, mut sample_node) = (Vec::new(), None);
        for (h, p) in self.session.scan_nodes() {
            let mut cur = "0".to_string();
            for _ in 0..8 {
                let (next, keys) = self.scan_page(&h, p, &cur, 64)?;
                if !keys.is_empty() {
                    sample_node = Some((h.clone(), p));
                    sample_keys.extend(keys.into_iter().take(16 - sample_keys.len()));
                }
                if sample_keys.len() >= 16 || next == "0" { break; }
                cur = next;
            }
            if !sample_keys.is_empty() { break; }
        }
        let include_key = !self.reconcile_mode || self.cfg.pk_columns.iter().any(|k| k == "_key");
        let Some((nh, np)) = sample_node else {
            return Ok(fallback_scan_schema(include_key, &self.cfg.pk_columns));
        };
        let mut cols = BTreeSet::new();
        match self.cfg.mode {
            RedisSourceMode::ScanHash => {
                let reps = self.fetch_hash_chunk(&nh, np, &sample_keys)?;
                for rep in reps {
                    if let Some(pairs) = rep.into_map_pairs() {
                        for (k, _) in pairs {
                            if let Some(name) = k.as_str() { cols.insert(name.to_string()); }
                        }
                    }
                }
            }
            RedisSourceMode::ScanJson => {
                for v in self.fetch_json_chunk(&nh, np, &sample_keys)? {
                    if let Some(b) = v.as_bytes() {
                        if let Ok(serde_json::Value::Object(map)) = serde_json::from_slice(b) {
                            cols.extend(map.keys().cloned());
                        }
                    }
                }
            }
            RedisSourceMode::StreamCdc => unreachable!(),
        }
        if cols.is_empty() {
            return Ok(fallback_scan_schema(include_key, &self.cfg.pk_columns));
        }
        let mut fields = Vec::with_capacity(cols.len() + usize::from(include_key));
        if include_key && !cols.contains("_key") {
            fields.push(Field::new("_key", DataType::Utf8View, false));
        }
        for name in cols {
            fields.push(Field::new(name, DataType::Utf8View, true));
        }
        Ok(Arc::new(Schema::new(fields)))
    }

    fn fetch_hash_chunk(&mut self, host: &str, port: u16, keys: &[String]) -> Result<Vec<RespValue>, ConnectorError> {
        if self.session.is_cluster() {
            let mut batch = PreparedClusterBatch::default();
            for k in keys {
                batch.push_encoded(hash_slot(k.as_bytes()), &[b"HGETALL", k.as_bytes()]);
            }
            return self.session.exec_prepared_batch(&batch, self.cfg.pipeline_batch.max(1), 1024 * 1024);
        }
        let mut buf = Vec::with_capacity(keys.len() * 32);
        for k in keys { encode_command_strs(&mut buf, &["HGETALL", k]); }
        self.session.conn_for(host, port)?.exec_pipeline(&buf, keys.len())
    }

    fn fetch_json_chunk(&mut self, host: &str, port: u16, keys: &[String]) -> Result<Vec<RespValue>, ConnectorError> {
        if self.session.is_cluster() {
            let mut batch = PreparedClusterBatch::default();
            for k in keys {
                batch.push_encoded(hash_slot(k.as_bytes()), &[b"GET", k.as_bytes()]);
            }
            return self.session.exec_prepared_batch(&batch, self.cfg.pipeline_batch.max(1), 1024 * 1024);
        }
        let mut buf = Vec::with_capacity(keys.len() * 24);
        let mut args: Vec<&[u8]> = Vec::with_capacity(1 + keys.len());
        args.push(b"MGET");
        for k in keys { args.push(k.as_bytes()); }
        encode_command(&mut buf, &args);
        let first = self.session.conn_for(host, port)?.exec_pipeline(&buf, 1)?.pop().unwrap_or(RespValue::Null);
        if let RespValue::Error(e) = first {
            return Err(ConnectorError::Protocol(format!("Redis MGET failed: {e}")));
        }
        Ok(first.into_array().unwrap_or_default())
    }

    fn decode_hash_chunk(&mut self, schema: &SchemaRef, keys: &[String], replies: Vec<RespValue>) -> Result<Option<DeltaBatch>, ConnectorError> {
        let col_map = schema_col_map(schema);
        let key_ci = col_map.get("_key").copied();
        let mut builder = RowBatchBuilder::new(schema, keys.len())?;
        for (k, rep) in keys.iter().zip(replies) {
            if rep.is_null() { continue; }
            if let Some(err) = rep.as_error() {
                if !err.to_ascii_uppercase().starts_with("WRONGTYPE") {
                    return Err(ConnectorError::Protocol(format!("Redis HGETALL failed for key '{k}': {err}")));
                }
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                continue;
            }
            let Some(pairs) = rep.into_map_pairs() else { builder.push_null_row(Some(DlqErrorCode::ParseError)); continue; };
            if pairs.is_empty() { continue; }
            let (expected, mut dirty) = (builder.rows + 1, false);
            if let Some(ci) = key_ci {
                if !builder.cols[ci].append_str(k) { dirty = true; }
            }
            for (fk, fv) in pairs {
                let Some(fname) = fk.as_str() else { dirty = true; continue; };
                if let Some(&ci) = col_map.get(fname) {
                    if builder.cols[ci].len() < expected && !append_resp_cell(&mut builder.cols[ci], &fv) {
                        dirty = true;
                    }
                }
            }
            builder.pad_current_row(dirty);
        }
        if builder.rows == 0 { return Ok(None); }
        let ep = self.epoch_seq;
        self.epoch_seq = self.epoch_seq.saturating_add(1);
        Ok(Some(builder.finish(self.pipeline_id, 1, ep, 0, None, None)?.batch))
    }

    fn decode_json_chunk(&mut self, schema: &SchemaRef, keys: &[String], replies: Vec<RespValue>) -> Result<Option<DeltaBatch>, ConnectorError> {
        let col_map = schema_col_map(schema);
        let key_ci = col_map.get("_key").copied();
        let mut builder = RowBatchBuilder::new(schema, keys.len())?;
        for (k, rep) in keys.iter().zip(replies) {
            if rep.is_null() { continue; }
            if let Some(err) = rep.as_error() {
                if !err.to_ascii_uppercase().starts_with("WRONGTYPE") {
                    return Err(ConnectorError::Protocol(format!("Redis GET failed for key '{k}': {err}")));
                }
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                continue;
            }
            let (expected, mut dirty) = (builder.rows + 1, false);
            if let Some(ci) = key_ci {
                if !builder.cols[ci].append_str(k) { dirty = true; }
            }
            // Strictly 1:1 per Redis key as a single JSON object (multi-line JSONL / corrupt -> dlq_mask).
            match rep.as_bytes().and_then(|b| std::str::from_utf8(b).ok()).map(str::trim).filter(|s| !s.is_empty()) {
                Some(text) => {
                    if !scan_json_object_into_row(text, &col_map, &mut builder, expected) {
                        dirty = true;
                    }
                }
                None => dirty = true,
            }
            builder.pad_current_row(dirty);
        }
        if builder.rows == 0 { return Ok(None); }
        let ep = self.epoch_seq;
        self.epoch_seq = self.epoch_seq.saturating_add(1);
        Ok(Some(builder.finish(self.pipeline_id, 1, ep, 0, None, None)?.batch))
    }
}

impl SourceMetadata for RedisSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: self.cfg.mode == RedisSourceMode::StreamCdc,
            supports_exported_snapshot: false,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let raw_ids: Vec<TableId> = if self.cfg.mode == RedisSourceMode::StreamCdc {
            self.cfg.streams.iter().map(|s| TableId::new(&self.cfg.namespace, s)).collect()
        } else {
            vec![TableId::new(&self.cfg.namespace, &self.cfg.table)]
        };
        Ok(raw_ids.into_iter().filter(|tid| {
            filter.namespaces.as_ref().is_none_or(|nss| nss.is_empty() || nss.iter().any(|n| n == &tid.namespace))
        }).collect())
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        let schema = match self.resolved_schema {
            Some(ref s) => Arc::clone(s),
            None => {
                let inferred = self.infer_schema_from_sample()?;
                self.resolved_schema = Some(Arc::clone(&inferred));
                inferred
            }
        };
        let pk_columns = if self.cfg.mode == RedisSourceMode::StreamCdc
            && self.cfg.pk_columns.len() == 1
            && self.cfg.pk_columns[0] == "_key"
            && schema.column_with_name("_key").is_none()
        {
            if schema.column_with_name("_id").is_some() { vec!["_id".into()] } else { Vec::new() }
        } else {
            self.cfg.pk_columns.clone()
        };
        Ok(TableSpec::new(table.clone(), schema, pk_columns))
    }
}

impl SplitEnumerator for RedisSource {
    fn next_split(&mut self, _spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if self.cfg.mode == RedisSourceMode::StreamCdc { return Ok(None); }
        let mut st: RedisScanCursor = match cursor {
            Some(c) if !c.0.is_empty() => serde_json::from_slice(&c.0).map_err(|e| ConnectorError::InvalidInput(format!("bad Redis scan cursor: {e}")))?,
            _ => {
                self.seen_scan_keys.clear();
                RedisScanCursor { nodes: self.session.scan_nodes(), node_idx: 0, scan_cursor: "0".into(), next_split_id: 1, done: false }
            }
        };
        let want = target_rows.max(1).min(self.cfg.scan_count.max(1));
        while !st.done && st.node_idx < st.nodes.len() {
            let (host, port) = st.nodes[st.node_idx].clone();
            let mut collected = Vec::new();
            loop {
                let (next_cur, keys) = self.scan_page(&host, port, &st.scan_cursor, self.cfg.scan_count)?;
                for k in keys {
                    if !self.seen_scan_keys.contains(&k) {
                        if self.seen_scan_keys.len() >= MAX_REDIS_SCAN_DEDUP_KEYS {
                            return Err(ConnectorError::PreflightRejected(format!("Redis SCAN dedup set exceeded {MAX_REDIS_SCAN_DEDUP_KEYS} keys")));
                        }
                        self.seen_scan_keys.insert(k.clone());
                        collected.push(k);
                    }
                }
                if next_cur == "0" {
                    st.node_idx += 1;
                    st.scan_cursor = "0".into();
                    if st.node_idx >= st.nodes.len() { st.done = true; }
                    break;
                }
                st.scan_cursor = next_cur;
                if collected.len() >= want { break; }
            }
            if !collected.is_empty() {
                let split_id = st.next_split_id.max(1);
                st.next_split_id = split_id.saturating_add(1);
                let payload = serde_json::to_vec(&RedisScanSplit { node_host: host, node_port: port, keys: collected })
                    .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                let next_cur = SplitCursor(serde_json::to_vec(&st).map_err(|e| ConnectorError::Protocol(e.to_string()))?);
                return Ok(Some((SplitDesc { split_id, payload }, next_cur)));
            }
        }
        Ok(None)
    }
}

impl SplitReader for RedisSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let info: RedisScanSplit = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::InvalidInput(format!("bad Redis scan split: {e}")))?;
        let mut batches = Vec::new();
        for chunk in info.keys.chunks(self.cfg.pipeline_batch.max(1)) {
            let maybe = match self.cfg.mode {
                RedisSourceMode::ScanHash => {
                    let reps = self.fetch_hash_chunk(&info.node_host, info.node_port, chunk)?;
                    self.decode_hash_chunk(&spec.schema, chunk, reps)?
                }
                RedisSourceMode::ScanJson => {
                    let reps = self.fetch_json_chunk(&info.node_host, info.node_port, chunk)?;
                    self.decode_json_chunk(&spec.schema, chunk, reps)?
                }
                RedisSourceMode::StreamCdc => None,
            };
            if let Some(db) = maybe { batches.push(db); }
        }
        Ok(Box::new(batches.into_iter().map(Ok)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    fn mock_redis_scan_server(scan_reply: &'static [u8]) -> (String, u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let Ok((mut s, _)) = listener.accept() else { return };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 1024];
            loop {
                let Ok(n) = s.read(&mut buf) else { break };
                if n == 0 { break; }
                let req = &buf[..n];
                let resp: &[u8] = if req.windows(4).any(|w| w.eq_ignore_ascii_case(b"SCAN")) {
                    scan_reply
                } else if req.windows(5).any(|w| w.eq_ignore_ascii_case(b"HELLO")) {
                    b"-ERR unknown command\r\n"
                } else {
                    b"+OK\r\n"
                };
                if s.write_all(resp).is_err() { break; }
                let _ = s.flush();
            }
        });
        (addr.ip().to_string(), addr.port(), h)
    }

    fn make_src_cfg(host: String, port: u16) -> RedisSourceConfig {
        RedisSourceConfig {
            host, port, username: None, password: None, db: 0, cluster_mode: false,
            mode: RedisSourceMode::ScanHash, key_pattern: "*".into(), streams: Vec::new(),
            op_field: "_op".into(), scan_count: 100, pipeline_batch: 100, xread_block_ms: 50,
            namespace: "redis".into(), table: "t".into(), schema: Vec::new(), pk_columns: vec!["_key".into()],
            connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
        }
    }

    #[test]
    fn scan_page_fails_closed_on_non_utf8_key() {
        let reply = b"*2\r\n$1\r\n0\r\n*1\r\n$2\r\n\xff\xfe\r\n";
        let (host, port, h) = mock_redis_scan_server(reply);
        let mut src = RedisSource::from_config(&make_src_cfg(host.clone(), port), 1).unwrap();
        let err = src.scan_page(&host, port, "0", 10).expect_err("non-UTF-8 key must fail closed");
        assert!(matches!(err, ConnectorError::Protocol(ref m) if m.contains("UTF-8")), "unexpected err: {err}");
        drop(src);
        let _ = h.join();
    }

    #[test]
    fn next_split_enforces_dedup_key_cap() {
        let reply = b"*2\r\n$1\r\n0\r\n*1\r\n$12\r\noverflow_key\r\n";
        let (host, port, h) = mock_redis_scan_server(reply);
        let mut src = RedisSource::from_config(&make_src_cfg(host.clone(), port), 1).unwrap();
        src.seen_scan_keys.reserve(MAX_REDIS_SCAN_DEDUP_KEYS);
        for i in 0..MAX_REDIS_SCAN_DEDUP_KEYS { src.seen_scan_keys.insert(format!("k{i}")); }
        let cur = SplitCursor(serde_json::to_vec(&RedisScanCursor {
            nodes: vec![(host, port)], node_idx: 0, scan_cursor: "0".into(), next_split_id: 1, done: false,
        }).unwrap());
        let spec = TableSpec::new(TableId::new("redis", "t"), fallback_scan_schema(true, &[]), vec!["_key".into()]);
        let err = src.next_split(&spec, Some(&cur), 10).expect_err("cap exceeded must fail closed");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "unexpected err: {err}");
        drop(src);
        let _ = h.join();
    }
}
