//! Single-Connection Multiplexed PostgreSQL Logical Replication CDC Stream (`PgMultiplexedCdcStream`).
//!
//! Supports `pgoutput` v2 streaming of large uncommitted transactions (`StreamStart/Stop/Commit/Abort`
//! with `SubBegin`/`SubAbort` savepoint rollback), partitioned-table parent/child routing fold
//! (`pubviaroot` + recursive `pg_inherits` + reordered columns), and guarded idle logical heartbeats
//! advancing `confirmed_flush_lsn` so idle databases never retain primary WAL disk.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor, TableSpec,
};

use crate::pg_wal::cdc_stream_batch::{
    dispatch_delete, dispatch_insert, dispatch_update, flush_pending_wal, CrossTxnMicroBatcher,
    PendingWalBatch, DEFAULT_IDLE_FLUSH_WINDOW_MS, WAL_MICRO_BATCH_MAX_ROWS,
};
use crate::pg_wal::cdc_stream_dml::{build_pk_row_conv, handle_relation, pg_err, stage_toast, PgTrackedTable, RelationRoutingCtx};
use crate::pg_wal::cdc_stream_meta::{
    discover_partition_roots, emit_pg_heartbeat, ensure_pg_meta_client, ensure_pg_slot,
    is_pg_disconnect_err, query_current_wal_lsn, query_pubviaroot, validate_pg_ident,
    HEARTBEAT_MESSAGE_PREFIX,
};
use crate::pg_wal::client::{PgReplicationClient, PgReplicationClientConfig};
use crate::pg_wal::pg_copy_binary::schema_supports_binary_wal;
use crate::pg_wal::pgoutput::{decode_pgoutput_v2, PgOutputMessage, PgRelation};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::toast_cache::StagedToastOp;
use crate::pg_wal::tuple_codec::schemas_same_columns;
use crate::pg_wal::wire::{
    decode_copy_data, encode_standby_status_update, pg_ts_us_to_unix_us, CopyDataMessage,
    StandbyStatusUpdate,
};

pub struct PgMultiplexedCdcStream {
    cfg: PgReplicationClientConfig, repl: PgReplicationClient, meta: PgQueryClient,
    slot_name: String, publication: String, create_slot: bool,
    poll_timeout: Duration, pipeline_id: u32,
    fold_partitioned_tables: bool, heartbeat_interval: Duration, heartbeat_emit_supported: bool,
    streaming_v2: bool, pubviaroot: bool, binary_active: bool, started: bool,
    start_lsn: u64, received_lsn: u64, durable_flush_lsn: u64, last_server_ts_us: i64,
    started_at: Instant, last_heartbeat_at: Instant,
    active_regular_xid: Option<u64>, pending_regular_begin: Option<CdcEvent>,
    open_stream_xids: BTreeSet<u64>, in_stream_xid: Option<u64>, current_stream_subxid: Option<u64>,
    queued: VecDeque<CdcEvent>, pending_wal: Option<PendingWalBatch>, cross_txn: CrossTxnMicroBatcher,
    tables: BTreeMap<(String, String), PgTrackedTable>, rel_to_key: BTreeMap<u32, (String, String)>,
    rel_meta: BTreeMap<u32, PgRelation>, rel_is_child: BTreeSet<u32>,
    child_to_root: BTreeMap<(String, String), (String, String)>,
}

impl PgMultiplexedCdcStream {
    #[allow(clippy::too_many_arguments)]
    pub fn connect(
        cfg: &PgReplicationClientConfig, slot_name: impl Into<String>, publication: impl Into<String>,
        create_slot: bool, pipeline_id: u32, tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>, poll_timeout: Duration,
    ) -> Result<Self, ConnectorError> {
        let (slot_name, publication) = (slot_name.into(), publication.into());
        validate_pg_ident(&slot_name, "slot_name")?;
        validate_pg_ident(&publication, "publication")?;
        let repl = PgReplicationClient::connect(cfg).map_err(pg_err)?;
        let mut meta = PgQueryClient::connect(cfg).map_err(pg_err)?;
        let pubviaroot = query_pubviaroot(&mut meta, &publication)?;
        let child_to_root = discover_partition_roots(&mut meta).unwrap_or_default();
        let start_lsn = resume_cursor.and_then(OpaqueCursor::to_u64).unwrap_or(0);
        let mut map = BTreeMap::new();
        for spec in tables {
            map.insert((spec.id.namespace.clone(), spec.id.name.clone()), PgTrackedTable::new(spec.clone()));
        }
        let now = Instant::now();
        Ok(Self {
            cfg: cfg.clone(), repl, meta, slot_name, publication, create_slot,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            pipeline_id, fold_partitioned_tables: true, heartbeat_interval: Duration::from_secs(30),
            heartbeat_emit_supported: true, streaming_v2: true, pubviaroot, binary_active: false, started: false, start_lsn,
            received_lsn: start_lsn, durable_flush_lsn: start_lsn, last_server_ts_us: 0,
            started_at: now, last_heartbeat_at: now, active_regular_xid: None,
            pending_regular_begin: None, open_stream_xids: BTreeSet::new(), in_stream_xid: None,
            current_stream_subxid: None, queued: VecDeque::new(), pending_wal: None,
            cross_txn: CrossTxnMicroBatcher::new(pipeline_id, WAL_MICRO_BATCH_MAX_ROWS, DEFAULT_IDLE_FLUSH_WINDOW_MS),
            tables: map, rel_to_key: BTreeMap::new(), rel_meta: BTreeMap::new(),
            rel_is_child: BTreeSet::new(), child_to_root,
        })
    }

    pub fn with_edge_options(mut self, fold_partitioned_tables: bool, heartbeat_interval: Duration, streaming_v2: bool) -> Self {
        self.fold_partitioned_tables = fold_partitioned_tables;
        self.heartbeat_interval = heartbeat_interval;
        self.streaming_v2 = streaming_v2;
        self
    }

    pub fn durable_flush_lsn(&self) -> u64 { self.durable_flush_lsn }
    fn elapsed_ms(&self) -> u64 { self.started_at.elapsed().as_millis() as u64 }
    fn effective_xid(&self) -> Option<u64> { self.in_stream_xid.or(self.active_regular_xid) }
    fn is_idle_no_open_txns(&self) -> bool { self.active_regular_xid.is_none() && self.open_stream_xids.is_empty() }
    fn ensure_meta_client(&mut self) -> Result<(), ConnectorError> { ensure_pg_meta_client(&mut self.meta, &self.cfg) }
    fn with_meta_query_retry<T>(&mut self, mut op: impl FnMut(&mut PgQueryClient) -> Result<T, ConnectorError>) -> Result<T, ConnectorError> {
        self.ensure_meta_client()?;
        match op(&mut self.meta) {
            Ok(v) => Ok(v),
            Err(e) if self.meta.is_closed() || is_pg_disconnect_err(&e) => {
                self.meta = PgQueryClient::connect(&self.cfg).map_err(pg_err)?;
                op(&mut self.meta)
            }
            Err(e) => Err(e),
        }
    }

    fn flush_pending_begin_and_cross_txn(&mut self) -> Result<(), ConnectorError> {
        self.cross_txn.flush_committed(&mut self.queued)?;
        if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
        Ok(())
    }

    fn flush_before_new_events(&mut self, before_len: usize) -> Result<(), ConnectorError> {
        if self.queued.len() > before_len {
            let tail: Vec<CdcEvent> = self.queued.drain(before_len..).collect();
            self.flush_pending_begin_and_cross_txn()?;
            self.queued.extend(tail);
        }
        Ok(())
    }

    fn effective_subxid(&self) -> Option<u64> {
        match (self.in_stream_xid, self.current_stream_subxid) {
            (Some(top), Some(sub)) if sub != top => Some(sub),
            _ => None,
        }
    }

    fn send_status(&mut self) -> Result<(), ConnectorError> {
        let su = StandbyStatusUpdate {
            write_lsn: self.received_lsn.max(self.durable_flush_lsn),
            flush_lsn: self.durable_flush_lsn, apply_lsn: self.durable_flush_lsn,
            client_ts_us: self.last_server_ts_us, reply: false,
        };
        self.repl.send_standby_status_update(&encode_standby_status_update(&su)).map_err(pg_err)
    }

    fn maybe_switch_stream_subxid(&mut self, subxid_opt: Option<u32>) -> Result<(), ConnectorError> {
        if let (Some(top_xid), Some(sub32)) = (self.in_stream_xid, subxid_opt) {
            let sub64 = u64::from(sub32);
            if self.current_stream_subxid != Some(sub64) {
                flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                self.current_stream_subxid = Some(sub64);
                self.queued.push_back(CdcEvent::SubBegin { xid: top_xid, subxid: sub64 });
            }
        }
        Ok(())
    }

    fn handle_pgoutput(&mut self, subxid_opt: Option<u32>, msg: PgOutputMessage<'_>, wal_lsn: u64, prev_max_lsn: u64) -> Result<(), ConnectorError> {
        let cur = OpaqueCursor::from_u64(wal_lsn);
        if matches!(msg, PgOutputMessage::Insert { .. } | PgOutputMessage::Update { .. } | PgOutputMessage::Delete { .. } | PgOutputMessage::Truncate { .. } | PgOutputMessage::Message { .. }) {
            self.maybe_switch_stream_subxid(subxid_opt)?;
        }
        if !matches!(msg, PgOutputMessage::Insert { .. } | PgOutputMessage::Update { .. } | PgOutputMessage::Delete { .. } | PgOutputMessage::Commit { .. }) {
            let before = self.queued.len();
            flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
            self.flush_before_new_events(before)?;
        }
        let (eff_xid, eff_sub) = (self.effective_xid(), self.effective_subxid());

        match msg {
            PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
                if let Some(orphan) = self.active_regular_xid.take() {
                    self.cross_txn.on_abort(orphan, &mut self.queued)?;
                    if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
                    for t in self.tables.values_mut() { t.abort_xid(orphan); }
                    self.queued.push_back(CdcEvent::Abort { xid: orphan });
                }
                let xid64 = u64::from(xid);
                self.active_regular_xid = Some(xid64);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.pending_regular_begin = Some(CdcEvent::Begin {
                    xid: xid64, cursor: OpaqueCursor::from_u64(final_lsn),
                    commit_ts_ms: pg_ts_us_to_unix_us(commit_ts_us) / 1000,
                });
            }
            PgOutputMessage::StreamStart { xid, first_segment } => {
                self.flush_pending_begin_and_cross_txn()?;
                let xid64 = u64::from(xid);
                (self.in_stream_xid, self.current_stream_subxid) = (Some(xid64), None);
                if first_segment || !self.open_stream_xids.contains(&xid64) {
                    self.open_stream_xids.insert(xid64);
                    self.queued.push_back(CdcEvent::Begin { xid: xid64, cursor: cur, commit_ts_ms: pg_ts_us_to_unix_us(self.last_server_ts_us) / 1000 });
                }
            }
            PgOutputMessage::StreamStop => { self.in_stream_xid = None; self.current_stream_subxid = None; }
            PgOutputMessage::StreamCommit { xid, end_lsn, commit_ts_us, .. } => {
                let xid64 = u64::from(xid);
                self.open_stream_xids.remove(&xid64);
                if self.in_stream_xid == Some(xid64) { (self.in_stream_xid, self.current_stream_subxid) = (None, None); }
                for t in self.tables.values_mut() { t.apply_commit(xid64); }
                self.received_lsn = self.received_lsn.max(end_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.queued.push_back(CdcEvent::Commit { xid: xid64, cursor: OpaqueCursor::from_u64(end_lsn), commit_ts_ms: pg_ts_us_to_unix_us(commit_ts_us) / 1000 });
            }
            PgOutputMessage::StreamAbort { xid, subxid } => {
                let (xid64, sub64) = (u64::from(xid), u64::from(subxid));
                if sub64 == xid64 {
                    self.cross_txn.on_abort(xid64, &mut self.queued)?;
                    self.open_stream_xids.remove(&xid64);
                    if self.in_stream_xid == Some(xid64) { (self.in_stream_xid, self.current_stream_subxid) = (None, None); }
                    for t in self.tables.values_mut() { t.abort_xid(xid64); }
                    self.queued.push_back(CdcEvent::Abort { xid: xid64 });
                } else {
                    for t in self.tables.values_mut() { t.abort_subxid(xid64, sub64); }
                    self.queued.push_back(CdcEvent::SubAbort { xid: xid64, subxid: sub64 });
                }
            }
            PgOutputMessage::Relation(rel) => {
                let before = self.queued.len();
                let mut ctx = RelationRoutingCtx {
                    tables: &mut self.tables, rel_to_key: &mut self.rel_to_key, rel_meta: &mut self.rel_meta,
                    rel_is_child: &mut self.rel_is_child, child_to_root: &mut self.child_to_root,
                    meta: &mut self.meta, cfg: &self.cfg, fold_partitioned: self.fold_partitioned_tables,
                    pubviaroot: self.pubviaroot, binary_active: self.binary_active,
                };
                handle_relation(&mut ctx, eff_xid, &mut self.queued, rel, cur)?;
                if self.queued.len() > before {
                    let tail: Vec<CdcEvent> = self.queued.drain(before..).collect();
                    self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
                    if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
                    self.queued.extend(tail);
                }
            }
            PgOutputMessage::Insert { rel_id, tuple } => {
                let before = self.queued.len();
                dispatch_insert(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, &tuple, cur)?;
                self.flush_before_new_events(before)?;
            }
            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
                let before = self.queued.len();
                dispatch_update(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, old_tuple.as_ref(), &new_tuple, cur)?;
                self.flush_before_new_events(before)?;
            }
            PgOutputMessage::Delete { rel_id, old_tuple } => {
                let before = self.queued.len();
                dispatch_delete(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, &old_tuple, cur)?;
                self.flush_before_new_events(before)?;
            }
            PgOutputMessage::Truncate { rel_ids, .. } => {
                self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
                if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
                let mut hit = Vec::new();
                for rid in rel_ids {
                    if self.rel_is_child.contains(&rid) { continue; }
                    if let Some(entry) = self.rel_to_key.get(&rid).cloned().and_then(|k| self.tables.get_mut(&k)) {
                        stage_toast(entry, eff_xid, eff_sub, StagedToastOp::ClearAll);
                        hit.push(entry.spec.id.clone());
                    }
                }
                if !hit.is_empty() { self.queued.push_back(CdcEvent::Truncate { xid: eff_xid, tables: hit, cursor: cur }); }
            }
            PgOutputMessage::Commit { end_lsn, commit_ts_us, .. } => {
                let xid = self.active_regular_xid.take().unwrap_or(0);
                for t in self.tables.values_mut() { t.apply_commit(xid); }
                self.received_lsn = self.received_lsn.max(end_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                let (commit_cur, commit_ts_ms) = (OpaqueCursor::from_u64(end_lsn), pg_ts_us_to_unix_us(commit_ts_us) / 1000);
                if self.pending_regular_begin.is_some() && self.open_stream_xids.is_empty() {
                    self.pending_regular_begin = None;
                    if let Some(batch) = self.pending_wal.take() { self.cross_txn.stage_batch(xid, batch); }
                    let now_ms = self.elapsed_ms();
                    self.cross_txn.on_commit(xid, commit_cur, commit_ts_ms, now_ms, &mut self.queued)?;
                } else {
                    self.flush_pending_begin_and_cross_txn()?;
                    flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                    self.queued.push_back(CdcEvent::Commit { xid, cursor: commit_cur, commit_ts_ms });
                }
            }
            PgOutputMessage::Message { prefix, lsn, .. } if prefix == HEARTBEAT_MESSAGE_PREFIX => {
                let adv = lsn.max(wal_lsn);
                self.received_lsn = self.received_lsn.max(adv);
                if self.is_idle_no_open_txns() && adv > prev_max_lsn {
                    self.cross_txn.flush_committed(&mut self.queued)?;
                    self.queued.push_back(CdcEvent::Commit { xid: 0, cursor: OpaqueCursor::from_u64(self.received_lsn), commit_ts_ms: pg_ts_us_to_unix_us(self.last_server_ts_us) / 1000 });
                }
            }
            PgOutputMessage::Origin { .. } | PgOutputMessage::Type { .. } | PgOutputMessage::Message { .. } => {}
        }
        Ok(())
    }
}

impl MultiplexedCdcStream for PgMultiplexedCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let (slot, create_slot) = (self.slot_name.clone(), self.create_slot);
        let slot_lsn = self.with_meta_query_retry(|m| ensure_pg_slot(m, &slot, create_slot))?.unwrap_or(0);
        let cur_lsn = self.with_meta_query_retry(query_current_wal_lsn)?;
        if self.start_lsn == 0 { self.start_lsn = slot_lsn.min(cur_lsn); }
        self.received_lsn = self.received_lsn.max(self.start_lsn);
        self.durable_flush_lsn = self.durable_flush_lsn.max(self.start_lsn);
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(cur_lsn) })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.queued.pop_front() { return Ok(Some(ev)); }
        if !self.started {
            let (slot, create_slot) = (self.slot_name.clone(), self.create_slot);
            let slot_lsn = self.with_meta_query_retry(|m| ensure_pg_slot(m, &slot, create_slot))?.unwrap_or(0);
            if self.start_lsn == 0 { self.start_lsn = slot_lsn; }
            let binary_ok = !self.tables.is_empty() && self.tables.values().all(|t| schema_supports_binary_wal(&t.spec.schema));
            let _v2_active = self.repl.start_logical_replication_v2_with_binary(
                &self.slot_name, self.start_lsn, &[self.publication.as_str()], self.streaming_v2, binary_ok,
            ).map_err(pg_err)?;
            self.binary_active = self.repl.is_binary_active();
            self.started = true;
            self.last_heartbeat_at = Instant::now();
        }
        loop {
            let Some(raw) = self.repl.read_copy_data(self.poll_timeout).map_err(pg_err)? else {
                self.cross_txn.flush_committed(&mut self.queued)?;
                let before = self.queued.len();
                flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                self.flush_before_new_events(before)?;
                if let Some(ev) = self.queued.pop_front() { return Ok(Some(ev)); }
                if self.heartbeat_emit_supported && !self.heartbeat_interval.is_zero()
                    && self.last_heartbeat_at.elapsed() >= self.heartbeat_interval && self.is_idle_no_open_txns()
                {
                    self.last_heartbeat_at = Instant::now();
                    if let Err(e) = self.with_meta_query_retry(emit_pg_heartbeat) {
                        let msg = e.to_string();
                        if msg.contains("42501") || msg.contains("25006") { self.heartbeat_emit_supported = false; }
                    }
                }
                return Ok(None);
            };
            match decode_copy_data(&raw).map_err(pg_err)? {
                CopyDataMessage::PrimaryKeepalive(ka) => {
                    self.cross_txn.flush_committed(&mut self.queued)?;
                    let before = self.queued.len();
                    flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                    self.flush_before_new_events(before)?;
                    self.last_server_ts_us = self.last_server_ts_us.max(ka.server_ts_us);
                    let mut idle_advance = false;
                    if self.is_idle_no_open_txns() && ka.wal_end > self.received_lsn.max(self.durable_flush_lsn) {
                        self.received_lsn = ka.wal_end;
                        idle_advance = true;
                    }
                    if ka.reply_requested { self.send_status()?; }
                    if idle_advance {
                        self.queued.push_back(CdcEvent::Commit { xid: 0, cursor: OpaqueCursor::from_u64(self.received_lsn), commit_ts_ms: pg_ts_us_to_unix_us(ka.server_ts_us) / 1000 });
                    }
                    return Ok(self.queued.pop_front());
                }
                CopyDataMessage::XLogData(xlog) => {
                    let prev_max_lsn = self.received_lsn.max(self.durable_flush_lsn);
                    self.received_lsn = self.received_lsn.max(xlog.wal_start);
                    self.last_server_ts_us = self.last_server_ts_us.max(xlog.server_ts_us);
                    let (subxid, msg) = decode_pgoutput_v2(xlog.payload, self.in_stream_xid.is_some()).map_err(pg_err)?;
                    self.handle_pgoutput(subxid, msg, xlog.wal_start, prev_max_lsn)?;
                    let now_ms = self.elapsed_ms();
                    let _ = self.cross_txn.flush_if_idle(now_ms, &mut self.queued)?;
                    if let Some(ev) = self.queued.pop_front() { return Ok(Some(ev)); }
                }
            }
        }
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(lsn) = min_committed.to_u64() {
            self.durable_flush_lsn = self.durable_flush_lsn.max(lsn);
            if self.started { self.send_status()?; }
        }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        if self.binary_active && !schema_supports_binary_wal(&spec.schema) {
            return Err(ConnectorError::Transport(format!("PostgreSQL table '{}' requires text-mode WAL reconnect (non-standard binary OID)", spec.id.qualified_name())));
        }
        let key = (spec.id.namespace.clone(), spec.id.name.clone());
        let cols_changed = self.tables.get(&key).is_some_and(|e| !schemas_same_columns(&e.spec.schema, &spec.schema));
        if cols_changed {
            let before = self.queued.len();
            flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
            self.flush_before_new_events(before)?;
            self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
        }
        self.tables.entry(key).and_modify(|e| {
            let pk_changed = e.spec.pk_columns != spec.pk_columns;
            e.set_spec(spec.clone());
            e.pk_row_conv = build_pk_row_conv(spec);
            if cols_changed || pk_changed { e.toast_cache.clear(); e.staged_toast.clear(); e.staged_toast_bytes = 0; }
            if cols_changed { e.active_rel = None; }
        }).or_insert_with(|| PgTrackedTable::new(spec.clone()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use arrow_array::{Int32Array, Int64Array, StringViewArray};
    use deltaring_connector::TableId;

    use crate::pg_wal::pgoutput::{PgColumn, TupleField};

    fn write_pg_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
    }

    fn write_pg_query_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[&str]]) {
        let mut td = Vec::new();
        td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for c in cols {
            td.extend_from_slice(c.as_bytes());
            td.push(0);
            td.extend_from_slice(&0u32.to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
            td.extend_from_slice(&25u32.to_be_bytes());
            td.extend_from_slice(&(-1i16).to_be_bytes());
            td.extend_from_slice(&(-1i32).to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
        }
        write_pg_frame(s, b'T', &td);
        for row in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in *row {
                dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
                dr.extend_from_slice(cell.as_bytes());
            }
            write_pg_frame(s, b'D', &dr);
        }
        write_pg_frame(s, b'C', format!("SELECT {}\0", rows.len()).as_bytes());
        write_pg_frame(s, b'Z', b"I");
    }

    fn accept_pg_conn(listener: &TcpListener) -> TcpStream {
        let (mut s, _) = listener.accept().unwrap();
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; slen - 4];
        s.read_exact(&mut body).unwrap();
        write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
        write_pg_frame(&mut s, b'Z', b"I");
        s
    }

    #[test]
    fn register_table_schema_rebuilds_pk_row_conv_and_resets_toast_state_on_altered_schema_and_pk() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            // Serve meta queries (SET + pubviaroot + pg_inherits) until client drops
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] == b'Q' {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                } else {
                    break;
                }
            }
            let mut drain = [0u8; 1];
            let _ = s_repl.read(&mut drain);
        });

        let rel_v1 = PgRelation {
            rel_id: 100,
            namespace: "public".into(),
            name: "orders".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "col0".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "col1".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 1, name: "pk_id".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(
            TableId::new("public", "orders"),
            rel_v1.to_arrow_schema().unwrap(),
            vec!["pk_id".into()],
        );
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20),
        ).unwrap();

        // 1) Populate active_rel, toast_cache (committed xid=1), and staged_toast (uncommitted xid=2) under v1 schema (PK at idx 2, Int32)
        let big_a = "A".repeat(300);
        let big_c = "C".repeat(300);
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 10, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v1), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100,
            tuple: vec![TupleField::Text(big_a.as_bytes()), TupleField::Text(b"x"), TupleField::Text(b"7")],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, 14, 12).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 200, xid: 2 }, 20, 14).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100,
            tuple: vec![TupleField::Text(big_c.as_bytes()), TupleField::Text(b"y"), TupleField::Text(b"8")],
        }, 21, 20).unwrap();

        let key = ("public".to_string(), "orders".to_string());
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.pk_row_conv.as_ref().unwrap().0, vec![2]);
            assert!(e.toast_cache.used_bytes() > 0);
            assert!(!e.staged_toast.is_empty() && e.staged_toast_bytes > 0);
            assert!(e.active_rel.is_some());
        }

        // 2) Re-register existing table with altered schema: dropped col0 + shifted & widened PK (idx 2 Int32 -> idx 0 Int64)!
        let rel_v2 = PgRelation {
            rel_id: 100,
            namespace: "public".into(),
            name: "orders".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "pk_id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec_v2 = TableSpec::new(
            TableId::new("public", "orders"),
            rel_v2.to_arrow_schema().unwrap(),
            vec!["pk_id".into()],
        );
        stream.register_table_schema(&spec_v2).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.pk_row_conv.as_ref().unwrap().0, vec![0], "pk_row_conv must rebuild for shifted/widened PK");
            assert_eq!(e.toast_cache.used_bytes(), 0, "stale toast_cache must be cleared");
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0, "stale staged_toast must be cleared");
            assert!(e.active_rel.is_none(), "stale active_rel must be reset");
        }

        // 3) Feed Relation (matching spec_v2) + Insert + Update(UnchangedToast) + Commit -> ZERO panic/error & exact Int64 decode!
        stream.queued.clear();
        let big_b = "B".repeat(300);
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 30, commit_ts_us: 300, xid: 3 }, 30, 21).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2), 31, 30).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100,
            tuple: vec![TupleField::Text(b"9000000001"), TupleField::Text(big_b.as_bytes())],
        }, 32, 31).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"9000000001"), TupleField::UnchangedToast],
        }, 33, 32).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 34, end_lsn: 35, commit_ts_us: 300 }, 35, 33).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();

        let data_batches: Vec<_> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } if batch.batch.payload.num_columns() == 2 => Some(batch.batch.payload.clone()),
            _ => None,
        }).collect();
        assert!(!data_batches.is_empty(), "expected decoded v2 DML batch");
        let mut got = Vec::new();
        for rb in data_batches {
            let pks = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let bodies = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() { got.push((pks.value(r), bodies.value(r).to_string())); }
        }
        assert_eq!(got, vec![(9_000_000_001, big_b.clone()), (9_000_000_001, big_b)]);

        // 4) Re-register same columns with changed pk_columns -> rebuilds pk_row_conv & clears TOAST,
        //    but MUST preserve active_rel so live DML continues without "unknown PG rel"!
        let mut spec_v2_alt_pk = spec_v2;
        spec_v2_alt_pk.pk_columns = vec!["body".into()];
        stream.register_table_schema(&spec_v2_alt_pk).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.pk_row_conv.as_ref().unwrap().0, vec![1]);
            assert_eq!(e.toast_cache.used_bytes(), 0);
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0);
            assert!(e.active_rel.is_some(), "PK-only re-registration must preserve active_rel");
        }
        stream.queued.clear();
        let big_d = "D".repeat(300);
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 400, xid: 4 }, 40, 35).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100,
            tuple: vec![TupleField::Text(b"9000000002"), TupleField::Text(big_d.as_bytes())],
        }, 41, 40).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100,
            old_tuple: None,
            new_tuple: vec![TupleField::Text(b"9000000003"), TupleField::Text(big_d.as_bytes())],
        }, 42, 41).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 43, end_lsn: 44, commit_ts_us: 400 }, 44, 42).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let post_pk_rows: Vec<i64> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let pks = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                Some((0..pks.len()).map(|i| pks.value(i)).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(post_pk_rows, vec![9_000_000_002, 9_000_000_003]);

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn register_table_schema_flushes_buffered_cross_txn_before_schema_widen_and_col_add() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] == b'Q' {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                } else { break; }
            }
            let mut drain = [0u8; 1];
            let _ = s_repl.read(&mut drain);
        });

        let rel_v1 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "pk_id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "orders"), rel_v1.to_arrow_schema().unwrap(), vec!["pk_id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20),
        ).unwrap();

        // Txn 1 commits under v1 and stays buffered inside cross_txn.committed!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 10, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v1), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"42"), TupleField::Text(b"v1_row")],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, 14, 12).unwrap();
        assert!(stream.queued.is_empty(), "Txn 1 must be buffered inside cross_txn prior to register_table_schema");

        // Re-register v2 (widened pk_id Int32->Int64 + added extra Int32 column) BEFORE cross_txn flushes!
        let rel_v2 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "pk_id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        let spec_v2 = TableSpec::new(TableId::new("public", "orders"), rel_v2.to_arrow_schema().unwrap(), vec!["pk_id".into()]);
        stream.register_table_schema(&spec_v2).unwrap();
        assert_eq!(stream.queued.len(), 2, "register_table_schema must flush buffered v1 Data + Commit");

        // Txn 2 arrives with Relation(rel_v2) + Insert + Commit -> ZERO panic & both schemas emitted cleanly!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 200, xid: 2 }, 20, 14).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2), 21, 20).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"9000000001"), TupleField::Text(b"v2_row"), TupleField::Text(b"77")],
        }, 22, 21).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 23, end_lsn: 24, commit_ts_us: 200 }, 24, 22).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();

        let batches: Vec<_> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch.batch.payload.clone()),
            _ => None,
        }).collect();
        assert_eq!(batches.len(), 2, "must emit separate v1 and v2 batches without panic or column drop");
        assert_eq!(batches[0].num_columns(), 2);
        assert_eq!(batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 42);
        assert_eq!(batches[0].column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "v1_row");
        assert_eq!(batches[1].num_columns(), 3);
        assert_eq!(batches[1].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 9_000_000_001);
        assert_eq!(batches[1].column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "v2_row");
        assert_eq!(batches[1].column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 77);

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn handle_relation_clears_toast_cache_on_pk_column_or_type_change_preventing_cross_row_corruption() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let pk_phase = Arc::new(AtomicUsize::new(0));
        let pk_phase_srv = Arc::clone(&pk_phase);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("").trim_end_matches('\0');
                if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["100", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    let b_oid = if pk_phase_srv.load(Ordering::SeqCst) >= 2 { "20" } else { "23" };
                    write_pg_query_rows(
                        &mut s_meta,
                        &["attname", "atttypid", "atttypmod", "attnotnull"],
                        &[&["a", "23", "-1", "t"], &["b", b_oid, "-1", "t"], &["body", "25", "-1", "f"], &["extra", "23", "-1", "f"]],
                    );
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    let pk = if pk_phase_srv.load(Ordering::SeqCst) == 0 { "a" } else { "b" };
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&[pk]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
            let mut drain = [0u8; 1];
            let _ = s_repl.read(&mut drain);
        });

        let rel_v1 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "t"), rel_v1.to_arrow_schema().unwrap(), vec!["a".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20),
        ).unwrap();

        // 1) Cache (a=1, b=2, body="SECRET_A1"...) in toast_cache under RowConverter(Int32)(1) + stage uncommitted xid=2
        let secret_a1 = format!("SECRET_A1_{}", "X".repeat(300));
        let staged_a2 = format!("STAGED_A2_{}", "Y".repeat(300));
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 10, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v1), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"2"), TupleField::Text(secret_a1.as_bytes())],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, 14, 12).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 15, commit_ts_us: 150, xid: 2 }, 15, 14).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"3"), TupleField::Text(staged_a2.as_bytes())],
        }, 16, 15).unwrap();
        let key = ("public".to_string(), "t".to_string());
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() > 0);
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes > 0);

        // 2) DDL switches PK from `a` to `b` (same Int32 encoding!) AND adds `extra INT` -> MUST clear TOAST state!
        pk_phase.store(1, Ordering::SeqCst);
        let rel_v2 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 200, xid: 3 }, 20, 16).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2), 21, 20).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.spec.pk_columns, vec!["b".to_string()]);
            assert_eq!(e.toast_cache.used_bytes(), 0, "PK change must clear stale toast_cache");
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0, "PK change must clear staged_toast");
        }
        // UPDATE on uncached row (a=999, b=1, body=UnchangedToast, extra=1) MUST NOT leak SECRET_A1!
        let err = stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"1")],
        }, 22, 21).unwrap_err();
        assert!(err.to_string().contains("TOAST") || err.to_string().contains("toast"), "expected unresolved TOAST error, got {err}");

        // 3) Cache fresh row under PK `b=1`, then widen PK `b` Int32 -> Int64 (same PK name!) -> MUST clear TOAST!
        let fresh_b1 = format!("FRESH_B1_{}", "Z".repeat(300));
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"1"), TupleField::Text(fresh_b1.as_bytes()), TupleField::Text(b"1")],
        }, 23, 22).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 24, end_lsn: 25, commit_ts_us: 200 }, 25, 23).unwrap();
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() > 0);

        pk_phase.store(2, Ordering::SeqCst);
        let rel_v3 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 30, commit_ts_us: 300, xid: 4 }, 30, 25).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v3), 31, 30).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().toast_cache.used_bytes(), 0, "PK type change must clear toast_cache");

        // 4) Non-PK column add (PK `b: Int64` unchanged) STILL remaps & preserves cached TOAST!
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"1"), TupleField::Text(fresh_b1.as_bytes()), TupleField::Text(b"2")],
        }, 32, 31).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 33, end_lsn: 34, commit_ts_us: 300 }, 34, 32).unwrap();
        let rel_v4 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "note".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 400, xid: 5 }, 40, 34).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v4), 41, 40).unwrap();
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() > 0, "non-PK DDL must remap and keep TOAST cache");
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"3"), TupleField::Text(b"ok")],
        }, 42, 41).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 43, end_lsn: 44, commit_ts_us: 400 }, 44, 42).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let body_val = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string()),
            _ => None,
        }).unwrap();
        assert_eq!(body_val, fresh_b1);

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn handle_relation_pure_pk_swap_and_pk_drop_clear_toast_emit_schema_changed_and_delete_old_pk() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use deltaring_connector::RowKind;
        use crate::pg_wal::pgoutput::OldTuple;

        let phase = Arc::new(AtomicUsize::new(0));
        let phase_srv = Arc::clone(&phase);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("").trim_end_matches('\0');
                let ph = phase_srv.load(Ordering::SeqCst);
                if sql.contains("FROM pg_catalog.pg_class c") {
                    if ph == 4 {
                        // Simulate table gone / discovery returning None for fallback test
                        write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                        write_pg_frame(&mut s_meta, b'Z', b"I");
                    } else {
                        write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["100", "r", "d"]]);
                    }
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(
                        &mut s_meta,
                        &["attname", "atttypid", "atttypmod", "attnotnull"],
                        &[&["a", "23", "-1", "t"], &["b", "23", "-1", "t"], &["body", "25", "-1", "f"]],
                    );
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    match ph {
                        0 => write_pg_query_rows(&mut s_meta, &["attname"], &[&["a"]]),
                        1 => write_pg_query_rows(&mut s_meta, &["attname"], &[&["b"]]),
                        2 => write_pg_query_rows(&mut s_meta, &["attname"], &[&["a"]]),
                        _ => write_pg_query_rows(&mut s_meta, &["attname"], &[]), // PK dropped!
                    }
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
            let mut drain = [0u8; 1];
            let _ = s_repl.read(&mut drain);
        });

        let rel_pk_a = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "t"), rel_pk_a.to_arrow_schema().unwrap(), vec!["a".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20),
        ).unwrap();

        // 1) Cache (a=1, b=2, body="SECRET_A1...") under PK `a=1`
        let secret_a1 = format!("SECRET_A1_{}", "X".repeat(300));
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 10, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_pk_a), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"2"), TupleField::Text(secret_a1.as_bytes())],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, 14, 12).unwrap();
        let key = ("public".to_string(), "t".to_string());
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() > 0);

        // 2) Pure PK swap DDL (a -> b, ZERO column changes!) -> MUST clear TOAST, rebuild pk_row_conv, emit SchemaChanged!
        phase.store(1, Ordering::SeqCst);
        stream.queued.clear();
        let rel_pk_b = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 200, xid: 2 }, 20, 14).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_pk_b), 21, 20).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.spec.pk_columns, vec!["b".to_string()]);
            assert_eq!(e.toast_cache.used_bytes(), 0, "pure PK swap must clear stale toast_cache");
        }
        assert!(stream.queued.iter().any(|ev| matches!(ev, CdcEvent::SchemaChanged { new_spec, .. } if new_spec.pk_columns == vec!["b".to_string()])));

        // UPDATE t SET a=1 WHERE b=99 (body=UnchangedToast) MUST NOT leak SECRET_A1!
        let err = stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"99"), TupleField::UnchangedToast],
        }, 22, 21).unwrap_err();
        assert!(err.to_string().contains("TOAST") || err.to_string().contains("toast"), "got {err}");

        // UPDATE t SET b=20 WHERE b=10 with OldTuple::Key([Null, "10", Null]) MUST emit RowKind::Delete for b=10!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Null, TupleField::Text(b"10"), TupleField::Null])),
            new_tuple: vec![TupleField::Text(b"5"), TupleField::Text(b"20"), TupleField::Text(b"ok")],
        }, 23, 22).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 24, end_lsn: 25, commit_ts_us: 200 }, 25, 23).unwrap();
        let kinds: Vec<u8> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => batch.row_kinds.as_ref().map(|rk| rk.as_ref().to_vec()),
            _ => None,
        }).flatten().collect();
        assert_eq!(kinds, vec![RowKind::Delete as u8, RowKind::UpdateAfter as u8], "old PK b=10 must emit Delete");

        // 3) Pure PK swap under REPLICA IDENTITY FULL (all flags == 1 before & after!) -> MUST still detect swap b -> a!
        phase.store(2, Ordering::SeqCst);
        stream.queued.clear();
        let rel_full = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'f',
            columns: vec![
                PgColumn { flags: 1, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_full.clone()), 30, 25).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().spec.pk_columns, vec!["a".to_string()]);
        assert!(stream.queued.iter().any(|ev| matches!(ev, CdcEvent::SchemaChanged { new_spec, .. } if new_spec.pk_columns == vec!["a".to_string()])));

        // 4) Pure PK DROP (`DROP CONSTRAINT t_pkey`): discovery returns Some(vec![]) -> MUST accept empty pk_columns verbatim!
        phase.store(3, Ordering::SeqCst);
        stream.queued.clear();
        let rel_nopk = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_nopk), 35, 30).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.spec.pk_columns.is_empty(), "PK-drop DDL must clear pk_columns to []");
            assert!(e.pk_row_conv.is_none());
        }
        assert!(stream.queued.iter().any(|ev| matches!(ev, CdcEvent::SchemaChanged { new_spec, .. } if new_spec.pk_columns.is_empty())));

        // 5) Restore PK `a`, then DROP COLUMN `a` when catalog returns None -> fallback MUST strip dropped PK `"a"`!
        phase.store(2, Ordering::SeqCst);
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_full), 40, 35).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().spec.pk_columns, vec!["a".to_string()]);
        phase.store(4, Ordering::SeqCst);
        stream.queued.clear();
        let rel_dropped_a = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_dropped_a), 45, 40).unwrap();
        assert!(stream.tables.get(&key).unwrap().spec.pk_columns.is_empty(), "fallback must strip dropped PK col");
        assert!(stream.queued.iter().any(|ev| matches!(ev, CdcEvent::SchemaChanged { new_spec, .. } if new_spec.pk_columns.is_empty())));

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn binary_wal_mode_updates_oid_metadata_on_ddl_and_forces_reconnect_on_nonstandard_oid() {
        use crate::pg_wal::pg_types::pg_col_to_arrow_field;
        use crate::pg_wal::wire::{encode_primary_keepalive, PrimaryKeepalive};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            let h_meta = thread::spawn(move || loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("");
                if sql.contains("pg_replication_slots") {
                    write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/10"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            });
            // Accept START_REPLICATION ... binary 'true' -> send CopyBothResponse ('W') + Keepalive ('k')
            let mut hdr = [0u8; 5];
            s_repl.read_exact(&mut hdr).unwrap();
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut q = vec![0u8; len - 4];
            s_repl.read_exact(&mut q).unwrap();
            assert!(std::str::from_utf8(&q).unwrap().contains("binary 'true'"));
            write_pg_frame(&mut s_repl, b'W', &[0, 0, 0]);
            let ka = encode_primary_keepalive(&PrimaryKeepalive { wal_end: 0x10, server_ts_us: 100, reply_requested: false });
            write_pg_frame(&mut s_repl, b'd', &ka);
            let mut drain = [0u8; 1];
            let _ = s_repl.read(&mut drain);
            h_meta.join().unwrap();
        });

        let rel_v1 = PgRelation {
            rel_id: 200, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "docs"), rel_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20),
        ).unwrap();
        let _ = stream.next_event().unwrap();
        assert!(stream.binary_active, "stream must record binary_active=true after binary 'true' handshake");

        // 1) Initial Relation + ALTER COLUMN id BIGINT(20)->OID(26), v TEXT(25)->JSONB(3802) (same Arrow DataTypes!)
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v1), 16, 0).unwrap();
        stream.queued.clear();
        let rel_v2 = PgRelation {
            rel_id: 200, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 26, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 3802, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 100, xid: 1 }, 20, 16).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2), 21, 20).unwrap();
        assert!(
            stream.queued.iter().any(|ev| matches!(ev, CdcEvent::SchemaChanged { .. })),
            "TEXT->JSONB / BIGINT->OID DDL must emit SchemaChanged and update OID metadata"
        );
        let oid_bytes = 3_000_000_000u32.to_be_bytes();
        let jsonb_bytes = b"\x01{\"k\":1}";
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 200, tuple: vec![TupleField::Binary(&oid_bytes), TupleField::Binary(jsonb_bytes)],
        }, 22, 21).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 23, end_lsn: 24, commit_ts_us: 100 }, 24, 22).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let data_ev = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("expected decoded binary JSONB+OID Data batch");
        assert_eq!(data_ev.batch.dlq_count(), 0, "OID+JSONB binary row must have 0 DLQ");
        assert_eq!(data_ev.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3_000_000_000);
        assert_eq!(data_ev.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "{\"k\":1}");

        // 2) Mid-stream ADD COLUMN ip INET(869) while binary_active==true MUST return Transport error to trigger text reconnect!
        let rel_inet = PgRelation {
            rel_id: 200, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 26, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 3802, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
            ],
        };
        let err_rel = stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_inet.clone()), 30, 24).unwrap_err();
        assert!(matches!(err_rel, ConnectorError::Transport(_)), "expected Transport reconnect error, got {err_rel:?}");

        // 3) SIGHUP register_table_schema introducing INT4[](1007) while binary_active==true MUST return Transport error!
        let arr_spec = TableSpec::new(
            TableId::new("public", "tagged"),
            std::sync::Arc::new(arrow_schema::Schema::new(vec![
                pg_col_to_arrow_field("id", 20, -1, false),
                pg_col_to_arrow_field("tags", 1007, -1, true),
            ])),
            vec!["id".into()],
        );
        let err_reg = stream.register_table_schema(&arr_spec).unwrap_err();
        assert!(matches!(err_reg, ConnectorError::Transport(_)), "expected Transport reconnect error, got {err_reg:?}");

        // 4) On text-mode stream (binary_active==false), both non-standard OIDs succeed cleanly!
        stream.binary_active = false;
        stream.register_table_schema(&arr_spec).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_inet), 31, 30).unwrap();

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn meta_client_reconnects_after_idle_drop_for_heartbeat_fence_ddl_and_partition_and_propagates_persistent_err() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use crate::pg_wal::wire::{encode_primary_keepalive, PrimaryKeepalive};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let meta_conns = Arc::new(AtomicUsize::new(0));
        let meta_conns_srv = Arc::clone(&meta_conns);
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let hb_srv = Arc::clone(&heartbeats);
        let (drop_tx, drop_rx) = std::sync::mpsc::channel::<()>();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel::<()>();

        let srv = thread::spawn(move || {
            let mut s_repl = accept_pg_conn(&listener);
            let h_repl = thread::spawn(move || {
                // Accept START_REPLICATION -> send CopyBothResponse ('W'), then hold socket open!
                let mut hdr = [0u8; 5];
                if s_repl.read_exact(&mut hdr).is_ok() {
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    let mut q = vec![0u8; len.saturating_sub(4)];
                    let _ = s_repl.read_exact(&mut q);
                    write_pg_frame(&mut s_repl, b'W', &[0, 0, 0]);
                    let ka = encode_primary_keepalive(&PrimaryKeepalive { wal_end: 0x10, server_ts_us: 100, reply_requested: false });
                    write_pg_frame(&mut s_repl, b'd', &ka);
                    let mut drain = [0u8; 1];
                    let _ = s_repl.read(&mut drain);
                }
            });

            // Serve 5 meta connections; drop each one when signaled to simulate PG idle_session_timeout!
            for conn_idx in 0..5 {
                let mut s_meta = accept_pg_conn(&listener);
                meta_conns_srv.fetch_add(1, Ordering::SeqCst);
                let _ = s_meta.set_read_timeout(Some(Duration::from_millis(20)));
                loop {
                    if drop_rx.try_recv().is_ok() {
                        drop(s_meta);
                        let _ = dropped_tx.send(());
                        break;
                    }
                    let mut hdr = [0u8; 5];
                    match s_meta.read_exact(&mut hdr) {
                        Ok(()) => {}
                        Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => continue,
                        Err(_) => break,
                    }
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    let mut body = vec![0u8; len.saturating_sub(4)];
                    let _ = s_meta.set_read_timeout(Some(Duration::from_secs(2)));
                    if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                    let _ = s_meta.set_read_timeout(Some(Duration::from_millis(20)));
                    if hdr[0] != b'Q' { break; }
                    let sql = std::str::from_utf8(&body).unwrap_or("").trim_end_matches('\0');
                    if sql.contains("pg_logical_emit_message") {
                        hb_srv.fetch_add(1, Ordering::SeqCst);
                        write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/20"]]);
                    } else if sql.contains("pg_replication_slots") {
                        write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/10"]]);
                    } else if sql.contains("pg_current_wal_lsn") {
                        write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/30"]]);
                    } else if sql.contains("FROM pg_catalog.pg_class c") {
                        write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["100", "r", "d"]]);
                    } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                        write_pg_query_rows(
                            &mut s_meta,
                            &["attname", "atttypid", "atttypmod", "attnotnull"],
                            &[&["a", "23", "-1", "t"], &["b", "23", "-1", "t"]],
                        );
                    } else if sql.contains("FROM pg_catalog.pg_index") {
                        write_pg_query_rows(&mut s_meta, &["attname"], &[&["b"]]);
                    } else if sql.contains("WITH RECURSIVE inh(root_oid)") {
                        write_pg_query_rows(&mut s_meta, &["nspname", "relname"], &[&["public", "t"]]);
                    } else {
                        write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                        write_pg_frame(&mut s_meta, b'Z', b"I");
                    }
                    let _ = conn_idx;
                }
            }
            // Drop listener so subsequent reconnect attempt fails persistently!
            drop(listener);
            h_repl.join().unwrap();
        });

        let rel_v1 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "t"), rel_v1.to_arrow_schema().unwrap(), vec!["a".into()]);
        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        cfg.connect_timeout = Duration::from_millis(500);
        cfg.io_timeout = Duration::from_millis(500);
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(15),
        ).unwrap().with_edge_options(true, Duration::from_millis(10), true);
        // Drain startup keepalive so stream.started == true
        let _ = stream.next_event().unwrap();

        let drop_idle_meta = || {
            drop_tx.send(()).unwrap();
            dropped_rx.recv().unwrap();
            thread::sleep(Duration::from_millis(15));
        };

        // 1) Drop idle meta socket -> next idle heartbeat MUST transparently reconnect & succeed!
        drop_idle_meta();
        thread::sleep(Duration::from_millis(15));
        assert!(stream.next_event().unwrap().is_none());
        assert_eq!(heartbeats.load(Ordering::SeqCst), 1, "idle heartbeat must reconnect poisoned meta socket");
        assert!(stream.heartbeat_emit_supported);

        // 2) Drop idle meta socket again -> fence_cursor() MUST reconnect & return 0/30!
        drop_idle_meta();
        let fence = stream.fence_cursor().unwrap();
        assert_eq!(fence.cursor().to_u64(), Some(0x30));

        // 3) Drop idle meta socket again -> handle_relation PK DDL MUST reconnect & update PK a -> b!
        drop_idle_meta();
        let rel_pk_b = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_pk_b), 40, 16).unwrap();
        assert_eq!(stream.tables.get(&("public".into(), "t".into())).unwrap().spec.pk_columns, vec!["b".to_string()]);

        // 4) Drop idle meta socket again -> ATTACH PARTITION child OID lookup MUST reconnect & route to root!
        drop_idle_meta();
        let child_rel = PgRelation {
            rel_id: 999, namespace: "public".into(), name: "t_p1".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 0, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 1, name: "b".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(child_rel), 45, 40).unwrap();
        assert_eq!(stream.rel_to_key.get(&999), Some(&("public".to_string(), "t".to_string())));
        assert_eq!(meta_conns.load(Ordering::SeqCst), 5, "expected initial + 4 transparent meta reconnects");

        // 5) Drop final meta socket with listener closed -> handle_relation PK DDL MUST propagate Transport error!
        drop_idle_meta();
        let rel_pk_a2 = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "t".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "a".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        let err = stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_pk_a2), 50, 45).unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)), "persistent meta failure must propagate, got {err:?}");

        drop(stream);
        srv.join().unwrap();
    }
}
