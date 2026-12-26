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
    flush_pending_wal, CrossTxnMicroBatcher, PendingWalBatch, DEFAULT_IDLE_FLUSH_WINDOW_MS,
    WAL_MICRO_BATCH_MAX_ROWS,
};
use crate::pg_wal::cdc_stream_ctrl::stage_toast;
use crate::pg_wal::cdc_stream_dml::{
    build_pk_row_conv, handle_relation, pg_err, PgTrackedTable, RelationOutcome,
    RelationRoutingCtx,
};
use crate::pg_wal::cdc_stream_meta::{
    discover_partition_roots, emit_pg_heartbeat, ensure_pg_slot, lookup_partition_root_by_oid,
    query_current_wal_lsn, query_pubviaroot, validate_pg_ident, HEARTBEAT_MESSAGE_PREFIX,
};
use crate::pg_wal::client::{PgReplicationClient, PgReplicationClientConfig};
use crate::pg_wal::pg_copy_binary::schema_supports_binary_wal;
use crate::pg_wal::pgoutput::{PgOutputMessage, PgOutputScratch, PgRelation};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::toast_cache::StagedToastOp;
use crate::pg_wal::tuple_codec::schemas_same_columns;
use crate::pg_wal::wire::{decode_copy_data, pg_ts_us_to_unix_us, CopyDataMessage};

pub struct PgMultiplexedCdcStream {
    pub(super) cfg: PgReplicationClientConfig, pub(super) repl: Option<PgReplicationClient>, pub(super) meta: PgQueryClient,
    pub(super) slot_name: String, pub(super) publication: String, pub(super) create_slot: bool,
    poll_timeout: Duration, pub(super) pipeline_id: u32,
    fold_partitioned_tables: bool, heartbeat_interval: Duration, heartbeat_emit_supported: bool,
    pub(super) streaming_v2: bool, pubviaroot: bool, pub(super) binary_active: bool, pub(super) force_text_mode: bool, pub(super) started: bool,
    pub(super) start_lsn: u64, pub(super) received_lsn: u64, pub(super) durable_flush_lsn: u64, pub(super) last_committed_end_lsn: u64, pub(super) last_server_ts_us: i64,
    started_at: Instant, pub(super) last_heartbeat_at: Instant,
    pub(super) active_regular_xid: Option<u64>, pub(super) pending_regular_begin: Option<CdcEvent>,
    pub(super) open_stream_xids: BTreeSet<u64>, pub(super) in_stream_xid: Option<u64>, pub(super) current_stream_subxid: Option<u64>,
    pub(super) queued: VecDeque<CdcEvent>, pub(super) pending_wal: Option<PendingWalBatch>, pub(super) cross_txn: CrossTxnMicroBatcher,
    pub(super) tables: BTreeMap<(String, String), PgTrackedTable>, pub(super) rel_to_key: BTreeMap<u32, (String, String)>,
    pub(super) rel_meta: BTreeMap<u32, PgRelation>, pub(super) rel_is_child: BTreeSet<u32>,
    child_to_root: BTreeMap<(String, String), (String, String)>,
    copy_buf: Vec<u8>, pub(super) pgout_scratch: PgOutputScratch,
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
            cfg: cfg.clone(), repl: Some(repl), meta, slot_name, publication, create_slot,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            pipeline_id, fold_partitioned_tables: true, heartbeat_interval: Duration::from_secs(30),
            heartbeat_emit_supported: true, streaming_v2: true, pubviaroot, binary_active: false, force_text_mode: false, started: false, start_lsn,
            received_lsn: start_lsn, durable_flush_lsn: start_lsn, last_committed_end_lsn: start_lsn, last_server_ts_us: 0,
            started_at: now, last_heartbeat_at: now, active_regular_xid: None,
            pending_regular_begin: None, open_stream_xids: BTreeSet::new(), in_stream_xid: None,
            current_stream_subxid: None, queued: VecDeque::new(), pending_wal: None,
            cross_txn: CrossTxnMicroBatcher::new(pipeline_id, WAL_MICRO_BATCH_MAX_ROWS, DEFAULT_IDLE_FLUSH_WINDOW_MS),
            tables: map, rel_to_key: BTreeMap::new(), rel_meta: BTreeMap::new(),
            rel_is_child: BTreeSet::new(), child_to_root,
            copy_buf: Vec::with_capacity(64 * 1024), pgout_scratch: PgOutputScratch::default(),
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
    pub(super) fn effective_xid(&self) -> Option<u64> { self.in_stream_xid.or(self.active_regular_xid) }
    pub(super) fn is_idle_no_open_txns(&self) -> bool { self.active_regular_xid.is_none() && self.open_stream_xids.is_empty() }
    pub(super) fn effective_subxid(&self) -> Option<u64> {
        match (self.in_stream_xid, self.current_stream_subxid) {
            (Some(top), Some(sub)) if sub != top => Some(sub),
            _ => None,
        }
    }

    pub(super) fn handle_pgoutput(&mut self, subxid_opt: Option<u32>, msg: PgOutputMessage<'_>, wal_lsn: u64, prev_max_lsn: u64) -> Result<(), ConnectorError> {
        let cur = OpaqueCursor::from_u64(wal_lsn);
        if matches!(msg, PgOutputMessage::Relation(..) | PgOutputMessage::Insert { .. } | PgOutputMessage::Update { .. } | PgOutputMessage::Delete { .. } | PgOutputMessage::Truncate { .. } | PgOutputMessage::Message { .. }) {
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
                self.last_committed_end_lsn = self.last_committed_end_lsn.max(end_lsn);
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
                if handle_relation(&mut ctx, eff_xid, eff_sub, &mut self.queued, rel, cur)? == RelationOutcome::NeedsTextDowngrade {
                    self.downgrade_to_text_mode(false)?;
                } else if self.queued.len() > before {
                    let tail: Vec<CdcEvent> = self.queued.drain(before..).collect();
                    self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
                    if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
                    self.queued.extend(tail);
                }
            }
            PgOutputMessage::Insert { rel_id, tuple } => {
                self.dispatch_dml_insert(rel_id, eff_xid, eff_sub, &tuple, cur)?;
            }
            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
                self.dispatch_dml_update(rel_id, eff_xid, eff_sub, old_tuple.as_ref().map(|o| o.as_ref()), &new_tuple, cur)?;
            }
            PgOutputMessage::Delete { rel_id, old_tuple } => {
                self.dispatch_dml_delete(rel_id, eff_xid, eff_sub, old_tuple.as_ref(), cur)?;
            }
            PgOutputMessage::Truncate { rel_ids, .. } => {
                self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
                if let Some(beg) = self.pending_regular_begin.take() { self.queued.push_back(beg); }
                let mut hit = Vec::new();
                for rid in rel_ids {
                    if let Some(key) = self.rel_to_key.get(&rid).cloned() {
                        if let Some(entry) = self.tables.get_mut(&key) {
                            stage_toast(entry, eff_xid, eff_sub, StagedToastOp::ClearAll);
                            if !self.rel_is_child.contains(&rid) {
                                hit.push(entry.spec.id.clone());
                            }
                        }
                    } else if self.fold_partitioned_tables {
                        let root = self
                            .with_meta_query_retry(|m| lookup_partition_root_by_oid(m, rid))
                            .ok()
                            .flatten();
                        if let Some(root_key) = root {
                            if let Some(entry) = self.tables.get_mut(&root_key) {
                                self.rel_to_key.insert(rid, root_key);
                                self.rel_is_child.insert(rid);
                                stage_toast(entry, eff_xid, eff_sub, StagedToastOp::ClearAll);
                            }
                        } else {
                            for entry in self.tables.values_mut() {
                                stage_toast(entry, eff_xid, eff_sub, StagedToastOp::ClearAll);
                            }
                        }
                    }
                }
                if !hit.is_empty() { self.queued.push_back(CdcEvent::Truncate { xid: eff_xid, tables: hit, cursor: cur }); }
            }
            PgOutputMessage::Commit { end_lsn, commit_ts_us, .. } => {
                let xid = self.active_regular_xid.take().unwrap_or(0);
                for t in self.tables.values_mut() { t.apply_commit(xid); }
                self.received_lsn = self.received_lsn.max(end_lsn);
                self.last_committed_end_lsn = self.last_committed_end_lsn.max(end_lsn);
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
                    self.last_committed_end_lsn = self.last_committed_end_lsn.max(self.received_lsn);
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
        self.ensure_pgoutput_cdc_supported()?;
        let (slot, create_slot) = (self.slot_name.clone(), self.create_slot);
        let slot_lsn = self.with_meta_query_retry(|m| ensure_pg_slot(m, &slot, create_slot))?.unwrap_or(0);
        let cur_lsn = self.with_meta_query_retry(query_current_wal_lsn)?;
        if self.start_lsn == 0 { self.start_lsn = slot_lsn.min(cur_lsn); }
        self.received_lsn = self.received_lsn.max(self.start_lsn);
        self.durable_flush_lsn = self.durable_flush_lsn.max(self.start_lsn);
        self.last_committed_end_lsn = self.last_committed_end_lsn.max(self.start_lsn);
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(cur_lsn) })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.queued.pop_front() { return Ok(Some(ev)); }
        self.start_replication_if_needed()?;
        loop {
            let mut raw = std::mem::take(&mut self.copy_buf);
            let got = {
                let Some(repl) = self.repl.as_mut() else { self.copy_buf = raw; return Err(ConnectorError::Transport("PostgreSQL replication client is disconnected".into())); };
                repl.read_copy_data_into(self.poll_timeout, &mut raw)
            };
            let got = match got { Ok(v) => v, Err(e) => { self.copy_buf = raw; return Err(pg_err(e)); } };
            if !got {
                self.copy_buf = raw;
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
                        if msg.contains("42501") || msg.contains("25006") || msg.contains("42883") || msg.contains("0A000") {
                            self.heartbeat_emit_supported = false;
                        }
                    }
                }
                return Ok(None);
            }
            let step_res = match decode_copy_data(&raw).map_err(pg_err) {
                Err(e) => Err(e),
                Ok(CopyDataMessage::PrimaryKeepalive(ka)) => (|| -> Result<Option<Option<CdcEvent>>, ConnectorError> {
                    self.cross_txn.flush_committed(&mut self.queued)?;
                    let before = self.queued.len();
                    flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                    self.flush_before_new_events(before)?;
                    self.last_server_ts_us = self.last_server_ts_us.max(ka.server_ts_us);
                    let mut idle_advance = false;
                    if self.is_idle_no_open_txns() && ka.wal_end > self.received_lsn.max(self.durable_flush_lsn) {
                        self.received_lsn = ka.wal_end;
                        self.last_committed_end_lsn = self.last_committed_end_lsn.max(ka.wal_end);
                        idle_advance = true;
                    }
                    if ka.reply_requested { self.send_status()?; }
                    if idle_advance {
                        self.queued.push_back(CdcEvent::Commit { xid: 0, cursor: OpaqueCursor::from_u64(self.received_lsn), commit_ts_ms: pg_ts_us_to_unix_us(ka.server_ts_us) / 1000 });
                    }
                    Ok(Some(self.queued.pop_front()))
                })(),
                Ok(CopyDataMessage::XLogData(xlog)) => (|| -> Result<Option<Option<CdcEvent>>, ConnectorError> {
                    let prev_max_lsn = self.received_lsn.max(self.durable_flush_lsn);
                    self.received_lsn = self.received_lsn.max(xlog.wal_start);
                    self.last_server_ts_us = self.last_server_ts_us.max(xlog.server_ts_us);
                    self.handle_xlog_payload(xlog.payload, xlog.wal_start, prev_max_lsn)?;
                    let now_ms = self.elapsed_ms();
                    let _ = self.cross_txn.flush_if_idle(now_ms, &mut self.queued)?;
                    Ok(self.queued.pop_front().map(Some))
                })(),
            };
            self.copy_buf = raw;
            match step_res? {
                Some(ev_opt) => return Ok(ev_opt),
                None => continue,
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
        if !schema_supports_binary_wal(&spec.schema) {
            self.force_text_mode = true;
            if self.binary_active { self.downgrade_to_text_mode(true)?; }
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
            e.clear_pending_schema();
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
        // UPDATE on uncached row (a=999, b=1, body=UnchangedToast, extra=1) MUST NOT leak SECRET_A1;
        // under R-P0-1 it emits partial-column UpdateAfter with body=NULL and changed_cols_mask[2]==false!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"999"), TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"1")],
        }, 22, 21).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let partial_upd = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("expected partial UpdateAfter Data event");
        assert!(partial_upd.batch.payload.column(2).is_null(0), "uncached body must be NULL (no SECRET_A1 leak)");
        assert_eq!(partial_upd.changed_cols_mask.as_deref(), Some(&[true, true, false, true][..]));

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

        // UPDATE t SET a=1 WHERE b=99 (body=UnchangedToast) MUST NOT leak SECRET_A1;
        // emits partial-column UpdateAfter with body=NULL and changed_cols_mask[2]==false!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"99"), TupleField::UnchangedToast],
        }, 22, 21).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let partial_b = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("expected partial UpdateAfter");
        assert!(partial_b.batch.payload.column(2).is_null(0), "body must be NULL (no SECRET_A1 leak)");
        assert_eq!(partial_b.changed_cols_mask.as_deref(), Some(&[true, true, false][..]));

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
            // Conn 1: Accept START_REPLICATION ... binary 'true' -> send CopyBothResponse ('W') + Keepalive ('k')
            let mut hdr = [0u8; 5];
            s_repl.read_exact(&mut hdr).unwrap();
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut q = vec![0u8; len - 4];
            s_repl.read_exact(&mut q).unwrap();
            assert!(std::str::from_utf8(&q).unwrap().contains("binary 'true'"));
            write_pg_frame(&mut s_repl, b'W', &[0, 0, 0]);
            let ka = encode_primary_keepalive(&PrimaryKeepalive { wal_end: 0x10, server_ts_us: 100, reply_requested: false });
            write_pg_frame(&mut s_repl, b'd', &ka);
            // Wait for client's in-stream downgrade to close Conn 1 (CopyDone + Terminate + EOF)
            let mut drain = [0u8; 64];
            while s_repl.read(&mut drain).unwrap_or(0) > 0 {}
            drop(s_repl);

            // Conn 2: Accept downgraded text-mode START_REPLICATION (MUST NOT include binary 'true'!)
            let mut s_repl2 = accept_pg_conn(&listener);
            drop(listener);
            let mut hdr2 = [0u8; 5];
            s_repl2.read_exact(&mut hdr2).unwrap();
            let len2 = i32::from_be_bytes([hdr2[1], hdr2[2], hdr2[3], hdr2[4]]) as usize;
            let mut q2 = vec![0u8; len2 - 4];
            s_repl2.read_exact(&mut q2).unwrap();
            let q2_s = std::str::from_utf8(&q2).unwrap();
            assert!(!q2_s.contains("binary 'true'"), "downgraded reconnect must use text mode: {q2_s}");
            write_pg_frame(&mut s_repl2, b'W', &[0, 0, 0]);
            let mut drain2 = [0u8; 1];
            let _ = s_repl2.read(&mut drain2);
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

        // 2) Mid-stream ADD COLUMN ip INET(869) while binary_active==true MUST downgrade in-place to sticky text mode!
        let rel_inet = PgRelation {
            rel_id: 200, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 26, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 3802, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_inet.clone()), 30, 24).unwrap();
        assert!(!stream.binary_active, "mid-stream INET Relation must downgrade binary_active to false in-place");
        assert!(stream.force_text_mode, "downgrade must set sticky force_text_mode=true");

        // 3) Subsequent register_table_schema(INT4[]) & text-mode Relation(INET) succeed cleanly with zero error!
        let arr_spec = TableSpec::new(
            TableId::new("public", "tagged"),
            std::sync::Arc::new(arrow_schema::Schema::new(vec![
                pg_col_to_arrow_field("id", 20, -1, false),
                pg_col_to_arrow_field("tags", 1007, -1, true),
            ])),
            vec!["id".into()],
        );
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

    #[test]
    fn columnar_wal_toast_remap_preserves_varchar_widening_and_rejects_incompatible_type() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("");
                if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["500", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "23", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
        });

        let rel_v1 = PgRelation {
            rel_id: 500, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "flag".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 1043, atttypmod: 10_004 }, // VARCHAR(10000)
            ],
        };
        let spec_v1 = TableSpec::new(TableId::new("public", "docs"), rel_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20)).unwrap();

        let big_body = "B".repeat(5000);
        // Commit row id=1 with 5000B body (cached in toast_cache)
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v1.clone()), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 500, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"0"), TupleField::Text(big_body.as_bytes())],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 20, end_lsn: 22, commit_ts_us: 100 }, 22, 12).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        stream.queued.clear();

        // 1) Widen VARCHAR(10000) -> VARCHAR(20000) -> UPDATE flag=1 with UnchangedToast MUST preserve 5000B body!
        let mut rel_v2 = rel_v1.clone();
        rel_v2.columns[2].atttypmod = 20_004;
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 200, xid: 2 }, 30, 22).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2.clone()), 31, 30).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 500, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"1"), TupleField::UnchangedToast],
        }, 32, 31).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 40, end_lsn: 42, commit_ts_us: 200 }, 42, 32).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let body2 = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string()),
            _ => None,
        }).expect("expected UpdateAfter Data batch after VARCHAR(10000)->VARCHAR(20000)");
        assert_eq!(body2, big_body);
        stream.queued.clear();

        // 2) Widen VARCHAR(20000) -> TEXT(25) -> UPDATE flag=2 with UnchangedToast MUST preserve 5000B body!
        let mut rel_v3 = rel_v2;
        rel_v3.columns[2].type_oid = 25;
        rel_v3.columns[2].atttypmod = -1;
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 60, commit_ts_us: 300, xid: 3 }, 50, 42).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v3.clone()), 51, 50).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 500, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"2"), TupleField::UnchangedToast],
        }, 52, 51).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 60, end_lsn: 62, commit_ts_us: 300 }, 62, 52).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let body3 = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string()),
            _ => None,
        }).expect("expected UpdateAfter Data batch after VARCHAR->TEXT");
        assert_eq!(body3, big_body);
        stream.queued.clear();

        // 3) Incompatible remap TEXT(25) -> JSONB(3802) -> UnchangedToast MUST NOT leak stale TEXT bytes;
        //    emits partial-column UpdateAfter with body=NULL and changed_cols_mask[2]==false!
        let mut rel_v4 = rel_v3;
        rel_v4.columns[2].type_oid = 3802;
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 80, commit_ts_us: 400, xid: 4 }, 70, 62).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v4), 71, 70).unwrap();
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 500, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"3"), TupleField::UnchangedToast],
        }, 72, 71).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let partial_v4 = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("expected partial UpdateAfter on incompatible remap");
        assert!(partial_v4.batch.payload.column(2).is_null(0), "incompatible remap must emit NULL, not stale TEXT bytes");
        assert_eq!(partial_v4.changed_cols_mask.as_deref(), Some(&[true, true, false][..]));

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn pgoutput_v2_pending_schema_survives_abort_subabort_and_concurrent_commit_ahead_of_streamed_txn() {
        use std::sync::Arc;
        use deltaring_connector::{TableControlEvent, TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("");
                if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["600", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "23", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
        });

        let rel_v1 = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 }],
        };
        let rel_v2 = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "note".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let tid = TableId::new("public", "orders");
        let spec_v1 = TableSpec::new(tid.clone(), rel_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20)).unwrap();

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(1)));
        voq.register_table(tid.clone(), None);

        let drain_into_voq = |s: &mut PgMultiplexedCdcStream, v: &mut VoqCoordinator| -> Vec<CdcEvent> {
            let evs: Vec<CdcEvent> = s.queued.drain(..).collect();
            for ev in &evs { v.ingest_event(ev.clone()).unwrap(); }
            evs
        };

        // (A) Streamed tx1 sees Relation(v2) + Insert(v2) and ABORTS -> next committed tx2 (even WITHOUT re-sent Relation!) MUST emit SchemaChanged(v2) before Data(v2)!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 10, first_segment: true }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_v2.clone()), 11, 10).unwrap();
        stream.handle_pgoutput(Some(10), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"aborted")] }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 13, 12).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 10, subxid: 10 }, 14, 13).unwrap();
        let evs_a = drain_into_voq(&mut stream, &mut voq);
        assert!(evs_a.iter().any(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(10), .. })));
        assert!(voq.pop_next_segment(&tid).is_none(), "aborted tx1 must not emit downstream");

        // (A2) Streamed tx15 opens subxid=16, emits Relation(v2)+Insert(v2), rolls back ONLY subxid=16 via SubAbort,
        //      then inserts at top-level tx15 -> MUST re-emit SchemaChanged(v2) before top-level Data(v2)!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 15, first_segment: true }, 15, 14).unwrap();
        stream.handle_pgoutput(Some(16), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"11"), TupleField::Text(b"sub_aborted")] }, 16, 15).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 17, 16).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 15, subxid: 16 }, 18, 17).unwrap();
        let evs_a2 = drain_into_voq(&mut stream, &mut voq);
        assert!(evs_a2.iter().any(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(15), .. })));
        assert!(evs_a2.iter().any(|e| matches!(e, CdcEvent::SubAbort { xid: 15, subxid: 16 })));
        // After SubAbort(15, 16), top-level insert in tx15 MUST re-emit SchemaChanged(v2) before Data(v2)!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 15, first_segment: false }, 18, 18).unwrap();
        stream.handle_pgoutput(Some(15), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"12"), TupleField::Text(b"top_after_subabort")] }, 19, 18).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 19, 19).unwrap();
        let evs_a2_top = drain_into_voq(&mut stream, &mut voq);
        let sc15 = evs_a2_top.iter().position(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(15), .. })).expect("top-level tx15 after SubAbort must re-emit SchemaChanged(v2)");
        let d15 = evs_a2_top.iter().position(|e| matches!(e, CdcEvent::Data { xid: Some(15), .. })).expect("top-level tx15 Data");
        assert!(sc15 < d15);
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 15, subxid: 15 }, 19, 19).unwrap();
        let _ = drain_into_voq(&mut stream, &mut voq);

        // (B) Streamed tx2 opens, touches v2 (no new Relation frame!), pauses at StreamStop while concurrent regular tx3 commits v2 ahead of tx2!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 20, first_segment: true }, 20, 14).unwrap();
        stream.handle_pgoutput(Some(20), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"from_tx2")] }, 21, 20).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 22, 21).unwrap();
        let evs_b1 = drain_into_voq(&mut stream, &mut voq);
        let sc20_idx = evs_b1.iter().position(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(20), new_spec, .. } if new_spec.schema.fields().len() == 2)).expect("tx2 must emit SchemaChanged(v2)");
        let data20_idx = evs_b1.iter().position(|e| matches!(e, CdcEvent::Data { xid: Some(20), .. })).expect("tx2 must emit Data(v2)");
        assert!(sc20_idx < data20_idx, "tx2 SchemaChanged must precede Data");
        assert!(voq.pop_next_segment(&tid).is_none(), "uncommitted tx2 stays staged");

        // Concurrent regular tx3 commits ahead of tx2 (also WITHOUT a Relation frame!)
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 30, commit_ts_us: 300, xid: 30 }, 25, 22).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"3"), TupleField::Text(b"from_tx3")] }, 26, 25).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 30, end_lsn: 32, commit_ts_us: 300 }, 32, 26).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let evs_b2 = drain_into_voq(&mut stream, &mut voq);
        let sc30_idx = evs_b2.iter().position(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(30), new_spec, .. } if new_spec.schema.fields().len() == 2)).expect("tx3 must emit SchemaChanged(v2) before Data(v2)");
        let data30_idx = evs_b2.iter().position(|e| matches!(e, CdcEvent::Data { xid: Some(30), .. })).expect("tx3 must emit Data(v2)");
        assert!(sc30_idx < data30_idx, "tx3 SchemaChanged must precede Data");

        // Downstream VOQ MUST receive Control(SchemaChanged(v2)) BEFORE Data(v2)!
        assert!(matches!(voq.pop_next_segment(&tid), Some(TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, .. })) if new_spec.schema.fields().len() == 2));
        assert!(matches!(voq.pop_next_segment(&tid), Some(TableVoqSegment::Data(_))));

        // After tx3 committed v2, subsequent tx4 MUST NOT emit duplicate SchemaChanged!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 400, xid: 40 }, 35, 32).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"4"), TupleField::Text(b"from_tx4")] }, 36, 35).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 40, end_lsn: 42, commit_ts_us: 400 }, 42, 36).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let evs_c = drain_into_voq(&mut stream, &mut voq);
        assert!(!evs_c.iter().any(|e| matches!(e, CdcEvent::SchemaChanged { .. })), "confirmed v2 must not emit redundant SchemaChanged");

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn sighup_register_table_schema_hot_add_inet_and_int4_array_downgrades_in_place() {
        use crate::pg_wal::pg_types::pg_col_to_arrow_field;
        use crate::pg_wal::pgoutput::encode_pgoutput;
        use crate::pg_wal::wire::{encode_primary_keepalive, encode_xlog_data, PrimaryKeepalive, XLogData};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let rel_tagged = PgRelation {
            rel_id: 701, namespace: "public".into(), name: "tagged".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
                PgColumn { flags: 0, name: "tags".into(), type_oid: 1007, atttypmod: -1 },
            ],
        };
        let rel_tagged_srv = rel_tagged.clone();

        let srv = thread::spawn(move || {
            let mut s_repl1 = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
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

            // Conn 1: starts in binary mode, advances idle received_lsn to 0/25 via keepalive
            let mut hdr = [0u8; 5];
            s_repl1.read_exact(&mut hdr).unwrap();
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut q = vec![0u8; len - 4];
            s_repl1.read_exact(&mut q).unwrap();
            assert!(std::str::from_utf8(&q).unwrap().contains("binary 'true'"));
            write_pg_frame(&mut s_repl1, b'W', &[0, 0, 0]);
            let ka = encode_primary_keepalive(&PrimaryKeepalive { wal_end: 0x25, server_ts_us: 100, reply_requested: false });
            write_pg_frame(&mut s_repl1, b'd', &ka);
            // Wait for client's in-place downgrade to close Conn 1
            let mut buf = [0u8; 64];
            while s_repl1.read(&mut buf).unwrap_or(0) > 0 {}
            drop(s_repl1);

            // Conn 2: MUST reconnect from idle received_lsn 0/25 WITHOUT binary 'true' and stream text INET/INT4[]!
            let mut s_repl2 = accept_pg_conn(&listener);
            drop(listener);
            let mut hdr2 = [0u8; 5];
            s_repl2.read_exact(&mut hdr2).unwrap();
            let len2 = i32::from_be_bytes([hdr2[1], hdr2[2], hdr2[3], hdr2[4]]) as usize;
            let mut q2 = vec![0u8; len2 - 4];
            s_repl2.read_exact(&mut q2).unwrap();
            let q2_s = std::str::from_utf8(&q2).unwrap();
            assert!(!q2_s.contains("binary 'true'"), "hot-add downgrade must request text mode: {q2_s}");
            assert!(q2_s.contains("LOGICAL 0/25"), "idle SIGHUP downgrade must resume from received_lsn 0/25: {q2_s}");
            write_pg_frame(&mut s_repl2, b'W', &[0, 0, 0]);

            let send_wal = |s: &mut TcpStream, lsn: u64, msg: &PgOutputMessage<'_>| {
                let p = encode_pgoutput(msg);
                let xd = encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + 1, server_ts_us: 200, payload: &p });
                write_pg_frame(s, b'd', &xd);
            };
            send_wal(&mut s_repl2, 0x30, &PgOutputMessage::Begin { final_lsn: 0x34, commit_ts_us: 200, xid: 7 });
            send_wal(&mut s_repl2, 0x31, &PgOutputMessage::Relation(rel_tagged_srv));
            send_wal(&mut s_repl2, 0x32, &PgOutputMessage::Insert {
                rel_id: 701,
                tuple: vec![TupleField::Text(b"99"), TupleField::Text(b"10.20.30.40"), TupleField::Text(b"{1,2,3}")],
            });
            send_wal(&mut s_repl2, 0x34, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x34, end_lsn: 0x36, commit_ts_us: 200 });
            let mut drain = [0u8; 1];
            let _ = s_repl2.read(&mut drain);
            h_meta.join().unwrap();
        });

        let base_spec = TableSpec::new(
            TableId::new("public", "base"),
            std::sync::Arc::new(arrow_schema::Schema::new(vec![
                pg_col_to_arrow_field("id", 20, -1, false),
                pg_col_to_arrow_field("v", 25, -1, true),
            ])),
            vec!["id".into()],
        );
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[base_spec], None, Duration::from_millis(20)).unwrap();
        // Receive initial keepalive advancing idle received_lsn to 0/25 with binary_active == true
        let _ = stream.next_event().unwrap();
        assert!(stream.binary_active);
        assert_eq!(stream.received_lsn, 0x25);

        // SIGHUP hot-add of table with INET(869) + INT4[](1007): MUST downgrade in-place and return Ok(())!
        let tagged_spec = TableSpec::new(TableId::new("public", "tagged"), rel_tagged.to_arrow_schema().unwrap(), vec!["id".into()]);
        stream.register_table_schema(&tagged_spec).unwrap();
        assert!(!stream.binary_active);
        assert!(stream.force_text_mode);

        // Read decoded text-mode row for hot-added table (0 DLQ, exact text values!)
        let mut got_row = false;
        for _ in 0..8 {
            if let Some(CdcEvent::Data { table, batch, .. }) = stream.next_event().unwrap() {
                if table == TableId::new("public", "tagged") {
                    assert_eq!(batch.batch.dlq_count(), 0);
                    assert_eq!(batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 99);
                    assert_eq!(batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "10.20.30.40");
                    assert_eq!(batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "{1,2,3}");
                    got_row = true;
                    break;
                }
            }
        }
        assert!(got_row, "must decode text-mode INET + INT4[] row cleanly after SIGHUP hot-add downgrade");
        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn transient_wal_history_add_and_drop_inet_column_downgrades_sticky_without_livelock() {
        use crate::pg_wal::pgoutput::encode_pgoutput;
        use crate::pg_wal::wire::{encode_xlog_data, XLogData};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let rel_v1 = PgRelation {
            rel_id: 800, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_with_inet = PgRelation {
            rel_id: 800, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
            ],
        };
        let rel_v1_srv = rel_v1.clone();
        let rel_inet_srv = rel_with_inet.clone();

        let srv = thread::spawn(move || {
            let mut s_repl1 = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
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
                } else if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["800", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "20", "-1", "t"], &["v", "25", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            });

            let send_wal = |s: &mut TcpStream, lsn: u64, msg: &PgOutputMessage<'_>| {
                let p = encode_pgoutput(msg);
                let xd = encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + 1, server_ts_us: 200, payload: &p });
                write_pg_frame(s, b'd', &xd);
            };

            // Conn 1 (binary 'true'): sends Tx1 Begin + Relation(docs with ip INET) -> triggers in-stream text downgrade!
            let mut hdr = [0u8; 5];
            s_repl1.read_exact(&mut hdr).unwrap();
            let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut q = vec![0u8; len - 4];
            s_repl1.read_exact(&mut q).unwrap();
            assert!(std::str::from_utf8(&q).unwrap().contains("binary 'true'"));
            write_pg_frame(&mut s_repl1, b'W', &[0, 0, 0]);
            send_wal(&mut s_repl1, 0x20, &PgOutputMessage::Begin { final_lsn: 0x24, commit_ts_us: 200, xid: 1 });
            send_wal(&mut s_repl1, 0x21, &PgOutputMessage::Relation(rel_inet_srv.clone()));
            let mut buf = [0u8; 64];
            while s_repl1.read(&mut buf).unwrap_or(0) > 0 {}
            drop(s_repl1);

            // Conn 2 (MUST NOT use binary 'true'; MUST replay from durable_flush_lsn 0/10): replays Tx1 (with INET) + Tx2 (DROP ip)!
            let mut s_repl2 = accept_pg_conn(&listener);
            drop(listener);
            let mut hdr2 = [0u8; 5];
            s_repl2.read_exact(&mut hdr2).unwrap();
            let len2 = i32::from_be_bytes([hdr2[1], hdr2[2], hdr2[3], hdr2[4]]) as usize;
            let mut q2 = vec![0u8; len2 - 4];
            s_repl2.read_exact(&mut q2).unwrap();
            let q2_s = std::str::from_utf8(&q2).unwrap();
            assert!(!q2_s.contains("binary 'true'"), "reconnected stream must stay in sticky text mode: {q2_s}");
            assert!(q2_s.contains("LOGICAL 0/10"), "in-flight Relation downgrade must replay from durable_flush_lsn 0/10: {q2_s}");
            write_pg_frame(&mut s_repl2, b'W', &[0, 0, 0]);

            // Tx1: ADD COLUMN ip INET; INSERT (1, 'with_ip', '10.20.30.40')
            send_wal(&mut s_repl2, 0x20, &PgOutputMessage::Begin { final_lsn: 0x24, commit_ts_us: 200, xid: 1 });
            send_wal(&mut s_repl2, 0x21, &PgOutputMessage::Relation(rel_inet_srv));
            send_wal(&mut s_repl2, 0x22, &PgOutputMessage::Insert {
                rel_id: 800, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"with_ip"), TupleField::Text(b"10.20.30.40")],
            });
            send_wal(&mut s_repl2, 0x24, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x24, end_lsn: 0x26, commit_ts_us: 200 });
            // Tx2: DROP COLUMN ip; INSERT (2, 'dropped_ip')
            send_wal(&mut s_repl2, 0x30, &PgOutputMessage::Begin { final_lsn: 0x34, commit_ts_us: 300, xid: 2 });
            send_wal(&mut s_repl2, 0x31, &PgOutputMessage::Relation(rel_v1_srv));
            send_wal(&mut s_repl2, 0x32, &PgOutputMessage::Insert {
                rel_id: 800, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"dropped_ip")],
            });
            send_wal(&mut s_repl2, 0x34, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x34, end_lsn: 0x36, commit_ts_us: 300 });
            let mut drain = [0u8; 1];
            let _ = s_repl2.read(&mut drain);
            h_meta.join().unwrap();
        });

        let spec_v1 = TableSpec::new(TableId::new("public", "docs"), rel_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], Some(&OpaqueCursor::from_u64(0x10)), Duration::from_millis(20)).unwrap();

        let mut saw_abort = false;
        let mut seen_tx1_ip: Option<String> = None;
        let mut seen_tx2_val: Option<String> = None;
        for _ in 0..20 {
            if let Some(ev) = stream.next_event().unwrap() {
                match ev {
                    CdcEvent::Abort { xid: 1 } => saw_abort = true,
                    CdcEvent::Data { batch, .. } => {
                        assert_eq!(batch.batch.dlq_count(), 0);
                        if batch.batch.payload.num_columns() == 3 {
                            seen_tx1_ip = Some(batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string());
                        } else if batch.batch.payload.num_columns() == 2 {
                            seen_tx2_val = Some(batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string());
                        }
                    }
                    _ => {}
                }
                if saw_abort && seen_tx1_ip.is_some() && seen_tx2_val.is_some() { break; }
            }
        }
        assert!(saw_abort, "downgrade must emit Abort for in-flight Tx1 before text replay");
        assert_eq!(seen_tx1_ip.as_deref(), Some("10.20.30.40"));
        assert_eq!(seen_tx2_val.as_deref(), Some("dropped_ip"));
        assert!(!stream.binary_active && stream.force_text_mode);

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn downgrade_to_text_mode_resumes_from_last_committed_end_lsn_without_duplicate_tx1_and_survives_transient_reconnect_failure() {
        use std::sync::Arc;
        use deltaring_connector::{TableControlEvent, TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;
        use crate::pg_wal::pgoutput::encode_pgoutput;
        use crate::pg_wal::wire::{encode_xlog_data, XLogData};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let rel_orders = PgRelation {
            rel_id: 901, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "amount".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        let rel_docs_v1 = PgRelation {
            rel_id: 902, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_docs_inet = PgRelation {
            rel_id: 902, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
            ],
        };
        let rel_orders_srv = rel_orders.clone();
        let rel_docs_inet_srv = rel_docs_inet.clone();

        let srv = thread::spawn(move || {
            let mut s_repl1 = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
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
                } else if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["902", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(
                        &mut s_meta,
                        &["attname", "atttypid", "atttypmod", "attnotnull"],
                        &[&["id", "20", "-1", "t"], &["v", "25", "-1", "t"], &["ip", "869", "-1", "f"]],
                    );
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            });

            let read_query = |s: &mut TcpStream| -> String {
                let mut hdr = [0u8; 5];
                s.read_exact(&mut hdr).unwrap();
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut q = vec![0u8; len - 4];
                s.read_exact(&mut q).unwrap();
                std::str::from_utf8(&q).unwrap().to_string()
            };
            let send_wal = |s: &mut TcpStream, lsn: u64, msg: &PgOutputMessage<'_>| {
                let p = encode_pgoutput(msg);
                let xd = encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + 1, server_ts_us: 200, payload: &p });
                write_pg_frame(s, b'd', &xd);
            };

            // Conn 1 (binary 'true' at 0/10): Tx1 commits into cross_txn (end_lsn=0x18), Tx2 triggers downgrade!
            let q1 = read_query(&mut s_repl1);
            assert!(q1.contains("binary 'true'") && q1.contains("LOGICAL 0/10"), "unexpected q1: {q1}");
            write_pg_frame(&mut s_repl1, b'W', &[0, 0, 0]);
            let id1 = 1i64.to_be_bytes();
            let amt1 = 100i32.to_be_bytes();
            send_wal(&mut s_repl1, 0x14, &PgOutputMessage::Begin { final_lsn: 0x18, commit_ts_us: 100, xid: 1 });
            send_wal(&mut s_repl1, 0x15, &PgOutputMessage::Relation(rel_orders_srv));
            send_wal(&mut s_repl1, 0x16, &PgOutputMessage::Insert {
                rel_id: 901, tuple: vec![TupleField::Binary(&id1), TupleField::Binary(&amt1)],
            });
            send_wal(&mut s_repl1, 0x18, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x17, end_lsn: 0x18, commit_ts_us: 100 });
            send_wal(&mut s_repl1, 0x20, &PgOutputMessage::Begin { final_lsn: 0x24, commit_ts_us: 200, xid: 2 });
            send_wal(&mut s_repl1, 0x21, &PgOutputMessage::Relation(rel_docs_inet_srv.clone()));
            let mut buf = [0u8; 64];
            while s_repl1.read(&mut buf).unwrap_or(0) > 0 {}
            drop(s_repl1);

            // Conns 2..=7: simulate transient 55006 slot-active rejection exhausting reconnect_repl_and_start's 6 attempts!
            let mut err_55006 = Vec::new();
            err_55006.extend_from_slice(b"SERROR\0C55006\0Mreplication slot \"dr_slot\" is active for PID 999\0\0");
            for attempt in 0..6 {
                let mut s_fail = accept_pg_conn(&listener);
                let qf = read_query(&mut s_fail);
                assert!(!qf.contains("binary 'true'"), "attempt {attempt} must request text mode: {qf}");
                assert!(qf.contains("LOGICAL 0/18"), "attempt {attempt} must resume at last_committed_end_lsn 0/18, got: {qf}");
                write_pg_frame(&mut s_fail, b'E', &err_55006);
                write_pg_frame(&mut s_fail, b'Z', b"I");
                while s_fail.read(&mut buf).unwrap_or(0) > 0 {}
            }

            // Conn 8: subsequent retry via start_replication_if_needed() MUST still resume at 0/18 (NEVER rewind to 0/10!)
            let mut s_repl_ok = accept_pg_conn(&listener);
            drop(listener);
            let q_ok = read_query(&mut s_repl_ok);
            assert!(!q_ok.contains("binary 'true'"), "retry must stay in text mode: {q_ok}");
            assert!(q_ok.contains("LOGICAL 0/18"), "retry after transient 55006 must NOT rewind below 0/18: {q_ok}");
            write_pg_frame(&mut s_repl_ok, b'W', &[0, 0, 0]);

            // PG skips Tx1 (commit_lsn < 0x18 <= start_lsn 0/18) and replays only Tx2 in text mode + StreamCommit(3, 0x30)
            send_wal(&mut s_repl_ok, 0x20, &PgOutputMessage::Begin { final_lsn: 0x24, commit_ts_us: 200, xid: 2 });
            send_wal(&mut s_repl_ok, 0x21, &PgOutputMessage::Relation(rel_docs_inet_srv));
            send_wal(&mut s_repl_ok, 0x22, &PgOutputMessage::Insert {
                rel_id: 902, tuple: vec![TupleField::Text(b"10"), TupleField::Text(b"hello"), TupleField::Text(b"10.0.0.1")],
            });
            send_wal(&mut s_repl_ok, 0x24, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x24, end_lsn: 0x26, commit_ts_us: 200 });
            send_wal(&mut s_repl_ok, 0x28, &PgOutputMessage::StreamStart { xid: 3, first_segment: true });
            send_wal(&mut s_repl_ok, 0x29, &PgOutputMessage::StreamStop);
            send_wal(&mut s_repl_ok, 0x30, &PgOutputMessage::StreamCommit { flags: 0, xid: 3, commit_lsn: 0x2F, end_lsn: 0x30, commit_ts_us: 300 });
            let mut drain = [0u8; 1];
            let _ = s_repl_ok.read(&mut drain);
            h_meta.join().unwrap();
        });

        let tid_orders = TableId::new("public", "orders");
        let tid_docs = TableId::new("public", "docs");
        let spec_orders = TableSpec::new(tid_orders.clone(), rel_orders.to_arrow_schema().unwrap(), vec!["id".into()]);
        let spec_docs = TableSpec::new(tid_docs.clone(), rel_docs_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_orders, spec_docs],
            Some(&OpaqueCursor::from_u64(0x10)), Duration::from_millis(20),
        ).unwrap();

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(0x10)));
        voq.register_table(tid_orders.clone(), None);
        voq.register_table(tid_docs.clone(), None);

        // Drive ingest round WITHOUT calling ack_cursor() (durable_flush_lsn remains 0x10!)
        let mut saw_transient_err = false;
        for _ in 0..32 {
            match stream.next_event() {
                Ok(Some(ev)) => {
                    voq.ingest_event(ev).unwrap();
                    if stream.last_committed_end_lsn >= 0x30 && stream.queued.is_empty() { break; }
                }
                Ok(None) => {
                    if stream.last_committed_end_lsn >= 0x30 && stream.queued.is_empty() { break; }
                }
                Err(ConnectorError::Transport(_)) if !saw_transient_err => {
                    saw_transient_err = true;
                    assert_eq!(stream.start_lsn, 0x18, "start_lsn must advance to resume_lsn BEFORE reconnect_repl_and_start");
                    assert_eq!(stream.last_committed_end_lsn, 0x18);
                    assert_eq!(stream.durable_flush_lsn, 0x10, "durable_flush_lsn was never acked");
                    assert!(stream.force_text_mode && !stream.binary_active && !stream.started);
                }
                Err(e) => panic!("unexpected error: {e:?}"),
            }
        }
        assert!(saw_transient_err, "test must exercise transient 55006 reconnect failure + retry");
        assert_eq!(stream.last_committed_end_lsn, 0x30, "StreamCommit must advance last_committed_end_lsn");

        // Verify orders received Tx1 EXACTLY ONCE (zero duplicate delivery!)
        let mut order_rows = Vec::new();
        while let Some(seg) = voq.pop_next_segment(&tid_orders) {
            if let TableVoqSegment::Data(items) = seg {
                for (_, cb) in items {
                    let ids = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let amts = cb.batch.payload.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                    for r in 0..cb.batch.num_rows() { order_rows.push((ids.value(r), amts.value(r))); }
                }
            }
        }
        assert_eq!(order_rows, vec![(1, 100)], "committed Tx1 must be delivered exactly once across text downgrade");

        // Verify docs received SchemaChanged(3 cols) followed by Tx2 text-mode row cleanly
        assert!(matches!(
            voq.pop_next_segment(&tid_docs),
            Some(TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, .. })) if new_spec.schema.fields().len() == 3
        ));
        let Some(TableVoqSegment::Data(doc_items)) = voq.pop_next_segment(&tid_docs) else { panic!("expected docs Data"); };
        assert_eq!(doc_items.len(), 1);
        assert_eq!(doc_items[0].1.batch.dlq_count(), 0);
        assert_eq!(doc_items[0].1.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
        assert_eq!(doc_items[0].1.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hello");
        assert_eq!(doc_items[0].1.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "10.0.0.1");
        assert!(voq.pop_next_segment(&tid_docs).is_none());

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn pgoutput_v2_relation_switches_stream_subxid_preventing_savepoint_ddl_leak_and_segment_desync() {
        use std::sync::Arc;
        use deltaring_connector::{TableControlEvent, TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("");
                if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["600", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "23", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
        });

        let rel_v1 = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 }],
        };
        let rel_v2 = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "ghost".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_v3 = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "orders".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "ghost".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "real_col".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let tid = TableId::new("public", "orders");
        let spec_v1 = TableSpec::new(tid.clone(), rel_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[spec_v1], None, Duration::from_millis(20)).unwrap();

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(1)));
        voq.register_table(tid.clone(), None);

        let drain_into_voq = |s: &mut PgMultiplexedCdcStream, v: &mut VoqCoordinator| -> Vec<CdcEvent> {
            let evs: Vec<CdcEvent> = s.queued.drain(..).collect();
            for ev in &evs { v.ingest_event(ev.clone()).unwrap(); }
            evs
        };

        // Part 1: Rolled-back savepoint DDL leak.
        // Relation(v2) arrives with subxid=16 inside SAVEPOINT s1 -> SubBegin(15, 16) MUST precede SchemaChanged(v2)!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 15, first_segment: true }, 10, 0).unwrap();
        stream.handle_pgoutput(Some(16), PgOutputMessage::Relation(rel_v2.clone()), 11, 10).unwrap();
        stream.handle_pgoutput(Some(16), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"rolled_back")] }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 13, 12).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 15, subxid: 16 }, 14, 13).unwrap();
        let evs_sp = drain_into_voq(&mut stream, &mut voq);
        let sub_pos = evs_sp.iter().position(|e| matches!(e, CdcEvent::SubBegin { xid: 15, subxid: 16 })).expect("Relation(subxid=16) must emit SubBegin(15, 16)");
        let sc_pos = evs_sp.iter().position(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(15), .. })).expect("Relation(v2) must emit SchemaChanged");
        assert!(sub_pos < sc_pos, "SubBegin(15, 16) must precede SchemaChanged so SubAbort discards rolled-back savepoint DDL");
        let key = ("public".to_string(), "orders".to_string());
        assert!(!stream.tables.get(&key).unwrap().pending_schema_emitted.contains_key(&15), "StreamAbort(15, 16) must clear subxid-scoped pending_schema_emitted[15]");

        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 15, commit_lsn: 15, end_lsn: 16, commit_ts_us: 100 }, 16, 14).unwrap();
        let _ = drain_into_voq(&mut stream, &mut voq);
        assert!(voq.pop_next_segment(&tid).is_none(), "rolled-back savepoint DDL MUST NOT leak when top-level tx 15 commits");

        // Part 2: Cross-segment StreamStop desync.
        // Segment 1 ends inside subxid=26 (VoqCoordinator.active_subxid == Some(26));
        // Segment 2 starts with top-level Relation(v3, subxid=Some(25)) -> MUST emit SubBegin(25, 25) BEFORE SchemaChanged(v3)
        // so aborting subxid=26 does NOT discard top-level SchemaChanged(v3)!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 25, first_segment: true }, 20, 16).unwrap();
        stream.handle_pgoutput(Some(26), PgOutputMessage::Insert { rel_id: 600, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"sub26_aborted")] }, 21, 20).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 22, 21).unwrap();
        let _ = drain_into_voq(&mut stream, &mut voq);

        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 25, first_segment: false }, 23, 22).unwrap();
        stream.handle_pgoutput(Some(25), PgOutputMessage::Relation(rel_v3), 24, 23).unwrap();
        stream.handle_pgoutput(Some(25), PgOutputMessage::Insert {
            rel_id: 600, tuple: vec![TupleField::Text(b"3"), TupleField::Text(b"kept"), TupleField::Text(b"top_ok")],
        }, 25, 24).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 26, 25).unwrap();
        let evs_seg2 = drain_into_voq(&mut stream, &mut voq);
        let top_sub_pos = evs_seg2.iter().position(|e| matches!(e, CdcEvent::SubBegin { xid: 25, subxid: 25 })).expect("top-level Relation in seg2 must emit SubBegin(25, 25)");
        let sc3_pos = evs_seg2.iter().position(|e| matches!(e, CdcEvent::SchemaChanged { xid: Some(25), new_spec, .. } if new_spec.schema.fields().len() == 3)).expect("seg2 SchemaChanged(v3)");
        assert!(top_sub_pos < sc3_pos, "SubBegin(25, 25) must precede SchemaChanged(v3) across StreamStop");

        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 25, subxid: 26 }, 27, 26).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 25, commit_lsn: 28, end_lsn: 30, commit_ts_us: 200 }, 30, 27).unwrap();
        let _ = drain_into_voq(&mut stream, &mut voq);

        assert!(matches!(
            voq.pop_next_segment(&tid),
            Some(TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, .. })) if new_spec.schema.fields().len() == 3
        ), "top-level SchemaChanged(v3) must survive StreamAbort(25, 26)");
        let Some(TableVoqSegment::Data(items)) = voq.pop_next_segment(&tid) else { panic!("expected top-level Data(v3)"); };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].1.batch.payload.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 3);
        assert_eq!(items[0].1.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "top_ok");
        assert!(voq.pop_next_segment(&tid).is_none());

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn handle_relation_recomputes_staged_toast_bytes_preventing_budget_leak_on_drop_or_type_change() {
        use arrow_array::Array;
        use crate::pg_wal::toast_cache::{TxnStagedToast, DEFAULT_TOAST_CACHE_MAX_BYTES};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                let sql = std::str::from_utf8(&body).unwrap_or("");
                if sql.contains("FROM pg_catalog.pg_class c") {
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&["700", "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "23", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
        });

        let rel_with_extra_text = PgRelation {
            rel_id: 700, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_dropped_extra = PgRelation {
            rel_id: 700, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_extra_jsonb = PgRelation {
            rel_id: 700, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 3802, atttypmod: -1 },
            ],
        };

        let spec = TableSpec::new(TableId::new("public", "docs"), rel_with_extra_text.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(&cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20)).unwrap();
        let key = ("public".to_string(), "docs".to_string());
        let one_mb = "X".repeat(1_000_000);

        // Case A: Stage ~4 MiB in `extra TEXT`, then DDL drops `extra` before Tx1 commits!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_with_extra_text.clone()), 11, 10).unwrap();
        for i in 1..=4 {
            let id_s = i.to_string();
            stream.handle_pgoutput(None, PgOutputMessage::Insert {
                rel_id: 700, tuple: vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(b"ok"), TupleField::Text(one_mb.as_bytes())],
            }, 11 + i, 10 + i).unwrap();
        }
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes >= 4_000_000);
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_dropped_extra), 16, 15).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            let exact: usize = e.staged_toast.values().map(TxnStagedToast::approx_bytes).sum();
            assert_eq!(e.staged_toast_bytes, exact, "staged_toast_bytes must recompute immediately after column drop");
            assert!(e.staged_toast_bytes < 1024);
        }
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 19, end_lsn: 20, commit_ts_us: 100 }, 20, 16).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().staged_toast_bytes, 0, "no residual byte leak after Tx1 commit");

        // Case B: Stage ~4 MiB in `extra TEXT`, then DDL incompatibly alters `extra TEXT -> JSONB` (CachedCol::Unknown = 0 B)!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 200, xid: 2 }, 30, 20).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_with_extra_text), 31, 30).unwrap();
        for i in 11..=14 {
            let id_s = i.to_string();
            stream.handle_pgoutput(None, PgOutputMessage::Insert {
                rel_id: 700, tuple: vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(b"ok"), TupleField::Text(one_mb.as_bytes())],
            }, 21 + i, 20 + i).unwrap();
        }
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes >= 4_000_000);
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_extra_jsonb), 36, 35).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            let exact: usize = e.staged_toast.values().map(TxnStagedToast::approx_bytes).sum();
            assert_eq!(e.staged_toast_bytes, exact, "staged_toast_bytes must recompute immediately after incompatible type change");
            assert!(e.staged_toast_bytes < 1024);
        }
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 39, end_lsn: 40, commit_ts_us: 200 }, 40, 36).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().staged_toast_bytes, 0, "no residual byte leak after Tx2 commit");

        // Follow-up Tx3: Insert a 256 KiB TOASTable `body` (would overflow 4 MiB budget if Tx1/Tx2 leaked!) and UPDATE with UnchangedToast!
        let big_body = "B".repeat(256 * 1024);
        assert!(4_000_000 + big_body.len() > DEFAULT_TOAST_CACHE_MAX_BYTES);
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 50, commit_ts_us: 300, xid: 3 }, 45, 40).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 700, tuple: vec![TupleField::Text(b"99"), TupleField::Text(big_body.as_bytes()), TupleField::Text(br#"{"v":1}"#)],
        }, 46, 45).unwrap();
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes >= big_body.len(), "Tx3 must not be blocked by leaked staged_toast_bytes");
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 700, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"99"), TupleField::UnchangedToast, TupleField::Text(br#"{"v":2}"#)],
        }, 47, 46).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 49, end_lsn: 50, commit_ts_us: 300 }, 50, 47).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();

        let bodies: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let col = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..col.len()).map(|r| col.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(bodies, vec![big_body.clone(), big_body], "UnchangedToast must resolve cleanly after prior DDL remaps");

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn downgrade_to_text_mode_preserves_active_rel_remapping_toast_cache_and_clears_when_active_rel_none() {
        use std::sync::Arc;
        use deltaring_connector::{TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;
        use crate::pg_wal::pgoutput::encode_pgoutput;
        use crate::pg_wal::wire::{encode_xlog_data, XLogData};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let rel_docs_v1 = PgRelation {
            rel_id: 950, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "a".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_docs_v2 = PgRelation {
            rel_id: 950, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
            ],
        };
        let rel_notes_v1 = PgRelation {
            rel_id: 951, namespace: "public".into(), name: "notes".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "x".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "y".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let rel_notes_v2 = PgRelation {
            rel_id: 951, namespace: "public".into(), name: "notes".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "y".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let val_a = "A".repeat(200);
        let val_b = "B".repeat(200);
        let val_x = "X".repeat(200);
        let val_y = "Y".repeat(200);
        let (docs_v1_srv, docs_v2_srv) = (rel_docs_v1.clone(), rel_docs_v2.clone());
        let (notes_v1_srv, notes_v2_srv) = (rel_notes_v1.clone(), rel_notes_v2.clone());
        let (val_a_srv, val_b_srv, val_x_srv, val_y_srv) = (val_a.clone(), val_b.clone(), val_x.clone(), val_y.clone());

        let srv = thread::spawn(move || {
            let mut s_repl1 = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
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
                } else if sql.contains("FROM pg_catalog.pg_class c") {
                    let oid = if sql.contains("notes") { "951" } else { "950" };
                    write_pg_query_rows(&mut s_meta, &["oid", "relkind", "relreplident"], &[&[oid, "r", "d"]]);
                } else if sql.contains("FROM pg_catalog.pg_attribute a") {
                    write_pg_query_rows(&mut s_meta, &["attname", "atttypid", "atttypmod", "attnotnull"], &[&["id", "20", "-1", "t"]]);
                } else if sql.contains("FROM pg_catalog.pg_index") {
                    write_pg_query_rows(&mut s_meta, &["attname"], &[&["id"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            });

            let read_query = |s: &mut TcpStream| -> String {
                let mut hdr = [0u8; 5];
                s.read_exact(&mut hdr).unwrap();
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut q = vec![0u8; len - 4];
                s.read_exact(&mut q).unwrap();
                std::str::from_utf8(&q).unwrap().to_string()
            };
            let send_wal = |s: &mut TcpStream, lsn: u64, msg: &PgOutputMessage<'_>| {
                let p = encode_pgoutput(msg);
                let xd = encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + 1, server_ts_us: 200, payload: &p });
                write_pg_frame(s, b'd', &xd);
            };

            // Conn 1 (binary 'true'): Tx1 inserts binary rows into docs & notes and commits at 0/18;
            // Tx2 DDL (DROP COLUMN a; ADD COLUMN ip INET) triggers downgrade_to_text_mode(false).
            let q1 = read_query(&mut s_repl1);
            assert!(q1.contains("binary 'true'"), "Conn 1 must start in binary mode: {q1}");
            write_pg_frame(&mut s_repl1, b'W', &[0, 0, 0]);
            let id1 = 1i64.to_be_bytes();
            send_wal(&mut s_repl1, 0x12, &PgOutputMessage::Begin { final_lsn: 0x18, commit_ts_us: 100, xid: 1 });
            send_wal(&mut s_repl1, 0x13, &PgOutputMessage::Relation(docs_v1_srv));
            send_wal(&mut s_repl1, 0x14, &PgOutputMessage::Insert {
                rel_id: 950, tuple: vec![TupleField::Binary(&id1), TupleField::Binary(val_a_srv.as_bytes()), TupleField::Binary(val_b_srv.as_bytes())],
            });
            send_wal(&mut s_repl1, 0x15, &PgOutputMessage::Relation(notes_v1_srv));
            send_wal(&mut s_repl1, 0x16, &PgOutputMessage::Insert {
                rel_id: 951, tuple: vec![TupleField::Binary(&id1), TupleField::Binary(val_x_srv.as_bytes()), TupleField::Binary(val_y_srv.as_bytes())],
            });
            send_wal(&mut s_repl1, 0x18, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x17, end_lsn: 0x18, commit_ts_us: 100 });
            send_wal(&mut s_repl1, 0x20, &PgOutputMessage::Begin { final_lsn: 0x28, commit_ts_us: 200, xid: 2 });
            send_wal(&mut s_repl1, 0x21, &PgOutputMessage::Relation(docs_v2_srv.clone()));
            let mut buf = [0u8; 64];
            while s_repl1.read(&mut buf).unwrap_or(0) > 0 {}
            drop(s_repl1);

            // Conn 2 (text mode at 0/18): replays Tx2 with UnchangedToast for `docs.b` and `notes.y`!
            let mut s_repl2 = accept_pg_conn(&listener);
            drop(listener);
            let q2 = read_query(&mut s_repl2);
            assert!(!q2.contains("binary 'true'") && q2.contains("LOGICAL 0/18"), "unexpected Conn 2 query: {q2}");
            write_pg_frame(&mut s_repl2, b'W', &[0, 0, 0]);
            send_wal(&mut s_repl2, 0x20, &PgOutputMessage::Begin { final_lsn: 0x28, commit_ts_us: 200, xid: 2 });
            send_wal(&mut s_repl2, 0x21, &PgOutputMessage::Relation(docs_v2_srv));
            send_wal(&mut s_repl2, 0x22, &PgOutputMessage::Update {
                rel_id: 950, old_tuple: None,
                new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"10.0.0.1")],
            });
            send_wal(&mut s_repl2, 0x23, &PgOutputMessage::Relation(notes_v2_srv));
            send_wal(&mut s_repl2, 0x24, &PgOutputMessage::Update {
                rel_id: 951, old_tuple: None,
                new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast],
            });
            send_wal(&mut s_repl2, 0x28, &PgOutputMessage::Commit { flags: 0, commit_lsn: 0x27, end_lsn: 0x28, commit_ts_us: 200 });
            let mut drain = [0u8; 1];
            let _ = s_repl2.read(&mut drain);
            h_meta.join().unwrap();
        });

        let tid_docs = TableId::new("public", "docs");
        let tid_notes = TableId::new("public", "notes");
        let spec_docs = TableSpec::new(tid_docs.clone(), rel_docs_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let spec_notes = TableSpec::new(tid_notes.clone(), rel_notes_v1.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec_docs, spec_notes],
            Some(&OpaqueCursor::from_u64(0x10)), Duration::from_millis(20),
        ).unwrap();

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(0x10)));
        voq.register_table(tid_docs.clone(), None);
        voq.register_table(tid_notes.clone(), None);

        for _ in 0..32 {
            match stream.next_event().unwrap() {
                Some(ev) => {
                    voq.ingest_event(ev).unwrap();
                    if stream.last_committed_end_lsn >= 0x28 && stream.queued.is_empty() { break; }
                }
                None => {
                    if stream.last_committed_end_lsn >= 0x28 && stream.queued.is_empty() { break; }
                }
            }
        }
        assert_eq!(stream.last_committed_end_lsn, 0x28);
        assert!(!stream.binary_active && stream.force_text_mode);

        // Verify `docs` Tx2 resolved `b` to `"B"*200` (NOT dropped column `a`'s `"A"*200`!) with 0 DLQ.
        let mut docs_v2_rows = Vec::new();
        while let Some(seg) = voq.pop_next_segment(&tid_docs) {
            if let TableVoqSegment::Data(items) = seg {
                for (_, cb) in items {
                    assert_eq!(cb.batch.dlq_count(), 0);
                    let p = &cb.batch.payload;
                    if p.schema().field(1).name() == "b" {
                        let ids = p.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                        let bs = p.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                        let ips = p.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                        for r in 0..p.num_rows() {
                            docs_v2_rows.push((ids.value(r), bs.value(r).to_string(), ips.value(r).to_string()));
                        }
                    }
                }
            }
        }
        assert_eq!(
            docs_v2_rows,
            vec![(1, val_b.clone(), "10.0.0.1".to_string())],
            "post-downgrade DDL must remap toast_cache so `b` resolves to B*200, never dropped `a` (A*200)"
        );

        // Verify `notes` Tx2 pure DROP COLUMN x (3 -> 2 cols) resolved `y` to `"Y"*200` (NOT `"X"*200`!).
        let mut notes_v2_rows = Vec::new();
        while let Some(seg) = voq.pop_next_segment(&tid_notes) {
            if let TableVoqSegment::Data(items) = seg {
                for (_, cb) in items {
                    assert_eq!(cb.batch.dlq_count(), 0);
                    let p = &cb.batch.payload;
                    if p.num_columns() == 2 {
                        let ids = p.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                        let ys = p.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                        for r in 0..p.num_rows() { notes_v2_rows.push((ids.value(r), ys.value(r).to_string())); }
                    }
                }
            }
        }
        assert_eq!(
            notes_v2_rows,
            vec![(1, val_y)],
            "pure DROP COLUMN after downgrade must remap toast_cache so `y` resolves to Y*200"
        );

        // Defense-in-depth: if `entry.active_rel` is ever `None` when a schema-changing `'R'` arrives,
        // `handle_relation` MUST clear `toast_cache`, `staged_toast`, and `staged_toast_bytes`.
        let docs_key = ("public".to_string(), "docs".to_string());
        {
            let e = stream.tables.get_mut(&docs_key).unwrap();
            assert!(e.toast_cache.used_bytes() > 0);
            stage_toast(e, Some(99), None, StagedToastOp::Upsert(vec![1, 2, 3], crate::pg_wal::toast_cache::CachedRow::from_cached_cols(&[crate::pg_wal::toast_cache::CachedCol::Text(b"staged".to_vec())])));
            assert!(e.staged_toast_bytes > 0);
            e.active_rel = None;
        }
        let rel_docs_v3 = PgRelation {
            rel_id: 950, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "b".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "ip".into(), type_oid: 869, atttypmod: -1 },
                PgColumn { flags: 0, name: "extra".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 0x34, commit_ts_us: 300, xid: 3 }, 0x30, 0x28).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel_docs_v3), 0x31, 0x30).unwrap();
        {
            let e = stream.tables.get(&docs_key).unwrap();
            assert_eq!(e.toast_cache.used_bytes(), 0, "handle_relation else branch must clear toast_cache when active_rel is None");
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0, "handle_relation else branch must clear staged_toast");
        }

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn stage_toast_over_budget_upsert_evicts_stale_key_on_commit_and_preserves_on_rollback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                write_pg_frame(&mut s_meta, b'Z', b"I");
            }
        });

        let rel = PgRelation {
            rel_id: 960, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "tag".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec = TableSpec::new(TableId::new("public", "docs"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20),
        ).unwrap();
        let key = ("public".to_string(), "docs".to_string());
        let body_a = "A".repeat(4096);
        let body_big = "B".repeat(5_000_000);

        // 1) Tx1 inserts (1, "A"*4096, "v1") and commits -> cached in toast_cache.
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Insert {
            rel_id: 960,
            tuple: vec![TupleField::Text(b"1"), TupleField::Text(body_a.as_bytes()), TupleField::Text(b"v1")],
        }, 12, 11).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, 14, 12).unwrap();
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() >= body_a.len());

        // 2) Streamed Tx2 updates body to "B"*5_000_000 (> 4 MiB) -> stages Evict(pk=1).
        //    Intra-txn UnchangedToast must fail (not serve stale "A"*4096), AND full Abort must preserve "A"*4096!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 2, first_segment: true }, 20, 14).unwrap();
        stream.handle_pgoutput(Some(2), PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(body_big.as_bytes()), TupleField::Text(b"v1")],
        }, 21, 20).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast_bytes > 0 && e.staged_toast_bytes < 64, "only tiny Evict(pk) should be staged");
        }
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        stream.queued.clear();
        stream.handle_pgoutput(Some(2), PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"v_mid")],
        }, 22, 21).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let intra_cb = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("intra-txn partial UpdateAfter after over-budget eviction");
        assert!(intra_cb.batch.payload.column(1).is_null(0), "must not serve stale A*4096 after over-budget update");
        assert_eq!(intra_cb.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 23, 22).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 2, subxid: 2 }, 24, 23).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().staged_toast_bytes, 0);
        assert!(stream.tables.get(&key).unwrap().toast_cache.used_bytes() >= body_a.len());

        // After Tx2 rollback, Tx3 updating tag with UnchangedToast MUST still resolve "A"*4096!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 34, commit_ts_us: 200, xid: 3 }, 30, 24).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"v1_after_abort")],
        }, 31, 30).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 33, end_lsn: 34, commit_ts_us: 200 }, 34, 31).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let after_abort: Vec<(String, String)> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).map(|r| (bodies.value(r).to_string(), tags.value(r).to_string())).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(after_abort, vec![(body_a.clone(), "v1_after_abort".to_string())]);

        // 3) Savepoint rollback (StreamAbort subxid=40) also preserves prior "A"*4096!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 4, first_segment: true }, 40, 34).unwrap();
        stream.handle_pgoutput(Some(40), PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(body_big.as_bytes()), TupleField::Text(b"v_sp")],
        }, 41, 40).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 42, 41).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 4, subxid: 40 }, 43, 42).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().staged_toast_bytes, 0);
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 4, first_segment: false }, 44, 43).unwrap();
        stream.handle_pgoutput(Some(4), PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"v1_after_sp")],
        }, 45, 44).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 46, 45).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 4, commit_lsn: 47, end_lsn: 48, commit_ts_us: 300 }, 48, 46).unwrap();
        let sp_bodies: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).filter(|&r| tags.value(r) == "v1_after_sp").map(|r| bodies.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(sp_bodies, vec![body_a]);

        // 4) Committed over-4MiB update (Tx5) MUST evict pk=1 so Tx6 UnchangedToast returns UnresolvedToastColumn
        //    instead of silently reverting "B"*5_000_000 back to "A"*4096!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 54, commit_ts_us: 400, xid: 5 }, 50, 48).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(body_big.as_bytes()), TupleField::Text(b"v1")],
        }, 51, 50).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 53, end_lsn: 54, commit_ts_us: 400 }, 54, 51).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert_eq!(e.staged_toast_bytes, 0);
            assert_eq!(e.toast_cache.used_bytes(), 0, "committed over-budget update must evict stale pk=1");
        }

        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 64, commit_ts_us: 500, xid: 6 }, 60, 54).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"v2")],
        }, 61, 60).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let tx6_cb = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("Tx6 partial UpdateAfter after committed >4MiB eviction");
        assert!(tx6_cb.batch.payload.column(1).is_null(0), "must not revert B*5M back to stale A*4096");
        assert_eq!(tx6_cb.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));

        // 5) Over-budget update for a never-cached key (id=999) stages ZERO Evict ops (bounded memory).
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 74, commit_ts_us: 600, xid: 7 }, 70, 61).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 960, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"999"), TupleField::Text(body_big.as_bytes()), TupleField::Text(b"v1")],
        }, 71, 70).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(!e.staged_toast.contains_key(&7), "never-cached key must not stage redundant Evict");
            assert_eq!(e.staged_toast_bytes, 0);
        }

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn stage_toast_bulk_deletes_skip_never_cached_keys_and_preserve_cached_evict_semantics() {
        use crate::pg_wal::pgoutput::OldTuple;
        use crate::pg_wal::toast_cache::DEFAULT_TOAST_CACHE_MAX_BYTES;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let _s_repl = accept_pg_conn(&listener);
            let mut s_meta = accept_pg_conn(&listener);
            drop(listener);
            loop {
                let mut hdr = [0u8; 5];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                let mut body = vec![0u8; len.saturating_sub(4)];
                if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                if hdr[0] != b'Q' { break; }
                write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                write_pg_frame(&mut s_meta, b'Z', b"I");
            }
        });

        let rel = PgRelation {
            rel_id: 970, namespace: "public".into(), name: "events".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "tag".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec = TableSpec::new(TableId::new("public", "events"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20),
        ).unwrap();
        let key = ("public".to_string(), "events".to_string());
        let pad = "P".repeat(4080);
        let bulk_n: usize = 1_100;
        assert!(bulk_n * pad.len() > DEFAULT_TOAST_CACHE_MAX_BYTES);

        // Register relation with empty toast_cache.
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 12, commit_ts_us: 100, xid: 1 }, 10, 0).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Relation(rel), 11, 10).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 11, end_lsn: 12, commit_ts_us: 100 }, 12, 11).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().toast_cache.used_bytes(), 0);

        // 1) Bulk OldTuple::Key deletes of never-cached keys (> 4 MiB total PK bytes) in streamed Tx10
        //    must leave staged_toast empty and staged_toast_bytes == 0 so concurrent Tx11 is never starved!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 10, first_segment: true }, 20, 12).unwrap();
        for i in 0..bulk_n {
            let pk_str = format!("k{i:06}_{pad}");
            let lsn = 21 + i as u64;
            stream.handle_pgoutput(Some(10), PgOutputMessage::Delete {
                rel_id: 970,
                old_tuple: OldTuple::Key(vec![TupleField::Text(pk_str.as_bytes()), TupleField::Null, TupleField::Null]),
            }, lsn, lsn - 1).unwrap();
        }
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.is_empty(), "bulk OldTuple::Key deletes of never-cached keys must leave staged_toast empty");
            assert_eq!(e.staged_toast_bytes, 0, "bulk OldTuple::Key deletes must keep staged_toast_bytes == 0");
        }
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 2000, 1999).unwrap();

        let body_h = "H".repeat(4096);
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 11, first_segment: true }, 2001, 2000).unwrap();
        stream.handle_pgoutput(Some(11), PgOutputMessage::Insert {
            rel_id: 970, tuple: vec![TupleField::Text(b"hot_1"), TupleField::Text(body_h.as_bytes()), TupleField::Text(b"v1")],
        }, 2002, 2001).unwrap();
        stream.handle_pgoutput(Some(11), PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"hot_1"), TupleField::UnchangedToast, TupleField::Text(b"v2")],
        }, 2003, 2002).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 2004, 2003).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 11, commit_lsn: 2005, end_lsn: 2006, commit_ts_us: 200 }, 2006, 2004).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 10, commit_lsn: 2007, end_lsn: 2008, commit_ts_us: 200 }, 2008, 2006).unwrap();
        let tx11_bodies: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).filter(|&r| tags.value(r) == "v2").map(|r| bodies.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(tx11_bodies, vec![body_h.clone()]);
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.toast_cache.used_bytes() >= body_h.len());
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0);
        }

        // 2) Bulk OldTuple::Full deletes of never-cached keys while toast_cache is non-empty (hot_1 cached)
        //    must also leave staged_toast empty and staged_toast_bytes == 0 so concurrent Tx21 is never starved!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 20, first_segment: true }, 3000, 2008).unwrap();
        for i in 0..bulk_n {
            let pk_str = format!("f{i:06}_{pad}");
            let lsn = 3001 + i as u64;
            stream.handle_pgoutput(Some(20), PgOutputMessage::Delete {
                rel_id: 970,
                old_tuple: OldTuple::Full(vec![TupleField::Text(pk_str.as_bytes()), TupleField::Text(b"s"), TupleField::Text(b"t")]),
            }, lsn, lsn - 1).unwrap();
        }
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.is_empty(), "bulk OldTuple::Full deletes of never-cached keys must leave staged_toast empty");
            assert_eq!(e.staged_toast_bytes, 0, "bulk OldTuple::Full deletes must keep staged_toast_bytes == 0");
        }
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 5000, 4999).unwrap();

        let body_k = "K".repeat(4096);
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 21, first_segment: true }, 5001, 5000).unwrap();
        stream.handle_pgoutput(Some(21), PgOutputMessage::Insert {
            rel_id: 970, tuple: vec![TupleField::Text(b"hot_2"), TupleField::Text(body_k.as_bytes()), TupleField::Text(b"k1")],
        }, 5002, 5001).unwrap();
        stream.handle_pgoutput(Some(21), PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"hot_2"), TupleField::UnchangedToast, TupleField::Text(b"k2")],
        }, 5003, 5002).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 5004, 5003).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 21, commit_lsn: 5005, end_lsn: 5006, commit_ts_us: 300 }, 5006, 5004).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 20, commit_lsn: 5007, end_lsn: 5008, commit_ts_us: 300 }, 5008, 5006).unwrap();
        let tx21_bodies: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).filter(|&r| tags.value(r) == "k2").map(|r| bodies.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(tx21_bodies, vec![body_k.clone()]);

        // 3) Cached key delete (OldTuple::Key) stages Evict, blocks intra-txn UnchangedToast, and full Abort restores hot_1!
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 30, first_segment: true }, 6000, 5008).unwrap();
        stream.handle_pgoutput(Some(30), PgOutputMessage::Delete {
            rel_id: 970, old_tuple: OldTuple::Key(vec![TupleField::Text(b"hot_1"), TupleField::Null, TupleField::Null]),
        }, 6001, 6000).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.contains_key(&30) && e.staged_toast_bytes > 0, "cached key delete must stage Evict");
        }
        stream.queued.clear();
        stream.handle_pgoutput(Some(30), PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"hot_1"), TupleField::UnchangedToast, TupleField::Text(b"intra")],
        }, 6002, 6001).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let del_intra_cb = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("intra-txn partial UpdateAfter after cached delete");
        assert!(del_intra_cb.batch.payload.column(1).is_null(0), "must not serve evicted hot_1 TOAST");
        assert_eq!(del_intra_cb.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 6003, 6002).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 30, subxid: 30 }, 6004, 6003).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0);
        }
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 6012, commit_ts_us: 400, xid: 31 }, 6010, 6004).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"hot_1"), TupleField::UnchangedToast, TupleField::Text(b"after_full_abort")],
        }, 6011, 6010).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 6011, end_lsn: 6012, commit_ts_us: 400 }, 6012, 6011).unwrap();
        stream.cross_txn.flush_committed(&mut stream.queued).unwrap();
        let after_full_abort: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).filter(|&r| tags.value(r) == "after_full_abort").map(|r| bodies.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(after_full_abort, vec![body_h.clone()]);

        // 4) Cached key delete (OldTuple::Full) in savepoint subxid=400 + StreamAbort subabort restores hot_1!
        stream.queued.clear();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 40, first_segment: true }, 7000, 6012).unwrap();
        stream.handle_pgoutput(Some(400), PgOutputMessage::Delete {
            rel_id: 970,
            old_tuple: OldTuple::Full(vec![TupleField::Text(b"hot_1"), TupleField::Text(body_h.as_bytes()), TupleField::Text(b"after_full_abort")]),
        }, 7001, 7000).unwrap();
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes > 0);
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 7002, 7001).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamAbort { xid: 40, subxid: 400 }, 7003, 7002).unwrap();
        assert_eq!(stream.tables.get(&key).unwrap().staged_toast_bytes, 0);
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 40, first_segment: false }, 7004, 7003).unwrap();
        stream.handle_pgoutput(Some(40), PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"hot_1"), TupleField::UnchangedToast, TupleField::Text(b"after_subabort")],
        }, 7005, 7004).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 7006, 7005).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 40, commit_lsn: 7007, end_lsn: 7008, commit_ts_us: 500 }, 7008, 7006).unwrap();
        let after_subabort: Vec<String> = stream.queued.iter().filter_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => {
                let bodies = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let tags = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                Some((0..batch.batch.num_rows()).filter(|&r| tags.value(r) == "after_subabort").map(|r| bodies.value(r).to_string()).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().collect();
        assert_eq!(after_subabort, vec![body_h]);

        // 5) Committed deletes (OldTuple::Key for hot_1, OldTuple::Full for hot_2) evict both from toast_cache!
        stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: 8004, commit_ts_us: 600, xid: 50 }, 8000, 7008).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Delete {
            rel_id: 970, old_tuple: OldTuple::Key(vec![TupleField::Text(b"hot_1"), TupleField::Null, TupleField::Null]),
        }, 8001, 8000).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::Delete {
            rel_id: 970,
            old_tuple: OldTuple::Full(vec![TupleField::Text(b"hot_2"), TupleField::Text(body_k.as_bytes()), TupleField::Text(b"k2")]),
        }, 8002, 8001).unwrap();
        assert!(stream.tables.get(&key).unwrap().staged_toast_bytes > 0);
        stream.handle_pgoutput(None, PgOutputMessage::Commit { flags: 0, commit_lsn: 8003, end_lsn: 8004, commit_ts_us: 600 }, 8004, 8002).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0);
            assert_eq!(e.toast_cache.used_bytes(), 0, "committed deletes of cached keys must evict toast_cache");
        }
        for (xid, pk, lsn) in [(51u32, b"hot_1".as_slice(), 8010u64), (52u32, b"hot_2".as_slice(), 8020u64)] {
            stream.queued.clear();
            stream.handle_pgoutput(None, PgOutputMessage::Begin { final_lsn: lsn + 2, commit_ts_us: 700, xid }, lsn, lsn - 1).unwrap();
            stream.handle_pgoutput(None, PgOutputMessage::Update {
                rel_id: 970, old_tuple: None,
                new_tuple: vec![TupleField::Text(pk), TupleField::UnchangedToast, TupleField::Text(b"post_evict")],
            }, lsn + 1, lsn).unwrap();
            flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
            let cb = stream.queued.iter().find_map(|ev| match ev {
                CdcEvent::Data { batch, .. } => Some(batch),
                _ => None,
            }).expect("expected partial UpdateAfter post-evict");
            assert!(cb.batch.payload.column(1).is_null(0), "evicted key must emit NULL, not stale TOAST");
            assert_eq!(cb.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));
        }

        // 6) Intra-txn Insert followed by Delete of the same key stages Evict (resolving staged Upsert)
        //    so intra-txn UnchangedToast degrades to partial NULL (not stale body_i) and Commit leaves toast_cache empty.
        let body_i = "I".repeat(4096);
        stream.handle_pgoutput(None, PgOutputMessage::StreamStart { xid: 60, first_segment: true }, 9000, 8021).unwrap();
        stream.handle_pgoutput(Some(60), PgOutputMessage::Insert {
            rel_id: 970, tuple: vec![TupleField::Text(b"intra_1"), TupleField::Text(body_i.as_bytes()), TupleField::Text(b"i1")],
        }, 9001, 9000).unwrap();
        stream.handle_pgoutput(Some(60), PgOutputMessage::Delete {
            rel_id: 970, old_tuple: OldTuple::Key(vec![TupleField::Text(b"intra_1"), TupleField::Null, TupleField::Null]),
        }, 9002, 9001).unwrap();
        stream.queued.clear();
        stream.handle_pgoutput(Some(60), PgOutputMessage::Update {
            rel_id: 970, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"intra_1"), TupleField::UnchangedToast, TupleField::Text(b"i2")],
        }, 9003, 9002).unwrap();
        flush_pending_wal(&mut stream.pending_wal, stream.pipeline_id, &mut stream.queued).unwrap();
        let intra60_cb = stream.queued.iter().find_map(|ev| match ev {
            CdcEvent::Data { batch, .. } => Some(batch),
            _ => None,
        }).expect("expected partial UpdateAfter after intra-txn delete");
        assert!(intra60_cb.batch.payload.column(1).is_null(0), "deleted intra_1 must not serve body_i");
        assert_eq!(intra60_cb.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));
        stream.handle_pgoutput(None, PgOutputMessage::StreamStop, 9004, 9003).unwrap();
        stream.handle_pgoutput(None, PgOutputMessage::StreamCommit { flags: 0, xid: 60, commit_lsn: 9005, end_lsn: 9006, commit_ts_us: 800 }, 9006, 9004).unwrap();
        {
            let e = stream.tables.get(&key).unwrap();
            assert!(e.staged_toast.is_empty() && e.staged_toast_bytes == 0);
            assert_eq!(e.toast_cache.used_bytes(), 0, "intra-txn insert+delete must commit cleanly to empty toast_cache");
        }

        drop(stream);
        srv.join().unwrap();
    }

    fn accept_pg_conn_with_ver(listener: &TcpListener, server_ver: &str) -> TcpStream {
        let (mut s, _) = listener.accept().unwrap();
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; slen - 4];
        s.read_exact(&mut body).unwrap();
        write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
        let mut ps = b"server_version\0".to_vec();
        ps.extend_from_slice(server_ver.as_bytes());
        ps.push(0);
        write_pg_frame(&mut s, b'S', &ps);
        write_pg_frame(&mut s, b'Z', b"I");
        s
    }

    #[test]
    fn pg96_fails_closed_preflight_and_pg12_starts_bare_v1_with_safe_idle_heartbeat() {
        use std::sync::{Arc, Mutex};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_meta_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_repl_sqls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let meta_log = Arc::clone(&seen_meta_sqls);
        let repl_log = Arc::clone(&seen_repl_sqls);

        let srv = thread::spawn(move || {
            // Session A: PG 9.6.24 -> connect succeeds, fence_cursor & next_event fail closed with PreflightRejected!
            {
                let mut s_repl = accept_pg_conn_with_ver(&listener, "9.6.24");
                let mut s_meta = accept_pg_conn_with_ver(&listener, "9.6.24");
                loop {
                    let mut hdr = [0u8; 5];
                    if s_meta.read_exact(&mut hdr).is_err() { break; }
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
                    let mut body = vec![0u8; len];
                    if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                    if hdr[0] == b'Q' {
                        write_pg_frame(&mut s_meta, b'C', b"SET\0");
                        write_pg_frame(&mut s_meta, b'Z', b"I");
                    } else { break; }
                }
                let mut drain = [0u8; 1];
                let _ = s_repl.read(&mut drain);
            }

            // Session B: PG 12.22 -> skips pubviaroot, issues bare v1 START_REPLICATION (no messages/streaming/binary),
            // and handles idle emit_pg_heartbeat (first Ok, then 42883) cleanly without error or hang!
            {
                let mut s_repl = accept_pg_conn_with_ver(&listener, "12.22");
                let mut s_meta = accept_pg_conn_with_ver(&listener, "12.22");
                let repl_thread = thread::spawn(move || {
                    let mut hdr = [0u8; 5];
                    s_repl.read_exact(&mut hdr).unwrap();
                    assert_eq!(hdr[0], b'Q');
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
                    let mut body = vec![0u8; len];
                    s_repl.read_exact(&mut body).unwrap();
                    let sql = std::str::from_utf8(&body).unwrap().trim_end_matches('\0').to_string();
                    repl_log.lock().unwrap().push(sql);
                    write_pg_frame(&mut s_repl, b'W', &[0, 0, 0]);
                    let mut buf = [0u8; 64];
                    while s_repl.read(&mut buf).unwrap_or(0) > 0 {}
                });
                let mut hb_calls = 0usize;
                loop {
                    let mut hdr = [0u8; 5];
                    if s_meta.read_exact(&mut hdr).is_err() { break; }
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
                    let mut body = vec![0u8; len];
                    if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                    if hdr[0] != b'Q' { break; }
                    let sql = std::str::from_utf8(&body).unwrap().trim_end_matches('\0').to_string();
                    meta_log.lock().unwrap().push(sql.clone());
                    if sql.contains("pg_replication_slots") {
                        write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/100"]]);
                    } else if sql.contains("pg_logical_emit_message") {
                        hb_calls += 1;
                        if hb_calls == 1 {
                            write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/200"]]);
                        } else {
                            let mut err = b"SERROR\0C42883\0Mfunction missing\0\0".to_vec();
                            write_pg_frame(&mut s_meta, b'E', &err);
                            err.clear();
                            write_pg_frame(&mut s_meta, b'Z', b"I");
                        }
                    } else {
                        write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                        write_pg_frame(&mut s_meta, b'Z', b"I");
                    }
                }
                repl_thread.join().unwrap();
            }
        });

        let rel = PgRelation {
            rel_id: 1, namespace: "public".into(), name: "items".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        };
        let spec = TableSpec::new(TableId::new("public", "items"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");

        // A) PG 9.6 fails closed with PreflightRejected on both fence_cursor and next_event
        let mut s96 = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, std::slice::from_ref(&spec), None, Duration::from_millis(20),
        ).unwrap();
        assert!(matches!(s96.fence_cursor(), Err(ConnectorError::PreflightRejected(_))));
        assert!(matches!(s96.next_event(), Err(ConnectorError::PreflightRejected(_))));
        drop(s96);

        // B) PG 12 skips pubviaroot, uses bare v1 START_REPLICATION, and handles idle heartbeats cleanly
        let mut s12 = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", false, 1, std::slice::from_ref(&spec), None, Duration::from_millis(15),
        ).unwrap().with_edge_options(true, Duration::from_millis(60), true);
        assert!(s12.next_event().unwrap().is_none());
        assert!(!s12.binary_active, "PG 12 must not enable binary mode");
        thread::sleep(Duration::from_millis(75));
        assert!(s12.next_event().unwrap().is_none(), "PG 12 idle heartbeat #1 must not error");
        assert!(s12.heartbeat_emit_supported);
        thread::sleep(Duration::from_millis(75));
        assert!(s12.next_event().unwrap().is_none(), "PG 12 idle heartbeat 42883 must degrade cleanly");
        assert!(!s12.heartbeat_emit_supported);
        drop(s12);

        srv.join().unwrap();
        let msqls = seen_meta_sqls.lock().unwrap();
        assert!(!msqls.iter().any(|q| q.contains("pubviaroot")), "PG 12 must short-circuit pubviaroot: {msqls:?}");
        let rsqls = seen_repl_sqls.lock().unwrap();
        assert_eq!(rsqls.as_slice(), &["START_REPLICATION SLOT \"dr_slot\" LOGICAL 0/100 (proto_version '1', publication_names 'dr_pub')"]);
    }
}
