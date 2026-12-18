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
    dispatch_delete, dispatch_insert, dispatch_update, flush_pending_wal, PendingWalBatch,
};
use crate::pg_wal::cdc_stream_dml::{handle_relation, pg_err, stage_toast, PgTrackedTable, RelationRoutingCtx};
use crate::pg_wal::cdc_stream_meta::{
    discover_partition_roots, emit_pg_heartbeat, ensure_pg_slot, query_current_wal_lsn,
    query_pubviaroot, validate_pg_ident, HEARTBEAT_MESSAGE_PREFIX,
};
use crate::pg_wal::client::{PgReplicationClient, PgReplicationClientConfig};
use crate::pg_wal::pgoutput::{decode_pgoutput_v2, PgOutputMessage, PgRelation};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::toast_cache::StagedToastOp;
use crate::pg_wal::wire::{
    decode_copy_data, encode_standby_status_update, pg_ts_us_to_unix_us, CopyDataMessage,
    StandbyStatusUpdate,
};

pub struct PgMultiplexedCdcStream {
    repl: PgReplicationClient,
    meta: PgQueryClient,
    slot_name: String,
    publication: String,
    create_slot: bool,
    poll_timeout: Duration,
    pipeline_id: u32,
    fold_partitioned_tables: bool,
    heartbeat_interval: Duration,
    heartbeat_emit_supported: bool,
    streaming_v2: bool,
    pubviaroot: bool,
    started: bool,
    start_lsn: u64,
    received_lsn: u64,
    durable_flush_lsn: u64,
    last_server_ts_us: i64,
    last_heartbeat_at: Instant,
    active_regular_xid: Option<u64>,
    open_stream_xids: BTreeSet<u64>,
    in_stream_xid: Option<u64>,
    current_stream_subxid: Option<u64>,
    queued: VecDeque<CdcEvent>,
    pending_wal: Option<PendingWalBatch>,
    tables: BTreeMap<(String, String), PgTrackedTable>,
    rel_to_key: BTreeMap<u32, (String, String)>,
    rel_meta: BTreeMap<u32, PgRelation>,
    rel_is_child: BTreeSet<u32>,
    child_to_root: BTreeMap<(String, String), (String, String)>,
}

impl PgMultiplexedCdcStream {
    #[allow(clippy::too_many_arguments)]
    pub fn connect(
        cfg: &PgReplicationClientConfig,
        slot_name: impl Into<String>,
        publication: impl Into<String>,
        create_slot: bool,
        pipeline_id: u32,
        tables: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        poll_timeout: Duration,
    ) -> Result<Self, ConnectorError> {
        let slot_name = slot_name.into();
        let publication = publication.into();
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
        Ok(Self {
            repl, meta, slot_name, publication, create_slot,
            poll_timeout: poll_timeout.max(Duration::from_millis(10)),
            pipeline_id, fold_partitioned_tables: true, heartbeat_interval: Duration::from_secs(30),
            heartbeat_emit_supported: true, streaming_v2: true, pubviaroot, started: false, start_lsn,
            received_lsn: start_lsn, durable_flush_lsn: start_lsn, last_server_ts_us: 0,
            last_heartbeat_at: Instant::now(), active_regular_xid: None,
            open_stream_xids: BTreeSet::new(), in_stream_xid: None, current_stream_subxid: None,
            queued: VecDeque::new(), pending_wal: None, tables: map, rel_to_key: BTreeMap::new(),
            rel_meta: BTreeMap::new(), rel_is_child: BTreeSet::new(), child_to_root,
        })
    }

    pub fn with_edge_options(mut self, fold_partitioned_tables: bool, heartbeat_interval: Duration, streaming_v2: bool) -> Self {
        self.fold_partitioned_tables = fold_partitioned_tables;
        self.heartbeat_interval = heartbeat_interval;
        self.streaming_v2 = streaming_v2;
        self
    }

    pub fn durable_flush_lsn(&self) -> u64 { self.durable_flush_lsn }
    fn effective_xid(&self) -> Option<u64> { self.in_stream_xid.or(self.active_regular_xid) }
    fn is_idle_no_open_txns(&self) -> bool { self.active_regular_xid.is_none() && self.open_stream_xids.is_empty() }

    fn effective_subxid(&self) -> Option<u64> {
        match (self.in_stream_xid, self.current_stream_subxid) {
            (Some(top), Some(sub)) if sub != top => Some(sub),
            _ => None,
        }
    }

    fn send_status(&mut self) -> Result<(), ConnectorError> {
        let su = StandbyStatusUpdate {
            write_lsn: self.received_lsn.max(self.durable_flush_lsn),
            flush_lsn: self.durable_flush_lsn,
            apply_lsn: self.durable_flush_lsn,
            client_ts_us: self.last_server_ts_us,
            reply: false,
        };
        let frame = encode_standby_status_update(&su);
        self.repl.send_standby_status_update(&frame).map_err(pg_err)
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

    fn handle_pgoutput(
        &mut self,
        subxid_opt: Option<u32>,
        msg: PgOutputMessage<'_>,
        wal_lsn: u64,
        prev_max_lsn: u64,
    ) -> Result<(), ConnectorError> {
        let cur = OpaqueCursor::from_u64(wal_lsn);
        if matches!(
            msg,
            PgOutputMessage::Insert { .. } | PgOutputMessage::Update { .. }
                | PgOutputMessage::Delete { .. } | PgOutputMessage::Truncate { .. }
                | PgOutputMessage::Message { .. }
        ) {
            self.maybe_switch_stream_subxid(subxid_opt)?;
        }
        if !matches!(msg, PgOutputMessage::Insert { .. } | PgOutputMessage::Update { .. } | PgOutputMessage::Delete { .. }) {
            flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
        }
        let eff_xid = self.effective_xid();
        let eff_sub = self.effective_subxid();

        match msg {
            PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
                if let Some(orphan) = self.active_regular_xid.take() {
                    for t in self.tables.values_mut() { t.abort_xid(orphan); }
                    self.queued.push_back(CdcEvent::Abort { xid: orphan });
                }
                let xid64 = u64::from(xid);
                self.active_regular_xid = Some(xid64);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.queued.push_back(CdcEvent::Begin {
                    xid: xid64, cursor: OpaqueCursor::from_u64(final_lsn),
                    commit_ts_ms: pg_ts_us_to_unix_us(commit_ts_us) / 1000,
                });
            }
            PgOutputMessage::StreamStart { xid, first_segment } => {
                let xid64 = u64::from(xid);
                self.in_stream_xid = Some(xid64);
                self.current_stream_subxid = None;
                if first_segment || !self.open_stream_xids.contains(&xid64) {
                    self.open_stream_xids.insert(xid64);
                    self.queued.push_back(CdcEvent::Begin {
                        xid: xid64, cursor: cur,
                        commit_ts_ms: pg_ts_us_to_unix_us(self.last_server_ts_us) / 1000,
                    });
                }
            }
            PgOutputMessage::StreamStop => { self.in_stream_xid = None; self.current_stream_subxid = None; }
            PgOutputMessage::StreamCommit { xid, end_lsn, commit_ts_us, .. } => {
                let xid64 = u64::from(xid);
                self.open_stream_xids.remove(&xid64);
                if self.in_stream_xid == Some(xid64) { self.in_stream_xid = None; self.current_stream_subxid = None; }
                for t in self.tables.values_mut() { t.apply_commit(xid64); }
                self.received_lsn = self.received_lsn.max(end_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.queued.push_back(CdcEvent::Commit {
                    xid: xid64, cursor: OpaqueCursor::from_u64(end_lsn),
                    commit_ts_ms: pg_ts_us_to_unix_us(commit_ts_us) / 1000,
                });
            }
            PgOutputMessage::StreamAbort { xid, subxid } => {
                let (xid64, sub64) = (u64::from(xid), u64::from(subxid));
                if sub64 == xid64 {
                    self.open_stream_xids.remove(&xid64);
                    if self.in_stream_xid == Some(xid64) { self.in_stream_xid = None; self.current_stream_subxid = None; }
                    for t in self.tables.values_mut() { t.abort_xid(xid64); }
                    self.queued.push_back(CdcEvent::Abort { xid: xid64 });
                } else {
                    for t in self.tables.values_mut() { t.abort_subxid(xid64, sub64); }
                    self.queued.push_back(CdcEvent::SubAbort { xid: xid64, subxid: sub64 });
                }
            }
            PgOutputMessage::Relation(rel) => {
                let mut ctx = RelationRoutingCtx {
                    tables: &mut self.tables, rel_to_key: &mut self.rel_to_key, rel_meta: &mut self.rel_meta,
                    rel_is_child: &mut self.rel_is_child, child_to_root: &mut self.child_to_root,
                    meta: &mut self.meta, fold_partitioned: self.fold_partitioned_tables, pubviaroot: self.pubviaroot,
                };
                handle_relation(&mut ctx, eff_xid, &mut self.queued, rel, cur)?;
            }
            PgOutputMessage::Insert { rel_id, tuple } => dispatch_insert(
                &mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta,
                self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, &tuple, cur,
            )?,
            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => dispatch_update(
                &mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta,
                self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id,
                old_tuple.as_ref(), &new_tuple, cur,
            )?,
            PgOutputMessage::Delete { rel_id, old_tuple } => dispatch_delete(
                &mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta,
                self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, &old_tuple, cur,
            )?,
            PgOutputMessage::Truncate { rel_ids, .. } => {
                let mut hit = Vec::new();
                for rid in rel_ids {
                    // Guard: single child-partition TRUNCATE must not wipe entire folded parent!
                    if self.rel_is_child.contains(&rid) { continue; }
                    if let Some(key) = self.rel_to_key.get(&rid).cloned() {
                        if let Some(entry) = self.tables.get_mut(&key) {
                            stage_toast(entry, eff_xid, eff_sub, StagedToastOp::ClearAll);
                            hit.push(entry.spec.id.clone());
                        }
                    }
                }
                if !hit.is_empty() {
                    self.queued.push_back(CdcEvent::Truncate { xid: eff_xid, tables: hit, cursor: cur });
                }
            }
            PgOutputMessage::Commit { end_lsn, commit_ts_us, .. } => {
                let xid = self.active_regular_xid.take().unwrap_or(0);
                for t in self.tables.values_mut() { t.apply_commit(xid); }
                self.received_lsn = self.received_lsn.max(end_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.queued.push_back(CdcEvent::Commit {
                    xid,
                    cursor: OpaqueCursor::from_u64(end_lsn),
                    commit_ts_ms: pg_ts_us_to_unix_us(commit_ts_us) / 1000,
                });
            }
            PgOutputMessage::Message { prefix, lsn, .. } if prefix == HEARTBEAT_MESSAGE_PREFIX => {
                let adv = lsn.max(wal_lsn);
                self.received_lsn = self.received_lsn.max(adv);
                if self.is_idle_no_open_txns() && adv > prev_max_lsn {
                    self.queued.push_back(CdcEvent::Commit {
                        xid: 0,
                        cursor: OpaqueCursor::from_u64(self.received_lsn),
                        commit_ts_ms: pg_ts_us_to_unix_us(self.last_server_ts_us) / 1000,
                    });
                }
            }
            PgOutputMessage::Origin { .. } | PgOutputMessage::Type { .. } | PgOutputMessage::Message { .. } => {}
        }
        Ok(())
    }
}

impl MultiplexedCdcStream for PgMultiplexedCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let slot_lsn = ensure_pg_slot(&mut self.meta, &self.slot_name, self.create_slot)?.unwrap_or(0);
        let cur_lsn = query_current_wal_lsn(&mut self.meta)?;
        if self.start_lsn == 0 {
            self.start_lsn = slot_lsn.min(cur_lsn);
        }
        self.received_lsn = self.received_lsn.max(self.start_lsn);
        self.durable_flush_lsn = self.durable_flush_lsn.max(self.start_lsn);
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(cur_lsn) })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.queued.pop_front() {
            return Ok(Some(ev));
        }
        if !self.started {
            let slot_lsn = ensure_pg_slot(&mut self.meta, &self.slot_name, self.create_slot)?.unwrap_or(0);
            if self.start_lsn == 0 {
                self.start_lsn = slot_lsn;
            }
            let _v2_active = self
                .repl
                .start_logical_replication_v2(
                    &self.slot_name,
                    self.start_lsn,
                    &[self.publication.as_str()],
                    self.streaming_v2,
                )
                .map_err(pg_err)?;
            self.started = true;
            self.last_heartbeat_at = Instant::now();
        }
        loop {
            let Some(raw) = self.repl.read_copy_data(self.poll_timeout).map_err(pg_err)? else {
                flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                if let Some(ev) = self.queued.pop_front() {
                    return Ok(Some(ev));
                }
                if self.heartbeat_emit_supported
                    && !self.heartbeat_interval.is_zero()
                    && self.last_heartbeat_at.elapsed() >= self.heartbeat_interval
                    && self.is_idle_no_open_txns()
                {
                    self.last_heartbeat_at = Instant::now();
                    if let Err(e) = emit_pg_heartbeat(&mut self.meta) {
                        let msg = e.to_string();
                        if msg.contains("42501") || msg.contains("25006") {
                            self.heartbeat_emit_supported = false;
                        }
                    }
                }
                return Ok(None);
            };
            match decode_copy_data(&raw).map_err(pg_err)? {
                CopyDataMessage::PrimaryKeepalive(ka) => {
                    flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
                    self.last_server_ts_us = self.last_server_ts_us.max(ka.server_ts_us);
                    let mut idle_advance = false;
                    if self.is_idle_no_open_txns() && ka.wal_end > self.received_lsn.max(self.durable_flush_lsn) {
                        self.received_lsn = ka.wal_end;
                        idle_advance = true;
                    }
                    if ka.reply_requested {
                        self.send_status()?;
                    }
                    if idle_advance {
                        return Ok(Some(CdcEvent::Commit {
                            xid: 0,
                            cursor: OpaqueCursor::from_u64(self.received_lsn),
                            commit_ts_ms: pg_ts_us_to_unix_us(ka.server_ts_us) / 1000,
                        }));
                    }
                    return Ok(None);
                }
                CopyDataMessage::XLogData(xlog) => {
                    let prev_max_lsn = self.received_lsn.max(self.durable_flush_lsn);
                    self.received_lsn = self.received_lsn.max(xlog.wal_start);
                    self.last_server_ts_us = self.last_server_ts_us.max(xlog.server_ts_us);
                    let (subxid, msg) = decode_pgoutput_v2(xlog.payload, self.in_stream_xid.is_some())
                        .map_err(pg_err)?;
                    self.handle_pgoutput(subxid, msg, xlog.wal_start, prev_max_lsn)?;
                    if let Some(ev) = self.queued.pop_front() {
                        return Ok(Some(ev));
                    }
                }
            }
        }
    }

    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(lsn) = min_committed.to_u64() {
            self.durable_flush_lsn = self.durable_flush_lsn.max(lsn);
            if self.started {
                self.send_status()?;
            }
        }
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        let key = (spec.id.namespace.clone(), spec.id.name.clone());
        self.tables
            .entry(key)
            .and_modify(|e| e.spec = spec.clone())
            .or_insert_with(|| PgTrackedTable::new(spec.clone()));
        Ok(())
    }
}
