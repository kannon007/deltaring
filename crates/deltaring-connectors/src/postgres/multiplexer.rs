//! Single-WAL `200+` table multiplexer with `200ms` cold-table lease heartbeats and
//! `75% / 88%` credit-based memory backpressure onto one wait-free `rtrb` SPSC ring.
//!
//! Strictly synchronous, deterministic, zero `.await`, zero wall-clock reads, `#![forbid(unsafe_code)]`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use deltaring_core::{CoreError, FrameKind, DeltaBatch};
use deltaring_ring::{
    BackpressureAction, CreditBackpressureController, IdleSourceLeaseTracker, PartitionLeaseConfig,
    RingProducer,
};

use crate::pg_wal::auto_reg::{build_auto_registered_table, AutoRegisterPolicy};
use crate::pg_wal::bridge::PgWalDbLogBridge;
use crate::pg_wal::commit_tx::PreparedBridgeCommit;
use crate::pg_wal::egress_queue::EgressQueue;
use crate::pg_wal::pgoutput::{
    decode_pgoutput, parse_dblog_watermark_scoped, PgOutputMessage, PgRelation,
};
use crate::pg_wal::vnode_scatter::scatter_batch_by_vnode;
use crate::pg_wal::wire::{
    decode_copy_data, encode_standby_status_update, pg_ts_us_to_unix_us, CopyDataMessage,
    PgWalError, StandbyStatusUpdate,
};

/// Registration descriptor for one logical table multiplexed over a shared PostgreSQL WAL stream.
pub struct TableRegistration {
    pub table_id: u32,
    pub namespace: String,
    pub name: String,
    pub rel_id: Option<u32>,
    pub bridge: PgWalDbLogBridge,
}

/// Outcome of feeding a single PostgreSQL CopyData (`'w'` or `'k'`) frame into [`MultiTableWalMultiplexer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IngestOutcome {
    Ingested { pushed_frames: usize, queued_frames: usize, action: BackpressureAction },
    Keepalive { status_reply: Option<[u8; 34]>, action: BackpressureAction },
    BackpressurePaused { action: BackpressureAction },
}

/// Multiplexes `200+` heterogeneous tables (`rel_id -> table_id`) over one shared WAL decoder,
/// `IdleSourceLeaseTracker`, and `CreditBackpressureController` onto a single `rtrb` SPSC ring.
pub struct MultiTableWalMultiplexer {
    tables: BTreeMap<u32, PgWalDbLogBridge>,
    table_names: BTreeMap<u32, (String, String)>,
    name_to_table: HashMap<(String, String), u32>,
    rel_id_to_table: HashMap<u32, u32>,
    auto_register: Option<AutoRegisterPolicy>,
    lease_tracker: IdleSourceLeaseTracker,
    backpressure: CreditBackpressureController,
    egress: EgressQueue,
    active_begin: Option<(u64, i64, u32)>,
    txn_prior_safe_lsn: Option<u64>,
    dirty_tables_in_txn: BTreeSet<u32>,
    received_lsn: u64,
    durable_flush_lsn: u64,
    last_server_ts_us: i64,
    last_watermark_ts: i64,
    current_epoch_id: u64,
}

impl MultiTableWalMultiplexer {
    pub fn new(backpressure: CreditBackpressureController, ring_tx: RingProducer, lease_timeout_ms: u64) -> Self {
        Self {
            tables: BTreeMap::new(), table_names: BTreeMap::new(),
            name_to_table: HashMap::new(), rel_id_to_table: HashMap::new(), auto_register: None,
            lease_tracker: IdleSourceLeaseTracker::new(lease_timeout_ms), backpressure,
            egress: EgressQueue::new(ring_tx), active_begin: None, txn_prior_safe_lsn: None,
            dirty_tables_in_txn: BTreeSet::new(), received_lsn: 0, durable_flush_lsn: 0,
            last_server_ts_us: 0, last_watermark_ts: 0, current_epoch_id: 1,
        }
    }

    /// Opt-in live `CREATE TABLE` auto-registration for unknown `Relation` (`'R'`) messages.
    pub fn with_auto_register(mut self, policy: AutoRegisterPolicy) -> Self {
        self.auto_register = Some(policy);
        self
    }

    /// Registers a table bridge and its idle-source lease monitor (`now_mono_ms`).
    pub fn register_table(&mut self, reg: TableRegistration, now_mono_ms: u64) -> Result<(), PgWalError> {
        let cfg_tid = reg.bridge.dblog().config().table_id;
        if reg.table_id != cfg_tid {
            return Err(PgWalError::Protocol(format!("table registration table_id {} != bridge dblog config table_id {cfg_tid}", reg.table_id)));
        }
        if self.tables.contains_key(&reg.table_id) {
            return Err(PgWalError::Protocol(format!("duplicate table_id {}", reg.table_id)));
        }
        let key = (reg.namespace.clone(), reg.name.clone());
        if self.name_to_table.contains_key(&key) {
            return Err(PgWalError::Protocol(format!("duplicate table {}.{}", reg.namespace, reg.name)));
        }
        let bridge = reg.bridge.with_target_table(reg.namespace, reg.name);
        let cfg = bridge.dblog().config();
        self.lease_tracker.register_partition(PartitionLeaseConfig {
            pipeline_id: cfg.pipeline_id, table_id: reg.table_id, vnode_id: cfg.vnode_id, schema_ver: cfg.schema_ver,
            empty_schema: Arc::clone(bridge.dblog().table_schema()), now_mono_ms, initial_watermark_ts: self.last_watermark_ts,
        });
        self.name_to_table.insert(key.clone(), reg.table_id);
        self.table_names.insert(reg.table_id, key);
        if let Some(rel_id) = reg.rel_id { self.rel_id_to_table.insert(rel_id, reg.table_id); }
        self.tables.insert(reg.table_id, bridge);
        Ok(())
    }

    #[inline] pub fn table(&self, table_id: u32) -> Option<&PgWalDbLogBridge> { self.tables.get(&table_id) }
    #[inline] pub fn table_mut(&mut self, table_id: u32) -> Option<&mut PgWalDbLogBridge> { self.tables.get_mut(&table_id) }
    #[inline] pub fn table_name(&self, table_id: u32) -> Option<(&str, &str)> { self.table_names.get(&table_id).map(|(ns, n)| (ns.as_str(), n.as_str())) }
    pub fn registered_tables(&self) -> Vec<(u32, String, String)> {
        self.table_names.iter().map(|(&id, (ns, n))| (id, ns.clone(), n.clone())).collect()
    }
    /// Returns all registered tables in deterministic `(namespace, name, table_id)` order.
    pub fn registered_table_names(&self) -> Vec<(String, String, u32)> {
        let mut out: Vec<(String, String, u32)> = self
            .table_names
            .iter()
            .map(|(&id, (ns, n))| (ns.clone(), n.clone(), id))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
        out
    }
    #[inline] pub fn table_count(&self) -> usize { self.tables.len() }
    #[inline] pub fn backpressure(&self) -> &CreditBackpressureController { &self.backpressure }
    #[inline] pub fn backpressure_mut(&mut self) -> &mut CreditBackpressureController { &mut self.backpressure }
    #[inline] pub fn received_lsn(&self) -> u64 { self.received_lsn }
    #[inline] pub fn durable_flush_lsn(&self) -> u64 { self.durable_flush_lsn }
    #[inline] pub fn pending_len(&self) -> usize { self.egress.len() }

    /// Explicit control-plane poll of the memory quota monitor (`75%` eviction / `88%` freeze).
    pub fn poll_backpressure(&mut self) -> Result<BackpressureAction, CoreError> { self.backpressure.poll_and_update() }
    /// Drains any spilled frames from `egress` into `ring_tx` in strict FIFO order.
    pub fn flush_pending(&mut self) -> usize { self.egress.flush(&mut self.backpressure) }
    /// Enqueues an external control frame (e.g., `EpochBarrier`) preserving strict FIFO order.
    pub fn push_control_frame(&mut self, frame: DeltaBatch) -> bool { self.egress.enqueue(&mut self.backpressure, frame, None, false) }

    /// Emits broadcast `WatermarkHeartbeat` frames for all tables silent beyond `lease_timeout_ms`.
    pub fn tick_idle_heartbeats(&mut self, now_mono_ms: u64) -> usize {
        let hbs = self.lease_tracker.emit_due_broadcast_heartbeats(now_mono_ms, self.last_watermark_ts, self.current_epoch_id);
        let count = hbs.len();
        for hb in hbs { self.egress.enqueue(&mut self.backpressure, hb, None, false); }
        count
    }

    /// Advances `durable_flush_lsn` safely after downstream `EpochBarrier` durability, never
    /// exceeding `received_lsn`, un-drained pending Data frames, or open DBLog `[LW, HW]` windows.
    pub fn confirm_epoch_durable(&mut self, lsn: u64, next_epoch_id: u64) {
        let mut safe_lsn = lsn.min(self.received_lsn);
        if self.active_begin.is_some() {
            if let Some(txn_lsn) = self.txn_prior_safe_lsn { safe_lsn = safe_lsn.min(txn_lsn); }
        }
        if let Some(p_lsn) = self.egress.min_prior_safe_lsn() { safe_lsn = safe_lsn.min(p_lsn); }
        for bridge in self.tables.values() {
            if bridge.dblog().checkpoint_cursor().is_err() {
                safe_lsn = safe_lsn.min(bridge.dblog().cursor().confirmed_lsn);
            }
        }
        self.durable_flush_lsn = self.durable_flush_lsn.max(safe_lsn);
        self.current_epoch_id = next_epoch_id;
        for bridge in self.tables.values_mut() {
            bridge.dblog_mut().set_epoch_id(next_epoch_id);
            bridge.confirm_epoch_durable(safe_lsn);
        }
    }

    /// Processes a single PostgreSQL CopyData (`'w'` or `'k'`) frame.
    pub fn on_copy_data(&mut self, frame: &[u8], now_mono_ms: u64) -> Result<IngestOutcome, PgWalError> {
        let action = self.backpressure.poll_on_ingest()?;
        self.egress.flush(&mut self.backpressure);

        match decode_copy_data(frame)? {
            CopyDataMessage::PrimaryKeepalive(ka) => {
                debug_assert!(self.backpressure.allow_keepalive_ack());
                self.last_server_ts_us = self.last_server_ts_us.max(ka.server_ts_us);
                self.last_watermark_ts = self.last_watermark_ts.max(pg_ts_us_to_unix_us(ka.server_ts_us));
                let status_reply = ka.reply_requested.then(|| {
                    encode_standby_status_update(&StandbyStatusUpdate {
                        write_lsn: self.received_lsn,
                        flush_lsn: self.durable_flush_lsn,
                        apply_lsn: self.durable_flush_lsn,
                        client_ts_us: self.last_server_ts_us,
                        reply: false,
                    })
                });
                Ok(IngestOutcome::Keepalive { status_reply, action })
            }
            CopyDataMessage::XLogData(xlog) => {
                if !self.egress.is_empty() || !self.backpressure.try_acquire_credit() {
                    return Ok(IngestOutcome::BackpressurePaused { action });
                }
                match self.ingest_xlog(xlog.wal_start, xlog.server_ts_us, xlog.payload, now_mono_ms) {
                    Ok((pushed_frames, queued_frames)) => {
                        Ok(IngestOutcome::Ingested { pushed_frames, queued_frames, action })
                    }
                    Err(e) => {
                        self.backpressure.release_credit();
                        Err(e)
                    }
                }
            }
        }
    }

    fn ingest_xlog(
        &mut self,
        wal_start: u64,
        server_ts_us: i64,
        payload: &[u8],
        now_mono_ms: u64,
    ) -> Result<(usize, usize), PgWalError> {
        let msg = decode_pgoutput(payload)?;
        if matches!(
            msg,
            PgOutputMessage::Insert { .. }
                | PgOutputMessage::Update { .. }
                | PgOutputMessage::Delete { .. }
                | PgOutputMessage::Truncate { .. }
                | PgOutputMessage::Commit { .. }
        ) && self.active_begin.is_none()
        {
            return Err(PgWalError::Protocol("DML/Commit outside Begin".into()));
        }

        let (prior_lsn, prev_ts, prev_wm) = (self.received_lsn, self.last_server_ts_us, self.last_watermark_ts);
        let commit_safe_lsn = self.txn_prior_safe_lsn;

        let raw_frames = match self.route_pgoutput(msg, prior_lsn, now_mono_ms) {
            Ok(frames) => frames,
            Err(e) => {
                self.received_lsn = prior_lsn;
                self.last_server_ts_us = prev_ts;
                self.last_watermark_ts = prev_wm;
                return Err(e);
            }
        };
        let mut expanded: Vec<DeltaBatch> = Vec::with_capacity(raw_frames.len());
        let mut scatter_wm = self.last_watermark_ts.max(pg_ts_us_to_unix_us(server_ts_us));
        for (table_id, mut batch) in raw_frames {
            batch.envelope.epoch_id = self.current_epoch_id;
            if batch.envelope.kind == FrameKind::Data {
                let tbl = self.tables.get(&table_id)
                    .ok_or_else(|| PgWalError::Protocol(format!("unknown table_id {table_id}")))?;
                let pks = tbl.dblog().planner().encode_batch_pks(&batch.payload)?;
                let lease_vnode = tbl.dblog().config().vnode_id;
                let wm = batch.envelope.watermark_ts;
                self.lease_tracker.record_data_arrival(table_id, lease_vnode, now_mono_ms, wm);
                scatter_wm = scatter_wm.max(wm);
                expanded.extend(scatter_batch_by_vnode(batch, &pks, table_id)?);
            } else {
                batch.envelope.table_id = table_id;
                expanded.push(batch);
            }
        }
        self.received_lsn = self.received_lsn.max(wal_start);
        self.last_server_ts_us = self.last_server_ts_us.max(server_ts_us);
        self.last_watermark_ts = scatter_wm;
        if expanded.is_empty() {
            self.backpressure.release_credit();
            return Ok((0, 0));
        }

        let frame_safe_lsn = commit_safe_lsn.map_or(prior_lsn, |txn_lsn| txn_lsn.min(prior_lsn));
        let total = expanded.len();
        let (mut pushed, mut queued) = (0usize, 0usize);
        for (idx, frame) in expanded.into_iter().enumerate() {
            let safe_lsn = matches!(frame.envelope.kind, FrameKind::Data | FrameKind::SchemaEvolution)
                .then_some(frame_safe_lsn);
            if self.egress.enqueue(&mut self.backpressure, frame, safe_lsn, idx + 1 == total) {
                pushed += 1;
            } else {
                queued += 1;
            }
        }
        Ok((pushed, queued))
    }

    fn route_pgoutput(
        &mut self,
        msg: PgOutputMessage<'_>,
        prior_lsn: u64,
        now_mono_ms: u64,
    ) -> Result<Vec<(u32, DeltaBatch)>, PgWalError> {
        match msg {
            PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
                if let Some((_, _, orphan_xid)) = self.active_begin.take() {
                    self.txn_prior_safe_lsn = None;
                    for tid in std::mem::take(&mut self.dirty_tables_in_txn) {
                        if let Some(b) = self.tables.get_mut(&tid) { b.on_abort(u64::from(orphan_xid))?; }
                    }
                }
                self.active_begin = Some((final_lsn, commit_ts_us, xid));
                self.txn_prior_safe_lsn = Some(prior_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.last_watermark_ts = self.last_watermark_ts.max(pg_ts_us_to_unix_us(commit_ts_us));
                Ok(Vec::new())
            }
            PgOutputMessage::Relation(rel) => {
                let tid = match self.name_to_table.get(&(rel.namespace.clone(), rel.name.clone())).copied()
                    .or_else(|| self.rel_id_to_table.get(&rel.rel_id).copied())
                {
                    Some(id) => id,
                    None => match self.auto_register_relation(&rel, now_mono_ms)? {
                        Some(id) => id,
                        None => return Ok(Vec::new()),
                    },
                };
                self.rel_id_to_table.insert(rel.rel_id, tid);
                let fs = self.tables.get_mut(&tid).expect("table").on_pgoutput(PgOutputMessage::Relation(rel))?;
                Ok(fs.into_iter().map(|f| (tid, f)).collect())
            }
            PgOutputMessage::Insert { rel_id, .. }
            | PgOutputMessage::Update { rel_id, .. }
            | PgOutputMessage::Delete { rel_id, .. } => {
                let Some(&table_id) = self.rel_id_to_table.get(&rel_id) else { return Ok(Vec::new()); };
                self.ensure_table_begun(table_id)?;
                let fs = self.tables.get_mut(&table_id).expect("table").on_pgoutput(msg)?;
                Ok(fs.into_iter().map(|f| (table_id, f)).collect())
            }
            PgOutputMessage::Truncate { options, rel_ids } => {
                let mut seen = BTreeSet::new();
                for &rid in &rel_ids {
                    let Some(&tid) = self.rel_id_to_table.get(&rid) else { continue; };
                    if !seen.insert(tid) { continue; }
                    self.ensure_table_begun(tid)?;
                    let _ = self.tables.get_mut(&tid).expect("table")
                        .on_pgoutput(PgOutputMessage::Truncate { options, rel_ids: vec![rid] })?;
                }
                Ok(Vec::new())
            }
            PgOutputMessage::Origin { .. } | PgOutputMessage::Type { .. } => Ok(Vec::new()),
            PgOutputMessage::Message { flags, lsn, prefix, content } => {
                let Some(wm) = parse_dblog_watermark_scoped(prefix, content)? else { return Ok(Vec::new()); };
                let target_tid = match wm.table_id {
                    Some(tid) if self.tables.contains_key(&tid) => tid,
                    Some(_) => return Ok(Vec::new()),
                    None if self.tables.len() > 1 => return Err(PgWalError::Protocol(format!(
                        "unscoped DBLog watermark received with {} registered tables; use T:<table_id>:LOW|HIGH:<chunk_id>",
                        self.tables.len()
                    ))),
                    None => match self.tables.keys().next() { Some(&tid) => tid, None => return Ok(Vec::new()) },
                };
                if (flags & 1) != 0 && self.active_begin.is_some() { self.ensure_table_begun(target_tid)?; }
                let fs = self.tables.get_mut(&target_tid).expect("table")
                    .on_pgoutput(PgOutputMessage::Message { flags, lsn, prefix, content })?;
                Ok(fs.into_iter().map(|f| (target_tid, f)).collect())
            }
            PgOutputMessage::Commit { flags: _, commit_lsn, end_lsn, commit_ts_us } => {
                let mut prepared: Vec<(u32, PreparedBridgeCommit)> = Vec::with_capacity(self.dirty_tables_in_txn.len());
                for &tid in &self.dirty_tables_in_txn {
                    if let Some(b) = self.tables.get(&tid) { prepared.push((tid, b.prepare_commit(commit_lsn, end_lsn, commit_ts_us)?)); }
                }
                let mut frames = Vec::new();
                for (tid, plan) in prepared {
                    if let Some(b) = self.tables.get_mut(&tid) { frames.extend(b.apply_prepared_commit(plan).into_iter().map(|f| (tid, f))); }
                }
                self.dirty_tables_in_txn.clear();
                self.active_begin = None;
                self.txn_prior_safe_lsn = None;
                self.received_lsn = self.received_lsn.max(end_lsn.max(commit_lsn));
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                self.last_watermark_ts = self.last_watermark_ts.max(pg_ts_us_to_unix_us(commit_ts_us));
                Ok(frames)
            }
            PgOutputMessage::StreamStart { .. }
            | PgOutputMessage::StreamStop
            | PgOutputMessage::StreamCommit { .. }
            | PgOutputMessage::StreamAbort { .. } => Err(PgWalError::Protocol(
                "pgoutput v2 streaming messages require PgMultiplexedCdcStream".into(),
            )),
        }
    }

    fn auto_register_relation(&mut self, rel: &PgRelation, now_mono_ms: u64) -> Result<Option<u32>, PgWalError> {
        let Some(mut policy) = self.auto_register.take() else { return Ok(None); };
        let built = build_auto_registered_table(
            &mut policy, rel, &self.tables, self.current_epoch_id, self.durable_flush_lsn,
        );
        self.auto_register = Some(policy);
        let Some(reg) = built? else { return Ok(None); };
        let table_id = reg.table_id;
        self.register_table(reg, now_mono_ms)?;
        Ok(Some(table_id))
    }

    fn ensure_table_begun(&mut self, table_id: u32) -> Result<(), PgWalError> {
        if !self.dirty_tables_in_txn.contains(&table_id) {
            if let Some((final_lsn, commit_ts_us, xid)) = self.active_begin {
                if let Some(bridge) = self.tables.get_mut(&table_id) {
                    let _ = bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn, commit_ts_us, xid })?;
                }
            }
            self.dirty_tables_in_txn.insert(table_id);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use deltaring_ring::{create_spsc_ring, AtomicQuotaTracker, MemoryQuotaMonitor};

    use super::*;
    use crate::pg_wal::pgoutput::{encode_pgoutput, PgColumn, TupleField};
    use crate::pg_wal::wire::{encode_xlog_data, XLogData};

    fn wrap(lsn: u64, msg: &PgOutputMessage<'_>) -> Vec<u8> {
        let p = encode_pgoutput(msg);
        encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + p.len() as u64, server_ts_us: 1_000, payload: &p })
    }

    #[test]
    fn multiplexer_truncate_fanout_origin_type_and_opt_in_auto_register() {
        let quota = Arc::new(AtomicQuotaTracker::new(1_000_000));
        let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 16);
        let (tx, mut rx) = create_spsc_ring(64);
        let mut mux_off = MultiTableWalMultiplexer::new(bp, tx, 200);
        let rel_new = PgRelation {
            rel_id: 500, namespace: "biz".into(), name: "live_tbl".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        };
        // Off by default: unknown Relation ignored
        mux_off.on_copy_data(&wrap(10, &PgOutputMessage::Relation(rel_new.clone())), 0).unwrap();
        assert_eq!(mux_off.table_count(), 0);

        // Opt-in auto-register + Origin/Type + 0-col ignore + Truncate fanout
        let quota2 = Arc::new(AtomicQuotaTracker::new(1_000_000));
        let bp2 = CreditBackpressureController::new(quota2 as Arc<dyn MemoryQuotaMonitor>, None, 16);
        let (tx2, mut rx2) = create_spsc_ring(64);
        let mut mux = MultiTableWalMultiplexer::new(bp2, tx2, 200)
            .with_auto_register(AutoRegisterPolicy::new(7, 100).with_schema_filter(vec!["biz".into()]));
        mux.on_copy_data(&wrap(10, &PgOutputMessage::Origin { commit_lsn: 10, name: "o" }), 0).unwrap();
        mux.on_copy_data(&wrap(20, &PgOutputMessage::Type { type_oid: 25000, namespace: "biz", name: "t" }), 0).unwrap();
        // Schema outside schema_filter is ignored
        let filtered_rel = PgRelation {
            rel_id: 499, namespace: "other".into(), name: "ignored".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        };
        mux.on_copy_data(&wrap(25, &PgOutputMessage::Relation(filtered_rel)), 0).unwrap();
        assert_eq!(mux.table_count(), 0);
        // 0-column table safely ignored
        let empty_rel = PgRelation { rel_id: 501, namespace: "biz".into(), name: "empty".into(), replica_identity: b'd', columns: vec![] };
        mux.on_copy_data(&wrap(30, &PgOutputMessage::Relation(empty_rel)), 0).unwrap();
        assert_eq!(mux.table_count(), 0);
        // Truncate outside Begin rejected
        assert!(mux.on_copy_data(&wrap(35, &PgOutputMessage::Truncate { options: 0, rel_ids: vec![500] }), 0).is_err());

        // Live CREATE TABLE + INSERT + TRUNCATE inside txns (even when received_lsn == end_lsn!)
        mux.on_copy_data(&wrap(100, &PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 1000, xid: 1 }), 10).unwrap();
        mux.on_copy_data(&wrap(100, &PgOutputMessage::Relation(rel_new)), 10).unwrap();
        assert_eq!(mux.table_name(100), Some(("biz", "live_tbl")));
        assert_eq!(mux.registered_tables(), vec![(100, "biz".to_string(), "live_tbl".to_string())]);
        assert_eq!(mux.registered_table_names(), vec![("biz".to_string(), "live_tbl".to_string(), 100)]);
        assert!(mux.table(100).unwrap().dblog().cursor().backfill_complete);
        assert_eq!(mux.table(100).unwrap().dblog().cursor().confirmed_lsn, 0, "must init from durable_flush_lsn, not received_lsn");
        mux.on_copy_data(&wrap(100, &PgOutputMessage::Insert { rel_id: 500, tuple: vec![TupleField::Text(b"42")] }), 10).unwrap();
        mux.on_copy_data(&wrap(100, &PgOutputMessage::Truncate { options: 1, rel_ids: vec![999, 500] }), 10).unwrap();
        mux.on_copy_data(&wrap(100, &PgOutputMessage::Commit { flags: 0, commit_lsn: 100, end_lsn: 100, commit_ts_us: 1000 }), 10).unwrap();
        assert_eq!(mux.table(100).unwrap().truncate_count(), 1);
        assert!(rx2.try_pop().is_some(), "first commit must NOT be dropped when received_lsn == end_lsn");
        assert!(rx.try_pop().is_none());

        // Keyless table (no flags&1) falls back to all columns and avoids existing table_id collisions
        let keyless_rel = PgRelation {
            rel_id: 502, namespace: "biz".into(), name: "a_keyless".into(), replica_identity: b'f',
            columns: vec![
                PgColumn { flags: 0, name: "k1".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "v1".into(), type_oid: 23, atttypmod: -1 },
            ],
        };
        mux.on_copy_data(&wrap(110, &PgOutputMessage::Relation(keyless_rel)), 20).unwrap();
        assert_eq!(mux.table(101).unwrap().dblog().config().pk_columns, vec!["k1", "v1"]);
        assert_eq!(
            mux.registered_table_names(),
            vec![
                ("biz".to_string(), "a_keyless".to_string(), 101),
                ("biz".to_string(), "live_tbl".to_string(), 100),
            ]
        );
    }

    #[test]
    fn auto_register_skips_preexisting_table_id_without_collision() {
        use deltaring_connector::dblog::{DbLogConfig, DbLogCursor, DbLogWatermarkMachine};

        let quota = Arc::new(AtomicQuotaTracker::new(1_000_000));
        let bp = CreditBackpressureController::new(quota as Arc<dyn MemoryQuotaMonitor>, None, 16);
        let (tx, _rx) = create_spsc_ring(64);
        let mut mux = MultiTableWalMultiplexer::new(bp, tx, 200)
            .with_auto_register(AutoRegisterPolicy::new(7, 100));

        let pre_rel = PgRelation {
            rel_id: 600, namespace: "public".into(), name: "pre".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        };
        let cfg = DbLogConfig {
            pipeline_id: 7, table_id: 100, vnode_id: 0, schema_ver: 1, epoch_id: 1,
            pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 1024,
            initial_chunk_rows: 64, target_chunk_bytes: 65_536, target_chunk_delta_ts: 1_000,
        };
        let mut cursor = DbLogCursor::initial(100, 64);
        cursor.backfill_complete = true;
        let bridge = PgWalDbLogBridge::new(
            DbLogWatermarkMachine::from_cursor(cfg, pre_rel.to_arrow_schema().unwrap(), cursor).unwrap(),
        );
        mux.register_table(
            TableRegistration { table_id: 100, namespace: "public".into(), name: "pre".into(), rel_id: Some(600), bridge },
            0,
        ).unwrap();

        let dyn_rel = PgRelation {
            rel_id: 601, namespace: "public".into(), name: "dyn".into(), replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        };
        mux.on_copy_data(&wrap(10, &PgOutputMessage::Relation(dyn_rel)), 5).unwrap();
        assert_eq!(mux.table_name(100), Some(("public", "pre")));
        assert_eq!(mux.table_name(101), Some(("public", "dyn")));
        assert_eq!(
            mux.registered_table_names(),
            vec![
                ("public".to_string(), "dyn".to_string(), 101),
                ("public".to_string(), "pre".to_string(), 100),
            ]
        );
    }
}
