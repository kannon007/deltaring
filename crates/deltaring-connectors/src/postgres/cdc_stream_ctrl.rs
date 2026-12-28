//! Control-plane helpers for [`PgMultiplexedCdcStream`]: sticky in-stream text-mode downgrade
//! on non-standard binary OIDs and downstream-confirmed schema tracking across concurrent/aborted
//! `pgoutput` v2 streamed transactions.

#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

use deltaring_connector::{CdcEvent, ConnectorError, OpaqueCursor, TableSpec};

use crate::pg_wal::cdc_stream::PgMultiplexedCdcStream;
use crate::pg_wal::cdc_stream_batch::{
    dispatch_delete, dispatch_insert, dispatch_update, flush_pending_wal,
};
use crate::pg_wal::cdc_stream_dml::{pg_err, PgTrackedTable};
use crate::pg_wal::cdc_stream_meta::{ensure_pg_meta_client, ensure_pg_slot, is_pg_disconnect_err};
use crate::pg_wal::client::PgReplicationClient;
use crate::pg_wal::pg_copy_binary::schema_supports_binary_wal;
use crate::pg_wal::pgoutput::{
    decode_pgoutput_v2_scratch, with_resolved_fields, OldTupleKind, OldTupleRef, PgOutputDecoded,
    TupleField,
};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::toast_cache::{
    shed_other_txns_for_budget, staged_upsert_bytes, StagedToastOp, MAX_STAGED_TOAST_BYTES,
};
use crate::pg_wal::wire::{encode_standby_status_update, StandbyStatusUpdate};

/// Stages a TOAST cache mutation for `xid` (or applies immediately when `xid` is `None`) in
/// $O(1)$ time with strict `MAX_STAGED_TOAST_BYTES` (`4 MiB`) memory bounding.
///
/// Single-row `Upsert` payloads larger than `MAX_STAGED_TOAST_BYTES` downgrade to `Evict(pk)`
/// only if `pk` is currently cached; cumulative per-table overflow collapses the transaction's
/// `TxnStagedToast` immediately to `cleared_all = true` (0 B) so large transactions stay $O(1)$.
pub(super) fn stage_toast(
    entry: &mut PgTrackedTable,
    xid: Option<u64>,
    subxid: Option<u64>,
    op: StagedToastOp,
) {
    let Some(x) = xid else {
        match op {
            StagedToastOp::Upsert(k, r) => entry.toast_cache.insert(k, r),
            StagedToastOp::Evict(k) => { let _ = entry.toast_cache.remove(&k); }
            StagedToastOp::ClearAll => entry.toast_cache.clear(),
        }
        return;
    };
    match op {
        StagedToastOp::Evict(ref pk) if entry.resolve_cached_ref(Some(x), pk).is_none() => return,
        StagedToastOp::Upsert(pk, row) if staged_upsert_bytes(&pk, &row) > MAX_STAGED_TOAST_BYTES => {
            if entry.resolve_cached_ref(Some(x), &pk).is_some() {
                stage_toast(entry, Some(x), subxid, StagedToastOp::Evict(pk));
            }
            return;
        }
        _ => {}
    }
    let txn = entry.staged_toast.entry(x).or_default();
    let before = txn.approx_bytes();
    match op {
        StagedToastOp::ClearAll => txn.stage_clear_all(subxid),
        StagedToastOp::Evict(pk) => txn.stage_evict(subxid, pk),
        StagedToastOp::Upsert(pk, row) => txn.stage_upsert(subxid, pk, row),
    }
    let next_total = entry.staged_toast_bytes.saturating_sub(before).saturating_add(txn.approx_bytes());
    if next_total > MAX_STAGED_TOAST_BYTES {
        let target = txn.approx_bytes().saturating_sub(next_total - MAX_STAGED_TOAST_BYTES);
        txn.evict_to_target(subxid, target);
        let cur_total = entry.staged_toast_bytes.saturating_sub(before).saturating_add(txn.approx_bytes());
        if cur_total > MAX_STAGED_TOAST_BYTES {
            let freed = shed_other_txns_for_budget(&mut entry.staged_toast, x, cur_total - MAX_STAGED_TOAST_BYTES);
            let after_shed = cur_total.saturating_sub(freed);
            if after_shed > MAX_STAGED_TOAST_BYTES {
                let txn_mut = entry.staged_toast.entry(x).or_default();
                let x_before = txn_mut.approx_bytes();
                txn_mut.collapse_to_clear_all();
                entry.staged_toast_bytes = after_shed.saturating_sub(x_before);
            } else {
                entry.staged_toast_bytes = after_shed;
            }
        } else {
            entry.staged_toast_bytes = cur_total;
        }
    } else {
        entry.staged_toast_bytes = next_total;
    }
}

impl PgTrackedTable {
    pub(super) fn clear_pending_schema(&mut self) {
        self.pending_schema_spec = None;
        self.pending_schema_emitted.clear();
    }

    pub(super) fn record_pending_schema(
        &mut self,
        spec: TableSpec,
        xid: Option<u64>,
        subxid: Option<u64>,
    ) {
        if let Some(tx) = xid {
            self.pending_schema_spec = Some(spec);
            self.pending_schema_emitted.clear();
            self.pending_schema_emitted.insert(tx, subxid);
        } else {
            self.clear_pending_schema();
        }
    }

    pub(super) fn take_pending_schema_event(
        &mut self, xid: Option<u64>, subxid: Option<u64>, cursor: OpaqueCursor,
    ) -> Option<CdcEvent> {
        if let Some(tx) = xid {
            let spec = self.pending_schema_spec.as_ref()?;
            if self.pending_schema_emitted.contains_key(&tx) { return None; }
            self.pending_schema_emitted.insert(tx, subxid);
            Some(CdcEvent::SchemaChanged { xid: Some(tx), table: spec.id.clone(), new_spec: spec.clone(), cursor })
        } else {
            let spec = self.pending_schema_spec.take()?;
            self.pending_schema_emitted.clear();
            Some(CdcEvent::SchemaChanged { xid: None, table: spec.id.clone(), new_spec: spec, cursor })
        }
    }
}

impl PgMultiplexedCdcStream {
    pub(super) fn with_meta_query_retry<T>(
        &mut self,
        mut op: impl FnMut(&mut PgQueryClient) -> Result<T, ConnectorError>,
    ) -> Result<T, ConnectorError> {
        ensure_pg_meta_client(&mut self.meta, &self.cfg)?;
        match op(&mut self.meta) {
            Ok(v) => Ok(v),
            Err(e) if self.meta.is_closed() || is_pg_disconnect_err(&e) => {
                self.meta = PgQueryClient::connect(&self.cfg).map_err(pg_err)?;
                op(&mut self.meta)
            }
            Err(e) => Err(e),
        }
    }

    pub(super) fn flush_pending_begin_and_cross_txn(&mut self) -> Result<(), ConnectorError> {
        self.cross_txn.flush_committed(&mut self.queued)?;
        if let Some(beg) = self.pending_regular_begin.take() {
            self.queued.push_back(beg);
        }
        Ok(())
    }

    pub(super) fn flush_before_new_events(&mut self, before_len: usize) -> Result<(), ConnectorError> {
        if self.queued.len() > before_len {
            let tail: Vec<CdcEvent> = self.queued.drain(before_len..).collect();
            self.flush_pending_begin_and_cross_txn()?;
            self.queued.extend(tail);
        }
        Ok(())
    }

    pub(super) fn send_status(&mut self) -> Result<(), ConnectorError> {
        let su = StandbyStatusUpdate {
            write_lsn: self.received_lsn.max(self.durable_flush_lsn),
            flush_lsn: self.durable_flush_lsn,
            apply_lsn: self.durable_flush_lsn,
            client_ts_us: self.last_server_ts_us,
            reply: false,
        };
        let Some(repl) = self.repl.as_mut() else {
            return Err(ConnectorError::Transport("PostgreSQL replication client is disconnected".into()));
        };
        repl.send_standby_status_update(&encode_standby_status_update(&su)).map_err(pg_err)
    }

    pub(super) fn maybe_switch_stream_subxid(&mut self, subxid_opt: Option<u32>) -> Result<(), ConnectorError> {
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

    pub(super) fn ensure_pgoutput_cdc_supported(&self) -> Result<(), ConnectorError> {
        let caps = self.repl.as_ref().map_or_else(|| self.meta.capabilities(), PgReplicationClient::capabilities);
        if !caps.supports_pgoutput_cdc() {
            return Err(ConnectorError::PreflightRejected(format!(
                "PostgreSQL pgoutput CDC requires PostgreSQL >= 10 (detected '{}' / {})",
                caps.server_version, caps.server_version_num
            )));
        }
        Ok(())
    }

    pub(super) fn start_replication_if_needed(&mut self) -> Result<(), ConnectorError> {
        if self.started { return Ok(()); }
        self.ensure_pgoutput_cdc_supported()?;
        let (slot, create_slot) = (self.slot_name.clone(), self.create_slot);
        let slot_lsn = self.with_meta_query_retry(|m| ensure_pg_slot(m, &slot, create_slot))?.unwrap_or(0);
        if self.start_lsn == 0 {
            self.start_lsn = slot_lsn;
            self.last_committed_end_lsn = self.last_committed_end_lsn.max(self.start_lsn);
        }
        let binary_supported = self.repl.as_ref()
            .map_or_else(|| self.meta.capabilities().supports_pgoutput_binary, |r| r.capabilities().supports_pgoutput_binary);
        let binary_ok = binary_supported && !self.force_text_mode
            && !self.tables.is_empty()
            && self.tables.values().all(|t| schema_supports_binary_wal(&t.spec.schema));
        if let Some(mut repl) = self.repl.take() {
            let _v2 = repl.start_logical_replication_v2_with_binary(
                &self.slot_name, self.start_lsn, &[self.publication.as_str()], self.streaming_v2, binary_ok,
            ).map_err(pg_err)?;
            self.binary_active = repl.is_binary_active();
            self.repl = Some(repl);
            self.started = true;
            self.last_heartbeat_at = Instant::now();
            Ok(())
        } else {
            self.reconnect_repl_and_start(self.start_lsn, binary_ok)
        }
    }

    /// Connects a fresh replication socket and enters `START_REPLICATION` at `start_lsn`,
    /// briefly retrying if PostgreSQL is still tearing down the previous walsender on the slot.
    pub(super) fn reconnect_repl_and_start(&mut self, start_lsn: u64, binary: bool) -> Result<(), ConnectorError> {
        let mut last_err: Option<ConnectorError> = None;
        for attempt in 0..6u32 {
            if attempt > 0 { std::thread::sleep(Duration::from_millis(25)); }
            let mut client = PgReplicationClient::connect(&self.cfg).map_err(pg_err)?;
            match client.start_logical_replication_v2_with_binary(
                &self.slot_name, start_lsn, &[self.publication.as_str()], self.streaming_v2, binary,
            ) {
                Ok(_v2_active) => {
                    self.binary_active = client.is_binary_active();
                    self.repl = Some(client);
                    self.started = true;
                    self.last_heartbeat_at = Instant::now();
                    return Ok(());
                }
                Err(e) => {
                    let msg = e.to_string();
                    let _ = client.close();
                    if msg.contains("is active for PID") || msg.contains("55006") { last_err = Some(pg_err(e)); continue; }
                    return Err(pg_err(e));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("PostgreSQL replication slot remained active during text-mode reconnect".into())))
    }

    /// Performs an in-stream sticky downgrade from `binary 'true'` to text mode (`binary = false`),
    /// aborting open in-flight txns, clearing wire-session metadata, and reconnecting `self.repl`
    /// in-place from `last_committed_end_lsn.max(durable_flush_lsn).max(start_lsn)` (or
    /// `received_lsn` when idle during `register_table_schema`).
    pub(super) fn downgrade_to_text_mode(
        &mut self,
        resume_from_received_if_idle: bool,
    ) -> Result<(), ConnectorError> {
        let was_idle = self.is_idle_no_open_txns();
        self.cross_txn.flush_committed(&mut self.queued)?;
        self.pending_wal = None;
        if let Some(xid) = self.active_regular_xid.take() {
            self.cross_txn.on_abort(xid, &mut self.queued)?;
            self.pending_regular_begin = None;
            for t in self.tables.values_mut() {
                t.abort_xid(xid);
            }
            self.queued.push_back(CdcEvent::Abort { xid });
        }
        self.in_stream_xid = None;
        self.current_stream_subxid = None;
        for xid in std::mem::take(&mut self.open_stream_xids) {
            self.cross_txn.on_abort(xid, &mut self.queued)?;
            for t in self.tables.values_mut() {
                t.abort_xid(xid);
            }
            self.queued.push_back(CdcEvent::Abort { xid });
        }
        self.rel_to_key.clear();
        self.rel_meta.clear();
        self.rel_is_child.clear();
        for t in self.tables.values_mut() {
            t.rel_id = None;
            // Preserve `t.active_rel` alongside retained `t.toast_cache` so post-reconnect `'R'`
            // accurately remaps cached columns; `rel_to_key` is cleared so no pre-`'R'` DML runs.
            t.staged_toast.clear();
            t.staged_toast_bytes = 0;
        }
        let base_lsn = self
            .last_committed_end_lsn
            .max(self.durable_flush_lsn)
            .max(self.start_lsn);
        let resume_lsn = if resume_from_received_if_idle && was_idle {
            self.received_lsn.max(base_lsn)
        } else {
            base_lsn
        };
        if let Some(old) = self.repl.take() {
            let _ = old.close();
        }
        self.binary_active = false;
        self.force_text_mode = true;
        self.started = false;
        self.start_lsn = self.start_lsn.max(resume_lsn);
        self.received_lsn = resume_lsn;
        self.reconnect_repl_and_start(resume_lsn, false)
    }

    /// Ensures any unconfirmed mid-txn schema evolution on `rel_id`'s tracked table is emitted
    /// once per active transaction BEFORE its first `Data` event.
    pub(super) fn maybe_emit_pending_schema_for_rel(
        &mut self,
        rel_id: u32,
        eff_xid: Option<u64>,
        eff_sub: Option<u64>,
        cur: OpaqueCursor,
    ) -> Result<(), ConnectorError> {
        let Some(key) = self.rel_to_key.get(&rel_id) else {
            return Ok(());
        };
        let Some(entry) = self.tables.get_mut(key) else {
            return Ok(());
        };
        let Some(sc_ev) = entry.take_pending_schema_event(eff_xid, eff_sub, cur) else {
            return Ok(());
        };
        let before = self.queued.len();
        flush_pending_wal(&mut self.pending_wal, self.pipeline_id, &mut self.queued)?;
        self.flush_before_new_events(before)?;
        self.cross_txn.on_ddl_or_truncate(&mut self.queued)?;
        if let Some(beg) = self.pending_regular_begin.take() {
            self.queued.push_back(beg);
        }
        self.queued.push_back(sc_ev);
        Ok(())
    }

    pub(super) fn dispatch_dml_insert(&mut self, rel_id: u32, eff_xid: Option<u64>, eff_sub: Option<u64>, tuple: &[TupleField<'_>], cur: OpaqueCursor) -> Result<(), ConnectorError> {
        self.maybe_emit_pending_schema_for_rel(rel_id, eff_xid, eff_sub, cur.clone())?;
        let before = self.queued.len();
        dispatch_insert(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, tuple, cur)?;
        self.flush_before_new_events(before)
    }

    pub(super) fn dispatch_dml_update(&mut self, rel_id: u32, eff_xid: Option<u64>, eff_sub: Option<u64>, old_tuple: Option<OldTupleRef<'_>>, new_tuple: &[TupleField<'_>], cur: OpaqueCursor) -> Result<(), ConnectorError> {
        self.maybe_emit_pending_schema_for_rel(rel_id, eff_xid, eff_sub, cur.clone())?;
        let before = self.queued.len();
        dispatch_update(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, old_tuple, new_tuple, cur)?;
        self.flush_before_new_events(before)
    }

    pub(super) fn dispatch_dml_delete(&mut self, rel_id: u32, eff_xid: Option<u64>, eff_sub: Option<u64>, old_tuple: OldTupleRef<'_>, cur: OpaqueCursor) -> Result<(), ConnectorError> {
        self.maybe_emit_pending_schema_for_rel(rel_id, eff_xid, eff_sub, cur.clone())?;
        let before = self.queued.len();
        dispatch_delete(&mut self.pending_wal, &mut self.tables, &self.rel_to_key, &self.rel_meta, self.pipeline_id, self.last_server_ts_us, eff_xid, eff_sub, &mut self.queued, rel_id, old_tuple, cur)?;
        self.flush_before_new_events(before)
    }

    pub(super) fn handle_xlog_payload(&mut self, payload: &[u8], wal_start: u64, prev_max_lsn: u64) -> Result<(), ConnectorError> {
        let mut scratch = std::mem::take(&mut self.pgout_scratch);
        let dec = decode_pgoutput_v2_scratch(payload, self.in_stream_xid.is_some(), &mut scratch);
        let res = match dec {
            Err(e) => Err(pg_err(e)),
            Ok((subxid, PgOutputDecoded::Other(msg))) => self.handle_pgoutput(subxid, msg, wal_start, prev_max_lsn),
            Ok((subxid, PgOutputDecoded::Insert { rel_id })) => {
                self.maybe_switch_stream_subxid(subxid)?;
                let (x, s, cur) = (self.effective_xid(), self.effective_subxid(), OpaqueCursor::from_u64(wal_start));
                with_resolved_fields(payload, &scratch.new_tuple, |t| self.dispatch_dml_insert(rel_id, x, s, t, cur))
            }
            Ok((subxid, PgOutputDecoded::Update { rel_id, old_kind })) => {
                self.maybe_switch_stream_subxid(subxid)?;
                let (x, s, cur) = (self.effective_xid(), self.effective_subxid(), OpaqueCursor::from_u64(wal_start));
                match old_kind {
                    None => with_resolved_fields(payload, &scratch.new_tuple, |nt| self.dispatch_dml_update(rel_id, x, s, None, nt, cur)),
                    Some(ok) => with_resolved_fields(payload, &scratch.old_tuple, |ot| {
                        let oref = match ok { OldTupleKind::Key => OldTupleRef::Key(ot), OldTupleKind::Full => OldTupleRef::Full(ot) };
                        with_resolved_fields(payload, &scratch.new_tuple, |nt| self.dispatch_dml_update(rel_id, x, s, Some(oref), nt, cur))
                    }),
                }
            }
            Ok((subxid, PgOutputDecoded::Delete { rel_id, old_kind })) => {
                self.maybe_switch_stream_subxid(subxid)?;
                let (x, s, cur) = (self.effective_xid(), self.effective_subxid(), OpaqueCursor::from_u64(wal_start));
                with_resolved_fields(payload, &scratch.old_tuple, |ot| {
                    let oref = match old_kind { OldTupleKind::Key => OldTupleRef::Key(ot), OldTupleKind::Full => OldTupleRef::Full(ot) };
                    self.dispatch_dml_delete(rel_id, x, s, oref, cur)
                })
            }
        };
        self.pgout_scratch = scratch;
        res
    }
}
