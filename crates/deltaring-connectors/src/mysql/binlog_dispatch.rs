//! MySQL Binlog `QUERY_EVENT` & `ROWS_EVENT` Dispatch Helpers (`mysql::binlog_dispatch`).

use std::borrow::Cow;
use std::collections::BTreeSet;

use deltaring_connector::{CdcEvent, TableId, TableSpec};

use super::binlog::{DecodedBinlogOutcome, MysqlBinlogDecoder};
use super::binlog_row::{decode_rows_event_v2, RegisteredMysqlTable};
use super::binlog_sql::{classify_binlog_query_sql, BinlogSqlAction};
use super::binlog_table_map::{
    parse_table_map_body, synthesize_registered_table, table_map_matches_registered,
};
use super::binlog_xa::{decode_xa_prepare_event_body, XaStartAction};
use super::gtid::PendingGtid;
use super::wire::MysqlError;

#[derive(Clone, Debug)]
pub(super) struct PendingSchemaChange {
    pub(super) spec: TableSpec,
    pub(super) emitted_xids: BTreeSet<u64>,
}

impl MysqlBinlogDecoder {
    /// Merges a committed or definitively rolled-back GTID into `executed_*_gtids`.
    pub(super) fn commit_gtid_value(&mut self, gtid: PendingGtid) {
        match gtid {
            PendingGtid::Mysql { sid, gno } => {
                if self.mysql_gtid_baseline_known {
                    self.executed_mysql_gtids.add(sid, gno);
                    self.pending_cursor.gtid = Some(self.executed_mysql_gtids.to_text());
                }
            }
            PendingGtid::MariaDb { domain_id, server_id, seq_no, .. } => {
                if self.mariadb_gtid_baseline_known {
                    self.executed_mariadb_gtids.update(domain_id, server_id, seq_no);
                    self.pending_cursor.gtid = Some(self.executed_mariadb_gtids.to_text());
                }
            }
        }
    }

    /// Strictly commit-only GTID merge: merges `pending_gtid` into `executed_*_gtids`.
    pub(super) fn commit_pending_gtid(&mut self) {
        if let Some(gtid) = self.pending_gtid.take() {
            self.commit_gtid_value(gtid);
        }
    }

    pub(super) fn record_pending_schema_change(&mut self, table: TableId, spec: TableSpec, xid: u64) {
        let mut emitted_xids = BTreeSet::new();
        emitted_xids.insert(xid);
        self.pending_schema_changes.insert(table, PendingSchemaChange { spec, emitted_xids });
    }

    pub(super) fn on_txn_committed(&mut self, xid: u64) {
        self.pending_schema_changes.retain(|_, p| !p.emitted_xids.contains(&xid));
    }

    pub(super) fn on_txn_aborted(&mut self, xid: u64) {
        for p in self.pending_schema_changes.values_mut() {
            p.emitted_xids.remove(&xid);
        }
    }

    pub(super) fn maybe_emit_pending_schema_change(&mut self, tbl_key: &TableId) -> Option<CdcEvent> {
        let active_xid = self.active_xid();
        if let Some(tx) = active_xid {
            let pending = self.pending_schema_changes.get_mut(tbl_key)?;
            if !pending.emitted_xids.insert(tx) {
                return None;
            }
            Some(CdcEvent::SchemaChanged {
                xid: Some(tx),
                table: tbl_key.clone(),
                new_spec: pending.spec.clone(),
                cursor: self.pending_cursor.to_opaque(),
            })
        } else {
            let pending = self.pending_schema_changes.remove(tbl_key)?;
            Some(CdcEvent::SchemaChanged {
                xid: None,
                table: tbl_key.clone(),
                new_spec: pending.spec,
                cursor: self.pending_cursor.to_opaque(),
            })
        }
    }
    pub(super) fn handle_query_event(
        &mut self,
        body: &[u8],
        ts_sec: i64,
    ) -> Result<DecodedBinlogOutcome, MysqlError> {
        if body.len() < 13 { return Ok(DecodedBinlogOutcome::None); }
        let db_len = body[8] as usize;
        let sv_len = u16::from_le_bytes([body[11], body[12]]) as usize;
        let db_off = 13 + sv_len;
        if db_off + db_len + 1 > body.len() { return Ok(DecodedBinlogOutcome::None); }
        let default_db = String::from_utf8_lossy(&body[db_off..db_off + db_len]).into_owned();
        let sql = String::from_utf8_lossy(&body[db_off + db_len + 1..]);
        match classify_binlog_query_sql(&sql, &default_db) {
            BinlogSqlAction::Begin => {
                if self.current_xid.is_some() {
                    return Ok(DecodedBinlogOutcome::None);
                }
                let xid = self.synthetic_xid;
                self.synthetic_xid += 1;
                self.current_xid = Some(xid);
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Begin {
                    xid, cursor: self.pending_cursor.to_opaque(), commit_ts_ms: ts_sec * 1_000,
                })))
            }
            BinlogSqlAction::Commit => {
                let xid = self.current_xid.take().unwrap_or(0);
                self.on_txn_committed(xid);
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                    xid, cursor: self.last_txn_boundary_cursor.to_opaque(), commit_ts_ms: ts_sec * 1_000,
                })))
            }
            BinlogSqlAction::Rollback => {
                let xid = self.current_xid.take().unwrap_or(0);
                self.on_txn_aborted(xid);
                self.pending_gtid = None;
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid })))
            }
            BinlogSqlAction::XaStart(xkey) => {
                let orphan = self.current_xid.take();
                if let Some(ox) = orphan {
                    self.on_txn_aborted(ox);
                }
                self.epoch_seq += 1;
                let start_cur = self.last_txn_boundary_cursor.clone();
                let mut out: Vec<CdcEvent> = Vec::with_capacity(3);
                if let Some(ox) = orphan {
                    out.push(CdcEvent::Abort { xid: ox });
                }
                match self.xa.start(xkey, self.epoch_seq, start_cur.clone(), &mut self.synthetic_xid) {
                    XaStartAction::SuppressReplay => {}
                    XaStartAction::Begin(xid) => out.push(CdcEvent::Begin {
                        xid, cursor: start_cur.to_opaque(), commit_ts_ms: ts_sec * 1_000,
                    }),
                    XaStartAction::Replace { abort_xid, begin_xid } => {
                        self.on_txn_aborted(abort_xid);
                        out.push(CdcEvent::Abort { xid: abort_xid });
                        out.push(CdcEvent::Begin {
                            xid: begin_xid, cursor: start_cur.to_opaque(), commit_ts_ms: ts_sec * 1_000,
                        });
                    }
                }
                let mut it = out.into_iter();
                let Some(first) = it.next() else { return Ok(DecodedBinlogOutcome::None); };
                self.ready_queue.extend(it);
                Ok(DecodedBinlogOutcome::Event(Box::new(first)))
            }
            BinlogSqlAction::XaEnd(xkey) => {
                self.xa.end(&xkey);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaPrepare(xkey) => {
                let parked = self.pending_gtid.take();
                self.xa.mark_prepared(Some(&xkey), parked);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaRollback(xkey) => {
                let rolled = self.xa.take_xid(&xkey);
                if let Some((_, Some(parked))) = rolled {
                    self.commit_gtid_value(parked);
                }
                self.commit_pending_gtid();
                let xa_xid = rolled.map(|(xid, _)| xid);
                if let Some(xid) = xa_xid {
                    self.on_txn_aborted(xid);
                }
                self.seal_committed_cursor();
                Ok(match xa_xid {
                    Some(xid) => DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid })),
                    None => DecodedBinlogOutcome::None,
                })
            }
            BinlogSqlAction::XaCommit(xkey) => {
                let taken = self.xa.take_xid(&xkey);
                if let Some((_, Some(parked))) = taken {
                    self.commit_gtid_value(parked);
                }
                self.commit_pending_gtid();
                let xa_xid = taken.map(|(xid, _)| xid);
                if let Some(xid) = xa_xid {
                    self.on_txn_committed(xid);
                }
                self.seal_committed_cursor();
                Ok(match xa_xid {
                    Some(xid) => DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                        xid,
                        cursor: self.last_txn_boundary_cursor.to_opaque(),
                        commit_ts_ms: ts_sec * 1_000,
                    })),
                    None => DecodedBinlogOutcome::None,
                })
            }
            BinlogSqlAction::Truncate(tid) => {
                if self.shadow_filter.is_shadow_table(&tid.name) {
                    self.commit_pending_gtid();
                    self.seal_committed_cursor();
                    return Ok(DecodedBinlogOutcome::None);
                }
                if self.xa.is_replaying() {
                    return Ok(DecodedBinlogOutcome::None);
                }
                let active_xid = self.active_xid();
                if active_xid.is_none() {
                    self.commit_pending_gtid();
                    self.seal_committed_cursor();
                }
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Truncate {
                    xid: active_xid, tables: vec![tid], cursor: self.pending_cursor.to_opaque(),
                })))
            }
            BinlogSqlAction::AlterTable(tid) => {
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                if !self.shadow_filter.is_shadow_table(&tid.name) && self.registered_tables.contains_key(&tid) {
                    Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid))
                } else {
                    Ok(DecodedBinlogOutcome::None)
                }
            }
            BinlogSqlAction::RenameTables(pairs) => {
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                for (_src, dst) in pairs {
                    if !self.shadow_filter.is_shadow_table(&dst.name) && self.registered_tables.contains_key(&dst) {
                        self.table_maps.retain(|_, m| !(m.database == dst.namespace && m.table == dst.name));
                        self.pending_refreshes.push_back(dst);
                    }
                }
                Ok(match self.pending_refreshes.pop_front() {
                    Some(tid) => DecodedBinlogOutcome::NeedsSchemaRefresh(tid),
                    None => DecodedBinlogOutcome::None,
                })
            }
            BinlogSqlAction::Ignore => {
                if self.current_xid.is_none() && !self.xa.is_active() {
                    self.commit_pending_gtid();
                }
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
        }
    }

    pub(super) fn handle_xa_prepare_event(
        &mut self,
        body: &[u8],
        ts_sec: i64,
    ) -> Result<DecodedBinlogOutcome, MysqlError> {
        match decode_xa_prepare_event_body(body) {
            Some((true, xkey)) => {
                let taken = self.xa.take_xid(&xkey);
                if let Some((_, Some(parked))) = taken {
                    self.commit_gtid_value(parked);
                }
                self.commit_pending_gtid();
                let xa_xid = taken.map(|(xid, _)| xid);
                if let Some(xid) = xa_xid {
                    self.on_txn_committed(xid);
                }
                self.seal_committed_cursor();
                Ok(match xa_xid {
                    Some(xid) => DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                        xid,
                        cursor: self.last_txn_boundary_cursor.to_opaque(),
                        commit_ts_ms: ts_sec * 1_000,
                    })),
                    None => DecodedBinlogOutcome::None,
                })
            }
            Some((false, xkey)) => {
                let parked = self.pending_gtid.take();
                self.xa.mark_prepared(Some(&xkey), parked);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            None => {
                let parked = self.pending_gtid.take();
                self.xa.mark_prepared(None, parked);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
        }
    }

    pub(super) fn handle_table_map_event(&mut self, body: &[u8]) -> Result<DecodedBinlogOutcome, MysqlError> {
        let entry = parse_table_map_body(body)?;
        if self.shadow_filter.is_shadow_table(&entry.table) {
            return Ok(DecodedBinlogOutcome::None);
        }
        let tbl_key = TableId::new(&entry.database, &entry.table);
        if self.xa.is_replaying() {
            self.table_maps.insert(entry.table_id, entry);
            return Ok(DecodedBinlogOutcome::None);
        }
        let already_seen = self.last_col_types.get(&tbl_key) == Some(&entry.col_types);
        let schema_diff = self
            .registered_tables
            .get(&tbl_key)
            .is_some_and(|reg| !table_map_matches_registered(&entry, reg));
        let types_diff = self
            .last_col_types
            .get(&tbl_key)
            .is_some_and(|prev| prev != &entry.col_types);
        let col_types = entry.col_types.clone();
        self.table_maps.insert(entry.table_id, entry);
        if self.registered_tables.contains_key(&tbl_key) {
            self.last_col_types.insert(tbl_key.clone(), col_types);
        }
        if (schema_diff && !already_seen) || types_diff {
            Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tbl_key))
        } else if let Some(sc_ev) = self.maybe_emit_pending_schema_change(&tbl_key) {
            Ok(DecodedBinlogOutcome::Event(Box::new(sc_ev)))
        } else {
            Ok(DecodedBinlogOutcome::None)
        }
    }

    pub(super) fn handle_rows_event(
        &mut self,
        event_type: u8,
        body: &[u8],
    ) -> Result<DecodedBinlogOutcome, MysqlError> {
        if body.len() < 8 { return Ok(DecodedBinlogOutcome::None); }
        if self.xa.is_replaying() { return Ok(DecodedBinlogOutcome::None); }
        let mut tid = [0u8; 8];
        tid[..6].copy_from_slice(&body[0..6]);
        let table_id = u64::from_le_bytes(tid);
        let stmt_end = (u16::from_le_bytes([body[6], body[7]]) & 0x0001) != 0;
        let active_xid = self.active_xid();
        let standalone = active_xid.is_none();
        let Some(tmap) = self.table_maps.get(&table_id) else {
            if standalone && stmt_end {
                self.commit_pending_gtid();
                self.seal_committed_cursor();
            }
            return Ok(DecodedBinlogOutcome::None);
        };
        let tbl_key = TableId::new(&tmap.database, &tmap.table);
        let Some(reg) = self.registered_tables.get(&tbl_key) else {
            if standalone && stmt_end {
                self.commit_pending_gtid();
                self.seal_committed_cursor();
            }
            return Ok(DecodedBinlogOutcome::None);
        };
        let eff_reg: Cow<'_, RegisteredMysqlTable> = if table_map_matches_registered(tmap, reg) {
            Cow::Borrowed(reg)
        } else {
            Cow::Owned(synthesize_registered_table(tmap, Some(reg)))
        };
        self.epoch_seq += 1;
        let batch = decode_rows_event_v2(event_type, body, tmap, &eff_reg, self.epoch_seq)?;
        let pending_sc = self.maybe_emit_pending_schema_change(&tbl_key);
        if standalone && stmt_end {
            self.commit_pending_gtid();
            self.seal_committed_cursor();
        }
        let data_ev = CdcEvent::Data {
            xid: active_xid, table: tbl_key, cursor: self.pending_cursor.to_opaque(), batch,
        };
        if let Some(sc_ev) = pending_sc {
            self.ready_queue.push_back(data_ev);
            return Ok(DecodedBinlogOutcome::Event(Box::new(sc_ev)));
        }
        Ok(DecodedBinlogOutcome::Event(Box::new(data_ev)))
    }
}
