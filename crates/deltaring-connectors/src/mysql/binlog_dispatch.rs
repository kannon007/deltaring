//! MySQL Binlog `QUERY_EVENT` & `ROWS_EVENT` Dispatch Helpers (`mysql::binlog_dispatch`).

use deltaring_connector::{CdcEvent, TableId};

use super::binlog::{DecodedBinlogOutcome, MysqlBinlogDecoder};
use super::binlog_row::decode_rows_event_v2;
use super::binlog_sql::{classify_binlog_query_sql, BinlogSqlAction};
use super::binlog_xa::{decode_xa_prepare_event_body, XaStager};
use super::wire::MysqlError;

impl MysqlBinlogDecoder {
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
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                    xid, cursor: self.cursor.to_opaque(), commit_ts_ms: ts_sec * 1_000,
                })))
            }
            BinlogSqlAction::Rollback => {
                let xid = self.current_xid.take().unwrap_or(0);
                self.pending_gtid = None;
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid })))
            }
            BinlogSqlAction::XaStart(xkey) => {
                self.epoch_seq += 1;
                self.xa.start(xkey, self.epoch_seq, self.last_txn_boundary_cursor.clone());
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaEnd(xkey) => {
                self.xa.end(&xkey);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaPrepare(xkey) => {
                self.commit_pending_gtid();
                self.xa.mark_prepared(Some(&xkey));
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaRollback(xkey) => {
                self.commit_pending_gtid();
                self.xa.rollback(&xkey);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            BinlogSqlAction::XaCommit(xkey) => {
                self.commit_pending_gtid();
                let ops = self.xa.take_staged(&xkey);
                self.seal_committed_cursor();
                let cur_after = self.cursor.to_opaque();
                XaStager::emit_committed(ops, &mut self.synthetic_xid, cur_after, ts_sec * 1_000, &mut self.ready_queue);
                Ok(match self.ready_queue.pop_front() {
                    Some(ev) => DecodedBinlogOutcome::Event(Box::new(ev)),
                    None => DecodedBinlogOutcome::None,
                })
            }
            BinlogSqlAction::Truncate(tid) => {
                if self.shadow_filter.is_shadow_table(&tid.name) {
                    self.commit_pending_gtid();
                    self.seal_committed_cursor();
                    return Ok(DecodedBinlogOutcome::None);
                }
                if self.xa.push_truncate(tid.clone()) {
                    return Ok(DecodedBinlogOutcome::None);
                }
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Truncate {
                    xid: self.current_xid, tables: vec![tid], cursor: self.pending_cursor.to_opaque(),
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
        self.commit_pending_gtid();
        match decode_xa_prepare_event_body(body) {
            Some((true, xkey)) => {
                let ops = self.xa.take_staged(&xkey);
                self.seal_committed_cursor();
                let cur_after = self.cursor.to_opaque();
                XaStager::emit_committed(
                    ops, &mut self.synthetic_xid, cur_after, ts_sec * 1_000, &mut self.ready_queue,
                );
                Ok(match self.ready_queue.pop_front() {
                    Some(ev) => DecodedBinlogOutcome::Event(Box::new(ev)),
                    None => DecodedBinlogOutcome::None,
                })
            }
            Some((false, xkey)) => {
                self.xa.mark_prepared(Some(&xkey));
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            None => {
                self.xa.mark_prepared(None);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
        }
    }

    pub(super) fn handle_rows_event(
        &mut self,
        event_type: u8,
        body: &[u8],
    ) -> Result<DecodedBinlogOutcome, MysqlError> {
        if body.len() < 8 { return Ok(DecodedBinlogOutcome::None); }
        let mut tid = [0u8; 8];
        tid[..6].copy_from_slice(&body[0..6]);
        let table_id = u64::from_le_bytes(tid);
        let stmt_end = (u16::from_le_bytes([body[6], body[7]]) & 0x0001) != 0;
        let standalone = self.current_xid.is_none() && !self.xa.is_active();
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
        self.epoch_seq += 1;
        let batch = decode_rows_event_v2(event_type, body, tmap, reg, self.epoch_seq)?;
        let Some(batch) = self.xa.push_data(tbl_key.clone(), batch)? else {
            return Ok(DecodedBinlogOutcome::None);
        };
        if standalone && stmt_end {
            self.commit_pending_gtid();
            self.seal_committed_cursor();
        }
        Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Data {
            xid: self.current_xid, table: tbl_key, cursor: self.pending_cursor.to_opaque(), batch,
        })))
    }
}
