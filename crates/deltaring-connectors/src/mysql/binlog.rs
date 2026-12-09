//! MySQL 8.0 Binlog v4 + GTID & XA Event Decoder (`MysqlBinlogDecoder`).

use std::collections::{BTreeMap, VecDeque};

use arrow_schema::SchemaRef;
use deltaring_connector::{CdcEvent, ChangelogBatch, ConnectorError, OpaqueCursor, TableId};
use serde::{Deserialize, Serialize};

use super::binlog_row::{
    decode_rows_event_v2, parse_table_map_body, MysqlTableMapEntry, RegisteredMysqlTable,
};
use super::binlog_sql::{classify_binlog_query_sql, BinlogSqlAction};
use super::json_bin::crc32_ieee;
use super::source::DiscoveredMysqlTable;
use super::wire::MysqlError;
pub use super::binlog_stream::MysqlBinlogStream;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MysqlBinlogCursor {
    pub file: String,
    pub pos: u32,
    pub gtid: Option<String>,
}

fn parse_binlog_file_seq(file: &str) -> Option<u64> {
    let (_, ext) = file.rsplit_once('.')?;
    (!ext.is_empty() && ext.bytes().all(|b| b.is_ascii_digit())).then(|| ext.parse::<u64>().ok())?
}

impl MysqlBinlogCursor {
    pub fn to_opaque(&self) -> OpaqueCursor {
        let json = serde_json::to_vec(self).unwrap_or_default();
        if let Some(seq) = parse_binlog_file_seq(&self.file) {
            let mut key = Vec::with_capacity(12);
            key.extend_from_slice(&seq.to_be_bytes());
            key.extend_from_slice(&self.pos.to_be_bytes());
            OpaqueCursor::from_big_endian_with_meta(key, json)
        } else {
            OpaqueCursor::opaque_token(json)
        }
    }

    pub fn from_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let src = if !cur.meta_bytes().is_empty() { cur.meta_bytes() } else { cur.raw_bytes() };
        serde_json::from_slice(src)
            .map_err(|e| ConnectorError::Protocol(format!("invalid MysqlBinlogCursor: {e}")))
    }
}

enum StagedXaOp {
    Data(TableId, Box<ChangelogBatch>),
    Truncate(TableId),
}

struct StagedXaTxn {
    start_seq: u64,
    start_cursor: MysqlBinlogCursor,
    ops: Vec<StagedXaOp>,
}

pub enum DecodedBinlogOutcome {
    None,
    Event(Box<CdcEvent>),
    NeedsSchemaRefresh(TableId),
}

pub struct MysqlBinlogDecoder {
    /// Last transaction-safe committed cursor (held back by any prepared-but-uncommitted `staged_xa`).
    pub cursor: MysqlBinlogCursor,
    pending_cursor: MysqlBinlogCursor,
    last_txn_boundary_cursor: MysqlBinlogCursor,
    committed_gtid: Option<String>,
    checksum_bytes: usize,
    table_maps: BTreeMap<u64, MysqlTableMapEntry>,
    registered_tables: BTreeMap<TableId, RegisteredMysqlTable>,
    current_xid: Option<u64>,
    active_xa_key: Option<String>,
    staged_xa: BTreeMap<String, StagedXaTxn>,
    ready_queue: VecDeque<CdcEvent>,
    synthetic_xid: u64,
    epoch_seq: u64,
}

impl MysqlBinlogDecoder {
    pub fn new(initial: MysqlBinlogCursor) -> Self {
        let committed_gtid = initial.gtid.clone();
        Self {
            pending_cursor: initial.clone(), last_txn_boundary_cursor: initial.clone(),
            cursor: initial, committed_gtid, checksum_bytes: 0,
            table_maps: BTreeMap::new(), registered_tables: BTreeMap::new(),
            current_xid: None, active_xa_key: None, staged_xa: BTreeMap::new(),
            ready_queue: VecDeque::new(), synthetic_xid: 1, epoch_seq: 1,
        }
    }

    pub fn register_table_schema(&mut self, table: TableId, schema: SchemaRef) {
        self.registered_tables.insert(table, RegisteredMysqlTable::from_schema(schema));
    }

    pub fn register_discovered_table(&mut self, disc: &DiscoveredMysqlTable) {
        self.registered_tables.insert(TableId::new(&disc.database, &disc.name), RegisteredMysqlTable::from_discovered(disc));
    }

    pub fn is_registered(&self, table: &TableId) -> bool { self.registered_tables.contains_key(table) }
    pub fn set_checksum_crc32(&mut self, enabled: bool) { self.checksum_bytes = if enabled { 4 } else { 0 }; }
    pub fn pop_queued_event(&mut self) -> Option<CdcEvent> { self.ready_queue.pop_front() }

    pub(crate) fn reset_cursors(&mut self, cur: MysqlBinlogCursor) {
        self.committed_gtid.clone_from(&cur.gtid);
        self.cursor = cur.clone();
        self.last_txn_boundary_cursor = cur.clone();
        self.pending_cursor = cur;
    }

    pub(crate) fn pending_opaque_cursor(&self) -> OpaqueCursor { self.pending_cursor.to_opaque() }

    fn seal_committed_cursor(&mut self) {
        if self.current_xid.is_none() && self.active_xa_key.is_none() {
            self.last_txn_boundary_cursor = self.pending_cursor.clone();
            if let Some(oldest_xa) = self.staged_xa.values().min_by_key(|t| t.start_seq) {
                self.cursor = oldest_xa.start_cursor.clone();
            } else {
                self.cursor = self.pending_cursor.clone();
                self.committed_gtid.clone_from(&self.cursor.gtid);
            }
        }
    }

    pub fn decode_event(&mut self, pkt: &[u8]) -> Result<Option<CdcEvent>, MysqlError> {
        match self.decode_event_ext(pkt)? {
            DecodedBinlogOutcome::None | DecodedBinlogOutcome::NeedsSchemaRefresh(_) => {
                Ok(self.ready_queue.pop_front())
            }
            DecodedBinlogOutcome::Event(ev) => Ok(Some(*ev)),
        }
    }

    pub fn decode_event_ext(&mut self, pkt: &[u8]) -> Result<DecodedBinlogOutcome, MysqlError> {
        if pkt.len() < 19 {
            return Err(MysqlError::Protocol("truncated 19B MySQL Binlog v4 header".into()));
        }
        let ts_sec = i64::from(u32::from_le_bytes([pkt[0], pkt[1], pkt[2], pkt[3]]));
        let event_type = pkt[4];
        let next_pos = u32::from_le_bytes([pkt[13], pkt[14], pkt[15], pkt[16]]);
        if next_pos > 0 {
            self.pending_cursor.pos = next_pos;
        }
        if event_type == 15 {
            self.table_maps.clear();
            if pkt.len() >= 19 + 57 + 5 && pkt[pkt.len() - 5] == 1 {
                let n = pkt.len();
                let expected = u32::from_le_bytes([pkt[n - 4], pkt[n - 3], pkt[n - 2], pkt[n - 1]]);
                if crc32_ieee(&pkt[..n - 4]) == expected {
                    self.checksum_bytes = 4;
                    return Ok(DecodedBinlogOutcome::None);
                }
            }
            if pkt.last() == Some(&0) {
                self.checksum_bytes = 0;
            }
            return Ok(DecodedBinlogOutcome::None);
        }

        if self.checksum_bytes == 4 && pkt.len() >= 23 {
            let n = pkt.len();
            let expected = u32::from_le_bytes([pkt[n - 4], pkt[n - 3], pkt[n - 2], pkt[n - 1]]);
            let actual = crc32_ieee(&pkt[..n - 4]);
            if expected != actual {
                return Err(MysqlError::Protocol(format!(
                    "MySQL binlog CRC32 mismatch on event {event_type}: expected 0x{expected:08x}, got 0x{actual:08x}"
                )));
            }
        }

        let end = pkt.len().saturating_sub(self.checksum_bytes).max(19);
        let body = &pkt[19..end];
        match event_type {
            4 => {
                self.table_maps.clear();
                if body.len() >= 8 {
                    let mut p8 = [0u8; 8];
                    p8.copy_from_slice(&body[0..8]);
                    self.pending_cursor.pos = u64::from_le_bytes(p8) as u32;
                    let fname = String::from_utf8_lossy(&body[8..]).trim_end_matches('\0').to_string();
                    if !fname.is_empty() {
                        self.pending_cursor.file = fname;
                    }
                    self.seal_committed_cursor();
                }
                Ok(DecodedBinlogOutcome::None)
            }
            33 => {
                if body.len() >= 25 {
                    let s = &body[1..17];
                    let mut g = [0u8; 8];
                    g.copy_from_slice(&body[17..25]);
                    let gno = i64::from_le_bytes(g);
                    let uuid = format!(
                        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
                        s[8], s[9], s[10], s[11], s[12], s[13], s[14], s[15]
                    );
                    self.pending_cursor.gtid = Some(format!("{uuid}:{gno}"));
                    if self.current_xid.is_none() && self.active_xa_key.is_none() && self.staged_xa.is_empty() {
                        self.cursor.gtid.clone_from(&self.pending_cursor.gtid);
                    }
                }
                Ok(DecodedBinlogOutcome::None)
            }
            38 => {
                // XA_PREPARE_LOG_EVENT: closes the active XA branch until `XA COMMIT` or `XA ROLLBACK`.
                self.active_xa_key = None;
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            2 => {
                if body.len() < 13 { return Ok(DecodedBinlogOutcome::None); }
                let db_len = body[8] as usize;
                let sv_len = u16::from_le_bytes([body[11], body[12]]) as usize;
                let db_off = 13 + sv_len;
                if db_off + db_len + 1 > body.len() { return Ok(DecodedBinlogOutcome::None); }
                let default_db = String::from_utf8_lossy(&body[db_off..db_off + db_len]).into_owned();
                let sql = String::from_utf8_lossy(&body[db_off + db_len + 1..]);
                match classify_binlog_query_sql(&sql, &default_db) {
                    BinlogSqlAction::Begin => {
                        let xid = self.synthetic_xid;
                        self.synthetic_xid += 1;
                        self.current_xid = Some(xid);
                        Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Begin {
                            xid,
                            cursor: self.pending_cursor.to_opaque(),
                            commit_ts_ms: ts_sec * 1_000,
                        })))
                    }
                    BinlogSqlAction::Commit => {
                        let xid = self.current_xid.take().unwrap_or(0);
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                            xid,
                            cursor: self.cursor.to_opaque(),
                            commit_ts_ms: ts_sec * 1_000,
                        })))
                    }
                    BinlogSqlAction::Rollback => {
                        let xid = self.current_xid.take().unwrap_or(0);
                        self.pending_cursor.gtid.clone_from(&self.committed_gtid);
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid })))
                    }
                    BinlogSqlAction::XaStart(xkey) => {
                        self.active_xa_key = Some(xkey.clone());
                        let seq = self.epoch_seq;
                        self.epoch_seq += 1;
                        let start_cur = self.last_txn_boundary_cursor.clone();
                        self.staged_xa.entry(xkey).or_insert(StagedXaTxn {
                            start_seq: seq,
                            start_cursor: start_cur,
                            ops: Vec::new(),
                        });
                        Ok(DecodedBinlogOutcome::None)
                    }
                    BinlogSqlAction::XaEnd(xkey) | BinlogSqlAction::XaPrepare(xkey) => {
                        if self.active_xa_key.as_deref() == Some(xkey.as_str()) {
                            self.active_xa_key = None;
                        }
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::None)
                    }
                    BinlogSqlAction::XaRollback(xkey) => {
                        if self.active_xa_key.as_deref() == Some(xkey.as_str()) {
                            self.active_xa_key = None;
                        }
                        self.staged_xa.remove(&xkey);
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::None)
                    }
                    BinlogSqlAction::XaCommit(xkey) => {
                        if self.active_xa_key.as_deref() == Some(xkey.as_str()) {
                            self.active_xa_key = None;
                        }
                        let removed = self.staged_xa.remove(&xkey);
                        self.seal_committed_cursor();
                        let cur = self.cursor.to_opaque();
                        if let Some(txn) = removed {
                            if !txn.ops.is_empty() {
                                let xid = self.synthetic_xid;
                                self.synthetic_xid += 1;
                                self.ready_queue.push_back(CdcEvent::Begin { xid, cursor: cur.clone(), commit_ts_ms: ts_sec * 1_000 });
                                for op in txn.ops {
                                    match op {
                                        StagedXaOp::Data(table, batch) => {
                                            self.ready_queue.push_back(CdcEvent::Data { xid: Some(xid), table, cursor: cur.clone(), batch: *batch });
                                        }
                                        StagedXaOp::Truncate(t) => {
                                            self.ready_queue.push_back(CdcEvent::Truncate { xid: Some(xid), tables: vec![t], cursor: cur.clone() });
                                        }
                                    }
                                }
                                self.ready_queue.push_back(CdcEvent::Commit { xid, cursor: cur, commit_ts_ms: ts_sec * 1_000 });
                            }
                        }
                        Ok(match self.ready_queue.pop_front() {
                            Some(ev) => DecodedBinlogOutcome::Event(Box::new(ev)),
                            None => DecodedBinlogOutcome::None,
                        })
                    }
                    BinlogSqlAction::Truncate(tid) => {
                        if let Some(ref xkey) = self.active_xa_key {
                            if let Some(tx) = self.staged_xa.get_mut(xkey) { tx.ops.push(StagedXaOp::Truncate(tid)); }
                            return Ok(DecodedBinlogOutcome::None);
                        }
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Truncate {
                            xid: self.current_xid,
                            tables: vec![tid],
                            cursor: self.pending_cursor.to_opaque(),
                        })))
                    }
                    BinlogSqlAction::AlterTable(tid) => {
                        self.seal_committed_cursor();
                        if self.registered_tables.contains_key(&tid) {
                            Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid))
                        } else {
                            Ok(DecodedBinlogOutcome::None)
                        }
                    }
                    BinlogSqlAction::Ignore => {
                        self.seal_committed_cursor();
                        Ok(DecodedBinlogOutcome::None)
                    }
                }
            }
            16 => {
                let hw_xid = if body.len() >= 8 {
                    u64::from_le_bytes(body[0..8].try_into().expect("8B"))
                } else {
                    0
                };
                let xid = self.current_xid.take().unwrap_or(hw_xid);
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                    xid,
                    cursor: self.cursor.to_opaque(),
                    commit_ts_ms: ts_sec * 1_000,
                })))
            }
            19 => {
                let entry = parse_table_map_body(body)?;
                let tbl_key = TableId::new(&entry.database, &entry.table);
                let mismatch = self
                    .registered_tables
                    .get(&tbl_key)
                    .is_some_and(|reg| reg.schema.fields().len() != entry.col_types.len());
                self.table_maps.insert(entry.table_id, entry);
                if mismatch {
                    Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tbl_key))
                } else {
                    Ok(DecodedBinlogOutcome::None)
                }
            }
            30..=32 => {
                if body.len() < 6 { return Ok(DecodedBinlogOutcome::None); }
                let mut tid = [0u8; 8];
                tid[..6].copy_from_slice(&body[0..6]);
                let table_id = u64::from_le_bytes(tid);
                let Some(tmap) = self.table_maps.get(&table_id) else { return Ok(DecodedBinlogOutcome::None); };
                let tbl_key = TableId::new(&tmap.database, &tmap.table);
                let Some(reg) = self.registered_tables.get(&tbl_key) else { return Ok(DecodedBinlogOutcome::None); };
                self.epoch_seq += 1;
                let batch = decode_rows_event_v2(event_type, body, tmap, reg, self.epoch_seq)?;
                if let Some(ref xkey) = self.active_xa_key {
                    if let Some(tx) = self.staged_xa.get_mut(xkey) { tx.ops.push(StagedXaOp::Data(tbl_key, Box::new(batch))); }
                    return Ok(DecodedBinlogOutcome::None);
                }
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Data {
                    xid: self.current_xid,
                    table: tbl_key,
                    cursor: self.pending_cursor.to_opaque(),
                    batch,
                })))
            }
            _ => Ok(DecodedBinlogOutcome::None),
        }
    }
}
