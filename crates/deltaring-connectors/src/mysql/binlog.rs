//! MySQL 8.0 & MariaDB Binlog v4 + GTID + Zstd `Transaction_payload_event` + XA Decoder
//! (`MysqlBinlogDecoder`).

use std::collections::{BTreeMap, VecDeque};

use arrow_schema::SchemaRef;
use deltaring_connector::{CdcEvent, ConnectorError, OpaqueCursor, TableId};
use serde::{Deserialize, Serialize};

use super::binlog_compress::StreamingPayloadEventReader;
use super::binlog_dispatch::PendingSchemaChange;
use super::binlog_row::{MysqlTableMapEntry, RegisteredMysqlTable};
use super::binlog_sql::ShadowTableFilter;
pub use super::binlog_stream::MysqlBinlogStream;
use super::binlog_xa::{XaStager, DEFAULT_MAX_STAGED_XA_BYTES};
use super::gtid::{
    decode_mariadb_gtid_event, decode_mariadb_gtid_list_event, MariaDbGtidSet, MysqlGtidSet,
    PendingGtid,
};
use super::json_bin::crc32_ieee;
use super::source::DiscoveredMysqlTable;
use super::wire::MysqlError;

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
        let json = serde_json::to_vec(self).expect("MysqlBinlogCursor JSON serialization is infallible");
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

pub enum DecodedBinlogOutcome {
    None,
    Event(Box<CdcEvent>),
    NeedsSchemaRefresh(TableId),
}

pub struct MysqlBinlogDecoder {
    /// Last transaction-safe committed cursor (held back by any open txn or prepared XA).
    pub cursor: MysqlBinlogCursor,
    pub(super) pending_cursor: MysqlBinlogCursor,
    pub(super) last_txn_boundary_cursor: MysqlBinlogCursor,
    pub(super) executed_mysql_gtids: MysqlGtidSet,
    pub(super) mysql_gtid_baseline_known: bool,
    pub(super) executed_mariadb_gtids: MariaDbGtidSet,
    pub(super) mariadb_gtid_baseline_known: bool,
    pub(super) pending_gtid: Option<PendingGtid>,
    checksum_bytes: usize,
    pub(super) table_maps: BTreeMap<u64, MysqlTableMapEntry>,
    pub(super) last_col_types: BTreeMap<TableId, Vec<u8>>,
    pub(super) registered_tables: BTreeMap<TableId, RegisteredMysqlTable>,
    pub(super) pending_schema_changes: BTreeMap<TableId, PendingSchemaChange>,
    pub(super) shadow_filter: ShadowTableFilter,
    pub(super) current_xid: Option<u64>,
    pub(super) xa: XaStager,
    active_payload: Option<StreamingPayloadEventReader>,
    pub(super) pending_refreshes: VecDeque<TableId>,
    pub(super) ready_queue: VecDeque<CdcEvent>,
    pub(super) synthetic_xid: u64,
    pub(super) epoch_seq: u64,
}

impl MysqlBinlogDecoder {
    pub fn new(initial: MysqlBinlogCursor) -> Self {
        let mut executed_mysql_gtids = MysqlGtidSet::default();
        let mut executed_mariadb_gtids = MariaDbGtidSet::default();
        if let Some(ref g) = initial.gtid {
            if let Ok(ms) = MysqlGtidSet::parse(g) {
                executed_mysql_gtids = ms;
            } else if let Ok(md) = MariaDbGtidSet::parse(g) {
                executed_mariadb_gtids = md;
            }
        }
        Self {
            pending_cursor: initial.clone(),
            last_txn_boundary_cursor: initial.clone(),
            cursor: initial,
            mysql_gtid_baseline_known: !executed_mysql_gtids.is_empty(),
            executed_mysql_gtids,
            mariadb_gtid_baseline_known: !executed_mariadb_gtids.is_empty(),
            executed_mariadb_gtids,
            pending_gtid: None,
            checksum_bytes: 0,
            table_maps: BTreeMap::new(),
            last_col_types: BTreeMap::new(),
            registered_tables: BTreeMap::new(),
            pending_schema_changes: BTreeMap::new(),
            shadow_filter: ShadowTableFilter::default(),
            current_xid: None,
            xa: XaStager::new(DEFAULT_MAX_STAGED_XA_BYTES),
            active_payload: None,
            pending_refreshes: VecDeque::new(),
            ready_queue: VecDeque::new(),
            synthetic_xid: 1,
            epoch_seq: 1,
        }
    }

    pub fn with_max_staged_xa_bytes(mut self, max_bytes: usize) -> Self {
        self.xa.set_max_bytes(max_bytes);
        self
    }

    pub fn with_shadow_filter(mut self, filter: ShadowTableFilter) -> Self {
        self.shadow_filter = filter;
        self
    }

    pub fn set_shadow_filter(&mut self, filter: ShadowTableFilter) {
        self.shadow_filter = filter;
    }

    pub fn executed_mysql_gtids(&self) -> &MysqlGtidSet { &self.executed_mysql_gtids }
    pub(crate) fn set_mysql_gtid_baseline_known(&mut self, known: bool) { self.mysql_gtid_baseline_known = known; }
    pub(crate) fn set_mariadb_gtid_baseline_known(&mut self, known: bool) { self.mariadb_gtid_baseline_known = known; }
    pub fn executed_mariadb_gtids(&self) -> &MariaDbGtidSet { &self.executed_mariadb_gtids }
    pub fn has_active_payload(&self) -> bool { self.active_payload.is_some() }

    pub fn register_table_schema(&mut self, table: TableId, schema: SchemaRef) {
        self.last_col_types.remove(&table);
        self.pending_schema_changes.remove(&table);
        self.registered_tables.insert(table, RegisteredMysqlTable::from_schema(schema));
    }

    pub fn register_discovered_table(&mut self, disc: &DiscoveredMysqlTable) {
        let tid = TableId::new(&disc.database, &disc.name);
        self.last_col_types.remove(&tid);
        self.pending_schema_changes.remove(&tid);
        self.registered_tables.insert(tid, RegisteredMysqlTable::from_discovered(disc));
    }

    pub(super) fn register_refreshed_table(&mut self, disc: &DiscoveredMysqlTable) {
        let tid = TableId::new(&disc.database, &disc.name);
        self.pending_schema_changes.remove(&tid);
        self.registered_tables.insert(tid, RegisteredMysqlTable::from_discovered(disc));
    }

    pub fn is_registered(&self, table: &TableId) -> bool { self.registered_tables.contains_key(table) }
    pub fn set_checksum_crc32(&mut self, enabled: bool) { self.checksum_bytes = if enabled { 4 } else { 0 }; }
    pub fn pop_queued_event(&mut self) -> Option<CdcEvent> { self.ready_queue.pop_front() }
    pub fn pop_pending_refresh(&mut self) -> Option<TableId> { self.pending_refreshes.pop_front() }

    pub(crate) fn reset_cursors(&mut self, cur: MysqlBinlogCursor) {
        self.executed_mysql_gtids = MysqlGtidSet::default();
        self.executed_mariadb_gtids = MariaDbGtidSet::default();
        if let Some(ref g) = cur.gtid {
            if let Ok(ms) = MysqlGtidSet::parse(g) {
                self.executed_mysql_gtids = ms;
            } else if let Ok(md) = MariaDbGtidSet::parse(g) {
                self.executed_mariadb_gtids = md;
            }
        }
        self.mysql_gtid_baseline_known = !self.executed_mysql_gtids.is_empty();
        self.mariadb_gtid_baseline_known = !self.executed_mariadb_gtids.is_empty();
        self.pending_gtid = None;
        self.cursor = cur.clone();
        self.last_txn_boundary_cursor = cur.clone();
        self.pending_cursor = cur;
    }

    /// Discards any uncommitted GTID & Zstd payload on transport drop and emits `Abort` for open txns.
    pub(crate) fn on_transport_disconnect(&mut self) {
        self.pending_gtid = None;
        self.active_payload = None;
        self.table_maps.clear();
        for xid in self.xa.on_transport_disconnect() {
            self.on_txn_aborted(xid);
            self.ready_queue.push_back(CdcEvent::Abort { xid });
        }
        if let Some(xid) = self.current_xid.take() {
            self.on_txn_aborted(xid);
            self.ready_queue.push_back(CdcEvent::Abort { xid });
        }
        self.pending_cursor = self.cursor.clone();
    }

    pub(crate) fn active_xid(&self) -> Option<u64> { self.xa.active_xid().or(self.current_xid) }
    pub(crate) fn pending_opaque_cursor(&self) -> OpaqueCursor { self.pending_cursor.to_opaque() }

    fn committed_gtid_string(&self) -> Option<String> {
        if !self.executed_mysql_gtids.is_empty() {
            Some(self.executed_mysql_gtids.to_text())
        } else if !self.executed_mariadb_gtids.is_empty() {
            Some(self.executed_mariadb_gtids.to_text())
        } else {
            self.cursor.gtid.clone()
        }
    }

    pub(super) fn seal_committed_cursor(&mut self) {
        if self.current_xid.is_none() && !self.xa.is_active() {
            self.pending_cursor.gtid = self.committed_gtid_string();
            self.last_txn_boundary_cursor = self.pending_cursor.clone();
            if let Some(oldest_xa) = self.xa.oldest_start_cursor() {
                self.cursor = oldest_xa.clone();
            } else {
                self.cursor = self.pending_cursor.clone();
            }
        }
    }

    pub fn decode_event(&mut self, pkt: &[u8]) -> Result<Option<CdcEvent>, MysqlError> {
        match self.decode_event_ext(pkt)? {
            DecodedBinlogOutcome::None | DecodedBinlogOutcome::NeedsSchemaRefresh(_) => Ok(self.ready_queue.pop_front()),
            DecodedBinlogOutcome::Event(ev) => Ok(Some(*ev)),
        }
    }

    /// Pumps ONE inner event from an open Zstd `Transaction_payload_event` stream (`type = 40`).
    pub fn pump_active_payload(&mut self) -> Result<DecodedBinlogOutcome, MysqlError> {
        if let Some(tid) = self.pending_refreshes.pop_front() {
            return Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid));
        }
        if let Some(ev) = self.ready_queue.pop_front() {
            return Ok(DecodedBinlogOutcome::Event(Box::new(ev)));
        }
        loop {
            let (next_pkt, outer_pos) = match self.active_payload.as_mut() {
                None => return Ok(DecodedBinlogOutcome::None),
                Some(reader) => {
                    let pos = reader.outer_next_pos();
                    match reader.next_event()? {
                        Some(p) => (p, pos),
                        None => {
                            self.active_payload = None;
                            return Ok(DecodedBinlogOutcome::None);
                        }
                    }
                }
            };
            let out = self.decode_event_core(&next_pkt, false, Some(outer_pos))?;
            if !matches!(out, DecodedBinlogOutcome::None) {
                return Ok(out);
            }
        }
    }

    pub fn decode_event_ext(&mut self, pkt: &[u8]) -> Result<DecodedBinlogOutcome, MysqlError> {
        self.decode_event_core(pkt, true, None)
    }

    fn decode_event_core(
        &mut self,
        pkt: &[u8],
        has_outer_checksum: bool,
        override_next_pos: Option<u32>,
    ) -> Result<DecodedBinlogOutcome, MysqlError> {
        if pkt.len() < 19 { return Err(MysqlError::Protocol("truncated 19B MySQL Binlog v4 header".into())); }
        let ts_sec = i64::from(u32::from_le_bytes([pkt[0], pkt[1], pkt[2], pkt[3]]));
        let event_type = pkt[4];
        let header_server_id = u32::from_le_bytes([pkt[5], pkt[6], pkt[7], pkt[8]]);
        let raw_next_pos = u32::from_le_bytes([pkt[13], pkt[14], pkt[15], pkt[16]]);
        let next_pos = override_next_pos.unwrap_or(raw_next_pos);
        if next_pos > 0 { self.pending_cursor.pos = next_pos; }

        if event_type == 15 {
            self.table_maps.clear();
            if has_outer_checksum && pkt.len() >= 19 + 57 + 5 && matches!(pkt[pkt.len() - 5], 0 | 1) {
                let n = pkt.len();
                let expected = u32::from_le_bytes([pkt[n - 4], pkt[n - 3], pkt[n - 2], pkt[n - 1]]);
                if crc32_ieee(&pkt[..n - 4]) == expected {
                    self.checksum_bytes = usize::from(pkt[n - 5] == 1) * 4;
                    return Ok(DecodedBinlogOutcome::None);
                }
            }
            if has_outer_checksum && pkt.last() == Some(&0) { self.checksum_bytes = 0; }
            return Ok(DecodedBinlogOutcome::None);
        }
        let csum_len = if has_outer_checksum { self.checksum_bytes } else { 0 };
        if csum_len == 4 && pkt.len() >= 23 {
            let n = pkt.len();
            let expected = u32::from_le_bytes([pkt[n - 4], pkt[n - 3], pkt[n - 2], pkt[n - 1]]);
            let actual = crc32_ieee(&pkt[..n - 4]);
            if expected != actual {
                return Err(MysqlError::Protocol(format!(
                    "MySQL binlog CRC32 mismatch on event {event_type}: expected 0x{expected:08x}, got 0x{actual:08x}"
                )));
            }
        }
        let end = pkt.len().saturating_sub(csum_len).max(19);
        let body = &pkt[19..end];
        match event_type {
            4 => {
                self.table_maps.clear();
                if body.len() >= 8 {
                    self.pending_cursor.pos = u64::from_le_bytes(body[0..8].try_into().expect("8B")) as u32;
                    let fname = String::from_utf8_lossy(&body[8..]).trim_end_matches('\0').to_string();
                    if !fname.is_empty() { self.pending_cursor.file = fname; }
                    self.seal_committed_cursor();
                }
                Ok(DecodedBinlogOutcome::None)
            }
            33 => {
                // GTID_LOG_EVENT: stage pending_gtid ONLY — NEVER merge into executed_gtid_set until COMMIT!
                if body.len() >= 25 {
                    let mut sid = [0u8; 16];
                    sid.copy_from_slice(&body[1..17]);
                    let gno = u64::from_le_bytes(body[17..25].try_into().expect("8B"));
                    self.pending_gtid = Some(PendingGtid::Mysql { sid, gno });
                }
                Ok(DecodedBinlogOutcome::None)
            }
            35 => {
                // PREVIOUS_GTIDS_EVENT: baseline of committed GTIDs prior to this binlog file.
                let prev = MysqlGtidSet::decode_previous_gtids_body(body)?;
                self.executed_mysql_gtids.merge(&prev);
                self.mysql_gtid_baseline_known = true;
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            0xA2 => {
                // MariaDB GTID_EVENT: abort any orphan non-XA txn, stage pending_gtid, and open a
                // non-XA Begin only when not standalone and not an XA group (FL_PREPARED_XA/FL_COMPLETED_XA).
                let ev = decode_mariadb_gtid_event(body, header_server_id)?;
                let orphan = self.current_xid.take();
                if let Some(ox) = orphan {
                    self.on_txn_aborted(ox);
                }
                self.pending_gtid = Some(PendingGtid::MariaDb {
                    domain_id: ev.domain_id, server_id: ev.server_id,
                    seq_no: ev.seq_no, standalone: ev.is_standalone(),
                });
                if !ev.is_standalone() && !ev.is_prepared_xa() && !ev.is_completed_xa() {
                    let xid = self.synthetic_xid;
                    self.synthetic_xid += 1;
                    self.current_xid = Some(xid);
                    let beg = CdcEvent::Begin {
                        xid,
                        cursor: self.pending_cursor.to_opaque(),
                        commit_ts_ms: ts_sec * 1_000,
                    };
                    if let Some(ox) = orphan {
                        self.ready_queue.push_back(beg);
                        return Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid: ox })));
                    }
                    return Ok(DecodedBinlogOutcome::Event(Box::new(beg)));
                }
                if let Some(ox) = orphan {
                    return Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Abort { xid: ox })));
                }
                Ok(DecodedBinlogOutcome::None)
            }
            0xA3 => {
                // MariaDB GTID_LIST_EVENT: baseline committed domain->(server, seq) map.
                let list = decode_mariadb_gtid_list_event(body)?;
                self.executed_mariadb_gtids.merge(&list);
                self.mariadb_gtid_baseline_known = true;
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::None)
            }
            38 => self.handle_xa_prepare_event(body, ts_sec),
            40 => {
                // MySQL 8.0 Transaction_payload_event (Zstd): open lazy 1-event-at-a-time stream!
                self.active_payload = Some(StreamingPayloadEventReader::open(body, next_pos)?);
                self.pump_active_payload()
            }
            2 => self.handle_query_event(body, ts_sec),
            16 => {
                let hw_xid = if body.len() >= 8 { u64::from_le_bytes(body[0..8].try_into().expect("8B")) } else { 0 };
                let xid = self.current_xid.take().unwrap_or(hw_xid);
                self.on_txn_committed(xid);
                self.commit_pending_gtid();
                self.seal_committed_cursor();
                Ok(DecodedBinlogOutcome::Event(Box::new(CdcEvent::Commit {
                    xid,
                    cursor: self.last_txn_boundary_cursor.to_opaque(),
                    commit_ts_ms: ts_sec * 1_000,
                })))
            }
            19 => self.handle_table_map_event(body),
            23..=25 | 30..=32 => self.handle_rows_event(event_type, body),
            _ => Ok(DecodedBinlogOutcome::None),
        }
    }
}
