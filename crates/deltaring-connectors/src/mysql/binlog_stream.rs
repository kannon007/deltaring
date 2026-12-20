//! MySQL 8.0 / MariaDB Network Binlog Stream, GTID Handshake, Zstd Pump & Failover Re-Seek
//! (`MysqlBinlogStream`).

use std::thread;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor, TableId, TableSpec,
};

use super::binlog::{DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder};
use super::binlog_fence::{
    fence_mysql_binlog, map_dump_err, parse_host_port, query_master_cursor,
    send_binlog_dump_blocking, start_mariadb_gtid_dump,
};
use super::binlog_sql::ShadowTableFilter;
use super::flavor::MysqlServerFlavor;
use super::gtid::is_binlog_purged_error;
use super::source::{discover_single_mysql_table, DiscoveredMysqlTable};
use super::wire::{MysqlError, MysqlWireClient};

const BINLOG_EVENT_HEARTBEAT: u8 = 27;
const BINLOG_EVENT_HEARTBEAT_V2: u8 = 41;

#[inline]
fn is_heartbeat_event(pkt: &[u8]) -> bool {
    pkt.len() >= 19 && matches!(pkt[4], BINLOG_EVENT_HEARTBEAT | BINLOG_EVENT_HEARTBEAT_V2)
}

#[inline]
fn is_timeout_io_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("timed out") || lower.contains("would block")
        || lower.contains("os error 10060") || lower.contains("os error 11") || lower.contains("os error 35")
}

pub struct MysqlBinlogStream {
    client: MysqlWireClient,
    meta_client: Option<MysqlWireClient>,
    server_id: u32,
    decoder: MysqlBinlogDecoder,
    endpoints: Vec<(String, u16)>,
    endpoint_idx: usize,
    use_gtid: bool,
    max_failover_attempts: u32,
    failover_backoff: Duration,
    checksum_negotiated: bool,
    dump_active: bool,
    had_prior_dump: bool,
}

impl MysqlBinlogStream {
    pub fn new(client: MysqlWireClient, server_id: u32, initial: MysqlBinlogCursor) -> Self {
        let primary = (client.config().host.clone(), client.config().port);
        Self {
            client,
            meta_client: None,
            server_id: server_id.max(2),
            decoder: MysqlBinlogDecoder::new(initial),
            endpoints: vec![primary],
            endpoint_idx: 0,
            use_gtid: false,
            max_failover_attempts: 0,
            failover_backoff: Duration::from_millis(250),
            checksum_negotiated: false,
            dump_active: false,
            had_prior_dump: false,
        }
    }

    pub fn with_metadata_client(mut self, meta_client: MysqlWireClient) -> Self {
        self.meta_client = Some(meta_client);
        self
    }

    /// Configures MySQL/MariaDB production edge behaviors: GTID dump mode, failover endpoints,
    /// shadow-table noise filter patterns, and failover retry/backoff bounds.
    pub fn with_edge_options(
        mut self,
        failover_endpoints: Vec<String>,
        use_gtid: bool,
        shadow_patterns: Vec<String>,
        max_failover_attempts: u32,
        failover_backoff: Duration,
    ) -> Self {
        let default_port = self.client.config().port;
        for raw in failover_endpoints {
            if let Some(ep) = parse_host_port(&raw, default_port) {
                if !self.endpoints.contains(&ep) {
                    self.endpoints.push(ep);
                }
            }
        }
        self.use_gtid = use_gtid;
        if !shadow_patterns.is_empty() {
            self.decoder.set_shadow_filter(ShadowTableFilter::new(shadow_patterns));
        }
        self.max_failover_attempts = max_failover_attempts;
        self.failover_backoff = failover_backoff.max(Duration::from_millis(20));
        self
    }

    pub fn register_table_schema(&mut self, table: TableId, schema: SchemaRef) {
        self.decoder.register_table_schema(table, schema);
    }

    pub fn register_discovered_table(&mut self, disc: &DiscoveredMysqlTable) {
        self.decoder.register_discovered_table(disc);
    }

    pub fn cursor(&self) -> &MysqlBinlogCursor { &self.decoder.cursor }
    pub fn decoder(&self) -> &MysqlBinlogDecoder { &self.decoder }
    pub fn server_flavor(&self) -> MysqlServerFlavor { self.client.server_flavor() }
    pub fn is_mariadb(&self) -> bool { self.client.is_mariadb() }
    pub fn active_endpoint(&self) -> (&str, u16) {
        (&self.client.config().host, self.client.config().port)
    }

    fn ensure_fresh_command_session(&mut self) -> Result<(), ConnectorError> {
        if self.client.is_closed() || self.had_prior_dump {
            self.client.reconnect().map_err(|e| ConnectorError::Transport(e.to_string()))?;
            self.checksum_negotiated = false;
            self.dump_active = false;
            self.had_prior_dump = false;
        }
        Ok(())
    }

    fn heartbeat_period_ns(&self) -> u64 {
        let io_ns = u64::try_from(self.client.config().io_timeout.as_nanos()).unwrap_or(u64::MAX);
        let third = (io_ns / 3).max(10_000_000);
        third.min(1_000_000_000)
    }

    fn negotiate_checksum_and_start_dump(&mut self) -> Result<(), ConnectorError> {
        self.ensure_fresh_command_session()?;
        if self.decoder.cursor.file.is_empty() && !self.use_gtid {
            let c = query_master_cursor(&mut self.client)?;
            self.decoder.reset_cursors(c);
        }
        if !self.checksum_negotiated {
            if self.client.execute("SET @source_binlog_checksum = 'CRC32'").is_ok()
                || self.client.execute("SET @master_binlog_checksum = 'CRC32'").is_ok()
            {
                self.decoder.set_checksum_crc32(true);
            } else {
                self.client
                    .execute("SET @source_binlog_checksum = 'NONE'")
                    .or_else(|_| self.client.execute("SET @master_binlog_checksum = 'NONE'"))
                    .map_err(|e| ConnectorError::Transport(format!("binlog checksum negotiation failed: {e}")))?;
                self.decoder.set_checksum_crc32(false);
            }
            let hb_ns = self.heartbeat_period_ns();
            let _ = self.client.execute(&format!(
                "SET @source_heartbeat_period = {hb_ns}, @master_heartbeat_period = {hb_ns}"
            ));
            self.checksum_negotiated = true;
        }

        let mariadb_gtid_ready = self.use_gtid
            && self.client.server_flavor().uses_mariadb_gtid()
            && (!self.decoder.executed_mariadb_gtids().is_empty() || self.decoder.cursor.file.is_empty());
        if mariadb_gtid_ready {
            start_mariadb_gtid_dump(&mut self.client, &mut self.decoder, self.server_id)?;
        } else if self.use_gtid && self.server_gtid_mode_on() && !self.decoder.executed_mysql_gtids().is_empty() {
            // MySQL 8.0 blocking COM_BINLOG_DUMP_GTID (0x1E) using strictly committed executed_gtid_set!
            let gtid_set = self.decoder.executed_mysql_gtids().clone();
            self.client
                .send_binlog_dump_gtid(self.server_id, &gtid_set, false)
                .map_err(map_dump_err)?;
        } else {
            if self.decoder.cursor.file.is_empty() {
                let c = query_master_cursor(&mut self.client)?;
                self.decoder.reset_cursors(c);
            }
            send_binlog_dump_blocking(
                &mut self.client,
                self.server_id,
                &self.decoder.cursor.file,
                self.decoder.cursor.pos,
            )
            .map_err(map_dump_err)?;
        }
        self.dump_active = true;
        self.had_prior_dump = true;
        Ok(())
    }

    fn server_gtid_mode_on(&mut self) -> bool {
        self.client
            .query("SELECT @@gtid_mode")
            .ok()
            .and_then(|qr| qr.rows.first().and_then(|r| r.first()).and_then(Option::as_deref).map(|b| b.eq_ignore_ascii_case(b"ON")))
            .unwrap_or(false)
    }

    /// Attempts primary/replica failover cycling through configured endpoints and re-seeking
    /// from the strictly committed `executed_gtid_set`. Fast-fails on purged binlogs.
    fn attempt_failover_reconnect(&mut self) -> Result<(), ConnectorError> {
        self.dump_active = false;
        self.checksum_negotiated = false;
        self.had_prior_dump = false;
        self.decoder.on_transport_disconnect();
        if self.max_failover_attempts == 0 || !self.use_gtid {
            return Err(ConnectorError::Transport("MySQL binlog connection lost".into()));
        }
        let mut last_err: Option<ConnectorError> = None;
        for attempt in 0..self.max_failover_attempts {
            self.endpoint_idx = (self.endpoint_idx + 1) % self.endpoints.len();
            let (host, port) = self.endpoints[self.endpoint_idx].clone();
            if attempt > 0 {
                thread::sleep(self.failover_backoff);
            }
            match self.client.reconnect_to(&host, port) {
                Ok(()) => {
                    self.meta_client = self.client.open_sibling().ok();
                    match self.negotiate_checksum_and_start_dump() {
                        Ok(()) => return Ok(()),
                        Err(e @ ConnectorError::PreflightRejected(_)) => return Err(e),
                        Err(e) => last_err = Some(e),
                    }
                }
                Err(e) => last_err = Some(ConnectorError::Transport(e.to_string())),
            }
        }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("MySQL failover endpoints exhausted".into())))
    }

    fn refresh_table_schema(&mut self, tid: TableId) -> Result<Option<CdcEvent>, ConnectorError> {
        if self.meta_client.is_none() {
            let mc = self.client.open_sibling().map_err(|e| {
                self.dump_active = false;
                ConnectorError::Transport(format!("open sibling MySQL metadata client for '{tid}' failed: {e}"))
            })?;
            self.meta_client = Some(mc);
        }
        if let Some(ref mut mc) = self.meta_client {
            if let Some(disc) = discover_single_mysql_table(mc, &tid.namespace, &tid.name)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?
            {
                let spec = TableSpec::new(tid.clone(), disc.to_source_arrow_schema(), disc.pk_columns.clone());
                self.decoder.register_discovered_table(&disc);
                return Ok(Some(CdcEvent::SchemaChanged {
                    xid: None,
                    table: tid,
                    new_spec: spec,
                    cursor: self.decoder.pending_opaque_cursor(),
                }));
            }
        }
        Ok(None)
    }
}

impl MultiplexedCdcStream for MysqlBinlogStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        self.ensure_fresh_command_session()?;
        let (fence, high) = fence_mysql_binlog(&mut self.client)?;
        if self.decoder.cursor.file.is_empty() {
            self.decoder.reset_cursors(high);
        }
        Ok(fence)
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(queued) = self.decoder.pop_queued_event() {
            return Ok(Some(queued));
        }
        if let Some(tid) = self.decoder.pop_pending_refresh() {
            if let Some(ev) = self.refresh_table_schema(tid)? {
                return Ok(Some(ev));
            }
        }
        if !self.dump_active && !self.decoder.has_active_payload() {
            self.negotiate_checksum_and_start_dump()?;
        }
        loop {
            while self.decoder.has_active_payload() {
                match self.decoder.pump_active_payload() {
                    Ok(DecodedBinlogOutcome::None) => {}
                    Ok(DecodedBinlogOutcome::Event(ev)) => return Ok(Some(*ev)),
                    Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid)) => {
                        if let Some(ev) = self.refresh_table_schema(tid)? {
                            return Ok(Some(ev));
                        }
                    }
                    Err(e) => {
                        self.dump_active = false;
                        return Err(ConnectorError::Protocol(e.to_string()));
                    }
                }
            }
            if !self.dump_active {
                self.negotiate_checksum_and_start_dump()?;
            }
            match self.client.read_binlog_packet() {
                Ok(Some(pkt)) => {
                    let is_hb = is_heartbeat_event(&pkt);
                    match self.decoder.decode_event_ext(&pkt) {
                        Ok(DecodedBinlogOutcome::None) => {
                            if let Some(q) = self.decoder.pop_queued_event() {
                                return Ok(Some(q));
                            }
                            if is_hb {
                                return Ok(None);
                            }
                        }
                        Ok(DecodedBinlogOutcome::Event(ev)) => return Ok(Some(*ev)),
                        Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid)) => {
                            if let Some(ev) = self.refresh_table_schema(tid)? {
                                return Ok(Some(ev));
                            }
                        }
                        Err(e) => {
                            self.dump_active = false;
                            return Err(ConnectorError::Protocol(e.to_string()));
                        }
                    }
                }
                Ok(None) => {
                    self.dump_active = false;
                    self.decoder.on_transport_disconnect();
                    return Ok(self.decoder.pop_queued_event());
                }
                Err(MysqlError::Io(ref msg)) if is_timeout_io_error(msg) => {
                    if self.client.is_closed() {
                        if self.max_failover_attempts > 0 && self.use_gtid {
                            self.attempt_failover_reconnect()?;
                            if let Some(abort_ev) = self.decoder.pop_queued_event() {
                                return Ok(Some(abort_ev));
                            }
                            continue;
                        }
                        self.dump_active = false;
                        self.decoder.on_transport_disconnect();
                        return Ok(self.decoder.pop_queued_event());
                    }
                    return Ok(None);
                }
                Err(e) if is_binlog_purged_error(&e) => {
                    self.dump_active = false;
                    return Err(map_dump_err(e));
                }
                Err(e @ (MysqlError::Io(_) | MysqlError::Server { code: 1053 | 2006 | 2013, .. })) => {
                    if self.max_failover_attempts > 0 && self.use_gtid {
                        self.attempt_failover_reconnect()?;
                        if let Some(abort_ev) = self.decoder.pop_queued_event() {
                            return Ok(Some(abort_ev));
                        }
                        continue;
                    }
                    self.dump_active = false;
                    self.decoder.on_transport_disconnect();
                    return Err(ConnectorError::Transport(e.to_string()));
                }
                Err(e) => {
                    self.dump_active = false;
                    return Err(map_dump_err(e));
                }
            }
        }
    }

    fn ack_cursor(&mut self, _min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        if let Some(ref mut mc) = self.meta_client {
            if let Ok(Some(disc)) = discover_single_mysql_table(mc, &spec.id.namespace, &spec.id.name) {
                self.decoder.register_discovered_table(&disc);
                return Ok(());
            }
        }
        self.decoder.register_table_schema(spec.id.clone(), spec.schema.clone());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use crate::mysql::json_bin::crc32_ieee;
    use crate::mysql::wire::MysqlClientConfig;

    fn write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
        let n = payload.len();
        let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
        s.write_all(&hdr).unwrap();
        s.write_all(payload).unwrap();
        s.flush().unwrap();
    }

    fn read_pkt(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        s.read_exact(&mut hdr).unwrap();
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        let mut buf = vec![0u8; len];
        if len > 0 { s.read_exact(&mut buf).unwrap(); }
        (hdr[3], buf)
    }

    fn handshake_and_accept_queries(s: &mut TcpStream) -> (bool, u16) {
        let mut hs = vec![10u8];
        hs.extend_from_slice(b"8.0.36-mock\0");
        hs.extend_from_slice(&1u32.to_le_bytes());
        hs.extend_from_slice(b"12345678\0");
        hs.extend_from_slice(&0xF7FFu16.to_le_bytes());
        hs.push(45);
        hs.extend_from_slice(&0x0002u16.to_le_bytes());
        hs.extend_from_slice(&0x0008u16.to_le_bytes());
        hs.push(21);
        hs.extend_from_slice(&[0u8; 10]);
        hs.extend_from_slice(b"123456789012\0");
        hs.extend_from_slice(b"mysql_native_password\0");
        write_pkt(s, 0, &hs);
        let (cseq, _) = read_pkt(s);
        write_pkt(s, cseq.wrapping_add(1), &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
        let mut saw_hb_set = false;
        loop {
            let (_seq, pkt) = read_pkt(s);
            if pkt[0] == 0x03 {
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql.contains("@source_heartbeat_period") && sql.contains("@master_heartbeat_period") {
                    saw_hb_set = true;
                }
                write_pkt(s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
            } else if pkt[0] == 0x12 {
                let flags = u16::from_le_bytes([pkt[5], pkt[6]]);
                return (saw_hb_set, flags);
            }
        }
    }

    fn wrap_binlog_ev(etype: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
        let total = (19 + body.len() + 4) as u32;
        let mut p = vec![0x00];
        p.extend_from_slice(&1_700_000_000u32.to_le_bytes());
        p.push(etype);
        p.extend_from_slice(&1u32.to_le_bytes());
        p.extend_from_slice(&total.to_le_bytes());
        p.extend_from_slice(&next_pos.to_le_bytes());
        p.extend_from_slice(&0u16.to_le_bytes());
        p.extend_from_slice(body);
        let crc = crc32_ieee(&p[1..]);
        p.extend_from_slice(&crc.to_le_bytes());
        p
    }

    #[test]
    fn blocking_dump_heartbeat_keeps_session_open_without_reconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let (saw_hb, flags) = handshake_and_accept_queries(&mut s);
            assert!(saw_hb, "must configure @source_heartbeat_period / @master_heartbeat_period");
            assert_eq!(flags, 0x0000, "COM_BINLOG_DUMP must be blocking (flags=0x0000), not NON_BLOCK");
            write_pkt(&mut s, 1, &wrap_binlog_ev(BINLOG_EVENT_HEARTBEAT, 120, b"mysql-bin.000001"));
            write_pkt(&mut s, 2, &wrap_binlog_ev(BINLOG_EVENT_HEARTBEAT_V2, 120, &[]));
            write_pkt(&mut s, 3, &wrap_binlog_ev(16, 151, &42u64.to_le_bytes()));
            // Keep socket open until client finishes reading.
            let mut drain = [0u8; 1];
            let _ = s.read(&mut drain);
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client,
            101,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        );
        assert!(stream.next_event().unwrap().is_none(), "heartbeat v1 must yield Ok(None)");
        assert!(stream.dump_active, "heartbeat v1 must keep dump_active=true");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        assert!(stream.next_event().unwrap().is_none(), "heartbeat v2 must yield Ok(None)");
        assert!(stream.dump_active, "heartbeat v2 must keep dump_active=true");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        let ev = stream.next_event().unwrap();
        assert!(matches!(ev, Some(CdcEvent::Commit { xid: 42, .. })));
        assert!(stream.dump_active);
        assert_eq!(accepts.load(Ordering::SeqCst), 1, "must NOT reconnect across idle heartbeats");
        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn server_eof_and_tcp_disconnect_trigger_reconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);
        let srv = thread::spawn(move || {
            // Connection 1: send genuine EOF (0xFE)
            let (mut s1, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let (_, flags1) = handshake_and_accept_queries(&mut s1);
            assert_eq!(flags1, 0x0000);
            write_pkt(&mut s1, 1, &[0xFE, 0x00, 0x00, 0x02, 0x00]);
            drop(s1);

            // Connection 2: client reconnects, receives XID, then server drops TCP abruptly
            let (mut s2, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let (_, flags2) = handshake_and_accept_queries(&mut s2);
            assert_eq!(flags2, 0x0000);
            write_pkt(&mut s2, 1, &wrap_binlog_ev(16, 200, &99u64.to_le_bytes()));
            drop(s2);
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client,
            102,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        );
        assert!(stream.next_event().unwrap().is_none(), "EOF returns Ok(None)");
        assert!(!stream.dump_active, "genuine server EOF must reset dump_active=false");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        let ev = stream.next_event().unwrap();
        assert!(matches!(ev, Some(CdcEvent::Commit { xid: 99, .. })));
        assert_eq!(accepts.load(Ordering::SeqCst), 2, "EOF must trigger reconnect on next poll");

        let err = stream.next_event().unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)), "TCP drop must yield Transport error");
        assert!(!stream.dump_active, "TCP drop must reset dump_active=false");
        srv.join().unwrap();
    }

    #[test]
    fn timeout_io_error_classifier() {
        assert!(is_timeout_io_error("read packet header: timed out"));
        assert!(is_timeout_io_error("read packet header: resource temporarily unavailable (os error 11)"));
        assert!(is_timeout_io_error("read packet header: operation would block"));
        assert!(is_timeout_io_error("read packet header: (os error 10060)"));
        assert!(!is_timeout_io_error("read packet header: failed to fill whole buffer"));
        assert!(!is_timeout_io_error("read packet header: connection reset by peer"));
    }

    #[test]
    fn idle_byte0_timeout_preserves_dump_while_mid_packet_timeout_aborts_open_txn() {
        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = Arc::clone(&accepts);
        let (abort_tx, abort_rx) = std::sync::mpsc::channel::<()>();
        let (reconn_ready_tx, reconn_ready_rx) = std::sync::mpsc::channel::<()>();
        let srv = thread::spawn(move || {
            // Connection 1: pause > io_timeout on byte 0 (clean idle timeout -> must NOT reconnect!),
            // then send BEGIN, then send 2 partial header bytes and wait until client emits Abort!
            let (mut s1, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let _ = handshake_and_accept_queries(&mut s1);
            thread::sleep(Duration::from_millis(140));
            write_pkt(&mut s1, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
            // Send 2 partial MySQL header bytes and stall past io_timeout to trigger mid-header timeout!
            s1.write_all(&[0x10, 0x00]).unwrap();
            s1.flush().unwrap();
            let _ = abort_rx.recv();
            drop(s1);
            let _ = reconn_ready_tx.send(());

            // Connection 2: client reconnects cleanly and replays BEGIN + XID
            let (mut s2, _) = listener.accept().unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let _ = handshake_and_accept_queries(&mut s2);
            write_pkt(&mut s2, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
            write_pkt(&mut s2, 2, &wrap_binlog_ev(16, 160, &77u64.to_le_bytes()));
            let mut drain = [0u8; 1];
            let _ = s2.read(&mut drain);
        });

        let mut cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        cfg.io_timeout = Duration::from_millis(60);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client,
            103,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        );

        // 1) Clean byte-0 timeout -> Ok(None), socket stays open & dump_active=true (no reconnect!)
        assert!(stream.next_event().unwrap().is_none(), "clean byte-0 timeout must yield Ok(None)");
        assert!(!stream.client.is_closed(), "clean byte-0 timeout must NOT poison client.closed");
        assert!(stream.dump_active, "clean byte-0 timeout must keep dump_active=true");
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        // 2) Next poll receives BEGIN on the SAME connection
        let ev1 = loop {
            if let Some(ev) = stream.next_event().unwrap() { break ev; }
        };
        let CdcEvent::Begin { xid: first_xid, .. } = ev1 else { panic!("expected Begin, got {ev1:?}"); };
        assert_eq!(accepts.load(Ordering::SeqCst), 1);

        // 3) Mid-packet timeout -> poisons socket, resets dump_active=false, calls on_transport_disconnect() -> emits Abort!
        let ev_abort = stream.next_event().unwrap();
        assert!(
            matches!(ev_abort, Some(CdcEvent::Abort { xid }) if xid == first_xid),
            "mid-txn timeout disconnect MUST emit CdcEvent::Abort for open xid={first_xid}, got {ev_abort:?}"
        );
        assert!(!stream.dump_active);
        let _ = abort_tx.send(());
        let _ = reconn_ready_rx.recv();

        // 4) Next poll reconnects and receives fresh Begin + Commit (NOT merged into stale xid!)
        let ev_beg2 = stream.next_event().unwrap();
        let CdcEvent::Begin { xid: second_xid, .. } = ev_beg2.expect("replayed Begin") else { panic!("expected Begin"); };
        assert_ne!(second_xid, first_xid, "replayed txn after Abort must get fresh xid");
        let ev_com2 = stream.next_event().unwrap();
        assert!(matches!(ev_com2, Some(CdcEvent::Commit { xid, .. }) if xid == second_xid));
        assert_eq!(accepts.load(Ordering::SeqCst), 2);
        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn mid_packet_read_timeout_triggers_gtid_ha_failover_rotation() {
        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let do_handshake = |s: &mut TcpStream| {
            let mut hs = vec![10u8];
            hs.extend_from_slice(b"8.0.36-mock\0");
            hs.extend_from_slice(&1u32.to_le_bytes());
            hs.extend_from_slice(b"12345678\0");
            hs.extend_from_slice(&0xF7FFu16.to_le_bytes());
            hs.push(45);
            hs.extend_from_slice(&0x0002u16.to_le_bytes());
            hs.extend_from_slice(&0x0008u16.to_le_bytes());
            hs.push(21);
            hs.extend_from_slice(&[0u8; 10]);
            hs.extend_from_slice(b"123456789012\0");
            hs.extend_from_slice(b"mysql_native_password\0");
            write_pkt(s, 0, &hs);
            let (cseq, _) = read_pkt(s);
            write_pkt(s, cseq.wrapping_add(1), &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
        };

        let primary_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let primary_port = primary_listener.local_addr().unwrap().port();
        let standby_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let standby_port = standby_listener.local_addr().unwrap().port();

        let primary_accepts = Arc::new(AtomicUsize::new(0));
        let standby_accepts = Arc::new(AtomicUsize::new(0));
        let pa = Arc::clone(&primary_accepts);
        let sa = Arc::clone(&standby_accepts);
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();

        let primary_srv = thread::spawn(move || {
            let (mut s1, _) = primary_listener.accept().unwrap();
            pa.fetch_add(1, Ordering::SeqCst);
            let _ = handshake_and_accept_queries(&mut s1);
            // Send BEGIN, then stall mid-header (2 partial header bytes) past io_timeout!
            write_pkt(&mut s1, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
            s1.write_all(&[0x12, 0x00]).unwrap();
            s1.flush().unwrap();
            let _ = done_rx.recv();
        });

        let standby_srv = thread::spawn(move || {
            // Connection 1: main failover connection (reconnect_to + negotiate_checksum_and_start_dump)
            let (mut s_main, _) = standby_listener.accept().unwrap();
            sa.fetch_add(1, Ordering::SeqCst);
            let h_main = thread::spawn(move || {
                do_handshake(&mut s_main);
                loop {
                    let (_seq, pkt) = read_pkt(&mut s_main);
                    if pkt[0] == 0x03 {
                        write_pkt(&mut s_main, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                    } else if pkt[0] == 0x12 || pkt[0] == 0x1E {
                        break;
                    }
                }
                write_pkt(&mut s_main, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
                write_pkt(&mut s_main, 2, &wrap_binlog_ev(16, 180, &555u64.to_le_bytes()));
                let mut drain = [0u8; 1];
                let _ = s_main.read(&mut drain);
            });
            // Connection 2: sibling metadata connection (open_sibling)
            let (mut s_sib, _) = standby_listener.accept().unwrap();
            do_handshake(&mut s_sib);
            let mut hdr = [0u8; 4];
            while s_sib.read_exact(&mut hdr).is_ok() {
                let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
                let mut buf = vec![0u8; len];
                if len > 0 && s_sib.read_exact(&mut buf).is_err() { break; }
                if buf.first() == Some(&0x03) {
                    write_pkt(&mut s_sib, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                } else {
                    break;
                }
            }
            h_main.join().unwrap();
        });

        let mut cfg = MysqlClientConfig::new("127.0.0.1", primary_port, "root", None);
        cfg.io_timeout = Duration::from_millis(60);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client,
            104,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        )
        .with_edge_options(
            vec![format!("127.0.0.1:{standby_port}")],
            true,
            Vec::new(),
            2,
            Duration::from_millis(20),
        );

        let ev1 = stream.next_event().unwrap().expect("Begin from primary");
        let CdcEvent::Begin { xid: primary_xid, .. } = ev1 else { panic!("expected Begin, got {ev1:?}"); };
        assert_eq!(stream.active_endpoint(), ("127.0.0.1", primary_port));

        // Mid-packet timeout MUST rotate to standby via attempt_failover_reconnect() AND emit Abort!
        let ev_abort = stream.next_event().unwrap();
        assert!(
            matches!(ev_abort, Some(CdcEvent::Abort { xid }) if xid == primary_xid),
            "expected Abort for interrupted primary txn, got {ev_abort:?}"
        );
        assert_eq!(
            stream.active_endpoint(),
            ("127.0.0.1", standby_port),
            "mid-packet timeout must fail over to standby replica"
        );
        assert_eq!(standby_accepts.load(Ordering::SeqCst), 1);
        assert_eq!(primary_accepts.load(Ordering::SeqCst), 1, "must NOT reconnect to stalled primary");

        let ev_beg2 = stream.next_event().unwrap().expect("Begin from standby");
        let CdcEvent::Begin { xid: standby_xid, .. } = ev_beg2 else { panic!("expected Begin, got {ev_beg2:?}"); };
        assert_ne!(standby_xid, primary_xid);
        let ev_com2 = stream.next_event().unwrap();
        assert!(matches!(ev_com2, Some(CdcEvent::Commit { xid, .. }) if xid == standby_xid));

        let _ = done_tx.send(());
        drop(stream);
        standby_srv.join().unwrap();
        primary_srv.join().unwrap();
    }
}
