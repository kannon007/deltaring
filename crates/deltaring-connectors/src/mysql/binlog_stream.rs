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
    send_binlog_dump_blocking, server_gtid_mode_on, start_mariadb_gtid_dump,
    start_mysql_gtid_dump,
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
    binlog_pkt_buf: Vec<u8>,
}

impl MysqlBinlogStream {
    pub fn new(client: MysqlWireClient, server_id: u32, initial: MysqlBinlogCursor) -> Self {
        let primary = (client.config().host.clone(), client.config().port);
        Self {
            client, meta_client: None, server_id: server_id.max(2),
            decoder: MysqlBinlogDecoder::new(initial), endpoints: vec![primary], endpoint_idx: 0,
            use_gtid: false, max_failover_attempts: 0, failover_backoff: Duration::from_millis(250),
            checksum_negotiated: false, dump_active: false, had_prior_dump: false,
            binlog_pkt_buf: Vec::with_capacity(64 * 1024),
        }
    }

    pub fn with_metadata_client(mut self, meta_client: MysqlWireClient) -> Self {
        self.meta_client = Some(meta_client);
        self
    }

    /// Configures MySQL/MariaDB production edge behaviors: GTID dump mode, failover endpoints,
    /// shadow-table noise filter patterns, and failover retry/backoff bounds.
    pub fn with_edge_options(
        mut self, failover_endpoints: Vec<String>, use_gtid: bool, shadow_patterns: Vec<String>,
        max_failover_attempts: u32, failover_backoff: Duration,
    ) -> Self {
        let default_port = self.client.config().port;
        for raw in failover_endpoints {
            if let Some(ep) = parse_host_port(&raw, default_port) {
                if !self.endpoints.contains(&ep) { self.endpoints.push(ep); }
            }
        }
        self.use_gtid = use_gtid;
        if !shadow_patterns.is_empty() { self.decoder.set_shadow_filter(ShadowTableFilter::new(shadow_patterns)); }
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
            if self.had_prior_dump || self.dump_active { self.decoder.on_transport_disconnect(); }
            self.client.reconnect().map_err(|e| ConnectorError::Transport(e.to_string()))?;
            (self.checksum_negotiated, self.dump_active, self.had_prior_dump) = (false, false, false);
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
            let crc32_ok = if self
                .client
                .execute("SET @source_binlog_checksum = 'CRC32', @master_binlog_checksum = 'CRC32'")
                .is_ok()
            {
                true
            } else {
                let s_ok = self.client.execute("SET @source_binlog_checksum = 'CRC32'").is_ok();
                let m_ok = self.client.execute("SET @master_binlog_checksum = 'CRC32'").is_ok();
                s_ok || m_ok
            };
            if crc32_ok {
                let use_crc32 = match self.client.query("SELECT @@global.binlog_checksum") {
                    Ok(qr) => qr
                        .rows
                        .first()
                        .and_then(|r| r.first())
                        .and_then(Option::as_deref)
                        .map(|b| !b.trim_ascii().eq_ignore_ascii_case(b"NONE"))
                        .unwrap_or(true),
                    Err(MysqlError::Server { code: 1193, .. }) => false,
                    Err(_) => true,
                };
                self.decoder.set_checksum_crc32(use_crc32);
            } else {
                let none_ok = self
                    .client
                    .execute("SET @source_binlog_checksum = 'NONE', @master_binlog_checksum = 'NONE'")
                    .is_ok()
                    || {
                        let s_ok = self.client.execute("SET @source_binlog_checksum = 'NONE'").is_ok();
                        let m_ok = self.client.execute("SET @master_binlog_checksum = 'NONE'").is_ok();
                        s_ok || m_ok
                    };
                if !none_ok {
                    return Err(ConnectorError::Transport("binlog checksum negotiation failed".into()));
                }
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
        } else if self.use_gtid
            && !self.client.server_flavor().uses_mariadb_gtid()
            && server_gtid_mode_on(&mut self.client)
        {
            start_mysql_gtid_dump(&mut self.client, &mut self.decoder, self.server_id)?;
        } else {
            if self.decoder.cursor.file.is_empty() {
                let c = query_master_cursor(&mut self.client)?;
                self.decoder.reset_cursors(c);
            }
            send_binlog_dump_blocking(&mut self.client, self.server_id, &self.decoder.cursor.file, self.decoder.cursor.pos).map_err(map_dump_err)?;
        }
        self.dump_active = true;
        self.had_prior_dump = true;
        Ok(())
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

    fn ensure_meta_client(&mut self) -> Result<&mut MysqlWireClient, ConnectorError> {
        if self.meta_client.is_none() {
            let mc = self.client.open_sibling().map_err(|e| {
                ConnectorError::Transport(format!("open sibling MySQL metadata client failed: {e}"))
            })?;
            self.meta_client = Some(mc);
        }
        let mc = self.meta_client.as_mut().expect("meta_client");
        if mc.is_closed() {
            mc.reconnect().map_err(|e| ConnectorError::Transport(format!("reconnect MySQL metadata client failed: {e}")))?;
        }
        Ok(mc)
    }

    fn with_meta_query_retry<T>(
        &mut self,
        mut op: impl FnMut(&mut MysqlWireClient) -> Result<T, MysqlError>,
    ) -> Result<T, ConnectorError> {
        let mc = self.ensure_meta_client()?;
        match op(mc) {
            Ok(v) => Ok(v),
            Err(MysqlError::Io(_)) | Err(MysqlError::Server { code: 2006 | 2013 | 4031, .. }) => {
                mc.reconnect().map_err(|e| ConnectorError::Transport(format!("reconnect MySQL metadata client failed: {e}")))?;
                op(mc).map_err(|e| ConnectorError::Transport(e.to_string()))
            }
            Err(e) => Err(ConnectorError::Transport(e.to_string())),
        }
    }

    fn refresh_table_schema(&mut self, tid: TableId) -> Result<Option<CdcEvent>, ConnectorError> {
        let (ns, tbl) = (tid.namespace.clone(), tid.name.clone());
        let disc = match self.with_meta_query_retry(|mc| discover_single_mysql_table(mc, &ns, &tbl)) {
            Ok(d) => d,
            Err(e) => {
                if self.decoder.pending_refreshes.front() != Some(&tid) {
                    self.decoder.pending_refreshes.push_front(tid);
                }
                return Err(e);
            }
        };
        if let Some(disc) = disc {
            let spec = TableSpec::new(tid.clone(), disc.to_source_arrow_schema(), disc.pk_columns.clone());
            let active_xid = self.decoder.active_xid();
            self.decoder.register_refreshed_table(&disc);
            if let Some(tx) = active_xid {
                self.decoder.record_pending_schema_change(tid.clone(), spec.clone(), tx);
            }
            return Ok(Some(CdcEvent::SchemaChanged {
                xid: active_xid,
                table: tid,
                new_spec: spec,
                cursor: self.decoder.pending_opaque_cursor(),
            }));
        }
        Ok(None)
    }
}

impl MultiplexedCdcStream for MysqlBinlogStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let (fence, high) = if self.dump_active || self.had_prior_dump {
            let mc = self.ensure_meta_client()?;
            match fence_mysql_binlog(mc) {
                Ok(res) => res,
                Err(ConnectorError::Transport(ref msg))
                    if mc.is_closed() || msg.contains("MySQL error 2006") || msg.contains("MySQL error 2013") || msg.contains("MySQL error 4031") =>
                {
                    mc.reconnect().map_err(|e| ConnectorError::Transport(format!("reconnect MySQL metadata client failed: {e}")))?;
                    fence_mysql_binlog(mc)?
                }
                Err(e) => return Err(e),
            }
        } else {
            self.ensure_fresh_command_session()?;
            fence_mysql_binlog(&mut self.client)?
        };
        if self.decoder.cursor.file.is_empty() { self.decoder.reset_cursors(high); }
        Ok(fence)
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(queued) = self.decoder.pop_queued_event() { return Ok(Some(queued)); }
        while let Some(tid) = self.decoder.pop_pending_refresh() {
            if let Some(ev) = self.refresh_table_schema(tid)? { return Ok(Some(ev)); }
        }
        if !self.dump_active && !self.decoder.has_active_payload() { self.negotiate_checksum_and_start_dump()?; }
        loop {
            while self.decoder.has_active_payload() {
                match self.decoder.pump_active_payload() {
                    Ok(DecodedBinlogOutcome::None) => {}
                    Ok(DecodedBinlogOutcome::Event(ev)) => return Ok(Some(*ev)),
                    Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid)) => {
                        if let Some(ev) = self.refresh_table_schema(tid)? { return Ok(Some(ev)); }
                    }
                    Err(e) => { self.dump_active = false; return Err(ConnectorError::Protocol(e.to_string())); }
                }
            }
            if !self.dump_active { self.negotiate_checksum_and_start_dump()?; }
            if let Some(queued) = self.decoder.pop_queued_event() { return Ok(Some(queued)); }
            while let Some(tid) = self.decoder.pop_pending_refresh() {
                if let Some(ev) = self.refresh_table_schema(tid)? { return Ok(Some(ev)); }
            }
            if self.binlog_pkt_buf.capacity() > 4 * 1024 * 1024 && self.binlog_pkt_buf.len() < 64 * 1024 {
                self.binlog_pkt_buf.shrink_to(64 * 1024);
            }
            let poll_timeout = self.client.config().io_timeout.min(Duration::from_millis(100));
            match self.client.read_binlog_packet_into_timeout(poll_timeout, &mut self.binlog_pkt_buf) {
                Ok(Some(pkt)) => {
                    let is_hb = is_heartbeat_event(pkt);
                    match self.decoder.decode_event_ext(pkt) {
                        Ok(DecodedBinlogOutcome::None) => {
                            if let Some(q) = self.decoder.pop_queued_event() { return Ok(Some(q)); }
                            if is_hb { return Ok(None); }
                        }
                        Ok(DecodedBinlogOutcome::Event(ev)) => return Ok(Some(*ev)),
                        Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid)) => {
                            if let Some(ev) = self.refresh_table_schema(tid)? { return Ok(Some(ev)); }
                        }
                        Err(e) => { self.dump_active = false; return Err(ConnectorError::Protocol(e.to_string())); }
                    }
                }
                Ok(None) => { self.dump_active = false; self.decoder.on_transport_disconnect(); return Ok(self.decoder.pop_queued_event()); }
                Err(MysqlError::Io(ref msg)) if is_timeout_io_error(msg) => {
                    if self.client.is_closed() {
                        if self.max_failover_attempts > 0 && self.use_gtid {
                            self.attempt_failover_reconnect()?;
                            if let Some(abort_ev) = self.decoder.pop_queued_event() { return Ok(Some(abort_ev)); }
                            continue;
                        }
                        self.dump_active = false;
                        self.decoder.on_transport_disconnect();
                        return self.decoder.pop_queued_event().map(Some)
                            .ok_or_else(|| ConnectorError::Transport(msg.clone()));
                    }
                    return Ok(None);
                }
                Err(e) if is_binlog_purged_error(&e) => { self.dump_active = false; return Err(map_dump_err(e)); }
                Err(e @ (MysqlError::Io(_) | MysqlError::Server { code: 1053 | 2006 | 2013, .. })) => {
                    if self.max_failover_attempts > 0 && self.use_gtid {
                        self.attempt_failover_reconnect()?;
                        if let Some(abort_ev) = self.decoder.pop_queued_event() { return Ok(Some(abort_ev)); }
                        continue;
                    }
                    self.dump_active = false;
                    self.decoder.on_transport_disconnect();
                    return Err(ConnectorError::Transport(e.to_string()));
                }
                Err(e) => { self.dump_active = false; return Err(map_dump_err(e)); }
            }
        }
    }

    fn ack_cursor(&mut self, _min_committed: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }

    fn register_table_schema(&mut self, spec: &TableSpec) -> Result<(), ConnectorError> {
        let (ns, tbl) = (&spec.id.namespace, &spec.id.name);
        if let Some(disc) = self.with_meta_query_retry(|mc| discover_single_mysql_table(mc, ns, tbl))? {
            self.decoder.register_discovered_table(&disc);
        } else {
            self.decoder.register_table_schema(spec.id.clone(), spec.schema.clone());
        }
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
                if sql == "SELECT @@sql_mode" {
                    write_mysql_rows(s, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                    continue;
                }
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
                        if &pkt[1..] == b"SELECT @@sql_mode" {
                            write_mysql_rows(&mut s_main, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                        } else {
                            write_pkt(&mut s_main, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                        }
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
                    if &buf[1..] == b"SELECT @@sql_mode" {
                        write_mysql_rows(&mut s_sib, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                    } else {
                        write_pkt(&mut s_sib, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                    }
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

    #[test]
    fn fence_cursor_during_open_txn_uses_sibling_without_disconnect_or_row_duplication() {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType, Field, Schema};

        let write_resultset = |s: &mut TcpStream, cols: &[&str], row: &[&[u8]]| {
            let mut seq = 1u8;
            write_pkt(s, seq, &[cols.len() as u8]);
            seq += 1;
            for c in cols {
                let mut cd = Vec::new();
                for part in [b"def".as_slice(), b"", b"", b"", c.as_bytes(), c.as_bytes()] {
                    cd.push(part.len() as u8);
                    cd.extend_from_slice(part);
                }
                cd.push(0x0C);
                cd.extend_from_slice(&[33, 0, 100, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
                write_pkt(s, seq, &cd);
                seq += 1;
            }
            write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
            seq += 1;
            let mut rb = Vec::new();
            for cell in row {
                rb.push(cell.len() as u8);
                rb.extend_from_slice(cell);
            }
            write_pkt(s, seq, &rb);
            seq += 1;
            write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
        };
        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let mk_tmap = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(1); // ncols = 1
            b.push(8); // MYSQL_TYPE_LONGLONG
            b.push(0); // meta_len = 0
            b.push(0x00); // null_bitmap
            b
        };
        let mk_wrow = |id: i64| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2
            b.push(1); // ncols = 1
            b.push(0x01); // cols_present_bitmap
            b.push(0x00); // row null_bitmap
            b.extend_from_slice(&id.to_le_bytes());
            b
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let dump_starts = Arc::new(AtomicUsize::new(0));
        let sibling_fences = Arc::new(AtomicUsize::new(0));
        let ds_srv = Arc::clone(&dump_starts);
        let sf_srv = Arc::clone(&sibling_fences);
        let (fence_done_tx, fence_done_rx) = std::sync::mpsc::channel::<()>();

        let srv = thread::spawn(move || {
            // Connection 1: live binlog dump session
            let (mut s_dump, _) = listener.accept().unwrap();
            let dump_thread = thread::spawn(move || {
                let _ = handshake_and_accept_queries(&mut s_dump);
                ds_srv.fetch_add(1, Ordering::SeqCst);
                write_pkt(&mut s_dump, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 2, &wrap_binlog_ev(19, 160, &mk_tmap()));
                write_pkt(&mut s_dump, 3, &wrap_binlog_ev(30, 200, &mk_wrow(101)));
                // Wait until client completes fence_cursor() mid-txn, then send row 2 + XID on SAME dump socket!
                fence_done_rx.recv().unwrap();
                write_pkt(&mut s_dump, 4, &wrap_binlog_ev(30, 240, &mk_wrow(102)));
                write_pkt(&mut s_dump, 5, &wrap_binlog_ev(16, 280, &888u64.to_le_bytes()));
                let mut drain = [0u8; 1];
                let _ = s_dump.read(&mut drain);
            });

            // Connection 2: sibling metadata connection opened lazily by fence_cursor()
            let (mut s_meta, _) = listener.accept().unwrap();
            drop(listener);
            let mut hs = vec![10u8];
            hs.extend_from_slice(b"8.0.36-mock\0");
            hs.extend_from_slice(&2u32.to_le_bytes());
            hs.extend_from_slice(b"12345678\0");
            hs.extend_from_slice(&0xF7FFu16.to_le_bytes());
            hs.push(45);
            hs.extend_from_slice(&0x0002u16.to_le_bytes());
            hs.extend_from_slice(&0x0008u16.to_le_bytes());
            hs.push(21);
            hs.extend_from_slice(&[0u8; 10]);
            hs.extend_from_slice(b"123456789012\0");
            hs.extend_from_slice(b"mysql_native_password\0");
            write_pkt(&mut s_meta, 0, &hs);
            let (cseq, _) = read_pkt(&mut s_meta);
            write_pkt(&mut s_meta, cseq.wrapping_add(1), &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
            loop {
                let mut hdr = [0u8; 4];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
                let mut pkt = vec![0u8; len];
                if len > 0 && s_meta.read_exact(&mut pkt).is_err() { break; }
                if pkt.first() != Some(&0x03) { break; }
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql == "SELECT @@sql_mode" {
                    write_resultset(&mut s_meta, &["@@sql_mode"], &[b"STRICT_TRANS_TABLES"]);
                } else if sql.contains("@@binlog_format") {
                    write_resultset(&mut s_meta, &["fmt", "img"], &[b"ROW", b"FULL"]);
                } else if sql.contains("innodb_trx") {
                    write_resultset(&mut s_meta, &["cnt"], &[b"0"]);
                } else if sql.contains("BINARY LOG STATUS") || sql.contains("MASTER STATUS") {
                    sf_srv.fetch_add(1, Ordering::SeqCst);
                    write_resultset(&mut s_meta, &["File", "Position"], &[b"mysql-bin.000001", b"280"]);
                } else {
                    write_pkt(&mut s_meta, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
                }
            }
            dump_thread.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client, 105,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        );
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        stream.register_table_schema(TableId::new("app", "orders"), schema);

        // 1) Read BEGIN + row 101 mid-transaction (transaction still OPEN!)
        let CdcEvent::Begin { xid: open_xid, .. } = stream.next_event().unwrap().expect("Begin") else {
            panic!("expected Begin");
        };
        let CdcEvent::Data { xid: r1_xid, batch: b1, .. } = stream.next_event().unwrap().expect("row 101") else {
            panic!("expected Data row 101");
        };
        assert_eq!(r1_xid, Some(open_xid));
        let mut got_ids = vec![b1.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)];

        // 2) Call fence_cursor() MID-TRANSACTION -> MUST use sibling meta_client, NEVER disconnect dump!
        let fence = stream.fence_cursor().unwrap();
        let CursorFence::DrainedWatermark { cursor: fcur } = fence else { panic!("expected DrainedWatermark"); };
        let parsed = MysqlBinlogCursor::from_opaque(&fcur).unwrap();
        assert_eq!(parsed.file, "mysql-bin.000001");
        assert_eq!(parsed.pos, 280);
        assert!(stream.dump_active, "fence_cursor mid-txn MUST keep dump_active=true");
        assert_eq!(dump_starts.load(Ordering::SeqCst), 1, "MUST NOT restart COM_BINLOG_DUMP");
        assert_eq!(sibling_fences.load(Ordering::SeqCst), 1);

        // 3) Unblock remaining events on the SAME dump connection -> row 102 + Commit with ZERO duplicates!
        fence_done_tx.send(()).unwrap();
        let CdcEvent::Data { xid: r2_xid, batch: b2, .. } = stream.next_event().unwrap().expect("row 102") else {
            panic!("expected Data row 102");
        };
        assert_eq!(r2_xid, Some(open_xid));
        got_ids.push(b2.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0));

        let ev_commit = stream.next_event().unwrap().expect("Commit");
        assert!(matches!(ev_commit, CdcEvent::Commit { xid, .. } if xid == open_xid));
        assert_eq!(got_ids, vec![101, 102], "must NOT duplicate open-txn rows after mid-txn fence_cursor()");
        assert_eq!(dump_starts.load(Ordering::SeqCst), 1);

        // 4) Also verify ensure_fresh_command_session() invokes on_transport_disconnect() when disconnecting a prior dump!
        let raw_begin = wrap_binlog_ev(2, 320, &mk_query_body("BEGIN"));
        let _ = stream.decoder.decode_event_ext(&raw_begin[1..]).unwrap();
        let dangling_xid = stream.decoder.current_xid.expect("open xid before disconnect");
        stream.dump_active = false; // simulate error path that didn't call on_transport_disconnect
        let _ = stream.ensure_fresh_command_session(); // may fail reconnect after server finishes, still must abort!
        assert!(stream.decoder.current_xid.is_none());
        assert!(matches!(
            stream.decoder.pop_queued_event(),
            Some(CdcEvent::Abort { xid }) if xid == dangling_xid
        ));

        drop(stream);
        srv.join().unwrap();
    }

    fn write_mysql_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[Option<&[u8]>]]) {
        let mut seq = 1u8;
        write_pkt(s, seq, &[cols.len() as u8]);
        seq += 1;
        for c in cols {
            let mut cd = Vec::new();
            for part in [b"def".as_slice(), b"", b"", b"", c.as_bytes(), c.as_bytes()] {
                cd.push(part.len() as u8);
                cd.extend_from_slice(part);
            }
            cd.push(0x0C);
            cd.extend_from_slice(&[33, 0, 100, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
            write_pkt(s, seq, &cd);
            seq += 1;
        }
        write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
        seq += 1;
        for row in rows {
            let mut rb = Vec::new();
            for cell in *row {
                match cell {
                    Some(b) => { rb.push(b.len() as u8); rb.extend_from_slice(b); }
                    None => rb.push(0xFB),
                }
            }
            write_pkt(s, seq, &rb);
            seq += 1;
        }
        write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
    }

    fn do_mysql_handshake_and_startup(s: &mut TcpStream) {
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
        write_pkt(s, cseq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]);
        // Startup SET SESSION query + SELECT @@sql_mode probe
        let _ = read_pkt(s);
        write_pkt(s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
        let (_, q_mode) = read_pkt(s);
        assert_eq!(&q_mode[1..], b"SELECT @@sql_mode");
        write_mysql_rows(s, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
    }

    fn serve_meta_enum_schema(s: &mut TcpStream) {
        loop {
            let mut hdr = [0u8; 4];
            if s.read_exact(&mut hdr).is_err() { break; }
            let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
            let mut pkt = vec![0u8; len];
            if len > 0 && s.read_exact(&mut pkt).is_err() { break; }
            if pkt.first() != Some(&0x03) { break; }
            let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
            if sql.contains("information_schema.COLUMNS") {
                write_mysql_rows(
                    s,
                    &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"],
                    &[
                        &[Some(b"id"), Some(b"bigint"), Some(b"bigint"), Some(b"NO"), None, Some(b"19"), Some(b"0"), None, None],
                        &[Some(b"status"), Some(b"enum"), Some(b"enum('open','closed')"), Some(b"YES"), Some(b"6"), None, None, Some(b"latin1"), Some(b"latin1_swedish_ci")],
                    ],
                );
            } else if sql.contains("KEY_COLUMN_USAGE") {
                write_mysql_rows(s, &["COLUMN_NAME"], &[&[Some(b"id")]]);
            } else if sql.contains("@@binlog_format") {
                write_mysql_rows(s, &["fmt", "img"], &[&[Some(b"ROW"), Some(b"FULL")]]);
            } else if sql.contains("innodb_trx") {
                write_mysql_rows(s, &["cnt"], &[&[Some(b"0")]]);
            } else if sql.contains("BINARY LOG STATUS") || sql.contains("MASTER STATUS") {
                write_mysql_rows(s, &["File", "Position"], &[&[Some(b"mysql-bin.000001"), Some(b"400")]]);
            } else {
                write_pkt(s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
            }
        }
    }

    #[test]
    fn meta_client_reconnects_when_closed_or_stale_for_register_and_fence() {
        use arrow_schema::{DataType, Field, Schema};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (drop_meta_tx, drop_meta_rx) = std::sync::mpsc::channel::<()>();
        let (stale_closed_tx, stale_closed_rx) = std::sync::mpsc::channel::<()>();

        let srv = thread::spawn(move || {
            // Conn 1: main binlog dump client (kept alive)
            let (mut s_main, _) = listener.accept().unwrap();
            let h_main = thread::spawn(move || {
                do_mysql_handshake_and_startup(&mut s_main);
                let mut drain = [0u8; 1];
                let _ = s_main.read(&mut drain);
            });
            // Conn 2: initial meta_client -> drops after first command so client sees closed=true
            let (mut s_m1, _) = listener.accept().unwrap();
            do_mysql_handshake_and_startup(&mut s_m1);
            drop(s_m1);

            // Conn 3: reconnect for register_table_schema -> serves schema, then drops to simulate idle wait_timeout!
            let (mut s_m2, _) = listener.accept().unwrap();
            do_mysql_handshake_and_startup(&mut s_m2);
            // Serve the 2 queries of discover_single_mysql_table, then wait for drop signal to simulate idle EOF!
            for _ in 0..2 {
                let (_, pkt) = read_pkt(&mut s_m2);
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql.contains("information_schema.COLUMNS") {
                    write_mysql_rows(
                        &mut s_m2,
                        &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"],
                        &[
                            &[Some(b"id"), Some(b"bigint"), Some(b"bigint"), Some(b"NO"), None, Some(b"19"), Some(b"0"), None, None],
                            &[Some(b"status"), Some(b"enum"), Some(b"enum('open','closed')"), Some(b"YES"), Some(b"6"), None, None, Some(b"latin1"), Some(b"latin1_swedish_ci")],
                        ],
                    );
                } else {
                    write_mysql_rows(&mut s_m2, &["COLUMN_NAME"], &[&[Some(b"id")]]);
                }
            }
            drop_meta_rx.recv().unwrap();
            drop(s_m2);
            stale_closed_tx.send(()).unwrap();

            // Conn 4: transparent reconnect-and-retry on stale idle socket for register_table_schema, then drop for stale fence!
            let (mut s_m3, _) = listener.accept().unwrap();
            do_mysql_handshake_and_startup(&mut s_m3);
            for _ in 0..2 {
                let (_, pkt) = read_pkt(&mut s_m3);
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql.contains("information_schema.COLUMNS") {
                    write_mysql_rows(
                        &mut s_m3,
                        &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"],
                        &[
                            &[Some(b"id"), Some(b"bigint"), Some(b"bigint"), Some(b"NO"), None, Some(b"19"), Some(b"0"), None, None],
                            &[Some(b"status"), Some(b"enum"), Some(b"enum('open','closed')"), Some(b"YES"), Some(b"6"), None, None, Some(b"latin1"), Some(b"latin1_swedish_ci")],
                        ],
                    );
                } else {
                    write_mysql_rows(&mut s_m3, &["COLUMN_NAME"], &[&[Some(b"id")]]);
                }
            }
            drop_meta_rx.recv().unwrap();
            drop(s_m3);
            stale_closed_tx.send(()).unwrap();

            // Conn 5: transparent reconnect-and-retry on stale idle socket for fence_cursor!
            let (mut s_m4, _) = listener.accept().unwrap();
            drop(listener);
            do_mysql_handshake_and_startup(&mut s_m4);
            serve_meta_enum_schema(&mut s_m4);
            h_main.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut meta = MysqlWireClient::connect(&cfg).unwrap();
        // Force meta_client into is_closed() == true (like after a failed fence or EOF)
        assert!(meta.query("SELECT 1").is_err());
        assert!(meta.is_closed());

        let mut stream = MysqlBinlogStream::new(
            client, 106, MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        ).with_metadata_client(meta);
        let tid = TableId::new("app", "orders");
        let spec = TableSpec::new(
            tid.clone(),
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("status", DataType::Utf8View, true),
            ])),
            vec!["id".into()],
        );

        // 1) register_table_schema when meta_client.is_closed() -> MUST reconnect & populate ENUM/charset/PK!
        MultiplexedCdcStream::register_table_schema(&mut stream, &spec).unwrap();
        let reg = stream.decoder.registered_tables.get(&tid).unwrap();
        assert_eq!(reg.pk_indices, vec![0]);
        assert_eq!(reg.col_charsets, vec![None, Some("latin1".to_string())]);
        assert_eq!(
            reg.enum_set_variants,
            vec![None, Some((false, vec!["open".to_string(), "closed".to_string()]))]
        );

        // 2) Server closes idle meta_client (client still thinks is_closed()==false!) -> transparent reconnect+retry!
        drop_meta_tx.send(()).unwrap();
        stale_closed_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(20));
        assert!(!stream.meta_client.as_ref().unwrap().is_closed(), "stale socket is not marked closed until I/O");
        MultiplexedCdcStream::register_table_schema(&mut stream, &spec).unwrap();
        assert_eq!(
            stream.decoder.registered_tables.get(&tid).unwrap().enum_set_variants[1],
            Some((false, vec!["open".to_string(), "closed".to_string()]))
        );

        // 3) Server closes idle meta_client AGAIN before active-dump fence_cursor -> transparent reconnect+retry!
        drop_meta_tx.send(()).unwrap();
        stale_closed_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(20));
        assert!(!stream.meta_client.as_ref().unwrap().is_closed());
        stream.dump_active = true;
        let fence = stream.fence_cursor().unwrap();
        assert!(matches!(fence, CursorFence::DrainedWatermark { .. }));
        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn refresh_table_schema_requeues_tid_on_failure_and_emits_schema_changed_on_retry() {
        use arrow_array::{Int64Array, StringViewArray};
        use arrow_schema::{DataType, Field, Schema};

        let mk_tmap_v2 = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(2); // ncols = 2 (expanded from 1 -> triggers NeedsSchemaRefresh!)
            b.push(8);   // col 0: MYSQL_TYPE_LONGLONG
            b.push(254); // col 1: MYSQL_TYPE_STRING (ENUM real_type=247, pack_len=1)
            b.push(2);   // meta_len = 2
            b.extend_from_slice(&[247, 1]);
            b.push(0x02); // null_bitmap: col 1 nullable
            b
        };
        let mk_wrow_v2 = |id: i64, enum_ord: u8| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes());
            b.push(2); // ncols = 2
            b.push(0x03); // cols_present_bitmap
            b.push(0x00); // row null_bitmap (neither null)
            b.extend_from_slice(&id.to_le_bytes());
            b.push(enum_ord);
            b
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            // Conn 1: live binlog dump sending TABLE_MAP (v2) + WRITE_ROWS (v2, enum ordinal 2 = "closed")
            let (mut s_dump, _) = listener.accept().unwrap();
            let h_dump = thread::spawn(move || {
                let _ = handshake_and_accept_queries(&mut s_dump);
                write_pkt(&mut s_dump, 1, &wrap_binlog_ev(19, 160, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 2, &wrap_binlog_ev(30, 200, &mk_wrow_v2(77, 2)));
                let mut drain = [0u8; 1];
                let _ = s_dump.read(&mut drain);
            });
            // Conn 2: initial meta_client (dropped immediately after startup to fail first attempt)
            let (mut s_m1, _) = listener.accept().unwrap();
            do_mysql_handshake_and_startup(&mut s_m1);
            drop(s_m1);
            // Conn 3: retry reconnect during first refresh_table_schema -> ALSO drops before replying so refresh fails!
            let (s_m2, _) = listener.accept().unwrap();
            drop(s_m2);
            // Conn 4: subsequent next_event() retry -> succeeds and returns full ENUM schema!
            let (mut s_m3, _) = listener.accept().unwrap();
            drop(listener);
            do_mysql_handshake_and_startup(&mut s_m3);
            serve_meta_enum_schema(&mut s_m3);
            h_dump.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let meta = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(
            client, 107, MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        ).with_metadata_client(meta);
        let tid = TableId::new("app", "orders");
        // Initially registered with v1 1-column schema
        stream.register_table_schema(tid.clone(), Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])));

        // 1) TABLE_MAP (v2) triggers refresh_table_schema -> both initial stale socket & 1 reconnect fail!
        let err = stream.next_event().unwrap_err();
        assert!(matches!(err, ConnectorError::Transport(_)), "expected Transport err, got {err:?}");
        assert!(stream.dump_active, "meta failure must keep live dump connection intact");
        assert_eq!(
            stream.decoder.pending_refreshes.front(),
            Some(&tid),
            "failed refresh_table_schema MUST re-queue tid at front of pending_refreshes"
        );

        // 2) Direct retry of next_event() -> pops re-queued tid, reconnects meta_client, emits SchemaChanged!
        let ev1 = stream.next_event().unwrap().expect("SchemaChanged on retry");
        match ev1 {
            CdcEvent::SchemaChanged { table, new_spec, .. } => {
                assert_eq!(table, tid);
                assert_eq!(new_spec.schema.fields().len(), 2);
                assert_eq!(new_spec.pk_columns, vec!["id".to_string()]);
            }
            other => panic!("expected SchemaChanged, got {other:?}"),
        }

        // 3) Next poll decodes the queued WRITE_ROWS_EVENT using the refreshed ENUM metadata ("closed", NOT "2")!
        let ev2 = stream.next_event().unwrap().expect("Data row decoded with refreshed schema");
        let CdcEvent::Data { batch, .. } = ev2 else { panic!("expected Data, got {ev2:?}"); };
        assert_eq!(batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 77);
        assert_eq!(batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "closed");

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn mid_txn_and_mid_xa_table_map_schema_refresh_binds_active_xid_in_voq() {
        use arrow_schema::{DataType, Field, Schema};
        use deltaring_connector::{TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;

        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let mk_tmap_v2 = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(2); // 2 cols (triggers NeedsSchemaRefresh!)
            b.push(8);
            b.push(254);
            b.push(2);
            b.extend_from_slice(&[247, 1]);
            b.push(0x02);
            b
        };
        let mk_tmap_v3 = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(3); // 3 cols (expanded from 2 -> triggers NeedsSchemaRefresh inside XA!)
            b.push(8);
            b.push(254);
            b.push(15);
            b.push(4);
            b.extend_from_slice(&[247, 1]);
            b.extend_from_slice(&255u16.to_le_bytes());
            b.push(0x06);
            b
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s_dump, _) = listener.accept().unwrap();
            let h_dump = thread::spawn(move || {
                let _ = handshake_and_accept_queries(&mut s_dump);
                // 1) Normal BEGIN -> TABLE_MAP(v2) -> ROLLBACK
                write_pkt(&mut s_dump, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 2, &wrap_binlog_ev(19, 160, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 3, &wrap_binlog_ev(2, 200, &mk_query_body("ROLLBACK")));
                // 2) XA START 'xa_tm' -> TABLE_MAP(v3) -> XA END -> XA PREPARE -> XA COMMIT
                write_pkt(&mut s_dump, 4, &wrap_binlog_ev(2, 240, &mk_query_body("XA START 'xa_tm'")));
                write_pkt(&mut s_dump, 5, &wrap_binlog_ev(19, 280, &mk_tmap_v3()));
                write_pkt(&mut s_dump, 6, &wrap_binlog_ev(2, 320, &mk_query_body("XA END 'xa_tm'")));
                write_pkt(&mut s_dump, 7, &wrap_binlog_ev(2, 360, &mk_query_body("XA PREPARE 'xa_tm'")));
                write_pkt(&mut s_dump, 8, &wrap_binlog_ev(2, 400, &mk_query_body("XA COMMIT 'xa_tm'")));
                let mut drain = [0u8; 1];
                let _ = s_dump.read(&mut drain);
            });
            let (mut s_meta, _) = listener.accept().unwrap();
            drop(listener);
            do_mysql_handshake_and_startup(&mut s_meta);
            serve_meta_enum_schema(&mut s_meta);
            h_dump.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let meta = MysqlWireClient::connect(&cfg).unwrap();
        let init_cur = MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None };
        let mut stream = MysqlBinlogStream::new(client, 108, init_cur.clone()).with_metadata_client(meta);
        let tid = TableId::new("app", "orders");
        stream.register_table_schema(tid.clone(), Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])));

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(init_cur.to_opaque()));
        voq.register_table(tid.clone(), None);

        // 1) Normal BEGIN + TABLE_MAP refresh -> SchemaChanged MUST carry xid: Some(tx1), rolled back by Abort!
        let ev_b1 = stream.next_event().unwrap().expect("Begin tx1");
        let CdcEvent::Begin { xid: tx1, .. } = ev_b1 else { panic!("expected Begin, got {ev_b1:?}"); };
        voq.ingest_event(ev_b1).unwrap();
        let ev_sc1 = stream.next_event().unwrap().expect("SchemaChanged in tx1");
        assert!(
            matches!(ev_sc1, CdcEvent::SchemaChanged { xid: Some(x), .. } if x == tx1),
            "mid-txn TABLE_MAP refresh must bind xid=Some({tx1}), got {ev_sc1:?}"
        );
        voq.ingest_event(ev_sc1).unwrap();
        assert_eq!(
            MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap().pos, 4,
            "mid-txn SchemaChanged must NOT advance global_min_cursor"
        );
        let ev_ab1 = stream.next_event().unwrap().expect("Abort tx1");
        assert!(matches!(ev_ab1, CdcEvent::Abort { xid } if xid == tx1));
        voq.ingest_event(ev_ab1).unwrap();
        assert!(voq.pop_next_segment(&tid).is_none(), "rolled-back mid-txn SchemaChanged must not leak");

        // 2) XA START + TABLE_MAP refresh -> SchemaChanged MUST carry xid: Some(xa_xid), pinned until XA COMMIT!
        let ev_b2 = stream.next_event().unwrap().expect("Begin xa_tm");
        let CdcEvent::Begin { xid: xa_xid, .. } = ev_b2 else { panic!("expected XA Begin, got {ev_b2:?}"); };
        voq.ingest_event(ev_b2).unwrap();
        let ev_sc2 = stream.next_event().unwrap().expect("SchemaChanged in xa_tm");
        assert!(
            matches!(ev_sc2, CdcEvent::SchemaChanged { xid: Some(x), .. } if x == xa_xid),
            "mid-XA TABLE_MAP refresh must bind xid=Some({xa_xid}), got {ev_sc2:?}"
        );
        voq.ingest_event(ev_sc2).unwrap();
        assert!(voq.pop_next_segment(&tid).is_none(), "mid-XA SchemaChanged must stay staged until XA COMMIT");
        assert_eq!(
            MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap().pos, 4,
            "mid-XA SchemaChanged must NOT advance global_min_cursor past prior_safe"
        );
        let ev_c2 = stream.next_event().unwrap().expect("Commit xa_tm");
        assert!(matches!(ev_c2, CdcEvent::Commit { xid, .. } if xid == xa_xid));
        voq.ingest_event(ev_c2).unwrap();
        assert!(matches!(voq.pop_next_segment(&tid), Some(TableVoqSegment::Control(_))));

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn pending_schema_change_survives_rollback_and_precedes_concurrent_tx_ahead_of_prepared_xa() {
        use arrow_array::{Int64Array, StringViewArray};
        use arrow_schema::{DataType, Field, Schema};
        use deltaring_connector::{TableControlEvent, TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;

        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let mk_tmap_v2 = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(2); // 2 cols: id BIGINT, status ENUM('open','closed')
            b.push(8);
            b.push(254);
            b.push(2);
            b.extend_from_slice(&[247, 1]);
            b.push(0x02);
            b
        };
        let mk_wrow_v2 = |id: i64, enum_ord: u8| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes());
            b.push(2);
            b.push(0x03);
            b.push(0x00);
            b.extend_from_slice(&id.to_le_bytes());
            b.push(enum_ord);
            b
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s_dump, _) = listener.accept().unwrap();
            let h_dump = thread::spawn(move || {
                let _ = handshake_and_accept_queries(&mut s_dump);
                // Case A: tx1 triggers v1->v2 refresh inside BEGIN and ROLLS BACK!
                write_pkt(&mut s_dump, 1, &wrap_binlog_ev(2, 120, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 2, &wrap_binlog_ev(19, 140, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 3, &wrap_binlog_ev(30, 160, &mk_wrow_v2(1, 1)));
                write_pkt(&mut s_dump, 4, &wrap_binlog_ev(2, 180, &mk_query_body("ROLLBACK")));
                // Case B: xa1 opens with SAME 2-col TABLE_MAP(v2), stages Data(v2), and PREPARES (still uncommitted)!
                write_pkt(&mut s_dump, 5, &wrap_binlog_ev(2, 200, &mk_query_body("XA START 'xa1'")));
                write_pkt(&mut s_dump, 6, &wrap_binlog_ev(19, 220, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 7, &wrap_binlog_ev(30, 240, &mk_wrow_v2(10, 1)));
                write_pkt(&mut s_dump, 8, &wrap_binlog_ev(2, 260, &mk_query_body("XA END 'xa1'")));
                write_pkt(&mut s_dump, 9, &wrap_binlog_ev(2, 280, &mk_query_body("XA PREPARE 'xa1'")));
                // Concurrent tx2 commits Data(v2) AHEAD of XA COMMIT 'xa1' -> MUST emit SchemaChanged(v2) before Data(v2)!
                write_pkt(&mut s_dump, 10, &wrap_binlog_ev(2, 300, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 11, &wrap_binlog_ev(19, 320, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 12, &wrap_binlog_ev(30, 340, &mk_wrow_v2(20, 2)));
                write_pkt(&mut s_dump, 13, &wrap_binlog_ev(16, 360, &42u64.to_le_bytes()));
                // Subsequent tx3 after v2 confirmed committed -> MUST NOT emit redundant SchemaChanged!
                write_pkt(&mut s_dump, 14, &wrap_binlog_ev(2, 380, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 15, &wrap_binlog_ev(19, 400, &mk_tmap_v2()));
                write_pkt(&mut s_dump, 16, &wrap_binlog_ev(30, 420, &mk_wrow_v2(30, 1)));
                write_pkt(&mut s_dump, 17, &wrap_binlog_ev(16, 440, &43u64.to_le_bytes()));
                // Finally XA COMMIT 'xa1' commits cleanly
                write_pkt(&mut s_dump, 18, &wrap_binlog_ev(2, 460, &mk_query_body("XA COMMIT 'xa1'")));
                let mut drain = [0u8; 1];
                let _ = s_dump.read(&mut drain);
            });
            let (mut s_meta, _) = listener.accept().unwrap();
            drop(listener);
            do_mysql_handshake_and_startup(&mut s_meta);
            serve_meta_enum_schema(&mut s_meta);
            h_dump.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let meta = MysqlWireClient::connect(&cfg).unwrap();
        let init_cur = MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None };
        let mut stream = MysqlBinlogStream::new(client, 109, init_cur.clone()).with_metadata_client(meta);
        let tid = TableId::new("app", "orders");
        stream.register_table_schema(tid.clone(), Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])));

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(init_cur.to_opaque()));
        voq.register_table(tid.clone(), None);

        // Case A: tx1 Begin -> SchemaChanged(v2) -> Data(v2) -> Abort
        let ev_b1 = stream.next_event().unwrap().unwrap();
        let CdcEvent::Begin { xid: tx1, .. } = ev_b1 else { panic!("expected Begin tx1, got {ev_b1:?}"); };
        voq.ingest_event(ev_b1).unwrap();
        let ev_sc1 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_sc1, CdcEvent::SchemaChanged { xid: Some(x), .. } if x == tx1));
        voq.ingest_event(ev_sc1).unwrap();
        let ev_d1 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_d1, CdcEvent::Data { xid: Some(x), .. } if x == tx1));
        voq.ingest_event(ev_d1).unwrap();
        let ev_ab1 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_ab1, CdcEvent::Abort { xid } if xid == tx1));
        voq.ingest_event(ev_ab1).unwrap();
        assert!(voq.pop_next_segment(&tid).is_none());

        // Case B1: xa1 Begin -> SchemaChanged(v2) -> Data(v2) (prepared, NOT committed!)
        let ev_bxa = stream.next_event().unwrap().unwrap();
        let CdcEvent::Begin { xid: xa1, .. } = ev_bxa else { panic!("expected Begin xa1, got {ev_bxa:?}"); };
        voq.ingest_event(ev_bxa).unwrap();
        let ev_sc_xa = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_sc_xa, CdcEvent::SchemaChanged { xid: Some(x), ref new_spec, .. } if x == xa1 && new_spec.schema.fields().len() == 2));
        voq.ingest_event(ev_sc_xa).unwrap();
        let ev_d_xa = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_d_xa, CdcEvent::Data { xid: Some(x), .. } if x == xa1));
        voq.ingest_event(ev_d_xa).unwrap();
        assert!(voq.pop_next_segment(&tid).is_none());

        // Case B2: concurrent tx2 commits ahead of xa1 -> MUST emit SchemaChanged(v2) BEFORE Data(v2)!
        let ev_b2 = stream.next_event().unwrap().unwrap();
        let CdcEvent::Begin { xid: tx2, .. } = ev_b2 else { panic!("expected Begin tx2, got {ev_b2:?}"); };
        voq.ingest_event(ev_b2).unwrap();
        let ev_sc2 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_sc2, CdcEvent::SchemaChanged { xid: Some(x), ref new_spec, .. } if x == tx2 && new_spec.schema.fields().len() == 2));
        voq.ingest_event(ev_sc2).unwrap();
        let ev_d2 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_d2, CdcEvent::Data { xid: Some(x), .. } if x == tx2));
        voq.ingest_event(ev_d2).unwrap();
        let ev_c2 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_c2, CdcEvent::Commit { xid, .. } if xid == tx2));
        voq.ingest_event(ev_c2).unwrap();

        // Downstream VOQ MUST deliver Control(SchemaChanged(v2)) BEFORE tx2's Data(v2)!
        assert!(matches!(voq.pop_next_segment(&tid), Some(TableVoqSegment::Control(TableControlEvent::SchemaChanged { new_spec, .. })) if new_spec.schema.fields().len() == 2));
        let Some(TableVoqSegment::Data(seg2)) = voq.pop_next_segment(&tid) else { panic!("expected tx2 Data after SchemaChanged"); };
        assert_eq!(seg2[0].1.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 20);
        assert_eq!(seg2[0].1.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "closed");

        // Case C: tx3 after v2 confirmed committed -> NO redundant SchemaChanged!
        let ev_b3 = stream.next_event().unwrap().unwrap();
        let CdcEvent::Begin { xid: tx3, .. } = ev_b3 else { panic!("expected Begin tx3, got {ev_b3:?}"); };
        voq.ingest_event(ev_b3).unwrap();
        let ev_d3 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_d3, CdcEvent::Data { xid: Some(x), .. } if x == tx3), "confirmed v2 must not emit redundant SchemaChanged, got {ev_d3:?}");
        voq.ingest_event(ev_d3).unwrap();
        let ev_c3 = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_c3, CdcEvent::Commit { xid, .. } if xid == tx3));
        voq.ingest_event(ev_c3).unwrap();
        assert!(matches!(voq.pop_next_segment(&tid), Some(TableVoqSegment::Data(_))));

        // Case D: XA COMMIT 'xa1' finishes cleanly
        let ev_cxa = stream.next_event().unwrap().unwrap();
        assert!(matches!(ev_cxa, CdcEvent::Commit { xid, .. } if xid == xa1));
        voq.ingest_event(ev_cxa).unwrap();

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn mariadb_gtid_0xa2_with_xa_start_never_leaks_staged_txns_or_freezes_cursor() {
        use arrow_schema::{DataType, Field, Schema};
        use deltaring_connector::{TableVoqSegment, VoqConfig, VoqCoordinator};
        use deltaring_state::MemStateStore;

        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let mk_mariadb_gtid = |seq_no: u64, domain_id: u32, flags: u8| -> Vec<u8> {
            let mut b = Vec::with_capacity(13);
            b.extend_from_slice(&seq_no.to_le_bytes());
            b.extend_from_slice(&domain_id.to_le_bytes());
            b.push(flags);
            b
        };
        let mk_xa_prepare = |gtrid: &[u8]| -> Vec<u8> {
            let mut b = Vec::new();
            b.push(0); // two-phase prepare
            b.extend_from_slice(&1u32.to_le_bytes());
            b.extend_from_slice(&(gtrid.len() as u32).to_le_bytes());
            b.extend_from_slice(&0u32.to_le_bytes());
            b.extend_from_slice(gtrid);
            b
        };
        let mk_tmap = || -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(6); b.extend_from_slice(b"orders\0");
            b.push(1);
            b.push(8);
            b.push(0);
            b.push(0x00);
            b
        };
        let mk_wrow = |id: i64| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&100u64.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes());
            b.push(1);
            b.push(0x01);
            b.push(0x00);
            b.extend_from_slice(&id.to_le_bytes());
            b
        };

        let init_cur = MysqlBinlogCursor { file: "mariadb-bin.000001".into(), pos: 100, gtid: Some("0-1-1".into()) };
        let mut dec = MysqlBinlogDecoder::new(init_cur.clone());
        dec.set_checksum_crc32(true);
        let tid = TableId::new("app", "orders");
        dec.register_table_schema(tid.clone(), Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])));

        let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
        voq.set_initial_safe_cursor(Some(init_cur.to_opaque()));
        voq.register_table(tid.clone(), None);

        let feed = |dec: &mut MysqlBinlogDecoder, voq: &mut VoqCoordinator, pkt: &[u8]| {
            if let Some(ev) = dec.decode_event(&pkt[1..]).unwrap() {
                voq.ingest_event(ev).unwrap();
            }
            while let Some(qev) = dec.pop_queued_event() {
                voq.ingest_event(qev).unwrap();
            }
        };

        // 1) MariaDB 0xA2 (FL_TRANSACTIONAL | FL_PREPARED_XA = 0x44) + XA START 'x1' + WRITE_ROWS + XA END + XA_PREPARE_LOG_EVENT (38)
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 120, &mk_mariadb_gtid(2, 0, 0x44)));
        assert!(dec.current_xid.is_none(), "0xA2 with FL_PREPARED_XA must not open a spurious non-XA current_xid");
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 140, &mk_query_body("XA START 'x1'")));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(19, 160, &mk_tmap()));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(30, 180, &mk_wrow(101)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 200, &mk_query_body("XA END 'x1'")));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(38, 220, &mk_xa_prepare(b"x1")));
        assert_eq!(dec.cursor.pos, 100, "prepared XA 'x1' must pin decoder cursor at pre-XA boundary");

        // 2) Legacy MariaDB 0xA2 (flags=0x00, no FL_PREPARED_XA) + XA START 'x2' + XA END + XA_PREPARE_LOG_EVENT (38)
        // MUST cleanly abort orphan non-XA current_xid instead of leaking staged_txns!
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 240, &mk_mariadb_gtid(3, 0, 0x00)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 260, &mk_query_body("XA START 'x2'")));
        assert!(dec.current_xid.is_none(), "XaStart must clear/abort prior orphan current_xid");
        feed(&mut dec, &mut voq, &wrap_binlog_ev(19, 280, &mk_tmap()));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(30, 300, &mk_wrow(102)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 320, &mk_query_body("XA END 'x2'")));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(38, 340, &mk_xa_prepare(b"x2")));

        // 3) Subsequent normal 0xA2 (flags=0x04) + WRITE_ROWS + XID(16) + orphan 0xA2 aborted by next 0xA2
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 360, &mk_mariadb_gtid(4, 0, 0x04)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(19, 380, &mk_tmap()));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(30, 400, &mk_wrow(103)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(16, 420, &99u64.to_le_bytes()));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 440, &mk_mariadb_gtid(5, 0, 0x04))); // orphan, no XID!
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 460, &mk_mariadb_gtid(6, 0, 0x81))); // FL_STANDALONE | FL_COMPLETED_XA -> aborts orphan!
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 480, &mk_query_body("XA COMMIT 'x1'")));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(0xA2, 500, &mk_mariadb_gtid(7, 0, 0x81)));
        feed(&mut dec, &mut voq, &wrap_binlog_ev(2, 520, &mk_query_body("XA COMMIT 'x2'")));

        // Drain all 3 committed rows (103, 101, 102) and confirm zero leaked staged_txns!
        let mut drained = 0usize;
        while let Some(seg) = voq.pop_next_segment(&tid) {
            if let TableVoqSegment::Data(items) = seg {
                let mut last = init_cur.to_opaque();
                for (c, _) in items {
                    last = c;
                    drained += 1;
                }
                voq.mark_table_committed(&tid, last);
            }
        }
        assert_eq!(drained, 3, "all 3 committed rows must drain cleanly");
        assert_eq!(dec.cursor.pos, 520, "decoder cursor must unfreeze after all XA txns finish");
        let min_cur = MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap();
        assert_eq!(
            min_cur.pos, 520,
            "VoqCoordinator global_min_cursor must advance to 520 with zero leaked staged_txns, got {min_cur:?}"
        );
    }

    #[test]
    fn rename_table_drains_remaining_pending_refreshes_when_first_table_returns_none() {
        use arrow_array::{Int64Array, StringViewArray};
        use crate::mysql::types::DiscoveredMysqlColumn;

        let mk_query_body = |q: &str| -> Vec<u8> {
            let mut b = vec![0u8; 13];
            b.push(0);
            b.extend_from_slice(q.as_bytes());
            b
        };
        let mk_tmap_enum = |table_id: u64, tbl: &str| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&table_id.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.push(3); b.extend_from_slice(b"app\0");
            b.push(tbl.len() as u8); b.extend_from_slice(tbl.as_bytes()); b.push(0);
            b.push(2); // 2 cols: id BIGINT, status ENUM(...)
            b.push(8);
            b.push(254);
            b.push(2);
            b.extend_from_slice(&[247, 1]);
            b.push(0x02);
            b
        };
        let mk_wrow_enum = |table_id: u64, id: i64, enum_ord: u8| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&table_id.to_le_bytes()[..6]);
            b.extend_from_slice(&0u16.to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes());
            b.push(2);
            b.push(0x03);
            b.push(0x00);
            b.extend_from_slice(&id.to_le_bytes());
            b.push(enum_ord);
            b
        };
        let mk_stale_disc = |tbl: &str| DiscoveredMysqlTable {
            database: "app".into(),
            name: tbl.into(),
            columns: vec![
                DiscoveredMysqlColumn {
                    name: "id".into(), data_type: "bigint".into(), column_type: "bigint".into(),
                    nullable: false, char_max_len: None, num_precision: Some(19), num_scale: Some(0),
                    charset_name: None,
                },
                DiscoveredMysqlColumn {
                    name: "status".into(), data_type: "enum".into(), column_type: "enum('old_a','old_b')".into(),
                    nullable: true, char_max_len: Some(5), num_precision: None, num_scale: None,
                    charset_name: Some("latin1".into()),
                },
            ],
            pk_columns: vec!["id".into()],
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s_dump, _) = listener.accept().unwrap();
            let h_dump = thread::spawn(move || {
                let _ = handshake_and_accept_queries(&mut s_dump);
                // (a) 2-table RENAME TABLE where t1 is already gone (Ok(None)), followed immediately by InnoDB BEGIN + t2 DML!
                write_pkt(&mut s_dump, 1, &wrap_binlog_ev(2, 120, &mk_query_body("RENAME TABLE app.t1_new TO app.t1, app.t2_new TO app.t2")));
                write_pkt(&mut s_dump, 2, &wrap_binlog_ev(2, 160, &mk_query_body("BEGIN")));
                write_pkt(&mut s_dump, 3, &wrap_binlog_ev(19, 200, &mk_tmap_enum(201, "t2")));
                write_pkt(&mut s_dump, 4, &wrap_binlog_ev(30, 240, &mk_wrow_enum(201, 501, 3)));
                write_pkt(&mut s_dump, 5, &wrap_binlog_ev(16, 280, &777u64.to_le_bytes()));
                // (b) 2-table RENAME TABLE where s1 is already gone (Ok(None)), followed immediately by standalone s2 DML!
                write_pkt(&mut s_dump, 6, &wrap_binlog_ev(2, 320, &mk_query_body("RENAME TABLE app.s1_new TO app.s1, app.s2_new TO app.s2")));
                write_pkt(&mut s_dump, 7, &wrap_binlog_ev(19, 360, &mk_tmap_enum(202, "s2")));
                write_pkt(&mut s_dump, 8, &wrap_binlog_ev(30, 400, &mk_wrow_enum(202, 602, 1)));
                let mut drain = [0u8; 1];
                let _ = s_dump.read(&mut drain);
            });

            let (mut s_meta, _) = listener.accept().unwrap();
            drop(listener);
            do_mysql_handshake_and_startup(&mut s_meta);
            loop {
                let mut hdr = [0u8; 4];
                if s_meta.read_exact(&mut hdr).is_err() { break; }
                let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
                let mut pkt = vec![0u8; len];
                if len > 0 && s_meta.read_exact(&mut pkt).is_err() { break; }
                if pkt.first() != Some(&0x03) { break; }
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql.contains("information_schema.COLUMNS") {
                    if sql.contains("'t1'") || sql.contains("'s1'") {
                        // Table 1 already dropped/renamed away -> discover_single_mysql_table returns Ok(None)
                        write_mysql_rows(&mut s_meta, &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"], &[]);
                    } else if sql.contains("'t2'") {
                        write_mysql_rows(
                            &mut s_meta,
                            &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"],
                            &[
                                &[Some(b"id"), Some(b"bigint"), Some(b"bigint"), Some(b"NO"), None, Some(b"19"), Some(b"0"), None, None],
                                &[Some(b"status"), Some(b"enum"), Some(b"enum('open','closed','archived')"), Some(b"YES"), Some(b"8"), None, None, Some(b"latin1"), Some(b"latin1_swedish_ci")],
                            ],
                        );
                    } else if sql.contains("'s2'") {
                        write_mysql_rows(
                            &mut s_meta,
                            &["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"],
                            &[
                                &[Some(b"id"), Some(b"bigint"), Some(b"bigint"), Some(b"NO"), None, Some(b"19"), Some(b"0"), None, None],
                                &[Some(b"status"), Some(b"enum"), Some(b"enum('new_x','new_y','new_z')"), Some(b"YES"), Some(b"5"), None, None, Some(b"latin1"), Some(b"latin1_swedish_ci")],
                            ],
                        );
                    }
                } else if sql.contains("KEY_COLUMN_USAGE") {
                    write_mysql_rows(&mut s_meta, &["COLUMN_NAME"], &[&[Some(b"id")]]);
                } else {
                    write_pkt(&mut s_meta, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                }
            }
            h_dump.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let meta = MysqlWireClient::connect(&cfg).unwrap();
        let init_cur = MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None };
        let mut stream = MysqlBinlogStream::new(client, 110, init_cur).with_metadata_client(meta);
        for tbl in ["t1", "t2", "s1", "s2"] {
            stream.register_discovered_table(&mk_stale_disc(tbl));
        }

        // (a) SchemaChanged(app.t2) MUST drain with xid: None BEFORE BEGIN!
        let ev1 = stream.next_event().unwrap().expect("SchemaChanged(t2) before Begin");
        assert!(
            matches!(ev1, CdcEvent::SchemaChanged { xid: None, ref table, .. } if table == &TableId::new("app", "t2")),
            "t2 SchemaChanged must drain BEFORE BEGIN with xid: None, got {ev1:?}"
        );
        let ev2 = stream.next_event().unwrap().expect("Begin");
        let CdcEvent::Begin { xid: tx1, .. } = ev2 else { panic!("expected Begin after t2 SchemaChanged, got {ev2:?}"); };
        let ev3 = stream.next_event().unwrap().expect("Data(t2)");
        let CdcEvent::Data { xid: d_xid, table: d_tbl, batch: d_batch, .. } = ev3 else { panic!("expected Data(t2), got {ev3:?}"); };
        assert_eq!(d_xid, Some(tx1));
        assert_eq!(d_tbl, TableId::new("app", "t2"));
        assert_eq!(d_batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 501);
        assert_eq!(d_batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "archived");
        let ev4 = stream.next_event().unwrap().expect("Commit");
        assert!(matches!(ev4, CdcEvent::Commit { xid, .. } if xid == tx1));

        // (b) Standalone DML: SchemaChanged(app.s2) MUST drain BEFORE WRITE_ROWS(s2) so ENUM decodes as "new_x" (not stale "old_a")!
        let ev5 = stream.next_event().unwrap().expect("SchemaChanged(s2) before standalone DML");
        assert!(
            matches!(ev5, CdcEvent::SchemaChanged { xid: None, ref table, .. } if table == &TableId::new("app", "s2")),
            "s2 SchemaChanged must drain BEFORE standalone WRITE_ROWS, got {ev5:?}"
        );
        let ev6 = stream.next_event().unwrap().expect("Data(s2)");
        let CdcEvent::Data { xid: s_xid, table: s_tbl, batch: s_batch, .. } = ev6 else { panic!("expected Data(s2), got {ev6:?}"); };
        assert_eq!(s_xid, None);
        assert_eq!(s_tbl, TableId::new("app", "s2"));
        assert_eq!(s_batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 602);
        assert_eq!(s_batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "new_x");

        drop(stream);
        srv.join().unwrap();
    }
}
