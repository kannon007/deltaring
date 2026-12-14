//! MySQL 8.0 / MariaDB Network Binlog Stream, GTID Handshake, Zstd Pump & Failover Re-Seek
//! (`MysqlBinlogStream`).

use std::thread;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor, TableId, TableSpec,
};

use super::binlog::{DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder};
use super::binlog_fence::{fence_mysql_binlog, map_dump_err, parse_host_port, query_master_cursor};
use super::binlog_sql::ShadowTableFilter;
use super::gtid::is_binlog_purged_error;
use super::source::{discover_single_mysql_table, DiscoveredMysqlTable};
use super::wire::{MysqlError, MysqlWireClient};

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
            self.checksum_negotiated = true;
        }

        if self.use_gtid && self.client.is_mariadb() {
            // MariaDB GTID dump handshake: capability=4 + @slave_connect_state + COM_BINLOG_DUMP("", 4)
            self.client
                .execute("SET @mariadb_slave_capability = 4")
                .map_err(|e| ConnectorError::Transport(format!("MariaDB slave capability failed: {e}")))?;
            let state = self.decoder.executed_mariadb_gtids().to_text();
            if !state.is_empty() {
                let esc = state.replace('\'', "''");
                self.client
                    .execute(&format!("SET @slave_connect_state = '{esc}'"))
                    .map_err(|e| ConnectorError::Transport(format!("MariaDB @slave_connect_state failed: {e}")))?;
            }
            self.client
                .send_binlog_dump_nonblock(self.server_id, "", 4)
                .map_err(map_dump_err)?;
        } else if self.use_gtid && self.server_gtid_mode_on() && !self.decoder.executed_mysql_gtids().is_empty() {
            // MySQL 8.0 COM_BINLOG_DUMP_GTID (0x1E) using strictly committed executed_gtid_set!
            let gtid_set = self.decoder.executed_mysql_gtids().clone();
            self.client
                .send_binlog_dump_gtid(self.server_id, &gtid_set, true)
                .map_err(map_dump_err)?;
        } else {
            if self.decoder.cursor.file.is_empty() {
                let c = query_master_cursor(&mut self.client)?;
                self.decoder.reset_cursors(c);
            }
            self.client
                .send_binlog_dump_nonblock(self.server_id, &self.decoder.cursor.file, self.decoder.cursor.pos)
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
                Ok(Some(pkt)) => match self.decoder.decode_event_ext(&pkt) {
                    Ok(DecodedBinlogOutcome::None) => {
                        if let Some(q) = self.decoder.pop_queued_event() {
                            return Ok(Some(q));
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
                },
                Ok(None) => {
                    self.dump_active = false;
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
