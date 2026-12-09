//! MySQL 8.0 Network Binlog Stream & Watermark Fence (`MysqlBinlogStream`).

use std::thread;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    CdcEvent, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor, TableId, TableSpec,
};

use super::binlog::{DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder};
use super::source::{discover_single_mysql_table, DiscoveredMysqlTable};
use super::wire::MysqlWireClient;

pub struct MysqlBinlogStream {
    client: MysqlWireClient,
    meta_client: Option<MysqlWireClient>,
    server_id: u32,
    decoder: MysqlBinlogDecoder,
    checksum_negotiated: bool,
    dump_active: bool,
    had_prior_dump: bool,
}

impl MysqlBinlogStream {
    pub fn new(client: MysqlWireClient, server_id: u32, initial: MysqlBinlogCursor) -> Self {
        Self {
            client,
            meta_client: None,
            server_id: server_id.max(2),
            decoder: MysqlBinlogDecoder::new(initial),
            checksum_negotiated: false,
            dump_active: false,
            had_prior_dump: false,
        }
    }

    /// Attaches a sideband metadata query client so live `ALTER TABLE` / `TABLE_MAP` changes can
    /// inspect `information_schema` without interrupting an active `COM_BINLOG_DUMP` stream.
    pub fn with_metadata_client(mut self, meta_client: MysqlWireClient) -> Self {
        self.meta_client = Some(meta_client);
        self
    }

    pub fn register_table_schema(&mut self, table: TableId, schema: SchemaRef) {
        self.decoder.register_table_schema(table, schema);
    }

    pub fn register_discovered_table(&mut self, disc: &DiscoveredMysqlTable) {
        self.decoder.register_discovered_table(disc);
    }

    pub fn cursor(&self) -> &MysqlBinlogCursor {
        &self.decoder.cursor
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

    fn query_master_cursor(&mut self) -> Result<MysqlBinlogCursor, ConnectorError> {
        let qr = self
            .client
            .query("SHOW BINARY LOG STATUS")
            .or_else(|_| self.client.query("SHOW MASTER STATUS"))
            .map_err(|e| ConnectorError::Transport(e.to_string()))?;
        let row = qr.rows.first().ok_or_else(|| ConnectorError::Transport("MySQL binary log is not enabled".into()))?;
        let file = row.first().and_then(Option::as_deref).map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
        let pos = row.get(1).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok()).and_then(|s| s.parse::<u32>().ok()).unwrap_or(4);
        let gtid = row.get(4).and_then(Option::as_deref).map(|b| String::from_utf8_lossy(b).into_owned()).filter(|s| !s.is_empty());
        Ok(MysqlBinlogCursor { file, pos: pos.max(4), gtid })
    }
}

impl MultiplexedCdcStream for MysqlBinlogStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        self.ensure_fresh_command_session()?;
        if let Ok(qr) = self.client.query("SELECT @@binlog_format, @@binlog_row_image") {
            if let Some(row) = qr.rows.first() {
                if let Some(fmt) = row.first().and_then(Option::as_deref) {
                    if !fmt.eq_ignore_ascii_case(b"ROW") {
                        return Err(ConnectorError::PreflightRejected(format!(
                            "MySQL binlog_format must be ROW, got '{}'",
                            String::from_utf8_lossy(fmt)
                        )));
                    }
                }
                if let Some(img) = row.get(1).and_then(Option::as_deref) {
                    if !img.eq_ignore_ascii_case(b"FULL") && !img.eq_ignore_ascii_case(b"NOBLOB") {
                        return Err(ConnectorError::PreflightRejected(format!(
                            "MySQL binlog_row_image must be FULL or NOBLOB, got '{}'",
                            String::from_utf8_lossy(img)
                        )));
                    }
                }
            }
        }
        // Poll active InnoDB write transactions (`innodb_trx`) to drain before reading watermark (`B-07`).
        for _ in 0..25 {
            let active = self
                .client
                .query("SELECT COUNT(*) FROM information_schema.innodb_trx")
                .ok()
                .and_then(|qr| qr.rows.first()?.first()?.as_deref().and_then(|b| std::str::from_utf8(b).ok()?.parse::<u64>().ok()))
                .unwrap_or(0);
            if active == 0 {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let high = self.query_master_cursor()?;
        if self.decoder.cursor.file.is_empty() {
            self.decoder.reset_cursors(high.clone());
        }
        Ok(CursorFence::DrainedWatermark { cursor: high.to_opaque() })
    }

    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(queued) = self.decoder.pop_queued_event() {
            return Ok(Some(queued));
        }
        if !self.dump_active {
            self.ensure_fresh_command_session()?;
            if self.decoder.cursor.file.is_empty() {
                let c = self.query_master_cursor()?;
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
            self.client
                .send_binlog_dump_nonblock(self.server_id, &self.decoder.cursor.file, self.decoder.cursor.pos)
                .map_err(|e| ConnectorError::Transport(e.to_string()))?;
            self.dump_active = true;
            self.had_prior_dump = true;
        }
        loop {
            match self.client.read_binlog_packet() {
                Ok(Some(pkt)) => match self.decoder.decode_event_ext(&pkt) {
                    Ok(DecodedBinlogOutcome::None) => {
                        if let Some(q) = self.decoder.pop_queued_event() {
                            return Ok(Some(q));
                        }
                    }
                    Ok(DecodedBinlogOutcome::Event(ev)) => return Ok(Some(*ev)),
                    Ok(DecodedBinlogOutcome::NeedsSchemaRefresh(tid)) => {
                        if self.meta_client.is_none() {
                            self.meta_client = self.client.open_sibling().ok();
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
                Err(e) => {
                    self.dump_active = false;
                    return Err(ConnectorError::Transport(e.to_string()));
                }
            }
        }
    }

    fn ack_cursor(&mut self, _min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
}
