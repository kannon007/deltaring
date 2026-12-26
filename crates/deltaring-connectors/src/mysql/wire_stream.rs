//! MySQL Wire Packet Framing, Bounded Idle Binlog Reads & Pull-Based Streaming Row Iterator
//! (`mysql::wire_stream`).

#![forbid(unsafe_code)]

use std::io::{ErrorKind, Read, Write};
use std::time::Duration;

use deltaring_connector::ConnectorError;

use super::auth_codec::{parse_column_def41, parse_err_packet, read_lenenc_bytes, read_lenenc_int};
use super::gtid::MysqlGtidSet;
use super::wire::{
    wire_to_conn, MysqlError, MysqlQueryColumn, MysqlWireClient, MAX_MYSQL_COLUMNS,
    MAX_MYSQL_PACKET_BYTES,
};

/// Lazy pull-based `COM_QUERY` text result-set iterator (`O(1)` wire RAM, zero OS threads).
///
/// Reuses a single packet buffer across rows. Dropping the iterator before reaching EOF marks
/// the underlying [`MysqlWireClient`] closed so unread wire packets can never desync later queries.
pub struct MysqlRowStreamIter<'a> {
    client: &'a mut MysqlWireClient,
    columns: Vec<MysqlQueryColumn>,
    pkt: Vec<u8>,
    finished: bool,
}

impl<'a> MysqlRowStreamIter<'a> {
    pub fn columns(&self) -> &[MysqlQueryColumn] {
        &self.columns
    }

    /// Reads the next text result-set row into the reusable packet buffer and invokes `on_row`
    /// with zero-copy cell slices, returning `Ok(None)` cleanly at EOF.
    pub fn next_row_with<R>(
        &mut self,
        on_row: impl FnOnce(&[Option<&[u8]>]) -> Result<R, ConnectorError>,
    ) -> Result<Option<R>, ConnectorError> {
        if self.finished {
            return Ok(None);
        }
        if let Err(e) = self.client.read_packet_into(&mut self.pkt) {
            self.finished = true;
            return Err(e);
        }
        if self.pkt.first() == Some(&0xFF) {
            self.finished = true;
            return Err(wire_to_conn(parse_err_packet(&self.pkt)));
        }
        if self.pkt.first() == Some(&0xFE) && self.pkt.len() < 9 {
            self.finished = true;
            return Ok(None);
        }
        let col_count = self.columns.len();
        let mut roff = 0usize;
        let res = if col_count <= 64 {
            let mut cells = [None::<&[u8]>; 64];
            for slot in &mut cells[..col_count] {
                *slot = read_lenenc_bytes(&self.pkt, &mut roff).map_err(|e| {
                    self.client.closed = true;
                    self.finished = true;
                    wire_to_conn(e)
                })?;
            }
            on_row(&cells[..col_count])
        } else {
            let mut cells = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                cells.push(read_lenenc_bytes(&self.pkt, &mut roff).map_err(|e| {
                    self.client.closed = true;
                    self.finished = true;
                    wire_to_conn(e)
                })?);
            }
            on_row(&cells)
        };
        match res {
            Ok(val) => Ok(Some(val)),
            Err(e) => {
                self.client.closed = true;
                self.finished = true;
                Err(e)
            }
        }
    }
}

impl Iterator for MysqlRowStreamIter<'_> {
    type Item = Result<Vec<Option<Vec<u8>>>, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_row_with(|cells| Ok(cells.iter().map(|c| c.map(<[u8]>::to_vec)).collect())) {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

impl Drop for MysqlRowStreamIter<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.client.closed = true;
        }
    }
}

impl MysqlWireClient {
    pub(super) fn ensure_read_timeout(&mut self, dur: Duration) -> Result<(), MysqlError> {
        if self.active_read_timeout != Some(dur) {
            self.stream
                .set_read_timeout(Some(dur))
                .map_err(|e| MysqlError::Io(format!("set_read_timeout: {e}")))?;
            self.active_read_timeout = Some(dur);
        }
        Ok(())
    }

    /// Opens a lazy pull-based `COM_QUERY` text row iterator (`O(1)` wire RAM, zero OS threads).
    pub fn query_rows_iter(&mut self, sql: &str) -> Result<MysqlRowStreamIter<'_>, ConnectorError> {
        if self.closed {
            return Err(wire_to_conn(MysqlError::Protocol("MysqlWireClient is closed".into())));
        }
        self.ensure_read_timeout(self.cfg.io_timeout).map_err(wire_to_conn)?;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &cmd).map_err(wire_to_conn)?;

        let mut pkt = Vec::with_capacity(4096);
        self.read_packet_into(&mut pkt)?;
        if pkt.is_empty() {
            self.closed = true;
            return Err(wire_to_conn(MysqlError::Protocol("empty COM_QUERY response".into())));
        }
        if pkt[0] == 0xFF {
            return Err(wire_to_conn(parse_err_packet(&pkt)));
        }
        if pkt[0] == 0x00 {
            return Ok(MysqlRowStreamIter { client: self, columns: Vec::new(), pkt, finished: true });
        }
        let mut off = 0usize;
        let col_u64 = read_lenenc_int(&pkt, &mut off).map_err(wire_to_conn)?.unwrap_or(0);
        if col_u64 == 0 || col_u64 > MAX_MYSQL_COLUMNS as u64 {
            self.closed = true;
            return Err(wire_to_conn(MysqlError::Protocol(format!(
                "invalid MySQL column count {col_u64}"
            ))));
        }
        let col_count = col_u64 as usize;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            self.read_packet_into(&mut pkt)?;
            columns.push(parse_column_def41(&pkt).map_err(|e| {
                self.closed = true;
                wire_to_conn(e)
            })?);
        }
        self.read_packet_into(&mut pkt)?;
        if pkt.first() == Some(&0xFF) {
            return Err(wire_to_conn(parse_err_packet(&pkt)));
        }
        Ok(MysqlRowStreamIter { client: self, columns, pkt, finished: false })
    }

    pub fn send_binlog_dump_gtid(
        &mut self,
        server_id: u32,
        gtid_set: &MysqlGtidSet,
        nonblock: bool,
    ) -> Result<(), MysqlError> {
        if self.closed {
            return Err(MysqlError::Protocol("MysqlWireClient is closed".into()));
        }
        let pkt = gtid_set.encode_binlog_dump_gtid_packet(server_id, nonblock);
        self.write_packet(0, &pkt)
    }

    /// Reads one binlog packet, arming `idle_timeout` ONLY before byte 0 and immediately
    /// restoring `self.cfg.io_timeout` before reading header bytes 1..4, body, or continuations.
    pub fn read_binlog_packet_into_timeout<'a>(
        &mut self,
        idle_timeout: Duration,
        pkt: &'a mut Vec<u8>,
    ) -> Result<Option<&'a [u8]>, MysqlError> {
        if self.closed {
            return Err(MysqlError::Protocol("MysqlWireClient is closed".into()));
        }
        let idle = idle_timeout.min(self.cfg.io_timeout).max(Duration::from_millis(1));
        self.read_packet_with_idle_timeout(idle, pkt).map_err(|(e, intact)| {
            if !intact {
                self.closed = true;
            }
            e
        })?;
        match pkt.first() {
            Some(&0x00) => Ok(Some(&pkt[1..])),
            Some(&0xFE) if pkt.len() < 9 => Ok(None),
            Some(&0xFF) => Err(parse_err_packet(pkt)),
            other => Err(MysqlError::Protocol(format!("unexpected binlog packet marker {other:?}"))),
        }
    }

    pub fn read_binlog_packet_into<'a>(&mut self, pkt: &'a mut Vec<u8>) -> Result<Option<&'a [u8]>, MysqlError> {
        self.read_binlog_packet_into_timeout(self.cfg.io_timeout, pkt)
    }

    pub fn read_binlog_packet(&mut self) -> Result<Option<Vec<u8>>, MysqlError> {
        let mut pkt = Vec::new();
        if self.read_binlog_packet_into(&mut pkt)?.is_some() {
            pkt.remove(0);
            Ok(Some(pkt))
        } else {
            Ok(None)
        }
    }

    fn read_packet_with_idle_timeout(
        &mut self,
        idle: Duration,
        out: &mut Vec<u8>,
    ) -> Result<u8, (MysqlError, bool)> {
        let io_timeout = self.cfg.io_timeout;
        out.clear();
        let mut last_seq;
        loop {
            let (mut hdr, mut got) = ([0u8; 4], 0usize);
            while got < 4 {
                let target_to = if out.is_empty() && got == 0 { idle } else { io_timeout };
                if self.stream.buffer_len() == 0 {
                    self.ensure_read_timeout(target_to).map_err(|e| (e, out.is_empty() && got == 0))?;
                }
                match self.stream.read(&mut hdr[got..]) {
                    Ok(0) => {
                        let _ = self.ensure_read_timeout(io_timeout);
                        return Err((
                            MysqlError::Io("read packet header: failed to fill whole buffer".into()),
                            false,
                        ));
                    }
                    Ok(n) => got += n,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(e) => {
                        let intact = out.is_empty()
                            && got == 0
                            && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock);
                        if !intact {
                            let _ = self.ensure_read_timeout(io_timeout);
                        }
                        return Err((MysqlError::Io(format!("read packet header: {e}")), intact));
                    }
                }
            }
            let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
            last_seq = hdr[3];
            if out.len() + len > MAX_MYSQL_PACKET_BYTES {
                let _ = self.ensure_read_timeout(io_timeout);
                return Err((MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()), false));
            }
            let prev = out.len();
            out.resize(prev + len, 0);
            if len > 0 {
                if len > self.stream.buffer_len() {
                    self.ensure_read_timeout(io_timeout).map_err(|e| (e, false))?;
                }
                self.stream
                    .read_exact(&mut out[prev..])
                    .map_err(|e| (MysqlError::Io(format!("read packet body: {e}")), false))?;
            }
            if len < 0xFF_FFFF {
                break;
            }
        }
        Ok(last_seq)
    }
}

pub(super) fn write_packet_raw<W: Write>(
    stream: &mut W,
    mut seq_id: u8,
    payload: &[u8],
) -> Result<(), MysqlError> {
    if payload.len() > MAX_MYSQL_PACKET_BYTES {
        return Err(MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()));
    }
    let mut rem = payload;
    loop {
        let chunk_len = rem.len().min(0xFF_FFFF);
        let hdr = [
            (chunk_len & 0xFF) as u8,
            ((chunk_len >> 8) & 0xFF) as u8,
            ((chunk_len >> 16) & 0xFF) as u8,
            seq_id,
        ];
        stream
            .write_all(&hdr)
            .and_then(|()| stream.write_all(&rem[..chunk_len]))
            .map_err(|e| MysqlError::Io(e.to_string()))?;
        seq_id = seq_id.wrapping_add(1);
        rem = &rem[chunk_len..];
        if chunk_len < 0xFF_FFFF {
            break;
        }
    }
    stream.flush().map_err(|e| MysqlError::Io(e.to_string()))
}

pub(super) fn read_packet_raw_into<R: Read>(
    stream: &mut R,
    out: &mut Vec<u8>,
) -> Result<u8, (MysqlError, bool)> {
    out.clear();
    let mut last_seq;
    loop {
        let (mut hdr, mut got) = ([0u8; 4], 0usize);
        while got < 4 {
            match stream.read(&mut hdr[got..]) {
                Ok(0) => {
                    return Err((
                        MysqlError::Io("read packet header: failed to fill whole buffer".into()),
                        false,
                    ));
                }
                Ok(n) => got += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    let intact = out.is_empty()
                        && got == 0
                        && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock);
                    return Err((MysqlError::Io(format!("read packet header: {e}")), intact));
                }
            }
        }
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        last_seq = hdr[3];
        if out.len() + len > MAX_MYSQL_PACKET_BYTES {
            return Err((MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()), false));
        }
        let prev = out.len();
        out.resize(prev + len, 0);
        if len > 0 {
            stream
                .read_exact(&mut out[prev..])
                .map_err(|e| (MysqlError::Io(format!("read packet body: {e}")), false))?;
        }
        if len < 0xFF_FFFF {
            break;
        }
    }
    Ok(last_seq)
}

pub(super) fn read_packet_raw<R: Read>(stream: &mut R) -> Result<(u8, Vec<u8>), MysqlError> {
    let mut out = Vec::new();
    Ok((read_packet_raw_into(stream, &mut out).map_err(|(e, _)| e)?, out))
}
