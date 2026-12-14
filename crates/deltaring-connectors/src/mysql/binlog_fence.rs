//! MySQL Binlog Fence, Master Cursor Query & Endpoint Helpers (`mysql::binlog_fence`).

use std::thread;
use std::time::Duration;

use deltaring_connector::{ConnectorError, CursorFence};

use super::binlog::MysqlBinlogCursor;
use super::gtid::is_binlog_purged_error;
use super::wire::{MysqlError, MysqlWireClient};

pub(super) fn query_master_cursor(client: &mut MysqlWireClient) -> Result<MysqlBinlogCursor, ConnectorError> {
    let qr = client
        .query("SHOW BINARY LOG STATUS")
        .or_else(|_| client.query("SHOW MASTER STATUS"))
        .map_err(|e| ConnectorError::Transport(e.to_string()))?;
    let row = qr.rows.first().ok_or_else(|| ConnectorError::Transport("MySQL binary log is not enabled".into()))?;
    let file = row
        .first()
        .and_then(Option::as_deref)
        .ok_or_else(|| ConnectorError::Protocol("SHOW BINARY LOG STATUS returned NULL file".into()))?;
    let file = std::str::from_utf8(file)
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog file UTF-8: {e}")))?
        .to_string();
    if file.is_empty() {
        return Err(ConnectorError::Protocol("SHOW BINARY LOG STATUS returned empty binlog file".into()));
    }
    let pos_raw = row
        .get(1)
        .and_then(Option::as_deref)
        .ok_or_else(|| ConnectorError::Protocol("SHOW BINARY LOG STATUS returned NULL position".into()))?;
    let pos = std::str::from_utf8(pos_raw)
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog pos UTF-8: {e}")))?
        .parse::<u32>()
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog pos integer: {e}")))?;
    let mut gtid = row
        .get(4)
        .and_then(Option::as_deref)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .filter(|s| !s.is_empty());
    if gtid.is_none() && client.is_mariadb() {
        if let Ok(m_qr) = client.query("SELECT @@global.gtid_current_pos") {
            gtid = m_qr
                .rows
                .first()
                .and_then(|r| r.first())
                .and_then(Option::as_deref)
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .filter(|s| !s.is_empty());
        }
    }
    Ok(MysqlBinlogCursor { file, pos: pos.max(4), gtid })
}

pub(super) fn fence_mysql_binlog(
    client: &mut MysqlWireClient,
) -> Result<(CursorFence, MysqlBinlogCursor), ConnectorError> {
    let qr = client
        .query("SELECT @@binlog_format, @@binlog_row_image")
        .map_err(|e| ConnectorError::Transport(format!("query binlog_format failed: {e}")))?;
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
    for _ in 0..25 {
        let trx_qr = client
            .query("SELECT COUNT(*) FROM information_schema.innodb_trx")
            .map_err(|e| ConnectorError::Transport(format!("query innodb_trx failed: {e}")))?;
        let cnt_raw = trx_qr.rows.first().and_then(|r| r.first()).and_then(Option::as_deref)
            .ok_or_else(|| ConnectorError::Protocol("innodb_trx COUNT(*) returned no value".into()))?;
        let active = std::str::from_utf8(cnt_raw)
            .map_err(|e| ConnectorError::Protocol(format!("invalid innodb_trx UTF-8: {e}")))?
            .parse::<u64>()
            .map_err(|e| ConnectorError::Protocol(format!("invalid innodb_trx count: {e}")))?;
        if active == 0 { break; }
        thread::sleep(Duration::from_millis(20));
    }
    let high = query_master_cursor(client)?;
    Ok((CursorFence::DrainedWatermark { cursor: high.to_opaque() }, high))
}

pub(super) fn map_dump_err(e: MysqlError) -> ConnectorError {
    if is_binlog_purged_error(&e) {
        ConnectorError::PreflightRejected(format!(
            "MySQL/MariaDB binlog/GTID purged on server (snapshot re-sync required): {e}"
        ))
    } else {
        ConnectorError::Transport(e.to_string())
    }
}

pub(super) fn parse_host_port(raw: &str, default_port: u16) -> Option<(String, u16)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((h, p)) = trimmed.rsplit_once(':') {
        if let Ok(port) = p.parse::<u16>() {
            return Some((h.to_string(), port));
        }
    }
    Some((trimmed.to_string(), default_port))
}
