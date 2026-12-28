//! MySQL Binlog Fence, Master Cursor Query, MariaDB GTID Bootstrap & Endpoint Helpers
//! (`mysql::binlog_fence`).

#![forbid(unsafe_code)]

use std::thread;
use std::time::Duration;

use deltaring_connector::{ConnectorError, CursorFence};

use super::binlog::{MysqlBinlogCursor, MysqlBinlogDecoder};
use super::gtid::{is_binlog_purged_error, MariaDbGtidSet};
use super::wire::{MysqlError, MysqlQueryResult, MysqlWireClient};

/// Sends blocking `COM_BINLOG_DUMP (0x12)` with `flags = 0x0000` to keep the session open on idle.
pub(super) fn send_binlog_dump_blocking(
    client: &mut MysqlWireClient,
    server_id: u32,
    file: &str,
    pos: u32,
) -> Result<(), MysqlError> {
    if client.is_closed() {
        return Err(MysqlError::Protocol("MysqlWireClient is closed".into()));
    }
    let mut pkt = Vec::with_capacity(11 + file.len());
    pkt.push(0x12);
    pkt.extend_from_slice(&pos.max(4).to_le_bytes());
    pkt.extend_from_slice(&0x0000u16.to_le_bytes());
    pkt.extend_from_slice(&server_id.to_le_bytes());
    pkt.extend_from_slice(file.as_bytes());
    client.write_packet(0, &pkt)
}

/// Queries MariaDB `@@global.gtid_current_pos`, returning `Ok(None)` when empty/NULL.
pub(super) fn query_mariadb_gtid_current_pos(
    client: &mut MysqlWireClient,
) -> Result<Option<String>, ConnectorError> {
    let qr = client
        .query("SELECT @@global.gtid_current_pos")
        .map_err(|e| ConnectorError::Transport(format!("query MariaDB @@global.gtid_current_pos failed: {e}")))?;
    Ok(qr
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .map(|b| String::from_utf8_lossy(b).trim().to_string())
        .filter(|s| !s.is_empty()))
}

/// Performs MariaDB 10/11 GTID fresh-start bootstrap and starts blocking `COM_BINLOG_DUMP("", 4)`.
///
/// When `decoder.executed_mariadb_gtids()` is empty (fresh start without checkpoint), seeds the
/// committed GTID state from `SELECT @@global.gtid_current_pos` before `SET @slave_connect_state`
/// so MariaDB does not replay from the oldest binlog file.
pub(super) fn start_mariadb_gtid_dump(
    client: &mut MysqlWireClient,
    decoder: &mut MysqlBinlogDecoder,
    server_id: u32,
) -> Result<(), ConnectorError> {
    if decoder.executed_mariadb_gtids().is_empty() {
        if let Some(pos) = query_mariadb_gtid_current_pos(client)? {
            let parsed = MariaDbGtidSet::parse(&pos).map_err(|e| {
                ConnectorError::Protocol(format!("invalid MariaDB @@global.gtid_current_pos '{pos}': {e}"))
            })?;
            if !parsed.is_empty() {
                let mut cur = decoder.cursor.clone();
                cur.gtid = Some(parsed.to_text());
                decoder.reset_cursors(cur);
            }
        }
        decoder.set_mariadb_gtid_baseline_known(true);
    }
    client
        .execute("SET @mariadb_slave_capability = 4")
        .map_err(|e| ConnectorError::Transport(format!("MariaDB slave capability failed: {e}")))?;
    let state = decoder.executed_mariadb_gtids().to_text();
    let esc = state.replace('\'', "''");
    client
        .execute(&format!("SET @slave_connect_state = '{esc}'"))
        .map_err(|e| ConnectorError::Transport(format!("MariaDB @slave_connect_state failed: {e}")))?;
    send_binlog_dump_blocking(client, server_id, "", 4).map_err(map_dump_err)
}

/// Returns `true` when the connected MySQL server advertises GTID support and `@@gtid_mode = ON`.
pub(super) fn server_gtid_mode_on(client: &mut MysqlWireClient) -> bool {
    if !client.server_capabilities().supports_gtid {
        return false;
    }
    client
        .query("SELECT @@gtid_mode")
        .ok()
        .and_then(|qr| {
            qr.rows
                .first()
                .and_then(|r| r.first())
                .and_then(Option::as_deref)
                .map(|b| b.trim_ascii().eq_ignore_ascii_case(b"ON"))
        })
        .unwrap_or(false)
}

/// Returns `true` ONLY when `SELECT @@global.gtid_executed` succeeds and returns empty/NULL
/// (a truly virgin server with zero executed GTIDs). Fails closed (`false`) on error or non-empty.
pub(super) fn server_gtid_executed_empty(client: &mut MysqlWireClient) -> bool {
    client
        .query("SELECT @@global.gtid_executed")
        .ok()
        .and_then(|qr| {
            qr.rows.first().map(|r| {
                r.first()
                    .and_then(Option::as_deref)
                    .is_none_or(|b| b.trim_ascii().is_empty())
            })
        })
        .unwrap_or(false)
}

/// Performs MySQL 8.0+ GTID bootstrap and starts blocking `COM_BINLOG_DUMP_GTID (0x1E)`.
///
/// Guards non-virgin file+pos-only resumes (`!cursor.file.is_empty() && executed_mysql_gtids.is_empty()`):
/// sends empty `COM_BINLOG_DUMP_GTID` ONLY if server `@@global.gtid_executed` is empty, otherwise
/// resumes cleanly at `(cursor.file, cursor.pos)` via `COM_BINLOG_DUMP` instead of replaying from epoch 0.
pub(crate) fn start_mysql_gtid_dump(
    client: &mut MysqlWireClient,
    decoder: &mut MysqlBinlogDecoder,
    server_id: u32,
) -> Result<(), ConnectorError> {
    if decoder.cursor.file.is_empty() && decoder.executed_mysql_gtids().is_empty() {
        let (c, gtid_col_empty) = query_master_cursor_ext(client)?;
        decoder.reset_cursors(c);
        if decoder.executed_mysql_gtids().is_empty() {
            if gtid_col_empty || server_gtid_executed_empty(client) {
                decoder.set_mysql_gtid_baseline_known(true);
            } else {
                return send_binlog_dump_blocking(
                    client,
                    server_id,
                    &decoder.cursor.file,
                    decoder.cursor.pos,
                )
                .map_err(map_dump_err);
            }
        }
    } else if !decoder.cursor.file.is_empty() && decoder.executed_mysql_gtids().is_empty() {
        if server_gtid_executed_empty(client) {
            decoder.set_mysql_gtid_baseline_known(true);
        } else {
            return send_binlog_dump_blocking(
                client,
                server_id,
                &decoder.cursor.file,
                decoder.cursor.pos,
            )
            .map_err(map_dump_err);
        }
    }
    let gtid_set = decoder.executed_mysql_gtids().clone();
    client.send_binlog_dump_gtid(server_id, &gtid_set, false).map_err(map_dump_err)
}

/// Returns `true` when querying `information_schema.innodb_trx` failed because the view is
/// unavailable or the user lacks `PROCESS` / `SELECT` privilege on it (safe to skip drain).
pub(super) fn is_innodb_trx_inaccessible_error(err: &MysqlError) -> bool {
    match err {
        MysqlError::Server { code, .. } => {
            matches!(code, 1044 | 1105 | 1109 | 1142 | 1146 | 1227 | 1235 | 1356)
        }
        MysqlError::Io(_) | MysqlError::Protocol(_) => false,
    }
}

pub(super) fn query_master_cursor(client: &mut MysqlWireClient) -> Result<MysqlBinlogCursor, ConnectorError> {
    query_master_cursor_ext(client).map(|(c, _)| c)
}

fn query_master_cursor_ext(client: &mut MysqlWireClient) -> Result<(MysqlBinlogCursor, bool), ConnectorError> {
    let (primary, fallback) = if client.server_capabilities().uses_binary_log_status {
        ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS")
    } else {
        ("SHOW MASTER STATUS", "SHOW BINARY LOG STATUS")
    };
    let qr = match client.query(primary) {
        Ok(r) if !r.columns.is_empty() || !r.rows.is_empty() => r,
        Ok(_) | Err(_) => client
            .query(fallback)
            .map_err(|e| ConnectorError::Transport(e.to_string()))?,
    };
    let row = qr.rows.first().ok_or_else(|| ConnectorError::Transport("MySQL binary log is not enabled".into()))?;
    let file = row
        .first()
        .and_then(Option::as_deref)
        .ok_or_else(|| ConnectorError::Protocol(format!("{primary} returned NULL file")))?;
    let file = std::str::from_utf8(file)
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog file UTF-8: {e}")))?
        .to_string();
    if file.is_empty() {
        return Err(ConnectorError::Protocol(format!("{primary} returned empty binlog file")));
    }
    let pos_raw = row
        .get(1)
        .and_then(Option::as_deref)
        .ok_or_else(|| ConnectorError::Protocol(format!("{primary} returned NULL position")))?;
    let pos = std::str::from_utf8(pos_raw)
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog pos UTF-8: {e}")))?
        .parse::<u32>()
        .map_err(|e| ConnectorError::Protocol(format!("invalid binlog pos integer: {e}")))?;
    let raw_gtid_cell = row.get(4).and_then(Option::as_deref);
    let gtid_col_empty = raw_gtid_cell.is_some_and(|b| b.trim_ascii().is_empty());
    let mut gtid = raw_gtid_cell
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .filter(|s| !s.is_empty());
    if gtid.is_none() && client.server_flavor().uses_mariadb_gtid() {
        if let Ok(Some(pos_str)) = query_mariadb_gtid_current_pos(client) {
            gtid = Some(pos_str);
        }
    }
    Ok((MysqlBinlogCursor { file, pos: pos.max(4), gtid }, gtid_col_empty))
}

fn validate_binlog_row_settings(qr: &MysqlQueryResult) -> Result<(), ConnectorError> {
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
    Ok(())
}

fn drain_innodb_trx_if_accessible(client: &mut MysqlWireClient) -> Result<(), ConnectorError> {
    let mut remaining = 0u64;
    for attempt in 0..25 {
        let trx_qr = match client.query("SELECT COUNT(*) FROM information_schema.innodb_trx") {
            Ok(qr) => qr,
            Err(ref e) if is_innodb_trx_inaccessible_error(e) => return Ok(()),
            Err(e) => return Err(ConnectorError::Transport(format!("query innodb_trx failed: {e}"))),
        };
        let cnt_raw = trx_qr
            .rows
            .first()
            .and_then(|r| r.first())
            .and_then(Option::as_deref)
            .ok_or_else(|| ConnectorError::Protocol("innodb_trx COUNT(*) returned no value".into()))?;
        let active = std::str::from_utf8(cnt_raw)
            .map_err(|e| ConnectorError::Protocol(format!("invalid innodb_trx UTF-8: {e}")))?
            .parse::<u64>()
            .map_err(|e| ConnectorError::Protocol(format!("invalid innodb_trx count: {e}")))?;
        if active == 0 {
            return Ok(());
        }
        remaining = active;
        if attempt + 1 < 25 {
            thread::sleep(Duration::from_millis(20));
        }
    }
    Err(ConnectorError::Transport(format!(
        "InnoDB active transactions did not drain before fence timeout ({remaining} active trx remaining; retry fence)"
    )))
}

pub(super) fn fence_mysql_binlog(
    client: &mut MysqlWireClient,
) -> Result<(CursorFence, MysqlBinlogCursor), ConnectorError> {
    let caps = client.server_capabilities();
    if caps.supports_binlog_row_image {
        match client.query("SELECT @@binlog_format, @@binlog_row_image") {
            Ok(qr) => validate_binlog_row_settings(&qr)?,
            Err(MysqlError::Server { code: 1193, .. }) if !caps.flavor.supports_innodb_trx_table() => {
                let qr = client
                    .query("SELECT @@binlog_format")
                    .map_err(|e| ConnectorError::Transport(format!("query binlog_format failed: {e}")))?;
                validate_binlog_row_settings(&qr)?;
            }
            Err(e) => return Err(ConnectorError::Transport(format!("query binlog_format failed: {e}"))),
        }
    } else {
        let qr = client
            .query("SELECT @@binlog_format")
            .map_err(|e| ConnectorError::Transport(format!("query binlog_format failed: {e}")))?;
        validate_binlog_row_settings(&qr)?;
    }
    if caps.flavor.supports_innodb_trx_table() {
        drain_innodb_trx_if_accessible(client)?;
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
    crate::tcp_util::split_host_port(raw, default_port).ok()
}

#[cfg(test)]
mod tests {
    use super::parse_host_port;

    #[test]
    fn r7_rl_6_parse_host_port_handles_ipv6_and_rejects_bad_ports() {
        assert_eq!(parse_host_port("::1", 3306), Some(("::1".into(), 3306)));
        assert_eq!(parse_host_port("2001:db8::1", 3306), Some(("2001:db8::1".into(), 3306)));
        assert_eq!(parse_host_port("[::1]:3307", 3306), Some(("::1".into(), 3307)));
        assert_eq!(parse_host_port("db.local:3307", 3306), Some(("db.local".into(), 3307)));
        assert_eq!(parse_host_port("db.local", 3306), Some(("db.local".into(), 3306)));
        assert_eq!(parse_host_port("", 3306), None);
        assert_eq!(parse_host_port("db.local:badport", 3306), None);
    }
}
