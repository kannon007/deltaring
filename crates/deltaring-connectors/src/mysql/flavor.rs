//! MySQL & Derivative Server Flavor Detection & Resilient Startup (`mysql::flavor`).
//!
//! Classifies MySQL wire-compatible servers (`MySQL 8`, `MariaDB 10/11`, `TiDB`, `OceanBase`,
//! `PolarDB`) from the handshake `server_version` banner, advertises server capabilities
//! (`information_schema.innodb_trx`, native binlog CDC, XA 2PC, MariaDB GTID), and executes
//! resilient split startup statements with graceful tolerance on restricted cloud proxies.

#![forbid(unsafe_code)]

use std::fmt;

pub use super::compat::MysqlServerCapabilities;
use super::wire::{MysqlError, MysqlWireClient};

/// Standalone UTF-8mb4 charset session statement.
pub const STMT_SET_NAMES_UTF8MB4: &str = "SET NAMES utf8mb4";
/// Standalone UTC timezone session statement.
pub const STMT_SET_TIME_ZONE_UTC: &str = "SET time_zone = '+00:00'";
/// Standalone SQL mode sanitizer stripping `NO_BACKSLASH_ESCAPES` so sink escaping stays consistent.
pub const STMT_STRIP_NO_BACKSLASH_ESCAPES: &str =
    "SET sql_mode = TRIM(BOTH ',' FROM REPLACE(CONCAT(',', @@sql_mode, ','), ',NO_BACKSLASH_ESCAPES,', ','))";
/// Combined 1-RTT session setup statement used as fast-path on standard MySQL 8 servers.
pub const STMT_COMBINED_STARTUP: &str =
    "SET NAMES utf8mb4, time_zone = '+00:00', \
     sql_mode = TRIM(BOTH ',' FROM REPLACE(CONCAT(',', @@sql_mode, ','), ',NO_BACKSLASH_ESCAPES,', ','))";

const SPLIT_STARTUP_STMTS: &[&str] = &[
    STMT_SET_NAMES_UTF8MB4,
    STMT_SET_TIME_ZONE_UTC,
    STMT_STRIP_NO_BACKSLASH_ESCAPES,
];

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum MysqlServerFlavor {
    #[default]
    Mysql8,
    MariaDb,
    TiDb,
    OceanBase,
    PolarDb,
}

impl MysqlServerFlavor {
    /// Canonical lowercase flavor label for telemetry and doctor diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mysql8 => "mysql",
            Self::MariaDb => "mariadb",
            Self::TiDb => "tidb",
            Self::OceanBase => "oceanbase",
            Self::PolarDb => "polardb",
        }
    }

    /// Returns `true` when `information_schema.innodb_trx` is expected to exist on this flavor.
    /// TiDB and OceanBase do not expose InnoDB's active-transaction view.
    pub const fn supports_innodb_trx_table(self) -> bool {
        !matches!(self, Self::TiDb | Self::OceanBase)
    }

    /// Returns `true` when native MySQL `COM_BINLOG_DUMP` / `COM_BINLOG_DUMP_GTID` Row v2 CDC is
    /// supported. TiDB requires snapshot/incremental batch or TiCDC -> Kafka instead.
    pub const fn supports_native_binlog_cdc(self) -> bool {
        !matches!(self, Self::TiDb)
    }

    /// Returns `true` when MySQL `XA START / END / PREPARE / COMMIT / RECOVER` 2PC is supported.
    /// TiDB does not support MySQL XA 2PC and should use `single_txn_ledger`.
    pub const fn supports_xa_2pc(self) -> bool {
        !matches!(self, Self::TiDb)
    }

    /// Returns `true` when the server uses MariaDB `domain-server-seq` GTID replication
    /// (`@mariadb_slave_capability = 4`, `@@global.gtid_current_pos`, `@slave_connect_state`).
    pub const fn uses_mariadb_gtid(self) -> bool {
        matches!(self, Self::MariaDb)
    }

    /// Returns `true` when startup session statements should be sent individually upfront rather
    /// than attempting a single comma-chained `SET NAMES ..., sql_mode = ...` statement first.
    pub const fn prefers_split_startup(self) -> bool {
        !matches!(self, Self::Mysql8)
    }

    /// Individual startup session statements executed sequentially with proxy-error tolerance.
    pub const fn startup_session_stmts(self) -> &'static [&'static str] {
        SPLIT_STARTUP_STMTS
    }
}

impl fmt::Display for MysqlServerFlavor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Parses leading `major.minor.patch` numeric version tuple from a MySQL server banner
/// (e.g. `"8.0.36-0ubuntu0"`, `"5.7.44-log"`, `"8.0.19"`).
pub fn parse_mysql_version_tuple(server_version: &str) -> Option<(u32, u32, u32)> {
    let mut parts = server_version.trim().split('.');
    let parse_leading = |s: &str| -> Option<u32> {
        let digits: String = s.chars().take_while(|c| c.is_ascii_digit()).collect();
        (!digits.is_empty()).then(|| digits.parse::<u32>().ok())?
    };
    let major = parse_leading(parts.next()?)?;
    let minor = parse_leading(parts.next()?)?;
    let patch = parts.next().and_then(parse_leading).unwrap_or(0);
    Some((major, minor, patch))
}

/// Returns `true` strictly for upstream MySQL `>= 8.0.19` where `VALUES (...) AS _qn` row-alias
/// syntax is supported. MariaDB, TiDB, OceanBase, PolarDB, and MySQL `< 8.0.19` must use portable
/// `VALUES(col)`.
pub fn supports_insert_row_alias(flavor: MysqlServerFlavor, server_version: &str) -> bool {
    flavor == MysqlServerFlavor::Mysql8
        && parse_mysql_version_tuple(server_version).is_some_and(|v| v >= (8, 0, 19))
}

/// Detects MySQL wire-compatible server flavor from the handshake `server_version` banner.
pub fn detect_mysql_flavor(server_version: &str) -> MysqlServerFlavor {
    let lower = server_version.to_ascii_lowercase();
    if lower.contains("mariadb") {
        MysqlServerFlavor::MariaDb
    } else if lower.contains("tidb") {
        MysqlServerFlavor::TiDb
    } else if lower.contains("oceanbase") {
        MysqlServerFlavor::OceanBase
    } else if lower.contains("polardb") || lower.contains("x-cluster") {
        MysqlServerFlavor::PolarDb
    } else {
        MysqlServerFlavor::Mysql8
    }
}

/// Returns `true` when a MySQL server error returned by optional session setup (`SET NAMES`,
/// `SET time_zone`, `SET sql_mode`) can be safely tolerated on restricted cloud proxies
/// (OceanBase ODP, PolarDB read-only proxy, TiDB, StarRocks/Doris FE) without aborting a valid
/// authenticated session. Transport I/O, protocol framing, auth denial, and disconnect/shutdown
/// errors are never tolerated.
pub fn is_tolerable_startup_server_error(err: &MysqlError) -> bool {
    match err {
        MysqlError::Server { code, .. } => {
            !matches!(code, 1044 | 1045 | 1053 | 1317 | 2006 | 2013)
        }
        MysqlError::Io(_) | MysqlError::Protocol(_) => false,
    }
}

/// Applies safe UTF-8mb4, UTC timezone, and SQL mode session setup after handshake completion.
///
/// - On `MariaDb`, `TiDb`, `OceanBase`, and `PolarDb`, runs individual statements from
///   [`MysqlServerFlavor::startup_session_stmts`] sequentially so restricted proxies never reject
///   chained `SET NAMES ..., sql_mode = ...` syntax.
/// - On `Mysql8`, attempts the 1-RTT combined statement first and automatically falls back to
///   individual statements if a proxy or OLAP FE advertising an `8.0.x` banner rejects it with a
///   tolerable server error.
fn probe_no_backslash_escapes(client: &mut MysqlWireClient) -> Result<bool, MysqlError> {
    let qr = client.query("SELECT @@sql_mode")?;
    let Some(raw) = qr.rows.first().and_then(|r| r.first()).and_then(Option::as_deref) else {
        return Err(MysqlError::Protocol("SELECT @@sql_mode returned no value".into()));
    };
    let text = String::from_utf8_lossy(raw);
    Ok(text.split(',').any(|tok| tok.trim().eq_ignore_ascii_case("NO_BACKSLASH_ESCAPES")))
}

pub(super) fn apply_startup_session_setup(client: &mut MysqlWireClient) -> Result<(), MysqlError> {
    let flavor = client.server_flavor();
    if !flavor.prefers_split_startup() {
        match client.execute(STMT_COMBINED_STARTUP) {
            Ok(_) => {
                client.set_no_backslash_escapes(false);
                return Ok(());
            }
            Err(ref err) if is_tolerable_startup_server_error(err) => {}
            Err(err) => return Err(err),
        }
    }
    for stmt in flavor.startup_session_stmts() {
        if let Err(err) = client.execute(stmt) {
            if !is_tolerable_startup_server_error(&err) {
                return Err(err);
            }
            if *stmt == STMT_STRIP_NO_BACKSLASH_ESCAPES {
                let active = probe_no_backslash_escapes(client)?;
                client.set_no_backslash_escapes(active);
            }
        } else if *stmt == STMT_STRIP_NO_BACKSLASH_ESCAPES {
            client.set_no_backslash_escapes(false);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flavor_detection_and_capability_matrix() {
        assert_eq!(detect_mysql_flavor("8.0.36"), MysqlServerFlavor::Mysql8);
        assert_eq!(detect_mysql_flavor("8.4.3-Percona"), MysqlServerFlavor::Mysql8);
        assert_eq!(detect_mysql_flavor("11.4.2-MariaDB-ubu2404"), MysqlServerFlavor::MariaDb);
        assert_eq!(detect_mysql_flavor("5.5.5-10.11.6-MariaDB-log"), MysqlServerFlavor::MariaDb);
        assert_eq!(detect_mysql_flavor("8.0.11-TiDB-v8.1.0"), MysqlServerFlavor::TiDb);
        assert_eq!(detect_mysql_flavor("5.7.25-OceanBase_CE-v4.2.1.0"), MysqlServerFlavor::OceanBase);
        assert_eq!(detect_mysql_flavor("8.0.2-X-Cluster-8.4.19"), MysqlServerFlavor::PolarDb);
        assert_eq!(detect_mysql_flavor("8.0.13-PolarDB"), MysqlServerFlavor::PolarDb);

        assert!(MysqlServerFlavor::Mysql8.supports_innodb_trx_table());
        assert!(MysqlServerFlavor::MariaDb.uses_mariadb_gtid());
        assert!(!MysqlServerFlavor::TiDb.supports_innodb_trx_table());
        assert!(!MysqlServerFlavor::TiDb.supports_native_binlog_cdc());
        assert!(!MysqlServerFlavor::TiDb.supports_xa_2pc());
        assert!(!MysqlServerFlavor::OceanBase.supports_innodb_trx_table());
        assert!(MysqlServerFlavor::PolarDb.supports_native_binlog_cdc());
        assert_eq!(MysqlServerFlavor::OceanBase.startup_session_stmts().len(), 3);
    }

    #[test]
    fn startup_error_tolerance_blocks_fatal_disconnects_and_auth() {
        let ok_err = |code| MysqlError::Server { code, sqlstate: "42000".into(), message: "denied".into() };
        assert!(is_tolerable_startup_server_error(&ok_err(1064)));
        assert!(is_tolerable_startup_server_error(&ok_err(1227)));
        assert!(is_tolerable_startup_server_error(&ok_err(1238)));
        assert!(is_tolerable_startup_server_error(&ok_err(1298)));
        assert!(!is_tolerable_startup_server_error(&ok_err(1045)));
        assert!(!is_tolerable_startup_server_error(&ok_err(1053)));
        assert!(!is_tolerable_startup_server_error(&ok_err(2006)));
        assert!(!is_tolerable_startup_server_error(&MysqlError::Io("eof".into())));
    }

    #[test]
    fn insert_row_alias_strictly_gated_to_mysql_8_0_19_plus() {
        assert!(supports_insert_row_alias(MysqlServerFlavor::Mysql8, "8.0.19"));
        assert!(supports_insert_row_alias(MysqlServerFlavor::Mysql8, "8.0.36-0ubuntu0"));
        assert!(supports_insert_row_alias(MysqlServerFlavor::Mysql8, "8.4.3-Percona"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::Mysql8, "8.0.18"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::Mysql8, "5.7.44-log"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::MariaDb, "11.4.2-MariaDB"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::TiDb, "8.0.11-TiDB-v8.1.0"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::OceanBase, "5.7.25-OceanBase_CE-v4.2.1.0"));
        assert!(!supports_insert_row_alias(MysqlServerFlavor::PolarDb, "8.0.2-X-Cluster-8.4.19"));
    }
}
