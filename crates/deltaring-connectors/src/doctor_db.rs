//! Live Database Endpoint Checks (PG / MySQL) for `deltaring doctor` (`B6.2`).

#![forbid(unsafe_code)]

#[cfg(any(feature = "postgres", feature = "mysql"))]
use std::time::Duration;

#[cfg(feature = "postgres")]
use deltaring_connector::{PgFlavorSpec, PgSinkCommitMode, SinkConfig};
#[cfg(any(feature = "postgres", feature = "mysql"))]
use deltaring_connector::{DoctorCheck, JobSpec, TlsConfigSpec};

#[cfg(feature = "postgres")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_pg_source(
    spec: &JobSpec,
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: &str,
    slot_name: Option<&str>,
    publication: Option<&str>,
    create_slot: bool,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    startup_options: Option<&str>,
    flavor: PgFlavorSpec,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut cfg = crate::postgres::PgReplicationClientConfig::new(host, port, user, database);
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.startup_options = startup_options.map(str::to_string);
    cfg.flavor = flavor;
    cfg.tls = tls.cloned();
    let mut client = match crate::postgres::PgQueryClient::connect(&cfg) {
        Ok(c) => {
            checks.push(DoctorCheck::pass("source.pg.connect", format!("connected to {host}:{port}/{database}")));
            c
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("source.pg.connect", scrub(e.to_string()), None));
            return;
        }
    };
    crate::postgres::doctor_cloud::check_pg_source_cloud(spec, &mut client, host, port, user, flavor, checks);
    if !spec.read_mode.is_streaming() {
        return;
    }

    match client.query_rows("SHOW wal_level") {
        Ok(r) => {
            let lvl = cell_str(&r.rows, 0, 0).unwrap_or_default();
            if lvl.eq_ignore_ascii_case("logical") {
                checks.push(DoctorCheck::pass("source.pg.wal_level", "wal_level = logical"));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.pg.wal_level",
                    format!("wal_level is '{lvl}', expected 'logical'"),
                    Some("ALTER SYSTEM SET wal_level = 'logical'; -- restart PostgreSQL".into()),
                ));
            }
        }
        Err(e) => checks.push(DoctorCheck::fail(
            "source.pg.wal_level",
            format!("failed to query wal_level: {}", scrub(e.to_string())),
            None,
        )),
    }

    crate::postgres::doctor_cloud::check_pg_replication_priv(&mut client, user, flavor, checks);

    if let Some(pub_name) = publication {
        let esc = pub_name.replace('\'', "''");
        match client.query_rows(&format!("SELECT COUNT(*) FROM pg_publication WHERE pubname = '{esc}'")) {
            Ok(r) => {
                let cnt: u64 = cell_str(&r.rows, 0, 0).and_then(|s| s.parse().ok()).unwrap_or(0);
                if cnt > 0 {
                    checks.push(DoctorCheck::pass("source.pg.publication", format!("publication '{pub_name}' exists")));
                } else {
                    checks.push(DoctorCheck::fail(
                        "source.pg.publication",
                        format!("publication '{pub_name}' does not exist"),
                        Some(format!("CREATE PUBLICATION \"{}\" FOR ALL TABLES;", pub_name.replace('"', "\"\""))),
                    ));
                }
            }
            Err(e) => checks.push(DoctorCheck::fail(
                "source.pg.publication",
                format!("failed to inspect publication '{pub_name}': {}", scrub(e.to_string())),
                None,
            )),
        }
    }

    if let Some(slot) = slot_name {
        let esc = slot.replace('\'', "''");
        match client.query_rows(&format!("SELECT active FROM pg_replication_slots WHERE slot_name = '{esc}'")) {
            Ok(r) => {
                if let Some(active) = cell_str(&r.rows, 0, 0) {
                    if active == "t" {
                        checks.push(DoctorCheck::warn(
                            "source.pg.slot",
                            format!("replication slot '{slot}' is currently active on another connection"),
                            None,
                        ));
                    } else {
                        checks.push(DoctorCheck::pass("source.pg.slot", format!("replication slot '{slot}' ready")));
                    }
                } else if create_slot {
                    checks.push(DoctorCheck::pass(
                        "source.pg.slot",
                        format!("slot '{slot}' will be auto-created (create_slot=true)"),
                    ));
                } else {
                    checks.push(DoctorCheck::fail(
                        "source.pg.slot",
                        format!("replication slot '{slot}' missing and create_slot=false"),
                        Some(format!("SELECT pg_create_logical_replication_slot('{esc}', 'pgoutput');")),
                    ));
                }
            }
            Err(e) => checks.push(DoctorCheck::fail(
                "source.pg.slot",
                format!("failed to inspect replication slot '{slot}': {}", scrub(e.to_string())),
                None,
            )),
        }
    }

    match client.query_rows(
        "SELECT n.nspname, c.relname, c.relreplident::text \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema')",
    ) {
        Ok(r) => {
            for row in &r.rows {
                let (Some(ns), Some(tbl), Some(ri)) = (row_str(row, 0), row_str(row, 1), row_str(row, 2)) else { continue };
                let tid = deltaring_connector::TableId::new(&ns, &tbl);
                if !spec.tables.matches(&tid) {
                    continue;
                }
                if ri == "n" {
                    checks.push(DoctorCheck::fail(
                        format!("source.pg.replica_identity.{ns}.{tbl}"),
                        "REPLICA IDENTITY is NOTHING (CDC updates/deletes will fail)",
                        Some(format!("ALTER TABLE \"{}\".\"{}\" REPLICA IDENTITY FULL;", ns.replace('"', "\"\""), tbl.replace('"', "\"\""))),
                    ));
                } else if ri == "d" && matches!(spec.sink, SinkConfig::Iceberg { .. }) {
                    checks.push(DoctorCheck::warn(
                        format!("source.pg.replica_identity.{ns}.{tbl}"),
                        "REPLICA IDENTITY is DEFAULT; Iceberg CDC needs FULL for full before-images",
                        Some(format!("ALTER TABLE \"{}\".\"{}\" REPLICA IDENTITY FULL;", ns.replace('"', "\"\""), tbl.replace('"', "\"\""))),
                    ));
                }
            }
        }
        Err(e) => checks.push(DoctorCheck::warn(
            "source.pg.replica_identity",
            format!("failed to query pg_class replica identity: {}", scrub(e.to_string())),
            None,
        )),
    }
}

#[cfg(feature = "postgres")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_pg_sink(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: &str,
    commit_mode: PgSinkCommitMode,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    startup_options: Option<&str>,
    flavor: PgFlavorSpec,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut cfg = crate::postgres::PgReplicationClientConfig::new(host, port, user, database);
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.startup_options = startup_options.map(str::to_string);
    cfg.flavor = flavor;
    cfg.tls = tls.cloned();
    let mut c = match crate::postgres::PgQueryClient::connect(&cfg) {
        Ok(c) => {
            checks.push(DoctorCheck::pass("sink.pg.connect", format!("connected to {host}:{port}/{database}")));
            c
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("sink.pg.connect", scrub(e.to_string()), None));
            return;
        }
    };
    if commit_mode == PgSinkCommitMode::Prepared2Pc {
        match c.query_rows("SHOW max_prepared_transactions") {
            Ok(r) => {
                let mpt: u64 = cell_str(&r.rows, 0, 0).and_then(|s| s.parse().ok()).unwrap_or(0);
                if mpt > 0 {
                    checks.push(DoctorCheck::pass("sink.pg.prepared_2pc", format!("max_prepared_transactions = {mpt}")));
                } else {
                    checks.push(DoctorCheck::fail(
                        "sink.pg.prepared_2pc",
                        "max_prepared_transactions is 0 (Prepared2Pc will fail)",
                        Some("ALTER SYSTEM SET max_prepared_transactions = 64; -- restart PostgreSQL".into()),
                    ));
                }
            }
            Err(e) => checks.push(DoctorCheck::fail(
                "sink.pg.prepared_2pc",
                format!("failed to query max_prepared_transactions: {}", scrub(e.to_string())),
                None,
            )),
        }
    }
    crate::postgres::doctor_cloud::check_pg_sink_cloud(&mut c, host, port, flavor, commit_mode, checks);
}

#[cfg(feature = "mysql")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_mysql_source(
    spec: &JobSpec,
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: Option<&str>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut cfg = crate::mysql::MysqlClientConfig::new(host, port, user, database.map(str::to_string));
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.tls = tls.cloned();
    let mut client = match crate::mysql::MysqlWireClient::connect(&cfg) {
        Ok(c) => {
            checks.push(DoctorCheck::pass("source.mysql.connect", format!("connected to {host}:{port}")));
            c
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("source.mysql.connect", scrub(e.to_string()), None));
            return;
        }
    };
    crate::mysql::doctor_cloud::check_mysql_source_cloud(spec, &mut client, checks);
    if !spec.read_mode.is_streaming() {
        return;
    }
    let has_img = client.server_capabilities().supports_binlog_row_image;
    let var_sql = if has_img {
        "SELECT @@log_bin, @@binlog_format, @@binlog_row_image"
    } else {
        "SELECT @@log_bin, @@binlog_format"
    };
    match client.query(var_sql) {
        Ok(r) => {
            let lb = cell_str(&r.rows, 0, 0).unwrap_or_default();
            let fmt = cell_str(&r.rows, 0, 1).unwrap_or_default();
            if lb == "1" || lb.eq_ignore_ascii_case("ON") {
                checks.push(DoctorCheck::pass("source.mysql.log_bin", "log_bin enabled"));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.mysql.log_bin",
                    format!("log_bin is '{lb}' (disabled)"),
                    Some("-- enable log_bin=ON in my.cnf and restart MySQL".into()),
                ));
            }
            if fmt.eq_ignore_ascii_case("ROW") {
                checks.push(DoctorCheck::pass("source.mysql.binlog_format", "binlog_format = ROW"));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.mysql.binlog_format",
                    format!("binlog_format is '{fmt}', expected 'ROW'"),
                    Some("SET GLOBAL binlog_format = 'ROW';".into()),
                ));
            }
            if has_img {
                let img = cell_str(&r.rows, 0, 2).unwrap_or_default();
                if img.eq_ignore_ascii_case("FULL") || img.eq_ignore_ascii_case("NOBLOB") {
                    checks.push(DoctorCheck::pass("source.mysql.binlog_row_image", format!("binlog_row_image = {img}")));
                } else {
                    checks.push(DoctorCheck::fail(
                        "source.mysql.binlog_row_image",
                        format!("binlog_row_image is '{img}', expected FULL or NOBLOB"),
                        Some("SET GLOBAL binlog_row_image = 'FULL';".into()),
                    ));
                }
            }
        }
        Err(e) => checks.push(DoctorCheck::fail(
            "source.mysql.binlog_vars",
            format!("failed to query MySQL binlog variables: {}", scrub(e.to_string())),
            None,
        )),
    }
    match client.query("SHOW GRANTS FOR CURRENT_USER()") {
        Ok(r) => {
            let grants: String = r.rows.iter().filter_map(|row| row_str(row, 0)).collect::<Vec<_>>().join(" | ");
            let upper = grants.to_ascii_uppercase();
            let ok = upper.contains("ALL PRIVILEGES")
                || (upper.contains("REPLICATION SLAVE") && upper.contains("REPLICATION CLIENT"));
            if ok {
                checks.push(DoctorCheck::pass("source.mysql.grants", "replication grants verified"));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.mysql.grants",
                    format!("user '{user}' missing REPLICATION SLAVE / REPLICATION CLIENT"),
                    Some(format!("GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%';")),
                ));
            }
        }
        Err(e) => checks.push(DoctorCheck::warn(
            "source.mysql.grants",
            format!("failed to query MySQL grants for '{user}': {}", scrub(e.to_string())),
            Some(format!("GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%';")),
        )),
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn row_str(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
    row.get(col)
        .and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok())
        .map(str::to_string)
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn cell_str(rows: &[Vec<Option<Vec<u8>>>], r: usize, c: usize) -> Option<String> {
    rows.get(r).and_then(|row| row_str(row, c))
}
