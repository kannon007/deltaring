//! Live Database Endpoint Checks (PG / MySQL) for `deltaring doctor` (`B6.2`).

#[cfg(any(feature = "postgres", feature = "mysql"))]
use std::time::Duration;

#[cfg(feature = "postgres")]
use deltaring_connector::{PgFlavorSpec, PgSinkCommitMode, SinkConfig};
#[cfg(any(feature = "postgres", feature = "mysql"))]
use deltaring_connector::TlsConfigSpec;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "olap"))]
use deltaring_connector::{DoctorCheck, JobSpec};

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

    if let Ok(r) = client.query_rows("SHOW wal_level") {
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

    crate::postgres::doctor_cloud::check_pg_replication_priv(&mut client, user, flavor, checks);

    if let Some(pub_name) = publication {
        let esc = pub_name.replace('\'', "''");
        if let Ok(r) = client.query_rows(&format!("SELECT COUNT(*) FROM pg_publication WHERE pubname = '{esc}'")) {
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
    }

    if let Some(slot) = slot_name {
        let esc = slot.replace('\'', "''");
        if let Ok(r) = client.query_rows(&format!("SELECT active FROM pg_replication_slots WHERE slot_name = '{esc}'")) {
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
                checks.push(DoctorCheck::pass("source.pg.slot", format!("slot '{slot}' will be auto-created (create_slot=true)")));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.pg.slot",
                    format!("replication slot '{slot}' missing and create_slot=false"),
                    Some(format!("SELECT pg_create_logical_replication_slot('{esc}', 'pgoutput');")),
                ));
            }
        }
    }

    if let Ok(r) = client.query_rows(
        "SELECT n.nspname, c.relname, c.relreplident::text \
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema')",
    ) {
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
) {
    let mut cfg = crate::postgres::PgReplicationClientConfig::new(host, port, user, database);
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.startup_options = startup_options.map(str::to_string);
    cfg.flavor = flavor;
    cfg.tls = tls.cloned();
    if let Ok(mut c) = crate::postgres::PgQueryClient::connect(&cfg) {
        if commit_mode == PgSinkCommitMode::Prepared2Pc {
            if let Ok(r) = c.query_rows("SHOW max_prepared_transactions") {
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
        }
        crate::postgres::doctor_cloud::check_pg_sink_cloud(&mut c, host, port, flavor, commit_mode, checks);
    }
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
    if let Ok(r) = client.query("SELECT @@log_bin, @@binlog_format, @@binlog_row_image") {
        let lb = cell_str(&r.rows, 0, 0).unwrap_or_default();
        let fmt = cell_str(&r.rows, 0, 1).unwrap_or_default();
        let img = cell_str(&r.rows, 0, 2).unwrap_or_default();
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
    if let Ok(r) = client.query("SHOW GRANTS FOR CURRENT_USER()") {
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

#[cfg(feature = "olap")]
fn sanitize_http_endpoint(raw: &str) -> String {
    match crate::http_sync::parse_http_url(raw) {
        Ok(p) => {
            let host_clean = p.host_header.rsplit_once('@').map_or(p.host_header.as_str(), |(_, h)| h);
            let path_only = p.path_and_query.split_once('?').map_or(p.path_and_query.as_str(), |(path, _)| path);
            format!("{}://{}{}", p.scheme.as_str(), host_clean, path_only.trim_end_matches('/'))
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

#[cfg(feature = "olap")]
fn scrub_endpoint_secrets(msg: String, endpoints: &[String], scrub: &dyn Fn(String) -> String) -> String {
    let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
    crate::doctor_m3::scrub_url_secrets(msg, &refs, scrub)
}

#[cfg(feature = "olap")]
pub(crate) fn check_clickhouse_sink(
    cfg: &deltaring_connector::ClickHouseSinkConfig,
    tables: &[deltaring_connector::TableSpec],
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut client = match crate::factory_m2::build_clickhouse_client(
        &cfg.endpoints,
        &cfg.database,
        &cfg.user,
        cfg.password.as_ref(),
        cfg.connect_timeout_ms,
        cfg.io_timeout_ms,
        cfg.tls.as_ref(),
    ) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.clickhouse.connect",
                scrub_endpoint_secrets(e.to_string(), &cfg.endpoints, scrub),
                None,
            ));
            return;
        }
    };
    match client.execute("SELECT 1") {
        Ok(_) => {
            let safe_ep = sanitize_http_endpoint(client.active_endpoint());
            checks.push(DoctorCheck::pass(
                "sink.clickhouse.connect",
                scrub_endpoint_secrets(
                    format!("connected to ClickHouse at {safe_ep} (db={})", cfg.database),
                    &cfg.endpoints,
                    scrub,
                ),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.clickhouse.connect",
                scrub_endpoint_secrets(e.to_string(), &cfg.endpoints, scrub),
                None,
            ));
            return;
        }
    }
    let scrub_ep = |s: String| scrub_endpoint_secrets(s, &cfg.endpoints, scrub);
    let server_caps = crate::clickhouse::compat::check_clickhouse_doctor_version(
        &mut client, cfg.engine, cfg.require_exact_once, checks, &scrub_ep,
    );
    if !server_caps.supports_non_replicated_dedup_window {
        return;
    }
    if cfg.non_replicated_deduplication_window == 0 {
        checks.push(DoctorCheck::warn(
            "sink.clickhouse.dedup_window_config",
            "sink.non_replicated_deduplication_window is 0; insert_deduplication_token replay suppression disabled on non-replicated MergeTree",
            Some("Set non_replicated_deduplication_window: 1000 in sink config".into()),
        ));
    }
    let target_names: Vec<String> = if !tables.is_empty() {
        tables.iter().map(|t| spec.sink.target_table_for(&t.id).name).collect()
    } else if let Some(ref tn) = cfg.table_name {
        vec![tn.clone()]
    } else {
        Vec::new()
    };
    for tbl in target_names {
        if let Ok(Some((engine, win))) = crate::clickhouse::query_clickhouse_dedup_window(&mut client, &cfg.database, &tbl) {
            if win == 0 {
                checks.push(DoctorCheck::warn(
                    format!("sink.clickhouse.dedup_window.{}.{tbl}", cfg.database),
                    format!(
                        "existing non-replicated {engine} table '{}.{tbl}' has non_replicated_deduplication_window = 0; duplicate epoch token replay will not be deduplicated",
                        cfg.database
                    ),
                    Some(format!(
                        "ALTER TABLE `{}`.`{tbl}` MODIFY SETTING non_replicated_deduplication_window = 1000;",
                        cfg.database
                    )),
                ));
            } else {
                checks.push(DoctorCheck::pass(
                    format!("sink.clickhouse.dedup_window.{}.{tbl}", cfg.database),
                    format!("table '{}.{tbl}' ({engine}) non_replicated_deduplication_window = {win}", cfg.database),
                ));
            }
        }
    }
}
