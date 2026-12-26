//! MySQL Cloud / Derivative Doctor Probes (`mysql::doctor_cloud`).
//!
//! Covers MySQL flavor diagnostics (`TiDB` CDC fast-fail, `PolarDB` `@@read_only`/`@@log_bin`,
//! `MariaDB` `@@global.gtid_current_pos`/`@@log_bin`, `OceanBase` fence/obbinlog hints, and
//! `binlog_format=ROW` / `binlog_row_image=FULL` checks) and MySQL Sink write & `xa_2pc` readiness.
//! StarRocks / Doris FE probes live in [`crate::olap::doctor`] and are re-exported here when
//! `feature = "olap"` is enabled for API compatibility.

#![forbid(unsafe_code)]

use std::time::Duration;

use deltaring_connector::{DoctorCheck, JobSpec, MysqlSinkCommitMode, TlsConfigSpec};

use crate::mysql::flavor::MysqlServerFlavor;
use crate::mysql::wire::{MysqlClientConfig, MysqlError, MysqlWireClient};

#[cfg(feature = "olap")]
pub use crate::olap::doctor::check_olap_source_fe;

#[cfg(feature = "olap")]
#[allow(clippy::too_many_arguments)]
pub fn check_olap_sink_fe(
    kind: &str,
    fe_http_addr: &str,
    fe_mysql_port: Option<u16>,
    user: &str,
    password: Option<&str>,
    database: &str,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    crate::olap::doctor::check_olap_sink_fe(
        kind,
        fe_http_addr,
        &[],
        fe_mysql_port,
        &[],
        user,
        password,
        database,
        connect_timeout_ms,
        io_timeout_ms,
        tls,
        checks,
        scrub,
    );
}

pub fn check_mysql_source_cloud(spec: &JobSpec, client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    let (flavor, ver) = (client.server_flavor(), client.server_version().to_string());
    checks.push(DoctorCheck::pass("source.mysql.flavor", format!("detected flavor={} (version={ver})", flavor.as_str())));

    if !spec.read_mode.is_streaming() {
        if !flavor.supports_innodb_trx_table() {
            checks.push(DoctorCheck::pass(
                "source.mysql.cloud.snapshot_fence",
                format!("{} snapshot/batch mode supported (non-InnoDB fence fallback active)", flavor.as_str()),
            ));
        }
        if flavor == MysqlServerFlavor::PolarDb {
            match query_scalar(client, "SELECT @@read_only") {
                Ok(Some(ro)) => checks.push(DoctorCheck::pass(
                    "source.mysql.polardb_read_only",
                    format!("PolarDB read_only={ro} (safe for snapshot/batch reads)"),
                )),
                Ok(None) => checks.push(DoctorCheck::warn(
                    "source.mysql.polardb_read_only",
                    "PolarDB @@read_only returned empty result",
                    None,
                )),
                Err(e) => checks.push(DoctorCheck::warn(
                    "source.mysql.polardb_read_only",
                    format!("failed to query PolarDB @@read_only: {e}"),
                    None,
                )),
            }
        }
        return;
    }

    if !flavor.supports_native_binlog_cdc() {
        checks.push(DoctorCheck::fail(
            "source.mysql.tidb_cdc",
            format!(
                "TiDB ({ver}) does not support native MySQL binlog CDC for read_mode '{}'; use full_snapshot/incremental_batch or TiCDC -> Kafka",
                spec.read_mode.as_str()
            ),
            Some("# Set `read_mode: incremental_batch` (or `full_snapshot`), or stream TiDB via TiCDC -> Kafka (`source.kind: kafka`)".into()),
        ));
        return;
    }

    match flavor {
        MysqlServerFlavor::PolarDb => check_polardb_source(client, checks),
        MysqlServerFlavor::MariaDb => check_mariadb_source(client, checks),
        MysqlServerFlavor::OceanBase => checks.push(DoctorCheck::warn(
            "source.mysql.oceanbase_cdc",
            "OceanBase omits information_schema.innodb_trx (fence skips drain); ensure OceanBase Binlog Service (obbinlog) is enabled for native CDC",
            Some("-- Enable OceanBase Binlog Service (obbinlog) or use `read_mode: incremental_batch`".into()),
        )),
        MysqlServerFlavor::Mysql8 | MysqlServerFlavor::TiDb => {}
    }
    check_binlog_format_and_image(client, checks);
}

fn check_polardb_source(client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    let ro_chk = match query_scalar(client, "SELECT @@read_only") {
        Ok(Some(ro)) if is_mysql_bool_on(&ro) => DoctorCheck::warn(
            "source.mysql.polardb_read_only",
            "PolarDB endpoint has read_only=ON; verify binlog is served here or connect to the PolarDB primary endpoint for CDC",
            Some("-- Connect to the PolarDB primary endpoint or enable loose_polar_log_bin = ON in cluster parameters".into()),
        ),
        Ok(Some(ro)) => DoctorCheck::pass("source.mysql.polardb_read_only", format!("PolarDB read_only={ro}")),
        Ok(None) => DoctorCheck::warn("source.mysql.polardb_read_only", "PolarDB @@read_only returned empty result", None),
        Err(e) => DoctorCheck::warn("source.mysql.polardb_read_only", format!("failed to query PolarDB @@read_only: {e}"), None),
    };
    checks.push(ro_chk);
    check_log_bin_enabled(
        client,
        "source.mysql.polardb_log_bin",
        "PolarDB",
        "-- Enable loose_polar_log_bin = ON in PolarDB console parameter template and restart cluster",
        checks,
    );
}

fn check_mariadb_source(client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    check_log_bin_enabled(
        client,
        "source.mysql.mariadb_log_bin",
        "MariaDB",
        "-- Add log_bin=mariadb-bin and server_id=1 under [mariadb] in my.cnf and restart MariaDB",
        checks,
    );
    let gtid_chk = match query_scalar(client, "SELECT @@global.gtid_current_pos") {
        Ok(Some(pos)) if !pos.is_empty() => DoctorCheck::pass(
            "source.mysql.mariadb_gtid",
            format!("MariaDB @@global.gtid_current_pos = '{pos}'"),
        ),
        Ok(_) => DoctorCheck::warn(
            "source.mysql.mariadb_gtid",
            "MariaDB @@global.gtid_current_pos is empty (no GTID transactions recorded yet)",
            Some("-- Verify log_bin=ON, server_id > 0, and gtid_strict_mode=ON in my.cnf".into()),
        ),
        Err(e) => DoctorCheck::fail(
            "source.mysql.mariadb_gtid",
            format!("failed to query MariaDB @@global.gtid_current_pos: {e}"),
            Some("-- Upgrade to MariaDB 10.2+ with log_bin enabled for GTID CDC".into()),
        ),
    };
    checks.push(gtid_chk);
}

fn check_log_bin_enabled(client: &mut MysqlWireClient, name: &str, label: &str, fix: &str, checks: &mut Vec<DoctorCheck>) {
    let chk = match query_scalar(client, "SELECT @@log_bin") {
        Ok(Some(lb)) if is_mysql_bool_on(&lb) => DoctorCheck::pass(name, format!("{label} binary logging enabled (log_bin=ON)")),
        Ok(lb) => DoctorCheck::fail(
            name,
            format!("{label} log_bin is '{}' (disabled); CDC requires binary logging", lb.unwrap_or_else(|| "OFF".into())),
            Some(fix.into()),
        ),
        Err(e) => DoctorCheck::fail(name, format!("failed to query {label} @@log_bin: {e}"), Some(fix.into())),
    };
    checks.push(chk);
}

fn check_binlog_format_and_image(client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    let supports_img = client.server_capabilities().supports_binlog_row_image;
    let (fmt_res, img_res) = if supports_img {
        match client.query("SELECT @@binlog_format, @@binlog_row_image") {
            Ok(qr) => (Ok(cell_str(&qr.rows, 0, 0)), Ok(cell_str(&qr.rows, 0, 1))),
            Err(_) => (
                query_scalar(client, "SELECT @@binlog_format"),
                query_scalar(client, "SELECT @@binlog_row_image"),
            ),
        }
    } else {
        (query_scalar(client, "SELECT @@binlog_format"), Ok(None))
    };
    match fmt_res {
        Ok(Some(f)) if f.eq_ignore_ascii_case("ROW") => {
            checks.push(DoctorCheck::pass("source.mysql.cloud.binlog_format", "binlog_format = ROW"));
        }
        Ok(Some(f)) => checks.push(DoctorCheck::fail(
            "source.mysql.cloud.binlog_format",
            format!("binlog_format is '{f}', expected 'ROW'"),
            Some("SET GLOBAL binlog_format = 'ROW';".into()),
        )),
        Ok(None) => checks.push(DoctorCheck::warn(
            "source.mysql.cloud.binlog_format",
            "failed to read @@binlog_format (empty result)",
            Some("SET GLOBAL binlog_format = 'ROW';".into()),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            "source.mysql.cloud.binlog_format",
            format!("failed to query @@binlog_format: {e}"),
            Some("SET GLOBAL binlog_format = 'ROW';".into()),
        )),
    }
    if supports_img {
        match img_res {
            Ok(Some(i)) if i.eq_ignore_ascii_case("FULL") => {
                checks.push(DoctorCheck::pass("source.mysql.cloud.binlog_row_image", "binlog_row_image = FULL"));
            }
            Ok(Some(i)) if i.eq_ignore_ascii_case("NOBLOB") => checks.push(DoctorCheck::warn(
                "source.mysql.cloud.binlog_row_image",
                "binlog_row_image = NOBLOB (unchanged BLOB/TEXT columns omitted; FULL recommended)",
                Some("SET GLOBAL binlog_row_image = 'FULL';".into()),
            )),
            Ok(Some(i)) => checks.push(DoctorCheck::fail(
                "source.mysql.cloud.binlog_row_image",
                format!("binlog_row_image is '{i}', expected 'FULL'"),
                Some("SET GLOBAL binlog_row_image = 'FULL';".into()),
            )),
            Ok(None) => checks.push(DoctorCheck::warn(
                "source.mysql.cloud.binlog_row_image",
                "failed to read @@binlog_row_image (empty result)",
                Some("SET GLOBAL binlog_row_image = 'FULL';".into()),
            )),
            Err(e) => checks.push(DoctorCheck::warn(
                "source.mysql.cloud.binlog_row_image",
                format!("failed to query @@binlog_row_image: {e}"),
                Some("SET GLOBAL binlog_row_image = 'FULL';".into()),
            )),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn check_mysql_sink_cloud(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: Option<&str>,
    commit_mode: MysqlSinkCommitMode,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut client = match connect_mysql(host, port, user, password, database, connect_timeout_ms, io_timeout_ms, tls) {
        Ok(c) => {
            checks.push(DoctorCheck::pass("sink.mysql.connect", format!("connected to {host}:{port}")));
            c
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("sink.mysql.connect", scrub(e.to_string()), None));
            return;
        }
    };
    let (flavor, ver) = (client.server_flavor(), client.server_version().to_string());
    checks.push(DoctorCheck::pass("sink.mysql.flavor", format!("detected flavor={} (version={ver})", flavor.as_str())));

    match query_scalar(&mut client, "SELECT @@read_only") {
        Ok(Some(ro)) if is_mysql_bool_on(&ro) => checks.push(DoctorCheck::fail(
            "sink.mysql.read_only",
            "sink endpoint has read_only=ON (writes will be rejected)",
            Some("-- Connect to a writable primary MySQL endpoint or run: SET GLOBAL read_only = OFF;".into()),
        )),
        Ok(Some(ro)) => checks.push(DoctorCheck::pass("sink.mysql.read_only", format!("sink endpoint writable (read_only={ro})"))),
        Ok(None) => checks.push(DoctorCheck::warn("sink.mysql.read_only", "MySQL @@read_only returned empty result", None)),
        Err(e) => checks.push(DoctorCheck::warn("sink.mysql.read_only", format!("failed to query @@read_only: {}", scrub(e.to_string())), None)),
    }
    match query_scalar(&mut client, "SELECT @@super_read_only") {
        Ok(Some(sro)) if is_mysql_bool_on(&sro) => checks.push(DoctorCheck::fail(
            "sink.mysql.super_read_only",
            "sink endpoint has super_read_only=ON (writes will be rejected)",
            Some("SET GLOBAL super_read_only = OFF;".into()),
        )),
        Ok(_) | Err(MysqlError::Server { code: 1193, .. }) => {}
        Err(e) => checks.push(DoctorCheck::warn(
            "sink.mysql.super_read_only",
            format!("failed to query @@super_read_only: {}", scrub(e.to_string())),
            None,
        )),
    }

    let caps = client.server_capabilities();
    match commit_mode {
        MysqlSinkCommitMode::Xa2Pc if !caps.supports_persistent_xa => checks.push(DoctorCheck::fail(
            "sink.mysql.xa_2pc",
            caps.xa_unsupported_reason(),
            Some("# Set `commit_mode: single_txn_ledger` under `sink:` in job YAML".into()),
        )),
        MysqlSinkCommitMode::Xa2Pc => match client.query("XA RECOVER") {
            Ok(qr) => checks.push(DoctorCheck::pass(
                "sink.mysql.xa_2pc",
                format!("XA 2PC ready on {} (XA RECOVER verified, {} prepared xid(s))", flavor.as_str(), qr.rows.len()),
            )),
            Err(e) => checks.push(DoctorCheck::fail(
                "sink.mysql.xa_2pc",
                format!("XA RECOVER failed on {}: {}", flavor.as_str(), scrub(e.to_string())),
                Some(format!("GRANT XA_RECOVER_ADMIN ON *.* TO '{user}'@'%'; -- or set commit_mode: single_txn_ledger")),
            )),
        },
        MysqlSinkCommitMode::SingleTxnLedger => checks.push(DoctorCheck::pass(
            "sink.mysql.commit_mode",
            format!("commit_mode = single_txn_ledger compatible with {}", flavor.as_str()),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn connect_mysql(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: Option<&str>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
) -> Result<MysqlWireClient, MysqlError> {
    let mut cfg = MysqlClientConfig::new(host, port, user, database.map(str::to_string));
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.tls = tls.cloned();
    MysqlWireClient::connect(&cfg)
}

fn query_scalar(client: &mut MysqlWireClient, sql: &str) -> Result<Option<String>, MysqlError> {
    Ok(cell_str(&client.query(sql)?.rows, 0, 0).map(|s| s.trim().to_string()))
}

fn cell_str(rows: &[Vec<Option<Vec<u8>>>], r: usize, c: usize) -> Option<String> {
    rows.get(r)
        .and_then(|row| row.get(c))
        .and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok())
        .map(str::to_string)
}

fn is_mysql_bool_on(val: &str) -> bool {
    let t = val.trim();
    t == "1" || t.eq_ignore_ascii_case("ON") || t.eq_ignore_ascii_case("TRUE")
}
