//! MySQL Cloud / Derivative & StarRocks / Doris FE Doctor Probes (`mysql::doctor_cloud`).
//!
//! Covers MySQL flavor diagnostics (`TiDB` CDC fast-fail, `PolarDB` `@@read_only`/`@@log_bin`,
//! `MariaDB` `@@global.gtid_current_pos`/`@@log_bin`, `OceanBase` fence/obbinlog hints, and
//! `binlog_format=ROW` / `binlog_row_image=FULL` checks), MySQL Sink write & `xa_2pc` readiness,
//! and StarRocks / Apache Doris live FE HTTP (`/api/bootstrap` -> `/api/health`) + FE MySQL
//! (`SELECT 1`) preflight checks with multi-FE failover reporting.

#![forbid(unsafe_code)]

use std::time::Duration;

use deltaring_connector::{
    DoctorCheck, JobSpec, MysqlSinkCommitMode, OlapSourceConfig, TlsConfigSpec,
};

use crate::auth_crypto::base64_encode;
use crate::auth_jwt::scrub_error_text;
use crate::http_sync::{parse_http_url, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
use crate::mysql::flavor::MysqlServerFlavor;
use crate::mysql::wire::{MysqlClientConfig, MysqlError, MysqlWireClient};
use crate::tcp_util::split_host_port;

const DEFAULT_OLAP_MYSQL_PORT: u16 = 9030;
const MAX_OLAP_DOCTOR_HTTP_BYTES: usize = 1024 * 1024;

pub fn check_mysql_source_cloud(spec: &JobSpec, client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    let (flavor, ver) = (client.server_flavor(), client.server_version().to_string());
    checks.push(DoctorCheck::pass("source.mysql.flavor", format!("detected flavor={} (version={ver})", flavor.as_str())));

    if !spec.read_mode.is_streaming() {
        if !flavor.supports_innodb_trx_table() {
            checks.push(DoctorCheck::pass("source.mysql.cloud.snapshot_fence", format!("{} snapshot/batch mode supported (non-InnoDB fence fallback active)", flavor.as_str())));
        }
        if flavor == MysqlServerFlavor::PolarDb {
            if let Ok(Some(ro)) = query_scalar(client, "SELECT @@read_only") {
                checks.push(DoctorCheck::pass("source.mysql.polardb_read_only", format!("PolarDB read_only={ro} (safe for snapshot/batch reads)")));
            }
        }
        return;
    }

    if !flavor.supports_native_binlog_cdc() {
        checks.push(DoctorCheck::fail(
            "source.mysql.tidb_cdc",
            format!("TiDB ({ver}) does not support native MySQL binlog CDC for read_mode '{}'; use full_snapshot/incremental_batch or TiCDC -> Kafka", spec.read_mode.as_str()),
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
    if let Ok(Some(ro)) = query_scalar(client, "SELECT @@read_only") {
        let chk = if is_mysql_bool_on(&ro) {
            DoctorCheck::warn(
                "source.mysql.polardb_read_only",
                "PolarDB endpoint has read_only=ON; verify binlog is served here or connect to the PolarDB primary endpoint for CDC",
                Some("-- Connect to the PolarDB primary endpoint or enable loose_polar_log_bin = ON in cluster parameters".into()),
            )
        } else {
            DoctorCheck::pass("source.mysql.polardb_read_only", format!("PolarDB read_only={ro}"))
        };
        checks.push(chk);
    }
    check_log_bin_enabled(client, "source.mysql.polardb_log_bin", "PolarDB", "-- Enable loose_polar_log_bin = ON in PolarDB console parameter template and restart cluster", checks);
}

fn check_mariadb_source(client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    check_log_bin_enabled(client, "source.mysql.mariadb_log_bin", "MariaDB", "-- Add log_bin=mariadb-bin and server_id=1 under [mariadb] in my.cnf and restart MariaDB", checks);
    let gtid_chk = match query_scalar(client, "SELECT @@global.gtid_current_pos") {
        Ok(Some(pos)) if !pos.is_empty() => DoctorCheck::pass("source.mysql.mariadb_gtid", format!("MariaDB @@global.gtid_current_pos = '{pos}'")),
        Ok(_) => DoctorCheck::warn("source.mysql.mariadb_gtid", "MariaDB @@global.gtid_current_pos is empty (no GTID transactions recorded yet)", Some("-- Verify log_bin=ON, server_id > 0, and gtid_strict_mode=ON in my.cnf".into())),
        Err(e) => DoctorCheck::fail("source.mysql.mariadb_gtid", format!("failed to query MariaDB @@global.gtid_current_pos: {e}"), Some("-- Upgrade to MariaDB 10.2+ with log_bin enabled for GTID CDC".into())),
    };
    checks.push(gtid_chk);
}

fn check_log_bin_enabled(client: &mut MysqlWireClient, name: &str, label: &str, fix: &str, checks: &mut Vec<DoctorCheck>) {
    let chk = match query_scalar(client, "SELECT @@log_bin") {
        Ok(Some(lb)) if is_mysql_bool_on(&lb) => DoctorCheck::pass(name, format!("{label} binary logging enabled (log_bin=ON)")),
        Ok(lb) => DoctorCheck::fail(name, format!("{label} log_bin is '{}' (disabled); CDC requires binary logging", lb.unwrap_or_else(|| "OFF".into())), Some(fix.into())),
        Err(e) => DoctorCheck::fail(name, format!("failed to query {label} @@log_bin: {e}"), Some(fix.into())),
    };
    checks.push(chk);
}

fn check_binlog_format_and_image(client: &mut MysqlWireClient, checks: &mut Vec<DoctorCheck>) {
    let (fmt, img) = if client.server_capabilities().supports_binlog_row_image {
        match client.query("SELECT @@binlog_format, @@binlog_row_image") {
            Ok(qr) => (cell_str(&qr.rows, 0, 0), cell_str(&qr.rows, 0, 1)),
            Err(_) => (query_scalar(client, "SELECT @@binlog_format").ok().flatten(), query_scalar(client, "SELECT @@binlog_row_image").ok().flatten()),
        }
    } else {
        (query_scalar(client, "SELECT @@binlog_format").ok().flatten(), None)
    };
    if let Some(f) = fmt {
        checks.push(if f.eq_ignore_ascii_case("ROW") {
            DoctorCheck::pass("source.mysql.cloud.binlog_format", "binlog_format = ROW")
        } else {
            DoctorCheck::fail("source.mysql.cloud.binlog_format", format!("binlog_format is '{f}', expected 'ROW'"), Some("SET GLOBAL binlog_format = 'ROW';".into()))
        });
    }
    if let Some(i) = img {
        checks.push(if i.eq_ignore_ascii_case("FULL") {
            DoctorCheck::pass("source.mysql.cloud.binlog_row_image", "binlog_row_image = FULL")
        } else if i.eq_ignore_ascii_case("NOBLOB") {
            DoctorCheck::warn("source.mysql.cloud.binlog_row_image", "binlog_row_image = NOBLOB (unchanged BLOB/TEXT columns omitted; FULL recommended)", Some("SET GLOBAL binlog_row_image = 'FULL';".into()))
        } else {
            DoctorCheck::fail("source.mysql.cloud.binlog_row_image", format!("binlog_row_image is '{i}', expected 'FULL'"), Some("SET GLOBAL binlog_row_image = 'FULL';".into()))
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub fn check_mysql_sink_cloud(
    host: &str, port: u16, user: &str, password: Option<&str>, database: Option<&str>,
    commit_mode: MysqlSinkCommitMode, connect_timeout_ms: u64, io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String,
) {
    let mut client = match connect_mysql(host, port, user, password, database, connect_timeout_ms, io_timeout_ms, tls) {
        Ok(c) => { checks.push(DoctorCheck::pass("sink.mysql.connect", format!("connected to {host}:{port}"))); c }
        Err(e) => { checks.push(DoctorCheck::fail("sink.mysql.connect", scrub(e.to_string()), None)); return; }
    };
    let (flavor, ver) = (client.server_flavor(), client.server_version().to_string());
    checks.push(DoctorCheck::pass("sink.mysql.flavor", format!("detected flavor={} (version={ver})", flavor.as_str())));

    if let Ok(Some(ro)) = query_scalar(&mut client, "SELECT @@read_only") {
        checks.push(if is_mysql_bool_on(&ro) {
            DoctorCheck::fail("sink.mysql.read_only", "sink endpoint has read_only=ON (writes will be rejected)", Some("-- Connect to a writable primary MySQL endpoint or run: SET GLOBAL read_only = OFF;".into()))
        } else {
            DoctorCheck::pass("sink.mysql.read_only", format!("sink endpoint writable (read_only={ro})"))
        });
    }
    if let Ok(Some(sro)) = query_scalar(&mut client, "SELECT @@super_read_only") {
        if is_mysql_bool_on(&sro) {
            checks.push(DoctorCheck::fail("sink.mysql.super_read_only", "sink endpoint has super_read_only=ON (writes will be rejected)", Some("SET GLOBAL super_read_only = OFF;".into())));
        }
    }

    let caps = client.server_capabilities();
    match commit_mode {
        MysqlSinkCommitMode::Xa2Pc if !caps.supports_persistent_xa => checks.push(DoctorCheck::fail(
            "sink.mysql.xa_2pc",
            caps.xa_unsupported_reason(),
            Some("# Set `commit_mode: single_txn_ledger` under `sink:` in job YAML".into()),
        )),
        MysqlSinkCommitMode::Xa2Pc => match client.query("XA RECOVER") {
            Ok(qr) => checks.push(DoctorCheck::pass("sink.mysql.xa_2pc", format!("XA 2PC ready on {} (XA RECOVER verified, {} prepared xid(s))", flavor.as_str(), qr.rows.len()))),
            Err(e) => checks.push(DoctorCheck::fail("sink.mysql.xa_2pc", format!("XA RECOVER failed on {}: {}", flavor.as_str(), scrub(e.to_string())), Some(format!("GRANT XA_RECOVER_ADMIN ON *.* TO '{user}'@'%'; -- or set commit_mode: single_txn_ledger")))),
        },
        MysqlSinkCommitMode::SingleTxnLedger => checks.push(DoctorCheck::pass("sink.mysql.commit_mode", format!("commit_mode = single_txn_ledger compatible with {}", flavor.as_str()))),
    }
}

pub fn check_olap_source_fe(
    kind: &str, cfg: &OlapSourceConfig, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String,
) {
    let mut addrs = split_unique_addrs(&cfg.fe_mysql_addr);
    for extra in &cfg.failover_fe_mysql_addrs {
        for a in split_unique_addrs(extra) {
            if !addrs.contains(&a) { addrs.push(a); }
        }
    }
    probe_olap_fe_mysql_endpoints(
        "source", kind, &addrs, &cfg.user, cfg.password.as_ref().map(|p| p.as_str()),
        &cfg.database, cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref(), checks, scrub,
    );
}

#[allow(clippy::too_many_arguments)]
pub fn check_olap_sink_fe(
    kind: &str, fe_http_addr: &str, fe_mysql_port: Option<u16>, user: &str, password: Option<&str>,
    database: &str, connect_timeout_ms: u64, io_timeout_ms: u64, tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String,
) {
    let http_addrs = split_unique_addrs(fe_http_addr);
    if http_addrs.is_empty() {
        checks.push(DoctorCheck::fail(format!("sink.{kind}.fe_http"), format!("{kind} fe_http_addr is empty"), None));
        return;
    }
    let http = match SyncHttpClient::new(HttpClientConfig {
        connect_timeout: Duration::from_millis(connect_timeout_ms.max(100)),
        io_timeout: Duration::from_millis(io_timeout_ms.max(100)),
        max_response_bytes: MAX_OLAP_DOCTOR_HTTP_BYTES, max_redirects: 4, tls: tls.cloned(),
    }) {
        Ok(c) => c,
        Err(e) => { checks.push(DoctorCheck::fail(format!("sink.{kind}.fe_http"), scrub(e.to_string()), None)); return; }
    };
    let auth = HttpAuth::Basic { user: user.to_string(), password: password.unwrap_or("").to_string() };
    let (mut healthy, mut failed) = (Vec::new(), Vec::new());
    for raw in &http_addrs {
        let (safe_base, _, secrets) = sanitize_endpoint(raw, true);
        match probe_single_fe_http(&http, &safe_base, &auth, user) {
            Ok(path) => healthy.push(format!("{safe_base}{path}")),
            Err(err) => failed.push(format!("{safe_base}: {}", scrub_endpoint_err(err, &secrets, scrub))),
        }
    }
    record_fe_probe_checks(
        &format!("sink.{kind}.fe_http"), "FE HTTP", http_addrs.len(), &healthy, &failed,
        format!("-- Verify {kind} FE HTTP port (default 8030), credentials for '{user}', and TLS config"), checks,
    );

    if let Some(mysql_port) = fe_mysql_port {
        let mut mysql_addrs = Vec::new();
        for raw in &http_addrs {
            let (safe_base, _, _) = sanitize_endpoint(raw, true);
            if let Ok(parsed) = parse_http_url(&safe_base) {
                let target = format!("{}:{mysql_port}", parsed.host);
                if !mysql_addrs.contains(&target) { mysql_addrs.push(target); }
            }
        }
        probe_olap_fe_mysql_endpoints(
            "sink", kind, &mysql_addrs, user, password, database,
            connect_timeout_ms, io_timeout_ms, tls, checks, scrub,
        );
    }
}

fn probe_single_fe_http(http: &SyncHttpClient, base: &str, auth: &HttpAuth, user: &str) -> Result<&'static str, String> {
    for (idx, path) in ["/api/bootstrap", "/api/health"].iter().enumerate() {
        let resp = http.send(HttpMethod::Get, &format!("{base}{path}"), auth, &[], b"").map_err(|e| e.to_string())?;
        if matches!(resp.status, 401 | 403) { return Err(format!("HTTP {} auth rejected for user '{user}'", resp.status)); }
        if matches!(resp.status, 404 | 405) && idx == 0 { continue; }
        if resp.status != 200 { return Err(format!("HTTP {} from {path}: {}", resp.status, resp.body_lossy())); }
        check_olap_http_json_status(&resp.body)?;
        return Ok(path);
    }
    Err("FE HTTP health probe returned 404/405 on both /api/bootstrap and /api/health".into())
}

fn check_olap_http_json_status(body: &[u8]) -> Result<(), String> {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(body) else { return Ok(()); };
    for key in ["status", "Status"] {
        if let Some(s) = map.get(key).and_then(serde_json::Value::as_str) {
            if s.eq_ignore_ascii_case("failed") || s.eq_ignore_ascii_case("fail") || s.eq_ignore_ascii_case("error") {
                let msg = map.get("msg").or_else(|| map.get("Message")).and_then(serde_json::Value::as_str).unwrap_or(s);
                return Err(format!("FE reported unhealthy status ({msg})"));
            }
        }
    }
    if let Some(code) = map.get("code").and_then(serde_json::Value::as_i64) {
        if code != 0 {
            let msg = map.get("msg").and_then(serde_json::Value::as_str).unwrap_or("non-zero code");
            return Err(format!("FE returned error code {code}: {msg}"));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn probe_olap_fe_mysql_endpoints(
    side: &str, kind: &str, addrs: &[String], user: &str, password: Option<&str>, database: &str,
    connect_timeout_ms: u64, io_timeout_ms: u64, tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String,
) {
    let prefix = format!("{side}.{kind}.fe_mysql");
    if addrs.is_empty() {
        checks.push(DoctorCheck::fail(prefix, format!("no {kind} FE MySQL endpoints configured"), None));
        return;
    }
    let (mut healthy, mut failed) = (Vec::new(), Vec::new());
    for raw in addrs {
        let (safe_disp, host_port, secrets) = sanitize_endpoint(raw, false);
        match split_host_port(&host_port, DEFAULT_OLAP_MYSQL_PORT).map_err(|e| e.to_string()).and_then(|(h, p)| {
            connect_mysql(&h, p, user, password, Some(database), connect_timeout_ms, io_timeout_ms, tls)
                .and_then(|mut c| c.query("SELECT 1").map(|_| ())).map_err(|e| e.to_string())
        }) {
            Ok(()) => healthy.push(safe_disp),
            Err(e) => failed.push(format!("{safe_disp}: {}", scrub_endpoint_err(e, &secrets, scrub))),
        }
    }
    record_fe_probe_checks(
        &prefix, "FE MySQL (SELECT 1)", addrs.len(), &healthy, &failed,
        format!("-- Verify {kind} FE MySQL port (default 9030), user '{user}', and database '{database}'"), checks,
    );
}

fn record_fe_probe_checks(
    name: &str, label: &str, total: usize, healthy: &[String], failed: &[String],
    fix_hint: String, checks: &mut Vec<DoctorCheck>,
) {
    if healthy.is_empty() {
        checks.push(DoctorCheck::fail(name, format!("all {total} {label} endpoint(s) failed: {}", failed.join("; ")), Some(fix_hint)));
    } else {
        checks.push(DoctorCheck::pass(name, format!("verified {} healthy {label} endpoint(s): {}", healthy.len(), healthy.join(", "))));
        if !failed.is_empty() {
            checks.push(DoctorCheck::warn(format!("{name}_failover"), format!("{} {label} endpoint(s) unhealthy (failover active): {}", failed.len(), failed.join("; ")), None));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn connect_mysql(
    host: &str, port: u16, user: &str, password: Option<&str>, database: Option<&str>,
    connect_timeout_ms: u64, io_timeout_ms: u64, tls: Option<&TlsConfigSpec>,
) -> Result<MysqlWireClient, MysqlError> {
    let mut cfg = MysqlClientConfig::new(host, port, user, database.map(str::to_string));
    cfg.auth_credential = password.map(str::to_string);
    cfg.connect_timeout = Duration::from_millis(connect_timeout_ms.max(100));
    cfg.io_timeout = Duration::from_millis(io_timeout_ms.max(100));
    cfg.tls = tls.cloned();
    MysqlWireClient::connect(&cfg)
}

fn split_unique_addrs(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let t = part.trim();
        if !t.is_empty() && !out.iter().any(|x| x == t) { out.push(t.to_string()); }
    }
    out
}

fn sanitize_endpoint(raw: &str, default_http_scheme: bool) -> (String, String, Vec<String>) {
    let t = raw.trim();
    let (no_frag, frag) = t.split_once('#').map_or((t, None), |(a, b)| (a, Some(b)));
    let (no_query, query) = no_frag.split_once('?').map_or((no_frag, None), |(a, b)| (a, Some(b)));
    let (sch_prefix, after_sch) = match no_query.split_once("://") {
        Some((sch, rest)) => (format!("{sch}://"), rest),
        None if default_http_scheme => ("http://".to_string(), no_query),
        None => (String::new(), no_query),
    };
    let (raw_auth, path) = after_sch.find('/').map_or((after_sch, ""), |i| (&after_sch[..i], &after_sch[i..]));
    let (userinfo, hostport) = raw_auth.rsplit_once('@').map_or((None, raw_auth), |(u, hp)| (Some(u), hp));
    let mut secrets = Vec::new();
    if userinfo.is_some() || query.is_some() || frag.is_some() { secrets.push(t.to_string()); }
    if let Some(u) = userinfo.filter(|u| !u.is_empty()) {
        secrets.extend([format!("{u}@"), u.to_string(), base64_encode(u.as_bytes())]);
        if let Some((_, pw)) = u.split_once(':').filter(|(_, pw)| !pw.is_empty()) { secrets.push(pw.to_string()); }
    }
    if let Some(q) = query.filter(|q| !q.is_empty()) {
        secrets.extend([format!("?{q}"), q.to_string()]);
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=').filter(|(_, v)| !v.is_empty()) {
                secrets.push(pair.to_string());
                let kl = k.to_ascii_lowercase();
                if v.len() >= 4 || ["token", "key", "secret", "pass", "auth", "pwd"].iter().any(|w| kl.contains(w)) {
                    secrets.push(v.to_string());
                }
            }
        }
    }
    if let Some(f) = frag.filter(|f| !f.is_empty()) {
        secrets.push(format!("#{f}"));
        if f.len() >= 4 { secrets.push(f.to_string()); }
    }
    let safe_hp = if hostport.is_empty() { "<invalid-endpoint>" } else { hostport };
    let display = if default_http_scheme {
        let clean = format!("{sch_prefix}{safe_hp}{}", path.trim_end_matches('/'));
        match parse_http_url(&clean) {
            Ok(p) => format!("{}://{}{}", p.scheme.as_str(), p.host_header, p.path_and_query.trim_end_matches('/')),
            Err(_) => clean,
        }
    } else {
        format!("{sch_prefix}{safe_hp}")
    };
    (display, hostport.to_string(), secrets)
}

fn scrub_endpoint_err(err: String, secrets: &[String], scrub: &dyn Fn(String) -> String) -> String {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    scrub(scrub_error_text(err, &refs))
}

fn query_scalar(client: &mut MysqlWireClient, sql: &str) -> Result<Option<String>, MysqlError> {
    Ok(cell_str(&client.query(sql)?.rows, 0, 0).map(|s| s.trim().to_string()))
}

fn cell_str(rows: &[Vec<Option<Vec<u8>>>], r: usize, c: usize) -> Option<String> {
    rows.get(r).and_then(|row| row.get(c)).and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok()).map(str::to_string)
}

fn is_mysql_bool_on(val: &str) -> bool {
    let t = val.trim();
    t == "1" || t.eq_ignore_ascii_case("ON") || t.eq_ignore_ascii_case("TRUE")
}
