//! StarRocks & Apache Doris Live FE HTTP & FE MySQL Preflight Probes (`olap::doctor`).

#![forbid(unsafe_code)]

use std::time::Duration;

#[cfg(feature = "mysql")]
use deltaring_connector::OlapSourceConfig;
use deltaring_connector::{DoctorCheck, TlsConfigSpec};

use crate::auth_crypto::base64_encode;
use crate::auth_jwt::{sanitize_http_error_snippet, scrub_error_text};
use crate::http_sync::{parse_http_url, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
#[cfg(feature = "mysql")]
use crate::mysql::wire::{MysqlClientConfig, MysqlError, MysqlWireClient};
#[cfg(feature = "mysql")]
use crate::tcp_util::split_host_port;

#[cfg(feature = "mysql")]
const DEFAULT_OLAP_MYSQL_PORT: u16 = 9030;
const MAX_OLAP_DOCTOR_HTTP_BYTES: usize = 1024 * 1024;

#[cfg(feature = "mysql")]
pub fn check_olap_source_fe(
    kind: &str,
    cfg: &OlapSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut addrs = split_unique_addrs(&cfg.fe_mysql_addr);
    for extra in &cfg.failover_fe_mysql_addrs {
        for a in split_unique_addrs(extra) {
            if !addrs.contains(&a) {
                addrs.push(a);
            }
        }
    }
    probe_olap_fe_mysql_endpoints(
        "source",
        kind,
        &addrs,
        &cfg.user,
        cfg.password.as_ref().map(|p| p.as_str()),
        &cfg.database,
        cfg.connect_timeout_ms,
        cfg.io_timeout_ms,
        cfg.tls.as_ref(),
        checks,
        scrub,
    );
}

#[allow(clippy::too_many_arguments)]
pub fn check_olap_sink_fe(
    kind: &str,
    fe_http_addr: &str,
    failover_fe_http_addrs: &[String],
    fe_mysql_port: Option<u16>,
    failover_fe_mysql_addrs: &[String],
    user: &str,
    password: Option<&str>,
    database: &str,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let mut http_addrs = split_unique_addrs(fe_http_addr);
    for extra in failover_fe_http_addrs {
        for a in split_unique_addrs(extra) {
            if !http_addrs.contains(&a) {
                http_addrs.push(a);
            }
        }
    }
    if http_addrs.is_empty() {
        checks.push(DoctorCheck::fail(
            format!("sink.{kind}.fe_http"),
            format!("{kind} fe_http_addr is empty"),
            None,
        ));
        return;
    }
    let http = match SyncHttpClient::new(HttpClientConfig {
        connect_timeout: Duration::from_millis(connect_timeout_ms.max(100)),
        io_timeout: Duration::from_millis(io_timeout_ms.max(100)),
        max_response_bytes: MAX_OLAP_DOCTOR_HTTP_BYTES,
        max_redirects: 4,
        tls: tls.cloned(),
    }) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(format!("sink.{kind}.fe_http"), scrub(e.to_string()), None));
            return;
        }
    };
    let auth = HttpAuth::Basic {
        user: user.to_string(),
        password: password.unwrap_or("").to_string(),
    };
    let (mut healthy, mut failed) = (Vec::new(), Vec::new());
    for raw in &http_addrs {
        let (safe_base, _, secrets) = sanitize_endpoint(raw, true);
        match probe_single_fe_http(&http, &safe_base, &auth, user, &secrets) {
            Ok(path) => healthy.push(format!("{safe_base}{path}")),
            Err(err) => failed.push(format!("{safe_base}: {}", scrub_endpoint_err(err, &secrets, scrub))),
        }
    }
    record_fe_probe_checks(
        &format!("sink.{kind}.fe_http"),
        "FE HTTP",
        http_addrs.len(),
        &healthy,
        &failed,
        format!("-- Verify {kind} FE HTTP port (default 8030), credentials for '{user}', and TLS config"),
        checks,
    );

    #[cfg(feature = "mysql")]
    if fe_mysql_port.is_some() || !failover_fe_mysql_addrs.is_empty() {
        let mut mysql_addrs = Vec::new();
        if let Some(mysql_port) = fe_mysql_port {
            for raw in &http_addrs {
                let (safe_base, _, _) = sanitize_endpoint(raw, true);
                if let Ok(parsed) = parse_http_url(&safe_base) {
                    let target = format!("{}:{mysql_port}", parsed.host);
                    if !mysql_addrs.contains(&target) {
                        mysql_addrs.push(target);
                    }
                }
            }
        }
        for extra in failover_fe_mysql_addrs {
            for a in split_unique_addrs(extra) {
                if !mysql_addrs.contains(&a) {
                    mysql_addrs.push(a);
                }
            }
        }
        probe_olap_fe_mysql_endpoints(
            "sink",
            kind,
            &mysql_addrs,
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
    #[cfg(not(feature = "mysql"))]
    let _ = (fe_mysql_port, failover_fe_mysql_addrs, database);
}

fn probe_single_fe_http(
    http: &SyncHttpClient,
    base: &str,
    auth: &HttpAuth,
    user: &str,
    secrets: &[String],
) -> Result<&'static str, String> {
    let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    for (idx, path) in ["/api/bootstrap", "/api/health"].iter().enumerate() {
        let resp = http
            .send(HttpMethod::Get, &format!("{base}{path}"), auth, &[], b"")
            .map_err(|e| e.to_string())?;
        if matches!(resp.status, 401 | 403) {
            return Err(format!("HTTP {} auth rejected for user '{user}'", resp.status));
        }
        if matches!(resp.status, 404 | 405) && idx == 0 {
            continue;
        }
        if resp.status != 200 {
            let snip = sanitize_http_error_snippet(&resp.body, &secret_refs);
            return Err(format!("HTTP {} from {path}: {snip}", resp.status));
        }
        check_olap_http_json_status(&resp.body)?;
        return Ok(path);
    }
    Err("FE HTTP health probe returned 404/405 on both /api/bootstrap and /api/health".into())
}

fn check_olap_http_json_status(body: &[u8]) -> Result<(), String> {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Ok(());
    };
    for key in ["status", "Status"] {
        if let Some(s) = map.get(key).and_then(serde_json::Value::as_str) {
            if s.eq_ignore_ascii_case("failed")
                || s.eq_ignore_ascii_case("fail")
                || s.eq_ignore_ascii_case("error")
            {
                let msg = map
                    .get("msg")
                    .or_else(|| map.get("Message"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(s);
                return Err(format!("FE reported unhealthy status ({msg})"));
            }
        }
    }
    if let Some(code) = map.get("code").and_then(serde_json::Value::as_i64) {
        if code != 0 {
            let msg = map
                .get("msg")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("non-zero code");
            return Err(format!("FE returned error code {code}: {msg}"));
        }
    }
    Ok(())
}

#[cfg(feature = "mysql")]
#[allow(clippy::too_many_arguments)]
fn probe_olap_fe_mysql_endpoints(
    side: &str,
    kind: &str,
    addrs: &[String],
    user: &str,
    password: Option<&str>,
    database: &str,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    tls: Option<&TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let prefix = format!("{side}.{kind}.fe_mysql");
    if addrs.is_empty() {
        checks.push(DoctorCheck::fail(prefix, format!("no {kind} FE MySQL endpoints configured"), None));
        return;
    }
    let (mut healthy, mut failed) = (Vec::new(), Vec::new());
    for raw in addrs {
        let (safe_disp, host_port, secrets) = sanitize_endpoint(raw, false);
        match split_host_port(&host_port, DEFAULT_OLAP_MYSQL_PORT)
            .map_err(|e| e.to_string())
            .and_then(|(h, p)| {
                connect_mysql(&h, p, user, password, Some(database), connect_timeout_ms, io_timeout_ms, tls)
                    .and_then(|mut c| c.query("SELECT 1").map(|_| ()))
                    .map_err(|e| e.to_string())
            }) {
            Ok(()) => healthy.push(safe_disp),
            Err(e) => failed.push(format!("{safe_disp}: {}", scrub_endpoint_err(e, &secrets, scrub))),
        }
    }
    record_fe_probe_checks(
        &prefix,
        "FE MySQL (SELECT 1)",
        addrs.len(),
        &healthy,
        &failed,
        format!("-- Verify {kind} FE MySQL port (default 9030), user '{user}', and database '{database}'"),
        checks,
    );
}

#[cfg(feature = "mysql")]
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

fn record_fe_probe_checks(
    name: &str,
    label: &str,
    total: usize,
    healthy: &[String],
    failed: &[String],
    fix_hint: String,
    checks: &mut Vec<DoctorCheck>,
) {
    if healthy.is_empty() {
        checks.push(DoctorCheck::fail(
            name,
            format!("all {total} {label} endpoint(s) failed: {}", failed.join("; ")),
            Some(fix_hint),
        ));
    } else {
        checks.push(DoctorCheck::pass(
            name,
            format!("verified {} healthy {label} endpoint(s): {}", healthy.len(), healthy.join(", ")),
        ));
        if !failed.is_empty() {
            checks.push(DoctorCheck::warn(
                format!("{name}_failover"),
                format!("{} {label} endpoint(s) unhealthy (failover active): {}", failed.len(), failed.join("; ")),
                None,
            ));
        }
    }
}

fn split_unique_addrs(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    for part in raw.split(',') {
        let t = part.trim();
        if !t.is_empty() && !out.iter().any(|x| x == t) {
            out.push(t.to_string());
        }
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
    if userinfo.is_some() || query.is_some() || frag.is_some() {
        secrets.push(t.to_string());
    }
    if let Some(u) = userinfo.filter(|u| !u.is_empty()) {
        secrets.extend([format!("{u}@"), u.to_string(), base64_encode(u.as_bytes())]);
        if let Some((_, pw)) = u.split_once(':').filter(|(_, pw)| !pw.is_empty()) {
            secrets.push(pw.to_string());
        }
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
        if f.len() >= 4 {
            secrets.push(f.to_string());
        }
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
