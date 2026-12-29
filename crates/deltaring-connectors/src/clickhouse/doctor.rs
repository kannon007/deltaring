//! Live ClickHouse Source & Sink Preflight Probes (`clickhouse::doctor`).

#![forbid(unsafe_code)]

use deltaring_connector::{
    ClickHouseSinkConfig, ClickHouseSourceConfig, DoctorCheck, JobSpec, TableSpec,
};

fn sanitize_http_endpoint(raw: &str) -> String {
    let t = raw.trim();
    let cand = if t.contains("://") { t.to_string() } else { format!("http://{t}") };
    let Ok(parsed) = url::Url::parse(&cand) else { return "<invalid-url>".to_string() };
    if !matches!(parsed.scheme(), "http" | "https") {
        return "<invalid-url>".to_string();
    }
    let Some(host) = parsed.host_str().filter(|h| !h.is_empty()) else {
        return "<invalid-url>".to_string();
    };
    let port_sfx = parsed.port().map_or_else(String::new, |p| format!(":{p}"));
    format!("{}://{host}{port_sfx}{}", parsed.scheme(), parsed.path().trim_end_matches('/'))
}

fn scrub_endpoint_secrets(msg: String, endpoints: &[String], scrub: &dyn Fn(String) -> String) -> String {
    let refs: Vec<&str> = endpoints.iter().map(String::as_str).collect();
    crate::doctor_m3::scrub_url_secrets(msg, &refs, scrub)
}

/// Live doctor preflight checks for `SourceConfig::Clickhouse`.
pub fn check_clickhouse_source(
    cfg: &ClickHouseSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let scrub_ep = |s: String| scrub_endpoint_secrets(s, &cfg.endpoints, scrub);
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
            checks.push(DoctorCheck::fail("source.clickhouse.connect", scrub_ep(e.to_string()), None));
            return;
        }
    };
    match client.execute("SELECT 1") {
        Ok(_) => {
            let safe_ep = sanitize_http_endpoint(client.active_endpoint());
            checks.push(DoctorCheck::pass(
                "source.clickhouse.connect",
                scrub_ep(format!("connected to ClickHouse at {safe_ep} (db={})", cfg.database)),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("source.clickhouse.connect", scrub_ep(e.to_string()), None));
            return;
        }
    }
    match client.server_capabilities() {
        Ok(caps) => checks.push(DoctorCheck::pass(
            "source.clickhouse.version",
            format!("detected ClickHouse server version {}", caps.version_display()),
        )),
        Err(e) => checks.push(DoctorCheck::warn(
            "source.clickhouse.version",
            scrub_ep(format!("failed to detect ClickHouse version: {e}")),
            None,
        )),
    }
    let qdb = match crate::clickhouse::ddl::quote_ch_ident(&cfg.database) {
        Ok(q) => q,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "source.clickhouse.database",
                format!("invalid ClickHouse database identifier: {e}"),
                None,
            ));
            return;
        }
    };
    let esc_db = crate::clickhouse::source_sql::escape_ch_string(&cfg.database);
    match client.query_tsv(&format!("SELECT count() FROM system.databases WHERE name = {esc_db}")) {
        Ok(rows) => {
            let cnt = rows
                .first()
                .and_then(|r| r.first())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(0);
            if cnt > 0 {
                checks.push(DoctorCheck::pass(
                    "source.clickhouse.database",
                    format!("database '{}' exists", cfg.database),
                ));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.clickhouse.database",
                    format!("database '{}' does not exist or is not visible to user '{}'", cfg.database, cfg.user),
                    Some(format!("CREATE DATABASE IF NOT EXISTS {qdb};")),
                ));
            }
        }
        Err(e) => checks.push(DoctorCheck::warn(
            "source.clickhouse.database",
            scrub_ep(format!("failed to inspect ClickHouse database '{}': {e}", cfg.database)),
            None,
        )),
    }
}

/// Live doctor preflight checks for `SinkConfig::Clickhouse`.
pub fn check_clickhouse_sink(
    cfg: &ClickHouseSinkConfig,
    tables: &[TableSpec],
    spec: &JobSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let scrub_ep = |s: String| scrub_endpoint_secrets(s, &cfg.endpoints, scrub);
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
            checks.push(DoctorCheck::fail("sink.clickhouse.connect", scrub_ep(e.to_string()), None));
            return;
        }
    };
    match client.execute("SELECT 1") {
        Ok(_) => {
            let safe_ep = sanitize_http_endpoint(client.active_endpoint());
            checks.push(DoctorCheck::pass(
                "sink.clickhouse.connect",
                scrub_ep(format!("connected to ClickHouse at {safe_ep} (db={})", cfg.database)),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail("sink.clickhouse.connect", scrub_ep(e.to_string()), None));
            return;
        }
    }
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
        match crate::clickhouse::query_clickhouse_dedup_window(&mut client, &cfg.database, &tbl) {
            Ok(Some((engine, 0))) => {
                let hint = crate::clickhouse::ddl::quote_ch_ident(&cfg.database)
                    .and_then(|qdb| {
                        crate::clickhouse::ddl::quote_ch_ident(&tbl).map(|qt| {
                            format!("ALTER TABLE {qdb}.{qt} MODIFY SETTING non_replicated_deduplication_window = 1000;")
                        })
                    })
                    .ok();
                checks.push(DoctorCheck::warn(
                    format!("sink.clickhouse.dedup_window.{}.{tbl}", cfg.database),
                    format!(
                        "existing non-replicated {engine} table '{}.{tbl}' has non_replicated_deduplication_window = 0; duplicate epoch token replay will not be deduplicated",
                        cfg.database
                    ),
                    hint,
                ));
            }
            Ok(Some((engine, win))) => checks.push(DoctorCheck::pass(
                format!("sink.clickhouse.dedup_window.{}.{tbl}", cfg.database),
                format!("table '{}.{tbl}' ({engine}) non_replicated_deduplication_window = {win}", cfg.database),
            )),
            Ok(None) => {}
            Err(e) => checks.push(DoctorCheck::warn(
                format!("sink.clickhouse.dedup_window.{}.{tbl}", cfg.database),
                scrub_ep(format!("failed to query dedup window for '{}.{tbl}': {e}", cfg.database)),
                None,
            )),
        }
    }
}
