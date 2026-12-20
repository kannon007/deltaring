//! Live Doctor Preflight Probes for Redis / Valkey Endpoints (`redis::doctor`).
//!
//! Verifies `PING`, `INFO server` (Redis/Valkey version), `INFO memory` (warns if
//! `used_memory / maxmemory > 85%`), cluster health when `cluster_mode` is enabled, and
//! ACL / stream / role accessibility with strict credential scrubbing.

use deltaring_connector::{
    DoctorCheck, JobSpec, RedisSinkConfig, RedisSourceConfig, RedisSourceMode,
};

use super::client::{RedisClient, RedisClientConfig};
use super::cluster::{RedisClusterClient, RedisSession};
use super::resp::RespValue;

const MEMORY_WARN_PCT: u64 = 85;

pub fn check_redis_source(
    _spec: &JobSpec,
    cfg: &RedisSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let cli_cfg = RedisClientConfig::from_source_config(cfg);
    let Some(mut client) = probe_common("source.redis", &cli_cfg, checks, scrub) else {
        return;
    };
    let cluster_opt = if cfg.cluster_mode {
        probe_cluster("source.redis", &cli_cfg, checks, scrub)
    } else {
        None
    };
    probe_acl_whoami("source.redis", &mut client, checks, scrub);
    let mut session = match cluster_opt {
        Some(cl) => RedisSession::Cluster(cl),
        None => RedisSession::Standalone(client),
    };

    match cfg.mode {
        RedisSourceMode::StreamCdc => {
            for stream in &cfg.streams {
                match session.exec_keyed_cmd(stream.as_bytes(), &[b"XINFO", b"STREAM", stream.as_bytes()]) {
                    Ok(RespValue::Error(ref e)) if e.to_ascii_lowercase().contains("no such key") => {
                        checks.push(DoctorCheck::warn(
                            format!("source.redis.stream.{stream}"),
                            scrub(format!("stream '{stream}' does not exist yet (will wait for entries)")),
                            None,
                        ));
                    }
                    Ok(RespValue::Error(e)) => {
                        checks.push(DoctorCheck::fail(
                            format!("source.redis.stream.{stream}"),
                            scrub(format!("XINFO STREAM '{stream}' denied/failed: {e}")),
                            Some(format!("ACL SETUSER <user> +xread +xinfo ~{stream}")),
                        ));
                    }
                    Ok(val) => {
                        let len = val
                            .into_map_pairs()
                            .and_then(|ps| {
                                ps.into_iter().find_map(|(k, v)| {
                                    k.as_str()
                                        .filter(|n| n.eq_ignore_ascii_case("length"))
                                        .and_then(|_| v.as_i64())
                                })
                            })
                            .unwrap_or(0);
                        checks.push(DoctorCheck::pass(
                            format!("source.redis.stream.{stream}"),
                            format!("stream '{stream}' accessible ({len} entries)"),
                        ));
                    }
                    Err(e) => checks.push(DoctorCheck::fail(
                        format!("source.redis.stream.{stream}"),
                        scrub(e.to_string()),
                        None,
                    )),
                }
            }
        }
        RedisSourceMode::ScanHash | RedisSourceMode::ScanJson => {
            let (nh, np) = session
                .scan_nodes()
                .into_iter()
                .next()
                .unwrap_or_else(|| (cli_cfg.host.clone(), cli_cfg.port));
            match session
                .conn_for(&nh, np)
                .and_then(|c| c.exec_str_cmd(&["SCAN", "0", "MATCH", &cfg.key_pattern, "COUNT", "1"]))
            {
                Ok(RespValue::Error(e)) => checks.push(DoctorCheck::fail(
                    "source.redis.scan",
                    scrub(format!("SCAN permission/command check failed: {e}")),
                    Some("ACL SETUSER <user> +scan +hgetall +mget +get ~*".into()),
                )),
                Ok(_) => checks.push(DoctorCheck::pass(
                    "source.redis.scan",
                    format!("SCAN pattern '{}' accessible", cfg.key_pattern),
                )),
                Err(e) => checks.push(DoctorCheck::fail(
                    "source.redis.scan",
                    scrub(e.to_string()),
                    None,
                )),
            }
        }
    }
}

pub fn check_redis_sink(
    cfg: &RedisSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let cli_cfg = RedisClientConfig::from_sink_config(cfg);
    let Some(mut client) = probe_common("sink.redis", &cli_cfg, checks, scrub) else {
        return;
    };
    if cfg.cluster_mode {
        let _ = probe_cluster("sink.redis", &cli_cfg, checks, scrub);
    }
    probe_acl_whoami("sink.redis", &mut client, checks, scrub);

    if let Ok(ref v) = client.exec_str_cmd(&["INFO", "replication"]) {
        if let Some(text) = v.as_str() {
            if let Some(role) = parse_info_field(text, "role") {
                if role.eq_ignore_ascii_case("slave") || role.eq_ignore_ascii_case("replica") {
                    checks.push(DoctorCheck::warn(
                        "sink.redis.role",
                        format!("connected to read-only role '{role}'; sink writes require primary/master"),
                        None,
                    ));
                } else {
                    checks.push(DoctorCheck::pass("sink.redis.role", format!("writable node role='{role}'")));
                }
            }
        }
    }
}

fn probe_common(
    prefix: &str,
    cfg: &RedisClientConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) -> Option<RedisClient> {
    let mut client = match RedisClient::connect(cfg.clone()) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.connect"),
                scrub(e.to_string()),
                None,
            ));
            return None;
        }
    };
    match client.exec_str_cmd(&["PING"]) {
        Ok(v) if v.as_str().is_some_and(|s| s.eq_ignore_ascii_case("PONG")) => {
            let proto = if client.is_resp3() { "RESP3" } else { "RESP2" };
            let tls = if client.is_tls() { "TLS" } else { "TCP" };
            checks.push(DoctorCheck::pass(
                format!("{prefix}.ping"),
                format!("PONG over {tls} ({proto}) at {}:{}", cfg.host, cfg.port),
            ));
        }
        Ok(RespValue::Error(e)) => {
            checks.push(DoctorCheck::fail(format!("{prefix}.ping"), scrub(e), None));
            return None;
        }
        Ok(other) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.ping"),
                scrub(format!("unexpected PING reply: {other:?}")),
                None,
            ));
            return None;
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(format!("{prefix}.ping"), scrub(e.to_string()), None));
            return None;
        }
    }

    match client.exec_str_cmd(&["INFO", "server"]) {
        Ok(ref v) if v.as_str().is_some() => {
            let info = v.as_str().unwrap_or("");
            let engine = if let Some(vv) = parse_info_field(info, "valkey_version") {
                format!("Valkey {vv}")
            } else if let Some(rv) = parse_info_field(info, "redis_version") {
                format!("Redis {rv}")
            } else {
                "Redis-compatible".to_string()
            };
            checks.push(DoctorCheck::pass(format!("{prefix}.server"), format!("detected {engine}")));
        }
        Ok(RespValue::Error(e)) => checks.push(DoctorCheck::warn(
            format!("{prefix}.server"),
            scrub(format!("INFO server restricted: {e}")),
            None,
        )),
        Err(e) => checks.push(DoctorCheck::warn(
            format!("{prefix}.server"),
            scrub(e.to_string()),
            None,
        )),
        _ => {}
    }

    if let Ok(ref v) = client.exec_str_cmd(&["INFO", "memory"]) {
        if let Some(info) = v.as_str() {
            let used = parse_info_field(info, "used_memory").and_then(|s| s.parse::<u64>().ok());
            let max = parse_info_field(info, "maxmemory").and_then(|s| s.parse::<u64>().ok());
            match (used, max) {
                (Some(u), Some(m)) if m > 0 => {
                    let pct = (u as u128 * 100 / m as u128) as u64;
                    if pct > MEMORY_WARN_PCT {
                        checks.push(DoctorCheck::warn(
                            format!("{prefix}.memory"),
                            format!("high memory pressure: {pct}% ({u}/{m} bytes, threshold {MEMORY_WARN_PCT}%)"),
                            None,
                        ));
                    } else {
                        checks.push(DoctorCheck::pass(
                            format!("{prefix}.memory"),
                            format!("memory usage {pct}% ({u}/{m} bytes)"),
                        ));
                    }
                }
                (Some(u), _) => checks.push(DoctorCheck::pass(
                    format!("{prefix}.memory"),
                    format!("used_memory={u} bytes (maxmemory unlimited)"),
                )),
                _ => {}
            }
        }
    }
    Some(client)
}

fn probe_cluster(
    prefix: &str,
    cfg: &RedisClientConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) -> Option<RedisClusterClient> {
    match RedisClusterClient::connect(cfg.clone()) {
        Ok(mut cl) => {
            let masters = cl.master_endpoints().len();
            let ranges = cl.slot_ranges().len();
            if ranges == 0 {
                checks.push(DoctorCheck::fail(
                    format!("{prefix}.cluster"),
                    "CLUSTER SLOTS returned 0 slot ranges",
                    None,
                ));
                return None;
            }
            let info_ok = cl
                .conn_for(&cfg.host, cfg.port)
                .and_then(|c| c.exec_str_cmd(&["CLUSTER", "INFO"]))
                .ok()
                .and_then(|v| v.as_str().map(str::to_string));
            if let Some(txt) = info_ok {
                let state = parse_info_field(&txt, "cluster_state").unwrap_or("unknown");
                if state.eq_ignore_ascii_case("ok") {
                    checks.push(DoctorCheck::pass(
                        format!("{prefix}.cluster"),
                        format!("cluster_state=ok ({masters} master(s), {ranges} slot range(s))"),
                    ));
                } else {
                    checks.push(DoctorCheck::fail(
                        format!("{prefix}.cluster"),
                        scrub(format!("unhealthy cluster_state='{state}'")),
                        None,
                    ));
                }
            } else {
                checks.push(DoctorCheck::pass(
                    format!("{prefix}.cluster"),
                    format!("CLUSTER SLOTS healthy ({masters} master(s), {ranges} slot range(s))"),
                ));
            }
            Some(cl)
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.cluster"),
                scrub(e.to_string()),
                None,
            ));
            None
        }
    }
}

fn probe_acl_whoami(
    prefix: &str,
    client: &mut RedisClient,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match client.exec_str_cmd(&["ACL", "WHOAMI"]) {
        Ok(v) if v.as_str().is_some() => {
            checks.push(DoctorCheck::pass(
                format!("{prefix}.acl"),
                scrub(format!("authenticated ACL user '{}'", v.as_str().unwrap_or("default"))),
            ));
        }
        Ok(RespValue::Error(ref e)) if e.to_ascii_lowercase().contains("unknown command") => {}
        Ok(RespValue::Error(e)) => checks.push(DoctorCheck::warn(
            format!("{prefix}.acl"),
            scrub(format!("ACL WHOAMI restricted: {e}")),
            None,
        )),
        _ => {}
    }
}

fn parse_info_field<'a>(info: &'a str, key: &str) -> Option<&'a str> {
    for line in info.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.trim().eq_ignore_ascii_case(key) {
                return Some(v.trim());
            }
        }
    }
    None
}
