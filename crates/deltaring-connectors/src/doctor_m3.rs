//! M3 Slice 1 Live Doctor Checks (`oracle`, `mssql`, `mongodb`, `sidecar`).
//!
//! MongoDB connectivity & replica-set preflight runs out-of-process via
//! `deltaring-mongo-sidecar --doctor` with strict `env_clear()` allowlist (never credentials in
//! CLI args) and a hard bounded wait timeout.

#[cfg(feature = "mongodb")]
use std::io::Read;
use std::path::Path;
#[cfg(feature = "mongodb")]
use std::process::{Command, Stdio};
#[cfg(feature = "mongodb")]
use std::thread;
#[cfg(feature = "mongodb")]
use std::time::{Duration, Instant};

use deltaring_connector::{DoctorCheck, JobSpec, SinkConfig, SourceConfig};
#[cfg(feature = "mongodb")]
use serde::Deserialize;

#[cfg(feature = "mongodb")]
const MAX_DOCTOR_PIPE_BYTES: u64 = 64 * 1024;

#[cfg(feature = "mongodb")]
#[derive(Debug, Deserialize)]
struct MongoSidecarDoctorReply {
    ok: bool,
    #[serde(default)]
    replica_set: Option<String>,
    #[serde(default)]
    writable_primary: bool,
    #[serde(default)]
    error: Option<String>,
}

fn check_sidecar_bin_exists(name: &str, bin: &str, checks: &mut Vec<DoctorCheck>) {
    if Path::new(bin).is_file() {
        checks.push(DoctorCheck::pass(name, format!("sidecar binary found at '{bin}'")));
    } else if !bin.contains(std::path::MAIN_SEPARATOR) && !bin.contains('/') {
        checks.push(DoctorCheck::warn(name, format!("sidecar binary '{bin}' will be resolved via PATH"), None));
    } else {
        checks.push(DoctorCheck::fail(name, format!("sidecar binary not found at '{bin}'"), None));
    }
}

#[cfg(feature = "mongodb")]
fn spawn_pipe_cap(pipe: Option<impl Read + Send + 'static>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(s) = pipe {
            let _ = s.take(MAX_DOCTOR_PIPE_BYTES).read_to_end(&mut buf);
        }
        buf
    })
}

#[cfg(feature = "mongodb")]
fn run_mongo_sidecar_doctor(
    bin: &str,
    mongo_envs: &[(String, String)],
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
) -> Result<MongoSidecarDoctorReply, String> {
    let mut cmd = Command::new(bin);
    cmd.arg("--doctor")
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for key in ["PATH", "SYSTEMROOT", "SystemRoot", "TEMP", "TMP"] {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }
    for (k, v) in mongo_envs {
        cmd.env(k, v);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn '{bin} --doctor': {e}"))?;
    let out_thread = spawn_pipe_cap(child.stdout.take());
    let err_thread = spawn_pipe_cap(child.stderr.take());

    let wait_budget = Duration::from_millis(connect_timeout_ms.saturating_add(io_timeout_ms).max(3_000));
    let deadline = Instant::now() + wait_budget;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = out_thread.join();
                    let _ = err_thread.join();
                    return Err(format!(
                        "deltaring-mongo-sidecar --doctor timed out after {}ms",
                        wait_budget.as_millis()
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("wait on deltaring-mongo-sidecar --doctor failed: {e}"));
            }
        }
    };

    let stdout = out_thread.join().unwrap_or_default();
    let stderr = err_thread.join().unwrap_or_default();
    let out_str = String::from_utf8_lossy(&stdout);
    let json_line = out_str
        .lines()
        .rev()
        .find(|l| l.trim_start().starts_with('{'))
        .map(str::trim);
    if let Some(line) = json_line {
        if let Ok(reply) = serde_json::from_str::<MongoSidecarDoctorReply>(line) {
            return Ok(reply);
        }
    }
    let err_txt = String::from_utf8_lossy(&stderr).trim().to_string();
    Err(format!(
        "deltaring-mongo-sidecar --doctor exited ({status}) without valid JSON: {err_txt}"
    ))
}

#[cfg(any(feature = "olap", feature = "mongodb"))]
pub(crate) fn scrub_url_secrets(msg: String, raw_urls: &[&str], scrub: &dyn Fn(String) -> String) -> String {
    let mut secrets: Vec<String> = Vec::new();
    for &raw in raw_urls {
        crate::http_sync::collect_url_secrets(raw, &mut secrets);
        if let Some((_, f)) = raw.trim().split_once('#').filter(|(_, f)| !f.is_empty()) {
            secrets.push(format!("#{f}"));
        }
    }
    let mut out = scrub(msg);
    if !secrets.is_empty() {
        secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        secrets.dedup();
        let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
        out = deltaring_connector::redact_secrets(&out, &refs);
    }
    deltaring_connector::redact_uri_userinfo(&out)
}

#[cfg(feature = "mongodb")]
fn sanitize_mongo_host(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if let Some(host) = parsed.host_str().filter(|h| !h.is_empty()) {
            let port_sfx = parsed.port().map_or_else(String::new, |p| format!(":{p}"));
            return format!("{}://{host}{port_sfx}{}", parsed.scheme(), parsed.path().trim_end_matches('/'));
        }
    }
    let no_q = trimmed.split_once('#').map_or(trimmed, |(b, _)| b);
    let no_q = no_q.split_once('?').map_or(no_q, |(b, _)| b);
    if let Some((scheme, rest)) = no_q.split_once("://") {
        let (raw_auth, path) = rest.find('/').map_or((rest, ""), |i| (&rest[..i], &rest[i..]));
        let hosts = raw_auth.rsplit_once('@').map_or(raw_auth, |(_, h)| h);
        return if hosts.is_empty() { "<invalid-uri>".into() } else { format!("{scheme}://{hosts}{}", path.trim_end_matches('/')) };
    }
    no_q.rsplit_once('@').map_or(no_q, |(_, h)| h).to_string()
}

#[cfg(feature = "mongodb")]
fn format_mongo_target(host: &str, port: u16, database: &str) -> String {
    let safe = sanitize_mongo_host(host);
    if host.trim().contains("://") { format!("{safe} (db={database})") } else { format!("{safe}:{port}/{database}") }
}

#[cfg(feature = "mongodb")]
fn scrub_mongo_detail(msg: String, raw_host: &str, scrub: &dyn Fn(String) -> String) -> String {
    scrub_url_secrets(msg, &[raw_host], scrub)
}

#[cfg(feature = "mongodb")]
#[allow(clippy::too_many_arguments)]
fn probe_mongo_sidecar(
    prefix: &str,
    host: &str,
    port: u16,
    user: Option<&str>,
    password: Option<&str>,
    auth_source: &str,
    database: &str,
    schema_mode: deltaring_connector::MongoSchemaModeSpec,
    max_expanded_columns: usize,
    full_document_update_lookup: bool,
    sidecar_bin: Option<&str>,
    connect_timeout_ms: u64,
    io_timeout_ms: u64,
    change_stream_max_await_ms: u32,
    tls: Option<&deltaring_connector::TlsConfigSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) -> Option<MongoSidecarDoctorReply> {
    let bin = match crate::factory_m3::resolve_mongo_sidecar_bin(sidecar_bin) {
        Ok(b) => {
            check_sidecar_bin_exists(&format!("{prefix}.sidecar_bin"), &b, checks);
            b
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.sidecar_bin"),
                scrub_mongo_detail(e.to_string(), host, scrub),
                None,
            ));
            return None;
        }
    };
    let mut envs = crate::factory_m3::build_mongo_sidecar_envs(
        host, port, user, password, auth_source, database, schema_mode, max_expanded_columns,
        full_document_update_lookup, connect_timeout_ms, io_timeout_ms, change_stream_max_await_ms,
    );
    crate::factory_m3::append_mongo_tls_envs(&mut envs, tls);
    match run_mongo_sidecar_doctor(&bin, &envs, connect_timeout_ms, io_timeout_ms) {
        Ok(reply) if reply.ok => Some(reply),
        Ok(reply) => {
            let msg = reply.error.unwrap_or_else(|| "MongoDB sidecar doctor reported failure".into());
            checks.push(DoctorCheck::fail(format!("{prefix}.connect"), scrub_mongo_detail(msg, host, scrub), None));
            None
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(format!("{prefix}.connect"), scrub_mongo_detail(e, host, scrub), None));
            None
        }
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m3_source(spec: &JobSpec, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String) {
    match &spec.source {
        SourceConfig::Oracle(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("source.oracle.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("source.oracle.sidecar_bin", "source.oracle requires sidecar_bin for C ADBC isolation", None)),
        },
        SourceConfig::Mssql(c) => {
            match c.sidecar_bin.as_deref() {
                Some(bin) => check_sidecar_bin_exists("source.mssql.sidecar_bin", bin, checks),
                None => checks.push(DoctorCheck::fail("source.mssql.sidecar_bin", "source.mssql requires sidecar_bin for C ADBC isolation", None)),
            }
            if c.snapshot_isolation {
                let db = c.database.as_deref().unwrap_or("<db>");
                checks.push(DoctorCheck::pass(
                    "source.mssql.snapshot_isolation",
                    scrub(format!("SNAPSHOT isolation enabled (snapshot_parallelism clamped to 1); ensure ALTER DATABASE [{db}] SET ALLOW_SNAPSHOT_ISOLATION ON;")),
                ));
            }
        }
        SourceConfig::Sidecar(c) => check_sidecar_bin_exists("source.sidecar.program", &c.program, checks),
        #[cfg(feature = "mongodb")]
        SourceConfig::Mongodb(c) => {
            let Some(reply) = probe_mongo_sidecar(
                "source.mongodb", &c.host, c.port, c.user.as_deref(),
                c.password.as_ref().map(|p| p.as_str()), &c.auth_source, &c.database,
                c.schema_mode, c.max_expanded_columns, c.full_document_update_lookup,
                c.sidecar_bin.as_deref(), c.connect_timeout_ms, c.io_timeout_ms,
                c.change_stream_max_await_ms, c.tls.as_ref(), checks, scrub,
            ) else {
                return;
            };
            let target = format_mongo_target(&c.host, c.port, &c.database);
            checks.push(DoctorCheck::pass(
                "source.mongodb.connect",
                scrub_mongo_detail(
                    format!("connected to {target} (writable_primary={})", reply.writable_primary),
                    &c.host, scrub,
                ),
            ));
            if spec.read_mode.is_streaming() {
                if let Some(rs) = reply.replica_set.filter(|s| !s.is_empty()) {
                    checks.push(DoctorCheck::pass(
                        "source.mongodb.replica_set",
                        scrub_mongo_detail(format!("replica set '{rs}' active for Change Streams"), &c.host, scrub),
                    ));
                } else {
                    checks.push(DoctorCheck::fail(
                        "source.mongodb.replica_set",
                        "standalone mongod does not support Change Streams",
                        Some("mongod --replSet rs0 && mongosh --eval 'rs.initiate()'".into()),
                    ));
                }
                if let Ok(wm) = spec.write_mode.parse_write_mode() {
                    let mode = match c.schema_mode {
                        deltaring_connector::MongoSchemaModeSpec::RawDocument => crate::mongodb::MongoSchemaMode::RawDocument,
                        deltaring_connector::MongoSchemaModeSpec::ControlledFlatten => {
                            crate::mongodb::MongoSchemaMode::ControlledFlatten { max_expanded_columns: c.max_expanded_columns }
                        }
                    };
                    let sink_caps = deltaring_connector::sink_capabilities_for_config(&spec.sink, true);
                    match crate::mongodb::validate_mongo_cdc_preflight_for_target(
                        c.full_document_update_lookup, mode, spec.read_mode.into_read_mode(), &wm, sink_caps, matches!(spec.sink, SinkConfig::Mongodb(_)),
                    ) {
                        Ok(()) => checks.push(DoctorCheck::pass("source.mongodb.update_lookup", "Change Stream updateLookup/schema preflight valid")),
                        Err(e) => checks.push(DoctorCheck::fail("source.mongodb.update_lookup", scrub_mongo_detail(e.to_string(), &c.host, scrub), None)),
                    }
                }
            }
        }
        _ => {}
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m3_sink(spec: &JobSpec, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String) {
    match &spec.sink {
        SinkConfig::Oracle(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("sink.oracle.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("sink.oracle.sidecar_bin", "sink.oracle requires sidecar_bin", None)),
        },
        SinkConfig::Mssql(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("sink.mssql.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("sink.mssql.sidecar_bin", "sink.mssql requires sidecar_bin", None)),
        },
        SinkConfig::Sidecar(c) => check_sidecar_bin_exists("sink.sidecar.program", &c.program, checks),
        #[cfg(feature = "mongodb")]
        SinkConfig::Mongodb(c) => {
            if probe_mongo_sidecar(
                "sink.mongodb", &c.host, c.port, c.user.as_deref(),
                c.password.as_ref().map(|p| p.as_str()), &c.auth_source, &c.database,
                c.schema_mode, c.max_expanded_columns, true, c.sidecar_bin.as_deref(),
                c.connect_timeout_ms, c.io_timeout_ms, 500, c.tls.as_ref(), checks, scrub,
            )
            .is_some()
            {
                let target = format_mongo_target(&c.host, c.port, &c.database);
                checks.push(DoctorCheck::pass(
                    "sink.mongodb.connect",
                    scrub_mongo_detail(format!("connected to {target}"), &c.host, scrub),
                ));
            }
        }
        _ => {}
    }
}
