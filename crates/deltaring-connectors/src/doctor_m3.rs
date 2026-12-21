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
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    let out_thread = thread::spawn(move || -> Vec<u8> {
        let mut buf = Vec::new();
        if let Some(s) = stdout_pipe {
            let _ = s.take(MAX_DOCTOR_PIPE_BYTES).read_to_end(&mut buf);
        }
        buf
    });
    let err_thread = thread::spawn(move || -> Vec<u8> {
        let mut buf = Vec::new();
        if let Some(s) = stderr_pipe {
            let _ = s.take(MAX_DOCTOR_PIPE_BYTES).read_to_end(&mut buf);
        }
        buf
    });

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
fn percent_decode_simple(s: &str) -> Option<String> {
    if !s.contains('%') { return None; }
    let (bytes, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Some(v) = std::str::from_utf8(&bytes[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok().filter(|d| d != s)
}

#[cfg(any(feature = "olap", feature = "mongodb"))]
fn redact_inline_uri_credentials(mut text: String) -> String {
    let mut pos = 0usize;
    while let Some(rel) = text[pos..].find("://") {
        let after = pos + rel + 3;
        let end = text[after..]
            .find(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#' | '"' | '\'' | ')' | ']'))
            .map_or(text.len(), |i| after + i);
        if let Some(at_rel) = text[after..end].rfind('@') {
            if let Some(col_rel) = text[after..after + at_rel].find(':') {
                let (ps, pe) = (after + col_rel + 1, after + at_rel);
                if ps < pe {
                    text.replace_range(ps..pe, "***REDACTED***");
                    pos = ps + "***REDACTED***".len();
                    continue;
                }
            }
        }
        pos = end;
    }
    text
}

#[cfg(any(feature = "olap", feature = "mongodb"))]
pub(crate) fn scrub_url_secrets(msg: String, raw_urls: &[&str], scrub: &dyn Fn(String) -> String) -> String {
    let mut secrets: Vec<String> = Vec::new();
    for &raw in raw_urls {
        let t = raw.trim();
        let after_scheme = t.split_once("://").map_or(t, |(_, r)| r);
        let auth = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
        let query = t.split_once('?').map(|(_, q)| q.split_once('#').map_or(q, |(qq, _)| qq));
        let frag = t.split_once('#').map(|(_, f)| f);
        if auth.contains('@') || query.is_some() || frag.is_some() { secrets.push(t.to_string()); }
        if let Some((ui, _)) = auth.rsplit_once('@').filter(|(u, _)| !u.is_empty()) {
            secrets.push(format!("{ui}@"));
            secrets.push(ui.to_string());
            if let Some((_, pw)) = ui.split_once(':').filter(|(_, p)| !p.is_empty()) {
                secrets.push(pw.to_string());
                if let Some(dec) = percent_decode_simple(pw) { secrets.push(dec); }
            }
        }
        if let Some(q) = query.filter(|q| !q.is_empty()) {
            secrets.push(format!("?{q}"));
            for pair in q.split('&') {
                if let Some((_, v)) = pair.split_once('=').filter(|(_, v)| !v.is_empty()) {
                    secrets.push(pair.to_string());
                    secrets.push(v.to_string());
                }
            }
        }
        if let Some(f) = frag.filter(|f| !f.is_empty()) { secrets.push(format!("#{f}")); }
    }
    let mut out = scrub(msg);
    if !secrets.is_empty() {
        secrets.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        secrets.dedup();
        let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
        out = deltaring_connector::redact_secrets(&out, &refs);
    }
    redact_inline_uri_credentials(out)
}

#[cfg(feature = "mongodb")]
fn sanitize_mongo_host(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let no_q = rest.split_once('#').map_or(rest, |(b, _)| b);
        let no_q = no_q.split_once('?').map_or(no_q, |(b, _)| b);
        let (raw_auth, path) = no_q.find('/').map_or((no_q, ""), |i| (&no_q[..i], &no_q[i..]));
        let hosts = raw_auth.rsplit_once('@').map_or(raw_auth, |(_, h)| h);
        return if hosts.is_empty() { "<invalid-uri>".into() } else { format!("{scheme}://{hosts}{}", path.trim_end_matches('/')) };
    }
    let no_q = trimmed.split_once('#').map_or(trimmed, |(b, _)| b);
    let no_q = no_q.split_once('?').map_or(no_q, |(b, _)| b);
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
            let bin = match crate::factory_m3::resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref()) {
                Ok(b) => {
                    check_sidecar_bin_exists("source.mongodb.sidecar_bin", &b, checks);
                    b
                }
                Err(e) => {
                    checks.push(DoctorCheck::fail("source.mongodb.sidecar_bin", scrub_mongo_detail(e.to_string(), &c.host, scrub), None));
                    return;
                }
            };
            let mut envs = crate::factory_m3::build_mongo_sidecar_envs(
                &c.host, c.port, c.user.as_deref(), c.password.as_ref().map(|p| p.as_str()),
                &c.auth_source, &c.database, c.schema_mode, c.max_expanded_columns,
                c.full_document_update_lookup, c.connect_timeout_ms, c.io_timeout_ms,
                c.change_stream_max_await_ms,
            );
            crate::factory_m3::append_mongo_tls_envs(&mut envs, c.tls.as_ref());
            match run_mongo_sidecar_doctor(&bin, &envs, c.connect_timeout_ms, c.io_timeout_ms) {
                Ok(reply) if reply.ok => {
                    let target = format_mongo_target(&c.host, c.port, &c.database);
                    checks.push(DoctorCheck::pass(
                        "source.mongodb.connect",
                        scrub_mongo_detail(
                            format!("connected to {target} (writable_primary={})", reply.writable_primary),
                            &c.host,
                            scrub,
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
                Ok(reply) => {
                    let msg = reply.error.unwrap_or_else(|| "MongoDB sidecar doctor reported failure".into());
                    checks.push(DoctorCheck::fail("source.mongodb.connect", scrub_mongo_detail(msg, &c.host, scrub), None));
                }
                Err(e) => checks.push(DoctorCheck::fail("source.mongodb.connect", scrub_mongo_detail(e, &c.host, scrub), None)),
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
            let bin = match crate::factory_m3::resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref()) {
                Ok(b) => {
                    check_sidecar_bin_exists("sink.mongodb.sidecar_bin", &b, checks);
                    b
                }
                Err(e) => {
                    checks.push(DoctorCheck::fail("sink.mongodb.sidecar_bin", scrub_mongo_detail(e.to_string(), &c.host, scrub), None));
                    return;
                }
            };
            let mut envs = crate::factory_m3::build_mongo_sidecar_envs(
                &c.host, c.port, c.user.as_deref(), c.password.as_ref().map(|p| p.as_str()),
                &c.auth_source, &c.database, c.schema_mode, c.max_expanded_columns,
                true, c.connect_timeout_ms, c.io_timeout_ms, 500,
            );
            crate::factory_m3::append_mongo_tls_envs(&mut envs, c.tls.as_ref());
            match run_mongo_sidecar_doctor(&bin, &envs, c.connect_timeout_ms, c.io_timeout_ms) {
                Ok(reply) if reply.ok => {
                    let target = format_mongo_target(&c.host, c.port, &c.database);
                    checks.push(DoctorCheck::pass(
                        "sink.mongodb.connect",
                        scrub_mongo_detail(format!("connected to {target}"), &c.host, scrub),
                    ));
                }
                Ok(reply) => {
                    let msg = reply.error.unwrap_or_else(|| "MongoDB sidecar doctor reported failure".into());
                    checks.push(DoctorCheck::fail("sink.mongodb.connect", scrub_mongo_detail(msg, &c.host, scrub), None));
                }
                Err(e) => checks.push(DoctorCheck::fail("sink.mongodb.connect", scrub_mongo_detail(e, &c.host, scrub), None)),
            }
        }
        _ => {}
    }
}
