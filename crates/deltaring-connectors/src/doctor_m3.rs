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
                    format!("SNAPSHOT isolation enabled (snapshot_parallelism clamped to 1); ensure ALTER DATABASE [{db}] SET ALLOW_SNAPSHOT_ISOLATION ON;"),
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
                    checks.push(DoctorCheck::fail("source.mongodb.sidecar_bin", scrub(e.to_string()), None));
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
                    checks.push(DoctorCheck::pass(
                        "source.mongodb.connect",
                        format!(
                            "connected to {}:{}/{} (writable_primary={})",
                            c.host, c.port, c.database, reply.writable_primary
                        ),
                    ));
                    if spec.read_mode.is_streaming() {
                        if let Some(rs) = reply.replica_set.filter(|s| !s.is_empty()) {
                            checks.push(DoctorCheck::pass(
                                "source.mongodb.replica_set",
                                format!("replica set '{rs}' active for Change Streams"),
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
                                Err(e) => checks.push(DoctorCheck::fail("source.mongodb.update_lookup", scrub(e.to_string()), None)),
                            }
                        }
                    }
                }
                Ok(reply) => {
                    let msg = reply.error.unwrap_or_else(|| "MongoDB sidecar doctor reported failure".into());
                    checks.push(DoctorCheck::fail("source.mongodb.connect", scrub(msg), None));
                }
                Err(e) => checks.push(DoctorCheck::fail("source.mongodb.connect", scrub(e), None)),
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
                    checks.push(DoctorCheck::fail("sink.mongodb.sidecar_bin", scrub(e.to_string()), None));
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
                Ok(reply) if reply.ok => checks.push(DoctorCheck::pass(
                    "sink.mongodb.connect",
                    format!("connected to {}:{}/{}", c.host, c.port, c.database),
                )),
                Ok(reply) => {
                    let msg = reply.error.unwrap_or_else(|| "MongoDB sidecar doctor reported failure".into());
                    checks.push(DoctorCheck::fail("sink.mongodb.connect", scrub(msg), None));
                }
                Err(e) => checks.push(DoctorCheck::fail("sink.mongodb.connect", scrub(e), None)),
            }
        }
        _ => {}
    }
}
