//! Standalone Pure Safe-Rust MongoDB Out-of-Process Arrow IPC Sidecar Worker
//! (`bins/deltaring-mongo-sidecar`).
//!
//! Zero `unsafe`, zero C drivers, zero `tokio`, zero `wasmtime`/`datafusion`/`fjall`.
//! Reads connection configuration exclusively from isolated environment variables populated by
//! `ChildProcessSidecarTransport` (`env_clear()` + allowlist, never CLI argv) and speaks the
//! `DIPC` binary Arrow IPC sidecar protocol over `stdin`/`stdout`.

#![forbid(unsafe_code)]

use std::env;
use std::io::{self, BufReader, BufWriter};
use std::process::ExitCode;
use std::time::Duration;

use deltaring_connector::redact_secrets;
use deltaring_connectors::{
    serve_mongo_sidecar_loop, LiveMongoBackend, LiveMongoConfig, MongoSchemaMode, MongoWireConfig,
};

fn env_or(key: &str, default: &str) -> String {
    env::var(key).ok().filter(|v| !v.trim().is_empty()).unwrap_or_else(|| default.to_string())
}

fn env_parse_u64(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(default)
}

fn env_parse_bool(key: &str, default: bool) -> bool {
    match env::var(key).ok().as_deref().map(str::trim) {
        Some("1" | "true" | "TRUE" | "yes" | "YES") => true,
        Some("0" | "false" | "FALSE" | "no" | "NO") => false,
        _ => default,
    }
}

fn load_config_from_env() -> Result<(LiveMongoConfig, Option<String>), String> {
    let host = env_or("DELTARING_MONGO_HOST", "127.0.0.1");
    let port_u64 = env_parse_u64("DELTARING_MONGO_PORT", 27017);
    let port = u16::try_from(port_u64).map_err(|_| format!("invalid DELTARING_MONGO_PORT '{port_u64}'"))?;
    let database = env::var("DELTARING_MONGO_DB")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| "missing required env DELTARING_MONGO_DB".to_string())?;
    let username = env::var("DELTARING_MONGO_USER").ok().filter(|v| !v.is_empty());
    let password = env::var("DELTARING_MONGO_PASSWORD").ok().filter(|v| !v.is_empty());
    let auth_source = env_or("DELTARING_MONGO_AUTH_SOURCE", "admin");
    let connect_ms = env_parse_u64("DELTARING_MONGO_CONNECT_TIMEOUT_MS", 5_000).max(50);
    let io_ms = env_parse_u64("DELTARING_MONGO_IO_TIMEOUT_MS", 10_000).max(100);
    let await_ms = env_parse_u64("DELTARING_MONGO_CHANGE_AWAIT_MS", 500).clamp(10, 60_000) as u32;
    let max_cols = env_parse_u64("DELTARING_MONGO_MAX_COLS", 128).clamp(1, 2048) as usize;
    let update_lookup = env_parse_bool("DELTARING_MONGO_UPDATE_LOOKUP", true);
    let schema_mode = match env_or("DELTARING_MONGO_SCHEMA_MODE", "controlled_flatten")
        .to_ascii_lowercase()
        .as_str()
    {
        "raw_document" | "raw" => MongoSchemaMode::RawDocument,
        _ => MongoSchemaMode::ControlledFlatten { max_expanded_columns: max_cols },
    };

    let mut wire = MongoWireConfig::new(host, port);
    wire.username = username;
    wire.password = password.clone();
    wire.auth_source = auth_source;
    wire.connect_timeout = Duration::from_millis(connect_ms);
    wire.io_timeout = Duration::from_millis(io_ms);

    let mut cfg = LiveMongoConfig::new(wire, database);
    cfg.schema_mode = schema_mode;
    cfg.full_document_update_lookup = update_lookup;
    cfg.change_stream_max_await_ms = await_ms;
    Ok((cfg, password))
}

fn main() -> ExitCode {
    if env::args().any(|a| a == "--version") {
        eprintln!("deltaring-mongo-sidecar {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }
    let (cfg, secret) = match load_config_from_env() {
        Ok(pair) => pair,
        Err(e) => {
            eprintln!("deltaring-mongo-sidecar config error: {e}");
            return ExitCode::from(2);
        }
    };
    let secret_refs: Vec<&str> = secret.as_deref().into_iter().collect();
    let mut backend = match LiveMongoBackend::connect(cfg) {
        Ok(b) => b,
        Err(e) => {
            eprintln!(
                "deltaring-mongo-sidecar connect error: {}",
                redact_secrets(&e.to_string(), &secret_refs)
            );
            return ExitCode::from(1);
        }
    };
    let stdin = io::stdin();
    let stdout = io::stdout();
    if let Err(e) = serve_mongo_sidecar_loop(
        &mut backend,
        BufReader::new(stdin.lock()),
        BufWriter::new(stdout.lock()),
    ) {
        eprintln!(
            "deltaring-mongo-sidecar protocol error: {}",
            redact_secrets(&e.to_string(), &secret_refs)
        );
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
