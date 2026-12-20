//! Environment Configuration, URI Parsing, and Rustls TLS Options for `deltaring-mongo-sidecar`.
//!
//! Reads connection & TLS settings exclusively from isolated `DELTARING_MONGO_*` environment
//! variables (never CLI args). Enforces fail-closed TLS policy, bounds `server_selection_timeout`
//! from `connect_timeout_ms`, and sets `direct_connection(Some(true))` ONLY for `host:port`
//! (NEVER for `mongodb+srv://`).

#![forbid(unsafe_code)]

use std::collections::hash_map::RandomState;
use std::env;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use deltaring_connector::ConnectorError;
use deltaring_connectors::mongodb::doc_normalizer::MongoSchemaMode;
use mongodb::options::{ClientOptions, Credential, ServerAddress, Tls, TlsOptions};

static TEMP_PEM_SEQ: AtomicU64 = AtomicU64::new(0);

/// TLS settings parsed from `DELTARING_MONGO_TLS_*` environment variables.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SidecarTlsEnv {
    pub mode: Option<String>,
    pub ca_cert_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
    pub server_name: Option<String>,
}

/// Complete MongoDB sidecar configuration (redacts `password` in `Debug`).
#[derive(Clone, PartialEq, Eq)]
pub struct SidecarMongoConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_source: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub change_stream_max_await_ms: u32,
    pub schema_mode: MongoSchemaMode,
    pub full_document_update_lookup: bool,
    pub tls: SidecarTlsEnv,
}

impl fmt::Debug for SidecarMongoConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SidecarMongoConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("auth_source", &self.auth_source)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("change_stream_max_await_ms", &self.change_stream_max_await_ms)
            .field("schema_mode", &self.schema_mode)
            .field("full_document_update_lookup", &self.full_document_update_lookup)
            .field("tls", &self.tls)
            .finish()
    }
}

/// RAII cleanup guard for an ephemeral combined client cert+key PEM file when separate paths are supplied.
#[derive(Debug, Default)]
pub struct TempPemGuard {
    path: Option<PathBuf>,
}

impl TempPemGuard {
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

impl Drop for TempPemGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = fs::remove_file(p);
        }
    }
}

fn env_non_empty(key: &str) -> Option<String> {
    env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn env_or(key: &str, default: &str) -> String {
    env_non_empty(key).unwrap_or_else(|| default.to_string())
}

fn env_parse_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_parse_bool(key: &str, default: bool) -> bool {
    match env::var(key).ok().as_deref().map(str::trim) {
        Some("1" | "true" | "TRUE" | "yes" | "YES") => true,
        Some("0" | "false" | "FALSE" | "no" | "NO") => false,
        _ => default,
    }
}

/// Loads [`SidecarMongoConfig`] exclusively from `DELTARING_MONGO_*` environment variables.
pub fn load_config_from_env() -> Result<SidecarMongoConfig, String> {
    let host = env_or("DELTARING_MONGO_HOST", "127.0.0.1");
    let port_u64 = env_parse_u64("DELTARING_MONGO_PORT", 27017);
    let port =
        u16::try_from(port_u64).map_err(|_| format!("invalid DELTARING_MONGO_PORT '{port_u64}'"))?;
    let database = env_non_empty("DELTARING_MONGO_DB")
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
        _ => MongoSchemaMode::ControlledFlatten {
            max_expanded_columns: max_cols,
        },
    };
    let tls = SidecarTlsEnv {
        mode: env_non_empty("DELTARING_MONGO_TLS_MODE"),
        ca_cert_path: env_non_empty("DELTARING_MONGO_TLS_CA_CERT_PATH").map(PathBuf::from),
        client_cert_path: env_non_empty("DELTARING_MONGO_TLS_CLIENT_CERT_PATH").map(PathBuf::from),
        client_key_path: env_non_empty("DELTARING_MONGO_TLS_CLIENT_KEY_PATH").map(PathBuf::from),
        server_name: env_non_empty("DELTARING_MONGO_TLS_SERVER_NAME"),
    };

    Ok(SidecarMongoConfig {
        host,
        port,
        database,
        username,
        password,
        auth_source,
        connect_timeout: Duration::from_millis(connect_ms),
        io_timeout: Duration::from_millis(io_ms),
        change_stream_max_await_ms: await_ms,
        schema_mode,
        full_document_update_lookup: update_lookup,
        tls,
    })
}

/// Returns `true` when `host` is a `mongodb+srv://` seedlist URI (which MUST NOT use `direct_connection`).
pub fn is_srv_uri(host: &str) -> bool {
    host.trim().starts_with("mongodb+srv://")
}

/// Returns `true` when `host` is a full `mongodb://` or `mongodb+srv://` connection string.
pub fn is_full_mongo_uri(host: &str) -> bool {
    let trimmed = host.trim();
    trimmed.starts_with("mongodb://") || trimmed.starts_with("mongodb+srv://")
}

fn prepare_client_cert_key(
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
) -> Result<(Option<PathBuf>, TempPemGuard), ConnectorError> {
    match (cert_path, key_path) {
        (None, None) => Ok((None, TempPemGuard::default())),
        (Some(_), None) | (None, Some(_)) => Err(ConnectorError::InvalidInput(
            "MongoDB mTLS requires both DELTARING_MONGO_TLS_CLIENT_CERT_PATH and DELTARING_MONGO_TLS_CLIENT_KEY_PATH".into(),
        )),
        (Some(c), Some(k)) if c == k => Ok((Some(c.to_path_buf()), TempPemGuard::default())),
        (Some(c), Some(k)) => {
            let mut combined = fs::read(c).map_err(|e| {
                ConnectorError::InvalidInput(format!("failed to read MongoDB client cert '{}': {e}", c.display()))
            })?;
            if !combined.ends_with(b"\n") {
                combined.push(b'\n');
            }
            let key_bytes = fs::read(k).map_err(|e| {
                ConnectorError::InvalidInput(format!("failed to read MongoDB client key '{}': {e}", k.display()))
            })?;
            combined.extend_from_slice(&key_bytes);

            let mut open_result = None;
            let mut last_err = None;
            for _ in 0..16 {
                let seq = TEMP_PEM_SEQ.fetch_add(1, Ordering::Relaxed);
                let n0 = RandomState::new().build_hasher().finish();
                let n1 = RandomState::new().build_hasher().finish();
                let candidate = env::temp_dir().join(format!(
                    "deltaring-mongo-mtls-{}-{seq}-{n0:016x}{n1:016x}.pem",
                    std::process::id()
                ));
                let mut opts = OpenOptions::new();
                opts.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    opts.mode(0o600);
                }
                match opts.open(&candidate) {
                    Ok(f) => {
                        open_result = Some((candidate, f));
                        break;
                    }
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                        last_err = Some(e);
                        continue;
                    }
                    Err(e) => {
                        return Err(ConnectorError::Transport(format!(
                            "failed to create ephemeral mTLS PEM: {e}"
                        )));
                    }
                }
            }
            let (tmp_path, mut f) = open_result.ok_or_else(|| {
                ConnectorError::Transport(format!(
                    "failed to allocate unique ephemeral mTLS PEM: {}",
                    last_err.map_or_else(|| "collision".into(), |e| e.to_string())
                ))
            })?;
            f.write_all(&combined).map_err(|e| {
                let _ = fs::remove_file(&tmp_path);
                ConnectorError::Transport(format!("failed to write ephemeral mTLS PEM: {e}"))
            })?;
            Ok((
                Some(tmp_path.clone()),
                TempPemGuard {
                    path: Some(tmp_path),
                },
            ))
        }
    }
}

/// Maps `DELTARING_MONGO_TLS_*` environment settings onto official `mongodb::options::Tls` with fail-closed validation.
pub fn resolve_mongo_tls(tls: &SidecarTlsEnv) -> Result<(Option<Tls>, TempPemGuard), ConnectorError> {
    if tls.server_name.is_some() {
        return Err(ConnectorError::InvalidInput(
            "MongoDB rustls driver does not support tls.server_name override; use a hostname matching the server certificate SAN".into(),
        ));
    }
    let mode_norm = tls.mode.as_deref().map(|s| s.trim().to_ascii_lowercase());
    let has_cert_opts = tls.ca_cert_path.is_some()
        || tls.client_cert_path.is_some()
        || tls.client_key_path.is_some();

    let (enabled, allow_invalid) = match mode_norm.as_deref() {
        None if !has_cert_opts => return Ok((None, TempPemGuard::default())),
        None => (true, false),
        Some("disable") => return Ok((Some(Tls::Disabled), TempPemGuard::default())),
        Some("require" | "verify_full") => (true, false),
        Some("insecure_skip_verify") => {
            eprintln!("WARN: deltaring-mongo-sidecar TLS running with insecure_skip_verify (dev/test only)");
            (true, true)
        }
        Some("verify_ca") => {
            return Err(ConnectorError::InvalidInput(
                "MongoDB rustls driver requires tls.mode='verify_full' or 'require' ('verify_ca' without hostname check is unsupported)".into(),
            ));
        }
        Some("prefer") => {
            return Err(ConnectorError::InvalidInput(
                "MongoDB does not support tls.mode='prefer'".into(),
            ));
        }
        Some(other) => {
            return Err(ConnectorError::InvalidInput(format!(
                "unsupported DELTARING_MONGO_TLS_MODE '{other}'"
            )));
        }
    };
    if !enabled {
        return Ok((Some(Tls::Disabled), TempPemGuard::default()));
    }
    let (cert_key_file_path, guard) =
        prepare_client_cert_key(tls.client_cert_path.as_deref(), tls.client_key_path.as_deref())?;
    let tls_opts = TlsOptions::builder()
        .ca_file_path(tls.ca_cert_path.clone())
        .cert_key_file_path(cert_key_file_path)
        .allow_invalid_certificates(Some(allow_invalid))
        .build();
    Ok((Some(Tls::Enabled(tls_opts)), guard))
}

/// Applies timeouts, credentials, direct-connection rules, and TLS onto base `ClientOptions`.
pub fn apply_common_client_options(
    opts: &mut ClientOptions,
    cfg: &SidecarMongoConfig,
    is_plain_host_port: bool,
) -> Result<TempPemGuard, ConnectorError> {
    if is_plain_host_port && !is_srv_uri(&cfg.host) {
        opts.direct_connection = Some(true);
    } else if is_srv_uri(&cfg.host) {
        // MongoDB spec strictly forbids directConnection=true with mongodb+srv:// URIs.
        opts.direct_connection = None;
    }
    opts.connect_timeout = Some(cfg.connect_timeout);
    opts.server_selection_timeout = Some(cfg.connect_timeout);
    opts.app_name = Some("deltaring-mongo-sidecar".to_string());
    if cfg.username.is_some() {
        opts.credential = Some(
            Credential::builder()
                .username(cfg.username.clone())
                .password(cfg.password.clone())
                .source(Some(cfg.auth_source.clone()))
                .build(),
        );
    }
    let (tls_opt, guard) = resolve_mongo_tls(&cfg.tls)?;
    if let Some(tls_val) = tls_opt {
        opts.tls = Some(tls_val);
    }
    Ok(guard)
}

/// Builds official `mongodb::options::ClientOptions` asynchronously (supports `mongodb+srv://` DNS).
pub async fn build_client_options(
    cfg: &SidecarMongoConfig,
) -> Result<(ClientOptions, TempPemGuard), ConnectorError> {
    if cfg.database.trim().is_empty() {
        return Err(ConnectorError::InvalidInput("DELTARING_MONGO_DB must be non-empty".into()));
    }
    let (mut opts, is_plain_host_port) = if is_full_mongo_uri(&cfg.host) {
        let parsed = ClientOptions::parse(cfg.host.trim()).await.map_err(|e| {
            ConnectorError::InvalidInput(format!("invalid MongoDB connection URI: {e}"))
        })?;
        (parsed, false)
    } else {
        let host_clean = cfg.host.trim().trim_start_matches('[').trim_end_matches(']');
        if host_clean.is_empty() {
            return Err(ConnectorError::InvalidInput("DELTARING_MONGO_HOST must be non-empty".into()));
        }
        let addr = ServerAddress::Tcp {
            host: host_clean.to_string(),
            port: Some(cfg.port),
        };
        (ClientOptions::builder().hosts(vec![addr]).build(), true)
    };
    let guard = apply_common_client_options(&mut opts, cfg, is_plain_host_port)?;
    Ok((opts, guard))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_cfg(host: &str) -> SidecarMongoConfig {
        SidecarMongoConfig {
            host: host.to_string(),
            port: 27017,
            database: "app_db".to_string(),
            username: Some("dr_user".to_string()),
            password: Some("ephem_tok_redaction_check".to_string()),
            auth_source: "admin".to_string(),
            connect_timeout: Duration::from_millis(1_500),
            io_timeout: Duration::from_millis(4_000),
            change_stream_max_await_ms: 400,
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            tls: SidecarTlsEnv::default(),
        }
    }

    #[test]
    fn host_port_sets_direct_connection_and_bounds_server_selection_timeout() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let cfg = sample_cfg("127.0.0.1");
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("ephem_tok_redaction_check"), "Debug must redact password");

        let (opts, _guard) = rt.block_on(build_client_options(&cfg)).expect("host:port opts");
        assert_eq!(opts.direct_connection, Some(true));
        assert_eq!(opts.connect_timeout, Some(Duration::from_millis(1_500)));
        assert_eq!(opts.server_selection_timeout, Some(Duration::from_millis(1_500)));
        assert!(opts.credential.is_some());
        assert!(opts.tls.is_none());
    }

    #[test]
    fn srv_uri_never_forces_direct_connection() {
        assert!(is_srv_uri("mongodb+srv://cluster0.example.net/app_db"));
        assert!(is_full_mongo_uri("mongodb://host1:27017,host2:27017/app_db"));
        assert!(!is_full_mongo_uri("127.0.0.1"));

        let mut opts = ClientOptions::builder().direct_connection(Some(true)).build();
        let cfg = sample_cfg("mongodb+srv://cluster0.example.net/app_db");
        let _guard = apply_common_client_options(&mut opts, &cfg, false).unwrap();
        assert_eq!(opts.direct_connection, None, "mongodb+srv:// must NEVER set direct_connection=true");
    }

    #[test]
    fn tls_env_mapping_enforces_fail_closed_modes_and_mtls_temp_pem_cleanup() {
        // verify_full / require -> allow_invalid = false
        let (tls_req, _) = resolve_mongo_tls(&SidecarTlsEnv {
            mode: Some("require".into()),
            ..Default::default()
        })
        .unwrap();
        match tls_req {
            Some(Tls::Enabled(o)) => assert_eq!(o.allow_invalid_certificates, Some(false)),
            other => panic!("expected Tls::Enabled, got {other:?}"),
        }

        // insecure_skip_verify -> allow_invalid = true
        let (tls_ins, _) = resolve_mongo_tls(&SidecarTlsEnv {
            mode: Some("insecure_skip_verify".into()),
            ..Default::default()
        })
        .unwrap();
        match tls_ins {
            Some(Tls::Enabled(o)) => assert_eq!(o.allow_invalid_certificates, Some(true)),
            other => panic!("expected Tls::Enabled, got {other:?}"),
        }

        // Fail-closed modes
        for bad_mode in ["verify_ca", "prefer", "unknown_mode"] {
            assert!(resolve_mongo_tls(&SidecarTlsEnv {
                mode: Some(bad_mode.into()),
                ..Default::default()
            })
            .is_err());
        }
        assert!(resolve_mongo_tls(&SidecarTlsEnv {
            mode: Some("verify_full".into()),
            server_name: Some("override.internal".into()),
            ..Default::default()
        })
        .is_err());
        assert!(resolve_mongo_tls(&SidecarTlsEnv {
            mode: Some("verify_full".into()),
            client_cert_path: Some(PathBuf::from("only_cert.pem")),
            ..Default::default()
        })
        .is_err());

        // Separate mTLS cert + key creates combined temp PEM and deletes it on Drop
        let tmp = env::temp_dir();
        let cert_p = tmp.join(format!("dr_mongo_test_cert_{}.pem", std::process::id()));
        let key_p = tmp.join(format!("dr_mongo_test_key_{}.pem", std::process::id()));
        fs::write(&cert_p, b"SYNTHETIC_CERT_BLOCK\n").unwrap();
        fs::write(&key_p, b"SYNTHETIC_KEY_BLOCK\n").unwrap();
        let combined_path = {
            let (tls_mtls, guard) = resolve_mongo_tls(&SidecarTlsEnv {
                mode: Some("verify_full".into()),
                client_cert_path: Some(cert_p.clone()),
                client_key_path: Some(key_p.clone()),
                ..Default::default()
            })
            .unwrap();
            assert!(matches!(tls_mtls, Some(Tls::Enabled(_))));
            let p = guard.path().expect("combined temp pem").to_path_buf();
            assert!(p.is_file());
            let (_, guard2) = resolve_mongo_tls(&SidecarTlsEnv {
                mode: Some("verify_full".into()),
                client_cert_path: Some(cert_p.clone()),
                client_key_path: Some(key_p.clone()),
                ..Default::default()
            })
            .unwrap();
            let p2 = guard2.path().expect("second combined temp pem").to_path_buf();
            assert_ne!(p, p2, "ephemeral mTLS PEM paths must use unique nonces");
            assert!(p.file_name().unwrap().to_string_lossy().len() > 50, "must embed random nonce");
            p
        };
        assert!(!combined_path.exists(), "TempPemGuard must remove combined PEM on drop");
        let _ = fs::remove_file(cert_p);
        let _ = fs::remove_file(key_p);
    }
}
