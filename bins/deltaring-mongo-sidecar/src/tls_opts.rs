//! Rustls TLS Option Mapping & Ephemeral mTLS Client PEM Cleanup Guard for `deltaring-mongo-sidecar`.
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::hash_map::RandomState;
use std::env;
use std::fs::{self, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use deltaring_connector::ConnectorError;
use mongodb::options::{Tls, TlsOptions};

use crate::config::SidecarTlsEnv;

static TEMP_PEM_SEQ: AtomicU64 = AtomicU64::new(0);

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
                TempPemGuard { path: Some(tmp_path) },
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
