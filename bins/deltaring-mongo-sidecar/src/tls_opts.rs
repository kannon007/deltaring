//! Rustls TLS Option Mapping & Ephemeral mTLS Client PEM Cleanup Guard for `deltaring-mongo-sidecar`.
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use deltaring_connector::ConnectorError;
use mongodb::options::{Tls, TlsOptions};
use tempfile::{Builder, TempPath};

use crate::config::SidecarTlsEnv;

/// RAII cleanup guard for an ephemeral combined client cert+key PEM file when separate paths are supplied.
#[derive(Debug, Default)]
pub struct TempPemGuard {
    path: Option<TempPath>,
}

impl TempPemGuard {
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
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

            let mut tmp = Builder::new()
                .prefix("deltaring-mongo-mtls-")
                .suffix(".pem")
                .rand_bytes(32)
                .tempfile()
                .map_err(|e| {
                    ConnectorError::Transport(format!("failed to create ephemeral mTLS PEM: {e}"))
                })?;
            tmp.write_all(&combined).map_err(|e| {
                ConnectorError::Transport(format!("failed to write ephemeral mTLS PEM: {e}"))
            })?;
            let temp_path = tmp.into_temp_path();
            let path_buf = temp_path.to_path_buf();
            Ok((Some(path_buf), TempPemGuard { path: Some(temp_path) }))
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
