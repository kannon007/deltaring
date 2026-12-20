//! Shared Pooled Pure-Sync HTTP/HTTPS `ureq::Agent` Builder (Zero `tokio`, `ring` CryptoProvider).
//!
//! Reused across `deltaring-connector::job::webhook`, `deltaring-connectors::http_sync`, and
//! `deltaring-connectors::http_callout` so Keep-Alive pooling, TLS verification, custom CAs,
//! mTLS, redirect handling, and timeouts share one audited implementation.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Once, OnceLock};
use std::time::Duration;

use rustls::crypto::CryptoProvider;
use ureq::tls::{
    parse_pem, Certificate, ClientCert, PemItem, PrivateKey, RootCerts, TlsConfig, TlsProvider,
};
use ureq::Agent;

use crate::job::tls_config::{TlsConfigSpec, TlsModeSpec};
use crate::model::ConnectorError;

static RING_PROVIDER: OnceLock<Arc<CryptoProvider>> = OnceLock::new();
static WARN_INSECURE_HTTP_ONCE: Once = Once::new();

/// Returns the process-shared `rustls` `ring` cryptographic provider (zero `aws-lc-rs`).
#[allow(deprecated)]
pub fn ring_crypto_provider() -> Arc<CryptoProvider> {
    Arc::clone(RING_PROVIDER.get_or_init(|| Arc::new(rustls::crypto::ring::default_provider())))
}

fn load_pem_certs(path: &Path, label: &str) -> Result<Vec<Certificate<'static>>, ConnectorError> {
    let bytes = fs::read(path).map_err(|e| {
        ConnectorError::InvalidInput(format!("failed to read {label} '{}': {e}", path.display()))
    })?;
    let mut certs = Vec::new();
    for item in parse_pem(&bytes) {
        let parsed = item.map_err(|e| {
            ConnectorError::InvalidInput(format!("invalid PEM in {label} '{}': {e}", path.display()))
        })?;
        if let PemItem::Certificate(cert) = parsed {
            certs.push(cert);
        }
    }
    if certs.is_empty() {
        return Err(ConnectorError::InvalidInput(format!(
            "no X.509 certificates found in {label} '{}'",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_pem_key(path: &Path) -> Result<PrivateKey<'static>, ConnectorError> {
    let bytes = fs::read(path).map_err(|e| {
        ConnectorError::InvalidInput(format!(
            "failed to read client_key_path '{}': {e}",
            path.display()
        ))
    })?;
    PrivateKey::from_pem(&bytes).map_err(|e| {
        ConnectorError::InvalidInput(format!(
            "invalid private key PEM in '{}': {e}",
            path.display()
        ))
    })
}

/// Builds a pooled, Keep-Alive pure-sync `ureq::Agent` with `ring`-backed `rustls` TLS.
///
/// Guarantees:
/// - `http_status_as_error(false)` so callers inspect exact HTTP status codes and bodies.
/// - `max_redirects(0)` so StarRocks/Doris `307` redirects and auth forwarding remain explicit.
/// - Connection pool sized to `64` total idle / `16` idle per host.
/// - Zero automatic `gzip` decompression (preserves raw `.gz` S3 objects byte-for-byte).
pub fn build_ureq_agent(
    tls: Option<&TlsConfigSpec>,
    connect_timeout: Duration,
    io_timeout: Duration,
    total_timeout: Option<Duration>,
) -> Result<Agent, ConnectorError> {
    if let Some(t) = tls {
        t.validate_for_http("http")?;
    }

    let mut tls_builder = TlsConfig::builder()
        .provider(TlsProvider::Rustls)
        .unversioned_rustls_crypto_provider(ring_crypto_provider());

    let mut https_only = false;
    if let Some(t) = tls {
        match t.mode.normalized() {
            TlsModeSpec::Disable => {
                tls_builder = tls_builder.root_certs(RootCerts::WebPki);
            }
            TlsModeSpec::VerifyFull => {
                https_only = true;
                if let Some(ref ca) = t.ca_cert_path {
                    let certs = load_pem_certs(ca, "ca_cert_path")?;
                    tls_builder = tls_builder.root_certs(RootCerts::new_with_certs(&certs));
                } else {
                    tls_builder = tls_builder.root_certs(RootCerts::WebPki);
                }
            }
            TlsModeSpec::InsecureSkipVerify => {
                https_only = true;
                WARN_INSECURE_HTTP_ONCE.call_once(|| {
                    eprintln!(
                        "[deltaring][WARN] TLS certificate verification disabled (insecure_skip_verify) for HTTP client"
                    );
                });
                tls_builder = tls_builder
                    .root_certs(RootCerts::WebPki)
                    .disable_verification(true);
            }
            TlsModeSpec::Prefer | TlsModeSpec::VerifyCa | TlsModeSpec::Require => {
                unreachable!("validated and normalized above")
            }
        }
        if let (Some(ref cert_path), Some(ref key_path)) = (&t.client_cert_path, &t.client_key_path)
        {
            let chain = load_pem_certs(cert_path, "client_cert_path")?;
            let key = load_pem_key(key_path)?;
            tls_builder = tls_builder.client_cert(Some(ClientCert::new_with_certs(&chain, key)));
        }
    } else {
        tls_builder = tls_builder.root_certs(RootCerts::WebPki);
    }

    let mut cfg = Agent::config_builder()
        .tls_config(tls_builder.build())
        .https_only(https_only)
        .http_status_as_error(false)
        .max_redirects(0)
        .max_idle_connections(64)
        .max_idle_connections_per_host(16)
        .timeout_resolve(Some(connect_timeout))
        .timeout_connect(Some(connect_timeout))
        .timeout_per_read(Some(io_timeout))
        .timeout_per_write(Some(io_timeout));
    if let Some(tot) = total_timeout {
        cfg = cfg.timeout_global(Some(tot));
    }
    Ok(cfg.build().new_agent())
}
