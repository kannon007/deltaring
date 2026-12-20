//! Unified TLS configuration schema and fail-closed validation across all TCP & HTTP/HTTPS endpoints.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::model::ConnectorError;

/// Unified TLS verification policy across database, broker, lakehouse, and HTTP endpoints.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsModeSpec {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    #[default]
    VerifyFull,
    InsecureSkipVerify,
}

impl TlsModeSpec {
    pub fn is_enabled(self) -> bool { !matches!(self, Self::Disable) }

    /// Normalizes `Require` to `VerifyFull` (full CA + hostname verification; never unverified).
    pub fn normalized(self) -> Self {
        match self {
            Self::Require => Self::VerifyFull,
            other => other,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify_ca",
            Self::VerifyFull => "verify_full",
            Self::InsecureSkipVerify => "insecure_skip_verify",
        }
    }
}

/// Declarative TLS / mTLS configuration attached to connectors, S3, callouts, and webhooks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfigSpec {
    #[serde(default)] pub mode: TlsModeSpec,
    #[serde(default)] pub ca_cert_path: Option<PathBuf>,
    #[serde(default)] pub client_cert_path: Option<PathBuf>,
    #[serde(default)] pub client_key_path: Option<PathBuf>,
    #[serde(default)] pub server_name: Option<String>,
}

impl TlsConfigSpec {
    fn validate_common(&self, ctx: &str) -> Result<(), ConnectorError> {
        if self.client_cert_path.is_some() != self.client_key_path.is_some() {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls mTLS requires both client_cert_path and client_key_path (or neither)"
            )));
        }
        for (field, opt) in [
            ("ca_cert_path", &self.ca_cert_path),
            ("client_cert_path", &self.client_cert_path),
            ("client_key_path", &self.client_key_path),
        ] {
            if opt.as_ref().is_some_and(|p| p.as_os_str().is_empty()) {
                return Err(ConnectorError::InvalidInput(format!("{ctx}.tls.{field} must not be empty")));
            }
        }
        if self.server_name.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.tls.server_name must not be blank")));
        }
        Ok(())
    }

    /// Validates TLS settings for TCP wire endpoints (`allow_prefer = true` only for PG/MySQL).
    pub fn validate_for_tcp(&self, ctx: &str, allow_prefer: bool) -> Result<(), ConnectorError> {
        self.validate_common(ctx)?;
        if !allow_prefer && self.mode == TlsModeSpec::Prefer {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls.mode='prefer' is only supported on PostgreSQL and MySQL endpoints"
            )));
        }
        Ok(())
    }

    /// Validates TLS settings for HTTP/HTTPS (`ureq`) endpoints, failing closed on TCP-only options.
    pub fn validate_for_http(&self, ctx: &str) -> Result<(), ConnectorError> {
        self.validate_common(ctx)?;
        if self.mode == TlsModeSpec::Prefer {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls.mode='prefer' is TCP-only and unsupported on HTTP/HTTPS endpoints"
            )));
        }
        if self.mode == TlsModeSpec::VerifyCa {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls.mode='verify_ca' is TCP-only and unsupported on HTTP/HTTPS endpoints (use 'verify_full' or 'require')"
            )));
        }
        if self.server_name.is_some() {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls.server_name override is TCP-only and unsupported on HTTP/HTTPS endpoints"
            )));
        }
        Ok(())
    }

    /// Validates HTTP TLS settings together with the target URL scheme (`http://` vs `https://`).
    pub fn validate_for_http_url(&self, ctx: &str, url: &str) -> Result<(), ConnectorError> {
        self.validate_for_http(ctx)?;
        let lower = url.trim().to_ascii_lowercase();
        if self.mode == TlsModeSpec::Disable && lower.starts_with("https://") {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.tls.mode='disable' conflicts with https:// URL")));
        }
        if self.mode.is_enabled() && !lower.starts_with("https://") {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.tls.mode='{}' requires an https:// URL", self.mode.as_str()
            )));
        }
        Ok(())
    }
}

pub fn validate_opt_tls_tcp(tls: Option<&TlsConfigSpec>, ctx: &str, allow_prefer: bool) -> Result<(), ConnectorError> {
    if let Some(t) = tls { t.validate_for_tcp(ctx, allow_prefer)?; }
    Ok(())
}

pub fn validate_opt_tls_http(tls: Option<&TlsConfigSpec>, ctx: &str) -> Result<(), ConnectorError> {
    if let Some(t) = tls { t.validate_for_http(ctx)?; }
    Ok(())
}

pub fn validate_opt_tls_http_url(tls: Option<&TlsConfigSpec>, ctx: &str, url: &str) -> Result<(), ConnectorError> {
    if let Some(t) = tls { t.validate_for_http_url(ctx, url)?; }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_mode_semantics_and_fail_closed_http_checks() {
        assert_eq!(TlsModeSpec::default(), TlsModeSpec::VerifyFull);
        assert_eq!(TlsModeSpec::Require.normalized(), TlsModeSpec::VerifyFull);
        assert!(!TlsModeSpec::Disable.is_enabled());

        let prefer = TlsConfigSpec { mode: TlsModeSpec::Prefer, ..Default::default() };
        assert!(prefer.validate_for_tcp("source.postgres", true).is_ok());
        assert!(prefer.validate_for_tcp("source.kafka", false).is_err());
        assert!(prefer.validate_for_http("s3").is_err());

        let verify_ca = TlsConfigSpec { mode: TlsModeSpec::VerifyCa, ..Default::default() };
        assert!(verify_ca.validate_for_tcp("source.kafka", false).is_ok());
        assert!(verify_ca.validate_for_http("s3").is_err());

        let sni = TlsConfigSpec { server_name: Some("db.internal".into()), ..Default::default() };
        assert!(sni.validate_for_tcp("source.postgres", true).is_ok());
        assert!(sni.validate_for_http("webhook").is_err());

        let half_mtls = TlsConfigSpec {
            client_cert_path: Some(PathBuf::from("client.pem")),
            ..Default::default()
        };
        assert!(half_mtls.validate_for_tcp("source.postgres", true).is_err());
        assert!(half_mtls.validate_for_http("s3").is_err());

        let disabled = TlsConfigSpec { mode: TlsModeSpec::Disable, ..Default::default() };
        assert!(disabled.validate_for_http_url("webhook", "https://example.com").is_err());
        assert!(disabled.validate_for_http_url("webhook", "HTTPS://example.com").is_err());
        assert!(disabled.validate_for_http_url("webhook", "http://example.com").is_ok());

        let strict = TlsConfigSpec { mode: TlsModeSpec::VerifyFull, ..Default::default() };
        assert!(strict.validate_for_http_url("webhook", "https://example.com").is_ok());
        assert!(strict.validate_for_http_url("webhook", "HTTPS://example.com").is_ok());
        assert!(strict.validate_for_http_url("webhook", "http://example.com").is_err());
        assert!(strict.validate_for_http_url("webhook", "HTTP://example.com").is_err());
        assert!(strict.validate_for_http_url("webhook", "host:8080").is_err());
    }
}
