//! S3 Credential Types, Redacted `Debug`, and Metadata/INI Parsers (`lakehouse::s3_auth_parse`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use deltaring_connector::{
    S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec, TlsConfigSpec,
};
use serde::Deserialize;

use crate::error::LakehouseError;
use crate::lakehouse::s3_auth::S3CredProvider;
use crate::lakehouse::s3_sigv4::parse_iso8601_ms;

pub(crate) const REFRESH_SKEW_SECS: i64 = 60;
pub(crate) const ANONYMOUS_FALLBACK_TTL_SECS: i64 = 15;
/// Default S3 response body cap (`256 MiB`) — safely accommodates DeltaRing's `128 MiB` Parquet files.
pub const DEFAULT_S3_MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;

/// Resolved AWS / S3-compatible signing credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct AwsCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

impl fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsCredentials")
            .field("access_key", &self.access_key)
            .field("secret_key", &"[REDACTED]")
            .field("session_token", &self.session_token.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// Optional endpoint & environment overrides for deterministic offline tests and custom clouds.
#[derive(Clone, Default)]
pub struct S3CredEndpoints {
    pub imds_base_url: Option<String>,
    pub ecs_base_url: Option<String>,
    pub sts_endpoint: Option<String>,
    pub credentials_file: Option<PathBuf>,
    pub imds_timeout: Option<Duration>,
    pub env_overrides: BTreeMap<String, String>,
}

fn is_sensitive_env_key(k: &str) -> bool {
    let u = k.to_ascii_uppercase();
    u.contains("SECRET") || u.contains("TOKEN") || u.contains("PASSWORD") || u.contains("PRIVATE")
}

impl fmt::Debug for S3CredEndpoints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let masked_env: BTreeMap<&str, &str> = self
            .env_overrides
            .iter()
            .map(|(k, v)| (k.as_str(), if is_sensitive_env_key(k) { "[REDACTED]" } else { v.as_str() }))
            .collect();
        f.debug_struct("S3CredEndpoints")
            .field("imds_base_url", &self.imds_base_url)
            .field("ecs_base_url", &self.ecs_base_url)
            .field("sts_endpoint", &self.sts_endpoint)
            .field("credentials_file", &self.credentials_file)
            .field("imds_timeout", &self.imds_timeout)
            .field("env_overrides", &masked_env)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedAwsCreds {
    pub creds: Option<AwsCredentials>,
    pub refresh_at_secs: Option<i64>,
}

#[derive(Clone)]
pub(crate) struct S3CredParams {
    pub auth_mode: S3AuthMode,
    pub region: String,
    pub static_creds: Option<AwsCredentials>,
    pub role_arn: Option<String>,
    pub web_identity_token_file: Option<String>,
    pub profile: Option<String>,
    pub tls: Option<TlsConfigSpec>,
    pub endpoints: S3CredEndpoints,
}

impl fmt::Debug for S3CredParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3CredParams")
            .field("auth_mode", &self.auth_mode)
            .field("region", &self.region)
            .field("static_creds", &self.static_creds)
            .field("role_arn", &self.role_arn)
            .field("web_identity_token_file", &self.web_identity_token_file)
            .field("profile", &self.profile)
            .field("tls", &self.tls)
            .field("endpoints", &self.endpoints)
            .finish()
    }
}

#[derive(Deserialize)]
struct MetadataCredsJson {
    #[serde(rename = "AccessKeyId")]
    access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    secret_access_key: String,
    #[serde(rename = "Token", alias = "SessionToken", default)]
    token: Option<String>,
    #[serde(rename = "Expiration", default)]
    expiration: Option<String>,
}

pub(crate) fn static_creds_from_parts(
    ak: Option<&str>,
    sk: Option<&str>,
    st: Option<&str>,
) -> Option<AwsCredentials> {
    let ak = ak.map(str::trim).filter(|s| !s.is_empty())?;
    let sk = sk.map(str::trim).filter(|s| !s.is_empty())?;
    Some(AwsCredentials {
        access_key: ak.to_string(),
        secret_key: sk.to_string(),
        session_token: st.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
    })
}

pub(crate) fn parse_metadata_creds_json(body: &[u8]) -> Result<CachedAwsCreds, LakehouseError> {
    let parsed: MetadataCredsJson = serde_json::from_slice(body)?;
    if parsed.access_key_id.trim().is_empty() || parsed.secret_access_key.trim().is_empty() {
        return Err(LakehouseError::Transport(
            "metadata credentials missing access/secret key".into(),
        ));
    }
    let raw_exp = parsed.expiration.as_deref().ok_or_else(|| {
        LakehouseError::Transport("metadata credentials missing Expiration".into())
    })?;
    let exp_ms = parse_iso8601_ms(raw_exp).ok_or_else(|| {
        LakehouseError::Transport(format!("metadata credentials unparseable Expiration '{raw_exp}'"))
    })?;
    Ok(CachedAwsCreds {
        creds: Some(AwsCredentials {
            access_key: parsed.access_key_id,
            secret_key: parsed.secret_access_key,
            session_token: parsed.token.filter(|s| !s.trim().is_empty()),
        }),
        refresh_at_secs: Some((exp_ms / 1000).saturating_sub(REFRESH_SKEW_SECS)),
    })
}

pub(crate) fn parse_aws_credentials_ini(raw: &str, target_profile: &str) -> Option<AwsCredentials> {
    let (mut in_sec, mut ak, mut sk, mut st) = (false, None, None, None);
    for line in raw.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') || t.starts_with(';') {
            continue;
        }
        if let Some(sec) = t.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            if in_sec {
                break;
            }
            in_sec = sec.trim() == target_profile;
            continue;
        }
        if !in_sec {
            continue;
        }
        if let Some((k, v)) = t.split_once('=') {
            let val = v.trim();
            match k.trim().to_ascii_lowercase().as_str() {
                "aws_access_key_id" if !val.is_empty() => ak = Some(val.to_string()),
                "aws_secret_access_key" if !val.is_empty() => sk = Some(val.to_string()),
                "aws_session_token" if !val.is_empty() => st = Some(val.to_string()),
                _ => {}
            }
        }
    }
    Some(AwsCredentials { access_key: ak?, secret_key: sk?, session_token: st })
}

/// Configuration for [`crate::lakehouse::S3SyncBackend`].
#[derive(Clone)]
pub struct S3SyncConfig {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub addressing_style: S3AddressingStyle,
    pub auth_mode: S3AuthMode,
    pub cas_header_mode: S3CasHeaderMode,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub session_token: Option<String>,
    pub role_arn: Option<String>,
    pub web_identity_token_file: Option<String>,
    pub profile: Option<String>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_response_bytes: usize,
    pub tls: Option<TlsConfigSpec>,
    pub cred_provider: Option<S3CredProvider>,
    pub transport_url_override: Option<String>,
}

impl fmt::Debug for S3SyncConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3SyncConfig")
            .field("endpoint", &self.endpoint).field("bucket", &self.bucket)
            .field("prefix", &self.prefix).field("region", &self.region)
            .field("addressing_style", &self.addressing_style).field("auth_mode", &self.auth_mode)
            .field("cas_header_mode", &self.cas_header_mode).field("access_key", &self.access_key)
            .field("secret_key", &self.secret_key.as_ref().map(|_| "[REDACTED]"))
            .field("session_token", &self.session_token.as_ref().map(|_| "[REDACTED]"))
            .field("role_arn", &self.role_arn).field("profile", &self.profile)
            .field("connect_timeout", &self.connect_timeout).field("io_timeout", &self.io_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("transport_url_override", &self.transport_url_override)
            .finish()
    }
}

impl S3SyncConfig {
    pub fn new(endpoint: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(), bucket: bucket.into(), prefix: String::new(),
            region: "us-east-1".into(), addressing_style: S3AddressingStyle::Auto,
            auth_mode: S3AuthMode::Anonymous, cas_header_mode: S3CasHeaderMode::Auto,
            access_key: None, secret_key: None, session_token: None,
            role_arn: None, web_identity_token_file: None, profile: None,
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(30),
            max_response_bytes: DEFAULT_S3_MAX_RESPONSE_BYTES,
            tls: None, cred_provider: None, transport_url_override: None,
        }
    }

    pub fn with_tls(mut self, tls: Option<TlsConfigSpec>) -> Self { self.tls = tls; self }
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self { self.prefix = prefix.into(); self }
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self { self.session_token = Some(token.into()); self }
    pub fn with_addressing_style(mut self, style: S3AddressingStyle) -> Self { self.addressing_style = style; self }
    pub fn with_auth_mode(mut self, mode: S3AuthMode) -> Self { self.auth_mode = mode; self }
    pub fn with_cas_header_mode(mut self, mode: S3CasHeaderMode) -> Self { self.cas_header_mode = mode; self }
    pub fn with_cred_provider(mut self, provider: S3CredProvider) -> Self { self.cred_provider = Some(provider); self }
    pub fn with_transport_url_override(mut self, url: impl Into<String>) -> Self { self.transport_url_override = Some(url.into()); self }
    pub fn with_max_response_bytes(mut self, bytes: usize) -> Self { self.max_response_bytes = bytes.max(1024); self }

    pub fn with_credentials(
        mut self,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        self.access_key = Some(access_key.into());
        self.secret_key = Some(secret_key.into());
        self.region = region.into();
        self.auth_mode = S3AuthMode::Static;
        self
    }

    pub fn from_endpoint_spec(spec: &S3EndpointSpec) -> Self {
        let mut cfg = Self::new(&spec.endpoint, &spec.bucket).with_prefix(&spec.prefix);
        cfg.region = spec.region.clone();
        cfg.addressing_style = spec.addressing_style;
        cfg.auth_mode = spec.auth_mode;
        cfg.cas_header_mode = spec.cas_header_mode;
        cfg.access_key = spec.access_key.clone();
        cfg.secret_key = spec.secret_key.as_ref().map(|s| s.as_str().to_string());
        cfg.session_token = spec.session_token.as_ref().map(|s| s.as_str().to_string());
        cfg.role_arn = spec.role_arn.clone();
        cfg.web_identity_token_file = spec.web_identity_token_file.clone();
        cfg.profile = spec.profile.clone();
        cfg.connect_timeout = Duration::from_millis(spec.connect_timeout_ms.max(100));
        cfg.io_timeout = Duration::from_millis(spec.io_timeout_ms.max(100));
        cfg.tls = spec.tls.clone();
        cfg
    }
}
