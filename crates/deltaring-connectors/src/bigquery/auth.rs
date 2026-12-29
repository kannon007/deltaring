//! Google BigQuery OAuth2 Service-Account / GCE Metadata / Bearer Authentication (`bigquery::auth`).

#![forbid(unsafe_code)]

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use deltaring_connector::{BigQueryAuthMode, ConnectorError, RedactedString, TlsConfigSpec};
use rsa::pkcs1v15::SigningKey;
use serde::Deserialize;
use sha2::Sha256;

use crate::auth_jwt::{
    exchange_google_jwt_for_token_with_key, load_rs256_signing_key, sanitize_http_error_snippet,
    CachedBearerToken,
};
use crate::http_sync::{
    parse_http_url, same_http_origin, HttpAuth, HttpClientConfig, HttpMethod, HttpResponse,
    HttpScheme, ParsedHttpUrl, SyncHttpClient,
};

pub const DEFAULT_BQ_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
pub const DEFAULT_GCE_METADATA_URL: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
pub const BQ_OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";

#[derive(Deserialize)]
struct GceTokenResp {
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct ServiceAccountJson {
    client_email: String,
    private_key: String,
    #[serde(default)] token_uri: Option<String>,
    #[serde(default)] private_key_id: Option<String>,
}

#[derive(Clone)]
pub(crate) enum BqAuthState {
    ServiceAccount {
        client_email: String,
        signing_key: Arc<SigningKey<Sha256>>,
        token_uri: String,
        private_key_id: Option<String>,
        token_http: SyncHttpClient,
        cache: CachedBearerToken,
    },
    GceMetadata {
        metadata_url: String,
        meta_http: SyncHttpClient,
        cache: CachedBearerToken,
    },
    BearerToken(String),
}

impl fmt::Debug for BqAuthState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceAccount { client_email, token_uri, private_key_id, cache, .. } => f
                .debug_struct("BqAuthState::ServiceAccount")
                .field("client_email", client_email)
                .field("signing_key", &"***REDACTED***")
                .field("token_uri", token_uri)
                .field("private_key_id", private_key_id)
                .field("cache", cache)
                .finish(),
            Self::GceMetadata { metadata_url, cache, .. } => f
                .debug_struct("BqAuthState::GceMetadata")
                .field("metadata_url", metadata_url)
                .field("cache", cache)
                .finish(),
            Self::BearerToken(_) => f.write_str("BqAuthState::BearerToken(***REDACTED***)"),
        }
    }
}

impl BqAuthState {
    pub(crate) fn mode_name(&self) -> &'static str {
        match self {
            Self::ServiceAccount { .. } => "service_account",
            Self::GceMetadata { .. } => "gce_metadata",
            Self::BearerToken(_) => "bearer_token",
        }
    }

    pub(crate) fn is_refreshable(&self) -> bool {
        !matches!(self, Self::BearerToken(_))
    }

    pub(crate) fn invalidate_if_matches(&self, bad_token: &str) {
        if let Self::ServiceAccount { cache, .. } | Self::GceMetadata { cache, .. } = self {
            cache.invalidate_if_matches(bad_token);
        }
    }

    pub(crate) fn static_secret(&self) -> Option<&str> {
        match self {
            Self::BearerToken(t) => Some(t.as_str()),
            _ => None,
        }
    }

    pub(crate) fn set_metadata_url(&mut self, url: String) {
        if let Self::GceMetadata { ref mut metadata_url, .. } = self {
            *metadata_url = url;
        }
    }

    pub(crate) fn acquire_token(&self) -> Result<String, ConnectorError> {
        match self {
            Self::BearerToken(tok) => Ok(tok.clone()),
            Self::ServiceAccount { client_email, signing_key, token_uri, private_key_id, token_http, cache } => {
                cache.get_or_refresh(|| {
                    exchange_google_jwt_for_token_with_key(
                        token_http, token_uri, client_email, signing_key, BQ_OAUTH_SCOPE, private_key_id.as_deref(),
                    )
                })
            }
            Self::GceMetadata { metadata_url, meta_http, cache } => cache.get_or_refresh(|| {
                let resp = meta_http
                    .send(HttpMethod::Get, metadata_url, &HttpAuth::None, &[("Metadata-Flavor", "Google")], b"")
                    .map_err(|e| ConnectorError::Transport(format!("GCE metadata token fetch failed: {e}")))?;
                check_http_ok("gce_metadata_token", &resp, &[])?;
                let tok_resp: GceTokenResp = serde_json::from_slice(&resp.body)
                    .map_err(|e| ConnectorError::Protocol(format!("BigQuery gce_metadata_token invalid JSON: {e}")))?;
                let tok = tok_resp
                    .access_token
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| ConnectorError::Protocol("GCE metadata response missing 'access_token'".into()))?;
                Ok((tok, Duration::from_secs(tok_resp.expires_in.unwrap_or(3600))))
            }),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_auth_state(
    mode: BigQueryAuthMode,
    cred_path: Option<&Path>,
    cred_json: Option<&RedactedString>,
    bearer: Option<&RedactedString>,
    connect_timeout: Duration,
    io_timeout: Duration,
    tls: Option<&TlsConfigSpec>,
    origin: &ParsedHttpUrl,
) -> Result<BqAuthState, ConnectorError> {
    let mk_http = |t: Option<TlsConfigSpec>| {
        SyncHttpClient::new(HttpClientConfig {
            connect_timeout, io_timeout, max_response_bytes: 1024 * 1024, max_redirects: 2, tls: t,
        })
        .map_err(|e| ConnectorError::InvalidInput(e.to_string()))
    };
    match mode {
        BigQueryAuthMode::ServiceAccount => {
            let raw = if let Some(s) = cred_json.map(RedactedString::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                s.to_string()
            } else if let Some(p) = cred_path.filter(|p| !p.as_os_str().is_empty()) {
                std::fs::read_to_string(p).map_err(|e| {
                    ConnectorError::InvalidInput(format!("failed to read BigQuery credentials '{}': {e}", p.display()))
                })?
            } else {
                return Err(ConnectorError::InvalidInput(
                    "BigQuery service_account auth requires credentials_path or credentials_json".into(),
                ));
            };
            let sa: ServiceAccountJson = serde_json::from_str(&raw)
                .map_err(|e| ConnectorError::InvalidInput(format!("invalid BigQuery service account JSON: {e}")))?;
            if sa.client_email.trim().is_empty() || sa.private_key.trim().is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "BigQuery service account JSON missing client_email or private_key".into(),
                ));
            }
            let token_uri = sa.token_uri.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| DEFAULT_BQ_TOKEN_URI.into());
            let parsed_tu = parse_http_url(&token_uri)
                .map_err(|e| ConnectorError::InvalidInput(format!("invalid BigQuery token_uri: {e}")))?;
            if let Some(t) = tls {
                t.validate_for_http_url("bigquery.service_account.token_uri", &token_uri)?;
            } else if parsed_tu.scheme != HttpScheme::Https
                && !(origin.scheme == HttpScheme::Http && same_http_origin(origin, &parsed_tu))
            {
                return Err(ConnectorError::InvalidInput(
                    "BigQuery service_account token_uri must use https://".into(),
                ));
            }
            let signing_key = load_rs256_signing_key(&sa.private_key)?;
            Ok(BqAuthState::ServiceAccount {
                client_email: sa.client_email,
                signing_key,
                token_uri,
                private_key_id: sa.private_key_id.filter(|s| !s.trim().is_empty()),
                token_http: mk_http(tls.cloned())?,
                cache: CachedBearerToken::new(),
            })
        }
        BigQueryAuthMode::GceMetadata => Ok(BqAuthState::GceMetadata {
            metadata_url: DEFAULT_GCE_METADATA_URL.into(),
            meta_http: mk_http(None)?,
            cache: CachedBearerToken::new(),
        }),
        BigQueryAuthMode::BearerToken => {
            let tok = bearer.map(RedactedString::as_str).map(str::trim).filter(|s| !s.is_empty())
                .ok_or_else(|| ConnectorError::InvalidInput("BigQuery bearer_token auth requires non-empty bearer_token".into()))?;
            Ok(BqAuthState::BearerToken(tok.to_string()))
        }
    }
}

pub(crate) fn check_http_ok(op: &str, resp: &HttpResponse, secrets: &[&str]) -> Result<(), ConnectorError> {
    if (200..300).contains(&resp.status) {
        return Ok(());
    }
    let msg = format!(
        "BigQuery {op} failed with HTTP {}: {}",
        resp.status,
        sanitize_http_error_snippet(&resp.body, secrets)
    );
    if matches!(resp.status, 400 | 422) {
        Err(ConnectorError::Protocol(msg))
    } else {
        Err(ConnectorError::Transport(msg))
    }
}
