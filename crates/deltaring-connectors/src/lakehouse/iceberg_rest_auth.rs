//! Iceberg REST Catalog Auth & Vended-Credentials Storage (`lakehouse::iceberg_rest_auth`).
//!
//! Pure Safe-Rust synchronous authentication supporting `none`, `bearer`, `basic`, `oauth2`
//! (Client Credentials with 60s skew cache + single 401 retry), `sigv4` (AWS Glue / S3 Tables),
//! and `X-Iceberg-Access-Delegation: vended-credentials` dynamic `S3SyncBackend` construction.

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use deltaring_connector::{
    IcebergRestAuthMode, IcebergRestSinkConfig, IcebergRestSourceConfig, RedactedString,
    S3EndpointSpec, TlsConfigSpec,
};
use serde::Deserialize;

use crate::error::LakehouseError;
use crate::http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpMethod, SyncHttpClient,
};
pub use crate::lakehouse::iceberg_rest_vended::{
    build_vended_s3_backend, parse_s3_location, VendedStorageOpts,
};
use crate::lakehouse::s3_auth::S3CredProvider;
use crate::lakehouse::s3_sigv4::{format_amz_date, is_expired_token_response, sign_aws_v4};

const OAUTH2_REFRESH_SKEW_SECS: u64 = 60;
const DEFAULT_OAUTH2_TTL_SECS: i64 = 3600;
const MAX_OAUTH2_TTL_SECS: i64 = 86_400;

/// OAuth2 Client Credentials parameters for Iceberg REST catalogs (Polaris, Lakekeeper, Unity).
#[derive(Clone)]
pub struct OAuth2ClientConfig {
    pub token_uri: String,
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
}

impl fmt::Debug for OAuth2ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuth2ClientConfig")
            .field("token_uri", &self.token_uri)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .field("scope", &self.scope)
            .finish()
    }
}

/// AWS SigV4 REST signing configuration (AWS Glue Iceberg REST, S3 Tables, API Gateway).
#[derive(Clone, Debug)]
pub struct SigV4RestConfig {
    pub service: String,
    pub region: String,
    pub creds: S3CredProvider,
}

#[derive(Clone)]
struct CachedOAuthToken {
    access_token: String,
    expires_at: Instant,
}

impl fmt::Debug for CachedOAuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedOAuthToken")
            .field("access_token", &"[REDACTED]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<i64>,
}

struct RestAuthParts<'a> {
    mode: IcebergRestAuthMode,
    base_uri: &'a str,
    token: Option<&'a RedactedString>,
    user: Option<&'a str>,
    password: Option<&'a RedactedString>,
    oauth2_token_uri: Option<&'a str>,
    oauth2_client_id: Option<&'a str>,
    oauth2_client_secret: Option<&'a RedactedString>,
    oauth2_scope: Option<&'a str>,
    sigv4_service: &'a str,
    sigv4_region: &'a str,
    s3: Option<&'a S3EndpointSpec>,
    tls: Option<&'a TlsConfigSpec>,
}

#[derive(Default, Debug)]
struct OAuth2CacheState {
    entry: Option<CachedOAuthToken>,
    generation: u64,
}

#[derive(Debug)]
struct OAuth2State {
    cfg: OAuth2ClientConfig,
    http: SyncHttpClient,
    cache: Mutex<OAuth2CacheState>,
    refresh_lock: Mutex<()>,
}

/// Pluggable authentication provider for [`crate::lakehouse::IcebergRestClient`].
#[derive(Clone, Debug)]
pub struct RestAuthProvider(RestAuthKind);

#[derive(Clone)]
enum RestAuthKind {
    None,
    Static(HttpAuth),
    OAuth2(Arc<OAuth2State>),
    SigV4(SigV4RestConfig),
}

impl fmt::Debug for RestAuthKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Static(HttpAuth::None) => f.write_str("Static(None)"),
            Self::Static(HttpAuth::Basic { user, .. }) => {
                f.debug_struct("StaticBasic").field("user", user).field("password", &"[REDACTED]").finish()
            }
            Self::Static(HttpAuth::Bearer(_)) => f.write_str("Static(Bearer([REDACTED]))"),
            Self::OAuth2(st) => f.debug_tuple("OAuth2").field(st).finish(),
            Self::SigV4(cfg) => f.debug_tuple("SigV4").field(cfg).finish(),
        }
    }
}

impl RestAuthProvider {
    pub fn none() -> Self { Self(RestAuthKind::None) }

    pub fn from_http_auth(auth: HttpAuth) -> Self {
        match auth { HttpAuth::None => Self(RestAuthKind::None), other => Self(RestAuthKind::Static(other)) }
    }

    pub fn oauth2(cfg: OAuth2ClientConfig, http: SyncHttpClient) -> Self {
        Self(RestAuthKind::OAuth2(Arc::new(OAuth2State {
            cfg,
            http,
            cache: Mutex::new(OAuth2CacheState::default()),
            refresh_lock: Mutex::new(()),
        })))
    }

    pub fn sigv4(service: impl Into<String>, region: impl Into<String>, creds: S3CredProvider) -> Self {
        Self(RestAuthKind::SigV4(SigV4RestConfig { service: service.into(), region: region.into(), creds }))
    }

    pub fn from_source_config(c: &IcebergRestSourceConfig, http: SyncHttpClient) -> Result<Self, LakehouseError> {
        Self::from_parts(RestAuthParts {
            mode: c.resolved_auth_mode(), base_uri: &c.uri, token: c.token.as_ref(),
            user: c.user.as_deref(), password: c.password.as_ref(),
            oauth2_token_uri: c.oauth2_token_uri.as_deref(), oauth2_client_id: c.oauth2_client_id.as_deref(),
            oauth2_client_secret: c.oauth2_client_secret.as_ref(), oauth2_scope: c.oauth2_scope.as_deref(),
            sigv4_service: c.resolved_sigv4_service(), sigv4_region: c.resolved_sigv4_region(),
            s3: c.s3.as_ref(), tls: c.tls.as_ref(),
        }, http)
    }

    pub fn from_sink_config(c: &IcebergRestSinkConfig, http: SyncHttpClient) -> Result<Self, LakehouseError> {
        Self::from_parts(RestAuthParts {
            mode: c.resolved_auth_mode(), base_uri: &c.uri, token: c.token.as_ref(),
            user: c.user.as_deref(), password: c.password.as_ref(),
            oauth2_token_uri: c.oauth2_token_uri.as_deref(), oauth2_client_id: c.oauth2_client_id.as_deref(),
            oauth2_client_secret: c.oauth2_client_secret.as_ref(), oauth2_scope: c.oauth2_scope.as_deref(),
            sigv4_service: c.resolved_sigv4_service(), sigv4_region: c.resolved_sigv4_region(),
            s3: c.s3.as_ref(), tls: c.tls.as_ref(),
        }, http)
    }

    fn from_parts(p: RestAuthParts<'_>, http: SyncHttpClient) -> Result<Self, LakehouseError> {
        match p.mode {
            IcebergRestAuthMode::None => Ok(Self::none()),
            IcebergRestAuthMode::Bearer => {
                let tok = p.token.map(|t| t.as_str().to_string()).filter(|s| !s.is_empty())
                    .ok_or_else(|| LakehouseError::InvalidInput("iceberg_rest auth_mode=bearer requires token".into()))?;
                Ok(Self::from_http_auth(HttpAuth::Bearer(tok)))
            }
            IcebergRestAuthMode::Basic => {
                let u = p.user.map(str::trim).filter(|s| !s.is_empty())
                    .ok_or_else(|| LakehouseError::InvalidInput("iceberg_rest auth_mode=basic requires user".into()))?;
                let pw = p.password.map_or_else(String::new, |s| s.as_str().to_string());
                Ok(Self::from_http_auth(HttpAuth::Basic { user: u.to_string(), password: pw }))
            }
            IcebergRestAuthMode::Oauth2 => {
                let client_id = p.oauth2_client_id.map(str::trim).filter(|s| !s.is_empty())
                    .ok_or_else(|| LakehouseError::InvalidInput("iceberg_rest oauth2 requires oauth2_client_id".into()))?;
                let client_secret = p.oauth2_client_secret.map(|s| s.as_str()).filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| LakehouseError::InvalidInput("iceberg_rest oauth2 requires oauth2_client_secret".into()))?;
                let token_uri = p.oauth2_token_uri.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
                    .unwrap_or_else(|| format!("{}/v1/oauth/tokens", p.base_uri.trim().trim_end_matches('/')));
                Ok(Self::oauth2(OAuth2ClientConfig {
                    token_uri, client_id: client_id.to_string(), client_secret: client_secret.to_string(),
                    scope: p.oauth2_scope.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
                }, http))
            }
            IcebergRestAuthMode::Sigv4 => {
                let creds = match p.s3 {
                    Some(spec) => S3CredProvider::from_spec(spec)?,
                    None => S3CredProvider::default_chain(p.sigv4_region, p.tls.cloned())?,
                };
                Ok(Self::sigv4(p.sigv4_service, p.sigv4_region, creds))
            }
        }
    }

    pub fn mode_name(&self) -> &'static str {
        match &self.0 {
            RestAuthKind::None | RestAuthKind::Static(HttpAuth::None) => "none",
            RestAuthKind::Static(HttpAuth::Bearer(_)) => "bearer",
            RestAuthKind::Static(HttpAuth::Basic { .. }) => "basic",
            RestAuthKind::OAuth2 { .. } => "oauth2",
            RestAuthKind::SigV4(_) => "sigv4",
        }
    }

    pub fn should_retry_status(&self, status: u16, body: &[u8]) -> bool {
        match &self.0 {
            RestAuthKind::OAuth2 { .. } => status == 401,
            RestAuthKind::SigV4(cfg) => {
                status == 401
                    || is_expired_token_response(status, body)
                    || (status == 403 && body.is_empty() && cfg.creds.is_refreshable())
            }
            RestAuthKind::None | RestAuthKind::Static(_) => false,
        }
    }

    pub fn invalidate(&self) {
        match &self.0 {
            RestAuthKind::OAuth2(st) => {
                let mut guard = st.cache.lock().unwrap_or_else(|e| e.into_inner());
                guard.entry = None;
                guard.generation = guard.generation.wrapping_add(1);
            }
            RestAuthKind::SigV4(cfg) => cfg.creds.invalidate(),
            RestAuthKind::None | RestAuthKind::Static(_) => {}
        }
    }

    pub fn headers_for_request(
        &self,
        method: HttpMethod,
        url: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<Vec<(String, String)>, LakehouseError> {
        match &self.0 {
            RestAuthKind::None => Ok(Vec::new()),
            RestAuthKind::Static(auth) => Ok(auth.to_header_value().map(|v| vec![("Authorization".into(), v)]).unwrap_or_default()),
            RestAuthKind::OAuth2(st) => {
                let tok = resolve_oauth2_token(st)?;
                Ok(vec![("Authorization".into(), format!("Bearer {tok}"))])
            }
            RestAuthKind::SigV4(cfg) => sign_rest_request_v4(cfg, method, url, extra_headers, body),
        }
    }
}

fn resolve_oauth2_token(st: &OAuth2State) -> Result<String, LakehouseError> {
    let skew = Duration::from_secs(OAUTH2_REFRESH_SKEW_SECS);
    let is_fresh = |entry: &CachedOAuthToken, now: Instant| {
        now.checked_add(skew).is_some_and(|t| t < entry.expires_at)
    };
    {
        let guard = st.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref entry) = guard.entry {
            if is_fresh(entry, Instant::now()) { return Ok(entry.access_token.clone()); }
        }
    }
    let _refresh_guard = st.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
    let pre_fetch_gen = {
        let guard = st.cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref entry) = guard.entry {
            if is_fresh(entry, Instant::now()) { return Ok(entry.access_token.clone()); }
        }
        guard.generation
    };
    let enc_secret = uri_encode_component(&st.cfg.client_secret);
    let secrets = [st.cfg.client_secret.as_str(), enc_secret.as_str()];
    let mut form = format!(
        "grant_type=client_credentials&client_id={}&client_secret={enc_secret}",
        uri_encode_component(&st.cfg.client_id),
    );
    if let Some(ref scope) = st.cfg.scope {
        form.push_str("&scope=");
        form.push_str(&uri_encode_component(scope));
    }
    let req_started = Instant::now();
    let resp = st.http.send(
        HttpMethod::Post, &st.cfg.token_uri, &HttpAuth::None,
        &[("Content-Type", "application/x-www-form-urlencoded"), ("Accept", "application/json")],
        form.as_bytes(),
    ).map_err(|e| LakehouseError::Transport(crate::http_sync::scrub_error_text(e.to_string(), &secrets)))?;
    if resp.status != 200 {
        let snip = crate::http_sync::sanitize_http_error_snippet(&resp.body, &secrets);
        return Err(LakehouseError::Transport(format!("Iceberg REST OAuth2 token fetch HTTP {}: {snip}", resp.status)));
    }
    let parsed: OAuthTokenResponse = serde_json::from_slice(&resp.body)?;
    if parsed.access_token.trim().is_empty() {
        return Err(LakehouseError::Transport("Iceberg REST OAuth2 response contained empty access_token".into()));
    }
    let ttl_secs = parsed.expires_in.unwrap_or(DEFAULT_OAUTH2_TTL_SECS).clamp(0, MAX_OAUTH2_TTL_SECS) as u64;
    let expires_at = req_started + Duration::from_secs(ttl_secs);
    {
        let mut guard = st.cache.lock().unwrap_or_else(|e| e.into_inner());
        if guard.generation == pre_fetch_gen {
            guard.entry = Some(CachedOAuthToken {
                access_token: parsed.access_token.clone(),
                expires_at,
            });
            guard.generation = guard.generation.wrapping_add(1);
        }
    }
    Ok(parsed.access_token)
}

fn sign_rest_request_v4(
    cfg: &SigV4RestConfig,
    method: HttpMethod,
    url: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> Result<Vec<(String, String)>, LakehouseError> {
    let creds = cfg.creds.resolve()?
        .ok_or_else(|| LakehouseError::InvalidInput("Iceberg REST SigV4 auth resolved no AWS credentials".into()))?;
    let parsed = parse_http_url(url)?;
    let (raw_path, raw_query) = parsed.path_and_query.split_once('?').unwrap_or((parsed.path_and_query.as_str(), ""));
    let canon_path = if cfg.service == "s3" { raw_path.to_string() } else { uri_encode_path(raw_path) };
    let canon_query = canonicalize_pre_encoded_query(raw_query);
    let (amz_date, date_stamp) = format_amz_date(now_unix_secs());
    let sig = sign_aws_v4(
        method.as_str(), &canon_path, &canon_query, &parsed.host_header, extra_headers, body,
        &amz_date, &date_stamp, &cfg.region, &cfg.service, &creds.access_key, &creds.secret_key,
        creds.session_token.as_deref(),
    );
    let mut out = Vec::with_capacity(4);
    out.push(("x-amz-content-sha256".into(), sig.payload_hash));
    out.push(("x-amz-date".into(), amz_date));
    if let Some(tok) = creds.session_token { out.push(("x-amz-security-token".into(), tok)); }
    out.push(("Authorization".into(), sig.authorization));
    Ok(out)
}

fn canonicalize_pre_encoded_query(raw_query: &str) -> String {
    if raw_query.is_empty() { return String::new(); }
    let mut pairs: Vec<(String, String)> = raw_query.split('&').filter(|s| !s.is_empty())
        .map(|part| match part.split_once('=') { Some((k, v)) => (k.into(), v.into()), None => (part.into(), String::new()) })
        .collect();
    pairs.sort();
    pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

fn now_unix_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_and_cached_token_debug_redact_secrets() {
        let cfg = OAuth2ClientConfig {
            token_uri: "https://cat/v1/oauth/tokens".into(),
            client_id: "polaris_cli".into(),
            client_secret: "SUPER_SECRET_OAUTH_PW".into(),
            scope: Some("PRINCIPAL_ROLE:ALL".into()),
        };
        let dbg_cfg = format!("{cfg:?}");
        assert!(!dbg_cfg.contains("SUPER_SECRET_OAUTH_PW"));
        assert!(dbg_cfg.contains("[REDACTED]"));

        let tok = CachedOAuthToken { access_token: "JWT_LIVE_TOKEN_999".into(), expires_at: Instant::now() };
        let dbg_tok = format!("{tok:?}");
        assert!(!dbg_tok.contains("JWT_LIVE_TOKEN_999"));
        assert!(dbg_tok.contains("[REDACTED]"));
    }
}
