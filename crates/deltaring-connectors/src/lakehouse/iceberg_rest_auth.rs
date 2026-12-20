//! Iceberg REST Catalog Auth & Vended-Credentials Storage (`lakehouse::iceberg_rest_auth`).
//!
//! Pure Safe-Rust synchronous authentication supporting `none`, `bearer`, `basic`, `oauth2`
//! (Client Credentials with 60s skew cache + single 401 retry), `sigv4` (AWS Glue / S3 Tables),
//! and `X-Iceberg-Access-Delegation: vended-credentials` dynamic `S3SyncBackend` construction.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{
    IcebergRestAuthMode, IcebergRestSinkConfig, IcebergRestSourceConfig, RedactedString,
    S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec, TlsConfigSpec,
};
use serde::Deserialize;

use crate::error::LakehouseError;
use crate::http_sync::{
    parse_http_url, uri_encode_component, uri_encode_path, HttpAuth, HttpMethod, SyncHttpClient,
};
use crate::lakehouse::s3_auth::S3CredProvider;
use crate::lakehouse::s3_sigv4::{format_amz_date, is_expired_token_response, sign_aws_v4};
use crate::lakehouse::s3_sync::{S3SyncBackend, S3SyncConfig};
use crate::lakehouse::storage::SyncObjectBackend;

const OAUTH2_REFRESH_SKEW_SECS: i64 = 60;
const DEFAULT_OAUTH2_TTL_SECS: i64 = 3600;

/// OAuth2 Client Credentials parameters for Iceberg REST catalogs (Polaris, Lakekeeper, Unity).
#[derive(Clone, Debug)]
pub struct OAuth2ClientConfig {
    pub token_uri: String,
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
}

/// AWS SigV4 REST signing configuration (AWS Glue Iceberg REST, S3 Tables, API Gateway).
#[derive(Clone, Debug)]
pub struct SigV4RestConfig {
    pub service: String,
    pub region: String,
    pub creds: S3CredProvider,
}

#[derive(Clone, Debug)]
struct CachedOAuthToken {
    access_token: String,
    expires_at_secs: i64,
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

#[derive(Debug)]
struct OAuth2State {
    cfg: OAuth2ClientConfig,
    http: SyncHttpClient,
    cache: Mutex<Option<CachedOAuthToken>>,
}

/// Pluggable authentication provider for [`crate::lakehouse::IcebergRestClient`].
#[derive(Clone, Debug)]
pub struct RestAuthProvider(RestAuthKind);

#[derive(Clone, Debug)]
enum RestAuthKind {
    None,
    Static(HttpAuth),
    OAuth2(Arc<OAuth2State>),
    SigV4(SigV4RestConfig),
}

impl RestAuthProvider {
    pub fn none() -> Self { Self(RestAuthKind::None) }

    pub fn from_http_auth(auth: HttpAuth) -> Self {
        match auth { HttpAuth::None => Self(RestAuthKind::None), other => Self(RestAuthKind::Static(other)) }
    }

    pub fn oauth2(cfg: OAuth2ClientConfig, http: SyncHttpClient) -> Self {
        Self(RestAuthKind::OAuth2(Arc::new(OAuth2State { cfg, http, cache: Mutex::new(None) })))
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
            RestAuthKind::SigV4(_) => status == 401 || is_expired_token_response(status, body),
            RestAuthKind::None | RestAuthKind::Static(_) => false,
        }
    }

    pub fn invalidate(&self) {
        match &self.0 {
            RestAuthKind::OAuth2(st) => *st.cache.lock().unwrap_or_else(|e| e.into_inner()) = None,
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
                let tok = resolve_oauth2_token(&st.cfg, &st.http, &st.cache)?;
                Ok(vec![("Authorization".into(), format!("Bearer {tok}"))])
            }
            RestAuthKind::SigV4(cfg) => sign_rest_request_v4(cfg, method, url, extra_headers, body),
        }
    }
}

fn resolve_oauth2_token(
    cfg: &OAuth2ClientConfig,
    http: &SyncHttpClient,
    cache: &Mutex<Option<CachedOAuthToken>>,
) -> Result<String, LakehouseError> {
    let now = now_unix_secs();
    {
        let guard = cache.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref entry) = *guard {
            if now + OAUTH2_REFRESH_SKEW_SECS < entry.expires_at_secs {
                return Ok(entry.access_token.clone());
            }
        }
    }
    let mut form = format!(
        "grant_type=client_credentials&client_id={}&client_secret={}",
        uri_encode_component(&cfg.client_id), uri_encode_component(&cfg.client_secret),
    );
    if let Some(ref scope) = cfg.scope {
        form.push_str("&scope=");
        form.push_str(&uri_encode_component(scope));
    }
    let resp = http.send(
        HttpMethod::Post, &cfg.token_uri, &HttpAuth::None,
        &[("Content-Type", "application/x-www-form-urlencoded"), ("Accept", "application/json")],
        form.as_bytes(),
    )?;
    if resp.status != 200 {
        return Err(LakehouseError::Transport(format!("Iceberg REST OAuth2 token fetch HTTP {}: {}", resp.status, resp.body_lossy())));
    }
    let parsed: OAuthTokenResponse = serde_json::from_slice(&resp.body)?;
    if parsed.access_token.trim().is_empty() {
        return Err(LakehouseError::Transport("Iceberg REST OAuth2 response contained empty access_token".into()));
    }
    let ttl = parsed.expires_in.unwrap_or(DEFAULT_OAUTH2_TTL_SECS).max(0);
    *cache.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedOAuthToken {
        access_token: parsed.access_token.clone(), expires_at_secs: now + ttl,
    });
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

/// Optional base storage settings inherited when dynamically constructing a vended S3 backend.
#[derive(Clone, Debug)]
pub struct VendedStorageOpts {
    pub fallback_s3: Option<S3EndpointSpec>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl Default for VendedStorageOpts {
    fn default() -> Self {
        Self { fallback_s3: None, connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(30), tls: None }
    }
}

impl VendedStorageOpts {
    pub(crate) fn from_parts(s3: Option<&S3EndpointSpec>, conn_ms: u64, io_ms: u64, tls: Option<&TlsConfigSpec>) -> Self {
        Self {
            fallback_s3: s3.cloned(), connect_timeout: Duration::from_millis(conn_ms.max(100)),
            io_timeout: Duration::from_millis(io_ms.max(100)), tls: tls.cloned(),
        }
    }
}

/// Parses `s3://bucket/prefix` (also `s3a://`, `s3n://`) into `(bucket, prefix)`.
pub fn parse_s3_location(location: &str) -> Option<(String, String)> {
    let t = location.trim();
    let rest = t.strip_prefix("s3://").or_else(|| t.strip_prefix("s3a://")).or_else(|| t.strip_prefix("s3n://"))?;
    let (bucket, prefix) = match rest.split_once('/') { Some((b, p)) => (b.trim(), p.trim_matches('/')), None => (rest.trim(), "") };
    (!bucket.is_empty()).then(|| (bucket.to_string(), prefix.to_string()))
}

/// Builds a fresh [`S3SyncBackend`] from Iceberg REST vended table `config` properties
/// (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `client.region`,
/// `s3.endpoint`, `s3.path-style-access`) with zero static `s3:` keys required.
pub fn build_vended_s3_backend(
    location: &str,
    config: &BTreeMap<String, String>,
    opts: &VendedStorageOpts,
) -> Result<Option<Arc<dyn SyncObjectBackend>>, LakehouseError> {
    let Some(ak) = config.get("s3.access-key-id").map(|s| s.trim()).filter(|s| !s.is_empty()) else { return Ok(None); };
    let Some(sk) = config.get("s3.secret-access-key").map(|s| s.trim()).filter(|s| !s.is_empty()) else { return Ok(None); };
    let (bucket, prefix) = match parse_s3_location(location) {
        Some(bp) => bp,
        None => match opts.fallback_s3.as_ref() {
            Some(fb) => (fb.bucket.clone(), fb.prefix.clone()),
            None => return Err(LakehouseError::InvalidInput(format!("vended S3 credentials require s3:// location, got '{location}'"))),
        },
    };
    let region = config.get("client.region").or_else(|| config.get("s3.region"))
        .map(|s| s.trim()).filter(|s| !s.is_empty()).map(str::to_string)
        .or_else(|| opts.fallback_s3.as_ref().map(|s| s.region.clone()))
        .unwrap_or_else(|| "us-east-1".into());
    let endpoint = config.get("s3.endpoint").map(|s| s.trim()).filter(|s| !s.is_empty()).map(str::to_string)
        .or_else(|| opts.fallback_s3.as_ref().map(|s| s.endpoint.clone()))
        .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
    let addressing_style = match config.get("s3.path-style-access").map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("true" | "1") => S3AddressingStyle::Path,
        Some("false" | "0") => S3AddressingStyle::VirtualHosted,
        _ => opts.fallback_s3.as_ref().map_or(S3AddressingStyle::Auto, |s| s.addressing_style),
    };
    let mut cfg = S3SyncConfig::new(endpoint, bucket).with_prefix(prefix)
        .with_credentials(ak, sk, region).with_addressing_style(addressing_style).with_auth_mode(S3AuthMode::Static)
        .with_cas_header_mode(opts.fallback_s3.as_ref().map_or(S3CasHeaderMode::Auto, |s| s.cas_header_mode));
    if let Some(tok) = config.get("s3.session-token").map(|s| s.trim()).filter(|s| !s.is_empty()) {
        cfg.session_token = Some(tok.to_string());
    }
    cfg.connect_timeout = opts.connect_timeout;
    cfg.io_timeout = opts.io_timeout;
    cfg.tls = opts.fallback_s3.as_ref().and_then(|s| s.tls.clone()).or_else(|| opts.tls.clone());
    Ok(Some(Arc::new(S3SyncBackend::new(cfg)?)))
}

fn now_unix_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}
