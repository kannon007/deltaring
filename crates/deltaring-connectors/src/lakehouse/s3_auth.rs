//! S3 & AWS Credential Provider Chain (`deltaring-connectors::lakehouse::s3_auth`).
//!
//! Pure Safe-Rust synchronous credential chain (zero `tokio`) supporting:
//! `static -> env -> EKS IRSA (STS AssumeRoleWithWebIdentity) -> ECS metadata -> EC2 IMDSv2 (1s) -> ~/.aws/credentials -> anonymous`,
//! with single-flight refresh locking, generation-guarded caching (60s pre-expiry, 15s anonymous TTL),
//! and `invalidate()` refresh on `401`/`403`.

#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{S3AuthMode, S3EndpointSpec, TlsConfigSpec};

use crate::error::LakehouseError;
use crate::http_sync::{uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
pub use crate::lakehouse::s3_auth_parse::{AwsCredentials, S3CredEndpoints};
pub(crate) use crate::lakehouse::s3_auth_parse::{
    parse_aws_credentials_ini, parse_metadata_creds_json, static_creds_from_parts, CachedAwsCreds,
    S3CredParams, ANONYMOUS_FALLBACK_TTL_SECS, REFRESH_SKEW_SECS,
};
use crate::lakehouse::s3_sigv4::{extract_xml_tag, parse_iso8601_ms, xml_unescape};

const DEFAULT_IMDS_BASE: &str = "http://169.254.169.254";
const DEFAULT_ECS_BASE: &str = "http://169.254.170.2";
const IMDS_TOKEN_TTL_SECS: &str = "21600";

#[derive(Default, Debug)]
struct CredCacheState {
    entry: Option<CachedAwsCreds>,
    generation: u64,
}

#[derive(Clone, Debug)]
struct ProviderInner {
    params: S3CredParams,
    sts_http: SyncHttpClient,
    meta_http: SyncHttpClient,
}

/// Thread-safe credential provider backing [`crate::lakehouse::S3SyncBackend`] and SigV4 REST auth.
#[derive(Clone, Debug)]
pub struct S3CredProvider {
    inner: Arc<ProviderInner>,
    cache: Arc<Mutex<CredCacheState>>,
    refresh_lock: Arc<Mutex<()>>,
}

impl S3CredProvider {
    pub fn from_spec(spec: &S3EndpointSpec) -> Result<Self, LakehouseError> {
        let static_creds = static_creds_from_parts(
            spec.access_key.as_deref(), spec.secret_key.as_ref().map(|s| s.as_str()), spec.session_token.as_ref().map(|t| t.as_str()),
        );
        Self::from_params(S3CredParams {
            auth_mode: spec.auth_mode, region: spec.region.clone(), static_creds,
            role_arn: spec.role_arn.clone(), web_identity_token_file: spec.web_identity_token_file.clone(),
            profile: spec.profile.clone(), tls: spec.tls.clone(), endpoints: S3CredEndpoints::default(),
        })
    }

    pub fn default_chain(region: impl Into<String>, tls: Option<TlsConfigSpec>) -> Result<Self, LakehouseError> {
        Self::simple(S3AuthMode::Auto, region.into(), None, tls)
    }

    pub fn static_credentials(creds: AwsCredentials, region: impl Into<String>) -> Result<Self, LakehouseError> {
        Self::simple(S3AuthMode::Static, region.into(), Some(creds), None)
    }

    pub fn anonymous(region: impl Into<String>) -> Result<Self, LakehouseError> {
        Self::simple(S3AuthMode::Anonymous, region.into(), None, None)
    }

    fn simple(auth_mode: S3AuthMode, region: String, static_creds: Option<AwsCredentials>, tls: Option<TlsConfigSpec>) -> Result<Self, LakehouseError> {
        Self::from_params(S3CredParams {
            auth_mode, region, static_creds, role_arn: None, web_identity_token_file: None,
            profile: None, tls, endpoints: S3CredEndpoints::default(),
        })
    }

    pub(crate) fn from_params(params: S3CredParams) -> Result<Self, LakehouseError> {
        let imds_timeout = params.endpoints.imds_timeout.unwrap_or_else(|| Duration::from_secs(1));
        let sts_http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(10),
            max_response_bytes: 1024 * 1024, max_redirects: 2, tls: params.tls.clone(),
        })?;
        let meta_http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: imds_timeout, io_timeout: imds_timeout,
            max_response_bytes: 256 * 1024, max_redirects: 1, tls: None,
        })?;
        Ok(Self {
            inner: Arc::new(ProviderInner { params, sts_http, meta_http }),
            cache: Arc::new(Mutex::new(CredCacheState::default())),
            refresh_lock: Arc::new(Mutex::new(())),
        })
    }

    /// Returns a new provider with injectable IMDS/ECS/STS endpoints and env overrides (for offline tests).
    pub fn with_endpoints(&self, endpoints: S3CredEndpoints) -> Result<Self, LakehouseError> {
        let mut p = self.inner.params.clone();
        p.endpoints = endpoints;
        Self::from_params(p)
    }

    pub fn auth_mode(&self) -> S3AuthMode { self.inner.params.auth_mode }

    /// Returns `true` if this provider can yield fresh credentials on `invalidate()` + `resolve()`
    /// (excludes `Static`, `Anonymous`, and `Auto` pinned to static credentials).
    pub fn is_refreshable(&self) -> bool {
        match self.inner.params.auth_mode {
            S3AuthMode::Static | S3AuthMode::Anonymous => false,
            S3AuthMode::Auto => self.inner.params.static_creds.is_none(),
            S3AuthMode::Env
            | S3AuthMode::WebIdentity
            | S3AuthMode::Ecs
            | S3AuthMode::Imdsv2
            | S3AuthMode::Profile => true,
        }
    }

    /// Resolves signing credentials with zero HTTP I/O on the hot path until pre-expiry skew,
    /// using single-flight refresh locking and generation-checked cache writes.
    pub fn resolve(&self) -> Result<Option<AwsCredentials>, LakehouseError> {
        if self.inner.params.auth_mode == S3AuthMode::Anonymous {
            return Ok(None);
        }
        let now = now_unix_secs();
        {
            let guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref entry) = guard.entry {
                if entry.refresh_at_secs.is_none_or(|refresh_at| now < refresh_at) {
                    return Ok(entry.creds.clone());
                }
            }
        }
        let _refresh_guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        let pre_fetch_gen = {
            let now2 = now_unix_secs();
            let guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref entry) = guard.entry {
                if entry.refresh_at_secs.is_none_or(|refresh_at| now2 < refresh_at) {
                    return Ok(entry.creds.clone());
                }
            }
            guard.generation
        };
        let fresh = self.fetch_fresh()?;
        let out = fresh.creds.clone();
        {
            let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
            if guard.generation == pre_fetch_gen {
                guard.entry = Some(fresh);
                guard.generation = guard.generation.wrapping_add(1);
            }
        }
        Ok(out)
    }

    /// Evicts cached credentials so the next [`Self::resolve`] forces a fresh fetch (e.g. `401`/`403`).
    pub fn invalidate(&self) {
        let mut guard = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        guard.entry = None;
        guard.generation = guard.generation.wrapping_add(1);
    }

    fn get_env(&self, key: &str) -> Option<String> {
        if let Some(v) = self.inner.params.endpoints.env_overrides.get(key) {
            return (!v.trim().is_empty()).then(|| v.clone());
        }
        std::env::var(key).ok().filter(|v| !v.trim().is_empty())
    }

    fn fetch_fresh(&self) -> Result<CachedAwsCreds, LakehouseError> {
        match self.inner.params.auth_mode {
            S3AuthMode::Anonymous => Ok(CachedAwsCreds { creds: None, refresh_at_secs: None }),
            S3AuthMode::Static => self.inner.params.static_creds.clone()
                .map(|c| CachedAwsCreds { creds: Some(c), refresh_at_secs: None })
                .ok_or_else(|| LakehouseError::InvalidInput("S3 auth_mode=static requires access_key and secret_key".into())),
            S3AuthMode::Env => self.resolve_env()
                .ok_or_else(|| LakehouseError::InvalidInput("S3 auth_mode=env requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY".into())),
            S3AuthMode::WebIdentity => self.resolve_web_identity(),
            S3AuthMode::Ecs => self.resolve_ecs(),
            S3AuthMode::Imdsv2 => self.resolve_imdsv2(),
            S3AuthMode::Profile => self.resolve_profile()?.ok_or_else(|| {
                LakehouseError::InvalidInput("S3 auth_mode=profile could not find credentials in AWS credentials file".into())
            }),
            S3AuthMode::Auto => self.resolve_auto_chain(),
        }
    }

    fn resolve_auto_chain(&self) -> Result<CachedAwsCreds, LakehouseError> {
        if let Some(ref c) = self.inner.params.static_creds {
            return Ok(CachedAwsCreds { creds: Some(c.clone()), refresh_at_secs: None });
        }
        if let Some(env_c) = self.resolve_env() { return Ok(env_c); }
        let has_irsa = self.inner.params.role_arn.is_some() || self.inner.params.web_identity_token_file.is_some()
            || (self.get_env("AWS_ROLE_ARN").is_some() && self.get_env("AWS_WEB_IDENTITY_TOKEN_FILE").is_some());
        if has_irsa { return self.resolve_web_identity(); }
        if self.get_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").is_some()
            || self.get_env("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_some() { return self.resolve_ecs(); }
        if !self.get_env("AWS_EC2_METADATA_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            if let Ok(imds) = self.resolve_imdsv2() { return Ok(imds); }
        }
        if let Some(prof) = self.resolve_profile()? { return Ok(prof); }
        Ok(CachedAwsCreds {
            creds: None,
            refresh_at_secs: Some(now_unix_secs().saturating_add(ANONYMOUS_FALLBACK_TTL_SECS)),
        })
    }

    fn resolve_env(&self) -> Option<CachedAwsCreds> {
        let ak = self.get_env("AWS_ACCESS_KEY_ID")?;
        let sk = self.get_env("AWS_SECRET_ACCESS_KEY")?;
        Some(CachedAwsCreds {
            creds: Some(AwsCredentials { access_key: ak, secret_key: sk, session_token: self.get_env("AWS_SESSION_TOKEN") }),
            refresh_at_secs: None,
        })
    }

    fn resolve_web_identity(&self) -> Result<CachedAwsCreds, LakehouseError> {
        let role_arn = self.inner.params.role_arn.clone().or_else(|| self.get_env("AWS_ROLE_ARN"))
            .ok_or_else(|| LakehouseError::InvalidInput("web_identity auth requires role_arn or AWS_ROLE_ARN".into()))?;
        let token_path = self.inner.params.web_identity_token_file.clone()
            .or_else(|| self.get_env("AWS_WEB_IDENTITY_TOKEN_FILE"))
            .ok_or_else(|| LakehouseError::InvalidInput("web_identity auth requires web_identity_token_file".into()))?;
        let jwt = fs::read_to_string(&token_path)
            .map_err(|e| LakehouseError::Transport(format!("read web_identity_token_file '{token_path}': {e}")))?;
        let jwt = jwt.trim();
        if jwt.is_empty() {
            return Err(LakehouseError::InvalidInput("web_identity_token_file is empty".into()));
        }
        let sess = self.get_env("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "deltaring-session".into());
        let sts_url = self.inner.params.endpoints.sts_endpoint.clone()
            .or_else(|| self.get_env("AWS_STS_ENDPOINT_URL"))
            .unwrap_or_else(|| format!("https://sts.{}.amazonaws.com/", self.inner.params.region));
        let enc_jwt = uri_encode_component(jwt);
        let secrets = [jwt, enc_jwt.as_str()];
        let body = format!(
            "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}&RoleSessionName={}&WebIdentityToken={enc_jwt}",
            uri_encode_component(&role_arn), uri_encode_component(&sess),
        );
        let resp = self.inner.sts_http.send(
            HttpMethod::Post, &sts_url, &HttpAuth::None,
            &[("Content-Type", "application/x-www-form-urlencoded"), ("Accept", "text/xml")], body.as_bytes(),
        ).map_err(|e| LakehouseError::Transport(crate::auth_jwt::scrub_error_text(e.to_string(), &secrets)))?;
        if resp.status != 200 {
            let snip = crate::auth_jwt::sanitize_http_error_snippet(&resp.body, &secrets);
            return Err(LakehouseError::Transport(format!("STS AssumeRoleWithWebIdentity HTTP {}: {snip}", resp.status)));
        }
        let xml = resp.body_lossy();
        let block = extract_xml_tag(&xml, "Credentials").unwrap_or(&xml);
        let ak = extract_xml_tag(block, "AccessKeyId").map(xml_unescape)
            .ok_or_else(|| LakehouseError::Transport("STS response missing AccessKeyId".into()))?;
        let sk = extract_xml_tag(block, "SecretAccessKey").map(xml_unescape)
            .ok_or_else(|| LakehouseError::Transport("STS response missing SecretAccessKey".into()))?;
        let st = extract_xml_tag(block, "SessionToken").map(xml_unescape).filter(|s| !s.is_empty());
        let raw_exp = extract_xml_tag(block, "Expiration")
            .ok_or_else(|| LakehouseError::Transport("STS response missing Expiration".into()))?;
        let exp_ms = parse_iso8601_ms(raw_exp).ok_or_else(|| {
            LakehouseError::Transport(format!("STS response unparseable Expiration '{raw_exp}'"))
        })?;
        Ok(CachedAwsCreds {
            creds: Some(AwsCredentials { access_key: ak, secret_key: sk, session_token: st }),
            refresh_at_secs: Some((exp_ms / 1000).saturating_sub(REFRESH_SKEW_SECS)),
        })
    }

    fn resolve_ecs(&self) -> Result<CachedAwsCreds, LakehouseError> {
        let (url, auth_hdr) = if let Some(rel) = self.get_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
            let base = self.inner.params.endpoints.ecs_base_url.as_deref().unwrap_or(DEFAULT_ECS_BASE);
            let slash = if rel.starts_with('/') { "" } else { "/" };
            (format!("{}{}{}", base.trim_end_matches('/'), slash, rel), None)
        } else if let Some(full) = self.get_env("AWS_CONTAINER_CREDENTIALS_FULL_URI") {
            let tok = self.get_env("AWS_CONTAINER_AUTHORIZATION_TOKEN").or_else(|| {
                self.get_env("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
                    .and_then(|p| fs::read_to_string(p).ok()).map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
            });
            (full, tok)
        } else {
            return Err(LakehouseError::InvalidInput("ECS auth requires AWS_CONTAINER_CREDENTIALS_RELATIVE_URI or FULL_URI".into()));
        };
        let hdrs: Vec<(&str, &str)> = auth_hdr.as_deref().map(|t| ("Authorization", t)).into_iter().collect();
        let secrets: Vec<&str> = auth_hdr.as_deref().into_iter().collect();
        let resp = self.inner.meta_http.send(HttpMethod::Get, &url, &HttpAuth::None, &hdrs, b"")
            .map_err(|e| LakehouseError::Transport(crate::auth_jwt::scrub_error_text(e.to_string(), &secrets)))?;
        if resp.status != 200 {
            let snip = crate::auth_jwt::sanitize_http_error_snippet(&resp.body, &secrets);
            return Err(LakehouseError::Transport(format!("ECS metadata credentials HTTP {}: {snip}", resp.status)));
        }
        parse_metadata_creds_json(&resp.body)
    }

    fn resolve_imdsv2(&self) -> Result<CachedAwsCreds, LakehouseError> {
        let base = self.inner.params.endpoints.imds_base_url.as_deref().unwrap_or(DEFAULT_IMDS_BASE).trim_end_matches('/');
        let tok_resp = self.inner.meta_http.send(
            HttpMethod::Put, &format!("{base}/latest/api/token"), &HttpAuth::None,
            &[("X-aws-ec2-metadata-token-ttl-seconds", IMDS_TOKEN_TTL_SECS)], b"",
        )?;
        if tok_resp.status != 200 {
            let snip = crate::auth_jwt::sanitize_http_error_snippet(&tok_resp.body, &[]);
            return Err(LakehouseError::Transport(format!("IMDSv2 token PUT failed HTTP {}: {snip}", tok_resp.status)));
        }
        let token = tok_resp.body_lossy().trim().to_string();
        if token.is_empty() {
            return Err(LakehouseError::Transport("IMDSv2 returned empty session token".into()));
        }
        let secrets = [token.as_str()];
        let hdr = [("X-aws-ec2-metadata-token", token.as_str())];
        let role_resp = self.inner.meta_http.send(HttpMethod::Get, &format!("{base}/latest/meta-data/iam/security-credentials/"), &HttpAuth::None, &hdr, b"")
            .map_err(|e| LakehouseError::Transport(crate::auth_jwt::scrub_error_text(e.to_string(), &secrets)))?;
        if role_resp.status != 200 {
            let snip = crate::auth_jwt::sanitize_http_error_snippet(&role_resp.body, &secrets);
            return Err(LakehouseError::Transport(format!("IMDSv2 role list failed HTTP {}: {snip}", role_resp.status)));
        }
        let role_body = role_resp.body_lossy();
        let role = role_body.lines().map(str::trim).find(|l| !l.is_empty())
            .ok_or_else(|| LakehouseError::Transport("IMDSv2 returned no IAM role name".into()))?;
        let cred_url = format!("{base}/latest/meta-data/iam/security-credentials/{}", uri_encode_component(role));
        let cred_resp = self.inner.meta_http.send(HttpMethod::Get, &cred_url, &HttpAuth::None, &hdr, b"")
            .map_err(|e| LakehouseError::Transport(crate::auth_jwt::scrub_error_text(e.to_string(), &secrets)))?;
        if cred_resp.status != 200 {
            let snip = crate::auth_jwt::sanitize_http_error_snippet(&cred_resp.body, &secrets);
            return Err(LakehouseError::Transport(format!("IMDSv2 role '{role}' creds failed HTTP {}: {snip}", cred_resp.status)));
        }
        parse_metadata_creds_json(&cred_resp.body)
    }

    fn resolve_profile(&self) -> Result<Option<CachedAwsCreds>, LakehouseError> {
        let profile = self.inner.params.profile.clone().or_else(|| self.get_env("AWS_PROFILE")).unwrap_or_else(|| "default".into());
        let path = self.inner.params.endpoints.credentials_file.clone()
            .or_else(|| self.get_env("AWS_SHARED_CREDENTIALS_FILE").map(PathBuf::from))
            .or_else(|| self.get_env("HOME").or_else(|| self.get_env("USERPROFILE")).map(|h| PathBuf::from(h).join(".aws").join("credentials")));
        let Some(p) = path else { return Ok(None); };
        let Ok(raw) = fs::read_to_string(&p) else { return Ok(None); };
        Ok(parse_aws_credentials_ini(&raw, &profile).map(|c| CachedAwsCreds { creds: Some(c), refresh_at_secs: None }))
    }
}

fn now_unix_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}
