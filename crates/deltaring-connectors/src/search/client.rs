//! Pooled HTTP Client & Auth (None / Basic / API Key / Bearer / AWS SigV4) for Elasticsearch & OpenSearch.
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`), zero `tokio`: round-robin + failover across
//! endpoints over pooled Keep-Alive [`SyncHttpClient`] (`ureq` + `rustls`/`ring`).

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{
    build_ureq_agent, ConnectorError, RedactedString, SearchAuthMode, SearchSinkConfig,
    SearchSourceConfig, TlsConfigSpec,
};

use crate::auth_crypto::base64_encode;
use crate::auth_jwt::{sanitize_http_error_snippet, scrub_error_text};
use crate::error::LakehouseError;
use crate::http_sync::{
    collect_url_secrets, parse_http_url, read_ureq_response, uri_encode_component, uri_encode_path,
    HttpAuth, HttpClientConfig, HttpMethod, HttpResponse, SyncHttpClient,
    DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};
use crate::search::sigv4::{canonical_query_string, format_amz_date, sign_search_sigv4};

const DIST_UNKNOWN: u8 = 0;
const DIST_ELASTICSEARCH: u8 = 1;
const DIST_OPENSEARCH: u8 = 2;

/// Auto-detected server distribution (`GET /` -> `version.distribution`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SearchDistribution {
    Elasticsearch,
    OpenSearch,
}

impl SearchDistribution {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Elasticsearch => "elasticsearch",
            Self::OpenSearch => "opensearch",
        }
    }
}

/// Metadata parsed from `GET /` root cluster handshake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchClusterInfo {
    pub distribution: SearchDistribution,
    pub version: String,
    pub cluster_name: String,
}

#[derive(Clone)]
enum SearchAuth {
    None,
    Basic { user: String, password: String },
    ApiKey(String),
    Bearer(String),
    Sigv4 { service: String, region: String, access_key: String, secret_key: String, session_token: Option<String> },
}

impl fmt::Debug for SearchAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, "SearchAuth::None"),
            Self::Basic { user, .. } => f.debug_struct("Basic").field("user", user).field("password", &"[REDACTED]").finish(),
            Self::ApiKey(_) => write!(f, "SearchAuth::ApiKey([REDACTED])"),
            Self::Bearer(_) => write!(f, "SearchAuth::Bearer([REDACTED])"),
            Self::Sigv4 { service, region, session_token, .. } => f.debug_struct("Sigv4")
                .field("service", service).field("region", region)
                .field("access_key", &"[REDACTED]").field("secret_key", &"[REDACTED]")
                .field("session_token", &session_token.as_ref().map(|_| "[REDACTED]")).finish(),
        }
    }
}

fn opt_nonempty(opt: Option<&str>) -> Option<String> {
    opt.map(str::trim).filter(|s| !s.is_empty()).map(String::from)
}

fn opt_or_env(opt: Option<&str>, env_key: &str) -> Option<String> {
    opt_nonempty(opt).or_else(|| std::env::var(env_key).ok().and_then(|v| opt_nonempty(Some(&v))))
}

impl SearchAuth {
    #[allow(clippy::too_many_arguments)]
    fn from_parts(
        mode: SearchAuthMode,
        user: Option<&str>,
        password: Option<&RedactedString>,
        api_key: Option<&RedactedString>,
        token: Option<&RedactedString>,
        sigv4_service: &str,
        sigv4_region: &str,
        aws_access_key_id: Option<&str>,
        aws_secret_access_key: Option<&RedactedString>,
        aws_session_token: Option<&RedactedString>,
    ) -> Result<Self, ConnectorError> {
        let req = |opt: Option<String>, msg: &str| opt.ok_or_else(|| ConnectorError::InvalidInput(msg.into()));
        match mode {
            SearchAuthMode::None => Ok(Self::None),
            SearchAuthMode::Basic => Ok(Self::Basic {
                user: req(opt_nonempty(user), "search basic auth requires non-empty user")?,
                password: password.map(RedactedString::as_str).unwrap_or("").into(),
            }),
            SearchAuthMode::ApiKey => Ok(Self::ApiKey(req(
                opt_nonempty(api_key.map(RedactedString::as_str)),
                "search api_key auth requires non-empty api_key",
            )?)),
            SearchAuthMode::Bearer => Ok(Self::Bearer(req(
                opt_nonempty(token.map(RedactedString::as_str)),
                "search bearer auth requires non-empty token",
            )?)),
            SearchAuthMode::Sigv4 => {
                let access_key = req(
                    opt_or_env(aws_access_key_id, "AWS_ACCESS_KEY_ID"),
                    "search sigv4 requires aws_access_key_id or AWS_ACCESS_KEY_ID",
                )?;
                let secret_key = req(
                    opt_or_env(aws_secret_access_key.map(RedactedString::as_str), "AWS_SECRET_ACCESS_KEY"),
                    "search sigv4 requires aws_secret_access_key or AWS_SECRET_ACCESS_KEY",
                )?;
                let session_token = opt_or_env(aws_session_token.map(RedactedString::as_str), "AWS_SESSION_TOKEN");
                let (svc, reg) = (sigv4_service.trim(), sigv4_region.trim());
                if svc.is_empty() || reg.is_empty() {
                    return Err(ConnectorError::InvalidInput("search sigv4 requires non-empty service and region".into()));
                }
                Ok(Self::Sigv4 { service: svc.into(), region: reg.into(), access_key, secret_key, session_token })
            }
        }
    }

    fn mode_name(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Basic { .. } => "basic",
            Self::ApiKey(_) => "api_key",
            Self::Bearer(_) => "bearer",
            Self::Sigv4 { .. } => "sigv4",
        }
    }
}

/// Multi-endpoint pooled HTTP client shared across parallel `_bulk` workers and PIT source splits.
#[derive(Clone)]
pub struct SearchHttpClient {
    endpoints: Vec<String>,
    http: SyncHttpClient,
    delete_agent: ureq::Agent,
    auth: SearchAuth,
    scrub_secrets: Arc<Vec<String>>,
    rr_cursor: Arc<AtomicUsize>,
    dist_cache: Arc<AtomicU8>,
    max_response_bytes: usize,
}

impl fmt::Debug for SearchHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchHttpClient")
            .field("endpoints_count", &self.endpoints.len())
            .field("auth", &self.auth)
            .field("cached_distribution", &self.cached_distribution())
            .finish()
    }
}

impl SearchHttpClient {
    pub fn from_source_config(cfg: &SearchSourceConfig) -> Result<Self, ConnectorError> {
        let auth = SearchAuth::from_parts(
            cfg.auth_mode, cfg.user.as_deref(), cfg.password.as_ref(), cfg.api_key.as_ref(),
            cfg.token.as_ref(), &cfg.sigv4_service, &cfg.sigv4_region,
            cfg.aws_access_key_id.as_deref(), cfg.aws_secret_access_key.as_ref(), cfg.aws_session_token.as_ref(),
        )?;
        Self::build(&cfg.endpoints, auth, cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref())
    }

    pub fn from_sink_config(cfg: &SearchSinkConfig) -> Result<Self, ConnectorError> {
        let auth = SearchAuth::from_parts(
            cfg.auth_mode, cfg.user.as_deref(), cfg.password.as_ref(), cfg.api_key.as_ref(),
            cfg.token.as_ref(), &cfg.sigv4_service, &cfg.sigv4_region,
            cfg.aws_access_key_id.as_deref(), cfg.aws_secret_access_key.as_ref(), cfg.aws_session_token.as_ref(),
        )?;
        Self::build(&cfg.endpoints, auth, cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref())
    }

    fn build(
        raw_endpoints: &[String], auth: SearchAuth, connect_ms: u64, io_ms: u64, tls: Option<&TlsConfigSpec>,
    ) -> Result<Self, ConnectorError> {
        if raw_endpoints.is_empty() {
            return Err(ConnectorError::InvalidInput("search requires at least one endpoint".into()));
        }
        let mut endpoints = Vec::with_capacity(raw_endpoints.len());
        for raw in raw_endpoints {
            let trimmed = raw.trim().trim_end_matches('/');
            if trimmed.is_empty() {
                return Err(ConnectorError::InvalidInput("empty search endpoint URL".into()));
            }
            let _ = parse_http_url(trimmed)?;
            endpoints.push(trimmed.to_string());
        }
        let (connect_timeout, io_timeout) = (Duration::from_millis(connect_ms.max(1)), Duration::from_millis(io_ms.max(1)));
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout, io_timeout, max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES,
            max_redirects: 4, tls: tls.cloned(),
        })?;
        let delete_agent = build_ureq_agent(tls, connect_timeout, io_timeout, None)?;
        let scrub_secrets = Arc::new(collect_search_secrets(&endpoints, &auth));
        Ok(Self {
            endpoints, http, delete_agent, auth, scrub_secrets,
            rr_cursor: Arc::new(AtomicUsize::new(0)),
            dist_cache: Arc::new(AtomicU8::new(DIST_UNKNOWN)),
            max_response_bytes: DEFAULT_HTTP_MAX_RESPONSE_BYTES,
        })
    }

    pub fn endpoints(&self) -> &[String] { &self.endpoints }
    pub fn auth_mode_name(&self) -> &'static str { self.auth.mode_name() }

    pub(crate) fn sanitize_body(&self, body: &[u8]) -> String {
        let refs: Vec<&str> = self.scrub_secrets.iter().map(String::as_str).collect();
        sanitize_http_error_snippet(body, &refs)
    }

    pub(crate) fn scrub_text(&self, text: String) -> String {
        let refs: Vec<&str> = self.scrub_secrets.iter().map(String::as_str).collect();
        scrub_error_text(text, &refs)
    }

    pub(crate) fn format_http_error(&self, ctx: &str, resp: &HttpResponse) -> String {
        format!("{ctx} failed with HTTP {}: {}", resp.status, self.sanitize_body(&resp.body))
    }

    pub fn cached_distribution(&self) -> Option<SearchDistribution> {
        match self.dist_cache.load(Ordering::Relaxed) {
            DIST_ELASTICSEARCH => Some(SearchDistribution::Elasticsearch),
            DIST_OPENSEARCH => Some(SearchDistribution::OpenSearch),
            _ => None,
        }
    }

    /// Probes `GET /` to extract cluster metadata and auto-detect Elasticsearch vs OpenSearch.
    pub fn probe_root(&self) -> Result<SearchClusterInfo, ConnectorError> {
        let resp = self.request(HttpMethod::Get, "/", None, b"")?;
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(self.format_http_error("search root GET /", &resp)));
        }
        let val: serde_json::Value = serde_json::from_slice(&resp.body)
            .map_err(|e| ConnectorError::Protocol(format!("invalid JSON from search GET /: {e}")))?;
        let dist_field = val.pointer("/version/distribution").and_then(|v| v.as_str()).unwrap_or("");
        let is_os = dist_field.eq_ignore_ascii_case("opensearch") || resp.header("x-opensearch-version").is_some();
        let distribution = if is_os { SearchDistribution::OpenSearch } else { SearchDistribution::Elasticsearch };
        self.dist_cache.store(if is_os { DIST_OPENSEARCH } else { DIST_ELASTICSEARCH }, Ordering::Relaxed);
        Ok(SearchClusterInfo {
            distribution,
            version: val.pointer("/version/number").and_then(|v| v.as_str()).unwrap_or("unknown").into(),
            cluster_name: val.get("cluster_name").and_then(|v| v.as_str()).unwrap_or("unknown").into(),
        })
    }

    /// Returns cached distribution or runs `GET /` once to auto-detect Elasticsearch vs OpenSearch.
    pub fn detect_distribution(&self) -> Result<SearchDistribution, ConnectorError> {
        if let Some(d) = self.cached_distribution() { return Ok(d); }
        Ok(self.probe_root()?.distribution)
    }

    pub fn index_path(index: &str, suffix: &str) -> String {
        format!("/{}{suffix}", uri_encode_component(index))
    }

    pub fn request_json(&self, method: HttpMethod, path_and_query: &str, body: &[u8]) -> Result<HttpResponse, ConnectorError> {
        self.request(method, path_and_query, (!body.is_empty()).then_some("application/json"), body)
    }

    /// Executes an HTTP request with round-robin selection and automatic failover across endpoints.
    pub fn request(
        &self, method: HttpMethod, path_and_query: &str, content_type: Option<&str>, body: &[u8],
    ) -> Result<HttpResponse, ConnectorError> {
        let n = self.endpoints.len();
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        let norm_path = if path_and_query.starts_with('/') { path_and_query.to_string() } else { format!("/{path_and_query}") };
        let (mut last_err, mut last_5xx) = (None, None);
        for offset in 0..n {
            let url = format!("{}{norm_path}", self.endpoints[(start + offset) % n]);
            match self.send_single(method, &url, content_type, body) {
                Ok(resp) if matches!(resp.status, 502..=504) && offset + 1 < n => last_5xx = Some(resp),
                Ok(resp) => return Ok(resp),
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(resp) = last_5xx { return Ok(resp); }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("all search endpoints failed".into())))
    }

    fn send_single(
        &self, method: HttpMethod, url: &str, content_type: Option<&str>, body: &[u8],
    ) -> Result<HttpResponse, ConnectorError> {
        let mut owned: Vec<(String, String)> = Vec::with_capacity(6);
        owned.push(("Accept".into(), "application/json".into()));
        if let Some(ct) = content_type { owned.push(("Content-Type".into(), ct.into())); }
        let http_auth = match &self.auth {
            SearchAuth::None => HttpAuth::None,
            SearchAuth::Basic { user, password } => HttpAuth::Basic { user: user.clone(), password: password.clone() },
            SearchAuth::Bearer(tok) => HttpAuth::Bearer(tok.clone()),
            SearchAuth::ApiKey(key) => { owned.push(("Authorization".into(), format!("ApiKey {key}"))); HttpAuth::None }
            SearchAuth::Sigv4 { service, region, access_key, secret_key, session_token } => {
                let parsed = parse_http_url(url)?;
                let (raw_path, raw_query) = parsed.path_and_query.split_once('?').unwrap_or((&parsed.path_and_query, ""));
                let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0);
                let (amz_date, date_stamp) = format_amz_date(secs);
                let extra: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                let (payload_hash, auth_hdr) = sign_search_sigv4(
                    method.as_str(), &uri_encode_path(raw_path), &canonical_query_string(raw_query),
                    &parsed.host_header, &extra, body, &amz_date, &date_stamp,
                    region, service, access_key, secret_key, session_token.as_deref(),
                );
                owned.push(("x-amz-date".into(), amz_date));
                owned.push(("x-amz-content-sha256".into(), payload_hash));
                if let Some(ref st) = session_token { owned.push(("x-amz-security-token".into(), st.clone())); }
                owned.push(("Authorization".into(), auth_hdr));
                HttpAuth::None
            }
        };
        let hdr_refs: Vec<(&str, &str)> = owned.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        if method == HttpMethod::Delete && !body.is_empty() {
            return self.send_delete_with_body(url, &http_auth, &hdr_refs, body);
        }
        self.http.send(method, url, &http_auth, &hdr_refs, body).map_err(|e| match e {
            LakehouseError::InvalidInput(m) => ConnectorError::InvalidInput(self.scrub_text(m)),
            other => ConnectorError::Transport(self.scrub_text(other.to_string())),
        })
    }

    fn send_delete_with_body(
        &self, url: &str, auth: &HttpAuth, headers: &[(&str, &str)], body: &[u8],
    ) -> Result<HttpResponse, ConnectorError> {
        let has_auth = headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("authorization"));
        let auth_hdr = if has_auth { None } else { auth.to_header_value() };
        let mut req = self.delete_agent.delete(url).force_send_body();
        if let Some(ref av) = auth_hdr { req = req.header("Authorization", av.as_str()); }
        for &(k, v) in headers { req = req.header(k, v); }
        let resp = req
            .send(body)
            .map_err(|e| ConnectorError::Transport(self.scrub_text(format!("search DELETE failed: {e}"))))?;
        read_ureq_response(resp, false, self.max_response_bytes)
            .map_err(|e| ConnectorError::Transport(self.scrub_text(e.to_string())))
    }
}

fn collect_search_secrets(endpoints: &[String], auth: &SearchAuth) -> Vec<String> {
    let mut out = Vec::new();
    let mut push_ne = |s: &str| { if !s.is_empty() { out.push(s.to_string()); } };
    match auth {
        SearchAuth::None => {}
        SearchAuth::Basic { user, password } => if !password.is_empty() {
            push_ne(password);
            push_ne(&base64_encode(format!("{user}:{password}").as_bytes()));
        },
        SearchAuth::ApiKey(k) | SearchAuth::Bearer(k) => push_ne(k),
        SearchAuth::Sigv4 { access_key, secret_key, session_token, .. } => {
            push_ne(access_key); push_ne(secret_key);
            if let Some(st) = session_token { push_ne(st); }
        }
    }
    for ep in endpoints {
        collect_url_secrets(ep, &mut out);
    }
    out.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collect_search_secrets_redacts_raw_userinfo_and_skips_short_non_secret_param() {
        let user = ["ephem", "usr"].join("_");
        let pw = ["s3cr", "3t99"].join("_");
        let ui = format!("{user}:{pw}");
        let ep = format!("https://{ui}@example.invalid:9200?v=1");
        let secrets = collect_search_secrets(&[ep], &SearchAuth::None);
        let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
        let body = format!("err userinfo={ui} status=1").into_bytes();
        let scrubbed = sanitize_http_error_snippet(&body, &refs);
        assert!(!scrubbed.contains(&ui), "raw userinfo without '@' must be redacted: {scrubbed}");
        assert!(!scrubbed.contains(&pw), "password must be redacted: {scrubbed}");
        assert!(scrubbed.contains("status=1"), "short non-secret query value '1' must not be pushed as a secret: {scrubbed}");
    }
}
