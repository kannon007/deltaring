//! Pure Safe-Rust Apache Iceberg REST Catalog OpenAPI v1 HTTP Client
//! (`deltaring-connectors::lakehouse::iceberg_rest_client`).
//!
//! Supports `none`/`bearer`/`basic`/`oauth2`/`sigv4` auth via [`RestAuthProvider`],
//! `X-Iceberg-Access-Delegation: vended-credentials`, `%1F` multi-level namespaces,
//! `GET /v1/config` prefix discovery, and automatic single retry on `401`/`403 ExpiredToken`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use deltaring_connector::{IcebergRestSinkConfig, IcebergRestSourceConfig, TlsConfigSpec};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::LakehouseError;
use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, HttpResponse, SyncHttpClient,
};
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergSchema, TableMetadataV2};
use crate::lakehouse::iceberg_rest_auth::RestAuthProvider;

const VENDED_DELEGATION_HDR: (&str, &str) = ("X-Iceberg-Access-Delegation", "vended-credentials");

fn collect_auth_secrets(auth_hdrs: &[(String, String)], out: &mut Vec<String>) {
    for (k, v) in auth_hdrs {
        if !matches!(k.to_ascii_lowercase().as_str(), "authorization" | "proxy-authorization" | "x-amz-security-token" | "x-api-key" | "cookie") { continue; }
        if !v.is_empty() { out.push(v.clone()); }
        if let Some(tok) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            if !tok.is_empty() { out.push(tok.to_string()); }
        } else if let Some(b64) = v.strip_prefix("Basic ").or_else(|| v.strip_prefix("basic ")) {
            if !b64.is_empty() { out.push(b64.to_string()); }
            if let Ok(s) = crate::auth_crypto::base64_decode(b64.trim()).and_then(|raw| String::from_utf8(raw).map_err(|_| "")) {
                if let Some((_, pw)) = s.split_once(':') { if !pw.is_empty() { out.push(pw.to_string()); } }
                if !s.is_empty() { out.push(s); }
            }
        } else if let Some(sig) = v.split("Signature=").nth(1) { if !sig.is_empty() { out.push(sig.to_string()); } }
    }
}

fn format_rest_http_error(ctx: &str, status: u16, body: &[u8], secrets: &[String]) -> LakehouseError {
    let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    LakehouseError::Transport(format!("{ctx} HTTP {status}: {}", crate::http_sync::sanitize_http_error_snippet(body, &refs)))
}

/// Splits a dot-delimited (or `\x1f`-delimited) Iceberg namespace into ordered levels.
pub fn split_namespace_levels(namespace: &str) -> Vec<&str> {
    let trimmed = namespace.trim();
    if trimmed.is_empty() { return Vec::new(); }
    if trimmed.contains('\x1f') {
        trimmed.split('\x1f').filter(|s| !s.is_empty()).collect()
    } else {
        trimmed.split('.').filter(|s| !s.is_empty()).collect()
    }
}

/// Encodes a single- or multi-level namespace for Iceberg REST URLs, joining levels by `%1F`.
pub fn encode_rest_namespace(namespace: &str) -> String {
    split_namespace_levels(namespace).into_iter().map(uri_encode_component).collect::<Vec<_>>().join("%1F")
}

#[derive(Clone, Debug)]
pub struct IcebergRestClientConfig {
    pub uri: String,
    pub warehouse: Option<String>,
    pub prefix: Option<String>,
    pub auth: HttpAuth,
    pub auth_provider: Option<RestAuthProvider>,
    pub vended_credentials: bool,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_commit_retries: usize,
    pub tls: Option<TlsConfigSpec>,
}

impl IcebergRestClientConfig {
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            uri: uri.into(), warehouse: None, prefix: None, auth: HttpAuth::None,
            auth_provider: None, vended_credentials: false, connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30), max_commit_retries: 4, tls: None,
        }
    }

    pub fn with_auth_provider(mut self, provider: RestAuthProvider) -> Self { self.auth_provider = Some(provider); self }
    pub fn with_vended_credentials(mut self, enabled: bool) -> Self { self.vended_credentials = enabled; self }

    pub fn from_source_config(c: &IcebergRestSourceConfig) -> Result<Self, LakehouseError> {
        let http = build_http_client(c.connect_timeout_ms, c.io_timeout_ms, c.tls.clone())?;
        let provider = RestAuthProvider::from_source_config(c, http)?;
        Ok(Self::from_parts(&c.uri, c.warehouse.clone(), c.prefix.clone(), provider, c.vended_credentials, c.connect_timeout_ms, c.io_timeout_ms, c.tls.clone()))
    }

    pub fn from_sink_config(c: &IcebergRestSinkConfig) -> Result<Self, LakehouseError> {
        let http = build_http_client(c.connect_timeout_ms, c.io_timeout_ms, c.tls.clone())?;
        let provider = RestAuthProvider::from_sink_config(c, http)?;
        Ok(Self::from_parts(&c.uri, c.warehouse.clone(), c.prefix.clone(), provider, c.vended_credentials, c.connect_timeout_ms, c.io_timeout_ms, c.tls.clone()))
    }

    #[allow(clippy::too_many_arguments)]
    fn from_parts(
        uri: &str, warehouse: Option<String>, prefix: Option<String>, provider: RestAuthProvider,
        vended: bool, conn_ms: u64, io_ms: u64, tls: Option<TlsConfigSpec>,
    ) -> Self {
        let mut cfg = Self::new(uri).with_auth_provider(provider).with_vended_credentials(vended);
        cfg.warehouse = warehouse; cfg.prefix = prefix; cfg.tls = tls;
        cfg.connect_timeout = Duration::from_millis(conn_ms.max(100)); cfg.io_timeout = Duration::from_millis(io_ms.max(100));
        cfg
    }
}

fn build_http_client(conn_ms: u64, io_ms: u64, tls: Option<TlsConfigSpec>) -> Result<SyncHttpClient, LakehouseError> {
    SyncHttpClient::new(HttpClientConfig { connect_timeout: Duration::from_millis(conn_ms.max(100)), io_timeout: Duration::from_millis(io_ms.max(100)), tls, ..HttpClientConfig::default() })
}
fn is_sensitive_rest_config_key(key: &str) -> bool {
    let u = key.to_ascii_uppercase();
    ["SECRET", "TOKEN", "PASSWORD", "KEY", "CREDENTIAL", "AUTH"].iter().any(|p| u.contains(p))
}
fn redact_config_map(m: &BTreeMap<String, String>) -> BTreeMap<&str, &str> {
    m.iter().map(|(k, v)| (k.as_str(), if is_sensitive_rest_config_key(k) { "[REDACTED]" } else { v.as_str() })).collect()
}

#[derive(Clone, Deserialize)]
pub struct RestCatalogConfigResponse {
    #[serde(default)]
    pub defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
}
impl fmt::Debug for RestCatalogConfigResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestCatalogConfigResponse")
            .field("defaults", &redact_config_map(&self.defaults)).field("overrides", &redact_config_map(&self.overrides)).finish()
    }
}

#[derive(Clone, Deserialize)]
pub struct RestStorageCredential {
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
}
impl fmt::Debug for RestStorageCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestStorageCredential")
            .field("prefix", &self.prefix).field("config", &redact_config_map(&self.config)).finish()
    }
}

#[derive(Clone, Deserialize)]
pub struct RestLoadTableResponse {
    #[serde(rename = "metadata-location", default)]
    pub metadata_location: Option<String>,
    pub metadata: TableMetadataV2,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Vec<RestStorageCredential>,
}
impl fmt::Debug for RestLoadTableResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestLoadTableResponse")
            .field("metadata_location", &self.metadata_location).field("metadata", &self.metadata)
            .field("config", &redact_config_map(&self.config)).field("storage_credentials", &self.storage_credentials).finish()
    }
}

fn prefix_matches_location(location: &str, prefix: &str) -> bool {
    let p = prefix.trim().trim_end_matches('/');
    if p.is_empty() { return true; }
    let loc = location.trim().trim_end_matches('/');
    loc == p || loc.strip_prefix(p).is_some_and(|rest| rest.starts_with('/'))
}

impl RestLoadTableResponse {
    /// Merges top-level `config` with the longest `/`-boundary matching `storage-credentials`
    /// entry so scoped credentials always take precedence over top-level defaults.
    pub fn effective_storage_config(&self) -> BTreeMap<String, String> {
        let mut merged = self.config.clone();
        if let Some(best) = self.storage_credentials.iter()
            .filter(|sc| prefix_matches_location(&self.metadata.location, &sc.prefix))
            .max_by_key(|sc| sc.prefix.trim().trim_end_matches('/').len())
        {
            merged.extend(best.config.clone());
        }
        merged
    }
}

pub(crate) enum RestCommitOutcome {
    Committed(Box<RestLoadTableResponse>),
    Conflict,
    Rejected4xx(LakehouseError),
    Ambiguous(LakehouseError),
}

#[derive(Deserialize)]
struct ListNamespacesResponse {
    #[serde(default)]
    namespaces: Vec<Vec<String>>,
}

#[derive(Clone, Debug)]
pub struct IcebergRestClient {
    base_uri: String,
    prefix: Option<String>,
    auth: RestAuthProvider,
    vended_credentials: bool,
    http: SyncHttpClient,
    max_commit_retries: usize,
}

impl IcebergRestClient {
    pub fn connect(cfg: IcebergRestClientConfig) -> Result<Self, LakehouseError> {
        let warehouse = cfg.warehouse.clone();
        let mut client = Self::connect_without_config_probe(cfg)?;
        if let Some(cat_cfg) = client.fetch_config_for_connect(warehouse.as_deref())? {
            client.apply_discovered_config(&cat_cfg);
        }
        Ok(client)
    }

    /// Constructs the client without silently swallowing `/v1/config` failures (for live doctor).
    pub fn connect_without_config_probe(cfg: IcebergRestClientConfig) -> Result<Self, LakehouseError> {
        let base_uri = cfg.uri.trim().trim_end_matches('/').to_string();
        if base_uri.is_empty() {
            return Err(LakehouseError::InvalidInput("Iceberg REST uri must be non-empty".into()));
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout, io_timeout: cfg.io_timeout, tls: cfg.tls.clone(),
            ..HttpClientConfig::default()
        })?;
        let auth = cfg.auth_provider.unwrap_or_else(|| RestAuthProvider::from_http_auth(cfg.auth));
        Ok(Self {
            base_uri, prefix: cfg.prefix.filter(|p| !p.trim().is_empty()), auth,
            vended_credentials: cfg.vended_credentials, http, max_commit_retries: cfg.max_commit_retries.max(1),
        })
    }

    pub fn apply_discovered_config(&mut self, cat_cfg: &RestCatalogConfigResponse) {
        if self.prefix.is_none() {
            self.prefix = cat_cfg.overrides.get("prefix").or_else(|| cat_cfg.defaults.get("prefix")).map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        }
    }

    pub fn max_commit_retries(&self) -> usize { self.max_commit_retries }
    pub fn discovered_prefix(&self) -> Option<&str> { self.prefix.as_deref() }
    pub fn vended_credentials_enabled(&self) -> bool { self.vended_credentials }
    pub fn auth_mode_name(&self) -> &'static str { self.auth.mode_name() }

    fn api_url(&self, suffix: &str) -> String {
        match self.prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
            Some(p) => format!("{}/v1/{}/{}", self.base_uri, p.trim_matches('/'), suffix.trim_start_matches('/')),
            None => format!("{}/v1/{}", self.base_uri, suffix.trim_start_matches('/')),
        }
    }

    fn send_authed(
        &self, method: HttpMethod, url: &str, extra_headers: &[(&str, &str)], body: &[u8],
    ) -> Result<(HttpResponse, Vec<String>), LakehouseError> {
        let mut secrets = Vec::new();
        crate::http_sync::collect_url_secrets(url, &mut secrets);
        for attempt in 0..2 {
            let auth_hdrs = self.auth.headers_for_request(method, url, extra_headers, body)?;
            collect_auth_secrets(&auth_hdrs, &mut secrets);
            let mut all_hdrs: Vec<(&str, &str)> = Vec::with_capacity(extra_headers.len() + auth_hdrs.len());
            all_hdrs.extend_from_slice(extra_headers);
            for (k, v) in &auth_hdrs { all_hdrs.push((k.as_str(), v.as_str())); }
            let resp = self.http.send(method, url, &HttpAuth::None, &all_hdrs, body).map_err(|e| {
                let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
                LakehouseError::Transport(crate::http_sync::scrub_error_text(e.to_string(), &refs))
            })?;
            if attempt == 0 && self.auth.should_retry_status(resp.status, &resp.body) { self.auth.invalidate(); continue; }
            return Ok((resp, secrets));
        }
        Err(LakehouseError::Transport("Iceberg REST request failed after auth token refresh".into()))
    }

    fn config_url(&self, warehouse: Option<&str>) -> String {
        match warehouse.map(str::trim).filter(|w| !w.is_empty()) {
            Some(w) => format!("{}/v1/config?warehouse={}", self.base_uri, uri_encode_component(w)),
            None => format!("{}/v1/config", self.base_uri),
        }
    }

    fn fetch_config_for_connect(&self, warehouse: Option<&str>) -> Result<Option<RestCatalogConfigResponse>, LakehouseError> {
        let (resp, secrets) = self.send_authed(HttpMethod::Get, &self.config_url(warehouse), &[("Accept", "application/json")], b"")?;
        match resp.status {
            200 => Ok(Some(serde_json::from_slice(&resp.body)?)),
            404 | 405 | 501 => Ok(None),
            st => Err(format_rest_http_error("Iceberg REST /v1/config", st, &resp.body, &secrets)),
        }
    }

    pub fn fetch_config(&self, warehouse: Option<&str>) -> Result<RestCatalogConfigResponse, LakehouseError> {
        let (resp, secrets) = self.send_authed(HttpMethod::Get, &self.config_url(warehouse), &[("Accept", "application/json")], b"")?;
        if resp.status != 200 { return Err(format_rest_http_error("Iceberg REST /v1/config", resp.status, &resp.body, &secrets)); }
        Ok(serde_json::from_slice(&resp.body)?)
    }

    pub fn list_namespaces(&self) -> Result<Vec<Vec<String>>, LakehouseError> {
        let (resp, secrets) = self.send_authed(HttpMethod::Get, &self.api_url("namespaces"), &[("Accept", "application/json")], b"")?;
        if resp.status != 200 { return Err(format_rest_http_error("Iceberg REST list namespaces", resp.status, &resp.body, &secrets)); }
        Ok(serde_json::from_slice::<ListNamespacesResponse>(&resp.body)?.namespaces)
    }
    pub fn namespace_exists(&self, namespace: &str) -> Result<bool, LakehouseError> {
        let url = self.api_url(&format!("namespaces/{}", encode_rest_namespace(namespace)));
        let (resp, secrets) = self.send_authed(HttpMethod::Get, &url, &[("Accept", "application/json")], b"")?;
        match resp.status { 200 | 204 => Ok(true), 404 => Ok(false), st => Err(format_rest_http_error(&format!("Iceberg REST namespace '{namespace}'"), st, &resp.body, &secrets)) }
    }

    pub fn ensure_namespace(&self, namespace: &str) -> Result<(), LakehouseError> {
        let levels = split_namespace_levels(namespace);
        if levels.is_empty() { return Err(LakehouseError::InvalidInput("Iceberg REST namespace must be non-empty".into())); }
        let url = self.api_url("namespaces");
        for end in 1..=levels.len() {
            let body = serde_json::to_vec(&json!({ "namespace": &levels[..end], "properties": {} }))?;
            let (resp, secrets) = self.send_authed(HttpMethod::Post, &url, &[("Content-Type", "application/json"), ("Accept", "application/json")], &body)?;
            if !matches!(resp.status, 200 | 201 | 409) {
                return Err(format_rest_http_error(&format!("Iceberg REST create namespace '{namespace}'"), resp.status, &resp.body, &secrets));
            }
        }
        Ok(())
    }

    pub fn load_table(&self, namespace: &str, table: &str) -> Result<Option<RestLoadTableResponse>, LakehouseError> {
        let url = self.api_url(&format!("namespaces/{}/tables/{}", encode_rest_namespace(namespace), uri_encode_component(table)));
        let mut hdrs = vec![("Accept", "application/json")];
        if self.vended_credentials { hdrs.push(VENDED_DELEGATION_HDR); }
        let (resp, secrets) = self.send_authed(HttpMethod::Get, &url, &hdrs, b"")?;
        match resp.status {
            200 => Ok(Some(serde_json::from_slice(&resp.body)?)),
            404 => Ok(None),
            st => Err(format_rest_http_error("Iceberg REST load table", st, &resp.body, &secrets)),
        }
    }

    pub(crate) fn create_table_classified(
        &self, namespace: &str, table: &str, schema: &IcebergSchema,
        partition_spec: Option<&IcebergPartitionSpec>, location: Option<&str>,
    ) -> Result<Option<RestLoadTableResponse>, LakehouseError> {
        let _ = self.ensure_namespace(namespace);
        let url = self.api_url(&format!("namespaces/{}/tables", encode_rest_namespace(namespace)));
        let mut payload = json!({ "name": table, "schema": schema });
        if let Some(ps) = partition_spec { payload["partition-spec"] = serde_json::to_value(ps)?; }
        if let Some(loc) = location { payload["location"] = Value::String(loc.to_string()); }
        let body = serde_json::to_vec(&payload)?;
        let mut hdrs = vec![("Content-Type", "application/json"), ("Accept", "application/json")];
        if self.vended_credentials { hdrs.push(VENDED_DELEGATION_HDR); }
        let (resp, secrets) = self.send_authed(HttpMethod::Post, &url, &hdrs, &body)?;
        if matches!(resp.status, 200 | 201) { return Ok(Some(serde_json::from_slice(&resp.body)?)); }
        if resp.status == 409 { return Ok(None); }
        Err(format_rest_http_error("Iceberg REST create table", resp.status, &resp.body, &secrets))
    }

    pub fn create_table(&self, ns: &str, tbl: &str, schema: &IcebergSchema, ps: Option<&IcebergPartitionSpec>, loc: Option<&str>) -> Result<RestLoadTableResponse, LakehouseError> {
        self.create_table_classified(ns, tbl, schema, ps, loc)?.ok_or_else(|| LakehouseError::Transport("Iceberg REST create table HTTP 409: table already exists".into()))
    }

    pub(crate) fn commit_table_classified(
        &self, namespace: &str, table: &str, requirements: &[Value], updates: &[Value],
    ) -> RestCommitOutcome {
        let url = self.api_url(&format!("namespaces/{}/tables/{}", encode_rest_namespace(namespace), uri_encode_component(table)));
        let body = match serde_json::to_vec(&json!({ "requirements": requirements, "updates": updates })) {
            Ok(b) => b, Err(e) => return RestCommitOutcome::Rejected4xx(LakehouseError::from(e)),
        };
        let (resp, secrets) = match self.send_authed(HttpMethod::Post, &url, &[("Content-Type", "application/json"), ("Accept", "application/json")], &body) {
            Ok(r) => r, Err(e) => return RestCommitOutcome::Ambiguous(e),
        };
        match resp.status {
            200 | 201 => match serde_json::from_slice(&resp.body) {
                Ok(parsed) => RestCommitOutcome::Committed(Box::new(parsed)), Err(e) => RestCommitOutcome::Ambiguous(LakehouseError::from(e)),
            },
            409 | 412 => RestCommitOutcome::Conflict,
            400 | 404 | 422 => RestCommitOutcome::Rejected4xx(format_rest_http_error("Iceberg REST commit", resp.status, &resp.body, &secrets)),
            st => RestCommitOutcome::Ambiguous(format_rest_http_error("Iceberg REST commit", st, &resp.body, &secrets)),
        }
    }

    pub fn commit_table(&self, ns: &str, tbl: &str, reqs: &[Value], upds: &[Value]) -> Result<RestLoadTableResponse, LakehouseError> {
        match self.commit_table_classified(ns, tbl, reqs, upds) {
            RestCommitOutcome::Committed(r) => Ok(*r),
            RestCommitOutcome::Conflict => Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 }),
            RestCommitOutcome::Rejected4xx(e) | RestCommitOutcome::Ambiguous(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_credential_and_load_table_debug_redacts_sensitive_keys() {
        let ephem_sk = ["ephem", "s3", "sec", "101"].join("_");
        let ephem_st = ["ephem", "sess", "tok", "202"].join("_");
        let ephem_pw = ["ephem", "db", "pw", "303"].join("_");
        let ephem_auth = ["ephem", "hdr", "auth", "404"].join("_");
        let ephem_cred = ["ephem", "oauth", "cred", "505"].join("_");
        let ephem_ak = ["ephem", "ak", "val", "606"].join("_");

        let cred = RestStorageCredential {
            prefix: "s3://lake/wh".into(),
            config: BTreeMap::from([
                ("s3.access-key-id".into(), ephem_ak.clone()),
                ("s3.secret-access-key".into(), ephem_sk.clone()),
                ("s3.session-token".into(), ephem_st.clone()),
                ("client.region".into(), "us-east-1".into()),
            ]),
        };
        let cred_dbg = format!("{cred:?}");
        for s in [&ephem_ak, &ephem_sk, &ephem_st] {
            assert!(!cred_dbg.contains(s), "RestStorageCredential Debug leaked secret: {cred_dbg}");
        }
        assert!(cred_dbg.contains("us-east-1") && cred_dbg.contains("[REDACTED]"));

        let meta = TableMetadataV2 {
            format_version: 2, table_uuid: "11111111-1111-4111-8111-111111111111".into(),
            location: "s3://lake/wh/t".into(), last_sequence_number: 0, last_updated_ms: 1,
            last_column_id: 0, current_schema_id: 0, schemas: Vec::new(), default_spec_id: 0,
            partition_specs: Vec::new(), last_partition_id: 0, default_sort_order_id: 0,
            sort_orders: Vec::new(), properties: BTreeMap::new(), current_snapshot_id: None,
            refs: BTreeMap::new(), snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
        };
        let load = RestLoadTableResponse {
            metadata_location: Some("s3://lake/wh/t/metadata/v1.json".into()),
            metadata: meta,
            config: BTreeMap::from([
                ("token".into(), ephem_st.clone()),
                ("jdbc.password".into(), ephem_pw.clone()),
                ("header.Authorization".into(), ephem_auth.clone()),
                ("oauth2.credential".into(), ephem_cred.clone()),
                ("s3.endpoint".into(), "https://s3.example.test".into()),
            ]),
            storage_credentials: vec![cred],
        };
        let load_dbg = format!("{load:?}");
        for s in [&ephem_ak, &ephem_sk, &ephem_st, &ephem_pw, &ephem_auth, &ephem_cred] {
            assert!(!load_dbg.contains(s), "RestLoadTableResponse Debug leaked secret: {load_dbg}");
        }
        assert!(load_dbg.contains("https://s3.example.test") && load_dbg.contains("[REDACTED]"));

        let cat = RestCatalogConfigResponse {
            defaults: BTreeMap::from([("prefix".into(), "wh1".into()), ("token".into(), ephem_st.clone())]),
            overrides: BTreeMap::from([("s3.secret-access-key".into(), ephem_sk.clone())]),
        };
        let cat_dbg = format!("{cat:?}");
        assert!(!cat_dbg.contains(&ephem_st) && !cat_dbg.contains(&ephem_sk));
        assert!(cat_dbg.contains("wh1") && cat_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn create_table_classified_maps_409_without_substring_marker() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        let ln = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = ln.local_addr().unwrap();
        let th = std::thread::spawn(move || {
            for _ in 0..4 {
                let Ok((mut s, _)) = ln.accept() else { break };
                let (mut raw, mut buf) = (Vec::new(), [0u8; 2048]);
                let hdr_end = loop {
                    let n = s.read(&mut buf).unwrap_or(0);
                    if n == 0 { break raw.len(); }
                    raw.extend_from_slice(&buf[..n]);
                    if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") { break p + 4; }
                };
                let head = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
                let cl: usize = head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim().eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
                }).unwrap_or(0);
                while raw.len() < hdr_end + cl {
                    let n = s.read(&mut buf).unwrap_or(0);
                    if n == 0 { break; }
                    raw.extend_from_slice(&buf[..n]);
                }
                let (st, body) = if head.contains("/tables") { (409, "conflict") } else { (200, "{}") };
                let _ = write!(s, "HTTP/1.1 {st} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                let _ = s.flush();
            }
        });
        let cli = IcebergRestClient::connect_without_config_probe(IcebergRestClientConfig::new(format!("http://{addr}"))).unwrap();
        let sc = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: Vec::new() };
        assert!(cli.create_table_classified("ns", "t", &sc, None, None).unwrap().is_none());
        assert!(cli.create_table("ns", "t", &sc, None, None).is_err());
        let _ = th.join();
    }
}
