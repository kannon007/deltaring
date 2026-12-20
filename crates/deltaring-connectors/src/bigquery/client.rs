//! Google BigQuery REST v2, OAuth2/JWT & Resumable Upload Pure-HTTPS Client (`bigquery::client`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `tokio`, built atop `crate::auth_jwt` + pooled
//! `build_ureq_agent` (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`, exact `308` resumable upload status).

#![forbid(unsafe_code)]

use std::path::Path;
use std::time::{Duration, Instant};

use deltaring_connector::{
    build_ureq_agent, BigQueryAuthMode, BigQuerySinkConfig, BigQuerySourceConfig, ConnectorError,
    RedactedString, TlsConfigSpec,
};
use serde::Deserialize;
use serde_json::{json, Value};
use ureq::Agent;

use crate::auth_jwt::{exchange_google_jwt_for_token, CachedBearerToken};
use crate::bigquery::types::BqFieldSpec;
use crate::http_sync::{
    read_ureq_response, uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, HttpResponse,
    SyncHttpClient, DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};

pub const DEFAULT_BQ_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
pub const DEFAULT_GCE_METADATA_URL: &str = "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";
pub const BQ_OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";
pub const DEFAULT_MULTIPART_LIMIT_BYTES: usize = 4 * 1024 * 1024;
const MULTIPART_BOUNDARY: &str = "deltaring_bq_load_boundary_v1";

#[derive(Deserialize)]
struct ServiceAccountJson {
    client_email: String, private_key: String,
    #[serde(default)] token_uri: Option<String>, #[serde(default)] private_key_id: Option<String>,
}
#[derive(Copy, Clone)]
enum BqMethod { Get, Post, Put, Patch, Delete }
#[derive(Clone, Debug)]
enum BqAuthState {
    ServiceAccount {
        client_email: String, private_key: String, token_uri: String,
        private_key_id: Option<String>, token_http: SyncHttpClient, cache: CachedBearerToken,
    },
    GceMetadata { metadata_url: String, meta_http: SyncHttpClient, cache: CachedBearerToken },
    BearerToken(String),
}
impl BqAuthState {
    fn mode_name(&self) -> &'static str {
        match self { Self::ServiceAccount { .. } => "service_account", Self::GceMetadata { .. } => "gce_metadata", Self::BearerToken(_) => "bearer_token" }
    }
    fn is_refreshable(&self) -> bool { !matches!(self, Self::BearerToken(_)) }
    fn invalidate(&self) {
        if let Self::ServiceAccount { cache, .. } | Self::GceMetadata { cache, .. } = self { cache.invalidate(); }
    }
}

#[derive(Clone, Debug)]
pub struct BqDatasetMeta { pub dataset_id: String, pub location: Option<String> }
#[derive(Clone, Debug)]
pub struct BqTableMeta { pub table_id: String, pub fields: Vec<BqFieldSpec>, pub num_rows: u64, pub pk_columns: Vec<String> }
#[derive(Clone, Debug)]
pub struct BqJobOutcome { pub job_id: String, pub was_duplicate: bool, pub job: Value }
#[derive(Clone, Debug)]
pub struct BqQueryParam { pub name: String, pub bq_type: String, pub value: String }
#[derive(Clone, Debug)]
pub struct BqTableDataPage { pub rows: Vec<Value>, pub total_rows: Option<u64>, pub page_token: Option<String> }
#[derive(Clone, Debug)]
pub struct BqQueryResultsPage { pub fields: Vec<BqFieldSpec>, pub rows: Vec<Value>, pub total_rows: Option<u64>, pub page_token: Option<String> }

/// Pure Safe-Rust synchronous Google BigQuery REST v2 + Resumable Upload HTTP client.
#[derive(Clone)]
pub struct BigQueryClient {
    agent: Agent, base_url: String, project_id: String, location: String, io_timeout: Duration,
    multipart_limit_bytes: usize, resumable_chunk_bytes: usize, auth: BqAuthState,
}

impl BigQueryClient {
    pub fn from_source_config(cfg: &BigQuerySourceConfig) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        Self::build(cfg.resolved_base_url(), &cfg.project_id, &cfg.location, cfg.auth_mode, cfg.credentials_path.as_deref(), cfg.credentials_json.as_ref(), cfg.bearer_token.as_ref(), cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref())
    }
    pub fn from_sink_config(cfg: &BigQuerySinkConfig) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        Self::build(cfg.resolved_base_url(), &cfg.project_id, &cfg.location, cfg.auth_mode, cfg.credentials_path.as_deref(), cfg.credentials_json.as_ref(), cfg.bearer_token.as_ref(), cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref())
    }
    #[allow(clippy::too_many_arguments)]
    fn build(
        base_url: &str, project_id: &str, location: &str, auth_mode: BigQueryAuthMode,
        cred_path: Option<&Path>, cred_json: Option<&RedactedString>, bearer: Option<&RedactedString>,
        conn_ms: u64, io_ms: u64, tls: Option<&TlsConfigSpec>,
    ) -> Result<Self, ConnectorError> {
        let (ct, iot) = (Duration::from_millis(conn_ms.max(100)), Duration::from_millis(io_ms.max(100)));
        Ok(Self {
            agent: build_ureq_agent(tls, ct, iot, None)?,
            base_url: base_url.trim_end_matches('/').to_string(),
            project_id: project_id.trim().to_string(), location: location.trim().to_string(),
            io_timeout: iot, multipart_limit_bytes: DEFAULT_MULTIPART_LIMIT_BYTES,
            resumable_chunk_bytes: DEFAULT_MULTIPART_LIMIT_BYTES,
            auth: build_auth_state(auth_mode, cred_path, cred_json, bearer, ct, iot, tls)?,
        })
    }

    pub fn with_metadata_url(mut self, url: impl Into<String>) -> Self {
        if let BqAuthState::GceMetadata { ref mut metadata_url, .. } = self.auth { *metadata_url = url.into(); }
        self
    }
    pub fn with_multipart_limit(mut self, bytes: usize) -> Self { self.multipart_limit_bytes = bytes; self }
    pub fn with_resumable_chunk_bytes(mut self, bytes: usize) -> Self { self.resumable_chunk_bytes = bytes.max(1); self }
    pub fn project_id(&self) -> &str { &self.project_id }
    pub fn location(&self) -> &str { &self.location }
    pub fn base_url(&self) -> &str { &self.base_url }
    pub fn auth_mode_name(&self) -> &'static str { self.auth.mode_name() }

    pub fn acquire_token(&self) -> Result<String, ConnectorError> {
        match &self.auth {
            BqAuthState::BearerToken(tok) => Ok(tok.clone()),
            BqAuthState::ServiceAccount { client_email, private_key, token_uri, private_key_id, token_http, cache } => {
                cache.get_or_refresh(|| exchange_google_jwt_for_token(token_http, token_uri, client_email, private_key, BQ_OAUTH_SCOPE, private_key_id.as_deref()))
            }
            BqAuthState::GceMetadata { metadata_url, meta_http, cache } => cache.get_or_refresh(|| {
                let resp = meta_http.send(HttpMethod::Get, metadata_url, &HttpAuth::None, &[("Metadata-Flavor", "Google")], b"")
                    .map_err(|e| ConnectorError::Transport(format!("GCE metadata token fetch failed: {e}")))?;
                check_http_ok("gce_metadata_token", &resp)?;
                let val = parse_json(&resp.body, "gce_metadata_token")?;
                let tok = val.get("access_token").and_then(Value::as_str).filter(|s| !s.is_empty())
                    .ok_or_else(|| ConnectorError::Protocol("GCE metadata response missing 'access_token'".into()))?;
                Ok((tok.to_string(), Duration::from_secs(val.get("expires_in").and_then(Value::as_u64).unwrap_or(3600))))
            }),
        }
    }
    fn send_bq(&self, method: BqMethod, url: &str, headers: &[(&str, &str)], body: &[u8]) -> Result<HttpResponse, ConnectorError> {
        for attempt in 0..2 {
            let auth_hdr = format!("Bearer {}", self.acquire_token()?);
            let raw = match method {
                BqMethod::Get | BqMethod::Delete => {
                    let mut r = match method { BqMethod::Get => self.agent.get(url), _ => self.agent.delete(url) }.header("Authorization", &auth_hdr);
                    for &(k, v) in headers { r = r.header(k, v); }
                    r.call()
                }
                BqMethod::Post | BqMethod::Put | BqMethod::Patch => {
                    let mut r = match method { BqMethod::Post => self.agent.post(url), BqMethod::Put => self.agent.put(url), _ => self.agent.patch(url) }.header("Authorization", &auth_hdr);
                    for &(k, v) in headers { r = r.header(k, v); }
                    r.send(body)
                }
            }.map_err(|e| ConnectorError::Transport(format!("BigQuery HTTP request failed: {e}")))?;
            let resp = read_ureq_response(raw, false, DEFAULT_HTTP_MAX_RESPONSE_BYTES).map_err(|e| ConnectorError::Transport(e.to_string()))?;
            if resp.status == 401 && attempt == 0 && self.auth.is_refreshable() { self.auth.invalidate(); continue; }
            return Ok(resp);
        }
        unreachable!()
    }

    fn proj_url(&self, prefix: &str, suffix: &str) -> String {
        format!("{}{prefix}/projects/{}{suffix}", self.base_url, uri_encode_component(&self.project_id))
    }
    fn table_url(&self, dataset: &str, table: &str) -> String {
        self.proj_url("/bigquery/v2", &format!("/datasets/{}/tables/{}", uri_encode_component(dataset), uri_encode_component(table)))
    }
    pub fn get_dataset(&self, dataset: &str) -> Result<Option<BqDatasetMeta>, ConnectorError> {
        let resp = self.send_bq(BqMethod::Get, &self.proj_url("/bigquery/v2", &format!("/datasets/{}", uri_encode_component(dataset))), &[], b"")?;
        if resp.status == 404 { return Ok(None); }
        check_http_ok("get_dataset", &resp)?;
        let val = parse_json(&resp.body, "get_dataset")?;
        Ok(Some(BqDatasetMeta { dataset_id: dataset.to_string(), location: val.get("location").and_then(Value::as_str).map(String::from) }))
    }
    pub fn get_table(&self, dataset: &str, table: &str) -> Result<Option<BqTableMeta>, ConnectorError> {
        let resp = self.send_bq(BqMethod::Get, &self.table_url(dataset, table), &[], b"")?;
        if resp.status == 404 { return Ok(None); }
        check_http_ok("get_table", &resp)?;
        let val = parse_json(&resp.body, "get_table")?;
        let pk_columns = val.pointer("/tableConstraints/primaryKey/columns").and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(String::from).collect()).unwrap_or_default();
        Ok(Some(BqTableMeta { table_id: table.to_string(), fields: parse_fields(&val)?, num_rows: json_u64(val.get("numRows")).unwrap_or(0), pk_columns }))
    }
    pub fn create_table(
        &self, dataset: &str, table: &str, fields: &[BqFieldSpec], pk_columns: &[String], expiration_ms: Option<u64>,
    ) -> Result<(), ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/datasets/{}/tables", uri_encode_component(dataset)));
        let mut body = json!({ "tableReference": { "projectId": self.project_id, "datasetId": dataset, "tableId": table }, "schema": { "fields": fields } });
        if !pk_columns.is_empty() { body["tableConstraints"] = json!({ "primaryKey": { "columns": pk_columns } }); }
        if let Some(exp) = expiration_ms { body["expirationTime"] = Value::String(exp.to_string()); }
        let bytes = serde_json::to_vec(&body).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let resp = self.send_bq(BqMethod::Post, &url, &[("Content-Type", "application/json")], &bytes)?;
        if resp.status == 409 { return Ok(()); }
        check_http_ok("create_table", &resp)
    }
    pub fn patch_table_schema(&self, dataset: &str, table: &str, fields: &[BqFieldSpec]) -> Result<(), ConnectorError> {
        let bytes = serde_json::to_vec(&json!({ "schema": { "fields": fields } })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        check_http_ok("patch_table_schema", &self.send_bq(BqMethod::Patch, &self.table_url(dataset, table), &[("Content-Type", "application/json")], &bytes)?)
    }
    pub fn delete_table(&self, dataset: &str, table: &str) -> Result<(), ConnectorError> {
        let resp = self.send_bq(BqMethod::Delete, &self.table_url(dataset, table), &[], b"")?;
        if resp.status == 404 { Ok(()) } else { check_http_ok("delete_table", &resp) }
    }

    pub fn poll_job_done(&self, job_id: &str) -> Result<Value, ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/jobs/{}?location={}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        let (deadline, mut delay_ms) = (Instant::now() + self.io_timeout.max(Duration::from_secs(5)), 20u64);
        loop {
            let resp = self.send_bq(BqMethod::Get, &url, &[], b"")?;
            check_http_ok("poll_job_done", &resp)?;
            let job = parse_json(&resp.body, "poll_job_done")?;
            if job.pointer("/status/state").and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case("DONE")) {
                check_job_error(&job, job_id)?;
                return Ok(job);
            }
            if Instant::now() >= deadline { return Err(ConnectorError::Transport(format!("BigQuery job '{job_id}' timed out"))); }
            std::thread::sleep(Duration::from_millis(delay_ms));
            delay_ms = (delay_ms * 2).min(500);
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub fn upload_load_job(
        &self, job_id: &str, dataset: &str, table: &str, source_format: &str, write_disposition: &str,
        fields: Option<&[BqFieldSpec]>, payload: &[u8],
    ) -> Result<BqJobOutcome, ConnectorError> {
        let mut load = json!({
            "destinationTable": { "projectId": self.project_id, "datasetId": dataset, "tableId": table },
            "sourceFormat": source_format, "writeDisposition": write_disposition, "createDisposition": "CREATE_IF_NEEDED",
        });
        if let Some(fs) = fields { load["schema"] = json!({ "fields": fs }); }
        let meta = serde_json::to_vec(&json!({
            "jobReference": { "projectId": self.project_id, "jobId": job_id, "location": self.location },
            "configuration": { "load": load },
        })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if payload.len() <= self.multipart_limit_bytes {
            let mut body = Vec::with_capacity(meta.len() + payload.len() + 256);
            body.extend_from_slice(format!("--{MULTIPART_BOUNDARY}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n").as_bytes());
            body.extend_from_slice(&meta);
            body.extend_from_slice(format!("\r\n--{MULTIPART_BOUNDARY}\r\nContent-Type: application/octet-stream\r\n\r\n").as_bytes());
            body.extend_from_slice(payload);
            body.extend_from_slice(format!("\r\n--{MULTIPART_BOUNDARY}--\r\n").as_bytes());
            let ct = format!("multipart/related; boundary={MULTIPART_BOUNDARY}");
            let resp = self.send_bq(BqMethod::Post, &self.proj_url("/upload/bigquery/v2", "/jobs?uploadType=multipart"), &[("Content-Type", &ct)], &body)?;
            return self.finalize_job(job_id, "upload_multipart", &resp);
        }
        let total_s = payload.len().to_string();
        let init = self.send_bq(BqMethod::Post, &self.proj_url("/upload/bigquery/v2", "/jobs?uploadType=resumable"), &[
            ("Content-Type", "application/json; charset=UTF-8"), ("X-Upload-Content-Type", "application/octet-stream"), ("X-Upload-Content-Length", &total_s),
        ], &meta)?;
        if init.status == 409 { return Ok(BqJobOutcome { job_id: job_id.to_string(), was_duplicate: true, job: self.poll_job_done(job_id)? }); }
        check_http_ok("upload_resumable_init", &init)?;
        let loc = init.header("location").ok_or_else(|| ConnectorError::Protocol("BigQuery resumable init missing Location".into()))?;
        let session = if loc.starts_with("http://") || loc.starts_with("https://") { loc.to_string() } else { format!("{}/{}", self.base_url, loc.trim_start_matches('/')) };
        if payload.is_empty() {
            let resp = self.send_bq(BqMethod::Put, &session, &[("Content-Type", "application/octet-stream"), ("Content-Range", "bytes */0")], b"")?;
            return self.finalize_job(job_id, "upload_resumable_put", &resp);
        }
        let (total, step, mut off) = (payload.len(), self.resumable_chunk_bytes.max(1), 0usize);
        while off < total {
            let end = (off + step).min(total);
            let rng = format!("bytes {off}-{}/{total}", end - 1);
            let resp = self.send_bq(BqMethod::Put, &session, &[("Content-Type", "application/octet-stream"), ("Content-Range", &rng)], &payload[off..end])?;
            if resp.status == 308 && end < total { off = end; continue; }
            return self.finalize_job(job_id, "upload_resumable_put", &resp);
        }
        Err(ConnectorError::Protocol("BigQuery resumable upload ended without completion".into()))
    }
    pub fn run_query_job(&self, job_id: &str, sql: &str, params: &[BqQueryParam]) -> Result<BqJobOutcome, ConnectorError> {
        let mut q = json!({ "query": sql, "useLegacySql": false });
        if !params.is_empty() {
            q["parameterMode"] = Value::String("NAMED".into());
            q["queryParameters"] = Value::Array(params.iter().map(|p| json!({
                "name": p.name, "parameterType": { "type": p.bq_type }, "parameterValue": { "value": p.value }
            })).collect());
        }
        let body = serde_json::to_vec(&json!({
            "jobReference": { "projectId": self.project_id, "jobId": job_id, "location": self.location },
            "configuration": { "query": q },
        })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let resp = self.send_bq(BqMethod::Post, &self.proj_url("/bigquery/v2", "/jobs"), &[("Content-Type", "application/json")], &body)?;
        self.finalize_job(job_id, "run_query_job", &resp)
    }
    fn finalize_job(&self, job_id: &str, op: &str, resp: &HttpResponse) -> Result<BqJobOutcome, ConnectorError> {
        if resp.status == 409 { return Ok(BqJobOutcome { job_id: job_id.to_string(), was_duplicate: true, job: self.poll_job_done(job_id)? }); }
        check_http_ok(op, resp)?;
        let job = parse_json(&resp.body, op)?;
        let eid = job.pointer("/jobReference/jobId").and_then(Value::as_str).unwrap_or(job_id).to_string();
        if job.pointer("/status/state").and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case("DONE")) {
            check_job_error(&job, &eid)?;
            return Ok(BqJobOutcome { job_id: eid, was_duplicate: false, job });
        }
        Ok(BqJobOutcome { job_id: eid.clone(), was_duplicate: false, job: self.poll_job_done(&eid)? })
    }
    pub fn streaming_insert_all(&self, dataset: &str, table: &str, json_body: &[u8]) -> Result<(), ConnectorError> {
        let resp = self.send_bq(BqMethod::Post, &format!("{}/insertAll", self.table_url(dataset, table)), &[("Content-Type", "application/json")], json_body)?;
        check_http_ok("streaming_insert_all", &resp)?;
        let val = parse_json(&resp.body, "streaming_insert_all")?;
        if let Some(errs) = val.get("insertErrors").and_then(Value::as_array).filter(|a| !a.is_empty()) {
            return Err(ConnectorError::Protocol(format!("BigQuery insertAll rejected {} row(s): {}", errs.len(), errs[0])));
        }
        Ok(())
    }
    pub fn list_table_data(&self, dataset: &str, table: &str, start_index: u64, max_results: usize) -> Result<BqTableDataPage, ConnectorError> {
        let resp = self.send_bq(BqMethod::Get, &format!("{}/data?startIndex={start_index}&maxResults={max_results}", self.table_url(dataset, table)), &[], b"")?;
        check_http_ok("list_table_data", &resp)?;
        let val = parse_json(&resp.body, "list_table_data")?;
        Ok(BqTableDataPage {
            rows: val.get("rows").and_then(Value::as_array).cloned().unwrap_or_default(),
            total_rows: json_u64(val.get("totalRows")),
            page_token: val.get("pageToken").and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from),
        })
    }
    pub fn get_query_results(&self, job_id: &str, max_results: usize, page_token: Option<&str>) -> Result<BqQueryResultsPage, ConnectorError> {
        let mut url = self.proj_url("/bigquery/v2", &format!("/queries/{}?location={}&maxResults={max_results}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        if let Some(pt) = page_token.filter(|s| !s.is_empty()) { url.push_str("&pageToken="); url.push_str(&uri_encode_component(pt)); }
        let deadline = Instant::now() + self.io_timeout.max(Duration::from_secs(5));
        loop {
            let resp = self.send_bq(BqMethod::Get, &url, &[], b"")?;
            check_http_ok("get_query_results", &resp)?;
            let val = parse_json(&resp.body, "get_query_results")?;
            if val.get("jobComplete").and_then(Value::as_bool) == Some(false) {
                if Instant::now() >= deadline { return Err(ConnectorError::Transport(format!("BigQuery getQueryResults '{job_id}' timed out"))); }
                std::thread::sleep(Duration::from_millis(25));
                continue;
            }
            return Ok(BqQueryResultsPage {
                fields: parse_fields(&val)?, rows: val.get("rows").and_then(Value::as_array).cloned().unwrap_or_default(),
                total_rows: json_u64(val.get("totalRows")),
                page_token: val.get("pageToken").and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from),
            });
        }
    }
}

fn build_auth_state(
    mode: BigQueryAuthMode, cred_path: Option<&Path>, cred_json: Option<&RedactedString>,
    bearer: Option<&RedactedString>, connect_timeout: Duration, io_timeout: Duration, tls: Option<&TlsConfigSpec>,
) -> Result<BqAuthState, ConnectorError> {
    let mk_http = |t: Option<TlsConfigSpec>| SyncHttpClient::new(HttpClientConfig { connect_timeout, io_timeout, max_response_bytes: 1024 * 1024, max_redirects: 2, tls: t }).map_err(|e| ConnectorError::InvalidInput(e.to_string()));
    match mode {
        BigQueryAuthMode::ServiceAccount => {
            let raw = if let Some(s) = cred_json.map(RedactedString::as_str).map(str::trim).filter(|s| !s.is_empty()) {
                s.to_string()
            } else if let Some(p) = cred_path.filter(|p| !p.as_os_str().is_empty()) {
                std::fs::read_to_string(p).map_err(|e| ConnectorError::InvalidInput(format!("failed to read BigQuery credentials '{}': {e}", p.display())))?
            } else { return Err(ConnectorError::InvalidInput("BigQuery service_account auth requires credentials_path or credentials_json".into())); };
            let sa: ServiceAccountJson = serde_json::from_str(&raw).map_err(|e| ConnectorError::InvalidInput(format!("invalid BigQuery service account JSON: {e}")))?;
            if sa.client_email.trim().is_empty() || sa.private_key.trim().is_empty() {
                return Err(ConnectorError::InvalidInput("BigQuery service account JSON missing client_email or private_key".into()));
            }
            Ok(BqAuthState::ServiceAccount {
                client_email: sa.client_email, private_key: sa.private_key,
                token_uri: sa.token_uri.filter(|s| !s.trim().is_empty()).unwrap_or_else(|| DEFAULT_BQ_TOKEN_URI.into()),
                private_key_id: sa.private_key_id.filter(|s| !s.trim().is_empty()),
                token_http: mk_http(tls.cloned())?, cache: CachedBearerToken::new(),
            })
        }
        BigQueryAuthMode::GceMetadata => Ok(BqAuthState::GceMetadata { metadata_url: DEFAULT_GCE_METADATA_URL.into(), meta_http: mk_http(None)?, cache: CachedBearerToken::new() }),
        BigQueryAuthMode::BearerToken => {
            let tok = bearer.map(RedactedString::as_str).map(str::trim).filter(|s| !s.is_empty())
                .ok_or_else(|| ConnectorError::InvalidInput("BigQuery bearer_token auth requires non-empty bearer_token".into()))?;
            Ok(BqAuthState::BearerToken(tok.to_string()))
        }
    }
}

fn check_http_ok(op: &str, resp: &HttpResponse) -> Result<(), ConnectorError> {
    if (200..300).contains(&resp.status) { Ok(()) } else { Err(ConnectorError::Transport(format!("BigQuery {op} failed with HTTP {}: {}", resp.status, resp.body_lossy()))) }
}
fn check_job_error(job: &Value, job_id: &str) -> Result<(), ConnectorError> {
    if let Some(err) = job.pointer("/status/errorResult").filter(|v| !v.is_null()) {
        return Err(ConnectorError::Protocol(format!("BigQuery job '{job_id}' failed: {err}")));
    }
    Ok(())
}
fn parse_json(body: &[u8], op: &str) -> Result<Value, ConnectorError> {
    serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("BigQuery {op} invalid JSON: {e}")))
}
fn parse_fields(val: &Value) -> Result<Vec<BqFieldSpec>, ConnectorError> {
    Ok(val.pointer("/schema/fields").map(|v| serde_json::from_value(v.clone())).transpose().map_err(|e| ConnectorError::Protocol(format!("invalid BigQuery schema fields: {e}")))?.unwrap_or_default())
}
fn json_u64(v: Option<&Value>) -> Option<u64> {
    v.and_then(|x| x.as_u64().or_else(|| x.as_str().and_then(|s| s.parse::<u64>().ok())))
}
