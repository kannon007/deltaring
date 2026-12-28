//! Google BigQuery REST v2, OAuth2/JWT & Resumable Upload Pure-HTTPS Client (`bigquery::client`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `tokio`, built atop `crate::auth_jwt` + pooled
//! `build_ureq_agent` (`GET`/`POST`/`PUT`/`PATCH`/`DELETE`, exact `308` resumable upload status).

#![forbid(unsafe_code)]

use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant};

use deltaring_connector::{
    build_ureq_agent, BigQueryAuthMode, BigQuerySinkConfig, BigQuerySourceConfig, ConnectorError,
    RedactedString, TlsConfigSpec,
};
use serde_json::{json, Value};
use ureq::Agent;

use crate::auth_jwt::{sanitize_http_error_snippet, scrub_error_text};
pub use crate::bigquery::auth::{BQ_OAUTH_SCOPE, DEFAULT_BQ_TOKEN_URI, DEFAULT_GCE_METADATA_URL};
use crate::bigquery::auth::{build_auth_state, check_http_ok, BqAuthState};
use crate::bigquery::sql::{
    align_resumable_chunk_bytes, parse_resumable_range_next_offset, pick_multipart_boundary,
};
use crate::bigquery::types::{
    canonicalize_bq_type, check_bq_job_error, parse_bq_fields, parse_bq_json, parse_bq_pk_columns,
    parse_bq_u64, parse_has_streaming_buffer, BqFieldSpec,
};
use crate::http_sync::{
    parse_http_url, read_ureq_response, resolve_redirect_url, uri_encode_component,
    validate_followup_url, HttpResponse, ParsedHttpUrl, DEFAULT_HTTP_MAX_RESPONSE_BYTES,
};

pub const DEFAULT_MULTIPART_LIMIT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Copy, Clone)]
enum BqMethod { Get, Post, Put, Patch, Delete }

#[derive(Clone, Debug)]
pub struct BqDatasetMeta { pub dataset_id: String, pub location: Option<String> }
#[derive(Clone, Debug)]
pub struct BqTableMeta { pub table_id: String, pub fields: Vec<BqFieldSpec>, pub num_rows: u64, pub pk_columns: Vec<String>, pub has_streaming_buffer: bool }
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
    agent: Agent,
    base_url: String,
    origin: ParsedHttpUrl,
    project_id: String,
    location: String,
    io_timeout: Duration,
    multipart_limit_bytes: usize,
    resumable_chunk_bytes: usize,
    auth: BqAuthState,
}

impl fmt::Debug for BigQueryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BigQueryClient").field("base_url", &self.base_url).field("project_id", &self.project_id).field("location", &self.location).field("auth", &self.auth).finish()
    }
}

impl BigQueryClient {
    pub fn from_source_config(cfg: &BigQuerySourceConfig) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        Self::build(
            cfg.resolved_base_url(), &cfg.project_id, &cfg.location, cfg.auth_mode,
            cfg.credentials_path.as_deref(), cfg.credentials_json.as_ref(), cfg.bearer_token.as_ref(),
            cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref(),
        )
    }

    pub fn from_sink_config(cfg: &BigQuerySinkConfig) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        Self::build(
            cfg.resolved_base_url(), &cfg.project_id, &cfg.location, cfg.auth_mode,
            cfg.credentials_path.as_deref(), cfg.credentials_json.as_ref(), cfg.bearer_token.as_ref(),
            cfg.connect_timeout_ms, cfg.io_timeout_ms, cfg.tls.as_ref(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        base_url: &str, project_id: &str, location: &str, auth_mode: BigQueryAuthMode,
        cred_path: Option<&Path>, cred_json: Option<&RedactedString>, bearer: Option<&RedactedString>,
        conn_ms: u64, io_ms: u64, tls: Option<&TlsConfigSpec>,
    ) -> Result<Self, ConnectorError> {
        let trimmed_base = base_url.trim_end_matches('/').to_string();
        let origin = parse_http_url(&trimmed_base).map_err(|e| ConnectorError::InvalidInput(e.to_string()))?;
        let (ct, iot) = (Duration::from_millis(conn_ms.max(100)), Duration::from_millis(io_ms.max(100)));
        Ok(Self {
            agent: build_ureq_agent(tls, ct, iot, None)?,
            base_url: trimmed_base,
            auth: build_auth_state(auth_mode, cred_path, cred_json, bearer, ct, iot, tls, &origin)?,
            origin,
            project_id: project_id.trim().to_string(),
            location: location.trim().to_string(),
            io_timeout: iot,
            multipart_limit_bytes: DEFAULT_MULTIPART_LIMIT_BYTES,
            resumable_chunk_bytes: DEFAULT_MULTIPART_LIMIT_BYTES,
        })
    }

    pub fn with_metadata_url(mut self, url: impl Into<String>) -> Self {
        self.auth.set_metadata_url(url.into());
        self
    }
    pub fn with_multipart_limit(mut self, bytes: usize) -> Self { self.multipart_limit_bytes = bytes; self }
    pub fn with_resumable_chunk_bytes(mut self, bytes: usize) -> Self {
        self.resumable_chunk_bytes = align_resumable_chunk_bytes(bytes);
        self
    }
    pub fn project_id(&self) -> &str { &self.project_id }
    pub fn location(&self) -> &str { &self.location }
    pub fn base_url(&self) -> &str { &self.base_url }
    pub fn auth_mode_name(&self) -> &'static str { self.auth.mode_name() }
    pub fn acquire_token(&self) -> Result<String, ConnectorError> { self.auth.acquire_token() }

    fn send_bq(&self, method: BqMethod, url: &str, headers: &[(&str, &str)], body: &[u8]) -> Result<(HttpResponse, String), ConnectorError> {
        for attempt in 0..2 {
            let tok = self.acquire_token()?;
            let auth_hdr = format!("Bearer {tok}");
            let raw = match method {
                BqMethod::Get | BqMethod::Delete => {
                    let mut r = match method { BqMethod::Get => self.agent.get(url), _ => self.agent.delete(url) }
                        .header("Authorization", &auth_hdr);
                    for &(k, v) in headers { r = r.header(k, v); }
                    r.call()
                }
                BqMethod::Post | BqMethod::Put | BqMethod::Patch => {
                    let mut r = match method { BqMethod::Post => self.agent.post(url), BqMethod::Put => self.agent.put(url), _ => self.agent.patch(url) }
                        .header("Authorization", &auth_hdr);
                    for &(k, v) in headers { r = r.header(k, v); }
                    r.send(body)
                }
            }.map_err(|e| ConnectorError::Transport(scrub_error_text(format!("BigQuery HTTP request failed: {e}"), &[&tok])))?;
            let resp = read_ureq_response(raw, false, DEFAULT_HTTP_MAX_RESPONSE_BYTES)
                .map_err(|e| ConnectorError::Transport(scrub_error_text(e.to_string(), &[&tok])))?;
            if resp.status == 401 && attempt == 0 && self.auth.is_refreshable() {
                self.auth.invalidate_if_matches(&tok);
                continue;
            }
            return Ok((resp, tok));
        }
        unreachable!()
    }

    fn check_ok(&self, op: &str, resp: &HttpResponse, used_token: &str) -> Result<(), ConnectorError> {
        let mut secs = Vec::with_capacity(2);
        if !used_token.is_empty() { secs.push(used_token); }
        if let Some(s) = self.auth.static_secret() { secs.push(s); }
        check_http_ok(op, resp, &secs)
    }

    fn proj_url(&self, prefix: &str, suffix: &str) -> String {
        format!("{}{prefix}/projects/{}{suffix}", self.base_url, uri_encode_component(&self.project_id))
    }
    fn table_url(&self, dataset: &str, table: &str) -> String {
        self.proj_url("/bigquery/v2", &format!("/datasets/{}/tables/{}", uri_encode_component(dataset), uri_encode_component(table)))
    }
    pub fn get_dataset(&self, dataset: &str) -> Result<Option<BqDatasetMeta>, ConnectorError> {
        let (resp, tok) = self.send_bq(BqMethod::Get, &self.proj_url("/bigquery/v2", &format!("/datasets/{}", uri_encode_component(dataset))), &[], b"")?;
        if resp.status == 404 { return Ok(None); }
        self.check_ok("get_dataset", &resp, &tok)?;
        let val = parse_bq_json(&resp.body, "get_dataset")?;
        Ok(Some(BqDatasetMeta { dataset_id: dataset.to_string(), location: val.get("location").and_then(Value::as_str).map(String::from) }))
    }
    pub fn get_table(&self, dataset: &str, table: &str) -> Result<Option<BqTableMeta>, ConnectorError> {
        let (resp, tok) = self.send_bq(BqMethod::Get, &self.table_url(dataset, table), &[], b"")?;
        if resp.status == 404 { return Ok(None); }
        self.check_ok("get_table", &resp, &tok)?;
        let val = parse_bq_json(&resp.body, "get_table")?;
        Ok(Some(BqTableMeta {
            table_id: table.to_string(), fields: parse_bq_fields(&val)?,
            num_rows: parse_bq_u64(val.get("numRows")).unwrap_or(0),
            pk_columns: parse_bq_pk_columns(&val), has_streaming_buffer: parse_has_streaming_buffer(&val),
        }))
    }
    pub fn create_table(
        &self, dataset: &str, table: &str, fields: &[BqFieldSpec], pk_columns: &[String], expiration_ms: Option<u64>,
    ) -> Result<(), ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/datasets/{}/tables", uri_encode_component(dataset)));
        let mut body = json!({ "tableReference": { "projectId": self.project_id, "datasetId": dataset, "tableId": table }, "schema": { "fields": fields } });
        if !pk_columns.is_empty() { body["tableConstraints"] = json!({ "primaryKey": { "columns": pk_columns } }); }
        if let Some(exp) = expiration_ms { body["expirationTime"] = Value::String(exp.to_string()); }
        let bytes = serde_json::to_vec(&body).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let (resp, tok) = self.send_bq(BqMethod::Post, &url, &[("Content-Type", "application/json")], &bytes)?;
        if resp.status == 409 { return Ok(()); }
        self.check_ok("create_table", &resp, &tok)
    }
    pub fn patch_table_schema(&self, dataset: &str, table: &str, fields: &[BqFieldSpec]) -> Result<(), ConnectorError> {
        let bytes = serde_json::to_vec(&json!({ "schema": { "fields": fields } })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let (resp, tok) = self.send_bq(BqMethod::Patch, &self.table_url(dataset, table), &[("Content-Type", "application/json")], &bytes)?;
        self.check_ok("patch_table_schema", &resp, &tok)
    }
    pub fn delete_table(&self, dataset: &str, table: &str) -> Result<(), ConnectorError> {
        let (resp, tok) = self.send_bq(BqMethod::Delete, &self.table_url(dataset, table), &[], b"")?;
        if resp.status == 404 { Ok(()) } else { self.check_ok("delete_table", &resp, &tok) }
    }

    pub fn cancel_job(&self, job_id: &str) -> Result<(), ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/jobs/{}/cancel?location={}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        let (resp, tok) = self.send_bq(BqMethod::Post, &url, &[], b"")?;
        if resp.status == 404 { Ok(()) } else { self.check_ok("cancel_job", &resp, &tok) }
    }

    pub fn poll_job_done(&self, job_id: &str) -> Result<Value, ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/jobs/{}?location={}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        let (deadline, mut delay_ms) = (Instant::now() + self.io_timeout.max(Duration::from_secs(5)), 20u64);
        loop {
            let (resp, tok) = self.send_bq(BqMethod::Get, &url, &[], b"")?;
            self.check_ok("poll_job_done", &resp, &tok)?;
            let job = parse_bq_json(&resp.body, "poll_job_done")?;
            if job.pointer("/status/state").and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case("DONE")) {
                check_bq_job_error(&job, job_id, &tok)?;
                return Ok(job);
            }
            if Instant::now() >= deadline { drop(self.cancel_job(job_id)); return Err(ConnectorError::Transport(format!("BigQuery job '{job_id}' timed out"))); }
            std::thread::sleep(Duration::from_millis(delay_ms));
            delay_ms = (delay_ms * 2).min(500);
        }
    }

    pub(crate) fn poll_job_if_exists(&self, job_id: &str) -> Result<Option<Value>, ConnectorError> {
        let url = self.proj_url("/bigquery/v2", &format!("/jobs/{}?location={}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        let (resp, tok) = self.send_bq(BqMethod::Get, &url, &[], b"")?;
        if resp.status == 404 { return Ok(None); }
        self.check_ok("poll_job_if_exists", &resp, &tok)?;
        let job = parse_bq_json(&resp.body, "poll_job_if_exists")?;
        if job.pointer("/status/state").and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case("DONE")) {
            check_bq_job_error(&job, job_id, &tok)?;
            return Ok(Some(job));
        }
        Ok(Some(self.poll_job_done(job_id)?))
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
            let boundary = pick_multipart_boundary(&meta, payload);
            let mut body = Vec::with_capacity(meta.len() + payload.len() + 256);
            body.extend_from_slice(format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n").as_bytes());
            body.extend_from_slice(&meta);
            body.extend_from_slice(format!("\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n").as_bytes());
            body.extend_from_slice(payload);
            body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
            let ct = format!("multipart/related; boundary={boundary}");
            let (resp, tok) = self.send_bq(BqMethod::Post, &self.proj_url("/upload/bigquery/v2", "/jobs?uploadType=multipart"), &[("Content-Type", &ct)], &body)?;
            return self.finalize_job(job_id, "upload_multipart", &resp, &tok);
        }
        let total_s = payload.len().to_string();
        let (init, init_tok) = self.send_bq(BqMethod::Post, &self.proj_url("/upload/bigquery/v2", "/jobs?uploadType=resumable"), &[
            ("Content-Type", "application/json; charset=UTF-8"), ("X-Upload-Content-Type", "application/octet-stream"), ("X-Upload-Content-Length", &total_s),
        ], &meta)?;
        if init.status == 409 { return Ok(BqJobOutcome { job_id: job_id.to_string(), was_duplicate: true, job: self.poll_job_done(job_id)? }); }
        self.check_ok("upload_resumable_init", &init, &init_tok)?;
        let loc = init.header("location").ok_or_else(|| ConnectorError::Protocol("BigQuery resumable init missing Location".into()))?;
        let raw_session = resolve_redirect_url(&self.origin, loc).map_err(|e| ConnectorError::Transport(e.to_string()))?;
        let parsed_session = validate_followup_url(&self.origin, &self.origin, &raw_session, false, "BigQuery resumable Location")
            .map_err(|e| ConnectorError::Transport(e.to_string()))?;
        let session = format!("{}://{}{}", parsed_session.scheme.as_str(), parsed_session.host_header, parsed_session.path_and_query);
        if payload.is_empty() {
            let (resp, tok) = self.send_bq(BqMethod::Put, &session, &[("Content-Type", "application/octet-stream"), ("Content-Range", "bytes */0")], b"")?;
            return self.finalize_job(job_id, "upload_resumable_put", &resp, &tok);
        }
        let (total, step, mut off, mut stalls) = (payload.len(), align_resumable_chunk_bytes(self.resumable_chunk_bytes), 0usize, 0u8);
        while off < total {
            let end = (off + step).min(total);
            let rng = format!("bytes {off}-{}/{total}", end - 1);
            let (resp, tok) = self.send_bq(BqMethod::Put, &session, &[("Content-Type", "application/octet-stream"), ("Content-Range", &rng)], &payload[off..end])?;
            if resp.status == 308 {
                let next_off = parse_resumable_range_next_offset(resp.header("range"), end, total)?;
                if next_off <= off {
                    stalls += 1;
                    if stalls > 3 { return Err(ConnectorError::Transport("BigQuery resumable upload stalled on 308".into())); }
                } else { stalls = 0; off = next_off; }
                if off < total { continue; }
                let probe_rng = format!("bytes */{total}");
                for _ in 0..3 {
                    let (pr, ptok) = self.send_bq(BqMethod::Put, &session, &[("Content-Range", &probe_rng)], b"")?;
                    if pr.status == 308 { continue; }
                    return self.finalize_job(job_id, "upload_resumable_put", &pr, &ptok);
                }
                return Err(ConnectorError::Transport("BigQuery resumable upload remained 308 after final bytes".into()));
            }
            return self.finalize_job(job_id, "upload_resumable_put", &resp, &tok);
        }
        Err(ConnectorError::Protocol("BigQuery resumable upload ended without completion".into()))
    }

    pub fn run_query_job(&self, job_id: &str, sql: &str, params: &[BqQueryParam]) -> Result<BqJobOutcome, ConnectorError> {
        let mut q = json!({ "query": sql, "useLegacySql": false });
        if !params.is_empty() {
            q["parameterMode"] = Value::String("NAMED".into());
            q["queryParameters"] = Value::Array(params.iter().map(|p| json!({
                "name": p.name, "parameterType": { "type": canonicalize_bq_type(&p.bq_type) }, "parameterValue": { "value": p.value }
            })).collect());
        }
        let timeout_ms = self.io_timeout.as_millis().clamp(1, u128::from(u64::MAX)).to_string();
        let body = serde_json::to_vec(&json!({
            "jobReference": { "projectId": self.project_id, "jobId": job_id, "location": self.location },
            "configuration": { "jobTimeoutMs": timeout_ms, "query": q },
        })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let (resp, tok) = self.send_bq(BqMethod::Post, &self.proj_url("/bigquery/v2", "/jobs"), &[("Content-Type", "application/json")], &body)?;
        self.finalize_job(job_id, "run_query_job", &resp, &tok)
    }

    fn finalize_job(&self, job_id: &str, op: &str, resp: &HttpResponse, used_token: &str) -> Result<BqJobOutcome, ConnectorError> {
        if resp.status == 409 { return Ok(BqJobOutcome { job_id: job_id.to_string(), was_duplicate: true, job: self.poll_job_done(job_id)? }); }
        self.check_ok(op, resp, used_token)?;
        let job = parse_bq_json(&resp.body, op)?;
        let eid = job.pointer("/jobReference/jobId").and_then(Value::as_str).unwrap_or(job_id).to_string();
        if job.pointer("/status/state").and_then(Value::as_str).is_some_and(|s| s.eq_ignore_ascii_case("DONE")) {
            check_bq_job_error(&job, &eid, used_token)?;
            return Ok(BqJobOutcome { job_id: eid, was_duplicate: false, job });
        }
        Ok(BqJobOutcome { job_id: eid.clone(), was_duplicate: false, job: self.poll_job_done(&eid)? })
    }

    pub fn streaming_insert_all(&self, dataset: &str, table: &str, json_body: &[u8]) -> Result<(), ConnectorError> {
        let (resp, tok) = self.send_bq(BqMethod::Post, &format!("{}/insertAll", self.table_url(dataset, table)), &[("Content-Type", "application/json")], json_body)?;
        self.check_ok("streaming_insert_all", &resp, &tok)?;
        let val = parse_bq_json(&resp.body, "streaming_insert_all")?;
        if let Some(errs) = val.get("insertErrors").and_then(Value::as_array).filter(|a| !a.is_empty()) {
            let first = sanitize_http_error_snippet(errs[0].to_string().as_bytes(), &[tok.as_str()]);
            return Err(ConnectorError::Protocol(format!("BigQuery insertAll rejected {} row(s): {first}", errs.len())));
        }
        Ok(())
    }

    pub fn list_table_data(&self, dataset: &str, table: &str, start_index: u64, max_results: usize) -> Result<BqTableDataPage, ConnectorError> {
        self.list_table_data_page(dataset, table, start_index, max_results, None)
    }

    pub fn list_table_data_page(
        &self, dataset: &str, table: &str, start_index: u64, max_results: usize, page_token: Option<&str>,
    ) -> Result<BqTableDataPage, ConnectorError> {
        let url = match page_token.filter(|s| !s.is_empty()) {
            Some(pt) => format!("{}/data?pageToken={}&maxResults={max_results}", self.table_url(dataset, table), uri_encode_component(pt)),
            None => format!("{}/data?startIndex={start_index}&maxResults={max_results}", self.table_url(dataset, table)),
        };
        let (resp, tok) = self.send_bq(BqMethod::Get, &url, &[], b"")?;
        self.check_ok("list_table_data", &resp, &tok)?;
        let val = parse_bq_json(&resp.body, "list_table_data")?;
        Ok(BqTableDataPage {
            rows: val.get("rows").and_then(Value::as_array).cloned().unwrap_or_default(),
            total_rows: parse_bq_u64(val.get("totalRows")),
            page_token: val.get("pageToken").and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from),
        })
    }

    pub fn get_query_results(&self, job_id: &str, max_results: usize, page_token: Option<&str>) -> Result<BqQueryResultsPage, ConnectorError> {
        let mut url = self.proj_url("/bigquery/v2", &format!("/queries/{}?location={}&maxResults={max_results}", uri_encode_component(job_id), uri_encode_component(&self.location)));
        if let Some(pt) = page_token.filter(|s| !s.is_empty()) { url.push_str("&pageToken="); url.push_str(&uri_encode_component(pt)); }
        let (deadline, mut delay_ms) = (Instant::now() + self.io_timeout.max(Duration::from_secs(5)), 20u64);
        loop {
            let (resp, tok) = self.send_bq(BqMethod::Get, &url, &[], b"")?;
            self.check_ok("get_query_results", &resp, &tok)?;
            let val = parse_bq_json(&resp.body, "get_query_results")?;
            if val.get("jobComplete").and_then(Value::as_bool) == Some(false) {
                if Instant::now() >= deadline { drop(self.cancel_job(job_id)); return Err(ConnectorError::Transport(format!("BigQuery getQueryResults '{job_id}' timed out"))); }
                std::thread::sleep(Duration::from_millis(delay_ms));
                delay_ms = (delay_ms * 2).min(500);
                continue;
            }
            return Ok(BqQueryResultsPage {
                fields: parse_bq_fields(&val)?,
                rows: val.get("rows").and_then(Value::as_array).cloned().unwrap_or_default(),
                total_rows: parse_bq_u64(val.get("totalRows")),
                page_token: val.get("pageToken").and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from),
            });
        }
    }
}
