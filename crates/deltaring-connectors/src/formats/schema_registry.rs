//! Confluent / Redpanda / Karapace Schema Registry HTTP Client & Cache (`formats::schema_registry`).
//!
//! Pure Safe-Rust synchronous HTTP client with multi-URL failover, pooled Keep-Alive `SyncHttpClient`
//! (`rustls`/`ring` TLS, `none`/`basic`/`bearer` auth), and lock-striped immutable-ID caching so
//! hot-path message decoding performs **zero HTTP requests** after the first message per schema ID.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use deltaring_connector::{
    ConnectorError, DoctorCheck, SchemaRegistryAuthMode, SchemaRegistryConfig,
    SchemaRegistrySubjectStrategy,
};
use serde::{Deserialize, Serialize};

use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, HttpResponse, SyncHttpClient,
};

use super::sr_scrub::{
    collect_sr_secrets, collect_sr_secrets_from_config, sanitize_sr_url, scrub_sr_body_snippet,
    scrub_sr_text,
};

const SR_ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/json";
const SR_CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";
const MAX_SR_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const NEG_CACHE_MAX_ENTRIES: usize = 1024;
const NEG_CACHE_TTL: Duration = Duration::from_secs(30);

/// Immutable schema record returned by Confluent / Redpanda / Karapace Schema Registry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisteredSchema {
    pub id: u32,
    pub schema_type: String,
    pub schema: String,
}

#[derive(Deserialize)]
struct SchemaByIdResponse {
    schema: String,
    #[serde(rename = "schemaType", default)]
    schema_type: Option<String>,
}

#[derive(Deserialize)]
struct SubjectVersionResponse {
    id: u32,
    schema: String,
    #[serde(rename = "schemaType", default)]
    schema_type: Option<String>,
}

#[derive(Serialize)]
struct RegisterSchemaRequest<'a> {
    schema: &'a str,
    #[serde(rename = "schemaType")]
    schema_type: &'a str,
}

#[derive(Deserialize)]
struct RegisterSchemaResponse { id: u32 }

/// Normalizes Schema Registry `schemaType` strings to canonical `"AVRO"`, `"PROTOBUF"`, or `"JSON"`.
pub fn normalize_schema_type(raw: Option<&str>) -> String {
    let trimmed = raw.unwrap_or("").trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("avro") {
        "AVRO".into()
    } else if trimmed.eq_ignore_ascii_case("protobuf") || trimmed.eq_ignore_ascii_case("proto") {
        "PROTOBUF".into()
    } else if trimmed.eq_ignore_ascii_case("json")
        || trimmed.eq_ignore_ascii_case("json_schema")
        || trimmed.eq_ignore_ascii_case("jsonschema")
    {
        "JSON".into()
    } else {
        trimmed.to_ascii_uppercase()
    }
}

/// Computes the Schema Registry subject name according to Confluent subject naming strategy.
pub fn subject_name(strategy: SchemaRegistrySubjectStrategy, topic: &str, record_name: Option<&str>) -> Result<String, ConnectorError> {
    let clean_topic = topic.trim();
    let req_rec = |msg: &str| record_name.map(str::trim).filter(|s| !s.is_empty()).ok_or_else(|| ConnectorError::InvalidInput(msg.into()));
    match strategy {
        SchemaRegistrySubjectStrategy::TopicName => {
            if clean_topic.is_empty() { return Err(ConnectorError::InvalidInput("topic must be non-empty for topic_name strategy".into())); }
            Ok(format!("{clean_topic}-value"))
        }
        SchemaRegistrySubjectStrategy::RecordName => Ok(req_rec("subject_strategy=record_name requires schema_registry.record_name")?.to_string()),
        SchemaRegistrySubjectStrategy::TopicRecordName => {
            if clean_topic.is_empty() { return Err(ConnectorError::InvalidInput("topic must be non-empty for topic_record_name strategy".into())); }
            Ok(format!("{clean_topic}-{}", req_rec("subject_strategy=topic_record_name requires schema_registry.record_name")?))
        }
    }
}

/// Pooled, thread-safe, multi-URL Schema Registry HTTP client with immutable `schema_id` cache.
#[derive(Clone)]
pub struct SchemaRegistryClient {
    urls: Vec<String>,
    safe_urls: Vec<String>,
    secrets: Arc<Vec<String>>,
    http: SyncHttpClient,
    auth: HttpAuth,
    active_idx: Arc<AtomicUsize>,
    by_id: Arc<RwLock<HashMap<u32, Arc<RegisteredSchema>>>>,
    not_found_by_id: Arc<RwLock<HashMap<u32, Instant>>>,
}

impl fmt::Debug for SchemaRegistryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let auth_mode = match &self.auth {
            HttpAuth::None => "none",
            HttpAuth::Basic { .. } => "basic(REDACTED)",
            HttpAuth::Bearer(_) => "bearer(REDACTED)",
        };
        f.debug_struct("SchemaRegistryClient")
            .field("urls_count", &self.urls.len())
            .field("auth", &auth_mode)
            .field("cached_schemas", &self.cached_schema_count())
            .finish()
    }
}

impl SchemaRegistryClient {
    /// Builds a Schema Registry client from validated [`SchemaRegistryConfig`].
    pub fn from_config(cfg: &SchemaRegistryConfig) -> Result<Self, ConnectorError> {
        cfg.validate("schema_registry")?;
        let urls: Vec<String> = cfg
            .urls
            .iter()
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .collect();
        let auth = match cfg.auth_mode {
            SchemaRegistryAuthMode::None => HttpAuth::None,
            SchemaRegistryAuthMode::Basic => HttpAuth::Basic {
                user: cfg.user.clone().unwrap_or_default(),
                password: cfg.password.as_ref().map_or_else(String::new, |p| p.as_str().to_string()),
            },
            SchemaRegistryAuthMode::Bearer => {
                HttpAuth::Bearer(cfg.token.as_ref().map_or_else(String::new, |t| t.as_str().to_string()))
            }
        };
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: Duration::from_millis(cfg.connect_timeout_ms.max(100)),
            io_timeout: Duration::from_millis(cfg.io_timeout_ms.max(100)),
            max_response_bytes: MAX_SR_RESPONSE_BYTES,
            max_redirects: 4,
            tls: cfg.tls.clone(),
        })?;
        let safe_urls: Vec<String> = urls.iter().map(|u| sanitize_sr_url(u)).collect();
        let secrets = Arc::new(collect_sr_secrets(&urls, &auth));
        Ok(Self {
            urls,
            safe_urls,
            secrets,
            http,
            auth,
            active_idx: Arc::new(AtomicUsize::new(0)),
            by_id: Arc::new(RwLock::new(HashMap::new())),
            not_found_by_id: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn urls(&self) -> &[String] { &self.urls }

    fn scrub_text(&self, text: String) -> String { scrub_sr_text(text, &self.secrets) }
    fn scrub_body_snippet(&self, body: &[u8]) -> String { scrub_sr_body_snippet(body, &self.secrets) }

    /// Computes subject name from strategy, topic, and optional record name.
    pub fn subject_name(strategy: SchemaRegistrySubjectStrategy, topic: &str, record_name: Option<&str>) -> Result<String, ConnectorError> {
        subject_name(strategy, topic, record_name)
    }

    /// Number of immutable schemas currently cached by ID.
    pub fn cached_schema_count(&self) -> usize {
        self.by_id.read().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Looks up a schema by immutable global ID (`GET /schemas/ids/{id}`).
    ///
    /// Cached forever in memory because Schema Registry IDs are immutable, guaranteeing
    /// **zero HTTP requests** on the hot path after the first lookup per ID.
    pub fn get_by_id(&self, id: u32) -> Result<Arc<RegisteredSchema>, ConnectorError> {
        if let Some(cached) = self.by_id.read().unwrap_or_else(|e| e.into_inner()).get(&id) {
            return Ok(Arc::clone(cached));
        }
        if let Some(&exp) = self.not_found_by_id.read().unwrap_or_else(|e| e.into_inner()).get(&id) {
            if Instant::now() < exp {
                return Err(ConnectorError::InvalidInput(format!(
                    "schema registry schema_id {id} not found (HTTP 404, cached)"
                )));
            }
        }
        let path = format!("/schemas/ids/{id}");
        let resp = self.send_with_failover(HttpMethod::Get, &path, &[("Accept", SR_ACCEPT)], b"")?;
        if resp.status == 404 {
            let now = Instant::now();
            let mut neg = self.not_found_by_id.write().unwrap_or_else(|e| e.into_inner());
            if neg.len() >= NEG_CACHE_MAX_ENTRIES {
                neg.retain(|_, exp| *exp > now);
                if neg.len() >= NEG_CACHE_MAX_ENTRIES {
                    if let Some(&oldest) = neg.iter().min_by_key(|(_, exp)| *exp).map(|(k, _)| k) {
                        neg.remove(&oldest);
                    }
                }
            }
            neg.insert(id, now + NEG_CACHE_TTL);
            return Err(ConnectorError::InvalidInput(format!(
                "schema registry schema_id {id} not found (HTTP 404)"
            )));
        }
        self.check_sr_status("GET", &path, &resp)?;
        let parsed: SchemaByIdResponse = serde_json::from_slice(&resp.body).map_err(|e| {
            ConnectorError::Protocol(self.scrub_text(format!("invalid Schema Registry JSON for {path}: {e}")))
        })?;
        let reg = Arc::new(RegisteredSchema {
            id,
            schema_type: normalize_schema_type(parsed.schema_type.as_deref()),
            schema: parsed.schema,
        });
        self.not_found_by_id.write().unwrap_or_else(|e| e.into_inner()).remove(&id);
        let mut guard = self.by_id.write().unwrap_or_else(|e| e.into_inner());
        let entry = guard.entry(id).or_insert_with(|| Arc::clone(&reg));
        Ok(Arc::clone(entry))
    }

    /// Fetches the latest schema version for `subject` (`GET /subjects/{subject}/versions/latest`).
    pub fn get_latest(&self, subject: &str) -> Result<Arc<RegisteredSchema>, ConnectorError> {
        self.get_latest_opt(subject)?.ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "schema registry subject '{subject}' not found (HTTP 404)"
            ))
        })
    }

    /// Fetches the latest schema version for `subject`, returning `Ok(None)` on HTTP `404`.
    pub fn get_latest_opt(&self, subject: &str) -> Result<Option<Arc<RegisteredSchema>>, ConnectorError> {
        let enc = uri_encode_component(subject);
        let path = format!("/subjects/{enc}/versions/latest");
        let resp = self.send_with_failover(HttpMethod::Get, &path, &[("Accept", SR_ACCEPT)], b"")?;
        if resp.status == 404 {
            return Ok(None);
        }
        self.check_sr_status("GET", &path, &resp)?;
        let parsed: SubjectVersionResponse = serde_json::from_slice(&resp.body).map_err(|e| {
            ConnectorError::Protocol(self.scrub_text(format!("invalid Schema Registry JSON for {path}: {e}")))
        })?;
        let reg = Arc::new(RegisteredSchema {
            id: parsed.id,
            schema_type: normalize_schema_type(parsed.schema_type.as_deref()),
            schema: parsed.schema,
        });
        self.not_found_by_id.write().unwrap_or_else(|e| e.into_inner()).remove(&reg.id);
        let mut guard = self.by_id.write().unwrap_or_else(|e| e.into_inner());
        guard.entry(reg.id).or_insert_with(|| Arc::clone(&reg));
        Ok(Some(reg))
    }

    /// Registers a schema under `subject` (`POST /subjects/{subject}/versions`) and caches its ID.
    pub fn register_schema(&self, subject: &str, schema_type: &str, schema_str: &str) -> Result<u32, ConnectorError> {
        let norm_type = normalize_schema_type(Some(schema_type));
        let path = format!("/subjects/{}/versions", uri_encode_component(subject));
        let body = serde_json::to_vec(&RegisterSchemaRequest { schema: schema_str, schema_type: &norm_type })
            .map_err(|e| ConnectorError::InvalidInput(format!("failed to serialize SR register payload: {e}")))?;
        let resp = self.send_with_failover(HttpMethod::Post, &path, &[("Content-Type", SR_CONTENT_TYPE), ("Accept", SR_ACCEPT)], &body)?;
        self.check_sr_status("POST", &path, &resp)?;
        let parsed: RegisterSchemaResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| ConnectorError::Protocol(self.scrub_text(format!("invalid Schema Registry JSON for POST {path}: {e}"))))?;
        let reg = Arc::new(RegisteredSchema { id: parsed.id, schema_type: norm_type, schema: schema_str.to_string() });
        self.not_found_by_id.write().unwrap_or_else(|e| e.into_inner()).remove(&parsed.id);
        self.by_id.write().unwrap_or_else(|e| e.into_inner()).entry(parsed.id).or_insert(reg);
        Ok(parsed.id)
    }

    /// Lists all registered subjects (`GET /subjects`) for `deltaring doctor` health & subject checks.
    pub fn list_subjects(&self) -> Result<Vec<String>, ConnectorError> {
        let resp = self.send_with_failover(HttpMethod::Get, "/subjects", &[("Accept", SR_ACCEPT)], b"")?;
        self.check_sr_status("GET", "/subjects", &resp)?;
        serde_json::from_slice::<Vec<String>>(&resp.body).map_err(|e| {
            ConnectorError::Protocol(self.scrub_text(format!("invalid Schema Registry JSON for GET /subjects: {e}")))
        })
    }

    fn send_with_failover(
        &self,
        method: HttpMethod,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Result<HttpResponse, ConnectorError> {
        let n = self.urls.len();
        let start = self.active_idx.load(Ordering::Relaxed) % n;
        let mut last_err = String::new();
        for step in 0..n {
            let idx = (start + step) % n;
            let url = format!("{}{path}", self.urls[idx]);
            match self.http.send(method, &url, &self.auth, headers, body) {
                Ok(resp) if resp.status < 500 && !matches!(resp.status, 408 | 429) => {
                    if resp.status < 400 {
                        self.active_idx.store(idx, Ordering::Relaxed);
                    }
                    return Ok(resp);
                }
                Ok(resp) => {
                    last_err = format!(
                        "HTTP {} from {}: {}",
                        resp.status,
                        self.safe_urls[idx],
                        self.scrub_body_snippet(&resp.body)
                    );
                }
                Err(e) => {
                    last_err = format!("{} failed: {}", self.safe_urls[idx], self.scrub_text(e.to_string()));
                }
            }
        }
        Err(ConnectorError::Transport(self.scrub_text(format!(
            "all {n} Schema Registry endpoint(s) failed for {path}: {last_err}"
        ))))
    }

    fn check_sr_status(&self, method: &str, path: &str, resp: &HttpResponse) -> Result<(), ConnectorError> {
        if (200..300).contains(&resp.status) {
            return Ok(());
        }
        let snippet = self.scrub_body_snippet(&resp.body);
        if matches!(resp.status, 401 | 403) {
            return Err(ConnectorError::PreflightRejected(self.scrub_text(format!(
                "schema registry {method} {path} unauthorized (HTTP {}): {snippet}",
                resp.status
            ))));
        }
        if matches!(resp.status, 408 | 429) || resp.status >= 500 {
            return Err(ConnectorError::Transport(self.scrub_text(format!(
                "schema registry {method} {path} transient failure (HTTP {}): {snippet}",
                resp.status
            ))));
        }
        if (400..500).contains(&resp.status) {
            return Err(ConnectorError::InvalidInput(self.scrub_text(format!(
                "schema registry {method} {path} rejected (HTTP {}): {snippet}",
                resp.status
            ))));
        }
        Err(ConnectorError::Transport(self.scrub_text(format!(
            "schema registry {method} {path} failed (HTTP {}): {snippet}",
            resp.status
        ))))
    }
}

/// Runs live Schema Registry `doctor` checks (`GET /subjects`, auth, and subject existence when `auto_register == false`).
pub fn check_sr_doctor(
    label: &str, sr: &SchemaRegistryConfig, topics: &[String], checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String,
) {
    let cfg_secrets = collect_sr_secrets_from_config(sr);
    let clean = |s: String| scrub(scrub_sr_text(s, &cfg_secrets));
    let client = match SchemaRegistryClient::from_config(sr) {
        Ok(c) => c,
        Err(e) => { checks.push(DoctorCheck::fail(format!("{label}.kafka.schema_registry"), clean(e.to_string()), None)); return; }
    };
    let subjects = match client.list_subjects() {
        Ok(s) => { checks.push(DoctorCheck::pass(format!("{label}.kafka.schema_registry"), format!("connected to Schema Registry ({} subject(s))", s.len()))); s }
        Err(e) => { checks.push(DoctorCheck::fail(format!("{label}.kafka.schema_registry"), clean(e.to_string()), Some("verify schema_registry.urls, auth_mode, credentials, and TLS".into()))); return; }
    };
    let safe_base = sr.urls.first().map_or_else(|| "<invalid-url>".to_string(), |u| sanitize_sr_url(u));
    for topic in topics {
        match SchemaRegistryClient::subject_name(sr.subject_strategy, topic, sr.record_name.as_deref()) {
            Ok(subj) if subjects.iter().any(|s| s == &subj) => checks.push(DoctorCheck::pass(format!("{label}.kafka.schema_registry.subject.{subj}"), format!("subject '{subj}' registered in Schema Registry"))),
            Ok(subj) if sr.auto_register => checks.push(DoctorCheck::pass(format!("{label}.kafka.schema_registry.subject.{subj}"), format!("subject '{subj}' absent (auto_register=true)"))),
            Ok(subj) => checks.push(DoctorCheck::fail(format!("{label}.kafka.schema_registry.subject.{subj}"), format!("subject '{subj}' not found in Schema Registry and auto_register=false"), Some(clean(format!("POST {safe_base}/subjects/{subj}/versions or set schema_registry.auto_register: true"))))),
            Err(e) => checks.push(DoctorCheck::fail(format!("{label}.kafka.schema_registry.subject.{topic}"), clean(e.to_string()), None)),
        }
    }
}
