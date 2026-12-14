//! Production Generic Synchronous Pooled HTTP/HTTPS + JSON Micro-Batch Callout Client (`P4`).
//!
//! Pure Safe-Rust (`#![forbid(unsafe_code)]`), zero `tokio`: builds atop
//! [`deltaring_connector::build_ureq_agent`] (Keep-Alive pooling + native `rustls` TLS) with
//! strict connect/read/write/total-deadline enforcement, `8 MiB` response cap, 64-row coalescing,
//! and bounded concurrency via `std::thread::scope`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use deltaring_connector::{build_ureq_agent, RedactedString, TlsConfigSpec};
use serde_json::{Map, Value};
use ureq::Agent;

use crate::auth_crypto::base64_decode;
use crate::error::LakehouseError;
use crate::http_sync::{parse_http_url, read_ureq_response, HttpResponse};

pub const DEFAULT_CALLOUT_MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_CALLOUT_BATCH_SIZE: usize = 64;
pub const MAX_CALLOUT_BATCH_SIZE: usize = 1024;

pub type CalloutChunkResult = Result<Vec<Option<CalloutValue>>, LakehouseError>;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CalloutValueKind { Float64, Int64, Utf8View, BinaryView }

#[derive(Clone, Debug, PartialEq)]
pub enum CalloutValue { Float64(f64), Int64(i64), Utf8(String), Binary(Vec<u8>), Null }

#[derive(Clone, Debug)]
pub struct HttpCalloutConfig {
    pub url: String,
    pub response_field: String,
    pub auth_header: Option<RedactedString>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub total_timeout: Duration,
    pub max_response_bytes: usize,
    pub batch_size: usize,
    pub max_in_flight_batches: usize,
    pub tls: Option<TlsConfigSpec>,
}

impl HttpCalloutConfig {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            response_field: "values".into(),
            auth_header: None,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(5),
            total_timeout: Duration::from_secs(5),
            max_response_bytes: DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
            batch_size: DEFAULT_CALLOUT_BATCH_SIZE,
            max_in_flight_batches: 4,
            tls: None,
        }
    }
}

/// Pure-sync bounded pooled HTTP/HTTPS JSON micro-batch callout client with strict total-deadline enforcement.
#[derive(Clone, Debug)]
pub struct SyncHttpCalloutClient {
    cfg: HttpCalloutConfig,
    url: String,
    agent: Agent,
}

impl SyncHttpCalloutClient {
    pub fn new(cfg: HttpCalloutConfig) -> Result<Self, LakehouseError> {
        let parsed = parse_http_url(&cfg.url)?;
        if parsed.path_and_query.contains('\r') || parsed.path_and_query.contains('\n') {
            return Err(LakehouseError::InvalidInput("CR/LF forbidden in callout URL path".into()));
        }
        if cfg.response_field.trim().is_empty()
            || cfg.connect_timeout.is_zero()
            || cfg.io_timeout.is_zero()
            || cfg.total_timeout.is_zero()
            || !(1024..=DEFAULT_CALLOUT_MAX_RESPONSE_BYTES).contains(&cfg.max_response_bytes)
            || !(1..=MAX_CALLOUT_BATCH_SIZE).contains(&cfg.batch_size)
            || cfg.max_in_flight_batches == 0
        {
            return Err(LakehouseError::InvalidInput("invalid HttpCalloutConfig bounds".into()));
        }
        if cfg.auth_header.as_ref().is_some_and(|a| a.as_str().contains('\r') || a.as_str().contains('\n')) {
            return Err(LakehouseError::InvalidInput("CR/LF forbidden in callout auth_header".into()));
        }
        let url = format!(
            "{}://{}{}",
            parsed.scheme.as_str(),
            parsed.host_header,
            parsed.path_and_query
        );
        if let Some(ref tls) = cfg.tls {
            tls.validate_for_http_url("callout", &url)
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        }
        let agent = build_ureq_agent(
            cfg.tls.as_ref(),
            cfg.connect_timeout,
            cfg.io_timeout,
            Some(cfg.total_timeout),
        )
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        Ok(Self { cfg, url, agent })
    }

    pub fn config(&self) -> &HttpCalloutConfig { &self.cfg }

    /// Evaluates one micro-batch (`POST` JSON `{"columns":[...],"items":[...]}`) under strict
    /// connect/read/write/total-deadline timeouts and the `8 MiB` response cap.
    pub fn call_json_batch(
        &self,
        columns: &[String],
        items: &[Map<String, Value>],
        expected: CalloutValueKind,
    ) -> Result<Vec<Option<CalloutValue>>, LakehouseError> {
        if items.is_empty() { return Ok(Vec::new()); }
        let body = serde_json::to_vec(&serde_json::json!({ "columns": columns, "items": items }))
            .map_err(|e| LakehouseError::InvalidInput(format!("encode callout JSON: {e}")))?;
        let resp = self.post_with_deadline(&body)?;
        if !(200..300).contains(&resp.status) {
            return Err(LakehouseError::Transport(format!("callout endpoint returned HTTP {}", resp.status)));
        }
        parse_callout_json_response(&resp.body, items.len(), &self.cfg.response_field, expected)
    }

    /// Dispatches chunks with `<= max_in_flight_batches` via `std::thread::scope` in ascending order.
    pub fn call_chunks_bounded(
        &self,
        columns: &[String],
        chunks: &[&[Map<String, Value>]],
        expected: CalloutValueKind,
    ) -> Vec<CalloutChunkResult> {
        if chunks.is_empty() { return Vec::new(); }
        if chunks.len() == 1 || self.cfg.max_in_flight_batches <= 1 {
            return chunks.iter().map(|c| self.call_json_batch(columns, c, expected)).collect();
        }
        let cursor = AtomicUsize::new(0);
        let results: Mutex<Vec<Option<CalloutChunkResult>>> =
            Mutex::new((0..chunks.len()).map(|_| None).collect());
        let workers = chunks.len().min(self.cfg.max_in_flight_batches);
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    let idx = cursor.fetch_add(1, Ordering::Relaxed);
                    if idx >= chunks.len() { break; }
                    let res = self.call_json_batch(columns, chunks[idx], expected);
                    results.lock().unwrap_or_else(|e| e.into_inner())[idx] = Some(res);
                });
            }
        });
        results
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
            .into_iter()
            .map(|slot| slot.unwrap_or_else(|| Err(LakehouseError::Transport("missing chunk result".into()))))
            .collect()
    }

    fn post_with_deadline(&self, body: &[u8]) -> Result<HttpResponse, LakehouseError> {
        let mut req = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json");
        if let Some(ref auth) = self.cfg.auth_header {
            if !auth.as_str().is_empty() {
                req = req.header("Authorization", auth.as_str());
            }
        }
        let resp = req
            .send(body)
            .map_err(|e| LakehouseError::Transport(format!("HTTP callout failed: {e}")))?;
        read_ureq_response(resp, false, self.cfg.max_response_bytes)
    }
}

/// Parses an HTTP/JSON callout response (`{"<field>":[...]}` or bare `[...]`) with strict
/// length verification and per-item type checking (`None` degrades ONLY that item's rows).
pub fn parse_callout_json_response(
    body: &[u8],
    expected_len: usize,
    response_field: &str,
    expected: CalloutValueKind,
) -> Result<Vec<Option<CalloutValue>>, LakehouseError> {
    if body.len() > DEFAULT_CALLOUT_MAX_RESPONSE_BYTES {
        return Err(LakehouseError::Transport("callout JSON body exceeded 8 MiB cap".into()));
    }
    let val: Value = serde_json::from_slice(body)
        .map_err(|e| LakehouseError::Transport(format!("malformed callout JSON: {e}")))?;
    let arr = match &val {
        Value::Array(a) => a,
        Value::Object(obj) => obj.get(response_field).and_then(Value::as_array).ok_or_else(|| {
            LakehouseError::Transport(format!("callout JSON missing array field '{response_field}'"))
        })?,
        _ => return Err(LakehouseError::Transport("callout JSON must be object or array".into())),
    };
    if arr.len() != expected_len {
        return Err(LakehouseError::Transport(format!(
            "callout response length mismatch: got {}, expected {expected_len}", arr.len()
        )));
    }
    Ok(arr.iter().map(|v| decode_callout_item(v, expected)).collect())
}

fn decode_callout_item(v: &Value, expected: CalloutValueKind) -> Option<CalloutValue> {
    if v.is_null() { return Some(CalloutValue::Null); }
    match expected {
        CalloutValueKind::Float64 => v.as_f64().filter(|f| f.is_finite()).map(CalloutValue::Float64),
        CalloutValueKind::Int64 => v.as_i64().map(CalloutValue::Int64),
        CalloutValueKind::Utf8View => v.as_str().map(|s| CalloutValue::Utf8(s.to_string())),
        CalloutValueKind::BinaryView => v.as_str().and_then(|s| {
            let no_ws: String = s.chars().filter(|c| !c.is_ascii_whitespace()).collect();
            if no_ws.len() % 4 == 1 || no_ws.trim_end_matches('=').contains('=') {
                return None;
            }
            base64_decode(&no_ws).ok().map(CalloutValue::Binary)
        }),
    }
}
