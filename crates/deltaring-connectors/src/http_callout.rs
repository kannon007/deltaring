//! Production Generic Synchronous Pooled HTTP/HTTPS + JSON Micro-Batch Callout Client (`P4`).
//!
//! Pure Safe-Rust (`#![forbid(unsafe_code)]`), zero `tokio`: builds atop
//! [`deltaring_connector::build_ureq_agent`] (Keep-Alive pooling + native `rustls` TLS) with
//! strict connect/read/write/total-deadline enforcement, `8 MiB` response cap, and 64-row coalescing.

use std::time::Duration;

use deltaring_connector::{build_ureq_agent, RedactedString, TlsConfigSpec};
use serde_json::{Map, Value};
use ureq::Agent;

use crate::auth_crypto::base64_decode;
use crate::error::LakehouseError;
use crate::http_sync::{collect_url_secrets, parse_http_url, read_ureq_response, scrub_error_text, HttpResponse};

pub const DEFAULT_CALLOUT_MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
pub const DEFAULT_CALLOUT_BATCH_SIZE: usize = 64;
pub const MAX_CALLOUT_BATCH_SIZE: usize = 1024;
pub const MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES: usize = 64;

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

#[derive(Clone)]
struct ScrubSecrets(Vec<String>);

impl std::fmt::Debug for ScrubSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[REDACTED; count={}]", self.0.len())
    }
}

impl ScrubSecrets {
    fn build(url: &str, auth_header: Option<&RedactedString>) -> Self {
        let mut raw = Vec::new();
        collect_url_secrets(url, &mut raw);
        if let Some(auth) = auth_header {
            let v = auth.as_str();
            if !v.is_empty() {
                raw.push(v.to_string());
                if let Some((_, suffix)) = v.split_once(char::is_whitespace) {
                    let tok = suffix.trim();
                    if !tok.is_empty() { raw.push(tok.to_string()); }
                }
            }
        }
        raw.retain(|s| !s.is_empty());
        raw.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        raw.dedup();
        Self(raw)
    }

    fn scrub(&self, msg: String) -> String {
        let refs: Vec<&str> = self.0.iter().map(String::as_str).collect();
        scrub_error_text(msg, &refs)
    }
}

/// Pure-sync bounded pooled HTTP/HTTPS JSON micro-batch callout client with strict total-deadline enforcement.
#[derive(Clone)]
pub struct SyncHttpCalloutClient {
    cfg: HttpCalloutConfig,
    url: String,
    agent: Agent,
    secrets: ScrubSecrets,
}

impl std::fmt::Debug for SyncHttpCalloutClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncHttpCalloutClient")
            .field("url", &self.secrets.scrub(self.url.clone()))
            .field("response_field", &self.cfg.response_field)
            .field("auth_header", &self.cfg.auth_header)
            .field("connect_timeout", &self.cfg.connect_timeout)
            .field("io_timeout", &self.cfg.io_timeout)
            .field("total_timeout", &self.cfg.total_timeout)
            .field("max_response_bytes", &self.cfg.max_response_bytes)
            .field("batch_size", &self.cfg.batch_size)
            .field("max_in_flight_batches", &self.cfg.max_in_flight_batches)
            .field("tls", &self.cfg.tls)
            .field("secrets", &self.secrets)
            .finish()
    }
}

impl SyncHttpCalloutClient {
    pub fn new(cfg: HttpCalloutConfig) -> Result<Self, LakehouseError> {
        let secrets = ScrubSecrets::build(&cfg.url, cfg.auth_header.as_ref());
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
            || cfg.max_in_flight_batches > MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES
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
                .map_err(|e| LakehouseError::InvalidInput(secrets.scrub(e.to_string())))?;
        }
        let agent = build_ureq_agent(
            cfg.tls.as_ref(),
            cfg.connect_timeout,
            cfg.io_timeout,
            Some(cfg.total_timeout),
        )
        .map_err(|e| LakehouseError::InvalidInput(secrets.scrub(e.to_string())))?;
        Ok(Self { cfg, url, agent, secrets })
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
            .map_err(|e| LakehouseError::Transport(self.secrets.scrub(format!("HTTP callout failed: {e}"))))?;
        read_ureq_response(resp, false, self.cfg.max_response_bytes).map_err(|e| match e {
            LakehouseError::Transport(m) => LakehouseError::Transport(self.secrets.scrub(m)),
            other => LakehouseError::InvalidInput(self.secrets.scrub(other.to_string())),
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_pe_8_callout_enforces_max_in_flight_batches_upper_bound() {
        let mut cfg = HttpCalloutConfig::new("http://127.0.0.1:8080/score");
        cfg.max_in_flight_batches = MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES;
        assert!(SyncHttpCalloutClient::new(cfg.clone()).is_ok());

        cfg.max_in_flight_batches = MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES + 1;
        assert!(matches!(SyncHttpCalloutClient::new(cfg), Err(LakehouseError::InvalidInput(_))));
    }

    #[test]
    fn r7_sn_6_callout_scrubs_url_and_auth_header_secrets_in_errors_and_debug() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let qtok = ["ephem", "query", "tok"].join("_");
        let htok = ["ephem", "bearer", "tok"].join("_");
        let mut cfg = HttpCalloutConfig::new(format!("http://{addr}/score?api_key={qtok}"));
        cfg.auth_header = Some(RedactedString::new(format!("Bearer   {htok}")));
        cfg.connect_timeout = Duration::from_millis(200);
        cfg.io_timeout = Duration::from_millis(200);
        cfg.total_timeout = Duration::from_millis(200);
        let client = SyncHttpCalloutClient::new(cfg).unwrap();

        let dbg = format!("{client:?}");
        assert!(!dbg.contains(&qtok) && !dbg.contains(&htok), "Debug leaked secrets: {dbg}");
        assert!(dbg.contains("REDACTED"), "Debug must show redaction: {dbg}");

        let err = client
            .call_json_batch(&["x".into()], &[Map::new()], CalloutValueKind::Float64)
            .unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, LakehouseError::Transport(_)));
        assert!(!msg.contains(&qtok) && !msg.contains(&htok), "transport error leaked secrets: {msg}");

        // Also test active loopback server reset during response body read.
        let srv = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let saddr = srv.local_addr().unwrap();
        let qtok2 = qtok.clone();
        let h = std::thread::spawn(move || {
            use std::io::{Read, Write};
            if let Ok((mut s, _)) = srv.accept() {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf);
                let _ = s.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: 9999\r\n\r\n{qtok2}").as_bytes());
                let _ = s.flush();
                drop(s);
            }
        });
        let mut cfg2 = HttpCalloutConfig::new(format!("http://{saddr}/score?api_key={qtok}"));
        cfg2.auth_header = Some(RedactedString::new(format!("Bearer   {htok}")));
        cfg2.io_timeout = Duration::from_millis(500);
        cfg2.total_timeout = Duration::from_millis(500);
        let client2 = SyncHttpCalloutClient::new(cfg2).unwrap();
        let err2 = client2
            .call_json_batch(&["x".into()], &[Map::new()], CalloutValueKind::Float64)
            .unwrap_err();
        let msg2 = err2.to_string();
        assert!(!msg2.contains(&qtok) && !msg2.contains(&htok), "body read error leaked secrets: {msg2}");
        let _ = h.join();
    }
}
