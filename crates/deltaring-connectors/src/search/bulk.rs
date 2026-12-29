//! Bulk Chunk Sharding & Retry Helpers (`search::bulk`).

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use deltaring_connector::ConnectorError;
use serde_json::Value;

use crate::http_sync::HttpMethod;
use crate::search::client::SearchHttpClient;

const MAX_BULK_RETRIES: usize = 5;
const BASE_BACKOFF_MS: u64 = 20;
const MAX_BACKOFF_MS: u64 = 2_000;

pub(super) struct PreparedBulkChunk {
    pub(super) ndjson: Vec<u8>,
    pub(super) item_spans: Vec<(usize, usize, bool)>,
    pub(super) delivered: AtomicBool,
}

#[derive(Default)]
pub(super) struct LaneBuilder {
    pub(super) chunks: Vec<PreparedBulkChunk>,
    pub(super) cur_ndjson: Vec<u8>,
    pub(super) cur_spans: Vec<(usize, usize, bool)>,
    pub(super) cur_ids: HashSet<String>,
}

impl LaneBuilder {
    pub(super) fn flush(&mut self) {
        if !self.cur_spans.is_empty() {
            self.chunks.push(PreparedBulkChunk {
                ndjson: std::mem::take(&mut self.cur_ndjson),
                item_spans: std::mem::take(&mut self.cur_spans),
                delivered: AtomicBool::new(false),
            });
            self.cur_ids.clear();
        }
    }
}

pub(super) fn send_bulk_chunk_with_retry(
    client: &SearchHttpClient,
    bulk_path: &str,
    chunk: &PreparedBulkChunk,
    aborted: &AtomicBool,
) -> Result<u64, ConnectorError> {
    let (mut committed, mut owned_ndjson, mut owned_spans) =
        (0u64, None::<Vec<u8>>, None::<Vec<(usize, usize, bool)>>);
    for attempt in 0..=MAX_BULK_RETRIES {
        if aborted.load(Ordering::Acquire) {
            return Err(ConnectorError::Transport(
                "Elasticsearch _bulk aborted due to sibling worker error".into(),
            ));
        }
        let cur_bytes = owned_ndjson.as_deref().unwrap_or(&chunk.ndjson);
        let cur_spans = owned_spans.as_deref().unwrap_or(&chunk.item_spans);
        if cur_spans.is_empty() {
            return Ok(committed);
        }
        let resp = client.request(HttpMethod::Post, bulk_path, Some("application/x-ndjson"), cur_bytes)?;
        if matches!(resp.status, 429 | 503) {
            if attempt == MAX_BULK_RETRIES {
                return Err(ConnectorError::Transport(client.format_http_error(
                    &format!("search POST /_bulk (persisted after {MAX_BULK_RETRIES} retries)"),
                    &resp,
                )));
            }
            sleep_backoff(attempt);
            continue;
        }
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(
                client.format_http_error("search POST /_bulk", &resp),
            ));
        }
        let val: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| ConnectorError::Protocol(format!("invalid _bulk response JSON: {e}")))?;
        if val.get("errors").and_then(Value::as_bool) == Some(false) {
            return Ok(committed + cur_spans.len() as u64);
        }
        let items = val
            .get("items")
            .and_then(Value::as_array)
            .ok_or_else(|| ConnectorError::Protocol("Elasticsearch _bulk response missing 'items'".into()))?;
        if items.len() != cur_spans.len() {
            return Err(ConnectorError::Protocol(format!(
                "Elasticsearch _bulk items length mismatch: expected {}, got {}",
                cur_spans.len(),
                items.len()
            )));
        }
        let (mut retry_ndjson, mut retry_spans) = (Vec::new(), Vec::new());
        for (item, &(start, end, is_del)) in items.iter().zip(cur_spans) {
            let (action, obj) = item
                .as_object()
                .and_then(|m| m.iter().next())
                .ok_or_else(|| ConnectorError::Protocol("malformed _bulk item object".into()))?;
            let status = obj.get("status").and_then(Value::as_u64).unwrap_or(500) as u16;
            if (200..300).contains(&status) || (status == 404 && (is_del || action == "delete")) {
                committed += 1;
            } else if matches!(status, 429 | 503) {
                let ns = retry_ndjson.len();
                retry_ndjson.extend_from_slice(&cur_bytes[start..end]);
                retry_spans.push((ns, retry_ndjson.len(), is_del));
            } else {
                let reason = obj.get("error").map(Value::to_string).unwrap_or_else(|| "unknown error".into());
                return Err(ConnectorError::Protocol(format!(
                    "Elasticsearch _bulk {action} item failed (HTTP {status}): {}",
                    client.sanitize_body(reason.as_bytes()),
                )));
            }
        }
        if retry_spans.is_empty() {
            return Ok(committed);
        }
        if attempt == MAX_BULK_RETRIES {
            return Err(ConnectorError::Transport(format!(
                "Elasticsearch _bulk {} item(s) still returning 429/503 after {} retries",
                retry_spans.len(),
                MAX_BULK_RETRIES
            )));
        }
        sleep_backoff(attempt);
        owned_ndjson = Some(retry_ndjson);
        owned_spans = Some(retry_spans);
    }
    Ok(committed)
}

fn sleep_backoff(attempt: usize) {
    let ms = BASE_BACKOFF_MS
        .saturating_mul(1u64 << (attempt as u32).min(10))
        .min(MAX_BACKOFF_MS);
    std::thread::sleep(Duration::from_millis(ms));
}
