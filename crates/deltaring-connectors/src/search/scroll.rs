//! Non-PIT Multi-Shard Safe `_scroll` Pagination & RAII `ScrollGuard` (`search::scroll`).
//!
//! When PIT is unavailable and no unique single-column non-`_id` PK tiebreaker exists,
//! paginating via `search_after` on shard-local `_doc` silently drops documents on multi-shard
//! indices. This module uses `POST /{index}/_search?scroll=...` + `POST /_search/scroll` with an
//! RAII `ScrollGuard` (`DELETE /_search/scroll` on completion/drop) and fails closed if Scroll is
//! also unavailable.

#![forbid(unsafe_code)]

use arrow_schema::SchemaRef;
use deltaring_connector::ConnectorError;
use deltaring_core::DeltaBatch;
use serde_json::{json, Map, Value};

use crate::http_sync::{uri_encode_component, HttpMethod};
use crate::search::client::SearchHttpClient;
use crate::search::mapping::{decode_hits_to_delta_batch, extract_search_response};
use crate::search::pit_query::{
    build_incremental_query, is_after_until, is_at_or_before_since, is_wm_after_until,
};

const SCROLL_UNAVAILABLE_MSG: &str = "Elasticsearch/OpenSearch PIT and Scroll are unavailable; \
    enable PIT/Scroll or configure a unique single-column non-_id pk_columns tiebreaker";

pub(super) fn scroll_unavailable_err() -> ConnectorError {
    ConnectorError::PreflightRejected(SCROLL_UNAVAILABLE_MSG.into())
}

/// RAII guard that best-effort closes an active ES/OpenSearch scroll context on completion or drop.
pub(super) struct ScrollGuard {
    client: SearchHttpClient,
    scroll_id: Option<String>,
}

impl ScrollGuard {
    pub(super) fn new(client: SearchHttpClient) -> Self {
        Self { client, scroll_id: None }
    }

    pub(super) fn current_id(&self) -> Option<&str> {
        self.scroll_id.as_deref()
    }

    pub(super) fn update(&mut self, id: String) {
        if !id.is_empty() {
            self.scroll_id = Some(id);
        }
    }

    pub(super) fn close_now(&mut self) {
        if let Some(id) = self.scroll_id.take() {
            close_scroll(&self.client, &id);
        }
    }
}

impl Drop for ScrollGuard {
    fn drop(&mut self) {
        self.close_now();
    }
}

fn close_scroll(client: &SearchHttpClient, scroll_id: &str) {
    if let Ok(bytes) = serde_json::to_vec(&json!({ "scroll_id": [scroll_id] })) {
        let _ = client.request_json(HttpMethod::Delete, "/_search/scroll", &bytes);
    }
}

fn skip_ws(b: &[u8], i: &mut usize) {
    while *i < b.len() && b[*i].is_ascii_whitespace() {
        *i += 1;
    }
}

fn scan_str_end(b: &[u8], start: usize) -> Option<usize> {
    if b.get(start) != Some(&b'"') {
        return None;
    }
    let (mut i, mut esc) = (start + 1, false);
    while i < b.len() {
        let c = b[i];
        if esc {
            esc = false;
        } else if c == b'\\' {
            esc = true;
        } else if c == b'"' {
            return Some(i + 1);
        }
        i += 1;
    }
    None
}

fn scan_val_end(b: &[u8], start: usize) -> Option<usize> {
    match b.get(start) {
        Some(b'"') => scan_str_end(b, start),
        Some(b'{' | b'[') => {
            let (mut i, mut depth) = (start, 0usize);
            while i < b.len() {
                match b[i] {
                    b'"' => i = scan_str_end(b, i)?,
                    b'{' | b'[' => {
                        depth += 1;
                        if depth > 64 {
                            return None;
                        }
                        i += 1;
                    }
                    b'}' | b']' => {
                        depth = depth.checked_sub(1)?;
                        i += 1;
                        if depth == 0 {
                            return Some(i);
                        }
                    }
                    _ => i += 1,
                }
            }
            None
        }
        Some(_) => {
            let mut i = start;
            while i < b.len() && !matches!(b[i], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
                i += 1;
            }
            (i > start).then_some(i)
        }
        None => None,
    }
}

/// Zero-DOM top-level extractor for `_scroll_id` from an ES/OpenSearch `_search` response.
pub(super) fn extract_scroll_id(raw: &str) -> Option<String> {
    let (b, mut i) = (raw.as_bytes(), 0usize);
    skip_ws(b, &mut i);
    if b.get(i) != Some(&b'{') {
        return None;
    }
    i += 1;
    skip_ws(b, &mut i);
    if b.get(i) == Some(&b'}') {
        return None;
    }
    loop {
        skip_ws(b, &mut i);
        let ke = scan_str_end(b, i)?;
        let key = &raw[i + 1..ke - 1];
        i = ke;
        skip_ws(b, &mut i);
        if b.get(i) != Some(&b':') {
            return None;
        }
        i += 1;
        skip_ws(b, &mut i);
        let ve = scan_val_end(b, i)?;
        if key == "_scroll_id" {
            return serde_json::from_str::<String>(raw[i..ve].trim())
                .ok()
                .filter(|s| !s.is_empty());
        }
        i = ve;
        skip_ws(b, &mut i);
        match b.get(i) {
            Some(b',') => i += 1,
            Some(b'}') => return None,
            _ => return None,
        }
    }
}

pub(super) struct ScrollPageParams<'a> {
    pub(super) client: &'a SearchHttpClient,
    pub(super) index: &'a str,
    pub(super) schema: &'a SchemaRef,
    pub(super) watermark_field: Option<&'a str>,
    pub(super) keep_alive: &'a str,
    pub(super) page_size: usize,
    pub(super) since_watermark: Option<&'a Value>,
    pub(super) since_id: Option<&'a Value>,
    pub(super) until_watermark: Option<&'a Value>,
    pub(super) until_id: Option<&'a Value>,
    pub(super) pipeline_id: u32,
    pub(super) split_id: u64,
}

pub(super) enum ScrollPageOutcome {
    Batch { batch: DeltaBatch, done: bool },
    EmptyContinue,
    Done,
}

fn build_initial_scroll_body(params: &ScrollPageParams<'_>) -> Result<Vec<u8>, ConnectorError> {
    let mut body = Map::from_iter([("size".into(), json!(params.page_size))]);
    let sort = match params.watermark_field {
        Some(wm) => json!([{ wm: "asc" }, { "_doc": "asc" }]),
        None => json!([{ "_doc": "asc" }]),
    };
    body.insert("sort".into(), sort);
    if let Some(wm) = params.watermark_field {
        if let Some(q) = build_incremental_query(
            wm, None, params.since_watermark, params.since_id, params.until_watermark,
        ) {
            body.insert("query".into(), q);
        }
    }
    serde_json::to_vec(&Value::Object(body)).map_err(|e| ConnectorError::Protocol(e.to_string()))
}

pub(super) fn fetch_scroll_page(
    params: &ScrollPageParams<'_>,
    guard: &mut ScrollGuard,
) -> Result<ScrollPageOutcome, ConnectorError> {
    let (is_initial, path, req_body) = match guard.current_id() {
        None => {
            let ka = uri_encode_component(params.keep_alive);
            let p = SearchHttpClient::index_path(params.index, &format!("/_search?scroll={ka}"));
            (true, p, build_initial_scroll_body(params)?)
        }
        Some(sid) => {
            let body = serde_json::to_vec(&json!({
                "scroll": params.keep_alive,
                "scroll_id": sid,
            }))
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            (false, "/_search/scroll".to_string(), body)
        }
    };
    let resp = params.client.request_json(HttpMethod::Post, &path, &req_body)?;
    if is_initial && matches!(resp.status, 400 | 404 | 405 | 501) {
        return Err(scroll_unavailable_err());
    }
    if !(200..300).contains(&resp.status) {
        return Err(ConnectorError::Transport(
            params.client.format_http_error(&format!("search POST {path}"), &resp),
        ));
    }
    let body_str = std::str::from_utf8(&resp.body)
        .map_err(|_| ConnectorError::Protocol("search response is not valid UTF-8".into()))?;
    if let Some(sid) = extract_scroll_id(body_str) {
        guard.update(sid);
    }
    let (_, mut hits) = extract_search_response(body_str)?;
    let raw_len = hits.len();
    if raw_len == 0 {
        guard.close_now();
        return Ok(ScrollPageOutcome::Done);
    }
    if let (Some(swm), Some(sid)) = (params.since_watermark, params.since_id) {
        hits.retain(|h| !is_at_or_before_since(h, swm, sid, false));
    }
    let mut reached_upper = false;
    if let (Some(uwm), Some(uid)) = (params.until_watermark, params.until_id) {
        if let Some(cut) = hits.iter().position(|h| is_wm_after_until(h, uwm)) {
            hits.truncate(cut);
            reached_upper = true;
        }
        hits.retain(|h| !is_after_until(h, uwm, uid, false));
    }
    let done = if reached_upper {
        guard.close_now();
        true
    } else if guard.current_id().is_some() {
        false
    } else if raw_len >= params.page_size {
        return Err(scroll_unavailable_err());
    } else {
        true
    };
    if !hits.is_empty() {
        let batch = decode_hits_to_delta_batch(&hits, params.schema, params.pipeline_id, params.split_id)?;
        Ok(ScrollPageOutcome::Batch { batch, done })
    } else if done {
        Ok(ScrollPageOutcome::Done)
    } else {
        Ok(ScrollPageOutcome::EmptyContinue)
    }
}
