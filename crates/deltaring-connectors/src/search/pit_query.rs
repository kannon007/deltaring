//! PIT Guard & Incremental Query Helpers (`search::pit_query`).

#![forbid(unsafe_code)]

use std::sync::Mutex;

use deltaring_connector::ConnectorError;
use serde_json::{json, Value};

use crate::http_sync::{uri_encode_component, HttpMethod};
use crate::search::client::{SearchDistribution, SearchHttpClient};
use crate::search::mapping::SearchHitSlice;

pub(super) struct PitGuard {
    client: SearchHttpClient,
    dist: SearchDistribution,
    pit_id: Mutex<String>,
}

impl PitGuard {
    pub(super) fn new(client: SearchHttpClient, dist: SearchDistribution, pit_id: String) -> Self {
        Self { client, dist, pit_id: Mutex::new(pit_id) }
    }

    pub(super) fn update(&self, new_pit: &str) {
        *self.pit_id.lock().unwrap_or_else(|e| e.into_inner()) = new_pit.to_string();
    }
}

impl Drop for PitGuard {
    fn drop(&mut self) {
        let id = self.pit_id.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if !id.is_empty() {
            let _ = close_pit(&self.client, self.dist, &id);
        }
    }
}

pub(super) fn open_pit(
    client: &SearchHttpClient,
    dist: SearchDistribution,
    index: &str,
    keep_alive: &str,
) -> Result<Option<String>, ConnectorError> {
    let ka = uri_encode_component(keep_alive);
    let path = match dist {
        SearchDistribution::Elasticsearch => SearchHttpClient::index_path(index, &format!("/_pit?keep_alive={ka}")),
        SearchDistribution::OpenSearch => {
            SearchHttpClient::index_path(index, &format!("/_search/point_in_time?keep_alive={ka}"))
        }
    };
    let resp = client.request(HttpMethod::Post, &path, None, b"")?;
    if matches!(resp.status, 400 | 404 | 405 | 501) {
        return Ok(None);
    }
    if !(200..300).contains(&resp.status) {
        return Err(ConnectorError::Transport(format!(
            "search open PIT ({path}) failed with HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )));
    }
    let val: Value = serde_json::from_slice(&resp.body)
        .map_err(|e| ConnectorError::Protocol(format!("invalid PIT response JSON: {e}")))?;
    Ok(val
        .get("id")
        .or_else(|| val.get("pit_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(String::from))
}

pub(super) fn close_pit(
    client: &SearchHttpClient,
    dist: SearchDistribution,
    pit_id: &str,
) -> Result<(), ConnectorError> {
    let (path, body) = match dist {
        SearchDistribution::Elasticsearch => ("/_pit", serde_json::to_vec(&json!({ "id": pit_id }))),
        SearchDistribution::OpenSearch => (
            "/_search/point_in_time",
            serde_json::to_vec(&json!({ "pit_id": [pit_id] })),
        ),
    };
    let bytes = body.map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let _ = client.request_json(HttpMethod::Delete, path, &bytes)?;
    Ok(())
}

pub(super) fn value_to_tie_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

pub(super) fn cmp_tie(a: &str, b: &str) -> std::cmp::Ordering {
    match (a.parse::<i128>(), b.parse::<i128>()) {
        (Ok(x), Ok(y)) => x.cmp(&y),
        _ => a.cmp(b),
    }
}

fn parse_tie_json(s: &str) -> Value {
    s.parse::<i64>()
        .map(Value::from)
        .unwrap_or_else(|_| Value::String(s.to_string()))
}

fn hit_wm_and_tie(h: &SearchHitSlice<'_>, has_pk: bool) -> Option<(Value, String)> {
    let sv = h.sort_raw.and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok())?;
    let wm = sv.first()?.clone();
    let tie = if has_pk {
        sv.get(1)
            .map(value_to_tie_str)
            .or_else(|| h.id.clone())
            .unwrap_or_default()
    } else {
        h.id.clone()
            .or_else(|| sv.get(1).map(value_to_tie_str))
            .unwrap_or_default()
    };
    Some((wm, tie))
}

fn cmp_json_wm(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            if let (Some(xi), Some(yi)) = (x.as_i64(), y.as_i64()) { xi.cmp(&yi) }
            else if let (Some(xu), Some(yu)) = (x.as_u64(), y.as_u64()) { xu.cmp(&yu) }
            else { x.as_f64().unwrap_or(0.0).total_cmp(&y.as_f64().unwrap_or(0.0)) }
        }
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => value_to_tie_str(a).cmp(&value_to_tie_str(b)),
    }
}

pub(super) fn is_at_or_before_since(h: &SearchHitSlice<'_>, swm: &Value, sid: &str, has_pk: bool) -> bool {
    hit_wm_and_tie(h, has_pk).is_some_and(|(wm, tie)| match cmp_json_wm(&wm, swm) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Equal => cmp_tie(&tie, sid).is_le(),
        std::cmp::Ordering::Greater => false,
    })
}

pub(super) fn is_after_until(h: &SearchHitSlice<'_>, uwm: &Value, uid: &str, has_pk: bool) -> bool {
    hit_wm_and_tie(h, has_pk).is_some_and(|(wm, tie)| match cmp_json_wm(&wm, uwm) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => cmp_tie(&tie, uid).is_gt(),
        std::cmp::Ordering::Less => false,
    })
}

pub(super) fn build_incremental_query(
    wm: &str,
    tie_pk: Option<&str>,
    since_wm: Option<&Value>,
    since_id: Option<&str>,
    until_wm: Option<&Value>,
) -> Option<Value> {
    let mut filters = Vec::new();
    if let Some(lo) = since_wm {
        match (tie_pk, since_id.filter(|s| !s.is_empty())) {
            (Some(pk), Some(sid)) => filters.push(json!({
                "bool": {
                    "should": [
                        { "range": { wm: { "gt": lo } } },
                        { "bool": { "must": [{ "term": { wm: lo } }, { "range": { pk: { "gt": parse_tie_json(sid) } } }] } }
                    ],
                    "minimum_should_match": 1
                }
            })),
            _ => filters.push(json!({ "range": { wm: { "gte": lo } } })),
        }
    }
    if let Some(hi) = until_wm {
        filters.push(json!({ "range": { wm: { "lte": hi } } }));
    }
    match filters.len() {
        0 => None,
        1 => filters.pop(),
        _ => Some(json!({ "bool": { "filter": filters } })),
    }
}
