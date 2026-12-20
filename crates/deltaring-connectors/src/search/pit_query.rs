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

fn value_to_tie_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn is_present_tie(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

fn cmp_json_numbers(x: &serde_json::Number, y: &serde_json::Number) -> std::cmp::Ordering {
    if let (Some(xi), Some(yi)) = (x.as_i64(), y.as_i64()) {
        xi.cmp(&yi)
    } else if let (Some(xu), Some(yu)) = (x.as_u64(), y.as_u64()) {
        xu.cmp(&yu)
    } else if let (Some(xi), Some(yu)) = (x.as_i64(), y.as_u64()) {
        if xi < 0 { std::cmp::Ordering::Less } else { (xi as u64).cmp(&yu) }
    } else if let (Some(xu), Some(yi)) = (x.as_u64(), y.as_i64()) {
        if yi < 0 { std::cmp::Ordering::Greater } else { xu.cmp(&(yi as u64)) }
    } else {
        x.as_f64().unwrap_or(0.0).total_cmp(&y.as_f64().unwrap_or(0.0))
    }
}

/// Compares native JSON sort values (Number numerically, String lexicographically without i128 parsing).
pub(super) fn cmp_json_sort_val(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => cmp_json_numbers(x, y),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        // Mixed Number/String preserves backward compatibility for legacy String cursors on numeric PKs.
        (Value::Number(x), Value::String(y)) => y
            .parse::<serde_json::Number>()
            .map_or_else(|_| x.to_string().cmp(y), |yn| cmp_json_numbers(x, &yn)),
        (Value::String(x), Value::Number(y)) => x
            .parse::<serde_json::Number>()
            .map_or_else(|_| x.cmp(&y.to_string()), |xn| cmp_json_numbers(&xn, y)),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        _ => value_to_tie_str(a).cmp(&value_to_tie_str(b)),
    }
}

fn hit_wm_and_tie(h: &SearchHitSlice<'_>, has_pk: bool) -> Option<(Value, Value)> {
    let sv = h.sort_raw.and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok())?;
    let wm = sv.first()?.clone();
    let tie = if has_pk {
        sv.get(1)
            .cloned()
            .or_else(|| h.id.as_ref().map(|s| Value::String(s.clone())))
            .unwrap_or(Value::Null)
    } else {
        h.id.as_ref()
            .map(|s| Value::String(s.clone()))
            .or_else(|| sv.get(1).cloned())
            .unwrap_or(Value::Null)
    };
    Some((wm, tie))
}

pub(super) fn is_wm_after_until(h: &SearchHitSlice<'_>, uwm: &Value) -> bool {
    h.sort_raw
        .and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok())
        .and_then(|sv| sv.into_iter().next())
        .is_some_and(|wm| cmp_json_sort_val(&wm, uwm).is_gt())
}

pub(super) fn is_at_or_before_since(h: &SearchHitSlice<'_>, swm: &Value, sid: &Value, has_pk: bool) -> bool {
    hit_wm_and_tie(h, has_pk).is_some_and(|(wm, tie)| match cmp_json_sort_val(&wm, swm) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Equal => is_present_tie(sid) && cmp_json_sort_val(&tie, sid).is_le(),
        std::cmp::Ordering::Greater => false,
    })
}

pub(super) fn is_after_until(h: &SearchHitSlice<'_>, uwm: &Value, uid: &Value, has_pk: bool) -> bool {
    hit_wm_and_tie(h, has_pk).is_some_and(|(wm, tie)| match cmp_json_sort_val(&wm, uwm) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Equal => is_present_tie(uid) && cmp_json_sort_val(&tie, uid).is_gt(),
        std::cmp::Ordering::Less => false,
    })
}

pub(super) fn build_incremental_query(
    wm: &str,
    tie_pk: Option<&str>,
    since_wm: Option<&Value>,
    since_id: Option<&Value>,
    until_wm: Option<&Value>,
) -> Option<Value> {
    let mut filters = Vec::new();
    if let Some(lo) = since_wm {
        match (tie_pk, since_id.filter(|v| is_present_tie(v))) {
            (Some(pk), Some(sid)) => filters.push(json!({
                "bool": {
                    "should": [
                        { "range": { wm: { "gt": lo } } },
                        { "bool": { "must": [{ "term": { wm: lo } }, { "range": { pk: { "gt": sid } } }] } }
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
