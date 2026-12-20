//! PIT Guard & Incremental Query Helpers (`search::pit_query`).

#![forbid(unsafe_code)]

use std::sync::Mutex;

use deltaring_connector::ConnectorError;
use serde_json::{json, Map, Value};

use crate::http_sync::{uri_encode_component, HttpMethod};
use crate::search::client::{SearchDistribution, SearchHttpClient};
use crate::search::mapping::{extract_search_response, SearchHitSlice};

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

fn update_max_id(max_id: &mut Option<String>, candidate: Option<&str>) {
    if let Some(id) = candidate {
        if max_id.as_deref().is_none_or(|cur| id > cur) {
            *max_id = Some(id.to_string());
        }
    }
}

/// Computes the true lexicographic maximum `_id` among all docs matching `term: { wm: wm_val }`.
///
/// Uses a dedicated PIT (`sort: [{"_shard_doc": "asc"}]`, `_source: false`) when supported so
/// ES 8 / OpenSearch 2 never require `_id` fielddata, and falls back cleanly when PIT is absent.
pub(super) fn resolve_max_id_at_watermark(
    client: &SearchHttpClient,
    index: &str,
    keep_alive: &str,
    page_size: usize,
    wm: &str,
    wm_val: &Value,
    initial_id: Option<String>,
) -> Result<Value, ConnectorError> {
    if wm_val.is_null() {
        return Ok(initial_id.map(Value::String).unwrap_or(Value::Null));
    }
    let mut max_id = initial_id;
    let page = page_size.max(1);
    let dist = client.detect_distribution()?;
    if let Some(mut pit_id) = open_pit(client, dist, index, keep_alive)? {
        let pit_guard = PitGuard::new(client.clone(), dist, pit_id.clone());
        let mut search_after: Option<Vec<Value>> = None;
        loop {
            let mut body = Map::from_iter([
                ("size".into(), json!(page)),
                ("_source".into(), json!(false)),
                ("pit".into(), json!({ "id": pit_id, "keep_alive": keep_alive })),
                ("query".into(), json!({ "term": { wm: wm_val } })),
                ("sort".into(), json!([{ "_shard_doc": "asc" }])),
            ]);
            if let Some(ref sa) = search_after {
                body.insert("search_after".into(), Value::Array(sa.clone()));
            }
            let req = serde_json::to_vec(&Value::Object(body)).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let resp = client.request_json(HttpMethod::Post, "/_search", &req)?;
            if !(200..300).contains(&resp.status) {
                return Err(ConnectorError::Transport(format!(
                    "search high-water tie-scan POST /_search failed with HTTP {}: {}",
                    resp.status,
                    resp.body_lossy()
                )));
            }
            let txt = std::str::from_utf8(&resp.body)
                .map_err(|_| ConnectorError::Protocol("search tie-scan response is not valid UTF-8".into()))?;
            let (rotated_pit, hits) = extract_search_response(txt)?;
            if let Some(np) = rotated_pit {
                pit_guard.update(&np);
                pit_id = np;
            }
            if hits.is_empty() { break; }
            let next_sa = hits.last().and_then(|h| h.sort_raw).and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok());
            for h in &hits { update_max_id(&mut max_id, h.id.as_deref()); }
            if next_sa.is_none() || next_sa == search_after { break; }
            search_after = next_sa;
        }
        return Ok(max_id.map(Value::String).unwrap_or(Value::Null));
    }

    // Non-PIT fallback: try O(1) descending _id tiebreak first; if _id fielddata is disabled (400),
    // scan matching ties with _doc ordering within ES's default result window.
    let path = SearchHttpClient::index_path(index, "/_search");
    let req = serde_json::to_vec(&json!({
        "size": 1, "_source": false,
        "query": { "term": { wm: wm_val } },
        "sort": [{ wm: "desc" }, { "_id": "desc" }]
    })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let resp = client.request_json(HttpMethod::Post, &path, &req)?;
    if (200..300).contains(&resp.status) {
        let txt = std::str::from_utf8(&resp.body)
            .map_err(|_| ConnectorError::Protocol("search tie-scan response is not valid UTF-8".into()))?;
        let (_, hits) = extract_search_response(txt)?;
        if let Some(h) = hits.first() {
            let wm_matches = h.sort_raw
                .and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok())
                .and_then(|sv| sv.into_iter().next())
                .is_none_or(|v| cmp_json_sort_val(&v, wm_val).is_eq());
            if wm_matches { update_max_id(&mut max_id, h.id.as_deref()); }
        }
        return Ok(max_id.map(Value::String).unwrap_or(Value::Null));
    }
    if resp.status != 400 {
        return Err(ConnectorError::Transport(format!(
            "search high-water tie-scan POST {path} failed with HTTP {}: {}",
            resp.status,
            resp.body_lossy()
        )));
    }
    const MAX_WINDOW: usize = 10_000;
    let mut from = 0usize;
    while from < MAX_WINDOW {
        let sz = page.min(MAX_WINDOW - from);
        let scan_req = serde_json::to_vec(&json!({
            "from": from, "size": sz, "_source": false,
            "query": { "term": { wm: wm_val } },
            "sort": [{ "_doc": "asc" }]
        })).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let sresp = client.request_json(HttpMethod::Post, &path, &scan_req)?;
        if !(200..300).contains(&sresp.status) {
            return Err(ConnectorError::Transport(format!(
                "search high-water _doc tie-scan POST {path} failed with HTTP {}: {}",
                sresp.status,
                sresp.body_lossy()
            )));
        }
        let txt = std::str::from_utf8(&sresp.body)
            .map_err(|_| ConnectorError::Protocol("search _doc tie-scan response is not valid UTF-8".into()))?;
        let (_, hits) = extract_search_response(txt)?;
        let n = hits.len();
        for h in &hits { update_max_id(&mut max_id, h.id.as_deref()); }
        if n < sz { return Ok(max_id.map(Value::String).unwrap_or(Value::Null)); }
        from += n;
    }
    Err(ConnectorError::Protocol(
        "Elasticsearch high-water _id tie-scan exceeded 10000-doc window without PIT; enable PIT or configure a non-_id PK tiebreaker".into(),
    ))
}
