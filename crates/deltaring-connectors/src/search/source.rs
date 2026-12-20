//! Elasticsearch / OpenSearch Sliced PIT / `search_after` Batch & Incremental Source (`search::source`).
//!
//! Auto-detects Elasticsearch (`POST /{index}/_pit`, `DELETE /_pit`) vs OpenSearch
//! (`POST /{index}/_search/point_in_time`, `DELETE /_search/point_in_time`), falls back gracefully
//! to `search_after` on `_id` if PIT is unavailable, ALWAYS closes PIT on drop via RAII guard,
//! supports composite `(watermark, _id)` `OpaqueCursor` for `IncrementalBatch`, and decodes
//! `_source` JSON straight into Arrow columns with `1-bit dlq_mask` isolation.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    columns_to_arrow_schema, ConnectorError, NamespaceFilter, OpaqueCursor, SearchSinkConfig,
    SearchSourceConfig, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::http_sync::{uri_encode_component, HttpMethod};
use crate::search::client::{SearchDistribution, SearchHttpClient};
use crate::search::mapping::{
    decode_hits_to_delta_batch, es_mapping_response_to_arrow_schema, extract_search_response,
};

/// Composite `(watermark, _id)` cursor persisted inside [`OpaqueCursor`] for `IncrementalBatch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchIncrementalCursor { pub watermark: Value, pub last_id: String }

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SearchSplitPayload {
    pit_id: Option<String>, slice_id: usize, max_slices: usize, search_after: Option<Vec<Value>>,
    since_watermark: Option<Value>, until_watermark: Option<Value>, until_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SearchSplitCursor {
    pit_id: Option<String>, slice_id: usize, max_slices: usize, search_after: Option<Vec<Value>>, exhausted: bool,
}

struct PitGuard { client: SearchHttpClient, dist: SearchDistribution, pit_id: String }

impl Drop for PitGuard {
    fn drop(&mut self) { let _ = close_pit(&self.client, self.dist, &self.pit_id); }
}

fn open_pit(
    client: &SearchHttpClient, dist: SearchDistribution, index: &str, keep_alive: &str,
) -> Result<Option<String>, ConnectorError> {
    let ka = uri_encode_component(keep_alive);
    let path = match dist {
        SearchDistribution::Elasticsearch => SearchHttpClient::index_path(index, &format!("/_pit?keep_alive={ka}")),
        SearchDistribution::OpenSearch => SearchHttpClient::index_path(index, &format!("/_search/point_in_time?keep_alive={ka}")),
    };
    let resp = client.request(HttpMethod::Post, &path, None, b"")?;
    if matches!(resp.status, 400 | 404 | 405 | 501) { return Ok(None); }
    if !(200..300).contains(&resp.status) {
        return Err(ConnectorError::Transport(format!("search open PIT ({path}) failed with HTTP {}: {}", resp.status, resp.body_lossy())));
    }
    let val: Value = serde_json::from_slice(&resp.body).map_err(|e| ConnectorError::Protocol(format!("invalid PIT response JSON: {e}")))?;
    Ok(val.get("id").or_else(|| val.get("pit_id")).and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from))
}

fn close_pit(client: &SearchHttpClient, dist: SearchDistribution, pit_id: &str) -> Result<(), ConnectorError> {
    let (path, body) = match dist {
        SearchDistribution::Elasticsearch => ("/_pit", serde_json::to_vec(&json!({ "id": pit_id }))),
        SearchDistribution::OpenSearch => ("/_search/point_in_time", serde_json::to_vec(&json!({ "pit_id": [pit_id] }))),
    };
    let bytes = body.map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let _ = client.request_json(HttpMethod::Delete, path, &bytes)?;
    Ok(())
}

/// Pure Safe-Rust Elasticsearch / OpenSearch snapshot, incremental, and reconcile readback source.
pub struct ElasticsearchSource {
    client: SearchHttpClient, table_id: TableId, index: String, pk_columns: Vec<String>,
    watermark_field: Option<String>, pit_keep_alive: String, slices: usize, page_size: usize,
    pipeline_id: u32, explicit_schema: Option<SchemaRef>, cached_schema: Option<SchemaRef>,
    incremental_since: Option<SearchIncrementalCursor>, incremental_until: Option<SearchIncrementalCursor>,
    active_pit: Option<Arc<PitGuard>>,
}

impl ElasticsearchSource {
    pub fn from_config(cfg: &SearchSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        let client = SearchHttpClient::from_source_config(cfg)?;
        let explicit_schema = (!cfg.schema.is_empty()).then(|| columns_to_arrow_schema(&cfg.schema)).transpose()?;
        Ok(Self {
            client, table_id: TableId::new("elasticsearch", &cfg.index), index: cfg.index.clone(),
            pk_columns: cfg.pk_columns.clone(),
            watermark_field: cfg.watermark_field.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(String::from),
            pit_keep_alive: cfg.pit_keep_alive.clone(), slices: cfg.slices.max(1), page_size: cfg.page_size.max(1),
            pipeline_id, explicit_schema, cached_schema: None, incremental_since: None, incremental_until: None, active_pit: None,
        })
    }

    pub fn from_sink_config(
        cfg: &SearchSinkConfig, target: &TableId, pk_columns: &[String], pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = SearchHttpClient::from_sink_config(cfg)?;
        let index = cfg.index.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target.name.clone());
        let pks = if !pk_columns.is_empty() { pk_columns.to_vec() }
            else if !cfg.id_columns.is_empty() { cfg.id_columns.clone() }
            else { vec!["_id".into()] };
        Ok(Self {
            client, table_id: target.clone(), index, pk_columns: pks, watermark_field: None,
            pit_keep_alive: "5m".into(), slices: 1, page_size: 4_096, pipeline_id,
            explicit_schema: None, cached_schema: None, incremental_since: None, incremental_until: None, active_pit: None,
        })
    }

    pub fn client(&self) -> &SearchHttpClient { &self.client }

    fn resolve_schema(&mut self) -> Result<SchemaRef, ConnectorError> {
        if let Some(ref s) = self.explicit_schema { return Ok(Arc::clone(s)); }
        if let Some(ref s) = self.cached_schema { return Ok(Arc::clone(s)); }
        let path = SearchHttpClient::index_path(&self.index, "/_mapping");
        let resp = self.client.request(HttpMethod::Get, &path, None, b"")?;
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(format!("search GET {path} failed with HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        let schema = es_mapping_response_to_arrow_schema(&resp.body, &self.index, self.pk_columns.iter().any(|k| k == "_id"))?;
        self.cached_schema = Some(Arc::clone(&schema));
        Ok(schema)
    }
}

impl SourceMetadata for ElasticsearchSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: true, emits_full_before_image: false, emits_unchanged_large_cols: true }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        if filter.namespaces.as_ref().is_some_and(|ns| !ns.iter().any(|n| n == &self.table_id.namespace)) {
            return Ok(Vec::new());
        }
        Ok(vec![self.table_id.clone()])
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.table_id && table.name != self.index {
            return Err(ConnectorError::InvalidInput("ElasticsearchSource table mismatch".into()));
        }
        Ok(TableSpec::new(table.clone(), self.resolve_schema()?, self.pk_columns.clone()))
    }
}

fn encode_opt_inc_cursor(c: Option<&SearchIncrementalCursor>) -> Result<Option<OpaqueCursor>, ConnectorError> {
    c.map(|v| serde_json::to_vec(v).map(OpaqueCursor::opaque_token).map_err(|e| ConnectorError::Protocol(e.to_string()))).transpose()
}

impl SplitEnumerator for ElasticsearchSource {
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        self.active_pit = None;
        self.incremental_until = None;
        self.incremental_since = since.map(|cur| {
            serde_json::from_slice(cur.raw_bytes()).map_err(|e| ConnectorError::Protocol(format!("corrupt search incremental cursor: {e}")))
        }).transpose()?;
        Ok(())
    }

    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let Some(ref wm) = self.watermark_field else { return Ok(None); };
        let mut body = Map::from_iter([
            ("size".into(), json!(1)), ("_source".into(), json!(false)),
            ("sort".into(), json!([{ wm: "desc" }, { "_id": "desc" }])),
        ]);
        if let Some(ref since) = self.incremental_since {
            body.insert("query".into(), json!({ "range": { wm: { "gte": since.watermark } } }));
        }
        let req_bytes = serde_json::to_vec(&Value::Object(body)).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let path = SearchHttpClient::index_path(&self.index, "/_search");
        let resp = self.client.request_json(HttpMethod::Post, &path, &req_bytes)?;
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(format!("search high-water query failed with HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        let val: Value = serde_json::from_slice(&resp.body).map_err(|e| ConnectorError::Protocol(format!("invalid high-water JSON: {e}")))?;
        let Some(hit) = val.pointer("/hits/hits/0") else { return encode_opt_inc_cursor(self.incremental_since.as_ref()); };
        let sort_arr = hit.get("sort").and_then(Value::as_array);
        let wm_val = sort_arr.and_then(|a| a.first()).cloned()
            .ok_or_else(|| ConnectorError::Protocol("search high-water hit missing sort[0] watermark".into()))?;
        let last_id = hit.get("_id").and_then(Value::as_str)
            .or_else(|| sort_arr.and_then(|a| a.get(1)).and_then(Value::as_str)).unwrap_or("").to_string();
        if self.incremental_since.as_ref().is_some_and(|s| wm_val == s.watermark && last_id <= s.last_id) {
            return encode_opt_inc_cursor(self.incremental_since.as_ref());
        }
        let hw = SearchIncrementalCursor { watermark: wm_val, last_id };
        self.incremental_until = Some(hw.clone());
        encode_opt_inc_cursor(Some(&hw))
    }

    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        self.watermark_field.is_none().then(|| OpaqueCursor::opaque_token(cursor.0.clone()))
    }

    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let (pit_id, slice_id, max_slices, search_after) = match cursor {
            None => {
                self.active_pit = None;
                let dist = self.client.detect_distribution()?;
                let pid = open_pit(&self.client, dist, &self.index, &self.pit_keep_alive)?;
                if let Some(ref id) = pid {
                    self.active_pit = Some(Arc::new(PitGuard { client: self.client.clone(), dist, pit_id: id.clone() }));
                }
                let is_inc = self.watermark_field.is_some();
                let max_s = if !is_inc && pid.is_some() { self.slices.max(1) } else { 1 };
                let sa = is_inc.then(|| self.incremental_since.as_ref().map(|c| vec![c.watermark.clone(), Value::String(c.last_id.clone())])).flatten();
                (pid, 0usize, max_s, sa)
            }
            Some(c) => {
                let st: SearchSplitCursor = serde_json::from_slice(&c.0)
                    .map_err(|e| ConnectorError::Protocol(format!("corrupt search SplitCursor: {e}")))?;
                if st.exhausted || st.slice_id >= st.max_slices { return Ok(None); }
                (st.pit_id, st.slice_id, st.max_slices, st.search_after)
            }
        };
        let payload = serde_json::to_vec(&SearchSplitPayload {
            pit_id: pit_id.clone(), slice_id, max_slices, search_after: search_after.clone(),
            since_watermark: self.incremental_since.as_ref().map(|c| c.watermark.clone()),
            until_watermark: self.incremental_until.as_ref().map(|c| c.watermark.clone()),
            until_id: self.incremental_until.as_ref().map(|c| c.last_id.clone()),
        }).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let next = serde_json::to_vec(&SearchSplitCursor {
            pit_id, slice_id: slice_id + 1, max_slices, search_after, exhausted: slice_id + 1 >= max_slices,
        }).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: slice_id as u64, payload }, SplitCursor(next))))
    }
}

struct SearchSplitIter {
    client: SearchHttpClient, index: String, schema: SchemaRef, watermark_field: Option<String>,
    pit_keep_alive: String, pit_id: Option<String>, _pit_guard: Option<Arc<PitGuard>>,
    slice_id: usize, max_slices: usize, page_size: usize, search_after: Option<Vec<Value>>,
    since_watermark: Option<Value>, until_watermark: Option<Value>, until_id: Option<String>,
    pipeline_id: u32, split_id: u64, done: bool,
}

impl SearchSplitIter {
    fn build_request_body(&self) -> Result<Vec<u8>, ConnectorError> {
        let mut body = Map::from_iter([("size".into(), json!(self.page_size))]);
        if let Some(ref pid) = self.pit_id {
            body.insert("pit".into(), json!({ "id": pid, "keep_alive": self.pit_keep_alive }));
            if self.max_slices > 1 { body.insert("slice".into(), json!({ "id": self.slice_id, "max": self.max_slices })); }
        }
        let sort = match &self.watermark_field {
            Some(wm) => json!([{ wm: "asc" }, { "_id": "asc" }]),
            None if self.pit_id.is_some() => json!([{ "_shard_doc": "asc" }]),
            None => json!([{ "_id": "asc" }]),
        };
        body.insert("sort".into(), sort);
        if let Some(ref sa) = self.search_after { body.insert("search_after".into(), Value::Array(sa.clone())); }
        if let Some(ref wm) = self.watermark_field {
            let mut rng = Map::new();
            if let Some(ref lo) = self.since_watermark { rng.insert("gte".into(), lo.clone()); }
            if let Some(ref hi) = self.until_watermark { rng.insert("lte".into(), hi.clone()); }
            if !rng.is_empty() { body.insert("query".into(), json!({ "range": { wm: Value::Object(rng) } })); }
        }
        serde_json::to_vec(&Value::Object(body)).map_err(|e| ConnectorError::Protocol(e.to_string()))
    }

    fn fetch_next_page(&mut self) -> Result<Option<DeltaBatch>, ConnectorError> {
        let path = if self.pit_id.is_some() { "/_search".into() } else { SearchHttpClient::index_path(&self.index, "/_search") };
        let resp = self.client.request_json(HttpMethod::Post, &path, &self.build_request_body()?)?;
        if !(200..300).contains(&resp.status) {
            return Err(ConnectorError::Transport(format!("search POST {path} failed with HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        let body_str = std::str::from_utf8(&resp.body).map_err(|_| ConnectorError::Protocol("search response is not valid UTF-8".into()))?;
        let (rotated_pit, mut hits) = extract_search_response(body_str)?;
        if let Some(np) = rotated_pit { self.pit_id = Some(np); }
        if hits.is_empty() { self.done = true; return Ok(None); }

        let mut reached_upper = false;
        if let (Some(ref until_wm), Some(ref until_id)) = (&self.until_watermark, &self.until_id) {
            if let Some(cut) = hits.iter().position(|h| {
                h.sort_raw.and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok())
                    .is_some_and(|sv| sv.first() == Some(until_wm) && h.id.as_deref().is_some_and(|id| id > until_id.as_str()))
            }) {
                hits.truncate(cut);
                reached_upper = true;
            }
        }
        let next_sa = hits.last().and_then(|h| h.sort_raw).and_then(|sr| serde_json::from_str::<Vec<Value>>(sr).ok());
        if reached_upper || next_sa.is_none() { self.done = true; } else { self.search_after = next_sa; }
        if hits.is_empty() { self.done = true; return Ok(None); }
        Ok(Some(decode_hits_to_delta_batch(&hits, &self.schema, self.pipeline_id, self.split_id)?))
    }
}

impl Iterator for SearchSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done { return None; }
        match self.fetch_next_page() {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => None,
            Err(e) => { self.done = true; Some(Err(e)) }
        }
    }
}

impl SplitReader for ElasticsearchSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: SearchSplitPayload = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt search SplitDesc: {e}")))?;
        Ok(Box::new(SearchSplitIter {
            client: self.client.clone(), index: self.index.clone(), schema: Arc::clone(&spec.schema),
            watermark_field: self.watermark_field.clone(), pit_keep_alive: self.pit_keep_alive.clone(),
            pit_id: p.pit_id, _pit_guard: self.active_pit.clone(), slice_id: p.slice_id,
            max_slices: p.max_slices, page_size: self.page_size, search_after: p.search_after,
            since_watermark: p.since_watermark, until_watermark: p.until_watermark, until_id: p.until_id,
            pipeline_id: self.pipeline_id, split_id: split.split_id, done: false,
        }))
    }
}
