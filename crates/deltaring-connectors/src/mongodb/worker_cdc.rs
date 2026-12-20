//! MongoDB Partial-Update CDC Decoding Helper (`mongodb::worker_cdc`).
//!
//! Ensures polymorphic updates on known typed columns (which spill into `_overflow_json`)
//! carry `OVERFLOW_PARTIAL_SENTINEL` and mark `_overflow_json` active in `changed_cols_mask`
//! when `full_document_update_lookup = false`.

#![forbid(unsafe_code)]

use std::collections::HashSet;

use arrow_schema::SchemaRef;
use deltaring_connector::{ConnectorError, OVERFLOW_JSON_COLUMN};
use deltaring_core::DeltaBatch;
use serde_json::{Map, Value};

use super::bulk_write::{OVERFLOW_PARTIAL_SENTINEL, OVERFLOW_UNSET_SENTINEL};
use super::doc_normalizer::{canonical_id_to_json_value, decode_mongo_docs_to_batch};

pub(super) fn decode_mongo_update_change(
    schema: &SchemaRef,
    id: &str,
    full_doc_json: Option<String>,
    updated_fields_json: &str,
    removed_fields: &[String],
    seq_ep: u64,
) -> Result<(DeltaBatch, Option<Vec<bool>>), ConnectorError> {
    if let Some(full) = full_doc_json {
        let qb = decode_mongo_docs_to_batch(schema, &[full], Some(vec![1]), seq_ep)?;
        return Ok((qb, None));
    }
    let mut upd_map: Map<String, Value> = serde_json::from_str(updated_fields_json).unwrap_or_default();
    upd_map.insert("_id".into(), canonical_id_to_json_value(id)?);
    let known: HashSet<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|&n| n != "_id" && n != OVERFLOW_JSON_COLUMN)
        .collect();
    let all_unsets: Vec<Value> = removed_fields
        .iter()
        .filter(|rf| rf.as_str() != "_id")
        .map(|rf| Value::String(rf.clone()))
        .collect();
    let ov_col_idx = schema.column_with_name(OVERFLOW_JSON_COLUMN).map(|(i, _)| i);
    let has_dyn_upd = upd_map.keys().any(|k| k != "_id" && !known.contains(k.as_str()));
    let mut any_overflow = ov_col_idx.is_some() && (has_dyn_upd || !all_unsets.is_empty());
    if any_overflow {
        let mut ov_meta = match upd_map.remove(OVERFLOW_JSON_COLUMN) {
            Some(Value::Object(m)) => m,
            _ => Map::new(),
        };
        ov_meta.insert(OVERFLOW_PARTIAL_SENTINEL.into(), Value::Bool(true));
        if !all_unsets.is_empty() {
            ov_meta.insert(OVERFLOW_UNSET_SENTINEL.into(), Value::Array(all_unsets));
        }
        upd_map.insert(OVERFLOW_JSON_COLUMN.into(), Value::Object(ov_meta));
    }
    let doc_s = serde_json::to_string(&upd_map).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let mut qb = decode_mongo_docs_to_batch(schema, &[doc_s], Some(vec![1]), seq_ep)?;
    if let Some(ov_idx) = ov_col_idx {
        if !any_overflow && !qb.payload.column(ov_idx).is_null(0) {
            any_overflow = true;
            let mut ov_meta = Map::new();
            ov_meta.insert(OVERFLOW_PARTIAL_SENTINEL.into(), Value::Bool(true));
            upd_map.insert(OVERFLOW_JSON_COLUMN.into(), Value::Object(ov_meta));
            let doc_s = serde_json::to_string(&upd_map)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            qb = decode_mongo_docs_to_batch(schema, &[doc_s], Some(vec![1]), seq_ep)?;
        }
    }
    let mask: Vec<bool> = schema
        .fields()
        .iter()
        .map(|f| {
            f.name() == "_id"
                || (f.name() == OVERFLOW_JSON_COLUMN && any_overflow)
                || (f.name() != OVERFLOW_JSON_COLUMN && upd_map.contains_key(f.name()))
                || removed_fields.iter().any(|rf| rf == f.name())
        })
        .collect();
    Ok((qb, Some(mask)))
}
