//! MongoDB Partial-Update CDC Decoding Helper (`mongodb::worker_cdc`).
//!
//! Handles both `RawDocument` (`_id`, `_doc`) and `ControlledFlatten` (`_overflow_json`) partial
//! updates when `fullDocument` is absent:
//! - `RawDocument` + `!full_document_update_lookup`: emits structured `$deltaring_partial`
//!   (`$set`/`$unset`) envelope with strictly `changed_cols_mask = Some(vec![true, true])` so
//!   downstream `partial_fold` preserves causal order and triggers C1 invalidation.
//! - `RawDocument` + `full_document_update_lookup`: fails closed on null `fullDocument`
//!   (concurrent update-then-delete race) instead of leaking sentinels or wiping `_doc`.
//! - `ControlledFlatten`: injects `$deltaring_partial`/`$deltaring_unset` into `_overflow_json`
//!   ONLY when `!full_document_update_lookup`; when `full_document_update_lookup == true`, keeps
//!   `_overflow_json` sentinel-free with mask bit `false`.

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
    full_document_update_lookup: bool,
) -> Result<(DeltaBatch, Option<Vec<bool>>), ConnectorError> {
    if let Some(full) = full_doc_json {
        let qb = decode_mongo_docs_to_batch(schema, &[full], Some(vec![1]), seq_ep)?;
        return Ok((qb, None));
    }

    let is_raw = schema.fields().len() == 2
        && schema.field(0).name() == "_id"
        && schema.field(1).name() == "_doc";
    if is_raw {
        if full_document_update_lookup {
            return Err(ConnectorError::Protocol(
                "MongoDB RawDocument updateLookup returned null fullDocument (concurrent delete race); enable changeStreamPreAndPostImages or reconcile".into(),
            ));
        }
        let trimmed = updated_fields_json.trim();
        let mut set_map = if trimmed.is_empty() {
            Map::new()
        } else {
            match serde_json::from_str::<Value>(trimmed) {
                Ok(Value::Object(m)) => m,
                Ok(_) => {
                    return Err(ConnectorError::Protocol(
                        "MongoDB RawDocument updated_fields_json must be a JSON object".into(),
                    ));
                }
                Err(e) => {
                    return Err(ConnectorError::Protocol(format!(
                        "invalid MongoDB RawDocument updated_fields_json: {e}"
                    )));
                }
            }
        };
        set_map.remove("_id");
        let unset_arr: Vec<Value> = removed_fields
            .iter()
            .filter(|rf| rf.as_str() != "_id")
            .map(|rf| Value::String(rf.clone()))
            .collect();
        let mut env = Map::with_capacity(4);
        env.insert("_id".into(), canonical_id_to_json_value(id)?);
        env.insert(OVERFLOW_PARTIAL_SENTINEL.into(), Value::Bool(true));
        env.insert("$set".into(), Value::Object(set_map));
        env.insert("$unset".into(), Value::Array(unset_arr));
        let doc_s = serde_json::to_string(&env).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let qb = decode_mongo_docs_to_batch(schema, &[doc_s], Some(vec![1]), seq_ep)?;
        return Ok((qb, Some(vec![true, true])));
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
    let mut any_overflow =
        !full_document_update_lookup && ov_col_idx.is_some() && (has_dyn_upd || !all_unsets.is_empty());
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
    if !full_document_update_lookup {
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
