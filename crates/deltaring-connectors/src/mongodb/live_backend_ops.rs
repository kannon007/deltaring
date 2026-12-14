//! Change Stream Event & Cursor Reply Helpers (`mongodb::live_backend_ops`).

use deltaring_connector::{ConnectorError, TableId};
use serde_json::{Map, Value};

use super::backend::MongoChangeOp;
use super::bson_codec::extjson_as_i64;
use super::doc_normalizer::extract_canonical_id;
use super::live_backend::MONGO_LEDGER_COLLECTION;

pub(crate) fn parse_change_event(
    default_db: &str,
    op_type: &str,
    ev: &Map<String, Value>,
) -> Result<Option<(TableId, MongoChangeOp)>, ConnectorError> {
    let Some(ns) = ev.get("ns").and_then(Value::as_object) else { return Ok(None); };
    let ns_db = ns.get("db").and_then(Value::as_str).unwrap_or(default_db);
    let ns_coll = ns.get("coll").and_then(Value::as_str).unwrap_or("");
    if ns_coll.is_empty() || ns_coll == MONGO_LEDGER_COLLECTION || ns_coll.starts_with("system.") {
        return Ok(None);
    }
    let table = TableId::new(ns_db, ns_coll);
    let op = match op_type {
        "insert" => {
            let Some(fd) = ev.get("fullDocument") else { return Ok(None); };
            MongoChangeOp::Insert {
                full_doc_json: serde_json::to_string(fd).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
            }
        }
        "replace" => {
            let Some(fd) = ev.get("fullDocument") else { return Ok(None); };
            MongoChangeOp::Replace {
                full_doc_json: serde_json::to_string(fd).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
            }
        }
        "update" => {
            let Some(id) = ev.get("documentKey").and_then(|d| d.get("_id")).and_then(extract_canonical_id) else {
                return Ok(None);
            };
            let full_doc_json = ev
                .get("fullDocument")
                .filter(|v| !v.is_null())
                .map(|v| serde_json::to_string(v).map_err(|e| ConnectorError::Protocol(e.to_string())))
                .transpose()?;
            let upd = ev.get("updateDescription").and_then(Value::as_object);
            let updated_fields_json = match upd.and_then(|d| d.get("updatedFields")) {
                Some(v) => serde_json::to_string(v).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
                None => "{}".to_string(),
            };
            let removed_fields = upd
                .and_then(|d| d.get("removedFields"))
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                .unwrap_or_default();
            MongoChangeOp::Update { id, full_doc_json, updated_fields_json, removed_fields }
        }
        "delete" => {
            let Some(id) = ev.get("documentKey").and_then(|d| d.get("_id")).and_then(extract_canonical_id) else {
                return Ok(None);
            };
            MongoChangeOp::Delete { id }
        }
        "drop" => MongoChangeOp::DropCollection,
        _ => return Ok(None),
    };
    Ok(Some((table, op)))
}

pub(crate) fn extract_cursor_id(doc: &Map<String, Value>) -> i64 {
    doc.get("cursor").and_then(Value::as_object).and_then(|c| c.get("id")).and_then(extjson_as_i64).unwrap_or(0)
}

pub(crate) fn cursor_batch_values(doc: &Map<String, Value>, field: &str) -> Vec<Value> {
    doc.get("cursor").and_then(Value::as_object).and_then(|c| c.get(field)).and_then(Value::as_array).cloned().unwrap_or_default()
}

pub(crate) fn push_user_coll(db: &str, item: &Value, out: &mut Vec<TableId>) {
    if let Some(name) = item.get("name").and_then(Value::as_str) {
        if !name.starts_with("system.") && name != MONGO_LEDGER_COLLECTION {
            out.push(TableId::new(db, name));
        }
    }
}

pub(crate) fn check_write_errors(doc: &Map<String, Value>, op_name: &str) -> Result<(), ConnectorError> {
    if let Some(errs) = doc.get("writeErrors").and_then(Value::as_array) {
        if !errs.is_empty() {
            let first = errs[0].get("errmsg").and_then(Value::as_str).unwrap_or("write error");
            let code = errs[0].get("code").and_then(extjson_as_i64).unwrap_or(-1);
            return Err(ConnectorError::Transport(format!(
                "MongoDB {op_name} writeError (code {code}, {} error(s)): {first}",
                errs.len()
            )));
        }
    }
    Ok(())
}
