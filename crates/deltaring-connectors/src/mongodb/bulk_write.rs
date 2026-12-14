//! Arrow [`RecordBatch`] -> MongoDB `bulkWrite` Operation Encoder (`mongodb::bulk_write`).

use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::Field;
use deltaring_connector::{extract_logical_type, ConnectorError, LogicalType, OVERFLOW_JSON_COLUMN};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

use super::bson_codec::{encode_bson_ordered_doc, BsonArg};
use super::doc_normalizer::{canonical_id_to_json_value, extract_canonical_id};

pub const OVERFLOW_UNSET_SENTINEL: &str = "$deltaring_unset";
pub const OVERFLOW_PARTIAL_SENTINEL: &str = "$deltaring_partial";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MongoBulkOp {
    ReplaceOne { id: String, doc: Map<String, Value> },
    UpdateSet {
        id: String,
        set_fields: Map<String, Value>,
        #[serde(default)]
        unset_fields: Vec<String>,
    },
    DeleteOne { id: String },
}

fn cell_to_json_value(
    col: &dyn Array,
    fmt: &ArrayFormatter<'_>,
    field: &Field,
    row: usize,
) -> Result<Value, ConnectorError> {
    if col.is_null(row) {
        return Ok(Value::Null);
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return Ok(Value::Bool(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int8Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int16Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt8Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
        return Ok(Value::Number(a.value(row).into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float32Array>() {
        return Number::from_f64(f64::from(a.value(row)))
            .map(Value::Number)
            .ok_or_else(|| ConnectorError::InvalidInput("MongoDB rejects non-finite Float32".into()));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return Number::from_f64(a.value(row))
            .map(Value::Number)
            .ok_or_else(|| ConnectorError::InvalidInput("MongoDB rejects non-finite Float64".into()));
    }
    let s = fmt.value(row).try_to_string().map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    if extract_logical_type(field) == Some(LogicalType::Json) {
        return serde_json::from_str::<Value>(&s)
            .map_err(|e| ConnectorError::Protocol(format!("invalid JSON column '{}': {e}", field.name())));
    }
    Ok(Value::String(s))
}

/// Converts an Arrow [`RecordBatch`] with single-column `pk_col` into ordered MongoDB `bulkWrite` operations.
pub fn batch_to_mongo_bulk_ops(
    batch: &RecordBatch,
    pk_col: &str,
    is_delete: bool,
    changed_cols_mask: Option<&[bool]>,
) -> Result<Vec<MongoBulkOp>, ConnectorError> {
    batch_to_mongo_bulk_ops_multi(batch, &[pk_col.to_string()], is_delete, changed_cols_mask)
}

/// Converts an Arrow [`RecordBatch`] with native `["_id"]` OR heterogeneous SQL `pk_columns`
/// (e.g. `["order_id"]` or `["tenant_id", "uid"]`) into ordered MongoDB `bulkWrite` operations.
pub fn batch_to_mongo_bulk_ops_multi(
    batch: &RecordBatch,
    pk_columns: &[String],
    is_delete: bool,
    changed_cols_mask: Option<&[bool]>,
) -> Result<Vec<MongoBulkOp>, ConnectorError> {
    let schema = batch.schema();
    let effective_pks: Vec<String> = if !pk_columns.is_empty() {
        pk_columns.to_vec()
    } else if schema.index_of("_id").is_ok() {
        vec!["_id".to_string()]
    } else {
        return Err(ConnectorError::InvalidInput("MongoDB bulkWrite requires primary key".into()));
    };
    let pk_indices: Vec<usize> = effective_pks
        .iter()
        .map(|k| schema.index_of(k).map_err(|_| ConnectorError::InvalidInput(format!("MongoDB PK '{k}' missing"))))
        .collect::<Result<_, _>>()?;
    let native_id_pk = effective_pks.len() == 1 && effective_pks[0] == "_id";

    if let Some(m) = changed_cols_mask {
        if m.len() != batch.num_columns() {
            return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
        }
    }
    let opts = FormatOptions::default();
    let fmts: Vec<ArrayFormatter<'_>> = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).map_err(|e| ConnectorError::Protocol(e.to_string())))
        .collect::<Result<_, _>>()?;

    let is_raw = native_id_pk && schema.fields().len() == 2 && schema.field(1).name() == "_doc";
    let is_partial = changed_cols_mask.is_some_and(|m| m.iter().any(|&b| !b));
    let mut ops = Vec::with_capacity(batch.num_rows());

    for r in 0..batch.num_rows() {
        let (canonical_id, id_val) = if native_id_pk {
            let idx = pk_indices[0];
            if batch.column(idx).is_null(r) {
                return Err(ConnectorError::InvalidInput("MongoDB bulkWrite requires non-null `_id`".into()));
            }
            let raw_cell = cell_to_json_value(batch.column(idx).as_ref(), &fmts[idx], schema.field(idx), r)?;
            match raw_cell {
                Value::String(s) => {
                    let typed = canonical_id_to_json_value(&s)?;
                    (s, typed)
                }
                other => {
                    let cid = extract_canonical_id(&other).ok_or_else(|| {
                        ConnectorError::InvalidInput("invalid MongoDB `_id` value".into())
                    })?;
                    (cid, other)
                }
            }
        } else if pk_indices.len() == 1 {
            let idx = pk_indices[0];
            if batch.column(idx).is_null(r) {
                return Err(ConnectorError::InvalidInput("MongoDB bulkWrite requires non-null primary key".into()));
            }
            let v = cell_to_json_value(batch.column(idx).as_ref(), &fmts[idx], schema.field(idx), r)?;
            let cid = extract_canonical_id(&v)
                .ok_or_else(|| ConnectorError::InvalidInput("invalid synthesized MongoDB `_id`".into()))?;
            let typed = canonical_id_to_json_value(&cid)?;
            (cid, typed)
        } else {
            let mut pk_obj = Map::with_capacity(pk_indices.len());
            for &idx in &pk_indices {
                if batch.column(idx).is_null(r) {
                    return Err(ConnectorError::InvalidInput("MongoDB composite PK cannot contain NULL".into()));
                }
                let f = schema.field(idx);
                pk_obj.insert(f.name().clone(), cell_to_json_value(batch.column(idx).as_ref(), &fmts[idx], f, r)?);
            }
            let obj_val = Value::Object(pk_obj);
            let cid = extract_canonical_id(&obj_val)
                .ok_or_else(|| ConnectorError::InvalidInput("invalid composite MongoDB `_id`".into()))?;
            let typed = canonical_id_to_json_value(&cid)?;
            (cid, typed)
        };

        if is_delete {
            ops.push(MongoBulkOp::DeleteOne { id: canonical_id });
            continue;
        }
        if is_raw {
            let doc_str = fmts[1].value(r).try_to_string().map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let mut map = match serde_json::from_str::<Value>(&doc_str) {
                Ok(Value::Object(m)) => m,
                _ => return Err(ConnectorError::Protocol("RawDocument `_doc` must be a JSON object".into())),
            };
            map.insert("_id".into(), id_val);
            ops.push(MongoBulkOp::ReplaceOne { id: canonical_id, doc: map });
            continue;
        }

        let mut fields = Map::new();
        let mut unset_fields = Vec::new();
        let mut row_partial = false;
        for (c_idx, f) in schema.fields().iter().enumerate() {
            if f.name() == "_id" || changed_cols_mask.is_some_and(|m| !m[c_idx]) {
                continue;
            }
            if is_partial && pk_indices.contains(&c_idx) {
                continue;
            }
            let col = batch.column(c_idx);
            if f.name() == OVERFLOW_JSON_COLUMN {
                if !col.is_null(r) {
                    let s = fmts[c_idx].value(r).try_to_string().map_err(|e| ConnectorError::Protocol(e.to_string()))?;
                    match serde_json::from_str::<Value>(&s) {
                        Ok(Value::Object(ov)) => {
                            for (k, v) in ov {
                                if k == "_id" {
                                    continue;
                                }
                                if k == OVERFLOW_PARTIAL_SENTINEL {
                                    row_partial = row_partial || v.as_bool().unwrap_or(true);
                                    continue;
                                }
                                if k == OVERFLOW_UNSET_SENTINEL {
                                    row_partial = true;
                                    if let Value::Array(arr) = v {
                                        for item in arr {
                                            if let Some(uk) = item.as_str() {
                                                if uk != "_id" {
                                                    unset_fields.push(uk.to_string());
                                                }
                                            }
                                        }
                                    }
                                    continue;
                                }
                                fields.insert(k, v);
                            }
                        }
                        _ => return Err(ConnectorError::Protocol("`_overflow_json` must be a JSON object".into())),
                    }
                }
                continue;
            }
            fields.insert(f.name().clone(), cell_to_json_value(col.as_ref(), &fmts[c_idx], f, r)?);
        }

        for uk in &unset_fields {
            fields.remove(uk);
        }
        let eff_partial = is_partial || row_partial || !unset_fields.is_empty();
        if eff_partial {
            for &pk_i in &pk_indices {
                fields.remove(schema.field(pk_i).name());
            }
            if !fields.is_empty() || !unset_fields.is_empty() {
                ops.push(MongoBulkOp::UpdateSet { id: canonical_id, set_fields: fields, unset_fields });
            }
        } else {
            fields.insert("_id".into(), id_val);
            ops.push(MongoBulkOp::ReplaceOne { id: canonical_id, doc: fields });
        }
    }
    Ok(ops)
}

/// Encoded BSON wire command document for a single [`MongoBulkOp`].
pub enum EncodedMongoWrite {
    Update(Vec<u8>),
    Delete(Vec<u8>),
    NoOp,
}

/// Encodes a [`MongoBulkOp`] into an ordered MongoDB `update`/`delete` BSON subdocument,
/// preserving exact Canonical Extended JSON v2 `_id` wire types and stripping `_id` from `$set`/`$unset`.
pub fn encode_mongo_bulk_op(op: &MongoBulkOp) -> Result<EncodedMongoWrite, ConnectorError> {
    match op {
        MongoBulkOp::ReplaceOne { id, doc } => {
            let typed_id = canonical_id_to_json_value(id)?;
            let mut clean_doc = doc.clone();
            clean_doc.insert("_id".into(), typed_id.clone());
            let q = serde_json::json!({ "_id": typed_id });
            let u = Value::Object(clean_doc);
            Ok(EncodedMongoWrite::Update(encode_bson_ordered_doc(&[
                ("q", BsonArg::Json(&q)),
                ("u", BsonArg::Json(&u)),
                ("upsert", BsonArg::Json(&Value::Bool(true))),
                ("multi", BsonArg::Json(&Value::Bool(false))),
            ])?))
        }
        MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
            let mut clean_set = Map::new();
            for (k, v) in set_fields { if k != "_id" { clean_set.insert(k.clone(), v.clone()); } }
            let mut clean_unset = Map::new();
            for k in unset_fields { if k != "_id" { clean_unset.insert(k.clone(), Value::String(String::new())); } }
            if clean_set.is_empty() && clean_unset.is_empty() {
                return Ok(EncodedMongoWrite::NoOp);
            }
            let typed_id = canonical_id_to_json_value(id)?;
            let mut u_map = Map::new();
            if !clean_set.is_empty() { u_map.insert("$set".into(), Value::Object(clean_set)); }
            if !clean_unset.is_empty() { u_map.insert("$unset".into(), Value::Object(clean_unset)); }
            let q = serde_json::json!({ "_id": typed_id });
            let u = Value::Object(u_map);
            Ok(EncodedMongoWrite::Update(encode_bson_ordered_doc(&[
                ("q", BsonArg::Json(&q)),
                ("u", BsonArg::Json(&u)),
                ("upsert", BsonArg::Json(&Value::Bool(true))),
                ("multi", BsonArg::Json(&Value::Bool(false))),
            ])?))
        }
        MongoBulkOp::DeleteOne { id } => {
            let q = serde_json::json!({ "_id": canonical_id_to_json_value(id)? });
            let lim = serde_json::json!(1);
            Ok(EncodedMongoWrite::Delete(encode_bson_ordered_doc(&[
                ("q", BsonArg::Json(&q)),
                ("limit", BsonArg::Json(&lim)),
            ])?))
        }
    }
}
