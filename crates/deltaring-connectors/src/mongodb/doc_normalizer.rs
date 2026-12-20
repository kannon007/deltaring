//! MongoDB Document Normalizer (`RawDocument` & `ControlledFlatten` with `_overflow_json` + 1-bit DLQ).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt64Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    cap_dynamic_document_columns, extract_logical_type, with_logical_type, ConnectorError,
    LogicalType, OVERFLOW_JSON_COLUMN,
};
use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder, DeltaBatch};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub use super::id_codec::{
    canonical_id_to_json_value, canonicalize_json_value, extract_canonical_id, EXT_ID_PREFIX,
};

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MongoSchemaMode {
    /// Single `_id: Utf8View` + `_doc: Utf8View` (`LogicalType::Json`).
    RawDocument,
    /// Controlled top-level key flattening up to `max_expanded_columns` (default `128`),
    /// always preserving `_overflow_json` for excess or polymorphic dynamic keys.
    ControlledFlatten { max_expanded_columns: usize },
}

impl Default for MongoSchemaMode {
    fn default() -> Self {
        Self::ControlledFlatten { max_expanded_columns: 128 }
    }
}

fn classify_json_value(v: &Value) -> Option<(DataType, Option<LogicalType>)> {
    match v {
        Value::Null => None,
        Value::Bool(_) => Some((DataType::Boolean, None)),
        Value::Number(n) => {
            if n.is_i64() {
                Some((DataType::Int64, None))
            } else if n.is_u64() {
                Some((DataType::UInt64, Some(LogicalType::UInt64)))
            } else {
                Some((DataType::Float64, None))
            }
        }
        Value::String(_) => Some((DataType::Utf8View, None)),
        Value::Object(m) if m.len() == 1 => {
            if m.contains_key("$oid") || m.contains_key("$date") {
                Some((DataType::Utf8View, None))
            } else if m.contains_key("$numberLong") || m.contains_key("$numberInt") {
                Some((DataType::Int64, None))
            } else if m.contains_key("$numberDouble") {
                Some((DataType::Float64, None))
            } else if m.contains_key("$numberDecimal") {
                Some((DataType::Utf8View, Some(LogicalType::DecimalVar)))
            } else {
                Some((DataType::Utf8View, Some(LogicalType::Json)))
            }
        }
        Value::Object(_) | Value::Array(_) => Some((DataType::Utf8View, Some(LogicalType::Json))),
    }
}

fn is_negative_json_int(v: &Value) -> bool {
    match v {
        Value::Number(n) => n.as_i64().is_some_and(|x| x < 0),
        Value::Object(o) => parse_ext_num_str(o, &["$numberLong", "$numberInt"]).is_some_and(|s| s.trim_start().starts_with('-')),
        _ => false,
    }
}

fn merge_inferred_type(
    prev: (DataType, Option<LogicalType>),
    next: (DataType, Option<LogicalType>),
    saw_negative: bool,
) -> Option<(DataType, Option<LogicalType>)> {
    if prev == next { return Some(prev); }
    match (&prev.0, &next.0) {
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64)
        | (DataType::UInt64, DataType::Float64) | (DataType::Float64, DataType::UInt64) => Some((DataType::Float64, None)),
        (DataType::Int64, DataType::UInt64) | (DataType::UInt64, DataType::Int64) => Some(if saw_negative {
            (DataType::Utf8View, Some(LogicalType::DecimalVar))
        } else {
            (DataType::UInt64, Some(LogicalType::UInt64))
        }),
        _ => None,
    }
}

/// Infers a bounded Arrow [`SchemaRef`] from sampled JSON documents under `mode`.
pub fn infer_mongo_arrow_schema(docs: &[String], mode: MongoSchemaMode) -> SchemaRef {
    if mode == MongoSchemaMode::RawDocument {
        return Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            with_logical_type(Field::new("_doc", DataType::Utf8View, false), LogicalType::Json),
        ]));
    }
    let MongoSchemaMode::ControlledFlatten { max_expanded_columns } = mode else { unreachable!() };
    enum KeyState { NullOnly, Typed((DataType, Option<LogicalType>)), Conflict }
    let mut inferred: BTreeMap<String, (usize, bool, KeyState)> = BTreeMap::new();
    for raw in docs {
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(raw) else { continue };
        for (k, v) in &map {
            if k == "_id" || k == OVERFLOW_JSON_COLUMN { continue; }
            let entry = inferred.entry(k.clone()).or_insert((0, false, KeyState::NullOnly));
            entry.0 += 1;
            entry.1 |= is_negative_json_int(v);
            if let Some(ty) = classify_json_value(v) {
                entry.2 = match &entry.2 {
                    KeyState::NullOnly => KeyState::Typed(ty),
                    KeyState::Typed(prev) => match merge_inferred_type(prev.clone(), ty, entry.1) {
                        Some(m) => KeyState::Typed(m),
                        None => KeyState::Conflict,
                    },
                    KeyState::Conflict => KeyState::Conflict,
                };
            }
        }
    }

    let mut ranked: Vec<(String, usize, KeyState)> =
        inferred.into_iter().map(|(k, (cnt, _, st))| (k, cnt, st)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let mut fields = Vec::with_capacity(ranked.len() + 2);
    fields.push(Field::new("_id", DataType::Utf8View, false));
    for (name, _cnt, st) in ranked {
        match st {
            KeyState::NullOnly => fields.push(Field::new(name, DataType::Utf8View, true)),
            KeyState::Typed((dt, lt_opt)) => {
                let f = Field::new(name, dt, true);
                fields.push(match lt_opt {
                    Some(lt) => with_logical_type(f, lt),
                    None => f,
                });
            }
            KeyState::Conflict => {}
        }
    }
    let capped_schema = cap_dynamic_document_columns(
        &fields[..1],
        &fields[1..],
        max_expanded_columns.max(1).saturating_add(1),
    )
    .0;
    if capped_schema.column_with_name(OVERFLOW_JSON_COLUMN).is_none() {
        let mut expanded: Vec<Field> = capped_schema.fields().iter().map(|f| (**f).clone()).collect();
        expanded.push(with_logical_type(
            Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true),
            LogicalType::Json,
        ));
        return Arc::new(Schema::new(expanded));
    }
    capped_schema
}

fn parse_ext_num_str<'a>(o: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    if o.len() != 1 {
        return None;
    }
    keys.iter().find_map(|&k| o.get(k).and_then(Value::as_str))
}

/// Decodes raw JSON documents into a [`DeltaBatch`] matching `schema`, isolating malformed
/// documents or invalid `_id` into 1-bit `dlq_mask`.
pub fn decode_mongo_docs_to_batch(
    schema: &SchemaRef,
    docs: &[String],
    z_weights: Option<Vec<i32>>,
    epoch_id: u64,
) -> Result<DeltaBatch, ConnectorError> {
    let n = docs.len();
    let is_raw = schema.fields().len() == 2 && schema.field(0).name() == "_id" && schema.field(1).name() == "_doc";
    let mut dlq = LazyDlqBuilder::new(n);

    if is_raw {
        let mut ids = Vec::with_capacity(n);
        let mut raw_col = Vec::with_capacity(n);
        for (r, raw) in docs.iter().enumerate() {
            match serde_json::from_str::<Value>(raw).ok().and_then(|v| v.get("_id").and_then(extract_canonical_id)) {
                Some(id) => {
                    ids.push(id);
                    raw_col.push(raw.as_str());
                }
                None => {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    ids.push(String::new());
                    raw_col.push("{}");
                }
            }
        }
        let rb = RecordBatch::try_new(
            Arc::clone(schema),
            vec![Arc::new(StringViewArray::from(ids)), Arc::new(StringViewArray::from(raw_col))],
        )
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let (mask, entries) = dlq.finish();
        let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, n as u32);
        let mut qb = DeltaBatch::try_new(env, rb, mask, z_weights.map(ScalarBuffer::from))
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        qb.dlq_entries = entries;
        return Ok(qb);
    }

    let known_cols: HashSet<&str> = schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|&c| c != "_id" && c != OVERFLOW_JSON_COLUMN)
        .collect();
    let has_overflow = schema.column_with_name(OVERFLOW_JSON_COLUMN).is_some();

    let mut parsed_maps: Vec<Option<(String, Map<String, Value>)>> = Vec::with_capacity(n);
    for (r, raw) in docs.iter().enumerate() {
        match serde_json::from_str::<Value>(raw) {
            Ok(Value::Object(map)) => match map.get("_id").and_then(extract_canonical_id) {
                Some(id) => parsed_maps.push(Some((id, map))),
                None => {
                    dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                    parsed_maps.push(None);
                }
            },
            _ => {
                dlq.mark_dirty(r, DlqErrorCode::ParseError);
                parsed_maps.push(None);
            }
        }
    }

    let mut overflow_per_row: Vec<Map<String, Value>> = vec![Map::new(); n];
    for (r, entry) in parsed_maps.iter().enumerate() {
        if let Some((_, map)) = entry {
            for (k, v) in map {
                if k == OVERFLOW_JSON_COLUMN {
                    if let Value::Object(ov_map) = v {
                        for (ok, ov) in ov_map {
                            overflow_per_row[r].insert(ok.clone(), ov.clone());
                        }
                    }
                } else if k != "_id" && !known_cols.contains(k.as_str()) {
                    if has_overflow {
                        overflow_per_row[r].insert(k.clone(), v.clone());
                    } else {
                        dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    }
                }
            }
        }
    }

    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let name = f.name().as_str();
        if name == "_id" {
            let vals: Vec<String> = parsed_maps.iter().map(|e| e.as_ref().map_or_else(String::new, |(id, _)| id.clone())).collect();
            cols.push(Arc::new(StringViewArray::from(vals)));
            continue;
        }
        if name == OVERFLOW_JSON_COLUMN {
            continue;
        }
        let is_dec_var = extract_logical_type(f) == Some(LogicalType::DecimalVar);
        let is_json = extract_logical_type(f) == Some(LogicalType::Json);
        match f.data_type() {
            DataType::Boolean => {
                let mut v = Vec::with_capacity(n);
                for (r, e) in parsed_maps.iter().enumerate() {
                    match e.as_ref().and_then(|(_, m)| m.get(name)) {
                        None | Some(Value::Null) => v.push(None),
                        Some(Value::Bool(b)) => v.push(Some(*b)),
                        Some(other) => {
                            if has_overflow { overflow_per_row[r].insert(name.into(), other.clone()); }
                            else { dlq.mark_dirty(r, DlqErrorCode::ParseError); }
                            v.push(None);
                        }
                    }
                }
                cols.push(Arc::new(BooleanArray::from(v)));
            }
            DataType::Int64 => {
                let mut v = Vec::with_capacity(n);
                for (r, e) in parsed_maps.iter().enumerate() {
                    let cell = e.as_ref().and_then(|(_, m)| m.get(name));
                    let parsed = match cell {
                        None | Some(Value::Null) => Ok(None),
                        Some(Value::Number(num)) if num.is_i64() => Ok(num.as_i64()),
                        Some(Value::Object(o)) => parse_ext_num_str(o, &["$numberLong", "$numberInt"])
                            .and_then(|s| s.parse::<i64>().ok())
                            .map(Some)
                            .ok_or(()),
                        Some(_) => Err(()),
                    };
                    match parsed {
                        Ok(opt) => v.push(opt),
                        Err(()) => {
                            if let (true, Some(other)) = (has_overflow, cell) { overflow_per_row[r].insert(name.into(), other.clone()); }
                            else { dlq.mark_dirty(r, DlqErrorCode::ParseError); }
                            v.push(None);
                        }
                    }
                }
                cols.push(Arc::new(Int64Array::from(v)));
            }
            DataType::UInt64 => {
                let mut v = Vec::with_capacity(n);
                for (r, e) in parsed_maps.iter().enumerate() {
                    let cell = e.as_ref().and_then(|(_, m)| m.get(name));
                    let parsed = match cell {
                        None | Some(Value::Null) => Ok(None),
                        Some(Value::Number(num)) if num.is_u64() => Ok(num.as_u64()),
                        Some(Value::Object(o)) => parse_ext_num_str(o, &["$numberLong", "$numberInt"])
                            .and_then(|s| s.parse::<u64>().ok())
                            .map(Some)
                            .ok_or(()),
                        Some(_) => Err(()),
                    };
                    match parsed {
                        Ok(opt) => v.push(opt),
                        Err(()) => {
                            if let (true, Some(other)) = (has_overflow, cell) { overflow_per_row[r].insert(name.into(), other.clone()); }
                            else { dlq.mark_dirty(r, DlqErrorCode::ParseError); }
                            v.push(None);
                        }
                    }
                }
                cols.push(Arc::new(UInt64Array::from(v)));
            }
            DataType::Float64 => {
                let mut v = Vec::with_capacity(n);
                for (r, e) in parsed_maps.iter().enumerate() {
                    let cell = e.as_ref().and_then(|(_, m)| m.get(name));
                    let parsed = match cell {
                        None | Some(Value::Null) => Ok(None),
                        Some(Value::Number(num)) => num.as_f64().filter(|x| x.is_finite()).map(Some).ok_or(()),
                        Some(Value::Object(o)) => parse_ext_num_str(o, &["$numberDouble", "$numberLong", "$numberInt"])
                            .and_then(|s| s.parse::<f64>().ok())
                            .filter(|x| x.is_finite())
                            .map(Some)
                            .ok_or(()),
                        Some(_) => Err(()),
                    };
                    match parsed {
                        Ok(opt) => v.push(opt),
                        Err(()) => {
                            if let (true, Some(other)) = (has_overflow, cell) { overflow_per_row[r].insert(name.into(), other.clone()); }
                            else { dlq.mark_dirty(r, DlqErrorCode::ParseError); }
                            v.push(None);
                        }
                    }
                }
                cols.push(Arc::new(Float64Array::from(v)));
            }
            _ => {
                let mut v: Vec<Option<String>> = Vec::with_capacity(n);
                for e in &parsed_maps {
                    match e.as_ref().and_then(|(_, m)| m.get(name)) {
                        None | Some(Value::Null) => v.push(None),
                        Some(Value::String(s)) => v.push(if is_json { serde_json::to_string(s).ok() } else { Some(s.clone()) }),
                        Some(Value::Number(num)) if is_dec_var => v.push(Some(num.to_string())),
                        Some(Value::Object(o))
                            if !is_json && o.len() == 1
                                && (o.contains_key("$oid") || o.contains_key("$date") || o.contains_key("$numberDecimal")
                                    || (is_dec_var && (o.contains_key("$numberLong") || o.contains_key("$numberInt")))) =>
                        {
                            let inner = o.values().next().and_then(Value::as_str).map(str::to_string);
                            v.push(inner.or_else(|| serde_json::to_string(o).ok()));
                        }
                        Some(other) => v.push(serde_json::to_string(other).ok()),
                    }
                }
                cols.push(Arc::new(StringViewArray::from(v)));
            }
        }
    }

    if let Some((ov_idx, _)) = schema.column_with_name(OVERFLOW_JSON_COLUMN) {
        let ov_vals: Vec<Option<String>> = overflow_per_row
            .into_iter()
            .map(|m| (!m.is_empty()).then(|| serde_json::to_string(&m).unwrap_or_default()))
            .collect();
        cols.insert(ov_idx, Arc::new(StringViewArray::from(ov_vals)));
    }
    let rb = RecordBatch::try_new(Arc::clone(schema), cols).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, n as u32);
    let mut qb = DeltaBatch::try_new(env, rb, mask, z_weights.map(ScalarBuffer::from))
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    qb.dlq_entries = entries;
    Ok(qb)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mongodb::bulk_write::batch_to_mongo_bulk_ops_multi;

    #[test]
    fn json_logical_column_preserves_oid_and_date_wrappers_as_valid_json() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            with_logical_type(Field::new("meta", DataType::Utf8View, true), LogicalType::Json),
        ]));
        let docs = vec![
            r#"{"_id":"1","meta":{"$oid":"507f1f77bcf86cd799439011"}}"#.to_string(),
            r#"{"_id":"2","meta":{"$date":"2026-01-01T00:00:00Z"}}"#.to_string(),
        ];
        let qb = decode_mongo_docs_to_batch(&schema, &docs, None, 1).unwrap();
        let meta = qb.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(meta.value(0), r#"{"$oid":"507f1f77bcf86cd799439011"}"#);
        assert_eq!(meta.value(1), r#"{"$date":"2026-01-01T00:00:00Z"}"#);
        // Must round-trip cleanly into bulkWrite without JSON parse errors!
        let ops = batch_to_mongo_bulk_ops_multi(&qb.payload, &["_id".into()], false, None).unwrap();
        assert_eq!(ops.len(), 2);
    }
}
