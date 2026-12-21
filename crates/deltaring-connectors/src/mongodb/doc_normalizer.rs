//! MongoDB Document Normalizer (`RawDocument` & `ControlledFlatten` with `_overflow_json` + 1-bit DLQ).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchOptions,
    StringViewArray, UInt64Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    cap_dynamic_document_columns, extract_logical_type, with_logical_type, ConnectorError,
    LogicalType, OVERFLOW_JSON_COLUMN,
};
use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder, DeltaBatch};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::ext_codec::{
    decode_string_or_ext_col, decode_timestamp_col, is_mongo_oid_field, is_valid_oid_hex,
    parse_ext_float64, parse_ext_num_str, parse_mongo_ext_date_millis, with_mongo_ext_type,
    MONGO_EXT_OID,
};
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

type InferredColType = (DataType, Option<LogicalType>, Option<&'static str>);

fn classify_json_value(v: &Value) -> Option<InferredColType> {
    match v {
        Value::Null => None,
        Value::Bool(_) => Some((DataType::Boolean, None, None)),
        Value::Number(n) => {
            if n.is_i64() {
                Some((DataType::Int64, None, None))
            } else if n.is_u64() {
                Some((DataType::UInt64, Some(LogicalType::UInt64), None))
            } else {
                Some((DataType::Float64, None, None))
            }
        }
        Value::String(_) => Some((DataType::Utf8View, None, None)),
        Value::Object(m) if m.len() == 1 => {
            if m.get("$oid").and_then(Value::as_str).is_some_and(is_valid_oid_hex) {
                Some((DataType::Utf8View, None, Some(MONGO_EXT_OID)))
            } else if m.get("$date").is_some_and(|dv| parse_mongo_ext_date_millis(dv).is_some()) {
                Some((DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), None, None))
            } else if m.contains_key("$numberLong") || m.contains_key("$numberInt") {
                Some((DataType::Int64, None, None))
            } else if m.contains_key("$numberDouble") {
                Some((DataType::Float64, None, None))
            } else if m.get("$numberDecimal").and_then(Value::as_str).is_some() {
                Some((DataType::Utf8View, Some(LogicalType::DecimalVar), None))
            } else {
                Some((DataType::Utf8View, Some(LogicalType::Json), None))
            }
        }
        Value::Object(_) | Value::Array(_) => Some((DataType::Utf8View, Some(LogicalType::Json), None)),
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
    prev: InferredColType,
    next: InferredColType,
    saw_negative: bool,
) -> Option<InferredColType> {
    if prev == next { return Some(prev); }
    match (&prev.0, &next.0) {
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64)
        | (DataType::UInt64, DataType::Float64) | (DataType::Float64, DataType::UInt64) => Some((DataType::Float64, None, None)),
        (DataType::Int64, DataType::UInt64) | (DataType::UInt64, DataType::Int64) => Some(if saw_negative {
            (DataType::Utf8View, Some(LogicalType::DecimalVar), None)
        } else {
            (DataType::UInt64, Some(LogicalType::UInt64), None)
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
    enum KeyState { NullOnly, Typed(InferredColType), Conflict }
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
            KeyState::Typed((dt, lt_opt, ext_opt)) => {
                let mut f = Field::new(name, dt, true);
                if let Some(lt) = lt_opt { f = with_logical_type(f, lt); }
                if let Some(ext) = ext_opt { f = with_mongo_ext_type(f, ext); }
                fields.push(f);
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
        let is_oid = is_mongo_oid_field(f);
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
                        Some(Value::Object(o)) => parse_ext_float64(o).map(Some).ok_or(()),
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
            DataType::Timestamp(unit, tz) => {
                cols.push(decode_timestamp_col(
                    &parsed_maps, name, unit, tz, has_overflow, &mut overflow_per_row, &mut dlq,
                ));
            }
            _ => {
                cols.push(decode_string_or_ext_col(
                    &parsed_maps, name, is_json, is_dec_var, is_oid, has_overflow,
                    &mut overflow_per_row, &mut dlq,
                ));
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
    let out_fields: Vec<Arc<Field>> = schema.fields().iter().zip(&cols).map(|(f, col)| {
        if f.is_nullable() || col.null_count() == 0 {
            Arc::clone(f)
        } else {
            Arc::new(Field::new(f.name(), col.data_type().clone(), true).with_metadata(f.metadata().clone()))
        }
    }).collect();
    let out_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let rb = RecordBatch::try_new_with_options(out_schema, cols, &RecordBatchOptions::new().with_row_count(Some(n)))
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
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

    #[test]
    fn non_finite_number_double_decodes_without_null_or_dlq_and_roundtrips() {
        use crate::mongodb::bulk_write::MongoBulkOp;
        use arrow_array::Array;

        let docs = vec![
            r#"{"_id":"1","score":{"$numberDouble":"NaN"}}"#.to_string(),
            r#"{"_id":"2","score":{"$numberDouble":"Infinity"}}"#.to_string(),
            r#"{"_id":"3","score":{"$numberDouble":"-Infinity"}}"#.to_string(),
            r#"{"_id":"4","score":{"$numberDouble":"12.5"}}"#.to_string(),
        ];
        // With _overflow_json (ControlledFlatten)
        let schema_ov = infer_mongo_arrow_schema(&docs, MongoSchemaMode::default());
        assert_eq!(schema_ov.field_with_name("score").unwrap().data_type(), &DataType::Float64);
        let qb_ov = decode_mongo_docs_to_batch(&schema_ov, &docs, None, 1).unwrap();
        assert_eq!(qb_ov.dlq_count(), 0);
        let arr = qb_ov.payload.column_by_name("score").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert!(!arr.is_null(0) && arr.value(0).is_nan());
        assert!(!arr.is_null(1) && arr.value(1).is_infinite() && arr.value(1).is_sign_positive());
        assert!(!arr.is_null(2) && arr.value(2).is_infinite() && arr.value(2).is_sign_negative());
        assert_eq!(arr.value(3), 12.5);
        let ov = qb_ov.payload.column_by_name(OVERFLOW_JSON_COLUMN).unwrap();
        assert_eq!(ov.null_count(), 4, "valid non-finite $numberDouble must NOT spill into _overflow_json");

        // Without _overflow_json (strict schema) -> still 0 DLQ!
        let strict_schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("score", DataType::Float64, true),
        ]));
        let qb_strict = decode_mongo_docs_to_batch(&strict_schema, &docs, None, 1).unwrap();
        assert_eq!(qb_strict.dlq_count(), 0);
        let ops = batch_to_mongo_bulk_ops_multi(&qb_strict.payload, &["_id".into()], false, None).unwrap();
        let MongoBulkOp::ReplaceOne { doc: d0, .. } = &ops[0] else { panic!("expected ReplaceOne") };
        let MongoBulkOp::ReplaceOne { doc: d1, .. } = &ops[1] else { panic!("expected ReplaceOne") };
        let MongoBulkOp::ReplaceOne { doc: d2, .. } = &ops[2] else { panic!("expected ReplaceOne") };
        assert_eq!(d0["score"], serde_json::json!({"$numberDouble": "NaN"}));
        assert_eq!(d1["score"], serde_json::json!({"$numberDouble": "Infinity"}));
        assert_eq!(d2["score"], serde_json::json!({"$numberDouble": "-Infinity"}));
    }

    #[test]
    fn controlled_flatten_preserves_date_decimal_and_oid_roundtrip() {
        use crate::mongodb::bulk_write::MongoBulkOp;
        use arrow_array::TimestampMillisecondArray;

        let docs = vec![
            r#"{"_id":{"$oid":"65f000000000000000000001"},"created":{"$date":{"$numberLong":"1700000000123"}},"price":{"$numberDecimal":"12345678901234567890.50"},"owner":{"$oid":"507f1f77bcf86cd799439011"},"label":"ok"}"#.to_string(),
            r#"{"_id":{"$oid":"65f000000000000000000002"},"created":{"$date":"1969-12-31T23:59:59.500Z"},"price":{"$numberDecimal":"-0.000125"},"owner":{"$oid":"507f1f77bcf86cd799439022"},"label":"pre_epoch"}"#.to_string(),
        ];
        let schema = infer_mongo_arrow_schema(&docs, MongoSchemaMode::default());
        assert_eq!(
            schema.field_with_name("created").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC")))
        );
        assert_eq!(
            extract_logical_type(schema.field_with_name("price").unwrap()),
            Some(LogicalType::DecimalVar)
        );
        assert!(is_mongo_oid_field(schema.field_with_name("owner").unwrap()));
        assert!(!is_mongo_oid_field(schema.field_with_name("label").unwrap()));

        let qb = decode_mongo_docs_to_batch(&schema, &docs, None, 1).unwrap();
        assert_eq!(qb.dlq_count(), 0);
        let ts_col = qb.payload.column_by_name("created").unwrap().as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        assert_eq!(ts_col.value(0), 1_700_000_000_123);
        assert_eq!(ts_col.value(1), -500);

        let ops = batch_to_mongo_bulk_ops_multi(&qb.payload, &["_id".into()], false, None).unwrap();
        let MongoBulkOp::ReplaceOne { doc: d0, .. } = &ops[0] else { panic!("expected ReplaceOne") };
        let MongoBulkOp::ReplaceOne { doc: d1, .. } = &ops[1] else { panic!("expected ReplaceOne") };
        assert_eq!(d0["created"], serde_json::json!({"$date": {"$numberLong": "1700000000123"}}));
        assert_eq!(d0["price"], serde_json::json!({"$numberDecimal": "12345678901234567890.50"}));
        assert_eq!(d0["owner"], serde_json::json!({"$oid": "507f1f77bcf86cd799439011"}));
        assert_eq!(d0["label"], serde_json::json!("ok"));
        assert_eq!(d1["created"], serde_json::json!({"$date": {"$numberLong": "-500"}}));
        assert_eq!(d1["price"], serde_json::json!({"$numberDecimal": "-0.000125"}));
        assert_eq!(d1["owner"], serde_json::json!({"$oid": "507f1f77bcf86cd799439022"}));

        // Polymorphic $oid vs plain String must conflict into _overflow_json instead of corrupting either!
        let poly_docs = vec![
            r#"{"_id":"1","ref":{"$oid":"507f1f77bcf86cd799439011"}}"#.to_string(),
            r#"{"_id":"2","ref":"plain_text"}"#.to_string(),
        ];
        let poly_s = infer_mongo_arrow_schema(&poly_docs, MongoSchemaMode::default());
        assert!(poly_s.column_with_name("ref").is_none(), "$oid vs plain String must route to _overflow_json");
    }

    #[test]
    fn decimal_var_routes_plain_strings_and_non_string_wrappers_to_overflow_or_dlq() {
        use crate::mongodb::bulk_write::MongoBulkOp;
        use arrow_array::Array;

        // Sampled schema infers `price` as LogicalType::DecimalVar
        let sample = vec![r#"{"_id":"1","price":{"$numberDecimal":"19.99"}}"#.to_string()];
        let schema_ov = infer_mongo_arrow_schema(&sample, MongoSchemaMode::default());
        assert_eq!(
            extract_logical_type(schema_ov.field_with_name("price").unwrap()),
            Some(LogicalType::DecimalVar)
        );

        let docs = vec![
            r#"{"_id":"1","price":{"$numberDecimal":"19.99"}}"#.to_string(),
            r#"{"_id":"2","price":42}"#.to_string(),
            r#"{"_id":"3","price":"TBD"}"#.to_string(),
            r#"{"_id":"4","price":"12.50"}"#.to_string(),
            r#"{"_id":"5","price":{"$numberDecimal":123}}"#.to_string(),
            r#"{"_id":"6","price":{"$numberLong":99}}"#.to_string(),
        ];

        // 1) ControlledFlatten (with _overflow_json): invalid/plain-string values route to _overflow_json, 0 DLQ
        let qb_ov = decode_mongo_docs_to_batch(&schema_ov, &docs, None, 1).unwrap();
        assert_eq!(qb_ov.dlq_count(), 0);
        let price = qb_ov.payload.column_by_name("price").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let ov = qb_ov.payload.column_by_name(OVERFLOW_JSON_COLUMN).unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(price.value(0), "19.99");
        assert_eq!(price.value(1), "42");
        assert!(ov.is_null(0) && ov.is_null(1));
        for r in 2..6 {
            assert!(price.is_null(r), "row {r} must be NULL in DecimalVar column");
            assert!(!ov.is_null(r), "row {r} must spill into _overflow_json");
        }
        assert_eq!(serde_json::from_str::<Value>(ov.value(2)).unwrap(), serde_json::json!({"price": "TBD"}));
        assert_eq!(serde_json::from_str::<Value>(ov.value(3)).unwrap(), serde_json::json!({"price": "12.50"}));
        assert_eq!(serde_json::from_str::<Value>(ov.value(4)).unwrap(), serde_json::json!({"price": {"$numberDecimal": 123}}));
        assert_eq!(serde_json::from_str::<Value>(ov.value(5)).unwrap(), serde_json::json!({"price": {"$numberLong": 99}}));

        // Sink bulk_write roundtrip preserves exact BSON types without emitting {"$numberDecimal": "TBD"}!
        let ops = batch_to_mongo_bulk_ops_multi(&qb_ov.payload, &["_id".into()], false, None).unwrap();
        let MongoBulkOp::ReplaceOne { doc: d0, .. } = &ops[0] else { panic!("ReplaceOne") };
        let MongoBulkOp::ReplaceOne { doc: d2, .. } = &ops[2] else { panic!("ReplaceOne") };
        let MongoBulkOp::ReplaceOne { doc: d3, .. } = &ops[3] else { panic!("ReplaceOne") };
        assert_eq!(d0["price"], serde_json::json!({"$numberDecimal": "19.99"}));
        assert_eq!(d2["price"], serde_json::json!("TBD"));
        assert_eq!(d3["price"], serde_json::json!("12.50"));

        // 2) Strict schema (NO _overflow_json): rows 2..6 isolate cleanly into 1-bit dlq_mask!
        let strict = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            with_logical_type(Field::new("price", DataType::Utf8View, true), LogicalType::DecimalVar),
        ]));
        let qb_strict = decode_mongo_docs_to_batch(&strict, &docs, None, 1).unwrap();
        assert_eq!(qb_strict.dlq_count(), 4);
        assert!(qb_strict.is_row_valid(0) && qb_strict.is_row_valid(1));
        assert!(!qb_strict.is_row_valid(2) && !qb_strict.is_row_valid(3));
        assert!(!qb_strict.is_row_valid(4) && !qb_strict.is_row_valid(5));
    }

    #[test]
    fn multibyte_utf8_timestamp_tz_does_not_panic_and_isolates_via_dlq_mask() {
        use arrow_array::TimestampMillisecondArray;

        let docs = vec![
            "{\"_id\":\"1\",\"ts\":\"2026-01-01T00:00:00+a\u{00e9}a\"}".to_string(),
            "{\"_id\":\"2\",\"ts\":{\"$date\":\"2026-01-01T00:00:00+\u{00e9}:00\"}}".to_string(),
            "{\"_id\":\"3\",\"ts\":\"2026-01-01T00:00:00Z\"}".to_string(),
        ];
        // Schema inference must not panic on multi-byte UTF-8 $date strings
        let _inferred = infer_mongo_arrow_schema(&docs, MongoSchemaMode::default());

        // Strict timestamp schema (no _overflow_json): dirty rows MUST isolate via 1-bit dlq_mask
        let strict = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), true),
        ]));
        let qb = decode_mongo_docs_to_batch(&strict, &docs, None, 1).unwrap();
        assert_eq!(qb.num_rows(), 3);
        assert_eq!(qb.dlq_count(), 2, "multi-byte UTF-8 tz rows must route to 1-bit dlq_mask");
        assert!(!qb.is_row_valid(0) && !qb.is_row_valid(1) && qb.is_row_valid(2));
        let ts = qb.payload.column_by_name("ts").unwrap().as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        assert_eq!(ts.value(2), 1_767_225_600_000);
    }
}
