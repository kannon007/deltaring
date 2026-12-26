//! Arrow [`RecordBatch`] -> MongoDB `bulkWrite` Operation Encoder (`mongodb::bulk_write`).

use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_buffer::BooleanBuffer;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field};
use deltaring_connector::{extract_logical_type, ConnectorError, LogicalType, OVERFLOW_JSON_COLUMN};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

use super::doc_normalizer::{canonical_id_to_json_value, extract_canonical_id};
use super::ext_codec::is_mongo_oid_field;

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

fn float_to_extjson(v: f64) -> Value {
    if let Some(n) = Number::from_f64(v) {
        Value::Number(n)
    } else {
        let tag = if v.is_nan() { "NaN" } else if v.is_sign_positive() { "Infinity" } else { "-Infinity" };
        let mut m = Map::with_capacity(1);
        m.insert("$numberDouble".into(), Value::String(tag.into()));
        Value::Object(m)
    }
}

fn timestamp_ms_to_extjson(ms: i64) -> Value {
    let mut inner = Map::with_capacity(1);
    inner.insert("$numberLong".into(), Value::String(ms.to_string()));
    let mut outer = Map::with_capacity(1);
    outer.insert("$date".into(), Value::Object(inner));
    Value::Object(outer)
}

fn cell_to_json_value(
    col: &dyn Array,
    fmt: Option<&ArrayFormatter<'_>>,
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
        return Ok(float_to_extjson(f64::from(a.value(row))));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return Ok(float_to_extjson(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return Ok(timestamp_ms_to_extjson(a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampSecondArray>() {
        let ms = a.value(row).checked_mul(1_000)
            .ok_or_else(|| ConnectorError::Protocol("TimestampSecond overflow converting to millis".into()))?;
        return Ok(timestamp_ms_to_extjson(ms));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return Ok(timestamp_ms_to_extjson(a.value(row).div_euclid(1_000)));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return Ok(timestamp_ms_to_extjson(a.value(row).div_euclid(1_000_000)));
    }
    let s = fmt
        .ok_or_else(|| ConnectorError::Protocol(format!("missing formatter for column '{}'", field.name())))?
        .value(row)
        .try_to_string()
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    if extract_logical_type(field) == Some(LogicalType::Json) {
        return serde_json::from_str::<Value>(&s)
            .map_err(|e| ConnectorError::Protocol(format!("invalid JSON column '{}': {e}", field.name())));
    }
    if matches!(field.data_type(), DataType::Decimal128(_, _))
        || extract_logical_type(field) == Some(LogicalType::DecimalVar)
    {
        let mut m = Map::with_capacity(1);
        m.insert("$numberDecimal".into(), Value::String(s));
        return Ok(Value::Object(m));
    }
    if is_mongo_oid_field(field) {
        let mut m = Map::with_capacity(1);
        m.insert("$oid".into(), Value::String(s));
        return Ok(Value::Object(m));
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
    batch_to_mongo_bulk_ops_filtered(batch, pk_columns, is_delete, changed_cols_mask, None)
}

pub(crate) fn batch_to_mongo_bulk_ops_filtered(
    batch: &RecordBatch,
    pk_columns: &[String],
    is_delete: bool,
    changed_cols_mask: Option<&[bool]>,
    dlq_mask: Option<&BooleanBuffer>,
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
    let fmts: Vec<Option<ArrayFormatter<'_>>> = batch
        .columns()
        .iter()
        .map(|c| match c.data_type() {
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Timestamp(_, _) => Ok(None),
            _ => ArrayFormatter::try_new(c.as_ref(), &opts)
                .map(Some)
                .map_err(|e| ConnectorError::Protocol(e.to_string())),
        })
        .collect::<Result<_, _>>()?;

    let is_raw = native_id_pk && schema.fields().len() == 2 && schema.field(1).name() == "_doc";
    let is_partial = changed_cols_mask.is_some_and(|m| m.iter().any(|&b| !b));
    let mut ops = Vec::with_capacity(batch.num_rows());

    for r in 0..batch.num_rows() {
        if dlq_mask.is_some_and(|m| m.value(r)) {
            continue;
        }
        let (canonical_id, id_val) = if native_id_pk {
            let idx = pk_indices[0];
            if batch.column(idx).is_null(r) {
                return Err(ConnectorError::InvalidInput("MongoDB bulkWrite requires non-null `_id`".into()));
            }
            let raw_cell = cell_to_json_value(batch.column(idx).as_ref(), fmts[idx].as_ref(), schema.field(idx), r)?;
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
            let v = cell_to_json_value(batch.column(idx).as_ref(), fmts[idx].as_ref(), schema.field(idx), r)?;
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
                pk_obj.insert(f.name().clone(), cell_to_json_value(batch.column(idx).as_ref(), fmts[idx].as_ref(), f, r)?);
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
            let doc_omitted = changed_cols_mask.is_some_and(|m| !m[1]);
            if batch.column(1).is_null(r) {
                return Err(ConnectorError::Protocol(
                    "RawDocument `_doc` column cannot be NULL; partial updates must carry a $deltaring_partial envelope".into(),
                ));
            }
            let doc_str = fmts[1]
                .as_ref()
                .ok_or_else(|| ConnectorError::Protocol("RawDocument `_doc` column must be string".into()))?
                .value(r)
                .try_to_string()
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let mut map = match serde_json::from_str::<Value>(&doc_str) {
                Ok(Value::Object(m)) => m,
                _ => return Err(ConnectorError::Protocol("RawDocument `_doc` must be a JSON object".into())),
            };
            if map.get(OVERFLOW_PARTIAL_SENTINEL).and_then(Value::as_bool) == Some(true) {
                let mut set_fields = match map.remove("$set") {
                    Some(Value::Object(mut m)) => { m.remove("_id"); m }
                    None => Map::new(),
                    Some(_) => return Err(ConnectorError::Protocol("RawDocument $deltaring_partial `$set` must be a JSON object".into())),
                };
                let mut unset_fields = Vec::new();
                match map.remove("$unset") {
                    Some(Value::Array(arr)) => {
                        for item in arr {
                            let Some(uk) = item.as_str() else {
                                return Err(ConnectorError::Protocol("RawDocument $deltaring_partial `$unset` entries must be strings".into()));
                            };
                            if uk != "_id" { unset_fields.push(uk.to_string()); }
                        }
                    }
                    None => {}
                    Some(_) => return Err(ConnectorError::Protocol("RawDocument $deltaring_partial `$unset` must be a JSON array".into())),
                }
                for uk in &unset_fields { set_fields.remove(uk); }
                if !set_fields.is_empty() || !unset_fields.is_empty() {
                    ops.push(MongoBulkOp::UpdateSet { id: canonical_id, set_fields, unset_fields });
                }
                continue;
            }
            if doc_omitted {
                return Err(ConnectorError::Protocol(
                    "RawDocument partial update has changed_cols_mask[1]=false without valid $deltaring_partial envelope".into(),
                ));
            }
            map.insert("_id".into(), id_val);
            ops.push(MongoBulkOp::ReplaceOne { id: canonical_id, doc: map });
            continue;
        }

        let mut fields = Map::new();
        let mut unset_fields = Vec::new();
        let mut row_partial = false;
        let mut overflow_col_idx: Option<usize> = None;
        for (c_idx, f) in schema.fields().iter().enumerate() {
            if f.name() == "_id" || changed_cols_mask.is_some_and(|m| !m[c_idx]) {
                continue;
            }
            if is_partial && pk_indices.contains(&c_idx) {
                continue;
            }
            if f.name() == OVERFLOW_JSON_COLUMN {
                overflow_col_idx = Some(c_idx);
                continue;
            }
            let col = batch.column(c_idx);
            fields.insert(f.name().clone(), cell_to_json_value(col.as_ref(), fmts[c_idx].as_ref(), f, r)?);
        }

        if let Some(c_idx) = overflow_col_idx {
            let col = batch.column(c_idx);
            if !col.is_null(r) {
                let s = fmts[c_idx]
                    .as_ref()
                    .ok_or_else(|| ConnectorError::Protocol("`_overflow_json` column must be string".into()))?
                    .value(r)
                    .try_to_string()
                    .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringViewArray;
    use arrow_schema::{DataType, Schema};
    use std::sync::Arc;

    #[test]
    fn non_finite_floats_encode_cleanly_as_extjson_and_dlq_mask_skips_dirty_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec![Some("1"), Some("2"), None])),
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(f32::NEG_INFINITY), Some(1.0)])),
                Arc::new(Float64Array::from(vec![Some(f64::INFINITY), Some(2.5), Some(3.0)])),
            ],
        )
        .unwrap();
        // Row 2 has NULL _id but is masked in dlq_mask -> cleanly skipped; rows 0 & 1 emit ExtJSON $numberDouble!
        let mask = BooleanBuffer::from(vec![false, false, true]);
        let ops = batch_to_mongo_bulk_ops_filtered(&rb, &["_id".into()], false, None, Some(&mask)).unwrap();
        assert_eq!(ops.len(), 2);
        let MongoBulkOp::ReplaceOne { doc: d0, .. } = &ops[0] else { panic!("expected ReplaceOne") };
        assert_eq!(d0["f32"], serde_json::json!({"$numberDouble": "NaN"}));
        assert_eq!(d0["f64"], serde_json::json!({"$numberDouble": "Infinity"}));
        let MongoBulkOp::ReplaceOne { doc: d1, .. } = &ops[1] else { panic!("expected ReplaceOne") };
        assert_eq!(d1["f32"], serde_json::json!({"$numberDouble": "-Infinity"}));
        assert_eq!(d1["f64"], serde_json::json!(2.5));
    }

    #[test]
    fn encodes_timestamp_decimal128_decimal_var_and_oid_as_canonical_extjson() {
        use crate::mongodb::ext_codec::{with_mongo_ext_type, MONGO_EXT_OID};
        use arrow_array::Decimal128Array;
        use arrow_schema::TimeUnit;
        use deltaring_connector::with_logical_type;

        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), true),
            Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("dec128", DataType::Decimal128(10, 2), true),
            with_logical_type(Field::new("dec_var", DataType::Utf8View, true), LogicalType::DecimalVar),
            with_mongo_ext_type(Field::new("ref_oid", DataType::Utf8View, true), MONGO_EXT_OID),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["doc_1"])),
                Arc::new(TimestampMillisecondArray::from(vec![Some(1_700_000_000_123)]).with_timezone("UTC")),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(-500_000)])),
                Arc::new(Decimal128Array::from(vec![Some(-12345)]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("99999999999999999999.125")])),
                Arc::new(StringViewArray::from(vec![Some("65f0000000000000000000ab")])),
            ],
        )
        .unwrap();
        let ops = batch_to_mongo_bulk_ops_multi(&rb, &["_id".into()], false, None).unwrap();
        let MongoBulkOp::ReplaceOne { doc, .. } = &ops[0] else { panic!("expected ReplaceOne") };
        assert_eq!(doc["ts_ms"], serde_json::json!({"$date": {"$numberLong": "1700000000123"}}));
        assert_eq!(doc["ts_us"], serde_json::json!({"$date": {"$numberLong": "-500"}}));
        assert_eq!(doc["dec128"], serde_json::json!({"$numberDecimal": "-123.45"}));
        assert_eq!(doc["dec_var"], serde_json::json!({"$numberDecimal": "99999999999999999999.125"}));
        assert_eq!(doc["ref_oid"], serde_json::json!({"$oid": "65f0000000000000000000ab"}));
    }

    #[test]
    fn overflow_json_merges_after_evolved_columns_without_null_clobber_or_unset_leak() {
        use crate::mongodb::doc_normalizer::decode_mongo_docs_to_batch;
        use deltaring_connector::{apply_evolutions_to_schema, with_logical_type, ColumnEvolution};

        // Base ControlledFlatten schema: [_id, a, _overflow_json]
        let base = Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("a", DataType::Int64, true),
            with_logical_type(Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true), LogicalType::Json),
        ]);
        // Evolve by appending `b` (Int64) and `dec_col` (DecimalVar) AFTER `_overflow_json`!
        let evolved = apply_evolutions_to_schema(
            Some(&base),
            &[
                ColumnEvolution::AddColumn { field: Field::new("b", DataType::Int64, true) },
                ColumnEvolution::AddColumn {
                    field: with_logical_type(Field::new("dec_col", DataType::Utf8View, true), LogicalType::DecimalVar),
                },
            ],
        );
        assert_eq!(evolved.field(2).name(), OVERFLOW_JSON_COLUMN);
        assert_eq!(evolved.field(3).name(), "b");
        assert_eq!(evolved.field(4).name(), "dec_col");

        // Doc 1: polymorphic string value in `b` + non-decimal object in `dec_col` -> Arrow cols are NULL,
        // preserved inside `_overflow_json`. Round-trip through bulk_write MUST NOT wipe them to null!
        // Doc 2: `$deltaring_unset` targeting evolved column `b` MUST remove `b` from `set_fields` and emit it in `unset_fields`!
        let docs = vec![
            r#"{"_id":"d1","a":10,"b":"poly_str","dec_col":{"nested":true}}"#.to_string(),
            r#"{"_id":"d2","a":20,"_overflow_json":{"$deltaring_unset":["b"]}}"#.to_string(),
        ];
        let qb = decode_mongo_docs_to_batch(&evolved, &docs, None, 1).unwrap();
        assert_eq!(qb.dlq_count(), 0);
        assert!(qb.payload.column(3).is_null(0));
        assert!(qb.payload.column(4).is_null(0));

        let ops = batch_to_mongo_bulk_ops_multi(&qb.payload, &["_id".into()], false, None).unwrap();
        assert_eq!(ops.len(), 2);
        let MongoBulkOp::ReplaceOne { id: id1, doc: d1 } = &ops[0] else {
            panic!("expected ReplaceOne for d1, got {:?}", ops[0]);
        };
        assert_eq!(id1, "d1");
        assert_eq!(d1["a"], serde_json::json!(10));
        assert_eq!(d1["b"], serde_json::json!("poly_str"), "evolved col after _overflow_json must not clobber overflowed value");
        assert_eq!(d1["dec_col"], serde_json::json!({"nested": true}));

        let MongoBulkOp::UpdateSet { id: id2, set_fields, unset_fields } = &ops[1] else {
            panic!("expected UpdateSet for d2, got {:?}", ops[1]);
        };
        assert_eq!(id2, "d2");
        assert_eq!(set_fields["a"], serde_json::json!(20));
        assert!(!set_fields.contains_key("b"), "unset evolved col must be removed from set_fields");
        assert_eq!(unset_fields, &vec!["b".to_string()]);
    }
}
