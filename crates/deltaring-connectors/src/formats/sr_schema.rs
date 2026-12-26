//! Schema Registry Schema Compilation, Derivation & Batch Merging (`formats::sr_schema`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, SchemaRegistryType};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};
use serde_json::{json, Value};

use super::avro_wire::AvroWireCodec;
use super::proto_text::{
    compile_proto_text_to_descriptor, find_message_index, resolve_message_by_index,
};
use super::protobuf::ProtobufCodec;
use super::schema_registry::RegisteredSchema;
use super::sr_cache::{sanitize_schema_ident, unique_sanitized_ident};

pub(super) enum CompiledSchema {
    Avro(Arc<AvroWireCodec>),
    Protobuf {
        desc_bytes: Arc<Vec<u8>>,
        default_indexes: Vec<i32>,
        default_codec: Arc<ProtobufCodec>,
        by_indexes: RwLock<HashMap<Vec<i32>, Arc<ProtobufCodec>>>,
    },
    Json {
        schema: SchemaRef,
        is_cdc: bool,
    },
}

impl CompiledSchema {
    pub(super) fn arrow_schema(&self) -> SchemaRef {
        match self {
            Self::Avro(c) => c.arrow_schema(),
            Self::Protobuf { default_codec, .. } => default_codec.default_schema(),
            Self::Json { schema, .. } => Arc::clone(schema),
        }
    }

    pub(super) fn proto_codec_for(&self, indexes: &[i32]) -> Result<Arc<ProtobufCodec>, ConnectorError> {
        let Self::Protobuf { desc_bytes, default_indexes, default_codec, by_indexes } = self else {
            return Err(inv("expected compiled protobuf schema"));
        };
        if indexes == default_indexes.as_slice() {
            return Ok(Arc::clone(default_codec));
        }
        if let Some(c) = by_indexes.read().unwrap_or_else(|e| e.into_inner()).get(indexes) {
            return Ok(Arc::clone(c));
        }
        let msg_name = resolve_message_by_index(desc_bytes, indexes)?;
        let codec = Arc::new(ProtobufCodec::from_descriptor_set_bytes(desc_bytes, &msg_name)?);
        let mut g = by_indexes.write().unwrap_or_else(|e| e.into_inner());
        if g.len() >= 1_024 && !g.contains_key(indexes) {
            if let Some(evict) = g.keys().next().cloned() {
                g.remove(&evict);
            }
        }
        Ok(Arc::clone(g.entry(indexes.to_vec()).or_insert(codec)))
    }
}

pub(super) fn inv(m: impl Into<String>) -> ConnectorError {
    ConnectorError::InvalidInput(m.into())
}

pub(super) fn compile_registered(
    reg: &RegisteredSchema,
    cfg_ty: SchemaRegistryType,
    rec: Option<&str>,
) -> Result<Arc<CompiledSchema>, ConnectorError> {
    let ok = match cfg_ty {
        SchemaRegistryType::Auto => true,
        SchemaRegistryType::Avro => reg.schema_type == "AVRO",
        SchemaRegistryType::Protobuf => reg.schema_type == "PROTOBUF",
        SchemaRegistryType::JsonSchema => reg.schema_type == "JSON",
    };
    if !ok {
        return Err(inv(format!(
            "Schema Registry schemaType='{}' incompatible with {:?}",
            reg.schema_type, cfg_ty
        )));
    }
    match reg.schema_type.as_str() {
        "AVRO" => Ok(Arc::new(CompiledSchema::Avro(Arc::new(
            AvroWireCodec::from_schema_json(&reg.schema)?,
        )))),
        "PROTOBUF" => {
            let desc = Arc::new(compile_proto_text_to_descriptor(&reg.schema, "schema.proto")?);
            let (full, idxs) = match find_message_index(&desc, rec) {
                Ok(found) => found,
                Err(orig_err) => match rec {
                    Some(raw) => {
                        let (_, _, sanitized) = split_qualified_name(raw);
                        find_message_index(&desc, Some(&sanitized)).map_err(|_| orig_err)?
                    }
                    None => return Err(orig_err),
                },
            };
            let codec = Arc::new(ProtobufCodec::from_descriptor_set_bytes(&desc, &full)?);
            Ok(Arc::new(CompiledSchema::Protobuf {
                desc_bytes: desc,
                default_indexes: idxs,
                default_codec: codec,
                by_indexes: RwLock::new(HashMap::new()),
            }))
        }
        "JSON" => {
            let (schema, is_cdc) = parse_json_schema(&reg.schema)?;
            Ok(Arc::new(CompiledSchema::Json { schema, is_cdc }))
        }
        other => Err(inv(format!("unsupported Schema Registry schemaType '{other}'"))),
    }
}

fn parse_json_schema(raw: &str) -> Result<(SchemaRef, bool), ConnectorError> {
    let v: Value = serde_json::from_str(raw).map_err(|e| inv(format!("invalid JSON Schema: {e}")))?;
    let props = v
        .get("properties")
        .and_then(Value::as_object)
        .ok_or_else(|| inv("JSON Schema missing 'properties'"))?;
    let after_cdc = if props.contains_key("op") && props.contains_key("before") {
        props
            .get("after")
            .and_then(|a| a.get("properties").and_then(Value::as_object).map(|p| (p, a)))
    } else {
        None
    };
    let (is_cdc, tprops, req_src) = match after_cdc {
        Some((p, a)) => (true, p, a),
        None => (false, props, &v),
    };
    let req: HashSet<&str> = req_src
        .get("required")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let fields: Vec<Field> = tprops
        .iter()
        .map(|(name, prop)| {
            let (mut prim, mut nul) = ("string", false);
            match prop.get("type") {
                Some(Value::String(s)) => prim = s.as_str(),
                Some(Value::Array(arr)) => {
                    for t in arr.iter().filter_map(Value::as_str) {
                        if t == "null" {
                            nul = true;
                        } else {
                            prim = t;
                        }
                    }
                }
                _ => {}
            }
            let dt = match (prim, prop.get("format").and_then(Value::as_str).unwrap_or("")) {
                ("integer", _) => DataType::Int64,
                ("number", _) => DataType::Float64,
                ("boolean", _) => DataType::Boolean,
                ("string", "date") => DataType::Date32,
                ("string", "time") => DataType::Time64(TimeUnit::Microsecond),
                ("string", "date-time") => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
                _ => DataType::Utf8View,
            };
            Field::new(name, dt, nul || !req.contains(name.as_str()))
        })
        .collect();
    Ok((Arc::new(Schema::new(fields)), is_cdc))
}

/// Derives a `proto3` message definition from an Arrow [`SchemaRef`] for `auto_register` sinks.
/// When `msg_name` is dotted (`pkg.Message`), emits `package pkg;\nmessage Message { ... }`.
pub fn derive_proto_schema_from_arrow(schema: &SchemaRef, msg_name: &str) -> String {
    let mut s = String::from("syntax = \"proto3\";\n");
    let (ns_opt, short_name, _) = split_qualified_name(msg_name);
    if let Some(pkg) = ns_opt {
        s.push_str(&format!("package {pkg};\n"));
    }
    s.push_str(&format!("message {short_name} {{\n"));
    let mut used = HashSet::with_capacity(schema.fields().len());
    for (i, f) in schema.fields().iter().enumerate() {
        let pt = match f.data_type() {
            DataType::Boolean => "bool",
            DataType::Int32 | DataType::Int16 | DataType::Int8 => "int32",
            DataType::Int64 => "int64",
            DataType::UInt32 | DataType::UInt16 | DataType::UInt8 => "uint32",
            DataType::UInt64 => "uint64",
            DataType::Float32 => "float",
            DataType::Float64 => "double",
            DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "bytes",
            _ => "string",
        };
        let fname = unique_sanitized_ident(f.name(), "f_", &mut used);
        s.push_str(&format!("  {pt} {fname} = {};\n", i + 1));
    }
    s.push('}');
    s
}

/// Splits a possibly dotted qualified name (`com.acme.Order`) into `(Some("com.acme"), "Order", "com.acme.Order")`.
fn split_qualified_name(raw_name: &str) -> (Option<String>, String, String) {
    let trimmed = raw_name.trim().trim_matches('.');
    if let Some((raw_ns, raw_msg)) = trimmed.rsplit_once('.') {
        let ns_parts: Vec<String> = raw_ns
            .split('.')
            .filter(|s| !s.is_empty())
            .map(|s| sanitize_schema_ident(s, "ns_"))
            .collect();
        let msg = sanitize_schema_ident(raw_msg, "Rec_");
        if ns_parts.is_empty() {
            (None, msg.clone(), msg)
        } else {
            let ns = ns_parts.join(".");
            let full = format!("{ns}.{msg}");
            (Some(ns), msg, full)
        }
    } else {
        let msg = sanitize_schema_ident(trimmed, "Rec_");
        (None, msg.clone(), msg)
    }
}

pub(super) fn derive_sr_schema(
    schema: &SchemaRef,
    ty: SchemaRegistryType,
    raw_name: &str,
) -> Result<(&'static str, String, String), ConnectorError> {
    let (ns_opt, rec, full_name) = split_qualified_name(raw_name);
    match ty {
        SchemaRegistryType::Auto | SchemaRegistryType::Avro => {
            let mut used = HashSet::with_capacity(schema.fields().len());
            let fields: Vec<Value> = schema
                .fields()
                .iter()
                .map(|f| {
                    let base = match f.data_type() {
                        DataType::Boolean => json!("boolean"),
                        DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
                        DataType::Int64 => json!("long"),
                        DataType::Float32 => json!("float"),
                        DataType::Float64 => json!("double"),
                        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => json!("bytes"),
                        DataType::Date32 => json!({"type":"int","logicalType":"date"}),
                        DataType::Time64(TimeUnit::Microsecond) => json!({"type":"long","logicalType":"time-micros"}),
                        DataType::Timestamp(TimeUnit::Millisecond, _) => {
                            json!({"type":"long","logicalType":"timestamp-millis"})
                        }
                        DataType::Timestamp(TimeUnit::Microsecond, _) => {
                            json!({"type":"long","logicalType":"timestamp-micros"})
                        }
                        DataType::Decimal128(p, s) => {
                            json!({"type":"bytes","logicalType":"decimal","precision":p,"scale":s})
                        }
                        _ => json!("string"),
                    };
                    let fname = unique_sanitized_ident(f.name(), "f_", &mut used);
                    json!({"name": fname, "type": if f.is_nullable() { json!(["null", base]) } else { base }})
                })
                .collect();
            let mut obj = serde_json::Map::new();
            obj.insert("type".into(), json!("record"));
            if let Some(ref ns) = ns_opt {
                obj.insert("namespace".into(), json!(ns));
            }
            obj.insert("name".into(), json!(rec));
            obj.insert("fields".into(), json!(fields));
            Ok(("AVRO", Value::Object(obj).to_string(), full_name))
        }
        SchemaRegistryType::Protobuf => {
            let proto = derive_proto_schema_from_arrow(schema, &full_name);
            Ok(("PROTOBUF", proto, full_name))
        }
        SchemaRegistryType::JsonSchema => {
            let (mut props, mut req) = (serde_json::Map::new(), Vec::new());
            for f in schema.fields() {
                let prim = match f.data_type() {
                    DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64 => "integer",
                    DataType::Float32 | DataType::Float64 => "number",
                    DataType::Boolean => "boolean",
                    _ => "string",
                };
                let mut m = serde_json::Map::new();
                if f.is_nullable() {
                    m.insert("type".into(), json!([prim, "null"]));
                } else {
                    m.insert("type".into(), json!(prim));
                    req.push(f.name().clone());
                }
                if let DataType::Date32 = f.data_type() {
                    m.insert("format".into(), json!("date"));
                } else if let DataType::Time64(_) = f.data_type() {
                    m.insert("format".into(), json!("time"));
                } else if let DataType::Timestamp(_, _) = f.data_type() {
                    m.insert("format".into(), json!("date-time"));
                }
                props.insert(f.name().clone(), Value::Object(m));
            }
            Ok((
                "JSON",
                json!({"$schema":"http://json-schema.org/draft-07/schema#","title":full_name,"type":"object","properties":props,"required":req}).to_string(),
                full_name,
            ))
        }
    }
}

pub(super) fn merge_batches(
    schema: &SchemaRef,
    parts: Vec<ChangelogBatch>,
    pid: u32,
    tid: u32,
    eid: u64,
) -> Result<ChangelogBatch, ConnectorError> {
    let any_z = parts.iter().any(|p| p.batch.z_weights.is_some());
    let (mut rbs, mut total, mut max_ts, mut kinds, mut zs, mut dlq_pos) =
        (Vec::with_capacity(parts.len()), 0usize, 0i64, Vec::new(), Vec::new(), Vec::new());
    for cb in parts {
        max_ts = max_ts.max(cb.batch.envelope.watermark_ts);
        let n = cb.batch.num_rows();
        for r in 0..n {
            if !cb.batch.is_row_valid(r) {
                dlq_pos.push(total + r);
            }
            kinds.push(
                cb.row_kinds
                    .as_ref()
                    .and_then(|k| k.get(r).copied())
                    .unwrap_or(RowKind::Insert as u8),
            );
            if any_z {
                zs.push(cb.batch.z_weights.as_ref().and_then(|w| w.get(r).copied()).unwrap_or(1));
            }
        }
        total += n;
        rbs.push(cb.batch.payload);
    }
    let relax_fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
                DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
                other => other.clone(),
            };
            Arc::new(Field::new(f.name(), dt, true).with_metadata(f.metadata().clone()))
        })
        .collect();
    let relax = Arc::new(Schema::new_with_metadata(relax_fields, schema.metadata().clone()));
    let aligned: Vec<RecordBatch> = rbs
        .into_iter()
        .map(|rb| {
            let opts = RecordBatchOptions::new().with_row_count(Some(rb.num_rows()));
            RecordBatch::try_new_with_options(Arc::clone(&relax), rb.columns().to_vec(), &opts)
        })
        .collect::<Result<_, _>>()?;
    let merged = concat_batches(&relax, &aligned)?;
    let mut dlq = LazyDlqBuilder::new(total);
    for idx in dlq_pos {
        dlq.mark_dirty(idx, DlqErrorCode::ParseError);
    }
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pid, tid, 0, eid, max_ts, 1, total as u32);
    let mut db = DeltaBatch::try_new(env, merged, mask, any_z.then(|| ScalarBuffer::from(zs)))?;
    db.dlq_entries = entries;
    Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(kinds)))
}
