//! Confluent 5-Byte Wire-Header Schema Registry Codec (`formats::sr_codec`).
//!
//! Parses and writes Confluent/Redpanda/Karapace 5-byte wire headers `[0x00, id_be[0..4]]`
//! directly on `&[u8]` slices, auto-dispatches `AVRO`, `PROTOBUF`, or `JSON` (`JsonlCodec` /
//! `CdcJsonCodec`) from cached `RegisteredSchema` metadata (zero HTTP on hot path), and isolates
//! malformed headers, unknown `schema_id` (`404`), truncated varints, or field overflows via
//! 1-bit `dlq_mask` without failing the batch.

use std::{collections::{HashMap, HashSet}, sync::{Arc, RwLock}};
use arrow_array::RecordBatch;
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, SchemaRegistryConfig, SchemaRegistryType};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};
use serde_json::{json, Value};
use super::avro_wire::AvroWireCodec;
use super::columnar::RowBatchBuilder;
use super::jsonl::{CdcJsonCodec, JsonlCodec};
use super::proto_text::{compile_proto_text_to_descriptor, decode_message_indexes, derive_proto_schema_from_arrow, encode_message_indexes, find_message_index, resolve_message_by_index};
use super::protobuf::ProtobufCodec;
use super::schema_registry::{RegisteredSchema, SchemaRegistryClient};
use super::{EncodedMessage, StreamFormatCodec};
pub const CONFLUENT_MAGIC_BYTE: u8 = 0x00;
pub const CONFLUENT_HEADER_LEN: usize = 5;

/// Parses a Confluent 5-byte wire header `[0x00, id_be[0..4]]` directly from a slice.
pub fn parse_wire_header(raw: &[u8]) -> Result<(u32, &[u8]), ConnectorError> {
    if raw.len() < CONFLUENT_HEADER_LEN || raw[0] != CONFLUENT_MAGIC_BYTE {
        return Err(inv("invalid Confluent 5-byte wire header (magic != 0x00 or len < 5)"));
    }
    Ok((u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]), &raw[CONFLUENT_HEADER_LEN..]))
}

/// Appends a Confluent 5-byte wire header `[0x00, id_be[0..4]]` into `out`.
pub fn write_wire_header(out: &mut Vec<u8>, schema_id: u32) {
    out.push(CONFLUENT_MAGIC_BYTE);
    out.extend_from_slice(&schema_id.to_be_bytes());
}

enum CompiledSchema {
    Avro(Arc<AvroWireCodec>),
    Protobuf {
        desc_bytes: Arc<Vec<u8>>, default_indexes: Vec<i32>, default_codec: Arc<ProtobufCodec>,
        by_indexes: RwLock<HashMap<Vec<i32>, Arc<ProtobufCodec>>>,
    },
    Json { schema: SchemaRef, is_cdc: bool },
}

impl CompiledSchema {
    fn arrow_schema(&self) -> SchemaRef {
        match self {
            Self::Avro(c) => c.arrow_schema(),
            Self::Protobuf { default_codec, .. } => default_codec.default_schema(),
            Self::Json { schema, .. } => Arc::clone(schema),
        }
    }

    fn proto_codec_for(&self, indexes: &[i32]) -> Result<Arc<ProtobufCodec>, ConnectorError> {
        let Self::Protobuf { desc_bytes, default_indexes, default_codec, by_indexes } = self else {
            return Err(inv("expected compiled protobuf schema"));
        };
        if indexes == default_indexes.as_slice() { return Ok(Arc::clone(default_codec)); }
        if let Some(c) = by_indexes.read().unwrap_or_else(|e| e.into_inner()).get(indexes) { return Ok(Arc::clone(c)); }
        let msg_name = resolve_message_by_index(desc_bytes, indexes)?;
        let codec = Arc::new(ProtobufCodec::from_descriptor_set_bytes(desc_bytes, &msg_name)?);
        let mut g = by_indexes.write().unwrap_or_else(|e| e.into_inner());
        Ok(Arc::clone(g.entry(indexes.to_vec()).or_insert(codec)))
    }
}

struct SinkBinding { schema_id: u32, compiled: Arc<CompiledSchema> }
/// Unified Confluent/Redpanda/Karapace 5-byte wire-framing codec (`AVRO`/`PROTOBUF`/`JSON`).
pub struct SchemaRegistryCodec {
    client: SchemaRegistryClient, subject: String, configured_type: SchemaRegistryType,
    auto_register: bool, record_name: Option<String>,
    compiled_by_id: RwLock<HashMap<u32, Arc<CompiledSchema>>>,
    sink_state: RwLock<Option<SinkBinding>>, resolved_schema: SchemaRef,
}

impl SchemaRegistryCodec {
    pub fn from_config(
        sr: &SchemaRegistryConfig, schema_type: SchemaRegistryType, subject: &str, explicit_schema: Option<SchemaRef>,
    ) -> Result<(Self, SchemaRef), ConnectorError> {
        let client = SchemaRegistryClient::from_config(sr)?;
        Self::from_client(client, schema_type, subject, sr.auto_register, sr.record_name.clone(), explicit_schema)
    }

    pub fn from_client(
        client: SchemaRegistryClient, schema_type: SchemaRegistryType, subject: &str,
        auto_register: bool, record_name: Option<String>, explicit_schema: Option<SchemaRef>,
    ) -> Result<(Self, SchemaRef), ConnectorError> {
        let mut compiled_map = HashMap::new();
        let (sink_binding, derived_schema) = match client.get_latest_opt(subject)? {
            Some(reg) => {
                let comp = compile_registered(&reg, schema_type, record_name.as_deref())?;
                let sch = comp.arrow_schema();
                compiled_map.insert(reg.id, Arc::clone(&comp));
                (Some(SinkBinding { schema_id: reg.id, compiled: comp }), Some(sch))
            }
            None if auto_register => match explicit_schema {
                Some(ref exp) => {
                    let (sr_ty, text) = derive_sr_schema(exp, schema_type, record_name.as_deref().unwrap_or(subject))?;
                    let id = client.register_schema(subject, sr_ty, &text)?;
                    let reg = RegisteredSchema { id, schema_type: sr_ty.into(), schema: text };
                    let comp = compile_registered(&reg, schema_type, record_name.as_deref())?;
                    compiled_map.insert(id, Arc::clone(&comp));
                    (Some(SinkBinding { schema_id: id, compiled: comp }), Some(Arc::clone(exp)))
                }
                None => (None, None),
            },
            None if explicit_schema.is_some() => (None, None),
            None => return Err(inv(format!("Schema Registry subject '{subject}' not found (HTTP 404) and auto_register=false"))),
        };
        let resolved_schema = explicit_schema.or(derived_schema).unwrap_or_else(|| Arc::new(Schema::empty()));
        let codec = Self {
            client, subject: subject.to_string(), configured_type: schema_type, auto_register, record_name,
            compiled_by_id: RwLock::new(compiled_map), sink_state: RwLock::new(sink_binding),
            resolved_schema: Arc::clone(&resolved_schema),
        };
        Ok((codec, resolved_schema))
    }

    pub fn client(&self) -> &SchemaRegistryClient { &self.client }
    pub fn subject(&self) -> &str { &self.subject }
    pub fn cached_sink_schema_id(&self) -> Option<u32> {
        self.sink_state.read().unwrap_or_else(|e| e.into_inner()).as_ref().map(|b| b.schema_id)
    }

    fn resolve_compiled(&self, id: u32) -> Result<Arc<CompiledSchema>, ConnectorError> {
        if let Some(c) = self.compiled_by_id.read().unwrap_or_else(|e| e.into_inner()).get(&id) { return Ok(Arc::clone(c)); }
        let reg = self.client.get_by_id(id)?;
        let comp = compile_registered(&reg, self.configured_type, self.record_name.as_deref())?;
        let mut g = self.compiled_by_id.write().unwrap_or_else(|e| e.into_inner());
        Ok(Arc::clone(g.entry(id).or_insert(comp)))
    }

    fn resolve_sink_binding(&self, batch_schema: &SchemaRef) -> Result<(u32, Arc<CompiledSchema>), ConnectorError> {
        if let Some(ref b) = *self.sink_state.read().unwrap_or_else(|e| e.into_inner()) { return Ok((b.schema_id, Arc::clone(&b.compiled))); }
        let mut g = self.sink_state.write().unwrap_or_else(|e| e.into_inner());
        if let Some(ref b) = *g { return Ok((b.schema_id, Arc::clone(&b.compiled))); }
        let reg = if self.auto_register {
            match self.client.get_latest_opt(&self.subject)? {
                Some(ex) => (*ex).clone(),
                None => {
                    let (sr_ty, text) = derive_sr_schema(batch_schema, self.configured_type, self.record_name.as_deref().unwrap_or(&self.subject))?;
                    let id = self.client.register_schema(&self.subject, sr_ty, &text)?;
                    RegisteredSchema { id, schema_type: sr_ty.into(), schema: text }
                }
            }
        } else { (*self.client.get_latest(&self.subject)?).clone() };
        let comp = compile_registered(&reg, self.configured_type, self.record_name.as_deref())?;
        self.compiled_by_id.write().unwrap_or_else(|e| e.into_inner()).entry(reg.id).or_insert_with(|| Arc::clone(&comp));
        *g = Some(SinkBinding { schema_id: reg.id, compiled: Arc::clone(&comp) });
        Ok((reg.id, comp))
    }
}

enum RowPlan<'a> { Avro(u32, Arc<AvroWireCodec>, &'a [u8], i64), Proto(Arc<ProtobufCodec>, &'a [u8], i64), Json(bool, &'a [u8], i64), Dlq(i64) }

impl StreamFormatCodec for SchemaRegistryCodec {
    fn name(&self) -> &'static str { "schema_registry" }

    fn decode_batch(&self, records: &[(&[u8], i64)], target_schema: &SchemaRef, pid: u32, tid: u32, eid: u64) -> Result<ChangelogBatch, ConnectorError> {
        let (mut plans, mut inferred) = (Vec::with_capacity(records.len()), None);
        let (mut has_avro, mut has_proto, mut has_json, mut multi_proto, mut multi_json) = (false, false, false, false, false);
        let (mut uniq_proto, mut uniq_cdc): (Option<Arc<ProtobufCodec>>, Option<bool>) = (None, None);
        for &(raw, ts) in records {
            let Ok((id, payload)) = parse_wire_header(raw) else { plans.push(RowPlan::Dlq(ts)); continue; };
            let Ok(comp) = self.resolve_compiled(id) else { plans.push(RowPlan::Dlq(ts)); continue; };
            if inferred.is_none() { inferred = Some(comp.arrow_schema()); }
            match comp.as_ref() {
                CompiledSchema::Avro(avro) => { has_avro = true; plans.push(RowPlan::Avro(id, Arc::clone(avro), payload, ts)); }
                CompiledSchema::Protobuf { .. } => {
                    let Ok((idxs, used)) = decode_message_indexes(payload) else { plans.push(RowPlan::Dlq(ts)); continue; };
                    let Ok(pc) = comp.proto_codec_for(&idxs) else { plans.push(RowPlan::Dlq(ts)); continue; };
                    has_proto = true;
                    if let Some(ref p) = uniq_proto { if !Arc::ptr_eq(p, &pc) { multi_proto = true; } } else { uniq_proto = Some(Arc::clone(&pc)); }
                    plans.push(RowPlan::Proto(pc, &payload[used..], ts));
                }
                CompiledSchema::Json { is_cdc, .. } => {
                    if payload.is_empty() { plans.push(RowPlan::Dlq(ts)); continue; }
                    has_json = true;
                    if let Some(c) = uniq_cdc { if c != *is_cdc { multi_json = true; } } else { uniq_cdc = Some(*is_cdc); }
                    plans.push(RowPlan::Json(*is_cdc, payload, ts));
                }
            }
        }
        let eff = if !target_schema.fields().is_empty() { Arc::clone(target_schema) }
            else if !self.resolved_schema.fields().is_empty() { Arc::clone(&self.resolved_schema) }
            else { inferred.unwrap_or_else(|| Arc::new(Schema::empty())) };
        if !has_proto && !has_json {
            let (mut b, mut kinds, mut sc, mut max_ts) = (RowBatchBuilder::new(&eff, plans.len())?, Vec::with_capacity(plans.len()), Vec::with_capacity(128), 0i64);
            let mut last: Option<(u32, Vec<Option<usize>>)> = None;
            for p in plans {
                match p {
                    RowPlan::Avro(id, avro, pl, ts) => {
                        max_ts = max_ts.max(ts);
                        if last.as_ref().is_none_or(|(lid, _)| *lid != id) { last = Some((id, avro.map_avro_to_target(&eff))); }
                        avro.decode_one_into(pl, &last.as_ref().unwrap().1, &mut b, &mut sc);
                    }
                    RowPlan::Dlq(ts) => { max_ts = max_ts.max(ts); b.push_null_row(Some(DlqErrorCode::ParseError)); }
                    _ => unreachable!(),
                }
                kinds.push(RowKind::Insert as u8);
            }
            return b.finish(pid, tid, eid, max_ts, None, Some(kinds));
        }
        if let Some(proto_codec) = uniq_proto.filter(|_| has_proto && !has_avro && !has_json && !multi_proto) {
            let slices: Vec<(&[u8], i64)> = plans.iter().map(|p| match p {
                RowPlan::Proto(_, pl, ts) => (*pl, *ts), RowPlan::Dlq(ts) => (&[0x00u8][..], *ts), _ => unreachable!(),
            }).collect();
            return proto_codec.decode_batch(&slices, &eff, pid, tid, eid);
        }
        if let Some(is_cdc) = uniq_cdc.filter(|_| has_json && !has_avro && !has_proto && !multi_json) {
            let slices: Vec<(&[u8], i64)> = plans.iter().map(|p| match p {
                RowPlan::Json(_, pl, ts) => (*pl, *ts), RowPlan::Dlq(ts) => (&[0xFFu8][..], *ts), _ => unreachable!(),
            }).collect();
            return if is_cdc { CdcJsonCodec::default().decode_batch(&slices, &eff, pid, tid, eid) }
                else { JsonlCodec.decode_batch(&slices, &eff, pid, tid, eid) };
        }
        let mut parts = Vec::with_capacity(plans.len());
        for p in plans {
            parts.push(match p {
                RowPlan::Avro(_, avro, pl, ts) => avro.decode_records(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Proto(pc, pl, ts) => pc.decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Json(true, pl, ts) => CdcJsonCodec::default().decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Json(false, pl, ts) => JsonlCodec.decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Dlq(ts) => { let mut b = RowBatchBuilder::new(&eff, 1)?; b.push_null_row(Some(DlqErrorCode::ParseError)); b.finish(pid, tid, eid, ts, None, Some(vec![RowKind::Insert as u8]))? }
            });
        }
        merge_batches(&eff, parts, pid, tid, eid)
    }

    fn encode_batch(&self, batch: &ChangelogBatch, pk_columns: &[String]) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let (id, comp) = self.resolve_sink_binding(&batch.batch.payload.schema())?;
        let mut hdr = Vec::with_capacity(8);
        write_wire_header(&mut hdr, id);
        match comp.as_ref() {
            CompiledSchema::Avro(avro) => avro.encode_batch_with_prefix(batch, pk_columns, &hdr),
            CompiledSchema::Protobuf { default_codec, default_indexes, .. } => {
                encode_message_indexes(default_indexes, &mut hdr)?;
                Ok(prepend_prefix(default_codec.encode_batch(batch, pk_columns)?, &hdr))
            }
            CompiledSchema::Json { is_cdc, .. } => {
                let msgs = if *is_cdc { CdcJsonCodec::default().encode_batch(batch, pk_columns)? } else { JsonlCodec.encode_batch(batch, pk_columns)? };
                Ok(prepend_prefix(msgs, &hdr))
            }
        }
    }
}

fn inv(m: impl Into<String>) -> ConnectorError { ConnectorError::InvalidInput(m.into()) }

fn prepend_prefix(mut msgs: Vec<EncodedMessage>, prefix: &[u8]) -> Vec<EncodedMessage> {
    for m in &mut msgs {
        if let Some(ref pl) = m.value {
            let mut framed = Vec::with_capacity(prefix.len() + pl.len());
            framed.extend_from_slice(prefix); framed.extend_from_slice(pl);
            m.value = Some(framed);
        }
    }
    msgs
}

fn compile_registered(reg: &RegisteredSchema, cfg_ty: SchemaRegistryType, rec: Option<&str>) -> Result<Arc<CompiledSchema>, ConnectorError> {
    let ok = match cfg_ty {
        SchemaRegistryType::Auto => true, SchemaRegistryType::Avro => reg.schema_type == "AVRO",
        SchemaRegistryType::Protobuf => reg.schema_type == "PROTOBUF", SchemaRegistryType::JsonSchema => reg.schema_type == "JSON",
    };
    if !ok { return Err(inv(format!("Schema Registry schemaType='{}' incompatible with {:?}", reg.schema_type, cfg_ty))); }
    match reg.schema_type.as_str() {
        "AVRO" => Ok(Arc::new(CompiledSchema::Avro(Arc::new(AvroWireCodec::from_schema_json(&reg.schema)?)))),
        "PROTOBUF" => {
            let desc = Arc::new(compile_proto_text_to_descriptor(&reg.schema, "schema.proto")?);
            let (full, idxs) = find_message_index(&desc, rec)?;
            let codec = Arc::new(ProtobufCodec::from_descriptor_set_bytes(&desc, &full)?);
            Ok(Arc::new(CompiledSchema::Protobuf { desc_bytes: desc, default_indexes: idxs, default_codec: codec, by_indexes: RwLock::new(HashMap::new()) }))
        }
        "JSON" => { let (schema, is_cdc) = parse_json_schema(&reg.schema)?; Ok(Arc::new(CompiledSchema::Json { schema, is_cdc })) }
        other => Err(inv(format!("unsupported Schema Registry schemaType '{other}'"))),
    }
}

fn parse_json_schema(raw: &str) -> Result<(SchemaRef, bool), ConnectorError> {
    let v: Value = serde_json::from_str(raw).map_err(|e| inv(format!("invalid JSON Schema: {e}")))?;
    let props = v.get("properties").and_then(Value::as_object).ok_or_else(|| inv("JSON Schema missing 'properties'"))?;
    let after_cdc = if props.contains_key("op") && props.contains_key("before") {
        props.get("after").and_then(|a| a.get("properties").and_then(Value::as_object).map(|p| (p, a)))
    } else { None };
    let (is_cdc, tprops, req_src) = match after_cdc { Some((p, a)) => (true, p, a), None => (false, props, &v) };
    let req: HashSet<&str> = req_src.get("required").and_then(Value::as_array).map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
    let fields: Vec<Field> = tprops.iter().map(|(name, prop)| {
        let (mut prim, mut nul) = ("string", false);
        match prop.get("type") {
            Some(Value::String(s)) => prim = s.as_str(),
            Some(Value::Array(arr)) => for t in arr.iter().filter_map(Value::as_str) { if t == "null" { nul = true; } else { prim = t; } },
            _ => {}
        }
        let dt = match (prim, prop.get("format").and_then(Value::as_str).unwrap_or("")) {
            ("integer", _) => DataType::Int64, ("number", _) => DataType::Float64, ("boolean", _) => DataType::Boolean,
            ("string", "date") => DataType::Date32, ("string", "time") => DataType::Time64(TimeUnit::Microsecond),
            ("string", "date-time") => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), _ => DataType::Utf8View,
        };
        Field::new(name, dt, nul || !req.contains(name.as_str()))
    }).collect();
    Ok((Arc::new(Schema::new(fields)), is_cdc))
}

fn derive_sr_schema(schema: &SchemaRef, ty: SchemaRegistryType, raw_name: &str) -> Result<(&'static str, String), ConnectorError> {
    let safe: String = raw_name.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
    let rec = if safe.is_empty() || safe.as_bytes()[0].is_ascii_digit() { format!("Rec_{safe}") } else { safe };
    match ty {
        SchemaRegistryType::Auto | SchemaRegistryType::Avro => {
            let fields: Vec<Value> = schema.fields().iter().map(|f| {
                let base = match f.data_type() {
                    DataType::Boolean => json!("boolean"), DataType::Int8 | DataType::Int16 | DataType::Int32 => json!("int"),
                    DataType::Int64 => json!("long"), DataType::Float32 => json!("float"), DataType::Float64 => json!("double"),
                    DataType::Binary | DataType::BinaryView | DataType::LargeBinary => json!("bytes"),
                    DataType::Date32 => json!({"type":"int","logicalType":"date"}),
                    DataType::Time64(TimeUnit::Microsecond) => json!({"type":"long","logicalType":"time-micros"}),
                    DataType::Timestamp(TimeUnit::Millisecond, _) => json!({"type":"long","logicalType":"timestamp-millis"}),
                    DataType::Timestamp(TimeUnit::Microsecond, _) => json!({"type":"long","logicalType":"timestamp-micros"}),
                    DataType::Decimal128(p, s) => json!({"type":"bytes","logicalType":"decimal","precision":p,"scale":s}),
                    _ => json!("string"),
                };
                json!({"name": f.name(), "type": if f.is_nullable() { json!(["null", base]) } else { base }})
            }).collect();
            Ok(("AVRO", json!({"type": "record", "name": rec, "fields": fields}).to_string()))
        }
        SchemaRegistryType::Protobuf => Ok(("PROTOBUF", derive_proto_schema_from_arrow(schema, &rec))),
        SchemaRegistryType::JsonSchema => {
            let (mut props, mut req) = (serde_json::Map::new(), Vec::new());
            for f in schema.fields() {
                let prim = match f.data_type() {
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => "integer",
                    DataType::Float32 | DataType::Float64 => "number", DataType::Boolean => "boolean", _ => "string",
                };
                let mut m = serde_json::Map::new();
                if f.is_nullable() { m.insert("type".into(), json!([prim, "null"])); } else { m.insert("type".into(), json!(prim)); req.push(f.name().clone()); }
                if let DataType::Date32 = f.data_type() { m.insert("format".into(), json!("date")); }
                else if let DataType::Time64(_) = f.data_type() { m.insert("format".into(), json!("time")); }
                else if let DataType::Timestamp(_, _) = f.data_type() { m.insert("format".into(), json!("date-time")); }
                props.insert(f.name().clone(), Value::Object(m));
            }
            Ok(("JSON", json!({"$schema":"http://json-schema.org/draft-07/schema#","title":rec,"type":"object","properties":props,"required":req}).to_string()))
        }
    }
}

fn merge_batches(schema: &SchemaRef, parts: Vec<ChangelogBatch>, pid: u32, tid: u32, eid: u64) -> Result<ChangelogBatch, ConnectorError> {
    let any_z = parts.iter().any(|p| p.batch.z_weights.is_some());
    let (mut rbs, mut total, mut max_ts, mut kinds, mut zs, mut dlq_pos) = (Vec::with_capacity(parts.len()), 0usize, 0i64, Vec::new(), Vec::new(), Vec::new());
    for cb in parts {
        max_ts = max_ts.max(cb.batch.envelope.watermark_ts);
        let n = cb.batch.num_rows();
        for r in 0..n {
            if !cb.batch.is_row_valid(r) { dlq_pos.push(total + r); }
            kinds.push(cb.row_kinds.as_ref().and_then(|k| k.get(r).copied()).unwrap_or(RowKind::Insert as u8));
            if any_z { zs.push(cb.batch.z_weights.as_ref().and_then(|w| w.get(r).copied()).unwrap_or(1)); }
        }
        total += n; rbs.push(cb.batch.payload);
    }
    let relax = Arc::new(Schema::new(schema.fields().iter().map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), true))).collect::<Vec<_>>()));
    let aligned: Vec<RecordBatch> = rbs.into_iter().map(|rb| RecordBatch::try_new(Arc::clone(&relax), rb.columns().to_vec())).collect::<Result<_, _>>()?;
    let merged = concat_batches(&relax, &aligned)?;
    let mut dlq = LazyDlqBuilder::new(total);
    for idx in dlq_pos { dlq.mark_dirty(idx, DlqErrorCode::ParseError); }
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pid, tid, 0, eid, max_ts, 1, total as u32);
    let mut db = DeltaBatch::try_new(env, merged, mask, any_z.then(|| ScalarBuffer::from(zs)))?;
    db.dlq_entries = entries;
    Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(kinds)))
}
