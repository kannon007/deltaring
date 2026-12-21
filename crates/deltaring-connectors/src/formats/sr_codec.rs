//! Confluent 5-Byte Wire-Header Schema Registry Codec (`formats::sr_codec`).
//!
//! Parses and writes Confluent/Redpanda/Karapace 5-byte wire headers `[0x00, id_be[0..4]]`
//! directly on `&[u8]` slices, auto-dispatches `AVRO`, `PROTOBUF`, or `JSON` (`JsonlCodec` /
//! `CdcJsonCodec`) from cached `RegisteredSchema` metadata (zero HTTP on hot path), and isolates
//! malformed headers, unknown `schema_id` (`404`), truncated varints, or field overflows via
//! 1-bit `dlq_mask` without failing the batch (while propagating transient SR transport outages).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use arrow_schema::{Schema, SchemaRef};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, SchemaRegistryConfig, SchemaRegistryType};
use deltaring_core::DlqErrorCode;

use super::avro_wire::AvroWireCodec;
use super::columnar::RowBatchBuilder;
use super::jsonl::{CdcJsonCodec, JsonlCodec};
use super::proto_text::{decode_message_indexes, encode_message_indexes};
use super::protobuf::ProtobufCodec;
use super::schema_registry::{RegisteredSchema, SchemaRegistryClient};
use super::sr_schema::{compile_registered, derive_sr_schema, inv, merge_batches, CompiledSchema};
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

struct SinkBinding {
    schema_id: u32,
    compiled: Arc<CompiledSchema>,
}

/// Unified Confluent/Redpanda/Karapace 5-byte wire-framing codec (`AVRO`/`PROTOBUF`/`JSON`).
pub struct SchemaRegistryCodec {
    client: SchemaRegistryClient,
    subject: String,
    configured_type: SchemaRegistryType,
    auto_register: bool,
    record_name: Option<String>,
    compiled_by_id: RwLock<HashMap<u32, Arc<CompiledSchema>>>,
    sink_state: RwLock<Option<SinkBinding>>,
    sink_init_lock: Mutex<()>,
    resolved_schema: SchemaRef,
}

impl SchemaRegistryCodec {
    pub fn from_config(
        sr: &SchemaRegistryConfig,
        schema_type: SchemaRegistryType,
        subject: &str,
        explicit_schema: Option<SchemaRef>,
    ) -> Result<(Self, SchemaRef), ConnectorError> {
        let client = SchemaRegistryClient::from_config(sr)?;
        Self::from_client(client, schema_type, subject, sr.auto_register, sr.record_name.clone(), explicit_schema)
    }

    pub fn from_client(
        client: SchemaRegistryClient,
        schema_type: SchemaRegistryType,
        subject: &str,
        auto_register: bool,
        record_name: Option<String>,
        explicit_schema: Option<SchemaRef>,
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
                    let (sr_ty, text, derived_rec) = derive_sr_schema(
                        exp,
                        schema_type,
                        record_name.as_deref().unwrap_or(subject),
                    )?;
                    let preview = RegisteredSchema { id: 0, schema_type: sr_ty.into(), schema: text.clone() };
                    let comp = compile_registered(&preview, schema_type, Some(&derived_rec))?;
                    let id = client.register_schema(subject, sr_ty, &text)?;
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
            client,
            subject: subject.to_string(),
            configured_type: schema_type,
            auto_register,
            record_name,
            compiled_by_id: RwLock::new(compiled_map),
            sink_state: RwLock::new(sink_binding),
            sink_init_lock: Mutex::new(()),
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
        if let Some(c) = self.compiled_by_id.read().unwrap_or_else(|e| e.into_inner()).get(&id) {
            return Ok(Arc::clone(c));
        }
        let reg = self.client.get_by_id(id)?;
        let comp = compile_registered(&reg, self.configured_type, self.record_name.as_deref())?;
        let mut g = self.compiled_by_id.write().unwrap_or_else(|e| e.into_inner());
        Ok(Arc::clone(g.entry(id).or_insert(comp)))
    }

    fn resolve_sink_binding(&self, batch_schema: &SchemaRef) -> Result<(u32, Arc<CompiledSchema>), ConnectorError> {
        if let Some(ref b) = *self.sink_state.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok((b.schema_id, Arc::clone(&b.compiled)));
        }
        let _init_guard = self.sink_init_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref b) = *self.sink_state.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok((b.schema_id, Arc::clone(&b.compiled)));
        }
        let (reg_id, comp) = if self.auto_register {
            match self.client.get_latest_opt(&self.subject)? {
                Some(ex) => {
                    let comp = compile_registered(&ex, self.configured_type, self.record_name.as_deref())?;
                    (ex.id, comp)
                }
                None => {
                    let (sr_ty, text, derived_rec) = derive_sr_schema(
                        batch_schema,
                        self.configured_type,
                        self.record_name.as_deref().unwrap_or(&self.subject),
                    )?;
                    let preview = RegisteredSchema { id: 0, schema_type: sr_ty.into(), schema: text.clone() };
                    let comp = compile_registered(&preview, self.configured_type, Some(&derived_rec))?;
                    let id = self.client.register_schema(&self.subject, sr_ty, &text)?;
                    (id, comp)
                }
            }
        } else {
            let ex = self.client.get_latest(&self.subject)?;
            let comp = compile_registered(&ex, self.configured_type, self.record_name.as_deref())?;
            (ex.id, comp)
        };
        self.compiled_by_id
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .entry(reg_id)
            .or_insert_with(|| Arc::clone(&comp));
        *self.sink_state.write().unwrap_or_else(|e| e.into_inner()) =
            Some(SinkBinding { schema_id: reg_id, compiled: Arc::clone(&comp) });
        Ok((reg_id, comp))
    }
}

enum RowPlan<'a> {
    Avro(u32, Arc<AvroWireCodec>, &'a [u8], i64),
    Proto(Arc<ProtobufCodec>, &'a [u8], i64),
    Json(bool, &'a [u8], i64),
    Dlq(i64),
}

impl StreamFormatCodec for SchemaRegistryCodec {
    fn name(&self) -> &'static str { "schema_registry" }

    fn supports_cdc_ops(&self) -> bool {
        self.sink_state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|b| matches!(b.compiled.as_ref(), CompiledSchema::Json { is_cdc: true, .. }))
    }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pid: u32,
        tid: u32,
        eid: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let (mut plans, mut inferred) = (Vec::with_capacity(records.len()), None);
        let (mut has_avro, mut has_proto, mut has_json, mut multi_proto, mut multi_json) =
            (false, false, false, false, false);
        let (mut uniq_proto, mut uniq_cdc): (Option<Arc<ProtobufCodec>>, Option<bool>) = (None, None);
        let mut local_ids: HashMap<u32, Option<Arc<CompiledSchema>>> = HashMap::new();

        for &(raw, ts) in records {
            let Ok((id, payload)) = parse_wire_header(raw) else {
                plans.push(RowPlan::Dlq(ts));
                continue;
            };
            let comp = match local_ids.get(&id) {
                Some(Some(c)) => Arc::clone(c),
                Some(None) => {
                    plans.push(RowPlan::Dlq(ts));
                    continue;
                }
                None => match self.resolve_compiled(id) {
                    Ok(c) => {
                        local_ids.insert(id, Some(Arc::clone(&c)));
                        c
                    }
                    Err(ConnectorError::InvalidInput(_)) => {
                        local_ids.insert(id, None);
                        plans.push(RowPlan::Dlq(ts));
                        continue;
                    }
                    Err(e) => return Err(e),
                },
            };
            if inferred.is_none() {
                inferred = Some(comp.arrow_schema());
            }
            match comp.as_ref() {
                CompiledSchema::Avro(avro) => {
                    has_avro = true;
                    plans.push(RowPlan::Avro(id, Arc::clone(avro), payload, ts));
                }
                CompiledSchema::Protobuf { .. } => {
                    let Ok((idxs, used)) = decode_message_indexes(payload) else {
                        plans.push(RowPlan::Dlq(ts));
                        continue;
                    };
                    let Ok(pc) = comp.proto_codec_for(&idxs) else {
                        plans.push(RowPlan::Dlq(ts));
                        continue;
                    };
                    has_proto = true;
                    if let Some(ref p) = uniq_proto {
                        if !Arc::ptr_eq(p, &pc) {
                            multi_proto = true;
                        }
                    } else {
                        uniq_proto = Some(Arc::clone(&pc));
                    }
                    plans.push(RowPlan::Proto(pc, &payload[used..], ts));
                }
                CompiledSchema::Json { is_cdc, .. } => {
                    if payload.is_empty() {
                        plans.push(RowPlan::Dlq(ts));
                        continue;
                    }
                    has_json = true;
                    if let Some(c) = uniq_cdc {
                        if c != *is_cdc {
                            multi_json = true;
                        }
                    } else {
                        uniq_cdc = Some(*is_cdc);
                    }
                    plans.push(RowPlan::Json(*is_cdc, payload, ts));
                }
            }
        }
        let eff = if !target_schema.fields().is_empty() {
            Arc::clone(target_schema)
        } else if !self.resolved_schema.fields().is_empty() {
            Arc::clone(&self.resolved_schema)
        } else {
            inferred.unwrap_or_else(|| Arc::new(Schema::empty()))
        };
        if !has_proto && !has_json {
            let mut b = RowBatchBuilder::new(&eff, plans.len())?;
            let (mut kinds, mut sc, mut max_ts) = (Vec::with_capacity(plans.len()), Vec::with_capacity(128), 0i64);
            let mut avro_maps: HashMap<u32, Vec<Option<usize>>> = HashMap::new();
            for p in plans {
                match p {
                    RowPlan::Avro(id, avro, pl, ts) => {
                        max_ts = max_ts.max(ts);
                        let map = avro_maps.entry(id).or_insert_with(|| avro.map_avro_to_target(&eff));
                        avro.decode_one_into(pl, map, &mut b, &mut sc);
                    }
                    RowPlan::Dlq(ts) => {
                        max_ts = max_ts.max(ts);
                        b.push_null_row(Some(DlqErrorCode::ParseError));
                    }
                    _ => unreachable!(),
                }
                kinds.push(RowKind::Insert as u8);
            }
            return b.finish(pid, tid, eid, max_ts, None, Some(kinds));
        }
        if let Some(proto_codec) = uniq_proto.filter(|_| has_proto && !has_avro && !has_json && !multi_proto) {
            let slices: Vec<(&[u8], i64)> = plans
                .iter()
                .map(|p| match p {
                    RowPlan::Proto(_, pl, ts) => (*pl, *ts),
                    RowPlan::Dlq(ts) => (&[0x00u8][..], *ts),
                    _ => unreachable!(),
                })
                .collect();
            return proto_codec.decode_batch(&slices, &eff, pid, tid, eid);
        }
        if let Some(is_cdc) = uniq_cdc.filter(|_| has_json && !has_avro && !has_proto && !multi_json) {
            let slices: Vec<(&[u8], i64)> = plans
                .iter()
                .map(|p| match p {
                    RowPlan::Json(_, pl, ts) => (*pl, *ts),
                    RowPlan::Dlq(ts) => (&[0xFFu8][..], *ts),
                    _ => unreachable!(),
                })
                .collect();
            return if is_cdc {
                CdcJsonCodec::default().decode_batch(&slices, &eff, pid, tid, eid)
            } else {
                JsonlCodec.decode_batch(&slices, &eff, pid, tid, eid)
            };
        }
        let mut parts = Vec::with_capacity(plans.len());
        for p in plans {
            parts.push(match p {
                RowPlan::Avro(_, avro, pl, ts) => avro.decode_records(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Proto(pc, pl, ts) => pc.decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Json(true, pl, ts) => CdcJsonCodec::default().decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Json(false, pl, ts) => JsonlCodec.decode_batch(&[(pl, ts)], &eff, pid, tid, eid)?,
                RowPlan::Dlq(ts) => {
                    let mut b = RowBatchBuilder::new(&eff, 1)?;
                    b.push_null_row(Some(DlqErrorCode::ParseError));
                    b.finish(pid, tid, eid, ts, None, Some(vec![RowKind::Insert as u8]))?
                }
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
                let msgs = if *is_cdc {
                    CdcJsonCodec::default().encode_batch(batch, pk_columns)?
                } else {
                    JsonlCodec.encode_batch(batch, pk_columns)?
                };
                Ok(prepend_prefix(msgs, &hdr))
            }
        }
    }
}

fn prepend_prefix(mut msgs: Vec<EncodedMessage>, prefix: &[u8]) -> Vec<EncodedMessage> {
    for m in &mut msgs {
        if let Some(ref pl) = m.value {
            let mut framed = Vec::with_capacity(prefix.len() + pl.len());
            framed.extend_from_slice(prefix);
            framed.extend_from_slice(pl);
            m.value = Some(framed);
        }
    }
    msgs
}
