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
use super::sr_cache::{
    is_valid_sr_schema_id, prepend_prefix, BoundedSrCache, TtlNegCache,
    MAX_UNCACHED_SR_LOOKUPS_PER_BATCH,
};
pub use super::sr_cache::{
    parse_wire_header, write_wire_header, CONFLUENT_HEADER_LEN, CONFLUENT_MAGIC_BYTE,
};
use super::sr_schema::{compile_registered, derive_sr_schema, inv, merge_batches, CompiledSchema};
use super::{EncodedMessage, StreamFormatCodec};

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
    compiled_by_id: RwLock<BoundedSrCache<Arc<CompiledSchema>>>,
    bad_compile_by_id: RwLock<TtlNegCache>,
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
        let mut compiled_map = BoundedSrCache::with_default_cap();
        let (sink_binding, derived_schema) = match client.get_latest_opt(subject)? {
            Some(reg) => {
                let comp = compile_registered(&reg, schema_type, record_name.as_deref())?;
                let sch = comp.arrow_schema();
                let _ = compiled_map.insert_or_get(reg.id, Arc::clone(&comp));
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
                    let _ = compiled_map.insert_or_get(id, Arc::clone(&comp));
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
            bad_compile_by_id: RwLock::new(TtlNegCache::with_default_cap()),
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

    fn is_locally_cached(&self, id: u32) -> bool {
        self.compiled_by_id.read().unwrap_or_else(|e| e.into_inner()).contains_key(&id)
            || self.bad_compile_by_id.read().unwrap_or_else(|e| e.into_inner()).is_negative(id)
            || self.client.is_cached_or_known_not_found(id)
    }

    fn resolve_compiled(&self, id: u32) -> Result<Arc<CompiledSchema>, ConnectorError> {
        if !is_valid_sr_schema_id(id) {
            return Err(inv(format!("invalid Schema Registry schema_id {id}")));
        }
        if let Some(c) = self.compiled_by_id.read().unwrap_or_else(|e| e.into_inner()).get(&id) {
            return Ok(Arc::clone(c));
        }
        if self.bad_compile_by_id.read().unwrap_or_else(|e| e.into_inner()).is_negative(id) {
            return Err(inv(format!("incompatible Schema Registry schema_id {id} (cached)")));
        }
        let reg = self.client.get_by_id(id)?;
        let comp = match compile_registered(&reg, self.configured_type, self.record_name.as_deref()) {
            Ok(c) => c,
            Err(e @ ConnectorError::InvalidInput(_)) => {
                self.bad_compile_by_id.write().unwrap_or_else(|e| e.into_inner()).mark_negative(id);
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        self.bad_compile_by_id.write().unwrap_or_else(|e| e.into_inner()).remove(id);
        let mut g = self.compiled_by_id.write().unwrap_or_else(|e| e.into_inner());
        Ok(Arc::clone(g.insert_or_get(id, comp)))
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
        let _ = self
            .compiled_by_id
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert_or_get(reg_id, Arc::clone(&comp));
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
        let mut uncached_lookups = 0usize;

        for &(raw, ts) in records {
            let Ok((id, payload)) = parse_wire_header(raw) else {
                plans.push(RowPlan::Dlq(ts));
                continue;
            };
            if !is_valid_sr_schema_id(id) {
                plans.push(RowPlan::Dlq(ts));
                continue;
            }
            let comp = match local_ids.get(&id) {
                Some(Some(c)) => Arc::clone(c),
                Some(None) => {
                    plans.push(RowPlan::Dlq(ts));
                    continue;
                }
                None => {
                    if !self.is_locally_cached(id) {
                        if uncached_lookups >= MAX_UNCACHED_SR_LOOKUPS_PER_BATCH {
                            local_ids.insert(id, None);
                            plans.push(RowPlan::Dlq(ts));
                            continue;
                        }
                        uncached_lookups += 1;
                    }
                    match self.resolve_compiled(id) {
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
                    }
                }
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
