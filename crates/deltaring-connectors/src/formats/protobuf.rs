//! Dynamic Protobuf Wire Codec Driven by `prost_types::FileDescriptorSet` (`formats::protobuf`).
//!
//! Pure Safe-Rust zero-`prost-reflect` wire decoder/encoder mapping Protobuf scalar/string/bytes/
//! nested-message fields directly to Apache Arrow columnar batches with 1-bit `dlq_mask` isolation.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use deltaring_core::DlqErrorCode;
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, FileDescriptorSet,
};

use super::columnar::RowBatchBuilder;
use super::protobuf_wire::{
    append_decoded_val, append_empty_repeated, append_zero_default, decode_packed_wire_values,
    decode_wire_value, encode_arrow_field, mismatch, packable_scalar_wire_type, pb_type_to_arrow,
    read_bytes_cell, read_str_cell, read_varint, skip_wire_field, write_varint, DecodedVal,
    ProtoFieldDef,
};
use super::sr_cache::resolve_wire_to_arrow_indices;
use super::{extract_pk_key_bytes, EncodedMessage, StreamFormatCodec};

/// Dynamic schema-driven Protobuf wire decoder/encoder built from a `FileDescriptorSet`.
#[derive(Clone, Debug)]
pub struct ProtobufCodec {
    message_name: String,
    fields: Vec<ProtoFieldDef>,
    by_tag: HashMap<u32, usize>,
    by_name: HashMap<String, usize>,
    default_schema: SchemaRef,
}

impl ProtobufCodec {
    /// Compiles a `ProtobufCodec` from serialized `google.protobuf.FileDescriptorSet` bytes.
    pub fn from_descriptor_set_bytes(
        descriptor_bytes: &[u8],
        message_name: &str,
    ) -> Result<Self, ConnectorError> {
        let fds = FileDescriptorSet::decode(descriptor_bytes).map_err(|e| {
            ConnectorError::InvalidInput(format!("invalid FileDescriptorSet bytes: {e}"))
        })?;
        let target = message_name.trim().trim_start_matches('.');
        let (desc, is_proto3) = find_message_descriptor(&fds, target).ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "protobuf message '{message_name}' not found in FileDescriptorSet"
            ))
        })?;
        let mut fields = Vec::with_capacity(desc.field.len());
        let mut by_tag = HashMap::with_capacity(desc.field.len());
        let mut by_name = HashMap::with_capacity(desc.field.len());
        let mut arrow_fields = Vec::with_capacity(desc.field.len());

        for f in &desc.field {
            let num = f.number.unwrap_or(0);
            if num <= 0 {
                continue;
            }
            let name = f.name.clone().unwrap_or_else(|| format!("f_{num}"));
            let pb_type = PbType::try_from(f.r#type.unwrap_or(0)).map_err(|_| {
                ConnectorError::InvalidInput(format!("unsupported protobuf field type on '{name}'"))
            })?;
            let repeated = f.label == Some(Label::Repeated as i32);
            let is_map_entry = repeated
                && pb_type == PbType::Message
                && f.type_name.as_deref().is_some_and(|tn| {
                    tn == "map_entry"
                        || tn.rsplit('.').next().is_some_and(|short| {
                            desc.nested_type.iter().any(|nt| {
                                nt.name.as_deref() == Some(short)
                                    && nt.options.as_ref().and_then(|o| o.map_entry) == Some(true)
                            })
                        })
                });
            let arrow_type = if repeated && !is_map_entry {
                arrow_schema::DataType::Utf8View
            } else {
                pb_type_to_arrow(pb_type)?
            };
            let implicit_presence = is_proto3
                && !repeated
                && f.proto3_optional != Some(true)
                && f.oneof_index.is_none()
                && pb_type != PbType::Message;
            let idx = fields.len();
            by_tag.insert(num as u32, idx);
            by_name.insert(name.clone(), idx);
            arrow_fields.push(Field::new(name.clone(), arrow_type, true));
            fields.push(ProtoFieldDef {
                number: num as u32,
                name,
                pb_type,
                implicit_presence,
                repeated,
                is_map_entry,
            });
        }
        Ok(Self {
            message_name: target.to_string(),
            fields,
            by_tag,
            by_name,
            default_schema: Arc::new(Schema::new(arrow_fields)),
        })
    }

    pub fn message_name(&self) -> &str {
        &self.message_name
    }

    pub fn default_schema(&self) -> SchemaRef {
        Arc::clone(&self.default_schema)
    }

    pub fn is_map_field(&self, field_name: &str) -> bool {
        self.by_name
            .get(field_name)
            .is_some_and(|&idx| self.fields[idx].is_map_entry)
    }

    fn decode_one_message<'a>(
        &self,
        raw: &'a [u8],
        slot_values: &mut [Option<DecodedVal<'a>>],
    ) -> Result<(), ()> {
        let mut pos = 0usize;
        while pos < raw.len() {
            let key = read_varint(raw, &mut pos)?;
            let field_num = u32::try_from(key >> 3).map_err(|_| ())?;
            let wire_type = (key & 0x07) as u8;
            if field_num == 0 {
                return Err(());
            }
            let Some(&idx) = self.by_tag.get(&field_num) else {
                skip_wire_field(raw, &mut pos, wire_type)?;
                continue;
            };
            let def = &self.fields[idx];
            if def.repeated && wire_type == 2 && packable_scalar_wire_type(def.pb_type).is_some() {
                let items = match slot_values[idx].take() {
                    Some(DecodedVal::Repeated(mut v)) => {
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v)?;
                        v
                    }
                    Some(prev) => {
                        let mut v = vec![prev];
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v)?;
                        v
                    }
                    None => {
                        let mut v = Vec::new();
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v)?;
                        v
                    }
                };
                slot_values[idx] = Some(DecodedVal::Repeated(items));
            } else {
                let val = decode_wire_value(raw, &mut pos, wire_type, def.pb_type)?;
                if def.repeated {
                    match &mut slot_values[idx] {
                        Some(DecodedVal::Repeated(v)) => v.push(val),
                        slot => {
                            let mut v = Vec::with_capacity(2);
                            if let Some(prev) = slot.take() {
                                v.push(prev);
                            }
                            v.push(val);
                            *slot = Some(DecodedVal::Repeated(v));
                        }
                    }
                } else {
                    slot_values[idx] = Some(val);
                }
            }
        }
        Ok(())
    }
}

impl StreamFormatCodec for ProtobufCodec {
    fn name(&self) -> &'static str {
        "protobuf"
    }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let eff_schema = if target_schema.fields().is_empty() {
            Arc::clone(&self.default_schema)
        } else {
            Arc::clone(target_schema)
        };
        let wire_names: Vec<&str> = self.fields.iter().map(|d| d.name.as_str()).collect();
        let wire_to_col = resolve_wire_to_arrow_indices(&wire_names, eff_schema.as_ref());
        let mut col_to_proto = vec![None; eff_schema.fields().len()];
        for (pi, maybe_ci) in wire_to_col.into_iter().enumerate() {
            if let Some(ci) = maybe_ci {
                col_to_proto[ci].get_or_insert(pi);
            }
        }

        let mut builder = RowBatchBuilder::new(&eff_schema, records.len())?;
        let mut row_kinds = Vec::with_capacity(records.len());
        let mut max_ts = 0i64;

        let mut vals: Vec<Option<DecodedVal<'_>>> = vec![None; self.fields.len()];
        for &(raw, ts_ms) in records {
            max_ts = max_ts.max(ts_ms);
            vals.fill(None);
            if self.decode_one_message(raw, &mut vals).is_err() {
                builder.push_null_row(Some(DlqErrorCode::ParseError));
                row_kinds.push(RowKind::Insert as u8);
                continue;
            }
            let mut dirty = false;
            for (ci, maybe_pi) in col_to_proto.iter().enumerate() {
                let Some(pi) = *maybe_pi else {
                    builder.cols[ci].append_null();
                    continue;
                };
                match &vals[pi] {
                    None => {
                        let def = &self.fields[pi];
                        if def.repeated {
                            if !append_empty_repeated(&mut builder.cols[ci]) {
                                dirty = true;
                            }
                        } else if def.implicit_presence {
                            if !append_zero_default(&mut builder.cols[ci], def.pb_type) {
                                dirty = true;
                            }
                        } else if eff_schema.field(ci).is_nullable() {
                            builder.cols[ci].append_null();
                        } else if !append_zero_default(&mut builder.cols[ci], def.pb_type) {
                            dirty = true;
                        }
                    }
                    Some(v) => {
                        if !append_decoded_val(&mut builder.cols[ci], v) {
                            dirty = true;
                        }
                    }
                }
            }
            builder.pad_current_row(dirty);
            row_kinds.push(RowKind::Insert as u8);
        }
        builder.finish(pipeline_id, table_id, epoch_id, max_ts, None, Some(row_kinds))
    }

    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let rb = &batch.batch.payload;
        let schema = rb.schema();
        let pk_indices: Vec<usize> = pk_columns.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        let wire_names: Vec<&str> = self.fields.iter().map(|d| d.name.as_str()).collect();
        let wire_to_col = resolve_wire_to_arrow_indices(&wire_names, schema.as_ref());
        let mapped: Vec<(usize, &ProtoFieldDef)> = self
            .fields
            .iter()
            .zip(wire_to_col)
            .filter_map(|(def, maybe_ci)| maybe_ci.map(|ci| (ci, def)))
            .collect();

        let mut out = Vec::with_capacity(rb.num_rows());
        for row in 0..rb.num_rows() {
            if !batch.batch.is_row_valid(row) {
                continue;
            }
            let key = extract_pk_key_bytes(rb, &pk_indices, row)?;
            let mut payload = Vec::with_capacity(mapped.len() * 12);
            for &(ci, def) in &mapped {
                let col = rb.column(ci);
                if col.is_null(row) {
                    continue;
                }
                encode_arrow_field(&mut payload, col.as_ref(), row, def)?;
            }
            out.push(EncodedMessage {
                key,
                value: Some(payload),
                timestamp_ms: Some(batch.batch.envelope.watermark_ts),
            });
        }
        Ok(out)
    }
}

pub(super) fn encode_map_entry_field(
    out: &mut Vec<u8>, arr: &dyn arrow_array::Array, row: usize, tag_base: u64, def: &ProtoFieldDef,
) -> Result<(), ConnectorError> {
    let invalid = || ConnectorError::InvalidInput(format!("invalid protobuf map_entry framing for field '{}'", def.name));
    if let Some(b) = read_bytes_cell(arr, row) {
        let mut pos = 0usize;
        while pos < b.len() {
            let len = usize::try_from(read_varint(b, &mut pos).map_err(|_| invalid())?).map_err(|_| invalid())?;
            let end = pos.checked_add(len).filter(|&e| e <= b.len()).ok_or_else(invalid)?;
            write_varint(out, tag_base | 2);
            write_varint(out, len as u64);
            out.extend_from_slice(&b[pos..end]);
            pos = end;
        }
        Ok(())
    } else if let Some(s) = read_str_cell(arr, row) {
        let items: Vec<String> = serde_json::from_str(s).map_err(|_| invalid())?;
        for item in &items {
            let entry = super::scalar_parse::parse_binary_text(item).ok_or_else(invalid)?;
            write_varint(out, tag_base | 2);
            write_varint(out, entry.len() as u64);
            out.extend_from_slice(&entry);
        }
        Ok(())
    } else {
        Err(mismatch(def))
    }
}

pub(super) fn format_repeated_json(items: &[DecodedVal<'_>]) -> String {
    use std::fmt::Write as _;
    let mut out = String::from("[");
    for (i, it) in items.iter().enumerate() {
        if i > 0 { out.push(','); }
        match it {
            DecodedVal::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
            DecodedVal::I32(v) => { let _ = write!(&mut out, "{v}"); }
            DecodedVal::I64(v) => { let _ = write!(&mut out, "{v}"); }
            DecodedVal::U32(v) => { let _ = write!(&mut out, "{v}"); }
            DecodedVal::U64(v) => { let _ = write!(&mut out, "{v}"); }
            DecodedVal::F32(v) => if v.is_finite() { let _ = write!(&mut out, "{v}"); } else { out.push_str("null"); },
            DecodedVal::F64(v) => if v.is_finite() { let _ = write!(&mut out, "{v}"); } else { out.push_str("null"); },
            DecodedVal::Str(s) => {
                let mut tmp = Vec::with_capacity(s.len() + 2);
                super::scalar_parse::write_json_escaped_str(&mut tmp, s);
                out.push_str(&String::from_utf8_lossy(&tmp));
            }
            DecodedVal::Bytes(b) => {
                out.push('"');
                out.push_str(&super::scalar_parse::format_binary_hex(b));
                out.push('"');
            }
            DecodedVal::Repeated(sub) => out.push_str(&format_repeated_json(sub)),
        }
    }
    out.push(']');
    out
}

fn find_message_descriptor<'a>(
    fds: &'a FileDescriptorSet,
    target: &str,
) -> Option<(&'a DescriptorProto, bool)> {
    for file in &fds.file {
        let pkg = file.package.as_deref().unwrap_or("");
        let is_proto3 = file.syntax.as_deref() == Some("proto3");
        for msg in &file.message_type {
            if let Some(found) = search_descriptor(pkg, msg, target) {
                return Some((found, is_proto3));
            }
        }
    }
    None
}

fn search_descriptor<'a>(
    prefix: &str,
    msg: &'a DescriptorProto,
    target: &str,
) -> Option<&'a DescriptorProto> {
    let name = msg.name.as_deref().unwrap_or("");
    let full = if prefix.is_empty() { name.to_string() } else { format!("{prefix}.{name}") };
    if full == target || name == target {
        return Some(msg);
    }
    for nested in &msg.nested_type {
        if let Some(found) = search_descriptor(&full, nested, target) {
            return Some(found);
        }
    }
    None
}
