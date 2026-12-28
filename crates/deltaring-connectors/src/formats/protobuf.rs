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

pub(super) mod repeat;

use super::columnar::RowBatchBuilder;
use super::protobuf_wire::{
    append_decoded_val, append_empty_repeated, append_zero_default, decode_packed_wire_values,
    decode_wire_value, encode_arrow_field, packable_scalar_wire_type, pb_type_to_arrow,
    read_varint, skip_wire_field, DecodedVal, ProtoFieldDef,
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
        let (desc, msg_fqn, is_proto3) = find_message_descriptor(&fds, target).ok_or_else(|| {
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
            let is_map_entry = repeat::is_map_entry_field(&msg_fqn, desc, f, repeated, pb_type);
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
            let packed = f.options.as_ref().and_then(|o| o.packed).unwrap_or(is_proto3);
            let idx = fields.len();
            by_tag.insert(num as u32, idx);
            by_name.insert(name.clone(), idx);
            arrow_fields.push(Field::new(name.clone(), arrow_type, true));
            fields.push(ProtoFieldDef { number: num as u32, name, pb_type, implicit_presence, repeated, packed, is_map_entry });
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
        let mut remaining_items = repeat::MAX_PROTO_ITEMS;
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
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v, &mut remaining_items)?;
                        v
                    }
                    Some(prev) => {
                        let mut v = vec![prev];
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v, &mut remaining_items)?;
                        v
                    }
                    None => {
                        let mut v = Vec::new();
                        decode_packed_wire_values(raw, &mut pos, def.pb_type, &mut v, &mut remaining_items)?;
                        v
                    }
                };
                slot_values[idx] = Some(DecodedVal::Repeated(items));
            } else {
                let val = decode_wire_value(raw, &mut pos, wire_type, def.pb_type)?;
                if def.repeated {
                    repeat::spend_proto_items(&mut remaining_items, 1)?;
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

fn find_message_descriptor<'a>(
    fds: &'a FileDescriptorSet,
    target: &str,
) -> Option<(&'a DescriptorProto, String, bool)> {
    for file in &fds.file {
        let pkg = file.package.as_deref().unwrap_or("");
        let is_proto3 = file.syntax.as_deref() == Some("proto3");
        for msg in &file.message_type {
            if let Some((found, fqn)) = search_descriptor(pkg, msg, target) {
                return Some((found, fqn, is_proto3));
            }
        }
    }
    None
}

fn search_descriptor<'a>(
    prefix: &str,
    msg: &'a DescriptorProto,
    target: &str,
) -> Option<(&'a DescriptorProto, String)> {
    let name = msg.name.as_deref().unwrap_or("");
    let full = if prefix.is_empty() { name.to_string() } else { format!("{prefix}.{name}") };
    if full == target || name == target {
        return Some((msg, full));
    }
    for nested in &msg.nested_type {
        if let Some(found) = search_descriptor(&full, nested, target) {
            return Some(found);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatch, StringViewArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::DataType;
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use prost_types::{FieldDescriptorProto, FileDescriptorProto, MessageOptions};

    use crate::formats::proto_text::{compile_proto_text_to_codec, compile_proto_text_to_descriptor, resolve_message_by_index};

    fn one_row_cb(schema: &SchemaRef, col: Arc<dyn arrow_array::Array>) -> ChangelogBatch {
        let rb = RecordBatch::try_new(Arc::clone(schema), vec![col]).unwrap();
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 10, 1, 1);
        ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap())
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8]))
    }

    #[test]
    fn r6_sn_2_map_entry_requires_exact_nested_fqn_and_preserves_nested_indices() {
        let proto = r#"
            syntax = "proto3";
            package acme;
            message __dr_map_entry { int32 k = 1; }
            message other {
                message MEntry {
                    option map_entry = true;
                    string key = 1;
                    int32 value = 2;
                }
            }
            message Host {
                message Inner { int32 v = 1; }
                repeated __dr_map_entry fake_syn = 1;
                repeated other.MEntry fake_ext = 2;
                map<string, int32> real_map = 3;
                message __dr_map_real_map_3_Entry { int32 clash = 1; }
            }
        "#;
        let desc = compile_proto_text_to_descriptor(proto, "test.proto").unwrap();
        assert_eq!(resolve_message_by_index(&desc, &[2, 0]).unwrap(), "acme.Host.Inner");
        assert_eq!(
            resolve_message_by_index(&desc, &[2, 1]).unwrap(),
            "acme.Host.__dr_map_real_map_3_Entry"
        );
        let codec = ProtobufCodec::from_descriptor_set_bytes(&desc, "acme.Host").unwrap();
        assert!(!codec.is_map_field("fake_syn"));
        assert!(!codec.is_map_field("fake_ext"));
        assert!(codec.is_map_field("real_map"));

        // Direct FDS with manual .__dr_map_entry must NOT be classified as map_entry.
        let manual = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("m.proto".into()),
                syntax: Some("proto3".into()),
                message_type: vec![DescriptorProto {
                    name: Some("T".into()),
                    field: vec![FieldDescriptorProto {
                        name: Some("x".into()),
                        number: Some(1),
                        label: Some(Label::Repeated as i32),
                        r#type: Some(PbType::Message as i32),
                        type_name: Some(".__dr_map_entry".into()),
                        ..Default::default()
                    }],
                    nested_type: vec![DescriptorProto {
                        name: Some("MEntry".into()),
                        options: Some(MessageOptions { map_entry: Some(true), ..Default::default() }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mc = ProtobufCodec::from_descriptor_set_bytes(&manual.encode_to_vec(), "T").unwrap();
        assert!(!mc.is_map_field("x"));
    }

    #[test]
    fn r6_sn_3_proto_repeated_caps_non_finite_roundtrip_and_proto2_packed_option() {
        let proto = r#"
            syntax = "proto3";
            message M { repeated float fs = 1; }
        "#;
        let (codec, schema, _) = compile_proto_text_to_codec(proto, Some("M")).unwrap();
        // 1) Pre-DOM JSON cap rejection (> 1 MiB)
        let huge = format!("[{}]", "0,".repeat(600_000));
        assert!(huge.len() > repeat::MAX_PROTO_JSON_BYTES);
        let cb_huge = one_row_cb(&schema, Arc::new(StringViewArray::from(vec![huge.as_str()])));
        assert!(matches!(codec.encode_batch(&cb_huge, &[]), Err(ConnectorError::InvalidInput(_))));

        // 2) Overflowing f64 -> f32 rejected
        let cb_ovf = one_row_cb(&schema, Arc::new(StringViewArray::from(vec!["[1e300]"])));
        assert!(matches!(codec.encode_batch(&cb_ovf, &[]), Err(ConnectorError::InvalidInput(_))));

        // 3) Lossless NaN / Infinity / -Infinity ProtoJSON string roundtrip
        let cb_nf = one_row_cb(
            &schema,
            Arc::new(StringViewArray::from(vec![r#"[1.5,"NaN","Infinity","-Infinity"]"#])),
        );
        let enc = codec.encode_batch(&cb_nf, &[]).expect("encode non-finite tokens");
        let dec = codec.decode_batch(&[(enc[0].value.as_deref().unwrap(), 10)], &schema, 1, 1, 2).unwrap();
        assert_eq!(
            dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
            r#"[1.5,"NaN","Infinity","-Infinity"]"#
        );

        // 4) Packed output cap (> MAX_PROTO_FIELD_BYTES) with JSON < MAX_PROTO_JSON_BYTES
        let p64 = "syntax = \"proto3\"; message P { repeated fixed64 vals = 1; }";
        let (pc, ps, _) = compile_proto_text_to_codec(p64, Some("P")).unwrap();
        let mut arr = String::from("[");
        for i in 0..131_073usize {
            if i > 0 { arr.push(','); }
            arr.push('0');
        }
        arr.push(']');
        assert!(arr.len() < repeat::MAX_PROTO_JSON_BYTES);
        let cb_p = one_row_cb(&ps, Arc::new(StringViewArray::from(vec![arr.as_str()])));
        assert!(matches!(pc.encode_batch(&cb_p, &[]), Err(ConnectorError::InvalidInput(_))));

        // 5) Proto2 [packed = false] and [packed = true] parsed into FieldOptions
        let p2 = r#"
            syntax = "proto2";
            message P2 {
                repeated int32 a = 1 [packed = false];
                repeated int32 b = 2 [deprecated = true, packed = true];
            }
        "#;
        let fds = FileDescriptorSet::decode(compile_proto_text_to_descriptor(p2, "p2.proto").unwrap().as_slice()).unwrap();
        let f = &fds.file[0].message_type[0].field;
        assert_eq!(f[0].options.as_ref().and_then(|o| o.packed), Some(false));
        assert_eq!(f[1].options.as_ref().and_then(|o| o.packed), Some(true));
        assert_eq!(ps.field(0).data_type(), &DataType::Utf8View);
    }

    #[test]
    fn r7_sn_3_repeated_scalar_honors_packed_flag_and_charges_unpacked_tag_bytes() {
        let cases = [
            ("syntax = \"proto3\"; message P { repeated int32 a = 1; }", vec![0x0A, 0x02, 0x01, 0x02]),
            ("syntax = \"proto3\"; message P { repeated int32 a = 1 [packed = false]; }", vec![0x08, 0x01, 0x08, 0x02]),
            ("syntax = \"proto2\"; message P { repeated int32 a = 1; }", vec![0x08, 0x01, 0x08, 0x02]),
            ("syntax = \"proto2\"; message P { repeated int32 a = 1 [packed = true]; }", vec![0x0A, 0x02, 0x01, 0x02]),
        ];
        for (src, expected) in cases {
            let (codec, schema, _) = compile_proto_text_to_codec(src, Some("P")).unwrap();
            let cb = one_row_cb(&schema, Arc::new(StringViewArray::from(vec!["[1,2]"])));
            let enc = codec.encode_batch(&cb, &[]).unwrap();
            assert_eq!(enc[0].value.as_deref().unwrap(), expected.as_slice(), "wire mismatch for {src}");
            let dec = codec.decode_batch(&[(enc[0].value.as_deref().unwrap(), 1)], &schema, 1, 1, 2).unwrap();
            assert_eq!(
                dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
                "[1,2]"
            );
        }

        // Field 16 has a 2-byte varint tag (128). 350_000 zeros fit in JSON (700 KiB) & packed (350 KiB),
        // but unpacked wire size is 350_000 * 3 = 1_050_000 > MAX_PROTO_FIELD_BYTES (1_048_576).
        let mut arr = String::from("[");
        for i in 0..350_000usize {
            if i > 0 { arr.push(','); }
            arr.push('0');
        }
        arr.push(']');
        assert!(arr.len() < repeat::MAX_PROTO_JSON_BYTES);
        let (pc, ps, _) = compile_proto_text_to_codec("syntax = \"proto3\"; message P { repeated int32 a = 16; }", Some("P")).unwrap();
        assert!(pc.encode_batch(&one_row_cb(&ps, Arc::new(StringViewArray::from(vec![arr.as_str()]))), &[]).is_ok());
        let (uc, us, _) = compile_proto_text_to_codec("syntax = \"proto3\"; message P { repeated int32 a = 16 [packed = false]; }", Some("P")).unwrap();
        assert!(matches!(
            uc.encode_batch(&one_row_cb(&us, Arc::new(StringViewArray::from(vec![arr.as_str()]))), &[]),
            Err(ConnectorError::InvalidInput(_))
        ));
    }
}
