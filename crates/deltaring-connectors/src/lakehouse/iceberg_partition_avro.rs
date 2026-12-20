//! Partitioned Iceberg v2 `r102` Avro OCF Manifest Encoder & Decoder
//! (`deltaring-connectors::lakehouse::iceberg_partition_avro`).

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{
    put_array, put_bool, put_bytes, put_int, put_kv_map, put_long, put_opt, put_str,
    read_ocf_with_header, write_ocf, AvroHeaderMetadata, AvroReader, ManifestDataFile,
    ManifestEntryRecord, MANIFEST_ENTRY_AVRO_SCHEMA,
};
use crate::lakehouse::iceberg_partition::{IcebergPartitionField, PartitionValue};

pub fn encode_partitioned_manifest_file(
    entries: &[(ManifestEntryRecord, Vec<PartitionValue>)],
    schema_json: &str,
    schema_id: i32,
    part_spec_id: i32,
    part_fields: &[IcebergPartitionField],
    content_kind: &[u8],
) -> Vec<u8> {
    try_encode_partitioned_manifest_file(
        entries, schema_json, schema_id, part_spec_id, part_fields, content_kind,
    )
    .expect("Iceberg partition values must match r102 partition schema")
}

pub fn try_encode_partitioned_manifest_file(
    entries: &[(ManifestEntryRecord, Vec<PartitionValue>)],
    schema_json: &str,
    schema_id: i32,
    part_spec_id: i32,
    part_fields: &[IcebergPartitionField],
    content_kind: &[u8],
) -> Result<Vec<u8>, LakehouseError> {
    let mut body = Vec::new();
    for (e, pvals) in entries {
        if pvals.len() > part_fields.len() {
            return Err(LakehouseError::InvalidInput(format!(
                "manifest entry for '{}' has {} partition values for {} spec fields (spec_id={part_spec_id})",
                e.data_file.file_path, pvals.len(), part_fields.len()
            )));
        }
        put_int(&mut body, e.status);
        put_opt(&mut body, e.snapshot_id, put_long);
        put_opt(&mut body, e.sequence_number, put_long);
        put_opt(&mut body, e.file_sequence_number, put_long);
        let d = &e.data_file;
        put_int(&mut body, d.content);
        put_str(&mut body, &d.file_path);
        put_str(&mut body, &d.file_format);
        for (idx, pf) in part_fields.iter().enumerate() {
            encode_part_val_avro(&mut body, pvals.get(idx).unwrap_or(&PartitionValue::Null), pf)?;
        }
        put_long(&mut body, d.record_count);
        put_long(&mut body, d.file_size_in_bytes);
        put_kv_map(&mut body, d.column_sizes.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.null_value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.nan_value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.lower_bounds.as_ref(), |b, v| put_bytes(b, v));
        put_kv_map(&mut body, d.upper_bounds.as_ref(), |b, v| put_bytes(b, v));
        put_opt(&mut body, d.key_metadata.as_deref(), put_bytes);
        put_opt(&mut body, d.split_offsets.as_deref(), |b, xs| put_array(b, xs, |b2, &x| put_long(b2, x)));
        put_opt(&mut body, d.equality_ids.as_deref(), |b, xs| put_array(b, xs, |b2, &x| put_int(b2, x)));
        put_opt(&mut body, d.sort_order_id, put_int);
    }
    let avro_schema = if part_fields.is_empty() {
        MANIFEST_ENTRY_AVRO_SCHEMA.to_string()
    } else {
        let r102_fields: Vec<serde_json::Value> = part_fields
            .iter()
            .map(|f| {
                serde_json::json!({
                    "name": f.name,
                    "type": ["null", f.avro_type],
                    "default": null,
                    "field-id": f.field_id,
                })
            })
            .collect();
        let fields_json = serde_json::to_string(&r102_fields).unwrap_or_else(|_| "[]".into());
        MANIFEST_ENTRY_AVRO_SCHEMA.replace(
            r#"{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102}"#,
            &format!(
                r#"{{"name":"partition","type":{{"type":"record","name":"r102","fields":{fields_json}}},"field-id":102}}"#
            ),
        )
    };
    let pspec_json = serde_json::to_string(&part_fields.iter().map(|f| serde_json::json!({
        "source-id": f.source_id, "field-id": f.field_id, "name": f.name, "transform": f.transform.as_iceberg_str()
    })).collect::<Vec<_>>()).unwrap_or_else(|_| "[]".into());
    let (sid_s, psid_s) = (schema_id.to_string(), part_spec_id.to_string());
    let meta: [(&str, &[u8]); 8] = [
        ("avro.schema", avro_schema.as_bytes()),
        ("avro.codec", b"null"),
        ("schema", schema_json.as_bytes()),
        ("schema-id", sid_s.as_bytes()),
        ("partition-spec", pspec_json.as_bytes()),
        ("partition-spec-id", psid_s.as_bytes()),
        ("format-version", b"2"),
        ("content", content_kind),
    ];
    Ok(write_ocf(&meta, entries.len(), &body))
}

fn encode_part_val_avro(
    buf: &mut Vec<u8>,
    v: &PartitionValue,
    pf: &IcebergPartitionField,
) -> Result<(), LakehouseError> {
    match (v, pf.avro_type.as_str()) {
        (PartitionValue::Null, "boolean" | "int" | "long" | "string" | "bytes") => {
            put_long(buf, 0);
            Ok(())
        }
        (PartitionValue::Bool(b), "boolean") => {
            put_long(buf, 1);
            put_bool(buf, *b);
            Ok(())
        }
        (PartitionValue::Int(i), "int") => {
            put_long(buf, 1);
            put_int(buf, *i);
            Ok(())
        }
        (PartitionValue::Int(i), "long") => {
            put_long(buf, 1);
            put_long(buf, i64::from(*i));
            Ok(())
        }
        (PartitionValue::Long(l), "long") => {
            put_long(buf, 1);
            put_long(buf, *l);
            Ok(())
        }
        (PartitionValue::String(s), "string") => {
            put_long(buf, 1);
            put_str(buf, s);
            Ok(())
        }
        (PartitionValue::Binary(b), "bytes") => {
            put_long(buf, 1);
            put_bytes(buf, b);
            Ok(())
        }
        _ => Err(LakehouseError::InvalidInput(format!(
            "partition field '{}' (field-id {}, source-id {}) value {v:?} does not match Avro type '{}'",
            pf.name, pf.field_id, pf.source_id, pf.avro_type
        ))),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum R102FieldType {
    Boolean,
    Int,
    Long,
    String,
    Bytes,
    Fixed(usize),
    Unsupported(String),
}

fn parse_r102_branch_type(branch: &serde_json::Value) -> R102FieldType {
    if let Some(s) = branch.as_str() {
        return match s {
            "boolean" => R102FieldType::Boolean,
            "int" => R102FieldType::Int,
            "long" => R102FieldType::Long,
            "string" => R102FieldType::String,
            "bytes" => R102FieldType::Bytes,
            other => R102FieldType::Unsupported(other.to_string()),
        };
    }
    if let Some(obj) = branch.as_object() {
        if let Some(ty) = obj.get("type").and_then(serde_json::Value::as_str) {
            return match ty {
                "boolean" => R102FieldType::Boolean,
                "int" => R102FieldType::Int,
                "long" => R102FieldType::Long,
                "string" => R102FieldType::String,
                "bytes" => R102FieldType::Bytes,
                "fixed" => match obj.get("size").and_then(serde_json::Value::as_u64) {
                    Some(sz) if sz > 0 && sz <= (4 * 1024 * 1024) => R102FieldType::Fixed(sz as usize),
                    _ => R102FieldType::Unsupported("fixed(invalid-size)".into()),
                },
                other => R102FieldType::Unsupported(other.to_string()),
            };
        }
    }
    R102FieldType::Unsupported(branch.to_string())
}

fn extract_r102_avro_types(hdr: &AvroHeaderMetadata) -> Result<Vec<R102FieldType>, LakehouseError> {
    let Some(raw) = hdr.get("avro.schema") else { return Ok(Vec::new()); };
    let v: serde_json::Value = serde_json::from_slice(raw)
        .map_err(|e| AvroReader::err(format!("avro: invalid avro.schema json: {e}")))?;
    let Some(df) = v["fields"].as_array().and_then(|fs| fs.iter().find(|f| f["name"] == "data_file")) else {
        return Ok(Vec::new());
    };
    let Some(pf) = df["type"]["fields"].as_array().and_then(|fs| fs.iter().find(|f| f["name"] == "partition")) else {
        return Ok(Vec::new());
    };
    let Some(r102) = pf["type"]["fields"].as_array() else { return Ok(Vec::new()); };
    Ok(r102
        .iter()
        .map(|f| {
            f["type"]
                .as_array()
                .and_then(|a| a.iter().find(|t| t.as_str() != Some("null")))
                .map(parse_r102_branch_type)
                .unwrap_or_else(|| R102FieldType::Unsupported(f["type"].to_string()))
        })
        .collect())
}

pub type PartitionedManifestEntry = (ManifestEntryRecord, Vec<PartitionValue>);

pub fn decode_partitioned_manifest_file(
    bytes: &[u8],
) -> Result<(AvroHeaderMetadata, Vec<PartitionedManifestEntry>), LakehouseError> {
    let mut cached_types: Option<Vec<R102FieldType>> = None;
    read_ocf_with_header(bytes, |hdr, r| {
        if cached_types.is_none() {
            cached_types = Some(extract_r102_avro_types(hdr)?);
        }
        let ptypes = cached_types.as_deref().unwrap_or(&[]);
        let status = r.read_int()?;
        let snapshot_id = r.read_opt(AvroReader::read_long)?;
        let sequence_number = r.read_opt(AvroReader::read_long)?;
        let file_sequence_number = r.read_opt(AvroReader::read_long)?;
        let content = r.read_int()?;
        let file_path = r.read_str()?;
        let file_format = r.read_str()?;
        let mut pvals = Vec::with_capacity(ptypes.len());
        for ty in ptypes.iter() {
            let val = match r.read_long()? {
                0 => PartitionValue::Null,
                1 => match ty {
                    R102FieldType::Boolean => PartitionValue::Bool(r.read_bool()?),
                    R102FieldType::Int => PartitionValue::Int(r.read_int()?),
                    R102FieldType::Long => PartitionValue::Long(r.read_long()?),
                    R102FieldType::String => PartitionValue::String(r.read_str()?),
                    R102FieldType::Bytes => PartitionValue::Binary(r.read_bytes()?),
                    R102FieldType::Fixed(n) => PartitionValue::Binary(r.read_fixed(*n)?),
                    R102FieldType::Unsupported(name) => {
                        return Err(AvroReader::err(format!(
                            "avro: unsupported partition field type '{name}'"
                        )));
                    }
                },
                u => return Err(AvroReader::err(format!("avro: bad partition union {u}"))),
            };
            pvals.push(val);
        }
        let data_file = ManifestDataFile {
            content, file_path, file_format,
            record_count: r.read_long()?, file_size_in_bytes: r.read_long()?,
            column_sizes: r.read_kv_map(AvroReader::read_long)?, value_counts: r.read_kv_map(AvroReader::read_long)?,
            null_value_counts: r.read_kv_map(AvroReader::read_long)?, nan_value_counts: r.read_kv_map(AvroReader::read_long)?,
            lower_bounds: r.read_kv_map(AvroReader::read_bytes)?, upper_bounds: r.read_kv_map(AvroReader::read_bytes)?,
            key_metadata: r.read_opt(AvroReader::read_bytes)?, split_offsets: r.read_opt_vec(AvroReader::read_long)?,
            equality_ids: r.read_opt_vec(AvroReader::read_int)?, sort_order_id: r.read_opt(AvroReader::read_int)?,
        };
        Ok((ManifestEntryRecord { status, snapshot_id, sequence_number, file_sequence_number, data_file }, pvals))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lakehouse::iceberg_partition::PartitionTransform;

    fn sample_entry() -> ManifestEntryRecord {
        ManifestEntryRecord {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            data_file: ManifestDataFile {
                content: 0,
                file_path: "s3://b/data/f1.parquet".into(),
                file_format: "PARQUET".into(),
                record_count: 1,
                file_size_in_bytes: 128,
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                lower_bounds: None,
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: Some(0),
            },
        }
    }

    #[test]
    fn encodes_escaped_partition_field_names_as_valid_json() {
        let pf = vec![IcebergPartitionField {
            source_id: 2,
            source_name: "reg\"\\ion".into(),
            field_id: 1000,
            name: "reg\"\\ion".into(),
            transform: PartitionTransform::Identity,
            avro_type: "string".into(),
        }];
        let bytes = encode_partitioned_manifest_file(
            &[(sample_entry(), vec![PartitionValue::String("us".into())])],
            r#"{"type":"struct","schema-id":0,"fields":[]}"#,
            0,
            0,
            &pf,
            b"data",
        );
        let (hdr, entries) = decode_partitioned_manifest_file(&bytes).expect("decode escaped r102");
        let schema_json: serde_json::Value =
            serde_json::from_slice(&hdr["avro.schema"]).expect("valid avro.schema json");
        let df = schema_json["fields"].as_array().unwrap().iter().find(|f| f["name"] == "data_file").unwrap();
        let part = df["type"]["fields"].as_array().unwrap().iter().find(|f| f["name"] == "partition").unwrap();
        assert_eq!(part["type"]["fields"][0]["name"].as_str(), Some("reg\"\\ion"));
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1, vec![PartitionValue::String("us".into())]);
    }

    #[test]
    fn rejects_unsupported_non_primitive_r102_partition_type() {
        // 1) Encoder explicitly refuses mismatched / unsupported partition value types instead of writing wire-corrupt Avro!
        let bad_double = vec![IcebergPartitionField {
            source_id: 2,
            source_name: "score".into(),
            field_id: 1000,
            name: "score".into(),
            transform: PartitionTransform::Identity,
            avro_type: "double".into(),
        }];
        let enc_err = try_encode_partitioned_manifest_file(
            &[(sample_entry(), vec![PartitionValue::Long(42)])],
            r#"{"type":"struct","schema-id":0,"fields":[]}"#,
            0,
            0,
            &bad_double,
            b"data",
        )
        .unwrap_err();
        assert!(enc_err.to_string().contains("does not match Avro type 'double'"), "unexpected err: {enc_err}");

        let mismatched_str = vec![IcebergPartitionField {
            source_id: 2,
            source_name: "tenant_id".into(),
            field_id: 1000,
            name: "tenant_id".into(),
            transform: PartitionTransform::Identity,
            avro_type: "string".into(),
        }];
        let mismatch_err = try_encode_partitioned_manifest_file(
            &[(sample_entry(), vec![PartitionValue::Int(7)])],
            r#"{"type":"struct","schema-id":0,"fields":[]}"#,
            0,
            0,
            &mismatched_str,
            b"data",
        )
        .unwrap_err();
        assert!(
            mismatch_err.to_string().contains("does not match Avro type 'string'"),
            "unexpected err: {mismatch_err}"
        );

        // 2) Decoder rejects externally produced Avro OCF manifests carrying unsupported r102 types (e.g. "double").
        //    "string" and "double" are both 6 ASCII bytes so exact-length header substitution preserves OCF framing.
        let mut bytes = encode_partitioned_manifest_file(
            &[(sample_entry(), vec![PartitionValue::String("x".into())])],
            r#"{"type":"struct","schema-id":0,"fields":[]}"#,
            0,
            0,
            &mismatched_str,
            b"data",
        );
        let needle = br#"["null","string"]"#;
        let repl = br#"["null","double"]"#;
        let pos = bytes.windows(needle.len()).position(|w| w == needle).expect("r102 string branch");
        bytes[pos..pos + needle.len()].copy_from_slice(repl);
        let err = decode_partitioned_manifest_file(&bytes).unwrap_err();
        assert!(
            err.to_string().contains("unsupported partition field type 'double'"),
            "unexpected err: {err}"
        );
    }
}
