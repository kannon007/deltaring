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
    let mut body = Vec::new();
    for (e, pvals) in entries {
        put_int(&mut body, e.status);
        put_opt(&mut body, e.snapshot_id, put_long);
        put_opt(&mut body, e.sequence_number, put_long);
        put_opt(&mut body, e.file_sequence_number, put_long);
        let d = &e.data_file;
        put_int(&mut body, d.content);
        put_str(&mut body, &d.file_path);
        put_str(&mut body, &d.file_format);
        for (idx, pf) in part_fields.iter().enumerate() {
            encode_part_val_avro(&mut body, pvals.get(idx).unwrap_or(&PartitionValue::Null), &pf.avro_type);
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
        let r102_fields: Vec<String> = part_fields.iter().map(|f| {
            format!(r#"{{"name":"{}","type":["null","{}"],"default":null,"field-id":{}}}"#, f.name, f.avro_type, f.field_id)
        }).collect();
        MANIFEST_ENTRY_AVRO_SCHEMA.replace(
            r#"{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102}"#,
            &format!(r#"{{"name":"partition","type":{{"type":"record","name":"r102","fields":[{}]}},"field-id":102}}"#, r102_fields.join(",")),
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
    write_ocf(&meta, entries.len(), &body)
}

fn encode_part_val_avro(buf: &mut Vec<u8>, v: &PartitionValue, avro_ty: &str) {
    match v {
        PartitionValue::Null => put_long(buf, 0),
        PartitionValue::Bool(b) => { put_long(buf, 1); put_bool(buf, *b); }
        PartitionValue::Int(i) => {
            put_long(buf, 1);
            if avro_ty == "long" { put_long(buf, i64::from(*i)); } else { put_int(buf, *i); }
        }
        PartitionValue::Long(l) => { put_long(buf, 1); put_long(buf, *l); }
        PartitionValue::String(s) => { put_long(buf, 1); put_str(buf, s); }
        PartitionValue::Binary(b) => { put_long(buf, 1); put_bytes(buf, b); }
    }
}

fn extract_r102_avro_types(hdr: &AvroHeaderMetadata) -> Vec<String> {
    let Some(raw) = hdr.get("avro.schema") else { return Vec::new() };
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(raw) else { return Vec::new() };
    let Some(df) = v["fields"].as_array().and_then(|fs| fs.iter().find(|f| f["name"] == "data_file")) else { return Vec::new() };
    let Some(pf) = df["type"]["fields"].as_array().and_then(|fs| fs.iter().find(|f| f["name"] == "partition")) else { return Vec::new() };
    let Some(r102) = pf["type"]["fields"].as_array() else { return Vec::new() };
    r102.iter().map(|f| {
        f["type"].as_array().and_then(|a| a.iter().find(|t| t.as_str() != Some("null")))
            .and_then(|t| t.as_str().or_else(|| t["type"].as_str()))
            .unwrap_or("string").to_string()
    }).collect()
}

pub type PartitionedManifestEntry = (ManifestEntryRecord, Vec<PartitionValue>);

pub fn decode_partitioned_manifest_file(
    bytes: &[u8],
) -> Result<(AvroHeaderMetadata, Vec<PartitionedManifestEntry>), LakehouseError> {
    let mut cached_types: Option<Vec<String>> = None;
    read_ocf_with_header(bytes, |hdr, r| {
        let ptypes = cached_types.get_or_insert_with(|| extract_r102_avro_types(hdr));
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
                1 => match ty.as_str() {
                    "boolean" => PartitionValue::Bool(r.read_bool()?),
                    "int" => PartitionValue::Int(r.read_int()?),
                    "long" => PartitionValue::Long(r.read_long()?),
                    "bytes" => PartitionValue::Binary(r.read_bytes()?),
                    _ => PartitionValue::String(r.read_str()?),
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
