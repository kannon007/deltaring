//! Bidirectional Arrow Schema `<->` Elasticsearch / OpenSearch Mapping & Zero-DOM NDJSON Codec.
//!
//! Zero `serde_json::Value` per document on both write (NDJSON `_bulk` encoding via
//! `formats::columnar`) and read (zero-copy `_source` slice extraction -> `formats::JsonlCodec`
//! with `formats::json_scan` & `1-bit dlq_mask` row isolation).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Decimal128Array, LargeBinaryArray, RecordBatch,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    extract_logical_type, with_logical_type, ColumnEvolution, ConnectorError, LogicalType, RowKind,
};
use deltaring_core::{format_decimal128, DeltaBatch, FrameEnvelope};
use serde_json::{json, Map, Value};

use crate::auth_crypto::base64_encode;
use crate::formats::columnar::{write_arrow_cell_json, write_arrow_cell_text};
use crate::formats::{JsonlCodec, StreamFormatCodec};

/// Maps a single Arrow [`Field`] to an Elasticsearch / OpenSearch mapping property definition.
pub fn arrow_field_to_es_property(field: &Field) -> Value {
    match extract_logical_type(field) {
        Some(LogicalType::Inet) => return json!({ "type": "ip" }),
        Some(LogicalType::Uuid) => return json!({ "type": "keyword" }),
        _ => {}
    }
    match field.data_type() {
        DataType::Boolean => json!({ "type": "boolean" }),
        DataType::Int8 => json!({ "type": "byte" }),
        DataType::Int16 | DataType::UInt8 => json!({ "type": "short" }),
        DataType::Int32 | DataType::UInt16 => json!({ "type": "integer" }),
        DataType::Int64 | DataType::UInt32 => json!({ "type": "long" }),
        DataType::UInt64 => json!({ "type": "unsigned_long" }),
        DataType::Float32 => json!({ "type": "float" }),
        DataType::Float64 | DataType::Decimal128(_, _) => json!({ "type": "double" }),
        DataType::Date32 | DataType::Date64 => json!({ "type": "date", "format": "strict_date||epoch_millis" }),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => json!({ "type": "date_nanos" }),
        DataType::Timestamp(_, _) => json!({ "type": "date", "format": "strict_date_optional_time||epoch_millis" }),
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => json!({ "type": "binary" }),
        _ => json!({ "type": "keyword" }),
    }
}

/// Converts an Arrow [`SchemaRef`] into an ES/OpenSearch mapping object (`{"properties": {...}}`).
pub fn arrow_schema_to_es_mapping(schema: &SchemaRef) -> Value {
    let mut props = Map::with_capacity(schema.fields().len());
    for f in schema.fields() {
        if f.name() != "_id" { props.insert(f.name().clone(), arrow_field_to_es_property(f)); }
    }
    json!({ "properties": props })
}

/// Builds the full `PUT /{index}` creation body containing `"mappings"`.
pub fn arrow_create_index_body(schema: &SchemaRef) -> Value {
    json!({ "mappings": arrow_schema_to_es_mapping(schema) })
}

/// Converts [`ColumnEvolution`] steps into a `PUT /{index}/_mapping` update payload (`None` if no-op).
pub fn evolution_to_es_mapping_update(actions: &[ColumnEvolution]) -> Result<Option<Value>, ConnectorError> {
    let mut props = Map::new();
    for act in actions {
        if let ColumnEvolution::AddColumn { field } = act {
            if field.name() != "_id" { props.insert(field.name().clone(), arrow_field_to_es_property(field)); }
        }
    }
    Ok((!props.is_empty()).then(|| json!({ "properties": props })))
}

fn es_property_to_arrow_field(name: &str, def: &Value) -> Field {
    let es_type = def.get("type").and_then(Value::as_str).unwrap_or("");
    let fmt = def.get("format").and_then(Value::as_str).unwrap_or("");
    match es_type {
        "boolean" => Field::new(name, DataType::Boolean, true),
        "byte" => Field::new(name, DataType::Int8, true),
        "short" => Field::new(name, DataType::Int16, true),
        "integer" => Field::new(name, DataType::Int32, true),
        "long" => Field::new(name, DataType::Int64, true),
        "unsigned_long" => Field::new(name, DataType::UInt64, true),
        "float" | "half_float" => Field::new(name, DataType::Float32, true),
        "double" | "scaled_float" => Field::new(name, DataType::Float64, true),
        "date" if fmt == "strict_date" || fmt == "strict_date||epoch_millis" || fmt == "yyyy-MM-dd" => Field::new(name, DataType::Date32, true),
        "date" => Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
        "date_nanos" => Field::new(name, DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true),
        "binary" => Field::new(name, DataType::BinaryView, true),
        "ip" => with_logical_type(Field::new(name, DataType::Utf8View, true), LogicalType::Inet),
        "object" | "nested" | "flattened" => with_logical_type(Field::new(name, DataType::Utf8View, true), LogicalType::Json),
        "" if def.get("properties").is_some() => with_logical_type(Field::new(name, DataType::Utf8View, true), LogicalType::Json),
        _ => Field::new(name, DataType::Utf8View, true),
    }
}

/// Parses `GET /{index}/_mapping` JSON response into a deterministic Arrow [`SchemaRef`].
pub fn es_mapping_response_to_arrow_schema(body: &[u8], index: &str, include_meta_id: bool) -> Result<SchemaRef, ConnectorError> {
    let root: Value = serde_json::from_slice(body).map_err(|e| ConnectorError::Protocol(format!("invalid _mapping JSON: {e}")))?;
    let root_obj = root.as_object().ok_or_else(|| ConnectorError::Protocol("expected JSON object from _mapping".into()))?;
    let idx_obj = root_obj.get(index).or_else(|| root_obj.values().find(|v| v.get("mappings").is_some()));
    let mut ordered: BTreeMap<&str, &Value> = BTreeMap::new();
    if let Some(m) = idx_obj.and_then(|v| v.pointer("/mappings/properties")).and_then(Value::as_object) {
        for (k, v) in m { ordered.insert(k.as_str(), v); }
    }
    let mut fields = Vec::with_capacity(ordered.len() + usize::from(include_meta_id));
    if include_meta_id && !ordered.contains_key("_id") {
        fields.push(Field::new("_id", DataType::Utf8View, false));
    }
    for (name, def) in ordered { fields.push(es_property_to_arrow_field(name, def)); }
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn count_mapping_properties(body: &[u8], index: &str) -> Result<usize, ConnectorError> {
    Ok(es_mapping_response_to_arrow_schema(body, index, false)?.fields().len())
}

pub(crate) fn write_json_escaped(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""), '\\' => out.extend_from_slice(b"\\\\"),
            '\x08' => out.extend_from_slice(b"\\b"), '\x0c' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"), '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                let mut tmp = String::new();
                let _ = write!(&mut tmp, "\\u{:04x}", c as u32);
                out.extend_from_slice(tmp.as_bytes());
            }
            c => { let mut buf = [0u8; 4]; out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes()); }
        }
    }
    out.push(b'"');
}

/// Extracts deterministic document `_id` from PK/ID columns or `{fallback_prefix}_{row_seq}`.
pub(crate) fn extract_doc_id(
    rb: &RecordBatch, id_cols: &[usize], delim: &str, row: usize,
    fallback_prefix: &str, row_seq: u64, out: &mut String,
) -> Result<(), ConnectorError> {
    out.clear();
    if id_cols.is_empty() { let _ = write!(out, "{fallback_prefix}_{row_seq}"); return Ok(()); }
    for (pos, &col_idx) in id_cols.iter().enumerate() {
        if pos > 0 { out.push_str(delim); }
        if !write_arrow_cell_text(out, rb.column(col_idx).as_ref(), row)? {
            return Err(ConnectorError::InvalidInput(format!(
                "null value in Elasticsearch _id column '{}' at row {row}", rb.schema().field(col_idx).name()
            )));
        }
    }
    Ok(())
}

/// Writes one NDJSON `_bulk` action header line (`index`, `update`, or `delete`) with zero DOM.
pub(crate) fn write_bulk_action_line(out: &mut Vec<u8>, op: &str, index: &str, doc_id: &str) {
    out.extend_from_slice(b"{\"");
    out.extend_from_slice(op.as_bytes());
    out.extend_from_slice(b"\":{\"_index\":");
    write_json_escaped(out, index);
    out.extend_from_slice(b",\"_id\":");
    write_json_escaped(out, doc_id);
    out.extend_from_slice(b"}}\n");
}

fn write_es_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> Result<(), ConnectorError> {
    if arr.is_null(row) { out.extend_from_slice(b"null"); return Ok(()); }
    match arr.data_type() {
        DataType::Decimal128(_, scale) => out.extend_from_slice(format_decimal128(arr.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *scale).as_bytes()),
        DataType::BinaryView => write_json_escaped(out, &base64_encode(arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::Binary => write_json_escaped(out, &base64_encode(arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => write_json_escaped(out, &base64_encode(arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        _ => write_arrow_cell_json(out, arr, row)?,
    }
    Ok(())
}

pub(crate) fn write_arrow_doc_json(
    out: &mut Vec<u8>, rb: &RecordBatch, row: usize, col_mask: Option<&[bool]>, skip_meta_id: bool,
) -> Result<(), ConnectorError> {
    let (schema, mut emitted) = (rb.schema(), 0usize);
    out.push(b'{');
    for c in 0..rb.num_columns() {
        if col_mask.is_some_and(|m| !m.get(c).copied().unwrap_or(true)) { continue; }
        let name = schema.field(c).name();
        if skip_meta_id && name == "_id" { continue; }
        if emitted > 0 { out.push(b','); }
        write_json_escaped(out, name);
        out.push(b':');
        write_es_cell_json(out, rb.column(c).as_ref(), row)?;
        emitted += 1;
    }
    out.push(b'}');
    Ok(())
}

pub(crate) fn write_index_doc_line(out: &mut Vec<u8>, rb: &RecordBatch, row: usize) -> Result<(), ConnectorError> {
    write_arrow_doc_json(out, rb, row, None, true)?;
    out.push(b'\n');
    Ok(())
}

pub(crate) fn write_partial_update_doc_line(
    out: &mut Vec<u8>, rb: &RecordBatch, row: usize, col_mask: Option<&[bool]>,
) -> Result<(), ConnectorError> {
    out.extend_from_slice(b"{\"doc\":");
    write_arrow_doc_json(out, rb, row, col_mask, true)?;
    out.extend_from_slice(b",\"doc_as_upsert\":true}\n");
    Ok(())
}

/// Zero-copy slice view of a single ES/OpenSearch search hit.
pub(crate) struct SearchHitSlice<'a> {
    pub(crate) id: Option<String>,
    pub(crate) source_raw: Option<&'a str>,
    pub(crate) sort_raw: Option<&'a str>,
}

fn skip_ws(b: &[u8], i: &mut usize) { while *i < b.len() && b[*i].is_ascii_whitespace() { *i += 1; } }

fn scan_str_end(b: &[u8], start: usize) -> Result<usize, ()> {
    if b.get(start) != Some(&b'"') { return Err(()); }
    let (mut i, mut esc) = (start + 1, false);
    while i < b.len() {
        let c = b[i];
        if esc { esc = false; } else if c == b'\\' { esc = true; } else if c == b'"' { return Ok(i + 1); }
        i += 1;
    }
    Err(())
}

fn scan_val_end(b: &[u8], start: usize) -> Result<usize, ()> {
    match b.get(start) {
        Some(b'"') => scan_str_end(b, start),
        Some(b'{' | b'[') => {
            let (mut i, mut depth) = (start, 0usize);
            while i < b.len() {
                match b[i] {
                    b'"' => i = scan_str_end(b, i)?,
                    b'{' | b'[' => { depth += 1; if depth > 64 { return Err(()); } i += 1; }
                    b'}' | b']' => { depth = depth.checked_sub(1).ok_or(())?; i += 1; if depth == 0 { return Ok(i); } }
                    _ => i += 1,
                }
            }
            Err(())
        }
        Some(_) => {
            let mut i = start;
            while i < b.len() && !matches!(b[i], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') { i += 1; }
            if i > start { Ok(i) } else { Err(()) }
        }
        None => Err(()),
    }
}

fn scan_obj_members<'a>(raw: &'a str, on_field: &mut dyn FnMut(&str, &'a str)) -> Result<(), ()> {
    let (b, mut i) = (raw.as_bytes(), 0usize);
    skip_ws(b, &mut i);
    if b.get(i) != Some(&b'{') { return Err(()); }
    i += 1; skip_ws(b, &mut i);
    if b.get(i) == Some(&b'}') { return Ok(()); }
    loop {
        skip_ws(b, &mut i);
        let ke = scan_str_end(b, i)?;
        let key_slice = &raw[i + 1..ke - 1];
        i = ke; skip_ws(b, &mut i);
        if b.get(i) != Some(&b':') { return Err(()); }
        i += 1; skip_ws(b, &mut i);
        let ve = scan_val_end(b, i)?;
        on_field(key_slice, raw[i..ve].trim());
        i = ve; skip_ws(b, &mut i);
        match b.get(i) { Some(b',') => i += 1, Some(b'}') => return Ok(()), _ => return Err(()) }
    }
}

fn split_json_array(raw: &str) -> Result<Vec<&str>, ()> {
    let (b, mut i) = (raw.as_bytes(), 0usize);
    skip_ws(b, &mut i);
    if b.get(i) != Some(&b'[') { return Err(()); }
    i += 1; skip_ws(b, &mut i);
    if b.get(i) == Some(&b']') { return Ok(Vec::new()); }
    let mut out = Vec::new();
    loop {
        skip_ws(b, &mut i);
        let ve = scan_val_end(b, i)?;
        out.push(raw[i..ve].trim());
        i = ve; skip_ws(b, &mut i);
        match b.get(i) { Some(b',') => i += 1, Some(b']') => return Ok(out), _ => return Err(()) }
    }
}

/// Zero-DOM extractor pulling `pit_id` and raw hit slices from an ES/OpenSearch `_search` body.
pub(crate) fn extract_search_response<'a>(raw: &'a str) -> Result<(Option<String>, Vec<SearchHitSlice<'a>>), ConnectorError> {
    let (mut pit_id, mut hits_obj) = (None, None);
    scan_obj_members(raw, &mut |k, v| match k {
        "pit_id" => pit_id = serde_json::from_str::<String>(v).ok(),
        "hits" => hits_obj = Some(v),
        _ => {}
    }).map_err(|_| ConnectorError::Protocol("malformed search JSON response".into()))?;
    let Some(hobj) = hits_obj else { return Ok((pit_id, Vec::new())); };
    let mut hits_arr = None;
    scan_obj_members(hobj, &mut |k, v| if k == "hits" { hits_arr = Some(v); })
        .map_err(|_| ConnectorError::Protocol("malformed search hits object".into()))?;
    let Some(arr) = hits_arr else { return Ok((pit_id, Vec::new())); };
    let elems = split_json_array(arr).map_err(|_| ConnectorError::Protocol("malformed search hits array".into()))?;
    let mut hits = Vec::with_capacity(elems.len());
    for elem in elems {
        let (mut id, mut source_raw, mut sort_raw) = (None, None, None);
        let _ = scan_obj_members(elem, &mut |k, v| match k {
            "_id" => id = serde_json::from_str::<String>(v).ok(),
            "_source" => source_raw = v.starts_with('{').then_some(v),
            "sort" => sort_raw = v.starts_with('[').then_some(v),
            _ => {}
        });
        hits.push(SearchHitSlice { id, source_raw, sort_raw });
    }
    Ok((pit_id, hits))
}

/// Decodes raw `_source` slices via `formats::JsonlCodec` (`formats::json_scan` + `1-bit dlq_mask`)
/// and splices envelope `_id` column when present in `schema`.
pub(crate) fn decode_hits_to_delta_batch(
    hits: &[SearchHitSlice<'_>], schema: &SchemaRef, pipeline_id: u32, split_id: u64,
) -> Result<DeltaBatch, ConnectorError> {
    let id_pos = schema.index_of("_id").ok();
    let src_fields: Vec<Arc<Field>> = schema.fields().iter().enumerate()
        .filter(|&(i, _)| Some(i) != id_pos).map(|(_, f)| Arc::clone(f)).collect();
    if src_fields.is_empty() {
        let id_arr: ArrayRef = Arc::new(StringViewArray::from(hits.iter().map(|h| h.id.as_deref()).collect::<Vec<_>>()));
        let rb = RecordBatch::try_new(Arc::clone(schema), vec![id_arr])?;
        let env = FrameEnvelope::new_data(pipeline_id, 1, 0, split_id.saturating_add(1), 0, 1, hits.len() as u32);
        return Ok(DeltaBatch::try_new(env, rb, None, None)?);
    }
    let src_schema = Arc::new(Schema::new_with_metadata(src_fields, schema.metadata().clone()));
    let records: Vec<(&[u8], i64)> = hits.iter().map(|h| (h.source_raw.map_or(b"{".as_slice(), str::as_bytes), 0i64)).collect();
    let mut db = JsonlCodec.decode_batch(&records, &src_schema, pipeline_id, 1, split_id.saturating_add(1))?.batch;
    if let Some(pos) = id_pos {
        let id_arr: ArrayRef = Arc::new(StringViewArray::from(hits.iter().map(|h| h.id.as_deref()).collect::<Vec<_>>()));
        let mut fields: Vec<Arc<Field>> = db.payload.schema().fields().iter().cloned().collect();
        let mut cols: Vec<ArrayRef> = db.payload.columns().to_vec();
        let id_field = Field::new("_id", DataType::Utf8View, id_arr.null_count() > 0 || schema.field(pos).is_nullable());
        fields.insert(pos, Arc::new(id_field));
        cols.insert(pos, id_arr);
        db.payload = RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), cols)?;
    }
    Ok(db)
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum PartialOrdKind { UpdateBefore, UpdateAfter, Delete, Insert, NegUntyped, PosUntyped }

/// Coalesces paired `(-U, +U)` rows on the same `_id` in a partial-mask `OrderedChangelog` batch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_partial_ordered_skips(
    rb: &RecordBatch, signs: &[i8], row_kinds: Option<&[u8]>, id_cols: &[usize],
    delim: &str, txn_label: &str, start_seq: u64,
) -> Result<Vec<bool>, ConnectorError> {
    let (nrows, mut id_buf, mut seq) = (rb.num_rows(), String::with_capacity(64), start_seq);
    let mut rows = Vec::with_capacity(nrows);
    for (r, &sign) in signs.iter().enumerate() {
        if sign == 0 { continue; }
        extract_doc_id(rb, id_cols, delim, r, txn_label, seq, &mut id_buf)?;
        seq += 1;
        let kind = match row_kinds.and_then(|rk| rk.get(r).copied()) {
            Some(k) if k == RowKind::UpdateBefore as u8 => PartialOrdKind::UpdateBefore,
            Some(k) if k == RowKind::UpdateAfter as u8 => PartialOrdKind::UpdateAfter,
            Some(k) if k == RowKind::Delete as u8 => PartialOrdKind::Delete,
            Some(k) if k == RowKind::Insert as u8 => PartialOrdKind::Insert,
            _ if sign < 0 => PartialOrdKind::NegUntyped,
            _ => PartialOrdKind::PosUntyped,
        };
        rows.push((r, id_buf.clone(), kind));
    }
    let mut pending_ub: HashMap<&str, usize> = HashMap::new();
    for &(r, ref id, kind) in &rows {
        let unpaired = match kind {
            PartialOrdKind::UpdateBefore => pending_ub.insert(id.as_str(), r).is_some(),
            PartialOrdKind::UpdateAfter | PartialOrdKind::PosUntyped => { pending_ub.remove(id.as_str()); false }
            PartialOrdKind::Delete | PartialOrdKind::Insert => pending_ub.contains_key(id.as_str()),
            PartialOrdKind::NegUntyped => false,
        };
        if unpaired { return Err(ConnectorError::InvalidInput("unpaired UpdateBefore in Elasticsearch partial-mask OrderedChangelog".into())); }
    }
    if !pending_ub.is_empty() { return Err(ConnectorError::InvalidInput("unpaired UpdateBefore in Elasticsearch partial-mask OrderedChangelog".into())); }
    let (mut skip, mut next_ua) = (vec![false; nrows], HashSet::new());
    for &(r, ref id, kind) in rows.iter().rev() {
        match kind {
            PartialOrdKind::UpdateAfter | PartialOrdKind::PosUntyped => { next_ua.insert(id.as_str()); }
            PartialOrdKind::UpdateBefore => { skip[r] = true; next_ua.remove(id.as_str()); }
            PartialOrdKind::Delete | PartialOrdKind::NegUntyped => if next_ua.remove(id.as_str()) { skip[r] = true; },
            PartialOrdKind::Insert => { next_ua.remove(id.as_str()); }
        }
    }
    Ok(skip)
}
