//! Key Templating, Zero-DOM JSON Encoding & Arrow/RESP Cell Helpers (`redis::codec`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, UInt8Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, RedisSinkDataType, RowKind, SinkWriteOp, ORDERED_OP_COLUMN,
};

use crate::formats::columnar::{write_arrow_cell_json, write_arrow_cell_text, ColumnBuilder};

use super::cluster::PreparedClusterBatch;
use super::resp::{encode_command, RespValue};

pub(crate) enum PreparedCommands {
    Standalone(Vec<(Vec<u8>, usize)>),
    Cluster(PreparedClusterBatch),
}

pub(crate) struct PreparedRedisEpoch {
    pub(crate) txn_label: String,
    pub(crate) epoch_id: u64,
    pub(crate) commands: PreparedCommands,
    pub(crate) standalone_next_chunk: usize,
}

pub(crate) fn row_is_zero_weight(cb: &ChangelogBatch, r: usize) -> bool {
    cb.batch.z_weights.as_ref().is_some_and(|w| w[r] == 0)
}

pub(crate) fn row_is_delete(cb: &ChangelogBatch, op_arr: Option<&UInt8Array>, r: usize) -> bool {
    cb.batch.z_weights.as_ref().is_some_and(|w| w[r] < 0)
        || cb.row_kinds.as_ref().is_some_and(|k| k[r] == RowKind::Delete as u8 || k[r] == RowKind::UpdateBefore as u8)
        || op_arr.is_some_and(|a| !a.is_null(r) && a.value(r) == 1)
}

pub(crate) fn parse_stream_op(op: &str) -> (i32, u8) {
    match op.trim() {
        "-1" | "delete" | "DELETE" | "d" | "-D" => (-1, RowKind::Delete as u8),
        "-U" => (-1, RowKind::UpdateBefore as u8),
        "+U" | "update" | "UPDATE" | "u" => (1, RowKind::UpdateAfter as u8),
        _ => (1, RowKind::Insert as u8),
    }
}

pub(crate) fn parse_xread_stream_blocks(val: RespValue) -> Result<Vec<(String, Vec<RespValue>)>, ConnectorError> {
    match val {
        RespValue::Map(pairs) => pairs
            .into_iter()
            .map(|(k, v)| {
                let name = k.as_str().ok_or_else(|| ConnectorError::Protocol("XREAD stream name not UTF-8".into()))?.to_string();
                Ok((name, v.into_array().unwrap_or_default()))
            })
            .collect(),
        RespValue::Array(items) => items
            .into_iter()
            .map(|item| {
                let mut pair = item.into_array().filter(|a| a.len() == 2)
                    .ok_or_else(|| ConnectorError::Protocol("malformed RESP2 XREAD stream item".into()))?;
                let entries = pair.pop().unwrap().into_array().unwrap_or_default();
                let name = pair[0].as_str().ok_or_else(|| ConnectorError::Protocol("XREAD stream name not UTF-8".into()))?.to_string();
                Ok((name, entries))
            })
            .collect(),
        _ => Err(ConnectorError::Protocol("unexpected RESP type for XREAD reply".into())),
    }
}

pub(crate) struct PipelineEncoder {
    cluster: bool,
    max_cmds: usize,
    max_bytes: usize,
    chunks: Vec<(Vec<u8>, usize)>,
    cur_buf: Vec<u8>,
    cur_cmds: usize,
    cluster_batch: PreparedClusterBatch,
}

impl PipelineEncoder {
    pub(crate) fn new(cluster: bool, max_cmds: usize, max_bytes: usize) -> Self {
        Self {
            cluster,
            max_cmds,
            max_bytes,
            chunks: Vec::new(),
            cur_buf: Vec::new(),
            cur_cmds: 0,
            cluster_batch: PreparedClusterBatch::default(),
        }
    }

    pub(crate) fn push(&mut self, slot: u16, args: &[&[u8]]) {
        if self.cluster {
            self.cluster_batch.push_encoded(slot, args);
            return;
        }
        let est = 16 + args.iter().map(|a| a.len() + 12).sum::<usize>();
        if self.cur_cmds > 0 && (self.cur_cmds >= self.max_cmds || self.cur_buf.len() + est > self.max_bytes) {
            self.chunks.push((std::mem::take(&mut self.cur_buf), self.cur_cmds));
            self.cur_cmds = 0;
        }
        encode_command(&mut self.cur_buf, args);
        self.cur_cmds += 1;
    }

    pub(crate) fn finish(mut self) -> PreparedCommands {
        if self.cluster {
            return PreparedCommands::Cluster(self.cluster_batch);
        }
        if self.cur_cmds > 0 {
            self.chunks.push((self.cur_buf, self.cur_cmds));
        }
        PreparedCommands::Standalone(self.chunks)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum KeySegment {
    Literal(String),
    Column(String),
}

pub(crate) fn compile_key_template(tpl: &str) -> Result<Vec<KeySegment>, ConnectorError> {
    let (mut segs, mut lit, b, mut i) = (Vec::new(), String::new(), tpl.as_bytes(), 0);
    while i < b.len() {
        if b[i] == b'{' && b.get(i + 1) == Some(&b'{') {
            lit.push('{');
            i += 2;
        } else if b[i] == b'}' && b.get(i + 1) == Some(&b'}') {
            lit.push('}');
            i += 2;
        } else if b[i] == b'{' {
            if !lit.is_empty() {
                segs.push(KeySegment::Literal(std::mem::take(&mut lit)));
            }
            let rel = tpl[i + 1..]
                .find('}')
                .ok_or_else(|| ConnectorError::InvalidInput(format!("unclosed '{{' in key_template '{tpl}'")))?;
            let col = tpl[i + 1..i + 1 + rel].trim();
            if col.is_empty() {
                return Err(ConnectorError::InvalidInput(format!("empty '{{}}' in key_template '{tpl}'")));
            }
            segs.push(KeySegment::Column(col.to_string()));
            i += rel + 2;
        } else {
            let ch = tpl[i..].chars().next().unwrap();
            lit.push(ch);
            i += ch.len_utf8();
        }
    }
    if !lit.is_empty() {
        segs.push(KeySegment::Literal(lit));
    }
    Ok(segs)
}

pub(crate) fn render_key_template(
    segs: &[KeySegment],
    rb: &RecordBatch,
    row: usize,
    out: &mut String,
) -> Result<(), ConnectorError> {
    let schema = rb.schema();
    for seg in segs {
        match seg {
            KeySegment::Literal(s) => out.push_str(s),
            KeySegment::Column(name) => {
                let ci = schema
                    .index_of(name)
                    .map_err(|_| ConnectorError::InvalidInput(format!("key_template column '{name}' missing")))?;
                if !write_arrow_cell_text(out, rb.column(ci).as_ref(), row)? {
                    return Err(ConnectorError::InvalidInput(format!(
                        "NULL value in Redis key_template column '{name}' at row {row}"
                    )));
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn key_template_to_glob(tpl: &str, table_name: &str, pk_columns: &[String]) -> String {
    if tpl.trim().is_empty() {
        return if pk_columns.len() == 1 && pk_columns[0] == "_key" {
            "*".into()
        } else {
            format!("{table_name}:*")
        };
    }
    let (mut out, b, mut i) = (String::with_capacity(tpl.len()), tpl.as_bytes(), 0);
    while i < b.len() {
        if b[i] == b'{' && b.get(i + 1) == Some(&b'{') {
            out.push('{');
            i += 2;
        } else if b[i] == b'}' && b.get(i + 1) == Some(&b'}') {
            out.push('}');
            i += 2;
        } else if b[i] == b'{' {
            if let Some(rel) = tpl[i + 1..].find('}') {
                if !out.ends_with('*') {
                    out.push('*');
                }
                i += rel + 2;
            } else {
                out.push('*');
                break;
            }
        } else {
            let ch = tpl[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    if out.is_empty() { "*".into() } else { out }
}

pub(crate) struct ExtractedFields<'a> {
    pub(crate) names: Vec<&'a [u8]>,
    pub(crate) vals: Vec<String>,
    pub(crate) null_names: Vec<&'a [u8]>,
    pub(crate) has_op: bool,
}

pub(crate) fn validate_redis_write_op(op: &SinkWriteOp<'_>, dt: RedisSinkDataType) -> Result<(), ConnectorError> {
    match op {
        SinkWriteOp::Append(_) => Ok(()),
        SinkWriteOp::Upsert { batch, changed_cols_mask } => {
            if dt == RedisSinkDataType::Stream {
                return Err(ConnectorError::InvalidInput("Redis Stream sink does not support Upsert (supports_upsert = false)".into()));
            }
            validate_redis_mask(batch, *changed_cols_mask, dt)
        }
        SinkWriteOp::DeleteByKey(_) if dt == RedisSinkDataType::Stream => {
            Err(ConnectorError::InvalidInput("Redis Stream sink does not support DeleteByKey (supports_delete_by_key = false)".into()))
        }
        SinkWriteOp::DeleteByKey(_) => Ok(()),
        SinkWriteOp::OrderedChangelog(cb) => validate_redis_mask(&cb.batch.payload, cb.changed_cols_mask.as_deref(), dt),
        _ => Err(ConnectorError::InvalidInput("unsupported SinkWriteOp for Redis sink".into())),
    }
}

fn validate_redis_mask(rb: &RecordBatch, mask: Option<&[bool]>, dt: RedisSinkDataType) -> Result<(), ConnectorError> {
    let Some(m) = mask else { return Ok(()); };
    let (ncols, has_op) = (rb.num_columns(), rb.schema().index_of(ORDERED_OP_COLUMN).is_ok());
    if m.len() != ncols && !(has_op && m.len() + 1 == ncols) {
        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
    }
    if dt != RedisSinkDataType::Hash && m.iter().any(|&c| !c) {
        return Err(ConnectorError::InvalidInput("Redis sink only supports partial-column masks when data_type = hash".into()));
    }
    Ok(())
}

pub(crate) fn extract_non_null_fields<'a>(
    rb: &'a RecordBatch, row: usize, changed_cols: Option<&[bool]>, val_buf: &mut String,
) -> Result<ExtractedFields<'a>, ConnectorError> {
    let schema = rb.schema_ref();
    let has_op_col = schema.index_of(ORDERED_OP_COLUMN).is_ok();
    let mask_excludes_op = changed_cols.is_some_and(|m| has_op_col && m.len() + 1 == rb.num_columns());
    let (mut names, mut vals, mut null_names, mut has_op, mut data_idx) =
        (Vec::with_capacity(rb.num_columns()), Vec::with_capacity(rb.num_columns()), Vec::new(), false, 0usize);
    for c in 0..rb.num_columns() {
        let name = schema.field(c).name();
        if name == ORDERED_OP_COLUMN { continue; }
        let m_idx = if mask_excludes_op { data_idx } else { c };
        data_idx += 1;
        if let Some(m) = changed_cols {
            if !*m.get(m_idx).ok_or_else(|| ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()))? {
                continue;
            }
        }
        val_buf.clear();
        if write_arrow_cell_text(val_buf, rb.column(c).as_ref(), row)? {
            if name == "_op" { has_op = true; }
            names.push(name.as_bytes());
            vals.push(val_buf.clone());
        } else {
            null_names.push(name.as_bytes());
        }
    }
    Ok(ExtractedFields { names, vals, null_names, has_op })
}

pub(crate) fn write_row_json_zero_dom(out: &mut Vec<u8>, rb: &RecordBatch, row: usize) -> Result<(), ConnectorError> {
    out.clear();
    let schema = rb.schema();
    out.push(b'{');
    let mut emitted = 0usize;
    for c in 0..rb.num_columns() {
        let name = schema.field(c).name();
        if name == ORDERED_OP_COLUMN {
            continue;
        }
        if emitted > 0 {
            out.push(b',');
        }
        write_json_escaped(out, name);
        out.push(b':');
        write_arrow_cell_json(out, rb.column(c).as_ref(), row)?;
        emitted += 1;
    }
    out.push(b'}');
    Ok(())
}

pub(crate) fn write_json_escaped(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\x08' => out.extend_from_slice(b"\\b"),
            '\x0c' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                let mut t = String::new();
                let _ = write!(&mut t, "\\u{:04x}", c as u32);
                out.extend_from_slice(t.as_bytes());
            }
            c => {
                let mut b = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
        }
    }
    out.push(b'"');
}

pub(crate) fn append_resp_cell(col: &mut ColumnBuilder, val: &RespValue) -> bool {
    match val {
        RespValue::Null => {
            col.append_null();
            true
        }
        RespValue::Boolean(b) => col.append_bool(*b),
        RespValue::Integer(n) => col.append_str(&n.to_string()),
        RespValue::Double(d) => col.append_str(&d.to_string()),
        RespValue::BulkString(b) | RespValue::VerbatimString { data: b, .. } => match col {
            ColumnBuilder::BinaryView(_) => col.append_bytes(b),
            _ => match std::str::from_utf8(b) {
                Ok(s) => col.append_str(s),
                Err(_) => {
                    col.append_null();
                    false
                }
            },
        },
        RespValue::SimpleString(s) => col.append_str(s),
        _ => {
            col.append_null();
            false
        }
    }
}

pub(crate) fn schema_col_map(schema: &SchemaRef) -> HashMap<&str, usize> {
    schema.fields().iter().enumerate().map(|(i, f)| (f.name().as_str(), i)).collect()
}

pub(crate) fn default_stream_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("_stream", DataType::Utf8View, false),
        Field::new("_payload", DataType::Utf8View, true),
    ]))
}

pub(crate) fn fallback_scan_schema(include_key: bool, pk_columns: &[String]) -> SchemaRef {
    let mut fields = Vec::new();
    if include_key {
        fields.push(Field::new("_key", DataType::Utf8View, false));
    }
    for pk in pk_columns {
        if pk != "_key" {
            fields.push(Field::new(pk, DataType::Utf8View, true));
        }
    }
    if fields.is_empty() || (fields.len() == 1 && include_key) {
        fields.push(Field::new("_value", DataType::Utf8View, true));
    }
    Arc::new(Schema::new(fields))
}
