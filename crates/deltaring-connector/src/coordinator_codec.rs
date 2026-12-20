//! Binary Spill Codecs for [`crate::coordinator::VoqCoordinator`] (`cdc_txn_spill` & `voq_backlog`).
//!
//! Uses unbounded local spill framing (`usize::MAX`) and native Arrow IPC schema serialization so
//! arbitrarily large batches, all Arrow `DataType`s, and `Schema::metadata` round-trip losslessly.

use std::collections::BTreeMap;
use std::io::Cursor;

use arrow_buffer::ScalarBuffer;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use serde::{Deserialize, Serialize};

use crate::bridges::ipc_sidecar::{SidecarFrame, SidecarFrameReader, SidecarFrameWriter};
use crate::coordinator::PriorSafeMark;
use crate::model::{ChangelogBatch, ConnectorError, OpaqueCursor, TableId, TableSpec};

const TAG_TXN_DATA: u8 = 0;
const TAG_TXN_TRUNCATE: u8 = 1;
const TAG_TXN_SCHEMA_CHANGED: u8 = 2;

const TAG_VOQ_DATA: u8 = 10;
const TAG_VOQ_TRUNCATE: u8 = 11;
const TAG_VOQ_SCHEMA_CHANGED: u8 = 12;

pub(crate) struct StagedTxnItem {
    pub(crate) subxid: Option<u64>,
    pub(crate) approx_bytes: usize,
    pub(crate) op: StagedTxnOp,
}

pub(crate) enum StagedTxnOp {
    Data {
        table: TableId,
        cursor: OpaqueCursor,
        batch: Box<ChangelogBatch>,
    },
    Truncate {
        tables: Vec<TableId>,
    },
    SchemaChanged {
        table: TableId,
        new_spec: TableSpec,
    },
}

pub(crate) enum SpilledVoqPayload {
    Data(OpaqueCursor, Box<ChangelogBatch>),
    Truncated(OpaqueCursor),
    SchemaChanged(TableSpec, OpaqueCursor),
}

#[derive(Serialize, Deserialize)]
struct TableSpecMetaEnvelope {
    id: TableId,
    pk_columns: Vec<String>,
    partition_columns: Vec<String>,
    sink_properties: BTreeMap<String, String>,
    ipc_schema_bytes: Vec<u8>,
}

fn encode_table_spec_ipc(spec: &TableSpec) -> Result<Vec<u8>, ConnectorError> {
    let mut ipc_buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut ipc_buf, spec.schema.as_ref())
        .map_err(|e| ConnectorError::Protocol(format!("IPC schema encode: {e}")))?;
    writer
        .finish()
        .map_err(|e| ConnectorError::Protocol(format!("IPC schema finish: {e}")))?;
    let env = TableSpecMetaEnvelope {
        id: spec.id.clone(),
        pk_columns: spec.pk_columns.clone(),
        partition_columns: spec.partition_columns.clone(),
        sink_properties: spec.properties.clone(),
        ipc_schema_bytes: ipc_buf,
    };
    serde_json::to_vec(&env).map_err(|e| ConnectorError::Protocol(format!("encode TableSpec: {e}")))
}

fn decode_table_spec_ipc(raw: &[u8]) -> Result<TableSpec, ConnectorError> {
    let env: TableSpecMetaEnvelope = serde_json::from_slice(raw)
        .map_err(|e| ConnectorError::Protocol(format!("decode TableSpec: {e}")))?;
    let reader = StreamReader::try_new(Cursor::new(&env.ipc_schema_bytes), None)
        .map_err(|e| ConnectorError::Protocol(format!("IPC schema decode: {e}")))?;
    let mut spec = TableSpec::new(env.id, reader.schema(), env.pk_columns);
    spec.partition_columns = env.partition_columns;
    spec.properties = env.sink_properties;
    Ok(spec)
}

pub(crate) fn txn_key(xid: u64, seq: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&xid.to_be_bytes());
    out[8..].copy_from_slice(&seq.to_be_bytes());
    out
}

pub(crate) fn voq_key(table_ord: u32, seq: u64) -> [u8; 12] {
    let mut out = [0u8; 12];
    out[..4].copy_from_slice(&table_ord.to_be_bytes());
    out[4..].copy_from_slice(&seq.to_be_bytes());
    out
}

fn write_opt_prior_mark(buf: &mut Vec<u8>, prior: &PriorSafeMark) {
    match prior {
        Some((seq, c)) => {
            buf.push(1);
            buf.extend_from_slice(&seq.to_le_bytes());
            let w = c.encode_wire();
            buf.extend_from_slice(&(w.len() as u32).to_le_bytes());
            buf.extend_from_slice(&w);
        }
        None => buf.push(0),
    }
}

fn read_u32(data: &[u8], p: &mut usize) -> Result<usize, ConnectorError> {
    if *p + 4 > data.len() { return Err(ConnectorError::Protocol("truncated spilled u32".into())); }
    let v = u32::from_le_bytes(data[*p..*p + 4].try_into().expect("4B")) as usize;
    *p += 4;
    Ok(v)
}

fn read_opt_prior_mark(data: &[u8], p: &mut usize) -> Result<PriorSafeMark, ConnectorError> {
    if *p >= data.len() { return Err(ConnectorError::Protocol("truncated opt cursor tag".into())); }
    let tag = data[*p];
    *p += 1;
    if tag == 0 { return Ok(None); }
    if *p + 8 > data.len() { return Err(ConnectorError::Protocol("truncated prior seq".into())); }
    let seq = u64::from_le_bytes(data[*p..*p + 8].try_into().expect("8B"));
    *p += 8;
    let len = read_u32(data, p)?;
    if *p + len > data.len() { return Err(ConnectorError::Protocol("truncated opt cursor body".into())); }
    let cur = OpaqueCursor::decode_wire(&data[*p..*p + len])?;
    *p += len;
    Ok(Some((seq, cur)))
}

pub(crate) fn encode_spilled_changelog(
    cur: &OpaqueCursor,
    cb: &ChangelogBatch,
) -> Result<Vec<u8>, ConnectorError> {
    let mut buf = Vec::new();
    let cur_wire = cur.encode_wire();
    buf.extend_from_slice(&(cur_wire.len() as u32).to_le_bytes());
    buf.extend_from_slice(&cur_wire);

    match &cb.row_kinds {
        Some(rk) => {
            buf.push(1);
            buf.extend_from_slice(&(rk.len() as u32).to_le_bytes());
            buf.extend_from_slice(rk.as_ref());
        }
        None => buf.push(0),
    }
    match &cb.changed_cols_mask {
        Some(mask) => {
            buf.push(1);
            buf.extend_from_slice(&(mask.len() as u32).to_le_bytes());
            for &b in mask {
                buf.push(u8::from(b));
            }
        }
        None => buf.push(0),
    }

    let mut writer = SidecarFrameWriter::with_max_frame_bytes(&mut buf, usize::MAX);
    writer
        .write_batch(&cb.batch)
        .map_err(|e| ConnectorError::Protocol(format!("spill encode failed: {e}")))?;
    Ok(buf)
}

pub(crate) fn decode_spilled_changelog(
    raw: &[u8],
) -> Result<(OpaqueCursor, ChangelogBatch), ConnectorError> {
    let mut pos = 0usize;
    let c_len = read_u32(raw, &mut pos)?;
    if pos + c_len > raw.len() {
        return Err(ConnectorError::Protocol("truncated spilled cursor".into()));
    }
    let cur = OpaqueCursor::decode_wire(&raw[pos..pos + c_len])?;
    pos += c_len;

    if pos >= raw.len() {
        return Err(ConnectorError::Protocol("truncated spilled row_kinds tag".into()));
    }
    let rk_tag = raw[pos];
    pos += 1;
    let row_kinds = if rk_tag == 1 {
        let len = read_u32(raw, &mut pos)?;
        if pos + len > raw.len() {
            return Err(ConnectorError::Protocol("truncated spilled row_kinds".into()));
        }
        let sb = ScalarBuffer::from(raw[pos..pos + len].to_vec());
        pos += len;
        Some(sb)
    } else {
        None
    };

    if pos >= raw.len() {
        return Err(ConnectorError::Protocol("truncated spilled changed_cols tag".into()));
    }
    let mask_tag = raw[pos];
    pos += 1;
    let changed_cols_mask = if mask_tag == 1 {
        let len = read_u32(raw, &mut pos)?;
        if pos + len > raw.len() {
            return Err(ConnectorError::Protocol("truncated spilled changed_cols".into()));
        }
        let m: Vec<bool> = raw[pos..pos + len].iter().map(|&b| b != 0).collect();
        pos += len;
        Some(m)
    } else {
        None
    };

    let mut reader = SidecarFrameReader::with_max_frame_bytes(Cursor::new(&raw[pos..]), usize::MAX);
    match reader
        .read_frame()
        .map_err(|e| ConnectorError::Protocol(format!("spill decode failed: {e}")))?
    {
        Some(SidecarFrame::Batch(qb)) => Ok((
            cur,
            ChangelogBatch { batch: qb, row_kinds, changed_cols_mask },
        )),
        _ => Err(ConnectorError::Protocol("expected spilled SidecarFrame::Batch".into())),
    }
}

pub(crate) fn encode_spilled_voq_item(
    prior_safe: &PriorSafeMark,
    item: &SpilledVoqPayload,
) -> Result<Vec<u8>, ConnectorError> {
    let mut out = Vec::new();
    match item {
        SpilledVoqPayload::Data(cur, cb) => {
            out.push(TAG_VOQ_DATA);
            write_opt_prior_mark(&mut out, prior_safe);
            out.extend_from_slice(&encode_spilled_changelog(cur, cb)?);
        }
        SpilledVoqPayload::Truncated(cur) => {
            out.push(TAG_VOQ_TRUNCATE);
            write_opt_prior_mark(&mut out, prior_safe);
            out.extend_from_slice(&cur.encode_wire());
        }
        SpilledVoqPayload::SchemaChanged(spec, cur) => {
            out.push(TAG_VOQ_SCHEMA_CHANGED);
            write_opt_prior_mark(&mut out, prior_safe);
            let cw = cur.encode_wire();
            out.extend_from_slice(&(cw.len() as u32).to_le_bytes());
            out.extend_from_slice(&cw);
            out.extend_from_slice(&encode_table_spec_ipc(spec)?);
        }
    }
    Ok(out)
}

pub(crate) fn decode_spilled_voq_prior(raw: &[u8]) -> Result<PriorSafeMark, ConnectorError> {
    let Some((_, rest)) = raw.split_first() else { return Err(ConnectorError::Protocol("empty spilled VOQ item".into())); };
    read_opt_prior_mark(rest, &mut 0)
}

pub(crate) fn decode_spilled_voq_item(
    raw: &[u8],
) -> Result<(PriorSafeMark, SpilledVoqPayload), ConnectorError> {
    let Some((&tag, rest)) = raw.split_first() else {
        return Err(ConnectorError::Protocol("empty spilled VOQ item".into()));
    };
    let mut pos = 0usize;
    let prior_safe = read_opt_prior_mark(rest, &mut pos)?;
    let tail = &rest[pos..];
    let payload = match tag {
        TAG_VOQ_DATA => {
            let (cur, cb) = decode_spilled_changelog(tail)?;
            SpilledVoqPayload::Data(cur, Box::new(cb))
        }
        TAG_VOQ_TRUNCATE => SpilledVoqPayload::Truncated(OpaqueCursor::decode_wire(tail)?),
        TAG_VOQ_SCHEMA_CHANGED => {
            let mut p2 = 0usize;
            let clen = read_u32(tail, &mut p2)?;
            if p2 + clen > tail.len() {
                return Err(ConnectorError::Protocol("truncated VOQ SchemaChanged cursor".into()));
            }
            let cur = OpaqueCursor::decode_wire(&tail[p2..p2 + clen])?;
            let spec = decode_table_spec_ipc(&tail[p2 + clen..])?;
            SpilledVoqPayload::SchemaChanged(spec, cur)
        }
        other => return Err(ConnectorError::Protocol(format!("unknown VOQ item tag {other}"))),
    };
    Ok((prior_safe, payload))
}

pub(crate) fn encode_staged_txn_op(op: &StagedTxnOp) -> Result<Vec<u8>, ConnectorError> {
    match op {
        StagedTxnOp::Data { table, cursor, batch } => {
            let t_json = serde_json::to_vec(table)
                .map_err(|e| ConnectorError::Protocol(format!("serialize TableId: {e}")))?;
            let body = encode_spilled_changelog(cursor, batch)?;
            let mut out = Vec::with_capacity(1 + 4 + t_json.len() + body.len());
            out.push(TAG_TXN_DATA);
            out.extend_from_slice(&(t_json.len() as u32).to_le_bytes());
            out.extend_from_slice(&t_json);
            out.extend_from_slice(&body);
            Ok(out)
        }
        StagedTxnOp::Truncate { tables } => {
            let t_json = serde_json::to_vec(tables)
                .map_err(|e| ConnectorError::Protocol(format!("serialize Truncate tables: {e}")))?;
            let mut out = Vec::with_capacity(1 + t_json.len());
            out.push(TAG_TXN_TRUNCATE);
            out.extend_from_slice(&t_json);
            Ok(out)
        }
        StagedTxnOp::SchemaChanged { table, new_spec } => {
            let spec_bytes = encode_table_spec_ipc(new_spec)?;
            let wire = (table, spec_bytes);
            let json = serde_json::to_vec(&wire)
                .map_err(|e| ConnectorError::Protocol(format!("serialize SchemaChanged: {e}")))?;
            let mut out = Vec::with_capacity(1 + json.len());
            out.push(TAG_TXN_SCHEMA_CHANGED);
            out.extend_from_slice(&json);
            Ok(out)
        }
    }
}

pub(crate) fn decode_staged_txn_op(raw: &[u8]) -> Result<StagedTxnOp, ConnectorError> {
    let Some((&tag, rest)) = raw.split_first() else {
        return Err(ConnectorError::Protocol("empty spilled txn op".into()));
    };
    match tag {
        TAG_TXN_DATA => {
            if rest.len() < 4 {
                return Err(ConnectorError::Protocol("truncated spilled txn Data header".into()));
            }
            let t_len = u32::from_le_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
            if rest.len() < 4 + t_len {
                return Err(ConnectorError::Protocol("truncated spilled TableId".into()));
            }
            let table: TableId = serde_json::from_slice(&rest[4..4 + t_len])
                .map_err(|e| ConnectorError::Protocol(format!("deserialize TableId: {e}")))?;
            let (cursor, cb) = decode_spilled_changelog(&rest[4 + t_len..])?;
            Ok(StagedTxnOp::Data { table, cursor, batch: Box::new(cb) })
        }
        TAG_TXN_TRUNCATE => {
            let tables: Vec<TableId> = serde_json::from_slice(rest).map_err(|e| {
                ConnectorError::Protocol(format!("deserialize Truncate tables: {e}"))
            })?;
            Ok(StagedTxnOp::Truncate { tables })
        }
        TAG_TXN_SCHEMA_CHANGED => {
            let (table, spec_bytes): (TableId, Vec<u8>) = serde_json::from_slice(rest)
                .map_err(|e| ConnectorError::Protocol(format!("deserialize SchemaChanged: {e}")))?;
            Ok(StagedTxnOp::SchemaChanged { table, new_spec: decode_table_spec_ipc(&spec_bytes)? })
        }
        other => Err(ConnectorError::Protocol(format!("unknown spilled txn op tag {other}"))),
    }
}

pub(crate) fn encode_staged_txn_item(
    subxid: Option<u64>,
    op: &StagedTxnOp,
) -> Result<Vec<u8>, ConnectorError> {
    let body = encode_staged_txn_op(op)?;
    let mut out = Vec::with_capacity(9 + body.len());
    match subxid {
        Some(s) => {
            out.push(1);
            out.extend_from_slice(&s.to_le_bytes());
        }
        None => out.push(0),
    }
    out.extend_from_slice(&body);
    Ok(out)
}

pub(crate) fn decode_staged_txn_item(raw: &[u8]) -> Result<(Option<u64>, StagedTxnOp), ConnectorError> {
    let Some((&flag, rest)) = raw.split_first() else {
        return Err(ConnectorError::Protocol("empty spilled txn item".into()));
    };
    let (subxid, tail) = match flag {
        0 => (None, rest),
        1 => {
            if rest.len() < 8 {
                return Err(ConnectorError::Protocol("truncated spilled subxid".into()));
            }
            let s = u64::from_le_bytes(rest[..8].try_into().expect("8B"));
            (Some(s), &rest[8..])
        }
        other => return Err(ConnectorError::Protocol(format!("invalid spilled subxid flag {other}"))),
    };
    Ok((subxid, decode_staged_txn_op(tail)?))
}
