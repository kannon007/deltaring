//! Redis / Valkey Sink Payload Encoding & Partial-Mask `OrderedChangelog` Coalescer (`redis::sink_encode`).

#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use arrow_array::{RecordBatch, UInt8Array};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, RedisSinkConfig, RedisSinkDataType, RowKind, TableId,
    ORDERED_OP_COLUMN,
};

use crate::formats::columnar::write_arrow_cell_text;

use super::cluster::hash_slot;
use super::codec::{
    extract_non_null_fields, render_key_template, row_is_delete, row_is_zero_weight,
    write_row_json_zero_dom, KeySegment, PipelineEncoder, PreparedCommands,
};

pub(crate) enum StagedOp {
    Upsert { batch: RecordBatch, changed_cols: Option<Vec<bool>> },
    DeleteByKey(RecordBatch),
    OrderedChangelog(ChangelogBatch),
}

pub(crate) struct RedisEncodeCtx<'a> {
    pub(crate) cfg: &'a RedisSinkConfig,
    pub(crate) table_id: &'a TableId,
    pub(crate) pk_columns: &'a [String],
    pub(crate) key_segments: &'a [KeySegment],
    pub(crate) is_cluster: bool,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum PartialOrdKind { UpdateBefore, UpdateAfter, Delete, Insert, NegUntyped, PosUntyped }

pub(crate) fn encode_staged_ops(
    ctx: &RedisEncodeCtx<'_>,
    txn_label: &str,
    ops: &[StagedOp],
) -> Result<(PreparedCommands, u64), ConnectorError> {
    let mut enc = PipelineEncoder::new(
        ctx.is_cluster,
        ctx.cfg.pipeline_batch.max(1),
        ctx.cfg.max_pipeline_bytes.max(1024),
    );
    let ttl_str = ctx.cfg.ttl_seconds.map(|t| t.to_string());
    let maxlen_str = ctx.cfg.stream_maxlen.map(|m| m.to_string());
    let (mut key_buf, mut val_buf, mut json_buf) =
        (String::with_capacity(64), String::with_capacity(128), Vec::with_capacity(256));
    let (mut row_seq, mut total_rows) = (0u64, 0u64);

    for op in ops {
        match op {
            StagedOp::Upsert { batch, changed_cols } => {
                check_partial_mask_data_type(ctx.cfg.data_type, changed_cols.as_deref())?;
                for r in 0..batch.num_rows() {
                    row_seq += 1;
                    encode_row(
                        ctx, &mut enc, batch, r, false, changed_cols.as_deref(), txn_label,
                        row_seq, ttl_str.as_deref(), maxlen_str.as_deref(),
                        &mut key_buf, &mut val_buf, &mut json_buf,
                    )?;
                    total_rows += 1;
                }
            }
            StagedOp::DeleteByKey(batch) => {
                for r in 0..batch.num_rows() {
                    row_seq += 1;
                    encode_row(
                        ctx, &mut enc, batch, r, true, None, txn_label, row_seq,
                        ttl_str.as_deref(), maxlen_str.as_deref(),
                        &mut key_buf, &mut val_buf, &mut json_buf,
                    )?;
                    total_rows += 1;
                }
            }
            StagedOp::OrderedChangelog(cb) => {
                let mask = cb.changed_cols_mask.as_deref();
                check_partial_mask_data_type(ctx.cfg.data_type, mask)?;
                let rb = &cb.batch.payload;
                let op_arr = rb
                    .schema()
                    .index_of(ORDERED_OP_COLUMN)
                    .ok()
                    .and_then(|i| rb.column(i).as_any().downcast_ref::<UInt8Array>());
                let has_partial = ctx.cfg.data_type == RedisSinkDataType::Hash
                    && mask.is_some_and(|m| m.iter().any(|&c| !c));
                let skip_rows = if has_partial {
                    Some(resolve_partial_ordered_skips(ctx, cb, op_arr, txn_label, row_seq)?)
                } else {
                    None
                };
                for r in 0..rb.num_rows() {
                    if !cb.batch.is_row_valid(r) || row_is_zero_weight(cb, r) { continue; }
                    row_seq += 1;
                    if skip_rows.as_ref().is_some_and(|s| s[r]) { continue; }
                    let is_del = row_is_delete(cb, op_arr, r);
                    encode_row(
                        ctx, &mut enc, rb, r, is_del, mask, txn_label, row_seq,
                        ttl_str.as_deref(), maxlen_str.as_deref(),
                        &mut key_buf, &mut val_buf, &mut json_buf,
                    )?;
                    total_rows += 1;
                }
            }
        }
    }
    Ok((enc.finish(), total_rows))
}

fn check_partial_mask_data_type(dt: RedisSinkDataType, mask: Option<&[bool]>) -> Result<(), ConnectorError> {
    if dt != RedisSinkDataType::Hash && mask.is_some_and(|m| m.iter().any(|&c| !c)) {
        return Err(ConnectorError::InvalidInput(
            "Redis sink only supports partial-column masks when data_type = hash".into(),
        ));
    }
    Ok(())
}

fn resolve_partial_ordered_skips(
    ctx: &RedisEncodeCtx<'_>,
    cb: &ChangelogBatch,
    op_arr: Option<&UInt8Array>,
    txn_label: &str,
    start_seq: u64,
) -> Result<Vec<bool>, ConnectorError> {
    let rb = &cb.batch.payload;
    let nrows = rb.num_rows();
    let mut rows: Vec<(usize, String, PartialOrdKind)> = Vec::with_capacity(nrows);
    let (mut key_buf, mut seq) = (String::with_capacity(64), start_seq);
    for r in 0..nrows {
        if !cb.batch.is_row_valid(r) || row_is_zero_weight(cb, r) { continue; }
        seq += 1;
        let is_del = row_is_delete(cb, op_arr, r);
        resolve_row_key(ctx, rb, r, is_del, txn_label, seq, &mut key_buf)?;
        let kind = match cb.row_kinds.as_ref().and_then(|rk| rk.get(r).copied()) {
            Some(k) if k == RowKind::UpdateBefore as u8 => PartialOrdKind::UpdateBefore,
            Some(k) if k == RowKind::UpdateAfter as u8 => PartialOrdKind::UpdateAfter,
            Some(k) if k == RowKind::Delete as u8 => PartialOrdKind::Delete,
            Some(k) if k == RowKind::Insert as u8 => PartialOrdKind::Insert,
            _ if is_del => PartialOrdKind::NegUntyped,
            _ => PartialOrdKind::PosUntyped,
        };
        rows.push((r, key_buf.clone(), kind));
    }
    let mut pending_ub: HashMap<&str, usize> = HashMap::new();
    for &(r, ref key, kind) in &rows {
        match kind {
            PartialOrdKind::UpdateBefore if pending_ub.insert(key.as_str(), r).is_some() => {
                return Err(ConnectorError::InvalidInput("unpaired UpdateBefore in Redis partial-mask OrderedChangelog".into()));
            }
            PartialOrdKind::UpdateAfter | PartialOrdKind::PosUntyped => { pending_ub.remove(key.as_str()); }
            PartialOrdKind::Delete | PartialOrdKind::Insert if pending_ub.contains_key(key.as_str()) => {
                return Err(ConnectorError::InvalidInput("UpdateBefore not paired with UpdateAfter in Redis partial-mask OrderedChangelog".into()));
            }
            _ => {}
        }
    }
    if !pending_ub.is_empty() {
        return Err(ConnectorError::InvalidInput("unpaired UpdateBefore in Redis partial-mask OrderedChangelog".into()));
    }
    let (mut skip, mut next_ua) = (vec![false; nrows], HashSet::new());
    for &(r, ref key, kind) in rows.iter().rev() {
        match kind {
            PartialOrdKind::UpdateAfter | PartialOrdKind::PosUntyped => { next_ua.insert(key.as_str()); }
            PartialOrdKind::UpdateBefore => { skip[r] = true; next_ua.remove(key.as_str()); }
            PartialOrdKind::Delete | PartialOrdKind::NegUntyped => if next_ua.remove(key.as_str()) { skip[r] = true; },
            PartialOrdKind::Insert => { next_ua.remove(key.as_str()); }
        }
    }
    Ok(skip)
}

#[allow(clippy::too_many_arguments)]
fn encode_row(
    ctx: &RedisEncodeCtx<'_>, enc: &mut PipelineEncoder, rb: &RecordBatch, row: usize,
    is_delete: bool, changed_cols: Option<&[bool]>, txn_label: &str, row_seq: u64,
    ttl_str: Option<&str>, maxlen_str: Option<&str>,
    key_buf: &mut String, val_buf: &mut String, json_buf: &mut Vec<u8>,
) -> Result<(), ConnectorError> {
    resolve_row_key(ctx, rb, row, is_delete, txn_label, row_seq, key_buf)?;
    let key_bytes = key_buf.as_bytes();
    let slot = hash_slot(key_bytes);
    match ctx.cfg.data_type {
        RedisSinkDataType::Hash => {
            if is_delete {
                enc.push(slot, &[b"DEL", key_bytes]);
                return Ok(());
            }
            let ef = extract_non_null_fields(rb, row, changed_cols, val_buf)?;
            if !ef.names.is_empty() || (changed_cols.is_none() && ef.null_names.is_empty()) {
                let mut args: Vec<&[u8]> = Vec::with_capacity(2 + ef.names.len() * 2);
                args.extend_from_slice(&[b"HSET", key_bytes]);
                if ef.names.is_empty() {
                    args.extend_from_slice(&[b"_empty", b""]);
                } else {
                    for (f, v) in ef.names.iter().zip(ef.vals.iter()) {
                        args.push(f);
                        args.push(v.as_bytes());
                    }
                }
                enc.push(slot, &args);
            }
            if !ef.null_names.is_empty() {
                let mut hdel_args: Vec<&[u8]> = Vec::with_capacity(2 + ef.null_names.len());
                hdel_args.extend_from_slice(&[b"HDEL", key_bytes]);
                hdel_args.extend(ef.null_names.iter().copied());
                enc.push(slot, &hdel_args);
            }
            if let Some(ttl) = ttl_str {
                enc.push(slot, &[b"EXPIRE", key_bytes, ttl.as_bytes()]);
            }
        }
        RedisSinkDataType::JsonString => {
            if is_delete {
                enc.push(slot, &[b"DEL", key_bytes]);
                return Ok(());
            }
            write_row_json_zero_dom(json_buf, rb, row)?;
            if let Some(ttl) = ttl_str {
                enc.push(slot, &[b"SET", key_bytes, json_buf.as_slice(), b"EX", ttl.as_bytes()]);
            } else {
                enc.push(slot, &[b"SET", key_bytes, json_buf.as_slice()]);
            }
        }
        RedisSinkDataType::Stream => {
            let ef = extract_non_null_fields(rb, row, None, val_buf)?;
            let mut args: Vec<&[u8]> = Vec::with_capacity(8 + ef.names.len() * 2);
            args.extend_from_slice(&[b"XADD", key_bytes]);
            if let Some(ml) = maxlen_str {
                args.extend_from_slice(&[b"MAXLEN", b"~", ml.as_bytes()]);
            }
            args.push(b"*");
            if is_delete {
                args.extend_from_slice(&[b"_op", b"-1"]);
            }
            if ef.names.is_empty() && !is_delete {
                args.extend_from_slice(&[b"_row", b"1"]);
            } else {
                for (f, v) in ef.names.iter().zip(ef.vals.iter()) {
                    if is_delete && *f == b"_op" { continue; }
                    args.push(f);
                    args.push(v.as_bytes());
                }
            }
            enc.push(slot, &args);
        }
    }
    Ok(())
}

fn resolve_row_key(
    ctx: &RedisEncodeCtx<'_>, rb: &RecordBatch, row: usize, is_delete: bool, txn_label: &str,
    row_seq: u64, out: &mut String,
) -> Result<(), ConnectorError> {
    out.clear();
    if ctx.cfg.data_type == RedisSinkDataType::Stream {
        if let Some(sk) = ctx.cfg.stream_key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            out.push_str(sk);
            return Ok(());
        }
        if !ctx.key_segments.is_empty() {
            return render_key_template(ctx.key_segments, rb, row, out);
        }
        out.push_str(&ctx.table_id.name);
        return Ok(());
    }
    if !ctx.key_segments.is_empty() {
        return render_key_template(ctx.key_segments, rb, row, out);
    }
    if !ctx.pk_columns.is_empty() {
        let schema = rb.schema();
        let pk_idx: Vec<usize> = ctx
            .pk_columns
            .iter()
            .map(|p| {
                schema.index_of(p).map_err(|_| {
                    ConnectorError::InvalidInput(format!(
                        "Redis sink pk_column '{p}' missing from batch schema"
                    ))
                })
            })
            .collect::<Result<_, _>>()?;
        if pk_idx.len() == 1 && ctx.pk_columns[0] == "_key" {
            if !write_arrow_cell_text(out, rb.column(pk_idx[0]).as_ref(), row)? {
                return Err(ConnectorError::InvalidInput(format!("NULL value in Redis '_key' column at row {row}")));
            }
        } else {
            out.push_str(&ctx.table_id.name);
            for ci in pk_idx {
                out.push(':');
                if !write_arrow_cell_text(out, rb.column(ci).as_ref(), row)? {
                    return Err(ConnectorError::InvalidInput(format!(
                        "NULL value in Redis PK column '{}' at row {row}",
                        schema.field(ci).name()
                    )));
                }
            }
        }
        return Ok(());
    }
    if is_delete {
        return Err(ConnectorError::InvalidInput(
            "Redis sink delete requires pk_columns or key_template".into(),
        ));
    }
    let _ = write!(out, "{}:{txn_label}:{row_seq}", ctx.table_id.name);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    #[test]
    fn stream_delete_overrides_user_op_insert() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("_op", DataType::Utf8, false),
        ]));
        let rb = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringArray::from(vec!["insert"])),
        ]).unwrap();
        let cfg = RedisSinkConfig {
            host: "127.0.0.1".into(), port: 6379, username: None, password: None, db: 0,
            cluster_mode: false, data_type: RedisSinkDataType::Stream, key_template: "ev:{id}".into(),
            stream_key: Some("events".into()), stream_maxlen: None, ttl_seconds: None,
            pipeline_batch: 64, max_pipeline_bytes: 65_536, drop_column_policy: Default::default(),
            require_exact_once: false, connect_timeout_ms: 100, io_timeout_ms: 100, tls: None,
        };
        let tid = TableId::new("redis", "events");
        let ctx = RedisEncodeCtx { cfg: &cfg, table_id: &tid, pk_columns: &[], key_segments: &[], is_cluster: false };
        let (cmds, rows) = encode_staged_ops(&ctx, "lbl1", &[StagedOp::DeleteByKey(rb)]).unwrap();
        assert_eq!(rows, 1);
        let PreparedCommands::Standalone(chunks) = cmds else { panic!("expected standalone") };
        let wire = String::from_utf8(chunks[0].0.clone()).unwrap();
        assert!(wire.contains("_op\r\n$2\r\n-1\r\n"), "delete must emit _op=-1: {wire:?}");
        assert!(!wire.contains("insert"), "user _op=insert must be stripped on delete: {wire:?}");
    }
}
