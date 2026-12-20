//! Snapshot Split, Range Scan & Ordered Bulk Write Helpers atop Official `mongodb = "=3.6.0"`.

#![forbid(unsafe_code)]

use std::time::Duration;

use bson::{doc, Bson, Document};
use deltaring_connector::{redact_secrets, ConnectorError, TableId};
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use mongodb::options::{FindOptions, Hint};
use mongodb::Client;
use tokio::runtime::Runtime;

use crate::extjson::{
    bson_to_canonical_id, bulk_op_to_command_doc, canonical_id_to_bson, check_write_errors,
    doc_to_canonical_extjson_string, estimate_doc_bson_bytes, BulkCommandDoc,
};

const DEFAULT_BULK_MAX_OPS: usize = 1_000;
const DEFAULT_BULK_MAX_BYTES: usize = 12 * 1024 * 1024;

fn scrub_transport(password: Option<&str>, context: &str, err: impl std::fmt::Display) -> ConnectorError {
    let refs: Vec<&str> = password.into_iter().collect();
    ConnectorError::Transport(redact_secrets(&format!("{context}: {err}"), &refs))
}

pub(crate) fn run_find_docs(
    rt: &Runtime,
    client: &Client,
    password: Option<&str>,
    io_timeout: Duration,
    coll: &TableId,
    filter: Document,
    opts: FindOptions,
) -> Result<Vec<Document>, ConnectorError> {
    let collection = client.database(&coll.namespace).collection::<Document>(&coll.name);
    rt.block_on(async {
        let mut cursor = tokio::time::timeout(io_timeout, collection.find(filter).with_options(opts))
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB find timed out".into()))?
            .map_err(|e| scrub_transport(password, "MongoDB find failed", e))?;
        let mut docs = Vec::new();
        while tokio::time::timeout(io_timeout, cursor.advance())
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB cursor advance timed out".into()))?
            .map_err(|e| scrub_transport(password, "MongoDB cursor advance failed", e))?
        {
            let d = cursor
                .deserialize_current()
                .map_err(|e| ConnectorError::Protocol(format!("BSON decode error: {e}")))?;
            docs.push(d);
        }
        Ok(docs)
    })
}

pub(crate) fn find_next_id_bound(
    rt: &Runtime,
    client: &Client,
    password: Option<&str>,
    io_timeout: Duration,
    coll: &TableId,
    after_id: Option<&str>,
    target_rows: usize,
) -> Result<(Option<String>, bool), ConnectorError> {
    let (filter, min_bound) = match after_id {
        Some(lo) => {
            let v = canonical_id_to_bson(lo)?;
            (doc! { "_id": { "$ne": v.clone() } }, Some(doc! { "_id": v }))
        }
        None => (doc! {}, None),
    };
    let hint = min_bound.as_ref().map(|_| Hint::Keys(doc! { "_id": 1i32 }));
    let opts = FindOptions::builder()
        .projection(doc! { "_id": 1i32 })
        .sort(doc! { "_id": 1i32 })
        .skip((target_rows.max(1) - 1) as u64)
        .limit(2i64)
        .hint(hint.clone())
        .min(min_bound.clone())
        .build();
    let mut batch = run_find_docs(rt, client, password, io_timeout, coll, filter.clone(), opts)?;
    if !batch.is_empty() {
        let has_more = batch.len() >= 2;
        let id = batch
            .remove(0)
            .remove("_id")
            .and_then(bson_to_canonical_id)
            .ok_or_else(|| ConnectorError::Protocol("MongoDB split doc missing valid _id".into()))?;
        return Ok((Some(id), has_more));
    }

    let probe_opts = FindOptions::builder()
        .projection(doc! { "_id": 1i32 })
        .sort(doc! { "_id": 1i32 })
        .limit(1i64)
        .hint(hint)
        .min(min_bound)
        .build();
    match run_find_docs(rt, client, password, io_timeout, coll, filter, probe_opts)?.pop() {
        Some(mut d) => {
            let id = d
                .remove("_id")
                .and_then(bson_to_canonical_id)
                .ok_or_else(|| ConnectorError::Protocol("MongoDB tail doc missing valid _id".into()))?;
            Ok((Some(id), false))
        }
        None => Ok((None, false)),
    }
}

pub(crate) fn scan_collection_id_range(
    rt: &Runtime,
    client: &Client,
    password: Option<&str>,
    io_timeout: Duration,
    coll: &TableId,
    lower_excl: Option<&str>,
    upper_incl: Option<&str>,
) -> Result<Vec<String>, ConnectorError> {
    let (filter, min_b) = match lower_excl {
        Some(lo) => {
            let v = canonical_id_to_bson(lo)?;
            (doc! { "_id": { "$ne": v.clone() } }, Some(doc! { "_id": v }))
        }
        None => (doc! {}, None),
    };
    let upper_bson = upper_incl.map(canonical_id_to_bson).transpose()?;
    let max_b = upper_bson.as_ref().map(|v| doc! { "_id": v.clone() });
    let hint = (min_b.is_some() || max_b.is_some()).then(|| Hint::Keys(doc! { "_id": 1i32 }));
    let opts = FindOptions::builder()
        .sort(doc! { "_id": 1i32 })
        .hint(hint)
        .min(min_b)
        .max(max_b)
        .build();
    let mut out: Vec<String> = run_find_docs(rt, client, password, io_timeout, coll, filter, opts)?
        .into_iter()
        .map(doc_to_canonical_extjson_string)
        .collect::<Result<_, _>>()?;
    if let Some(hi_v) = upper_bson {
        let eq_opts = FindOptions::builder().limit(1i64).build();
        for d in run_find_docs(rt, client, password, io_timeout, coll, doc! { "_id": hi_v }, eq_opts)? {
            out.push(doc_to_canonical_extjson_string(d)?);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn flush_write_batch(
    rt: &Runtime,
    client: &Client,
    password: Option<&str>,
    io_timeout: Duration,
    coll: &TableId,
    cmd_name: &str,
    list_key: &str,
    docs: &mut Vec<Document>,
) -> Result<(), ConnectorError> {
    if docs.is_empty() {
        return Ok(());
    }
    let bson_items: Vec<Bson> = docs.drain(..).map(Bson::Document).collect();
    let mut cmd = Document::new();
    cmd.insert(cmd_name, &coll.name);
    cmd.insert("ordered", true);
    cmd.insert(list_key, bson_items);
    let db = client.database(&coll.namespace);
    let reply = rt
        .block_on(async { tokio::time::timeout(io_timeout, db.run_command(cmd)).await })
        .map_err(|_| ConnectorError::Transport(format!("MongoDB {cmd_name} command timed out")))?
        .map_err(|e| scrub_transport(password, &format!("MongoDB {cmd_name} command failed"), e))?;
    check_write_errors(&reply, cmd_name)
}

pub(crate) fn execute_ordered_bulk_write(
    rt: &Runtime,
    client: &Client,
    password: Option<&str>,
    io_timeout: Duration,
    max_bson_object_size: usize,
    coll: &TableId,
    ops: &[MongoBulkOp],
) -> Result<u64, ConnectorError> {
    let max_bytes = DEFAULT_BULK_MAX_BYTES.min(max_bson_object_size.saturating_sub(4096));
    let (mut upd, mut del, mut upd_b, mut del_b, mut done) = (Vec::new(), Vec::new(), 0usize, 0usize, 0u64);
    for op in ops {
        match bulk_op_to_command_doc(op)? {
            BulkCommandDoc::NoOp => {}
            BulkCommandDoc::Update(d) => {
                flush_write_batch(rt, client, password, io_timeout, coll, "delete", "deletes", &mut del)?;
                del_b = 0;
                let sz = estimate_doc_bson_bytes(&d);
                if !upd.is_empty() && (upd.len() >= DEFAULT_BULK_MAX_OPS || upd_b + sz > max_bytes) {
                    flush_write_batch(rt, client, password, io_timeout, coll, "update", "updates", &mut upd)?;
                    upd_b = 0;
                }
                upd_b += sz;
                upd.push(d);
                done += 1;
            }
            BulkCommandDoc::Delete(d) => {
                flush_write_batch(rt, client, password, io_timeout, coll, "update", "updates", &mut upd)?;
                upd_b = 0;
                let sz = estimate_doc_bson_bytes(&d);
                if !del.is_empty() && (del.len() >= DEFAULT_BULK_MAX_OPS || del_b + sz > max_bytes) {
                    flush_write_batch(rt, client, password, io_timeout, coll, "delete", "deletes", &mut del)?;
                    del_b = 0;
                }
                del_b += sz;
                del.push(d);
                done += 1;
            }
        }
    }
    flush_write_batch(rt, client, password, io_timeout, coll, "update", "updates", &mut upd)?;
    flush_write_batch(rt, client, password, io_timeout, coll, "delete", "deletes", &mut del)?;
    Ok(done)
}
