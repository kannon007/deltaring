//! Snapshot Split, Range Scan & Ordered Bulk Write Helpers atop Official `mongodb = "=3.6.0"`.

#![forbid(unsafe_code)]

use bson::{doc, Bson, Document};
use deltaring_connector::{ConnectorError, TableId};
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use mongodb::options::{FindOptions, Hint};
use mongodb::{Client, ClientSession};
use tokio::runtime::Runtime;

use crate::config::SidecarMongoConfig;
use crate::extjson::{
    bson_to_canonical_id, bulk_op_to_command_doc, canonical_id_to_bson, check_write_errors,
    doc_to_canonical_extjson_string, estimate_doc_bson_bytes, BulkCommandDoc,
    MONGO_LEDGER_COLLECTION,
};

const DEFAULT_BULK_MAX_OPS: usize = 1_000;
const DEFAULT_BULK_MAX_BYTES: usize = 12 * 1024 * 1024;
pub(crate) const MAX_TXN_OPS: usize = 1_000;
pub(crate) const MAX_TXN_BYTES: usize = 8 * 1024 * 1024;

/// Returns `true` when topology and payload fit inside one MongoDB multi-document transaction.
pub(crate) fn fits_single_mongo_txn(
    is_replica_set: bool,
    max_bson_object_size: usize,
    op_count: usize,
    est_bytes: usize,
) -> bool {
    let byte_cap = MAX_TXN_BYTES.min(max_bson_object_size.saturating_sub(65_536));
    is_replica_set && op_count <= MAX_TXN_OPS && est_bytes <= byte_cap
}

fn scrub_transport(cfg: &SidecarMongoConfig, context: &str, err: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::Transport(cfg.scrub_text(&format!("{context}: {err}")))
}

pub(crate) fn run_find_docs(
    rt: &Runtime,
    client: &Client,
    cfg: &SidecarMongoConfig,
    coll: &TableId,
    filter: Document,
    opts: FindOptions,
) -> Result<Vec<Document>, ConnectorError> {
    let collection = client.database(&coll.namespace).collection::<Document>(&coll.name);
    let io_timeout = cfg.io_timeout;
    rt.block_on(async {
        let mut cursor = tokio::time::timeout(io_timeout, collection.find(filter).with_options(opts))
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB find timed out".into()))?
            .map_err(|e| scrub_transport(cfg, "MongoDB find failed", e))?;
        let mut docs = Vec::new();
        while tokio::time::timeout(io_timeout, cursor.advance())
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB cursor advance timed out".into()))?
            .map_err(|e| scrub_transport(cfg, "MongoDB cursor advance failed", e))?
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
    cfg: &SidecarMongoConfig,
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
    let mut batch = run_find_docs(rt, client, cfg, coll, filter.clone(), opts)?;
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
    match run_find_docs(rt, client, cfg, coll, filter, probe_opts)?.pop() {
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
    cfg: &SidecarMongoConfig,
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
    let mut out: Vec<String> = run_find_docs(rt, client, cfg, coll, filter, opts)?
        .into_iter()
        .map(doc_to_canonical_extjson_string)
        .collect::<Result<_, _>>()?;
    if let Some(hi_v) = upper_bson {
        let eq_opts = FindOptions::builder().limit(1i64).build();
        for d in run_find_docs(rt, client, cfg, coll, doc! { "_id": hi_v }, eq_opts)? {
            out.push(doc_to_canonical_extjson_string(d)?);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn flush_write_batch(
    rt: &Runtime,
    client: &Client,
    cfg: &SidecarMongoConfig,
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
        .block_on(async { tokio::time::timeout(cfg.io_timeout, db.run_command(cmd)).await })
        .map_err(|_| ConnectorError::Transport(format!("MongoDB {cmd_name} command timed out")))?
        .map_err(|e| scrub_transport(cfg, &format!("MongoDB {cmd_name} command failed"), e))?;
    check_write_errors(&reply, cmd_name)
}

pub(crate) fn execute_ordered_bulk_write(
    rt: &Runtime,
    client: &Client,
    cfg: &SidecarMongoConfig,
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
                flush_write_batch(rt, client, cfg, coll, "delete", "deletes", &mut del)?;
                del_b = 0;
                let sz = estimate_doc_bson_bytes(&d);
                if !upd.is_empty() && (upd.len() >= DEFAULT_BULK_MAX_OPS || upd_b + sz > max_bytes) {
                    flush_write_batch(rt, client, cfg, coll, "update", "updates", &mut upd)?;
                    upd_b = 0;
                }
                upd_b += sz;
                upd.push(d);
                done += 1;
            }
            BulkCommandDoc::Delete(d) => {
                flush_write_batch(rt, client, cfg, coll, "update", "updates", &mut upd)?;
                upd_b = 0;
                let sz = estimate_doc_bson_bytes(&d);
                if !del.is_empty() && (del.len() >= DEFAULT_BULK_MAX_OPS || del_b + sz > max_bytes) {
                    flush_write_batch(rt, client, cfg, coll, "delete", "deletes", &mut del)?;
                    del_b = 0;
                }
                del_b += sz;
                del.push(d);
                done += 1;
            }
        }
    }
    flush_write_batch(rt, client, cfg, coll, "update", "updates", &mut upd)?;
    flush_write_batch(rt, client, cfg, coll, "delete", "deletes", &mut del)?;
    Ok(done)
}

async fn flush_write_batch_tx(
    client: &Client,
    cfg: &SidecarMongoConfig,
    session: &mut ClientSession,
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
    let reply = tokio::time::timeout(cfg.io_timeout, db.run_command(cmd).session(&mut *session))
        .await
        .map_err(|_| ConnectorError::Transport(format!("MongoDB txn {cmd_name} command timed out")))?
        .map_err(|e| scrub_transport(cfg, &format!("MongoDB txn {cmd_name} command failed"), e))?;
    check_write_errors(&reply, cmd_name)
}

/// Executes bulk writes + `_deltaring_sink_commits` ledger insert inside ONE multi-doc transaction
/// on replica sets when payload fits MongoDB's txn budget, falling back to chunked idempotent
/// writes + ledger record on standalone topologies or oversized epochs.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_epoch_atomic_ops(
    rt: &Runtime,
    client: &Client,
    cfg: &SidecarMongoConfig,
    is_replica_set: bool,
    max_bson_object_size: usize,
    coll: &TableId,
    db_name: &str,
    scoped_label: &str,
    ops: &[MongoBulkOp],
) -> Result<u64, ConnectorError> {
    let mut cmds = Vec::with_capacity(ops.len());
    let (mut op_count, mut est_bytes) = (0usize, 0usize);
    for op in ops {
        let c = bulk_op_to_command_doc(op)?;
        match &c {
            BulkCommandDoc::Update(d) | BulkCommandDoc::Delete(d) => {
                op_count += 1;
                est_bytes = est_bytes.saturating_add(estimate_doc_bson_bytes(d));
                cmds.push(c);
            }
            BulkCommandDoc::NoOp => {}
        }
    }

    if !fits_single_mongo_txn(is_replica_set, max_bson_object_size, op_count, est_bytes) {
        let done = execute_ordered_bulk_write(rt, client, cfg, max_bson_object_size, coll, ops)?;
        let ledger = client.database(db_name).collection::<Document>(MONGO_LEDGER_COLLECTION);
        rt.block_on(async {
            tokio::time::timeout(
                cfg.io_timeout,
                ledger
                    .replace_one(doc! { "_id": scoped_label }, doc! { "_id": scoped_label, "committed": true })
                    .upsert(true),
            )
            .await
        })
        .map_err(|_| ConnectorError::Transport("MongoDB ledger commit timed out".into()))?
        .map_err(|e| scrub_transport(cfg, "MongoDB ledger commit failed", e))?;
        return Ok(done);
    }

    let io_timeout = cfg.io_timeout;
    rt.block_on(async {
        let mut session = tokio::time::timeout(io_timeout, client.start_session())
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB start_session timed out".into()))?
            .map_err(|e| scrub_transport(cfg, "MongoDB start_session failed", e))?;
        tokio::time::timeout(io_timeout, session.start_transaction())
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB start_transaction timed out".into()))?
            .map_err(|e| scrub_transport(cfg, "MongoDB start_transaction failed", e))?;

        let tx_res: Result<u64, ConnectorError> = async {
            let (mut upd, mut del, mut done) = (Vec::new(), Vec::new(), 0u64);
            for cmd in cmds {
                match cmd {
                    BulkCommandDoc::Update(d) => {
                        flush_write_batch_tx(client, cfg, &mut session, coll, "delete", "deletes", &mut del).await?;
                        upd.push(d);
                        done += 1;
                    }
                    BulkCommandDoc::Delete(d) => {
                        flush_write_batch_tx(client, cfg, &mut session, coll, "update", "updates", &mut upd).await?;
                        del.push(d);
                        done += 1;
                    }
                    BulkCommandDoc::NoOp => {}
                }
            }
            flush_write_batch_tx(client, cfg, &mut session, coll, "update", "updates", &mut upd).await?;
            flush_write_batch_tx(client, cfg, &mut session, coll, "delete", "deletes", &mut del).await?;
            let ledger = client.database(db_name).collection::<Document>(MONGO_LEDGER_COLLECTION);
            tokio::time::timeout(
                io_timeout,
                ledger
                    .replace_one(doc! { "_id": scoped_label }, doc! { "_id": scoped_label, "committed": true })
                    .upsert(true)
                    .session(&mut session),
            )
            .await
            .map_err(|_| ConnectorError::Transport("MongoDB txn ledger commit timed out".into()))?
            .map_err(|e| scrub_transport(cfg, "MongoDB txn ledger commit failed", e))?;
            Ok(done)
        }
        .await;

        match tx_res {
            Ok(done) => {
                tokio::time::timeout(io_timeout, session.commit_transaction())
                    .await
                    .map_err(|_| ConnectorError::Transport("MongoDB commit_transaction timed out".into()))?
                    .map_err(|e| scrub_transport(cfg, "MongoDB commit_transaction failed", e))?;
                Ok(done)
            }
            Err(err) => {
                let _ = tokio::time::timeout(io_timeout, session.abort_transaction()).await;
                Err(err)
            }
        }
    })
}
