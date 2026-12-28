//! Transactional & Atomic Epoch Commit Helpers for Official MongoDB Sidecar Backend.

#![forbid(unsafe_code)]

use std::time::{Duration, Instant};

use bson::{doc, Bson, Document};
use deltaring_connector::{ConnectorError, TableId};
use deltaring_connectors::mongodb::bulk_write::MongoBulkOp;
use mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT;
use mongodb::{Client, ClientSession};
use tokio::runtime::Runtime;

use crate::config::SidecarMongoConfig;
use crate::extjson::{
    bulk_op_to_command_doc, check_write_errors, estimate_doc_bson_bytes, BulkCommandDoc,
    MONGO_LEDGER_COLLECTION,
};

use super::{execute_ordered_bulk_write, fits_single_mongo_txn, scrub_transport};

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
    check_write_errors(&reply, cmd_name, |m| cfg.scrub_text(m))
}

/// Executes optional truncate (`overwrite`), bulk writes, and `_deltaring_sink_commits` ledger
/// insert inside ONE multi-doc transaction on replica sets when payload fits MongoDB's txn budget
/// (`MAX_TXN_OPS` / `MAX_TXN_BYTES`), retrying `UnknownTransactionCommitResult` within `io_timeout`.
/// Falls back to ordered non-atomic `delete_many({})` + chunked idempotent writes + ledger record
/// (logging a warning) on standalone topologies or oversized epochs.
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
    overwrite: bool,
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
        if overwrite {
            eprintln!(
                "WARN: MongoDB OverwriteTable for {}.{}: falling back to non-atomic delete_many before bulkWrite (standalone or exceeds single-txn budget)",
                coll.namespace, coll.name
            );
            let target = client.database(&coll.namespace).collection::<Document>(&coll.name);
            rt.block_on(async { tokio::time::timeout(cfg.io_timeout, target.delete_many(doc! {})).await })
                .map_err(|_| ConnectorError::Transport("MongoDB overwrite delete_many timed out".into()))?
                .map_err(|e| scrub_transport(cfg, "MongoDB overwrite delete_many failed", e))?;
        }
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
            if overwrite {
                let target = client.database(&coll.namespace).collection::<Document>(&coll.name);
                tokio::time::timeout(io_timeout, target.delete_many(doc! {}).session(&mut session))
                    .await
                    .map_err(|_| ConnectorError::Transport("MongoDB txn overwrite delete_many timed out".into()))?
                    .map_err(|e| scrub_transport(cfg, "MongoDB txn overwrite delete_many failed", e))?;
            }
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
                commit_txn_with_retry(&mut session, cfg, io_timeout).await?;
                Ok(done)
            }
            Err(err) => {
                let _ = tokio::time::timeout(io_timeout, session.abort_transaction()).await;
                Err(err)
            }
        }
    })
}

fn unknown_commit_backoff(deadline: Instant, is_unknown: bool) -> Option<Duration> {
    if !is_unknown {
        return None;
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    (!rem.is_zero()).then(|| rem.min(Duration::from_millis(50)))
}

async fn commit_txn_with_retry(
    session: &mut ClientSession,
    cfg: &SidecarMongoConfig,
    io_timeout: Duration,
) -> Result<(), ConnectorError> {
    let deadline = Instant::now() + io_timeout;
    loop {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(ConnectorError::Transport("MongoDB commit_transaction timed out".into()));
        }
        match tokio::time::timeout(rem, session.commit_transaction()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => match unknown_commit_backoff(
                deadline,
                e.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT),
            ) {
                Some(backoff) => tokio::time::sleep(backoff).await,
                None => return Err(scrub_transport(cfg, "MongoDB commit_transaction failed", e)),
            },
            Err(_) => {
                return Err(ConnectorError::Transport("MongoDB commit_transaction timed out".into()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_pe_7_unknown_commit_backoff_caps_and_stops_at_deadline() {
        let now = Instant::now();
        assert_eq!(unknown_commit_backoff(now + Duration::from_secs(1), true), Some(Duration::from_millis(50)));
        let short = unknown_commit_backoff(now + Duration::from_millis(12), true).unwrap();
        assert!(short > Duration::ZERO && short <= Duration::from_millis(12));
        assert_eq!(unknown_commit_backoff(now, true), None);
        assert_eq!(unknown_commit_backoff(now + Duration::from_secs(1), false), None);
    }
}
