//! Dedicated OS I/O worker thread driving `slatedb::Db` commands synchronously.

#![forbid(unsafe_code)]

use std::ops::Bound;
use std::sync::{mpsc, Arc};

use deltaring_core::CoreError;
use object_store::ObjectStore;
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::{Db, WriteBatch};
use tokio::runtime::Builder as RtBuilder;

use crate::mode_b::KvPairs;

pub(crate) fn map_slate_err(ctx: &str, err: impl std::fmt::Display) -> CoreError {
    CoreError::StateStore(format!("slatedb {ctx}: {err}"))
}

pub(crate) enum SlateCmd {
    Get {
        key: Vec<u8>,
        reply: mpsc::SyncSender<Result<Option<Vec<u8>>, CoreError>>,
    },
    MultiGet {
        keys: Vec<Vec<u8>>,
        reply: mpsc::SyncSender<Result<Vec<Option<Vec<u8>>>, CoreError>>,
    },
    ScanRangePage {
        lower: Bound<Vec<u8>>,
        upper: Bound<Vec<u8>>,
        max_items: usize,
        max_bytes: usize,
        keys_only: bool,
        reply: mpsc::SyncSender<Result<(KvPairs, bool), CoreError>>,
    },
    WriteAtomic {
        ops: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        reply: mpsc::SyncSender<Result<(), CoreError>>,
    },
    Flush {
        reply: mpsc::SyncSender<Result<(), CoreError>>,
    },
    Close {
        reply: mpsc::SyncSender<()>,
    },
}

pub(crate) fn run_slatedb_worker(
    path: String,
    object_store: Arc<dyn ObjectStore>,
    db_cache: Arc<FoyerCache>,
    init_tx: mpsc::SyncSender<Result<(), CoreError>>,
    rx: mpsc::Receiver<SlateCmd>,
) {
    let runtime = match RtBuilder::new_multi_thread().worker_threads(2).enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            let _ = init_tx.send(Err(map_slate_err("build tokio runtime", e)));
            return;
        }
    };
    let db = match runtime.block_on(Db::builder(path, object_store).with_db_cache(db_cache, 0).build()) {
        Ok(db) => db,
        Err(e) => {
            let _ = init_tx.send(Err(map_slate_err("open db", e)));
            return;
        }
    };
    if init_tx.send(Ok(())).is_err() {
        let _ = runtime.block_on(db.close());
        return;
    }

    loop {
        match rx.recv() {
            Ok(SlateCmd::Get { key, reply }) => {
                let res = runtime
                    .block_on(db.get(&key))
                    .map(|opt| opt.map(|b| b.to_vec()))
                    .map_err(|e| map_slate_err("get", e));
                let _ = reply.send(res);
            }
            Ok(SlateCmd::MultiGet { keys, reply }) => {
                let res = runtime.block_on(async {
                    let mut out = Vec::with_capacity(keys.len());
                    for k in &keys {
                        let val = db.get(k).await.map_err(|e| map_slate_err("multi_get", e))?;
                        out.push(val.map(|b| b.to_vec()));
                    }
                    Ok(out)
                });
                let _ = reply.send(res);
            }
            Ok(SlateCmd::ScanRangePage { lower, upper, max_items, max_bytes, keys_only, reply }) => {
                let res = runtime.block_on(async {
                    let mut iter = db
                        .scan((lower, upper))
                        .await
                        .map_err(|e| map_slate_err("scan", e))?;
                    let (mut out, mut bytes, mut has_more) = (Vec::new(), 0usize, false);
                    while let Some(kv) = iter.next().await.map_err(|e| map_slate_err("scan next", e))? {
                        let vlen = if keys_only { 0 } else { kv.value.len() };
                        let eb = kv.key.len().saturating_add(vlen);
                        if out.len() >= max_items
                            || (!out.is_empty() && bytes.saturating_add(eb) > max_bytes)
                        {
                            has_more = true;
                            break;
                        }
                        bytes = bytes.saturating_add(eb);
                        let val = if keys_only { Vec::new() } else { kv.value.to_vec() };
                        out.push((kv.key.to_vec(), val));
                    }
                    Ok((out, has_more))
                });
                let _ = reply.send(res);
            }
            Ok(SlateCmd::WriteAtomic { ops, reply }) => {
                let mut batch = WriteBatch::new();
                for (k, v_opt) in ops {
                    match v_opt {
                        Some(v) => batch.put(k, v),
                        None => batch.delete(k),
                    }
                }
                let res = runtime
                    .block_on(db.write(batch))
                    .map(|_| ())
                    .map_err(|e| map_slate_err("write batch", e));
                let _ = reply.send(res);
            }
            Ok(SlateCmd::Flush { reply }) => {
                let res = runtime.block_on(db.flush()).map_err(|e| map_slate_err("flush", e));
                let _ = reply.send(res);
            }
            Ok(SlateCmd::Close { reply }) => {
                let _ = runtime.block_on(db.close());
                let _ = reply.send(());
                break;
            }
            Err(_) => {
                let _ = runtime.block_on(db.close());
                break;
            }
        }
    }
}
