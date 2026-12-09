//! Cloud-native object-store `StateStore` backed by `slatedb 0.18.1` + `foyer 0.22`
//! (`#[cfg(feature = "cloud-slatedb")]`).
//!
//! All `tokio::runtime::Runtime` and `slatedb::Db` work executes on a dedicated OS thread
//! (`deltaring-slatedb-io`) driven via synchronous `mpsc::sync_channel` commands — ZERO
//! `runtime.block_on` calls ever run on caller threads (safe even inside an active Tokio runtime).

use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;

use object_store::ObjectStore;
use deltaring_core::CoreError;
use slatedb::db_cache::foyer::FoyerCache;
use slatedb::db_cache::{CachedEntry, CachedKey};
use slatedb::{Db, WriteBatch};
use tokio::runtime::Builder as RtBuilder;

use crate::mode_b::{KvBackend, KvPairs, StateStore, DEFAULT_MAX_UNDO_EPOCHS};
use crate::overlay_store::EpochOverlayStore;
use crate::snapshot::SNAPSHOT_GROUPS;

const DATA_NS: u8 = b'd';
const META_NS: u8 = b'm';

fn map_slate_err(ctx: &str, err: impl std::fmt::Display) -> CoreError {
    CoreError::StateStore(format!("slatedb {ctx}: {err}"))
}

#[inline]
fn encode_ns_key(ns: u8, key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + key.len());
    out.push(ns);
    out.extend_from_slice(key);
    out
}

#[inline]
fn strip_ns_key(ns: u8, raw: &[u8]) -> Result<&[u8], CoreError> {
    raw.strip_prefix(&[ns])
        .ok_or_else(|| CoreError::StateStore(format!("slatedb key missing namespace byte 0x{ns:02x}")))
}

enum SlateCmd {
    Get {
        key: Vec<u8>,
        reply: mpsc::SyncSender<Result<Option<Vec<u8>>, CoreError>>,
    },
    MultiGet {
        keys: Vec<Vec<u8>>,
        reply: mpsc::SyncSender<Result<Vec<Option<Vec<u8>>>, CoreError>>,
    },
    ScanPrefix {
        prefix: Vec<u8>,
        reply: mpsc::SyncSender<Result<KvPairs, CoreError>>,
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

fn run_slatedb_worker(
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
            Ok(SlateCmd::ScanPrefix { prefix, reply }) => {
                let res = runtime.block_on(async {
                    let mut iter = db
                        .scan_prefix(&prefix, ..)
                        .await
                        .map_err(|e| map_slate_err("scan_prefix", e))?;
                    let mut out = Vec::new();
                    while let Some(kv) = iter.next().await.map_err(|e| map_slate_err("scan next", e))? {
                        out.push((kv.key.to_vec(), kv.value.to_vec()));
                    }
                    Ok(out)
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
                let res = runtime
                    .block_on(db.flush())
                    .map_err(|e| map_slate_err("flush", e));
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

struct SlateDbBackend {
    tx: Mutex<mpsc::SyncSender<SlateCmd>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    foyer_cache: foyer::Cache<CachedKey, CachedEntry>,
}

impl Drop for SlateDbBackend {
    fn drop(&mut self) {
        let (close_tx, close_rx) = mpsc::sync_channel(1);
        let send_ok = {
            let tx = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            tx.send(SlateCmd::Close { reply: close_tx }).is_ok()
        };
        if send_ok {
            let _ = close_rx.recv();
        }
        let handle = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(h) = handle {
            let _ = h.join();
        }
    }
}

impl SlateDbBackend {
    fn open(
        path: String,
        object_store: Arc<dyn ObjectStore>,
        cache_bytes: u64,
    ) -> Result<Self, CoreError> {
        let foyer_cache: foyer::Cache<CachedKey, CachedEntry> =
            foyer::CacheBuilder::new(cache_bytes.max(1) as usize)
                .with_weighter(|_, v: &CachedEntry| v.size().max(1))
                .build();
        let db_cache = Arc::new(FoyerCache::new_with_cache(foyer_cache.clone()));

        let (tx, rx) = mpsc::sync_channel::<SlateCmd>(64);
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), CoreError>>(1);
        let handle = std::thread::Builder::new()
            .name("deltaring-slatedb-io".to_string())
            .spawn(move || run_slatedb_worker(path, object_store, db_cache, init_tx, rx))
            .map_err(|e| map_slate_err("spawn io worker thread", e))?;

        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx: Mutex::new(tx),
                worker: Mutex::new(Some(handle)),
                foyer_cache,
            }),
            Ok(Err(e)) => {
                let _ = handle.join();
                Err(e)
            }
            Err(_) => {
                let _ = handle.join();
                Err(CoreError::StateStore("slatedb io worker exited during open".into()))
            }
        }
    }

    fn send_cmd<T>(
        &self,
        build: impl FnOnce(mpsc::SyncSender<Result<T, CoreError>>) -> SlateCmd,
    ) -> Result<T, CoreError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let tx = self
            .tx
            .lock()
            .map_err(|_| CoreError::StateStore("SlateDbBackend tx lock poisoned".into()))?;
        tx.send(build(reply_tx))
            .map_err(|_| CoreError::StateStore("slatedb io worker disconnected".into()))?;
        drop(tx);
        reply_rx
            .recv()
            .map_err(|_| CoreError::StateStore("slatedb io worker dropped reply".into()))?
    }
}

impl KvBackend for SlateDbBackend {
    fn backend_get(&self, phys_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let key = encode_ns_key(DATA_NS, phys_key);
        self.send_cmd(|reply| SlateCmd::Get { key, reply })
    }

    fn backend_multi_get(&self, phys_keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, CoreError> {
        let keys: Vec<Vec<u8>> = phys_keys.iter().map(|k| encode_ns_key(DATA_NS, k)).collect();
        self.send_cmd(|reply| SlateCmd::MultiGet { keys, reply })
    }

    fn backend_scan_prefix(&self, phys_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        let prefix = encode_ns_key(DATA_NS, phys_prefix);
        let raw = self.send_cmd(|reply| SlateCmd::ScanPrefix { prefix, reply })?;
        raw.into_iter()
            .map(|(k, v)| Ok((strip_ns_key(DATA_NS, &k)?.to_vec(), v)))
            .collect()
    }

    fn backend_write_atomic(
        &self,
        data_ops: &[(&[u8], Option<&[u8]>)],
        meta_ops: &[(&[u8], Option<&[u8]>)],
    ) -> Result<(), CoreError> {
        let mut ops = Vec::with_capacity(data_ops.len() + meta_ops.len());
        for &(k, v_opt) in meta_ops {
            ops.push((encode_ns_key(META_NS, k), v_opt.map(|v| v.to_vec())));
        }
        for &(k, v_opt) in data_ops {
            ops.push((encode_ns_key(DATA_NS, k), v_opt.map(|v| v.to_vec())));
        }
        self.send_cmd(|reply| SlateCmd::WriteAtomic { ops, reply })
    }

    fn backend_get_meta(&self, meta_key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        let key = encode_ns_key(META_NS, meta_key);
        self.send_cmd(|reply| SlateCmd::Get { key, reply })
    }

    fn backend_scan_meta_prefix(&self, meta_prefix: &[u8]) -> Result<KvPairs, CoreError> {
        let prefix = encode_ns_key(META_NS, meta_prefix);
        let raw = self.send_cmd(|reply| SlateCmd::ScanPrefix { prefix, reply })?;
        raw.into_iter()
            .map(|(k, v)| Ok((strip_ns_key(META_NS, &k)?.to_vec(), v)))
            .collect()
    }

    fn backend_evict_cache(&self) -> Result<u64, CoreError> {
        let before = self.foyer_cache.usage() as u64;
        self.foyer_cache.evict_all();
        let after = self.foyer_cache.usage() as u64;
        Ok(before.saturating_sub(after))
    }

    fn backend_sync(&self) -> Result<(), CoreError> {
        self.send_cmd(|reply| SlateCmd::Flush { reply })
    }
}

/// Cloud-native `Mode B` [`StateStore`] backed by `SlateDB` + `foyer` + `object_store`.
pub struct SlateDbStateStore {
    inner: EpochOverlayStore<SlateDbBackend>,
}

impl SlateDbStateStore {
    pub fn open(
        path: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        cache_bytes: u64,
    ) -> Result<Self, CoreError> {
        Self::open_with_max_undo(path, object_store, cache_bytes, DEFAULT_MAX_UNDO_EPOCHS)
    }

    pub fn open_with_max_undo(
        path: impl Into<String>,
        object_store: Arc<dyn ObjectStore>,
        cache_bytes: u64,
        max_undo_epochs: usize,
    ) -> Result<Self, CoreError> {
        let backend = SlateDbBackend::open(path.into(), object_store, cache_bytes)?;
        Ok(Self {
            inner: EpochOverlayStore::new(backend, max_undo_epochs),
        })
    }

    #[inline]
    pub fn cache_usage_bytes(&self) -> u64 {
        self.inner.backend().foyer_cache.usage() as u64
    }
}

impl StateStore for SlateDbStateStore {
    fn get(&self, vnode: u16, slot: u16, key: &[u8]) -> Result<Option<Vec<u8>>, CoreError> {
        self.inner.get(vnode, slot, key)
    }
    fn multi_get(&self, vnode: u16, slot: u16, keys: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> {
        self.inner.multi_get(vnode, slot, keys, out)
    }
    fn prefix_scan(&self, vnode: u16, slot: u16, prefix: &[u8]) -> Result<KvPairs, CoreError> {
        self.inner.prefix_scan(vnode, slot, prefix)
    }
    fn write_batch(&self, vnode: u16, slot: u16, mutations: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
        self.inner.write_batch(vnode, slot, mutations)
    }
    fn commit_epoch(&self, epoch_id: u64) -> Result<(), CoreError> {
        self.inner.commit_epoch(epoch_id)
    }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> {
        self.inner.rollback_uncommitted()
    }
    fn recover_to_epoch(&self, target_epoch: u64) -> Result<(), CoreError> {
        self.inner.recover_to_epoch(target_epoch)
    }
    fn committed_epoch(&self) -> Result<u64, CoreError> {
        self.inner.committed_epoch()
    }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.inner.evict_cold_cache()
    }
    fn prepare_staggered_catchup(&self, target_epoch: u64, group_epochs: &[Option<u64>; SNAPSHOT_GROUPS]) -> Result<(), CoreError> {
        self.inner.prepare_staggered_catchup(target_epoch, group_epochs)
    }
    fn finish_staggered_catchup(&self) -> Result<(), CoreError> {
        self.inner.finish_staggered_catchup()
    }
    fn begin_savepoint(&self) -> Result<(), CoreError> {
        self.inner.begin_savepoint()
    }
    fn commit_savepoint(&self) -> Result<(), CoreError> {
        self.inner.commit_savepoint()
    }
    fn rollback_savepoint(&self) -> Result<(), CoreError> {
        self.inner.rollback_savepoint()
    }
    fn flush_durable(&self) -> Result<(), CoreError> {
        self.inner.flush_durable()
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    #[test]
    fn slatedb_commit_reopen_prefix_scan_torn_recovery_and_foyer_eviction() {
        let obj: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db_path = "deltaring/test_slatedb_m5";

        {
            let store = SlateDbStateStore::open_with_max_undo(db_path, Arc::clone(&obj), 4 * 1024 * 1024, 2).unwrap();
            store
                .write_batch(
                    1,
                    0,
                    &[
                        (b"a:1", Some(b"v1_payload_alpha_0001")),
                        (b"a:2", Some(b"v2_payload_bravo_0002")),
                        (b"\x01\xff", Some(b"ff_match")),
                        (b"\x02", Some(b"sibling")),
                    ],
                )
                .unwrap();
            store.write_batch(1, 1, &[(b"", Some(b"slot1_empty"))]).unwrap();
            assert_eq!(store.get(1, 0, b"a:1").unwrap(), Some(b"v1_payload_alpha_0001".to_vec()));

            let mut mg = Vec::new();
            store.multi_get(1, 0, &[b"a:1", b"missing", b"a:2"], &mut mg).unwrap();
            assert_eq!(mg[0], Some(b"v1_payload_alpha_0001".to_vec()));
            assert_eq!(mg[1], None);
            assert_eq!(mg[2], Some(b"v2_payload_bravo_0002".to_vec()));
            store.commit_epoch(1).unwrap();

            store.write_batch(1, 0, &[(b"a:1", Some(b"uncommitted_dirty"))]).unwrap();
            assert_eq!(store.get(1, 0, b"a:1").unwrap(), Some(b"uncommitted_dirty".to_vec()));
        }

        let store = SlateDbStateStore::open_with_max_undo(db_path, Arc::clone(&obj), 4 * 1024 * 1024, 2).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(1, 0, b"a:1").unwrap(), Some(b"v1_payload_alpha_0001".to_vec()));

        store.write_batch(1, 0, &[(b"\x01\xff\xaa", Some(b"ov_ff"))]).unwrap();
        let scan = store.prefix_scan(1, 0, b"\x01\xff").unwrap();
        let keys: Vec<&[u8]> = scan.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(keys, vec![&b"\x01\xff"[..], &b"\x01\xff\xaa"[..]]);
        store.rollback_uncommitted().unwrap();

        assert!(store.cache_usage_bytes() > 0, "SST reads must populate foyer cache");
        let evicted = store.evict_cold_cache().unwrap();
        assert!(evicted > 0, "evict_cold_cache must report real evicted bytes");
        assert_eq!(store.cache_usage_bytes(), 0);

        store.write_batch(1, 0, &[(b"a:1", Some(b"v1_e2")), (b"a:2", None)]).unwrap();
        store.commit_epoch(2).unwrap();
        store.write_batch(1, 0, &[(b"a:1", Some(b"v1_e3"))]).unwrap();
        store.commit_epoch(3).unwrap();

        assert!(matches!(store.recover_to_epoch(0), Err(CoreError::StateStore(_))));
        store.recover_to_epoch(1).unwrap();
        assert_eq!(store.committed_epoch().unwrap(), 1);
        assert_eq!(store.get(1, 0, b"a:1").unwrap(), Some(b"v1_payload_alpha_0001".to_vec()));
        assert_eq!(store.get(1, 0, b"a:2").unwrap(), Some(b"v2_payload_bravo_0002".to_vec()));
    }

    #[test]
    fn slatedb_all_operations_and_drop_succeed_inside_active_tokio_runtime() {
        let rt = RtBuilder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        rt.block_on(async {
            let obj: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let store = SlateDbStateStore::open("deltaring/test_inside_tokio", obj, 2 * 1024 * 1024).unwrap();

            store.write_batch(0, 0, &[(b"k:1", Some(b"e1"))]).unwrap();
            store.commit_epoch(1).unwrap();
            store.write_batch(0, 0, &[(b"k:1", Some(b"e2")), (b"k:2", Some(b"v2"))]).unwrap();
            store.commit_epoch(2).unwrap();

            assert_eq!(store.get(0, 0, b"k:1").unwrap(), Some(b"e2".to_vec()));
            let mut mg = Vec::new();
            store.multi_get(0, 0, &[b"k:1", b"k:2"], &mut mg).unwrap();
            assert_eq!(mg, vec![Some(b"e2".to_vec()), Some(b"v2".to_vec())]);
            assert_eq!(store.prefix_scan(0, 0, b"k:").unwrap().len(), 2);
            let _ = store.evict_cold_cache().unwrap();

            let mut groups = [Some(2u64); SNAPSHOT_GROUPS];
            groups[0] = Some(1);
            store.prepare_staggered_catchup(2, &groups).unwrap();
            assert_eq!(store.get(0, 0, b"k:1").unwrap(), Some(b"e1".to_vec()));
            assert_eq!(store.get(0, 0, b"k:2").unwrap(), None);

            store.write_batch(0, 0, &[(b"k:1", Some(b"e2")), (b"k:2", Some(b"v2"))]).unwrap();
            store.finish_staggered_catchup().unwrap();
            drop(store);
        });
    }
}
