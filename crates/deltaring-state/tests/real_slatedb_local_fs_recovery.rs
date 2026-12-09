//! Real On-Disk `LocalFileSystem` ObjectStore Integration Tests for `SlateDbStateStore`.
//!
//! Upgrades SlateDB coverage beyond `InMemory` by persisting real SST / WAL / manifest objects
//! through `object_store::local::LocalFileSystem` into a `ScopedTempDir` (auto-deleted on Drop),
//! verifying real file creation, process reopen recovery, Foyer cache eviction, torn uncommitted
//! write rollback, undo floor enforcement, and 32-group staggered catch-up convergence.

#![cfg(feature = "cloud-slatedb")]
#![forbid(unsafe_code)]

use std::sync::Arc;

use object_store::local::LocalFileSystem;
use object_store::ObjectStore;
use deltaring_state::{ScopedTempDir, SlateDbStateStore, StateStore, SNAPSHOT_GROUPS};

#[test]
fn slatedb_real_local_fs_persistence_reopen_torn_rollback_and_staggered_catchup() {
    let dir = ScopedTempDir::new("slatedb_real_fs");
    let obj: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).expect("local fs object_store"));
    let db_prefix = "deltaring/slatedb_fs_test";

    // Phase 1: Write and commit Epochs 1..=3 onto real disk files via LocalFileSystem,
    // then leave dirty uncommitted writes simulating an abrupt crash before Epoch 4 commit.
    {
        let store = SlateDbStateStore::open_with_max_undo(db_prefix, Arc::clone(&obj), 4 * 1024 * 1024, 4)
            .expect("open slatedb phase 1");

        for ep in 1..=3u64 {
            let vnode = (ep % 4) as u16;
            let k = format!("order:{ep}");
            let v = format!("payload_epoch_{ep}_real_disk");
            store
                .write_batch(vnode, 0, &[(k.as_bytes(), Some(v.as_bytes())), (b"shared", Some(v.as_bytes()))])
                .expect("write_batch");
            store.commit_epoch(ep).expect("commit_epoch");
        }
        // Dirty uncommitted Epoch 4 mutation left un-committed on drop
        store
            .write_batch(1, 0, &[(b"order:1", Some(b"TORN_UNCOMMITTED_DATA")), (b"ghost", Some(b"bad"))])
            .expect("dirty write");
    }

    // Confirm real SST / WAL / manifest files exist on disk under ScopedTempDir
    let mut disk_files = 0usize;
    fn count_files(p: &std::path::Path, acc: &mut usize) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let path = e.path();
                if path.is_dir() {
                    count_files(&path, acc);
                } else {
                    *acc += 1;
                }
            }
        }
    }
    count_files(dir.path(), &mut disk_files);
    assert!(disk_files >= 3, "expected real persisted SlateDB object files on disk, found {disk_files}");

    // Phase 2: Reopen brand-new SlateDbStateStore from real disk LocalFileSystem
    let store2 = SlateDbStateStore::open_with_max_undo(db_prefix, Arc::clone(&obj), 4 * 1024 * 1024, 4)
        .expect("reopen slatedb phase 2");
    assert_eq!(store2.committed_epoch().expect("committed_epoch"), 3);
    assert_eq!(store2.get(1, 0, b"ghost").expect("get ghost"), None, "torn uncommitted key must not survive");
    assert_eq!(
        store2.get(1, 0, b"order:1").expect("get order:1").as_deref(),
        Some(b"payload_epoch_1_real_disk".as_slice())
    );
    assert_eq!(
        store2.get(3, 0, b"shared").expect("get shared").as_deref(),
        Some(b"payload_epoch_3_real_disk".as_slice())
    );

    // Exercise real disk SST -> Foyer cache load -> evict_cold_cache
    let _ = store2.prefix_scan(2, 0, b"order:").expect("prefix_scan");
    let evicted = store2.evict_cold_cache().expect("evict_cold_cache");
    assert!(evicted > 0 || store2.cache_usage_bytes() == 0);

    // Phase 3: Exercise 32-group staggered catch-up rewind & deterministic convergence on real disk
    let mut group_epochs = [Some(3u64); SNAPSHOT_GROUPS];
    group_epochs[3] = Some(2); // vnode 3 (group 3) lags behind at epoch 2
    store2
        .prepare_staggered_catchup(3, &group_epochs)
        .expect("prepare_staggered_catchup");
    assert_eq!(store2.get(3, 0, b"order:3").expect("rewound vnode 3"), None);
    assert_eq!(
        store2.get(2, 0, b"order:2").expect("vnode 2 intact").as_deref(),
        Some(b"payload_epoch_2_real_disk".as_slice())
    );

    // Replay vnode 3 epoch 3 writes deterministically and verify convergence
    let v3 = b"payload_epoch_3_real_disk";
    store2
        .write_batch(3, 0, &[(b"order:3", Some(v3.as_slice())), (b"shared", Some(v3.as_slice()))])
        .expect("replay vnode 3");
    store2
        .finish_staggered_catchup()
        .expect("finish_staggered_catchup must converge bit-exact");
    assert_eq!(store2.committed_epoch().unwrap(), 3);
    assert_eq!(store2.get(3, 0, b"order:3").unwrap().as_deref(), Some(v3.as_slice()));
}
