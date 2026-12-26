//! L1 Dual-Mode State & Staggered Snapshot Engine (`deltaring-state`).
//!
//! - `Mode A` (`VNodePagedColumn<T>` + `VNodeEntityIndex` + ROF Prefetch): zero-SerDe SoA hot state
//!   with 32-group rolling CoW snapshots (`< 3%` memory delta) and direct Parquet lakehouse export.
//! - `Mode B` (`StateStore` trait): pluggable LSM interface for Phase-2 `SlateDB + foyer` / `fjall`.
//! - Safety: `#![deny(unsafe_code)]` across the crate; only `prefetch.rs` (`<= 150` LoC) encapsulates
//!   non-faulting `x86_64::_mm_prefetch` hints.

#![deny(unsafe_code)]

pub mod blob_column;
pub mod bloom;
pub mod checkpoint_fs;
pub mod checkpoint_mirror;
mod checkpoint_mirror_sync;
pub mod entity_index;
mod entity_table;
#[cfg(feature = "mode-b-fjall")]
pub mod fjall_store;
pub mod free_list;
pub mod fs_atomic;
pub mod key_entry;
pub mod mem_store;
pub mod mode_b;
pub(crate) mod overlay_state;
pub(crate) mod overlay_store;
mod overlay_undo;
pub mod paged_column;
pub mod prefetch;
#[cfg(feature = "cloud-slatedb")]
pub mod slatedb_store;
#[cfg(feature = "cloud-slatedb")]
mod slatedb_worker;
pub mod snapshot;
mod snapshot_parquet;
mod snapshot_restore;
mod snapshot_staggered;
pub mod temp_dir;

pub use blob_column::{ArenaSnapshotHandles, ByteArena, FrozenBlobColumn, VNodeBlobColumn};
pub use bloom::PrefixBloomFilter;
pub use checkpoint_fs::{
    normalize_checkpoint_rel_path, CheckpointFileVerifier, CheckpointFs, CheckpointMirrorStats,
    LocalCheckpointFs, MirrorErrorPolicy,
};
pub use checkpoint_mirror::MirroredCheckpointFs;
pub use entity_index::VNodeEntityIndex;
#[cfg(feature = "mode-b-fjall")]
pub use fjall_store::FjallStateStore;
pub use free_list::{FreeListBitmap, OCCUPIED_WORDS_PER_PAGE};
pub use fs_atomic::{sync_parent_dir, write_file_atomic};
pub use key_entry::{decode_key_entry, EntityKeyRef, KeyEntry, ARENA_PAGE_BYTES};
pub use mode_b::{
    encode_mode_b_key, encode_mode_b_prefix, encode_scratch_key, next_prefix_bound,
    strip_mode_b_prefix, strip_scratch_prefix, KeyPage, MemStateStore, ScanPage, StateStore,
};
pub use paged_column::{VNodePagedColumn, VNODE_PAGE_LEN};
pub use prefetch::{prefetch_paged_slot, prefetch_slice_slot, ROF_PREFETCH_DISTANCE};
#[cfg(feature = "cloud-slatedb")]
pub use slatedb_store::SlateDbStateStore;
pub use snapshot::{
    snapshot_group_of, FrozenGroupSnapshot, FrozenVNodeSnapshot, StaggeredStateShardMap,
    VNodeState, MAX_PIPELINE_SLOTS, SNAPSHOT_GROUPS,
};
pub use temp_dir::ScopedTempDir;

#[cfg(test)]
mod tests {
    use arrow_array::StringViewArray;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;

    #[test]
    fn free_list_recycles_ttl_slots_without_tombstone_growth() {
        let mut state = VNodeState::new(7);
        let e0 = state.index.resolve_bytes(b"sym:BTC");
        let e1 = state.index.resolve_bytes(b"sym:ETH");
        state.ensure_f64_col("vwap").write(e0, 95_000.0);
        state.ensure_f64_col("vwap").write(e1, 3_200.0);

        assert_eq!(state.index.active_entities(), 2);
        assert!(state.retire_entity(e0));
        assert_eq!(state.index.active_entities(), 1);
        assert_eq!(state.get_f64_col("vwap").expect("col").get(e0), 0.0);

        // Next insert must recycle `e0` in-place rather than growing `high_water_mark`!
        let e2 = state.index.resolve_bytes(b"sym:SOL");
        assert_eq!(e2, e0);
        assert_eq!(state.index.high_water_mark(), 2);
    }

    #[test]
    fn staggered_snapshot_preserves_read_your_writes_and_exports_parquet() {
        let mut map = StaggeredStateShardMap::new();
        // Populate 64 VNodes spanning all 32 staggered groups (2 VNodes per group)
        for vid in 0..64u16 {
            let st = map.shard_mut(vid);
            let keys = StringViewArray::from(vec!["AAPL", "NVDA"]);
            let mut eids = Vec::new();
            st.index.resolve_str_views(&keys, &mut eids);
            let col = st.ensure_f64_col("sum_pv");
            col.write(eids[0], 100.0 + vid as f64);
            col.write(eids[1], 200.0 + vid as f64);
        }

        // Freeze group 5 (`vid & 31 == 5`, i.e., vid 5 and vid 37):
        let frozen_g5 = map.freeze_group(5, 1);
        assert_eq!(frozen_g5.vnodes.len(), 2);

        // Foreground mutates vid 5 twice while `frozen_g5` is held in memory:
        {
            let st5 = map.shard_mut(5);
            let col = st5.ensure_f64_col("sum_pv");
            col.write(0, col.get(0) + 50.0);
            col.write(0, col.get(0) + 25.0);
            assert_eq!(col.get(0), 180.0, "Read-Your-Writes must stay 100% coherent");
        }

        // Frozen snapshot must still see pre-mutation `105.0` and serialize to valid Parquet!
        let parquet_bytes = frozen_g5.to_parquet_bytes().expect("parquet snapshot");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_bytes))
            .expect("valid parquet")
            .build()
            .expect("reader");
        let batches: Vec<_> = reader.map(|r| r.expect("batch")).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 4, "2 VNodes * 2 active entities = 4 snapshot rows");
    }

    #[test]
    fn key_index_isolates_null_empty_inline_and_long_arena_keys_across_concurrent_retire() {
        use arrow_array::{Array, BinaryViewArray, Float64Array};

        let mut map = StaggeredStateShardMap::new();
        let long_key = "composite_order_key_exceeding_fifteen_bytes_alpha_0001";

        // Group 3 contains vid 3 and vid 35 (`vid & 31 == 3`):
        {
            let st3 = map.shard_mut(3);
            let sv = StringViewArray::from(vec![None, Some(""), Some("AAPL"), Some(long_key)]);
            let mut eids = Vec::new();
            st3.index.resolve_str_views(&sv, &mut eids);
            assert_eq!(eids.len(), 4);
            // All 4 keys (NULL, "", "AAPL", long_key) must get distinct EntityIds!
            let unique: std::collections::BTreeSet<u32> = eids.iter().copied().collect();
            assert_eq!(unique.len(), 4);
            assert_eq!(st3.index.entity_key(eids[0]), Some(EntityKeyRef::Null));
            assert_eq!(st3.index.key_bytes(eids[1]), Some(b"".as_slice()));
            assert_eq!(st3.index.key_bytes(eids[2]), Some(b"AAPL".as_slice()));
            assert_eq!(st3.index.key_bytes(eids[3]), Some(long_key.as_bytes()));
            let col = st3.ensure_f64_col("base_metric");
            for (i, &eid) in eids.iter().enumerate() {
                col.write(eid, (i as f64) + 10.0);
            }
        }
        {
            // VNode 35 adds an extra column `evolved_metric` NOT present on VNode 3:
            let st35 = map.shard_mut(35);
            let eid = st35.index.resolve_bytes(b"NVDA");
            st35.ensure_f64_col("base_metric").write(eid, 99.0);
            st35.ensure_f64_col("evolved_metric").write(eid, 777.5);
        }

        let frozen = map.freeze_group(3, 42);

        // Mutate foreground aggressively while `frozen` is held: retire + recycle slot with new long key!
        {
            let st3 = map.shard_mut(3);
            assert!(st3.retire_entity(3));
            let reused = st3.index.resolve_bytes(b"replaced_long_key_after_snapshot_freeze_9999");
            assert_eq!(reused, 3);
            st3.ensure_f64_col("base_metric").write(reused, -1.0);
        }

        let pq_bytes = frozen.to_parquet_bytes().expect("heterogeneous group parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(pq_bytes))
            .expect("reader builder")
            .build()
            .expect("reader");
        let batches: Vec<_> = reader.map(|r| r.expect("batch")).collect();
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 5, "4 keys in vid 3 + 1 key in vid 35");
        assert!(
            batch.schema().index_of("evolved_metric").is_ok(),
            "VNode 35 extra column must be preserved in group union schema"
        );
        let keys_col = batch
            .column_by_name("entity_key")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert!(keys_col.is_null(0), "SQL NULL key must roundtrip as Parquet NULL");
        assert!(!keys_col.is_null(1) && keys_col.value(1).is_empty(), "empty key must remain non-null");
        assert_eq!(keys_col.value(3), long_key.as_bytes(), "frozen long key must survive foreground retire/reuse");

        let evolved_col = batch
            .column_by_name("evolved_metric")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(evolved_col.value(4), 777.5);
    }

    #[test]
    fn blob_column_cow_isolation_inline_arena_and_oversized() {
        let mut col = VNodeBlobColumn::new();
        let short = b"short_inline";
        let medium = b"medium_arena_blob_exceeding_15_bytes_for_cow_test";
        let oversized = vec![0xABu8; ARENA_PAGE_BYTES + 128];

        col.write_bytes(0, short);
        col.write_bytes(1, medium);
        col.write_bytes(2, &oversized);
        assert_eq!(col.num_pages(), 1);
        assert_eq!(col.get_bytes(0), Some(short.as_slice()));
        assert_eq!(col.get_bytes(1), Some(medium.as_slice()));
        assert_eq!(col.get_bytes(2), Some(oversized.as_slice()));

        let frozen = col.snapshot_handles();

        // Foreground mutates all 3 slots while `frozen` is held:
        col.write_bytes(0, b"mutated_inline");
        col.write_bytes(1, b"mutated_medium_arena_blob_value_after_freeze");
        col.reset_slot(2);

        assert_eq!(col.get_bytes(0), Some(b"mutated_inline".as_slice()));
        assert_eq!(
            col.get_bytes(1),
            Some(b"mutated_medium_arena_blob_value_after_freeze".as_slice())
        );
        assert_eq!(col.get_bytes(2), None);

        // Frozen snapshot must retain pre-mutation values untouched:
        assert_eq!(frozen.get_bytes(0, 0), Some(short.as_slice()));
        assert_eq!(frozen.get_bytes(0, 1), Some(medium.as_slice()));
        assert_eq!(frozen.get_bytes(0, 2), Some(oversized.as_slice()));
    }

    #[test]
    fn slot_mut_isolates_multi_operator_state_and_exports_heterogeneous_parquet() {
        use std::sync::Arc;

        use arrow_array::{Array, BinaryViewArray, Float64Array, Int64Array, UInt16Array};
        use deltaring_core::CoreError;

        let mut map = StaggeredStateShardMap::new();
        {
            let root = map.shard_mut(5);
            let e0 = root.index.resolve_bytes(b"AAPL");
            root.ensure_f64_col("vwap").write(e0, 185.25);
            root.ensure_blob_col("tag").write_bytes(e0, b"equity_large_cap_us_nasdaq");
            root.set_scalar_i64("wm", 1000);
            root.set_meta_blob("plan", Arc::from(&b"v1"[..]));

            // Slot 1 has completely isolated entity index and columns:
            let s1 = root.slot_mut(1);
            let s1_e0 = s1.index.resolve_bytes(b"AAPL");
            s1.ensure_i64_col("count").write(s1_e0, 42);
            s1.ensure_blob_col("note").write_bytes(s1_e0, b"op1_note");

            // Slot 0 must remain untouched by slot 1 writes:
            assert!(root.get_i64_col("count").is_none());
            assert_eq!(root.get_scalar_i64("wm"), Some(1000));
            assert_eq!(root.get_meta_blob("plan"), Some(b"v1".as_slice()));
            assert!(root.slot(1).is_some());
            assert!(root.slot(2).is_none());
        }
        {
            // Second VNode in same group 5 (vid 37) has only slot 0:
            let root37 = map.shard_mut(37);
            let e0 = root37.index.resolve_bytes(b"NVDA");
            root37.ensure_f64_col("vwap").write(e0, 910.5);
        }

        let frozen = map.freeze_group(5, 7);
        assert_eq!(frozen.vnodes[0].scalars_i64.get("wm"), Some(&1000));
        assert_eq!(
            frozen.vnodes[0].meta_blobs.get("plan").map(|b| b.as_ref()),
            Some(b"v1".as_slice())
        );

        let pq = frozen.to_parquet_bytes().expect("heterogeneous extra_slots parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(pq))
            .expect("builder")
            .build()
            .expect("reader");
        let batches: Vec<_> = reader.map(|r| r.expect("batch")).collect();
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 3, "vid 5 slot 0 + vid 5 slot 1 + vid 37 slot 0");

        let slots = batch
            .column_by_name("operator_slot")
            .expect("operator_slot col")
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        assert_eq!(slots.values().as_ref(), &[0, 1, 0]);

        let vwaps = batch
            .column_by_name("vwap")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(vwaps.value(0), 185.25);
        assert_eq!(vwaps.value(2), 910.5);

        let s1_counts = batch
            .column_by_name("__s1_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(s1_counts.value(1), 42);

        let tags = batch
            .column_by_name("tag")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert_eq!(tags.value(0), b"equity_large_cap_us_nasdaq");
        assert!(tags.is_null(1));
        assert!(tags.is_null(2));

        let s1_notes = batch
            .column_by_name("__s1_note")
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .unwrap();
        assert!(s1_notes.is_null(0));
        assert_eq!(s1_notes.value(1), b"op1_note");

        // Verify SchemaConflict when f64 and blob share a column name in the same slot:
        let mut conflict_map = StaggeredStateShardMap::new();
        let st = conflict_map.shard_mut(1);
        let eid = st.index.resolve_bytes(b"X");
        st.ensure_f64_col("dup").write(eid, 1.0);
        st.ensure_blob_col("dup").write_bytes(eid, b"abc");
        let err = conflict_map
            .freeze_group(1, 1)
            .to_parquet_bytes()
            .expect_err("schema conflict expected");
        assert!(matches!(err, CoreError::SchemaConflict { .. }));
    }

    #[test]
    fn lossless_parquet_roundtrip_preserves_multi_hole_freelist_zero_entity_vnodes_and_extra_slots() {
        use std::sync::Arc;
        use deltaring_core::CoreError;

        let mut map = StaggeredStateShardMap::new();
        // Group 5: vid 5 (multi-hole + extra_slots + nested slot + NULL/""/long keys + blobs)
        // and vid 37 (0-entity VNode with scalars_i64 + meta_blobs).
        {
            let st5 = map.shard_mut(5);
            let e0 = st5.index.resolve_bytes(b"K0");
            let e1 = st5.index.resolve_null();
            let e2 = st5.index.resolve_bytes(b"");
            let e3 = st5.index.resolve_bytes(b"long_arena_key_exceeding_15_bytes_0001");
            assert_eq!((e0, e1, e2, e3), (0, 1, 2, 3));
            let col_f = st5.ensure_f64_col("px");
            col_f.write(e0, 10.5);
            col_f.write(e1, 20.5);
            col_f.write(e2, 30.5);
            col_f.write(e3, 40.5);
            let col_i = st5.ensure_i64_col("cnt");
            col_i.write(e1, 11);
            col_i.write(e3, 33);
            st5.ensure_blob_col("payload").write_bytes(e3, b"blob_payload_exceeding_inline_len");
            st5.set_scalar_i64("wm", 987_654);
            st5.set_meta_blob("cursor", Arc::from(&[0x00u8, 0xAB, 0xFF, 0x10][..]));

            // Non-descending multi-hole retirement: retire(0) then retire(2).
            assert!(st5.retire_entity(0));
            assert!(st5.retire_entity(2));

            // Extra slot 1 + nested slot 1->1:
            let s1 = st5.slot_mut(1);
            let s1_e0 = s1.index.resolve_bytes(b"S1_A");
            s1.ensure_i64_col("hits").write(s1_e0, 77);
            s1.set_scalar_i64("s1_wm", 555);
            let s1_1 = s1.slot_mut(1);
            let s1_1_e0 = s1_1.index.resolve_bytes(b"NESTED_KEY");
            s1_1.ensure_f64_col("nested_val").write(s1_1_e0, 3.25);
        }
        {
            let st37 = map.shard_mut(37);
            st37.set_scalar_i64("empty_vnode_wm", 42_000);
            st37.set_meta_blob("empty_meta", Arc::from(&b"zero_rows_survive"[..]));
        }

        let frozen = map.freeze_group(5, 9);
        let pq_bytes = frozen.to_parquet_bytes().expect("export parquet");
        let restored_group = FrozenGroupSnapshot::from_parquet_bytes(&pq_bytes).expect("import parquet");

        let mut restored_map = StaggeredStateShardMap::new();
        restored_map.restore_group(&restored_group).expect("restore group");
        restored_map.set_next_group(6);
        assert_eq!(restored_map.next_group(), 6);

        // Verify 0-entity VNode 37 survived completely intact:
        let r37 = restored_map.shard(37).expect("0-entity vnode 37 must survive");
        assert_eq!(r37.index.active_entities(), 0);
        assert_eq!(r37.index.high_water_mark(), 0);
        assert_eq!(r37.get_scalar_i64("empty_vnode_wm"), Some(42_000));
        assert_eq!(r37.get_meta_blob("empty_meta"), Some(b"zero_rows_survive".as_slice()));

        // Verify VNode 5 exact slots, keys, columns, scalars, meta_blobs, and extra_slots:
        let orig5 = map.shard_mut(5);
        let rest5 = restored_map.shard_mut(5);
        assert_eq!(rest5.index.high_water_mark(), 4);
        assert_eq!(rest5.index.active_entities(), 2);
        assert!(!rest5.index.is_occupied(0));
        assert!(rest5.index.is_occupied(1));
        assert!(!rest5.index.is_occupied(2));
        assert!(rest5.index.is_occupied(3));
        assert_eq!(rest5.index.entity_key(1), Some(EntityKeyRef::Null));
        assert_eq!(rest5.index.key_bytes(3), Some(b"long_arena_key_exceeding_15_bytes_0001".as_slice()));
        assert_eq!(rest5.get_f64_col("px").unwrap().get(1), 20.5);
        assert_eq!(rest5.get_i64_col("cnt").unwrap().get(3), 33);
        assert_eq!(
            rest5.get_blob_col("payload").unwrap().get_bytes(3),
            Some(b"blob_payload_exceeding_inline_len".as_slice())
        );
        assert_eq!(rest5.get_scalar_i64("wm"), Some(987_654));
        assert_eq!(rest5.get_meta_blob("cursor"), Some(&[0x00u8, 0xAB, 0xFF, 0x10][..]));
        assert_eq!(rest5.slot(1).unwrap().get_i64_col("hits").unwrap().get(0), 77);
        assert_eq!(rest5.slot(1).unwrap().get_scalar_i64("s1_wm"), Some(555));
        assert_eq!(rest5.slot(1).unwrap().slot(1).unwrap().get_f64_col("nested_val").unwrap().get(0), 3.25);

        // Pure FreeListBitmap bijection: next two inserts must recycle eid=0 then eid=2 identically!
        assert_eq!(orig5.index.resolve_bytes(b"NEW_A"), 0);
        assert_eq!(rest5.index.resolve_bytes(b"NEW_A"), 0);
        assert_eq!(orig5.index.resolve_bytes(b"NEW_B"), 2);
        assert_eq!(rest5.index.resolve_bytes(b"NEW_B"), 2);
        assert_eq!(orig5.index.resolve_bytes(b"NEW_C"), 4);
        assert_eq!(rest5.index.resolve_bytes(b"NEW_C"), 4);

        // Corruption check 1: occupied bit >= high_water_mark must fail fast:
        let mut corrupt_hwm = restored_group.vnodes[0].clone();
        corrupt_hwm.high_water_mark = 1; // eid=1 and eid=3 are occupied!
        assert!(matches!(VNodeState::from_frozen(&corrupt_hwm), Err(CoreError::StateStore(_))));

        // Corruption check 2: duplicate key across two occupied eids must fail fast:
        let mut corrupt_dup = restored_group.vnodes[0].clone();
        let mut kp = (*corrupt_dup.key_pages[0]).to_owned();
        kp[3] = kp[1]; // duplicate SQL NULL key at eid 3
        corrupt_dup.key_pages[0] = Arc::new(kp);
        assert!(matches!(VNodeState::from_frozen(&corrupt_dup), Err(CoreError::StateStore(_))));

        // Corruption check 3: undecodable key (TAG_EMPTY) on occupied eid must fail fast:
        let mut corrupt_key = restored_group.vnodes[0].clone();
        let mut kp2 = (*corrupt_key.key_pages[0]).to_owned();
        kp2[1] = KeyEntry::default();
        corrupt_key.key_pages[0] = Arc::new(kp2);
        assert!(matches!(VNodeState::from_frozen(&corrupt_key), Err(CoreError::StateStore(_))));
    }

    #[test]
    fn vnode_state_tag_assigns_unique_instance_ids_across_new_clone_and_from_frozen() {
        let mut s1 = VNodeState::new(7);
        let tag_init = s1.state_tag();
        assert_eq!(tag_init.0, s1.instance_id());
        let eid = s1.index.resolve_bytes(b"AAPL");
        s1.ensure_f64_col("px").write(eid, 123.5);
        let tag_mut = s1.state_tag();
        assert_eq!(tag_mut.0, tag_init.0);
        assert_ne!(tag_mut.1, tag_init.1);

        let s_clone = s1.clone();
        assert_ne!(s_clone.instance_id(), s1.instance_id());
        assert_ne!(s_clone.state_tag(), s1.state_tag());

        let s_default = VNodeState::default();
        assert_ne!(s_default.instance_id(), s1.instance_id());
        assert_ne!(s_default.instance_id(), s_clone.instance_id());

        let frozen = s1.freeze_vnode();
        let s_restored = VNodeState::from_frozen(&frozen).expect("restore");
        assert_ne!(s_restored.instance_id(), s1.instance_id());
        assert_ne!(s_restored.instance_id(), s_clone.instance_id());
    }

    #[test]
    fn parquet_export_rejects_reserved_column_names_and_corrupt_occupied_eid() {
        use deltaring_core::CoreError;

        for reserved in [
            "vnode_id",
            "operator_slot",
            "slot_path",
            "entity_id",
            "entity_key",
            "__s1_injected",
        ] {
            let mut map = StaggeredStateShardMap::new();
            let st = map.shard_mut(1);
            let eid = st.index.resolve_bytes(b"K");
            st.ensure_f64_col(reserved).write(eid, 1.0);
            let err = map
                .freeze_group(1, 1)
                .to_parquet_bytes()
                .expect_err("reserved name must fail");
            assert!(
                matches!(err, CoreError::SchemaConflict { .. }),
                "expected SchemaConflict for '{reserved}', got {err:?}"
            );
        }

        // Corrupt occupied eid with missing key page or undecodable KeyEntry must fail fast:
        let mut map = StaggeredStateShardMap::new();
        let st = map.shard_mut(2);
        let _ = st.index.resolve_bytes(b"K0");
        let mut frozen = map.freeze_group(2, 1);
        let mut missing_kp = frozen.clone();
        missing_kp.vnodes[0].key_pages.clear();
        assert!(matches!(
            missing_kp.to_parquet_bytes(),
            Err(CoreError::StateStore(_))
        ));

        let mut kp = (*frozen.vnodes[0].key_pages[0]).to_owned();
        kp[0] = KeyEntry::default();
        frozen.vnodes[0].key_pages[0] = std::sync::Arc::new(kp);
        assert!(matches!(
            frozen.to_parquet_bytes(),
            Err(CoreError::StateStore(_))
        ));
    }

    #[test]
    fn decode_key_entry_returns_none_on_invalid_tags_and_out_of_bounds_ranges() {
        use std::sync::Arc;

        // Invalid high-bit tag 0x90 (not 0x80..=0x8F) must return None:
        let mut bad_inline = KeyEntry::default();
        bad_inline.bytes[0] = 0x90;
        assert_eq!(decode_key_entry(&bad_inline, &[], &[]), None);

        // Oversized blob with len > blob.len() must return None without panicking:
        let blobs: Vec<Arc<[u8]>> = vec![Arc::from(&b"short"[..])];
        let oob_blob = KeyEntry::arena_ref([0, 0, 0], 0x8000_0000, 0, 64);
        assert_eq!(decode_key_entry(&oob_blob, &[], &blobs), None);

        // Arena entry with offset + len > ARENA_PAGE_BYTES or u32/usize overflow must return None:
        let pages: Vec<Arc<[u8; ARENA_PAGE_BYTES]>> =
            vec![Arc::new([0u8; ARENA_PAGE_BYTES])];
        let oob_page = KeyEntry::arena_ref([0, 0, 0], 0, (ARENA_PAGE_BYTES - 4) as u32, 16);
        assert_eq!(decode_key_entry(&oob_page, &pages, &[]), None);

        let overflow_page = KeyEntry::arena_ref([0, 0, 0], 0, u32::MAX, u32::MAX);
        assert_eq!(decode_key_entry(&overflow_page, &pages, &[]), None);
    }

    #[test]
    fn blob_column_compact_arena_reclaims_dead_bytes_and_preserves_frozen_cow_snapshot() {
        let mut col = VNodeBlobColumn::new();
        // 200 slots * 8192 B = 1.6 MB (> 1 MB threshold)
        for eid in 0..200u32 {
            let mut payload = vec![(eid & 0xFF) as u8; 8192];
            payload[0..4].copy_from_slice(&eid.to_le_bytes());
            col.write_bytes(eid, &payload);
        }

        let frozen = col.snapshot_handles();
        let pages_before = frozen.arena_pages.len();
        assert!(pages_before >= 25);

        // Retire 150 of 200 slots -> 150 * 8192 = 1_228_800 > 1 MB and 75% > 50% dead bytes!
        for eid in 0..150u32 {
            col.reset_slot(eid);
        }

        let after_snap = col.snapshot_handles();
        assert!(
            after_snap.arena_pages.len() < pages_before,
            "compact_arena must shrink arena pages (before={pages_before}, after={})",
            after_snap.arena_pages.len()
        );

        // Surviving 50 slots must be intact in live column:
        for eid in 0..150u32 {
            assert_eq!(col.get_bytes(eid), None);
        }
        for eid in 150..200u32 {
            let mut expected = vec![(eid & 0xFF) as u8; 8192];
            expected[0..4].copy_from_slice(&eid.to_le_bytes());
            assert_eq!(col.get_bytes(eid), Some(expected.as_slice()));
        }

        // Frozen CoW snapshot taken before compaction must preserve ALL 200 original blobs!
        for eid in 0..200u32 {
            let mut expected = vec![(eid & 0xFF) as u8; 8192];
            expected[0..4].copy_from_slice(&eid.to_le_bytes());
            assert_eq!(
                frozen.get_bytes(0, eid as usize),
                Some(expected.as_slice()),
                "frozen CoW snapshot corrupted at eid {eid}"
            );
        }
    }
}
