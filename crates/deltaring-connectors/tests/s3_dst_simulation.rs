//! S3 Deterministic Simulation Test Suite (`T5.8`–`T5.10`).
//!
//! Runs deterministic fault-injection simulations controlled by a single `u64` seed:
//! - `DELTARING_DST_SEED=0x...` reproduces one exact seed byte-for-byte.
//! - `DELTARING_DST_SEEDS=200` runs 200-seed soak testing.
//! - Default CI run executes 32 seeds across 4 profiles in `< 15s`.

#![forbid(unsafe_code)]

mod dst;

use deltaring_connector::{FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore};
use deltaring_state::{MirrorErrorPolicy, ScopedTempDir};

use dst::harness::{run_dst_seed_and_verify, DstConfig};
use dst::sim_fs::SimMirroredDiskPair;
use dst::sim_rng::{resolve_seed_list, SimRng};

#[test]
fn s3_dst_rng_determinism_and_sim_fs_fault_controls() {
    let mut a = SimRng::new(0x1234_5678_9ABC_DEF0);
    let mut b = SimRng::new(0x1234_5678_9ABC_DEF0);
    for _ in 0..64 {
        assert_eq!(a.next_u64(), b.next_u64());
    }

    // Verify double-corruption fail-closed behavior on SimMirroredDiskPair.
    let tmp = ScopedTempDir::new("dst_double_corrupt");
    let pair = SimMirroredDiskPair::new();
    let mut store = FsSyncCheckpointStore::new(tmp.path())
        .unwrap()
        .with_checkpoint_fs(pair.as_mirrored_fs(MirrorErrorPolicy::Warn));
    let ckpt = PersistedSyncCheckpoint { pipeline_id: 1, committed_epoch: 5, ..Default::default() };
    store.save(&ckpt).unwrap();

    // Corrupt BOTH primary and mirror -> MUST fail explicitly on reload.
    assert!(pair.primary.corrupt_bitflip("sync_manifest.json"));
    assert!(pair.mirror.corrupt_bitflip("sync_manifest.json"));
    let store2 = FsSyncCheckpointStore::new(tmp.path())
        .unwrap()
        .with_checkpoint_fs(pair.as_mirrored_fs(MirrorErrorPolicy::Warn));
    assert!(store2.load().is_err(), "double-corrupt virtual checkpoint must fail closed");
}

#[test]
fn s3_dst_multi_table_atomic_cas_chaos_matches_oracle() {
    let seeds = resolve_seed_list(12);
    let cfg = DstConfig {
        profile_name: "multi_table_atomic_cas",
        n_tables: 6,
        rounds: 5,
        rows_per_batch: 24,
        stateful_vwap: false,
        as_two_phase: false,
        quarantine_table_idx: None,
    };
    let mut total_restarts = 0;
    let mut total_sink_faults = 0;
    let mut total_disk_faults = 0;
    for seed in &seeds {
        let m = run_dst_seed_and_verify(*seed, &cfg);
        total_restarts += m.restarts;
        total_sink_faults += m.sink_faults_injected;
        total_disk_faults += m.disk_faults_injected;
    }
    assert!(total_restarts > 0 && total_sink_faults > 0 && total_disk_faults > 0);
}

#[test]
fn s3_dst_multi_table_two_phase_and_quarantine_chaos_matches_oracle() {
    let seeds = resolve_seed_list(12);
    let cfg = DstConfig {
        profile_name: "multi_table_two_phase_quarantine",
        n_tables: 6,
        rounds: 5,
        rows_per_batch: 24,
        stateful_vwap: false,
        as_two_phase: true,
        quarantine_table_idx: Some(2),
    };
    let mut total_restarts = 0;
    let mut total_sink_faults = 0;
    for seed in &seeds {
        let m = run_dst_seed_and_verify(*seed, &cfg);
        total_restarts += m.restarts;
        total_sink_faults += m.sink_faults_injected;
    }
    assert!(total_restarts > 0 && total_sink_faults > 0);
}

#[test]
fn s3_dst_stateful_vwap_ring_crash_restart_and_repair_matches_oracle() {
    let seeds = resolve_seed_list(8);
    let cfg = DstConfig {
        profile_name: "stateful_vwap_ring_chaos",
        n_tables: 2,
        rounds: 6,
        rows_per_batch: 32,
        stateful_vwap: true,
        as_two_phase: false,
        quarantine_table_idx: None,
    };
    let mut total_restarts = 0;
    let mut total_repairs = 0;
    for seed in &seeds {
        let m = run_dst_seed_and_verify(*seed, &cfg);
        total_restarts += m.restarts;
        total_repairs += m.checkpoint_repairs;
    }
    assert!(total_restarts > 0);
    let _ = total_repairs;
}

#[test]
fn v03_dst_iceberg_stream_writer_and_concurrent_compact_cas_gc() {
    for seed in resolve_seed_list(4) {
        dst::v03_wire_speed_dst::verify_iceberg_stream_and_concurrent_compact_cas_gc(seed);
    }
}

#[cfg(feature = "postgres")]
#[test]
fn v03_dst_cdc_cross_txn_micro_batch_abort_and_binary_parity() {
    for seed in resolve_seed_list(4) {
        dst::v03_wire_speed_dst::verify_cdc_cross_txn_micro_batch_abort_and_binary_parity(seed);
    }
}

#[cfg(all(feature = "postgres", feature = "olap"))]
#[test]
fn v03_dst_pg_copy_binary_vs_text_and_clickhouse_stream_parity() {
    for seed in resolve_seed_list(4) {
        dst::v03_wire_speed_dst::verify_pg_copy_binary_vs_text_and_clickhouse_stream_parity(seed);
    }
}
