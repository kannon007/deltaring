//! S2 Mirrored Checkpoint & Fault-Injection Verification Suite (`T5.5`–`T5.7`).
//!
//! Verifies all 6 fault classes + Prometheus metrics rendering over real `CheckpointCoordinator`,
//! real `FsSyncCheckpointStore`, real `MirroredCheckpointFs`, and real `ObjectStoreCheckpointFs`:
//! 1. Bit-flip corruption on primary `manifest.json`, group `.parquet`, and `sync_manifest.json`.
//! 2. Half-write truncation on primary manifests.
//! 3. Lost rename (stale valid manifest on primary vs newer valid manifest on mirror).
//! 4. Mirror write outage (`Warn` -> `mirror_lagging`, GC pause, catchup on recovery; `FailClosed` -> `Err`).
//! 5. Total local checkpoint directory wipe -> full recovery from `ObjectStoreCheckpointFs` mirror.
//! 6. Double corruption (both primary and mirror corrupt) -> explicit `Err` (never proceeds).

#![forbid(unsafe_code)]

use std::fs;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    render_prometheus_metrics, FsSyncCheckpointStore, JobRunState, JobStatus,
    PersistedSyncCheckpoint, PipelineStageTimings, StageTimingMicros, SyncCheckpointStore,
};
use deltaring_connectors::{LocalFsBackend, ObjectStoreCheckpointFs, SyncObjectBackend};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope, FrameKind};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{
    CheckpointFs, CheckpointMirrorStats, LocalCheckpointFs, MirrorErrorPolicy,
    MirroredCheckpointFs, ScopedTempDir, VNodeState,
};

struct SumCounterOp;

impl OperatorCartridge for SumCounterOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "sum_counter",
            read_columns: &["v"],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let col = batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let sum: i64 = (0..col.len()).map(|i| col.value(i)).sum();
        let prev = state.get_scalar_i64("total_v").unwrap_or(0);
        state.set_scalar_i64("total_v", prev + sum);
        Ok(batch)
    }
}

#[derive(Debug)]
struct FaultyFs {
    inner: Arc<dyn CheckpointFs>,
    fail_writes: AtomicBool,
}

impl FaultyFs {
    fn new(inner: Arc<dyn CheckpointFs>) -> Self {
        Self { inner, fail_writes: AtomicBool::new(false) }
    }
}

impl CheckpointFs for FaultyFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        self.inner.exists(rel_path)
    }
    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        self.inner.read(rel_path)
    }
    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror write failure"));
        }
        self.inner.write_atomic(rel_path, bytes)
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror rename failure"));
        }
        self.inner.rename(from_rel, to_rel)
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror remove failure"));
        }
        self.inner.remove(rel_path)
    }
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        self.inner.list_dir(rel_dir)
    }
}

fn step_ring_epoch(rt: &mut DeterministicRingRuntime, epoch_id: u64, vals: &[i64]) {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vals.to_vec()))]).unwrap();
    let env = FrameEnvelope::new_data(7, 1, 0, epoch_id, (epoch_id * 100) as i64, 1, vals.len() as u32);
    rt.state_shards.mark_group_dirty(0);
    rt.step_frame(DeltaBatch::try_new(env, rb, None, None).unwrap()).unwrap();
    let b_env = FrameEnvelope::new_control(
        FrameKind::EpochBarrier,
        7,
        1,
        0,
        epoch_id,
        (epoch_id * 100) as i64,
        2,
    );
    rt.step_frame(DeltaBatch::new_control(b_env, schema)).unwrap();
}

fn read_state_total(rt: &DeterministicRingRuntime) -> i64 {
    (0..1024u16)
        .filter_map(|v| rt.state_shards.shard(v).and_then(|s| s.get_scalar_i64("total_v")))
        .sum()
}

fn commit_staged_epoch(
    rt: &mut DeterministicRingRuntime,
    coord: &mut CheckpointCoordinator,
    sync_store: &mut FsSyncCheckpointStore,
    epoch_id: u64,
    vals: &[i64],
) {
    step_ring_epoch(rt, epoch_id, vals);
    let staged = coord.stage_epoch(rt, epoch_id, epoch_id.to_le_bytes().to_vec()).unwrap();
    let ckpt = PersistedSyncCheckpoint {
        pipeline_id: 7,
        committed_epoch: epoch_id,
        ..PersistedSyncCheckpoint::default()
    };
    sync_store.save(&ckpt).unwrap();
    coord.publish_staged_epoch(rt, staged).unwrap();
}

fn flip_middle_byte(path: &std::path::Path) {
    let mut raw = fs::read(path).unwrap();
    let idx = raw.len() / 2;
    raw[idx] ^= 0xFF;
    fs::write(path, &raw).unwrap();
}

#[test]
fn s2_fault1_and_2_bitflip_and_halfwrite_auto_repair_ring_and_sync() {
    let tmp = ScopedTempDir::new("s2_bitflip_halfwrite");
    let p_root = tmp.path().join("primary");
    let m_root = tmp.path().join("mirror");
    let p_ring = p_root.join("ring/t1");
    let m_ring = m_root.join("ring/t1");

    let sync_fs: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::new(LocalCheckpointFs::new(&p_root)),
        Arc::new(LocalCheckpointFs::new(&m_root)),
        MirrorErrorPolicy::Warn,
    ));
    let ring_fs: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::new(LocalCheckpointFs::new(&p_ring)),
        Arc::new(LocalCheckpointFs::new(&m_ring)),
        MirrorErrorPolicy::Warn,
    ));

    let mut sync_store = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::clone(&sync_fs));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::clone(&ring_fs));

    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 1, &[10, 20]);
    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 2, &[30, 40]);
    assert_eq!(read_state_total(&rt), 100);

    // Fault 1: Bit-flip primary sync_manifest.json, ring manifest.json, and live group parquet file.
    let live_group_rel = coord
        .manifest()
        .groups
        .iter()
        .flatten()
        .find(|g| !g.parquet_file.is_empty())
        .unwrap()
        .parquet_file
        .clone();
    flip_middle_byte(&p_root.join("sync_manifest.json"));
    flip_middle_byte(&p_ring.join("manifest.json"));
    flip_middle_byte(&p_ring.join(&live_group_rel));

    // Restart fresh store + coordinator over mirrored FS -> auto-repairs all three corrupted files.
    let sync_fs2: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::new(LocalCheckpointFs::new(&p_root)),
        Arc::new(LocalCheckpointFs::new(&m_root)),
        MirrorErrorPolicy::Warn,
    ));
    let sync_store2 = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::clone(&sync_fs2));
    let loaded = sync_store2.load().unwrap().unwrap();
    assert_eq!(loaded.committed_epoch, 2);
    assert_eq!(sync_store2.mirror_stats().checkpoint_repairs_total, 1);

    let ring_fs2: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::new(LocalCheckpointFs::new(&p_ring)),
        Arc::new(LocalCheckpointFs::new(&m_ring)),
        MirrorErrorPolicy::Warn,
    ));
    let mut rt2 = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord2 = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::clone(&ring_fs2));
    let rec_ep = coord2.reconcile_staged_on_startup(&mut rt2, loaded.committed_epoch).unwrap();
    assert_eq!(rec_ep, 2);
    assert_eq!(read_state_total(&rt2), 100);
    assert!(
        coord2.mirror_stats().checkpoint_repairs_total >= 2,
        "expected both ring manifest and group parquet repaired, got {:?}",
        coord2.mirror_stats()
    );
    // Primary files are now repaired and readable standalone via LocalCheckpointFs.
    assert!(FsSyncCheckpointStore::new(&p_root).unwrap().load().unwrap().is_some());

    // Fault 2: Half-write truncation on primary sync_manifest.json and ring manifest.json.
    let raw_sync = fs::read(p_root.join("sync_manifest.json")).unwrap();
    fs::write(p_root.join("sync_manifest.json"), &raw_sync[..raw_sync.len() / 2]).unwrap();
    let raw_ring = fs::read(p_ring.join("manifest.json")).unwrap();
    fs::write(p_ring.join("manifest.json"), &raw_ring[..raw_ring.len() / 2]).unwrap();

    let sync_store3 = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_root)),
            Arc::new(LocalCheckpointFs::new(&m_root)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert_eq!(sync_store3.load().unwrap().unwrap().committed_epoch, 2);
    assert_eq!(sync_store3.mirror_stats().checkpoint_repairs_total, 1);

    let mut rt3 = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord3 = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_ring)),
            Arc::new(LocalCheckpointFs::new(&m_ring)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert_eq!(coord3.reconcile_staged_on_startup(&mut rt3, 2).unwrap(), 2);
    assert_eq!(read_state_total(&rt3), 100);
    assert_eq!(coord3.mirror_stats().checkpoint_repairs_total, 1);
}

#[test]
fn s2_fault3_lost_rename_stale_primary_repaired_from_newer_mirror() {
    let tmp = ScopedTempDir::new("s2_lost_rename");
    let p_root = tmp.path().join("primary");
    let m_root = tmp.path().join("mirror");
    let p_ring = p_root.join("ring/t1");
    let m_ring = m_root.join("ring/t1");

    let mut sync_store = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_root)),
            Arc::new(LocalCheckpointFs::new(&m_root)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_ring)),
            Arc::new(LocalCheckpointFs::new(&m_ring)),
            MirrorErrorPolicy::Warn,
        ),
    ));

    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 1, &[11, 19]);
    let stale_sync_ep1 = fs::read(p_root.join("sync_manifest.json")).unwrap();
    let stale_ring_ep1 = fs::read(p_ring.join("manifest.json")).unwrap();

    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 2, &[25, 45]);
    assert_eq!(read_state_total(&rt), 100);

    // Simulate lost directory-entry rename on primary: primary rolls back to valid epoch-1 manifests
    // while mirror already holds valid epoch-2 manifests.
    fs::write(p_root.join("sync_manifest.json"), &stale_sync_ep1).unwrap();
    fs::write(p_ring.join("manifest.json"), &stale_ring_ep1).unwrap();

    let sync_store2 = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_root)),
            Arc::new(LocalCheckpointFs::new(&m_root)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    let loaded = sync_store2.load().unwrap().unwrap();
    assert_eq!(loaded.committed_epoch, 2);
    assert_eq!(sync_store2.mirror_stats().checkpoint_repairs_total, 1);

    let mut rt2 = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord2 = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_ring)),
            Arc::new(LocalCheckpointFs::new(&m_ring)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert_eq!(coord2.reconcile_staged_on_startup(&mut rt2, 2).unwrap(), 2);
    assert_eq!(read_state_total(&rt2), 100);
    assert_eq!(coord2.mirror_stats().checkpoint_repairs_total, 1);
}

#[test]
fn s2_fault4_mirror_write_outage_warn_pause_gc_catchup_and_fail_closed() {
    let tmp = ScopedTempDir::new("s2_mirror_outage");
    let p_ring = tmp.path().join("primary_ring");
    let m_ring = tmp.path().join("mirror_ring");
    let mirror_raw = Arc::new(LocalCheckpointFs::new(&m_ring));
    let faulty_mirror = Arc::new(FaultyFs::new(Arc::clone(&mirror_raw) as Arc<dyn CheckpointFs>));

    let ring_fs: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::new(LocalCheckpointFs::new(&p_ring)),
        Arc::clone(&faulty_mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::Warn,
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord = CheckpointCoordinator::new(&p_ring, 7)
        .with_checkpoint_fs(Arc::clone(&ring_fs))
        .with_retain_checkpoints(1);

    // Epoch 1: healthy dual write.
    step_ring_epoch(&mut rt, 1, &[5, 5]);
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let ep1_group = coord
        .manifest()
        .groups
        .iter()
        .flatten()
        .find(|g| !g.parquet_file.is_empty())
        .unwrap()
        .parquet_file
        .clone();
    assert!(mirror_raw.exists(&ep1_group).unwrap());
    assert!(!coord.mirror_stats().mirror_lagging);

    // Inject mirror write outage -> Warn mode allows primary commit, marks lagging, pauses mirror GC.
    faulty_mirror.fail_writes.store(true, Ordering::Release);
    step_ring_epoch(&mut rt, 2, &[10, 10]);
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    coord.publish_staged_epoch(&mut rt, s2).unwrap();
    let st_outage = coord.mirror_stats();
    assert!(st_outage.mirror_lagging, "mirror must be flagged lagging during outage");
    assert!(st_outage.mirror_write_errors_total >= 1);
    assert!(
        mirror_raw.exists(&ep1_group).unwrap(),
        "mirror GC must pause while lagging so mirror's epoch-1 manifest stays valid"
    );

    // Mirror recovers -> next publish triggers catchup_mirror and clears mirror_lagging.
    faulty_mirror.fail_writes.store(false, Ordering::Release);
    step_ring_epoch(&mut rt, 3, &[20, 20]);
    let s3 = coord.stage_epoch(&mut rt, 3, vec![3]).unwrap();
    coord.publish_staged_epoch(&mut rt, s3).unwrap();
    assert!(
        !coord.mirror_stats().mirror_lagging,
        "mirror_lagging must clear after healthy publish catchup"
    );
    // Verify mirror alone now has valid epoch-3 manifest & all referenced group files!
    let mut rt_mirror_only = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord_mirror_only = CheckpointCoordinator::new(&m_ring, 7);
    assert_eq!(coord_mirror_only.reconcile_staged_on_startup(&mut rt_mirror_only, 3).unwrap(), 3);
    assert_eq!(read_state_total(&rt_mirror_only), 70);

    // FailClosed policy must reject mirror write failures immediately.
    let fc_tmp = ScopedTempDir::new("s2_fail_closed");
    let fc_mirror = Arc::new(FaultyFs::new(Arc::new(LocalCheckpointFs::new(fc_tmp.path().join("m")))));
    fc_mirror.fail_writes.store(true, Ordering::Release);
    let mut fc_store = FsSyncCheckpointStore::new(fc_tmp.path().join("p"))
        .unwrap()
        .with_checkpoint_fs(Arc::new(MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(fc_tmp.path().join("p"))),
            fc_mirror,
            MirrorErrorPolicy::FailClosed,
        )));
    assert!(fc_store.save(&PersistedSyncCheckpoint::default()).is_err());
}

#[test]
fn s2_fault5_total_local_wipe_recovers_from_object_store_mirror() {
    let tmp = ScopedTempDir::new("s2_objstore_wipe");
    let local_root = tmp.path().join("local_ckpt");
    let local_ring = local_root.join("ring/t1");
    let bucket_root = tmp.path().join("s3_bucket");
    let obj_backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&bucket_root).unwrap());

    let sync_obj_mirror: Arc<dyn CheckpointFs> =
        Arc::new(ObjectStoreCheckpointFs::new(Arc::clone(&obj_backend), "_deltaring_checkpoints/wipe_job").unwrap());
    let ring_obj_mirror: Arc<dyn CheckpointFs> = Arc::new(
        ObjectStoreCheckpointFs::new(Arc::clone(&obj_backend), "_deltaring_checkpoints/wipe_job/ring/t1").unwrap(),
    );

    let mut sync_store = FsSyncCheckpointStore::new(&local_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&local_root)),
            Arc::clone(&sync_obj_mirror),
            MirrorErrorPolicy::FailClosed,
        ),
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord = CheckpointCoordinator::new(&local_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&local_ring)),
            Arc::clone(&ring_obj_mirror),
            MirrorErrorPolicy::FailClosed,
        ),
    ));

    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 1, &[100, 200]);
    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 2, &[300, 400]);
    assert_eq!(read_state_total(&rt), 1000);

    // Completely wipe the local checkpoint directory (container / bare-metal NVMe loss).
    fs::remove_dir_all(&local_root).unwrap();
    assert!(!local_root.exists());

    // Restart from empty local_root + same ObjectStoreCheckpointFs mirror -> 100% lossless recovery.
    let sync_store2 = FsSyncCheckpointStore::new(&local_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&local_root)),
            sync_obj_mirror,
            MirrorErrorPolicy::Warn,
        ),
    ));
    let loaded = sync_store2.load().unwrap().unwrap();
    assert_eq!(loaded.committed_epoch, 2);
    assert_eq!(sync_store2.mirror_stats().checkpoint_repairs_total, 1);
    assert!(local_root.join("sync_manifest.json").is_file());

    let mut rt2 = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord2 = CheckpointCoordinator::new(&local_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&local_ring)),
            ring_obj_mirror,
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert_eq!(coord2.reconcile_staged_on_startup(&mut rt2, 2).unwrap(), 2);
    assert_eq!(read_state_total(&rt2), 1000);
    assert!(coord2.mirror_stats().checkpoint_repairs_total >= 2);
    assert!(local_ring.join("manifest.json").is_file());
}

#[test]
fn s2_fault6_double_corruption_fails_explicitly_and_metrics_render() {
    let tmp = ScopedTempDir::new("s2_double_corrupt");
    let p_root = tmp.path().join("primary");
    let m_root = tmp.path().join("mirror");
    let p_ring = p_root.join("ring/t1");
    let m_ring = m_root.join("ring/t1");

    let mut sync_store = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_root)),
            Arc::new(LocalCheckpointFs::new(&m_root)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_ring)),
            Arc::new(LocalCheckpointFs::new(&m_ring)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    commit_staged_epoch(&mut rt, &mut coord, &mut sync_store, 1, &[42]);

    // Corrupt BOTH primary and mirror.
    flip_middle_byte(&p_root.join("sync_manifest.json"));
    flip_middle_byte(&m_root.join("sync_manifest.json"));
    flip_middle_byte(&p_ring.join("manifest.json"));
    flip_middle_byte(&m_ring.join("manifest.json"));

    let sync_store2 = FsSyncCheckpointStore::new(&p_root).unwrap().with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_root)),
            Arc::new(LocalCheckpointFs::new(&m_root)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert!(sync_store2.load().is_err(), "double-corrupt sync_manifest must return Err");

    let mut rt2 = DeterministicRingRuntime::new(None, vec![Box::new(SumCounterOp)], None);
    let mut coord2 = CheckpointCoordinator::new(&p_ring, 7).with_checkpoint_fs(Arc::new(
        MirroredCheckpointFs::new(
            Arc::new(LocalCheckpointFs::new(&p_ring)),
            Arc::new(LocalCheckpointFs::new(&m_ring)),
            MirrorErrorPolicy::Warn,
        ),
    ));
    assert!(
        coord2.reconcile_staged_on_startup(&mut rt2, 1).is_err(),
        "double-corrupt ring manifest must return Err"
    );

    // Verify S0 stage timings + S2 checkpoint mirror metrics render cleanly to Prometheus format.
    let mut status = JobStatus::new("s2_metrics_job".into(), 7, "streaming", JobRunState::Streaming);
    status.stage_timings = PipelineStageTimings {
        total: StageTimingMicros {
            source_decode_us: 11,
            voq_dequeue_us: 22,
            ring_compute_us: 33,
            lowering_us: 44,
            fingerprint_us: 55,
            sink_prepare_us: 66,
            commit_ack_us: 77,
            epochs_timed: 1,
        },
        ..PipelineStageTimings::default()
    };
    status.checkpoint_mirror = CheckpointMirrorStats {
        checkpoint_repairs_total: 3,
        mirror_lagging: true,
        mirror_write_errors_total: 2,
    };
    let prom = render_prometheus_metrics(&status);
    assert!(prom.contains("deltaring_stage_duration_microseconds_total{job=\"s2_metrics_job\",stage=\"ring_compute\"} 33"));
    assert!(prom.contains("deltaring_stage_duration_microseconds_total{job=\"s2_metrics_job\",stage=\"sink_prepare\"} 66"));
    assert!(prom.contains("deltaring_checkpoint_repairs_total{job=\"s2_metrics_job\"} 3"));
    assert!(prom.contains("deltaring_checkpoint_mirror_lagging{job=\"s2_metrics_job\"} 1"));
    assert!(prom.contains("deltaring_checkpoint_mirror_write_errors_total{job=\"s2_metrics_job\"} 2"));
}
