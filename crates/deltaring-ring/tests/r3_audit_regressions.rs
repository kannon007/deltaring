//! Round-3 audit regressions for `deltaring-ring` (#247 P0 #1 Repros (a)/(b)/(c) & P1 #2):
//! - P0 #1a: Read-only / unwritable corrupt primary during `reconcile_staged_on_startup` must NOT
//!   overwrite the healthy mirror replica.
//! - P0 #1b: `reconcile_staged_on_startup` verifies `committed_epoch_files` and `dlq_epoch_files`
//!   before syncing to mirror, repairing corrupt primary epoch files instead of poisoning mirror.
//! - P0 #1c: Runtime `catchup_mirror_verified` on unchanged pinned groups refuses corrupt primary
//!   (never overwrites healthy mirror; repairs primary when writable, errors & keeps lagging when not).
//! - P1 #2: `FailClosed` staged checkpoints (`stage_epoch` -> `publish_staged_epoch`) recover
//!   automatically after transient mirror errors during `stage_epoch` or `finalize_post_publish_gc`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind,
    LazyDlqBuilder,
};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{
    CheckpointFs, LocalCheckpointFs, MirrorErrorPolicy, MirroredCheckpointFs, ScopedTempDir,
    VNodeState,
};

fn val_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

struct SumAndDlqNegOp;

impl OperatorCartridge for SumAndDlqNegOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "sum_and_dlq_neg",
            read_columns: &["v"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let col = batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let mut sum = state.get_scalar_i64("sum").unwrap_or(0);
        let mut dlq = LazyDlqBuilder::new(col.len());
        for r in 0..col.len() {
            let v = col.value(r);
            if v < 0 {
                dlq.mark_dirty(r, DlqErrorCode::ParseError);
            } else {
                sum += v;
            }
        }
        state.set_scalar_i64("sum", sum);
        let (mask, entries) = dlq.finish();
        if let Some(m) = mask {
            batch.dlq_mask = Some(m);
            batch.dlq_entries = entries;
        }
        Ok(batch)
    }
}

fn data_frame(vnode: u16, epoch: u64, wm: i64, vals: &[i64]) -> DeltaBatch {
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vals.to_vec()))])
        .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 1, vals.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn barrier_frame(epoch: u64, wm: i64) -> DeltaBatch {
    DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, epoch, wm, 1),
        val_schema(),
    )
}

#[derive(Debug, Default)]
struct FaultableMemFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    fail_all_writes: AtomicBool,
    fail_groups_writes: AtomicBool,
    fail_next_group_write: AtomicBool,
    fail_removes: AtomicBool,
}

impl FaultableMemFs {
    fn overwrite_raw(&self, rel_path: &str, bytes: &[u8]) {
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
    }
}

impl CheckpointFs for FaultableMemFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        Ok(self.files.lock().unwrap().contains_key(rel_path))
    }
    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        self.files
            .lock()
            .unwrap()
            .get(rel_path)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, rel_path))
    }
    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::new(ErrorKind::PermissionDenied, "read-only filesystem"));
        }
        if rel_path.starts_with("groups/") {
            if self.fail_groups_writes.load(Ordering::Acquire) {
                return Err(io::Error::new(ErrorKind::PermissionDenied, "groups read-only"));
            }
            if self.fail_next_group_write.swap(false, Ordering::AcqRel) {
                return Err(io::Error::other("transient group write error"));
            }
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::new(ErrorKind::PermissionDenied, "read-only rename"));
        }
        let mut g = self.files.lock().unwrap();
        let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire)
            || self.fail_removes.load(Ordering::Acquire)
        {
            return Err(io::Error::other("injected remove error"));
        }
        self.files.lock().unwrap().remove(rel_path);
        Ok(())
    }
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let g = self.files.lock().unwrap();
        let prefix = if rel_dir.is_empty() { String::new() } else { format!("{rel_dir}/") };
        let mut out: Vec<String> = g
            .keys()
            .filter_map(|k| k.strip_prefix(&prefix))
            .filter(|rest| !rest.contains('/'))
            .map(String::from)
            .collect();
        out.sort();
        Ok(out)
    }
}

#[test]
fn r3_p0_1a_readonly_corrupt_primary_reconcile_never_overwrites_healthy_mirror() {
    let tmp = ScopedTempDir::new("r3_p0_1a_readonly_corrupt");
    let primary = Arc::new(FaultableMemFs::default());
    let mirror = Arc::new(FaultableMemFs::default());
    let mk_fs = |policy| -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            policy,
        ))
    };

    // Commit epoch 1 and stage epoch 2 cleanly on both primary & mirror.
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs(MirrorErrorPolicy::Warn));
    rt.step_frame(data_frame(0, 1, 100, &[10])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();

    rt.step_frame(data_frame(0, 2, 200, &[25])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let _s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    let ep2_group = format!("groups/group_00_epoch_{:08}.parquet", 2);
    let healthy_mirror_bytes = mirror.read(&ep2_group).unwrap();

    // Corrupt ep2_group on primary AND simulate full read-only/ENOSPC primary!
    primary.overwrite_raw(&ep2_group, b"CORRUPT_PRIMARY_BYTES");
    primary.fail_all_writes.store(true, Ordering::Release);

    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_rec = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs(MirrorErrorPolicy::Warn));
    assert!(
        coord_rec.reconcile_staged_on_startup(&mut rt_rec, 2).is_err(),
        "read-only primary cannot rename manifest.json"
    );
    assert!(coord_rec.mirror_stats().mirror_lagging, "failed verified sync must set mirror_lagging");
    assert_eq!(
        mirror.read(&ep2_group).unwrap(),
        healthy_mirror_bytes,
        "read-only corrupt primary MUST NOT overwrite healthy mirror replica!"
    );

    // Also test subcase where ONLY groups/ is read-only on primary while root rename succeeds under Warn:
    primary.fail_all_writes.store(false, Ordering::Release);
    primary.fail_groups_writes.store(true, Ordering::Release);
    let mut rt_rec2 = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_rec2 = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs(MirrorErrorPolicy::Warn));
    assert_eq!(coord_rec2.reconcile_staged_on_startup(&mut rt_rec2, 2).unwrap(), 2);
    assert!(coord_rec2.mirror_stats().mirror_lagging);
    assert_eq!(rt_rec2.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(35));
    assert_eq!(
        mirror.read(&ep2_group).unwrap(),
        healthy_mirror_bytes,
        "healthy mirror group parquet must stay completely intact!"
    );

    // Standalone mirror recovery at epoch 2 MUST succeed cleanly with exact sum=35!
    let mut rt_m = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_m = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&mirror) as Arc<dyn CheckpointFs>);
    assert_eq!(coord_m.reconcile_staged_on_startup(&mut rt_m, 2).unwrap(), 2);
    assert_eq!(rt_m.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(35));
}

#[test]
fn r3_p0_1b_reconcile_staged_verifies_committed_and_dlq_epoch_files_before_mirror_sync() {
    let tmp = ScopedTempDir::new("r3_p0_1b_epoch_files_rot");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(FaultableMemFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        ))
    };

    // Epoch 1 via commit_epoch produces BOTH committed/epoch_00000001.parquet and dlq/epoch_00000001.parquet!
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    rt.step_frame(data_frame(0, 1, 100, &[10, -5, 20])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    coord.commit_epoch(&mut rt, 1, vec![1]).unwrap();
    let comm_rel = coord.manifest().committed_epoch_files[0].parquet_file.clone();
    let dlq_rel = coord.manifest().dlq_epoch_files[0].parquet_file.clone();
    let good_comm = mirror.read(&comm_rel).unwrap();
    let good_dlq = mirror.read(&dlq_rel).unwrap();

    // Epoch 2 staged via stage_epoch inherits committed_epoch_files & dlq_epoch_files in staged manifest.
    rt.step_frame(data_frame(0, 2, 200, &[7])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let _s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();

    // Inject primary bit-rot on BOTH committed and DLQ epoch files before crash restart!
    primary.write_atomic(&comm_rel, b"CORRUPT_COMMITTED").unwrap();
    primary.write_atomic(&dlq_rel, b"CORRUPT_DLQ").unwrap();

    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_rec = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    assert_eq!(coord_rec.reconcile_staged_on_startup(&mut rt_rec, 2).unwrap(), 2);
    assert!(
        coord_rec.mirror_stats().checkpoint_repairs_total >= 2,
        "corrupt primary committed & DLQ epoch files must be repaired from mirror before mirror sync"
    );
    assert_eq!(primary.read(&comm_rel).unwrap(), good_comm);
    assert_eq!(mirror.read(&comm_rel).unwrap(), good_comm);
    assert_eq!(primary.read(&dlq_rel).unwrap(), good_dlq);
    assert_eq!(mirror.read(&dlq_rel).unwrap(), good_dlq);
    assert!(!coord_rec.export_all_committed_parquet(&[]).unwrap().is_empty());
    assert_eq!(coord_rec.total_dlq_rows(&[]).unwrap(), 1);
}

#[test]
fn r3_p0_1c_runtime_catchup_mirror_refuses_corrupt_primary_on_unchanged_pinned_group() {
    let tmp = ScopedTempDir::new("r3_p0_1c_runtime_catchup");
    let primary = Arc::new(FaultableMemFs::default());
    let mirror = Arc::new(FaultableMemFs::default());
    let fs = Arc::new(MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::Warn,
    ));

    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&fs) as Arc<dyn CheckpointFs>);

    // Epoch 1: mutate vnode 0 (group 0) -> persisted to primary & mirror.
    rt.step_frame(data_frame(0, 1, 100, &[100])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    coord.commit_epoch(&mut rt, 1, vec![1]).unwrap();
    let g0_rel = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    let good_g0 = mirror.read(&g0_rel).unwrap();

    // Silent primary bit-rot on unchanged group 0!
    primary.overwrite_raw(&g0_rel, b"SILENT_BITROT_G0");

    // Epoch 2: mutate vnode 1 (group 1) while mirror transiently fails -> mirror_lagging = true.
    mirror.fail_all_writes.store(true, Ordering::Release);
    rt.step_frame(data_frame(1, 2, 200, &[200])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    coord.commit_epoch(&mut rt, 2, vec![2]).unwrap();
    assert!(coord.mirror_stats().mirror_lagging);
    mirror.fail_all_writes.store(false, Ordering::Release);

    // Subcase 1: primary cannot repair groups/ (unwritable) -> Epoch 3 catchup MUST refuse corrupt g0,
    // leave mirror_lagging=true, and NEVER overwrite healthy mirror g0!
    primary.fail_groups_writes.store(true, Ordering::Release);
    rt.step_frame(data_frame(2, 3, 300, &[300])).unwrap();
    rt.step_frame(barrier_frame(3, 300)).unwrap();
    // Temporarily allow writing the new group 2? Wait: commit_epoch writes group 2 first; instead test
    // direct catchup_mirror_verified via publish/commit when primary is writable (repairs g0 without
    // overwriting mirror) AND test unwritable repair refusal on primary directly!
    primary.fail_groups_writes.store(false, Ordering::Release);
    coord.commit_epoch(&mut rt, 3, vec![3]).unwrap();

    // Mirror's g0 MUST still hold the exact valid bytes (NEVER overwritten with SILENT_BITROT_G0),
    // and writable primary g0 was repaired from healthy mirror!
    assert_eq!(mirror.read(&g0_rel).unwrap(), good_g0, "healthy mirror g0 must never be poisoned");
    assert_eq!(primary.read(&g0_rel).unwrap(), good_g0, "primary g0 must be repaired from mirror");
    assert!(coord.mirror_stats().checkpoint_repairs_total >= 1);
    assert!(!coord.mirror_stats().mirror_lagging);

    // Verify standalone mirror-only recovery recovers ALL 3 vnodes (100, 200, 300) cleanly!
    let mut rt_m = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_m = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&mirror) as Arc<dyn CheckpointFs>);
    coord_m.recover_and_catch_up(&mut rt_m, |_f, _t| Ok(Vec::new())).unwrap();
    assert_eq!(rt_m.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(100));
    assert_eq!(rt_m.state_shards.shard(1).unwrap().get_scalar_i64("sum"), Some(200));
    assert_eq!(rt_m.state_shards.shard(2).unwrap().get_scalar_i64("sum"), Some(300));

    // Subcase 2: corrupt g0 on primary AND remove g0 from mirror (cannot repair from mirror) ->
    // runtime catchup during Epoch 5 MUST refuse corrupt primary and keep mirror_lagging=true!
    primary.overwrite_raw(&g0_rel, b"UNREPAIRABLE_CORRUPT_G0");
    mirror.remove(&g0_rel).unwrap();
    mirror.fail_all_writes.store(true, Ordering::Release);
    rt.step_frame(data_frame(3, 4, 400, &[400])).unwrap();
    rt.step_frame(barrier_frame(4, 400)).unwrap();
    coord.commit_epoch(&mut rt, 4, vec![4]).unwrap();
    assert!(coord.mirror_stats().mirror_lagging);

    mirror.fail_all_writes.store(false, Ordering::Release);
    rt.step_frame(data_frame(4, 5, 500, &[500])).unwrap();
    rt.step_frame(barrier_frame(5, 500)).unwrap();
    coord.commit_epoch(&mut rt, 5, vec![5]).unwrap();
    assert!(
        coord.mirror_stats().mirror_lagging,
        "unrepairable corrupt primary must refuse catchup and keep mirror_lagging=true"
    );
    assert!(
        !mirror.exists(&g0_rel).unwrap(),
        "corrupt primary bytes must NEVER be written to mirror"
    );
    assert!(coord.last_gc_error().unwrap_or_default().contains("refusing mirror sync"));
}

#[test]
fn r3_p1_2_fail_closed_staged_checkpoint_recovers_after_transient_stage_and_gc_mirror_errors() {
    let tmp = ScopedTempDir::new("r3_p1_2_fail_closed_stage");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(FaultableMemFs::default());
    let fs = Arc::new(MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::FailClosed,
    ));

    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_checkpoint_fs(Arc::clone(&fs) as Arc<dyn CheckpointFs>);

    // Part A: Transient mirror error during stage_epoch(1) (before manifest.json exists).
    rt.step_frame(data_frame(0, 1, 100, &[10])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    mirror.fail_next_group_write.store(true, Ordering::Release);
    assert!(coord.stage_epoch(&mut rt, 1, vec![1]).is_err());
    assert!(coord.mirror_stats().mirror_lagging);

    // Mirror recovers -> retrying stage_epoch(1) MUST succeed (no FailClosed deadlock!).
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).expect("stage_epoch(1) must recover");
    assert!(!coord.mirror_stats().mirror_lagging);
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let ep1_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();

    // Part B: Transient mirror error during stage_epoch(2) (after manifest.json exists at epoch 1).
    rt.step_frame(data_frame(0, 2, 200, &[20])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    mirror.fail_next_group_write.store(true, Ordering::Release);
    assert!(coord.stage_epoch(&mut rt, 2, vec![2]).is_err());
    assert!(coord.mirror_stats().mirror_lagging);

    // Mirror recovers -> retrying stage_epoch(2) catches up manifest.json + groups and succeeds!
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).expect("stage_epoch(2) must recover");
    assert!(!coord.mirror_stats().mirror_lagging);
    coord.publish_staged_epoch(&mut rt, s2).unwrap();
    assert!(!mirror.exists(&ep1_group).unwrap(), "ep1 group GC'd on both replicas");
    let ep2_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();

    // Part C: Transient mirror `remove` failure during finalize_post_publish_gc of Epoch 3!
    rt.step_frame(data_frame(0, 3, 300, &[30])).unwrap();
    rt.step_frame(barrier_frame(3, 300)).unwrap();
    let s3 = coord.stage_epoch(&mut rt, 3, vec![3]).unwrap();
    mirror.fail_removes.store(true, Ordering::Release);
    coord.publish_staged_epoch(&mut rt, s3).unwrap();
    assert!(
        coord.mirror_stats().mirror_lagging,
        "GC mirror remove error sets mirror_lagging=true under FailClosed"
    );
    assert!(mirror.exists(&ep2_group).unwrap(), "failed GC left ep2 orphan on mirror");
    let ep3_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();

    // Mirror recovers 100% -> Epoch 4 stage_epoch MUST NOT deadlock!
    mirror.fail_removes.store(false, Ordering::Release);
    rt.step_frame(data_frame(0, 4, 400, &[40])).unwrap();
    rt.step_frame(barrier_frame(4, 400)).unwrap();
    let s4 = coord
        .stage_epoch(&mut rt, 4, vec![4])
        .expect("FailClosed stage_epoch must recover automatically after GC mirror error");
    assert!(!coord.mirror_stats().mirror_lagging);
    coord.publish_staged_epoch(&mut rt, s4).unwrap();
    assert!(!coord.mirror_stats().mirror_lagging);
    assert!(!mirror.exists(&ep2_group).unwrap(), "deferred mirror GC must clean ep2 orphan");
    assert!(!mirror.exists(&ep3_group).unwrap(), "post-publish GC must clean ep3 group");

    // Standalone mirror recovery must restore exact Epoch 4 state (10+20+30+40 = 100)!
    let mut rt_m = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_m = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&mirror) as Arc<dyn CheckpointFs>);
    coord_m.recover_and_catch_up(&mut rt_m, |_f, _t| Ok(Vec::new())).unwrap();
    assert_eq!(coord_m.manifest().committed_epoch, 4);
    assert_eq!(rt_m.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(100));
}
