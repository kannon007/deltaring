//! Round-1 audit regressions for `deltaring-ring` (#186 P0 #2 and P1 #6):
//! - P0 #2: `reconcile_staged_on_startup` pre-publish lagging-mirror catchup under `FailClosed`
//!   (both `target == ring_ep + 1` and proactive catchup in `target == ring_ep`).
//! - P1 #6: `MirroredCheckpointFs` `mirror_gc_pending` discovery & cleanup of superseded files
//!   and orphaned `manifest_staged_e*.json` on mirror after transient mirror lag.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope, FrameKind};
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

struct SumOp;

impl OperatorCartridge for SumOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "sum_op",
            read_columns: &["v"],
            write_columns: &[],
            is_associative: false,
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
        let mut sum = state.get_scalar_i64("sum").unwrap_or(0);
        for r in 0..col.len() {
            sum += col.value(r);
        }
        state.set_scalar_i64("sum", sum);
        Ok(batch)
    }
}

fn data_frame(vnode: u16, epoch: u64, wm: i64, val: i64) -> DeltaBatch {
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vec![val]))]).unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 1, 1), rb, None, None).unwrap()
}

fn barrier_frame(epoch: u64, wm: i64) -> DeltaBatch {
    DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, epoch, wm, 1),
        val_schema(),
    )
}

#[derive(Debug, Default)]
struct MemMirrorFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    fail_writes: AtomicBool,
}

impl CheckpointFs for MemMirrorFs {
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
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror write error"));
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror rename error"));
        }
        let mut g = self.files.lock().unwrap();
        let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror remove error"));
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
fn p0_2_reconcile_staged_on_startup_catches_up_lagging_mirror_under_fail_closed() {
    let tmp = ScopedTempDir::new("r1_p0_2_fail_closed_reconcile");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(MemMirrorFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::FailClosed,
        ))
    };

    // Epoch 1 & Epoch 2 published cleanly to primary and mirror.
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());

    rt.step_frame(data_frame(0, 1, 100, 10)).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let mirror_e1_manifest = mirror.read("manifest.json").unwrap();
    let mirror_e1_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    let mirror_e1_group_bytes = mirror.read(&mirror_e1_group).unwrap();

    rt.step_frame(data_frame(0, 2, 200, 20)).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    coord.publish_staged_epoch(&mut rt, s2).unwrap();

    // Simulate crash between primary.rename and mirror.rename at epoch 2:
    // primary is at epoch 2, mirror is still at epoch 1!
    mirror.write_atomic("manifest.json", &mirror_e1_manifest).unwrap();
    mirror.write_atomic(&mirror_e1_group, &mirror_e1_group_bytes).unwrap();

    // Scenario A: Restart #1 at target_sync_epoch == 2 (ring_ep) with healthy mirror proactively heals mirror.
    let mut rt_r1 = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_r1 = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    assert_eq!(coord_r1.reconcile_staged_on_startup(&mut rt_r1, 2).unwrap(), 2);
    assert!(!coord_r1.mirror_stats().mirror_lagging, "target==ring_ep must proactively catch up lagging mirror");
    assert_eq!(mirror.read("manifest.json").unwrap(), primary.read("manifest.json").unwrap());

    // Scenario B: Re-create lagging mirror (primary=2, mirror=1), stage epoch 3 without publishing
    // (simulating crash after downstream commit of epoch 3 before publish_staged_epoch(3)),
    // then Restart #2 at target_sync_epoch == 3 (ring_ep + 1) under FailClosed MUST NOT wedge!
    mirror.write_atomic("manifest.json", &mirror_e1_manifest).unwrap();
    rt_r1.step_frame(data_frame(0, 3, 300, 30)).unwrap();
    rt_r1.step_frame(barrier_frame(3, 300)).unwrap();
    let _s3_unpub = coord_r1.stage_epoch(&mut rt_r1, 3, vec![3]).unwrap();
    // Simulate mirror missing epoch 3 group parquet and staged manifest before Restart #2.
    let ep3_group = format!("groups/group_00_epoch_{:08}.parquet", 3);
    mirror.remove(&ep3_group).unwrap();
    mirror.remove("manifest_staged_e3.json").unwrap();

    let mut rt_r2 = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_r2 = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    assert_eq!(
        coord_r2.reconcile_staged_on_startup(&mut rt_r2, 3).unwrap(),
        3,
        "reconcile_staged_on_startup must catch up lagging mirror before FailClosed rename"
    );
    assert!(!coord_r2.mirror_stats().mirror_lagging);
    assert_eq!(rt_r2.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(60));
    assert_eq!(mirror.read("manifest.json").unwrap(), primary.read("manifest.json").unwrap());
}

#[test]
fn p1_6_mirror_gc_pending_sweeps_superseded_files_and_orphaned_staged_manifest_after_lag() {
    let tmp = ScopedTempDir::new("r1_p1_6_mirror_gc_pending");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(MemMirrorFs::default());
    let fs: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::Warn,
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_checkpoint_fs(fs);

    // Epoch 1: healthy dual write.
    rt.step_frame(data_frame(0, 1, 100, 5)).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let ep1_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    assert!(mirror.exists(&ep1_group).unwrap());

    // Epoch 2: mirror fails during stage_epoch (group_e2 missing -> lagging),
    // then mirror briefly accepts manifest_staged_e2.json, and publish_staged_epoch(2)
    // withholds mirror rename (leaving manifest_staged_e2.json orphaned on mirror) and
    // primary GC removes ep1_group while mirror skips removal!
    mirror.fail_writes.store(true, Ordering::Release);
    rt.step_frame(data_frame(0, 2, 200, 10)).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    // Simulate mirror having an orphaned manifest_staged_e2.json left behind while rename is withheld.
    mirror.fail_writes.store(false, Ordering::Release);
    mirror
        .write_atomic("manifest_staged_e2.json", &primary.read("manifest_staged_e2.json").unwrap())
        .unwrap();
    mirror.fail_writes.store(true, Ordering::Release);
    coord.publish_staged_epoch(&mut rt, s2).unwrap();
    assert!(coord.mirror_stats().mirror_lagging);
    assert!(!primary.exists(&ep1_group).unwrap(), "primary GC deleted epoch 1 group");
    assert!(mirror.exists(&ep1_group).unwrap(), "mirror retained epoch 1 group during lag");
    assert!(mirror.exists("manifest_staged_e2.json").unwrap());

    // Epoch 3: mirror recovers -> catchup clears mirror_lagging, and post-publish GC MUST
    // still discover and delete BOTH ep1_group AND orphaned manifest_staged_e2.json on mirror!
    mirror.fail_writes.store(false, Ordering::Release);
    rt.step_frame(data_frame(0, 3, 300, 15)).unwrap();
    rt.step_frame(barrier_frame(3, 300)).unwrap();
    let s3 = coord.stage_epoch(&mut rt, 3, vec![3]).unwrap();
    coord.publish_staged_epoch(&mut rt, s3).unwrap();
    assert!(!coord.mirror_stats().mirror_lagging);

    let ep3_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    assert!(mirror.exists(&ep3_group).unwrap());
    assert!(!mirror.exists(&ep1_group).unwrap(), "superseded epoch 1 group leaked on mirror!");
    assert!(
        !mirror.exists("manifest_staged_e2.json").unwrap(),
        "orphaned manifest_staged_e2.json leaked on mirror!"
    );
    assert_eq!(mirror.list_dir("groups").unwrap(), primary.list_dir("groups").unwrap());
}
