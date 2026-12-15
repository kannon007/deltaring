//! P2-FIX regression tests for `deltaring-ring`:
//! 1. Multi-epoch `CheckpointCoordinator::commit_epoch` (all buffered group snapshots + intermediate schema history).
//! 2. Epoch-0 baseline schema recovery (`initial_aligner = Some(v1)` and `None`) with mid-Epoch-1 DDL.
//! 3. `CreditBackpressureController` credit conservation (zero phantom credits under `poll_and_update` / `poll_on_ingest`).
//! 4. Atomic `DeterministicRingRuntime::step_frame` (ledger, `watermark_ts`, and Mode-B savepoint rollback on `Err`).
//! 5. `CheckpointCoordinator::commit_epoch` unconditional `store.flush_durable()` retry.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    evaluate_quota_watermark, slice_into_deltaring_frames, AtomicQuotaTracker, BackpressureAction,
    CheckpointCoordinator, CreditBackpressureController, DeterministicRingRuntime, EvalContext,
    MemoryQuotaMonitor, OperatorCartridge, SchemaEvolutionAligner,
};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore, VNodeState, SNAPSHOT_GROUPS};

fn schema_v1() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
    ]))
}

fn schema_v2() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("px", DataType::Float64, true),
    ]))
}

fn schema_v3() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("px", DataType::Float64, true),
        Field::new("tag", DataType::Utf8View, true),
    ]))
}

fn data_frame_v1(vnode: u16, epoch: u64, wm: i64, id: i64, sym: &str) -> DeltaBatch {
    let batch = RecordBatch::try_new(
        schema_v1(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringViewArray::from(vec![sym])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 1, 1);
    DeltaBatch::try_new(env, batch, None, None).unwrap()
}

fn data_frame_v2(vnode: u16, epoch: u64, wm: i64, id: i64, sym: &str, px: f64) -> DeltaBatch {
    let batch = RecordBatch::try_new(
        schema_v2(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringViewArray::from(vec![sym])),
            Arc::new(Float64Array::from(vec![px])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 2, 1);
    DeltaBatch::try_new(env, batch, None, None).unwrap()
}

fn data_frame_v3(
    vnode: u16,
    epoch: u64,
    wm: i64,
    id: i64,
    sym: &str,
    px: f64,
    tag: &str,
) -> DeltaBatch {
    let batch = RecordBatch::try_new(
        schema_v3(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringViewArray::from(vec![sym])),
            Arc::new(Float64Array::from(vec![px])),
            Arc::new(StringViewArray::from(vec![tag])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 3, 1);
    DeltaBatch::try_new(env, batch, None, None).unwrap()
}

fn ddl_frame(epoch: u64, wm: i64, schema: SchemaRef, ver: u32) -> DeltaBatch {
    let env = FrameEnvelope::new_control(FrameKind::SchemaEvolution, 1, 1, 0, epoch, wm, ver);
    DeltaBatch::new_control(env, schema)
}

fn barrier_frame(epoch: u64, wm: i64) -> DeltaBatch {
    let env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, epoch, wm, 1);
    DeltaBatch::new_control(env, schema_v1())
}

struct CountingOp;
impl OperatorCartridge for CountingOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "counting_op",
            read_columns: &[],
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
        let cur = state.get_scalar_i64("rows").unwrap_or(0);
        state.set_scalar_i64("rows", cur + batch.num_rows() as i64);
        Ok(batch)
    }
}

#[test]
fn multi_epoch_commit_persists_all_buffered_group_snapshots_and_intermediate_schemas() {
    let dir = ScopedTempDir::new("p2fix_multi_snap");
    let store = Arc::new(MemStateStore::new());
    let aligner = SchemaEvolutionAligner::new(schema_v1(), 1).unwrap();
    let mut rt = DeterministicRingRuntime::new(Some(aligner), vec![Box::new(CountingOp)], None)
        .with_mode_b(store);
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);

    let mut wal: Vec<(u64, DeltaBatch)> = Vec::new();
    let mut push = |rt: &mut DeterministicRingRuntime, ep: u64, f: DeltaBatch| {
        wal.push((ep, f.clone()));
        rt.step_frame(f).unwrap();
    };

    // Execute 4 epochs before a single commit_epoch(4), with distinct watermarks and DDL in Ep 2 & Ep 3:
    push(&mut rt, 1, data_frame_v1(0, 1, 100, 1, "A"));
    push(&mut rt, 1, barrier_frame(1, 100));

    push(&mut rt, 2, ddl_frame(2, 200, schema_v2(), 2));
    push(&mut rt, 2, data_frame_v2(1, 2, 200, 2, "B", 10.5));
    push(&mut rt, 2, barrier_frame(2, 200));

    push(&mut rt, 3, ddl_frame(3, 300, schema_v3(), 3));
    push(&mut rt, 3, data_frame_v3(2, 3, 300, 3, "C", 20.5, "ok"));
    push(&mut rt, 3, barrier_frame(3, 300));

    push(&mut rt, 4, data_frame_v3(3, 4, 400, 4, "D", 30.5, "ok"));
    push(&mut rt, 4, barrier_frame(4, 400));

    let manifest = coord.commit_epoch(&mut rt, 4, b"c4".to_vec()).unwrap().clone();

    // All 4 frozen groups (0, 1, 2, 3) MUST be persisted with their own epoch_id & watermark_ts!
    for (g, slot) in manifest.groups.iter().enumerate().take(4) {
        let gm = slot.as_ref().expect("group snapshot persisted");
        assert_eq!(gm.epoch_id, (g + 1) as u64);
        assert_eq!(gm.watermark_ts, ((g + 1) * 100) as i64);
        assert!(dir.join(&gm.parquet_file).exists());
    }
    // Schema history MUST record Epoch-0 baseline (v1) AND intermediate Ep 2 (v2) AND Ep 3 (v3):
    let hist: Vec<(u64, u32)> = manifest
        .schema_history
        .iter()
        .map(|e| (e.epoch_id, e.schema_ver))
        .collect();
    assert_eq!(hist, vec![(0, 1), (2, 2), (3, 3)]);

    // Recover into a fresh runtime and verify bit-exact convergence:
    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(CountingOp)], None)
        .with_mode_b(Arc::new(MemStateStore::new()));
    // Re-attach the same Mode-B store for staggered catch-up:
    rt_rec.set_mode_b(Arc::clone(rt.state_shards.mode_b().unwrap()));
    let mut coord_rec = CheckpointCoordinator::new(dir.path(), 1);
    coord_rec
        .recover_and_catch_up(&mut rt_rec, |from_ep, to_ep| {
            Ok(wal
                .iter()
                .filter(|(ep, _)| *ep >= from_ep && *ep <= to_ep)
                .map(|(_, f)| f.clone())
                .collect::<Vec<_>>())
        })
        .unwrap();
    for vid in 0..4u16 {
        assert_eq!(
            rt_rec.state_shards.shard(vid).unwrap().get_scalar_i64("rows"),
            Some(1)
        );
    }
}

#[test]
fn epoch0_baseline_schema_recovery_with_mid_epoch1_ddl_both_initial_some_and_none() {
    for start_with_v1 in [true, false] {
        let dir = ScopedTempDir::new(if start_with_v1 { "p2fix_ep0_some" } else { "p2fix_ep0_none" });
        let init_aligner = start_with_v1.then(|| SchemaEvolutionAligner::new(schema_v1(), 1).unwrap());
        let mut rt = DeterministicRingRuntime::new(init_aligner, vec![Box::new(CountingOp)], None);
        let mut coord = CheckpointCoordinator::new(dir.path(), 1);

        // Epoch 1 has pre-evolution v1 data (on vnode 1, group 1 - NOT snapshotted in Epoch 1!),
        // then mid-Epoch-1 DDL adding a non-nullable-like or nullable column (v2), then v2 data:
        let f1 = data_frame_v1(1, 1, 10, 1, "PRE");
        let f_ddl = ddl_frame(1, 20, schema_v2(), 2);
        let f2 = data_frame_v2(1, 1, 30, 2, "POST", 9.5);
        let f_bar = barrier_frame(1, 30);

        rt.step_frame(f1.clone()).unwrap();
        rt.step_frame(f_ddl.clone()).unwrap();
        rt.step_frame(f2.clone()).unwrap();
        rt.step_frame(f_bar.clone()).unwrap();

        let manifest = coord.commit_epoch(&mut rt, 1, b"ep1".to_vec()).unwrap().clone();
        assert_eq!(manifest.min_group_epoch(), 0);
        if start_with_v1 {
            assert_eq!(manifest.schema_history[0].epoch_id, 0);
            assert_eq!(manifest.schema_history[0].schema_ver, 1);
        } else {
            assert!(manifest.schema_history.iter().all(|e| e.epoch_id > 0));
        }

        // Crash recover into a fresh runtime (schema_aligner = None):
        // Pre-fix, recover_and_catch_up seeded v2 BEFORE Epoch 1 replay!
        let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(CountingOp)], None);
        let mut coord_rec = CheckpointCoordinator::new(dir.path(), 1);
        coord_rec
            .recover_and_catch_up(&mut rt_rec, |_from, _to| {
                Ok(vec![f1.clone(), f_ddl.clone(), f2.clone(), f_bar.clone()])
            })
            .unwrap();
        assert_eq!(rt_rec.state_shards.shard(1).unwrap().get_scalar_i64("rows"), Some(2));
        assert_eq!(rt_rec.schema_aligner.as_ref().unwrap().active_schema_ver(), 2);
    }
}

#[test]
fn backpressure_controller_conserves_credits_without_minting_phantoms() {
    let quota = Arc::new(AtomicQuotaTracker::new(1_000));
    let mut ctrl = CreditBackpressureController::new(
        Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
        Some(Arc::new(MemStateStore::new()) as Arc<dyn StateStore>),
        4,
    )
    .with_periodic_evict_interval(2);

    // Acquire 3 credits in Normal -> 1 available, 3 in flight.
    quota.record_alloc(400);
    assert!(ctrl.try_acquire_credit());
    assert!(ctrl.try_acquire_credit());
    assert!(ctrl.try_acquire_credit());
    assert_eq!(ctrl.in_flight_credits(), 3);
    assert_eq!(ctrl.available_credits(), 1);

    // Polling Normal again MUST NOT mint phantom credits!
    assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::Normal);
    assert_eq!(ctrl.in_flight_credits(), 3);
    assert_eq!(ctrl.available_credits(), 1);
    assert!(ctrl.try_acquire_credit());
    assert!(!ctrl.try_acquire_credit()); // 4 in flight == max_credits

    // Release all 4 -> transition to EvictColdCache (cap = 1).
    for _ in 0..4 {
        ctrl.release_credit();
    }
    quota.record_alloc(400); // 80%
    assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
    assert!(ctrl.try_acquire_credit());
    assert_eq!(ctrl.in_flight_credits(), 1);
    assert_eq!(ctrl.available_credits(), 0);

    // Trigger periodic eviction while 1 frame is still in flight -> MUST NOT mint a 2nd credit!
    assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
    assert_eq!(ctrl.poll_on_ingest().unwrap(), BackpressureAction::EvictColdCache);
    assert_eq!(ctrl.metrics().eviction_calls, 2);
    assert_eq!(ctrl.in_flight_credits(), 1);
    assert_eq!(ctrl.available_credits(), 0);
    assert!(!ctrl.try_acquire_credit());

    // Recover to Normal while 1 frame is still in flight -> available == 4 - 1 == 3.
    quota.record_dealloc(400);
    assert_eq!(ctrl.poll_and_update().unwrap(), BackpressureAction::Normal);
    assert_eq!(ctrl.in_flight_credits(), 1);
    assert_eq!(ctrl.available_credits(), 3);
}

#[test]
fn step_frame_rolls_back_ledger_watermark_and_mode_b_savepoint_on_pipeline_err() {
    struct FailOnSecondOp {
        fail_next: Arc<AtomicBool>,
    }
    impl OperatorCartridge for FailOnSecondOp {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "fail_on_second",
                read_columns: &[],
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
            let store = state.ensure_mode_b();
            let id = batch
                .payload
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            store.write_batch(
                state.vnode_id,
                state.slot_id,
                &[(format!("k:{id}").as_bytes(), Some(b"written"))],
            )?;
            if self.fail_next.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("injected mid-pipeline error".into()));
            }
            Ok(batch)
        }
    }

    let store = Arc::new(MemStateStore::new());
    let fail_next = Arc::new(AtomicBool::new(false));
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(FailOnSecondOp {
            fail_next: Arc::clone(&fail_next),
        })],
        None,
    )
    .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);

    // Frame 1 succeeds and writes Mode-B key "k:1" at watermark 100.
    rt.step_frame(data_frame_v1(0, 1, 100, 1, "A")).unwrap();
    assert_eq!(store.get(0, 0, b"k:1").unwrap(), Some(b"written".to_vec()));
    assert_eq!(rt.watermark_ts(), 100);

    // Frame 2 writes Mode-B key "k:2" at watermark 999 and then fails mid-pipeline.
    fail_next.store(true, Ordering::SeqCst);
    assert!(rt.step_frame(data_frame_v1(0, 1, 999, 2, "B")).is_err());

    // Key 1 MUST remain intact, Key 2 MUST be rolled back, watermark MUST be restored to 100,
    // and EpochBarrier MUST pass EpochIronLedger::verify()!
    assert_eq!(store.get(0, 0, b"k:1").unwrap(), Some(b"written".to_vec()));
    assert_eq!(store.get(0, 0, b"k:2").unwrap(), None);
    assert_eq!(rt.watermark_ts(), 100);
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    assert_eq!(rt.sealed_ledgers()[0].source_rows, 1);
    assert_eq!(rt.sealed_ledgers()[0].sink_committed_rows, 1);
}

#[test]
fn checkpoint_commit_epoch_retries_flush_durable_even_when_committed_epoch_already_advanced() {
    struct FlakyFlushStore {
        inner: MemStateStore,
        fail_flush_once: AtomicBool,
        flush_calls: AtomicUsize,
    }
    impl StateStore for FlakyFlushStore {
        fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
        fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> { self.inner.multi_get(v, s, ks, out) }
        fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> { self.inner.prefix_scan(v, s, p) }
        fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> { self.inner.write_batch(v, s, m) }
        fn commit_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.commit_epoch(e) }
        fn rollback_uncommitted(&self) -> Result<(), CoreError> { self.inner.rollback_uncommitted() }
        fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(e) }
        fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
        fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.inner.evict_cold_cache() }
        fn prepare_staggered_catchup(&self, t: u64, g: &[Option<u64>; SNAPSHOT_GROUPS]) -> Result<(), CoreError> { self.inner.prepare_staggered_catchup(t, g) }
        fn finish_staggered_catchup(&self) -> Result<(), CoreError> { self.inner.finish_staggered_catchup() }
        fn begin_savepoint(&self) -> Result<(), CoreError> { self.inner.begin_savepoint() }
        fn commit_savepoint(&self) -> Result<(), CoreError> { self.inner.commit_savepoint() }
        fn rollback_savepoint(&self) -> Result<(), CoreError> { self.inner.rollback_savepoint() }
        fn flush_durable(&self) -> Result<(), CoreError> {
            self.flush_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_flush_once.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("transient flush error".into()));
            }
            self.inner.flush_durable()
        }
    }

    let dir = ScopedTempDir::new("p2fix_flush_retry");
    let store = Arc::new(FlakyFlushStore {
        inner: MemStateStore::new(),
        fail_flush_once: AtomicBool::new(true),
        flush_calls: AtomicUsize::new(0),
    });
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(CountingOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);

    rt.step_frame(data_frame_v1(0, 1, 100, 1, "A")).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    assert_eq!(store.committed_epoch().unwrap(), 1);

    // First commit_epoch fails on flush_durable() even though committed_epoch == 1.
    assert!(coord.commit_epoch(&mut rt, 1, b"c1".to_vec()).is_err());
    assert_eq!(store.flush_calls.load(Ordering::SeqCst), 1);

    // Retrying commit_epoch MUST call flush_durable() again and succeed!
    let m = coord.commit_epoch(&mut rt, 1, b"c1".to_vec()).unwrap();
    assert_eq!(m.committed_epoch, 1);
    assert_eq!(store.flush_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn mode_a_taint_guard_and_failed_recovery_fail_closed_with_clean_recovery() {
    struct FailWhenArmedOp {
        armed: Arc<AtomicBool>,
    }
    impl OperatorCartridge for FailWhenArmedOp {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "fail_when_armed",
                read_columns: &[],
                write_columns: &[],
                is_associative: false,
                is_deterministic: true,
            }
        }
        fn process(
            &mut self,
            _ctx: &mut EvalContext,
            batch: DeltaBatch,
            _state: &mut VNodeState,
        ) -> Result<DeltaBatch, CoreError> {
            if self.armed.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("downstream failure".into()));
            }
            Ok(batch)
        }
    }

    struct FailCommitOnceStore {
        inner: MemStateStore,
        fail_commit: AtomicBool,
    }
    impl StateStore for FailCommitOnceStore {
        fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
        fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> { self.inner.multi_get(v, s, ks, out) }
        fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> { self.inner.prefix_scan(v, s, p) }
        fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> { self.inner.write_batch(v, s, m) }
        fn commit_epoch(&self, e: u64) -> Result<(), CoreError> {
            if self.fail_commit.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("transient commit_epoch err".into()));
            }
            self.inner.commit_epoch(e)
        }
        fn rollback_uncommitted(&self) -> Result<(), CoreError> { self.inner.rollback_uncommitted() }
        fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(e) }
        fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
        fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.inner.evict_cold_cache() }
        fn prepare_staggered_catchup(&self, t: u64, g: &[Option<u64>; SNAPSHOT_GROUPS]) -> Result<(), CoreError> { self.inner.prepare_staggered_catchup(t, g) }
        fn finish_staggered_catchup(&self) -> Result<(), CoreError> { self.inner.finish_staggered_catchup() }
        fn begin_savepoint(&self) -> Result<(), CoreError> { self.inner.begin_savepoint() }
        fn commit_savepoint(&self) -> Result<(), CoreError> { self.inner.commit_savepoint() }
        fn rollback_savepoint(&self) -> Result<(), CoreError> { self.inner.rollback_savepoint() }
    }

    // 1. Pre-mutation error (no Mode-A mutation before Err) leaves runtime untainted & rolls back watermark:
    let armed_pre = Arc::new(AtomicBool::new(true));
    let mut rt_pre = DeterministicRingRuntime::new(
        None,
        vec![Box::new(FailWhenArmedOp { armed: Arc::clone(&armed_pre) }), Box::new(CountingOp)],
        None,
    );
    assert!(rt_pre.step_frame(data_frame_v1(0, 1, 500, 1, "X")).is_err());
    assert!(!rt_pre.is_tainted(), "pre-mutation error must NOT taint runtime");
    assert_eq!(rt_pre.watermark_ts(), i64::MIN);
    rt_pre.step_frame(data_frame_v1(0, 1, 100, 2, "Y")).unwrap();
    assert_eq!(rt_pre.state_shards.shard(0).unwrap().slot(1).unwrap().get_scalar_i64("rows"), Some(1));

    // 2. Mid-chain Mode-A mutation (CountingOp) + downstream Err taints runtime; EpochBarrier atomicity + recovery:
    let dir = ScopedTempDir::new("p2fix_taint_recovery");
    let store = Arc::new(FailCommitOnceStore {
        inner: MemStateStore::new(),
        fail_commit: AtomicBool::new(true),
    });
    let armed = Arc::new(AtomicBool::new(false));
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CountingOp), Box::new(FailWhenArmedOp { armed: Arc::clone(&armed) })],
        None,
    )
    .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);

    let f1 = data_frame_v1(0, 1, 100, 1, "A");
    rt.step_frame(f1.clone()).unwrap();
    // EpochBarrier fails on store.commit_epoch -> current_ledger & watermark remain untouched, untainted:
    assert!(rt.step_frame(barrier_frame(1, 200)).is_err());
    assert!(!rt.is_tainted());
    assert!(rt.sealed_ledgers().is_empty());
    assert_eq!(rt.watermark_ts(), 100);
    // Retry EpochBarrier succeeds and commits checkpoint:
    let b1 = barrier_frame(1, 100);
    rt.step_frame(b1.clone()).unwrap();
    coord.commit_epoch(&mut rt, 1, b"ep1".to_vec()).unwrap();

    // Now arm downstream failure in Epoch 2: CountingOp mutates Mode-A, then FailWhenArmedOp fails -> TAINTED!
    armed.store(true, Ordering::SeqCst);
    assert!(rt.step_frame(data_frame_v1(0, 2, 300, 2, "B")).is_err());
    assert!(rt.is_tainted(), "partial Mode-A mutation must taint runtime");
    assert_eq!(rt.watermark_ts(), 100);
    assert!(rt.step_frame(data_frame_v1(0, 2, 350, 3, "C")).is_err());
    assert!(rt.step_frame_catchup(data_frame_v1(0, 2, 350, 3, "C"), &[None; SNAPSHOT_GROUPS]).is_err());

    // Failed recover_and_catch_up (injected replay_provider error) MUST leave runtime tainted (fail-closed):
    let failed_rec = coord.recover_and_catch_up(&mut rt, |_from, _to| -> Result<Vec<DeltaBatch>, CoreError> {
        Err(CoreError::StateStore("injected replay provider error".into()))
    });
    assert!(failed_rec.is_err());
    assert!(rt.is_tainted(), "failed recover_and_catch_up must keep runtime tainted");
    assert!(rt.step_frame(data_frame_v1(0, 2, 350, 3, "C")).is_err());

    // Subsequent clean recover_and_catch_up clears taint and restores healthy execution:
    coord
        .recover_and_catch_up(&mut rt, |_from, _to| Ok(vec![f1.clone(), b1.clone()]))
        .unwrap();
    assert!(!rt.is_tainted());
    assert_eq!(rt.state_shards.shard(0).unwrap().get_scalar_i64("rows"), Some(1));
    rt.step_frame(data_frame_v1(0, 2, 200, 4, "D")).unwrap();
    assert_eq!(rt.state_shards.shard(0).unwrap().get_scalar_i64("rows"), Some(2));
}

#[test]
fn recover_and_catch_up_with_min_ep_gt_zero_resets_stale_schema_aligner_on_reused_runtime() {
    use std::sync::Mutex;

    struct RecordColsOp {
        seen: Arc<Mutex<Vec<(u64, usize)>>>,
    }
    impl OperatorCartridge for RecordColsOp {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "record_cols",
                read_columns: &[],
                write_columns: &[],
                is_associative: true,
                is_deterministic: true,
            }
        }
        fn process(
            &mut self,
            ctx: &mut EvalContext,
            batch: DeltaBatch,
            state: &mut VNodeState,
        ) -> Result<DeltaBatch, CoreError> {
            self.seen.lock().unwrap().push((ctx.epoch_id, batch.payload.num_columns()));
            let cur = state.get_scalar_i64("rows").unwrap_or(0);
            state.set_scalar_i64("rows", cur + batch.num_rows() as i64);
            Ok(batch)
        }
    }

    let dir = ScopedTempDir::new("p2fix_min_ep_aligner_reset");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(RecordColsOp { seen: Arc::clone(&seen) })],
        None,
    );
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);
    let mut wal: Vec<(u64, DeltaBatch)> = Vec::new();

    // Run 33 epochs under schema_v1 (2 cols) with initial_aligner = None so all 32 groups have snapshots
    // and min_group_epoch() > 0! Route all frames to vnode 2 (group 2, snapshotted at ep 3 == min_ep)
    // so pre-DDL epochs 4..=33 are replayed during staggered catch-up.
    for ep in 1..=33u64 {
        let f = data_frame_v1(2, ep, (ep * 10) as i64, ep as i64, "V1");
        let b = barrier_frame(ep, (ep * 10) as i64);
        wal.push((ep, f.clone()));
        wal.push((ep, b.clone()));
        rt.step_frame(f).unwrap();
        rt.step_frame(b).unwrap();
    }

    // First SchemaEvolution occurs at epoch 34 (> min_ep):
    let ddl = ddl_frame(34, 340, schema_v2(), 2);
    let f34 = data_frame_v2(2, 34, 340, 34, "V2", 42.0);
    let b34 = barrier_frame(34, 340);
    wal.push((34, ddl.clone()));
    wal.push((34, f34.clone()));
    wal.push((34, b34.clone()));
    rt.step_frame(ddl).unwrap();
    rt.step_frame(f34).unwrap();
    rt.step_frame(b34).unwrap();

    let manifest = coord.commit_epoch(&mut rt, 34, b"ep34".to_vec()).unwrap().clone();
    let min_ep = manifest.min_group_epoch();
    assert!(min_ep > 0, "expected min_group_epoch > 0, got {min_ep}");
    assert_eq!(rt.schema_aligner.as_ref().unwrap().active_schema_ver(), 2);

    // Clear recorded observations and recover into the SAME reused `rt` (which currently holds stale Some(v2)!):
    seen.lock().unwrap().clear();
    coord
        .recover_and_catch_up(&mut rt, |from_ep, to_ep| {
            Ok(wal
                .iter()
                .filter(|(ep, _)| *ep >= from_ep && *ep <= to_ep)
                .map(|(_, f)| f.clone())
                .collect::<Vec<_>>())
        })
        .unwrap();

    let replayed = seen.lock().unwrap().clone();
    assert!(!replayed.is_empty());
    // Every replayed pre-DDL frame (ep <= 33) MUST have seen 2 columns (schema_v1), NOT 3 (stale schema_v2)!
    assert!(replayed.iter().any(|&(ep, _)| ep <= 33));
    for &(ep, ncols) in &replayed {
        if ep <= 33 {
            assert_eq!(ncols, 2, "pre-DDL epoch {ep} must see 2-col schema_v1, not stale v2");
        } else {
            assert_eq!(ncols, 3, "post-DDL epoch {ep} must see 3-col schema_v2");
        }
    }
    assert_eq!(rt.schema_aligner.as_ref().unwrap().active_schema_ver(), 2);
}

#[test]
fn commit_epoch_rejects_unsealed_frames_and_barrier_rejects_epoch_zero() {
    let dir = ScopedTempDir::new("p2fix_unsealed_and_ep0");
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(CountingOp)], None);
    let mut coord = CheckpointCoordinator::new(dir.path(), 1);

    // EpochBarrier(0) must be rejected:
    assert!(rt.step_frame(barrier_frame(0, 10)).is_err());

    // Seal epoch 1, then step a post-barrier data frame without sealing epoch 2:
    rt.step_frame(data_frame_v1(0, 1, 100, 1, "A")).unwrap();
    assert!(rt.has_unsealed_frames());
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    assert!(!rt.has_unsealed_frames());

    // Non-monotonic barrier (epoch 1 again) must be rejected:
    assert!(rt.step_frame(barrier_frame(1, 105)).is_err());

    rt.step_frame(data_frame_v1(0, 2, 110, 2, "B")).unwrap();
    assert!(rt.has_unsealed_frames());
    let err = coord
        .commit_epoch(&mut rt, 1, b"ep1".to_vec())
        .expect_err("commit_epoch must reject unsealed post-barrier frames");
    assert!(err.to_string().contains("unsealed post-barrier frames"), "unexpected err: {err}");
}

#[test]
fn slice_into_deltaring_frames_rejects_short_z_weights_and_quota_handles_u64_max() {
    let rb = RecordBatch::try_new(
        schema_v1(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec!["A", "B", "C"])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 10, 1, 3);
    let err = slice_into_deltaring_frames(env, &rb, Some(&[1, -1]), 2)
        .expect_err("short z_weights must fail with MaskLengthMismatch");
    assert!(matches!(err, CoreError::MaskLengthMismatch { expected: 3, actual: 2 }));

    // Empty batch with non-empty z_weights must also fail BEFORE `if total == 0`:
    let empty = RecordBatch::new_empty(schema_v1());
    let err_empty = slice_into_deltaring_frames(env, &empty, Some(&[1]), 2)
        .expect_err("mismatched z_weights on empty batch must fail");
    assert!(matches!(err_empty, CoreError::MaskLengthMismatch { expected: 0, actual: 1 }));

    // Quota watermark overflow guard at u64::MAX:
    assert_eq!(
        evaluate_quota_watermark(u64::MAX, u64::MAX),
        BackpressureAction::FreezeSourceCredits
    );
}
