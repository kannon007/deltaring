//! Round-5 U1 regressions for `deltaring-ring` (`R5-K-2`, `R5-K-3`, `R5-K-4`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

#![forbid(unsafe_code)]

use std::fs;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{
    deterministic_hash64, CartridgeContract, CoreError, DeltaBatch, FrameEnvelope, FrameKind,
};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, CheckpointManifest, DeterministicRingRuntime,
    EpochFileMeta, EvalContext, MinVolumeFilterCartridge, OperatorCartridge, OperatorStateSchema,
};
use deltaring_state::{CheckpointFs, LocalCheckpointFs, ScopedTempDir, VNodeState};

struct OtherStatefulOp;

impl OperatorCartridge for OtherStatefulOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "other_stateful",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(OperatorStateSchema {
            slot_id: 0,
            operator_kind: "other_stateful".to_string(),
            key_columns: vec!["symbol".to_string()],
            state_columns: vec!["cnt:I64".to_string()],
            config_compat_hash: 0x1234,
        })
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        Ok(batch)
    }
}

fn trade_batch(epoch: u64, price: f64) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec!["AAPL", "MSFT"])),
            Arc::new(Float64Array::from(vec![price, price + 1.0])),
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(7, 1, 0, epoch, (epoch * 1_000) as i64, 1, 2),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn barrier(epoch: u64) -> DeltaBatch {
    DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 1, 0, epoch, (epoch * 1_000) as i64, 1),
        Arc::new(Schema::empty()),
    )
}

#[derive(Debug)]
struct ListFailFs {
    inner: LocalCheckpointFs,
    fail_list_dir: Mutex<Option<&'static str>>,
    removed: Mutex<Vec<String>>,
    saw_remove: AtomicBool,
}

impl ListFailFs {
    fn new(inner: LocalCheckpointFs) -> Self {
        Self {
            inner,
            fail_list_dir: Mutex::new(None),
            removed: Mutex::new(Vec::new()),
            saw_remove: AtomicBool::new(false),
        }
    }
}

impl CheckpointFs for ListFailFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        self.inner.exists(rel_path)
    }
    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        self.inner.read(rel_path)
    }
    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        self.inner.write_atomic(rel_path, bytes)
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        self.inner.rename(from_rel, to_rel)
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        self.saw_remove.store(true, Ordering::Release);
        self.removed.lock().unwrap().push(rel_path.to_string());
        self.inner.remove(rel_path)
    }
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        if *self.fail_list_dir.lock().unwrap() == Some(rel_dir) {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                format!("injected list_dir failure on '{rel_dir}'"),
            ));
        }
        self.inner.list_dir(rel_dir)
    }
}

#[test]
fn r5_k2_gc_fails_closed_on_corrupt_retained_manifest_and_unreadable_list_dir() {
    let dir = ScopedTempDir::new("r5_k2_gc_fail_closed");
    let wrap = Arc::new(ListFailFs::new(LocalCheckpointFs::new(dir.path())));
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let mut coord = CheckpointCoordinator::new(dir.path(), 7)
        .with_retain_checkpoints(3)
        .with_checkpoint_fs(Arc::clone(&wrap) as Arc<dyn CheckpointFs>);

    for ep in 1..=3u64 {
        rt.step_frame(trade_batch(ep, 100.0 + ep as f64)).unwrap();
        rt.step_frame(barrier(ep)).unwrap();
        coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).unwrap();
    }

    // Plant an unpinned file so we can verify ZERO deletions happen when GC fails closed.
    wrap.write_atomic("groups/orphan_should_stay.parquet", b"keep").unwrap();
    wrap.removed.lock().unwrap().clear();
    wrap.saw_remove.store(false, Ordering::Release);

    // 1. Corrupt retained history manifest -> collect_gc_candidates MUST fail closed.
    let retained_hist = dir.join("history/manifest_e00000002.json");
    let saved_hist = fs::read(&retained_hist).unwrap();
    fs::write(&retained_hist, b"{corrupt").unwrap();
    assert!(coord.collect_gc_candidates().is_err());

    rt.step_frame(trade_batch(4, 104.0)).unwrap();
    rt.step_frame(barrier(4)).unwrap();
    coord.commit_epoch(&mut rt, 4, 4u64.to_le_bytes().to_vec()).unwrap();
    assert!(
        coord.last_gc_error().is_some(),
        "corrupt retained manifest must surface GC error"
    );
    assert!(
        !wrap.saw_remove.load(Ordering::Acquire),
        "GC must perform zero deletions when retained manifest is corrupt: {:?}",
        wrap.removed.lock().unwrap()
    );
    assert!(dir.join("groups/orphan_should_stay.parquet").is_file());

    // Restore valid retained manifest, then inject PermissionDenied on list_dir("") and list_dir("history").
    fs::write(&retained_hist, saved_hist).unwrap();
    for bad_dir in ["", "history"] {
        *wrap.fail_list_dir.lock().unwrap() = Some(bad_dir);
        let err = coord.collect_gc_candidates().unwrap_err();
        assert!(
            matches!(
                err,
                CoreError::StateStore(ref msg)
                    if msg.contains(&format!("injected list_dir failure on '{bad_dir}'"))
            ),
            "expected injected list_dir error for list_dir('{bad_dir}'), got {err:?}"
        );
    }
    *wrap.fail_list_dir.lock().unwrap() = Some("");
    rt.step_frame(trade_batch(5, 105.0)).unwrap();
    rt.step_frame(barrier(5)).unwrap();
    coord.commit_epoch(&mut rt, 5, 5u64.to_le_bytes().to_vec()).unwrap();
    assert!(!wrap.saw_remove.load(Ordering::Acquire));
    assert!(dir.join("groups/orphan_should_stay.parquet").is_file());
}

#[test]
fn r5_k3_causal_vwap_fingerprint_rejects_slot_shift_and_mixed_legacy_while_allowing_single_op_legacy() {
    let dir = ScopedTempDir::new("r5_k3_vwap_fp");
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let fps = rt.collect_state_schema_fingerprints();
    assert_eq!(fps.len(), 1);
    assert_eq!(fps[0].slot_id, 0);
    assert_eq!(fps[0].operator_kind, "causal_vwap_alpha");
    assert_eq!(fps[0].key_columns, vec!["symbol".to_string()]);
    assert_eq!(fps[0].state_columns, vec!["sum_pv:F64".to_string(), "sum_v:F64".to_string()]);
    assert_eq!(fps[0].config_compat_hash, deterministic_hash64(b"causal_vwap_alpha:v1"));

    let mut coord = CheckpointCoordinator::new(dir.path(), 7);
    rt.step_frame(trade_batch(1, 100.0)).unwrap();
    rt.step_frame(barrier(1)).unwrap();
    let manifest = coord.commit_epoch(&mut rt, 1, vec![]).unwrap().clone();
    assert_eq!(manifest.operator_state_fingerprints, fps);

    // 1. Shifting CausalVwapCartridge from slot 0 -> slot 1 MUST fail closed.
    let mut rt_shifted = DeterministicRingRuntime::new(
        None,
        vec![
            Box::new(MinVolumeFilterCartridge { min_volume: 1.0 }),
            Box::new(CausalVwapCartridge::new()),
        ],
        Some("vwap_factor".into()),
    );
    let err_shift = coord.preflight_upgrade_compat(&rt_shifted).unwrap_err();
    assert!(matches!(err_shift, CoreError::SchemaConflict { .. }), "got {err_shift:?}");
    let err_rec = coord
        .recover_and_catch_up(&mut rt_shifted, |_, _| Ok(Vec::<DeltaBatch>::new()))
        .unwrap_err();
    assert!(matches!(err_rec, CoreError::SchemaConflict { .. }), "got {err_rec:?}");

    // 2. Legacy single-op [CausalVwapCartridge] manifest with empty fingerprints loads cleanly.
    let legacy_dir = ScopedTempDir::new("r5_k3_vwap_legacy_single");
    let mut rt_leg = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let mut coord_leg = CheckpointCoordinator::new(legacy_dir.path(), 7);
    rt_leg.step_frame(trade_batch(1, 100.0)).unwrap();
    rt_leg.step_frame(barrier(1)).unwrap();
    let mut leg_m = coord_leg.commit_epoch(&mut rt_leg, 1, vec![]).unwrap().clone();
    leg_m.operator_state_fingerprints.clear();
    leg_m.checksum_u64 = leg_m.compute_checksum().unwrap();
    fs::write(legacy_dir.join("manifest.json"), serde_json::to_vec(&leg_m).unwrap()).unwrap();

    let mut rt_new = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    coord_leg.preflight_upgrade_compat(&rt_new).unwrap();
    let restored = coord_leg
        .recover_and_catch_up(&mut rt_new, |_, _| Ok(Vec::<DeltaBatch>::new()))
        .unwrap();
    assert_eq!(restored.committed_epoch, 1);

    // 3. Mixed legacy manifest [OtherStatefulOp@0] (len 1, VWAP absent) vs [OtherStatefulOp@0, VWAP@1]
    //    (len 2) fails closed per approved Decision #1.
    let mixed_dir = ScopedTempDir::new("r5_k3_vwap_legacy_mixed");
    let mut rt_mix_old = DeterministicRingRuntime::new(
        None,
        vec![Box::new(OtherStatefulOp)],
        None,
    );
    let mut coord_mix = CheckpointCoordinator::new(mixed_dir.path(), 7);
    rt_mix_old.step_frame(trade_batch(1, 100.0)).unwrap();
    rt_mix_old.step_frame(barrier(1)).unwrap();
    coord_mix.commit_epoch(&mut rt_mix_old, 1, vec![]).unwrap();

    let rt_mix_new = DeterministicRingRuntime::new(
        None,
        vec![Box::new(OtherStatefulOp), Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let err_mix = coord_mix.preflight_upgrade_compat(&rt_mix_new).unwrap_err();
    assert!(matches!(err_mix, CoreError::SchemaConflict { .. }), "got {err_mix:?}");
}

#[test]
fn r5_k4_checkpoint_io_local_fast_path_rejects_traversal_drive_prefix_and_nul() {
    let outer = ScopedTempDir::new("r5_k4_io_outer");
    let ckpt_dir = outer.join("ckpt");
    fs::create_dir_all(&ckpt_dir).unwrap();
    let outside_payload = b"outside-secret-file";
    fs::write(outer.join("escape.parquet"), outside_payload).unwrap();
    let outside_hash = deterministic_hash64(outside_payload);

    let bad_paths = [
        "../escape.parquet",
        "groups/../../escape.parquet",
        "C:/escape.parquet",
        "C:\\escape.parquet",
        "dlq/a\0b.parquet",
    ];
    for bad in bad_paths {
        let mut m = CheckpointManifest::empty(9);
        m.dlq_epoch_files.push(EpochFileMeta {
            epoch_id: 1,
            parquet_file: bad.to_string(),
            checksum_u64: outside_hash,
        });
        m.checksum_u64 = m.compute_checksum().unwrap();
        let bytes = serde_json::to_vec(&m).unwrap();
        fs::write(ckpt_dir.join("manifest.json"), &bytes).unwrap();

        let mut rt = DeterministicRingRuntime::new(None, vec![], None);
        let mut coord = CheckpointCoordinator::new(&ckpt_dir, 9);
        let err_rec = coord
            .recover_and_catch_up(&mut rt, |_, _| Ok(Vec::<DeltaBatch>::new()))
            .unwrap_err();
        assert!(
            matches!(err_rec, CoreError::StateStore(ref msg) if msg.contains("invalid checkpoint path")),
            "recover_and_catch_up must reject '{bad}' via SSOT validator, got {err_rec:?}"
        );
    }
}
