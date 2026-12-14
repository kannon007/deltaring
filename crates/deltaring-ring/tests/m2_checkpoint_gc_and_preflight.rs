//! Real Filesystem Tests for M2 Slice-1 `B5.1` Checkpoint Retention/GC & `B4.2` Upgrade Preflight.
//!
//! Strictly `#![forbid(unsafe_code)]`, 100% real filesystem I/O (zero mocks).

#![forbid(unsafe_code)]

use std::fs;
use std::sync::Arc;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope, FrameKind};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, EvalContext,
    OperatorCartridge, OperatorStateSchema, SchemaEvolutionAligner,
};
use deltaring_state::{ScopedTempDir, VNodeState};

struct FingerprintedDummyOp {
    kind: &'static str,
    keys: Vec<String>,
    cols: Vec<String>,
    compat_hash: u64,
}

impl OperatorCartridge for FingerprintedDummyOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: self.kind,
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(OperatorStateSchema {
            slot_id: 0,
            operator_kind: self.kind.to_string(),
            key_columns: self.keys.clone(),
            state_columns: self.cols.clone(),
            config_compat_hash: self.compat_hash,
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

fn make_trade_batch(epoch: u64, price: f64) -> DeltaBatch {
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
    .expect("rb");
    DeltaBatch::try_new(
        FrameEnvelope::new_data(42, 1, 0, epoch, (epoch * 1_000) as i64, 1, 2),
        rb,
        None,
        None,
    )
    .expect("batch")
}

#[test]
fn checkpoint_gc_retains_last_n_sweeps_tmp_and_strictly_preserves_staged_manifests() {
    let dir = ScopedTempDir::new("m2_ckpt_gc_retain3");
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let mut coord = CheckpointCoordinator::new(dir.path(), 42).with_retain_checkpoints(3);

    // Plant a stray .tmp file AND an active manifest_staged_e00000099.json file.
    let stray_tmp = dir.join("stray_orphan.tmp");
    let active_staged = dir.join("manifest_staged_e00000099.json");
    fs::write(&stray_tmp, b"partial").expect("write tmp");
    fs::write(&active_staged, b"{\"staged\":true}").expect("write staged");

    let empty_schema = Arc::new(Schema::empty());
    for ep in 1..=40u64 {
        rt.step_frame(make_trade_batch(ep, 100.0 + ep as f64))
            .expect("data");
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(
                FrameKind::EpochBarrier,
                42,
                1,
                0,
                ep,
                (ep * 1_000) as i64,
                1,
            ),
            Arc::clone(&empty_schema),
        ))
        .expect("barrier");
        coord
            .commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec())
            .expect("commit epoch");
    }

    // 1. Live manifest.json must be at epoch 40.
    assert_eq!(coord.manifest().committed_epoch, 40);
    assert!(dir.join("manifest.json").is_file());

    // 2. history/ must retain exactly retain_checkpoints - 1 = 2 historical manifests (e38, e39).
    let mut hist_files: Vec<String> = fs::read_dir(dir.join("history"))
        .expect("history dir")
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    hist_files.sort();
    assert_eq!(
        hist_files,
        vec![
            "manifest_e00000038.json".to_string(),
            "manifest_e00000039.json".to_string(),
        ],
        "retain_checkpoints=3 must retain current + 2 historical manifests"
    );

    // 3. Superseded early group snapshots (e.g. group_00_epoch_00000001) must be GC'd while
    //    active group snapshot (group_00_epoch_00000033) & latest committed parquet remain!
    let group_files: Vec<String> = fs::read_dir(dir.join("groups"))
        .expect("groups dir")
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !group_files.iter().any(|f| f.contains("group_00_epoch_00000001")),
        "superseded epoch 1 group snapshot must have been GC'd: {group_files:?}"
    );
    assert!(
        group_files.iter().any(|f| f.contains("group_00_epoch_00000033")),
        "active epoch 33 group snapshot must be retained: {group_files:?}"
    );
    let committed_files: Vec<String> = fs::read_dir(dir.join("committed"))
        .expect("committed dir")
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        committed_files.iter().any(|f| f == "epoch_00000040.parquet"),
        "latest epoch 40 committed parquet must be retained: {committed_files:?}"
    );

    // 4. Stray *.tmp must be swept, while manifest_staged_e*.json MUST be strictly preserved!
    assert!(!stray_tmp.exists(), "stray *.tmp file must be swept by GC");
    assert!(
        active_staged.is_file(),
        "manifest_staged_e*.json MUST be strictly excluded from GC"
    );
}

#[test]
fn deferred_gc_queues_paths_strictly_after_atomic_publish() {
    let dir = ScopedTempDir::new("m2_deferred_gc");
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    );
    let mut coord = CheckpointCoordinator::new(dir.path(), 42)
        .with_retain_checkpoints(2)
        .with_deferred_gc(true);
    let empty_schema = Arc::new(Schema::empty());

    let mut total_queued = 0usize;
    for ep in 1..=6u64 {
        rt.step_frame(make_trade_batch(ep, 50.0 + ep as f64)).expect("data");
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 42, 1, 0, ep, (ep * 1_000) as i64, 1),
            Arc::clone(&empty_schema),
        ))
        .expect("bar");
        let staged = coord.stage_epoch(&mut rt, ep, Vec::new()).expect("stage");
        assert!(
            coord.take_pending_gc_paths().is_empty(),
            "GC candidates must NEVER be queued before manifest.json atomic publish"
        );
        coord.publish_staged_epoch(&mut rt, staged).expect("publish");
        let queued = coord.take_pending_gc_paths();
        for p in &queued {
            let name = p.file_name().unwrap().to_str().unwrap();
            assert_ne!(name, "manifest.json");
            assert!(!name.starts_with("manifest_staged_e"));
            let _ = fs::remove_file(p);
        }
        total_queued += queued.len();
    }
    assert!(total_queued > 0, "deferred GC must emit obsolete paths after publish");
}

#[test]
fn upgrade_preflight_passes_compatible_and_rejects_breaking_without_mutating_state() {
    let dir = ScopedTempDir::new("m2_upgrade_preflight");
    let schema_v1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
    ]));
    let mut rt_v1 = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(Arc::clone(&schema_v1), 1).unwrap()),
        vec![Box::new(FingerprintedDummyOp {
            kind: "stream_join",
            keys: vec!["id".into()],
            cols: vec!["val".into()],
            compat_hash: 0xAA55,
        })],
        None,
    );
    let mut coord = CheckpointCoordinator::new(dir.path(), 7);
    let rb = RecordBatch::try_new(
        Arc::clone(&schema_v1),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
        ],
    )
    .unwrap();
    rt_v1
        .step_frame(DeltaBatch::try_new(FrameEnvelope::new_data(7, 1, 0, 1, 100, 1, 2), rb, None, None).unwrap())
        .unwrap();
    rt_v1
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 1, 0, 1, 100, 1),
            Arc::clone(&schema_v1),
        ))
        .unwrap();
    coord.commit_epoch(&mut rt_v1, 1, vec![]).expect("commit e1");
    let manifest_bytes_before = fs::read(dir.join("manifest.json")).expect("read manifest");

    // 1. Compatible restart (identical fingerprints + additive nullable column): MUST PASS.
    let schema_v1_additive = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let rt_compat = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(schema_v1_additive, 2).unwrap()),
        vec![Box::new(FingerprintedDummyOp {
            kind: "stream_join",
            keys: vec!["id".into()],
            cols: vec!["val".into()],
            compat_hash: 0xAA55,
        })],
        None,
    );
    let coord2 = CheckpointCoordinator::new(dir.path(), 7);
    coord2
        .preflight_upgrade_compat(&rt_compat)
        .expect("compatible additive upgrade must pass preflight");

    // 2. Breaking operator config_compat_hash change: MUST FAIL FAST with ZERO disk mutation!
    let mut rt_breaking = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(Arc::clone(&schema_v1), 1).unwrap()),
        vec![Box::new(FingerprintedDummyOp {
            kind: "stream_join",
            keys: vec!["id".into()],
            cols: vec!["val".into()],
            compat_hash: 0xDEAD,
        })],
        None,
    );
    let mut coord3 = CheckpointCoordinator::new(dir.path(), 7);
    let err = coord3
        .recover_and_catch_up(&mut rt_breaking, |_, _| Ok(vec![]))
        .expect_err("breaking operator state fingerprint must fail fast on startup");
    assert!(
        matches!(err, CoreError::SchemaConflict { .. }),
        "expected CoreError::SchemaConflict, got {err:?}"
    );
    let manifest_bytes_after = fs::read(dir.join("manifest.json")).expect("read manifest after");
    assert_eq!(
        manifest_bytes_before, manifest_bytes_after,
        "failed preflight MUST leave persisted manifest.json 100% unmutated"
    );
}
