//! 100% REAL Zero-Mock OS Subprocess E2E Tests for `deltaring dry-run` & `deltaring diff` (`B1.4`).
//!
//! 1. `deltaring dry-run <job.yaml> --limit 3 --json`: real Local Iceberg v2 source + real `.wat`
//!    Wasm transform producing both valid rows and a Wasm-trapped DLQ row -> verifies ZERO sink
//!    files and ZERO checkpoint files written, accurate column preview, DLQ row capture, and
//!    balanced 5-term Iron Ledger (`source + synth == sink + filt + dlq`).
//! 2. `deltaring dry-run --inspect-sink`: real pre-existing narrow sink table (`Int32` vs `Int64`)
//!    detects real numeric overflow DLQ row without modifying the sink table.
//! 3. `deltaring diff old.yaml new.yaml --json`: real `sync_manifest.json` + real `ring/t1/manifest.json`
//!    Parquet checkpoint -> verifies `ReloadSafe` (exit 0), `RestartRequired` (exit 0), and
//!    `BreakingRequiresReset` (exit 1) plus real Ring Parquet schema inspection.

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    BatchTransformStage, ChangelogBatch, FsSyncCheckpointStore, JobExitSummary,
    PersistedSyncCheckpoint, RingTransformStage, SyncCheckpointStore, TableId,
};
use deltaring_connectors::{IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::{CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime};
use deltaring_state::ScopedTempDir;

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn wat_trap_on_negative() -> &'static str {
    r#"(module (memory (export "memory") 2) (global $bump (mut i32) (i32.const 1024))
      (func (export "deltaring_abi_version") (result i32) (i32.const 1))
      (func (export "deltaring_alloc") (param $len i32) (result i32) (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
        (local.get $ptr))
      (func (export "deltaring_process_f64") (param $in i32) (param $z i32) (param $valid i32)
        (param $out i32) (param $dlq i32) (param $len i32) (result i32) (local $i i32) (local $v f64)
        (block $done (loop $lp (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
          (local.set $v (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3)))))
          (if (f64.lt (local.get $v) (f64.const 0.0))
            (then (i32.store8 (i32.add (local.get $dlq) (local.get $i)) (i32.const 1)))
            (else (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
              (f64.mul (local.get $v) (f64.const 2.0)))))
          (local.set $i (i32.add (local.get $i) (i32.const 1))) (br $lp))) (i32.const 0)))"#
}

#[test]
fn real_cli_dry_run_and_diff_e2e() {
    let dir = ScopedTempDir::new("cli_dry_run_diff_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg_never_created");
    let ckpt_dir = dir.join("ckpt_never_created");
    let wat_path = dir.join("check_positive.wat");
    fs::write(&wat_path, wat_trap_on_negative()).unwrap();

    // Seed real Local Iceberg v2 source (5 rows: row 2 has negative price -> Wasm DLQ!).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(StringViewArray::from(vec!["BTC", "BAD", "ETH", "SOL", "NVDA"])),
            Arc::new(Float64Array::from(vec![100.0, -5.0, 200.0, 50.0, 900.0])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
        ],
    )
    .unwrap();
    let mut committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.orders",
        Vec::new(),
    )
    .unwrap();
    let batches = [batch];
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: &batches })
        .unwrap();

    let job_yaml = dir.join("dry_job.yaml");
    let yaml_body = format!(
        r#"version: 1
name: dry_run_orders
pipeline_id: 42
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: orders
  pk_columns: [id]
transform:
  wasm:
    path: "{}"
    input_column: price
    output_column: doubled_px
sink:
  kind: iceberg
  path: "{}"
  table_name: orders_out
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&src_dir),
        yaml_path(&wat_path),
        yaml_path(&dst_dir),
        yaml_path(&ckpt_dir),
    );
    fs::write(&job_yaml, &yaml_body).unwrap();

    // 1. Real `deltaring dry-run --limit 3 --json`: zero sink writes, zero checkpoint writes!
    let out = Command::new(deltaring_bin())
        .args(["dry-run", job_yaml.to_str().unwrap(), "--limit", "3", "--json"])
        .output()
        .expect("spawn deltaring dry-run");
    assert!(
        out.status.success(),
        "dry-run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!dst_dir.exists(), "dry-run must NEVER create sink directory or files");
    assert!(!ckpt_dir.exists(), "dry-run must NEVER create checkpoint directory or files");

    let rep: serde_json::Value = serde_json::from_slice(&out.stdout).expect("valid dry-run JSON");
    assert_eq!(rep["sink_writes"].as_u64(), Some(0));
    assert_eq!(rep["checkpoint_writes"].as_u64(), Some(0));
    assert_eq!(rep["ledger_balanced"].as_bool(), Some(true));
    let tbl = &rep["tables"][0];
    assert_eq!(tbl["sampled_rows"].as_u64(), Some(3));
    assert_eq!(tbl["dlq_rows"].as_array().map(Vec::len), Some(1), "negative price row must route to DLQ");
    assert_eq!(tbl["preview_rows_json"].as_array().map(Vec::len), Some(2));
    assert!(
        tbl["output_columns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().is_some_and(|s| s.starts_with("doubled_px:"))),
        "Wasm output column must appear in preview: {:?}",
        tbl["output_columns"]
    );
    assert_eq!(rep["total_ledger"]["source_rows"].as_u64(), Some(3));
    assert_eq!(rep["total_ledger"]["sink_committed_rows"].as_u64(), Some(2));
    assert_eq!(rep["total_ledger"]["aux_dlq_rows"].as_u64(), Some(1));

    // 2. Real `--inspect-sink` coercion overflow check against a narrow pre-existing sink Iceberg table.
    let narrow_dst = dir.join("narrow_sink");
    let narrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false), // narrower than Int64!
    ]));
    let seed_narrow = RecordBatch::try_new(
        Arc::clone(&narrow_schema),
        vec![
            Arc::new(Int64Array::from(vec![999])),
            Arc::new(StringViewArray::from(vec!["SEED"])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Int32Array::from(vec![1])),
        ],
    )
    .unwrap();
    let mut nc = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&narrow_dst).unwrap()),
        "default.orders_narrow",
        Vec::new(),
    )
    .unwrap();
    let nb = [seed_narrow];
    nc.commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 500, batches: &nb }).unwrap();

    // Add an Int64 overflow row to source (> i32::MAX)
    let ovf_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![6])),
            Arc::new(StringViewArray::from(vec!["HUGE"])),
            Arc::new(Float64Array::from(vec![10.0])),
            Arc::new(Int64Array::from(vec![i64::from(i32::MAX) + 500])),
        ],
    )
    .unwrap();
    let ob = [ovf_batch];
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2_000, batches: &ob })
        .unwrap();

    let inspect_yaml = dir.join("inspect_job.yaml");
    fs::write(
        &inspect_yaml,
        format!(
            r#"version: 1
name: dry_inspect_narrow
pipeline_id: 43
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: orders
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: orders_narrow
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&narrow_dst),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();
    let meta_before = fs::read_dir(narrow_dst.join("metadata")).unwrap().count();
    let insp_out = Command::new(deltaring_bin())
        .args(["dry-run", inspect_yaml.to_str().unwrap(), "--limit", "10", "--inspect-sink", "--json"])
        .output()
        .expect("spawn dry-run --inspect-sink");
    assert!(insp_out.status.success(), "stderr={}", String::from_utf8_lossy(&insp_out.stderr));
    let meta_after = fs::read_dir(narrow_dst.join("metadata")).unwrap().count();
    assert_eq!(meta_before, meta_after, "--inspect-sink must perform zero sink commits");
    let insp_rep: serde_json::Value = serde_json::from_slice(&insp_out.stdout).unwrap();
    assert_eq!(insp_rep["tables"][0]["dlq_rows"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        insp_rep["tables"][0]["dlq_rows"][0]["error_code"].as_str(),
        Some("CastOrNumericOverflow")
    );

    // 3. Real `deltaring run` + real `ring/t1/manifest.json` Parquet snapshot -> test `deltaring diff`.
    let real_ckpt = dir.join("real_ckpt");
    let real_dst = dir.join("real_dst");
    let old_yaml = dir.join("old.yaml");
    fs::write(
        &old_yaml,
        format!(
            r#"version: 1
name: diff_base_job
pipeline_id: 77
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: orders
  pk_columns: [id]
transform:
  wasm:
    path: "{}"
    input_column: price
    output_column: doubled_px
sink:
  kind: iceberg
  path: "{}"
  table_name: orders_out
limits:
  snapshot_parallelism: 1
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&wat_path),
            yaml_path(&real_dst),
            yaml_path(&real_ckpt),
        ),
    )
    .unwrap();
    let run_out = Command::new(deltaring_bin())
        .args(["run", old_yaml.to_str().unwrap()])
        .output()
        .expect("run base job");
    assert!(run_out.status.success(), "stderr={}", String::from_utf8_lossy(&run_out.stderr));
    let sum: JobExitSummary = serde_json::from_slice(&run_out.stdout).unwrap();
    assert!(sum.ledger_balanced);
    let ckpt_store = FsSyncCheckpointStore::new(&real_ckpt).unwrap();
    let loaded: PersistedSyncCheckpoint = ckpt_store.load().unwrap().expect("manifest exists");
    assert_eq!(loaded.pipeline_id, 77);

    // Also persist a genuine `ring/t1/manifest.json` + Parquet snapshot on disk via real CheckpointCoordinator!
    let ring_dir = real_ckpt.join("ring").join("t1");
    let ring_schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        ring_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["BTC"])),
            Arc::new(Float64Array::from(vec![100.0])),
            Arc::new(Float64Array::from(vec![5.0])),
        ],
    )
    .unwrap();
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], None);
    let coord = CheckpointCoordinator::new(&ring_dir, 77);
    let mut stage = RingTransformStage::new(77, 1, true, rt, Some(coord));
    let env = FrameEnvelope::new_data(77, 1, 0, 1, 0, 1, 0);
    let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap());
    let tr = stage.transform_and_stage_epoch(&TableId::new("default", "orders"), 1, &[cb]).unwrap();
    stage.publish_staged_epoch(tr.staged_ring.expect("staged ring")).unwrap();

    // 3a. ReloadSafe diff (changing tables.include filter -> SIGHUP hot-reload safe!) -> exit 0
    let reload_yaml = dir.join("reload_safe.yaml");
    fs::write(
        &reload_yaml,
        format!(
            "{}\ntables:\n  include: [\"default.orders\", \"default.orders_v2\"]\n",
            fs::read_to_string(&old_yaml).unwrap()
        ),
    )
    .unwrap();
    let d1 = Command::new(deltaring_bin())
        .args(["diff", old_yaml.to_str().unwrap(), reload_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(d1.status.success(), "ReloadSafe diff must exit 0: {}", String::from_utf8_lossy(&d1.stderr));
    let j1: serde_json::Value = serde_json::from_slice(&d1.stdout).unwrap();
    assert_eq!(j1["compatible"].as_bool(), Some(true));
    assert_eq!(j1["max_impact"].as_str(), Some("reload_safe"));
    assert_eq!(j1["checkpoint_present"].as_bool(), Some(true));
    assert_eq!(j1["ring_snapshots"].as_array().map(Vec::len), Some(1));
    assert_eq!(j1["ring_snapshots"][0]["compatible"].as_bool(), Some(true));

    // 3b. RestartRequired diff (changing limits.snapshot_parallelism) -> exit 0
    let restart_yaml = dir.join("restart_req.yaml");
    fs::write(
        &restart_yaml,
        fs::read_to_string(&old_yaml).unwrap().replace("snapshot_parallelism: 1", "snapshot_parallelism: 4"),
    )
    .unwrap();
    let d2 = Command::new(deltaring_bin())
        .args(["diff", old_yaml.to_str().unwrap(), restart_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(d2.status.success(), "RestartRequired diff must exit 0");
    let j2: serde_json::Value = serde_json::from_slice(&d2.stdout).unwrap();
    assert_eq!(j2["max_impact"].as_str(), Some("restart_required"));

    // 3c. BreakingRequiresReset diff (changing pipeline_id 77 -> 99) -> exit 1!
    let breaking_yaml = dir.join("breaking.yaml");
    fs::write(
        &breaking_yaml,
        fs::read_to_string(&old_yaml).unwrap().replace("pipeline_id: 77", "pipeline_id: 99"),
    )
    .unwrap();
    let d3 = Command::new(deltaring_bin())
        .args(["diff", old_yaml.to_str().unwrap(), breaking_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(!d3.status.success(), "BreakingRequiresReset diff MUST exit non-zero");
    let j3: serde_json::Value = serde_json::from_slice(&d3.stdout).unwrap();
    assert_eq!(j3["compatible"].as_bool(), Some(false));
    assert_eq!(j3["max_impact"].as_str(), Some("breaking_requires_reset"));
}
