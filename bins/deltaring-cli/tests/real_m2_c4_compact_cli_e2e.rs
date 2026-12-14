//! Tier-1 Real Subprocess CLI E2E Test for Commercial C4 (`deltaring compact` & `compact.auto_trigger_small_files`).

#![forbid(unsafe_code)]

use std::fs;
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{FilesFormatSpec, SinkWriteOp, TableId, TransactionalTableSink, WriteMode};
use deltaring_connectors::{
    count_live_small_files, IcebergEqualityCommitRequest, LocalFsBackend, ObjectStoreFilesSink,
    ObjectStoreFilesSinkConfig, SyncIcebergV2Committer, SyncObjectBackend,
};
use deltaring_state::ScopedTempDir;

#[test]
fn real_cli_c4_compact_dry_run_sort_gc_and_auto_trigger_e2e() {
    let dir = ScopedTempDir::new("cli_c4_compact");
    let ice_root = dir.path().join("iceberg_tbl");
    let ckpt_dir = dir.path().join("ckpt");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&ice_root).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let pk_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "default.items", vec![]).unwrap();
    for ep in 1..=20u64 {
        let base = (21 - ep as i64) * 10;
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![base + 1, base])),
            Arc::new(StringViewArray::from(vec![format!("r{}", base + 1), format!("r{base}")])),
        ]).unwrap();
        committer.commit_append_batches(ep, 1_700_000_000_000 + (ep as i64) * 1000, &[rb]).unwrap();
    }
    for d in 0..5i64 {
        let ep = 21 + d as u64;
        let del_rb = RecordBatch::try_new(Arc::clone(&pk_schema), vec![Arc::new(Int64Array::from(vec![(d + 1) * 10]))]).unwrap();
        let pks = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: ep, committed_at_ms: 1_700_000_000_000 + (ep as i64) * 1000,
            upsert_batches: &[], delete_key_batches: &[del_rb], equality_columns: &pks,
        }).unwrap();
    }
    backend.put("data/orphan_cli.parquet", b"orphan").unwrap();

    // Prepare a Parquet Files source dir for auto-trigger test too
    let files_in = dir.path().join("files_in");
    let files_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&files_in).unwrap());
    let mut fsink = ObjectStoreFilesSink::new(Arc::clone(&files_be), ObjectStoreFilesSinkConfig {
        table_id: TableId::new("default", "items"), prefix: String::new(), format: FilesFormatSpec::Parquet,
        partition_by: vec![], max_rows_per_file: 100, max_bytes_per_file: 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 1,
    });
    let rb_new = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![999])),
        Arc::new(StringViewArray::from(vec!["auto_row"])),
    ]).unwrap();
    fsink.begin_epoch("f1", 1, WriteMode::Append).unwrap();
    fsink.write_op(SinkWriteOp::Append(&rb_new)).unwrap();
    let ftok = fsink.prepare_epoch("f1", 1).unwrap();
    fsink.commit_epoch(&ftok).unwrap();

    let job_yaml = dir.path().join("compact_job.yaml");
    let ice_s = ice_root.to_string_lossy().replace('\\', "/");
    let files_s = files_in.to_string_lossy().replace('\\', "/");
    let ckpt_s = ckpt_dir.to_string_lossy().replace('\\', "/");
    fs::write(&job_yaml, format!(
r#"version: 1
name: c4_cli_test
read_mode: full_snapshot
write_mode: append
source:
  kind: files
  path: "{files_s}"
  format: parquet
  namespace: default
  table: items
sink:
  kind: iceberg
  path: "{ice_s}"
  table_name: items
state:
  checkpoint_dir: "{ckpt_s}"
compact:
  auto_trigger_small_files: 2
  target_file_mb: 128
  min_input_files: 2
  sort_by: ["id"]
  keep_snapshots: 2
  gc_orphans: true
  orphan_min_age_ms: 0
"#
    )).unwrap();

    let bin = env!("CARGO_BIN_EXE_deltaring");

    // 1. CLI --dry-run --json
    let out_dry = Command::new(bin)
        .args(["compact", job_yaml.to_str().unwrap(), "--dry-run", "--json"])
        .output()
        .expect("run deltaring compact --dry-run");
    assert!(out_dry.status.success(), "stderr: {}", String::from_utf8_lossy(&out_dry.stderr));
    let dry_json: serde_json::Value = serde_json::from_slice(&out_dry.stdout).expect("json");
    assert_eq!(dry_json[0]["dry_run"], true);
    assert_eq!(dry_json[0]["input_data_files"], 20);
    assert_eq!(dry_json[0]["input_delete_files_dropped"], 5);

    // 1b. Safety-window proof: `deltaring compact default_age.yaml --gc-orphans` (WITHOUT `--orphan-min-age-ms 0`)
    //     MUST preserve the default 24h orphan_min_age_ms safety window and NOT delete 0ms-old orphans!
    let safe_yaml = dir.path().join("job_default_age.yaml");
    std::fs::write(&safe_yaml, format!(
r#"version: 1
name: c4_cli_safe_age
read_mode: full_snapshot
write_mode: append
source:
  kind: files
  path: "{files_s}"
  format: parquet
  namespace: default
  table: items
sink:
  kind: iceberg
  path: "{ice_s}"
  table_name: items
state:
  checkpoint_dir: "{ckpt_s}"
"#
    )).unwrap();
    let out_safe = Command::new(bin)
        .args(["compact", safe_yaml.to_str().unwrap(), "--sort-by", "id", "--keep-snapshots", "2", "--gc-orphans", "--json"])
        .output()
        .expect("run deltaring compact --gc-orphans with default 24h safety window");
    assert!(out_safe.status.success(), "stderr: {}", String::from_utf8_lossy(&out_safe.stderr));
    let safe_json: serde_json::Value = serde_json::from_slice(&out_safe.stdout).expect("json");
    assert_eq!(safe_json[0]["output_data_files"], 1);
    assert_eq!(safe_json[0]["output_rows"], 35); // 40 initial - 5 deleted
    assert_eq!(safe_json[0]["deleted_orphan_files"], 0, "default 24h safety window must protect fresh orphans");
    assert!(backend.head("data/orphan_cli.parquet").unwrap().is_some(), "fresh orphan must survive default --gc-orphans");

    // 2. Explicit `--orphan-min-age-ms 0` overrides safety window and purges expired/orphan files
    let out_real = Command::new(bin)
        .args([
            "compact", job_yaml.to_str().unwrap(),
            "--target-file-mb", "128", "--sort-by", "id",
            "--keep-snapshots", "2", "--gc-orphans", "--orphan-min-age-ms", "0", "--json",
        ])
        .output()
        .expect("run deltaring compact");
    assert!(out_real.status.success(), "stderr: {}", String::from_utf8_lossy(&out_real.stderr));
    let real_json: serde_json::Value = serde_json::from_slice(&out_real.stdout).expect("json");
    assert!(real_json[0]["deleted_orphan_files"].as_u64().unwrap() > 10);
    assert!(backend.head("data/orphan_cli.parquet").unwrap().is_none());
    assert_eq!(count_live_small_files(backend.as_ref(), 64 * 1024 * 1024).unwrap(), 1);

    // 3. `deltaring run` appends 1 more file (total 2 small files >= auto_trigger_small_files=2)
    //    and triggers automatic post-commit C4 compaction back down to 1 file!
    let out_run = Command::new(bin)
        .args(["run", job_yaml.to_str().unwrap()])
        .output()
        .expect("run deltaring run");
    assert!(out_run.status.success(), "stderr: {}", String::from_utf8_lossy(&out_run.stderr));
    assert_eq!(
        count_live_small_files(backend.as_ref(), 64 * 1024 * 1024).unwrap(),
        1,
        "auto_trigger_small_files should compact 2 small files back down to 1"
    );
}
