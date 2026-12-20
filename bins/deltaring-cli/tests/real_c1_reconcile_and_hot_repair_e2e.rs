//! 100% REAL Zero-Mock OS Subprocess & On-Disk E2E Tests for Commercial C1:
//! Zero-Scan Financial Reconciliation Report & Single-VNode Hot Repair (`deltaring reconcile`).
//!
//! Exercises:
//! 1. Multi-table `KeyTrackedTable` Fjall isolation (`FINGERPRINT_OPERATOR_ID = 0xFF03`,
//!    `table_ord.to_be_bytes()` key prefix) sharing one real `FjallStateStore`.
//! 2. 2-step staged Zstd `fingerprints/t{ord}.staged.bin -> t{ord}.bin` + `.staged.delta`
//!    Window-1 (pre-manifest crash) & Window-2 (post-manifest crash) recovery.
//! 3. Full 65,536-bucket financial sync (`Decimal128` `amount` checksums) -> zero-scan
//!    `deltaring reconcile --format json` -> `mode_used == "checkpoint"`, `all_matched == true`.
//! 4. Direct corruption of sink Iceberg table (modify 1 row, delete 1 row, insert 1 rogue row) ->
//!    `deltaring reconcile --format json` (exit 1, pinpoints exact <=3 drifted VNodes out of 65,536
//!    & exact `diff_scaled_1e6`) + `--format csv --out <file>` ->
//!    `deltaring reconcile --repair --format json` (exit 0, surgical single-VNode upsert/delete,
//!    post-repair `all_matched == true` & balanced 5-term Iron Ledger).

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Decimal128Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    encode_fingerprint_file, encode_key_delta, fingerprint_delta_path, fingerprint_file_path,
    fingerprint_staged_path, reconcile_staged_fingerprint_file, FingerprintMode,
    VNodeFingerprintTracker, FINGERPRINT_OPERATOR_ID, MAX_FINGERPRINT_BUCKETS,
};
use deltaring_connectors::{
    IcebergCommitRequest, IcebergEqualityCommitRequest, LocalFsBackend, SyncIcebergV2Committer,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn ledger_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("account", DataType::Utf8View, false),
        Field::new("amount", DataType::Decimal128(18, 2), false),
    ]))
}

fn make_ledger_batch(rows: &[(i64, &str, i128)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let accts: Vec<&str> = rows.iter().map(|r| r.1).collect();
    let amts: Vec<i128> = rows.iter().map(|r| r.2).collect();
    RecordBatch::try_new(
        ledger_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from(accts)),
            Arc::new(Decimal128Array::from(amts).with_precision_and_scale(18, 2).unwrap()),
        ],
    )
    .unwrap()
}

#[test]
fn real_c1_reconcile_and_hot_repair_e2e() {
    let dir = ScopedTempDir::new("c1_reconcile_repair_e2e");

    // 1. Multi-table `KeyTrackedTable` isolation in ONE real FjallStateStore + Window-1/2 crash recovery.
    let fjall_dir = dir.join("multi_table_fjall");
    let store: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 8 * 1024 * 1024).unwrap());
    let mut t1 = VNodeFingerprintTracker::with_bucket_count(
        &ledger_schema(),
        &["id".to_string()],
        65_536,
        FingerprintMode::key_tracked_for_table(Arc::clone(&store), 1),
    )
    .unwrap();
    let mut t2 = VNodeFingerprintTracker::with_bucket_count(
        &ledger_schema(),
        &["id".to_string()],
        65_536,
        FingerprintMode::key_tracked_for_table(Arc::clone(&store), 2),
    )
    .unwrap();
    // Same PK `id = 10` in both table_ord=1 and table_ord=2 with different amounts -> MUST NOT collide!
    t1.observe_keyed_upsert(&make_ledger_batch(&[(10, "A1", 10_000)])).unwrap();
    t2.observe_keyed_upsert(&make_ledger_batch(&[(10, "B1", 99_999)])).unwrap();
    let b1_before = t1.commit_epoch().unwrap().to_vec();
    let b2_before = t2.commit_epoch().unwrap().to_vec();
    // Deleting id=10 from table_ord=2 MUST leave table_ord=1 intact!
    t2.observe_keyed_delete(&make_ledger_batch(&[(10, "B1", 99_999)])).unwrap();
    let b2_after = t2.commit_epoch().unwrap().to_vec();
    assert!(b2_after.iter().all(|&h| h == 0), "t2 should return to zero after deleting its row");
    assert_ne!(b1_before, b2_before);
    // Verify t1's key is still present in Fjall under prefix 1u32.to_be_bytes()!
    let nonzero_vnode = b1_before.iter().position(|&h| h != 0).unwrap() as u16;
    let page1 = store
        .scan_prefix_page(nonzero_vnode, FINGERPRINT_OPERATOR_ID, &1u32.to_be_bytes(), None, 16, 4096)
        .unwrap();
    assert_eq!(page1.items.len(), 1, "table_ord=1 key must survive table_ord=2 delete");
    let page2 = store
        .scan_prefix_page(nonzero_vnode, FINGERPRINT_OPERATOR_ID, &2u32.to_be_bytes(), None, 16, 4096)
        .unwrap();
    assert_eq!(page2.items.len(), 0, "table_ord=2 key must be tombstoned");

    // Window-1 & Window-2 staged fingerprint crash recovery on disk:
    let fp_ckpt = dir.join("fp_crash_ckpt");
    let live_bytes = encode_fingerprint_file(1, &b1_before).unwrap();
    fs::create_dir_all(fingerprint_file_path(&fp_ckpt, 1).parent().unwrap()).unwrap();
    fs::write(fingerprint_file_path(&fp_ckpt, 1), &live_bytes).unwrap();
    // Window-1 crash: `.staged.bin` has epoch=2 while manifest stayed at epoch=1 -> discard staged!
    let mut b1_ep2 = b1_before.clone();
    b1_ep2[0] = b1_ep2[0].wrapping_add(12345);
    fs::write(fingerprint_staged_path(&fp_ckpt, 1), encode_fingerprint_file(2, &b1_ep2).unwrap()).unwrap();
    fs::write(fingerprint_delta_path(&fp_ckpt, 1), encode_key_delta(&vec![(0, b"k".to_vec(), Some(77))])).unwrap();
    let w1 = reconcile_staged_fingerprint_file(&fp_ckpt, 1, 1, Some(&*store)).unwrap().unwrap();
    assert_eq!(w1.table_epoch, 1);
    assert_eq!(w1.buckets, b1_before);
    assert!(!fingerprint_staged_path(&fp_ckpt, 1).exists());
    assert!(!fingerprint_delta_path(&fp_ckpt, 1).exists());
    // Window-2 crash: `.staged.bin` has epoch=2 AND manifest already advanced to epoch=2 -> promote & replay delta!
    fs::write(fingerprint_staged_path(&fp_ckpt, 1), encode_fingerprint_file(2, &b1_ep2).unwrap()).unwrap();
    fs::write(fingerprint_delta_path(&fp_ckpt, 1), encode_key_delta(&vec![(7, b"w2_pk".to_vec(), Some(888))])).unwrap();
    let w2 = reconcile_staged_fingerprint_file(&fp_ckpt, 1, 2, Some(&*store)).unwrap().unwrap();
    assert_eq!(w2.table_epoch, 2);
    assert_eq!(w2.buckets, b1_ep2);
    let w2_page = store
        .scan_prefix_page(7, FINGERPRINT_OPERATOR_ID, &1u32.to_be_bytes(), None, 16, 4096)
        .unwrap();
    assert_eq!(w2_page.items.len(), 1, "Window-2 recovery must replay staged.delta into Fjall");

    // 2. Real End-to-End 65,536-Bucket Financial Sync, Drift Pinpoint & Single-VNode Hot Repair!
    let src_dir = dir.join("fin_src");
    let dst_dir = dir.join("fin_dst");
    let ckpt_dir = dir.join("fin_ckpt");

    let mut src_rows: Vec<(i64, String, i128)> = Vec::new();
    for i in 1..=50i64 {
        // $100.00, $200.00, ... ($127,500.00 total)
        src_rows.push((i, format!("ACCT-{i:04}"), i128::from(i) * 10_000));
    }
    let borrowed: Vec<(i64, &str, i128)> = src_rows.iter().map(|(a, b, c)| (*a, b.as_str(), *c)).collect();
    let mut src_c = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.accounts",
        Vec::new(),
    )
    .unwrap();
    let sb = [make_ledger_batch(&borrowed)];
    src_c
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: &sb })
        .unwrap();

    let job_yaml = dir.join("fin_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            r#"version: 1
name: financial_reconcile_job
pipeline_id: 88
read_mode: full_snapshot
write_mode: upsert
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: accounts
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: accounts
reconcile:
  track_fingerprints: true
  key_tracked_fingerprints: true
  vnode_buckets: 65536
  checksum_columns: [amount]
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    // Sync via real `deltaring run`
    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .output()
        .expect("run financial job");
    assert!(
        run_out.status.success(),
        "deltaring run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );
    assert!(
        fingerprint_file_path(&ckpt_dir, 1).is_file(),
        "65,536-bucket Zstd fingerprint file must be persisted atomically"
    );

    // 2a. Zero-Scan Reconcile (clean state -> exit 0, mode_used == "checkpoint", 0 drifted VNodes)
    let rec_ok = Command::new(deltaring_bin())
        .args(["reconcile", job_yaml.to_str().unwrap(), "--format", "json"])
        .output()
        .expect("run reconcile clean");
    assert!(
        rec_ok.status.success(),
        "clean reconcile failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rec_ok.stdout),
        String::from_utf8_lossy(&rec_ok.stderr)
    );
    let rep_ok: serde_json::Value = serde_json::from_slice(&rec_ok.stdout).unwrap();
    assert_eq!(rep_ok["all_matched"].as_bool(), Some(true));
    assert_eq!(rep_ok["ledger_balanced"].as_bool(), Some(true));
    assert_eq!(rep_ok["tables"][0]["mode_used"].as_str(), Some("checkpoint"));
    assert_eq!(rep_ok["tables"][0]["vnode_count"].as_u64(), Some(u64::from(MAX_FINGERPRINT_BUCKETS)));
    assert!(rep_ok["tables"][0]["drifted_vnodes"].as_array().unwrap().is_empty());
    assert_eq!(rep_ok["tables"][0]["column_checksums"][0]["diff_scaled_1e6"].as_i64(), Some(0));

    // 2b. Corrupt sink Iceberg table directly:
    //   - Delete id=7 ($700.00 missing)
    //   - Modify id=15 ($1500.00 -> $9999.00)
    //   - Insert rogue id=9999 ($50.00 extra)
    let mut dst_c = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&dst_dir).unwrap()),
        "default.accounts",
        Vec::new(),
    )
    .unwrap();
    let del_keys = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![7, 15]))],
    )
    .unwrap();
    let corrupt_upsert = make_ledger_batch(&[(15, "ACCT-0015", 999_900), (9999, "ROGUE", 5_000)]);
    let ub = [corrupt_upsert];
    let db = [del_keys];
    dst_c
        .commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 99,
            committed_at_ms: 9_000,
            equality_columns: &["id".to_string()],
            delete_key_batches: &db,
            upsert_batches: &ub,
        })
        .unwrap();

    // 2c. Reconcile detects exact drifted VNodes (<= 3 out of 65,536!) & non-zero checksum diff -> exit 1
    let rec_drift = Command::new(deltaring_bin())
        .args(["reconcile", job_yaml.to_str().unwrap(), "--format", "json"])
        .output()
        .expect("run reconcile drift");
    assert!(!rec_drift.status.success(), "drifted reconcile MUST exit non-zero");
    let rep_drift: serde_json::Value = serde_json::from_slice(&rec_drift.stdout).unwrap();
    assert_eq!(rep_drift["all_matched"].as_bool(), Some(false));
    let drifted_vnodes = rep_drift["tables"][0]["drifted_vnodes"].as_array().unwrap();
    assert!(
        !drifted_vnodes.is_empty() && drifted_vnodes.len() <= 3,
        "expected 1..=3 drifted VNodes out of 65,536, got {:?}",
        drifted_vnodes
    );
    let csum_diff = rep_drift["tables"][0]["column_checksums"][0]["diff_scaled_1e6"]
        .as_i64()
        .unwrap();
    assert_ne!(csum_diff, 0, "amount 1e6 checksum diff must detect exact monetary drift");

    // 2d. Auditable CSV report export via `--format csv --out <file>`
    let csv_path = dir.join("audit_reconcile.csv");
    let rec_csv = Command::new(deltaring_bin())
        .args([
            "reconcile", job_yaml.to_str().unwrap(),
            "--format", "csv",
            "--out", csv_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!rec_csv.status.success());
    let csv_text = fs::read_to_string(&csv_path).unwrap();
    assert!(csv_text.contains("table,target_table,mode,status"));
    assert!(csv_text.contains(",DRIFTED,"));

    // 2e. Single-VNode Hot Repair (`--repair`) fixes ONLY drifted bucket(s) -> exit 0!
    let rec_fix = Command::new(deltaring_bin())
        .args(["reconcile", job_yaml.to_str().unwrap(), "--repair", "--format", "json"])
        .output()
        .expect("run reconcile --repair");
    assert!(
        rec_fix.status.success(),
        "reconcile --repair failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rec_fix.stdout),
        String::from_utf8_lossy(&rec_fix.stderr)
    );
    let rep_fix: serde_json::Value = serde_json::from_slice(&rec_fix.stdout).unwrap();
    assert_eq!(rep_fix["all_matched"].as_bool(), Some(true));
    assert_eq!(rep_fix["ledger_balanced"].as_bool(), Some(true));
    assert_eq!(rep_fix["tables"][0]["sink_rows"].as_u64(), Some(50));
    assert!(rep_fix["tables"][0]["drifted_vnodes"].as_array().unwrap().is_empty());
    assert_eq!(rep_fix["tables"][0]["column_checksums"][0]["diff_scaled_1e6"].as_i64(), Some(0));
    let repair = &rep_fix["tables"][0]["repair"];
    assert_eq!(repair["upserts_applied"].as_u64(), Some(2), "must surgically upsert only id=7 and id=15");
    assert_eq!(repair["deletes_applied"].as_u64(), Some(1), "must surgically delete only rogue id=9999");

    // 2f. Post-repair live & zero-scan checkpoint reconcile confirm 100% bit-exact parity!
    let rec_live = Command::new(deltaring_bin())
        .args(["reconcile", job_yaml.to_str().unwrap(), "--mode", "live", "--format", "json"])
        .output()
        .unwrap();
    assert!(rec_live.status.success(), "post-repair live reconcile failed");
    let rep_live: serde_json::Value = serde_json::from_slice(&rec_live.stdout).unwrap();
    assert_eq!(rep_live["all_matched"].as_bool(), Some(true));
    assert_eq!(rep_live["tables"][0]["source_rows"].as_u64(), Some(50));
    assert_eq!(rep_live["tables"][0]["sink_rows"].as_u64(), Some(50));

    let rec_ckpt_post = Command::new(deltaring_bin())
        .args(["reconcile", job_yaml.to_str().unwrap(), "--mode", "checkpoint", "--format", "json"])
        .output()
        .unwrap();
    assert!(
        rec_ckpt_post.status.success(),
        "post-repair checkpoint reconcile failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rec_ckpt_post.stdout),
        String::from_utf8_lossy(&rec_ckpt_post.stderr)
    );
    let rep_ckpt_post: serde_json::Value = serde_json::from_slice(&rec_ckpt_post.stdout).unwrap();
    assert_eq!(rep_ckpt_post["all_matched"].as_bool(), Some(true));
    assert_eq!(rep_ckpt_post["tables"][0]["mode_used"].as_str(), Some("checkpoint"));
    assert!(rep_ckpt_post["tables"][0]["drifted_vnodes"].as_array().unwrap().is_empty());
}
