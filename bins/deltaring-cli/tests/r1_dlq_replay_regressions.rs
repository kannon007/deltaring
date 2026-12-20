//! Round 1 P0 #2, #3 & #4d Subprocess E2E Regressions for `deltaring dlq replay`.
//!
//! Verifies:
//! 1. `write_mode: overwrite_table` DLQ replay remaps to non-destructive `Upsert` / `Append`
//!    and NEVER wipes existing committed rows from the production sink Iceberg table.
//! 2. Target-renamed sink (`target_namespace` + `table_name`) DLQ replay resolves the original
//!    source `TableId`, applies source-qualified `transform.privacy` rules + C2 `mask_default`,
//!    and rejects replay under C2 `pause_table`.

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    SourceMetadata, SplitEnumerator, SplitReader, TableId,
};
use deltaring_connectors::{
    IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_state::ScopedTempDir;

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn read_iceberg_rows(root: &Path, ns: &str, name: &str) -> Vec<(i64, String, String)> {
    let tid = TableId::new(ns, name);
    let mut src = SyncIcebergV2Source::open(
        Arc::new(LocalFsBackend::open_existing(root).unwrap()),
        tid.clone(),
    )
    .unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut cur = None;
    let mut rows = Vec::new();
    while let Some((split, next)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in src.read_split(&spec, &split).unwrap() {
            let db = item.unwrap();
            let rb = &db.payload;
            let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let emails = rb.column_by_name("email").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let ssns = rb.column_by_name("ssn").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                rows.push((ids.value(r), emails.value(r).to_string(), ssns.value(r).to_string()));
            }
        }
        cur = Some(next);
    }
    rows.sort_by_key(|r| r.0);
    rows
}

#[test]
fn r1_p0_2_3_4d_dlq_replay_preserves_overwrite_table_and_masks_renamed_source_rules_and_c2() {
    let dir = ScopedTempDir::new("r1_dlq_replay_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt");
    let key_env = "DR_R1_DLQ_PRIV_KEY";
    let key_val = ["ephem", "dlq", "e2e", "k9876543210abcdef"].join("_");

    // 1. Seed source Iceberg table `default.users` with (id, email, ssn) where `ssn` is undeclared!
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
    ]));
    let mut src_committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.users",
        Vec::new(),
    )
    .unwrap();
    let seed_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["a@corp.test", "b@corp.test"])),
            Arc::new(StringViewArray::from(vec!["111-11-1111", "222-22-2222"])),
        ],
    )
    .unwrap();
    let bs = [seed_rb];
    src_committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: &bs })
        .unwrap();

    // 2. Run initial `overwrite_table` job into target-renamed sink (`masked.users_masked`) with
    //    source-qualified privacy rule `default.users` + C2 `mask_default` (`declared_columns: [id, email]`).
    let job_yaml = dir.join("job_mask.yaml");
    fs::write(
        &job_yaml,
        format!(
            "version: 1\nname: r1_dlq_overwrite_priv\npipeline_id: 63\nread_mode: full_snapshot\nwrite_mode: overwrite_table\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: users\n  pk_columns: [id]\n\
transform:\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    new_column_policy: mask_default\n    declared_columns:\n      default.users: [id, email]\n    rules:\n      default.users:\n        - column: email\n          kind: email\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  target_namespace: masked\n  table_name: users_masked\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(run_out.status.success(), "initial run failed: {}", String::from_utf8_lossy(&run_out.stderr));
    let initial_rows = read_iceberg_rows(&dst_dir, "masked", "users_masked");
    assert_eq!(initial_rows.len(), 2);
    assert_ne!(initial_rows[0].1, "a@corp.test", "initial email must be masked");
    assert_ne!(initial_rows[0].2, "111-11-1111", "initial undeclared ssn must be masked");

    // 3. Replay a DLQ JSONL row targeted at the renamed sink `masked.users_masked`!
    //    (a) MUST NOT wipe existing rows 1 & 2 despite `write_mode: overwrite_table`!
    //    (b) MUST resolve `masked.users_masked` -> `default.users`, masking BOTH `email` AND undeclared `ssn`!
    let replay_jsonl = dir.join("fixed.jsonl");
    fs::write(
        &replay_jsonl,
        "{\"id\":3,\"email\":\"replay@secret.test\",\"ssn\":\"333-33-3333\"}\n",
    )
    .unwrap();
    let replay_out = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", job_yaml.to_str().unwrap(),
            "--input", replay_jsonl.to_str().unwrap(),
            "--table", "masked.users_masked",
        ])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(replay_out.status.success(), "dlq replay failed: {}", String::from_utf8_lossy(&replay_out.stderr));

    let after_rows = read_iceberg_rows(&dst_dir, "masked", "users_masked");
    assert_eq!(after_rows.len(), 3, "overwrite_table DLQ replay MUST preserve existing rows 1 & 2 (no table wipe!)");
    assert_eq!(after_rows[0].0, 1);
    assert_eq!(after_rows[1].0, 2);
    assert_eq!(after_rows[2].0, 3);
    assert_ne!(after_rows[2].1, "replay@secret.test", "replayed email must be masked via resolved source rule default.users");
    assert_ne!(after_rows[2].2, "333-33-3333", "replayed undeclared ssn must be masked via C2 mask_default");

    // 4. Under `new_column_policy: pause_table`, DLQ replay MUST be rejected with 0 extra rows written!
    let pause_yaml = dir.join("job_pause.yaml");
    fs::write(
        &pause_yaml,
        format!(
            "version: 1\nname: r1_dlq_overwrite_priv\npipeline_id: 63\nread_mode: full_snapshot\nwrite_mode: overwrite_table\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: users\n  pk_columns: [id]\n\
transform:\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    new_column_policy: pause_table\n    declared_columns:\n      default.users: [id, email]\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  target_namespace: masked\n  table_name: users_masked\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();
    let replay_jsonl2 = dir.join("fixed2.jsonl");
    fs::write(&replay_jsonl2, "{\"id\":4,\"email\":\"p@secret.test\",\"ssn\":\"444-44-4444\"}\n").unwrap();
    let pause_out = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", pause_yaml.to_str().unwrap(),
            "--input", replay_jsonl2.to_str().unwrap(),
            "--table", "masked.users_masked",
        ])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(!pause_out.status.success(), "dlq replay MUST reject under C2 pause_table");
    let final_rows = read_iceberg_rows(&dst_dir, "masked", "users_masked");
    assert_eq!(final_rows.len(), 3, "rejected pause_table DLQ replay must write 0 rows");
}
