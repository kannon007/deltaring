//! 100% REAL OS Subprocess E2E Tests for `deltaring run <job.yaml|job.pb>` &
//! `deltaring compile <job.yaml> -o <job.pb> --discover-schemas` (`bins/deltaring-cli`).

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    JobExitSummary, JobRunState, SourceMetadata, SplitEnumerator, SplitReader, TableId,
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

#[test]
fn real_deltaring_cli_compile_job_pb_inspect_and_run_sql_transform() {
    let dir = ScopedTempDir::new("deltaring_cli_run_compile_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_yaml = dir.join("dst_yaml");
    let ckpt_yaml = dir.join("ckpt_yaml");
    let dst_pb_base = dir.join("dst_pb");
    let ckpt_pb = dir.join("ckpt_pb");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringViewArray::from(vec!["BTC", "ETH", "SOL", "NVDA"])),
            Arc::new(Float64Array::from(vec![100.0, 200.0, 50.0, 900.0])),
            Arc::new(Float64Array::from(vec![2.0, 15.0, 3.0, 25.0])),
        ],
    )
    .unwrap();
    let mut c = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.ticks",
        Vec::new(),
    )
    .unwrap();
    let batches = [batch];
    c.commit_epoch(&IcebergCommitRequest {
        epoch_id: 1,
        committed_at_ms: 1000,
        batches: &batches,
    })
    .unwrap();

    // 1. `deltaring run job.yaml` with real SQL filter transform (`WHERE volume > 10.0` -> 2 rows pass, 2 filtered!)
    let job_yaml = dir.join("sql_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            r#"version: 1
name: cli_sql_filter_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
transform:
  sql: "SELECT id, symbol, price, volume FROM ticks WHERE volume > 10.0"
sink:
  kind: iceberg
  path: "{}"
  table_name: big_ticks
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&dst_yaml),
            yaml_path(&ckpt_yaml),
        ),
    )
    .unwrap();

    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .output()
        .expect("spawn deltaring run");
    assert!(
        run_out.status.success(),
        "deltaring run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );
    let summary: JobExitSummary =
        serde_json::from_str(String::from_utf8_lossy(&run_out.stdout).trim()).unwrap();
    assert_eq!(summary.state, JobRunState::Completed);
    assert_eq!(summary.source_rows, 4);
    assert_eq!(summary.filtered_rows, 2);
    assert_eq!(summary.sink_committed_rows, 2);
    assert!(summary.ledger_balanced);

    // 2. `deltaring compile job_env.yaml -o job.pb --discover-schemas` -> DRJ1 bundle without secret expansion!
    let secret_var = "DR_CLI_COMPILE_TEST_SECRET";
    let secret_val = "super_secret_ephemeral_cli_val";
    let env_yaml = dir.join("job_env.yaml");
    fs::write(
        &env_yaml,
        format!(
            r#"version: 1
name: cli_compiled_pb_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
transform:
  sql: "SELECT id, symbol, price, volume FROM ticks WHERE volume > 10.0"
sink:
  kind: iceberg
  path: "{}/${{ENV:{secret_var}}}"
  table_name: big_ticks_pb
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            yaml_path(&dst_pb_base),
            yaml_path(&ckpt_pb),
        ),
    )
    .unwrap();
    let job_pb = dir.join("compiled_job.pb");

    let comp = Command::new(deltaring_bin())
        .args([
            "compile",
            env_yaml.to_str().unwrap(),
            "-o",
            job_pb.to_str().unwrap(),
            "--discover-schemas",
        ])
        .env(secret_var, secret_val)
        .output()
        .expect("spawn deltaring compile");
    assert!(
        comp.status.success(),
        "deltaring compile job.yaml failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&comp.stdout),
        String::from_utf8_lossy(&comp.stderr)
    );
    let raw_pb = fs::read(&job_pb).unwrap();
    assert!(raw_pb.starts_with(b"DRJ1"), "job.pb must carry DRJ1 magic");
    let raw_pb_lossy = String::from_utf8_lossy(&raw_pb);
    assert!(raw_pb_lossy.contains("${ENV:"), "job.pb must keep placeholder unexpanded");
    assert!(!raw_pb_lossy.contains(secret_val), "job.pb MUST NEVER embed expanded secrets");

    // 3. `deltaring inspect compiled_job.pb --json` reports DRJ1 metadata cleanly
    let insp = Command::new(deltaring_bin())
        .args(["inspect", job_pb.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(insp.status.success(), "inspect failed: {}", String::from_utf8_lossy(&insp.stderr));
    let insp_json: serde_json::Value = serde_json::from_slice(&insp.stdout).unwrap();
    assert_eq!(insp_json["format"], "DRJ1");
    assert_eq!(insp_json["has_topology"], true);

    // 4. `deltaring run compiled_job.pb` resolves ${ENV:...} at runtime & writes exact filtered rows!
    let run_pb = Command::new(deltaring_bin())
        .args(["run", job_pb.to_str().unwrap()])
        .env(secret_var, secret_val)
        .output()
        .unwrap();
    assert!(run_pb.status.success(), "deltaring run job.pb failed: {}", String::from_utf8_lossy(&run_pb.stderr));
    let pb_sum: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&run_pb.stdout).trim()).unwrap();
    assert_eq!(pb_sum.sink_committed_rows, 2);

    let tid = TableId::new("default", "big_ticks_pb");
    let mut out_src = SyncIcebergV2Source::open(
        Arc::new(LocalFsBackend::open_existing(dst_pb_base.join(secret_val)).unwrap()),
        tid.clone(),
    )
    .unwrap();
    let spec = out_src.table_spec(&tid).unwrap();
    let mut ids = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = out_src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in out_src.read_split(&spec, &sp).unwrap() {
            let b = item.unwrap().payload;
            let col = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..col.len() {
                ids.push(col.value(i));
            }
        }
        cur = Some(nc);
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![2, 4]);
}

#[test]
fn real_deltaring_cli_compile_join_route_preserves_route_table_ids() {
    let dir = ScopedTempDir::new("deltaring_cli_compile_join_route_r11");
    let job_yaml = dir.join("join_job.yaml");
    let job_pb = dir.join("join_job.pb");
    fs::write(
        &job_yaml,
        format!(
            r#"version: 1
name: r11_join_compile
pipeline_id: 911
read_mode: cdc_only
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  database: db
  user: u
  slot_name: s1
  publication: p1
transform:
  sql: "SELECT o.order_id, o.amount, c.cname FROM orders o JOIN customers c ON o.cust_id = c.cust_id"
  join_route:
    tables: ["public.orders", "public.customers"]
    target_table: public.joined_out
sink:
  kind: files
  format: parquet
  path: "{}"
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&dir.join("out")),
            yaml_path(&dir.join("ckpt")),
        ),
    )
    .unwrap();

    // Pass 3 inline tables including alphabetically earlier `alpha_extra` and `customers` before `orders`!
    let comp = Command::new(deltaring_bin())
        .args([
            "compile",
            job_yaml.to_str().unwrap(),
            "-o",
            job_pb.to_str().unwrap(),
            "--table",
            "public.alpha_extra:k:i64",
            "--table",
            "public.customers:cust_id:i64,cname:utf8",
            "--table",
            "public.orders:order_id:i64,cust_id:i64,amount:i64",
        ])
        .output()
        .expect("spawn deltaring compile join_route");
    assert!(
        comp.status.success(),
        "deltaring compile join_route failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&comp.stdout),
        String::from_utf8_lossy(&comp.stderr)
    );

    let bundle = deltaring_plan::decode_compiled_job(&fs::read(&job_pb).unwrap()).unwrap();
    let topo = bundle.topology.expect("compiled topology present");
    let join_node = topo
        .nodes
        .iter()
        .find(|n| n.operator_kind == "stream_join")
        .expect("stream_join node present");
    let cfg: deltaring_plan::StreamJoinConfig =
        serde_json::from_slice(&join_node.config_payload).unwrap();
    assert_eq!(
        cfg.right_table_id,
        Some(2),
        "customers (join_route.tables[1]) MUST be right_table_id=2 even when alpha_extra & customers precede orders"
    );
    assert_eq!(cfg.left_pk_columns, vec!["order_id"]);
    assert_eq!(cfg.right_pk_columns, vec!["cust_id"]);
}
