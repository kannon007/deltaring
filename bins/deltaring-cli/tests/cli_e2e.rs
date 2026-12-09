//! End-to-end closed-loop CLI integration tests for `deltaring-cli` (`compile`, `inspect`, `eject`).

use std::fs;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

fn cli_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

struct ScopedCliTempDir(PathBuf);
impl ScopedCliTempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "deltaring_cli_e2e_{tag}_{}_{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }
}
impl Deref for ScopedCliTempDir { type Target = Path; fn deref(&self) -> &Path { &self.0 } }
impl Drop for ScopedCliTempDir { fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); } }

fn assert_hygiene(src: &str) {
    assert!(src.contains("#![forbid(unsafe_code)]"));
    assert!(src.contains("CartridgeContract"));
    assert!(!src.contains("'a"));
    assert!(!src.contains("Pin"));
    assert!(!src.contains("async"));
    assert!(!src.contains("SystemTime"));
    assert!(!src.contains("Instant"));
}

#[test]
fn cli_compile_inspect_eject_closed_loop_for_sql_and_spec() {
    let dir = ScopedCliTempDir::new("closed_loop");
    let sql_plan_pb = dir.join("sql_plan.pb");
    let spec_plan_pb = dir.join("spec_plan.pb");
    let ejected_from_pb = dir.join("ejected_from_pb.rs");
    let ejected_from_sql = dir.join("ejected_from_sql.rs");
    let spec_json = dir.join("pipeline_spec.json");
    let schema_json = dir.join("schema.json");

    fs::write(
        &schema_json,
        r#"{
            "tables": {
                "ticks": [
                    { "name": "symbol", "data_type": "Utf8View", "nullable": false },
                    { "name": "price", "data_type": "Float64", "nullable": false },
                    { "name": "volume", "data_type": "Float64", "nullable": false }
                ]
            }
        }"#,
    )
    .expect("write schema.json");

    fs::write(
        &spec_json,
        r#"{
            "pipeline_id": 42,
            "name": "spec_filter_vwap",
            "schema_version": 2,
            "nodes": [
                {
                    "node_id": 1,
                    "operator_kind": "min_volume_filter",
                    "config": { "min_volume": 5.0 }
                },
                {
                    "node_id": 2,
                    "operator_kind": "causal_vwap",
                    "config": {}
                }
            ],
            "edges": [
                { "from_node_id": 1, "to_node_id": 2, "partition": "forward" }
            ]
        }"#,
    )
    .expect("write pipeline_spec.json");

    // 1. compile --sql ... --table ... -o sql_plan.pb
    let out = Command::new(cli_bin())
        .args([
            "compile",
            "--sql",
            "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0",
            "--table",
            "ticks:symbol:utf8,price:f64,volume:f64",
            "--pipeline-id",
            "7",
            "--name",
            "tick_sql_cli",
            "--schema-version",
            "3",
            "-o",
        ])
        .arg(&sql_plan_pb)
        .output()
        .expect("run compile --sql");
    assert!(
        out.status.success(),
        "compile --sql failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(sql_plan_pb.is_file());

    // 2. compile --spec ... -o spec_plan.pb
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&spec_json)
        .arg("-o")
        .arg(&spec_plan_pb)
        .output()
        .expect("run compile --spec");
    assert!(
        out.status.success(),
        "compile --spec failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(spec_plan_pb.is_file());

    // 3. inspect sql_plan.pb (text) and inspect spec_plan.pb --json
    let out = Command::new(cli_bin())
        .arg("inspect")
        .arg(&sql_plan_pb)
        .output()
        .expect("run inspect text");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Pipeline: tick_sql_cli"));
    assert!(stdout.contains("vector_project_filter"));

    let out = Command::new(cli_bin())
        .arg("inspect")
        .arg(&spec_plan_pb)
        .arg("--json")
        .output()
        .expect("run inspect --json");
    assert!(out.status.success());
    let parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("inspect --json must output valid JSON");
    assert_eq!(parsed["pipeline_id"], 42);
    assert_eq!(parsed["name"], "spec_filter_vwap");
    assert_eq!(parsed["valid"], true);
    assert_eq!(parsed["ordered_node_ids"], serde_json::json!([1, 2]));
    assert!(
        !parsed["nodes"][0]["read_columns"]
            .as_array()
            .expect("read_columns array")
            .is_empty(),
        "min_volume_filter must report non-empty read_columns in inspect --json"
    );
    assert!(
        !parsed["nodes"][1]["read_columns"]
            .as_array()
            .expect("read_columns array")
            .is_empty(),
        "causal_vwap must report non-empty read_columns in inspect --json"
    );
    assert!(
        !parsed["nodes"][1]["write_columns"]
            .as_array()
            .expect("write_columns array")
            .is_empty(),
        "causal_vwap must report non-empty write_columns in inspect --json"
    );

    // 3b. inspect sql_plan.pb --json verifies resolved read/write columns for vector_project_filter
    let out = Command::new(cli_bin())
        .arg("inspect")
        .arg(&sql_plan_pb)
        .arg("--json")
        .output()
        .expect("run inspect sql --json");
    assert!(out.status.success());
    let sql_parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("inspect sql --json must output valid JSON");
    assert_eq!(
        sql_parsed["nodes"][0]["read_columns"],
        serde_json::json!(["price", "symbol", "volume"])
    );
    assert_eq!(
        sql_parsed["nodes"][0]["write_columns"],
        serde_json::json!(["symbol", "unit_px"])
    );

    // 4. eject --plan spec_plan.pb -o ejected_from_pb.rs (preserves file metadata when omitted)
    let out = Command::new(cli_bin())
        .args(["eject", "--plan"])
        .arg(&spec_plan_pb)
        .arg("-o")
        .arg(&ejected_from_pb)
        .output()
        .expect("run eject --plan");
    assert!(
        out.status.success(),
        "eject --plan failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let pb_rs = fs::read_to_string(&ejected_from_pb).expect("read ejected_from_pb.rs");
    assert_hygiene(&pb_rs);
    assert!(pb_rs.contains("pub struct SpecFilterVwapCartridge"));

    // 4b. --name override on `compile --spec` and `eject --plan`
    let spec_override_pb = dir.join("spec_override.pb");
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&spec_json)
        .args(["--name", "custom_spec_name", "-o"])
        .arg(&spec_override_pb)
        .output()
        .expect("run compile --spec --name");
    assert!(
        out.status.success(),
        "compile --spec --name failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = Command::new(cli_bin())
        .args(["inspect", "--json"])
        .arg(&spec_override_pb)
        .output()
        .expect("inspect spec_override.pb");
    assert!(out.status.success());
    let ov_parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("valid inspect json");
    assert_eq!(ov_parsed["name"], "custom_spec_name");
    assert_eq!(ov_parsed["pipeline_id"], 42);
    assert_eq!(ov_parsed["schema_version"], 2);

    let out = Command::new(cli_bin())
        .args(["eject", "--plan"])
        .arg(&spec_plan_pb)
        .args(["--name", "overridden_plan_eject"])
        .output()
        .expect("run eject --plan --name");
    assert!(
        out.status.success(),
        "eject --plan --name failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let overridden_rs = String::from_utf8_lossy(&out.stdout);
    assert_hygiene(&overridden_rs);
    assert!(overridden_rs.contains("pub struct OverriddenPlanEjectCartridge"));

    // 4c. i32 / f32 inline --table schemas compile and inspect cleanly
    let i32_f32_pb = dir.join("i32_f32.pb");
    let out = Command::new(cli_bin())
        .args([
            "compile",
            "--sql",
            "SELECT id, px FROM quotes WHERE id > 10 AND px > 1.5",
            "--table",
            "quotes:id:i32,px:f32",
            "-o",
        ])
        .arg(&i32_f32_pb)
        .output()
        .expect("run compile --sql with i32/f32");
    assert!(
        out.status.success(),
        "compile --sql i32/f32 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = Command::new(cli_bin())
        .args(["inspect", "--json"])
        .arg(&i32_f32_pb)
        .output()
        .expect("inspect i32_f32.pb");
    assert!(out.status.success());
    let i32_parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("valid inspect json for i32/f32");
    assert_eq!(i32_parsed["pipeline_id"], 1);
    assert_eq!(i32_parsed["name"], "deltaring_pipeline");
    assert_eq!(i32_parsed["schema_version"], 1);
    assert_eq!(
        i32_parsed["nodes"][0]["read_columns"],
        serde_json::json!(["id", "px"])
    );
    assert_eq!(
        i32_parsed["nodes"][0]["write_columns"],
        serde_json::json!(["id", "px"])
    );

    // 5. eject --sql ... --schema schema.json -o ejected_from_sql.rs
    let out = Command::new(cli_bin())
        .args([
            "eject",
            "--sql",
            "SELECT symbol, price FROM ticks WHERE volume > 1.0",
            "--schema",
        ])
        .arg(&schema_json)
        .args(["--name", "sql_direct_eject", "-o"])
        .arg(&ejected_from_sql)
        .output()
        .expect("run eject --sql");
    assert!(
        out.status.success(),
        "eject --sql failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let sql_rs = fs::read_to_string(&ejected_from_sql).expect("read ejected_from_sql.rs");
    assert_hygiene(&sql_rs);
    assert!(sql_rs.contains("pub struct SqlDirectEjectCartridge"));
}

#[test]
fn cli_fails_fast_on_missing_schema_invalid_sql_and_invalid_spec() {
    let dir = ScopedCliTempDir::new("errors");
    let out_pb = dir.join("out.pb");
    let bad_spec = dir.join("bad_spec.json");
    fs::write(&bad_spec, r#"{"pipeline_id": 1, "name": "bad", "nodes": []}"#).expect("bad spec");

    // Missing --schema / --table for --sql
    let out = Command::new(cli_bin())
        .args(["compile", "--sql", "SELECT symbol FROM ticks", "-o"])
        .arg(&out_pb)
        .output()
        .expect("compile missing schema");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--schema") || stderr.contains("--table"));

    // Invalid SQL (DDL)
    let out = Command::new(cli_bin())
        .args([
            "compile",
            "--sql",
            "DROP TABLE ticks",
            "--table",
            "ticks:symbol:utf8",
            "-o",
        ])
        .arg(&out_pb)
        .output()
        .expect("compile invalid sql");
    assert!(!out.status.success());

    // Invalid spec JSON
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&bad_spec)
        .arg("-o")
        .arg(&out_pb)
        .output()
        .expect("compile invalid spec");
    assert!(!out.status.success());
}

#[test]
fn cli_rejects_flag_as_value_conflicting_spec_schema_and_missing_sql_file() {
    let dir = ScopedCliTempDir::new("strict_validation");
    let out_pb = dir.join("out.pb");
    let spec_json = dir.join("spec.json");
    let schema_json = dir.join("schema.json");
    fs::write(&spec_json, r#"{"pipeline_id":1,"name":"s","nodes":[],"edges":[]}"#).expect("spec");
    fs::write(&schema_json, r#"{"tables":{"ticks":[{"name":"symbol","data_type":"Utf8View"}]}}"#).expect("schema");

    // 1. `-o --json` must be rejected (flag-like value)
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&spec_json)
        .args(["-o", "--json"])
        .output()
        .expect("compile -o --json");
    assert!(!out.status.success(), "-o --json must be rejected");
    assert!(String::from_utf8_lossy(&out.stderr).contains("-o"));

    // 2. `--spec` combined with `--schema` must be rejected
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&spec_json)
        .arg("--schema")
        .arg(&schema_json)
        .arg("-o")
        .arg(&out_pb)
        .output()
        .expect("compile --spec --schema");
    assert!(!out.status.success(), "--spec --schema must be rejected");
    assert!(String::from_utf8_lossy(&out.stderr).contains("--spec"));

    // 3. Missing `.sql` file must error explicitly instead of parsing filename as SQL
    let missing_sql = dir.join("does_not_exist.sql");
    let out = Command::new(cli_bin())
        .args(["compile", "--sql"])
        .arg(&missing_sql)
        .args(["--table", "ticks:symbol:utf8", "-o"])
        .arg(&out_pb)
        .output()
        .expect("compile missing .sql");
    assert!(!out.status.success(), "missing .sql file must fail");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("SQL file not found"), "expected missing SQL file error, got: {stderr}");

    // 4. SQL starting with `--` comment is still accepted by `--sql`
    let comment_pb = dir.join("comment.pb");
    let out = Command::new(cli_bin())
        .args([
            "compile",
            "--sql",
            "-- leading SQL comment\nSELECT symbol FROM ticks",
            "--table",
            "ticks:symbol:utf8",
            "-o",
        ])
        .arg(&comment_pb)
        .output()
        .expect("compile sql with -- comment");
    assert!(
        out.status.success(),
        "SQL starting with `--` comment should succeed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 5. Whitespace-only `--name` must be rejected
    let out = Command::new(cli_bin())
        .args(["compile", "--spec"])
        .arg(&spec_json)
        .args(["--name", "   ", "-o"])
        .arg(&out_pb)
        .output()
        .expect("compile whitespace --name");
    assert!(!out.status.success(), "whitespace-only --name must be rejected");
}

#[test]
fn cli_validate_wasm_accepts_valid_wat_and_rejects_invalid_abi() {
    let dir = ScopedCliTempDir::new("validate_wasm");
    let valid_wat = dir.join("valid_udf.wat");
    let invalid_wat = dir.join("invalid_udf.wat");

    fs::write(
        &valid_wat,
        r#"(module
          (memory (export "memory") 1)
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param i32) (result i32) (i32.const 1024))
          (func (export "deltaring_process_f64")
            (param i32 i32 i32 i32 i32 i32) (result i32)
            (i32.const 0)))"#,
    )
    .expect("write valid wat");

    fs::write(&invalid_wat, r#"(module (memory (export "memory") 1))"#).expect("write invalid wat");

    let out = Command::new(cli_bin())
        .args(["validate-wasm", "--json"])
        .arg(&valid_wat)
        .output()
        .expect("run validate-wasm --json");
    assert!(
        out.status.success(),
        "validate-wasm failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("valid validate-wasm json");
    assert_eq!(parsed["valid"], true);
    assert_eq!(parsed["abi_version"], 1);
    assert!(parsed["instantiate_us"].is_number());

    let out_bad = Command::new(cli_bin())
        .arg("validate-wasm")
        .arg(&invalid_wat)
        .output()
        .expect("run validate-wasm invalid");
    assert!(!out_bad.status.success());

    // Reject --max-memory-mb 0 with a clear error message
    let out_zero_mem = Command::new(cli_bin())
        .args(["validate-wasm", "--max-memory-mb", "0"])
        .arg(&valid_wat)
        .output()
        .expect("run validate-wasm --max-memory-mb 0");
    assert!(!out_zero_mem.status.success());
    let zero_stderr = String::from_utf8_lossy(&out_zero_mem.stderr);
    assert!(
        zero_stderr.contains("--max-memory-mb"),
        "expected clear --max-memory-mb error, got: {zero_stderr}"
    );

    // Inspect a PipelineTopology carrying a wasm_module succeeds via wasm-jit assembler
    let wasm_plan_pb = dir.join("wasm_plan.pb");
    let valid_wat_bytes = fs::read(&valid_wat).expect("read valid wat");
    let wasm_topo = deltaring_plan::PipelineTopology {
        pipeline_id: 88,
        name: "cli_wasm_inspect".to_string(),
        schema_version: 1,
        nodes: vec![deltaring_plan::OperatorNode {
            node_id: 1,
            operator_kind: "wasm_udf".to_string(),
            contract: None,
            config_payload: b"{}".to_vec(),
            wasm_module: Some(valid_wat_bytes),
        }],
        edges: vec![],
    };
    fs::write(&wasm_plan_pb, deltaring_plan::encode_topology(&wasm_topo)).expect("write wasm_plan.pb");

    let out_inspect = Command::new(cli_bin())
        .args(["inspect", "--json"])
        .arg(&wasm_plan_pb)
        .output()
        .expect("run inspect on wasm topology");
    assert!(
        out_inspect.status.success(),
        "inspect on wasm_module topology failed: {}",
        String::from_utf8_lossy(&out_inspect.stderr)
    );
    let insp: serde_json::Value =
        serde_json::from_slice(&out_inspect.stdout).expect("valid inspect json for wasm");
    assert_eq!(insp["valid"], true);
    assert_eq!(insp["nodes"][0]["contract_name"], "wasm_sandbox");
    assert_eq!(insp["nodes"][0]["read_columns"], serde_json::json!(["price"]));
    assert_eq!(insp["nodes"][0]["write_columns"], serde_json::json!(["wasm_out"]));
}
