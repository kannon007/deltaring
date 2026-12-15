//! End-to-end `deltaring eject` compilation & bit-exact execution roundtrip tests.
//!
//! Verifies that ejected Rust cartridges:
//! 1. Contain zero `'a` lifetimes, `Pin`, `async`, `SystemTime`, or `Instant` tokens.
//! 2. Compile cleanly with `rustc --edition=2021 -D warnings` using only `--extern deltaring_plan`.
//! 3. Produce 100% bit-exact Parquet bytes and identical `EpochIronLedger` counts matching
//!    `PipelineAssembler::with_builtins().assemble(&topology)` in both `batch=64` (stream) and
//!    `batch=16,384` (FastLanes batch) modes.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::SystemTime;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{EpochIronLedger, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::{
    eject_rust_cartridge, ChannelEdge, OperatorNode, PartitionStrategy, PipelineAssembler,
    PipelineTopology,
};
use deltaring_ring::slice_into_deltaring_frames;
use deltaring_state::ScopedTempDir;

fn resolve_profile_dir(current_exe: &Path) -> PathBuf {
    for ancestor in current_exe.ancestors().skip(1) {
        if let Some(name) = ancestor.file_name().and_then(|n| n.to_str()) {
            if matches!(name, "deps" | "build") {
                if let Some(profile_dir) = ancestor.parent() {
                    return profile_dir.to_path_buf();
                }
            }
        }
    }
    current_exe.parent().expect("exe parent dir").to_path_buf()
}

fn is_linkable_artifact(name: &str) -> bool {
    name.ends_with(".rlib")
        || name.ends_with(".so")
        || name.ends_with(".dll")
        || name.ends_with(".dylib")
        || name.ends_with(".lib")
        || name.ends_with(".a")
}

fn scan_artifact_dir(
    dir: &Path,
    best_plan: &mut Option<(SystemTime, PathBuf)>,
    dep_dirs: &mut BTreeSet<PathBuf>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut has_artifact = false;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if is_linkable_artifact(name) {
            has_artifact = true;
        }
        if (name.starts_with("libdeltaring_plan-") || name == "libdeltaring_plan.rlib")
            && name.ends_with(".rlib")
        {
            let modified = entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            if best_plan.as_ref().is_none_or(|(t, _)| modified >= *t) {
                *best_plan = Some((modified, path));
            }
        }
    }
    if has_artifact {
        dep_dirs.insert(dir.to_path_buf());
    }
}

fn scan_build_output_file(output_file: &Path, native_dirs: &mut BTreeSet<PathBuf>) {
    let Ok(text) = fs::read_to_string(output_file) else {
        return;
    };
    for line in text.lines() {
        let Some(rest) = line
            .trim()
            .strip_prefix("cargo:rustc-link-search=")
            .or_else(|| line.trim().strip_prefix("cargo::rustc-link-search="))
        else {
            continue;
        };
        if let Some(dir) = rest.strip_prefix("native=") {
            native_dirs.insert(PathBuf::from(dir.trim()));
        } else if let Some(dir) = rest.strip_prefix("all=") {
            native_dirs.insert(PathBuf::from(dir.trim()));
        } else if !rest.contains('=') {
            native_dirs.insert(PathBuf::from(rest.trim()));
        }
    }
}

fn scan_build_script_outputs(dir: &Path, native_dirs: &mut BTreeSet<PathBuf>) {
    // Legacy Cargo layout writes build-script stdout to `output`; Cargo 1.99+ build-dir-new-layout writes `stdout`.
    scan_build_output_file(&dir.join("output"), native_dirs);
    scan_build_output_file(&dir.join("stdout"), native_dirs);
}

/// Discovers `libdeltaring_plan*.rlib`, dependency search dirs, and native link dirs across both
/// legacy (`target/<profile>/deps`) and Cargo 1.99+ build-dir (`target/<profile>/build/<pkg>/<hash>/out`) layouts.
fn discover_cargo_link_env(current_exe: &Path) -> (PathBuf, Vec<PathBuf>, Vec<PathBuf>) {
    let profile_dir = resolve_profile_dir(current_exe);
    let mut best_plan: Option<(SystemTime, PathBuf)> = None;
    let mut dep_dirs = BTreeSet::new();
    let mut native_dirs = BTreeSet::new();

    if let Some(exe_dir) = current_exe.parent() {
        scan_artifact_dir(exe_dir, &mut best_plan, &mut dep_dirs);
    }
    scan_artifact_dir(&profile_dir.join("deps"), &mut best_plan, &mut dep_dirs);

    let build_dir = profile_dir.join("build");
    if let Ok(level1) = fs::read_dir(&build_dir) {
        for e1 in level1.flatten() {
            let p1 = e1.path();
            if !p1.is_dir() {
                continue;
            }
            scan_build_script_outputs(&p1, &mut native_dirs);
            scan_artifact_dir(&p1.join("out"), &mut best_plan, &mut dep_dirs);
            if let Ok(level2) = fs::read_dir(&p1) {
                for e2 in level2.flatten() {
                    let p2 = e2.path();
                    if !p2.is_dir() {
                        continue;
                    }
                    scan_build_script_outputs(&p2, &mut native_dirs);
                    scan_artifact_dir(&p2.join("out"), &mut best_plan, &mut dep_dirs);
                    if let Ok(level3) = fs::read_dir(&p2) {
                        for e3 in level3.flatten() {
                            let p3 = e3.path();
                            if p3.is_dir() {
                                scan_build_script_outputs(&p3, &mut native_dirs);
                            }
                        }
                    }
                }
            }
        }
    }

    let rlib_path = best_plan.map(|(_, p)| p).unwrap_or_else(|| {
        panic!(
            "no libdeltaring_plan*.rlib found under profile dir '{}'",
            profile_dir.display()
        )
    });
    (
        rlib_path,
        dep_dirs.into_iter().collect(),
        native_dirs.into_iter().collect(),
    )
}

fn assert_ejected_hygiene(src: &str) {
    assert!(src.contains("#![forbid(unsafe_code)]"));
    assert!(src.contains("CartridgeContract"));
    assert!(!src.contains("'a"), "ejected code must not contain 'a lifetimes");
    assert!(!src.contains("Pin"), "ejected code must not contain Pin");
    assert!(!src.contains("async"), "ejected code must not contain async");
    assert!(
        !src.contains("SystemTime"),
        "ejected code must not contain SystemTime"
    );
    assert!(
        !src.contains("Instant"),
        "ejected code must not contain Instant"
    );
}

fn build_deterministic_dataset(total_rows: usize) -> RecordBatch {
    let mut symbols = Vec::with_capacity(total_rows);
    let mut prices = Vec::with_capacity(total_rows);
    let mut volumes = Vec::with_capacity(total_rows);

    let tickers = ["AAPL", "MSFT", "NVDA", "TSLA"];
    for i in 0..total_rows {
        symbols.push(tickers[i % tickers.len()]);
        if i % 53 == 0 {
            prices.push("NaN_CORRUPT".to_string());
        } else {
            prices.push(format!("{:.4}", 100.0 + (i % 97) as f64 * 0.5));
        }
        if i % 7 == 0 && i % 53 != 0 {
            volumes.push(2.0);
        } else {
            volumes.push(10.0 + (i % 13) as f64);
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(symbols)),
            Arc::new(StringViewArray::from(
                prices.iter().map(String::as_str).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(volumes)),
        ],
    )
    .expect("deterministic dataset")
}

fn run_interpreted_weighted(
    topology: &PipelineTopology,
    input: &RecordBatch,
    weights: Option<&[i32]>,
    chunk_rows: usize,
    checksum_col: Option<&str>,
) -> (Vec<u8>, EpochIronLedger) {
    let mut runtime = PipelineAssembler::with_builtins()
        .assemble(topology)
        .expect("assemble topology")
        .into_runtime(None, checksum_col.map(str::to_string));

    let base_env = FrameEnvelope::new_data(
        topology.pipeline_id,
        1,
        0,
        1,
        1_733_000_000_000,
        1,
        input.num_rows() as u32,
    );
    let frames = slice_into_deltaring_frames(base_env, input, weights, chunk_rows).expect("slice");
    for frame in frames {
        runtime.step_frame(frame).expect("step data frame");
    }
    let barrier = DeltaBatch::try_new(
        FrameEnvelope::new_control(
            FrameKind::EpochBarrier,
            topology.pipeline_id,
            1,
            0,
            999_999,
            1_733_000_001_000,
            1,
        ),
        RecordBatch::new_empty(input.schema()),
        None,
        None,
    )
    .expect("barrier");
    runtime.step_frame(barrier).expect("epoch barrier");

    let parquet_bytes = runtime.export_committed_parquet().expect("parquet bytes");
    (parquet_bytes, runtime.sealed_ledgers()[0])
}

fn run_interpreted(
    topology: &PipelineTopology,
    input: &RecordBatch,
    chunk_rows: usize,
    checksum_col: Option<&str>,
) -> (Vec<u8>, EpochIronLedger) {
    run_interpreted_weighted(topology, input, None, chunk_rows, checksum_col)
}

fn compile_and_run_ejected_runner(
    test_tag: &str,
    ejected_src: &str,
    runner_src: &str,
) -> ((Vec<u8>, String), (Vec<u8>, String)) {
    let current_exe = std::env::current_exe().expect("current_exe");
    let (rlib_path, dep_dirs, native_dirs) = discover_cargo_link_env(&current_exe);

    let work_dir = ScopedTempDir::new(&format!("eject_test_{test_tag}"));

    fs::write(work_dir.join("ejected.rs"), ejected_src).expect("write ejected.rs");
    let runner_rs = work_dir.join("runner.rs");
    fs::write(&runner_rs, runner_src).expect("write runner.rs");

    let bin_name = if cfg!(windows) {
        "runner.exe"
    } else {
        "runner"
    };
    let runner_bin = work_dir.join(bin_name);

    // Use a `@rustc.rsp` response file so hundreds of Cargo 1.99 unit-scoped `-L dependency=`
    // directories never hit the Windows 32 KiB CreateProcess command-line limit.
    let mut rsp = String::new();
    rsp.push_str("--edition=2021\n-D\nwarnings\n");
    rsp.push_str(&format!("{}\n", runner_rs.display()));
    rsp.push_str(&format!("-o\n{}\n", runner_bin.display()));
    rsp.push_str(&format!("--extern\ndeltaring_plan={}\n", rlib_path.display()));
    for dir in &dep_dirs {
        rsp.push_str(&format!("-L\ndependency={}\n", dir.display()));
    }
    for dir in &native_dirs {
        rsp.push_str(&format!("-L\nnative={}\n", dir.display()));
    }
    let rsp_path = work_dir.join("rustc.rsp");
    fs::write(&rsp_path, &rsp).expect("write rustc.rsp");

    let mut cmd = Command::new("rustc");
    cmd.arg(format!("@{}", rsp_path.display()));

    let rustc_out = cmd.output().expect("invoke rustc");

    assert!(
        rustc_out.status.success(),
        "rustc failed to compile ejected cartridge:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&rustc_out.stdout),
        String::from_utf8_lossy(&rustc_out.stderr)
    );

    let run_out = Command::new(&runner_bin)
        .arg(work_dir.path())
        .output()
        .expect("run compiled ejected binary");
    assert!(
        run_out.status.success(),
        "ejected runner failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );

    let stream_pq = fs::read(work_dir.join("stream.parquet")).expect("stream parquet");
    let stream_ledger = fs::read_to_string(work_dir.join("stream.ledger")).expect("stream ledger");
    let batch_pq = fs::read(work_dir.join("batch.parquet")).expect("batch parquet");
    let batch_ledger = fs::read_to_string(work_dir.join("batch.ledger")).expect("batch ledger");

    ((stream_pq, stream_ledger), (batch_pq, batch_ledger))
}

fn compile_and_run_ejected(
    test_tag: &str,
    ejected_src: &str,
    struct_name: &str,
    pipeline_id: u32,
    checksum_col: Option<&str>,
) -> ((Vec<u8>, String), (Vec<u8>, String)) {
    let checksum_expr = match checksum_col {
        Some(col) => format!("Some({col:?}.to_string())"),
        None => "None".to_string(),
    };
    let runner_src = format!(
        r#"#![forbid(unsafe_code)]
mod ejected;

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use deltaring_plan::eject_prelude::arrow_array::{{Float64Array, RecordBatch, StringViewArray}};
use deltaring_plan::eject_prelude::arrow_schema::{{DataType, Field, Schema}};
use deltaring_plan::eject_prelude::*;

fn build_dataset(total_rows: usize) -> RecordBatch {{
    let mut symbols = Vec::with_capacity(total_rows);
    let mut prices = Vec::with_capacity(total_rows);
    let mut volumes = Vec::with_capacity(total_rows);
    let tickers = ["AAPL", "MSFT", "NVDA", "TSLA"];
    for i in 0..total_rows {{
        symbols.push(tickers[i % tickers.len()]);
        if i % 53 == 0 {{
            prices.push("NaN_CORRUPT".to_string());
        }} else {{
            prices.push(format!("{{:.4}}", 100.0 + (i % 97) as f64 * 0.5));
        }}
        if i % 7 == 0 && i % 53 != 0 {{
            volumes.push(2.0);
        }} else {{
            volumes.push(10.0 + (i % 13) as f64);
        }}
    }}
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(symbols)),
            Arc::new(StringViewArray::from(
                prices.iter().map(String::as_str).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(volumes)),
        ],
    )
    .expect("dataset")
}}

fn run_mode(input: &RecordBatch, chunk_rows: usize, out_dir: &PathBuf, tag: &str) {{
    let cartridge = ejected::{struct_name}::new().expect("construct ejected cartridge");
    let mut runtime = DeterministicRingRuntime::new(
        None,
        vec![Box::new(cartridge)],
        {checksum_expr},
    );
    let base_env = FrameEnvelope::new_data(
        {pipeline_id},
        1,
        0,
        1,
        1_733_000_000_000,
        1,
        input.num_rows() as u32,
    );
    let frames = slice_into_deltaring_frames(base_env, input, None, chunk_rows).expect("slice");
    for frame in frames {{
        runtime.step_frame(frame).expect("step data frame");
    }}
    let barrier = DeltaBatch::try_new(
        FrameEnvelope::new_control(
            FrameKind::EpochBarrier,
            {pipeline_id},
            1,
            0,
            999_999,
            1_733_000_001_000,
            1,
        ),
        RecordBatch::new_empty(input.schema()),
        None,
        None,
    )
    .expect("barrier");
    runtime.step_frame(barrier).expect("epoch barrier");

    let pq = runtime.export_committed_parquet().expect("parquet");
    let ledger = runtime.sealed_ledgers()[0];
    fs::write(out_dir.join(format!("{{tag}}.parquet")), pq).expect("write parquet");
    let ledger_line = format!(
        "{{}},{{}},{{}},{{}},{{}},{{}}",
        ledger.epoch_id,
        ledger.source_rows,
        ledger.synthesized_rows,
        ledger.sink_committed_rows,
        ledger.filtered_rows,
        ledger.aux_dlq_rows
    );
    fs::write(out_dir.join(format!("{{tag}}.ledger")), ledger_line).expect("write ledger");
}}

fn main() {{
    let out_dir = PathBuf::from(std::env::args().nth(1).expect("out_dir"));
    let input = build_dataset(1_024);
    run_mode(&input, 64, &out_dir, "stream");
    run_mode(&input, 16_384, &out_dir, "batch");
}}
"#
    );
    compile_and_run_ejected_runner(test_tag, ejected_src, &runner_src)
}

fn format_ledger(l: EpochIronLedger) -> String {
    format!(
        "{},{},{},{},{},{}",
        l.epoch_id,
        l.source_rows,
        l.synthesized_rows,
        l.sink_committed_rows,
        l.filtered_rows,
        l.aux_dlq_rows
    )
}

#[test]
fn ejected_multi_node_pipeline_compiles_with_zero_warnings_and_matches_interpreted_bit_exact() {
    let topology = PipelineTopology {
        pipeline_id: 101,
        name: "multi_stage_alpha".to_string(),
        schema_version: 1,
        nodes: vec![
            OperatorNode {
                node_id: 1,
                operator_kind: "vector_project_filter".to_string(),
                contract: None,
                config_payload: br#"{
                    "pruned_columns": ["symbol", "price", "volume"],
                    "predicate": {
                        "Binary": {
                            "left": { "Column": "symbol" },
                            "op": "NotEq",
                            "right": { "Literal": { "Utf8": "TSLA" } }
                        }
                    },
                    "projections": [
                        { "expr": { "Column": "symbol" }, "alias": "symbol" },
                        { "expr": { "Column": "price" }, "alias": "price" },
                        { "expr": { "Column": "volume" }, "alias": "volume" }
                    ]
                }"#
                .to_vec(),
                wasm_module: None,
            },
            OperatorNode {
                node_id: 2,
                operator_kind: "min_volume_filter".to_string(),
                contract: None,
                config_payload: br#"{"min_volume":5.0}"#.to_vec(),
                wasm_module: None,
            },
            OperatorNode {
                node_id: 3,
                operator_kind: "causal_vwap".to_string(),
                contract: None,
                config_payload: b"{}".to_vec(),
                wasm_module: None,
            },
        ],
        edges: vec![
            ChannelEdge {
                from_node_id: 1,
                to_node_id: 2,
                partition: PartitionStrategy::Forward as i32,
            },
            ChannelEdge {
                from_node_id: 2,
                to_node_id: 3,
                partition: PartitionStrategy::Forward as i32,
            },
        ],
    };

    let ejected_src = eject_rust_cartridge(&topology).expect("eject multi-node topology");
    assert_ejected_hygiene(&ejected_src);
    assert!(ejected_src.contains("pub struct MultiStageAlphaCartridge"));

    let input = build_deterministic_dataset(1_024);
    let (interp_stream_pq, interp_stream_ledger) =
        run_interpreted(&topology, &input, 64, Some("vwap_factor"));
    let (interp_batch_pq, interp_batch_ledger) =
        run_interpreted(&topology, &input, 16_384, Some("vwap_factor"));

    assert_eq!(interp_stream_pq, interp_batch_pq);
    assert_eq!(interp_stream_ledger, interp_batch_ledger);
    assert!(interp_stream_ledger.filtered_rows > 0);
    assert!(interp_stream_ledger.aux_dlq_rows > 0);

    let ((ej_stream_pq, ej_stream_ledger), (ej_batch_pq, ej_batch_ledger)) =
        compile_and_run_ejected(
            "multi_node",
            &ejected_src,
            "MultiStageAlphaCartridge",
            topology.pipeline_id,
            Some("vwap_factor"),
        );

    assert_eq!(
        ej_stream_pq, interp_stream_pq,
        "ejected stream Parquet bytes must match interpreted pipeline bit-for-bit"
    );
    assert_eq!(
        ej_batch_pq, interp_batch_pq,
        "ejected batch Parquet bytes must match interpreted pipeline bit-for-bit"
    );
    assert_eq!(ej_stream_ledger, format_ledger(interp_stream_ledger));
    assert_eq!(ej_batch_ledger, format_ledger(interp_batch_ledger));
}

#[cfg(feature = "sql-compiler")]
#[test]
fn ejected_sql_compiled_pipeline_compiles_and_matches_interpreted_bit_exact() {
    use deltaring_plan::SqlCompiler;

    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Utf8View, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let mut compiler = SqlCompiler::new();
    compiler.register_table("ticks", schema);

    let topology = compiler
        .compile_sql(
            202,
            "sql_tick_filter",
            1,
            "SELECT symbol, volume * 2.0 AS doubled_vol FROM ticks WHERE volume >= 5.0",
        )
        .expect("compile sql");

    let ejected_src = eject_rust_cartridge(&topology).expect("eject sql topology");
    assert_ejected_hygiene(&ejected_src);
    assert!(ejected_src.contains("pub struct SqlTickFilterCartridge"));
    assert!(ejected_src.contains(r#"read_columns: &["symbol", "volume"]"#));
    assert!(ejected_src.contains(r#"write_columns: &["doubled_vol", "symbol"]"#));

    let input = build_deterministic_dataset(1_024);
    let (interp_stream_pq, interp_stream_ledger) =
        run_interpreted(&topology, &input, 64, Some("doubled_vol"));
    let (interp_batch_pq, interp_batch_ledger) =
        run_interpreted(&topology, &input, 16_384, Some("doubled_vol"));

    let ((ej_stream_pq, ej_stream_ledger), (ej_batch_pq, ej_batch_ledger)) =
        compile_and_run_ejected(
            "sql_compiled",
            &ejected_src,
            "SqlTickFilterCartridge",
            topology.pipeline_id,
            Some("doubled_vol"),
        );

    assert_eq!(ej_stream_pq, interp_stream_pq);
    assert_eq!(ej_batch_pq, interp_batch_pq);
    assert_eq!(ej_stream_ledger, format_ledger(interp_stream_ledger));
    assert_eq!(ej_batch_ledger, format_ledger(interp_batch_ledger));
}

fn build_stream_join_dataset(total_rows: usize) -> (RecordBatch, Vec<i32>) {
    let mut sides = Vec::with_capacity(total_rows);
    let mut order_ids = Vec::with_capacity(total_rows);
    let mut item_ids = Vec::with_capacity(total_rows);
    let mut unit_prices = Vec::with_capacity(total_rows);
    let mut weights = Vec::with_capacity(total_rows);

    for i in 0..total_rows {
        let g = i % 8;
        let ord = (i / 8) as i64;
        if i % 64 == 63 {
            sides.push("L");
            order_ids.push(None);
            item_ids.push(None);
            unit_prices.push(0.0);
            weights.push(1);
        } else if g == 0 {
            sides.push("L");
            order_ids.push(Some(ord));
            item_ids.push(None);
            unit_prices.push(0.0);
            weights.push(1);
        } else if g == 1 || g == 2 || g == 3 {
            sides.push("R");
            order_ids.push(Some(ord));
            item_ids.push(Some(ord * 10 + g as i64));
            unit_prices.push(10.0 + g as f64 * 2.5);
            weights.push(1);
        } else if g == 4 {
            sides.push("R");
            order_ids.push(Some(ord));
            item_ids.push(Some(ord * 10 + 1));
            unit_prices.push(12.5);
            weights.push(-1);
        } else if g == 5 {
            sides.push("R");
            order_ids.push(Some(ord));
            item_ids.push(Some(ord * 10 + 1));
            unit_prices.push(15.0);
            weights.push(1);
        } else if g == 6 {
            sides.push("L");
            order_ids.push(Some(ord));
            item_ids.push(None);
            unit_prices.push(0.0);
            weights.push(-1);
        } else {
            sides.push("L");
            order_ids.push(Some(ord));
            item_ids.push(None);
            unit_prices.push(0.0);
            weights.push(1);
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("side", DataType::Utf8View, false),
        Field::new("order_id", DataType::Int64, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("unit_price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(sides)),
            Arc::new(Int64Array::from(order_ids)),
            Arc::new(Int64Array::from(item_ids)),
            Arc::new(Float64Array::from(unit_prices)),
        ],
    )
    .expect("stream join dataset");
    (rb, weights)
}

#[test]
fn ejected_stream_join_compiles_with_zero_warnings_and_matches_interpreted_bit_exact() {
    let topology = PipelineTopology {
        pipeline_id: 303,
        name: "ejected_wide_join".to_string(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "stream_join".to_string(),
            contract: None,
            config_payload: br#"{
                "key_columns": ["order_id"],
                "left_pk_columns": ["order_id"],
                "right_pk_columns": ["item_id"],
                "right_value_columns": ["item_id", "unit_price"],
                "right_value_types": ["Int64", "Float64"],
                "output_prefix": "right_",
                "side_column": "side",
                "right_side_value": "R"
            }"#
            .to_vec(),
            wasm_module: None,
        }],
        edges: vec![],
    };

    let ejected_src = eject_rust_cartridge(&topology).expect("eject stream_join");
    assert_ejected_hygiene(&ejected_src);
    assert!(ejected_src.contains("pub struct EjectedWideJoinCartridge"));

    let (input, weights) = build_stream_join_dataset(1_024);
    let (interp_stream_pq, interp_stream_ledger) =
        run_interpreted_weighted(&topology, &input, Some(&weights), 64, Some("right_unit_price"));
    let (interp_batch_pq, interp_batch_ledger) =
        run_interpreted_weighted(&topology, &input, Some(&weights), 16_384, Some("right_unit_price"));

    assert_eq!(interp_stream_pq, interp_batch_pq);
    assert_eq!(interp_stream_ledger, interp_batch_ledger);
    assert!(interp_stream_ledger.filtered_rows > 0);
    assert!(interp_stream_ledger.synthesized_rows > 0);
    assert!(interp_stream_ledger.aux_dlq_rows > 0);

    let runner_src = r#"#![forbid(unsafe_code)]
mod ejected;

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use deltaring_plan::eject_prelude::arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use deltaring_plan::eject_prelude::arrow_schema::{DataType, Field, Schema};
use deltaring_plan::eject_prelude::*;

fn build_dataset(total_rows: usize) -> (RecordBatch, Vec<i32>) {
    let mut sides = Vec::with_capacity(total_rows);
    let mut order_ids = Vec::with_capacity(total_rows);
    let mut item_ids = Vec::with_capacity(total_rows);
    let mut unit_prices = Vec::with_capacity(total_rows);
    let mut weights = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let g = i % 8;
        let ord = (i / 8) as i64;
        if i % 64 == 63 {
            sides.push("L"); order_ids.push(None); item_ids.push(None); unit_prices.push(0.0); weights.push(1);
        } else if g == 0 {
            sides.push("L"); order_ids.push(Some(ord)); item_ids.push(None); unit_prices.push(0.0); weights.push(1);
        } else if g == 1 || g == 2 || g == 3 {
            sides.push("R"); order_ids.push(Some(ord)); item_ids.push(Some(ord * 10 + g as i64)); unit_prices.push(10.0 + g as f64 * 2.5); weights.push(1);
        } else if g == 4 {
            sides.push("R"); order_ids.push(Some(ord)); item_ids.push(Some(ord * 10 + 1)); unit_prices.push(12.5); weights.push(-1);
        } else if g == 5 {
            sides.push("R"); order_ids.push(Some(ord)); item_ids.push(Some(ord * 10 + 1)); unit_prices.push(15.0); weights.push(1);
        } else if g == 6 {
            sides.push("L"); order_ids.push(Some(ord)); item_ids.push(None); unit_prices.push(0.0); weights.push(-1);
        } else {
            sides.push("L"); order_ids.push(Some(ord)); item_ids.push(None); unit_prices.push(0.0); weights.push(1);
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("side", DataType::Utf8View, false),
        Field::new("order_id", DataType::Int64, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("unit_price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(schema, vec![
        Arc::new(StringViewArray::from(sides)),
        Arc::new(Int64Array::from(order_ids)),
        Arc::new(Int64Array::from(item_ids)),
        Arc::new(Float64Array::from(unit_prices)),
    ]).expect("dataset");
    (rb, weights)
}

fn run_mode(input: &RecordBatch, weights: &[i32], chunk_rows: usize, out_dir: &PathBuf, tag: &str) {
    let cartridge = ejected::EjectedWideJoinCartridge::new().expect("construct");
    let mut runtime = DeterministicRingRuntime::new(None, vec![Box::new(cartridge)], Some("right_unit_price".to_string()));
    let base_env = FrameEnvelope::new_data(303, 1, 0, 1, 1_733_000_000_000, 1, input.num_rows() as u32);
    for frame in slice_into_deltaring_frames(base_env, input, Some(weights), chunk_rows).expect("slice") {
        runtime.step_frame(frame).expect("step");
    }
    let barrier = DeltaBatch::try_new(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 303, 1, 0, 999_999, 1_733_000_001_000, 1),
        RecordBatch::new_empty(input.schema()), None, None,
    ).expect("barrier");
    runtime.step_frame(barrier).expect("barrier");
    let pq = runtime.export_committed_parquet().expect("parquet");
    let l = runtime.sealed_ledgers()[0];
    fs::write(out_dir.join(format!("{tag}.parquet")), pq).expect("write parquet");
    fs::write(out_dir.join(format!("{tag}.ledger")), format!("{},{},{},{},{},{}", l.epoch_id, l.source_rows, l.synthesized_rows, l.sink_committed_rows, l.filtered_rows, l.aux_dlq_rows)).expect("write ledger");
}

fn main() {
    let out_dir = PathBuf::from(std::env::args().nth(1).expect("out_dir"));
    let (input, weights) = build_dataset(1_024);
    run_mode(&input, &weights, 64, &out_dir, "stream");
    run_mode(&input, &weights, 16_384, &out_dir, "batch");
}
"#;

    let ((ej_stream_pq, ej_stream_ledger), (ej_batch_pq, ej_batch_ledger)) =
        compile_and_run_ejected_runner("stream_join", &ejected_src, runner_src);

    assert_eq!(ej_stream_pq, interp_stream_pq);
    assert_eq!(ej_batch_pq, interp_batch_pq);
    assert_eq!(ej_stream_ledger, format_ledger(interp_stream_ledger));
    assert_eq!(ej_batch_ledger, format_ledger(interp_batch_ledger));
}

#[test]
fn ejected_pipeline_named_stream_join_cartridge_avoids_prelude_collision_and_compiles() {
    let topology = PipelineTopology {
        pipeline_id: 304,
        name: "stream_join_cartridge".to_string(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "stream_join".to_string(),
            contract: None,
            config_payload: br#"{
                "key_columns": ["order_id"],
                "left_pk_columns": ["order_id"],
                "right_pk_columns": ["item_id"],
                "right_value_columns": ["item_id", "unit_price"],
                "right_value_types": ["Int64", "Float64"],
                "output_prefix": "right_",
                "side_column": "side",
                "right_side_value": "R"
            }"#
            .to_vec(),
            wasm_module: None,
        }],
        edges: vec![],
    };

    let ejected_src = eject_rust_cartridge(&topology).expect("eject colliding name");
    assert_ejected_hygiene(&ejected_src);
    assert!(
        ejected_src.contains("pub struct EjectedStreamJoinCartridge"),
        "expected Ejected prefix to avoid prelude collision, got:\n{ejected_src}"
    );

    let runner_src = r#"#![forbid(unsafe_code)]
mod ejected;
use std::fs;
use std::path::PathBuf;
use deltaring_plan::eject_prelude::*;

fn main() {
    let out_dir = PathBuf::from(std::env::args().nth(1).expect("out_dir"));
    let cartridge = ejected::EjectedStreamJoinCartridge::new().expect("construct");
    assert_eq!(cartridge.contract().name, "stream_join_cartridge");
    fs::write(out_dir.join("stream.parquet"), b"ok").expect("w");
    fs::write(out_dir.join("stream.ledger"), "ok").expect("w");
    fs::write(out_dir.join("batch.parquet"), b"ok").expect("w");
    fs::write(out_dir.join("batch.ledger"), "ok").expect("w");
}
"#;
    let ((spq, _), (bpq, _)) =
        compile_and_run_ejected_runner("colliding_sj_name", &ejected_src, runner_src);
    assert_eq!(spq, b"ok");
    assert_eq!(bpq, b"ok");
}
