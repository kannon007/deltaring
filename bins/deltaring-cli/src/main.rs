//! L3 Topology Compiler, Validator & One-Click `eject` CLI (`deltaring-cli`).

#![forbid(unsafe_code)]

mod alloc;
mod cli;
mod cli_ops;
mod compact_cmd;
mod dlq_cmd;
mod dlq_replay;
mod dlq_replay_resolve;
mod job_cmd;
mod ops_cmd;
mod reconcile_cmd;
mod schema_loader;
mod shadow_cmd;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::ExitCode;
use std::time::Instant;

use deltaring_plan::{
    compile_json_spec, decode_topology, eject_rust_cartridge, encode_topology,
    is_compiled_job_bytes, PartitionStrategy, PipelineAssembler, PipelineTopology, SqlCompiler,
};
use deltaring_wasm::{WasmRuntimeEngine, DEFAULT_BASE_FUEL};
use serde::Serialize;

use crate::cli::{
    load_table_schemas, parse_args, resolve_sql_text, Command, CompileArgs, EjectArgs, EjectSource,
    InspectArgs, PipelineInput, ValidateWasmArgs,
};

fn main() -> ExitCode {
    match parse_args(std::env::args().skip(1)) {
        Ok(None) => ExitCode::SUCCESS,
        Ok(Some(Command::Run(path))) => job_cmd::cmd_run_job(&path),
        Ok(Some(Command::DryRun(a))) => ops_cmd::cmd_dry_run(&a),
        Ok(Some(Command::Diff(a))) => ops_cmd::cmd_diff(&a),
        Ok(Some(Command::Status(a))) => ops_cmd::cmd_status(&a),
        Ok(Some(Command::Doctor(a))) => ops_cmd::cmd_doctor(&a),
        Ok(Some(Command::RecoverTable(a))) => ops_cmd::cmd_recover_table(&a),
        Ok(Some(Command::Dlq(c))) => dlq_cmd::cmd_dlq(&c),
        Ok(Some(Command::Reconcile(a))) => reconcile_cmd::cmd_reconcile(&a),
        Ok(Some(Command::Compact(a))) => compact_cmd::cmd_compact(&a),
        Ok(Some(Command::ShadowDiff(a))) => shadow_cmd::cmd_shadow_diff(&a),
        Ok(Some(cmd)) => match dispatch(cmd) {
            Ok(()) => ExitCode::SUCCESS,
            Err(msg) => {
                eprintln!("error: {msg}");
                ExitCode::FAILURE
            }
        },
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::from(2)
        }
    }
}

fn dispatch(cmd: Command) -> Result<(), String> {
    match cmd {
        Command::Version => {
            println!("deltaring v{} — single-job runner, ops & reconcile toolchain", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Command::CompileJob(args) => job_cmd::cmd_compile_job(&args),
        Command::Compile(args) => cmd_compile(args),
        Command::Inspect(args) => cmd_inspect(args),
        Command::Eject(args) => cmd_eject(args),
        Command::ValidateWasm(args) => cmd_validate_wasm(args),
        _ => unreachable!(),
    }
}

fn compile_from_sql(
    raw_sql: &str,
    schemas: &[std::path::PathBuf],
    inline_tables: &[String],
    pipeline_id: u32,
    name: &str,
    schema_version: u32,
) -> Result<PipelineTopology, String> {
    let sql = resolve_sql_text(raw_sql)?;
    let tables = load_table_schemas(schemas, inline_tables)?;
    let mut compiler = SqlCompiler::new();
    for (table_name, schema) in tables {
        compiler.register_table(table_name, schema);
    }
    compiler
        .compile_sql(pipeline_id, name, schema_version, &sql)
        .map_err(|e| e.to_string())
}

fn compile_from_spec(path: &Path) -> Result<PipelineTopology, String> {
    let raw = fs::read_to_string(path)
        .map_err(|e| format!("failed to read spec '{}': {e}", path.display()))?;
    compile_json_spec(&raw).map_err(|e| e.to_string())
}

fn read_plan_pb(path: &Path) -> Result<PipelineTopology, String> {
    let bytes = fs::read(path)
        .map_err(|e| format!("failed to read plan '{}': {e}", path.display()))?;
    decode_topology(&bytes).map_err(|e| e.to_string())
}

fn write_output_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create output directory '{}': {e}", parent.display()))?;
        }
    }
    fs::write(path, bytes).map_err(|e| format!("failed to write '{}': {e}", path.display()))
}

fn apply_metadata_overrides(
    topology: &mut PipelineTopology,
    pipeline_id: Option<u32>,
    name: Option<&str>,
    schema_version: Option<u32>,
) {
    if let Some(id) = pipeline_id {
        topology.pipeline_id = id;
    }
    if let Some(n) = name {
        topology.name = n.to_string();
    }
    if let Some(v) = schema_version {
        topology.schema_version = v;
    }
}

fn wasm_assembler() -> Result<PipelineAssembler, String> {
    PipelineAssembler::with_builtins_and_wasm().map_err(|e| format!("wasm assembler init failed: {e}"))
}

fn cmd_compile(args: CompileArgs) -> Result<(), String> {
    let topology = match args.input {
        PipelineInput::Sql(ref raw_sql) => compile_from_sql(
            raw_sql,
            &args.schemas,
            &args.inline_tables,
            args.pipeline_id.unwrap_or(1),
            args.name.as_deref().unwrap_or("deltaring_pipeline"),
            args.schema_version.unwrap_or(1),
        )?,
        PipelineInput::Spec(ref path) => {
            let mut topo = compile_from_spec(path)?;
            apply_metadata_overrides(
                &mut topo,
                args.pipeline_id,
                args.name.as_deref(),
                args.schema_version,
            );
            topo
        }
    };

    let assembled = wasm_assembler()?
        .assemble(&topology)
        .map_err(|e| format!("topology validation failed: {e}"))?;

    let wire = encode_topology(&topology);
    write_output_bytes(&args.output, &wire)?;
    println!(
        "compiled pipeline '{}' (id={}, nodes={}, bytes={}) -> {}",
        assembled.name,
        assembled.pipeline_id,
        assembled.ordered_node_ids.len(),
        wire.len(),
        args.output.display()
    );
    Ok(())
}

#[derive(Serialize)]
struct InspectReport {
    pipeline_id: u32,
    name: String,
    schema_version: u32,
    valid: bool,
    ordered_node_ids: Vec<u32>,
    nodes: Vec<InspectNodeReport>,
    edges: Vec<InspectEdgeReport>,
}

#[derive(Serialize)]
struct InspectNodeReport {
    node_id: u32,
    operator_kind: String,
    contract_name: String,
    read_columns: Vec<String>,
    write_columns: Vec<String>,
    is_associative: bool,
    is_deterministic: bool,
}

#[derive(Serialize)]
struct InspectEdgeReport {
    from_node_id: u32,
    to_node_id: u32,
    partition: String,
}

fn cmd_inspect(args: InspectArgs) -> Result<(), String> {
    let raw_bytes = fs::read(&args.plan)
        .map_err(|e| format!("failed to read plan '{}': {e}", args.plan.display()))?;
    if is_compiled_job_bytes(&raw_bytes) {
        return job_cmd::cmd_inspect_compiled_job(&raw_bytes, &args);
    }
    let topology = decode_topology(&raw_bytes).map_err(|e| e.to_string())?;
    let assembled = wasm_assembler()?
        .assemble(&topology)
        .map_err(|e| format!("topology validation failed: {e}"))?;

    let node_map: BTreeMap<u32, _> = topology.nodes.iter().map(|n| (n.node_id, n)).collect();
    let mut nodes = Vec::with_capacity(assembled.ordered_node_ids.len());
    for (idx, &node_id) in assembled.ordered_node_ids.iter().enumerate() {
        let node = node_map[&node_id];
        let rt_contract = &assembled.contracts[idx];
        let (read_columns, write_columns) = assembled.resolved_columns[idx].clone();
        nodes.push(InspectNodeReport {
            node_id,
            operator_kind: node.operator_kind.clone(),
            contract_name: rt_contract.name.to_string(),
            read_columns,
            write_columns,
            is_associative: rt_contract.is_associative,
            is_deterministic: rt_contract.is_deterministic,
        });
    }

    let edges = topology
        .edges
        .iter()
        .map(|e| {
            let partition = PartitionStrategy::try_from(e.partition)
                .map(|p| format!("{p:?}"))
                .unwrap_or_else(|_| format!("Unknown({})", e.partition));
            InspectEdgeReport {
                from_node_id: e.from_node_id,
                to_node_id: e.to_node_id,
                partition,
            }
        })
        .collect::<Vec<_>>();

    let report = InspectReport {
        pipeline_id: assembled.pipeline_id,
        name: assembled.name,
        schema_version: assembled.schema_version,
        valid: true,
        ordered_node_ids: assembled.ordered_node_ids,
        nodes,
        edges,
    };

    if args.json {
        let rendered = serde_json::to_string_pretty(&report)
            .map_err(|e| format!("failed to serialize inspect report: {e}"))?;
        println!("{rendered}");
    } else {
        println!(
            "Pipeline: {} (id={}, schema_version={}, valid={})",
            report.name, report.pipeline_id, report.schema_version, report.valid
        );
        println!("Topological Order: {:?}", report.ordered_node_ids);
        println!("Nodes ({}):", report.nodes.len());
        for node in &report.nodes {
            println!(
                "  - [{}] kind={} contract={} read={:?} write={:?} associative={} deterministic={}",
                node.node_id,
                node.operator_kind,
                node.contract_name,
                node.read_columns,
                node.write_columns,
                node.is_associative,
                node.is_deterministic
            );
        }
        println!("Edges ({}):", report.edges.len());
        for edge in &report.edges {
            println!(
                "  - {} -> {} ({})",
                edge.from_node_id, edge.to_node_id, edge.partition
            );
        }
    }

    Ok(())
}

fn cmd_eject(args: EjectArgs) -> Result<(), String> {
    let topology = match args.source {
        EjectSource::Plan(ref path) => {
            let mut topo = read_plan_pb(path)?;
            apply_metadata_overrides(
                &mut topo,
                args.pipeline_id,
                args.name.as_deref(),
                args.schema_version,
            );
            topo
        }
        EjectSource::Sql(ref raw_sql) => compile_from_sql(
            raw_sql,
            &args.schemas,
            &args.inline_tables,
            args.pipeline_id.unwrap_or(1),
            args.name.as_deref().unwrap_or("deltaring_pipeline"),
            args.schema_version.unwrap_or(1),
        )?,
        EjectSource::Spec(ref path) => {
            let mut topo = compile_from_spec(path)?;
            apply_metadata_overrides(
                &mut topo,
                args.pipeline_id,
                args.name.as_deref(),
                args.schema_version,
            );
            topo
        }
    };

    let rust_src = eject_rust_cartridge(&topology).map_err(|e| e.to_string())?;
    if let Some(ref out_path) = args.output {
        write_output_bytes(out_path, rust_src.as_bytes())?;
        println!(
            "ejected Rust cartridge for '{}' ({} bytes) -> {}",
            topology.name,
            rust_src.len(),
            out_path.display()
        );
    } else {
        print!("{rust_src}");
    }
    Ok(())
}

#[derive(Serialize)]
struct ValidateWasmReport {
    file: String,
    valid: bool,
    abi_version: i32,
    exports: Vec<String>,
    initial_memory_bytes: usize,
    compile_us: u128,
    instantiate_us: u128,
}

fn cmd_validate_wasm(args: ValidateWasmArgs) -> Result<(), String> {
    let bytes = fs::read(&args.file)
        .map_err(|e| format!("failed to read wasm file '{}': {e}", args.file.display()))?;
    let engine = WasmRuntimeEngine::new().map_err(|e| e.to_string())?;
    let max_memory_bytes = (args.max_memory_mb as usize)
        .checked_mul(1024 * 1024)
        .ok_or_else(|| "max-memory-mb overflow".to_string())?;

    let t0 = Instant::now();
    let plugin = engine.prepare_module(&bytes).map_err(|e| e.to_string())?;
    let compile_us = t0.elapsed().as_micros();

    let t1 = Instant::now();
    let summary = engine
        .validate_plugin(&plugin, max_memory_bytes, DEFAULT_BASE_FUEL)
        .map_err(|e| e.to_string())?;
    let instantiate_us = t1.elapsed().as_micros();

    let report = ValidateWasmReport {
        file: args.file.display().to_string(),
        valid: true,
        abi_version: summary.abi_version,
        exports: summary.export_names,
        initial_memory_bytes: summary.initial_memory_bytes,
        compile_us,
        instantiate_us,
    };

    if args.json {
        let rendered = serde_json::to_string_pretty(&report)
            .map_err(|e| format!("failed to serialize validate-wasm report: {e}"))?;
        println!("{rendered}");
    } else {
        println!(
            "Wasm module OK: {} (abi=v{}, memory={}B, compile={}us, instantiate={}us, exports={:?})",
            report.file,
            report.abi_version,
            report.initial_memory_bytes,
            report.compile_us,
            report.instantiate_us,
            report.exports
        );
    }
    Ok(())
}
