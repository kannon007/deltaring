//! Single-Job `deltaring run` & `deltaring compile <job.yaml> -o <job.pb>` subcommand handlers.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use deltaring_connector::{
    parse_job_yaml_expanded, parse_job_yaml_unexpanded, NamespaceFilter,
};
use deltaring_connectors::factory::open_batch_source;
use deltaring_plan::{
    decode_compiled_job, encode_compiled_job, CompiledJob, PipelineAssembler, SqlCompiler,
};
use deltaring_wasm::{WasmRuntimeEngine, DEFAULT_BASE_FUEL};
use serde::Serialize;

use crate::cli::{load_table_schemas, CompileJobArgs, InspectArgs};

pub fn cmd_run_job(path: &Path) -> ExitCode {
    match deltaringd::execute_job_file(path) {
        Ok(summary) => {
            if let Ok(line) = serde_json::to_string(&summary) {
                println!("{line}");
            }
            ExitCode::from(summary.exit_code)
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(err.exit_code)
        }
    }
}

pub fn cmd_compile_job(args: &CompileJobArgs) -> Result<(), String> {
    let raw_yaml = fs::read_to_string(&args.job_yaml)
        .map_err(|e| format!("failed to read job YAML '{}': {e}", args.job_yaml.display()))?;
    let (preview_spec, unexpanded_json) = parse_job_yaml_unexpanded(&raw_yaml)
        .map_err(|e| format!("invalid job YAML '{}': {e}", args.job_yaml.display()))?;

    let mut topology = None;
    if let Some(ref tx) = preview_spec.transform {
        if let Some(ref sql) = tx.sql {
            let mut tables = load_table_schemas(&args.schemas, &args.inline_tables)?;
            if tables.is_empty() && args.discover_schemas {
                let expanded = parse_job_yaml_expanded(&raw_yaml)
                    .map_err(|e| format!("discover-schemas requires valid env vars: {e}"))?;
                let mut src = open_batch_source(&expanded.source, expanded.resolved_pipeline_id())
                    .map_err(|e| format!("discover-schemas open source failed: {e}"))?;
                let ns_filter = NamespaceFilter {
                    catalog: None,
                    namespaces: expanded.tables.namespaces.clone(),
                };
                let all_tables = src
                    .list_tables(&ns_filter)
                    .map_err(|e| format!("discover-schemas list_tables failed: {e}"))?;
                for tid in all_tables {
                    if expanded.tables.matches(&tid) {
                        let spec = src
                            .table_spec(&tid)
                            .map_err(|e| format!("discover-schemas table_spec({tid}) failed: {e}"))?;
                        tables.insert(tid.name.clone(), Arc::clone(&spec.schema));
                    }
                }
            }
            if tables.is_empty() {
                return Err(
                    "`compile <job.yaml>` with `transform.sql` requires `--schema <FILE.json>`, `--table <name>:<col:type,...>`, or `--discover-schemas`"
                        .into(),
                );
            }
            let mut compiler = SqlCompiler::new();
            for (name, schema) in &tables {
                compiler.register_table(name, Arc::clone(schema));
            }
            if tables.len() == 1 && !tables.contains_key("input") {
                let (_, only_schema) = tables.iter().next().expect("1 table");
                compiler.register_table("input", Arc::clone(only_schema));
            }
            let topo = compiler
                .compile_sql(preview_spec.resolved_pipeline_id(), &preview_spec.name, 1, sql)
                .map_err(|e| format!("compile transform.sql failed: {e}"))?;
            let _ = PipelineAssembler::with_builtins_and_wasm()
                .map_err(|e| format!("assembler init: {e}"))?
                .assemble(&topo)
                .map_err(|e| format!("topology validation failed: {e}"))?;
            topology = Some(topo);
        }
    }

    let mut wasm_module = None;
    if args.embed_wasm {
        if let Some(wcfg) = preview_spec.transform.as_ref().and_then(|t| t.wasm.as_ref()) {
            let bytes = fs::read(&wcfg.path)
                .map_err(|e| format!("failed to read wasm '{}': {e}", wcfg.path.display()))?;
            let engine = WasmRuntimeEngine::new().map_err(|e| e.to_string())?;
            let plugin = engine.prepare_module(&bytes).map_err(|e| e.to_string())?;
            let max_mem = (wcfg.max_memory_mb as usize).saturating_mul(1024 * 1024);
            engine
                .validate_plugin(&plugin, max_mem, DEFAULT_BASE_FUEL)
                .map_err(|e| format!("embedded wasm validation failed: {e}"))?;
            wasm_module = Some(bytes);
        }
    }

    let topo_nodes = topology.as_ref().map_or(0, |t| t.nodes.len());
    let wasm_len = wasm_module.as_ref().map_or(0, Vec::len);
    let bundle = CompiledJob {
        format_version: 1,
        job_spec_json: unexpanded_json,
        topology,
        wasm_module,
    };
    let wire = encode_compiled_job(&bundle);
    write_out(&args.output, &wire)?;
    println!(
        "compiled job '{}' (format=DRJ1, topology_nodes={}, wasm_bytes={}, total_bytes={}) -> {}",
        preview_spec.name,
        topo_nodes,
        wasm_len,
        wire.len(),
        args.output.display()
    );
    Ok(())
}

#[derive(Serialize)]
struct CompiledJobInspectReport {
    format: &'static str,
    format_version: u32,
    job_name: String,
    has_topology: bool,
    topology_nodes: usize,
    embedded_wasm_bytes: usize,
}

pub fn cmd_inspect_compiled_job(bytes: &[u8], args: &InspectArgs) -> Result<(), String> {
    let bundle = decode_compiled_job(bytes).map_err(|e| e.to_string())?;
    let val: serde_json::Value =
        serde_json::from_slice(&bundle.job_spec_json).map_err(|e| format!("invalid job_spec_json: {e}"))?;
    let job_name = val.get("name").and_then(|v| v.as_str()).unwrap_or("<unnamed>").to_string();
    let topology_nodes = bundle.topology.as_ref().map_or(0, |t| t.nodes.len());
    let rep = CompiledJobInspectReport {
        format: "DRJ1",
        format_version: bundle.format_version,
        job_name,
        has_topology: bundle.topology.is_some(),
        topology_nodes,
        embedded_wasm_bytes: bundle.wasm_module.as_ref().map_or(0, Vec::len),
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&rep).map_err(|e| e.to_string())?);
    } else {
        println!(
            "CompiledJob [DRJ1 v{}]: name='{}', has_topology={} (nodes={}), embedded_wasm={}B",
            rep.format_version, rep.job_name, rep.has_topology, rep.topology_nodes, rep.embedded_wasm_bytes
        );
    }
    Ok(())
}

fn write_out(path: &PathBuf, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create output directory '{}': {e}", parent.display()))?;
        }
    }
    fs::write(path, bytes).map_err(|e| format!("failed to write '{}': {e}", path.display()))
}
