//! Single-Job `deltaring run` & `deltaring compile <job.yaml> -o <job.pb>` subcommand handlers.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{
    parse_job_yaml_expanded, parse_job_yaml_unexpanded, redact_secrets, CalloutTransformConfig,
    NamespaceFilter, TableId,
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
            let mut compile_tables: Vec<CompileTable> =
                load_table_schemas(&args.schemas, &args.inline_tables)?
                    .into_iter()
                    .map(|(name, schema)| CompileTable {
                        id: None,
                        name,
                        schema,
                        pk_columns: Vec::new(),
                    })
                    .collect();
            if compile_tables.is_empty() && args.discover_schemas {
                let expanded = parse_job_yaml_expanded(&raw_yaml)
                    .map_err(|e| format!("discover-schemas requires valid env vars: {e}"))?;
                let secrets = expanded.secret_values();
                let scrub = |ctx: &str, e: deltaring_connector::ConnectorError| {
                    redact_secrets(&format!("{ctx}: {e}"), &secrets)
                };
                let mut src = open_batch_source(&expanded.source, expanded.resolved_pipeline_id())
                    .map_err(|e| scrub("discover-schemas open source failed", e))?;
                let ns_filter = NamespaceFilter {
                    catalog: None,
                    namespaces: expanded.tables.namespaces.clone(),
                };
                let mut all_tables = src
                    .list_tables(&ns_filter)
                    .map_err(|e| scrub("discover-schemas list_tables failed", e))?;
                all_tables.sort();
                all_tables.dedup();
                for tid in all_tables {
                    if expanded.tables.matches(&tid) {
                        let spec = src
                            .table_spec(&tid)
                            .map_err(|e| scrub(&format!("discover-schemas table_spec({tid}) failed"), e))?;
                        compile_tables.push(CompileTable {
                            name: tid.name.clone(),
                            id: Some(tid),
                            schema: Arc::clone(&spec.schema),
                            pk_columns: spec.pk_columns,
                        });
                    }
                }
            }
            if compile_tables.is_empty() {
                return Err(
                    "`compile <job.yaml>` with `transform.sql` requires `--schema <FILE.json>`, `--table <name>:<col:type,...>`, or `--discover-schemas`"
                        .into(),
                );
            }
            let mut compiler = SqlCompiler::new();
            register_tables_for_compile(&mut compiler, tx, &compile_tables)?;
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

struct CompileTable {
    id: Option<TableId>,
    name: String,
    schema: SchemaRef,
    pk_columns: Vec<String>,
}

impl CompileTable {
    fn bare_name(&self) -> &str {
        self.id
            .as_ref()
            .map_or_else(|| self.name.rsplit('.').next().unwrap_or(&self.name), |id| id.name.as_str())
    }
}

fn append_callout_output_field(in_schema: &SchemaRef, cfg: &CalloutTransformConfig) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = in_schema.fields().iter().cloned().collect();
    let new_f = Arc::new(Field::new(
        cfg.output_column.clone(),
        cfg.output_type.to_arrow_data_type(),
        true,
    ));
    if let Some(pos) = fields.iter().position(|f| f.name() == &cfg.output_column) {
        fields[pos] = new_f;
    } else {
        fields.push(new_f);
    }
    Arc::new(Schema::new_with_metadata(fields, in_schema.metadata().clone()))
}

fn register_tables_for_compile(
    compiler: &mut SqlCompiler,
    tx: &deltaring_connector::TransformSpec,
    compile_tables: &[CompileTable],
) -> Result<(), String> {
    if let Some(ref jr) = tx.join_route {
        if jr.tables.len() != 2 {
            return Err(format!("join_route requires exactly 2 tables, got {}", jr.tables.len()));
        }
        let left = find_compile_table(compile_tables, &jr.tables[0]).ok_or_else(|| {
            format!("join_route left table '{}' not found in compile schemas", jr.tables[0])
        })?;
        let right = find_compile_table(compile_tables, &jr.tables[1]).ok_or_else(|| {
            format!("join_route right table '{}' not found in compile schemas", jr.tables[1])
        })?;
        compiler.register_table_with_pk(
            left.bare_name(),
            1,
            Arc::clone(&left.schema),
            left.pk_columns.clone(),
        );
        compiler.register_table_with_pk(
            right.bare_name(),
            2,
            Arc::clone(&right.schema),
            right.pk_columns.clone(),
        );
    } else {
        let primary_idx = match tx.table.as_deref() {
            Some(target) => find_compile_table_index(compile_tables, target)
                .or_else(|| (compile_tables.len() == 1).then_some(0)),
            None => (compile_tables.len() == 1).then_some(0),
        };
        let eff_schema = |idx: usize, tbl: &CompileTable| -> SchemaRef {
            let apply_callout = tx.table.is_none() || primary_idx == Some(idx);
            match tx.callout.as_ref().filter(|_| apply_callout) {
                Some(co) => append_callout_output_field(&tbl.schema, co),
                None => Arc::clone(&tbl.schema),
            }
        };
        for (idx, tbl) in compile_tables.iter().enumerate() {
            compiler.register_table_with_pk(
                tbl.bare_name(),
                (idx as u32) + 1,
                eff_schema(idx, tbl),
                tbl.pk_columns.clone(),
            );
        }
        if let Some(pidx) = primary_idx {
            if !compile_tables.iter().any(|t| t.bare_name().eq_ignore_ascii_case("input")) {
                let primary = &compile_tables[pidx];
                compiler.register_table_with_pk(
                    "input",
                    (pidx as u32) + 1,
                    eff_schema(pidx, primary),
                    primary.pk_columns.clone(),
                );
            }
        }
    }
    Ok(())
}

fn find_compile_table_index(tables: &[CompileTable], target: &str) -> Option<usize> {
    if let Some(exact) = tables.iter().position(|t| {
        t.id.as_ref().is_some_and(|id| {
            id.qualified_name() == target || format!("{}.{}", id.namespace, id.name) == target
        }) || t.name == target
    }) {
        return Some(exact);
    }
    let target_bare = target.rsplit('.').next().unwrap_or(target);
    tables.iter().position(|t| {
        t.id.as_ref().is_some_and(|id| id.name == target || id.name == target_bare)
            || t.bare_name() == target_bare
    })
}

fn find_compile_table<'a>(tables: &'a [CompileTable], target: &str) -> Option<&'a CompileTable> {
    find_compile_table_index(tables, target).map(|i| &tables[i])
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{JoinRouteConfig, TransformSpec};

    #[test]
    fn r11_p1_6_join_route_compile_assigns_route_order_table_ids_and_preserves_pks() {
        let alpha_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let cust_schema = Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Int64, false),
            Field::new("cust_pk", DataType::Int64, false),
            Field::new("cname", DataType::Utf8View, true),
        ]));
        let orders_schema = Arc::new(Schema::new(vec![
            Field::new("order_pk", DataType::Int64, false),
            Field::new("cust_id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let discovered = vec![
            CompileTable {
                id: Some(TableId::new("public", "alpha_unused")),
                name: "alpha_unused".into(),
                schema: alpha_schema,
                pk_columns: vec!["x".into()],
            },
            CompileTable {
                id: Some(TableId::new("public", "customers")),
                name: "customers".into(),
                schema: cust_schema,
                pk_columns: vec!["cust_pk".into()],
            },
            CompileTable {
                id: Some(TableId::new("public", "orders")),
                name: "orders".into(),
                schema: orders_schema,
                pk_columns: vec!["order_pk".into()],
            },
        ];
        // jr.tables[0] = orders (> customers alphabetically!) -> MUST get table_id 1;
        // jr.tables[1] = customers -> MUST get table_id 2!
        let tx = TransformSpec {
            sql: Some(
                "SELECT o.order_pk, o.amount, c.cname FROM orders o JOIN customers c ON o.cust_id = c.cust_id"
                    .into(),
            ),
            join_route: Some(JoinRouteConfig {
                tables: vec!["public.orders".into(), "public.customers".into()],
                target_table: "public.joined_out".into(),
            }),
            ..Default::default()
        };
        let mut compiler = SqlCompiler::new();
        register_tables_for_compile(&mut compiler, &tx, &discovered).unwrap();
        assert_eq!(compiler.resolved_table_id("orders"), 1);
        assert_eq!(compiler.resolved_table_id("customers"), 2);

        let topo = compiler
            .compile_sql(77, "join_test", 1, tx.sql.as_deref().unwrap())
            .expect("compile join sql");
        let join_node = topo
            .nodes
            .iter()
            .find(|n| n.operator_kind == "stream_join")
            .expect("stream_join node present");
        let cfg: deltaring_plan::StreamJoinConfig =
            serde_json::from_slice(&join_node.config_payload).unwrap();
        assert_eq!(cfg.right_table_id, Some(2), "customers (tables[1]) MUST be right_table_id=2");
        assert_eq!(cfg.left_pk_columns, vec!["order_pk"], "orders custom PK MUST be preserved");
        assert_eq!(cfg.right_pk_columns, vec!["cust_pk"], "customers custom PK MUST be preserved");

        // Also verify reverse SQL join order (`FROM customers JOIN orders`) maps right_table_id=1 (orders)!
        let rev_topo = compiler
            .compile_sql(
                77,
                "join_test_rev",
                1,
                "SELECT c.cust_pk, c.cname, o.amount FROM customers c JOIN orders o ON c.cust_id = o.cust_id",
            )
            .expect("compile reverse join sql");
        let rev_node = rev_topo
            .nodes
            .iter()
            .find(|n| n.operator_kind == "stream_join")
            .expect("stream_join node present");
        let rev_cfg: deltaring_plan::StreamJoinConfig =
            serde_json::from_slice(&rev_node.config_payload).unwrap();
        assert_eq!(rev_cfg.right_table_id, Some(1), "orders (tables[0]) MUST be right_table_id=1 when on SQL right");
        assert_eq!(rev_cfg.left_pk_columns, vec!["cust_pk"]);
        assert_eq!(rev_cfg.right_pk_columns, vec!["order_pk"]);
    }

    #[test]
    fn r12_p1_5_compile_appends_callout_col_registers_multi_table_input_and_redacts_discover_errors() {
        use deltaring_connector::CalloutTransformConfig;
        use deltaring_state::ScopedTempDir;

        // 1) transform.callout + transform.sql referencing callout.output_column + multi-table transform.table + FROM input
        let orders_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("symbol", DataType::Utf8View, false),
        ]));
        let users_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let discovered = vec![
            CompileTable {
                id: Some(TableId::new("public", "users")),
                name: "users".into(),
                schema: users_schema,
                pk_columns: vec!["id".into()],
            },
            CompileTable {
                id: Some(TableId::new("public", "orders")),
                name: "orders".into(),
                schema: orders_schema,
                pk_columns: vec!["id".into()],
            },
        ];
        let callout: CalloutTransformConfig = serde_json::from_value(serde_json::json!({
            "url": "http://127.0.0.1:18080/score",
            "input_columns": ["symbol"],
            "output_column": "risk_score",
            "output_type": "float64",
        }))
        .unwrap();
        let tx = TransformSpec {
            table: Some("public.orders".into()),
            callout: Some(callout),
            sql: Some("SELECT id, symbol, risk_score FROM input WHERE risk_score > 0.5".into()),
            ..Default::default()
        };
        let mut compiler = SqlCompiler::new();
        register_tables_for_compile(&mut compiler, &tx, &discovered).unwrap();
        let topo = compiler
            .compile_sql(1215, "callout_input_compile", 1, tx.sql.as_deref().unwrap())
            .expect("multi-table transform.table + callout + FROM input MUST compile cleanly");
        assert!(!topo.nodes.is_empty());

        // 2) --discover-schemas error MUST redact secret password/token via redact_secrets
        let dir = ScopedTempDir::new("r12_p1_5_discover_redact");
        let ephem_pw = ["ephem", "discover", "pw", "99887766"].join("_");
        let yaml_path = dir.path().join("job.yaml");
        let out_pb = dir.path().join("job.pb");
        let yaml = format!(
            "version: 1\nname: discover_redact_test\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: postgres\n  host: \"{ephem_pw}.invalid\"\n  port: 5432\n  database: db\n  user: u\n  password: \"{ephem_pw}\"\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  sql: \"SELECT id FROM input\"\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        fs::write(&yaml_path, yaml).unwrap();
        let err = cmd_compile_job(&CompileJobArgs {
            job_yaml: yaml_path,
            output: out_pb,
            schemas: Vec::new(),
            inline_tables: Vec::new(),
            discover_schemas: true,
            embed_wasm: false,
        })
        .unwrap_err();
        assert!(
            !err.contains(&ephem_pw),
            "--discover-schemas error MUST redact expanded secrets, got: {err}"
        );
        assert!(
            err.contains("***"),
            "expected redacted placeholder '***' in scrubbed error, got: {err}"
        );
    }
}
