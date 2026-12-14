//! Zero-dependency deterministic CLI argument parser & table schema loader for `deltaring-cli`.

use std::path::PathBuf;

pub use crate::cli_ops::{
    DiffArgs, DlqCommand, DoctorArgs, DryRunArgs, ReconcileArgs, RecoverTableArgs, StatusArgs,
};
pub use crate::compact_cmd::CompactArgs;
pub use crate::schema_loader::{load_table_schemas, resolve_sql_text};
pub use crate::shadow_cmd::ShadowDiffArgs;

pub const USAGE: &str = "\
deltaring — DeltaRing single-job runner, ops, reconciliation & topology toolchain

USAGE:
  deltaring run <JOB.yaml|JOB.pb>
  deltaring dry-run <JOB.yaml|JOB.pb> [--limit <N>] [--table <name>] [--inspect-sink] [--json]
  deltaring diff <OLD.yaml> <NEW.yaml> [--json]
  deltaring status <JOB.yaml|CKPT_DIR> [--json]
  deltaring doctor <JOB.yaml|JOB.pb> [--json]
  deltaring recover-table <JOB.yaml|JOB.pb> --table <ns.name> [--online] [--force] [--json]
  deltaring dlq list <JOB.yaml|DLQ_DIR> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--limit <N>] [--json]
  deltaring dlq export <JOB.yaml|DLQ_DIR> --format jsonl|csv|parquet -o <OUT> [--table <t>] [--from-epoch <N>] [--to-epoch <M>]
  deltaring dlq replay --job <JOB.yaml|JOB.pb> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--input <FIXED.jsonl>] [--force] [--json]
  deltaring reconcile <JOB.yaml|JOB.pb> [--table <t>] [--mode auto|checkpoint|live] [--buckets <N>] [--checksum-col <c>]... [--format json|csv] [--out <PATH>] [--repair]
  deltaring compact <JOB.yaml|JOB.pb> [--table <ns.name>] [--target-file-mb <N>] [--sort-by <c1,c2>] [--keep-snapshots <N>] [--gc-orphans] [--dry-run] [--json]
  deltaring shadow-diff --baseline <OLD.yaml> --candidate <NEW.yaml> [--snapshot-dir <DIR>] [--sample-source <PATH>] [--callout-cache <L0.bin>] [--format text|json] [--out <PATH>] [--fail-on-diff] [--allow-live-snapshot-copy]
  deltaring compile <JOB.yaml> -o <JOB.pb> [--schema <FILE.json> | --table <name>:<col:type,...>]... [--discover-schemas] [--embed-wasm]
  deltaring compile (--sql <SQL_OR_PATH> (--schema <FILE.json> | --table <name>:<col:type,...>)... | --spec <SPEC.json>) -o <OUT.pb> [--pipeline-id <u32>] [--name <STR>] [--schema-version <u32>]
  deltaring inspect <PLAN.pb|JOB.pb> [--json]
  deltaring eject (--plan <PLAN.pb> | --sql <SQL_OR_PATH> (--schema <FILE.json> | --table <name>:<col:type,...>)... | --spec <SPEC.json>) [-o <OUT.rs>] [--pipeline-id <u32>] [--name <STR>] [--schema-version <u32>]
  deltaring validate-wasm <FILE.wasm|.wat> [--max-memory-mb <u32>] [--json]
  deltaring --help | --version";

#[derive(Debug)]
pub enum Command {
    Run(PathBuf),
    DryRun(DryRunArgs),
    Diff(DiffArgs),
    Status(StatusArgs),
    Doctor(DoctorArgs),
    RecoverTable(RecoverTableArgs),
    Dlq(DlqCommand),
    Reconcile(ReconcileArgs),
    Compact(CompactArgs),
    ShadowDiff(ShadowDiffArgs),
    CompileJob(CompileJobArgs),
    Compile(CompileArgs),
    Inspect(InspectArgs),
    Eject(EjectArgs),
    ValidateWasm(ValidateWasmArgs),
    Help,
    Version,
}

#[derive(Debug)]
pub struct CompileJobArgs {
    pub job_yaml: PathBuf,
    pub output: PathBuf,
    pub schemas: Vec<PathBuf>,
    pub inline_tables: Vec<String>,
    pub discover_schemas: bool,
    pub embed_wasm: bool,
}

#[derive(Debug)]
pub enum PipelineInput {
    Sql(String),
    Spec(PathBuf),
}

#[derive(Debug)]
pub enum EjectSource {
    Plan(PathBuf),
    Sql(String),
    Spec(PathBuf),
}

#[derive(Debug)]
pub struct CompileArgs {
    pub input: PipelineInput,
    pub schemas: Vec<PathBuf>,
    pub inline_tables: Vec<String>,
    pub output: PathBuf,
    pub pipeline_id: Option<u32>,
    pub name: Option<String>,
    pub schema_version: Option<u32>,
}

#[derive(Debug)]
pub struct InspectArgs {
    pub plan: PathBuf,
    pub json: bool,
}

#[derive(Debug)]
pub struct ValidateWasmArgs {
    pub file: PathBuf,
    pub max_memory_mb: u32,
    pub json: bool,
}

#[derive(Debug)]
pub struct EjectArgs {
    pub source: EjectSource,
    pub schemas: Vec<PathBuf>,
    pub inline_tables: Vec<String>,
    pub output: Option<PathBuf>,
    pub pipeline_id: Option<u32>,
    pub name: Option<String>,
    pub schema_version: Option<u32>,
}

pub fn parse_args<I>(args: I) -> Result<Command, String>
where
    I: IntoIterator<Item = String>,
{
    let mut iter = args.into_iter();
    let Some(subcmd) = iter.next() else {
        return Ok(Command::Help);
    };

    match subcmd.as_str() {
        "-h" | "--help" | "help" => Ok(Command::Help),
        "-V" | "--version" | "version" => Ok(Command::Version),
        "run" => parse_run(iter),
        "dry-run" => crate::cli_ops::parse_dry_run(iter),
        "diff" => crate::cli_ops::parse_diff(iter),
        "status" => crate::cli_ops::parse_status(iter),
        "doctor" => crate::cli_ops::parse_doctor(iter),
        "recover-table" => crate::cli_ops::parse_recover_table(iter),
        "dlq" => crate::cli_ops::parse_dlq(iter),
        "reconcile" => crate::cli_ops::parse_reconcile(iter),
        "compact" => crate::compact_cmd::parse_compact(iter),
        "shadow-diff" => crate::shadow_cmd::parse_shadow_diff(iter),
        "compile" => parse_compile(iter),
        "inspect" => parse_inspect(iter),
        "eject" => parse_eject(iter),
        "validate-wasm" => parse_validate_wasm(iter),
        other => Err(format!("unknown subcommand '{other}'\n\n{USAGE}")),
    }
}

fn parse_run(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let Some(first) = iter.next() else {
        return Err("`run` requires `<JOB.yaml|JOB.pb>`".into());
    };
    if first == "-h" || first == "--help" {
        return Ok(Command::Help);
    }
    if first.starts_with('-') {
        return Err(format!("unexpected flag for `run`: '{first}'"));
    }
    if let Some(extra) = iter.next() {
        return Err(format!("unexpected extra argument for `run`: '{extra}'"));
    }
    Ok(Command::Run(PathBuf::from(first)))
}

pub(crate) fn next_val(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    iter.next().ok_or_else(|| format!("missing value for {flag}"))
}

pub(crate) fn next_flag_val(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    let val = next_val(iter, flag)?;
    if val.is_empty() || val.starts_with('-') {
        return Err(format!("missing or invalid value for {flag}: '{val}'"));
    }
    Ok(val)
}

fn next_name_val(iter: &mut impl Iterator<Item = String>) -> Result<String, String> {
    let val = next_flag_val(iter, "--name")?;
    if val.trim().is_empty() {
        return Err("`--name` cannot be empty or whitespace-only".to_string());
    }
    Ok(val)
}

pub(crate) fn parse_u32_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<u32, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<u32>().map_err(|_| format!("invalid u32 for {flag}: '{raw}'"))
}

fn parse_compile(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut sql, mut spec, mut job_yaml, mut output) = (None, None, None, None);
    let (mut schemas, mut inline_tables) = (Vec::new(), Vec::new());
    let (mut pipeline_id, mut name, mut schema_version) = (None, None, None);
    let (mut discover_schemas, mut embed_wasm) = (false, false);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--sql" => sql = Some(next_val(&mut iter, "--sql")?),
            "--spec" => spec = Some(PathBuf::from(next_flag_val(&mut iter, "--spec")?)),
            "--schema" => schemas.push(PathBuf::from(next_flag_val(&mut iter, "--schema")?)),
            "--table" => inline_tables.push(next_flag_val(&mut iter, "--table")?),
            "-o" | "--output" => output = Some(PathBuf::from(next_flag_val(&mut iter, "-o")?)),
            "--pipeline-id" => pipeline_id = Some(parse_u32_flag(&mut iter, "--pipeline-id")?),
            "--name" => name = Some(next_name_val(&mut iter)?),
            "--schema-version" => schema_version = Some(parse_u32_flag(&mut iter, "--schema-version")?),
            "--discover-schemas" => discover_schemas = true,
            "--embed-wasm" => embed_wasm = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job_yaml.is_none() => {
                job_yaml = Some(PathBuf::from(other));
            }
            other => return Err(format!("unexpected argument for `compile`: '{other}'")),
        }
    }

    if let Some(job_path) = job_yaml {
        if sql.is_some() || spec.is_some() {
            return Err("`compile <JOB.yaml>` cannot be combined with `--sql` or `--spec`".into());
        }
        let output = output.ok_or_else(|| "`compile <JOB.yaml>` requires `-o <JOB.pb>`".to_string())?;
        return Ok(Command::CompileJob(CompileJobArgs {
            job_yaml: job_path,
            output,
            schemas,
            inline_tables,
            discover_schemas,
            embed_wasm,
        }));
    }

    let input = match (sql, spec) {
        (Some(s), None) => {
            if schemas.is_empty() && inline_tables.is_empty() {
                return Err("`compile --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
            }
            PipelineInput::Sql(s)
        }
        (None, Some(p)) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`compile --spec` cannot be combined with `--schema` or `--table`".into());
            }
            PipelineInput::Spec(p)
        }
        (Some(_), Some(_)) => return Err("`compile` accepts either `--sql` or `--spec`, not both".into()),
        (None, None) => return Err("`compile` requires `<JOB.yaml>`, `--sql <SQL_OR_PATH>`, or `--spec <SPEC.json>`".into()),
    };

    let output = output.ok_or_else(|| "`compile` requires `-o <OUT.pb>`".to_string())?;
    Ok(Command::Compile(CompileArgs { input, schemas, inline_tables, output, pipeline_id, name, schema_version }))
}

fn parse_inspect(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut plan, mut json) = (None, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--json" => json = true,
            "--plan" => plan = Some(PathBuf::from(next_flag_val(&mut iter, "--plan")?)),
            "-h" | "--help" => return Ok(Command::Help),
            other if other.starts_with('-') => return Err(format!("unexpected flag for `inspect`: '{other}'")),
            positional => {
                if plan.is_some() {
                    return Err(format!("unexpected extra argument for `inspect`: '{positional}'"));
                }
                plan = Some(PathBuf::from(positional));
            }
        }
    }
    let plan = plan.ok_or_else(|| "`inspect` requires `<PLAN.pb>`".to_string())?;
    Ok(Command::Inspect(InspectArgs { plan, json }))
}

fn parse_validate_wasm(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut file, mut max_memory_mb, mut json) = (None, 64u32, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--json" => json = true,
            "--max-memory-mb" => max_memory_mb = parse_u32_flag(&mut iter, "--max-memory-mb")?,
            "-h" | "--help" => return Ok(Command::Help),
            other if other.starts_with('-') => return Err(format!("unexpected flag for `validate-wasm`: '{other}'")),
            positional => {
                if file.is_some() {
                    return Err(format!("unexpected extra argument for `validate-wasm`: '{positional}'"));
                }
                file = Some(PathBuf::from(positional));
            }
        }
    }
    if max_memory_mb == 0 {
        return Err("`--max-memory-mb` must be at least 1".to_string());
    }
    let file = file.ok_or_else(|| "`validate-wasm` requires `<FILE.wasm|.wat>`".to_string())?;
    Ok(Command::ValidateWasm(ValidateWasmArgs { file, max_memory_mb, json }))
}

fn parse_eject(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut plan, mut sql, mut spec, mut output) = (None, None, None, None);
    let (mut schemas, mut inline_tables) = (Vec::new(), Vec::new());
    let (mut pipeline_id, mut name, mut schema_version) = (None, None, None);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--plan" => plan = Some(PathBuf::from(next_flag_val(&mut iter, "--plan")?)),
            "--sql" => sql = Some(next_val(&mut iter, "--sql")?),
            "--spec" => spec = Some(PathBuf::from(next_flag_val(&mut iter, "--spec")?)),
            "--schema" => schemas.push(PathBuf::from(next_flag_val(&mut iter, "--schema")?)),
            "--table" => inline_tables.push(next_flag_val(&mut iter, "--table")?),
            "-o" | "--output" => output = Some(PathBuf::from(next_flag_val(&mut iter, "-o")?)),
            "--pipeline-id" => pipeline_id = Some(parse_u32_flag(&mut iter, "--pipeline-id")?),
            "--name" => name = Some(next_name_val(&mut iter)?),
            "--schema-version" => schema_version = Some(parse_u32_flag(&mut iter, "--schema-version")?),
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(format!("unexpected argument for `eject`: '{other}'")),
        }
    }

    let source = match (plan, sql, spec) {
        (Some(p), None, None) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`eject --plan` cannot be combined with `--schema` or `--table`".into());
            }
            EjectSource::Plan(p)
        }
        (None, Some(s), None) => {
            if schemas.is_empty() && inline_tables.is_empty() {
                return Err("`eject --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
            }
            EjectSource::Sql(s)
        }
        (None, None, Some(p)) => {
            if !schemas.is_empty() || !inline_tables.is_empty() {
                return Err("`eject --spec` cannot be combined with `--schema` or `--table`".into());
            }
            EjectSource::Spec(p)
        }
        (None, None, None) => return Err("`eject` requires one of `--plan <PLAN.pb>`, `--sql <SQL_OR_PATH>`, or `--spec <SPEC.json>`".into()),
        _ => return Err("`eject` accepts only one of `--plan`, `--sql`, or `--spec`".into()),
    };

    Ok(Command::Eject(EjectArgs { source, schemas, inline_tables, output, pipeline_id, name, schema_version }))
}
