//! `clap` v4 CLI parser definition & table schema loader re-exports for `deltaring-cli`.

use std::path::PathBuf;

use clap::{Args, CommandFactory, Parser, Subcommand};

pub use crate::cli_ops::{
    DiffArgs, DlqCommand, DlqSubcommand, DoctorArgs, DryRunArgs, ReconcileArgs, RecoverTableArgs,
    StatusArgs,
};
pub use crate::compact_cmd::CompactArgs;
pub use crate::schema_loader::{load_table_schemas, resolve_sql_text};
pub use crate::shadow_cmd::{ShadowDiffArgs, ShadowDiffCli};

#[derive(Parser, Debug)]
#[command(
    name = "deltaring",
    version = concat!(env!("CARGO_PKG_VERSION"), " — single-job runner, ops & reconcile toolchain"),
    about = "DeltaRing single-job runner, ops, reconciliation & topology toolchain",
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: CliSubcommand,
}

#[derive(Subcommand, Debug)]
pub enum CliSubcommand {
    /// Run a single DeltaRing job from YAML or compiled `.pb`.
    Run {
        #[arg(value_name = "JOB")]
        job: PathBuf,
    },
    /// Execute a read-only sample dry-run with zero sink/checkpoint writes.
    DryRun(DryRunArgs),
    /// Diff two job YAML specifications against checkpoint compatibility.
    Diff(DiffArgs),
    /// Show live status and checkpoint summary for a job or checkpoint dir.
    Status(StatusArgs),
    /// Run preflight health checks for a job specification.
    Doctor(DoctorArgs),
    /// Recover a quarantined table offline or signal online recovery.
    RecoverTable(RecoverTableArgs),
    /// List, export, or replay dead-letter queue records.
    Dlq {
        #[command(subcommand)]
        command: DlqSubcommand,
    },
    /// Reconcile source vs sink row counts and bucket checksums.
    Reconcile(ReconcileArgs),
    /// Compact Iceberg small files, expire snapshots, or GC orphans.
    Compact(CompactArgs),
    /// Shadow-diff baseline vs candidate jobs using offline replay.
    ShadowDiff(ShadowDiffCli),
    /// Compile a job YAML, SQL query, or JSON spec into a `.pb` bundle.
    Compile(CompileCli),
    /// Inspect a compiled `PLAN.pb` or `JOB.pb` bundle.
    Inspect(InspectCli),
    /// Eject a Rust cartridge from a compiled plan, SQL query, or JSON spec.
    Eject(EjectCli),
    /// Validate a `.wasm` or `.wat` plugin module against the DeltaRing ABI.
    ValidateWasm(ValidateWasmArgs),
    /// Print version information.
    Version,
}

#[derive(Args, Debug)]
pub struct CompileCli {
    #[arg(value_name = "JOB_YAML")]
    job_yaml: Option<PathBuf>,
    #[arg(long, allow_hyphen_values = true)]
    sql: Option<String>,
    #[arg(long)]
    spec: Option<PathBuf>,
    #[arg(long = "schema")]
    schemas: Vec<PathBuf>,
    #[arg(long = "table")]
    inline_tables: Vec<String>,
    #[arg(short = 'o', long = "output", allow_hyphen_values = true, value_parser = parse_output_path)]
    output: Option<PathBuf>,
    #[arg(long = "pipeline-id")]
    pipeline_id: Option<u32>,
    #[arg(long, value_parser = parse_non_blank_name)]
    name: Option<String>,
    #[arg(long = "schema-version")]
    schema_version: Option<u32>,
    #[arg(long = "discover-schemas")]
    discover_schemas: bool,
    #[arg(long = "embed-wasm")]
    embed_wasm: bool,
}

#[derive(Args, Debug)]
pub struct InspectCli {
    #[arg(value_name = "PLAN", conflicts_with = "plan_flag")]
    plan_pos: Option<PathBuf>,
    #[arg(long = "plan")]
    plan_flag: Option<PathBuf>,
    #[arg(long)]
    json: bool,
}

#[derive(Args, Debug)]
pub struct EjectCli {
    #[arg(long)]
    plan: Option<PathBuf>,
    #[arg(long, allow_hyphen_values = true)]
    sql: Option<String>,
    #[arg(long)]
    spec: Option<PathBuf>,
    #[arg(long = "schema")]
    schemas: Vec<PathBuf>,
    #[arg(long = "table")]
    inline_tables: Vec<String>,
    #[arg(short = 'o', long = "output", allow_hyphen_values = true, value_parser = parse_output_path)]
    output: Option<PathBuf>,
    #[arg(long = "pipeline-id")]
    pipeline_id: Option<u32>,
    #[arg(long, value_parser = parse_non_blank_name)]
    name: Option<String>,
    #[arg(long = "schema-version")]
    schema_version: Option<u32>,
}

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

#[derive(Args, Debug)]
pub struct ValidateWasmArgs {
    #[arg(value_name = "FILE")]
    pub file: PathBuf,
    #[arg(long = "max-memory-mb", default_value_t = 64, value_parser = parse_min1_u32)]
    pub max_memory_mb: u32,
    #[arg(long)]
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

pub(crate) fn parse_min1_usize(raw: &str) -> Result<usize, String> {
    let v = raw.parse::<usize>().map_err(|_| format!("invalid integer '{raw}'"))?;
    if v == 0 {
        return Err("value must be >= 1".to_string());
    }
    Ok(v)
}

fn parse_min1_u32(raw: &str) -> Result<u32, String> {
    let v = raw.parse::<u32>().map_err(|_| format!("invalid u32 '{raw}'"))?;
    if v == 0 {
        return Err("`--max-memory-mb` must be at least 1".to_string());
    }
    Ok(v)
}

fn parse_non_blank_name(raw: &str) -> Result<String, String> {
    if raw.trim().is_empty() {
        return Err("`--name` cannot be empty or whitespace-only".to_string());
    }
    Ok(raw.to_string())
}

fn parse_output_path(raw: &str) -> Result<PathBuf, String> {
    if raw.is_empty() || raw.starts_with('-') {
        return Err(format!("missing or invalid value for -o: '{raw}'"));
    }
    Ok(PathBuf::from(raw))
}

pub fn print_help() {
    let mut cmd = Cli::command();
    let _ = cmd.print_help();
    println!();
}

pub fn parse_args<I>(args: I) -> Result<Option<Command>, String>
where
    I: IntoIterator<Item = String>,
{
    let raw: Vec<String> = args.into_iter().collect();
    if raw.is_empty() {
        print_help();
        return Ok(None);
    }
    let argv = std::iter::once("deltaring".to_string()).chain(raw);
    let cli = match Cli::try_parse_from(argv) {
        Ok(c) => c,
        Err(e) => {
            if !e.use_stderr() {
                let _ = e.print();
                return Ok(None);
            }
            let msg = e.to_string();
            return Err(if msg.contains("--output") { msg.replace("--output", "-o/--output") } else { msg });
        }
    };
    let cmd = match cli.command {
        CliSubcommand::Run { job } => Command::Run(job),
        CliSubcommand::DryRun(mut a) => {
            a.limit = a.limit.max(1);
            Command::DryRun(a)
        }
        CliSubcommand::Diff(a) => Command::Diff(a),
        CliSubcommand::Status(a) => Command::Status(a),
        CliSubcommand::Doctor(a) => Command::Doctor(a),
        CliSubcommand::RecoverTable(a) => Command::RecoverTable(a),
        CliSubcommand::Dlq { command } => Command::Dlq(command.into_command()?),
        CliSubcommand::Reconcile(a) => Command::Reconcile(a),
        CliSubcommand::Compact(a) => Command::Compact(a),
        CliSubcommand::ShadowDiff(a) => Command::ShadowDiff(a.into_args()?),
        CliSubcommand::Compile(c) => c.into_command()?,
        CliSubcommand::Inspect(i) => {
            let plan = i
                .plan_pos
                .or(i.plan_flag)
                .ok_or_else(|| "`inspect` requires `<PLAN.pb>`".to_string())?;
            Command::Inspect(InspectArgs { plan, json: i.json })
        }
        CliSubcommand::Eject(e) => e.into_command()?,
        CliSubcommand::ValidateWasm(a) => Command::ValidateWasm(a),
        CliSubcommand::Version => Command::Version,
    };
    Ok(Some(cmd))
}

impl CompileCli {
    fn into_command(self) -> Result<Command, String> {
        if let Some(job_yaml) = self.job_yaml {
            if self.sql.is_some() || self.spec.is_some() {
                return Err("`compile <JOB.yaml>` cannot be combined with `--sql` or `--spec`".into());
            }
            let output = self
                .output
                .ok_or_else(|| "`compile <JOB.yaml>` requires `-o <JOB.pb>`".to_string())?;
            return Ok(Command::CompileJob(CompileJobArgs {
                job_yaml,
                output,
                schemas: self.schemas,
                inline_tables: self.inline_tables,
                discover_schemas: self.discover_schemas,
                embed_wasm: self.embed_wasm,
            }));
        }
        let input = match (self.sql, self.spec) {
            (Some(s), None) => {
                if self.schemas.is_empty() && self.inline_tables.is_empty() {
                    return Err("`compile --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
                }
                PipelineInput::Sql(s)
            }
            (None, Some(p)) => {
                if !self.schemas.is_empty() || !self.inline_tables.is_empty() {
                    return Err("`compile --spec` cannot be combined with `--schema` or `--table`".into());
                }
                PipelineInput::Spec(p)
            }
            (Some(_), Some(_)) => return Err("`compile` accepts either `--sql` or `--spec`, not both".into()),
            (None, None) => return Err("`compile` requires `<JOB.yaml>`, `--sql <SQL_OR_PATH>`, or `--spec <SPEC.json>`".into()),
        };
        let output = self.output.ok_or_else(|| "`compile` requires `-o <OUT.pb>`".to_string())?;
        Ok(Command::Compile(CompileArgs {
            input,
            schemas: self.schemas,
            inline_tables: self.inline_tables,
            output,
            pipeline_id: self.pipeline_id,
            name: self.name,
            schema_version: self.schema_version,
        }))
    }
}

impl EjectCli {
    fn into_command(self) -> Result<Command, String> {
        let source = match (self.plan, self.sql, self.spec) {
            (Some(p), None, None) => {
                if !self.schemas.is_empty() || !self.inline_tables.is_empty() {
                    return Err("`eject --plan` cannot be combined with `--schema` or `--table`".into());
                }
                EjectSource::Plan(p)
            }
            (None, Some(s), None) => {
                if self.schemas.is_empty() && self.inline_tables.is_empty() {
                    return Err("`eject --sql` requires at least one `--schema <file.json>` or `--table <name>:<col:type,...>`".into());
                }
                EjectSource::Sql(s)
            }
            (None, None, Some(p)) => {
                if !self.schemas.is_empty() || !self.inline_tables.is_empty() {
                    return Err("`eject --spec` cannot be combined with `--schema` or `--table`".into());
                }
                EjectSource::Spec(p)
            }
            (None, None, None) => return Err("`eject` requires one of `--plan <PLAN.pb>`, `--sql <SQL_OR_PATH>`, or `--spec <SPEC.json>`".into()),
            _ => return Err("`eject` accepts only one of `--plan`, `--sql`, or `--spec`".into()),
        };
        Ok(Command::Eject(EjectArgs {
            source,
            schemas: self.schemas,
            inline_tables: self.inline_tables,
            output: self.output,
            pipeline_id: self.pipeline_id,
            name: self.name,
            schema_version: self.schema_version,
        }))
    }
}
