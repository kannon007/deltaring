//! `clap` v4 Argument Types for M1-Full Operations & C1 Reconciliation (`deltaring-cli`).

use std::path::PathBuf;

use clap::{Args, Subcommand, ValueEnum};
use deltaring_connector::ReconcileMode;

#[derive(Args, Debug)]
pub struct DryRunArgs {
    #[arg(value_name = "JOB")]
    pub job: PathBuf,
    #[arg(long, default_value_t = 100)]
    pub limit: usize,
    #[arg(long)]
    pub table: Option<String>,
    #[arg(long = "inspect-sink")]
    pub inspect_sink: bool,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct DiffArgs {
    #[arg(value_name = "OLD_YAML")]
    pub old_yaml: PathBuf,
    #[arg(value_name = "NEW_YAML")]
    pub new_yaml: PathBuf,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct RecoverTableArgs {
    #[arg(value_name = "JOB")]
    pub job: PathBuf,
    #[arg(long)]
    pub table: String,
    #[arg(long)]
    pub online: bool,
    #[arg(long)]
    pub force: bool,
    #[arg(long)]
    pub json: bool,
}

#[derive(Subcommand, Debug)]
pub enum DlqSubcommand {
    /// List dead-letter queue records.
    List(DlqListArgs),
    /// Export dead-letter queue records to JSONL, CSV, or Parquet.
    Export(DlqExportArgs),
    /// Replay dead-letter queue records back through the job pipeline.
    Replay(DlqReplayCli),
}

#[derive(Debug)]
pub enum DlqCommand {
    List(DlqListArgs),
    Export(DlqExportArgs),
    Replay(DlqReplayArgs),
}

impl DlqSubcommand {
    pub fn into_command(self) -> Result<DlqCommand, String> {
        match self {
            Self::List(mut a) => {
                a.limit = a.limit.max(1);
                Ok(DlqCommand::List(a))
            }
            Self::Export(a) => Ok(DlqCommand::Export(a)),
            Self::Replay(r) => {
                let job = r
                    .job_opt
                    .or(r.job_pos)
                    .ok_or_else(|| "`dlq replay` requires `--job <JOB.yaml|JOB.pb>`".to_string())?;
                Ok(DlqCommand::Replay(DlqReplayArgs {
                    job,
                    table: r.table,
                    from_epoch: r.from_epoch,
                    to_epoch: r.to_epoch,
                    input: r.input,
                    force: r.force,
                    json: r.json,
                }))
            }
        }
    }
}

#[derive(Args, Debug)]
pub struct DlqListArgs {
    #[arg(value_name = "TARGET")]
    pub target: PathBuf,
    #[arg(long)]
    pub table: Option<String>,
    #[arg(long = "from-epoch")]
    pub from_epoch: Option<u64>,
    #[arg(long = "to-epoch")]
    pub to_epoch: Option<u64>,
    #[arg(long, default_value_t = 100)]
    pub limit: usize,
    #[arg(long)]
    pub json: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum DlqExportFormat {
    #[value(alias = "ndjson")]
    Jsonl,
    Csv,
    Parquet,
}

#[derive(Args, Debug)]
pub struct DlqExportArgs {
    #[arg(value_name = "TARGET")]
    pub target: PathBuf,
    #[arg(long, value_enum, ignore_case = true, default_value = "jsonl")]
    pub format: DlqExportFormat,
    #[arg(short = 'o', long = "output", alias = "out")]
    pub output: PathBuf,
    #[arg(long)]
    pub table: Option<String>,
    #[arg(long = "from-epoch")]
    pub from_epoch: Option<u64>,
    #[arg(long = "to-epoch")]
    pub to_epoch: Option<u64>,
}

#[derive(Args, Debug)]
pub struct DlqReplayCli {
    #[arg(long = "job", conflicts_with = "job_pos")]
    pub job_opt: Option<PathBuf>,
    #[arg(value_name = "JOB")]
    pub job_pos: Option<PathBuf>,
    #[arg(long)]
    pub table: Option<String>,
    #[arg(long = "from-epoch")]
    pub from_epoch: Option<u64>,
    #[arg(long = "to-epoch")]
    pub to_epoch: Option<u64>,
    #[arg(long)]
    pub input: Option<PathBuf>,
    #[arg(long)]
    pub force: bool,
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug)]
pub struct DlqReplayArgs {
    pub job: PathBuf,
    pub table: Option<String>,
    pub from_epoch: Option<u64>,
    pub to_epoch: Option<u64>,
    pub input: Option<PathBuf>,
    pub force: bool,
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct StatusArgs {
    #[arg(value_name = "TARGET")]
    pub target: PathBuf,
    #[arg(long)]
    pub json: bool,
}

#[derive(Args, Debug)]
pub struct DoctorArgs {
    #[arg(value_name = "JOB")]
    pub job: PathBuf,
    #[arg(long)]
    pub json: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ReconcileFormat {
    Json,
    Csv,
}

fn parse_reconcile_mode(raw: &str) -> Result<ReconcileMode, String> {
    match raw.to_ascii_lowercase().as_str() {
        "auto" => Ok(ReconcileMode::Auto),
        "checkpoint" => Ok(ReconcileMode::Checkpoint),
        "live" => Ok(ReconcileMode::Live),
        _ => Err(format!(
            "invalid `reconcile --mode`: '{raw}' (expected auto|checkpoint|live)"
        )),
    }
}

#[derive(Args, Debug)]
pub struct ReconcileArgs {
    #[arg(value_name = "JOB")]
    pub job: PathBuf,
    #[arg(long)]
    pub table: Option<String>,
    #[arg(long, default_value = "auto", value_parser = parse_reconcile_mode)]
    pub mode: ReconcileMode,
    #[arg(long)]
    pub buckets: Option<u32>,
    #[arg(long = "checksum-col")]
    pub checksum_cols: Vec<String>,
    #[arg(long, value_enum, ignore_case = true, default_value = "json")]
    pub format: ReconcileFormat,
    #[arg(short = 'o', long = "out", alias = "output")]
    pub out: Option<PathBuf>,
    #[arg(long)]
    pub repair: bool,
}
