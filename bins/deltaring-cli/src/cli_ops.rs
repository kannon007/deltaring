//! CLI Argument Parsers for M1-Full Operations & C1 Reconciliation (`deltaring-cli`).

use std::path::PathBuf;

use deltaring_connector::ReconcileMode;

use crate::cli::{next_flag_val, next_val, parse_u32_flag, Command};

#[derive(Debug)]
pub struct DryRunArgs {
    pub job: PathBuf,
    pub limit: usize,
    pub table: Option<String>,
    pub inspect_sink: bool,
    pub json: bool,
}

#[derive(Debug)]
pub struct DiffArgs {
    pub old_yaml: PathBuf,
    pub new_yaml: PathBuf,
    pub json: bool,
}

#[derive(Debug)]
pub struct RecoverTableArgs {
    pub job: PathBuf,
    pub table: String,
    pub online: bool,
    pub force: bool,
    pub json: bool,
}

#[derive(Debug)]
pub enum DlqCommand {
    List(DlqListArgs),
    Export(DlqExportArgs),
    Replay(DlqReplayArgs),
}

#[derive(Debug)]
pub struct DlqListArgs {
    pub target: PathBuf,
    pub table: Option<String>,
    pub from_epoch: Option<u64>,
    pub to_epoch: Option<u64>,
    pub limit: usize,
    pub json: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DlqExportFormat {
    Jsonl,
    Csv,
    Parquet,
}

#[derive(Debug)]
pub struct DlqExportArgs {
    pub target: PathBuf,
    pub format: DlqExportFormat,
    pub output: PathBuf,
    pub table: Option<String>,
    pub from_epoch: Option<u64>,
    pub to_epoch: Option<u64>,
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

#[derive(Debug)]
pub struct StatusArgs {
    pub target: PathBuf,
    pub json: bool,
}

#[derive(Debug)]
pub struct DoctorArgs {
    pub job: PathBuf,
    pub json: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconcileFormat {
    Json,
    Csv,
}

#[derive(Debug)]
pub struct ReconcileArgs {
    pub job: PathBuf,
    pub table: Option<String>,
    pub mode: ReconcileMode,
    pub buckets: Option<u32>,
    pub checksum_cols: Vec<String>,
    pub format: ReconcileFormat,
    pub out: Option<PathBuf>,
    pub repair: bool,
}

pub(crate) fn parse_u64_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<u64, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<u64>().map_err(|_| format!("invalid u64 for {flag}: '{raw}'"))
}

pub(crate) fn parse_usize_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<usize>().map_err(|_| format!("invalid integer for {flag}: '{raw}'"))
}

pub fn parse_dry_run(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut job, mut limit, mut table, mut inspect_sink, mut json) = (None, 100usize, None, false, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--limit" => limit = parse_usize_flag(&mut iter, "--limit")?,
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--inspect-sink" => inspect_sink = true,
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job.is_none() => job = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `dry-run`: '{other}'")),
        }
    }
    let job = job.ok_or_else(|| "`dry-run` requires `<JOB.yaml|JOB.pb>`".to_string())?;
    Ok(Command::DryRun(DryRunArgs { job, limit: limit.max(1), table, inspect_sink, json }))
}

pub fn parse_diff(iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut old_yaml, mut new_yaml, mut json) = (None, None, false);
    for arg in iter {
        match arg.as_str() {
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && old_yaml.is_none() => old_yaml = Some(PathBuf::from(other)),
            other if !other.starts_with('-') && new_yaml.is_none() => new_yaml = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `diff`: '{other}'")),
        }
    }
    let old_yaml = old_yaml.ok_or_else(|| "`diff` requires `<OLD.yaml> <NEW.yaml>`".to_string())?;
    let new_yaml = new_yaml.ok_or_else(|| "`diff` requires `<OLD.yaml> <NEW.yaml>`".to_string())?;
    Ok(Command::Diff(DiffArgs { old_yaml, new_yaml, json }))
}

pub fn parse_recover_table(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut job, mut table, mut online, mut force, mut json) = (None, None, false, false, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--online" => online = true,
            "--force" => force = true,
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job.is_none() => job = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `recover-table`: '{other}'")),
        }
    }
    let job = job.ok_or_else(|| "`recover-table` requires `<JOB.yaml|JOB.pb>`".to_string())?;
    let table = table.ok_or_else(|| "`recover-table` requires `--table <ns.name>`".to_string())?;
    Ok(Command::RecoverTable(RecoverTableArgs { job, table, online, force, json }))
}

pub fn parse_dlq(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let Some(sub) = iter.next() else {
        return Err("`dlq` requires a subcommand: `list`, `export`, or `replay`".into());
    };
    match sub.as_str() {
        "-h" | "--help" => Ok(Command::Help),
        "list" => parse_dlq_list(iter),
        "export" => parse_dlq_export(iter),
        "replay" => parse_dlq_replay(iter),
        other => Err(format!("unknown `dlq` subcommand '{other}' (expected list|export|replay)")),
    }
}

fn parse_dlq_list(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut target, mut table, mut from_epoch, mut to_epoch, mut limit, mut json) =
        (None, None, None, None, 100usize, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--from-epoch" => from_epoch = Some(parse_u64_flag(&mut iter, "--from-epoch")?),
            "--to-epoch" => to_epoch = Some(parse_u64_flag(&mut iter, "--to-epoch")?),
            "--limit" => limit = parse_usize_flag(&mut iter, "--limit")?,
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && target.is_none() => target = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `dlq list`: '{other}'")),
        }
    }
    let target = target.ok_or_else(|| "`dlq list` requires `<JOB.yaml|DLQ_DIR>`".to_string())?;
    Ok(Command::Dlq(DlqCommand::List(DlqListArgs {
        target, table, from_epoch, to_epoch, limit: limit.max(1), json,
    })))
}

fn parse_dlq_export(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut target, mut format, mut output, mut table, mut from_epoch, mut to_epoch) =
        (None, DlqExportFormat::Jsonl, None, None, None, None);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--format" => {
                let raw = next_flag_val(&mut iter, "--format")?;
                format = match raw.to_ascii_lowercase().as_str() {
                    "jsonl" | "ndjson" => DlqExportFormat::Jsonl,
                    "csv" => DlqExportFormat::Csv,
                    "parquet" => DlqExportFormat::Parquet,
                    _ => return Err(format!("invalid `dlq export --format`: '{raw}' (expected jsonl|csv|parquet)")),
                };
            }
            "-o" | "--out" | "--output" => output = Some(PathBuf::from(next_flag_val(&mut iter, "-o")?)),
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--from-epoch" => from_epoch = Some(parse_u64_flag(&mut iter, "--from-epoch")?),
            "--to-epoch" => to_epoch = Some(parse_u64_flag(&mut iter, "--to-epoch")?),
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && target.is_none() => target = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `dlq export`: '{other}'")),
        }
    }
    let target = target.ok_or_else(|| "`dlq export` requires `<JOB.yaml|DLQ_DIR>`".to_string())?;
    let output = output.ok_or_else(|| "`dlq export` requires `-o <OUT>`".to_string())?;
    Ok(Command::Dlq(DlqCommand::Export(DlqExportArgs {
        target, format, output, table, from_epoch, to_epoch,
    })))
}

fn parse_dlq_replay(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut job, mut table, mut from_epoch, mut to_epoch, mut input, mut force, mut json) =
        (None, None, None, None, None, false, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--job" => job = Some(PathBuf::from(next_flag_val(&mut iter, "--job")?)),
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--from-epoch" => from_epoch = Some(parse_u64_flag(&mut iter, "--from-epoch")?),
            "--to-epoch" => to_epoch = Some(parse_u64_flag(&mut iter, "--to-epoch")?),
            "--input" => input = Some(PathBuf::from(next_flag_val(&mut iter, "--input")?)),
            "--force" => force = true,
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job.is_none() => job = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `dlq replay`: '{other}'")),
        }
    }
    let job = job.ok_or_else(|| "`dlq replay` requires `--job <JOB.yaml|JOB.pb>`".to_string())?;
    Ok(Command::Dlq(DlqCommand::Replay(DlqReplayArgs {
        job, table, from_epoch, to_epoch, input, force, json,
    })))
}

pub fn parse_status(iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut target, mut json) = (None, false);
    for arg in iter {
        match arg.as_str() {
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && target.is_none() => target = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `status`: '{other}'")),
        }
    }
    let target = target.ok_or_else(|| "`status` requires `<JOB.yaml|CKPT_DIR>`".to_string())?;
    Ok(Command::Status(StatusArgs { target, json }))
}

pub fn parse_doctor(iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut job, mut json) = (None, false);
    for arg in iter {
        match arg.as_str() {
            "--json" => json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job.is_none() => job = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `doctor`: '{other}'")),
        }
    }
    let job = job.ok_or_else(|| "`doctor` requires `<JOB.yaml|JOB.pb>`".to_string())?;
    Ok(Command::Doctor(DoctorArgs { job, json }))
}

pub fn parse_reconcile(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut job, mut table, mut mode, mut buckets, mut checksum_cols, mut format, mut out, mut repair) =
        (None, None, ReconcileMode::Auto, None, Vec::new(), ReconcileFormat::Json, None, false);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--mode" => {
                let raw = next_flag_val(&mut iter, "--mode")?;
                mode = match raw.to_ascii_lowercase().as_str() {
                    "auto" => ReconcileMode::Auto,
                    "checkpoint" => ReconcileMode::Checkpoint,
                    "live" => ReconcileMode::Live,
                    _ => return Err(format!("invalid `reconcile --mode`: '{raw}' (expected auto|checkpoint|live)")),
                };
            }
            "--buckets" => buckets = Some(parse_u32_flag(&mut iter, "--buckets")?),
            "--checksum-col" => checksum_cols.push(next_flag_val(&mut iter, "--checksum-col")?),
            "--format" => {
                let raw = next_flag_val(&mut iter, "--format")?;
                format = match raw.to_ascii_lowercase().as_str() {
                    "json" => ReconcileFormat::Json,
                    "csv" => ReconcileFormat::Csv,
                    _ => return Err(format!("invalid `reconcile --format`: '{raw}' (expected json|csv)")),
                };
            }
            "-o" | "--out" | "--output" => out = Some(PathBuf::from(next_flag_val(&mut iter, "--out")?)),
            "--repair" => repair = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && job.is_none() => job = Some(PathBuf::from(other)),
            other => return Err(format!("unexpected argument for `reconcile`: '{other}'")),
        }
    }
    let job = job.ok_or_else(|| "`reconcile` requires `<JOB.yaml|JOB.pb>`".to_string())?;
    Ok(Command::Reconcile(ReconcileArgs {
        job, table, mode, buckets, checksum_cols, format, out, repair,
    }))
}
