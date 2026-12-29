//! Handlers for `deltaring dlq list / export / replay` (`B3.1–B3.2`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use deltaring_connector::{export_dlq_records_to_parquet, read_dlq_records};
use deltaringd::load_job_bundle;

use crate::cli_ops::{DlqCommand, DlqExportArgs, DlqExportFormat, DlqListArgs};
use crate::dlq_replay::cmd_dlq_replay;

pub fn cmd_dlq(cmd: &DlqCommand) -> ExitCode {
    match cmd {
        DlqCommand::List(a) => cmd_dlq_list(a),
        DlqCommand::Export(a) => cmd_dlq_export(a),
        DlqCommand::Replay(a) => cmd_dlq_replay(a),
    }
}

fn resolve_dlq_dir(target: &Path) -> Result<PathBuf, String> {
    if target.is_dir() {
        let sub = target.join("dlq");
        if sub.is_dir() {
            return Ok(sub);
        }
        return Ok(target.to_path_buf());
    }
    let bundle = load_job_bundle(target).map_err(|e| e.to_string())?;
    Ok(bundle.spec.state.resolved_dlq_dir())
}

fn cmd_dlq_list(args: &DlqListArgs) -> ExitCode {
    let dlq_dir = match resolve_dlq_dir(&args.target) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let rows = match read_dlq_records(
        &dlq_dir, args.table.as_deref(), args.from_epoch, args.to_epoch, Some(args.limit),
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows).unwrap_or_default());
    } else {
        println!("DLQ Records ({}) from '{}':", rows.len(), dlq_dir.display());
        for r in &rows {
            let preview: String = r.raw_payload.chars().take(96).collect();
            println!(
                "  [epoch={} table={}] code={} col={:?} payload={}",
                r.epoch_id, r.table_name, r.error_code, r.error_column, preview
            );
        }
    }
    ExitCode::SUCCESS
}

fn cmd_dlq_export(args: &DlqExportArgs) -> ExitCode {
    let dlq_dir = match resolve_dlq_dir(&args.target) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let rows = match read_dlq_records(
        &dlq_dir, args.table.as_deref(), args.from_epoch, args.to_epoch, None,
    ) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(parent) = args.output.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
        }
    }
    let res: Result<(), String> = match args.format {
        DlqExportFormat::Jsonl => {
            let mut out = String::new();
            for r in &rows {
                out.push_str(&serde_json::to_string(r).unwrap_or_default());
                out.push('\n');
            }
            fs::write(&args.output, out).map_err(|e| e.to_string())
        }
        DlqExportFormat::Csv => {
            let mut wtr = match csv::Writer::from_path(&args.output) {
                Ok(w) => w,
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let header = [
                "pipeline_id",
                "table_name",
                "table_ord",
                "epoch_id",
                "source_cursor",
                "error_code",
                "error_column",
                "raw_payload",
                "ts_unix_ms",
            ];
            let mut write_res = wtr.write_record(header).map_err(|e| e.to_string());
            if write_res.is_ok() {
                for r in &rows {
                    let pid = r.pipeline_id.to_string();
                    let tord = r.table_ord.to_string();
                    let epoch = r.epoch_id.to_string();
                    let ts = r.ts_unix_ms.to_string();
                    if let Err(e) = wtr.write_record([
                        pid.as_str(),
                        r.table_name.as_str(),
                        tord.as_str(),
                        epoch.as_str(),
                        r.source_cursor.as_deref().unwrap_or(""),
                        r.error_code.as_str(),
                        r.error_column.as_deref().unwrap_or(""),
                        r.raw_payload.as_str(),
                        ts.as_str(),
                    ]) {
                        write_res = Err(e.to_string());
                        break;
                    }
                }
            }
            write_res.and_then(|()| wtr.flush().map_err(|e| e.to_string()))
        }
        DlqExportFormat::Parquet => {
            export_dlq_records_to_parquet(&rows, &args.output).map_err(|e| e.to_string())
        }
    };
    match res {
        Ok(()) => {
            println!("exported {} DLQ row(s) -> {}", rows.len(), args.output.display());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
