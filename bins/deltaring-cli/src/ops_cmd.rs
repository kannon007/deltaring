//! Handlers for `dry-run`, `diff`, `status`, `doctor`, and `recover-table` (`B1.4`, `B2.4`, `B6.1–B6.2`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use deltaring_connector::{
    diff_job_specs, list_dlq_parquet_files, parse_job_yaml_unexpanded, recover_quarantined_table,
    request_online_table_recovery, run_job_dry_run, DiffImpact, DoctorStatus, DryRunOptions,
    FsSyncCheckpointStore, JobControlSignals, JobStatus, SyncCheckpointStore, SyncPhase,
};
use deltaring_connectors::run_doctor_checks;
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};
use serde::Serialize;

use crate::cli_ops::{DiffArgs, DoctorArgs, DryRunArgs, RecoverTableArgs, StatusArgs};

pub fn cmd_dry_run(args: &DryRunArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm).with_dry_run(true);
    let opts = DryRunOptions {
        limit: args.limit,
        table_filter: args.table.clone(),
        inspect_sink: args.inspect_sink,
    };
    match run_job_dry_run(&bundle.spec, &mut host, &opts) {
        Ok(report) => {
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
            } else {
                println!(
                    "Dry-Run '{}' (read={}, write={}, sink_writes={}, checkpoint_writes={}):",
                    report.job_name, report.read_mode, report.write_mode, report.sink_writes, report.checkpoint_writes
                );
                for t in &report.tables {
                    println!(
                        "  Table {} -> {} | sampled={} dlq={} lowering={} | cols={}",
                        t.source_table, t.target_table, t.sampled_rows, t.dlq_rows.len(),
                        t.lowering_path, t.output_columns.join(", ")
                    );
                    for (i, row) in t.preview_rows_json.iter().take(5).enumerate() {
                        println!("    row[{i}]: {row}");
                    }
                    for d in t.dlq_rows.iter().take(5) {
                        println!("    DLQ [{}] col={:?}: {}", d.error_code, d.error_column, d.raw_json);
                    }
                }
                let l = &report.total_ledger;
                println!(
                    "Iron Ledger (balanced={}): src={} + synth={} == sink={} + filt={} + dlq={}",
                    report.ledger_balanced,
                    l.source_rows, l.synthesized_rows, l.sink_committed_rows, l.filtered_rows, l.aux_dlq_rows
                );
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            let je = map_connector_err(&bundle.spec, e);
            eprintln!("error: {je}");
            ExitCode::from(je.exit_code)
        }
    }
}

pub fn cmd_diff(args: &DiffArgs) -> ExitCode {
    let parse_offline = |path: &Path| -> Result<deltaring_connector::JobSpec, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read '{}': {e}", path.display()))?;
        let (spec, _) = parse_job_yaml_unexpanded(&raw)
            .map_err(|e| format!("invalid YAML '{}': {e}", path.display()))?;
        Ok(spec)
    };
    let (old_spec, new_spec) = match (parse_offline(&args.old_yaml), parse_offline(&args.new_yaml)) {
        (Ok(a), Ok(b)) => (a, b),
        (Err(e), _) | (_, Err(e)) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let report = match diff_job_specs(&old_spec, &new_spec) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
    } else {
        println!(
            "Diff Verdict: {:?} (compatible={}, changes={}, ckpt_present={})",
            report.max_impact, report.compatible, report.changes.len(), report.checkpoint_present
        );
        for c in &report.changes {
            println!("  [{:?}] {}: {}", c.impact, c.field, c.detail);
        }
        for rs in &report.ring_snapshots {
            println!(
                "  ring/{} epoch={} ver={} compatible={}: {}",
                rs.table_dir, rs.committed_epoch, rs.active_schema_ver, rs.compatible, rs.note
            );
        }
    }
    if report.max_impact == DiffImpact::BreakingRequiresReset || !report.compatible {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[derive(Serialize)]
struct CliStatusView {
    checkpoint_dir: String,
    live_status: Option<JobStatus>,
    manifest_committed_epoch: Option<u64>,
    quarantined_tables: Vec<String>,
    dlq_parquet_files: usize,
    rotated_dlq_rows: u64,
}

pub fn cmd_status(args: &StatusArgs) -> ExitCode {
    let ckpt_dir: PathBuf = if args.target.is_dir() {
        args.target.clone()
    } else {
        match load_job_bundle(&args.target) {
            Ok(b) => b.spec.state.checkpoint_dir,
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::from(e.exit_code);
            }
        }
    };
    let live_status = fs::read_to_string(ckpt_dir.join("status.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<JobStatus>(&s).ok());
    let ckpt = FsSyncCheckpointStore::new(&ckpt_dir)
        .ok()
        .and_then(|s| s.load().ok().flatten());
    let dlq_files = list_dlq_parquet_files(&ckpt_dir.join("dlq")).unwrap_or_default();
    let quarantined: Vec<String> = ckpt
        .as_ref()
        .map(|c| {
            c.state
                .table_progress
                .iter()
                .filter(|(_, p)| matches!(p.phase, SyncPhase::Quarantined { .. }))
                .map(|(k, _)| k.clone())
                .collect()
        })
        .unwrap_or_default();
    let view = CliStatusView {
        checkpoint_dir: ckpt_dir.display().to_string(),
        live_status: live_status.clone(),
        manifest_committed_epoch: ckpt.as_ref().map(|c| c.committed_epoch),
        quarantined_tables: quarantined,
        dlq_parquet_files: dlq_files.len(),
        rotated_dlq_rows: ckpt.as_ref().map_or(0, |c| c.rotated_dlq_rows),
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&view).unwrap_or_default());
    } else if let Some(st) = live_status {
        println!(
            "Job '{}' (pid={}, state={:?}, epoch={}, active={}, backfilling={}, quarantined={}, reconnects={}, lag_ms={:?}, dlq_files={})",
            st.job_name, st.pipeline_id, st.state, st.committed_epoch,
            st.active_tables.len(), st.backfilling_tables.len(), st.quarantined_tables.len(),
            st.reconnect_count, st.last_event_lag_ms, view.dlq_parquet_files
        );
        println!(
            "  Iron Ledger: src={} + synth={} == sink={} + filt={} + dlq={} (rotated_dlq={})",
            st.iron_ledger.source_rows, st.iron_ledger.synthesized_rows,
            st.iron_ledger.sink_committed_rows, st.iron_ledger.filtered_rows,
            st.iron_ledger.aux_dlq_rows, view.rotated_dlq_rows
        );
    } else {
        println!(
            "Checkpoint '{}' (no live status.json): committed_epoch={:?}, quarantined={:?}, dlq_files={}",
            view.checkpoint_dir, view.manifest_committed_epoch, view.quarantined_tables, view.dlq_parquet_files
        );
    }
    ExitCode::SUCCESS
}

pub fn cmd_doctor(args: &DoctorArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let report = run_doctor_checks(&bundle.spec);
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
    } else {
        let passed = report.checks.iter().filter(|c| c.status == DoctorStatus::Pass).count();
        let warned = report.checks.iter().filter(|c| c.status == DoctorStatus::Warn).count();
        let failed = report.checks.iter().filter(|c| c.status == DoctorStatus::Fail).count();
        println!(
            "Doctor '{}': {} (pass={passed}, warn={warned}, fail={failed})",
            report.job_name,
            if report.healthy { "OK" } else { "FAILED" }
        );
        for c in &report.checks {
            let tag = match c.status {
                DoctorStatus::Pass => "PASS",
                DoctorStatus::Warn => "WARN",
                DoctorStatus::Fail => "FAIL",
            };
            println!("  [{tag}] {}: {}", c.name, c.detail);
            if let Some(ref sql) = c.fix_sql {
                println!("         fix: {sql}");
            }
        }
    }
    if report.healthy { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

pub fn cmd_recover_table(args: &RecoverTableArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    if args.online {
        match request_online_table_recovery(&bundle.spec.state.checkpoint_dir, &args.table) {
            Ok(()) => {
                if args.json {
                    println!(
                        "{}",
                        serde_json::json!({
                            "mode": "online",
                            "table": args.table,
                            "triggered": true
                        })
                    );
                } else {
                    println!("Triggered online recovery for table '{}'", args.table);
                }
                ExitCode::SUCCESS
            }
            Err(e) => {
                let je = map_connector_err(&bundle.spec, e);
                eprintln!("error: {je}");
                ExitCode::from(je.exit_code)
            }
        }
    } else {
        let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm);
        let signals = JobControlSignals::new(Some(bundle.spec.state.checkpoint_dir.clone()));
        match recover_quarantined_table(&bundle.spec, &mut host, &args.table, args.force, &signals) {
            Ok(rep) => {
                if args.json {
                    println!("{}", serde_json::to_string_pretty(&rep).unwrap_or_default());
                } else {
                    println!(
                        "Recovered table '{}' -> '{}' (epochs={}, splits={}, cursor={:?}, ledger_balanced={})",
                        rep.table, rep.target_table, rep.epochs_committed,
                        rep.splits_committed, rep.admitted_cursor, rep.ledger_balanced
                    );
                }
                ExitCode::SUCCESS
            }
            Err(e) => {
                let je = map_connector_err(&bundle.spec, e);
                eprintln!("error: {je}");
                ExitCode::from(je.exit_code)
            }
        }
    }
}
