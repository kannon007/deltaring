//! Handler for C1 Zero-Scan Financial Reconciliation & Single-VNode Hot Repair (`deltaring reconcile`).

use std::fs;
use std::process::ExitCode;

use deltaring_connector::{render_reconcile_csv, run_job_reconcile, ReconcileOptions};
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};

use crate::cli_ops::{ReconcileArgs, ReconcileFormat};

pub fn cmd_reconcile(args: &ReconcileArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm);
    let opts = ReconcileOptions {
        mode: args.mode,
        table_filter: args.table.clone(),
        vnode_buckets: args.buckets,
        checksum_columns: args.checksum_cols.clone(),
        repair: args.repair,
    };
    let report = match run_job_reconcile(&bundle.spec, &mut host, &opts) {
        Ok(r) => r,
        Err(e) => {
            let je = map_connector_err(&bundle.spec, e);
            eprintln!("error: {je}");
            return ExitCode::from(je.exit_code);
        }
    };
    let rendered = match args.format {
        ReconcileFormat::Json => match serde_json::to_string_pretty(&report) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("error: serialize reconcile report: {e}");
                return ExitCode::FAILURE;
            }
        },
        ReconcileFormat::Csv => render_reconcile_csv(&report),
    };
    if let Some(ref out_path) = args.out {
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = fs::create_dir_all(parent);
            }
        }
        if let Err(e) = fs::write(out_path, &rendered) {
            eprintln!("error: write reconcile output '{}': {e}", out_path.display());
            return ExitCode::FAILURE;
        }
        println!(
            "reconcile '{}' -> {} (all_matched={}, ledger_balanced={}, tables={})",
            report.job_name,
            out_path.display(),
            report.all_matched,
            report.ledger_balanced,
            report.tables.len()
        );
    } else {
        println!("{rendered}");
    }
    if report.all_matched && report.ledger_balanced {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
