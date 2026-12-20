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
    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm)
        .with_dry_run(true);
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::ReconcileMode;
    use deltaring_state::ScopedTempDir;
    use parquet::arrow::ArrowWriter;

    use super::*;

    #[test]
    fn r2_p0_3_cli_reconcile_live_on_stateful_sql_never_mutates_prod_ring_or_mirror() {
        let dir = ScopedTempDir::new("r2_p0_3_cli_rec");
        let in_dir = dir.join("in");
        let out_dir = dir.join("out");
        let ckpt_dir = dir.join("ckpt");
        let mirror_dir = dir.join("mirror");
        fs::create_dir_all(&in_dir).unwrap();
        fs::create_dir_all(&out_dir).unwrap();
        let prod_grp = ckpt_dir.join("ring").join("t1").join("groups").join("group_00_epoch_00000001.parquet");
        let mir_grp = mirror_dir.join("ring").join("t1").join("groups").join("group_00_epoch_00000001.parquet");
        fs::create_dir_all(prod_grp.parent().unwrap()).unwrap();
        fs::create_dir_all(mir_grp.parent().unwrap()).unwrap();
        let sentinel = b"DO_NOT_OVERWRITE_PROD_RING_PARQUET";
        fs::write(&prod_grp, sentinel).unwrap();
        fs::write(&mir_grp, sentinel).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("acct", DataType::Utf8View, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["a1", "a1"])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let write_pq = |p: std::path::PathBuf| {
            let f = fs::File::create(p).unwrap();
            let mut w = ArrowWriter::try_new(f, Arc::clone(&schema), None).unwrap();
            w.write(&rb).unwrap();
            w.close().unwrap();
        };
        write_pq(in_dir.join("trades.parquet"));
        write_pq(out_dir.join("trades.parquet"));

        let job_path = dir.join("stateful_job.yaml");
        let yaml = format!(
            "version: 1\nname: cli_stateful_reconcile\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
             sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
             transform:\n  sql: \"SELECT acct, SUM(amount) AS total FROM trades GROUP BY acct\"\n\
             state:\n  checkpoint_dir: \"{}\"\n  checkpoint_mirror:\n    dir: \"{}\"\n",
            in_dir.to_string_lossy().replace('\\', "/"),
            out_dir.to_string_lossy().replace('\\', "/"),
            ckpt_dir.to_string_lossy().replace('\\', "/"),
            mirror_dir.to_string_lossy().replace('\\', "/"),
        );
        fs::write(&job_path, yaml).unwrap();

        let code = cmd_reconcile(&ReconcileArgs {
            job: job_path,
            table: None,
            mode: ReconcileMode::Live,
            buckets: Some(16),
            checksum_cols: vec![],
            format: ReconcileFormat::Json,
            out: None,
            repair: false,
        });
        assert_ne!(code, ExitCode::SUCCESS, "stateful live reconcile must fail cleanly");
        assert_eq!(fs::read(&prod_grp).unwrap(), sentinel, "prod ring checkpoint MUST NOT be overwritten");
        assert_eq!(fs::read(&mir_grp).unwrap(), sentinel, "S2 mirror checkpoint MUST NOT be overwritten");
    }
}
