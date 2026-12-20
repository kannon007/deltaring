//! Handlers for `deltaring dlq list / export / replay` (`B3.1–B3.2`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use deltaring_connector::{
    commit_changelog_epoch_with_hooks, ensure_no_live_daemon_lock, export_dlq_records_to_parquet,
    json_payloads_to_replay_batch, parse_canonical_table_key, read_dlq_records, ChangelogBatch,
    DlqRecordRow, DlqReplayIndex, FsSyncCheckpointStore, JobConnectorHost, NamespaceFilter,
    PersistedSyncCheckpoint, ReadMode, SyncCheckpointStore, SyncFaultHook, SyncIronLedger,
    SyncPhase, SyncRunnerConfig, TableId, TableSyncProgress,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};
use serde::Serialize;

use crate::cli_ops::{DlqCommand, DlqExportArgs, DlqExportFormat, DlqListArgs, DlqReplayArgs};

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

fn csv_escape(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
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
            let mut out = String::from(
                "pipeline_id,table_name,table_ord,epoch_id,source_cursor,error_code,error_column,raw_payload,ts_unix_ms\n",
            );
            for r in &rows {
                out.push_str(&format!(
                    "{},{},{},{},{},{},{},{},{}\n",
                    r.pipeline_id,
                    csv_escape(&r.table_name),
                    r.table_ord,
                    r.epoch_id,
                    csv_escape(r.source_cursor.as_deref().unwrap_or("")),
                    csv_escape(&r.error_code),
                    csv_escape(r.error_column.as_deref().unwrap_or("")),
                    csv_escape(&r.raw_payload),
                    r.ts_unix_ms
                ));
            }
            fs::write(&args.output, out).map_err(|e| e.to_string())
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

#[derive(Serialize)]
struct DlqReplayReport {
    job_name: String,
    tables_replayed: usize,
    replayed_rows: u64,
    skipped_already_replayed: u64,
    remaining_dlq_rows: u64,
    ledger_balanced: bool,
    iron_ledger: SyncIronLedger,
}

fn parse_table_ref(raw: &str) -> TableId {
    parse_canonical_table_key(raw).unwrap_or_else(|| {
        if let Some((ns, name)) = raw.split_once('.') {
            TableId::new(ns, name)
        } else {
            TableId::new("default", raw)
        }
    })
}

fn cmd_dlq_replay(args: &DlqReplayArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let spec = &bundle.spec;
    if let Err(e) = ensure_no_live_daemon_lock(&spec.state.checkpoint_dir) {
        let je = map_connector_err(spec, e);
        eprintln!("error: {je}");
        return ExitCode::from(je.exit_code);
    }
    let dlq_dir = spec.state.resolved_dlq_dir();
    let mut replay_idx = match DlqReplayIndex::load(&dlq_dir) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut mark_pairs: BTreeSet<(u32, u64)> = BTreeSet::new();
    let mut skipped = 0u64;

    if let Some(ref in_path) = args.input {
        let raw = match fs::read_to_string(in_path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("error: read --input '{}': {e}", in_path.display());
                return ExitCode::FAILURE;
            }
        };
        for line in raw.lines().filter(|l| !l.trim().is_empty()) {
            if let Ok(rec) = serde_json::from_str::<DlqRecordRow>(line) {
                grouped.entry(rec.table_name).or_default().push(rec.raw_payload);
            } else if let Some(ref tbl) = args.table {
                grouped.entry(tbl.clone()).or_default().push(line.to_string());
            } else {
                eprintln!("error: plain JSONL `--input` requires `--table <ns.name>`");
                return ExitCode::from(2);
            }
        }
    } else {
        let records = match read_dlq_records(
            &dlq_dir, args.table.as_deref(), args.from_epoch, args.to_epoch, None,
        ) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        };
        for r in records {
            if !args.force && replay_idx.replayed_epochs.contains(&(r.table_ord, r.epoch_id)) {
                skipped += 1;
                continue;
            }
            mark_pairs.insert((r.table_ord, r.epoch_id));
            grouped.entry(r.table_name).or_default().push(r.raw_payload);
        }
    }

    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm);
    let pipeline_id = spec.resolved_pipeline_id();
    let write_mode = match spec.write_mode.parse_write_mode() {
        Ok(m) => m,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let secrets: Vec<String> = spec.secret_values().into_iter().map(str::to_string).collect();
    let mut ckpt_store = match FsSyncCheckpointStore::new(&spec.state.checkpoint_dir) {
        Ok(s) => s
            .with_dlq_dir(dlq_dir.clone())
            .with_max_dlq_bytes(spec.state.max_dlq_bytes)
            .with_secrets(secrets),
        Err(e) => {
            eprintln!("error: open checkpoint store: {e}");
            return ExitCode::FAILURE;
        }
    };
    let mut ckpt = match ckpt_store.load() {
        Ok(Some(c)) => c,
        Ok(None) => PersistedSyncCheckpoint { pipeline_id, ..Default::default() },
        Err(e) => {
            eprintln!("error: load checkpoint: {e}");
            return ExitCode::FAILURE;
        }
    };

    let mut total_replayed = 0u64;
    let mut total_dlq = 0u64;
    let mut tables_done = 0usize;

    let mut src_opt = host.open_batch_source(&spec.source, pipeline_id).ok();
    for (tbl_name, payloads) in grouped {
        if payloads.is_empty() {
            continue;
        }
        let src_tid = parse_table_ref(&tbl_name);
        let src_spec_opt = src_opt.as_mut().and_then(|s| {
            s.table_spec(&src_tid).ok().or_else(|| {
                let ns = NamespaceFilter { catalog: None, namespaces: spec.tables.namespaces.clone() };
                s.list_tables(&ns).ok()?.into_iter()
                    .find(|id| id.qualified_name() == tbl_name || id.name == src_tid.name)
                    .and_then(|id| s.table_spec(&id).ok())
            })
        });
        let target_tid = spec.sink.target_table_for(&src_tid);
        let pks = src_spec_opt.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_default();
        let mut sink = match host.open_table_sink(&spec.sink, &target_tid, &pks, pipeline_id) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("error: {}", map_connector_err(spec, e));
                return ExitCode::FAILURE;
            }
        };
        let sink_spec = match sink.inspect_table(&target_tid) {
            Ok(Some(existing)) => existing,
            Ok(None) => match src_spec_opt {
                Some(mut ss) => {
                    ss.id = target_tid.clone();
                    ss
                }
                None => {
                    eprintln!("error: cannot infer schema for DLQ replay table '{tbl_name}'");
                    return ExitCode::FAILURE;
                }
            },
            Err(e) => {
                eprintln!("error: {}", map_connector_err(spec, e));
                return ExitCode::FAILURE;
            }
        };

        let rb = match json_payloads_to_replay_batch(&payloads, &sink_spec.schema) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        };
        let nr = rb.num_rows();
        let env = FrameEnvelope::new_data(pipeline_id, 1, 0, ckpt.committed_epoch + 1, 0, nr as u32, 0);
        let db = match DeltaBatch::try_new(env, rb, None, None) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        };
        let cb = ChangelogBatch::from_deltaring(db);
        let ord = ckpt.allocate_table_ordinal(&target_tid.canonical_key());
        let cfg = SyncRunnerConfig {
            pipeline_id,
            table_ord: ord,
            read_mode: ReadMode::FullSnapshot,
            write_mode: write_mode.clone(),
            require_exact_once: spec.sink.require_exact_once(),
            drop_policy: spec.sink.drop_policy(),
            split_target_rows: spec.limits.split_target_rows,
            low_fence: None,
            fault_hook: SyncFaultHook::None,
            source_table_id: None,
        };
        let prog = ckpt
            .state
            .table_progress
            .get(&target_tid.canonical_key())
            .cloned()
            .unwrap_or_else(|| TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            });
        match commit_changelog_epoch_with_hooks(
            &[cb], &sink_spec, &mut *sink, &mut ckpt, &mut ckpt_store, write_mode.clone(), prog, &cfg, None, None,
        ) {
            Ok((delta_ledger, dlqs)) => {
                total_replayed += delta_ledger.sink_committed_rows;
                total_dlq += dlqs.iter().map(|d| d.num_rows() as u64).sum::<u64>();
                tables_done += 1;
            }
            Err(e) => {
                eprintln!("error: {}", map_connector_err(spec, e));
                return ExitCode::FAILURE;
            }
        }
    }

    if total_dlq == 0 && !mark_pairs.is_empty() {
        for pair in mark_pairs {
            replay_idx.replayed_epochs.insert(pair);
        }
        if let Err(e) = replay_idx.save(&dlq_dir) {
            eprintln!("error: failed to save DLQ replay index: {}", map_connector_err(spec, e));
            return ExitCode::FAILURE;
        }
    }

    let report = DlqReplayReport {
        job_name: spec.name.clone(),
        tables_replayed: tables_done,
        replayed_rows: total_replayed,
        skipped_already_replayed: skipped,
        remaining_dlq_rows: total_dlq,
        ledger_balanced: ckpt.iron_ledger.verify_conservation().is_ok(),
        iron_ledger: ckpt.iron_ledger,
    };
    if args.json {
        println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
    } else {
        println!(
            "DLQ Replay '{}': tables={}, replayed_rows={}, skipped={}, remaining_dlq={}, ledger_balanced={}",
            report.job_name, report.tables_replayed, report.replayed_rows,
            report.skipped_already_replayed, report.remaining_dlq_rows, report.ledger_balanced
        );
    }
    if total_dlq == 0 && report.ledger_balanced {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
