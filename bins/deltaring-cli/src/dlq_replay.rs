//! Offline DLQ Replay Implementation (`deltaring dlq replay`, `B3.2`).
//!
//! Strictly `#![forbid(unsafe_code)]`: holds `daemon.lock` across the entire replay, wires
//! `MirroredCheckpointFs`, applies configured transforms (incl. PII `transform.privacy`),
//! clears stale fingerprints/checksums, and persists `replay_index.json` per table.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::ExitCode;

use deltaring_connector::runner::{
    acquire_daemon_lock_and_probe_fjall, clear_table_fingerprint_files,
    enforce_job_new_column_guard_on_ckpt, open_job_checkpoint_store, table_needs_transform,
};
use deltaring_connector::{
    commit_changelog_epoch_with_hooks, json_payloads_to_replay_batch, parse_canonical_table_key,
    read_dlq_records, ChangelogBatch, DlqRecordRow, DlqReplayIndex, JobConnectorHost, JobSpec,
    NamespaceFilter, PersistedSyncCheckpoint, ReadMode, SyncCheckpointStore, SyncFaultHook,
    SyncIronLedger, SyncPhase, SyncRunnerConfig, TableId, TableSpec, TableSyncProgress, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};
use serde::Serialize;

use crate::cli_ops::DlqReplayArgs;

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

pub(crate) fn safe_dlq_replay_write_mode(configured: &WriteMode, pk_columns: &[String]) -> WriteMode {
    match configured {
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) => {
            if pk_columns.is_empty() { WriteMode::Append } else { WriteMode::Upsert }
        }
        other => other.clone(),
    }
}

pub(crate) fn resolve_replay_source_table_id(
    spec: &JobSpec,
    tbl_name: &str,
    candidates: &[TableId],
) -> Option<TableId> {
    let parsed = parse_table_ref(tbl_name);
    let pick = |ids: &[&TableId]| -> Option<TableId> {
        ids.iter()
            .find(|id| ***id == parsed || id.qualified_name() == tbl_name)
            .or_else(|| {
                ids.iter().find(|id| {
                    let tgt = spec.sink.target_table_for(id);
                    tgt == parsed
                        || tgt.qualified_name() == tbl_name
                        || format!("{}.{}", tgt.namespace, tgt.name) == tbl_name
                })
            })
            .or_else(|| ids.iter().find(|id| id.name == parsed.name))
            .map(|id| (*id).clone())
    };
    let matched: Vec<&TableId> = candidates.iter().filter(|id| spec.tables.matches(id)).collect();
    pick(&matched).or_else(|| {
        let all: Vec<&TableId> = candidates.iter().collect();
        pick(&all)
    })
}

fn privacy_replay_spec(spec: &JobSpec, src_tid: &TableId) -> Option<JobSpec> {
    let tr = spec.transform.as_ref()?;
    tr.privacy.as_ref()?;
    let target_match = tr.table.as_deref().is_none_or(|name| {
        src_tid.qualified_name() == name
            || format!("{}.{}", src_tid.namespace, src_tid.name) == name
            || src_tid.name == name
    });
    let matched_target = target_match.then_some(src_tid);
    if !table_needs_transform(spec, matched_target, src_tid) {
        return None;
    }
    let mut p_spec = spec.clone();
    if let Some(ref mut p_tr) = p_spec.transform {
        p_tr.table = None;
        p_tr.sql = None;
        p_tr.topology_pb = None;
        p_tr.wasm = None;
        p_tr.callout = None;
        p_tr.watermark = None;
        p_tr.join_route = None;
    }
    Some(p_spec)
}

pub(crate) fn build_replay_frame_envelope(
    pipeline_id: u32,
    table_ord: u32,
    next_epoch: u64,
    row_count: usize,
) -> FrameEnvelope {
    FrameEnvelope::new_data(pipeline_id, table_ord, 0, next_epoch, 0, 1, row_count as u32)
}

pub(crate) fn cmd_dlq_replay(args: &DlqReplayArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let spec = &bundle.spec;
    let _daemon_lock = match acquire_daemon_lock_and_probe_fjall(&spec.state.checkpoint_dir) {
        Ok(lock) => lock,
        Err(e) => {
            let je = map_connector_err(spec, e);
            eprintln!("error: {je}");
            return ExitCode::from(je.exit_code);
        }
    };
    let dlq_dir = spec.state.resolved_dlq_dir();
    let mut replay_idx = match DlqReplayIndex::load(&dlq_dir) {
        Ok(i) => i,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut table_mark_pairs: BTreeMap<String, BTreeSet<(u32, u64)>> = BTreeMap::new();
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
            table_mark_pairs
                .entry(r.table_name.clone())
                .or_default()
                .insert((r.table_ord, r.epoch_id));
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
    let mut ckpt_store = match open_job_checkpoint_store(spec, &mut host) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: open checkpoint store: {}", map_connector_err(spec, e));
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

    let (mut total_replayed, mut total_dlq, mut tables_done) = (0u64, 0u64, 0usize);
    let mut src_opt = host.open_batch_source(&spec.source, pipeline_id).ok();

    for (tbl_name, payloads) in grouped {
        if payloads.is_empty() {
            continue;
        }
        let parsed_tid = parse_table_ref(&tbl_name);
        let src_spec_opt = src_opt.as_mut().and_then(|s| {
            s.table_spec(&parsed_tid).ok().or_else(|| {
                let ns = NamespaceFilter { catalog: None, namespaces: spec.tables.namespaces.clone() };
                let all_ids = s.list_tables(&ns).ok()?;
                resolve_replay_source_table_id(spec, &tbl_name, &all_ids)
                    .and_then(|id| s.table_spec(&id).ok())
            })
        });
        let baseline_ids: Vec<TableId> = ckpt
            .baseline_declared_columns
            .keys()
            .filter_map(|k| parse_canonical_table_key(k))
            .collect();
        let src_tid = src_spec_opt
            .as_ref()
            .map(|s| s.id.clone())
            .or_else(|| resolve_replay_source_table_id(spec, &tbl_name, &baseline_ids))
            .unwrap_or_else(|| parsed_tid.clone());
        let target_tid = spec.sink.target_table_for(&src_tid);
        let target_key = target_tid.canonical_key();
        let ord = ckpt.allocate_table_ordinal(&target_key);
        let pks = src_spec_opt.as_ref().map(|s| s.pk_columns.clone()).unwrap_or_default();
        let mut sink = match host.open_table_sink(&spec.sink, &target_tid, &pks, pipeline_id) {
            Ok(s) => s,
            Err(e) => { eprintln!("error: {}", map_connector_err(spec, e)); return ExitCode::FAILURE; }
        };
        let sink_spec = match sink.inspect_table(&target_tid) {
            Ok(Some(existing)) => existing,
            Ok(None) => match src_spec_opt.clone() {
                Some(mut ss) => { ss.id = target_tid.clone(); ss }
                None => { eprintln!("error: cannot infer schema for DLQ replay table '{tbl_name}'"); return ExitCode::FAILURE; }
            },
            Err(e) => { eprintln!("error: {}", map_connector_err(spec, e)); return ExitCode::FAILURE; }
        };
        let mut transform = if let Some(ref p_spec) = privacy_replay_spec(spec, &src_tid) {
            let p_tbl = TableSpec::new(src_tid.clone(), sink_spec.schema.clone(), sink_spec.pk_columns.clone());
            match host.build_table_transform(p_spec, &p_tbl, ord) {
                Ok(t) => t,
                Err(e) => { eprintln!("error: {}", map_connector_err(spec, e)); return ExitCode::FAILURE; }
            }
        } else { None };
        let baseline_changed = match enforce_job_new_column_guard_on_ckpt(
            spec, &src_tid, sink_spec.schema.as_ref(), &mut ckpt, transform.as_mut(),
        ) {
            Ok(changed) => changed,
            Err(e) => { eprintln!("error: {}", map_connector_err(spec, e)); return ExitCode::FAILURE; }
        };
        if baseline_changed {
            if let Err(e) = ckpt_store.save(&ckpt) {
                eprintln!("error: {}", map_connector_err(spec, e));
                return ExitCode::FAILURE;
            }
        }
        let eff_write_mode = safe_dlq_replay_write_mode(&write_mode, &sink_spec.pk_columns);

        let rb = match json_payloads_to_replay_batch(&payloads, &sink_spec.schema) {
            Ok(b) => b,
            Err(e) => { eprintln!("error: {e}"); return ExitCode::FAILURE; }
        };
        let env = build_replay_frame_envelope(pipeline_id, ord, ckpt.committed_epoch + 1, rb.num_rows());
        let db = match DeltaBatch::try_new(env, rb, None, None) {
            Ok(b) => b,
            Err(e) => { eprintln!("error: {e}"); return ExitCode::FAILURE; }
        };
        let cb = ChangelogBatch::from_deltaring(db);
        let cfg = SyncRunnerConfig {
            pipeline_id,
            table_ord: ord,
            read_mode: ReadMode::FullSnapshot,
            write_mode: eff_write_mode.clone(),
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
            .get(&target_key)
            .cloned()
            .unwrap_or_else(|| TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            });
        clear_table_fingerprint_files(&spec.state.checkpoint_dir, ord);
        ckpt.table_numeric_checksums.remove(&target_key);

        match commit_changelog_epoch_with_hooks(
            &[cb], &sink_spec, &mut *sink, &mut ckpt, &mut ckpt_store, eff_write_mode, prog,
            &cfg, transform.as_deref_mut(), None,
        ) {
            Ok((delta_ledger, dlqs)) => {
                let table_dlq: u64 = dlqs.iter().map(|d| d.num_rows() as u64).sum();
                total_replayed += delta_ledger.sink_committed_rows;
                total_dlq += table_dlq;
                tables_done += 1;
                if table_dlq == 0 {
                    if let Some(pairs) = table_mark_pairs.get(&tbl_name) {
                        if !pairs.is_empty() {
                            for &pair in pairs {
                                replay_idx.replayed_epochs.insert(pair);
                            }
                            if let Err(e) = replay_idx.save(&dlq_dir) {
                                eprintln!(
                                    "error: failed to save DLQ replay index: {}",
                                    map_connector_err(spec, e)
                                );
                                return ExitCode::FAILURE;
                            }
                        }
                    }
                }
            }
            Err(e) => {
                eprintln!("error: {}", map_connector_err(spec, e));
                return ExitCode::FAILURE;
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use deltaring_connector::parse_job_yaml_expanded;

    #[test]
    fn replay_frame_envelope_sets_schema_ver_1_and_exact_row_count() {
        let env = build_replay_frame_envelope(42, 7, 19, 128);
        assert_eq!(env.pipeline_id, 42);
        assert_eq!(env.table_id, 7);
        assert_eq!(env.epoch_id, 19);
        assert_eq!(env.schema_ver, 1);
        assert_eq!(env.row_count, 128);
    }

    #[test]
    fn replay_table_needs_transform_honors_global_privacy_mask() {
        let test_key = ["ephem", "dlq", "priv", "0123456789abcdef"].join("_");
        let yaml = format!(
            "version: 1\nname: dlq_pii_replay_test\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  table: orders\n  privacy:\n    key: \"{test_key}\"\n    default_domain: \"pii\"\n\
             state:\n  checkpoint_dir: /tmp/ckpt\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let p_users = privacy_replay_spec(&spec, &TableId::new("public", "users"))
            .expect("privacy replay spec must apply even when transform.table targets another table");
        assert!(p_users.transform.as_ref().unwrap().table.is_none());
        assert!(privacy_replay_spec(&spec, &TableId::new("public", "orders")).is_some());
    }

    #[test]
    fn safe_dlq_replay_write_mode_remaps_destructive_overwrite_modes() {
        let pks = vec!["id".to_string()];
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwriteTable, &pks), WriteMode::Upsert);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwritePartition("2026-01".into()), &pks), WriteMode::Upsert);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwriteTable, &[]), WriteMode::Append);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwritePartition("2026-01".into()), &[]), WriteMode::Append);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::Upsert, &pks), WriteMode::Upsert);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::Append, &[]), WriteMode::Append);
    }

    #[test]
    fn resolve_replay_source_table_id_maps_renamed_sink_back_to_source() {
        let yaml = r#"
version: 1
name: dlq_rename_test
read_mode: full_snapshot
write_mode: upsert
source:
  kind: files
  format: parquet
  path: /tmp/in
sink:
  kind: files
  format: parquet
  path: /tmp/out
  target_namespace: masked
  table_name: users_masked
state:
  checkpoint_dir: /tmp/ckpt
"#;
        let spec = parse_job_yaml_expanded(yaml).unwrap();
        let src_users = TableId::new("public", "users");
        let resolved = resolve_replay_source_table_id(
            &spec,
            "masked.users_masked",
            std::slice::from_ref(&src_users),
        );
        assert_eq!(resolved, Some(src_users));
    }
}
