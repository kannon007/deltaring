//! Offline DLQ Replay Implementation (`deltaring dlq replay`, `B3.2`).
//!
//! Strictly `#![forbid(unsafe_code)]`: holds `daemon.lock` across the entire replay, wires
//! `MirroredCheckpointFs`, applies configured transforms (incl. PII `transform.privacy`),
//! clears stale fingerprints/checksums, and persists `replay_index.json` per table.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::process::ExitCode;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    acquire_daemon_lock_and_probe_fjall, enforce_job_new_column_guard_on_ckpt,
    invalidate_table_fingerprint_state, open_job_checkpoint_store, table_needs_transform,
};
use deltaring_connector::{
    commit_changelog_epoch_with_hooks, json_payloads_to_typed_replay_batch, read_dlq_records,
    BatchTransformStage, ChangelogBatch, ConnectorError, DlqRecordRow, DlqReplayIndex,
    JobConnectorHost, JobSpec, PersistedSyncCheckpoint, ReadMode, SinkCapabilities,
    SyncCheckpointStore, SyncFaultHook, SyncIronLedger, SyncPhase, SyncRunnerConfig, TableId,
    TableSpec, TableSyncProgress, TransactionalTableSink, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};
use serde::Serialize;

use crate::cli_ops::DlqReplayArgs;
use crate::dlq_replay_resolve::{
    ensure_dlq_replay_table_not_stateful, resolve_replay_source, validate_dlq_replay_job,
};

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

pub(crate) fn safe_dlq_replay_write_mode(
    configured: &WriteMode,
    pk_columns: &[String],
    sink_caps: SinkCapabilities,
) -> WriteMode {
    match configured {
        WriteMode::OverwriteTable | WriteMode::OverwritePartition(_) => {
            if !pk_columns.is_empty() && sink_caps.supports_upsert {
                WriteMode::Upsert
            } else {
                WriteMode::Append
            }
        }
        other => other.clone(),
    }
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

pub(crate) fn build_replay_decode_schema(src_schema: &Schema, sink_schema: &Schema) -> SchemaRef {
    let mut fields: Vec<Field> = src_schema.fields().iter().map(|f| (**f).clone()).collect();
    for sf in sink_schema.fields() {
        if !fields.iter().any(|f| f.name().eq_ignore_ascii_case(sf.name())) {
            fields.push(
                Field::new(sf.name(), sf.data_type().clone(), true)
                    .with_metadata(sf.metadata().clone()),
            );
        }
    }
    Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()))
}

#[allow(clippy::too_many_arguments)]
fn build_replay_transform_and_eff_spec(
    spec: &JobSpec,
    host: &mut dyn JobConnectorHost,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut impl SyncCheckpointStore,
    src_tid: &TableId,
    probe_tbl: &TableSpec,
    target_tid: &TableId,
    ord: u32,
) -> Result<(Option<Box<dyn BatchTransformStage>>, TableSpec), ConnectorError> {
    ensure_dlq_replay_table_not_stateful(spec, host, src_tid, probe_tbl, ord)?;
    let mut tr = if let Some(ref p_spec) = privacy_replay_spec(spec, src_tid) {
        host.build_table_transform(p_spec, probe_tbl, ord)?
    } else {
        None
    };
    if enforce_job_new_column_guard_on_ckpt(
        spec,
        src_tid,
        probe_tbl.schema.as_ref(),
        ckpt,
        tr.as_mut(),
    )? {
        ckpt_store.save(ckpt)?;
    }
    let mut eff_spec = match tr.as_deref_mut() {
        Some(t) => t.output_table_spec(probe_tbl)?,
        None => probe_tbl.clone(),
    };
    eff_spec.id = target_tid.clone();
    Ok((tr, eff_spec))
}

fn map_job_err(spec: &JobSpec, e: ConnectorError) -> (String, u8) {
    let je = map_connector_err(spec, e);
    (je.to_string(), je.exit_code)
}

pub(crate) fn cmd_dlq_replay(args: &DlqReplayArgs) -> ExitCode {
    match run_dlq_replay(args) {
        Ok(code) => code,
        Err((msg, exit_code)) => {
            eprintln!("error: {msg}");
            ExitCode::from(exit_code)
        }
    }
}

fn run_dlq_replay(args: &DlqReplayArgs) -> Result<ExitCode, (String, u8)> {
    let bundle = load_job_bundle(&args.job).map_err(|e| (e.to_string(), e.exit_code))?;
    let spec = &bundle.spec;
    validate_dlq_replay_job(spec).map_err(|e| map_job_err(spec, e))?;
    let _daemon_lock = acquire_daemon_lock_and_probe_fjall(&spec.state.checkpoint_dir)
        .map_err(|e| map_job_err(spec, e))?;
    let dlq_dir = spec.state.resolved_dlq_dir();
    let mut replay_idx = DlqReplayIndex::load(&dlq_dir).map_err(|e| (e.to_string(), 1))?;

    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut table_mark_pairs: BTreeMap<String, BTreeSet<(u32, u64)>> = BTreeMap::new();
    let mut skipped = 0u64;

    if let Some(ref in_path) = args.input {
        let raw = fs::read_to_string(in_path)
            .map_err(|e| (format!("read --input '{}': {e}", in_path.display()), 1))?;
        for line in raw.lines().filter(|l| !l.trim().is_empty()) {
            if let Ok(rec) = serde_json::from_str::<DlqRecordRow>(line) {
                grouped.entry(rec.table_name).or_default().push(rec.raw_payload);
            } else if let Some(ref tbl) = args.table {
                grouped.entry(tbl.clone()).or_default().push(line.to_string());
            } else {
                return Err(("plain JSONL `--input` requires `--table <ns.name>`".into(), 2));
            }
        }
    } else {
        let records = read_dlq_records(
            &dlq_dir, args.table.as_deref(), args.from_epoch, args.to_epoch, None,
        )
        .map_err(|e| (e.to_string(), 1))?;
        for r in records {
            if !args.force && replay_idx.replayed_epochs.contains(&(r.table_ord, r.epoch_id)) {
                skipped += 1;
                continue;
            }
            table_mark_pairs.entry(r.table_name.clone()).or_default().insert((r.table_ord, r.epoch_id));
            grouped.entry(r.table_name).or_default().push(r.raw_payload);
        }
    }

    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm);
    let pipeline_id = spec.resolved_pipeline_id();
    let write_mode = spec.write_mode.parse_write_mode().map_err(|e| (e.to_string(), 2))?;
    let mut ckpt_store = open_job_checkpoint_store(spec, &mut host)
        .map_err(|e| (format!("open checkpoint store: {}", map_connector_err(spec, e)), 1))?;
    let mut ckpt = ckpt_store
        .load()
        .map_err(|e| (format!("load checkpoint: {e}"), 1))?
        .unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });

    let (mut total_replayed, mut total_dlq, mut tables_done) = (0u64, 0u64, 0usize);
    let mut src_opt = host.open_batch_source(&spec.source, pipeline_id).ok();

    for (tbl_name, payloads) in grouped {
        if payloads.is_empty() {
            continue;
        }
        let (src_tid, src_spec_opt) = resolve_replay_source(spec, &ckpt, &tbl_name, src_opt.as_mut())
            .map_err(|e| map_job_err(spec, e))?;
        let target_tid = spec.sink.target_table_for(&src_tid);
        let target_key = target_tid.canonical_key();
        let ord = ckpt.allocate_table_ordinal(&target_key);
        let (mut sink, sink_spec, probe_tbl, mut transform) = if let Some(probe_tbl) = src_spec_opt {
            let (tr, eff_spec) = build_replay_transform_and_eff_spec(
                spec, &mut host, &mut ckpt, &mut ckpt_store, &src_tid, &probe_tbl, &target_tid, ord,
            )
            .map_err(|e| map_job_err(spec, e))?;
            let mut sink = host
                .open_table_sink(&spec.sink, &target_tid, &eff_spec.pk_columns, pipeline_id)
                .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?;
            let sink_spec = sink
                .inspect_table(&target_tid)
                .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?
                .unwrap_or(eff_spec);
            (sink, sink_spec, probe_tbl, tr)
        } else {
            let mut sink = host
                .open_table_sink(&spec.sink, &target_tid, &[], pipeline_id)
                .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?;
            let existing = sink
                .inspect_table(&target_tid)
                .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?
                .ok_or_else(|| (format!("cannot infer schema for DLQ replay table '{tbl_name}'"), 1))?;
            let probe_tbl = TableSpec::new(src_tid.clone(), existing.schema.clone(), existing.pk_columns.clone());
            let (tr, eff_spec) = build_replay_transform_and_eff_spec(
                spec, &mut host, &mut ckpt, &mut ckpt_store, &src_tid, &probe_tbl, &target_tid, ord,
            )
            .map_err(|e| map_job_err(spec, e))?;
            if !eff_spec.pk_columns.is_empty() {
                sink = host
                    .open_table_sink(&spec.sink, &target_tid, &eff_spec.pk_columns, pipeline_id)
                    .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?;
            }
            (sink, existing, probe_tbl, tr)
        };
        let sink_caps = TransactionalTableSink::capabilities(&*sink);
        let eff_write_mode = safe_dlq_replay_write_mode(&write_mode, &sink_spec.pk_columns, sink_caps);

        let decode_schema = build_replay_decode_schema(probe_tbl.schema.as_ref(), sink_spec.schema.as_ref());
        let (rb, dlq_mask, dlq_entries) =
            json_payloads_to_typed_replay_batch(&payloads, &decode_schema).map_err(|e| (e.to_string(), 1))?;
        let env = build_replay_frame_envelope(pipeline_id, ord, ckpt.committed_epoch + 1, rb.num_rows());
        let mut db = DeltaBatch::try_new(env, rb, dlq_mask, None).map_err(|e| (e.to_string(), 1))?;
        db.dlq_entries = dlq_entries;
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
        invalidate_table_fingerprint_state(
            &spec.state.checkpoint_dir, ord, spec.reconcile.vnode_buckets, None,
        )
        .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?;
        ckpt.table_numeric_checksums.remove(&target_key);

        let (delta_ledger, dlqs) = commit_changelog_epoch_with_hooks(
            &[cb], &sink_spec, &mut *sink, &mut ckpt, &mut ckpt_store, eff_write_mode, prog,
            &cfg, transform.as_deref_mut(), None,
        )
        .map_err(|e| (map_connector_err(spec, e).to_string(), 1))?;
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
                    replay_idx
                        .save(&dlq_dir)
                        .map_err(|e| (format!("failed to save DLQ replay index: {}", map_connector_err(spec, e)), 1))?;
                }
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
    Ok(if total_dlq == 0 && report.ledger_balanced {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dlq_replay_resolve::resolve_replay_source_table_id;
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
        use deltaring_connector::CommitGuarantee;
        let pks = vec!["id".to_string()];
        let caps = |supports_upsert| SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert,
            supports_delete_by_key: supports_upsert,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        };
        let caps_upsert = caps(true);
        let caps_append_only = caps(false);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwriteTable, &pks, caps_upsert), WriteMode::Upsert);
        assert_eq!(
            safe_dlq_replay_write_mode(&WriteMode::OverwritePartition("2026-01".into()), &pks, caps_upsert),
            WriteMode::Upsert
        );
        assert_eq!(
            safe_dlq_replay_write_mode(&WriteMode::OverwriteTable, &pks, caps_append_only),
            WriteMode::Append
        );
        assert_eq!(
            safe_dlq_replay_write_mode(&WriteMode::OverwritePartition("2026-01".into()), &pks, caps_append_only),
            WriteMode::Append
        );
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::OverwriteTable, &[], caps_upsert), WriteMode::Append);
        assert_eq!(
            safe_dlq_replay_write_mode(&WriteMode::OverwritePartition("2026-01".into()), &[], caps_upsert),
            WriteMode::Append
        );
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::Upsert, &pks, caps_upsert), WriteMode::Upsert);
        assert_eq!(safe_dlq_replay_write_mode(&WriteMode::Append, &[], caps_append_only), WriteMode::Append);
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

    #[test]
    fn r12_p0_4_dlq_replay_rejects_join_route_ring_manifest_and_stateful_transform() {
        use arrow_schema::{DataType, Field, Schema, TimeUnit};
        use deltaring_connector::ConnectorError;
        use deltaring_state::ScopedTempDir;
        use std::sync::Arc;

        let dir = ScopedTempDir::new("r12_p0_4_dlq_guards");
        let ckpt_str = dir.path().to_string_lossy().replace('\\', "/");

        // 1) join_route rejected upfront
        let join_yaml = format!(
            "version: 1\nname: dlq_join_rej\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: s\n  publication: p\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  join_route:\n    tables: [orders, users]\n    target_table: joined\n  sql: \"SELECT o.id FROM orders o JOIN users u ON o.id = u.id\"\n\
             state:\n  checkpoint_dir: \"{ckpt_str}\"\n"
        );
        let join_spec = parse_job_yaml_expanded(&join_yaml).unwrap();
        let err_join = validate_dlq_replay_job(&join_spec).unwrap_err();
        assert!(matches!(err_join, ConnectorError::PreflightRejected(_)), "got {err_join}");

        // 2) Existing ring/t{ord}/manifest.json rejected even if YAML has no transform
        let plain_yaml = format!(
            "version: 1\nname: dlq_ring_manifest\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             state:\n  checkpoint_dir: \"{ckpt_str}\"\n"
        );
        let plain_spec = parse_job_yaml_expanded(&plain_yaml).unwrap();
        let mut host = DefaultJobHost::new(None, None);
        let tid = TableId::new("public", "ticks");
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), false),
            Field::new("vol", DataType::Float64, false),
        ]));
        let tspec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["sym".into()]);
        // Without ring manifest -> allowed
        ensure_dlq_replay_table_not_stateful(&plain_spec, &mut host, &tid, &tspec, 1).unwrap();
        // With ring/t1/manifest.json -> rejected!
        let ring_dir = dir.path().join("ring").join("t1");
        fs::create_dir_all(&ring_dir).unwrap();
        fs::write(ring_dir.join("manifest.json"), b"{}").unwrap();
        let err_ring = ensure_dlq_replay_table_not_stateful(&plain_spec, &mut host, &tid, &tspec, 1).unwrap_err();
        assert!(matches!(err_ring, ConnectorError::PreflightRejected(_)), "got {err_ring}");

        // 3) Stateful transform.sql (TUMBLE) rejected even before ring manifest exists; sibling table allowed!
        let win_yaml = format!(
            "version: 1\nname: dlq_stateful_sql\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  table: public.ticks\n  sql: \"SELECT sym, TUMBLE(ts, INTERVAL '1 minute') AS window_start, SUM(vol) AS total_vol FROM ticks GROUP BY sym, TUMBLE(ts, INTERVAL '1 minute')\"\n\
             state:\n  checkpoint_dir: \"{ckpt_str}\"\n"
        );
        let win_spec = parse_job_yaml_expanded(&win_yaml).unwrap();
        let err_win = ensure_dlq_replay_table_not_stateful(&win_spec, &mut host, &tid, &tspec, 2).unwrap_err();
        assert!(
            matches!(&err_win, ConnectorError::PreflightRejected(m) if m.contains("stateful/checkpoint-backed")),
            "expected stateful rejection, got {err_win}"
        );

        let sibling_tid = TableId::new("public", "users");
        let sibling_spec = TableSpec::new(sibling_tid.clone(), schema, vec!["sym".into()]);
        ensure_dlq_replay_table_not_stateful(&win_spec, &mut host, &sibling_tid, &sibling_spec, 3)
            .expect("unrelated sibling table without stateful transform MUST still be allowed");
    }
}
