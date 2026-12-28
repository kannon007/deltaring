//! Commercial C3 Production Snapshot Fork Replay & Shadow Diff Orchestrator (`shadow_diff`).
//!
//! ZERO L0/L1 edits: runs baseline vs candidate over isolated forked snapshots and identical
//! sample batches with **0 prod sink writes**, **0 external HTTP calls**, and **0 prod mutation**.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use deltaring_core::{normalize_schema_to_views, DlqErrorCode};
use deltaring_state::ScopedTempDir;

use crate::job::JobSpec;
use crate::lowering::lower_epoch_batches_with_kinds;
use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec, WriteMode};
use crate::runner::c2_guard::{
    enforce_job_new_column_guard_readonly, read_persisted_baselines_readonly,
};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::coercion::align_batch_to_sink_spec_with_meta;
use crate::runner::dlq_store::dlq_error_code_name;
use crate::runner::dry_run::sink_capabilities_for_config;
use crate::runner::epoch_writer::dispatch_lowered_to_sink;
use crate::runner::job_runner::JobConnectorHost;
use crate::runner::job_stream_init::reject_join_route;
use crate::runner::resource_guard::sample_process_rss_and_limit;
use crate::runner::ring_stage::{combine_ring_and_sink_ledgers, BatchTransformStage};
use crate::runner::shadow_fork::ShadowForkEnv;
use crate::runner::shadow_report::{
    compare_numeric_stats, ChangedKeySample, ShadowDiffReport, ShadowGuarantees,
    ShadowPerfComparison, ShadowSchemaDiff,
};
use crate::runner::shadow_sample::load_shadow_samples;
use crate::runner::shadow_sink::{ShadowDiffSink, DEFAULT_SHADOW_MAX_TRACKED_KEYS};
use crate::schema_planner::{normalize_table_spec, CasePolicy};
use crate::sink_api::TransactionalTableSink;

#[derive(Clone, Debug)]
pub struct ShadowDiffOptions {
    pub snapshot_dir: Option<PathBuf>,
    pub sample_source: Option<PathBuf>,
    pub callout_cache: Option<PathBuf>,
    pub table_filter: Option<String>,
    pub pk_override: Option<Vec<String>>,
    pub limit: usize,
    pub max_samples: usize,
    pub allow_cold_candidate: bool,
    pub allow_live_snapshot_copy: bool,
}

impl Default for ShadowDiffOptions {
    fn default() -> Self {
        Self {
            snapshot_dir: None, sample_source: None, callout_cache: None, table_filter: None,
            pk_override: None, limit: 10_000, max_samples: 50,
            allow_cold_candidate: false, allow_live_snapshot_copy: false,
        }
    }
}

struct ShadowArmSetup {
    stage: Option<Box<dyn BatchTransformStage>>,
    sink_spec: TableSpec,
    sink_caps: crate::model::SinkCapabilities,
    write_mode: WriteMode,
    run_epoch: u64,
    recovered_wm: i64,
    cold_started: bool,
    _cold_dir: Option<ScopedTempDir>,
}

struct ShadowArmOutcome {
    sink: ShadowDiffSink,
    ledger: SyncIronLedger,
    dlq_rows: u64,
    dlq_codes: BTreeMap<String, u64>,
    elapsed_ms: u64,
    rss_bytes: Option<u64>,
}

/// Runs isolated read-only baseline vs candidate shadow replay and computes the diff report.
pub fn run_shadow_diff(
    baseline: &JobSpec, candidate: &JobSpec,
    baseline_host: &mut dyn JobConnectorHost, candidate_host: &mut dyn JobConnectorHost,
    opts: &ShadowDiffOptions,
) -> Result<ShadowDiffReport, ConnectorError> {
    baseline.validate()?;
    candidate.validate()?;
    reject_join_route("shadow-diff", baseline)?;
    reject_join_route("shadow-diff", candidate)?;

    let fork = ShadowForkEnv::create(opts.snapshot_dir.as_deref(), opts.allow_live_snapshot_copy)?;
    let (source_spec, sample_batches) = load_shadow_samples(
        baseline, baseline_host, opts.sample_source.as_deref(),
        opts.table_filter.as_deref(), opts.pk_override.as_deref(), opts.limit,
    )?;
    let sample_rows: usize = sample_batches.iter().map(|b| b.batch.num_rows()).sum();
    let target_tbl = baseline.sink.target_table_for(&source_spec.id);
    let (table_ord, base_table_epoch) = resolve_table_ord_and_epoch(&fork, &target_tbl);

    let load_bl = |fork_dir: &std::path::Path, src_dir: &std::path::Path| {
        let dir = if fork_dir.join("sync_manifest.json").is_file() { fork_dir } else { src_dir };
        read_persisted_baselines_readonly(dir, None)
    };
    let base_baselines = load_bl(fork.baseline_dir.path(), &baseline.state.checkpoint_dir)?;
    let mut cand_baselines = load_bl(fork.candidate_dir.path(), &candidate.state.checkpoint_dir)?;
    if cand_baselines.is_empty() && !fork.candidate_dir.join("sync_manifest.json").is_file() {
        cand_baselines = base_baselines.clone();
    }

    let mut base_spec = baseline.clone();
    base_spec.state.checkpoint_dir = fork.baseline_dir.path().to_path_buf();
    base_spec.state.checkpoint_mirror = None;
    let mut cand_spec = candidate.clone();
    cand_spec.state.checkpoint_dir = fork.candidate_dir.path().to_path_buf();
    cand_spec.state.checkpoint_mirror = None;

    let mut base_arm = prepare_arm(&base_spec, baseline_host, &source_spec, &target_tbl, table_ord, base_table_epoch, fork.base_watermark_ts, &base_baselines, false)?;
    let mut cand_arm = prepare_arm(&cand_spec, candidate_host, &source_spec, &target_tbl, table_ord, base_table_epoch, fork.base_watermark_ts, &cand_baselines, opts.allow_cold_candidate)?;

    let (schema_diff, common_cols) = compute_schema_diff(&base_arm.sink_spec, &cand_arm.sink_spec);
    let base_out = execute_arm(&mut base_arm, &source_spec.id, &sample_batches, &common_cols)?;
    let cand_out = execute_arm(&mut cand_arm, &source_spec.id, &sample_batches, &common_cols)?;

    Ok(build_report(
        baseline, candidate, &source_spec.id, sample_rows,
        base_table_epoch.max(fork.base_committed_epoch), cand_arm.cold_started,
        schema_diff, &base_out, &cand_out, opts.max_samples.max(1),
    ))
}

#[allow(clippy::too_many_arguments)]
fn prepare_arm(
    spec: &JobSpec, host: &mut dyn JobConnectorHost, source_spec: &TableSpec, target_tbl: &TableId,
    table_ord: u32, base_table_epoch: u64, fork_wm: i64,
    persisted_baselines: &BTreeMap<String, Vec<String>>, allow_cold: bool,
) -> Result<ShadowArmSetup, ConnectorError> {
    let mut stage = host.build_table_transform(spec, source_spec, table_ord)?;
    let mut cold_started = false;
    let mut cold_dir = None;
    let mut eff_base_epoch = base_table_epoch;

    if let Some(ref mut tr) = stage {
        if eff_base_epoch == 0 {
            eff_base_epoch = tr.checkpoint_committed_epoch()?;
        }
        if eff_base_epoch > 0 && tr.is_stateful() {
            if let Err(err) = tr.preflight_upgrade_compat() {
                if !allow_cold {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "candidate snapshot upgrade preflight failed: {err}; pass --allow-cold-candidate to run candidate cold"
                    )));
                }
                let fresh = ScopedTempDir::new("shadow_diff_cold_cand");
                let mut cold_spec = spec.clone();
                cold_spec.state.checkpoint_dir = fresh.path().to_path_buf();
                cold_spec.state.checkpoint_mirror = None;
                stage = host.build_table_transform(&cold_spec, source_spec, table_ord)?;
                cold_started = true;
                eff_base_epoch = 0;
                cold_dir = Some(fresh);
            } else {
                tr.reconcile_on_startup(eff_base_epoch)?;
            }
        }
    }
    enforce_job_new_column_guard_readonly(
        spec, &source_spec.id, source_spec.schema.as_ref(), persisted_baselines, stage.as_mut(),
    )?;

    let eff_src = match stage.as_deref_mut() {
        Some(tr) => tr.output_table_spec(source_spec)?,
        None => source_spec.clone(),
    };
    let sink_caps = sink_capabilities_for_config(&spec.sink, !eff_src.pk_columns.is_empty());
    let sink_spec = if sink_caps.case_sensitive_identifiers {
        TableSpec::new(target_tbl.clone(), eff_src.schema, eff_src.pk_columns)
    } else {
        let norm = normalize_table_spec(&eff_src, CasePolicy::Lowercase, false)?;
        TableSpec::new(target_tbl.clone(), norm.schema, norm.pk_columns)
    };
    let mut write_mode = spec.write_mode.parse_write_mode()?;
    if sink_spec.pk_columns.is_empty() && write_mode == WriteMode::Upsert && !sink_caps.supports_upsert {
        write_mode = WriteMode::Append;
    }
    let stage_wm = stage.as_deref().map_or(i64::MIN, BatchTransformStage::current_watermark_ts);
    let recovered_wm = if cold_started { i64::MIN } else { fork_wm.max(stage_wm) };
    Ok(ShadowArmSetup {
        stage, sink_spec, sink_caps, write_mode,
        run_epoch: eff_base_epoch.saturating_add(1), recovered_wm, cold_started, _cold_dir: cold_dir,
    })
}

fn execute_arm(
    arm: &mut ShadowArmSetup,
    source_table: &TableId,
    samples: &[ChangelogBatch],
    common_cols: &[String],
) -> Result<ShadowArmOutcome, ConnectorError> {
    let t0 = Instant::now();
    let mut sink = ShadowDiffSink::try_new(
        arm.sink_spec.clone(), arm.sink_caps, common_cols.to_vec(), DEFAULT_SHADOW_MAX_TRACKED_KEYS,
    )?;

    let clamped: Vec<ChangelogBatch> = samples
        .iter()
        .map(|cb| {
            let mut next = cb.clone();
            if arm.recovered_wm > i64::MIN {
                next.batch.envelope.watermark_ts = next.batch.envelope.watermark_ts.max(arm.recovered_wm);
            }
            next
        })
        .collect();

    let (mut dlq_rows, mut dlq_codes) = (0u64, BTreeMap::new());
    let mut ring_ledger = None;
    let transformed_storage: Vec<ChangelogBatch>;
    let eff_batches: &[ChangelogBatch] = if let Some(ref mut tr) = arm.stage {
        let out = tr.transform_and_stage_epoch(source_table, arm.run_epoch, &clamped)?;
        for (bi, db) in out.dlq_batches.iter().enumerate() {
            for r in 0..db.num_rows() {
                let code = out.dlq_codes.get(bi).and_then(|v| v.get(r)).copied().unwrap_or(DlqErrorCode::WasmTrap);
                *dlq_codes.entry(dlq_error_code_name(code).into()).or_insert(0) += 1;
                dlq_rows += 1;
            }
        }
        if let Some(sr) = out.staged_ring { let _ = tr.abort_staged_epoch(sr); }
        ring_ledger = Some(out.ring_ledger);
        transformed_storage = out.batches;
        &transformed_storage
    } else {
        &clamped
    };

    let mut raw_in = 0u64;
    let mut aligned_qbs = Vec::with_capacity(eff_batches.len());
    for cb in eff_batches {
        raw_in += cb.batch.num_rows() as u64;
        let (aqb, dlq_meta) = align_batch_to_sink_spec_with_meta(
            &cb.batch, &arm.sink_spec, None, arm.sink_caps.case_sensitive_identifiers,
        )?;
        if let Some((drb, codes, _)) = dlq_meta {
            for &code in codes.iter().take(drb.num_rows()) {
                *dlq_codes.entry(dlq_error_code_name(code).into()).or_insert(0) += 1;
                dlq_rows += 1;
            }
        }
        aligned_qbs.push((aqb, cb.row_kinds.as_deref()));
    }
    let pairs: Vec<_> = aligned_qbs.iter().map(|(q, k)| (q, *k)).collect();
    let lowered = lower_epoch_batches_with_kinds(&pairs, &arm.sink_spec.pk_columns, &arm.write_mode, arm.sink_caps)?;
    let mut sink_ledger = SyncIronLedger::default();
    sink_ledger.absorb_lowering(raw_in, &lowered.ledger)?;
    let ledger = match ring_ledger {
        Some(ref rl) => combine_ring_and_sink_ledgers(rl, &sink_ledger)?,
        None => sink_ledger,
    };

    let label = format!("shadow_e{}", arm.run_epoch);
    sink.begin_epoch(&label, arm.run_epoch, arm.write_mode.clone())?;
    dispatch_lowered_to_sink(&mut sink, &lowered, &arm.sink_spec, &arm.write_mode, arm.run_epoch)?;
    let tok = sink.prepare_epoch(&label, arm.run_epoch)?;
    let _ = sink.commit_epoch(&tok)?;
    let (rss_bytes, _) = sample_process_rss_and_limit();
    Ok(ShadowArmOutcome { sink, ledger, dlq_rows, dlq_codes, elapsed_ms: t0.elapsed().as_millis() as u64, rss_bytes })
}

fn resolve_table_ord_and_epoch(fork: &ShadowForkEnv, target_tbl: &TableId) -> (u32, u64) {
    let key = target_tbl.canonical_key();
    if let Some(&ord) = fork.table_ordinals.get(&key) {
        return (ord, fork.table_epochs.get(&key).copied().unwrap_or(0));
    }
    if fork.table_ordinals.len() == 1 {
        let (k, &ord) = fork.table_ordinals.iter().next().expect("len 1");
        return (ord, fork.table_epochs.get(k).copied().unwrap_or(0));
    }
    (1, 0)
}

fn compute_schema_diff(base: &TableSpec, cand: &TableSpec) -> (ShadowSchemaDiff, Vec<String>) {
    let b_schema = normalize_schema_to_views(&base.schema);
    let c_schema = normalize_schema_to_views(&cand.schema);
    let b_map: BTreeMap<_, _> = b_schema.fields().iter().map(|f| (f.name().as_str(), f.data_type())).collect();
    let c_map: BTreeMap<_, _> = c_schema.fields().iter().map(|f| (f.name().as_str(), f.data_type())).collect();
    let mut diff = ShadowSchemaDiff::default();
    let mut common = Vec::new();
    for (k, cdt) in &c_map {
        match b_map.get(k) {
            None => diff.added_columns.push((*k).to_string()),
            Some(bdt) if bdt == cdt => common.push((*k).to_string()),
            Some(bdt) => diff.type_changes.push(format!("{k}: {bdt:?} -> {cdt:?}")),
        }
    }
    for k in b_map.keys() {
        if !c_map.contains_key(k) { diff.removed_columns.push((*k).to_string()); }
    }
    (diff, common)
}

#[allow(clippy::too_many_arguments)]
fn build_report(
    baseline: &JobSpec,
    candidate: &JobSpec,
    table: &TableId,
    sample_rows: usize,
    base_epoch: u64,
    candidate_cold_start: bool,
    schema_diff: ShadowSchemaDiff,
    base_out: &ShadowArmOutcome,
    cand_out: &ShadowArmOutcome,
    max_samples: usize,
) -> ShadowDiffReport {
    let (mut added_cnt, mut removed_cnt, mut changed_cnt, mut common_changed_cnt) = (0u64, 0u64, 0u64, 0u64);
    let (mut added_samples, mut removed_samples, mut changed_samples) = (Vec::new(), Vec::new(), Vec::new());

    if base_out.sink.key_diff_mode() == "primary_key" && cand_out.sink.key_diff_mode() == "primary_key" {
        let (bk, ck) = (base_out.sink.tracked_keys(), cand_out.sink.tracked_keys());
        for (k, bv) in bk {
            match ck.get(k) {
                None => {
                    removed_cnt += 1;
                    if removed_samples.len() < max_samples { removed_samples.push(bv.pk_display.clone()); }
                }
                Some(cv) if bv.all_cols_hash != cv.all_cols_hash || bv.net_weight != cv.net_weight => {
                    changed_cnt += 1;
                    let cc = bv.common_cols_hash != cv.common_cols_hash || bv.net_weight != cv.net_weight;
                    if cc { common_changed_cnt += 1; }
                    if changed_samples.len() < max_samples {
                        changed_samples.push(ChangedKeySample {
                            key: bv.pk_display.clone(), common_cols_changed: cc,
                            baseline_json: bv.sample_json.clone(), candidate_json: cv.sample_json.clone(),
                        });
                    }
                }
                Some(_) => {}
            }
        }
        for (k, cv) in ck {
            if !bk.contains_key(k) {
                added_cnt += 1;
                if added_samples.len() < max_samples { added_samples.push(cv.pk_display.clone()); }
            }
        }
    }

    let drifted_buckets: Vec<u16> = match (base_out.sink.fingerprint(), cand_out.sink.fingerprint()) {
        (Some(bf), Some(cf)) => bf.diff_drifted_vnodes(cf).unwrap_or_default(),
        _ => Vec::new(),
    };
    let numeric_drifts = compare_numeric_stats(base_out.sink.numeric_stats(), cand_out.sink.numeric_stats());
    let row_delta = cand_out.sink.row_count() as i64 - base_out.sink.row_count() as i64;
    let dlq_delta = cand_out.dlq_rows as i64 - base_out.dlq_rows as i64;
    let schema_same = schema_diff.added_columns.is_empty()
        && schema_diff.removed_columns.is_empty()
        && schema_diff.type_changes.is_empty();
    let identical = row_delta == 0 && added_cnt == 0 && removed_cnt == 0 && changed_cnt == 0
        && drifted_buckets.is_empty() && schema_same && dlq_delta == 0
        && base_out.dlq_codes == cand_out.dlq_codes
        && base_out.ledger.sink_committed_rows == cand_out.ledger.sink_committed_rows
        && base_out.ledger.filtered_rows == cand_out.ledger.filtered_rows
        && numeric_drifts.iter().all(|d| !d.has_drift);
    let key_diff_mode = if base_out.sink.key_diff_mode() == "primary_key" && cand_out.sink.key_diff_mode() == "primary_key" {
        "primary_key"
    } else {
        "multiset_hash"
    };
    let ledgers_balanced = base_out.ledger.verify_conservation().is_ok()
        && cand_out.ledger.verify_conservation().is_ok();

    ShadowDiffReport {
        baseline_job: baseline.name.clone(), candidate_job: candidate.name.clone(), identical,
        key_diff_mode: key_diff_mode.into(), table: table.qualified_name(), sample_rows, base_epoch,
        candidate_cold_start, row_count_baseline: base_out.sink.row_count(),
        row_count_candidate: cand_out.sink.row_count(), row_count_delta: row_delta,
        added_keys_count: added_cnt, removed_keys_count: removed_cnt, changed_keys_count: changed_cnt,
        common_cols_changed_count: common_changed_cnt,
        keys_truncated: base_out.sink.keys_truncated() || cand_out.sink.keys_truncated(),
        drifted_vnode_buckets_count: drifted_buckets.len(),
        drifted_vnode_buckets_sample: drifted_buckets.into_iter().take(max_samples).collect(),
        added_key_samples: added_samples, removed_key_samples: removed_samples,
        changed_key_samples: changed_samples, schema_diff, numeric_drifts,
        dlq_baseline: base_out.dlq_rows, dlq_candidate: cand_out.dlq_rows, dlq_delta,
        dlq_codes_baseline: base_out.dlq_codes.clone(), dlq_codes_candidate: cand_out.dlq_codes.clone(),
        baseline_ledger: base_out.ledger.clone(), candidate_ledger: cand_out.ledger.clone(),
        ledgers_balanced,
        perf: ShadowPerfComparison {
            baseline_elapsed_ms: base_out.elapsed_ms, candidate_elapsed_ms: cand_out.elapsed_ms,
            baseline_rss_bytes: base_out.rss_bytes, candidate_rss_bytes: cand_out.rss_bytes,
        },
        guarantees: ShadowGuarantees { prod_sink_writes: 0, external_http_calls: 0, snapshot_mutated: false },
    }
}
