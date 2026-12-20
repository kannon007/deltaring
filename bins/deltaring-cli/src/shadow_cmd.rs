//! Commercial `C3` CLI Subcommand (`deltaring shadow-diff`).
//!
//! Strictly `#![forbid(unsafe_code)]`: loads baseline & candidate job specs, resolves optional
//! `callout_l0.bin` replay cache, mounts `DefaultJobHost::with_shadow_replay(...)` (guaranteeing
//! `external_http_calls == 0` and `prod_sink_writes == 0`), executes `run_shadow_diff`, renders
//! `json` or `text` output (optional `--out`), and exits `3` on drift when `--fail-on-diff` is set.

#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use deltaring_connector::{
    redact_secrets, resolve_callout_cache_path, run_shadow_diff, ShadowDiffOptions,
    ShadowDiffReport,
};
use deltaringd::{load_job_bundle, map_connector_err, DefaultJobHost};

use crate::cli::{next_flag_val, Command};

pub const EXIT_CODE_SHADOW_DIFF: u8 = 3;

#[derive(Debug)]
pub struct ShadowDiffArgs {
    pub baseline: PathBuf,
    pub candidate: PathBuf,
    pub snapshot_dir: Option<PathBuf>,
    pub sample_source: Option<PathBuf>,
    pub callout_cache: Option<PathBuf>,
    pub table: Option<String>,
    pub pk: Option<Vec<String>>,
    pub limit: usize,
    pub max_samples: usize,
    pub allow_cold_candidate: bool,
    pub allow_live_snapshot_copy: bool,
    pub format_json: bool,
    pub out: Option<PathBuf>,
    pub fail_on_diff: bool,
}

pub fn parse_shadow_diff(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let (mut baseline, mut candidate) = (None, None);
    let (mut snapshot_dir, mut sample_source, mut callout_cache) = (None, None, None);
    let (mut table, mut pk, mut out) = (None, None, None);
    let (mut limit, mut max_samples) = (10_000usize, 50usize);
    let (mut allow_cold, mut allow_live, mut format_json, mut fail_on_diff) = (false, false, false, false);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--baseline" | "--old" => baseline = Some(PathBuf::from(next_flag_val(&mut iter, "--baseline")?)),
            "--candidate" | "--new" => candidate = Some(PathBuf::from(next_flag_val(&mut iter, "--candidate")?)),
            "--snapshot-dir" => snapshot_dir = Some(PathBuf::from(next_flag_val(&mut iter, "--snapshot-dir")?)),
            "--sample-source" => sample_source = Some(PathBuf::from(next_flag_val(&mut iter, "--sample-source")?)),
            "--callout-cache" => callout_cache = Some(PathBuf::from(next_flag_val(&mut iter, "--callout-cache")?)),
            "--table" => table = Some(next_flag_val(&mut iter, "--table")?),
            "--pk" => {
                let raw = next_flag_val(&mut iter, "--pk")?;
                let cols: Vec<String> = raw.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
                if cols.is_empty() {
                    return Err("`--pk` requires at least one column name".into());
                }
                pk = Some(cols);
            }
            "--limit" => {
                let raw = next_flag_val(&mut iter, "--limit")?;
                limit = raw.parse::<usize>().map_err(|_| format!("invalid --limit '{raw}'"))?;
                if limit == 0 { return Err("`--limit` must be >= 1".into()); }
            }
            "--max-samples" => {
                let raw = next_flag_val(&mut iter, "--max-samples")?;
                max_samples = raw.parse::<usize>().map_err(|_| format!("invalid --max-samples '{raw}'"))?;
                if max_samples == 0 { return Err("`--max-samples` must be >= 1".into()); }
            }
            "--allow-cold-candidate" => allow_cold = true,
            "--allow-live-snapshot-copy" => allow_live = true,
            "--json" => format_json = true,
            "--format" => match next_flag_val(&mut iter, "--format")?.as_str() {
                "json" => format_json = true,
                "text" => format_json = false,
                other => return Err(format!("invalid --format '{other}' (expected json|text)")),
            },
            "--out" | "-o" => out = Some(PathBuf::from(next_flag_val(&mut iter, "--out")?)),
            "--fail-on-diff" => fail_on_diff = true,
            "-h" | "--help" => return Ok(Command::Help),
            other => return Err(format!("unexpected argument for `shadow-diff`: '{other}'")),
        }
    }
    let baseline = baseline.ok_or_else(|| "`shadow-diff` requires `--baseline <OLD.yaml>`".to_string())?;
    let candidate = candidate.ok_or_else(|| "`shadow-diff` requires `--candidate <NEW.yaml>`".to_string())?;
    Ok(Command::ShadowDiff(ShadowDiffArgs {
        baseline,
        candidate,
        snapshot_dir,
        sample_source,
        callout_cache,
        table,
        pk,
        limit,
        max_samples,
        allow_cold_candidate: allow_cold,
        allow_live_snapshot_copy: allow_live,
        format_json,
        out,
        fail_on_diff,
    }))
}

pub fn cmd_shadow_diff(args: &ShadowDiffArgs) -> ExitCode {
    let base_bundle = match load_job_bundle(&args.baseline) {
        Ok(b) => b,
        Err(e) => { eprintln!("error: baseline: {e}"); return ExitCode::from(e.exit_code); }
    };
    let cand_bundle = match load_job_bundle(&args.candidate) {
        Ok(b) => b,
        Err(e) => { eprintln!("error: candidate: {e}"); return ExitCode::from(e.exit_code); }
    };

    let cache_path = match resolve_callout_cache_path(
        args.callout_cache.as_deref(),
        args.snapshot_dir.as_deref(),
        &base_bundle.spec.state.checkpoint_dir,
    ) {
        Ok(p) => p,
        Err(e) => {
            let je = map_connector_err(&base_bundle.spec, e);
            eprintln!("error: {je}");
            return ExitCode::from(je.exit_code);
        }
    };

    let mut base_host = DefaultJobHost::new(base_bundle.precompiled_topology, base_bundle.embedded_wasm)
        .with_shadow_replay(cache_path.clone());
    let mut cand_host = DefaultJobHost::new(cand_bundle.precompiled_topology, cand_bundle.embedded_wasm)
        .with_shadow_replay(cache_path.clone());

    let opts = ShadowDiffOptions {
        snapshot_dir: args.snapshot_dir.clone(),
        sample_source: args.sample_source.clone(),
        callout_cache: cache_path,
        table_filter: args.table.clone(),
        pk_override: args.pk.clone(),
        limit: args.limit,
        max_samples: args.max_samples,
        allow_cold_candidate: args.allow_cold_candidate,
        allow_live_snapshot_copy: args.allow_live_snapshot_copy,
    };

    match run_shadow_diff(&base_bundle.spec, &cand_bundle.spec, &mut base_host, &mut cand_host, &opts) {
        Ok(report) => {
            let rendered = if args.format_json {
                serde_json::to_string_pretty(&report).unwrap_or_default()
            } else {
                render_shadow_text(&report)
            };
            if let Some(ref out_path) = args.out {
                if let Some(parent) = out_path.parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = fs::create_dir_all(parent);
                    }
                }
                if let Err(e) = fs::write(out_path, &rendered) {
                    eprintln!("error: write '{}': {e}", out_path.display());
                    return ExitCode::FAILURE;
                }
            } else {
                println!("{rendered}");
            }
            if args.fail_on_diff && !report.identical {
                ExitCode::from(EXIT_CODE_SHADOW_DIFF)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(e) => {
            let je = redact_shadow_err(&base_bundle.spec, &cand_bundle.spec, e);
            eprintln!("error: {je}");
            ExitCode::from(je.exit_code)
        }
    }
}

fn render_shadow_text(r: &ShadowDiffReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "Shadow Diff: {} vs {} | table={} mode={} base_epoch={} samples={}\n",
        r.baseline_job, r.candidate_job, r.table, r.key_diff_mode, r.base_epoch, r.sample_rows
    ));
    out.push_str(&format!(
        "Verdict: identical={} | rows: base={} cand={} delta={:+} | dlq: base={} cand={} delta={:+}\n",
        r.identical, r.row_count_baseline, r.row_count_candidate, r.row_count_delta,
        r.dlq_baseline, r.dlq_candidate, r.dlq_delta
    ));
    out.push_str(&format!(
        "Keys: added={} removed={} changed={} (common_changed={}) | drifted_vnodes={}\n",
        r.added_keys_count, r.removed_keys_count, r.changed_keys_count,
        r.common_cols_changed_count, r.drifted_vnode_buckets_count
    ));
    if !r.schema_diff.added_columns.is_empty()
        || !r.schema_diff.removed_columns.is_empty()
        || !r.schema_diff.type_changes.is_empty()
    {
        out.push_str(&format!(
            "Schema Diff: +cols={:?} -cols={:?} type_changes={:?}\n",
            r.schema_diff.added_columns, r.schema_diff.removed_columns, r.schema_diff.type_changes
        ));
    }
    for d in &r.numeric_drifts {
        if d.has_drift {
            out.push_str(&format!(
                "  Numeric Drift [{}]: sum {} -> {} (delta={}, pct={:?})\n",
                d.column, d.sum_baseline, d.sum_candidate, d.sum_delta, d.sum_drift_pct
            ));
        }
    }
    out.push_str(&format!(
        "Perf: base={}ms cand={}ms | ledgers_balanced={} | guarantees: prod_sink_writes={} external_http_calls={} snapshot_mutated={}",
        r.perf.baseline_elapsed_ms, r.perf.candidate_elapsed_ms, r.ledgers_balanced,
        r.guarantees.prod_sink_writes, r.guarantees.external_http_calls, r.guarantees.snapshot_mutated
    ));
    out
}

fn redact_shadow_err(
    base_spec: &deltaring_connector::JobSpec,
    cand_spec: &deltaring_connector::JobSpec,
    err: deltaring_connector::ConnectorError,
) -> deltaringd::JobRunError {
    let mut je = map_connector_err(base_spec, err);
    let cand_secrets = cand_spec.secret_values();
    je.message = redact_secrets(&je.message, &cand_secrets);
    je
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaring_connector::{parse_job_yaml_expanded, ConnectorError};

    #[test]
    fn shadow_diff_error_redacts_both_baseline_and_candidate_secrets() {
        let mk = |pw: &str| {
            parse_job_yaml_expanded(&format!(
                "version: 1\nname: sh\nread_mode: full_snapshot\nwrite_mode: append\nsource:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  password: '{pw}'\nsink:\n  kind: files\n  format: parquet\n  path: /tmp/out\nstate:\n  checkpoint_dir: /tmp/ckpt\n"
            ))
            .unwrap()
        };
        let base = mk("BASE_SUPER_SECRET_111");
        let cand = mk("CAND_ROTATED_SECRET_222");
        let err = ConnectorError::Transport("auth failed: BASE_SUPER_SECRET_111 vs CAND_ROTATED_SECRET_222".into());
        let je = redact_shadow_err(&base, &cand, err);
        assert!(!je.message.contains("BASE_SUPER_SECRET_111"));
        assert!(!je.message.contains("CAND_ROTATED_SECRET_222"));
    }
}
