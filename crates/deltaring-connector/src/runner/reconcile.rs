//! C1 Zero-Scan Financial Reconciliation Report & Live Per-VNode Bucket Comparison
//! (`deltaring-connector::runner::reconcile`) — Zero L0/L1 Core Restructuring.

use std::collections::BTreeMap;
use std::sync::Arc;

use deltaring_core::DeltaBatch;
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};
use serde::Serialize;

use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker, MAX_FINGERPRINT_BUCKETS};
use crate::fingerprint_canon::canonical_reconcile_spec;
use crate::job::JobSpec;
use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec};
use crate::runner::c2_guard::{
    enforce_job_new_column_guard_readonly, enforce_job_new_column_guard_with_store,
};
use crate::runner::checkpoint_store::{load_checkpoint_readonly, SyncCheckpointStore, SyncIronLedger};
use crate::runner::coercion::align_batch_to_sink_spec;
use crate::runner::fingerprint_io::{
    accumulate_batch_column_checksums, read_fingerprint_file_readonly,
    reconcile_staged_fingerprint_file,
};
use crate::runner::job_runner::{
    discover_matched_tables, table_needs_transform, validate_matched_tables, JobConnectorHost,
};
use crate::runner::job_stream_init::reject_join_route;
use crate::runner::reconcile_fp_sync::filter_checksums;
pub use crate::runner::reconcile_fp_sync::render_reconcile_csv;
use crate::runner::reconcile_parallel::{
    scan_table_buckets_parallel, try_open_sink_split_workers, try_open_source_split_workers,
    try_reconcile_tables_parallel,
};
use crate::runner::reconcile_repair::{repair_drifted_table, RepairSummary};
use crate::runner::recover::{acquire_daemon_lock_and_probe_fjall, open_job_checkpoint_store};
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::split_pool::TokenBucketLimiter;
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileMode {
    #[default]
    Auto,
    Checkpoint,
    Live,
}

#[derive(Clone, Debug, Default)]
pub struct ReconcileOptions {
    pub mode: ReconcileMode,
    pub table_filter: Option<String>,
    pub vnode_buckets: Option<u32>,
    pub checksum_columns: Vec<String>,
    pub repair: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ColumnChecksumDiff {
    pub column: String,
    pub source_scaled_1e6: i128,
    pub sink_scaled_1e6: i128,
    pub diff_scaled_1e6: i128,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TableReconcileReport {
    pub source_table: String,
    pub target_table: String,
    pub mode_used: &'static str,
    pub matched: bool,
    pub source_rows: Option<u64>,
    pub sink_rows: u64,
    pub vnode_count: u32,
    pub drifted_vnodes: Vec<u16>,
    pub column_checksums: Vec<ColumnChecksumDiff>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair: Option<RepairSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReconcileReport {
    pub job_name: String,
    pub pipeline_id: u32,
    pub all_matched: bool,
    pub ledger_balanced: bool,
    pub iron_ledger: SyncIronLedger,
    pub tables: Vec<TableReconcileReport>,
}

pub(crate) struct BucketScanSummary {
    pub(crate) row_count: u64,
    pub(crate) buckets: Vec<u64>,
    pub(crate) checksums: BTreeMap<String, i128>,
}

/// Streams a source or sink table in O(1) row memory (fixed `vnode_count * 8` bytes) computing
/// per-VNode homomorphic fingerprints, row counts, and `1e6` fixed-point column checksums.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_table_buckets_and_checksums<S>(
    reader: &mut S,
    table: &TableId,
    canonical_spec: &TableSpec,
    split_rows: usize,
    vnode_count: u32,
    checksum_cols: &[String],
    mut transform: Option<&mut (dyn BatchTransformStage + 'static)>,
    limiter: Option<&TokenBucketLimiter>,
) -> Result<BucketScanSummary, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
{
    if transform
        .as_deref()
        .is_some_and(|tr| tr.is_stateful() || tr.has_persistent_checkpoint())
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "live reconciliation scan on '{}' is rejected for stateful/checkpoint-backed transforms; use --mode checkpoint with persisted fingerprints",
            table.qualified_name()
        )));
    }
    let native_spec = reader.table_spec(table)?;
    let mut tracker = VNodeFingerprintTracker::with_bucket_count(
        &canonical_spec.schema,
        &canonical_spec.pk_columns,
        vnode_count,
        FingerprintMode::StatelessFullImage,
    )?;
    let mut row_count = 0u64;
    let mut checksums = BTreeMap::new();
    let mut cur = None;
    let mut epoch_seq = 1u64;

    while let Some((split, next_cur)) =
        reader.next_split(&native_spec, cur.as_ref(), split_rows.max(1))?
    {
        cur = Some(next_cur);
        let raw_batches: Vec<DeltaBatch> = reader
            .read_split(&native_spec, &split)?
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(lim) = limiter {
            let rows: u64 = raw_batches.iter().map(|b| b.num_rows() as u64).sum();
            let bytes: u64 = raw_batches.iter().map(|b| b.payload.get_array_memory_size() as u64).sum();
            let _ = lim.acquire(rows, bytes, None);
        }
        let eff_batches: Vec<DeltaBatch> = if let Some(tr) = transform.as_deref_mut() {
            let cbs: Vec<ChangelogBatch> =
                raw_batches.into_iter().map(ChangelogBatch::from_deltaring).collect();
            let out = tr.transform_and_stage_epoch(table, epoch_seq, &cbs)?;
            if let Some(sr) = out.staged_ring {
                let _ = tr.abort_staged_epoch(sr);
            }
            epoch_seq += 1;
            out.batches.into_iter().map(|c| c.batch).collect()
        } else {
            raw_batches
        };
        for qb in &eff_batches {
            let (aligned, _) = align_batch_to_sink_spec(qb, canonical_spec, None, false)?;
            let valid = aligned.num_rows().saturating_sub(aligned.dlq_count()) as u64;
            row_count = row_count.saturating_add(valid);
            tracker.observe_zset_batch(&aligned)?;
            accumulate_batch_column_checksums(&mut checksums, checksum_cols, &aligned);
        }
    }
    let buckets = tracker.commit_epoch()?.to_vec();
    Ok(BucketScanSummary { row_count, buckets, checksums })
}

/// Runs C1 reconciliation (`--mode auto|checkpoint|live`) and optional surgical single-VNode `--repair`.
pub fn run_job_reconcile(
    spec: &JobSpec, host: &mut dyn JobConnectorHost, opts: &ReconcileOptions,
) -> Result<ReconcileReport, ConnectorError> {
    spec.validate()?;
    reject_join_route("reconcile", spec)?;
    let _daemon_lock = if opts.repair {
        Some(acquire_daemon_lock_and_probe_fjall(&spec.state.checkpoint_dir)?)
    } else { None };
    let pipeline_id = spec.resolved_pipeline_id();
    let vnode_count = opts.vnode_buckets.unwrap_or(spec.reconcile.vnode_buckets);
    if vnode_count == 0 || vnode_count > MAX_FINGERPRINT_BUCKETS {
        return Err(ConnectorError::InvalidInput(format!(
            "vnode_buckets must be in 1..={MAX_FINGERPRINT_BUCKETS}, got {vnode_count}"
        )));
    }
    let checksum_cols = if opts.checksum_columns.is_empty() {
        spec.reconcile.checksum_columns.clone()
    } else {
        opts.checksum_columns.clone()
    };

    let mut ckpt_store_opt = if opts.repair { Some(open_job_checkpoint_store(spec, host)?) } else { None };
    let ckpt_opt = match ckpt_store_opt.as_ref() {
        Some(store) => store.load()?,
        None => {
            let mirror = host.open_checkpoint_mirror_fs(spec, "")?;
            load_checkpoint_readonly(&spec.state.checkpoint_dir, mirror.as_deref())?
        }
    };
    let iron_ledger = ckpt_opt.as_ref().map(|c| c.iron_ledger.clone()).unwrap_or_default();

    let key_store: Option<Arc<dyn StateStore>> =
        if opts.repair && spec.state.checkpoint_dir.join("fjall").exists() {
            Some(Arc::new(FjallStateStore::open(spec.state.checkpoint_dir.join("fjall"), 8 * 1024 * 1024)?) as Arc<dyn StateStore>)
        } else { None };

    let mut source = host.open_batch_source(&spec.source, pipeline_id)?;
    let mut matched = discover_matched_tables(&mut *source, &spec.tables)?;
    let transform_target = validate_matched_tables(spec, &matched)?;
    if let Some(ref tf) = opts.table_filter {
        matched.retain(|t| {
            t.id.qualified_name() == *tf || format!("{}.{}", t.id.namespace, t.id.name) == *tf || t.id.name == *tf
        });
        if matched.is_empty() {
            return Err(ConnectorError::InvalidInput(format!("table filter '{tf}' does not match any discovered source table")));
        }
    }
    let limiter = TokenBucketLimiter::new(spec.limits.max_rows_per_sec, spec.limits.max_bytes_per_sec);

    let _tx_ro_dir = ScopedTempDir::new("reconcile_tx_ro");
    let mut tx_ro_spec = spec.clone();
    tx_ro_spec.state.checkpoint_dir = _tx_ro_dir.path().to_path_buf();
    tx_ro_spec.state.checkpoint_mirror = None;
    let table_reports = if let Some(par_reports) = try_reconcile_tables_parallel(
        spec, &tx_ro_spec, host, opts, &matched, transform_target.as_ref(), ckpt_opt.as_ref(),
        pipeline_id, vnode_count, &checksum_cols, &limiter,
    )? {
        par_reports
    } else {
        let mut table_reports = Vec::with_capacity(matched.len());
        for (idx, tspec) in matched.iter().enumerate() {
            let target_tbl = spec.sink.target_table_for(&tspec.id);
            let tbl_key = target_tbl.canonical_key();
            let ord = ckpt_opt.as_ref().and_then(|c| c.state.table_ordinals.get(&tbl_key).copied()).unwrap_or((idx + 1) as u32);
            let mut transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
                host.build_table_transform(&tx_ro_spec, tspec, ord)?
            } else { None };
            if let Some(ckpt_store) = ckpt_store_opt.as_mut() {
                enforce_job_new_column_guard_with_store(
                    spec, &tspec.id, tspec.schema.as_ref(), ckpt_store, pipeline_id, transform.as_mut(),
                )?;
            } else {
                let empty_bl = BTreeMap::new();
                let baselines = ckpt_opt.as_ref().map_or(&empty_bl, |c| &c.baseline_declared_columns);
                enforce_job_new_column_guard_readonly(
                    spec, &tspec.id, tspec.schema.as_ref(), baselines, transform.as_mut(),
                )?;
            }
            let eff_spec = match transform.as_deref_mut() {
                Some(tr) => tr.output_table_spec(tspec)?,
                None => tspec.clone(),
            };
            let canon_spec = canonical_reconcile_spec(&eff_spec);

            let mut sink_reader: Box<dyn ManagedBatchSource> =
                host.open_sink_as_batch_source(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
            let sink_workers = try_open_sink_split_workers(
                host, spec, &target_tbl, &eff_spec.pk_columns, pipeline_id, spec.limits.snapshot_parallelism,
            );
            let dst_scan = scan_table_buckets_parallel(
                &mut *sink_reader, sink_workers, &target_tbl, &canon_spec,
                spec.limits.split_target_rows, vnode_count, &checksum_cols, Some(&limiter),
            )?;

            let expected_table_epoch =
                ckpt_opt.as_ref().and_then(|c| c.table_epochs.get(&tbl_key).copied()).unwrap_or(0);
            let ckpt_fp = if opts.mode != ReconcileMode::Live && expected_table_epoch > 0 {
                let loaded = if opts.repair {
                    reconcile_staged_fingerprint_file(&spec.state.checkpoint_dir, ord, expected_table_epoch, key_store.as_deref())?
                } else {
                    read_fingerprint_file_readonly(&spec.state.checkpoint_dir, ord, expected_table_epoch)?
                };
                loaded.filter(|f| f.table_epoch == expected_table_epoch && f.vnode_count == vnode_count)
            } else {
                None
            };

            let ck_sums_opt = ckpt_fp.as_ref().map(|_| {
                let raw_sums = ckpt_opt.as_ref()
                    .and_then(|c| c.table_numeric_checksums.get(&tbl_key))
                    .cloned().unwrap_or_default();
                filter_checksums(&raw_sums, &checksum_cols)
            });
            let missing_ck_cols: Vec<String> = match ck_sums_opt.as_ref() {
                Some(ck_sums) if dst_scan.row_count > 0 => dst_scan.checksums.keys()
                    .filter(|k| !ck_sums.contains_key(*k)).cloned().collect(),
                _ => Vec::new(),
            };
            let (mode_used, src_rows, src_buckets, src_checksums, note) = match (opts.mode, ckpt_fp, ck_sums_opt) {
                (ReconcileMode::Checkpoint, None, _) => {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "checkpoint fingerprint unavailable or epoch-mismatched for '{}' (expected epoch {expected_table_epoch}, buckets {vnode_count}); rerun with --mode live",
                        tspec.id.qualified_name()
                    )));
                }
                (ReconcileMode::Checkpoint, Some(_), _) if !missing_ck_cols.is_empty() => {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "checkpoint numeric checksums for '{}' do not cover requested column(s) [{}]; rerun with --mode live",
                        tspec.id.qualified_name(), missing_ck_cols.join(", ")
                    )));
                }
                (ReconcileMode::Checkpoint | ReconcileMode::Auto, Some(fp), Some(ck_sums))
                    if missing_ck_cols.is_empty() =>
                {
                    ("checkpoint", None, fp.buckets, ck_sums, Some("zero-scan checkpoint fingerprint".into()))
                }
                _ => {
                    let live = if transform.is_none() && spec.limits.snapshot_parallelism > 1 {
                        let sw = try_open_source_split_workers(
                            host, spec, &eff_spec.pk_columns, pipeline_id, spec.limits.snapshot_parallelism,
                        );
                        scan_table_buckets_parallel(
                            &mut *source, sw, &tspec.id, &canon_spec,
                            spec.limits.split_target_rows, vnode_count, &checksum_cols, Some(&limiter),
                        )?
                    } else {
                        scan_table_buckets_and_checksums(
                            &mut *source, &tspec.id, &canon_spec, spec.limits.split_target_rows,
                            vnode_count, &checksum_cols, transform.as_deref_mut(), Some(&limiter),
                        )?
                    };
                    let note = (!missing_ck_cols.is_empty()).then(|| {
                        format!("live fallback: checkpoint checksums missing [{}]", missing_ck_cols.join(", "))
                    });
                    ("live", Some(live.row_count), live.buckets, live.checksums, note)
                }
            };

            let mut drifted: Vec<u16> = src_buckets.iter().zip(dst_scan.buckets.iter()).enumerate()
                .filter_map(|(i, (a, b))| (a != b).then_some(i as u16)).collect();
            let mut col_diffs = compute_checksum_diffs(&src_checksums, &dst_scan.checksums);
            let mut final_sink_rows = dst_scan.row_count;
            let mut repair_summary = None;

            if opts.repair && !drifted.is_empty() {
                if transform.as_deref().is_some_and(|tr| tr.is_stateful() || tr.has_persistent_checkpoint()) {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "single-VNode hot repair on '{}' is not supported for stateful/checkpoint-backed transforms",
                        tspec.id.qualified_name()
                    )));
                }
                if eff_spec.pk_columns.is_empty() {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "single-VNode hot repair on '{}' requires primary key columns",
                        tspec.id.qualified_name()
                    )));
                }
                let ckpt_store = ckpt_store_opt.as_mut().expect("repair opens ckpt_store");
                let summary = repair_drifted_table(
                    spec, host, &mut *source, &mut *sink_reader, ckpt_store, key_store.as_deref(),
                    tspec, &eff_spec, &canon_spec, &target_tbl, ord, vnode_count, &drifted,
                    &checksum_cols, transform.as_deref_mut(),
                )?;
                drifted = summary.post_repair_drifted_vnodes.clone();
                final_sink_rows = summary.post_repair_sink_rows;
                col_diffs = compute_checksum_diffs(&summary.post_repair_source_checksums, &summary.post_repair_sink_checksums);
                repair_summary = Some(summary);
            }

            let rows_match = src_rows.is_none_or(|sr| sr == final_sink_rows);
            let csum_match = col_diffs.iter().all(|c| c.diff_scaled_1e6 == 0);
            table_reports.push(TableReconcileReport {
                source_table: tspec.id.qualified_name(), target_table: target_tbl.qualified_name(),
                mode_used, matched: drifted.is_empty() && rows_match && csum_match,
                source_rows: src_rows, sink_rows: final_sink_rows, vnode_count,
                drifted_vnodes: drifted, column_checksums: col_diffs, repair: repair_summary, note,
            });
        }
        table_reports
    };

    let final_ledger = match ckpt_store_opt.as_ref() {
        Some(store) => store.load()?.map(|c| c.iron_ledger).unwrap_or(iron_ledger),
        None => iron_ledger,
    };
    let ledger_balanced = final_ledger.verify_conservation().is_ok();
    let all_matched = table_reports.iter().all(|t| t.matched);
    Ok(ReconcileReport {
        job_name: spec.name.clone(), pipeline_id, all_matched, ledger_balanced,
        iron_ledger: final_ledger, tables: table_reports,
    })
}

pub(crate) fn compute_checksum_diffs(src: &BTreeMap<String, i128>, dst: &BTreeMap<String, i128>) -> Vec<ColumnChecksumDiff> {
    let mut keys: Vec<String> = src.keys().chain(dst.keys()).cloned().collect();
    keys.sort();
    keys.dedup();
    keys.into_iter().map(|col| {
        let (s, d) = (src.get(&col).copied().unwrap_or(0), dst.get(&col).copied().unwrap_or(0));
        ColumnChecksumDiff { column: col, source_scaled_1e6: s, sink_scaled_1e6: d, diff_scaled_1e6: s.wrapping_sub(d) }
    }).collect()
}
