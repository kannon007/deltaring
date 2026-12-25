//! Parallel Split-Level & Multi-Table Reconciliation Helpers (`deltaring-connector::runner::reconcile_parallel`).
//!
//! Parallelizes per-VNode homomorphic bucket computation across splits and/or across multiple
//! tables using bounded `std::thread::scope` worker pools (zero `tokio`), preserving exact
//! deterministic report ordering and bit-identical associative `wrapping_add` bucket/checksum sums.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use deltaring_core::DeltaBatch;

use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker};
use crate::fingerprint_canon::{canonical_reconcile_spec, is_checksum_numeric_type};
use crate::job::JobSpec;
use crate::model::{ConnectorError, SplitDesc, TableId, TableSpec};
use crate::runner::c2_guard::enforce_job_new_column_guard_readonly;
use crate::runner::checkpoint_store::PersistedSyncCheckpoint;
use crate::runner::coercion::align_batch_to_sink_spec;
use crate::runner::fingerprint_io::{
    accumulate_batch_column_checksums, read_fingerprint_file_readonly, LoadedFingerprintFile,
};
use crate::runner::job_runner::{table_needs_transform, JobConnectorHost};
use crate::runner::reconcile::{
    compute_checksum_diffs, scan_table_buckets_and_checksums, BucketScanSummary, ReconcileMode,
    ReconcileOptions, TableReconcileReport,
};
use crate::runner::reconcile_fp_sync::filter_checksums;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::split_pool::TokenBucketLimiter;
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

const MAX_RECONCILE_SPLIT_WORKERS: usize = 8;
const MAX_RECONCILE_TABLE_WORKERS: usize = 8;

/// Parallel split-level bucket & checksum scanner (`std::thread::scope`).
/// Merges thread-local buckets and `1e6` numeric checksums via associative/commutative
/// `wrapping_add`, yielding results 100% bit-identical to single-threaded serial scanning.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_table_buckets_parallel<S>(
    enumerator: &mut S,
    mut workers: Vec<Box<dyn ManagedBatchSource>>,
    table: &TableId,
    canonical_spec: &TableSpec,
    split_rows: usize,
    vnode_count: u32,
    checksum_cols: &[String],
    limiter: Option<&TokenBucketLimiter>,
) -> Result<BucketScanSummary, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized,
{
    if workers.len() <= 1 {
        return scan_table_buckets_and_checksums(
            enumerator, table, canonical_spec, split_rows, vnode_count, checksum_cols, None, limiter,
        );
    }
    let native_spec = enumerator.table_spec(table)?;
    let chan_cap = workers.len().clamp(2, MAX_RECONCILE_SPLIT_WORKERS) * 2;
    let (tx, rx) = mpsc::sync_channel::<SplitDesc>(chan_cap);
    let rx = Arc::new(Mutex::new(rx));
    let cancel = AtomicBool::new(false);

    let mut enum_err: Option<ConnectorError> = None;
    let worker_results: Vec<Result<BucketScanSummary, ConnectorError>> = thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers.len());
        for mut wsrc in workers.drain(..) {
            let (rx_c, cancel_r, native_r) = (Arc::clone(&rx), &cancel, &native_spec);
            handles.push(s.spawn(move || -> Result<BucketScanSummary, ConnectorError> {
                let mut tracker = VNodeFingerprintTracker::with_bucket_count(
                    &canonical_spec.schema, &canonical_spec.pk_columns, vnode_count,
                    FingerprintMode::StatelessFullImage,
                )?;
                let mut row_count = 0u64;
                let mut checksums = BTreeMap::new();
                loop {
                    if cancel_r.load(Ordering::Acquire) { break; }
                    let Ok(split) = rx_c.lock().unwrap_or_else(|e| e.into_inner()).recv() else { break };
                    if cancel_r.load(Ordering::Acquire) { break; }
                    let raw_batches: Vec<DeltaBatch> = match wsrc.read_split(native_r, &split).and_then(|it| it.collect::<Result<Vec<_>, _>>()) {
                        Ok(b) => b,
                        Err(e) => { cancel_r.store(true, Ordering::Release); return Err(e); }
                    };
                    if let Some(lim) = limiter {
                        let rows: u64 = raw_batches.iter().map(|b| b.num_rows() as u64).sum();
                        let bytes: u64 = raw_batches.iter().map(|b| b.payload.get_array_memory_size() as u64).sum();
                        let _ = lim.acquire(rows, bytes, None);
                    }
                    for qb in &raw_batches {
                        let (aligned, _) = match align_batch_to_sink_spec(qb, canonical_spec, None, false) {
                            Ok(v) => v,
                            Err(e) => { cancel_r.store(true, Ordering::Release); return Err(e); }
                        };
                        let valid = aligned.num_rows().saturating_sub(aligned.dlq_count()) as u64;
                        row_count = row_count.saturating_add(valid);
                        if let Err(e) = tracker.observe_zset_batch(&aligned) {
                            cancel_r.store(true, Ordering::Release);
                            return Err(e);
                        }
                        accumulate_batch_column_checksums(&mut checksums, checksum_cols, &aligned);
                    }
                }
                let buckets = tracker.commit_epoch()?.to_vec();
                Ok(BucketScanSummary { row_count, buckets, checksums })
            }));
        }
        drop(rx);

        let mut cur = None;
        loop {
            if cancel.load(Ordering::Acquire) { break; }
            match enumerator.next_split(&native_spec, cur.as_ref(), split_rows.max(1)) {
                Ok(Some((split, next_cur))) => {
                    cur = Some(next_cur);
                    if tx.send(split).is_err() { break; }
                }
                Ok(None) => break,
                Err(e) => {
                    enum_err = Some(e);
                    cancel.store(true, Ordering::Release);
                    break;
                }
            }
        }
        drop(tx);

        handles.into_iter().map(|h| {
            h.join().unwrap_or_else(|_| Err(ConnectorError::Protocol("reconcile split worker panicked".into())))
        }).collect()
    });

    if let Some(e) = enum_err { return Err(e); }
    let mut total_rows = 0u64;
    let mut merged_buckets = vec![0u64; vnode_count as usize];
    let mut merged_checksums: BTreeMap<String, i128> = BTreeMap::new();
    for res in worker_results {
        let part = res?;
        total_rows = total_rows.saturating_add(part.row_count);
        for (dst, &src) in merged_buckets.iter_mut().zip(part.buckets.iter()) {
            *dst = dst.wrapping_add(src);
        }
        for (k, v) in part.checksums {
            let e = merged_checksums.entry(k).or_insert(0);
            *e = e.wrapping_add(v);
        }
    }
    Ok(BucketScanSummary { row_count: total_rows, buckets: merged_buckets, checksums: merged_checksums })
}

fn open_worker_pool(
    desired: usize,
    pk_cols: &[String],
    mut open_one: impl FnMut() -> Result<Box<dyn ManagedBatchSource>, ConnectorError>,
) -> Vec<Box<dyn ManagedBatchSource>> {
    if desired <= 1 || pk_cols.is_empty() { return Vec::new(); }
    let count = desired.min(MAX_RECONCILE_SPLIT_WORKERS);
    let mut workers = Vec::with_capacity(count);
    for _ in 0..count {
        match open_one() {
            Ok(w) => workers.push(w),
            Err(_) => return Vec::new(),
        }
    }
    workers
}

pub(crate) fn try_open_sink_split_workers(
    host: &mut dyn JobConnectorHost, spec: &JobSpec, target_tbl: &TableId,
    pk_cols: &[String], pipeline_id: u32, desired: usize,
) -> Vec<Box<dyn ManagedBatchSource>> {
    open_worker_pool(desired, pk_cols, || host.open_sink_as_batch_source(&spec.sink, target_tbl, pk_cols, pipeline_id))
}

pub(crate) fn try_open_source_split_workers(
    host: &mut dyn JobConnectorHost, spec: &JobSpec, pk_cols: &[String],
    pipeline_id: u32, desired: usize,
) -> Vec<Box<dyn ManagedBatchSource>> {
    open_worker_pool(desired, pk_cols, || host.open_batch_source(&spec.source, pipeline_id))
}

struct PreparedReconcileTable {
    idx: usize,
    tspec: TableSpec,
    target_tbl: TableId,
    canon_spec: TableSpec,
    expected_table_epoch: u64,
    ckpt_fp: Option<LoadedFingerprintFile>,
    ck_sums_opt: Option<BTreeMap<String, i128>>,
    sink_reader: Box<dyn ManagedBatchSource>,
    sink_workers: Vec<Box<dyn ManagedBatchSource>>,
    src_reader: Option<Box<dyn ManagedBatchSource>>,
    src_workers: Vec<Box<dyn ManagedBatchSource>>,
    transform: Option<Box<dyn BatchTransformStage>>,
}

/// Attempts bounded multi-table parallel reconciliation for read-only (`!opts.repair`) runs
/// when `matched.len() > 1` and `table_conc > 1`. Returns `Ok(None)` if the host does not
/// support opening per-table readers (caller seamlessly falls back to serial table loop).
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_reconcile_tables_parallel(
    spec: &JobSpec,
    tx_ro_spec: &JobSpec,
    host: &mut dyn JobConnectorHost,
    opts: &ReconcileOptions,
    matched: &[TableSpec],
    transform_target: Option<&TableId>,
    ckpt_opt: Option<&PersistedSyncCheckpoint>,
    pipeline_id: u32,
    vnode_count: u32,
    checksum_cols: &[String],
    limiter: &TokenBucketLimiter,
) -> Result<Option<Vec<TableReconcileReport>>, ConnectorError> {
    let table_conc = spec.limits.resolved_table_parallelism().min(matched.len()).min(MAX_RECONCILE_TABLE_WORKERS);
    if opts.repair || matched.len() <= 1 || table_conc <= 1 {
        return Ok(None);
    }
    let per_tbl_split = (spec.limits.snapshot_parallelism / table_conc.max(1)).max(1);
    let empty_bl = BTreeMap::new();
    let baselines = ckpt_opt.map_or(&empty_bl, |c| &c.baseline_declared_columns);

    let mut prepared = Vec::with_capacity(matched.len());
    for (idx, tspec) in matched.iter().enumerate() {
        let target_tbl = spec.sink.target_table_for(&tspec.id);
        let tbl_key = target_tbl.canonical_key();
        let ord = ckpt_opt.and_then(|c| c.state.table_ordinals.get(&tbl_key).copied()).unwrap_or((idx + 1) as u32);
        let mut transform = if table_needs_transform(spec, transform_target, &tspec.id) {
            host.build_table_transform(tx_ro_spec, tspec, ord)?
        } else { None };
        enforce_job_new_column_guard_readonly(spec, &tspec.id, tspec.schema.as_ref(), baselines, transform.as_mut())?;
        let eff_spec = match transform.as_deref_mut() {
            Some(tr) => tr.output_table_spec(tspec)?,
            None => tspec.clone(),
        };
        let canon_spec = canonical_reconcile_spec(&eff_spec);
        let expected_table_epoch = ckpt_opt.and_then(|c| c.table_epochs.get(&tbl_key).copied()).unwrap_or(0);
        let ckpt_fp = if opts.mode != ReconcileMode::Live && expected_table_epoch > 0 {
            read_fingerprint_file_readonly(&spec.state.checkpoint_dir, ord, expected_table_epoch)?
                .filter(|f| f.table_epoch == expected_table_epoch && f.vnode_count == vnode_count)
        } else { None };
        if opts.mode == ReconcileMode::Checkpoint && ckpt_fp.is_none() {
            return Err(ConnectorError::PreflightRejected(format!(
                "checkpoint fingerprint unavailable or epoch-mismatched for '{}' (expected epoch {expected_table_epoch}, buckets {vnode_count}); rerun with --mode live",
                tspec.id.qualified_name()
            )));
        }
        let ck_sums_opt = ckpt_fp.as_ref().map(|_| {
            let raw = ckpt_opt.and_then(|c| c.table_numeric_checksums.get(&tbl_key)).cloned().unwrap_or_default();
            filter_checksums(&raw, checksum_cols)
        });
        let sink_reader = host.open_sink_as_batch_source(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
        let sink_workers = try_open_sink_split_workers(host, spec, &target_tbl, &eff_spec.pk_columns, pipeline_id, per_tbl_split);

        let ck_maybe_missing = ck_sums_opt.as_ref().is_some_and(|sums| {
            canon_spec.schema.fields().iter().any(|f| {
                is_checksum_numeric_type(f.data_type())
                    && (checksum_cols.is_empty() || checksum_cols.iter().any(|c| c.eq_ignore_ascii_case(f.name())))
                    && !sums.contains_key(&f.name().to_ascii_lowercase())
            })
        });
        let need_src = opts.mode == ReconcileMode::Live
            || (opts.mode == ReconcileMode::Auto && (ckpt_fp.is_none() || ck_maybe_missing));
        let (src_reader, src_workers) = if need_src {
            match host.open_batch_source(&spec.source, pipeline_id) {
                Ok(sr) => {
                    let sw = if transform.is_none() {
                        try_open_source_split_workers(host, spec, &eff_spec.pk_columns, pipeline_id, per_tbl_split)
                    } else { Vec::new() };
                    (Some(sr), sw)
                }
                Err(_) => return Ok(None),
            }
        } else {
            (None, Vec::new())
        };
        prepared.push(PreparedReconcileTable {
            idx, tspec: tspec.clone(), target_tbl, canon_spec, expected_table_epoch,
            ckpt_fp, ck_sums_opt, sink_reader, sink_workers, src_reader, src_workers, transform,
        });
    }

    type TableItemResult = Result<(usize, TableReconcileReport), (usize, ConnectorError)>;
    let queue = Mutex::new(prepared.into_iter());
    let out_results: Vec<Vec<TableItemResult>> = thread::scope(|s| {
        let mut handles = Vec::with_capacity(table_conc);
        for _ in 0..table_conc {
            let qref = &queue;
            handles.push(s.spawn(move || {
                let mut local = Vec::new();
                loop {
                    let next = { qref.lock().unwrap_or_else(|e| e.into_inner()).next() };
                    let Some(mut item) = next else { break };
                    let tidx = item.idx;
                    let res = execute_reconcile_table_item(&mut item, spec, opts, vnode_count, checksum_cols, limiter);
                    match res {
                        Ok(rep) => local.push(Ok((tidx, rep))),
                        Err(e) => local.push(Err((tidx, e))),
                    }
                }
                local
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap_or_else(|_| vec![Err((usize::MAX, ConnectorError::Protocol("reconcile table worker panicked".into())))])).collect()
    });

    let mut reports: Vec<(usize, TableReconcileReport)> = Vec::with_capacity(matched.len());
    let mut first_err: Option<(usize, ConnectorError)> = None;
    for chunk in out_results {
        for r in chunk {
            match r {
                Ok(pair) => reports.push(pair),
                Err((i, e)) => {
                    if first_err.as_ref().is_none_or(|(bi, _)| i < *bi) {
                        first_err = Some((i, e));
                    }
                }
            }
        }
    }
    if let Some((_, e)) = first_err { return Err(e); }
    reports.sort_by_key(|(i, _)| *i);
    Ok(Some(reports.into_iter().map(|(_, r)| r).collect()))
}

fn execute_reconcile_table_item(
    item: &mut PreparedReconcileTable,
    spec: &JobSpec,
    opts: &ReconcileOptions,
    vnode_count: u32,
    checksum_cols: &[String],
    limiter: &TokenBucketLimiter,
) -> Result<TableReconcileReport, ConnectorError> {
    let dst_scan = scan_table_buckets_parallel(
        &mut *item.sink_reader, std::mem::take(&mut item.sink_workers), &item.target_tbl,
        &item.canon_spec, spec.limits.split_target_rows, vnode_count, checksum_cols, Some(limiter),
    )?;
    let missing_ck_cols: Vec<String> = match item.ck_sums_opt.as_ref() {
        Some(ck_sums) if dst_scan.row_count > 0 => dst_scan.checksums.keys()
            .filter(|k| !ck_sums.contains_key(*k)).cloned().collect(),
        _ => Vec::new(),
    };
    let (mode_used, src_rows, src_buckets, src_checksums, note) = match (opts.mode, item.ckpt_fp.take(), item.ck_sums_opt.take()) {
        (ReconcileMode::Checkpoint, None, _) => {
            return Err(ConnectorError::PreflightRejected(format!(
                "checkpoint fingerprint unavailable or epoch-mismatched for '{}' (expected epoch {}, buckets {vnode_count}); rerun with --mode live",
                item.tspec.id.qualified_name(), item.expected_table_epoch
            )));
        }
        (ReconcileMode::Checkpoint, Some(_), _) if !missing_ck_cols.is_empty() => {
            return Err(ConnectorError::PreflightRejected(format!(
                "checkpoint numeric checksums for '{}' do not cover requested column(s) [{}]; rerun with --mode live",
                item.tspec.id.qualified_name(), missing_ck_cols.join(", ")
            )));
        }
        (ReconcileMode::Checkpoint | ReconcileMode::Auto, Some(fp), Some(ck_sums)) if missing_ck_cols.is_empty() => {
            ("checkpoint", None, fp.buckets, ck_sums, Some("zero-scan checkpoint fingerprint".into()))
        }
        _ => {
            let src = item.src_reader.as_deref_mut().ok_or_else(|| {
                ConnectorError::Protocol("reconcile live fallback missing opened source reader".into())
            })?;
            let live = if item.transform.is_none() && item.src_workers.len() > 1 {
                scan_table_buckets_parallel(
                    src, std::mem::take(&mut item.src_workers), &item.tspec.id,
                    &item.canon_spec, spec.limits.split_target_rows, vnode_count, checksum_cols, Some(limiter),
                )?
            } else {
                scan_table_buckets_and_checksums(
                    src, &item.tspec.id, &item.canon_spec, spec.limits.split_target_rows,
                    vnode_count, checksum_cols, item.transform.as_deref_mut(), Some(limiter),
                )?
            };
            let note = (!missing_ck_cols.is_empty()).then(|| {
                format!("live fallback: checkpoint checksums missing [{}]", missing_ck_cols.join(", "))
            });
            ("live", Some(live.row_count), live.buckets, live.checksums, note)
        }
    };
    let drifted: Vec<u16> = src_buckets.iter().zip(dst_scan.buckets.iter()).enumerate()
        .filter_map(|(i, (a, b))| (a != b).then_some(i as u16)).collect();
    let col_diffs = compute_checksum_diffs(&src_checksums, &dst_scan.checksums);
    let rows_match = src_rows.is_none_or(|sr| sr == dst_scan.row_count);
    let csum_match = col_diffs.iter().all(|c| c.diff_scaled_1e6 == 0);
    Ok(TableReconcileReport {
        source_table: item.tspec.id.qualified_name(), target_table: item.target_tbl.qualified_name(),
        mode_used, matched: drifted.is_empty() && rows_match && csum_match,
        source_rows: src_rows, sink_rows: dst_scan.row_count, vnode_count,
        drifted_vnodes: drifted, column_checksums: col_diffs, repair: None, note,
    })
}
