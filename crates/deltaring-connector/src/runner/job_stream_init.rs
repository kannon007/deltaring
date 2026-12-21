//! Table Discovery, Matching Validation & Streaming Driver Registration Helpers
//! (`deltaring-connector::runner::job_stream_init`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use deltaring_state::StateStore;

use crate::job::{JobReadMode, JobSpec, JobStatus, TablesFilter};
use crate::model::{
    ConnectorError, OpaqueCursor, SourceCapabilities, SyncPhase, TableId, TableSpec, WriteMode,
};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_runner::JobConnectorHost;
use crate::runner::job_stream_ops::table_needs_transform;
use crate::runner::ring_stage::BatchTransformStage;
use crate::runner::voq_driver::MultiTableVoqDriver;
use crate::source_api::{ManagedBatchSource, NamespaceFilter};

pub(crate) fn discover_matched_tables(
    source: &mut dyn ManagedBatchSource,
    filter: &TablesFilter,
) -> Result<Vec<TableSpec>, ConnectorError> {
    let ns_filter = NamespaceFilter {
        catalog: None,
        namespaces: filter.namespaces.clone(),
    };
    let mut ids: Vec<TableId> = source
        .list_tables(&ns_filter)?
        .into_iter()
        .filter(|t| filter.matches(t))
        .collect();
    ids.sort();
    ids.dedup();
    let mut specs = Vec::with_capacity(ids.len());
    for id in ids {
        specs.push(source.table_spec(&id)?);
    }
    Ok(specs)
}

pub(crate) fn validate_matched_tables(
    spec: &JobSpec,
    matched: &[TableSpec],
) -> Result<Option<TableId>, ConnectorError> {
    if matched.is_empty() {
        return Err(ConnectorError::InvalidInput(
            "no source tables matched job tables filter".into(),
        ));
    }
    if matched.len() > 1 && spec.sink.table_name_override().is_some() {
        return Err(ConnectorError::InvalidInput(
            "sink.table_name override requires exactly 1 matched source table".into(),
        ));
    }
    let Some(ref tr) = spec.transform else {
        return Ok(None);
    };
    if tr.join_route.is_some()
        || (tr.privacy.is_some()
            && tr.table.is_none()
            && tr.sql.is_none()
            && tr.wasm.is_none()
            && tr.topology_pb.is_none()
            && tr.callout.is_none())
    {
        return Ok(None);
    }
    if matched.len() > 1 && tr.table.is_none() {
        return Err(ConnectorError::InvalidInput(
            "transform requires explicit 'transform.table' when >1 tables match filter".into(),
        ));
    }
    let target = match tr.table.as_deref() {
        Some(name) => matched
            .iter()
            .find(|t| {
                t.id.qualified_name() == name
                    || format!("{}.{}", t.id.namespace, t.id.name) == name
                    || t.id.name == name
            })
            .map(|t| t.id.clone())
            .ok_or_else(|| {
                ConnectorError::InvalidInput(format!(
                    "transform.table '{name}' does not match any discovered source table"
                ))
            })?,
        None => matched[0].id.clone(),
    };
    Ok(Some(target))
}

pub(crate) fn allocate_or_load_table_ord(
    ckpt_store: &mut FsSyncCheckpointStore,
    pipeline_id: u32,
    sink_table: &TableId,
) -> Result<u32, ConnectorError> {
    let mut ckpt = ckpt_store
        .load()?
        .unwrap_or_else(|| PersistedSyncCheckpoint {
            pipeline_id,
            ..Default::default()
        });
    let ord = ckpt.allocate_table_ordinal(&sink_table.canonical_key());
    ckpt_store.save(&ckpt)?;
    Ok(ord)
}

/// Registers all matched source tables (either a 2-table `join_route` sharing ONE `sink_ord` &
/// `RingTransformStage` or per-table sinks with optional transforms & C2 privacy guard), and then
/// invokes PG orphan `_qst_p{pid}_*` staging table cleanup strictly ONCE after all tables recover.
#[allow(clippy::too_many_arguments)]
pub(crate) fn register_streaming_tables_and_cleanup_orphans(
    spec: &JobSpec,
    matched: &[TableSpec],
    transform_target: Option<&TableId>,
    table_caps: &BTreeMap<TableId, SourceCapabilities>,
    host: &mut dyn JobConnectorHost,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    fjall: &Arc<dyn StateStore>,
    write_mode: &WriteMode,
    pipeline_id: u32,
    status: &mut JobStatus,
) -> Result<(), ConnectorError> {
    if let Some(jr) = spec.transform.as_ref().and_then(|t| t.join_route.as_ref()) {
        let left = find_table_by_name(matched, &jr.tables[0]).ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "join_route left table '{}' not matched",
                jr.tables[0]
            ))
        })?;
        let right = find_table_by_name(matched, &jr.tables[1]).ok_or_else(|| {
            ConnectorError::InvalidInput(format!(
                "join_route right table '{}' not matched",
                jr.tables[1]
            ))
        })?;
        let raw_target = match jr.target_table.split_once('.') {
            Some((ns, name)) => TableId::new(ns, name),
            None => TableId::new(&left.id.namespace, &jr.target_table),
        };
        let target_tbl = spec.sink.target_table_for(&raw_target);
        let ord = driver.allocate_table_ordinal(&target_tbl);
        let mut transform = host.build_join_transform(spec, left, right, ord)?;
        let eff_spec = transform.output_table_spec(left)?;
        let sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
        driver.register_routed_join_tables(
            left.clone(),
            right.clone(),
            sink,
            write_mode.clone(),
            transform,
        )?;
    } else {
        for tspec in matched {
            let target_tbl = spec.sink.target_table_for(&tspec.id);
            let ord = driver.allocate_table_ordinal(&target_tbl);
            let mut transform = if table_needs_transform(spec, transform_target, &tspec.id) {
                host.build_table_transform(spec, tspec, ord)?
            } else {
                None
            };
            let eff_spec = match transform.as_deref_mut() {
                Some(tr) => tr.output_table_spec(tspec)?,
                None => tspec.clone(),
            };
            if let Some(ref tr) = transform {
                status.wasm_generation = status.wasm_generation.max(tr.wasm_generation());
            }
            let sink = host.open_table_sink(&spec.sink, &target_tbl, &eff_spec.pk_columns, pipeline_id)?;
            let tbl_caps = table_caps.get(&tspec.id).copied().unwrap_or(driver.source_caps);
            driver.register_table_sink_with_transform_and_caps(
                tspec.clone(),
                sink,
                write_mode.clone(),
                transform,
                tbl_caps,
            )?;
            maybe_attach_driver_fingerprint(
                spec, driver, fjall, &eff_spec, &target_tbl, ord, tbl_caps.emits_full_before_image,
            )?;
        }
    }
    if spec.state.retention.gc_orphan_staging_tables {
        let _ = driver.cleanup_orphan_staging_tables_once()?;
    }
    Ok(())
}

pub(crate) fn maybe_attach_driver_fingerprint(
    spec: &JobSpec,
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    fjall: &Arc<dyn StateStore>,
    src_spec: &TableSpec,
    target_tbl: &TableId,
    table_ord: u32,
    emits_full_before_image: bool,
) -> Result<(), ConnectorError> {
    if !spec.reconcile.track_fingerprints {
        return Ok(());
    }
    let tbl_key = target_tbl.canonical_key();
    let expected_ep = driver.checkpoint().table_epochs.get(&tbl_key).copied().unwrap_or(0);
    let key_store = spec.reconcile.key_tracked_fingerprints.then(|| Arc::clone(fjall));
    let fp = TableFingerprintSession::open_or_init(
        &spec.state.checkpoint_dir,
        table_ord,
        expected_ep,
        src_spec,
        spec.reconcile.vnode_buckets,
        key_store,
        spec.reconcile.checksum_columns.clone(),
    )?;
    if fp.is_enabled() {
        driver.register_table_fingerprint_with_caps(src_spec.id.clone(), fp, emits_full_before_image);
    }
    Ok(())
}

/// Matches a `join_route.tables` or recovery target name against a discovered `TableSpec`.
pub(crate) fn find_table_by_name<'a>(matched: &'a [TableSpec], name: &str) -> Option<&'a TableSpec> {
    matched.iter().find(|t| {
        t.id.qualified_name() == name
            || format!("{}.{}", t.id.namespace, t.id.name) == name
            || t.id.name == name
    })
}

fn min_monotonic_cursor(a: OpaqueCursor, b: OpaqueCursor) -> Option<OpaqueCursor> {
    let (a, b) = (a.without_sub_seq(), b.without_sub_seq());
    if a == b {
        return Some(a);
    }
    match b.compare_monotonic(&a) {
        Some(std::cmp::Ordering::Less) => Some(b),
        Some(_) => Some(a),
        None => None,
    }
}

/// Resolves `(prior_global_cur, allow_persist_global_floor)` across all non-quarantined tables.
/// Never leaps ahead of healthy siblings or unseeded `CdcOnly` tables when `global_min_cursor` is `None`.
pub(crate) fn compute_stream_resume_floor(
    spec: &JobSpec,
    ckpt: Option<&PersistedSyncCheckpoint>,
    matched: &[TableSpec],
    backfill_tables: &[TableSpec],
) -> (Option<OpaqueCursor>, bool) {
    if let Some(g) = ckpt.and_then(|c| c.state.global_min_cursor.clone()) {
        return (Some(g), true);
    }
    let is_join = spec.transform.as_ref().is_some_and(|t| t.join_route.is_some());
    let mut min_cur: Option<OpaqueCursor> = None;
    let (mut has_unseeded, mut has_unseeded_non_backfill, mut incomparable) = (false, false, false);

    for ts in matched {
        let key = if is_join { ts.id.canonical_key() } else { spec.sink.target_table_for(&ts.id).canonical_key() };
        let prog = ckpt.and_then(|c| c.state.table_progress.get(&key));
        if prog.is_some_and(|p| matches!(p.phase, SyncPhase::Quarantined { .. })) {
            continue;
        }
        match prog.and_then(|p| p.committed_cursor.as_ref()) {
            Some(c) => {
                let base = c.without_sub_seq();
                min_cur = match min_cur {
                    None => Some(base),
                    Some(prev) => match min_monotonic_cursor(prev, base) {
                        Some(m) => Some(m),
                        None => { incomparable = true; None }
                    },
                };
            }
            None => {
                let will_backfill = backfill_tables.iter().any(|b| b.id == ts.id)
                    && !prog.is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence));
                if spec.read_mode == JobReadMode::CdcOnly || !will_backfill {
                    has_unseeded = true;
                    if !will_backfill { has_unseeded_non_backfill = true; }
                }
            }
        }
    }
    if incomparable {
        return (None, false);
    }
    if has_unseeded {
        return (None, !has_unseeded_non_backfill);
    }
    (min_cur, true)
}

/// Computes the safe `global_min_cursor` during offline `recover-table` without leapfrogging healthy siblings.
pub(crate) fn resolve_recover_global_cursor(
    spec: &JobSpec,
    ckpt: &PersistedSyncCheckpoint,
    matched: &[TableSpec],
    recover_tbl_key: &str,
    low_fence: Option<&OpaqueCursor>,
) -> Option<OpaqueCursor> {
    if let Some(ref g) = ckpt.state.global_min_cursor {
        return Some(g.clone());
    }
    let mut min_cur = low_fence.map(OpaqueCursor::without_sub_seq);
    for ts in matched {
        let key = spec.sink.target_table_for(&ts.id).canonical_key();
        if key == recover_tbl_key { continue; }
        let prog = ckpt.state.table_progress.get(&key);
        if prog.is_some_and(|p| matches!(p.phase, SyncPhase::Quarantined { .. })) {
            continue;
        }
        match prog.and_then(|p| p.committed_cursor.as_ref()) {
            Some(c) => {
                let base = c.without_sub_seq();
                min_cur = match min_cur {
                    None => Some(base),
                    Some(prev) => min_monotonic_cursor(prev, base),
                };
                min_cur.as_ref()?;
            }
            None => {
                let unseeded_live = spec.read_mode == JobReadMode::CdcOnly
                    || prog.is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming | SyncPhase::CatchingUpToFence));
                if unseeded_live { return None; }
            }
        }
    }
    min_cur
}

/// Guards non-truncate live CDC flushes against destructive `OverwriteTable` / `OverwritePartition`.
pub(crate) fn resolve_cdc_flush_write_mode(
    table: &TableId,
    entry_mode: &WriteMode,
    override_mode: Option<WriteMode>,
) -> Result<WriteMode, ConnectorError> {
    if let Some(m) = override_mode {
        return Ok(m);
    }
    if matches!(entry_mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
        return Err(ConnectorError::PreflightRejected(format!(
            "live CDC flush on '{}' forbids destructive write_mode {entry_mode:?}; use Upsert or Append",
            table.qualified_name()
        )));
    }
    Ok(entry_mode.clone())
}

/// Rejects fresh full-snapshot re-scans on stateful/checkpoint-backed transforms when prior state exists.
pub(crate) fn reject_stateful_fresh_rescan(
    op_name: &str,
    table: &TableId,
    transform: Option<&dyn BatchTransformStage>,
    cur_table_epoch: u64,
) -> Result<(), ConnectorError> {
    if let Some(tr) = transform {
        if tr.is_stateful() || tr.has_persistent_checkpoint() {
            let ring_ep = tr.checkpoint_committed_epoch()?;
            if cur_table_epoch > 0 || ring_ep > 0 {
                return Err(ConnectorError::PreflightRejected(format!(
                    "{op_name} on '{}' with stateful/checkpoint-backed transform is rejected when prior state exists (table_epoch={cur_table_epoch}, ring_epoch={ring_ep}) to prevent 2x double-counting",
                    table.qualified_name()
                )));
            }
        }
    }
    Ok(())
}

/// Rejects `transform.join_route` upfront for operations that only support single-table pipelines.
pub(crate) fn reject_join_route(op_name: &str, spec: &JobSpec) -> Result<(), ConnectorError> {
    if spec.transform.as_ref().is_some_and(|t| t.join_route.is_some()) {
        return Err(ConnectorError::PreflightRejected(format!(
            "{op_name} is not supported for transform.join_route streaming join jobs"
        )));
    }
    Ok(())
}
