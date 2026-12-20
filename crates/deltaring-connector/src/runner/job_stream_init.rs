//! Table Discovery, Matching Validation & Streaming Driver Registration Helpers
//! (`deltaring-connector::runner::job_stream_init`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use deltaring_state::StateStore;

use crate::job::{JobSpec, JobStatus, TablesFilter};
use crate::model::{ConnectorError, TableId, TableSpec, WriteMode};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::fingerprint_io::TableFingerprintSession;
use crate::runner::job_runner::JobConnectorHost;
use crate::runner::job_stream_ops::table_needs_transform;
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
    table_before_image: &BTreeMap<TableId, bool>,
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
            driver.register_table_sink_with_transform(
                tspec.clone(),
                sink,
                write_mode.clone(),
                transform,
            )?;
            let full_before = table_before_image
                .get(&tspec.id)
                .copied()
                .unwrap_or(driver.source_caps.emits_full_before_image);
            maybe_attach_driver_fingerprint(
                spec, driver, fjall, &eff_spec, &target_tbl, ord, full_before,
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
