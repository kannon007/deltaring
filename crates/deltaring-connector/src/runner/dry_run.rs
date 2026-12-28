//! Zero-Sink-Write / Zero-Checkpoint-Write `deltaring dry-run` Sampler (`B1.4`).

use arrow_array::RecordBatch;
use deltaring_core::{DeltaBatch, DlqEntry, DlqErrorCode};
use serde::Serialize;

use crate::job::endpoints_m2::sink_capabilities_m2;
use crate::job::endpoints_m3::sink_capabilities_m3;
use crate::job::endpoints_m4::sink_capabilities_m4;
use crate::job::endpoints_m5::sink_capabilities_m5;
use crate::job::{JobSpec, MysqlSinkCommitMode, PgSinkCommitMode, SinkConfig};
use crate::lowering::lower_epoch_batches_with_kinds;
use crate::model::{ChangelogBatch, CommitGuarantee, ConnectorError, SinkCapabilities, TableSpec};
use crate::runner::c2_guard::{
    enforce_job_new_column_guard_readonly, read_persisted_baselines_readonly,
};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::coercion::align_batch_to_sink_spec_with_meta;
use crate::runner::dlq_codec::record_batch_row_to_json;
use crate::runner::dlq_store::dlq_error_code_name;
use crate::runner::job_runner::{
    discover_matched_tables, table_needs_transform, validate_matched_tables, JobConnectorHost,
};
use crate::runner::ring_stage::combine_ring_and_sink_ledgers;
use crate::schema_planner::{normalize_table_spec, preflight_validate_pipeline, CasePolicy};

#[derive(Clone, Debug)]
pub struct DryRunOptions {
    pub limit: usize,
    pub table_filter: Option<String>,
    pub inspect_sink: bool,
}

impl Default for DryRunOptions {
    fn default() -> Self {
        Self { limit: 20, table_filter: None, inspect_sink: false }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct DryRunDlqPreview {
    pub error_code: String,
    pub error_column: Option<String>,
    pub raw_json: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct DryRunTableReport {
    pub source_table: String,
    pub target_table: String,
    pub pk_columns: Vec<String>,
    pub output_columns: Vec<String>,
    pub lowering_path: String,
    pub sampled_rows: usize,
    pub preview_rows_json: Vec<String>,
    pub dlq_rows: Vec<DryRunDlqPreview>,
    pub iron_ledger: SyncIronLedger,
    pub ledger_balanced: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct DryRunReport {
    pub job_name: String,
    pub read_mode: String,
    pub write_mode: String,
    pub sink_writes: u64,
    pub checkpoint_writes: u64,
    pub tables: Vec<DryRunTableReport>,
    pub total_ledger: SyncIronLedger,
    pub ledger_balanced: bool,
}

/// Derives canonical [`SinkCapabilities`] offline from [`SinkConfig`] without mutating the sink.
pub fn sink_capabilities_for_config(cfg: &SinkConfig, has_pk: bool) -> SinkCapabilities {
    if let Some(caps) = sink_capabilities_m2(cfg, has_pk)
        .or_else(|| sink_capabilities_m3(cfg, has_pk))
        .or_else(|| sink_capabilities_m4(cfg, has_pk))
        .or_else(|| sink_capabilities_m5(cfg, has_pk))
    {
        return caps;
    }
    match cfg {
        SinkConfig::Postgres { commit_mode, .. } => SinkCapabilities {
            commit_guarantee: match (commit_mode, has_pk) {
                (PgSinkCommitMode::Prepared2Pc, _) => CommitGuarantee::TwoPhase,
                (PgSinkCommitMode::SingleTxnLedger, true) => CommitGuarantee::IdempotentReplay,
                (PgSinkCommitMode::SingleTxnLedger, false) => CommitGuarantee::AtLeastOnce,
            },
            accepts_ordered_op_stream: false,
            supports_upsert: has_pk,
            supports_delete_by_key: has_pk,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: has_pk,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        },
        SinkConfig::Mysql { commit_mode, .. } => SinkCapabilities {
            commit_guarantee: match (commit_mode, has_pk) {
                (MysqlSinkCommitMode::Xa2Pc, _) => CommitGuarantee::TwoPhase,
                (MysqlSinkCommitMode::SingleTxnLedger, true) => CommitGuarantee::IdempotentReplay,
                (MysqlSinkCommitMode::SingleTxnLedger, false) => CommitGuarantee::AtLeastOnce,
            },
            accepts_ordered_op_stream: false,
            supports_upsert: has_pk,
            supports_delete_by_key: has_pk,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: has_pk,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        },
        SinkConfig::Iceberg { .. } => SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas,
            accepts_ordered_op_stream: false,
            supports_upsert: has_pk,
            supports_delete_by_key: has_pk,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        },
        SinkConfig::Starrocks { .. } | SinkConfig::Doris { .. } => SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: has_pk,
            supports_upsert: has_pk,
            supports_delete_by_key: has_pk,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        },
        SinkConfig::Kafka { format, .. } => {
            let cdc = matches!(
                format,
                crate::job::StreamFormatConfig::CdcJson { .. }
                    | crate::job::StreamFormatConfig::ArrowIpc { .. }
            );
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::IdempotentReplay,
                accepts_ordered_op_stream: cdc,
                supports_upsert: cdc,
                supports_delete_by_key: cdc,
                supports_exact_keyless_delete: cdc,
                supports_partial_column_update: false,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                case_sensitive_identifiers: true,
            }
        }
        SinkConfig::IcebergRest(_)
        | SinkConfig::Files(_)
        | SinkConfig::Clickhouse(_)
        | SinkConfig::Oracle(_)
        | SinkConfig::Mssql(_)
        | SinkConfig::Mongodb(_)
        | SinkConfig::Sidecar(_)
        | SinkConfig::Elasticsearch(_)
        | SinkConfig::Redis(_)
        | SinkConfig::Nats(_)
        | SinkConfig::BigQuery(_)
        | SinkConfig::Snowflake(_)
        | SinkConfig::Http(_) => unreachable!(),
    }
}

/// Executes a real end-to-end sample dry-run against the source with **ZERO sink writes** and
/// **ZERO checkpoint/status writes**.
pub fn run_job_dry_run(
    spec: &JobSpec,
    host: &mut dyn JobConnectorHost,
    opts: &DryRunOptions,
) -> Result<DryRunReport, ConnectorError> {
    spec.validate()?;
    if spec.transform.as_ref().is_some_and(|t| t.join_route.is_some()) {
        return Err(ConnectorError::PreflightRejected(
            "dry-run is not supported for transform.join_route streaming join jobs".into(),
        ));
    }
    let limit = opts.limit.max(1);
    let pipeline_id = spec.resolved_pipeline_id();
    let write_mode = spec.write_mode.parse_write_mode()?;
    let mut source = host.open_batch_source(&spec.source, pipeline_id)?;
    let mut matched = discover_matched_tables(&mut *source, &spec.tables)?;
    let transform_target = validate_matched_tables(spec, &matched)?;
    if let Some(ref tf) = opts.table_filter {
        matched.retain(|t| {
            t.id.qualified_name() == *tf
                || format!("{}.{}", t.id.namespace, t.id.name) == *tf
                || t.id.name == *tf
        });
        if matched.is_empty() {
            return Err(ConnectorError::InvalidInput(format!(
                "table filter '{tf}' does not match any discovered source table"
            )));
        }
    }

    let persisted_baselines = read_persisted_baselines_readonly(&spec.state.checkpoint_dir, None)?;
    let mut total_ledger = SyncIronLedger::default();
    let mut tables = Vec::with_capacity(matched.len());

    for (idx, tspec) in matched.iter().enumerate() {
        let target_tbl = spec.sink.target_table_for(&tspec.id);
        let ord = (idx + 1) as u32;
        let mut transform = if table_needs_transform(spec, transform_target.as_ref(), &tspec.id) {
            host.build_table_transform(spec, tspec, ord)?
        } else {
            None
        };
        enforce_job_new_column_guard_readonly(
            spec, &tspec.id, tspec.schema.as_ref(), &persisted_baselines, transform.as_mut(),
        )?;
        let eff_src = match transform.as_deref_mut() {
            Some(tr) => tr.output_table_spec(tspec)?,
            None => tspec.clone(),
        };
        let (sink_caps, sink_spec) = if opts.inspect_sink {
            let mut sk = host.open_table_sink(&spec.sink, &target_tbl, &eff_src.pk_columns, pipeline_id)?;
            let live_opt = sk.inspect_table(&target_tbl)?;
            let caps = crate::sink_api::SinkSchemaAdmin::capabilities(&*sk);
            let s = match live_opt {
                Some(live) if !caps.case_sensitive_identifiers => normalize_table_spec(&live, CasePolicy::Lowercase, false)?,
                Some(live) => live,
                None => derive_offline_sink_spec(&eff_src, &target_tbl, caps.case_sensitive_identifiers)?,
            };
            (caps, s)
        } else {
            let caps = sink_capabilities_for_config(&spec.sink, !eff_src.pk_columns.is_empty());
            (caps, derive_offline_sink_spec(&eff_src, &target_tbl, caps.case_sensitive_identifiers)?)
        };
        preflight_validate_pipeline(
            source.capabilities(), sink_caps, &eff_src, &write_mode,
            spec.read_mode.is_streaming(), spec.sink.require_exact_once(),
        )?;

        let mut sampled_qbs = Vec::new();
        let mut collected = 0usize;
        let mut cur = None;
        while collected < limit {
            let Some((split, next_cur)) = source.next_split(tspec, cur.as_ref(), limit - collected)? else {
                break;
            };
            cur = Some(next_cur);
            for qb_res in source.read_split(tspec, &split)? {
                let qb = qb_res?;
                if qb.num_rows() == 0 {
                    continue;
                }
                let take = (limit - collected).min(qb.num_rows());
                let sliced = if take == qb.num_rows() { qb } else { slice_delta_batch(&qb, 0, take)? };
                collected += sliced.num_rows();
                sampled_qbs.push(ChangelogBatch::from_deltaring(sliced));
                if collected >= limit {
                    break;
                }
            }
        }

        let mut dlq_previews = Vec::new();
        let mut ring_ledger = None;
        let transformed_storage: Vec<ChangelogBatch>;
        let eff_batches: &[ChangelogBatch] = if let Some(ref mut tr) = transform {
            let out = tr.transform_and_stage_epoch(&target_tbl, 1, &sampled_qbs)?;
            for (bi, db) in out.dlq_batches.iter().enumerate() {
                for r in 0..db.num_rows() {
                    let code = out
                        .dlq_codes
                        .get(bi)
                        .and_then(|v| v.get(r))
                        .copied()
                        .unwrap_or(DlqErrorCode::WasmTrap);
                    let col = out
                        .dlq_columns
                        .get(bi)
                        .and_then(|v| v.get(r))
                        .cloned()
                        .flatten();
                    dlq_previews.push(DryRunDlqPreview {
                        error_code: dlq_error_code_name(code).into(),
                        error_column: col,
                        raw_json: record_batch_row_to_json(db, r),
                    });
                }
            }
            if let Some(sr) = out.staged_ring {
                let _ = tr.abort_staged_epoch(sr);
            }
            ring_ledger = Some(out.ring_ledger);
            transformed_storage = out.batches;
            &transformed_storage
        } else {
            &sampled_qbs
        };

        let mut raw_in = 0u64;
        let mut aligned_qbs = Vec::with_capacity(eff_batches.len());
        for cb in eff_batches {
            raw_in += cb.batch.num_rows() as u64;
            let (aqb, dlq_meta) =
                align_batch_to_sink_spec_with_meta(&cb.batch, &sink_spec, None, sink_caps.case_sensitive_identifiers)?;
            if let Some((drb, codes, cols)) = dlq_meta {
                for r in 0..drb.num_rows() {
                    dlq_previews.push(DryRunDlqPreview {
                        error_code: dlq_error_code_name(codes[r]).into(),
                        error_column: cols[r].clone(),
                        raw_json: record_batch_row_to_json(&drb, r),
                    });
                }
            }
            aligned_qbs.push((aqb, cb.row_kinds.as_deref()));
        }
        let pairs: Vec<_> = aligned_qbs.iter().map(|(q, k)| (q, *k)).collect();
        let lowered = lower_epoch_batches_with_kinds(&pairs, &sink_spec.pk_columns, &write_mode, sink_caps)?;
        let mut sink_ledger = SyncIronLedger::default();
        sink_ledger.absorb_lowering(raw_in, &lowered.ledger)?;
        let table_ledger = match ring_ledger {
            Some(ref rl) => combine_ring_and_sink_ledgers(rl, &sink_ledger)?,
            None => sink_ledger,
        };
        total_ledger.merge(&table_ledger)?;

        let mut preview_rows = Vec::new();
        let mut push_preview = |rb: &RecordBatch| {
            for r in 0..rb.num_rows() {
                if preview_rows.len() >= limit {
                    break;
                }
                preview_rows.push(record_batch_row_to_json(rb, r));
            }
        };
        for b in &lowered.ordered_op_batches { push_preview(b); }
        for b in &lowered.append_batches { push_preview(b); }
        if let Some(ref b) = lowered.upsert_batch { push_preview(b); }

        let output_columns = sink_spec
            .schema
            .fields()
            .iter()
            .map(|f| format!("{}:{:?}", f.name(), f.data_type()))
            .collect();
        let path_str = lowered.path.map_or_else(|| "Empty".into(), |p| format!("{p:?}"));
        tables.push(DryRunTableReport {
            source_table: tspec.id.qualified_name(),
            target_table: target_tbl.qualified_name(),
            pk_columns: sink_spec.pk_columns.clone(),
            output_columns,
            lowering_path: path_str,
            sampled_rows: collected,
            preview_rows_json: preview_rows,
            dlq_rows: dlq_previews,
            ledger_balanced: table_ledger.verify_conservation().is_ok(),
            iron_ledger: table_ledger,
        });
    }

    let balanced = total_ledger.verify_conservation().is_ok();
    Ok(DryRunReport {
        job_name: spec.name.clone(),
        read_mode: spec.read_mode.as_str().into(),
        write_mode: spec.write_mode.0.clone(),
        sink_writes: 0,
        checkpoint_writes: 0,
        tables,
        total_ledger,
        ledger_balanced: balanced,
    })
}

fn derive_offline_sink_spec(eff_src: &TableSpec, target_tbl: &crate::model::TableId, case_sensitive: bool) -> Result<TableSpec, ConnectorError> {
    if case_sensitive {
        Ok(TableSpec::new(target_tbl.clone(), eff_src.schema.clone(), eff_src.pk_columns.clone()))
    } else {
        let norm = normalize_table_spec(eff_src, CasePolicy::Lowercase, false)?;
        Ok(TableSpec::new(target_tbl.clone(), norm.schema, norm.pk_columns))
    }
}

pub fn slice_delta_batch(qb: &DeltaBatch, offset: usize, len: usize) -> Result<DeltaBatch, ConnectorError> {
    let payload = qb.payload.slice(offset, len);
    let dlq_mask = qb.dlq_mask.as_ref().map(|m| m.slice(offset, len));
    let z_weights = qb.z_weights.as_ref().map(|w| w.slice(offset, len));
    let mut env = qb.envelope;
    env.row_count = len as u32;
    let mut out = DeltaBatch::try_new(env, payload, dlq_mask, z_weights)?;
    out.dlq_entries = qb.dlq_entries.iter().filter_map(|e| {
        let r = e.row_offset as usize;
        (r >= offset && r < offset + len).then_some(DlqEntry { row_offset: (r - offset) as u32, code: e.code })
    }).collect();
    Ok(out)
}
