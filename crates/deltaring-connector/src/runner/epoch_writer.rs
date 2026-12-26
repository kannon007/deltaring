//! Lossless Cross-Engine Superset Rules & Epoch Lowering Dispatch
//! (`deltaring-connector::runner::epoch_writer`).

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::lowering::{lower_epoch_batches_with_kinds, LoweredEpochOutput};
use crate::model::{
    extract_logical_type, ChangelogBatch, CommitGuarantee, ConnectorError, LogicalType, ReadMode,
    SinkCapabilities, SourceCapabilities, TableId, TableSpec, WriteMode,
};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::coercion::align_batch_to_sink_spec_with_meta;
use crate::runner::dlq_store::{DlqOriginStage, StructuredDlqBatch};
use crate::runner::partial_fold::{fold_partial_mask_epoch, FoldedPartialEpoch};
use crate::runner::pipeline_runner::SyncRunnerConfig;
use crate::schema_planner::{
    diff_table_schema, is_safe_arrow_widening, normalize_table_spec, preflight_validate_pipeline,
    CasePolicy, DropColumnPolicy, TableSchemaPlan,
};
use crate::sink_api::{SinkSchemaAdmin, SinkWriteOp, TransactionalTableSink};

fn time_unit_rank(u: &TimeUnit) -> u8 {
    match u {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

fn is_utc_tz(tz: &str) -> bool {
    tz.eq_ignore_ascii_case("UTC") || tz.eq_ignore_ascii_case("Etc/UTC") || matches!(tz, "Z" | "+00:00" | "+00")
}

pub(crate) fn is_lossless_sink_superset(desired: &Field, existing: &Field, is_pk: bool) -> bool {
    if !is_pk && desired.is_nullable() && !existing.is_nullable() {
        return false;
    }
    let (d, e) = (desired.data_type(), existing.data_type());
    let dt_ok = d == e
        || is_safe_arrow_widening(d, e)
        || matches!((d, e), (DataType::Boolean, DataType::Decimal128(p, 0)) if *p >= 1)
        || matches!((d, e), (DataType::Int8 | DataType::UInt8, DataType::Decimal128(p, 0)) if *p >= 3)
        || matches!((d, e), (DataType::Int16 | DataType::UInt16, DataType::Decimal128(p, 0)) if *p >= 5)
        || matches!((d, e), (DataType::Int32 | DataType::UInt32, DataType::Decimal128(p, 0)) if *p >= 10)
        || matches!((d, e), (DataType::Int64, DataType::Decimal128(p, 0)) if *p >= 19)
        || matches!((d, e), (DataType::UInt64, DataType::Decimal128(p, 0)) if *p >= 20)
        || (matches!((d, e), (DataType::Decimal128(p, 0), DataType::UInt64) if *p <= 20)
            && (is_pk || extract_logical_type(desired) == Some(LogicalType::UInt64)))
        || matches!(
            (d, e),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) | (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            ) | (
                DataType::Date32,
                DataType::Timestamp(
                    TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
                    None
                )
            ) | (
                DataType::Date64,
                DataType::Timestamp(TimeUnit::Millisecond | TimeUnit::Microsecond, None)
            )
        )
        || match (d, e) {
            (DataType::Timestamp(du, dtz), DataType::Timestamp(eu, etz)) => {
                let tz_ok = match (dtz.as_deref(), etz.as_deref()) {
                    (Some(_), Some(_)) | (None, None) => true,
                    (Some(tz), None) | (None, Some(tz)) => is_utc_tz(tz),
                };
                tz_ok
                    && time_unit_rank(eu) >= time_unit_rank(du)
                    && (*eu != TimeUnit::Nanosecond || *du == TimeUnit::Nanosecond)
            }
            _ => false,
        };
    if !dt_ok {
        return false;
    }
    match (extract_logical_type(desired), extract_logical_type(existing)) {
        (Some(LogicalType::Varchar(dn)), Some(LogicalType::Varchar(en))) => en >= dn,
        (Some(LogicalType::Char(dn)), Some(LogicalType::Char(en) | LogicalType::Varchar(en))) => {
            en >= dn
        }
        (None, Some(LogicalType::Varchar(_) | LogicalType::Char(_))) => false,
        (Some(LogicalType::Varchar(_)), Some(LogicalType::Char(_))) => false,
        _ => true,
    }
}

pub(crate) fn hash_record_batches(batches: &[&RecordBatch]) -> Result<u64, ConnectorError> {
    crate::runner::batch_hash::hash_record_batches_direct(batches)
}

pub(crate) fn hash_lowered_output(lowered: &LoweredEpochOutput) -> Result<u64, ConnectorError> {
    let mut refs: Vec<&RecordBatch> = Vec::new();
    refs.extend(lowered.ordered_op_batches.iter());
    refs.extend(lowered.append_batches.iter());
    if let Some(ref b) = lowered.delete_key_batch { refs.push(b); }
    if let Some(ref b) = lowered.delete_exact_batch { refs.push(b); }
    if let Some(ref b) = lowered.upsert_batch { refs.push(b); }
    hash_record_batches(&refs)
}

pub(crate) fn rebind_strict_schema_if_clean(
    batch: &RecordBatch,
    strict_schema: &SchemaRef,
) -> Result<RecordBatch, ConnectorError> {
    if batch.schema().as_ref() == strict_schema.as_ref() { return Ok(batch.clone()); }
    let has_nn_null = strict_schema.fields().iter().enumerate()
        .any(|(i, f)| !f.is_nullable() && batch.column(i).null_count() > 0);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(strict_schema.fields().len());
    let mut target_fields: Vec<Field> = Vec::with_capacity(strict_schema.fields().len());
    for (i, sf) in strict_schema.fields().iter().enumerate() {
        let col = batch.column(i);
        let casted = if col.data_type() != sf.data_type() { cast(col.as_ref(), sf.data_type())? } else { Arc::clone(col) };
        let nullable = if has_nn_null { sf.is_nullable() || casted.null_count() > 0 } else { sf.is_nullable() };
        target_fields.push(Field::new(sf.name(), sf.data_type().clone(), nullable).with_metadata(sf.metadata().clone()));
        cols.push(casted);
    }
    let final_schema = if has_nn_null {
        Arc::new(Schema::new_with_metadata(target_fields, strict_schema.metadata().clone()))
    } else {
        Arc::clone(strict_schema)
    };
    Ok(RecordBatch::try_new_with_options(final_schema, cols, &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())))?)
}

pub(crate) fn dispatch_lowered_to_sink<K: TransactionalTableSink + ?Sized>(
    sink: &mut K,
    lowered: &LoweredEpochOutput,
    sink_spec: &TableSpec,
    write_mode: &WriteMode,
    epoch_id: u64,
) -> Result<(), ConnectorError> {
    if let WriteMode::OverwritePartition(ref part) = write_mode {
        if !lowered.ordered_op_batches.is_empty()
            || lowered.upsert_batch.is_some()
            || lowered.delete_key_batch.is_some()
            || lowered.delete_exact_batch.is_some()
        {
            return Err(ConnectorError::InvalidInput(format!(
                "WriteMode::OverwritePartition('{part}') only supports unit-positive append batches; got non-append lowered ops"
            )));
        }
        for b in &lowered.append_batches {
            let strict = rebind_strict_schema_if_clean(b, &sink_spec.schema)?;
            sink.write_op(SinkWriteOp::OverwritePartition { partition: part, batch: &strict })?;
        }
        return Ok(());
    }
    for b in &lowered.ordered_op_batches {
        let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, b.num_rows() as u32);
        let qb = DeltaBatch::try_new_preserving_schema(env, b.clone(), None, None)?;
        let cb = ChangelogBatch::from_deltaring(qb);
        sink.write_op(SinkWriteOp::OrderedChangelog(&cb))?;
    }
    for b in &lowered.append_batches {
        let strict = rebind_strict_schema_if_clean(b, &sink_spec.schema)?;
        sink.write_op(SinkWriteOp::Append(&strict))?;
    }
    if let Some(ref del_keys) = lowered.delete_key_batch {
        let pk_fields: Vec<Field> = sink_spec
            .pk_columns
            .iter()
            .filter_map(|k| sink_spec.schema.column_with_name(k).map(|(_, f)| f.clone()))
            .collect();
        let strict_keys = if pk_fields.len() == del_keys.num_columns() {
            rebind_strict_schema_if_clean(del_keys, &Arc::new(Schema::new(pk_fields)))?
        } else {
            del_keys.clone()
        };
        sink.write_op(SinkWriteOp::DeleteByKey(&strict_keys))?;
    }
    if let Some(ref del_exact) = lowered.delete_exact_batch {
        let strict = rebind_strict_schema_if_clean(del_exact, &sink_spec.schema)?;
        sink.write_op(SinkWriteOp::DeleteExactRows(&strict))?;
    }
    if let Some(ref ups) = lowered.upsert_batch {
        let strict = rebind_strict_schema_if_clean(ups, &sink_spec.schema)?;
        sink.write_op(SinkWriteOp::Upsert { batch: &strict, changed_cols_mask: None })?;
    }
    Ok(())
}

/// Plans table creation or evolution against a live sink schema while honoring lossless sink
/// superset columns (e.g., UTC `TIMESTAMPTZ` stored in OLAP/MySQL `DATETIME(6)`).
pub fn plan_sink_table_schema(
    existing: Option<&Schema>,
    desired: &Schema,
    pk_columns: &[String],
    drop_policy: DropColumnPolicy,
    case_sensitive: bool,
) -> Result<TableSchemaPlan, ConnectorError> {
    let adjusted = if let Some(live) = existing {
        let fields: Vec<Field> = desired
            .fields()
            .iter()
            .map(|df| {
                let is_pk = pk_columns.iter().any(|k| {
                    if case_sensitive { k == df.name() } else { k.eq_ignore_ascii_case(df.name()) }
                });
                match live.column_with_name(df.name()) {
                    Some((_, ef)) if is_lossless_sink_superset(df, ef, is_pk) => ef.clone(),
                    _ => (**df).clone(),
                }
            })
            .collect();
        Arc::new(Schema::new(fields))
    } else {
        Arc::new(desired.clone())
    };
    diff_table_schema(existing, adjusted.as_ref(), pk_columns, drop_policy)
}

/// Validates source/sink capabilities and creates or evolves the target sink schema outside any tx.
pub fn align_sink_table_schema<K>(
    source_caps: SourceCapabilities,
    source_spec: &TableSpec,
    sink: &mut K,
    cfg: &SyncRunnerConfig,
) -> Result<(TableSpec, bool), ConnectorError>
where
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
{
    let sink_caps = SinkSchemaAdmin::capabilities(sink);
    let has_cdc = matches!(cfg.read_mode, ReadMode::CdcOnly | ReadMode::SnapshotThenCdc);
    preflight_validate_pipeline(
        source_caps,
        sink_caps,
        source_spec,
        &cfg.write_mode,
        has_cdc,
        cfg.require_exact_once,
    )?;

    let sink_tbl = sink.table_id().clone();
    let desired = if sink_caps.case_sensitive_identifiers {
        TableSpec::new(sink_tbl.clone(), source_spec.schema.clone(), source_spec.pk_columns.clone())
    } else {
        let norm = normalize_table_spec(source_spec, CasePolicy::Lowercase, false)?;
        TableSpec::new(sink_tbl.clone(), norm.schema, norm.pk_columns)
    };

    let existing = match sink.inspect_table(&sink_tbl)? {
        Some(live) if !sink_caps.case_sensitive_identifiers => {
            Some(normalize_table_spec(&live, CasePolicy::Lowercase, false)?)
        }
        other => other,
    };

    let plan = plan_sink_table_schema(
        existing.as_ref().map(|s| s.schema.as_ref()),
        desired.schema.as_ref(),
        &desired.pk_columns,
        cfg.drop_policy,
        sink_caps.case_sensitive_identifiers,
    )?;
    let changed = !matches!(plan, TableSchemaPlan::NoOp);
    if changed {
        sink.apply_plan(&sink_tbl, &plan)?;
    }
    let mut final_spec = match sink.inspect_table(&sink_tbl)? {
        Some(live) if !sink_caps.case_sensitive_identifiers => {
            normalize_table_spec(&live, CasePolicy::Lowercase, false)?
        }
        Some(live) => live,
        None => desired,
    };
    if sink.prefers_standard_arrow_wire()
        && final_spec.schema.fields().iter().any(|f| matches!(f.data_type(), DataType::Utf8View | DataType::BinaryView))
    {
        let fields: Vec<Field> = final_spec.schema.fields().iter().map(|f| {
            let dt = match f.data_type() {
                DataType::Utf8View => DataType::Utf8,
                DataType::BinaryView => DataType::Binary,
                other => other.clone(),
            };
            Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone())
        }).collect();
        final_spec.schema = Arc::new(Schema::new_with_metadata(fields, final_spec.schema.metadata().clone()));
    }
    Ok((final_spec, changed))
}

pub(crate) enum PreparedEpochPlan {
    Lowered(LoweredEpochOutput),
    Partial(FoldedPartialEpoch),
}

pub(crate) struct PreparedEpochBundle {
    pub(crate) plan: PreparedEpochPlan,
    pub(crate) payload_hash: u64,
    pub(crate) sink_ledger: SyncIronLedger,
    pub(crate) aligned_batches: Vec<DeltaBatch>,
    pub(crate) raw_dlq: Vec<RecordBatch>,
    pub(crate) structured_dlq: Vec<StructuredDlqBatch>,
}

/// Pure pre-`begin_epoch` preparation: aligns batches, tracks per-row DLQ codes/columns, lowers/folds,
/// stream-hashes, and builds balanced sink ledger without touching the sink.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_epoch_bundle(
    eff_batches: &[ChangelogBatch], sink_spec: &TableSpec, table_id: &TableId,
    source_cursor: Option<String>, effective_mode: &WriteMode, sink_caps: SinkCapabilities,
    any_partial: bool, has_transform_stage: bool,
) -> Result<PreparedEpochBundle, ConnectorError> {
    let cs = sink_caps.case_sensitive_identifiers;
    let dlq_stage = Some(if has_transform_stage { DlqOriginStage::PostTransform } else { DlqOriginStage::PreTransform });
    let mut raw_dlq = Vec::new();
    let mut structured_dlq = Vec::new();
    let mut aligned_batches = Vec::with_capacity(eff_batches.len());

    if !any_partial {
        let mut raw_in = 0u64;
        let mut aligned_qbs = Vec::with_capacity(eff_batches.len());
        for cb in eff_batches {
            raw_in += cb.batch.num_rows() as u64;
            let (aqb, dlq_meta) = align_batch_to_sink_spec_with_meta(&cb.batch, sink_spec, None, cs)?;
            if let Some((drb, row_codes, row_columns)) = dlq_meta {
                raw_dlq.push(drb.clone());
                structured_dlq.push(StructuredDlqBatch {
                    table_name: table_id.qualified_name(),
                    source_cursor: source_cursor.clone(),
                    ts_unix_ms: cb.batch.envelope.watermark_ts,
                    rows: drb,
                    row_codes,
                    row_columns,
                    dlq_stage,
                });
            }
            aligned_batches.push(aqb.clone());
            aligned_qbs.push((aqb, cb.row_kinds.as_deref()));
        }
        let pairs: Vec<_> = aligned_qbs.iter().map(|(q, k)| (q, *k)).collect();
        let lowered = lower_epoch_batches_with_kinds(&pairs, &sink_spec.pk_columns, effective_mode, sink_caps)?;
        let payload_hash = if sink_caps.commit_guarantee == CommitGuarantee::IdempotentReplay
            && *effective_mode == WriteMode::Upsert
        {
            hash_lowered_output(&lowered)?
        } else {
            0
        };
        let mut sink_ledger = SyncIronLedger::default();
        sink_ledger.absorb_lowering(raw_in, &lowered.ledger)?;
        Ok(PreparedEpochBundle {
            plan: PreparedEpochPlan::Lowered(lowered),
            payload_hash,
            sink_ledger,
            aligned_batches,
            raw_dlq,
            structured_dlq,
        })
    } else {
        let mut part_dlq = Vec::new();
        let mut folded = fold_partial_mask_epoch(eff_batches, sink_spec, cs, &mut part_dlq)?;
        for (drb, row_codes, row_columns) in part_dlq {
            raw_dlq.push(drb.clone());
            structured_dlq.push(StructuredDlqBatch {
                table_name: table_id.qualified_name(),
                source_cursor: source_cursor.clone(),
                ts_unix_ms: 0,
                rows: drb,
                row_codes,
                row_columns,
                dlq_stage,
            });
        }
        aligned_batches = std::mem::take(&mut folded.aligned_batches);
        let payload_hash = folded.payload_hash;
        let sink_ledger = folded.epoch_ledger.clone();
        Ok(PreparedEpochBundle {
            plan: PreparedEpochPlan::Partial(folded),
            payload_hash,
            sink_ledger,
            aligned_batches,
            raw_dlq,
            structured_dlq,
        })
    }
}
