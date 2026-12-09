//! Lossless Cross-Engine Superset Rules & Epoch Lowering Dispatch
//! (`deltaring-connector::runner::epoch_writer`).

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{deterministic_hash64, FrameEnvelope, DeltaBatch};

use crate::lowering::LoweredEpochOutput;
use crate::model::{
    extract_logical_type, ChangelogBatch, ConnectorError, LogicalType, TableSpec, WriteMode,
};
use crate::schema_planner::is_safe_arrow_widening;
use crate::sink_api::{SinkWriteOp, TransactionalTableSink};

fn time_unit_rank(u: &TimeUnit) -> u8 {
    match u {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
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
                dtz.is_some() == etz.is_some()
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

pub(crate) fn hash_record_batches(batches: &[&RecordBatch]) -> u64 {
    let mut buf = Vec::new();
    for b in batches {
        if let Ok(mut w) = StreamWriter::try_new(&mut buf, b.schema().as_ref()) {
            if b.num_rows() > 0 {
                let _ = w.write(b);
            }
            let _ = w.finish();
        }
    }
    deterministic_hash64(&buf)
}

pub(crate) fn hash_lowered_output(lowered: &LoweredEpochOutput) -> u64 {
    let mut refs: Vec<&RecordBatch> = Vec::new();
    refs.extend(lowered.ordered_op_batches.iter());
    refs.extend(lowered.append_batches.iter());
    if let Some(ref b) = lowered.delete_key_batch {
        refs.push(b);
    }
    if let Some(ref b) = lowered.delete_exact_batch {
        refs.push(b);
    }
    if let Some(ref b) = lowered.upsert_batch {
        refs.push(b);
    }
    hash_record_batches(&refs)
}

pub(crate) fn rebind_strict_schema_if_clean(
    batch: &RecordBatch,
    strict_schema: &SchemaRef,
) -> Result<RecordBatch, ConnectorError> {
    if batch.schema().as_ref() == strict_schema.as_ref() {
        return Ok(batch.clone());
    }
    let has_nn_null = strict_schema
        .fields()
        .iter()
        .enumerate()
        .any(|(i, f)| !f.is_nullable() && batch.column(i).null_count() > 0);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(strict_schema.fields().len());
    let mut target_fields: Vec<Field> = Vec::with_capacity(strict_schema.fields().len());
    for (i, sf) in strict_schema.fields().iter().enumerate() {
        let col = batch.column(i);
        let casted = if col.data_type() != sf.data_type() {
            cast(col.as_ref(), sf.data_type())?
        } else {
            Arc::clone(col)
        };
        let nullable = if has_nn_null {
            sf.is_nullable() || casted.null_count() > 0
        } else {
            sf.is_nullable()
        };
        target_fields.push(
            Field::new(sf.name(), sf.data_type().clone(), nullable)
                .with_metadata(sf.metadata().clone()),
        );
        cols.push(casted);
    }
    let final_schema = if has_nn_null {
        Arc::new(Schema::new_with_metadata(target_fields, strict_schema.metadata().clone()))
    } else {
        Arc::clone(strict_schema)
    };
    let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(final_schema, cols, &opts)?)
}

pub(crate) fn dispatch_lowered_to_sink<K: TransactionalTableSink + ?Sized>(
    sink: &mut K,
    lowered: &LoweredEpochOutput,
    sink_spec: &TableSpec,
    write_mode: &WriteMode,
    epoch_id: u64,
) -> Result<(), ConnectorError> {
    if let WriteMode::OverwritePartition(ref part) = write_mode {
        for b in &lowered.append_batches {
            let strict = rebind_strict_schema_if_clean(b, &sink_spec.schema)?;
            sink.write_op(SinkWriteOp::OverwritePartition { partition: part, batch: &strict })?;
        }
        return Ok(());
    }
    for b in &lowered.ordered_op_batches {
        let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, b.num_rows() as u32);
        let qb = DeltaBatch::try_new(env, b.clone(), None, None)?;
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
