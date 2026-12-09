//! Schema normalization, column validation, and online DDL alignment helpers for DBLog.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::CoreError;

use crate::dblog::routing::{ActiveChunkState, StagedOp};
use crate::dblog::types::DbLogError;

/// Upgrades legacy `Utf8`/`LargeUtf8`/`Binary`/`LargeBinary` schema fields to view types.
pub fn normalize_schema_to_views(schema: &SchemaRef) -> SchemaRef {
    let needs_upgrade = schema.fields().iter().any(|f| {
        matches!(
            f.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        )
    });
    if !needs_upgrade {
        return Arc::clone(schema);
    }
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
                DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
                other => other.clone(),
            };
            Arc::new(Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone()))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Validates column count, names, and data types against `expected` (allowing `is_nullable` differences).
pub(crate) fn validate_batch_columns(
    expected: &SchemaRef,
    batch: &RecordBatch,
) -> Result<(), DbLogError> {
    let actual = batch.schema();
    if actual.fields().len() != expected.fields().len() {
        return Err(DbLogError::Core(CoreError::SchemaConflict {
            reason: format!(
                "column count mismatch: expected {}, got {}",
                expected.fields().len(),
                actual.fields().len()
            ),
        }));
    }
    for (exp, act) in expected.fields().iter().zip(actual.fields().iter()) {
        if exp.name() != act.name() || exp.data_type() != act.data_type() {
            return Err(DbLogError::Core(CoreError::SchemaConflict {
                reason: format!(
                    "column '{}' ({:?}) incompatible with expected '{}' ({:?})",
                    act.name(),
                    act.data_type(),
                    exp.name(),
                    exp.data_type()
                ),
            }));
        }
    }
    Ok(())
}

/// Rejects any online DDL evolution that removes a primary key column or alters its `DataType`.
pub(crate) fn verify_pk_types_unchanged(
    old: &SchemaRef,
    new: &SchemaRef,
    pk_columns: &[String],
) -> Result<(), DbLogError> {
    for pk in pk_columns {
        let old_f = old
            .field_with_name(pk)
            .map_err(|_| CoreError::ColumnNotFound(pk.clone()))?;
        let new_f = new.field_with_name(pk).map_err(|_| CoreError::SchemaConflict {
            reason: format!("online DDL dropped PK column '{pk}'"),
        })?;
        if old_f.data_type() != new_f.data_type() {
            return Err(DbLogError::Core(CoreError::SchemaConflict {
                reason: format!(
                    "online DDL changed PK '{pk}' type {:?} -> {:?}",
                    old_f.data_type(),
                    new_f.data_type()
                ),
            }));
        }
    }
    Ok(())
}

/// Aligns `batch` to `target` schema by column name, padding newly added nullable columns with NULLs.
pub fn align_batch_to_evolved_schema(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, DbLogError> {
    if batch.schema().fields() == target.fields() {
        return Ok(batch.clone());
    }
    let (rows, src) = (batch.num_rows(), batch.schema());
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        if let Ok(idx) = src.index_of(field.name()) {
            let src_dt = src.field(idx).data_type();
            if src_dt != field.data_type() {
                return Err(DbLogError::Core(CoreError::SchemaConflict {
                    reason: format!(
                        "column '{}' type changed {:?} -> {:?}",
                        field.name(),
                        src_dt,
                        field.data_type()
                    ),
                }));
            }
            cols.push(Arc::clone(batch.column(idx)));
        } else if field.is_nullable() {
            cols.push(new_null_array(field.data_type(), rows));
        } else {
            return Err(DbLogError::Core(CoreError::SchemaConflict {
                reason: format!("new column '{}' must be nullable for online DDL", field.name()),
            }));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(Arc::clone(target), cols, &opts)?)
}

pub(crate) type AlignedStagedState = (BTreeMap<u64, Vec<StagedOp>>, Option<ActiveChunkState>);

/// Aligns all buffered transaction ops and active `[LW, HW]` snapshot/override rows to `target`
/// without mutating inputs, returning new aligned collections on success.
pub(crate) fn align_staged_schema(
    txn_buffer: &BTreeMap<u64, Vec<StagedOp>>,
    active_chunk: Option<&ActiveChunkState>,
    target: &SchemaRef,
) -> Result<AlignedStagedState, DbLogError> {
    let mut new_buf: BTreeMap<u64, Vec<StagedOp>> = BTreeMap::new();
    for (&xid, ops) in txn_buffer {
        let mut aligned_ops = Vec::with_capacity(ops.len());
        for op in ops {
            let aligned = match op {
                StagedOp::Insert(b) => StagedOp::Insert(align_batch_to_evolved_schema(b, target)?),
                StagedOp::Upsert(b) => StagedOp::Upsert(align_batch_to_evolved_schema(b, target)?),
                StagedOp::Delete(b) => StagedOp::Delete(align_batch_to_evolved_schema(b, target)?),
                StagedOp::DeleteByKey(b) => {
                    StagedOp::DeleteByKey(align_batch_to_evolved_schema(b, target)?)
                }
                StagedOp::Update { old_row, new_row } => StagedOp::Update {
                    old_row: align_batch_to_evolved_schema(old_row, target)?,
                    new_row: align_batch_to_evolved_schema(new_row, target)?,
                },
                StagedOp::Watermark { chunk_id, bound } => StagedOp::Watermark {
                    chunk_id: *chunk_id,
                    bound: *bound,
                },
            };
            aligned_ops.push(aligned);
        }
        new_buf.insert(xid, aligned_ops);
    }
    let new_chunk = match active_chunk {
        Some(chunk) => {
            let snapshot = match chunk.snapshot.as_ref() {
                Some(snap) => Some(align_batch_to_evolved_schema(snap, target)?),
                None => None,
            };
            let mut window_overrides = BTreeMap::new();
            for (pk, row_opt) in &chunk.window_overrides {
                let aligned_row = match row_opt {
                    Some(row) => Some(align_batch_to_evolved_schema(row, target)?),
                    None => None,
                };
                window_overrides.insert(pk.clone(), aligned_row);
            }
            Some(ActiveChunkState {
                chunk_id: chunk.chunk_id,
                upper_pk_inclusive: chunk.upper_pk_inclusive.clone(),
                is_final_chunk: chunk.is_final_chunk,
                lw_seen: chunk.lw_seen,
                lw_ts: chunk.lw_ts,
                snapshot,
                window_overrides,
            })
        }
        None => None,
    };
    Ok((new_buf, new_chunk))
}
