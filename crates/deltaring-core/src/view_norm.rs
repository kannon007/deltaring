use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Schema};

use crate::error::CoreError;

/// Maps legacy non-view variable-length string/binary Arrow types to their view equivalents.
#[inline]
pub(crate) fn view_target_type(dt: &DataType) -> Option<DataType> {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 => Some(DataType::Utf8View),
        DataType::Binary | DataType::LargeBinary => Some(DataType::BinaryView),
        _ => None,
    }
}

/// Upgrades any `Utf8`/`LargeUtf8`/`Binary`/`LargeBinary` fields in `schema` to
/// zero-copy `Utf8View`/`BinaryView` while preserving field and schema metadata.
pub fn normalize_schema_to_views(schema: &Arc<Schema>) -> Arc<Schema> {
    if !schema.fields().iter().any(|f| view_target_type(f.data_type()).is_some()) {
        return Arc::clone(schema);
    }

    let new_fields = schema
        .fields()
        .iter()
        .map(|field| {
            if let Some(dt) = view_target_type(field.data_type()) {
                Arc::new(
                    Field::new(field.name(), dt, field.is_nullable())
                        .with_metadata(field.metadata().clone()),
                )
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();

    Arc::new(Schema::new_with_metadata(
        new_fields,
        schema.metadata().clone(),
    ))
}

/// Upgrades `Utf8`/`LargeUtf8`/`Binary`/`LargeBinary` columns into zero-copy `Utf8View`/`BinaryView`.
pub fn normalize_to_views(batch: RecordBatch) -> Result<RecordBatch, CoreError> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| view_target_type(f.data_type()).is_some()) {
        return Ok(batch);
    }

    let upgraded_schema = normalize_schema_to_views(&schema);
    let mut new_cols = Vec::with_capacity(batch.num_columns());
    for (field, col) in upgraded_schema.fields().iter().zip(batch.columns().iter()) {
        if col.data_type() != field.data_type() {
            new_cols.push(cast(col, field.data_type())?);
        } else {
            new_cols.push(Arc::clone(col));
        }
    }

    let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        upgraded_schema,
        new_cols,
        &opts,
    )?)
}

/// Validates that no legacy non-view variable-length string/binary columns exist in `batch`.
pub fn assert_view_invariant(batch: &RecordBatch) -> Result<(), CoreError> {
    for field in batch.schema().fields() {
        if view_target_type(field.data_type()).is_some() {
            return Err(CoreError::NonViewColumn {
                column: field.name().clone(),
                actual: format!("{:?}", field.data_type()),
            });
        }
    }
    Ok(())
}
