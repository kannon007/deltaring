//! Iceberg v2 Schema-to-Arrow Decoder, `PARQUET:field_id` Batch Projection & Upsert Sanitizer.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_connector::{with_logical_type, LogicalType, LOGICAL_TYPE_META_KEY};

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_model::{IcebergSchema, PARQUET_FIELD_ID_KEY};

/// Converts an Iceberg v2 primitive type string back into canonical Arrow [`DataType`].
pub fn iceberg_type_to_arrow(raw: &str) -> Result<(DataType, Option<LogicalType>), LakehouseError> {
    let s = raw.trim();
    if let Some(inner) = s.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
        if let Some((ps, ss)) = inner.split_once(',') {
            if let (Ok(p), Ok(sc)) = (ps.trim().parse::<u8>(), ss.trim().parse::<i8>()) {
                if (1..=38).contains(&p) && sc >= 0 && (sc as u8) <= p {
                    return Ok((DataType::Decimal128(p, sc), None));
                }
            }
        }
    }
    match s {
        "boolean" => Ok((DataType::Boolean, None)),
        "int" => Ok((DataType::Int32, None)),
        "long" => Ok((DataType::Int64, None)),
        "float" => Ok((DataType::Float32, None)),
        "double" => Ok((DataType::Float64, None)),
        "string" => Ok((DataType::Utf8View, None)),
        "uuid" => Ok((DataType::Utf8View, Some(LogicalType::Uuid))),
        "binary" => Ok((DataType::BinaryView, None)),
        "date" => Ok((DataType::Date32, None)),
        "time" => Ok((DataType::Time64(TimeUnit::Microsecond), None)),
        "timestamp" => Ok((DataType::Timestamp(TimeUnit::Microsecond, None), None)),
        "timestamptz" => Ok((DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), None)),
        other => Err(LakehouseError::InvalidInput(format!("unsupported Iceberg v2 type '{other}'"))),
    }
}

pub fn iceberg_schema_to_arrow(schema: &IcebergSchema) -> Result<SchemaRef, LakehouseError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    for f in &schema.fields {
        let (dt, lt) = iceberg_type_to_arrow(&f.field_type)?;
        let mut af = Field::new(&f.name, dt, !f.required);
        let mut meta = HashMap::from([(PARQUET_FIELD_ID_KEY.to_string(), f.id.to_string())]);
        if let Some(l) = lt {
            meta.insert(LOGICAL_TYPE_META_KEY.to_string(), l.to_meta_value());
            af = with_logical_type(af, l);
        }
        af.set_metadata(meta);
        fields.push(af);
    }
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn project_parquet_batch_by_field_id(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, LakehouseError> {
    let src_schema = batch.schema();
    let mut by_id: HashMap<i32, usize> = HashMap::with_capacity(src_schema.fields().len());
    for (i, f) in src_schema.fields().iter().enumerate() {
        if let Some(id) = f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) {
            by_id.insert(id, i);
        }
    }
    let rows = batch.num_rows();
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        let tf_id = tf.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok());
        let src_idx = match tf_id {
            Some(id) => by_id.get(&id).copied().or_else(|| {
                src_schema
                    .index_of(tf.name())
                    .ok()
                    .filter(|&i| src_schema.field(i).metadata().get(PARQUET_FIELD_ID_KEY).is_none())
            }),
            None => src_schema.index_of(tf.name()).ok(),
        };
        if let Some(i) = src_idx {
            let c = batch.column(i);
            if c.data_type() == tf.data_type() {
                cols.push(Arc::clone(c));
            } else {
                cols.push(
                    cast_with_options(c, tf.data_type(), &cast_opts).map_err(|e| {
                        LakehouseError::InvalidInput(format!("cast Iceberg column '{}': {e}", tf.name()))
                    })?,
                );
            }
        } else {
            cols.push(new_null_array(tf.data_type(), rows));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(target), cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))
}

/// Deduplicates `aligned_upserts` by `eq_schema` (last-row-wins) and removes any key present in
/// `explicit_deletes` so a single Iceberg v2 snapshot never writes duplicate or deleted PKs at `seq = S`.
pub(crate) fn sanitize_upserts_against_deletes(
    aligned_upserts: &[RecordBatch],
    explicit_deletes: Option<&RecordBatch>,
    eq_schema: &SchemaRef,
) -> Result<Vec<RecordBatch>, LakehouseError> {
    if aligned_upserts.is_empty() {
        return Ok(Vec::new());
    }
    let target_schema = aligned_upserts[0].schema();
    let combined = concat_batches(&target_schema, aligned_upserts)?;
    if combined.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let sort_fields: Vec<SortField> =
        eq_schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let conv = RowConverter::new(sort_fields)?;

    let mut del_set: HashSet<Vec<u8>> = HashSet::new();
    if let Some(del_rb) = explicit_deletes {
        let drows = conv.convert_columns(del_rb.columns())?;
        for r in 0..del_rb.num_rows() {
            del_set.insert(drows.row(r).as_ref().to_vec());
        }
    }

    let mut key_cols: Vec<ArrayRef> = Vec::with_capacity(eq_schema.fields().len());
    for ef in eq_schema.fields() {
        let idx = target_schema.index_of(ef.name()).map_err(|_| {
            LakehouseError::InvalidInput(format!("equality column '{}' missing", ef.name()))
        })?;
        key_cols.push(Arc::clone(combined.column(idx)));
    }
    let urows = conv.convert_columns(&key_cols)?;
    let mut last_by_pk: std::collections::BTreeMap<Vec<u8>, u32> = std::collections::BTreeMap::new();
    for r in 0..combined.num_rows() {
        let row = urows.row(r);
        let k = row.as_ref();
        if !del_set.contains(k) {
            last_by_pk.insert(k.to_vec(), r as u32);
        }
    }
    if last_by_pk.is_empty() {
        return Ok(Vec::new());
    }
    let mut keep: Vec<u32> = last_by_pk.into_values().collect();
    keep.sort_unstable();
    Ok(vec![take_record_batch(&combined, &UInt32Array::from(keep))?])
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, StringViewArray};

    fn field_with_id(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
        Field::new(name, dt, nullable)
            .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), id.to_string())]))
    }

    #[test]
    fn project_by_field_id_blocks_mismatched_id_name_fallback_but_allows_legacy_parquet() {
        // Source Parquet with Iceberg field_ids: id(1), col_a(2)
        let src_schema = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("col_a", DataType::Utf8View, true, 2),
        ]));
        let src = RecordBatch::try_new(
            src_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("old_a1"), Some("999")])),
            ],
        )
        .unwrap();

        // RENAME col_a(2)->col_b(2) + ADD col_a(3, Int64)
        let target = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("col_b", DataType::Utf8View, true, 2),
            field_with_id("col_a", DataType::Int64, true, 3),
        ]));
        let out = project_parquet_batch_by_field_id(&src, &target).unwrap();
        let col_b = out.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let col_a = out.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col_b.value(0), "old_a1");
        assert_eq!(col_b.value(1), "999");
        assert!(col_a.is_null(0) && col_a.is_null(1), "new field_id=3 must NOT match source field_id=2 by name");

        // Legacy non-Iceberg Parquet without PARQUET:field_id metadata still matches by name
        let legacy_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("col_a", DataType::Utf8View, true),
        ]));
        let legacy_src = RecordBatch::try_new(
            legacy_schema,
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringViewArray::from(vec![Some("legacy")])),
            ],
        )
        .unwrap();
        let legacy_target = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("col_a", DataType::Utf8View, true, 9),
        ]));
        let legacy_out = project_parquet_batch_by_field_id(&legacy_src, &legacy_target).unwrap();
        assert_eq!(
            legacy_out.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
            "legacy"
        );
    }
}
